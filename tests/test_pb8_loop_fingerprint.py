"""Offline content fingerprint, legacy admission and unchanged-file regressions."""
from __future__ import annotations

import os
from pathlib import Path

import pytest

from api import optimize_v8 as opt
from backend.loops.pb8_loop_backend import LoopBackend
from backend.loops.pb8_loop_store import LoopStore

OWNER = 'a' * 32


@pytest.fixture
def snapshot(tmp_path, monkeypatch):
    """Use one temporary candle shard and mock only runtime/shard resolution."""
    from setup.vast_gpu_benchmark import prepare
    from backend.market import market_data
    source = tmp_path / 'market' / '2026-09-01.npz'
    source.parent.mkdir()
    source.write_bytes(b'unchanged-candles')
    monkeypatch.setattr(market_data, 'get_market_data_root_dir', lambda: source.parent)
    monkeypatch.setattr(prepare, 'select_shards', lambda *args: [(source, Path(source.name))])
    monkeypatch.setattr(opt, 'pb8_runtime_status', lambda: {'ready': True, 'pb8dir': str(tmp_path)})
    monkeypatch.setattr(opt, '_runtime_commit', lambda path: 'reviewed-pb8')
    store = LoopStore(tmp_path / 'loops')
    backend = LoopBackend(tmp_path, store)
    config = {'backtest': {}, 'optimize': {}, 'bot': {}, 'live': {}}
    fingerprint = backend.fingerprint(config)
    row = store.create(OWNER, {'hours': 12, 'max_runs': 20, 'execution': 'cpu'}, config, {}, fingerprint, [], {})
    monkeypatch.setattr(backend, 'poll', lambda *args: {'status': 'completed'})
    return source, backend, store, row


def test_identical_candle_rewrite_does_not_stop_a_loop(snapshot):
    """A new mtime with byte-identical data remains a comparable snapshot."""
    source, backend, store, row = snapshot
    before = row['fingerprint']
    stamp = source.stat().st_mtime_ns
    source.write_bytes(source.read_bytes())
    os.utime(source, ns=(stamp + 1000000, stamp + 1000000))
    after = backend.fingerprint(row['initial_config'])
    assert after['data'] == before['data']
    assert after['metadata_data'] != before['metadata_data']
    assert backend._start_locked(row, {})['status'] == 'completed'
    assert store.read(OWNER, row['id'])['status'] == row['status']


def test_actual_candle_change_still_blocks_before_launch(snapshot):
    """Different contents remain a hard comparison boundary even at the same mtime."""
    source, backend, store, row = snapshot
    stamp = source.stat().st_mtime_ns
    source.write_bytes(b'different-candle')
    os.utime(source, ns=(stamp, stamp))
    with pytest.raises(ValueError, match='input data changed'):
        backend._start_locked(row, {})
    assert store.read(OWNER, row['id'])['status'] == 'unconfirmed'


def test_unchanged_legacy_snapshot_upgrades_only_after_metadata_proof(snapshot):
    """Existing admitted runs upgrade without silently accepting changed inputs."""
    source, backend, store, row = snapshot
    old = row['fingerprint']
    legacy = {'pb8': old['pb8'], 'data': old['metadata_data'], 'data_status': old['data_status']}
    row = store.update(OWNER, row['id'], lambda current: current.update(fingerprint=legacy))
    assert backend._start_locked(row, {})['status'] == 'completed'
    upgraded = store.read(OWNER, row['id'])['fingerprint']
    assert upgraded['data_signature_version'] == 2 and upgraded['data'] == old['data']
    source.write_bytes(b'changed-content')
    with pytest.raises(ValueError, match='input data changed'):
        backend._start_locked(store.read(OWNER, row['id']), {})


def test_changed_legacy_metadata_is_not_blindly_rebased(snapshot):
    """A legacy snapshot cannot be upgraded merely because current files hash cleanly."""
    source, backend, store, row = snapshot
    old = row['fingerprint']
    row = store.update(OWNER, row['id'], lambda current: current.update(
        fingerprint={'pb8': old['pb8'], 'data': old['metadata_data'], 'data_status': old['data_status']}))
    stamp = source.stat().st_mtime_ns
    os.utime(source, ns=(stamp + 1000000, stamp + 1000000))
    with pytest.raises(ValueError, match='input data changed'):
        backend._start_locked(row, {})


@pytest.mark.parametrize('invalid_native_key', [False, True])
def test_native_fingerprint_excludes_only_gui_metadata(tmp_path, monkeypatch, invalid_native_key):
    """PB9 data planning accepts a managed document without weakening its native guard."""
    import copy
    import hashlib
    import json
    from types import SimpleNamespace
    from backend.market import market_data
    from backend.pb9 import pb9_config
    from backend.pb9.pb9_config_helper import _HelperError, check_inline_config
    from backend.loops.loop_runtime import LoopRuntime
    from backend.loops.pb8_loop_store import digest
    from setup.vast_gpu_benchmark import prepare

    source = tmp_path / 'market' / '2026-09-01.npz'
    source.parent.mkdir()
    import numpy as np
    candles = np.zeros(2, dtype=[('ts', '<i8'), ('o', '<f4'), ('h', '<f4'), ('l', '<f4'), ('c', '<f4'), ('bv', '<f4')])
    candles['ts'] = [1788307200000, 1788393600000]
    np.savez(source, candles=candles)
    config = json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())['template']
    config['pbgui'] = {'execution': 'vast', '_private_metadata': 'GUI-only provenance'}
    if invalid_native_key:
        config['backtest']['_invalid_native_key'] = True
    original = copy.deepcopy(config)
    cancel = object()
    api = SimpleNamespace(pb8_runtime_status=lambda: {'ready': True, 'pb9dir': str(tmp_path / 'pb9')},
                          _runtime_commit=lambda path: 'reviewed-pb9',
                          native=SimpleNamespace(options=lambda: ('pb9', 'venv'), stop_flag=lambda: cancel))
    monkeypatch.setattr(LoopRuntime, 'api', lambda self: api)
    monkeypatch.setattr(market_data, 'get_market_data_root_dir', lambda: source.parent)
    calls = []

    def plan(candidate, *options, cancel_event):
        """Use the production inline guard; report the helper's real boundary error."""
        assert 'pbgui' not in candidate
        assert options == ('pb9', 'venv') and cancel_event is cancel
        try:
            check_inline_config(candidate, allow_inline_overrides=True)
        except _HelperError as exc:
            raise pb9_config.PB9ConfigError('invalid_config') from exc
        candidate['backtest']['end_date'] = '2026-09-30'
        return {'data_plans': [
            {'backtest': {'start_date': '2026-09-02', 'end_date': '2026-09-03'}, 'warmup_minutes': minutes}
            for minutes in (60, 120)]}

    def select(plan, root, coindata, *, warmup_minutes, require_btc_reference):
        """Both scenario plans share one shard, which must be fingerprinted only once."""
        from backend.vast.vast_history import history_window
        assert require_btc_reference is False
        assert history_window(plan, [], warmup_minutes=warmup_minutes) == ('2026-09-01', '2026-09-03')
        calls.append(warmup_minutes)
        return [(source, Path(source.name))]

    monkeypatch.setattr(pb9_config, 'get_pb9_optimize_cloud_plan', plan)
    monkeypatch.setattr(prepare, 'select_shards', select)
    monkeypatch.setattr('backend.loops.pb8_loop_fingerprint.native_ranges', lambda plan: [
        {'start_ts':0, 'end_ts':2000000000000, 'reference_exchanges':['2026-09-01.npz']}])
    backend = LoopBackend(tmp_path, LoopStore(tmp_path / 'loops'), runtime='v9')
    if invalid_native_key:
        with pytest.raises(pb9_config.PB9ConfigError, match='invalid_config'):
            backend.fingerprint(config)
        assert calls == []
    else:
        result = backend.fingerprint(config)
        assert result['runtime'] == 'v9' and result['pb8'] == 'reviewed-pb9'
        assert result['data_status'] == 'verified_files'
        assert result['legacy_data'] == digest([(source.name, hashlib.sha256(source.read_bytes()).hexdigest())])
        assert result['data_signature_version'] == 3 and result['data'] != result['legacy_data']
        assert calls == [[60], [120]]
    assert config == original


def test_validation_digest_reuse_is_scoped_and_detects_replacement(snapshot, monkeypatch):
    """A replacement with restored size and mtime must invalidate the batch cache."""
    import hashlib
    from backend.loops.pb8_loop_backend import validation_digests
    source, backend, _, row = snapshot
    original = hashlib.file_digest
    reads = []
    def count(*args):
        """Count real file reads without altering content verification."""
        reads.append(1)
        return original(*args)
    monkeypatch.setattr(hashlib, 'file_digest', count)
    token = validation_digests.set({})
    try:
        initial = backend.fingerprint(row['initial_config'])
        assert backend.fingerprint(row['initial_config']) == initial
        assert len(reads) == 1
        before = source.stat()
        replacement = source.with_suffix('.tmp')
        replacement.write_bytes(b'x' * before.st_size)
        os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
        replacement.replace(source)
        assert backend.fingerprint(row['initial_config'])['data'] != initial['data']
        assert len(reads) == 2
    finally:
        validation_digests.reset(token)
    backend.fingerprint(row['initial_config'])
    assert len(reads) == 3
