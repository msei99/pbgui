"""Offline PB9 live updates with a real stream, job store and isolated publication."""
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.vast.vast_jobs import JobStore, write_json
from backend.vast.vast_live_pareto import LIVE_LIMIT, _READER, eligible, sync
from backend.vast.vast_provider import VastError


@pytest.fixture
def live(tmp_path):
    """Simulate the remote job with local fixtures only."""
    store = JobStore(tmp_path / 'vast')
    identifier = 'd' * 32
    folder = store.root / 'jobs' / identifier
    folder.mkdir(parents=True)
    root = tmp_path / 'optimize_results'
    target = root / ('run_vast_' + identifier[:12])
    remote = tmp_path / 'gpu'
    front = remote / 'output/optimize_results/run/pareto'
    front.mkdir(parents=True)
    (target / 'pareto').mkdir(parents=True)
    state = dict(id=identifier, runtime='pb9', status='running', rental_state='none', uploaded=True, generation=0,
                 result_partial=True, result_path=str(target), downloaded_bytes=1024**3 + 100,
                 exact_completed=2000, pareto_count=2)
    write_json(folder / 'state.json', state)
    write_json(folder / 'intent.json', dict(results_root=str(root)))
    write_json(target / '.pbgui_vast.json', dict(job_id=identifier, partial=True, evaluations=1000))
    for path, keys in ((target / 'pareto', 'ab'), (front, 'bc')):
        for key in keys:
            write_json(path / (key * 24 + '.json'), dict(config={'key': key}, metrics={}))
    def command(cmd, *, stdin, timeout, max_output):
        """Run the exact read-only worker source offline."""
        assert cmd.startswith('/usr/local/bin/python -I -B -c ')
        return subprocess.check_output([sys.executable, '-I', '-B', '-c', _READER], stdin=stdin, timeout=timeout)
    return SimpleNamespace(store=store, identifier=identifier, lease_id=identifier,
                           remote_root=str(remote), command=command), target, front


def test_sync_replaces_stale_members_without_spending_archive_reserve(live):
    """A 1 GiB legacy job can sync and later detect same-name content changes."""
    connection, target, front = live
    unchanged = target / 'pareto' / ('b' * 24 + '.json')
    inode = unchanged.stat().st_ino
    result = sync(connection, lambda: 30)
    assert result['pareto_count'] == 2 and result['live_pareto_exact'] == 2000
    assert result['downloaded_bytes'] == 1024**3 + 100 and 0 < result['live_pareto_bytes'] < LIVE_LIMIT
    assert {p.name for p in (target / 'pareto').glob('*.json')} == {p.name for p in front.iterdir()}
    cache = connection.store.directory(connection.identifier) / 'partial-results/optimize_results/run/pareto'
    assert {p.name for p in cache.iterdir()} == {p.name for p in front.iterdir()}
    assert unchanged.stat().st_ino == inode
    again = sync(connection, lambda: 30)
    assert again['last_backup_at'] == result['last_backup_at']
    write_json(front / unchanged.name, dict(config={'key': 'edited'}, metrics={}))
    sync(connection, lambda: 30)
    assert unchanged.read_bytes() == (front / unchanged.name).read_bytes()


@pytest.mark.parametrize('failure', ['truncated', 'final', 'foreign', 'exhausted', 'empty'])
def test_sync_keeps_prior_results_on_failure(live, failure):
    """A partial or unowned source never prunes the previous publication."""
    conn, target, front = live
    if failure == 'truncated':
        command = conn.command
        conn.command = lambda *args, **kw: command(*args, **kw)[:-5]
    elif failure == 'foreign':
        write_json(target / '.pbgui_vast.json', dict(job_id='f' * 32, partial=True))
    elif failure == 'final':
        conn.store.update(conn.identifier, final_collected=True)
    elif failure == 'exhausted':
        conn.store.update(conn.identifier, live_pareto_bytes=LIVE_LIMIT)
    else:
        for path in front.iterdir():
            path.unlink()
    before = {p.name: p.read_bytes() for p in target.rglob('*.json')}
    with pytest.raises((VastError, subprocess.CalledProcessError)):
        sync(conn, lambda: 30)
    assert {p.name: p.read_bytes() for p in target.rglob('*.json')} == before
    assert not eligible(dict(conn.store.read(conn.identifier), runtime='pb8'))


def test_failed_publication_restores_backup_and_front(live, monkeypatch):
    """Even a late commit error must restore both the full cache and the previous front."""
    import os
    conn, target, front = live
    sync(conn, lambda: 30)
    cache = conn.store.directory(conn.identifier) / 'partial-results'
    def contents():
        """Compare the exact retained file sets as well as their contents."""
        return {p: p.read_bytes() for root in (cache, target) for p in root.rglob('*.json')}
    before = contents()
    (front / ('b' * 24 + '.json')).unlink()
    write_json(front / ('e' * 24 + '.json'), dict(config={'key': 'new'}, metrics={}))
    replace = os.replace
    def interrupt(src, dst):
        """Fail only the final marker swap, allowing all recovery operations."""
        if Path(src).name == 'provenance' and Path(dst) == target / '.pbgui_vast.json':
            raise OSError('simulated publication failure')
        return replace(src, dst)
    monkeypatch.setattr(os, 'replace', interrupt)
    with pytest.raises(OSError, match='simulated publication failure'):
        sync(conn, lambda: 30)
    assert contents() == before


@pytest.mark.parametrize('failure', ['traversal', 'bad_hash', 'unknown_cached', 'duplicate', 'malformed'])
def test_reject_untrusted_frames_without_pruning(live, failure):
    """Never trust remote file paths, digests, skipped files or duplicate entries."""
    import gzip
    import hashlib
    conn, target, _ = live
    name = 'f' * 24 + '.json'
    data = b'{' if failure == 'malformed' else b'{"config":{},"metrics":{}}'
    digest = hashlib.sha256(data).hexdigest()
    if failure == 'traversal':
        name = '../x.json'
    if failure == 'bad_hash':
        digest = '0' * 64
    if failure == 'unknown_cached':
        data = b''
    frame = json.dumps([name, digest, len(data)]).encode() + b'\n' + data
    conn.command = lambda *a, **kw: gzip.compress(frame * (2 if failure == 'duplicate' else 1) + b'END\n')
    with pytest.raises(VastError, match='retained'):
        sync(conn, lambda: 30)
    assert sorted(p.stem for p in (target / 'pareto').glob('*.json')) == ['a' * 24, 'b' * 24]


def test_manual_eligibility_keeps_legacy_and_cleanup_limits(live, monkeypatch):
    """Past the archive quota only a live PB9 front is eligible and Stop still wins."""
    from backend.vast import vast_collect
    conn, _, _ = live
    row = conn.store.read(conn.identifier)
    monkeypatch.setattr(vast_collect, 'writer_state', lambda *a: ('compatible', {'id':conn.identifier, 'rental_state':'active'}))
    write_json(conn.store.directory(conn.identifier) / 'control.json', {})
    assert not eligible(dict(row, downloaded_bytes=1024**3 - 1))
    assert eligible(dict(row, downloaded_bytes=1024**3))
    assert vast_collect.collection_reason(conn.store, row) == ''
    for change in [dict(runtime='pb8'), dict(live_pareto_bytes=LIVE_LIMIT), dict(result_partial=False)]:
        assert 'allowance' in vast_collect.collection_reason(conn.store, dict(row, **change))
    conn.store.control(conn.identifier, 'stop')
    assert 'Stop' in vast_collect.collection_reason(conn.store, row)
