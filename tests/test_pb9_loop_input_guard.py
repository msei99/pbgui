"""Native pre-launch fingerprints consume applied PB9 plans and optional BTC inputs."""
import copy
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from backend.loops.pb8_loop_backend import LoopBackend
from backend.loops.pb8_loop_fingerprint import FingerprintUnavailable, comparable
from backend.loops.pb8_loop_store import LoopStore


@pytest.fixture
def native_inputs(tmp_path, monkeypatch):
    """Keep native runtime/planning mocked; use real shards, mappings and window hashing."""
    from backend.market import market_data
    from backend.pb9 import pb9_config
    from backend.loops.loop_runtime import LoopRuntime

    market = tmp_path / 'market'
    mappings = tmp_path / 'data/coindata/bybit'
    mappings.mkdir(parents=True)
    rows = [{'coin': coin, 'quote': 'USDT', 'swap': True, 'linear': True,
             'ccxt_symbol': f'{coin}/USDT:USDT'} for coin in ('HYPE', 'SOL')]
    (mappings / 'mapping.json').write_text(json.dumps(rows))
    patches = [{'label': 'training', 'start_date': '2026-02-01', 'end_date': '2026-02-02',
                'overrides': {'bot.global.risk.max_positions': 1}}]
    base = {'backtest': {'start_date': '2026-01-01', 'end_date': '2026-01-02',
                        'exchanges': ['bybit'], 'suite_enabled': True, 'scenarios': patches,
                        'btc_collateral_target_ratio': 0, 'gap_tolerance_ohlcvs_minutes': 120},
            'live': {'approved_coins': {'long': ['HYPE'], 'short': ['HYPE']},
                     'minimum_coin_age_days': 0}, 'warmup_minutes': 0}
    scenario = copy.deepcopy(base)
    scenario['backtest'].update(start_date='2026-02-01', end_date='2026-02-02')
    scenario['live']['approved_coins'] = {'long': ['SOL'], 'short': ['SOL']}
    plans = [base, scenario]

    def candle(coin, day, timestamp):
        """Write a small real daily NPZ into isolated mapped storage."""
        path = market / 'bybit/1m' / f'{coin}_USDT:USDT' / f'{day}.npz'
        path.parent.mkdir(parents=True, exist_ok=True)
        values = np.zeros(2, dtype=[('ts', '<i8'), ('o', '<f4'), ('h', '<f4'),
                                    ('l', '<f4'), ('c', '<f4'), ('bv', '<f4')])
        values['ts'] = [timestamp, timestamp + 60000]
        values['c'] = [1, 2]
        np.savez(path, candles=values)
        return path

    sources = [candle('HYPE', '2026-01-01', 1767225600000),
               candle('SOL', '2026-02-01', 1769904000000)]
    api = SimpleNamespace(pb8_runtime_status=lambda: {'ready': True, 'pb9dir': str(tmp_path / 'pb9')},
                          _runtime_commit=lambda path: 'reviewed-native-source',
                          native=SimpleNamespace(options=lambda: ('pb9', 'venv'), stop_flag=lambda: None))
    monkeypatch.setattr(LoopRuntime, 'api', lambda self: api)
    monkeypatch.setattr(market_data, 'get_market_data_root_dir', lambda: market)
    monkeypatch.setattr(pb9_config, 'get_pb9_optimize_cloud_plan',
                        lambda *args, **kwargs: {'data_plans': plans})
    backend = LoopBackend(tmp_path, LoopStore(tmp_path / 'loops'), runtime='v9')
    return backend, plans, rows, mappings / 'mapping.json', sources, candle


@pytest.mark.parametrize('btc_mapping', [False, True])
def test_usd_only_applied_native_scenarios_do_not_require_btc(native_inputs, btc_mapping):
    """Native overrides are not replayed by PB8; missing optional BTC cannot block queueing."""
    backend, plans, rows, mapping, sources, _candle = native_inputs
    if btc_mapping:
        rows.append({'coin': 'BTC', 'quote': 'USDT', 'swap': True, 'linear': True,
                     'ccxt_symbol': 'BTC/USDT:USDT'})
        mapping.write_text(json.dumps(rows))
    before = copy.deepcopy(plans)
    fingerprint = backend.fingerprint({})
    assert plans == before
    assert fingerprint['data_signature_version'] == 3
    assert fingerprint['data_status'] == 'verified_files'
    assert len(fingerprint['files']) == len(sources)
    assert all(item['scope'] == 'native_window_values' for item in fingerprint['files'])
    assert any('HYPE_' in item['path'] for item in fingerprint['files'])
    assert any('SOL_' in item['path'] for item in fingerprint['files'])


@pytest.mark.parametrize('missing', ['history', 'mapping'])
def test_required_native_trading_inputs_still_block(native_inputs, missing):
    """Optional BTC never makes missing traded HYPE or scenario SOL inputs acceptable."""
    backend, _plans, _rows, mapping, sources, _candle = native_inputs
    if missing == 'history':
        sources[1].unlink()
    else:
        mapping.unlink()
    with pytest.raises(FingerprintUnavailable, match='training data could not be verified') as error:
        backend.fingerprint({})
    assert error.value.code == 'input_unavailable'
    assert error.value.diagnostic == {'stage': 'shard_selection',
                                     'issue': 'history_missing' if missing == 'history' else 'mapping_missing'}


def test_btc_funded_wallet_still_requires_reference(native_inputs):
    """The native collateral policy preserves required BTC reference checks."""
    backend, plans, _rows, _mapping, _sources, _candle = native_inputs
    plans[0]['backtest']['btc_collateral_target_ratio'] = 0.5
    with pytest.raises(FingerprintUnavailable) as error:
        backend.fingerprint({})
    assert error.value.code == 'input_unavailable'


def test_traded_btc_is_required_even_for_usd_wallet(native_inputs):
    """BTC selected as a traded coin is not an optional benchmark."""
    backend, plans, _rows, _mapping, _sources, _candle = native_inputs
    plans[0]['live']['approved_coins'] = {'long': ['BTC'], 'short': ['BTC']}
    with pytest.raises(FingerprintUnavailable):
        backend.fingerprint({})


def test_changed_native_scenario_values_remain_noncomparable(native_inputs):
    """Every applied scenario's actual trading candles remain bound after flattening."""
    backend, _plans, _rows, _mapping, sources, _candle = native_inputs
    before = backend.fingerprint({})
    with np.load(sources[1], allow_pickle=False) as archive:
        values = archive['candles']
    values['c'][0] += 1
    np.savez(sources[1], candles=values)
    assert not comparable(backend.fingerprint({}), before)


@pytest.mark.parametrize('missing_mapping', [False, True])
def test_native_hip3_fingerprint_uses_namespaced_mapping_and_retains_diagnostics(native_inputs, monkeypatch, missing_mapping):
    """Exercise real alias/shard/value admission, including the logged pre-queue failure."""
    from backend.core import logging_helpers
    backend, plans, _rows, mapping, sources, _candle = native_inputs
    plan = copy.deepcopy(plans[0])
    plan['backtest'].update(exchanges=['hyperliquid'], suite_enabled=False, scenarios=[])
    plan['live']['approved_coins'] = {'long': ['xyz:BABA'], 'short': []}
    plans[:] = [plan]
    target_mapping = mapping.parent.parent / 'hyperliquid/mapping.json'
    target_mapping.parent.mkdir()
    rows = [{'coin': 'XYZ-BABA', 'base': 'XYZ-BABA', 'symbol': '110001',
             'ccxt_symbol': 'XYZ-BABA/USDC:USDC', 'is_hip3': True, 'dex': 'xyz',
             'quote': 'USDC', 'swap': True, 'linear': True}]
    target_mapping.write_text(json.dumps([] if missing_mapping else rows))
    target = sources[0].parent.parent.parent.parent / 'hyperliquid/1m/XYZ-BABA_USDC:USDC' / sources[0].name
    target.parent.mkdir(parents=True)
    target.write_bytes(sources[0].read_bytes())
    logs = []
    monkeypatch.setattr(logging_helpers, 'human_log', lambda *args, **kwargs: logs.append(kwargs))
    if missing_mapping:
        with pytest.raises(FingerprintUnavailable, match='hyperliquid/xyz:BABA') as error:
            backend.fingerprint({})
        detail = error.value.diagnostic
        assert detail['stage'] == 'shard_selection' and detail['issue'] == 'market_unresolved'
        assert detail['markets'][0]['candidate_count'] == 0
        assert logs[-1]['meta'] == detail
    else:
        fingerprint = backend.fingerprint({})
        assert fingerprint['data_status'] == 'verified_files'
        assert len(fingerprint['files']) == 1
        assert 'XYZ-BABA_USDC:USDC' in fingerprint['files'][0]['path']


def test_available_optional_btc_remains_fingerprinted(native_inputs):
    """The optional policy does not discard reference inputs that actually exist."""
    backend, _plans, rows, mapping, _sources, candle = native_inputs
    rows.append({'coin': 'BTC', 'quote': 'USDT', 'swap': True, 'linear': True,
                 'ccxt_symbol': 'BTC/USDT:USDT'})
    mapping.write_text(json.dumps(rows))
    candle('BTC', '2026-01-01', 1767225600000)
    candle('BTC', '2026-02-01', 1769904000000)
    fingerprint = backend.fingerprint({})
    assert len(fingerprint['files']) == 4
    assert sum('BTC_' in item['path'] for item in fingerprint['files']) == 2


def test_legacy_export_keeps_required_reference(native_inputs):
    """PB8/cloud callers retain their existing mandatory reference policy by default."""
    from setup.vast_gpu_benchmark.prepare import select_shards
    backend, plans, _rows, _mapping, sources, _candle = native_inputs
    plan = copy.deepcopy(plans[0])
    plan['backtest'].update(suite_enabled=False, scenarios=[])
    with pytest.raises(ValueError, match='BTC reference'):
        select_shards(plan, sources[0].parents[3], backend.root / 'data/coindata', warmup_minutes=[0])


def test_unexpected_planning_errors_have_safe_stage_diagnostics(native_inputs, monkeypatch):
    """An unknown rejection retains its stage but never leaks arbitrary native values."""
    from setup.vast_gpu_benchmark import prepare
    backend, _plans, _rows, _mapping, _sources, _candle = native_inputs
    def reject(*args, **kwargs):
        """Model an exception containing data that must never reach a user or log."""
        raise ValueError('private-native-value')
    monkeypatch.setattr(prepare, 'select_shards', reject)
    with pytest.raises(FingerprintUnavailable) as error:
        backend.fingerprint({})
    assert error.value.diagnostic == {'stage': 'shard_selection', 'issue': 'input_planning_failed'}
    assert 'private-native-value' not in str(error.value)


def test_required_input_diagnostics_survive_prelaunch_retry(native_inputs, monkeypatch):
    """Retryable launch refusal preserves reviewed identity and actionable persisted evidence."""
    from fastapi import HTTPException
    backend, _plans, _rows, _mapping, sources, _candle = native_inputs
    config = {'backtest': {}, 'optimize': {}, 'bot': {}, 'live': {}}
    before = backend.fingerprint(config)
    owner = 'a' * 32
    record = backend.store.create(owner, {'hours': 1, 'max_runs': 10, 'execution': 'cpu'},
                                  config, {}, before, [], {})
    monkeypatch.setattr(backend, 'authorized', lambda row, **kwargs: row)
    sources[1].unlink()
    with pytest.raises(HTTPException) as error:
        backend._start_locked(record, {'operation': 'test-operation'})
    assert error.value.status_code == 409
    waiting = backend.store.read(owner, record['id'])
    assert waiting['status'] == record['status']
    assert waiting['fingerprint'] == before
    assert waiting['fingerprint_check']['stage'] == 'shard_selection'
    assert waiting['fingerprint_check']['issue'] == 'history_missing'
    assert not waiting.get('termination_details')
