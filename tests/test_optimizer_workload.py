"""Pure workload estimates use explicit scenario dates and distinct coin lists."""
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import os
import json

import pytest

from backend.optimize.optimizer_workload import estimate_coin_candles, estimate_snapshot


def test_snapshot_estimate_is_shared_and_invalidated_by_replacement(tmp_path, monkeypatch):
    """Concurrent metadata reads share cache; same-size replacements reload without a bot."""
    from backend.pb8 import pb8_config
    from backend.optimize import optimizer_workload
    root = tmp_path / 'jobs'
    root.mkdir()
    path = root / 'job.json'
    source = {**config(), 'config_version': 'v8.6.0'}
    path.write_text(json.dumps(source))
    calls = []
    estimate = estimate_coin_candles

    def count(metadata):
        """Record frozen metadata estimates without starting native helpers."""
        calls.append(metadata)
        return estimate(metadata)

    monkeypatch.setattr(pb8_config, 'load_pb8_config', lambda _: pytest.fail('Display must not normalize through PB8'))
    monkeypatch.setattr(optimizer_workload, 'estimate_coin_candles', count)
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert list(pool.map(lambda _: estimate_snapshot(path, root), range(16))) == [11520] * 16
    assert len(calls) == 1
    before = path.stat()
    replacement = root / 'replacement.json'
    source['backtest']['end_date'] = '2026-01-03'
    replacement.write_text(json.dumps(source))
    os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
    replacement.replace(path)
    assert estimate_snapshot(path, root) == 17280
    assert len(calls) == 2
    path.unlink()
    assert estimate_snapshot(path, root) is None


def test_cached_snapshot_still_checks_containment_and_symlinks(tmp_path, monkeypatch):
    """A cached estimate cannot bypass a different root or a symlink selector."""
    from backend.pb8 import pb8_config
    root = tmp_path / 'jobs'
    root.mkdir()
    path = root / 'job.json'
    path.write_text(json.dumps({**config(), 'config_version': 'v8.6.0'}))
    monkeypatch.setattr(pb8_config, 'load_pb8_config', lambda _: pytest.fail('Unexpected helper call'))
    assert estimate_snapshot(path, root) == 11520
    assert estimate_snapshot(path, tmp_path / 'other-root') is None
    link = root / 'link.json'
    link.symlink_to(path)
    assert estimate_snapshot(link, root) is None


def test_snapshot_parse_failure_can_recover_without_file_change(tmp_path, monkeypatch):
    """Transient helper errors must not cache an unknown estimate indefinitely."""
    path = tmp_path / 'job.json'
    path.write_text('{}')
    available = False

    def unavailable(_):
        """Simulate a transient helper startup failure."""
        if available:
            return 11520
        raise RuntimeError('helper unavailable')

    assert estimate_snapshot(path, tmp_path, estimator=unavailable) is None
    available = True
    assert estimate_snapshot(path, tmp_path, estimator=unavailable) == 11520


@pytest.mark.parametrize('schema', ['v8.4.0', 'v8.6.0', 'v9.0.0', 'v10.0.0', None])
def test_frozen_estimate_never_requires_runtime_validation(tmp_path, monkeypatch, schema):
    """Historical PB8 inputs remain estimable; other generations require their own adapter."""
    from backend.pb8 import pb8_config
    path = tmp_path / 'config.json'
    source = {**config(), 'config_version': schema}
    source['bot'] = {'long': {'hsl': {'enabled': True}}}
    path.write_text(json.dumps(source))
    monkeypatch.setattr(pb8_config, 'load_pb8_config', lambda _: pytest.fail('No normalization, migration or helper'))
    expected = 11520 if schema in ('v8.4.0', 'v8.6.0') else None
    assert estimate_snapshot(path, tmp_path) == expected


def test_invalid_frozen_metadata_logs_once_and_recovers_after_replacement(tmp_path, monkeypatch):
    """Unchanged malformed snapshots do not flood logs or prevent correction."""
    from backend.optimize import optimizer_workload
    path = tmp_path / 'config.json'
    path.write_text('{bad json')
    logs = []
    monkeypatch.setattr(optimizer_workload, '_log', lambda *args, **kwargs: logs.append((args, kwargs)))
    for _ in range(4):
        assert estimate_snapshot(path, tmp_path) is None
    assert len(logs) == 1
    path.write_text(json.dumps({**config(), 'config_version': 'v8.6.0'}))
    assert estimate_snapshot(path, tmp_path) == 11520


def test_snapshot_cache_keeps_estimator_owners_and_source_revisions_separate(tmp_path):
    """One unchanged file cannot share estimates across runtimes or native revisions."""
    path = tmp_path / 'job.json'
    path.write_text('{}')
    calls = []

    def native(_path):
        """Represent a native data-plan estimate without any runtime imports."""
        calls.append('native')
        return 100 + len(calls)

    def legacy(_path):
        """A second owner must retain its own cache entry."""
        return 900

    assert estimate_snapshot(path, tmp_path, estimator=native, context=('pb9', 'a')) == 101
    assert estimate_snapshot(path, tmp_path, estimator=native, context=('pb9', 'a')) == 101
    assert estimate_snapshot(path, tmp_path, estimator=legacy, context=('pb8', 'a')) == 900
    assert estimate_snapshot(path, tmp_path, estimator=native, context=('pb9', 'b')) == 102
    assert calls == ['native', 'native']


def config():
    """Two coins across both sides with one inclusive two-day base window."""
    return {'live': {'approved_coins': {'long': ['ETH', 'SOL'], 'short': ['ETH']}},
            'backtest': {'start_date': '2026-01-01', 'end_date': '2026-01-02',
                         'candle_interval_minutes': 1, 'exchanges': ['binance', 'bybit']}}


def test_distinct_coins_and_inclusive_days():
    """Both sides share a coin, while distinct exchanges add candle workloads."""
    value = config()
    before = deepcopy(value)
    assert estimate_coin_candles(value) == 11520
    assert value == before


def test_scenarios_and_ignored_coins():
    """Only active training scenarios count, with their own selection and dates."""
    value = config()
    value['backtest'].update(suite_enabled=True, scenarios=[
        {'coins': ['ETH'], 'end_date': '2026-01-01'},
        {'start_date': '2026-01-02', 'ignored_coins': ['SOL']},
    ])
    assert estimate_coin_candles(value) == 5760
    value['backtest']['suite_enabled'] = False
    assert estimate_coin_candles(value) == 11520


@pytest.mark.parametrize('field,value', [('end_date', 'now'), ('end_date', '2025-01-01'),
    ('candle_interval_minutes', 0), ('candle_interval_minutes', float('nan')),
    ('candle_interval_minutes', True)])
def test_unresolved_inputs_are_unknown(field, value):
    """Do not produce plausible numeric values for invalid or relative input."""
    source = config(); source['backtest'][field] = value
    assert estimate_coin_candles(source) is None


def test_scenario_exchange_override_counts_each_selected_venue():
    """Scenario exchanges replace the base list; duplicate names count once."""
    value = config()
    value['live']['approved_coins'] = {'long': ['HYPE'], 'short': ['HYPE']}
    value['backtest'].update(suite_enabled=True, scenarios=[
        {'start_date': '2026-01-01', 'end_date': '2026-01-01'},
        {'start_date': '2026-01-02', 'end_date': '2026-01-02', 'exchanges': ['bybit', 'BYBIT']},
    ])
    assert estimate_coin_candles(value) == 4320


def test_unknown_coins_and_unsafe_overrides():
    """Dynamic selections and unresolved data overrides stay unknown."""
    source = config(); source['live']['approved_coins'] = {'long': [], 'short': []}
    assert estimate_coin_candles(source) is None
    source = config(); source['backtest'].update(suite_enabled=True, scenarios=[{'overrides': {'backtest.end_date':'2028-01-01'}}])
    assert estimate_coin_candles(source) is None


def test_snapshot_missing_and_escape(tmp_path):
    """A missing snapshot or an escaped symlink cannot supply an estimate."""
    root = tmp_path / 'jobs'; root.mkdir()
    assert estimate_snapshot(root / 'missing.json', root) is None
    outside = tmp_path / 'outside.json'; outside.write_text('{}')
    (root / 'config.json').symlink_to(outside)
    assert estimate_snapshot(root / 'config.json', root) is None


def test_six_hype_windows_double_for_bybit_and_hyperliquid():
    """The reported 90-day HYPE suite counts both inherited exchanges."""
    from datetime import date, timedelta

    value = config()
    value['live']['approved_coins'] = {'long': ['HYPE'], 'short': ['HYPE']}
    windows = [
        {'start_date': (date(2025, 1, 6) + timedelta(days=90 * index)).isoformat(),
         'end_date': (date(2025, 1, 6) + timedelta(days=90 * index + 89)).isoformat()}
        for index in range(6)
    ]
    value['backtest'].update(exchanges=['bybit', 'hyperliquid'], suite_enabled=True, scenarios=windows)
    assert estimate_coin_candles(value) == 1_555_200
    value['backtest']['exchanges'] = ['hyperliquid']
    assert estimate_coin_candles(value) == 777_600


def test_six_2026_training_windows_exclude_two_holdouts():
    """Six 32-day windows with four coins on two exchanges yield 2,211,840."""
    from datetime import date, timedelta

    value = config()
    value['live']['approved_coins'] = {'long': ['SOL', 'DOGE', 'ADA', 'BNB'], 'short': []}
    start = date(2026, 1, 6)
    windows = [{'start_date': (start + timedelta(days=32*i)).isoformat(),
                'end_date': (start + timedelta(days=32*i+31)).isoformat()} for i in range(8)]
    value['backtest'].update(start_date='2026-01-01', end_date='2026-09-18',
                            suite_enabled=True, scenarios=[w for i,w in enumerate(windows) if i not in (2,4)])
    value['pbgui'] = {'scenario_template': {'holdout_scenarios': [windows[2], windows[4]]}}
    assert estimate_coin_candles(value) == 2211840
