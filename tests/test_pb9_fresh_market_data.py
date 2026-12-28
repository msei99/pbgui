"""Fresh-install OHLCV handoff and bounded public market metadata regressions."""

import asyncio
import copy
from datetime import datetime, timezone
import json
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from tests.test_pb9_config import runtime


@pytest.mark.parametrize('references,start_dates', [(True, False), (True, True), (False, False)])
@pytest.mark.parametrize('first_date', [None, '2024-12-05T12:55:00'])
@pytest.mark.parametrize('explicit_source', [True, False])
@pytest.mark.parametrize('cpu_suite', [True, False])
def test_readiness_checks_reference_on_each_venue_without_changing_trading_coins(tmp_path, monkeypatch, references, start_dates, first_date, explicit_source, cpu_suite):
    """Missing BTC blocks cloud readiness, not the independent coin date lookup."""
    from api import pb8_ohlcv_runtime_helper as helper

    source = tmp_path / 'candles'
    source.mkdir()
    config = {'backtest': {'exchanges': ['bybit', 'hyperliquid'], 'start_date': '2025-01-16',
        'end_date': '2025-02-01', 'ohlcv_source_dir': str(source), 'gap_tolerance_ohlcvs_minutes': 120},
        'live': {'approved_coins': {'long': ['HYPE'], 'short': []}, 'minimum_coin_age_days': 0}}
    if not explicit_source:
        config['backtest'].pop('ohlcv_source_dir')
    if cpu_suite:
        config['backtest'].update(suite_enabled=True, scenarios=[{'label': 'fixture', 'coins': ['HYPE']}])
        config['optimize'] = {'backend': 'pymoo'}
    original = copy.deepcopy(config)
    calls = []

    def require(cfg, path):
        """Read only the explicitly supplied synthetic configuration."""
        for key in path.split('.'):
            cfg = cfg[key]
        return cfg

    async def format_coins(*_):
        """Keep the already normalized coin fixture unchanged."""

    class Manager:
        """Resolve synthetic public markets without network or native imports."""

        def __init__(self, exchange, *args, **kwargs):
            """Retain no external clients or cache files."""
            self.exchange, self.cc, self.markets = exchange, None, {}

        async def load_markets(self):
            """Use the synthetic markets immediately."""

        def has_coin(self, coin):
            """Record the real planner's requested universe."""
            calls.append((self.exchange, coin))
            return True

        def get_symbol(self, coin):
            """Use one deterministic synthetic quote."""
            return coin + '/USDT:USDT'

        def load_first_timestamp(self, coin):
            """Use a known inception after the requested warmup boundary, or unknown."""
            return timestamp(first_date) if first_date else 0

        async def get_first_timestamp(self, coin):
            """Keep explicit lookups offline."""
            return 0

        async def aclose(self):
            """No clients were opened by the fixture."""

    def timestamp(value):
        """Translate only fixture dates to UTC milliseconds."""
        return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp() * 1000)

    modules = {'prepare_config': lambda cfg, **_: copy.deepcopy(cfg), 'require_config_value': require,
        'validate_inception_warmup': True, 'age_gate_limits_acquisition': False,
        'require_live_value': lambda cfg, key: cfg['live'][key], 'format_end_date': lambda value: value,
        'date_to_ts': timestamp, 'ts_to_date': lambda value: datetime.fromtimestamp(value / 1000, timezone.utc).isoformat(),
        'compute_backtest_warmup_minutes': lambda _: 60001, 'format_approved_ignored_coins': format_coins,
        'to_ccxt_exchange_id': lambda value: value, 'to_standard_exchange_name': lambda value: value,
        'HLCVManager': Manager,
        'inspect_legacy_range': lambda **values: SimpleNamespace(
            all_days_present=values['symbol'].startswith('HYPE'))}
    if references:
        modules['reference_coins'] = ['BTC']
    result = asyncio.run(helper._build({'pb8_dir': str(tmp_path), 'config': config,
                                       'include_start_date_options': start_dates}, modules=modules))
    assert config == original
    check = result['start_date_validation']
    blocked = first_date is not None and not explicit_source and not cpu_suite
    assert check['valid'] is (False if blocked else None)
    assert check['required_start_date'] == ('2025-01-17' if blocked else None)
    assert result['universe']['coin_count'] == 1
    if references and not start_dates:
        assert ('bybit', 'BTC') in calls and ('hyperliquid', 'BTC') in calls
        assert result['summary']['counts']['missing_local'] == (2 if explicit_source else 3)
        assert result['market_data']['start_date'] == '2024-12-05'
        assert result['market_data']['exchanges'] == [
            {'exchange': venue, 'coins': ['BTC', 'HYPE']} for venue in ['bybit', 'hyperliquid']]
        assert sum(entry.get('purpose') == 'BTC reference' for entry in result['best_samples']['missing_local']) == 2
    else:
        assert all(coin == 'HYPE' for _, coin in calls)
        assert 'market_data' not in result


def test_large_ccxt_metadata_remains_readable_and_oversized_files_stay_bounded(tmp_path):
    """A Binance-sized CCXT file exceeds 32 MiB but remains within the new bound."""
    from backend.pb9.pb9_backtest_runtime import _public_metadata
    path = tmp_path / 'markets.json'
    content = {'HYPE/USDT:USDT': {'symbol': 'HYPE/USDT:USDT'}}
    with path.open('wb') as stream:
        stream.write(json.dumps(content).encode())
        for _ in range(40):
            stream.write(b' ' * (1024 * 1024))
    assert _public_metadata(tmp_path, Path('markets.json')) == content
    with path.open('wb') as stream:
        stream.truncate(129 * 1024 * 1024)
    assert _public_metadata(tmp_path, Path('markets.json')) is None
    path.unlink()
    path.symlink_to(tmp_path / 'elsewhere')
    assert _public_metadata(tmp_path, Path('markets.json')) is None


def test_missing_fresh_install_metadata_has_fixed_code_and_never_launches_helper(tmp_path, monkeypatch):
    """Fresh installs get an actionable missing-metadata result without secret text."""
    from backend.pb9 import pb9_market
    from backend.pb9 import pb9_config
    from backend.core import logging_helpers
    logs = []
    monkeypatch.setattr(logging_helpers, 'human_log', lambda *args, **kwargs: logs.append((args, kwargs)))
    monkeypatch.setattr(pb9_config, '_config_operation', lambda *args, **kwargs: pytest.fail('helper launched'))
    with pytest.raises(pb9_config.PB9ConfigError) as caught:
        pb9_market.get_market_identifiers({'pb9dir': str(tmp_path / 'pb9'), 'pb9venv': '/unused/python'},
            ['bybit'], ['HYPE'], threading.Event(), coindata=tmp_path / 'empty')
    assert caught.value.error_codes == ('market_metadata_missing',)
    assert logs[0][1]['meta']['stage'] == 'market_metadata'
    assert str(tmp_path) not in repr(logs)


@pytest.mark.parametrize('kind', ['metadata', 'unexpected', 'runtime'])
def test_market_api_keeps_actionable_error_and_safe_diagnostic(monkeypatch, kind):
    """The market route logs only fixed stages/codes and exception type, never text."""
    from api import v9_market, pb9
    from backend.pb9.pb9_config import PB9ConfigError
    logs = []
    monkeypatch.setattr(pb9, '_read_paths', lambda: {})
    monkeypatch.setattr(v9_market, '_log', lambda *args, **kwargs: logs.append((args, kwargs)))

    def fail(*args):
        """Inject a failure before any runtime or exchange access."""
        if kind == 'metadata':
            raise PB9ConfigError('market_metadata_missing')
        if kind == 'runtime':
            raise PB9ConfigError('runtime_not_detected')
        raise ValueError('https://secret.example/?token=do-not-expose')

    monkeypatch.setattr(v9_market, 'get_market_identifiers', fail)
    with pytest.raises(HTTPException) as caught:
        v9_market._operation('status', threading.Event(), json.dumps({'exchanges': ['bybit'], 'coins': ['HYPE']}).encode())
    assert caught.value.status_code == 503
    assert caught.value.headers['X-PBGUI-Error-Codes'] == {'metadata': 'market_metadata_missing', 'runtime': 'runtime_not_detected',
                                         'unexpected': 'market_lookup_failed'}[kind]
    assert isinstance(caught.value.detail, str) and caught.value.headers['Cache-Control'] == 'no-store'
    assert 'do-not-expose' not in repr(logs) + repr(caught.value.detail)
    assert logs


def test_native_resolver_import_failure_keeps_safe_stage_and_category(runtime, monkeypatch):
    """Exercise the real isolated helper and retain its diagnostic without native text."""
    from backend.pb9.pb9_market import get_market_identifiers
    from backend.pb9.pb9_config import PB9ConfigError
    from backend.core import logging_helpers
    logs = []
    monkeypatch.setattr(logging_helpers, 'human_log', lambda *args, **kwargs: logs.append((args, kwargs)))
    directory = runtime.root / 'caches/bybit'
    directory.mkdir(parents=True)
    (directory / 'markets.json').write_text(json.dumps({'HYPE/USDT:USDT': {'symbol': 'HYPE/USDT:USDT'}}))
    (runtime.root / 'src/utils.py').write_text('raise ImportError("fixture-secret-credential")\n')
    with pytest.raises(PB9ConfigError) as caught:
        get_market_identifiers({'pb9dir': str(runtime.root), 'pb9venv': str(runtime.python)},
            ['bybit'], ['HYPE'], threading.Event(), coindata=runtime.root / 'empty')
    assert caught.value.error_codes == ('native_metadata_failed',)
    assert caught.value.diagnostic == {'stage': 'metadata', 'kind': 'runtime_error'}
    assert 'fixture-secret-credential' not in repr(logs) + str(caught.value)
