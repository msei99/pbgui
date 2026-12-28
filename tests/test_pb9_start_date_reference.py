"""PB9 date suggestions require local BTC bounds only for native collateral policy."""
import asyncio
import copy
from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from api.pb8_ohlcv_runtime_helper import _build_start_date_options
from backend.pb9.pb9_ohlcv_probe import _source_btc_bounds, constrain_btc_start_dates


def stamp(value):
    """Convert fixture dates to UTC milliseconds."""
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp() * 1000)


def date_string(value):
    """Match native date helper output without loading a bot checkout."""
    return datetime.fromtimestamp(value / 1000, timezone.utc).isoformat()


@pytest.fixture
def reader(tmp_path, monkeypatch):
    """Provide observable offline managers and isolated catalog/source bounds."""
    from backend.pb9 import pb9_ohlcv_probe as probe

    local = {}
    calls, closed = [], []
    offline = []
    catalog_path = tmp_path / 'caches/ohlcvs/catalog.sqlite'
    catalog_path.parent.mkdir(parents=True)
    catalog_path.write_bytes(b'untouched catalog')

    @contextmanager
    def policy(config):
        """Fail if reference metadata could be acquired online."""
        assert config == {'backtest': {'offline': True}}
        offline.append(True)
        try:
            yield
        finally:
            offline.pop()

    class Manager:
        """Expose only locally cached market identities, never network methods."""
        cc = None

        def __init__(self, exchange, *args, **kwargs):
            """Record the source used by each candidate venue."""
            self.exchange = exchange
            calls.append((exchange, bool(kwargs['ohlcv_source_dir'])))

        async def load_markets(self):
            """Require the forced offline policy for metadata access."""
            assert offline

        def has_coin(self, coin):
            """Resolve the reference independently of trading-coin selection."""
            assert coin == 'BTC'
            return True

        def get_symbol(self, coin):
            """Let the native-shaped manager own market naming."""
            return self.exchange + '/BTC'

        async def aclose(self):
            """Record deterministic client cleanup, even on invalid sources."""
            closed.append(self.exchange)

    def source_bounds(root, exchange, symbol, modules):
        """Stand in for the separately tested two-day file reader."""
        assert offline
        value = local.get((exchange, True))
        if isinstance(value, Exception):
            raise value
        return value

    def catalog_bounds(exchange, timeframe, symbol):
        """Read the synthetic catalog without changing its sentinel."""
        assert offline and timeframe == '1m'
        return local.get((exchange, False))

    def scenarios(backtest, *, base_exchanges):
        """Expose native-shaped scenarios without importing a bot runtime."""
        return [SimpleNamespace(exchanges=item.get('exchanges') or base_exchanges,
                                overrides=item.get('overrides') or {})
                for item in backtest.get('scenarios', [])], {}

    def apply_overrides(config, overrides):
        """Record native delegation using a minimal dotted-path fixture writer."""
        for path, value in overrides.items():
            target = config
            parts = path.split('.')
            for key in parts[:-1]:
                target = target.setdefault(key, {})
            target[parts[-1]] = copy.deepcopy(value)

    monkeypatch.setattr(probe, '_source_btc_bounds', source_bounds)
    modules = {'simulation_data_policy': policy, 'HLCVManager': Manager,
               'OhlcvCatalog': lambda path: SimpleNamespace(get_symbol_bounds=catalog_bounds),
               'to_ccxt_exchange_id': lambda ex: 'binanceusdm' if ex == 'binance' else ex,
               'to_standard_exchange_name': lambda ex: ex,
               'ts_to_date': date_string, 'date_to_ts': stamp, 'OfflineDataError': RuntimeError,
               'requires_btc_collateral': lambda cfg: cfg['backtest']['btc_collateral_target_ratio'] > 0,
               'build_scenarios': scenarios, 'apply_scenario_overrides': apply_overrides}
    options = _build_start_date_options(
        {'OLD': [{'requested_exchange': 'bybit', '_available_start_ts': stamp('2016-01-01')}],
         'NEW': [{'requested_exchange': 'bybit', '_available_start_ts': stamp('2024-01-01')}]},
        ['OLD', 'NEW'], ['bybit'], 60, stamp('2025-01-01'), date_string)

    def run(*, source=True, offline_mode=False, exchanges=None, scenarios=None, warmup=60, end='2025-01-01', collateral=0.5):
        """Run the real constraint over an unchanged shared 1st/All result."""
        config = {'backtest': {'exchanges': exchanges or ['bybit'], 'offline': offline_mode,
                              'ohlcv_source_dir': str(tmp_path / 'source') if source else '',
                              'btc_collateral_target_ratio': collateral}}
        if scenarios is not None:
            config['backtest'].update(suite_enabled=True, scenarios=scenarios)
        before = copy.deepcopy(options)
        result = asyncio.run(constrain_btc_start_dates(options, config=config,
            exchanges=config['backtest']['exchanges'], warmup_minutes=warmup,
            end_ts=stamp(end), modules=modules, repo=tmp_path))
        assert options == before
        assert len(calls) == len(closed)
        assert catalog_path.read_bytes() == b'untouched catalog'
        return result

    return SimpleNamespace(local=local, run=run, options=options, calls=calls, modules=modules)


@pytest.mark.parametrize('source', [False, True])
@pytest.mark.parametrize('offline_mode', [False, True])
def test_usd_only_dates_do_not_read_or_require_optional_btc(reader, source, offline_mode):
    """Zero native collateral retains trading dates even with no local BTC history."""
    result = reader.run(source=source, offline_mode=offline_mode, collateral=0)
    assert result['earliest'] == reader.options['earliest']
    assert result['all_markets'] == reader.options['all_markets']
    assert result['btc_reference']['required'] is False
    assert result['btc_reference']['available'] is None
    assert reader.calls == []


def test_optional_btc_does_not_make_missing_trading_dates_available(reader):
    """Removing an optional reference guard never fabricates a valid trading window."""
    reader.options['earliest'].update(available=False, start_date=None)
    result = reader.run(collateral=0)
    assert result['earliest'] == reader.options['earliest']
    assert result['earliest']['available'] is False
    assert reader.calls == []


def test_old_native_runtime_without_optional_policy_keeps_strict_guard(reader):
    """Unrecognized native capability cannot authorize bypassing BTC checks."""
    reader.modules.pop('requires_btc_collateral')
    result = reader.run(collateral=0)
    assert result['btc_reference']['required'] is True
    assert not result['earliest']['available']
    assert reader.calls


def test_usd_only_suite_scenarios_do_not_require_btc(reader):
    """Native applied USD-only scenarios retain valid trading dates without BTC reads."""
    result = reader.run(collateral=0, scenarios=[{'exchanges': ['hyperliquid']},
        {'overrides': {'backtest.btc_collateral_target_ratio': 0}}])
    assert result['earliest'] == reader.options['earliest']
    assert result['btc_reference']['required'] is False
    assert reader.calls == []


@pytest.mark.parametrize('overrides', [
    {'backtest.btc_collateral_target_ratio': 0.5},
    {'backtest': {'btc_collateral_target_ratio': 0.5}},
])
def test_btc_funded_scenario_requires_only_its_native_dataset(reader, overrides):
    """A BTC-funded scenario cannot borrow an optional dataset or require unrelated ones."""
    scenarios = [{'exchanges': ['hyperliquid'], 'overrides': overrides},
                 {'exchanges': ['gateio']}]
    blocked = reader.run(collateral=0, scenarios=scenarios)
    assert not blocked['earliest']['available']
    reader.local['hyperliquid', True] = (stamp('2019-09-08'), stamp('2025-01-01'))
    result = reader.run(collateral=0, scenarios=scenarios)
    assert result['earliest']['start_date'] == '2019-09-09'
    assert result['btc_reference']['required'] is True
    assert not any(exchange in {'bybit', 'gateio'} for exchange, _ in reader.calls)


def test_optional_scenario_does_not_add_a_reference_requirement(reader):
    """A USD-only scenario remains optional even when the base uses BTC collateral."""
    reader.local['bybit', True] = (stamp('2019-09-08'), stamp('2025-01-01'))
    result = reader.run(scenarios=[{'exchanges': ['hyperliquid'],
        'overrides': {'backtest.btc_collateral_target_ratio': 0}}])
    assert result['earliest']['start_date'] == '2019-09-09'
    assert not any(exchange == 'hyperliquid' for exchange, _ in reader.calls)


@pytest.mark.parametrize('source', [False, True])
def test_btc_floor_includes_partial_day_and_warmup_but_retains_multicoin_semantics(reader, source):
    """An old coin cannot precede BTC; a newer coin still does not determine 1st."""
    reader.local['bybit', source] = (stamp('2019-09-08T17:57:00'), stamp('2025-01-01'))
    result = reader.run(source=source)
    assert result['earliest']['start_date'] == '2019-09-09'
    assert result['all_markets']['start_date'] == '2024-01-02'
    assert result['pair_count'] == 2  # Reference-only BTC is not a trading pair.
    assert 'internal gaps' in result['btc_reference']['detail']


@pytest.mark.parametrize('value', [None, (None, None), (0, 1), (3, 2),
                                   (stamp('2019-09-08'), stamp('2024-12-30')),
                                   ValueError('corrupt fixture')])
def test_missing_corrupt_or_short_btc_does_not_return_an_unsafe_date(reader, value):
    """Unknown bounds and a missing tail cannot justify the suggested date."""
    reader.local['bybit', True] = value
    result = reader.run()
    for mode in ('earliest', 'all_markets'):
        assert result[mode]['available'] is False
        assert result[mode]['start_date'] is None
        assert 'BTC' in result[mode]['detail']


@pytest.mark.parametrize('combined,offline_mode,external_fallback',
                         [(False, False, False), (False, True, True), (True, False, True)])
def test_binance_fallback_uses_the_same_storage_kind_as_native_execution(reader, combined, offline_mode, external_fallback):
    """Online direct fallback must not pretend to use an external source folder."""
    reader.local['binanceusdm', external_fallback] = (stamp('2019-09-08'), stamp('2025-01-01'))
    result = reader.run(exchanges=['bybit', 'hyperliquid'] if combined else ['bybit'], offline_mode=offline_mode)
    assert result['earliest']['start_date'] == '2019-09-09'
    assert ('binanceusdm', external_fallback) in reader.calls


def test_combined_dataset_can_use_one_selected_btc_venue(reader):
    """Combined BTC is shared; a later venue must not postpone the common reference."""
    reader.local['bybit', True] = (stamp('2019-09-08'), stamp('2025-01-01'))
    reader.local['hyperliquid', True] = (stamp('2023-01-01'), stamp('2025-01-01'))
    result = reader.run(exchanges=['bybit', 'hyperliquid'])
    assert result['earliest']['start_date'] == '2019-09-09'


def test_explicit_scenario_venue_needs_its_own_usable_reference(reader):
    """A suite dataset cannot borrow BTC from an unrelated selected venue."""
    reader.local['bybit', True] = (stamp('2019-09-08'), stamp('2025-01-01'))
    assert not reader.run(scenarios=[{'exchanges': ['hyperliquid']}])['earliest']['available']


def test_suite_subset_requires_each_native_individual_dataset(reader):
    """A two-venue subset is not a combined BTC pool in native Suite preparation."""
    reader.local['bybit', True] = (stamp('2019-09-08'), stamp('2025-01-01'))
    result = reader.run(exchanges=['bybit', 'hyperliquid', 'gateio'],
                        scenarios=[{'exchanges': ['bybit', 'hyperliquid']}])
    assert not result['earliest']['available']


def test_suite_base_exchange_selection_keeps_combined_reference(reader):
    """An explicit base selection still uses the shared combined BTC source."""
    reader.local['bybit', True] = (stamp('2019-09-08'), stamp('2025-01-01'))
    result = reader.run(exchanges=['bybit', 'hyperliquid'],
                        scenarios=[{'exchanges': ['hyperliquid', 'bybit']}])
    assert result['earliest']['start_date'] == '2019-09-09'


def test_btc_warmup_after_end_is_unavailable(reader):
    """A reference that leaves no simulation period does not produce a date."""
    reader.local['bybit', True] = (stamp('2025-01-01'), stamp('2025-01-01'))
    result = reader.run()
    assert not result['earliest']['available']
    assert 'after the configured end' in result['earliest']['detail']


def test_long_native_warmup_is_added_once_before_utc_day_rounding(reader):
    """A 60001-minute warmup preserves its partial day instead of suggesting missing BTC."""
    reader.local['bybit', True] = (stamp('2019-09-08T17:57:00'), stamp('2025-01-01'))
    assert reader.run(warmup=60001)['earliest']['start_date'] == '2019-10-21'


def test_source_bounds_read_only_boundary_days_with_native_precedence(tmp_path):
    """Large histories require only two file reads; alias and NPZ precedence stay native."""
    calls = []
    first = stamp('2019-09-08T17:57:00')
    last = stamp('2025-01-01')
    for alias in ('BTC', 'BTC_USDT:USDT'):
        directory = tmp_path / 'bybit/1m' / alias
        directory.mkdir(parents=True)
        for name in ('2019-09-08.npy', '2019-09-08.npz', '2020-01-01.npy', '2025-01-01.npy'):
            (directory / name).write_bytes(b'unchanged')

    class Frame(dict):
        """Minimal native-loader frame sufficient for boundary timestamps."""
        empty = False

    def load(path, *, repair_duplicates_on_disk):
        """Reject duplicate repair and any interior-day read."""
        from pathlib import Path
        path = Path(path)
        assert repair_duplicates_on_disk is False
        assert path.parent.name == 'BTC'
        assert path.name in ('2019-09-08.npz', '2025-01-01.npy')
        calls.append(path)
        value = first if path.name.startswith('2019') else last
        return Frame(timestamp=SimpleNamespace(min=lambda: value, max=lambda: value))

    modules = {'to_standard_exchange_name': lambda ex: ex,
               'source_directory_candidates': lambda *_: ['BTC', 'BTC_USDT:USDT'], 'load_ohlcv_data': load}
    assert _source_btc_bounds(tmp_path, 'bybit', 'BTC/USDT:USDT', modules) == (first, last)
    assert len(calls) == 2
    assert all(path.read_bytes() == b'unchanged' for path in tmp_path.rglob('*') if path.is_file())


@pytest.mark.parametrize('directory_link', [False, True])
def test_source_bounds_never_follow_boundary_links_outside_the_source(tmp_path, directory_link):
    """Read-only suggestions keep daily files beneath the approved candle root."""
    root = tmp_path / 'source'
    parent = root / 'bybit/1m'
    parent.mkdir(parents=True)
    outside = tmp_path / 'outside'
    outside.mkdir()
    (outside / '2020-01-01.npy').write_bytes(b'not a permitted candle')
    if directory_link:
        (parent / 'BTC').symlink_to(outside, target_is_directory=True)
    else:
        (parent / 'BTC').mkdir()
        (parent / 'BTC/2020-01-01.npy').symlink_to(outside / '2020-01-01.npy')
    modules = {'to_standard_exchange_name': lambda ex: ex,
               'source_directory_candidates': lambda *_: ['BTC'],
               'load_ohlcv_data': lambda *args, **kwargs: pytest.fail('outside source was read')}
    assert _source_btc_bounds(root, 'bybit', 'BTC', modules) is None
