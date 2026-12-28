"""The productive PB9 1st/All controls respect optional native BTC references."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone

import pytest

from api.pb8_ohlcv_runtime_helper import _build_start_date_options
from backend.pb9.pb9_ohlcv_probe import constrain_btc_start_dates
from tests.ui.test_optimize_v9_browser import native_page


def _date_options(config, root, reads):
    """Use the real BTC constraint over synthetic trading dates and absent BTC data."""
    def stamp(value):
        """Return UTC fixture timestamps without accessing external metadata."""
        return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp() * 1000)

    def date_string(value):
        """Match native date formatting for the synthetic helper result."""
        return datetime.fromtimestamp(value / 1000, timezone.utc).isoformat()

    class Manager:
        """An empty local BTC market cache must matter only when BTC is required."""
        cc = None

        def __init__(self, exchange, *args, **kwargs):
            """Count reference lookups without allowing a network client."""
            reads.append(exchange)

        async def load_markets(self):
            """No public or authenticated data is acquired by this fixture."""

        def has_coin(self, coin):
            """Model missing local reference metadata."""
            assert coin == 'BTC'
            return False

        async def aclose(self):
            """Retain the real helper's client cleanup contract."""

    @contextmanager
    def offline(config):
        """Fail if a reference lookup attempts online acquisition."""
        assert config == {'backtest': {'offline': True}}
        yield

    exchanges = config['backtest']['exchanges']
    end = stamp(config['backtest']['end_date'])
    options = _build_start_date_options(
        {'HYPE': [{'requested_exchange': exchange, '_available_start_ts': stamp('2025-01-16')}
                  for exchange in exchanges]},
        ['HYPE'], exchanges, 0, end, date_string)
    modules = {'requires_btc_collateral': lambda cfg: cfg['backtest']['btc_collateral_target_ratio'] > 0,
               'to_ccxt_exchange_id': lambda value: value,
               'HLCVManager': Manager, 'simulation_data_policy': offline,
               'ts_to_date': date_string, 'date_to_ts': stamp, 'OfflineDataError': RuntimeError}
    return asyncio.run(constrain_btc_start_dates(options, config=config, exchanges=exchanges,
        warmup_minutes=0, end_ts=end, modules=modules, repo=root))


def assert_calendar_centered(page):
    """The end button stays inside the input when lookup feedback stretches the grid row."""
    field = page.locator('#opted-end-date').bounding_box()
    icon = page.locator('[data-dp="opted-end-date"]').bounding_box()
    assert abs(icon['y'] + icon['height'] / 2 - field['y'] - field['height'] / 2) <= 1
    assert field['x'] <= icon['x'] <= field['x'] + field['width'] - icon['width']


@pytest.mark.parametrize('mode', ['earliest', 'all_markets'])
@pytest.mark.parametrize('collateral', [0, 0.5])
def test_native_date_buttons_do_not_require_btc_for_usd_only_draft(native_page, tmp_path, mode, collateral):
    """Click real unsaved controls and apply only dates permitted by the actual helper."""
    page, _, errors, _, saved = native_page
    submitted, reads, results = [], [], []

    def lookup(route):
        """Run the production guard with isolated inputs, then return its exact result."""
        if route.request.method == 'POST':
            config = route.request.post_data_json['config']
            submitted.append(config)
            with ThreadPoolExecutor(max_workers=1) as executor:
                results.append(executor.submit(_date_options, config, tmp_path, reads).result(timeout=5))
            route.fulfill(json={'job_id': 'optional-btc', 'status': 'queued'})
        else:
            route.fulfill(json={'job_id': 'optional-btc', 'status': 'completed',
                                'result': {'start_date_options': results[-1]}})

    page.route('**/api/optimize-v9/ohlcv-start-dates**', lookup)
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value === '1000'")
    page.locator('#opted-btc-collateral-cap').fill(str(collateral))
    page.locator('#opted-btc-collateral-cap').press('Tab')
    name = 'Set earliest OHLCV start date' if mode == 'earliest' else 'Set common OHLCV start date'
    page.get_by_role('button', name=name, exact=True).click()
    page.wait_for_function('_optOhlcvStartDateRun === null')
    assert_calendar_centered(page)
    assert submitted[0]['backtest']['btc_collateral_target_ratio'] == collateral
    if collateral == 0:
        assert reads == []
        assert page.locator('#opted-start-date').input_value() == '2025-01-16'
        assert results[0]['btc_reference']['required'] is False
    else:
        assert reads
        assert page.locator('#opted-start-date').input_value() == '2025-01-01'
        assert 'BTC reference' in page.locator('#opted-ohlcv-start-status').text_content()
        assert results[0]['btc_reference']['required'] is True
    assert saved == []
    assert errors == []
