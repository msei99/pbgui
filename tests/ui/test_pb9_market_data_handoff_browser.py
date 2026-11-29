"""Real shared Readiness and Market Data controls with isolated API fixtures."""

import json
import mimetypes
from pathlib import Path
from urllib.parse import urlencode, urlsplit, parse_qs

from browser_driver import sync_browser
from fastapi import Request
import pytest

from api.page_templates import render_page_urls
from tests.ui.test_optimize_v9_browser import native_page

ROOT = Path(__file__).resolve().parents[2]
HISTORY = {'start_date': '2024-12-05', 'end_date': '2026-11-27', 'source_dir': '/fixture/ohlcv',
           'exchanges': [{'exchange': venue, 'coins': ['BTC', 'HYPE']} for venue in ['bybit', 'hyperliquid']]}


def test_readiness_opens_market_data_without_starting_or_losing_draft(native_page):
    """The actual disabled PB9 control now transfers the full request without POSTing."""
    page, _, errors, calls, _ = native_page
    page.route('**/ohlcv-preflight', lambda route: route.fulfill(json={
        'runtime': 'pb9', 'summary': {'preload_supported': False, 'preload_label': 'Use Market Data'},
        'request': {}, 'universe': {}, 'exchanges': [], 'market_data': HISTORY}))
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value === '1000'")
    page.locator('#opted-starting-balance').fill('2345')
    page.locator('#opted-starting-balance').press('Tab')
    page.evaluate("window.open = (...args) => { window.historyOpenArgs = args; };")
    page.locator('#opted-sidebar-ohlcv-preflight-btn').click()
    page.locator('[data-action="market-data"]').click()
    opened = page.evaluate('window.historyOpenArgs')
    assert json.loads(parse_qs(urlsplit(opened[0]).query)['ohlcv_request'][0]) == HISTORY
    assert urlsplit(opened[0]).path == '/api/market-data/main_page'
    assert opened[1:] == ['_blank', 'noopener']
    assert page.locator('#opted-starting-balance').input_value() == '2345'
    assert not any('/ohlcv-preload' in path for path in calls)
    assert not errors


@pytest.mark.parametrize('prefix', ['', '/mounted'])
def test_market_data_prefills_both_existing_forms_and_restores_context(prefix):
    """Bybit and Hyperliquid use their real builders; no acquisition happens on entry."""
    template = render_page_urls(Request({'type': 'http', 'root_path': prefix}),
        (ROOT / 'frontend/market_data_main.html').read_text(), '/api/market-data')
    for key in ('VERSION', 'SERIAL', 'NAV_HASH'):
        template = template.replace('%%' + key + '%%', 'test')
    frame = (ROOT / 'frontend/hl_data_actions.html').read_text().replace('__HLDA_ROOT__', 'fixture_hlda')
    frame = frame.replace('__HLDA__', 'fixture_hlda_').replace('data-initial-section=""', 'data-initial-section="build"')
    frame = render_page_urls(Request({'type': 'http', 'root_path': prefix}), frame, '/api')
    posts, errors = [], []

    def serve(route):
        """Use only bundled assets and invented public market metadata."""
        path = urlsplit(route.request.url).path.removeprefix(prefix)
        if route.request.method != 'GET' and path != '/api/token-refresh':
            posts.append(path)
        if path == '/api/market-data/main_page':
            route.fulfill(content_type='text/html', body=template)
        elif path == '/api/market-data/data-actions/hyperliquid':
            route.fulfill(content_type='text/html', body=frame)
        elif path.startswith('/app/'):
            asset = (ROOT / 'frontend' / path.removeprefix('/app/')).resolve()
            assert asset.is_relative_to(ROOT / 'frontend')
            route.fulfill(status=200 if asset.is_file() else 404, body=asset.read_bytes() if asset.is_file() else b'',
                          content_type=mimetypes.guess_type(asset.name)[0] or 'application/octet-stream')
        elif '/best-1m/info/' in path:
            route.fulfill(json={'success': True, 'exchange': path.rsplit('/', 1)[1], 'coins': ['BTC', 'HYPE'],
                               'hint': '', 'refetch_label': '', 'distributed_hosts': []})
        elif path.endswith('/build-ohlcv-info'):
            route.fulfill(json={'eligible_coins': ['BTC', 'HYPE'], 'coins_with_downloaded_history': []})
        elif path.endswith('/l2book-download-info'):
            route.fulfill(json={'coins': ['BTC', 'HYPE'], 'has_aws_creds': False})
        elif '/settings/' in path:
            route.fulfill(json={'exchange': path.rsplit('/', 1)[1], 'coin_options': ['BTC', 'HYPE'],
                'enabled_coins': ['BTC', 'HYPE'], 'missing_saved_coins': [], 'coin_data_available': True, 'settings': {}})
        else:
            route.fulfill(json={})

    with sync_browser() as runner:
        browser = runner.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': 1440, 'height': 1000})
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.route('**/*', serve)
            page.route_web_socket('**/*', lambda socket: socket.on_message(lambda message: None))
            url = 'http://history.test' + prefix + '/api/market-data/main_page?' + urlencode({'ohlcv_request': json.dumps(HISTORY)}) + '#best1m-panel'
            page.goto(url)
            page.wait_for_function("document.querySelectorAll('#best1m-coin-picker .selected').length === 2")
            assert page.locator('#best1m-start-date').input_value() == '2024-12-05'
            assert page.locator('#best1m-end-date').input_value() == '2026-11-27'
            page.locator('#best1m-start-date').fill('2024-12-06')
            page.locator('#ohlcv-editor-request button').nth(1).click()
            page.wait_for_function("document.getElementById('best1m-hyperliquid-frame').contentDocument?.querySelector('[id$=build-sd]')?.value === '2024-12-05'")
            assert page.evaluate("document.getElementById('best1m-hyperliquid-frame').contentDocument.querySelectorAll('.hlda-coin-row.selected').length") == 2
            assert not posts
            # Even an explicit Build click must not turn an empty handoff into All.
            page.evaluate("""() => {
              const doc = document.getElementById('best1m-hyperliquid-frame').contentDocument;
              doc.querySelector('[data-action=build-clear-selection]').click();
              doc.querySelector('[data-action=submit-build]').click();
            }""")
            page.wait_for_function("document.getElementById('best1m-hyperliquid-frame').contentDocument.querySelector('[id$=build-msg]').textContent.includes('Select the requested coins')")
            assert not posts
            page.reload()
            page.wait_for_function("document.getElementById('page-exchange').value === 'hyperliquid'")
            page.wait_for_function("document.getElementById('best1m-hyperliquid-frame').contentDocument?.querySelector('[id$=build-sd]')?.value === '2024-12-05'")
            assert not errors
        finally:
            browser.close()


@pytest.mark.parametrize('change', ['bad_date', 'duplicate_exchange', 'control', 'large'])
def test_handoff_validation_rejects_untrusted_fields(native_page, change):
    """Navigation requests cannot introduce malformed dates, controls or unbounded data."""
    page, *_ = native_page
    value = json.loads(json.dumps(HISTORY))
    if change == 'bad_date':
        value['start_date'] = '2024-02-31'
    elif change == 'duplicate_exchange':
        value['exchanges'].append(value['exchanges'][0])
    elif change == 'control':
        value['exchanges'][0]['coins'] = ['HYPE\n']
    else:
        value['source_dir'] = 'x' * 5000
    assert page.evaluate("value => {try {PBGuiEditorShared.normalizeMarketDataRequest(value); return false;} catch(error) {return true;}}", value)
