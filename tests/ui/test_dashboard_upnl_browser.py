"""Exchange position valuation survives candle updates and position-only events."""

import json
from pathlib import Path
from urllib.parse import urlparse

import pytest
from browser_driver import expect, sync_browser

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize('side', ['long', 'short'])
def test_orders_header_retains_exchange_upnl(side):
    """Real chart candles must not substitute last-trade estimates for exchange uPnL."""
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page(viewport={'width': 1200, 'height': 800})
            page.set_default_timeout(5000)
            errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.route('**/*', lambda route: route.abort())
            page.set_content('<div id="orders" style="height:500px"></div>')
            page.add_script_tag(path=str(ROOT / 'frontend/vendor/lightweight-charts.standalone.production.js'))
            page.add_script_tag(path=str(ROOT / 'frontend/dashboard_render.js'))
            page.evaluate('''side => {
                window.position={entry:1288.03,size:28.229,side,upnl:-57.3224};
                window.ctrl=DashRender.buildOrders(document.getElementById('orders'),{
                    user:'fixture',symbol:'ETHUSDC',position,orders:[],current_price:1284.7,
                    candles:[{t:1700000000000,o:1288,h:1290,l:1280,c:1284.7,v:10}]
                },{timeframe:'1m'});
            }''', side)
            label = page.locator('.do-pos-info')
            expect(label).to_contain_text('uPnL: -57.32')
            page.evaluate('() => ctrl.updateCandle([1700000060000,1284,1290,1280,1281,10])')
            expect(label).to_contain_text('uPnL: -57.32')
            page.evaluate('() => ctrl.setData([{t:1700000000000,o:1288,h:1290,l:1280,c:1282,v:10}],"1m")')
            expect(label).to_contain_text('uPnL: -57.32')
            for raw, expected in [(-34.74, '-34.74'), ('-12.30', '-12.30'), (0, '+0.00'),
                                  (None, '—'), ('', '—'), (True, '—')]:
                page.evaluate('upnl => ctrl.updatePosition({...position,upnl})', raw)
                page.evaluate('() => ctrl.updateCandle([1700000060000,1284,1290,1280,1281,10])')
                expect(label).to_contain_text('uPnL: ' + expected)
            for raw in ['undefined', 'NaN', 'Infinity']:
                page.evaluate('() => ctrl.updatePosition({...position,upnl:' + raw + '})')
                expect(label).to_contain_text('uPnL: —')
            page.evaluate('() => {ctrl.updatePosition(null);ctrl.updateCandle([1700000120000,1284,1290,1280,1281,10]);}')
            expect(label).to_have_text('')
            page.evaluate('() => ctrl.destroy()')
            assert errors == []
        finally:
            browser.close()


@pytest.mark.parametrize('surface', ['view', 'editor', 'fragment'])
def test_balance_updates_on_position_only_event(surface):
    """Render actual dashboard surfaces and push a position change without a balance event."""
    from api import dashboard
    from starlette.requests import Request

    config = {'name': 'Valuation', 'rows': 1, 'cols': 1,
              'dashboard_type_1_1': 'BALANCE', 'dashboard_balance_users_1_1': ['ALL']}
    upnl = -34.74
    sockets, errors, requests = [], [], []
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page(viewport={'width': 1200, 'height': 800})
            page.set_default_timeout(5000)
            page.on('pageerror', lambda error: errors.append(str(error)))

            def respond(route):
                """Serve local application code with isolated account snapshots only."""
                path = urlparse(route.request.url).path
                if path == '/fixture':
                    if surface == 'fragment':
                        source = (ROOT / 'frontend/dashboard_balance.html').read_text()
                        for key, value in {'EDIT_MODE': 'false', 'USERS': '["ALL"]',
                                           'ALL_USERS': '["fixture"]', 'INSTANCE_ID': 'upnl',
                                           'POSITION': '1_1', 'HEIGHT': '0'}.items():
                            source = source.replace('%%' + key + '%%', value)
                    else:
                        source = dashboard.get_editor_page(
                            Request({'type': 'http', 'root_path': ''}), name='Valuation',
                            api_base='', view_only=surface == 'view', standalone=True,
                            session=object()).body
                    route.fulfill(content_type='text/html', body=source)
                elif path == '/api/dashboard/balance':
                    requests.append(upnl)
                    route.fulfill(json={'source': 'db', 'totals': {'balance': 7658.87, 'upnl': upnl, 'we': 4.7},
                                        'rows': [{'user': 'fixture', 'date': '2026-12-05',
                                                  'balance': 7658.87, 'upnl': upnl, 'we': 4.7}]})
                elif path.startswith('/api/dashboards/'):
                    route.fulfill(json={'name': 'Valuation', 'config': config})
                elif path == '/api/dashboard/users':
                    route.fulfill(json={'users': ['fixture']})
                elif path.startswith('/app/'):
                    asset = ROOT / 'frontend' / path.removeprefix('/app/')
                    route.fulfill(body=asset.read_bytes() if asset.is_file() else b'',
                                  content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
                else:
                    route.fulfill(json={})

            page.route('**/*', respond)
            page.route_web_socket('**/ws/dashboard', lambda socket: sockets.append(socket))
            page.goto('http://dashboard.test/fixture')
            table = page.locator('.db-table tbody')
            expect(table).to_contain_text('-34.74')
            header = page.locator('.db-table thead th').first
            grip = header.locator('.pbg-column-grip')
            grip.wait_for(state='visible')
            width = header.bounding_box()['width']
            grip.press('ArrowRight')
            count = len(requests)
            upnl = -57.32
            assert sockets
            sockets[-1].send(json.dumps({'type': 'positions_updated', 'user': 'fixture'}))
            expect(table).to_contain_text('-57.32')
            assert header.bounding_box()['width'] == pytest.approx(width + 10, abs=1)
            assert len(requests) > count
            assert errors == []
        finally:
            browser.close()
