"""Exercise the Hyperliquid Limits layout and navigation with isolated API responses."""

from pathlib import Path
from urllib.parse import urlparse

import pytest

ROOT = Path(__file__).resolve().parents[2]


def test_limits_sidebar_preserves_filter_selection_and_live_values():
    """The shared shell retains all columns, history and URL state across reloads."""
    browser_api = __import__('browser_driver')
    html = (ROOT / 'frontend/hl_limits.html').read_text()
    for marker, value in {'API_BASE': '/api/test', 'VERSION': 'test', 'SERIAL': '1', 'NAV_HASH': 'test'}.items():
        html = html.replace('%%' + marker + '%%', value)
    html = html.replace('<nav id="topnav">', '<nav id="topnav" style="height:52px;min-height:52px">')
    accounts = [
        {'users': ['active-wallet'], 'bots': [{'name': 'test-bot', 'host': 'test-vps', 'pb_version': '8'}],
         'hosts': ['test-vps'], 'used': 1234, 'cap': 5000, 'sampled_at': 100, 'state': 'ok',
         'remaining_changes': {'5m':{'since': 50, 'delta': -1200}, '1h':{'since':45,'delta':21},
                               '24h':{'since':40,'delta':0}}},
        {'users':['wallet2'], 'bots':[], 'hosts':[], 'used':2, 'cap':100, 'sampled_at':99,
         'remaining_changes':{'5m':{'since':49,'delta':12},'1h':{'since':40,'delta':-20}}},
        {'users':['wallet10'], 'bots':[], 'hosts':[], 'used':20, 'cap':20, 'sampled_at':98,
         'remaining_changes':{'5m':{'since':48,'delta':0}}},
        {'users': ['idle-wallet'], 'bots': [], 'hosts': [], 'state': 'idle'},
    ]
    errors = []
    with browser_api.sync_browser() as driver:
        browser = driver.chromium.launch(headless=True)
        page = browser.new_page(viewport={'width': 1440, 'height': 900})
        page.set_default_timeout(7000)
        page.route_web_socket('**/*', lambda socket: socket.on_message(lambda message: None))
        page.on('pageerror', lambda error: errors.append(str(error)))

        def respond(route):
            """Serve local assets and deterministic data without production network access."""
            path = urlparse(route.request.url).path
            if path == '/':
                route.fulfill(content_type='text/html',body='''<nav id="topnav"></nav><script>
                window.PBGUI_NAV_CONFIG={current:'welcome',authenticated:true,apiBase:'/api/test'};
                </script><script src="/app/pbgui_nav.js"></script>''')
            elif path == '/api/vps-manager/hyperliquid-limits/main_page':
                route.fulfill(body=html, content_type='text/html')
            elif path == '/api/help/index':
                route.fulfill(json=[dict(file='49_hyperliquid_limits',title='Hyperliquid Limits')])
            elif path == '/api/help/content':
                route.fulfill(json=dict(content='# Hyperliquid Limits'))
            elif path.startswith('/app/'):
                asset = ROOT / 'frontend' / path.removeprefix('/app/')
                if not asset.is_file():
                    return route.fulfill(status=404,body='')
                route.fulfill(body=asset.read_bytes(), content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
            elif path == '/api/test/user-rate-limits':
                route.fulfill(json={'accounts': accounts})
            elif path == '/api/test/user-rate-limits/history/active-wallet':
                if 'days=30' in route.request.url:
                    route.fulfill(json={'samples':[dict(sampled_at=1700000000+i*300, used=27000+i//60,
                                                         cap=28098) for i in range(8640)]})
                else:
                    route.fulfill(json={'samples': [{'sampled_at': 100, 'used': 1234, 'cap': 5000}]})
            else:
                route.fulfill(json={})

        page.route('**/*', respond)
        page.goto('http://limits.test/')
        page.locator('.nav-group-btn[data-group="information"]').click()
        page.locator('.nav-item[data-page="info_hl_limits"]').click()
        page.wait_for_url('**/api/vps-manager/hyperliquid-limits/main_page')
        before = page.url
        page.locator('#pbgui-guide-btn').click()
        page.wait_for_function("document.getElementById('pbgui-shared-help-ovl')?.getAttribute('aria-hidden')==='false'")
        assert page.url == before
        page.locator('#pbgui-shared-help-close').click()
        browser_api.expect(page.locator('#rows tr')).to_have_count(4)
        browser_api.expect(page.locator('#sidebar #summary')).to_contain_text('4 wallets')
        assert page.locator('thead th').count() == 11
        assert page.locator('#rows tr').first.locator('td').count() == 11
        browser_api.expect(page.locator('#rows')).to_contain_text("1'234")
        assert page.locator('thead th').first.evaluate('(e) => getComputedStyle(e).position') == 'sticky'
        assert page.locator('#rows td:nth-child(6)').all_text_contents() == ["↓ −1'200", "—", "→ 0", "↑ +12"]
        assert page.locator('#rows td:nth-child(7)').all_text_contents() == ["↑ +21", "—", "—", "↓ −20"]
        assert page.locator('#rows td:nth-child(8)').all_text_contents() == ["→ 0", "—", "—", "—"]
        # A falling trend can coexist with a positive remaining balance.
        assert page.locator('#rows').evaluate('''body => Array.from(body.rows, row =>
            getComputedStyle(row.cells[4]).color)''') == [
                'rgb(104, 211, 145)', 'rgb(148, 163, 184)', 'rgb(252, 129, 129)', 'rgb(104, 211, 145)']
        assert page.locator('#rows td.change').first.evaluate('e=>getComputedStyle(e).color') == 'rgb(252, 129, 129)'
        for index in range(11):
            button = page.locator('thead th button').nth(index)
            button.click()
            assert page.locator('th[aria-sort="ascending"]').count() == 1
            if index == 6:
                assert 'wallet2' in page.locator('#rows tr').first.inner_text()
            if index == 4:
                assert 'wallet10' in page.locator('#rows tr').first.inner_text()
            button.click()
            assert page.locator('th[aria-sort="descending"]').count() == 1
        change = page.locator('thead th button').nth(5)
        change.click()
        assert 'active-wallet' in page.locator('#rows tr').first.inner_text()
        change.click()
        assert 'wallet2' in page.locator('#rows tr').first.inner_text()
        assert 'idle-wallet' in page.locator('#rows tr').last.inner_text()
        page.locator('#sidebar-resize').focus()
        page.keyboard.press('Home')
        assert round(page.locator('#sidebar').bounding_box()['width']) == 160
        assert page.locator('#sidebar-inner').evaluate('e=>e.scrollWidth<=e.clientWidth')
        page.keyboard.press('End')
        assert round(page.locator('#sidebar').bounding_box()['width']) == 420
        main = page.locator('#main-content').bounding_box()
        assert round(main['x']) == 420 and round(main['x'] + main['width']) == 1440
        page.locator('#filter').fill('test-vps')
        browser_api.expect(page.locator('#rows tr')).to_have_count(1)
        page.locator('#rows tr').click()
        browser_api.expect(page.locator('#chart circle')).to_have_count(2)
        assert page.locator('#detail').bounding_box()['y'] < page.locator('.table-wrap').bounding_box()['y']
        page.reload()
        browser_api.expect(page.locator('#filter')).to_have_value('test-vps')
        assert page.locator('th[aria-sort="descending"]').inner_text() == 'Δ 5 min'
        browser_api.expect(page.locator('#rows tr.is-selected')).to_have_count(1)
        browser_api.expect(page.locator('#chart circle')).to_have_count(2)
        assert round(page.locator('#sidebar').bounding_box()['width']) == 420
        page.locator('#range').select_option('30')
        browser_api.expect(page.locator('#chart polyline')).to_have_count(2)
        assert 'days=30' in page.url
        page.reload()
        browser_api.expect(page.locator('#range')).to_have_value('30')
        browser_api.expect(page.locator('#detail-meta')).to_contain_text('8640 samples')
        for width in (2896, 780, 740, 390):
            page.set_viewport_size(dict(width=width,height=900))
            page.wait_for_function('''() => {
                const chart=document.getElementById('chart');
                return Math.abs(chart.querySelector('line').x2.baseVal.value-chart.clientWidth+14)<1;
            }''')
            assert page.locator('#chart').evaluate('''e=>{
                const ticks=Array.from(e.querySelectorAll('text')).slice(5).map(t=>t.getBBox());
                return ticks.every((v,i)=>!i || ticks[i-1].x+ticks[i-1].width<v.x);
            }''')
            assert page.locator('#chart text').first.evaluate('e=>e.getScreenCTM().a===e.getScreenCTM().d')
            assert page.locator('#chart').evaluate('''e=>Array.from(e.querySelectorAll("text")).every(t=>
                t.getBBox().x>=-1 && t.getBBox().x+t.getBBox().width<=e.clientWidth+1)''')
        page.locator('#chart').hover()
        browser_api.expect(page.locator('#reading')).to_contain_text("Cap 28'098")
        accounts[0]['used'] = 1500
        page.evaluate('load()')
        browser_api.expect(page.locator('#rows')).to_contain_text("1'500")
        browser_api.expect(page.locator('#filter')).to_have_value('test-vps')
        assert page.locator('th[aria-sort="descending"]').inner_text() == 'Δ 5 min'
        browser_api.expect(page.locator('#rows tr.is-selected')).to_have_count(1)
        assert page.locator('#rows tr.is-selected td').nth(4).evaluate('e=>getComputedStyle(e).color') == 'rgb(104, 211, 145)'
        page.set_viewport_size({'width': 390, 'height': 800})
        assert round(page.locator('#sidebar').bounding_box()['width']) == 390
        main = page.locator('#main-content').bounding_box()
        assert main['height'] >= 120 and main['y'] + main['height'] <= 801
        assert not errors
        browser.close()
