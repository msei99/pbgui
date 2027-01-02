"""Offline checks for the static PBGui GitHub Pages site under a project prefix."""

from pathlib import Path
from urllib.parse import urlsplit

from browser_driver import sync_browser


ROOT = Path(__file__).resolve().parents[2]
SITE = ROOT / 'site'
PUBLIC = {
    'index.html': 'text/html',
    'style.css': 'text/css',
    'site.js': 'text/javascript',
    'support.html': 'text/html',
    'videos.html': 'text/html',
    'support.js': 'text/javascript',
    'data/trading-performance.json': 'application/json',
    'assets/pbgui.svg': 'image/svg+xml',
    'assets/cluster-sync.jpg': 'image/jpeg',
    'assets/take-control.jpg': 'image/jpeg',
}


def test_homepage_under_project_prefix():
    """Serve only public assets and check mobile layout and both copy paths."""
    assert (SITE / 'assets/pbgui.svg').read_bytes() == (ROOT / 'frontend/pbgui.svg').read_bytes()
    errors = []
    with sync_browser() as driver:
        browser = driver.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': 1440, 'height': 900})
            page.on('pageerror', lambda error: errors.append(str(error)))

            def respond(route):
                """Block external requests and unexpected assets, even for a root-relative URL."""
                url = urlsplit(route.request.url)
                name = url.path.removeprefix('/pbgui/') or 'index.html'
                if url.netloc != 'example.test' or not url.path.startswith('/pbgui/') or name not in PUBLIC:
                    errors.append(url.path)
                    route.fulfill(status=404, body='')
                    return
                route.fulfill(content_type=PUBLIC[name], body=(SITE / name).read_bytes())

            page.route('**/*', respond)
            page.goto('https://example.test/pbgui/')
            page.wait_for_function('Array.from(document.images).every(img => img.naturalWidth > 0)')
            assert page.locator('#copy').is_visible()
            for width in (1440, 1024, 941, 768, 501, 390, 320):
                page.set_viewport_size({'width': width, 'height': 860})
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth'), width
                assert page.evaluate("""Array.from(document.querySelectorAll('a[href^="#"]'))
                    .every(a => document.getElementById(a.hash.slice(1)))""")
                assert page.locator('.trailer').is_visible()
                assert page.locator('.web code').is_visible()
                assert not page.locator('.cli code').is_visible()

            page.evaluate("""Object.defineProperty(navigator, 'clipboard', {configurable: true,
                value: {writeText: async value => { window.copied = value; }}})""")
            page.locator('#copy').click()
            command = page.evaluate('window.copied')
            assert command == ('bash <(curl -fsSL https://raw.githubusercontent.com/'
                               'msei99/pbgui/refs/heads/stable/setup/master_installer.sh)')
            assert command in (ROOT / 'README.md').read_text()
            page.locator('label', has_text='Terminal').click()
            assert page.locator('.cli code').is_visible()
            assert not page.locator('.web code').is_visible()
            page.locator('#copy').click()
            assert page.evaluate('window.copied') == command + ' --cli'
            page.evaluate('navigator.clipboard.writeText = async () => {throw new Error("denied")}')
            page.locator('#copy').click()
            assert page.evaluate('window.getSelection().toString()') == command + ' --cli'
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            assert page.locator('#learn .episodes article').count() == 2
            page.locator('#learn a[href="videos.html"]').click()
            assert page.url == 'https://example.test/pbgui/videos.html'
            assert page.locator('h1').inner_text() == 'Mastering PBGui.'
            assert page.locator('#basic-course .video-grid article').count() == 6
            assert page.locator('#ai-practice .video-grid article').count() == 4
            assert page.locator('#strategies .video-grid article').count() == 3
            for video in ('A-ncWSQKpsY', 'CXijuTqFb4Y', 'AP1y_jyES_o', '9VCqC_e9tpA',
                          'nW2o_8MCxKo', 'Fq2DcU9o_dA', 'PXrb7LltY04', '2sTH_vQIc_g',
                          '81S70eQ5KiU', 'CL98SwzJVso'):
                assert page.locator(f'a[href="https://youtu.be/{video}"]').count() == 1
            assert page.locator('a[href$="hype_bybit_ema.json"]').count() == 1
            assert page.locator('a[href$="ai-backtests-01/hype_bybit_ema_ai_02.json"]').count() == 1
            for width in (1440, 1024, 941, 768, 501, 390, 320):
                page.set_viewport_size({'width': width, 'height': 860})
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth'), width
                assert page.evaluate("""Array.from(document.querySelectorAll('a[href^="#"]'))
                    .every(a => document.getElementById(a.hash.slice(1)))""")
            page.locator('a[href="#ai-practice"]').click()
            assert page.url.endswith('#ai-practice')
            assert page.locator('#ai-title').is_visible()
            page.locator('header nav a', has_text='Support PBGui').click()
            page.wait_for_function("document.querySelectorAll('tbody tr').length === 18")
            assert page.locator('#title').inner_text() == 'Help keep\nPBGui free.'
            assert not errors
        finally:
            browser.close()


def test_support_page_sorting_stale_values_and_mobile_layout():
    """Render only local fixtures, preserve hashes and disclose failed values."""
    import json
    from datetime import datetime, timezone

    now = datetime.now(timezone.utc).isoformat()
    fixture = {'schema_version': 1, 'generated_at': now, 'accounts': []}
    for name, roi, source in [('Low', -2, 'verified'), ('High', 12, 'verified'), ('Old', 99, 'api_error'), ('Unknown', None, 'http_error')]:
        fixture['accounts'].append({'name': name, 'provider': 'bybit', 'identifier': name,
            'url': 'https://www.bybit.com/en/copyTrade/trade-center/detail?leaderMark=test',
            'group': 'classic', 'verified_at': now if roi is not None else None,
            'source_status': source, 'metrics': None if roi is None else {'roi_pct': roi, 'drawdown_pct': 3}})
    errors = []
    with sync_browser() as driver:
        browser = driver.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': 1440, 'height': 900})
            page.on('pageerror', lambda error: errors.append(str(error)))

            def respond(route):
                """Fulfill only the static site and synthetic public snapshot."""
                url = urlsplit(route.request.url)
                name = url.path.removeprefix('/pbgui/') or 'index.html'
                assert url.netloc == 'example.test' and name in PUBLIC
                if name == 'data/trading-performance.json':
                    route.fulfill(content_type='application/json', body=json.dumps(fixture))
                else:
                    route.fulfill(content_type=PUBLIC[name], body=(SITE / name).read_bytes())

            page.route('**/*', respond)
            page.goto('https://example.test/pbgui/support.html#trading')
            page.wait_for_function("document.querySelectorAll('tbody tr').length === 4")
            assert page.locator('tbody td:first-child').all_text_contents() == ['High ↗', 'Low ↗', 'Old ↗', 'Unknown ↗']
            assert 'Older data' in page.locator('tbody').inner_text()
            assert 'Data unavailable' in page.locator('tbody').inner_text()
            assert '—' in page.locator('tbody tr').last.inner_text()
            for width in (1440, 768, 390, 320):
                page.set_viewport_size({'width': width, 'height': 860})
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth'), width
            page.evaluate("document.querySelector('tbody a').focus(); document.querySelector('.trading-scroll').scrollLeft = 100")
            fixture['accounts'][0]['metrics']['roi_pct'] = 25
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            page.wait_for_function("document.querySelector('tbody a').textContent === 'Low ↗'")
            assert page.evaluate('document.activeElement.dataset.account') == 'bybit:High'
            assert page.evaluate("document.querySelector('.trading-scroll').scrollLeft") == 100
            page.reload()
            page.wait_for_function("document.querySelectorAll('tbody tr').length === 4")
            assert page.evaluate('location.hash') == '#trading'
            assert not errors
        finally:
            browser.close()
