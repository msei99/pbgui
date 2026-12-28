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
                               'msei99/pbgui/refs/heads/main/setup/master_installer.sh)')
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
            assert not errors
        finally:
            browser.close()
