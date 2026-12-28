"""Browser-level regression for duplicate root login submissions."""
from pathlib import Path
from browser_driver import sync_browser


def _security_headers():
    """Use the API header implementation for intercepted local HTML responses."""
    from starlette.datastructures import Headers
    from api import auth

    message = {"status": 200, "headers": [(b"content-type", b"text/html")]}
    auth._apply_browser_security_headers({}, message)
    return dict(Headers(raw=message["headers"]))


def test_delayed_login_accepts_one_submission_and_recovers():
    """Rapid form submissions send one request and restore input on rejection."""
    html = (Path(__file__).resolve().parents[2] / 'frontend/root_login.html').read_text()
    html = html.replace('%%API_ORIGIN%%', 'http://pbgui.test')
    with sync_browser() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page()
        pending = []
        page.route('http://pbgui.test/', lambda route: route.fulfill(headers=_security_headers(), body=html))
        page.route('**/api/auth/login', lambda route: pending.append(route))
        page.route('**/app/pbgui.svg*', lambda route: route.fulfill(
            content_type='image/svg+xml',
            body=(Path(__file__).resolve().parents[2] / 'frontend/pbgui.svg').read_bytes()))
        page.goto('http://pbgui.test/')
        page.wait_for_function("document.querySelector('.brand img').naturalWidth === 36")
        page.locator('#password').fill('isolated-test-value')
        page.evaluate("""() => {
            const form = document.getElementById('login-form');
            form.dispatchEvent(new Event('submit', {cancelable:true}));
            form.dispatchEvent(new Event('submit', {cancelable:true}));
        }""")
        page.wait_for_timeout(150)
        assert len(pending) == 1
        assert page.locator('#password').is_disabled()
        pending[0].fulfill(status=401, json={'detail': 'Invalid password'})
        page.wait_for_function("!document.getElementById('password').disabled")
        assert page.locator('#banner').inner_text() == 'Invalid password'
        browser.close()


def test_local_recovery_help_uses_no_reset_endpoint(monkeypatch):
    """Serve the actual root response and operate recovery help without submitting a login."""
    from starlette.requests import Request
    from api import auth

    monkeypatch.setattr(auth, "_password_state", lambda: {"required": True, "error": None})
    request = Request({"type": "http", "method": "GET", "scheme": "http", "path": "/",
                       "headers": [(b"host", b"pbgui.test")], "query_string": b""})
    response = auth.build_root_entry_response(request)
    assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
    with sync_browser() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page()
        calls = []
        page.route("http://pbgui.test/", lambda route: route.fulfill(
            content_type="text/html", body=response.body.decode()))
        page.route("**/api/**", lambda route: calls.append(route))
        page.goto("http://pbgui.test/")
        button = page.locator("#forgot-password")
        help_text = page.locator("#reset-help")
        for width in (320, 1024):
            page.set_viewport_size({"width": width, "height": 420})
            assert not help_text.is_visible()
            button.click()
            assert button.get_attribute("aria-expanded") == "true"
            assert "./pbgui.sh reset-password" in help_text.inner_text()
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            button.press("Enter")
            assert not help_text.is_visible()
        assert not calls
        browser.close()


def test_stage_one_csp_allows_local_charts_and_blocks_foreign_scripts():
    """Exercise the enforced policy entirely through intercepted browser requests."""
    plotly = Path(__file__).resolve().parents[2] / "frontend/plotly.min.js"
    html = """
    <div id="plot"></div>
    <script>
      window.blocked = [];
      document.addEventListener("securitypolicyviolation", e => blocked.push(e.blockedURI));
    </script>
    <script src="/app/plotly.min.js"></script>
    <script src="http://foreign.test/script.js"></script>
    <script>Plotly.newPlot("plot", [{x:[1,2], y:[2,3]}], {width:300,height:200});</script>
    """
    with sync_browser() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page()
        fetched = []

        def handle(route):
            """Fulfil every URL locally, including any unexpected script request."""
            url = route.request.url
            fetched.append(url)
            if url == "http://pbgui.test/":
                route.fulfill(headers=_security_headers(), body=html)
            elif url == "http://pbgui.test/app/plotly.min.js":
                route.fulfill(path=plotly)
            else:
                route.fulfill(content_type="text/javascript", body="window.foreignScriptLoaded=true")

        page.route("**/*", handle)
        page.goto("http://pbgui.test/")
        page.wait_for_function("document.querySelector('#plot .main-svg') && window.blocked.length > 0")
        assert "http://foreign.test/script.js" not in fetched
        assert page.evaluate("() => !window.foreignScriptLoaded && blocked.some(url => url.startsWith('http://foreign.test'))")
        browser.close()
