"""PB8/PB9 cache views in a real browser, backed by the real read-only routes."""

from contextlib import contextmanager
import mimetypes
from pathlib import Path
from urllib.parse import urlsplit

from browser_driver import sync_browser
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from api import heatmap, market_data
from api.auth import require_auth
from api.page_templates import render_page_urls
from backend.market import passivbot_cache_inventory as caches
from tests.market_data.passivbot_cache_files import ms, snapshot, write_dataset, write_live, write_store

ROOT = Path(__file__).resolve().parents[2]
ROWS = "#inventory-table-wrap tbody tr"
READ_ROUTES = ("/api/market-data/inventory/", "/api/heatmap/")


FAST_UPDATES = """(() => { const start = window.setTimeout.bind(window);
  window.setTimeout = (task, delay, ...args) => start(task, delay === 30000 ? 300 : delay, ...args); })()"""


@contextmanager
def cache_page(width=1440):
    """Open the real page; only cache reads reach the application routes."""
    app = FastAPI()
    app.include_router(market_data.router, prefix="/api")
    app.include_router(heatmap.router, prefix="/api/heatmap")
    app.dependency_overrides[require_auth] = lambda: None
    client = TestClient(app, base_url="http://caches.test")
    template = render_page_urls(Request({"type": "http", "root_path": ""}),
                                (ROOT / "frontend/market_data_main.html").read_text(), "/api/market-data")
    for key in ("VERSION", "SERIAL", "NAV_HASH"):
        template = template.replace("%%" + key + "%%", "test")
    state = {"writes": [], "errors": [], "reads": [], "fail": ""}

    def serve(route):
        """Serve bundled assets, real cache reads and empty answers for the rest."""
        url = urlsplit(route.request.url)
        if route.request.method != "GET" and url.path != "/api/token-refresh":
            state["writes"].append(url.path)
            route.fulfill(json={})
        elif url.path == "/api/market-data/main_page":
            route.fulfill(content_type="text/html", body=template)
        elif url.path.startswith("/app/"):
            asset = (ROOT / "frontend" / url.path.removeprefix("/app/")).resolve()
            assert asset.is_relative_to(ROOT / "frontend")
            route.fulfill(status=200 if asset.is_file() else 404, body=asset.read_bytes() if asset.is_file() else b"",
                          content_type=mimetypes.guess_type(asset.name)[0] or "application/octet-stream")
        elif url.path.startswith(READ_ROUTES):
            state["reads"].append(url.path)
            if state["fail"] and state["fail"] in route.request.url:
                route.fulfill(status=503, json={})
                return
            answer = client.get(url.path + "?" + url.query)
            route.fulfill(status=answer.status_code, body=answer.content, content_type=answer.headers["content-type"])
        else:
            route.fulfill(json={})

    with sync_browser() as runner:
        browser = runner.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={"width": width, "height": 1000})
            page.set_default_timeout(10_000)
            page.on("pageerror", lambda error: state["errors"].append(str(error)))
            page.route("**/*", serve)
            page.route_web_socket("**/*", lambda socket: socket.on_message(lambda message: None))
            yield page, state
        finally:
            browser.close()


def open_view(page, exchange, version):
    """Open one dataset through the same controls a user clicks."""
    page.goto("http://caches.test/api/market-data/main_page")
    page.wait_for_function("document.getElementById('page-exchange')?.options.length > 1")
    page.evaluate("""exchange => { const select = document.getElementById('page-exchange');
      select.value = exchange; select.dispatchEvent(new Event('change', {bubbles: true})); }""", exchange)
    page.locator("#btn-panel-inventory").click()
    page.locator(f"#btn-inventory-view-{version}").click()
    page.wait_for_function("document.getElementById('inventory-title').textContent === '" + version.upper()
                           + " cache' && document.getElementById('inventory-feedback').hidden")


def texts(page, selector=ROWS):
    """Return the visible row texts."""
    return page.evaluate("selector => [...document.querySelectorAll(selector)].map(row => row.innerText)", selector)


def select_row(page, row_id):
    """Click one table row and wait for its heatmap."""
    page.locator(f'{ROWS}[data-row-id="{row_id}"] td').nth(0).click()
    page.wait_for_function("document.getElementById('inventory-heatmap-caption').textContent.startsWith('Heatmap: ')")


@pytest.fixture
def roots(tmp_path, monkeypatch):
    """Create representative PB8 and PB9 stocks."""
    found = {name: tmp_path / name for name in ("pb8", "pb9")}
    for path in found.values():
        (path / "caches").mkdir(parents=True)
    monkeypatch.setattr(caches, "_get_pb8_root_dir", lambda: found["pb8"])
    monkeypatch.setattr(caches, "_get_pb9_root_dir", lambda: found["pb9"])
    monkeypatch.setattr(market_data, "_inventory_tradfi_mapping_statuses", dict)
    write_live(found["pb8"], "bybit", "1m", "ETH_USDT:USDT", "2026-01-01", range(1440))
    for day in ("2026-01-01", "2026-01-02"):
        write_live(found["pb9"], "bybit", "1m", "BTC_USDT:USDT", day, range(1440))
    write_live(found["pb9"], "bybit", "1h", "BTC_USDT:USDT", "2026-01-02", range(24))
    write_store(found["pb9"], "bybit", "BTC/USDT:USDT", 2026, 1, range(3000))
    write_dataset(found["pb9"], "bybit__2__x__abc", {"BTC": {}, "SOL": {"unrecorded": True}}, ms(2026, 1, 1), 2880)
    return found


def test_views_filters_selection_and_reload(roots):
    """Both versions stay separate and a reload restores the whole working context."""
    before = snapshot(roots["pb9"])
    chart_id = "pb9_cache:store:1m|bybit|BTC_USDT:USDT"
    with cache_page() as (page, state):
        open_view(page, "bybit", "pb8")
        assert len(texts(page)) == 1 and "ETH" in texts(page)[0]
        assert not page.locator("#inventory-store-filter").is_visible()

        open_view(page, "bybit", "pb9")
        assert len(texts(page)) == 3
        assert not any("SOL" in row or "Backtest data" in row for row in texts(page))
        assert page.locator('[data-store-filter="dataset"]').count() == 0
        assert "DATASET" not in page.locator("#inventory-table-wrap thead").inner_text().upper()
        assert not page.locator("#btn-inventory-delete-selected").is_visible()
        assert not page.locator("#btn-inventory-queue-action").is_visible()

        page.locator('[data-store-filter="store"]').click()
        assert len(texts(page)) == 1
        select_row(page, chart_id)
        page.locator("#inventory-ohlcv-summary").click()
        page.wait_for_function("document.getElementById('inventory-ohlcv-frame').src.includes('store%3A1m')")
        page.wait_for_function("document.querySelectorAll('#inventory-overview-plot .plot-container').length === 1")
        page.wait_for_function("document.querySelectorAll('#inventory-minute-plot .plot-container').length === 1")

        page.reload()
        page.wait_for_function("document.querySelectorAll('" + ROWS + ".is-selected').length === 1")
        page.wait_for_function("document.getElementById('inventory-ohlcv-details').open")
        assert page.locator("#page-exchange").input_value() == "bybit"
        assert page.locator("#inventory-title").inner_text() == "PB9 cache"
        assert page.evaluate("document.querySelector('[data-store-filter=store]').getAttribute('aria-pressed')") == "true"
        assert page.evaluate("document.querySelector('" + ROWS + ".is-selected').dataset.rowId") == chart_id

        # Selection and filters belong to one exchange and dataset only.
        page.locator("#btn-inventory-view-pb8").click()
        page.wait_for_function("document.getElementById('inventory-title').textContent === 'PB8 cache'")
        assert page.evaluate("document.querySelectorAll('" + ROWS + ".is-selected').length") == 0
        assert not state["writes"] and not state["errors"]
    assert snapshot(roots["pb9"]) == before


def test_automatic_update_keeps_context_and_reports_lost_entries(roots):
    """New candles appear on their own, failures keep data and removals are explained."""
    row_id = "pb9_cache:1m|bybit|BTC_USDT:USDT"
    with cache_page() as (page, state):
        page.add_init_script(FAST_UPDATES)
        open_view(page, "bybit", "pb9")
        select_row(page, row_id)
        count = len([path for path in state["reads"] if path.startswith("/api/heatmap/")])
        page.wait_for_timeout(1000)
        reads = [path for path in state["reads"] if path.startswith("/api/heatmap/")]
        assert len(reads) <= count + 1, "unchanged data must not reload the heatmap"

        write_live(roots["pb9"], "bybit", "1m", "ETH_USDT:USDT", "2026-01-02", range(10))
        page.wait_for_function("document.querySelectorAll('" + ROWS + "').length === 4")
        assert page.evaluate("document.querySelector('" + ROWS + ".is-selected').dataset.rowId") == row_id

        state["fail"] = "/api/"
        page.wait_for_function("document.getElementById('inventory-feedback').textContent.startsWith('Automatic update failed')")
        assert len(texts(page)) == 4
        state["fail"] = ""
        page.wait_for_function("document.getElementById('inventory-feedback').hidden")

        folder = roots["pb9"] / "caches/ohlcv/bybit/1m/BTC_USDT:USDT"
        for path in folder.iterdir():
            path.unlink()
        folder.rmdir()
        page.wait_for_function("document.getElementById('inventory-feedback').textContent.includes('no longer exists')")
        assert len(texts(page)) == 3
        assert not state["writes"] and not state["errors"]


def test_open_chart_follows_new_candles_and_keeps_its_view(roots):
    """An update reaches the open chart without changing zoom, axes, tool or selection."""
    root, row_id = roots["pb9"], "pb9_cache:1m|bybit|BTC_USDT:USDT"
    frame = "document.getElementById('inventory-ohlcv-frame').contentWindow"
    chart = f"{frame}.document.getElementById('chart')"
    shown = f"""(() => {{ const el = {chart}, y = el.layout.yaxis.range;
      return [new Date(el.layout.xaxis.range[0].replace(' ', 'T')).getTime() - new Date('2026-01-01T10:00').getTime(),
        {frame}.document.getElementById('tf-ind').textContent, el.layout.dragmode, ...y]; }})()"""
    points = f"{chart}.data[0].x.filter(x => x >= '2026-01-01T10:00' && x < '2026-01-01T12:00').length"
    with cache_page() as (page, state):
        page.add_init_script(FAST_UPDATES)
        open_view(page, "bybit", "pb9")
        select_row(page, row_id)
        page.locator("#inventory-ohlcv-summary").click()
        page.wait_for_function(f"{chart}?.layout?.xaxis?.range && {chart}.data.length")
        last = f"{chart}.layout.xaxis.range[1].replace('T', ' ').slice(0, 13)"
        assert page.evaluate(last) == "2026-01-02 23"

        # A fully zoomed-out chart grows with its data.
        write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-03", range(60))
        page.wait_for_function(f"{last} === '2026-01-03 00'")

        page.evaluate(f"""() => {frame}.Plotly.relayout({chart},
          {{'xaxis.range': ['2026-01-01T10:00:00.000Z', '2026-01-01T12:00:00.000Z']}})""")
        page.wait_for_function(f"{frame}.document.getElementById('tf-ind').textContent === '1m' && {points} === 120")
        page.evaluate(f"() => {frame}.Plotly.relayout({chart}, {{'yaxis.range': [90, 120], dragmode: 'zoom'}})")
        page.wait_for_timeout(200)
        view = page.evaluate(shown)
        assert view[1:] == ["1m", "zoom", 90, 120]
        write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", [*range(660), *range(670, 1440)])
        page.wait_for_function(f"{points} === 110")
        assert page.evaluate(shown) == view
        assert page.evaluate("document.querySelector('" + ROWS + ".is-selected').dataset.rowId") == row_id

        # A failed update keeps the candles, says so and recovers on its own.
        state["fail"] = "data_only"
        write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", [*range(660), *range(680, 1440)])
        notice = f"{frame}.document.getElementById('loading')"
        page.wait_for_function(f"{notice}.textContent.startsWith('Chart update failed')")
        assert page.evaluate(points) == 110
        state["fail"] = ""
        page.wait_for_function(f"{points} === 100 && {notice}.style.display === 'none'")
        assert page.evaluate(shown) == view

        # The same holds when only the finer candles of the new data fail to load,
        # either with an HTTP error or with a read error reported by the route.
        for failure, before, after in (("http", 100, 90), ("read", 90, 80)):
            loads = []

            def broken(ref, start_day="", end_day="", native=caches.load_candles):
                """Fail only for the bounded windows of finer candles."""
                if start_day:
                    loads.append(start_day)
                    raise OSError("unreadable")
                return native(ref, start_day, end_day)

            with pytest.MonkeyPatch.context() as patch:
                if failure == "http":
                    state["fail"] = "/chart/ohlcv/layers"
                else:
                    patch.setattr(caches, "load_candles", broken)
                write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-01",
                           [*range(660), *range(780 - after, 1440)])
                page.wait_for_function(f"{notice}.textContent.startsWith('Chart update failed')"
                                       f" && {notice}.style.display === 'block'")
                page.wait_for_timeout(800)  # several repeated attempts
                assert page.evaluate(points) == before
                assert page.evaluate(shown) == view
                assert failure == "http" or len(loads) > 1
                state["fail"] = ""
            page.wait_for_function(f"{points} === {after} && {notice}.style.display === 'none'")
            assert page.evaluate(shown) == view

        # A failed heatmap request is repeated although the files stay unchanged.
        state["fail"] = "/overview"
        write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-03", range(90))
        page.wait_for_function("document.getElementById('inventory-heatmap-feedback').textContent.includes('503')")
        state["fail"] = ""
        page.wait_for_function("document.getElementById('inventory-heatmap-feedback').hidden")
        assert not state["writes"] and not state["errors"]


@pytest.mark.parametrize("width", [700, 1440])
def test_controls_fit_narrow_windows_and_sidebars(roots, width):
    """Dataset buttons and filters stay reachable at every supported width."""
    with cache_page(width) as (page, state):
        open_view(page, "bybit", "pb9")
        for sidebar in (160, 240, 420) if width > 760 else (240,):
            page.evaluate("width => document.documentElement.style.setProperty('--sidebar-w', width + 'px')", sidebar)
            overflow = page.evaluate("""() => {
              const nav = document.getElementById('inventory-subsection-nav');
              const bar = document.querySelector('.inventory-table-toolbar');
              const wide = element => element.scrollWidth > element.clientWidth + 1;
              return [wide(nav), wide(bar), document.documentElement.scrollWidth > window.innerWidth + 1,
                ...[...nav.querySelectorAll('button')].map(button => wide(button))];
            }""")
            assert not any(overflow), (sidebar, overflow)
        assert not state["errors"]
