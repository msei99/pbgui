"""Regression tests for dashboard position order classification.

These tests lock down the long/short-specific mapping used by the dashboard
snapshot and live API paths for DCA counting plus nearest DCA/TP prices.
"""

from javascript_checks import run_javascript

import asyncio
import json
import re
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest

from api import cluster, dashboard, live, v7_instances
from backend.pb7 import pb7_config


ROOT = Path(__file__).resolve().parents[1]
DASHBOARD_WS_FRAGMENTS = [
    "dashboard_top.html",
    "dashboard_income.html",
    "dashboard_pnl.html",
    "dashboard_adg.html",
    "dashboard_ppl.html",
    "dashboard_positions.html",
    "dashboard_orders.html",
]
DASHBOARD_REQUEST_FRAGMENTS = [
    "dashboard_top.html",
    "dashboard_pnl.html",
    "dashboard_adg.html",
    "dashboard_ppl.html",
    "dashboard_orders.html",
]


def test_dashboard_pages_use_cookie_auth_without_rendering_session_token(monkeypatch, tmp_path) -> None:
    """Dashboard HTML should never expose or require the browser session token."""
    from backend.core import pbgui_purefunc
    from starlette.requests import Request

    monkeypatch.setattr(pbgui_purefunc, "PBGDIR", tmp_path)
    class CookieOnlySession:
        """Fail if page rendering attempts to read any session field."""

        def __getattr__(self, name):
            raise AssertionError(f"session field accessed: {name}")

    request = Request({"type": "http", "root_path": ""})
    responses = [
        dashboard.get_main_page(request, current="", session=CookieOnlySession()),
        dashboard.get_editor_page(
            request, name="", api_base="/api", view_only=False, standalone=False, session=CookieOnlySession()
        ),
        dashboard.get_templates_page(request, current="", api_base="/api", session=CookieOnlySession()),
    ]

    for response in responses:
        html = response.body.decode()
        assert "%%TOKEN%%" not in html
        assert "Authorization" not in html
        assert "Bearer " not in html
        assert response.headers["cache-control"] == "no-store"


def test_dashboard_refreshes_generation_safe_after_approved_ai_layout() -> None:
    """An approved AI dashboard save should reload its iframe without overriding later navigation."""
    source = (ROOT / "frontend" / "dashboard_main.html").read_text(encoding="utf-8")

    assert "pbgui:ai-action-completed" in source
    assert "result.action !== 'create_dashboard' && result.action !== 'save_dashboard_layout'" in source
    assert "var previousDashboard = currentDash" in source
    assert "generation !== aiDashboardRefreshGeneration || currentDash !== previousDashboard" in source
    assert "loadView(name, true)" in source
    assert "if (forceReload) url += '&refresh=' + Date.now()" in source


@pytest.mark.parametrize("filename", DASHBOARD_WS_FRAGMENTS)
def test_dashboard_websocket_fragments_reject_stale_generations(filename: str) -> None:
    """Every rerenderable dashboard fragment must retire stale socket callbacks."""
    source = (ROOT / "frontend" / filename).read_text(encoding="utf-8")

    assert "function isCurrentGeneration()" in source
    assert "if (!isCurrentGeneration() || !API_HOST) return;" in source
    assert "%%TOKEN%%" not in source
    assert "Authorization" not in source
    assert ".onmessage = window[" in source or ".onmessage = window._dtWs.onclose" in source
    assert "!== socket) return;" in source
    assert "=== socket) socket.close();" in source


@pytest.fixture
def dashboard_render_version() -> str:
    """Use the real renderer version without bypassing fragment consistency checks."""
    source = (ROOT / "frontend" / "dashboard_render.js").read_text(encoding="utf-8")
    match = re.search(r"VERSION:\s*'([^']+)'", source)
    if match is None or not match.group(1).strip():
        pytest.fail("dashboard_render.js must declare a non-empty VERSION")
    return match.group(1)


@pytest.mark.parametrize("filename", [
    "dashboard_editor.html", "dashboard_adg.html", "dashboard_balance.html",
    "dashboard_income.html", "dashboard_orders.html", "dashboard_pnl.html",
    "dashboard_positions.html", "dashboard_ppl.html", "dashboard_top.html",
])
def test_dashboard_renderer_cache_versions_match(filename: str, dashboard_render_version: str) -> None:
    """Every shared renderer consumer must request its current implementation."""
    source = (ROOT / "frontend" / filename).read_text(encoding="utf-8")
    versions = re.findall(r"var DR_VERSION\s*=\s*'([^']+)'", source)
    assert versions == [dashboard_render_version]
    assert "'/app/dashboard_render.js?v=' + DR_VERSION" in source


def test_dashboard_top_dequeued_old_reconnect_cannot_create_socket(dashboard_render_version: str) -> None:
    """A reconnect callback already dequeued before rerender must not revive its old fragment."""
    html = (ROOT / "frontend" / "dashboard_top.html").read_text(encoding="utf-8")
    source = html.rsplit("<script>", 1)[1].split("</script>", 1)[0]
    for placeholder, value in {
        "%%TOKEN%%": "test-token",
        "%%API_BASE%%": "/api",
        "%%API_HOST%%": "localhost",
        "%%USERS%%": "[]",
        "%%PERIOD%%": "TODAY",
        "%%TOP%%": "10",
        "%%HEIGHT%%": "0",
        "%%POSITION%%": "0",
    }.items():
        source = source.replace(placeholder, value)

    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const vm = browserScope;
        const fragment = {json.dumps(source)};
        const sockets = [];
        const timers = [];

        global.window = global;
        window.location = {{ protocol: 'http:', host: 'localhost', href: 'http://localhost/app/dashboard_top.html' }};
        global.document = {{ getElementById: function () {{ return {{}}; }} }};
        global.DashRender = {{
            VERSION: {json.dumps(dashboard_render_version)},
            injectCSS: function () {{}}
        }};
        window.DashRender = global.DashRender;
        global.Plotly = {{}};
        global.WebSocket = class {{
            constructor(url) {{ this.url = url; sockets.push(this); }}
            close() {{}}
        }};
        global.setTimeout = function (callback) {{ timers.push(callback); return timers.length; }};
        global.clearTimeout = function () {{}};

        vm.runInThisContext(fragment);
        assert.equal(sockets.length, 1);
        sockets[0].onclose();
        assert.equal(timers.length, 1);
        const staleReconnect = timers[0];

        vm.runInThisContext(fragment);
        assert.equal(sockets.length, 2);
        staleReconnect();
        assert.equal(sockets.length, 2);
        """
    )
    result = run_javascript(
        ["-e", script],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, (
        "Dashboard WebSocket lifecycle regression failed\n"
        f"STDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )


@pytest.mark.parametrize("filename", DASHBOARD_REQUEST_FRAGMENTS)
def test_dashboard_fetch_fragments_reject_stale_responses(filename: str) -> None:
    """Repeated dashboard loaders must only render their newest HTTP response."""
    source = (ROOT / "frontend" / filename).read_text(encoding="utf-8")

    assert "var loadSeq" in source
    assert "var seq = ++loadSeq;" in source
    assert "seq !== loadSeq || !isCurrentGeneration()" in source


def test_dashboard_editor_orders_rejects_stale_position_response() -> None:
    """The inline Orders preview must bind responses to its latest selected position."""
    source = (ROOT / "frontend" / "dashboard_editor.html").read_text(encoding="utf-8")
    start = source.index("function buildOrdersInline(")
    end = source.index("/* \u2500\u2500 drag & drop state", start)
    orders_source = source[start:end]

    assert "var _loadSeqKey = '_ordInlineLoadSeq_' + pos;" in orders_source
    assert "var seq = ++window[_loadSeqKey];" in orders_source
    assert "if (seq !== window[_loadSeqKey]) return;" in orders_source
    assert "if (expectedSeq != null && expectedSeq !== window[_loadSeqKey]) return;" in orders_source


def test_dashboard_top_older_fetch_cannot_overwrite_newer_render(dashboard_render_version: str) -> None:
    """Resolve two Top requests in reverse order and render only the newer payload."""
    html = (ROOT / "frontend" / "dashboard_top.html").read_text(encoding="utf-8")
    source = html.rsplit("<script>", 1)[1].split("</script>", 1)[0]
    for placeholder, value in {
        "%%TOKEN%%": "test-token",
        "%%API_BASE%%": "/api",
        "%%API_HOST%%": "localhost",
        "%%USERS%%": "[]",
        "%%PERIOD%%": "TODAY",
        "%%TOP%%": "10",
        "%%HEIGHT%%": "0",
        "%%POSITION%%": "0",
    }.items():
        source = source.replace(placeholder, value)

    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const vm = browserScope;
        const fragment = {json.dumps(source)};
        const sockets = [];
        const requests = [];
        const renders = [];
        const container = {{ appendChild: function () {{}}, innerHTML: '' }};

        global.window = global;
        window.location = {{ protocol: 'http:', host: 'localhost', href: 'http://localhost/app/dashboard_top.html' }};
        global.document = {{
            getElementById: function () {{ return container; }},
            createElement: function () {{
                return {{ addEventListener: function () {{}}, appendChild: function () {{}} }};
            }},
            createTextNode: function () {{ return {{}}; }}
        }};
        global.DashRender = {{
            VERSION: {json.dumps(dashboard_render_version)},
            injectCSS: function () {{}},
            buildTop: function (target, data) {{ renders.push(data.id); }}
        }};
        window.DashRender = global.DashRender;
        global.Plotly = {{}};
        global.WebSocket = class {{
            constructor(url) {{ this.url = url; sockets.push(this); }}
            close() {{}}
        }};
        global.fetch = function () {{
            return new Promise(function (resolve) {{ requests.push(resolve); }});
        }};
        global.setTimeout = function () {{ return 1; }};
        global.clearTimeout = function () {{}};

        (async function () {{
            vm.runInThisContext(fragment);
            sockets[0].onopen();
            sockets[0].onmessage({{ data: JSON.stringify({{ type: 'income_updated' }}) }});
            assert.equal(requests.length, 2);

            requests[1]({{ ok: true, json: async function () {{ return {{ id: 'new' }}; }} }});
            await new Promise(setImmediate);
            await new Promise(setImmediate);
            requests[0]({{ ok: true, json: async function () {{ return {{ id: 'old' }}; }} }});
            await new Promise(setImmediate);
            await new Promise(setImmediate);

            assert.deepEqual(renders, ['new']);
        }})().catch(function (error) {{
            console.error(error);
            testResult.exitCode = 1;
        }});
        """
    )
    result = run_javascript(
        ["-e", script],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, (
        "Dashboard request-order regression failed\n"
        f"STDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )


def test_dashboard_positions_waits_for_live_before_rendering_db_fallback(dashboard_render_version: str) -> None:
    """Do not flash the DB snapshot while an allowed live positions request is pending."""
    html = (ROOT / "frontend" / "dashboard_positions.html").read_text(encoding="utf-8")
    source = html.rsplit("<script>", 1)[1].split("</script>", 1)[0]
    for placeholder, value in {
        "%%TOKEN%%": "test-token",
        "%%API_BASE%%": "/api",
        "%%API_HOST%%": "localhost",
        "%%USERS%%": '["alice"]',
        "%%HEIGHT%%": "0",
        "%%POSITION%%": "0",
    }.items():
        source = source.replace(placeholder, value)

    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const vm = browserScope;
        const fragment = {json.dumps(source)};
        const requests = [];
        const renders = [];
        const container = {{ appendChild: function () {{}}, innerHTML: '' }};

        global.window = global;
        window.location = {{ protocol: 'http:', host: 'localhost', href: 'http://localhost/app/dashboard_positions.html' }};
        global.document = {{ getElementById: function () {{ return container; }} }};
        global.DashRender = {{
            VERSION: {json.dumps(dashboard_render_version)},
            injectCSS: function () {{}},
            buildPositions: function (target, data) {{ renders.push(data.id); }}
        }};
        window.DashRender = global.DashRender;
        global.WebSocket = class {{
            constructor(url) {{ this.url = url; }}
            close() {{}}
        }};
        global.fetch = function (url) {{
            return new Promise(function (resolve, reject) {{ requests.push({{ url, resolve, reject }}); }});
        }};
        global.setTimeout = function () {{ return 1; }};
        global.clearTimeout = function () {{}};

        (async function () {{
            vm.runInThisContext(fragment);
            assert.equal(requests.length, 1);

            requests[0].resolve({{
                ok: true,
                json: async function () {{ return {{ id: 'db', source: 'db', positions: [{{ symbol: 'UNIUSDC' }}] }}; }}
            }});
            await new Promise(setImmediate);
            await new Promise(setImmediate);

            assert.equal(requests.length, 2);
            assert.deepEqual(renders, []);

            requests[1].resolve({{
                ok: true,
                json: async function () {{ return {{ id: 'live', source: 'live', positions: [{{ symbol: 'UNIUSDC' }}] }}; }}
            }});
            await new Promise(setImmediate);
            await new Promise(setImmediate);

            assert.deepEqual(renders, ['live']);
        }})().catch(function (error) {{
            console.error(error);
            testResult.exitCode = 1;
        }});
        """
    )
    result = run_javascript(
        ["-e", script],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, (
        "Dashboard positions live-first regression failed\n"
        f"STDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )


def test_dashboard_editor_does_not_rebuild_live_positions_on_balance_updates() -> None:
    """Balance notifications must not replace active live positions with a DB snapshot."""
    source = (ROOT / "frontend" / "dashboard_editor.html").read_text(encoding="utf-8")
    ws_start = source.index("function _rebuildCellsOfTypes(types)")
    ws_end = source.index("_connectWs();", ws_start)
    ws_source = source[ws_start:ws_end]

    balance_branch = ws_source.split("m.type === 'balance_updated'", 1)[1].split("} else", 1)[0]
    assert "types = ['BALANCE'];" in balance_branch
    assert "'POSITIONS'" not in balance_branch
    assert "m.type === 'positions_updated'" in ws_source
    assert "if (!liveState || !liveState.timer) buildPositionsInline" in ws_source


def test_dashboard_editor_defers_widget_refresh_while_a_control_is_active() -> None:
    """Live updates must not replace an open native select and resume once on blur."""
    source = (ROOT / "frontend" / "dashboard_editor.html").read_text(encoding="utf-8")
    start = source.index("function deferDashboardCellRefreshWhileInteracting(")
    end = source.index("/* ── Live updates via WebSocket", start)
    function = source[start:end]
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let blurHandler = null;
        const active = {{
          tagName: 'SELECT',
          addEventListener(type, handler, options) {{
            assert.equal(type, 'blur');
            assert.equal(options.once, true);
            blurHandler = handler;
          }}
        }};
        const document = {{activeElement: active}};
        const cell = {{contains(node) {{ return node === active; }}}};
        const rebuilds = [];
        function rebuild(types) {{ rebuilds.push(types); }}
        {function}

        assert.equal(deferDashboardCellRefreshWhileInteracting(cell, 'INCOME', rebuild), true);
        assert.equal(deferDashboardCellRefreshWhileInteracting(cell, 'PNL', rebuild), true);
        assert.deepEqual(rebuilds, []);
        assert.ok(blurHandler);
        blurHandler();
        setTimeout(function () {{
          assert.deepEqual(rebuilds, [['INCOME', 'PNL']]);
        }}, 5);
        """
    )
    result = run_javascript(
        ["-e", script],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr or result.stdout
    assert "deferDashboardCellRefreshWhileInteracting(cellEl, type, _rebuildCellsOfTypes)" in source


def test_dashboard_editor_live_positions_renders_backend_db_fallback() -> None:
    """The live poller must render the endpoint's DB fallback when live retrieval fails."""
    source = (ROOT / "frontend" / "dashboard_editor.html").read_text(encoding="utf-8")
    live_start = source.index("function _connectLivePos(")
    live_end = source.index("function _connectLiveBal(", live_start)
    live_source = source[live_start:live_end]

    assert "container._dpUpdate(d.positions || [], st.source)" in live_source
    assert "if (st.source === 'live' || st.source === 'mixed')" not in live_source


class _TickerExchange:
    """Minimal exchange stub returning a fixed ticker."""

    def __init__(self, ticker):
        """Store the ticker payload returned by fetch_ticker."""
        self.ticker = ticker

    def fetch_ticker(self, symbol):
        """Return the configured ticker regardless of symbol."""
        return self.ticker

    def market(self, symbol):
        """Return minimal market metadata with Hyperliquid min cost."""
        return {"limits": {"cost": {"min": 10.0}}}


class _UserStub:
    """Minimal user object for dashboard order parameter tests."""

    def __init__(self, is_vault=False, wallet_address="", name="alice", exchange="hyperliquid"):
        """Store fields used by dashboard helper tests."""
        self.name = name
        self.exchange = exchange
        self.is_vault = is_vault
        self.wallet_address = wallet_address


class _LivePositionsExchange:
    """Minimal Exchange wrapper stub for live dashboard positions."""

    def __init__(self, positions):
        """Store raw positions returned by fetch_positions."""
        self.positions = positions
        self.instance = _TickerExchange({"last": 0.0})

    def fetch_positions(self):
        """Return configured CCXT-style positions."""
        return self.positions


class _DbStub:
    """Minimal DB stub returning no dashboard orders."""

    def fetch_orders_by_symbol(self, user, symbol):
        """Return no open orders for DCA/TP classification."""
        return []


class _CachedExchangeStub:
    """Track REST exchange cache eviction without opening network clients."""

    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        """Record cache eviction."""
        self.closed = True


def test_dashboard_exchange_cache_closes_idle_clients(monkeypatch):
    """Idle REST clients must be closed and removed while active clients remain cached."""
    stale = _CachedExchangeStub()
    active = _CachedExchangeStub()
    monkeypatch.setattr(dashboard, "_exchange_cache", {"stale": stale, "active": active})
    monkeypatch.setattr(dashboard, "_exchange_cache_last_used", {"stale": 0.0, "active": 950.0})
    monkeypatch.setattr(dashboard, "_EXCHANGE_CACHE_IDLE_SECONDS", 100)

    dashboard._prune_exchange_cache(1000.0, keep_key="active")

    assert dashboard._exchange_cache == {"active": active}
    assert dashboard._exchange_cache_last_used == {"active": 950.0}
    assert stale.closed is True
    assert active.closed is False


def test_dashboard_exchange_cache_replaces_rotated_credentials(monkeypatch):
    """Credential rotation must close the old cached exchange immediately."""
    closed = []

    class FakeExchange:
        def __init__(self, exchange, user):
            from backend.market.Exchange import credential_fingerprint
            self.exchange = exchange
            self.credential_fingerprint = credential_fingerprint(user)

        def connect(self):
            return None

        def close(self):
            closed.append(self.credential_fingerprint)

    user = SimpleNamespace(name="alice", exchange="weex", key="old", secret="secret", passphrase="pass")
    monkeypatch.setattr("backend.market.Exchange.Exchange", FakeExchange)
    monkeypatch.setattr(dashboard, "_exchange_cache", {})
    monkeypatch.setattr(dashboard, "_exchange_cache_last_used", {})
    first = dashboard._get_exchange(user)
    user.key = "new"
    second = dashboard._get_exchange(user)

    assert first is not second
    assert closed == [first.credential_fingerprint]


def _order(price: float, side: str) -> list:
    """Build a minimal DB-style order row for classification tests."""
    return [0, 0, 0, 0, price, side]


@pytest.mark.parametrize(
    ("helper", "label"),
    [
        (dashboard._classify_position_orders, "dashboard"),
        (live._classify_position_orders, "live"),
    ],
)
def test_classify_position_orders_uses_nearest_prices_for_long_and_short(helper, label):
    """Classify long/short orders with the correct nearest DCA and TP prices."""
    long_orders = [
        _order(97.0, "buy"),
        _order(99.0, "buy"),
        _order(104.0, "sell"),
        _order(106.0, "sell"),
    ]
    short_orders = [
        _order(103.0, "sell"),
        _order(101.0, "sell"),
        _order(99.0, "buy"),
        _order(97.0, "buy"),
    ]

    long_dca, long_next_dca, long_next_tp = helper(long_orders, "long")
    short_dca, short_next_dca, short_next_tp = helper(short_orders, "short")

    assert long_dca == 2, f"{label}: expected two long DCA orders"
    assert long_next_dca == 99.0, f"{label}: expected nearest long DCA at 99.0"
    assert long_next_tp == 104.0, f"{label}: expected nearest long TP at 104.0"

    assert short_dca == 2, f"{label}: expected two short DCA orders"
    assert short_next_dca == 101.0, f"{label}: expected nearest short DCA at 101.0"
    assert short_next_tp == 99.0, f"{label}: expected nearest short TP at 99.0"


@pytest.mark.parametrize(
    ("helper", "label"),
    [
        (dashboard._classify_position_orders, "dashboard"),
        (live._classify_position_orders, "live"),
    ],
)
def test_classify_position_orders_normalizes_side_casing(helper, label):
    """Treat upper-case side values the same as lower-case inputs."""
    orders = [
        _order(103.0, "SELL"),
        _order(101.0, "sell"),
        _order(99.0, "BUY"),
        _order(97.0, "buy"),
    ]

    dca, next_dca, next_tp = helper(orders, "SHORT")

    assert dca == 2, f"{label}: expected short DCA count to stay case-insensitive"
    assert next_dca == 101.0, f"{label}: expected nearest short DCA at 101.0"
    assert next_tp == 99.0, f"{label}: expected nearest short TP at 99.0"


def test_extract_order_position_side_prefers_exchange_fields_then_pb_ids_then_reduce_only():
    """Detect live order legs from exchange fields, PB ids, then reduceOnly fallback."""
    assert dashboard._extract_order_position_side({"info": {"positionIdx": "1"}}) == "long"
    assert dashboard._extract_order_position_side({"info": {"positionSide": "SHORT"}}) == "short"
    assert dashboard._extract_order_position_side({"clientOrderId": "entry_close_short_0x1234"}) == "short"
    assert dashboard._extract_order_position_side({"side": "buy", "reduceOnly": True}) == "short"
    assert dashboard._extract_order_position_side({"side": "sell", "reduceOnly": False}) == "short"


def test_filter_live_orders_for_side_marks_ambiguous_orders_unknown():
    """Keep matching live leg orders and flag ambiguous leftovers."""
    orders = [
        {"price": 101.0, "amount": 1.0, "side": "sell", "info": {"positionIdx": "2"}},
        {"price": 99.0, "amount": 1.0, "side": "buy", "info": {"positionIdx": "2"}},
        {"price": 105.0, "amount": 1.0, "side": "sell"},
    ]

    filtered, unknown = dashboard._filter_live_orders_for_side(orders, "short")

    assert filtered == [
        {"price": 101.0, "amount": 1.0, "side": "sell"},
        {"price": 99.0, "amount": 1.0, "side": "buy"},
    ]
    assert unknown is True


def test_live_order_classification_uses_ambiguous_symbol_orders(monkeypatch):
    """Use live symbol orders for DCA/TP even when the exchange omits leg metadata."""
    live_orders = [
        {"price": 0.08028, "amount": 10.0, "side": "buy"},
        {"price": 0.09714, "amount": 10.0, "side": "sell"},
    ]
    monkeypatch.setattr(dashboard, "_live_open_orders_for_symbol", lambda user, symbol: live_orders)

    user = _UserStub(name="hl_manicptpro", exchange="hyperliquid")
    dca, next_dca, next_tp = dashboard._classify_orders_for_position(user, _DbStub(), "DOGEUSDC", "long", live=True)
    orders, unknown, source = dashboard._dashboard_orders_for_position(user, _DbStub(), "DOGEUSDC", "long", live=True)

    assert dca == 1
    assert next_dca == 0.08028
    assert next_tp == 0.09714
    assert orders == live_orders
    assert unknown is True
    assert source == "live"


def test_has_hedged_symbol_positions_detects_dual_legs_only_for_same_symbol():
    """Treat a symbol as hedged only when both long and short rows are open."""
    positions = [
        [0, "BTCUSDT", 0, 1.0, 0.0, 100.0, "alice", "long"],
        [0, "BTCUSDT", 0, 1.0, 0.0, 100.0, "alice", "short"],
        [0, "ETHUSDT", 0, 1.0, 0.0, 100.0, "alice", "long"],
    ]

    assert dashboard._has_hedged_symbol_positions(positions, "BTCUSDT") is True
    assert dashboard._has_hedged_symbol_positions(positions, "ETHUSDT") is False


def test_position_close_order_side_reduces_long_and_short():
    """Map position side to the opposite reduce-only market order side."""
    assert dashboard._position_close_order_side("long") == "sell"
    assert dashboard._position_close_order_side("short") == "buy"


@pytest.mark.parametrize("exchange", ["bitunix", "weex"])
def test_market_close_capability_disables_unverified_pb8_exchanges(exchange):
    """Unverified native close contracts must remain visibly and server-side disabled."""
    capability = dashboard._market_close_capability(exchange)

    assert capability["market_close_supported"] is False
    assert capability["market_close_reason"]
    with pytest.raises(Exception) as exc_info:
        dashboard._require_market_close_capability(exchange)
    assert "disabled" in str(exc_info.value).lower()


def test_execute_market_close_rejects_weex_before_exchange_connection(monkeypatch):
    """A direct WEEX close request must fail before fetching state or creating a client."""
    user = _UserStub(name="weex-user", exchange="weex")
    monkeypatch.setattr(dashboard, "_get_users", lambda: SimpleNamespace(find_user=lambda _name: user))
    monkeypatch.setattr(dashboard, "_get_exchange", lambda _user: pytest.fail("exchange connection must not be attempted"))
    payload = dashboard.PositionManagePayload(user="weex-user", symbol="BTCUSDT", side="long", action="market_close", amount=1)

    with pytest.raises(Exception) as exc_info:
        dashboard._execute_market_close(payload)

    assert "disabled" in str(exc_info.value).lower()


def test_resolve_close_amount_supports_amount_and_percent():
    """Resolve explicit and percent close amounts without exceeding position size."""
    assert dashboard._resolve_close_amount(100.0, 25.0, None) == 25.0
    assert dashboard._resolve_close_amount(100.0, None, 50.0) == 50.0


def test_market_close_param_candidates_try_bybit_hedge_before_one_way():
    """Close Bybit hedge-mode legs even when only one side is currently open."""
    assert dashboard._market_close_param_candidates("bybit", "long", False) == [
        {"reduceOnly": True, "positionIdx": 1},
        {"reduceOnly": True},
    ]
    assert dashboard._market_close_param_candidates("bybit", "short", False) == [
        {"reduceOnly": True, "positionIdx": 2},
        {"reduceOnly": True},
    ]


def test_market_close_param_candidates_try_binance_position_side_before_one_way():
    """Close Binance hedge-mode legs even when only one side is currently open."""
    assert dashboard._market_close_param_candidates("binance", "long", False) == [
        {"positionSide": "LONG"},
        {"reduceOnly": True},
    ]
    assert dashboard._market_close_param_candidates("binance", "short", False) == [
        {"positionSide": "SHORT"},
        {"reduceOnly": True},
    ]


def test_market_close_params_match_exchange_specific_reduce_only_fields():
    """Build close params matching Passivbot's exchange-specific field names."""
    assert dashboard._market_close_params("bitget", "short", False) == {
        "reduceOnly": True,
        "holdSide": "short",
        "oneWayMode": False,
    }
    assert dashboard._market_close_params("gateio", "long", False) == {
        "reduceOnly": True,
        "reduce_only": True,
    }
    assert dashboard._market_close_params("okx", "long", False) == {
        "reduceOnly": True,
        "hedged": True,
        "posSide": "long",
    }


def test_is_position_mode_mismatch_detects_bybit_error():
    """Retry market closes only for exchange position mode mismatch errors."""
    assert dashboard._is_position_mode_mismatch(Exception("position idx not match position mode")) is True
    assert dashboard._is_position_mode_mismatch(Exception("Order's position side does not match user's setting.")) is True
    assert dashboard._is_position_mode_mismatch(Exception("insufficient balance")) is False


def test_is_amount_precision_error_detects_user_correctable_close_amount():
    """Treat exchange amount precision failures as validation errors."""
    msg = "binance amount of ICP/USDT:USDT must be greater than minimum amount precision of 1"

    assert dashboard._is_amount_precision_error(Exception(msg)) is True
    assert dashboard._is_amount_precision_error(Exception("exchange unavailable")) is False


def test_dashboard_price_from_rows_returns_positive_symbol_price():
    """Read the dashboard market price used for Hyperliquid market closes."""
    rows = [
        [1, "BTCUSDT", 0, 50000.0, "alice"],
        [2, "ETHUSDT", 0, 2500.0, "alice"],
    ]

    assert dashboard._dashboard_price_from_rows(rows, "ETHUSDT") == 2500.0
    assert dashboard._dashboard_price_from_rows(rows, "SOLUSDT") == 0.0


def test_market_close_price_arg_only_required_for_hyperliquid():
    """Pass a price to Hyperliquid market orders for CCXT slippage handling."""
    exchange = _TickerExchange({"bid": 49990.0, "ask": 50010.0, "last": 50000.0})

    assert dashboard._market_close_price_arg(None, "bybit", "BTC/USDT:USDT", "buy", 50000.0) is None
    assert dashboard._market_close_price_arg(exchange, "hyperliquid", "BTC/USDC:USDC", "buy", 40000.0) == 50010.0
    assert dashboard._market_close_price_arg(exchange, "hyperliquid", "BTC/USDC:USDC", "sell", 40000.0) == 49990.0


def test_apply_market_close_user_params_adds_hyperliquid_vault_address():
    """Send Hyperliquid vaultAddress for vault users, matching Passivbot."""
    params = {"reduceOnly": True}

    assert dashboard._apply_market_close_user_params(params, "hyperliquid", _UserStub(True, "0xabc")) == {
        "reduceOnly": True,
        "vaultAddress": "0xabc",
    }
    assert dashboard._apply_market_close_user_params(params, "hyperliquid", _UserStub(False, "0xabc")) == params


def test_validate_market_close_min_cost_rejects_hyperliquid_dust_order():
    """Reject Hyperliquid market closes below the exchange minimum order value."""
    exchange = _TickerExchange({})

    assert dashboard._market_close_min_cost(exchange, "hyperliquid", "DOGE/USDC:USDC") == 10.0
    with pytest.raises(Exception) as exc_info:
        dashboard._validate_market_close_min_cost("hyperliquid", 1.0, 0.15, 10.0)
    assert "minimum order value" in str(exc_info.value)
    dashboard._validate_market_close_min_cost("hyperliquid", 100.0, 0.15, 10.0)


def test_live_positions_for_user_normalizes_exchange_payload(monkeypatch):
    """Build dashboard position rows directly from live exchange positions."""
    raw_positions = [
        {
            "symbol": "DOGE/USDC:USDC",
            "contracts": 1062,
            "contractSize": 1,
            "side": "long",
            "entryPrice": 0.08467,
            "unrealizedPnl": 0.026,
            "markPrice": 0.08511,
        },
        {"symbol": "BTC/USDT:USDT", "contracts": 0, "side": "long"},
    ]
    monkeypatch.setattr(dashboard, "_get_exchange", lambda user: _LivePositionsExchange(raw_positions))

    rows = dashboard._live_positions_for_user(_UserStub(name="hl_manicptpro", exchange="bybit"), _DbStub())

    assert rows == [
        {
            "user": "hl_manicptpro",
            "exchange": "bybit",
            "symbol": "DOGEUSDC",
            "side": "long",
            "size": 1062.0,
            "upnl": 0.026,
            "entry": 0.08467,
            "price": 0.08511,
            "dca": 0,
            "next_dca": 0.0,
            "next_tp": 0.0,
            "pos_value": 90.39,
        }
    ]


def test_hyperliquid_live_state_builds_balance_and_positions(monkeypatch):
    """Parse Hyperliquid clearinghouse state for live dashboard balance/positions."""
    state = {
        "marginSummary": {"accountValue": "90.406"},
        "assetPositions": [
            {
                "position": {
                    "coin": "DOGE",
                    "szi": "1062.0",
                    "entryPx": "0.08467",
                    "unrealizedPnl": "0.026",
                    "positionValue": "90.38",
                }
            },
            {"position": {"coin": "BTC", "szi": "0"}},
        ],
    }
    monkeypatch.setattr(dashboard, "_hyperliquid_user_state", lambda user: state)
    monkeypatch.setattr(dashboard, "_live_open_orders_for_symbol", lambda user, symbol: [])

    user = _UserStub(name="hl_manicptpro", exchange="hyperliquid", wallet_address="0xvault")

    balance, upnl = dashboard._hyperliquid_live_balance_for_user(user)
    assert balance == pytest.approx(90.38)
    assert upnl == pytest.approx(0.026)
    assert dashboard._hyperliquid_live_positions_for_user(user, _DbStub()) == [
        {
            "user": "hl_manicptpro",
            "exchange": "hyperliquid",
            "symbol": "DOGEUSDC",
            "side": "long",
            "size": 1062.0,
            "upnl": 0.026,
            "entry": 0.08467,
            "price": pytest.approx(90.38 / 1062.0),
            "dca": 0,
            "next_dca": 0.0,
            "next_tp": 0.0,
            "pos_value": 90.38,
        }
    ]


def test_dashboard_coin_key_matches_coin_override_normalization():
    """Normalize dashboard symbols to coin_overrides keys used by PBGui."""
    assert dashboard._dashboard_coin_key("DOGEUSDT") == "DOGE"
    assert dashboard._dashboard_coin_key("1000BONKUSDT") == "BONK"
    assert dashboard._dashboard_coin_key("kSHIBUSDT") == "SHIB"


def test_apply_panic_symbol_sets_only_selected_side_override():
    """Set per-symbol panic on the selected side without global forced modes."""
    cfg = {
        "live": {},
        "coin_overrides": {
            "DOGE": {"bot": {"short": {"forced_mode_short": "panic"}}},
        },
    }

    coin = dashboard._apply_panic_symbol(cfg, "DOGEUSDT", "short")

    assert coin == "DOGE"
    assert cfg["coin_overrides"]["DOGE"]["live"]["forced_mode_short"] == "panic"
    assert cfg["coin_overrides"]["DOGE"]["bot"]["short"]["forced_mode_short"] == "panic"
    assert "forced_mode_long" not in cfg["live"]


def test_apply_panic_all_sets_global_long_and_short_modes():
    """Set global Passivbot panic modes for all positions of a user."""
    cfg = {"live": {}}

    dashboard._apply_panic_all(cfg)

    assert cfg["live"]["forced_mode_long"] == "p"
    assert cfg["live"]["forced_mode_short"] == "p"


def test_apply_pb8_panic_symbol_writes_referenced_override_file():
    """PB8 per-symbol forced modes are stored in sparse override files."""
    cfg = {"live": {}, "coin_overrides": {"DOGE": {"override_config_path": "DOGE.json"}}}
    overrides = {"DOGE.json": {"bot": {"long": {"n_positions": 1}}}}

    original = dashboard._pb8_dashboard_coin_key
    dashboard._pb8_dashboard_coin_key = lambda symbol, exchange, existing=None: "DOGE"

    try:
        coin = dashboard._apply_panic_symbol(
            cfg,
            "DOGEUSDT",
            "short",
            runtime="v8",
            exchange="bitget",
            override_configs=overrides,
        )
    finally:
        dashboard._pb8_dashboard_coin_key = original

    assert coin == "DOGE"
    assert overrides["DOGE.json"]["live"]["forced_mode_short"] == "panic"
    assert "live" not in cfg["coin_overrides"]["DOGE"]


def test_pb8_dashboard_forced_mode_preserves_exact_collision_identity(monkeypatch):
    """PB8 dashboard actions must not collapse multiplier markets to a short alias."""
    monkeypatch.setattr(
        "backend.pb8.pb8_config.get_pb8_market_identifiers",
        lambda exchanges, identifiers=None: {
            "catalog": [
                {
                    "config_id": "CATUSDT",
                    "resolutions": [{"exchange": exchanges[0], "symbol": "CAT/USDT:USDT"}],
                },
                {
                    "config_id": "1000CATUSDT",
                    "resolutions": [{"exchange": exchanges[0], "symbol": "1000CAT/USDT:USDT"}],
                },
            ],
            "statuses": {},
        },
    )
    cfg = {"live": {}, "coin_overrides": {}}
    overrides = {}

    coin = dashboard._apply_panic_symbol(
        cfg,
        "1000CATUSDT",
        "long",
        runtime="v8",
        exchange="bitget",
        override_configs=overrides,
    )

    assert coin == "1000CATUSDT"
    assert "CATUSDT" not in cfg["coin_overrides"]
    filename = cfg["coin_overrides"]["1000CATUSDT"]["override_config_path"]
    assert filename.startswith("1000CATUSDT-") and filename.endswith(".json")
    assert overrides[filename]["live"]["forced_mode_long"] == "panic"


def test_pb8_dashboard_forced_mode_reuses_existing_exact_identifier(monkeypatch):
    """Dashboard actions update an existing exact key instead of adding a canonical alias."""
    monkeypatch.setattr(
        "backend.pb8.pb8_config.get_pb8_market_identifiers",
        lambda exchanges, identifiers=None: {
            "catalog": [{
                "config_id": "1000ABCUSDT",
                "resolutions": [{"exchange": exchanges[0], "symbol": "1000ABC/USDT:USDT"}],
            }],
            "statuses": {
                "1000ABC/USDT:USDT": {
                    "status": "valid",
                    "resolutions": [{"exchange": exchanges[0], "symbol": "1000ABC/USDT:USDT"}],
                }
            },
        },
    )
    cfg = {
        "live": {},
        "coin_overrides": {"1000ABC/USDT:USDT": {"override_config_path": "scaled.json"}},
    }
    overrides = {"scaled.json": {}}

    coin = dashboard._apply_panic_symbol(
        cfg,
        "1000ABCUSDT",
        "long",
        runtime="v8",
        exchange="bitget",
        override_configs=overrides,
    )

    assert coin == "1000ABC/USDT:USDT"
    assert set(cfg["coin_overrides"]) == {"1000ABC/USDT:USDT"}
    assert overrides["scaled.json"]["live"]["forced_mode_long"] == "panic"


def test_pb8_dashboard_forced_mode_creates_safe_filename_for_exact_identifier(monkeypatch):
    """A new exact PB8 key receives a local safe filename independent of market syntax."""
    monkeypatch.setattr(
        "backend.pb8.pb8_config.get_pb8_market_identifiers",
        lambda exchanges, identifiers=None: {
            "catalog": [{
                "config_id": "1000ABC/USDT:USDT",
                "resolutions": [{"exchange": exchanges[0], "symbol": "1000ABC/USDT:USDT"}],
            }],
            "statuses": {},
        },
    )
    cfg = {"live": {}, "coin_overrides": {}}
    overrides = {}

    coin = dashboard._apply_panic_symbol(
        cfg, "1000ABCUSDT", "long", runtime="v8", exchange="bitget", override_configs=overrides
    )

    filename = cfg["coin_overrides"][coin]["override_config_path"]
    assert filename.endswith(".json")
    assert "/" not in filename and ":" not in filename
    assert overrides[filename]["live"]["forced_mode_long"] == "panic"


def test_apply_pb8_panic_all_uses_canonical_mode_name():
    """PB8 global panic uses the canonical long-form mode."""
    cfg = {"live": {}}

    dashboard._apply_panic_all(cfg, runtime="v8")

    assert cfg["live"]["forced_mode_long"] == "panic"
    assert cfg["live"]["forced_mode_short"] == "panic"


def test_apply_graceful_stop_symbol_sets_selected_side_override():
    """Set per-symbol graceful stop on the selected side without global forced modes."""
    cfg = {"live": {}, "coin_overrides": {}}

    coin = dashboard._apply_graceful_stop_symbol(cfg, "DOGEUSDT", "long")

    assert coin == "DOGE"
    assert cfg["coin_overrides"]["DOGE"]["live"]["forced_mode_long"] == "graceful_stop"
    assert "forced_mode_short" not in cfg["coin_overrides"]["DOGE"]["live"]
    assert "forced_mode_long" not in cfg["live"]


def test_apply_graceful_stop_all_sets_global_long_and_short_modes():
    """Set global Passivbot graceful stop modes for all positions of a user."""
    cfg = {"live": {}}

    dashboard._apply_graceful_stop_all(cfg)

    assert cfg["live"]["forced_mode_long"] == "graceful_stop"
    assert cfg["live"]["forced_mode_short"] == "graceful_stop"


def test_apply_tp_only_symbol_sets_selected_side_override():
    """Set per-symbol take-profit-only on the selected side without global forced modes."""
    cfg = {"live": {}, "coin_overrides": {}}

    coin = dashboard._apply_tp_only_symbol(cfg, "DOGEUSDT", "short")

    assert coin == "DOGE"
    assert cfg["coin_overrides"]["DOGE"]["live"]["forced_mode_short"] == "tp_only"
    assert "forced_mode_long" not in cfg["coin_overrides"]["DOGE"]["live"]
    assert "forced_mode_short" not in cfg["live"]


def test_apply_tp_only_all_sets_global_long_and_short_modes():
    """Set global Passivbot take-profit-only modes for all positions of a user."""
    cfg = {"live": {}}

    dashboard._apply_tp_only_all(cfg)

    assert cfg["live"]["forced_mode_long"] == "tp_only"
    assert cfg["live"]["forced_mode_short"] == "tp_only"


def test_manage_position_panic_all_dry_run_does_not_save(monkeypatch, tmp_path):
    """Preview panic-all config without saving or starting SSH sync."""
    cfg = {"live": {"user": "alice"}, "pbgui": {"version": 7}}
    config_path = tmp_path / "config.json"
    called = {"save": False}

    def fake_find_instance(user):
        """Return a mutable instance config for the dry-run request."""
        assert user == "alice"
        return "v7", "alice_instance", config_path, cfg, {}

    async def fake_save(*args, **kwargs):
        """Fail the test if dry-run reaches the save/sync path."""
        called["save"] = True
        raise AssertionError("dry_run must not save or sync")

    monkeypatch.setattr(dashboard, "_find_instance_config_for_user", fake_find_instance)
    monkeypatch.setattr(dashboard, "_save_dashboard_panic_config", fake_save)

    payload = dashboard.PositionManagePayload(user="alice", action="panic_all", dry_run=True)
    result = asyncio.run(dashboard.manage_position(payload, session=None))

    assert called["save"] is False
    assert result["dry_run"] is True
    assert result["version"] == 8
    assert result["config"]["live"]["forced_mode_long"] == "p"
    assert result["config"]["live"]["forced_mode_short"] == "p"
    assert cfg["pbgui"]["version"] == 7
    assert "forced_mode_long" not in cfg["live"]
    assert "forced_mode_short" not in cfg["live"]


def test_dashboard_forced_mode_waits_for_immediate_cluster_materialization(monkeypatch, tmp_path):
    """A saved emergency mode returns only after the assigned host accepts its version."""
    config_path = tmp_path / "panic-bot" / "config.json"
    cfg = {"live": {"user": "alice"}, "pbgui": {"version": 7}}
    calls = []

    async def ensure_compatible(name, config):
        calls.append(("compatible", name, config["pbgui"]["version"]))

    def save(config, path):
        calls.append(("save", str(path), config["pbgui"]["version"]))

    def record(name, instance_dir, config, parent_version=None):
        calls.append(("record", name, str(instance_dir), config["pbgui"]["version"], parent_version))

    async def sync(name, expected_version=None):
        calls.append(("sync", name, expected_version))
        return {"ok": True, "hostname": "manibot51", "version": str(expected_version)}

    monkeypatch.setattr(v7_instances, "_ensure_target_runtime_compatible", ensure_compatible)
    monkeypatch.setattr(v7_instances, "_record_cluster_config_upsert", record)
    monkeypatch.setattr(cluster, "sync_and_materialize_v7_instance", sync)
    monkeypatch.setattr(pb7_config, "save_pb7_config", save)
    monkeypatch.setattr(dashboard, "_backup_dashboard_instance_config", lambda *_args: None)

    result = asyncio.run(dashboard._save_dashboard_panic_config("panic-bot", config_path, cfg))

    assert result == {
        "name": "panic-bot",
        "version": 8,
        "runtime": "v7",
        "sync": {"ok": True, "hostname": "manibot51", "version": "8"},
    }
    assert calls == [
        ("compatible", "panic-bot", 7),
        ("save", str(config_path), 8),
        ("record", "panic-bot", str(config_path.parent), 8, 7),
        ("sync", "panic-bot", 8),
    ]


def test_dashboard_pb8_forced_mode_uses_validated_bundle_save(monkeypatch, tmp_path):
    """PB8 forced modes use the PB8 optimistic save and Cluster operation path."""
    from api import v8_instances

    config_path = tmp_path / "run_v8" / "alice" / "config.json"
    cfg = {"live": {"user": "alice"}, "pbgui": {"version": 12}}
    overrides = {"DOGE.json": {"live": {"forced_mode_long": "panic"}}}
    calls = []

    async def save(name, body, create_only, session):
        calls.append((name, body, create_only, session))
        return {"version": 13, "operation": "UPSERT_PB8_CONFIG", "op_id": "op-13"}

    monkeypatch.setattr(v8_instances, "save_v8_instance_config", save)

    result = asyncio.run(
        dashboard._save_dashboard_panic_config(
            "alice",
            config_path,
            cfg,
            runtime="v8",
            override_configs=overrides,
        )
    )

    assert result == {
        "name": "alice",
        "version": 13,
        "runtime": "v8",
        "sync": {"operation": "UPSERT_PB8_CONFIG", "op_id": "op-13"},
    }
    assert calls[0][1]["expected_version"] == 12
    assert calls[0][1]["override_configs"] == overrides


def test_manage_position_graceful_stop_all_dry_run_does_not_save(monkeypatch, tmp_path):
    """Preview graceful-stop-all config without saving or starting SSH sync."""
    cfg = {"live": {"user": "alice"}, "pbgui": {"version": 11}}
    config_path = tmp_path / "config.json"
    called = {"save": False}

    def fake_find_instance(user):
        """Return a mutable instance config for the dry-run request."""
        assert user == "alice"
        return "v7", "alice_instance", config_path, cfg, {}

    async def fake_save(*args, **kwargs):
        """Fail the test if dry-run reaches the save/sync path."""
        called["save"] = True
        raise AssertionError("dry_run must not save or sync")

    monkeypatch.setattr(dashboard, "_find_instance_config_for_user", fake_find_instance)
    monkeypatch.setattr(dashboard, "_save_dashboard_panic_config", fake_save)

    payload = dashboard.PositionManagePayload(user="alice", action="graceful_stop_all", dry_run=True)
    result = asyncio.run(dashboard.manage_position(payload, session=None))

    assert called["save"] is False
    assert result["dry_run"] is True
    assert result["version"] == 12
    assert result["config"]["live"]["forced_mode_long"] == "graceful_stop"
    assert result["config"]["live"]["forced_mode_short"] == "graceful_stop"
    assert cfg["pbgui"]["version"] == 11
    assert "forced_mode_long" not in cfg["live"]
    assert "forced_mode_short" not in cfg["live"]
