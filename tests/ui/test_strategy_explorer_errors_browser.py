"""Real shared Explorer shell/menu with intercepted, synthetic API failures."""

import json
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest
from browser_driver import expect, sync_browser

ROOT = Path(__file__).resolve().parents[2]
REASON = "bot.long.ema_span_0 is a legacy flat strategy field. Run passivbot tool migrate-config-v7."


def _snapshot(config):
    """Return a safe snapshot without bot processes, files or exchange requests."""
    return {
        "ok": True, "source": "posted", "title": "Synthetic recovery", "config": config,
        "market": {"exchange": "binance", "coin": "BTC", "reference_price": 100,
                   "engine_status": "Synthetic engine", "metadata": {}, "ohlcv_status": "Candles disabled"},
        "sides": {}, "candles": [], "messages": [],
    }


@pytest.fixture
def explorer_browser():
    """Serve real local assets while intercepting every browser HTTP request."""
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        context = browser.new_context(viewport={"width": 1280, "height": 900})
        page = context.new_page()
        page.set_default_timeout(8000)
        state = SimpleNamespace(page=page, errors=[], snapshot_error=False, requests=[],
                                probe_status=503, probe_body="", bootstrap_status=422, snapshot_status=422,
                                hold_snapshots=False, pending_snapshots=[], hold_markets=False, pending_markets=[],
                                bootstrap_snapshot=None, snapshot_detail=REASON)
        page.on("pageerror", lambda error: state.errors.append(str(error)))

        def respond(route):
            """Prevent all network/runtime access, including menu background calls."""
            path = urlparse(route.request.url).path
            state.requests.append((route.request.method, path))
            if path == "/app/start.html":
                route.fulfill(content_type="text/html", body=(
                    '<nav id="topnav"></nav><script>window.PBGUI_NAV_CONFIG={current:"welcome",authenticated:true};'
                    '</script><script src="/app/pbgui_nav.js"></script>'
                ))
            elif path.endswith("/main_page") and "/strategy-explorer" in path:
                source = (ROOT / "frontend/v7_strategy_explorer.html").read_text()
                values = {"API_BASE": path.removesuffix("/main_page"), "WS_BASE": "ws://explorer.test",
                          "VERSION": "test", "SERIAL": "1", "NAV_HASH": "test", "DRAFT_ID": "", "RESULT_PATH": ""}
                for key, value in values.items():
                    source = source.replace("%%" + key + "%%", value)
                route.fulfill(content_type="text/html", body=source, headers={"Cache-Control": "no-store"})
            elif "/strategy-explorer" in path and path.endswith("/session"):
                runtime = "PB8" if "-v8/" in path else "Passivbot V7"
                reason = REASON if state.bootstrap_status == 422 else f"{runtime} runtime unavailable: synthetic missing runtime"
                if state.bootstrap_status == 200:
                    config = {"backtest": {"starting_balance": 1000}, "bot": {"long": {}, "short": {}}, "live": {}}
                    snapshot = state.bootstrap_snapshot if state.bootstrap_snapshot is not None else _snapshot(config)
                    route.fulfill(json={"snapshot": snapshot, "page": {}, "movie": {}, "messages": snapshot.get("messages", [])})
                else:
                    route.fulfill(status=state.bootstrap_status, json={"detail": reason})
            elif "/strategy-explorer" in path and path.endswith("/snapshot"):
                if state.hold_snapshots:
                    state.pending_snapshots.append(route)
                    return
                if state.snapshot_error:
                    route.fulfill(status=state.snapshot_status, json={"detail": state.snapshot_detail})
                else:
                    config = route.request.post_data_json["config"]
                    route.fulfill(json=_snapshot(config))
            elif "/strategy-explorer" in path and path.endswith("/markets"):
                if state.hold_markets:
                    state.pending_markets.append(route)
                    return
                route.fulfill(json={"ok": True, "exchanges": ["binance"], "coins_by_exchange": {"binance": ["BTC"]}})
            elif "/strategy-explorer" in path and path.endswith(("/simulate", "/compare", "/movie/frames")):
                route.fulfill(status=422, json={"detail": REASON})
            elif path.endswith("/probe"):
                route.fulfill(status=state.probe_status, body=state.probe_body)
            elif path == "/api/help/index":
                route.fulfill(json=[])
            elif path == "/static/plotly.min.js":
                route.fulfill(content_type="text/javascript", body=(ROOT / "frontend/plotly.min.js").read_bytes())
            elif path.startswith("/app/"):
                asset = ROOT / "frontend" / path.removeprefix("/app/")
                route.fulfill(body=asset.read_bytes() if asset.is_file() else b"",
                              content_type="text/css" if asset.suffix == ".css" else "text/javascript")
            elif path.endswith("/stream"):
                route.abort()
            else:
                route.fulfill(json={})

        state.respond = respond
        page.route("**/*", respond)
        page.goto("http://explorer.test/app/start.html")
        yield state
        browser.close()


@pytest.mark.parametrize("version,sidebar_width", [("v7", 160), ("v8", 420)])
@pytest.mark.parametrize("bootstrap_status", [422, 503])
def test_menu_bootstrap_failure_raw_recovery_and_followup_errors(
    explorer_browser, version, sidebar_width, bootstrap_status
):
    """A failed bootstrap ends Loading; editing recovers without leaving the stage."""
    state = explorer_browser
    page = state.page
    state.bootstrap_status = bootstrap_status
    page.locator(f'.nav-group-btn[data-group="pb{version}"]').click()
    page.locator(f'.nav-item[data-page="{version}_strategy_explorer"]').click()
    suffix = "-v8" if version == "v8" else ""
    assert page.url == f"http://explorer.test/api/strategy-explorer{suffix}/main_page"
    expect(page.locator("#source-chip")).to_have_text("Session unavailable")
    expect(page.locator("#engine-chip")).to_have_text("Engine unavailable")
    expect(page.locator("#messages")).to_contain_text(REASON if bootstrap_status == 422 else "synthetic missing runtime")
    assert '{"detail"' not in page.locator("#messages").inner_text()
    page.locator('[data-stage="raw"]').click()
    page.evaluate("width => { document.getElementById('sidebar').style.width = width + 'px'; }", sidebar_width)
    assert page.locator("#sidebar").evaluate("el => el.scrollWidth <= el.clientWidth")
    config = {"backtest": {"starting_balance": 1000}, "bot": {"long": {}, "short": {}},
              "live": {"approved_coins": {"long": ["BTC"], "short": ["BTC"]}},
              "pbgui": {"note": "Synthetic recovery"}}
    editor = page.locator("#raw-config-json")
    editor.fill(json.dumps(config))
    expect(page.locator("#raw-config-status")).to_have_text("JSON valid. Snapshot updated.")
    expect(page.locator("#source-chip")).to_have_text("Source: Synthetic recovery")
    expect(page.locator('[data-stage="raw"]')).to_have_class("sb-section active")
    assert not page.locator("#messages").is_visible()
    assert page.evaluate("state.config.pbgui.note") == "Synthetic recovery"

    # Rejected follow-up edits stay in the editor and do not reset navigation.
    state.snapshot_error = True
    config["pbgui"]["note"] = "Synthetic rejected edit"
    editor.fill(json.dumps(config))
    expect(page.locator("#raw-config-status")).to_contain_text(REASON)
    expect(editor).to_contain_text("Synthetic rejected edit")
    expect(page.locator('[data-stage="raw"]')).to_have_class("sb-section active")
    state.snapshot_error = False
    config["pbgui"]["note"] = "Synthetic corrected edit"
    editor.fill(json.dumps(config))
    expect(page.locator("#raw-config-status")).to_have_text("JSON valid. Snapshot updated.")

    if version == "v8":
        # A native comparison requires a stored result or a pinned baseline.
        expect(page.locator("#btn-run-compare")).to_be_disabled()
        page.evaluate("applyBacktestHandoff({compare_available: true}, '')")
    for stage, button in [("simulation", "#btn-run-local-sim"), ("compare", "#btn-run-compare"), ("movie", "#btn-build-movie")]:
        page.locator(f'[data-stage="{stage}"]').click()
        page.locator(button).click()
        expect(page.locator("#messages")).to_contain_text(REASON)
        expect(page.locator(button)).to_be_enabled()
        expect(page.locator(f'[data-stage="{stage}"]')).to_have_class("sb-section active")
    for endpoint in ("/simulate", "/compare", "/movie/frames"):
        assert ("POST", f"/api/strategy-explorer{suffix}" + endpoint) in state.requests
    assert state.errors == []


def test_api_fetch_text_status_fallback_and_json_detail(explorer_browser):
    """Non-JSON and empty failures retain useful fallback text/status."""
    state = explorer_browser
    page = state.page
    page.locator('.nav-group-btn[data-group="pbv7"]').click()
    page.locator('.nav-item[data-page="v7_strategy_explorer"]').click()
    expect(page.locator("#source-chip")).to_have_text("Session unavailable")
    for body, expected in [("synthetic unavailable", "synthetic unavailable"), ("", "HTTP 503"),
                           (json.dumps({"detail": REASON}), REASON)]:
        state.probe_body = body
        result = page.evaluate("() => apiFetch('/probe').catch(error => error.message)")
        assert result == expected
    assert state.errors == []


def test_pb8_reload_503_preserves_cached_edit_context_and_recovers(explorer_browser):
    """Exercise the real menu, reload, separate Guide and recovery using only intercepted data."""
    state = explorer_browser
    page = state.page
    state.bootstrap_status = 200
    page.locator('.nav-group-btn[data-group="pbv8"]').click()
    page.locator('.nav-item[data-page="v8_strategy_explorer"]').click()
    expect(page.locator('#source-chip')).to_have_text('Source: Synthetic recovery')
    assert page.url.endswith('/api/strategy-explorer-v8/main_page')
    expect(page.locator('#topnav')).to_be_visible()
    expect(page.locator('#main-content')).to_be_visible()
    page.locator('[data-stage="raw"]').click()
    config = {"config_version": 8, "backtest": {"starting_balance": 4321},
              "bot": {"long": {}, "short": {}}, "live": {}}
    page.locator('#raw-config-json').fill(json.dumps(config))
    expect(page.locator('#raw-config-status')).to_have_text('JSON valid. Snapshot updated.')
    # A nondefault stage and controls must survive a failed recovery snapshot.
    page.locator('[data-stage="movie"]').click()
    page.locator('#movie-frames-input').fill('37')
    page.locator('[data-stage="raw"]').click()
    saved = page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY)')
    assert json.loads(saved)['config'] == config
    key = page.evaluate('STRATEGY_REFRESH_CACHE_KEY')
    page.add_init_script("""
      window.cacheWrites = [];
      window.savedAtDocumentStart = sessionStorage.getItem(""" + json.dumps(key) + """);
      const originalSetItem = Storage.prototype.setItem;
      Storage.prototype.setItem = function(key, value) {
        if (this === sessionStorage) window.cacheWrites.push(key);
        return originalSetItem.call(this, key, value);
      };
    """)
    state.snapshot_error = True
    state.snapshot_status = 503
    page.reload()
    expect(page.locator('#messages')).to_contain_text('Failed to load Strategy Explorer session:')
    expect(page.locator('#source-chip')).to_have_text('Session unavailable')
    expect(page.locator('[data-stage="raw"]')).to_have_class('sb-section active')
    expect(page.locator('#raw-config-json')).to_contain_text('4321')
    expect(page.locator('#movie-frames-input')).to_have_value('37')
    expect(page.locator('#exchange-select')).to_have_value('binance')
    expect(page.locator('#coin-select')).to_have_value('BTC')
    assert page.evaluate('state.snapshot') is None
    # beforeunload legitimately updates saved_at on the old successful page.
    initial_saved = page.evaluate('window.savedAtDocumentStart')
    assert json.loads(initial_saved)['config'] == json.loads(saved)['config']
    saved = initial_saved
    assert page.evaluate('window.cacheWrites') == []
    assert page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY)') == saved
    # Even navigation and the unload persistence hook cannot overwrite it.
    page.locator('[data-stage="movie"]').click()
    assert page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY)') == saved
    state.snapshot_error = False
    page.reload()
    expect(page.locator('#source-chip')).to_have_text('Source: Synthetic recovery')
    expect(page.locator('[data-stage="raw"]')).to_have_class('sb-section active')
    assert page.evaluate('state.config') == config
    expect(page.locator('#movie-frames-input')).to_have_value('37')
    assert page.evaluate('Object.keys(explorerRequests).length') == 0
    # Successful automatic recalculation also resumes persistence after a failed
    # restore, without requiring another browser reload or resetting the stage.
    state.snapshot_error = True
    page.reload()
    expect(page.locator('#source-chip')).to_have_text('Session unavailable')
    state.snapshot_error = False
    config['backtest']['starting_balance'] = 5432
    page.locator('#raw-config-json').fill(json.dumps(config))
    expect(page.locator('#raw-config-status')).to_have_text('JSON valid. Snapshot updated.')
    expect(page.locator('[data-stage="raw"]')).to_have_class('sb-section active')
    assert page.evaluate('strategyRefreshRecoveryPending') is False
    assert json.loads(page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY)'))['config'] == config
    # Guide is an overlay on the same destination, with explicit close.
    destination = page.url
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-ovl')).to_be_visible()
    assert page.url == destination
    page.locator('#pbgui-shared-help-close').click()
    expect(page.locator('#pbgui-shared-help-ovl')).not_to_be_visible()
    for viewport, width in [(1280, 240), (1280, 160), (1280, 420), (740, None), (780, 420)]:
        page.set_viewport_size({"width": viewport, "height": 900})
        if width is not None:
            page.evaluate("width => { document.getElementById('sidebar').style.width = width + 'px'; }", width)
        assert page.locator('#sidebar').evaluate('el => el.scrollWidth <= el.clientWidth')
        expect(page.locator('[data-stage="movie"]')).to_be_visible()
    assert state.errors == []


def test_pb8_parallel_tabs_load_synthetic_sessions(explorer_browser):
    """Multiple browser tabs retain independent state while sharing the real Explorer entry point."""
    state = explorer_browser
    page = state.page
    state.bootstrap_status = 200
    # The fixture's route applies to this page. Copy the same intercepted handler
    # to additional pages; no request can escape to a runtime or exchange.
    context = page.context
    extra = [context.new_page() for _ in range(2)]
    try:
        for other in extra:
            other.route('**/*', state.respond)
        for other in [page, *extra]:
            other.goto('http://explorer.test/api/strategy-explorer-v8/main_page', wait_until='domcontentloaded')
        for other in [page, *extra]:
            expect(other.locator('#source-chip')).to_have_text('Source: Synthetic recovery')
    finally:
        for other in extra:
            other.close()


@pytest.mark.parametrize('snapshot_status', [200, 503])
def test_pb8_edits_during_delayed_restore_and_market_response(explorer_browser, snapshot_status):
    """Keep current stage/Frames through delayed success or 503 and a later market response."""
    state = explorer_browser
    page = state.page
    state.bootstrap_status = 200
    page.locator('.nav-group-btn[data-group="pbv8"]').click()
    page.locator('.nav-item[data-page="v8_strategy_explorer"]').click()
    expect(page.locator('#source-chip')).to_have_text('Source: Synthetic recovery')
    page.locator('[data-stage="raw"]').click()
    config = {"config_version": 8, "backtest": {"starting_balance": 4321},
              "bot": {"long": {}, "short": {}}, "live": {}}
    page.locator('#raw-config-json').fill(json.dumps(config))
    expect(page.locator('#raw-config-status')).to_have_text('JSON valid. Snapshot updated.')
    page.locator('[data-stage="movie"]').click()
    page.locator('#movie-frames-input').fill('37')
    page.locator('[data-stage="raw"]').click()
    state.hold_snapshots = True
    page.reload(wait_until='domcontentloaded')
    page.wait_for_function("Object.prototype.hasOwnProperty.call(explorerRequests, '/snapshot')")
    assert len(state.pending_snapshots) == 1
    expect(page.locator('#movie-frames-input')).to_have_value('37')
    stored = page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY)')
    assert json.loads(stored)['controls']['movie_frames'] == '37'
    page.locator('[data-stage="movie"]').click()
    page.locator('#movie-frames-input').fill('99')
    state.hold_snapshots = False
    snapshot_route = state.pending_snapshots.pop()
    if snapshot_status == 503:
        snapshot_route.fulfill(status=503, json={'detail': 'Synthetic delayed overload'})
        expect(page.locator('#source-chip')).to_have_text('Session unavailable')
        expect(page.locator('#messages')).to_contain_text('Synthetic delayed overload')
        expect(page.locator('#movie-frames-input')).to_have_value('99')
        expect(page.locator('[data-stage="movie"]')).to_have_class('sb-section active')
        assert page.evaluate('state.snapshot') is None
        assert page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY)') == stored
        assert page.evaluate('state.config') == config
        # After the temporary fault, a valid edit saves the current controls,
        # including edits that were deliberately not persisted during the 503.
        page.locator('[data-stage="raw"]').click()
        config['backtest']['starting_balance'] = 5432
        page.locator('#raw-config-json').fill(json.dumps(config))
        expect(page.locator('#raw-config-status')).to_have_text('JSON valid. Snapshot updated.')
        page.locator('[data-stage="movie"]').click()
        expect(page.locator('#movie-frames-input')).to_have_value('99')
        saved = json.loads(page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY)'))
        assert saved['config'] == config
        assert saved['controls']['movie_frames'] == '99'
        page.reload()
        expect(page.locator('[data-stage="movie"]')).to_have_class('sb-section active')
        expect(page.locator('#movie-frames-input')).to_have_value('99')
    else:
        state.hold_markets = True
        snapshot_route.fulfill(json=_snapshot(snapshot_route.request.post_data_json['config']))
        page.wait_for_function("Object.prototype.hasOwnProperty.call(explorerRequests, '/markets')")
        assert len(state.pending_markets) == 1
        page.locator('#movie-frames-input').fill('123')
        page.locator('#movie-visible-input').fill('75')
        state.hold_markets = False
        state.pending_markets.pop().fulfill(json={
            'ok': True, 'exchanges': ['binance'], 'coins_by_exchange': {'binance': ['BTC']}
        })
        expect(page.locator('#source-chip')).to_have_text('Source: Synthetic recovery')
        expect(page.locator('#movie-frames-input')).to_have_value('123')
        expect(page.locator('#movie-visible-input')).to_have_value('75')
        expect(page.locator('[data-stage="movie"]')).to_have_class('sb-section active')
        page.wait_for_function('strategyRefreshRecoveryPending === false')
        saved = json.loads(page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY)'))
        assert saved['config'] == config
        assert saved['controls']['stage'] == 'movie'
        assert saved['controls']['movie_frames'] == '123'
        assert saved['controls']['movie_visible'] == '75'
        page.reload()
        expect(page.locator('[data-stage="movie"]')).to_have_class('sb-section active')
        expect(page.locator('#movie-frames-input')).to_have_value('123')
    assert state.errors == []


def test_pb8_missing_ema_tabs_show_native_failure_and_preserve_cached_context(explorer_browser):
    """Synthetic native 422 is distinct from overload and missing candles in cold and cached tabs."""
    from api import strategy_explorer_v8 as api

    state, detail = explorer_browser, 'orchestrator compute_ideal_orders failed: MissingEma { symbol_idx: 0 }'
    page = state.page
    config = {'backtest': {'exchanges': ['binance'], 'starting_balance': 4321},
              'bot': {'long': {}, 'short': {}}, 'live': {'approved_coins': {'long': ['BTC'], 'short': []}}}
    state.bootstrap_status = 200
    state.bootstrap_snapshot = api._unavailable_snapshot(config, {}, detail)
    page.locator('.nav-group-btn[data-group="pbv8"]').click()
    page.locator('.nav-item[data-page="v8_strategy_explorer"]').click()
    extra = [page.context.new_page() for _ in range(2)]
    try:
        for other in extra:
            other.route('**/*', state.respond)
            other.goto('http://explorer.test/api/strategy-explorer-v8/main_page')
        for other in [page, *extra]:
            expect(other.locator('#engine-chip')).to_have_text('PB8 snapshot unavailable')
            expect(other.locator('#engine-chip')).to_have_class('chip err')
            expect(other.locator('#messages')).to_contain_text('MissingEma')
            expect(other.locator('#ohlcv-chip')).to_have_attribute('title', 'Candle availability unknown: native snapshot failed')
            assert other.evaluate('state.snapshot.ok') is False
            assert other.evaluate('state.config') == config
            assert 'No valid local PB8 candles' not in other.locator('body').inner_text()
        # Retain a previously successful edited config when the next restoration
        # fails, even though the bootstrap response contains default values.
        config['backtest']['starting_balance'] = 5432
        page.locator('[data-stage="raw"]').click()
        page.locator('#raw-config-json').fill(json.dumps(config))
        expect(page.locator('#raw-config-status')).to_have_text('JSON valid. Snapshot updated.')
        page.locator('[data-stage="movie"]').click()
        page.locator('#movie-frames-input').fill('37')
        page.locator('[data-stage="raw"]').click()
        key = page.evaluate('STRATEGY_REFRESH_CACHE_KEY')
        page.add_init_script("""
          window.savedAtStart = sessionStorage.getItem(""" + json.dumps(key) + """);
          window.cacheWrites = [];
          const originalSet = Storage.prototype.setItem;
          Storage.prototype.setItem = function(key, value) {
            if (this === sessionStorage) window.cacheWrites.push(key);
            return originalSet.call(this, key, value);
          };
        """)
        state.snapshot_error, state.snapshot_status, state.snapshot_detail = True, 422, detail
        page.reload()
        expect(page.locator('#source-chip')).to_have_text('Session unavailable')
        expect(page.locator('#engine-chip')).to_have_class('chip err')
        expect(page.locator('#messages')).to_contain_text('MissingEma')
        expect(page.locator('[data-stage="raw"]')).to_have_class('sb-section active')
        expect(page.locator('#raw-config-json')).to_contain_text('5432')
        expect(page.locator('#movie-frames-input')).to_have_value('37')
        expect(page.locator('#exchange-select')).to_have_value('binance')
        expect(page.locator('#coin-select')).to_have_value('BTC')
        assert page.evaluate('state.snapshot') is None
        assert page.evaluate('state.config') == config
        assert page.evaluate('sessionStorage.getItem(STRATEGY_REFRESH_CACHE_KEY) === window.savedAtStart')
        assert page.evaluate('window.cacheWrites') == []
        assert state.errors == []
    finally:
        for other in extra:
            other.close()


def test_pb9_menu_native_controls_guide_and_restore(explorer_browser):
    """Exercise the real version menu, inherited parameters, sidebar and tab restoration."""
    state = explorer_browser
    page = state.page
    state.bootstrap_status = 200
    config = {'config_version':'v9.0.0', 'bot':{'global':{'risk':{'max_positions':5}},
              'long':{'enabled':True},'short':{}},'backtest':{'exchanges':['binance']}}
    state.bootstrap_snapshot = {
        **_snapshot(config), 'param_groups':[{'key':'risk','label':'Risk','fields':['risk.max_positions']}],
        'param_field_meta':{'risk.max_positions':{'path':'risk.max_positions','type':'number','step':1}},
        'sides':{'long':{'params':{'risk':{'max_positions':5}}},'short':{'params':{'risk':{'max_positions':5}}}},
    }
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_strategy_explorer"]').click()
    assert page.url == 'http://explorer.test/api/strategy-explorer-v9/main_page'
    page.wait_for_function('state.markets && state.markets.exchanges.length')
    assert page.evaluate('document.title') == 'PBGui - PB9 Strategy Explorer'
    assert page.evaluate('window.PBGUI_NAV_CONFIG.current') == 'v9_strategy_explorer'
    assert page.evaluate('state.activeSimulationMode') == 'pb9_engine'
    assert page.evaluate('selectedMovieFrameOptions("").sim_max_candles') <= 20000
    expect(page.locator('#movie-engine-select')).to_have_value('pb9_engine')
    assert page.locator('#sidebar').evaluate('node=>node.offsetWidth') == 240
    for key, width in [('Home',160),('End',420)]:
        page.locator('#sidebar-resize').press(key)
        page.wait_for_function(f'document.getElementById("sidebar").offsetWidth === {width}')
        assert page.locator('#sidebar').evaluate('node=>node.scrollWidth<=node.clientWidth')
    slider = page.locator('#long-tuning [data-param-name="risk.max_positions"]')
    expect(slider).to_have_value('5')
    slider.press('ArrowRight')
    page.wait_for_function('state.config.bot.long.risk?.max_positions === 6')
    assert page.evaluate('state.config.bot.global.risk.max_positions') == 5
    assert page.evaluate('state.config.bot.short') == {}
    page.locator('[data-stage="movie"]').click()
    page.locator('#movie-step-select').select_option('15')
    page.locator('[data-stage="simulation"]').click()
    expect(page.locator('#btn-run-local-sim')).to_have_text('PB9 Native Replay')
    expect(page.locator('#btn-run-pb7-engine')).to_be_hidden()
    page.locator('#max-candles-input').fill('1200')
    destination = page.url
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-ovl')).to_be_visible()
    assert page.url == destination
    page.locator('#pbgui-shared-help-close').click()
    page.reload()
    page.wait_for_function('state.markets && state.markets.exchanges.length')
    expect(page.locator('[data-stage="simulation"]')).to_have_class('sb-section active')
    expect(page.locator('#movie-step-select')).to_have_value('15')
    expect(page.locator('#max-candles-input')).to_have_value('1200')
    assert page.evaluate('state.config.bot.long.risk.max_positions') == 6
    assert page.locator('#sidebar').evaluate('node=>node.offsetWidth') == 420
    for width in [750, 980]:
        page.set_viewport_size({'width':width,'height':800})
        assert page.locator('#sidebar').evaluate('node=>node.scrollWidth<=node.clientWidth')
        expect(page.locator('#main-content')).to_be_visible()
    assert not state.errors


def test_pb9_side_switch_sparse_balance_and_disabled_reload(explorer_browser):
    """Use current markets on side changes and keep Risk editable after a reload."""
    state = explorer_browser
    page = state.page
    config = {"config_version": "v9.0.0", "bot": {"long": {"enabled": True}, "short": {"enabled": False}}}
    settings = {"starting_balance": 100000, "start_date": "2021-04-01", "exchanges": ["binance"]}
    requests = []

    def markets(doc):
        """Return different approved coins for the two active sides."""
        coins = [coin for side, coin in (("long", "BTC"), ("short", "ETH")) if doc["bot"][side]["enabled"]]
        return {"exchanges": ["binance"], "coins_by_exchange": {"binance": coins}, "effective_backtest": settings}

    def snapshot(doc, coin):
        """Emulate an editable calculation failure for a configuration with both sides off."""
        available = bool(coin and coin in markets(doc)["coins_by_exchange"]["binance"])
        result = _snapshot(doc)
        result["market"]["coin"] = coin
        result["market"]["engine_status"] = "Ready" if available else "PB9 snapshot unavailable"
        result["ok"] = available
        result["messages"] = [] if available else [{"level": "error", "text": "Enable Long or Short in Risk"}]
        result["effective_backtest"] = settings
        result["param_groups"] = [{"key": "risk", "fields": ["enabled", "risk.total_wallet_exposure_limit_ratio"]}]
        result["param_field_meta"] = {"enabled": {"type": "bool", "path": "enabled"}}
        result["sides"] = {side: {"params": {"risk": {"total_wallet_exposure_limit_ratio": 1}, **doc["bot"][side]}}
                           for side in ("long", "short")}
        return result

    def calculate(route):
        """Observe the posted selection and the opted-in editable fallback."""
        payload = route.request.post_data_json
        requests.append(payload)
        route.fulfill(json=snapshot(payload["config"], payload["options"]["coin"]))

    def send_markets(route):
        """Delay one list while a newer parameter edit supersedes its request."""
        if state.hold_markets:
            state.pending_markets.append(route)
            return
        route.fulfill(json=markets(route.request.post_data_json["config"]))

    state.bootstrap_status = 200
    state.bootstrap_snapshot = snapshot(config, "BTC")
    page.route("**/strategy-explorer-v9/markets", send_markets)
    page.route("**/strategy-explorer-v9/snapshot", calculate)
    page.goto("http://explorer.test/api/strategy-explorer-v9/main_page")
    expect(page.locator("#balance-input")).to_have_value("100000")
    expect(page.locator("#coin-select")).to_have_value("BTC")
    ratio = page.locator("#long-tuning .param-slider")
    assert ratio.evaluate("el=>el.step") == "0.001"
    short = page.locator("#short-tuning .param-bool")
    long = page.locator("#long-tuning .param-bool")
    short.click()
    page.wait_for_function("state.snapshot.config.bot.short.enabled")
    state.hold_markets = True
    long.click()
    page.wait_for_function("state.marketsDirty && !!explorerRequests['/markets']")
    assert len(state.pending_markets) == 1
    page.evaluate("runSimulation('pb9_engine')")
    assert not any(path.endswith("/simulate") for _, path in state.requests)
    state.hold_markets = False
    ratio.press("ArrowRight")
    page.wait_for_function("state.snapshot.market.coin === 'ETH'")
    assert requests[-1]["config"]["bot"]["long"]["risk"]["total_wallet_exposure_limit_ratio"] == 1.001
    expect(page.locator("#coin-select")).to_have_value("ETH")
    short.click()
    expect(page.locator("#engine-chip")).to_have_text("PB9 snapshot unavailable")
    page.reload()
    expect(page.locator("#messages")).to_contain_text("Enable Long or Short in Risk")
    long.click()
    page.wait_for_function("state.snapshot.ok && state.snapshot.market.coin === 'BTC'")
    assert all(r["editable_fallback"] and r["options"]["balance"] == 100000 for r in requests)
    assert all("backtest" not in r["config"] for r in requests)
    assert page.evaluate("selectedMovieFrameOptions('').balance") == 100000
    assert not state.errors


def test_pb9_qualified_market_survives_missing_candles_and_raw_edits(explorer_browser):
    """A configured but empty first exchange must not replace the viable second venue."""
    state = explorer_browser
    page = state.page
    coin = "bybit::BTC/USDT:USDT"
    settings = {"exchanges": ["binance", "bybit"], "starting_balance": 100000, "start_date": "2021-04-01"}
    config = {"config_version": "v9.0.0", "backtest": {"exchanges": settings["exchanges"]},
              "bot": {"long": {"enabled": True, "universe": {"approved_coins": [coin]}}}}
    state.bootstrap_status = 200
    state.bootstrap_snapshot = {**_snapshot(config), "ok": False, "effective_backtest": settings,
                                "market": {"exchange": "binance", "coin": "", "engine_status": "Missing candles"}}
    payloads = []

    def calculate(route):
        """Record the exact selected venue and the post-edit defaults."""
        payload = route.request.post_data_json
        payloads.append(payload)
        result = _snapshot(payload["config"])
        result["market"].update(exchange="bybit", coin=coin)
        route.fulfill(json=result)

    page.route("**/strategy-explorer-v9/snapshot", calculate)
    page.route("**/strategy-explorer-v9/markets", lambda route: route.fulfill(json={
        "exchanges": settings["exchanges"], "coins_by_exchange": {"binance": [], "bybit": [coin]},
        "effective_backtest": settings}))
    page.goto("http://explorer.test/api/strategy-explorer-v9/main_page")
    expect(page.locator("#exchange-select")).to_have_value("bybit")
    expect(page.locator("#coin-select")).to_have_value(coin)
    page.locator('[data-stage="raw"]').click()
    config["bot"]["long"]["risk"] = {"max_positions": 3}
    page.locator("#raw-config-json").fill(json.dumps(config))
    expect(page.locator("#raw-config-status")).to_have_text("JSON valid. Snapshot updated.")
    assert payloads[-1]["options"]["exchange"] == "bybit"
    assert payloads[-1]["options"]["coin"] == coin
    assert payloads[-1]["options"]["balance"] == 100000
    assert payloads[-1]["config"] == config
    assert not state.errors


def _explorer_tool(page, tool, **arguments):
    """Round-trip an actual page registration, including tab binding and evidence validation."""
    from backend.ai.ai_strategy_explorer import action, bind, validate_receipt

    context = page.evaluate("PBGuiAI.collectContext({include_controls:false})")
    command = action(tool, bind(tool, arguments, context))["ui_action"]
    result = page.evaluate("""async command => {
        const event = new CustomEvent('pbgui:ai-ui-action', {cancelable:true, detail: command});
        window.dispatchEvent(event);
        if (!event.defaultPrevented) throw new Error('Unregistered Explorer command');
        return await command.browser_completion;
    }""", command)
    return validate_receipt(result, command["payload"])


@pytest.mark.parametrize("version", ["v7", "v8", "v9"])
def test_ai_explorer_workflow(explorer_browser, version):
    """Drive real controls and Plotly with bounded synthetic native/local results."""
    test = explorer_browser
    page = test.page
    base = "http://explorer.test/api/strategy-explorer" + ("" if version == "v7" else "-" + version)
    config = {"bot": {"long": {"n_positions": 2}, "short": {}}, "backtest": {"starting_balance": 1000}}
    field = "n_positions"
    if version == "v9":
        field = "risk.n_positions"
        config["bot"]["long"] = {"risk": {"n_positions": 2}}
    history = []
    start = 1617235200000
    candles = [{"timestamp": f"2021-04-01T00:{i:02}:00Z", "timestamp_ms": start + 60000 * i,
                "open": 90, "close": 92, "high": 94, "low": 89, "volume": 25} for i in range(12)]

    def snapshot(doc):
        """Expose one editable field and a visible order."""
        result = _snapshot(doc)
        result["param_groups"] = [{"key": "risk", "fields": [field]}]
        result["candles"] = candles
        result["sides"] = {"long": {"active": True, "params": doc["bot"]["long"],
            "orders": {"entries": [{"price": 90, "qty": 1, "order_type": "entry_normal_long"}]}}}
        return result

    def simulate(route):
        """Record posted configs to catch changes leaking from temporary variants."""
        body = route.request.post_data_json
        history.append(body["config"]["bot"]["long"])
        route.fulfill(json={"ok": True, "mode": body["mode"], "candles": candles,
            "metadata": {"start_timestamp_ms": start}, "events": {"long": [
                {"timestamp_ms": start, "event": "entry", "wallet_balance": 1000},
                {"timestamp_ms": start + 300000, "event": "close_normal_long", "wallet_balance": 950}]},
            "equities": [{"timestamp": candles[i]["timestamp"], "strategy_equity": v}
                         for i, v in [(0, 1000), (5, 900), (8, 1050)]] if version != "v7" else []})

    def movie(route):
        """Provide fresh data to the unmodified Plotly figure builder."""
        opts = route.request.post_data_json["options"]
        assert opts["start_date"] == "2021-04-01" and opts["start_time"] == "00:00"
        frames = [{"index": i, "timestamp": item["timestamp"], "candle": item,
                   "long": {"orders": {}, "summary": {}}, "short": {"orders": {}, "summary": {}}}
                  for i, item in enumerate(candles[:10])]
        route.fulfill(json={"ok": True, "frames": frames, "events": {}, "metadata": {}, "engine": opts["movie_engine"]})

    test.bootstrap_status = 200
    test.bootstrap_snapshot = snapshot(config)
    page.route(base + "/snapshot", lambda route: route.fulfill(json=snapshot(route.request.post_data_json["config"])))
    page.route(base + "/simulate", simulate)
    page.route(base + "/compare", lambda route: route.fulfill(json={"ok": True,
        "summary": {"coverage": {"partial": True}, "long": {"match": 3, "mismatch": 1}}}))
    page.route(base + "/movie/frames", movie)
    page.route(base + "/movie/export", lambda route: route.fulfill(body=b"synthetic", content_type="video/mp4"))
    page.goto(base + "/main_page")
    page.wait_for_function("state.markets && state.snapshotRevision === configRevision")
    read = "inspect_strategy_explorer"
    make = "strategy_explorer_movie"
    assert _explorer_tool(page, read)["coin"] == "BTC"
    assert _explorer_tool(page, read, view="parameters")["rows"][0]["parameter"] == field
    assert _explorer_tool(page, read, view="orders")["rows"][0]["price"] == 90
    assert _explorer_tool(page, read, view="candles")["high"] == 94
    assert _explorer_tool(page, make, operation="export_mp4")["error"] == "no_movie"
    assert _explorer_tool(page, "configure_strategy_explorer", coin="UNKNOWN")["error"] == "invalid_settings"
    assert _explorer_tool(page, "configure_strategy_explorer", parameter=field, side="long", value=3)["value"] == 3
    result = _explorer_tool(page, "simulate_strategy_explorer", parameter=field, side="long", candles=120,
                            engine="local" if version == "v7" else "native", values=[1, 4])
    assert result["simulation"]["drawdown_fraction"] == (0.05 if version == "v7" else 0.1)
    assert [item.get("risk", item)["n_positions"] for item in history] == [3, 1, 4]
    assert _explorer_tool(page, read, view="parameters")["rows"][0]["value"] == 3
    assert _explorer_tool(page, read, view="fills")["rows"][1]["kind"] == "close"
    if version != "v7":
        page.evaluate("applyBacktestHandoff({provenance_available: true}, '')")
    comparison = _explorer_tool(page, "compare_strategy_explorer", candles=120)
    assert comparison["partial"] and comparison["long"]["match"] == 3
    result = _explorer_tool(page, make, operation="generate", scene="largest_drawdown", frames=10, step_minutes=1)
    assert result["focus_ms"] == start + 300000 and not result["partial"]
    assert _explorer_tool(page, read, view="movie")["total"] == 10
    assert _explorer_tool(page, make, operation="play")["playing"]
    assert not _explorer_tool(page, make, operation="pause")["playing"]
    exported = _explorer_tool(page, make, operation="export_mp4")
    assert exported["download_ready"] and exported["bytes"] == 9
    expect(page.locator("#movie-export-download")).to_be_visible()
    page.evaluate("invalidateConfigRequests()")
    assert _explorer_tool(page, read, view="fills")["error"] == "stale"
    assert not test.errors


def _show_movie_frame(page, frame):
    """Show a known 420-frame movie with real Plotly controls and synthetic OHLCV."""
    page.evaluate("""async frame => {
        const frames = Array.from({length:420}, (_,i) => ({
            timestamp:new Date(Date.UTC(2021,3,1,0,i)).toISOString(),
            candle:{open:21,high:22,low:20,close:21+i%5/10},
            long:{orders:{},summary:{}},short:{orders:{},summary:{}}
        }));
        document.getElementById('movie-step-select').value = '1';
        applyMovieFrameResult({ok:true,engine:'pb9_engine',frames,metadata:{},events:{long:[
            {timestamp:frames[380].timestamp, event:'entry', qty:2, price:21, pos_price:21,
             pos_size:2, wallet_balance:1000, wallet_exposure:0.04}
        ]}});
        await state.moviePlotReady;
        const plot = document.getElementById('movie-plot');
        plot.scrollIntoView({block:'center'});
        await Plotly.animate(plot, [String(frame)], {mode:'immediate',frame:{duration:0,redraw:false},transition:{duration:0}});
    }""", frame)


def test_movie_fullscreen_restores_axes_and_frame(explorer_browser):
    """Resize the real Plotly animation with future candles beyond the visible frame."""
    test = explorer_browser
    test.bootstrap_status = 200
    page = test.page
    page.set_viewport_size({"width": 1787, "height": 940})
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_strategy_explorer"]').click()
    page.wait_for_function("state.markets && state.markets.exchanges.length")
    page.locator('[data-stage="movie"]').click()
    _show_movie_frame(page, 385)
    toggle = page.locator('#movie-plot .modebar-btn[data-title="Toggle Fullscreen"]')

    def check_plot(fullscreen):
        """Require the SVG and both clip boundaries to track their rendered host."""
        page.wait_for_function("""() => {
            const plot = document.getElementById('movie-plot');
            if ((document.fullscreenElement === plot) !== FULL) return false;
            const rect = selector => plot.querySelector(selector).getBoundingClientRect();
            const svg = rect('svg.main-svg');
            const padding = FULL ? 16 : 0;
            const box = plot._fullLayout._size;
            const clip = plot.querySelector('.plotclip rect');
            const guard = getComputedStyle(plot.querySelector('.overplot')).clipPath;
            return svg.width === plot.clientWidth - padding && svg.height === plot.clientHeight - padding
              && Number(clip.getAttribute('width')) === box.w && Number(clip.getAttribute('height')) === box.h
              && guard === 'inset(' + [box.t, box.r, box.b, box.l].join('px ') + 'px) view-box'
              && rect('g.legend').top > rect('.annotation').bottom;
        }""".replace("FULL", json.dumps(fullscreen)))
        assert page.evaluate("currentMovieFrameIndex()") == 385
        assert page.evaluate("document.querySelector('#movie-plot .slider-label').textContent") == "Frame: 386"
        assert page.evaluate("document.querySelector('#movie-plot .annotation').textContent.startsWith('Frame: 386')")
        assert page.evaluate("document.querySelector('#main-content').scrollWidth <= document.querySelector('#main-content').clientWidth")

    check_plot(False)
    toggle.click()
    check_plot(True)
    full_width = page.evaluate("document.getElementById('movie-plot')._fullLayout._size.w")
    page.keyboard.press("Escape")
    check_plot(False)
    # Reproduce a stale animation clip independently of GPU timing. Frame 381
    # must still paint while future frame 391 remains outside the visible plot.
    assert page.evaluate("""fullWidth => {
        const plot = document.getElementById('movie-plot');
        const clip = plot.querySelector('.plotclip rect');
        const width = clip.getAttribute('width');
        const marks = plot.querySelectorAll('.boxlayer path.box');
        function hit(index) {
            const mark = marks[index];
            mark.style.pointerEvents = 'all';
            const rect = mark.getBoundingClientRect();
            const visible = document.elementsFromPoint(rect.left + rect.width/2, rect.top + rect.height/2).includes(mark);
            mark.style.removeProperty('pointer-events');
            return visible;
        }
        clip.setAttribute('width', fullWidth);
        try { return [hit(380), hit(390)]; }
        finally { clip.setAttribute('width', width); }
    }""", full_width) == [True, False]
    for key in ("Home", "End"):
        page.locator("#sidebar-resize").press(key)
        check_plot(False)
    for width in (720, 1240, 1787):
        page.set_viewport_size({"width": width, "height": 940})
        check_plot(False)
    toggle.click()
    check_plot(True)
    toggle.click()
    check_plot(False)
    page.evaluate("stepMovieFrame(1)")
    page.wait_for_function("currentMovieFrameIndex() === 386")
    assert not test.errors


def test_movie_playback_tracks_4k_fullscreen(explorer_browser):
    """Two successive viewport changes must not leave a running movie clipped at the first size."""
    test = explorer_browser
    test.bootstrap_status = 200
    page = test.page
    normal = {"width": 2880, "height": 1260}
    page.set_viewport_size(normal)
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_strategy_explorer"]').click()
    page.wait_for_function("state.markets && state.markets.exchanges.length")
    page.locator('[data-stage="movie"]').click()
    _show_movie_frame(page, 170)
    toggle = page.locator('#movie-plot .modebar-btn[data-title="Toggle Fullscreen"]')
    buttons = page.locator('#movie-plot .updatemenu-button')
    buttons.first.click()
    page.wait_for_function("!moviePlaybackPaused && currentMovieFrameIndex() > 171")
    for full, viewport in [(True, {"width": 3840, "height": 2120}), (False, normal)]:
        toggle.click()
        # Chrome first promotes the plot, then changes the viewport to the monitor size.
        page.wait_for_function("full => !!document.fullscreenElement === full", full)
        page.set_viewport_size(viewport)
        page.wait_for_function("""() => {
            const plot = document.getElementById('movie-plot');
            return plot._fullLayout.width === plot.clientWidth - (document.fullscreenElement ? 16 : 0);
        }""")
        previous = page.evaluate("currentMovieFrameIndex()")
        for _ in range(3):
            page.wait_for_function("""last => {
                const plot = document.getElementById('movie-plot');
                return !plot._transitioning && !moviePlaybackPaused && currentMovieFrameIndex() > last;
            }""", previous)
            metrics = page.evaluate("""() => {
                const plot = document.getElementById('movie-plot');
                const svg = plot.querySelector('svg.main-svg').getBoundingClientRect();
                const box = plot._fullLayout._size;
                const clip = plot.querySelector('.plotclip rect');
                const tick = plot.querySelector('.xtick text').getBoundingClientRect();
                const frame = currentMovieFrameIndex();
                const candle = plot.querySelectorAll('.boxlayer path.box')[frame].getBoundingClientRect();
                return {frame, clipWidth: Number(clip.getAttribute('width')), width:box.w,
                    clipHeight:Number(clip.getAttribute('height')), height:box.h,
                    candleOffset:(candle.left+candle.right)/2 - svg.left - box.l - box.w,
                    tickOffset:tick.top - svg.top - box.t - box.h};
            }""")
            assert metrics["width"] == metrics["clipWidth"]
            assert metrics["height"] == metrics["clipHeight"]
            assert abs(metrics["candleOffset"]) < 2
            assert 0 <= metrics["tickOffset"] < 15
            previous = metrics["frame"]
    buttons.nth(3).click()
    page.wait_for_function("moviePlaybackPaused")
    assert not test.errors


def _open_explorer(test, version):
    """Open the real menu and wait until the synthetic market is ready."""
    test.bootstrap_status = 200
    page = test.page
    page.locator(f'.nav-group-btn[data-group="pb{version}"]').click()
    page.locator(f'.nav-item[data-page="{version}_strategy_explorer"]').click()
    page.wait_for_function("state.markets && state.snapshotRevision === configRevision")
    return page


@pytest.mark.parametrize("version", ["v7", "v8", "v9"])
def test_explorer_market_and_raw_edit_invalidate_results(explorer_browser, version):
    """Keep market overrides, fills, Compare and pending JSON tied to the correct inputs."""
    test = explorer_browser
    page = test.page
    base = "http://explorer.test/api/strategy-explorer" + ("" if version == "v7" else "-" + version)
    requests = []

    def snapshot(route):
        """Reflect the selected market and price in the response."""
        body = route.request.post_data_json
        requests.append(body["options"])
        result = _snapshot(body["config"])
        result["market"].update(coin=body["options"]["coin"], reference_price=body["options"]["reference_price"])
        route.fulfill(json=result)

    page.route(base + "/markets", lambda r: r.fulfill(json={
        "exchanges": ["binance"], "coins_by_exchange": {"binance": ["BTC", "ETH"]}}))
    page.route(base + "/snapshot", snapshot)
    page.route(base + "/simulate", lambda r: r.fulfill(json={
        "ok": True, "events": {"long": [{"event": "BTC entry", "price": 123}] * 672}}))
    page.route(base + "/compare", lambda r: r.fulfill(json={
        "ok": True, "summary": {"long": {"match": 9876}}}))
    _open_explorer(test, version)
    assert page.evaluate("document.getElementById('compare-max-candles').validity.valid")
    if version != "v7":
        expect(page.locator("#btn-run-compare")).to_be_disabled()
        page.evaluate("applyBacktestHandoff({compare_available: true}, '')")
    else:
        page.evaluate("""() => {
          const input = document.getElementById('reference-price-input');
          input.value = 123; input.dispatchEvent(new Event('change'));
        }""")
        page.wait_for_function("state.snapshot.market.reference_price === 123")
    page.locator('[data-stage="exchange-state"]').click()
    page.locator('#auto-exchange-params').click()
    page.wait_for_function("state.snapshotRevision === configRevision")
    page.evaluate("""() => {
      const input = document.getElementById('ep-min-cost');
      input.value = 7; input.dispatchEvent(new Event('change'));
    }""")
    page.wait_for_function("state.snapshotRevision === configRevision")
    page.locator('[data-stage="movie"]').click()
    page.locator('#movie-frames-input').fill('77')
    page.reload()
    page.wait_for_function("state.markets && state.snapshotRevision === configRevision")
    expect(page.locator('[data-stage="movie"]')).to_have_class('sb-section active')
    expect(page.locator('#movie-frames-input')).to_have_value("77")
    assert requests[-1]["exchange_params"]["min_cost"] == 7
    assert page.evaluate("!state.autoExchangeParams && state.exchangeParamOverrides.min_cost === 7")
    page.evaluate("applyBacktestHandoff({compare_available: true}, '')")
    page.locator('[data-stage="simulation"]').click()
    page.locator('#btn-run-local-sim').click()
    expect(page.locator('#sim-long')).to_contain_text("BTC entry")
    page.locator('#sim-long button').nth(1).click()
    expect(page.locator('#sim-long')).to_contain_text("501–672 of 672")
    expect(page.locator('#sim-long tbody tr').first).to_contain_text("501")
    page.locator('[data-stage="compare"]').click()
    page.locator('#btn-run-compare').click()
    page.wait_for_function("!!state.lastComparison")
    page.locator('#coin-select').select_option('ETH')
    page.wait_for_function("state.snapshot.market.coin === 'ETH'")
    assert requests[-1]["exchange_params"] == {}
    assert page.evaluate("""!state.lastComparison && !Object.keys(state.simulations).length &&
        !document.getElementById('sim-long').textContent.includes('BTC entry') &&
        !document.getElementById('compare-summary').textContent.includes('9876')""")
    page.locator('[data-stage="raw"]').click()
    page.locator('#raw-config-json').fill('{invalid')
    expect(page.locator('#raw-config-status')).to_contain_text("Invalid JSON")
    page.locator('[data-stage="simulation"]').click()
    expect(page.locator('#config-validation')).to_be_visible()
    for button in ("run-local-sim", "run-compare", "build-movie", "export-movie"):
        expect(page.locator("#btn-" + button)).to_be_disabled()
    assert not test.errors


def test_movie_utc_and_result_handoff(explorer_browser):
    """Unzoned PB7 candles and fills must align in Zurich in both seasons."""
    page = _open_explorer(explorer_browser, "v7")
    page.cdp.send("Emulation.setTimezoneOverride", {"timezoneId": "Europe/Zurich"})
    page.locator('[data-stage="movie"]').click()
    options = page.evaluate("""() => {
      applyBacktestHandoff({fill_start:'2025-01-01T14:00:00',fill_end:'2025-01-02T01:40:00'}, '');
      return selectedMovieFrameOptions('test');
    }""")
    assert options["start_time"] == "14:00"
    assert options["frames"] * options["step_mins"] > 700
    for month in ("01", "07"):
        diff = page.evaluate("""async month => {
          const frames = Array.from({length:10}, (_,i) => ({
            timestamp:'2025-'+month+'-01T14:0'+i+':00', candle:{open:21,high:22,low:20,close:21},
            long:{orders:{},summary:{}}, short:{orders:{},summary:{}}}));
          const spec = buildMovieFigureSpec({frames,events:{long:[{timestamp:frames[5].timestamp,qty:1,price:21}]}},9);
          const plot = await Plotly.newPlot('movie-plot',spec.data,spec.layout);
          const ax = plot._fullLayout.xaxis;
          return ax.d2l(spec.data[8].x[0])-ax.d2l(spec.data[0].x[5]);
        }""", month)
        assert abs(diff) <= 1000  # one-second jitter separates overlapping markers


def test_movie_limits_export_and_pending_request_cleanup(explorer_browser):
    """Reject impossible durations, remove stale downloads, cancel server work and reset pending UI."""
    test = explorer_browser
    page = _open_explorer(test, "v9")
    page.locator('[data-stage="movie"]').click()
    page.locator('#movie-step-select').select_option("240")
    expect(page.locator('#btn-build-movie')).to_be_disabled()
    expect(page.locator('#movie-validation')).to_contain_text("83")
    page.locator('#movie-step-select').select_option("1")
    page.locator('#movie-frames-input').fill("10")
    base = "http://explorer.test/api/strategy-explorer-v9"
    frames = [{"index": i + 1, "timestamp": f"2025-01-01T00:{i:02}:00Z",
               "candle": {"open": 21, "high": 22, "low": 20, "close": 21}} for i in range(10)]
    pending = []

    def movie(route):
        """Leave the second movie pending for an input change."""
        if route.request.post_data_json["options"]["frames"] == 11:
            pending.append(route)
        else:
            route.fulfill(json={"ok": True, "frames": frames, "events": {}})

    page.route(base + "/movie/frames", movie)
    page.route(base + "/movie/export", lambda r: r.fulfill(body=b"synthetic", content_type="video/mp4"))
    page.locator('#btn-export-movie').click()
    expect(page.locator('#movie-export-download')).to_be_visible()
    page.locator('#movie-frames-input').fill("11")
    assert page.evaluate("!lastMovieData && !lastMovieExportUrl && !document.querySelector('#movie-export-download').hasAttribute('href')")
    page.locator('#btn-build-movie').click()
    page.wait_for_function("!!movieProgressId")
    progress = page.evaluate("movieProgressId")
    page.locator('#movie-frames-input').fill("12")
    page.wait_for_function("!movieProgressId && !movieAbortController")
    expect(page.locator('#btn-build-movie')).to_be_enabled()
    assert pending and ("POST", f"/api/strategy-explorer-v9/movie/progress/{progress}/cancel") in test.requests
    page.evaluate("applyBacktestHandoff({compare_available:true}, '')")
    page.route(base + "/compare", lambda r: pending.append(r))
    page.locator('[data-stage="compare"]').click()
    page.locator('#btn-run-compare').click()
    page.wait_for_function("!!compareProgressId")
    page.locator('#compare-mismatches-only').click()
    expect(page.locator('#btn-run-compare')).to_be_enabled()
    expect(page.locator('#compare-summary')).to_contain_text('Settings changed')
    assert not page.locator('#compare-progress').is_visible()
    assert not test.errors


@pytest.mark.parametrize("version", ["v7", "v8", "v9"])
def test_explorer_remaining_width(explorer_browser, version):
    """All six stages fit the main view as the shared sidebar and window resize."""
    page = _open_explorer(explorer_browser, version)
    for width, key in [(1280, "Home"), (1280, "End"), (800, "End"), (720, None), (390, None)]:
        page.set_viewport_size({"width": width, "height": 900})
        if key:
            page.locator("#sidebar-resize").press(key)
        page.wait_for_timeout(200)
        overflow = page.evaluate("""async () => {
          const main = document.getElementById('main-content'), result = {};
          for (const button of document.querySelectorAll('.sb-section[data-stage]')) {
            button.click();
            await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
            if (main.scrollWidth > main.clientWidth) result[button.dataset.stage] = main.scrollWidth-main.clientWidth;
          }
          return result;
        }""")
        assert not overflow, (width, key, overflow)
    assert not explorer_browser.errors
