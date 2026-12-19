"""Frontend contracts for the shared PB7/PB8 Balance Calculator."""

from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def test_balance_calculator_lives_under_information_navigation() -> None:
    """The shared calculator must have one Information menu identity and route."""
    nav = (ROOT / "frontend" / "pbgui_nav.js").read_text(encoding="utf-8")
    page = (ROOT / "frontend" / "balance_calc.html").read_text(encoding="utf-8")
    api = (ROOT / "api" / "balance_calc.py").read_text(encoding="utf-8")
    information = nav[nav.index("{ id: 'information'") : nav.index("{ id: 'pbv7'")]
    pbv7 = nav[nav.index("{ id: 'pbv7'") : nav.index("{ id: 'pbv8'")]

    assert "info_balance_calc" in information
    assert "info_balance_calc" not in pbv7
    assert "v7_balance_calc" not in nav
    assert "'info_balance_calc':  '/api/balance-calc/main_page'" in nav
    assert "'info_balance_calc':           '38_balance_calc'" in nav
    assert "current: 'info_balance_calc'" in page
    assert "PBv7 Balance Calculator" not in page
    assert "PB7 / PB8 Instance:" in page
    assert "%%TOKEN%%" not in page
    assert "session.token" not in api
    assert "credentials: 'same-origin'" in page
    assert "JSON.stringify({ name: inst.name, version: inst.version })" in page
    assert "inst.version === 'v8' ? 'PB8' : 'PB7'" in page
    assert "config_file" not in page


def test_pb8_backtest_handoffs_use_shared_balance_calculator() -> None:
    """PB8 editor and result actions must remain visible and resolve the canonical API."""
    shared = (ROOT / "frontend" / "js" / "editor_shared.js").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "backtest_editor_adapter.js").read_text(encoding="utf-8")
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert ".replace(/\\/api\\/backtest-v8$/, '/api/balance-calc')" in shared
    for action in ("goBalanceCalc", "goCalcBalance", "goBalanceCalculatorFromResult", "calcBalanceFromResult"):
        assert f"'{action}'" not in adapter
    assert "openBalanceCalculatorWithConfig(cfg" in page
    assert "/app/js/editor_shared.js?v=34" in page
    assert "/app/js/backtest_editor_adapter.js?v=23" in page


def test_pb8_run_sidebar_uses_shared_balance_calculator() -> None:
    """PB8 Run must show both calculator actions and resolve its API base."""
    shared = (ROOT / "frontend" / "js" / "editor_shared.js").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "run_editor_adapter.js").read_text(encoding="utf-8")
    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")

    assert ".replace(/\\/api\\/v8$/, '/api/balance-calc')" in shared
    assert 'data-v7-only onclick="goBalanceCalc()"' not in page
    assert 'data-v7-only onclick="calculateBalance()"' not in page
    assert 'onclick="goBalanceCalc()"' in page
    assert 'onclick="calculateBalance()"' in page
    assert "supportsBalanceCalculator: true" in adapter
    assert "/app/js/editor_shared.js?v=34" in page
    assert "/app/js/run_editor_adapter.js?v=19" in page


def test_pb7_run_links_directly_to_shared_calculator() -> None:
    """PB7 Run must provide a direct instance handoff to the Information page."""
    source = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")

    assert 'data-balance="' in source
    assert "function openBalanceCalculator(name)" in source
    assert "'/api/balance-calc/main_page?'" in source
    assert "instance_version: 'v7'" in source


def test_async_config_loading_cannot_overwrite_drafts_or_expose_stale_config() -> None:
    """Draft and instance loads must be ordered, visible, and safe to calculate."""
    page = (ROOT / "frontend" / "balance_calc.html").read_text(encoding="utf-8")

    assert '<select class="sb-input" id="sel-exchange"><option value="">' in page
    assert "if (!DRAFT_ID) loadInstanceConfig(d);" in page
    assert "var configLoadGeneration = 0;" in page
    assert "generation !== configLoadGeneration" in page
    assert "draftGeneration !== configLoadGeneration" in page
    assert "btnCalc.disabled = true;" in page
    assert "Loading config..." in page
    assert "selExchange.value = data.exchange || '';" in page
    assert "if (selExchange.value)" in page
    assert "Select an exchange to calculate." in page
    assert "// Failed to load config:" not in page
    assert "showError('Failed to load instance config:" in page


def test_run_balance_values_render_as_text():
    """Use the editor's actual renderer with synthetic markup in all response fields."""
    from browser_driver import sync_browser

    source = (ROOT / 'frontend/v7_edit.html').read_text()
    escape = source[source.index('function esc(s)'):source.index('var toastTimer', source.index('function esc(s)'))]
    calculate = source[source.index('async function calculateBalance()'):source.index('/* ─── Sidebar resize', source.index('async function calculateBalance()'))]
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page()
            page.set_content(''.join(f'<div id="bc-{name}"></div>' for name in
                                     ['modal', 'loading', 'result', 'error', 'recommendation', 'details']))
            result = page.evaluate("""async () => {
                const ensureRawJsonValidForSave=()=>true, ensureStructuredJsonFieldsValidForSave=()=>true;
                const getSelectedUserExchange=()=> 'fixture', collectConfig=()=>({}), runEditorAdapter={}, API_BASE='';
                let _bcRecommended;
                const value='<em>fixture</em>';
                const recommendation=Object.fromEntries(['side','symbol','min_order_price','total_wallet_exposure_limit',
                    'n_positions','entry_initial_qty_pct','calculated_balance','recommended_balance'].map(k=>[k,value]));
                const row={coin:value,balance:value};
                const data={exchange:value,recommendation,balance_long:[row],balance_short:[row]};
                window.PBGuiEditorShared={requestBalanceCalculation:async()=>data};
            """ + escape + calculate + """
                await calculateBalance();
                const count = document.body.textContent.split(value).length-1;
                data.recommendation=null;
                await calculateBalance();
                return [count, document.querySelectorAll('em').length,
                        document.getElementById('bc-recommendation').textContent.includes(value)];
            }""")
            assert result == [13, 0, True]
        finally:
            browser.close()
