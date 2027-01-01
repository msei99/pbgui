"""Static contracts for explicitly registered, non-sensitive AI page context."""

from javascript_checks import run_javascript

from pathlib import Path
import textwrap


ROOT = Path(__file__).resolve().parents[2]
FRONTEND = ROOT / "frontend"
NAV = (FRONTEND / "pbgui_nav.js").read_text(encoding="utf-8")


def test_shared_context_boundary_projects_only_the_backend_schema() -> None:
    """The navigation collector should sanitize every page-provided context value."""
    assert "aiContextEntity" in NAV
    assert "aiContextFocusedField" in NAV
    assert "aiContextEvidence" in NAV
    assert "redactAIEvidenceText" in NAV
    assert ".replace(/([\"'])(authorization|password|passwd|secret|token|api[_ -]?key" in NAV
    assert "aiContextSensitiveName" in NAV
    assert "active.type === 'password'" in NAV
    for sensitive in ("password", "secret", "token", "api[_ -]?key", "credential", "session", "cookie", "log", "ssh"):
        assert sensitive in NAV
    assert "PBGUI_AI_PAGE_CONTEXT" in NAV
    assert "PBGUI_AI_PAGE_ACTIONS" in NAV
    assert "registerPageAction" in NAV
    assert "request.type !== 'page.perform_action'" in NAV
    assert "context.entities.some" in NAV
    assert "continuePageAction" in NAV
    assert "pbgui.ai.pending-navigation" in NAV
    assert "continuePageAction(_getApiOrigin() + route, request.action_id)" in NAV
    assert "completePageActionNavigation" in NAV
    drawer = (FRONTEND / "js" / "ai_drawer.js").read_text(encoding="utf-8")
    assert "window.PBGuiAI.completePageActionNavigation(actionId)" in drawer
    assert "FASTAPI_PAGES[String(target.page_key || '')]" in NAV
    assert "pbgui_ai_action" in NAV
    assert "collectAIControls" in NAV
    assert "previousByIdentity" not in NAV
    assert "current[0].descriptor.id = previous[0].descriptor.id" not in NAV
    assert "entry.identity !== identity" in NAV
    assert "entry = { id: 'control_' + _aiControlSequence, identity: identity }" in NAV
    assert "aiControlPageIdentity" in NAV
    assert "aiControlResourceIdentity" in NAV
    assert "aiControlStateIdentity" in NAV
    assert "pageIdentity," in NAV
    assert "options.include_controls === false ? [] : collectAIControls()" in NAV
    assert "entity_kind: 'ui_control'" in NAV
    assert "entity_kind: 'ui_control_label'" in NAV
    assert "id: 'activate'" in NAV
    assert "id: 'set_value'" in NAV
    assert "id: 'activate_by_label'" in NAV
    assert "id: 'set_value_by_label'" in NAV
    assert "resolveAIControlByName" in NAV
    assert "pages: collectAIPages()" in NAV
    assert "aiControlSensitive" in NAV
    assert "type === 'password' || type === 'file'" in NAV
    assert "element.placeholder || element.name || element.id" in NAV
    assert "element.placeholder || element.value" not in NAV
    assert "tryLocalCommand" in NAV
    assert "descriptor.context ? 0 : 1" in NAV
    assert "candidates.slice(0, 2048)" in NAV
    assert "var byteLimit = 256 * 1024" in NAV
    assert "new TextEncoder()" in NAV
    assert "encoder.encode(JSON.stringify(context)).byteLength" in NAV
    assert "rect.bottom >= 0" not in NAV
    assert "descriptor.name = controlContext ? controlContext + ' :: ' + label : label" in NAV
    assert "var selector = 'body *'" in NAV
    assert "element.hasAttribute('onclick')" in NAV
    assert "typeof element.onclick === 'function'" in NAV
    assert "style.cursor === 'pointer'" in NAV
    assert "aiSelectOptionAvailable" in NAV
    assert "!option.disabled && !option.hidden" in NAV
    assert "option.value === value && aiSelectOptionAvailable(option)" in NAV
    assert "#pbgui-dialog-ovl,#pbgui-confirm-ovl,#confirm-ovl" in NAV
    assert "key === '/'" not in NAV
    assert "delete|remove|loesch" in NAV
    assert "confirm|bestaetig" in NAV
    assert "focusedField" in NAV
    assert "context.evidence" in NAV
    page_action_handler = NAV.split("window.addEventListener('pbgui:ai-ui-action'", 1)[1].split("function executeLocalPageAction", 1)[0]
    failed_handler = page_action_handler.split("} catch (error) {", 1)[1]
    assert "request.browser_error = error" in failed_handler
    assert "event.preventDefault()" not in failed_handler
    assert "querySelectorAll('input" not in NAV
    assert "FormData" not in NAV


def test_ai_page_navigation_is_attempted_only_once_per_pending_action() -> None:
    """A stale action must be acknowledged instead of pulling manual navigation back."""
    functions = NAV.split("var _aiActionNavigationStorageKey", 1)[1].split("function aiControlVisible", 1)[0]
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const stored = new Map();
        const assigned = [];
        const window = {{
          location: {{
            href: 'http://localhost/api/backtest-v8/main_page',
            origin: 'http://localhost',
            assign(value) {{ assigned.push(value); }}
          }},
          sessionStorage: {{
            getItem(key) {{ return stored.has(key) ? stored.get(key) : null; }},
            setItem(key, value) {{ stored.set(key, value); }},
            removeItem(key) {{ stored.delete(key); }}
          }}
        }};
        let _aiActionNavigationTarget = '';
        const aiContextText = value => String(value || '').slice(0, 64);
        const _getApiOrigin = () => 'http://localhost';
        var _aiActionNavigationStorageKey{functions}

        assert.equal(continuePageAction('/api/optimize-v8/main_page', 'action-1'), true);
        assert.equal(assigned.length, 1);
        assert.equal(stored.get('pbgui.ai.pending-navigation'), 'action-1');

        _aiActionNavigationTarget = '';
        assert.equal(continuePageAction('/api/optimize-v8/main_page', 'action-1'), false);
        assert.equal(assigned.length, 1);

        completePageActionNavigation('action-1');
        assert.equal(stored.has('pbgui.ai.pending-navigation'), false);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_productive_pages_register_explicit_context_adapters() -> None:
    """Productive pages should expose their own state instead of relying on DOM scraping."""
    pages = (
        "welcome.html",
        "dashboard_main.html",
        "api_keys_editor.html",
        "cluster.html",
        "vps_manager.html",
        "vps_monitor.html",
        "services_monitor.html",
        "db_tools.html",
        "logging_monitor.html",
        "ai_chat.html",
        "market_data_main.html",
        "coin_data.html",
        "balance_calc.html",
        "v7_run.html",
        "v7_edit.html",
        "v7_backtest.html",
        "v7_optimize.html",
        "v7_strategy_explorer.html",
        "v7_pareto_explorer.html",
    )
    for name in pages:
        source = (FRONTEND / name).read_text(encoding="utf-8")
        if name == 'ai_chat.html':
            source += (FRONTEND / 'js/ai_setup.js').read_text(encoding='utf-8')
        assert "PBGUI_AI_PAGE_CONTEXT" in source or "registerPageContext" in source, name


def test_sensitive_pages_never_register_sensitive_values() -> None:
    """Credential and logging adapters may expose identity/section context, never values."""
    api_keys = (FRONTEND / "api_keys_editor.html").read_text(encoding="utf-8")
    logging = (FRONTEND / "logging_monitor.html").read_text(encoding="utf-8")
    api_adapter = api_keys.split("PBGUI_AI_PAGE_CONTEXT", 1)[1].split("}());", 1)[0]
    log_adapter = logging.split("registerPageContext", 1)[1].split("});", 1)[0]

    assert "editingName" in api_adapter
    assert "value" not in api_adapter
    assert "tradfiProfileId" not in api_adapter
    assert "apiKey" not in api_adapter
    assert "value" not in log_adapter
    assert "LogViewer" not in log_adapter


def test_services_context_binds_cmc_toolbar_controls_to_selected_key() -> None:
    """Changing the selected CMC key must invalidate delayed toolbar control IDs."""

    services = (FRONTEND / "services_monitor.html").read_text(encoding="utf-8")
    adapter = services.split("window.PBGuiAI.registerPageContext({", 1)[1]

    assert "_currentPanelId === 'pbcoindata' && _selectedCmcKeyId" in adapter
    assert "{ kind: 'cmc_key', name: _selectedCmcKeyId }" in adapter


def test_optimize_context_prefers_the_live_open_editor_config() -> None:
    """Opening or renaming a config after the drawer opens must update turn context."""
    source = (FRONTEND / "v7_optimize.html").read_text(encoding="utf-8")
    adapter = source.split("window.PBGUI_AI_PAGE_CONTEXT", 1)[1].split("window.PBGUI_NAV_CONFIG", 1)[0]

    assert "document.getElementById('editor-name')" in adapter
    assert "editorNameInput.value" in adapter
    assert "state.editingConfig" in adapter
    assert "kind: 'optimizer_config'" in adapter
    assert "state.selectedResultName" in adapter
    assert "selectedRun.pareto_count" in adapter
    assert "selectedRun.modified" in adapter
    assert "kind: 'optimizer_run'" in adapter
    assert "showConfigEntities" in adapter
    assert "state.panel === 'queue' && state.selectedQueue" in adapter
    assert "kind: 'optimizer_queue_item'" in adapter
    assert "name: String(queueItem.filename)" in adapter
    assert "id: 'show_log'" in adapter
    assert "openLogPanel(queueItem.filename, queueItem.name || queueItem.filename)" in adapter
    assert "['running', 'optimizing', 'provisioning', 'preparing', 'queued'].includes(item.status)" in adapter
    assert "(state.queue || []).concat(window.PBGuiVast ? window.PBGuiVast.queueItems() : [])" in adapter
    assert "state.selectedParetos" in adapter
    assert "8 - entities.length" in adapter
    assert "kind: 'pareto_candidate'" in adapter


def test_log_pages_register_one_generic_action_over_existing_viewers() -> None:
    """Optimize, Backtest, and bot editors should reuse their existing log functions."""
    backtest = (FRONTEND / "v7_backtest.html").read_text(encoding="utf-8")
    run_editor = (FRONTEND / "v7_edit.html").read_text(encoding="utf-8")

    assert "kind: 'backtest_queue_item'" in backtest
    assert "entity_kind: 'backtest_queue_item'" in backtest
    assert "showLog(queueItem.filename)" in backtest
    assert "kind: 'log_excerpt'" in run_editor
    assert "visibleRunLogLines(120)" in run_editor
    assert "terminal.children" in run_editor
    assert "line.classList.contains('lvp-hidden')" in run_editor
    assert "rect.bottom > viewportTop && rect.top < viewportBottom" in run_editor
    assert "_runLogViewer._lines.slice" not in run_editor
    assert "item.status === 'running' || item.status === 'backtesting'" in backtest
    assert "entity_kind: 'run_config'" in run_editor
    assert "return openLogPanel()" in run_editor


def test_vps_host_actions_follow_loaded_detail_and_live_buttons() -> None:
    """A second master, stale detail or disconnected socket must not redirect an update."""
    source = (FRONTEND / "vps_manager.html").read_text(encoding="utf-8")
    adapter = source[source.index("function aiHostKind"):source.index("    loadOverviewPrefs();", source.index("function aiHostKind"))]
    limit = NAV[NAV.index("function aiEntityLimit"):NAV.index("function aiControlPageIdentity")]
    script = limit + adapter + """
    const assert = browserAssert;
    const WebSocket = {OPEN:1};
    const store = {view:'overview', hostname:'', ws:{readyState:1}};
    const hosts = [{nav:'master', hostname:'local2', role:'master'},
                   {nav:'vps', hostname:'remote1', role:'master'},
                   ...Array.from({length:12}, (_, i) => ({nav:'vps', hostname:'host'+i}))];
    function getOverviewRows() {return hosts;}
    function isDeploysView() {return false;}
    function selectView(view, hostname) {Object.assign(store,{view,hostname,detail:null});}
    function fetchMasterDetail() {store.detail = {kind:'master', status:{}};}
    function fetchVpsDetail(hostname) {store.detail = {kind:'vps', hostname, status:{}};}
    let clicks = 0;
    const button = {dataset:{}, click(){clicks++;}};
    const document = {querySelector(selector) {
      return selector.includes('data-ai-update') ? button : null;
    }};
    const run = (id, kind, name) => window.PBGUI_AI_PAGE_ACTIONS.find(
      a => a.id === id && a.entity_kind === kind).run(name);
    const context = () => window.PBGUI_AI_PAGE_CONTEXT().entities;
    assert.equal(context().length, 14);
    assert.equal(context()[0].kind, 'vps_local_master');
    assert.equal(context()[1].kind, 'vps_remote_master');
    assert.equal(aiEntityLimit('system_vps_manager_fastapi','overview'), 256);
    assert.equal(aiEntityLimit('other','overview'), 8);
    assert.equal(run('open_vps_host','vps_local_master','remote1'), false);
    run('open_vps_host','vps_local_master','local2');
    assert.equal(context()[0].kind, 'local_update_target');
    assert.equal(run('update_pbgui','local_update_target','local2'), true);
    run('open_vps_host','vps_host','host11');
    assert.equal(context()[0].name, 'host11');
    assert.equal(run('update_pbgui','local_update_target','local2'), false);
    button.dataset.host = 'host10';
    const update = () => run('update_linux','remote_update_target','host11');
    assert.equal(update(), false);
    button.dataset.host = 'host11';
    store.detail.provisional = true;
    assert.equal(update(), false);
    store.detail.provisional = false;
    store.ws.readyState = 3;
    assert.equal(update(), false);
    store.ws.readyState = 1;
    button.disabled = true;
    assert.equal(update(), false);
    button.disabled = false;
    assert.equal(update(), true);
    assert.equal(clicks, 2);
    """
    script = "const window = {};\n" + script
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_selected_backtest_resources_survive_shared_nav_for_all_generations():
    """An exact PB9 selection must not degrade to an ambiguous result name."""
    function = NAV.split('  function aiContextEntity(value) {', 1)[1].split('  function aiContextFocusedField', 1)[0]
    script = "const assert={equal:(a,b)=>{if(a!==b)throw new Error('Values differ: '+String(a)+' != '+String(b));}}; const aiContextText=(v,n)=>String(v||'').slice(0,n); const aiContextSensitiveName=()=>false; function aiContextEntity(value){" + function
    script += """
    for (const version of ['v7','v8','v9']) {
      const resource='pbgui://backtest/'+version+'/'+'a'.repeat(32);
      assert.equal(aiContextEntity({kind:'backtest_result',version,name:'same_name',resource}).resource, resource);
      assert.equal(aiContextEntity({kind:'backtest_result',version,name:'same_name',resource:resource+'?secret=no'}).resource, undefined);
      assert.equal(aiContextEntity({kind:'backtest_result',version,name:'same_name',resource:resource.replace('/'+version+'/', '/v0/')}).resource, undefined);
    }
    """
    completed = run_javascript(['-e', script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_local_ui_shortcuts_do_not_consume_ohlc_or_analysis_questions():
    """A visible single Close button must not turn a candle question into a UI action."""
    function = NAV.split('  function tryLocalCommand(message) {', 1)[1].split('  window.PBGuiAI.tryLocalCommand', 1)[0]
    script = """
    const calls=[];
    const collectAIContext=()=>({actions:[{id:'show_log',entity_kind:'backtest_result'}],
      entities:[{kind:'backtest_result',name:'exact'}],
      controls:[{id:'close_chart',label:'Close',context:'chart',operations:['activate']}]});
    const executeLocalPageAction=(action,entity)=>{calls.push([action,entity]);return true;};
    function expect(value, expected){if(value!==expected)throw new Error('Unexpected local action');}
    function tryLocalCommand(message){
    """ + function + """
    for(const text of [
      'Check the exact open and close of the local Bybit HYPE candles beginning 2025-10-10 at 21:20 UTC and 21:21 UTC. Give each candle interval explicitly. Do not change anything.',
      'What was the candle close?', 'Show open and close prices from the log.',
      'Show the log and investigate the error.', 'Do not close the chart.',
      'Warum schliessen die Kurse unterschiedlich?', 'close position', 'open orders',
      'close the chart and compare the candles'
    ]) expect(tryLocalCommand(text).handled,false);
    expect(calls.length,0);
    for(const text of ['close','Please close the chart.','hide this window',
      'schliess das Fenster','bitte schließen','schliesse das Fenster bitte'])
      expect(tryLocalCommand(text).handled,true);
    for(const text of ['open the log','Please show me the log window.',
      'öffne das Logfenster','bitte zeig mir das Logfenster'])
      expect(tryLocalCommand(text).handled,true);
    expect(calls.length,10);
    """
    completed = run_javascript(['-e', script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
