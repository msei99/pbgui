"""Static frontend contracts for the standalone PB8 backtest page."""

from javascript_checks import run_javascript

from pathlib import Path
import textwrap


ROOT = Path(__file__).resolve().parents[2]


def _extract_function(source: str, name: str) -> str:
    """Extract one named inline JavaScript function."""
    marker = f"function {name}("
    start = source.find(marker)
    assert start >= 0, f"Could not find JavaScript function {name!r}"
    async_start = source.rfind("async ", max(0, start - 8), start)
    if async_start >= 0:
        start = async_start
    brace_start = source.find("{", start)
    depth = 0
    quote: str | None = None
    escaped = False
    for index in range(brace_start, len(source)):
        char = source[index]
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
            continue
        if char in ("'", '"', "`"):
            quote = char
        elif char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return source[start : index + 1]
    raise AssertionError(f"Could not extract complete JavaScript function {name!r}")


def test_v8_route_renders_the_v7_backtest_template() -> None:
    """PB8 must use the exact V7 page instead of maintaining a second editor."""
    api_source = (ROOT / "api" / "backtest_v8.py").read_text(encoding="utf-8")

    assert '"frontend" / "v7_backtest.html"' in api_source
    assert '"frontend" / "v8_backtest.html"' not in api_source
    assert not (ROOT / "frontend" / "v8_backtest.html").exists()
    assert '"%%BACKTEST_VERSION%%": "v8"' in api_source
    assert '"%%BACKTEST_NAV_CURRENT%%": "v8_backtest"' in api_source


def test_pb8_exposes_read_only_legacy_results_panel() -> None:
    """PB8 should reuse Legacy browsing and Compare while hiding unsafe write actions."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "backtest_editor_adapter.js").read_text(encoding="utf-8")

    assert "/app/js/backtest_editor_adapter.js?v=25" in page
    assert "items.push({ panel: 'legacy'" in adapter
    assert "initialPanels: ['configs', 'queue', 'results', 'archive', 'legacy']" in adapter
    assert "rebacktestSelectedLegacy" in adapter
    assert "addToRunFromLegacy" in adapter
    assert "deleteSelectedLegacyResults" in adapter
    assert "#ctx-legacy button[onclick]" in adapter
    assert "No legacy results found under ' + (backtestEditorAdapter.isV8 ? 'pb8' : 'pb7')" in page


def test_backtest_page_can_open_the_queue_panel_from_ai_navigation() -> None:
    """Completed AI queue actions should land directly on the created jobs."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    initialize = _extract_function(page, "initializeBacktestPageFromUrl")

    assert "url.searchParams.get('panel') === 'queue'" in initialize
    assert "selectPanel('queue')" in initialize


def test_backtest_queue_draft_opens_over_the_queue_panel() -> None:
    """Cross-page validation drafts should not misleadingly land on Configs."""

    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(page, "openInitialBacktestQueueDraftFromUrl")

    assert "selectPanel('queue')" in function
    assert "selectPanel('configs')" not in function
    assert function.index("selectPanel('queue')") < function.index("showInitialBacktestQueueDraftModal(items)")


def test_backtest_page_registers_existing_queue_log_function_as_page_action() -> None:
    """Selected Backtest jobs should expose the existing log viewer through the generic bridge."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "kind: 'backtest_queue_item'" in page
    assert "entity_kind: 'backtest_queue_item'" in page
    assert "showLog(queueItem.filename)" in page
    assert "item.status === 'running' || item.status === 'backtesting'" in page


def test_result_archive_export_batches_selection_without_long_sidebar_labels() -> None:
    """Multi-result archive exports should update once and keep progress text compact."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(page, "addResultToArchive")

    assert "results: sel.map(function(path)" in function
    assert "Adding ' + sel.length + ' result(s)..." in function
    assert "for (var i = 0; i < sel.length; i++)" not in function
    assert "setArchiveProgress('🗄 Adding ' + (i + 1)" not in function


def test_results_sidebar_shows_archive_push_only_for_pending_own_archive() -> None:
    """Results should reuse Git Push only while My Archive has local changes."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    pending = _extract_function(page, "ownArchiveHasPendingChanges")
    add_result = _extract_function(page, "addResultToArchive")
    load_archives = _extract_function(page, "loadArchives")
    push_archive = _extract_function(page, "pushArchive")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let archives = [];
        {pending}
        assert.equal(ownArchiveHasPendingChanges(), false);
        archives = [{{is_own: false, migration_status: {{git: {{dirty: true}}}}}}];
        assert.equal(ownArchiveHasPendingChanges(), false);
        archives = [{{is_own: true, migration_status: {{git: {{dirty: false}}}}}}];
        assert.equal(ownArchiveHasPendingChanges(), false);
        archives = [{{is_own: true, migration_status: {{git: {{dirty: true}}}}}}];
        assert.equal(ownArchiveHasPendingChanges(), true);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)

    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert 'id="btn-result-push-archive"' in page
    assert 'data-cross-version-action onclick="pushArchive()" style="display:none"' in page
    assert "await loadArchives();" in add_result
    assert "updateResultArchivePushVisibility();" in load_archives
    assert "loadArchives();" in push_archive


def test_shared_editors_emit_only_the_generation_specific_suite_reducer_alias() -> None:
    """PB8 must emit reducer while PB7 keeps aggregate without retaining the other alias."""
    backtest = _extract_function(
        (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8"),
        "collectConfig",
    )
    optimize = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    optimize_start = optimize.index("function collectEditorConfig(")
    optimize_end = optimize.index("\nfunction ", optimize_start + 1)
    optimize = optimize[optimize_start:optimize_end]

    for function, adapter in (
        (backtest, "backtestEditorAdapter"),
        (optimize, "optimizeEditorAdapter"),
    ):
        assert f"if ({adapter}.isV8)" in function
        assert "cfg.backtest.reducer =" in function
        assert "cfg.backtest.aggregate =" in function
        assert function.count("delete cfg.backtest.aggregate;") == 2
        assert function.count("delete cfg.backtest.reducer;") == 2


def test_exchange_multiselect_clicks_toggle_only_the_target_option() -> None:
    """Exchange dialogs add or remove one option per click without clearing peers."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "enableToggleMultiSelect")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        class Event {{ constructor(type, options) {{ this.type = type; this.bubbles = !!options.bubbles; }} }}
        let handler = null;
        let changes = 0;
        const select = {{
          dataset: {{}}, scrollTop: 37,
          addEventListener(type, callback) {{ assert.equal(type, 'mousedown'); handler = callback; }},
          focus() {{}},
          dispatchEvent(event) {{ assert.equal(event.type, 'change'); changes += 1; }}
        }};
        const binance = {{tagName: 'OPTION', selected: false}};
        const bybit = {{tagName: 'OPTION', selected: true}};
        {function}
        enableToggleMultiSelect(select);
        enableToggleMultiSelect(select);

        let prevented = 0;
        handler({{button: 0, target: binance, preventDefault() {{ prevented += 1; }}}});
        assert.equal(binance.selected, true);
        assert.equal(bybit.selected, true);
        assert.equal(select.scrollTop, 37);

        handler({{button: 0, target: binance, preventDefault() {{ prevented += 1; }}}});
        assert.equal(binance.selected, false);
        assert.equal(bybit.selected, true);
        assert.equal(prevented, 2);
        assert.equal(changes, 2);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert source.count("multiple data-toggle-multiselect") == 5
    assert "box.querySelectorAll('select[data-toggle-multiselect]').forEach(enableToggleMultiSelect)" in source


def test_suite_pareto_queue_draft_uses_each_candidates_bound_exchange() -> None:
    """Three scenario-bound candidates should create three jobs, not a 3x3 exchange matrix."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "getQueueDraftItemExchanges")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        {function}
        const selected = ['binance', 'bybit', 'hyperliquid'];
        const items = selected.map(exchange => ({{config: {{backtest: {{
          suite_enabled: true,
          exchanges: [exchange],
          scenarios: [{{label: exchange, exchanges: [exchange]}}]
        }}}}}}));
        assert.deepEqual(items.flatMap(item => getQueueDraftItemExchanges(item, selected)), selected);
        assert.deepEqual(getQueueDraftItemExchanges({{config: {{backtest: {{
          suite_enabled: true,
          scenarios: selected.map(exchange => ({{label: exchange, exchanges: [exchange]}}))
        }}}}}}, selected), selected);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    modal = _extract_function(source, "showInitialBacktestQueueDraftModal")
    assert "item && item.preserve_exchanges === true" in modal
    assert ": getQueueDraftItemExchanges(item, exchanges)" in modal


def test_validation_queue_draft_preserves_each_items_timerange() -> None:
    """Validation drafts must retain distinct Training, Holdout, and Full dates."""

    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _extract_function(source, name)
        for name in ("getQueueDraftItemExchanges", "showInitialBacktestQueueDraftModal")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const controls = {{
          'rbt-balance': {{value: '1000'}},
          'rbt-pbgui-data': {{checked: false}}
        }};
        const document = {{getElementById: id => controls[id] || null}};
        const backtestDialogDateInputHtml = () => '';
        const pbguiMarketDataDefaultCheckedAttr = () => '';
        const getInitialBacktestDraftName = () => 'fallback';
        const closeModal = () => {{}};
        const selectPanel = () => {{}};
        const wsRefresh = () => {{}};
        const toast = () => {{}};
        let modalBody = '';
        let submit = null;
        let queued = [];
        const showModal = (_title, body, buttons) => {{ modalBody = body; submit = buttons[0].action; }};
        const apiFetch = async (path, options) => {{
          assert.equal(path, '/queue');
          queued.push(JSON.parse(options.body));
          return {{}};
        }};
        {functions}

        const items = [
          {{name: 'candidate_train_01', preserve_timerange: true, preserve_exchanges: true, config: {{backtest: {{start_date: '2024-01-01', end_date: '2024-03-31', exchanges: ['binance', 'bybit']}}}}}},
          {{name: 'candidate_holdout_01', preserve_timerange: true, preserve_exchanges: true, config: {{backtest: {{start_date: '2026-06-01', end_date: '2026-08-30', exchanges: ['binance', 'bybit']}}}}}},
          {{name: 'candidate_full_timerange', preserve_timerange: true, preserve_exchanges: true, config: {{backtest: {{start_date: '2024-01-01', end_date: '2026-08-30', exchanges: ['binance', 'bybit']}}}}}}
        ];

        (async () => {{
          showInitialBacktestQueueDraftModal(items);
          assert.match(modalBody, /keeps its own configured start and end date/);
          assert.match(modalBody, /keeps its own configured exchange group/);
          submit();
          await new Promise(resolve => setImmediate(resolve));
          await new Promise(resolve => setImmediate(resolve));
          assert.deepEqual(queued.map(item => [item.name, item.config.backtest.start_date, item.config.backtest.end_date]), [
            ['candidate_train_01', '2024-01-01', '2024-03-31'],
            ['candidate_holdout_01', '2026-06-01', '2026-08-30'],
            ['candidate_full_timerange', '2024-01-01', '2026-08-30']
          ]);
          assert.equal(queued.length, 3);
          assert.equal(queued.every(item => JSON.stringify(item.config.backtest.exchanges) === '["binance","bybit"]'), true);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_v8_optimize_result_draft_opens_without_repreparing() -> None:
    """A complete PB8 Pareto config must enter the Backtest editor unchanged."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "openInitialBacktestDraftFromUrl")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const resultConfig = {{
          bot: {{long: {{forager: {{volume_ema_span_1m: 0}}}}}},
          optimize: {{bounds: {{long: {{forager: {{volume_ema_span_1m: [0, 0, 1]}}}}}}}}
        }};
        const window = {{
          location: {{href: 'https://example.test/backtest?opt_draft_id=draft-1&draft_name=pareto'}},
          history: {{replaceState() {{}}}}
        }};
        const document = {{title: 'Backtest'}};
        const backtestEditorAdapter = {{isV8: true}};
        let prepareCalls = 0;
        let openedConfig = null;
        async function apiFetch() {{ return {{config: resultConfig}}; }}
        async function prepareImportedBacktestConfig() {{ prepareCalls += 1; throw new Error('must not prepare'); }}
        function getInitialBacktestDraftName() {{ return 'pareto'; }}
        function clearInitialBacktestUrlParams() {{}}
        function selectPanel() {{}}
        function showConfigEditor(_name, config) {{ openedConfig = config; }}
        function toast() {{}}
        let editingConfig = '';
        {function}
        (async () => {{
          assert.equal(await openInitialBacktestDraftFromUrl(), true);
          assert.equal(prepareCalls, 0);
          assert.equal(openedConfig, resultConfig);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_backtest_editor_preserves_zero_minimum_coin_age() -> None:
    """Saving a Pareto draft must not replace an explicit zero-day age gate with 30."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    collect = _extract_function(source, "collectConfig")
    snippet = "\n".join(
        line.strip()
        for line in collect.splitlines()
        if "minimumCoinAgeDays" in line
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let inputValue = '';
        const document = {{getElementById(id) {{
          assert.equal(id, 'cfg-min-coin-age');
          return {{value: inputValue}};
        }}}};
        function serialize(value) {{
          inputValue = value;
          const cfg = {{live: {{}}}};
          {snippet}
          return cfg.live.minimum_coin_age_days;
        }}
        assert.equal(serialize('0'), 0);
        assert.equal(serialize('12.5'), 12.5);
        assert.equal(serialize(''), 30);
        assert.equal(serialize('invalid'), 30);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_v7_page_offers_saved_config_conversion() -> None:
    """PB7 config and result rows should expose the V8 migration handoff."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "convertConfigToV8" in source
    assert "convertResultToV8" in source
    assert 'id="sb-btn-convert-v8"' in source
    assert "btnConvertV8.disabled = !isExisting" in source
    assert "btnConvertV8.style.display = backtestEditorAdapter.isV8 ? 'none' : ''" in source
    assert "source_type: 'backtest_result'" in source
    assert "allowV8Convert: !backtestEditorAdapter.isV8" in source
    assert "/api/backtest-v8/migrate-v7" in source
    assert "source_name: name" in source


def test_v7_run_rows_offer_v8_conversion() -> None:
    """Each PB7 run config row should convert through the managed migration endpoint."""
    source = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")

    assert 'data-convert-v8="' in source
    assert 'data-convert-v9="' in source
    assert "function convertRunInstance(name, target = 'v8')" in source
    assert "source_type: 'run_config'" in source
    assert "/api/backtest-v8/migrate-v7" in source
    assert "window.PBGuiDialogs.alert" in source
    assert "showV8RunMigrationReviewWarnings" not in source
    assert "Converting V7 Run config to ' + label + '..." in source
    assert "Opening unsaved ' + label + ' Run preview..." in source
    assert "function setV8RunConversionStatus(message)" in source
    assert "className = 'v8-conversion-status'" in source


def test_v7_run_conversion_renders_structured_manual_review_error() -> None:
    """Run conversion must show actionable fields instead of stringifying detail objects."""
    source = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name) for name in ("v8RunMigrationError", "v8RunMigrationDetail")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        {functions}
        const error = v8RunMigrationError({{
          detail: {{
            code: 'migration_manual_review',
            message: 'Migration requires manual review: bot.long.example',
            report: {{
              manual_review_fields: ['bot.long.example'],
              dropped_unsupported_fields: ['bot.short.legacy'],
              mapped_fields: Array.from({{length: 100}}, (_, index) => 'mapped.' + index)
            }}
          }}
        }}, 422);
        assert.equal(error.message, 'Migration requires manual review: bot.long.example');
        assert.notEqual(error.message, '[object Object]');
        const detail = v8RunMigrationDetail(error);
        assert.match(detail, /bot\\.long\\.example/);
        assert.match(detail, /bot\\.short\\.legacy/);
        assert.doesNotMatch(detail, /mapped\\.99/);
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_v7_run_manual_review_conversion_opens_unsaved_pb8_editor_draft() -> None:
    """Reviewable official migration output must navigate to the PB8 editor without publishing."""
    source = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in (
            "v8RunMigrationError",
            "v8RunMigrationDetail",
            "convertRunInstance",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let requestBody = null;
        let conversionBusy = false;
        const BASE_PREFIX = '/mounted';
        const window = {{
          location: {{origin: 'https://example.test', href: ''}},
          PBGuiDialogs: {{alert() {{ throw new Error('alert must not open for a review draft'); }}}}
        }};
        async function fetch(_url, options) {{
          requestBody = JSON.parse(options.body);
          return {{
            status: 200,
            ok: true,
            async json() {{ return {{review_required: true, draft_id: 'review-draft', name: 'demo_v8', editor: 'run'}}; }}
          }};
        }}
        function toast() {{}}
        function setV8RunConversionStatus() {{}}
        {functions}
        convertRunInstance('demo').then(async () => {{
          assert.equal(requestBody.allow_manual_review_output, true);
          assert.equal(
            window.location.href,
            'https://example.test/api/v8/edit_page?new=1&draft_id=review-draft'
          );
          await convertRunInstance('demo', 'v9');
          assert.equal(requestBody.target_version, 'v9');
          assert.equal(window.location.href, 'https://example.test/api/v9/edit_page?new=1&draft_id=review-draft');
        }}).catch(error => {{ console.error(error); finishTest(1); }});
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    run_editor_source = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    assert "showRunMigrationReview(draftResp)" in run_editor_source
    assert "No manual field review is required." in run_editor_source
    assert "var manualRequired = report.manual_review_required === true || fields.length > 0;" in run_editor_source
    assert "status === 'pb_default' || status === 'review'" in run_editor_source
    assert "field === 'live.initial_entry_exec_max_market_dist_pct'" not in run_editor_source


def test_v8_run_editor_distinguishes_adjustments_from_manual_review() -> None:
    """A successful adjusted Run draft must not claim that unmarked fields require review."""
    source = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    function = _extract_function(source, "showRunMigrationReview")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const main = {{notice: null, prepend(node) {{ this.notice = node; }}}};
        const document = {{
          getElementById(id) {{ return id === 'main-content' ? main : null; }},
          createElement(tag) {{
            return {{
              tag,
              children: [],
              className: '',
              id: '',
              textContent: '',
              appendChild(node) {{ this.children.push(node); }},
              remove() {{}}
            }};
          }}
        }};
        {function}
        showRunMigrationReview({{
          migration_report: {{
            status: 'ok_with_adjustments',
            manual_review_required: false,
            manual_review_fields: [],
            dropped_unsupported_fields: [],
            pbgui_post_migration_adjustments: [{{code: 'freeze_disabled_side'}}]
          }}
        }});
        assert.match(main.notice.className, /migration-conversion-notice/);
        assert.equal(main.notice.children[0].textContent, 'V7 → V8 conversion completed');
        assert.match(main.notice.children[1].textContent, /No manual field review is required/);

        showRunMigrationReview({{
          migration_message: 'Review one field.',
          migration_report: {{
            manual_review_required: true,
            manual_review_fields: ['bot.long.risk.n_positions'],
            dropped_unsupported_fields: []
          }}
        }});
        assert.doesNotMatch(main.notice.className, /migration-conversion-notice/);
        assert.equal(main.notice.children[0].textContent, 'Manual V7 → V8 review required');
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_backtest_migration_keeps_age_choice_and_rejects_retired_raw_mode() -> None:
    """Only the supported coin-age decision can mutate a migration draft."""
    source = (ROOT / "frontend/v7_backtest.html").read_text()
    functions = "\n".join(_extract_function(source, name) for name in (
        "applyMigrationReviewDecision", "ensureMigrationReviewDecisionsResolvedForSave",
    ))
    script = textwrap.dedent(f"""
        const assert = browserAssert;
        const path = 'live.minimum_coin_age_days';
        const ageInput = {{value:'30', closest:() => ({{classList:{{remove() {{}}}}}})}};
        const select = {{value:'', classList:{{add() {{}},remove() {{}}}}, focus() {{this.focused=true;}}}};
        const document = {{getElementById:() => ageInput, querySelectorAll:() => [select]}};
        let toastMessage = '';
        const toast = message => {{toastMessage=message;}};
        const scheduleStructuredEditorSync = () => {{}};
        let _pendingMigrationReport = {{manual_review_required:true,manual_review_fields:[path],
          dropped_unsupported_fields:[],pbgui_post_migration_review_fields:[path],
          pbgui_review_decisions:[{{code:'minimum_coin_age_days',path,pb8_age_gate_value:30,resolved:false}}]}};
        {functions}
        assert.equal(ensureMigrationReviewDecisionsResolvedForSave(),false);
        assert.equal(select.focused,true);
        assert.match(toastMessage,/before saving/);
        select.value='pb7_coverage';
        applyMigrationReviewDecision(0,select);
        assert.equal(ageInput.value,'0');
        assert.equal(_pendingMigrationReport.pbgui_review_decisions[0].selected_value,0);
        assert.equal(_pendingMigrationReport.manual_review_required,false);
        assert.equal(_pendingMigrationReport.status,'ok_with_adjustments');
        assert.equal(ensureMigrationReviewDecisionsResolvedForSave(),true);
        select.value='pb8_age_gate';
        applyMigrationReviewDecision(0,select);
        assert.equal(ageInput.value,'30');
        _pendingMigrationReport.pbgui_review_decisions=[{{code:'we_excess_allowance_mode',resolved:false}}];
        select.value='legacy_raw';
        applyMigrationReviewDecision(0,select);
        assert.equal(_pendingMigrationReport.pbgui_review_decisions[0].resolved,false);
        assert.equal(ageInput.value,'30');
    """)
    completed = run_javascript(["-e",script],cwd=ROOT,text=True,capture_output=True,check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert "legacy_raw" not in source
    assert "we_excess_allowance_mode" not in source
    assert "0 days — match PB7 backtest data coverage" in source
    assert "days — keep PB8 exchange age gate" in source


def test_backtest_migration_displays_native_behavior_warning_without_choices() -> None:
    """Native bounded-exposure warnings remain visible without an obsolete selector."""
    source = (ROOT / "frontend/v7_backtest.html").read_text()
    function = _extract_function(source, "showMigrationReviewNotice")
    script = textwrap.dedent(f"""
        const assert = browserAssert;
        const nodes=[];
        const editor={{prepend(node) {{this.notice=node;}}}};
        const document={{getElementById:() => editor,createElement(tag) {{
          const node={{tag,children:[],appendChild(child) {{this.children.push(child);}}}};
          nodes.push(node);return node;
        }}}};
        {function}
        const warning='Raw/unclamped exposure is no longer supported; review and re-backtest.';
        showMigrationReviewNotice({{migration_report:{{manual_review_required:false,
          behavior_change_warnings:[warning],manual_review_fields:[],dropped_unsupported_fields:[]}}}});
        assert.equal(editor.notice.children[0].textContent,'V7 → V8 conversion completed');
        assert.ok(nodes.some(node => node.textContent === warning));
        assert.ok(!nodes.some(node => node.tag === 'select'));
    """)
    completed = run_javascript(["-e",script],cwd=ROOT,text=True,capture_output=True,check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_shared_editor_payload_preserves_migration_review_metadata() -> None:
    """Shared config normalization must not discard migration review details."""
    source = (ROOT / "frontend" / "js" / "editor_shared.js").read_text(encoding="utf-8")
    normalize = _extract_function(source, "normalizeEditorConfigPayload")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        {normalize}
        const report = {{manual_review_fields: ['live.price_distance_threshold']}};
        const values = {{'live.price_distance_threshold': 0.01}};
        const normalized = normalizeEditorConfigPayload({{
          config: {{live: {{}}}},
          param_status: {{}},
          migration_report: report,
          migration_review_values: values,
          migration_message: 'Migration requires manual review'
        }});
        assert.deepEqual(normalized.migration_report, report);
        assert.deepEqual(normalized.migration_review_values, values);
        assert.equal(normalized.migration_message, 'Migration requires manual review');
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_v7_backtest_manual_review_conversion_opens_unsaved_pb8_editor_draft() -> None:
    """Backtest config/result conversion must use the same manual-review draft handoff."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in (
            "v8MigrationError",
            "v8MigrationReportText",
            "migrateV7SourceToV8",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let requestBody = null;
        const BASE_PREFIX = '/mounted';
        const window = {{
          location: {{origin: 'https://example.test', href: ''}},
          PBGuiDialogs: {{alert() {{ throw new Error('alert must not open for a review draft'); }}}}
        }};
        async function fetch(_url, options) {{
          requestBody = JSON.parse(options.body);
          return {{
            status: 200,
            ok: true,
            async json() {{ return {{review_required: true, draft_id: 'review-draft', name: 'demo_v8', editor: 'backtest'}}; }}
          }};
        }}
        function toast() {{}}
        function setV8ConversionStatus() {{}}
        {functions}
        migrateV7SourceToV8({{source_type: 'backtest_result', source_name: 'demo', target_name: 'demo_v8'}}).then(() => {{
          assert.equal(requestBody.allow_manual_review_output, true);
          assert.equal(
            window.location.href,
            '/mounted/api/backtest-v8/main_page?opt_draft_id=review-draft&draft_name=demo_v8'
          );
        }}).catch(error => {{ console.error(error); finishTest(1); }});
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert "_pendingMigrationReviewDraft = draft && draft.migration_report ? draft : null" in source
    assert "showMigrationReviewNotice(_pendingMigrationReviewDraft)" in source
    assert "migration-review-notice" in source
    assert "Converting V7 config with PB8..." in source
    assert "Opening unsaved PB8 Backtest preview..." in source
    assert "function setV8ConversionStatus(message)" in source
    assert "left: 50%" in source


def test_v7_backtest_successful_conversion_always_opens_unsaved_draft() -> None:
    """Even a clean migration must enter the editor without publishing a V8 config."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in (
            "v8MigrationError",
            "v8MigrationReportText",
            "migrateV7SourceToV8",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const BASE_PREFIX = '/mounted';
        const window = {{
          location: {{origin: 'https://example.test', href: ''}},
          PBGuiDialogs: {{alert() {{ throw new Error('success dialog must not open'); }}}}
        }};
        async function fetch() {{
          return {{
            status: 200,
            ok: true,
            async json() {{
              return {{review_required: false, draft_id: 'clean-draft', name: 'demo_v8', editor: 'backtest'}};
            }}
          }};
        }}
        function toast() {{}}
        function setV8ConversionStatus() {{}}
        {functions}
        migrateV7SourceToV8({{source_type: 'backtest_config', source_name: 'demo', target_name: 'demo_v8'}}).then(() => {{
          assert.equal(
            window.location.href,
            '/mounted/api/backtest-v8/main_page?opt_draft_id=clean-draft&draft_name=demo_v8'
          );
        }}).catch(error => {{ console.error(error); finishTest(1); }});
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert "migration_report: _pendingMigrationReport" in source
    assert "_pendingMigrationReport = draft && draft.migration_report ? draft.migration_report : null;" in source


def test_v7_and_v8_share_the_same_backtest_shell() -> None:
    """The one backtest template must consume the shared shell and version adapter."""
    v7_source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    shell_source = (ROOT / "frontend" / "js" / "backtest_shell.js").read_text(encoding="utf-8")
    adapter_source = (ROOT / "frontend" / "js" / "backtest_editor_adapter.js").read_text(encoding="utf-8")

    assert '/app/css/backtest_shell.css?v=10' in v7_source
    assert '/app/js/backtest_shell.js?v=9' in v7_source
    assert '/app/js/backtest_editor_adapter.js?v=25' in v7_source
    assert "PBGuiBacktestShell.upgradeLegacy" in v7_source
    assert "PBGuiBacktestEditorAdapter.create(BACKTEST_VERSION)" in v7_source
    assert "sideConfig.risk" in adapter_source
    assert "setSideValue" in adapter_source
    for required_id in ("sidebar", "sidebar-inner", "sidebar-editor", "panel-configs", "panel-queue", "panel-results"):
        assert required_id in shell_source
    assert "source.remove()" in shell_source


def test_delayed_config_load_does_not_replace_results_sidebar() -> None:
    """A stale config response must not reopen the editor after navigation."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(_extract_function(source, name) for name in ("loadBacktestEditor", "editConfig", "newConfig", "markBacktestDraftSaved"))
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const backtestEditorAdapter = {{isV8: false}};
        let currentPanel = 'configs';
        let editingConfig = null;
        let backtestDraftEdited = true;
        let pendingResolve;
        let opened = [];
        function apiFetch() {{
          return new Promise(resolve => {{ pendingResolve = resolve; }});
        }}
        function showConfigEditor(name, config) {{ opened.push({{name, config}}); }}
        function toast() {{}}
        {functions}
        (async () => {{
          editConfig('alpha');
          currentPanel = 'results';
          pendingResolve({{name: 'alpha', config: {{source: 'saved'}}}});
          await new Promise(resolve => setImmediate(resolve));
          assert.deepEqual(opened, []);
          assert.equal(editingConfig, null);

          currentPanel = 'configs';
          editConfig('beta');
          pendingResolve({{name: 'beta', config: {{source: 'saved'}}}});
          await new Promise(resolve => setImmediate(resolve));
          assert.equal(opened.length, 1);
          assert.equal(opened[0].name, 'beta');

          const create = newConfig();
          currentPanel = 'results';
          pendingResolve({{config: {{source: 'template'}}}});
          await create;
          assert.equal(opened.length, 1);
          assert.equal(editingConfig, 'beta');
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_panel_navigation_closes_config_editor_sidebar_outside_configs() -> None:
    """Every non-Config panel must synchronously restore the normal action sidebar."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = source[source.index("var backtestReads="):source.index("window.addEventListener('pagehide'",source.index("var backtestReads="))] + _extract_function(source, "selectPanel")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let hidden = 0;
        let shown = 0;
        let rendered = 0;
        let loaded = 0;
        let selected = [];
        const window = {{location: {{href:'http://fixture.test/api/backtest-v8/main_page'}},
          PBGuiEditorShared: {{clearFixedValidationStatus() {{}}}}}};
        const document = {{getElementById() {{ return {{style: {{}}}}; }}}};
        const backtestShell = {{selectPanel(id) {{ selected.push(id); }}}};
        let rebacktestRequest = 0;
        let cancelled = 0;
        function editConfig() {{}}
        editConfig.request = {{abort() {{ cancelled++; }}}};
        let currentPanel = 'configs';
        let editingConfig = null;
        let _resultsEmptyRetryTimer = null, _resultsEmptyRetryCount = 0, _resultsLoadGeneration = 0, _resultsReadController = null;
        let configs = [{{}}], results = [{{}}], archives = [{{}}], legacyResults = [{{}}];
        let selectedArchiveName = '';
        function hideEditorSidebar() {{ hidden += 1; }}
        function showEditorSidebar() {{ shown += 1; }}
        function persistBacktestViewState() {{}}
        function renderConfigs() {{ rendered += 1; }}
        function renderResults() {{}}
        function renderLegacyResults() {{}}
        function loadConfigs() {{ loaded += 1; }}
        function loadResults() {{}}
        function loadArchives() {{}}
        function loadLegacyResults() {{}}
        function viewArchive() {{}}
        {function}
        selectPanel('results', {{persist: false, deferResultsLoad: true}});
        assert.equal(cancelled, 1);
        assert.equal(hidden, 1);
        assert.equal(currentPanel, 'results');
        assert.deepEqual(selected, ['results']);
        editingConfig = '__new__';
        selectPanel('configs', {{persist: false}});
        assert.equal(hidden, 1);
        assert.equal(currentPanel, 'configs');
        assert.equal(shown, 1);
        assert.equal(rendered, 0);
        assert.equal(loaded, 0);

        editingConfig = null;
        selectPanel('configs', {{persist: false}});
        assert.equal(rendered, 1);
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_editor_results_button_opens_the_unfiltered_results_panel() -> None:
    """The editor sidebar must always provide access to all backtest results."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    button_start = source.index('<button class="sb-btn" id="sb-btn-results"')
    button_markup = source[button_start : source.index("</button>", button_start)]
    functions = "\n\n".join(
        _extract_function(source, name) for name in ("showEditorSidebar", "goEditorResults")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const elements = {{
          'sb-btn-add-to-run': {{disabled: true}},
          'sb-btn-convert-v8': {{disabled: true, style: {{}}}},
          'results-filter': {{value: 'old text'}},
          'results-config-filter': {{value: 'old config'}}
        }};
        const document = {{getElementById(id) {{ return elements[id] || null; }}}};
        const window = {{location: {{href:'http://fixture.test/api/backtest-v8/main_page'}}}};
        const history = {{replaceState(_state, _unused, url) {{
          assert.equal(url.searchParams.get('edit_draft'), '1');
        }}}};
        const backtestEditorAdapter = {{isV8: true}};
        const backtestShell = {{setEditorMode(value) {{ assert.equal(value, true); }}}};
        let _ohlcvPreflightController = null;
        let editingConfig = '__new__';
        let _pendingResultFilter = 'old config';
        let closed = 0;
        let selectedPanel = '';
        function closeEditor() {{ closed += 1; }}
        function selectPanel(panel) {{ selectedPanel = panel; }}
        {functions}
        showEditorSidebar();
        assert.equal(elements['sb-btn-add-to-run'].disabled, true);
        assert.equal(elements['sb-btn-convert-v8'].style.display, 'none');
        goEditorResults();
        assert.equal(closed, 1);
        assert.equal(selectedPanel, 'results');
        assert.equal(_pendingResultFilter, '');
        assert.equal(elements['results-filter'].value, '');
        assert.equal(elements['results-config-filter'].value, '');
        """
    )

    assert " disabled" not in button_markup
    assert 'title="Show all backtest results"' in button_markup
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_queue_result_action_applies_filter_before_showing_results() -> None:
    """Queue result navigation must never expose the stale unfiltered table."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = "\n".join(_extract_function(source, name) for name in ("_clearResultsFilters", "viewConfigResults"))
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const backtestEditorAdapter = {{version:'v8', metadataDriven:false}};
        const configFilter = {{
          options: [{{value: ''}}],
          value: '',
          appendChild(option) {{ this.options.push(option); }}
        }};
        const nodes = {{
          'results-filter': {{value: 'old search'}},
          'results-config-filter': configFilter,
          'results-list': {{innerHTML: '<table>all results</table>'}}
        }};
        const document = {{
          getElementById(id) {{ return nodes[id] || null; }},
          createElement(tag) {{ assert.equal(tag, 'option'); return {{value: '', textContent: ''}}; }}
        }};
        let results = [];
        let _pendingResultFilter = '';
        let selectedSnapshots = [];
        let rendered = 0;
        let loadArgs = [];
        let hiddenCounts = 0;
        function selectPanel(panel, options) {{
          selectedSnapshots.push({{
            panel,
            deferred: !!(options && options.deferResultsLoad),
            config: configFilter.value,
            list: nodes['results-list'].innerHTML
          }});
        }}
        function renderResults() {{ rendered += 1; }}
        function loadResults(name, options) {{ loadArgs.push({{name, keepVisible: !!(options && options.keepVisible)}}); }}
        function hideResultsCountLabel() {{ hiddenCounts += 1; }}
        {function}

        viewConfigResults('target config');
        assert.equal(nodes['results-filter'].value, '');
        assert.equal(configFilter.value, 'target config');
        assert.equal(_pendingResultFilter, 'target config');
        assert.match(selectedSnapshots[0].list, /Checking for matching results/);
        assert.equal(selectedSnapshots[0].deferred, true);
        assert.equal(hiddenCounts, 1);

        results = [{{config_name: 'target config'}}];
        viewConfigResults('target config');
        assert.equal(_pendingResultFilter, '');
        assert.equal(selectedSnapshots[1].config, 'target config');
        assert.equal(selectedSnapshots[1].deferred, true);
        assert.equal(rendered, 1);
        assert.deepEqual(loadArgs, [
          {{name: 'target config', keepVisible: false}},
          {{name: 'target config', keepVisible: true}}
        ]);
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_small_results_load_in_one_bounded_request_with_server_config_filter() -> None:
    """All compact result summaries load in one request while charts remain lazy."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = source[source.index("var backtestReads="):source.index("window.addEventListener('pagehide'",source.index("var backtestReads="))] + _extract_function(source, "loadResults")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const backtestEditorAdapter = {{metadataDriven:false}};
        const nodes = {{
          'results-list': {{innerHTML: '<table>stale</table>'}},
          'results-count-label': {{textContent: '', style: {{display: ''}}}}
        }};
        const document = {{getElementById(id) {{ return nodes[id] || null; }}}};
        const requests = [];
        const appliedCounts = [];
        let paintFrames = 0;
        const window = {{location:{{href:'http://fixture/api/backtest-v8/main_page'}}, requestAnimationFrame(callback) {{ paintFrames += 1; setImmediate(callback); }}}};
        let results = [];
        let resultsByVersion = {{v7: [], v8: []}};
        let RESULTS_PAGE_SIZE = 100;
        let _pendingResultFilter = '';
        let _resultsLoadGeneration = 0, _resultsReadController = null;
        let _resultsEmptyRetryTimer = null;
        let _resultsEmptyRetryCount = 0;
        let currentPanel = 'results';
        function loopEvaluationSelection() {{ return null; }}
        function selectedResultsVersion() {{ return 'v8'; }}
        function backtestApiBase(version) {{ return '/api/backtest-' + version; }}
        function hideResultsCountLabel() {{ nodes['results-count-label'].style.display = 'none'; }}
        function resultsForSelectedVersion(items) {{ return items.filter(item => item.backtest_version === 'v8'); }}
        function _applyResultsData(items, filterName) {{
          assert.equal(filterName, 'target config');
          results = items;
          appliedCounts.push(items.length);
          nodes['results-count-label'].textContent = items.length + ' results';
          return items;
        }}
        function apiFetchFrom(base, path) {{
          requests.push(base + path);
          return Promise.resolve({{
            results: [
              {{path: '/new', config_name: 'target config'}},
              {{path: '/old', config_name: 'target config'}}
            ],
            pagination: {{total: 2, has_more: false, next_offset: 2}}
          }});
        }}
        function toast(message) {{ throw new Error(message); }}
        {function}

        loadResults('target config').then(() => {{
          assert.deepEqual(appliedCounts, [2]);
          assert.equal(results.length, 2);
          assert.equal(requests.length, 1);
          assert.match(requests[0], /offset=0&limit=100&name=target%20config&snapshot=new$/);
          assert.equal(paintFrames, 0);
          assert.equal(nodes['results-count-label'].textContent, '2 results');
        }}).catch(error => {{ console.error(error); finishTest(1); }});
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_progressive_results_render_preserves_selection_by_path() -> None:
    """Late result pages must restore selected rows from stable result paths."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "setResultRowSelection")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let _selectedResultPaths = new Set();
        function row(path) {{
          const classes = new Set();
          return {{
            dataset: {{path}},
            classList: {{
              toggle(name, enabled) {{ if (enabled) classes.add(name); else classes.delete(name); }},
              contains(name) {{ return classes.has(name); }}
            }}
          }};
        }}
        {function}
        const firstRender = row('/result/a');
        setResultRowSelection(firstRender, true);
        assert.deepEqual(Array.from(_selectedResultPaths), ['/result/a']);

        const replacementRow = row('/result/a');
        replacementRow.classList.toggle('selected', _selectedResultPaths.has(replacementRow.dataset.path));
        assert.equal(replacementRow.classList.contains('selected'), true);
        setResultRowSelection(replacementRow, false);
        assert.equal(_selectedResultPaths.size, 0);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert "_selectedResultPaths.has(r.path)" in source
    assert "_selectedResultPaths.clear()" in source
    assert "r.final_balance_estimated ? '~ ' : ''" in source


def test_delayed_v8_settings_load_does_not_replace_results_sidebar() -> None:
    """A deferred V8 editor render must stop after the user leaves Configs."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "showConfigEditor")
    function = function[: function.index("  resetBacktestEditorUiState();")] + "  resetBacktestEditorUiState();\n}"
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const backtestEditorAdapter = {{isV8: true}};
        const settings = {{exchange_options: []}};
        let currentPanel = 'configs';
        let resolveSettings;
        let settingsLoadPromise = new Promise(resolve => {{
          resolveSettings = () => {{ settingsLoadPromise = null; resolve(); }};
        }});
        let editorRenderCount = 0;
        function resetBacktestEditorUiState() {{ editorRenderCount += 1; }}
        {function}
        (async () => {{
          showConfigEditor('alpha', {{}});
          currentPanel = 'results';
          resolveSettings();
          await new Promise(resolve => setImmediate(resolve));
          assert.equal(editorRenderCount, 0);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_v8_result_without_saved_config_opens_as_new_draft() -> None:
    """A PB8 result group must not be reused as a nonexistent source config when saving under a new name."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = source.split("function rebacktestSelected()", 1)[1].split("/* Multiple:", 1)[0]
    source_logic = "\n".join(
        line.strip()
        for line in function.splitlines()
        if "hasSavedSource" in line or "editingConfig = hasSavedSource" in line
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        function resultEditorSource(isV8, configNames) {{
          const backtestEditorAdapter = {{isV8}};
          const configs = configNames.map(name => ({{name}}));
          const name = 'hash';
          let editingConfig = null;
          {source_logic}
          return editingConfig;
        }}
        assert.equal(resultEditorSource(true, ['saved-config']), '__new__');
        assert.equal(resultEditorSource(true, ['saved-config', 'hash']), 'hash');
        assert.equal(resultEditorSource(false, []), 'hash');
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_backtest_settings_modal_opens_immediately_then_refreshes_authoritative_values() -> None:
    """The settings dialog must render before its deduplicated backend refresh finishes."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("loadSettings", "renderSettingsModal", "syncOpenSettingsModal", "openSettingsModal", "settingsAdjustCpu")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let settings = {{cpu: 1, cpu_max: null, autostart: false, use_pbgui_market_data: false, hlcvs_cleanup_enabled: false, hlcvs_cleanup_days: 7, hlcvs_cleanup_interval_h: 24}};
        let settingsLoadPromise = null;
        let settingsModalDirty = false;
        const backtestEditorAdapter = {{metadataDriven:false}};
        let modalBody = '';
        let toastMessage = '';
        const elements = {{
          'set-cpu-val': {{value: '1'}},
          'set-cpu-max': {{textContent: ''}},
          'set-autostart': {{checked: false}},
          'set-pbgui-market-data': {{checked: false}},
          'set-cleanup-enabled': {{checked: false}},
          'set-cleanup-days': {{value: '7'}},
          'set-cleanup-interval': {{value: '24'}},
          'cleanup-opts': {{style: {{}}}}
        }};
        const window = {{navigator: {{hardwareConcurrency: 4}}}};
        const document = {{getElementById: id => elements[id] || null}};
        function showModal(_title, body) {{ modalBody = body; }}
        function toast(message) {{ toastMessage = message; }}
        function saveSettingsFromModal() {{}}
        let resolveFetch;
        let apiFetch = () => new Promise(resolve => {{ resolveFetch = resolve; }});
        {functions}
        (async () => {{
          const refresh = openSettingsModal();
          assert.match(modalBody, /max 4/);
          resolveFetch({{cpu: 8, cpu_max: 16, autostart: true, use_pbgui_market_data: true, hlcvs_cleanup_enabled: true, hlcvs_cleanup_days: 9, hlcvs_cleanup_interval_h: 12}});
          await refresh;
          assert.equal(elements['set-cpu-val'].value, 8);
          assert.equal(elements['set-cpu-max'].textContent, 'max 16');
          assert.equal(elements['set-autostart'].checked, true);
          settingsAdjustCpu(1);
          assert.equal(elements['set-cpu-val'].value, 9);
          apiFetch = () => Promise.reject(new Error('offline'));
          await openSettingsModal();
          assert.match(modalBody, /max 16/);
          assert.match(toastMessage, /Failed to refresh settings: offline/);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_shared_results_compare_routes_each_version_to_its_own_api() -> None:
    """A mixed PB7/PB8 comparison must load both equity files from their owning API."""
    page_source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    shell_source = (ROOT / "frontend" / "js" / "backtest_shell.js").read_text(encoding="utf-8")

    assert 'id="results-version-filter"' in shell_source
    assert '<option value="v9">PBv9</option><option value="both">All</option>' in shell_source
    assert "return fetchCSV(path, 'equity', r)" in page_source
    assert "var cacheKey = version + ':' + path" in page_source
    assert "resultApiBase(result) + '/results/' + file" in page_source
    assert "'PB' + item.version.toUpperCase()" in page_source


def test_ai_backtest_compare_selects_exact_results_and_opens_existing_chart() -> None:
    """The typed AI action should load, select, and compare exact managed result rows."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _extract_function(page, name)
        for name in ("aiBacktestSelectorMatches", "openAIBacktestCompare")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const backtestEditorAdapter = {{ version: 'v8' }};
        const versionFilter = {{ value: 'both' }};
        const compareEl = {{ scrollIntoView: options => {{ compareEl.scrolled = options; }} }};
        const document = {{ getElementById: id => id === 'results-version-filter' ? versionFilter : id === 'compare-chart-area' ? compareEl : null }};
        const results = [
          {{backtest_version:'v8', config_name:'grid', result_name:'a', exchange_dir:'binance', modified:'one', path:'path-a'}},
          {{backtest_version:'v8', config_name:'martingale', result_name:'b', exchange_dir:'bybit', modified:'two', path:'path-b'}}
        ];
        let panel = '', selected = [], compared = [], toastMessage = '';
        function _clearResultsFilters() {{}}
        function selectPanel(value, options) {{ panel = value; assert.equal(options.deferResultsLoad, true); }}
        async function loadResults() {{ return results; }}
        function setSelectedResults(paths) {{ selected = paths; }}
        function getSelectedResults() {{ return selected.slice(); }}
        async function _compareResultPaths(paths) {{ compared = paths; }}
        function toast(message) {{ toastMessage = message; }}
        {functions}
        (async () => {{
          await openAIBacktestCompare({{
            target: {{version:'v8'}},
            payload: {{selectors:[
              {{config_name:'grid', result_name:'a', exchange_dir:'binance', modified:'one'}},
              {{config_name:'martingale', result_name:'b', exchange_dir:'bybit', modified:'two'}}
            ]}}
          }});
          assert.equal(versionFilter.value, 'v8');
          assert.equal(panel, 'results');
          assert.deepEqual(selected, ['path-a', 'path-b']);
          assert.deepEqual(compared, selected);
          assert.deepEqual(compareEl.scrolled, {{block:'start'}});
          assert.match(toastMessage, /opened Results Compare for 2 backtests/);
          selected = [];
          compared = [];
          const outcome = await openAIBacktestCompare({{
            target: {{version:'v8'}},
            payload: {{mode:'add', selectors:[{{config_name:'grid',result_name:'a'}}]}}
          }});
          assert.equal(outcome, 'selected');
          assert.deepEqual(selected, ['path-a']);
          assert.deepEqual(compared, []);
          await openAIBacktestCompare({{
            target: {{version:'v8'}},
            payload: {{mode:'add', selectors:[
              {{config_name:'martingale', result_name:'b', exchange_dir:'bybit', modified:'two'}}
            ]}}
          }});
          assert.deepEqual(selected, ['path-a', 'path-b']);
          assert.deepEqual(compared, selected);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_compare_legend_reserves_rows_above_the_plot() -> None:
    """Large Compare legends must increase chart margin instead of covering backtests."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(page, "_compareLegendLayout")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        {function}
        const short = _compareLegendLayout([{{name:'eq short'}}, {{name:'bal short'}}], 1200);
        const many = _compareLegendLayout(
          Array.from({{length:26}}, (_, index) => ({{name:'equity candidate ' + index + ' with a long period and exchange label'}})),
          1200
        );
        assert.equal(short.marginTop, 64);
        assert.ok(many.marginTop > short.marginTop);
        assert.equal(many.height - many.marginTop, 760);
        """
    )
    completed = run_javascript(
        ["-e", script], cwd=ROOT, text=True, capture_output=True, check=False
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_ai_queue_batch_waits_for_exact_jobs_then_opens_results_compare() -> None:
    """Approved timeframe and validation jobs should compare automatically after completion."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _extract_function(page, name)
        for name in (
            "_resolveQueueComparePaths",
            "normalizeAIQueueCompareRequest",
            "storeAIQueueCompareRequest",
            "clearAIQueueCompareRequest",
            "selectAIQueueCompareRows",
            "retryAIQueueCompare",
            "maybeOpenAIQueueCompare",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const backtestEditorAdapter = {{isV8:true}};
        const currentPanel='queue';
        const AI_BACKTEST_COMPARE_KEY = 'pbgui:ai:backtest_compare:v1';
        let aiQueueCompareRequest = null, aiQueueCompareOpening = false, aiQueueCompareRetryCount = 0, aiQueueCompareRetryTimer = null;
        const stored = new Map();
        const sessionStorage = {{
          setItem: (key, value) => stored.set(key, value),
          getItem: key => stored.has(key) ? stored.get(key) : null,
          removeItem: key => stored.delete(key)
        }};
        const rows = [
          {{dataset:{{filename:'job-1'}}, classList:{{toggle:()=>{{}}}}}},
          {{dataset:{{filename:'job-2'}}, classList:{{toggle:()=>{{}}}}}}
        ];
        const versionFilter = {{value:'both'}};
        const compareEl = {{}};
        const document = {{
          querySelectorAll: () => rows,
          getElementById: id => id === 'results-version-filter' ? versionFilter : id === 'compare-chart-area' ? compareEl : null
        }};
        const queueItems = [
          {{filename:'job-1', name:'candidate', status:'complete', created:'2026-09-04T10:00:00'}},
          {{filename:'job-2', name:'candidate_holdout', status:'complete', created:'2026-09-04T10:01:00'}}
        ];
        const results = [
          {{config_name:'candidate', result_name:'result-1', path:'path-1', modified:'2026-09-04T10:02:00'}},
          {{config_name:'candidate_holdout', result_name:'result-2', path:'path-2', modified:'2026-09-04T10:03:00'}}
        ];
        let panel = '', selected = [], compared = [], toastMessage = '';
        function _parseIsoMillis(value) {{ return Date.parse(value); }}
        function loadResults() {{ return Promise.resolve(results); }}
        function _clearResultsFilters() {{}}
        function selectPanel(value) {{ panel = value; }}
        function setSelectedResults(paths) {{ selected = paths; }}
        function _compareResultPaths(paths) {{ compared = paths; return Promise.resolve(true); }}
        function toast(message) {{ toastMessage = message; }}
        {functions}
        (async () => {{
          assert.equal(storeAIQueueCompareRequest({{version:'v8', proposal_id:'proposal', filenames:['job-1','job-2'], created_at:Date.now()}}), true);
          maybeOpenAIQueueCompare();
          await new Promise(resolve => setImmediate(resolve));
          assert.equal(versionFilter.value, 'v8');
          assert.equal(panel, 'results');
          assert.deepEqual(selected, ['path-1', 'path-2']);
          assert.deepEqual(compared, selected);
          assert.equal(stored.has(AI_BACKTEST_COMPARE_KEY), false);
          assert.match(toastMessage, /Opened Results Compare for 2 completed backtests/);
          window.PBGuiBacktestV9 = {{rememberComparison:()=>{{}}}};
          backtestEditorAdapter.version='v9';
          const source_resource='pbgui://backtest/v9/'+'a'.repeat(32);
          results.push({{path:'original',resource:source_resource}},
                       {{path:'candidate/job-10/combined/a',config_name:'candidate'}},
                       {{path:'candidate/job-1/combined/b',config_name:'candidate'}});
          queueItems[0].status='running';
          assert.equal(storeAIQueueCompareRequest({{version:'v9',source_resource,filenames:['job-1'],created_at:Date.now()}}),true);
          maybeOpenAIQueueCompare();
          assert.deepEqual(compared,['path-1','path-2']);
          queueItems[0].status='complete';
          maybeOpenAIQueueCompare();
          await new Promise(resolve => setImmediate(resolve));
          assert.deepEqual(compared,['original','candidate/job-1/combined/b']);
          const batch={{version:'v9',kind:'pareto',filenames:['job-1','job-2'],created_at:Date.now()}};
          assert.equal(normalizeAIQueueCompareRequest({{...batch,kind:undefined}}),null);
          assert.equal(normalizeAIQueueCompareRequest({{...batch,filenames:['job-1','job-1']}}),null);
          results.push({{path:'candidate/job-2/combined/c',config_name:'candidate_holdout'}});
          assert.equal(storeAIQueueCompareRequest(batch),true);
          maybeOpenAIQueueCompare();
          await new Promise(resolve => setImmediate(resolve));
          assert.deepEqual(compared,['candidate/job-1/combined/b','candidate/job-2/combined/c']);
          const rerun={{...batch,kind:'result_rerun',source_resource}};
          assert.equal(normalizeAIQueueCompareRequest({{...rerun,filenames:['job-1']}}),null);
          assert.equal(storeAIQueueCompareRequest(rerun),true);
          assert.equal(aiQueueCompareRequest.source_resource,undefined);
          compared=[];
          maybeOpenAIQueueCompare();
          await new Promise(resolve => setImmediate(resolve));
          assert.deepEqual(compared,['candidate/job-1/combined/b','candidate/job-2/combined/c']);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_ai_approval_clients_stage_queue_compare_handoff() -> None:
    """The shared chat stages exact batches; AI Setup opens that same drawer."""
    nav = (ROOT / "frontend" / "pbgui_nav.js").read_text(encoding="utf-8")
    drawer = (ROOT / "frontend" / "js" / "ai_drawer.js").read_text(encoding="utf-8")
    chat = (ROOT / "frontend" / "ai_chat.html").read_text(encoding="utf-8")

    assert "openQueuedBacktestCompare" in nav
    assert "filenames.length > 1000" in nav
    assert "pbgui:ai:backtest_compare:v1" in nav
    assert "openQueuedBacktestCompare(result)" in drawer
    setup = (ROOT / "frontend/js/ai_setup.js").read_text(encoding="utf-8")
    assert "pbgui:ai-action-completed" in drawer
    assert "open-assistant" in chat
    assert "getElementById('pbgui-ai-btn')" in setup
    assert "openQueuedBacktestCompare(result)" not in chat


def test_shared_results_delete_routes_each_version_to_its_own_api() -> None:
    """Mixed PB7/PB8 deletion must remain enabled and use each result's backend."""
    page_source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert 'data-cross-version-action onclick="deleteSelectedResults()"' in page_source
    assert "return resultApiFetch(result, '/results?path='" in page_source
    assert "encodeURIComponent(result.path)" in page_source


def test_v8_archive_results_can_open_the_pb8_run_editor() -> None:
    """PB8 keeps the shared Archive panel and routes PB8 configs into a PB8 Run draft."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "backtest_editor_adapter.js").read_text(encoding="utf-8")

    assert "items.push({ panel: 'archive'" in adapter
    assert "'/backtest-v7'" in adapter
    assert "window.addToRunFromArchive = function()" in adapter
    assert "window.archiveResultApiFetch" in adapter
    assert "return navigate(config || {}, {}, name)" in adapter
    assert "'addResultToArchive'" not in adapter.split("var unsupported =", 1)[1].split("];", 1)[0]
    assert "backtest_version: selectedResult.backtest_version || backtestEditorAdapter.version" in page
    assert "archiveResultApiFetch" in page
    assert "{ showVersion: true, showStrategy: true, columnContext: 'archive' }" in page
    assert "Add to Run is available only for PB7 archive results." not in page


def test_v8_backtest_result_can_open_pb8_optimize() -> None:
    """The existing PB8 optimize-draft contract must remain reachable from selected results."""
    adapter = (ROOT / "frontend" / "js" / "backtest_editor_adapter.js").read_text(encoding="utf-8")
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "window.optimizeFromResult = resultOptimizeAction('v8', origin)" in adapter
    assert "'/api/optimize-' + version + '/main_page?opt_draft_id='" in adapter
    unsupported = adapter.split("var unsupported =", 1)[1].split("];", 1)[0]
    assert "'optimizeFromResult'" not in unsupported
    assert "/app/js/backtest_editor_adapter.js?v=25" in page

    function = _extract_function(adapter, 'resultOptimizeAction')
    script = textwrap.dedent(f"""
        const assert = browserAssert;
        const requests = [];
        const source = {{config_version:'fixture',bot:{{native:true}}}};
        const window = {{location:{{href:''}}, getSelectedResults() {{return ['group/result'];}},
          apiFetch(path, options) {{
            requests.push([path, options]);
            return Promise.resolve(path === '/optimize-draft' ? {{draft_id:'draft'}} : source);
          }}, toast(message) {{throw new Error(message);}}}};
        {function}
        (async () => {{
          for (const version of ['v8','v9']) {{
            requests.length = 0;
            await resultOptimizeAction(version, '/mounted')();
            assert.equal(requests[0][0], '/results/config?path=group%2Fresult');
            assert.equal(requests[1][0], '/optimize-draft');
            assert.deepEqual(JSON.parse(requests[1][1].body), {{config:source}});
            assert.equal(window.location.href,
              '/mounted/api/optimize-' + version + '/main_page?opt_draft_id=draft&draft_name=result');
          }}
        }})().catch(error => {{console.error(error);finishTest(1);}});
    """)
    completed = run_javascript(['-e', script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_v8_result_add_to_run_uses_direct_canonical_draft() -> None:
    """PB8 result handoff must avoid a redundant result fetch and PB8 prepare subprocess."""

    adapter = (ROOT / "frontend" / "js" / "backtest_editor_adapter.js").read_text(encoding="utf-8")
    handoff = _extract_function(adapter, "installRunHandoff")

    assert "window.apiFetch('/results/run-draft'" in handoff
    assert "body: JSON.stringify({ path: selected[0] })" in handoff
    add_to_run = handoff.split("window.addToRun = function()", 1)[1].split("window.addToRunFromArchive", 1)[0]
    assert "'/results/config?path='" not in add_to_run
    assert "openDraft(payload, payload.name || 'pb8-run')" in add_to_run


def test_v8_backtest_strategy_explorer_handoffs_use_cookie_drafts() -> None:
    """PB8 config and result handoffs must remain visible and use opaque same-origin drafts."""
    adapter = (ROOT / "frontend" / "js" / "backtest_editor_adapter.js").read_text(encoding="utf-8")
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    unsupported = adapter.split("var unsupported =", 1)[1].split("];", 1)[0]
    assert "'goStrategyExplorer'" not in unsupported
    assert "'strategyExplorerFromResult'" not in unsupported
    assert "'/api/strategy-explorer-v8'" in page
    assert "credentials: 'same-origin'" in _extract_function(page, "goStrategyExplorer")
    result_handoff = _extract_function(page, "strategyExplorerFromResult")
    assert "override_configs: selectedResult.override_configs || {}" not in result_handoff
    assert "result_path: path" in result_handoff
    assert "provenance: { kind: 'backtest_result' }" in result_handoff
    assert "if (!selectedIsNative) url += '&result_path='" in result_handoff
    assert "Authorization" not in result_handoff


def test_v8_supports_every_shared_native_backtest_operation() -> None:
    """PB8 must expose every config, queue, and result route used by its shared page."""
    api_source = (ROOT / "api" / "backtest_v8.py").read_text(encoding="utf-8")
    required_routes = (
        '@router.get("/settings")',
        '@router.post("/settings")',
        '@router.get("/configs/new-config")',
        '@router.post("/configs/prepare")',
        '@router.get("/result-metrics")',
        '@router.get("/configs")',
        '@router.get("/configs/{name}")',
        '@router.put("/configs/{name}")',
        '@router.delete("/configs/{name}")',
        '@router.get("/queue")',
        '@router.post("/queue")',
        '@router.post("/queue/{filename}/start")',
        '@router.post("/queue/{filename}/restart")',
        '@router.post("/queue/{filename}/stop")',
        '@router.delete("/queue/{filename}")',
        '@router.post("/queue/clear-finished")',
        '@router.get("/queue/{filename}/log")',
        '@router.get("/results")',
        '@router.get("/results/analysis")',
        '@router.get("/results/config")',
        '@router.post("/results/run-draft")',
        '@router.get("/results/files")',
        '@router.get("/results/equity")',
        '@router.get("/results/price")',
        '@router.get("/results/fills")',
        '@router.get("/results/image")',
        '@router.delete("/results")',
        '@router.post("/optimize-draft")',
        '@router.get("/optimize-draft/{draft_id}")',
        '@router.post("/queue-draft")',
        '@router.get("/queue-draft/{draft_id}")',
    )

    for route in required_routes:
        assert route in api_source


def test_combined_pb8_result_builds_price_market_options() -> None:
    """Configured exchanges from a combined PB8 result must populate the shared price selector."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "resultPriceMarkets")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        {function}
        const markets = resultPriceMarkets({{
          exchange_dir: 'combined',
          exchanges: ['binance', 'bybit'],
          coins: ['HYPE']
        }});
        assert.deepEqual(markets, [
          {{exchange: 'binance', coin: 'HYPE'}},
          {{exchange: 'bybit', coin: 'HYPE'}}
        ]);
        assert.deepEqual(resultPriceMarkets({{
          exchange_dir: 'suite_runs',
          exchanges: ['bybit'],
          coins: ['HYPE']
        }}), [{{exchange: 'bybit', coin: 'HYPE'}}]);
        """
    )

    run_javascript(["-e", script], cwd=ROOT, check=True, capture_output=True, text=True)


def test_balance_chart_renders_market_price_on_second_axis() -> None:
    """The shared balance chart must add a close-price trace without replacing balance or equity."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "renderBEChart")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let plot = null;
        const document = {{getElementById() {{ return {{}}; }}}};
        const Plotly = {{newPlot(id, traces, layout) {{ plot = {{id, traces, layout}}; }}}};
        function fmtDate() {{ return 'date'; }}
        function _chartLayout(title, axis) {{ return {{title, yaxis: {{title: axis}}, margin: {{r: 20}}}}; }}
        function _plotlyConf() {{ return {{}}; }}
        {function}
        renderBEChart(
          {{id: 'be-chart-1', type: 'be', result: {{config_name: 'demo', exchange_dir: 'combined'}}}},
          {{time: ['2026-07-22T00:00:00Z'], balance: [1000], equity: [1010], balance_btc: [], equity_btc: []}},
          {{exchange: 'bybit', coin: 'ADA', time: ['2026-07-22T00:00:00Z'], close: [0.62]}}
        );
        assert.equal(plot.traces.length, 3);
        assert.equal(plot.traces[2].name, 'bybit / ADA close');
        assert.equal(plot.traces[2].yaxis, 'y2');
        assert.equal(plot.traces[2].line.color, 'rgba(217, 70, 239, 0.7)');
        assert.equal(plot.traces[2].line.width, 1.25);
        assert.equal(plot.traces[2].line.dash, 'dot');
        assert.equal(plot.layout.yaxis2.overlaying, 'y');
        assert.equal(plot.layout.yaxis2.side, 'right');
        """
    )

    run_javascript(["-e", script], cwd=ROOT, check=True, capture_output=True, text=True)


def test_price_coverage_is_measured_against_visible_chart_range() -> None:
    """Pre-inception config dates must not mark complete visible chart coverage as partial."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    coverage_function = _extract_function(source, "pricePayloadCoversChart")
    render_function = _extract_function(source, "renderBEWithSelectedPrice")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        var _priceRequestSeq = {{}};
        let status = null;
        const payload = {{
          available: true,
          coverage_complete: false,
          coverage_start: '2024-12-05T00:00:00Z',
          coverage_end: '2026-07-30T23:59:00Z',
          time: ['2024-12-05T00:00:00Z', '2026-07-30T23:59:00Z'],
          close: [10, 50]
        }};
        function selectedPriceMarket() {{ return {{exchange: 'bybit', coin: 'HYPE'}}; }}
        function setPriceOverlayStatus(_cd, text, warning) {{ status = {{text, warning}}; }}
        function loadPricePayload() {{ return Promise.resolve(payload); }}
        function resultPriceMarkets() {{ return [{{exchange: 'bybit', coin: 'HYPE'}}]; }}
        function renderBEChart() {{}}
        {coverage_function}
        {render_function}
        renderBEWithSelectedPrice(
          {{id: 'be-chart-1', type: 'be', path: '/result', result: {{}}, idx: 1}},
          {{time: ['2025-01-06T19:00:00Z', '2026-07-29T23:00:00Z']}},
          false
        );
        setImmediate(function() {{
          assert.equal(status.text, '2 price points, full chart coverage');
          assert.equal(status.warning, false);
        }});
        """
    )

    run_javascript(["-e", script], cwd=ROOT, check=True, capture_output=True, text=True)


def test_combined_result_prefers_exchange_with_full_price_coverage() -> None:
    """Initial combined charts should avoid a later-listed market when another exchange covers the chart."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    coverage_function = _extract_function(source, "pricePayloadCoversChart")
    render_function = _extract_function(source, "renderBEWithSelectedPrice")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        var _priceRequestSeq = {{}};
        let rendered = null;
        let status = null;
        const select = {{value: 'binance|HYPE'}};
        const document = {{getElementById() {{ return select; }}}};
        function selectedPriceMarket() {{ return {{exchange: 'binance', coin: 'HYPE'}}; }}
        function resultPriceMarkets() {{ return [
          {{exchange: 'binance', coin: 'HYPE'}},
          {{exchange: 'bybit', coin: 'HYPE'}}
        ]; }}
        function priceMarketOptionValue(market) {{ return market.exchange + '|' + market.coin; }}
        function loadPricePayload(_cd, market) {{ return Promise.resolve({{
          available: true,
          exchange: market.exchange,
          coin: market.coin,
          coverage_start: market.exchange === 'bybit' ? '2024-12-05T00:00:00Z' : '2025-05-30T00:00:00Z',
          coverage_end: '2026-07-31T23:59:00Z',
          time: ['2025-01-01T00:00:00Z'],
          close: [50]
        }}); }}
        function setPriceOverlayStatus(_cd, text, warning) {{ status = {{text, warning}}; }}
        function renderBEChart(_cd, _be, payload) {{ rendered = payload; }}
        {coverage_function}
        {render_function}
        renderBEWithSelectedPrice(
          {{id: 'be-chart-1', type: 'be', path: '/result', result: {{}}, idx: 1}},
          {{time: ['2025-02-01T00:00:00Z', '2026-07-31T00:00:00Z']}},
          true
        );
        setImmediate(function() {{
          assert.equal(select.value, 'bybit|HYPE');
          assert.equal(rendered.exchange, 'bybit');
          assert.match(status.text, /full chart coverage/);
          assert.equal(status.warning, false);
        }});
        """
    )

    run_javascript(["-e", script], cwd=ROOT, check=True, capture_output=True, text=True)


def test_pb8_symbol_pnl_uses_real_timestamps_and_net_fees() -> None:
    """PB8 fill timestamps must not be shifted to end_date and per-symbol PnL must be net of fees."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    time_function = _extract_function(source, "resolveFilsTimes")
    render_function = _extract_function(source, "renderPnlChart")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let plot = null;
        let axisTitle = null;
        const document = {{getElementById: () => ({{}})}};
        const Plotly = {{newPlot(_id, traces) {{ plot = traces; }}}};
        function fmtDate() {{ return 'date'; }}
        function _chartLayout(_title, axis) {{ axisTitle = axis; return {{}}; }}
        function _plotlyConf() {{ return {{}}; }}
        {time_function}
        {render_function}
        renderPnlChart(
          {{id: 'pnl-1', result: {{end_date: '2030-01-01', config_name: 'demo'}}}},
          {{headers: ['', 'timestamp', 'minute', 'coin', 'pnl', 'fee_paid'], rows: [
            {{timestamp: '2026-07-20 12:00:00', minute: '10', coin: 'HYPE', pnl: '10', fee_paid: '-1'}},
            {{timestamp: '2026-07-21 13:00:00', minute: '20', coin: 'HYPE', pnl: '5', fee_paid: '-1'}}
          ]}}
        );
        assert.deepEqual(plot[0].x, ['2026-07-20T12:00:00.000Z', '2026-07-21T13:00:00.000Z']);
        assert.deepEqual(plot[0].y, [9, 13]);
        assert.equal(axisTitle, 'Net PnL');
        """
    )

    run_javascript(["-e", script], cwd=ROOT, check=True, capture_output=True, text=True)


def test_notification_bell_opens_transient_gui_messages() -> None:
    """The global bell must show persisted GUI toasts rather than a backend-specific log."""
    page = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    nav = (ROOT / "frontend" / "pbgui_nav.js").read_text(encoding="utf-8")

    assert "notificationFile:" not in page
    assert "defaultFile: 'PBGui.log'" in nav
    assert "defaultFile: 'PBV7UI.log'" not in nav


def test_shared_template_contains_the_full_visual_editor() -> None:
    """V8 receives every structured editor section because it renders the V7 template."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    for editor_contract in (
        "function showConfigEditor(",
        "Coins &amp; Filters",
        "Bot Configuration",
        "coin-overrides-container",
        "suite-container",
        "cfg-bot-long",
        "cfg-bot-short",
        "cfg-raw-json",
        "function collectConfig(",
    ):
        assert editor_contract in source
    assert "backtestEditorAdapter.getSideValue" in source
    assert "backtestEditorAdapter.setSideValue" in source
    assert "searchParams.get('config')" in source
    assert "editConfig(requestedConfig)" in source
    assert "backtestEditorAdapter.isV8 ? JSON.stringify(prepared.config, null, 2) : jsonEl.value" in source
    assert "create_only=true" in source
    assert "putEditorConfig(name, cfg, oldName, overrideSnapshot)" in source
    assert "override_configs: (overrideSnapshot && overrideSnapshot.files) || {}" in source
    assert "inherit_existing_overrides=false" in source
    assert "configEditRevision !== saveRevision" in source
    assert "var _resultsLoadGeneration = 0;" in source
    assert "loadGeneration !== _resultsLoadGeneration" in source
    assert "loadResults(selectedFilter, { emptyRetry: true })" in source
    assert "Checking for results" in source
    assert "endDateInput.dataset.semanticValue || endDateInput.value" in source


def test_v8_advanced_backtest_fields_use_the_intended_editor_sections() -> None:
    """Common PB8 fields are structured while dataset paths stay in the expert fallback."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    for contract in (
        "Market Settings Overrides",
        "Result Metrics",
        "marketSettingsCollect()",
        "resultMetricsCollect()",
        "PB8_ADVANCED_BT_PARAMS",
        "apiFetch('/result-metrics')",
    ):
        assert contract in source
    assert "'base_dir'," in source
    assert "extraBtKeys.length > 0 || managedBaseDir" in source
    assert source.count('id="managed-bt-base_dir"') == 1
    assert "'hlcvs_data_dir': {" in source
    assert "'hlcvs_data_override_mode': {" in source
    assert "options: ['intersection', 'dataset']" in source
    assert "Prepared Dataset Replay" not in source
    assert "cfg-hlcvs-data-dir" not in source
    additional_builder = source.split("function buildExtraBtExpanderHtml", 1)[1].split("function setCfgBotParamStatus", 1)[0]
    assert "buildResultMetricsHtml()" in additional_builder
    assert "title=\"' + escAttr(item.metric)" in source
    assert "var exchanges = backtestExchangeOptions();" in source
    assert "<th>Maker</th>" not in source


def test_v8_advanced_field_transformations_round_trip() -> None:
    """Market overrides and visible-metric modes must retain their PB8 JSON semantics."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        global.window = {};
        eval(fs.readFileSync('frontend/js/backtest_advanced_fields.js', 'utf8'));
        const advanced = window.PBGuiBacktestAdvancedFields;

        const original = {
          future_root_field: { preserve: true },
          overrides: {
            BTC: { qty_step: 0.001, maker: -0.0001, future_field: 'preserve' }
          },
          overrides_by_exchange: {
            bybit: { ETH: { min_cost: 5, c_mult: 1 } }
          }
        };
        const rows = advanced.flattenMarketSettings(original);
        assert.equal(rows.length, 2);
        const extras = advanced.marketSettingsExtras(original);
        assert.deepEqual(advanced.serializeMarketSettings(rows, extras), original);
        assert.deepEqual(advanced.visibleMetricsState(null), { mode: 'default', selected: [] });
        assert.deepEqual(advanced.visibleMetricsState([]), { mode: 'all', selected: [] });
        assert.deepEqual(
          advanced.visibleMetricsState(['adg', 'sharpe_ratio']),
          { mode: 'custom', selected: ['adg', 'sharpe_ratio'] }
        );
        assert.equal(advanced.metricCategory('hard_stop_triggers_per_year'), 'Hard Stop');
        assert.throws(() => advanced.flattenMarketSettings('invalid'), /must be an object/);
        assert.throws(() => advanced.visibleMetricsState(['adg', 7]), /non-empty strings/);

        const specialRows = advanced.flattenMarketSettings(JSON.parse(
          '{"overrides":{},"overrides_by_exchange":{"__proto__":{"BTC":{"c_mult":2}}}}'
        ));
        const specialResult = advanced.serializeMarketSettings(specialRows, {});
        assert.equal(Object.prototype.c_mult, undefined);
        assert.equal(Object.prototype.BTC, undefined);
        assert.equal(Object.prototype.hasOwnProperty.call(specialResult.overrides_by_exchange, '__proto__'), true);
        assert.equal(Object.prototype.hasOwnProperty.call(specialResult.overrides_by_exchange.__proto__, 'BTC'), true);
        assert.equal(specialResult.overrides_by_exchange.__proto__.BTC.c_mult, 2);
        assert.equal(JSON.parse(JSON.stringify(specialResult)).overrides_by_exchange.__proto__.BTC.c_mult, 2);
        const exact = advanced.serializeMarketSettings([
          { scope: 'global', coin: '1000ABC/USDT:USDT', values: { c_mult: 1000 } }
        ], {}, true);
        assert.deepEqual(exact.overrides, { '1000ABC/USDT:USDT': { c_mult: 1000 } });
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_suite_coin_lists_preserve_pb8_identifiers_only() -> None:
    """Suite scenarios must keep exact PB8 identifiers while retaining PB7 uppercase behavior."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteAvailableCoins = () => [];

        _suiteState.preserveMarketIdentifiers = false;
        _suiteEnsureCoinMsState('pb7', ['btc', '1000abcusdt']);
        assert.deepEqual(_suiteMsState.pb7.selected, ['BTC', '1000ABCUSDT']);

        _suiteState.preserveMarketIdentifiers = true;
        _suiteEnsureCoinMsState('pb8', ['bitget::1000ABCUSDT', 'xyz:TSLA', '1000ABC/USDT:USDT']);
        assert.deepEqual(_suiteMsState.pb8.selected, [
          'bitget::1000ABCUSDT', 'xyz:TSLA', '1000ABC/USDT:USDT'
        ]);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_suite_exchange_options_are_injected_for_pb8_and_reset_for_pb7() -> None:
    """Shared Suite selectors must use runtime PB8 choices without changing PB7."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteLoadBotParams = () => Promise.resolve([]);

        suiteInit('suite', {version: 'v8', exchanges: ['binance', 'weex', 'weex']});
        assert.deepEqual(_suiteState.exchanges, ['binance', 'weex']);

        suiteInit('suite', {version: 'v7'});
        assert.deepEqual(_suiteState.exchanges, ['binance','bybit','bitget','okx','hyperliquid','kucoin']);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_suite_load_prefers_the_pb8_reducer_without_mutating_it() -> None:
    """Suite loading must retain PB8 metric reducers and prefer them over the legacy alias."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteRender = () => {};
        const reducer = {
          default: 'mean', adg_strategy_eq_w: 'min', drawdown_worst_strategy_eq: 'max'
        };

        suiteLoad({backtest: {
          suite_enabled: true,
          reducer,
          aggregate: {default: 'median'}
        }});
        assert.deepEqual(_suiteState.aggregate, reducer);
        assert.notEqual(_suiteState.aggregate, reducer);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_pb8_config_editor_waits_for_runtime_exchange_settings() -> None:
    """A fast editor open must not render PB7 fallback exchanges for PB8."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    show_editor = source.split("function showConfigEditor", 1)[1].split("function ", 1)[0]

    assert "backtestEditorAdapter.isV8" in show_editor
    assert "settings.exchange_options" in show_editor
    assert "settingsLoadPromise.then" in show_editor


def test_v8_advanced_fields_reject_invalid_raw_values_and_escape_attributes() -> None:
    """Raw-sync failures must remain visible, lossless, and safe to render."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "_marketSettingsLoadError" in source
    assert "_resultMetricsLoadError" in source
    assert "&& !_marketSettingsLoadError" in source
    assert "&& !_resultMetricsLoadError" in source
    assert "id=\"extra-bt-' + escAttr(k)" in source
    assert "value=\"' + escAttr(v === null ? '' : String(v))" in source
    assert 'data-extra-bt-type="null"' in source
    assert "_cfgSymbolsLoadSeq += 1" in source
    reset_body = source.split("function resetBacktestEditorUiState()", 1)[1].split("function cfgRebuildMs", 1)[0]
    assert "_cfgSymbolsLoadSeq = 0" not in reset_body
    ensure_raw_body = source.split("function ensureRawJsonValidForSave()", 1)[1].split("function cfgShouldIgnoreStructuredSyncTarget", 1)[0]
    assert "raw !== _rawEditorLastApplied" in ensure_raw_body
    assert "cfgSyncEditorFromParsed" in ensure_raw_body
    assert "resultMetricsRender();" in source.split("function cfgSyncExtraBtFields", 1)[1].split("function cfgSyncEditorFromParsed", 1)[0]


def test_editor_adapter_preserves_v7_paths_and_writes_v8_risk_paths() -> None:
    """The shared editor's only generation difference is handled by its path adapter."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        global.window = { location: { origin: 'https://example.test' } };
        eval(fs.readFileSync('frontend/js/backtest_editor_adapter.js', 'utf8'));

        const v7 = window.PBGuiBacktestEditorAdapter.create('v7');
        const v7Side = { total_wallet_exposure_limit: 1.2, n_positions: 4 };
        assert.equal(v7.getSideValue(v7Side, 'n_positions', 0), 4);
        v7.setSideValue(v7Side, 'n_positions', 5);
        assert.equal(v7Side.n_positions, 5);
        assert.equal(v7Side.risk, undefined);

        const v8 = window.PBGuiBacktestEditorAdapter.create('v8');
        const v8Side = { risk: { total_wallet_exposure_limit: 2.5, n_positions: 8 }, strategy: {} };
        assert.equal(v8.getSideValue(v8Side, 'n_positions', 0), 8);
        v8.setSideValue(v8Side, 'total_wallet_exposure_limit', 3.0);
        assert.equal(v8Side.risk.total_wallet_exposure_limit, 3.0);
        assert.equal(v8Side.total_wallet_exposure_limit, undefined);
        assert.equal(v8.metadataApiBase('https://example.test/api/backtest-v8'), 'https://example.test/api/v8');
        assert.equal(v8.docsApiBase('https://example.test/api/backtest-v8'), 'https://example.test/api');
        assert.equal(v8.getHslValue({ hsl: { enabled: true } }, 'enabled', false), true);
        assert.equal(v7.getHslValue({ hsl_enabled: true }, 'enabled', false), true);
        assert.deepEqual(v8.initialPanels, ['configs', 'queue', 'results', 'archive', 'legacy']);
        assert.equal(v8.archiveApiBase('https://example.test/api/backtest-v8'), 'https://example.test/api/backtest-v7');
        assert.equal(v8.websocketPath, '/api/backtest-v8/ws/bt8');
        assert.equal(v7.websocketPath, '/api/backtest-v7/ws/bt7');
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_shared_coin_override_editor_preserves_nested_v8_paths() -> None:
    """Dotted V8 override selectors must round-trip as nested canonical objects."""
    script = textwrap.dedent(
        r"""
        const assert = browserAssert;
        const fs = testSources;
        global.window = { PBGuiEditorShared: { clearFixedValidationStatus() {}, setFixedValidationError() {} } };
        eval(fs.readFileSync('frontend/js/coin_overrides_editor.js', 'utf8'));
        _covState.allowedParams = {
          bot: {
            long: { 'risk.n_positions': true, 'strategy.trailing_grid_v7.ema_span_0': true },
            short: {}
          }
        };
        const filtered = _covFilterOverrideConfig({
          bot: { long: {
            risk: { n_positions: 7, unsupported: 9 },
            strategy: { trailing_grid_v7: { ema_span_0: 240, removed: 1 } }
          } }
        });
        assert.deepEqual(filtered, { bot: { long: {
          risk: { n_positions: 7 },
          strategy: { trailing_grid_v7: { ema_span_0: 240 } }
        } } });
        const target = {};
        _covSetDotted(target, 'risk.total_wallet_exposure_limit', 2.5);
        assert.deepEqual(target, { risk: { total_wallet_exposure_limit: 2.5 } });
        _covDeleteDotted(target, 'risk.total_wallet_exposure_limit');
        _covCleanEmpty(target);
        assert.deepEqual(target, {});
        _covState.allowedParams = { bot: { long: { forager_score_weights: true }, short: {} } };
        const v7Filtered = _covFilterOverrideConfig({
          bot: { long: { forager_score_weights: { ema_readiness: 1, volume: 0 } } }
        });
        assert.deepEqual(v7Filtered, {
          bot: { long: { forager_score_weights: { ema_readiness: 1, volume: 0 } } }
        });
        assert.equal(_covParseParamValue('true', { type: 'boolean', default: false }, 'hsl.enabled'), true);
        assert.equal(_covParseParamValue('always', { type: 'string', default: 'threshold' }, 'hsl.restart_after_red_policy'), 'always');
        assert.equal(_covParseParamValue('2.75', { type: 'number', default: 1 }, 'risk.total_wallet_exposure_limit'), 2.75);
        assert.throws(() => _covParseParamValue('nope', { type: 'number' }, 'risk.n_positions'), /must be a number/);
        assert.throws(() => _covParseParamValue('maybe', { type: 'boolean' }, 'hsl.enabled'), /must be true or false/);
        _covState.deferConfigFileWrites = true;
        _covState.configName = 'demo';
        _covState.overrides = { HYPE: {} };
        _covState.editCoin = 'HYPE';
        _covValidateCfgJsonField = (side) => ({
          parsed: side === 'long' ? { risk: { n_positions: 3 } } : {},
          error: null,
        });
        global.document = {
            getElementById: (id) => ({
              value: id === 'cov-cfg-long' ? '{"risk":{"n_positions":3}}' : '{}',
              classList: { remove() {}, add() {}, toggle() {} },
              removeAttribute() {},
              setAttribute() {},
            })
        };
        assert.equal(_covSaveConfigFile('HYPE'), true);
        assert.equal(_covState.overrides.HYPE.override_config_path, 'HYPE.json');
        assert.deepEqual(_covState.pendingConfigFileWrites.HYPE.config, { bot: { long: { risk: { n_positions: 3 } } } });
        const firstSnapshot = coinOvSnapshotPendingFiles();
        assert.deepEqual(firstSnapshot.files['HYPE.json'], { bot: { long: { risk: { n_positions: 3 } } } });
        _covState.pendingConfigFileWrites.HYPE.config.bot.long.risk.n_positions = 4;
        coinOvAcknowledgePendingFiles(firstSnapshot);
        assert.equal(_covState.pendingConfigFileWrites.HYPE.config.bot.long.risk.n_positions, 4);
        const secondSnapshot = coinOvSnapshotPendingFiles();
        global.esc = (value) => String(value);
        _covRender = () => {};
        coinOvLoad({ coin_overrides: {
          HYPE: { override_config_path: 'HYPE.json' },
          '1000BONKUSDT': { override_config_path: '1000BONKUSDT.json' }
        } }, { preservePending: true });
        assert.equal(_covState.pendingConfigFileWrites.HYPE.config.bot.long.risk.n_positions, 4);
        coinOvAcknowledgePendingFiles(secondSnapshot);
        assert.equal(_covState.pendingConfigFileWrites.HYPE, undefined);
        assert.equal(_covState.overrides.BONK.override_config_path, '1000BONKUSDT.json');
        _covState.overrideConfigs.BONK = { old: true };
        coinOvLoad({ coin_overrides: { BONK: { override_config_path: 'BONK.json' } } }, { preservePending: true });
        assert.equal(_covState.overrideConfigs.BONK, undefined);
        let savedActiveEdit = false;
        _covState.editCoin = 'BONK';
        _covSaveEdit = () => { savedActiveEdit = true; return true; };
        coinOvEdit('BONK');
        assert.equal(savedActiveEdit, true);

        _covState.preserveMarketIdentifiers = true;
        _covState.pendingConfigFileWrites = {};
        _covState.overrideConfigs = {};
        coinOvLoad({ coin_overrides: {
          'bitget::ABCUSDT': { override_config_path: 'plain.json' },
          'bitget::1000ABCUSDT': { override_config_path: 'scaled.json' },
          'xyz:TSLA': {}
        } });
        assert.deepEqual(Object.keys(_covState.overrides).sort(), [
          'bitget::1000ABCUSDT', 'bitget::ABCUSDT', 'xyz:TSLA'
        ]);
        assert.equal(_covNormalizeCoin('1000ABC/USDT:USDT'), '1000ABC/USDT:USDT');
        _covState.overrides = { '1000ABC/USDT:USDT': {} };
        _covState.editCoin = '1000ABC/USDT:USDT';
        assert.equal(_covSaveConfigFile('1000ABC/USDT:USDT'), true);
        const exactFilename = _covState.overrides['1000ABC/USDT:USDT'].override_config_path;
        assert.match(exactFilename, /^1000ABC_USDT_USDT-[0-9a-f]{8}\.json$/);
        assert.doesNotMatch(exactFilename, /[/:]/);
        const moduleSource = fs.readFileSync('frontend/js/coin_overrides_editor.js', 'utf8');
        assert.doesNotMatch(moduleSource, /onclick="coinOvEdit\(\\'" \+ esc\(c\)/);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_shared_backtest_shell_owns_v7_table_and_status_patterns() -> None:
    """V8 rows and statuses must use the same classes as the V7 page."""
    shell_source = (ROOT / "frontend" / "js" / "backtest_shell.js").read_text(encoding="utf-8")
    style_source = (ROOT / "frontend" / "css" / "backtest_shell.css").read_text(encoding="utf-8")

    assert "table', 'tbl'" in shell_source
    assert "badge-" in shell_source
    assert ".tbl tr.selected td" in style_source
    assert ".badge-running" in style_source
    assert ".badge-backtesting" in style_source
    assert ".badge-complete" in style_source
    assert "definition.selection.setSelected" in shell_source


def test_v8_apply_filters_keeps_resolved_coins_when_some_symbols_are_unavailable() -> None:
    """PB8 filter projection gaps must not discard the valid approved and ignored selections."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "cfgApplyFilters")
    function = (ROOT / "frontend/js/editor_coin_filters.js").read_text(encoding="utf-8") + "\n" + function
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const API_BASE = '/api/backtest-v8';
        const backtestEditorAdapter = {{
          isV8: true,
          metadataApiBase: () => '/api/v8'
        }};
        const fields = {{
          'cfg-market-cap': {{value: '1500'}},
          'cfg-vol-mcap': {{value: '10'}},
          'cfg-only-cpt': {{checked: false}},
          'cfg-notices-ignore': {{checked: false}}
        }};
        const document = {{getElementById: id => fields[id]}};
        const selected = {{}};
        const messages = [];
        function cfgGetMs(id) {{ return id === 'ms-cfg-exchanges' ? ['bybit'] : []; }}
        function cfgSetMs(id, values) {{ selected[id] = values; }}
        function bearerHeaders() {{ return {{}}; }}
        function toast(message, level) {{ messages.push({{message, level}}); }}
        function fetch(url) {{
          assert.match(url, /market_cap=1500/);
          return Promise.resolve({{
            ok: true,
            json: () => Promise.resolve({{
              approved: ['BTC', 'ETH'],
              ignored: ['DOGE'],
              unresolved: ['OPENAI', 'UNITREE']
            }})
          }});
        }}
        {function}
        (async () => {{
          await cfgApplyFilters();
          assert.deepEqual(selected['ms-cfg-app-long'], ['BTC', 'ETH']);
          assert.deepEqual(selected['ms-cfg-app-short'], ['BTC', 'ETH']);
          assert.deepEqual(selected['ms-cfg-ign-long'], ['DOGE']);
          assert.equal(messages[0].level, 'info');
          assert.match(messages[0].message, /2 unavailable PB8 symbols skipped/);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_backtest_v8_results_render_strategy_without_changing_v7_rows() -> None:
    """The shared local Results renderer adds Strategy only when V8 rows are visible."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "escAttr") + "\n" + _extract_function(source, "_renderResultsTableInto")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const window = {{}};
        let _activeResultsCtx = null;
        const _selectedResultPaths = new Set();
        const backtestEditorAdapter = {{version: 'v8'}};
        const esc = (value) => String(value == null ? '' : value);
        const fmt = (value) => String(value == null ? '' : value);
        const fmtDate = (value) => String(value || '');
        const BACKTEST_RESULT_COLUMN_DEFINITIONS = [
          {{key: 'adg_w_usd', optional: true}},
          {{key: 'drawdown_worst_w_usd', optional: true}},
          {{key: 'sharpe_ratio_w_usd', optional: true}},
          {{key: 'final_equity', optional: true}},
          {{key: 'balance_equity_diff', optional: true}}
        ];
        function toggleResultAction() {{}}
        {function}
        const rth = (label, key) => '<th data-key="' + key + '">' + label + '</th>';
        const v8 = {{innerHTML: ''}};
        _renderResultsTableInto(v8, [{{
          backtest_version: 'v8', config_name: 'demo', result_name: 'run', strategy: 'ema_anchor',
          path: '/result', exchanges: ['bybit'], coins: [], modified: '2026-08-05',
          start_date: '2026-01-01T00:00:00', end_date: '2026-07-01T12:30:00',
          adg: 1, gain: 2, drawdown_worst: 3, sharpe_ratio: 4,
          starting_balance: 1000, final_balance: 1200, twe_long: 2, twe_short: 0,
          pos_long: 1, pos_short: 0
        }}], null, rth, {{showVersion: true, showStrategy: true}});
        assert.match(v8.innerHTML, /data-key="strategy">Strategy/);
        assert.match(v8.innerHTML, /class="mono">ema_anchor/);
        assert.match(v8.innerHTML, /data-key="start_date">Start Date/);
        assert.match(v8.innerHTML, /data-key="end_date">End Date/);
        assert.ok(v8.innerHTML.includes('2026-01-01</td>'));
        assert.ok(v8.innerHTML.includes('2026-07-01</td>'));
        assert.doesNotMatch(v8.innerHTML, /2026-01-01T00:00:00/);
        assert.doesNotMatch(v8.innerHTML, /2026-07-01T12:30:00/);

        const v7 = {{innerHTML: ''}};
        _renderResultsTableInto(v7, [{{
          backtest_version: 'v7', config_name: 'legacy', result_name: 'run', path: '/legacy',
          exchanges: ['bybit'], coins: [], modified: '2026-08-05'
        }}], null, rth, {{showVersion: true, showStrategy: true}});
        assert.doesNotMatch(v7.innerHTML, /data-key="strategy"/);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_backtest_result_date_columns_migrate_saved_selections_once() -> None:
    """Existing custom column layouts gain dates once and later user changes persist."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("resultColumnStorageKey", "readStoredResultColumns")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const BACKTEST_VIEW_STATE_KEY = 'pbgui:v8_backtest:view_state';
        const values = new Map();
        const window = {{localStorage: {{
          getItem: key => values.has(key) ? values.get(key) : null,
          setItem: (key, value) => values.set(key, value)
        }}}};
        {functions}
        const key = resultColumnStorageKey('results');
        values.set(key, JSON.stringify(['modified', 'gain']));
        assert.deepEqual(readStoredResultColumns('results'), ['modified', 'gain', 'start_date', 'end_date']);
        values.set(key, JSON.stringify(['modified', 'gain']));
        assert.deepEqual(readStoredResultColumns('results'), ['modified', 'gain']);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_optimize_validation_results_render_as_collapsible_candidate_groups() -> None:
    """PB8 Optimize validation members stay adjacent behind one collapsible header."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("escAttr", "resultGroupKey", "_renderResultsTableInto")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const window = {{}};
        let _activeResultsCtx = null;
        const _selectedResultPaths = new Set();
        const _expandedResultGroups = new Set();
        const backtestEditorAdapter = {{version: 'v8'}};
        const esc = value => String(value == null ? '' : value)
          .replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
        const fmt = value => String(value == null ? '' : value);
        const fmtDate = value => String(value || '');
        const BACKTEST_RESULT_COLUMN_DEFINITIONS = [];
        {functions}
        const rth = label => '<th>' + label + '</th>';
        const group = {{kind: 'optimize_validate', id: 'batch:0', label: '<candidate>'}};
        const data = [
          {{backtest_version: 'v8', config_name: 'candidate_full', result_name: 'full', path: '/group-full',
            start_date: '2019-01-01', result_group: {{...group, item: 'full_timerange'}}}},
          {{backtest_version: 'v8', config_name: 'candidate_late', result_name: 'late', path: '/group-late',
            start_date: '2025-01-01T00:00:00', result_group: {{...group, item: 'holdout_02'}}}},
          {{backtest_version: 'v8', config_name: 'solo', result_name: 'run', path: '/solo'}},
          {{backtest_version: 'v8', config_name: 'candidate_early', result_name: 'early', path: '/group-early',
            start_date: '2020-01-01T00:00:00', result_group: {{...group, item: 'train_01'}}}},
          {{backtest_version: 'v8', config_name: 'candidate_middle', result_name: 'middle', path: '/group-middle',
            start_date: '2024-01-01', result_group: {{...group, item: 'holdout_01'}}}}
        ];
        const host = {{innerHTML: ''}};
        _renderResultsTableInto(host, data, null, rth, {{showVersion: true, groupValidation: true}});
        assert.equal((host.innerHTML.match(/result-group-row/g) || []).length, 1);
        assert.equal((host.innerHTML.match(/class="result-group-member" hidden/g) || []).length, 4);
        assert.match(host.innerHTML, /class="result-group-compare"/);
        assert.ok(host.innerHTML.indexOf('result-group-compare') < host.innerHTML.indexOf('result-group-toggle'));
        assert.match(host.innerHTML, /&lt;candidate&gt;/);
        assert.ok(host.innerHTML.indexOf('/group-early') < host.innerHTML.indexOf('/group-middle'));
        assert.ok(host.innerHTML.indexOf('/group-middle') < host.innerHTML.indexOf('/group-late'));
        assert.ok(host.innerHTML.indexOf('/group-late') < host.innerHTML.indexOf('/group-full'));
        assert.ok(host.innerHTML.indexOf('/group-full') < host.innerHTML.indexOf('/solo'));

        _expandedResultGroups.add(resultGroupKey(data[0]));
        _renderResultsTableInto(host, data, null, rth, {{showVersion: true, groupValidation: true}});
        assert.doesNotMatch(host.innerHTML, /class="result-group-member" hidden/);
        data.filter(item => item.result_group).forEach(item => _selectedResultPaths.add(item.path));
        _expandedResultGroups.clear();
        _renderResultsTableInto(host, data, null, rth, {{showVersion: true, groupValidation: true}});
        assert.match(host.innerHTML, /class="result-group-row selected"/);
        assert.equal((host.innerHTML.match(/class="selected result-group-member" hidden/g) || []).length, 4);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert "groupValidation: true" in source
    assert "tbody tr:not([hidden])" in source


def test_collapsed_validation_groups_support_bulk_selection() -> None:
    """Selecting several collapsed headers includes hidden members in bulk actions."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("setResultRowSelection", "getSelectedResults")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const _selectedResultPaths = new Set();
        function row(path, group, groupRow = false) {{
          const classes = new Set(groupRow ? ['result-group-row'] : ['result-group-member']);
          return {{
            dataset: groupRow ? {{resultGroupKey: group}} : {{path, resultGroupKey: group}},
            hidden: !groupRow,
            classList: {{
              contains: name => classes.has(name),
              toggle: (name, enabled) => enabled ? classes.add(name) : classes.delete(name)
            }}
          }};
        }}
        const first = row(null, 'v8:first', true);
        const second = row(null, 'v8:second', true);
        const members = [
          row('/first/train', 'v8:first'), row('/first/full', 'v8:first'),
          row('/second/train', 'v8:second'), row('/second/full', 'v8:second')
        ];
        const document = {{querySelectorAll: selector => {{
          if (selector.includes('tr.result-group-row')) return [first, second];
          if (selector.includes('tr.result-group-member')) return members;
          if (selector.includes('tr[data-path].selected')) return members.filter(
            member => member.classList.contains('selected')
          );
          throw new Error(selector);
        }}}};
        {functions}
        setResultRowSelection(first, true);
        setResultRowSelection(second, true);
        assert.deepEqual(getSelectedResults(), [
          '/first/train', '/first/full', '/second/train', '/second/full'
        ]);
        assert.equal(first.classList.contains('selected'), true);
        assert.equal(second.classList.contains('selected'), true);
        setResultRowSelection(members[0], false);
        assert.equal(first.classList.contains('selected'), false);
        assert.equal(second.classList.contains('selected'), true);
        setResultRowSelection(first, true);
        setResultRowSelection(second, false);
        assert.deepEqual(getSelectedResults(), ['/first/train', '/first/full']);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert "e.target.closest('.actions-cell, .result-group-compare, .result-group-toggle')" in source

def test_collapsed_validation_group_uses_full_metrics_and_visible_columns() -> None:
    """Summaries use only the full result and stay aligned when columns are hidden."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("escAttr", "resultGroupKey", "_renderResultsTableInto")
    )
    script = textwrap.dedent(
        rf"""
        const assert = browserAssert;
        const window = {{}};
        let _activeResultsCtx = null;
        const _selectedResultPaths = new Set();
        const _expandedResultGroups = new Set();
        const backtestEditorAdapter = {{version: 'v8'}};
        const esc = value => String(value == null ? '' : value)
          .replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
        const fmt = (value, decimals) => value == null ? '—' : Number(value).toFixed(decimals);
        const fmtDate = value => value;
        const BACKTEST_RESULT_COLUMN_DEFINITIONS = [];
        let visible = ['backtest_version', 'strategy', 'coins_text', 'exchange_dir', 'modified',
          'start_date', 'end_date', 'adg', 'gain', 'drawdown_worst', 'sharpe_ratio',
          'starting_balance', 'final_balance', 'twe', 'pos'];
        const prepareResultColumns = () => visible;
        {functions}
        const rth = label => '<th>' + label + '</th>';
        const label = 'abcdef0123456789'.repeat(4);
        const group = {{kind: 'optimize_validate', id: 'candidate-1', label}};
        const full = {{backtest_version:'v8', config_name:'candidate', path:'/full', strategy:'ema_anchor',
          coins:['BTC','ETH'], exchanges:['binance','bybit'], modified:'2026-09-27T15:52:00',
          start_date:'2019-01-01', end_date:'2026-09-19', adg:0.0048, gain:656.32,
          drawdown_worst:0.49, sharpe_ratio:0.11, starting_balance:10000, final_balance:6653159,
          final_balance_estimated:true, twe_long:5, twe_short:0, pos_long:3, pos_short:0,
          result_group:{{...group, item:'full_timerange'}}}};
        const train = {{backtest_version:'v8', config_name:'candidate', path:'/train', strategy:'ema_anchor',
          coins:['BTC','ETH'], exchanges:['binance'], modified:'2026-09-27T15:45:00',
          start_date:'2020-01-01', end_date:'2020-10-01', adg:0.99,
          drawdown_worst:0.88, sharpe_ratio:0.77,
          result_group:{{...group, item:'train_01'}}}};
        const host = {{innerHTML:''}};
        const render = rows => _renderResultsTableInto(host, rows, null, rth,
          {{showVersion:true, showStrategy:true, groupValidation:true, columnContext:'results'}});
        const summary = () => host.innerHTML.match(/<tr class="result-group-row"[^>]*>([\s\S]*?)<\/tr>/)[1];
        render([full,train]);
        assert.match(summary(), /abcdef012345…/);
        assert.match(summary(), /title="Optimize validation: [a-f0-9]{{64}}"/);
        assert.match(summary(), /BTC, ETH/);
        assert.match(summary(), /binance, bybit/);
        assert.match(summary(), /2019-01-01/);
        assert.match(summary(), /2026-09-19/);
        assert.doesNotMatch(summary(), /Full metrics/);
        assert.match(summary(), /class=\"result-group-header\"/);
        assert.match(summary(), /onclick=\"compareResultGroup\(this\)\"/);
        assert.match(summary(), /0\.0048/);
        assert.match(summary(), /0\.4900/);
        assert.match(summary(), /0\.1100/);
        assert.match(summary(), /656\.32/);
        assert.match(summary(), /10000/);
        assert.match(summary(), /~ 6653159/);
        assert.match(summary(), /5\.00 \/ 0\.00/);
        assert.match(summary(), /3 \/ -/);
        assert.doesNotMatch(summary(), /0\.9900|0\.8800|0\.7700/);
        assert.equal((summary().match(/<td/g) || []).length, (host.innerHTML.match(/<th(?:\s|>)/g) || []).length);

        visible = ['coins_text','adg'];
        render([full,train]);
        assert.equal((summary().match(/<td/g) || []).length, 4);
        assert.doesNotMatch(summary(), /ema_anchor|0\.4900|0\.1100/);

        visible = ['adg','drawdown_worst','sharpe_ratio'];
        render([train,{{...train, path:'/holdout', result_group:{{...group,item:'holdout_01'}}}}]);
        assert.match(summary(), /No full result/);
        assert.doesNotMatch(summary(), /0\.9900|0\.8800|0\.7700/);
        assert.equal((summary().match(/<td/g) || []).length, 5);
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_optimize_validation_group_compare_selects_and_opens_all_members() -> None:
    """The compact group action compares every member without expanding the group."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("resultGroupKey", "compareResultGroup")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const group = {{kind: 'optimize_validate', id: 'batch:0'}};
        const results = [
          {{backtest_version: 'v8', path: '/group-a', result_group: group}},
          {{backtest_version: 'v8', path: '/solo'}},
          {{backtest_version: 'v8', path: '/group-b', result_group: group}}
        ];
        const _activeResultsCtx = {{data: results}};
        const compareArea = {{}};
        const document = {{getElementById: id => id === 'compare-chart-area' ? compareArea : null}};
        let selected = null;
        let compared = null;
        const setSelectedResults = paths => {{ selected = paths; }};
        const _compareResultPaths = (paths, resultSet, target, chartId) => {{
          compared = {{paths, resultSet, target, chartId}};
        }};
        const toast = () => assert.fail('Compare should not show an error');
        {functions}
        compareResultGroup({{dataset: {{resultGroupKey: 'v8:batch:0'}}}});
        assert.deepEqual(selected, ['/group-a', '/group-b']);
        assert.deepEqual(compared.paths, selected);
        assert.equal(compared.resultSet, results);
        assert.equal(compared.target, compareArea);
        assert.equal(compared.chartId, 'compare-chart-div');
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_backtest_archive_enables_strategy_for_v8_rows() -> None:
    """Archive results must opt into the shared conditional Strategy column."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    function = _extract_function(source, "renderArchiveResults")

    assert "{ showVersion: true, showStrategy: true, columnContext: 'archive' }" in function
    assert "(r.strategy || '')" in function


def test_backtest_and_archive_result_columns_are_independently_configurable() -> None:
    """Local and archive result tables keep separate non-empty column selections."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")
    shell = (ROOT / "frontend" / "js" / "backtest_shell.js").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("orderedResultColumns", "availableResultColumns", "setResultColumns")
    )
    assert 'id="results-columns-picker"' in shell
    assert 'id="archive-results-columns-picker"' in source
    assert 'id="results-columns-picker" class="result-columns-picker" hidden' not in shell
    assert 'id="archive-results-columns-picker" class="result-columns-picker" hidden' not in source
    assert "columnContext: 'results'" in source
    assert "columnContext: 'archive'" in source
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const BACKTEST_RESULT_COLUMN_DEFINITIONS = [
          {{key: 'backtest_version', conditional: 'version', default: true}},
          {{key: 'strategy', conditional: 'strategy', default: true}},
          {{key: 'coins_text', conditional: 'coins', default: true}},
          {{key: 'gain', default: true}},
          {{key: 'drawdown_worst', default: true}},
          {{key: 'final_equity', optional: true, default: false}}
        ];
        const _resultColumnPreferences = {{
          results: {{available: ['backtest_version', 'strategy', 'coins_text', 'gain', 'drawdown_worst', 'final_equity'], defaults: ['backtest_version', 'strategy', 'coins_text', 'gain', 'drawdown_worst'], selected: [], loaded: true}},
          archive: {{available: ['backtest_version', 'gain', 'drawdown_worst'], defaults: ['backtest_version', 'gain', 'drawdown_worst'], selected: [], loaded: true}}
        }};
        let _resSort = 'gain', _resSortAsc = false;
        let _archResSort = 'drawdown_worst', _archResSortAsc = false;
        {functions}
        const available = availableResultColumns([
          {{backtest_version: 'v8', strategy: 'ema_anchor', coins_text: 'BTC', final_equity: 1200}}
        ], {{showVersion: true, showStrategy: true}});
        assert.deepEqual(available, ['backtest_version', 'strategy', 'coins_text', 'gain', 'drawdown_worst', 'final_equity']);
        setResultColumns('results', ['gain', 'final_equity'], false);
        setResultColumns('archive', ['drawdown_worst'], false);
        assert.deepEqual(_resultColumnPreferences.results.selected, ['gain', 'final_equity']);
        assert.deepEqual(_resultColumnPreferences.archive.selected, ['drawdown_worst']);
        setResultColumns('results', [], false);
        assert.deepEqual(_resultColumnPreferences.results.selected, ['backtest_version', 'strategy', 'coins_text', 'gain', 'drawdown_worst']);
        assert.equal(_archResSort, 'drawdown_worst');
        """
    )

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_backtest_result_metrics_label_weighted_and_unweighted_values_explicitly() -> None:
    """Mixed-generation result tables must not hide different metric definitions behind one label."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "{ key: 'adg', label: 'ADG USD', default: true }" in source
    assert "{ key: 'adg_w_usd', label: 'ADG W USD', optional: true, default: false }" in source
    assert "{ key: 'sharpe_ratio', label: 'Sharpe USD', default: true }" in source
    assert "{ key: 'sharpe_ratio_w_usd', label: 'Sharpe W USD', optional: true, default: false }" in source
    assert "fmt(r.adg_w_usd, 4)" in source
    assert "fmt(r.sharpe_ratio_w_usd, 4)" in source


def test_suite_scenarios_are_constrained_to_selected_exchanges_before_save() -> None:
    """The editor must not preserve suite runs for exchanges removed from the base config."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "var selectedExchangeMap = {};" in source
    assert "scenario.exchanges.forEach(function(exchange)" in source
    assert "if (!retained.length) return null;" in source
    assert "normalized.exchanges = retained;" in source


def test_backtest_conversion_does_not_review_optimize_policy_after_publish() -> None:
    """Backtest conversion must not request review for unrelated Optimize policy after saving."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "showV8MigrationReviewWarnings" not in source
    assert "V8 conversion review recommended" not in source


def test_backtest_v8_configs_render_sortable_strategy_without_changing_v7_rows() -> None:
    """The shared Configs renderer should add Strategy only for PB8."""
    source = (ROOT / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "configs: ['name', 'exchanges', 'strategy', 'coins'" in source
    assert "(backtestEditorAdapter.isV8 || backtestEditorAdapter.metadataDriven) ? thSort('Strategy', 'strategy') : ''" in source
    assert "(backtestEditorAdapter.isV8 || backtestEditorAdapter.metadataDriven) ? '<td>' + esc(c.strategy || '-') + '</td>' : ''" in source


def test_native_combined_summary_never_uses_joined_exchange_label_for_price():
    """Old indexed PB9 summaries must work immediately without rebuilding result data."""
    source=(ROOT/'frontend/v7_backtest.html').read_text()
    function=_extract_function(source,'resultPriceMarkets')
    script=function+'''
    browserAssert.deepEqual(resultPriceMarkets({exchange_dir:'bybit, hyperliquid',exchanges:['bybit','hyperliquid'],coins:['HYPE']}),
      [{exchange:'bybit',coin:'HYPE'},{exchange:'hyperliquid',coin:'HYPE'}]);
    browserAssert.deepEqual(resultPriceMarkets({exchange_dir:'bybit',exchanges:['bybit','hyperliquid'],coins:['HYPE']}),
      [{exchange:'bybit',coin:'HYPE'}]);
    browserAssert.deepEqual(resultPriceMarkets({exchange_dir:'bybit, hyperliquid',coins:['HYPE']}),
      [{exchange:'bybit',coin:'HYPE'},{exchange:'hyperliquid',coin:'HYPE'}]);
    '''
    run_javascript(['-e',script],cwd=ROOT,check=True,capture_output=True,text=True)
