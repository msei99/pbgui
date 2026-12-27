"""Executable frontend contracts for PB8 Run strategy switching."""

from javascript_checks import run_javascript

from pathlib import Path
import json
import re
import textwrap

import pytest


ROOT = Path(__file__).resolve().parents[2]


def test_run_editor_registers_existing_bot_log_function_as_page_action() -> None:
    """The bot editor should expose its existing live-log panel through the generic bridge."""
    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")

    assert "kind: 'run_config'" in page
    assert "entity_kind: 'run_config'" in page
    assert "id: 'show_log'" in page
    assert "return openLogPanel()" in page


def test_run_list_continues_bot_log_action_in_the_existing_editor() -> None:
    """An active bot action should navigate to its editor without acknowledging early."""
    page = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")

    assert "instance.status !== 'disabled' || (instance.running_on || []).length > 0" in page
    assert "entity_kind: 'run_config'" in page
    assert "window.PBGuiAI.continuePageAction" in page
    assert "'/edit_page?name=' + encodeURIComponent(name)" in page


def _page_function(page: str, name: str) -> str:
    """Extract one top-level function declaration from the inline page script."""

    marker = f"function {name}("
    start = page.index(marker)
    candidates = [
        position
        for token in ("\nfunction ", "\nasync function ")
        if (position := page.find(token, start + len(marker))) >= 0
    ]
    end = min(candidates) if candidates else len(page)
    return page[start:end].rstrip()


def _exact_page_function(page: str, name: str) -> str:
    """Extract exactly one function body, including an optional async prefix."""
    marker = f"function {name}("
    start = page.index(marker)
    if page[max(0, start - 6) : start] == "async ":
        start -= 6
    brace_start = page.index("{", start)
    depth = 0
    quote = None
    escaped = False
    for index in range(brace_start, len(page)):
        char = page[index]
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
                return page[start : index + 1]
    raise AssertionError(f"Could not extract function {name}")


def _run_node(script: str) -> None:
    """Run one isolated Node contract and surface assertion output."""

    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False, timeout=30)
    assert completed.returncode == 0, completed.stderr or completed.stdout


@pytest.mark.parametrize("version", ["v7", "v8"])
@pytest.mark.parametrize("prefix", ["", "/team/pbgui", "/team%20space/pbgui"])
@pytest.mark.parametrize("destination", ["backtest", "strategy"])
def test_editor_draft_transitions_preserve_mount_and_payload(version, prefix, destination):
    """Actual editor functions and adapter preserve mounted drafts and cookie auth offline."""
    page = (ROOT / "frontend/v7_edit.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend/js/run_editor_adapter.js").read_text(encoding="utf-8")
    functions = "\n".join(_exact_page_function(page, name) for name in (
        "goBacktest", "strategyExplorerApiBase", "goStrategyExplorer",
    ))
    script = f"""
    const assert = browserAssert;
    const window = {{location: {{origin: 'https://browser.example', href: 'unchanged'}},
      PBGuiEditorShared: {{clearFixedValidationStatus() {{}}}}}};
    {adapter}
    const API_BASE = {json.dumps(prefix + '/api/' + version)};
    const INSTANCE_NAME = 'fixture <>&%';
    const runEditorAdapter = window.PBGuiRunEditorAdapter.create({json.dumps(version)});
    const config = {{live: {{user: 'offline-user'}}, pbgui: {{note: '<>&%%SERIAL%%'}}}};
    const overrides = {{files: {{'BTC.json': {{bot: {{long: {{value: 1}}}}}}}}}};
    const draftId = 'fixture draft/<>&%';
    const requests = [], errors = [];
    let rejectDraft = false;
    function ensureRawJsonValidForSave() {{return true;}}
    function ensureStructuredJsonFieldsValidForSave() {{return true;}}
    function validateExecutionSyncFieldsForSave() {{return true;}}
    function collectConfig() {{return config;}}
    function coinOvSnapshotAllFiles() {{return Promise.resolve(overrides);}}
    function toast(message) {{errors.push(message);}}
    async function fetch(url, options) {{
      requests.push({{url, options}});
      return {{ok: !rejectDraft, status: rejectDraft ? 500 : 200,
        json: async () => ({{draft_id: draftId}})}};
    }}
    {functions}
    const go = {('goBacktest' if destination == 'backtest' else 'goStrategyExplorer')};
    (async () => {{
      go();
      await new Promise(resolve => setImmediate(resolve));
      assert.equal(errors.length, 0);
      assert.equal(requests.length, 1);
      const request = requests[0];
      const prefix = {json.dumps(prefix)};
      const isV8 = {json.dumps(version == 'v8')};
      const isBacktest = {json.dumps(destination == 'backtest')};
      const target = isBacktest ? '/api/backtest-' + {json.dumps(version)}
        : '/api/strategy-explorer' + (isV8 ? '-v8' : '');
      const expectedDraft = isBacktest
        ? (isV8 ? prefix + target + '/optimize-draft' : API_BASE + '/draft')
        : prefix + target + '/draft';
      assert.equal(request.url, expectedDraft);
      assert.equal(request.options.method, 'POST');
      assert.equal(request.options.credentials, 'same-origin');
      assert.equal(request.options.headers['Content-Type'], 'application/json');
      assert.deepEqual(JSON.parse(request.options.body), isV8
        ? {{config, override_configs: overrides}} : {{config}});
      const queryKey = isBacktest && isV8 ? 'opt_draft_id' : 'draft_id';
      const expectedPage = prefix + target + '/main_page?' + queryKey + '=' + encodeURIComponent(draftId)
        + (isBacktest ? '&draft_name=' + encodeURIComponent(INSTANCE_NAME) : '');
      assert.equal(window.location.href, expectedPage);
      // A failed isolated draft request must report the error and leave the editor open.
      window.location.href = 'editor-with-unsaved-draft';
      rejectDraft = true;
      go();
      await new Promise(resolve => setImmediate(resolve));
      assert.equal(errors.length, 1);
      assert.match(errors[0], /HTTP 500/);
      assert.equal(window.location.href, 'editor-with-unsaved-draft');
    }})().catch(error => {{console.error(error); finishTest(1);}});
    """
    _run_node(script)


def _adapter_fields(source: str, name: str) -> dict[str, str]:
    """Return one adapter field-to-control mapping from its object literal."""

    start = source.index(f"var {name} = {{")
    end = source.index("\n    };", start)
    return dict(re.findall(r"\b([a-zA-Z0-9_]+): '([^']+)'", source[start:end]))


def test_every_runtime_control_has_forward_and_reverse_mapping() -> None:
    """Every runtime-driven control must participate in both collect and populate paths."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "run_editor_adapter.js").read_text(encoding="utf-8")
    collect = _page_function(page, "collectConfig")
    populate = _page_function(page, "populateForm")
    sections = {
        "sharedLiveFields": ("live", 60),
        "sharedLoggingFields": ("logging", 9),
        "sharedMonitorFields": ("monitor", 15),
    }

    for mapping_name, (section, expected_count) in sections.items():
        fields = _adapter_fields(adapter, mapping_name)
        assert len(fields) == expected_count
        for key, field_id in fields.items():
            assert f'id="{field_id}"' in page, f"{section}.{key} has no control"
            assert f"'{field_id}'" in collect, f"{section}.{key} is not written by collectConfig"
            if key in {"initial_entry_exec_max_market_dist_pct", "limit_order_create_max_market_dist_pct"}:
                assert "readLiveValue(live, 'initial_entry_exec_max_market_dist_pct')" in populate
                continue
            reverse = re.compile(
                rf"set(?:Val|Chk)\('{re.escape(field_id)}', [^;\n]*\b{section}\.{re.escape(key)}\b"
            )
            assert reverse.search(populate), f"{section}.{key} is not restored into {field_id}"

    assert "Object.assign({}, baseLive, extraLive" in collect
    assert "Object.assign({}, baseLogging)" in collect
    assert "Object.assign({}, baseMonitor)" in collect
    assert "JSON.parse(el.value)" in collect
    assert "_extraLiveKeys = Object.keys(liveCfg)" in populate
    form_controls = set(re.findall(r'\bid="(f-[^"]+)"', page))
    value_controls = {field_id for field_id in form_controls if not field_id.endswith("-status")}
    # Native-only settings are mapped by the PB9 adapter; view selectors are navigation.
    assert "'f-v9-risk-lookback': ['live', 'startup', 'risk_bootstrap_max_lookback_minutes']" in adapter
    assert 'Object.keys(V9_PRIMARY_FIELDS).forEach' in adapter
    value_controls -= {'f-v9-risk-lookback', 'f-long-json-view', 'f-short-json-view'}
    for field_id in value_controls:
        assert f"'{field_id}'" in collect or f"'{field_id}'" in populate, f"{field_id} has no config mapping"


def test_pb8_runtime_json_fields_share_compact_desktop_rows() -> None:
    """PB8 diagnostic JSON editors use free desktop columns without adding rows."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    runtime = page.split('<div class="subsection-title" data-v8-only>PB8 Runtime</div>', 1)[1]
    runtime = runtime.split('<!-- Filters section -->', 1)[0]
    pb8_runtime = runtime.split('<div class="subsection-title" data-v8-only>Logging</div>', 1)[0]
    logging = runtime.split('<div class="subsection-title" data-v8-only>Logging</div>', 1)[1]
    logging = logging.split('<div class="subsection-title" data-v8-only>Monitoring</div>', 1)[0]

    assert ".json-editor.compact-json-editor { min-height: 72px; max-height: 180px; }" in page
    assert 'class="json-editor compact-json-editor" id="f-startup-phase-budgets" rows="3"' in runtime
    assert 'class="json-editor compact-json-editor" id="f-log-debug-profiles" rows="3"' in runtime
    assert pb8_runtime.count('<div class="form-row cols-8" data-v8-only>') == 1
    assert logging.count('<div class="form-row cols-8" data-v8-only>') == 1
    assert runtime.count('<div class="form-row cols-8" data-v8-only>') == 4


def test_zero_values_are_not_replaced_by_editor_defaults() -> None:
    """Valid numeric zeroes must survive the Config-to-Form path unchanged."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    populate = _page_function(page, "populateForm")
    zero_sensitive = {
        "f-leverage": "live.leverage",
        "f-pnls-lookback": "live.pnls_max_lookback_days",
        "f-max-cancel": "live.max_n_cancellations_per_batch",
        "f-max-create": "live.max_n_creations_per_batch",
        "f-max-restarts": "live.max_n_restarts_per_day",
        "f-max-disk-candles": "live.max_disk_candles_per_symbol_per_tf",
        "f-max-mem-candles": "live.max_memory_candles_per_symbol",
        "f-vol-refresh": "logging.volume_refresh_info_threshold_seconds",
        "f-max-ohlcv-fetches": "live.max_ohlcv_fetches_per_minute",
    }
    for field_id, source in zero_sensitive.items():
        assert f"setVal('{field_id}', {source} != null ? {source}" in populate


def test_pb8_template_hsl_coin_mode_has_a_select_option() -> None:
    """The PB8 template's coin HSL mode must survive Config-to-Form collection."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")

    assert '<option value="coin" data-v8-only>coin</option>' in page
    assert "setVal('f-hsl-signal-mode', live.hsl_signal_mode || 'unified')" in page
    assert "hsl_signal_mode: getVal('f-hsl-signal-mode')" in page


def test_pb8_run_editor_exposes_cookie_authenticated_strategy_handoff() -> None:
    """PB8 Run must expose Strategy Explorer and include sparse override files in its draft."""
    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "run_editor_adapter.js").read_text(encoding="utf-8")
    handoff = _page_function(page, "goStrategyExplorer")

    assert "supportsStrategyExplorer: true" in adapter
    assert 'data-v7-only onclick="goStrategyExplorer()"' not in page
    assert '/app/js/run_editor_adapter.js?v=21' in page
    assert "'/api/strategy-explorer-v8'" in page
    assert "coinOvSnapshotAllFiles()" in handoff
    assert "override_configs: overrideConfigs || {}" in handoff
    assert "credentials: 'same-origin'" in handoff
    assert "Authorization" not in handoff


def test_pb8_update_warning_only_uses_runtime_not_ready_hosts() -> None:
    """Only backend-confirmed PB8 runtime blockers should show the update prompt."""

    page = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")
    render_warning = _page_function(page, "renderPb8UpdateWarning")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const nodes = {{
          'pb8-update-warning': {{hidden: true}},
          'pb8-update-warning-hosts': {{textContent: ''}}
        }};
        const document = {{getElementById: (id) => nodes[id] || null}};
        let runListAdapter = {{isV8: true}};
        {render_warning}

        renderPb8UpdateWarning([{{status: 'blocked', blocked_on: ['cluster-host']}}]);
        assert.equal(nodes['pb8-update-warning'].hidden, true);
        assert.equal(nodes['pb8-update-warning-hosts'].textContent, '');

        renderPb8UpdateWarning([{{pb8_update_required_on: ['vps-b', 'vps-a', 'vps-a']}}]);
        assert.equal(nodes['pb8-update-warning'].hidden, false);
        assert.equal(nodes['pb8-update-warning-hosts'].textContent, 'The validated PB8 runtime is not ready on vps-a, vps-b.');

        runListAdapter = {{isV8: false}};
        renderPb8UpdateWarning([{{pb8_update_required_on: ['vps-a']}}]);
        assert.equal(nodes['pb8-update-warning'].hidden, true);
        """
    )
    _run_node(script)


def test_pb8_runtime_and_config_errors_show_actionable_causes() -> None:
    """Run rows expose exact causes while only runtime failures request a PB8 update."""
    page = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")
    build_cells = _page_function(page, "buildCells")
    render_warning = _page_function(page, "renderPb8UpdateWarning")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const nodes = {{
          'pb8-update-warning': {{hidden: true}},
          'pb8-update-warning-hosts': {{textContent: ''}}
        }};
        const document = {{getElementById: (id) => nodes[id] || null}};
        const STATUS_LABELS = {{config_error: 'config error'}};
        const esc = (value) => String(value == null ? '' : value)
          .replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;')
          .replaceAll('"', '&quot;').replaceAll("'", '&#39;');
        let runListAdapter = {{isV8: true, supportsForcedModes: false, supportsConversion: false}};
        {build_cells}
        {render_warning}

        const reason = 'PB8 Rust extension has no source fingerprint stamp; rerun the PB8 update on this host.';
        const runtimeRow = {{name: 'runtime', user: 'alice', status: 'config_error', runtime_error: reason, load_error: reason}};
        const runtimeCells = buildCells(runtimeRow);
        assert.match(runtimeCells[4], /PB8 update required/);
        assert.match(runtimeCells[4], /status-reason/);
        assert.match(runtimeCells[4], /source fingerprint stamp/);

        const configRow = {{name: 'config', user: 'bob', status: 'config_error', load_error: 'invalid live.user'}};
        const configCells = buildCells(configRow);
        assert.match(configCells[4], /config error/);
        assert.match(configCells[4], /invalid live.user/);
        assert.doesNotMatch(configCells[4], /PB8 update required/);

        renderPb8UpdateWarning([runtimeRow, runtimeRow]);
        assert.equal(nodes['pb8-update-warning'].hidden, false);
        assert.equal(nodes['pb8-update-warning-hosts'].textContent, reason);

        renderPb8UpdateWarning([configRow]);
        assert.equal(nodes['pb8-update-warning'].hidden, true);
        assert.equal(nodes['pb8-update-warning-hosts'].textContent, '');
        """
    )
    _run_node(script)


def test_run_apply_filters_is_a_button_and_pb8_dynamic_ignore_is_explicitly_unsupported() -> None:
    """Run filters use an action button while PB8 does not persist unsupported dynamic_ignore."""
    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    function = _exact_page_function(page, "applyRunFilters")
    function = (ROOT / "frontend/js/editor_coin_filters.js").read_text(encoding="utf-8") + "\n" + function
    assert 'id="btn-apply-filters"' in page
    assert 'id="f-apply-filters"' not in page
    assert "PB7-only runtime feature. PB8 uses the explicit lists produced by Apply Filters." in page
    assert "dynamicIgnoreControl.disabled = runEditorAdapter.isV8" in page
    assert "delete result.pbgui.dynamic_ignore" in page
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const button = {{disabled: false}};
        const document = {{getElementById(id) {{ return id === 'btn-apply-filters' ? button : null; }}}};
        const allUsers = [{{name: 'user-a', exchange: 'bybit'}}];
        const applied = {{}};
        const messages = [];
        const runEditorAdapter = {{isV8: true}};
        function getVal() {{ return 'user-a'; }}
        function getInt() {{ return 5000; }}
        function getNum() {{ return 10; }}
        function getChk(id) {{ return id === 'f-only-cpt'; }}
        function getMultiselectValues() {{ return ['layer-1']; }}
        function setMultiselectValues(id, values) {{ applied[id] = values; }}
        function toast(message, level) {{ messages.push({{message, level}}); }}
        async function apiFetch(url) {{
          assert.match(url, /market_cap=5000/);
          assert.match(url, /only_cpt=true/);
          assert.match(url, /tags=layer-1/);
          const payload = {{approved: ['BTC'], ignored: ['DOGE'], unresolved: ['OLD']}};
          return {{ok: true, json: async () => payload}};
        }}
        {function}
        applyRunFilters().then(() => {{
          assert.deepEqual(applied['ms-approved-long'], ['BTC']);
          assert.deepEqual(applied['ms-approved-short'], ['BTC']);
          assert.deepEqual(applied['ms-ignored-long'], ['DOGE']);
          assert.deepEqual(applied['ms-ignored-short'], ['DOGE']);
          assert.equal(messages.at(-1).level, 'info');
          assert.equal(button.disabled, false);
        }}).catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_run_list_adds_strategy_only_for_pb8() -> None:
    """The shared Run list should add one escaped Strategy cell only for PB8."""
    page = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")
    build_cells = _page_function(page, "buildCells")
    assert "if (runListAdapter.isV8) COLS.splice(2, 0, { key: 'strategy', label: 'Strategy' });" in page
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const STATUS_LABELS = {{disabled: 'disabled'}};
        const esc = (value) => String(value == null ? '' : value);
        let runListAdapter = {{isV8: true, supportsForcedModes: false, supportsConversion: false}};
        {build_cells}
        const row = {{name: 'demo', user: 'alice', strategy: 'ema_anchor', status: 'disabled'}};
        const v8 = buildCells(row);
        assert.equal(v8.length, 12);
        assert.equal(v8[2], 'ema_anchor');

        runListAdapter = {{isV8: false, supportsForcedModes: false, supportsConversion: false}};
        const v7 = buildCells(row);
        assert.equal(v7.length, 11);
        assert.notEqual(v7[2], 'ema_anchor');
        """
    )
    _run_node(script)


def test_pb8_run_adapter_enables_existing_forced_mode_actions() -> None:
    """PB8 Run renders P/G/T and posts them to its versioned forced-mode endpoint."""
    adapter = (ROOT / "frontend" / "js" / "run_list_adapter.js").read_text(encoding="utf-8")
    page = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")
    build_cells = _page_function(page, "buildCells")
    normalize_mode = _page_function(page, "normalizedForcedMode")
    mode_label = _page_function(page, "forcedModeLabel")
    mode_summary = _page_function(page, "forcedModeSummary")
    execute = _page_function(page, "executeForcedMode")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const window = {{}};
        const document = {{querySelectorAll: () => [], getElementById: () => null}};
        {adapter}
        const runListAdapter = window.PBGuiRunListAdapter.create('v8');
        const STATUS_LABELS = {{synced: 'synced'}};
        const esc = (value) => String(value == null ? '' : value);
        {normalize_mode}
        {mode_label}
        {mode_summary}
        {build_cells}
        const cells = buildCells({{name: 'alice', user: 'alice', strategy: 'ema_anchor', status: 'synced'}});
        assert.equal(runListAdapter.supportsForcedModes, true);
        assert.match(cells.at(-1), /data-forced-mode="panic"/);
        assert.match(cells.at(-1), /data-forced-mode="graceful_stop"/);
        assert.match(cells.at(-1), /data-forced-mode="tp_only"/);
        assert.doesNotMatch(cells.at(-1), /data-forced-mode="normal"/);
        const forced = buildCells({{
          name: 'alice', user: 'alice', strategy: 'ema_anchor', status: 'synced', version: 7,
          forced_mode_long: 'panic', forced_mode_short: 'tp_only'
        }});
        assert.match(forced[4], /Global: L: PANIC · S: TP ONLY/);
        assert.match(forced.at(-1), /data-forced-mode="normal"/);
        assert.match(forced.at(-1), /data-forced-version="7"/);
        """
    )
    _run_node(script)
    assert "'/instances/' + encodeURIComponent(name) + '/forced-mode'" in execute
    assert "expected_version: Number(expectedVersion)" in execute
    assert "mode === 'normal' ? { mode: mode, expected_version: Number(expectedVersion) }" in execute
    assert '/app/js/run_list_adapter.js?v=4' in page


def test_pb7_run_shows_normal_for_an_active_global_forced_mode() -> None:
    """PB7 list rows use the shared mode badge and version-bound Normal action."""

    adapter = (ROOT / "frontend" / "js" / "run_list_adapter.js").read_text(encoding="utf-8")
    page = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in ("normalizedForcedMode", "forcedModeLabel", "forcedModeSummary", "buildCells")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const window = {{}};
        const document = {{querySelectorAll: () => [], getElementById: () => null}};
        {adapter}
        const runListAdapter = window.PBGuiRunListAdapter.create('v7');
        const STATUS_LABELS = {{disabled: 'disabled'}};
        const esc = value => String(value == null ? '' : value);
        {functions}
        const cells = buildCells({{
          name: 'alice', user: 'alice', status: 'disabled', version: 4,
          forced_mode_long: 'graceful_stop', forced_mode_short: 'tp_only'
        }});
        assert.match(cells[3], /Global: L: GRACEFUL STOP · S: TP ONLY/);
        assert.match(cells.at(-1), /data-forced-mode="normal"/);
        assert.match(cells.at(-1), /data-forced-version="4"/);
        """
    )
    _run_node(script)


def test_run_editor_preserves_configured_target_when_capability_is_unconfirmed() -> None:
    """A stale capability response must not make a configured target look disabled."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    refresh_hosts = "async " + _page_function(page, "refreshHostCapabilities")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let allHosts = ['disabled', 'manibot01'];
        let hostCapabilitiesByName = {{}};
        const select = {{options: [], value: 'manibot62'}};
        const document = {{getElementById: () => select}};
        const runEditorAdapter = {{capabilityKey: 'pb7_capable', label: 'PB7'}};
        function getVal() {{ return select.value; }}
        async function requestHostCapabilities() {{
          return {{
            hosts: ['disabled', 'manibot01'],
            host_capabilities: {{manibot62: {{pb7_capable: false}}}}
          }};
        }}
        function populateHosts() {{
          select.options = allHosts.map(value => ({{value}}));
        }}
        {refresh_hosts}

        (async () => {{
          await refreshHostCapabilities();
          assert.deepEqual(allHosts, ['disabled', 'manibot01', 'manibot62']);
          assert.equal(select.value, 'manibot62');
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_run_editor_preserves_host_selected_during_capability_refresh() -> None:
    """A late capability response must not revert a host selected while it was loading."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    refresh_hosts = "async " + _page_function(page, "refreshHostCapabilities")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let allHosts = ['disabled'];
        let hostCapabilitiesByName = {{}};
        const select = {{options: [{{value: 'disabled'}}], value: 'disabled'}};
        const document = {{getElementById: () => select}};
        let resolveRequest;
        function getVal() {{ return select.value; }}
        function requestHostCapabilities() {{
          return new Promise(resolve => {{ resolveRequest = resolve; }});
        }}
        function populateHosts() {{
          select.options = allHosts.map(value => ({{value}}));
          select.value = allHosts[0];
        }}
        {refresh_hosts}

        (async () => {{
          const pending = refreshHostCapabilities();
          select.value = 'manibot51';
          resolveRequest({{
            hosts: ['disabled', 'manibot51'],
            host_capabilities: {{manibot51: {{pb7_capable: true}}}}
          }});
          await pending;
          assert.equal(select.value, 'manibot51');
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_run_editor_removes_schema_incompatible_pb8_target() -> None:
    """The PB8 selector must remove a host known to support only an older schema."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    request_hosts = "async " + _page_function(page, "requestHostCapabilities")
    refresh_hosts = "async " + _page_function(page, "refreshHostCapabilities")
    assert "&config_schema=" in request_hosts
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let allHosts = ['disabled', 'old-vps'];
        let hostCapabilitiesByName = {{}};
        const select = {{options: [{{value: 'disabled'}}, {{value: 'old-vps'}}], value: 'old-vps'}};
        const document = {{getElementById: () => select}};
        const runEditorAdapter = {{isV8: true, capabilityKey: 'pb8_capable', label: 'PB8'}};
        function getVal() {{ return select.value; }}
        async function requestHostCapabilities() {{
          return {{
            hosts: ['disabled', 'current-vps'],
            host_capabilities: {{
              'current-vps': {{pb8_capable: true, schema_compatible: true}},
              'old-vps': {{pb8_capable: true, schema_compatible: false}}
            }}
          }};
        }}
        function populateHosts() {{
          select.options = allHosts.map(value => ({{value}}));
          select.value = allHosts[0];
        }}
        {refresh_hosts}

        (async () => {{
          await refreshHostCapabilities();
          assert.deepEqual(allHosts, ['disabled', 'current-vps']);
          assert.equal(select.value, 'disabled');
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_v7_forced_mode_aliases_select_the_visible_editor_options() -> None:
    """Canonical PB7 forced modes must map to the editor's short option values."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    normalize_mode = _page_function(page, "forcedModeSelectValue")
    config_mode = _page_function(page, "forcedModeConfigValue")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let runEditorAdapter = {{isV8: false}};
        {normalize_mode}
        {config_mode}

        assert.equal(forcedModeSelectValue('graceful_stop'), 'gs');
        assert.equal(forcedModeSelectValue('tp_only'), 't');
        assert.equal(forcedModeSelectValue('panic'), 'p');
        assert.equal(forcedModeSelectValue('manual'), 'm');
        assert.equal(forcedModeSelectValue('normal'), 'n');
        assert.equal(forcedModeSelectValue('gs'), 'gs');
        assert.equal(forcedModeSelectValue(''), '');
        runEditorAdapter = {{isV8: true}};
        assert.equal(forcedModeSelectValue('graceful_stop'), 'gs');
        assert.equal(forcedModeSelectValue('tp_only'), 't');
        assert.equal(forcedModeConfigValue('gs'), 'graceful_stop');
        assert.equal(forcedModeConfigValue('t'), 'tp_only');
        assert.equal(forcedModeConfigValue('n'), '');
        """
    )
    _run_node(script)

    populate = _page_function(page, "populateForm")
    assert "forcedModeSelectValue(live.forced_mode_long)" in populate
    assert "forcedModeSelectValue(live.forced_mode_short)" in populate


def test_pb7_log_panel_retains_assignment_wait_while_pb8_uses_smart_lookup() -> None:
    """PB7 retains its form dependency; PB8 resolves placement through log-smart."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    open_log_panel = _page_function(page, "openLogPanel")

    assert "async function openLogPanel()" in page
    assert "if (!runEditorAdapter.isV8 && _editorInitPromise)" in open_log_panel
    assert open_log_panel.index("Opening log…") < open_log_panel.index("await _editorInitPromise")
    assert "if (_logPanelOpen) return" in open_log_panel
    assert "_editorInitPromise = init();" in page


def test_pb8_log_panel_uses_smart_history_and_backup_viewer_alias() -> None:
    """PB8 log opening resolves remote history and keeps backup paths server-side."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    open_log_panel = _page_function(page, "openLogPanel")

    assert "'/instances/' + encodeURIComponent(INSTANCE_NAME) + '/log-smart?lines=1'" in open_log_panel
    assert "if (data.backup_file)" in open_log_panel
    assert "_initViewer('local', data.backup_file)" in open_log_panel
    assert "BotBackup:' + INSTANCE_NAME + ':8:" in open_log_panel
    assert "logsByHost[runtimeNumber + ':' + INSTANCE_NAME]" in open_log_panel
    assert "serviceListOverride:" in open_log_panel
    assert "restartServiceProvider:" in open_log_panel
    assert "restartHandler: runEditorAdapter.isV8" in open_log_panel
    assert "'/instances/' + encodeURIComponent(INSTANCE_NAME) + '/restart'" in open_log_panel


def test_pb9_host_refresh_preserves_target_and_explains_cluster_failure() -> None:
    """Temporary readiness failures disable the existing target without losing edits."""
    page = (ROOT / 'frontend/v7_edit.html').read_text()
    functions = '\n'.join(_exact_page_function(page, name) for name in (
        'refreshHostCapabilities', 'populateHosts', 'updateEnabledOnAvailability'))
    _run_node('(async () => {\n' + functions + r'''
      document.body.innerHTML = '<select id="f-enabled-on"><option value="remote" selected>remote</option></select>';
      const assert = browserAssert;
      const runEditorAdapter = {metadataDriven:true, capabilityKey:'pb9_capable', label:'PB9'};
      var allHosts = ['disabled','node','remote'];
      var hostCapabilitiesByName = {};
      function getVal(id) { return document.getElementById(id).value; }
      var capability = {pb9_capable:true, schema_compatible:true, target_eligible:false, reason:'Cluster check pending'};
      async function requestHostCapabilities() { return {
        hosts:['disabled','node'], host_capabilities:{node:{pb9_capable:true,target_eligible:true},remote:capability}
      }; }
      await refreshHostCapabilities();
      var select = document.getElementById('f-enabled-on');
      assert.strictEqual(select.value, 'remote');
      assert.strictEqual(select.selectedOptions[0].disabled, true);
      assert.ok(select.selectedOptions[0].textContent.includes('Cluster check pending'));
      capability = {pb9_capable:null, reason:'PB9 runtime metadata is stale'};
      await refreshHostCapabilities();
      assert.strictEqual(select.value, 'remote');
      assert.strictEqual(select.selectedOptions[0].disabled, true);
      assert.strictEqual(select.selectedOptions[0].title, 'PB9 runtime metadata is stale');
      capability = {pb9_capable:true, schema_compatible:true, target_eligible:true};
      await refreshHostCapabilities();
      assert.strictEqual(select.value, 'remote');
      assert.strictEqual(select.selectedOptions[0].disabled, false);
      capability = {pb9_capable:true, schema_compatible:true};
      await refreshHostCapabilities();
      assert.strictEqual(select.value, 'remote');
      assert.strictEqual(select.selectedOptions[0].disabled, true);
      capability = {pb9_capable:true, schema_compatible:false, schema_reason:'Unsupported schema'};
      await refreshHostCapabilities();
      assert.strictEqual(select.value, 'remote');
      assert.strictEqual(select.selectedOptions[0].disabled, true);
      })().catch(error => { console.error(error); finishTest(1); });
    ''')


def test_save_waits_for_editor_initialization_before_validating_raw_json() -> None:
    """An early Save click must not validate the temporarily empty Raw JSON field."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    save_config = "async " + _page_function(page, "saveConfig")

    init_wait = save_config.index("if (_editorInitPromise) await _editorInitPromise")
    symbols_wait = save_config.index("await _symbolsAndTagsLoadPromise")
    validation = save_config.index("if (!ensureRawJsonValidForSave()) return")
    assert init_wait < symbols_wait < validation


def test_new_pb8_draft_replaces_existing_user_with_versioned_confirmation() -> None:
    """Backtest-to-Run drafts update an existing user only after an explicit versioned confirmation."""
    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    resolver = _exact_page_function(page, "resolveRunSaveTarget")
    save_source = _exact_page_function(page, "saveConfig")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const runEditorAdapter = {{isV8: true}};
        let mode = 'existing';
        let confirmed = true;
        let confirmation = null;
        let shownVersion = null;
        const window = {{PBGuiDialogs: {{async confirm(options) {{ confirmation = options; return confirmed; }}}}}};
        function setVal(id, value) {{ assert.equal(id, 'f-version'); shownVersion = value; }}
        async function apiFetch(path) {{
          assert.equal(path, '/instances/hl_HYPErQuantum/config');
          if (mode === 'missing') return {{status: 404, ok: false, async json() {{ return {{detail: 'not found'}}; }}}};
          return {{status: 200, ok: true, async json() {{ return {{config: {{pbgui: {{version: 5}}}}}}; }}}};
        }}
        {resolver}
        (async () => {{
          const config = {{pbgui: {{enabled_on: 'manibot50'}}}};
          const replacement = await resolveRunSaveTarget('hl_HYPErQuantum', true, 0, config);
          assert.deepEqual(replacement, {{createOnly: false, expectedVersion: 5}});
          assert.equal(shownVersion, 5);
          assert.match(confirmation.message, /v5/);
          assert.match(confirmation.message, /manibot50/);
          assert.equal(confirmation.confirmText, 'Replace and Save');

          mode = 'missing';
          confirmation = null;
          assert.deepEqual(
            await resolveRunSaveTarget('hl_HYPErQuantum', true, 0, config),
            {{createOnly: true, expectedVersion: 0}}
          );
          assert.equal(confirmation, null);

          mode = 'existing';
          confirmed = false;
          assert.equal(await resolveRunSaveTarget('hl_HYPErQuantum', true, 0, config), null);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)
    assert "runEditorAdapter.saveQuery(saveTarget.createOnly)" in save_source
    assert "saveTarget.expectedVersion" in save_source


def test_pb8_handoff_draft_renders_before_runtime_metadata() -> None:
    """A canonical PB8 handoff draft must not wait for cold PB8 metadata subprocesses."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    init_source = "async " + _page_function(page, "init")

    draft_request = init_source.index("draftPromise = fetchPreparedDraftConfig(DRAFT_ID)")
    metadata_request = init_source.index("metadataPromise = apiFetch('/editor/metadata')")
    users_request = init_source.index("var usersPromise = apiFetch('/users')")
    draft_wait = init_source.index("var draftResp = draftPromise ? await draftPromise : null")
    assert "metadataPromise = apiFetch('/editor/metadata')" in init_source
    assert "var usersPromise = apiFetch('/users')" in init_source
    assert "runEditorAdapter.configureRuntimeConfig(cfg)" in init_source
    draft_render = init_source.index("populateForm();", draft_wait)
    metadata_wait = init_source.index("var metadataResponse = await metadataPromise")
    users_wait = init_source.index("var usersResp = await usersPromise")
    assert draft_request < metadata_request < users_request < draft_wait < draft_render < metadata_wait < users_wait
    assert "if (runEditorAdapter.isV8 && draftResp && draftResp.config)" in init_source
    assert "queueSymbolsAndTagsLoad(cfg, { preferConfigValues: true });" in init_source


def test_import_user_field_is_searchable_and_rejects_unknown_users() -> None:
    """PB7/PB8 config import uses searchable suggestions without accepting arbitrary users."""
    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    import_fn = _page_function(page, "doImport")

    assert 'id="import-user" type="text"' in page
    assert 'placeholder="Type to search users..."' in page
    assert 'id="import-user-options" role="listbox" hidden' in page
    assert 'id="import-user-toggle" type="button"' in page
    assert 'aria-label="Show configured users"' in page
    assert "function renderImportUserOptions(showAll)" in page
    assert "max-height:220px" in page
    assert "String(user.name || '').toLowerCase().indexOf(query) !== -1" in page
    assert "moveImportUserSelection(event.key === 'ArrowDown' ? 1 : -1)" in page
    assert "toggle.addEventListener('click'" in page
    assert "var query = showAll ? ''" in page
    assert "renderImportUserOptions(true)" in page
    assert "input.addEventListener('input', function() { renderImportUserOptions(false); })" in page
    assert "input.addEventListener('input', renderImportUserOptions)" not in page
    assert "input.addEventListener('focus', renderImportUserOptions)" not in page
    assert "options.replaceChildren()" in page
    assert "String(requestedUser || '').trim().toLowerCase()" in import_fn
    assert "Select a configured user from the search suggestions." in import_fn


def test_collect_config_writes_every_managed_field_and_preserves_unknown_json() -> None:
    """Form-to-Config collection must overwrite all managed fields without dropping unknown JSON."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "run_editor_adapter.js").read_text(encoding="utf-8")
    collect = _page_function(page, "collectConfig")
    forced_mode_config = _page_function(page, "forcedModeConfigValue")
    live_fields = _adapter_fields(adapter, "sharedLiveFields")
    logging_fields = _adapter_fields(adapter, "sharedLoggingFields")
    monitor_fields = _adapter_fields(adapter, "sharedMonitorFields")
    managed_live = sorted(set(live_fields) - {"initial_entry_exec_max_market_dist_pct"})
    values = {field_id: "12.5" for field_id in set(live_fields.values()) | set(logging_fields.values()) | set(monitor_fields.values())}
    values.update({
        "f-user": "alice",
        "f-strategy-kind": "beta",
        "f-enabled-on": "disabled",
        "f-margin-mode": "cross",
        "f-forced-long": "n",
        "f-forced-short": "gs",
        "f-hsl-signal-mode": "coin",
        "f-hsl-cooldown-policy": "panic",
        "f-time-in-force": "good_till_cancelled",
        "f-market-snapshot-strategy": "auto",
        "f-custom-endpoints-path": "",
        "f-startup-phase-budgets": '{"startup": 12}',
        "f-log-dir": "logs",
        "f-log-debug-profiles": '["fills"]',
        "f-monitor-root-dir": "monitor",
        "f-note": "roundtrip",
        "f-market-cap": "123",
        "f-vol-mcap": "4.5",
        "f-version": "7",
        "f-long-twe": "1.5",
        "f-long-npos": "5",
        "f-short-twe": "0",
        "f-short-npos": "1",
    })
    raw = {
        "live": {**{key: "stale" for key in managed_live}, "unknown_live": {"keep": True}},
        "logging": {**{key: "stale" for key in logging_fields}, "unknown_logging": 3},
        "monitor": {**{key: "stale" for key in monitor_fields}, "unknown_monitor": 4},
        "pbgui": {"unknown_pbgui": 5, "starting_config": True},
        "bot": {},
        "backtest": {"keep": 6},
        "optimize": {"keep": 7},
        "unknown_top": {"keep": 8},
    }
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const window = {{}};
        const values = {json.dumps(values)};
        const raw = {json.dumps(raw)};
        const nodes = {{
          'cfg-raw-json': {{value: JSON.stringify(raw)}},
          'f-long-json': {{value: JSON.stringify({{risk: {{n_positions: 1}}, strategy: {{beta: {{entry: 1}}}}}})}},
          'f-short-json': {{value: JSON.stringify({{risk: {{n_positions: 1}}, strategy: {{beta: {{entry: 2}}}}}})}}
        }};
        const extras = {{
          future_flag: {{checked: false, getAttribute: () => 'boolean'}},
          future_obj: {{value: '{{"nested": 9}}', getAttribute: () => 'json'}}
        }};
        const document = {{getElementById: (id) => nodes[id] || null}};
        function getVal(id) {{ return values[id] == null ? '' : String(values[id]); }}
        function getNum(id) {{ return parseFloat(getVal(id)) || 0; }}
        function getInt(id) {{ return parseInt(getVal(id), 10) || 0; }}
        function getOptionalNum(id) {{ const value = getVal(id).trim(); return value === '' ? null : Number(value); }}
        function getChk() {{ return true; }}
        function getExtraLiveElement(key) {{ return extras[key]; }}
        function getMultiselectValues(id) {{
          if (id === 'ms-approved-long') return ['BTC'];
          if (id === 'ms-approved-short') return ['ETH'];
          if (id === 'ms-ignored-long') return ['XRP'];
          if (id === 'ms-ignored-short') return ['DOGE'];
          if (id === 'ms-tags') return ['layer-1'];
          return [];
        }}
        function collectApprovedCoinsValue(longValues, shortValues) {{ return {{long: longValues, short: shortValues}}; }}
        function coinOvCollect() {{ return {{coin_overrides: {{BTC: {{override_config_path: 'BTC.json'}}}}}}; }}
        const runEditorAdapter = {{
          isV8: true,
          managedLoggingKeys: {json.dumps(sorted(logging_fields))},
          managedMonitorKeys: {json.dumps(sorted(monitor_fields))},
          managedLiveValue: (key, source) => source[key === 'limit_order_create_max_market_dist_pct' ? 'initial_entry_exec_max_market_dist_pct' : key],
          setBotValue: (side, key, value) => {{ side.risk = side.risk || {{}}; side.risk[key] = value; }}
        }};
        const _managedLiveKeys = new Set({json.dumps(managed_live)});
        const _extraLiveKeys = ['future_flag', 'future_obj'];
        const cfg = {{pbgui: {{starting_config: true}}}};
        const _fromBacktestConfig = '';
        {forced_mode_config}
        {collect}

        const result = collectConfig();
        for (const key of {json.dumps(managed_live)}) {{
          assert.notEqual(result.live[key], 'stale', 'live.' + key + ' was not collected');
          assert.notEqual(result.live[key], undefined, 'live.' + key + ' is missing');
        }}
        for (const key of {json.dumps(sorted(logging_fields))}) assert.notEqual(result.logging[key], 'stale');
        for (const key of {json.dumps(sorted(monitor_fields))}) assert.notEqual(result.monitor[key], 'stale');
        assert.deepEqual(result.live.unknown_live, {{keep: true}});
        assert.equal(result.live.future_flag, false);
        assert.deepEqual(result.live.future_obj, {{nested: 9}});
        assert.equal(result.logging.unknown_logging, 3);
        assert.equal(result.monitor.unknown_monitor, 4);
        assert.deepEqual(result.unknown_top, {{keep: 8}});
        assert.deepEqual(result.backtest, {{keep: 6}});
        assert.deepEqual(result.optimize, {{keep: 7}});
        assert.deepEqual(result.bot.long.strategy, {{beta: {{entry: 1}}}});
        assert.equal(result.bot.long.risk.total_wallet_exposure_limit, 1.5);
        assert.equal(result.bot.long.risk.n_positions, 5);
        assert.equal(result.bot.short.risk.total_wallet_exposure_limit, 0);
        assert.equal(result.bot.short.risk.n_positions, 1);
        assert.equal(result.live.strategy_kind, 'beta');
        assert.equal(result.live.user, 'alice');
        assert.deepEqual(result.live.approved_coins, {{long: ['BTC'], short: ['ETH']}});
        assert.deepEqual(result.live.ignored_coins, {{long: ['XRP'], short: ['DOGE']}});
        assert.equal(result.pbgui.version, 7);
        assert.equal(result.pbgui.enabled_on, 'disabled');
        assert.equal(result.pbgui.note, 'roundtrip');
        assert.equal(result.pbgui.market_cap, 123);
        assert.equal(result.pbgui.vol_mcap, 4.5);
        assert.deepEqual(result.pbgui.tags, ['layer-1']);
        assert.equal(result.pbgui.only_cpt, true);
        assert.equal(result.pbgui.notices_ignore, true);
        assert.equal(result.pbgui.unknown_pbgui, 5);
        assert.deepEqual(result.coin_overrides, {{BTC: {{override_config_path: 'BTC.json'}}}});
        assert.doesNotThrow(() => JSON.stringify(result));
        """
    )
    _run_node(script)


def test_populate_form_restores_every_runtime_field_into_its_control() -> None:
    """Config-to-Form population must restore every runtime value into the mapped control."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "run_editor_adapter.js").read_text(encoding="utf-8")
    live_fields = _adapter_fields(adapter, "sharedLiveFields")
    logging_fields = _adapter_fields(adapter, "sharedLoggingFields")
    monitor_fields = _adapter_fields(adapter, "sharedMonitorFields")
    checkbox_ids = set(re.findall(r'<input type="checkbox" id="([^"]+)"', page))

    def section_values(fields: dict[str, str], section: str) -> dict[str, object]:
        values: dict[str, object] = {}
        for index, (key, field_id) in enumerate(fields.items(), start=1):
            if key == "initial_entry_exec_max_market_dist_pct":
                continue
            if key == "startup_phase_budgets":
                values[key] = {"phase": index}
            elif key == "live_event_debug_profiles":
                values[key] = ["fills", "orders"]
            elif field_id in checkbox_ids:
                values[key] = index % 2 == 0
            elif field_id in {"f-margin-mode", "f-forced-long", "f-forced-short", "f-hsl-signal-mode", "f-hsl-cooldown-policy", "f-time-in-force", "f-market-snapshot-strategy"}:
                values[key] = f"{section}-{key}"
            elif field_id in {"f-custom-endpoints-path", "f-log-dir", "f-monitor-root-dir"}:
                values[key] = f"/{section}/{key}"
            else:
                values[key] = index + 0.25
        return values

    live = section_values(live_fields, "live")
    logging = section_values(logging_fields, "logging")
    monitor = section_values(monitor_fields, "monitor")
    live.update({
        "user": "alice",
        "strategy_kind": "alpha",
        "approved_coins": {"long": ["BTC"], "short": ["ETH"]},
        "ignored_coins": {"long": [], "short": []},
    })
    config = {
        "live": live,
        "logging": logging,
        "monitor": monitor,
        "pbgui": {
            "enabled_on": "disabled", "version": 7, "note": "reverse",
            "market_cap": 321, "vol_mcap": 6.5, "only_cpt": True,
            "notices_ignore": False, "tags": ["layer-1"],
        },
        "bot": {
            "long": {"risk": {"total_wallet_exposure_limit": 1.5, "n_positions": 5}, "strategy": {"alpha": {"entry": 1}}},
            "short": {"risk": {"total_wallet_exposure_limit": 0.5, "n_positions": 2}, "strategy": {"alpha": {"entry": 2}}},
        },
    }
    helper_functions = "\n".join(
        _page_function(page, name)
        for name in (
            "cloneRunConfigValue",
            "pb8LogDirValue",
            "pb8MonitorRootDirValue",
            "getRunStrategyDefault",
            "cacheRunStrategyBlocks",
            "selectRunStrategyConfig",
            "refreshBotParamStatusLabels",
            "forcedModeSelectValue",
            "populateForm",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let cfg = {json.dumps(config)};
        const editorMetadata = {{strategies: ['alpha'], strategy_defaults: {{long: {{}}, short: {{}}}}}};
        const runEditorAdapter = {{
          isV8: true,
          readLiveValue: (source, key) => key === 'initial_entry_exec_max_market_dist_pct' ? source.limit_order_create_max_market_dist_pct : source[key],
          getBotValue: (side, key, fallback) => side.risk && side.risk[key] != null ? side.risk[key] : fallback
        }};
        const restored = {{}};
        const checked = {{}};
        const nodes = {{
          'f-long-json': {{value: ''}}, 'f-short-json': {{value: ''}},
          'lbl-long-json': {{innerHTML: ''}}, 'lbl-short-json': {{innerHTML: ''}},
          'extra-params-container': {{textContent: ''}},
          'cfg-raw-json': {{value: ''}}
        }};
        const document = {{getElementById: (id) => nodes[id] || null}};
        const window = {{PBGuiEditorShared: {{clearFixedValidationStatus: () => {{}}}}}};
        let paramStatus = {{long: {{}}, short: {{}}}};
        let _runStrategyBotCache = {{long: {{}}, short: {{}}}};
        let _activeRunStrategyKind = '';
        let _extraLiveKeys = [];
        let _extraLiveFieldIds = {{}};
        let _rawEditorLastApplied = '';
        let allHosts = ['disabled'];
        const KNOWN_LIVE_PARAMS = new Set({json.dumps(sorted(live))});
        function setVal(id, value) {{ restored[id] = value; if (nodes[id]) nodes[id].value = value; }}
        function setChk(id, value) {{ checked[id] = !!value; }}
        function ensureSelectOption() {{}}
        function populateHosts() {{}}
        function syncExecutionSyncFieldBounds() {{}}
        function updateEnabledOnAvailability() {{}}
        function coinOvLoad() {{}}
        function _applyBotJsonHighlight() {{}}
        function setRawJsonValidationError() {{}}
        function bindStructuredJsonFieldValidation() {{}}
        function updateDynamicIgnorePreview() {{}}
        function autoResizeTa() {{}}
        {helper_functions}

        populateForm();
        const liveMap = {json.dumps(live_fields)};
        const loggingMap = {json.dumps(logging_fields)};
        const monitorMap = {json.dumps(monitor_fields)};
        const checkboxIds = new Set({json.dumps(sorted(checkbox_ids))});
        function expected(section, key) {{
          if (key === 'initial_entry_exec_max_market_dist_pct') return cfg.live.limit_order_create_max_market_dist_pct;
          return cfg[section][key];
        }}
        for (const [section, mapping] of [['live', liveMap], ['logging', loggingMap], ['monitor', monitorMap]]) {{
          for (const [key, id] of Object.entries(mapping)) {{
            const wanted = expected(section, key);
            if (checkboxIds.has(id)) assert.equal(checked[id], wanted, section + '.' + key);
            else if (key === 'startup_phase_budgets' || key === 'live_event_debug_profiles') assert.deepEqual(JSON.parse(restored[id]), wanted, section + '.' + key);
            else assert.equal(restored[id], wanted, section + '.' + key);
          }}
        }}
        assert.equal(restored['f-user'], 'alice');
        assert.equal(restored['f-strategy-kind'], 'alpha');
        assert.equal(restored['f-enabled-on'], 'disabled');
        assert.equal(restored['f-version'], 7);
        assert.equal(restored['f-note'], 'reverse');
        assert.equal(restored['f-market-cap'], 321);
        assert.equal(restored['f-vol-mcap'], 6.5);
        assert.equal(checked['f-only-cpt'], true);
        assert.equal(checked['f-notices-ignore'], false);
        assert.deepEqual(JSON.parse(nodes['f-long-json'].value).strategy, {{alpha: {{entry: 1}}}});
        assert.equal(JSON.parse(nodes['cfg-raw-json'].value).live.strategy_kind, 'alpha');
        cfg.logging.dir = 'None';
        populateForm();
        assert.equal(restored['f-log-dir'], 'logs');
        cfg.logging.dir = null;
        populateForm();
        assert.equal(restored['f-log-dir'], 'logs');
        cfg.monitor.root_dir = 'None';
        populateForm();
        assert.equal(restored['f-monitor-root-dir'], 'monitor');
        cfg.monitor.root_dir = null;
        populateForm();
        assert.equal(restored['f-monitor-root-dir'], 'monitor');
        """
    )
    _run_node(script)


def test_run_strategy_switch_replaces_key_caches_edits_and_marks_runtime_defaults() -> None:
    """Changing strategy_kind must replace both side keys and highlight defaults until edited."""

    page = (ROOT / "frontend" / "v7_edit.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "cloneRunConfigValue",
            "getRunStrategyDefault",
            "cacheRunStrategyBlocks",
            "selectRunStrategyConfig",
            "refreshBotParamStatusLabels",
            "changeRunStrategyKind",
            "syncRunStrategyKindFromSideConfig",
            "clearEditedRunStrategyDefaultMark",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const nodes = {{
          'f-strategy-kind': {{value: 'beta'}},
          'f-long-json': {{value: JSON.stringify({{risk: {{n_positions: 3}}, strategy: {{alpha: {{custom: 11}}}}}}), scrollTop: 4}},
          'f-short-json': {{value: JSON.stringify({{risk: {{n_positions: 2}}, strategy: {{alpha: {{custom: 12}}}}}}), scrollTop: 4}},
          'lbl-long-json': {{innerHTML: ''}},
          'lbl-short-json': {{innerHTML: ''}}
        }};
        const document = {{getElementById: (id) => nodes[id] || null}};
        const editorMetadata = {{
          strategies: ['alpha', 'beta'],
          strategy_defaults: {{
            long: {{beta: {{custom: 21}}}},
            short: {{beta: {{custom: 22}}}}
          }}
        }};
        const runEditorAdapter = {{isV8: true}};
        let cfg = {{live: {{strategy_kind: 'alpha'}}, bot: {{}}}};
        let paramStatus = {{long: {{}}, short: {{}}}};
        let _runStrategyBotCache = {{long: {{}}, short: {{}}}};
        let _activeRunStrategyKind = 'alpha';
        let scheduled = 0;
        function setVal(id, value) {{ nodes[id].value = value; }}
        function toast(message) {{ throw new Error(message); }}
        function autoResizeTa() {{}}
        function validateJsonFieldTextarea() {{}}
        function _applyBotJsonHighlight() {{}}
        function scheduleStructuredEditorSync() {{ scheduled += 1; }}
        {functions}

        changeRunStrategyKind('beta');
        let longConfig = JSON.parse(nodes['f-long-json'].value);
        let shortConfig = JSON.parse(nodes['f-short-json'].value);
        assert.equal(cfg.live.strategy_kind, 'beta');
        assert.deepEqual(longConfig.strategy, {{beta: {{custom: 21}}}});
        assert.deepEqual(shortConfig.strategy, {{beta: {{custom: 22}}}});
        assert.deepEqual(longConfig.risk, {{n_positions: 3}});
        assert.equal(paramStatus.long.beta, 'pb_default');
        assert.equal(paramStatus.short.beta, 'pb_default');
        assert.match(nodes['lbl-long-json'].innerHTML, /review/);
        assert.equal(scheduled, 1);

        longConfig.strategy.beta.custom = 99;
        nodes['f-long-json'].value = JSON.stringify(longConfig);
        clearEditedRunStrategyDefaultMark('long', longConfig);
        assert.equal(paramStatus.long.beta, undefined);
        changeRunStrategyKind('alpha');
        assert.deepEqual(JSON.parse(nodes['f-long-json'].value).strategy, {{alpha: {{custom: 11}}}});
        changeRunStrategyKind('beta');
        assert.deepEqual(JSON.parse(nodes['f-long-json'].value).strategy, {{beta: {{custom: 99}}}});
        assert.equal(paramStatus.long.beta, undefined);
        assert.equal(paramStatus.short.beta, 'pb_default');

        const manualLong = JSON.parse(nodes['f-long-json'].value);
        manualLong.strategy = {{alpha: {{custom: 77}}}};
        nodes['f-long-json'].value = JSON.stringify(manualLong);
        syncRunStrategyKindFromSideConfig(manualLong);
        assert.equal(nodes['f-strategy-kind'].value, 'alpha');
        assert.equal(cfg.live.strategy_kind, 'alpha');
        assert.deepEqual(JSON.parse(nodes['f-long-json'].value).strategy, {{alpha: {{custom: 77}}}});
        assert.deepEqual(JSON.parse(nodes['f-short-json'].value).strategy, {{alpha: {{custom: 12}}}});
        assert.equal(scheduled, 4);
        """
    )
    _run_node(script)


def test_backup_renderer_shows_rollback_only_for_existing_pb8_instances() -> None:
    """Backup rows render for both runtimes while rollback stays limited to active PB8 configs."""

    page = (ROOT / "frontend" / "v7_run.html").read_text(encoding="utf-8")
    fetch_backups = _page_function(page, "fetchBackups")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const nodes = {{
          'backup-content': {{className: '', innerHTML: '', textContent: '', onclick: null}},
          'backup-filter': {{value: ''}}
        }};
        const document = {{getElementById: (id) => nodes[id] || null}};
        const esc = (value) => String(value == null ? '' : value);
        let responseData;
        let runListAdapter;
        function apiFetch(path) {{
          assert.equal(path, '/backups');
          return Promise.resolve({{ok: true, json: async () => responseData}});
        }}
        {fetch_backups}

        async function renderBackup(isV8, currentlyExists, name) {{
          nodes['backup-content'].className = '';
          nodes['backup-content'].innerHTML = '';
          nodes['backup-content'].textContent = '';
          runListAdapter = {{isV8}};
          responseData = {{backups: [{{
            name,
            currently_exists: currentlyExists,
            can_restore: true,
            backup_items: [{{id: '2026-09-06T12-00-00', created_at: '2026-09-06 12:00:00'}}]
          }}]}};
          fetchBackups();
          await new Promise((resolve) => setImmediate(resolve));
          assert.equal(nodes['backup-content'].textContent, '');
          return nodes['backup-content'].innerHTML;
        }}

        (async () => {{
          const existingPb8 = await renderBackup(true, true, 'pb8-active');
          assert.match(existingPb8, /data-restore-name="pb8-active"/);
          assert.match(existingPb8, /data-rollback-name="pb8-active"/);

          const archivedPb8 = await renderBackup(true, false, 'pb8-archived');
          assert.match(archivedPb8, /data-restore-name="pb8-archived"/);
          assert.doesNotMatch(archivedPb8, /data-rollback-name/);

          const pb7 = await renderBackup(false, true, 'pb7-active');
          assert.match(pb7, /data-restore-name="pb7-active"/);
          assert.doesNotMatch(pb7, /data-rollback-name/);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_pb8_logs_open_while_editor_load_is_pending_and_ignore_closed_lookup():
    """The viewer remains available independently of migration and late callbacks."""
    page = (ROOT / 'frontend/v7_edit.html').read_text()
    script = "const assert=browserAssert;\n" + _exact_page_function(page, 'openLogPanel') + '\n' + _exact_page_function(page, 'closeLogPanel')
    script += r'''
    const nodes = {};
    const document = {getElementById(id) {return nodes[id] ||= {style:{}, offsetWidth:240, classList:{add(){},remove(){}}};}};
    const runEditorAdapter = {isV8:true};
    const INSTANCE_NAME='alice', MASTER_NAME='master', WS_BASE='ws://fixture';
    const _editorInitPromise = new Promise(()=>{});
    let _logPanelOpen=false, _logPanelGeneration=0, _runLogViewer=null;
    const getVal=()=>'';
    let resolveLookup, requests=0, opens=0, chosenHost='';
    let apiFetch=()=>{requests++;return new Promise(resolve=>{resolveLookup=resolve;});};
    function LogViewerPanel(opts){chosenHost=opts.defaultHost;this.open=()=>{opens++;};this.close=()=>{};}
    (async()=>{
      await Promise.race([openLogPanel(),new Promise((_,reject)=>setTimeout(()=>reject(Error('Waited for config initialization')),500))]);
      assert.equal(requests,1);
      closeLogPanel();
      resolveLookup({ok:true,json:async()=>({host:'old-worker',master:'master'})});
      await new Promise(resolve=>setImmediate(resolve));
      assert.equal(opens,0);
      apiFetch=async()=>({ok:true,json:async()=>({host:'worker-a',master:'master',version:7})});
      await openLogPanel();
      await new Promise(resolve=>setImmediate(resolve));
      assert.equal(opens,1);
      assert.equal(chosenHost,'worker-a');
      closeLogPanel();
    })().catch(error=>{console.error(error);finishTest(1);});
    '''
    _run_node(script)
