"""Frontend and authentication contracts for VPS Manager agent status."""

from __future__ import annotations

from javascript_checks import run_javascript

import inspect
import textwrap
from pathlib import Path
from types import SimpleNamespace

from starlette.requests import Request

from api.auth import authenticate_websocket, require_auth
from api import vps_manager as api_module


ROOT = Path(__file__).resolve().parents[2]
HTML_PATH = ROOT / "frontend" / "vps_manager.html"


def _extract_function(source: str, name: str) -> str:
    """Extract one named inline JavaScript function."""

    marker = f"function {name}("
    start = source.find(marker)
    assert start >= 0, f"Could not find JavaScript function {name!r}"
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
                return source[start:index + 1]
    raise AssertionError(f"Could not extract complete JavaScript function {name!r}")


def test_agent_renderer_shows_states_source_remediation_and_escapes() -> None:
    """Render complete escaped agent diagnostics without converting N/A to zero."""

    source = HTML_PATH.read_text(encoding="utf-8")
    names = ["esc", "escAttr", "js", "formatLatency", "levelTag", "agentStateModel", "formatAgentAge", "effectiveAgentAge", "renderAgentCachePanel"]
    functions = "\n\n".join(_extract_function(source, name) for name in names)
    script = textwrap.dedent(
        fr"""
        const assert = browserAssert;
        const store = {{ hostname: 'bad-host' }};
        function runMasterWithLog() {{}}
        function runVpsWithLog() {{}}
        {functions}
        const status = {{
          package_status: {{ source: 'agent_cache', state: 'missing', available: false, upgrades: 'N/A', reboot_required: null, error: '<img src=x onerror=1>' }},
          monitor_agent: {{
            source: 'agent_cache', state: 'error', error: '<script>bad</script>', age: 31,
            files: {{ 'service_status.json': {{ state: 'error', age: 12, error: '<b>collector failed</b>' }} }},
            loops: {{ services: {{ state: 'error', age: 12, last_error: '<svg onload=1>' }} }}
          }}
        }};
        const html = renderAgentCachePanel(status, false);
        assert.deepEqual(agentStateModel('ok'), {{ state: 'ok', label: 'OK', tone: 'ok' }});
        assert.deepEqual(agentStateModel('stale'), {{ state: 'stale', label: 'Stale', tone: 'warning' }});
        assert.deepEqual(agentStateModel('missing'), {{ state: 'missing', label: 'Missing', tone: 'error' }});
        assert.deepEqual(agentStateModel('error'), {{ state: 'error', label: 'Error', tone: 'error' }});
        assert.match(html, /Source: agent cache/);
        assert.match(html, />Error</);
        assert.match(html, />Missing</);
        assert.match(html, /N\/A/);
        assert.match(html, /live_metrics\.ndjson/);
        assert.match(html, /collector_status\.json/);
        assert.match(html, /Update PBGui/);
        assert.match(html, /systemctl --user status pbgui-monitor-agent\.service/);
        assert.match(html, /systemctl --user restart pbgui-monitor-agent\.service/);
        assert.match(html, /journalctl --user -u pbgui-monitor-agent\.service/);
        assert.doesNotMatch(html, /<img src=x/);
        assert.doesNotMatch(html, /<script>bad/);
        assert.doesNotMatch(html, /<svg onload/);
        assert.match(html, /&lt;img/);

        const staleHtml = renderAgentCachePanel({{
          package_status: {{ source: 'agent_cache', state: 'stale', available: true, upgrades: 4, reboot_required: true, age: 7300 }},
          monitor_agent: {{ source: 'agent_cache', state: 'stale', files: {{}}, loops: {{}} }}
        }}, true);
        assert.match(staleHtml, /Last-known updates: 4/);
        assert.match(staleHtml, />Stale</);

        assert.equal(effectiveAgentAge({{generated_at: 90, age: 99, checked_at: 95}}, 100), 10);
        assert.equal(effectiveAgentAge({{age: 4, checked_at: 95}}, 100), 9);
        """
    )
    result = run_javascript(["-e", script], cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"


def test_overview_provisional_detail_and_sidebar_share_agent_contract() -> None:
    """All page surfaces consume the normalized package and agent objects."""

    source = HTML_PATH.read_text(encoding="utf-8")
    overview_renderer = _extract_function(source, "renderOverviewTable")

    assert "summary.package_status || { source: 'agent_cache'" in source
    assert "summary.monitor_agent || { source: 'agent_cache'" in source
    assert "Source: agent cache" not in overview_renderer
    assert "model.state === 'ok'" in overview_renderer
    assert "Last-known" in overview_renderer
    assert "renderSidebarAgentStatus(st)" in _extract_function(source, "renderSidebarActions")
    assert "renderAgentCachePanel(status, true)" in _extract_function(source, "renderMasterView")
    assert "renderAgentCachePanel(status, false)" in _extract_function(source, "renderVpsView")
    assert "const updateCounts = linuxUpdateCounts(packageStatus)" in _extract_function(source, "getSystemHeaderModel")
    assert "updatesNum = Number.isFinite(updateCounts.installable) ? updateCounts.installable : 'N/A'" in source


def test_pb8_versions_render_in_overview_and_host_details() -> None:
    """PB8 telemetry already emitted by the backend must be visible on both surfaces."""
    source = HTML_PATH.read_text(encoding="utf-8")
    for key, label in (("pb8", "PB8"), ("pb8_branch", "PB8 Branch"), ("pb8_github", "PB8 GitHub")):
        assert f"key: '{key}', label: '{label}'" in source
    overview = _extract_function(source, "renderOverviewTable")
    assert "renderOverviewVersionCell(row.pb8, row.pb8_github, row.pb8_runtime_blocked, row.pb8_runtime_reason, row.pb8_wheel_required)" in overview
    assert "branchLabel(row.pb8_branch)" in overview
    assert "renderOverviewGithubCell(row.pb8_github)" in overview

    functions = "\n\n".join(
        _extract_function(source, name)
        for name in (
            "esc",
            "escAttr",
            "branchLabel",
            "getOverviewVersionCore",
            "getOverviewVersionTone",
            "getOverviewGithubTarget",
            "getVersionStatusSub",
            "linuxUpdateCounts",
            "getPb9VersionModel",
            "getSystemHeaderModel",
            "renderSystemHeader",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const store = {{hostname: 'manibot01'}};
        function formatLatency() {{ return null; }}
        function computeUptime() {{ return null; }}
        {functions}
        const status = {{name: 'manibot01', online: true, ssh_online: true}};
        const summary = {{
          name: 'manibot01', pb8: 'v8.1.2 /3.12', pb8_branch: 'master (abcdef0)',
          pb8_github: '❌ v8.1.3 (1234567)', package_status: {{state: 'ok', available: true, upgrades: 0}}
        }};
        const model = getSystemHeaderModel(status, summary, false, null);
        assert.equal(branchLabel(summary.pb8_branch), 'master (abcdef0)');
        assert.equal(branchLabel('<test>'), '&lt;test&gt;');
        assert.equal(model.pb8Ver, 'v8.1.2 /3.12');
        assert.equal(model.pb8Tone, 'error');
        assert.equal(model.pb8Sub, 'master (abcdef0) -> v8.1.3 (1234567)');
        const html = renderSystemHeader(status, summary, false, null);
        assert.match(html, /data-role='pb8-label'>PB8 ⚠/);
        assert.ok(html.includes("data-role='pb8-ver'>v8.1.2 /3.12"));
        assert.ok(html.includes("data-role='pb8-branch'>master (abcdef0) -&gt; v8.1.3 (1234567)"));
        """
    )
    result = run_javascript(["-e", script], cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"


def test_linux_update_counts_open_escaped_package_details() -> None:
    """Overview and host update counts open a safe package urgency report."""

    source = HTML_PATH.read_text(encoding="utf-8")
    overview = _extract_function(source, "renderOverviewTable")
    modal = _extract_function(source, "openPackageUpdatesModal")
    handler = _extract_function(source, "handleVpsManagerAction")

    assert "data-vps-action='package-updates'" in overview
    assert "Security updates available" in modal
    assert "Kernel updates available" in modal
    assert "Package removals planned" in modal
    assert "Routine updates available" in modal
    assert "Deferred by apt" in modal
    assert "Stale cache:" in modal
    assert "esc(item.name || '-')" in modal
    assert "esc(item.candidate_version || '-')" in modal
    assert "openPackageUpdatesModal(host)" in handler
    assert "onclick='openPackageUpdatesModal" not in source

    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("esc", "openPackageUpdatesModal")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const nodes = {{
          alertModalTitle: {{textContent: ''}},
          alertModalBody: {{className: '', innerHTML: '', scrollTop: 0}},
          alertModalBtnRow: {{innerHTML: ''}},
          alertModalOverlay: {{classList: {{add() {{}}}}}}
        }};
        global.document = {{getElementById(id) {{ return nodes[id]; }}}};
        function resetAlertModalWindow() {{}}
        function prepareAlertModalWindow() {{}}
        function formatAgentAge() {{ return '3h'; }}
        function levelTag(tone, label) {{ return '<span>' + esc(label) + '</span>'; }}
        function getPackageStatusForHost() {{ return {{
          state: 'stale', available: true, upgrades: 1, urgency: 'security', age: 10800,
          security_updates: 1, kernel_updates: 0, removal_updates: 0, routine_updates: 0,
          new_installs: 0, removals: 0,
          details_complete: true, classification_complete: true,
          packages: [{{name: '<img src=x onerror=1>', installed_version: '1', candidate_version: '2<script>', source: '<b>security</b>', architecture: 'amd64', security: true, kernel: false, removed: false}}]
        }}; }}
        global.setTimeout = function(fn) {{ fn(); }};
        {functions}
        openPackageUpdatesModal('host<script>');
        assert.equal(nodes.alertModalTitle.textContent, 'Linux Updates — host<script>');
        assert.equal(nodes.alertModalBody.innerHTML.includes('<img src=x'), false);
        assert.equal(nodes.alertModalBody.innerHTML.includes('<script>'), false);
        assert.match(nodes.alertModalBody.innerHTML, /&lt;img src=x onerror=1&gt;/);
        assert.match(nodes.alertModalBody.innerHTML, /Stale cache:/);
        """
    )
    result = run_javascript(["-e", script], cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"


def test_linux_updates_modal_header_close_is_isolated_from_drag_handler() -> None:
    """The header X must close through an explicit handler without starting a drag."""
    source = HTML_PATH.read_text(encoding="utf-8")

    assert "id='alertModalClose'" in source
    assert "const closeButton = document.getElementById('alertModalClose');" in source
    assert "closeButton.addEventListener('pointerdown'" in source
    assert "closeButton.addEventListener('click'" in source
    assert "event.stopPropagation();" in source
    assert ".modal-head .close-btn" in source


def test_vps_manager_page_is_cookie_only() -> None:
    """The browser page must not contain or configure a bearer/session token."""

    source = HTML_PATH.read_text(encoding="utf-8")

    for forbidden in ("%%TOKEN%%", "window.TOKEN", "Authorization", "Bearer", "token: TOKEN", "const TOKEN"):
        assert forbidden not in source
    assert "credentials: 'same-origin'" in source
    assert "new WebSocket(url)" in source
    assert "new LogViewerPanel({" in source
    assert "authenticated: true" in source


def test_manager_renderers_keep_host_and_bot_payloads_out_of_inline_code() -> None:
    """Host and bot XSS payloads must remain escaped delegated-action data."""

    source = HTML_PATH.read_text(encoding="utf-8")
    functions = "\n\n".join(
        _extract_function(source, name)
        for name in ("esc", "escAttr", "_renderServiceRowCells", "renderOverviewTable")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const attack = `bad');globalThis.PWNED=1;//<img src=x onerror=1>`;
        const store = {{ overviewSort: {{field: 'name', dir: 'asc'}}, hostname: attack }};
        const OVERVIEW_COLUMNS = [{{key: 'name', label: 'Name', sortable: false, getValue: r => r.name}}];
        function getSortedOverviewRows(rows) {{ return rows; }}
        function getSelectedOverviewHosts() {{ return []; }}
        function isOverviewColumnVisible() {{ return true; }}
        function normalizeOverviewSort(value) {{ return value; }}
        function renderOverviewTaskSummary() {{ return ''; }}
        function levelTag() {{ return ''; }}
        function _hlLimitCell() {{ return {{ html: '', sig: '' }}; }}
        function agentStateModel() {{ return {{state: 'ok', tone: 'ok'}}; }}
        function _historyMetricBubble() {{ return ''; }}
        function _metricTag(value) {{ return '<span>' + String(value || 0) + '</span>'; }}
        function _cpuTag() {{ return ''; }}
        function _cpuSubline() {{ return ''; }}
        function _memSwapTag() {{ return ''; }}
        function _pnlValueHtml() {{ return ''; }}
        {functions}
        const cells = _renderServiceRowCells({{name: attack, start_time: attack}}, attack, '7');
        assert.equal(cells.name.html.includes('onclick='), false);
        assert.equal(cells.errors_today.html.includes('onclick='), false);
        assert.equal(cells.name.html.includes('<img src=x'), false);
        assert.match(cells.name.html, /data-vps-action='open-bot-log'/);
        assert.match(cells.name.html, /&#39;/);

        const pb8Cells = _renderServiceRowCells({{name: 'pb8_bot'}}, 'pb-host', '8');
        assert.match(cells.name.html, />PB7<[/]span>/);
        assert.match(pb8Cells.name.html, />PB8<[/]span>/);
        const sameNamePb7 = _renderServiceRowCells({{name: 'pb8_bot'}}, 'pb-host', '7');
        assert.match(sameNamePb7.name.html, />PB7<[/]span>/);
        assert.notEqual(sameNamePb7.name.sig, pb8Cells.name.sig);
        assert.match(pb8Cells.name.html, /data-pb-version='8'/);
        assert.match(pb8Cells.cpu.html, /data-cpu-history-bot='8:pb8_bot'/);
        assert.match(pb8Cells.memory_mb.html, /data-history-bot='8:pb8_bot'/);
        assert.match(pb8Cells.swap_mb.html, /data-history-bot='8:pb8_bot'/);
        assert.match(pb8Cells.pnl_today.html, /data-history-bot='8:pb8_bot'/);

        const overview = renderOverviewTable([{{nav: 'vps', hostname: attack, name: attack}}]);
        const body = overview.slice(overview.indexOf('<tbody>'), overview.indexOf('</tbody>'));
        assert.equal(body.includes('onclick='), false);
        assert.equal(body.includes('<img src=x'), false);
        assert.match(body, /data-vps-action='select-vps'/);
        assert.match(body, /&#39;/);
        """
    )
    result = run_javascript(["-e", script], cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"

    assert "${js(selectedHost)}" not in source
    assert "${js(detail.hostname)}" not in source
    assert "openBotLog(${js(host)}" not in source
    assert "fetchBotLogMatches(${js(host)}" not in source
    assert "data-vps-action='toggle-password'" in source
    assert "document.addEventListener('input', handleVpsManagerFieldEvent)" in source


def test_manager_close_4001_permanently_stops_reconnect() -> None:
    """Manager session expiry must clear queued work and never schedule again."""

    source = HTML_PATH.read_text(encoding="utf-8")
    connect = _extract_function(source, "connectWs")
    schedule = _extract_function(source, "scheduleReconnect")

    assert "event.code === 4001" in connect
    assert "store.authExpired = true" in connect
    assert "store.pendingWsMessages = []" in connect
    assert "window.location.replace('/')" in connect
    assert "if (store.authExpired) return" in connect
    assert "if (store.authExpired || store.reconnectTimer) return" in schedule


def test_html_route_requires_auth_without_rendering_session_token() -> None:
    """Keep route authentication server-side and omit the token from HTML."""

    route = next(route for route in api_module.router.routes if getattr(route, "path", "") == "/main_page")
    dependency_calls = [dependency.call for dependency in route.dependant.dependencies]
    assert require_auth in dependency_calls
    request = Request({
        "type": "http",
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/api/vps-manager/main_page",
        "raw_path": b"/api/vps-manager/main_page",
        "query_string": b"",
        "headers": [(b"host", b"testserver")],
        "client": ("127.0.0.1", 1234),
        "server": ("testserver", 80),
    })
    secret = "browser-session-secret-must-not-render"

    response = api_module.get_main_page(request, SimpleNamespace(token=secret))
    html = response.body.decode("utf-8")

    assert secret not in html
    assert "%%TOKEN%%" not in html


def test_websocket_route_retains_cookie_authenticator_and_4001_contract() -> None:
    """VPS Manager WebSockets must keep the shared cookie authenticator."""

    source = inspect.getsource(api_module.ws_vps_manager)
    authenticator_source = inspect.getsource(authenticate_websocket)

    assert "await authenticate_websocket(websocket)" in source
    assert "if session is None:" in source
    assert "4001" in authenticator_source
