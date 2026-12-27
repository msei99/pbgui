"""Static security and lifecycle contracts for the global AI drawer."""

from javascript_checks import run_javascript

from pathlib import Path
import json

import pytest


ROOT = Path(__file__).resolve().parents[2]
NAV = (ROOT / "frontend" / "pbgui_nav.js").read_text(encoding="utf-8")
DRAWER = (ROOT / "frontend" / "js" / "ai_drawer.js").read_text(encoding="utf-8")
CSS = (ROOT / "frontend" / "css" / "ai_drawer.css").read_text(encoding="utf-8")


@pytest.mark.parametrize('continuation', ['queued', 'running', 'not_started'])
def test_host_failure_is_never_presented_as_success(continuation):
    """Run the real approval handler; continuation scheduling is not action success."""
    _run_host_resolution({'status':'failed', 'action':'vast_host_block',
                          'error':{'message':'Host revision changed'}, 'continuation':{'status':continuation}}, False)


@pytest.mark.parametrize('outcome', ['executed', 'executing', 'unavailable'])
def test_lost_host_approval_uses_only_owned_status_get(outcome):
    """The handler reads proof after response loss, without another approval POST."""
    _run_host_resolution({'status':outcome, 'proposal_status':outcome, 'action':'vast_host_block',
                          'machine_id':7, 'blocked':True, 'current_host_state':{'blocked':False}}, True)


def _run_host_resolution(result, lost):
    """Execute the production function in the browser with bounded fake DOM/API dependencies."""
    function = 'async function resolveProposal' + DRAWER.split('async function resolveProposal', 1)[1].split('\n  async function newConversation', 1)[0]
    script = '''
    const assert = browserAssert;
    const result = RESULT, lost = LOST;
    const requests = [], messages = [], events = [];
    const state = {current:'chat', resolvingProposalIds:new Set()};
    const card = {hidden:false, querySelectorAll:()=>[{disabled:false}]};
    const confirmAction = async()=>true, proposalActionLabel=()=> 'Block host';
    const setStatus = (text,error)=>messages.push({text,error});
    const loadConversation = async()=>{}, reconcileProposals = async()=>{};
    const window = {dispatchEvent:event=>events.push(event)};
    const CustomEvent = function(name, data){return data;};
    async function api(path, options) {
      requests.push({path, method:options?.method || 'GET'});
      if (lost && options?.method === 'POST') throw new Error('Response lost');
      if (result.status === 'unavailable') throw new Error('Read unavailable');
      return result;
    }
    FUNCTION
    (async()=>{
      await resolveProposal({proposal_id:'proposal',payload_digest:'digest',preview:{action:'vast_host_block'}},true,card);
      assert.equal(requests.filter(x=>x.method==='POST').length,1);
      if (lost) {
        assert.equal(requests.length,2);
        assert.equal(requests[1].method,'GET');
        assert.equal(requests[1].path,'/proposals/proposal/host-status?conversation_id=chat');
      }
      const last = messages.at(-1);
      if (lost && result.status==='executed') {
        assert.equal(last.error,false);
        assert.match(last.text,/Machine 7/);
        assert.match(last.text,/not blocked/); // Historical block is not current policy.
        assert.equal(events.length,1);
      } else {
        assert.equal(last.error,true);
        assert.ok(!messages.some(x=>x.text.includes('Approved action completed')));
        assert.equal(events.length,0);
      }
    })().catch(error=>{console.error(error);testResult.exitCode=1;});
    '''.replace('RESULT', json.dumps(result)).replace('LOST', str(lost).lower()).replace('FUNCTION', function)
    completed = run_javascript(['-e', script], cwd=ROOT, text=True, capture_output=True, check=False, timeout=10)
    assert completed.returncode == 0, completed.stderr


def test_nav_lazy_loads_the_versioned_global_ai_drawer() -> None:
    """Every authenticated top-level page should receive one isolated drawer loader."""
    assert 'id="pbgui-ai-btn"' in NAV
    assert "/app/js/ai_drawer.js?v=125" in NAV
    assert "/app/js/ai_usage.js?v=3" in NAV
    assert "/app/js/jev_transfer_preview.js?v=2" in NAV
    assert "jev_preview_id: jevPreviewId || null" in DRAWER
    assert "PBGuiAIUsage.renderOpenRouter(container, usage)" in DRAWER
    assert "/app/css/ai_drawer.css?v=31" in NAV
    assert "/app/js/pbgui_dialogs.js?v=12" in NAV
    loader = NAV.split("function loadAIDrawer", 1)[1].split("var pendingAIAction", 1)[0]
    assert loader.index("pbgui_dialogs.js?v=12") < loader.index("ai_drawer.js?v=125")
    assert "registerPageContext" in NAV
    assert "collectAIContext" in NAV


def test_drawer_confirmation_actions_use_the_shared_dialog() -> None:
    """Rewind, approval, and deletion must not silently stop when a page lacks a dialog global."""
    helper = DRAWER.split("async function confirmAction", 1)[1].split("function build", 1)[0]
    assert "window.PBGuiDialogs.confirm(options)" in helper
    assert "window.PBGuiConfirm(options)" in helper
    for function_name in ("rewindMessage", "resolveProposal", "deleteConversation"):
        function_body = DRAWER.split("async function " + function_name, 1)[1].split("\n  }", 1)[0]
        assert "await confirmAction(" in function_body


def test_drawer_uses_cookie_auth_persistent_history_and_detached_turns() -> None:
    """Navigation must detach polling, not cancel the server-owned turn."""
    assert "credentials: 'same-origin'" in DRAWER
    assert "api('/conversations')" in DRAWER
    assert "'/turns'" in DRAWER
    assert "Refresh free-model availability" not in DRAWER
    assert "navigator.clipboard.writeText" in DRAWER
    assert "'/rewind'" in DRAWER
    rewind = DRAWER.split("async function rewindMessage", 1)[1].split("async function", 1)[0]
    assert rewind.index("state.selectionDirty = true") < rewind.index("await loadConversation(state.current)")
    assert "buildProposalDiff" in DRAWER
    assert "Reasoning summary" in DRAWER
    assert "renderReasoningSummary" in DRAWER
    assert "renderActivityHistory" in DRAWER
    assert "Thinking" not in DRAWER
    assert "pai-change-card" in DRAWER
    assert "changeKind" in DRAWER
    assert "startContextWatch" in DRAWER
    assert "setInterval(refreshLiveContext, 500)" in DRAWER
    assert "collectDisplayContext" in DRAWER
    assert "context.evidence" in DRAWER
    assert "lineCount" in DRAWER
    assert "collectContext({ include_controls: false })" in DRAWER
    assert "var context = collectDisplayContext();" in DRAWER
    assert "checked ? collectContext() : null" in DRAWER
    assert "prepareNewSelection" not in DRAWER
    assert "state.selectionDirty = true;" in DRAWER
    assert "state.selectionDirty = true; rebuildEfforts();" in DRAWER
    assert "if (!state.selectionDirty && !state.savedSelection)" in DRAWER
    assert "await rebuildProviders(providerValue, conversation.model, true)" in DRAWER
    assert "Loading models..." in DRAWER
    assert "Models unavailable" in DRAWER
    assert "state.modelsLoading" in DRAWER
    assert "model: turnModel" in DRAWER
    assert "effort: turnEffort" in DRAWER
    assert "provider: turnProvider" in DRAWER
    assert "api('/preferences')" in DRAWER
    assert "method: 'PUT'" in DRAWER
    assert "pagehide" in DRAWER
    pagehide = DRAWER.split("pagehide", 1)[1]
    assert "/cancel" not in pagehide
    resize = DRAWER.split("function bindComposeResize", 1)[1].split("function collectContext", 1)[0]
    assert "var key = 'pbgui.ai.compose.height'" in resize
    assert "localStorage.setItem(key, String(Math.round(prompt.getBoundingClientRect().height)))" in resize
    assert "localStorage" not in DRAWER.replace(resize, '')
    assert "sessionStorage" not in DRAWER
    assert "Authorization" not in DRAWER
    assert "document.cookie" not in DRAWER
    assert "retryMessages" in DRAWER
    assert "reconcileProposals" in DRAWER
    reconcile = DRAWER.split("async function reconcileProposals", 1)[1].split("function proposalActionLabel", 1)[0]
    assert "if (state.busy) { renderProposals([]); return; }" in reconcile
    assert "conversationId !== state.current || state.busy" in reconcile
    assert "Review changes" in DRAWER
    assert "Review proposed changes" in DRAWER
    assert "window.PBGuiConfirm" in DRAWER
    assert "Proposal integrity is verified before execution." in DRAWER
    assert "pbgui:ai-action-completed" in DRAWER
    assert "pbgui:ai-ui-action" in DRAWER
    assert "/ui-actions/" in DRAWER
    assert "body: JSON.stringify({ context: receipt.context || collectContext(), explorer_result: receipt.explorerResult })" in DRAWER
    assert "Promise.resolve(action.browser_completion).then" in DRAWER
    assert "if (action.browser_error) setStatus" in DRAWER
    assert "pendingPageAction" in DRAWER
    assert "conversation.busy || pendingPageAction" in DRAWER
    assert "tryLocalCommand" in DRAWER
    assert "'/local-action'" in DRAWER
    assert "PBGui completed the action, but could not record it" in DRAWER
    assert "state.resizing" in DRAWER
    assert "pai-resize-shield" in DRAWER
    assert "window.addEventListener('blur', finish)" in DRAWER
    assert "if (!state.resizing && !state.drawerWidthDirty) applyWidth(preferences.drawer_width)" in DRAWER
    assert "drawer_open: drawerOpen == null ? state.open : !!drawerOpen" in DRAWER
    assert "drawer_pinned: state.drawerPinned" in DRAWER
    assert "preferences.drawer_pinned === true" in DRAWER
    assert "drawerPinnedDirty: false" in DRAWER
    assert "if (!state.drawerPinnedDirty) state.drawerPinned = preferences.drawer_pinned === true" in DRAWER
    assert "state.drawerPinnedDirty = true" in DRAWER
    assert "else applyDrawerLayout();\n      notifyLayoutChange();" in DRAWER
    assert "pbgui-ai-drawer-pinned" in DRAWER
    assert "Place AI beside PBGui" in DRAWER
    assert "Overlay AI over PBGui" in DRAWER
    assert "window.innerWidth - 360" in DRAWER
    assert "saveDrawerPreferences(true)" in DRAWER
    assert "saveDrawerPreferences(false)" in DRAWER
    assert "preferences.drawer_open === true" in NAV
    assert "credentials: 'same-origin'" in NAV
    assert "chat.quick_replies" in DRAWER
    assert "renderQuickReplies" in DRAWER
    assert "appendDetectedQuickReplies" not in DRAWER
    assert "preview.kind === 'training_baseline'" in DRAWER
    assert "Jev decides how many to mark" in DRAWER
    assert "Write your own answer…" in DRAWER
    quick_reply = DRAWER.split("function renderQuickReplies", 1)[1].split("function renderMessages", 1)[0]
    assert "sendMessage(value)" in quick_reply
    assert "/ack" not in quick_reply
    assert "proposalReviewText" in DRAWER
    assert "python_analysis" in DRAWER
    assert "proposal.input_data" not in DRAWER
    assert "preview.input_data" in DRAWER
    assert "preview.input_resource" in DRAWER
    assert "appendAnalysisResult" in DRAWER
    assert "Start local PB8 optimizer queue jobs" in DRAWER
    assert "Run normal Vast.ai optimizer" in DRAWER
    assert "exact reviewed PB8 optimizer queue jobs immediately" in DRAWER
    resolve = DRAWER.split("async function resolveProposal", 1)[1].split("async function newConversation", 1)[0]
    assert resolve.index("card.hidden = true") < resolve.index("await api('/proposals/")
    assert "Applying approved action..." in resolve
    assert "card.hidden = false" in resolve
    assert "result.continuation" in DRAWER
    assert "await loadConversation(conversationId)" in DRAWER
    assert "messageSnapshots" in DRAWER
    assert "conversation.busy && !messages.length" in DRAWER
    assert "state.messageSnapshots[id]" in DRAWER
    assert "resolvingProposalIds" in DRAWER
    assert "state.resolvingProposalIds.add(proposalId)" in DRAWER
    assert "state.resolvingProposalIds.has(String(proposal.proposal_id || ''))" in DRAWER
    assert "the AI continuation could not start" in DRAWER


def test_drawer_context_is_structured_and_never_scrapes_the_page() -> None:
    """Page context should use registrations rather than arbitrary DOM or forms."""
    assert "PBGuiAI.collectContext" in DRAWER
    assert "Include page context" in DRAWER
    assert "pai-context-chip" in DRAWER
    for forbidden in ("innerText", "outerHTML", "FormData", "location.href", "querySelectorAll('input"):
        assert forbidden not in DRAWER


def test_drawer_renders_untrusted_values_as_text_and_has_explicit_close() -> None:
    """Provider and context content must use text nodes and explicit drawer controls."""
    assert ".textContent" in DRAWER
    assert "innerHTML" not in DRAWER
    assert "Collapse AI assistant" in DRAWER
    assert "window.confirm" not in DRAWER
    assert "window.alert" not in DRAWER
    assert "buildSupportConnection" not in DRAWER
    assert "Open AI Setup" in DRAWER
    assert "position:fixed" in CSS
    assert "transform:translateX(100%)" in CSS
    assert "@media(max-width:760px)" in CSS
    assert "pai-resize" in CSS
    assert "cursor:ew-resize" in CSS
    assert "width:16px" in CSS
    assert "touch-action:none" in CSS
    assert "html.pbgui-ai-drawer-pinned body" in CSS
    assert ".pai-head .pai-pin" in CSS
    assert ".pai-proposal" in CSS


def test_config_expiry_only_clears_the_current_card():
    """Expiry disables the open review and never affects another chat."""
    function = DRAWER[DRAWER.index('function renderProposals('):DRAWER.index('async function resolveProposal(')]
    script = """
    const state = {open:true, current:'chat', resolvingProposalIds:new Set()};
    let expire, delay, reads = 0, message;
    const setTimeout = (fn, ms) => {expire = fn; delay = ms;};
    const clearTimeout = () => {};
    const reconcileProposals = () => reads++;
    const setStatus = text => message = text;
    const proposalDetail = () => '', proposalActionLabel = () => 'Review';
    const el = (tag, cls, text) => {
      const node = document.createElement(tag);
      node.className = cls;
      node.textContent = text || '';
      return node;
    };
    const root = document.body;
    root.innerHTML = '<div class="pai-proposals"></div><div class="pai-review-overlay" data-proposal-id="p"><div class="pai-review-actions"><button>Approve</button></div></div>';
    FUNCTION
    renderProposals([{proposal_id:'p', conversation_id:'chat', expires_in_seconds:5,
                      preview:{action:'reviewed_config_change'}}]);
    browserAssert.equal(delay, 5100);
    state.current = 'other';
    expire();
    browserAssert.equal(reads, 0);
    browserAssert.equal(root.querySelectorAll('.pai-proposal').length, 1);
    state.current = 'chat';
    expire();
    browserAssert.equal(reads, 1);
    browserAssert.equal(root.querySelectorAll('.pai-proposal, .pai-review-actions button').length, 0);
    browserAssert.equal(message.includes('expired'), true);
    """.replace('FUNCTION', function)
    result = run_javascript(['-e', script], cwd=ROOT, text=True, capture_output=True, check=False, timeout=10)
    assert result.returncode == 0, result.stderr


def test_explorer_drawer_ignores_other_tabs_and_retries_only_the_receipt():
    """A duplicate action or interrupted acknowledgement must never repeat a movie export."""
    functions = DRAWER[DRAWER.index('function acknowledgeHandledUiAction('):DRAWER.index('function renderQuickReplies(')]
    script = """
    const assert = browserAssert;
    const state = {uiActionIds:new Set(), uiActionAcks:new Map()};
    const root = document.createElement('div');
    const sent = [];
    const tab = 'explorer_aaaaaaaaaaaaaaaa_';
    const entity = {kind:'strategy_explorer',name:tab+'2'};
    const current = {page_key:'v9_strategy_explorer',entities:[entity]};
    const collectContext = () => structuredClone(current);
    const api = async (path,options) => {
      sent.push(JSON.parse(options.body));
      if (sent.length === 1) throw new Error('Synthetic connection loss');
    };
    let executions = 0;
    window.addEventListener('pbgui:ai-ui-action', event => {
      executions++;
      event.preventDefault();
      entity.name = tab+'3';
      event.detail.browser_completion = Promise.resolve({ok:true,download_ready:true,bytes:123});
    });
    const action = (id,name) => ({action_id:id, type:'page.perform_action', target:{page_key:'v9_strategy_explorer'},
      payload:{action:'strategy_explorer_movie',entity:{kind:'strategy_explorer',name},arguments:{operation:'export_mp4'}}});
    FUNCTIONS
    (async () => {
      dispatchUiActions('chat',[action('other','explorer_bbbbbbbbbbbbbbbb_2')],true);
      assert.equal(executions,0);
      const run = action('export',tab+'2');
      dispatchUiActions('chat',[run],true);
      dispatchUiActions('chat',[run],true);
      await new Promise(resolve=>setTimeout(resolve,10));
      assert.equal(executions,1);
      assert.equal(sent.length,1);
      assert.equal(sent[0].explorer_result.bytes,123);
      assert.equal(sent[0].context.entities[0].name,tab+'3');
      state.uiActionAcks.get('export').retryAt = 0;
      entity.name = tab+'4';
      dispatchUiActions('chat',[run],true);
      await new Promise(resolve=>setTimeout(resolve,10));
      assert.equal(JSON.stringify(sent[0]),JSON.stringify(sent[1]));
      assert.equal(executions,1);
      dispatchUiActions('chat',[action('late',tab+'3')],true);
      assert.equal(sent[2].explorer_result.error,'stale');
      assert.equal(executions,1);
    })().catch(error=>{console.error(error);testResult.exitCode=1;});
    """.replace("FUNCTIONS", functions)
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False, timeout=15)
    assert completed.returncode == 0, completed.stderr
