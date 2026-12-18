/* Read-only PB8 and older PB9 migration review for Backtest and Optimize. */
;(function () {
  'use strict';
  var generation = 0, controller;
  var DRAFT_KEY = 'pbgui.pb9MigrationNavigation';
  var memoryDraft = '';
  var TARGETS = {
    backtest: {api: '/api/backtest-v9', label: 'backtest', hash: 'configs'},
    optimize: {api: '/api/optimize-v9', label: 'Optimize', hash: 'configs'}
  };

  function readDraft() {
    try { return JSON.parse(sessionStorage.getItem(DRAFT_KEY) || 'null'); }
    catch (error) { console.warn('PB9 migration navigation state is unavailable'); return null; }
  }

  function remember(selection, kind) {
    try {
      // Only non-secret source/navigation references and a numeric field draft.
      // A restored preview always requires a fresh explicit acknowledgement.
      var source = {source_type: selection.source_type, source: selection.source};
      if (selection.source_generation) source.source_generation = selection.source_generation;
      sessionStorage.setItem(DRAFT_KEY, JSON.stringify({path: location.pathname, target: kind,
        selection: source, span: /^[0-9eE+.\-]{0,64}$/.test(memoryDraft) ? memoryDraft : ''}));
    } catch (error) { console.warn('PB9 migration navigation state could not be saved'); }
  }

  function clearDraft() {
    try { sessionStorage.removeItem(DRAFT_KEY); }
    catch (error) { console.warn('PB9 migration navigation state could not be cleared'); }
    memoryDraft = '';
  }

  async function request(target, path, body, signal) {
    var response = await fetch((window.BASE_PREFIX || '') + target.api + '/migrate-v8/' + path, {
      method: 'POST', credentials: 'same-origin', signal: signal,
      headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)
    });
    var data = await response.json();
    if (!response.ok) throw new Error(typeof data.detail === 'string' ? data.detail : 'Migration request failed');
    return data;
  }

  async function convert(selection, button, kind, isCurrent) {
    var target = TARGETS[kind || 'backtest'];
    if (!target) return;
    kind = kind || 'backtest';
    remember(selection, kind);
    var mine = ++generation;
    function stale() {
      if (mine !== generation) return true;
      if (!isCurrent || isCurrent()) return false;
      clearDraft();
      return true;
    }
    if (controller) controller.abort();
    controller = new AbortController();
    var signal = controller.signal;
    if (button) button.disabled = true;
    var sourceLabel = selection.source_generation === 'pb9' ? 'older PB9' : 'PB8';
    window.toast('Preparing official ' + sourceLabel + ' → PB9 migration…', 'info');
    try {
      var preview = await request(target, 'preview', selection, signal);
      if (stale()) return;
      if (preview.status === 'blocked' && (preview.required_decisions || []).includes('realized_loss_memory')) {
        var pendingSpan = window.PBGuiDialogs.prompt({
          title: 'Choose realized-loss memory', label: 'EMA span (minutes)',
          message: 'The active realized-loss gate changes from a rolling window to shared exponential-decay memory. Choose the EMA span explicitly; there is no equivalent conversion from the old window.',
          defaultValue: memoryDraft, confirmText: 'Review memory change', cancelText: 'Cancel'
        });
        var input = document.getElementById('pbgui-dialog-input');
        var saveSpan = function () { if (mine === generation) { memoryDraft = input.value; remember(selection, kind); } };
        if (input) input.addEventListener('input', saveSpan);
        var spanText;
        try { spanText = await pendingSpan; }
        finally { if (input) input.removeEventListener('input', saveSpan); }
        if (stale()) return;
        if (spanText === null) { clearDraft(); return; }
        var span = Number(spanText);
        if (!String(spanText).trim() || !Number.isFinite(span) || span <= 0 || span > 1e9) throw new Error('Enter a positive finite EMA span in minutes');
        var acknowledged = await window.PBGuiDialogs.confirm({
          title: 'Review realized-loss policy change',
          message: 'Use ' + span + ' minutes for shared decaying realized-loss memory and acknowledge the changed loss gate? Re-backtest the converted policy and start a fresh optimization before live use.',
          confirmText: 'Use this memory policy', cancelText: 'Cancel'
        });
        if (stale()) return;
        if (!acknowledged) { clearDraft(); return; }
        selection = Object.assign({}, selection, {migration_options: {
          memory_span_minutes: span, acknowledge_realized_loss_gate_memory_change: true
        }});
        preview = await request(target, 'preview', selection, signal);
        if (stale()) return;
      }
      if (preview.status !== 'ready') throw new Error(preview.message || 'The official converter could not migrate this config');
      var riskReview = preview.report && Array.isArray(preview.report.risk_changes);
      var accepted = await window.PBGuiDialogs.confirm({
        title: 'Review ' + sourceLabel + ' → PB9 migration', wide: true, codeDetail: true,
        message: riskReview
          ? 'This backtest uses the old PB9 risk layout. Review the risk changes and distance settings below. PB9 now sizes unstuck orders differently, so historical results may change. The original stays unchanged. Open an unsaved copy and re-backtest it before use?'
          : 'The official converter proposes the changes below, including inferred policy and metric choices (best-effort mode). Review all changes and warnings. Re-backtest the converted config and start a fresh optimization; old checkpoints cannot cross the formula change. This uses the saved source; unsaved edits are excluded. Open an unsaved PB9 ' + target.label + ' draft?',
        detail: JSON.stringify(preview.report, null, 2), confirmText: 'Open PB9 draft', cancelText: 'Cancel'
      });
      if (stale()) return;
      if (!accepted) { clearDraft(); return; }
      var draft = await request(target, 'accept', {review_id: preview.review_id}, signal);
      if (stale()) return;
      var url = new URL((window.BASE_PREFIX || '') + target.api + '/main_page', window.location.origin);
      url.searchParams.set('opt_draft_id', draft.draft_id);
      url.searchParams.set('draft_name', draft.suggested_name || preview.suggested_name);
      url.hash = target.hash;
      clearDraft();
      window.location.assign(url.href);
    } catch (error) {
      if (!stale() && error.name !== 'AbortError') { clearDraft(); window.toast('PB9 migration: ' + error.message, 'err'); }
    } finally {
      if (button && button.isConnected) button.disabled = false;
    }
  }

  window.reviewPB9BacktestResult = function (path) {
    var requestId = window.rebacktestRequest;
    var selection = window.currentPanel === 'archive' ? window.getSelectedArchiveResults : window.getSelectedResults;
    return convert({source_type: 'result', source_generation: 'pb9', source: path}, null, 'backtest', function () {
      if (requestId !== window.rebacktestRequest) return false;
      var rows = selection();
      return rows.length === 1 && rows[0] === path;
    });
  };

  document.addEventListener('click', function (event) {
    var optimizeButton = event.target.closest('[data-migrate-pb9-optimize]');
    if (optimizeButton) {
      event.stopPropagation();
      var kind = optimizeButton.dataset.migratePb9Optimize;
      var value = kind === 'pareto' ? optimizeButton.dataset.path : optimizeButton.dataset.configName;
      if ((kind === 'config' || kind === 'pareto') && value) {
        var optSelection = {source_type: kind, source: value};
        if (optimizeButton.dataset.sourceGeneration === 'pb9') optSelection.source_generation = 'pb9';
        convert(optSelection, optimizeButton, 'optimize');
      }
      return;
    }
    var button = event.target.closest('[data-migrate-pb9]');
    if (!button) return;
    event.stopPropagation();
    var source = button.dataset.configName;
    if (button.dataset.migratePb9 === 'editor') source = window.editingConfig;
    var selection = {source_type: 'config', source: source};
    if (button.dataset.sourceGeneration === 'pb9') selection.source_generation = 'pb9';
    if (button.dataset.migratePb9 === 'result') {
      var rows = (window._activeResultsCtx || {}).data || [];
      var result = rows[Number(button.dataset.resultIndex)];
      if (!result || result.backtest_version !== 'v8') return;
      selection = {source_type: 'result', source: result.path};
    }
    if (!selection.source || selection.source === '__new__') return;
    convert(selection, button, 'backtest');
  }, true);
  window.addEventListener('pagehide', function () {
    generation++;
    if (controller) controller.abort();
  });
  var restored = readDraft();
  if (restored && restored.path === location.pathname && TARGETS[restored.target]
      && restored.selection && typeof restored.selection.source === 'string') {
    memoryDraft = typeof restored.span === 'string' ? restored.span : '';
    convert(restored.selection, null, restored.target);
  }
})();
