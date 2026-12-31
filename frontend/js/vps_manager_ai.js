// Semantic VPS controls. Resolve the current element on every action, never retain a DOM ID.
(function () {
  'use strict';

  const remoteActions = new Set([
    'open-task-logs', 'open-host-logs', 'review-host-key', 'add-cluster-node',
    'initialize-vps', 'delete-vps', 'check-package', 'purge-vps', 'preview-systemd',
    'refresh-settings', 'save-config', 'setup-vps'
  ]);
  const fields = new Set(['install_dir', 'swap', 'firewall_ssh_port', 'firewall_ssh_ips', 'firewall']);
  const rollouts = ['select','check_linux','settings','linux','pbgui','passivbot','pbgui_passivbot','cleanup'];

  function connected() {
    return !!store.ws && store.ws.readyState === WebSocket.OPEN;
  }

  function blocked() {
    return !!document.querySelector('#alertModalOverlay.visible, #pbgui-confirm-ovl.visible, #pbgui-dialog-ovl.visible, #fileBrowserOverlay[style*="display: block"]');
  }

  function currentHost() {
    if (!isMasterContextView() && !isVpsContextView()) return '';
    const detail = store.detail;
    if (!detail || detail.provisional || !detail.status) return null;
    const local = isMasterContextView();
    if (detail.kind !== (local ? 'master' : 'vps') || (!local && detail.hostname !== store.hostname)) return null;
    const rows = aiHostRows().filter(row => local ? row.nav === 'master' : row.nav === 'vps' && row.hostname === store.hostname);
    return rows.length === 1 ? rows[0].hostname : null;
  }

  function available(node) {
    return node && !node.matches(':disabled,[readonly],[aria-disabled=true]') && !node.closest('[hidden],[inert]')
      && node.getClientRects().length && getComputedStyle(node).visibility === 'visible';
  }

  function controls() {
    const host = currentHost();
    const result = new Map();
    if (host === null || !connected()) return result;
    const prefix = (host ? host + '/' : '') + store.view + '/';
    function add(kind, key, node) {
      const name = prefix + key;
      if (!key || name.length > 128 || /[\x00-\x1f]/.test(name)) return;
      const id = kind + ':' + name;
      // Reject ambiguous controls, including stale copies during a redraw.
      result.set(id, result.has(id) ? null : {kind, name, node});
    }
    if (blocked()) {
      // Allow only the public inputs of the import wizard. Its probe, credentials
      // and final confirmation stay in the user's hands.
      for (const field of ['hostname','ip','user','install-dir']) {
        const input = document.getElementById('existing-vps-import-' + field);
        if (available(input) && input.type === 'text') add('vps_field', 'import/' + field, input);
      }
      return result;
    }
    const selector = 'button,input,select,tr[data-branch]';
    for (const root of [document.getElementById('sidebar-actions'), document.getElementById('viewRoot')]) {
      if (!root) continue;
      for (const node of root.querySelectorAll(selector)) {
        const d = node.dataset;
        const action = d.vpsAction;
        if (action === 'open-deploy-file-log' && isDeploysView() && d.deployId && available(node)) {
          add('vps_operation', 'open_log/' + d.deployId + '/' + d.host, node);
          continue;
        }
        if ((d.host || d.vpsHost) && (d.host || d.vpsHost) !== store.hostname) continue;
        if (node.type === 'password' || node.type === 'file' || d.visibilityKey) continue;
        let key = d.aiOp;
        let field = d.aiField;
        if (remoteActions.has(action)) key = action;
        if (action === 'select-view' && d.view) key = 'open_' + d.view;
        if (action === 'password-command' && ['vps-reboot','vps-cleanup'].includes(d.command)) key = d.command;
        if (fields.has(d.vpsField)) field = d.vpsField;
        if (['debug','updateReboot'].includes(d.vpsUiField)) field = d.vpsUiField;
        if (d.vpsLoggingService) field = 'max_mb_' + d.vpsLoggingService;
        if (/-(pbgui|pb8)-branch$/.test(store.view)) {
          if (d.branch) key = 'choose_branch/' + d.branch;
          if (/^(pbgui|pb8)-version-(search|commit|commit-sha)$/.test(node.id)) field = node.id;
          if (/^(pbgui|pb8)-version-(install|more-commits)$/.test(node.id)) key = node.id;
          if (node.closest('.pb8-version-pager') && ['Previous','Next'].includes(node.textContent.trim())) key = node.textContent.trim();
        }
        if (store.view.endsWith('-pb9-versions')) {
          if (['pb9-version-kind','pb9-version-ref'].includes(node.id)) field = node.id;
          if (d.role === 'install' && node.closest('#pb9-versions-panel')) key = 'install_pb9_selection';
        }
        if ((!key && !field) || !available(node)) continue;
        // Bind version installation to the rendered selection, including the
        // pinned commit. A branch change invalidates the previous operation.
        if (key === 'pb8-version-install' || key === 'pbgui-version-install') {
          const repo = key.split('-')[0];
          const branch = document.querySelector('#' + repo + '-version-rows tr.selected');
          const commit = document.getElementById(repo + '-version-commit');
          if (!branch || !commit) continue;
          key += '/' + branch.dataset.branch + '/' + commit.value;
        }
        if (key === 'install_pb9_selection') {
          const kind = document.getElementById('pb9-version-kind').value;
          key += '/' + kind;
          if (kind === 'tag' || kind === 'commit') key += '/' + document.getElementById('pb9-version-ref').value;
        }
        if (key) add('vps_operation', key, node);
        if (field) add('vps_field', field, node);
      }
    }
    return result;
  }

  function changeField(node, value) {
    if (typeof value !== 'string' || /[\x00-\x1f]/.test(value)) return false;
    if (node.type === 'checkbox') {
      if (!['true','false'].includes(value)) return false;
      if (node.checked !== (value === 'true')) node.click();
      return true;
    }
    if (node.tagName === 'SELECT' && !Array.from(node.options).some(o => o.value === value && !o.matches(':disabled'))) return false;
    if (node.maxLength >= 0 && value.length > node.maxLength) return false;
    const old = node.value;
    node.value = value;
    if (node.value !== value || !node.validity.valid) {
      node.value = old;
      return false;
    }
    node.dispatchEvent(new Event('input', {bubbles:true}));
    if (node.isConnected) node.dispatchEvent(new Event('change', {bubbles:true}));
    return true;
  }

  function runControl(name, entity, payload) {
    const item = controls().get(entity.kind + ':' + name);
    if (!item) return false;
    if (entity.kind === 'vps_field') return changeField(item.node, payload.value);
    if (payload.value != null) return false;
    item.node.click();
    return true;
  }

  function rollout(name, entity, payload) {
    if (!connected() || blocked() || store.view !== 'overview' || store.pendingOverviewDeploy ||
        !rollouts.includes(name)) return false;
    let spec;
    try { spec = JSON.parse(payload.value); } catch (_) { return false; }
    if (!spec || !Array.isArray(spec.hosts) || !['parallel','sequential'].includes(spec.mode)
        || Object.keys(spec).some(key => !['hosts','mode','reboot'].includes(key))
        || (name === 'linux' ? typeof spec.reboot !== 'boolean' : 'reboot' in spec)) return false;
    const hosts = spec.hosts;
    const managed = getOverviewSelectableHosts();
    if ((!hosts.length && name !== 'select') || new Set(hosts).size !== hosts.length ||
        hosts.some(host => typeof host !== 'string' || !host || host.trim() !== host ||
          managed.filter(h => h === host).length !== 1)) return false;
    if (name === 'check_linux' && (store.packageCheckHosts || []).length) return false;
    setSelectedOverviewHosts(hosts);
    if (getVpsDeployConfig().mode !== spec.mode) setVpsDeployMode(spec.mode);
    if (name === 'linux' && !!getVpsDeployConfig().reboot_requested !== spec.reboot) setVpsDeployRebootRequested(spec.reboot);
    if (name === 'select') return true;
    if (name === 'check_linux') { checkLinuxUpdates(hosts); return true; }
    const buttons = document.querySelectorAll('#sidebar-actions button[data-ai-rollout]');
    const matches = Array.from(buttons).filter(node => node.dataset.aiRollout === name && available(node));
    if (matches.length !== 1 || JSON.stringify(getSelectedOverviewHosts()) !== JSON.stringify(hosts)) return false;
    matches[0].click();
    return true;
  }

  function taskStatus() {
    const tasks = [];
    function push(host, command, status, run, percent) {
      if (!host || !status || ['none','idle'].includes(status)) return;
      tasks.push({host, command, status, run, percent});
    }
    const host = currentHost();
    const p = host && store.detail.progress;
    if (p) {
      const summary = aiHostRows().find(row => row.nav === 'vps' && row.hostname === host);
      if (isMasterContextView() || !summary?.task_status || summary.task_command !== p.command) {
        push(host, p.command, p.status || p.update_status, p.last_update);
      }
      push(host, 'vps-init', p.init_status, p.last_init);
      push(host, 'vps-setup', p.setup_status, p.last_setup);
    }
    const deployment = isDeploysView() && getLatestVpsLoggingDeployEntry();
    for (const row of deployment ? getDeployProgressRows() : aiHostRows()) {
      const run = deployment ? deployment.id : row.task_run_id;
      if (!deployment && p && row.hostname === host && row.nav === 'master') continue;
      push(row.hostname, row.task_command, row.task_status, run, row.task_progress?.percent);
    }
    return tasks.slice(0, 256);
  }

  let refreshTimedOut = false;
  function refresh() {
    if (!connected()) return false;
    const previous = store.state;
    const detail = store.detail;
    const needDetail = isMasterContextView() || isVpsContextView();
    const start = Date.now();
    send({cmd:'refresh'});
    return new Promise(resolve => {
      function check() {
        const refreshed = store.state !== previous && (!needDetail || detail !== store.detail);
        if (refreshed || !connected() || Date.now() - start >= 5000) {
          refreshTimedOut = !refreshed;
          resolve();
        }
        else setTimeout(check, 100);
      }
      check();
    });
  }

  // All VPS actions, including the original update shortcuts, respect modal ownership.
  for (const action of window.PBGUI_AI_PAGE_ACTIONS) {
    const run = action.run;
    action.run = (...args) => !blocked() && run(...args);
  }
  const base = window.PBGUI_AI_PAGE_CONTEXT;
  window.PBGUI_AI_PAGE_CONTEXT = function () {
    const context = base();
    const logs = [];
    const extra = [{kind:'vps_manager', name:'status'}];
    if (refreshTimedOut) extra.push({kind:'vps_notice',name:'refresh_unconfirmed'});
    if (blocked()) {
      context.entities = [];
      extra.push({kind:'vps_notice', name:document.getElementById('existing-vps-import-hostname')
        ? 'import_form_pending' : 'user_dialog_pending'});
    }
    if (!connected()) extra.push({kind:'vps_notice',name:'disconnected'});
    if (store.view === 'overview' && connected() && !blocked() && !store.pendingOverviewDeploy) {
      for (const name of rollouts) extra.push({kind:'vps_rollout', name});
      extra.push({kind:'vps_mode', name:getVpsDeployConfig().mode});
      for (const name of getSelectedOverviewHosts()) extra.push({kind:'vps_selected', name});
    }
    for (const item of controls().values()) {
      if (!item) continue;
      const {kind,name,node} = item;
      if (name.includes('/open_log/')) {
        logs.push({kind,name});
        continue;
      }
      extra.push({kind,name});
      if (node.type === 'checkbox') extra.push({kind:'vps_setting', name:name + '=' + node.checked});
    }
    // Keep host identities reachable even with a long history of individual log buttons.
    const priority = context.entities.filter(item => ['local_update_target','remote_update_target','vps_local_master'].includes(item.kind));
    context.entities = priority.concat(extra, context.entities.filter(item => !priority.includes(item)), logs);
    context.vps_status = taskStatus();
    return context;
  };

  window.PBGUI_AI_PAGE_ACTIONS.push(
    {id:'vps_execute',entity_kind:'vps_operation',run:runControl},
    {id:'vps_set',entity_kind:'vps_field',run:runControl},
    {id:'vps_rollout',entity_kind:'vps_rollout',run:rollout},
    {id:'vps_refresh',entity_kind:'vps_manager',run:refresh}
  );
})();
