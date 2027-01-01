/* pbgui_nav.js — Shared navigation bar for PBGui standalone FastAPI pages.
 *
 * HOW TO USE IN A NEW STANDALONE PAGE:
 *   1. Add an empty placeholder in your HTML body:        <nav id="topnav"></nav>
 *   2. Near the end of <body>, set config and include this script:
 *        <script>
 *          window.PBGUI_NAV_CONFIG = { subtitle: 'MY PAGE', current: 'page_key' };
 *        </script>
 *        <script src="/app/pbgui_nav.js"></script>
 *   3. The following globals must be set anywhere before this script runs:
 *        API_BASE, PBGUI_VERSION
 *
 * The 'current' value in PBGUI_NAV_CONFIG must match a 'page' key in NAV_GROUPS below.
 * The active nav group is highlighted automatically.
 *
 * Guide button: opens a page-local help overlay when the page exposes
 * `window.PBGUI_HELP_OPENER`; otherwise it navigates to the shared Help page.
 * About button: opens an in-page modal with version info and links.
 */
(function () {
  'use strict';

  var _restartEventSource = null;
  var _restartRetryTimer = null;
  var _restartPollTimer = null;
  var _restartStatus = {};
  var _restartInFlight = false;
  var _restartConfirmPending = false;
  var _aiContextProviders = {};
  var _aiPageActions = {};
  var _aiActionNavigationTarget = '';
  var _aiControlIds = new WeakMap();
  var _aiControlElements = {};
  var _aiControlSequence = 0;

  function aiContextText(value, limit) {
    var text = String(value == null ? '' : value).trim().replace(/[\x00-\x1f\x7f]/g, ' ');
    var cropped = text.slice(0, limit);
    // Keep the existing UTF-16 length bound without splitting a valid emoji.
    if (/[\uD800-\uDBFF]$/.test(cropped) && /[\uDC00-\uDFFF]/.test(text.charAt(limit))) cropped = cropped.slice(0, -1);
    return cropped.replace(/[\uD800-\uDBFF][\uDC00-\uDFFF]|[\uD800-\uDFFF]/g, function (unit) {
      return unit.length === 2 ? unit : '\uFFFD';
    });
  }

  function aiContextSensitiveName(value) {
    return /(^|[._\s-])(password|passwd|secret|token|api[_ -]?key|private[_ -]?key|credential|session|cookie|log|ssh)([._\s-]|$)/i.test(String(value || ''));
  }

  function aiContextEntity(value) {
    if (!value || typeof value !== 'object') return null;
    var entity = {
      kind: aiContextText(value.kind, 128),
      version: aiContextText(value.version, 128),
      name: aiContextText(value.name, 128)
    };
    if (!entity.kind || !entity.name || aiContextSensitiveName(entity.kind)) return null;
    if (entity.kind === 'optimizer_run') {
      var resultId = aiContextText(value.result_id, 200);
      if (/^[A-Za-z0-9_.-]{1,200}$/.test(resultId)) entity.result_id = resultId;
    }
    if (entity.kind === 'backtest_result' && /^(v7|v8|v9)$/.test(entity.version)) {
      var resource = String(value.resource || '');
      if (new RegExp('^pbgui://backtest/' + entity.version + '/[0-9a-f]{32}$').test(resource)) entity.resource = resource;
    }
    return entity;
  }

  function aiContextFocusedField(value) {
    if (!value || typeof value !== 'object') return null;
    var path = aiContextText(value.path, 256);
    var label = aiContextText(value.label, 256);
    if (!path || aiContextSensitiveName(path) || aiContextSensitiveName(label)) return null;
    var field = { path: path };
    if (label) field.label = label;
    var fieldValue = aiContextText(value.value, 256);
    var validation = aiContextText(value.validation, 256);
    if (fieldValue) field.value = fieldValue;
    if (validation) field.validation = validation;
    return field;
  }

  function redactAIEvidenceText(value) {
    return String(value == null ? '' : value)
      .replace(/\x1b\[[0-?]*[ -\/]*[@-~]/g, '')
      .replace(/(["'])(authorization|password|passwd|secret|token|api[_ -]?key|private[_ -]?key|session|cookie)\1(\s*:\s*)"(?:\\.|[^"\\])*"/gi, '$1$2$1$3"[REDACTED]"')
      .replace(/(["'])(authorization|password|passwd|secret|token|api[_ -]?key|private[_ -]?key|session|cookie)\1(\s*:\s*)'(?:\\.|[^'\\])*'/gi, "$1$2$1$3'[REDACTED]'")
      .replace(/(["'])(authorization|password|passwd|secret|token|api[_ -]?key|private[_ -]?key|session|cookie)\1(\s*:\s*)"(?!\[REDACTED\]")[\s\S]*$/gi, '$1$2$1$3"[REDACTED]')
      .replace(/(["'])(authorization|password|passwd|secret|token|api[_ -]?key|private[_ -]?key|session|cookie)\1(\s*:\s*)'(?!\[REDACTED\]')[\s\S]*$/gi, "$1$2$1$3'[REDACTED]")
      .replace(/\b(authorization)\s*[:=]\s*[^\r\n]+/gi, '$1: [REDACTED]')
      .replace(/\b(password|passwd|secret|token|api[_ -]?key|private[_ -]?key|session|cookie)\b(\s*[:=]\s*)[^\s,;]+/gi, '$1$2[REDACTED]')
      .replace(/\b(bearer|basic)\s+[A-Za-z0-9._~+\/=-]{8,}/gi, '$1 [REDACTED]')
      .replace(/([?&](?:token|access_token|api_key|apikey|key|secret|session)=)[^&\s]+/gi, '$1[REDACTED]')
      .replace(/[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]/g, ' ')
      .trim()
      .slice(-12000);
  }

  function aiContextEvidence(value) {
    if (!value || typeof value !== 'object' || value.kind !== 'log_excerpt') return null;
    var title = aiContextText(value.title, 160);
    var content = redactAIEvidenceText(value.content);
    if (!title || !content) return null;
    return { kind: 'log_excerpt', title: title, content: content };
  }

  function aiPageAction(value) {
    if (!value || typeof value !== 'object' || typeof value.run !== 'function') return null;
    var id = aiContextText(value.id, 64);
    var entityKind = aiContextText(value.entity_kind, 128);
    if (!/^[a-z][a-z0-9_.-]{0,63}$/.test(id) || !/^[A-Za-z0-9_.-]{1,128}$/.test(entityKind)) return null;
    return { id: id, entity_kind: entityKind, run: value.run };
  }

  function registerPageAction(registration) {
    var action = aiPageAction(registration);
    if (!action) return function () {};
    var key = action.id + ':' + action.entity_kind;
    _aiPageActions[key] = action;
    return function () { delete _aiPageActions[key]; };
  }

  var _aiActionNavigationStorageKey = 'pbgui.ai.pending-navigation';
  var _aiNavigationReceiptKey = 'pbgui.ai.navigation-receipt';

  function continuePageAction(url, actionId) {
    var normalizedActionId = aiContextText(actionId, 64);
    try {
      var target = new URL(String(url || ''), window.location.href);
      var apiOrigin = _getApiOrigin();
      if (target.origin !== window.location.origin && target.origin !== apiOrigin) return false;
      if (normalizedActionId) {
        try {
          if (window.sessionStorage.getItem(_aiActionNavigationStorageKey) === normalizedActionId) return false;
          window.sessionStorage.setItem(_aiActionNavigationStorageKey, normalizedActionId);
        } catch (_) {}
      }
      target.searchParams.set('pbgui_ai_action', '1');
      if (_aiActionNavigationTarget === target.href) return false;
      _aiActionNavigationTarget = target.href;
      window.location.assign(target.href);
      return true;
    } catch (_) {
      return false;
    }
  }

  function completePageActionNavigation(actionId) {
    var normalizedActionId = aiContextText(actionId, 64);
    if (!normalizedActionId) return;
    try {
      if (window.sessionStorage.getItem(_aiActionNavigationStorageKey) === normalizedActionId) {
        window.sessionStorage.removeItem(_aiActionNavigationStorageKey);
        window.sessionStorage.removeItem(_aiNavigationReceiptKey);
      }
    } catch (_) {}
  }

  function aiControlVisible(element) {
    if (!element || !element.isConnected || element.disabled || element.hidden) return false;
    if (element.closest('#pbgui-ai-drawer,.pbgui-research-card,[aria-hidden="true"]')) return false;
    var style = window.getComputedStyle(element);
    if (!style || style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity) === 0) return false;
    var rect = element.getBoundingClientRect();
    return rect.width > 0 && rect.height > 0;
  }

  function aiControlSensitive(element, label) {
    if (element.closest('[data-view="voice"]')) return true;
    var type = String(element.type || '').toLowerCase();
    if (type === 'password' || type === 'file') return true;
    var identity = [element.id, element.name, element.autocomplete, label].join(' ');
    if (/password|passwd|secret|token|api[_ -]?key|private[_ -]?key|credential|session|cookie/i.test(identity)) return true;
    if (cfg().current === 'system_vps_manager_fastapi' &&
        (element.closest('#alertModalOverlay,#fileBrowserOverlay') ||
         (element.closest('#main,#sidebar') && document.querySelector('#alertModalOverlay.visible,#pbgui-dialog-ovl.visible,#pbgui-confirm-ovl.visible')) ||
         element.matches('[data-ai-rollout],[data-ai-update],[data-ai-op],[data-vps-action="toggle-password"]'))) return true;
    if (element.closest('#pbgui-dialog-ovl,#pbgui-confirm-ovl,#confirm-ovl,#del-dash-dialog,.backup-confirm-overlay')) return true;
    var dialog = element.closest('[role="dialog"],[aria-modal="true"]');
    if (!dialog) return false;
    var dialogIdentity = [dialog.id, dialog.className, aiControlContext(element), dialog.getAttribute('aria-labelledby')].join(' ');
    return /confirm|delete|remove|rollback|join|repair|migrate|apply|authority|host[_ -]?key|sudo/i.test(dialogIdentity);
  }

  function aiSelectOptionAvailable(option) {
    return !!option && !option.disabled && !option.hidden
      && !(option.parentElement && option.parentElement.tagName === 'OPTGROUP' && option.parentElement.disabled);
  }

  function aiControlLabel(element) {
    var label = element.getAttribute('aria-label') || element.getAttribute('title') || '';
    if (!label && element.labels && element.labels.length) label = element.labels[0].textContent;
    if (!label && element.tagName === 'INPUT') {
      var buttonType = ['button', 'submit', 'reset'].indexOf(String(element.type || '').toLowerCase()) >= 0;
      label = (buttonType ? element.value : element.placeholder) || element.name || element.id || '';
    }
    if (!label && (element.tagName === 'TEXTAREA' || element.tagName === 'SELECT' || element.isContentEditable)) {
      label = element.placeholder || element.name || element.id || element.tagName;
    }
    if (!label && element.matches('.sb-section[data-panel]')) {
      var navigationLabel = element.cloneNode(true);
      navigationLabel.querySelectorAll('.sb-count').forEach(function (counter) { counter.remove(); });
      label = navigationLabel.textContent;
    }
    if (!label) label = element.textContent || element.name || element.id || element.tagName;
    return aiContextText(label, 160).replace(/\s+/g, ' ');
  }

  function aiControlContext(element) {
    var shell = element.closest('[role="dialog"],[aria-modal="true"],.modal.open,.visible');
    if (!shell || shell.id === 'pbgui-ai-drawer') return '';
    var heading = shell.querySelector('h1,h2,h3,[id$="-title"],.modal-title,.floating-preview-title');
    return aiContextText(heading ? heading.textContent : shell.id, 160).replace(/\s+/g, ' ');
  }

  function aiEntityLimit(page, section) {
    if (page === 'system_vps_manager_fastapi') return 256;
    return /^v[789]_optimize$/.test(page) && section === 'results' ? 256 : 8;
  }

  function aiControlPageIdentity() {
    var state = { page_key: String(cfg().current || ''), sections: [], entities: [] };
    Object.keys(_aiContextProviders).sort().forEach(function (id) {
      try {
        var value = _aiContextProviders[id]();
        if (!value || typeof value !== 'object') return;
        if (value.section) state.sections.push(aiContextText(value.section, 128));
        (Array.isArray(value.entities) ? value.entities : []).slice(0, aiEntityLimit(state.page_key, value.section)).forEach(function (entity) {
          var projected = aiContextEntity(entity);
          if (projected) state.entities.push(projected);
        });
      } catch (_) {}
    });
    return JSON.stringify(state);
  }

  function aiControlResourceIdentity(element) {
    var scope = element.closest('[data-id],[data-key],[data-name],[data-user],[data-config],tr,li');
    if (!scope) return '';
    var attributes = ['data-id', 'data-key', 'data-name', 'data-user', 'data-config'].map(function (name) {
      return scope.hasAttribute(name) ? name + '=' + String(scope.getAttribute(name) || '') : '';
    }).filter(Boolean);
    if (attributes.length) return attributes.join('|');
    var label = scope.matches('tr') ? scope.querySelector('th,td') : scope;
    return aiContextText(label ? label.textContent : '', 160).replace(/\s+/g, ' ');
  }

  function aiControlStateIdentity(element) {
    var type = String(element.type || '').toLowerCase();
    var value = '';
    if (element.tagName === 'SELECT' || element.tagName === 'TEXTAREA' || element.isContentEditable) {
      value = element.isContentEditable ? element.textContent : element.value;
    } else if (element.tagName === 'INPUT' && ['button', 'submit', 'reset'].indexOf(type) < 0) {
      value = element.value;
    }
    return JSON.stringify({
      disabled: !!element.disabled,
      checked: !!element.checked,
      value: String(value == null ? '' : value),
      resource: aiControlResourceIdentity(element)
    });
  }

  function aiControlId(element, identity) {
    var entry = _aiControlIds.get(element);
    if (!entry || entry.identity !== identity) {
      _aiControlSequence += 1;
      entry = { id: 'control_' + _aiControlSequence, identity: identity };
      _aiControlIds.set(element, entry);
    }
    return entry.id;
  }

  function aiControlDescriptor(element, pageIdentity) {
    var tag = String(element.tagName || '').toLowerCase();
    var type = String(element.type || '').toLowerCase();
    var role = String(element.getAttribute('role') || '').toLowerCase();
    var style = window.getComputedStyle(element);
    var explicitAction = element.hasAttribute('onclick')
      || typeof element.onclick === 'function'
      || element.hasAttribute('data-action')
      || (style && style.cursor === 'pointer')
      || (Number.isInteger(element.tabIndex) && element.tabIndex >= 0 && !['input', 'select', 'textarea'].includes(tag));
    var operations = [];
    if (tag === 'button' || tag === 'a' || role === 'button' || explicitAction || ['button', 'submit', 'reset', 'checkbox', 'radio'].indexOf(type) >= 0) {
      operations.push('activate');
    }
    if (tag === 'select' || tag === 'textarea' || element.isContentEditable || (tag === 'input' && operations.indexOf('activate') < 0)) {
      operations.push('set_value');
    }
    if (!operations.length) return null;
    if (tag === 'a') {
      try {
        if (new URL(element.href, window.location.href).origin !== window.location.origin) return null;
      } catch (_) { return null; }
    }
    var label = aiControlLabel(element);
    if (!label || aiControlSensitive(element, label)) return null;
    var descriptor = {
      role: tag === 'input' ? (type || 'input') : (role || tag),
      label: label,
      operations: operations
    };
    var visibleText = aiContextText(element.textContent || '', 160).replace(/\s+/g, ' ');
    var tooltip = aiContextText(element.getAttribute('title') || '', 160);
    if (!aiControlSensitive(element, visibleText + ' ' + tooltip)) {
      if (visibleText) descriptor.visible_text = visibleText;
      if (tooltip) descriptor.tooltip = tooltip;
    }
    if (element.hasAttribute('data-host-block-toggle')) {
      descriptor.operations = [];
      descriptor.requires_proposal = true;
    }
    var controlContext = aiControlContext(element);
    if (controlContext) descriptor.context = controlContext;
    descriptor.name = controlContext ? controlContext + ' :: ' + label : label;
    if (tag === 'select') {
      descriptor.options = Array.from(element.options).filter(aiSelectOptionAvailable).slice(0, 128).map(function (option) {
        return { value: aiContextText(option.value, 160), label: aiContextText(option.textContent, 160) };
      }).filter(function (option) { return !!option.label; });
    }
    if (element.matches('.sb-section[data-panel],.nav-item[data-page],.nav-group-btn')) {
      // Navigation does not act on the selected config. Background list changes
      // must not invalidate a menu/section control already supplied to the AI.
      pageIdentity = JSON.stringify({page_key: String(cfg().current || ''),
        navigation: element.getAttribute('data-panel') || element.getAttribute('data-page') || element.id || descriptor.name});
    }
    descriptor.id = aiControlId(element, JSON.stringify([
      pageIdentity,
      descriptor.role,
      descriptor.name,
      descriptor.operations,
      descriptor.options || [],
      aiControlStateIdentity(element)
    ]));
    return descriptor;
  }

  function collectAIControls() {
    _aiControlElements = {};
    var candidates = [];
    var pageIdentity = aiControlPageIdentity();
    var selector = 'body *';
    Array.from(document.querySelectorAll(selector)).forEach(function (element, index) {
      if (!aiControlVisible(element)) return;
      var descriptor = aiControlDescriptor(element, pageIdentity);
      if (!descriptor) return;
      candidates.push({ element: element, descriptor: descriptor, index: index, priority: descriptor.context ? 0 : 1 });
    });
    candidates.sort(function (left, right) { return left.priority - right.priority || left.index - right.index; });
    var selected = candidates.slice(0, 2048);
    return selected.map(function (candidate) {
      _aiControlElements[candidate.descriptor.id] = { element: candidate.element, descriptor: candidate.descriptor };
      return candidate.descriptor;
    });
  }

  function resolveAIControl(controlId, operation) {
    collectAIControls();
    var entry = _aiControlElements[String(controlId || '')];
    if (entry && entry.element.hasAttribute('data-host-block-toggle')) throw new Error('Use propose_vast_host_block for an explicit block or unblock');
    if (!entry || entry.descriptor.operations.indexOf(operation) < 0) throw new Error('PBGui control is no longer available');
    return entry.element;
  }

  function resolveAIControlByName(controlName, operation) {
    var requested = String(controlName || '').trim().toLowerCase();
    if (!requested) throw new Error('PBGui control name is required');
    collectAIControls();
    var matches = Object.keys(_aiControlElements).map(function (id) {
      return _aiControlElements[id];
    }).filter(function (entry) {
      var descriptor = entry.descriptor;
      return descriptor.operations.indexOf(operation) >= 0
        && (descriptor.name.toLowerCase() === requested || descriptor.label.toLowerCase() === requested);
    });
    if (matches.length !== 1) throw new Error(matches.length ? 'PBGui control name is ambiguous' : 'PBGui control is not available');
    if (matches[0].element.hasAttribute('data-host-block-toggle')) throw new Error('Use propose_vast_host_block for an explicit block or unblock');
    return matches[0].element;
  }

  function exposeAINavigationControl(controlName) {
    // Only registered top-menu destinations may be revealed by a canonical label.
    // Hidden buttons, dialogs and mutations remain unavailable to the generic action.
    var requested = String(controlName || '').trim().toLowerCase();
    var matches = Array.from(document.querySelectorAll('#topnav .nav-item[data-page]')).filter(function (item) {
      return !!FASTAPI_PAGES[item.getAttribute('data-page')]
        && aiControlLabel(item).toLowerCase() === requested;
    });
    if (matches.length !== 1) return false;
    var item = matches[0], group = item.closest('.nav-group');
    var opener = group && group.querySelector('.nav-group-btn');
    if (!opener || !aiControlVisible(opener)) return false;
    if (!aiControlVisible(item)) opener.click();
    return aiControlVisible(item);
  }

  registerPageAction({
    id: 'activate',
    entity_kind: 'ui_control',
    run: function(controlId) {
      resolveAIControl(controlId, 'activate').click();
    }
  });
  registerPageAction({
    id: 'activate_by_label',
    entity_kind: 'ui_control_label',
    run: function(controlName) {
      resolveAIControlByName(controlName, 'activate').click();
    }
  });
  registerPageAction({
    id: 'set_value_by_label',
    entity_kind: 'ui_control_label',
    run: function(controlName, entity, payload) {
      var element = resolveAIControlByName(controlName, 'set_value');
      var value = String((payload || {}).value == null ? '' : payload.value);
      if (element.tagName === 'SELECT' && !Array.from(element.options).some(function (option) {
        return option.value === value && aiSelectOptionAvailable(option);
      })) {
        throw new Error('PBGui select option is no longer available');
      }
      if (element.isContentEditable) element.textContent = value;
      else element.value = value;
      element.dispatchEvent(new Event('input', { bubbles: true }));
      element.dispatchEvent(new Event('change', { bubbles: true }));
    }
  });

  function collectAIPages() {
    var seen = {};
    var pages = [];
    (NAV_GROUPS || []).forEach(function (group) {
      (group.items || []).forEach(function (item) {
        var key = String(item.page || '');
        if (!key || seen[key] || !FASTAPI_PAGES[key]) return;
        seen[key] = true;
        pages.push({ key: key, title: aiContextText(item.label, 128) });
      });
    });
    return pages;
  }
  registerPageAction({
    id: 'set_value',
    entity_kind: 'ui_control',
    run: function(controlId, entity, payload) {
      var element = resolveAIControl(controlId, 'set_value');
      var value = String((payload || {}).value == null ? '' : payload.value);
      if (element.tagName === 'SELECT' && !Array.from(element.options).some(function (option) {
        return option.value === value && aiSelectOptionAvailable(option);
      })) {
        throw new Error('PBGui select option is no longer available');
      }
      if (element.isContentEditable) element.textContent = value;
      else element.value = value;
      element.dispatchEvent(new Event('input', { bubbles: true }));
      element.dispatchEvent(new Event('change', { bubbles: true }));
    }
  });

  function aiContextResultFilters(value) {
    if (!value || !value.state || !Array.isArray(value.state.metrics) || value.state.metrics.length > 8 ||
        !Number.isSafeInteger(value.loaded) || value.loaded < 0 || !Number.isSafeInteger(value.matched) ||
        value.matched < 0 || value.matched > value.loaded || typeof value.loading !== 'boolean' ||
        !['v7','v8','v9','both'].includes(value.version)) return null;
    var state = value.state;
    if (state.coins !== undefined && !window.PBGuiResultFilters?.validCoins(state.coins)) return null;
    if (!['all','selected','liquidated'].includes(state.show) ||
        !['all','24h','2d','7d','custom'].includes(state.period) ||
        !['all','training','holdout','full','other'].includes(state.scope)) return null;
    if (['from','to'].some(function(key) {return typeof state[key] !== 'string' || state[key] !== '' && !/^\d{4}-\d{2}-\d{2}$/.test(state[key]);})) return null;
    if (state.metrics.some(function(rule) {
      return !rule || typeof rule.metric !== 'string' || !/^[a-z][a-z0-9_]{0,63}$/.test(rule.metric) ||
        !['>','>=','<','<='].includes(rule.op) || typeof rule.value !== 'string' || rule.value.length > 64 ||
        rule.value !== '' && !Number.isFinite(Number(rule.value));
    })) return null;
    if (['error','config','name'].some(function(key) {return typeof value[key] !== 'string' || value[key].length > 128 || /[\x00-\x1f]/.test(value[key]);})) return null;
    const counts = {};
    for (const key of ['selected', 'liquidated', 'selected_liquidated']) {
      if (!Number.isSafeInteger(value[key]) || value[key] < 0 || value[key] > value.matched) return null;
      counts[key] = value[key];
    }
    return {...counts, state:{coins:(state.coins || []).slice(), period:state.period, scope:state.scope, show:state.show, from:state.from, to:state.to,
      metrics:state.metrics.map(function(rule) {return {metric:rule.metric,op:rule.op,value:rule.value};})},
      matched:value.matched,loaded:value.loaded,loading:value.loading,error:value.error,
      config:value.config,name:value.name,version:value.version};
  }

  function collectAIContext(options) {
    options = options || {};
    var c = cfg();
    var controls = options.include_controls === false ? [] : collectAIControls();
    var context = {
      schema_version: 1,
      page_key: String(c.current || '').slice(0, 128),
      title: String(c.subtitle || '').slice(0, 128),
      guide_topic: String(GUIDE_TOPICS[c.current] || '').slice(0, 128),
      pages: collectAIPages(),
      entities: [],
      evidence: [],
      actions: Object.keys(_aiPageActions).sort().slice(0, 16).map(function (key) {
        return { id: _aiPageActions[key].id, entity_kind: _aiPageActions[key].entity_kind };
      }),
      controls: controls
    };
    Object.keys(_aiContextProviders).sort().forEach(function (id) {
      try {
        var value = _aiContextProviders[id]();
        if (!value || typeof value !== 'object') return;
        if (value.section && !context.section) context.section = aiContextText(value.section, 128);
        if (context.page_key === 'system_vps_manager_fastapi' && Array.isArray(value.vps_status)) {
          context.vps_status = value.vps_status.slice(0, 256).map(function (task) {
            return {
              host: aiContextText(task.host, 128), command: aiContextText(task.command, 64),
              status: aiContextText(task.status, 32), run: aiContextText(task.run, 64),
              percent: Number.isFinite(task.percent) ? Math.max(0, Math.min(100, Math.round(task.percent))) : null
            };
          });
        }
        if (value.current_cloud_job && !context.current_cloud_job
            && /^[0-9a-f]{32}$/.test(String(value.current_cloud_job.job_id || ''))) {
          context.current_cloud_job = {job_id: value.current_cloud_job.job_id};
          var target = value.current_cloud_job;
          if (/^[0-9a-f]{32}$/.test(String(target.lease_id || ''))) context.current_cloud_job.lease_id = target.lease_id;
          if (Number.isSafeInteger(target.machine_id) && target.machine_id > 0) context.current_cloud_job.machine_id = target.machine_id;
          if (typeof target.blocked === 'boolean' || target.blocked === null) context.current_cloud_job.blocked = target.blocked;
          if (Number.isSafeInteger(target.host_block_revision) && target.host_block_revision >= 0) context.current_cloud_job.host_block_revision = target.host_block_revision;
        }
        if (value.result_filters && !context.result_filters) {
          var filters = aiContextResultFilters(value.result_filters);
          if (filters) context.result_filters = filters;
        }
        if (Array.isArray(value.entities)) {
          var limit = aiEntityLimit(context.page_key, context.section);
          if (limit > 8 && context.page_key !== 'system_vps_manager_fastapi') context.selected_optimizer_run_count = value.entities.length;
          value.entities.slice(0, limit).forEach(function (entity) {
            var projected = aiContextEntity(entity);
            if (projected) context.entities.push(projected);
          });
        }
        if (Array.isArray(value.evidence)) {
          value.evidence.slice(0, 2).forEach(function (item) {
            var projectedEvidence = aiContextEvidence(item);
            if (projectedEvidence) context.evidence.push(projectedEvidence);
          });
        }
        if (value.focused_field && !context.focused_field) context.focused_field = aiContextFocusedField(value.focused_field);
      } catch (_) {}
    });
    context.entities = context.entities.slice(0, aiEntityLimit(context.page_key, context.section));
    // Match the backend's compact UTF-8 JSON budget. Counting JS characters
    // underestimates Unicode, while ASCII-escaped JSON overestimates it.
    var encoder = new TextEncoder();
    var byteLimit = 256 * 1024;
    var candidates = context.controls;
    context.controls = [];
    var byteSize = encoder.encode(JSON.stringify(context)).byteLength;
    for (var index = 0; index < candidates.length; index += 1) {
      var controlBytes = encoder.encode(JSON.stringify(candidates[index])).byteLength
        + (context.controls.length ? 1 : 0);
      if (byteSize + controlBytes > byteLimit) break;
      context.controls.push(candidates[index]);
      byteSize += controlBytes;
    }
    while (context.evidence.length && byteSize > byteLimit) {
      context.evidence.shift();
      byteSize = encoder.encode(JSON.stringify(context)).byteLength;
    }
    return context;
  }

  window.PBGuiAI = window.PBGuiAI || {};
  window.PBGuiAI.pendingMigrationCompare = function (id, value) {
    if (!/^[a-f0-9]{32}$/.test(id)) return null;
    const key = 'pbgui.ai.migration-compare:' + id;
    try {
      if (value === null) window.sessionStorage.removeItem(key);
      else if (value) window.sessionStorage.setItem(key, JSON.stringify(value));
      else return JSON.parse(window.sessionStorage.getItem(key) || 'null');
    } catch (_) { return null; }
  };

  function navigateBacktestCompare(event, request) {
    var version = (request.target || {}).version;
    if (!['v7','v8','v9'].includes(version)) return;
    var page = version + '_backtest';
    if (cfg().current === page || request.target.page_key !== page || event.defaultPrevented) return;
    try {
      window.sessionStorage.setItem('pbgui.ai.compare-chat', request.conversationId);
      request.browser_navigation = continuePageAction(_getAppBase() + FASTAPI_PAGES[page] + '?panel=results', request.action_id);
      if (request.browser_navigation) event.preventDefault();
      else {
        window.sessionStorage.removeItem('pbgui.ai.compare-chat');
        request.browser_error = new Error('Could not navigate to Results Compare.');
      }
    } catch (error) { request.browser_error = error; }
  }

  window.PBGuiAI.openQueuedBacktestCompare = function (result) {
    if (!result || result.action !== 'queue_backtests' || result.compare_after_completion !== true) return false;
    if (result.compare_handoff_started === true) return true;
    var queued = Array.isArray(result.queued) ? result.queued : [];
    var filenames = queued.map(function (item) { return String((item || {}).filename || ''); }).filter(function (value) {
      return /^[A-Za-z0-9_.-]{1,128}$/.test(value);
    });
    filenames = Array.from(new Set(filenames));
    var native = result.version === 'v9';
    var batch = native && ['pareto', 'result_rerun'].includes(result.kind);
    if (native && !batch && !/^pbgui:\/\/backtest\/v9\/[a-f0-9]{32}$/.test(result.source_resource || '')) return false;
    if (filenames.length < (native && !batch ? 1 : 2) || filenames.length > 1000) return false;
    var request = {
      version: native ? 'v9' : 'v8',
      kind: batch ? result.kind : undefined,
      source_resource: native && !batch ? result.source_resource : undefined,
      proposal_id: String(result.proposal_id || ''),
      filenames: filenames,
      created_at: Date.now()
    };
    try {
      window.sessionStorage.setItem('pbgui:ai:backtest_compare:v1' + (native ? ':v9' : ''), JSON.stringify(request));
    } catch (_error) {
      return false;
    }
    result.compare_handoff_started = true;
    var destination = native ? 'v9_backtest' : 'v8_backtest';
    if (String(cfg().current || '') === destination) {
      window.dispatchEvent(new CustomEvent('pbgui:ai-backtest-compare-request', { detail: request }));
      return true;
    }
    var route = FASTAPI_PAGES[destination];
    if (!route) return false;
    window.location.assign(_getAppBase() + route + '?panel=queue');
    return true;
  };
  window.PBGuiAI.registerPageContext = function (registration) {
    if (!registration || typeof registration.id !== 'string' || typeof registration.getContext !== 'function') return function () {};
    var id = registration.id.slice(0, 64);
    _aiContextProviders[id] = registration.getContext;
    return function () { delete _aiContextProviders[id]; };
  };
  window.PBGuiAI.registerPageAction = registerPageAction;
  window.PBGuiAI.continuePageAction = continuePageAction;
  window.PBGuiAI.completePageActionNavigation = completePageActionNavigation;
  window.PBGuiAI.collectContext = collectAIContext;
  window.PBGuiAI.focusedField = function (allowlist) {
    var active = document.activeElement;
    var descriptor = active && allowlist && allowlist[active.id];
    if (!descriptor || active.type === 'password') return null;
    return aiContextFocusedField({
      path: descriptor.path,
      label: descriptor.label,
      value: active.value,
      validation: descriptor.validation
    });
  };
  if (typeof window.PBGUI_AI_PAGE_CONTEXT === 'function') {
    window.PBGuiAI.registerPageContext({ id: 'productive-page', getContext: window.PBGUI_AI_PAGE_CONTEXT });
  }
  (Array.isArray(window.PBGUI_AI_PAGE_ACTIONS) ? window.PBGUI_AI_PAGE_ACTIONS : []).forEach(registerPageAction);
  window.addEventListener('pbgui:ai-ui-action', function (event) {
    var request = event && event.detail && typeof event.detail === 'object' ? event.detail : {};
    if (request.type === 'backtest.compare_results') return navigateBacktestCompare(event, request);
    if (request.type !== 'page.perform_action') return;
    var target = request.target && typeof request.target === 'object' ? request.target : {};
    var payload = request.payload && typeof request.payload === 'object' ? request.payload : {};
    var entity = payload.entity && typeof payload.entity === 'object' ? payload.entity : {};
    // A menu navigation is completed on its destination, not in the departing DOM.
    try {
      var receipt = JSON.parse(window.sessionStorage.getItem(_aiNavigationReceiptKey) || 'null');
      if (receipt && receipt.action_id === request.action_id && receipt.page_key === String(cfg().current || '') &&
          window.sessionStorage.getItem(_aiActionNavigationStorageKey) === request.action_id) {
        event.preventDefault();
        return;
      }
    } catch (_) {}
    if (String(target.page_key || '') !== String(cfg().current || '')) {
      var route = FASTAPI_PAGES[String(target.page_key || '')];
      if (route) route = _appPath(route);
      if (route && !continuePageAction(_getApiOrigin() + route, request.action_id)) {
        event.preventDefault();
      }
      return;
    }
    var key = String(payload.action || '') + ':' + String(entity.kind || '');
    var registration = _aiPageActions[key];
    if (!registration) return;
    var context = collectAIContext();
    if (entity.kind === 'ui_control_label' && payload.action === 'activate_by_label') {
      var requestedLabel = String(entity.name || '').trim().toLowerCase();
      var alreadyVisible = context.controls.some(function (control) {
        return control.operations.indexOf('activate') >= 0
          && (control.name.toLowerCase() === requestedLabel || control.label.toLowerCase() === requestedLabel);
      });
      if (!alreadyVisible && exposeAINavigationControl(entity.name)) context = collectAIContext();
    }
    var exposed = entity.kind === 'ui_control'
      ? context.controls.some(function (control) {
          return control.id === entity.name && control.operations.indexOf(payload.action) >= 0;
        })
      : entity.kind === 'ui_control_label'
      ? context.controls.some(function (control) {
          var requiredOperation = payload.action === 'activate_by_label' ? 'activate' : 'set_value';
          return (control.name === entity.name || control.label === entity.name)
            && control.operations.indexOf(requiredOperation) >= 0;
        })
      : entity.kind === 'backtest_results' && entity.name === 'results'
      ? context.section === 'results' && !!context.result_filters
      : context.entities.some(function (item) {
          return item.kind === entity.kind && item.name === entity.name;
        });
    if (!exposed) return;
    try {
      if (entity.kind === 'ui_control' && payload.action === 'activate' ||
          entity.kind === 'ui_control_label' && payload.action === 'activate_by_label') {
        var control = entity.kind === 'ui_control'
          ? resolveAIControl(entity.name, 'activate') : resolveAIControlByName(entity.name, 'activate');
        var destination = control.matches('.nav-item[data-page]') ? control.getAttribute('data-page') : '';
        if (destination && FASTAPI_PAGES[destination]) {
          window.sessionStorage.setItem(_aiNavigationReceiptKey, JSON.stringify({action_id: request.action_id, page_key: destination}));
          request.browser_navigation = true;
          event.preventDefault();
          continuePageAction(_getAppBase() + FASTAPI_PAGES[destination], request.action_id);
          return;
        }
      }
      var result = registration.run(entity.name, entity, payload);
      if (result === false) return;
      if (result && typeof result.then === 'function') request.browser_completion = Promise.resolve(result);
      event.preventDefault();
    } catch (error) {
      request.browser_error = error;
      console.error('PBGui page action failed:', error);
    }
  });

  function executeLocalPageAction(actionId, entity) {
    var registration = _aiPageActions[actionId + ':' + entity.kind];
    if (!registration) return false;
    return registration.run(entity.name, entity, { action: actionId, entity: entity }) !== false;
  }

  function tryLocalCommand(message) {
    var text = String(message || '').trim().toLowerCase();
    if (!text) return { handled: false };
    var context = collectAIContext();
    var logIntent = /\blog(?:fenster| window| panel)?\b/.test(text);
    // Only complete, unambiguous UI commands may bypass the model. OHLC questions
    // contain "open"/"close" too and must retain their full analytical meaning.
    var showIntent = /^(?:(?:please|bitte)\s+)?(?:open|show|zeig(?:e)?|oeffne|öffne)\s+(?:(?:me|mir)\s+)?(?:(?:the|this|that|das|dieses)\s+)?log(?:fenster| window| panel)?(?:\s+(?:please|bitte))?[.!]?$/.test(text);
    if (logIntent && showIntent) {
      var logKinds = context.actions.filter(function (action) { return action.id === 'show_log'; }).map(function (action) { return action.entity_kind; });
      var logEntities = context.entities.filter(function (entity) { return logKinds.indexOf(entity.kind) >= 0; });
      if (logEntities.length === 1 && executeLocalPageAction('show_log', logEntities[0])) {
        return { handled: true, message: 'PBGui opened the requested log.' };
      }
    }
    var closeIntent = /^(?:(?:please|bitte)\s+)?(?:close|hide|schlie(?:ss|ß)(?:e|en)?|zumachen)(?:\s+(?:(?:the|this|that|das|dieses|den|die)\s+)?(?:log(?:fenster| window| panel)?|window|panel|chart|dialog|popup|overlay|fenster|it|this|that))?(?:\s+(?:please|bitte))?[.!]?$/.test(text);
    if (closeIntent) {
      var closeControls = context.controls.filter(function (control) {
        if (control.operations.indexOf('activate') < 0) return false;
        var label = control.label.toLowerCase();
        return /close|schlie|×|✕|^x$/.test(label);
      });
      if (logIntent) {
        var logCloseControls = closeControls.filter(function (control) {
          return /log/.test((control.context || '').toLowerCase() + ' ' + control.label.toLowerCase());
        });
        if (logCloseControls.length) closeControls = logCloseControls;
      }
      if (closeControls.length === 1 && executeLocalPageAction('activate', { kind: 'ui_control', name: closeControls[0].id })) {
        return { handled: true, message: 'PBGui closed the requested window.' };
      }
    }
    var clickMatch = text.match(/^(?:bitte\s+)?(?:klick(?:e)?|click|drueck(?:e)?|drück(?:e)?|press)\s+(?:auf\s+)?(.+?)\s*[.!]?$/);
    if (clickMatch) {
      var requested = clickMatch[1].trim();
      if (/delete|remove|loesch|lösch|start|stop|restart|save|speicher|apply|approve|reject|confirm|bestaetig|bestätig|submit|queue|deploy|update|install|execute|panic|kill|clear finished|\brun\b/.test(requested)) {
        return { handled: false };
      }
      var controls = context.controls.filter(function (control) {
        return control.operations.indexOf('activate') >= 0 && control.label.toLowerCase() === requested;
      });
      if (controls.length === 1 && executeLocalPageAction('activate', { kind: 'ui_control', name: controls[0].id })) {
        return { handled: true, message: 'PBGui activated ' + controls[0].label + '.' };
      }
    }
    return { handled: false };
  }
  window.PBGuiAI.tryLocalCommand = tryLocalCommand;

  /* ── config (read at runtime so global vars are already set) ── */
  function cfg() {
    var c = window.PBGUI_NAV_CONFIG || {};
    return {
      authenticated: c.authenticated === true,
      apiBase:  c.apiBase  !== undefined ? c.apiBase  : (window.API_BASE || ''),
      version:  c.version  !== undefined ? c.version  : (window.PBGUI_VERSION || ''),
      serial:   c.serial   !== undefined ? c.serial   : (window.PBGUI_SERIAL  || ''),
      masterName: c.masterName !== undefined ? c.masterName : (window.PBGUI_MASTER_NAME || ''),
      subtitle: c.subtitle || 'PBGui',
      current:  c.current  || ''
    };
  }

  function authOptions(options) {
    var opts = Object.assign({}, options || {});
    var headers = Object.assign({}, opts.headers || {});
    opts.headers = headers;
    opts.credentials = 'same-origin';
    return opts;
  }

  /* ════════════════════════════════════
     NAV STRUCTURE
     ════════════════════════════════════ */
  var NAV_GROUPS = [
    { id: 'system', label: 'System', items: [
      { page: '/',                    icon: '&#128682;', label: 'Welcome'           },
      { page: 'system_api_keys',      icon: '&#128273;', label: 'API-Keys'          },
      { page: 'system_profit_sweep',  icon: '&#128176;', label: 'Profit Sweep'      },
      { page: 'system_transfers',     icon: '&#8644;',   label: 'Transfers'         },
      { page: 'system_cluster',       icon: '&#128260;', label: 'Cluster Sync'      },
      { page: 'system_services',      icon: '&#128295;', label: 'PBGUI Services'    },
      { page: 'system_db_tools',      icon: '&#128736;', label: 'DB Tools'          },
      { page: 'system_storage',       icon: '&#128190;', label: 'Storage'           },
      { page: 'system_vps_manager_fastapi', icon: '&#128421;', label: 'VPS Manager' },
      { page: 'system_vps_monitor',   icon: '&#128223;', label: 'VPS Monitor'       },
      { page: 'system_logging',       icon: '&#128196;', label: 'Logging'           }
    ]},
    { id: 'information', label: 'Information', items: [
      { page: 'dashboards',           icon: '&#128202;', label: 'Dashboards'        },
      { page: 'info_coin_data',       icon: '&#129689;', label: 'Coin Data'         },
      { page: 'info_market_data_fastapi', icon: '&#128187;', label: 'Market Data' },
      { page: 'info_hl_limits',         icon: '&#128200;', label: 'Hyperliquid Limits' },
      { page: 'info_balance_calc',    icon: '&#128176;', label: 'Balance Calculator'},
      { page: 'info_ai_chat',         icon: '&#10024;',  label: 'AI Setup'           },
      { page: 'info_debug_export', icon: '&#128736;', label: 'Debug export' },
      { page: 'help',                 icon: '&#10067;',  label: 'Help'              }
    ]},
    { id: 'pbv7', label: 'PBv7', items: [
      { page: 'v7_run',               icon: '&#9654;',   label: 'Run'               },
      { page: 'v7_backtest',          icon: '&#9194;',   label: 'Backtest'          },
      { page: 'v7_optimize',          icon: '&#9881;',   label: 'Optimize'          },
      { page: 'v7_strategy_explorer', icon: '&#128065;', label: 'Strategy Explorer' },
      { page: 'v7_pareto_explorer',   icon: '&#127919;', label: 'Pareto Explorer'   }
    ]},
    { id: 'pbv8', label: 'PBv8', items: [
      { page: 'v8_run',               icon: '&#9654;',   label: 'Run'               },
      { page: 'v8_backtest',          icon: '&#9194;',   label: 'Backtest'          },
      { page: 'v8_optimize',          icon: '&#9881;',   label: 'Optimize'          },
      { page: 'v8_strategy_explorer', icon: '&#128065;', label: 'Strategy Explorer' },
      { page: 'v8_pareto_explorer',   icon: '&#9733;',   label: 'Pareto Explorer'   }
    ]},
    { id: 'pbv9', label: 'PBv9', items: [
      { page: 'v9_run', icon: '&#9654;', label: 'Run' },
      { page: 'v9_backtest', icon: '&#128202;', label: 'Backtest' },
      { page: 'v9_optimize', icon: '&#128269;', label: 'Optimize' },
      { page: 'v9_strategy_explorer', icon: '&#128065;', label: 'Strategy Explorer' },
      { page: 'v9_pareto_explorer', icon: '&#9733;', label: 'Pareto Explorer' }
    ]}
  ];

  /* ════════════════════════════════════
     CSS (injected into <head>)
     ════════════════════════════════════ */
  var NAV_CSS = [
    ':root{--fs-xs:11px;--fs-sm:13px;--fs-base:14px;--fs-md:15px;--fs-lg:18px;--fs-xl:28px;--sp-xs:4px;--sp-sm:8px;--sp-md:12px;--sp-lg:20px;--btn-h:32px;}',
    'html,body{height:100%;}',
    'body{padding:0!important;overflow:hidden;}',

    '#topnav{display:flex;align-items:center;height:52px;background:#111827;',
    'border-bottom:1px solid #1e2736;flex-shrink:0;position:relative;z-index:200;',
    'padding:0 0.5rem;gap:0.25rem;user-select:none;}',

    '#nav-logo{display:flex;align-items:center;padding:0 0.75rem 0 0.25rem;',
    'flex-shrink:0;cursor:pointer;text-decoration:none;border-right:1px solid #1e2736;',
    'margin-right:0.25rem;height:100%;}',

    '#nav-logo img{flex:none;}#nav-logo span{width:69px;margin-left:7px;font:600 10px/1.25 system-ui,sans-serif;color:#63b3ed;overflow-wrap:anywhere;}',
    '.nav-group{position:relative;height:100%;display:flex;align-items:center;}',

    'button.nav-group-btn{display:flex;align-items:center;gap:0.3rem;padding:0.3rem 0.7rem;',
    'height:100%;background:transparent;border:none;border-radius:0;color:#94a3b8;font-size:var(--fs-base);',
    'font-weight:500;cursor:pointer;border-bottom:2px solid transparent;',
    'transition:color .15s,border-color .15s,background .15s;white-space:nowrap;}',
    'button.nav-group-btn:hover:not(:disabled){color:#e2e8f0;background:rgba(255,255,255,.04);transform:none;}',
    '.nav-group-btn.active{color:#63b3ed;border-bottom-color:#63b3ed;}',
    '.nav-group-btn.disabled{opacity:.45;cursor:not-allowed;}',
    '.nav-group-btn.disabled:hover{color:#94a3b8;background:transparent;border-bottom-color:transparent;}',

    '.nav-arrow{font-size:0.58rem;opacity:0.6;transition:transform .15s;}',
    '.nav-group.open .nav-arrow{transform:rotate(180deg);}',

    '.nav-dropdown{display:none;position:absolute;top:calc(100% + 1px);left:0;',
    'min-width:190px;background:#1a202c;border:1px solid #2d3748;',
    'border-radius:0 0 8px 8px;box-shadow:0 8px 24px rgba(0,0,0,.5);',
    'flex-direction:column;padding:0.3rem 0;z-index:300;}',
    '.nav-group.open .nav-dropdown{display:flex;}',
    'body.pbgui-help-open #topnav{z-index:3200;}',
    'body.pbgui-help-open #topnav .nav-group.open{z-index:3300;}',
    'body.pbgui-help-open #topnav .nav-dropdown{z-index:3301;}',

    '.nav-item{display:flex;align-items:center;gap:0.55rem;padding:0.42rem 1rem;',
    'color:#94a3b8;font-size:var(--fs-base);text-decoration:none;cursor:pointer;',
    'transition:background .1s,color .1s;white-space:nowrap;}',
    '.nav-item:hover{background:#243047;color:#e2e8f0;}',
    '.nav-item.current{color:#63b3ed;font-weight:600;background:rgba(99,179,237,.07);cursor:default;}',
    '.nav-item-icon{font-size:1rem;width:1.1rem;text-align:center;flex-shrink:0;}',

    ':where(button:enabled,a[href],[role="button"],[data-action],.nav-item):active{outline:2px solid var(--accent,#63b3ed);outline-offset:-2px;}',
    '#pbgui-pending{position:fixed;top:55px;left:50%;transform:translateX(-50%);pointer-events:none;z-index:100000;',
    'background:var(--bg2,#1a2230);color:var(--text,#e2e8f0);border:1px solid var(--accent,#63b3ed);',
    'border-radius:6px;padding:5px 10px;font-size:13px;max-width:90vw;box-sizing:border-box;}',
    '#pbgui-pending[hidden]{display:none;}',
    '#pbgui-ai-btn[aria-busy="true"]{background:rgba(77,166,255,.22);border-color:#63b3ed;}',

    '#nav-spacer{flex:1;}',

    '#nav-right{display:flex;align-items:center;gap:0.25rem;padding-right:0.5rem;}',
    '.nav-divider{width:1px;height:18px;background:#1e2736;margin:0 0.15rem;}',
    '#pbgui-master-pill{display:none;align-items:center;gap:0.35rem;max-width:240px;height:30px;',
    'padding:0 0.65rem;border:1px solid rgba(99,179,237,.22);border-radius:999px;',
    'background:rgba(99,179,237,.06);color:#cbd5e1;font-size:var(--fs-sm);white-space:nowrap;}',
    '#pbgui-master-pill.visible{display:inline-flex;}',
    '.pbgui-master-label{font-size:10px;font-weight:800;letter-spacing:.06em;text-transform:uppercase;color:#64748b;}',
    '#pbgui-master-name{overflow:hidden;text-overflow:ellipsis;color:#e2e8f0;font-weight:600;}',
    '#pbgui-auth-mode-pill{display:none;align-items:center;height:30px;padding:0 .65rem;border-radius:999px;',
    'border:1px solid rgba(248,113,113,.5);background:rgba(127,29,29,.38);color:#fecaca;',
    'font-size:var(--fs-xs);font-weight:800;letter-spacing:.05em;white-space:nowrap;}',
    '#pbgui-auth-mode-pill.visible{display:inline-flex;}',
    '@media(max-width:920px){#pbgui-master-pill{display:none!important;}}',
    '@media(max-width:760px){#nav-logo{padding:0 3px;}#nav-logo span{display:none;}button.nav-group-btn{width:32px;padding:.3rem .2rem;font-size:0;justify-content:center;}button.nav-group-btn[data-group="system"]::before{content:"S";}button.nav-group-btn[data-group="information"]::before{content:"I";}button.nav-group-btn[data-group="pbv7"]::before{content:"7";}button.nav-group-btn[data-group="pbv8"]::before{content:"8";}button.nav-group-btn[data-group="pbv9"]::before{content:"9";}button.nav-group-btn::before{font-size:12px;font-weight:700;}#nav-right{padding-right:0;gap:2px;}#nav-right .nav-divider{display:none!important;}#pbgui-restart-btn,#pbgui-notify-btn,#pbgui-alert-btn,#pbgui-ai-btn,#pbgui-guide-btn,#pbgui-about-btn{width:26px;min-width:26px;padding:0;justify-content:center;font-size:0;}#pbgui-restart-btn .nav-restart-dot,#pbgui-alert-badge{display:none;}#pbgui-restart-btn::after{content:"R";}#pbgui-notify-btn::after{content:"N";}#pbgui-alert-btn::after{content:"A";}#pbgui-ai-btn::after{content:"AI";}#pbgui-guide-btn::after{content:"G";}#pbgui-about-btn::after{content:"i";}#pbgui-restart-btn::after,#pbgui-notify-btn::after,#pbgui-alert-btn::after,#pbgui-ai-btn::after,#pbgui-guide-btn::after,#pbgui-about-btn::after{font-size:12px;font-weight:700;}.nav-dropdown{position:fixed;top:53px;left:8px;right:8px;min-width:0;}}',
    '.nav-action-btn{display:flex;align-items:center;gap:0.35rem;padding:0.3rem 0.75rem;',
    'border-radius:6px;background:transparent;border:1px solid transparent;',
    'color:#64748b;font-size:var(--fs-sm);font-weight:500;cursor:pointer;',
    'transition:all .15s;white-space:nowrap;height:32px;}',
    '.nav-action-btn:hover{background:rgba(255,255,255,.05);border-color:#2d3748;color:#e2e8f0;}',
    '.nav-action-btn.icon-only{justify-content:center;gap:0;padding:0;width:32px;min-width:32px;}',
    '.nav-action-btn.icon-only svg{width:16px;height:16px;display:block;stroke:currentColor;}',
    '.nav-action-btn.accent{color:#63b3ed;border-color:rgba(99,179,237,.25);background:rgba(99,179,237,.04);}',
    '.nav-action-btn.accent:hover{background:rgba(99,179,237,.12);border-color:#63b3ed;}',
    '.nav-action-btn.restart{color:#f59e0b;border-color:rgba(245,158,11,.3);background:rgba(245,158,11,.06);display:none;}',
    '.nav-action-btn.restart:hover{background:rgba(245,158,11,.15);border-color:#f59e0b;}',
    '.nav-restart-dot{display:inline-block;width:7px;height:7px;border-radius:50%;',
    'background:#f59e0b;margin-right:2px;animation:nav-blink 1.4s ease-in-out infinite;}',
    '@keyframes nav-blink{0%,100%{opacity:1;}50%{opacity:.3;}}',
    '.nav-action-btn.notify{color:#64748b;}',
    '.nav-action-btn.notify:hover{color:#e2e8f0;}',
    '.nav-action-btn.alerts{color:#f59e0b;border-color:rgba(245,158,11,.24);background:rgba(245,158,11,.05);display:inline-flex;}',
    '.nav-action-btn.alerts:hover{color:#fcd34d;border-color:rgba(245,158,11,.45);background:rgba(245,158,11,.12);}',
    '.nav-badge{display:inline-flex;align-items:center;justify-content:center;min-width:18px;height:18px;padding:0 0.35rem;border-radius:999px;font-size:10px;font-weight:700;line-height:1;background:#243047;color:#cbd5e1;}',
    '.nav-badge.has-new{background:#b91c1c;color:#fff;}',
    '.nav-action-btn.logout{color:#94a3b8;}',
    '.nav-action-btn.logout:hover{color:#f8fafc;}',

    /* notification log panel */
    '#pbgui-notify-panel{position:fixed;bottom:0;right:0;width:50%;height:40vh;min-width:240px;min-height:150px;',
    'background:var(--bg2,#131b2b);border:2px solid var(--accent,#3182ce);',
    'z-index:2500;display:none;flex-direction:column;overflow:hidden;border-radius:6px 6px 0 0;}',
    '#pbgui-notify-panel.visible{display:flex;}',
    '#pbgui-notify-hdr{display:flex;align-items:center;justify-content:space-between;',
    'padding:6px 12px;background:var(--bg3,#1a2744);border-bottom:1px solid var(--border,#2d3748);',
    'flex-shrink:0;cursor:move;user-select:none;}',
    '#pbgui-notify-title{font-size:var(--fs-sm,0.82rem);font-weight:600;color:var(--text,#e2e8f0);}',
    '#pbgui-notify-close{background:none;border:none;color:var(--text-dim,#64748b);cursor:pointer;font-size:var(--fs-lg,1.15rem);}',
    '#pbgui-notify-close:hover{color:var(--text,#e2e8f0);}',
    '#pbgui-notify-target{flex:1;min-height:0;overflow:hidden;}',
    '#pbgui-alert-ovl{display:none;position:fixed;inset:0;background:rgba(0,0,0,.72);z-index:3060;backdrop-filter:blur(2px);}',
    '#pbgui-alert-ovl.visible{display:flex;}',
    '#pbgui-alert-box{position:absolute;background:#131b2b;border:1px solid #2d3748;border-radius:14px;box-shadow:0 20px 70px rgba(0,0,0,.9);overflow:hidden;width:min(880px,94vw);max-width:94vw;height:min(640px,78vh);max-height:90vh;min-width:320px;min-height:220px;display:flex;flex-direction:column;}',
    '#pbgui-alert-body{display:flex;flex-direction:column;gap:0.8rem;padding:1rem 1.1rem 1.1rem;min-height:0;}',
    '#pbgui-alert-toolbar{display:flex;align-items:center;justify-content:space-between;gap:0.75rem;flex-wrap:wrap;}',
    '#pbgui-alert-summary{font-size:var(--fs-sm);color:#94a3b8;}',
    '#pbgui-alert-list{display:flex;flex-direction:column;gap:0.65rem;overflow:auto;min-height:0;padding-right:0.2rem;}',
    '.pbgui-alert-section-sep{height:1px;background:#1e2736;margin:0.35rem 0 0.2rem;}',
    '.pbgui-alert-history-title{font-size:var(--fs-xs);letter-spacing:0.05em;text-transform:uppercase;color:#64748b;margin-top:0.2rem;}',
    '.pbgui-alert-item{border:1px solid #243047;border-radius:10px;background:#0f1724;padding:0.8rem 0.9rem;display:grid;gap:0.45rem;}',
    '.pbgui-alert-item.new{border-color:rgba(239,68,68,.45);}',
    '.pbgui-alert-item.history{background:#0d1420;border-color:#1a2537;}',
    '.pbgui-alert-head{display:flex;align-items:flex-start;justify-content:space-between;gap:0.75rem;}',
    '.pbgui-alert-title{font-size:var(--fs-base);font-weight:600;color:#e2e8f0;}',
    '.pbgui-alert-meta{display:flex;align-items:center;gap:0.45rem;flex-wrap:wrap;font-size:var(--fs-xs);color:#64748b;}',
    '.pbgui-alert-pill{display:inline-flex;align-items:center;justify-content:center;padding:0.18rem 0.45rem;border-radius:999px;font-size:10px;font-weight:700;letter-spacing:0.02em;text-transform:uppercase;}',
    '.pbgui-alert-pill.new{background:rgba(239,68,68,.18);color:#fca5a5;}',
    '.pbgui-alert-pill.ack{background:rgba(99,179,237,.15);color:#93c5fd;}',
    '.pbgui-alert-pill.kind{background:rgba(148,163,184,.12);color:#cbd5e1;}',
    '.pbgui-alert-details{font-size:var(--fs-sm);line-height:1.45;color:#94a3b8;}',
    '.pbgui-alert-actions{display:flex;align-items:center;justify-content:flex-end;gap:0.5rem;}',
    '.pbgui-alert-empty{padding:1rem 0.2rem;color:#64748b;font-size:var(--fs-sm);text-align:center;}',
    '.pbgui-alert-link{display:inline-flex;align-items:center;justify-content:center;height:var(--btn-h);padding:0 var(--sp-md);border-radius:8px;border:1px solid rgba(99,179,237,.25);font-size:var(--fs-base);font-weight:600;color:#e2e8f0;background:rgba(99,179,237,.08);cursor:pointer;transition:background .15s,border-color .15s,color .15s;text-decoration:none;}',
    '.pbgui-alert-link:hover{background:rgba(99,179,237,.16);border-color:#63b3ed;}',
    '.pnr{position:absolute;z-index:2;}',
    '.pnr-n{top:-4px;left:6px;right:6px;height:8px;cursor:n-resize;}',
    '.pnr-s{bottom:-4px;left:6px;right:6px;height:8px;cursor:s-resize;}',
    '.pnr-w{left:-4px;top:6px;bottom:6px;width:8px;cursor:w-resize;}',
    '.pnr-e{right:-4px;top:6px;bottom:6px;width:8px;cursor:e-resize;}',
    '.pnr-nw{top:-4px;left:-4px;width:12px;height:12px;cursor:nw-resize;}',
    '.pnr-ne{top:-4px;right:-4px;width:12px;height:12px;cursor:ne-resize;}',
    '.pnr-sw{bottom:-4px;left:-4px;width:12px;height:12px;cursor:sw-resize;}',
    '.pnr-se{bottom:-4px;right:-4px;width:12px;height:12px;cursor:se-resize;}',

    /* about overlay */
    '#pbgui-about-ovl{display:none;position:fixed;inset:0;',
    'background:rgba(0,0,0,.72);z-index:3000;align-items:center;justify-content:center;',
    'backdrop-filter:blur(2px);}',
    '#pbgui-about-ovl.visible{display:flex;}',
    '#pbgui-about-box{background:#131b2b;border:1px solid #2d3748;border-radius:14px;',
    'box-shadow:0 20px 70px rgba(0,0,0,.9);overflow:hidden;width:min(440px,92vw);}',
    '.pbgui-ovl-header{display:flex;align-items:center;justify-content:space-between;',
    'padding:0.85rem 1.1rem;border-bottom:1px solid #1e2736;background:#111827;}',
    '.pbgui-ovl-title{font-size:var(--fs-md);font-weight:700;color:#e2e8f0;}',
    '.pbgui-ovl-close{background:transparent;border:none;color:#64748b;font-size:var(--fs-lg);',
    'cursor:pointer;padding:0.2rem 0.35rem;border-radius:5px;line-height:1;',
    'transition:color .12s,background .12s;}',
    '.pbgui-ovl-close:hover{color:#e2e8f0;background:rgba(255,255,255,.06);}',
    '#pbgui-about-body{padding:2rem 2rem 1.5rem;text-align:center;}',
    '#pbgui-about-ver{font-size:var(--fs-xl);font-weight:800;color:#e2e8f0;margin-bottom:0.2rem;}',
    '#pbgui-about-serial{font-size:var(--fs-xs);color:#64748b;margin-bottom:0.25rem;}',
    '#pbgui-about-tag{font-size:var(--fs-sm);color:#64748b;letter-spacing:.06em;',
    'text-transform:uppercase;margin-bottom:1.5rem;}',
    '.pbgui-about-divider{width:100%;height:1px;',
    'background:linear-gradient(90deg,transparent,#2d3748,transparent);margin:0 0 1.3rem;}',
    '.pbgui-about-links{display:flex;flex-direction:column;gap:0.6rem;margin-bottom:1.3rem;}',
    '.pbgui-about-link{display:flex;align-items:center;justify-content:center;gap:0.55rem;',
    'padding:0.55rem 1.2rem;border-radius:8px;text-decoration:none;font-size:var(--fs-sm);',
    'font-weight:600;transition:all .15s;}',
    '.pbgui-about-link.kofi{background:rgba(255,94,20,.1);border:1px solid rgba(255,94,20,.35);color:#ff6a30;}',
    '.pbgui-about-link.kofi:hover{background:rgba(255,94,20,.2);border-color:#ff6a30;}',
    '.pbgui-about-link.github{background:rgba(99,179,237,.07);border:1px solid rgba(99,179,237,.25);color:#63b3ed;}',
    '.pbgui-about-link.github:hover{background:rgba(99,179,237,.15);border-color:#63b3ed;}',
    '.pbgui-about-link.readme{background:rgba(72,187,120,.07);border:1px solid rgba(72,187,120,.25);color:#48bb78;}',
    '.pbgui-about-link.readme:hover{background:rgba(72,187,120,.15);border-color:#48bb78;}',
    '#pbgui-about-footer{padding:0.75rem 2rem;border-top:1px solid #1e2736;',
    'text-align:center;font-size:var(--fs-xs);color:#4a5568;background:#0e1117;}',

    /* shared confirm overlay */
    '#pbgui-confirm-ovl{display:none;position:fixed;inset:0;background:rgba(0,0,0,.72);',
    'z-index:7000;align-items:center;justify-content:center;backdrop-filter:blur(2px);}',
    '#pbgui-confirm-ovl.visible{display:flex;}',
    '#pbgui-confirm-box{background:#131b2b;border:1px solid #2d3748;border-radius:14px;',
    'box-shadow:0 20px 70px rgba(0,0,0,.9);overflow:hidden;width:min(460px,92vw);}',
    '#pbgui-confirm-body{display:grid;gap:var(--sp-md);padding:var(--sp-lg);}',
    '#pbgui-confirm-msg{font-size:var(--fs-base);line-height:1.5;color:#e2e8f0;}',
    '#pbgui-confirm-detail{font-size:var(--fs-sm);line-height:1.45;color:#94a3b8;}',
    '#pbgui-confirm-actions{display:flex;justify-content:flex-end;gap:var(--sp-sm);flex-wrap:wrap;}',
    '.pbgui-modal-btn{display:inline-flex;align-items:center;justify-content:center;height:var(--btn-h);',
    'padding:0 var(--sp-md);border-radius:8px;border:1px solid transparent;font-size:var(--fs-base);',
    'font-weight:600;cursor:pointer;transition:background .15s,border-color .15s,color .15s;}',
    '.pbgui-modal-btn.secondary{background:rgba(99,179,237,.08);border-color:rgba(99,179,237,.25);color:#e2e8f0;}',
    '.pbgui-modal-btn.secondary:hover{background:rgba(99,179,237,.16);border-color:#63b3ed;}',
    '.pbgui-modal-btn.primary{background:#63b3ed;border-color:#63b3ed;color:#0b1220;}',
    '.pbgui-modal-btn.primary:hover{background:#7cc4f5;}',

    /* shared help overlay chrome */
    '#help-ovl.is-maximized{max-width:none;max-height:none;resize:none;}',
    '#help-ovl.is-maximized #help-drag-handle{cursor:default;pointer-events:none;}',
    '.ovl-tool{display:inline-flex;align-items:center;justify-content:center;width:28px;height:28px;',
    'background:transparent;border:1px solid transparent;border-radius:4px;color:#64748b;',
    'cursor:pointer;font-size:var(--fs-md);line-height:1;padding:0;transition:color .12s,background .12s,border-color .12s;}',
    '.ovl-tool[aria-pressed="true"]{color:#e2e8f0;border-color:rgba(148,163,184,.2);background:rgba(255,255,255,.06);}',
    '.ovl-tool:hover{color:#e2e8f0;border-color:rgba(148,163,184,.18);background:rgba(255,255,255,.06);}',

    /* page content wrapper — used when page wraps its content in #page-content */
    '#page-content{height:calc(100vh - 52px);overflow-y:auto;padding:20px;}'
  ].join('');

  /* ════════════════════════════════════
     BUILD
     ════════════════════════════════════ */
  // One non-interactive status for overlapping actions. Never change control
  // permissions, focus or layout. Fast requests finish before the status paints.
  var pendingActions = new Map();
  var pendingStatus;
  var pendingEpoch = 0;
  function renderPending() {
    if (!pendingStatus) {
      pendingStatus = document.createElement('div');
      pendingStatus.id = 'pbgui-pending';
      pendingStatus.setAttribute('role', 'status');
      document.body.appendChild(pendingStatus);
    }
    var label = '';
    pendingActions.forEach(function (value) { if (value) label = value; });
    pendingStatus.textContent = label || (pendingActions.size ? 'Loading…' : '');
    pendingStatus.hidden = !pendingActions.size;
  }
  function beginPending(label, delay) {
    var key = {};
    var epoch = pendingEpoch;
    function show() {
      if (epoch !== pendingEpoch) return;
      pendingActions.set(key, label);
      renderPending();
    }
    var timer = delay ? setTimeout(show, delay) : null;
    if (!delay) show();
    return function () {
      clearTimeout(timer);
      if (pendingActions.delete(key)) renderPending();
    };
  }
  function untilNavigation(done) {
    // Release on return from history, or if a beforeunload prompt cancelled navigation.
    var timer = setTimeout(finish, 10000);
    function finish() {
      clearTimeout(timer);
      window.removeEventListener('pagehide', finish);
      done();
    }
    window.addEventListener('pagehide', finish, {once:true});
  }
  window.PBGuiPending = {begin: beginPending, untilNavigation: untilNavigation};
  window.addEventListener('pagehide', function () {
    pendingEpoch++;
    pendingActions.clear();
    if (pendingStatus) renderPending();
  });

  function injectCSS() {
    if (document.getElementById('pbgui-nav-css')) return;
    var s = document.createElement('style');
    s.id  = 'pbgui-nav-css';
    s.textContent = NAV_CSS;
    document.head.appendChild(s);
  }

  var LOGO_PATH = '/app/pbgui.svg?v=1';

  function buildNav() {
    var nav = document.getElementById('topnav');
    if (!nav) return;
    var c = cfg();
    var CURRENT = c.current;
    var navGroups = NAV_GROUPS.map(function (group) {
      return {
        id: group.id,
        label: group.label,
        items: group.items.slice()
      };
    });

    /* find which group contains the current page */
    var activeGroup = '';
    navGroups.forEach(function (g) {
      g.items.forEach(function (item) {
        if (item.page === CURRENT) activeGroup = g.id;
      });
    });

    var html = '';

    /* The wordmark is part of the icon. Keep the current page label beside it. */
    html += '<a id="nav-logo" href="#" title="PBGui" aria-label="PBGui Welcome">'
          + '<img width="36" height="36" alt="" src="' + escAttr(_appPath(LOGO_PATH)) + '">'
          + '<span>' + esc(c.subtitle) + '</span></a>';

    /* groups */
    navGroups.forEach(function (group) {
      var isActive = (group.id === activeGroup);
      html += '<div class="nav-group">';
      html += '<button class="nav-group-btn' + (isActive ? ' active' : '') + '" data-group="' + group.id + '" aria-label="' + escAttr(group.label) + '">';
      html += esc(group.label) + ' <span class="nav-arrow">&#9660;</span></button>';
      html += '<div class="nav-dropdown">';
      group.items.forEach(function (item) {
        // The shared Run editor uses its list's navigation key. Keep that
        // destination clickable so the menu can return from the editor.
        var isCurrent = (item.page === CURRENT) && !/\/edit_page\/?$/.test(window.location.pathname);
        if (isCurrent) {
          html += '<span class="nav-item current"><span class="nav-item-icon">' + item.icon + '</span>' + esc(item.label) + '</span>';
        } else {
          html += '<a class="nav-item" data-page="' + item.page + '" aria-label="' + escAttr(item.label) + '"><span class="nav-item-icon">' + item.icon + '</span>' + esc(item.label) + '</a>';
        }
      });
      html += '</div></div>';
    });

    /* spacer + right buttons */
    html += '<div id="nav-spacer"></div>';
    html += '<div id="nav-right">'
          + '<span id="pbgui-auth-mode-pill" role="status">NO LOGIN</span>'
          + '<span id="pbgui-master-pill"><span class="pbgui-master-label">Master</span><span id="pbgui-master-name"></span></span>'
          + '<button class="nav-action-btn restart" id="pbgui-restart-btn"><span class="nav-restart-dot"></span>Restart</button>'
          + '<button class="nav-action-btn notify" id="pbgui-notify-btn" title="Notification log" aria-label="Notification log" aria-controls="pbgui-notify-panel" aria-haspopup="dialog" aria-expanded="false">&#128276;</button>'
          + '<span class="nav-divider" aria-hidden="true"></span>'
           + '<button class="nav-action-btn alerts" id="pbgui-alert-btn" title="VPSMonitor alerts">&#128737; <span class="nav-badge" id="pbgui-alert-badge">0/0</span></button>'
           + '<button class="nav-action-btn accent" id="pbgui-ai-btn" title="Open AI assistant" aria-label="Open AI assistant" aria-expanded="false" aria-controls="pbgui-ai-drawer" style="display:none">&#10024; AI</button>'
           + '<button class="nav-action-btn accent" id="pbgui-guide-btn">&#128218; Guide</button>'
          + '<button class="nav-action-btn" id="pbgui-about-btn">&#x2139;&#xFE0F; About</button>'
          + '<button class="nav-action-btn icon-only logout" id="pbgui-logout-btn" title="Logout" aria-label="Logout">'
          +   '<svg viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg" aria-hidden="true">'
          +     '<path d="M4 4.75C4 4.33579 4.33579 4 4.75 4H13.25C13.6642 4 14 4.33579 14 4.75V19.25C14 19.6642 13.6642 20 13.25 20H4.75C4.33579 20 4 19.6642 4 19.25V4.75Z" stroke-width="1.7" stroke-linejoin="round"/>'
          +     '<path d="M14 6.25L18.75 8V16L14 17.75V6.25Z" stroke-width="1.7" stroke-linejoin="round"/>'
          +     '<circle cx="15.8" cy="12" r="0.85" fill="currentColor" stroke="none"/>'
          +   '</svg>'
          + '</button>'
          + '</div>';

    nav.innerHTML = html;
    updateMasterName(c.masterName);
  }

  function updateMasterName(name) {
    var pill = document.getElementById('pbgui-master-pill');
    var value = document.getElementById('pbgui-master-name');
    if (!pill || !value) return;
    var masterName = String(name || '').trim();
    if (!masterName) {
      value.textContent = '';
      pill.title = '';
      pill.classList.remove('visible');
      return;
    }
    value.textContent = masterName;
    pill.title = 'Master: ' + masterName;
    pill.classList.add('visible');
  }

  /* ════════════════════════════════════
     NOTIFICATION LOG PANEL
     ════════════════════════════════════ */
  var _notifyViewer = null;
  var _notifyOpenRequested = false;
  var _notifyOpenGeneration = 0;
  var _notifyViewerLoad = null;
  var _notifyPending = null;
  var _navAlerts = { items: [], history: [], summary: { new_count: 0, ack_count: 0, total_active: 0 } };
  var _alertsTimer = null;
  var _alertsRequest = null;
  var _alertsGeneration = 0;
  var _alertsStarted = false;
  var _navConfirmResolve = null;
  var _navConfirmReturnFocus = null;
  var _notifyHookTimer = null;

  function buildNotifyPanel() {
    if (document.getElementById('pbgui-notify-panel')) return;
    var d = document.createElement('div');
    d.id = 'pbgui-notify-panel';
    d.setAttribute('role', 'dialog');
    d.setAttribute('aria-labelledby', 'pbgui-notify-title');
    d.setAttribute('aria-hidden', 'true');
    d.innerHTML =
      '<div class="pnr pnr-n" data-dir="n"></div>' +
      '<div class="pnr pnr-s" data-dir="s"></div>' +
      '<div class="pnr pnr-w" data-dir="w"></div>' +
      '<div class="pnr pnr-e" data-dir="e"></div>' +
      '<div class="pnr pnr-nw" data-dir="nw"></div>' +
      '<div class="pnr pnr-ne" data-dir="ne"></div>' +
      '<div class="pnr pnr-sw" data-dir="sw"></div>' +
      '<div class="pnr pnr-se" data-dir="se"></div>' +
      '<div id="pbgui-notify-hdr">' +
        '<span id="pbgui-notify-title">Notifications</span>' +
        '<button id="pbgui-notify-close" aria-label="Close notification log">\u2715</button>' +
      '</div>' +
      '<div id="pbgui-notify-target" style="flex:1;min-height:0;overflow:hidden"></div>';
    document.body.appendChild(d);
  }

  function _ensureLogViewer(cb, onError) {
    // A classic-script class is a global lexical binding, not a window property.
    if (typeof LogViewerPanel === 'function') { cb(); return; }
    // Only the latest opening owns completion; keep one script in flight.
    if (_notifyViewerLoad) {
      _notifyViewerLoad.ready = cb;
      _notifyViewerLoad.failed = onError;
      return;
    }
    var s = document.createElement('script');
    var load = { ready: cb, failed: onError };
    _notifyViewerLoad = load;
    function finish() {
      if (_notifyViewerLoad !== load) return;
      _notifyViewerLoad = null;
      s.onload = s.onerror = null;
      s.remove();
      if (typeof LogViewerPanel === 'function') {
        load.ready();
      } else {
        console.warn('Failed to load log_viewer_panel.js');
        if (load.failed) load.failed();
      }
    }
    s.src = _appPath('/app/js/log_viewer_panel.js?v=51');
    s.onload = s.onerror = finish;
    document.head.appendChild(s);
  }

  function _getWsBase() {
    if (window.WS_BASE) return window.WS_BASE;
    var proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    return proto + '//' + window.location.host + _getBasePrefix();
  }

  function _getApiOrigin() {
    var c = cfg();
    var apiOrigin = '';
    if (c.apiBase) {
      var m = c.apiBase.match(/^(https?:\/\/[^/]+)/);
      if (m) apiOrigin = m[1];
    }
    return apiOrigin || window.location.origin;
  }

  function _getBasePrefix() {
    var prefix = window.PBGUI_BASE_PREFIX;
    if (prefix === undefined) prefix = window.BASE_PREFIX;
    if (prefix === undefined) {
      var apiBase = String(cfg().apiBase || '');
      try {
        var apiUrl = new URL(apiBase, window.location.origin);
        // Implicit mounts belong to this origin; explicit origins remain supported.
        if (apiUrl.origin === window.location.origin) {
          var apiPath = apiUrl.pathname;
          var apiMarker = apiPath.endsWith('/api') ? apiPath.length - 4 : apiPath.lastIndexOf('/api/');
          if (apiMarker >= 0) prefix = apiPath.slice(0, apiMarker);
        }
      } catch (_) {
        prefix = undefined;
      }
    }
    if (prefix === undefined) {
      var appMarker = window.location.pathname.lastIndexOf('/app/');
      prefix = appMarker >= 0 ? window.location.pathname.slice(0, appMarker) : '';
    }
    if (prefix === '') return '';
    // The server supplies an encoded ASGI path, never an origin or a URL.
    if (typeof prefix !== 'string' || !/^\/(?:[A-Za-z0-9._~/-]|%[0-9a-f]{2})*$/i.test(prefix)
        || prefix.indexOf('//') === 0) throw new Error('Invalid PBGui mount path');
    prefix.split('/').forEach(function (part) {
      var decoded;
      try { decoded = decodeURIComponent(part); } catch (_) { throw new Error('Invalid PBGui mount path'); }
      if (decoded === '.' || decoded === '..' || /[\\/\x00-\x1f\x7f]/.test(decoded)) {
        throw new Error('Invalid PBGui mount path');
      }
    });
    return prefix.replace(/\/+$/, '');
  }

  // Only nav-owned root-relative paths use this helper; fetch inputs are untouched.
  function _appPath(path) {
    return _getBasePrefix() + path;
  }

  function _getAppBase() {
    return _getApiOrigin() + _getBasePrefix();
  }

  function _normalizeNotificationLevel(level) {
    var value = String(level || 'info').toLowerCase();
    if (value === 'success') return 'ok';
    if (value === 'error') return 'err';
    if (value === 'warning') return 'warn';
    return value || 'info';
  }

  var lastReportableError = null;
  async function reportSupportError(options, trigger) {
    options = options || {};
    if (trigger && trigger.dataset.reportUrl) { window.open(trigger.dataset.reportUrl, '_blank', 'noopener,noreferrer'); return; }
    var target = window.open('about:blank', '_blank');
    if (target) target.opener = null;
    var controller = new AbortController(), timeout = setTimeout(function () { controller.abort(); }, 15000);
    function cancel() { controller.abort(); }
    window.addEventListener('pagehide', cancel, {once:true});
    if (trigger) trigger.disabled = true;
    try {
      var area = String(options.area || cfg().current || 'unknown').replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 80) || 'unknown';
      var payload = {area:area, message:String(options.message || '').slice(0,4000), detail:String(options.detail || '').slice(0,8000)};
      if (/^[a-f0-9]{32}$/.test(options.loop_id || '')) payload.loop_id = options.loop_id;
      var response = await fetch(_appPath('/api/debug/error-context'), {method:'POST', credentials:'same-origin', cache:'no-store',
        headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload), signal:controller.signal});
      var result = await response.json();
      if (!response.ok || !/^[a-f0-9]{32}$/.test(result.context_id || '')) throw new Error('Cannot prepare error report');
      var url = window.location.origin + _appPath('/api/debug/main_page') + '?context=' + result.context_id;
      if (target && !target.closed) target.location.replace(url);
      else if (trigger) { trigger.dataset.reportUrl = url; trigger.textContent = 'Open report'; }
      return url;
    } catch (_) {
      if (target && !target.closed) target.close();
      if (trigger) trigger.textContent = 'Retry report';
      return null;
    } finally { clearTimeout(timeout); window.removeEventListener('pagehide', cancel); if (trigger) trigger.disabled = false; }
  }
  window.PBGuiSupport = {reportError:reportSupportError};
  function rememberSupportError(message) {
    lastReportableError = {message:String(message).slice(0,4000)};
    var bell = document.getElementById('pbgui-notify-btn');
    if (!bell) return;
    var action = document.getElementById('pbgui-report-error-btn');
    if (!action) {
      action = document.createElement('button'); action.id = 'pbgui-report-error-btn'; action.type = 'button'; action.className = 'nav-action-btn';
      action.addEventListener('click', function () { reportSupportError(lastReportableError, action); }); bell.after(action);
    }
    action.textContent = 'Report error'; action.title = 'Report the most recent error'; delete action.dataset.reportUrl;
  }

  function logUiNotification(message, level) {
    var text = String(message == null ? '' : message).trim();
    if (!text) return;
    if (_normalizeNotificationLevel(level) === 'err') rememberSupportError(text);
    fetch(_getAppBase() + '/api/notify_log', {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ msg: text, level: _normalizeNotificationLevel(level) })
    }).catch(function () {});
  }

  function _wrapTransientNotifier(name) {
    var fn = window[name];
    if (typeof fn !== 'function' || fn.__pbguiNotifyWrapped) return;
    var wrapped = function (message, level) {
      logUiNotification(message, level);
      return fn.apply(this, arguments);
    };
    wrapped.__pbguiNotifyWrapped = true;
    wrapped.__pbguiNotifyOriginal = fn;
    window[name] = wrapped;
  }

  function installNotificationHooks() {
    _wrapTransientNotifier('toast');
    _wrapTransientNotifier('showToast');
    if (_notifyHookTimer) return;
    var attempts = 0;
    _notifyHookTimer = window.setInterval(function () {
      attempts += 1;
      _wrapTransientNotifier('toast');
      _wrapTransientNotifier('showToast');
      if (attempts >= 20) {
        window.clearInterval(_notifyHookTimer);
        _notifyHookTimer = null;
      }
    }, 250);
    window.addEventListener('load', function () {
      _wrapTransientNotifier('toast');
      _wrapTransientNotifier('showToast');
    }, { once: true });
  }

  window.addEventListener('error', function (event) { if (event.message) rememberSupportError(event.message); });
  window.addEventListener('unhandledrejection', function (event) { var reason = event.reason; rememberSupportError(reason && reason.message || 'Unhandled JavaScript error'); });
  window.PBGuiNotify = window.PBGuiNotify || {};
  window.PBGuiNotify.log = logUiNotification;
  window.PBGuiNotify.installHooks = installNotificationHooks;
  window.PBGuiNotify.closePanel = closeNotifyPanel;

  function toggleNotifyPanel() {
    var panel = document.getElementById('pbgui-notify-panel');
    if (!panel) return;
    if (_notifyOpenRequested || panel.classList.contains('visible')) {
      closeNotifyPanel();
      return;
    }
    _notifyOpenRequested = true;
    _notifyPending = beginPending('Opening notifications…', 40);
    var generation = ++_notifyOpenGeneration;
    var openingFocus = document.activeElement;
    _ensureLogViewer(function() {
      if (!_notifyOpenRequested || generation !== _notifyOpenGeneration || _notifyViewer) return;
      _notifyPending();
      _notifyPending = null;
      _notifyViewer = new LogViewerPanel({
        containerId: 'pbgui-notify-target',
        wsBase: _getWsBase(),
        token: cfg().token,
        defaultHost: 'local',
        defaultFile: 'PBGui.log',
        presets: 'system',
        showRestart: false,
        height: '100%'
      });
      _notifyViewer.open();
      if (!panel.style.left) {
        panel.style.right = '0'; panel.style.bottom = '0';
        panel.style.left = ''; panel.style.top = '';
      }
      panel.classList.add('visible');
      panel.setAttribute('aria-hidden', 'false');
      var button = document.getElementById('pbgui-notify-btn');
      if (button) button.setAttribute('aria-expanded', 'true');
      _bindNotifyDrag(panel);
      _bindNotifyResize(panel);
      var closeButton = document.getElementById('pbgui-notify-close');
      var higherOverlay = document.querySelector(
        '#pbgui-confirm-ovl.visible, #pbgui-dialog-ovl.visible, ' +
        '#pbgui-alert-ovl.visible, #pbgui-about-ovl.visible, #pbgui-shared-help-ovl.visible'
      );
      // Completion must not take focus from a newer interaction or a higher dialog.
      if (closeButton && !higherOverlay && document.activeElement === openingFocus) closeButton.focus();
    }, function() {
      if (generation === _notifyOpenGeneration) closeNotifyPanel();
    });
  }

  function closeNotifyPanel(options) {
    var panel = document.getElementById('pbgui-notify-panel');
    var wasVisible = panel && panel.classList.contains('visible');
    var returnFocus = wasVisible && ((options && options.restoreFocus) || panel.contains(document.activeElement));
    _notifyOpenRequested = false;
    if (_notifyPending) _notifyPending();
    _notifyPending = null;
    ++_notifyOpenGeneration;
    if (panel) panel.classList.remove('visible');
    if (_notifyViewer) { _notifyViewer.close(); _notifyViewer = null; }
    var button = document.getElementById('pbgui-notify-btn');
    if (button) {
      button.setAttribute('aria-expanded', 'false');
      if (returnFocus) button.focus();
    }
    if (panel) panel.setAttribute('aria-hidden', 'true');
  }

  function buildAlertOverlay() {
    if (document.getElementById('pbgui-alert-ovl')) return;
    var wrapper = document.createElement('div');
    wrapper.innerHTML = ''
      + '<div id="pbgui-alert-ovl" aria-hidden="true">'
      +   '<div id="pbgui-alert-box" role="dialog" aria-modal="true" aria-labelledby="pbgui-alert-title">'
      +     '<div class="pnr pnr-n" data-dir="n"></div>'
      +     '<div class="pnr pnr-s" data-dir="s"></div>'
      +     '<div class="pnr pnr-w" data-dir="w"></div>'
      +     '<div class="pnr pnr-e" data-dir="e"></div>'
      +     '<div class="pnr pnr-nw" data-dir="nw"></div>'
      +     '<div class="pnr pnr-ne" data-dir="ne"></div>'
      +     '<div class="pnr pnr-sw" data-dir="sw"></div>'
      +     '<div class="pnr pnr-se" data-dir="se"></div>'
      +     '<div class="pbgui-ovl-header" id="pbgui-alert-hdr">'
      +       '<span class="pbgui-ovl-title" id="pbgui-alert-title">VPSMonitor Alerts</span>'
      +       '<button class="pbgui-ovl-close" id="pbgui-alert-close">&#x2715;</button>'
      +     '</div>'
      +     '<div id="pbgui-alert-body">'
      +       '<div id="pbgui-alert-toolbar">'
      +         '<div id="pbgui-alert-summary"></div>'
      +         '<div style="display:flex;gap:0.5rem;flex-wrap:wrap;">'
      +           '<button type="button" class="pbgui-modal-btn secondary" id="pbgui-alert-ack-all">Ack all</button>'
      +           '<a class="pbgui-alert-link" id="pbgui-alert-open-monitor" href="#">Open VPS Monitor</a>'
      +         '</div>'
      +       '</div>'
      +       '<div id="pbgui-alert-list"></div>'
      +     '</div>'
      +   '</div>'
      + '</div>';
    document.body.appendChild(wrapper.firstChild);
    var ovl = document.getElementById('pbgui-alert-ovl');
    var box = document.getElementById('pbgui-alert-box');
    var closeBtn = document.getElementById('pbgui-alert-close');
    var ackAllBtn = document.getElementById('pbgui-alert-ack-all');
    if (closeBtn) closeBtn.addEventListener('click', closeAlertOverlay);
    if (ackAllBtn) ackAllBtn.addEventListener('click', function () { ackAllAlerts(); });
    if (box) {
      _bindPanelDrag(box, 'pbgui-alert-hdr', ['pbgui-alert-close']);
      _bindPanelResize(box, 320, 220);
    }
  }

  function closeAlertOverlay() {
    var ovl = document.getElementById('pbgui-alert-ovl');
    if (!ovl) return;
    ovl.classList.remove('visible');
    ovl.setAttribute('aria-hidden', 'true');
  }

  function openAlertOverlay() {
    buildAlertOverlay();
    renderAlertOverlay();
    var ovl = document.getElementById('pbgui-alert-ovl');
    var box = document.getElementById('pbgui-alert-box');
    if (!ovl) return;
    if (box && !box.dataset.positioned) {
      var width = Math.min(Math.max(Math.round(window.innerWidth * 0.78), 320), 880);
      var height = Math.min(Math.max(Math.round(window.innerHeight * 0.78), 220), 640);
      box.style.width = width + 'px';
      box.style.height = height + 'px';
      box.style.left = Math.max(16, Math.round((window.innerWidth - width) / 2)) + 'px';
      box.style.top = Math.max(16, Math.round((window.innerHeight - height) / 2)) + 'px';
      box.dataset.positioned = 'true';
    }
    ovl.classList.add('visible');
    ovl.setAttribute('aria-hidden', 'false');
  }

  function _alertKindLabel(kind) {
    return ({ offline: 'Offline', service: 'Service', system: 'System', instance: 'Instance' })[String(kind || '')] || 'Alert';
  }

  function _formatTs(ts) {
    var value = Number(ts || 0);
    if (!value) return 'n/a';
    try { return new Date(value * 1000).toLocaleString(); } catch (_) { return 'n/a'; }
  }

  function alertThresholdLinks(item) {
    var maps = {
      system: {memory: ['mem_error_server', 'Memory'], swap: ['swap_error_server', 'Swap'],
        disk: ['disk_error_server', 'Disk'], cpu: ['cpu_error_server', 'CPU']},
      instance: {memory: ['mem_error_v7', 'Memory'], swap: ['swap_error_v7', 'Swap'],
        cpu: ['cpu_error_v7', 'CPU'], errors: ['error_error_v7', 'Errors'], tracebacks: ['traceback_error_v7', 'Tracebacks']}
    };
    var map = Object.prototype.hasOwnProperty.call(maps, item.kind) ? maps[item.kind] : null;
    if (!map) return '';
    var base = _getAppBase() + '/api/services/main_page#api-server/settings';
    var keys = Array.isArray(item.triggered_thresholds) ? item.triggered_thresholds : [];
    var links = keys.filter(function (key, index) {
      return Object.prototype.hasOwnProperty.call(map, key) && keys.indexOf(key) === index;
    }).map(function (key) {
      return '<a data-alert-settings href="' + escAttr(base + '/' + map[key][0]) + '">Adjust ' + map[key][1] + ' threshold</a>';
    });
    if (!links.length) links.push('<a data-alert-settings href="' + escAttr(base) + '">Threshold settings</a>');
    return '<div class="pbgui-alert-meta">' + links.join(' · ') + '</div>';
  }

  function renderAlertOverlay() {
    var summaryEl = document.getElementById('pbgui-alert-summary');
    var listEl = document.getElementById('pbgui-alert-list');
    var openMonitor = document.getElementById('pbgui-alert-open-monitor');
    if (openMonitor) {
      openMonitor.onclick = function (e) {
        e.preventDefault();
        closeAlertOverlay();
        var url = _getAppBase() + '/api/vps/main_page';
        window.location.href = url;
      };
    }
    if (summaryEl) {
      var s = _navAlerts.summary || { new_count: 0, ack_count: 0, total_active: 0 };
      summaryEl.textContent = s.total_active + ' active alerts, ' + s.new_count + ' new, ' + s.ack_count + ' acknowledged';
    }
    if (!listEl) return;
    var items = Array.isArray(_navAlerts.items) ? _navAlerts.items : [];
    var history = Array.isArray(_navAlerts.history) ? _navAlerts.history : [];
    var html = '';
    if (!items.length) {
      html += '<div class="pbgui-alert-empty">No active VPSMonitor alerts.</div>';
    }
    items.forEach(function (item) {
      var ack = !!item.acknowledged;
      var host = esc(item.host || '');
      var title = esc(item.summary || 'Alert');
      var details = esc(item.details || '');
      html += '<div class="pbgui-alert-item' + (ack ? '' : ' new') + '">';
      html +=   '<div class="pbgui-alert-head">';
      html +=     '<div>';
      html +=       '<div class="pbgui-alert-title">' + title + '</div>';
      html +=       '<div class="pbgui-alert-meta">';
      html +=         '<span class="pbgui-alert-pill kind">' + esc(_alertKindLabel(item.kind)) + '</span>';
      html +=         '<span class="pbgui-alert-pill ' + (ack ? 'ack' : 'new') + '">' + (ack ? 'ACK' : 'NEW') + '</span>';
      html +=         '<span>' + host + (item.name ? ' / ' + esc(item.name) : '') + '</span>';
      html +=         '<span>Seen ' + esc(_formatTs(item.first_seen_ts)) + '</span>';
      html +=       '</div>';
      html +=     '</div>';
      if (!ack) {
        html +=   '<div class="pbgui-alert-actions"><button type="button" class="pbgui-modal-btn secondary" data-alert-ack="' + escAttr(item.id) + '">Ack</button></div>';
      }
      html +=   '</div>';
      html +=   '<div class="pbgui-alert-details">' + details + '</div>' + alertThresholdLinks(item);
      html += '</div>';
    });
    if (history.length) {
      html += '<div class="pbgui-alert-section-sep"></div>';
      html += '<div class="pbgui-alert-history-title">History</div>';
      history.forEach(function (item) {
        var host = esc(item.host || '');
        var title = esc(item.summary || 'Alert');
        var details = esc(item.details || '');
        var seenTs = esc(_formatTs(item.first_seen_ts));
        var resolvedTs = esc(_formatTs(item.resolved_ts || item.last_seen_ts));
        html += '<div class="pbgui-alert-item history">';
        html +=   '<div class="pbgui-alert-head">';
        html +=     '<div>';
        html +=       '<div class="pbgui-alert-title">' + title + '</div>';
        html +=       '<div class="pbgui-alert-meta">';
        html +=         '<span class="pbgui-alert-pill kind">' + esc(_alertKindLabel(item.kind)) + '</span>';
        html +=         '<span class="pbgui-alert-pill ack">' + (item.acknowledged ? 'ACK' : 'DONE') + '</span>';
        html +=         '<span>' + host + (item.name ? ' / ' + esc(item.name) : '') + '</span>';
        html +=         '<span>Seen ' + seenTs + '</span>';
        html +=         '<span>Resolved ' + resolvedTs + '</span>';
        html +=       '</div>';
        html +=     '</div>';
        html +=   '</div>';
        html +=   '<div class="pbgui-alert-details">' + details + '</div>' + alertThresholdLinks(item);
        html += '</div>';
      });
    }
    listEl.innerHTML = html;
    listEl.querySelectorAll('[data-alert-settings]').forEach(function (link) {
      link.addEventListener('click', function () {
        closeAlertOverlay();
        if (link.href === window.location.href) window.dispatchEvent(new Event('hashchange'));
      });
    });
    listEl.querySelectorAll('[data-alert-ack]').forEach(function (btn) {
      btn.addEventListener('click', function () {
        ackAlert(btn.getAttribute('data-alert-ack') || '');
      });
    });
  }

  function updateAlertButton() {
    var btn = document.getElementById('pbgui-alert-btn');
    var badge = document.getElementById('pbgui-alert-badge');
    if (!btn || !badge) return;
    var summary = _navAlerts.summary || { new_count: 0, ack_count: 0, total_active: 0 };
    badge.textContent = String(summary.new_count || 0) + '/' + String(summary.ack_count || 0);
    badge.classList.toggle('has-new', !!summary.new_count);
  }

  function fetchAlerts() {
    if (document.visibilityState !== 'visible' || _alertsRequest) return;
    var controller = new AbortController();
    _alertsRequest = controller;
    var generation = ++_alertsGeneration;
    var apiOrigin = _getAppBase();
    return fetch(apiOrigin + '/api/vps/alerts', authOptions({ cache: 'no-store', signal: controller.signal }))
      .then(function (resp) {
        if (!resp.ok) throw new Error('alerts failed');
        return resp.json();
      })
      .then(function (data) {
        if (generation !== _alertsGeneration || document.visibilityState !== 'visible') return;
        _navAlerts = data || { items: [], history: [], summary: { new_count: 0, ack_count: 0, total_active: 0 } };
        updateAlertButton();
        var ovl = document.getElementById('pbgui-alert-ovl');
        if (ovl && ovl.classList.contains('visible')) renderAlertOverlay();
      })
      .catch(function () {})
      .finally(function () {
        if (_alertsRequest === controller) _alertsRequest = null;
      });
  }

  function scheduleAlerts() {
    _alertsStarted = true;
    clearInterval(_alertsTimer);
    _alertsTimer = document.visibilityState === 'visible' ? setInterval(fetchAlerts, 10000) : null;
  }

  function stopAlerts() {
    clearInterval(_alertsTimer);
    _alertsTimer = null;
    ++_alertsGeneration;
    if (_alertsRequest) _alertsRequest.abort();
    _alertsRequest = null;
  }

  document.addEventListener('visibilitychange', function () {
    if (!_alertsStarted) return;
    stopAlerts();
    if (document.visibilityState === 'visible') {
      fetchAlerts();
      scheduleAlerts();
    }
  });
  window.addEventListener('pagehide', stopAlerts);
  window.addEventListener('pageshow', function (event) {
    if (_alertsStarted && event.persisted) {
      fetchAlerts();
      scheduleAlerts();
    }
  });

  function ackAlert(alertId) {
    var apiOrigin = _getAppBase();
    fetch(apiOrigin + '/api/vps/alerts/ack', authOptions({
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ id: alertId })
    }))
      .then(function (resp) {
        if (!resp.ok) throw new Error('ack failed');
        return resp.json();
      })
      .then(function (data) {
        _navAlerts = data || _navAlerts;
        updateAlertButton();
        renderAlertOverlay();
      })
      .catch(function () {});
  }

  function ackAllAlerts() {
    var apiOrigin = _getAppBase();
    fetch(apiOrigin + '/api/vps/alerts/ack-all', authOptions({ method: 'POST' }))
      .then(function (resp) {
        if (!resp.ok) throw new Error('ack-all failed');
        return resp.json();
      })
      .then(function (data) {
        _navAlerts = data || _navAlerts;
        updateAlertButton();
        renderAlertOverlay();
      })
      .catch(function () {});
  }

  function _bindPanelDrag(panel, headerId, closeIds) {
    var hdr = document.getElementById(headerId);
    if (!hdr || hdr._dragBound) return;
    hdr._dragBound = true;
    var ignoreIds = Array.isArray(closeIds) ? closeIds : [];
    hdr.addEventListener('mousedown', function(e) {
      if (ignoreIds.indexOf(e.target.id) >= 0) return;
      var rect = panel.getBoundingClientRect();
      panel.style.left = rect.left + 'px'; panel.style.top = rect.top + 'px';
      panel.style.right = 'auto'; panel.style.bottom = 'auto';
      var sX = e.clientX, sY = e.clientY, sL = rect.left, sT = rect.top;
      function onMove(e) {
        panel.style.left = (sL + e.clientX - sX) + 'px';
        panel.style.top  = (sT + e.clientY - sY) + 'px';
      }
      function onUp() {
        document.removeEventListener('mousemove', onMove);
        document.removeEventListener('mouseup', onUp);
      }
      document.addEventListener('mousemove', onMove);
      document.addEventListener('mouseup', onUp);
      e.preventDefault();
    });
  }

  function _bindPanelResize(panel, minWidth, minHeight) {
    if (panel._resizeBound) return;
    panel._resizeBound = true;
    var minW = Number(minWidth || 240);
    var minH = Number(minHeight || 150);
    panel.querySelectorAll('.pnr').forEach(function(handle) {
      handle.addEventListener('mousedown', function(e) {
        e.preventDefault(); e.stopPropagation();
        var dir = handle.dataset.dir;
        var rect = panel.getBoundingClientRect();
        panel.style.left = rect.left + 'px'; panel.style.top = rect.top + 'px';
        panel.style.right = 'auto'; panel.style.bottom = 'auto';
        panel.style.width = rect.width + 'px'; panel.style.height = rect.height + 'px';
        var sX = e.clientX, sY = e.clientY;
        var sL = rect.left, sT = rect.top, sW = rect.width, sH = rect.height;
        function onMove(e) {
          var dx = e.clientX - sX, dy = e.clientY - sY;
          var nL = sL, nT = sT, nW = sW, nH = sH;
          if (dir.indexOf('w') >= 0) { nL = sL + dx; nW = sW - dx; }
          if (dir.indexOf('e') >= 0) { nW = sW + dx; }
          if (dir.indexOf('n') >= 0) { nT = sT + dy; nH = sH - dy; }
          if (dir.indexOf('s') >= 0) { nH = sH + dy; }
          if (nW < minW) { if (dir.indexOf('w') >= 0) nL = sL + sW - minW; nW = minW; }
          if (nH < minH) { if (dir.indexOf('n') >= 0) nT = sT + sH - minH; nH = minH; }
          nL = Math.max(0, Math.min(nL, window.innerWidth - minW));
          nT = Math.max(0, Math.min(nT, window.innerHeight - minH));
          nW = Math.min(nW, window.innerWidth - nL);
          nH = Math.min(nH, window.innerHeight - nT);
          panel.style.left = nL + 'px'; panel.style.top = nT + 'px';
          panel.style.width = nW + 'px'; panel.style.height = nH + 'px';
        }
        function onUp() {
          document.removeEventListener('mousemove', onMove);
          document.removeEventListener('mouseup', onUp);
        }
        document.addEventListener('mousemove', onMove);
        document.addEventListener('mouseup', onUp);
      });
    });
  }

  function _bindNotifyDrag(panel) {
    _bindPanelDrag(panel, 'pbgui-notify-hdr', ['pbgui-notify-close']);
  }

  function _bindNotifyResize(panel) {
    _bindPanelResize(panel, 240, 150);
  }

  function buildAbout() {
    if (document.getElementById('pbgui-about-ovl')) return;
    var c = cfg();
    var ver    = esc(c.version || '');
    var serial = esc(c.serial  || '');
    var html = '<div id="pbgui-about-ovl">'
      + '<div id="pbgui-about-box">'
      +   '<div class="pbgui-ovl-header">'
      +     '<span class="pbgui-ovl-title">&#x2139;&#xFE0F; About PBGui</span>'
      +     '<button class="pbgui-ovl-close" id="pbgui-about-close">&#x2715;</button>'
      +   '</div>'
      +   '<div id="pbgui-about-body">'
      +     '<img width="72" height="72" alt="PBGui" style="margin-bottom:1.1rem" src="' + escAttr(_appPath(LOGO_PATH)) + '">'
      +     '<div id="pbgui-about-ver">PBGui ' + ver + '</div>'
      +     (serial ? '<div id="pbgui-about-serial">API Serial ' + serial + '</div>' : '')
      +     '<div id="pbgui-about-tag">Passivbot GUI &mdash; by msei99</div>'
      +     '<div class="pbgui-about-divider"></div>'
      +     '<div class="pbgui-about-links">'
      +       '<a class="pbgui-about-link kofi" href="https://ko-fi.com/Y8Y216Q3QS" target="_blank" rel="noopener">&#9749; Support on Ko-fi</a>'
      +       '<a class="pbgui-about-link github" href="https://github.com/msei99/pbgui" target="_blank" rel="noopener">&#128279; GitHub Repository</a>'
      +       '<a class="pbgui-about-link readme" href="https://github.com/msei99/pbgui#readme" target="_blank" rel="noopener">&#128196; README</a>'
      +     '</div>'
      +   '</div>'
      +   '<div id="pbgui-about-footer">Open-source &bull; MIT License</div>'
      + '</div></div>';

    var wrapper = document.createElement('div');
    wrapper.innerHTML = html;
    document.body.appendChild(wrapper.firstChild);
  }

  function buildConfirmOverlay() {
    if (document.getElementById('pbgui-confirm-ovl')) return;
    var wrapper = document.createElement('div');
    wrapper.innerHTML = ''
      + '<div id="pbgui-confirm-ovl" aria-hidden="true">'
      +   '<div id="pbgui-confirm-box" role="dialog" aria-modal="true" aria-labelledby="pbgui-confirm-title">'
      +     '<div class="pbgui-ovl-header">'
      +       '<span class="pbgui-ovl-title" id="pbgui-confirm-title">Confirm action</span>'
      +       '<button class="pbgui-ovl-close" id="pbgui-confirm-close">&#x2715;</button>'
      +     '</div>'
      +     '<div id="pbgui-confirm-body">'
      +       '<div id="pbgui-confirm-msg"></div>'
      +       '<div id="pbgui-confirm-detail" hidden></div>'
      +       '<div id="pbgui-confirm-actions">'
      +         '<button type="button" class="pbgui-modal-btn secondary" id="pbgui-confirm-cancel">Cancel</button>'
      +         '<button type="button" class="pbgui-modal-btn primary" id="pbgui-confirm-accept">Confirm</button>'
      +       '</div>'
      +     '</div>'
      +   '</div>'
      + '</div>';
    document.body.appendChild(wrapper.firstChild);

    var overlay = document.getElementById('pbgui-confirm-ovl');
    var closeBtn = document.getElementById('pbgui-confirm-close');
    var cancelBtn = document.getElementById('pbgui-confirm-cancel');
    var acceptBtn = document.getElementById('pbgui-confirm-accept');
    if (closeBtn) closeBtn.addEventListener('click', function () { closeNavConfirm(false); });
    if (cancelBtn) cancelBtn.addEventListener('click', function () { closeNavConfirm(false); });
    if (acceptBtn) acceptBtn.addEventListener('click', function () { closeNavConfirm(true); });
  }

  function closeNavConfirm(confirmed) {
    var overlay = document.getElementById('pbgui-confirm-ovl');
    if (overlay) {
      overlay.classList.remove('visible');
      overlay.setAttribute('aria-hidden', 'true');
    }
    var resolver = _navConfirmResolve;
    var returnFocus = _navConfirmReturnFocus;
    _navConfirmResolve = null;
    _navConfirmReturnFocus = null;
    if (returnFocus && typeof returnFocus.focus === 'function') {
      try { returnFocus.focus(); } catch (_) {}
    }
    if (typeof resolver === 'function') resolver(Boolean(confirmed));
  }

  function showNavConfirm(options) {
    options = options || {};
    buildConfirmOverlay();
    var overlay = document.getElementById('pbgui-confirm-ovl');
    var title = document.getElementById('pbgui-confirm-title');
    var message = document.getElementById('pbgui-confirm-msg');
    var detail = document.getElementById('pbgui-confirm-detail');
    var cancelBtn = document.getElementById('pbgui-confirm-cancel');
    var acceptBtn = document.getElementById('pbgui-confirm-accept');
    if (!overlay || !title || !message || !detail || !cancelBtn || !acceptBtn) {
      logUiNotification('Confirmation dialog unavailable. Reload the page and try again.', 'err');
      return Promise.resolve(false);
    }

    if (typeof _navConfirmResolve === 'function') {
      var previousResolve = _navConfirmResolve;
      _navConfirmResolve = null;
      previousResolve(false);
    }

    title.textContent = String(options.title || 'Confirm action');
    message.textContent = String(options.message || 'Are you sure?');
    acceptBtn.textContent = String(options.confirmText || 'Confirm');
    cancelBtn.textContent = String(options.cancelText || 'Cancel');
    var detailText = String(options.detail || '').trim();
    detail.textContent = detailText;
    detail.hidden = !detailText;
    _navConfirmReturnFocus = document.activeElement;

    return new Promise(function (resolve) {
      _navConfirmResolve = resolve;
      overlay.classList.add('visible');
      overlay.setAttribute('aria-hidden', 'false');
      acceptBtn.focus();
    });
  }

  /* ════════════════════════════════════
     FASTAPI DIRECT ROUTES
     Pages served directly by FastAPI.
     Key = nav page id, value = path under the API origin.
     ════════════════════════════════════ */
  var FASTAPI_PAGES = {
    '/':                 '/api/auth/main_page',
    'dashboards':        '/api/dashboard/main_page',
    'info_coin_data':    '/api/coin-data/main_page',
    'info_market_data_fastapi': '/api/market-data/main_page',
    'info_hl_limits':  '/api/vps-manager/hyperliquid-limits/main_page',
    'info_ai_chat':      '/api/ai/main_page',
    'info_debug_export': '/api/debug/main_page',
    'system_api_keys':   '/api/api-keys/main_page',
    'system_profit_sweep': '/api/profit-sweep/main_page',
    'system_transfers':  '/api/profit-sweep/transfers/main_page',
    'system_cluster':    '/api/cluster/main_page',
    'system_vps_manager_fastapi': '/api/vps-manager/main_page',
    'system_logging':     '/api/logging/main_page',
    'system_vps_monitor': '/api/vps/main_page',
    'system_services':    '/api/services/main_page',
    'system_db_tools':    '/api/db-tools/main_page',
    'system_storage':     '/api/storage/main_page',
    'help':               '/app/help.html?v=1806',
    'v7_run':             '/api/v7/main_page',
    'v7_backtest':        '/api/backtest-v7/main_page',
    'v7_optimize':        '/api/optimize-v7/main_page',
    'v7_pareto_explorer': '/api/pareto-explorer/main_page',
    'v7_strategy_explorer': '/api/strategy-explorer/main_page',
    'info_balance_calc':  '/api/balance-calc/main_page',
    'v9_run':             '/api/v9/main_page',
    'v9_backtest':        '/api/backtest-v9/main_page',
    'v9_optimize':        '/api/optimize-v9/main_page',
    'v9_editor':          '/api/pb9/main_page',
    'v8_run':             '/api/v8/main_page',
    'v8_backtest':        '/api/backtest-v8/main_page',
    'v8_optimize':        '/api/optimize-v8/main_page',
    'v8_strategy_explorer': '/api/strategy-explorer-v8/main_page',
    'v8_pareto_explorer': '/api/pareto-explorer/main_page?optimize_version=v8',
    'v9_strategy_explorer': '/api/strategy-explorer-v9/main_page',
    'v9_pareto_explorer': '/api/pareto-explorer/main_page?optimize_version=v9'
  };

  /* Every registered page must resolve to an existing EN/DE shared-help topic. */
  var GUIDE_TOPICS = {
    'info_debug_export': '50_debug_export',
    '/':                           '19_welcome',
    'dashboards':                  '33_dashboard',
    'info_coin_data':              '27_coin_data',
    'info_market_data_fastapi':    '26_market_data',
    'info_hl_limits':             '49_hyperliquid_limits',
    'info_ai_chat':                 '45_ai_chat',
    'system_api_keys':             '20_api_keys',
    'system_profit_sweep':          '46_profit_sweep',
    'system_transfers':             '47_transfers',
    'system_cluster':              '39_cluster_sync',
    'system_vps_manager_fastapi':  '32_vps_manager',
    'system_logging':              '31_logging',
    'system_vps_monitor':          '29_vps_monitor',
    'system_services':             '23_services_overview',
    'system_db_tools':             '41_db_tools',
    'system_storage':              '51_storage',
    'help':                        '00_overview',
    'v7_run':                      '34_pbv7_run',
    'v7_backtest':                 '35_pbv7_backtest',
    'v7_optimize':                 '36_pbv7_optimize',
    'v7_pareto_explorer':          '37_pareto_explorer',
    'v7_strategy_explorer':        '00_strategy_explorer_help',
    'info_balance_calc':           '38_balance_calc',
    'v9_run':                      '53_pbv9_run',
    'v9_backtest':                 '54_pbv9_backtest',
    'v9_optimize':                 '55_pbv9_optimize',
    'v9_editor':                   '52_pbv9_editor',
    'v8_run':                      '44_pbv8_run',
    'v8_backtest':                 '42_pbv8_backtest',
    'v8_optimize':                 '43_pbv8_optimize',
    'v8_strategy_explorer':        '00_strategy_explorer_help',
    'v8_pareto_explorer':          '37_pareto_explorer',
    'v9_strategy_explorer':        '00_strategy_explorer_help',
    'v9_pareto_explorer':          '37_pareto_explorer'
  };

  function syncHelpOverlayState() {
    var legacyHelpOvl = document.getElementById('help-ovl');
    var sharedHelpOvl = document.getElementById('pbgui-shared-help-ovl');
    var isVisible = !!(
      (legacyHelpOvl && legacyHelpOvl.classList.contains('visible')) ||
      (sharedHelpOvl && sharedHelpOvl.classList.contains('visible'))
    );
    document.body.classList.toggle('pbgui-help-open', isVisible);
  }

  function ensureSharedHelpOverlay() {
    var helpOvl = document.getElementById('help-ovl');
    if (!helpOvl) {
      syncHelpOverlayState();
      return null;
    }

    var actions = helpOvl.querySelector('.ovl-header-actions');
    var closeBtn = document.getElementById('help-close') || helpOvl.querySelector('.ovl-close');
    var maxBtn = document.getElementById('help-maximize') || helpOvl.querySelector('.ovl-tool[data-role="maximize"]');

    if (actions && !maxBtn) {
      maxBtn = document.createElement('button');
      maxBtn.type = 'button';
      maxBtn.id = 'help-maximize';
      maxBtn.className = 'ovl-tool';
      maxBtn.setAttribute('data-role', 'maximize');
      maxBtn.setAttribute('aria-pressed', 'false');
      maxBtn.setAttribute('title', 'Fit to browser window');
      maxBtn.textContent = '⛶';
      if (closeBtn && closeBtn.parentNode === actions) actions.insertBefore(maxBtn, closeBtn);
      else actions.appendChild(maxBtn);
    }

    function syncMaximizeButton() {
      if (!maxBtn) return;
      var isMaximized = helpOvl.classList.contains('is-maximized');
      maxBtn.setAttribute('aria-pressed', isMaximized ? 'true' : 'false');
      maxBtn.setAttribute('title', isMaximized ? 'Restore window size' : 'Fit to browser window');
      maxBtn.textContent = isMaximized ? '❐' : '⛶';
    }

    function setMaximized(nextValue) {
      var shouldMaximize = !!nextValue;
      var isMaximized = helpOvl.classList.contains('is-maximized');
      if (shouldMaximize === isMaximized) {
        syncMaximizeButton();
        return;
      }
      if (shouldMaximize) {
        helpOvl._pbguiHelpRestoreBounds = {
          left: helpOvl.style.left || '',
          top: helpOvl.style.top || '',
          right: helpOvl.style.right || '',
          bottom: helpOvl.style.bottom || '',
          width: helpOvl.style.width || '',
          height: helpOvl.style.height || '',
          transform: helpOvl.style.transform || ''
        };
        helpOvl.classList.add('is-maximized');
        if (window.innerWidth <= 720) {
          helpOvl.style.left = '7px';
          helpOvl.style.top = '59px';
          helpOvl.style.right = '7px';
          helpOvl.style.bottom = '7px';
        } else {
          helpOvl.style.left = '12px';
          helpOvl.style.top = '64px';
          helpOvl.style.right = '12px';
          helpOvl.style.bottom = '12px';
        }
        helpOvl.style.width = 'auto';
        helpOvl.style.height = 'auto';
        helpOvl.style.transform = 'none';
      } else {
        helpOvl.classList.remove('is-maximized');
        var saved = helpOvl._pbguiHelpRestoreBounds || {};
        helpOvl.style.left = saved.left || '';
        helpOvl.style.top = saved.top || '';
        helpOvl.style.right = saved.right || '';
        helpOvl.style.bottom = saved.bottom || '';
        helpOvl.style.width = saved.width || '';
        helpOvl.style.height = saved.height || '';
        helpOvl.style.transform = saved.transform || '';
      }
      syncMaximizeButton();
    }

    if (maxBtn && !maxBtn.dataset.pbguiHelpMaxBound) {
      maxBtn.dataset.pbguiHelpMaxBound = '1';
      maxBtn.addEventListener('click', function (event) {
        event.preventDefault();
        setMaximized(!helpOvl.classList.contains('is-maximized'));
      });
    }

    if (!helpOvl.dataset.pbguiHelpStateObserved) {
      helpOvl.dataset.pbguiHelpStateObserved = '1';
      new MutationObserver(function () {
        syncHelpOverlayState();
      }).observe(helpOvl, { attributes: true, attributeFilter: ['class'] });
    }

    syncMaximizeButton();
    syncHelpOverlayState();
    return helpOvl;
  }

  /* ════════════════════════════════════
     EVENT HANDLERS
     ════════════════════════════════════ */
  function setupHandlers() {
    var c = cfg();
    var guideTopic = GUIDE_TOPICS[c.current] || '00_overview';
    installNotificationHooks();
    if (!window.PBGuiSupportDiagnostics) {
      var debugStorage = 'pbgui.debug.browser-events', browserEvents = [];
      try { browserEvents = JSON.parse(sessionStorage.getItem(debugStorage) || '[]').filter(function (item) {
        return item && ['javascript_error','unhandled_rejection'].includes(item.kind)
          && /^[A-Za-z0-9_.-]{0,120}$/.test(item.file || '') && typeof item.time === 'number';
      }).slice(-50).map(function (item) { return {kind:item.kind,file:item.file || '',line:Number(item.line)||0,column:Number(item.column)||0,time:item.time}; }); } catch (_) {}
      function captureBrowserEvent(event) {
        var file = '';
        try { var source = new URL(event.filename || '', location.href); if (source.pathname.indexOf('/app/') >= 0) file = source.pathname.split('/').pop(); } catch (_) {}
        browserEvents.push({kind:event.type === 'error' ? 'javascript_error' : 'unhandled_rejection',
          file:/^[A-Za-z0-9_.-]{0,120}$/.test(file) ? file : '', line:Number(event.lineno)||0,
          column:Number(event.colno)||0,time:Date.now()});
        browserEvents = browserEvents.slice(-50);
        try { sessionStorage.setItem(debugStorage,JSON.stringify(browserEvents)); } catch (_) {}
      }
      window.addEventListener('error', captureBrowserEvent);
      window.addEventListener('unhandledrejection', captureBrowserEvent);
      window.PBGuiSupportDiagnostics = {snapshot:function(){return {events:browserEvents.slice(),
        viewport:{width:innerWidth,height:innerHeight},language:/^[A-Za-z-]{2,20}$/.test(navigator.language) ? navigator.language : 'unknown',browser:(navigator.userAgent.match(/(?:Firefox|Edg|Chrome|Version)\/[0-9.]+/) || ['unknown'])[0]};}};
    }

    /* URL construction uses the application base; origin checks stay origin-only. */
    var apiOrigin = _getAppBase();

    function navTo(page) {
      if (!page) return;

      /* Direct FastAPI page */
      if (FASTAPI_PAGES[page] && apiOrigin) {
        var faUrl = apiOrigin + FASTAPI_PAGES[page];
        untilNavigation(beginPending('Opening page…'));
        window.location.href = faUrl;
        return;
      }

      console.warn('[pbgui_nav] Unknown PBGui page "' + page + '".');
      logUiNotification('Navigation unavailable - page is not registered.', 'warn');
      showNavMessage('Navigation unavailable — page is not registered.');
    }

    function showNavMessage(message) {
      var msg = document.createElement('div');
      msg.style.cssText = 'position:fixed;top:60px;left:50%;transform:translateX(-50%);z-index:9999;background:#ef444480;color:#fff;padding:.6rem 1.2rem;border-radius:8px;font-size:.85rem;pointer-events:none;';
      msg.textContent = message;
      document.body.appendChild(msg);
      setTimeout(function() { msg.remove(); }, 4000);
    }

    /* nav item clicks */
    document.querySelectorAll('.nav-item[data-page]').forEach(function (el) {
      el.addEventListener('click', function (e) {
        e.preventDefault();
        navTo(el.getAttribute('data-page'));
      });
    });

    /* group dropdown toggles */
    document.querySelectorAll('.nav-group-btn').forEach(function (btn) {
      btn.addEventListener('pointerenter', function (e) {
        if (e.pointerType !== 'mouse') return;
        var grp = btn.closest('.nav-group');
        if (grp.classList.contains('open') || !document.querySelector('.nav-group.open')) return;
        document.querySelectorAll('.nav-group.open').forEach(function (g) { g.classList.remove('open'); });
        grp.classList.add('open');
      });
      btn.addEventListener('click', function (e) {
        e.stopPropagation();
        var grp = btn.closest('.nav-group');
        var wasOpen = grp.classList.contains('open');
        document.querySelectorAll('.nav-group.open').forEach(function (g) { g.classList.remove('open'); });
        if (!wasOpen) grp.classList.add('open');
      });
    });

    /* close dropdowns on outside click */
    document.addEventListener('click', function () {
      document.querySelectorAll('.nav-group.open').forEach(function (g) { g.classList.remove('open'); });
    });

    /* logo click → navigate to Welcome */
    var logo = document.getElementById('nav-logo');
    if (logo) logo.addEventListener('click', function (e) { e.preventDefault(); navTo('/'); });

    ensureSharedHelpOverlay();

    /* Guide button → keep the current page and lazy-load the shared Help overlay. */
    var guideBtn = document.getElementById('pbgui-guide-btn');
    if (guideBtn) guideBtn.addEventListener('click', function () {
      var opener = window.PBGUI_HELP_OPENER;
      if (typeof opener === 'function') {
        ensureSharedHelpOverlay();
        opener();
        ensureSharedHelpOverlay();
        return;
      }
      if (window.PBGuiSharedHelp && typeof window.PBGuiSharedHelp.open === 'function') {
        window.PBGuiSharedHelp.open(guideTopic);
        return;
      }

      guideBtn.disabled = true;
      var guideDone = beginPending('Opening Guide…', 40);
      var script = document.createElement('script');
      script.src = _appPath('/app/js/shared_help_overlay.js?v=12');
      script.onload = function () {
        guideDone();
        guideBtn.disabled = false;
        if (window.PBGuiSharedHelp && typeof window.PBGuiSharedHelp.open === 'function') {
          window.PBGuiSharedHelp.open(guideTopic);
          return;
        }
        navTo('help');
      };
      script.onerror = function () {
        guideDone();
        guideBtn.disabled = false;
        navTo('help');
      };
      document.head.appendChild(script);
    });

    /* Notify button → open inline floating log panel */
    var notifyBtn = document.getElementById('pbgui-notify-btn');
    if (notifyBtn) notifyBtn.addEventListener('click', function () { toggleNotifyPanel(); });
    var notifyClose = document.getElementById('pbgui-notify-close');
    if (notifyClose) notifyClose.addEventListener('click', function () { closeNotifyPanel(); });
    buildAlertOverlay();
    var alertBtn = document.getElementById('pbgui-alert-btn');
    if (alertBtn) alertBtn.addEventListener('click', function () { openAlertOverlay(); });
    fetchAlerts();
    scheduleAlerts();

    var aiBtn = document.getElementById('pbgui-ai-btn');
    window.PBGuiAI = window.PBGuiAI || {};
    var aiLoad, aiOpening;
    var aiStyles = new Set();
    var aiScripts = new Map();
    function addAIStyle(path) {
      if (aiStyles.has(path)) return;
      aiStyles.add(path);
      var link = document.createElement('link');
      link.rel = 'stylesheet';
      link.href = _appPath(path);
      link.onerror = function () { aiStyles.delete(path); link.remove(); };
      document.head.appendChild(link);
    }

    function loadAIDrawer() {
      if (aiLoad) return aiLoad;
      // Fetch in parallel, execute in dependency order. Never execute the
      // drawer after a required script failed or omitted its expected export.
      var deps = [
        ['PBGuiDialogs', '/app/js/pbgui_dialogs.js?v=12'],
        ['marked', '/app/vendor/marked.min.js?v=1'],
        ['DOMPurify', '/app/vendor/purify.min.js?v=1'],
        ['PBGuiAIMessageView', '/app/js/ai_message_view.js?v=2'],
        ['PBGuiAIResearch', '/app/js/ai_research.js?v=9'],
        ['PBGuiAIUsage', '/app/js/ai_usage.js?v=3'],
        ['PBGuiJevTransferPreview', '/app/js/jev_transfer_preview.js?v=2'],
        ['PBGuiAIModelSearch', '/app/js/ai_model_search.js?v=15'],
        ['PBGuiAI', '/app/js/ai_drawer.js?v=143']
      ];
      function ready(name) {
        if (name === 'PBGuiAI') return typeof window.PBGuiAI.open === 'function' &&
          typeof window.PBGuiAI.getSelection === 'function';
        if (name === 'PBGuiDialogs') return typeof window.PBGuiDialogs?.confirm === 'function';
        return !!window[name];
      }
      if (ready('PBGuiAI')) return Promise.resolve();
      addAIStyle('/app/css/ai_drawer.css?v=37');
      if (!window.PBGuiAIMessageView) addAIStyle('/app/css/ai_message_view.css?v=1');
      if (!window.PBGuiAIResearch) addAIStyle('/app/css/ai_research.css?v=3');
      var missing = deps.filter(function (entry) { return !ready(entry[0]); });
      var hints = missing.slice(1).map(function (entry) {
        var link = document.createElement('link');
        link.rel = 'preload';
        link.as = 'script';
        link.href = _appPath(entry[1]);
        document.head.appendChild(link);
        return link;
      });
      aiLoad = new Promise(function (resolve, reject) {
        var script;
        var timeout = setTimeout(fail, 15000);
        function fail() {
          clearTimeout(timeout);
          // Removing a script cannot stop an in-flight download executing.
          // Detach this attempt, but let the next click join the same download.
          script.onload = script.onerror = null;
          reject(new Error('PBGui AI could not be loaded. Click AI to retry.'));
        }
        function next() {
          if (!missing.length) {
            clearTimeout(timeout);
            resolve();
            return;
          }
          var entry = missing.shift();
          var path = entry[1];
          var loading = aiScripts.get(path);
          script = loading || document.createElement('script');
          if (!loading) {
            aiScripts.set(path, script);
            script.src = _appPath(path);
            script.addEventListener('load', function () { aiScripts.delete(path); }, {once:true});
            script.addEventListener('error', function () { aiScripts.delete(path); }, {once:true});
          }
          script.onload = script.onerror = function () {
            script.onload = script.onerror = null;
            if (!ready(entry[0])) {
              script.remove();
              if (entry[0] !== 'PBGuiDialogs') return fail();
            }
            next();
          };
          if (!loading) document.head.appendChild(script);
        }
        next();
      }).finally(function () {
        hints.forEach(function (link) { link.remove(); });
        aiLoad = null;
      }).then(function () { window.dispatchEvent(new Event('pbgui:ai-ready')); });
      return aiLoad;
    }
    if (aiBtn) aiBtn.addEventListener('click', async function () {
      if (aiOpening) return;
      if (typeof window.PBGuiAI.toggle === 'function') return window.PBGuiAI.toggle();
      aiOpening = true;
      aiBtn.setAttribute('aria-busy', 'true');
      var done = beginPending('Opening AI…');
      try {
        await loadAIDrawer();
        window.PBGuiAI.open();
      } catch (error) {
        console.error('AI drawer opening failed', error);
        showNavMessage('PBGui AI could not be opened. Click AI to retry.');
      } finally {
        aiOpening = false;
        aiBtn.setAttribute('aria-busy', 'false');
        done();
      }
    });
    window.PBGuiAI.ensureSelection = async function () {
      if (!window.PBGuiAI.getSelection) await loadAIDrawer();
      return window.PBGuiAI.getSelection();
    };
    var pendingAIAction = new URL(window.location.href).searchParams.get('pbgui_ai_action') === '1';
    if (aiBtn && pendingAIAction) {
      var cleanUrl = new URL(window.location.href);
      cleanUrl.searchParams.delete('pbgui_ai_action');
      window.history.replaceState(window.history.state, '', cleanUrl.pathname + cleanUrl.search + cleanUrl.hash);
      try {
        window.PBGuiAI.compareChat = window.sessionStorage.getItem('pbgui.ai.compare-chat');
        window.sessionStorage.removeItem('pbgui.ai.compare-chat');
      } catch (_) {}
      aiBtn.click();
    } else if (aiBtn) {
      var aiUserInteracted = false;
      aiBtn.addEventListener('click', function (event) {
        if (event.isTrusted) aiUserInteracted = true;
      });
      fetch(_getAppBase() + '/api/ai/preferences', {
        credentials: 'same-origin',
        cache: 'no-store'
      }).then(function (response) {
        if (!response.ok) return null;
        return response.json();
      }).then(function (preferences) {
        if (preferences && preferences.drawer_open === true && !aiUserInteracted) aiBtn.click();
      }).catch(function () {});
    }

    /* About button → show overlay */
    var aboutBtn = document.getElementById('pbgui-about-btn');
    var aboutOvl = document.getElementById('pbgui-about-ovl');
    var aboutClose = document.getElementById('pbgui-about-close');
    if (aboutBtn && aboutOvl) {
      aboutBtn.addEventListener('click', function () { aboutOvl.classList.add('visible'); });
      if (aboutClose) aboutClose.addEventListener('click', function () { aboutOvl.classList.remove('visible'); });
    }

    var logoutBtn = document.getElementById('pbgui-logout-btn');
    if (logoutBtn) {
      logoutBtn.style.display = c.authenticated ? 'inline-flex' : 'none';
      logoutBtn.addEventListener('click', function () { performLogout(); });
    }

    /* Escape closes one overlay, in stacking order. */
    document.addEventListener('keydown', function (e) {
      var confirmOvl = document.getElementById('pbgui-confirm-ovl');
      if (e.key === 'Escape') {
        // Shared dialogs may run before or after this handler. Respect both orders.
        var sharedDialog = document.getElementById('pbgui-dialog-ovl');
        if (e.defaultPrevented || (sharedDialog && sharedDialog.classList.contains('visible'))) return;
        if (confirmOvl && confirmOvl.classList.contains('visible')) {
          closeNavConfirm(false);
          return;
        }
        var alertOvl = document.getElementById('pbgui-alert-ovl');
        if (alertOvl && alertOvl.classList.contains('visible')) {
          closeAlertOverlay();
          return;
        }
        if (aboutOvl && aboutOvl.classList.contains('visible')) {
          aboutOvl.classList.remove('visible');
          return;
        }
        // The separate Guide owns Escape while its overlay is open.
        var helpOvl = document.getElementById('pbgui-shared-help-ovl');
        if (helpOvl && helpOvl.classList.contains('visible')) return;
        var notifyPanel = document.getElementById('pbgui-notify-panel');
        if (_notifyOpenRequested || (notifyPanel && notifyPanel.classList.contains('visible'))) {
          closeNotifyPanel({ restoreFocus: true });
          return;
        }
      }
      if (e.key === 'Enter' && confirmOvl && confirmOvl.classList.contains('visible')) {
        if (e.target && e.target.id === 'pbgui-confirm-cancel') return;
        e.preventDefault();
        closeNavConfirm(true);
      }
    });

    function vastRestartContext(status, services) {
      var hasVast = services.some(function (item) {
        return item && (item.service === 'VastPool' || item.service === 'VastSupervisor');
      });
      if (!hasVast) return '';
      var activity = status && status.vast_activity;
      if (!activity || activity.state === 'unknown') {
        return ' Vast activity could not be verified. This entry describes local service code, not a GPU rental.';
      }
      if (activity.state === 'active') {
        return ' Active Vast.ai GPU rentals continue on their remote hosts. Local monitoring and result sync may pause briefly during restart.';
      }
      if (activity.state === 'queued') {
        return ' Local queue records show no active GPU rentals. Queued cloud jobs remain queued while the local scheduler restarts.';
      }
      return ' Local queue records show no active GPU rentals or queued cloud jobs. Idle Vast controllers will also be updated without starting a rental.';
    }

    /* Restart button */
    var restartBtn = document.getElementById('pbgui-restart-btn');
    if (restartBtn) {
      restartBtn.addEventListener('click', function () {
        if (_restartInFlight || _restartConfirmPending) return;
        var blocked = restartBtn.getAttribute('data-restart-blocked') === '1';
        var blockReason = restartBtn.getAttribute('data-restart-block-reason') || '';
        var restartServices = Array.isArray(_restartStatus.restart_services) ? _restartStatus.restart_services : [];
        var restartLabels = visibleRestartServices(_restartStatus, restartServices).map(function (item) {
          return String((item || {}).label || (item || {}).service || '').trim();
        }).filter(Boolean);
        var restartDetail = restartLabels.length
          ? 'Local services running outdated code: ' + restartLabels.join(', ') + '. The API server restarts last and the page reconnects automatically.'
          : 'The API server restarts and the page reconnects automatically.';
        if (blocked) restartDetail += ' Restart will wait for protected work: ' + blockReason;
        restartDetail += vastRestartContext(_restartStatus, restartServices);
        _restartConfirmPending = true;
        showNavConfirm({
          title: 'Restart PBGui services',
          message: 'Restart all PBGui services running outdated code?',
          detail: restartDetail,
          confirmText: 'Restart'
        }).then(function (confirmed) {
          _restartConfirmPending = false;
          if (!confirmed) return;
          _restartInFlight = true;
          var previousInstance = _restartStatus.api_instance_id || '';
          var targetSerial = _restartStatus.current_serial;
          var origin2 = _getAppBase();
          restartBtn.disabled = true;
          restartBtn.classList.add('disabled');
          restartBtn.innerHTML = '<span class="nav-restart-dot"></span>Restarting...';
          showRestartOverlay(origin2, restartServices, previousInstance, true, targetSerial);
          fetch(origin2 + '/api/server-restart', authOptions({ method: 'POST' })).then(function(resp) {
            if (!resp.ok) {
              return resp.json().catch(function () { return {}; }).then(function (data) {
                var detail = (data && data.detail) ? String(data.detail) : 'Restart failed.';
                var error = new Error(detail);
                error.restartRejected = true;
                throw error;
              });
            }
            return resp.json().catch(function () { return {}; });
          }).then(function(data) {
            showRestartOverlay(origin2, data && Array.isArray(data.restart_services) ? data.restart_services : [], (data && data.api_instance_id) || previousInstance, false, targetSerial);
            if (data && data.restart_request && data.restart_request.state === 'waiting') {
              var queuedStatus = document.getElementById('pbgui-restart-status');
              if (queuedStatus) queuedStatus.textContent = 'Restart queued — waiting: ' +
                (data.restart_request.reason || 'Protected work is still running.') + ' Restart will continue automatically.';
            }
          }).catch(function(err) {
            if (!err.restartRejected) {
              // A lost response may mean the API is already shutting down. Never resubmit.
              showRestartOverlay(origin2, restartServices, previousInstance, false, targetSerial);
              return;
            }
            _restartInFlight = false;
            var overlay = document.getElementById('pbgui-restart-overlay');
            if (overlay) overlay.remove();
            restartBtn.disabled = false;
            restartBtn.classList.remove('disabled');
            restartBtn.innerHTML = '<span class="nav-restart-dot"></span>Restart';
            fetchRestartStatus(origin2);
            showNavConfirm({
              title: 'Restart failed',
              message: 'The PBGui service restart request was rejected.',
              detail: err && err.message ? err.message : 'Restart failed.',
              confirmText: 'OK',
              cancelText: '',
              hideCancel: true
            });
          });
        });
      });
    }

    function startRestartStatusWatch() {
      stopRestartStatusWatch();
      if (document.hidden || _restartInFlight) return;
      fetchRestartStatus(apiOrigin);
      _restartPollTimer = setInterval(function () { fetchRestartStatus(apiOrigin); }, 30000);
      setupRestartSSE(apiOrigin);
    }
    startRestartStatusWatch();
    document.addEventListener('visibilitychange', function () {
      if (document.hidden) stopRestartStatusWatch();
      else startRestartStatusWatch();
    });
    window.addEventListener('pagehide', stopRestartStatusWatch);
    window.addEventListener('pageshow', function (event) {
      if (event && event.persisted) startRestartStatusWatch();
    });
  }

  function showRestartOverlay(origin, requestedServices, previousInstance, awaitingResponse, targetSerial) {
    /* Remove any existing overlay first */
    var existing = document.getElementById('pbgui-restart-overlay');
    if (existing) existing.remove();

    var ov = document.createElement('div');
    ov.id = 'pbgui-restart-overlay';
    ov.style.cssText = 'position:fixed;inset:0;z-index:99999;background:rgba(9,14,26,.92);display:flex;align-items:center;justify-content:center;flex-direction:column;gap:1rem;font-family:sans-serif;';
    ov.innerHTML =
      '<div style="color:#e2e8f0;font-size:1.1rem;font-weight:600;">Restarting PBGui Services\u2026</div>' +
      '<div id="pbgui-restart-status" style="color:#64748b;font-size:0.85rem;">Waiting for services\u2026</div>';
    document.body.appendChild(ov);
    if (awaitingResponse) {
      var pendingStatus = document.getElementById('pbgui-restart-status');
      if (pendingStatus) pendingStatus.textContent = 'Requesting service restart…';
      return;
    }

    var attempts = 0;
    var maxAttempts = 60;
    var remainingRestartRequested = false;
    var lastWaitReason = '';
    var restartTargetSerial = targetSerial == null ? NaN : Number(targetSerial);
    var requestedRestartServices = {};
    (requestedServices || []).forEach(function (item) {
      var label = typeof item === 'string' ? item : String((item || {}).label || (item || {}).service || '');
      if (label) requestedRestartServices[label] = true;
    });
    var statusEl = document.getElementById('pbgui-restart-status');
    var apiBase = (origin || window.location.origin);

    function probe() {
      if (ov.isConnected === false) return;
      attempts++;
      if (statusEl) statusEl.textContent = 'Reconnecting\u2026 (' + attempts + '/' + maxAttempts + ')';
      var controller = new AbortController();
      var deadline = setTimeout(function () { controller.abort(); }, 5000);
      fetch(apiBase + '/api/server-status', authOptions({ cache: 'no-store', signal: controller.signal }))
        .then(function (r) {
          if (!r.ok) throw new Error('status unavailable');
          return r.json();
        })
        .then(function (data) {
          if (ov.isConnected === false) return;
          var pendingRestart = data && data.restart_request;
          if (pendingRestart && pendingRestart.state === 'failed') {
            _overlayFail(pendingRestart.reason || 'Restart preparation failed.');
            return;
          }
          if (pendingRestart && (pendingRestart.state === 'waiting' || pendingRestart.state === 'preparing')) {
            // Protected work has no reconnect deadline; one server-owned request waits.
            attempts = 0;
            if (statusEl) statusEl.textContent = 'Restart queued — waiting: ' +
              (pendingRestart.reason || 'Checking protected work…') + ' Restart will continue automatically.';
            setTimeout(probe, 1000);
            return;
          }
          if (!data || data.needs_restart || data.restart_inspection_error ||
              (!data.api_instance_id || data.api_instance_id === previousInstance)) {
            var newlyDiscovered = data && Array.isArray(data.restart_services)
              ? data.restart_services.filter(function (item) {
                  var label = String((item || {}).label || (item || {}).service || '');
                  return label && !requestedRestartServices[label];
                })
              : [];
            var serialChanged = data && data.current_serial != null && Number.isFinite(restartTargetSerial) &&
              Number.isFinite(Number(data.current_serial)) && Number(data.current_serial) !== restartTargetSerial;
            var replacementRunning = data && data.api_instance_id && data.api_instance_id !== previousInstance;
            var outdatedServices = data && Array.isArray(data.restart_services) ? data.restart_services : [];
            lastWaitReason = data && data.restart_inspection_error
              ? 'Service inspection unavailable: ' + String(data.restart_inspection_error)
              : outdatedServices.map(function (item) {
                  var label = String((item || {}).label || (item || {}).service || 'Unknown service');
                  return label + (item.running_serial != null && item.current_serial != null
                    ? ' (code ' + item.running_serial + ' → ' + item.current_serial + ')' : '');
                }).join(', ');
            if (!lastWaitReason) lastWaitReason = 'Waiting for the replacement API instance';
            if (statusEl) statusEl.textContent = 'Waiting: ' + lastWaitReason + ' (' + attempts + '/' + maxAttempts + ')';
            if (data && replacementRunning && !data.restart_inspection_error && !remainingRestartRequested &&
                (serialChanged || (data.service_restart_required && !data.api_restart_required &&
                  (newlyDiscovered.length || outdatedServices.some(function (item) {
                    return item && item.service === 'VastPool';
                  }))))) {
              remainingRestartRequested = true;
              restartTargetSerial = Number(data.current_serial);
              newlyDiscovered.forEach(function (item) {
                var label = String((item || {}).label || (item || {}).service || '');
                if (label) requestedRestartServices[label] = true;
              });
              if (statusEl) statusEl.textContent = 'Restarting remaining outdated services...';
              fetch(apiBase + '/api/server-restart', authOptions({ method: 'POST' })).then(function (response) {
                if (response.ok) return response.json();
                return response.json().catch(function () { return {}; }).then(function (payload) {
                  throw new Error((payload && payload.detail) ? String(payload.detail) : 'remaining service restart failed');
                });
              }).then(function (payload) {
                previousInstance = (payload && payload.api_instance_id) || data.api_instance_id || previousInstance;
                attempts = 0;
                setTimeout(probe, 2000);
              }).catch(function (error) {
                _overlayFail('Could not restart remaining services: ' + (error && error.message ? error.message : 'unknown error'));
              });
              return;
            }
            if (attempts < maxAttempts) setTimeout(probe, 2000); else _overlayFail();
            return;
          }
          window.location.reload();
        })
        .catch(function () {
          if (ov.isConnected === false) return;
          if (attempts < maxAttempts) setTimeout(probe, 2000); else _overlayFail();
        }).finally(function () { clearTimeout(deadline); });
    }

    function _overlayFail(message) {
      if (statusEl) statusEl.textContent = message || 'The service restart could not be verified. ' + (lastWaitReason || 'The API is unreachable.') + '. Check service status before trying again.';
      if (!document.getElementById('pbgui-restart-close')) {
        var closeButton = document.createElement('button');
        closeButton.id = 'pbgui-restart-close';
        closeButton.type = 'button';
        closeButton.textContent = 'Close';
        closeButton.style.cssText = 'border:1px solid #334155;border-radius:6px;background:#172033;color:#e2e8f0;padding:.55rem .9rem;cursor:pointer;';
        closeButton.addEventListener('click', function () {
          ov.remove();
          _restartInFlight = false;
          updateRestartButtonState(_restartStatus);
          fetchRestartStatus(apiBase);
        });
        ov.appendChild(closeButton);
      }
    }

    /* First probe after PBGUI_RESTART_DELAY (3s) + a small buffer */
    setTimeout(probe, 4000);
  }

  function visibleRestartServices(status, services) {
    if (!status || !status.vast_activity || status.vast_activity.state !== 'idle') return services;
    return services.filter(function (item) {
      return item && item.service !== 'VastPool' && item.service !== 'VastSupervisor';
    });
  }

  function updateRestartButtonState(state) {
    _restartStatus = state || {};
    if (state && state.master_name !== undefined) updateMasterName(state.master_name);
    updateAuthModeState(state && state.auth ? state.auth : {});
    var btn = document.getElementById('pbgui-restart-btn');
    if (!btn) return;
    if (!_restartInFlight && state && state.restart_request &&
        ['waiting', 'preparing', 'restarting'].indexOf(state.restart_request.state) >= 0) {
      _restartInFlight = true;
      showRestartOverlay(_getAppBase(), state.restart_services || [], state.api_instance_id || '', false, state.current_serial);
    }
    if (_restartInFlight) {
      btn.style.display = 'flex';
      btn.disabled = true;
      btn.setAttribute('aria-disabled', 'true');
      btn.classList.add('disabled');
      btn.innerHTML = '<span class="nav-restart-dot"></span>Restarting...';
      return;
    }
    var visible = !!(state && state.needs_restart);
    var blocked = state && state.restart_blocked !== undefined
      ? !!state.restart_blocked
      : btn.getAttribute('data-restart-blocked') === '1';
    var reason = state && state.restart_block_reason !== undefined
      ? String(state.restart_block_reason || '')
      : (btn.getAttribute('data-restart-block-reason') || '');
    var services = state && Array.isArray(state.restart_services) ? state.restart_services : [];
    var serviceLabels = visibleRestartServices(state, services).map(function (item) {
      return String((item || {}).label || (item || {}).service || '').trim();
    }).filter(Boolean);
    btn.style.display = visible ? 'flex' : 'none';
    btn.setAttribute('data-restart-blocked', blocked ? '1' : '0');
    btn.setAttribute('data-restart-block-reason', reason);
    btn.disabled = false;
    btn.setAttribute('aria-disabled', 'false');
    btn.classList.toggle('disabled', false);
    btn.innerHTML = '<span class="nav-restart-dot"></span>Restart' + (serviceLabels.length ? ' (' + serviceLabels.length + ')' : '');
    btn.title = blocked
      ? ('Restart will wait automatically: ' + (reason || 'Protected PBGui work is still running.'))
      : ('Restart outdated PBGui services' + (serviceLabels.length ? ': ' + serviceLabels.join(', ') : ''));
  }

  function updateAuthModeState(auth) {
    var pill = document.getElementById('pbgui-auth-mode-pill');
    if (!pill) return;
    var disabled = !!(auth && auth.disabled);
    pill.classList.toggle('visible', disabled);
    if (!disabled) {
      pill.title = '';
      return;
    }
    var bindHost = String(auth.bind_host || 'configured interface');
    pill.title = auth.wildcard_bind
      ? 'Authentication disabled. Anyone who can reach the PBGui API port has full access.'
      : 'Authentication disabled on ' + bindHost + '. Anyone who can reach this address has full access.';
  }

  function fetchRestartStatus(apiOrigin) {
    if (!apiOrigin) return;
    fetch(apiOrigin + '/api/server-status', authOptions({ cache: 'no-store' }))
      .then(function (resp) {
        if (!resp.ok) throw new Error('server-status failed');
        return resp.json();
      })
      .then(function (data) {
        updateRestartButtonState(data || {});
      })
      .catch(function () {});
  }

  function setupRestartSSE(apiOrigin) {
    if (!apiOrigin || document.hidden || _restartInFlight) return;
    if (_restartEventSource) _restartEventSource.close();
    var url = apiOrigin + '/api/server-status/stream';
    var es = new EventSource(url, { withCredentials: true });
    _restartEventSource = es;
    es.onmessage = function (e) {
      if (_restartEventSource !== es || document.hidden) return;
      try {
        var data = JSON.parse(e.data);
        updateRestartButtonState(data || {});
      } catch (_) {}
    };
    es.onerror = function () {
      if (_restartEventSource !== es) return;
      es.close();
      _restartEventSource = null;
      fetchRestartStatus(apiOrigin);
      if (_restartRetryTimer) clearTimeout(_restartRetryTimer);
      _restartRetryTimer = setTimeout(function() {
        _restartRetryTimer = null;
        setupRestartSSE(apiOrigin);
      }, 15000);
    };
  }

  function stopRestartStatusWatch() {
    if (_restartEventSource) {
      _restartEventSource.close();
      _restartEventSource = null;
    }
    if (_restartRetryTimer) {
      clearTimeout(_restartRetryTimer);
      _restartRetryTimer = null;
    }
    if (_restartPollTimer) {
      clearInterval(_restartPollTimer);
      _restartPollTimer = null;
    }
  }

  /* ── html escape helper ── */
  function esc(s) {
    return String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  }

  function escAttr(s) {
    return esc(s).replace(/'/g, '&#39;');
  }

  /* ════════════════════════════════════
     SESSION KEEP-ALIVE & 401 REDIRECT
     ════════════════════════════════════ */

  /* Redirect to the standalone root login when the session is invalid/expired. */
  var _authRedirecting = false;
  function replaceTopLocation(url) {
    try {
      if (window.top) {
        window.top.location.replace(url);
        return;
      }
    } catch (e) {
      /* Fall back when a browser blocks top-level access. */
    }
    window.location.replace(url);
  }

  function redirectToLogin() {
    if (_authRedirecting) return;
    _authRedirecting = true;
    if (_refreshTimer) {
      clearInterval(_refreshTimer);
      _refreshTimer = null;
    }
    var url = new URL(_getAppBase() + '/');
    replaceTopLocation(url.toString());
  }

  function performLogout() {
    var origin = _getAppBase();

    fetch(origin + '/api/auth/logout', authOptions({ method: 'POST' })).finally(function () {
      redirectToLogin();
    });
  }

  /* Periodically call /api/token-refresh to extend token expiry.
     Interval: 30 minutes.  If the refresh itself returns 401 we redirect. */
  var _refreshTimer = null;
  var _authCheckPending = false;
  function tokenRefreshUrl() {
    var apiRoot = '';
    if (window.API_BASE) {
      var m = String(window.API_BASE).match(/^(https?:\/\/[^/]+)/);
      apiRoot = m ? m[1] : '';
    }
    return apiRoot + _appPath('/api/token-refresh');
  }

  function confirmTokenStillValid() {
    if (_authCheckPending) return;
    _authCheckPending = true;
    _origFetch(tokenRefreshUrl(), authOptions({ method: 'POST' }))
      .then(function (r) {
        if (r.status === 401) {
          redirectToLogin();
          return;
        }
        _authCheckPending = false;
      })
      .catch(function () { _authCheckPending = false; });
  }

  function startTokenRefresh() {
    if (_refreshTimer) return;
    function doRefresh() {
      if (_authRedirecting) return;
      _origFetch(tokenRefreshUrl(), authOptions({ method: 'POST' }))
        .then(function (r) {
          if (r.status === 401) { redirectToLogin(); return; }
          if (r.ok) { var ai = document.getElementById('pbgui-ai-btn'); if (ai) ai.style.display = 'inline-flex'; }
        })
        .catch(function () { /* network error — ignore, will retry next cycle */ });
    }
    doRefresh();  /* immediate first refresh on page load */
    _refreshTimer = setInterval(doRefresh, 30 * 60 * 1000);  /* every 30 min */
  }

  /* Global 401 interceptor — confirm the session token is actually invalid before
     redirecting, so one transient background 401 does not drop the whole page. */
  // Match only requests started during a trusted user action's dispatch. A timer,
  // socket update or poll running later has eventPhase NONE, even in the
  // same turn. Multi-step workflows use beginPending explicitly.
  var dispatchAction;
  function trackAction(event) {
    if (!event.isTrusted) return;
    dispatchAction = event;
    setTimeout(function () { if (dispatchAction === event) dispatchAction = null; }, 0);
  }
  ['click', 'change', 'submit'].forEach(function (type) {
    window.addEventListener(type, trackAction, true);
  });
  var _origFetch = window.fetch;
  window.fetch = function () {
    var request = _origFetch.apply(this, arguments);
    if (dispatchAction && dispatchAction.eventPhase !== 0) {
      var done = beginPending('', 40);
      request.then(done, done);
    }
    return request.then(function (response) {
      if (response.status === 401) {
        confirmTokenStillValid();
      }
      return response;
    });
  };

  /* ════════════════════════════════════
     INIT
     ════════════════════════════════════ */
  function init() {
    injectCSS();
    const icon = document.createElement('link');
    icon.rel = 'icon';
    icon.type = 'image/svg+xml';
    icon.href = _appPath(LOGO_PATH);
    document.head.appendChild(icon);
    const columns = document.createElement('script');
    columns.src = _appPath('/app/js/table_columns.js?v=3');
    document.head.appendChild(columns);
    buildNav();
    buildNotifyPanel();
    buildAbout();
    buildConfirmOverlay();
    setupHandlers();
    startTokenRefresh();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }

  /* Expose overlay helper so other scripts on the same page (e.g. services_monitor.html)
     can call it without requiring closure access to this IIFE. */
  window.showRestartOverlay = showRestartOverlay;
  window.PBGuiConfirm = showNavConfirm;

}());
