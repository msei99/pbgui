/**
 * Suite Editor Module — reusable component for passivbot suite mode.
 *
 * Usage:
 *   suiteInit('suite-container', { apiBase: API_BASE })
 *   suiteLoad(cfg)        // populate from config
 *   suiteCollect()        // → { suite_enabled, scenarios, aggregate }
 *
 * Depends on parent page providing: apiFetch(), toast(), esc()
 */

/* ── State ──────────────────────────────────────────────────── */
var _suiteState = {
  enabled: false,
  scenarios: [],       // array of scenario objects
  editIdx: -1,         // index of scenario being edited (-1 = none)
  aggregate: { default: 'mean' },
  botParams: [],       // [{key, type, default}] loaded from API
  aggregateMetrics: [],
  containerId: '',
  apiBase: '',
  version: 'v7',
  exchanges: ['binance','bybit','bitget','okx','hyperliquid','kucoin'],
  preserveMarketIdentifiers: false,
  scenarioGeneratorEnabled: false,
  getScenarioContext: null,
  scenarioPreview: null,
  scenarioPreviewContext: '',
  scenarioGeneratorDraft: null,
  scenarioRequestId: 0,
  scenarioTemplate: null,
  applyingGeneratedTemplate: false,
  expanded: false,
  onApplyScenarioPreview: null,
};

/* ── Templates ──────────────────────────────────────────────── */
var _suiteTemplates = {
  'Exchange Comparison': {
    scenarios: [
      { label: 'binance_only', exchanges: ['binance'] },
      { label: 'bybit_only', exchanges: ['bybit'] },
    ],
    aggregate: { default: 'mean' },
  },
  'Date Windows': {
    scenarios: [
      { label: '2021', start_date: '2021-01-01', end_date: '2021-12-31' },
      { label: '2022', start_date: '2022-01-01', end_date: '2022-12-31' },
      { label: '2023', start_date: '2023-01-01', end_date: '2023-12-31' },
      { label: '2024', start_date: '2024-01-01', end_date: '2024-12-31' },
    ],
    aggregate: { default: 'mean' },
  },
  'TWE Sensitivity': {
    scenarios: [
      { label: 'twe_0.5', overrides: { 'bot.long.total_wallet_exposure_limit': 0.5, 'bot.short.total_wallet_exposure_limit': 0.5 } },
      { label: 'twe_1.0', overrides: { 'bot.long.total_wallet_exposure_limit': 1.0, 'bot.short.total_wallet_exposure_limit': 1.0 } },
      { label: 'twe_1.5', overrides: { 'bot.long.total_wallet_exposure_limit': 1.5, 'bot.short.total_wallet_exposure_limit': 1.5 } },
      { label: 'twe_2.0', overrides: { 'bot.long.total_wallet_exposure_limit': 2.0, 'bot.short.total_wallet_exposure_limit': 2.0 } },
    ],
    aggregate: { default: 'mean', drawdown_worst_strategy_eq: 'max' },
  },
  'n_positions Sensitivity': {
    scenarios: [
      { label: 'npos_5',  overrides: { 'bot.long.n_positions': 5,  'bot.short.n_positions': 5 } },
      { label: 'npos_10', overrides: { 'bot.long.n_positions': 10, 'bot.short.n_positions': 10 } },
      { label: 'npos_15', overrides: { 'bot.long.n_positions': 15, 'bot.short.n_positions': 15 } },
      { label: 'npos_20', overrides: { 'bot.long.n_positions': 20, 'bot.short.n_positions': 20 } },
    ],
    aggregate: { default: 'mean', drawdown_worst_strategy_eq: 'max' },
  },
};

/* ── Aggregate metric names ─────────────────────────────────── */
var _suiteAggMetricFallbacks = [
  'adg_strategy_eq', 'drawdown_worst_strategy_eq', 'drawdown_worst_mean_1pct_strategy_eq',
  'peak_recovery_days_strategy_eq', 'peak_recovery_hours_strategy_eq', 'position_held_days_max',
  'position_held_hours_max', 'sharpe_ratio_strategy_eq', 'sortino_ratio_strategy_eq',
  'backtest_completion_ratio',
];

var _suiteMsState = {};
var _suiteMsCounterpart = {
  'suite-sc-coins-ms': 'suite-sc-ign-ms',
  'suite-sc-ign-ms': 'suite-sc-coins-ms',
  'suite-sc-coins-long-ms': 'suite-sc-ign-long-ms',
  'suite-sc-ign-long-ms': 'suite-sc-coins-long-ms',
  'suite-sc-coins-short-ms': 'suite-sc-ign-short-ms',
  'suite-sc-ign-short-ms': 'suite-sc-coins-short-ms',
};
// Scenario coin selectors accept a list, a text value (for example a coin
// file) or a {long, short} object. The editor keeps the authored form; an
// absent key inherits the base config, while empty values stay explicit.
var _suiteCoinFieldIds = { coins: 'suite-sc-coins', ignored_coins: 'suite-sc-ign' };
var _suiteCoinFormTip = '\nInherit: no override, the base config applies.\nList: select coins from the loaded exchange universe. An empty list is saved as an explicit empty override.\nText: a value such as a coin-list file path.\nLong/Short: separate values per side; a side set to "Not set" is omitted.';
var _suiteCoinFieldTips = {
  coins: 'Override approved coins for this scenario.' + _suiteCoinFormTip,
  ignored_coins: 'Override ignored coins for this scenario.' + _suiteCoinFormTip
};
var _suiteCoinSourcesPrefix = 'suite-kv-cs';
var _suiteInlineInputStyle = 'height:24px;font-size:var(--fs-xs);background:var(--bg2);color:var(--text);border:1px solid var(--border);border-radius:4px;padding:0 var(--sp-xs);outline:none;font-family:var(--font)';
var _suiteInlineSelectStyle = _suiteInlineInputStyle + ';appearance:none;-webkit-appearance:none;-moz-appearance:none;padding-right:22px';

/* ── Init ───────────────────────────────────────────────────── */
function suiteInit(containerId, opts) {
  opts = opts || {};
  _suiteState.containerId = containerId;
  _suiteState.apiBase = opts.apiBase || '';
  _suiteState.version = ['v8', 'v9'].includes(String(opts.version || '').toLowerCase()) ? String(opts.version).toLowerCase() : 'v7';
  _suiteState.aggregateMetrics = _suiteNormalizeAggMetrics(opts.aggregateMetrics);
  _suiteState.preserveMarketIdentifiers = ['v8','v9'].indexOf(String(opts.version || '').toLowerCase()) >= 0;
  _suiteState.scenarioGeneratorEnabled = _suiteState.preserveMarketIdentifiers && opts.scenarioGenerator === true;
  _suiteState.getScenarioContext = typeof opts.getScenarioContext === 'function' ? opts.getScenarioContext : null;
  _suiteState.onApplyScenarioPreview = typeof opts.onApplyScenarioPreview === 'function' ? opts.onApplyScenarioPreview : null;
  _suiteState.scenarioPreview = null;
  _suiteState.scenarioPreviewContext = '';
  _suiteState.scenarioGeneratorDraft = null;
  _suiteState.scenarioRequestId += 1;
  _suiteState.scenarioTemplate = null;
  _suiteState.expanded = false;
  if (Array.isArray(opts.exchanges) && opts.exchanges.length) {
    _suiteState.exchanges = opts.exchanges.map(function(value) { return String(value || '').trim(); })
      .filter(function(value, index, values) { return value && values.indexOf(value) === index; });
  } else {
    _suiteState.exchanges = ['binance','bybit','bitget','okx','hyperliquid','kucoin'];
  }
  if (['v8','v9'].indexOf(String(opts.version || '').toLowerCase()) >= 0) {
    ['TWE Sensitivity', 'n_positions Sensitivity'].forEach(function(name) {
      var template = _suiteTemplates[name];
      (template && template.scenarios || []).forEach(function(scenario) {
        var migrated = {};
        Object.keys(scenario.overrides || {}).forEach(function(key) {
          var nativeKey = key.replace(/^(bot\.(?:long|short))\.(total_wallet_exposure_limit|n_positions)$/, '$1.risk.$2');
          if (String(opts.version).toLowerCase() === 'v9') nativeKey = nativeKey.replace(/\.risk\.total_wallet_exposure_limit$/, '.risk.total_wallet_exposure_limit_ratio').replace(/\.risk\.n_positions$/, '.risk.max_positions');
          migrated[nativeKey] = scenario.overrides[key];
        });
        scenario.overrides = migrated;
      });
      // PB9 renamed the PB8 drawdown metric used by these reducers.
      if (String(opts.version).toLowerCase() === 'v9' && template && template.aggregate
          && Object.prototype.hasOwnProperty.call(template.aggregate, 'drawdown_worst_strategy_eq')) {
        template.aggregate.drawdown_max_fraction_strategy_equity = template.aggregate.drawdown_worst_strategy_eq;
        delete template.aggregate.drawdown_worst_strategy_eq;
      }
    });
  }
  if (Array.isArray(opts.botParams)) _suiteState.botParams = opts.botParams.slice();
  else _suiteLoadBotParams();
}

function _suiteNormalizeAggMetrics(metrics) {
  var source = Array.isArray(metrics) && metrics.length ? metrics : _suiteAggMetricFallbacks;
  var seen = {};
  var result = [];
  for (var i = 0; i < source.length; i++) {
    var value = String(source[i] == null ? '' : source[i]).trim();
    if (!value || seen[value]) continue;
    seen[value] = true;
    result.push(value);
  }
  return result.length ? result : _suiteAggMetricFallbacks.slice();
}

function _suiteAggMetricOptions(extraMetrics) {
  var source = (_suiteState.aggregateMetrics || []).concat(extraMetrics || []);
  return _suiteNormalizeAggMetrics(source);
}

/* ── Load config into suite editor ──────────────────────────── */
function _suiteGeneratorSettings(source) {
  if (!source || typeof source !== 'object') return null;
  var settings = {};
  ['template', 'window_days', 'stride_days', 'training_windows', 'holdout_windows',
    'exchange_mode', 'auto_windows', 'balance_multiplier', 'starting_balance',
    'refill_cost', 'cooldown_days', 'distribution', 'holdout_placement', 'allow_overlapping_windows', 'windows'].forEach(function(key) {
    if (Object.prototype.hasOwnProperty.call(source, key)) settings[key] = source[key];
  });
  return JSON.parse(JSON.stringify(settings));
}

function suiteLoad(cfg, opts) {
  opts = opts || {};
  var bt = cfg.backtest || {};
  var prevEditIdx = _suiteState.editIdx;
  var prevLabel = '';
  if (prevEditIdx >= 0 && _suiteState.scenarios[prevEditIdx]) {
    prevLabel = String(_suiteState.scenarios[prevEditIdx].label || '');
  }
  var nextScenarios = Array.isArray(bt.scenarios) ? JSON.parse(JSON.stringify(bt.scenarios)) : [];
  _suiteState.enabled = !!bt.suite_enabled;
  var existingExpander = typeof document !== 'undefined' ? document.getElementById('exp-suite') : null;
  _suiteState.expanded = existingExpander
    ? existingExpander.classList.contains('open')
    : _suiteState.enabled;
  _suiteState.scenarios = nextScenarios;
  var reducer = bt.reducer || bt.aggregate;
  _suiteState.aggregate = reducer ? JSON.parse(JSON.stringify(reducer)) : { default: 'mean' };
  _suiteState.scenarioPreview = null;
  _suiteState.scenarioPreviewContext = '';
  _suiteState.scenarioGeneratorDraft = null;
  _suiteState.scenarioRequestId += 1;
  _suiteState.scenarioTemplate = cfg.pbgui && cfg.pbgui.scenario_template
    ? JSON.parse(JSON.stringify(cfg.pbgui.scenario_template))
    : null;
  if (_suiteState.scenarioGeneratorEnabled) {
    var savedGenerator = cfg.pbgui && cfg.pbgui.scenario_generator;
    var template = _suiteState.scenarioTemplate;
    if (!savedGenerator && template) {
      var parameters = template.parameters || {};
      savedGenerator = Object.assign({}, parameters, parameters.sweep_policy || {}, {
        template: template.template,
      });
    }
    _suiteState.scenarioGeneratorDraft = _suiteGeneratorSettings(savedGenerator);
  }
  if (opts.preserveEdit && _suiteState.enabled && prevEditIdx >= 0) {
    var nextEditIdx = -1;
    if (prevLabel) {
      for (var i = 0; i < nextScenarios.length; i++) {
        if (String((nextScenarios[i] || {}).label || '') === prevLabel) {
          nextEditIdx = i;
          break;
        }
      }
    }
    if (nextEditIdx < 0 && prevEditIdx < nextScenarios.length) nextEditIdx = prevEditIdx;
    _suiteState.editIdx = nextEditIdx;
  } else {
    _suiteState.editIdx = -1;
  }
  _suiteRender();
}

/* ── Collect current state → config fragment ────────────────── */
function suiteCollect() {
  // Keep unapplied generator inputs separate from applied scenario provenance.
  if (_suiteState.scenarioGeneratorEnabled && typeof document !== 'undefined') {
    var draft = _suiteCaptureScenarioGeneratorDraft();
    if (draft) _suiteState.scenarioGeneratorDraft = draft;
  }
  // If editing a scenario, auto-save it first
  if (_suiteState.editIdx >= 0) _suiteSaveEditingScenario();

  var result = {};
  result.suite_enabled = _suiteState.enabled;
  if (_suiteState.scenarioGeneratorEnabled && _suiteState.scenarioGeneratorDraft) {
    result.scenario_generator = _suiteGeneratorSettings(_suiteState.scenarioGeneratorDraft);
  }

  if (_suiteState.enabled) {
    result.scenarios = JSON.parse(JSON.stringify(_suiteState.scenarios));
    result.aggregate = JSON.parse(JSON.stringify(_suiteState.aggregate));
    if (_suiteState.scenarioTemplate) {
      result.scenario_template = JSON.parse(JSON.stringify(_suiteState.scenarioTemplate));
    }
  }
  return result;
}

/* ── Fetch bot params from API ──────────────────────────────── */
function _suiteLoadBotParams() {
  apiFetch('/bot-params').then(function(data) {
    _suiteState.botParams = data.params || [];
  }).catch(function() {
    // Fallback: use a hardcoded list of common override params
    _suiteState.botParams = [
      'total_wallet_exposure_limit', 'n_positions',
      'entry_initial_qty_pct', 'entry_initial_ema_dist',
      'entry_grid_spacing_pct', 'entry_grid_double_down_factor',
      'close_grid_markup_start', 'close_grid_markup_end',
      'close_grid_qty_pct', 'close_trailing_grid_ratio',
      'unstuck_close_pct', 'unstuck_ema_dist', 'unstuck_threshold',
      'ema_span_0', 'ema_span_1',
    ].map(function(k) { return { key: k }; });
  });
}

/* ── Structured editor sync hook ───────────────────────────── */
function _suiteNotifyStructuredSync() {
  if (!_suiteState.applyingGeneratedTemplate) {
    var plan = _suiteState.scenarioTemplate;
    if (plan && plan.contract_version === 2 && plan.parameters && Array.isArray(plan.parameters.windows)) {
      var oldTraining = plan.parameters.windows.filter(function(w){return w.role === 'training';});
      if (JSON.stringify(oldTraining.map(function(w){return w.scenario;})) !== JSON.stringify(_suiteState.scenarios)) {
        var context = _suiteScenarioContext();
        var training = _suiteState.scenarios.map(function(s, i) {
          var old = oldTraining.find(function(w){return w.label === s.label;});
          return {id:old ? old.id : 'edited_training_' + i, role:'training', label:s.label,
            start_date:s.start_date || context.start_date, end_date:s.end_date || context.end_date,
            scenario:JSON.parse(JSON.stringify(s))};
        });
        plan.parameters.windows = training.concat(plan.parameters.windows.filter(function(w){return w.role === 'holdout';}));
        plan.parameters.training_windows = training.length;
        if (_suiteState.scenarioGeneratorDraft) _suiteState.scenarioGeneratorDraft.windows = JSON.parse(JSON.stringify(plan.parameters.windows));
        _suiteState.scenarioPreview = null;
        _suiteState.scenarioRequestId++;
        if (typeof window !== 'undefined' && window.PBGuiScenarioVisual) {
          var host = document.getElementById('suite-visual-host');
          if (host) _suiteMountVisual(host);
        }
      }
    } else {
      _suiteState.scenarioTemplate = null;
    }
  }
  if (typeof scheduleStructuredEditorSync === 'function') {
    scheduleStructuredEditorSync();
  }
}

function _suiteAvailableCoins() {
  var seen = {};
  if (typeof _cfgMs !== 'undefined') {
    ['ms-cfg-app-long', 'ms-cfg-app-short', 'ms-cfg-ign-long', 'ms-cfg-ign-short'].forEach(function(id) {
      var state = _cfgMs[id];
      if (!state) return;
      (state.options || []).forEach(function(value) {
        if (value && value !== 'all') seen[value] = true;
      });
      (state.selected || []).forEach(function(value) {
        if (value && value !== 'all') seen[value] = true;
      });
    });
  }
  return Object.keys(seen).sort();
}

function _suiteBuildCoinMsField(id, label, tip, placeholder) {
  return '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="' + esc(tip) + '">' + label + '\x3C/span> ' +
    '\x3Cspan class="ms-clear-btn" onclick="_suiteClearCoinMs(\'' + id + '\')" title="Clear all">\u00d7\x3C/span>\x3C/label>' +
    '\x3Cdiv class="ms-wrap" id="' + id + '">' +
      '\x3Cinput class="ms-input" id="' + id + '-input" placeholder="' + esc(placeholder) + '" autocomplete="off">' +
      '\x3Cdiv class="ms-dropdown" id="' + id + '-dd">\x3C/div>' +
    '\x3C/div>\x3C/div>';
}

function _suiteBuildDateField(id, label, value, tip, placeholder) {
  var dateVal = value || '';
  return '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="' + esc(tip) + '">' + label + '\x3C/span>\x3C/label>' +
    '\x3Cdiv style="position:relative">' +
      '\x3Cinput type="text" id="' + id + '" value="' + esc(dateVal) + '" data-prev="' + esc(dateVal) + '" placeholder="' + esc(placeholder || '') + '" ' +
      'style="width:100%;box-sizing:border-box;padding-right:26px" onchange="this.dataset.prev=this.value">' +
      '\x3Cbutton type="button" data-dp="' + id + '" onclick="window.__dp.show(\'' + id + '\',this)" ' +
      'style="position:absolute;right:2px;top:50%;transform:translateY(-50%);background:transparent;border:none;padding:0 3px;font-size:var(--fs-sm);line-height:1;cursor:pointer" title="Open calendar">📅\x3C/button>' +
    '\x3C/div>\x3C/div>';
}

function _suiteBuildCoinSourcesEditor(data) {
  var count = Object.keys(data || {}).length;
  var exchangeOptions = '';
  for (var i = 0; i < _suiteState.exchanges.length; i++) {
    exchangeOptions += '\x3Coption value="' + _suiteState.exchanges[i] + '">' + _suiteState.exchanges[i] + '\x3C/option>';
  }
  return '\x3Cdiv class="expander" id="suite-exp-csrc">' +
    '\x3Cdiv class="expander-header" onclick="toggleExpander(\'suite-exp-csrc\')">' +
      '\x3Cspan class="arrow">▶\x3C/span> coin_sources (' + count + ' configured)' +
    '\x3C/div>' +
    '\x3Cdiv class="expander-body">' +
      '\x3Cdiv style="display:flex;align-items:center;justify-content:flex-end;min-height:18px;margin-bottom:4px">' +
        '\x3Cspan class="ms-clear-btn" onclick="kvClearAll(\'' + _suiteCoinSourcesPrefix + '\')" title="Clear all">\u00d7 all\x3C/span>' +
      '\x3C/div>' +
      '\x3Cdiv class="kv-chips" id="' + _suiteCoinSourcesPrefix + '">\x3C/div>' +
      '\x3Cdiv style="display:flex;gap:var(--sp-sm);align-items:end;margin-top:var(--sp-xs)">' +
        '\x3Cdiv class="form-group" style="width:140px">\x3Clabel>Exchange\x3C/label>' +
          '\x3Cselect id="' + _suiteCoinSourcesPrefix + '-exchange" class="form-input" onchange="kvLoadCoins(\'' + _suiteCoinSourcesPrefix + '\')">' +
            exchangeOptions +
          '\x3C/select>\x3C/div>' +
        '\x3Cdiv class="form-group" style="flex:1">\x3Clabel>Coin\x3C/label>' +
          '\x3Cdiv class="ms-wrap" id="' + _suiteCoinSourcesPrefix + '-coin">' +
            '\x3Cinput class="ms-input" id="' + _suiteCoinSourcesPrefix + '-coin-input" placeholder="Type to search..." autocomplete="off">' +
            '\x3Cdiv class="ms-dropdown" id="' + _suiteCoinSourcesPrefix + '-coin-dd">\x3C/div>' +
          '\x3C/div>\x3C/div>' +
      '\x3C/div>' +
    '\x3C/div>' +
  '\x3C/div>';
}

function _suiteGetCoinMsSelected(id) {
  return _suiteMsState[id] ? _suiteMsState[id].selected.slice() : [];
}

function _suiteClearCoinMs(id) {
  if (!_suiteMsState[id]) return;
  _suiteMsState[id].selected = [];
  _suiteRenderCoinMs(id);
  _suiteNotifyStructuredSync();
}

function _suiteEnsureCoinMsState(id, selected) {
  var options = _suiteAvailableCoins();
  var chosen = (selected || []).filter(Boolean).map(function(value) {
    var identifier = String(value).trim();
    return _suiteState.preserveMarketIdentifiers ? identifier : identifier.toUpperCase();
  });
  chosen.forEach(function(value) {
    if (options.indexOf(value) < 0) options.push(value);
  });
  options.sort();
  var prev = _suiteMsState[id] || {};
  _suiteMsState[id] = {
    options: options,
    selected: chosen,
    highlightIdx: prev.highlightIdx || -1,
  };
}

function _suiteInitCoinMs(id, selected) {
  _suiteEnsureCoinMsState(id, selected);
  var wrap = document.getElementById(id);
  if (!wrap) return;
  var input = wrap.querySelector('.ms-input');
  if (!input) return;
  if (!input.dataset.wired) {
    input.dataset.wired = '1';
    input.addEventListener('focus', function() { _suiteShowCoinDd(id, this.value); });
    input.addEventListener('input', function() {
      if (_suiteMsState[id]) _suiteMsState[id].highlightIdx = -1;
      _suiteShowCoinDd(id, this.value);
    });
    input.addEventListener('blur', function() {
      var dd = wrap.querySelector('.ms-dropdown');
      this.value = '';
      if (dd) setTimeout(function() {
        dd.classList.remove('open');
        if (_suiteMsState[id]) _suiteMsState[id].highlightIdx = -1;
      }, 150);
    });
    input.addEventListener('keydown', function(e) {
      var dd = wrap.querySelector('.ms-dropdown');
      if (!dd || !dd.classList.contains('open')) return;
      var items = dd.querySelectorAll('.ms-option:not(.selected)');
      var state = _suiteMsState[id];
      if (!state) return;
      if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault();
        if (!items.length) return;
        if (e.key === 'ArrowDown') state.highlightIdx = state.highlightIdx < items.length - 1 ? state.highlightIdx + 1 : 0;
        else state.highlightIdx = state.highlightIdx > 0 ? state.highlightIdx - 1 : items.length - 1;
        items.forEach(function(el, idx) {
          if (idx === state.highlightIdx) { el.classList.add('highlighted'); el.scrollIntoView({ block: 'nearest' }); }
          else el.classList.remove('highlighted');
        });
      } else if (e.key === 'Enter') {
        e.preventDefault();
        var value = null;
        if (items.length === 1) value = items[0].getAttribute('data-val');
        else if (state.highlightIdx >= 0 && state.highlightIdx < items.length) value = items[state.highlightIdx].getAttribute('data-val');
        if (value) {
          _suiteAddCoinMsValue(id, value);
          this.value = '';
          _suiteShowCoinDd(id, '');
        }
      }
    });
  }
  _suiteRenderCoinMs(id);
}

function _suiteRenderCoinMs(id) {
  var wrap = document.getElementById(id);
  if (!wrap) return;
  var input = wrap.querySelector('.ms-input');
  if (!input) return;
  wrap.querySelectorAll('.ms-tag').forEach(function(tag) { tag.remove(); });
  var state = _suiteMsState[id];
  if (!state) return;
  state.selected.forEach(function(value) {
    var tag = document.createElement('span');
    tag.className = 'ms-tag';
    tag.appendChild(document.createTextNode(value + ' '));
    var close = document.createElement('span');
    close.className = 'ms-x';
    close.setAttribute('data-val', value);
    close.textContent = '×';
    tag.appendChild(close);
    wrap.insertBefore(tag, input);
  });
  wrap.querySelectorAll('.ms-x').forEach(function(close) {
    close.addEventListener('click', function(e) {
      e.stopPropagation();
      var value = this.getAttribute('data-val');
      state.selected = state.selected.filter(function(selectedValue) { return selectedValue !== value; });
      _suiteRenderCoinMs(id);
      _suiteNotifyStructuredSync();
    });
  });
}

function _suiteAddCoinMsValue(id, value) {
  var state = _suiteMsState[id];
  if (!state) return;
  value = String(value || '').trim();
  if (!_suiteState.preserveMarketIdentifiers) value = value.toUpperCase();
  if (!value) return;
  if (state.selected.indexOf(value) < 0) state.selected.push(value);
  var counterpartId = _suiteMsCounterpart[id];
  if (counterpartId && _suiteMsState[counterpartId]) {
    _suiteMsState[counterpartId].selected = _suiteMsState[counterpartId].selected.filter(function(selectedValue) {
      return selectedValue !== value;
    });
    _suiteRenderCoinMs(counterpartId);
  }
  _suiteRenderCoinMs(id);
  _suiteNotifyStructuredSync();
}

function _suiteShowCoinDd(id, filter) {
  var wrap = document.getElementById(id);
  if (!wrap) return;
  var dd = wrap.querySelector('.ms-dropdown');
  if (!dd) return;
  var state = _suiteMsState[id];
  if (!state) return;
  _suiteEnsureCoinMsState(id, state.selected);
  state = _suiteMsState[id];
  var counterpartId = _suiteMsCounterpart[id];
  var counterpartSelected = (counterpartId && _suiteMsState[counterpartId]) ? _suiteMsState[counterpartId].selected : [];
  var query = (filter || '').toUpperCase();
  var html = '';
  var visibleIdx = 0;
  state.options.forEach(function(option) {
    if (query && option.toUpperCase().indexOf(query) < 0) return;
    var selected = state.selected.indexOf(option) >= 0;
    var inOther = counterpartSelected.indexOf(option) >= 0;
    var highlighted = !selected && visibleIdx === state.highlightIdx;
    html += '\x3Cdiv class="ms-option' + (selected ? ' selected' : '') + (inOther ? ' in-other' : '') + (highlighted ? ' highlighted' : '') + '" data-val="' + esc(option) + '">' +
      esc(inOther ? (option + ' \u21c4') : option) + '\x3C/div>';
    if (!selected) visibleIdx++;
  });
  dd.innerHTML = html;
  dd.classList.add('open');
  dd.querySelectorAll('.ms-option').forEach(function(optionEl) {
    optionEl.addEventListener('mousedown', function(e) {
      e.preventDefault();
      _suiteAddCoinMsValue(id, this.getAttribute('data-val'));
      var input = wrap.querySelector('.ms-input');
      if (input) input.value = '';
      _suiteShowCoinDd(id, '');
    });
  });
}

/* ── Main render ────────────────────────────────────────────── */
function _suiteRender(preserveVisual) {
  var el = document.getElementById(_suiteState.containerId);
  if (!el) return;
  var preservedVisualHost = preserveVisual ? el.querySelector('#suite-visual-host') : null;
  var existingExpander = document.getElementById('exp-suite');
  if (existingExpander) _suiteState.expanded = existingExpander.classList.contains('open');

  var h = '';
  h += '\x3Cdiv class="expander' + (_suiteState.expanded ? ' open' : '') + '" id="exp-suite">';
  h += '\x3Cdiv class="expander-header" onclick="_suiteToggleExpander()">';
  h += '\x3Cspan class="arrow">\u25B6\x3C/span> Suite Mode';
  if (_suiteState.enabled) {
    h += ' \x3Cspan style="color:var(--green);font-size:var(--fs-xs);margin-left:6px">ENABLED (' +
         _suiteState.scenarios.length + ' scenario' + (_suiteState.scenarios.length !== 1 ? 's' : '') + ')\x3C/span>';
  }
  h += '\x3C/div>';
  h += '\x3Cdiv class="expander-body">';

  h += '\x3Cdiv style="display:flex;align-items:center;gap:var(--sp-md);margin-bottom:var(--sp-md)">';
  h += '\x3Cdiv class="chk-row">\x3Cinput type="checkbox" id="suite-enabled"' +
       (_suiteState.enabled ? ' checked' : '') +
       ' onchange="_suiteToggle(this.checked)">';
  h += '\x3Clabel for="suite-enabled">\x3Cspan data-tip="Run multiple scenarios with different parameters,\ncoin sets, date ranges, or exchanges.\nResults are aggregated for comparison.">Enable Suite Mode\x3C/span>\x3C/label>\x3C/div>';
  h += '\x3C/div>';

  if (_suiteState.scenarioGeneratorEnabled) {
    h += _suiteRenderScenarioGenerator();
  }

  if (_suiteState.enabled) {
    h += '\x3Cdiv style="display:flex;gap:var(--sp-sm);flex-wrap:wrap;margin-bottom:var(--sp-md)">';
    h += '\x3Cspan style="font-size:var(--fs-xs);color:var(--text-dim);align-self:center">Templates:\x3C/span>';
    var tKeys = Object.keys(_suiteTemplates);
    for (var ti = 0; ti < tKeys.length; ti++) {
      h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteApplyTemplate(\'' +
           tKeys[ti].replace(/'/g, "\\'") + '\')">' + tKeys[ti] + '\x3C/button>';
    }
    h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteResetToBase()" title="Clear all scenarios and reset to a single base scenario" ' +
         'style="border-color:var(--orange);color:var(--orange)">Reset to Base\x3C/button>';
    h += '\x3C/div>';

    h += _suiteRenderScenariosTable();

    if (_suiteState.editIdx >= 0) {
      h += _suiteRenderScenarioEditor();
    }

    h += _suiteRenderAggregate();
  }

  h += '\x3C/div>\x3C/div>';
  if (preservedVisualHost) preservedVisualHost.remove();
  el.innerHTML = h;
  _suiteUpdateWindowSpacing();
  if (typeof window !== 'undefined' && window.PBGuiScenarioVisual) {
    var visualHost = el.querySelector('#suite-visual-host');
    if (preservedVisualHost && visualHost) visualHost.replaceWith(preservedVisualHost);
    else {
      window.PBGuiScenarioVisual.dispose();
      if (visualHost) _suiteMountVisual(visualHost);
    }
  }
  if (_suiteState.enabled && _suiteState.editIdx >= 0) {
    var current = _suiteState.scenarios[_suiteState.editIdx] || {};
    _suiteInitCoinValueFields(current);
    _suiteInitCoinSources(current);
    if (typeof cfgWireDateRange === 'function') cfgWireDateRange('suite-sc-start', 'suite-sc-end');
  }
}

function _suiteToggleExpander() {
  toggleExpander('exp-suite');
  var expander = document.getElementById('exp-suite');
  if (expander) _suiteState.expanded = expander.classList.contains('open');
}

function _suiteScenarioContext() {
  if (!_suiteState.getScenarioContext) return {};
  var context = _suiteState.getScenarioContext();
  return context && typeof context === 'object' ? context : {};
}

function _suiteRenderScenarioGenerator() {
  var context = _suiteScenarioContext();
  var contextBalance = Number(context.starting_balance);
  var defaultBalance = isFinite(contextBalance) && contextBalance >= 1 ? contextBalance : 1000;
  var draft = Object.assign({
    template: 'rolling_windows', window_days: 90, stride_days: 90, training_windows: 4,
    holdout_windows: 1, exchange_mode: 'inherit', distribution: 'end_aligned', holdout_placement: 'end', balance_multiplier: 2,
    starting_balance: defaultBalance, refill_cost: 0, cooldown_days: 0,
  }, _suiteState.scenarioGeneratorDraft || {});
  var multiplier = Number(draft.balance_multiplier);
  if (!isFinite(multiplier) || multiplier < 1.01 || multiplier > 100) draft.balance_multiplier = 2;
  draft.starting_balance = Number(context.starting_balance);
  var refillCost = Number(draft.refill_cost);
  if (!isFinite(refillCost) || refillCost < 0) draft.refill_cost = 0;
  var cooldownDays = Number(draft.cooldown_days);
  if (!isFinite(cooldownDays) || cooldownDays < 0) draft.cooldown_days = 0;
  var isSweep = draft.template === 'sweep_cycles';
  var h = '\x3Cdiv style="border:1px solid var(--border);border-radius:6px;padding:var(--sp-md);margin-bottom:var(--sp-md);background:rgba(77,166,255,.035)">';
  h += '\x3Cdiv style="display:flex;align-items:start;justify-content:space-between;gap:var(--sp-md);margin-bottom:var(--sp-sm)">';
  h += '\x3Cdiv>\x3Cdiv style="font-weight:650">' + (_suiteState.version === 'v9' ? 'PB9' : 'PB8') + ' Scenario Editor\x3C/div>';
  h += '\x3Cdiv style="font-size:var(--fs-xs);color:var(--text-dim);margin-top:2px">Window editor using base dates ' +
    esc(context.start_date || 'unset') + ' to ' + esc(context.end_date || 'unset') + '.\x3C/div>\x3C/div>';
  h += '\x3Cdiv style="display:flex;gap:var(--sp-xs)">';
  h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteOpenScenarioGeneratorGuide()">Guide\x3C/button>';
  h += '\x3Cbutton type="button" class="act-btn" id="suite-generator-preview-btn" onclick="_suitePreviewScenarioTemplate()">Generate windows\x3C/button>\x3C/div>\x3C/div>';
  h += '\x3Cdiv style="display:grid;grid-template-columns:repeat(auto-fit,minmax(125px,1fr));gap:var(--sp-sm);align-items:end">';
  h += '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="Generate equal training windows, training with end holdouts, or sequential Sweep windows. Edit individual dates and distributed holdouts below; these presets do not launch repeated walk-forward optimization.">Template\x3C/span>\x3C/label>\x3Cselect id="suite-generator-template" onchange="_suiteUpdateGeneratorFields(this.value)">';
  h += '\x3Coption value="rolling_windows"' + (draft.template === 'rolling_windows' ? ' selected' : '') + '>Rolling Windows\x3C/option>';
  h += '\x3Coption value="walk_forward"' + (draft.template === 'walk_forward' || draft.template === 'custom_windows' ? ' selected' : '') + '>Windows + Holdouts\x3C/option>';
  h += '\x3Coption value="sweep_cycles"' + (isSweep ? ' selected' : '') + '>Sweep Cycles\x3C/option>\x3C/select>\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Clabel for="suite-generator-distribution">\x3Cspan data-tip="End aligned uses the stride. Even spacing keeps window length and spreads gaps across the whole range. Full range partitions every day into nearly equal windows. Holdout placement is selected separately and defaults to the end.">Distribution\x3C/span>\x3C/label>\x3Cselect id="suite-generator-distribution" onchange="_suiteAlignSweepStride()">';
  [['end_aligned','End aligned (fixed stride)'],['evenly_spaced','Evenly spaced (keep length)'],['full_range','Full range (equal windows)']].forEach(function(option) {
    h += '\x3Coption value="' + option[0] + '"' + (draft.distribution === option[0] ? ' selected' : '') + '>' + option[1] + '\x3C/option>';
  });
  h += '\x3C/select>\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="Number of calendar days included in each generated scenario.">Window days\x3C/span>\x3C/label>\x3Cinput type="number" id="suite-generator-window" min="1" max="3650" value="' + esc(draft.window_days) + '" onchange="_suiteAlignSweepStride()">\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="Distance between consecutive window start dates. Equal to Window days means adjacent windows; smaller values overlap and require explicit permission in Rolling Windows. Sweep Cycles calculates this automatically as Window days plus Cooldown days.">Stride days\x3C/span>\x3C/label>\x3Cinput type="number" id="suite-generator-stride" min="1" max="3650" value="' + esc(draft.stride_days) + '" onchange="_suiteAlignSweepStride()"' + (isSweep ? ' readonly' : '') + '>\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="Windows applied to optimizer training. Sweep Cycles calculates the maximum complete count automatically after reserving holdouts.">Training windows\x3C/span>\x3C/label>\x3Cinput type="number" id="suite-generator-training" min="1" max="48" value="' + esc(draft.training_windows) + '" onchange="_suiteAlignSweepStride()"' + (isSweep ? ' readonly' : '') + '>\x3C/div>';
  h += '\x3Cdiv class="form-group" id="suite-generator-holdout-wrap" style="' + (draft.template === 'rolling_windows' ? 'display:none' : '') + '">\x3Clabel>\x3Cspan data-tip="Untouched windows shown separately for later validation. Holdout windows are never applied to backtest.scenarios.">Holdout windows\x3C/span>\x3C/label>\x3Cinput type="number" id="suite-generator-holdout" min="0" max="16" value="' + esc(draft.holdout_windows) + '" onchange="_suiteAlignSweepStride()">\x3C/div>';
  h += '\x3Cdiv class="form-group" id="suite-generator-placement-wrap">\x3Clabel for="suite-generator-placement">\x3Cspan data-tip="At end reserves the latest windows for validation after training. Distributed is an explicit alternative for even/full-range layouts and is not chronological walk-forward validation.">Holdout placement\x3C/span>\x3C/label>\x3Cselect id="suite-generator-placement" onchange="_suiteAlignSweepStride()">\x3Coption value="end"' + (draft.holdout_placement !== 'distributed' ? ' selected' : '') + '>At end (default)\x3C/option>\x3Coption value="distributed"' + (draft.holdout_placement === 'distributed' ? ' selected' : '') + '>Distributed\x3C/option>\x3C/select>\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="Inherit base evaluates the selected exchanges together. One per exchange creates a separate scenario for every selected base exchange.">Exchange mode\x3C/span>\x3C/label>\x3Cselect id="suite-generator-exchange-mode">';
  h += '\x3Coption value="inherit"' + (draft.exchange_mode === 'inherit' ? ' selected' : '') + '>Inherit base\x3C/option>\x3Coption value="per_exchange"' + (draft.exchange_mode === 'per_exchange' ? ' selected' : '') + '>One per exchange\x3C/option>\x3C/select>\x3C/div>';
  h += '\x3Cdiv class="form-group suite-generator-sweep" style="' + (isSweep ? '' : 'display:none') + '">\x3Clabel>\x3Cspan data-tip="Absolute sweep target equals Starting balance multiplied by this value. When reached at a window end, all balance above Starting balance is swept and the next window resets.">Balance multiplier\x3C/span>\x3C/label>\x3Cinput type="number" id="suite-generator-multiplier" min="1.01" max="100" step="0.01" value="' + esc(draft.balance_multiplier) + '">\x3C/div>';
  h += '\x3Cdiv class="form-group suite-generator-sweep" style="' + (isSweep ? '' : 'display:none') + '">\x3Clabel>\x3Cspan data-tip="Additional external cost booked whenever a loss window is refilled back to Starting balance.">Refill cost\x3C/span>\x3C/label>\x3Cinput type="number" id="suite-generator-refill" min="0" value="' + esc(draft.refill_cost) + '">\x3C/div>';
  h += '\x3Cdiv class="form-group suite-generator-sweep" style="' + (isSweep ? '' : 'display:none') + '">\x3Clabel>\x3Cspan data-tip="Minimum no-trading gap between sweep-cycle windows. Stride must be at least window days plus cooldown days.">Cooldown days\x3C/span>\x3C/label>\x3Cinput type="number" id="suite-generator-cooldown" min="0" max="3650" value="' + esc(draft.cooldown_days) + '" onchange="_suiteAlignSweepStride()">\x3C/div>';
  h += '\x3C/div>';
  h += '\x3Cdiv class="chk-row">\x3Cinput type="checkbox" id="suite-generator-overlap"' + (draft.allow_overlapping_windows === true ? ' checked' : '') + ' onchange="_suiteAlignSweepStride()">\x3Clabel for="suite-generator-overlap">Allow overlapping training windows (Rolling Windows only)\x3C/label>\x3C/div>';
  h += '\x3Cdiv id="suite-generator-spacing" class="scenario-feedback" role="status" aria-live="polite">\x3C/div>';
  if (!_suiteState.enabled) h += '\x3Cp class="scenario-feedback">Suite Mode is off. Stored scenarios are inactive. Generated windows are a preview until Check & Apply windows enables Suite Mode.\x3C/p>';
  h += '\x3Cdetails open>\x3Csummary>Visual windows · drag to move or resize\x3C/summary>\x3Cdiv id="suite-visual-host">\x3C/div>\x3C/details>';
  h += '\x3C/div>';
  return h;
}

function _suiteUpdateGeneratorFields(template) {
  var holdout = document.getElementById('suite-generator-holdout-wrap');
  var stride = document.getElementById('suite-generator-stride');
  var training = document.getElementById('suite-generator-training');
  if (holdout) holdout.style.display = template === 'rolling_windows' ? 'none' : '';
  if (stride) stride.readOnly = template === 'sweep_cycles';
  if (training) training.readOnly = template === 'sweep_cycles';
  document.querySelectorAll('.suite-generator-sweep').forEach(function(field) {
    field.style.display = template === 'sweep_cycles' ? '' : 'none';
  });
  if (template === 'sweep_cycles') _suiteAlignSweepStride();
  _suiteUpdateWindowSpacing();
}

function _suiteUpdateWindowSpacing() {
  var template = document.getElementById('suite-generator-template');
  var windowInput = document.getElementById('suite-generator-window');
  var strideInput = document.getElementById('suite-generator-stride');
  var allow = document.getElementById('suite-generator-overlap');
  var status = document.getElementById('suite-generator-spacing');
  if (!template || !windowInput || !strideInput || !allow || !status) return;
  var distributionInput = document.getElementById('suite-generator-distribution');
  if (distributionInput) {
    distributionInput.disabled = template.value === 'sweep_cycles';
    if (distributionInput.disabled) distributionInput.value = 'end_aligned';
  }
  var distribution = distributionInput && !distributionInput.disabled ? distributionInput.value : 'end_aligned';
  var placement = document.getElementById('suite-generator-placement');
  var placementWrap = document.getElementById('suite-generator-placement-wrap');
  if (placementWrap) placementWrap.hidden = template.value === 'rolling_windows';
  if (placement) {
    placement.disabled = template.value === 'rolling_windows' || distribution === 'end_aligned';
    if (placement.disabled) placement.value = 'end';
  }
  allow.disabled = template.value !== 'rolling_windows' || distribution !== 'end_aligned';
  windowInput.readOnly = distribution === 'full_range';
  strideInput.readOnly = template.value === 'sweep_cycles' || distribution !== 'end_aligned';
  if (distribution !== 'end_aligned') {
    var context = _suiteScenarioContext();
    var available = Math.round((Date.parse(context.end_date) - Date.parse(context.start_date)) / 86400000) + 1;
    var training = _suiteGeneratorInteger('suite-generator-training');
    var holdouts = template.value === 'rolling_windows' ? 0 : _suiteGeneratorInteger('suite-generator-holdout');
    var count = training + holdouts;
    if (count > 0 && available >= count) {
      if (distribution === 'full_range') windowInput.value = String(Math.floor(available / count));
      strideInput.value = String(distribution === 'full_range' || count === 1
        ? Number(windowInput.value) : Math.floor((available - Number(windowInput.value)) / (count - 1)));
    }
    status.textContent = (distribution === 'full_range'
      ? 'Full range: every day is assigned once; window lengths differ by at most one day.'
      : 'Even spacing: keep window length and spread the remaining days as equal gaps (±1 day). A single window is centered.')
      + (holdouts ? (placement && placement.value === 'distributed'
        ? ' Holdouts are distributed across the period; this is not chronological walk-forward validation.'
        : ' Holdouts are at the end, after all training windows.') : '')
      + ' Click Generate windows to update the preview.';
    return;
  }
  var windowDays = Number(windowInput.value);
  var overlapping = !allow.disabled && allow.checked;
  strideInput.min = String(overlapping ? 1 : Math.max(1, windowDays));
  if (!overlapping && Number(strideInput.value) < windowDays) strideInput.value = String(windowDays);
  var sharedDays = windowDays - Number(strideInput.value);
  status.textContent = sharedDays > 0
    ? 'Overlap enabled: consecutive training windows share ' + sharedDays + ' days of market data.'
    : 'No overlap: stride is at least the window length. Existing visual windows change only after Generate windows.';
}

function _suiteFitScenarioTrainingCount() {
  var template = document.getElementById('suite-generator-template');
  var windowInput = document.getElementById('suite-generator-window');
  var strideInput = document.getElementById('suite-generator-stride');
  var cooldownInput = document.getElementById('suite-generator-cooldown');
  var trainingInput = document.getElementById('suite-generator-training');
  var holdoutInput = document.getElementById('suite-generator-holdout');
  var exchangeModeInput = document.getElementById('suite-generator-exchange-mode');
  if (!template || !windowInput || !strideInput || !trainingInput || !holdoutInput) {
    return { ok: false, message: 'Scenario Generator fields are unavailable.' };
  }
  var templateName = template.value;
  var windowDays = Math.max(1, parseInt(windowInput.value, 10) || 1);
  var strideDays = Math.max(1, parseInt(strideInput.value, 10) || 1);
  if (templateName === 'sweep_cycles') {
    strideDays = windowDays + Math.max(0, parseInt(cooldownInput && cooldownInput.value, 10) || 0);
    strideInput.value = String(strideDays);
  }
  var context = _suiteScenarioContext();
  var startMs = Date.parse(String(context.start_date || '') + 'T00:00:00Z');
  var endMs = Date.parse(String(context.end_date || '') + 'T00:00:00Z');
  if (!isFinite(startMs) || !isFinite(endMs) || endMs < startMs) {
    return { ok: false, message: 'Set a valid base start and end date before recalculating.' };
  }
  var availableDays = Math.floor((endMs - startMs) / 86400000) + 1;
  var totalWindows = availableDays < windowDays ? 0 : 1 + Math.floor((availableDays - windowDays) / strideDays);
  var holdouts = templateName === 'rolling_windows' ? 0 : Math.max(0, parseInt(holdoutInput.value, 10) || 0);
  var trainingWindows = Math.max(0, totalWindows - holdouts);
  if (templateName !== 'sweep_cycles') {
    trainingWindows = Math.min(48, trainingWindows);
    if (exchangeModeInput && exchangeModeInput.value === 'per_exchange') {
      var exchangeCount = Math.max(1, Array.isArray(context.exchanges) ? context.exchanges.length : 0);
      trainingWindows = Math.min(trainingWindows, Math.max(0, Math.floor(64 / exchangeCount) - holdouts));
    }
  }
  trainingInput.value = String(trainingWindows);
  return {
    ok: trainingWindows > 0,
    training_windows: trainingWindows,
    message: trainingWindows > 0
      ? ''
      : 'The base date range does not fit a training window after reserving Holdouts.'
  };
}

function _suiteAlignSweepStride() {
  var template = document.getElementById('suite-generator-template');
  if (!template) return null;
  var result = template.value === 'sweep_cycles' ? _suiteFitScenarioTrainingCount() : null;
  _suiteUpdateWindowSpacing();
  return result;
}

function _suiteGeneratorInteger(id) {
  var input = document.getElementById(id);
  return input ? parseInt(input.value, 10) : 0;
}

function _suiteGeneratorNumber(id) {
  var input = document.getElementById(id);
  return input ? Number(input.value) : 0;
}

function _suiteScenarioContextSignature(context) {
  return JSON.stringify({
    start_date: context.start_date || null,
    end_date: context.end_date || null,
    exchanges: Array.isArray(context.exchanges) ? context.exchanges : [],
  });
}

function _suiteCaptureScenarioGeneratorDraft() {
  var templateNode = document.getElementById('suite-generator-template');
  if (!templateNode) return null;
  var template = templateNode.value;
  var draft = {
    template: template,
    window_days: _suiteGeneratorInteger('suite-generator-window'),
    stride_days: _suiteGeneratorInteger('suite-generator-stride'),
    training_windows: _suiteGeneratorInteger('suite-generator-training'),
    holdout_windows: template === 'rolling_windows' ? 0 : _suiteGeneratorInteger('suite-generator-holdout'),
    exchange_mode: document.getElementById('suite-generator-exchange-mode').value,
    auto_windows: template === 'sweep_cycles',
    distribution: template === 'sweep_cycles' ? 'end_aligned' : (document.getElementById('suite-generator-distribution') || {}).value || 'end_aligned',
    holdout_placement: (document.getElementById('suite-generator-placement') || {}).value || 'end',
    allow_overlapping_windows: template === 'rolling_windows' && !(document.getElementById('suite-generator-overlap') || {}).disabled && (document.getElementById('suite-generator-overlap') || {}).checked === true,
  };
  if (_suiteState.scenarioGeneratorDraft && _suiteState.scenarioGeneratorDraft.windows) {
    draft.windows = JSON.parse(JSON.stringify(_suiteState.scenarioGeneratorDraft.windows));
  }
  if (template === 'sweep_cycles') {
    draft.balance_multiplier = _suiteGeneratorNumber('suite-generator-multiplier');
    draft.starting_balance = Number(_suiteScenarioContext().starting_balance);
    draft.refill_cost = _suiteGeneratorNumber('suite-generator-refill');
    draft.cooldown_days = _suiteGeneratorInteger('suite-generator-cooldown');
  }
  return draft;
}

function _suiteOpenScenarioGeneratorGuide() {
  if (typeof window.PBGUI_SCENARIO_GENERATOR_HELP === 'function') {
    window.PBGUI_SCENARIO_GENERATOR_HELP();
    return;
  }
  toast('Scenario Generator guide is unavailable', 'err');
}

function _suitePreviewScenarioTemplate() {
  _suiteAlignSweepStride();
  var context = _suiteScenarioContext();
  var draft = _suiteCaptureScenarioGeneratorDraft();
  if (!draft) return;
  if (draft.training_windows < 1) {
    _suiteState.scenarioPreview = null;
    _suiteState.scenarioPreviewContext = '';
    _suiteState.scenarioRequestId += 1;
    _suiteRender();
    toast('The base date range does not fit a training window after reserving Holdouts.', 'err');
    return;
  }
  delete draft.windows;
  var generatorSignature = JSON.stringify(draft);
  var template = draft.template;
  var payload = Object.assign({}, draft, {
    start_date: context.start_date,
    end_date: context.end_date,
    exchanges: Array.isArray(context.exchanges) ? context.exchanges : [],
  });
  _suiteState.scenarioGeneratorDraft = JSON.parse(JSON.stringify(payload));
  var contextSignature = _suiteScenarioContextSignature(context);
  var requestId = ++_suiteState.scenarioRequestId;
  var button = document.getElementById('suite-generator-preview-btn');
  if (button) { button.disabled = true; button.textContent = 'Generating...'; }
  apiFetch('/scenario-templates/preview', { method: 'POST', body: JSON.stringify(payload) }).then(function(preview) {
    if (requestId !== _suiteState.scenarioRequestId) return;
    var currentDraft = _suiteCaptureScenarioGeneratorDraft();
    if (currentDraft) delete currentDraft.windows;
    if (contextSignature !== _suiteScenarioContextSignature(_suiteScenarioContext()) || generatorSignature !== JSON.stringify(currentDraft)) {
      if (button && button.isConnected) { button.disabled = false; button.textContent = 'Generate windows'; }
      toast('Generator settings changed. Generate windows again.', 'err');
      return;
    }
    if (draft.distribution !== 'end_aligned' && (!preview || !preview.parameters || preview.parameters.distribution !== draft.distribution)) {
      throw new Error('The API does not support this window distribution yet. Restart the API and generate again.');
    }
    if (draft.holdout_windows && draft.distribution !== 'end_aligned' && preview.parameters.holdout_placement !== draft.holdout_placement) {
      throw new Error('The API does not support this Holdout placement yet. Restart the API and generate again.');
    }
    _suiteState.scenarioPreview = preview;
    _suiteState.scenarioPreviewContext = contextSignature;
    _suiteRender();
  }).catch(function(error) {
    if (requestId !== _suiteState.scenarioRequestId) return;
    toast(error.message || 'Window generation failed', 'err');
    if (button) { button.disabled = false; button.textContent = 'Generate windows'; }
  });
}

async function _suiteConfirmScenarioReplacement(action, confirmText) {
  if (_suiteState.editIdx < 0 || !document.getElementById('suite-sc-label')) return true;
  if (!window.PBGuiDialogs || typeof window.PBGuiDialogs.confirm !== 'function') {
    toast('Confirmation dialog unavailable. Reload the page and try again.', 'err');
    return false;
  }
  var scenarios = _suiteState.scenarios;
  var editIdx = _suiteState.editIdx;
  var accepted = await window.PBGuiDialogs.confirm({
    title: 'Replace Suite scenarios?',
    message: action + ' replaces all Suite scenarios, including the scenario currently being edited.',
    detail: 'Unsaved changes in the open scenario editor will be discarded.',
    confirmText: confirmText
  });
  return accepted && scenarios === _suiteState.scenarios && editIdx === _suiteState.editIdx;
}

async function _suiteApplyScenarioPreview(preserveVisual) {
  var preview = _suiteState.scenarioPreview;
  if (!preview || !Array.isArray(preview.training_scenarios)) return false;
  if (_suiteScenarioContextSignature(_suiteScenarioContext()) !== _suiteState.scenarioPreviewContext) {
    toast('Base dates or exchanges changed. Preview the scenario template again before applying.', 'err');
    return;
  }
  if (!(await _suiteConfirmScenarioReplacement('Applying generated training scenarios', 'Apply scenarios'))) return false;
  if (preview !== _suiteState.scenarioPreview || _suiteScenarioContextSignature(_suiteScenarioContext()) !== _suiteState.scenarioPreviewContext) {
    toast('Scenario preview changed. Preview the scenario template again before applying.', 'err');
    return;
  }
  _suiteState.enabled = true;
  _suiteState.scenarios = JSON.parse(JSON.stringify(preview.training_scenarios));
  _suiteState.aggregate = JSON.parse(JSON.stringify(preview.reducer || { default: 'mean' }));
  _suiteState.scenarioTemplate = JSON.parse(JSON.stringify(preview.provenance || null));
  _suiteState.editIdx = -1;
  if (_suiteState.onApplyScenarioPreview && (preview.contract_version !== 2 || preview.template === 'sweep_cycles')) _suiteState.onApplyScenarioPreview(preview);
  _suiteState.applyingGeneratedTemplate = true;
  _suiteNotifyStructuredSync();
  _suiteState.applyingGeneratedTemplate = false;
  _suiteRender(preserveVisual);
  toast('Applied ' + _suiteState.scenarios.length + ' generated training scenarios', 'ok');
  return true;
}

/* ── Toggle enabled ─────────────────────────────────────────── */
function _suiteToggle(on) {
  _suiteSaveEditingScenario();
  _suiteState.enabled = on;
  if (on) _suiteState.expanded = true;
  if (on && _suiteState.scenarios.length === 0) {
    _suiteState.scenarios.push({ label: 'base' });
  }
  _suiteRender();
  _suiteNotifyStructuredSync();
}

/* ── Apply built-in template ────────────────────────────────── */
async function _suiteApplyTemplate(name) {
  var t = _suiteTemplates[name];
  if (!t) return;
  if (!(await _suiteConfirmScenarioReplacement('Applying this template', 'Apply template'))) return;
  _suiteState.scenarios = JSON.parse(JSON.stringify(t.scenarios));
  _suiteState.aggregate = JSON.parse(JSON.stringify(t.aggregate));
  _suiteState.editIdx = -1;

  if (typeof cfgGetMs === 'function' && typeof cfgSetMs === 'function') {
    var baseEx = cfgGetMs('ms-cfg-exchanges');
    var needed = {};
    for (var i = 0; i < _suiteState.scenarios.length; i++) {
      var se = _suiteState.scenarios[i].exchanges;
      if (se) for (var j = 0; j < se.length; j++) needed[se[j]] = true;
    }
    var added = [];
    for (var ex in needed) {
      if (baseEx.indexOf(ex) < 0) { baseEx.push(ex); added.push(ex); }
    }
    if (added.length) {
      cfgSetMs('ms-cfg-exchanges', baseEx);
      toast('Added exchange(s) ' + added.join(', ') + ' to base config', 'ok');
    }
  }

  _suiteRender();
  _suiteNotifyStructuredSync();
  toast('Template "' + name + '" applied', 'ok');
}

/* ── Reset to single base scenario ──────────────────────────── */
async function _suiteResetToBase() {
  if (!(await _suiteConfirmScenarioReplacement('Resetting to the base scenario', 'Reset Suite'))) return;
  _suiteState.scenarios = [{ label: 'base' }];
  _suiteState.aggregate = { default: 'mean' };
  _suiteState.editIdx = -1;
  _suiteRender();
  _suiteNotifyStructuredSync();
  toast('Reset to base scenario', 'ok');
}

/* ── Scenarios table ────────────────────────────────────────── */
function _suiteRenderScenariosTable() {
  var s = _suiteState.scenarios;
  var h = '\x3Cdiv class="suite-scenarios-table" style="margin-bottom:var(--sp-md)">';
  h += '\x3Cdiv style="display:flex;align-items:center;justify-content:space-between;margin-bottom:var(--sp-sm)">';
  h += '\x3Cspan style="font-size:var(--fs-sm);font-weight:600">Scenarios (' + s.length + ')\x3C/span>';
  h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteAddScenario()">+ Add Scenario\x3C/button>';
  h += '\x3C/div>';

  if (s.length === 0) {
    h += '\x3Cdiv style="color:var(--text-dim);font-size:var(--fs-sm);padding:var(--sp-sm)">No scenarios defined. Add one or use a template.\x3C/div>';
  } else {
    h += '\x3Ctable class="tbl" style="font-size:var(--fs-sm)">';
    h += '\x3Cthead>\x3Ctr>\x3Cth style="width:30%">Label\x3C/th>\x3Cth>Details\x3C/th>\x3Cth style="width:120px">Actions\x3C/th>\x3C/tr>\x3C/thead>';
    h += '\x3Ctbody>';
    for (var i = 0; i < s.length; i++) {
      var sc = s[i];
      var isEditing = (_suiteState.editIdx === i);
      h += '\x3Ctr' + (isEditing ? ' style="background:rgba(77,166,255,.06)"' : '') + '>';
      h += '\x3Ctd style="font-weight:600">' + esc(sc.label || '(unnamed)') + '\x3C/td>';
      h += '\x3Ctd>' + _suiteScenarioSummary(sc) + '\x3C/td>';
      h += '\x3Ctd>';
      h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteEditScenario(' + i + ')" title="Edit">' +
           (isEditing ? 'Editing' : 'Edit') + '\x3C/button> ';
      h += '\x3Cbutton type="button" class="act-btn act-btn-danger" onclick="_suiteRemoveScenario(' + i + ')" title="Remove">\u00d7\x3C/button>';
      if (i > 0) {
        h += ' \x3Cbutton type="button" class="act-btn" onclick="_suiteMoveScenario(' + i + ',-1)" title="Move up">\u2191\x3C/button>';
      }
      if (i < s.length - 1) {
        h += ' \x3Cbutton type="button" class="act-btn" onclick="_suiteMoveScenario(' + i + ',1)" title="Move down">\u2193\x3C/button>';
      }
      h += '\x3C/td>\x3C/tr>';
    }
    h += '\x3C/tbody>\x3C/table>';
  }
  h += '\x3C/div>';
  return h;
}

/* ── Short summary of scenario ──────────────────────────────── */
function _suiteScenarioSummary(sc) {
  var parts = [];
  if (sc.exchanges && sc.exchanges.length > 0) parts.push('ex: ' + sc.exchanges.join(','));
  if (sc.start_date || sc.end_date) parts.push((sc.start_date || '...') + ' \u2192 ' + (sc.end_date || '...'));
  var coinsSummary = _suiteCoinValueSummary(sc.coins);
  if (coinsSummary) parts.push('coins: ' + coinsSummary);
  var ignoredSummary = _suiteCoinValueSummary(sc.ignored_coins);
  if (ignoredSummary) parts.push('ignored: ' + ignoredSummary);
  if (sc.coin_sources && Object.keys(sc.coin_sources).length > 0) parts.push('coin_src: ' + Object.keys(sc.coin_sources).length);
  if (sc.overrides && Object.keys(sc.overrides).length > 0) parts.push('overrides: ' + Object.keys(sc.overrides).length);
  return parts.length > 0
    ? '\x3Cspan style="color:var(--text-dim);font-size:var(--fs-xs)">' + esc(parts.join(' | ')) + '\x3C/span>'
    : '\x3Cspan style="color:var(--text-dim);font-size:var(--fs-xs)">base config\x3C/span>';
}

/* ── Scenario CRUD ──────────────────────────────────────────── */
function _suiteAddScenario() {
  _suiteSaveEditingScenario();
  _suiteState.scenarios.push({ label: 'scenario_' + (_suiteState.scenarios.length + 1) });
  _suiteState.editIdx = _suiteState.scenarios.length - 1;
  _suiteRender();
  _suiteNotifyStructuredSync();
}

function _suiteEditScenario(idx) {
  // Save current editing scenario before switching
  if (_suiteState.editIdx >= 0 && _suiteState.editIdx !== idx) {
    _suiteSaveEditingScenario();
  }
  _suiteState.editIdx = (_suiteState.editIdx === idx) ? -1 : idx;
  _suiteRender();
  _suiteNotifyStructuredSync();
}

function _suiteRemoveScenario(idx) {
  _suiteSaveEditingScenario();
  _suiteState.scenarios.splice(idx, 1);
  if (_suiteState.editIdx === idx) _suiteState.editIdx = -1;
  else if (_suiteState.editIdx > idx) _suiteState.editIdx--;
  _suiteRender();
  _suiteNotifyStructuredSync();
}

function _suiteMoveScenario(idx, dir) {
  _suiteSaveEditingScenario();
  var newIdx = idx + dir;
  if (newIdx < 0 || newIdx >= _suiteState.scenarios.length) return;
  var tmp = _suiteState.scenarios[idx];
  _suiteState.scenarios[idx] = _suiteState.scenarios[newIdx];
  _suiteState.scenarios[newIdx] = tmp;
  if (_suiteState.editIdx === idx) _suiteState.editIdx = newIdx;
  else if (_suiteState.editIdx === newIdx) _suiteState.editIdx = idx;
  _suiteRender();
  _suiteNotifyStructuredSync();
}

/* ── Scenario editor form ───────────────────────────────────── */
function _suiteRenderScenarioEditor() {
  var sc = _suiteState.scenarios[_suiteState.editIdx];
  if (!sc) return '';

  var h = '\x3Cdiv style="border:1px solid var(--accent);border-radius:6px;padding:var(--sp-md);margin-bottom:var(--sp-md);background:rgba(77,166,255,.03)">';
  h += '\x3Cdiv style="display:flex;justify-content:space-between;align-items:center;margin-bottom:var(--sp-sm)">';
  h += '\x3Cspan style="font-size:var(--fs-sm);font-weight:600;color:var(--accent)">Edit Scenario: ' + esc(sc.label || '') + '\x3C/span>';
  h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteSaveAndClose()">Done\x3C/button>';
  h += '\x3C/div>';

  /* Label */
  h += '\x3Cdiv class="form-row cols-4">';
  h += '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="Unique label for this scenario.\nUsed in result filenames.">label\x3C/span>\x3C/label>';
  h += '\x3Cinput type="text" id="suite-sc-label" value="' + esc(sc.label || '') + '">\x3C/div>';

  /* Start / End dates */
  h += _suiteBuildDateField('suite-sc-start', 'start_date', sc.start_date || '', 'Override start date for this scenario.\nLeave empty to use base config.', 'e.g. 2023-01-01');
  h += _suiteBuildDateField('suite-sc-end', 'end_date', sc.end_date || '', 'Override end date for this scenario.\nLeave empty to use base config.', 'e.g. now');
  h += '\x3C/div>';

  /* Exchanges checkboxes */
  var scEx = sc.exchanges || [];
  h += '\x3Cdiv class="form-group" style="margin-bottom:var(--sp-md)">';
  h += '\x3Clabel>\x3Cspan data-tip="Override exchanges for this scenario.\nLeave all unchecked to use base config.">exchanges\x3C/span>\x3C/label>';
  h += '\x3Cdiv style="display:flex;gap:var(--sp-md);flex-wrap:wrap">';
  for (var ei = 0; ei < _suiteState.exchanges.length; ei++) {
    var ex = _suiteState.exchanges[ei];
    h += '\x3Cdiv class="chk-row">\x3Cinput type="checkbox" id="suite-sc-ex-' + ex + '"' +
         (scEx.indexOf(ex) >= 0 ? ' checked' : '') + '>\x3Clabel for="suite-sc-ex-' + ex + '">' + ex + '\x3C/label>\x3C/div>';
  }
  h += '\x3C/div>\x3C/div>';

  /* Coins */
  h += '\x3Cdiv class="form-row cols-2">';
  h += _suiteBuildCoinValueField(sc, 'coins');
  h += _suiteBuildCoinValueField(sc, 'ignored_coins');
  h += '\x3C/div>';

  /* coin_sources */
  h += _suiteBuildCoinSourcesEditor(sc.coin_sources || {});

  /* Overrides */
  h += _suiteRenderOverrides(sc);

  h += '\x3C/div>';
  return h;
}

/* ── Overrides editor ───────────────────────────────────────── */
function _suiteRenderOverrides(sc) {
  var ov = sc.overrides || {};
  var keys = Object.keys(ov);

  var h = '\x3Cdiv style="margin-top:var(--sp-sm)">';
  h += '\x3Cdiv style="display:flex;align-items:center;justify-content:space-between;margin-bottom:var(--sp-xs)">';
  h += '\x3Clabel style="font-size:var(--fs-xs);color:var(--text-dim)">\x3Cspan data-tip="Override bot parameters for this scenario.\nFormat: bot.side.param_name = value\nOverrides are applied on top of the base config.">overrides (' + keys.length + ')\x3C/span>\x3C/label>';
  h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteAddOverride()">+ Override\x3C/button>';
  h += '\x3C/div>';

  if (keys.length > 0) {
    h += '\x3Ctable class="tbl" style="font-size:var(--fs-xs);margin-bottom:var(--sp-xs)">';
    h += '\x3Cthead>\x3Ctr>\x3Cth>Side\x3C/th>\x3Cth>Parameter\x3C/th>\x3Cth>Value\x3C/th>\x3Cth style="width:40px">\x3C/th>\x3C/tr>\x3C/thead>';
    h += '\x3Ctbody>';
    for (var ki = 0; ki < keys.length; ki++) {
      var k = keys[ki];
      // Parse dotted path: "bot.long.param" → side=long, param=param
      var kParts = k.split('.');
      var side, param;
      if (kParts.length >= 3 && kParts[0] === 'bot') {
        side = kParts[1]; param = kParts.slice(2).join('.');
      } else if (kParts.length >= 2) {
        side = kParts[0]; param = kParts.slice(1).join('.');
      } else {
        side = ''; param = k;
      }
      h += '\x3Ctr>';
      h += '\x3Ctd>' + esc(side) + '\x3C/td>';
      h += '\x3Ctd>' + esc(param) + '\x3C/td>';
       h += '\x3Ctd>\x3Cinput type="text" id="suite-ov-val-' + ki + '" value="' + esc(String(ov[k])) + '" ' +
         'style="' + _suiteInlineInputStyle + ';width:100px" ' +
           'onchange="_suiteUpdateOverrideVal(' + ki + ')">\x3C/td>';
      h += '\x3Ctd>\x3Cbutton type="button" class="act-btn act-btn-danger" onclick="_suiteRemoveOverride(\'' +
           k.replace(/'/g, "\\'") + '\')">\u00d7\x3C/button>\x3C/td>';
      h += '\x3C/tr>';
    }
    h += '\x3C/tbody>\x3C/table>';
  }

  /* Add override row */
  h += '\x3Cdiv id="suite-add-ov-row" style="display:none;margin-top:var(--sp-xs)">';
  h += '\x3Cdiv class="form-row cols-4" style="align-items:end">';
  h += '\x3Cdiv class="form-group">\x3Clabel>Side\x3C/label>\x3Cselect id="suite-ov-side">';
  h += '\x3Coption value="long">long\x3C/option>\x3Coption value="short">short\x3C/option>\x3C/select>\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Clabel>Parameter\x3C/label>\x3Cselect id="suite-ov-param">';
  var bp = _suiteState.botParams;
  for (var pi = 0; pi < bp.length; pi++) {
    var pk = typeof bp[pi] === 'string' ? bp[pi] : bp[pi].key;
    h += '\x3Coption value="' + esc(pk) + '">' + esc(pk) + '\x3C/option>';
  }
  h += '\x3C/select>\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Clabel>Value\x3C/label>\x3Cinput type="text" id="suite-ov-value" placeholder="0.5">\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Cbutton type="button" class="act-btn" onclick="_suiteConfirmOverride()" style="height:var(--btn-h)">Add\x3C/button>\x3C/div>';
  h += '\x3C/div>\x3C/div>';

  h += '\x3C/div>';
  return h;
}

function _suiteAddOverride() {
  var row = document.getElementById('suite-add-ov-row');
  if (row) row.style.display = '';
}

function _suiteConfirmOverride() {
  var side = document.getElementById('suite-ov-side').value;
  var param = document.getElementById('suite-ov-param').value;
  var val = document.getElementById('suite-ov-value').value.trim();
  if (!param || val === '') { toast('Parameter and value required', 'err'); return; }

  var key = 'bot.' + side + '.' + param;
  // Parse value: try number, then boolean, fallback string
  var parsed = val;
  if (val === 'true') parsed = true;
  else if (val === 'false') parsed = false;
  else if (!isNaN(Number(val)) && val !== '') parsed = Number(val);

  _suiteSaveEditingScenario();
  var sc = _suiteState.scenarios[_suiteState.editIdx];
  if (!sc) return;
  if (!sc.overrides) sc.overrides = {};
  sc.overrides[key] = parsed;
  _suiteRender();
  _suiteNotifyStructuredSync();
}

function _suiteRemoveOverride(key) {
  _suiteSaveEditingScenario();
  var sc = _suiteState.scenarios[_suiteState.editIdx];
  if (!sc || !sc.overrides) return;
  delete sc.overrides[key];
  if (Object.keys(sc.overrides).length === 0) delete sc.overrides;
  _suiteRender();
  _suiteNotifyStructuredSync();
}

function _suiteUpdateOverrideVal(ki) {
  _suiteSaveEditingScenario();
  _suiteNotifyStructuredSync();
}

/* ── Scenario coin values: inherit, list, text or {long, short} ─ */
function _suiteCoinValueForm(value) {
  if (value == null) return 'inherit';
  if (typeof value === 'string') return 'text';
  if (typeof value === 'object' && !Array.isArray(value)) return 'sides';
  return 'list';
}

function _suiteCoinSideMode(sides, side) {
  if (!Object.prototype.hasOwnProperty.call(sides, side)) return 'absent';
  if (sides[side] === null) return 'null';
  return typeof sides[side] === 'string' ? 'text' : 'list';
}

function _suiteCoinValueSummary(value) {
  if (value == null) return '';
  if (typeof value === 'string') return value.trim() ? value.trim() : '""';
  if (Array.isArray(value)) return value.length ? String(value.length) : 'none';
  if (typeof value !== 'object') return '';
  var parts = ['long', 'short'].filter(function(side) {
    return Object.prototype.hasOwnProperty.call(value, side);
  }).map(function(side) {
    var item = value[side];
    if (Array.isArray(item)) return side + ' ' + (item.length ? item.length : 'none');
    if (item === null) return side + ' null';
    return side + ' ' + (String(item).trim() || '""');
  });
  return parts.length ? parts.join(', ') : '{}';
}

function _suiteBuildCoinTextField(id, label, value) {
  return '\x3Cdiv class="form-group">\x3Clabel for="' + id + '">' + esc(label) + '\x3C/label>' +
    '\x3Cinput type="text" id="' + id + '" value="' + esc(value) + '" spellcheck="false" autocomplete="off" oninput="_suiteNotifyStructuredSync()">\x3C/div>';
}

function _suiteBuildCoinSideField(base, key, side, sides) {
  var label = side === 'long' ? 'Long' : 'Short';
  var mode = _suiteCoinSideMode(sides, side);
  var choices = [['absent', 'Not set'], ['list', 'List'], ['text', 'Text']];
  if (mode === 'null') choices.push(['null', 'null']);
  var h = '\x3Cdiv class="form-group">\x3Clabel for="' + base + '-' + side + '-mode">' + label + '\x3C/label>';
  h += '\x3Cselect id="' + base + '-' + side + '-mode" aria-label="' + key + ' ' + side + ' form" onchange="_suiteChangeCoinSideMode(\'' + key + '\', \'' + side + '\', this.value)">';
  choices.forEach(function(choice) {
    h += '\x3Coption value="' + choice[0] + '"' + (choice[0] === mode ? ' selected' : '') + '>' + choice[1] + '\x3C/option>';
  });
  h += '\x3C/select>\x3C/div>';
  if (mode === 'text') h += _suiteBuildCoinTextField(base + '-' + side + '-text', label + ' text', sides[side]);
  else if (mode === 'list') h += _suiteBuildCoinMsField(base + '-' + side + '-ms', label + ' list', label + ' selection. An empty list is saved explicitly.', 'Type to search...');
  return h;
}

function _suiteBuildCoinValueField(sc, key) {
  var base = _suiteCoinFieldIds[key];
  var value = sc[key];
  var form = _suiteCoinValueForm(value);
  var h = '\x3Cdiv class="form-group">';
  h += '\x3Clabel>\x3Cspan data-tip="' + esc(_suiteCoinFieldTips[key]) + '">' + key + '\x3C/span>\x3C/label>';
  h += '\x3Cselect id="' + base + '-form" aria-label="' + key + ' form" onchange="_suiteChangeCoinForm(\'' + key + '\', this.value)">';
  [['inherit', 'Inherit (base config)'], ['list', 'List'], ['text', 'Text'], ['sides', 'Long/Short']].forEach(function(choice) {
    h += '\x3Coption value="' + choice[0] + '"' + (choice[0] === form ? ' selected' : '') + '>' + choice[1] + '\x3C/option>';
  });
  h += '\x3C/select>';
  if (form === 'text') {
    h += _suiteBuildCoinTextField(base + '-text', key + ' text', value);
  } else if (form === 'sides') {
    ['long', 'short'].forEach(function(side) { h += _suiteBuildCoinSideField(base, key, side, value); });
  } else if (form === 'list') {
    h += _suiteBuildCoinMsField(base + '-ms', 'List', 'Select coins. An empty list is saved as an explicit empty override; choose Inherit to use the base config.', 'Type to search...');
  }
  return h + '\x3C/div>';
}

function _suiteInitCoinValueFields(sc) {
  Object.keys(_suiteCoinFieldIds).forEach(function(key) {
    var base = _suiteCoinFieldIds[key];
    var value = sc[key];
    var form = _suiteCoinValueForm(value);
    if (form === 'list') {
      _suiteInitCoinMs(base + '-ms', value);
    } else if (form === 'sides') {
      ['long', 'short'].forEach(function(side) {
        if (_suiteCoinSideMode(value, side) === 'list') _suiteInitCoinMs(base + '-' + side + '-ms', value[side]);
      });
    }
  });
}

function _suiteReadCoinList(id, fallback) {
  return _suiteMsState[id] ? _suiteGetCoinMsSelected(id) : fallback.slice();
}

function _suiteReadCoinText(id, fallback) {
  var node = document.getElementById(id);
  return node ? node.value.trim() : fallback;
}

/* Read the rendered value; the authored form (and so empty values) never changes here. */
function _suiteReadCoinValueField(sc, key) {
  var base = _suiteCoinFieldIds[key];
  var original = sc[key];
  var form = _suiteCoinValueForm(original);
  if (form === 'inherit') return original === null ? null : undefined;
  if (form === 'text') return _suiteReadCoinText(base + '-text', original);
  if (form === 'list') return _suiteReadCoinList(base + '-ms', original);
  var result = {};
  ['long', 'short'].forEach(function(side) {
    var mode = _suiteCoinSideMode(original, side);
    if (mode === 'null') result[side] = null;
    else if (mode === 'text') result[side] = _suiteReadCoinText(base + '-' + side + '-text', original[side]);
    else if (mode === 'list') result[side] = _suiteReadCoinList(base + '-' + side + '-ms', original[side]);
  });
  return result;
}

function _suiteSaveCoinValueField(sc, key) {
  var value = _suiteReadCoinValueField(sc, key);
  if (value === undefined) delete sc[key];
  else sc[key] = value;
}

function _suiteConvertCoinValue(value, form) {
  var current = _suiteCoinValueForm(value);
  if (current === form) return value;
  if (form === 'inherit') return undefined;
  if (form === 'text') {
    if (current === 'sides' && typeof value.long === 'string' && value.long === value.short) return value.long;
    return '';
  }
  if (form === 'sides') {
    if (Array.isArray(value)) return { long: value.slice(), short: value.slice() };
    if (typeof value === 'string') return { long: value, short: value };
    return { long: [], short: [] };
  }
  var merged = [];
  if (current === 'sides') {
    ['long', 'short'].forEach(function(side) {
      (Array.isArray(value[side]) ? value[side] : []).forEach(function(item) {
        if (merged.indexOf(item) < 0) merged.push(item);
      });
    });
  }
  return merged;
}

function _suiteEditingScenarioForCoins() {
  var sc = _suiteState.scenarios[_suiteState.editIdx];
  if (sc) _suiteSaveEditingScenario();
  return sc;
}

function _suiteChangeCoinForm(key, form) {
  if (['inherit', 'list', 'text', 'sides'].indexOf(form) < 0) return;
  var sc = _suiteEditingScenarioForCoins();
  if (!sc) return;
  var converted = _suiteConvertCoinValue(sc[key], form);
  if (converted === undefined) delete sc[key];
  else sc[key] = converted;
  _suiteRender(true);
  _suiteNotifyStructuredSync();
}

function _suiteChangeCoinSideMode(key, side, mode) {
  if (['long', 'short'].indexOf(side) < 0 || ['absent', 'list', 'text', 'null'].indexOf(mode) < 0) return;
  var sc = _suiteEditingScenarioForCoins();
  var sides = sc && sc[key];
  if (!sides || typeof sides !== 'object' || Array.isArray(sides)) return;
  if (mode === 'absent') delete sides[side];
  else if (mode === 'null') sides[side] = null;
  else if (mode === 'text') sides[side] = Array.isArray(sides[side]) && sides[side].length ? sides[side].join(',') : '';
  else sides[side] = typeof sides[side] === 'string' && sides[side].trim() ? sides[side].split(',').map(function(item) { return item.trim(); }).filter(Boolean) : [];
  _suiteRender(true);
  _suiteNotifyStructuredSync();
}

/* ── Save editing scenario from form → state ─────────────── */
function _suiteSaveEditingScenario() {
  var idx = _suiteState.editIdx;
  if (idx < 0 || idx >= _suiteState.scenarios.length) return;

  var labelEl = document.getElementById('suite-sc-label');
  if (!labelEl) return;  // editor form not rendered

  var sc = _suiteState.scenarios[idx];
  sc.label = labelEl.value.trim() || 'unnamed';

  // Start / end dates
  var sd = (document.getElementById('suite-sc-start') || {}).value || '';
  var ed = (document.getElementById('suite-sc-end') || {}).value || '';
  if (sd.trim()) sc.start_date = sd.trim(); else delete sc.start_date;
  if (ed.trim()) sc.end_date = ed.trim(); else delete sc.end_date;

  // Exchanges
  var exArr = [];
  for (var ei = 0; ei < _suiteState.exchanges.length; ei++) {
    var cb = document.getElementById('suite-sc-ex-' + _suiteState.exchanges[ei]);
    if (cb && cb.checked) exArr.push(_suiteState.exchanges[ei]);
  }
  if (exArr.length > 0) sc.exchanges = exArr; else delete sc.exchanges;

  // Coins and ignored coins keep their authored list/text/side form.
  _suiteSaveCoinValueField(sc, 'coins');
  _suiteSaveCoinValueField(sc, 'ignored_coins');

  // coin_sources
  var csObj = _suiteCollectCoinSources();
  if (Object.keys(csObj).length > 0) sc.coin_sources = csObj; else delete sc.coin_sources;

  // Overrides: re-read values from inputs
  if (sc.overrides) {
    var oKeys = Object.keys(sc.overrides);
    for (var oi = 0; oi < oKeys.length; oi++) {
      var valEl = document.getElementById('suite-ov-val-' + oi);
      if (valEl) {
        var v = valEl.value.trim();
        if (v === 'true') sc.overrides[oKeys[oi]] = true;
        else if (v === 'false') sc.overrides[oKeys[oi]] = false;
        else if (!isNaN(Number(v)) && v !== '') sc.overrides[oKeys[oi]] = Number(v);
        else sc.overrides[oKeys[oi]] = v;
      }
    }
  }
  _suiteNotifyStructuredSync();
}

function _suiteSaveAndClose() {
  _suiteSaveEditingScenario();
  _suiteState.editIdx = -1;
  _suiteRender();
  _suiteNotifyStructuredSync();
}

/* ── Aggregate settings ─────────────────────────────────────── */
function _suiteAggregateMethods() {
  return _suiteState.preserveMarketIdentifiers
    ? ['mean', 'min', 'max', 'std', 'median']
    : ['mean', 'min', 'max'];
}

function _suiteAggregateMethodOptions(selected, defaultMethod) {
  var methods = _suiteAggregateMethods();
  var h = '';
  for (var index = 0; index < methods.length; index++) {
    var method = methods[index];
    h += '\x3Coption value="' + method + '"' + (method === selected || (!selected && method === defaultMethod) ? ' selected' : '') + '>' + method + '\x3C/option>';
  }
  return h;
}

function _suiteRenderAggregate() {
  var agg = _suiteState.aggregate;
  var h = '\x3Cdiv class="expander" id="exp-suite-agg">';
  h += '\x3Cdiv class="expander-header" onclick="toggleExpander(\'exp-suite-agg\')">';
  h += '\x3Cspan class="arrow">\u25B6\x3C/span> Aggregate Settings';
  h += '\x3C/div>';
  h += '\x3Cdiv class="expander-body">';

  /* Default method */
  h += '\x3Cdiv class="form-row cols-4" style="margin-bottom:var(--sp-sm)">';
  h += '\x3Cdiv class="form-group">\x3Clabel>\x3Cspan data-tip="Default aggregation method for all metrics.\nPB8 supports mean, min, max, std, and median.">default method\x3C/span>\x3C/label>';
  h += '\x3Cselect id="suite-agg-default" onchange="_suiteUpdateAggDefault()">';
  h += _suiteAggregateMethodOptions(agg.default, 'mean');
  h += '\x3C/select>\x3C/div>';
  h += '\x3C/div>';

  /* Per-metric overrides */
  var metricKeys = Object.keys(agg).filter(function(k) { return k !== 'default'; });
  var metricOptions = _suiteAggMetricOptions(metricKeys);
  h += '\x3Cdiv style="margin-bottom:var(--sp-xs)">';
  h += '\x3Cdiv style="display:flex;align-items:center;justify-content:space-between;margin-bottom:var(--sp-xs)">';
  h += '\x3Clabel style="font-size:var(--fs-xs);color:var(--text-dim)">Metric overrides (' + metricKeys.length + ')\x3C/label>';
  h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteAddAggMetric()">+ Metric\x3C/button>';
  h += '\x3C/div>';

  if (metricKeys.length > 0) {
    for (var mi = 0; mi < metricKeys.length; mi++) {
      var mk = metricKeys[mi];
      h += '\x3Cdiv style="display:flex;gap:var(--sp-sm);align-items:center;margin-bottom:2px">';
      h += '\x3Cspan style="font-size:var(--fs-xs);flex:1">' + esc(mk) + '\x3C/span>';
      h += '\x3Cselect id="suite-agg-m-' + mi + '" style="' + _suiteInlineSelectStyle + ';width:90px" onchange="_suiteUpdateAggMetric(\'' + mk.replace(/'/g, "\\'") + '\',' + mi + ')">';
      h += _suiteAggregateMethodOptions(agg[mk], 'mean');
      h += '\x3C/select>';
      h += '\x3Cbutton type="button" class="act-btn act-btn-danger" onclick="_suiteRemoveAggMetric(\'' + mk.replace(/'/g, "\\'") + '\')">\u00d7\x3C/button>';
      h += '\x3C/div>';
    }
  }

  /* Add metric row */
  h += '\x3Cdiv id="suite-add-agg-row" style="display:none;margin-top:var(--sp-xs)">';
  h += '\x3Cdiv style="display:flex;gap:var(--sp-sm);align-items:end">';
  h += '\x3Cdiv class="form-group" style="flex:1">\x3Clabel>Metric\x3C/label>\x3Cselect id="suite-agg-sel">';
  for (var ami = 0; ami < metricOptions.length; ami++) {
    h += '\x3Coption value="' + esc(metricOptions[ami]) + '">' + esc(metricOptions[ami]) + '\x3C/option>';
  }
  h += '\x3C/select>\x3C/div>';
  h += '\x3Cdiv class="form-group">\x3Clabel>Method\x3C/label>\x3Cselect id="suite-agg-method">';
  h += _suiteAggregateMethodOptions('', 'max');
  h += '\x3C/select>\x3C/div>';
  h += '\x3Cbutton type="button" class="act-btn" onclick="_suiteConfirmAggMetric()" style="height:var(--btn-h)">Add\x3C/button>';
  h += '\x3C/div>\x3C/div>';

  h += '\x3C/div>';
  h += '\x3C/div>\x3C/div>';
  return h;
}

function _suiteUpdateAggDefault() {
  var sel = document.getElementById('suite-agg-default');
  if (sel) _suiteState.aggregate.default = sel.value;
  _suiteNotifyStructuredSync();
}

function _suiteUpdateAggMetric(key, idx) {
  var sel = document.getElementById('suite-agg-m-' + idx);
  if (sel) _suiteState.aggregate[key] = sel.value;
  _suiteNotifyStructuredSync();
}

function _suiteAddAggMetric() {
  var row = document.getElementById('suite-add-agg-row');
  if (row) row.style.display = '';
}

function _suiteConfirmAggMetric() {
  var metric = document.getElementById('suite-agg-sel').value;
  var method = document.getElementById('suite-agg-method').value;
  if (!metric) return;
  _suiteState.aggregate[metric] = method;
  _suiteRender();
  _suiteNotifyStructuredSync();
}

function _suiteRemoveAggMetric(key) {
  delete _suiteState.aggregate[key];
  _suiteRender();
  _suiteNotifyStructuredSync();
}

/* ── coin_sources helpers ─────────────────────────────────── */
function _suiteInitCoinSources(sc) {
  if (typeof kvInit !== 'function') return;
  var prefix = _suiteCoinSourcesPrefix;
  kvInit(prefix, (sc && sc.coin_sources) || {});
  var exchangeEl = document.getElementById(prefix + '-exchange');
  if (exchangeEl) {
    var scenarioEx = Array.isArray(sc && sc.exchanges) ? sc.exchanges : [];
    var nextExchange = exchangeEl.value;
    if (scenarioEx.length && _suiteState.exchanges.indexOf(scenarioEx[0]) >= 0) nextExchange = scenarioEx[0];
    else if (!nextExchange || _suiteState.exchanges.indexOf(nextExchange) < 0) nextExchange = _suiteState.exchanges[0] || 'binance';
    exchangeEl.value = nextExchange;
  }
  kvUpdateExpanderCount(prefix);
  kvLoadCoins(prefix);
}

function _suiteCollectCoinSources() {
  if (typeof kvCollect === 'function') return kvCollect(_suiteCoinSourcesPrefix);
  return {};
}

function _suiteVisualWindows() {
  var draft = _suiteState.scenarioGeneratorDraft || {};
  if (Array.isArray(draft.windows)) return JSON.parse(JSON.stringify(draft.windows));
  var preview = _suiteState.scenarioPreview;
  var template = _suiteState.scenarioTemplate || {};
  if (!_suiteState.enabled && !preview) return [];
  if (!preview && Array.isArray(template.parameters && template.parameters.windows)) return JSON.parse(JSON.stringify(template.parameters.windows));
  var context = _suiteScenarioContext();
  var train = preview ? preview.training_scenarios : _suiteState.scenarios;
  var holdouts = preview ? preview.holdout_scenarios : template.holdout_scenarios || [];
  return (train || []).map(function(s, i) { return {id:'training_'+i,role:'training',label:s.label||'training_'+i,start_date:s.start_date||context.start_date,end_date:s.end_date||context.end_date,scenario:JSON.parse(JSON.stringify(s))}; })
    .concat(holdouts.map(function(s,i){return {id:'holdout_'+i,role:'holdout',label:s.label||'holdout_'+i,start_date:s.start_date,end_date:s.end_date,scenario:JSON.parse(JSON.stringify(s))};}));
}

function _suiteMountVisual(host) {
  var context = _suiteScenarioContext();
  _suiteState.visualContextSignature = _suiteScenarioContextSignature(context);
  window.PBGuiScenarioVisual.mount(host, {
    apiBase:_suiteState.apiBase, context:context, referenceExchanges:_suiteState.exchanges,
    windows:_suiteVisualWindows(),
    settings:function(){return _suiteCaptureScenarioGeneratorDraft() || {};},
    coverage:function() {
      var button=document.getElementById('opted-sidebar-ohlcv-preflight-btn');
      if(button)button.click();
    },
    change:function(windows) {
      var draft = _suiteCaptureScenarioGeneratorDraft() || {};
      draft.windows=windows;
      _suiteState.scenarioGeneratorDraft=draft;
      _suiteState.scenarioPreview=null;
      _suiteState.scenarioRequestId++;
      if(typeof scheduleStructuredEditorSync==='function')scheduleStructuredEditorSync();
    },
    apply:async function(windows) {
      // Revalidate the existing draft against the current form without discarding windows.
      context = _suiteScenarioContext();
      var signature=_suiteScenarioContextSignature(context);
      var draft=_suiteCaptureScenarioGeneratorDraft() || {};
      var payload=Object.assign({},draft,{windows:windows,start_date:context.start_date,end_date:context.end_date,exchanges:context.exchanges,reducer:_suiteState.aggregate});
      var generation=++_suiteState.scenarioRequestId;
      var preview=await apiFetch('/scenario-templates/preview',{method:'POST',body:JSON.stringify(payload)});
      if(generation!==_suiteState.scenarioRequestId || signature!==_suiteScenarioContextSignature(_suiteScenarioContext()))throw new Error('Windows changed during validation. Apply again.');
      if(!preview||!Array.isArray(preview.training_scenarios))throw new Error('The API did not return training scenarios. Restart the API and try again.');
      _suiteState.scenarioPreview=preview;
      _suiteState.scenarioPreviewContext=signature;
      _suiteState.scenarioGeneratorDraft=Object.assign({},draft,{windows:(preview.parameters && preview.parameters.windows) || windows});
      if (!(await _suiteApplyScenarioPreview(true))) return false;
      if(_suiteState.scenarioTemplate!==null && JSON.stringify(_suiteState.scenarios)===JSON.stringify(preview.training_scenarios)){
        var table=document.querySelector('#suite-container .suite-scenarios-table');
        if(table)table.scrollIntoView({block:'nearest'});
      }else throw new Error('Scenarios were not applied. Close the individual scenario editor and try again.');
      return true;
    }
  });
}

function suiteRefreshVisualContext() {
  var host = document.getElementById('suite-visual-host');
  if (!host || !window.PBGuiScenarioVisual) return;
  var context = _suiteScenarioContext();
  var signature = _suiteScenarioContextSignature(context);
  if (signature === _suiteState.visualContextSignature) return;
  var start = Date.parse(context.start_date), end = Date.parse(context.end_date);
  if (!Number.isFinite(start) || !Number.isFinite(end) || start > end) return;
  _suiteState.scenarioPreview = null;
  _suiteState.scenarioRequestId++;
  _suiteUpdateWindowSpacing();
  _suiteMountVisual(host);
}


function suiteValidateAppliedWindows(suite, context) {
  if (!suite.suite_enabled) return;
  var draft = suite.scenario_generator || {};
  if (!Array.isArray(draft.windows) || !draft.windows.length) return;
  var template = suite.scenario_template || {};
  var applied = (suite.scenarios || []).map(function(s) {
    return {role:'training', start_date:s.start_date || context.start_date, end_date:s.end_date || context.end_date};
  }).concat((template.holdout_scenarios || []).map(function(s) {
    return {role:'holdout', start_date:s.start_date, end_date:s.end_date};
  }));
  function signature(windows) {
    return JSON.stringify(windows.map(function(w) {
      return [w.role, w.start_date, w.end_date].join('|');
    }).sort());
  }
  if (signature(draft.windows) !== signature(applied)) {
    throw new Error('The visual windows have not been applied to the saved scenarios. Click "Check & Apply windows" before saving or queueing.');
  }
  var isoDate = /^\d{4}-\d{2}-\d{2}$/;
  if (applied.some(function(w) {
    return (isoDate.test(context.start_date || '') && w.start_date < context.start_date) ||
      (isoDate.test(context.end_date || '') && w.end_date > context.end_date);
  })) {
    throw new Error('Scenario windows are outside the current base dates. Adjust the windows and click "Check & Apply windows" before saving or queueing.');
  }
}
