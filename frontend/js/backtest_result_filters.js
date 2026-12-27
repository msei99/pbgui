/* Local, tab-persistent filters for the shared Backtest Results table. */
(function () {
  'use strict';
  var NUMERIC = ['adg', 'adg_w_usd', 'gain', 'drawdown_worst', 'drawdown_worst_w_usd',
    'sharpe_ratio', 'sharpe_ratio_w_usd', 'starting_balance', 'final_balance',
    'final_equity', 'balance_equity_diff', 'twe_long', 'twe_short', 'pos_long', 'pos_short'];
  var OPERATORS = ['>', '>=', '<', '<='];
  var PERIODS = ['all', '24h', '2d', '7d', 'custom'];
  var SHOW = ['all', 'selected', 'liquidated'];
  var SCOPES = ['all', 'training', 'holdout', 'full', 'other'];

  function coinName(value) {
    return typeof value === 'string' ? value.trim().toUpperCase() : '';
  }
  function validCoin(value) {
    return /^[\p{L}\p{N}._:@$+\-]{1,64}$/u.test(coinName(value));
  }
  function validCoins(value) {
    return Array.isArray(value) && value.length <= 32 && value.every(validCoin);
  }
  function empty() { return {coins: [], metrics: [], period: 'all', from: '', to: '', scope: 'all', show: 'all'}; }
  function normalize(raw) {
    raw = raw && typeof raw === 'object' ? raw : {};
    var result = empty();
    if (validCoins(raw.coins)) result.coins = Array.from(new Set(raw.coins.map(coinName)));
    if (PERIODS.includes(raw.period)) result.period = raw.period;
    if (SHOW.includes(raw.show)) result.show = raw.show;
    if (SCOPES.includes(raw.scope)) result.scope = raw.scope;
    ['from', 'to'].forEach(function (key) {
      if (typeof raw[key] === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(raw[key])) result[key] = raw[key];
    });
    result.metrics = (Array.isArray(raw.metrics) ? raw.metrics : []).slice(0, 8).filter(function (rule) {
      return rule && NUMERIC.includes(rule.metric) && OPERATORS.includes(rule.op);
    }).map(function (rule) {
      return {metric: rule.metric, op: rule.op, value: String(rule.value == null ? '' : rule.value).slice(0, 64)};
    });
    return result;
  }
  function number(value) {
    if (value === null || value === undefined || typeof value === 'boolean' || String(value).trim() === '') return NaN;
    var parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : NaN;
  }
  function patchState(state, patch) {
    if (!patch || typeof patch !== 'object' || Array.isArray(patch) ||
        Object.keys(patch).some(function (key) { return !['metrics', 'period', 'from', 'to', 'scope', 'show', 'coins'].includes(key); })) throw new Error('Invalid result filters.');
    if ('coins' in patch && !validCoins(patch.coins)) throw new Error('Use a list of up to 32 valid coin names.');
    if ('show' in patch && !SHOW.includes(patch.show)) throw new Error('Invalid result display filter.');
    if ('period' in patch && !PERIODS.includes(patch.period) || 'scope' in patch && !SCOPES.includes(patch.scope)) throw new Error('Invalid result filter choice.');
    ['from', 'to'].forEach(function (key) {
      if (key in patch && (typeof patch[key] !== 'string' || patch[key] !== '' && !Number.isFinite(day(patch[key])))) throw new Error('Enter valid result dates.');
    });
    if ('metrics' in patch) {
      if (!Array.isArray(patch.metrics) || patch.metrics.length > 8) throw new Error('Use at most eight metric filters.');
      patch.metrics.forEach(function (rule) {
        if (!rule || typeof rule !== 'object' || Object.keys(rule).sort().join(',') !== 'metric,op,value' ||
            !NUMERIC.includes(rule.metric) || !OPERATORS.includes(rule.op) ||
            !['string', 'number'].includes(typeof rule.value) || String(rule.value).length > 64 ||
            !Number.isFinite(number(rule.value))) throw new Error('Enter a finite numeric threshold for a supported metric.');
      });
    }
    var merged = normalize(Object.assign({}, state, patch));
    if (merged.from && merged.to && merged.from > merged.to) throw new Error('From date must not be after To date.');
    return merged;
  }
  function day(value, next) {
    var match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value || '');
    if (!match) return NaN;
    var date = new Date(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
    if (date.getFullYear() !== Number(match[1]) || date.getMonth() !== Number(match[2]) - 1 || date.getDate() !== Number(match[3])) return NaN;
    if (next) date.setDate(date.getDate() + 1);
    return date.getTime();
  }
  function stamp(value) {
    if (value === null || value === undefined || value === '') return NaN;
    if (typeof value === 'number' || /^\d+(?:\.\d+)?$/.test(String(value))) {
      var numeric = number(value);
      return numeric < 1e12 ? numeric * 1000 : numeric;
    }
    return Date.parse(value);
  }
  function scope(row) {
    var text = [row.path, row.config_name, row.result_name, row.loop_compare_label, row.scenario_label, row.exchange_dir].join('/').toLowerCase();
    if (/(?:^|[\/_.\s-])holdout(?:[\/_.\s-]|$)/.test(text)) return 'holdout';
    if (/full[ _-]?(?:time[ _-]?)?range/.test(text)) return 'full';
    if (/(?:^|[\/_.\s-])train(?:ing)?(?:[\/_.\s-]|$)/.test(text)) return 'training';
    if (/(?:^|\/)combined(?:\/|$)/.test(text)) return 'full';
    return 'other';
  }
  function filter(rows, raw, now, selectedPaths) {
    var state = normalize(raw), error = '', lower = -Infinity, upper = Infinity;
    var coins = new Set(state.coins);
    var rules = state.metrics.filter(function (rule) { return rule.value.trim() !== ''; });
    if (rules.some(function (rule) { return !Number.isFinite(number(rule.value)); })) error = 'Enter a valid numeric threshold.';
    if (state.period === 'custom') {
      if (state.from) lower = day(state.from, false);
      if (state.to) upper = day(state.to, true);
      if (Number.isNaN(lower) || Number.isNaN(upper)) error = 'Enter valid result dates.';
      else if (lower >= upper) error = 'From date must not be after To date.';
    } else if (state.period !== 'all') {
      upper = (now == null ? Date.now() : now) + 1;
      lower = upper - 1 - {'24h': 24, '2d': 48, '7d': 168}[state.period] * 3600000;
    }
    if (error) return {rows: [], error: error};
    return {error: '', rows: rows.filter(function (row) {
      if (coins.size && (!Array.isArray(row.coins) || !row.coins.some(coin => coins.has(coin) || coins.has(coinName(coin))))) return false;
      if (state.show === 'selected' && !selectedPaths?.has(row.path)) return false;
      if (state.show === 'liquidated' && row.liquidated !== true) return false;
      if (state.scope !== 'all' && scope(row) !== state.scope) return false;
      if (lower !== -Infinity || upper !== Infinity) {
        var time = stamp(row.modified);
        if (!Number.isFinite(time) || time < lower || time >= upper) return false;
      }
      return rules.every(function (rule) {
        var actual = number(row[rule.metric]), wanted = number(rule.value);
        if (!Number.isFinite(actual)) return false;
        return rule.op === '>' ? actual > wanted : rule.op === '>=' ? actual >= wanted : rule.op === '<' ? actual < wanted : actual <= wanted;
      });
    })};
  }
  function create(host, options) {
    var state = empty(), timer = null, listeners = new AbortController();
    try {
      const saved = JSON.parse(sessionStorage.getItem(options.key) || 'null');
      state = normalize(saved);
      if (options.persistSelection && state.show === 'selected' && Array.isArray(saved.selectedPaths)) {
        const paths = options.selection();
        saved.selectedPaths.forEach(path => { if (typeof path === 'string') paths.add(path); });
      }
    } catch (_) {}
    function save() {
      // PB9 already stores the selection in its Results view. Keep PB7/8 row
      // identities local to this tab, separate from the AI filter receipt.
      const saved = options.persistSelection && state.show === 'selected'
        ? {...state, selectedPaths:Array.from(options.selection())} : state;
      try { sessionStorage.setItem(options.key, JSON.stringify(saved)); } catch (_) {}
    }
    function element(tag, text, className) {
      var node = document.createElement(tag);
      if (text) node.textContent = text;
      if (className) node.className = className;
      return node;
    }
    function select(label, values, value) {
      var node = element('select', '', 'sb-input');
      node.setAttribute('aria-label', label);
      values.forEach(function (item) { node.add(new Option(item[1], item[0])); });
      node.value = value;
      return node;
    }
    function control(label, input) {
      var node = element('label', '', 'result-filter-control');
      node.append(element('span', label), input);
      return node;
    }
    var toolbar = element('div', '', 'result-filter-row');
    var period = select('Result time', [['all', 'All time'], ['24h', 'Last 24 h'], ['2d', 'Last 2 days'], ['7d', 'Last 7 days'], ['custom', 'Custom dates']], state.period);
    period.id = 'results-time-filter';
    var from = element('input', '', 'sb-input'), to = element('input', '', 'sb-input');
    from.type = to.type = 'date'; from.id = 'results-date-from'; to.id = 'results-date-to';
    from.value = state.from; to.value = state.to;
    var fromControl = control('From', from), toControl = control('To', to);
    var scopeSelect = select('Result scope', [['all', 'All types'], ['training', 'Training windows'], ['holdout', 'Holdout'], ['full', 'Combined / full range'], ['other', 'Other']], state.scope);
    scopeSelect.id = 'results-scope-filter';
    var show = select('Show', [['all', 'All results'], ['selected', 'Selected only'], ['liquidated', 'Liquidated only']], state.show);
    show.id = 'results-show-filter';
    var coinWrap = element('div', '', 'ms-wrap');
    coinWrap.id = 'results-coins-filter';
    var coinInput = element('input', '', 'ms-input');
    coinInput.autocomplete = 'off';
    coinInput.setAttribute('aria-label', 'Coins');
    coinInput.title = 'Match any selected coin exactly, ignoring case';
    var coinMenu = element('div', '', 'ms-dropdown');
    coinWrap.append(coinInput, coinMenu);
    var picker = window.PBGuiEditorShared.createMultiselectController({
      controllerName: 'result-filters', coinIds: {[coinWrap.id]: true},
      onAfterRender: function (id, selection) {
        if (!validCoins(selection.selected)) {
          picker.setValues(id, state.coins, {silent:true});
          error.textContent = 'Select up to 32 coins.';
          return;
        }
        state.coins = selection.selected.slice();
        changed();
      }
    });
    // Index only distinct identifiers, on demand. Name and metric filters
    // must not hide available choices or rebuild the open menu on each click.
    var coinRows = [], indexedRows = null;
    function refreshCoins() {
      if (indexedRows && indexedRows.length === coinRows.length &&
          indexedRows.every((row, index) => row === coinRows[index])) return false;
      var names = new Set();
      coinRows.forEach(function (row) {
        if (Array.isArray(row.coins)) row.coins.forEach(coin => names.add(coin));
      });
      var available = new Set(Array.from(names).filter(validCoin).map(coinName));
      picker.rebuild(coinWrap.id, Array.from(available).sort(), state.coins, {silent:true});
      indexedRows = coinRows;
      return true;
    }
    function syncCoins() {
      coinInput.value = '';
      picker.setValues(coinWrap.id, state.coins, {silent:true});
      if (document.activeElement === coinInput) picker.showDropdown(coinWrap.id, '');
    }
    coinInput.addEventListener('focus', refreshCoins);
    coinInput.addEventListener('keydown', function (event) {
      if (event.key !== 'Enter' || coinMenu.querySelector('.highlighted')) return;
      // Enter must never turn a partial name into a different coin. Arrow
      // navigation and explicit suggestion clicks still use the shared picker.
      event.preventDefault();
      event.stopImmediatePropagation();
      var exact = coinName(coinInput.value);
      if (!exact || !picker.state[coinWrap.id].options.includes(exact)) return;
      if (!state.coins.includes(exact)) picker.setValues(coinWrap.id, state.coins.concat(exact));
      coinInput.value = '';
      picker.showDropdown(coinWrap.id, '');
    });
    var resetButton = element('button', 'Reset filters', 'act-btn');
    resetButton.id = 'results-reset-filters'; resetButton.type = 'button';
    var toggle = element('button', 'Filters', 'act-btn result-filter-toggle');
    toggle.type = 'button'; toggle.id = 'results-filters-toggle';
    var chips = element('div', '', 'result-filter-chips');
    var more = element('button', '', 'act-btn result-filter-more');
    var panel = element('section', '', 'result-filter-panel');
    panel.id = 'results-filters-panel'; panel.setAttribute('aria-label', 'Result filters');
    more.type = 'button'; more.hidden = true;
    toggle.setAttribute('aria-controls', panel.id);
    more.setAttribute('aria-controls', panel.id);
    var close = element('button', 'Close', 'act-btn'); close.type = 'button';
    close.id = 'results-filters-close';
    toolbar.append(control('Result time', period), control('Scope', scopeSelect), control('Show', show), control('Coins', coinWrap), fromControl, toControl);
    var metricRows = element('div', '', 'result-filter-rules');
    var add = element('button', 'Add metric filter', 'act-btn'); add.type = 'button'; add.id = 'results-add-metric-filter';
    var error = element('span', '', 'result-filter-error'); error.setAttribute('role', 'status');
    panel.append(toolbar, metricRows, close);
    host.replaceChildren(toggle, chips, resetButton, panel, error);
    picker.rebuild(coinWrap.id, [], state.coins, {silent:true});
    function expand(open, focus) {
      panel.hidden = !open;
      toggle.setAttribute('aria-expanded', String(open));
      more.setAttribute('aria-expanded', String(open));
      if (focus) {
        try { sessionStorage.setItem(options.key + ':open', String(open)); } catch (_) {}
        (open ? period : toggle).focus({preventScroll:true});
      }
    }
    var restored = false;
    try { restored = sessionStorage.getItem(options.key + ':open') === 'true'; } catch (_) {}
    expand(restored, false);
    toggle.addEventListener('click', function () { expand(panel.hidden, true); });
    more.addEventListener('click', function () { expand(true, true); });
    close.addEventListener('click', function () { expand(false, true); });
    host.addEventListener('keydown', function (event) {
      if (event.key === 'Escape' && !event.defaultPrevented && !panel.hidden) {
        event.preventDefault(); event.stopPropagation(); expand(false, true);
      }
    }, {signal:listeners.signal});

    // Only measure the small strip when its available space or filter labels change.
    function fitChips() {
      var items = Array.from(chips.querySelectorAll('.result-filter-chip'));
      if (!items.length || !chips.clientWidth) return;
      items.forEach(function (item) { item.hidden = false; });
      more.hidden = true;
      var gap = parseFloat(getComputedStyle(chips).columnGap) || 0;
      var widths = items.map(function (item) { return item.getBoundingClientRect().width; });
      var total = widths.reduce(function (sum, width) { return sum + width + gap; }, 0);
      if (total - gap <= chips.clientWidth) return;
      more.hidden = false;
      var count = items.length;
      do {
        total -= widths[--count] + gap;
        more.textContent = '+' + (items.length - count) + ' more';
      } while (count && total + more.offsetWidth > chips.clientWidth);
      items.slice(count).forEach(function (item) { item.hidden = true; });
    }
    var observer = new ResizeObserver(fitChips);
    observer.observe(chips);
    function drawChips() {
      coinInput.placeholder = state.coins.length ? 'Add coin…' : 'All coins';
      var items = [];
      function chip(label, remove) {
        var button = element('button', label, 'act-btn result-filter-chip');
        button.type = 'button'; button.setAttribute('aria-label', 'Remove ' + label);
        button.addEventListener('click', function () {
          remove(); changed(); toggle.focus({preventScroll:true});
        });
        items.push(button);
      }
      if (state.period !== 'all' && (state.period !== 'custom' || state.from || state.to)) {
        var timeLabel = state.period === 'custom'
          ? (state.from || '…') + ' – ' + (state.to || '…') : period.selectedOptions[0].text;
        chip(timeLabel, function () {
          state.period = period.value = 'all'; state.from = state.to = from.value = to.value = '';
          datesVisibility(); stopTimer();
        });
      }
      if (state.scope !== 'all') {
        chip(scopeSelect.selectedOptions[0].text, function () { state.scope = scopeSelect.value = 'all'; });
      }
      if (state.show !== 'all') {
        chip(show.selectedOptions[0].text, function () { state.show = show.value = 'all'; });
      }
      state.coins.forEach(function (coin) {
        chip('Coin ' + coin, function () {
          state.coins = state.coins.filter(value => value !== coin);
          syncCoins();
        });
      });
      var labels = new Map(definitions().map(function (item) { return [item.key, item.label]; }));
      state.metrics.forEach(function (rule, index) {
        if (!rule.value.trim()) return;
        var label = labels.get(rule.metric) || rule.metric;
        var value = rule.value;
        if (rule.metric === 'gain') { label = 'Gain'; value += '×'; }
        if (rule.metric === 'drawdown_worst' || rule.metric === 'drawdown_worst_w_usd') {
          value = Number((Number(value) * 100).toPrecision(12)) + '%';
        }
        chip(label + ' ' + ({'>=':'≥', '<=':'≤'}[rule.op] || rule.op) + ' ' + value,
          function () { state.metrics.splice(index, 1); drawRules(); });
      });
      toggle.textContent = items.length ? 'Filters (' + items.length + ')' : 'Filters';
      toggle.classList.toggle('has-filters', !!items.length);
      chips.replaceChildren(...items, more);
      more.hidden = true;
      fitChips();
    }

    function definitions() { return options.metrics().filter(function (item) { return NUMERIC.includes(item.key); }); }
    function metricOptions(node, value) {
      var items = definitions(), available = items.filter(function (item) { return item.visible || item.key === value; });
      var signature = JSON.stringify(available.map(function (item) { return [item.key, item.label, item.visible]; }));
      if (node.dataset.options !== signature) {
        node.replaceChildren();
        available.forEach(function (item) { node.add(new Option(item.label + (item.visible ? '' : ' (hidden)'), item.key)); });
        node.dataset.options = signature;
      }
      node.value = value;
    }
    function changed() { save(); drawChips(); options.changed(); }
    function drawRules() {
      metricRows.replaceChildren();
      state.metrics.forEach(function (rule, index) {
        var row = element('div', '', 'result-metric-filter'); row.dataset.rule = String(index);
        var metric = select('Metric ' + (index + 1), [], ''); metricOptions(metric, rule.metric);
        metric.classList.add('result-metric-key');
        var op = select('Operator ' + (index + 1), OPERATORS.map(function (item) { return [item, item]; }), rule.op);
        var value = element('input', '', 'sb-input'); value.type = 'number'; value.step = 'any';
        value.placeholder = 'Threshold'; value.value = rule.value; value.setAttribute('aria-label', 'Threshold ' + (index + 1));
        var remove = element('button', '×', 'act-btn'); remove.type = 'button'; remove.setAttribute('aria-label', 'Remove metric filter ' + (index + 1));
        metric.addEventListener('change', function () { rule.metric = metric.value; changed(); });
        op.addEventListener('change', function () { rule.op = op.value; changed(); });
        value.addEventListener('input', function () { rule.value = value.value; changed(); });
        remove.addEventListener('click', function () { state.metrics.splice(index, 1); drawRules(); changed(); add.focus(); });
        row.append(metric, op, value, remove); metricRows.append(row);
      });
      add.disabled = state.metrics.length >= 8; metricRows.append(add);
    }
    function datesVisibility() { fromControl.hidden = toControl.hidden = state.period !== 'custom'; }
    period.addEventListener('change', function () { state.period = period.value; datesVisibility(); stopTimer(); startTimer(); changed(); });
    from.addEventListener('change', function () { state.from = from.value; changed(); });
    to.addEventListener('change', function () { state.to = to.value; changed(); });
    show.addEventListener('change', function () { state.show = show.value; changed(); });
    scopeSelect.addEventListener('change', function () { state.scope = scopeSelect.value; changed(); });
    add.addEventListener('click', function () {
      var available = definitions().filter(function (item) { return item.visible; });
      if (state.metrics.length >= 8 || !available.length) return;
      state.metrics.push({metric: available.some(function (item) { return item.key === 'gain'; }) ? 'gain' : available[0].key, op: '>', value: ''});
      drawRules(); changed();
      metricRows.querySelector('[data-rule="' + (state.metrics.length - 1) + '"] select').focus();
    });
    function reset(notify) {
      state = empty(); syncCoins(); period.value = scopeSelect.value = show.value = 'all'; from.value = to.value = '';
      stopTimer();
      datesVisibility(); drawRules(); drawChips(); save(); error.textContent = '';
      resetButton.hidden = true;
      if (notify !== false) { options.reset(); options.changed(); }
    }
    resetButton.addEventListener('click', function () { reset(true); toggle.focus(); });
    function startTimer() {
      if (timer !== null || ['all', 'custom'].includes(state.period)) return;
      timer = setInterval(function () {
        if (!document.hidden && options.active() && !['all', 'custom'].includes(state.period)) options.changed();
      }, 60000);
    }
    function stopTimer() { clearInterval(timer); timer = null; }
    window.addEventListener('pagehide', stopTimer, {signal: listeners.signal});
    window.addEventListener('pageshow', startTimer, {signal: listeners.signal});
    document.addEventListener('visibilitychange', function () {
      if (!document.hidden && options.active() && !['all', 'custom'].includes(state.period)) options.changed();
    }, {signal: listeners.signal});
    datesVisibility(); drawRules(); drawChips(); startTimer();
    return {
      getState: function () { return JSON.parse(JSON.stringify(state)); },
      setState: function (patch) {
        var next = patchState(state, patch);
        state = next;
        if ('coins' in patch) syncCoins();
        period.value = state.period; scopeSelect.value = state.scope; show.value = state.show;
        from.value = state.from; to.value = state.to;
        stopTimer(); datesVisibility(); drawRules(); startTimer(); changed();
      },
      selectionChanged: function () {
        if (state.show !== 'selected') return;
        if (options.persistSelection) save();
        options.changed();
      },
      apply: function (rows, baseActive, versionRows) {
        coinRows = versionRows || rows;
        if (document.activeElement !== coinInput) indexedRows = null;
        else if (coinMenu.classList.contains('open') && refreshCoins()) {
          picker.showDropdown(coinWrap.id, coinInput.value);
        }
        resetButton.hidden = !(baseActive || state.coins.length || state.metrics.length || state.period !== 'all' || state.scope !== 'all' || state.show !== 'all' || state.from || state.to);
        metricRows.querySelectorAll('.result-metric-key').forEach(function (node, index) { metricOptions(node, state.metrics[index].metric); });
        var result = filter(rows, state, undefined, options.selection?.());
        if (Array.from(metricRows.querySelectorAll('input')).some(function (node) { return node.validity.badInput; })) {
          result = {rows: [], error: 'Enter a valid numeric threshold.'};
        }
        error.textContent = result.error;
        return result.rows;
      },
      reset: reset,
      destroy: function () { stopTimer(); observer.disconnect(); listeners.abort(); host.replaceChildren(); }
    };
  }
  window.PBGuiResultFilters = {create: create, filter: filter, scope: scope, validCoins: validCoins};
})();
