/* Standalone validation drafts; does not enqueue or launch jobs itself. */
(function (root) {
  'use strict';
  // Apply only structured scenario fields to a disposable standalone draft.
  function applyWindow(candidate, period) {
    var bt = candidate.backtest;
    if (period.exchanges != null) {
      var exchanges = period.exchanges;
      if (!Array.isArray(exchanges) || !exchanges.length || new Set(exchanges).size !== exchanges.length ||
          !exchanges.every(function (e) { return typeof e === 'string' && /^[a-z0-9_-]{1,40}$/.test(e); })) {
        throw new Error('Invalid validation exchanges.');
      }
      bt.exchanges = exchanges.slice();
    }
    function validCoin(coin) {
      return typeof coin === 'string' && /^[A-Za-z0-9_.:-]{1,80}$/.test(coin);
    }
    ['coins', 'ignored_coins'].forEach(function (key) {
      var coins = period[key];
      if (coins == null) return;
      if (!Array.isArray(coins) || (key === 'coins' && !coins.length) || !coins.every(validCoin)) {
        throw new Error('Invalid validation coin selection.');
      }
      var field = key === 'coins' ? 'approved_coins' : key;
      if (String(candidate.config_version || '').startsWith('v9.')) {
        candidate.bot ||= {};
        ['long', 'short'].forEach(function (side) {
          candidate.bot[side] ||= {};
          candidate.bot[side].universe ||= {};
          candidate.bot[side].universe[field] = coins.slice();
        });
      } else {
        candidate.live ||= {};
        candidate.live[field] = Array.isArray(candidate.live[field]) ? coins.slice() :
          {long:coins.slice(), short:coins.slice()};
      }
    });
    if (period.coin_sources != null) {
      var sources = period.coin_sources;
      if (typeof sources !== 'object' || Array.isArray(sources)) throw new Error('Invalid validation coin sources.');
      bt.coin_sources ||= {};
      Object.entries(sources).forEach(function (entry) {
        var coin = entry[0], exchange = entry[1];
        if (!validCoin(coin) || coin in Object.prototype || !(bt.exchanges || []).includes(exchange) ||
            (Object.hasOwn(bt.coin_sources, coin) && bt.coin_sources[coin] !== exchange)) {
          throw new Error('Invalid or conflicting validation coin sources.');
        }
        bt.coin_sources[coin] = exchange;
      });
    }
    var seen = new Set();
    function applyOverrides(values, prefix) {
      if (!values || typeof values !== 'object' || Array.isArray(values)) throw new Error('Invalid validation overrides.');
      Object.entries(values).forEach(function (entry) {
        var key = entry[0].trim(), value = entry[1], path = prefix + key;
        if (value && typeof value === 'object' && !key.includes('.')) {
          applyOverrides(value, path + '.');
          return;
        }
        var parts = path.split('.'), leaf = parts.pop(), target = candidate;
        for (var part of parts) target = target && Object.hasOwn(target, part) ? target[part] : null;
        if (!/^(?:bot(?:\.[A-Za-z][A-Za-z0-9_]*)+|backtest\.(?:starting_balance|maker_fee_override(?:_fraction)?|taker_fee_override(?:_fraction)?))$/.test(path) ||
            seen.has(path) || !target || !Object.hasOwn(target, leaf) || typeof target[leaf] !== typeof value ||
            !(typeof value === 'boolean' || Number.isFinite(value))) {
          throw new Error('Unsupported standalone validation override.');
        }
        seen.add(path);
        target[leaf] = value;
      });
    }
    if (period.overrides != null) applyOverrides(period.overrides, '');
  }
  root.PBGuiParetoValidation = {
    applyWindow: applyWindow,
    buildItems: function (detail, mode, name, groupId) {
      if (!['holdout_only', 'full_timerange', 'holdout_and_full_timerange', 'all_timeranges'].includes(mode)) throw new Error('Unknown validation mode.');
      if (!detail || !detail.full_config) throw new Error('Select a configuration first.');
      if (detail.override_error) throw new Error('Override configs unavailable: ' + detail.override_error);
      var config = detail.full_config, bt = config.backtest || {}, periods = [];
      var training = Array.isArray(bt.scenarios) ? bt.scenarios : [];
      var holdouts = Array.isArray(detail.validation_holdouts) ? detail.validation_holdouts : [];
      if (mode === 'all_timeranges') {
        if (!training.length) throw new Error('Training periods are unavailable.');
        periods.push.apply(periods, training);
      }
      if (mode !== 'full_timerange') {
        if (!holdouts.length) throw new Error('No saved Holdout plan is available. Choose Full timerange only.');
        periods.push.apply(periods, holdouts);
      }
      if (mode !== 'holdout_only') periods.push({label:'full_timerange', start_date:bt.start_date, end_date:bt.end_date});
      return periods.map(function (period, index) {
        if (!period.start_date || !period.end_date) throw new Error('Validation period dates are incomplete.');
        var label = String(period.label || ('period_' + (index + 1))).replace(/[^A-Za-z0-9_.-]/g, '_');
        var candidate = JSON.parse(JSON.stringify(config));
        candidate.backtest = Object.assign({}, candidate.backtest, {
          start_date:period.start_date, end_date:period.end_date, base_dir:'backtests/pbgui/' + name + '_' + label
        });
        applyWindow(candidate, period);
        ['suite_enabled','scenarios','reducer','aggregate'].forEach(function(key) { delete candidate.backtest[key]; });
        candidate.pbgui = candidate.pbgui || {};
        delete candidate.pbgui.scenario_template;
        candidate.pbgui.backtest_result_group = {schema_version:1, kind:'optimize_validate', id:groupId, label:name, item:label};
        var sections = {};
        ['config_version','backtest','bot','live','logging','monitor','optimize','pbgui','coin_overrides'].forEach(function(key) {
          if (candidate[key] !== undefined) sections[key] = candidate[key];
        });
        return {name:name + '_' + label, config:sections, override_configs:detail.override_configs || {}, preserve_timerange:true, preserve_exchanges:true};
      });
    }
  };
}(window));
