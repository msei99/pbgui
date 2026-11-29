;(function () {
  'use strict';

  function convergenceDefaults(version, overrides) {
    var native = version === 'v9' || version === 'pb9';
    var settings = {convergence_enabled:false, convergence_min_exact:native ? 32768 : 512,
      convergence_patience:native ? 32768 : 512, convergence_tolerance_pct:native ? 0.2 : 0.25};
    Object.keys(settings).forEach(function (key) {
      if (overrides && overrides[key] != null) settings[key] = overrides[key];
    });
    return settings;
  }

  function injected(value, fallback) {
    var text = String(value == null ? '' : value).trim();
    return !text || /^%%[A-Z0-9_]+%%$/.test(text) ? fallback : text;
  }

  function object(value) {
    return value && typeof value === 'object' && !Array.isArray(value) ? value : {};
  }

  function clone(value) {
    return JSON.parse(JSON.stringify(value == null ? {} : value));
  }

  function pathParts(path) {
    return Array.isArray(path) ? path.slice() : String(path || '').split('.').filter(Boolean);
  }

  function getPath(root, path, fallback) {
    var target = root;
    var parts = pathParts(path);
    for (var i = 0; i < parts.length; i += 1) {
      if (!target || typeof target !== 'object' || !Object.prototype.hasOwnProperty.call(target, parts[i])) return fallback;
      target = target[parts[i]];
    }
    return target === undefined || target === null ? fallback : target;
  }

  function setPath(root, path, value) {
    var parts = pathParts(path);
    var target = root;
    parts.forEach(function (part, index) {
      if (index === parts.length - 1) {
        target[part] = value;
      } else {
        if (!target[part] || typeof target[part] !== 'object' || Array.isArray(target[part])) target[part] = {};
        target = target[part];
      }
    });
    return root;
  }

  function flattenBounds(root, prefix, output) {
    Object.keys(object(root)).forEach(function (key) {
      var value = root[key];
      var path = prefix ? prefix + '.' + key : key;
      if (Array.isArray(value) || value === null || typeof value !== 'object') output[path] = clone(value);
      else flattenBounds(value, path, output);
    });
    return output;
  }

  function create(version, options) {
    options = options || {};
    var normalized = injected(version, 'v7').toLowerCase();
    if (['v7','v8','v9'].indexOf(normalized) < 0) throw new Error('Unsupported optimizer version');
    var isV9 = normalized === 'v9';
    var isV8 = normalized !== 'v7'; // Shared structured editor capability, retained for existing consumers.
    var backtestVersion = injected(options.backtestVersion, normalized).toLowerCase();
    if (['v7','v8','v9'].indexOf(backtestVersion) < 0) throw new Error('Unsupported backtest version');
    var apiBase = injected(options.apiBase, '/api/optimize-' + normalized).replace(/\/$/, '');
    var wsBase = injected(options.wsBase, '').replace(/\/$/, '');
    var versionNumber = normalized.slice(1);
    var runtimeOptions = {};
    var enableOverrideOptions = [];
    var boundFields = {};
    var suggestedBounds = {};

    function nativeBotKey(key) { return isV9 ? ({total_wallet_exposure_limit:'total_wallet_exposure_limit_ratio',n_positions:'max_positions'}[key] || key) : key; }

    function getBotValue(sideConfig, key, fallback) {
      key = nativeBotKey(key);
      return getPath(sideConfig, isV8 ? ['risk', key] : [key], fallback);
    }

    function setBotValue(sideConfig, key, value) {
      key = nativeBotKey(key);
      return setPath(sideConfig, isV8 ? ['risk', key] : [key], value);
    }

    return {
      version: normalized,
      isV8: isV8,
      isV9: isV9,
      guideTopic: isV9 ? '55_pbv9_optimize' : (isV8 ? '43_pbv8_optimize' : '36_pbv7_optimize'),
      backtestVersion: backtestVersion,
      apiBase: apiBase,
      wsBase: wsBase,
      label: 'PB' + versionNumber,
      navSubtitle: injected(options.navSubtitle, 'PB' + normalized + ' OPTIMIZE'),
      navCurrent: injected(options.navCurrent, normalized + '_optimize'),
      supportsArchive: true,
      supportsResultPlots: true,
      supportsOhlcvPreflight: true,
      supportsParetoExplorer: true,
      supportsBacktestHandoff: true,
      websocketPath: '/api/optimize-' + normalized + '/ws/opt' + versionNumber,
      metadataPath: isV8 ? '/metadata' : '',
      getPath: getPath,
      setPath: setPath,
      getBotValue: getBotValue,
      setBotValue: setBotValue,
      getBotHslValue: function (sideConfig, key, fallback) {
        return getPath(sideConfig, isV8 ? ['hsl', key] : ['hsl_' + key], fallback);
      },
      setBotHslValue: function (sideConfig, key, value) {
        return setPath(sideConfig, isV8 ? ['hsl', key] : ['hsl_' + key], value);
      },
      hslRuntimeOverrideKey: function (side, key) {
        return 'bot.' + side + (isV8 ? '.hsl.' : '.hsl_') + key;
      },
      getBounds: function (optimize) {
        var bounds = object(object(optimize).bounds);
        return isV8 ? flattenBounds(bounds, '', {}) : clone(bounds);
      },
      setBounds: function (optimize, bounds) {
        if (!isV8) {
          optimize.bounds = clone(bounds);
          return optimize.bounds;
        }
        var nested = {};
        Object.keys(object(bounds)).forEach(function (key) {
          setPath(nested, key, clone(bounds[key]));
        });
        optimize.bounds = nested;
        return nested;
      },
      boundGroup: function (key) {
        var clean = String(key || '');
        if (isV8) {
          if (clean.indexOf('bot.') === 0) clean = clean.slice(4);
          if (isV9 && clean.indexOf('global.') === 0) return 'global';
          if (isV9 && clean.indexOf('portfolio.') === 0) return 'portfolio';
          if (clean.indexOf('long.') === 0) return 'long';
          if (clean.indexOf('short.') === 0) return 'short';
        }
        if (clean.indexOf('long_') === 0) return 'long';
        if (clean.indexOf('short_') === 0) return 'short';
        return 'other';
      },
      boundSuffix: function (key) {
        var clean = String(key || '');
        if (isV8) {
          if (clean.indexOf('bot.') === 0) clean = clean.slice(4);
          if (clean.indexOf('long.') === 0) clean = clean.slice(5);
          if (clean.indexOf('short.') === 0) clean = clean.slice(6);
          return clean;
        }
        if (clean.indexOf('long_') === 0) return clean.slice(5);
        if (clean.indexOf('short_') === 0) return clean.slice(6);
        return clean;
      },
      boundMetaKeys: function (key) {
        var clean = String(key || '').replace(/^bot\./, '');
        var suffix = this.boundSuffix(clean);
        var parts = suffix.split('.').filter(Boolean);
        var leaf = parts.slice(-1)[0];
        var flattened = suffix.replace(/\./g, '_');
        var strategyLocal = isV8 && parts[0] === 'strategy' && parts.length > 2
          ? parts.slice(2).join('_')
          : '';
        return [clean, suffix, flattened, strategyLocal, leaf].filter(function (item, index, values) {
          return item && values.indexOf(item) === index;
        });
      },
      boundField: function (key) {
        return isV9 && boundFields[key] ? clone(boundFields[key]) : null;
      },
      suggestedBound: function (key) {
        return isV9 && Array.isArray(suggestedBounds[key]) ? suggestedBounds[key].slice() : null;
      },
      canonicalFixedParam: function (value) {
        var clean = String(value || '').trim();
        if (!isV8 || !clean) return clean;
        if(isV9)return /^(global|portfolio|long|short)\./.test(clean) ? 'bot.'+clean : clean;
        clean = clean.replace(/^(bot\.)?(long|short)\.forager\.score_weights_(volume|ema_readiness|volatility|unilateralness)$/, '$1$2.forager.score_weights.$3');
        return /^(?:long|short|hsl)(?:\.|$)/.test(clean) ? 'bot.' + clean : clean;
      },
      activeHslPath: function (key, mode) {
        if (!isV8) return true;
        var clean = String(key || '').replace(/^bot\./, '');
        if (/\.hsl\.scale_budget_with_excess_allowance$/.test(clean)) return mode === 'coin';
        if (/^(long|short)\.hsl(?:\.|$)/.test(clean)) return mode !== 'unified';
        if (/^hsl(?:\.|$)/.test(clean)) return mode === 'unified';
        return true;
      },
      normalizeHslRestartPolicies: function (config) {
        if (!isV8 || isV9) return false;
        var mode = object(config.live).hsl_signal_mode || 'coin';
        var bot = object(config.bot);
        var overrides = object(object(config.optimize).fixed_runtime_overrides);
        var changed = false;
        (mode === 'unified' ? ['portfolio'] : ['long', 'short']).forEach(function (side) {
          var parent = side === 'portfolio' ? bot : object(bot[side]);
          var hsl = parent.hsl;
          // Never create a missing side/portfolio or change HSL activation.
          if (!hsl || typeof hsl !== 'object' || Array.isArray(hsl)) return;
          var path = (side === 'portfolio' ? 'bot' : 'bot.' + side) + '.hsl.restart_after_red_policy';
          var policyValue = function (value) {
            var normalized = typeof value === 'string' ? value.trim().toLowerCase() : '';
            return normalized === 'always' || normalized === 'never' ? normalized : undefined;
          };
          // Native optimizer overrides win at evaluation time. Import once so
          // the base config also validates and later form/JSON edits share it.
          var override = policyValue(overrides[path]);
          var base = policyValue(hsl.restart_after_red_policy);
          var value = override !== undefined ? override : (base !== undefined ? base : 'always');
          if (hsl.restart_after_red_policy !== value) {
            hsl.restart_after_red_policy = value;
            changed = true;
          }
          if (Object.prototype.hasOwnProperty.call(overrides, path)) {
            delete overrides[path];
            changed = true;
          }
        });
        return changed;
      },
      applyHslBudgetScaling: function (config) {
        // One-time import of persisted overrides when populating the editor.
        if (!isV8 || isV9) return;
        var overrides = object(object(config.optimize).fixed_runtime_overrides);
        ['long', 'short'].forEach(function (side) {
          var key = 'bot.' + side + '.hsl.scale_budget_with_excess_allowance';
          if (!Object.prototype.hasOwnProperty.call(overrides, key)) return;
          var value = overrides[key];
          if (typeof value !== 'boolean') return; // Native validation reports invalid raw values.
          config.bot = object(config.bot);
          config.bot[side] = object(config.bot[side]);
          config.bot[side].hsl = object(config.bot[side].hsl);
          config.bot[side].hsl.scale_budget_with_excess_allowance = value;
          delete overrides[key];
        });
      },
      validateHslBudgetScaling: function (config) {
        if (!isV8 || isV9 || object(config.live).hsl_signal_mode === 'coin') return;
        var overrides = object(object(config.optimize).fixed_runtime_overrides);
        ['long', 'short'].forEach(function (side) {
          var key = 'bot.' + side + '.hsl.scale_budget_with_excess_allowance';
          if (object(object(object(config.bot)[side]).hsl).scale_budget_with_excess_allowance === true
              || overrides[key] === true) {
            throw new Error(side + ' HSL budget scaling requires coin HSL mode. Select coin mode or explicitly disable scaling.');
          }
        });
      },
      metadataApiBase: function () {
        return apiBase.replace(/\/optimize-v[789]$/, '/' + normalized);
      },
      docsApiBase: function () {
        return apiBase.replace(/\/optimize-v[789]$/, '');
      },
      archiveApiBase: function () {
        return apiBase.replace(/\/optimize-v[789]$/, '/backtest-v7');
      },
      backtestApiBase: function () {
        return apiBase.replace(/\/optimize-v[789]$/, '/backtest-' + backtestVersion);
      },
      backtestMainPageUrl: function () {
        return this.backtestApiBase() + '/main_page';
      },
      queueLogFile: function (filename) {
        return (isV8 ? 'optimizes_' + normalized + '/' : 'optimizes/') + filename + '.log';
      },
      resultsPath: '/results',
      resultConfigPath: function (path) { return '/results/config?path=' + encodeURIComponent(path); },
      resultDeletePath: '/results/delete',
      result3dPlotPath: '/results/3d-plot',
      resultParetoDashPath: '/results/pareto-dash',
      resultParetoDashSessionPath: function (sessionId) { return '/results/pareto-dash/' + encodeURIComponent(sessionId); },
      paretosPath: function (query) { return '/paretos' + (query ? '?' + query : ''); },
      paretoFilePath: function (path) { return '/paretos/file?path=' + encodeURIComponent(path); },
      paretoSeedBundlePath: '/paretos/seed-bundle',
      resumeQueueRequest: function (filename, resultPath) {
        return {
          path: '/queue/' + encodeURIComponent(filename) + '/resume-checkpoint',
          options: { method: 'POST', body: JSON.stringify({ source: resultPath }) }
        };
      },
      resultResumeRequest: function (name, resultPath) {
        return {
          path: '/results/resume',
          options: { method: 'POST', body: JSON.stringify({ name: name, path: resultPath }) }
        };
      },
      resultCapabilities: function (result) {
        result = object(result);
        if (isV8) {
          return {
            hasPareto: result.has_pareto === true,
            resumable: result.resumable === true,
            hasConfig: result.has_config === true,
            supports3d: result.supports_3d === true,
            supportsDash: result.supports_dash === true
          };
        }
        var hasPareto = Number(result.pareto_count || 0) > 0;
        return {
          hasPareto: hasPareto,
          resumable: false,
          hasConfig: true,
          supports3d: hasPareto,
          supportsDash: hasPareto
        };
      },
      versionRunSettingsHtml: function (config, escape) {
        if (!isV8) return '';
        config = object(config);
        var optimize = object(config.optimize);
        var runtime = object(object(config.pbgui).optimize_runtime);
        escape = escape || String;
        var fineTune = Array.isArray(runtime.fine_tune_params) ? runtime.fine_tune_params.join(', ') : (runtime.fine_tune_params || '');
        var polishMode = String(runtime.polish_bounds_mode || 'clamp');
        var polishModes = object(runtimeOptions.polish_bounds_mode).choices || ['clamp', 'override-tunable', 'override-all'];
        var enabledOverrides = Array.isArray(optimize.enable_overrides) ? optimize.enable_overrides : [];
        var additionalOverrides = enableOverrideOptions.slice();
        var polishPercent = runtime.polish_percentage == null ? '' : Number(runtime.polish_percentage) * 100;
        return ''
          + '<div class="form-row cols-8" data-optimize-version="v8">'
          + '<div class="form-group"><label><span data-tip="Optional deterministic optimizer RNG seed.">rng_seed</span></label><input type="number" id="opted-rng-seed" step="1" value="' + escape(optimize.seed == null ? '' : String(optimize.seed)) + '"></div>'
          + '<div class="form-group span-3"><label><span data-tip="' + escape(isV9
            ? 'Comma-separated dotted selectors to keep tunable; all other bounds are fixed. Selectors match whole path segments: long.risk, global.forager, *.strategy.close (one-segment wildcard) or a leaf name such as we_excess_allowance_fraction.'
            : 'Comma-separated dotted selectors to keep tunable; all other bounds are fixed.') + '">fine_tune_params</span></label><input type="text" id="opted-fine-tune-params" value="' + escape(String(fineTune)) + '" placeholder="' + (isV9 ? 'global.risk, *.strategy.close' : 'long.risk, short.strategy') + '"></div>'
          + '<div class="form-group"><label><span data-tip="Percentage window used to polish bounds. Passivbot receives this as a 0.0 to 1.0 fraction.">polish_percentage (%)</span></label><input type="number" id="opted-polish-pct" min="0" max="100" step="0.01" value="' + escape(polishPercent === '' || !Number.isFinite(polishPercent) ? '' : String(polishPercent)) + '"></div>'
          + '<div class="form-group span-2"><label><span data-tip="Controls whether polished bounds may extend beyond configured bounds.">polish_bounds_mode</span></label><select id="opted-polish-bounds-mode">'
          + polishModes.map(function (value) { return '<option value="' + value + '"' + (polishMode === value ? ' selected' : '') + '>' + value + '</option>'; }).join('')
          + '</select></div></div>'
          + (isV9 ? '<div id="opt9-run-options"></div>' : '')
          + (additionalOverrides.length ? '<div class="form-row cols-8" data-optimize-version="v8">'
            + additionalOverrides.map(function (value) {
              var id = 'opted-enable-override-' + value.replace(/[^a-z0-9_-]/gi, '-');
              return '<div class="form-group" style="justify-content:flex-end"><label>&nbsp;</label><div class="chk-row">'
                + '<input type="checkbox" id="' + id + '" data-pb8-enable-override="' + escape(value) + '"'
                + (enabledOverrides.indexOf(value) >= 0 ? ' checked' : '') + '><label for="' + id + '">'
                + '<span data-tip="Optimizer override reported by the installed runtime.">' + escape(value) + '</span></label></div></div>';
            }).join('') + '</div>' : '');
      },
      collectVersionRunSettings: function (config, lookup, strict) {
        if (!isV8) return;
        var optimize = object(config.optimize);
        config.optimize = optimize;
        var pbgui = object(config.pbgui);
        config.pbgui = pbgui;
        var runtime = object(pbgui.optimize_runtime);
        pbgui.optimize_runtime = runtime;
        var seedText = String((lookup('opted-rng-seed') || {}).value || '').trim();
        if (seedText) {
          var seed = Number(seedText);
          if (strict && (!Number.isInteger(seed) || seed < 0)) throw new Error('RNG seed must be a non-negative integer.');
          optimize.seed = Number.isFinite(seed) ? Math.round(seed) : seedText;
        } else {
          optimize.seed = null;
        }
        var fineTune = String((lookup('opted-fine-tune-params') || {}).value || '').split(',').map(function (item) { return item.trim(); }).filter(Boolean);
        runtime.fine_tune_params = fineTune;
        var polishText = String((lookup('opted-polish-pct') || {}).value || '').trim();
        if (polishText) {
          var polish = Number(polishText);
          if (strict && (!Number.isFinite(polish) || polish < 0 || polish > 100)) throw new Error('Polish percentage must be between 0 and 100.');
          runtime.polish_percentage = Number.isFinite(polish) ? polish / 100 : polishText;
          runtime.polish_bounds_mode = String((lookup('opted-polish-bounds-mode') || {}).value || 'clamp');
        } else {
          runtime.polish_percentage = null;
          runtime.polish_bounds_mode = 'clamp';
        }
        runtime.mode = String(runtime.mode || 'fresh');
        var enabled = Array.isArray(optimize.enable_overrides) ? optimize.enable_overrides.slice() : [];
        if (typeof document !== 'undefined') {
          Array.prototype.forEach.call(document.querySelectorAll('[data-pb8-enable-override]'), function (node) {
            var value = String(node.getAttribute('data-pb8-enable-override') || '').trim();
            enabled = enabled.filter(function (item) { return item !== value; });
            if (value && node.checked) enabled.push(value);
          });
        }
        optimize.enable_overrides = enabled.filter(function (value, index, values) {
          return value && values.indexOf(value) === index;
        });
      },
      normalizeMetadata: function (payload) {
        var source = object(object(payload).metadata || payload);
        if (isV9) {
          boundFields = {};
          suggestedBounds = clone(object(source.bound_catalog));
          (source.fields || []).forEach(function (field) {
            if (Array.isArray(field.path) && field.path[0] === 'bot') {
              boundFields[field.path.slice(1).join('.')] = clone(field);
            }
          });
        }
        runtimeOptions = object(source.runtime_options);
        var template = object(source.template || source.config_template);
        var optimize = object(template.optimize || source.optimize_defaults);
        var scoring = object(source.scoring);
        var limits = object(source.limits);
        var bot = object(template.bot);
        var strategyBounds = {};
        Object.keys(object(source.active_bounds)).forEach(function (strategy) {
          strategyBounds[strategy] = flattenBounds(source.active_bounds[strategy], '', {});
        });
        var defaultOverrides = object(source.fixed_runtime_overrides || optimize.fixed_runtime_overrides);
        enableOverrideOptions = Array.isArray(source.optimizer_overrides) ? source.optimizer_overrides.slice() : [];
        var runtimeOverrides = [];
        function mergeRuntimeOverride(field) {
          if (!field || !field.key) return;
          var normalized = clone(field);
          var match = String(normalized.key).match(/^bot\.(long|short)\./);
          if (match && !normalized.side) normalized.side = match[1];
          var sideLabel = normalized.side === 'long' ? 'Long' : (normalized.side === 'short' ? 'Short' : '');
          if (/\.hsl\.restart_after_red_policy$/.test(normalized.key)) {
            normalized.side = match ? match[1] : 'portfolio';
            normalized.storage = 'bot_hsl';
            normalized.botKey = 'restart_after_red_policy';
            normalized.label = normalized.label && normalized.label !== normalized.key
              ? normalized.label
              : (sideLabel || 'Portfolio') + ' HSL restart after RED';
            normalized.type = 'string';
            normalized.choices = ['always', 'never'];
            normalized.tip = 'always permits restart after cooldown, subject to other requirements; never prevents automatic restart while the stop remains within the configured lookback. Unresolved policies default to always. Re-backtest before live use.';
          }
          var index = runtimeOverrides.findIndex(function (existing) { return existing.key === normalized.key; });
          if (index >= 0) runtimeOverrides[index] = normalized;
          else runtimeOverrides.push(normalized);
        }
        if (isV8 && !isV9) {
          ['long', 'short', 'portfolio'].forEach(function (side) {
            mergeRuntimeOverride({
              key: (side === 'portfolio' ? 'bot' : 'bot.' + side) + '.hsl.restart_after_red_policy',
              defaultValue: 'always'
            });
          });
          ['long', 'short'].forEach(function (side) {
            var sideLabel = side === 'long' ? 'Long' : 'Short';
            var hsl = object(object(bot[side]).hsl);
            mergeRuntimeOverride({
              key: 'bot.' + side + '.hsl.enabled',
              label: sideLabel + ' HSL enabled',
              side: side,
              storage: 'bot_hsl',
              botKey: 'enabled',
              type: 'boolean',
              defaultValue: hsl.enabled === true,
              tip: 'Enable ' + side + '-side equity hard stop behavior during optimizer evaluations.'
            });
            if (Object.prototype.hasOwnProperty.call(hsl, 'scale_budget_with_excess_allowance')) mergeRuntimeOverride({
              key: 'bot.' + side + '.hsl.scale_budget_with_excess_allowance',
              label: sideLabel + ' HSL budget scaling',
              side: side,
              storage: 'bot_hsl',
              botKey: 'scale_budget_with_excess_allowance',
              type: 'boolean',
              defaultValue: hsl.scale_budget_with_excess_allowance === true,
              tip: 'Coin HSL only: scale the HSL budget with bounded excess allowance. Global policy per side; not a coin override.'
            });
            if (Object.prototype.hasOwnProperty.call(hsl, 'no_restart_drawdown_threshold')) mergeRuntimeOverride({
              key: 'bot.' + side + '.hsl.no_restart_drawdown_threshold',
              label: sideLabel + ' HSL no-restart drawdown threshold',
              side: side,
              storage: 'bot_hsl',
              botKey: 'no_restart_drawdown_threshold',
              type: 'number',
              defaultValue: hsl.no_restart_drawdown_threshold == null ? 1 : hsl.no_restart_drawdown_threshold,
              defaultValueText: String(hsl.no_restart_drawdown_threshold == null ? 1 : hsl.no_restart_drawdown_threshold),
              minimum: 0,
              maximum: 1,
              step: 0.01,
              tip: 'Persistent HSL drawdown at which threshold policy stops restarting. Keep 1.0 to avoid terminal truncation during optimizer evaluations.'
            });
          });
        }
        Object.keys(defaultOverrides).forEach(function (key) {
          var value = defaultOverrides[key];
          mergeRuntimeOverride({
            key: key,
            label: key,
            type: typeof value === 'boolean' ? 'boolean' : (typeof value === 'number' ? 'number' : 'string'),
            defaultValue: value,
            defaultValueText: value == null ? '' : String(value)
          });
        });
        if (Array.isArray(source.runtime_overrides)) source.runtime_overrides.forEach(mergeRuntimeOverride);
        var limitsMeta = limits.metrics ? {
          type_options: ['all'],
          metrics_by_group: { all: limits.metrics },
          metric_help_by_group: {},
          currency_metrics: [],
          shared_metrics: limits.metrics,
          all_valid_metrics: limits.metrics,
          penalize_if_options: limits.operators,
          stat_options: [''].concat(limits.statistics || []),
          limit_basis_field: limits.basis_field || 'stat',
          scoring_basis_field: scoring.basis_field || limits.scoring_basis_field || 'aggregate',
          goal_options: scoring.goals || ['min', 'max'],
          default_goal_map: scoring.default_goals || {}
        } : (source.limits_meta || null);
        return {
          optimizeDefaults: optimize,
          limitsMeta: limitsMeta,
          boundsMeta: source.bounds_meta || source.optimize_bounds_meta || null,
          runtimeOverrides: runtimeOverrides,
          runtimeOptions: source.runtime_options || null,
          strategies: Array.isArray(source.strategies) ? source.strategies.slice() : [],
          strategyBounds: strategyBounds,
          strategyDefaults: clone(source.strategy_defaults || {}),
          hslSignalModes: Array.isArray(source.hsl_signal_modes) ? source.hsl_signal_modes.slice() : (isV9 ? [] : isV8 ? ['coin', 'pside', 'unified'] : []),
          enableOverrides: enableOverrideOptions.slice(),
          backendOptions: source.backend_options || source.backends || null,
          backendContract: source.backend_contract || null,
          backendDefault: source.backend_default || optimize.backend || null,
          pymooAlgorithmOptions: source.pymoo_algorithm_options || object(source.pymoo).algorithms || null,
          pymooRefDirMethodOptions: source.pymoo_ref_dir_method_options || object(source.pymoo).ref_dir_methods || null
        };
      },
      configureUi: function () {
        document.title = 'PBGui - ' + (normalized.toUpperCase()) + ' Optimize';
        if(isV9){var warning=document.getElementById('pb8-runtime-warning');if(warning){var title=warning.querySelector('strong');if(title)title.textContent='PB9 runtime unavailable';var link=warning.querySelector('a');if(link){link.textContent='Update PB9';link.href=String(window.BASE_PREFIX || '') + '/api/vps-manager/main_page#master';}}}
        var resume = document.getElementById('btn-resume-result');
        if (resume) resume.style.display = isV8 ? '' : 'none';
        var plotTitle = document.getElementById('plot-modal-title');
        if (plotTitle) plotTitle.textContent = ('PB' + versionNumber) + ' 3D plot';
        var plotFrame = document.getElementById('plot-frame');
        if (plotFrame) plotFrame.title = ('PB' + versionNumber) + ' 3D plot';
        var preflight = document.getElementById('opted-sidebar-ohlcv-preflight-btn');
        if (preflight) {
          preflight.title = 'Check ' + ('PB' + versionNumber) + ' OHLCV readiness for the current config';
          preflight.style.display = '';
        }
        var importVersion = document.getElementById('optimize-import-version');
        if (importVersion) importVersion.textContent = 'PB' + versionNumber;
        var importJson = document.getElementById('import-config-json');
        if (importJson) importJson.placeholder = 'Paste full ' + ('PB' + versionNumber) + ' optimize config JSON here';
      }
    };
  }

  window.PBGuiOptimizeEditorAdapter = { create: create, convergenceDefaults: convergenceDefaults };
}());
