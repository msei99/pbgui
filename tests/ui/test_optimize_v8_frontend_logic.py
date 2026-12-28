"""Static and executable frontend contracts for the shared PB7/PB8 Optimize page."""

from javascript_checks import run_javascript

from pathlib import Path
import json
import textwrap

import pytest


ROOT = Path(__file__).resolve().parents[2]


def test_hsl_restart_normalization_preserves_effective_scopes() -> None:
    """Import effective overrides without creating HSL objects or changing activation."""
    adapter = (ROOT / 'frontend/js/optimize_editor_adapter.js').read_text()
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const window = {{}};
        {adapter}
        const v8 = window.PBGuiOptimizeEditorAdapter.create('v8');
        const clone = value => JSON.parse(JSON.stringify(value));
        for (const mode of ['coin', 'pside', 'unified']) {{
          for (const enabled of [false, true]) {{
            for (const policy of [undefined, null, 'threshold', 'invalid', 1, 'always', 'never', ' NEVER ']) {{
              for (const override of [undefined, null, 'threshold', 'always', 'never', ' Never ']) {{
                const scope = mode === 'unified' ? 'bot.hsl' : 'bot.long.hsl';
                const key = scope + '.restart_after_red_policy';
                const config = {{live:{{hsl_signal_mode:mode}},bot:{{long:{{}},short:{{}}}},
                  optimize:{{fixed_runtime_overrides:{{unrelated:123}}}}, other:{{edit:2345}}}};
                const parent = mode === 'unified' ? config.bot : config.bot.long;
                parent.hsl = {{enabled,red_threshold:0.15,restart_after_red_policy:policy}};
                if (override !== undefined) config.optimize.fixed_runtime_overrides[key] = override;
                const before = clone(config);
                v8.normalizeHslRestartPolicies(config);
                const canonical = value => typeof value === 'string' ? value.trim().toLowerCase() : '';
                const valid = value => ['always','never'].includes(canonical(value));
                const expected = valid(override) ? canonical(override) : (valid(policy) ? canonical(policy) : 'always');
                assert.equal(parent.hsl.restart_after_red_policy,expected);
                assert.equal(parent.hsl.enabled,enabled);
                assert.deepEqual(config.bot.short,{{}});
                assert.equal(Object.hasOwn(config.optimize.fixed_runtime_overrides,key),false);
                const saved = clone(config);
                assert.equal(v8.normalizeHslRestartPolicies(config),false);
                assert.deepEqual(config,saved);
                // The only allowed changes are this policy and its matching override.
                if (mode === 'unified') before.bot.hsl.restart_after_red_policy=expected;
                else before.bot.long.hsl.restart_after_red_policy=expected;
                delete before.optimize.fixed_runtime_overrides[key];
                assert.deepEqual(config,before);
              }}
            }}
          }}
          const absent = {{live:{{hsl_signal_mode:mode}},bot:{{long:{{}},short:{{}}}}}};
          const before = clone(absent);
          assert.equal(v8.normalizeHslRestartPolicies(absent),false);
          assert.deepEqual(absent,before);
        }}
        const scopes = {{live:{{hsl_signal_mode:'unified'}},
          bot:{{hsl:{{enabled:true,restart_after_red_policy:null}},long:{{hsl:{{enabled:false,restart_after_red_policy:'never'}}}}}},
          optimize:{{fixed_runtime_overrides:{{'bot.long.hsl.restart_after_red_policy':'always'}}}}}};
        v8.normalizeHslRestartPolicies(scopes);
        assert.equal(scopes.bot.hsl.restart_after_red_policy,'always');
        assert.equal(scopes.bot.long.hsl.restart_after_red_policy,'never');
        assert.equal(scopes.optimize.fixed_runtime_overrides['bot.long.hsl.restart_after_red_policy'],'always');
        scopes.live.hsl_signal_mode='coin';
        v8.normalizeHslRestartPolicies(scopes);
        assert.equal(scopes.bot.long.hsl.restart_after_red_policy,'always');
        assert.equal(scopes.bot.long.hsl.enabled,false);
        const metadata=v8.normalizeMetadata({{template:{{bot:{{long:{{hsl:{{no_restart_drawdown_threshold:1}}}}}}}},
          runtime_overrides:[{{key:'bot.long.hsl.restart_after_red_policy',choices:['threshold']}}]}});
        const field=metadata.runtimeOverrides.find(x=>x.key==='bot.long.hsl.restart_after_red_policy');
        assert.deepEqual(field.choices,['always','never']);
        assert.equal(field.storage,'bot_hsl');
        assert.doesNotMatch(field.tip,/halts permanently/);
    """))


def test_hsl_checkbox_and_json_share_one_value_across_modes() -> None:
    """Later Bot JSON edits win over checkbox state, including when the control is hidden."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    adapter = (ROOT / 'frontend/js/optimize_editor_adapter.js').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'toggleOptimizeRuntimeOverrideCheckbox', 'setOptimizeBotHslField', 'optBotSyncFromJson',
        'collectOptimizeRuntimeOverrides', 'renderOptimizeRuntimeOverridesEditor',
        'normalizeOptimizeRuntimeOverrideBooleanValue',
        'updateOptimizeHslBudgetScalingValidation',
    ))
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const window = {{}};
        {adapter}
        const optimizeEditorAdapter = window.PBGuiOptimizeEditorAdapter.create('v8');
        const key = 'bot.long.hsl.scale_budget_with_excess_allowance';
        const OPT_FIXED_RUNTIME_OVERRIDE_FIELDS = [{{key,storage:'bot_hsl',side:'long',
          botKey:'scale_budget_with_excess_allowance',type:'boolean',label:'Long HSL budget scaling'}}];
        const state = {{runtimeOverrideValues:{{}},editorLastConfig:{{}}}};
        const nodes = {{'opted-runtime-overrides-panel':{{innerHTML:''}},'opted-hsl-signal-mode':{{value:'coin'}},
          'opted-bot-long':{{value:'{{"hsl":{{"scale_budget_with_excess_allowance":false}}}}',dispatchEvent() {{}}}}}};
        const el = id => nodes[id] || null;
        const document = {{getElementById:el}};
        const Event = function() {{}};
        const normalizeOptimizeRuntimeOverrideMap = x => ({{...(x || {{}})}});
        const getOptimizeRuntimeOverrideFieldMeta = () => OPT_FIXED_RUNTIME_OVERRIDE_FIELDS[0];
        const renderOptimizeBoundsEditor = () => {{}};
        const scheduleStructuredEditorSync = () => {{}};
        const status = {{textContent:''}};
        const editorStatusNode = () => status;
        const setPageEditorStatus = message => {{status.textContent=message;}};
        const collectEditorConfig = () => ({{config:{{live:{{hsl_signal_mode:nodes['opted-hsl-signal-mode'].value}},
          bot:{{long:JSON.parse(nodes['opted-bot-long'].value)}},optimize:{{fixed_runtime_overrides:{{}}}}}}}});
        const autoResizeTa = () => {{}};
        const escAttr = x => String(x);
        const escapeHtml = escAttr;
        const fieldCheckboxInline = (id,label,value) => '<input id="" type="checkbox"'+(value?' checked':'')+'>';
        {functions}
        for (const mode of ['coin','pside','unified']) {{
          nodes['opted-hsl-signal-mode'].value='coin';
          toggleOptimizeRuntimeOverrideCheckbox(key,true);
          assert.equal(JSON.parse(nodes['opted-bot-long'].value).hsl.scale_budget_with_excess_allowance,true);
          assert.equal(Object.hasOwn(state.runtimeOverrideValues,key),false);
          nodes['opted-hsl-signal-mode'].value=mode;
          updateOptimizeHslBudgetScalingValidation();
          if (mode !== 'coin') assert.match(status.textContent,/requires coin/);
          nodes['opted-bot-long'].value=JSON.stringify({{hsl:{{scale_budget_with_excess_allowance:false}}}});
          optBotSyncFromJson('long');
          assert.equal(status.textContent,'');
          assert.doesNotMatch(nodes['opted-runtime-overrides-panel'].innerHTML,/ checked/);
          state.runtimeOverrideValues[key]=true; // A stale cache must never override edited Bot JSON.
          const overrides=collectOptimizeRuntimeOverrides({{hslSignalMode:mode,fallbackValue:{{[key]:true,future:3}}}});
          assert.deepEqual(overrides,{{future:3}});
          const config={{live:{{hsl_signal_mode:mode}},bot:{{long:JSON.parse(nodes['opted-bot-long'].value)}},
            optimize:{{fixed_runtime_overrides:overrides}}}};
          optimizeEditorAdapter.validateHslBudgetScaling(config);
          assert.equal(config.bot.long.hsl.scale_budget_with_excess_allowance,false);
        }}
    """))
    assert 'applyHslBudgetScaling' not in _page_function(page, 'collectEditorConfig')
    assert 'applyHslBudgetScaling(cfg)' in _page_function(page, 'populateOptimizeEditor')


def test_cpu_input_enforces_host_limit_and_backend_specific_auto() -> None:
    """CPU decrement stays at one; GPU can select Auto; oversized edits fail visibly."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'fieldOptimizeCpuCount2', 'stepOptimizeCpuCount', 'updateOptimizeCpuCountInput',
        'collectOptimizeCpuCount', 'normalizeOptimizeCpuCount', 'normalizeOptimizePositiveInteger',
    ))
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const optimizeEditorAdapter={{isV8:true}};
        const nodes={{'opted-n-cpus':{{value:'1'}},'opted-opt-backend':{{value:'pymoo'}}}};
        const el=id=>nodes[id];
        const optimizeCpuCountLimit=()=>32;
        const normalizeOptimizeBackendValue=x=>x;
        const esc=x=>String(x);
        const fmtGroupSpan=(id,label,html,tip)=>html+tip;
        {functions}
        const input=nodes['opted-n-cpus'];
        updateOptimizeCpuCountInput();
        assert.equal(input.required,true);
        assert.equal(input.max,'32');
        stepOptimizeCpuCount('opted-n-cpus',-1);
        assert.equal(input.value,'1');
        assert.throws(()=>collectOptimizeCpuCount('','pymoo',true),/positive integer/);
        assert.equal(collectOptimizeCpuCount('33','pymoo',false),33);
        assert.throws(()=>collectOptimizeCpuCount('33','pymoo',true),/host limit of 32/);
        for(const value of ['0','-1','1.5','Infinity','NaN']) {{
          assert.throws(()=>collectOptimizeCpuCount(value,'gpu',true),/positive integer/);
        }}
        nodes['opted-opt-backend'].value='gpu';
        updateOptimizeCpuCountInput();
        assert.equal(input.required,false);
        assert.equal(input.placeholder,'Auto');
        stepOptimizeCpuCount('opted-n-cpus',-1);
        assert.equal(input.value,'');
        assert.equal(collectOptimizeCpuCount(input.value,'gpu',true),null);
        nodes['opted-execution']={{value:'vast'}};
        assert.equal(collectOptimizeCpuCount('99','gpu',true),null);
        assert.equal(collectOptimizeCpuCount('invalid-local-value','gpu',true),null);
        nodes['opted-execution'].value='local';
        assert.throws(()=>collectOptimizeCpuCount('99','gpu',true),/host limit of 32/);
        stepOptimizeCpuCount('opted-n-cpus',1);
        assert.equal(input.value,'1');
        input.value='32';
        stepOptimizeCpuCount('opted-n-cpus',1);
        assert.equal(input.value,'32');
        const html=fieldOptimizeCpuCount2('opted-n-cpus','n_cpus',null,1,'Workers.',1);
        assert.match(html,/min="1" max="32"/);
        assert.match(html,/Host limit: 32 workers/);
        assert.match(html,/stepOptimizeCpuCount/);
    """))


def test_pb8_worker_auto_values_round_trip_without_zero_coercion() -> None:
    """GPU auto, inherited and fixed worker counts retain distinct native meanings."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'collectOptimizeGpuSettings', 'normalizeOptimizeCpuCount', 'normalizeOptimizePositiveInteger',
    ))
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{isV8:true}};
        const nodes = {{'opted-gpu-auto-lean':{{checked:false}},'opted-gpu-halving-enabled':{{checked:false}}}};
        const el = id => nodes[id] || null;
        const deepClone = x => JSON.parse(JSON.stringify(x));
        const defaults = {{exact_workers:null,max_pending_exact:null,drift_probes:0}};
        const optimizeGpuDefaults = () => defaults;
        const optimizeCpuCountLimit = () => 32;
        const toNullableNumber = x => x == null || String(x).trim() === '' ? null : Number(x);
        {functions}
        for (const [raw, expected] of [['',null],['0',0],['7',7]]) {{
          for (const id of ['exact-workers','max-pending-exact']) nodes['opted-gpu-'+id] = {{value:raw}};
          nodes['opted-gpu-drift-probes'] = {{value:''}};
          const config = {{gpu:{{future_option:'keep'}}}};
          collectOptimizeGpuSettings(config,true);
          assert.equal(config.gpu.exact_workers,expected);
          assert.equal(config.gpu.max_pending_exact,expected);
          assert.equal(config.gpu.drift_probes,0);
          assert.equal(config.gpu.future_option,'keep');
        }}
        for (const bad of ['-1','1.5','Infinity','NaN']) {{
          nodes['opted-gpu-exact-workers'].value = bad;
          assert.throws(() => collectOptimizeGpuSettings({{}},true), /non-negative integer/);
        }}
        assert.equal(normalizeOptimizeCpuCount(null,1,true),null);
        assert.equal(normalizeOptimizeCpuCount('',1,true),null);
        assert.equal(normalizeOptimizeCpuCount('6',1,true),6);
        assert.equal(normalizeOptimizeCpuCount(null,1,false),1);
    """))


def test_pb8_coin_budget_controls_preserve_effective_fixed_values_and_validate_mode() -> None:
    """No silent mode reset, numeric bounds, unknown runtime injection or double values."""
    adapter = (ROOT / 'frontend/js/optimize_editor_adapter.js').read_text()
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const window = {{}};
        {adapter}
        const v8 = window.PBGuiOptimizeEditorAdapter.create('v8');
        const key = 'bot.long.hsl.scale_budget_with_excess_allowance';
        for (const value of [true,false]) {{
          const config = {{live:{{hsl_signal_mode:'coin'}},bot:{{long:{{hsl:{{enabled:false,scale_budget_with_excess_allowance:!value}}}}}},
            optimize:{{fixed_runtime_overrides:{{[key]:value,future:3}}}}}};
          v8.applyHslBudgetScaling(config);
          assert.equal(config.bot.long.hsl.scale_budget_with_excess_allowance,value);
          assert.deepEqual(config.optimize.fixed_runtime_overrides,{{future:3}});
          v8.validateHslBudgetScaling(config);
          for (const mode of ['pside','unified']) {{
            config.live.hsl_signal_mode = mode;
            if (value) assert.throws(() => v8.validateHslBudgetScaling(config),/requires coin/);
            else v8.validateHslBudgetScaling(config);
            assert.equal(config.bot.long.hsl.scale_budget_with_excess_allowance,value);
            assert.equal(v8.activeHslPath(key,mode),false);
          }}
        }}
        const fields = v8.normalizeMetadata({{template:{{bot:{{long:{{hsl:{{scale_budget_with_excess_allowance:false}}}}}}}}}}).runtimeOverrides;
        assert.equal(fields.filter(x=>x.key===key).length,1);
        assert.equal(fields.find(x=>x.key===key).type,'boolean');
        assert.equal(v8.normalizeMetadata({{template:{{bot:{{long:{{hsl:{{enabled:false}}}}}}}}}}).runtimeOverrides.some(x=>x.key===key),false);
        const v7 = window.PBGuiOptimizeEditorAdapter.create('v7');
        assert.equal(v7.normalizeMetadata({{template:{{bot:{{long:{{hsl:{{scale_budget_with_excess_allowance:false}}}}}}}}}}).runtimeOverrides.some(x=>x.key===key),false);
    """))


def test_gpu_runtime_labels_and_native_alias_choices() -> None:
    """CUDA identity and accepted aliases work without changing CPU metric choices."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(_page_function(page, name) for name in (
        "optimizeGpuRuntimeLabel", "optimizeGpuMetricSet", "metricAvailableForCurrentBackend",
    ))
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        let backend = 'gpu';
        const el = () => ({{value: backend}});
        const normalizeOptimizeBackendValue = x => x;
        const state = {{settings: {{optimize_backend_contract: {{metric_sets: {{
          gpu_proxy: ['pnl_ratio_long_short', 'long_short_profit_ratio']
        }}}}}}}};
        {functions}
        assert.equal(metricAvailableForCurrentBackend('long_short_profit_ratio'), true);
        assert.equal(metricAvailableForCurrentBackend('pnl_ratio_long_short'), true);
        assert.equal(metricAvailableForCurrentBackend('exact_only'), false);
        backend = 'pymoo';
        assert.equal(metricAvailableForCurrentBackend('exact_only'), true);
        assert.equal(optimizeGpuRuntimeLabel({{available:true, runtime:{{accelerator:'nvidia_cuda', device_name:'Test GPU'}}}}),
          'Host runtime: NVIDIA CUDA — Test GPU (available)');
        assert.match(optimizeGpuRuntimeLabel({{available:true, runtime:{{accelerator:'apple_mps'}}}}), /Apple MPS/);
        assert.match(optimizeGpuRuntimeLabel(null), /unavailable/);
    """))
    assert "escapeHtml(optimizeGpuRuntimeLabel(gpuCapability))" in page
    assert "<b>Apple MPS GPU</b>" not in page


def test_pb84_mutation_controls_round_trip_auto_explicit_and_legacy_values() -> None:
    """Both mutation probabilities stay independent, validated, and compatible with PB7."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    names = (
        "usesOptimizeSplitMutation", "optimizeSplitMutationValue",
        "buildOptimizeSplitMutationHtml", "populateOptimizeSplitMutation",
        "collectOptimizeSplitMutation",
    )
    functions = "\n".join(_page_function(page, name) for name in names)
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{isV8: true}};
        let defaults = {{mutation_prob: 'auto', mutation_prob_per_variable: 'auto'}};
        const optimizePymooSharedDefaults = () => defaults;
        const esc = value => String(value).replaceAll('"', '&quot;');
        const tipSpan = (label, tip) => label;
        const fieldSelect = (id, label) => '<select id="' + id + '">' + label + '</select>';
        const nodes = {{}};
        const el = id => nodes[id] || null;
        for (const key of ['mutation_prob', 'mutation_prob_per_variable']) {{
          nodes['opted-' + key + '-mode'] = {{value: ''}};
          nodes['opted-' + key + '-value'] = {{value: '', disabled: false}};
        }}
        {functions}
        const shared = {{mutation_prob_var: 0.23, mutation_prob_per_variable: 0, future: 7}};
        const html = buildOptimizeSplitMutationHtml(shared);
        assert.match(html, /opted-mutation_prob-mode/);
        assert.match(html, /opted-mutation_prob_per_variable-mode/);
        populateOptimizeSplitMutation(shared);
        assert.equal(el('opted-mutation_prob-value').value, '0.23');
        assert.equal(el('opted-mutation_prob_per_variable-value').value, '0');
        collectOptimizeSplitMutation(shared, true);
        assert.deepEqual(shared, {{mutation_prob: 0.23, mutation_prob_per_variable: 0, future: 7}});
        el('opted-mutation_prob-mode').value = 'auto';
        el('opted-mutation_prob-mode').onchange();
        assert.equal(el('opted-mutation_prob-value').disabled, true);
        el('opted-mutation_prob_per_variable-value').value = '0.42';
        collectOptimizeSplitMutation(shared, true);
        assert.equal(shared.mutation_prob, 'auto');
        assert.equal(shared.mutation_prob_per_variable, 0.42);
        for (const bad of ['', 'NaN', '-0.1', '1.1', 'Infinity']) {{
          el('opted-mutation_prob_per_variable-value').value = bad;
          assert.throws(() => collectOptimizeSplitMutation(shared, true), /between 0 and 1/);
        }}
        assert.equal(optimizeSplitMutationValue({{mutation_prob: 0, mutation_prob_var: 0.4}}, 'mutation_prob'), 0);
        populateOptimizeSplitMutation({{}});
        const automatic = {{}};
        collectOptimizeSplitMutation(automatic, true);
        assert.deepEqual(automatic, {{mutation_prob: 'auto', mutation_prob_per_variable: 'auto'}});
        optimizeEditorAdapter.isV8 = false;
        assert.equal(buildOptimizeSplitMutationHtml(shared), '');
        optimizeEditorAdapter.isV8 = true;
        defaults = {{mutation_prob_var: 'auto'}};
        assert.equal(buildOptimizeSplitMutationHtml({{mutation_prob_var: 0.2}}), '');
    """))


def test_pb8_optimize_enables_the_shared_scenario_generator_only_for_v8() -> None:
    """The shared Optimize page exposes deterministic generation only through its PB8 adapter."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "scenarioGenerator: optimizeEditorAdapter.isV8" in page
    assert "getScenarioContext: function()" in page
    assert "starting_balance: Number(el('opted-starting-balance').value) || null" in page
    assert "pbgui.scenario_template = suite.scenario_template" in page
    assert "onApplyScenarioPreview: function(preview)" in page
    assert "balanceInput.value = String(policy.starting_balance)" in page


def test_sweep_apply_sets_balanced_high_risk_scoring_preset() -> None:
    """Explicit Sweep Apply replaces scoring, limits, objective basis, and base balance together."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "applyOptimizeSweepPreset")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{isV9:false}};
        const nodes = {{
          'opted-starting-balance': {{value: '100000'}},
          'opted-objective-scenario-mode': {{value: 'named'}},
          'opted-objective-scenario-name': {{value: 'old'}}
        }};
        const el = id => nodes[id] || null;
        let scoring = null;
        let limits = null;
        let toggled = 0;
        const setScoringEntries = value => {{ scoring = value; }};
        const setLimitEntries = value => {{ limits = value; }};
        const applyOptimizeSweepCoinSymmetry = () => {{}};
        const applyOptimizeSweepLongBoundsPreset = () => {{}};
        const toggleOptimizeObjectiveScenarioInput = () => {{ toggled += 1; }};
        {function_source}

        applyOptimizeSweepPreset({{
          template: 'sweep_cycles',
          parameters: {{sweep_policy: {{starting_balance: 1000}}}}
        }});

        assert.equal(nodes['opted-starting-balance'].value, '1000');
        assert.deepEqual(scoring, [
          {{metric: 'gain_strategy_eq', goal: 'max'}},
          {{metric: 'sortino_ratio_strategy_eq', goal: 'max'}},
          {{metric: 'drawdown_worst_strategy_eq', goal: 'min'}}
        ]);
        assert.deepEqual(limits, [
          {{metric: 'drawdown_worst_strategy_eq', penalize_if: 'greater_than', value: 0.8}},
          {{metric: 'backtest_completion_ratio', penalize_if: 'less_than', value: 0.99}}
        ]);
        assert.equal(nodes['opted-objective-scenario-mode'].value, 'aggregate');
        assert.equal(nodes['opted-objective-scenario-name'].value, '');
        assert.equal(toggled, 1);
        """
    )
    _run_node(script)


def test_rolling_and_walk_forward_apply_the_sweep_scoring_and_limits_defaults() -> None:
    """Every generated scenario plan starts with the same scoring and limits recipe."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "applyOptimizeSweepPreset")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{isV9:false}};
        const nodes = {{
          'opted-starting-balance': {{value: '100000'}},
          'opted-objective-scenario-mode': {{value: 'named'}},
          'opted-objective-scenario-name': {{value: 'old'}}
        }};
        const el = id => nodes[id] || null;
        let scoring = null;
        let limits = null;
        let sweepOnlyCalls = 0;
        const setScoringEntries = value => {{ scoring = value; }};
        const setLimitEntries = value => {{ limits = value; }};
        const applyOptimizeSweepCoinSymmetry = () => {{ sweepOnlyCalls += 1; }};
        const applyOptimizeSweepLongBoundsPreset = () => {{ sweepOnlyCalls += 1; }};
        const toggleOptimizeObjectiveScenarioInput = () => {{}};
        {function_source}

        for (const template of ['rolling_windows', 'walk_forward']) {{
          scoring = null;
          limits = null;
          nodes['opted-objective-scenario-mode'].value = 'named';
          nodes['opted-objective-scenario-name'].value = 'old';
          applyOptimizeSweepPreset({{template, parameters: {{}}}});
          assert.deepEqual(scoring, [
            {{metric: 'gain_strategy_eq', goal: 'max'}},
            {{metric: 'sortino_ratio_strategy_eq', goal: 'max'}},
            {{metric: 'drawdown_worst_strategy_eq', goal: 'min'}}
          ]);
          assert.deepEqual(limits, [
            {{metric: 'drawdown_worst_strategy_eq', penalize_if: 'greater_than', value: 0.8}},
            {{metric: 'backtest_completion_ratio', penalize_if: 'less_than', value: 0.99}}
          ]);
          assert.equal(nodes['opted-objective-scenario-mode'].value, 'aggregate');
          assert.equal(nodes['opted-objective-scenario-name'].value, '');
        }}
        assert.equal(nodes['opted-starting-balance'].value, '100000');
        assert.equal(sweepOnlyCalls, 0);
        """
    )
    _run_node(script)


def test_sweep_apply_sizes_long_positions_to_coins_and_sets_twe_range() -> None:
    """One explicit Long coin becomes one fixed position while TWE searches 6 through 10."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "applyOptimizeSweepLongBoundsPreset")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const inputs = {{
          'opted-long-npos': {{value: '7'}},
          'opted-long-twe': {{value: '1.5'}}
        }};
        const state = {{
          optimizeBounds: [
            {{key: 'long.risk.n_positions', group: 'long', suffix: 'risk.n_positions', stepValue: 1}},
            {{key: 'long.risk.total_wallet_exposure_limit', group: 'long', suffix: 'risk.total_wallet_exposure_limit', stepValue: 0.01}},
            {{key: 'long.forager.score_weights_volume', group: 'long', suffix: 'forager.score_weights_volume', lowValue: 0, highValue: 1}},
            {{key: 'long.strategy.trailing_martingale.ema_span_0', group: 'long', suffix: 'strategy.trailing_martingale.ema_span_0', lowValue: 100, highValue: 2880}},
            {{key: 'long.risk.position_exposure_enforcer_threshold', group: 'long', suffix: 'risk.position_exposure_enforcer_threshold', lowValue: 1, highValue: 1}},
            {{key: 'short.risk.n_positions', lowValue: 5, highValue: 5}}
          ],
          optimizeFixedParams: ['long.strategy.trailing_martingale.ema_span_0', 'short.keep.fixed']
        }};
        const el = id => inputs[id] || null;
        const optGetMs = id => id === 'ms-opt-app-long' ? ['HYPE'] : [];
        const uniqStrings = values => Array.from(new Set(values));
        const optimizeEditorAdapter = {{canonicalFixedParam: key => 'bot.' + key}};
        const getOptimizeBoundMeta = (_key, _low, _high, step) => ({{decimals: step === 1 ? 0 : 2}});
        const formatOptimizeBoundValue = (value, decimals) => Number(value).toFixed(decimals).replace(/\\.00$/, '');
        const constrainOptimizeBoundEntry = entry => entry;
        const optimizeBoundNumbersMatch = (left, right) => left === right;
        const isOptimizeHslAutoFixedBound = () => false;
        let synced = 0;
        let rendered = 0;
        const optBotSyncFromFields = side => {{ assert.equal(side, 'long'); synced += 1; }};
        const renderOptimizeBoundsEditor = () => {{ rendered += 1; }};
        const updateOptimizeBoundsHeader = () => {{}};
        {function_source}

        applyOptimizeSweepLongBoundsPreset();

        assert.deepEqual(
          state.optimizeBounds.slice(0, 2).map(entry => [entry.lowValue, entry.highValue]),
          [[1, 1], [6, 10]]
        );
        assert.deepEqual(state.optimizeBounds[5], {{key: 'short.risk.n_positions', lowValue: 5, highValue: 5}});
        assert.deepEqual(state.optimizeFixedParams, [
          'long.forager.score_weights_volume',
          'long.risk.n_positions',
          'long.risk.position_exposure_enforcer_threshold',
          'short.keep.fixed'
        ]);
        assert.equal(inputs['opted-long-npos'].value, '1');
        assert.equal(inputs['opted-long-twe'].value, '6');
        assert.equal(synced, 1);
        assert.equal(rendered, 1);
        """
    )
    _run_node(script)


def test_sweep_apply_mirrors_approved_coins_without_enabling_short() -> None:
    """PB8 Suite receives symmetric coin lists while Short activation remains a TWE concern."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "applyOptimizeSweepCoinSymmetry")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const values = {{
          'ms-opt-app-long': ['HYPE/USDC:USDC'],
          'ms-opt-app-short': [],
          'ms-opt-ign-short': ['HYPE/USDC:USDC', 'DOGE/USDC:USDC']
        }};
        const optGetMs = id => (values[id] || []).slice();
        const optSetMs = (id, next) => {{ values[id] = next.slice(); }};
        {function_source}
        applyOptimizeSweepCoinSymmetry();
        assert.deepEqual(values['ms-opt-app-long'], ['HYPE/USDC:USDC']);
        assert.deepEqual(values['ms-opt-app-short'], ['HYPE/USDC:USDC']);
        assert.deepEqual(values['ms-opt-ign-short'], ['DOGE/USDC:USDC']);
        """
    )
    _run_node(script)


def test_suite_generator_settings_expose_inline_help_tooltips() -> None:
    """Every generated-scenario setting must use the standard underlined data-tip help."""
    source = (ROOT / "frontend" / "js" / "suite_editor.js").read_text(encoding="utf-8")

    labels = (
        "Template",
        "Window days",
        "Stride days",
        "Training windows",
        "Holdout windows",
        "Exchange mode",
        "Balance multiplier",
        "Refill cost",
        "Cooldown days",
    )
    for label in labels:
        assert f'>{label}\\x3C/span>' in source


def test_pb8_scenario_generator_guide_opens_exact_topic_and_anchor() -> None:
    """PB8 Guide actions must not fall through to the earlier PB7 Optimize topic."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    suite = (ROOT / "frontend" / "js" / "suite_editor.js").read_text(encoding="utf-8")

    assert 'optimizeEditorAdapter.guideTopic' in page
    assert "window._openOptimizeHelp('scenario-generator')" in page
    assert "_suiteOpenScenarioGeneratorGuide()" in suite
    assert '>Guide\\x3C/button>' in suite


def test_pb8_optimize_exposes_bounded_ohlcv_start_date_modes() -> None:
    """PB8 Optimize must offer compact earliest-any and common-all buttons beside start_date."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    shared = (ROOT / 'frontend/js/ohlcv_start_dates.js').read_text()
    assert 'PBGuiOhlcvStartDates.renderField' in page
    assert 'PBGuiOhlcvStartDates.create' in page
    assert "options.fetch('/ohlcv-start-dates'" in shared
    assert "options.fetch('/ohlcv-start-dates/' + encodeURIComponent(run.jobId))" in shared
    assert 'all_markets' in shared and '>1st</button>' in shared and '>All</button>' in shared
    assert "signature !== optimizeOhlcvStartLookupSignature(currentConfig)" in page
    assert "scenarioGenerator: optimizeEditorAdapter.isV8" in page


def test_ohlcv_start_lookup_rejects_last_valid_config_fallback() -> None:
    """An invalid Raw JSON editor must not query dates for a stale fallback config."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "optimizeOhlcvLookupConfig")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        {function_source}
        assert.deepEqual(optimizeOhlcvLookupConfig({{backtest: {{start_date: '2020-01-01'}}}}), {{backtest: {{start_date: '2020-01-01'}}}});
        assert.throws(
          () => optimizeOhlcvLookupConfig({{config: {{backtest: {{}}}}, note: 'Raw JSON is invalid'}}),
          /Raw JSON is invalid/
        );
        """
    )
    _run_node(script)


def test_ohlcv_start_progress_renders_real_pair_count() -> None:
    """The compact progress UI must show backend completed/total values and percentage."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "renderOptimizeStartDateProgress")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const nodes = {{
          'opted-ohlcv-start-progress': {{style: {{}}}},
          'opted-ohlcv-start-progress-fill': {{style: {{}}}},
          'opted-ohlcv-start-progress-label': {{textContent: '', title: ''}},
          'opted-ohlcv-start-stop': {{disabled: false}}
        }};
        const el = id => nodes[id];
        let _optOhlcvStartDateRun = {{lastProgress: null}};
        {function_source}
        renderOptimizeStartDateProgress({{
          status: 'running',
          progress: {{completed: 3, total: 8, percent: 37.5, message: 'Resolving HYPE on bybit'}}
        }});
        assert.equal(nodes['opted-ohlcv-start-progress-fill'].style.width, '37.5%');
        assert.equal(nodes['opted-ohlcv-start-progress-label'].textContent, '3/8 · Resolving HYPE on bybit');
        assert.equal(nodes['opted-ohlcv-start-stop'].disabled, false);
        assert.equal(_optOhlcvStartDateRun.lastProgress.completed, 3);
        """
    )
    _run_node(script)


def test_optimize_start_date_normalization_strips_iso_time() -> None:
    """PB8 timestamp responses and previously stored values render as date-only strings."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "normalizeOptimizeDateOnlyValue")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        {function_source}
        assert.equal(normalizeOptimizeDateOnlyValue('2024-12-31T00:00:00'), '2024-12-31');
        assert.equal(normalizeOptimizeDateOnlyValue('2024-12-31 12:30:00'), '2024-12-31');
        assert.equal(normalizeOptimizeDateOnlyValue('now'), 'now');
        """
    )
    _run_node(script)


def test_late_symbol_load_preserves_first_approved_coin_clear() -> None:
    """Initial resolver completion must not restore selections cleared while it was pending."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "loadOptSymbols")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let resolveCoins;
        const selected = {{
          'ms-opt-exchanges': ['binance'],
          'ms-opt-app-long': [],
          'ms-opt-app-short': [],
          'ms-opt-ign-long': [],
          'ms-opt-ign-short': [],
          'ms-opt-tags': []
        }};
        let _optSymbolsLoadSeq = 0;
        let _optMarketStatusVerified = false;
        let _optMarketLabels = {{}};
        let _optStructuredEditorSyncing = false;
        const synchronizedSelections = [];
        const scheduleStructuredEditorSync = () => {{
          assert.equal(_optStructuredEditorSyncing, false);
          synchronizedSelections.push({{
            long: selected['ms-opt-app-long'].slice(),
            short: selected['ms-opt-app-short'].slice()
          }});
        }};
        const optimizeEditorAdapter = {{isV8: true}};
        const _optMsController = {{applyCoinStatus: () => {{}}}};
        const toast = () => {{}};
        const captureOptimizeRawAnchor = () => null;
        const restoreOptimizeRawAnchor = () => {{}};
        const coinSideSelection = (value, side) => (value && value[side] || []).slice();
        const currentMultiselectValues = (id, fallback) => selected[id] ? selected[id].slice() : fallback.slice();
        const uniqStrings = values => Array.from(new Set(values.filter(Boolean)));
        const optRebuildMs = (id, _options, values) => {{ selected[id] = values.slice(); }};
        const optFetchV7Json = path => {{
          if (path === '/coins/status') return new Promise(resolve => {{ resolveCoins = resolve; }});
          return Promise.resolve({{tags: []}});
        }};
        {function_source}

        (async () => {{
          const config = {{
            backtest: {{exchanges: ['binance']}},
            live: {{approved_coins: {{long: ['BTC', 'ETH'], short: ['BTC', 'ETH']}}, ignored_coins: {{long: [], short: []}}}},
            pbgui: {{tags: []}}
          }};
          const pending = loadOptSymbols(config, {{preferConfigValues: true}});
          assert.deepEqual(selected['ms-opt-app-long'], ['BTC', 'ETH']);
          assert.deepEqual(synchronizedSelections, []);
          selected['ms-opt-app-long'] = [];
          selected['ms-opt-app-short'] = [];
          resolveCoins({{symbols: ['BTC', 'ETH', 'XRP'], catalog: [], statuses: {{}}}});
          await pending;
          assert.deepEqual(selected['ms-opt-app-long'], []);
          assert.deepEqual(selected['ms-opt-app-short'], []);
          assert.equal(_optStructuredEditorSyncing, false);
          assert.deepEqual(synchronizedSelections, [{{long: [], short: []}}]);
        }})().catch(error => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_sweep_holdout_button_builds_standalone_backtest_config() -> None:
    """Holdout and full-range validation must remove training Suite state with correct dates."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = "\n".join(
        _page_function(page, name)
        for name in ("buildSweepHoldoutBacktestConfig", "buildSweepFullTimerangeBacktestConfig")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const deepClone = value => JSON.parse(JSON.stringify(value));
        const window = {{}};
        {(ROOT / "frontend/js/pareto_validation.js").read_text()}
        {function_source}
        const source = {{
          backtest: {{
            suite_enabled: true,
            scenarios: [{{label: 'train_01'}}],
            reducer: {{default: 'median'}},
            start_date: '2025-01-01',
            end_date: '2025-03-31'
          }},
          pbgui: {{scenario_template: {{template: 'sweep_cycles'}}}}
        }};
        const result = buildSweepHoldoutBacktestConfig(
          source,
          {{label: 'holdout_01', start_date: '2026-06-01', end_date: '2026-08-29'}},
          'candidate_holdout_01'
        );
        assert.equal(result.backtest.start_date, '2026-06-01');
        assert.equal(result.backtest.end_date, '2026-08-29');
        assert.equal(result.backtest.base_dir, 'backtests/pbgui/candidate_holdout_01');
        assert.equal(Object.hasOwn(result.backtest, 'suite_enabled'), false);
        assert.equal(Object.hasOwn(result.backtest, 'scenarios'), false);
        assert.equal(Object.hasOwn(result.backtest, 'reducer'), false);
        assert.equal(Object.hasOwn(result.pbgui, 'scenario_template'), false);
        assert.equal(source.backtest.suite_enabled, true);

        const full = buildSweepFullTimerangeBacktestConfig(source, 'candidate_full_timerange');
        assert.equal(full.backtest.start_date, '2025-01-01');
        assert.equal(full.backtest.end_date, '2025-03-31');
        assert.equal(full.backtest.base_dir, 'backtests/pbgui/candidate_full_timerange');
        assert.equal(Object.hasOwn(full.backtest, 'suite_enabled'), false);
        assert.equal(Object.hasOwn(full.backtest, 'scenarios'), false);
        assert.equal(Object.hasOwn(full.backtest, 'reducer'), false);
        assert.equal(Object.hasOwn(full.pbgui, 'scenario_template'), false);
        """
    )
    _run_node(script)
    assert 'id="btn-holdout-selected-paretos"' in page
    assert 'value="full_timerange"' in page
    assert 'value="holdout_and_full_timerange"' in page
    assert 'value="all_timeranges"' in page
    assert "requiresSweepPlan = validationMode === 'holdout_only'" in page
    assert "includeFullTimerange" in page
    assert "PBGuiBacktestQueue.perform(el('btn-holdout-selected-paretos'), backtestSelectedSweepHoldouts).catch(handleError)" in page


def test_pb8_multi_pareto_backtest_preserves_dates_and_exchange_groups() -> None:
    """Ordinary PB8 multi-candidate drafts retain each optimizer config's scope."""

    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in ("applyParetoBacktestScenario", "backtestSelectedParetos")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const deepClone = value => JSON.parse(JSON.stringify(value));
        const state = {{
          selectedParetos: new Set(['/a.json', '/b.json']),
          selectedParetoScenarios: new Map(),
          selectedResultName: 'run',
          paretos: [
            {{path: '/a.json', name: 'a'}},
            {{path: '/b.json', name: 'b'}}
          ]
        }};
        const optimizeEditorAdapter = {{isV8: true, paretoFilePath: path => path}};
        const normalizeParetoBacktestPayload = data => data;
        const extractConfigSections = config => config;
        const apiFetch = async path => ({{
          config: {{backtest: {{
            start_date: path === '/a.json' ? '2024-01-01' : '2025-01-01',
            end_date: path === '/a.json' ? '2024-12-31' : '2025-12-31',
            exchanges: path === '/a.json' ? ['binance', 'bybit'] : ['hyperliquid']
          }}}},
          override_configs: {{}}
        }});
        const openBacktestDraft = () => {{ throw new Error('single draft path must not run'); }};
        let queued = null;
        const openBacktestQueueDraft = async items => {{ queued = items; }};
        {functions}

        backtestSelectedParetos().then(() => {{
          assert.deepEqual(queued.map(item => item.config.backtest.start_date), ['2024-01-01', '2025-01-01']);
          assert.deepEqual(queued.map(item => item.config.backtest.exchanges), [['binance', 'bybit'], ['hyperliquid']]);
          assert.equal(queued.every(item => item.preserve_timerange === true), true);
          assert.equal(queued.every(item => item.preserve_exchanges === true), true);
        }}).catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_sweep_holdout_both_mode_queues_holdout_and_continuous_jobs() -> None:
    """The combined selector creates one immutable Holdout and one full-range job per candidate."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "buildSweepHoldoutBacktestConfig",
            "buildSweepFullTimerangeBacktestConfig",
            "backtestSelectedSweepHoldouts",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const deepClone = value => JSON.parse(JSON.stringify(value));
        const state = {{
          selectedParetos: new Set(['/candidate.json']),
          paretoSweepEnabled: true,
          paretos: [{{path: '/candidate.json', name: 'candidate'}}]
        }};
        const optimizeEditorAdapter = {{isV8: true, paretoFilePath: path => path}};
        const el = id => id === 'holdout-validation-mode'
          ? {{value: 'holdout_and_full_timerange'}}
          : null;
        const normalizeParetoBacktestPayload = data => ({{
          config: data.config,
          override_configs: data.override_configs || {{}}
        }});
        const extractConfigSections = config => config;
        const apiFetch = async () => ({{
          config: {{
            backtest: {{
              start_date: '2024-01-01', end_date: '2026-08-30',
              exchanges: ['bybit','hyperliquid'], suite_enabled: true, scenarios: [{{label: 'train_01'}}]
            }},
            pbgui: {{scenario_template: {{template: 'sweep_cycles'}}}}
          }},
          override_configs: {{'HYPE.json': {{bot: {{}}}}}},
          sweep_cycles: {{
            holdout_scenarios: [{{label: 'holdout_01', exchanges:['hyperliquid'], start_date: '2026-06-01', end_date: '2026-08-30'}}]
          }}
        }});
        let queued = null;
        const openBacktestQueueDraft = async items => {{ queued = items; return items; }};
        const window = {{}};
        {(ROOT / "frontend/js/pareto_validation.js").read_text()}
        {functions}

        backtestSelectedSweepHoldouts().then(() => {{
          assert.equal(queued.length, 2);
          assert.deepEqual(queued.map(item => item.config.backtest.exchanges), [['hyperliquid'], ['bybit','hyperliquid']]);
          assert.deepEqual(queued.map(item => item.name), ['candidate_holdout_01', 'candidate_full_timerange']);
          assert.equal(queued[0].config.backtest.start_date, '2026-06-01');
          assert.equal(queued[1].config.backtest.start_date, '2024-01-01');
          assert.equal(queued[0].override_configs['HYPE.json'].bot.constructor, Object);
          const groups = queued.map(item => item.config.pbgui.backtest_result_group);
          assert.equal(groups[0].kind, 'optimize_validate');
          assert.equal(groups[0].id, groups[1].id);
          assert.equal(groups[0].label, 'candidate');
          assert.deepEqual(groups.map(group => group.item), ['holdout_01', 'full_timerange']);
        }}).catch(error => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_all_timeranges_validation_queues_training_holdout_and_full_jobs() -> None:
    """The all-period selector makes every generated window directly comparable."""

    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "buildSweepHoldoutBacktestConfig",
            "buildSweepFullTimerangeBacktestConfig",
            "backtestSelectedSweepHoldouts",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const deepClone = value => JSON.parse(JSON.stringify(value));
        const state = {{
          selectedParetos: new Set(['/candidate.json']), paretoSweepEnabled: true,
          paretos: [{{path: '/candidate.json', name: 'candidate'}}]
        }};
        const optimizeEditorAdapter = {{isV8: true, paretoFilePath: path => path}};
        const el = id => id === 'holdout-validation-mode' ? {{value: 'all_timeranges'}} : null;
        const normalizeParetoBacktestPayload = data => ({{config: data.config, override_configs: data.override_configs}});
        const extractConfigSections = config => config;
        const apiFetch = async () => ({{
          config: {{backtest: {{
            start_date: '2024-01-01', end_date: '2026-08-30', exchanges: ['binance', 'bybit'], suite_enabled: true,
            scenarios: [
              {{label: 'train_01', start_date: '2024-01-01', end_date: '2024-03-31'}},
              {{label: 'train_02', start_date: '2024-04-08', end_date: '2024-07-07'}}
            ]
          }}}},
          override_configs: {{}},
          sweep_cycles: {{holdout_scenarios: [
            {{label: 'holdout_01', start_date: '2026-06-01', end_date: '2026-08-30'}}
          ]}}
        }});
        let queued = null;
        const openBacktestQueueDraft = async items => {{ queued = items; }};
        const window = {{}};
        {(ROOT / "frontend/js/pareto_validation.js").read_text()}
        {functions}

        backtestSelectedSweepHoldouts().then(() => {{
          assert.deepEqual(queued.map(item => item.name), [
            'candidate_train_01', 'candidate_train_02', 'candidate_holdout_01', 'candidate_full_timerange'
          ]);
          assert.deepEqual(queued.map(item => item.config.backtest.start_date), [
            '2024-01-01', '2024-04-08', '2026-06-01', '2024-01-01'
          ]);
          assert.equal(queued.every(item => item.preserve_timerange === true), true);
          assert.equal(queued.every(item => item.preserve_exchanges === true), true);
          assert.equal(queued.every(item => JSON.stringify(item.config.backtest.exchanges) === '["binance","bybit"]'), true);
          const groupIds = new Set(queued.map(item => item.config.pbgui.backtest_result_group.id));
          assert.equal(groupIds.size, 1);
          assert.deepEqual(queued.map(item => item.config.pbgui.backtest_result_group.item), [
            'train_01', 'train_02', 'holdout_01', 'full_timerange'
          ]);
        }}).catch(error => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_all_timeranges_without_sweep_plan_queues_training_and_full_jobs() -> None:
    """Suite results without Holdout provenance can still validate Training and Full periods."""

    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "buildSweepHoldoutBacktestConfig",
            "buildSweepFullTimerangeBacktestConfig",
            "backtestSelectedSweepHoldouts",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const deepClone = value => JSON.parse(JSON.stringify(value));
        const state = {{
          selectedParetos: new Set(['/candidate.json']), paretoSweepEnabled: false,
          paretos: [{{path: '/candidate.json', name: 'candidate'}}]
        }};
        const optimizeEditorAdapter = {{isV8: true, paretoFilePath: path => path}};
        const el = id => id === 'holdout-validation-mode' ? {{value: 'all_timeranges'}} : null;
        const normalizeParetoBacktestPayload = data => ({{config: data.config, override_configs: {{}}}});
        const extractConfigSections = config => config;
        const apiFetch = async () => ({{
          config: {{backtest: {{
            start_date: '2024-01-01', end_date: '2026-08-30', suite_enabled: true,
            scenarios: [
              {{label: 'train_01', start_date: '2024-01-01', end_date: '2024-03-31'}},
              {{label: 'train_02', start_date: '2024-04-08', end_date: '2024-07-07'}}
            ]
          }}}}
        }});
        let warning = '';
        const toast = message => {{ warning = message; }};
        let queued = null;
        const openBacktestQueueDraft = async items => {{ queued = items; }};
        const window = {{}};
        {(ROOT / "frontend/js/pareto_validation.js").read_text()}
        {functions}

        backtestSelectedSweepHoldouts().then(() => {{
          assert.deepEqual(queued.map(item => item.name), [
            'candidate_train_01', 'candidate_train_02', 'candidate_full_timerange'
          ]);
          assert.match(warning, /queued Training and Full timerange only/);
        }}).catch(error => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_all_timeranges_button_stays_enabled_without_sweep_plan() -> None:
    """All-period validation remains available when a Suite result has selected candidates."""

    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "updateParetoSelectionUi")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const controls = {{
          'pareto-selection-summary': {{}},
          'btn-open-pareto-explorer-paretos': {{}},
          'btn-backtest-selected-paretos': {{}},
          'btn-holdout-selected-paretos': {{}},
          'btn-seed-selected-paretos': {{}},
          'btn-seed-whole-result': {{}},
          'holdout-validation-mode': {{value: 'all_timeranges'}}
        }};
        const el = id => controls[id];
        const pruneSelectionSet = () => {{}};
        const syncSelectedParetoScenarios = () => {{}};
        const persistParetoSelection = () => {{}};
        const state = {{
          selectedParetos: new Set(['/candidate.json']),
          selectedResultPath: '/result',
          paretoSweepEnabled: false,
          paretos: [{{path: '/candidate.json'}}]
        }};
        {function_source}

        updateParetoSelectionUi();
        assert.equal(controls['btn-holdout-selected-paretos'].disabled, false);
        controls['holdout-validation-mode'].value = 'holdout_only';
        updateParetoSelectionUi();
        assert.equal(controls['btn-holdout-selected-paretos'].disabled, true);
        """
    )
    _run_node(script)


def test_full_timerange_validation_works_without_sweep_holdouts() -> None:
    """Standard Pareto candidates can queue continuous validation without a Sweep plan."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in ("buildSweepFullTimerangeBacktestConfig", "backtestSelectedSweepHoldouts")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const deepClone = value => JSON.parse(JSON.stringify(value));
        const state = {{
          selectedParetos: new Set(['/candidate.json']), paretoSweepEnabled: false,
          paretos: [{{path: '/candidate.json', name: 'candidate'}}]
        }};
        const optimizeEditorAdapter = {{isV8: true, paretoFilePath: path => path}};
        const el = id => id === 'holdout-validation-mode' ? {{value: 'full_timerange'}} : null;
        const normalizeParetoBacktestPayload = data => ({{config: data.config, override_configs: {{}}}});
        const extractConfigSections = config => config;
        const apiFetch = async () => ({{
          config: {{backtest: {{start_date: '2024-01-01', end_date: '2026-08-30'}}}}
        }});
        const toast = () => {{}};
        let queued = null;
        const openBacktestQueueDraft = async items => {{ queued = items; }};
        {functions}

        backtestSelectedSweepHoldouts().then(() => {{
          assert.equal(queued.length, 1);
          assert.equal(queued[0].name, 'candidate_full_timerange');
          assert.equal(queued[0].config.backtest.start_date, '2024-01-01');
          assert.equal(queued[0].config.pbgui.backtest_result_group.kind, 'optimize_validate');
        }}).catch(error => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_pareto_result_selection_restores_after_reload_without_storing_paths() -> None:
    """Session restore revalidates an opaque result directory ID before loading Paretos."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "selectedOptimizeResultStorageKey",
            "persistSelectedOptimizeResult",
            "restoreSelectedOptimizeResult",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const values = new Map();
        const window = {{sessionStorage: {{
          getItem(key) {{ return values.has(key) ? values.get(key) : null; }},
          setItem(key, value) {{ values.set(key, value); }},
          removeItem(key) {{ values.delete(key); }}
        }}}};
        const optimizeEditorAdapter = {{version: 'v8'}};
        const state = {{
          results: [{{path: '/private/optimize/result-1', result: 'result-1', name: 'Run 1'}}],
          selectedResultPath: '/private/optimize/result-1', selectedResultName: 'Run 1'
        }};
        let loaded = null;
        const loadParetos = async (path, name) => {{ loaded = {{path, name}}; }};
        {functions}

        persistSelectedOptimizeResult();
        const raw = values.get('pbgui.optimize.selected-result.v8');
        assert.equal(raw.includes('/private/'), false);
        state.selectedResultPath = '';
        state.selectedResultName = '';
        restoreSelectedOptimizeResult().then(restored => {{
          assert.equal(restored, true);
          assert.deepEqual(loaded, {{path: '/private/optimize/result-1', name: 'Run 1'}});
          state.results = [];
          return restoreSelectedOptimizeResult();
        }}).then(restored => {{
          assert.equal(restored, false);
          assert.equal(values.has('pbgui.optimize.selected-result.v8'), false);
        }}).catch(error => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_sidebar_pareto_restore_waits_for_results_and_runs_once() -> None:
    """An early Paretos click must preserve the stored ID until Results is authoritative."""

    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "selectedOptimizeResultStorageKey",
            "restoreSelectedOptimizeResult",
            "restoreSelectedOptimizeResultWhenReady",
            "loadResults",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const values = new Map([['pbgui.optimize.selected-result.v8', JSON.stringify({{version: 'v8', result: 'result-1'}})]]);
        const window = {{sessionStorage: {{
          getItem(key) {{ return values.has(key) ? values.get(key) : null; }},
          removeItem(key) {{ values.delete(key); }}
        }}}};
        const optimizeEditorAdapter = {{version: 'v8', resultsPath: '/results'}};
        const state = {{
          panel: 'paretos', results: [], resultsLoadSeq: 0, resultsLoading: false,
          resultsLoadedOnce: false, selectedResultRestorePromise: null,
          selectedResultPath: '', selectedResultName: ''
        }};
        let resolveResults = null;
        let paretoLoads = 0;
        const apiFetch = () => new Promise(resolve => {{ resolveResults = resolve; }});
        const renderResults = () => {{}};
        const handleError = error => {{ throw error; }};
        const loadParetos = async () => {{ paretoLoads += 1; }};
        {functions}

        (async () => {{
          assert.equal(await restoreSelectedOptimizeResultWhenReady(), false);
          assert.equal(values.has('pbgui.optimize.selected-result.v8'), true);
          const loading = loadResults();
          assert.equal(state.resultsLoading, true);
          assert.equal(await restoreSelectedOptimizeResultWhenReady(), false);
          assert.equal(values.has('pbgui.optimize.selected-result.v8'), true);
          resolveResults({{results: [{{path: '/private/result-1', result: 'result-1', name: 'Run 1'}}]}});
          await loading;
          await new Promise(resolve => setImmediate(resolve));
          assert.equal(state.selectedResultPath, '/private/result-1');
          assert.equal(paretoLoads, 1);
          assert.equal(await restoreSelectedOptimizeResultWhenReady(), false);
          assert.equal(paretoLoads, 1);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)
    assert "restoreSelectedOptimizeResultWhenReady().catch(handleError)" in _page_function(page, "setPanel")
    assert "initialPanel === 'paretos'" not in _page_function(page, "init")


def test_suite_generator_applies_training_only_and_invalidates_stale_provenance() -> None:
    """Applying a preview excludes holdout windows and later manual edits clear provenance."""
    script = textwrap.dedent(
        """
        (async () => {
        const assert = browserAssert;
        const fs = testSources;
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteRender = () => {};
        toast = () => {};
        _suiteState.getScenarioContext = () => ({
          start_date: '2023-01-01', end_date: '2024-01-31', exchanges: ['binance']
        });
        _suiteState.scenarioPreviewContext = _suiteScenarioContextSignature(_suiteScenarioContext());
        let appliedPreview = null;
        _suiteState.onApplyScenarioPreview = preview => { appliedPreview = preview; };
        _suiteState.scenarioPreview = {
          training_scenarios: [{label: 'train_01'}, {label: 'train_02'}],
          holdout_scenarios: [{label: 'holdout_01'}],
          reducer: {default: 'median'},
          provenance: {template: 'walk_forward', holdout_scenarios: [{label: 'holdout_01'}]}
        };

        await _suiteApplyScenarioPreview();
        let collected = suiteCollect();
        assert.deepEqual(collected.scenarios.map(item => item.label), ['train_01', 'train_02']);
        assert.equal(collected.scenario_template.template, 'walk_forward');
        assert.deepEqual(collected.scenario_template.holdout_scenarios, [{label: 'holdout_01'}]);
        assert.equal(appliedPreview.provenance.template, 'walk_forward');

        _suiteNotifyStructuredSync();
        collected = suiteCollect();
        assert.equal(Object.hasOwn(collected, 'scenario_template'), false);

        _suiteState.scenarioPreview = {
          training_scenarios: [{label: 'stale_train'}], holdout_scenarios: [],
          reducer: {default: 'mean'}, provenance: {template: 'rolling_windows'}
        };
        _suiteState.scenarios = [{label: 'keep_current'}];
        _suiteState.getScenarioContext = () => ({
          start_date: '2023-02-01', end_date: '2024-01-31', exchanges: ['binance']
        });
        await _suiteApplyScenarioPreview();
        assert.deepEqual(_suiteState.scenarios, [{label: 'keep_current'}]);
        })().catch(error => { console.error(error); testResult.exitCode = 1; });
        """
    )
    _run_node(script)


def test_suite_scenario_actions_preserve_the_active_form_draft() -> None:
    """Routine Suite actions must commit the active editor before replacing its DOM."""

    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        const fields = {
          'suite-sc-label': {value: 'edited_base'},
          'suite-sc-start': {value: '2024-01-01'},
          'suite-sc-end': {value: '2024-12-31'}
        };
        global.document = {getElementById: id => fields[id] || null};
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteRender = () => {};
        _suiteNotifyStructuredSync = () => {};
        _suiteGetCoinMsSelected = () => [];
        _suiteCollectCoinSources = () => ({});

        function reset() {
          _suiteState.enabled = true;
          _suiteState.scenarios = [{label: 'base'}, {label: 'other'}];
          _suiteState.editIdx = 0;
        }

        reset();
        _suiteAddScenario();
        assert.equal(_suiteState.scenarios[0].start_date, '2024-01-01');

        reset();
        _suiteMoveScenario(1, -1);
        assert.equal(_suiteState.scenarios[1].start_date, '2024-01-01');

        reset();
        _suiteRemoveScenario(1);
        assert.equal(_suiteState.scenarios[0].start_date, '2024-01-01');

        reset();
        _suiteToggle(false);
        assert.equal(_suiteState.scenarios[0].start_date, '2024-01-01');
        assert.equal(_suiteState.enabled, false);
        """
    )
    _run_node(script)


def test_sweep_generator_aligns_stride_with_window_and_cooldown() -> None:
    """Sweep windows must contain a real no-trading gap before the next cycle."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        const fields = {
          'suite-generator-template': {value: 'sweep_cycles'},
          'suite-generator-window': {value: '90'},
          'suite-generator-stride': {value: '30'},
          'suite-generator-training': {value: '4'},
          'suite-generator-holdout': {value: '1'},
          'suite-generator-cooldown': {value: '7'}
        };
        global.document = {getElementById: id => fields[id] || null};
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteState.getScenarioContext = () => ({start_date: '2024-12-31', end_date: '2026-08-29'});
        _suiteAlignSweepStride();
        assert.equal(fields['suite-generator-stride'].value, '97');
        assert.equal(fields['suite-generator-training'].value, '5');
        """
    )
    _run_node(script)


def test_scenario_recalculate_fits_rolling_walk_forward_and_zero_ranges() -> None:
    """Non-Sweep Recalculate uses its configured stride and never invents one window."""

    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        const fields = {
          'suite-generator-template': {value: 'rolling_windows'},
          'suite-generator-window': {value: '60'},
          'suite-generator-stride': {value: '30'},
          'suite-generator-training': {value: '4'},
          'suite-generator-holdout': {value: '9'},
          'suite-generator-cooldown': {value: '0'},
          'suite-generator-exchange-mode': {value: 'inherit'}
        };
        global.document = {getElementById: id => fields[id] || null};
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        let context = {start_date: '2026-06-01', end_date: '2026-08-31', exchanges: ['binance']};
        _suiteState.getScenarioContext = () => context;

        let fit = _suiteFitScenarioTrainingCount();
        assert.equal(fit.ok, true);
        assert.equal(fields['suite-generator-training'].value, '2');
        assert.equal(fields['suite-generator-stride'].value, '30');

        fields['suite-generator-template'].value = 'walk_forward';
        fields['suite-generator-holdout'].value = '1';
        fields['suite-generator-training'].value = '4';
        fit = _suiteFitScenarioTrainingCount();
        assert.equal(fit.ok, true);
        assert.equal(fields['suite-generator-training'].value, '1');

        context = {start_date: '2026-08-01', end_date: '2026-08-30', exchanges: ['binance']};
        fit = _suiteFitScenarioTrainingCount();
        assert.equal(fit.ok, false);
        assert.equal(fields['suite-generator-training'].value, '0');
        assert.match(fit.message, /does not fit a training window/);
        """
    )
    _run_node(script)


def test_scenario_template_switch_updates_automatic_field_modes_immediately() -> None:
    """Only Sweep keeps stride and training readonly after an in-place template switch."""

    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        const holdout = {style: {display: ''}};
        const stride = {value: '30', readOnly: false};
        const training = {value: '4', readOnly: false};
        const fields = {
          'suite-generator-template': {value: 'sweep_cycles'},
          'suite-generator-window': {value: '90'},
          'suite-generator-stride': stride,
          'suite-generator-training': training,
          'suite-generator-holdout': {value: '1'},
          'suite-generator-holdout-wrap': holdout,
          'suite-generator-cooldown': {value: '7'},
          'suite-generator-exchange-mode': {value: 'inherit'}
        };
        const sweepFields = [{style: {display: 'none'}}];
        global.document = {
          getElementById: id => fields[id] || null,
          querySelectorAll: () => sweepFields
        };
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteState.getScenarioContext = () => ({start_date: '2025-01-01', end_date: '2026-12-31'});

        _suiteUpdateGeneratorFields('sweep_cycles');
        assert.equal(stride.readOnly, true);
        assert.equal(training.readOnly, true);
        assert.equal(sweepFields[0].style.display, '');

        fields['suite-generator-template'].value = 'rolling_windows';
        _suiteUpdateGeneratorFields('rolling_windows');
        assert.equal(stride.readOnly, false);
        assert.equal(training.readOnly, false);
        assert.equal(holdout.style.display, 'none');
        assert.equal(sweepFields[0].style.display, 'none');
        """
    )
    _run_node(script)


def test_scenario_generator_generate_uses_current_base_dates() -> None:
    """Generate must fit current dates and display the returned windows in one action."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        const fields = {
          'suite-generator-template': {value: 'sweep_cycles'},
          'suite-generator-window': {value: '90'},
          'suite-generator-stride': {value: '90'},
          'suite-generator-training': {value: '3'},
          'suite-generator-holdout': {value: '1'},
          'suite-generator-exchange-mode': {value: 'inherit'},
          'suite-generator-multiplier': {value: '2'},
          'suite-generator-balance': {value: '1000'},
          'suite-generator-refill': {value: '0'},
          'suite-generator-cooldown': {value: '0'}
        };
        global.document = {getElementById: id => fields[id] || null};
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        let context = {start_date: '2025-01-01', end_date: '2025-12-31', exchanges: ['binance'], starting_balance: 1000};
        let renders = 0;
        global.toast = () => {};
        _suiteRender = () => { renders += 1; };
        _suiteState.getScenarioContext = () => context;
        _suiteState.scenarioPreview = {training_scenarios: [{label: 'stale'}]};
        _suiteState.scenarioRequestId = 4;

        context = {start_date: '2025-04-01', end_date: '2025-12-31', exchanges: ['doge-exchange'], starting_balance: 500};
        const preview = {training_scenarios: [{label:'new'}]};
        apiFetch = async (url, request) => {
          const payload = JSON.parse(request.body);
          assert.equal(payload.start_date, '2025-04-01');
          assert.equal(payload.training_windows, 2);
          assert.equal(payload.starting_balance, 500);
          return preview;
        };
        _suitePreviewScenarioTemplate();
        setImmediate(() => {

        assert.equal(fields['suite-generator-training'].value, '2');
        context.starting_balance = 750;
        assert.equal(_suiteCaptureScenarioGeneratorDraft().starting_balance, 750);
        assert.equal(_suiteState.scenarioGeneratorDraft.training_windows, 2);
        assert.equal(_suiteState.scenarioGeneratorDraft.starting_balance, 500);
        assert.equal(_suiteState.scenarioPreview, preview);
        assert.ok(_suiteState.scenarioPreviewContext.includes('2025-04-01'));
        assert.equal(_suiteState.scenarioRequestId, 5);
        assert.equal(renders, 1);
        });
        """
    )
    _run_node(script)


def test_sweep_generator_repairs_missing_or_invalid_template_specific_defaults() -> None:
    """Switching from another template must not submit empty Sweep fields as numeric zero."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        global.esc = value => String(value == null ? '' : value);
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteState.getScenarioContext = () => ({
          start_date: '2024-12-31',
          end_date: '2026-08-30',
          exchanges: ['hyperliquid'],
          starting_balance: 100000
        });
        _suiteState.scenarioGeneratorDraft = {
          template: 'sweep_cycles',
          window_days: 90,
          stride_days: 90,
          training_windows: 6,
          holdout_windows: 0,
          exchange_mode: 'inherit',
          balance_multiplier: 0,
          starting_balance: 0
        };

        const html = _suiteRenderScenarioGenerator();

        assert.match(html, /id="suite-generator-multiplier"[^>]*value="2"/);
        assert.ok(!html.includes('id="suite-generator-balance"'));
        """
    )
    _run_node(script)


def test_suite_render_preserves_open_expander_while_disabled() -> None:
    """Preview and Recalculate renders must not collapse a manually opened generator."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        const container = {innerHTML: ''};
        const existing = {classList: {contains: name => name === 'open'}};
        global.document = {
          getElementById: id => id === 'suite' ? container : (id === 'exp-suite' ? existing : null)
        };
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteState.containerId = 'suite';
        _suiteState.enabled = false;
        _suiteState.expanded = false;
        _suiteRender();
        assert.equal(_suiteState.expanded, true);
        assert.match(container.innerHTML, /class="expander open" id="exp-suite"/);
        """
    )
    _run_node(script)



def test_pb8_suite_aggregate_renders_median_and_std_without_changing_pb7() -> None:
    """The shared reducer UI must display every PB8 method while PB7 stays compatible."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        global.esc = value => String(value);
        _suiteState.aggregateMetrics = ['gain_strategy_eq'];
        _suiteState.aggregate = {default: 'median', gain_strategy_eq: 'std'};
        _suiteState.preserveMarketIdentifiers = true;
        const pb8 = _suiteRenderAggregate();
        assert.match(pb8, /value="median" selected>median/);
        assert.match(pb8, /value="std" selected>std/);

        _suiteState.preserveMarketIdentifiers = false;
        const pb7 = _suiteRenderAggregate();
        assert.doesNotMatch(pb7, /value="median"/);
        assert.doesNotMatch(pb7, /value="std"/);
        """
    )
    _run_node(script)


def _page_function(page: str, name: str) -> str:
    """Extract one top-level function declaration from the inline page script."""
    marker = f"function {name}("
    start = page.index(marker)
    if page[max(0, start - 6) : start] == "async ":
        start -= 6
    candidates = [
        position
        for token in ("\nfunction ", "\nasync function ")
        if (position := page.find(token, start + len(marker))) >= 0
    ]
    end = min(candidates) if candidates else len(page)
    return page[start:end].rstrip()


def _run_node(script: str) -> None:
    """Run one isolated Node contract and surface its assertion output."""
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_v7_and_v8_use_one_optimize_template() -> None:
    """Optimize generations must share the existing PB7 template and its complete panel set."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    api = (ROOT / "api" / "optimize_v7.py").read_text(encoding="utf-8")
    api_v8 = (ROOT / "api" / "optimize_v8.py").read_text(encoding="utf-8")
    shared = (ROOT / 'api' / 'optimize_engine.py').read_text(encoding='utf-8')

    assert '"frontend" / "v7_optimize.html"' in api
    assert 'OptimizeEngine()' in api_v8
    assert "'frontend' / 'v7_optimize.html'" in shared
    assert "'%%OPTIMIZE_VERSION%%': self.profile.text('v8')" in shared
    assert "'%%OPTIMIZE_NAV_CURRENT%%': self.profile.text('v8_optimize')" in shared
    assert not (ROOT / "frontend" / "v8_optimize.html").exists()
    assert '/app/js/optimize_editor_adapter.js?v=23' in page
    assert "PBGuiOptimizeEditorAdapter.create(OPTIMIZE_VERSION" in page
    assert 'backtestVersion: BACKTEST_VERSION' in page
    for panel in ("panel-configs", "panel-queue", "panel-results", "panel-paretos"):
        assert f'id="{panel}"' in page
    for feature in ("suite-container", "opted-raw-json", "buildOptimizeEditorHtml", "collectEditorConfig"):
        assert feature in page


def test_pb8_editor_refreshes_an_ai_saved_open_config() -> None:
    """An approved AI save should reload the matching config already open in the editor."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "pbgui:ai-action-completed" in page
    assert "result.action !== 'save' && result.action !== 'save_and_queue'" in page
    assert "Reloaded the config saved by PBGui AI." in page
    assert "var previousName = state.editingConfig" in page
    assert "state.editingConfig !== previousName" in page
    assert "Opened the new config saved by PBGui AI." in page
    assert "result.action === 'queue_backtests'" in page


def test_pb8_gpu_backend_and_typed_settings_are_preserved() -> None:
    """GPU must be explicit, capability-aware, and own its nested runtime settings."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "optimize_editor_adapter.js").read_text(encoding="utf-8")

    assert "return !!normalized;" in page
    assert "optimize_backend_contract" in page
    assert "backendContract: source.backend_contract" in adapter
    assert "unavailable on this host" in page
    assert "Editor preview and Save remain available; Queue and Start are blocked" in page
    assert "disabled: unavailable" not in page
    assert 'id="optimize-gpu-section"' in page
    for field in (
        "opted-gpu-auto-lean",
        "opted-gpu-population-size",
        "opted-gpu-batch-size",
        "opted-gpu-max-dispatch-bars",
        "opted-gpu-halving-enabled",
        "opted-gpu-halving-fractions",
    ):
        assert field in page
    assert "collectOptimizeGpuSettings(optimize, strict);" in page
    assert "optimizeGpuAutoPlaceholder('population_size')" in page
    assert "optimizeGpuAutoPlaceholder('batch_size')" in page
    assert "optimizeGpuAutoPlaceholder('max_dispatch_candidate_bars')" in page
    assert "effective_defaults" in page
    assert "GPU population is owned by optimize.gpu.population_size" in page
    assert "options = options.filter(metricAvailableForCurrentBackend);" in page


def test_pb8_gpu_editor_uses_the_standard_eight_column_responsive_grid() -> None:
    """GPU settings should follow the editor's 8x1, 4x2, and 2x4 responsive grid."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    section = page.split("id=\"optimize-gpu-section\"", 1)[1].split("id=\"optimize-pymoo-section\"", 1)[0]

    for heading in (
        "Population &amp; dispatch",
        "Exact validation &amp; checkpointing",
        "Drift safety",
        "Optional search method (not GPU sizing)",
    ):
        assert heading in section
    assert "justify-content:space-between" not in section
    assert section.count("form-row cols-8") == 5
    assert section.count("gpu-desktop-headings") == 2
    assert section.count("gpu-mobile-heading") == 4
    assert "gpu-settings-grid" not in section
    assert "fieldNumber2('opted-gpu-max-dispatch-bars', 'max_dispatch_candidate_bars'" in section
    assert ".cols-8 { grid-template-columns: repeat(8, minmax(0, 1fr)); }" in page
    assert "@media (max-width: 1400px)" in page
    assert ".cols-8 { grid-template-columns: repeat(4, minmax(0, 1fr)); }" in page
    assert "@media (max-width: 700px)" in page
    assert ".cols-8 { grid-template-columns: repeat(2, minmax(0, 1fr)); }" in page
    for field in (
        "opted-gpu-population-size",
        "opted-gpu-batch-size",
        "opted-gpu-max-dispatch-bars",
        "opted-gpu-exact-workers",
        "opted-gpu-max-pending-exact",
        "opted-gpu-validate-generation",
        "opted-gpu-checkpoint-seconds",
        "opted-gpu-drift-probes",
        "opted-gpu-drift-window",
        "opted-gpu-drift-min-samples",
        "opted-gpu-drift-halt",
        "opted-gpu-halving-fractions",
        "opted-gpu-halving-survival",
        "opted-gpu-halving-min-survivors",
    ):
        call = section.split("'" + field + "'", 1)[1].split("\n", 1)[0]
        assert call.rstrip().endswith((", 1)", ", 1, 'Auto')")) or ", 1, optimizeGpuAutoPlaceholder(" in call



def test_optional_staged_history_controls_do_not_look_like_vast_gpu_sizing() -> None:
    """Only local, enabled staged-history search should expose its three parameters."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function = _page_function(page, "updateOptimizeGpuHalvingFields")
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const nodes = Object.fromEntries([
          'opted-gpu-halving-heading', 'opted-gpu-halving-mobile-heading',
          'opted-gpu-halving-switch', 'opted-gpu-halving-fields',
          'opted-gpu-halving-cloud-note'
        ].map(id => [id, {{style: {{display: ''}}}}]));
        nodes['opted-gpu-halving-enabled'] = {{checked: false}};
        nodes['opted-execution'] = {{value: 'vast'}};
        const el = id => nodes[id] || null;
        {function}
        updateOptimizeGpuHalvingFields();
        assert.equal(nodes['opted-gpu-halving-switch'].style.display, 'none');
        assert.equal(nodes['opted-gpu-halving-fields'].style.display, 'none');
        nodes['opted-execution'].value = 'local';
        updateOptimizeGpuHalvingFields();
        assert.equal(nodes['opted-gpu-halving-switch'].style.display, '');
        assert.equal(nodes['opted-gpu-halving-fields'].style.display, 'none');
        nodes['opted-gpu-halving-enabled'].checked = true;
        updateOptimizeGpuHalvingFields();
        assert.equal(nodes['opted-gpu-halving-fields'].style.display, 'contents');
        nodes['opted-execution'].value = 'vast';
        updateOptimizeGpuHalvingFields();
        assert.equal(nodes['opted-gpu-halving-fields'].style.display, 'none');
        assert.equal(nodes['opted-gpu-halving-cloud-note'].style.display, '');
    """))
    assert "if (halving.enabled) {\n    halving.history_fractions" in page

def test_pb8_gpu_dashboard_uses_exact_budget_and_log_activity() -> None:
    """GPU progress should use exact validations and the API log section."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "progress.exact_evaluations" in page
    assert "progress.target_exact_evaluations" in page
    assert "progress.proxy_evaluations" in page
    assert "progress.exact_inflight" in page
    assert "el('optlog-activity').textContent = log.last_line" in page
    assert "el('optlog-error').textContent = log.last_error" in page
    assert "buildBacktestMainPageUrl({ panel: 'queue' })" in page


@pytest.mark.parametrize('native', [False, True])
def test_shared_cloud_progress_uses_native_completed_units(native) -> None:
    """Execute the production label builder for both native and legacy GPU counters."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    renderer = _page_function(page, 'renderOptimizeLogDashboard')
    start = renderer.index('var progress =')
    label = renderer[start:renderer.index("el('optlog-updated-label')", start)]
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const nodes = {{}};
        const el = id => nodes[id] || (nodes[id] = {{style:{{}}}});
        const status = {{runtime:{{backend:'gpu'}},progress:{{exact_evaluations:256,
            target_exact_evaluations:1000000,proxy_evaluations:4000,percent:.0256,
            counter_kind:{repr('pb9_candidates' if native else 'proxy_exact')}}}}};
        {label}
        assert.match(nodes['optlog-progress-label'].textContent, /256/);
        assert.equal(nodes['optlog-progress-label'].textContent.includes('completed candidates'), {str(native).lower()});
        assert.equal(nodes['optlog-progress-label'].textContent.includes(' proxy'), {str(not native).lower()});
    """))


def test_pb8_pareto_page_applies_typed_ai_selection_actions() -> None:
    """The AI may select exact visible Pareto candidates without executing arbitrary script."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "pbgui:ai-ui-action" in page
    assert "action.type !== 'optimize.select_paretos'" in page
    assert "state.selectedParetos.add(pathsByName.get(name))" in page
    assert "event.preventDefault()" in page


def test_pareto_backtests_keep_the_scenario_selected_for_each_candidate() -> None:
    """Suite selections made on different scenario views must not become an exchange matrix."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in ("syncSelectedParetoScenarios", "applyParetoBacktestScenario")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const state = {{
          selectedParetos: new Set(['/a.json']),
          selectedParetoScenarios: new Map(),
          paretoScenario: 'bybit'
        }};
        function deepClone(value) {{ return JSON.parse(JSON.stringify(value)); }}
        {functions}
        syncSelectedParetoScenarios();
        state.paretoScenario = 'hyperliquid';
        state.selectedParetos.add('/b.json');
        syncSelectedParetoScenarios();
        assert.deepEqual(Array.from(state.selectedParetoScenarios), [
          ['/a.json', 'bybit'], ['/b.json', 'hyperliquid']
        ]);

        const original = {{backtest: {{
          exchanges: ['binance', 'bybit', 'hyperliquid'], suite_enabled: true,
          scenarios: [
            {{label: 'binance', exchanges: ['binance']}},
            {{label: 'bybit', exchanges: ['bybit'], starting_balance: 2000}},
            {{label: 'hyperliquid', exchanges: ['hyperliquid']}}
          ]
        }}}};
        const prepared = applyParetoBacktestScenario(original, 'bybit');
        assert.deepEqual(prepared.backtest.exchanges, ['bybit']);
        assert.deepEqual(prepared.backtest.scenarios, [
          {{label: 'bybit', exchanges: ['bybit'], starting_balance: 2000}}
        ]);
        assert.equal(original.backtest.scenarios.length, 3);
        """
    )
    _run_node(script)


def test_optimize_page_registers_existing_queue_log_function_as_page_action() -> None:
    """The generic page action should resolve a selected item and reuse its log viewer."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "window.PBGUI_AI_PAGE_ACTIONS" in page
    assert "id: 'show_log'" in page
    assert "entity_kind: 'optimizer_queue_item'" in page
    assert "openLogPanel(queueItem.filename, queueItem.name || queueItem.filename)" in page
    assert "item.status === 'running' || item.status === 'optimizing'" in page


def test_optimize_log_waits_for_first_evaluation_when_target_is_known() -> None:
    """A configured iteration target must not format a missing evaluation count."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    renderer = _page_function(page, "renderOptimizeLogDashboard")

    assert "if (progress.target_iters != null && progress.eval != null)" in renderer
    assert "progress.eval == null ? 'Waiting for evaluations...'" in renderer
    assert "counting history " in renderer
    assert "progress.estimated ? '≥ ' : ''" in renderer


def test_adapter_preserves_v7_and_round_trips_nested_v8_paths() -> None:
    """The adapter must leave PB7 flat values alone and map PB8 nested bot and bound paths."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        global.window = {};
        eval(fs.readFileSync('frontend/js/optimize_editor_adapter.js', 'utf8'));

        const v7 = window.PBGuiOptimizeEditorAdapter.create('%%OPTIMIZE_VERSION%%', {
          apiBase: 'https://example.test/api/optimize-v7',
          wsBase: 'wss://example.test'
        });
        const v7Side = { n_positions: 4, total_wallet_exposure_limit: 1.5, hsl_enabled: true };
        assert.equal(v7.version, 'v7');
        assert.equal(v7.getBotValue(v7Side, 'n_positions', 0), 4);
        v7.setBotValue(v7Side, 'n_positions', 5);
        assert.equal(v7Side.n_positions, 5);
        assert.equal(v7Side.risk, undefined);
        assert.deepEqual(v7.getBounds({ bounds: { long_n_positions: [1, 10, 1] } }), { long_n_positions: [1, 10, 1] });
        assert.equal(v7.queueLogFile('job'), 'optimizes/job.log');
        assert.equal(v7.websocketPath, '/api/optimize-v7/ws/opt7');

        const v8 = window.PBGuiOptimizeEditorAdapter.create('v8', {
          backtestVersion: 'v8',
          apiBase: 'https://example.test/api/optimize-v8',
          wsBase: 'wss://example.test',
          navSubtitle: 'PBv8 OPTIMIZE',
          navCurrent: 'v8_optimize'
        });
        const v8Side = { risk: { n_positions: 7, total_wallet_exposure_limit: 2 }, hsl: { enabled: true } };
        assert.equal(v8.getBotValue(v8Side, 'n_positions', 0), 7);
        v8.setBotValue(v8Side, 'total_wallet_exposure_limit', 2.5);
        assert.equal(v8Side.risk.total_wallet_exposure_limit, 2.5);
        assert.equal(v8.getBotHslValue(v8Side, 'enabled', false), true);
        assert.equal(v8.hslRuntimeOverrideKey('long', 'enabled'), 'bot.long.hsl.enabled');

        const optimize = { bounds: {
          long: { risk: { n_positions: [1, 10, 1] }, strategy: { ema_anchor: { offset: [0, 0.1, 0.001] } } },
          short: { risk: { total_wallet_exposure_limit: [0, 2, 0.1] } }
        } };
        const flat = v8.getBounds(optimize);
        assert.deepEqual(flat['long.risk.n_positions'], [1, 10, 1]);
        assert.deepEqual(flat['long.strategy.ema_anchor.offset'], [0, 0.1, 0.001]);
        assert.equal(v8.boundGroup('long.strategy.ema_anchor.offset'), 'long');
        assert.equal(v8.boundSuffix('long.strategy.ema_anchor.offset'), 'strategy.ema_anchor.offset');
        assert.deepEqual(v8.boundMetaKeys('long.risk.n_positions'), [
          'long.risk.n_positions', 'risk.n_positions', 'risk_n_positions', 'n_positions'
        ]);
        assert.deepEqual(v8.boundMetaKeys('long.strategy.ema_anchor.entry.initial_ema_dist'), [
          'long.strategy.ema_anchor.entry.initial_ema_dist',
          'strategy.ema_anchor.entry.initial_ema_dist',
          'strategy_ema_anchor_entry_initial_ema_dist',
          'entry_initial_ema_dist',
          'initial_ema_dist'
        ]);
        const saved = {};
        v8.setBounds(saved, flat);
        assert.deepEqual(saved.bounds, optimize.bounds);
        assert.equal(v8.queueLogFile('job'), 'optimizes_v8/job.log');
        assert.equal(v8.websocketPath, '/api/optimize-v8/ws/opt8');
        assert.equal(v8.backtestApiBase(), 'https://example.test/api/backtest-v8');
        assert.equal(v8.metadataApiBase(), 'https://example.test/api/v8');
        assert.equal(v8.canonicalFixedParam('long.strategy.*'), 'bot.long.strategy.*');
        for (const side of ['long','short']) {
          for (const weight of ['volume','ema_readiness','volatility','unilateralness']) {
            assert.equal(v8.canonicalFixedParam(side+'.forager.score_weights_'+weight),'bot.'+side+'.forager.score_weights.'+weight);
            assert.equal(v8.canonicalFixedParam('bot.'+side+'.forager.score_weights_'+weight),'bot.'+side+'.forager.score_weights.'+weight);
          }
        }
        assert.equal(v8.canonicalFixedParam('long.forager.volume_ema_span_1m'),'bot.long.forager.volume_ema_span_1m');
        assert.equal(v8.canonicalFixedParam('bot.long.strategy.*'), 'bot.long.strategy.*');

        const metadata = v8.normalizeMetadata({
          strategies: ['trailing_martingale', 'ema_anchor'],
          active_bounds: {
            trailing_martingale: {long: {strategy: {trailing_martingale: {entry: {threshold: [1, 2, 0.1]}}}}},
            ema_anchor: {long: {strategy: {ema_anchor: {entry: {offset: [3, 4, 0.1]}}}}}
          },
          strategy_defaults: {long: {ema_anchor: {entry: {offset: 3}}}},
          bounds: {long: {risk: {n_positions: [4, 12, 1]}}},
          runtime_overrides: [{key: 'future.runtime.option', type: 'json', defaultValue: {enabled: true}}],
          optimize_defaults: {}
        });
        assert.deepEqual(metadata.strategyBounds.ema_anchor['long.strategy.ema_anchor.entry.offset'], [3, 4, 0.1]);
        assert.equal(metadata.strategyDefaults.long.ema_anchor.entry.offset, 3);
        assert.deepEqual(metadata.hslSignalModes, ['coin', 'pside', 'unified']);
        assert.deepEqual(metadata.runtimeOverrides.map(field => field.key), [
          'bot.long.hsl.restart_after_red_policy',
          'bot.short.hsl.restart_after_red_policy',
          'bot.hsl.restart_after_red_policy',
          'bot.long.hsl.enabled',
          'bot.short.hsl.enabled',
          'future.runtime.option'
        ]);
        const runtimeMetadata = v8.normalizeMetadata({template: {
          bot: {
            long: {hsl: {enabled: false, no_restart_drawdown_threshold: 0.9}},
            short: {hsl: {enabled: true, no_restart_drawdown_threshold: 0.8}}
          },
          optimize: {fixed_runtime_overrides: {
            'bot.long.hsl.restart_after_red_policy': 'always',
            'bot.short.hsl.restart_after_red_policy': 'threshold'
          }}
        }});
        assert.deepEqual(runtimeMetadata.runtimeOverrides.map(field => field.key), [
          'bot.long.hsl.restart_after_red_policy',
          'bot.short.hsl.restart_after_red_policy',
          'bot.hsl.restart_after_red_policy',
          'bot.long.hsl.enabled',
          'bot.long.hsl.no_restart_drawdown_threshold',
          'bot.short.hsl.enabled',
          'bot.short.hsl.no_restart_drawdown_threshold'
        ]);
        const longPolicy = runtimeMetadata.runtimeOverrides.find(field => field.key === 'bot.long.hsl.restart_after_red_policy');
        assert.equal(longPolicy.label, 'Long HSL restart after RED');
        assert.deepEqual(longPolicy.choices, ['always', 'never']);
        assert.equal(longPolicy.storage, 'bot_hsl');
        assert.equal(longPolicy.botKey, 'restart_after_red_policy');
        const shortEnabled = runtimeMetadata.runtimeOverrides.find(field => field.key === 'bot.short.hsl.enabled');
        assert.equal(shortEnabled.defaultValue, true);
        assert.equal(shortEnabled.storage, 'bot_hsl');
        assert.equal(shortEnabled.botKey, 'enabled');
        const shortThreshold = runtimeMetadata.runtimeOverrides.find(field => field.key === 'bot.short.hsl.no_restart_drawdown_threshold');
        assert.equal(shortThreshold.storage, 'bot_hsl');
        assert.equal(shortThreshold.botKey, 'no_restart_drawdown_threshold');
        assert.equal(metadata.boundsMeta, null);
        assert.deepEqual(v8.normalizeMetadata({bounds_meta: {n_positions: [0, 100, 1, 1, 0]}}).boundsMeta, {
          n_positions: [0, 100, 1, 1, 0]
        });

        const cfg = {
          optimize: { seed: 123 },
          pbgui: { optimize_runtime: {
            mode: 'fresh', fine_tune_params: ['long.risk'], polish_percentage: 0.25,
            polish_bounds_mode: 'override-tunable'
          } }
        };
        const html = v8.versionRunSettingsHtml(cfg, String);
        assert.match(html, /opted-rng-seed/);
        assert.match(html, /value="123"/);
        assert.match(html, /polish_percentage \\(%\\)/);
        assert.match(html, /value="25"/);
        const fields = {
          'opted-rng-seed': { value: '99' },
          'opted-fine-tune-params': { value: 'long.risk, short.strategy' },
          'opted-polish-pct': { value: '20' },
          'opted-polish-bounds-mode': { value: 'override-all' }
        };
        v8.collectVersionRunSettings(cfg, (id) => fields[id], true);
        assert.equal(cfg.optimize.seed, 99);
        assert.deepEqual(cfg.pbgui.optimize_runtime, {
          mode: 'fresh',
          fine_tune_params: ['long.risk', 'short.strategy'],
          polish_percentage: 0.2,
          polish_bounds_mode: 'override-all'
        });
        assert.equal(
          v8.resumeQueueRequest('queue-id', '/managed/result').path,
          '/queue/queue-id/resume-checkpoint'
        );
        assert.equal(v8.resultResumeRequest('resume-name', '/managed/result').path, '/results/resume');
        assert.deepEqual(v8.resultCapabilities({
          has_pareto: true, resumable: false, has_config: true, supports_3d: false, supports_dash: true
        }), {
          hasPareto: true, resumable: false, hasConfig: true, supports3d: false, supportsDash: true
        });
        """
    )
    completed = run_javascript(["-e", script], cwd=ROOT, text=True, capture_output=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_pb8_run_controls_and_exact_resume_are_version_routed() -> None:
    """PB8 RNG/fine-tune/polish controls and checkpoint resume must remain distinct actions."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "optimize_editor_adapter.js").read_text(encoding="utf-8")

    for control in ("opted-rng-seed", "opted-fine-tune-params", "opted-polish-pct", "opted-polish-bounds-mode"):
        assert control in adapter
    assert "versionRunSettingsHtml(cfg, escapeHtml)" in page
    assert "collectVersionRunSettings(cfg, el, strict)" in page
    assert "continueOptimizeFromResult" in page
    assert "resumeOptimizeResult" in page
    assert "resultResumeRequest" in page
    assert "'/resume-checkpoint'" in adapter
    assert "JSON.stringify({ source: resultPath })" in adapter
    assert "optimize_runtime" in adapter
    assert "polish_percentage" in adapter
    assert "capabilities.resumable" in page
    assert "btn-resume-result" in page


def test_pb8_metadata_failure_shows_persistent_update_warning() -> None:
    """An unavailable PB8 runtime must remain visible without aborting page initialization."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _page_function(page, name)
        for name in ("setPb8RuntimeWarning", "handlePb8RuntimeUnavailable", "loadSettings")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const window = {{setTimeout, clearTimeout}};
        function syncQueueSettingsModalFields() {{}}
        const detail = {{textContent: ''}};
        const classes = new Set();
        const document = {{
          body: {{classList: {{toggle(name, active) {{ if (active) classes.add(name); else classes.delete(name); }}}}}}
        }};
        const optimizeEditorAdapter = {{isV8: true, metadataPath: '/metadata'}};
        const state = {{settingsLoadSeq: 0, settingsPushSeq: 0, navigationSeq: 0, settings: {{}}}};
        function el(id) {{ return id === 'pb8-runtime-warning-detail' ? detail : null; }}
        async function apiFetch() {{ const error = new Error('Run Update PB8.'); error.status = 503; throw error; }}
        {functions}
        loadSettings().then(() => {{
          assert.equal(detail.textContent, 'Run Update PB8.');
          assert.equal(classes.has('pb8-runtime-warning-visible'), true);
        }}).catch(error => {{ console.error(error); finishTest(1); }});
        """
    )

    assert 'id="pb8-runtime-warning"' in page
    assert "PB8 update required" in page
    assert 'href="/api/vps-manager/main_page"' in page
    _run_node(script)


@pytest.mark.parametrize('version', ['v8', 'v9'])
def test_initial_configs_load_does_not_wait_for_settings_metadata(version) -> None:
    """PB8/PB9 rows arrive before slower metadata/settings requests even start."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    init_function = _page_function(page, "init").split("\n\ninit().catch", 1)[0]
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let resolveSettings;
        let resolveConfigs;
        let calls = [];
        const el = () => ({{hidden: true}});
        const optimizeEditorAdapter = {{isV8: true, configureUi() {{}}}};
        const state = {{initialLoadPending: true, panel: 'configs'}};
        const location = {{hash: ''}};
        const window = {{location: {{href: 'https://example.test/api/optimize-{version}/main_page'}}}};
        const PANEL_META = {{}};
        function restoreConfigNavigation() {{}}
        function attachEventHandlers() {{}}
        function initSelections() {{}}
        function initSidebarResize() {{}}
        function initPlotModalWindow() {{}}
        function initOptimizeOhlcvPreflightController() {{}}
        function setPanel() {{}}
        function connectWS() {{}}
        function loadSettings() {{ calls.push('settings'); return new Promise(resolve => {{ resolveSettings = resolve; }}); }}
        function loadOptimizeMetadata() {{ calls.push('metadata'); return Promise.resolve(); }}
        function loadConfigs() {{ calls.push('configs'); return new Promise(resolve => {{ resolveConfigs = resolve; }}); }}
        function loadQueue() {{ calls.push('queue'); return Promise.resolve(); }}
        function loadResults() {{ calls.push('results'); return Promise.resolve(); }}
        function handleMigrationDraft() {{ calls.push('migration-draft'); return Promise.resolve(); }}
        function handleIncomingDraft() {{ calls.push('draft'); return Promise.resolve(); }}
        function handleOpenConfigParam() {{ calls.push('open'); return Promise.resolve(); }}
        {init_function}
        (async () => {{
          const pending = init();
          await new Promise(resolve => setImmediate(resolve));
          assert.deepEqual(calls, ['configs']);
          resolveConfigs();
          await new Promise(resolve => setImmediate(resolve));
          assert.deepEqual(calls, ['configs', 'metadata', 'settings', 'queue', 'results']);
          resolveSettings();
          await pending;
          assert.deepEqual(calls, ['configs', 'metadata', 'settings', 'queue', 'results', 'draft', 'open']);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )

    assert "?include_result_summary=false" in page
    _run_node(script)


def test_migration_preview_hides_config_list_while_metadata_loads() -> None:
    """The destination page should show a preview loader instead of flashing the Configs list."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function = _page_function(page, "showMigrationDraftLoadingState")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const nodes = {{
          'configs-editor': {{style: {{}}, innerHTML: ''}},
          'configs-toolbar': {{style: {{}}}},
          'configs-list-wrap': {{style: {{}}}},
          'sidebar-inner': {{style: {{}}}},
          'sidebar-editor': {{style: {{}}}}
        }};
        function el(id) {{ return nodes[id] || null; }}
        {function}
        showMigrationDraftLoadingState();
        assert.equal(nodes['configs-toolbar'].style.display, 'none');
        assert.equal(nodes['configs-list-wrap'].style.display, 'none');
        assert.equal(nodes['configs-editor'].style.display, 'block');
        assert.match(nodes['configs-editor'].innerHTML, /Loading converted PB8 Optimize preview/);
        assert.equal(nodes['sidebar-inner'].style.display, 'none');
        """
    )

    _run_node(script)


def test_pb8_queue_settings_keep_the_complete_shared_controls() -> None:
    """PB8 must expose the same autostart CPU and market-data settings as PB7."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "optimize_editor_adapter.js").read_text(encoding="utf-8")

    for control in ("settings-cpu-value", "settings-cpu-override", "settings-use-pbgui-market-data"):
        assert f'id="{control}"' in page
        assert control not in adapter.split("configureUi: function", 1)[1]
    assert "await persistQueueSettings({ cpu: cpu, autostart: autostart, cpu_override: cpuOverride, use_pbgui_market_data: usePbguiMarketData })" in page


def test_queue_cpu_can_be_edited_before_override_is_enabled() -> None:
    """A validated CPU remains editable without changing its persisted baseline."""
    from test_optimizer_polling_frontend import _settings_harness

    _run_node(_settings_harness() + r'''
(async()=>{
  const pending=loadSettings(); requests[0].resolve(saved()); await pending;
  assert.equal(nodes['settings-cpu-value'].disabled,false);
  assert.match(nodes['settings-cpu-effective'].textContent,/saved override: 8 CPU/);
  adjustQueueSettingsCpu(1);
  assert.equal(nodes['settings-cpu-value'].value,'9');
  assert.equal(state.settings.cpu,8); assert.equal(state.settingsDirtyFields.cpu,true);
})().catch(fail);
''')


def test_saving_a_queue_opened_config_refreshes_that_queue_snapshot() -> None:
    """Explicit queue editing must persist the saved config back into that queue snapshot."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _page_function(page, name)
        for name in ("loadOptimizeEditor", "openQueueConfigEditor", "refreshOpenedQueueSnapshot")
    )
    save_source = _page_function(page, "saveEditor")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const requests = [];
        const state = {{editorQueueFilename: '', editorReturnPanel: 'configs'}};
        async function apiFetch(path, options) {{
          requests.push({{path, options}});
          return path.endsWith('/config')
            ? {{name: 'queued-config', config: {{optimize: {{n_cpus: 1}}}}}}
            : {{ok: true}};
        }}
        function openEditorWithConfig(data, name, sourceName) {{
          assert.equal(data.config.optimize.n_cpus, 1);
          assert.equal(name, 'queued-config');
          assert.equal(sourceName, 'queued-config');
        }}
        function updateOptimizeEditorUrl() {{}}
        function queueConfigChoiceCandidates() {{ return []; }}

        {functions}

        (async () => {{
          await openQueueConfigEditor('queue-job');
          assert.equal(state.editorQueueFilename, 'queue-job');
          assert.equal(state.editorReturnPanel, 'queue');
          await refreshOpenedQueueSnapshot(state.editorQueueFilename, 'queued-config');
          assert.equal(requests[1].path, '/queue/queue-job/repair-config');
          assert.equal(requests[1].options.method, 'POST');
          assert.deepEqual(JSON.parse(requests[1].options.body), {{name: 'queued-config'}});
        }})().catch((error) => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)
    assert "var queueFilename = state.editorQueueFilename;" in save_source
    assert "if (!(optimizeEditorAdapter.isV8 && isNewName))" in save_source
    assert "await refreshOpenedQueueSnapshot(queueFilename, name);" in save_source


def test_v8_save_and_queue_with_new_name_does_not_rebind_opened_job() -> None:
    """Renaming a queue-opened PB8 config creates a new job and leaves the old job immutable."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    save_source = _page_function(page, "setOptimizeEditorSaving") + _page_function(page, "saveEditor")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const requests = [];
        const state = {{
          editorQueueFilename: 'job-030',
          editorSourceName: 'HYPE_trailing_030',
          selectedConfigs: new Set()
        }};
            const optimizeEditorAdapter = {{isV8: true}};
            const el = () => null;
            const handleError = error => {{ throw error; }};
        function updateOptimizeEditorUrl() {{}}
        function editorVisible() {{ return true; }}
        function ensureRawJsonValidForSave() {{ return true; }}
        function ensureStructuredJsonFieldsValidForSave() {{ return true; }}
        function cancelOptimizeEditorSync() {{}}
        async function reconcileOptimizeEditorSync() {{}}
        function collectEditorConfig() {{ return {{name: 'HYPE_trailing_035', config: {{optimize: {{n_cpus: 4}}}}}}; }}
        function setPageEditorStatus() {{}}
        function closeEditor() {{}}
        function toast() {{}}
        async function loadConfigs() {{}}
        async function loadQueue() {{}}
        function setPanel() {{}}
        async function refreshOpenedQueueSnapshot(filename, name) {{
          requests.push({{path: '/queue/' + filename + '/repair-config', name}});
        }}
        async function apiFetch(path, options) {{ requests.push({{path, options}}); return {{ok: true}}; }}

        {save_source}

        (async () => {{
          await saveEditor(true);
          assert.deepEqual(requests.map(item => item.path), [
            '/configs/HYPE_trailing_035',
            '/queue'
          ]);
          assert.deepEqual(JSON.parse(requests[1].options.body), {{name: 'HYPE_trailing_035'}});
        }})().catch((error) => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_home_returns_queue_opened_editor_to_queue() -> None:
    """Home and Save close a queue-opened editor back to its originating panel."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    close_source = _page_function(page, "closeEditor")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const nodes = {{
          'configs-editor': {{style: {{display: 'block'}}, innerHTML: 'editor'}},
          'configs-toolbar': {{style: {{display: 'none'}}}},
          'configs-list-wrap': {{style: {{display: 'none'}}}},
          'sidebar-inner': {{style: {{display: 'none'}}}},
          'sidebar-editor': {{style: {{display: ''}}}}
        }};
        const state = {{
          editingConfig: 'queued-config',
          editorSourceName: 'queued-config',
          editorQueueFilename: 'queue-job',
          editorReturnPanel: 'queue',
          editorDraftName: 'queued-config',
          editorBackendHint: '',
          editorLastConfig: {{}}
        }};
        let selectedPanel = '';
        let dragStopped = false;
        const window = {{PBGuiEditorShared: {{clearFixedValidationStatus() {{}}}}}};
        const _optOhlcvPreflightController = null;
        function updateOptimizeEditorUrl() {{}}
        function editorVisible() {{ return true; }}
        function stopOptimizeBoundRangeIntentDrag() {{ dragStopped = true; }}
        function el(id) {{ return nodes[id]; }}
        function resetOptimizeEditorUiState() {{}}
        function setOptBotParamStatus() {{}}
        function setPanel(panel) {{ selectedPanel = panel; }}

        {close_source}

        closeEditor();
        assert.equal(dragStopped, true);
        assert.equal(selectedPanel, 'queue');
        assert.equal(state.editorQueueFilename, '');
        assert.equal(state.editorReturnPanel, 'configs');
        assert.equal(nodes['configs-editor'].style.display, 'none');
        """
    )
    _run_node(script)


def test_results_paretos_logs_and_handoffs_use_adapter_routes() -> None:
    """Version-owned artifacts and handoffs must not be sent through hard-coded PB7 routes."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    for contract in (
        "optimizeEditorAdapter.resultsPath",
        "optimizeEditorAdapter.resultConfigPath",
        "optimizeEditorAdapter.resultDeletePath",
        "optimizeEditorAdapter.paretosPath",
        "optimizeEditorAdapter.paretoFilePath",
        "optimizeEditorAdapter.paretoSeedBundlePath",
        "optimizeEditorAdapter.queueLogFile",
        "optimizeEditorAdapter.websocketPath",
        "optimizeEditorAdapter.backtestApiBase()",
        "optimizeEditorAdapter.archiveApiBase()",
    ):
        assert contract in page
    assert "API_BASE.replace('/optimize-v7'" not in page
    assert "WS_BASE + '/api/optimize-v7/ws/opt7'" not in page
    assert "'optimizes/' + filename" not in page
    assert "params.set('optimize_version', optimizeEditorAdapter.version)" in page


def test_pb8_optimize_archive_export_and_import_use_the_shared_service() -> None:
    """PB8 exposes existing archive controls and sends its version to the PB7-owned service."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "optimize_editor_adapter.js").read_text(encoding="utf-8")

    assert "supportsArchive: true" in adapter
    assert "return apiBase.replace(/\\/optimize-v[789]$/, '/backtest-v7')" in adapter
    assert "'btn-archive-selected'" not in adapter.split("configureUi: function", 1)[1]
    assert "'/optimize-configs?version=' + encodeURIComponent(optimizeEditorAdapter.version)" in page
    assert "optimize_version: optimizeEditorAdapter.version" in page


def test_pb8_metadata_drives_bounds_limits_and_runtime_options() -> None:
    """PB8 editor options must be loaded from runtime metadata instead of copied PB7 defaults."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    adapter = (ROOT / "frontend" / "js" / "optimize_editor_adapter.js").read_text(encoding="utf-8")

    assert "metadataPath: isV8 ? '/metadata' : ''" in adapter
    assert "Promise.all([loadSettings(), metadataPromise])" in page
    assert "metadata.optimizeDefaults" in page
    assert "metadata.limitsMeta" in page
    assert "metadata.boundsMeta" in page
    assert "metadata.runtimeOverrides" in page
    assert "metadata.strategies" in page
    assert "metadata.strategyBounds" in page
    assert "metadata.strategyDefaults" in page
    assert "opted-strategy-kind" in page
    assert "changeOptimizeStrategyKind(this.value)" in page
    assert "state.optimizeStrategyBoundsCache" in page
    assert "getOptimizeStrategyBotDefault" in page
    assert "data-pb8-enable-override" in adapter
    assert "supportsParetoExplorer: true" in adapter
    assert "supportsBacktestHandoff: true" in adapter
    assert "optimizeEditorAdapter.getBounds(optimize)" in page
    assert "optimizeEditorAdapter.setBounds(optimize, collectedBounds)" in page
    assert "version: optimizeEditorAdapter.version" in page
    assert "var maxPendingInput = el('opted-max-pending-starting-evals')" in page


def test_pb8_runtime_metadata_preserves_hsl_enable_controls() -> None:
    """Runtime-provided overrides must extend rather than remove required HSL switches."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    load_metadata = "\n\n".join(
        _page_function(page, name) for name in ("applyOptimizeMetadata", "loadOptimizeMetadata")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{
          metadataPath: '/metadata',
          isV8: true,
          normalizeMetadata: value => ({{runtimeOverrides: [
            {{key: 'bot.long.hsl.enabled', side: 'long', type: 'boolean'}},
            {{key: 'bot.short.hsl.enabled', side: 'short', type: 'boolean'}},
            ...value.runtimeOverrides
          ]}})
        }};
        const state = {{settings: {{}}}};
        const OPT_BOUNDS_META = {{}};
        let OPT_FIXED_RUNTIME_OVERRIDE_FIELDS = [];
        const apiFetch = async () => ({{runtimeOverrides: [
          {{key: 'bot.long.hsl.restart_after_red_policy', type: 'string', defaultValue: 'always'}},
          {{key: 'bot.short.hsl.restart_after_red_policy', type: 'string', defaultValue: 'always'}}
        ]}});
        const normalizeLimitsMeta = value => value;
        const deepClone = value => JSON.parse(JSON.stringify(value));
        const setPb8RuntimeWarning = () => {{}};
        {load_metadata}
        (async () => {{
          await loadOptimizeMetadata();
          assert.deepEqual(OPT_FIXED_RUNTIME_OVERRIDE_FIELDS.map(field => field.key), [
            'bot.long.hsl.enabled',
            'bot.short.hsl.enabled',
            'bot.long.hsl.restart_after_red_policy',
            'bot.short.hsl.restart_after_red_policy'
          ]);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_pb8_runtime_overrides_render_by_side_with_policy_selects() -> None:
    """PB8 Long/Short overrides must stay separated and enums must use selects."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "Runtime overrides long" in page
    assert "Runtime overrides short" in page
    assert "field.choices" in _page_function(page, "renderOptimizeRuntimeOverridesEditor")
    assert "groups[side === 'long' || side === 'short' ? side : 'other']" in page


def test_pb8_hsl_controls_write_bot_config_and_not_runtime_overrides() -> None:
    """PB8 HSL values must survive the editor roundtrip at their PB8 schema paths."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _page_function(page, name)
        for name in (
            "normalizeOptimizeRuntimeOverrideMap",
            "normalizeOptimizeRuntimeOverrideBooleanValue",
            "parseOptimizeRuntimeOverrideValue",
            "normalizeOptimizeRuntimeOverrideInputText",
            "setOptimizeBotHslField",
            "toggleOptimizeRuntimeOverrideCheckbox",
            "updateOptimizeRuntimeOverrideValue",
            "updateOptimizeRuntimeOverrideRawValue",
            "collectOptimizeRuntimeOverrides",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const fields = [
          {{key: 'bot.long.hsl.enabled', side: 'long', storage: 'bot_hsl', botKey: 'enabled', type: 'boolean'}},
          {{key: 'bot.long.hsl.no_restart_drawdown_threshold', side: 'long', storage: 'bot_hsl', botKey: 'no_restart_drawdown_threshold', type: 'number'}},
          {{key: 'bot.long.hsl.restart_after_red_policy', side: 'long', storage: 'bot_hsl', botKey: 'restart_after_red_policy', type: 'string'}}
        ];
        const textarea = {{
          value: JSON.stringify({{hsl: {{enabled: false, no_restart_drawdown_threshold: 1}}}}),
          dispatchEvent: () => {{}}
        }};
        const state = {{runtimeOverrideValues: {{'bot.long.hsl.restart_after_red_policy': 'always'}}}};
        const OPT_FIXED_RUNTIME_OVERRIDE_FIELDS = fields;
        const optimizeEditorAdapter = {{
          isV8: true, activeHslPath: () => true,
          setBotHslValue: (root, key, value) => {{ root.hsl ||= {{}}; root.hsl[key] = value; }}
        }};
        const el = id => id === 'opted-bot-long' ? textarea : null;
        const getOptimizeRuntimeOverrideFieldMeta = key => fields.find(field => field.key === key);
        const renderOptimizeBoundsEditor = () => {{}};
        const scheduleStructuredEditorSync = () => {{}};
        const autoResizeTa = () => {{}};
        const cloneJsonValue = value => value === undefined ? undefined : JSON.parse(JSON.stringify(value));
        global.Event = class Event {{ constructor(type) {{ this.type = type; }} }};
        {functions}

        toggleOptimizeRuntimeOverrideCheckbox('bot.long.hsl.enabled', true);
        updateOptimizeRuntimeOverrideValue('bot.long.hsl.no_restart_drawdown_threshold', '0.75', null);
        updateOptimizeRuntimeOverrideRawValue('bot.long.hsl.restart_after_red_policy', 'never');
        const bot = JSON.parse(textarea.value);
        assert.equal(bot.hsl.restart_after_red_policy, 'never');
        assert.equal(bot.hsl.enabled, true);
        assert.equal(bot.hsl.no_restart_drawdown_threshold, 0.75);
        assert.deepEqual(collectOptimizeRuntimeOverrides({{fallbackValue: {{}}}}), {{}});
        """
    )
    _run_node(script)


def test_pb8_default_bounds_do_not_limit_slider_minima() -> None:
    """PB8 default search ranges must not replace wider parameter slider ranges."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _page_function(page, name)
        for name in (
            "countOptimizeDecimals",
            "getOptimizeStepFromDecimals",
            "getOptimizeRoundToSignificantDigits",
            "getOptimizeBoundPrecisionFromStep",
            "getOptimizeBoundMeta",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const fs = testSources;
        global.window = {{}};
        eval(fs.readFileSync('frontend/js/optimize_editor_adapter.js', 'utf8'));
        const optimizeEditorAdapter = window.PBGuiOptimizeEditorAdapter.create('v8', {{}});
        const OPT_BOUNDS_META = {{
          n_positions: [0, 100, 1, 1, 0],
          entry_initial_ema_dist: [-1, 1, 0.0001, 0.00001, 4],
          hsl_red_threshold: [0.001, 1, 0.001, 0.00001, 3]
        }};
        function el() {{ return null; }}
        function getOptimizeBoundSuffix(key) {{ return optimizeEditorAdapter.boundSuffix(key); }}
        function getOptimizeBoundRequiredMin() {{ return null; }}
        function getOptimizeBoundRequiredMax() {{ return null; }}

        {functions}

        const positions = getOptimizeBoundMeta('long.risk.n_positions', 4, 12, 1);
        assert.equal(positions.min, 0);
        assert.equal(positions.max, 100);
        assert.equal(positions.sliderStep, 1);
        assert.ok(1 >= positions.min && 1 <= positions.max);

        const strategy = getOptimizeBoundMeta(
          'long.strategy.trailing_martingale.entry.initial_ema_dist', -0.1, 0.1, 0.001
        );
        assert.equal(strategy.min, -1);
        assert.equal(strategy.max, 1);

        const hsl = getOptimizeBoundMeta('short.hsl.red_threshold', 0.01, 0.15, 0.001);
        assert.equal(hsl.min, 0.001);
        assert.equal(hsl.max, 1);
        """
    )
    _run_node(script)
    assert "if (maxPendingInput)" in page
    assert "el('opted-max-pending-starting-evals').value =" not in page


def test_pb9_catalog_bounds_use_native_limits_and_allow_wider_manual_ranges() -> None:
    """Every native bound respects its own domain, not PB8 or suggested slider caps."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    metadata = json.loads((ROOT / 'tests/fixtures/pb9_optimize_metadata.json').read_text())
    functions = '\n'.join(_page_function(page, name) for name in (
        'getOptimizeBoundRequiredMin', 'getOptimizeBoundRequiredMax',
        'countOptimizeDecimals', 'getOptimizeStepFromDecimals',
        'getOptimizeRoundToSignificantDigits', 'getOptimizeBoundPrecisionFromStep',
        'getOptimizeBoundMeta', 'formatOptimizeBoundValue',
        'optimizeBoundNumbersMatch',
        'normalizeOptimizeBoundChipInput', 'limitOptimizeBoundChipInputDecimals',
        'snapOptimizeBoundValueToStep', 'isOptimizeBoundValueAllowed', 'applyOptimizeBoundChipEdit',
        'updateOptimizeBoundSlider', 'constrainOptimizeBoundEntry',
    ))
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const window = {{}};
        eval(testSources.readFileSync('frontend/js/optimize_editor_adapter.js', 'utf8'));
        const optimizeEditorAdapter = window.PBGuiOptimizeEditorAdapter.create('v9');
        const metadata = {json.dumps(metadata)};
        optimizeEditorAdapter.normalizeMetadata(metadata);
        const OPT_BOUNDS_META = {{threshold_ratio:[0,0.5,0.01],max_positions:[1,100,1]}};
        const state = {{optimizeBounds:[]}};
        let optimizeBoundChipEdit = null;
        let cancelled = false;
        function el() {{return null;}}
        function getOptimizeBoundSuffix(key) {{return optimizeEditorAdapter.boundSuffix(key);}}
        function cancelOptimizeBoundChipEdit() {{cancelled=true;optimizeBoundChipEdit=null;}}
        function refreshOptimizeBoundRow() {{}}
        function scheduleStructuredEditorSync() {{}}
        {functions}
        let checked=0;
        for (const key of Object.keys(metadata.bound_catalog)) {{
            const field=optimizeEditorAdapter.boundField(key);
            assert.ok(field, key);
            const domain=field.domain || {{}};
            assert.equal(getOptimizeBoundRequiredMin(key), Number.isFinite(domain.minimum) ? domain.minimum : null);
            assert.equal(getOptimizeBoundRequiredMax(key), Number.isFinite(domain.maximum) ? domain.maximum : null);
            const range=metadata.bound_catalog[key] || [1,2];
            const meta=getOptimizeBoundMeta(key,range[0],range[1],range[2]);
            if (Number.isFinite(domain.minimum)) assert.ok(meta.min >= domain.minimum,key);
            if (Number.isFinite(domain.maximum)) assert.ok(meta.max <= domain.maximum,key);
            const low=Number.isFinite(domain.minimum) ? Math.max(range[0],domain.minimum) : range[0];
            const high=Number.isFinite(domain.maximum) ? Math.min(range[1],domain.maximum) : range[1];
            const entry={{key,meta,lowValue:low,highValue:Math.max(low,high),stepValue:0}};
            state.optimizeBounds=[entry];
            // A finite candidate beyond both the default and displayed range.
            const wider=Math.ceil(Math.max(meta.max,entry.highValue))+17;
            cancelled=false;
            optimizeBoundChipEdit={{key,field:'high'}};
            applyOptimizeBoundChipEdit(key,'high',String(wider));
            if (Number.isFinite(domain.maximum) && wider>domain.maximum) {{
                assert.equal(cancelled,true,key);
                assert.equal(entry.highValue,Math.max(low,high),key);
            }} else {{
                assert.equal(cancelled,false,key);
                assert.equal(entry.highValue,wider,key);
            }}
            // Invalid finite/exclusive domain endpoints never change the value.
            const before=entry.highValue;
            for (const invalid of ['NaN','Infinity', ...(Number.isFinite(domain.minimum) ? [String(domain.minimum-1)] : []),
                ...(domain.exclusive_minimum ? [String(domain.minimum)] : []),
                ...(domain.exclusive_maximum ? [String(domain.maximum)] : []),
                ...(field.types.includes('integer') ? ['2.5'] : [])]) {{
                cancelled=false;
                optimizeBoundChipEdit={{key,field:'high'}};
                applyOptimizeBoundChipEdit(key,'high',invalid);
                assert.equal(cancelled,true,key+' '+invalid);
                assert.equal(entry.highValue,before,key);
                updateOptimizeBoundSlider(key,'high',invalid);
                assert.equal(entry.highValue,before,key+' slider '+invalid);
            }}
            checked++;
        }}
        assert.equal(checked,183);
        // Catalog objects returned to the page do not expose mutable shared state.
        const key='global.risk.total_wallet_exposure_limit_ratio';
        optimizeEditorAdapter.boundField(key).domain.maximum=1.5;
        assert.equal(optimizeEditorAdapter.boundField(key).domain.maximum,null);
    """))


def test_pb8_invalid_optimize_endpoints_are_clamped_even_with_runtime_metadata() -> None:
    """Imported PB8 metadata and manually entered extremes stay inside valid ranges."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n\n".join(_page_function(page, name) for name in (
        "isOptimizeHslRedThresholdBound", "getOptimizeHslRedThresholdRequiredMin",
        "getOptimizeBoundRequiredMin", "getOptimizeBoundRequiredMax",
        "countOptimizeDecimals", "getOptimizeStepFromDecimals",
        "getOptimizeRoundToSignificantDigits", "getOptimizeBoundPrecisionFromStep",
        "getOptimizeBoundMeta", "formatOptimizeBoundValue",
        "optimizeBoundNumbersMatch", "constrainOptimizeBoundEntry",
    ))
    script = textwrap.dedent(f"""
        const assert = browserAssert;
        const fs = testSources;
        global.window = {{}};
        eval(fs.readFileSync('frontend/js/optimize_editor_adapter.js', 'utf8'));
        const optimizeEditorAdapter = window.PBGuiOptimizeEditorAdapter.create('v8', {{}});
        const OPT_HSL_RED_THRESHOLD_MIN = 0.001;
        const OPT_BOUNDS_META = {{
          n_positions:[0,100,1,1,0], unstuck_ema_dist:[-1,1,0.001,0.00001,3],
          hsl_red_threshold:[0,1,0.01,0.01,2], volume_ema_span_1m:[0,100,1,1,0]
        }};
        function el() {{ return null; }}
        function getOptimizeBoundGroup(key) {{ return optimizeEditorAdapter.boundGroup(key); }}
        function getOptimizeBoundSuffix(key) {{ return optimizeEditorAdapter.boundSuffix(key); }}
        function isOptimizeHslEnabledForSide() {{ return true; }}
        {functions}
        function checked(key, low, high) {{
          const entry={{key,lowValue:low,highValue:high,stepValue:0,lowText:String(low),highText:String(high)}};
          constrainOptimizeBoundEntry(entry);
          return entry;
        }}
        assert.equal(checked('long.risk.unstuck_ema_dist',-1,0).lowValue,-0.99);
        assert.equal(checked('short.risk.unstuck_ema_dist',0,1).highValue,0.99);
        assert.equal(checked('long.risk.n_positions',0,10).lowValue,1);
        assert.equal(checked('long.forager.volume_ema_span_1m',0,20).lowValue,1);
        assert.equal(checked('long.hsl.red_threshold',0,1).lowValue,0.001);
        assert.equal(checked('long.hsl.red_threshold',0,1).highValue,0.999);
        assert.equal(checked('long.hsl.red_threshold',0,1).highText,'0.999');
    """)
    _run_node(script)


def test_pb7_imported_position_bounds_require_positive_counts() -> None:
    """Legacy flat PB7 zero-position bounds are constrained on editor load."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n\n".join(_page_function(page, name) for name in (
        "getOptimizeBoundRequiredMin", "getOptimizeBoundRequiredMax",
    ))
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{isV8:false}};
        const getOptimizeBoundSuffix = key => key.replace(/^(long|short)_/, '');
        const getOptimizeBoundGroup = key => key.startsWith('long_') ? 'long' : 'short';
        const getOptimizeHslRedThresholdRequiredMin = () => null;
        const isOptimizeHslRedThresholdBound = () => false;
        {functions}
        assert.equal(getOptimizeBoundRequiredMin('long_n_positions'),1);
        assert.equal(getOptimizeBoundRequiredMin('long_unstuck_ema_dist'),-0.99);
        assert.equal(getOptimizeBoundRequiredMax('short_unstuck_ema_dist'),0.99);
    """))


def test_pb8_forager_ema_span_sliders_require_positive_values() -> None:
    """PB8 Forager EMA spans use Fixed for exclusion instead of a zero range."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n\n".join(
        _page_function(page, name)
        for name in (
            "isOptimizeHslRedThresholdBound",
            "getOptimizeHslRedThresholdRequiredMin",
            "getOptimizeBoundRequiredMin",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{isV8: true}};
        const OPT_HSL_RED_THRESHOLD_MIN = 0.000001;
        function getOptimizeBoundGroup() {{ return 'long'; }}
        function getOptimizeBoundSuffix(key) {{ return String(key).replace(/^long\\./, ''); }}
        function isOptimizeHslEnabledForSide() {{ return false; }}
        {functions}
        assert.equal(getOptimizeBoundRequiredMin('long.forager.volume_ema_span_1m'), 1);
        assert.equal(getOptimizeBoundRequiredMin('long.forager.volatility_ema_span_1m'), 1);
        assert.equal(getOptimizeBoundRequiredMin('long.forager.volume_drop_pct'), null);
        """
    )
    _run_node(script)


def test_cookie_auth_and_v7_migration_are_available_from_the_shared_page() -> None:
    """PB8 uses its HttpOnly cookie and PB7 exposes official Optimize migration."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    api_v7 = (ROOT / "api" / "optimize_v7.py").read_text(encoding="utf-8")

    assert "%%TOKEN%%" not in page
    assert "Authorization" not in page
    assert "credentials: 'same-origin'" in page
    assert "cfg-migrate-v8" in page
    assert "pareto-migrate-v8" in page
    assert "migrateOptimizeConfigToV8" in page
    assert "migrateParetoConfigToV8" in page
    assert "migration_draft_id=" in page
    assert "async function handleMigrationDraft(draftPromise)" in page
    assert "await handleMigrationDraft(migrationDraftPromise);" in page
    assert "showMigrationDraftLoadingState(true);" in page
    assert "showMigrationDraftLoadingState(false);" in page
    assert "applyOptimizeMetadata(draft.optimize_metadata);" in page
    assert "migration_report: state.editorMigrationReport" in page
    assert "Loaded unsaved V7 → V8 Optimize preview" in page
    assert "showOptimizeMigrationReviewWarnings" not in page
    assert "V8 conversion review recommended" not in page
    assert "/api/optimize-v8/migrate-v7" in page
    assert "authFetch(BASE_PREFIX + '/api/optimize-v8/migrate-v7'" in page
    assert "window.location.href = BASE_PREFIX + '/api/optimize-v8/main_page" in page
    assert "render_page_urls(request, html, \"/api/optimize-v7\")" in api_v7

    optimize_migration = _page_function(page, "migrateOptimizeConfigToV8")
    pareto_migration = _page_function(page, "migrateParetoConfigToV8")
    assert "open_config=" not in optimize_migration
    assert "open_config=" not in pareto_migration


def test_optimize_migration_error_is_compact_and_actionable() -> None:
    """Migration failures must not dump the complete official report into a dialog."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    show_error = _page_function(page, "showOptimizeMigrationError")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let dialog = null;
        const window = {{}};
        window.PBGuiDialogs = {{}};
        window.PBGuiDialogs.alert = async function(options) {{ dialog = options; }};
        {show_error}
        (async () => {{
          await showOptimizeMigrationError({{
            message: 'Migration requires manual review',
            detail: {{report: {{
              manual_review_fields: ['optimize.example'],
              dropped_unsupported_fields: ['bot.long.legacy'],
              moved_fields: Array.from({{length: 300}}, (_, index) => 'moved.' + index),
              behavior_change_warnings: ['Review changed optimizer behavior.']
            }}}}
          }});
          assert.match(dialog.detail, /optimize\\.example/);
          assert.match(dialog.detail, /bot\\.long\\.legacy/);
          assert.match(dialog.detail, /Review changed optimizer behavior/);
          assert.doesNotMatch(dialog.detail, /moved\\.299/);
          assert.ok(dialog.detail.length < 1000);
        }})().catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_plot_modal_is_movable_and_resizable() -> None:
    """Pareto Dash and plot windows expose standard drag and eight-direction resize controls."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    for direction in ("n", "s", "w", "e", "nw", "ne", "sw", "se"):
        assert f'class="pnr pnr-{direction}" data-dir="{direction}"' in page
    assert "function initPlotModalWindow()" in page
    assert "initPlotModalWindow();" in page
    assert "frame.style.pointerEvents = 'none'" in page
    assert "header.addEventListener('mousedown'" in page


def test_multi_strategy_dom_switching_and_save_preserve_every_custom_block() -> None:
    """Two real DOM-style switches must retain every loaded long/short strategy block and bound."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "normalizeOptimizeEnableOverrides",
            "optimizeOverrideRequiredStrategy",
            "filterOptimizeEnableOverridesForStrategy",
            "getOptimizeTpGridDirection",
            "syncOptimizeOverrideStrategyCompatibility",
            "normalizeOptimizeFixedParamKeys",
            "getOptimizeStrategyOptions",
            "getOptimizeStrategyBotDefault",
            "getOptimizeStrategyFromPath",
            "initializeOptimizeStrategyState",
            "getOptimizeStrategyBoundsView",
            "getOptimizeStrategyFixedView",
            "cacheOptimizeStrategyState",
            "collectAllOptimizeStrategyBounds",
            "collectAllOptimizeStrategyFixed",
            "changeOptimizeStrategyKind",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        function deepClone(value) {{ return JSON.parse(JSON.stringify(value == null ? {{}} : value)); }}
        function prettyJson(value) {{ return JSON.stringify(value, null, 2); }}
        function scheduleStructuredEditorSync() {{}}
        const attrs = {{'data-current-strategy': 'alpha'}};
        const nodes = {{
          'opted-strategy-kind': {{value: 'alpha', getAttribute: (key) => attrs[key], setAttribute: (key, value) => {{ attrs[key] = value; }}}},
          'opted-bot-long': {{value: ''}},
          'opted-bot-short': {{value: ''}}
        }};
        function el(id) {{ return nodes[id] || null; }}
        let currentBounds = {{}};
        function collectOptimizeBounds() {{ return deepClone(currentBounds); }}
        function setOptimizeBoundsData(bounds, fixed, runtime) {{
          currentBounds = deepClone(bounds);
          state.optimizeFixedParams = fixed.slice();
          state.runtimeOverrideValues = runtime;
        }}
        const optimizeEditorAdapter = {{
          isV8: true,
          getBounds: (optimize) => deepClone(optimize.bounds || {{}}),
          canonicalFixedParam: (value) => /^(long|short)(\\.|$)/.test(value) ? 'bot.' + value : value
        }};
        const state = {{
          settings: {{strategies: ['alpha', 'beta', 'gamma'], strategy_bounds: {{}}, strategy_defaults: {{long: {{}}, short: {{}}}}}},
          optimizeStrategyBoundsCache: {{}}, optimizeStrategyFixedCache: {{}},
          optimizeSharedBoundsCache: {{}}, optimizeSharedFixedCache: [],
          optimizeStrategyBotCache: {{long: {{}}, short: {{}}}}, runtimeOverrideValues: {{}}, optimizeFixedParams: []
        }};
        {functions}
        const config = {{
          live: {{strategy_kind: 'alpha'}},
          bot: {{
            long: {{risk: {{n_positions: 3}}, strategy: {{alpha: {{custom: 1}}, beta: {{custom: 2}}, gamma: {{custom: 3}}}}}},
            short: {{risk: {{n_positions: 2}}, strategy: {{alpha: {{custom: 4}}, beta: {{custom: 5}}, gamma: {{custom: 6}}}}}}
          }},
          optimize: {{
            bounds: {{
              'long.risk.n_positions': [1, 5],
              'long.strategy.alpha.custom': [1, 2],
              'long.strategy.beta.custom': [2, 3],
              'long.strategy.gamma.custom': [3, 4],
              'short.strategy.alpha.custom': [4, 5],
              'short.strategy.beta.custom': [5, 6],
              'short.strategy.gamma.custom': [6, 7]
            }},
            fixed_params: ['long.strategy.alpha.custom', 'bot.long.strategy.alpha.custom', 'short.strategy.*']
          }}
        }};
        state.editorLastConfig = deepClone(config);
        nodes['opted-bot-long'].value = prettyJson(config.bot.long);
        nodes['opted-bot-short'].value = prettyJson(config.bot.short);
        initializeOptimizeStrategyState(config);
        currentBounds = getOptimizeStrategyBoundsView('alpha');
        state.optimizeFixedParams = getOptimizeStrategyFixedView('alpha');
        let longBot = JSON.parse(nodes['opted-bot-long'].value);
        longBot.strategy.alpha.custom = 11;
        nodes['opted-bot-long'].value = prettyJson(longBot);
        changeOptimizeStrategyKind('beta');
        longBot = JSON.parse(nodes['opted-bot-long'].value);
        longBot.strategy.beta.custom = 22;
        nodes['opted-bot-long'].value = prettyJson(longBot);
        currentBounds['long.strategy.beta.custom'] = [20, 23];
        changeOptimizeStrategyKind('gamma');
        longBot = JSON.parse(nodes['opted-bot-long'].value);
        longBot.strategy.gamma.custom = 33;
        nodes['opted-bot-long'].value = prettyJson(longBot);
        const saved = {{
          bot: {{long: JSON.parse(nodes['opted-bot-long'].value), short: JSON.parse(nodes['opted-bot-short'].value)}},
          optimize: {{
            bounds: collectAllOptimizeStrategyBounds('gamma'),
            fixed_params: collectAllOptimizeStrategyFixed('gamma')
          }}
        }};
        assert.deepEqual(saved.bot.long.strategy, {{alpha: {{custom: 11}}, beta: {{custom: 22}}, gamma: {{custom: 33}}}});
        assert.deepEqual(saved.bot.short.strategy, {{alpha: {{custom: 4}}, beta: {{custom: 5}}, gamma: {{custom: 6}}}});
        assert.deepEqual(saved.optimize.bounds['long.strategy.alpha.custom'], [1, 2]);
        assert.deepEqual(saved.optimize.bounds['long.strategy.beta.custom'], [20, 23]);
        assert.deepEqual(saved.optimize.bounds['short.strategy.gamma.custom'], [6, 7]);
        assert.deepEqual(saved.optimize.fixed_params.sort(), ['bot.long.strategy.alpha.custom', 'bot.short.strategy.*']);
        """
    )
    _run_node(script)


def test_seed_runtime_unknown_overrides_and_pymoo_auto_execute_page_logic() -> None:
    """Seed state, future overrides, canonical selectors, and PB8 pymoo auto values execute losslessly."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    names = (
        "normalizeOptimizeSeedMode",
        "getOptimizeSeedState",
        "applyOptimizeSeedConfig",
        "normalizeOptimizeRuntimeOverrideMap",
        "normalizeOptimizeRuntimeOverrideBooleanValue",
        "parseOptimizeRuntimeOverrideValue",
        "collectOptimizeRuntimeOverrides",
        "normalizeOptimizePymooPopulationMode",
        "resolveOptimizePymooRequestedPopulationSize",
        "optimizeBackendUsesPymooSettings",
        "shouldPreserveOptimizePymooAutoPopulation",
        "formatOptimizePymooPopulationAutoLabel",
        "optimizeReferenceDirectionCount",
        "resolveOptimizePymooAutoRefDirPartitions",
    )
    functions = "\n".join(_page_function(page, name) for name in names)
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        function deepClone(value) {{ return JSON.parse(JSON.stringify(value == null ? {{}} : value)); }}
        function cloneJsonValue(value) {{ return value === undefined ? undefined : deepClone(value); }}
        function ensureObjectSection(root, key) {{ if (!root[key] || typeof root[key] !== 'object') root[key] = {{}}; return root[key]; }}
        function normalizeOptimizePositiveInteger(value) {{ const parsed = Number(value); return Number.isFinite(parsed) ? Math.max(1, Math.round(parsed)) : null; }}
        function normalizeOptimizeBackendValue(value) {{ return String(value || '').toLowerCase(); }}
        const optimizeEditorAdapter = {{isV8: true, activeHslPath: () => true}};
        const OPTIMIZE_PB8_NSGA2_AUTO_POPULATION = 250;
        const OPTIMIZE_NSGA3_AUTO_REF_DIR_BUDGET = 500;
        const OPT_FIXED_RUNTIME_OVERRIDE_FIELDS = [{{key: 'known', type: 'number'}}];
        const state = {{runtimeOverrideValues: {{known: '7', future: {{nested: true}}}}}};
        {functions}
        const stale = {{pbgui: {{optimize_runtime: {{mode: 'checkpoint_resume', source: '/old/checkpoint'}}, optimize_seed_mode: 'path', optimize_seed_path: '/stale'}}}};
        assert.deepEqual(getOptimizeSeedState(stale), {{mode: 'none', path: ''}});
        applyOptimizeSeedConfig(stale, 'none', '');
        assert.equal(stale.pbgui.optimize_runtime.mode, 'fresh');
        assert.equal(stale.pbgui.optimize_runtime.source, '');
        applyOptimizeSeedConfig(stale, 'self', '');
        assert.deepEqual(stale.pbgui.optimize_runtime, {{mode: 'pareto_seed', source: '__self__'}});
        applyOptimizeSeedConfig(stale, 'path', '/managed/pareto');
        assert.deepEqual(stale.pbgui.optimize_runtime, {{mode: 'pareto_seed', source: '/managed/pareto'}});
        assert.deepEqual(collectOptimizeRuntimeOverrides({{fallbackValue: {{future: {{nested: true}}, untouched: 9}}}}), {{
          future: {{nested: true}}, untouched: 9, known: 7
        }});
        assert.equal(resolveOptimizePymooRequestedPopulationSize('auto', 999), null);
        assert.equal(shouldPreserveOptimizePymooAutoPopulation('pymoo', 'nsga2', 'auto'), true);
        assert.equal(formatOptimizePymooPopulationAutoLabel({{showPymoo: true, effectiveAlgorithm: 'nsga2'}}), 'auto (250 PB8 native NSGA-II default)');
        const partitions = resolveOptimizePymooAutoRefDirPartitions(4, null);
        assert.ok(optimizeReferenceDirectionCount(4, partitions) <= 500);
        assert.ok(optimizeReferenceDirectionCount(4, partitions + 1) > 500);
        """
    )
    _run_node(script)


def test_request_generations_reject_stale_http_without_discarding_results_after_navigation() -> None:
    """Late HTTP responses stay isolated while panel navigation cannot discard a valid Results load."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(_page_function(page, name) for name in ("queueSettingsFields", "validateQueueSettings", "loadSettings", "loadQueue", "loadResults"))
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const window = {{setTimeout, clearTimeout}};
        const deferred = [];
        function apiFetch(path) {{ return new Promise((resolve) => deferred.push({{path, resolve}})); }}
        function el() {{ return {{classList: {{contains: () => false}}}}; }}
        function syncQueueSettingsModalFields() {{}}
        function updateMetaCounts() {{}}
        function renderQueue() {{}}
        function renderResults() {{}}
        function handleError(error) {{ throw error; }}
        function restoreSelectedOptimizeResultWhenReady() {{ return Promise.resolve(false); }}
        const optimizeEditorAdapter = {{resultsPath: '/results'}};
        const state = {{
          settings: {{strategy_bounds: {{custom: true}}, runtime_options: {{future: true}}}},
          settingsPushVersions: {{}}, settingsDirtyFields: {{}}, settingsWrittenFields: {{}},
          queue: [{{filename: 'ws'}}], results: [], settingsLoadSeq: 0, settingsPushSeq: 0,
          queueLoadSeq: 0, queuePushSeq: 0, resultsLoadSeq: 0, resultsLoading: false, navigationSeq: 0
        }};
        {functions}
        (async () => {{
          const settingsLoad = loadSettings();
           state.navigationSeq += 1;
           deferred[0].resolve({{cpu: 8, cpu_max:16, host_cpu_count:16, autostart:false, cpu_override:false, use_pbgui_market_data:false}});
           await settingsLoad;
           assert.equal(state.settings.cpu, 8);
           assert.deepEqual(state.settings.strategy_bounds, {{custom: true}});
           const pushedSettings = loadSettings();
           state.settingsPushSeq += 1;
           state.settingsPushVersions.cpu = 1;
           state.settings.cpu = 6;
           deferred[1].resolve({{
             cpu: 2, autostart:false, cpu_override:false, use_pbgui_market_data:false,
             cpu_max: 16,
             host_cpu_count: 16,
             optimize_defaults: {{n_cpus: 16}}
           }});
           await pushedSettings;
           assert.equal(state.settings.cpu, 6);
           assert.equal(state.settings.cpu_max, 16);
           assert.equal(state.settings.host_cpu_count, 16);
           assert.deepEqual(state.settings.optimize_defaults, {{n_cpus: 16}});
           const staleQueue = loadQueue();
           state.queuePushSeq += 1;
           state.queue = [{{filename: 'new-ws'}}];
           deferred[2].resolve({{items: [{{filename: 'old-http'}}]}});
           await staleQueue;
           assert.equal(state.queue[0].filename, 'new-ws');
           const oldResults = loadResults();
           const newResults = loadResults();
           deferred[4].resolve({{results: [{{path: 'new'}}]}});
           await newResults;
           deferred[3].resolve({{results: [{{path: 'old'}}]}});
           await oldResults;
           assert.equal(state.results[0].path, 'new');
           const navigated = loadResults();
            state.navigationSeq += 1;
            deferred[5].resolve({{results: [{{path: 'stale-navigation'}}]}});
            await navigated;
            assert.equal(state.results[0].path, 'stale-navigation');
            assert.equal(state.resultsLoading, false);
        }})().catch((error) => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_results_show_loading_feedback_without_hiding_cached_rows() -> None:
    """Cold loads show progress while refreshes keep the last confirmed result rows visible."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "Loading optimize results..." in page
    assert "Scanning compact result metadata. Large optimizer histories remain lazy." in page
    assert "filteredResults.length + ' result sets · Refreshing...'" in page
    assert "state.resultsLoading = true;" in _page_function(page, "loadResults")


def test_switching_result_sets_clears_stale_paretos_before_loading() -> None:
    """Selecting another optimize result must clear old Pareto rows before its request completes."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in ("clearParetoSelection", "loadParetos")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const deferred = [];
        function apiFetch(path) {{ return new Promise((resolve) => deferred.push({{path, resolve}})); }}
        function normalizeParetoStatistic(value) {{ return value || 'mean'; }}
        function restoreParetoSelection() {{}}
        function clearParetoMeta() {{ state.paretoMode = 'none'; }}
        function applyParetoMeta(meta) {{ state.paretoMode = meta.mode || 'unknown'; }}
        function persistSelectedOptimizeResult() {{}}
        const renders = [];
        function renderParetos() {{ renders.push(state.paretos.map((item) => item.path)); }}
        const optimizeEditorAdapter = {{paretosPath: (query) => '/paretos?' + query}};
        const state = {{
          paretoLoadSeq: 0,
          paretoMode: 'normal',
          paretoScenario: 'Aggregated',
          paretoStatistic: 'mean',
          paretoMetricReloadTimer: null,
          paretoMetricColumnsLoaded: true,
          paretoMetricColumns: [],
          selectedResultPath: '/old',
          selectedResultName: 'old',
          paretos: [{{path: '/old/pareto.json'}}],
          selectedParetos: new Set(['/old/pareto.json']),
          selectedParetoScenarios: new Map([['/old/pareto.json', 'Aggregated']])
        }};
        {functions}
        (async () => {{
          const firstLoad = loadParetos('/new-a', 'new-a');
          assert.deepEqual(state.paretos, []);
          assert.equal(state.selectedParetos.size, 0);
          assert.deepEqual(renders.at(-1), []);

          const secondLoad = loadParetos('/new-b', 'new-b');
          deferred[0].resolve({{paretos: [{{path: '/new-a/stale.json'}}], meta: {{mode: 'normal'}}}});
          await firstLoad;
          assert.deepEqual(state.paretos, []);

          deferred[1].resolve({{paretos: [{{path: '/new-b/current.json'}}], meta: {{mode: 'normal'}}}});
          await secondLoad;
          assert.equal(state.selectedResultPath, '/new-b');
          assert.deepEqual(state.paretos.map((item) => item.path), ['/new-b/current.json']);
          assert.deepEqual(renders.at(-1), ['/new-b/current.json']);
        }})().catch((error) => {{ console.error(error); testResult.exitCode = 1; }});
        """
    )
    _run_node(script)


def test_installed_override_helpers_and_backend_result_flags_are_visible() -> None:
    """Every installed helper renders and PB8 result controls use explicit backend capabilities."""
    script = textwrap.dedent(
        """
        const assert = browserAssert;
        const fs = testSources;
        global.window = {};
        eval(fs.readFileSync('frontend/js/optimize_editor_adapter.js', 'utf8'));
        const adapter = window.PBGuiOptimizeEditorAdapter.create('v8');
        adapter.normalizeMetadata({
          optimize_defaults: {},
          optimizer_overrides: ['lossless_close_trailing', 'forward_tp_grid', 'backward_tp_grid', 'mirror_short_from_long']
        });
        const html = adapter.versionRunSettingsHtml({optimize: {enable_overrides: ['mirror_short_from_long']}, pbgui: {}}, String);
        for (const helper of ['lossless_close_trailing', 'forward_tp_grid', 'backward_tp_grid', 'mirror_short_from_long']) {
          assert.match(html, new RegExp('data-pb8-enable-override="' + helper + '"'));
        }
        assert.match(html, /mirror_short_from_long" checked/);
        """
    )
    _run_node(script)


def test_optimizer_overrides_are_filtered_for_the_active_strategy() -> None:
    """Strategy changes must remove stale native optimizer overrides before save or queue."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "normalizeOptimizeEnableOverrides",
            "optimizeOverrideRequiredStrategy",
            "filterOptimizeEnableOverridesForStrategy",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        {functions}
        const overrides = ['lossless_close_trailing', 'forward_tp_grid', 'mirror_short_from_long'];
        assert.deepEqual(filterOptimizeEnableOverridesForStrategy(overrides, 'ema_anchor'), ['mirror_short_from_long']);
        assert.deepEqual(filterOptimizeEnableOverridesForStrategy(overrides, 'trailing_martingale'), ['lossless_close_trailing', 'mirror_short_from_long']);
        assert.deepEqual(filterOptimizeEnableOverridesForStrategy(overrides, 'trailing_grid_v7'), ['forward_tp_grid', 'mirror_short_from_long']);
        """
    )
    _run_node(script)


def test_v8_results_show_and_sort_strategy_without_changing_v7_columns() -> None:
    """Only PB8 result rows add the backend-provided strategy column."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in ("resultHeaderLabel", "getResultSortValue", "sortResults")
    )
    assert "if (optimizeEditorAdapter.isV8) sortKeys.splice(2, 0, 'strategy');" in page
    assert "optimizeEditorAdapter.isV8 ? 7 : 6" in page
    assert "escapeHtml(result.strategy || '-')" in page
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const state = {{resultSortKey: 'strategy', resultSortDir: 'asc'}};
        {functions}
        assert.equal(resultHeaderLabel('strategy'), 'Strategy');
        assert.equal(getResultSortValue({{strategy: 'EMA_Anchor'}}, 'strategy'), 'ema_anchor');
        const rows = [
          {{name: 'grid', strategy: 'trailing_grid_v7'}},
          {{name: 'ema', strategy: 'ema_anchor'}},
          {{name: 'martingale', strategy: 'trailing_martingale'}}
        ];
        assert.deepEqual(sortResults(rows).map((row) => row.name), ['ema', 'grid', 'martingale']);
        """
    )
    _run_node(script)


def test_pareto_contract_enables_backend_advertised_median_and_scenario() -> None:
    """The toolbar consumes backend mode, scenario, and available-statistic metadata including median."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "normalizeParetoStatistic",
            "normalizeParetoScenario",
            "orderParetoMetrics",
            "readStoredParetoColumns",
            "persistParetoColumns",
            "setParetoMetricColumns",
            "applyParetoMeta",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const PARETO_STAT_OPTIONS = ['mean', 'min', 'max', 'std'];
        const PARETO_SUMMARY_ORDER = ['adg', 'gain', 'drawdown_worst'];
        const PARETO_COLUMNS_STORAGE_KEY = 'test';
        const state = {{
          paretoStatisticOptions: [], paretoStatistic: 'median', paretoScenario: 'bear',
          paretoScenarioLabels: [], paretoMode: 'none', paretoStatisticEnabled: true,
          paretos: [], paretoAvailableMetrics: [], paretoDefaultMetrics: [], paretoMetricColumns: [],
          paretoMetricColumnsLoaded: false, paretoSortKey: 'name', paretoSortDir: 'asc'
        }};
        {functions}
        applyParetoMeta({{
          mode: 'suite', scenario_labels: ['bull', 'bear'], selected_scenario: 'bear',
          selected_statistic: 'median', available_statistics: ['mean', 'median'], statistic_enabled: false,
          available_metrics: ['quality', 'gain', 'drawdown_worst'],
          default_metrics: ['gain', 'quality', 'drawdown_worst']
        }});
        assert.equal(state.paretoMode, 'suite');
        assert.deepEqual(state.paretoScenarioLabels, ['bull', 'bear']);
        assert.equal(state.paretoScenario, 'bear');
        assert.equal(state.paretoStatistic, 'median');
        assert.equal(state.paretoStatisticEnabled, false);
        assert.deepEqual(state.paretoMetricColumns, ['gain', 'drawdown_worst', 'quality']);
        """
    )
    _run_node(script)


def test_pareto_gain_order_and_numeric_sort_are_stable() -> None:
    """Canonical gain keeps PB7 column order and sorts numerically with missing values last."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in ("getParetoSummaryKeys", "getParetoSortValue", "sortParetos", "toggleParetoSort")
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const PARETO_SUMMARY_ORDER = ['adg', 'gain', 'drawdown_worst'];
        const state = {{paretoSortKey: 'name', paretoSortDir: 'asc'}};
        let renders = 0;
        function renderParetos() {{ renders += 1; }}
        {functions}

        const columns = getParetoSummaryKeys([
          {{summary: {{zeta: 1, gain: 2, adg: 3}}}},
          {{summary: {{alpha: 4}}}}
        ]);
        assert.deepEqual(columns, ['adg', 'gain', 'alpha', 'zeta']);

        toggleParetoSort('summary:gain');
        assert.equal(state.paretoSortKey, 'summary:gain');
        assert.equal(state.paretoSortDir, 'desc');
        assert.equal(renders, 1);
        const rows = [
          {{name: 'bravo', summary: {{gain: 5}}}},
          {{name: 'alpha', summary: {{gain: 5}}}},
          {{name: 'missing', summary: {{}}}},
          {{name: 'charlie', summary: {{gain: 2}}}}
        ];
        assert.deepEqual(sortParetos(rows, ['gain']).map((row) => row.name), ['alpha', 'bravo', 'charlie', 'missing']);
        state.paretoSortDir = 'asc';
        assert.deepEqual(sortParetos(rows, ['gain']).map((row) => row.name), ['charlie', 'alpha', 'bravo', 'missing']);
        """
    )
    _run_node(script)


def test_pareto_metric_columns_are_configurable_and_never_empty() -> None:
    """The column picker filters visible metrics, restores defaults, and keeps one column selected."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in ("orderParetoMetrics", "persistParetoColumns", "setParetoMetricColumns", "getParetoSummaryKeys")
    )
    assert 'id="pareto-columns-picker"' in page
    assert 'id="pareto-columns-defaults"' in page
    assert 'id="pareto-columns-all"' in page
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const PARETO_SUMMARY_ORDER = ['adg', 'gain', 'drawdown_worst', 'sharpe_ratio'];
        const PARETO_COLUMNS_STORAGE_KEY = 'test';
        const state = {{
          paretoAvailableMetrics: ['gain', 'drawdown_worst', 'sharpe_ratio'],
          paretoDefaultMetrics: ['gain', 'drawdown_worst'],
          paretoMetricColumns: ['gain', 'drawdown_worst'],
          paretoSortKey: 'summary:drawdown_worst',
          paretoSortDir: 'desc'
        }};
        {functions}
        const rows = [{{summary: {{gain: 37, drawdown_worst: 0.12, sharpe_ratio: 0.14}}}}];
        assert.deepEqual(getParetoSummaryKeys(rows), ['gain', 'drawdown_worst']);
        assert.deepEqual(getParetoSummaryKeys([{{summary: {{gain: 37}}}}]), ['gain', 'drawdown_worst']);
        setParetoMetricColumns(['sharpe_ratio'], false);
        assert.deepEqual(getParetoSummaryKeys(rows), ['sharpe_ratio']);
        assert.equal(state.paretoSortKey, 'name');
        setParetoMetricColumns([], false);
        assert.deepEqual(state.paretoMetricColumns, ['gain', 'drawdown_worst']);
        """
    )
    _run_node(script)


def test_native_drawdown_column_renders_value_and_preserves_missing_selection() -> None:
    """Render the shared table in Chromium with a native value and an unavailable value."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'getParetoSummaryKeys', 'formatParetoMetricValue', 'paretoHeaderLabel',
        'paretoSortIndicator', 'renderParetoTableHead', 'renderParetos'))
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        document.body.innerHTML = '<table><thead id="paretos-thead"></thead><tbody id="paretos-tbody"></tbody></table><span id="pareto-result-chip"></span>';
        const metric = 'drawdown_max_fraction_strategy_equity';
        const PARETO_SUMMARY_ORDER = [];
        const METRIC_PILL_LABELS = {{}};
        const optimizeEditorAdapter = {{isV8: true, isV9: true}};
        const state = {{paretos: [{{path: 'candidate', name: 'Candidate', summary: {{[metric]: 0.25}}}}],
          selectedResultPath: 'suite', selectedResultName: 'Suite', selectedParetos: new Set(['candidate']),
          paretoMetricColumns: [metric], paretoSortKey: 'name', paretoSortDir: 'asc'}};
        function el(id) {{ return document.getElementById(id); }}
        function escapeHtml(value) {{ const node = document.createElement('span'); node.textContent = String(value); return node.innerHTML; }}
        function renderParetoToolbar() {{}}
        function updateParetoSelectionUi() {{}}
        function updateMetaCounts() {{}}
        function sortParetos(items) {{ return items; }}
        function formatIso(value) {{ return value || ''; }}
        {functions}
        renderParetos();
        assert.equal(document.querySelector('[data-sort-key="summary:' + metric + '"]').textContent.startsWith(metric), true);
        assert.equal(document.querySelector('.pareto-metric-cell').textContent, '0.2500');
        state.paretos[0].summary = {{}};
        renderParetos();
        assert.equal(document.querySelectorAll('.pareto-metric-cell').length, 1);
        assert.equal(document.querySelector('.pareto-metric-cell').textContent, '-');
        assert.equal(document.querySelector('#paretos-tbody tr').classList.contains('selected'), true);
        assert.equal(state.selectedParetos.has('candidate'), true);
        document.body.innerHTML = '';
    """))


def test_pareto_metric_catalog_is_lazy_batched_and_dom_cached() -> None:
    """All metric names are selectable without rebuilding the picker or eagerly loading values."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    picker = _page_function(page, "renderParetoColumnPicker")
    scheduler = _page_function(page, "scheduleParetoMetricReload")
    loader = _page_function(page, "loadParetos")

    assert "options._paretoCatalogSignature !== catalogSignature" in picker
    assert "document.createDocumentFragment()" in picker
    assert "options.querySelectorAll('input[data-pareto-metric]')" in picker
    assert "}, 250);" in scheduler
    assert "requestedMetrics.join(',')" in loader
    assert "metrics=" in loader
    assert '>All (slower)</button>' in page


def test_pareto_fallback_statistics_include_median_and_render_commits_once() -> None:
    """Fallback controls include median and 1,000 Pareto rows are attached in one DOM commit."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    assert "var PARETO_STAT_OPTIONS = ['mean', 'min', 'max', 'std', 'median'];" in page
    function = _page_function(page, "renderParetos")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        let commits = 0;
        let rendered = '';
        const tbody = {{
          set innerHTML(value) {{ commits += 1; rendered = value; }},
          get innerHTML() {{ return rendered; }},
          appendChild() {{ throw new Error('per-row append is forbidden'); }}
        }};
        const nodes = {{
          'paretos-tbody': tbody,
          'pareto-result-chip': {{textContent: ''}}
        }};
        function el(id) {{ return nodes[id] || {{}}; }}
        function getParetoSummaryKeys() {{ return ['gain']; }}
        function renderParetoTableHead() {{}}
        function renderParetoToolbar() {{}}
        function renderEmpty() {{ throw new Error('unexpected empty state'); }}
        function sortParetos(items) {{ return items.slice(); }}
        function escapeHtml(value) {{
          return String(value).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
        }}
        function formatParetoMetricValue(value) {{ return Number(value).toFixed(4); }}
        function formatIso(value) {{ return String(value); }}
        function metricPills() {{ return ''; }}
        function updateParetoSelectionUi() {{}}
        function updateMetaCounts() {{}}
        const optimizeEditorAdapter = {{isV8: true}};
        const state = {{
          selectedResultPath: '/result', selectedResultName: 'result', selectedParetos: new Set(),
          paretos: Array.from({{length: 1000}}, (_, index) => ({{
            path: '/result/pareto/' + index + '.json', name: 'candidate-' + index,
            modified: '2026-07-21T00:00:00', summary: {{gain: index}}
          }}))
        }};
        {function}
        renderParetos();
        assert.equal(commits, 1);
        assert.equal((rendered.match(/<tr /g) || []).length, 1000);
        """
    )
    _run_node(script)


def test_sidebar_result_actions_follow_backend_capabilities() -> None:
    """Sidebar resume, config, pareto, Dash, and 3D controls use backend flags rather than guesses."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function = _page_function(page, "updateResultSelectionUi")
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const ids = [
          'result-selection-summary', 'btn-open-result-paretos', 'btn-open-pareto-explorer-results',
          'btn-open-result-pareto-dash', 'btn-open-result-3d', 'btn-continue-result',
          'btn-resume-result', 'btn-open-result-config'
        ];
        const nodes = Object.fromEntries(ids.map((id) => [id, {{disabled: false, textContent: ''}}]));
        function el(id) {{ return nodes[id]; }}
        function pruneSelectionSet() {{}}
        const result = {{path: '/result', has_pareto: false, resumable: true, has_config: true, supports_3d: false, supports_dash: false}};
        const state = {{selectedResults: new Set(['/result']), results: [result]}};
        function syncSelectedResultFromSelection() {{ return result; }}
        const optimizeEditorAdapter = {{resultCapabilities: (value) => ({{
          hasPareto: value.has_pareto === true, resumable: value.resumable === true,
          hasConfig: value.has_config === true, supports3d: value.supports_3d === true,
          supportsDash: value.supports_dash === true
        }})}};
        {function}
        updateResultSelectionUi(state.results);
        assert.equal(nodes['btn-resume-result'].disabled, false);
        assert.equal(nodes['btn-open-result-config'].disabled, false);
        assert.equal(nodes['btn-open-result-paretos'].disabled, true);
        assert.equal(nodes['btn-continue-result'].disabled, true);
        assert.equal(nodes['btn-open-result-pareto-dash'].disabled, true);
        assert.equal(nodes['btn-open-result-3d'].disabled, true);
        """
    )
    _run_node(script)


def test_pb8_config_list_shows_sortable_strategy_column() -> None:
    """PB8 config rows should expose the strategy already returned by the API."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "if (optimizeEditorAdapter.isV8) configSortKeys.push('strategy');" in page
    assert "if (sortKey === 'strategy') return 'Strategy';" in page
    assert "if (sortKey === 'strategy') return String(cfg && cfg.strategy || '').toLowerCase();" in page
    assert "optimizeEditorAdapter.isV8 ? '<td>' + escapeHtml(cfg.strategy || '-') + '</td>' : ''" in page


def test_pb8_scenario_bases_round_trip_without_changing_pb7_entries() -> None:
    """PB8 scoring and limit scenario fields must survive while PB7 keeps its legacy shape."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    functions = "\n".join(
        _page_function(page, name)
        for name in (
            "normalizeLimitEntry",
            "normalizeLimitForm",
            "limitEntryToForm",
            "buildLimitEntryFromForm",
            "normalizeScoringEntry",
            "normalizeScoringForm",
            "scoringEntryToForm",
            "buildScoringEntryFromForm",
            "validatePb8ScenarioBases",
        )
    )
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{isV8: true}};
        const limitsMeta = {{
          type_options: ['all'], stat_options: ['', 'mean', 'min', 'max', 'std', 'median'],
          currency_options: ['usd', 'btc'], goal_options: ['min', 'max'],
          limit_basis_field: 'reducer', scoring_basis_field: 'reducer'
        }};
        function currentLimitsMeta() {{ return limitsMeta; }}
        function canonicalizeLimitMetricName(value) {{ return String(value || '').trim(); }}
        function normalizeLimitPenalizeIf(value) {{ return String(value || 'greater_than'); }}
        function isLimitRangePenalize(value) {{ return value === 'outside_range' || value === 'inside_range'; }}
        function normalizeLimitNumber(value, fallback) {{ const parsed = Number(value); return Number.isFinite(parsed) ? parsed : fallback; }}
        function limitMetricOptions(_type, current) {{ return current ? [current] : ['metric']; }}
        function isLimitCurrencyMetric() {{ return false; }}
        function getMetricGroupFromMeta() {{ return 'all'; }}
        function splitLimitMetricName(metric) {{ return {{base_metric: metric, currency: '', metric}}; }}
        function buildLimitMetricName(metric) {{ return metric; }}
        function defaultScoringGoal() {{ return 'max'; }}
        function normalizeScoringGoal(value) {{ return String(value || 'max'); }}
        {functions}

        const scoring = normalizeScoringEntry({{
          metric: 'adg', goal: 'max', scenario: null, reducer: 'median', future_field: {{keep: true}}
        }});
        assert.equal(Object.hasOwn(scoring, 'scenario'), true);
        assert.equal(scoring.scenario, null);
        assert.equal(scoring.reducer, 'median');
        assert.deepEqual(scoring.future_field, {{keep: true}});
        assert.deepEqual(buildScoringEntryFromForm(scoringEntryToForm(scoring)), scoring);

        const namedScoring = normalizeScoringEntry({{metric: 'adg', goal: 'max', scenario: 'bull'}});
        assert.deepEqual(buildScoringEntryFromForm(scoringEntryToForm(namedScoring)), namedScoring);
        const inherited = normalizeScoringEntry({{metric: 'adg', goal: 'max'}});
        assert.equal(Object.hasOwn(inherited, 'scenario'), false);

        const limit = normalizeLimitEntry({{
          metric: 'drawdown', penalize_if: 'greater_than', scenario: 'bear', reducer: '', value: 0.2, future_field: ['keep']
        }});
        assert.deepEqual(buildLimitEntryFromForm(limitEntryToForm(limit)), limit);
        assert.equal(Object.hasOwn(limit, 'enabled'), false);
        assert.deepEqual(limit.future_field, ['keep']);
        assert.throws(
          () => buildLimitEntryFromForm({{...limitEntryToForm(limit), stat: 'max'}}),
          /cannot also use Stat/
        );
        assert.throws(
          () => validatePb8ScenarioBases([{{metric: 'adg', goal: 'max', reducer: 'mean'}}], [], 'bull', true, ['bull']),
          /inheriting a named objective_scenario/
        );
        limitsMeta.limit_basis_field = 'stat';
        limitsMeta.scoring_basis_field = 'aggregate';
        const legacyLimit = normalizeLimitEntry({{metric: 'drawdown', penalize_if: 'greater_than', stat: 'median', value: 0.2}});
        const legacyScoring = normalizeScoringEntry({{metric: 'adg', goal: 'max', aggregate: 'median'}});
        assert.equal(legacyLimit.stat, 'median');
        assert.equal(legacyScoring.aggregate, 'median');
        assert.throws(
          () => validatePb8ScenarioBases([{{metric: 'adg', goal: 'max', scenario: 'bera'}}], [], null, true, ['bear']),
          /Unknown scoring scenario/
        );
        assert.throws(
          () => validatePb8ScenarioBases([{{metric: 'adg', goal: 'max', scenario: null}}], [], null, false, []),
          /require Suite mode/
        );
        assert.throws(
          () => validatePb8ScenarioBases([{{metric: 'adg', goal: 'max', scenario: ''}}], [], null, true, ['bull']),
          /cannot be empty/
        );
        assert.throws(
          () => validatePb8ScenarioBases([], [], null, true, ['bull', 'bull']),
          /Duplicate Suite scenario label/
        );
        assert.throws(
          () => validatePb8ScenarioBases([], [], null, true, [' bull ']),
          /leading or trailing whitespace/
        );

        optimizeEditorAdapter.isV8 = false;
        assert.deepEqual(
          normalizeScoringEntry({{metric: 'adg', goal: 'max', scenario: 'bull', aggregate: 'median'}}),
          {{metric: 'adg', goal: 'max'}}
        );
        assert.equal(
          Object.hasOwn(normalizeLimitEntry({{metric: 'drawdown', scenario: 'bear', value: 0.2}}), 'scenario'),
          false
        );
        """
    )
    _run_node(script)


def test_pb8_scenario_controls_are_not_rendered_for_pb7() -> None:
    """The shared page must gate PB8 objective, Scenario, and Aggregate controls by version."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")

    assert "id=\"opted-objective-scenario-mode\"" in page
    assert "(isV8 ? '<th>Scenario</th>' : '')" in page
    assert "optimizeEditorAdapter.isV8" in _page_function(page, "renderOptimizeScoringEditor")
    assert "optimizeEditorAdapter.isV8" in _page_function(page, "renderOptimizeLimitsEditor")
    assert "field !== 'scenario_name'" in _page_function(page, "updateScoringEditField")
    assert "field !== 'scenario_name'" in _page_function(page, "updateLimitEditField")
    assert "Resolve or remove invalid PB8 market identifiers before saving." in page
    assert "PB8 market resolver error:" in page
    assert "PB8 market identifiers have not been verified." in page


def test_optimize_apply_filters_updates_both_sides_across_exchanges() -> None:
    """Optimize market filters must populate approved/ignored lists like Backtest."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function = _page_function(page, "applyOptimizeFilters")
    function = (ROOT / "frontend/js/editor_coin_filters.js").read_text(encoding="utf-8") + "\n" + function
    assert 'id="opted-sidebar-apply-filters-btn"' in page
    script = textwrap.dedent(
        f"""
        const assert = browserAssert;
        const button = {{disabled: false}};
        const nodes = {{
          'opted-sidebar-apply-filters-btn': button,
          'opted-market-cap': {{value: '5000'}},
          'opted-vol-mcap': {{value: ''}},
          'opted-only-cpt': {{checked: true}},
          'opted-notices-ignore': {{checked: false}}
        }};
        const selections = {{'ms-opt-exchanges': ['binance', 'bybit'], 'ms-opt-tags': ['layer-1']}};
        const applied = {{}};
        const urls = [];
        const messages = [];
        const optimizeEditorAdapter = {{isV8: true, metadataApiBase: () => '/api/v8'}};
        function el(id) {{ return nodes[id]; }}
        function optGetMs(id) {{ return selections[id] || []; }}
        function optSetMs(id, values) {{ applied[id] = values; }}
        function toast(message, level) {{ messages.push({{message, level}}); }}
        async function authFetch(url) {{
          urls.push(url);
          if (url.includes('exchange=binance')) return {{approved: ['BTC', 'XRP'], ignored: ['DOGE', 'SOL'], unresolved: []}};
          return {{approved: ['DOGE', 'HYPE'], ignored: ['XRP'], unresolved: ['OLD']}};
        }}
        {function}
        applyOptimizeFilters().then(() => {{
          assert.equal(urls.length, 2);
          assert.match(urls[0], /market_cap=5000/);
          assert.match(urls[0], /vol_mcap=10/);
          assert.match(urls[0], /only_cpt=true/);
          assert.match(urls[0], /tags=layer-1/);
          const approved = ['BTC', 'DOGE', 'HYPE', 'XRP'];
          assert.deepEqual(applied['ms-opt-app-long'], approved);
          assert.deepEqual(applied['ms-opt-app-short'], approved);
          assert.deepEqual(applied['ms-opt-ign-long'], ['SOL']);
          assert.deepEqual(applied['ms-opt-ign-short'], ['SOL']);
          assert.equal(messages.at(-1).level, 'info');
          assert.match(messages.at(-1).message, /1 unavailable PB8 symbols skipped/);
          assert.equal(button.disabled, false);
        }}).catch(error => {{ console.error(error); finishTest(1); }});
        """
    )
    _run_node(script)


def test_cloud_scenario_apply_preserves_objectives_after_adg_fix():
    """Repeated scenario application cannot restore the CPU-only gain objective."""
    page = (ROOT / "frontend" / "v7_optimize.html").read_text(encoding="utf-8")
    function_source = _page_function(page, "applyOptimizeSweepPreset")
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const optimizeEditorAdapter = {{isV9:false}};
        const el = id => id === 'opted-execution' ? {{value:'vast'}} : null;
        let scoring = [{{metric:'adg_strategy_eq',goal:'max',scenario:null,aggregate:'median'}},
                       {{metric:'drawdown_worst_strategy_eq',goal:'min'}}];
        const original = structuredClone(scoring);
        let writes = 0;
        const getScoringEntries = () => structuredClone(scoring);
        const setScoringEntries = entries => {{ writes++; scoring = entries; }};
        const setLimitEntries = () => {{}};
        const applyOptimizeSweepCoinSymmetry = () => {{}};
        const applyOptimizeSweepLongBoundsPreset = () => {{}};
        const toggleOptimizeObjectiveScenarioInput = () => {{}};
        {function_source}
        for (const template of ['rolling_windows','walk_forward']) {{
            applyOptimizeSweepPreset({{template,parameters:{{}}}});
            assert.deepEqual(scoring, original);
        }}
        assert.equal(writes, 0);
        for (const strategy of ['ema_anchor', 'trailing_grid']) {{
            scoring = [...original, {{metric:'sharpe_ratio_strategy_eq',goal:'max'}},
                       {{metric:'loss_profit_ratio',goal:'min'}}];
            applyOptimizeSweepPreset({{template:'sweep_cycles', parameters:{{strategy}}}});
            assert.deepEqual(scoring, [
                {{metric:'adg_strategy_eq',goal:'max'}},
                {{metric:'sortino_ratio_strategy_eq',goal:'max'}},
                {{metric:'drawdown_worst_strategy_eq',goal:'min'}}
            ]);
        }}
        assert.equal(writes, 2);
    """))


def test_scenario_generator_saved_settings_roundtrip_and_legacy_restore() -> None:
    """Restore applied templates and persist unapplied inputs without changing provenance."""
    _run_node(textwrap.dedent("""
        const assert = browserAssert;
        const fs = testSources;
        eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
        _suiteRender = () => {};
        let fields = {};
        global.document = {getElementById: id => fields[id] || null};
        _suiteState.scenarioGeneratorEnabled = true;
        const provenance = {template: 'sweep_cycles', parameters: {
          window_days:400, stride_days:400, training_windows:5, holdout_windows:1,
          exchange_mode:'inherit', auto_windows:true,
          sweep_policy:{balance_multiplier:2, starting_balance:10000, refill_cost:3, cooldown_days:2}
        }, holdout_scenarios:[{label:'holdout'}]};
        const config = {backtest:{suite_enabled:true, scenarios:[{label:'train'}]},
          pbgui:{scenario_template:provenance}};
        suiteLoad(config);
        assert.equal(_suiteState.scenarioGeneratorDraft.template, 'sweep_cycles');
        assert.equal(_suiteState.scenarioGeneratorDraft.window_days, 400);
        assert.equal(_suiteState.scenarioGeneratorDraft.training_windows, 5);
        assert.equal(_suiteState.scenarioGeneratorDraft.holdout_windows, 1);
        assert.equal(_suiteState.scenarioGeneratorDraft.starting_balance, 10000);
        assert.equal(_suiteState.scenarioGeneratorDraft.refill_cost, 3);
        assert.equal(_suiteState.scenarioGeneratorDraft.cooldown_days, 2);
        let saved = suiteCollect();
        suiteLoad({backtest:config.backtest, pbgui:saved});
        assert.deepEqual(suiteCollect(), saved);

        // Saving edited inputs must not require Preview or Apply.
        fields = Object.fromEntries(Object.entries({
          template:'walk_forward', window:'120', stride:'60', training:'3',
          holdout:'2', 'exchange-mode':'inherit'
        }).map(([key,value]) => ['suite-generator-'+key, {value}]));
        saved = suiteCollect();
        assert.equal(saved.scenario_generator.template, 'walk_forward');
        assert.equal(saved.scenario_generator.window_days, 120);
        assert.deepEqual(saved.scenario_template, provenance);
        fields = {};
        suiteLoad({backtest:config.backtest, pbgui:saved});
        assert.equal(_suiteState.scenarioGeneratorDraft.template, 'walk_forward');
        assert.equal(_suiteState.scenarioGeneratorDraft.window_days, 120);
        _suiteNotifyStructuredSync();
        assert.equal(suiteCollect().scenario_template, undefined);
        assert.equal(suiteCollect().scenario_generator.template, 'walk_forward');
        suiteLoad({backtest:{suite_enabled:true}});
        assert.equal(_suiteState.scenarioGeneratorDraft, null);
        assert.equal(suiteCollect().scenario_generator, undefined);
        _suiteState.scenarioGeneratorEnabled = false;
        suiteLoad(config);
        assert.equal(suiteCollect().scenario_generator, undefined);
    """))


def test_pareto_explorer_accepts_same_origin_api_root() -> None:
    """Relative API bases must navigate just like prefixed and absolute bases."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text(encoding='utf-8')
    function = _page_function(page, 'openFastApiParetoExplorer')
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        let API_BASE;
        const optimizeEditorAdapter = {{supportsParetoExplorer:true, version:'v8'}};
        const window = {{location:{{href:''}}}};
        const messages = [];
        const toast = message => messages.push(message);
        {function}
        const result = '/results/cloud run & sample';
        for (const base of ['/api/optimize-v8', '/api/optimize-v7/', '/prefix/api/optimize-v8', 'https://example.test/api/optimize-v8']) {{
            API_BASE = base;
            openFastApiParetoExplorer(result);
            const url = new URL(window.location.href, 'https://example.test');
            assert.equal(url.searchParams.get('result_path'), result);
            assert.equal(url.searchParams.get('optimize_version'), 'v8');
            assert.ok(url.pathname.endsWith('/api/pareto-explorer/main_page'));
        }}
        assert.equal(messages.length, 0);
        API_BASE = '';
        window.location.href = '';
        openFastApiParetoExplorer(result);
        assert.equal(window.location.href, '');
        assert.equal(messages.length, 1);
    """))


def test_editor_url_restores_config_and_queue_after_refresh():
    """Both editor versions round-trip encoded names and preserve queue origin on reload."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'optimizeDraftStorageKey', 'updateOptimizeEditorUrl', 'handleOpenConfigParam')).split('/* ── data-tip')[0]
    _run_node("""
const assert=browserAssert;
const window={location:{href:'http://localhost/app/optimize?keep=yes#configs',pathname:'/app/optimize'},
 sessionStorage:{getItem:()=>null}};
const optimizeEditorAdapter={isV8:false};
const history={replaceState:(_,title,path)=>{window.location.href=new URL(path,window.location.href).href;}};
let opened;
const openConfigEditor=async name=>{opened=['config',name];};
const openQueueConfigEditor=async name=>{opened=['queue',name];};
const handleError=e=>{throw e;};
""" + functions + """
(async()=>{
for(const isV8 of [false,true]){
optimizeEditorAdapter.isV8=isV8;
updateOptimizeEditorUrl('ETH test & 1',null);
await handleOpenConfigParam();
assert.deepEqual(opened,['config','ETH test & 1']);
assert.equal(new URL(window.location.href).searchParams.get('keep'),'yes');
updateOptimizeEditorUrl(null,'job.json');
await handleOpenConfigParam();
assert.deepEqual(opened,['queue','job.json']);
assert.equal(new URL(window.location.href).searchParams.has('open_config'),false);
updateOptimizeEditorUrl(null,null);
assert.equal(new URL(window.location.href).searchParams.has('open_queue_config'),false);
}
})().catch(e=>{console.error(e);finishTest(1);});
""")


def test_refresh_restores_editor_before_background_lists_finish():
    """Slow result lists cannot delay restoring a saved editor or flash the config list."""
    page=(ROOT/'frontend/v7_optimize.html').read_text()
    source=_page_function(page,'init').split('\n\ninit().catch',1)[0]
    _run_node("""
const assert=browserAssert;
const window={location:{href:'http://localhost/main?open_config=ETH#configs'}};
const location={hash:'#configs'},PANEL_META={},state={};
const document={documentElement:{classList:{remove(){}}}};
const el=()=>({hidden:true});
const optimizeEditorAdapter={configureUi(){}};
function restoreConfigNavigation(){}
function attachEventHandlers(){} function initSelections(){} function initSidebarResize(){}
function initPlotModalWindow(){} function initOptimizeOhlcvPreflightController(){} function connectWS(){}
const loadOptimizeMetadata=async()=>{},loadSettings=async()=>{},loadConfigs=async()=>{},loadQueue=async()=>{};
let finishResults,opened=false;
const loadResults=()=>new Promise(resolve=>{finishResults=resolve;});
const handleOpenConfigParam=async()=>{opened=true;};
"""+source+"""
(async()=>{
const pending=init();
await new Promise(resolve=>setImmediate(resolve));
assert.equal(opened,true);
finishResults();await pending;
})().catch(e=>{console.error(e);finishTest(1);});
""")
    assert page.index("classList.add('restoring-optimize-editor')") < page.index('<body')


def test_graphical_sweep_apply_restores_only_three_scoring_defaults():
    """Actual graphical Apply reaches the scoring preset without resetting other edits."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text(encoding='utf-8')
    preset = '\n'.join(_page_function(page, name) for name in ('applyOptimizeSweepCoinSymmetry', 'applyOptimizeSweepPreset'))
    script = """
    (async () => {
      const assert = browserAssert;
        const optimizeEditorAdapter = {isV9:false};
      const fs = testSources;
      eval(fs.readFileSync('frontend/js/suite_editor.js', 'utf8'));
      _suiteRender = () => {};
      _suiteNotifyStructuredSync = () => {};
      toast = () => {};
      _suiteState.editIdx = -1;
      _suiteState.getScenarioContext = () => ({});
      let scoring;
      let execution = 'vast';
      const balance = {value:'123'};
      const el = id => id === 'opted-execution' ? {value:execution} : id === 'opted-starting-balance' ? balance : null;
      const setScoringEntries = value => {scoring=value;};
      const setLimitEntries = () => {throw Error('Existing limits reset');};
      const coins = {'ms-opt-app-long':['ETH'], 'ms-opt-app-short':[], 'ms-opt-ign-short':['ETH','BTC']};
      const optGetMs = id => coins[id];
      const optSetMs = (id,value) => {coins[id]=value;};
      const applyOptimizeSweepLongBoundsPreset = () => {throw Error('Existing strategy reset');};
    """ + preset + """
      _suiteState.onApplyScenarioPreview = applyOptimizeSweepPreset;
      for (const strategy of ['ema_anchor','trailing_grid']) {
        for (execution of ['vast','local']) {
          scoring = [{metric:'old'}];
          _suiteState.scenarioPreview = {contract_version:2,template:'sweep_cycles',
            parameters:{sweep_policy:{starting_balance:10000}},
            training_scenarios:[{label:'train'}],reducer:{default:'median'},
            provenance:{template:'sweep_cycles',strategy}};
          _suiteState.scenarioPreviewContext = _suiteScenarioContextSignature({});
          await _suiteApplyScenarioPreview();
          assert.deepEqual(coins['ms-opt-app-short'],['ETH']);
          assert.deepEqual(coins['ms-opt-ign-short'],['BTC']);
          assert.equal(balance.value,'10000');
          assert.deepEqual(scoring,[
            {metric:execution==='vast'?'adg_strategy_eq':'gain_strategy_eq',goal:'max'},
            {metric:'sortino_ratio_strategy_eq',goal:'max'},
            {metric:'drawdown_worst_strategy_eq',goal:'min'}]);
        }
      }
    })().catch(error=>{console.error(error);finishTest(1);});
    """
    _run_node(script)


def test_save_actions_report_failures_and_allow_retry():
    """Both save actions surface collection/API errors and release their pending lock."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text(encoding='utf-8')
    source = _page_function(page, 'setOptimizeEditorSaving') + _page_function(page, 'saveEditor')
    script = """
    (async () => {
      const assert = browserAssert;
      const state = {};
      const el = () => null;
      const optimizeEditorAdapter = {isV8:true};
      const editorVisible = () => true;
      const ensureRawJsonValidForSave = () => true;
      const ensureStructuredJsonFieldsValidForSave = () => true;
      let failure='', notices=[], requests=[], closed=0, statuses=[];
      const cancelOptimizeEditorSync = () => {};
      const reconcileOptimizeEditorSync = async () => {
        if(failure==='conflict') throw Error('Raw JSON and structured editor have conflicting edits.');
      };
      const dialogs=[];
      const window={PBGuiDialogs:{alert:async options=>{dialogs.push(options);}}};
      function collectEditorConfig() {
        if(failure==='validation') throw Error('Select at least one exchange.');
        return {name:'sample',config:{optimize:{scoring:[{metric:'adg_strategy_eq'}]}}};
      }
      const setPageEditorStatus = message => statuses.push(message);
      const handleError = error => notices.push(error.message);
      async function apiFetch(path,options) {
        if(failure==='api') throw Error('Save rejected by API');
        requests.push(path);return {};
      }
      const refreshOpenedQueueSnapshot = async()=>{};
      const closeEditor = ()=>{closed++;};
      const toast = ()=>{};
      const loadConfigs = async()=>{};
      const loadQueue = async()=>{};
      const setPanel = ()=>{};
    """ + source + """
      for (const queue of [false,true]) {
        requests=[];
        const dialogsBefore=dialogs.length;
        for (failure of ['conflict','validation','api']) {
          const before=closed;
          await saveEditor(queue);
          assert.equal(closed,before);
          assert.equal(state.editorSaving,false);
          assert.equal(requests.length,0);
          assert.equal(notices.at(-1),failure==='api'?'Save rejected by API':failure==='conflict'?'Raw JSON and structured editor have conflicting edits.':'Select at least one exchange.');
        }
        assert.deepEqual(dialogs.slice(dialogsBefore).map(({title,message})=>({title,message})),queue?[
          {title:'Cannot queue configuration',message:'Raw JSON and structured editor have conflicting edits.'},
          {title:'Cannot queue configuration',message:'Select at least one exchange.'},
          {title:'Cannot queue configuration',message:'Save rejected by API'}
        ]:[]);
        const dialogsAfterFailures=dialogs.length;
        failure=''; requests=[];
        await saveEditor(queue);
        assert.deepEqual(requests,queue?['/configs/sample','/queue']:['/configs/sample']);
        assert.equal(state.editorSaving,false);
        assert.equal(dialogs.length,dialogsAfterFailures);
      }
      assert(statuses.includes('Saving…'));
      assert(statuses.includes('Saving and queueing…'));
    })().catch(error=>{console.error(error);finishTest(1);});
    """
    _run_node(script)


def test_unsaved_editor_refresh_round_trip():
    """New/copy drafts retain edits and overrides without becoming saved configs."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'optimizeDraftStorageKey', 'storeOptimizeDraft', 'captureOptimizeDraftForRefresh',
        'updateOptimizeEditorUrl', 'openEditorWithConfig', 'handleOpenConfigParam')).split('/* ── data-tip')[0]
    from test_remaining_issue_regressions import function
    functions = function('js/editor_shared.js','stringifyNonSecretDraft') + functions
    _run_node("""
const assert=browserAssert;
const storage=new Map();
const listeners={};
const window={PBGuiEditorShared:{stringifyNonSecretDraft},addEventListener:(name,fn)=>{listeners[name]=fn;},location:{href:'http://localhost/main#configs',pathname:'/main'},
 sessionStorage:{setItem:(k,v)=>storage.set(k,v),getItem:k=>storage.get(k),removeItem:k=>storage.delete(k)}};
const history={replaceState:(_,t,p)=>{window.location.href=new URL(p,window.location.href).href;}};
const state={}; let shown,status;
const optimizeEditorAdapter={isV8:true};
const el=()=>({value:'{}'}), _optRawLastApplied='{}';
let reconciled=0;const commitOptimizeEditorChange=()=>{reconciled++};
const deepClone=x=>JSON.parse(JSON.stringify(x));
const normalizeOptimizeEditorPayload=p=>({...p,param_status:{}});
const showStructuredEditor=(config,name,source)=>{shown={config,name};state.editorSourceName=source;};
const editorVisible=()=>true;
const setPageEditorStatus=s=>{status=s;};
let edited={name:'My draft',config:{bot:{long:{test:3}},pbgui:{scenario_template:{parameters:{windows:[{start:'2020-01-01'}]}}}}};
const collectEditorConfig=()=>edited;
const handleError=e=>{throw e;};
"""+functions+"""
(async()=>{
openEditorWithConfig({config:{bot:{}},override_configs:{ETH:{bot:{long:{test:1}}}}},'Copy','');
assert.equal(new URL(window.location.href).searchParams.get('open_draft'),'1');
listeners.beforeunload();
assert.equal(reconciled,1);
await handleOpenConfigParam();
assert.deepEqual(shown,edited);
assert.equal(state.editorOverrideConfigs.ETH.bot.long.test,1);
assert.equal(storeOptimizeDraft({config:{api_key:'must-not-store'}}),false);
assert.equal(storage.size,0);
assert.match(status,/recovery unavailable/);
updateOptimizeEditorUrl('Saved',null);
assert.equal(new URL(window.location.href).searchParams.has('open_draft'),false);
})().catch(e=>{console.error(e);finishTest(1);});
""")
    assert "removeItem(optimizeDraftStorageKey())" in _page_function(page, 'closeEditor')


def test_cpu_pareto_population_cannot_override_gpu_auto_and_legacy_gpu_stays_visible() -> None:
    """CPU→GPU→Vast clears inherited sizing; explicit GPU values migrate visibly."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'optimizeGpuEditorSettings', 'collectOptimizeGpuSettings', 'collectOptimizeCpuCount',
    ))
    _run_node(textwrap.dedent(f"""
        const assert=browserAssert;
        const optimizeEditorAdapter={{isV8:true}};
        const deepClone=value=>JSON.parse(JSON.stringify(value));
        const normalizeOptimizeBackendValue=value=>value;
        const optimizeGpuDefaults=()=>({{auto_lean_parallelism:true,population_size:null,batch_size:null,
          max_dispatch_candidate_bars:null}});
        const nodes={{'opted-opt-backend':{{value:'pymoo'}},'opted-execution':{{value:'local'}},
          'opted-gpu-auto-lean':{{checked:true}},'opted-gpu-population-size':{{value:''}},
          'opted-gpu-batch-size':{{value:''}},'opted-gpu-max-dispatch-bars':{{value:''}},
          'opted-gpu-halving-enabled':{{checked:false}}}};
        const el=id=>nodes[id];
        const toNullableNumber=value=>value===''||value==null?null:Number(value);
        const optimizeCpuCountLimit=()=>6;
        {functions}
        const cpu={{backend:'pymoo',population_size:286,n_cpus:15,gpu:optimizeGpuDefaults()}};
        const before=deepClone(cpu);
        assert.equal(optimizeGpuEditorSettings(cpu).population_size,null);
        collectOptimizeGpuSettings(cpu,true);
        assert.equal(cpu.population_size,286); // CPU controls retain their own population.
        nodes['opted-opt-backend'].value='gpu';
        cpu.backend='gpu';
        collectOptimizeGpuSettings(cpu,true);
        assert.equal(cpu.population_size,null);
        assert.equal(cpu.gpu.population_size,null);
        nodes['opted-execution'].value='vast';
        cpu.n_cpus=collectOptimizeCpuCount(cpu.n_cpus,'gpu',true);
        collectOptimizeGpuSettings(cpu,true);
        assert.equal(cpu.n_cpus,null);
        assert.equal(cpu.population_size,null);
        assert.equal(cpu.gpu.population_size,null);
        assert.equal(cpu.gpu.batch_size,null);
        // A selected GPU population wins and survives save/reopen.
        nodes['opted-gpu-population-size'].value='4096';
        collectOptimizeGpuSettings(cpu,true);
        assert.equal(cpu.gpu.population_size,4096);
        assert.equal(optimizeGpuEditorSettings(JSON.parse(JSON.stringify(cpu))).population_size,4096);
        // Existing GPU configs with an outer value must display that value, never fake Auto.
        const legacy={{backend:'gpu',population_size:286,gpu:optimizeGpuDefaults()}};
        const legacyBefore=deepClone(legacy);
        const displayed=optimizeGpuEditorSettings(legacy);
        assert.equal(displayed.population_size,286);
        assert.deepEqual(legacy,legacyBefore);
        nodes['opted-gpu-population-size'].value=String(displayed.population_size);
        collectOptimizeGpuSettings(legacy,true);
        assert.equal(legacy.population_size,null);
        assert.equal(legacy.gpu.population_size,286);
        nodes['opted-gpu-population-size'].value='';
        collectOptimizeGpuSettings(legacy,true);
        assert.equal(optimizeGpuEditorSettings(legacy).population_size,null);
        // A specific GPU value takes precedence over an older outer fallback.
        assert.equal(optimizeGpuEditorSettings({{backend:'gpu',population_size:286,
          gpu:{{population_size:2048}}}}).population_size,2048);
        nodes['opted-execution'].value='local';
        assert.throws(()=>collectOptimizeCpuCount(15,'gpu',true),/host limit of 6/);
        assert.equal(before.population_size,286);
    """))
    assert "var gpu = optimizeGpuEditorSettings(optimize);" in _page_function(page, 'populateOptimizeGpuSettings')


def test_local_cpu_preference_survives_cloud_save_reopen_and_return() -> None:
    """Separate persistent editor preference from automatic Vast execution CPUs."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'optimizeLocalCpuValue', 'collectOptimizeCpuSettings', 'collectOptimizeCpuCount',
    ))
    _run_node(textwrap.dedent(f"""
        const assert=browserAssert;
        const optimizeEditorAdapter={{isV8:true}};
        const node={{value:'local'}};
        const el=id=>id==='opted-execution'?node:null;
        const normalizeOptimizeBackendValue=x=>x;
        const optimizeCpuCountLimit=()=>6;
        {functions}
        const cfg={{optimize:{{backend:'pymoo',n_cpus:6}},pbgui:{{execution:'local'}}}};
        node.value='vast';
        cfg.optimize.backend='gpu';
        collectOptimizeCpuSettings(cfg,6,'gpu',true);
        cfg.pbgui.execution='vast';
        assert.equal(cfg.optimize.n_cpus,null);
        assert.equal(cfg.pbgui.local_n_cpus,6);
        const reopened=JSON.parse(JSON.stringify(cfg));
        assert.equal(optimizeLocalCpuValue(reopened),6);
        node.value='local';
        reopened.optimize.backend='pymoo';
        collectOptimizeCpuSettings(reopened,optimizeLocalCpuValue(reopened),'pymoo',true);
        reopened.pbgui.execution='local';
        assert.equal(reopened.optimize.n_cpus,6);
        assert.equal(optimizeLocalCpuValue(JSON.parse(JSON.stringify(reopened))),6);
        // Older Vast configs import their prior local value without mutating the source.
        const legacy={{optimize:{{backend:'gpu',n_cpus:128}},pbgui:{{execution:'vast'}}}};
        assert.equal(optimizeLocalCpuValue(legacy),128);
        assert.equal(legacy.pbgui.local_n_cpus,undefined);
        node.value='vast';
        collectOptimizeCpuSettings(legacy,optimizeLocalCpuValue(legacy),'gpu',true);
        assert.equal(legacy.optimize.n_cpus,null);
        assert.equal(legacy.pbgui.local_n_cpus,128);
        assert.equal(optimizeLocalCpuValue(JSON.parse(JSON.stringify(legacy))),128);
        node.value='local';
        assert.throws(()=>collectOptimizeCpuSettings(legacy,128,'gpu',true),/host limit of 6/);
        assert.equal(legacy.pbgui.local_n_cpus,128); // No silent clamping.
        node.value='vast';
        for(const value of [0,-1,1.5,'NaN','Infinity']) {{
          assert.throws(()=>collectOptimizeCpuSettings(legacy,value,'gpu',true),/positive integer/);
        }}
        collectOptimizeCpuSettings(legacy,'','gpu',true);
        assert.equal(legacy.optimize.n_cpus,null);
        assert.equal(legacy.pbgui.local_n_cpus,undefined);
        // Explicit local CPU JSON edits override an older editor preference.
        assert.equal(optimizeLocalCpuValue({{optimize:{{n_cpus:3}},
          pbgui:{{execution:'local',local_n_cpus:6}}}}),3);
    """))
    assert 'optimizeLocalCpuValue(cfg)' in _page_function(page, 'populateOptimizeEditor')
    assert 'optimizeLocalCpuValue(cfg)' in _page_function(page, 'buildOptimizeEditorHtml')
    assert 'collectOptimizeCpuSettings(cfg,' in _page_function(page, 'collectEditorConfig')


@pytest.mark.parametrize('version,count,tolerance', [('v8', 512, 0.25), ('v9', 32768, 0.2)])
def test_local_convergence_native_defaults_and_explicit_override(version, count, tolerance):
    """Actual shared controls show generation defaults and retain saved short windows."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    adapter = (ROOT / 'frontend/js/optimize_editor_adapter.js').read_text()
    source = _page_function(page, 'renderLocalConvergenceControls')
    _run_node('const window={};' + adapter + '\n' + f"const OPTIMIZE_VERSION={json.dumps(version)};" + """
const optimizeEditorAdapter=window.PBGuiOptimizeEditorAdapter.create(OPTIMIZE_VERSION);
const fieldSelect2=()=>'';
const fieldNumber2=(id,label,value)=>`${id}:${value};`;
""" + source + f"""
const html=renderLocalConvergenceControls({{pbgui:{{optimize_runtime:{{convergence_min_exact:null,convergence_patience:null}}}}}});
browserAssert.ok(html.includes('opted-convergence-min:{count};'));
browserAssert.ok(html.includes('opted-convergence-patience:{count};'));
browserAssert.ok(html.includes('opted-convergence-tolerance:{tolerance};'));
const explicit=renderLocalConvergenceControls({{pbgui:{{optimize_runtime:{{convergence_config:{{convergence_patience:512}}}}}}}});
browserAssert.ok(explicit.includes('opted-convergence-patience:512;'));
""")


def test_local_convergence_controls_round_trip_and_pb7_isolation():
    """Local detector fields survive collection without touching rental or PB7 settings."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    source = '\n'.join(_page_function(page, name) for name in (
        'renderLocalConvergenceControls', 'collectLocalConvergence', 'renderLocalConvergence'))
    adapter = (ROOT / 'frontend/js/optimize_editor_adapter.js').read_text()
    _run_node('const window={};' + adapter + """
const OPTIMIZE_VERSION='v8';
const assert=browserAssert;
const optimizeEditorAdapter={isV8:true};
const ensureObjectSection=(obj,key)=>obj[key]||(obj[key]={});
const nodes={}; const el=id=>nodes[id];
const fieldSelect2=(id,label,options,value)=>`${id}:${label}:${value}`;
const fieldNumber2=(id,label,value)=>`${id}:${label}:${value}`;
for(const [id,value] of [['enabled','true'],['min','256'],['patience','128'],['tolerance','0.25']])
 nodes['opted-convergence-'+id]={value};
for(const id of ['local-convergence','local-convergence-phase','local-convergence-progress',
 'local-convergence-improvement','local-convergence-checked','local-convergence-reason'])nodes[id]={};
"""+source+"""
const config={pbgui:{vast:{convergence_enabled:false},optimize_runtime:{mode:'fresh'}}};
collectLocalConvergence(config,true);
const reopened=JSON.parse(JSON.stringify(config));
assert.equal(reopened.pbgui.optimize_runtime.convergence_config.convergence_enabled,true);
assert.equal(reopened.pbgui.vast.convergence_enabled,false);
assert.match(renderLocalConvergenceControls(reopened),/Minimum exact evaluations:256/);
for(const bad of ['NaN','Infinity','0','10.1']){
 nodes['opted-convergence-tolerance'].value=bad;
 assert.throws(()=>collectLocalConvergence(config,true),/Invalid convergence_tolerance_pct/);
}
renderLocalConvergence({convergence:{phase:'waiting',reason:'Unsupported objectives',checked_exact:256}});
assert.equal(nodes['local-convergence-reason'].textContent,'Unsupported objectives');
renderLocalConvergence(null);assert.equal(nodes['local-convergence'].hidden,true);
optimizeEditorAdapter.isV8=false;
assert.equal(renderLocalConvergenceControls(reopened),'');
collectLocalConvergence({},true); // PB7 never reads these controls.
renderLocalConvergence({convergence:{phase:'tracking'}});
assert.equal(nodes['local-convergence'].hidden,true);
""")
    assert 'collectLocalConvergence(cfg, strict)' in _page_function(page, 'collectEditorConfig')
    assert 'renderLocalConvergence(status)' in _page_function(page, 'renderOptimizeLogDashboard')


def test_start_lookup_signature_tracks_effective_config() -> None:
    """Key ordering and PBGui metadata are ignored; all PB8 inputs remain guarded."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    function = _page_function(page, 'optimizeOhlcvStartLookupSignature')
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        {function}
        const config = {{backtest:{{start_date:'2021-04-20',end_date:'2026-07-21',exchanges:['binance','bybit'],ohlcv_source_dir:'source',coin_sources:{{HYPE:'source'}}}},
          live:{{approved_coins:{{long:['HYPE'],short:[]}},ignored_coins:{{long:[],short:[]}},minimum_coin_age_days:0}},
          bot:{{long:{{ema_span_0:10}},short:{{}}}},pbgui:{{tags:['a']}}}};
        const sig=optimizeOhlcvStartLookupSignature(config);
        const reordered={{pbgui:{{tags:['b']}},bot:{{short:{{}},long:{{ema_span_0:10}}}},live:config.live,backtest:config.backtest}};
        assert.equal(sig,optimizeOhlcvStartLookupSignature(reordered));
        for (const path of [['backtest','start_date'],['backtest','end_date'],['backtest','exchanges'],
          ['backtest','ohlcv_source_dir'],['backtest','coin_sources'],['live','approved_coins'],
          ['live','ignored_coins'],['live','minimum_coin_age_days'],['bot','long']]) {{
          const changed=structuredClone(config); changed[path[0]][path[1]]='changed';
          assert.notEqual(sig,optimizeOhlcvStartLookupSignature(changed),path.join('.'));
        }}
    """))


def _start_lookup_sync_harness(page: str) -> str:
    """Exercise the PB8 event coordinator with isolated config and textarea views."""
    adapter = (ROOT / 'frontend/js/optimize_editor_adapter.js').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'optimizeOhlcvStartLookupSignature', 'mergeOptimizeEditorChanges',
        'cancelOptimizeEditorSync', 'refreshOptimizeFixedEffectiveValues', 'commitOptimizeEditorChange', 'recordOptimizeEditorChange',
        'reconcileOptimizeEditorSync', 'scheduleOptimizeEditorReconciliation',
        'scheduleRawJsonEditorSync', 'scheduleStructuredEditorSync', 'collectOptimizeStartLookupConfig'))
    return """
const assert=browserAssert;
const window={};
""" + adapter + """
let optimizeEditorAdapter=window.PBGuiOptimizeEditorAdapter.create('v8');
const baseline={backtest:{start_date:'2021-04-20',starting_balance:1000},bot:{long:{ema:1}},pbgui:{tags:['before']}};
let structured,raw,bot,tags,_optRawLastApplied,_optStructuredBaseline;
let _optRawEditorSyncing=false,_optStructuredEditorSyncing=false,_optRawNeedsRender=false;
let _optRawCoordTimer=null,_optStructuredCoordTimer=null,_optEditorSyncGeneration=0,_optEditorSyncError='';
const state={},status={textContent:'',style:{}};
const _optEditorSyncConflictText='Raw JSON and structured editor have conflicting edits. Resolve the differing values and retry.';
const setOptimizeStartDateStatus=text=>status.textContent=text,deepClone=x=>structuredClone(x);
const el=id=>id==='opted-raw-json'?raw:id==='opted-bot-long'?bot:status;
const validateRawJson=s=>{try{return {parsed:JSON.parse(s)}}catch(e){return {error:true}}};
const setRawJsonValidationError=()=>{};
const validateJsonFieldTextarea=n=>{try{let v=JSON.parse(n.value);return {error:!v||Array.isArray(v)||typeof v!=='object'}}catch(e){return {error:true}}};
const getOptimizeJsonFieldIds=()=>['opted-bot-long'];
const collectEditorConfig=base=>{let c=deepClone(base||JSON.parse(raw.value));c.backtest={...c.backtest,...structured};c.bot.long=JSON.parse(bot.value);c.pbgui.tags=deepClone(tags);return {name:'Test',config:c}};
const captureOptimizeRawAnchor=()=>null,restoreOptimizeRawAnchor=()=>{},autoResizeTa=()=>{},_optJsonSync={cancel(){}};
const optSyncEditorFromParsed=(name,c)=>{state.editorLastConfig=deepClone(c);structured=deepClone(c.backtest);bot.value=JSON.stringify(c.bot.long);tags=deepClone(c.pbgui.tags);_optStructuredBaseline=deepClone(c)};
function reset(){structured=deepClone(baseline.backtest);bot={value:JSON.stringify(baseline.bot.long)};tags=deepClone(baseline.pbgui.tags);raw={value:JSON.stringify(baseline)};_optRawLastApplied=raw.value;_optStructuredBaseline=deepClone(baseline);state.editorLastConfig=deepClone(baseline)}
""" + functions


def test_start_lookup_flushes_raw_and_rejects_invalid_or_busy_edits() -> None:
    """Ordered user deltas converge; older callbacks cannot replay previous values."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    _run_node(_start_lookup_sync_harness(page) + """
(async()=>{
 for(const rawFirst of [true,false]) for(const timer of [false,true]){
  reset();
  const editRaw=()=>{let c=JSON.parse(raw.value);c.backtest.starting_balance=2345;raw.value=JSON.stringify(c);scheduleRawJsonEditorSync()};
  const editForm=()=>{structured.start_date='2022-02-02';tags=['edited'];scheduleStructuredEditorSync()};
  if(rawFirst){editRaw();editForm()}else{editForm();editRaw()}
  if(timer)await new Promise(r=>setTimeout(r,320));
  const c=await collectOptimizeStartLookupConfig();
  assert.equal(c.backtest.starting_balance,2345);assert.equal(c.backtest.start_date,'2022-02-02');assert.deepEqual(c.pbgui.tags,['edited']);
  assert.deepEqual(JSON.parse(raw.value),state.editorLastConfig);
 }
 reset();let c=JSON.parse(raw.value);c.backtest.starting_balance=2345;raw.value=JSON.stringify(c);scheduleRawJsonEditorSync();
 structured.starting_balance=3456;scheduleStructuredEditorSync();
 c=JSON.parse(raw.value);c.backtest.start_date='2023-03-03';raw.value=JSON.stringify(c);scheduleRawJsonEditorSync();
 assert.equal((await collectOptimizeStartLookupConfig()).backtest.starting_balance,3456);
 scheduleOptimizeEditorReconciliation(false);structured.starting_balance=4567;scheduleStructuredEditorSync();
 await new Promise(r=>setTimeout(r,320));assert.equal(JSON.parse(raw.value).backtest.starting_balance,4567);
 _optRawEditorSyncing=true;await assert.rejects(collectOptimizeStartLookupConfig(),/still synchronizing/);
 _optRawEditorSyncing=false;raw.value='{';scheduleRawJsonEditorSync();
 structured.start_date='2024-04-04';scheduleStructuredEditorSync();
 assert.equal(raw.value,'{');assert.match(status.textContent,/Raw JSON is invalid/);
 await assert.rejects(collectOptimizeStartLookupConfig(),/Raw JSON is invalid/);
})().catch(e=>{console.error(e);finishTest(1)});
""")


def test_start_lookup_keeps_invalid_bot_json_when_raw_sync_is_pending() -> None:
    """Invalid bot text blocks apply; the newest valid correction updates both views."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    _run_node(_start_lookup_sync_harness(page) + """
(async()=>{
 reset();bot.value='{';let c=JSON.parse(raw.value);c.bot.long.ema=2;raw.value=JSON.stringify(c);scheduleRawJsonEditorSync();
 scheduleStructuredEditorSync();await new Promise(r=>setTimeout(r,320));assert.equal(bot.value,'{');
 await assert.rejects(collectOptimizeStartLookupConfig(),/Invalid JSON in bot-long/);
 bot.value='[]';await assert.rejects(collectOptimizeStartLookupConfig(),/Invalid JSON in bot-long/);
 bot.value='{"ema":3}';scheduleStructuredEditorSync();
 assert.equal(JSON.parse(raw.value).bot.long.ema,3);assert.equal((await collectOptimizeStartLookupConfig()).bot.long.ema,3);
 assert.equal(bot.value,'{"ema":3}');assert.equal(status.textContent,'');
})().catch(e=>{console.error(e);finishTest(1)});
""")


def test_pb7_editor_sync_retains_existing_debounce() -> None:
    """The PB8 coordinator leaves PB7 on its existing delayed shared controller."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    _run_node(_start_lookup_sync_harness(page) + """
(async()=>{
 reset();optimizeEditorAdapter=window.PBGuiOptimizeEditorAdapter.create('v7');let applied=0;
 _optJsonSync.applyStructured=()=>{applied++;let c=collectEditorConfig(null).config;raw.value=JSON.stringify(c);_optRawLastApplied=raw.value;return c};
 structured.start_date='2022-02-02';scheduleStructuredEditorSync();
 assert.equal(applied,0);assert.equal(JSON.parse(raw.value).backtest.start_date,'2021-04-20');
 await new Promise(r=>setTimeout(r,320));
 assert.equal(applied,1);assert.equal(JSON.parse(raw.value).backtest.start_date,'2022-02-02');
})().catch(e=>{console.error(e);finishTest(1)});
""")


def test_readiness_waits_for_editor_reconciliation_and_rejects_conflicts() -> None:
    """Readiness sends reconciled values and does not fall back after a conflict."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    function = _page_function(page, 'getOptimizeOhlcvPreflightPayload')
    _run_node(textwrap.dedent(f"""
        const assert=browserAssert;
        const state={{editorLastConfig:{{backtest:{{start_date:'2021-04-20'}}}}}};
        const deepClone=x=>structuredClone(x);
        let conflict=false, reconciled=false, collected=0;
        function cancelOptimizeEditorSync() {{}}
        async function reconcileOptimizeEditorSync() {{
          await Promise.resolve();
          if (conflict) throw new Error('conflicting edits');
          reconciled=true;
        }}
        function collectEditorConfig() {{
          assert.equal(reconciled,true);collected++;
          return {{config:{{backtest:{{start_date:'2022-02-02'}}}}}};
        }}
        {function}
        (async()=>{{
          assert.equal((await getOptimizeOhlcvPreflightPayload()).config.backtest.start_date,'2022-02-02');
          conflict=true;reconciled=false;
          await assert.rejects(getOptimizeOhlcvPreflightPayload(),/conflicting edits/);
          assert.equal(collected,1);
        }})().catch(e=>{{console.error(e);finishTest(1);}});
    """))


def test_start_lookup_status_is_bounded_and_text_only() -> None:
    """Terminal lookup text is bounded and displayed through textContent."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    function = _page_function(page, 'setOptimizeStartDateStatus')
    _run_node(textwrap.dedent(f"""
        const assert=browserAssert;
        const status={{textContent:'',style:{{}}}}; const el=()=>status;
        {function}
        setOptimizeStartDateStatus('<img onerror=x>'+ 'a'.repeat(600),'error');
        assert.equal(status.textContent.length,500);
        assert.ok(status.textContent.startsWith('<img onerror=x>'));
        setOptimizeStartDateStatus(''); assert.equal(status.textContent,'');
    """))


def test_start_lookup_applies_or_rejects_and_retry_replaces_status() -> None:
    """Success, partial coverage, stale and missing results keep the right date and status."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'optimizeOhlcvStartLookupSignature', 'applyOptimizeStartDateResult', 'setOptimizeStartDateStatus'))
    _run_node(textwrap.dedent(f"""
        const assert=browserAssert;
        let config={{backtest:{{start_date:'2021-04-20'}},pbgui:{{tags:['a']}}}};
        const input={{value:'2021-04-20',dataset:{{}}}}, status={{textContent:'',style:{{}}}};
        const el=id=>id==='opted-start-date'?input:status;
        const collectOptimizeStartLookupConfig=async()=>structuredClone(config);
        const cfgEnsureDateOrder=()=>{{}}, scheduleStructuredEditorSync=()=>{{}};
        let _optOhlcvPreflightController=null, _optOhlcvStartDateRun;
        {functions}
        (async()=>{{
          const run={{mode:'earliest',signature:optimizeOhlcvStartLookupSignature(config)}};
          _optOhlcvStartDateRun=run;
          const options={{earliest:{{available:true,start_date:'2025-01-01'}},known_pair_count:1,pair_count:2}};
          config.pbgui.tags=['b'];
          await applyOptimizeStartDateResult(run,{{result:{{start_date_options:options}}}});
          assert.equal(input.value,'2025-01-01'); assert.match(status.textContent,/Partial coverage/);
          input.value='2021-04-20'; config.backtest.start_date='2022-01-01';
          await applyOptimizeStartDateResult(run,{{result:{{start_date_options:options}}}});
          assert.equal(input.value,'2021-04-20'); assert.match(status.textContent,/changed during lookup/);
          run.signature=optimizeOhlcvStartLookupSignature(config);
          options.earliest={{available:false,detail:'No markets'}}; options.missing_market_pairs=[{{coin:'HYPE',exchange:'binance'}}];
          await applyOptimizeStartDateResult(run,{{result:{{start_date_options:options}}}});
          assert.equal(input.value,'2021-04-20'); assert.match(status.textContent,/HYPE @ binance/);
          options.earliest={{available:true,start_date:'2026-01-01'}};
          await applyOptimizeStartDateResult(run,{{result:{{start_date_options:options}}}});
          assert.equal(input.value,'2026-01-01'); assert.match(status.textContent,/succeeded/);
        }})().catch(e=>{{console.error(e);finishTest(1);}});
    """))


def test_start_lookup_late_post_is_stopped_after_timeout() -> None:
    """A POST that returns its job ID after the deadline is stopped, not applied."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'setOptimizeStartDateFromOhlcv', 'optimizeStartDateRequestDeadline', 'getOptimizeStartDateController'))
    _run_node(textwrap.dedent(f"""
        const assert=browserAssert;
        let timers=new Map(), seq=0, resolvePost, deleted=[], status='';
        const window={{setTimeout(fn){{timers.set(++seq,fn);return seq;}},clearTimeout(id){{timers.delete(id);}}}};
        let _optOhlcvStartDateRun=null, _optOhlcvStartDateRequestId=0;
        {(ROOT / 'frontend/js/ohlcv_start_dates.js').read_text()}
        const PBGuiOhlcvStartDates=window.PBGuiOhlcvStartDates;
        let _optStartDateController=null, _optOhlcvStartDatePollTimer=null;
        const el=()=>({{style:{{}}}}), applyOptimizeStartDateResult=()=>{{}};
        const optimizeEditorAdapter={{isV8:true}};
        const setOptimizeStartDateStatus=x=>{{status=x;}}, setOptimizeStartDateControlsRunning=()=>{{}},
          renderOptimizeStartDateProgress=()=>{{}}, editorVisible=()=>true,
          collectOptimizeStartLookupConfig=async()=>({{backtest:{{}}}}), optimizeOhlcvStartLookupSignature=()=>'',
          scheduleOptimizeStartDatePoll=()=>{{throw Error('must not poll');}},
          clearOptimizeStartDateProgress=()=>{{_optOhlcvStartDateRun=null;}};
        const apiFetch=(path,opts)=>opts.method==='POST'?new Promise(r=>resolvePost=r)
          :(deleted.push(path),Promise.resolve({{status:'stopped'}}));
        {functions}
        (async()=>{{
          const pending=setOptimizeStartDateFromOhlcv('earliest',{{}});
          await Promise.resolve(); await Promise.resolve();
          [...timers.values()][0](); await pending;
          assert.match(status,/timed out/); assert.equal(_optOhlcvStartDateRun,null);
          resolvePost({{job_id:'late'}}); await Promise.resolve(); await Promise.resolve();
          assert.deepEqual(deleted,['/ohlcv-start-dates/late']);
        }})().catch(e=>{{console.error(e);finishTest(1);}});
    """))


def test_long_only_selection_survives_async_symbol_rebuild() -> None:
    """Real symbol loading preserves HYPE long-only across both rebuilds and sync."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join(_page_function(page, name) for name in (
        'loadOptSymbols', 'optRebuildMs', 'collectApprovedCoinsFromMs', 'optimizeOhlcvStartLookupSignature',
        'mergeOptimizeEditorChanges'))
    _run_node(textwrap.dedent(f"""
        const assert=browserAssert;
        let resolveCoins, _optSymbolsLoadSeq=0, _optMarketStatusVerified=false, _optMarketLabels={{}}, _optStructuredEditorSyncing=false;
        const selected={{'ms-opt-exchanges':['binance','bybit']}};
        const _optMsController={{rebuild:(id,options,values)=>selected[id]=values.slice(),applyCoinStatus:()=>{{}}}};
        const optimizeEditorAdapter={{isV8:true}}, toast=()=>{{}}, captureOptimizeRawAnchor=()=>null,
          restoreOptimizeRawAnchor=()=>{{}}, uniqStrings=x=>[...new Set(x.filter(Boolean))],
          coinSideSelection=(x,s)=>x&&x[s]||[], currentMultiselectValues=(id,f)=>selected[id]||f,
          optGetMs=id=>selected[id]||[], scheduleStructuredEditorSync=()=>{{}};
        const optFetchV7Json=path=>path==='/coins/status'?new Promise(r=>resolveCoins=r):Promise.resolve({{tags:[]}});
        {functions}
        (async()=>{{
          const config={{backtest:{{exchanges:['binance','bybit']}},live:{{approved_coins:{{long:['HYPE'],short:[]}},ignored_coins:{{long:[],short:[]}}}}}};
          const sig=optimizeOhlcvStartLookupSignature(config);
          const pending=loadOptSymbols(config,{{preferConfigValues:true}});
          assert.deepEqual(collectApprovedCoinsFromMs(),config.live.approved_coins);
          resolveCoins({{symbols:['HYPE'],catalog:[],statuses:{{}}}}); await pending;
          scheduleStructuredEditorSync();
          const after={{...config,live:{{...config.live,approved_coins:collectApprovedCoinsFromMs()}}}};
          assert.equal(optimizeOhlcvStartLookupSignature(after),sig);
          const incoming=structuredClone(config);incoming.backtest.starting_balance=2345;
          assert.deepEqual(mergeOptimizeEditorChanges(config,after,config,incoming),incoming);
        }})().catch(e=>{{console.error(e);finishTest(1);}});
    """))


def test_approved_coin_tooltips_explain_empty_sides() -> None:
    """Both side selectors explain that an empty side is disabled."""
    page = (ROOT / 'frontend/v7_optimize.html').read_text()
    for side in ('long', 'short'):
        assert f'Coins approved for {side} trading. An empty side is disabled.' in page


def test_pb8_runtime_warning_recovers_without_replaying_initialization() -> None:
    """Retry transient metadata failures, coalesce requests and ignore disposed views."""
    page = (ROOT / "frontend/v7_optimize.html").read_text()
    function = _page_function(page, "recoverPb8RuntimeWarning")
    _run_node(textwrap.dedent(f"""
        const assert = browserAssert;
        const window = {{setTimeout, clearTimeout}};
        const optimizeEditorAdapter = {{isV8:true, metadataPath:'/metadata'}};
        let warning=true, resolve, calls=0, applied=0, settings=0, configs=0;
        const state = {{settingsDisposed:false,settingsLifecycle:0}};
        const document = {{body:{{classList:{{contains:()=>warning}}}}}};
        function apiFetch() {{calls++;return new Promise(r=>{{resolve=r;}});}}
        function applyOptimizeMetadata() {{applied++;warning=false;}}
        async function loadSettings() {{settings++;}}
        async function loadConfigs(force,preserve) {{assert.equal(preserve,true);configs++;}}
        function handlePb8RuntimeUnavailable() {{return true;}}
        {function}
        (async()=>{{
          let first=recoverPb8RuntimeWarning();
          await recoverPb8RuntimeWarning(); assert.equal(calls,1);
          resolve({{}});await first;
          assert.equal(applied,1);assert.equal(settings,1);assert.equal(configs,1);
          await recoverPb8RuntimeWarning();assert.equal(calls,1);
          warning=true;first=recoverPb8RuntimeWarning();
          state.settingsLifecycle++;resolve({{}});await first;
          assert.equal(applied,1);assert.equal(configs,1);
          state.settingsDisposed=true;
          await recoverPb8RuntimeWarning();assert.equal(calls,2);
        }})().catch(error=>{{console.error(error);finishTest(1);}});
    """))
    assert 'recoverPb8RuntimeWarning();' in _page_function(page, 'scheduleOptimizeLiveResults')
    assert 'state.runtimeRecoveryRequest.controller.abort()' in _page_function(page, 'attachEventHandlers')
