"""PB9 optimizer research ranks measured settings independently of the bot incumbent."""
import asyncio
import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.loops.loop_runtime import LoopRuntime
from backend.loops.pb8_loop_bounds import active_ranges
from backend.loops.pb8_loop_controller import LoopController
from backend.loops.pb8_loop_research import (enabled, experiment_plan, experiment_signature,
                               recommendation_configs, validate_assessment)
from backend.loops.pb8_loop_store import fresh_optimizer_config
from tests.test_pb8_loop_optimizer import FakeBackend, settings
from tests.test_pb9_ai_loops import native_config

METRIC = 'cagr_fraction_strategy_equity'
OWNER = 'a' * 32


@pytest.fixture
def native_research(tmp_path, monkeypatch, native_config):
    """Use native shapes with isolated storage and no native process, provider or rental."""
    source = fresh_optimizer_config(native_config)
    source['bot']['portfolio']['strategy_kind'] = 'ema_anchor'
    source['bot']['global']['strategy']['ema_anchor'] = {'base_qty_fraction': .1, 'ema_span_0_minutes': 600}
    source['optimize'].update(backend='gpu', iters=16384, limits=[],
        bounds={'global': {'strategy': {'ema_anchor': {'base_qty_fraction': [.01, .2]}},
                          'risk': {'total_wallet_exposure_limit_ratio': [1, 2]}},
                'portfolio': {'risk': {'loss_realization': {'memory_ema_span_minutes': [1000, 2000]}}}})
    api = SimpleNamespace(prepare_pb8_config=lambda config: copy.deepcopy(config),
                          native=SimpleNamespace(metadata=lambda: {'scoring': {
                              'metrics': [METRIC], 'reducers': ['min', 'mean', 'max']}}))
    monkeypatch.setattr(LoopRuntime, 'api', lambda self, *args: api)
    monkeypatch.setattr(LoopRuntime, 'prepare', lambda self, config: copy.deepcopy(config))
    monkeypatch.setattr('backend.vast.vast_pb9.validate', lambda *args, **kwargs: [])
    class Backend(FakeBackend):
        """Preparation keeps provenance while execution remains entirely synthetic."""
        def initial(self, name, options, bundle=None):
            """Return the reviewed native source independently of saved production configs."""
            config = copy.deepcopy(source)
            config['optimize']['backend'] = 'pymoo' if options['execution'] == 'cpu' else 'gpu'
            return config, {}, {'pb8': 'b' * 40, 'runtime': 'v9'}, [], copy.deepcopy(source['backtest'])
    controller = LoopController(tmp_path, backend=Backend(),
                                ai=SimpleNamespace(preflight=AsyncMock()), runtime='v9')
    options = settings(execution='gpu', run_limit_mode='iters', run_iters=16384,
                       hsl_mode='off', goals={'direction': 'long', 'coins': ['HYPE'], 'presets': ['gain']})
    # Keep source HSL pins identical to the reviewed settings contract.
    from backend.loops.pb9_loop_policy import hsl_policy, initial_goals
    initial_goals(source, options)
    hsl_policy(options, source, apply=True)
    return SimpleNamespace(controller=controller, options=options, source=source)


def create(env, execution='gpu'):
    """Create a queued run without starting its controller or any backend."""
    options = copy.deepcopy(env.options)
    options['execution'] = execution
    row = asyncio.run(env.controller.create(OWNER, options, queued=True))
    return env.controller.store.update(OWNER, row['id'], lambda value: value.update(
        ai_model_profile={'context': 4_000_000, 'page_tokens': 1500, 'output_tokens': 1000}))


@pytest.mark.parametrize('execution,research', [('gpu', True), ('vast', True), ('cpu', False)])
def test_new_native_loops_activate_research_at_supported_backends(native_research, execution, research):
    """PB9 GPU/Vast match PB8 research; CPU keeps its existing decision contract."""
    row = create(native_research, execution)
    assert enabled(row) is research
    assert row['status'] == 'queued' and not row['jobs']
    from backend.loops.pb8_loop_ai_v2 import decision_instructions
    assert ('Optimizer research v1' in decision_instructions(row)) is research


@pytest.mark.parametrize('execution', ['gpu', 'vast'])
def test_native_research_never_reuses_pb8_proxy_exact_artifacts(native_research, execution):
    """PB9 must retain independent CPU validation even when its execution is Vast."""
    from backend.loops.pb8_loop_native import enabled as native_cpu_reuse
    row = create(native_research, execution)
    assert enabled(row)
    assert not native_cpu_reuse(row)
    from backend.loops.pb8_loop_ai_v2 import decision_instructions
    assert 'Vast research fast path:' not in decision_instructions(row)


@pytest.mark.parametrize('scope', ['global', 'portfolio', 'long'])
def test_effective_native_bounds_changes_are_distinct_experiments(native_research, scope):
    """Global/Portfolio inheritance and explicit active-side bounds cannot collapse to one signature."""
    row = create(native_research)
    before = copy.deepcopy(row['initial_config'])
    if scope == 'long':
        before['optimize']['bounds']['long'] = {'strategy': {'ema_anchor': {'base_qty_fraction': [.01, .2]}}}
    after = copy.deepcopy(before)
    target = after['optimize']['bounds'][scope]
    if scope == 'portfolio':
        target['risk']['loss_realization']['memory_ema_span_minutes'][1] = 3000
    else:
        target['strategy']['ema_anchor']['base_qty_fraction'][1] = .15
    assert experiment_signature(row, before) != experiment_signature(row, after)
    row['jobs'] = [{'kind': 'optimizer', 'config': before}]
    assert experiment_plan(row, after, {}, {'purpose': 'explore', 'budget_fraction': 1})['budget']['value'] == 16384


@pytest.mark.parametrize('edit', ['inactive_side', 'inactive_strategy', 'disabled_hsl', 'seed', 'reference_bot', 'forager'])
def test_inactive_or_random_native_edits_do_not_authorize_repetition(native_research, edit):
    """Fresh randomness and irrelevant knobs never disguise unchanged effective optimizer settings."""
    row = create(native_research)
    before = row['initial_config']
    after = copy.deepcopy(before)
    bounds = after['optimize']['bounds']
    if edit == 'inactive_side':
        bounds['short'] = {'strategy': {'ema_anchor': {'base_qty_fraction': [.01, .3]}}}
    elif edit == 'inactive_strategy':
        bounds['global']['strategy']['trailing_martingale'] = {'entry_grid_spacing_fraction': [.01, .5]}
    elif edit == 'disabled_hsl':
        bounds['global']['risk']['hsl'] = {'drawdown_threshold_fraction': [.1, .5]}
    elif edit == 'seed':
        after['optimize']['seed'] = 123
    elif edit == 'forager':
        bounds['global']['forager'] = {'volume_ema_span_minutes': [10, 500]}
    else:
        after['bot']['global']['strategy']['ema_anchor']['base_qty_fraction'] = .12
    assert experiment_signature(row, before) == experiment_signature(row, after)
    row['jobs'] = [{'kind': 'optimizer', 'config': before}]
    with pytest.raises(ValueError, match='Unchanged optimizer settings'):
        experiment_plan(row, after, {}, {'purpose': 'explore', 'budget_fraction': 1})


def test_shadowed_shared_bounds_and_fixed_pins_are_not_exploration(native_research):
    """Only remaining active consumers can make a shared or fixed native bound relevant."""
    row = create(native_research)
    config = row['initial_config']
    config['bot']['long']['strategy'] = {'ema_anchor': {'base_qty_fraction': .1}}
    config['optimize']['fixed_runtime_overrides']['bot.portfolio.risk.loss_realization.memory_ema_span_minutes'] = 1500
    ranges = active_ranges(config, row['settings']['goals'])
    assert 'global.strategy.ema_anchor.base_qty_fraction' not in ranges
    assert 'portfolio.risk.loss_realization.memory_ema_span_minutes' not in ranges
    assert ranges['global.risk.total_wallet_exposure_limit_ratio'] == [1, 2]


def test_pinned_ranges_are_experiments_but_not_boundary_pressure(native_research):
    """Changing a fixed search interval is distinct without inventing a boundary distribution."""
    row = create(native_research)
    config = row['initial_config']
    config['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'] = [.1, .1]
    changed = copy.deepcopy(config)
    changed['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'] = [.15, .15]
    assert experiment_signature(row, config) != experiment_signature(row, changed)
    assert 'global.strategy.ema_anchor.base_qty_fraction' not in active_ranges(config, row['settings']['goals'])


def test_explicit_native_hsl_freedom_uses_selected_scope_and_runtime_pins(native_research):
    """Auto HSL changes count only when they alter the effective native controller."""
    row = create(native_research)
    row['settings']['hsl_mode'] = 'auto'
    config = row['initial_config']
    changed = copy.deepcopy(config)
    changed['optimize']['fixed_runtime_overrides']['bot.long.risk.hsl.enabled'] = True
    assert experiment_signature(row, config) != experiment_signature(row, changed)
    row['settings']['hsl_mode'] = 'off'
    assert experiment_signature(row, config) == experiment_signature(row, changed)


def test_native_boundary_pressure_keeps_user_exposure_ceiling_protected(native_research):
    """Native ratio names cannot force an outward experiment beyond the user's ceiling."""
    from backend.loops.pb8_loop_bounds import diagnose
    row = create(native_research)
    row['settings']['goals']['max_twe'] = 2
    row['rubric'] = [{'goal': 'gain', 'metrics': [METRIC], 'direction': 'max', 'target': None}]
    trial = native_research.controller.job(row, 'optimizer', row['initial_config'], {}, 'Exposure bounds',
                                          experiment={'purpose': 'explore', 'budget_fraction': 1})
    candidate = copy.deepcopy(row['initial_config'])
    candidate['bot']['global']['risk']['total_wallet_exposure_limit_ratio'] = 1.99
    row['jobs'] = [trial, {'operation': 'cpu', 'kind': 'validation', 'status': 'completed',
                         'candidate': {'optimizer_job': trial['operation'], 'config': candidate}}]
    diagnosis = diagnose(row, {'cpu': {'per_report': [{METRIC: .3}],
                                      'assessment': {'comparable': True, 'hard_targets_met': True,
                                                     'simulation_complete': True}}})
    signals = [item for item in diagnosis['parameters'] if item['parameter'].endswith('total_wallet_exposure_limit_ratio')]
    assert signals and all(item['protected'] and item['retention_basis'] == 'user_ceiling' for item in signals)


@pytest.mark.parametrize('ceiling_source', ['goals', 'reviewed_template'])
@pytest.mark.parametrize('high', [2, 1.95, 2 - 1e-13])
@pytest.mark.parametrize('scope', ['global', 'long'])
def test_native_boundary_batch_respects_authoritative_twe_ceiling(native_research, ceiling_source, high, scope):
    """A pressured TWE endpoint at/near its ceiling never requires an unsafe batch expansion."""
    from backend.ai.ai_loop_search_limits import validate_exposure_ceiling
    from backend.loops.pb8_loop_bounds import diagnose, validate_response
    from tests.test_ai_loop_windows import plan, request
    row = create(native_research)
    if ceiling_source == 'goals':
        row['settings']['goals']['max_twe'] = 2
    else:
        text = request(dict(plan(), max_twe=2))['text']
        row['settings']['source'] = {'loop_request': {'window_request': text}}
        assert 'max_twe' not in row['settings']['goals']
    row['stagnation'] = 2
    row['rubric'] = [{'goal': 'gain', 'metrics': [METRIC], 'direction': 'max', 'target': None}]
    config = row['initial_config']
    path = scope + '.risk.total_wallet_exposure_limit_ratio'
    config['optimize']['bounds'].setdefault(scope, {}).setdefault('risk', {})['total_wallet_exposure_limit_ratio'] = [.8, high]
    trial = native_research.controller.job(row, 'optimizer', config, {}, 'Exposure bounds',
                                          experiment={'purpose': 'explore', 'budget_fraction': 1})
    candidate = copy.deepcopy(config)
    candidate['bot'].setdefault(scope, {}).setdefault('risk', {})['total_wallet_exposure_limit_ratio'] = high
    # Another pressured endpoint triggers batching even without stagnation.
    candidate['bot']['global']['strategy']['ema_anchor']['base_qty_fraction'] = .2
    row['jobs'] = [trial, {'operation': 'cpu', 'kind': 'validation', 'status': 'completed',
                         'candidate': {'optimizer_job': trial['operation'], 'config': candidate}}]
    before = copy.deepcopy(row)
    diagnosis = diagnose(row, {'cpu': {'per_report': [{METRIC: .3}],
                                      'assessment': {'comparable': True, 'hard_targets_met': True,
                                                     'simulation_complete': True}}})
    signal = next(item for item in diagnosis['parameters'] if item['parameter'] == path)
    capped = high != 1.95
    assert signal['protected'] is capped
    assert signal['batch_recommended'] is not capped
    assert not signal['batch_required']
    assert signal['suggested_endpoint'] <= 2
    if capped:
        assert signal['minimum_adjustment'] == 0
        assert signal['retention_basis'] == 'user_ceiling'
    else:
        assert signal['minimum_adjustment'] == pytest.approx(2 - high)
        assert signal['suggested_endpoint'] == 2
    variant = {'config': copy.deepcopy(config), 'experiment': {'purpose': 'explore'},
               'boundary_response': []}
    for item in diagnosis['parameters']:
        target = variant['config']['optimize']['bounds']
        parts = item['parameter'].split('.')
        for part in parts[:-1]:
            target = target[part]
        if not item['protected']:
            target[parts[-1]][1 if item['edge'] == 'upper' else 0] = item['suggested_endpoint']
        variant['boundary_response'].append({'id': item['id'],
            'action': 'retain' if item['protected'] else 'adjust',
            'reason': 'Respect the hard ceiling while testing the remaining admissible range'})
    validate_response(row, diagnosis, variant)
    validate_exposure_ceiling(variant['config'], 2)
    assert row == before  # Diagnosis and the decision gate never rewrite completed jobs.
    if not capped:
        retained = copy.deepcopy(variant)
        next(item for item in retained['boundary_response'] if item['id'] == signal['id'])['action'] = 'retain'
        retained['config']['optimize']['bounds'][scope]['risk']['total_wallet_exposure_limit_ratio'][1] = high
        validate_response(row, diagnosis, retained)
    unsafe = copy.deepcopy(variant)
    unsafe['config']['optimize']['bounds'][scope]['risk']['total_wallet_exposure_limit_ratio'][1] = 2.12
    with pytest.raises(ValueError, match='ceiling'):
        validate_response(row, diagnosis, unsafe)
    with pytest.raises(ValueError, match='ceiling'):
        validate_exposure_ceiling(unsafe['config'], 2)


def test_native_portfolio_hsl_bounds_follow_effective_scope(native_research):
    """Runtime-pinned native scope excludes unused shared HSL settings from exploration."""
    row = create(native_research)
    config = row['initial_config']
    config['optimize']['fixed_runtime_overrides'].update({
        'bot.portfolio.risk.hsl.scope': 'portfolio', 'bot.portfolio.risk.hsl.enabled': True,
        'bot.long.risk.hsl.enabled': True})
    config['optimize']['bounds']['portfolio']['risk']['hsl'] = {'drawdown_threshold_fraction': [.1, .3]}
    config['optimize']['bounds']['global']['risk']['hsl'] = {'drawdown_threshold_fraction': [.1, .3]}
    ranges = active_ranges(config, row['settings']['goals'])
    assert 'portfolio.risk.hsl.drawdown_threshold_fraction' in ranges
    assert 'global.risk.hsl.drawdown_threshold_fraction' not in ranges


@pytest.mark.parametrize('path,interval', [
    ('global.strategy.ema_anchor.base_qty_fraction', [.01, .2]),
    ('global.strategy.ema_anchor.ema_span_0_minutes', [100, 1000]),
    ('portfolio.risk.loss_realization.memory_ema_span_minutes', [1000, 2000]),
])
@pytest.mark.parametrize('edge', ['lower', 'upper'])
@pytest.mark.parametrize('legacy_diagnosis', [False, True])
def test_any_native_user_constrained_endpoint_can_be_retained(native_research, path, interval, edge, legacy_diagnosis):
    """Free-text limits on arbitrary strategy/risk parameters cannot force an unsafe expansion."""
    from backend.loops.pb8_loop_bounds import diagnose, validate_response
    row = create(native_research)
    row['settings']['goals']['text'] = f'Keep {path} within {interval}; research other optimizer settings.'
    row['stagnation'] = 100
    row['rubric'] = [{'goal': 'gain', 'metrics': [METRIC], 'direction': 'max', 'target': None}]
    config = row['initial_config']
    parts = path.split('.')
    bounds = config['optimize']['bounds']
    for part in parts[:-1]:
        bounds = bounds.setdefault(part, {})
    bounds[parts[-1]] = interval[:]
    trial = native_research.controller.job(row, 'optimizer', config, {}, 'Fixed user bounds',
                                          experiment={'purpose': 'explore', 'budget_fraction': 1})
    candidate = copy.deepcopy(config)
    bot = candidate['bot']
    for part in parts[:-1]:
        bot = bot.setdefault(part, {})
    bot[parts[-1]] = interval[edge == 'upper']
    row['jobs'] = [trial, {'operation': 'cpu', 'kind': 'validation', 'status': 'complete',
                         'candidate': {'optimizer_job': trial['operation'], 'config': candidate}}]
    options = {'cpu': {'per_report': [{METRIC: .3}],
                       'assessment': {'comparable': True, 'hard_targets_met': True, 'simulation_complete': True}}}
    diagnosis = diagnose(row, options)
    signal = next(item for item in diagnosis['parameters'] if item['parameter'] == path)
    assert signal['edge'] == edge and signal['batch_recommended']
    assert not signal['batch_required']
    if legacy_diagnosis:
        diagnosis['version'] = 5
        signal['batch_required'] = True
    before = copy.deepcopy(row)
    variant = {'config': copy.deepcopy(config), 'experiment': {'purpose': 'explore', 'budget_fraction': 1},
               'boundary_response': [{'id': item['id'], 'action': 'retain',
                                      'reason': row['settings']['goals']['text']} for item in diagnosis['parameters']]}
    variant['config']['optimize']['scoring'] = [{'metric': METRIC, 'goal': 'max', 'reducer': 'min'}]
    validate_response(row, diagnosis, variant, stagnation_after=100)
    assert experiment_plan(row, variant['config'], {}, variant['experiment'])['budget']['value'] == 16384
    # Exercise the complete provider-independent decision gate, not just the
    # boundary helper. No model, backend start or persistence is involved.
    from backend.loops.pb8_loop_ai_v2 import validate_decision
    variant.update(overrides={}, reason='Retain the user range and test a different scoring reducer')
    reply = {'winner_operation': None, 'finish': False, 'reason': variant['reason'], 'variants': [variant],
             'optimizer_assessment': {'criteria': [{'metric': METRIC, 'direction': 'max',
                 'reducer': 'mean', 'reason': 'Independent training quality'}],
                 'recommendations': [], 'reason': 'No completed optimizer trial recorded in this isolated fixture'}}
    validated = validate_decision(row, 'evaluate', {'winner_options': {}, 'max_variants': 1,
        'remaining_rounds': 1, 'optimizer_research': {}, 'boundary_diagnostics': diagnosis}, json.dumps(reply))
    assert validated['variants'][0]['config']['optimize']['bounds'] == config['optimize']['bounds']
    # Retention does not authorize repeating identical settings or cosmetic edits.
    with pytest.raises(ValueError, match='Unchanged optimizer settings'):
        experiment_plan(row, config, {}, variant['experiment'])
    assert row == before


def test_native_recommendation_tracks_optimizer_not_unchanged_bot_winner(native_research):
    """Two fixed-budget trials can improve search quality while the baseline bot stays best."""
    env = native_research
    row = create(env)
    row['rubric'] = [{'goal': 'gain', 'metrics': [METRIC], 'direction': 'max', 'target': None}]
    observations = []
    optimizers = []
    for index, value in enumerate((.2, .4)):
        row['round'] = index
        source = copy.deepcopy(row['initial_config'])
        source['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'][1] -= index * .02
        job = env.controller.job(row, 'optimizer', source, {}, 'Changed optimizer bounds',
                                 experiment={'purpose': 'explore', 'budget_fraction': 1})
        job.update(operation=f'optimizer_{index}', round=index, status='completed', results_consumed=True,
                   result_count=1, research_verification={'status': 'verified'}, executed_config=copy.deepcopy(job['config']))
        row['jobs'].append(job)
        check = {'operation': f'cpu_{index}', 'kind': 'validation', 'status': 'completed',
                 'round': index, 'candidate': {'optimizer_job': job['operation']}}
        row['jobs'].append(check)
        observations.append({'operation': check['operation'], 'exact': True, 'per_report': [{METRIC: value}],
            'assessment': {'hard_targets_met': True, 'simulation_complete': True, 'comparable': True}})
        from backend.loops.pb8_loop_research import trial_records
        row['optimizer_trials'] = trial_records(row, observations)
        optimizers.append(job)
    row['best'] = {'operation': 'unchanged-baseline', 'metrics': {METRIC: .6}}
    row['optimizer_assessment'] = validate_assessment(row, observations, {
        'criteria': [{'metric': METRIC, 'direction': 'max', 'reducer': 'mean', 'reason': 'Training CAGR'}],
        'recommendations': [{'operation': 'optimizer_1', 'reason': 'Higher qualified fixed-budget training result'}],
        'reason': 'Rank optimizer settings independently of the unchanged baseline bot'})
    output = recommendation_configs(row)
    assert row['best']['operation'] == 'unchanged-baseline'
    assert output['recommendations'][0]['operation'] == 'optimizer_1'
    assert output['recommendations'][0]['config']['config_version'] == 'v9.0.0'
    assert output['recommendations'][0]['config']['optimize']['iters'] == 16384
    assert output['recommendations'][0]['config']['optimize']['seed'] is None
    assert output['recommendations'][0]['config']['optimize']['bounds'] == optimizers[1]['config']['optimize']['bounds']
    assert not output['deep_search_verified']
    assert len(row['optimizer_assessment']['groups']) == 2
    assert all(group['budget']['value'] == 16384 for group in row['optimizer_assessment']['groups'])


def test_old_native_run_keeps_its_frozen_decision_contract(native_research):
    """A restart/read does not reinterpret historical runs or start new work."""
    env = native_research
    row = env.controller.store.create(OWNER, env.options, env.source, {}, {}, [], {}, queued=True)
    restored = env.controller.store.read(OWNER, row['id'])
    assert not enabled(restored)
    from backend.loops.pb8_loop_ai_v2 import decision_instructions
    assert 'Optimizer research v1' not in decision_instructions(restored)
    assert not restored['jobs']


@pytest.mark.parametrize('execution', ['gpu', 'vast'])
def test_native_controller_finishes_research_without_replacing_baseline(native_research, monkeypatch, execution):
    """Real controller transitions persist separate measured optimizer recommendations."""
    from backend.loops.pb8_loop_store import evaluate
    from backend.loops.pb8_loop_observer import ObserverJobs
    env = native_research
    rubric = [{'goal': 'gain', 'metrics': [METRIC], 'direction': 'max', 'target': None}]
    monkeypatch.setattr(ObserverJobs, 'plan', lambda self, row: row)
    backend = env.controller.backend
    original_poll = backend.poll

    def poll(row, job):
        """Simulate a completed native job with its exact frozen executed inputs."""
        result = original_poll(row, job)
        if job['kind'] == 'optimizer':
            result['executed_config'] = copy.deepcopy(job['config'])
        return result

    def candidates(row, job):
        """Offer one distinct candidate for each changed-settings trial."""
        return [{'id': 'candidate_' + job['operation'], 'optimizer_job': job['operation'],
                 'config': job['config'], 'overrides': {}, 'metrics': {METRIC: .2 + .2 * job['round']}}]

    def observations(row, job):
        """The baseline remains better; optimizer two still improves over optimizer one."""
        value = .6 if job['kind'] == 'baseline' else .2 + .2 * job['round']
        return {'metrics': {METRIC: value}, 'exact': True, 'reports': 1,
                'per_report': [{METRIC: value}], 'assessment': {
                    **evaluate({METRIC: value}, rubric), 'simulation_complete': True}}

    monkeypatch.setattr(backend, 'poll', poll)
    monkeypatch.setattr(backend, 'candidates', candidates)
    monkeypatch.setattr(backend, 'observations', observations)

    class AI:
        """Exercise the native research decision protocol without a paid provider."""
        preflight = AsyncMock()

        async def decide(self, row, stage, evidence):
            """Rank measured search settings separately from the unchanged winning bot."""
            if stage == 'interpret':
                return {'rubric': rubric}
            if stage == 'select':
                return {'candidate_ids': [evidence['candidates'][0]['id']], 'reason': 'Independent CPU measurement'}
            config = copy.deepcopy(row['initial_config'])
            config['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'][1] = .18 - .02 * row['round']
            decision = {'reason': 'Measure changed optimizer settings at fixed work', 'knowledge': 'Measured training evidence',
                        'finish': False, 'variants': [{'config': config, 'overrides': {},
                            'experiment': {'purpose': 'explore', 'budget_fraction': 1}}]}
            if stage == 'evaluate':
                assert evidence['optimizer_research']['fixed_budget']['value'] == 16384
                options = evidence['winner_options']
                decision['winner_operation'] = max(options, key=lambda op: options[op]['metrics'][METRIC])
                operation = next(job['operation'] for job in reversed(row['jobs']) if job['kind'] == 'optimizer')
                decision['optimizer_assessment'] = {
                    'criteria': [{'metric': METRIC, 'direction': 'max', 'reducer': 'mean', 'reason': 'Training quality'}],
                    'recommendations': [{'operation': operation, 'reason': 'Best measured optimizer trial'}],
                    'reason': 'Optimizer quality improves without changing the winning baseline bot'}
            return decision

    env.controller.ai = AI()

    async def run():
        """Complete two synthetic trials and restore the persisted research assessment."""
        options = copy.deepcopy(env.options)
        options.update(execution=execution, max_rounds=2, max_runs=2, patience=1)
        row = await env.controller.create(OWNER, options)
        env.controller.store.update(OWNER, row['id'], lambda value: value.update(
            ai_model_profile={'context': 4_000_000, 'page_tokens': 1500, 'output_tokens': 1000}))
        try:
            for _ in range(60):
                await env.controller.tick(OWNER, row['id'])
                current = env.controller.store.read(OWNER, row['id'])
                if current['status'] in {'completed', 'failed', 'unconfirmed', 'paused'}:
                    break
            assert current['status'] == 'completed', (current.get('reason'), current.get('last_error'), current.get('repair_error'))
            trials = [job for job in current['jobs'] if job['kind'] == 'optimizer']
            assert len(trials) == 2
            assert all(job['research']['budget']['value'] == 16384 for job in trials)
            assert current['best']['candidate']['id'] == 'baseline'
            assert current['optimizer_assessment']['recommendations'][0]['operation'] == trials[1]['operation']
            assert len(current['optimizer_assessment']['groups']) == 2
            assert recommendation_configs(current)['recommendations'][0]['config']['config_version'] == 'v9.0.0'
            assert len(current['history']) == 2
            assert all('optimizer_assessment' in row for row in current['history'])
        finally:
            await env.controller.close()
    asyncio.run(run())


@pytest.mark.parametrize('lower', [0, 1])
def test_native_cooldown_pressure_stops_at_authoritative_zero_floor(native_research, monkeypatch, lower):
    """Regress the live impossible request to expand a nonnegative [1,100] range to -8.9."""
    from backend.loops.pb8_loop_bounds import diagnose, validate_response
    from backend.loops.loop_runtime import LoopRuntime
    metadata = json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())
    monkeypatch.setattr(LoopRuntime('v9').api().native, 'metadata', lambda: metadata)
    source = native_research.source
    source['bot']['global']['entry_cooldown']['weights_minutes']['exposure_ratio'] = lower
    source['optimize']['bounds']['global']['entry_cooldown'] = {'weights_minutes': {'exposure_ratio': [lower,100]}}
    row = create(native_research)
    row['rubric'] = [{'goal':'gain','metrics':[METRIC],'direction':'max','target':None}]
    trial = native_research.controller.job(row,'optimizer',row['initial_config'],{},'Native domain',
                                          experiment={'purpose':'explore','budget_fraction':1})
    candidate = copy.deepcopy(row['initial_config'])
    row['jobs'] = [trial, {'operation':'cpu','kind':'validation','status':'complete',
                         'candidate':{'optimizer_job':trial['operation'],'config':candidate}}]
    diagnosis = diagnose(row,{'cpu':{'per_report':[{METRIC:.3}],
        'assessment':{'comparable':True,'hard_targets_met':True,'simulation_complete':True}}})
    signals = [x for x in diagnosis['parameters'] if x['parameter']=='global.entry_cooldown.weights_minutes.exposure_ratio']
    assert len(signals)==1
    signal=signals[0]
    assert signal['suggested_endpoint']==0 and signal['minimum_adjustment']==lower
    assert signal['native_domain_boundary'] is (lower==0)
    changed=copy.deepcopy(candidate)
    changed['optimize']['bounds']['global']['entry_cooldown']['weights_minutes']['exposure_ratio'][0]=0
    validate_response(row,{**diagnosis,'parameters':signals},{'config':changed,
        'experiment':{'purpose':'explore','budget_fraction':1}, 'boundary_response':[
            {'id':signal['id'],'action':'adjust' if lower else 'retain','reason':'Respect the native zero floor'}]})
