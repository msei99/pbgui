"""Isolated scoring-study plans, controlled trials and restart-safe confirmation."""
import copy
import json

import pytest

from backend.pb9.pb9_scoring_study import (CAGR, ULCER, CRITERIA, build, canonical, enabled,
    frozen, preview, progress, seal, validate_criteria, validate_experiment, validate_job)
from backend.loops.pb8_loop_research import experiment_plan, resolve_variant, trial_records, validate_assessment
from tests.test_pb9_ai_loops import native_config
from tests.test_pb9_loop_research import native_research
from tests.test_pb8_loop_optimizer import settings

METRICS = [CAGR, ULCER, 'backtest_completion_fraction', 'cagr_fraction_strategy_equity_ew',
    'drawdown_max_fraction_strategy_equity', 'fills_gap_max_days', 'fills_gap_time_weighted_mean_hours',
    'gross_exposure_max_ratio_strategy_equity', 'gross_exposure_rms_ratio_strategy_equity',
    'gross_turnover_ratio_per_day', 'hsl_execution_episode_count', 'hsl_panic_episode_loss_max_fraction',
    'hsl_panic_episode_loss_mean_fraction', 'hsl_red_time_fraction', 'hsl_triggers_per_year',
    'loss_profit_ratio', 'omega_ratio_strategy_equity', 'pain_index_fraction_strategy_equity',
    'peak_recovery_max_days_strategy_equity', 'position_exposure_utilization_rms_ratio_long',
    'position_exposure_utilization_rms_ratio_short', 'position_held_max_days',
    'position_held_time_weighted_mean_hours', 'sharpe_ratio_strategy_equity',
    'short_net_profit_contribution_fraction', 'sortino_ratio_strategy_equity',
    'volatility_annual_fraction_strategy_equity']


@pytest.fixture
def study(native_config):
    """Use a synthetic complete native source and catalogue, never installed PB9 files."""
    cfg = copy.deepcopy(native_config)
    cfg['bot']['portfolio']['strategy_kind'] = 'ema_anchor'
    cfg['bot']['long']['enabled'] = True
    cfg['bot']['short']['enabled'] = False
    cfg['optimize'].update(backend='gpu', iters=16384, scoring=[
        {'metric': CAGR, 'goal': 'max', 'reducer': 'min'},
        {'metric': 'fills_gap_time_weighted_mean_hours', 'goal': 'min', 'reducer': 'max'},
        {'metric': ULCER, 'goal': 'min', 'reducer': 'max'}])
    opts = settings(execution='gpu', run_limit_mode='iters', run_iters=16384, max_runs=80,
        max_rounds=80, max_validations=1000, parallel=1, hsl_mode='off', research_mode='scoring_study')
    maxima = {CAGR, 'cagr_fraction_strategy_equity_ew', 'sharpe_ratio_strategy_equity',
              'sortino_ratio_strategy_equity', 'omega_ratio_strategy_equity', 'gross_turnover_ratio_per_day'}
    metadata = {'scoring': {'metrics': METRICS, 'default_goals': {m: 'max' if m in maxima else 'min' for m in METRICS}}}
    plan = build(opts, cfg, {}, metadata)
    row = {'id': 'a'*32, 'owner': 'b'*32, 'settings': opts, 'initial_config': cfg, 'initial_overrides': {},
        'scoring_study': plan, 'optimizer_research_version': 1, 'jobs': [], 'history': [], 'round': 0,
        'phase': 'interpret', 'rubric': [], 'observations': [], 'optimizer_trials': {},
        'optimizer_assessment': {'criteria': copy.deepcopy(CRITERIA), 'groups': []}}
    return row, metadata


def config_for(row, slot, combination=None):
    """Create only the scoring edit the reviewed experiment allows."""
    cfg = copy.deepcopy(row['initial_config'])
    cfg['optimize']['scoring'] = copy.deepcopy(slot.get('scoring') or combination)
    return cfg


def experiment_for(slot):
    """Produce the same compact slot binding exposed to the model."""
    return {'study_slot': slot['id'], 'purpose': slot['purpose'],
            'source_operation': slot.get('source_operation'), 'budget_fraction': 1}


def evaluate_trial(row, slot, combination=None):
    """Complete one synthetic physical trial and its independent CPU training report."""
    cfg = config_for(row, slot, combination)
    research = experiment_plan(row, cfg, {}, experiment_for(slot))
    n = len(row['history']) + 1
    operation, check = f'{n:032x}', f'{n+1000:032x}'
    job = {'operation': operation, 'kind': 'optimizer', 'round': n-1, 'status': 'completed',
        'config': cfg, 'executed_config': copy.deepcopy(cfg), 'overrides': {}, 'research': research,
        'research_verification': {'status': 'verified'}, 'error': None, 'result_count': 1}
    row['jobs'].append(job)
    row['jobs'].append({'operation': check, 'kind': 'validation', 'round': n-1, 'status': 'complete',
                       'candidate': {'optimizer_job': operation}})
    row.update(round=n-1, phase='evaluate')
    report = {c['metric']: (.1+n*.01 if c['metric'] == CAGR else .1) for c in CRITERIA}
    observation = {'operation': check, 'exact': True, 'per_report': [report],
        'assessment': {'hard_targets_met': True, 'simulation_complete': True, 'comparable': True}}
    row['observations'] = [observation]
    assessment = validate_assessment(row, [observation], {'criteria': copy.deepcopy(CRITERIA),
        'recommendations': [{'operation': operation, 'reason': 'Measured training evidence'}],
        'reason': 'Common controlled comparison'}, include_trials=True)
    row['optimizer_trials'] = assessment.pop('_trials')
    row['optimizer_assessment'] = assessment
    row['history'].append({'round': n-1, 'evaluated_at': n})
    seal(row)
    row.update(round=n, phase='optimize')
    return job


def test_complete_catalogue_coverage_and_prelaunch_allowance(study):
    """Every native metric is covered or explicitly excluded, before any launch."""
    row, metadata = study
    view = progress(row)
    excluded = {e['metric'] for e in view['excluded_metrics']}
    eligible = set(view['eligible_metrics'])
    assert eligible | excluded == set(METRICS) and not eligible & excluded
    covered = {s['metric'] for p in row['scoring_study']['probes'] for s in p['scoring']}
    assert covered == eligible
    assert len(eligible) == 19 and len(excluded) == 8
    opts = dict(row['settings'], max_runs=1, max_rounds=1, max_validations=1)
    result = preview(opts, row['initial_config'], {}, metadata)
    assert not result['fits_allowance'] and result['required_trials'] > 1
    with pytest.raises(ValueError, match='at least'):
        build(opts, row['initial_config'], {}, metadata)


@pytest.mark.parametrize('change', ['bounds', 'limits', 'bot', 'windows', 'override', 'work'])
def test_non_scoring_changes_are_rejected(study, change):
    """Neither a full config nor a patch can silently turn the comparison into a different search."""
    row, _ = study
    cfg = copy.deepcopy(row['initial_config']);overrides = {}
    if change == 'bounds': cfg['optimize']['bounds'] = {'global': {'new': [0, 1]}}
    elif change == 'limits': cfg['optimize']['limits'] = [] if cfg['optimize'].get('limits') else [{'metric': CAGR, 'value': 1}]
    elif change == 'bot': cfg['bot']['portfolio']['strategy_kind'] = 'trailing_martingale'
    elif change == 'windows': cfg['backtest']['start_date'] = '2000-01-01'
    elif change == 'override': overrides = {'HYPE': {'bot': {}}}
    else: cfg['optimize']['iters'] += 1
    with pytest.raises(ValueError):
        if change == 'work':
            experiment_plan(row, cfg, overrides, {'study_slot': 'baseline', 'purpose': 'explore', 'budget_fraction': .5})
        else: validate_experiment(row, cfg, overrides, None)


def test_only_planned_confirmation_bypasses_legacy_repetition_prohibition(study):
    """Changing a purpose label alone grants no repeat or earlier confirmation."""
    row, _ = study
    cfg = row['initial_config']
    for name in ('confirm', 'replicate'):
        with pytest.raises(ValueError, match='available'):
            validate_experiment(row, cfg, {}, {'study_slot': 'baseline', 'purpose': name})
    evaluate_trial(row, progress(row)['available_slots'][0])
    with pytest.raises(ValueError, match='available'):
        validate_experiment(row, cfg, {}, {'study_slot': 'baseline', 'purpose': 'explore'})


def test_common_cpu_criteria_cannot_be_redefined(study):
    """A tested scoring must never judge itself with different CPU priorities."""
    row, _ = study
    validate_criteria(row, copy.deepcopy(CRITERIA))
    for criteria in (CRITERIA[::-1], CRITERIA[:2], [dict(CRITERIA[0], reducer='mean')]+CRITERIA[1:]):
        with pytest.raises(ValueError, match='fixed common'):
            validate_criteria(row, criteria)


def test_compact_patch_is_scoring_only_and_source_bound(study):
    """The preferred AI format cannot branch bounds or import an unrelated source."""
    row, _ = study
    with pytest.raises(ValueError, match='only scoring'):
        resolve_variant(row, {'base_optimizer': 'initial', 'optimizer_patch': {'bounds': {}}, 'experiment': {}})
    resolved = resolve_variant(row, {'base_optimizer': 'initial', 'optimizer_patch': {'scoring': row['initial_config']['optimize']['scoring']},
                                    'experiment': experiment_for(progress(row)['available_slots'][0])})
    assert frozen(resolved['config'], resolved['overrides']) == frozen(row['initial_config'], {})


def test_full_program_freezes_finalists_confirms_and_restores_from_json(study):
    """Run every stage, restore between trials and retain measurements across repetitions."""
    row, _ = study
    while progress(row)['stage'] == 'coverage':
        evaluate_trial(row, progress(row)['available_slots'][-1])
        row = json.loads(json.dumps(row))
    for metric in ('sharpe_ratio_strategy_equity', 'sortino_ratio_strategy_equity', 'pain_index_fraction_strategy_equity'):
        slot = progress(row)['available_slots'][0]
        assert slot['stage'] == 'combinations'
        scoring = [{'metric': CAGR, 'goal': 'max', 'reducer': 'min'},
                   {'metric': metric, 'goal': 'max' if 'ratio' in metric else 'min', 'reducer': 'min' if 'ratio' in metric else 'max'}]
        evaluate_trial(row, slot, scoring)
    pinned = copy.deepcopy(row['scoring_study']['finalists'])
    assert len(pinned) == 2
    while progress(row)['stage'] == 'confirmation':
        slot = progress(row)['available_slots'][0]
        assert slot['purpose'] == 'confirm'
        evaluate_trial(row, slot)
        row = json.loads(json.dumps(row))
        assert row['scoring_study']['finalists'] == pinned
    result = progress(row)
    assert result['stage'] == 'complete'
    assert result['completed_trials'] == result['required_trials']
    confirmed = [g for g in result['confirmation_groups'] if g['trial_count'] == 3]
    assert len(confirmed) == 2 and all(g['distribution'][0]['stdev'] is not None for g in confirmed)
    assert not any(key in json.dumps(result) for key in ('seed_index', '"seeds"'))


def test_active_attempt_is_not_duplicate_or_completed_coverage(study):
    """API restart keeps the same slot reserved; it does not authorize a second launch."""
    row, _ = study;slot = progress(row)['available_slots'][0]
    research = validate_experiment(row, row['initial_config'], {}, experiment_for(slot))
    job = {'operation': 'c'*32, 'kind': 'optimizer', 'round': 0, 'config': row['initial_config'],
           'overrides': {}, 'research': research, 'status': 'running'}
    row['jobs'].append(job)
    assert progress(row)['completed_trials'] == 0
    with pytest.raises(ValueError, match='active physical'):
        validate_experiment(row, row['initial_config'], {}, experiment_for(slot))
    validate_job(row, job)
    job['config'] = copy.deepcopy(job['config']);job['config']['backtest']['start_date'] = '2000-01-01'
    with pytest.raises(ValueError, match='freezes'):
        validate_job(row, job)


def test_existing_adaptive_runs_are_not_studies(study):
    """A setting alone cannot retrofit a paid run with a different research protocol."""
    row, _ = study
    for r in ({**row, 'scoring_study': None}, {**row, 'settings': {**row['settings'], 'research_mode': 'adaptive'}}):
        assert not enabled(r) and progress(r) is None


def test_claude_schema_accepts_study_slot_and_only_scoring_patch(study):
    """The real SDK schema must admit the study contract without relaxing legacy research."""
    from jsonschema import Draft202012Validator
    from types import SimpleNamespace
    from backend.loops.pb8_loop_claude import _decision_schema
    row, _ = study
    slot = progress(row)['available_slots'][0]
    active = {'session': SimpleNamespace(snapshot={'phase': 'bootstrap', 'data': {'evidence': {}}})}
    schema = _decision_schema(active, row)
    Draft202012Validator.check_schema(schema)
    variant = {'reason': 'Controlled scoring probe', 'base_optimizer': 'initial',
        'optimizer_patch': {'scoring': slot['scoring']}, 'experiment': experiment_for(slot)}
    checker = Draft202012Validator(schema)
    checker.validate({'reason': 'Study comparison', 'variants': [variant]})
    changed = copy.deepcopy(variant);changed['optimizer_patch']['bounds'] = {}
    assert not checker.is_valid({'reason': 'Not a scoring-only trial', 'variants': [changed]})


def test_native_controller_persists_plan_without_bootstrapping_old_results(native_research):
    """A real new-run create stores its plan; ordinary starts keep their existing protocol."""
    import asyncio
    fixture = native_research
    meta = fixture.controller.profile.api().native
    meta.metadata = lambda: {'scoring': {'metrics': METRICS, 'default_goals': {CAGR: 'max'}, 'reducers': ['min','mean','max']}}
    opts = dict(fixture.options, research_mode='scoring_study', max_runs=80, max_rounds=80, max_validations=1000)
    row = asyncio.run(fixture.controller.create('a'*32, opts, queued=True))
    restored = fixture.controller.store.read(row['owner'], row['id'])
    assert enabled(restored) and restored['status'] == 'queued' and not restored['jobs']
    assert restored['scoring_study']['criteria'] == CRITERIA
    assert progress(restored)['completed_trials'] == 0
    original = asyncio.run(fixture.controller.create('a'*32, fixture.options, queued=True))
    assert not enabled(original) and 'scoring_study' not in original


def test_interpretation_keeps_common_cpu_priorities(study):
    """The model cannot reinterpret the study into an incomparable CPU ruler."""
    from backend.pb9.pb9_scoring_study import validate_rubric
    row, _ = study
    rubric = [{'goal':'gain', 'metrics':[c['metric']], 'direction':c['direction'], 'target':None} for c in CRITERIA]
    validate_rubric(row, rubric)
    with pytest.raises(ValueError, match='common CPU criterion'):
        validate_rubric(row, rubric[:1])


@pytest.mark.parametrize('changed_source', [False, True])
def test_authenticated_preview_is_source_bound_and_read_only(study, tmp_path, monkeypatch, changed_source):
    """The actual route resolves the signed-in source and cannot save or launch work."""
    import asyncio
    from types import SimpleNamespace
    from fastapi import HTTPException
    from api.loop_optimizer_engine import LoopOptimizerEngine, LoopDefinitionSave
    from backend.loops.pb8_loop_store import digest
    row, metadata = study
    engine = LoopOptimizerEngine(tmp_path, runtime='v9')
    session = SimpleNamespace(user_id='isolated-owner')
    bundle = {'config':row['initial_config'], 'override_configs':{}}
    calls = []
    def source(reference, actual_session):
        """Only the reviewed fixture source is readable."""
        assert actual_session is session and reference.id == 'fixture'
        calls.append(reference.id)
        return copy.deepcopy(bundle), 'fixture', {}, {}
    monkeypatch.setattr(engine, '_source_bundle', source)
    monkeypatch.setattr(engine.profile.api().native, 'metadata', lambda: metadata)
    def forbidden(*args, **kwargs):
        """Preview must not enter persistence or execution."""
        pytest.fail('Read-only preview attempted a runtime mutation')
    monkeypatch.setattr(engine._controller.store, 'save_definition', forbidden)
    monkeypatch.setattr(engine._controller, 'create', forbidden)
    body = LoopDefinitionSave(settings=row['settings'], source={'kind':'config','id':'fixture'},
        source_digest='0'*64 if changed_source else digest(bundle))
    async def run():
        """Join owned helper work before closing the isolated engine."""
        try:
            if changed_source:
                with pytest.raises(HTTPException) as exc:
                    await engine.study_preview(body, session)
                assert exc.value.status_code == 409
            else:
                response = await engine.study_preview(body, session)
                assert response.headers['cache-control'] == 'no-store'
                assert json.loads(response.body)['study']['required_trials'] == row['scoring_study']['required_trials']
        finally:
            await engine.shutdown()
    asyncio.run(run())
    assert calls == ['fixture']
    from api.auth import require_auth
    import inspect
    assert inspect.signature(engine.study_preview).parameters['session'].default.dependency is require_auth


@pytest.mark.parametrize('execution', ['gpu', 'vast'])
def test_real_controller_completes_scoring_program_with_validated_decisions(native_research, monkeypatch, execution):
    """Run baseline, coverage, combination and confirmations through the actual controller."""
    import asyncio
    from unittest.mock import AsyncMock
    from backend.loops.pb8_loop_ai_v2 import validate_decision
    from backend.loops.pb8_loop_store import evaluate
    from backend.loops.pb8_loop_observer import ObserverJobs
    env = native_research
    metrics = [c['metric'] for c in CRITERIA]
    env.controller.profile.api().native.metadata = lambda: {'scoring': {
        'metrics':metrics, 'default_goals':{CAGR:'max'}, 'reducers':['mean','min','max']}}
    monkeypatch.setattr('backend.loops.pb9_loop_policy.metric_catalog', lambda: (set(metrics), {'mean','min','max'}))
    monkeypatch.setattr(ObserverJobs, 'plan', lambda self, row: row)
    rubric = [{'goal':'gain','metrics':[c['metric']],'direction':c['direction'],'target':None} for c in CRITERIA]
    backend = env.controller.backend
    original_poll = backend.poll
    def poll(row, job):
        """Execution is synthetic but its frozen input still undergoes real verification."""
        result = original_poll(row, job)
        if job['kind'] == 'optimizer':
            result['executed_config'] = copy.deepcopy(job['config'])
        return result
    def observations(row, job):
        """Keep all five common CPU criteria available in each synthetic training report."""
        values = {c['metric']:.1 for c in CRITERIA}
        values[CAGR] = .6 if job['kind'] == 'baseline' else .2 + .01*job['round']
        return {'metrics':values,'per_report':[values],'exact':True,'reports':1,
                'assessment':{**evaluate(values,rubric),'simulation_complete':True}}
    monkeypatch.setattr(backend, 'poll', poll)
    monkeypatch.setattr(backend, 'observations', observations)
    monkeypatch.setattr(backend, 'candidates', lambda row, job:[{
        'id':'candidate_'+job['operation'],'optimizer_job':job['operation'],
        'config':job['config'],'overrides':{},'metrics':{CAGR:.2}}])
    class AI:
        """No provider calls: pass every deterministic answer through the real validator."""
        preflight = AsyncMock()
        async def decide(self, row, stage, evidence):
            """Select only planned slots, never derive plans from observer results."""
            if stage == 'interpret':
                decision = {'rubric':rubric}
            elif stage == 'select':
                decision = {'candidate_ids':[evidence['candidates'][0]['id']], 'reason':'Independent CPU evidence'}
            else:
                operation = next(j['operation'] for j in reversed(row['jobs']) if j['kind']=='optimizer')
                assessment = {'criteria':copy.deepcopy(CRITERIA),'recommendations':[
                    {'operation':operation,'reason':'Measured optimizer settings'}],'reason':'Fixed common criteria'}
                checked = validate_assessment(row, evidence['observations'], assessment, include_trials=True)
                view = progress({**row,'optimizer_trials':checked['_trials'], 'optimizer_assessment':checked,
                                 'observations':evidence['observations']})
                finished = view['stage'] in {'complete','no_qualified_finalists'}
                decision = {'winner_operation':next(iter(evidence['winner_options']),None),
                    'finish':finished,'reason':'Controlled comparison','optimizer_assessment':assessment,
                    'evaluation_criteria':copy.deepcopy(CRITERIA),'variants':[]}
                if not finished:
                    slot = view['available_slots'][0]
                    scoring = slot.get('scoring') or [
                        {'metric':CAGR,'goal':'max','reducer':'min'},
                        {'metric':'drawdown_max_fraction_strategy_equity','goal':'min','reducer':'max'}]
                    decision['variants']=[{'base_optimizer':'initial','optimizer_patch':{'scoring':scoring},
                        'reason':'Next planned scoring experiment','experiment':experiment_for(slot)}]
            return validate_decision(row, stage, evidence, json.dumps(decision))
    env.controller.ai = AI()
    async def run():
        """Complete an entire bounded program without touching an exchange or renting a GPU."""
        opts = dict(env.options, execution=execution, research_mode='scoring_study', max_rounds=20,
            max_runs=20, max_validations=100, study_combination_trials=1,study_finalists=1,study_repetitions=2)
        row = await env.controller.create('a'*32, opts)
        env.controller.store.update(row['owner'],row['id'],lambda value:value.update(
            ai_model_profile={'context':4_000_000,'page_tokens':1500,'output_tokens':1000}))
        try:
            for _ in range(200):
                await env.controller.tick(row['owner'],row['id'])
                current = env.controller.store.read(row['owner'],row['id'])
                if current['status'] in {'completed','failed','paused','unconfirmed'}:
                    break
            assert current['status']=='completed', (current.get('reason'),current.get('last_error'),current.get('repair_error'))
            result = progress(current)
            assert result['stage']=='complete' and result['completed_trials']==result['required_trials']
            assert any(j.get('research',{}).get('purpose')=='confirm' for j in current['jobs'])
            assert not current['scoring_study'].get('incomplete_reason')
        finally:
            await env.controller.close()
    asyncio.run(run())
