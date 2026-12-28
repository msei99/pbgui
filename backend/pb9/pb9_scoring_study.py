"""Versioned, opt-in scoring experiments on the existing Loop research runner."""
from __future__ import annotations

import copy

from backend.loops.pb8_loop_store import digest

SERVICE = 'PB9ScoringStudy'
VERSION = 1
CAGR = 'cagr_fraction_strategy_equity'
ULCER = 'ulcer_index_fraction_strategy_equity'
RISK = {ULCER, 'pain_index_fraction_strategy_equity', 'drawdown_max_fraction_strategy_equity',
        'sharpe_ratio_strategy_equity', 'sortino_ratio_strategy_equity', 'omega_ratio_strategy_equity',
        'peak_recovery_max_days_strategy_equity', 'volatility_annual_fraction_strategy_equity',
        'gross_exposure_rms_ratio_strategy_equity', 'gross_exposure_max_ratio_strategy_equity'}
CRITERIA = [
    {'metric': CAGR, 'direction': 'max', 'reducer': 'min', 'reason': 'Worst training-window growth'},
    {'metric': 'drawdown_max_fraction_strategy_equity', 'direction': 'min', 'reducer': 'max', 'reason': 'Worst training-window drawdown'},
    {'metric': 'fills_gap_time_weighted_mean_hours', 'direction': 'min', 'reducer': 'max', 'reason': 'Regularity of trading'},
    {'metric': ULCER, 'direction': 'min', 'reducer': 'max', 'reason': 'Equity drawdown consistency'},
    {'metric': 'peak_recovery_max_days_strategy_equity', 'direction': 'min', 'reducer': 'max', 'reason': 'Worst recovery duration'},
]
PROTOCOL = '''
SCORING STUDY v1 takes precedence over adaptive research, novelty, boundary-batching
and unchanged-run prohibitions. Only this opted-in study permits planned confirm runs.
Read scoring_study in optimizer_research: it is a controller-owned experiment plan.
Keep ALL initial inputs, bounds, filters, windows, overrides and work budget fixed.
Use base_optimizer="initial", optimizer_patch={"scoring": COMPLETE_OBJECTIVE_LIST}.
For confirm slots copy the supplied scoring exactly; source_operation identifies an
owned optimizer trial, never a validation job. Set experiment.study_slot to an available
slot ID and purpose to its purpose, budget_fraction=1. Explain the hypothesis in reason.
First cover all planned probes in any reasoned order. Then propose distinct two/three
objective combinations from the eligible native catalogue, containing CAGR(max,min)
and at least one risk objective. Never fabricate retired metrics or combine weights.
After combination coverage the controller freezes finalists using common CPU evidence.
Confirm their settings with independent controller randomness at the same budget.
optimizer_assessment.criteria and evaluation_criteria MUST equal the plan's fixed
metric/direction/reducer sequence (supply reasons); no ranking revision per scoring.
Include each common criterion in the interpretation rubric, preserving all hard user
requirements. Do not finish early while planned experiments remain and allowance exists.
Do finish after the plan is complete. Missing training evidence is not zero or success.
Holdout/Full Range are never available for plan selection, ranking or confirmation.
'''


def enabled(record):
    """A persisted plan, not merely a changed setting, authorizes study behavior."""
    return (record.get('settings', {}).get('research_mode') == 'scoring_study'
            and (record.get('scoring_study') or {}).get('version') == VERSION)


def canonical(scoring):
    """Count equivalent ordering as the same objective set."""
    from backend.loops.pb8_loop_exploration import _scoring
    return _scoring({'optimize': {'scoring': scoring}})


def scoring_key(scoring):
    """Signatures include direction and training reducer, never presentation order."""
    return digest(canonical(scoring))


def frozen(config, overrides):
    """Execution-owned recorder, random and hardware choices are not study controls."""
    result = copy.deepcopy(config)
    result.pop('pbgui', None)
    optimize = result.get('optimize') or {}
    for key in ('scoring', 'seed', 'n_cpus', 'population_size', 'gpu', 'pareto_max_size',
                'write_all_results', 'compress_results_file'):
        optimize.pop(key, None)
    return digest([result, overrides])


def build(settings, config, overrides, metadata, *, check_allowance=True):
    """Build a bounded reviewable plan from the installed native metric catalogue."""
    if settings.get('research_mode') != 'scoring_study':
        return None
    if (config.get('config_version') != 'v9.0.0' or settings.get('execution') not in {'gpu', 'vast'}
            or settings.get('parallel', 1) != 1 or settings.get('scenario_enabled') or settings.get('strategy_enabled')):
        raise ValueError('Scoring comparison requires native PB9 GPU/Vast, parallel=1 and fixed strategy/windows')
    if settings.get('run_limit_mode', 'config') not in {'config', 'iters', 'proxy'}:
        raise ValueError('Scoring comparison requires a fixed candidate budget, not a time limit')
    catalog = sorted(set(metadata['scoring']['metrics']))
    if not {c['metric'] for c in CRITERIA} <= set(catalog):
        raise ValueError('The installed PB9 catalogue lacks the common study evaluation metrics')
    from backend.loops.pb8_loop_store import configured_direction
    direction = configured_direction(config)
    excluded = []
    eligible = []
    for metric in catalog:
        reason = ('Completion is a validity condition, not a search objective' if metric == 'backtest_completion_fraction'
                  else 'HSL is explicitly disabled' if metric.startswith('hsl_') and settings.get('hsl_mode') == 'off'
                  else 'Short side is inactive' if direction == 'long' and metric in {
                      'short_net_profit_contribution_fraction', 'position_exposure_utilization_rms_ratio_short'}
                  else 'Long side is inactive' if direction == 'short' and metric == 'position_exposure_utilization_rms_ratio_long'
                  else None)
        if reason:
            excluded.append({'metric': metric, 'reason': reason})
        else:
            eligible.append(metric)
    defaults = metadata['scoring'].get('default_goals') or {}
    def objective(metric):
        """Use authored native directions, with explicit growth and risk anchors."""
        goal = defaults.get(metric, 'min')
        return {'metric': metric, 'goal': goal, 'reducer': 'min' if goal == 'max' else 'max'}
    anchor = [{'metric': CAGR, 'goal': 'max', 'reducer': 'min'},
              {'metric': ULCER, 'goal': 'min', 'reducer': 'max'}]
    baseline = copy.deepcopy(config['optimize']['scoring'])
    if (not baseline or len(baseline) > 3 or any(s['metric'] not in eligible for s in baseline)):
        raise ValueError('Study baseline must contain 1–3 eligible native scoring objectives')
    probes = [{'id': 'baseline', 'stage': 'coverage', 'scoring': baseline, 'purpose': 'explore'}]
    known = {scoring_key(baseline)}
    for metric in eligible:
        scoring = anchor if metric in {CAGR, ULCER} else [*anchor, objective(metric)]
        key = scoring_key(scoring)
        if key not in known:
            probes.append({'id': 'probe:' + metric, 'stage': 'coverage', 'scoring': scoring, 'purpose': 'explore'})
            known.add(key)
    combinations = settings.get('study_combination_trials', 3)
    finalists = settings.get('study_finalists', 2)
    repetitions = settings.get('study_repetitions', 3)
    for value, low, high in ((combinations, 1, 30), (finalists, 1, 5), (repetitions, 2, 10)):
        if type(value) is not int or not low <= value <= high:
            raise ValueError('Invalid scoring-study experiment allowance')
    required = len(probes) + combinations + finalists * (repetitions - 1)
    if check_allowance and min(settings['max_runs'], settings['max_rounds']) < required:
        raise ValueError(f'Scoring study requires at least {required} rounds/attempts for the reviewed coverage and confirmations')
    if check_allowance and settings.get('max_validations', 0) < 1 + 4 * required:
        raise ValueError(f'Scoring study requires at least {1 + 4 * required} CPU validations (baseline plus up to four per trial)')
    from backend.loops.pb8_loop_store import apply_run_limit
    effective = apply_run_limit(settings, config)
    return {'version': VERSION, 'catalog': catalog, 'eligible_metrics': eligible, 'excluded_metrics': excluded,
            'metric_specs': {metric: objective(metric) for metric in eligible},
            'probes': probes, 'combination_trials': combinations, 'finalist_count': finalists,
            'repetitions': repetitions, 'required_trials': required, 'criteria': copy.deepcopy(CRITERIA),
            'frozen_digest': frozen(effective, overrides), 'finalists': [],
            'catalog_digest': digest(catalog)}


def validate_criteria(record, criteria):
    """Every tested scoring is judged with one frozen independent CPU ruler."""
    if enabled(record):
        fields = ('metric', 'direction', 'reducer')
        expected = [{k: c[k] for k in fields} for c in record['scoring_study']['criteria']]
        actual = [{k: c.get(k) for k in fields} for c in criteria or [] if isinstance(c, dict)]
        if actual != expected:
            raise ValueError('Scoring study requires its fixed common CPU evaluation criteria and ordering')


def validate_rubric(record, rubric):
    """Common comparison priorities must survive interpretation alongside hard user rules."""
    if enabled(record):
        for criterion in record['scoring_study']['criteria']:
            if not any(criterion['metric'] in rule.get('metrics', []) and rule.get('direction') == criterion['direction']
                       for rule in rubric or []):
                raise ValueError('Scoring study interpretation must retain common CPU criterion: ' + criterion['metric'])


def completed_slots(record):
    """Only evaluated verified optimizer trials cover slots; interruptions never do."""
    evaluated = {h['round'] for h in record.get('history', [])}
    if record.get('phase') == 'evaluate':
        evaluated.add(record['round'])
    result = {}
    for job in record.get('jobs', []):
        slot = (job.get('research') or {}).get('study_slot')
        from backend.loops.pb8_loop_research import trial_completed
        from backend.loops.pb8_loop_gpu_replacement import replaced_predecessor
        valid = bool(slot) and trial_completed({'execution_verified': job.get('research_verification', {}).get('status') == 'verified',
            'status': job.get('status'), 'error': job.get('error'), 'limit_reached': job.get('limit_reached'),
            'budget': (job.get('research') or {}).get('budget', {}),
            'completed_proxies': job.get('proxy_evaluations'), 'infrastructure_interruption': bool(replaced_predecessor(record, job))})
        if slot and job.get('round') in evaluated and valid:
            result[slot] = job
    return result


def _finalists(record):
    """Freeze promising settings by common measured training values, never observer reports."""
    plan = record['scoring_study']
    if plan.get('finalists'):
        return copy.deepcopy(plan['finalists'])
    from backend.loops.pb8_loop_research import trial_records, summarize
    trials = trial_records(record, record.get('observations') or [], plan['criteria'])
    groups = summarize(trials, plan['criteria'])
    candidates = []
    for group in groups:
        if not group.get('distribution') or group.get('measurement_coverage') != 1:
            continue
        values = [d['mean'] for d in group['distribution']]
        if len(values) != len(plan['criteria']):
            continue
        order = tuple(v if c['direction'] == 'min' else -v for c, v in zip(plan['criteria'], values))
        candidates.append((order, group['id'], group['per_seed_best'][0]['operation']))
    return [{'group': group, 'operation': operation} for _, group, operation in sorted(candidates)[:plan['finalist_count']]]


def public_groups(record):
    """Keep failed confirmation trials visible beside means of qualified trial winners."""
    fields=('id','trial_count','qualified_count','validated_count','technical_failure_count',
            'distribution','qualification_rate','measurement_coverage','uncertainty')
    return [{**{key:copy.deepcopy(g[key]) for key in fields if key in g},
             'successful_trials':g.get('measured_seed_count',0),
             'successful_trial_rate':g.get('successful_seed_rate')}
            for g in (record.get('optimizer_assessment') or {}).get('groups',[])]


def progress(record):
    """Read bounded experiment coverage, status, measurements and pending choices."""
    if not enabled(record):
        return None
    plan = record['scoring_study']
    if plan.get('kind') == 'confirmations':
        from backend.pb9.pb9_scoring_confirmation import progress as confirmation_progress
        result = confirmation_progress(record)
        result['confirmation_groups'] = public_groups(record)
        from backend.pb9.pb9_scoring_confirmation import catalog
        result['confirmation_options'] = catalog(record) if record.get('status') in {'completed','unconfirmed'} else []
        return result
    done = completed_slots(record)
    available = [copy.deepcopy(p) for p in plan['probes'] if p['id'] not in done]
    stage = 'coverage'
    if not available:
        stage = 'combinations'
        available = [{'id': f'combination:{i}', 'stage': stage, 'purpose': 'explore'}
                     for i in range(plan['combination_trials']) if f'combination:{i}' not in done]
    finalists = []
    if not available:
        stage = 'confirmation'
        finalists = _finalists(record)
        jobs = {j['operation']: j for j in record.get('jobs', []) if j['kind'] == 'optimizer'}
        for i, finalist in enumerate(finalists):
            source = jobs[finalist['operation']]
            scoring = (source.get('executed_config') or source['config'])['optimize']['scoring']
            available.extend({'id': f'confirm:{i}:{n}', 'stage': stage, 'purpose': 'confirm',
                              'source_operation': source['operation'], 'scoring': copy.deepcopy(scoring)}
                             for n in range(1, plan['repetitions']) if f'confirm:{i}:{n}' not in done)
        if not available:
            stage = 'complete' if finalists else 'no_qualified_finalists'
    active = {(j.get('research') or {}).get('study_slot'): j for j in record.get('jobs', [])
              if j.get('kind') == 'optimizer' and j.get('status') not in {'complete', 'completed', 'cancelled', 'stopped', 'failed', 'error'}}
    rows = []
    skipped = 0
    for p in [*plan['probes'], *[{'id': f'combination:{i}', 'stage': 'combinations'} for i in range(plan['combination_trials'])],
              *[{'id': f'confirm:{i}:{n}', 'stage': 'confirmation'} for i in range(plan['finalist_count']) for n in range(1, plan['repetitions'])]]:
        job = done.get(p['id']) or active.get(p['id'])
        failed = [j for j in record.get('jobs', []) if (j.get('research') or {}).get('study_slot') == p['id']
                  and j.get('status') in {'cancelled', 'stopped', 'failed', 'error'}]
        unavailable_finalist = (stage in {'confirmation', 'complete', 'no_qualified_finalists'}
                               and p['stage'] == 'confirmation' and int(p['id'].split(':')[1]) >= len(finalists))
        skipped += int(unavailable_finalist)
        rows.append({'id': p['id'], 'stage': p['stage'], 'status': 'no_qualified_finalist' if unavailable_finalist else 'evaluated' if p['id'] in done else
                     job['status'] if job else 'retry_required' if failed else 'planned',
                     'operation': job['operation'] if job else None,
                     'scoring': canonical((job.get('executed_config') or job['config'])['optimize']['scoring']) if job else canonical(p['scoring']) if p.get('scoring') else [],
                     'failed_attempts': len(failed)})
    from backend.pb9.pb9_scoring_confirmation import catalog
    return {'version': VERSION, 'confirmation_options': catalog(record) if record.get('status') in {'completed','unconfirmed'} else [],
            'stage': stage, 'required_trials': plan['required_trials'],
            'completed_trials': len(done), 'skipped_trials': skipped, 'eligible_metrics': plan['eligible_metrics'],
            'excluded_metrics': plan['excluded_metrics'], 'criteria': plan['criteria'],
            'available_slots': available, 'experiments': rows, 'finalists': finalists,
            'incomplete_reason': plan.get('incomplete_reason'),
            'confirmation_groups': public_groups(record)}


def validate_experiment(record, config, overrides, experiment):
    """Bind a new trial to exactly one available planned experiment."""
    from backend.loops.pb8_loop_store import apply_run_limit
    from backend.loops.pb8_loop_research import budget, signature
    plan = record['scoring_study']
    effective = apply_run_limit(record['settings'], config)
    if frozen(effective, overrides) != plan['frozen_digest']:
        raise ValueError('Scoring study freezes all starting controls except scoring and controller-owned execution fields')
    experiment = experiment or {'study_slot': 'baseline', 'purpose': 'explore', 'budget_fraction': 1}
    if not isinstance(experiment, dict) or set(experiment) - {'study_slot', 'purpose', 'source_operation', 'budget_fraction'}:
        raise ValueError('Invalid scoring study experiment fields; randomness is controller-owned')
    pending = progress(record)['available_slots']
    slot = next((p for p in pending if p['id'] == experiment.get('study_slot')), None)
    if slot is None or experiment.get('purpose') != slot['purpose']:
        raise ValueError('Choose one available scoring-study slot and its required purpose')
    if experiment.get('source_operation') != slot.get('source_operation'):
        raise ValueError('Confirmation must reference its controller-selected owned optimizer source')
    score = canonical(config['optimize']['scoring'])
    if slot.get('scoring'):
        if scoring_key(score) != scoring_key(slot['scoring']):
            raise ValueError('Scoring does not match the reviewed probe or frozen confirmation source')
    else:
        if (not 2 <= len(score) <= 3 or len({s['metric'] for s in score}) != len(score)
                or any(s['metric'] not in plan['eligible_metrics'] for s in score)
                or not any(s['metric'] == CAGR and s['goal'] == 'max' and s['reducer'] == 'min' for s in score)
                or not any(s['metric'] in RISK for s in score)):
            raise ValueError('Study combinations require 2–3 distinct eligible metrics, worst-window CAGR and a risk objective')
        if any(scoring_key([s]) != scoring_key([plan['metric_specs'][s['metric']]]) for s in score):
            raise ValueError('Study combinations retain the reviewed native direction and worst-window reducer of each metric')
        previous = {scoring_key(p['scoring']) for p in plan['probes']}
        previous.update(scoring_key((j.get('executed_config') or j['config'])['optimize']['scoring'])
                        for j in completed_slots(record).values())
        if scoring_key(score) in previous:
            raise ValueError('Combination already tested; use a genuinely untested scoring combination')
    if any((j.get('research') or {}).get('study_slot') == slot['id'] and j.get('status') not in
           {'complete', 'completed', 'cancelled', 'stopped', 'failed', 'error'} for j in record.get('jobs', [])):
        raise ValueError('This scoring-study slot already has an active physical attempt')
    return {'purpose': slot['purpose'], 'study_slot': slot['id'], 'source_operation': slot.get('source_operation'),
            'signature': signature(effective, overrides), 'budget': budget(record, experiment.get('budget_fraction', 1))}


def seal(record):
    """Pin finalists once after measured exploration; never reorder them during confirmation."""
    if enabled(record) and record['scoring_study'].get('kind') != 'confirmations' and not record['scoring_study'].get('finalists'):
        view = progress(record)
        if view['stage'] in {'confirmation', 'complete'}:
            record['scoring_study']['finalists'] = view['finalists']


def validate_job(record, job):
    """Recheck the retained study binding immediately before native preparation."""
    if not enabled(record) or job.get('kind') != 'optimizer':
        return
    if record['scoring_study'].get('kind')=='confirmations':
        from backend.pb9.pb9_scoring_confirmation import retained_digest
        retained_digest(record)
    context = {**record, 'jobs': [j for j in record.get('jobs', []) if j['operation'] != job['operation']]}
    research = job.get('research') or {}
    experiment = {key: research.get(key) for key in ('purpose', 'study_slot', 'source_operation')}
    experiment['budget_fraction'] = 1
    checked = validate_experiment(context, job['config'], job['overrides'], experiment)
    if checked['signature'] != research.get('signature'):
        raise ValueError('Retained scoring-study input no longer matches its authorized experiment')


def preview(settings, config, overrides, metadata):
    """Expose the same planned slots before saving or queueing, with no execution effect."""
    plan = build(settings, config, overrides, metadata, check_allowance=False)
    if plan is None:
        return None
    return progress({'settings': settings, 'scoring_study': plan, 'jobs': [], 'history': [], 'round': 0}) | {
        'required_validations': 1 + 4 * plan['required_trials'],
        'fits_allowance': min(settings['max_runs'], settings['max_rounds']) >= plan['required_trials']
            and settings.get('max_validations', 0) >= 1 + 4 * plan['required_trials']}
