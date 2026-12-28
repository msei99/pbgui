"""Owner-scoped follow-up confirmations on immutable scoring-study evidence."""
from __future__ import annotations

import copy
import re

from backend.core.file_lock import advisory_file_lock
from backend.loops.pb8_loop_store import digest
from backend.pb9.pb9_scoring_study import enabled, frozen, canonical

SERVICE = 'PB9ScoringConfirmation'


def catalog(record):
    """Offer verified historical settings without observer results or ranking by them."""
    if not enabled(record):
        return []
    from backend.loops.pb8_loop_research import trial_records, trial_completed, summarize
    from backend.loops.pb8_loop_store import apply_run_limit
    trials = trial_records(record, criteria=record['scoring_study']['criteria'], refresh_current=False)
    sources = dict(record['scoring_study'].get('reference_sources') or {})
    for job in record.get('jobs', []):
        if (job.get('kind') == 'optimizer' and job.get('research')
                and job.get('research_verification',{}).get('status')=='verified'
                and frozen(apply_run_limit(record['settings'],job['config']),job['overrides'])==record['scoring_study']['frozen_digest']):
            sources[job['operation']] = {'scoring': canonical(job['config']['optimize']['scoring']),
                                         'round': job['round']}
    groups = summarize(trials, record['scoring_study']['criteria'])
    result = []
    for group in groups:
        operations = [op for op in group['operations'] if op in sources and trial_completed(trials[op])]
        if not operations:
            continue
        op = operations[0]
        result.append({'operation': op, 'group': group['id'], 'scoring': sources[op]['scoring'],
                       'existing_trials': len(operations), 'source_round': sources[op].get('round'),
                       'qualified_candidates': group['qualified_count'], 'validated_candidates': group['validated_count'],
                       'successful_trials':group.get('measured_seed_count',0)})
    return result


def build(parent, operations, total_trials):
    """Reuse complete physical trials; reserve only the explicitly requested missing repeats."""
    if not enabled(parent) or parent.get('status') not in {'completed', 'unconfirmed'}:
        raise ValueError('Select a completed PB9 scoring study')
    if type(total_trials) is not int or not 2 <= total_trials <= 20:
        raise ValueError('Total runs per setting must be between 2 and 20')
    if (not isinstance(operations, list) or not 1 <= len(operations) <= 8
            or len(set(operations)) != len(operations) or any(not isinstance(op, str) or not re.fullmatch('[a-f0-9]{32}', op) for op in operations)):
        raise ValueError('Select 1–8 distinct owned optimizer settings')
    available = {s['operation']: s for s in catalog(parent)}
    if any(op not in available for op in operations):
        raise ValueError('A selected optimizer setting is unavailable or unverified')
    from backend.loops.pb8_loop_research import trial_records, summarize, trial_completed
    trials = trial_records(parent, criteria=parent['scoring_study']['criteria'], refresh_current=False)
    groups = {g['id']:g for g in summarize(trials, parent['scoring_study']['criteria'])}
    plan = copy.deepcopy(parent['scoring_study'])
    selected, references, sources, slots = [], {}, {}, []
    for op in operations:
        option = copy.deepcopy(available[op]);selected.append(option)
        for reference in groups[option['group']]['operations']:
            if trial_completed(trials[reference]):
                references[reference] = copy.deepcopy(trials[reference])
                sources[reference] = {'scoring':copy.deepcopy(option['scoring']), 'round':trials[reference]['round']}
        for number in range(option['existing_trials'] + 1, total_trials + 1):
            slots.append({'id':f"confirm:{option['group']}:{number}", 'stage':'confirmation',
                          'purpose':'confirm', 'source_operation':op, 'scoring':copy.deepcopy(option['scoring'])})
    if not slots:
        raise ValueError('The selected settings already have the requested number of completed trials')
    for key in ('incomplete_reason', 'confirmation_slots', 'selected_settings'):
        plan.pop(key, None)
    plan.update(kind='confirmations', parent=parent['id'], probes=[], combination_trials=0,
                finalist_count=0, finalists=[], repetitions=total_trials, required_trials=len(slots),
                confirmation_slots=slots, selected_settings=selected,
                reference_trials=references, reference_sources=sources)
    return plan


def progress(record):
    """Expose only new slots while keeping the historical contribution explicit."""
    from backend.pb9.pb9_scoring_study import completed_slots
    plan=record['scoring_study'];done=completed_slots(record);rows=[]
    for slot in plan['confirmation_slots']:
        attempts=[j for j in record.get('jobs',[]) if (j.get('research') or {}).get('study_slot')==slot['id']]
        active=next((j for j in reversed(attempts) if j.get('status') not in {'completed','complete','stopped','cancelled','failed','error'}),None)
        rows.append({**copy.deepcopy(slot), 'operation':(done.get(slot['id']) or active or {}).get('operation'),
            'status':'evaluated' if slot['id'] in done else active['status'] if active else 'retry_required' if attempts else 'planned',
            'failed_attempts':sum(j.get('status') in {'stopped','cancelled','failed','error'} for j in attempts)})
    pending=[copy.deepcopy(s) for s in plan['confirmation_slots'] if s['id'] not in done]
    return {'version':plan['version'],'kind':'confirmations','parent':plan['parent'],
        'stage':'confirmation' if pending else 'complete','required_trials':plan['required_trials'],
        'completed_trials':len(done),'skipped_trials':0,'available_slots':pending,'experiments':rows,
        'selected_settings':copy.deepcopy(plan['selected_settings']), 'criteria':plan['criteria'],
        'eligible_metrics':plan['eligible_metrics'],'excluded_metrics':plan['excluded_metrics'],
        'finalists':[], 'incomplete_reason':plan.get('incomplete_reason')}


def prepare(controller, owner, parent_id, body):
    """Read-only review binds selected settings, current data and a separate new budget."""
    from api.loop_optimizer_engine import LoopStart
    from backend.loops.pb8_loop_fingerprint import comparable
    if not set(body.selection) <= {'provider','model','profile','effort','service_tier'}:
        raise ValueError('Invalid shared AI selection')
    parent=controller.store.read(owner,parent_id,cache_snapshot=False)
    plan=build(parent,body.operations,body.total_trials)
    count=plan['required_trials']
    settings={k:copy.deepcopy(v) for k,v in parent['settings'].items() if k in LoopStart.model_fields and k!='authorization'}
    settings.update(body.selection)
    settings.update(max_rounds=count,max_runs=body.max_attempts or count,
        max_validations=body.max_validations or 1+4*count,hours=body.hours,
        historical_advice=False, max_total_rental_budget_usd=body.total_rental_budget_usd)
    if settings['execution']=='vast':
        if body.total_rental_budget_usd is None:
            raise ValueError('Set a separate total rental budget for the confirmation run')
        from api.vast import rental_preferences_for
        from backend.vast.vast_queue import CloudQueue
        rental=rental_preferences_for('pb9').from_queue(CloudQueue().read())
        if body.hours>rental.hours:
            raise ValueError('Confirmation duration exceeds current Vast rental hours')
    if settings['max_runs']<count or settings['max_validations']<1+4*count:
        raise ValueError(f'Confirmations require {count} attempts/rounds and {1+4*count} CPU checks including a fresh baseline')
    settings=LoopStart.model_validate(settings).model_dump(exclude={'authorization'})
    settings.update(loop_name=(parent['settings'].get('loop_name') or parent['settings']['config_name'])[:80]+'_confirm',
                    source={'kind':'run','id':parent_id})
    config=copy.deepcopy(parent['initial_config']);overrides=copy.deepcopy(parent['initial_overrides'])
    if frozen(config,overrides)!=plan['frozen_digest']:
        from backend.loops.pb8_loop_store import apply_run_limit
        if frozen(apply_run_limit(settings,config),overrides)!=plan['frozen_digest']:
            raise ValueError('Source study no longer matches its frozen inputs')
    actual=controller.backend.fingerprint(config)
    if not comparable(actual,parent['fingerprint']):
        raise ValueError('PB9 runtime or training data changed; existing trials cannot be reused in this comparison')
    from backend.ai.ai_loop_objectives import validate_template_rubric
    validate_template_rubric(parent,config,parent.get('rubric'))
    plan['launch_contract']={k:copy.deepcopy(settings.get(k)) for k in ('goals','execution','hsl_mode','scenario_enabled','strategy_enabled','parallel','run_limit_mode','run_iters','run_proxy','run_hours','max_rounds','max_runs','max_validations','hours','max_total_rental_budget_usd')}
    plan['rubric_digest']=digest(parent['rubric'])
    plan['instructions_digest']=digest(parent['ai_instructions'])
    evidence={'source':parent_id,'source_generation':parent['control_generation'],
              'plan':plan,'settings':settings,'fingerprint':{k:actual.get(k) for k in ('pb8','data','data_status','data_signature_version')},'rubric':parent['rubric'],
              'instructions':parent['ai_instructions'],'comparison':parent['comparison'],'training_exclusions':parent.get('training_exclusions',parent['holdouts'])}
    from backend.loops.pb8_loop_store import bounded_json
    bounded_json(plan)
    token=digest(evidence)
    preview={'parent':parent_id,'selected_settings':plan['selected_settings'],
        'additional_trials':count,'required_validations':1+4*count,
        'settings':settings,'preview_digest':token,'may_start_immediately':False}
    from backend.ai.ai_loop_hard_constraints import required_cpu_constraints,required_search_constraints
    preview.update(hard_cpu_constraints=required_cpu_constraints(settings,config),
                   protected_search_constraints=required_search_constraints(settings,config))
    return {'parent':parent,'plan':plan,'settings':settings,'fingerprint':actual,'preview':preview}


def create(controller, owner, prepared, expected):
    """Queue exactly one child per reviewed preview, never mutate the parent or rent."""
    from backend.loops.pb8_loop_fingerprint import comparable
    store=controller.store;parent=prepared['parent'];token=prepared['preview']['preview_digest']
    if token!=expected:
        raise ValueError('Confirmation review changed; prepare a fresh preview')
    with advisory_file_lock(store.owner_dir(owner)/'.confirmations-lock'), advisory_file_lock(store.path(owner,parent['id'])):
        for path in store.owner_dir(owner).glob('*.json'):
            if not re.fullmatch('[a-f0-9]{32}',path.stem):continue
            row=store.read(owner,path.stem,fields={'settings'},cache_snapshot=False)
            if (row['settings'].get('source')or{}).get('confirmation_request')==token:
                return store.read(owner,path.stem)
        current=store.read(owner,parent['id'],cache_snapshot=False)
        if (current['status']!=parent['status'] or current['control_generation']!=parent['control_generation']
                or digest(current['optimizer_trials'])!=digest(parent['optimizer_trials'])):
            raise ValueError('Source study changed after review')
        if not comparable(controller.backend.fingerprint(parent['initial_config']),prepared['fingerprint']):
            raise ValueError('Training inputs changed after review; prepare a fresh confirmation preview')
        settings=copy.deepcopy(prepared['settings']);settings['source']['confirmation_request']=token
        return store.create(owner,settings,parent['initial_config'],parent['initial_overrides'],
            prepared['fingerprint'],parent['holdouts'],parent['comparison'],queued=True,
            training_exclusions=parent.get('training_exclusions'),optimizer_research_version=1,
            scoring_study=prepared['plan'],study_rubric=parent['rubric'],study_instructions=parent['ai_instructions'])


def retained_digest(record):
    """Authenticate this server-created fixed-contract child before an explicit Start."""
    plan=record.get('scoring_study') or {};settings=record.get('settings') or {};source=settings.get('source') or {}
    if (plan.get('kind')!='confirmations' or source.get('id')!=plan.get('parent')
            or not re.fullmatch('[a-f0-9]{64}',source.get('confirmation_request',''))):
        raise ValueError('Missing reviewed confirmation provenance')
    if any(settings.get(k)!=v for k,v in plan['launch_contract'].items()):
        raise ValueError('Reviewed confirmation settings changed; prepare a new follow-up')
    if digest(record['rubric'])!=plan['rubric_digest'] or digest(record['ai_instructions'])!=plan['instructions_digest']:
        raise ValueError('Frozen confirmation evaluation rules changed')
    from backend.loops.pb8_loop_store import apply_run_limit
    if frozen(apply_run_limit(settings,record['initial_config']),record['initial_overrides'])!=plan['frozen_digest']:
        raise ValueError('Frozen confirmation input changed')
    return digest([source,plan,record['rubric'],record['ai_instructions']])
