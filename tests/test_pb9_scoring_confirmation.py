"""Isolated confirmation follow-ups preserve source evidence, limits and ownership."""
import asyncio
import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api.loop_optimizer_engine import LoopConfirm
from backend.pb9.pb9_scoring_confirmation import build, catalog, prepare, create
from backend.pb9.pb9_scoring_study import CRITERIA, CAGR, progress
from tests.test_pb9_scoring_study import study, evaluate_trial, METRICS
from tests.test_pb9_loop_research import native_research
from tests.test_pb9_ai_loops import native_config


@pytest.fixture
def completed(study):
    """A controlled source has measured trials, with no real native input or provider."""
    row,_=study
    from backend.loops.pb8_loop_store import fresh_optimizer_config,apply_run_limit
    from backend.loops.pb9_loop_policy import hsl_policy
    from backend.pb9.pb9_scoring_study import frozen
    row['initial_config']=fresh_optimizer_config(row['initial_config'])
    hsl_policy(row['settings'],row['initial_config'],apply=True)
    row['scoring_study']['frozen_digest']=frozen(apply_run_limit(row['settings'],row['initial_config']),row['initial_overrides'])
    while progress(row)['stage']=='coverage':
        evaluate_trial(row,progress(row)['available_slots'][0])
    for metric in ('sharpe_ratio_strategy_equity','sortino_ratio_strategy_equity','pain_index_fraction_strategy_equity'):
        evaluate_trial(row,progress(row)['available_slots'][0],[
            {'metric':CAGR,'goal':'max','reducer':'min'},
            {'metric':metric,'goal':'max' if 'ratio' in metric else 'min','reducer':'min' if 'ratio' in metric else 'max'}])
    while progress(row)['stage']=='confirmation':
        evaluate_trial(row,progress(row)['available_slots'][0])
    row.update(status='completed',control_generation=0, fingerprint={'pb8':'a'*40,'data':'b'*64,'data_signature_version':3},
               holdouts=[],training_exclusions=[],comparison=copy.deepcopy(row['initial_config']['backtest']),
               ai_instructions={'name':'default','version':1,'digest':'c'*64,'text':'Frozen source instructions'})
    row['rubric']=[{'goal':'gain','metrics':[c['metric']],'direction':c['direction'],'target':None} for c in CRITERIA]
    return row


def test_selected_settings_credit_completed_trials_only(completed):
    """Selected groups retain their history and request only missing physical trials."""
    options=catalog(completed)
    one=next(o for o in options if o['existing_trials']==1)
    three=next(o for o in options if o['existing_trials']==3)
    plan=build(completed,[one['operation'],three['operation']],3)
    assert plan['required_trials']==2
    assert len(plan['reference_trials'])==4
    assert {s['source_operation'] for s in plan['confirmation_slots']}=={one['operation']}
    assert plan['criteria']==completed['scoring_study']['criteria']
    assert plan['frozen_digest']==completed['scoring_study']['frozen_digest']
    assert completed['scoring_study'].get('kind') is None


@pytest.mark.parametrize('bad', ['active','foreign','duplicate','already_complete'])
def test_invalid_source_or_selection_is_rejected(completed,bad):
    """No implicit re-baseline, cross-owner ID, duplicate or unnecessary spending."""
    item=catalog(completed)[0];ops=[item['operation']];total=3
    if bad=='active':completed['status']='running'
    if bad=='foreign':ops=['f'*32]
    if bad=='duplicate':ops*=2
    if bad=='already_complete':total=3;ops=[next(o for o in catalog(completed) if o['existing_trials']==3)['operation']]
    with pytest.raises(ValueError):build(completed,ops,total)


@pytest.fixture
def confirmation_env(completed,native_research,monkeypatch):
    """Persist the synthetic completed source in a real isolated owner store."""
    env=native_research;store=env.controller.store
    # Bypass only native config admission for this synthetic historical snapshot.
    monkeypatch.setattr('backend.loops.pb8_loop_store.validate_cloud_loop_config',lambda *args:None)
    row=store.create(completed['owner'],completed['settings'],completed['initial_config'],{},
        completed['fingerprint'],[],completed['comparison'],queued=True,optimizer_research_version=1,
        scoring_study=completed['scoring_study'])
    completed=copy.deepcopy(completed);completed['id']=row['id']
    store.update(row['owner'],row['id'],lambda current:current.update(completed))
    monkeypatch.setattr(env.controller.backend,'fingerprint',lambda cfg:copy.deepcopy(completed['fingerprint']),raising=False)
    monkeypatch.setattr('backend.ai.ai_loop_objectives.validate_template_rubric',lambda *args:None)
    return env,completed


def test_review_and_atomic_child_creation_are_replay_safe(confirmation_env):
    """An explicit reviewed budget queues once and never rewrites or starts the parent."""
    env,parent=confirmation_env;store=env.controller.store
    option=next(o for o in catalog(parent) if o['existing_trials']==1)
    body=LoopConfirm(operations=[option['operation']],total_trials=3,hours=2)
    before=store.read(parent['owner'],parent['id'],cache_snapshot=False)
    prepared=prepare(env.controller,parent['owner'],parent['id'],body)
    assert prepared['preview']['additional_trials']==2
    assert prepared['preview']['required_validations']==9
    assert prepared['settings']['max_runs']==2 and prepared['settings']['max_rounds']==2
    child=create(env.controller,parent['owner'],prepared,prepared['preview']['preview_digest'])
    replay=create(env.controller,parent['owner'],prepared,prepared['preview']['preview_digest'])
    assert child['id']==replay['id'] and child['status']=='queued' and child['jobs']==[]
    assert child['rubric']==parent['rubric'] and child['ai_instructions']==parent['ai_instructions']
    assert child['settings']['goals']==parent['settings']['goals']
    assert child['settings']['max_total_rental_budget_usd'] is None
    assert progress(child)['stage']=='confirmation'
    assert store.read(parent['owner'],parent['id'],cache_snapshot=False)==before
    assert not env.controller.backend.starts


def test_changed_data_and_preview_are_rejected(confirmation_env,monkeypatch):
    """Historical credit cannot cross a changed input/runtime or an unreviewed preview."""
    env,parent=confirmation_env
    op=next(o for o in catalog(parent) if o['existing_trials']==1)['operation']
    body=LoopConfirm(operations=[op],hours=2)
    prepared=prepare(env.controller,parent['owner'],parent['id'],body)
    with pytest.raises(ValueError,match='review changed'):
        create(env.controller,parent['owner'],prepared,'0'*64)
    monkeypatch.setattr(env.controller.backend,'fingerprint',lambda cfg:{**parent['fingerprint'],'data':'changed'})
    with pytest.raises(ValueError,match='changed'):
        prepare(env.controller,parent['owner'],parent['id'],body)
    with pytest.raises(ValueError,match='changed'):
        create(env.controller,parent['owner'],prepared,prepared['preview']['preview_digest'])


def test_followup_starts_only_planned_confirmation_and_restores(confirmation_env):
    """The actual controller skips catalogue coverage and keeps the reviewed source rubric."""
    env,parent=confirmation_env
    op=next(o for o in catalog(parent) if o['existing_trials']==1)['operation']
    prepared=prepare(env.controller,parent['owner'],parent['id'],LoopConfirm(operations=[op],hours=2))
    row=create(env.controller,parent['owner'],prepared,prepared['preview']['preview_digest'])
    env.controller.ai=SimpleNamespace(preflight=AsyncMock(return_value={'loop_profile':{'context':4_000_000,'page_tokens':1500,'output_tokens':1000}}),decide=AsyncMock(side_effect=AssertionError('No new interpretation')))
    env.controller.action(row['owner'],row['id'],'start')
    async def run():
        """One scheduling transition makes a confirmation, without a real backend launch."""
        try:
            await env.controller.tick(row['owner'],row['id'])
            child=env.controller.store.read(row['owner'],row['id'])
            assert child['phase']=='optimize',child.get('last_error')
            assert len(child['jobs'])==1
            job=child['jobs'][0]
            assert job['research']['purpose']=='confirm'
            assert job['research']['source_operation']==op
            assert progress(json.loads(json.dumps(child)))['stage']=='confirmation'
        finally:await env.controller.close()
    asyncio.run(run())


def test_confirmation_program_completes_with_historical_control(confirmation_env,monkeypatch):
    """Two new trials join one source trial while an existing three-trial control is reused."""
    from backend.loops.pb8_loop_store import evaluate
    from backend.loops.pb8_loop_ai_v2 import validate_decision
    from backend.loops.pb8_loop_research import validate_assessment
    from backend.loops.pb8_loop_observer import ObserverJobs
    env,parent=confirmation_env
    options=catalog(parent);one=next(o for o in options if o['existing_trials']==1)
    control=next(o for o in options if o['existing_trials']==3)
    prepared=prepare(env.controller,parent['owner'],parent['id'],LoopConfirm(
        operations=[one['operation'],control['operation']],hours=2))
    row=create(env.controller,parent['owner'],prepared,prepared['preview']['preview_digest'])
    backend=env.controller.backend;original_poll=backend.poll
    def poll(record,job):
        """Return authentic executed-input proof with synthetic native completion."""
        result=original_poll(record,job)
        if job['kind']=='optimizer':result['executed_config']=copy.deepcopy(job['config'])
        return result
    def observations(record,job):
        """Keep independent fixed-window CPU evidence finite and qualified."""
        values={c['metric']:.1 for c in CRITERIA};values[CAGR]=.3+.01*job['round']
        return {'metrics':values,'per_report':[values],'exact':True,'reports':1,
                'assessment':{**evaluate(values,record['rubric']),'simulation_complete':True}}
    monkeypatch.setattr(backend,'poll',poll);monkeypatch.setattr(backend,'observations',observations)
    monkeypatch.setattr(backend,'candidates',lambda record,job:[{'id':'candidate_'+job['operation'],
        'optimizer_job':job['operation'],'config':job['config'],'overrides':{},'metrics':{CAGR:.3}}])
    monkeypatch.setattr(ObserverJobs,'plan',lambda self,record:record)
    class AI:
        """Validate every answer using production research contracts without provider calls."""
        preflight=AsyncMock(return_value={'loop_profile':{'context':4_000_000,'page_tokens':1500,'output_tokens':1000}})
        async def decide(self,record,stage,evidence):
            """The frozen plan alone authorizes repetitions and completion."""
            assert stage!='interpret'
            if stage=='select':
                return validate_decision(record,stage,evidence,json.dumps({'candidate_ids':[evidence['candidates'][0]['id']],'reason':'Common CPU allowance'}))
            op=next(j['operation'] for j in reversed(record['jobs']) if j['kind']=='optimizer')
            assessment={'criteria':copy.deepcopy(CRITERIA),'recommendations':[{'operation':op,'reason':'Measured trial'}],'reason':'Historical control retained'}
            checked=validate_assessment(record,evidence['observations'],assessment,include_trials=True)
            view=progress({**record,'optimizer_trials':checked['_trials'],'observations':evidence['observations']})
            finished=view['stage']=='complete'
            decision={'reason':'Fixed-input confirmation','finish':finished,'winner_operation':next(iter(evidence['winner_options']),None),
                'evaluation_criteria':copy.deepcopy(CRITERIA),'optimizer_assessment':assessment,'variants':[]}
            if not finished:
                slot=view['available_slots'][0]
                decision['variants']=[{'base_optimizer':'initial','optimizer_patch':{'scoring':slot['scoring']},
                    'experiment':{'study_slot':slot['id'],'purpose':'confirm','source_operation':slot['source_operation'],'budget_fraction':1},'reason':'Next reviewed repeat'}]
            return validate_decision(record,stage,evidence,json.dumps(decision))
    env.controller.ai=AI();env.controller.action(row['owner'],row['id'],'start')
    async def run():
        """Finish both new slots with the ordinary queue/controller and then restore."""
        try:
            for _ in range(60):
                await env.controller.tick(row['owner'],row['id'])
                child=env.controller.store.read(row['owner'],row['id'])
                if child['status'] in {'completed','unconfirmed','failed','paused'}:break
            assert child['status']=='completed',(child.get('reason'),child.get('last_error'),child.get('repair_error'))
            assert progress(child)['completed_trials']==2
            assert len([j for j in child['jobs'] if j['kind']=='optimizer'])==2
            assert all(g['trial_count']==3 for g in child['optimizer_assessment']['groups'])
            restored=json.loads(json.dumps(child))
            assert progress(restored)['stage']=='complete'
            from backend.loops.pb8_loop_research import recommendation_configs
            assert recommendation_configs(child)['recommendations']
        finally:await env.controller.close()
    asyncio.run(run())


def test_vast_requires_new_explicit_budget_and_keeps_source_cap(confirmation_env,monkeypatch):
    """No confirmation can inherit the previous five-dollar authorization."""
    env,parent=confirmation_env
    env.controller.store.update(parent['owner'],parent['id'],lambda r:r['settings'].update(execution='vast',max_total_rental_budget_usd=5))
    op=next(o for o in catalog(parent) if o['existing_trials']==1)['operation']
    body=LoopConfirm(operations=[op],hours=2)
    with pytest.raises(ValueError,match='separate total rental budget'):
        prepare(env.controller,parent['owner'],parent['id'],body)
    monkeypatch.setattr('backend.vast.vast_queue.CloudQueue',lambda:SimpleNamespace(read=lambda:{'gpu_preferences':{'hours':16}}))
    prepared=prepare(env.controller,parent['owner'],parent['id'],body.model_copy(update={'total_rental_budget_usd':1}))
    assert prepared['preview']['settings']['max_total_rental_budget_usd']==1
    assert env.controller.store.read(parent['owner'],parent['id'])['settings']['max_total_rental_budget_usd']==5


def test_internal_ai_preview_proposal_and_approval_queue_only(confirmation_env,tmp_path,monkeypatch):
    """The real owned capability/approval service uses the same confirmation contract."""
    from backend.ai.ai_capabilities import AICapabilityService
    from api import loop_optimizer_v9
    env,parent=confirmation_env
    service=AICapabilityService(tmp_path/'ai')
    chat_id='d'*32
    chat=SimpleNamespace(get_conversation=AsyncMock(return_value={'messages':[
        {'role':'user','content':'Prepare targeted confirmations, preserving the original study rules. Do not start.'}]}))
    monkeypatch.setattr(loop_optimizer_v9,'_controller',env.controller)
    monkeypatch.setattr(loop_optimizer_v9,'get_ai_chat_service',lambda:chat)
    env.controller.ai=SimpleNamespace(preflight=AsyncMock())
    op=next(o for o in catalog(parent) if o['existing_trials']==1)['operation']
    args={'loop_id':parent['id'],'operations':[op],'total_trials':3,'hours':2}
    async def run():
        """No native action occurs until approval, and approval creates only a queued child."""
        try:
            preview=await service.dispatch(parent['owner'],chat_id,'get_pb9_ai_loop_confirmation_preview',args)
            assert preview['additional_trials']==2
            draft=await service.dispatch(parent['owner'],chat_id,'propose_pb9_ai_loop_confirmation',args)
            assert len(env.controller.store.list(parent['owner']))==1
            proposal=service.proposals[draft['proposal_id']]
            approved=await service.approve(parent['owner'],proposal.id,proposal.payload_digest,chat_id)
            child=env.controller.store.read(parent['owner'],approved['loop_id'])
            assert child['status']=='queued' and child['jobs']==[]
            assert child['scoring_study']['kind']=='confirmations'
            request=await service.pb9_loop_tools._request(parent['owner'],chat_id)
            payload,start_preview=service.pb9_loop_tools._prepare_run(parent['owner'],{'operation':'start','loop_id':child['id']},
                {k:child['settings'][k] for k in ('provider','model','profile','effort','service_tier')},request)
            assert payload['confirmation_start_digest']
            assert start_preview['settings']['goals']==parent['settings']['goals']
            replay=await service.approve(parent['owner'],proposal.id,proposal.payload_digest,chat_id)
            assert replay['loop_id']==child['id']
            assert len(env.controller.store.list(parent['owner']))==2
            assert not env.controller.backend.starts
        finally:await env.controller.close()
    asyncio.run(run())


def test_confirmation_routes_require_auth_and_exact_review(confirmation_env,tmp_path,monkeypatch):
    """The production endpoint rejects unapproved/stale requests before a child exists."""
    import inspect
    from fastapi import HTTPException
    from api.auth import require_auth
    from api.loop_optimizer_engine import LoopOptimizerEngine
    env,parent=confirmation_env
    engine=LoopOptimizerEngine(tmp_path,runtime='v9');engine._controller=env.controller
    monkeypatch.setattr(engine,'_owner',lambda session:parent['owner'])
    op=next(o for o in catalog(parent) if o['existing_trials']==1)['operation']
    body=LoopConfirm(operations=[op],hours=2)
    async def run():
        """A preview is read-only and cannot authorize a changed experiment payload."""
        try:
            response=await engine.confirmation_preview(parent['id'],body,object())
            assert json.loads(response.body)['additional_trials']==2
            with pytest.raises(HTTPException) as exc:
                await engine.queue_confirmations(parent['id'],body,object())
            assert exc.value.status_code==422
            invalid=body.model_copy(update={'authorization':True,'preview_digest':'0'*64})
            with pytest.raises(HTTPException) as exc:
                await engine.queue_confirmations(parent['id'],invalid,object())
            assert exc.value.status_code==422
            assert len(env.controller.store.list(parent['owner']))==1
        finally:await engine.shutdown()
    asyncio.run(run())
    for fn in (engine.confirmation_preview,engine.queue_confirmations):
        assert inspect.signature(fn).parameters['session'].default.dependency is require_auth


def test_confirmation_randomness_does_not_reuse_reference_seeds(monkeypatch):
    """Reference trials are not child jobs but still reserve their controller-owned seeds."""
    from backend.loops.pb8_loop_rng import allocate_seed
    values=iter([7,9,11])
    monkeypatch.setattr('backend.loops.pb8_loop_rng.secrets.randbelow',lambda limit:next(values))
    row={'initial_config':{'optimize':{'seed':7}},'jobs':[],
         'scoring_study':{'reference_trials':{'old':{'seed':9}}}}
    assert allocate_seed(row)==11


@pytest.mark.parametrize('change',['budget','goals','rubric','input'])
def test_reviewed_child_contract_cannot_drift(confirmation_env,change):
    """Launch and final preparation use the same immutable limits and source rules."""
    from backend.pb9.pb9_scoring_confirmation import retained_digest
    env,parent=confirmation_env
    op=next(o for o in catalog(parent) if o['existing_trials']==1)['operation']
    prepared=prepare(env.controller,parent['owner'],parent['id'],LoopConfirm(operations=[op],hours=2))
    child=create(env.controller,parent['owner'],prepared,prepared['preview']['preview_digest'])
    assert retained_digest(child)
    if change=='budget':child['settings']['max_runs']+=1
    if change=='goals':child['settings']['goals']['text']='Changed constraints'
    if change=='rubric':child['rubric'][0]['target']=.9
    if change=='input':child['initial_config']['optimize']['iters']+=1
    if change=='input':
        # A pinned iters field is authoritatively restored; alter a real study input too.
        child['initial_config']['backtest']['start_date']='2024-01-01'
    with pytest.raises(ValueError):retained_digest(child)


@pytest.mark.parametrize('changed_data',[False,True])
def test_actual_start_rechecks_frozen_comparison_before_launch(confirmation_env,tmp_path,monkeypatch,changed_data):
    """Queued confirmations cannot silently re-baseline after runtime/data changes."""
    from api.loop_optimizer_engine import LoopOptimizerEngine,LoopAction
    from fastapi import HTTPException
    env,parent=confirmation_env
    op=next(o for o in catalog(parent) if o['existing_trials']==1)['operation']
    prepared=prepare(env.controller,parent['owner'],parent['id'],LoopConfirm(operations=[op],hours=2))
    child=create(env.controller,parent['owner'],prepared,prepared['preview']['preview_digest'])
    engine=LoopOptimizerEngine(tmp_path,runtime='v9');engine._controller=env.controller
    monkeypatch.setattr(engine,'_owner',lambda session:parent['owner'])
    monkeypatch.setattr(engine,'get_ai_chat_service',lambda:SimpleNamespace(get_preferences=lambda owner:{'jev_max_cost_usd':.1}))
    def initial(name,settings,bundle):
        """The source is unchanged unless this isolated case intentionally changes its proof."""
        fingerprint=copy.deepcopy(parent['fingerprint'])
        if changed_data:fingerprint['data']='different'
        return copy.deepcopy(bundle['config']),copy.deepcopy(bundle['override_configs']),fingerprint,[],copy.deepcopy(parent['comparison'])
    monkeypatch.setattr(env.controller.backend,'initial',initial)
    env.controller.ai=SimpleNamespace(preflight=AsyncMock())
    async def run():
        """The route may change queued state, but cannot start any native process itself."""
        try:
            if changed_data:
                with pytest.raises(HTTPException) as exc:await engine.loop_action(child['id'],LoopAction(action='start'),object())
                assert exc.value.status_code==422
                assert env.controller.store.read(parent['owner'],child['id'])['status']=='queued'
            else:
                await engine.loop_action(child['id'],LoopAction(action='start'),object())
                assert env.controller.store.read(parent['owner'],child['id'])['status']=='running'
            assert not env.controller.backend.starts
        finally:await engine.shutdown()
    asyncio.run(run())
