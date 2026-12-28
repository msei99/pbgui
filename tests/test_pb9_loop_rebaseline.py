"""Offline recovery review, cross-request idempotency and fresh-baseline admission."""
import asyncio
import copy
import json
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.auth import require_auth
from api.loop_optimizer_engine import LoopOptimizerEngine, LoopStart
from backend.loops.pb8_loop_store import LoopStore

OWNER = 'a'*32


@pytest.fixture
def recovery(tmp_path, monkeypatch):
    """Real native routes/store, synthetic artifacts, and no host processes or providers."""
    monkeypatch.setattr('backend.loops.pb8_loop_store.validate_cloud_loop_config',lambda *args:None)
    config = json.loads((Path(__file__).parent/'fixtures/pb9_optimize_metadata.json').read_text())['template']
    config['pbgui'] = {}
    engine = LoopOptimizerEngine(tmp_path,runtime='v9')
    store = LoopStore(tmp_path/'loops');store.runtime='v9'
    identity = {'pb8':'b'*40,'runtime':'v9','data':'c'*64,'data_status':'verified_files','data_signature_version':3}
    class Backend:
        """Only temporary native proposals are visible; launch methods deliberately do not exist."""
        def fingerprint(self, current):
            """Represent the explicit current input used for both review and final admission."""
            return copy.deepcopy(identity)
        def initial(self, name, settings, bundle):
            """Keep the supplied native bundle and comparison without touching a PB9 installation."""
            value=copy.deepcopy(bundle)
            return value['config'],value['override_configs'],self.fingerprint(value['config']),[],value['config']['backtest']
        def candidates(self, record, job):
            """Retained optimizer configurations are proposals with historical measurements."""
            return [{'id':'c_'+str(index),'optimizer_job':job['operation'], 'config':copy.deepcopy(config),
                'overrides':{},'metrics':{'cagr_fraction_strategy_equity':.2+index},
                'metric_basis':{'source':'native_optimizer'},'source':{'artifact':str(index)+'.json'}} for index in range(3)]
    controller=engine._controller;controller.store=store;controller.backend=Backend()
    controller.ai=SimpleNamespace(preflight=AsyncMock(return_value={}))
    session=SimpleNamespace(user_id=OWNER)
    engine._owner=lambda value:value.user_id
    engine.get_ai_chat_service=lambda:SimpleNamespace(get_preferences=lambda owner:{'jev_max_cost_usd':.01})
    settings=LoopStart(config_name='fixture',provider='chatgpt',model='fixture',execution='gpu',
        hours=6,max_runs=25,max_rounds=25,max_validations=40).model_dump(exclude={'authorization'})
    parent=store.create(OWNER,settings,config,{},copy.deepcopy(identity),[],copy.deepcopy(config['backtest']))
    def failed(row):
        """Reproduce the old controller's pre-validation fingerprint failure."""
        row.update(status='unconfirmed',phase='validate',cleanup_done=True,
            reason='PB8 version or input data changed; comparison was stopped before a new launch',
            rubric=[{'goal':'cagr','metrics':['cagr_fraction_strategy_equity'],'direction':'max','target':None,'scale':1,'weight':1}],
            jobs=[{'operation':'d'*32,'name':'retained','kind':'optimizer','round':0,
                   'status':'complete','started':True,'config':copy.deepcopy(config),'overrides':{},
                   'backend':{'execution':'gpu','id':'retained'}}])
    parent=store.update(OWNER,parent['id'],failed)
    app=FastAPI();app.include_router(engine.router,prefix='/loops')
    app.dependency_overrides[require_auth]=lambda:session
    with TestClient(app) as client:
        yield SimpleNamespace(client=client,engine=engine,controller=controller,store=store,parent=parent,
            session=session,identity=identity,body={'round':0,'rounds':25,'hours':6,
                'selection':{'provider':'chatgpt','model':'fixture'}})


def preview(env):
    """Obtain an exact read-only review without creating a run."""
    response=env.client.post('/loops/'+env.parent['id']+'/rebaseline-preview',json=env.body)
    assert response.status_code==200,response.text
    return response.json()


def execute(env, review):
    """Queue the reviewed child without starting it."""
    return env.client.post('/loops/'+env.parent['id']+'/rebaseline',json={**env.body,
        'authorization':True,'preview_digest':review['preview_digest']})


def test_rebaseline_preview_and_idempotent_queued_child_preserve_parent(recovery):
    """Native proposals survive, while all new comparison evidence starts empty."""
    env=recovery;before=env.store.read(OWNER,env.parent['id'])
    review=preview(env)
    assert review['candidate_count']==3 and review['fresh_baseline_required'] and review['queued_only']
    assert len(env.store.list(OWNER))==1
    assert env.store.read(OWNER,env.parent['id'])==before
    response=execute(env,review)
    assert response.status_code==201,response.text
    child=env.store.read(OWNER,response.json()['id'])
    assert child['status']=='queued' and child['phase']=='select'
    assert child['deadline'] is None and child.get('started_at') is None
    assert child.get('baseline') is None
    assert child['best'] is None and child['history']==[] and child['jobs']==[]
    assert child['baseline_required'] and len(child['candidates'])==3
    assert all(proposal['metrics']=={} and proposal['prior_evidence']['status']=='unvalidated_previous_dataset'
               for proposal in child['candidates'])
    assert child['fingerprint']==env.identity
    assert child['rubric']==before['rubric']
    assert child['ai_instructions']==before['ai_instructions']
    repeated=execute(env,review)
    assert repeated.status_code==201 and repeated.json()['id']==child['id']
    assert len(env.store.list(OWNER))==2
    parent=env.store.read(OWNER,env.parent['id']);parent.pop('rebaseline_children');parent['updated_at']=before['updated_at']
    assert parent==before


@pytest.mark.parametrize('version', [None, 1])
def test_rebaseline_preserves_parent_research_contract_without_fabricating_trials(recovery, version):
    """New research recovery stays research; historical runs retain their old contract."""
    env = recovery
    if version is not None:
        env.store.update(OWNER, env.parent['id'], lambda row: row.update(
            optimizer_research_version=version, optimizer_trials={}))
    response = execute(env, preview(env))
    assert response.status_code == 201, response.text
    child = env.store.read(OWNER, response.json()['id'])
    assert child.get('optimizer_research_version') == version
    assert not child.get('optimizer_trials')
    assert child['status'] == 'queued' and not child['jobs']
    assert child.get('optimizer_assessment') is None


@pytest.mark.parametrize('change',['data','commit','settings','authorization','owner','live','collected'])
def test_recovery_rejects_stale_or_unowned_reviews_without_creating_work(recovery,change):
    """Neither changed inputs nor a replay with another scope can create or launch a child."""
    env=recovery;review=preview(env)
    if change=='data':env.identity['data']='e'*64
    if change=='commit':env.identity['pb8']='f'*40
    if change=='settings':env.body['hours']=4
    if change=='owner':env.session.user_id='f'*32
    if change=='live':env.store.update(OWNER,env.parent['id'],lambda row:row.update(status='running'))
    if change=='collected':env.store.update(OWNER,env.parent['id'],lambda row:row.update(cleanup_done=False))
    if change=='authorization':
        response=env.client.post('/loops/'+env.parent['id']+'/rebaseline',json={**env.body,'preview_digest':review['preview_digest']})
    else:response=execute(env,review)
    assert response.status_code>=400,response.text
    assert len(env.store.list(OWNER))==1


def test_recovery_retry_repairs_interrupted_parent_link_without_duplicate(recovery,monkeypatch):
    """A child committed before a failed parent update remains complete and recoverable."""
    env=recovery;review=preview(env);update=env.store.update
    def failed_link(owner, identifier, mutation):
        """Interrupt only the final link write, after atomic child creation."""
        if identifier==env.parent['id']:raise OSError('isolated parent link failed')
        return update(owner,identifier,mutation)
    monkeypatch.setattr(env.store,'update',failed_link)
    assert execute(env,review).status_code==500
    child=next(row for row in env.store.list(OWNER) if row['id']!=env.parent['id'])
    assert child['phase']=='select' and child['baseline_required'] and child['rebaseline']
    monkeypatch.setattr(env.store,'update',update)
    result=execute(env,review)
    assert result.status_code==201 and result.json()['id']==child['id']
    assert len(env.store.list(OWNER))==2


def test_concurrent_recovery_requests_create_one_complete_child(recovery):
    """The source lock serializes double submissions without partial initialization."""
    from concurrent.futures import ThreadPoolExecutor
    from backend.loops.pb9_loop_rebaseline import create
    from api.loop_optimizer_engine import LoopRebaseline
    env=recovery
    body=LoopRebaseline(**env.body)
    prepared=asyncio.run(env.engine._rebaseline_prepared(env.parent['id'],body,env.session))
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(lambda _:create(env.controller,OWNER,prepared,prepared['preview']['preview_digest']),range(2)))
    assert results[0]['id']==results[1]['id']
    assert all(row['phase']=='select' and row['rebaseline'] and row['baseline_required'] for row in results)
    assert len(env.store.list(OWNER))==2


def test_final_admission_rechecks_data_after_artifact_preparation(recovery,monkeypatch):
    """Changed data between candidate reading and publication cannot be accepted implicitly."""
    env=recovery;review=preview(env);calls=[]
    def fingerprint(config):
        """Expose a changed input only at final creation admission."""
        calls.append(True)
        return {**env.identity,'data':env.identity['data'] if len(calls)==1 else 'f'*64}
    monkeypatch.setattr(env.controller.backend,'fingerprint',fingerprint)
    response=execute(env,review)
    assert response.status_code==422,response.text
    assert 'changed after review' in response.text
    assert len(env.store.list(OWNER))==1


def test_large_retained_cohort_uses_per_proposal_bounds_and_archive_storage(recovery,monkeypatch):
    """A real-size 297-candidate cohort is not rejected by the single-config 512-KB limit."""
    env=recovery
    proposal=env.controller.backend.candidates(env.parent,env.parent['jobs'][0])[0]
    cohort=[{**copy.deepcopy(proposal),'id':'c_'+str(index)} for index in range(297)]
    assert len(json.dumps(cohort).encode())>512*1024
    monkeypatch.setattr(env.controller.backend,'candidates',lambda *args:copy.deepcopy(cohort))
    review=preview(env)
    assert review['candidate_count']==297
    response=execute(env,review)
    assert response.status_code==201,response.text
    child=env.store.read(OWNER,response.json()['id'])
    assert len(child['candidates'])==297 and child['phase']=='select'
    assert all(proposal['metrics']=={} for proposal in child['candidates'])


@pytest.mark.parametrize('complete',[False,True])
def test_recovery_requires_new_complete_baseline_before_candidate_selection(recovery,monkeypatch,complete):
    """A restored optimizer cohort cannot bypass current-data baseline admission."""
    env=recovery;response=execute(env,preview(env));assert response.status_code==201,response.text
    child=env.store.update(OWNER,response.json()['id'],lambda row:row.update(status='running',deadline=time.time()+3600))
    decision=AsyncMock(side_effect=AssertionError('AI candidate selection ran before a fresh baseline'))
    monkeypatch.setattr(env.controller,'decision',decision)
    monkeypatch.setattr(env.controller.backend,'validation_config',lambda row,candidate:row['initial_config'],raising=False)
    def job(row,kind,config,overrides,reason,**kwargs):
        """A baseline is only a local synthetic pending job; no native process is created."""
        return {'operation':('e' if kind=='baseline' else 'f')*32,'kind':kind,'round':-1 if kind=='baseline' else row['round'],
                'status':'queued','config':config,'overrides':overrides,**kwargs}
    monkeypatch.setattr(env.controller,'job',job)
    asyncio.run(env.controller._tick(child))
    baseline=env.store.read(OWNER,child['id'])
    assert baseline['phase']=='baseline' and baseline['jobs'][0]['kind']=='baseline'
    assert baseline['validation_count']==1
    baseline=env.store.update(OWNER,child['id'],lambda row:row['jobs'][0].update(status='complete'))
    monkeypatch.setattr(env.controller,'sync_jobs',AsyncMock(side_effect=lambda row:row))
    monkeypatch.setattr(env.controller.backend,'observations',lambda *args:{'assessment':{'comparable':True,'simulation_complete':complete},'metrics':{}},raising=False)
    asyncio.run(env.controller._tick(baseline))
    result=env.store.read(OWNER,child['id'])
    assert result['phase']=='select' if complete else result['status']=='failed'
    assert not decision.await_count
    if complete:
        decision.side_effect=None
        decision.return_value={'candidate_ids':['c_0'],'reason':'Validate one retained proposal against the fresh baseline'}
        asyncio.run(env.controller._tick(result))
        validating=env.store.read(OWNER,child['id'])
        assert validating['phase']=='validate'
        assert [job['kind'] for job in validating['jobs']]==['baseline','validation']
        assert validating['jobs'][-1]['candidate']['metrics']=={}
