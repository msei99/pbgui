"""OpenRouter shares Loop preflight, owner-bound evidence and durable paid budgets."""
import asyncio
import copy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from backend.ai.ai_chat import AIChatError
from backend.loops.pb8_loop_ai import LoopAI as ProductionLoopAI
from backend.loops.pb8_loop_ai_policy import DecisionLedger, budget_identity, paid_cost
from backend.loops.pb8_loop_evidence import LoopAIPause
from tests.loop_ai_transport import LoopAI
from tests.test_pb8_loop_optimizer import record, OWNER


def metadata(model='model',free=False):
    return dict(id=model,canonical_slug=model,protocol='chat',context=262144,output_limit=4096,
        provider='openrouter',tools=True,loop_tool_support=True,free=free,cost={'input':1,'output':2},
        reasoning_variants=[{'id':'medium','type':'effort','value':'medium'}],loop_data_collection='deny')


def fake_chat(meta):
    def key(owner):
        assert owner==OWNER
        return 'owner-router-key'
    return SimpleNamespace(_validate_provider_model=AsyncMock(return_value=meta),
        _selected_reasoning_variant=Mock(),_validate_model_service_tier=Mock(),
        credentials=SimpleNamespace(load_openrouter_key=key,
            load_go_key=Mock(side_effect=AssertionError('Wrong provider key'))),
        _openrouter_data_collection=lambda *a:'deny',_http_session=AsyncMock(return_value=object()))


def test_loop_request_schema_and_paid_preflight(record):
    from api.loop_optimizer_engine import LoopStart
    body=LoopStart(config_name='source',provider='openrouter',model='model',max_rounds=2)
    assert body.provider=='openrouter'
    store,row=record; meta=metadata(); chat=fake_chat(meta); ai=ProductionLoopAI(store,chat)
    s={**row['settings'],'provider':'openrouter','model':'model'}
    with pytest.raises(LoopAIPause,match='Confirm positive'):
        asyncio.run(ai.preflight(OWNER,s))
    provisional=asyncio.run(ai.preflight(OWNER,s,check_budget=False))
    assert provisional['loop_data_collection']=='deny' and provisional['loop_profile']['context']==262144
    s.update(ai_budget_confirmed=True,ai_decision_token_limit=100000,ai_decision_usd_limit=1)
    s['ai_budget_model']=budget_identity(s,provisional)
    assert asyncio.run(ai.preflight(OWNER,s))['id']=='model'
    changed={**s,'model':'other-model'}
    with pytest.raises(LoopAIPause): asyncio.run(ai.preflight(OWNER,changed))
    chat.credentials.load_go_key.assert_not_called()


@pytest.mark.parametrize('version', ['v8', 'v9'])
@pytest.mark.parametrize('provider', ['openrouter', 'opencode-zen'])
@pytest.mark.parametrize('saved_definition', [False, True])
@pytest.mark.parametrize('confirmed', [False, True])
def test_new_loop_binds_explicit_paid_budget_before_creation(tmp_path, monkeypatch,
        version, provider, saved_definition, confirmed):
    """Direct starts and saved/AI queues bind reviewed limits before real preflight."""
    from fastapi import HTTPException
    from api.loop_optimizer_engine import LoopOptimizerEngine, LoopStart

    engine = LoopOptimizerEngine(runtime=version)
    meta = metadata()
    meta['provider'] = provider
    ai = ProductionLoopAI(SimpleNamespace(root=tmp_path), fake_chat(meta))
    created = []

    async def create(owner, settings, *args, **kwargs):
        await ai.preflight(owner, settings)
        created.append(copy.deepcopy(settings))
        return settings

    monkeypatch.setattr(engine, '_controller', SimpleNamespace(ai=ai, create=create))
    monkeypatch.setattr(engine, 'get_ai_chat_service', lambda: SimpleNamespace(
        get_preferences=lambda owner: {'jev_max_cost_usd': .01}))
    monkeypatch.setattr(engine, 'projection', lambda row: row)
    monkeypatch.setattr(engine, '_log', lambda *args, **kwargs: None)
    body = LoopStart(config_name='source', provider=provider, model='model', max_rounds=2,
        ai_decision_token_limit=5000000, ai_decision_usd_limit=.1,
        ai_budget_confirmed=confirmed, authorization=True)
    definition = {'name': 'saved', 'source': {}, 'bundle': {}} if saved_definition else None

    if not confirmed:
        with pytest.raises(HTTPException, match='Confirm positive'):
            asyncio.run(engine._start_loop(body, definition=definition, owner=OWNER))
        assert not created
        return

    response = asyncio.run(engine._start_loop(body, definition=definition, owner=OWNER))
    assert response.status_code == 201
    settings = created[0]
    assert settings['ai_budget_model'] == budget_identity(settings, meta)
    assert settings['ai_decision_token_limit'] == 5000000
    assert settings['ai_decision_usd_limit'] == .1
    changed = dict(settings, ai_decision_usd_limit=.2)
    with pytest.raises(LoopAIPause, match='Confirm positive'):
        asyncio.run(ai.preflight(OWNER, changed))


def test_openrouter_price_and_context_unknown_are_not_assumed_free(record):
    store,row=record; meta=metadata(); meta['cost']={}; chat=fake_chat(meta)
    ai=ProductionLoopAI(store,chat); s={**row['settings'],'provider':'openrouter','model':'model'}
    with pytest.raises(LoopAIPause,match='pricing'): asyncio.run(ai.preflight(OWNER,s))
    meta['cost']={'input':1,'output':2};meta['context']=128000
    with pytest.raises(LoopAIPause,match='256k'): asyncio.run(ai.preflight(OWNER,s,check_budget=False))


def test_openrouter_budget_reservations_survive_reconstruction(record):
    store,row=record
    def configure(r):
        r.update(status='running')
        r['settings'].update(provider='openrouter',ai_budget_confirmed=True,
            ai_decision_token_limit=3000,ai_decision_usd_limit=.02)
    row=store.update(OWNER,row['id'],configure)
    meta=metadata();meta['cost']['request']=.01
    first=DecisionLedger(store,row,'select','frozen',meta)
    first.reserve(100,100)
    restored=DecisionLedger(store,store.read(OWNER,row['id']),'select','frozen',meta)
    assert restored.paid and restored.state()['usd']>.01
    with pytest.raises(LoopAIPause,match='exceeds'): restored.reserve(100,100)
    assert len(restored.state()['calls'])==1
    assert paid_cost(meta,100,100)==pytest.approx(.0103)


@pytest.mark.parametrize('failure',['none','different_model','truncated','privacy_changed','cancel'])
def test_openrouter_native_evidence_dialog_uses_only_own_model_and_key(record,monkeypatch,failure):
    from backend.ai import ai_openrouter_chat
    store,row=record
    row['settings'].update(provider='openrouter',model='selected/model',effort='medium')
    meta=metadata('selected/model',free=True)
    chat=fake_chat(meta)
    calls=[]
    async def request(session,key,body,selected,**kw):
        assert key=='owner-router-key' and selected is meta
        assert body['model']=='selected/model' and body['reasoning']=={'effort':'medium'}
        assert body['provider']['data_collection']=='deny' and kw['data_collection']()=='deny'
        assert body['stream'] is False and kw['stream'] is False
        assert all(t['function']['name']=='loop_evidence' for t in body['tools'])
        calls.append(copy.deepcopy(body))
        if failure=='cancel': raise asyncio.CancelledError()
        if len(calls)==1:
            return {'model':'selected/model','choices':[{'finish_reason':'tool_calls','message':{
                'role':'assistant','content':None,'reasoning_details':[{'type':'reasoning.encrypted','data':'fixture-signature'}],
                'tool_calls':[{'id':'read-1','type':'function','function':{'name':'loop_evidence',
                    'arguments':json.dumps({'path':'/data/stage','offset':0})}}]}}]}
        assert body['messages'][-2]['reasoning_details'][0]['data']=='fixture-signature'
        return {'model':'other/model' if failure=='different_model' else 'selected/model',
            'choices':[{'finish_reason':'length' if failure=='truncated' else 'stop',
                'message':{'content':'{"done":true}'}}]}
    monkeypatch.setattr(ai_openrouter_chat,'request',request)
    if failure=='privacy_changed': chat._openrouter_data_collection=lambda *a:'allow'
    ai=LoopAI(store,chat)
    if failure=='none':
        text,_=asyncio.run(ai._request(row,meta,{'stage':'select'},1000))
        assert json.loads(text)=={'done':True} and len(calls)==2
    elif failure=='cancel':
        with pytest.raises(asyncio.CancelledError): asyncio.run(ai._request(row,meta,{'stage':'select'},1000))
    else:
        with pytest.raises((AIChatError,LoopAIPause,ValueError)):
            asyncio.run(ai._request(row,meta,{'stage':'select'},1000))
    if failure=='privacy_changed': assert calls==[]
    chat.credentials.load_go_key.assert_not_called()


def test_openrouter_json_reader_keeps_same_evidence_contract(record,monkeypatch):
    from backend.ai import ai_openrouter_chat
    from backend.loops.pb8_loop_ai_v2 import _ACTIVE
    from backend.loops.pb8_loop_ai_policy import ModelProfiles
    from backend.loops.pb8_loop_evidence import EvidenceStore,EvidenceSession
    store,row=record
    row=store.update(OWNER,row['id'],lambda r:r['settings'].update(provider='openrouter',model='selected/model',effort=''))
    meta=metadata('selected/model',free=True);meta.update(tools=False,loop_tool_support=False)
    runtime=ModelProfiles(store.root).load(row['settings'],meta)
    runtime['streaming']=False
    assert runtime['tool_mode']=='json'
    evidence=EvidenceStore(store)
    frozen=evidence.create(row,{}, {'stage':'select'},[])
    session=EvidenceSession(evidence,frozen,1500)
    ledger=DecisionLedger(store,row,'select',frozen['sha256'],meta)
    calls=[]
    async def request(http,key,body,selected,**kw):
        assert not body.get('tools') and body['provider']['data_collection']=='deny'
        calls.append(copy.deepcopy(body))
        if len(calls)==1:
            answer=json.dumps({'loop_evidence':{'path':'/data/stage','offset':0}})
        else:
            assert 'loop_evidence_results' in body['messages'][-1]['content']
            answer='{"done":true}'
        return {'model':'selected/model','choices':[{'finish_reason':'stop','message':{'content':answer}}]}
    monkeypatch.setattr(ai_openrouter_chat,'request',request)
    async def scenario():
        token=_ACTIVE.set(dict(profile=runtime,session=session,ledger=ledger,instructions='Use provided evidence.',validate=None))
        try: return await ProductionLoopAI(store,fake_chat(meta))._request(row,meta,{'stage':'select'},1000)
        finally: _ACTIVE.reset(token)
    text,_=asyncio.run(scenario())
    assert json.loads(text)=={'done':True} and len(calls)==2
    assert len(ledger.state()['calls'])==2


def test_additional_openrouter_charges_enter_model_budget():
    from tests.test_ai_openrouter_chat import projected
    meta=projected(pricing={'prompt':'0','completion':'0','request':'0.01','input_cache_write':'0.000002'})
    assert not meta['free']
    assert meta['cost']['request']==.01 and meta['cost']['cache_write']==2
    assert paid_cost(meta,1000,0)==pytest.approx(.012)
    meta['cost']['request']=None
    with pytest.raises(LoopAIPause,match='per-request pricing'):paid_cost(meta,1000,0)


def test_real_openrouter_http_adapter_drives_two_evidence_calls(record):
    from tests.test_ai_deepseek import HTTP,Response
    store,row=record
    row['settings'].update(provider='openrouter',model='selected/model',effort='')
    first=Response({'model':'selected/model','choices':[{'finish_reason':'tool_calls','message':{
        'role':'assistant','content':None,'tool_calls':[{'id':'native-read','type':'function','function':{
            'name':'loop_evidence','arguments':json.dumps({'path':'/data/stage','offset':0})}}]}}]})
    second=Response({'model':'selected/model','choices':[{'finish_reason':'stop','message':{'role':'assistant','content':'{"done":true}'}}]})
    http=HTTP(first,second)
    meta=metadata('selected/model',free=True);chat=fake_chat(meta)
    chat._http_session=AsyncMock(return_value=http)
    text,_=asyncio.run(LoopAI(store,chat)._request(row,meta,{'stage':'select'},1000))
    assert json.loads(text)=={'done':True} and len(http.sent)==2
    assert all(url=='https://openrouter.ai/api/v1/chat/completions' for url,kw in http.sent)
    assert all(kw['headers']['Authorization']=='Bearer owner-router-key' for url,kw in http.sent)
    assert all(kw['json']['stream'] is False for url,kw in http.sent)
    assert first.closed and second.closed
    chat.credentials.load_go_key.assert_not_called()


def test_unknown_advertised_cache_fee_blocks_preflight_before_any_job(record):
    store,row=record;meta=metadata();meta['cost']['cache_write']=None
    with pytest.raises(LoopAIPause,match='cache-write pricing'):
        asyncio.run(ProductionLoopAI(store,fake_chat(meta)).preflight(OWNER,
            {**row['settings'],'provider':'openrouter','model':'model'},check_budget=False))


@pytest.mark.parametrize('message,temporary',[
    ('OpenRouter connection failed',True),('OpenRouter rate limit reached; try again later',True),
    ('OpenRouter rejected the API key; reconnect it in AI Setup',False)])
def test_openrouter_failure_obeys_common_retry_contract(record,monkeypatch,message,temporary):
    from backend.ai import ai_openrouter_chat
    from backend.loops.pb8_loop_ai import LoopAITransientError
    store,row=record;row['settings'].update(provider='openrouter',model='selected/model',effort='')
    meta=metadata('selected/model',free=True);chat=fake_chat(meta);calls=[]
    async def reject(*a,**kw):
        calls.append(1)
        raise AIChatError(message)
    monkeypatch.setattr(ai_openrouter_chat,'request',reject)
    with pytest.raises(LoopAITransientError if temporary else AIChatError):
        asyncio.run(LoopAI(store,chat)._request(row,meta,{'stage':'select'},1000))
    assert len(calls)==1  # Transport itself never repeats a billable request.
