"""Pinned adaptive-study provider selection and isolated protocol regressions."""
import asyncio
import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.ai import ai_strategy_advisor as advisor
from backend.ai import ai_strategy_transport as transport
from backend.ai.ai_chat import AIChatService

ANSWER = json.dumps({'rationale': 'Measured gain improved; test neighboring exit settings.',
                     'variants': [{'changes': [{'path': 'bot.global.strategy.ema_anchor.offset_base', 'value': .03}]}]})


def response(protocol, text=ANSWER):
    if protocol == 'responses':
        return {'status': 'completed', 'output': [{'type': 'message', 'content': [{'type': 'output_text', 'text': text}]}]}
    if protocol == 'messages':
        return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}
    return {'choices': [{'finish_reason': 'stop', 'message': {'content': text}}]}


def fixture_service(provider, protocol='chat', *, payload=None):
    calls = []
    metadata = {'id': 'selected-model', 'protocol': protocol, 'provider': provider,
                'output_limit': 8192, 'reasoning_variants': [{'id': 'medium', 'type': 'effort', 'value': 'medium'}]}
    async def validate(owner, p, model, profile):
        assert (owner, p, model, profile) == ('owner-a', provider, 'selected-model', 'profile-a')
        calls.append(('validate', p, model, profile))
        return metadata
    def key(owner):
        assert owner == 'owner-a'
        return 'fixture-token'
    class Reply:
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
    class Session:
        def post(self, url, **kw):
            calls.append(('http', url, kw))
            assert kw['allow_redirects'] is False
            return Reply()
    async def session(): return Session()
    async def read(*args, **kw):
        assert kw['max_bytes'] == 2 * 1024 * 1024
        return payload if payload is not None else response(protocol)
    service = SimpleNamespace(_validate_provider_model=validate, _http_session=session,
        _read_json_response=read, credentials=SimpleNamespace(load_go_key=key, load_deepseek_key=key, load_openrouter_key=key),
        _openrouter_data_collection=lambda *args: 'deny')
    for name in ('_validate_model_effort', '_validate_model_service_tier', '_selected_reasoning_variant',
                 '_apply_reasoning_variant', '_apply_opencode_output_budget', '_opencode_request_headers',
                 '_validate_opencode_completion', '_chat_completion_text', '_response_text', '_messages_text'):
        setattr(service, name, getattr(AIChatService, name))
    settings = dict(provider=provider, model='selected-model', profile='profile-a', effort='medium', service_tier='')
    proposal = SimpleNamespace(owner='owner-a', id='a'*32, config={'advisor': settings})
    return service, proposal, calls


@pytest.mark.parametrize('provider', ['opencode-go', 'opencode-zen'])
@pytest.mark.parametrize('protocol', ['chat', 'messages', 'responses'])
def test_opencode_decision_uses_reviewed_protocol_without_tools(provider, protocol):
    service, proposal, calls = fixture_service(provider, protocol)
    assert asyncio.run(transport.reply(service, proposal, {'count': 1}, 'Study only.', advisor.schema(['x']))) == ANSWER
    _, url, kw = next(c for c in calls if c[0]=='http')
    body = kw['json']
    assert body['model'] == 'selected-model' and not body.get('tools')
    assert not body.get('tool_choice') and not body.get('stream')
    assert 'schema' in (body.get('instructions') or body.get('system') or body['messages'][0]['content'])
    assert len([c for c in calls if c[0]=='http']) == 1
    assert 'fixture-token' not in json.dumps(body)
    assert body.get('max_output_tokens', body.get('max_tokens')) <= 8192


@pytest.mark.parametrize('provider', ['deepseek', 'openrouter'])
def test_direct_provider_uses_its_own_credentials_and_transport(monkeypatch, provider):
    service, proposal, calls = fixture_service(provider)
    module = __import__('backend.ai.ai_'+ ('deepseek' if provider=='deepseek' else 'openrouter_chat'), fromlist=['request'])
    async def request(session, key, body, *args, **kw):
        assert key == 'fixture-token' and body['model']=='selected-model' and not body.get('tools')
        if provider=='openrouter': assert kw['data_collection']()=='deny'
        calls.append(('direct', provider))
        return response('chat')
    monkeypatch.setattr(module, 'request', request)
    assert asyncio.run(transport.reply(service, proposal, {'count':1}, 'Study.', advisor.schema(['x'])))==ANSWER
    assert ('direct', provider) in calls and not any(c[0]=='http' for c in calls)


def test_chatgpt_decision_owns_ephemeral_tool_free_runtime(monkeypatch):
    from backend.ai import ai_chat
    service, proposal, calls = fixture_service('chatgpt')
    service._profile_runtime=lambda owner, profile: SimpleNamespace(root=Path('/fixture/profile-a'))
    class Runtime:
        def __init__(self, owner, root):
            assert owner=='owner-a' and root==Path('/fixture/profile-a')
        async def start_thread(self, model):
            assert model=='selected-model' and self.research_mode and self.research_analysis_only
            assert 'Study.' in self.loop_instructions and Path(self.research_cwd).is_dir()
            self.workspace=self.research_cwd
            return 'isolated-thread'
        async def chat(self, thread, message, model, effort, tier):
            assert (thread,model,effort,tier)==('isolated-thread','selected-model','medium','')
            assert json.loads(message)=={'count':1}
            return ANSWER
        async def close(self): calls.append(('close',))
    monkeypatch.setattr(ai_chat,'CodexRuntime',Runtime)
    assert asyncio.run(transport.reply(service, proposal, {'count':1}, 'Study.', advisor.schema(['x'])))==ANSWER
    assert ('close',) in calls


def test_claude_decision_keeps_native_schema_and_reviewed_effort():
    service, proposal, calls=fixture_service('claude-code')
    async def reply(owner, model, history, instructions, **kw):
        assert owner=='owner-a' and model=='selected-model'
        assert kw['effort']=='medium' and kw['output_schema']==advisor.schema(['x']) and not kw.get('tools')
        calls.append(('claude',))
        return ANSWER
    service._claude_reply=reply
    assert asyncio.run(transport.reply(service,proposal,{'count':1},'Study.',advisor.schema(['x'])))==ANSWER
    assert ('claude',) in calls


@pytest.mark.parametrize('protocol', ['chat','responses','messages'])
def test_tool_request_never_becomes_an_adaptive_decision(protocol):
    payload=response(protocol)
    if protocol=='chat': payload['choices'][0]['message']['tool_calls']=[{'name':'delete'}]
    elif protocol=='responses': payload['output'].append({'type':'function_call','name':'delete'})
    else: payload['content'].append({'type':'tool_use','name':'delete'})
    service,proposal,calls=fixture_service('opencode-go',protocol,payload=payload)
    with pytest.raises(ValueError,match='unavailable tool'):
        asyncio.run(transport.reply(service,proposal,{},'Study.',advisor.schema(['x'])))
    assert len([c for c in calls if c[0]=='http'])==1


def test_provider_error_does_not_retry_or_fallback():
    service,proposal,calls=fixture_service('opencode-go')
    proposal.config['advisor']['parameters']={'x':1}
    async def fail(*args,**kw):
        calls.append(('failed',))
        raise RuntimeError('fixture transport unavailable')
    service._http_session=fail
    result=asyncio.run(advisor.decide(service,proposal,{}))
    assert result=={'error':'AI study decision unavailable'}
    assert calls.count(('failed',))==1 and not any(c[0]=='http' for c in calls)


def test_unsupported_provider_cannot_silently_interpolate():
    with pytest.raises(ValueError,match='Selected provider'):
        transport.validate_selection({'provider':'other','model':'m'})


def test_selection_context_restores_legacy_claude_binding():
    old=advisor.chat_model.set('legacy-claude')
    try:
        assert advisor.selection()=={'model':'legacy-claude'}
        selected={'provider':'opencode-go','model':'selected-model','effort':'medium'}
        token=advisor.chat_selection.set(selected)
        try:
            value=advisor.selection();value['model']='mutated'
            assert advisor.selection()==selected
        finally: advisor.chat_selection.reset(token)
        assert advisor.selection()=={'model':'legacy-claude'}
    finally: advisor.chat_model.reset(old)


@pytest.mark.parametrize('provider', sorted(transport.PROVIDERS))
def test_new_study_review_pins_all_model_settings(monkeypatch, tmp_path, provider):
    from backend.ai import ai_strategy_study as study
    from backend.ai import ai_pb9_backtests as variants
    from api import backtest_v9 as bt
    from tests.test_ai_strategy_study import SOURCE, REF, PARAM
    source=copy.deepcopy(SOURCE)
    monkeypatch.setattr(variants,'_source',lambda *a:('pbgui://backtest/v9/'+'c'*32,{'config_name':'original','path':'p'},source))
    monkeypatch.setattr(bt,'_result',lambda *a:tmp_path)
    monkeypatch.setattr(bt,'_native',lambda cfg,*a:(cfg,{'commit':'fixture'}))
    monkeypatch.setattr(bt,'_queue_settings',lambda:{'autostart':False})
    monkeypatch.setattr(study,'metrics',lambda *a:copy.deepcopy(REF))
    selected=dict(provider=provider,model='selected-model',profile='profile-a',effort='medium',service_tier='')
    token=advisor.chat_selection.set(selected)
    try:
        payload,preview=study.prepare(None,{'version':'v9','resource':'p','max_backtests':5,
            'variants':[{'path':PARAM+'threshold_base','value':.03}]})
    finally: advisor.chat_selection.reset(token)
    assert all(payload['advisor'][k]==v for k,v in selected.items())
    assert payload['advisor']['max_calls']==1 and payload['max_backtests']==5
    assert preview['advisor']==payload['advisor']
    assert source==SOURCE and set(payload['advisor']['parameters'])=={PARAM+'threshold_base'}


def test_authenticated_chat_context_isolated_between_owners():
    from backend.ai.ai_chat import Conversation
    async def scenario():
        service=AIChatService.__new__(AIChatService)
        service.state_lock=asyncio.Lock()
        first=Conversation('a'*32,'owner-a','opencode-go','model-a',effort='medium')
        second=Conversation('b'*32,'owner-b','chatgpt','model-b',chatgpt_profile='profile-b')
        service.conversations={first.id:first,second.id:second}
        async def dispatch(owner,conversation,tool,args):
            await asyncio.sleep(0)
            c=service.conversations[conversation]
            assert advisor.selection()==dict(provider=c.provider,model=c.model,effort=c.effort,
                profile=c.chatgpt_profile,service_tier=c.service_tier)
            return {'ok':True}
        async def approve(owner,chat,result): return result
        service.capabilities=SimpleNamespace(dispatch=dispatch)
        service._approve_routine_action=approve
        await asyncio.gather(*(service._dispatch_page_capability(c.owner,c.id,'propose_pb9_strategy_study',{})
                               for c in (first,second)))
        assert advisor.chat_selection.get() is None
    asyncio.run(scenario())


@pytest.mark.parametrize('failure', [RuntimeError, asyncio.CancelledError])
def test_chatgpt_failed_decision_closes_owned_runtime(monkeypatch, failure):
    from backend.ai import ai_chat
    service,proposal,calls=fixture_service('chatgpt')
    service._profile_runtime=lambda *a: SimpleNamespace(root=Path('/fixture/profile-a'))
    class Runtime:
        def __init__(self,*a): pass
        async def start_thread(self,*a): return 'owned'
        async def chat(self,*a): raise failure('interrupted fixture')
        async def close(self): calls.append(('closed',))
    monkeypatch.setattr(ai_chat,'CodexRuntime',Runtime)
    with pytest.raises(failure):
        asyncio.run(transport.reply(service,proposal,{},'Study.',advisor.schema(['x'])))
    assert calls.count(('closed',))==1


@pytest.mark.parametrize('protocol', ['chat','responses','messages'])
def test_truncated_decision_is_rejected_before_json_or_action(protocol):
    payload=response(protocol)
    if protocol=='chat': payload['choices'][0]['finish_reason']='length'
    elif protocol=='responses': payload.update(status='incomplete',incomplete_details={'reason':'max_output_tokens'})
    else: payload['stop_reason']='max_tokens'
    service,proposal,calls=fixture_service('opencode-go',protocol,payload=payload)
    from backend.ai.ai_chat import AIChatError
    with pytest.raises(AIChatError,match='output limit'):
        asyncio.run(transport.reply(service,proposal,{},'Study.',advisor.schema(['x'])))
    assert len([c for c in calls if c[0]=='http'])==1
