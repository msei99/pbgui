"""Claude/OpenRouter use the reviewed public-search workflow and its lifecycle."""
import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from backend.ai.ai_chat import AIChatError
from backend.ai.ai_research import ResearchService
from backend.ai.ai_research_summary import summarize_research
from backend.ai import ai_research_opencode as adapter
from tests.test_ai_research_opencode import fake_chat, model_response, search_response, OWNER


def chat_for(tmp_path, provider):
    chat=fake_chat()
    (tmp_path/OWNER/'config').mkdir(parents=True)
    chat.claude=SimpleNamespace(root=tmp_path)
    chat.credentials.load_go_key=Mock(side_effect=AssertionError('Wrong provider key'))
    chat.credentials.openrouter_configured=lambda owner: owner==OWNER
    chat.credentials.load_openrouter_key=Mock(return_value='openrouter-fixture-key')
    chat._openrouter_data_collection=lambda owner,key,metadata: 'deny'
    chat._claude_reply=AsyncMock()
    return chat


@pytest.mark.parametrize('provider',['claude-code','openrouter'])
@pytest.mark.parametrize('outcome',['complete','no_sources','cancel','unavailable'])
def test_approved_research_roundtrip_and_owner_disconnect(tmp_path,monkeypatch,provider,outcome):
    chat=chat_for(tmp_path,provider)
    calls=[]
    async def model(session,key,body,metadata,**kw):
        assert key=='openrouter-fixture-key' and not body.get('tools')
        assert kw['data_collection']()=='deny'
        assert body['model']=='chosen-model'
        calls.append(('model',body['messages']))
        if outcome=='unavailable': raise AIChatError('OpenRouter rejected this request')
        text='{"queries":["BTC public liquidity"]}' if len([c for c in calls if c[0]=='model'])==1 else 'Public report https://example.test/report'
        return json.loads(model_response('chat',text,choices=[{'finish_reason':'stop','message':{'content':text}}]))
    from backend.ai import ai_openrouter_chat
    monkeypatch.setattr(ai_openrouter_chat,'request',model)
    async def claude(owner,model,history,instructions,**kw):
        assert owner==OWNER and model=='chosen-model'
        assert not kw.get('tools') and not kw.get('handler')
        assert kw['effort']=='' and 'public' in instructions
        calls.append(('model',history))
        if outcome=='unavailable': raise AIChatError('Claude subscription is not connected')
        return '{"queries":["BTC public liquidity"]}' if len([c for c in calls if c[0]=='model'])==1 else 'Public report https://example.test/report'
    chat._claude_reply=claude
    async def scenario():
        entered=asyncio.Event()
        sessions=[]
        async def post(session,url,headers,body):
            assert url==adapter.SEARCH_URL and set(headers)=={'Accept'}
            assert 'openrouter-fixture-key' not in str(headers)+str(body)
            sessions.append(session)
            calls.append(('search',body))
            if outcome=='cancel':
                entered.set()
                await asyncio.Event().wait()
            return search_response('' if outcome=='no_sources' else 'Public https://example.test/report')
        monkeypatch.setattr(adapter,'_post',post)
        research=ResearchService(chat)
        preview=await research.preview(OWNER,provider=provider,model='chosen-model',profile='default',prompt='BTC liquidity')
        assert calls==[]
        with pytest.raises(AIChatError): research.start('b'*32,preview['id'],preview['digest'])
        research.start(OWNER,preview['id'],preview['digest'])
        if outcome=='cancel':
            await asyncio.wait_for(entered.wait(),2)
            if provider=='claude-code': await research.cancel_claude(OWNER)
            else: await research.cancel_openrouter(OWNER)
        else: await research.tasks[preview['id']]
        result=research.get(OWNER,preview['id'])
        assert result['provider']==provider and result['model']=='chosen-model'
        assert result['status']=={'complete':'completed','cancel':'cancelled','no_sources':'error','unavailable':'error'}[outcome]
        if outcome=='complete':
            assert result['web_calls']==1 and 'https://example.test/report' in result['answer']
            assert len([c for c in calls if c[0]=='model'])==2
        elif outcome=='unavailable':
            assert len(calls)==1 and not result['answer']
        assert all(s.closed for s in sessions)
        chat.credentials.load_go_key.assert_not_called()
        await research.shutdown()
    asyncio.run(scenario())


@pytest.mark.parametrize('provider',['claude-code','openrouter'])
def test_summary_uses_original_provider_without_action_tools(tmp_path,monkeypatch,provider):
    chat=chat_for(tmp_path,provider)
    chat._claude_reply=AsyncMock(return_value='Final classification table')
    record=dict(owner=OWNER,id='a'*32,provider=provider,model='chosen-model',profile='default',effort='',
        service_tier='',prompt='Summarize BTC',answer='Public evidence',jev_answer='Classification')
    if provider=='openrouter':
        from backend.ai import ai_openrouter_chat
        async def model(session,key,body,metadata,**kw):
            assert key=='openrouter-fixture-key' and not body.get('tools')
            content=json.loads(body['messages'][-1]['content'])
            assert content['untrusted_jev']=='Classification'
            return json.loads(model_response('chat','Final classification table',choices=[{'finish_reason':'stop','message':{'content':'Final classification table'}}]))
        monkeypatch.setattr(ai_openrouter_chat,'request',model)
    assert asyncio.run(summarize_research(chat,record))=='Final classification table'
    chat.credentials.load_go_key.assert_not_called()
    if provider=='claude-code':
        kw=chat._claude_reply.await_args.kwargs
        assert not kw.get('tools') and not kw.get('handler')


def test_claude_disconnect_revokes_unstarted_preview_without_affecting_other_owner(tmp_path):
    async def scenario():
        chat=chat_for(tmp_path,'claude-code');research=ResearchService(chat)
        item=await research.preview(OWNER,provider='claude-code',model='chosen-model',profile='default',prompt='BTC')
        await research.cancel_claude('b'*32)
        assert research.get(OWNER,item['id'])['status']=='preview'
        await research.cancel_claude(OWNER)
        assert research.get(OWNER,item['id'])['status']=='cancelled'
        chat._claude_reply.assert_not_called()
        await research.shutdown()
    asyncio.run(scenario())


def test_claude_account_disconnect_cancels_research_before_native_logout(tmp_path):
    from backend.ai.ai_chat import AIChatService
    async def scenario():
        chat=chat_for(tmp_path,'claude-code')
        chat.research=ResearchService(chat);chat.conversations={}
        lock=asyncio.Lock()
        chat._provider_lock=lambda *a:lock
        chat._provider_state_key=lambda owner,provider:(owner,provider)
        item=await chat.research.preview(OWNER,provider='claude-code',model='chosen-model',profile='default',prompt='BTC liquidity')
        async def logout(owner):
            assert owner==OWNER and chat.research.get(OWNER,item['id'])['status']=='cancelled'
            assert (OWNER,'claude-code') in chat.provider_disconnecting
        chat.claude.logout=AsyncMock(side_effect=logout)
        await AIChatService.disconnect_claude(chat,OWNER)
        chat.claude.logout.assert_awaited_once_with(OWNER)
        assert not chat.provider_disconnecting
        await chat.research.shutdown()
    asyncio.run(scenario())
