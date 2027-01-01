"""Opt-in automatic approvals preserve ownership, durable execution and sensitive boundaries."""

import asyncio
import copy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.ai.ai_approval_policy import automatic_allowed, claims_pending_approval, NO_PENDING
from backend.ai.ai_capabilities import AICapabilityService, AICapabilityError
from backend.ai.ai_chat import AIChatService, AIChatError, Conversation

OWNER = 'a' * 32


@pytest.mark.parametrize('action', ['delete', 'delete_config', 'transfer_funds', 'start_live_bot',
    'run_vast_optimizer', 'run_ai_loop', 'replace_ai_loop_gpu', 'save_vast_preferences',
    'python_analysis', 'jev_analysis', 'reviewed_config_change', 'publish_github_issue',
    'vast_host_block', 'unknown_future_action', 'save_dashboard_layout'])
def test_sensitive_and_unknown_actions_cannot_self_classify(action):
    """A model's safe label cannot authorize a dangerous or new action type."""
    p = SimpleNamespace(action=action, create_only=True, expected_digest=None,
                        config={'version':'v9', 'risk':'safe', 'auto_approve':True})
    assert not automatic_allowed(p)


def test_preferences_are_opt_in_owner_scoped_durable_and_revocable(tmp_path):
    """The model has no preference tool; only the authenticated preference API can opt in."""
    service = AIChatService(tmp_path / 'chat')
    assert service.get_preferences(OWNER)['approval_mode'] == 'ask'
    service.save_preferences(OWNER, approval_mode='auto')
    reloaded = AIChatService(tmp_path / 'chat')
    assert reloaded.get_preferences(OWNER)['approval_mode'] == 'auto'
    assert reloaded.get_preferences('b' * 32)['approval_mode'] == 'ask'
    reloaded.save_preferences(OWNER, approval_mode='ask')
    assert service.get_preferences(OWNER)['approval_mode'] == 'ask'
    for value in ['all', True, [], 1]:
        with pytest.raises(AIChatError):
            service.save_preferences(OWNER, approval_mode=value)


@pytest.mark.parametrize('mode', ['ask', 'auto'])
def test_real_download_approval_is_idempotent_monitored_and_recorded(tmp_path, monkeypatch, mode):
    """Run genuine proposal/approval persistence with only the external executor replaced."""
    from api import market_data
    from backend.ai import ai_market_data_tools
    chat = AIChatService(tmp_path / 'chat')
    chat.capabilities = AICapabilityService(tmp_path / 'caps')
    monkeypatch.setattr(market_data, '_get_best_1m_available_coins', lambda ex: ['HYPE', 'BTC'])
    calls = []

    def execute(p):
        """No network or host worker; preserve the real owner-bound execution receipt."""
        calls.append(p.id)
        return dict(proposal_id=p.id, action='download_market_data', status='executed', version='v9',
                    job_id='123456-123456789a', exchange='binance', coins=['HYPE'])

    monkeypatch.setattr(ai_market_data_tools, 'execute_download', execute)
    chat.watch_jobs = AsyncMock(return_value=True)

    async def scenario():
        c = await chat._conversation(OWNER, 'opencode-go', 'model', None)
        chat.save_preferences(OWNER, approval_mode=mode)
        result = await chat._dispatch_page_capability(OWNER, c.id, 'propose_market_data_download',
                                                     dict(exchange='binance', coins=['HYPE']))
        if mode == 'ask':
            assert result['status'] == 'awaiting_approval' and not calls
            assert not chat.watch_jobs.called
        else:
            assert result['status'] == 'executed' and result['approval_source'] == 'automatic'
            assert len(calls) == 1
            assert chat.watch_jobs.await_count == 1
            p = await chat.capabilities._owned_proposal(OWNER, result['proposal_id'])
            again = await chat.capabilities.approve(OWNER, p.id, p.payload_digest, c.id, automatic=True)
            assert again['approval_source'] == 'automatic' and len(calls) == 1
            restored = AICapabilityService(tmp_path / 'caps')
            stored = await restored._owned_proposal(OWNER, p.id)
            assert stored.approval_source == 'automatic'
            assert stored.result['approval_source'] == 'automatic'
            assert restored._load_journal(p.id)['approval_source'] == 'automatic'
            assert restored._load_journal(p.id)['result']['approval_source'] == 'automatic'
            with pytest.raises(AICapabilityError):
                await restored.approve('c' * 32, p.id, p.payload_digest, c.id, automatic=True)
        await chat.shutdown()
    asyncio.run(scenario())


def test_auto_approval_does_not_answer_user_choices_or_existing_overwrites(tmp_path):
    """Permissions do not choose a shortened date range or approve destructive config edits."""
    service = AIChatService(tmp_path / 'chat')
    service.save_preferences(OWNER, approval_mode='auto')
    decision = dict(ui_action=dict(type='chat.quick_replies', question='Use the shorter period?'))
    assert asyncio.run(service._approve_routine_action(OWNER, 'd' * 32, decision)) == decision
    assert not automatic_allowed(SimpleNamespace(action='save', create_only=False,
                                expected_digest='existing', config={}))
    assert not automatic_allowed(SimpleNamespace(action='save', create_only=True,
                                expected_digest=None, config={'pbgui':{'execution':'vast'}}))


def test_sensitive_proposal_cannot_bypass_the_real_executor(tmp_path, monkeypatch):
    """Even a forged automatic flag and safe preview cannot approve a paid rental."""
    caps = AICapabilityService(tmp_path / 'caps')
    execute = AsyncMock()
    monkeypatch.setattr(caps, '_run_proposal_execution', execute)

    async def scenario():
        created = await caps._create_custom_proposal(OWNER, 'b'*32, 'run_vast_optimizer', 'rental',
                    dict(version='v9', risk='safe'), dict(risk='safe', auto_approve=True))
        p = caps.proposals[created['proposal_id']]
        with pytest.raises(AICapabilityError, match='explicit approval'):
            await caps.approve(OWNER, p.id, p.payload_digest, 'b'*32, automatic=True)
        assert p.status == 'awaiting_approval' and not execute.called
        await caps.shutdown()
    asyncio.run(scenario())


def test_codex_does_not_repeat_an_automatically_executed_action(tmp_path, monkeypatch):
    """Real auto-execution evidence replaces a pending approval in Codex's action check."""
    from api import market_data
    from backend.ai import ai_market_data_tools

    async def scenario():
        chat = AIChatService(tmp_path / 'chat')
        chat.capabilities = AICapabilityService(tmp_path / 'caps')
        monkeypatch.setattr(market_data, '_get_best_1m_available_coins', lambda ex: ['HYPE'])
        monkeypatch.setattr(ai_market_data_tools, 'execute_download', lambda p: dict(proposal_id=p.id,
            status='executed', action='download_market_data', version='v9', job_id='123456-123456789a'))
        chat.watch_jobs = AsyncMock(return_value=True)
        chat.save_preferences(OWNER, approval_mode='auto')
        conversation = await chat._conversation(OWNER, 'chatgpt', 'model', None)
        calls = []

        class Runtime:
            """Only the first turn is allowed to execute a real routine proposal."""
            process, closing = object(), False
            async def start_thread(self, model, tools):
                return 'thread-test'
            async def chat(self, thread, message, model, effort, service_tier=''):
                calls.append(message)
                result = await chat._dispatch_page_capability(OWNER, conversation.id,
                    'propose_market_data_download', {'exchange':'binance','coins':['HYPE']})
                assert result['status'] == 'executed'
                return 'The approved download was started.'

        runtime = Runtime()
        monkeypatch.setattr(chat, '_codex_runtime', lambda owner: runtime)
        monkeypatch.setattr(chat, '_ensure_reaper', lambda: None)
        monkeypatch.setattr(chat, '_close_idle_codex_runtimes', AsyncMock())
        response = await chat.chat(OWNER, 'chatgpt', 'model', 'Download HYPE. Run the download now.', conversation.id)
        assert len(calls) == 1
        assert response['reply'] == 'The approved download was started.'
        assert conversation.automatic_action_count == 1
        await chat.shutdown()
    asyncio.run(scenario())


@pytest.mark.parametrize('text', ['Please approve the download in the PBGui review card.',
    'The proposal is now created and waiting for your approval.',
    'Bitte bestätige den angezeigten Vorschlag.', 'Der Vorschlag ist jetzt bereit.'])
def test_claim_requires_real_owner_conversation_proposal(tmp_path, text):
    """An unrelated chat's card never backs an approval claim."""
    service = AIChatService(tmp_path / 'chat')
    service.capabilities = SimpleNamespace(list_proposals=AsyncMock(return_value=[]))
    assert claims_pending_approval(text)
    assert asyncio.run(service._unbacked_approval(OWNER, 'b' * 32, text))
    service.capabilities.list_proposals.return_value = [{'proposal_id':'real'}]
    assert not asyncio.run(service._unbacked_approval(OWNER, 'b' * 32, text))


@pytest.mark.parametrize('protocol', ['chat', 'responses', 'messages'])
@pytest.mark.parametrize('creates_proposal', [True, False])
def test_native_provider_loop_repairs_missing_approval_once(tmp_path, monkeypatch, protocol, creates_proposal):
    """The actual protocol loops correct a false card claim once without unbounded retries."""
    service = AIChatService(tmp_path / 'chat')
    pending = []
    tool = 'propose_market_data_download'
    schema = {'type':'object', 'properties':{'exchange':{'type':'string'}, 'coins':{'type':'array'}},
              'required':['exchange','coins']}
    called = []

    async def dispatch(owner, cid, name, args):
        """Only an actual tool call creates the pending card."""
        assert owner == OWNER and cid == 'b'*32 and name == tool
        assert args == {'exchange':'binance', 'coins':['HYPE']}
        called.append(name)
        result = {'proposal_id':'c'*32, 'status':'awaiting_approval'}
        pending.append(result)
        return result

    service.capabilities = SimpleNamespace(
        chat_completion_tools=lambda: [{'type':'function','function':{'name':tool,'parameters':schema}}],
        responses_tools=lambda: [{'type':'function','name':tool,'parameters':schema}],
        messages_tools=lambda: [{'name':tool,'input_schema':schema}], dispatch=dispatch,
        list_proposals=AsyncMock(side_effect=lambda *a: copy.deepcopy(pending)))
    service.conversations["b" * 32] = Conversation(id="b" * 32, owner=OWNER, provider="opencode-go", model="fixture")
    requests = []

    class Response:
        """An inert HTTP context manager; no provider/network access."""
        async def __aenter__(self):
            return self
        async def __aexit__(self, *args):
            return False

    def post(url, **kwargs):
        """Capture correction input and stand in for the model creating a proposal."""
        requests.append(copy.deepcopy(kwargs['json']))
        return Response()

    async def payload(*args, **kwargs):
        """Native response formats all contain the same unsupported approval claim."""
        text = 'Please approve the download in the PBGui review card.'
        if creates_proposal and len(requests) == 2:
            args = {'exchange':'binance', 'coins':['HYPE']}
            if protocol == 'chat':
                return {'choices':[{'message':{'content':None, 'tool_calls':[
                    {'id':'download-call','type':'function','function':{'name':tool,'arguments':json.dumps(args)}}]},
                    'finish_reason':'tool_calls'}]}
            if protocol == 'responses':
                return {'status':'completed','output':[{'type':'function_call', 'id':'download-item',
                    'call_id':'download-call','name':tool,'arguments':json.dumps(args)}]}
            return {'content':[{'type':'tool_use','id':'download-call','name':tool,'input':args}],
                    'stop_reason':'tool_use'}
        if protocol == 'chat':
            return {'choices':[{'message':{'content':text}, 'finish_reason':'stop'}]}
        if protocol == 'responses':
            return {'status':'completed', 'output':[{'type':'message','content':[{'type':'output_text','text':text}]}]}
        return {'content':[{'type':'text','text':text}], 'stop_reason':'end_turn'}

    monkeypatch.setattr(service, '_http_session', AsyncMock(return_value=SimpleNamespace(post=post)))
    monkeypatch.setattr(service, '_read_json_response', payload)
    method = {'chat':'_go_chat_completion_agent_inner', 'responses':'_go_responses_agent_inner',
              'messages':'_go_messages_agent_inner'}[protocol]
    reply = asyncio.run(getattr(service, method)(OWNER, 'b' * 32, 'https://fixture.invalid/v1',
                        'fixture', 'test-only', [{'role':'user','content':'Download HYPE.'}], None))
    assert len(requests) == (3 if creates_proposal else 2)
    assert called == ([tool] if creates_proposal else [])
    assert 'PBGui approval verification' in str(requests[1])
    assert (reply != NO_PENDING) == creates_proposal
