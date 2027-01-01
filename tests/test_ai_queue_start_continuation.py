"""A queue receipt must not strand a requested PB9 start behind a completion watch."""
import asyncio
import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from api import ai, backtest_v9 as bt
from backend.ai import ai_job_followups as jobs, ai_market_data_tools as tools
from backend.ai.ai_capabilities import AICapabilityService
from backend.ai.ai_chat import AIChatService

OWNER, CHAT, PROPOSAL = 'a'*32, 'b'*32, 'c'*32


def receipt():
    """Use native IDs but no external model, downloader or job process."""
    return dict(action='queue_backtests', version='v9', status='executed', proposal_id=PROPOSAL,
                queued=[dict(filename=str(uuid4()))], queued_count=1)


@pytest.fixture
def native_state(tmp_path, monkeypatch):
    """Read only an isolated mocked native queue; no writes or launch functions are used."""
    state = {'autostart': False, 'job': 'queued'}
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': state['autostart']})
    monkeypatch.setattr(bt, '_job_status', lambda job: (state['job'], {}))
    monkeypatch.setattr(bt, '_job_path', lambda job, suffix='': tmp_path/(job+suffix))
    monkeypatch.setattr(bt, '_read', lambda path: json.loads(Path(path).read_text()))
    monkeypatch.setattr(bt, '_start', lambda *a, **k: pytest.fail('Receipt must not launch a job'))
    return state, tmp_path


@pytest.mark.parametrize('autostart', [False, True])
def test_queue_receipt_separates_submission_from_execution(native_state, autostart):
    """Global autostart is observed, never changed, and a queue-only request stays queued."""
    state, _ = native_state
    state['autostart'] = autostart
    source = receipt(); before = copy.deepcopy(source)
    result = tools.backtest_queue_receipt(source)
    assert source == before
    assert result['autostart'] is autostart
    assert result['start_required'] is (not autostart)
    assert result['execution_status'] == ('queued_for_automatic_start' if autostart else 'queued_not_started')
    if not autostart:
        assert result['start_required_job_ids'] == [source['queued'][0]['filename']]
        assert 'propose_start_pb9_backtest' in result['next_step']
        assert 'queue-only' in result['next_step']
        assert jobs.subscription(PROPOSAL, result) is None
    else:
        assert jobs.subscription(PROPOSAL, result)['kind'] == 'backtest'


@pytest.mark.parametrize('state_name', ['pending', 'launched'])
def test_existing_authorized_start_is_not_proposed_twice(native_state, state_name):
    """Capacity-deferred reviewed starts already have a native start intent."""
    _, root = native_state
    source = receipt(); job = source['queued'][0]['filename']
    (root/(job+'.start.json')).write_text(json.dumps({'state': state_name}))
    result = tools.backtest_queue_receipt(source)
    assert not result['start_required']
    assert result['start_required_job_ids'] == []
    assert jobs.subscription(PROPOSAL, result)


def test_completed_replay_reports_native_state_without_new_start(native_state):
    """Approval replay must not turn a completed job into a new start request."""
    native_state[0]['job'] = 'complete'
    result = tools.backtest_queue_receipt(receipt())
    assert not result['start_required'] and result['job_states'][0]['status'] == 'complete'


def test_unreadable_policy_preserves_successful_receipt(native_state, monkeypatch):
    """Read-only enrichment failure cannot report a successful enqueue as a failed action."""
    monkeypatch.setattr(bt, '_queue_settings', lambda: (_ for _ in ()).throw(OSError('unavailable')))
    result = tools.backtest_queue_receipt(receipt())
    assert result['status'] == 'executed' and result['autostart'] is None
    assert result['start_required']


@pytest.mark.parametrize('execution_status', ['running', 'waiting_capacity', 'complete'])
def test_explicit_start_has_a_completion_watch(execution_status):
    """Deferred admission is still authorized; monitoring begins with the real start receipt."""
    result = dict(action='start_backtest_queue', status='executed', version='v9', job_id=str(uuid4()),
                  execution_status=execution_status)
    watch = jobs.subscription(PROPOSAL, result)
    assert watch['kind'] == 'backtest' and watch['ids'] == [result['job_id']]


def test_manual_approval_requests_start_instead_of_waiting_forever(native_state, monkeypatch):
    """Run the actual manual approval route through its hidden same-model continuation."""
    result = receipt(); chat = SimpleNamespace(watch_jobs=AsyncMock(return_value=True),
                                              start_turn=AsyncMock(return_value={'status': 'queued'}))
    monkeypatch.setattr(ai, 'get_ai_chat_service', lambda: chat)
    monkeypatch.setattr(ai, 'get_ai_capability_service', lambda: SimpleNamespace(approve=AsyncMock(return_value=result)))
    monkeypatch.setattr(ai, '_owner', lambda session: OWNER)
    response = asyncio.run(ai.approve_proposal(PROPOSAL,
        ai.ProposalDecisionRequest(payload_digest='sha256:'+'f'*64, conversation_id=CHAT), object()))
    payload = json.loads(response.body)
    assert payload['execution_status'] == 'queued_not_started'
    chat.watch_jobs.assert_not_awaited()
    message = chat.start_turn.await_args.args[2]
    assert 'propose_start_pb9_backtest' in message
    assert result['queued'][0]['filename'] in message
    assert 'PBGui monitors this job batch' not in message


def test_automatic_approval_gets_the_same_start_context(native_state, tmp_path, monkeypatch):
    """Auto approval retains policy/owner checks and cannot claim an unstarted job will finish."""
    async def run():
        service = AIChatService(tmp_path/'chat')
        try:
            conversation = await service._conversation(OWNER, 'opencode-go', 'model', None)
            service.save_preferences(OWNER, approval_mode='auto')
            proposal = SimpleNamespace(id=PROPOSAL, conversation_id=conversation.id, action='queue_backtests',
                                       config={'version':'v9'}, payload_digest='sha256:'+'f'*64)
            service.capabilities = SimpleNamespace(_owned_proposal=AsyncMock(return_value=proposal),
                                                   approve=AsyncMock(return_value=receipt()))
            service.watch_jobs = AsyncMock(return_value=True)
            result = await service._approve_routine_action(OWNER, conversation.id,
                        {'status':'awaiting_approval','proposal_id':PROPOSAL})
            assert result['status'] == 'executed' and result['start_required']
            assert result['execution_status'] == 'queued_not_started'
            assert 'propose_start_pb9_backtest' in result['next_step']
            service.watch_jobs.assert_not_awaited()
        finally:
            await service.shutdown()
    asyncio.run(run())


def test_unknown_native_state_is_not_reported_as_started_or_settled(native_state, monkeypatch):
    """Metadata failure must not invent a running job, even with autostart enabled."""
    native_state[0]['autostart'] = True
    monkeypatch.setattr(bt, '_job_status', lambda job: (_ for _ in ()).throw(HTTPException(404, 'missing')))
    result = tools.backtest_queue_receipt(receipt())
    assert result['execution_status'] == 'execution_state_unknown'
    assert result['job_states'][0]['status'] == 'unknown'
    assert 'get_pb9_backtest_job' in result['next_step']
