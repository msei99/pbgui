"""Offline regression tests for completion-triggered AI replies."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from backend.ai import ai_job_followups as jobs
from backend.ai.ai_chat import AIChatError, AIChatService
from api import ai

OWNER = 'a' * 32
KEY = 'b' * 32


def baseline():
    """A native execution receipt with no external dependencies."""
    return dict(action='queue_backtests', kind='training_baseline', version='v9',
                status='executed', job_id=str(uuid4()), proposal_id=KEY)


@pytest.mark.parametrize('rotation', [False, True])
def test_approval_waits_without_model(monkeypatch, rotation):
    """Do not start a model polling loop on baseline approval."""
    receipt = baseline()
    if rotation:
        from backend.ai.ai_pb9_holdouts import KIND, _input_id
        receipt = dict(action='run_vast_optimizer', kind=KIND, version='v9', status='executed',
                       job_ids=[_input_id(KEY, i) for i in range(5)], proposal_id=KEY)
    chat = AsyncMock()
    monkeypatch.setattr(ai, 'get_ai_chat_service', lambda: chat)
    monkeypatch.setattr(ai, 'get_ai_capability_service',
                        lambda: SimpleNamespace(approve=AsyncMock(return_value=receipt)))
    response = asyncio.run(ai.approve_proposal(KEY, ai.ProposalDecisionRequest(
        payload_digest='sha256:' + 'b' * 64, conversation_id='c' * 32), SimpleNamespace(user_id='owner')))
    assert b'watching' in response.body
    expected = receipt['job_ids'] if rotation else [receipt['job_id']]
    assert chat.watch_jobs.await_args.args[-1]['ids'] == expected
    chat.start_turn.assert_not_awaited()


def test_monitor_restart_and_busy_chat(tmp_path, monkeypatch):
    """Wait across shutdown, avoid a busy chat and persist just one visible reply."""
    async def scenario():
        service = AIChatService(tmp_path / 'ai')
        service.credentials.save_go_key(OWNER, 'sk-test-0123456789abcdef')
        chat = await service._conversation(OWNER, 'opencode-go', 'gpt-5.6-luna', None)
        item = jobs.subscription(KEY, baseline())
        with pytest.raises(AIChatError):
            await service.watch_jobs('c' * 32, chat.id, KEY, item)
        assert await service.watch_jobs(OWNER, chat.id, KEY, item)
        await service.shutdown()
        resumed = AIChatService(tmp_path / 'ai')
        reply = AsyncMock(return_value='Training completed')
        monkeypatch.setattr(resumed, '_go_chat', reply)
        monkeypatch.setattr(jobs, 'POLL_SECONDS', .01)
        state = ['running']
        monkeypatch.setattr(jobs, '_status', lambda *args: state[0])
        await jobs.restore(resumed)
        restored = resumed.conversations[chat.id]
        assert not await resumed.watch_jobs(OWNER, chat.id, KEY, item)
        await asyncio.sleep(.05)
        restored.busy = True
        state[0] = 'complete'
        await asyncio.sleep(.05)
        reply.assert_not_awaited()
        restored.busy = False
        await asyncio.wait_for(resumed.job_monitor, 3)
        reply.assert_awaited_once()
        assert 'get_pb9_training_baseline' in reply.await_args.args[2][-1]['content']
        assert restored.messages == [dict(role='assistant', content='Training completed')]
        assert not restored.job_watches
        assert not await resumed.watch_jobs(OWNER, chat.id, KEY, item)
        assert not list(resumed.conversation_root.glob('*/*.watch'))
        await resumed.shutdown()
    asyncio.run(scenario())


def test_batch_and_validation(monkeypatch):
    """A partial batch waits and never forwards queue diagnostics or arbitrary paths."""
    ids = [str(uuid4()), str(uuid4())]
    receipt = dict(action='queue_backtests', version='v9', status='executed',
                   queued=[dict(filename=i) for i in ids])
    item = jobs.subscription(KEY, receipt)
    states = dict(zip(ids, ['error', 'running']))
    monkeypatch.setattr(jobs, '_status', lambda owner, job, i: states[i])
    assert jobs.completion(OWNER, KEY, item) is None
    states[ids[1]] = 'complete'
    text = jobs.completion(OWNER, KEY, item)
    assert 'error' in text and 'complete' in text
    assert jobs.subscription(KEY, dict(receipt, status='failed')) is None
    assert not jobs.valid(KEY, dict(item, ids=['../secret']))


@pytest.mark.parametrize('action,fields,kind', [
    ('run_ai_loop', dict(id=KEY), 'loop'),
    ('run_vast_optimizer', dict(job_id=KEY), 'vast'),
    ('start_optimize_queue', dict(started=[dict(queue_id=str(uuid4()))]), 'optimizer'),
])
def test_native_receipts(action, fields, kind):
    """Route each approved receipt to its own status source."""
    item = jobs.subscription(KEY, dict(status='executed', action=action, **fields))
    assert item['kind'] == kind


def test_restart_during_report(tmp_path, monkeypatch):
    """An interrupted report resumes without a misleading provider failure in history."""
    async def scenario():
        service = AIChatService(tmp_path / 'ai')
        service.credentials.save_go_key(OWNER, 'sk-test-0123456789abcdef')
        chat = await service._conversation(OWNER, 'opencode-go', 'gpt-5.6-luna', None)
        entered = asyncio.Event()

        async def interrupted(*args, **kwargs):
            entered.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(service, '_go_chat', interrupted)
        monkeypatch.setattr(jobs, 'POLL_SECONDS', .01)
        monkeypatch.setattr(jobs, '_status', lambda *args: 'error')
        await service.watch_jobs(OWNER, chat.id, KEY, jobs.subscription(KEY, baseline()))
        await asyncio.wait_for(entered.wait(), 3)
        await service.shutdown()
        resumed = AIChatService(tmp_path / 'ai')
        reply = AsyncMock(return_value='Backtest failed')
        monkeypatch.setattr(resumed, '_go_chat', reply)
        await jobs.restore(resumed)
        await asyncio.wait_for(resumed.job_monitor, 3)
        reply.assert_awaited_once()
        assert resumed.conversations[chat.id].messages == [dict(role='assistant', content='Backtest failed')]
        await resumed.shutdown()
    asyncio.run(scenario())
