"""Local result-only PB9 chat commands, with no actual native execution."""
import asyncio
import copy
import time
from uuid import uuid4

import pytest
from fastapi import HTTPException

from api import backtest_v9 as bt
from backend.ai.ai_chat import AIChatService
from backend.ai import ai_job_followups as jobs
from backend.ai import ai_pb9_direct as direct

OWNER = "a" * 32


@pytest.mark.parametrize("prompt", [
    "Teste beide nicht", "Teste direkt HYPE?", "Teste direkt HYPE, nichts starten",
    "Teste direkt HYPE nur als Entwurf", "Sie sagte teste beide", "Run local backtests without approval",
    "Was heißt Teste direkt?", "Teste direkt auf Vast", "Teste direkt HYPE ohne Start, nur vorbereiten",
])
def test_no_implicit_launch(prompt):
    """Quoted, negative and ambiguous text is never a direct command."""
    assert direct.command(prompt) is None


@pytest.fixture
def native(monkeypatch):
    """Keep all native draft, queue and status evidence in memory."""
    monkeypatch.setattr(bt, '_drafts', {})
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': False})
    monkeypatch.setattr(bt, '_native', lambda doc, cancel: None)
    links, queue, started = [], {}, []
    for market in ['bybit', 'hyperliquid']:
        config = {'backtest': {'exchanges': [market], 'starting_balance': 100000}}
        links.append({'draft_id': bt.store_draft(('ai', OWNER), config), 'exchanges': market,
                      'resource': 'pbgui://backtest/v9/' + uuid4().hex})

    def enqueue(body, cancel):
        """Keep each immutable job separately identifiable."""
        job = str(uuid4())
        queue[job] = dict(body, filename=job, config_snapshot=body['config'], status='queued')
        return {'filename': job}

    def start(job, cancel):
        """Fail if a job is started twice."""
        assert job not in started
        started.append(job)
        queue[job]['status'] = 'running'

    monkeypatch.setattr(bt, '_enqueue', enqueue)
    monkeypatch.setattr(bt, '_job_path', lambda job: job)
    monkeypatch.setattr(bt, '_read', lambda key: queue[key])
    monkeypatch.setattr(bt, '_job_status', lambda job: (queue[job]['status'], None))
    monkeypatch.setattr(bt, '_start', start)
    action = dict(type='chat.backtest_drafts', target={'page_key': 'v9_backtest'}, payload={'drafts': links})
    return action, queue, started


@pytest.mark.parametrize('prompt', ['Teste beide', 'Teste direkt 7de72703 mit Unstuck auf Bybit und Hyperliquid'])
def test_direct_turn_single_final_reply(prompt, native, tmp_path, monkeypatch):
    """Submit one human-requested batch, wait for both jobs, and show only the report."""
    action, queue, started = native
    monkeypatch.setattr(jobs, 'POLL_SECONDS', .01)
    monkeypatch.setattr(direct, '_summary', lambda bt, job, row: {'end_equity': 2723904.61})
    calls = []

    async def scenario():
        """Use the normal detached chat turn and automatic completion path."""
        service = AIChatService(tmp_path / 'ai')
        service.credentials.save_go_key(OWNER, 'sk-test-0123456789abcdef')
        chat = await service._conversation(OWNER, 'opencode-go', 'gpt-5.6-luna', None)

        async def model(owner, model, history, *args):
            """Supply exactly one edited batch or consume the verified completion notice."""
            text = history[-1]['content']
            calls.append(text)
            if 'direct local test command' in text:
                from backend.ai.ai_capabilities import AICapabilityError
                with pytest.raises(AICapabilityError):
                    await service._dispatch_page_capability(OWNER, chat.id, 'propose_vast_optimizer_run', {})
                await service._capture_ui_action(OWNER, chat.id, {'ui_action': copy.deepcopy(action)})
                return 'Unwanted draft message'
            assert '2723904.61' in text and 'bybit' in text and 'hyperliquid' in text and 'error' in text
            from backend.ai.ai_capabilities import AICapabilityError
            with pytest.raises(AICapabilityError):
                await service._dispatch_page_capability(OWNER, chat.id, 'prepare_pb9_backtest_drafts', {})
            assert action['payload']['drafts'][0]['resource'] in text
            return 'Final comparison'

        monkeypatch.setattr(service, '_go_chat', model)
        try:
            if prompt == 'Teste beide':
                await service._capture_ui_action(OWNER, chat.id, {'ui_action': copy.deepcopy(action)})
            await service.start_turn(OWNER, chat.id, prompt)
            await asyncio.wait_for(service.active_tasks[chat.id], 3)
            assert not chat.last_error and not chat.ui_actions and len(queue) == 2
            assert [m['role'] for m in chat.messages] == ['user']
            assert len(chat.job_watches) == 1
            async with asyncio.timeout(3):
                while len(started) < 2:
                    await asyncio.sleep(.01)
            queue[started[0]]['status'] = 'complete'
            await asyncio.sleep(.04)
            assert len(chat.messages) == 1
            queue[started[1]]['status'] = 'error'
            await asyncio.wait_for(service.job_monitor, 3)
            assert not chat.job_watches
            assert [m['content'] for m in chat.messages] == [prompt, 'Final comparison']
            assert len(calls) == (1 if prompt == 'Teste beide' else 2)
            assert not chat.direct_batches and len(queue) == 2
        finally:
            await service.shutdown()

    asyncio.run(scenario())


def test_wrong_owner_expired_and_wrong_job_never_launch(native):
    """No partial enqueue on a stale draft. Restored watches verify exact job ownership."""
    action, queue, started = native
    key = action['action_id'] = 'b' * 32
    with pytest.raises(HTTPException):
        direct.submit('c' * 32, action)
    value = bt._drafts[action['payload']['drafts'][1]['draft_id']]
    value['created'] -= 601
    with pytest.raises(HTTPException):
        direct.submit(OWNER, action)
    assert not queue
    value['created'] = time.monotonic()
    watch = direct.submit(OWNER, action)
    assert jobs.valid(key, watch)
    assert not jobs.valid(key, dict(watch, version='v8'))
    assert not jobs.valid(key, dict(watch, manual='yes'))
    for row in queue.values():
        row['operation_id'] = 'someone_else'
    assert 'unconfirmed' in jobs.completion(OWNER, key, watch)
    assert not started
