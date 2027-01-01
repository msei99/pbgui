"""Offline download-to-coverage and exact native backtest approval regressions."""

import asyncio
import copy
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai import ai_market_data_tools as tools, ai_job_followups

OWNER, CHAT = 'a' * 32, 'b' * 32


@pytest.mark.parametrize('exchange', ['binance', 'binanceusdm', 'binance-usdm'])
def test_result_readiness_checks_target_btc_and_warmup_without_mutation(tmp_path, monkeypatch, exchange):
    """Dispatch the native report, then recheck after download; preserve HYPE-only trading."""
    from api import pb9_ohlcv_tools
    from backend.ai import ai_pb9_backtests
    service = AICapabilityService(tmp_path / 'review')
    source = dict(backtest=dict(exchanges=['bybit'], start_date='2026-01-01', end_date='2026-06-30'),
                  bot=dict(long=dict(universe=dict(approved_coins=['HYPE']))))
    before = copy.deepcopy(source)
    monkeypatch.setattr(ai_pb9_backtests, '_source', lambda svc, args: (args['resource'], {}, copy.deepcopy(source)))
    monkeypatch.setattr(service, '_optimizer_api', lambda version: SimpleNamespace(
        native=SimpleNamespace(exchanges=lambda: dict(backtest=['bybit', 'binance']))))
    seen, available = [], [False]

    def preflight(config, cancel):
        """Stand in for the installed native planner, not a guessed BTC policy."""
        seen.append(copy.deepcopy(config))
        assert not cancel.is_set()
        return dict(market_data=dict(start_date='2025-12-25', end_date='2026-06-30',
                                     source_dir='/private/ohlcv', exchanges=[dict(exchange='binance', coins=['BTC', 'HYPE'])]),
                    coins=[dict(coin='BTC', purpose='BTC reference', status='ready' if available[0] else 'missing_local')])

    monkeypatch.setattr(pb9_ohlcv_tools, 'preflight', preflight)
    args = dict(resource='pbgui://backtest/v9/' + 'f' * 32, exchanges=[exchange])

    async def scenario():
        """Verify the public tool routes both reads to the current native report."""
        first = await service.dispatch(OWNER, CHAT, 'get_pb9_backtest_readiness', args)
        assert first['report']['coins'][0]['status'] == 'missing_local'
        assert first['report']['market_data']['start_date'] == '2025-12-25'
        assert 'source_dir' not in first['report']['market_data']
        available[0] = True
        second = await service.dispatch(OWNER, CHAT, 'get_pb9_backtest_readiness', args)
        assert second['report']['coins'][0]['status'] == 'ready'
        assert seen[-1]['backtest']['exchanges'] == ['binance']
        assert seen[-1]['bot'] == before['bot']
        assert source == before and not service.proposals
        assert args['exchanges'] == [exchange]
        for changes in (dict(exchanges=['spot']), dict(exchanges=['binancecoinm']),
                        dict(exchanges=['binance', 'binanceusdm']), dict(start_date='2026-01-01'),
                        dict(start_date='2026-02-01', end_date='2026-01-01')):
            with pytest.raises(AICapabilityError):
                await service.dispatch(OWNER, CHAT, 'get_pb9_backtest_readiness', {**args, **changes})
    asyncio.run(scenario())


def test_queue_continuation_exposes_only_usable_native_job_ids():
    """The model can start an approved job without receiving private job fields."""
    job = str(uuid4())
    assert tools.continuation_jobs(dict(queued=[dict(filename=job, path='/private/job', config_snapshot={}),
                                               dict(filename='../other'), dict(filename=job.upper())])) == [dict(filename=job)]


def test_readiness_alias_does_not_enable_an_unsupported_native_venue(tmp_path, monkeypatch):
    """Normalization cannot bypass the installed native runtime's supported exchange list."""
    service = AICapabilityService(tmp_path / 'review')
    monkeypatch.setattr(service, '_optimizer_api', lambda _: SimpleNamespace(
        native=SimpleNamespace(exchanges=lambda: {'backtest': ['bybit']})))
    with pytest.raises(HTTPException, match='native PB9 backtest exchanges'):
        tools.backtest_readiness(service, dict(resource='pbgui://backtest/v9/'+'f'*32, exchanges=['binanceusdm']))


@pytest.fixture
def downloads(tmp_path, monkeypatch):
    """Use genuine task files in a temp root and never start workers or contact exchanges."""
    from api import market_data as market
    from backend.services import task_queue, task_worker_ownership
    monkeypatch.setattr(task_queue, 'get_tasks_root_dir', lambda: tmp_path / 'tasks')
    monkeypatch.setattr(market, '_get_best_1m_available_coins', lambda exchange: ['HYPE', 'BTC'])
    monkeypatch.setattr('backend.market.market_data.append_exchange_download_log', lambda *a, **kw: None)
    monkeypatch.setattr(task_worker_ownership, 'ensure_task_worker_started', lambda: None)
    service = AICapabilityService(tmp_path / 'review')
    monkeypatch.setattr(service, '_get_candle_inventory', lambda args: dict(
        scope='local_candle_inventory', results=[dict(exchange='binance', coin='HYPE',
            start_date='2024-01-01', end_date='2026-06-30', datasets=[
                dict(source='1m', oldest_day='2025-05-30', newest_day='2026-06-30', missing_days_count=2),
                dict(source='pb8', oldest_day='2024-01-01', newest_day='2026-06-30', missing_days_count=0)])]))
    return service, task_queue


def test_download_review_replay_coverage_and_owner(downloads):
    """Approval creates one real job; rereads preserve gaps and cannot cross conversations."""
    service, queue = downloads

    async def scenario():
        """Exercise the public provider dispatch, approval and durable status paths."""
        try:
            args = dict(exchange='binance', coins=['HYPE'], start_date='2024-01-01', end_date='2026-06-30')
            created = await service.dispatch(OWNER, CHAT, 'propose_market_data_download', args)
            assert not queue.list_jobs(states=['pending'], limit=10)
            proposal = service.proposals[created['proposal_id']]
            receipt = await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
            assert receipt == await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
            assert receipt == service._execute_proposal(proposal)
            assert len(queue.list_jobs(states=['pending'], limit=10)) == 1
            query = dict(proposal_id=proposal.id)
            for owner, chat in [(OWNER, 'd' * 32), ('e' * 32, CHAT)]:
                with pytest.raises(AICapabilityError):
                    await service.dispatch(owner, chat, 'get_market_data_download', query)
            row = queue.get_job_by_id(receipt['job_id'])
            assert row['payload'] == dict(coins=['HYPE'], start_day='20240101', end_day='20260630', refetch=False)
            path = queue.get_task_state_dir('pending') / (receipt['job_id'] + '.json')
            queue.update_job_file(path, mutate=lambda obj: obj.update(status='done'))
            status = await service.dispatch(OWNER, CHAT, 'get_market_data_download', query)
            assert status['status'] == 'done'
            assert status['requested']['start_date'] == '2024-01-01'
            assert status['coverage']['results'][0]['start_date'] == '2025-05-30'
            assert status['coverage']['results'][0]['datasets'][0]['missing_days_count'] == 2
            assert 'ask' in status['guidance'] and 'never silently' in status['guidance'].lower()
            assert str(service.root) not in str(status)
            restored = AICapabilityService(service.root)
            restored._get_candle_inventory = service._get_candle_inventory
            try:
                again = await restored.dispatch(OWNER, CHAT, 'get_market_data_download', query)
                assert again == status
                assert receipt == await restored.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
                assert len(queue.list_jobs(states=['pending'], limit=10)) == 1
            finally:
                await restored.shutdown()
            watch = ai_job_followups.subscription(proposal.id, receipt)
            assert ai_job_followups.valid(proposal.id, watch)
            note = ai_job_followups.completion(OWNER, proposal.id, watch)
            assert 'get_market_data_download' in note and 'ask whether' in note
            service.restrict_to_analysis(OWNER, CHAT)
            assert (await service.dispatch(OWNER, CHAT, 'get_market_data_download', query)) == status
            with pytest.raises(AICapabilityError, match='analysis-only'):
                await service.dispatch(OWNER, CHAT, 'propose_market_data_download', args)
        finally:
            await service.shutdown()

    asyncio.run(scenario())


def test_download_id_recovery_is_read_only_durable_and_scoped(downloads):
    """Recover server-owned IDs after a transcription error without fuzzy matching."""
    service, queue = downloads

    async def scenario():
        args = dict(exchange='binance', coins=['HYPE'], start_date='2024-01-01', end_date='2026-06-30')
        try:
            approved = await service.dispatch(OWNER, CHAT, 'propose_market_data_download', args)
            proposal = service.proposals[approved['proposal_id']]
            receipt = await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
            await service.dispatch(OWNER, CHAT, 'propose_market_data_download', args)
            with pytest.raises(AICapabilityError, match='get_market_data_download.*recover'):
                await service.dispatch(OWNER, CHAT, 'get_market_data_download', dict(proposal_id=proposal.id[:-1]))
            found = await service.dispatch(OWNER, CHAT, 'get_market_data_download', {})
            assert found['truncated'] is False
            assert len(found['downloads']) == 1
            assert found['downloads'][0]['proposal_id'] == proposal.id
            assert found['downloads'][0]['job_id'] == receipt['job_id']
            for owner, chat in [(OWNER, 'd' * 32), ('e' * 32, CHAT)]:
                hidden = await service.dispatch(owner, chat, 'get_market_data_download', {})
                assert hidden['downloads'] == []
            restored = AICapabilityService(service.root)
            restored._get_candle_inventory = service._get_candle_inventory
            try:
                assert await restored.dispatch(OWNER, CHAT, 'get_market_data_download', {}) == found
            finally:
                await restored.shutdown()
            assert len(queue.list_jobs(states=['pending'], limit=10)) == 1
        finally:
            await service.shutdown()
    asyncio.run(scenario())


def test_download_failure_and_changed_receipt(downloads):
    """Worker failure is not a date limit; mutation of the underlying job is rejected."""
    service, queue = downloads

    async def scenario():
        """Check failures and persisted-job identity independently of model text."""
        try:
            created = await service.dispatch(OWNER, CHAT, 'propose_market_data_download',
                                             dict(exchange='bybit', coins=['HYPE']))
            proposal = service.proposals[created['proposal_id']]
            assert proposal.config['start_date'] is None
            assert proposal.config['end_date'] == (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
            receipt = await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
            path = queue.get_task_state_dir('pending') / (receipt['job_id'] + '.json')
            queue.update_job_file(path, mutate=lambda obj: obj.update(status='failed', error='Network timeout'))
            query = dict(proposal_id=proposal.id)
            status = await service.dispatch(OWNER, CHAT, 'get_market_data_download', query)
            assert status['coverage'] is None and status['error'] == 'Network timeout'
            queue.update_job_file(path, mutate=lambda obj: obj['payload'].update(coins=['BTC']))
            with pytest.raises(AICapabilityError, match='changed'):
                await service.dispatch(OWNER, CHAT, 'get_market_data_download', query)
        finally:
            await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('patch', [dict(coins=[]), dict(coins=['ALL']), dict(coins=['HYPE', 'HYPE']),
    dict(coins=['../HYPE']), dict(coins=['UNKNOWN']), dict(exchange='../../bybit'),
    dict(start_date='2026-02-30'), dict(start_date='2026-07-01', end_date='2026-06-01'),
    dict(end_date='9999-01-01'), dict(refetch=True)])
def test_download_rejects_unbounded_or_invalid_requests(downloads, patch):
    """Reject all-coins, invalid mappings/dates and unreviewed destructive options."""
    with pytest.raises(HTTPException):
        tools.download_plan(dict(exchange='bybit', coins=['HYPE']) | patch)


def test_download_operation_collision(downloads):
    """A reused operation ID must not acknowledge a different market or payload."""
    from api import market_data as market
    body = dict(coins=['HYPE'], selected_only=True, start_day='20250101', end_day='20260630', operation_id='c' * 32)
    first = market.queue_best_1m_job('bybit', body, session=object())
    assert first['success']
    with pytest.raises(HTTPException, match='409'):
        market.queue_best_1m_job('binance', body, session=object())


@pytest.fixture
def native_job(tmp_path, monkeypatch):
    """Model native admission without starting a process or reading host queues."""
    from api import backtest_v9 as bt
    service = AICapabilityService(tmp_path / 'review')
    job = str(uuid4())
    row = dict(filename=job, operation_id='ai_queue', config_snapshot={'backtest': {'starting_balance': 10000}},
               commit='c' * 40, schema='v9')
    state = dict(status='queued', launches=0)
    monkeypatch.setattr(bt, '_job_path', lambda value, suffix='.json': tmp_path / (value + suffix))
    native_read = bt._read
    monkeypatch.setattr(bt, '_read', lambda path: native_read(path) if path.name.endswith('.start.json') else copy.deepcopy(row))
    monkeypatch.setattr(bt, '_job_lock', lambda value: nullcontext())
    monkeypatch.setattr(bt, '_job_status', lambda value: (state['status'], None))
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': False})

    def start(identifier, cancel):
        """Only one exact start may pass native admission."""
        assert identifier == job
        state['launches'] += 1
        state['status'] = 'running'

    monkeypatch.setattr(bt, '_start', start)
    return service, job, row, state


def test_exact_start_approval_replay_and_owner(native_job):
    """Queued work is read-only until separately approved; native replay cannot relaunch."""
    service, job, row, state = native_job

    async def scenario():
        """Bind source receipt, user, conversation and immutable job contents."""
        try:
            source = await service._create_custom_proposal(OWNER, CHAT, 'queue_backtests', 'test', {}, {})
            original = service.proposals[source['proposal_id']]
            original.status = 'executed'
            original.result = dict(version='v9', queued=[dict(filename=job)])
            service._persist_proposal(original)
            args = dict(proposal_id=original.id, job_id=job)
            status = await service.dispatch(OWNER, CHAT, 'get_pb9_backtest_job', args)
            assert status['status'] == 'queued' and not status['autostart'] and not state['launches']
            with pytest.raises(AICapabilityError):
                await service.dispatch(OWNER, 'd' * 32, 'propose_start_pb9_backtest', args)
            with pytest.raises(AICapabilityError):
                await service.dispatch(OWNER, CHAT, 'propose_start_pb9_backtest', args | {'job_id': str(uuid4())})
            created = await service.dispatch(OWNER, CHAT, 'propose_start_pb9_backtest', args)
            proposal = service.proposals[created['proposal_id']]
            assert not state['launches']
            receipt = await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
            assert state['launches'] == 1 and receipt['job_id'] == job
            assert receipt == service._execute_proposal(proposal)
            assert receipt == await service.approve(OWNER, proposal.id, proposal.payload_digest, CHAT)
            assert state['launches'] == 1
        finally:
            await service.shutdown()

    asyncio.run(scenario())


def test_second_approved_job_is_recovered_after_first_start_and_restart(tmp_path, monkeypatch):
    """A start receipt cannot make the original two-job queue approval disappear."""
    from api import backtest_v9 as bt
    service = AICapabilityService(tmp_path / 'review')
    jobs = [str(uuid4()), str(uuid4())]
    states, launched = {job:'queued' for job in jobs}, []
    monkeypatch.setattr(bt, '_job_path', lambda job, suffix='.json': tmp_path / (job + suffix))
    native_read = bt._read
    monkeypatch.setattr(bt, '_read', lambda path: native_read(path) if path.name.endswith('.start.json') else dict(filename=path.stem,
        config_snapshot={'backtest':{}}, operation_id='original_queue', commit='c'*40, schema='v9'))
    monkeypatch.setattr(bt, '_job_status', lambda job: (states[job], None))
    monkeypatch.setattr(bt, '_job_lock', lambda job: nullcontext())
    monkeypatch.setattr(bt, '_queue_settings', lambda: dict(autostart=False))

    def start(job, cancel):
        """Both launches must refer to the original, unchanged queue entries."""
        assert job in jobs and job not in launched
        launched.append(job)
        states[job] = 'running'

    monkeypatch.setattr(bt, '_start', start)

    async def scenario():
        try:
            source = await service._create_custom_proposal(OWNER, CHAT, 'queue_backtests', 'pair', {}, {})
            original = service.proposals[source['proposal_id']]
            original.status = 'executed'
            original.result = dict(version='v9', queued=[dict(filename=job) for job in jobs])
            service._persist_proposal(original)
            first = await service.dispatch(OWNER, CHAT, 'propose_start_pb9_backtest', {'job_id':jobs[0]})
            p = service.proposals[first['proposal_id']]
            await service.approve(OWNER, p.id, p.payload_digest, CHAT)
            states[jobs[0]] = 'complete'
            restored = AICapabilityService(tmp_path / 'review')
            statuses = await restored.dispatch(OWNER, CHAT, 'get_pb9_backtest_job', {})
            assert statuses['jobs'] == [dict(job_id=jobs[0], status='complete'), dict(job_id=jobs[1], status='queued')]
            # Reproduce the model confusing the last start proposal with the source queue proposal.
            second = await restored.dispatch(OWNER, CHAT, 'propose_start_pb9_backtest',
                                             dict(job_id=jobs[1], proposal_id=p.id))
            q = restored.proposals[second['proposal_id']]
            await restored.reject(OWNER, q.id, q.payload_digest, CHAT)
            # The model's former browser fallback uses the same reviewed native start,
            # rather than emitting an unacknowledged browser click.
            from backend.ai.ai_chat import AIChatService, Conversation
            chat = AIChatService(tmp_path / 'chat')
            chat.capabilities = restored
            chat.conversations[CHAT] = Conversation(id=CHAT, owner=OWNER, provider='opencode-go', model='fixture')
            routed = await chat._dispatch_page_capability(OWNER, CHAT, 'perform_page_action',
                dict(page_key='v9_backtest', entity_kind='backtest_queue_item', entity_name=jobs[1], action='start'))
            assert routed['status'] == 'awaiting_approval' and 'ui_action' not in routed
            q = restored.proposals[routed['proposal_id']]
            await restored.approve(OWNER, q.id, q.payload_digest, CHAT)
            assert launched == jobs
            assert (await restored.dispatch(OWNER, 'd'*32, 'get_pb9_backtest_job', {}))['jobs'] == []
            with pytest.raises(AICapabilityError):
                await restored.dispatch(OWNER, 'd'*32, 'propose_start_pb9_backtest', {'job_id':jobs[1]})
            with pytest.raises(AICapabilityError):
                await restored.dispatch('e'*32, CHAT, 'get_pb9_backtest_job', {'job_id':jobs[1]})
            await restored.shutdown()
            await chat.shutdown()
        finally:
            await service.shutdown()
    asyncio.run(scenario())


def test_launch_revalidates_snapshot_and_respects_cpu(native_job, monkeypatch):
    """Changes after review and occupied native CPU slots never bypass admission."""
    from api import backtest_v9 as bt
    service, job, row, state = native_job
    plan = dict(job_id=job, digest=tools._job_identity(service, job))
    proposal = SimpleNamespace(id='c' * 32, owner=OWNER, conversation_id=CHAT, config=plan)
    row['config_snapshot']['backtest']['starting_balance'] = 1
    with pytest.raises(HTTPException, match='changed'):
        tools.execute_start(service, proposal, {})
    assert not state['launches']
    plan['digest'] = tools._job_identity(service, job)

    def busy(*args):
        """Native slot admission reports that no process was launched."""
        raise bt._QueueCapacityUnavailable(409, 'All shared backtest slots are occupied')

    monkeypatch.setattr(bt, '_start', busy)
    journal = {}
    assert tools.execute_start(service, proposal, journal)['execution_status'] == 'waiting_capacity'
    assert not state['launches']
    assert tools.execute_start(service, proposal, journal)['execution_status'] == 'waiting_capacity'


def test_tools_advertised_with_effects(downloads):
    """All provider catalogs expose the same typed read and execution boundaries."""
    service, _ = downloads
    specs = {s['name']: s for s in service._tool_specs()}
    for spec in tools.specs():
        assert specs[spec['name']] == spec
        assert not spec['schema']['additionalProperties']
    assert specs['propose_market_data_download']['effect'] == 'execute'
    assert specs['propose_start_pb9_backtest']['effect'] == 'execute'
    assert 'effect' not in specs['get_market_data_download']


def test_selected_result_log_is_read_only_redacted_and_bound(tmp_path, monkeypatch):
    """Results analysis reads only that result's native log, never navigating or guessing another job."""
    from api import backtest_v9 as bt
    service = AICapabilityService(tmp_path / 'review')
    job = str(uuid4())
    root = tmp_path / 'results'
    relative = f'selected/{job}/bybit/example'
    (root / relative).mkdir(parents=True)
    monkeypatch.setattr(bt, '_root', lambda kind: root)
    monkeypatch.setattr(bt, 'PBGDIR', tmp_path)
    resource = 'pbgui://backtest/v9/' + 'c' * 32

    def resolve(kind, version, uri):
        """Only an already-listed managed result URI can address a log."""
        assert (kind, version, uri) == ('backtest', 'v9', resource)
        return dict(path=relative)

    monkeypatch.setattr(service, '_resolve_listed_resource', resolve)
    logs = tmp_path / 'data/logs/backtests_v9'
    logs.mkdir(parents=True)
    path = logs / (job + '.log')
    path.write_text('first line\napi_key=never-send-this\nBacktest complete\n')
    result = tools.read_result_log(service, dict(resource=resource, lines=2))
    assert result['job_id'] == job and result['available'] and result['tail_only']
    assert 'never-send-this' not in str(result) and 'Backtest complete' in result['lines']
    assert 'ui_action' not in result
    path.write_text('api_key=' + 'S' * (128 * 1024 + 100) + '\nBacktest complete\n')
    assert tools.read_result_log(service, dict(resource=resource))['lines'] == ['Backtest complete']
    path.unlink()
    assert tools.read_result_log(service, dict(resource=resource))['available'] is False
    outside = tmp_path / 'private.log'
    outside.write_text('do not read')
    path.symlink_to(outside)
    with pytest.raises((OSError, RuntimeError)):
        tools.read_result_log(service, dict(resource=resource))
    path.unlink()
    import os
    os.link(outside, path)
    with pytest.raises((OSError, RuntimeError)):
        tools.read_result_log(service, dict(resource=resource))
    with pytest.raises(HTTPException):
        tools.read_result_log(service, dict(resource=resource, path=str(outside)))


def test_selected_result_log_instruction_reaches_go(monkeypatch):
    """The productive Go prompt explicitly prefers the read tool over Queue navigation."""
    from pathlib import Path
    from backend.ai import ai_chat
    from backend.ai.ai_chat import _go_instructions
    # Only this versioned source prompt is read; runtime fixtures stay isolated.
    monkeypatch.setattr(ai_chat, 'PBGDIR', Path(__file__).resolve().parents[1])
    prompt = _go_instructions('deepseek-v4.1-flash-fast', tools_enabled=True)
    assert 'read_pb9_backtest_log' in prompt and 'Preserve the panel and selection' in prompt
    assert 'get_market_data_download' in prompt and 'Ask before shortening dates' in prompt
