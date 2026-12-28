"""Offline approval and rental isolation for normal AI-requested Vast optimizers."""
import asyncio
import copy
from pathlib import Path

import pytest

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai import ai_vast_optimizer as capability
from api.vast import RentalPreferences
from backend.vast.vast_credentials import VastCredentialStore
from backend.vast.vast_jobs import JobStore, native_job_config
from backend.vast.vast_queue import CloudQueue


@pytest.fixture
def cloud(tmp_path, monkeypatch, request):
    """Use native durable proposals and job state with inert preparation/provider boundaries."""
    from api import optimize_v8
    version = getattr(request, 'param', 'v8')
    from backend.vast import vast_pool
    from vast_direction_fixtures import direction_config
    service = AICapabilityService(tmp_path / 'ai')
    queue = CloudQueue(JobStore(tmp_path / 'vast'))
    settings = RentalPreferences(gpu_name='RTX 3060', max_price=.3, budget=5, hours=24, max_rentals=2).model_dump()
    queue.update(gpu_preferences=settings)
    source = direction_config()
    if version == 'v9':
        import json
        source = json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())['template']
    source['optimize'].update(iters=20_000_000, backend='gpu', n_cpus=21)
    source['optimize']['scoring'][0]['reducer'] = 'mean'
    source['backtest'].update(start_date='2024-12-05', end_date='2026-10-30')
    current = {'source': source,
               'digest': 'd' * 64, 'generation': 1, 'overrides': {}}
    calls = []
    monkeypatch.setattr(capability, 'CloudQueue', lambda: queue)
    monkeypatch.setattr(VastCredentialStore, 'metadata', lambda self: {
        'configured': True, 'generation': current['generation']})
    monkeypatch.setattr(service, '_current_pb8_bundle', lambda name: (
        copy.deepcopy(current['source']), current['overrides'], current['digest']))
    monkeypatch.setattr(service, '_validate_pb8_config', lambda name, config: copy.deepcopy(config))
    monkeypatch.setattr(optimize_v8, '_results_root', lambda: tmp_path / 'results')
    if version == 'v9':
        from backend.vast import vast_pb9
        monkeypatch.setattr(vast_pb9, 'validate', lambda *args, **kwargs: [])
        monkeypatch.setattr(service, '_current_pb8_bundle', lambda *_: pytest.fail('PB8 source used for PB9'))
        monkeypatch.setattr(service, '_current_optimizer_bundle', lambda selected, name: (
            copy.deepcopy(current['source']), current['overrides'], current['digest']) if selected == 'v9' else pytest.fail('Wrong source generation'))
        monkeypatch.setattr(service, '_validate_optimizer_config', lambda selected, name, config:
            copy.deepcopy(config) if selected == 'v9' else pytest.fail('PB8 validator used for PB9'))
        from api.optimize_v9 import engine
        monkeypatch.setattr(engine, '_results_root', lambda: tmp_path / 'results-v9')

    def prepare(name, source, digest, market, mappings, results, iterations, workers, adg, *, identifier):
        """Capture only isolated native input preparation, never read market runtime data."""
        calls.append(('prepare', copy.deepcopy(source), iterations, workers))
        return queue.store.update(identifier, status='ready')

    def select(queue, settings, *, job_authorization):
        """Assert the offer search uses only the exact reviewed scope."""
        assert queue.waiting() == []
        assert [row['id'] for row in queue.waiting(authorization_id=job_authorization['id'])] == [job_authorization['job_id']]
        calls.append(('offer', settings))
        return {'id': 123}

    def start(offer, hours, budget, idle_seconds, *, job_authorization):
        """Reserve one inert worker so process-recovery replay can be tested."""
        from backend.vast.vast_queue import single_job_worker_id
        assert idle_seconds == 0
        calls.append(('rent', hours, budget, copy.deepcopy(job_authorization)))
        worker = {'id': single_job_worker_id(job_authorization['id']), 'kind': 'worker',
                  'rental_state': 'creation_pending', 'status': 'provisioning'}
        if version == 'v9':
            worker['runtime'] = 'pb9'
        queue.store.publish(worker, intent={'job_authorization': job_authorization})
        return worker

    monkeypatch.setattr(queue.store, 'prepare', prepare)
    monkeypatch.setattr(vast_pool, 'select_offer', select)
    monkeypatch.setattr(vast_pool, 'launch_pool', lambda *args: None)
    monkeypatch.setattr(queue, 'start', start)
    return service, queue, current, calls


@pytest.mark.parametrize('paused', [False, True])
@pytest.mark.parametrize('cloud', ['v8', 'v9'], indirect=True)
def test_normal_vast_run_approval_and_recovery_are_scoped_and_idempotent(cloud, paused):
    """20M iterations survive; no local process, AI Loop or global Auto rent is needed."""
    service, queue, current, calls = cloud
    version = 'v9' if str(current['source'].get('config_version', '')).startswith('v9.') else 'v8'

    async def scenario():
        """Exercise the common provider dispatch and human approval boundary."""
        queue.update(paused=paused)
        before = queue.read()
        created = await service.dispatch('a' * 32, 'b' * 32, 'propose_vast_optimizer_run', {
            'name': 'hype', 'version': version, 'stop_when_no_improvement': True})
        assert calls == [] and queue.store.list() == []
        preview = created['preview']
        assert preview['execution'] == 'vast' and preview['iterations'] == 20_000_000
        assert preview['budget'] == 5 and preview['hours'] == 24
        proposal = service.proposals[created['proposal_id']]
        with pytest.raises(AICapabilityError):
            await service.approve('c' * 32, proposal.id, proposal.payload_digest, 'b' * 32)
        with pytest.raises(AICapabilityError):
            await service.approve('a' * 32, proposal.id, 'wrong digest', 'b' * 32)
        assert calls == []
        result = await service.approve('a' * 32, proposal.id, proposal.payload_digest, 'b' * 32)
        assert result['execution'] == 'vast' and result['ai_loop'] is False
        assert result['rental_state'] == 'creation_pending'
        assert result['version'] == version
        stored = queue.store.read(result['job_id'])
        assert stored.get('runtime', 'pb8') == ('pb9' if version == 'v9' else 'pb8')
        shown = await service.dispatch('a'*32, 'b'*32, 'get_vast_optimizer_job', {
            'version': version, 'job_id': result['job_id'], 'open_log': True})
        assert shown['ui_action']['target']['page_key'] == version + '_optimize'
        assert shown['ui_action']['payload']['entity']['name'] == 'vast:' + result['job_id']
        with pytest.raises(AICapabilityError, match='selected generation'):
            await service.dispatch('a'*32, 'b'*32, 'get_vast_optimizer_job', {
                'version': 'v9' if version == 'v8' else 'v8', 'job_id': result['job_id']})
        observed = await service.dispatch('a'*32, 'b'*32, 'get_vast_optimizer_job', {
            'version': version, 'job_id': result['job_id'], 'open_log': True})
        assert observed['version'] == version
        assert observed['ui_action']['target']['page_key'] == version + '_optimize'
        assert [row[0] for row in calls] == ['prepare', 'offer', 'rent']
        assert calls[0][2:] == (20_000_000, 21)
        assert calls[0][1]['backtest'] == current['source']['backtest']
        assert calls[-1][-1]['convergence']['convergence_enabled'] is True
        assert queue.read() == before
        assert await service.approve('a' * 32, proposal.id, proposal.payload_digest, 'b' * 32) == result
        # Simulate recovery after native reservation but before journal completion.
        assert capability.execute(service, proposal) == result
        assert len(calls) == 3
        await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v8', 'v9'], indirect=True)
def test_busy_capacity_preview_approval_and_tools_report_durable_wait(cloud):
    """The real AI approval journal accepts DD40 while DD30/DD35 occupy both slots."""
    from test_vast_pool import add_row
    from backend.vast.vast_pool import pool_step
    service, queue, current, calls = cloud
    version = 'v9' if str(current['source'].get('config_version', '')).startswith('v9.') else 'v8'
    dd30, dd35 = add_row(queue, 1, worker=True), add_row(queue, 2, worker=True)

    async def scenario():
        """Persist approval, recover it once, then advance the inert scheduler."""
        created = await capability.propose(service, 'a' * 32, 'b' * 32, {
            'name': 'hype_dd40', 'version': version, 'stop_when_no_improvement': True})
        preview = created['preview']
        assert preview['may_start_immediately'] is False
        assert preview['rental_capacity'] == {'active_or_pending_rentals': 2, 'max_rentals': 2}
        assert 'start automatically' in preview['start_policy']
        proposal = service.proposals[created['proposal_id']]
        receipt = await service.approve('a' * 32, proposal.id, proposal.payload_digest, 'b' * 32)
        assert receipt['status'] == 'executed' and receipt['automatic_start'] is True
        assert receipt['execution_phase'] == 'waiting_capacity' and receipt['worker_id'] is None
        assert [call[0] for call in calls] == ['prepare']
        assert capability.execute(service, proposal) == receipt
        shown = capability.read_job(service, {'version': version, 'job_id': receipt['job_id']})
        assert shown['status'] == 'waiting_capacity' and shown['job_status'] == 'ready'
        assert shown['rental_state'] == 'none' and shown['optimizer_running'] is False
        queue.store.update(dd30, rental_state='deletion_verified')
        worker = pool_step(queue)
        assert worker['rental_state'] == 'creation_pending'
        shown = capability.read_job(service, {'version': version, 'job_id': receipt['job_id']})
        assert shown['status'] == 'provisioning' and shown['rental_state'] == 'creation_pending'
        assert shown['optimizer_running'] is False
        queue.store.update(receipt['job_id'], status='running', lease_id=worker['id'])
        shown = capability.read_job(service, {'version': version, 'job_id': receipt['job_id']})
        assert shown['status'] == 'optimizing' and shown['optimizer_running'] is True
        assert queue.store.read(dd35)['rental_state'] == 'creation_pending'
        assert [call[0] for call in calls] == ['prepare', 'offer', 'rent']
        await service.shutdown()

    asyncio.run(scenario())


def legacy_prepared_job(cloud):
    """Create an isolated older failed approval and its still-unpaid frozen input."""
    import uuid
    from backend.vast.vast_jobs import IMAGE, REVISION, write_json
    from backend.core.secure_files import ensure_private_directory
    service, queue, current, calls = cloud
    old = 'e' * 32
    identifier = uuid.uuid5(uuid.NAMESPACE_URL, 'pbgui-vast-input:' + old).hex
    row = {'id': identifier, 'config_name': 'hype', 'status': 'ready', 'rental_state': 'none',
           'iterations': 20_000_000, 'workers': 21, 'auto_cpu_workers': True, 'use_adg': False,
           'operation_id': old, 'rental_authorization_id': old, 'created_at': 1}
    if str(current['source'].get('config_version', '')).startswith('v9.'):
        row['runtime'] = 'pb9'
    queue.store.publish(row, intent={'image': IMAGE, 'pb8_revision': REVISION,
                                    'source_config_sha256': current['digest']})
    folder = ensure_private_directory(queue.store.directory(identifier) / 'input')
    write_json(folder / 'optimize.json', current['source'])
    service._write_private_json(service.journal_root / (old + '.json'), {
        'proposal_id': old, 'owner': 'a' * 32, 'action': 'run_vast_optimizer', 'name': 'hype',
        'phase': 'completed', 'result': {'status': 'failed', 'not_started': True,
                                        'error': 'Finish the existing rental and cleanup first'}})
    return identifier


@pytest.mark.parametrize('cloud', ['v8', 'v9'], indirect=True)
def test_cloud_listing_finds_full_id_and_explains_failed_legacy_approval_without_writes(cloud):
    """No shortened GUI ID or absent start_error can hide an old failed approval."""
    service, queue, _, calls = cloud
    identifier = legacy_prepared_job(cloud)
    version = 'v9' if queue.store.read(identifier).get('runtime') == 'pb9' else 'v8'
    before = {str(path.relative_to(queue.root)): path.read_bytes()
              for path in queue.root.rglob('*.json')}

    async def scenario():
        """Use actual provider dispatch and owner-scoped journal projection."""
        result = await service.dispatch('a' * 32, 'b' * 32, 'list_vast_optimizer_jobs', {'version': version})
        assert result['total'] == 1 and result['items'][0]['id'] == identifier
        shown = result['items'][0]
        assert shown['status'] == 'approval_required'
        assert shown['approval']['state'] == 'failed'
        assert shown['approval']['automatic_start'] is False
        assert shown['approval']['can_reuse_prepared_job'] is True
        assert 'Finish the existing rental' in shown['start_error']
        other = await service.dispatch('c' * 32, 'd' * 32, 'get_vast_optimizer_job',
                                       {'version': version, 'job_id': identifier})
        assert other['approval']['state'] == 'previous_start_unconfirmed'
        assert 'Finish the existing rental' not in other['start_error']
        empty = await service.dispatch('a' * 32, 'b' * 32, 'list_vast_optimizer_jobs',
                                       {'version': version, 'offset': 1})
        assert empty['total'] == 1 and empty['items'] == []
        await service.shutdown()

    asyncio.run(scenario())
    assert calls == []
    assert before == {str(path.relative_to(queue.root)): path.read_bytes()
                      for path in queue.root.rglob('*.json')}


@pytest.mark.parametrize('cloud', ['v8', 'v9'], indirect=True)
def test_new_approval_reuses_exact_legacy_job_and_waits_without_duplicate_preparation(cloud):
    """A failed old DD40 needs new consent, while its prepared input remains the same job."""
    from test_vast_pool import add_row
    from backend.vast.vast_pool import pool_step
    service, queue, _, calls = cloud
    identifier = legacy_prepared_job(cloud)
    from backend.vast.vast_queue import single_job_worker_id
    old_authorization = queue.store.read(identifier)['rental_authorization_id']
    old_reservation = single_job_worker_id(old_authorization)
    queue.store.publish({'id': old_reservation, 'kind': 'worker', 'status': 'ready', 'rental_state': 'none'},
                        intent={'job_authorization': {'id': old_authorization, 'job_id': identifier}})
    version = 'v9' if queue.store.read(identifier).get('runtime') == 'pb9' else 'v8'
    first = add_row(queue, 1, worker=True)
    add_row(queue, 2, worker=True)
    input_before = (queue.store.directory(identifier) / 'input/optimize.json').read_bytes()

    async def scenario():
        """Review, approve, reconstruct, repeat and finally free one mocked slot."""
        args = {'name': 'hype', 'version': version, 'existing_job_id': identifier,
                'stop_when_no_improvement': True, 'convergence_min_exact': 32768,
                'convergence_patience': 32768, 'convergence_tolerance_pct': .2}
        created = await service.dispatch('a' * 32, 'b' * 32, 'propose_vast_optimizer_run', args)
        assert created['preview']['job_id'] == identifier
        assert created['preview']['reuses_prepared_job'] is True
        assert created['preview']['creates_new_job'] is False
        assert calls == [] and not queue.store.read(identifier).get('approved_start')
        proposal = service.proposals[created['proposal_id']]
        receipt = await service.approve('a' * 32, proposal.id, proposal.payload_digest, 'b' * 32)
        assert receipt['job_id'] == identifier and receipt['execution_phase'] == 'waiting_capacity'
        assert capability.execute(service, proposal) == receipt
        assert len([row for row in queue.store.list() if row.get('kind') != 'worker']) == 1
        assert calls == []
        assert queue.waiting(authorization_id=old_authorization) == []
        assert queue.store.read(old_reservation)['rental_state'] == 'none'
        queue.store.update(first, rental_state='deletion_verified')
        worker = pool_step(queue)
        assert worker['rental_state'] == 'creation_pending'
        scope = queue.store.read(worker['id'], 'intent.json')['job_authorization']
        assert scope['job_id'] == identifier and scope['convergence']['convergence_patience'] == 32768
        assert [call[0] for call in calls] == ['offer', 'rent']
        assert (queue.store.directory(identifier) / 'input/optimize.json').read_bytes() == input_before
        with pytest.raises(AICapabilityError):
            await service.dispatch('a' * 32, 'f' * 32, 'propose_vast_optimizer_run', args)
        await service.shutdown()

    asyncio.run(scenario())


def test_two_reviews_for_same_legacy_input_cannot_authorize_two_starts(cloud):
    """Separate proposal identities compete for one prepared input, without duplicate jobs."""
    from test_vast_pool import add_row
    service, queue, _, calls = cloud
    identifier = legacy_prepared_job(cloud)
    add_row(queue, 1, worker=True)
    add_row(queue, 2, worker=True)

    async def scenario():
        """Review twice before accepting either, then reject the stale second consent."""
        args = {'name': 'hype', 'version': 'v8', 'existing_job_id': identifier,
                'stop_when_no_improvement': True}
        first = await capability.propose(service, 'a' * 32, 'b' * 32, args)
        second = await capability.propose(service, 'a' * 32, 'c' * 32, args)
        one, two = service.proposals[first['proposal_id']], service.proposals[second['proposal_id']]
        receipt = await service.approve('a' * 32, one.id, one.payload_digest, 'b' * 32)
        assert receipt['execution_phase'] == 'waiting_capacity'
        with pytest.raises(AICapabilityError, match='another approval'):
            await service.approve('a' * 32, two.id, two.payload_digest, 'c' * 32)
        assert queue.store.read(identifier)['rental_authorization_id'] == one.id
        assert len([row for row in queue.store.list() if row.get('kind') != 'worker']) == 1
        assert calls == []
        await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('changed', ['input', 'authorization', 'stop', 'lease', 'source'])
def test_reuse_approval_rejects_changed_prepared_input_or_ownership(cloud, changed):
    """No new authority is persisted when the exact reviewed existing input changes."""
    from backend.vast.vast_jobs import write_json
    service, queue, current, calls = cloud
    identifier = legacy_prepared_job(cloud)

    async def scenario():
        """Change one bound dependency after the no-write review."""
        created = await capability.propose(service, 'a' * 32, 'b' * 32, {
            'name': 'hype', 'version': 'v8', 'existing_job_id': identifier,
            'stop_when_no_improvement': True})
        if changed == 'input':
            config = queue.store.read(identifier, 'input/optimize.json')
            config['backtest']['start_date'] = '2025-01-01'
            write_json(queue.store.directory(identifier) / 'input/optimize.json', config)
        elif changed == 'authorization':
            queue.store.update(identifier, rental_authorization_id='f' * 32)
        elif changed == 'stop':
            queue.store.control(identifier, 'stop')
        elif changed == 'lease':
            queue.store.update(identifier, lease_id='f' * 32)
        else:
            current['digest'] = 'f' * 64
        proposal = service.proposals[created['proposal_id']]
        with pytest.raises(AICapabilityError):
            await service.approve('a' * 32, proposal.id, proposal.payload_digest, 'b' * 32)
        assert not queue.store.read(identifier).get('approved_start')
        assert len(queue.store.list()) == 1 and calls == []
        await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v8', 'v9'], indirect=True)
@pytest.mark.parametrize('stop', [True, False])
def test_stagnation_launch_uses_reviewed_ceiling_instead_of_small_saved_limit(cloud, stop):
    """The approved ceiling reaches preparation without changing saved input or rental limits."""
    service, queue, current, calls = cloud
    current['source']['optimize']['iters'] = 2048
    version = 'v9' if str(current['source'].get('config_version', '')).startswith('v9.') else 'v8'
    before_source = copy.deepcopy(current['source'])
    before_settings = queue.read()
    expected = 20_000_000 if stop else 2048

    async def scenario():
        """Exercise review and execution through the normal approval flow."""
        created = await service.dispatch('a' * 32, 'b' * 32, 'propose_vast_optimizer_run', {
            'name': 'hype', 'version': version, 'stop_when_no_improvement': stop})
        preview = created['preview']
        assert preview['iterations'] == expected
        assert preview['convergence']['convergence_enabled'] is stop
        assert preview['convergence']['convergence_min_exact'] == (32768 if version == 'v9' else 512)
        assert preview['convergence']['convergence_patience'] == (32768 if version == 'v9' else 512)
        assert preview['convergence']['convergence_tolerance_pct'] == (0.2 if version == 'v9' else 0.25)
        assert ('safety ceiling' in preview['stopping_rule']) is stop
        assert calls == [] and queue.store.list() == []
        proposal = service.proposals[created['proposal_id']]
        assert proposal.config['source']['optimize']['iters'] == 2048
        assert proposal.config['iterations'] == expected
        receipt = await service.approve('a' * 32, proposal.id, proposal.payload_digest, 'b' * 32)
        assert queue.store.read(receipt['job_id'])['iterations'] == expected
        assert calls[0][2] == expected
        assert calls[0][1] == before_source
        assert calls[-1][-1]['convergence']['convergence_enabled'] is stop
        assert queue.read() == before_settings
        assert current['source'] == before_source
        await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v8', 'v9'], indirect=True)
def test_legacy_approved_stagnation_run_keeps_original_iteration_limit(cloud):
    """An approval persisted before this change cannot silently authorize a larger job."""
    from types import SimpleNamespace
    service, queue, current, calls = cloud
    current['source']['optimize']['iters'] = 2048
    version = 'v9' if str(current['source'].get('config_version', '')).startswith('v9.') else 'v8'
    payload = capability._snapshot(service, 'hype', version)
    payload['convergence'] = {**capability.DEFAULTS, 'convergence_enabled': True}
    assert 'iterations' not in payload
    proposal = SimpleNamespace(id='c' * 32, name='hype', config=payload)
    receipt = capability.execute(service, proposal)
    assert calls[0][2] == 2048
    assert queue.store.read(receipt['job_id'])['iterations'] == 2048
    asyncio.run(service.shutdown())


@pytest.mark.parametrize('cloud', ['v8', 'v9'], indirect=True)
def test_job_convergence_overrides_reach_approved_rental_without_shared_changes(cloud):
    """Separate approvals freeze different detector settings even with legacy shared values."""
    service, queue, current, calls = cloud
    version = 'v9' if str(current['source'].get('config_version', '')).startswith('v9.') else 'v8'
    saved = {**capability.DEFAULTS, 'convergence_tolerance_pct': 0.4}
    queue.update(gpu_preferences={**queue.read()['gpu_preferences'], **saved},
                 **({'pb9_convergence_preferences': saved} if version == 'v9' else {}))
    before = queue.read()
    source = copy.deepcopy(current['source'])

    async def scenario():
        """Create two independent reviews, approve both, then recover without a second rental."""
        for index, patience in enumerate((32768, 65536)):
            expected = {'convergence_enabled': True, 'convergence_min_exact': 32768,
                        'convergence_patience': patience, 'convergence_tolerance_pct': 0.2}
            created = await service.dispatch('a' * 32, str(index + 1) * 32,
                                             'propose_vast_optimizer_run', {
                'name': 'hype', 'version': version, 'stop_when_no_improvement': True,
                **{key: value for key, value in expected.items() if key != 'convergence_enabled'}})
            assert created['preview']['convergence'] == expected
            proposal = service.proposals[created['proposal_id']]
            assert proposal.config['settings']['convergence_patience'] == 512
            assert proposal.config['convergence'] == expected
            receipt = await service.approve('a' * 32, proposal.id, proposal.payload_digest,
                                             str(index + 1) * 32)
            authorization = queue.store.read(receipt['worker_id'], 'intent.json')['job_authorization']
            assert authorization['convergence'] == expected
            assert authorization['budget'] == 5 and authorization['hours'] == 24
            assert capability.execute(service, proposal) == receipt
            assert queue.read() == before
            assert current['source'] == source
        assert [row[0] for row in calls].count('rent') == 2
        await service.shutdown()

    asyncio.run(scenario())


def test_partial_convergence_override_keeps_other_saved_values(cloud):
    """One job field does not reset the remaining saved detector preferences."""
    service, queue, current, calls = cloud
    queue.update(gpu_preferences={**queue.read()['gpu_preferences'],
                                 'convergence_min_exact': 4096, 'convergence_tolerance_pct': 0.7})

    async def scenario():
        """Review only; no preparation or rental is permitted."""
        created = await service.dispatch('a' * 32, 'b' * 32, 'propose_vast_optimizer_run', {
            'name': 'hype', 'version': 'v8', 'stop_when_no_improvement': False,
            'convergence_patience': 8192})
        assert created['preview']['convergence'] == {
            'convergence_enabled': False, 'convergence_min_exact': 4096,
            'convergence_patience': 8192, 'convergence_tolerance_pct': 0.7}
        assert calls == [] and queue.store.list() == []
        await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('key,value', [
    ('convergence_min_exact', 255), ('convergence_min_exact', True),
    ('convergence_min_exact', '32768'), ('convergence_min_exact', 32768.0),
    ('convergence_patience', 127), ('convergence_patience', 10_000_001),
    ('convergence_patience', None), ('convergence_tolerance_pct', 0),
    ('convergence_tolerance_pct', 10.1), ('convergence_tolerance_pct', float('nan')),
    ('convergence_tolerance_pct', float('inf')), ('convergence_tolerance_pct', False),
])
def test_invalid_job_convergence_never_creates_a_review_or_rental(cloud, key, value):
    """Strict native bounds reject malformed values before expensive input preparation."""
    service, queue, current, calls = cloud

    async def scenario():
        """Exercise direct capability validation as well as the provider schema."""
        before = queue.read()
        with pytest.raises(AICapabilityError, match=key):
            await capability.propose(service, 'a' * 32, 'b' * 32, {
                'name': 'hype', 'version': 'v8', 'stop_when_no_improvement': True, key: value})
        assert not service.proposals and calls == [] and queue.store.list() == []
        assert queue.read() == before
        await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('changed', ['source', 'settings', 'account', 'new_pause'])
def test_changed_review_inputs_never_prepare_or_rent(cloud, changed):
    """Approval cannot silently use a different config, price limit or account."""
    service, queue, current, calls = cloud

    async def scenario():
        """Modify one approved dependency before the native execution boundary."""
        created = await capability.propose(service, 'a' * 32, 'b' * 32, {
            'name': 'hype', 'version': 'v8', 'stop_when_no_improvement': True})
        if changed == 'source':
            current['digest'] = 'e' * 64
        elif changed == 'account':
            current['generation'] += 1
        elif changed == 'new_pause':
            queue.action('pause')
        else:
            settings = queue.read()['gpu_preferences']
            settings['budget'] = 10
            queue.update(gpu_preferences=settings)
        proposal = service.proposals[created['proposal_id']]
        with pytest.raises(AICapabilityError, match='changed after review'):
            await service.approve('a' * 32, proposal.id, proposal.payload_digest, 'b' * 32)
        assert calls == [] and queue.store.list() == []
        from backend.ai.ai_capabilities import restart_block_reason
        assert restart_block_reason(service.root) == ''
        await service.shutdown()

    asyncio.run(scenario())


def test_cloud_proposal_requires_explicit_stop_and_blocks_analysis_context(cloud):
    """All providers share the same analysis-only and stopping-choice boundaries."""
    service, queue, current, calls = cloud

    async def scenario():
        """Invalid intent and research-only turns never reach preparation."""
        with pytest.raises(AICapabilityError, match='explicitly'):
            await capability.propose(service, 'a' * 32, 'b' * 32, {'name': 'hype', 'version': 'v8'})
        with pytest.raises(AICapabilityError, match='PB8 or PB9'):
            await capability.propose(service, 'a' * 32, 'b' * 32, {'name': 'hype', 'stop_when_no_improvement': True})
        service.restrict_to_analysis('a' * 32, 'b' * 32)
        with pytest.raises(AICapabilityError):
            await service.dispatch('a' * 32, 'b' * 32, 'propose_vast_optimizer_run', {
                'name': 'hype', 'version': 'v8', 'stop_when_no_improvement': True})
        assert calls == []
        await service.shutdown()

    asyncio.run(scenario())


def test_local_tools_require_explicit_local_target(cloud):
    """Ambiguous or explicit cloud requests cannot accidentally launch the local GPU."""
    service, queue, current, calls = cloud

    async def scenario():
        """Reject before examining any real local queue or config file."""
        for tool in ('propose_queue_pb8_config', 'propose_start_pb8_optimizer_queue'):
            for execution in (None, 'vast'):
                with pytest.raises(AICapabilityError, match='execution=local'):
                    await service.dispatch('a' * 32, 'b' * 32, tool, {'execution': execution})
        await service.shutdown()

    asyncio.run(scenario())


def test_preparation_operation_replay_keeps_one_input_and_checks_identity(tmp_path):
    """Recovery reuses the original frozen job, including its use_adg choice."""
    from backend.vast.vast_provider import VastError
    store = JobStore(tmp_path / 'vast')
    first = store.create_preparation('hype', 20_000_000, 21, False, operation_id='a' * 32)
    assert store.create_preparation('hype', 20_000_000, 21, False, operation_id='a' * 32) == first
    with pytest.raises(VastError, match='another operation'):
        store.create_preparation('hype', 20_000_000, 21, True, operation_id='a' * 32)
    assert len(store.list()) == 1


def test_twenty_million_iterations_pass_real_cloud_validation_without_local_gpu():
    """The normal request must survive both public validation and native export."""
    from api.vast import PrepareJobRequest
    from backend.vast.vast_config_validation import validate_cloud_config
    from vast_direction_fixtures import direction_config
    from backend.vast.vast_provider import VastError
    source = direction_config()
    source['optimize']['iters'] = 20_000_000
    assert PrepareJobRequest(config_name='hype', iterations=20_000_000).iterations == 20_000_000
    assert validate_cloud_config(source) == []
    exported = native_job_config(source, 20_000_000, 4, False)
    assert exported['optimize']['iters'] == 20_000_000
    assert exported['backtest']['offline'] is True
    with pytest.raises(VastError, match='20,000,000'):
        native_job_config(source, 20_000_001, 4, False)


@pytest.mark.parametrize('evidence', ['unstarted', 'started_at', 'pid', 'runner'])
def test_failed_local_action_retires_only_with_no_launch_evidence(cloud, tmp_path, monkeypatch, evidence):
    """A prelaunch failure may unblock restart; uncertain or started work must remain recoverable."""
    from contextlib import nullcontext
    from backend.ai.ai_capabilities import ActionProposal, restart_block_reason
    from api import optimize_v8
    service, queue, current, calls = cloud
    proposal = ActionProposal(id='e' * 32, owner='a' * 32, conversation_id='b' * 32,
        action='start_optimize_queue', name='hype', config={'jobs': [{'queue_id': 'isolated'}]},
        expected_digest=None, create_only=True, preview={}, payload_digest='f' * 64)
    service._write_private_json(service.journal_root / f'{proposal.id}.json', service._journal_payload(proposal, phase='prepared'))
    data = {'status_override': 'error', 'error_code': 'prelaunch_failed',
            'started_at': 123 if evidence == 'started_at' else None}
    monkeypatch.setattr(optimize_v8, '_queue_lock', nullcontext)
    monkeypatch.setattr(optimize_v8, '_queue_file', lambda key: tmp_path / 'isolated.json')
    monkeypatch.setattr(optimize_v8, '_read_json', lambda path: data)
    monkeypatch.setattr(optimize_v8, '_read_process_record', lambda key: {'pid': 123} if evidence == 'pid' else None)
    monkeypatch.setattr(optimize_v8, '_pid_file', lambda key: tmp_path / 'absent.pid')
    monkeypatch.setattr(optimize_v8, '_read_runner_state', lambda key: {'status': 'running'} if evidence == 'runner' else None)
    assert service._retire_unstarted_optimizer_journal(proposal, RuntimeError('prelaunch failed')) == (evidence == 'unstarted')
    assert bool(restart_block_reason(service.root)) == (evidence != 'unstarted')


@pytest.mark.parametrize('cloud', ['v9'], indirect=True)
def test_original_pb9_stopping_controls_survive_native_preparation(cloud, monkeypatch):
    """A copied job keeps its controls even when native preparation drops GUI metadata."""
    service, queue, current, calls = cloud
    queue.update(pb9_convergence_preferences=dict(capability.DEFAULTS))
    controls = dict(convergence_enabled=True, convergence_min_exact=32768,
                    convergence_patience=32768, convergence_tolerance_pct=0.2)
    current['source'].setdefault('pbgui', {})['optimize_runtime'] = {'convergence_config': controls}
    monkeypatch.setattr(service, '_validate_optimizer_config', lambda version, name, config:
                        {key: value for key, value in config.items() if key != 'pbgui'})

    async def scenario():
        """Preview the controls without creating any provider resources."""
        created = await service.dispatch('a' * 32, 'b' * 32, 'propose_vast_optimizer_run', {
            'name': 'hype', 'version': 'v9', 'stop_when_no_improvement': True})
        assert created['preview']['convergence'] == controls
        assert calls == [] and queue.store.list() == []
        await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v8', 'v9'], indirect=True)
def test_one_run_rental_limits_and_convergence_share_one_approval(cloud):
    """Only the first job inherits the requested five-hour limit and lower price."""
    service, queue, current, calls = cloud
    version = 'v9' if str(current['source'].get('config_version', '')).startswith('v9.') else 'v8'
    before = queue.read()
    owner = 'a' * 32

    async def scenario():
        """Inspect the review, inert offer search, acceptance, status and next run."""
        try:
            limits = {'hours': 5, 'budget': 2, 'max_price': .25}
            for index, overrides in enumerate((limits, {}), 1):
                chat = str(index) * 32
                expected = limits if overrides else {'hours': 24, 'budget': 5, 'max_price': .3}
                created = await service.dispatch(owner, chat, 'propose_vast_optimizer_run', {
                    'name': 'hype', 'version': version, **overrides, 'stop_when_no_improvement': True,
                    'convergence_patience': 32768, 'convergence_min_exact': 32768, 'convergence_tolerance_pct': 1})
                preview = created['preview']
                assert preview.get('rental_overrides', {}) == overrides
                assert (preview['hours'], preview['budget'], preview['max_price_per_hour']) == tuple(expected.values())
                assert preview['convergence']['convergence_tolerance_pct'] == 1
                assert preview['max_rentals'] == 2 and queue.read() == before
                assert len(calls) == (index - 1) * 3
                proposal = service.proposals[created['proposal_id']]
                receipt = await service.approve(owner, proposal.id, proposal.payload_digest, chat)
                assert receipt == await service.approve(owner, proposal.id, proposal.payload_digest, chat)
                assert calls[-1][:3] == ('rent', expected['hours'], expected['budget'])
                scope = calls[-1][3]
                assert calls[-2] == ('offer', scope['settings'])
                assert all(scope['settings'][key] == value for key, value in expected.items())
                shown = capability.read_job(service, {'version': version, 'job_id': receipt['job_id']})
                assert all(shown['approved_limits'][key] == value for key, value in expected.items())
                assert queue.read() == before
            assert len(calls) == 6
        finally:
            await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('key,value', [('hours', True), ('hours', .24), ('hours', '5'),
                                       ('budget', 0), ('budget', 101), ('max_price', 0),
                                       ('max_price', 101), ('auto_rent', True), ('max_rentals', 4)])
def test_invalid_job_rental_limits_do_not_create_consent(cloud, key, value):
    """Reject malformed limits and attempts to change shared policy with one start."""
    service, queue, _, calls = cloud
    before = queue.read()

    async def scenario():
        """No pending approval or provider action may survive invalid input."""
        try:
            with pytest.raises(AICapabilityError):
                await capability.propose(service, 'a' * 32, 'b' * 32, {
                    'name': 'hype', 'version': 'v8', 'stop_when_no_improvement': False, key: value})
            assert not service.proposals and not calls and queue.read() == before
        finally:
            await service.shutdown()

    asyncio.run(scenario())


@pytest.fixture
def rotating(cloud, monkeypatch, tmp_path):
    """Use native project stores with no external runtime, credentials, rental or market reads."""
    from api import backtest_v9 as bt
    from api.optimize_v9 import engine
    from backend.vast.vast_jobs import write_json
    service, queue, current, calls = cloud
    monkeypatch.setattr(bt, '_runtime', lambda *_: ({'commit': 'test-commit'}, {}))
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': True})
    monkeypatch.setattr(bt, '_root', lambda kind: tmp_path / kind)
    monkeypatch.setattr(bt, '_pbgui_data_path', lambda: str(tmp_path / 'ohlcv'))
    monkeypatch.setattr(bt, '_native', lambda config, cancel: (copy.deepcopy(config), {'commit': 'test-commit'}))
    monkeypatch.setattr(bt, '_save_source', lambda path, config, cancel: bt._write(path, config))
    monkeypatch.setattr(engine, '_pareto_file_config', lambda directory, record: copy.deepcopy(record['config']))
    monkeypatch.setattr(engine, 'PBGDIR', str(tmp_path))
    previous = queue.store.prepare

    def prepare(name, source, digest, *args, identifier):
        """Bind each synthetic import to the exact reviewed native fold."""
        write_json(queue.store.directory(identifier) / 'intent.json', {'source_config_sha256': digest})
        return previous(name, source, digest, *args, identifier=identifier)

    monkeypatch.setattr(queue.store, 'prepare', prepare)
    current['source']['backtest'].update(exchanges=['bybit', 'hyperliquid'], start_date='2024-01-01', end_date='2024-12-31')
    current['source']['backtest'].pop('reducer', None)
    return cloud


async def _rotation(service, **kwargs):
    """Request a five-way, five-hour-per-job review through the provider interface."""
    args = dict(version='v9', name='hype', holdout_folds=5, hours=5, total_budget=10.03,
                stop_when_no_improvement=True)
    args.update(kwargs)
    created = await service.dispatch('a'*32, 'b'*32, 'propose_vast_optimizer_run', args)
    return service.proposals[created['proposal_id']]


@pytest.mark.parametrize('cloud', ['v9'], indirect=True)
def test_rotating_approval_and_comparison(rotating, tmp_path):
    """Exercise a full approval through five independent jobs, restart and local exchange checks."""
    from datetime import date, timedelta
    from backend.ai import ai_pb9_holdouts as experiment
    from backend.ai import ai_job_followups as followups
    from api import backtest_v9 as bt
    from backend.vast.vast_jobs import write_json
    service, queue, current, calls = rotating
    prior = copy.deepcopy(current['source'])

    async def scenario():
        """No live provider or PB9 is contacted by any phase."""
        proposal = await _rotation(service)
        assert not calls and not queue.store.list()
        assert proposal.preview['total_budget'] == 10 and proposal.preview['max_local_backtests'] == 30
        result = await service.approve(proposal.owner, proposal.id, proposal.payload_digest, proposal.conversation_id)
        ids = result['job_ids']
        assert len(set(ids)) == 5 and current['source'] == prior
        assert queue.read()['gpu_preferences']['budget'] == 5
        assert [c[0] for c in calls][:5] == ['prepare'] * 5
        assert len([c for c in calls if c[0] == 'rent']) == 2
        assert all(queue.store.read(key)['approved_start']['budget'] == 2 for key in ids)
        assert all(queue.store.read(key)['approved_start']['hours'] == 5 for key in ids)
        assert capability.execute(service, proposal) == result
        assert len([c for c in calls if c[0] == 'prepare']) == 5
        watch = followups.subscription(proposal.id, result)
        assert watch and followups.valid(proposal.id, watch)
        assert not followups.valid(proposal.id, dict(watch, ids=ids[::-1]))
        assert experiment.advance(service, proposal, proposal.conversation_id, watch) is None
        held = set()
        for i, identifier in enumerate(ids):
            config = calls[i][1]
            training = config['backtest']['scenarios']
            holdout = config['pbgui']['scenario_template']['holdout_scenarios']
            assert len(training) == 8 and len(holdout) == 2
            assert {tuple(h['exchanges']) for h in holdout} == {('bybit',), ('hyperliquid',)}
            first, last = (date.fromisoformat(holdout[0][k]) for k in ('start_date', 'end_date'))
            days = {first + timedelta(days=n) for n in range((last-first).days+1)}
            assert not held & days
            held.update(days)
            assert all(t['end_date'] < first.isoformat() or t['start_date'] > last.isoformat() for t in training)
            directory = tmp_path / 'results-v9' / ('run_' + identifier)
            (directory / 'pareto').mkdir(parents=True)
            write_json(directory / '.pbgui_vast.json', {'job_id': identifier,
                       'source_config_sha256': proposal.config['fold_digests'][i]})
            labels = [s['label'] for s in training]
            for n in range(5):
                metrics = {k: {'scenarios': dict.fromkeys(labels, value)} for k, value in (
                    (experiment.CAGR, .2 + n), (experiment.DD, .18), (experiment.RECOVERY, 20), (experiment.COMPLETE, 1))}
                write_json(directory / 'pareto' / f'p{n}.json', dict(config=config,
                           metrics=dict(constraint_violation=int(n == 4), liquidated=False),
                           suite_metrics=dict(scenario_labels=labels, metrics=metrics)))
            queue.store.update(identifier, status='completed', result_path=str(directory), result_partial=False)
        assert len(held) == 366
        for batch in range(5):
            assert experiment.advance(service, proposal, proposal.conversation_id, watch) is None
            assert len(bt._queue()) == (batch + 1) * 6
        jobs = bt._queue()
        assert len(jobs) == 30
        for job in jobs:
            config = bt._read(bt._job_path(job['filename']))['config_snapshot']['backtest']
            assert 'scenarios' not in config and len(config['exchanges']) == 1
            assert config['offline'] and config['ohlcv_source_dir'] == str(tmp_path / 'ohlcv')
            period = proposal.config['periods'][int(job['name'].split('_')[-3])-1]
            assert all(config[k] == v for k, v in period.items())
            root = Path(config['base_dir']) / 'exchange' / 'result'
            bt._write(root / 'analysis.json', {experiment.CAGR: .7, experiment.DD: .25,
                       experiment.RECOVERY: 39, experiment.COMPLETE: 1})
            bt._write(bt._job_path(job['filename'], '.state.json'), {'returncode': 0})
        restored = AICapabilityService(tmp_path / 'ai')
        loaded = await restored._owned_proposal(proposal.owner, proposal.id)
        message = experiment.advance(restored, loaded, proposal.conversation_id, watch)
        assert 'get_pb9_holdout_experiment' in message
        assert len(bt._queue()) == 30
        with pytest.raises(AICapabilityError):
            await restored.dispatch(proposal.owner, 'e'*32, 'get_pb9_holdout_experiment', {'proposal_id': proposal.id})
        report = await restored.dispatch(proposal.owner, proposal.conversation_id, 'get_pb9_holdout_experiment',
                                         {'proposal_id': proposal.id})
        assert report['status'] == 'complete' and len(report['ranked']) == 15
        assert [r['candidate'] for r in report['folds'][0]['winners']] == ['p3', 'p2', 'p1']
        assert report['ranked'][0]['min_cagr'] == .7 and report['ranked'][0]['max_recovery_days'] == 39
        assert 'config' not in report['folds'][0]['winners'][0]

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v9'], indirect=True)
def test_rotation_guards(rotating):
    """Reject unsafe budgets, changed baselines and malformed rotation requests without preparation."""
    service, queue, current, calls = rotating

    async def scenario():
        """Reject ambiguous or unsafe settings before charging."""
        for params in [dict(holdout_folds=x) for x in (1, True, 11, 2.5)] + [
                dict(total_budget=.49), dict(total_budget=True), dict(budget=3),
                dict(existing_job_id='c'*32)]:
            with pytest.raises(AICapabilityError):
                await _rotation(service, **params)
        proposal = await _rotation(service)
        current['generation'] += 1
        with pytest.raises(AICapabilityError, match='changed'):
            await service.approve(proposal.owner, proposal.id, proposal.payload_digest, proposal.conversation_id)
        assert not calls and not queue.store.list()

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v9'], indirect=True)
def test_rotation_interrupted_submission(rotating, monkeypatch):
    """A partial dispatch names the uncertain job and does not continue or create a new watch."""
    from backend.ai import ai_job_followups
    from backend.vast import vast_single_job
    from backend.vast.vast_provider import VastError
    service, queue, _, calls = rotating
    submit = vast_single_job.submit_authorized
    attempts = []

    def interrupt(queue, scope):
        """Simulate losing the response after a second durable acceptance."""
        attempts.append(scope['job_id'])
        response = submit(queue, scope)
        if len(attempts) == 2:
            raise VastError('Lost response', 503)
        return response

    async def scenario():
        """Replaying the parent approval cannot launch any remaining fold."""
        monkeypatch.setattr(vast_single_job, 'submit_authorized', interrupt)
        proposal = await _rotation(service)
        args = (proposal.owner, proposal.id, proposal.payload_digest, proposal.conversation_id)
        result = await service.approve(*args)
        assert result['job_ids'] == attempts[:1] and result['unconfirmed_job_id'] == attempts[1]
        assert ai_job_followups.subscription(proposal.id, result) is None
        assert (await service.approve(*args))['unconfirmed_job_id'] == attempts[1]
        assert len(attempts) == 2 and len([x for x in calls if x[0] == 'rent']) == 2
        assert len([r for r in queue.store.list() if r.get('approved_start')]) == 2

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v9'], indirect=True)
def test_rotation_freeze_fails_before_spending(rotating, monkeypatch):
    """Failure while freezing later input must not leave any accepted starts."""
    from backend.vast.vast_provider import VastError
    service, queue, _, calls = rotating
    prepare = queue.store.prepare

    def fail(*args, **kwargs):
        """Reject the third bundle."""
        if len(calls) == 2:
            raise VastError('Incomplete market data', 422)
        return prepare(*args, **kwargs)

    async def scenario():
        """Prepare two unpaid snapshots but accept no cloud job."""
        monkeypatch.setattr(queue.store, 'prepare', fail)
        proposal = await _rotation(service)
        with pytest.raises(AICapabilityError, match='Incomplete'):
            await service.approve(proposal.owner, proposal.id, proposal.payload_digest, proposal.conversation_id)
        assert not any(r.get('approved_start') for r in queue.store.list())
        assert not queue.waiting() and all(c[0] == 'prepare' for c in calls)

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v9'], indirect=True)
def test_rotation_stops_without_final_results(rotating, monkeypatch):
    """Failed, partial and foreign imports are never ranked or submitted locally."""
    from backend.ai import ai_job_followups
    from backend.ai import ai_pb9_holdouts as experiment
    from api import backtest_v9 as bt
    service, queue, _, _ = rotating
    monkeypatch.setattr(bt, '_enqueue', lambda *_: pytest.fail('Unexpected local job'))

    async def scenario():
        """Notify the owner with explicit coverage even if no fold is usable."""
        proposal = await _rotation(service)
        result = await service.approve(proposal.owner, proposal.id, proposal.payload_digest, proposal.conversation_id)
        watch = ai_job_followups.subscription(proposal.id, result)
        for identifier in result['job_ids']:
            queue.store.update(identifier, status='failed')
        queue.store.update(result['job_ids'][0], status='completed', result_partial=True)
        queue.store.update(result['job_ids'][1], rental_authorization_id='f'*32)
        assert 'incomplete' in experiment.advance(service, proposal, proposal.conversation_id, watch)
        summary = experiment.report(service, proposal)
        assert not summary['ranked']
        assert [row['status'] for row in summary['folds']] == ['missing_result', 'unverified'] + ['stopped'] * 3

    asyncio.run(scenario())


@pytest.mark.parametrize('cloud', ['v9'], indirect=True)
def test_rotation_resume_after_approval_before_watch(rotating, tmp_path):
    """Startup restores the original monitor if the approval response never reached the chat."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from backend.ai import ai_job_followups as jobs
    service, _, _, calls = rotating

    async def scenario():
        """A completed payment journal is evidence, never a reason to submit again."""
        proposal = await _rotation(service)
        result = await service.approve(proposal.owner, proposal.id, proposal.payload_digest, proposal.conversation_id)
        count = len(calls)
        path = service._owner_path(service.proposal_root, proposal.owner, proposal.id)
        record = service._read_private_json(path, service.proposal_root)
        record.update(status='executing', result=None)
        service._write_private_json(path, record)
        resumed = AICapabilityService(tmp_path / 'ai')
        resumed._recover_journals()
        restored = await resumed._owned_proposal(proposal.owner, proposal.id)
        assert restored.status == 'executed' and restored.result == result
        chat = SimpleNamespace(capabilities=resumed, conversation_root=tmp_path / 'chats', conversations={},
                               watch_jobs=AsyncMock())
        await jobs.restore(chat)
        await jobs.restore(chat)
        chat.watch_jobs.assert_awaited_once()
        assert chat.watch_jobs.await_args.args[-1]['ids'] == result['job_ids']
        assert len(calls) == count

    asyncio.run(scenario())
