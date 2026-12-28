"""Isolated paid-admission, durable waiting and truthful optimizer status regressions."""
import copy
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from api.vast import RentalPreferences
from backend.optimize.optimize_convergence import DEFAULTS
from backend.vast.vast_credentials import VastCredentialStore
from backend.vast.vast_jobs import JobStore
from backend.vast.vast_provider import VastError
from backend.vast.vast_queue import CloudQueue, single_job_worker_id
from backend.vast import vast_pool as pool
from backend.vast import vast_single_job as single
from test_vast_pool import add_row


@pytest.fixture
def approved_queue(tmp_path, monkeypatch):
    """Use real durable queue/start admission and replace every paid/process boundary."""
    from backend.vast import vast_image
    from backend.vast import vast_jobs
    queue = CloudQueue(JobStore(tmp_path / 'vast'))
    settings = RentalPreferences(max_rentals=2, auto_rent=False, gpu_name='RTX 3060',
                                 max_price=.3, hours=16, budget=5).model_dump()
    queue.update(gpu_preferences=settings, paused=True)
    calls = []
    offer = {'id': 123, 'machine_id': 123, 'gpu_name': 'RTX 3060', 'num_gpus': 1,
             'price_hour_usd': .1, 'cuda_max_good': 13, 'compute_cap': 860, 'cpu_cores': 8, 'disk_gb': 40,
             'download_gb_usd': .001, 'upload_gb_usd': .001}
    monkeypatch.setattr(pool, 'select_offer', lambda *args, **kwargs: calls.append('offer') or dict(offer))
    monkeypatch.setattr(pool, 'launch_pool', lambda *args: calls.append('scheduler'))
    monkeypatch.setattr('backend.vast.vast_queue.preflight_local_metadata', lambda *args: None)
    monkeypatch.setattr(vast_jobs, 'services_available', lambda: True)
    monkeypatch.setattr(vast_image, 'require_public_image', lambda *args: None)
    monkeypatch.setattr(VastCredentialStore, 'metadata', lambda self: {'configured': True, 'generation': 1})
    monkeypatch.setattr(VastCredentialStore, 'secrets', lambda self: {'api_key': 'fake', 'generation': 1})
    monkeypatch.setattr(vast_jobs, 'VastClient', lambda *args: SimpleNamespace(account=lambda: {'balance_usd': 100}))
    monkeypatch.setattr(queue.store, 'launch_service', lambda *args: calls.append(('service', args)))
    return queue, calls, settings, offer


def approval(queue, number):
    """Bind a frozen prepared input to a unique explicit approval."""
    target = add_row(queue, number)
    authorization_id = f'{number + 1000:032x}'
    settings = queue.read()['gpu_preferences']
    queue.store.update(target, rental_authorization_id=authorization_id)
    return {'id': authorization_id, 'job_id': target, 'hours': settings['hours'],
            'budget': settings['budget'], 'settings': settings, 'convergence': dict(DEFAULTS),
            'credential_generation': 1, 'queue_pause_generation': 0}


def test_two_busy_rentals_accept_third_approval_and_resume_after_verified_cleanup(approved_queue, monkeypatch):
    """DD40 waits durably behind DD30/DD35; cleanup alone cannot create a third lease."""
    queue, calls, settings, _ = approved_queue
    before = queue.read()
    dd30, dd35 = add_row(queue, 1, worker=True), add_row(queue, 2, worker=True)
    scope = approval(queue, 40)
    waiting = single.submit_authorized(queue, scope)
    assert waiting['execution_phase'] == 'waiting_capacity'
    assert waiting['rental_state'] == 'none' and calls == ['scheduler']
    assert not (queue.root / 'jobs' / single_job_worker_id(scope['id'])).exists()
    # No second approval, input or paid reservation after a replay/API restart.
    assert single.submit_authorized(queue, scope) == waiting
    reloaded = CloudQueue(JobStore(queue.root))
    monkeypatch.setattr(reloaded.store, 'launch_service', lambda *args: calls.append(('service', args)))
    assert len(single.pending_authorized(reloaded)) == 1
    assert pool.pool_step(reloaded) is None
    reloaded.store.update(dd30, rental_state='destroy_pending')
    assert pool.pool_step(reloaded) is None
    assert len(pool.rental_reservations(reloaded.store)) == 2
    reloaded.store.update(dd30, rental_state='deletion_verified')
    result = pool.pool_step(reloaded)
    assert result['rental_state'] == 'creation_pending'
    assert len(pool.rental_reservations(reloaded.store)) == 2
    intent = reloaded.store.read(result['id'], 'intent.json')
    assert intent['budget_usd'] == 5
    assert 0 < intent['deadline'] - intent['accepted_at'] <= 16 * 3600
    assert intent['job_authorization'] == scope
    assert single.submit_authorized(reloaded, scope)['id'] == result['id']
    assert pool.pool_step(reloaded) is None
    assert calls.count('offer') == 1
    assert queue.read() == before
    assert reloaded.store.read(dd35)['rental_state'] == 'creation_pending'


def test_concurrent_approved_starts_never_exceed_saved_cap_without_auto_rent(approved_queue):
    """Independent concurrent consent shares atomic admission, including creation_pending."""
    queue, calls, _, _ = approved_queue
    scopes = [approval(queue, number) for number in range(10, 18)]
    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda scope: single.submit_authorized(queue, scope), scopes))
    assert sum(row['rental_state'] == 'creation_pending' for row in results) == 2
    assert len(queue.workers()) == 2
    assert len(single.pending_authorized(queue)) == 6
    assert queue.read()['gpu_preferences']['auto_rent'] is False
    assert not queue.read().get('pool_enabled')
    assert sum(isinstance(call, tuple) for call in calls) == 4


def test_capacity_filled_during_offer_search_retains_one_unpaid_reservation(approved_queue, monkeypatch):
    """The final store transaction closes the race after the unlocked capacity hint."""
    queue, calls, _, offer = approved_queue
    scope = approval(queue, 40)

    def fill_slots(*args, **kwargs):
        """Another authorized caller wins both slots while this offer is selected."""
        add_row(queue, 1, worker=True)
        add_row(queue, 2, worker=True)
        return offer

    monkeypatch.setattr(pool, 'select_offer', fill_slots)
    waiting = single.submit_authorized(queue, scope)
    assert waiting['execution_phase'] == 'waiting_capacity'
    reservation = single_job_worker_id(scope['id'])
    assert queue.store.read(reservation)['rental_state'] == 'none'
    assert not any(isinstance(call, tuple) for call in calls)
    assert len(pool.rental_reservations(queue.store)) == 2
    queue.store.update(f'{1:032x}', rental_state='deletion_verified')
    monkeypatch.setattr(pool, 'select_offer', lambda *args, **kwargs: offer)
    started = pool.pool_step(CloudQueue(queue.store))
    assert started['id'] == reservation and started['rental_state'] == 'creation_pending'
    assert len(pool.rental_reservations(queue.store)) == 2


def test_api_startup_restores_approved_wait_without_global_auto_rent(approved_queue, monkeypatch):
    """Lifespan recovery finds durable approvals independently of the pool toggle."""
    from api import vast
    queue, calls, _, _ = approved_queue
    add_row(queue, 1, worker=True)
    add_row(queue, 2, worker=True)
    single.submit_authorized(queue, approval(queue, 40))
    calls.clear()
    monkeypatch.setattr(vast, 'CloudQueue', lambda: CloudQueue(queue.store))
    monkeypatch.setattr('backend.vast.vast_collect.startup', lambda: None)
    monkeypatch.setattr(vast, '_PERFORMANCE_COLLECTOR', SimpleNamespace())
    monkeypatch.setattr(vast, '_PREPARATION_EXECUTOR', SimpleNamespace())
    monkeypatch.setattr(vast, '_DELETION_EXECUTOR', SimpleNamespace())
    monkeypatch.setattr('backend.vast.vast_job_runner.recover_cancelled_empty_results', lambda *args: None)
    vast.startup()
    assert calls == ['scheduler']
    assert queue.read()['paused'] is True and not queue.read().get('pool_enabled')


def test_jobs_api_projects_worker_setup_before_child_lease_assignment(approved_queue, monkeypatch):
    """GUI polling sees actual rental setup rather than the child's still-ready state."""
    from fastapi import Response
    from api import vast
    queue, _, _, _ = approved_queue
    scope = approval(queue, 40)
    result = single.submit_authorized(queue, scope)
    monkeypatch.setattr(vast, 'CloudQueue', lambda: queue)
    monkeypatch.setattr(vast, 'CLOUD_LOG_ROOT', queue.root / 'test-logs')
    response = Response()
    payload = vast._jobs(response, None, runtime='pb8')
    shown = next(row for row in payload['jobs'] if row['id'] == scope['job_id'])
    assert shown['status'] == 'ready' and not shown.get('lease_id')
    assert shown['execution_phase'] == 'provisioning'
    assert shown['worker_rental_state'] == 'creation_pending'
    assert shown['rental']['id'] == result['id']
    assert response.headers['Cache-Control'] == 'no-store'


@pytest.mark.parametrize('change', ['pause', 'end', 'settings', 'credentials', 'stop'])
def test_pending_approval_cannot_bypass_changed_consent(approved_queue, monkeypatch, change):
    """Cancellation/account/limit changes block pending work without a provider call."""
    queue, calls, settings, _ = approved_queue
    leases = [add_row(queue, number, worker=True) for number in (1, 2)]
    scope = approval(queue, 40)
    single.submit_authorized(queue, scope)
    if change in ('pause', 'end'):
        queue.action(change)
    elif change == 'settings':
        queue.update(gpu_preferences=dict(settings, hours=24))
    elif change == 'credentials':
        monkeypatch.setattr(VastCredentialStore, 'metadata', lambda self: {'configured': True, 'generation': 2})
    else:
        queue.store.control(scope['job_id'], 'stop')
    for lease in leases:
        queue.store.update(lease, rental_state='deletion_verified')
    assert pool.pool_step(queue) is None
    assert queue.store.read(scope['job_id'])['start_dispatch'] == 'blocked'
    assert calls.count('offer') == 0 and not queue.workers()
    assert single.submit_authorized(queue, scope)['execution_phase'] == 'blocked'


@pytest.mark.parametrize('failure,phase', [
    (pool.RentalOfferUnavailable('No matching offer', 409), 'waiting_offer'),
    (VastError('Provider unavailable', 503), 'waiting_offer'),
    (VastError('Input is invalid', 422), 'blocked'),
    (RuntimeError('unexpected private path'), 'blocked'),
])
def test_failed_start_reports_waiting_or_blocked_and_retries_only_transient_errors(approved_queue, monkeypatch, failure, phase):
    """No fake paid lease or automatic resurrection follows a permanent failure."""
    queue, calls, _, offer = approved_queue
    scope = approval(queue, 40)

    def fail(*args, **kwargs):
        """Inject a provider/preflight failure without any external effects."""
        raise failure

    monkeypatch.setattr(pool, 'select_offer', fail)
    result = single.submit_authorized(queue, scope)
    assert result['execution_phase'] == phase and not queue.workers()
    assert 'private path' not in queue.store.read(scope['job_id'])['start_error']
    monkeypatch.setattr(pool, 'select_offer', lambda *args, **kwargs: offer)
    result = pool.pool_step(queue)
    assert (result is not None) is (phase == 'waiting_offer')


def test_failed_scheduler_launch_does_not_accept_an_unsupervised_wait(approved_queue, monkeypatch):
    """A failed local scheduler cannot leave approval looking successfully queued."""
    queue, _, _, _ = approved_queue
    scope = approval(queue, 40)

    def fail(*args):
        """Replace process launch with an offline service error."""
        raise VastError('Scheduler unavailable', 503)

    monkeypatch.setattr(pool, 'launch_pool', fail)
    with pytest.raises(VastError, match='Scheduler unavailable'):
        single.submit_authorized(queue, scope)
    row = queue.store.read(scope['job_id'])
    assert not row.get('approved_start') and row['start_dispatch'] == 'blocked'
    assert single.pending_authorized(queue) == []


def test_accepted_intent_crash_reserves_slot_and_recovery_keeps_original_deadline(approved_queue):
    """The acceptance/state crash window never authorizes another paid contract."""
    queue, calls, _, offer = approved_queue
    scope = approval(queue, 40)
    result = single.submit_authorized(queue, scope)
    original = copy.deepcopy(queue.store.read(result['id'], 'intent.json'))
    queue.store.update(result['id'], rental_state='none', status='ready')
    add_row(queue, 2, worker=True)
    next_scope = approval(queue, 45)
    assert len(pool.rental_reservations(queue.store)) == 2
    assert sum(row['budget_usd'] for row in pool.rental_reservations(queue.store)
               if row['id'] == result['id']) == 5
    assert single.submit_authorized(queue, next_scope)['execution_phase'] == 'waiting_capacity'
    recovered = single.dispatch_authorized(queue, scope)
    assert recovered['rental_state'] == 'creation_pending'
    assert queue.store.read(result['id'], 'intent.json') == original
    assert recovered['deadline'] == original['deadline']
    assert calls.count('offer') == 1


@pytest.mark.parametrize('job_phase,expected', [('ready', 'provisioning'),
                         ('provisioning', 'provisioning'), ('uploading', 'uploading'),
                         ('running', 'optimizing'), ('completed', 'completed')])
def test_job_status_joins_actual_worker_even_before_child_is_assigned(approved_queue, job_phase, expected):
    """Child rental_state=none cannot falsely imply that its worker has no rental."""
    queue, _, _, _ = approved_queue
    scope = approval(queue, 40)
    worker = single.submit_authorized(queue, scope)
    queue.store.update(scope['job_id'], status=job_phase)
    row = queue.store.read(scope['job_id'])
    assert row['rental_state'] == 'none'
    status = single.execution_status(queue, row)
    assert status['worker_id'] == worker['id']
    assert status['worker_rental_state'] == 'creation_pending'
    assert status['execution_phase'] == expected
    assert status['optimizer_running'] is (job_phase == 'running')


@pytest.mark.parametrize('change', ['none', 'too_expensive', 'changed_default', 'pool_override'])
def test_job_limits_still_checked_at_rental_boundary(approved_queue, change):
    """Use the real reservation and cost guard with every provider and service mocked."""
    queue, calls, settings, offer = approved_queue
    scope = approval(queue, 50)
    scope['rental_defaults'] = {key: settings[key] for key in ('hours', 'budget', 'max_price')}
    scope.update(hours=5, budget=2)
    scope['settings'].update(hours=5, budget=2, max_price=.2)
    if change == 'changed_default':
        queue.update(gpu_preferences={**settings, 'hours': 12})
    if change == 'pool_override':
        scope['rental_defaults']['max_rentals'] = 2
        scope['settings']['max_rentals'] = 10
    before = queue.read()
    if change == 'too_expensive':
        offer['price_hour_usd'] = .21
    if change == 'none':
        worker = single.submit_authorized(queue, scope)
        assert worker['budget_usd'] == 2
        assert worker['deadline'] - worker['started_at'] == 5 * 3600
    elif change == 'too_expensive':
        worker = single.submit_authorized(queue, scope)
        assert worker['execution_phase'] == 'blocked' and worker['rental_state'] == 'none'
        assert 'differ from single-job approval' in queue.store.read(scope['job_id'])['start_error']
        assert calls == ['scheduler', 'offer']
    else:
        with pytest.raises(VastError):
            single.submit_authorized(queue, scope)
        assert not any(isinstance(call, tuple) and call[0] == 'service' for call in calls)
    assert queue.read() == before
