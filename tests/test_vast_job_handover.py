"""Isolated same-GPU renewal, fresh job limits and crash/concurrency regressions."""
import copy
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from backend.vast.vast_jobs import write_json
from backend.vast.vast_deadline import effective_intent
from backend.vast.vast_provider import VastError
from backend.vast.vast_queue import CloudQueue, worker_step
from backend.vast.vast_single_job import dispatch_authorized, submit_authorized
from backend.vast.vast_job_handover import advance
from test_vast_approved_queue import approved_queue, approval


@pytest.fixture
def handover(approved_queue, monkeypatch):
    """Complete an initial isolated job, leaving only four hours on its rented GPU."""
    queue, calls, settings, _ = approved_queue
    monkeypatch.setattr('backend.vast.vast_job_handover.VastClient', lambda *args: SimpleNamespace(
        account=lambda: {'balance_usd': 100}))
    scope = approval(queue, 10)
    worker = submit_authorized(queue, scope)
    identifier = worker['id']
    intent = queue.store.read(identifier, 'intent.json')
    now = time.time()
    intent.update(accepted_at=now-12*3600, deadline=now+4*3600)
    intent['offer'].update(gpu_name=settings['gpu_name'], vram_gb=24, ram_gb=64,
                           tflops=100, gpu_max_power_watts=250, reliability=.999,
                           verified=True, num_gpus=1)
    write_json(queue.store.directory(identifier) / 'intent.json', intent)
    queue.store.update(identifier, rental_state='active', status='running', deadline=intent['deadline'],
                       instance_id=1234, active_job=scope['job_id'], deadline_protocol=3,
                       transfer_reserved_used=.9)
    queue.store.update(scope['job_id'], status='completed', lease_id=identifier,
                       final_collected=True, completion_reason='convergence')
    target = approval(queue, 20)
    queue.store.update(target['job_id'], approved_start=target, start_dispatch='waiting_capacity')
    renewals = []

    def renew(store, worker_id, previous, *, renewal):
        """Replace remote guard changes with explicit acknowledgement of exact limits."""
        assert worker_id == identifier
        assert previous['deadline'] == intent['deadline']
        assert not store.read(target['job_id']).get('lease_id')
        assert store.read(worker_id)['job_handover']['status'] == 'renewing'
        renewals.append(copy.deepcopy(renewal))

    monkeypatch.setattr('backend.vast.vast_guard_migration.upgrade_guard', renew)
    calls.clear()
    return queue, identifier, scope, target, intent, calls, renewals


def test_next_job_reuses_physical_rental_with_fresh_full_budget_and_time(handover):
    """No Destroy/Create or old-budget deduction occurs at an approved job boundary."""
    queue, identifier, source, target, original, calls, renewals = handover
    assert worker_step(queue, identifier) is None
    worker = queue.store.read(identifier)
    allocation = worker['rental_segment']
    assert worker['instance_id'] == 1234 and worker['rental_state'] == 'active'
    assert allocation['budget_usd'] == target['budget'] == 5
    assert allocation['deadline']-allocation['accepted_at'] == 16*3600
    assert allocation['deadline'] > original['deadline']+11*3600
    assert worker['transfer_reserved_used'] == 0
    assert not queue.store.read(identifier, 'control.json')['cleanup']
    assert queue.store.read(identifier, 'intent.json') == original
    assert calls == [] and len(renewals) == 1
    assert worker_step(queue, identifier) == target['job_id']
    row = queue.store.read(target['job_id'])
    assert row['lease_id'] == identifier and row['convergence_config'] == target['convergence']
    assert row['start_dispatch'] == 'accepted'
    assert effective_intent(queue.store, identifier, original)['deadline'] == allocation['deadline']
    previous = queue.store.read(source['job_id'])['rental_allocation']
    assert previous['deadline'] == original['deadline']
    assert previous['reserved_transfer_used_usd'] == .9
    assert previous['accounted_until'] == allocation['accepted_at']


def test_restart_and_repeated_approval_cannot_renew_again_or_create_a_second_rental(handover):
    """Reconstruction keeps the same instance, absolute limits and authorization."""
    queue, identifier, _, target, original, calls, renewals = handover
    worker_step(queue, identifier)
    allocation = copy.deepcopy(queue.store.read(identifier)['rental_segment'])
    reconstructed = CloudQueue(queue.store)
    for _ in range(3):
        assert dispatch_authorized(reconstructed, target)['id'] == identifier
    assert queue.store.read(identifier)['rental_segment'] == allocation
    assert len(queue.workers()) == 1 and len(renewals) == 1 and calls == []
    assert queue.store.read(identifier, 'intent.json') == original


def test_dispatch_prefers_completed_gpu_even_with_an_unused_rental_slot(handover):
    """An immediately available paid worker wins over creating a second cold rental."""
    queue, identifier, _, target, _, calls, renewals = handover
    assert dispatch_authorized(queue, target)['id'] == identifier
    assert len(queue.workers()) == 1 and len(renewals) == 1
    assert calls == []


def test_handover_claim_during_offer_search_prevents_a_duplicate_rental(handover, monkeypatch):
    """The final native start rechecks reservations after a slower fresh-offer lookup."""
    from backend.vast.vast_job_handover import reserve
    from backend.vast.vast_queue import single_job_worker_id
    from backend.core.file_lock import advisory_file_lock
    queue, identifier, source, target, original, calls, _ = handover
    queue.store.update(source['job_id'], status='running', final_collected=False)

    def lookup(*args, **kwargs):
        """Finish the old job and reserve its GPU while the fresh offer is being found."""
        queue.store.update(source['job_id'], status='completed', final_collected=True)
        queue.store.update(identifier, active_job=None)
        with advisory_file_lock(queue.root/'.queue-lock'):
            assert reserve(queue, queue.store.read(identifier), now=time.time())
        return original['offer']

    monkeypatch.setattr('backend.vast.vast_pool.select_offer', lookup)
    result = dispatch_authorized(queue, target)
    assert result['id'] == identifier and result['execution_phase'] == 'waiting_handover'
    assert queue.store.read(target['job_id'])['start_dispatch'] == 'waiting_handover'
    assert not (queue.root/'jobs'/single_job_worker_id(target['id'])).exists()
    assert len(queue.workers()) == 1 and calls == []


def test_atomic_store_admission_rejects_an_already_reserved_successor(handover):
    """Even bypassing the queue's capacity hint cannot rent twice for one approved job."""
    from backend.vast.vast_job_handover import reserve
    from backend.vast.vast_pool import RentalCapacityUnavailable
    from backend.vast.vast_queue import single_job_worker_id
    from backend.core.file_lock import advisory_file_lock
    queue, identifier, _, target, original, _, _ = handover
    queue.store.update(identifier, active_job=None)
    with advisory_file_lock(queue.root/'.queue-lock'):
        assert reserve(queue, queue.store.read(identifier), now=time.time())
    duplicate = single_job_worker_id(target['id'])
    intent = dict(original, id=duplicate, job_authorization=target)
    intent.pop('accepted_at')
    queue.store.publish({'id': duplicate, 'kind': 'worker', 'status': 'ready',
                         'rental_state': 'none', 'workers': 4}, intent=intent)
    with pytest.raises(RentalCapacityUnavailable, match='same-GPU handover reservation'):
        queue.store.start(duplicate, original['offer'], target['hours'], target['budget'])
    assert queue.store.read(duplicate)['rental_state'] == 'none'
    assert len(queue.workers()) == 1


@pytest.mark.parametrize('hours', [16, 40])
def test_native_successor_keeps_native_worker_and_own_convergence_policy(handover, monkeypatch, hours):
    """The shared renewal protocol uses the PB9 pin and its reviewed native stop controls."""
    import json
    from pathlib import Path
    from api.vast import NativeRentalPreferences
    from backend.optimize.optimize_convergence import cloud_preferences
    from vast_integrity_fixtures import freeze_test_proof
    from backend.vast.vast_worker_profiles import worker_profile
    queue, identifier, source, target, original, calls, renewals = handover
    profile = worker_profile('pb9').require_published()
    config = json.loads((Path(__file__).parent/'fixtures/pb9_optimize_metadata.json').read_text())['template']
    for scope in (source, target):
        queue.store.update(scope['job_id'], runtime='pb9')
        write_json(queue.store.directory(scope['job_id'])/'input/optimize.json', config)
        freeze_test_proof(queue.store, scope['job_id'])
    queue.update(gpu_preferences=dict(queue.read()['gpu_preferences'], hours=hours))
    target['hours'] = hours
    target['settings'] = NativeRentalPreferences.model_validate({**queue.read()['gpu_preferences'],
        **cloud_preferences(queue.read(), 'pb9')}).model_dump()
    target['convergence'].update(convergence_min_exact=32768, convergence_patience=32768,
                                  convergence_tolerance_pct=.2, convergence_enabled=True)
    queue.store.update(target['job_id'], approved_start=target)
    queue.store.update(identifier, runtime='pb9')
    original.update(image=profile.image, pb8_revision=profile.revision, multi_day_guard=True)
    write_json(queue.store.directory(identifier)/'intent.json', original)

    def native_compatible(store, rows, *, image, revision, **kwargs):
        """Replace only native helper validation while asserting exact worker ownership."""
        assert image == profile.image and revision == profile.revision
        assert all(row.get('runtime') == 'pb9' for row in rows)
        return rows

    monkeypatch.setattr('backend.vast.vast_queue.worker_compatible_jobs', native_compatible)
    monkeypatch.setattr('backend.vast.vast_queue.preflight_gpu_snapshots', lambda store, rows, **kwargs: rows)
    worker_step(queue, identifier)
    assert len(renewals) == 1
    assert renewals[0]['deadline'] - renewals[0]['accepted_at'] == hours * 3600
    assert worker_step(queue, identifier) == target['job_id']
    assert queue.store.read(target['job_id'])['convergence_config'] == target['convergence']
    assert queue.store.read(identifier, 'intent.json')['image'] == profile.image
    assert calls == []


def test_pending_handover_reserves_full_successor_credit_before_remote_confirmation(handover, monkeypatch):
    """Concurrent new rentals must see a larger successor budget before its guard renews."""
    from backend.vast.vast_pool import rental_reservations
    queue, identifier, _, target, _, _, _ = handover
    target['budget'] = 8
    target['settings'] = dict(target['settings'], budget=8)
    queue.update(gpu_preferences=dict(queue.read()['gpu_preferences'], budget=8))
    queue.store.update(target['job_id'], approved_start=target)
    seen = []

    def confirm(store, worker_id, previous, *, renewal):
        """Read the same reservations the atomic fresh-rental admission uses."""
        seen.extend(row['budget_usd'] for row in rental_reservations(store) if row['id'] == worker_id)
        assert store.read(worker_id)['budget_usd'] == 5

    monkeypatch.setattr('backend.vast.vast_guard_migration.upgrade_guard', confirm)
    worker_step(queue, identifier)
    assert seen == [8]
    assert queue.store.read(identifier)['rental_segment']['budget_usd'] == 8


def test_crash_after_worker_commit_recovers_target_without_new_renewal(handover, monkeypatch):
    """The worker's atomic segment commit remains authoritative after a target write fails."""
    queue, identifier, _, target, _, calls, renewals = handover
    original = queue.store.update
    failed = False

    def interrupted(job, **changes):
        """Fail exactly the second leg after the remote guard and worker commit."""
        nonlocal failed
        if job == target['job_id'] and changes.get('rental_worker_id') and not failed:
            failed = True
            raise OSError('simulated interrupted target publication')
        return original(job, **changes)

    monkeypatch.setattr(queue.store, 'update', interrupted)
    worker_step(queue, identifier)
    assert failed and queue.store.read(identifier)['job_handover']['status'] == 'committed'
    recovered = dispatch_authorized(CloudQueue(queue.store), target)
    assert recovered['id'] == identifier
    assert queue.store.read(target['job_id'])['rental_worker_id'] == identifier
    assert calls == [] and len(renewals) == 1


def test_previous_segment_costs_stay_frozen_after_a_third_job(handover, monkeypatch):
    """Each completed job keeps its own cost cutoff and allowance on a shared physical lease."""
    queue, identifier, source, target, _, calls, _ = handover
    worker_step(queue, identifier)
    worker_step(queue, identifier)
    first = copy.deepcopy(queue.store.read(source['job_id'])['rental_allocation'])
    queue.store.update(target['job_id'], status='completed', final_collected=True)
    third = approval(queue, 30)
    queue.store.update(third['job_id'], approved_start=third, start_dispatch='waiting_capacity')
    # The fixture acknowledges only the first renewal; later calls retain their
    # own operation identity but still never touch a remote process.
    monkeypatch.setattr('backend.vast.vast_guard_migration.upgrade_guard', lambda *args, **kwargs: None)
    worker_step(queue, identifier)
    assert queue.store.read(identifier)['rental_segment']['id'] == third['id']
    assert queue.store.read(source['job_id'])['rental_allocation'] == first
    second = queue.store.read(target['job_id'])['rental_allocation']
    assert second['accounted_until'] == queue.store.read(identifier)['rental_segment']['accepted_at']
    assert dispatch_authorized(queue, target)['id'] == identifier
    assert len(queue.workers()) == 1 and calls == []


def test_guard_timeout_retries_same_operation_without_dispatch_or_fresh_paid_start(handover, monkeypatch):
    """A lost acknowledgement cannot reset the clock, publish a job or rent another GPU."""
    queue, identifier, _, target, _, calls, _ = handover
    seen = []

    def timeout(store, worker_id, previous, *, renewal):
        """Capture immutable renewal identity and simulate an uncertain SSH outcome."""
        seen.append(copy.deepcopy(renewal))
        raise VastError('Guard acknowledgement unavailable', 503)

    monkeypatch.setattr('backend.vast.vast_guard_migration.upgrade_guard', timeout)
    worker_step(queue, identifier)
    assert not queue.store.read(target['job_id']).get('lease_id')
    assert not queue.store.read(identifier).get('rental_segment')
    assert dispatch_authorized(queue, target)['execution_phase'] == 'waiting_handover'
    assert seen[0] == seen[1] and calls == []
    assert not queue.store.read(identifier, 'control.json')['cleanup']
    monkeypatch.setattr('backend.vast.vast_guard_migration.upgrade_guard', lambda *args, **kwargs: None)
    advance(CloudQueue(queue.store), identifier)
    assert worker_step(queue, identifier) == target['job_id']
    assert len(queue.workers()) == 1


@pytest.mark.parametrize('change', ['pause', 'end', 'stop_job', 'stop_rental', 'settings', 'input'])
def test_controls_during_remote_confirmation_prevent_successor_dispatch(handover, monkeypatch, change):
    """A remote renewal does not override a newer human decision."""
    queue, identifier, _, target, _, calls, _ = handover

    def changed(store, worker_id, previous, *, renewal):
        """Apply only isolated local controls while the simulated remote call is pending."""
        if change in ('pause', 'end'):
            queue.action(change)
        elif change == 'stop_job':
            store.control(target['job_id'], 'stop')
        elif change == 'stop_rental':
            store.control(identifier, 'stop')
        elif change == 'input':
            config = store.read(target['job_id'], 'input/optimize.json')
            config['backtest']['start_date'] = '2025-01-01'
            write_json(store.directory(target['job_id'])/'input/optimize.json', config)
        else:
            queue.update(gpu_preferences=dict(queue.read()['gpu_preferences'], budget=6))

    monkeypatch.setattr('backend.vast.vast_guard_migration.upgrade_guard', changed)
    worker_step(queue, identifier)
    assert not queue.store.read(target['job_id']).get('lease_id')
    assert not queue.store.read(identifier).get('rental_segment')
    assert queue.store.read(target['job_id'])['start_dispatch'] == 'blocked'
    assert queue.store.read(identifier, 'control.json')['cleanup']
    assert 'offer' not in calls and 'scheduler' not in calls


def test_two_workers_cannot_claim_same_queued_approval(handover):
    """Queue reservation serializes competing idle workers before any remote effect."""
    from backend.vast.vast_job_handover import reserve
    from backend.core.file_lock import advisory_file_lock
    queue, identifier, _, target, original, _, _ = handover
    other = 'f'*32
    worker = queue.store.read(identifier)
    other_source = 'c'*32
    row = queue.store.read(worker['job_authorization']['job_id'])
    queue.store.publish(dict(row, id=other_source, lease_id=other))
    scope = dict(worker['job_authorization'], job_id=other_source)
    queue.store.publish(dict(worker, id=other, active_job=None, job_authorization=scope),
                        intent=dict(original, id=other, job_authorization=scope))
    queue.store.update(identifier, active_job=None)

    def claim(worker_id):
        """Use the same cross-process queue transaction as production scheduling."""
        with advisory_file_lock(queue.root / '.queue-lock'):
            return reserve(queue, queue.store.read(worker_id), now=time.time())

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(claim, [identifier, other]))
    assert sum(results) == 1
    assert queue.store.read(target['job_id'])['handover_worker_id'] in (identifier, other)


def test_write_ahead_reservation_survives_missing_target_record_update(handover, monkeypatch):
    """The worker reservation alone excludes a fresh paid start after interruption."""
    from backend.vast.vast_job_handover import reserve
    from backend.core.file_lock import advisory_file_lock
    queue, identifier, _, target, _, calls, renewals = handover
    queue.store.update(identifier, active_job=None)
    with advisory_file_lock(queue.root/'.queue-lock'):
        assert reserve(queue, queue.store.read(identifier), now=time.time())
    # Simulate failure of the target write after the durable worker reservation.
    queue.store.update(target['job_id'], handover_worker_id=None, start_dispatch='waiting_capacity')
    assert dispatch_authorized(CloudQueue(queue.store), target)['id'] == identifier
    assert queue.store.read(target['job_id'])['rental_worker_id'] == identifier
    assert len(renewals) == 1 and calls == []


def test_remote_acknowledgement_does_not_hold_queue_lock(handover, monkeypatch):
    """A different thread can commit user controls while the remote guard is pending."""
    from threading import Event, Thread
    queue, identifier, _, target, _, _, _ = handover
    done, threads = Event(), []

    def confirm(*args, **kwargs):
        """Use a separate lock owner instead of relying on reentrant same-thread checks."""
        def user_update():
            """Commit an isolated queue marker and report completion."""
            queue.update(test_handover_observed=True)
            done.set()
        thread = Thread(target=user_update, daemon=True)
        threads.append(thread)
        thread.start()
        assert done.wait(2)

    monkeypatch.setattr('backend.vast.vast_guard_migration.upgrade_guard', confirm)
    try:
        worker_step(queue, identifier)
    finally:
        for thread in threads:
            thread.join(timeout=3)
    assert done.is_set() and not any(thread.is_alive() for thread in threads)
    assert queue.store.read(identifier)['rental_segment']['job_id'] == target['job_id']


@pytest.mark.parametrize('change', ['runtime', 'requirements', 'stopped', 'unapproved', 'not_collected'])
def test_ineligible_jobs_never_extend_or_reuse_rental(handover, change):
    """Only compatible explicitly approved inputs can own a fresh allowance."""
    queue, identifier, source, target, _, calls, renewals = handover
    if change == 'runtime':
        queue.store.update(target['job_id'], runtime='pb9')
    elif change == 'requirements':
        worker_intent = queue.store.read(identifier, 'intent.json')
        worker_intent['offer']['gpu_name'] = 'Different GPU'
        write_json(queue.store.directory(identifier)/'intent.json', worker_intent)
    elif change == 'stopped':
        queue.store.control(target['job_id'], 'stop')
    elif change == 'unapproved':
        queue.store.update(target['job_id'], approved_start=None)
    else:
        queue.store.update(source['job_id'], final_collected=False)
    worker_step(queue, identifier)
    assert renewals == [] and calls == []
    assert not queue.store.read(identifier).get('rental_segment')


def test_handover_uses_reviewed_single_run_limits(handover):
    """A reused GPU must receive the new five-hour allowance, including guard renewal."""
    queue, identifier, _, target, _, calls, renewals = handover
    target['rental_defaults'] = {'hours': target['hours'], 'budget': target['budget']}
    target.update(hours=5, budget=2)
    target['settings'].update(hours=5, budget=2)
    queue.store.update(target['job_id'], approved_start=target)
    assert worker_step(queue, identifier) is None
    allocation = queue.store.read(identifier)['rental_segment']
    assert allocation['budget_usd'] == 2
    assert allocation['deadline'] - allocation['accepted_at'] == 5 * 3600
    assert not calls and len(renewals) == 1
