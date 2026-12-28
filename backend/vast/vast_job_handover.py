"""Durable single-job GPU reuse with a fresh, acknowledged per-job allowance."""
from __future__ import annotations

import time

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log
from backend.vast.vast_credentials import VastCredentialStore
from backend.vast.vast_worker_capabilities import multi_day_guard
from backend.vast.vast_jobs import job_id, digest, TERMINAL
from backend.vast.vast_provider import VastClient, VastError, gpu_name_matches, number
from backend.vast.vast_queue import validated_job_authorization, check_job_rental_settings, offer_host_allowed, blocked_machine_ids

SERVICE = 'VastRunner'
PENDING = {'reserved', 'renewing'}


def _scope(queue, row):
    """Require current, exact consent and an unclaimed prepared input."""
    scope = validated_job_authorization(row['approved_start'])
    if (scope['job_id'] != row['id'] or row.get('rental_authorization_id') != scope['id']
            or row.get('status') != 'ready' or row.get('lease_id') or row.get('deleted_at')
            or any(queue.store.read(row['id'], 'control.json').get(k) for k in ('stop', 'cleanup'))):
        raise VastError('Next optimizer approval or input ownership changed', 409)
    check_job_rental_settings(queue, scope)
    return scope


def _eligible(queue, worker, row, intent):
    """Reuse only hardware satisfying the successor's exact reviewed requirements."""
    from backend.vast.vast_queue import worker_compatible_jobs, preflight_gpu_snapshots
    scope = _scope(queue, row)
    settings, offer = scope['settings'], intent['offer']
    if (row.get('offline_parent') or row.get('runtime', 'pb8') != worker.get('runtime', 'pb8') or row.get('loop_id')
            or row.get('handover_worker_id') or row.get('rental_worker_id')
            or (scope['hours'] > 24 and not multi_day_guard(intent))
            or not offer_host_allowed(offer, blocked_machine_ids(queue.read()))
            or not gpu_name_matches(offer.get('gpu_name', ''), settings['gpu_name'])
            or (number(offer.get('price_hour_usd')) or float('inf')) > settings['max_price']
            or (settings.get('verified_only') and offer.get('verified') is not True)):
        return False
    hardware = worker.get('hardware') or {}
    requirements = (('vram_gb', 'min_vram'), ('ram_gb', 'min_ram'),
                    ('cpu_cores', 'min_cpu'), ('tflops', 'min_tflops'),
                    ('disk_gb', 'disk_gb'), ('gpu_max_power_watts', 'min_power_watts'))
    if any((number(hardware.get(key, offer.get(key))) or 0) < settings.get(limit, 0)
           for key, limit in requirements):
        return False
    if (number(offer.get('reliability')) or 0) * 100 < settings.get('min_reliability_pct', 0):
        return False
    if (not row.get('auto_cpu_workers') and row.get('workers', 1) > worker.get('allocated_cpus', 0)):
        return False
    return bool(preflight_gpu_snapshots(queue.store, worker_compatible_jobs(
        queue.store, [row], image=intent['image'], revision=intent['pb8_revision']), reject=True))


def reserve(queue, worker, *, now):
    """Under Queue ownership, reserve a successor before the idle cleanup decision."""
    plan = worker.get('job_handover') or {}
    if plan.get('status') in PENDING:
        return True
    if (worker.get('rental_state') != 'active' or worker.get('provider_status') == 'offline' or worker.get('loop_id')
            or not worker.get('job_authorization') or worker.get('deadline_request')
            or now >= worker.get('deadline', 0) - 600
            or any(queue.store.read(worker['id'], 'control.json').get(k) for k in ('stop', 'cleanup'))):
        return False
    source = queue.store.read(job_id(worker['job_authorization']['job_id']))
    if (source.get('status') != 'completed' or not source.get('final_collected')
            or source.get('lease_id') != worker['id']):
        return False
    from backend.vast.vast_deadline import effective_intent
    from backend.vast.vast_single_job import pending_authorized
    intent = effective_intent(queue.store, worker['id'], queue.store.read(worker['id'], 'intent.json'))
    for row in pending_authorized(queue):
        try:
            if not _eligible(queue, worker, row, intent):
                continue
        except (VastError, KeyError, TypeError, ValueError) as exc:
            _log(SERVICE, 'GPU handover candidate cannot be reused', level='WARNING',
                 meta={'error_type': type(exc).__name__})
            continue
        scope = row['approved_start']
        if reserved_worker(queue, scope) is not None:
            continue
        # Publish the source reservation first. Dispatch also checks this record,
        # so a crash before the target write cannot admit another paid rental.
        plan = {'id': scope['id'], 'status': 'reserved', 'source_id': source['id'],
                'job_id': row['id'], 'scope': scope, 'reserved_at': now,
                'input_digest': digest(queue.store.directory(row['id']) / 'input/manifest.json'),
                'config_digest': digest(queue.store.directory(row['id']) / 'input/optimize.json'),
                'intent_digest': digest(queue.store.directory(row['id']) / 'intent.json'),
                'identity': {key: row.get(key) for key in
                    ('config_name', 'runtime', 'iterations', 'workers', 'auto_cpu_workers', 'use_adg')}}
        with advisory_file_lock(queue.root / '.lock'):
            queue.store.update(worker['id'], job_handover=plan, idle_since=None)
        queue.store.update(row['id'], handover_worker_id=worker['id'],
                           start_dispatch='waiting_handover', start_error=None)
        return True
    return False


def reserved_worker(queue, scope):
    """Recover either side of the write-ahead reservation without creating a rental."""
    for worker in queue.workers():
        plan = worker.get('job_handover') or {}
        if plan.get('status') in PENDING | {'committed'} and plan.get('id') == scope['id']:
            if plan.get('scope') != scope or plan.get('job_id') != scope['job_id']:
                raise VastError('GPU handover belongs to another approval', 409)
            return worker
    return None


def find_or_reserve(queue, scope):
    """Prefer an already completed compatible worker even when a rental slot is free."""
    with advisory_file_lock(queue.root / '.queue-lock'):
        existing = reserved_worker(queue, scope)
        if existing:
            return existing
        for worker in queue.workers():
            previous = worker.get('job_authorization') or {}
            if not previous.get('job_id'):
                continue
            source = queue.store.read(job_id(previous['job_id']))
            if source.get('status') != 'completed' or not source.get('final_collected'):
                continue
            if worker.get('active_job') == source['id']:
                worker = queue.store.update(worker['id'], active_job=None)
            reserve(queue, worker, now=time.time())
        return reserved_worker(queue, scope)


def _validate(queue, identifier, plan):
    """Revalidate controls, consent and frozen bytes at every paid-effect boundary."""
    worker = queue.store.read(identifier)
    row = queue.store.read(job_id(plan['job_id']))
    source = queue.store.read(job_id(plan['source_id']))
    scope = _scope(queue, row)
    if (worker.get('job_handover') != plan or scope != plan['scope']
            or worker.get('rental_state') != 'active' or worker.get('active_job')
            or worker.get('deadline_request') or source.get('status') != 'completed'
            or not source.get('final_collected')
            or any(queue.store.read(identifier, 'control.json').get(k) for k in ('stop', 'cleanup'))
            or digest(queue.store.directory(row['id']) / 'input/manifest.json') != plan['input_digest']
            or digest(queue.store.directory(row['id']) / 'input/optimize.json') != plan['config_digest']
            or digest(queue.store.directory(row['id']) / 'intent.json') != plan['intent_digest']
            or any(row.get(key) != value for key, value in plan['identity'].items())):
        raise VastError('GPU handover was cancelled or its frozen input changed', 409)
    return worker, row, scope


def _allocation(intent, scope, row, *, now):
    """The new job receives its own full reserve-aware allowance, not the old remainder."""
    rate = intent['offer']['price_hour_usd']
    reserve = max(.05, 2 * row.get('input_bytes', 0) / 1e9 * intent['offer']['download_gb_usd']
                  + 3 * intent['offer']['upload_gb_usd'])
    duration = min(scope['hours'] * 3600, (scope['budget'] - reserve) / rate * 3600)
    if duration < 900 or (duration > 86400 and not multi_day_guard(intent)):
        raise VastError('The approved budget cannot safely renew this GPU for the next job', 422)
    return {'id': scope['id'], 'job_id': row['id'], 'accepted_at': now, 'deadline': now + duration,
            'budget_usd': scope['budget'], 'transfer_reserve_usd': max(reserve, scope['budget'] - duration / 3600 * rate),
            'bundle_bytes': row.get('input_bytes', 0), 'job_count': 1, 'job_authorization': scope}


def advance(queue, identifier):
    """Confirm the independent guard outside Queue locks, then commit the same lease once."""
    from backend.vast.vast_deadline import effective_intent
    from backend.vast.vast_guard_migration import upgrade_guard
    from backend.vast.vast_pool import rental_reservations
    from backend.vast.vast_queue import preflight_local_metadata, preflight_gpu_snapshots
    identifier = job_id(identifier)
    store = queue.store
    with advisory_file_lock(store.directory(identifier) / '.job-handover-lock'):
        worker = store.read(identifier)
        plan = worker.get('job_handover') or {}
        if plan.get('status') not in PENDING:
            return
        if worker.get('rental_state') == 'deletion_verified':
            with advisory_file_lock(queue.root / '.queue-lock'):
                store.update(identifier, job_handover=dict(plan, status='released'))
                target = store.read(job_id(plan['job_id']))
                if target.get('rental_authorization_id') == plan['id']:
                    store.update(target['id'], handover_worker_id=None, start_dispatch='waiting_capacity')
            return
        try:
            with advisory_file_lock(queue.root / '.queue-lock'):
                worker, row, scope = _validate(queue, identifier, plan)
                intent = effective_intent(store, identifier, store.read(identifier, 'intent.json'))
            # All slow input/account checks release queue ownership and retain a
            # durable reservation. User Stop/Pause/End remains available.
            preflight_local_metadata(store, [row])
            preflight_gpu_snapshots(store, [row], reject=True)
            secrets = VastCredentialStore(queue.root).secrets()
            if secrets['generation'] != scope['credential_generation']:
                raise VastError('Vast account changed before GPU handover', 409)
            if 'allocation' not in plan:
                balance = VastClient(secrets['api_key']).account()['balance_usd']
                committed = sum(r.get('budget_usd', 0) for r in rental_reservations(store) if r['id'] != identifier)
                if balance is None or balance < scope['budget'] + committed:
                    raise VastError('Insufficient account credit for the next approved job', 409)
                allocation = _allocation(intent, scope, row, now=time.time())
                with advisory_file_lock(queue.root / '.queue-lock'):
                    _validate(queue, identifier, plan)
                    plan = dict(plan, status='renewing', allocation=allocation)
                    store.update(identifier, job_handover=plan)
            with advisory_file_lock(store.directory(identifier) / '.deadline-lock'):
                _validate(queue, identifier, plan)
                upgrade_guard(store, identifier, intent, renewal=plan['allocation'])
            with advisory_file_lock(queue.root / '.queue-lock'):
                worker, row, scope = _validate(queue, identifier, plan)
                allocation = plan['allocation']
                if allocation['deadline'] - time.time() < 600:
                    raise VastError('Confirmed handover allowance expired before dispatch', 409)
                source = store.read(plan['source_id'])
                previous = source.get('rental_allocation') or ({key: intent[key] for key in
                    ('accepted_at', 'deadline', 'budget_usd', 'transfer_reserve_usd')} | {
                        'id': worker['job_authorization']['id'], 'job_id': source['id']})
                if not previous.get('accounted_until'):
                    store.update(source['id'], rental_allocation=previous | {
                            'accounted_until': allocation['accepted_at'],
                            'reserved_transfer_used_usd': worker.get('transfer_reserved_used', 0)})
                # One atomic worker-state transition is the commit point. Source
                # rental intent/identity and physical instance never change.
                store.update(identifier, rental_segment=allocation, job_authorization=scope,
                             job_handover=dict(plan, status='committed'), deadline=allocation['deadline'],
                             budget_usd=allocation['budget_usd'], transfer_reserved_used=0,
                             queue_pause_generation=scope.get('queue_pause_generation', 0), idle_since=None,
                             deadline_confirmed=None, budget_confirmed=None, transfer_reserve_confirmed=None)
                store.update(row['id'], rental_worker_id=identifier, handover_worker_id=None,
                             rental_allocation=allocation, start_dispatch='accepted', start_error=None)
        except Exception as exc:
            _log(SERVICE, 'GPU handover deferred', level='WARNING', meta={'error_type': type(exc).__name__})
            with advisory_file_lock(queue.root / '.queue-lock'):
                current = store.read(identifier)
                if (current.get('job_handover') or {}).get('id') != plan.get('id'):
                    return
                if (current.get('job_handover') or {}).get('status') == 'committed':
                    return  # The atomic commit is authoritative after an interrupted target write.
                message = str(exc) if isinstance(exc, VastError) else 'GPU handover could not be confirmed; retry pending'
                # An uncertain remote acknowledgement keeps the same reservation;
                # retries use the same absolute deadline and renewal identity.
                fatal = isinstance(exc, VastError) and exc.status in (409, 422)
                expired = (time.time() >= plan['reserved_at'] + 300
                           or 'intent' in locals() and time.time() >= intent['deadline'] - 300)
                if (fatal or expired) and not current.get('active_job'):
                    store.control(identifier, 'cleanup')
                target = store.read(plan['job_id'])
                if fatal:
                    store.update(identifier, job_handover=dict(plan, status='cancelled', error=message))
                elif expired:
                    store.update(identifier, job_handover=dict(plan, status='releasing', error=message))
                if target.get('rental_authorization_id') == plan['id']:
                    store.update(plan['job_id'], start_error=message,
                                 **({'start_dispatch': 'blocked', 'handover_worker_id': None} if fatal else {}))
