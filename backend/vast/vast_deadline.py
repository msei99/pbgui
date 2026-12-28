"""Durable, acknowledged deadline changes for a shared Vast rental."""
from __future__ import annotations

import json
import math
import tempfile
import time
import uuid

from backend.core.file_lock import advisory_file_lock
from backend.vast.vast_jobs import job_id
from backend.vast.vast_provider import VastError

SERVICE = 'VastRunner'


def budget_deadline(intent: dict, budget: float) -> float:
    """Use the same reserve-aware budget bound for rental and Loop controls."""
    from backend.vast.vast_worker_capabilities import multi_day_guard
    seconds = (budget - intent['transfer_reserve_usd']) / intent['offer']['price_hour_usd'] * 3600
    if not math.isfinite(seconds):
        raise VastError('Budget produces an invalid rental deadline', 422)
    if not multi_day_guard(intent):
        seconds = min(86400, seconds)
    return intent['accepted_at'] + seconds


def maximum_deadline(intent: dict) -> float:
    """Retain budget bounds and the legacy ceiling for older worker images."""
    offer = intent['offer']
    if any(type(offer.get(key)) not in (int, float) or not math.isfinite(offer[key]) or offer[key] < 0
           for key in ('download_gb_usd', 'upload_gb_usd', 'price_hour_usd')) or offer['price_hour_usd'] <= 0:
        return intent['deadline']  # Legacy leases without price metadata cannot be extended.
    reserve = max(.05, 2 * intent.get('bundle_bytes', 0) / 1e9 * offer['download_gb_usd']
                  + 3 * offer['upload_gb_usd'] * max(1, intent.get('job_count', 1)))
    from backend.vast.vast_worker_capabilities import multi_day_guard
    seconds = max(0, intent['budget_usd'] - reserve) / offer['price_hour_usd'] * 3600
    if not math.isfinite(seconds):
        return intent['deadline']
    if not multi_day_guard(intent):
        seconds = min(86400, seconds)
    return intent['accepted_at'] + seconds


def effective_intent(store, identifier: str, intent: dict) -> dict:
    """Use only remotely confirmed adjustments; preserve immutable rental authorization."""
    state = store.read(identifier)
    segment = state.get('rental_segment')
    if segment is not None:
        from backend.vast.vast_queue import validated_job_authorization
        scope = validated_job_authorization(segment.get('job_authorization'))
        if (any(type(segment.get(key)) not in (int, float) or not math.isfinite(segment[key])
                for key in ('accepted_at', 'deadline', 'budget_usd', 'transfer_reserve_usd'))
                or not 0 < segment['accepted_at'] <= time.time() + 5
                or not .05 <= segment['transfer_reserve_usd'] <= segment['budget_usd']
                or segment.get('id') != scope['id'] or segment.get('job_id') != scope['job_id']
                or state.get('job_authorization') != scope
                or segment.get('budget_usd') != scope['budget']
                or not 0 < segment.get('deadline', 0) - segment.get('accepted_at', 0) <= scope['hours'] * 3600):
            raise VastError('Invalid confirmed per-job rental allowance', 422)
        intent = dict(intent, **{key: segment[key] for key in
            ('accepted_at', 'deadline', 'budget_usd', 'transfer_reserve_usd', 'bundle_bytes', 'job_count', 'job_authorization')})
    if not state.get('deadline_confirmed') and state.get('budget_confirmed') is None and state.get('transfer_reserve_confirmed') is None:
        return intent
    budget = state['budget_confirmed'] if state.get('budget_confirmed') is not None else intent['budget_usd']
    if type(budget) not in (int, float) or not math.isfinite(budget) or budget < .1:
        raise VastError('Invalid confirmed rental budget', 422)
    current = dict(intent, budget_usd=budget)
    confirmed = state.get('deadline_confirmed')
    deadline = current['deadline'] if not confirmed else confirmed.get('deadline')
    if type(deadline) not in (int, float) or not math.isfinite(deadline) or not current['accepted_at'] < deadline <= maximum_deadline(current):
        raise VastError('Invalid confirmed rental deadline', 422)
    available = current['budget_usd'] - (deadline - current['accepted_at']) / 3600 * current['offer']['price_hour_usd']
    reserve = state['transfer_reserve_confirmed'] if state.get('transfer_reserve_confirmed') is not None else current['transfer_reserve_usd']
    if type(reserve) not in (int, float) or not math.isfinite(reserve) or reserve < current['transfer_reserve_usd']:
        raise VastError('Invalid confirmed transfer reserve', 422)
    return dict(current, deadline=deadline, transfer_reserve_usd=min(reserve, available))


def request_deadline(queue, identifier: str, expected: float, minutes: int) -> dict:
    """Persist one bounded adjustment without silently applying or starting anything."""
    identifier = job_id(identifier)
    if (queue.store.read(identifier).get('job_handover') or {}).get('status') in {'reserved', 'renewing'}:
        raise VastError('A per-job GPU handover is awaiting confirmation', 409)
    if type(minutes) is not int or not 1 <= abs(minutes) <= 2**53 - 1:
        raise VastError('Choose a nonzero adjustment in whole minutes', 422)
    with advisory_file_lock(queue.root / '.queue-lock'), advisory_file_lock(queue.store.directory(identifier) / '.deadline-lock'):
        worker = queue.worker_for(identifier)
        if not worker or worker['id'] != identifier or worker.get('rental_state') != 'active':
            raise VastError('This rental is no longer active', 409)
        control = queue.store.read(identifier, 'control.json')
        if control.get('stop') or control.get('cleanup'):
            raise VastError('Rental cleanup has already been requested', 409)
        if worker.get('deadline_protocol') not in (1, 2, 3):
            raise VastError('This worker requires an updated deadline guard; its deadline cannot be changed', 409)
        if worker.get('deadline_request'):
            raise VastError('A deadline change is awaiting worker confirmation', 409)
        intent = effective_intent(queue.store, identifier, queue.store.read(identifier, 'intent.json'))
        current = intent['deadline']
        if expected != current:
            raise VastError('Deadline changed; refresh before adjusting again', 409)
        target = current + minutes * 60
        if min(current, target) < time.time() + 600:
            raise VastError('Keep at least 10 minutes for safe collection and cleanup', 409)
        rental_cost = (target - intent['accepted_at']) / 3600 * intent['offer']['price_hour_usd']
        if target > maximum_deadline(intent) or rental_cost + worker.get('transfer_reserved_used', 0) > intent['budget_usd']:
            raise VastError('Deadline exceeds the existing budget or this worker image\'s rental limit', 422)
        request = dict(id=uuid.uuid4().hex, expected=current, deadline=target, job_id=identifier)
        from backend.vast.vast_worker_capabilities import multi_day_guard
        if multi_day_guard(intent) and worker.get('deadline_protocol') == 3:
            # Renewals and previous budget changes can leave a lower remote maximum.
            request['max_deadline'] = maximum_deadline(intent)
        elif worker.get('deadline_protocol') == 1 or worker.get('deadline_guard_upgraded_at'):
            from backend.vast.vast_guard_migration import apply_migrated_deadline
            return apply_migrated_deadline(queue, identifier, intent, request)
        queue.store.update(identifier, deadline_request=request, deadline_error=None)
        return {'pending': True, 'deadline': current, 'requested_deadline': target}


def request_transfer_reserve(queue, identifier: str, expected: float, reserve: float) -> dict:
    """Move part of the unused GPU-time budget into acknowledged transfer allowance."""
    identifier = job_id(identifier)
    if (queue.store.read(identifier).get('job_handover') or {}).get('status') in {'reserved', 'renewing'}:
        raise VastError('A per-job GPU handover is awaiting confirmation', 409)
    if any(type(value) not in (int, float) or not math.isfinite(value) for value in (expected, reserve)) or not .05 <= reserve <= 100:
        raise VastError('Choose a valid transfer reserve', 422)
    with advisory_file_lock(queue.root / '.queue-lock'), advisory_file_lock(queue.store.directory(identifier) / '.deadline-lock'):
        worker = queue.worker_for(identifier)
        if not worker or worker['id'] != identifier or worker.get('rental_state') != 'active':
            raise VastError('This rental is no longer active', 409)
        if worker.get('deadline_protocol') not in (2, 3):
            raise VastError('This worker needs the updated budget-control guard before changing its transfer reserve', 409)
        control = queue.store.read(identifier, 'control.json')
        if control.get('stop') or control.get('cleanup'):
            raise VastError('Rental cleanup has already been requested', 409)
        if worker.get('deadline_request'):
            raise VastError('A deadline change is awaiting worker confirmation', 409)
        intent = effective_intent(queue.store, identifier, queue.store.read(identifier, 'intent.json'))
        if abs(expected - intent['transfer_reserve_usd']) > 1e-9:
            raise VastError('Transfer reserve changed; refresh before adjusting again', 409)
        if reserve < expected:
            raise VastError('Transfer reserve can only be increased for an active rental', 422)
        delta = reserve - expected
        if delta < 1e-9:
            return {'pending': False, 'transfer_reserve_usd': expected, 'deadline': intent['deadline']}
        rate = intent['offer']['price_hour_usd']
        minutes = math.ceil(delta / rate * 60)
        target = intent['deadline'] - minutes * 60
        if target < time.time() + 600:
            raise VastError('Transfer reserve would leave less than 10 minutes for safe collection and cleanup', 422)
        available = intent['budget_usd'] - (target - intent['accepted_at']) / 3600 * rate
        if reserve > available + 1e-9:
            raise VastError('Transfer reserve exceeds the existing budget', 422)
        request = dict(id=uuid.uuid4().hex, expected=intent['deadline'], deadline=target, job_id=identifier,
                       transfer_reserve_usd=reserve)
        queue.store.update(identifier, deadline_request=request, deadline_error=None)
        return {'pending': True, 'transfer_reserve_usd': reserve, 'deadline': intent['deadline'], 'requested_deadline': target}


def request_budget(queue, identifier: str, expected: float, budget: float) -> dict:
    """Change the budget target by proposing the corresponding safe deadline."""
    identifier = job_id(identifier)
    if (queue.store.read(identifier).get('job_handover') or {}).get('status') in {'reserved', 'renewing'}:
        raise VastError('A per-job GPU handover is awaiting confirmation', 409)
    if any(type(value) not in (int, float) or not math.isfinite(value) for value in (expected, budget)) or not .1 <= budget <= 100:
        raise VastError('Choose a valid budget target', 422)
    with advisory_file_lock(queue.root / '.queue-lock'), advisory_file_lock(queue.store.directory(identifier) / '.deadline-lock'):
        worker = queue.worker_for(identifier)
        if not worker or worker['id'] != identifier or worker.get('rental_state') != 'active':
            raise VastError('This rental is no longer active', 409)
        if worker.get('deadline_protocol') not in (2, 3):
            raise VastError('This worker needs the updated budget-control guard before changing its budget', 409)
        control = queue.store.read(identifier, 'control.json')
        if control.get('stop') or control.get('cleanup'):
            raise VastError('Rental cleanup has already been requested', 409)
        if worker.get('deadline_request'):
            raise VastError('A deadline change is awaiting worker confirmation', 409)
        intent = effective_intent(queue.store, identifier, queue.store.read(identifier, 'intent.json'))
        if abs(expected - intent['budget_usd']) > 1e-9:
            raise VastError('Budget changed; refresh before adjusting again', 409)
        used = worker.get('transfer_reserved_used', 0)
        if budget < max(intent['transfer_reserve_usd'], used):
            raise VastError('Budget must cover the transfer reserve already allocated to this rental', 422)
        target = budget_deadline(intent, budget)
        from backend.vast.vast_worker_capabilities import multi_day_guard, supports
        if (budget > expected and supports(intent.get('image', ''), 'multi_day')
                and not multi_day_guard(intent)
                and budget - intent['transfer_reserve_usd'] > 24 * intent['offer']['price_hour_usd'] + 1e-9):
            raise VastError('This rental was launched with a fixed 24-hour guard. Start a new multi-day rental to run longer.', 422)
        if target < time.time() + 600:
            raise VastError('Budget would leave less than 10 minutes for safe collection and cleanup', 422)
        request = dict(id=uuid.uuid4().hex, expected=intent['deadline'], deadline=target, job_id=identifier,
                       budget_usd=budget, max_deadline=target)
        queue.store.update(identifier, deadline_request=request, deadline_error=None)
        return {'pending': True, 'budget_usd': budget, 'deadline': intent['deadline'], 'requested_deadline': target}


def reconcile_deadline(store, identifier: str, client, row: dict, intent: dict) -> None:
    """Let the independent rental guard deliver and verify a persisted adjustment."""
    from backend.vast.vast_transfer import WorkerConnection
    directory = store.directory(identifier)
    # The existing worker controller owns SSH bootstrap. Never race key creation.
    if not (directory / 'known_hosts').is_file() or not (directory / 'ssh-key').is_file():
        return
    with advisory_file_lock(directory / '.deadline-lock'):
        state = store.read(identifier)
        request = state.get('deadline_request')
        if state.get('deadline_protocol') is not None and not request:
            return
        connection = WorkerConnection(store, identifier, row)
        guard = json.loads(connection.command('cat /work/pbgui/guard.json', timeout=10, max_output=8192))
        if guard.get('job_id') != identifier or guard.get('instance_id') != row['id']:
            raise VastError('Deadline guard identity mismatch', 422)
        protocol = guard.get('deadline_protocol')
        supported = protocol in (1, 2, 3)
        store.update(identifier, deadline_protocol=protocol if supported else 0)
        if not request:
            return
        if guard.get('request_id') == request['id'] and guard.get('deadline') == request['deadline']:
            changes = dict(deadline_confirmed=request, deadline=request['deadline'], deadline_request=None, deadline_error=None)
            if 'transfer_reserve_usd' in request:
                changes['transfer_reserve_confirmed'] = request['transfer_reserve_usd']
            if 'budget_usd' in request:
                changes['budget_confirmed'] = request['budget_usd']
            store.update(identifier, **changes)
            return
        control = store.read(identifier, 'control.json')
        if (not supported or control.get('stop') or control.get('cleanup')
                or min(intent['deadline'], request['deadline']) < time.time() + 300):
            store.update(identifier, deadline_request=None, deadline_error='Deadline change could not be confirmed before cleanup; the previous local deadline remains active.')
            return
        if guard.get('rejected_request_id') == request['id']:
            store.update(identifier, deadline_request=None, deadline_error='Worker rejected the deadline change; previous deadline retained.')
            return
        with tempfile.TemporaryFile() as source:
            source.write(json.dumps(request).encode()); source.seek(0)
            connection.command('umask 077; cat > /work/pbgui/deadline-request.tmp && mv /work/pbgui/deadline-request.tmp /work/pbgui/deadline-request.json',
                               stdin=source, timeout=10)
