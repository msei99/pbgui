"""Human-reviewed manual starts of one frozen optimizer, without an AI provider."""
from __future__ import annotations

import hashlib
import json
import time
from uuid import uuid4

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log
from backend.optimize.optimize_convergence import DEFAULTS, validate_config
from backend.core.secure_files import ensure_private_directory, read_regular_file_nofollow
from backend.vast.vast_credentials import VastCredentialStore
from backend.vast.vast_jobs import config_name, job_id, write_json
from backend.vast.vast_provider import VastError
from backend.vast.vast_queue import queue_pause_generation, single_job_worker_id

SERVICE = 'Vast'
REVIEW_TTL = 15 * 60
RETENTION = 24 * 60 * 60
MAX_REVIEWS = 512


def pending_authorized(queue) -> list[dict]:
    """Discover explicitly approved, unfinished starts after process/API restarts."""
    return sorted((row for row in queue.store.list()
                   if row.get('approved_start') and row.get('start_dispatch') in
                   {'waiting_capacity', 'waiting_offer', 'waiting_handover', 'starting'} and row.get('status') in {'ready', 'cancelled'}
                   and not row.get('lease_id') and not row.get('deleted_at')),
                  key=lambda row: (row.get('created_at', 0), row['id']))


def _waiting_worker(scope: dict, phase: str) -> dict:
    """Return an explicit unpaid acknowledgement, without publishing a fake rental."""
    return {'id': single_job_worker_id(scope['id']), 'status': 'ready',
            'rental_state': 'none', 'execution_phase': phase}


def submit_authorized(queue, scope: dict) -> dict:
    """Durably accept one paid-job approval and arrange its bounded automatic start."""
    from backend.vast.vast_queue import validated_job_authorization, check_job_rental_settings
    from backend.vast.vast_pool import launch_pool
    scope = validated_job_authorization(scope)
    with advisory_file_lock(queue.root / ('.authorized-start-' + scope['id'])):
        with advisory_file_lock(queue.root / '.queue-lock'):
            row = queue.store.read(scope['job_id'])
            if row.get('approved_start') is not None:
                if row['approved_start'] != scope:
                    raise VastError('Optimizer already belongs to another approved start', 409)
            else:
                check_job_rental_settings(queue, scope)
                control = queue.store.read(row['id'], 'control.json')
                if (row.get('status') != 'ready' or row.get('lease_id') or control.get('stop')
                        or control.get('cleanup') or row.get('rental_authorization_id') != scope['id']):
                    raise VastError('Approved optimizer is no longer ready to queue', 409)
                # The existing detached scheduler owns retry/recovery. A launch
                # failure must not publish a successfully accepted waiting job.
                try:
                    launch_pool(queue)
                except VastError as exc:
                    queue.store.update(row['id'], start_dispatch='blocked', start_error=str(exc))
                    raise
                queue.store.update(row['id'], approved_start=scope,
                                   start_dispatch='waiting_capacity', start_error=None)
        return dispatch_authorized(queue, scope)


def dispatch_authorized(queue, scope: dict) -> dict:
    """Try one exact approval; capacity/offer waits remain durable and unpaid."""
    from backend.vast.vast_queue import check_job_rental_settings, validated_job_authorization
    from backend.vast.vast_pool import (select_offer, rental_limit, rental_reservations,
                           RentalCapacityUnavailable, RentalOfferUnavailable)
    scope = validated_job_authorization(scope)
    store = queue.store
    with advisory_file_lock(queue.root / ('.authorized-start-' + scope['id'])):
        row = store.read(scope['job_id'])
        from backend.vast.vast_job_handover import find_or_reserve, advance
        reserved = find_or_reserve(queue, scope)
        if reserved:
            if (reserved.get('job_handover') or {}).get('status') != 'committed':
                store.update(row['id'], handover_worker_id=reserved['id'], start_dispatch='waiting_handover')
                advance(queue, reserved['id'])
                reserved = store.read(reserved['id'])
            if (reserved.get('job_handover') or {}).get('status') == 'committed':
                store.update(row['id'], rental_worker_id=reserved['id'], handover_worker_id=None,
                             rental_allocation=reserved['rental_segment'], start_dispatch='accepted', start_error=None)
                return reserved
            if (reserved.get('job_handover') or {}).get('status') == 'cancelled':
                return _waiting_worker(scope, 'blocked')
            return dict(reserved, execution_phase='waiting_handover')
        if row.get('handover_worker_id'):
            previous = store.read(job_id(row['handover_worker_id']))
            if previous.get('rental_state') != 'deletion_verified':
                return dict(previous, execution_phase='waiting_handover')
            store.update(row['id'], handover_worker_id=None, start_dispatch='waiting_capacity')
        worker_id = job_id(row.get('rental_worker_id') or single_job_worker_id(scope['id']))
        if (store.root / 'jobs' / worker_id).exists():
            worker = store.read(worker_id)
            from backend.vast.vast_deadline import effective_intent
            intent = effective_intent(store, worker_id, store.read(worker_id, 'intent.json'))
            if (row.get('status') in {'completed', 'failed', 'cancelled'}
                    and (row.get('rental_allocation') or {}).get('id') == scope['id']):
                return worker  # An older segment remains accepted after later jobs reuse this lease.
            if intent.get('job_authorization') != scope:
                raise VastError('Worker belongs to another approved optimizer', 409)
            if worker['rental_state'] != 'none' or intent.get('accepted_at') is not None:
                if worker['rental_state'] == 'none':
                    worker = store.start(worker_id, intent['offer'], scope['hours'], scope['budget'])
                store.update(row['id'], start_dispatch='accepted', start_error=None)
                return worker
        if row.get('start_dispatch') == 'blocked':
            return _waiting_worker(scope, 'blocked')
        try:
            with advisory_file_lock(queue.root / '.queue-lock'):
                check_job_rental_settings(queue, scope)
                control = store.read(row['id'], 'control.json')
                if (row.get('approved_start') != scope or row.get('status') != 'ready'
                        or row.get('lease_id') or row.get('rental_authorization_id') != scope['id']
                        or row.get('deleted_at') or control.get('stop') or control.get('cleanup')):
                    raise VastError('Approved optimizer was stopped or changed before rental', 409)
                if len(rental_reservations(store)) >= rental_limit(queue.read(), scope):
                    raise RentalCapacityUnavailable('Waiting for a free GPU rental slot and verified cleanup', 409)
            # No provider lookup while all paid slots are occupied.
            offer = select_offer(queue, scope['settings'], job_authorization=scope)
            worker = queue.start(offer, scope['hours'], scope['budget'], 0, job_authorization=scope)
        except Exception as exc:
            message = str(exc) if isinstance(exc, VastError) else 'Approved optimizer start failed; inspect the job before a new approval'
            if isinstance(exc, RentalCapacityUnavailable):
                phase = 'waiting_capacity'
            elif isinstance(exc, RentalOfferUnavailable) or isinstance(exc, VastError) and exc.status in (429, 502, 503, 504):
                phase = 'waiting_offer'
            else:
                phase = 'blocked'
            # An accepted/uncertain worker remains authoritative even if local
            # service startup failed; it must never be labelled as unpaid waiting.
            if (store.root / 'jobs' / worker_id).exists():
                worker = store.read(worker_id)
                intent = store.read(worker_id, 'intent.json')
                if worker['rental_state'] != 'none' or intent.get('accepted_at') is not None:
                    store.update(row['id'], start_dispatch='accepted', start_error=message)
                    return worker
            store.update(row['id'], start_dispatch=phase, start_error=message)
            if phase == 'blocked':
                _log(SERVICE, 'Approved optimizer start blocked: ' + message, level='WARNING')
            return _waiting_worker(scope, phase)
        if worker['id'] != single_job_worker_id(scope['id']):
            waiting = worker.get('execution_phase') == 'waiting_handover'
            store.update(row['id'], handover_worker_id=worker['id'] if waiting else None,
                         rental_worker_id=None if waiting else worker['id'],
                         start_dispatch='waiting_handover' if waiting else 'accepted', start_error=None)
        else:
            store.update(row['id'], start_dispatch='accepted', start_error=None)
        return worker


def resume_authorized(queue) -> dict | None:
    """Use the existing persistent scheduler without enabling global Auto rent."""
    from backend.vast.vast_queue import validated_job_authorization
    for row in pending_authorized(queue):
        try:
            scope = validated_job_authorization(row['approved_start'])
            if scope['job_id'] != row['id']:
                raise VastError('Approved start belongs to another optimizer', 409)
        except VastError as exc:
            queue.store.update(row['id'], start_dispatch='blocked', start_error=str(exc))
            _log(SERVICE, 'Persisted optimizer approval is invalid', level='WARNING')
            continue
        result = dispatch_authorized(queue, scope)
        if result['rental_state'] != 'none' and result.get('execution_phase') != 'waiting_handover':
            return result
    return None


def execution_status(queue, row: dict, *, by_id: dict | None = None) -> dict:
    """Join job and its exact rental; a child's rental_state alone is not evidence."""
    worker = None
    identifier = row.get('lease_id') or row.get('rental_worker_id') or row.get('handover_worker_id')
    if not identifier and row.get('rental_authorization_id'):
        identifier = single_job_worker_id(row['rental_authorization_id'])
    if identifier:
        if by_id is not None:
            worker = by_id.get(identifier)
        elif (queue.root / 'jobs' / identifier).exists():
            worker = queue.store.read(identifier)
    elif row.get('rental_state') not in (None, 'none'):
        worker = row  # Legacy standalone jobs own their rental directly.
    phase = row.get('status')
    if phase == 'ready':
        phase = ('waiting_handover' if row.get('start_dispatch') == 'waiting_handover' else
                 'provisioning' if worker and worker.get('rental_state') not in ('none', 'deletion_verified')
                 else row.get('start_dispatch') or 'queued')
        if phase in {'starting', 'accepted'}:
            phase = ('provisioning' if worker and worker.get('rental_state') not in ('none', 'deletion_verified')
                     else 'blocked')
        elif phase == 'queued' and row.get('rental_authorization_id') and not row.get('approved_start'):
            phase = 'approval_required'
    elif phase == 'running':
        phase = 'optimizing'
    offline = bool(worker and worker.get('provider_status') == 'offline'
                   and worker.get('rental_state') == 'active' and worker.get('active_job') == row['id']
                   and phase in ('optimizing', 'uploading', 'provisioning'))
    return {'execution_phase': 'offline' if offline else phase,
            'optimizer_running': row.get('status') == 'running' and not offline,
            'worker_id': worker['id'] if worker else None,
            'worker_status': worker.get('status') if worker else None,
            'worker_rental_state': worker.get('rental_state') if worker else 'none',
            'start_error': row.get('start_error') or (worker.get('error') if worker else None)}


def _digest(value: dict) -> str:
    """Fingerprint public review data and private frozen input without exposing paths."""
    try:
        return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False, separators=(',', ':')).encode()).hexdigest()
    except (TypeError, ValueError):
        raise VastError('Prepared optimizer input or review data is invalid', 409) from None


def _owner(user_id: str) -> str:
    """Bind consent to the authenticated user, never a browser session credential."""
    if not isinstance(user_id, str) or not user_id:
        raise VastError('Sign in before reviewing an optimizer start', 401)
    return hashlib.sha256(user_id.encode()).hexdigest()


def _review_digest(review: dict) -> str:
    """Keep reviewed input immutable while execution status advances durably."""
    return _digest({key: review[key] for key in
                    ('id', 'owner', 'snapshot', 'previous_authorization', 'created_at', 'expires_at')})


def _review_root(queue):
    """Keep bounded durable reviews in private native cloud state."""
    return ensure_private_directory(queue.root / 'single-job-reviews')


def _read_review(queue, review_id: str) -> dict:
    """Read one generated review ID without following filesystem links."""
    root = _review_root(queue)
    path = root / (job_id(review_id) + '.json')
    if not path.exists():
        raise VastError('Start review expired; review this job again', 409)
    try:
        raw = read_regular_file_nofollow(path, root)
        if len(raw) > 65536:
            raise ValueError('review too large')
        value = json.loads(raw)
        if (not isinstance(value, dict) or value.get('id') != review_id
                or value.get('status') not in {'pending', 'starting', 'started', 'failed'}
                or value.get('payload_digest') != _review_digest(value)):
            raise ValueError('invalid review')
        return value
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as exc:
        _log(SERVICE, 'Manual start review could not be read', level='WARNING', meta={'error_type': type(exc).__name__})
        raise VastError('Start review is unreadable; no new rental authorized', 409) from None


def _snapshot(queue, identifier: str, *, replacement_lease: str | None = None,
              replacement_parent: str | None = None) -> tuple[dict, str | None]:
    """Check a ready, unleased ordinary input and bind its spending/control state."""
    from api.vast import rental_preferences_for
    from backend.optimize.optimize_convergence import cloud_preferences
    store = queue.store
    row = store.read(identifier)
    control = store.read(identifier, 'control.json')
    replacing = replacement_lease is not None
    if replacing:
        if (row.get('lease_id') != job_id(replacement_lease)
                or row.get('started_at') or row.get('exact_completed', 0) or row.get('gpu_candidates', 0)
                or row.get('final_collected') or row.get('result_path') or row.get('downloaded_bytes', 0)):
            raise VastError('Replacement input is no longer unstarted or owned by this rental', 409)
    if (row.get('kind') in {'worker', 'calibration'} or row.get('loop_id')
            or (row.get('status') not in {'provisioning', 'uploading'} if replacing else row.get('status') != 'ready')
            or (not replacing and row.get('lease_id'))
            or row.get('rental_state') != 'none' or control.get('stop') or control.get('cleanup')):
        raise VastError('Select a ready, unstarted normal cloud optimizer job', 409)
    for worker in queue.workers():
        if worker['id'] != replacement_lease and (worker.get('job_authorization') or {}).get('job_id') == identifier:
            raise VastError('This job already has a GPU rental; check its rental card', 409)
    state = queue.read()
    if not state.get('gpu_preferences'):
        raise VastError('Save GPU requirements and rental limits in Settings first', 422)
    try:
        settings = rental_preferences_for(row.get('runtime', 'pb8')).model_validate({**rental_preferences_for(row.get('runtime', 'pb8')).stored(state),
            **cloud_preferences(state, row.get('runtime', 'pb8'))}).model_dump()
        convergence = validate_config(row.get('convergence_config') or {key: settings[key] for key in DEFAULTS})
    except ValueError:
        raise VastError('Saved GPU requirements or convergence settings are invalid', 422) from None
    credentials = VastCredentialStore(queue.root).metadata()
    if not credentials['configured']:
        raise VastError('Connect Vast.ai before starting this job', 409)
    config = store.read(identifier, 'input/optimize.json')
    intent = store.read(identifier, 'intent.json')
    name = config_name(row.get('config_name'))
    if row.get('iterations') != (config.get('optimize') or {}).get('iters'):
        raise VastError('Frozen optimizer iterations differ from the job record; prepare this job again', 409)
    previous = row.get('rental_authorization_id')
    if previous is not None:
        job_id(previous)
    backtest = config.get('backtest') or {}
    identity = {key: row.get(key) for key in ('id', 'config_name', 'iterations', 'workers', 'auto_cpu_workers', 'use_adg')}
    if row.get('auto_cpu_workers'):
        # Runtime quota discovery is derived allocation, not an input edit.
        identity['workers'] = (config.get('optimize') or {}).get('n_cpus')
    inherited = {}
    parent = replacement_lease or replacement_parent
    if parent:
        scope = store.read(job_id(parent)).get('job_authorization') or {}
        if 'rental_defaults' in scope:
            from backend.vast.vast_queue import check_job_rental_settings
            if scope.get('job_id') != identifier:
                raise VastError('Replacement limits belong to another optimizer', 409)
            check_job_rental_settings(queue, scope)
            settings = scope['settings']
            inherited['rental_defaults'] = scope['rental_defaults']
    return {**inherited, 'job_id': identifier, 'name': name, 'iterations': row['iterations'],
            'exchanges': backtest.get('exchanges') or [], 'start_date': backtest.get('start_date'),
            'end_date': backtest.get('end_date'), 'settings': settings, 'convergence': convergence,
            'credential_generation': credentials['generation'],
            'queue_pause_generation': queue_pause_generation(state),
            'input_digest': _digest({'identity': identity, 'config': config, 'intent': intent})}, previous


def _public(review: dict) -> dict:
    """Expose only the concrete job and costs needed for the human decision."""
    snapshot = review['snapshot']
    settings = snapshot['settings']
    return {key: snapshot[key] for key in ('job_id', 'name', 'iterations', 'exchanges', 'start_date', 'end_date', 'convergence')} | {
        'review_id': review['id'], 'payload_digest': review['payload_digest'],
        'gpu_name': settings['gpu_name'], 'max_price_per_hour': settings['max_price'],
        'hours': settings['hours'], 'budget': settings['budget'], 'expires_at': review['expires_at']}


def prepare_replacement(queue, worker: dict) -> dict:
    """Freeze one replacement start at the explicit Replace action, before stopping."""
    from backend.vast.vast_queue import check_job_rental_settings, validated_job_authorization
    scope = validated_job_authorization(worker['job_authorization'])
    from backend.vast.vast_deadline import effective_intent
    if effective_intent(queue.store, worker['id'], queue.store.read(worker['id'], 'intent.json')).get('job_authorization') != scope:
        raise VastError('Single-job rental authorization changed', 409)
    check_job_rental_settings(queue, scope)
    identifier = worker.get('active_job')
    if identifier != scope['job_id']:
        raise VastError('The selected rental no longer owns its reviewed optimizer', 409)
    row = queue.store.read(identifier)
    if row.get('lease_id') != worker['id'] or row.get('rental_authorization_id') != scope['id']:
        raise VastError('The optimizer belongs to another rental or approval', 409)
    if (row.get('started_at') or row.get('final_collected') or row.get('result_path')
            or row.get('exact_completed', 0) or row.get('gpu_candidates', 0) or row.get('downloaded_bytes', 0)):
        raise VastError('This optimizer already started. Stop and collect its results, then explicitly requeue a fresh run.', 409)
    previous = worker.get('single_job_replacement')
    if previous and previous.get('status') == 'pending':
        return previous
    review = preview(queue, identifier, 'gpu-replacement:' + worker['id'], replacement_lease=worker['id'])
    return {'status': 'pending', 'job_id': identifier, 'review_id': review['review_id'],
            'payload_digest': review['payload_digest'], 'retry_at': 0}


def resume_replacements(queue) -> dict | None:
    """Consume exactly the frozen replacement review after verified old-lease cleanup."""
    for worker in queue.workers(active_only=False):
        plan = worker.get('single_job_replacement') or {}
        if (plan.get('status') != 'pending' or worker.get('rental_state') != 'deletion_verified'
                or plan.get('retry_at', 0) > time.time()):
            continue
        with advisory_file_lock(queue.root / ('.single-replacement-' + worker['id'])):
            fresh = queue.store.read(worker['id'])
            if fresh.get('single_job_replacement') != plan:
                continue
            target = None
            try:
                scope = fresh.get('job_authorization') or {}
                if plan.get('job_id') != scope.get('job_id'):
                    raise VastError('Replacement job authorization changed', 409)
                target = queue.store.read(job_id(plan['job_id']))
                if target.get('lease_id') == worker['id']:
                    if fresh.get('active_job'):
                        continue  # The native reconciler still owns the reset.
                    raise VastError('Replacement input was not reset; progress was preserved. Requeue explicitly.', 422)
                result = start(queue, target['id'], 'gpu-replacement:' + worker['id'],
                               plan['review_id'], plan['payload_digest'], replacement_parent=worker['id'])
            except VastError as exc:
                permanent = exc.status in (400, 401, 403, 404, 422) or 'changed' in str(exc).lower() or 'expired' in str(exc).lower()
                plan = dict(plan, status='blocked' if permanent else 'pending', error=str(exc), retry_at=time.time() + 30)
                queue.store.update(worker['id'], single_job_replacement=plan)
                if target:
                    queue.store.update(target['id'], error='GPU replacement: ' + str(exc))
                _log(SERVICE, 'Single-job GPU replacement deferred: ' + str(exc), level='WARNING')
                continue
            queue.store.update(worker['id'], single_job_replacement=dict(plan, status='started', worker_id=result['id'], error=None))
            return result
    return None


def preview(queue, identifier: str, user_id: str, *, replacement_lease: str | None = None) -> dict:
    """Prepare a bounded owner-bound review; never rent, dispatch or rebind input."""
    identifier, owner = job_id(identifier), _owner(user_id)
    with advisory_file_lock(queue.root / '.queue-lock'):
        snapshot, previous = _snapshot(queue, identifier, replacement_lease=replacement_lease)
        with advisory_file_lock(queue.root / '.single-job-reviews-lock'):
            root = _review_root(queue)
            retained = []
            now = time.time()
            for path in root.glob('*.json'):
                review = _read_review(queue, path.stem)
                expiry = review['expires_at'] if review['status'] == 'pending' else review['updated_at'] + RETENTION
                if now >= expiry:
                    path.unlink()
                else:
                    retained.append(review)
            for review in retained:
                if (review['owner'] == owner and review['status'] == 'pending'
                        and review['snapshot'] == snapshot and review['previous_authorization'] == previous):
                    return _public(review)
            if len(retained) >= MAX_REVIEWS:
                raise VastError('Manual start review capacity reached; try again after old reviews expire', 429)
            expiry = now + REVIEW_TTL
            if replacement_lease:
                # Cleanup and offer availability can outlast an interactive review.
                # Consent remains frozen; Pause/End/settings changes still cancel it.
                deadline = queue.store.read(replacement_lease, 'intent.json').get('deadline', now)
                expiry = max(now + 3600, min(now + RETENTION, deadline + REVIEW_TTL))
            review = {'id': uuid4().hex, 'owner': owner, 'snapshot': snapshot,
                      'previous_authorization': previous, 'status': 'pending',
                      'created_at': now, 'updated_at': now, 'expires_at': expiry}
            review['payload_digest'] = _review_digest(review)
            write_json(root / (review['id'] + '.json'), review)
            return _public(review)


def start(queue, identifier: str, user_id: str, review_id: str, payload_digest: str,
          *, replacement_parent: str | None = None) -> dict:
    """Bind the selected frozen input to one durable rental identity after confirmation."""
    from backend.vast.vast_pool import select_offer
    identifier, review_id, owner = job_id(identifier), job_id(review_id), _owner(user_id)
    store = queue.store
    with advisory_file_lock(queue.root / ('.manual-job-' + identifier)):
        review = _read_review(queue, review_id)
        if review['owner'] != owner or review['snapshot']['job_id'] != identifier or review['payload_digest'] != payload_digest:
            raise VastError('This start review belongs to another job, user or payload', 409)
        worker_id = single_job_worker_id(review_id)
        if (store.root / 'jobs' / worker_id).exists():
            worker = store.read(worker_id)
            if worker['rental_state'] != 'none':
                return worker  # Even after cleanup: retries never create a second rental.
            intent = store.read(worker_id, 'intent.json')
            if intent.get('accepted_at') is not None:
                scope = intent.get('job_authorization') or {}
                if scope.get('id') != review_id or scope.get('job_id') != identifier:
                    raise VastError('Existing rental acceptance belongs to another approval', 409)
                # Acceptance is durable before the state update. Recover that
                # same identity after interruption, without a new offer/intent.
                store.launch_service(worker_id, 'guard')
                store.launch_service(worker_id, 'run')
                return worker
        if time.time() >= review['expires_at']:
            raise VastError('Start review expired; review this job again', 409)
        with advisory_file_lock(queue.root / '.queue-lock'):
            _check_replacement(queue, replacement_parent, review)
            fresh, authorization = _snapshot(queue, identifier, replacement_parent=replacement_parent)
            if fresh != review['snapshot'] or authorization not in (review['previous_authorization'], review_id):
                raise VastError('Job, rental limits, account or queue controls changed; review this job again', 409)
            store.update(identifier, rental_authorization_id=review_id)
            review.update(status='starting', updated_at=time.time())
            write_json(_review_root(queue) / (review_id + '.json'), review)
        snapshot = review['snapshot']
        settings = snapshot['settings']
        scope = {'id': review_id, 'job_id': identifier, 'hours': settings['hours'], 'budget': settings['budget'],
                 'settings': settings, 'convergence': snapshot['convergence'],
                 'credential_generation': snapshot['credential_generation'],
                 'queue_pause_generation': snapshot['queue_pause_generation']}
        if 'rental_defaults' in snapshot:
            scope['rental_defaults'] = snapshot['rental_defaults']
        try:
            offer = select_offer(queue, settings, job_authorization=scope)
            with advisory_file_lock(queue.root / '.queue-lock'):
                _check_replacement(queue, replacement_parent, review)
                fresh, authorization = _snapshot(queue, identifier, replacement_parent=replacement_parent)
                if fresh != snapshot or authorization != review_id:
                    raise VastError('Job or rental authorization changed; review this job again', 409)
                worker = queue.start(offer, settings['hours'], settings['budget'], 0, job_authorization=scope)
            review.update(status='started', updated_at=time.time(), worker_id=worker['id'])
            write_json(_review_root(queue) / (review_id + '.json'), review)
            return worker
        except Exception as exc:
            # Release only an unleased, unpaid input. Accepted/uncertain leases
            # retain their durable identity for native supervision and retries.
            try:
                with advisory_file_lock(queue.root / '.queue-lock'):
                    reservation = store.read(worker_id) if (store.root / 'jobs' / worker_id).exists() else None
                    intent = store.read(worker_id, 'intent.json') if reservation else {}
                    row = store.read(identifier)
                    if (not reservation or reservation['rental_state'] == 'none' and not intent.get('accepted_at')):
                        if row.get('status') == 'ready' and not row.get('lease_id') and row.get('rental_authorization_id') == review_id:
                            store.update(identifier, rental_authorization_id=review['previous_authorization'])
                        review.update(status='failed', updated_at=time.time())
                        write_json(_review_root(queue) / (review_id + '.json'), review)
            except Exception as recovery_error:
                _log(SERVICE, 'Manual optimizer start retains uncertain recovery state', level='ERROR',
                     meta={'error_type': type(recovery_error).__name__})
            if isinstance(exc, VastError):
                raise
            _log(SERVICE, 'Manual optimizer start failed', level='ERROR', meta={'error_type': type(exc).__name__})
            raise VastError('Optimizer start could not be confirmed; check its GPU rental card before trying again', 500) from None


def _check_replacement(queue, parent: str | None, review: dict) -> None:
    """Recheck cancellation under Queue ownership immediately before renting."""
    if parent is None:
        return
    worker = queue.store.read(job_id(parent))
    plan = worker.get('single_job_replacement') or {}
    if (worker.get('rental_state') != 'deletion_verified' or plan.get('status') != 'pending'
            or plan.get('review_id') != review['id'] or plan.get('payload_digest') != review['payload_digest']
            or plan.get('job_id') != review['snapshot']['job_id']):
        raise VastError('GPU replacement authorization changed or was cancelled', 409)
