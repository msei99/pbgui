"""Durable bounded GPU-pool scheduling; each rental keeps its own guards and budget."""
from __future__ import annotations

if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import fcntl
import os
import signal
import subprocess
import sys
import time
import uuid
from threading import Event

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log
from backend.core.secure_files import ensure_private_directory
from backend.vast.vast_credentials import VastCredentialStore
from backend.vast.vast_hosts import offer_priority, search_host_offers
from backend.vast.vast_jobs import PROJECT, TERMINAL, job_id, services_available
from backend.vast.vast_provider import VastClient, VastError, gpu_name_matches, number, supports_cuda_worker
from backend.vast.vast_queue import CloudQueue, blocked_machine_ids, offer_host_allowed, worker_compatible_jobs

SERVICE = 'VastPool'
MAX_RENTALS = 16


class RentalCapacityUnavailable(VastError):
    """A reviewed job must wait for verified release of a rental slot."""


class RentalOfferUnavailable(VastError):
    """Approved work can wait for a matching provider offer."""


def rental_limit(state: dict, scope: dict | None = None) -> int:
    """Bound every rental by current preferences and its frozen authorization."""
    current = (state.get('gpu_preferences') or {}).get('max_rentals', MAX_RENTALS)
    limits = [current, MAX_RENTALS]
    if scope is not None:
        limits.append((scope.get('settings') or {}).get('max_rentals', 1))
    if state.get('pool_enabled'):
        limits.append(pool_limit(state))
    if any(type(value) is not int or not 1 <= value <= MAX_RENTALS for value in limits):
        raise VastError('Invalid GPU rental limit; review saved rental settings', 422)
    return min(limits)


def rental_reservations(store) -> list[dict]:
    """Count accepted intents even after a crash before their state publication."""
    reservations = []
    for row in store.list():
        if row.get('rental_state') not in ('none', 'deletion_verified'):
            plan = row.get('job_handover') or {}
            if plan.get('status') in {'reserved', 'renewing'}:
                budget = number((plan.get('scope') or {}).get('budget'))
                if budget is None or not .1 <= budget <= 100:
                    raise VastError('Invalid pending GPU handover budget', 422)
                row = dict(row, budget_usd=max(row.get('budget_usd', 0), budget))
            reservations.append(row)
        elif row.get('rental_state') == 'none' and (store.directory(row['id']) / 'intent.json').exists():
            intent = store.read(row['id'], 'intent.json')
            if intent.get('accepted_at') is not None:
                reservations.append(dict(row, budget_usd=intent['budget_usd']))
    return reservations


def pool_limit(state: dict) -> int:
    """Validate the persisted authorization instead of widening a damaged limit."""
    authorization = state.get('pool_authorization') or {}
    settings = authorization.get('settings') or {}
    limit = settings.get('max_rentals', 1)
    if type(limit) is not int or not 1 <= limit <= MAX_RENTALS:
        raise VastError('Invalid GPU pool limit; save settings and start the queue again', 422)
    return limit


def rental_needed(queue: CloudQueue, authorization_id: str) -> bool:
    """Count starting/closing leases and idle slots before authorizing more capacity."""
    state = queue.read()
    authorization = state.get('pool_authorization') or {}
    if (not state.get('pool_enabled') or state.get('paused')
            or authorization.get('id') != authorization_id
            or (state.get('gpu_preferences') or {}).get('auto_rent') is not True
            or (authorization.get('settings') or {}).get('auto_rent') is not True):
        return False
    rows = queue.store.list()
    active = [r for r in rows if r.get('rental_state') not in ('none', 'deletion_verified')]
    if len(rental_reservations(queue.store)) >= rental_limit(state):
        return False
    from backend.vast.vast_worker_profiles import worker_profile
    profile=worker_profile(authorization.get('runtime','pb8')).require_published()
    waiting = worker_compatible_jobs(queue.store,queue.waiting(),**({'image':profile.image,'revision':profile.revision} if profile.runtime=='pb9' else {}))
    if not waiting:
        return False
    idle_slots = []
    for worker in active:
        if worker.get('kind') != 'worker':
            continue
        control = queue.store.read(worker['id'], 'control.json')
        if control.get('stop') or control.get('cleanup') or worker.get('rental_state') == 'destroy_pending':
            continue
        if worker.get('deadline', 0) <= time.time() + 240:
            continue
        busy = any(row.get('lease_id') == worker['id'] and row.get('status') not in TERMINAL
                   and row.get('status') != 'ready' for row in rows)
        if not busy:
            cores = worker.get('allocated_cpus', worker.get('workers', 1))
            try:
                intent = queue.store.read(worker['id'], 'intent.json')
                compatible = worker_compatible_jobs(
                    queue.store, waiting, image=intent.get('image'),
                    revision=intent.get('pb8_revision'), report_errors=False)
            except (VastError, OSError, ValueError, TypeError) as exc:
                _log(SERVICE, 'Cannot count worker capacity with an invalid image/revision intent',
                     level='WARNING', meta={'error_type': type(exc).__name__})
                continue
            idle_slots.append([row['id'] for row in compatible
                               if row.get('auto_cpu_workers') or row.get('workers', 1) <= cores])
    claims = {}

    def claim(slot, seen):
        """Reassign flexible workers so queue order cannot waste compatible slots."""
        for identifier in idle_slots[slot]:
            if identifier in seen:
                continue
            seen.add(identifier)
            previous = claims.get(identifier)
            if previous is None or claim(previous, seen):
                claims[identifier] = slot
                return True
        return False

    for slot in range(len(idle_slots)):
        claim(slot, set())
    return len(claims) < len(waiting)


def select_offer(queue: CloudQueue, settings: dict, *, job_authorization: dict | None = None,
                 runtime: str | None = None) -> dict:
    """Recheck fresh provider offers against saved requirements and active exclusions."""
    keys = ('gpu_name', 'max_price', 'min_vram', 'min_ram', 'min_cpu', 'min_tflops',
            'min_power_watts', 'min_reliability_pct', 'disk_gb', 'verified_only')
    preferences = {k: settings.get(k, 0) if k in ('min_power_watts', 'min_reliability_pct') else settings[k] for k in keys}
    if job_authorization is not None:
        from backend.vast.vast_queue import validated_job_authorization
        scope = validated_job_authorization(job_authorization)
        rows = [row for row in queue.waiting(authorization_id=scope['id']) if row['id'] == scope['job_id']]
    else:
        rows = queue.waiting()
    from backend.vast.vast_worker_profiles import worker_profile
    authorized_runtime=(queue.store.read(job_authorization['job_id']).get('runtime','pb8') if job_authorization
        else (queue.read().get('pool_authorization') or {}).get('runtime','pb8'))
    if job_authorization and runtime is not None and runtime != authorized_runtime:
        raise VastError('Worker runtime differs from the approved job', 409)
    profile=worker_profile(runtime if runtime is not None else authorized_runtime).require_published()
    waiting=worker_compatible_jobs(queue.store,rows,**({'image':profile.image,'revision':profile.revision} if profile.runtime=='pb9' else {}))
    if not waiting:
        raise VastError('No prepared jobs match the current worker image; prepare compatible input first', 409)
    cpu_requirements = []
    for row in waiting:
        minimum = 1 if row.get('auto_cpu_workers') else row['workers']
        if profile.runtime == 'pb9' and row.get('auto_cpu_workers'):
            config = queue.store.read(row['id'], 'input/optimize.json')
            if config.get('optimize', {}).get('gpu', {}).get('tuning_mode') == 'max':
                # Native Max's largest supported CPU preparation pool has
                # eight workers plus two reserved cores. Allow quota headroom.
                minimum = max(minimum, 12)
        cpu_requirements.append(minimum)
    preferences['min_cpu'] = max(preferences['min_cpu'], max(cpu_requirements, default=1))
    state = queue.read()
    blocked = blocked_machine_ids(state)
    active_offers = {r.get('offer_id') for r in queue.workers()}
    client = VastClient(VastCredentialStore(queue.root).secrets()['api_key'])
    rows = search_host_offers(client, state, **preferences, min_cuda=13,
                             min_duration=(scope['hours'] if job_authorization else settings['hours']) * 3600, excluded_machine_ids=blocked)
    matches = [r for r in rows if r.get('id') not in active_offers and offer_host_allowed(r, blocked)
               and gpu_name_matches(r.get('gpu_name', ''), preferences['gpu_name'])
               and r.get('num_gpus') == 1 and supports_cuda_worker(r)
               and 0 < (r.get('price_hour_usd') or 0) <= preferences['max_price']
               and (r.get('vram_gb') or 0) >= preferences['min_vram']
               and (r.get('ram_gb') or 0) >= preferences['min_ram']
               and (r.get('cpu_cores') or 0) >= preferences['min_cpu']
               and (r.get('tflops') or 0) >= preferences['min_tflops']
               and (r.get('gpu_max_power_watts') or 0) >= preferences['min_power_watts']
               and (r.get('reliability') or 0) * 100 >= preferences['min_reliability_pct']
               and (r.get('disk_gb') or 0) >= preferences['disk_gb']
               and (not preferences['verified_only'] or r.get('verified') is True)]
    if not matches:
        detail = (' PB9 Max with Auto CPU requires at least 12 advertised CPU cores.'
                  if profile.runtime == 'pb9' and 12 in cpu_requirements else '')
        raise RentalOfferUnavailable('No available GPU matches the pool requirements; queued jobs are waiting.' + detail, 409)
    if profile.runtime == 'pb9' and len(waiting) == 1:
        from backend.vast.vast_native_pipeline import measured_host_scores
        from backend.vast.vast_hosts import host_preferences
        try:
            config = queue.store.read(waiting[0]['id'], 'input/optimize.json')
            scores = measured_host_scores(matches, config, automatic_cpus=waiting[0].get('auto_cpu_workers') is True)
            if scores:
                marks = host_preferences(state)
                return min(matches, key=lambda row: (
                    not marks.get(str(row.get('machine_id')), {}).get('preferred', False),
                    -scores[row['id']], row['price_hour_usd'], row['id']))
        except (OSError, ValueError, TypeError, KeyError) as exc:
            _log(SERVICE, 'PB9 measured host comparison unavailable: ' + type(exc).__name__, level='WARNING')
    return min(matches, key=lambda row: offer_priority(row, state))


def pool_step(queue: CloudQueue) -> dict | None:
    """Create at most one lease per pass; serialize concurrent scheduler instances."""
    ensure_private_directory(queue.root)
    with advisory_file_lock(queue.root / '.pool-tick-lock'):
        from backend.vast.vast_offline import resume_pending
        resume_pending(queue)
        from backend.vast.vast_single_job import resume_authorized
        approved = resume_authorized(queue)
        if approved is not None:
            return approved
        from backend.vast.vast_single_job import resume_replacements
        replacement = resume_replacements(queue)
        if replacement is not None:
            return replacement
        state = queue.read()
        if state.get('calibration_watch'):
            from backend.vast.vast_calibration_watch import watch_step
            return watch_step(queue)
        authorization = state.get('pool_authorization') or {}
        identifier = authorization.get('id')
        if not identifier or not rental_needed(queue, job_id(identifier)):
            return None
        settings = authorization['settings']
        offer = select_offer(queue, settings)
        # start rechecks authorization, queue state and available slots under .queue-lock.
        result = queue.start(offer, settings['hours'], settings['budget'], settings['idle_seconds'],
                             pool_authorization_id=identifier,
                             **({'runtime':'pb9'} if authorization.get('runtime')=='pb9' else {}))
        queue.update(pool_error=None)
    return result

def authorize_pool(queue: CloudQueue, settings: dict, *, resume: bool = True, runtime: str = "pb8") -> dict:
    """Record explicit start consent without changing existing rental limits."""
    from backend.vast.vast_worker_profiles import worker_profile
    worker_profile(runtime).require_published()
    if settings.get('auto_rent') is not True:
        raise VastError('Enable Auto rent & start before authorizing automatic GPU rentals', 409)
    if queue.read().get('calibration_watch'):
        raise VastError('Cancel the waiting performance test before enabling automatic GPU rentals', 409)
    if not services_available():
        raise VastError('A working user systemd service manager and OpenSSH are required', 409)
    credentials = VastCredentialStore(queue.root).metadata()
    if not credentials['configured']:
        raise VastError('Save a Vast API key first', 409)
    authorization = {'id': uuid.uuid4().hex, 'settings': dict(settings), **({'runtime':'pb9'} if runtime=='pb9' else {}), 'accepted_at': time.time(),
                     'credential_generation': credentials['generation']}
    pool_limit({'pool_authorization': authorization})
    ensure_private_directory(queue.root)
    with advisory_file_lock(queue.root / '.queue-lock'):
        previous = queue.read()
        if previous.get('calibration_watch'):
            raise VastError('Cancel the waiting performance test before enabling automatic GPU rentals', 409)
        paused = False if resume else bool(previous.get('paused'))
        queue.update(pool_authorization=authorization, pool_enabled=True, pool_error=None, paused=paused)
        try:
            if resume:
                queue.action('resume')
            else:
                launch_pool(queue)
        except Exception:
            queue.update(pool_authorization=previous.get('pool_authorization'),
                         pool_enabled=bool(previous.get('pool_enabled')),
                         pool_error=previous.get('pool_error'), paused=bool(previous.get('paused')))
            raise
    return {'pool_enabled': True, 'max_rentals': settings['max_rentals']}


def launch_pool(queue: CloudQueue) -> None:
    """Run one independent persistent scheduler; API restart does not kill rentals."""
    ensure_private_directory(queue.root)
    unit = 'pbgui-vast-pool'
    log_root = ensure_private_directory(PROJECT / 'data/logs/vast')
    with advisory_file_lock(queue.root / '.pool-launch-lock'):
        try:
            active = subprocess.run(['systemctl', '--user', 'is-active', '--quiet', unit],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            if active.returncode == 0:
                if queue.read().get('pool_error') is not None:
                    queue.update(pool_error=None)
                return
            result = subprocess.run(['systemd-run', '--user', '--collect', '--unit', unit,
                '--property=Restart=on-failure', '--property=RestartSec=10', '--property=UMask=0077',
                '--property=StandardOutput=append:' + str(log_root / 'pool.log'),
                '--property=StandardError=inherit', '--working-directory=' + str(PROJECT),
                sys.executable, str(PROJECT / 'backend/vast/vast_pool.py')],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        except (OSError, subprocess.TimeoutExpired):
            raise VastError('GPU pool supervisor could not be started', 503) from None
        if result.returncode:
            raise VastError('GPU pool supervisor could not be started', 503)
        if queue.read().get('pool_error') is not None:
            queue.update(pool_error=None)


def main() -> None:
    """Own the scheduler lock and terminate promptly on systemd shutdown signals."""
    from backend.credentials.credential_process_registry import ProcessCapabilityHeartbeat

    os.umask(0o077)
    queue = CloudQueue()
    ensure_private_directory(queue.root)
    stopping = Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    signal.signal(signal.SIGINT, lambda *_: stopping.set())
    with ProcessCapabilityHeartbeat(PROJECT, SERVICE):
        with os.fdopen(os.open(queue.root / 'pool.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600), 'r+') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            while not stopping.is_set():
                delay = 5
                try:
                    pool_step(queue)
                except Exception as exc:
                    message = str(exc) if isinstance(exc, VastError) else 'GPU pool scheduling failed; automatic retry pending'
                    _log(SERVICE, message, level='WARNING')
                    fatal = not isinstance(exc, VastError) or exc.status in (400, 401, 403, 404, 422)
                    queue.update(pool_error=message, **({'paused': True} if fatal else {}))
                    delay = 60
                stopping.wait(delay)


if __name__ == '__main__':
    main()
