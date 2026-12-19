"""Provider-confirmed outages for supervised Vast queue rentals."""
import json
import math
import os
import time
import uuid
from pathlib import Path

from file_lock import advisory_file_lock
from logging_helpers import human_log as _log
from secure_files import atomic_write_private_bytes, ensure_private_directory, read_regular_file_nofollow
from vast_jobs import digest, job_id, write_json, _write_input_archive
from vast_provider import VastError, number

SERVICE = 'VastRunner'


def rental_policy(state, *, managed):
    """Freeze opt-in at acceptance. No implicit upgrade of older or Loop leases."""
    from vast_queue import queue_pause_generation
    settings = state.get('gpu_preferences') or {}
    action = settings.get('offline_action', 'wait')
    minutes = settings.get('offline_minutes', 15)
    if action not in ('stop', 'replace') or type(minutes) is not int or not 5 <= minutes <= 1440:
        return {}
    approval = state.get('pool_authorization') or {}
    if action == 'replace' and not (managed and settings.get('auto_rent') is True
            and state.get('pool_enabled') and approval.get('id') and not state.get('paused')):
        action = 'stop'
    return dict(action=action, minutes=minutes, pool_id=approval.get('id'),
                pause_generation=queue_pause_generation(state), settings=settings)


def observation(state, status, now):
    """Only consecutive fresh provider reports count. SSH and provider failures never do."""
    since = state.get('offline_since')
    previous = state.get('provider_checked_at') or 0
    if status != 'offline':
        if since is None:
            return {}
        return dict(offline_since=None, offline_seconds=state.get('offline_seconds', 0) +
                    max(0, min(now, previous + 60) - since))
    if state.get('provider_status') != 'offline' or not 0 <= now - previous <= 90 or not since:
        since = now
    return dict(offline_since=since)


def handle_outage(store, worker, now):
    """Commit local stop and cleanup only for the frozen job still held by this lease."""
    from vast_queue import CloudQueue
    policy = worker.get('offline_policy') or {}
    since = worker.get('offline_since')
    minutes = policy.get('minutes')
    if (not since or type(minutes) is not int or not 5 <= minutes <= 1440
            or now - since < minutes * 60 or policy.get('action') not in ('stop', 'replace')
            or worker.get('kind') != 'worker' or worker.get('loop_id') or worker.get('calibration_job_id')):
        return
    queue = CloudQueue(store)
    lease = worker['id']
    with advisory_file_lock(queue.root / '.queue-lock'):
        current = store.read(lease)
        control = store.read(lease, 'control.json')
        if (current.get('provider_status') != 'offline' or current.get('provider_checked_at') != now
                or current.get('rental_state') != 'active' or control.get('cleanup') or control.get('stop')
                or current.get('offline_since') != since or current.get('deadline', 0) <= now
                or current.get('offline_policy') != policy or current.get('active_job') != worker.get('active_job')):
            return
        active = current.get('active_job')
        if not active:
            # Idle or reserved hosts cannot provide a new backup. Leave manually
            # reserved capacity alone until the user releases it.
            if current.get('awaiting_queue_start') or current.get('job_handover'):
                return
            if current.get('idle_since'):
                store.control(lease, 'cleanup')
            return
        row = store.read(job_id(active))
        if (row.get('lease_id') != lease or row.get('status') not in ('provisioning','uploading','running')
                or row.get('final_collected') or row.get('loop_id') or row.get('kind') == 'calibration'
                or any(store.read(active, 'control.json').values())):
            return
        state = queue.read()
        machine = current.get('host_machine_id')
        updates = {}
        replace = (policy['action'] == 'replace' and not row.get('offline_parent')
                   and type(machine) is int and machine > 0 and not current.get('job_handover')
                   and consent(state, policy))
        if policy['action'] == 'replace' and type(machine) is int and machine > 0:
            blocks = {k:v for k,v in state.get('offline_blocks', {}).items() if v > now}
            blocks[str(machine)] = now + 86400
            updates['offline_blocks'] = blocks
        if replace:
            updates['offline_pending'] = {**state.get('offline_pending', {}), lease: active}
        if updates:
            queue.update(**updates)
        store.update(lease, offline_job=active, outage_started_at=since, offline_result='pending' if replace else 'stopped')
        # The remote filesystem cannot be collected while offline. Preserve the
        # committed snapshot and let the independent guard verify deletion.
        store.control(lease, 'cleanup')
        _log(SERVICE, f'{lease}: confirmed offline for {minutes} minutes, cleanup requested', level='WARNING')


def consent(state, policy):
    """Require the original unrevoked automatic rental approval."""
    from vast_queue import queue_pause_generation
    return (policy.get('action') == 'replace' and policy.get('pool_id')
            and state.get('pool_enabled') is True and not state.get('paused')
            and (state.get('pool_authorization') or {}).get('id') == policy['pool_id']
            and state.get('gpu_preferences') == policy.get('settings')
            and policy['settings'].get('auto_rent') is True
            and queue_pause_generation(state) == policy.get('pause_generation'))


def remaining(worker, billing, now):
    """Bound one successor by the original deadline and reported plus unbilled usage."""
    amount = number((billing or {}).get('amount_usd'))
    if (amount is None or billing.get('error') or billing.get('instance_id') != worker['instance_id']
            or billing.get('reported_at', 0) < worker.get('outage_started_at', worker.get('offline_since'))):
        raise VastError('No current Vast charges. Offline restart blocked.', 409)
    # Never use the outage as a discount when the provider has delayed charges.
    elapsed = max(0, now - worker['started_at'])
    used = max(amount, elapsed * worker['price_hour_usd'] / 3600 + (worker.get('transfer_reserved_used') or 0))
    budget = math.floor((worker['budget_usd'] - used) * 100) / 100
    hours = math.floor(worker['deadline'] - now) / 3600
    if budget < .1 or hours < .25:
        raise VastError('Insufficient remaining rental time or budget for an offline restart', 409)
    return hours, budget


def _seeds(directory, count):
    """Read only bounded, local Pareto JSONs from the last committed partial snapshot."""
    roots = list((directory / 'partial-results' / 'optimize_results').glob('*/pareto'))
    if not count:
        return []
    if len(roots) != 1 or not 1 <= count <= 4096:
        raise VastError('Invalid local Pareto backup', 409)
    paths = sorted(roots[0].glob('*.json'))
    if len(paths) != count:
        raise VastError('Incomplete local Pareto backup', 409)
    seeds, size = [], 0
    for path in paths:
        length = path.stat().st_size
        size += length
        if length > 4 * 1024**2 or size > 40 * 1024**2:
            raise VastError('Offline Pareto seeds exceed worker limits', 422)
        data = read_regular_file_nofollow(path, directory, max_bytes=4 * 1024**2)
        if not isinstance(json.loads(data), dict):
            raise VastError('Invalid local Pareto config', 422)
        seeds.append(data)
    return seeds


def prepare_restart(store, source, lease):
    """Build an idempotent isolated successor from immutable local inputs."""
    from vast_ohlcv_integrity import require_manifest_proof, seal_manifest
    parent = source['id']
    manifest = require_manifest_proof(store, parent)
    intent = store.read(parent, 'intent.json')
    original = store.prepared_input_directory(parent)
    operation = uuid.uuid5(uuid.NAMESPACE_URL, 'offline:' + job_id(lease) + job_id(parent)).hex
    runtime = source.get('runtime','pb8')
    workers = store.read(parent, 'input/optimize.json')['optimize']['n_cpus']
    seeds = _seeds(store.directory(parent), source.get('pareto_count')) if runtime == 'pb9' else []
    row = store.create_preparation(source['config_name'], source['iterations'], workers,
                                   source['use_adg'], runtime=runtime, operation_id=operation)
    if row['status'] != 'preparing':
        if row.get('offline_parent') != lease:
            raise VastError('Offline restart was interrupted or cancelled', 409)
        return row
    directory = store.directory(row['id'])
    folder = ensure_private_directory(directory / 'input')
    files, extra, markets = [], [], []
    atomic_write_private_bytes(folder/'optimize.json', read_regular_file_nofollow(original/'optimize.json', original))
    for entry in manifest['files']:
        path = Path(entry['path'])
        if seeds and path.parts[0] == 'starting_configs':
            continue
        target = folder / path
        ensure_private_directory(target.parent)
        if path.parts[0] == 'ohlcv':
            if target.is_symlink():
                raise VastError('Invalid offline restart input link', 422)
            if not target.exists():
                os.link(original/path, target, follow_symlinks=False)
            if digest(target) != entry['sha256']:
                raise VastError('Offline restart input changed during preparation', 409)
            markets.append(path.relative_to('ohlcv'))
        else:
            data = read_regular_file_nofollow(original/path, original)
            if seeds and str(path) == 'launch_options.json':
                options = json.loads(data)
                options.update(mode='pareto_seed', source='starting_configs')
                data = json.dumps(options, indent=4, allow_nan=False).encode()
            atomic_write_private_bytes(target, data)
            extra.append(path)
        files.append(dict(path=str(path), bytes=target.stat().st_size, sha256=digest(target)))
    if seeds and Path('launch_options.json') not in extra:
        raise VastError('Native launch options are missing', 409)
    for index, data in enumerate(seeds):
        path = Path('starting_configs') / f'{index:04d}.json'
        ensure_private_directory((folder/path).parent)
        atomic_write_private_bytes(folder/path, data)
        extra.append(path)
        files.append(dict(path=str(path), bytes=len(data), sha256=digest(folder/path)))
    manifest['files'] = files
    manifest['ohlcv_integrity'] = seal_manifest(manifest)
    write_json(folder/'manifest.json', manifest)
    archive = directory/'input.tar.gz'
    temporary = directory / 'offline-input.tmp'
    if temporary.is_symlink() or temporary.exists():
        raise VastError('Offline archive preparation was interrupted', 409)
    _write_input_archive(folder, markets, temporary, lambda _: None, extra_files=extra)
    temporary.chmod(0o600)
    os.replace(temporary, archive)
    fresh = {k:intent[k] for k in ('image','pb8_revision','results_root','source_config_sha256')}
    fresh.update(id=row['id'], runtime=runtime, bundle_bytes=archive.stat().st_size,
                 bundle_sha256=digest(archive), manifest_sha256=digest(folder/'manifest.json'))
    write_json(directory/'intent.json', fresh)
    require_manifest_proof(store, row['id'])
    return store.update(row['id'], status='ready', offline_parent=lease, offline_source=parent,
                        offline_seeds=len(seeds), input_bytes=fresh['bundle_bytes'],
                        **{k:source[k] for k in ('auto_cpu_workers','input_progress','exchanges',
                           'estimated_coin_candles','convergence_config','sweep_enabled') if k in source})


def check_successor(queue, row, scope):
    """Recheck parent, consent and monetary bounds before accepting a paid successor."""
    parent = queue.store.read(job_id(row['offline_parent']))
    if (parent.get('rental_state') != 'deletion_verified'
            or parent.get('offline_job') != row.get('offline_source')
            or parent.get('offline_successor') != row['id']
            or parent.get('offline_scope') != scope
            or parent['deadline'] < time.time() + 900
            or not consent(queue.read(), parent['offline_policy'])
            or scope['budget'] > parent['budget_usd']
            or scope['hours'] > scope['settings']['hours']):
        raise VastError('Offline restart approval changed or expired', 409)
    return parent['deadline']


def _restart(queue, lease, active):
    """Recover through the normal single-job scheduler, never directly create a rental."""
    from vast_billing import instance_charges
    from vast_single_job import _snapshot
    from vast_queue import check_job_rental_settings
    store = queue.store
    worker = store.read(lease)
    source = store.read(active)
    policy = worker['offline_policy']
    if (worker.get('offline_job') != active or worker.get('offline_result') != 'pending'
            or source.get('lease_id') != lease or source.get('final_collected') or source.get('deleted_at')
            or source.get('status') not in ('failed','cancelled') or not consent(queue.read(), policy)
            or any(store.read(active, 'control.json').values())
            or store.read(lease, 'control.json').get('stop')):
        raise VastError('Offline replacement cancelled or authorization changed', 409)
    if worker.get('offline_successor'):
        existing = store.read(job_id(worker['offline_successor']))
        if existing.get('approved_start') == worker.get('offline_scope') and existing.get('approved_start'):
            return existing['id']
    billing = instance_charges(store, lease)
    hours, budget = remaining(worker, billing, time.time())
    child = prepare_restart(store, source, lease)
    with advisory_file_lock(queue.root / '.queue-lock'):
        snapshot, authorization = _snapshot(queue, child['id'])
        settings = snapshot['settings']
        if (not authorization or snapshot['credential_generation'] != store.read(lease,'intent.json')['credential_generation']
                or store.read(lease, 'control.json').get('stop')
                or any(store.read(active, 'control.json').values())):
            raise VastError('Offline job ownership or account changed', 409)
        scope = dict(id=authorization, job_id=child['id'], settings=settings,
                     hours=min(hours, settings['hours']), budget=min(budget, settings['budget']),
                     convergence=snapshot['convergence'], credential_generation=snapshot['credential_generation'],
                     queue_pause_generation=snapshot['queue_pause_generation'])
        store.update(lease, offline_successor=child['id'], offline_scope=scope)
        check_job_rental_settings(queue, scope)
        store.update(child['id'], approved_start=scope, start_dispatch='waiting_capacity')
    return child['id']


def resume_pending(queue):
    """Run under the detached pool tick lock, after normal deletion reconciliation."""
    for lease, active in queue.read().get('offline_pending', {}).items():
        try:
            worker = queue.store.read(job_id(lease))
            if worker.get('rental_state') != 'deletion_verified' or worker.get('active_job'):
                continue
            successor = _restart(queue, lease, job_id(active))
            result = 'queued'
            message = 'Offline GPU released. Replacement queued with remaining time and budget.'
        except (VastError, KeyError, ValueError, TypeError, OSError, RuntimeError) as exc:
            result = 'blocked'
            message = str(exc) if isinstance(exc, VastError) else 'Offline restart blocked. Check the saved input and billing.'
            _log(SERVICE, f'{lease}: offline restart blocked ({type(exc).__name__})', level='WARNING')
            successor = None
        with advisory_file_lock(queue.root / '.queue-lock'):
            pending = queue.read().get('offline_pending', {})
            if pending.pop(lease, None) == active:
                try:
                    queue.store.update(lease, offline_result=result)
                    queue.store.update(active, error=message, offline_successor=successor)
                except VastError as exc:
                    _log(SERVICE, 'Offline replacement record unavailable: ' + type(exc).__name__, level='WARNING')
                queue.update(offline_pending=pending)
        return
