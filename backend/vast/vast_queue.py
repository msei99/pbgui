"""Persistent shared Vast worker ownership for the PB8 optimizer cloud queue."""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
import uuid
from contextlib import ExitStack
from pathlib import Path
from typing import NamedTuple

from backend.core.file_lock import advisory_file_lock
from backend.core.secure_files import ensure_private_directory, read_regular_file_nofollow
from backend.vast.vast_jobs import JobStore, IMAGE, PROJECT, REVISION, TERMINAL, IncompleteJobStore, job_id, write_json
from backend.vast.vast_provider import VastError, positive_id, gpu_name_matches, number

SERVICE = "VastRunner"
JOB_RENTAL_LIMITS = ('hours', 'budget', 'max_price')


def job_rental_settings(runtime: str, saved: dict, overrides: dict) -> dict:
    """Apply only numeric job limits, keeping account, GPU and pool policy immutable."""
    from api.vast import rental_preferences_for
    if (not isinstance(overrides, dict) or any(
            key not in JOB_RENTAL_LIMITS or type(value) not in (int, float) or number(value) is None
            for key, value in overrides.items())):
        raise VastError('Only numeric hours, budget and max_price may be overridden for one job', 422)
    try:
        return rental_preferences_for(runtime).model_validate({**saved, **overrides}).model_dump()
    except ValueError:
        raise VastError('Invalid job rental limits. Check the worker duration, USD budget and hourly price.', 422) from None


def single_job_worker_id(authorization_id: str) -> str:
    """Recover one rental reservation from its durable approval identity."""
    return uuid.uuid5(uuid.NAMESPACE_URL, 'pbgui-vast-worker:' + job_id(authorization_id)).hex


def validated_job_authorization(value: dict) -> dict:
    """Fail closed on malformed persisted single-optimizer rental consent."""
    from backend.optimize.optimize_convergence import validate_config
    required = {'id', 'job_id', 'hours', 'budget', 'convergence', 'settings', 'credential_generation'}
    current = required | {'queue_pause_generation'}
    if not isinstance(value, dict) or set(value) not in (required, current, current | {'rental_defaults'}):
        raise VastError('Invalid single-job rental authorization', 422)
    if 'rental_defaults' in value:
        defaults = value['rental_defaults']
        if (not isinstance(defaults, dict) or not defaults or not isinstance(value['settings'], dict)
                or any(key not in JOB_RENTAL_LIMITS or type(old) not in (int, float)
                       or number(old) is None or key not in value['settings'] for key, old in defaults.items())):
            raise VastError('Invalid single-job rental defaults', 422)
    if 'queue_pause_generation' in value:
        queue_pause_generation(value)
    job_id(value['id'])
    job_id(value['job_id'])
    if (type(value['hours']) not in (int, float) or number(value['hours']) is None or value['hours'] < .25
            or type(value['budget']) not in (int, float) or not .1 <= value['budget'] <= 100):
        raise VastError('Invalid single-job rental limits', 422)
    try:
        if validate_config(value['convergence']) != value['convergence']:
            raise ValueError('Incomplete convergence settings')
    except (ValueError, TypeError, KeyError):
        raise VastError('Invalid single-job convergence settings', 422) from None
    return value


def queue_pause_generation(state: dict) -> int:
    """Order explicit queue pause/end commands independently of its current paused flag."""
    value = state.get('queue_pause_generation', 0)
    if type(value) is not int or value < 0:
        raise VastError('Invalid cloud queue pause generation', 409)
    return value


def check_job_rental_settings(queue, scope: dict) -> None:
    """Revalidate the exact account and limits at the native rental boundary."""
    from api.vast import rental_preferences_for
    from backend.optimize.optimize_convergence import cloud_preferences
    from backend.vast.vast_credentials import VastCredentialStore
    state = queue.read()
    try:
        row = queue.store.read(job_id(scope['job_id']))
        runtime = row.get('runtime', 'pb8')
        settings = rental_preferences_for(runtime).model_validate({**rental_preferences_for(runtime).stored(state),
            **cloud_preferences(state, runtime)}).model_dump()
    except ValueError:
        raise VastError('Vast rental settings changed after approval', 409) from None
    if 'rental_defaults' in scope:
        # Recheck even overridden defaults. A later preference edit invalidates pending consent.
        validated_job_authorization(scope)
        defaults = scope['rental_defaults']
        if any(settings[key] != old for key, old in defaults.items()):
            raise VastError('Vast rental settings changed after approval', 409)
        settings = job_rental_settings(runtime, settings, {key: scope['settings'][key] for key in defaults})
    if row.get('offline_parent'):
        from backend.vast.vast_offline import check_successor
        check_successor(queue, row, scope)
    elif scope['hours'] != settings['hours'] or scope['budget'] != settings['budget']:
        raise VastError('Single-job rental limits changed after approval', 409)
    approved = {'offline_action':'wait', 'offline_minutes':15, **scope['settings']}
    if (settings != approved
            or VastCredentialStore(queue.root).metadata()['generation'] != scope['credential_generation']):
        raise VastError('Vast rental settings or account changed after approval', 409)
    if 'queue_pause_generation' in scope:
        if queue_pause_generation(state) != scope['queue_pause_generation']:
            raise VastError('Cloud queue was paused or ended after review; create a new single-job proposal', 409)
    elif state.get('paused'):
        raise VastError('Create a new single-job proposal to run independently of the paused cloud queue', 409)


def worker_compatible_jobs(store: JobStore, jobs: list[dict], *, image: str = IMAGE,
                           revision: str = REVISION, report_errors: bool = True) -> list[dict]:
    """Use the same frozen-input capability gate for planning, rental and dispatch."""
    from backend.vast.vast_jobs import SUPPORTED_RENTAL_IMAGE_REVISIONS
    from backend.vast.vast_worker_compatibility import worker_compatibility_errors

    if SUPPORTED_RENTAL_IMAGE_REVISIONS.get(image) != revision:
        raise VastError('Unsupported worker image/revision', 422)
    accepted = []
    for row in jobs:
        try:
            snapshot = store.read(row['id'], 'input/optimize.json')
            from backend.vast.vast_worker_profiles import config_runtime,worker_profile
            native=config_runtime(snapshot)=='pb9'
            profile=worker_profile('pb9')
            from backend.vast.vast_worker_profiles import PB9_ARCHIVED_RENTALS
            for legacy in PB9_ARCHIVED_RENTALS:
                if image == legacy.image:
                    profile = legacy
                    break
            if native and image == profile.image:
                intent = store.read(row['id'], 'intent.json')
                if (intent.get('image'), intent.get('pb8_revision')) != (image, revision):
                    raise VastError('Prepared PB9 input belongs to a different worker revision', 409)
            if native:
                from backend.vast.vast_pb9 import snapshot_errors
                errors=snapshot_errors(snapshot,revision) if profile.image==image else [{'message':'Native PB9 job requires its own worker image.'}]
            else:
                errors=([{'message':'Legacy job cannot run on a native PB9 worker.'}] if profile.image==image
                    else worker_compatibility_errors(snapshot, revision))
            if snapshot.get('backtest', {}).get('offline') is not True:
                errors.append({'path': 'backtest.offline',
                               'message': 'Offline input cannot be checked or is disabled. Prepare this job again on PBGui; Vast requires offline=true.'})
            if not errors and image != IMAGE:
                from backend.vast.vast_ohlcv_integrity import require_manifest_proof
                require_manifest_proof(store, row['id'])
        except (VastError, OSError, ValueError, TypeError) as exc:
            errors = [{'message': 'Cannot verify the prepared job for this worker. Prepare the job again.'}]
            if report_errors:
                from backend.core.logging_helpers import human_log
                human_log(SERVICE, 'Worker compatibility inspection failed', level='WARNING',
                          meta={'error_type': type(exc).__name__})
        if errors:
            message = 'Waiting for a compatible worker: ' + errors[0]['message']
            if report_errors and row.get('error') != message:
                store.update(row['id'], error=message)
        else:
            accepted.append(row)
    return accepted


def preflight_gpu_snapshots(store: JobStore, jobs: list[dict], *, reject: bool = False,
                            checked_inputs: dict | None = None) -> list[dict]:
    """Filter current-profile frozen inputs before metadata, rental or claim.

    JobStore reads the exact immutable worker snapshot with no local PB8
    rehydration: using the installed loader here could change the pinned input.
    Callers hold the queue lock when persisting scheduling decisions.
    """
    from backend.vast.vast_direction_validation import validate_gpu_directions
    from backend.core.logging_helpers import human_log

    accepted = []
    for row in jobs:
        checking_integrity = False
        try:
            config = store.read(row['id'], 'input/optimize.json')
            from backend.vast.vast_worker_profiles import config_runtime,worker_profile
            if config_runtime(config)=='pb9':
                from backend.vast.vast_pb9 import snapshot_errors
                errors=snapshot_errors(config,worker_profile('pb9').revision)
            else:
                errors, _warnings = validate_gpu_directions(config)
            if config.get('backtest', {}).get('offline') is not True:
                errors.append({'path': 'backtest.offline',
                               'message': 'Vast requires offline input; remote exchange downloads are disabled.'})
            unresolved = next((item for item in errors if item.get('uncheckable')), None)
            if unresolved:
                raise ValueError(unresolved['message'])
            if config.get('_fine_tune_anchor_plan'):
                errors.append({'path': '_fine_tune_anchor_plan',
                               'message': 'Fine-tune anchor plans are not supported by this cloud profile.'})
            if config.get('optimize', {}).get('enable_overrides'):
                errors.append({'path': 'optimize.enable_overrides',
                               'message': 'Cloud export does not support optimizer overrides.'})
            fingerprint = (hashlib.sha256(json.dumps(config, sort_keys=True, allow_nan=False).encode()).hexdigest()
                           if not errors else None)
            # Verify the existing manifest identity, so the locally checked
            # config still describes the immutable uploaded archive.
            manifest_path = store.directory(row['id']) / 'input/manifest.json'
            if not errors and (manifest_path.exists() or manifest_path.is_symlink()):
                expected = store.read(row['id'], 'input/manifest.json').get('config_sha256')
                if expected:
                    raw = read_regular_file_nofollow(store.directory(row['id']) / 'input/optimize.json', store.root)
                    if hashlib.sha256(raw).hexdigest() != expected or json.loads(raw) != config:
                        raise VastError('Frozen optimizer input changed; prepare the job again', 409)
            if not errors:
                checking_integrity = True
                from backend.vast.vast_ohlcv_integrity import require_manifest_proof
                require_manifest_proof(store, row['id'])
        except (OSError, ValueError, TypeError, VastError) as exc:
            message = f"Job {row['id']}: GPU direction snapshot cannot be checked; prepare the job again. {exc}"
            if row.get('error') != message:
                human_log(SERVICE, message, level='WARNING')
                store.update(row['id'], **({'status': 'failed'} if checking_integrity else {}), error=message)
            if reject:
                raise VastError(message, 422) from exc
            continue
        if errors:
            message = f"Job {row['id']}: " + '; '.join(
                item['path'] + ': ' + item['message'] + ' ' + ' '.join(item.get('suggestions', []))
                for item in errors) + ' Prepare the job again.'
            human_log(SERVICE, message, level='WARNING')
            if not reject:
                store.update(row['id'], status='failed', error=message)
            if reject:
                raise VastError(message, 422)
            continue
        if checked_inputs is not None:
            checked_inputs[row['id']] = fingerprint
        accepted.append(row)
    return accepted


def blocked_machine_ids(state: dict, *, permanent_only=False) -> list[int]:
    """Validate persisted exclusions instead of silently ignoring corrupt state."""
    values = state.get('blocked_machine_ids', [])
    if not isinstance(values, list) or any(type(value) is not int or value <= 0 for value in values):
        raise VastError('Blocked GPU hosts cannot be read', 500)
    blocked = set(values)
    if not permanent_only:
        temporary = state.get('offline_blocks', {})
        if not isinstance(temporary, dict):
            raise VastError('Invalid temporary offline host exclusions', 500)
        for machine, expiry in temporary.items():
            if not isinstance(machine, str) or not re.fullmatch(r'[1-9][0-9]{0,18}', machine) or number(expiry) is None:
                raise VastError('Invalid temporary offline host exclusion', 500)
            if float(expiry) > time.time():
                blocked.add(positive_id(int(machine)))
    return sorted(blocked)


def offer_host_allowed(offer: dict, blocked: list[int]) -> bool:
    """Reject unidentified machines and blocked hosts before selection or rental."""
    machine = offer.get('machine_id')
    return type(machine) is int and machine > 0 and machine not in blocked


def can_remove_job(row: dict, worker: dict | None) -> bool:
    """Keep active work and unfinished standalone rental supervision reachable."""
    if row.get('kind') == 'worker' or (worker and worker.get('active_job') == row.get('id')):
        return False
    if row.get('status') not in TERMINAL | {'ready'}:
        return False
    if row.get('status') == 'ready' and row.get('lease_id'):
        # An unstarted job can retain its old lease after that rental ends.
        # Missing ownership or incomplete cleanup must still fail closed.
        return bool(worker and worker.get('id') == row['lease_id']
                    and worker.get('kind') == 'worker'
                    and worker.get('status') in TERMINAL
                    and worker.get('rental_state') == 'deletion_verified'
                    and not worker.get('active_job')
                    and row.get('rental_state') in ('none', 'deletion_verified'))
    return row.get('rental_state') in ('none', 'deletion_verified') or bool(row.get('lease_id'))


def preflight_local_metadata(store: JobStore, jobs: list[dict], resolve_missing: bool = True) -> None:
    """Validate all exported markets, resolving missing inception data locally when requested."""
    from backend.vast.vast_inception import ensure_local_inception, load_local_inception, required_markets
    from backend.vast.vast_market_cache import _load_local_markets, prepare_local_markets

    requirements = []
    for row in jobs:
        manifest = store.read(row['id'], 'input/manifest.json')
        required = required_markets(manifest, PROJECT / 'data/coindata')
        if set(required) != set(row.get('exchanges') or []):
            raise VastError('Prepared cloud exchange list changed; prepare the job again', 409)
        cache_times = manifest.get('public_market_cache_mtimes') or {}
        frozen = (manifest.get('metadata_snapshot') or {}).get('markets')
        if isinstance(frozen, dict):
            cache_times = {ex: item.get('fetched_at') for ex, item in frozen.items()}
        if cache_times:
            if (not isinstance(cache_times, dict) or set(cache_times) != set(required)
                    or any(type(stamp) not in (int, float) or not 0 <= time.time() - stamp < 86400
                           for stamp in cache_times.values())):
                raise VastError('Prepared market cache is invalid or expired; prepare fresh input before renting', 422)
        requirements.append((required, row.get('runtime', 'pb8')))
    loader = prepare_local_markets if resolve_missing else _load_local_markets
    snapshots = loader(sorted({exchange for required, _ in requirements for exchange in required}))
    for required, runtime in requirements:
        for exchange, coins in required.items():
            available = snapshots[exchange]['markets']
            for coin, symbol in coins.items():
                if symbol not in available:
                    raise VastError(
                        f'Local market metadata is missing {exchange}/{coin}; wait for the Market Data update', 422,
                    )
        (ensure_local_inception if resolve_missing else load_local_inception)(
            required, **({'runtime': runtime} if runtime != 'pb8' else {}))




def validated_rental_job_profiles(profiles: dict | None, allowed_ids: set[str], *, runtime='pb8') -> dict:
    """Bound and validate job-specific manual GPU overrides against the frozen waiting queue."""
    from backend.vast.vast_gpu_tuning import _validated_rental_gpu_profile
    if profiles is None:
        return {}
    if not isinstance(profiles, dict) or len(profiles) > 100:
        raise VastError('Invalid job GPU profile selection', 422)
    result = {}
    for identifier, profile in profiles.items():
        identifier = job_id(identifier)
        if identifier not in allowed_ids:
            raise VastError('A selected GPU profile job is no longer waiting in the queue', 409)
        if profile is None:
            raise VastError('Invalid job GPU profile selection', 422)
        try:
            result[identifier] = _validated_rental_gpu_profile(profile, runtime=runtime)
        except ValueError:
            raise VastError('Invalid job GPU profile selection', 422) from None
    return result

class CloudQueue:
    """Keep worker selection and queue controls separate from optimizer snapshots."""
    def __init__(self, store: JobStore | None = None):
        """Allow isolated storage in tests without import-time runtime reads."""
        self.store = store or JobStore()
        self.root = self.store.root

    def read(self) -> dict:
        """Read the private queue control record without following links."""
        path = self.root / 'queue.json'
        if not path.exists() and not path.is_symlink():
            return {'worker_id': None, 'selected_offer': None, 'paused': False, 'idle_seconds': -1}
        try:
            value = json.loads(read_regular_file_nofollow(path, self.root))
            if not isinstance(value, dict):
                raise ValueError('invalid')
            if value.get('worker_id'):
                job_id(value['worker_id'])
            return value
        except (OSError, ValueError, RuntimeError):
            raise VastError('Cloud queue state cannot be read', 500) from None

    def update(self, **changes) -> dict:
        """Merge queue controls with cross-process exclusion."""
        ensure_private_directory(self.root)
        with advisory_file_lock(self.root / '.queue-lock'):
            state = self.read()
            state.update(changes)
            write_json(self.root / 'queue.json', state)
            return state

    def worker(self) -> dict | None:
        """Return the current worker, including a verified closed rental."""
        identifier = self.read().get('worker_id')
        return self.store.read(identifier) if identifier else None

    def workers(self, *, active_only: bool = True) -> list[dict]:
        """Discover durable rentals, including legacy workers and pending cleanup."""
        return [row for row in self.store.list() if row.get('kind') == 'worker'
                and (not active_only or row.get('rental_state') not in ('none', 'deletion_verified'))]

    def worker_for(self, identifier: str | None) -> dict | None:
        """Resolve a job's actual rental instead of the last selected worker."""
        if not identifier:
            return self.worker()
        row = self.store.read(job_id(identifier))
        return row if row.get('kind') == 'worker' or self.read().get('worker_id') == identifier else None

    def set_host_block(self, machine_id: int, blocked: bool) -> list[int]:
        """Atomically change one exclusion without overwriting concurrent edits."""
        machine_id = positive_id(machine_id)
        if type(blocked) is not bool:
            raise VastError('Invalid host block action', 422)
        ensure_private_directory(self.root)
        with advisory_file_lock(self.root / '.queue-lock'):
            state = self.read()
            from backend.vast.vast_host_actions import host_state
            revision = host_state(state)['host_block_revision']
            machines = set(blocked_machine_ids(state, permanent_only=True))
            if blocked:
                machines.add(machine_id)
            else:
                machines.discard(machine_id)
            state['blocked_machine_ids'] = sorted(machines)
            state['host_block_revision'] = revision + 1
            write_json(self.root / 'queue.json', state)
            return state['blocked_machine_ids']

    def waiting(self, loop_id: str | None = None, *, authorization_id: str | None = None) -> list[dict]:
        """Use FIFO ordering for prepared cloud jobs, independently of local CPUs."""
        return sorted((row for row in self.store.list() if row.get('kind') not in {'worker', 'calibration'} and row['status'] == 'ready' and row.get('loop_id') == loop_id
                       and row.get('rental_authorization_id') == authorization_id),
                      key=lambda row: (row.get('created_at', 0), row['id']))

    def _resume_single_job_reservation(self, scope: dict, offer: dict, hours: float, budget: float) -> dict:
        """Under the queue lock, recover only an unpaid reservation that still owns its job."""
        identifier = single_job_worker_id(scope['id'])
        existing = self.store.read(identifier)
        if self.store.read(identifier, 'intent.json').get('job_authorization') != scope:
            raise VastError('Single-job worker belongs to another approval', 409)
        if existing['rental_state'] != 'none':
            return existing
        if self.store.read(identifier, 'intent.json').get('accepted_at') is not None:
            return self.store.start(identifier, offer, hours, budget)
        check_job_rental_settings(self, scope)
        if [row['id'] for row in self.waiting(authorization_id=scope['id'])] != [scope['job_id']]:
            raise VastError('The approved optimizer no longer belongs to this rental reservation', 409)
        control = self.store.read(scope['job_id'], 'control.json')
        if control.get('stop') or control.get('cleanup'):
            raise VastError('The approved optimizer was stopped before rental', 409)
        if not offer_host_allowed(offer, blocked_machine_ids(self.read())):
            raise VastError('GPU host is blocked or its machine ID is unavailable; review offers', 409)
        intent = self.store.read(identifier, 'intent.json')
        jobs = preflight_gpu_snapshots(self.store, worker_compatible_jobs(
            self.store, self.waiting(authorization_id=scope['id']),
            image=intent.get('image'), revision=intent.get('pb8_revision')), reject=True)
        if [row['id'] for row in jobs] != [scope['job_id']]:
            raise VastError('The approved cloud input is no longer compatible', 409)
        preflight_local_metadata(self.store, jobs)
        return self.store.start(identifier, offer, hours, budget)

    def start(self, offer: dict, hours: float, budget: float, idle_seconds: int, *, manual: bool = False,
              pool_authorization_id: str | None = None, calibration_id: str | None = None,
              calibration_watch_id: str | None = None, rental_gpu_profile: dict | None = None,
              rental_job_gpu_profiles: dict | None = None, loop_id: str | None = None,
              loop_owner: str | None = None, loop_limits: dict | None = None,
              replacement_authorization: dict | None = None,
              job_authorization: dict | None = None, runtime: str | None = None) -> dict:
        """Rent once for the queue; duplicate starts return the existing worker."""
        if replacement_authorization is not None and (not loop_id or manual or pool_authorization_id or calibration_id):
            raise VastError('Replacement authorization is restricted to its owning Loop', 409)
        scope = None
        if job_authorization is not None:
            if manual or loop_id or pool_authorization_id or calibration_id or replacement_authorization:
                raise VastError('Single-job authorization cannot be combined with another rental mode', 422)
            scope = validated_job_authorization(job_authorization)
            if scope['hours'] != hours or scope['budget'] != budget or idle_seconds != 0:
                raise VastError('Single-job rental limits differ from approval', 409)
            identifier = single_job_worker_id(scope['id'])
            with advisory_file_lock(self.root / '.queue-lock'):
                from backend.vast.vast_job_handover import reserved_worker
                reused = reserved_worker(self, scope)
                if reused:
                    return dict(reused, execution_phase=('provisioning'
                        if reused['job_handover']['status'] == 'committed' else 'waiting_handover'))
                if (self.root / 'jobs' / identifier).exists():
                    # Includes finished rentals: a repeated approval never rents again.
                    return self._resume_single_job_reservation(scope, offer, hours, budget)
                check_job_rental_settings(self, scope)
        def waiting_jobs():
            """Never widen an exact job approval to the shared waiting queue."""
            rows = self.waiting(loop_id, authorization_id=scope['id']) if scope else self.waiting(loop_id)
            if scope and [row['id'] for row in rows] != [scope['job_id']]:
                raise VastError('The approved cloud optimizer is no longer ready', 409)
            return [row for row in rows if row.get('runtime','pb8')==selected_runtime]
        from backend.vast.vast_worker_profiles import worker_profile
        selected_runtime=runtime
        if scope:
            owned_runtime=self.store.read(scope['job_id']).get('runtime','pb8')
            if runtime is not None and runtime!=owned_runtime:raise VastError('Approved job belongs to another runtime',409)
            selected_runtime=owned_runtime
        elif calibration_id:
            owned_runtime=self.store.read(job_id(calibration_id)).get('runtime','pb8')
            if runtime is not None and runtime!=owned_runtime:raise VastError('Calibration belongs to another runtime',409)
            selected_runtime=owned_runtime
        if selected_runtime is None:
            selected_runtime='pb8'
        profile=worker_profile(selected_runtime).require_published()
        worker_image,worker_revision=profile.image,profile.revision
        if type(idle_seconds) is not int or idle_seconds < -1:
            raise VastError('Idle timeout must be -1 for deadline retention or nonnegative whole seconds', 422)
        if rental_gpu_profile is not None:
            if not manual and replacement_authorization is None:
                raise VastError('Rental GPU overrides require a manual rental', 422)
            from backend.vast.vast_gpu_tuning import _validated_rental_gpu_profile
            try:
                rental_gpu_profile = _validated_rental_gpu_profile(rental_gpu_profile, runtime=selected_runtime)
            except ValueError:
                raise VastError('Invalid rental GPU profile', 422) from None
        if rental_job_gpu_profiles and not manual and replacement_authorization is None:
            raise VastError('Job GPU profile selections require a manual rental', 422)
        ensure_private_directory(self.root)
        if pool_authorization_id is not None:
            from backend.vast.vast_pool import rental_needed
            if not rental_needed(self, pool_authorization_id):
                raise VastError('GPU pool capacity or queue authorization changed', 409)
        # Public first-candle lookups may take time. Resolve them before holding
        # the queue lock so running workers can keep claiming and collecting jobs.
        with advisory_file_lock(self.root / '.queue-lock'):
            checked_inputs = {}
            current = self.worker()
            legacy_reuse = False
            if (scope is None and pool_authorization_id is None and loop_id is None and not manual and current
                    and current['rental_state'] not in ('none', 'deletion_verified')):
                from backend.vast.vast_jobs import SUPPORTED_RENTAL_IMAGE_REVISIONS
                intent = self.store.read(current['id'], 'intent.json')
                legacy_reuse = (intent.get('image') != worker_image and intent.get('image') in SUPPORTED_RENTAL_IMAGE_REVISIONS
                                and SUPPORTED_RENTAL_IMAGE_REVISIONS[intent['image']] == intent.get('pb8_revision'))
            if legacy_reuse:
                # This path returns an existing paid worker below, rather than
                # creating a current-image rental. Keep its previous preflight.
                preflight_jobs = worker_compatible_jobs(
                    self.store, waiting_jobs(), image=intent['image'],
                    revision=intent['pb8_revision']) if calibration_id is None else []
            elif calibration_id is None:
                preflight_jobs = preflight_gpu_snapshots(
                    self.store, worker_compatible_jobs(self.store, waiting_jobs(),image=worker_image,revision=worker_revision), checked_inputs=checked_inputs)
            else:
                preflight_jobs = preflight_gpu_snapshots(
                    self.store, [self.store.read(job_id(calibration_id))], reject=True, checked_inputs=checked_inputs)
        if preflight_jobs:
            preflight_local_metadata(self.store, preflight_jobs)
        with advisory_file_lock(self.root / '.queue-lock'):
            watch_record = self.read().get('calibration_watch')
            if watch_record is not None:
                from backend.vast.vast_calibration_watch import offer_matches, validated_watch
                watch = validated_watch(self)
                if calibration_watch_id != watch['id'] or calibration_id != watch['job_id']:
                    raise VastError('Waiting performance-test authorization changed; cancel it before another rental', 409)
                from backend.vast.vast_credentials import VastCredentialStore
                if VastCredentialStore(self.root).metadata()['generation'] != watch['credential_generation']:
                    raise VastError('Vast credentials changed; authorize the waiting test again', 409)
                if self.workers() or not offer_matches(watch, offer, blocked_machine_ids(self.read())):
                    raise VastError('Selected GPU no longer matches the waiting test', 409)
            elif calibration_watch_id is not None:
                raise VastError('Waiting performance-test authorization was cancelled', 409)
            current = self.worker()
            if scope:
                check_job_rental_settings(self, scope)
                from backend.vast.vast_job_handover import reserved_worker
                reused = reserved_worker(self, scope)
                if reused:
                    return dict(reused, execution_phase=('provisioning'
                        if reused['job_handover']['status'] == 'committed' else 'waiting_handover'))
                identifier = single_job_worker_id(scope['id'])
                if (self.root / 'jobs' / identifier).exists():
                    return self._resume_single_job_reservation(scope, offer, hours, budget)
            if pool_authorization_id is not None:
                from backend.vast.vast_pool import rental_needed
                if not rental_needed(self, pool_authorization_id):
                    raise VastError('GPU pool capacity or queue authorization changed', 409)
            elif scope is None and loop_id is None and current and current['rental_state'] not in ('none', 'deletion_verified') and not manual:
                if legacy_reuse and waiting_jobs() and not preflight_jobs:
                    raise VastError('Existing worker cannot run the waiting jobs; use a compatible pool rental or end it first', 409)
                if current.get('runtime','pb8')!=selected_runtime:
                    raise VastError('Existing rental belongs to another Passivbot generation; use its compatible worker or end the rental first.',409)
                return current
            active_workers = self.workers()
            if loop_id is not None:
                from backend.loops.pb8_loop_store import LoopStore, identifier, ACTIVE
                from api.vast import rental_preferences_for
                from backend.loops.loop_runtime import store_for_job
                loop = store_for_job(PROJECT, {'loop_runtime': 'v9' if selected_runtime == 'pb9' else 'v8'}).read(identifier(loop_owner), identifier(loop_id))
                frozen = loop['settings'].get('vast') or {}
                current_limits = rental_preferences_for(selected_runtime).from_queue(self.read()).model_dump()
                if replacement_authorization is not None:
                    from backend.loops.pb8_loop_gpu_replacement import validate_rental_authorization
                    operation, derived = validate_rental_authorization(self, loop, replacement_authorization, offer=offer)
                    if (hours != replacement_authorization['hours'] or budget != replacement_authorization['budget']
                            or idle_seconds != frozen.get('idle_seconds') or frozen != loop_limits
                            or len([row for row in active_workers if row['id'] != operation['worker_id']]) >= derived['max_rentals']
                            or [row['id'] for row in preflight_jobs] != [replacement_authorization['job_id']]):
                        raise VastError('GPU replacement rental inputs or capacity changed', 409)
                elif (loop['status'] not in ACTIVE or time.time() >= loop['deadline'] - 60
                        or frozen != loop_limits or hours != frozen.get('hours') or budget != frozen.get('budget')
                        or idle_seconds != frozen.get('idle_seconds')
                        or len(active_workers) >= min(frozen.get('max_rentals', 1), current_limits['max_rentals'])
                        or not offer.get('num_gpus') == 1
                        or not gpu_name_matches(offer.get('gpu_name', ''), frozen.get('gpu_name', ''))):
                    raise VastError('Loop rental authorization or resource limits changed', 409)
                from backend.loops.pb8_loop_rental_budget import require_rental_allowance
                require_rental_allowance(self, loop, budget, replacement_authorization=replacement_authorization)
            if manual and any(row.get('awaiting_queue_start') for row in active_workers):
                raise VastError('Start or end the reserved GPU rental before renting another', 409)
            if manual and any(row.get('offer_id') == offer.get('id') for row in active_workers):
                raise VastError('Selected GPU is already rented', 409)
            if not offer_host_allowed(offer, blocked_machine_ids(self.read())):
                raise VastError('GPU host is blocked or its machine ID is unavailable; refresh offers', 409)
            current_inputs = {}
            if calibration_id is not None:
                calibration_id = job_id(calibration_id)
                calibration = self.store.read(calibration_id)
                if calibration.get('kind') != 'calibration' or calibration.get('status') != 'ready':
                    raise VastError('GPU calibration is no longer ready to start', 409)
                jobs = preflight_gpu_snapshots(self.store, [calibration], reject=True, checked_inputs=current_inputs)
            else:
                jobs = preflight_gpu_snapshots(
                    self.store, worker_compatible_jobs(self.store, waiting_jobs(),image=worker_image,revision=worker_revision), checked_inputs=current_inputs)
                if [row['id'] for row in jobs] != [row['id'] for row in preflight_jobs]:
                    raise VastError('Cloud queue changed during local metadata preparation; retry rental', 409)
            if current_inputs != checked_inputs:
                raise VastError('Cloud inputs changed during local metadata preparation; retry rental', 409)
            job_profiles = validated_rental_job_profiles(
                rental_job_gpu_profiles, {row['id'] for row in jobs if row.get('kind') != 'calibration'},
                runtime=selected_runtime,
            )
            if replacement_authorization is not None and (
                    rental_gpu_profile != replacement_authorization.get('rental_gpu_profile')
                    or job_profiles != replacement_authorization.get('rental_job_gpu_profiles', {})):
                raise VastError('Replacement GPU profiles differ from their bound authorization', 409)
            if not jobs and not manual:
                raise VastError('Queue a cloud optimizer config first', 409)
            if jobs:
                preflight_local_metadata(self.store, jobs, calibration_id is not None)
                final_inputs = {}
                checked_jobs = preflight_gpu_snapshots(
                    self.store, jobs, reject=calibration_id is not None, checked_inputs=final_inputs)
                if len(checked_jobs) != len(jobs) or final_inputs != current_inputs:
                    raise VastError('Cloud inputs changed during local metadata preparation; retry rental', 409)
            identifier = (single_job_worker_id(scope['id']) if scope else
                          replacement_authorization['worker_id'] if replacement_authorization else uuid.uuid4().hex)
            existing = next((row for row in self.store.list() if row['id'] == identifier), None)
            if existing and replacement_authorization:
                reserved_intent = self.store.read(identifier, 'intent.json')
                if (existing.get('loop_id') != loop_id or existing.get('loop_owner') != loop_owner
                        or reserved_intent.get('gpu_replacement') != replacement_authorization
                        or reserved_intent.get('rental_gpu_profile') != rental_gpu_profile
                        or reserved_intent.get('rental_job_gpu_profiles', {}) != job_profiles):
                    raise VastError('Replacement worker reservation belongs to another operation', 409)
                return self.store.start(identifier, offer, hours, budget)
            from backend.vast.vast_offline import rental_policy
            policy = {} if loop_id or calibration_id else rental_policy(
                self.read(), managed=bool(pool_authorization_id or scope))
            self.store.publish({'id': identifier, 'kind': 'worker', 'offline_policy': policy, **({'runtime':'pb9'} if selected_runtime=='pb9' else {}), 'status': 'ready',
                       'rental_state': 'none', 'workers': max((1 if row.get('auto_cpu_workers') else row['workers'] for row in jobs), default=1),
                       'created_at': time.time(), 'generation': 0, 'idle_seconds': idle_seconds,
                       'awaiting_queue_start': manual, 'rental_gpu_profile': rental_gpu_profile,
                       'rental_job_gpu_profiles': job_profiles,
                       **({'job_authorization': scope} if scope else {}),
                       **({'queue_pause_generation': scope['queue_pause_generation']}
                          if scope and 'queue_pause_generation' in scope else {}),
                       **({'calibration_job_id': calibration_id} if calibration_id else {}),
                       **({'loop_id': loop_id, 'loop_owner': loop_owner, 'loop_runtime': 'v9' if selected_runtime == 'pb9' else 'v8'} if loop_id else {}),
                       **({'gpu_replacement_id': replacement_authorization['operation_id'],
                           'gpu_replacement_job': replacement_authorization['job_id']} if replacement_authorization else {})},
                intent={'id': identifier, 'image': worker_image, 'pb8_revision': worker_revision, 'runtime':selected_runtime,
                       'bundle_bytes': sum(row.get('input_bytes', 0) for row in jobs), 'job_count': len(jobs),
                       'rental_gpu_profile': rental_gpu_profile, 'rental_job_gpu_profiles': job_profiles,
                       **({'job_authorization': scope} if scope else {}),
                       **({'gpu_replacement': replacement_authorization} if replacement_authorization else {})})
            # Starting the local supervisor is not proof that Vast accepted a
            # rental. Keep a waiting calibration authorized until the worker
            # reports a real contract or a verified absence permits retry.
            started = self.store.start(identifier, offer, hours, budget)
            if loop_id is not None or scope:
                return started
            state = self.read()
            state.update(worker_id=identifier, selected_offer=offer,
                         paused=manual if not active_workers else state.get('paused', False),
                         idle_seconds=idle_seconds)
            write_json(self.root / 'queue.json', state)
            return started

    def set_rental_gpu_profile(self, identifier: str, profile: dict | None,
                               job_profiles: dict | None = None) -> dict:
        """Update a reserved manual rental before it claims any queue job."""
        from backend.vast.vast_gpu_tuning import _validated_rental_gpu_profile
        identifier = job_id(identifier)
        try:
            profile = _validated_rental_gpu_profile(profile, runtime=self.store.read(identifier).get('runtime', 'pb8'))
        except ValueError:
            raise VastError('Invalid rental GPU profile', 422) from None
        with advisory_file_lock(self.root / '.queue-lock'):
            worker = self.worker_for(identifier)
            if (not worker or worker.get('kind') != 'worker'
                    or worker.get('rental_state') in ('none', 'deletion_verified')
                    or not worker.get('awaiting_queue_start') or worker.get('active_job')):
                raise VastError('GPU profile can change only before this rental starts a job', 409)
            control = self.store.read(identifier, 'control.json')
            if control.get('stop') or control.get('cleanup'):
                raise VastError('GPU rental is stopping', 409)
            intent = self.store.read(identifier, 'intent.json')
            if not intent.get('offer'):
                raise VastError('Wait for Vast to confirm this rental', 409)
            if job_profiles is not None:
                compatible = worker_compatible_jobs(
                    self.store, self.waiting(), image=intent['image'], revision=intent['pb8_revision'])
                selected = validated_rental_job_profiles(
                    job_profiles, {row['id'] for row in compatible}, runtime=worker.get('runtime', 'pb8'),
                )
                intent['rental_job_gpu_profiles'] = selected
            intent['rental_gpu_profile'] = profile
            write_json(self.store.directory(identifier) / 'intent.json', intent)
            return self.store.update(identifier, rental_gpu_profile=profile,
                                     rental_job_gpu_profiles=intent.get('rental_job_gpu_profiles', {}))

    def remove_job(self, identifier: str) -> dict:
        """Remove a queue entry atomically while retaining snapshots and results."""
        identifier = job_id(identifier)
        with advisory_file_lock(self.root / '.queue-lock'):
            row = self.store.read(identifier)
            if row.get('deleted_at'):
                return {'id': identifier, 'deleted': True}
            if not can_remove_job(row, self.worker_for(row.get('lease_id'))):
                raise VastError('Stop the job and finish collection/cleanup before deleting it', 409)
            changes = {'deleted_at': time.time()}
            if row['status'] == 'ready':
                changes['status'] = 'cancelled'
            self.store.update(identifier, **changes)
            return {'id': identifier, 'deleted': True}

    def purge_job_history(self, identifier: str) -> dict:
        """Permanently remove an inactive job's complete retry lineage and history."""
        result = self.purge_job_histories([identifier])
        return {'id': result['requested_ids'][0], 'deleted': True,
                'purged_ids': result['purged_ids']}

    def purge_job_histories(self, identifiers: list[str]) -> dict:
        """Permanently remove multiple inactive retry lineages in one transaction."""
        requested = list(dict.fromkeys(job_id(identifier) for identifier in identifiers))
        if not requested:
            raise VastError('Choose at least one cloud job to delete', 422)
        with advisory_file_lock(self.root / '.queue-lock'):
            rows = self.store.list()
            by_id = {row['id']: row for row in rows}
            if any(identifier not in by_id or by_id[identifier].get('kind') == 'worker'
                   for identifier in requested):
                raise VastError('Cloud job not found', 404)
            lineage = set(requested)
            changed = True
            while changed:
                changed = False
                for row in rows:
                    parent = row.get('requeue_from')
                    if row.get('kind') != 'worker' and (row['id'] in lineage or parent in lineage):
                        before = len(lineage)
                        lineage.add(row['id'])
                        if parent in by_id and by_id[parent].get('kind') != 'worker':
                            lineage.add(parent)
                        changed = changed or len(lineage) != before
            for job_identifier in lineage:
                row = by_id[job_identifier]
                if not can_remove_job(row, self.worker_for(row.get('lease_id'))):
                    raise VastError('Stop every retry attempt and finish collection/cleanup before deleting its history', 409)
            from backend.vast.vast_snapshot import deletion_snapshots
            with deletion_snapshots(self.store, lineage):
                deleted_at = time.time()
                for job_identifier in lineage:
                    row = by_id[job_identifier]
                    changes = {'deleted_at': deleted_at}
                    if row['status'] == 'ready':
                        changes['status'] = 'cancelled'
                    self.store.update(job_identifier, **changes)
                staged = []
                for job_identifier in lineage:
                    directory = self.store.directory(job_identifier)
                    temporary = directory.with_name(f'.{job_identifier}.delete-{uuid.uuid4().hex}')
                    try:
                        os.replace(directory, temporary)
                    except OSError as exc:
                        raise VastError('Cloud job history could not be removed completely', 500) from exc
                    staged.append(temporary)
        # Snapshot cleanup can take minutes. Readers must never see a partially
        # removed job, and unrelated queue actions must not wait for its files.
        for directory in staged:
            try:
                shutil.rmtree(directory)
            except OSError as exc:
                raise VastError('Cloud job history could not be removed completely', 500) from exc
        return {'requested_ids': requested, 'deleted': True, 'purged_ids': sorted(lineage)}

    def recover_deleted_job_histories(self) -> tuple[list[str], int, list[str]]:
        """Purge legacy tombstones while an unfinished retry still needs its input."""
        staged: list[tuple[str, Path]] = []
        failed: list[str] = []
        with advisory_file_lock(self.root / '.queue-lock'):
            rows = self.store.list()
            by_id = {row['id']: row for row in rows}
            neighbors: dict[str, set[str]] = {identifier: set() for identifier in by_id}
            for row in rows:
                parent = row.get('requeue_from')
                if isinstance(parent, str) and parent in by_id:
                    neighbors[row['id']].add(parent)
                    neighbors[parent].add(row['id'])
            active_job_ids = {row.get('active_job') for row in rows
                              if row.get('kind') == 'worker' and row.get('active_job')}
            protected = {row['id'] for row in rows if row.get('kind') != 'worker' and (
                row.get('status') not in TERMINAL or not can_remove_job(
                    row, {'active_job': row['id']} if row['id'] in active_job_ids else None))}
            pending = list(protected)
            while pending:
                for identifier in neighbors[pending.pop()] - protected:
                    protected.add(identifier)
                    pending.append(identifier)
            candidates = [row['id'] for row in rows if row.get('kind') != 'worker'
                          and row.get('deleted_at') and row['id'] not in protected]
            retained = sum(row.get('kind') != 'worker' and bool(row.get('deleted_at'))
                           and row['id'] in protected for row in rows)
            from backend.vast.vast_snapshot import deletion_snapshots
            with deletion_snapshots(self.store, candidates):
                for identifier in candidates:
                    try:
                        directory = self.store.directory(identifier)
                        temporary = directory.with_name(f'.{identifier}.delete-{uuid.uuid4().hex}')
                        os.replace(directory, temporary)
                    except (OSError, VastError):
                        failed.append(identifier)
                    else:
                        staged.append((identifier, temporary))
        removed = []
        for identifier, directory in staged:
            try:
                shutil.rmtree(directory)
            except OSError:
                failed.append(identifier)
            else:
                removed.append(identifier)
        return removed, retained, failed

    def recover_orphaned_workers(self) -> tuple[list[str], list[str]]:
        """Remove verified-closed rentals no surviving job needs for its history."""
        staged: list[tuple[str, Path]] = []
        failed: list[str] = []
        with advisory_file_lock(self.root / '.queue-lock'):
            rows = self.store.list()
            referenced = {row.get('lease_id') for row in rows if row.get('kind') != 'worker'}
            current = self.read()
            for row in rows:
                identifier = row['id']
                if (row.get('kind') != 'worker' or row.get('rental_state') != 'deletion_verified'
                        or identifier in referenced):
                    continue
                if current.get('worker_id') == identifier:
                    current.update(worker_id=None, selected_offer=None)
                    write_json(self.root / 'queue.json', current)
                try:
                    directory = self.store.directory(identifier)
                    temporary = directory.with_name(f'.{identifier}.delete-{uuid.uuid4().hex}')
                    os.replace(directory, temporary)
                except (OSError, VastError):
                    failed.append(identifier)
                else:
                    staged.append((identifier, temporary))
        removed = []
        for identifier, directory in staged:
            try:
                shutil.rmtree(directory)
            except OSError:
                failed.append(identifier)
            else:
                removed.append(identifier)
        return removed, failed

    def recover_staged_deletions(self) -> tuple[int, list[str]]:
        """Finish confirmed history deletions left by a stopped API process."""
        folder = self.root / 'jobs'
        if not folder.exists():
            return 0, []
        if folder.is_symlink():
            raise VastError('Invalid cloud jobs directory', 500)
        removed, failed = 0, []
        for path in folder.iterdir():
            if not re.fullmatch(r'\.[0-9a-f]{32}\.delete-(?:[0-9a-f]{32}|interrupted)', path.name):
                continue
            if not path.is_dir() or path.is_symlink():
                failed.append(path.name)
                continue
            try:
                shutil.rmtree(path)
            except OSError:
                failed.append(path.name)
            else:
                removed += 1
        return removed, failed

    def action(self, action: str) -> dict:
        """Control queue scheduling without implicitly creating a replacement GPU."""
        with advisory_file_lock(self.root / '.queue-lock'):
            if action not in {'pause', 'resume', 'end', 'recover'}:
                raise VastError('Invalid cloud queue action', 422)
            workers = self.workers()
            if action == 'resume' and self.read().get('calibration_watch'):
                raise VastError('Cancel the waiting performance test before resuming ordinary GPU rentals', 409)
            if action == 'end' and self.read().get('calibration_watch'):
                from backend.vast.vast_calibration_watch import cancel_watch
                cancel_watch(self, self.read()['calibration_watch']['id'], 'Waiting test cancelled with GPU queue')
            if action in {'pause', 'resume'}:
                self.update(paused=action == 'pause', start_worker_id=None,
                    **({'queue_pause_generation': queue_pause_generation(self.read()) + 1}
                       if action == 'pause' else {}))
            if action == 'resume':
                # A manual Rent deliberately keeps the worker reserved.  Starting
                # the queue must always release that gate, even if a previous start
                # request had already changed only the queue's paused flag.
                for worker in workers:
                    scope = worker.get('job_authorization') or {}
                    self.store.update(worker['id'], awaiting_queue_start=False,
                        **({'queue_pause_generation': queue_pause_generation(self.read())}
                           if 'queue_pause_generation' in scope else {}))
            if action == 'end':
                state = self.read()
                preferences = dict(state.get('gpu_preferences') or {})
                preferences['auto_rent'] = False
                self.update(paused=True, pool_enabled=False, pool_authorization=None,
                            pool_error=None, gpu_preferences=preferences, start_worker_id=None,
                            queue_pause_generation=queue_pause_generation(state) + 1)
                for worker in workers:
                    self.store.control(worker['id'], 'stop')
            if action in {'resume', 'recover', 'end'}:
                for worker in workers:
                    self.store.launch_service(worker['id'], 'guard')
                    self.store.launch_service(worker['id'], 'run')
            if action in {'resume', 'recover'} and self.read().get('pool_enabled'):
                from backend.vast.vast_pool import launch_pool
                launch_pool(self)
            return self.read()

    def worker_action(self, identifier: str, action: str) -> dict:
        """Start or release exactly one rental without changing unrelated GPUs."""
        identifier = job_id(identifier)
        if action not in {'start', 'end', 'replace'}:
            raise VastError('Invalid GPU action', 422)
        with advisory_file_lock(self.root / '.queue-lock'):
            worker = self.worker_for(identifier)
            if worker and action == 'end' and (worker.get('single_job_replacement') or {}).get('status') == 'pending':
                self.store.update(identifier, single_job_replacement=dict(worker['single_job_replacement'], status='cancelled'))
                if worker.get('rental_state') == 'deletion_verified':
                    return self.store.read(identifier)
            if not worker or worker.get('rental_state') in ('none', 'deletion_verified'):
                raise VastError('GPU rental is no longer active', 409)
            state = self.read()
            if action == 'start':
                scope = worker.get('job_authorization') or {}
                independent = 'queue_pause_generation' in scope
                self.store.update(identifier, awaiting_queue_start=False, idle_since=None,
                    **({'queue_pause_generation': queue_pause_generation(state)} if independent else {}))
                if worker.get('awaiting_queue_start') and not independent:
                    # Resume scheduling, but let the selected GPU claim first.
                    self.update(paused=False, start_worker_id=identifier)
            else:
                replacing = action == 'replace'
                preferences = state.get('gpu_preferences') or {}
                single = bool(worker.get('job_authorization')) and not worker.get('loop_id')
                if replacing and single:
                    from backend.vast.vast_single_job import prepare_replacement
                    self.store.update(identifier, single_job_replacement=prepare_replacement(self, worker))
                elif replacing and not (state.get('pool_enabled') and preferences.get('auto_rent')):
                    raise VastError('Enable Auto rent & start before replacing a GPU automatically', 409)
                elif not replacing and worker.get('single_job_replacement'):
                    self.store.update(identifier, single_job_replacement=dict(worker['single_job_replacement'], status='cancelled'))
                if state.get('start_worker_id') == identifier:
                    self.update(start_worker_id=None)
                active_job = worker.get('active_job')
                self.store.update(identifier, replacement_requested=replacing,
                                  replacement_job=active_job if replacing else None)
                self.store.control(identifier, 'stop')
            self.store.launch_service(identifier, 'guard')
            self.store.launch_service(identifier, 'run')
            if action == 'replace':
                from backend.vast.vast_pool import launch_pool
                launch_pool(self)
            return self.store.read(identifier)


class _ReplacementDispatch(NamedTuple):
    """Bind an unlocked input check to the exact Loop, native job and generation."""
    record: dict
    job: dict
    native: dict


def worker_step(queue: CloudQueue, identifier: str, *, now: float | None = None) -> str | None:
    """Verify replacement inputs without locks, then serialize the final claim with controls."""
    pending = _worker_step_locked(queue, identifier, now=now)
    if not isinstance(pending, _ReplacementDispatch):
        worker = queue.store.read(identifier)
        if (worker.get('job_handover') or {}).get('status') in {'reserved', 'renewing'}:
            from backend.vast.vast_job_handover import advance
            advance(queue, identifier)
            return None
        if (worker.get('rental_state') == 'deletion_verified'
                and (worker.get('single_job_replacement') or {}).get('status') == 'pending'):
            from backend.vast.vast_pool import launch_pool
            launch_pool(queue)
        return pending
    from backend.loops.pb8_loop_backend import LoopBackend
    from backend.loops.pb8_loop_store import LoopStore
    from backend.loops.loop_runtime import store_for_job
    loops = store_for_job(PROJECT, {'loop_runtime': pending.record.get('runtime', 'v9' if str(pending.record.get('initial_config', {}).get('config_version', '')).startswith('v9.') else 'v8')})
    # Data scans must allow Pause/Stop, storage pauses and the independent
    # provider guard to progress. They do not authorize a subsequent claim.
    LoopBackend(PROJECT, loops, runtime='v9' if str(pending.record.get('initial_config', {}).get('config_version', '')).startswith('v9.') else 'v8').verify_replacement_input(pending.record, pending.job)
    # Match the paid Create guard: Loop before Queue. Never acquire the Loop
    # transaction lock while retaining the first pass's Queue lock.
    with advisory_file_lock(loops.path(pending.record['owner'], pending.record['id'])):
        return _worker_step_locked(queue, identifier, now=time.time(), verified=pending)


def _worker_step_locked(queue: CloudQueue, identifier: str, *, now: float | None = None,
                        verified: _ReplacementDispatch | None = None) -> str | _ReplacementDispatch | None:
    """Re-read scheduling state under Queue ownership; defer slow replacement verification."""
    now = time.time() if now is None else now
    store = queue.store
    with advisory_file_lock(queue.root / '.queue-lock'):
        worker = store.read(identifier)
        control = store.read(identifier, 'control.json')
        if verified is not None and (worker.get('loop_id') != verified.record['id']
                or worker.get('loop_owner') != verified.record['owner']):
            return None
        if worker['rental_state'] == 'deletion_verified':
            if queue.read().get('start_worker_id') == identifier:
                queue.update(start_worker_id=None)
            missing = worker.get('rental_end_reason') == 'provider_instance_missing'
            from backend.vast.vast_job_runner import uncreated_rental_message
            creation_message = uncreated_rental_message(worker)
            replacement_job = worker.get('replacement_job') if worker.get('replacement_requested') else None
            if replacement_job:
                try:
                    replacement = store.read(job_id(replacement_job))
                except VastError as exc:
                    if exc.status not in (400, 404, 422):
                        raise
                    replacement = {}
                    plan = worker.get('single_job_replacement') or {}
                    if plan.get('status') == 'pending':
                        store.update(identifier, single_job_replacement=dict(plan, status='blocked',
                            error='Replacement input is missing or unreadable; no new rental was started'))
                    from backend.core.logging_helpers import human_log
                    human_log(SERVICE, 'Replacement input unavailable after verified GPU deletion', level='WARNING')
                if replacement.get('lease_id') == identifier and not replacement.get('final_collected'):
                    try:
                        store.reset_unstarted_for_replacement(replacement_job, identifier)
                    except VastError:
                        # Any existing result remains available and requires an explicit requeue.
                        store.update(replacement_job, error='GPU replaced; existing optimizer progress was preserved. Requeue explicitly to start a fresh run.')
            known_jobs, unreadable = store.list_with_errors()
            for job in known_jobs:
                # The inventory is only a candidate list. Recover may finish or
                # the lease may change before this transaction obtains State.
                with advisory_file_lock(store.directory(job['id']) / '.state-lock'):
                    current = store.read(job['id'])
                    if current.get('lease_id') != identifier or current['status'] in TERMINAL or current['status'] == 'ready':
                        continue
                    stopped = control['stop'] or store.read(job['id'], 'control.json')['stop']
                    message = ('Raw results saved locally; result import needs retry' if current.get('final_collected') else
                               creation_message if creation_message else
                               'Vast.ai instance disappeared; the last local snapshot remains available' if missing else
                               'Rental ended; the last local snapshot remains available')
                    if worker.get('offline_job') == job['id']:
                        stopped = True
                        message = ('Slow upload. Host excluded for 24 hours. Rental ended.'
                                   if worker.get('replacement_reason') == 'slow_upload' else
                                   'Host offline. Rental ended. Last local snapshot retained.')
                    store.update(job['id'], status='cancelled' if stopped and not current.get('final_collected') else 'failed', error=message)
            if (missing or creation_message) and not queue.read().get('pool_enabled'):
                queue.update(paused=True)
            store.update(identifier, status='failed' if missing or creation_message else 'completed', active_job=None,
                         replacement_requested=False, replacement_job=None,
                         inventory_error='Some job records remain unreadable' if unreadable else None)
            return None
        active = worker.get('active_job')
        if not active:
            inventory, unreadable = store.list_with_errors()
            claimed = [row for row in inventory if row.get('lease_id') == identifier and row['status'] not in TERMINAL and row['status'] != 'ready']
            if len(claimed) > 1:
                raise VastError('Multiple unfinished jobs claim this worker; inspection required', 409)
            if claimed:
                # Restore an existing durable association, never a new lease.
                # A foreign unreadable record must not skip result collection
                # just because the worker's active_job pointer was lost.
                active = claimed[0]['id']
                store.update(identifier, active_job=active)
            elif unreadable:
                # No known unfinished work to collect. Keep stop/deadline
                # handling reachable, but never infer capacity for a new job.
                if control['stop'] or control['cleanup'] or now >= worker['deadline'] - 240:
                    store.control(identifier, 'cleanup')
                    return None
                raise IncompleteJobStore(unreadable)
        if active and store.read(job_id(active))['status'] not in TERMINAL:
            return active
        if active:
            store.update(identifier, active_job=None)
            worker = store.read(identifier)
        if worker.get('provider_status') == 'offline' and not control['stop'] and not control['cleanup']:
            return None  # Never assign new work to a disconnected host.
        from backend.vast.vast_job_handover import reserve
        if reserve(queue, worker, now=now):
            return None
        if control['stop'] or control['cleanup'] or now >= worker['deadline'] - 240:
            store.control(identifier, 'cleanup')
            return None
        if (worker.get('loop_handover') or {}).get('status') == 'collecting':
            # Preserve this paid GPU during old-job collection and API restarts.
            # Deadline, budget and explicit cleanup above still take precedence.
            store.update(identifier, idle_since=None)
            return None
        if worker.get('awaiting_queue_start'):
            store.update(identifier, status='reserved', idle_since=None)
            return None
        state = queue.read()
        retain_loop_worker = False
        calibration_job_id = worker.get('calibration_job_id')
        if calibration_job_id:
            calibration = store.read(job_id(calibration_job_id))
            if calibration.get('status') in TERMINAL:
                store.control(identifier, 'cleanup')
                return None
            candidates = [calibration] if calibration.get('status') == 'ready' else []
        else:
            preferred = state.get('start_worker_id')
            if worker.get('loop_id'):
                from backend.loops.pb8_loop_store import LoopStore, ACTIVE
                try:
                    from backend.loops.loop_runtime import store_for_job
                    loop = store_for_job(PROJECT, worker).read(worker['loop_owner'], worker['loop_id'])
                    allowed = loop['status'] in ACTIVE and now < loop['deadline'] - 60
                    # Validation and AI decisions are part of the same rental workflow.
                    from backend.loops.pb8_loop_gpu_replacement import open_replacement
                    allowed = allowed and not open_replacement(loop)
                    retain_loop_worker = ((allowed and loop['status'] == 'running')
                        or loop['status'] in {'paused', 'replacing_gpu'} and bool(open_replacement(loop)))
                except (OSError, ValueError, KeyError):
                    allowed = False
                    loop = {}
                candidates = queue.waiting(worker['loop_id']) if allowed and not worker.get('deadline_request') else []
                # The interrupted input and its paid replacement lease are an
                # exclusive pair. Other parallel workers/jobs keep their leases.
                reserved_jobs = {job.get('backend', {}).get('id'): operation.get('worker_id')
                    for operation in (loop.get('gpu_replacements') or {}).values()
                    for job in loop.get('jobs', []) if job['operation'] == operation.get('successor') and job.get('backend')
                    and job['status'] not in TERMINAL}
                reserved_job = worker.get('gpu_replacement_job')
                if reserved_job and reserved_job not in reserved_jobs:
                    reserved_job = None
                candidates = [job for job in candidates
                    if reserved_jobs.get(job['id'], identifier) == identifier
                    and (not reserved_job or reserved_job == job['id'])]
            else:
                scope = worker.get('job_authorization')
                if scope is not None:
                    scope = validated_job_authorization(scope)
                    from backend.vast.vast_deadline import effective_intent
                    if effective_intent(store, identifier, store.read(identifier, 'intent.json')).get('job_authorization') != scope:
                        raise VastError('Single-job rental authorization changed', 409)
                    paused = (queue_pause_generation(worker) != queue_pause_generation(state)
                              if 'queue_pause_generation' in scope else state.get('paused'))
                    candidates = ([] if paused or worker.get('deadline_request') else
                                  [job for job in queue.waiting(authorization_id=scope['id']) if job['id'] == scope['job_id']])
                else:
                    candidates = ([] if state.get('paused') or worker.get('deadline_request')
                                  or (preferred and preferred != identifier) else queue.waiting())
        if candidates:
            from backend.vast.vast_deadline import effective_intent
            intent = effective_intent(store, identifier, store.read(identifier, 'intent.json'))
            from backend.vast.vast_jobs import SUPPORTED_RENTAL_IMAGE_REVISIONS
            if (intent.get('image') not in SUPPORTED_RENTAL_IMAGE_REVISIONS
                    or SUPPORTED_RENTAL_IMAGE_REVISIONS[intent['image']] != intent.get('pb8_revision')):
                raise VastError('Unsupported worker image/revision', 422)
            if (intent.get('image'), intent.get('pb8_revision')) == (IMAGE, REVISION):
                candidates = preflight_gpu_snapshots(store, candidates)
            for candidate in worker_compatible_jobs(
                    store, candidates, image=intent['image'], revision=intent['pb8_revision']):
                if verified is not None and (candidate['id'] != verified.native['id']
                        or worker.get('gpu_replacement_job') != candidate['id']):
                    continue  # Never substitute another queued input for a stale preflight.
                if worker.get('gpu_replacement_job') == candidate['id']:
                    preserved = next(job for job in loop['jobs'] if (job.get('backend') or {}).get('id') == candidate['id'])
                    if verified is None:
                        return _ReplacementDispatch(loop, preserved, candidate)
                    from backend.loops.pb8_loop_store import digest
                    operation = (loop.get('gpu_replacements') or {}).get(preserved.get('gpu_replacement_successor'))
                    inputs = [preserved.get(key) for key in ('config', 'overrides', 'optimizer_start', 'optimizer_archive')]
                    checked = [verified.job.get(key) for key in ('config', 'overrides', 'optimizer_start', 'optimizer_archive')]
                    if (loop['control_generation'] != verified.record['control_generation']
                            or loop['fingerprint'] != verified.record['fingerprint']
                            or loop['initial_config'] != verified.record['initial_config']
                            or preserved['operation'] != verified.job['operation'] or inputs != checked
                            or not operation or operation['step'] != 'done'
                            or operation['worker_id'] != identifier or operation['successor'] != preserved['operation']
                            or operation['input_digest'] != digest(inputs)
                            or candidate.get('loop_owner') != loop['owner'] or candidate.get('loop_id') != loop['id']
                            or candidate.get('loop_operation') != preserved['operation']
                            or candidate.get('generation', 0) != verified.native.get('generation', 0)):
                        return None
                if not candidate.get('auto_cpu_workers') and candidate['workers'] > worker.get('allocated_cpus', worker['workers']):
                    store.update(candidate['id'], error='Waiting for a worker with enough allocated CPU cores')
                    continue
                expected = (2 * candidate.get('input_bytes', 0) / 1e9 * intent['offer']['download_gb_usd']
                            + 3 * intent['offer']['upload_gb_usd'])
                used = worker.get('transfer_reserved_used', 0)
                if used + expected > intent['transfer_reserve_usd'] + 1e-9:
                    from backend.vast.vast_deadline import request_transfer_reserve
                    target = max(.05, used + expected)
                    previous = worker.get('auto_reserve_target')
                    if worker.get('deadline_protocol') in (2, 3) and not (worker.get('deadline_error') and previous == target):
                        try:
                            request_transfer_reserve(queue, identifier, intent['transfer_reserve_usd'], target)
                        except VastError as exc:
                            from backend.core.logging_helpers import human_log
                            error = 'Waiting: transfer reserve cannot be increased: ' + str(exc)
                            if candidate.get('error') != error:
                                human_log(SERVICE, error, level='WARNING')
                            store.update(candidate['id'], error=error)
                        else:
                            store.update(candidate['id'], error='Waiting for worker confirmation of transfer reserve; rental time will shorten within the same budget')
                            store.update(identifier, auto_reserve_target=target, idle_since=None)
                            return None
                    else:
                        store.update(candidate['id'], error='Waiting: insufficient transfer reserve. Adjust Transfer reserve/Budget in the rental card; this worker cannot confirm an automatic adjustment.')
                    continue
                from backend.optimize.optimize_convergence import cloud_preferences, validate_config
                intent_path = store.directory(candidate['id']) / 'intent.json'
                try:
                    intent_path.lstat()
                except FileNotFoundError:
                    # Existing native jobs may predate per-job convergence settings.
                    job_convergence = None
                else:
                    job_convergence = store.read(candidate['id'], 'intent.json').get('convergence_config')
                try:
                    if worker.get('job_authorization') is not None:
                        convergence_config = validated_job_authorization(worker['job_authorization'])['convergence']
                    elif job_convergence is not None:
                        convergence_config = validate_config(job_convergence, runtime=candidate.get('runtime', 'pb8'))
                    else:
                        convergence_config = cloud_preferences(state, candidate.get('runtime', 'pb8'))
                except ValueError as exc:
                    from backend.core.logging_helpers import human_log
                    error = 'Waiting: invalid stagnation settings: ' + str(exc)
                    if candidate.get('error') != error:
                        human_log(SERVICE, error, level='WARNING')
                    store.update(candidate['id'], error=error)
                    continue
                with ExitStack() as claim:
                    if verified is not None:
                        # Controls and provider observations use their own short
                        # transactions even while Queue/Loop ownership is held.
                        directories = sorted((store.directory(identifier), store.directory(candidate['id'])))
                        for lock_name in ('.control-lock', '.state-lock'):
                            for directory in directories:
                                claim.enter_context(advisory_file_lock(directory / lock_name))
                        fresh_worker = store.read(identifier)
                        fresh_native = store.read(candidate['id'])
                        now = time.time()
                        if (now >= loop['deadline'] - 60 or now >= fresh_worker['deadline'] - 240
                                or fresh_worker.get('rental_state') != 'active' or fresh_worker.get('deadline_request')
                                or fresh_worker.get('gpu_replacement_job') != candidate['id']
                                or fresh_native['status'] != 'ready'
                                or fresh_native.get('generation', 0) != verified.native.get('generation', 0)
                                or any(store.read(target, 'control.json').get(key)
                                       for target in (identifier, candidate['id']) for key in ('stop', 'cleanup'))):
                            return None
                    store.update(candidate['id'], lease_id=identifier, dispatch_at=now, status='provisioning', error=None,
                                 convergence_config=convergence_config, setup_started_at=None,
                                 **({'rental_worker_id': identifier, 'handover_worker_id': None,
                                     'rental_allocation': worker['rental_segment'], 'start_dispatch': 'accepted'}
                                    if (worker.get('rental_segment') or {}).get('job_id') == candidate['id'] else {}))
                    store.update(identifier, active_job=candidate['id'], idle_since=None, offline_seconds=0,
                                 first_upload_job=worker.get('first_upload_job') or candidate['id'],
                                 transfer_reserved_used=used + expected, status='provisioning', awaiting_queue_start=False)
                    if state.get('start_worker_id') == identifier:
                        queue.update(start_worker_id=None)
                    return candidate['id']
        if worker.get('deadline_request'):
            return None
        if retain_loop_worker:
            store.update(identifier, status='reserved', idle_since=None)
            return None
        idle_since = worker.get('idle_since')
        if idle_since is None:
            idle_since = now
        store.update(identifier, status='paused' if state.get('paused') else 'idle', idle_since=idle_since)
        idle_seconds = worker.get('idle_seconds', -1)
        if idle_seconds >= 0 and now - idle_since >= idle_seconds:
            store.control(identifier, 'cleanup')
        return None


def worker_loop(store: JobStore, identifier: str) -> None:
    """Reuse one supervised instance across sequential isolated optimizer jobs."""
    from backend.vast.vast_job_runner import run_loop
    queue = CloudQueue(store)
    last_idle_observation = 0.0
    while True:
        try:
            next_job = worker_step(queue, identifier)
        except IncompleteJobStore:
            # Keep the controller alive so repair and future deadlines are seen.
            time.sleep(2)
            continue
        worker = store.read(identifier)
        if worker['rental_state'] == 'deletion_verified' or store.read(identifier, 'control.json')['cleanup']:
            return
        if next_job:
            run_loop(store, next_job, lease_id=identifier)
            result = store.read(next_job)
            if (result['status'] == 'failed' and not result.get('final_collected')
                    and store.read(identifier).get('offline_job') != next_job):
                queue.update(paused=True)
        else:
            if worker.get('instance_id') and time.time() - last_idle_observation >= 15:
                from backend.vast.vast_credentials import VastCredentialStore
                from backend.vast.vast_job_runner import owned_instance
                from backend.vast.vast_provider import VastClient
                from backend.vast.vast_runtime_metrics import observe_optimizer, sample_metrics
                from backend.vast.vast_transfer import WorkerConnection
                try:
                    intent = store.read(identifier, 'intent.json')
                    client = VastClient(VastCredentialStore(store.root).secrets()['api_key'])
                    row = owned_instance(client, intent)
                    if row is not None and row.get('actual_status') == 'running':
                        connection = WorkerConnection(store, identifier, row)
                        connection.bootstrap(client)
                        observation = observe_optimizer(connection, store, identifier)
                        if observation is not None:
                            sample_metrics(connection, store, identifier)
                except Exception:
                    import traceback
                    from backend.core.logging_helpers import human_log
                    human_log(SERVICE, 'Idle GPU optimizer observation temporarily unavailable', level='WARNING',
                              meta={'traceback': traceback.format_exc()})
                last_idle_observation = time.time()
            if worker.get('instance_id') and worker.get('awaiting_queue_start'):
                from backend.vast.vast_credentials import VastCredentialStore
                from backend.vast.vast_provider import VastClient
                from backend.vast.vast_provisioning_log import collect_provisioning_log
                from backend.core.logging_helpers import human_log
                try:
                    client = VastClient(VastCredentialStore(store.root).secrets()['api_key'])
                    collect_provisioning_log(store, identifier, client, worker['instance_id'])
                except Exception:
                    human_log(SERVICE, 'Reserved GPU provisioning log temporarily unavailable', level='WARNING')
            time.sleep(5)
