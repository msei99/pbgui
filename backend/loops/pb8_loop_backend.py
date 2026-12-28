"""Owned PB8 optimizer/backtest jobs and scoped Vast rentals for loop experiments."""
from __future__ import annotations

import copy
from contextlib import contextmanager
from contextvars import ContextVar
import hashlib
import re
from pathlib import Path
import time

from fastapi import HTTPException

from backend.loops.pb8_loop_store import digest, evaluate, validate_change, apply_run_limit, windows, configured_direction, fresh_optimizer_config, apply_hsl_policy, validate_hsl_policy
from backend.core.file_lock import advisory_file_lock

SERVICE = 'PB8Loop'

# Scoped to a single controller pass. asyncio.to_thread copies this context.
validation_digests = ContextVar('validation_digests', default=None)


@contextmanager
def _backtest_time(record, job, phase):
    """Measure one local step without logging input configs, commands or credentials."""
    from backend.core.logging_helpers import human_log
    started = time.monotonic()
    success = False
    try:
        yield
        success = True
    finally:
        human_log(SERVICE, 'Loop backtest timing', level='INFO', meta={
            'loop_id': record.get('id'), 'operation': job.get('operation'), 'phase': phase,
            'queue_id': (job.get('backend') or {}).get('id'),
            'seconds': round(time.monotonic() - started, 4), 'success': success,
        })


def migrate_loop_bundle(bundle):
    """Normalize a captured input through native PB8 without writing its source."""
    from backend.loops.loop_runtime import native
    if native(bundle.get('config')):
        from backend.loops.pb9_loop_policy import bundle as native_bundle
        return native_bundle(bundle)
    from tempfile import TemporaryDirectory
    from api import optimize_v8 as opt
    from backend.pb8.pb8_config import PB8ConfigurationError, preview_pb8_hsl_migration, save_prepared_pb8_config

    config = copy.deepcopy(bundle['config'])
    if bundle.get('migration_unresolved'):
        raise ValueError('Starting config requires an explicit HSL choice: '
                         + ', '.join(bundle['migration_unresolved']))
    overrides = opt._resolve_override_payloads(config, bundle.get('override_configs'), None)
    with TemporaryDirectory(prefix='pbgui-loop-migration-') as temporary:
        path = Path(temporary) / 'optimize.json'
        opt._write_override_payloads(path.parent, overrides)
        save_prepared_pb8_config(config, path)
        try:
            # Run the native migration directly; a temporary snapshot must not
            # inherit a prepared-config cache entry from writing the input.
            prepared = preview_pb8_hsl_migration(path, {})
        except PB8ConfigurationError as exc:
            if getattr(exc, 'retryable', False):
                raise HTTPException(status_code=getattr(exc, 'status_code', 503), detail=str(exc)) from exc
            raise ValueError(str(exc)) from exc
        if prepared.get('migration_unresolved'):
            raise ValueError('Starting config requires an explicit HSL choice: '
                             + ', '.join(prepared['migration_unresolved'])
                             + '. Open the PB8 starting config, select its HSL policy and Save.')
        config = prepared['config']
        overrides = opt._load_override_payloads(config, path.parent)
    return {'config': config, 'override_configs': overrides}


def normalize_suite_coins(config):
    """Mirror a disabled side's coin selection without changing trading direction."""
    if not config.get('backtest', {}).get('suite_enabled'):
        return
    approved = config.get('live', {}).get('approved_coins')
    if not isinstance(approved, dict) or approved.get('long') == approved.get('short'):
        return
    direction = configured_direction(config)
    if direction == 'both':
        raise ValueError('PB8 Suite requires identical live.approved_coins.long and .short lists. '
                         'Both directions are active; select a common coin universe before starting.')
    disabled = 'short' if direction == 'long' else 'long'
    approved[disabled] = copy.deepcopy(approved.get(direction, []))


class LoopBackend:
    """Use existing managed PB8 APIs without modifying a user's source configuration."""
    def __init__(self, root, store, *, runtime="v8"):
        from backend.loops.loop_runtime import LoopRuntime
        self.profile = LoopRuntime(runtime)
        self.root = Path(root)
        self.store = store

    def initial(self, name, settings, bundle=None):
        """Resolve a managed input bundle and apply explicit user goal selections."""
        opt = self.profile.api()
        opt._validate_name(name)
        path = opt._config_file(name)
        if bundle is None:
            if not path.is_file() or path.is_symlink():
                raise ValueError('Select an existing PB8 optimizer configuration')
            bundle = opt.get_config(name, session=None)
        bundle = migrate_loop_bundle(bundle)
        config, overrides = bundle['config'], bundle['override_configs']
        if settings['execution'] == 'vast':
            from backend.vast.vast_jobs import REVISION
            # This immutable worker revision supports only schema v8.4.0.
            # Do not rent it for a newly migrated, incompatible local snapshot.
            version = config.get('config_version')
            if (REVISION == '7b639e1180fa6bfe02e110429d4f931933c73089' and version
                    and tuple(int(part) for part in version.removeprefix('v').split('.')) > (8, 4, 0)):
                raise ValueError(f'Vast.ai worker supports schema v8.4.0, but the migrated starting config uses {version}. '
                                 'Update the Vast.ai worker image before queuing, or use Local CPU/GPU. Save remains available.')
        config = apply_run_limit(settings, config)
        config.setdefault('optimize', {})['backend'] = 'pymoo' if settings['execution'] == 'cpu' else 'gpu'
        config.setdefault('pbgui', {})['execution'] = 'vast' if settings['execution'] == 'vast' else 'local'
        config = fresh_optimizer_config(config)
        if self.profile.native:
            from backend.loops.pb9_loop_policy import initial_goals, default_gpu_policy
            initial_goals(config, settings)
            default_gpu_policy(config, settings)
        else:
            goals = settings['goals']
            use_config = goals['direction'] == 'config'
            direction = configured_direction(config) if use_config else goals['direction']
            total = goals.get('positions')
            counts = goals.get('positions_by_side') or {}
            if counts and direction != 'both' and counts.get('short' if direction == 'long' else 'long'):
                raise ValueError('Position split conflicts with the direction of the starting config')
            if total is not None and not counts:
                counts = {'long': total, 'short': 0} if direction == 'long' else (
                         {'long': 0, 'short': total} if direction == 'short' else {'long': (total + 1) // 2, 'short': total // 2})
            for side in ('long', 'short'):
                active = direction in {'both', side}
                risk = config['bot'][side].setdefault('risk', {})
                if (not active and not use_config) or side in counts:
                    capacity = counts.get(side, 0) if active else 0
                    risk['n_positions'] = capacity
                    config['optimize'].setdefault('bounds', {}).setdefault(side, {}).setdefault('risk', {})['n_positions'] = [capacity, capacity]
                    config['optimize'].setdefault('fixed_runtime_overrides', {}).pop(f'bot.{side}.risk.n_positions', None)
                if not active and not use_config:
                    risk['total_wallet_exposure_limit'] = 0
                    config['optimize'].setdefault('bounds', {}).setdefault(side, {}).setdefault('risk', {})['total_wallet_exposure_limit'] = [0, 0]
                if goals.get('coins'):
                    if not isinstance(config['live'].get('approved_coins'), dict):
                        config['live']['approved_coins'] = {}
                    config['live'].setdefault('approved_coins', {})[side] = goals['coins'] if active else []
        config, overrides = apply_hsl_policy(settings, config, overrides)
        if not self.profile.native:
            normalize_suite_coins(config)
        from backend.loops.pb8_loop_store import validate_cloud_loop_config
        validate_cloud_loop_config(config, settings['execution'])
        from backend.ai.ai_loop_search_limits import exposure_ceiling, validate_exposure_ceiling
        validate_exposure_ceiling(config, exposure_ceiling(settings))
        runtime = opt.pb8_runtime_status()
        if not runtime.get('ready'):
            raise ValueError(self.profile.label + ' runtime is not ready')
        if settings['execution'] == 'gpu':
            if bundle is None:
                opt._validate_optimize_backend(config, base_config_path=str(path))
            else:
                # Preflight the captured overrides, including when the source was deleted.
                from tempfile import TemporaryDirectory
                from backend.pb8.pb8_config import save_prepared_pb8_config
                with TemporaryDirectory(prefix='pbgui-loop-preflight-') as temporary:
                    destination = Path(temporary) / 'optimize.json'
                    opt._write_override_payloads(destination.parent, overrides)
                    if self.profile.native:
                        opt.native.write(destination, config)
                    else:
                        save_prepared_pb8_config(config, destination)
                    opt._validate_optimize_backend(config, base_config_path=str(destination))
        from backend.optimize.scenario_windows import build_validation_plan
        plan = build_validation_plan(config)
        holdouts = copy.deepcopy((plan or {}).get('holdout_scenarios') or [])
        for holdout in holdouts:
            for key in ('exchanges', 'starting_balance'):
                holdout.setdefault(key, config['backtest'].get(key))
        comparison = copy.deepcopy(config['backtest'])
        return config, overrides, self.fingerprint(config), holdouts, comparison

    def fingerprint(self, config):
        """Track verified runtime and native training values without mutable ZIP metadata."""
        from backend.loops.pb8_loop_fingerprint import FingerprintUnavailable, candle_digest, native_ranges, open_candles, file_identity, planning_failure
        opt = self.profile.api()
        runtime = opt.pb8_runtime_status()
        if not runtime.get('ready'):
            raise FingerprintUnavailable('runtime_unavailable', self.profile.label + ' runtime is not ready; waiting before launch')
        version = opt._runtime_commit(Path(runtime['pb9dir' if self.profile.native else 'pb8dir']))
        if not version:
            raise FingerprintUnavailable('runtime_unavailable', self.profile.label + ' runtime commit could not be verified')
        from backend.market.market_data import get_market_data_root_dir
        from setup.vast_gpu_benchmark.prepare import select_shards
        ranges = {}
        stage = 'native_plan'
        try:
            if self.profile.native:
                from backend.pb9.pb9_config import get_pb9_optimize_cloud_plan
                plan_config = copy.deepcopy(config)
                plan_config.pop('pbgui', None)
                plans = get_pb9_optimize_cloud_plan(plan_config, *opt.native.options(), cancel_event=opt.native.stop_flag())['data_plans']
                shards = []
                for plan in plans:
                    # The native helper has already applied every scenario to
                    # its own data plan. Replaying the retained native patches
                    # through the PB8 shard planner rejects valid PB9 paths.
                    plan = copy.deepcopy(plan)
                    plan['backtest'].update(suite_enabled=False, scenarios=[])
                    stage = 'native_windows'
                    requests = native_ranges(plan)
                    stage = 'shard_selection'
                    selected = select_shards(plan, Path(get_market_data_root_dir()), self.root / 'data/coindata',
                                             warmup_minutes=[plan['warmup_minutes']],
                                             require_btc_reference=plan['backtest'].get('btc_collateral_target_ratio', 0) > 0)
                    for path, relative in selected:
                        windows = [(item['start_ts'], item['end_ts']) for item in requests
                                   if relative.parts[0] in item['reference_exchanges']]
                        if not windows:
                            raise ValueError('Selected candle shard has no native training window')
                        ranges.setdefault(str(relative), set()).update(windows)
                    shards.extend(selected)
                shards = list({str(path): (path, relative) for path, relative in shards}.values())
            else:
                shards = select_shards(config, Path(get_market_data_root_dir()), self.root / 'data/coindata')
            files = shards
        except (ValueError, OSError, KeyError) as exc:
            from backend.core.logging_helpers import human_log
            failure = planning_failure(exc, stage) if self.profile.native else None
            human_log(SERVICE, f'Loop data fingerprint unavailable: {type(exc).__name__}', level='WARNING',
                      meta=failure.diagnostic if failure else {})
            if self.profile.native:
                raise failure from exc
            root = Path(get_market_data_root_dir())
            files = sorted(((path, path.relative_to(root)) for path in root.rglob('*')
                            if path.is_file() and not path.is_symlink() and path.suffix in {'.npy', '.npz', '.json', '.csv'}),
                           key=lambda item: str(item[1])) if root.is_dir() else []
        signatures, raw_signatures, metadata, evidence = [], [], [], []
        cache = validation_digests.get()
        for path, relative in files:
            try:
                before = path.lstat()
                key = (path, file_identity(before), tuple(sorted(ranges.get(str(relative), ()))))
                cached = cache.get(key) if cache is not None else None
                if cached is None:
                    with open_candles(path) as source:
                        import os
                        if file_identity(os.fstat(source.fileno())) != file_identity(before):
                            raise OSError('Candle file changed before hashing')
                        raw = hashlib.file_digest(source, 'sha256').hexdigest()
                else:
                    raw, content, scope = cached
            except OSError as exc:
                raise FingerprintUnavailable('input_unavailable', 'Training candle file is temporarily unavailable') from exc
            if cached is None:
                content, scope = (raw, 'whole_file')
            if cached is None and self.profile.native:
                try:
                    content, scope = candle_digest(path, sorted(ranges[str(relative)]), file_identity(before))
                except (ValueError, OSError, KeyError, EOFError) as exc:
                    raise FingerprintUnavailable('input_unavailable', 'PB9 training candle values could not be verified') from exc
            try:
                after = path.lstat()
            except OSError as exc:
                raise FingerprintUnavailable('input_unavailable', 'Training candle file changed during verification') from exc
            if file_identity(before) != file_identity(after):
                raise FingerprintUnavailable('input_unavailable', 'Market data changed while fingerprinting; waiting before launch')
            if cache is not None and cached is None and len(cache) < 100_000:
                cache[key] = (raw, content, scope)
            if content is not None:
                signatures.append((str(relative), content))
            raw_signatures.append((str(relative), raw))
            metadata.append((str(relative), before.st_size, before.st_mtime_ns))
            evidence.append({'path': str(relative), 'sha256': content, 'raw_sha256': raw,
                             'size': before.st_size, 'mtime_ns': before.st_mtime_ns, 'scope': scope})
        dataset = digest(signatures) if signatures else None
        if self.profile.native and dataset is None:
            raise FingerprintUnavailable('input_unavailable', 'No local PB9 training candle values could be verified')
        return {'pb8': version, 'runtime': self.profile.version, 'data': dataset, 'data_status': 'verified_files' if dataset else 'unavailable',
                'data_signature_version': 3 if self.profile.native else 2,
                'legacy_data': digest(raw_signatures) if raw_signatures else None,
                'files': evidence, 'metadata_data': digest(metadata) if metadata else None}

    def backtest_limit(self):
        """Use the same bounded setting as the native backtest queue."""
        if self.profile.native:
            from api import backtest_v9
            return backtest_v9._queue_settings()['cpu']
        from api import backtest_v8
        return backtest_v8._cpu_limit(backtest_v8.load_ini_section(backtest_v8._QUEUE_SETTINGS_SECTION))

    def backtest_capacity(self):
        """Leave the final atomic slot claim to the native launcher."""
        import psutil
        from backend.backtest.backtest_autostart import available_backtest_slots
        if psutil.virtual_memory().available < 512 * 1024 * 1024:
            return 0
        return available_backtest_slots(self.backtest_limit())

    def capacity(self, record):
        """Include other local jobs and every unconfirmed Vast rental in slot use."""
        opt, bt = self.profile.api(), self.profile.api("backtest")
        execution = record['settings']['execution']
        if execution == 'vast':
            from backend.vast.vast_queue import CloudQueue
            queue = CloudQueue()
            limits = record['settings']['vast']
            active = [row for row in queue.store.list() if row.get('kind') == 'worker'
                      and row.get('rental_state') not in {'none', 'deletion_verified'}]
            idle_owned = sum(row.get('loop_id') == record['id'] and not row.get('active_job') for row in active)
            return max(0, min(record['settings']['parallel'], limits['max_rentals'] - len(active) + idle_owned))
        import psutil
        bt_statuses = getattr(bt, '_load_queue_statuses', bt._load_queue)
        busy = sum(row['status'] == 'running' for row in opt._load_queue()) + sum(row['status'] == 'running' for row in bt_statuses())
        from backend.loops.loop_runtime import LoopRuntime
        other = LoopRuntime('v8' if self.profile.native else 'v9')
        try:
            other_opt, other_bt = other.api(), other.api('backtest')
            if Path(other_opt.PBGDIR).resolve() == self.root.resolve():
                busy += sum(row['status'] == 'running' for row in other_opt._load_queue())
                other_statuses = getattr(other_bt, '_load_queue_statuses', other_bt._load_queue)
                busy += sum(row['status'] == 'running' for row in other_statuses())
        except (FileNotFoundError, RuntimeError, ValueError, OSError):
            # No second runtime is required, but configured unreadable queues must fail closed.
            if other.directory(self.root).exists():
                return 0
        if psutil.virtual_memory().available < 512 * 1024 * 1024:
            return 0
        if execution == 'gpu':
            return 0 if busy else 1
        n_cpus = max(1, int(record['initial_config']['optimize'].get('n_cpus') or 1))
        return max(0, min(record['settings']['parallel'], (psutil.cpu_count() or 1) // n_cpus - busy))

    def authorized(self, record, observer=False, replacement=None):
        current = self.store.read(record['owner'], record['id'], fields={
            'status', 'deadline', 'control_generation', 'settings', 'initial_config', 'fingerprint',
            'rental_handover', 'gpu_replacements', 'gpu_replacement_id'})
        if replacement:
            from backend.loops.pb8_loop_gpu_replacement import open_replacement
            operation = open_replacement(current)
            if (operation and current['status'] == 'replacing_gpu' and operation['id'] == replacement
                    and operation['generation'] == current['control_generation'] == record['control_generation']
                    and time.time() < min(current['deadline'], operation['limits']['deadline']) - 60):
                return current
            raise ValueError('GPU replacement preparation authorization changed')
        allowed = {'running', 'finishing', 'completed', 'unconfirmed', 'failed', 'stopping', 'stopped'} if observer else {'running', 'finishing'}
        if current['status'] not in allowed or (not observer and time.time() >= current['deadline'] - 60):
            raise ValueError('Loop is paused, stopped or its time allowance is exhausted')
        return current

    def verify_replacement_input(self, record, job):
        """Prove the preserved input and dataset before preparing, renting or dispatching."""
        from backend.loops.pb8_loop_store import digest
        from backend.vast.vast_provider import VastError
        operation = (record.get('gpu_replacements') or {}).get(job.get('gpu_replacement_successor'))
        if (not operation or operation.get('successor') != job['operation']
                or operation['input_digest'] != digest([job['config'], job['overrides'],
                    job.get('optimizer_start'), job.get('optimizer_archive')])):
            raise VastError('Preserved GPU replacement input changed; review is required', 409)
        fingerprint = self.fingerprint(record['initial_config'])
        frozen = record['fingerprint']
        from backend.loops.pb8_loop_fingerprint import comparable
        matches = comparable(fingerprint, frozen)
        if not matches:
            raise VastError('PB8 version or frozen training data changed; GPU replacement is waiting for review', 409)

    def prepare(self, record, job):
        """Create an idempotent owned job, then leave launching to the controller."""
        opt, bt = self.profile.api(), self.profile.api("backtest")
        config, overrides, name = copy.deepcopy(job['config']), job['overrides'], job['name']
        self.authorized(record, observer=bool(job.get('observer_only')), replacement=job.get('gpu_replacement_successor'))
        if job.get('gpu_replacement_successor'):
            from backend.loops.pb8_loop_gpu_replacement import open_replacement
            operation = open_replacement(record)
            if not operation or operation.get('successor') != job['operation']:
                raise ValueError('Only the reserved GPU replacement successor may be prepared')
            self.verify_replacement_input(record, job)
        from backend.pb9.pb9_scoring_study import validate_job
        validate_job(record, job)
        validate_hsl_policy(record, config, overrides)
        if job['kind'] in {'optimizer', 'baseline', 'validation'}:
            from backend.ai.ai_loop_search_constraints import validate_search_constraints
            validate_search_constraints(record['settings'], config)
            from backend.ai.ai_loop_search_limits import exposure_ceiling, validate_exposure_ceiling
            validate_exposure_ceiling(config, exposure_ceiling(record['settings']))
        if job['kind'] == 'optimizer':
            if fresh_optimizer_config(config) != config:
                raise ValueError('AI Loop optimizers require a fresh random population')
            validate_change(record, config, overrides)
            prepared = opt._save_config_bundle(name, config, override_payloads=overrides, preserve_hsl_runtime_overrides=True)
            if self.profile.native:
                from backend.loops.pb9_loop_policy import validate_prepared_optimizer
                validate_prepared_optimizer(record, job, prepared, overrides)
            else:
                validate_change(record, prepared, overrides)
            if job.get('research'):
                from backend.loops.pb8_loop_research import execution_check
                execution_check(config, prepared, overrides)
            if record['settings']['execution'] == 'vast':
                from backend.vast.vast_jobs import JobStore, digest as file_digest
                cloud = JobStore()
                existing = next((row for row in cloud.list() if row.get('loop_operation') == job['operation'] and row.get('loop_id') == record['id'] and row.get('loop_owner') == record['owner'] and row.get('loop_runtime', 'v8') == self.profile.version), None)
                if existing:
                    if existing['status'] == 'preparing':
                        cloud.update(existing['id'], status='failed', error='Preparation was interrupted; this attempt was not launched')
                    return {'id': existing['id'], 'execution': 'vast'}
                with advisory_file_lock(cloud.root / '.queue-lock'):
                    entry = cloud.create_preparation(name, int(prepared['optimize'].get('iters') or 512),
                                                     int((prepared['optimize'].get('gpu') or {}).get('exact_workers') or prepared['optimize'].get('n_cpus') or 1), False, operation_id=job['operation'],
                                                     loop_identity={'loop_id': record['id'], 'loop_owner': record['owner']},
                                                     **({'runtime': 'pb9'} if self.profile.native else {}))
                from backend.market.market_data import get_market_data_root_dir
                cloud.prepare(name, prepared, file_digest(opt._config_file(name)), Path(get_market_data_root_dir()),
                              self.root / 'data/coindata', opt._results_root(), entry['iterations'], entry['workers'], False,
                              identifier=entry['id'])
                return {'id': entry['id'], 'execution': 'vast'}
            options = opt._runtime_options_from_config(prepared)
            with opt._queue_lock():
                result = opt._create_queue_record(name, prepared, opt._validate_launch_options(options), overrides, job['operation'],
                    loop_identity={'loop_id': record['id'], 'loop_owner': record['owner']})
            return {'id': result['filename'], 'execution': record['settings']['execution']}
        with _backtest_time(record, job, 'prepare_queue'):
            return self._prepare_backtest(record, job, bt, name, config, overrides)

    def _prepare_backtest(self, record, job, bt, name, config, overrides):
        """Keep previous queue layouts recoverable across an API upgrade."""
        body = {'name': name, 'config': config, 'override_configs': overrides, 'operation_id': job['operation']}
        identity = {'loop_id': record['id'], 'loop_owner': record['owner'],
                    'loop_observer': bool(job.get('observer_only'))}
        # Only new plans have a deterministic queue filename. A recovered old
        # operation may already have been committed under an unrelated UUID.
        if self.profile.native:
            result = bt.add_to_queue({**body, 'loop_identity': identity,
                                      'queue_by_operation': job.get('queue_by_operation', False)}, session=None)
            return {'id': result['filename'], 'execution': 'validation'}
        if job.get('queue_by_operation'):
            result = bt._enqueue_loop(body, identity)
            return {'id': result['filename'], 'execution': 'validation'}
        with bt._queue_lock():
            result = bt.add_to_queue(body, session=None)
            path = bt._queue_file(result['filename'])
            data = bt._read_json(path)
            data.update(loop_id=record['id'], loop_owner=record['owner'], loop_runtime=self.profile.version)
            if job.get('observer_only'):
                data['loop_observer'] = True
            bt.atomic_write_json(path, data)
        return {'id': result['filename'], 'execution': 'validation'}

    def start(self, record, job):
        """Serialize final authorization with pause/stop and the native launch."""
        with advisory_file_lock(self.store.path(record['owner'], record['id'])):
            with advisory_file_lock(self.root / 'data' / '.loop-execution'):
                current = self.authorized(record, observer=bool(job.get('observer_only')))
                if job['kind'] == 'optimizer':
                    capacity = self.capacity({**current, 'initial_config': job['config']})
                else:
                    capacity = self.backtest_capacity()
                if capacity <= 0:
                    return self.poll(current, job)
                return self._start_locked(current, job)

    def _start_locked(self, record, job):
        """Reconcile before every launch and preserve native checkpoint/runtime checks."""
        self.authorized(record, observer=bool(job.get('observer_only')))
        from backend.loops.pb8_loop_fingerprint import FingerprintUnavailable, comparable, difference
        try:
            if job.get('kind') == 'optimizer':
                fingerprint = self.fingerprint(record['initial_config'])
            else:
                with _backtest_time(record, job, 'verify_data'):
                    fingerprint = self.fingerprint(record['initial_config'])
        except FingerprintUnavailable as exc:
            details = {'code': exc.code, 'retryable': True, 'operation': job.get('operation'), 'message': str(exc),
                       **exc.diagnostic}
            def waiting(current):
                if current.get('fingerprint_check') != details:
                    current.update(fingerprint_check=details, last_error=str(exc))
            if record.get('fingerprint_check') != details:
                self.store.update(record['owner'], record['id'], waiting)
            raise HTTPException(409, str(exc)) from exc
        recorded = record['fingerprint']
        if not comparable(fingerprint, recorded):
            details = difference(recorded, fingerprint, operation=job.get('operation'))
            reason = self.profile.label + (' version' if details['code'] == 'runtime_changed' else ' input data') + ' changed; comparison was stopped before a new launch'
            if job.get('observer_only'):
                raise ValueError(reason + '; user-only backtest cannot be compared')
            def stopped(current):
                current.update(status='unconfirmed', reason=reason, termination_details=details,
                               fingerprint_check=None, control_generation=current['control_generation'] + 1)
                for target in current.get('jobs', []):
                    if target['operation'] == job.get('operation'):
                        target.update(error=reason, launch_error=details['code'])
            self.store.update(record['owner'], record['id'], stopped)
            raise ValueError(reason)
        if record.get('fingerprint_check'):
            self.store.update(record['owner'], record['id'], lambda current: current.update(fingerprint_check=None, last_error=None))
        if fingerprint.get('data_signature_version', 1) > recorded.get('data_signature_version', 1):
            # Upgrade only when the old metadata signature still proves the
            # reviewed dataset is unchanged. An already changed legacy snapshot
            # requires an independently verified recovery or a new run.
            def upgrade(current):
                if current['fingerprint'] != recorded:
                    raise ValueError('Loop fingerprint changed before launch')
                current['fingerprint'] = fingerprint
            self.store.update(record['owner'], record['id'], upgrade)
        state = self.poll(record, job)
        if state['status'] != 'queued':
            return state
        if job['backend']['execution'] == 'vast':
            if job.get('gpu_replacement_successor'):
                self.verify_replacement_input(record, job)
                # This attempt has one reserved lease. Never fall back to the
                # normal rental path with the original full budget and duration.
                return self.poll(record, job)
            self._rent(record)
            return self.poll(record, job)
        opt, bt = self.profile.api(), self.profile.api("backtest")
        if job['kind'] == 'optimizer':
            opt._worker.launch(job['backend']['id'], None, False, loop_id=record['id'])
        else:
            with _backtest_time(record, job, 'launch_to_ready'):
                bt._worker.launch(job['backend']['id'], loop_id=record['id'])
        return self.poll(record, job)

    def _rent(self, record):
        """Rent only for owned jobs within the frozen and current shared limits."""
        if record.get('rental_handover'):
            # A reviewed replacement is bound to one existing rental, including
            # after failure/deletion. Never silently buy another GPU for it.
            return
        from backend.vast.vast_queue import CloudQueue
        from backend.vast.vast_pool import select_offer
        queue = CloudQueue()
        settings = record['settings']['vast']
        active = queue.workers()
        if any(row.get('loop_id') == record['id'] and not row.get('active_job') for row in active):
            return
        if len(active) >= settings['max_rentals']:
            return
        class ScopedQueue(CloudQueue):
            """Expose only this loop's prepared jobs to marketplace selection."""
            def waiting(self, loop_id=None):
                return super().waiting(record['id'])
        scoped = ScopedQueue(queue.store)
        offer = select_offer(scoped, settings, **({'runtime': 'pb9'} if self.profile.native else {}))
        self.authorized(record)
        scoped.start(offer, settings['hours'], settings['budget'], settings['idle_seconds'],
                     loop_id=record['id'], loop_owner=record['owner'], loop_limits=settings, **({'runtime': 'pb9'} if self.profile.native else {}))

    def native_target(self, record, job):
        """Read only the native identity and ownership; never reconcile runner state."""
        opt, bt = self.profile.api(), self.profile.api("backtest")
        from backend.vast.vast_provider import VastError
        backend = job.get('backend') or {}
        identifier = backend.get('id')
        if not identifier:
            raise HTTPException(404, 'The native job is no longer available.')
        if job.get('kind') not in {'optimizer', 'baseline', 'validation', 'holdout',
                                   'observer_holdout', 'observer_full_range'}:
            raise ValueError('Invalid native loop job type')
        cloud = backend.get('execution') == 'vast'
        if cloud:
            from backend.vast.vast_jobs import JobStore, job_id
            try:
                job_id(identifier)
                source = JobStore().read(identifier)
            except VastError as exc:
                raise HTTPException(exc.status, str(exc)) from exc
        else:
            if backend.get('execution') not in {'cpu', 'gpu', 'validation'} or not re.fullmatch(
                    r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', str(identifier)):
                raise ValueError('Invalid native queue identity')
            api = opt if job['kind'] == 'optimizer' else bt
            path = api._queue_file(identifier)
            if not path.is_file() or path.is_symlink():
                raise HTTPException(404, 'The native job is no longer available.')
            source = api._read_json(path)
        if source.get('loop_id') != record['id'] or source.get('loop_owner') != record['owner'] or source.get('loop_runtime', 'v8') != self.profile.version:
            raise ValueError('Cloud job ownership mismatch' if cloud else 'Queue job ownership mismatch')
        return {'id': identifier, 'cloud': cloud, 'name': job['name'], 'kind': job['kind']}

    def poll(self, record, job):
        """Read authoritative owned runner state and reconcile persistent launch intent."""
        opt, bt = self.profile.api(), self.profile.api("backtest")
        backend = job['backend']
        if backend['execution'] == 'vast':
            from backend.vast.vast_jobs import JobStore
            row = JobStore().read(backend['id'])
            if row.get('loop_id') != record['id'] or row.get('loop_owner') != record['owner'] or row.get('loop_runtime', 'v8') != self.profile.version:
                raise ValueError('Cloud job ownership mismatch')
            status = 'queued' if row['status'] == 'ready' else row['status']
            input_path = JobStore().directory(backend['id']) / 'input/optimize.json'
            executed = opt._read_json(input_path) if input_path.is_file() and not input_path.is_symlink() else None
            proxy, progress = None, None
            if record['settings'].get('run_limit_mode') == 'proxy' or job.get('research'):
                log_path = opt._safe_path(opt._log_dir() / ('vast_' + backend['id'] + '.log'), opt._log_dir())
                progress = opt._parse_optimize_log_status(opt._read_optimize_log_excerpt(log_path))
                proxy = progress.get('evaluations') if self.profile.native else progress.get('proxy_evaluations')
            return {'status': status, 'started': bool(row.get('dispatch_at')), 'source': row, 'executed_config': executed,
                    'proxy_evaluations': proxy, 'search_progress': progress}

        api = opt if job['kind'] == 'optimizer' else bt
        data = api._read_json(api._queue_file(backend['id']))
        if data.get('loop_id') != record['id'] or data.get('loop_owner') != record['owner'] or data.get('loop_runtime', 'v8') != self.profile.version:
            raise ValueError('Queue job ownership mismatch')
        status, pid = api._queue_status(data)
        executed_path = opt._launch_config_file(backend['id']) if job['kind'] == 'optimizer' else bt._snapshot_file(backend['id'])
        executed = api._read_json(executed_path) if executed_path.is_file() and not executed_path.is_symlink() else None
        proxy, progress = None, None
        if job['kind'] == 'optimizer' and (record['settings'].get('run_limit_mode') == 'proxy' or job.get('research')):
            log_path = opt._safe_path(opt._log_dir() / (backend['id'] + '.log'), opt._log_dir())
            progress = opt._parse_optimize_log_status(opt._read_optimize_log_excerpt(log_path))
            proxy = progress.get('evaluations') if self.profile.native else progress.get('proxy_evaluations')
        runner = api._read_runner_state(backend['id']) or {}
        source = dict(data, started_at=data.get('started_at') or runner.get('started_at'),
                      completed_at=runner.get('completed_at'), error=runner.get('error') or data.get('error'))
        return {'status': status, 'started': bool(data.get('started_at') or pid or runner), 'proxy_evaluations': proxy,

                'source': source, 'pid': pid, 'executed_config': executed, 'search_progress': progress}

    def _result_origin(self, source):
        """Resolve cloud provenance through the exact persisted job, never a label."""
        opt = self.profile.api()
        from backend.vast.vast_jobs import JobStore
        from backend.vast.vast_provider import VastError
        directory = opt._resolve_result_path(source['path'])
        marker = directory / '.pbgui_vast.json'
        if not marker.exists() and not marker.is_symlink():
            return source['name'], None
        try:
            if marker.is_symlink() or not marker.is_file() or marker.stat().st_size > 64 * 1024:
                raise ValueError('Invalid optimizer import provenance')
            provenance = opt._read_json(marker)
            identifier = provenance.get('job_id')
            state = JobStore(self.root / 'data/vast').read(identifier)
            if state.get('id') != identifier:
                raise ValueError('Optimizer import job identity mismatch')
            return state.get('config_name'), identifier
        except (ValueError, RuntimeError, OSError, VastError) as exc:
            from backend.core.logging_helpers import human_log
            human_log(SERVICE, f'Optimizer import attribution unavailable: {type(exc).__name__}', level='WARNING')
            return None, None

    def candidates(self, record, job):
        """Read evidence belonging to exactly this native optimizer job."""
        opt = self.profile.api()
        backend = job.get('backend') or {}
        rows = []
        for source in opt._list_results():
            name, cloud_id = self._result_origin(source)
            matches = (bool(cloud_id) and cloud_id == backend.get('id') if backend.get('execution') == 'vast'
                       else cloud_id is None and name == job['name'])
            if matches:
                rows.append(source)
        if len(rows) != 1:
            raise ValueError('Optimizer result is not yet uniquely attributable to its loop job')
        return self._result_candidates(record, rows[0], job)

    def existing_candidates(self, record):
        """Read bounded saved evidence attributed to the chosen starting config."""
        opt = self.profile.api()
        sources = []
        preferred = (record['settings'].get('source') or {}).get('result_path')
        available = opt._list_results()
        if preferred:
            sources.extend(source for source in available if source['path'] == preferred)
        for source in available:
            name, _cloud_id = self._result_origin(source)
            if name == record['settings']['config_name'] and source not in sources:
                sources.append(source)
                # All eligible sources are counted; the AI evidence budget selects whole sources later.
        result = []
        def timestamp(item):
            """Result listings use either Unix time or an ISO date string."""
            from datetime import datetime, timezone
            value = item.get('modified') or 0
            if isinstance(value, str):
                try:
                    return datetime.fromisoformat(value.replace('Z', '+00:00')).replace(tzinfo=timezone.utc).timestamp()
                except ValueError:
                    return 0
            return float(value)
        for source in sorted(sources, key=lambda item: (item['path'] != preferred, -timestamp(item), item['path'])):
            job = {'operation': 'saved_' + digest([source['result'], source['modified']])[:24],
                   'config': record['initial_config'], 'overrides': record['initial_overrides']}
            try:
                result.extend(self._result_candidates(record, source, job, historical=True))
            except (ValueError, RuntimeError, OSError, HTTPException) as exc:
                from backend.core.logging_helpers import human_log
                human_log(SERVICE, f'Saved optimizer evidence unavailable: {type(exc).__name__}', level='WARNING')
        return result

    def _result_candidates(self, record, source, job, *, historical=False):
        """Load native Pareto metrics/configs without mutating source results."""
        opt = self.profile.api()
        from backend.ai.ai_loop_windows import protected_holdout_plan, historical_training_windows
        protected = historical and protected_holdout_plan(record) is not None
        directory = opt._resolve_result_path(source['path'])
        _pareto_dir, files = opt._pareto_files_for_listing(directory)
        artifacts = []
        for path in files:
            try:
                artifacts.append((path.name, opt._read_json(path)))
            except (RuntimeError, ValueError, OSError) as exc:
                from backend.core.logging_helpers import human_log
                human_log(SERVICE, f'Optimizer candidate unavailable: {type(exc).__name__}', level='WARNING')
        native_loaded = len(artifacts)
        coverage = None
        if not historical and not self.profile.native:
            from backend.loops.pb8_loop_candidates import supplemental_candidates
            artifacts, coverage = supplemental_candidates(record, job, directory, artifacts, opt._pareto_summary)
        if not artifacts:
            first = opt._all_results_first(directory / 'all_results.bin')
            if first:
                artifacts.append(('all_results.bin', first))
        result, prepared_artifacts = [], []
        for artifact, data in artifacts:
            proof = None
            if protected:
                proof = historical_training_windows(record, data.get('backtest'))
                if proof is None:
                    continue
            summary = opt._pareto_summary(data, 'mean')
            if not summary:
                continue
            from backend.loops.pb8_loop_metrics import native_metric_evidence
            suite_metrics, labels = opt._suite_metric_payload(data)
            metric_evidence = native_metric_evidence(record, data, suite_metrics, labels, summary, job['config'])
            prepared_artifacts.append((artifact,data,proof,summary,suite_metrics,labels,metric_evidence))
        if self.profile.native:
            configs = opt.native.result_configs([item[1] for item in prepared_artifacts])
            if len(configs) != len(prepared_artifacts):
                from backend.pb9.pb9_config import PB9ConfigError
                raise PB9ConfigError('invalid_response')
        else:
            configs = [{key:copy.deepcopy(item[1].get(key,job['config'].get(key))) for key in job['config']}
                       for item in prepared_artifacts]
        for (artifact,data,proof,summary,suite_metrics,labels,metric_evidence),config in zip(prepared_artifacts,configs):
            candidate_id = 'c_' + digest([job['operation'], artifact])[:24]
            result.append({'id': candidate_id, 'optimizer_job': job['operation'], 'config': config,
                           'overrides': job['overrides'], **metric_evidence,
                           'source': {'run': source['result'], 'path': source['path'], 'modified': source['modified'], 'artifact': artifact},
                           'native_semantics': {'scoring': copy.deepcopy(data.get('optimize', {}).get('scoring')),
                                                'objectives': copy.deepcopy((data.get('metrics') or {}).get('objectives')),
                                                'constraint_violation': (data.get('metrics') or {}).get('constraint_violation')}})
            from backend.loops.pb8_loop_native import enabled as native_training, observation as native_observation
            if not historical and native_training(record):
                try:
                    result[-1]['native_training'] = native_observation(record, job, data, suite_metrics, labels, summary)
                except (ValueError, KeyError, TypeError) as exc:
                    result[-1]['native_training_error'] = str(exc)[:500]
            if proof is not None:
                result[-1]['source']['training_windows'] = proof
        if not result:
            raise ValueError('Optimizer result contains no usable candidate metrics')
        for candidate in result:
            candidate['source'].update(available_artifacts=len(files), loaded_artifacts=native_loaded,
                                       usable_candidates=len(result), unreadable_artifacts=max(0, len(files) - native_loaded),
                                       artifacts_without_metrics=max(0, len(artifacts) - len(result)))
        if coverage is not None:
            from backend.loops.pb8_loop_native import enabled as native_training
            if native_training(record):
                coverage['policy'] = 'CPU criterion leaders plus native Pareto tradeoffs; verified native exact CPU qualification'
            result[0]['source']['training_candidate_coverage'] = coverage
        return result

    def validation_config(self, record, candidate, holdout=False):
        config = copy.deepcopy(candidate['config'])
        config['backtest'] = copy.deepcopy(record['comparison'])
        config.setdefault('pbgui', {}).pop('scenario_template', None)
        config['pbgui']['execution'] = 'local'
        if holdout:
            if not record['holdouts']:
                raise ValueError('No unused final holdout is available')
            config['backtest']['suite_enabled'] = True
            allowed = {'coin_sources', 'coins', 'end_date', 'exchanges', 'ignored_coins', 'label', 'overrides', 'start_date'}
            config['backtest']['scenarios'] = [{key: copy.deepcopy(value) for key, value in window.items() if key in allowed} for window in record['holdouts']]
            balances = {window.get('starting_balance', config['backtest'].get('starting_balance')) for window in record['holdouts']}
            if len(balances) > 1:
                raise ValueError('Holdout scenarios require one consistent starting balance')
            if balances and next(iter(balances)) is not None:
                config['backtest']['starting_balance'] = next(iter(balances))
            config['backtest']['start_date'] = min(row['start_date'] for row in record['holdouts'])
            config['backtest']['end_date'] = max(row['end_date'] for row in record['holdouts'])
        # Validate all requested coins/directions on the fixed reference conditions.
        from backend.loops.loop_runtime import native
        if native(config):
            for scope in ('global', 'long', 'short'):
                if 'universe' in (record['initial_config']['bot'].get(scope) or {}):
                    config['bot'].setdefault(scope, {})['universe'] = copy.deepcopy(record['initial_config']['bot'][scope]['universe'])
        else:
            config['live']['approved_coins'] = copy.deepcopy(record['initial_config']['live'].get('approved_coins'))
        if not native(config):
            normalize_suite_coins(config)
        return config

    def observer_config(self, record, candidate, kind):
        """Build fixed Holdout/Full Time Range inputs without altering the optimizer config."""
        config = self.validation_config(record, candidate)
        if kind == 'observer_holdout':
            holdouts = record.get('observer_holdouts', record.get('training_exclusions', record['holdouts']))
            if not holdouts:
                raise ValueError('No Holdout windows are configured')
            reference = {**record, 'holdouts': holdouts}
            return self.validation_config(reference, candidate, True)
        if kind != 'observer_full_range':
            raise ValueError('Unknown user-only evaluation kind')
        config['backtest']['suite_enabled'] = False
        config['backtest'].pop('scenarios', None)
        return config

    def observations(self, record, job):
        """Use full finite exact analysis values rather than a truncated GUI summary."""
        if job.get('native_reused'):
            result = job.get('native_observation') or {}
            if result.get('training_source', {}).get('kind') != 'vast_cpu_exact' or not result.get('exact'):
                raise ValueError('Native CPU checkpoint is incomplete')
            return copy.deepcopy(result)
        bt = self.profile.api("backtest")
        paths = bt._result_analysis_paths(job['name'])
        if not paths:
            raise ValueError('Exact validation results are not yet available')
        reports = [bt._read_json(path) for path in paths]
        from backend.loops.pb8_loop_reports import report_contexts
        contexts = report_contexts(paths, reports, job, bt._read_json)
        metrics = {}
        import math
        def collect(value, prefix=''):
            if not isinstance(value, dict):
                return
            for key, item in value.items():
                # Native liquidation indicators are factual booleans, not
                # missing metrics. Keep unrelated booleans out of scoring.
                if type(item) is bool and key in ('liquidated', 'liquidated_usd', 'liquidated_btc'):
                    item = int(item)
                if isinstance(item, (int, float)) and not isinstance(item, bool) and math.isfinite(item):
                    metrics[prefix + key] = item
                    metrics.setdefault(key, item)
                elif isinstance(item, dict):
                    collect(item, prefix + key + '.')
        per_report = []
        for report in reports:
            metrics = {}
            collect(report)
            # PB8's expanded analysis retains the common liquidation flag
            # without a currency suffix. This is a 0/1 flag, not a USD amount.
            if 'liquidated_usd' not in metrics and type(report.get('liquidated')) is bool:
                metrics['liquidated_usd'] = int(report['liquidated'])
            # PB8 names quote-currency equity smoothness with an explicit USD
            # suffix. Preserve older goal names as aliases of those same exact
            # observations, never substitute BTC equity or a proxy metric.
            for name in ('exponential_fit_error', 'equity_choppiness', 'equity_jerkiness'):
                if name not in metrics and name + '_usd' in metrics:
                    metrics[name] = metrics[name + '_usd']
            per_report.append(metrics)
        from backend.loops.pb8_loop_metrics import report_metric_evidence
        metric_evidence = report_metric_evidence(record, per_report)
        metrics = metric_evidence['metrics']
        assessment = evaluate(metrics, record['rubric'])
        assessment['achieved'] = all(evaluate(item, record['rubric'])['achieved'] for item in per_report)
        scenarios = job.get('config', {}).get('backtest', {}).get('scenarios') or []
        expected = len(scenarios) if job.get('config', {}).get('backtest', {}).get('suite_enabled') and scenarios else 1
        complete = len(per_report) >= expected and all(item.get('backtest_completion_fraction' if self.profile.native else 'backtest_completion_ratio', 0) >= .999999 for item in per_report)
        assessment['simulation_complete'] = complete
        assessment['comparable'] = assessment['comparable'] and complete
        assessment['achieved'] = assessment['achieved'] and complete
        assessment['hard_targets_met'] = all(evaluate(item, record['rubric'])['hard_targets_met'] for item in per_report)
        assessment['qualification'] = 'incomplete' if not complete else ('target violated' if not assessment['hard_targets_met'] else 'comparable')
        result = {**metric_evidence, 'reports': len(reports), 'exact': True,
                'per_report': per_report, 'per_report_context': contexts, 'assessment': assessment}
        if self.profile.native and job.get('kind') in {'observer_holdout', 'observer_full_range'}:
            result['user_only_metrics'] = bt.observer_metrics(paths)
        return result

    def failed_before_data(self, record, job):
        """Prove the specific schema failure using an owned native state and absent reports."""
        if job['kind'] != 'holdout' or not job.get('backend') or job['backend']['execution'] == 'vast':
            return False
        state = self.poll(record, job)
        error = str((state.get('source') or {}).get('error') or '')
        bt = self.profile.api("backtest")
        return state['status'] in {'error', 'failed'} and 'config.backtest.scenarios' in error and 'unknown key(s)' in error and not bt._result_analysis_paths(job['name'])

    def stop(self, record, job):
        """Cancel only this loop's jobs; rental ownership remains with native supervisors."""
        opt, bt = self.profile.api(), self.profile.api("backtest")
        if not job.get('backend'):
            return
        self.poll(record, job)
        if job['backend']['execution'] == 'vast':
            from backend.vast.vast_jobs import JobStore
            store = JobStore()
            row = store.read(job['backend']['id'])
            if row['status'] == 'ready':
                store.update(row['id'], status='cancelled')
            else:
                store.control(row['id'], 'stop')
            return
        api = opt if job['kind'] == 'optimizer' else bt
        api._terminate_verified(job['backend']['id'])
        with api._queue_lock():
            path = api._queue_file(job['backend']['id'])
            data = api._read_json(path)
            data['status_override'] = 'stopped'
            (opt._write_json if api is opt else bt.atomic_write_json)(path, data)

    def cleanup(self, record):
        """End only this loop's owned cloud rentals after securing job outputs."""
        if record['settings']['execution'] != 'vast':
            return
        from backend.vast.vast_queue import CloudQueue
        queue = CloudQueue()
        for worker in queue.workers():
            if worker.get('loop_id') == record['id'] and worker.get('loop_owner') == record['owner']:
                handover = worker.get('loop_handover') or {}
                if (handover.get('status') == 'collecting' and handover.get('source_id') == record['id']
                        and handover.get('owner') == record['owner']):
                    continue
                queue.store.control(worker['id'], 'cleanup')

    def replacement_cleanup_pending(self, record):
        """Do not declare stop complete before every reserved replacement lease is absent."""
        if not record.get('gpu_replacements'):
            return False
        from backend.vast.vast_jobs import JobStore
        cloud = JobStore()
        identifiers = {worker for operation in record['gpu_replacements'].values()
                       for worker in (*operation['chain'], operation.get('worker_id')) if worker}
        for worker_id in identifiers:
            try:
                worker = cloud.read(worker_id)
            except Exception as exc:
                from backend.vast.vast_provider import VastError
                if isinstance(exc, VastError) and exc.status == 404:
                    continue  # Reserved identity has not been published; guard cannot Create it.
                raise
            if worker.get('loop_id') != record['id'] or worker.get('loop_owner') != record['owner']:
                raise ValueError('Replacement rental ownership changed during stop')
            if worker['rental_state'] != 'deletion_verified':
                if (worker['rental_state'] == 'none'
                        and not (cloud.directory(worker_id) / 'attempt.json').exists()):
                    # A durable Create marker always precedes the provider request;
                    # newer Stop prevents an unstarted guard from publishing one.
                    cloud.control(worker_id, 'cleanup')
                    cloud.update(worker_id, rental_state='deletion_verified', status='completed', creation_not_sent=True)
                    continue
                cloud.control(worker_id, 'cleanup')
                return True
        return False

    def handover_step(self, record):
        """Resume durable rental transfer without starting a new rental."""
        from backend.loops.pb8_loop_handover import advance
        from backend.vast.vast_queue import CloudQueue
        return advance(self.store, CloudQueue(), record)
