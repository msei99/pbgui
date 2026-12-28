"""Opt-in image-download supervision on the existing durable Loop controller."""
from __future__ import annotations

import copy
import math
import re
import time
import uuid

from backend.core.logging_helpers import human_log as _log
from backend.loops.pb8_loop_store import digest, identifier
from backend.core.secure_files import read_regular_file_prefix_nofollow
from backend.vast.vast_provider import VastError

SERVICE = 'PB8Loop'
STALL_SECONDS = 300
POLL_SECONDS = 30
MAX_REPLACEMENTS = 5
FINISHED = {'complete', 'completed', 'failed', 'error', 'cancelled', 'stopped'}


def policy(record):
    """Existing Loops stay disabled; persisted limits cannot exceed user authority."""
    settings = record.get('settings') or {}
    limit = settings.get('startup_replacement_limit', MAX_REPLACEMENTS)
    enabled = (settings.get('auto_startup_replacement') is True and settings.get('execution') == 'vast'
               and type(limit) is int and 1 <= limit <= MAX_REPLACEMENTS)
    return enabled, limit if enabled else MAX_REPLACEMENTS


def projection(record):
    """Expose bounded factual status, never raw provider logs or credentials."""
    enabled, limit = policy(record)
    state = record.get('startup_watchdog') or {}
    return {'enabled': enabled, 'limit': limit, 'used': state.get('used', 0),
            'threshold_seconds': STALL_SECONDS, 'status': state.get('status', 'idle'), **{key: state[key] for key in
                ('status', 'stalled_seconds', 'worker_id', 'checked_at', 'reason') if key in state}}


def progress(text, previous=None, cached=None):
    """Monotonic Docker bytes/layer stages; retry countdowns are never progress."""
    from backend.vast.vast_provisioning_log import image_layer_progress
    previous = previous or {}
    layers = dict(previous.get('layers') or {})
    for source in (cached or {}, image_layer_progress(text) or {}):
        for key, value in (source.get('layers') or {}).items():
            if re.fullmatch(r'[0-9a-f]{12,64}', key) and type(value) is int and 0 <= value <= 3:
                key = key[:12]
                if key in layers or len(layers) < 512:
                    layers[key] = max(layers.get(key, 0), value)
    amounts = dict(previous.get('bytes') or {})
    units = {'b': 1, 'kb': 1000, 'mb': 1000**2, 'gb': 1000**3,
             'kib': 1024, 'mib': 1024**2, 'gib': 1024**3}
    for match in re.finditer(r'\b([0-9a-f]{12,64}):\s*Downloading[^\r\n]*?'
            r'([0-9]+(?:\.[0-9]+)?)\s*(B|[kKmMgG]i?B)\s*/', text):
        key, amount = match[1][:12], float(match[2]) * units[match[3].lower()]
        if math.isfinite(amount) and 0 <= amount <= 10**13 and (key in amounts or len(amounts) < 512):
            amounts[key] = max(amounts.get(key, 0), amount)
    return {'layers': layers, 'bytes': amounts}


def progressed(previous, current):
    """New Waiting/Pulling rows alone do not reset the observation window."""
    return any(value > (previous.get(kind) or {}).get(key, 0)
               for kind in ('layers', 'bytes') for key, value in current[kind].items())


def bound_job(queue, record, worker_id=None):
    """Require exactly one owned optimizer that has not reached worker setup."""
    matches = []
    for job in record.get('jobs', []):
        backend = job.get('backend') or {}
        if (job['kind'] != 'optimizer' or job['round'] != record['round'] or job['status'] in FINISHED
                or backend.get('execution') != 'vast'):
            continue
        native = queue.store.read(identifier(backend['id']))
        if native.get('status') in FINISHED or native.get('started_at') is not None or native.get('setup_started_at') is not None:
            continue
        lease = native.get('lease_id')
        if not lease or (worker_id is not None and lease != worker_id):
            continue
        worker = queue.store.read(identifier(lease))
        if any(item.get('loop_id') != record['id'] or item.get('loop_owner') != record['owner']
               for item in (native, worker)):
            continue
        if (worker.get('kind') == 'worker' and worker.get('rental_state') == 'active'
                and worker.get('instance_id') and not worker.get('setup_started_at')
                and not worker.get('worker_ready')):
            matches.append((job, native, worker))
    return matches[0] if len(matches) == 1 else None


def observe(queue, native, worker):
    """Read fresh provider ownership and the existing runner's bounded log snapshot."""
    from backend.vast.vast_credentials import VastCredentialStore
    from backend.vast.vast_provider import VastClient
    from backend.vast.vast_job_runner import owned_instance
    client = VastClient(VastCredentialStore(queue.root).secrets()['api_key'])
    instance = owned_instance(client, queue.store.read(worker['id'], 'intent.json'),
                              fresh=True, expected_id=worker['instance_id'])
    if instance is None or instance.get('id') != worker['instance_id']:
        raise VastError('Startup observation could not verify the owned instance', 409)
    text = str(instance.get('status_msg') or '')[:16384]
    provider_marker = progress(text)
    provider_evidence = bool(provider_marker['layers'] or provider_marker['bytes']
                             or re.search(r'\bRetrying in \d+ seconds?\b', text))
    root = queue.root.parent / 'logs/optimizes_v8'
    path = root / ('vast_' + identifier(native['id']) + '_provider.log')
    log_fresh = False
    try:
        raw = read_regular_file_prefix_nofollow(path, root, limit=65536)
        # An incomplete or stale snapshot cannot prove absence of download progress.
        stamp = path.stat()
        if stamp.st_size <= 65536 and 0 <= time.time() - stamp.st_mtime <= 90:
            log_text = raw.decode('utf-8', errors='replace')
            text += '\n' + log_text
            marker = progress(log_text)
            log_fresh = bool(marker['layers'] or marker['bytes']
                             or re.search(r'\bRetrying in \d+ seconds?\b', log_text))
    except FileNotFoundError:
        pass
    return {'loading': instance.get('actual_status') == 'loading', 'text': text,
            'verifiable': log_fresh or provider_evidence}


def validate_intent(queue, record, proof):
    """Recheck policy, generation, exact lease and fresh observation under intent locks."""
    enabled, limit = policy(record)
    state = record.get('startup_watchdog') or {}
    if (not enabled or record['status'] != 'running' or record['phase'] != 'optimize'
            or record.get('pending_ai')
            or digest(state) != proof or state.get('status') != 'stalled'
            or not 0 <= time.time() - state.get('checked_at', 0) <= 90
            or state.get('stalled_seconds', 0) < STALL_SECONDS):
        raise VastError('Startup replacement observation or authorization changed', 409)
    bound = bound_job(queue, record, state['worker_id'])
    if not bound or bound[1]['id'] != state['job_id']:
        raise VastError('Optimizer startup changed before automatic replacement', 409)
    return state, limit


class StartupWatchdog:
    """One throttled tick; no thread, task, provider client or timer is retained."""

    def __init__(self, store, queue, backend):
        self.store, self.queue, self.backend = store, queue, backend
        self.updated_record = None

    def tick(self, record):
        """Publish observations with optimistic control guards before reserving an effect."""
        from backend.loops.pb8_loop_gpu_replacement import GPUReplacement, open_replacement, review
        if (not policy(record)[0] or record['status'] != 'running' or record['phase'] != 'optimize'
                or open_replacement(record)):
            return False
        now = time.time()
        old = record.get('startup_watchdog') or {}
        if 0 <= now - old.get('checked_at', 0) < POLL_SECONDS:
            return False
        bound = bound_job(self.queue, record)
        if not bound:
            if old.get('status') not in {None, 'idle', 'image_ready'}:
                def idle(current):
                    if (current['control_generation'] == record['control_generation']
                            and current['status'] == 'running' and not open_replacement(current)):
                        current.setdefault('startup_watchdog', {}).update(status='idle',
                            stalled_seconds=0, verified=False, checked_at=now,
                            reason='Worker image startup is no longer pending')
                self.updated_record = self.store.update(record['owner'], record['id'], idle)
            return False
        job, native, worker = bound
        try:
            evidence = observe(self.queue, native, worker)
            same = old.get('worker_id') == worker['id'] and old.get('job_id') == native['id']
            before = old.get('progress') or {} if same else {}
            marker = progress(evidence['text'], before, native.get('image_progress'))
            verified = evidence['loading'] and evidence['verifiable']
            interval = now - old.get('checked_at', now)
            elapsed = (old.get('stalled_seconds', 0) + min(interval, 60)
                       if verified and same and old.get('verified') and 0 <= interval <= 90 else 0)
            if progressed(before, marker):
                elapsed = 0
            status = ('stalled' if elapsed >= STALL_SECONDS else 'watching') if verified else 'waiting_evidence'
            if not evidence['loading']:
                status = 'image_ready'
            reason = {'stalled': 'No verified image download progress for 5 minutes',
                      'watching': 'Watching image download bytes and completed layers',
                      'waiting_evidence': 'Waiting for verifiable image download progress',
                      'image_ready': 'Image download finished; startup watchdog is idle'}[status]
        except (VastError, OSError, ValueError, RuntimeError, KeyError) as exc:
            _log(SERVICE, f'Image startup observation unavailable: {type(exc).__name__}', level='WARNING')
            marker, elapsed, verified, status = {}, 0, False, 'waiting_evidence'
            reason = 'Provider startup evidence unavailable; no automatic replacement authorized'
        def save(current):
            if (current['control_generation'] != record['control_generation'] or current['status'] != 'running'
                    or current['phase'] != 'optimize' or not policy(current)[0] or open_replacement(current)):
                raise VastError('Loop control changed during startup observation', 409)
            state = copy.deepcopy(current.get('startup_watchdog') or {})
            state.update(worker_id=worker['id'], job_id=native['id'], checked_at=now,
                         progress=marker, stalled_seconds=elapsed, verified=verified, status=status, reason=reason)
            current['startup_watchdog'] = state
        record = self.store.update(record['owner'], record['id'], save)
        self.updated_record = record
        if status != 'stalled':
            return False
        try:
            data = review(self.queue, record, worker['id'])
            GPUReplacement(self.store, self.queue, self.backend).begin(record['owner'], record['id'],
                worker['id'], record['control_generation'], data['snapshot_digest'], uuid.uuid4().hex,
                automatic_startup=digest(record['startup_watchdog']))
        except VastError as exc:
            # A newer control/start or incomplete authorization is a non-destructive wait.
            _log(SERVICE, 'Automatic startup replacement waiting for verified authorization: ' + str(exc), level='WARNING')
            return False
        return True
