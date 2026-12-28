"""Private SQLite benchmark history for frozen Vast workloads and observed counters."""
from __future__ import annotations

from contextlib import contextmanager
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sqlite3
import threading
import time
import zipfile

from backend.core.file_lock import advisory_file_lock
from backend.optimize.optimizer_workload import estimate_coin_candles, estimate_snapshot
from backend.core.logging_helpers import human_log as _log
from backend.core.secure_files import ensure_private_directory, secure_private_file
from backend.vast.vast_jobs import job_id
from backend.vast.vast_provider import VastError
from backend.vast.vast_throughput import LOG_TAIL_BYTES, observe_throughput

SERVICE = 'VastPerformance'
TERMINAL = {'completed', 'failed', 'cancelled'}
SAMPLING_PHASES = {'provisioning', 'uploading', 'running', 'collecting'}
HARDWARE = ('machine_id', 'gpu_name', 'vram_gb', 'cpu_cores', 'cpu_name', 'ram_gb',
            'gpu_mem_bw_gbps', 'pcie_bw_gbps', 'price_hour_usd', 'download_gb_usd', 'upload_gb_usd')
METRICS = ('gpu_percent', 'cpu_percent', 'ram_used_bytes', 'ram_total_bytes',
           'vram_used_bytes', 'vram_total_bytes')


def encoded(value):
    """Use stable JSON for hashes and strict database payloads."""
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    """Identify a workload without persisting its complete configuration."""
    return hashlib.sha256(encoded(value).encode()).hexdigest()


def load_config(path):
    """Use PBGui's canonical PB8 config loader."""
    from backend.pb8.pb8_config import load_pb8_config
    return load_pb8_config(path)


def candle_rows(path):
    """Read only a NumPy header, never materialize candle arrays or allow pickle."""
    from numpy.lib import format as fmt

    def header(stream):
        """Return the row count of a numeric two-dimensional candle array."""
        version = fmt.read_magic(stream)
        if version not in ((1, 0), (2, 0)):
            raise ValueError('Unsupported candle header')
        shape, _, dtype = (fmt.read_array_header_1_0(stream) if version == (1, 0)
                           else fmt.read_array_header_2_0(stream))
        structured = (len(shape) == 1 and dtype.names and
                      all(name in dtype.names and dtype[name].kind in 'iuf' for name in ('ts','o','h','l','c')))
        if dtype.hasobject or not (structured or (len(shape) == 2 and shape[1] >= 5 and dtype.kind in 'iuf')):
            raise ValueError('Invalid candle shape')
        return int(shape[0])

    if path.suffix == '.npy':
        with path.open('rb') as stream:
            return header(stream)
    with zipfile.ZipFile(path) as archive:
        with archive.open('candles.npy') as stream:
            return header(stream)


def workload_metadata(store, row, image, stop=None):
    """Describe frozen exported input; consumed runtime candle counts remain unknown."""
    folder = store.directory(row['id']) / 'input'
    config_path = folder / 'optimize.json'
    if (not (folder / 'manifest.json').is_file() or not config_path.is_file()
            or folder.is_symlink() or config_path.is_symlink()):
        return {'fingerprint': None, 'reason': 'Frozen input unavailable'}
    manifest = store.read(row['id'], 'input/manifest.json')
    if config_path.stat().st_size > 16 * 1024**2:
        raise ValueError('Oversized optimizer config')
    native=row.get('runtime','pb8')=='pb9'
    if native:
        from backend.pb7.pb7_config import inspect_frozen_pb9_metadata
        from backend.pb9.pb9_config import PB9ConfigError
        from backend.pb9.pb9_config_storage import PB9FileContext

        context = PB9FileContext(folder.absolute(), None, None, cancel_event=stop)
        try:
            config = inspect_frozen_pb9_metadata(
                'optimize.json', context=context, expected_revision=manifest.get('config_sha256'),
            )['metadata']
        except PB9ConfigError as exc:
            if exc.error_codes == ('config_revision_conflict',):
                return {'fingerprint': None, 'reason': 'Frozen config checksum mismatch'}
            if exc.error_codes == ('helper_cancelled',):
                raise InterruptedError('Performance collection stopped') from None
            raise
    else:
        if hashlib.sha256(config_path.read_bytes()).hexdigest() != manifest.get('config_sha256'):
            return {'fingerprint': None, 'reason': 'Frozen config checksum mismatch'}
        config = copy.deepcopy(load_config(config_path))
    config.pop('pbgui', None)
    config.get('live', {}).pop('user', None)
    bt, opt = config.get('backtest', {}), config.get('optimize', {})
    for key in ('ohlcv_source_dir', 'hlcvs_data_dir', 'base_dir'):
        bt.pop(key, None)
    opt.pop('n_cpus', None)
    opt.get('gpu', {}).pop('exact_workers', None)
    # Compact PB9 snapshots retain only the config and checksummed manifest locally.
    compact = native and not (folder / 'ohlcv').exists()
    job_intent = {}
    if native and (folder.parent / 'intent.json').is_file():
        job_intent = store.read(row['id'], 'intent.json')
    if compact and hashlib.sha256((folder / 'manifest.json').read_bytes()).hexdigest() != job_intent.get('manifest_sha256'):
        return {'fingerprint': None, 'reason': 'Frozen manifest checksum mismatch'}
    launch = None
    files = []
    rows, counted, symbols, exchanges, resolutions = 0, 0, set(), set(), set()
    for entry in manifest.get('files', []):
        if stop and stop.is_set():
            raise InterruptedError('Performance collection stopped')
        relative = Path(entry.get('path', ''))
        if native and entry.get('path') == 'launch_options.json':
            options = folder / relative
            if launch is not None or not re.fullmatch('[0-9a-f]{64}', str(entry.get('sha256', ''))):
                return {'fingerprint': None, 'reason': 'Invalid launch options'}
            if not compact and (options.is_symlink() or not options.is_file()
                    or options.stat().st_size > 1024**2 or options.stat().st_size != entry.get('bytes')
                    or hashlib.sha256(options.read_bytes()).hexdigest() != entry.get('sha256')):
                return {'fingerprint': None, 'reason': 'Invalid launch options'}
            launch = entry['sha256']
            continue
        if (relative.is_absolute() or '..' in relative.parts or '\\' in str(relative)
                or any(ord(c) < 32 for c in str(relative)) or len(relative.parts) != 5
                or relative.parts[0] != 'ohlcv' or relative.suffix not in ('.npz', '.npy')
                or not re.fullmatch(r'[a-f0-9]{64}', str(entry.get('sha256', '')))):
            return {'fingerprint': None, 'reason': 'Unsupported input manifest'}
        files.append({key: entry.get(key) for key in ('path', 'sha256', 'bytes')})
        exchanges.add(relative.parts[1]); resolutions.add(relative.parts[2])
        symbols.add((relative.parts[1], relative.parts[3]))
        if compact:
            continue
        path = folder / relative
        try:
            path.resolve(strict=True).relative_to(folder.resolve(strict=True))
            if path.is_symlink():
                raise ValueError('Linked candle file')
            rows += candle_rows(path); counted += 1
        except (OSError, ValueError, KeyError, zipfile.BadZipFile):
            # Metadata explicitly records incomplete coverage; no estimated row count.
            if len(files) - counted == 1:
                _log(SERVICE, 'Exported candle header unavailable for ' + row['id'], level='WARNING')
    revision = manifest.get('pb8_revision')
    identity = {'schema': 1, 'config': config, 'files': sorted(files, key=lambda x: x['path']),
                'revision': revision, 'image': image,
                'sweep_plan': manifest.get('sweep_plan'), 'validation_plan': manifest.get('validation_plan')}
    if job_intent.get('overlay_image') or job_intent.get('history_multiplier'):
        identity.update(overlay=job_intent.get('overlay_image'), history_multiplier=job_intent.get('history_multiplier'))
    if launch:
        identity['launch_sha256'] = launch
    approved = config.get('live', {}).get('approved_coins', {})
    unresolved_coins = False
    if native:
        bot=config.get('bot') or {}
        shared=(bot.get('global') or {}).get('universe') or {}
        approved={}
        for side in ('long','short'):
            node=bot.get(side) or {};universe=node.get('universe') or {}
            values=universe.get('approved_coins')
            ignored=universe.get('ignored_coins')
            values=shared.get('approved_coins',[]) if values is None else values
            ignored=shared.get('ignored_coins',[]) if ignored is None else ignored
            if not node.get('enabled', True):
                approved[side] = []
            elif (not isinstance(values, list) or not isinstance(ignored, list)
                  or not all(isinstance(value, str) for value in [*values, *ignored])):
                unresolved_coins = True
                approved[side] = []
            else:
                approved[side] = sorted(set(values) - set(ignored))
    coins = sorted(set(approved.get('long', []) + approved.get('short', []))) if isinstance(approved, dict) else []
    if unresolved_coins:
        coins = []
    bounds = opt.get('bounds', {})
    parameters = sum(isinstance(value, list) and len(value) >= 2 and value[0] != value[1]
                     for value in bounds.values()) if isinstance(bounds, dict) else None
    if native:
        def count_bounds(node):
            """Count native nested search ranges without importing a legacy config model."""
            if isinstance(node,dict):return sum(count_bounds(value) for value in node.values())
            return int(isinstance(node,list) and len(node)>=2 and node[0]!=node[1])
        parameters=count_bounds(bounds)
    fingerprint = digest(identity) if files and revision and image else None
    return dict(estimated_coin_candles=None if native else estimate_coin_candles(config),
                **({'runtime':'pb9'} if native else {}), fingerprint=fingerprint, reason=None if fingerprint else 'Incomplete workload identity',
                revision=revision, image=image, worker_image=job_intent.get('overlay_image') or image,
                history_multiplier=job_intent.get('history_multiplier'), coins=coins, coin_count=None if unresolved_coins else len(coins), exchanges=sorted(exchanges),
                exported_symbols=len(symbols), resolutions=sorted(resolutions),
                scenario_count=len(bt.get('scenarios') or []) or 1, scenarios=bt.get('scenarios') or [],
                start_date=bt.get('start_date'), end_date=bt.get('end_date'),
                exported_candles=rows if counted == len(files) and files else None,
                counted_files=counted, data_files=len(files), data_bytes=sum(x.get('bytes') or 0 for x in files),
                consumed_candles=None, parameter_count=parameters, objectives=opt.get('scoring', []),
                population_size=opt.get('population_size') or opt.get('gpu', {}).get('population_size'),
                algorithm=opt.get('backend'), seed=opt.get('seed'), iterations=opt.get('iters'),
                gpu_settings={key: value for key, value in opt.get('gpu', {}).items()
                              if key in {'population_size', 'batch_size', 'dtype', 'precision', 'fidelity',
                                         'exact_batch_size', 'proxy_batch_size', 'auto_lean_parallelism'}},
                dataset_fingerprint=digest(identity['files']))


def summarize(samples, price=None):
    """Weight throughput by covered seconds and never bridge reset counters."""
    previous = None
    duration = proxy = exact = 0
    proxy_rates, exact_rates = [], []
    for sample in samples:
        if previous:
            seconds = sample['sampled_at'] - previous['sampled_at']
            dp, de = sample['proxy_total'] - previous['proxy_total'], sample['exact_total'] - previous['exact_total']
            if (seconds >= 10 and dp >= 0 and de >= 0
                    and sample.get('counter_kind', 'proxy_exact') == previous.get('counter_kind', 'proxy_exact')):
                duration += seconds; proxy += dp; exact += de
                proxy_rates.append(60 * dp / seconds); exact_rates.append(60 * de / seconds)
        previous = sample
    return dict(covered_seconds=duration, proxy_delta=proxy, exact_delta=exact,
                proxy_per_minute=60 * proxy / duration if duration else None,
                exact_per_minute=60 * exact / duration if duration else None,
                proxy_rate_min=min(proxy_rates) if proxy_rates else None,
                proxy_rate_max=max(proxy_rates) if proxy_rates else None,
                exact_rate_min=min(exact_rates) if exact_rates else None,
                exact_rate_max=max(exact_rates) if exact_rates else None,
                exact_per_usd=3600 * exact / duration / price if duration and price and price > 0 else None,
                samples=len(samples))


class PerformanceHistory:
    """Own short-lived SQLite connections; history is independent of queue job retention."""

    def __init__(self, root):
        """Place the private database beside the Vast queue."""
        self.root = Path(root)
        self.path = self.root / 'performance.sqlite3'

    @contextmanager
    def connection(self):
        """Serialize schema and transactions across API/collector processes."""
        ensure_private_directory(self.root)
        with advisory_file_lock(self.root / '.performance-db'):
            secure_private_file(self.path)
            if not self.path.exists():
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                os.close(fd)
            connection = sqlite3.connect(self.path, timeout=10)
            connection.row_factory = sqlite3.Row
            try:
                if connection.execute('PRAGMA user_version').fetchone()[0] not in (0, 1):
                    raise ValueError('Unsupported performance database version')
                connection.executescript('''
                    CREATE TABLE IF NOT EXISTS runs (
                      id TEXT PRIMARY KEY, fingerprint TEXT, updated REAL NOT NULL, payload TEXT NOT NULL);
                    CREATE INDEX IF NOT EXISTS runs_workload ON runs(fingerprint,updated);
                    CREATE TABLE IF NOT EXISTS samples (
                      run_id TEXT NOT NULL, kind TEXT NOT NULL, bucket INTEGER NOT NULL,
                      stamp REAL NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(run_id,kind,bucket));
                    CREATE TABLE IF NOT EXISTS measurements (
                      run_id TEXT NOT NULL, kind TEXT NOT NULL, ts_ms INTEGER NOT NULL, payload TEXT NOT NULL,
                      PRIMARY KEY(run_id,kind,ts_ms,payload)) WITHOUT ROWID;
                    CREATE TABLE IF NOT EXISTS erased_runs (id TEXT PRIMARY KEY);
                    PRAGMA user_version=1;
                ''')
                with connection:
                    yield connection
            finally:
                connection.close()
                secure_private_file(self.path)

    def _with_workload_estimate(self, value):
        """Backfill display metadata from surviving snapshots without rewriting history."""
        workload = value.setdefault('workload', {})
        if 'estimated_coin_candles' not in workload:
            workload['estimated_coin_candles'] = (None if workload.get('runtime')=='pb9' else estimate_snapshot(
                self.root / 'jobs' / job_id(value['id']) / 'input/optimize.json', self.root))
        return value

    def get(self, identifier):
        """Return a retained run including aggregate statistics."""
        with self.connection() as db:
            row = db.execute('SELECT payload FROM runs WHERE id=?', (job_id(identifier),)).fetchone()
        return self._with_workload_estimate(json.loads(row['payload'])) if row else None

    def pending_ids(self):
        """Recover unfinished observations once at startup without unpacking old workloads."""
        if not self.path.exists():
            return set()
        with self.connection() as db:
            rows = db.execute(
                "SELECT id FROM runs WHERE CASE WHEN json_valid(payload) "
                "THEN json_extract(payload,'$.status') END IN (?,?,?,?)",
                tuple(sorted(SAMPLING_PHASES)),
            ).fetchall()
        return {job_id(row['id']) for row in rows}

    def record(self, run, samples, telemetry=None, *, events=()):
        """Idempotently keep the latest counter/telemetry observation per minute."""
        identifier = job_id(run['id'])
        with self.connection() as db:
            if db.execute('SELECT 1 FROM erased_runs WHERE id=?', (identifier,)).fetchone():
                return None
            db.executemany('INSERT OR IGNORE INTO measurements VALUES (?,?,?,?)',
                           ((identifier, *event) for event in events))
            for kind, values in (('counter', samples), ('telemetry', [telemetry] if telemetry else [])):
                for sample in values:
                    stamp = sample['sampled_at']
                    db.execute('''INSERT INTO samples VALUES (?,?,?,?,?)
                      ON CONFLICT(run_id,kind,bucket) DO UPDATE SET stamp=excluded.stamp,payload=excluded.payload
                      WHERE excluded.stamp > samples.stamp''',
                               (identifier, kind, int(stamp // 60), stamp, encoded(sample)))
            counters = [json.loads(row[0]) for row in db.execute(
                "SELECT payload FROM samples WHERE run_id=? AND kind='counter' ORDER BY stamp", (identifier,))]
            old = db.execute('SELECT payload FROM runs WHERE id=?', (identifier,)).fetchone()
            old = json.loads(old[0]) if old else {}
            if (old.get('source_generation') or 0) > (run.get('source_generation') or 0):
                run = copy.deepcopy(old)
            run['summary'] = summarize(counters, run.get('hardware', {}).get('price_hour_usd'))
            if counters:
                run['first_counter_at'] = min([item['sampled_at'] for item in samples] +
                                               [old.get('first_counter_at') or counters[0]['sampled_at']])
                start = run.get('setup_started_at') or run.get('created_at')
                run['startup_to_first_counter_seconds'] = max(0, run['first_counter_at'] - start) if start else None
                run['summary']['proxy_total'] = counters[-1]['proxy_total']
                run['summary']['exact_total'] = counters[-1]['exact_total']
            run['fingerprint'] = run.get('workload', {}).get('fingerprint')
            db.execute('''INSERT INTO runs VALUES (?,?,?,?) ON CONFLICT(id) DO UPDATE SET
                fingerprint=excluded.fingerprint,updated=excluded.updated,payload=excluded.payload''',
                       (identifier, run['fingerprint'], run['captured_at'], encoded(run)))
        return run

    def list_runs(self, limit=100, offset=0, fingerprint=None, *, runtime=None):
        """Page retained runs with optional strict workload filtering."""
        clause, args = (' WHERE fingerprint=?', [fingerprint]) if fingerprint else ('', [])
        if runtime is not None:
            if runtime not in {'pb8','pb9'}:raise ValueError('Unsupported performance runtime')
            clause+=(' AND ' if clause else ' WHERE ')+"coalesce(json_extract(payload,'$.workload.runtime'),'pb8')=?"
            args.append(runtime)
        with self.connection() as db:
            total = db.execute('SELECT count(*) FROM runs' + clause, args).fetchone()[0]
            rows = db.execute('SELECT payload FROM runs' + clause + ' ORDER BY updated DESC,id LIMIT ? OFFSET ?',
                              args + [limit, offset]).fetchall()
            counts = {(row[0], row[1]): row[2] for row in db.execute(
                "SELECT fingerprint,json_extract(payload,'$.hardware.machine_id'),count(*) FROM runs "
                "WHERE fingerprint IS NOT NULL AND json_extract(payload,'$.summary.covered_seconds') > 0 "
                "GROUP BY fingerprint,json_extract(payload,'$.hardware.machine_id')")}
        values = [self._with_workload_estimate(json.loads(row[0])) for row in rows]
        for value in values:
            machine = value.get('hardware', {}).get('machine_id')
            value['comparable_host_runs'] = counts.get((value.get('fingerprint'), machine), 0) if machine else None
        return {'runs': values, 'total': total, 'offset': offset, 'limit': limit}

    def series(self, identifier):
        """Return one rental's bounded, minute-resolution counter and utilization history."""
        with self.connection() as db:
            rows = db.execute('SELECT kind,payload FROM samples WHERE run_id=? ORDER BY stamp LIMIT 10000',
                              (job_id(identifier),)).fetchall()
        return {kind: [json.loads(row['payload']) for row in rows if row['kind'] == kind]
                for kind in ('counter', 'telemetry')}

    def complete_series(self, store, identifier, stop=None):
        """Recover gaps from the verified final snapshot in bounded, interruptible batches."""
        from backend.vast.vast_measurements import observations
        from itertools import islice

        folder = store.directory(job_id(identifier)) / 'final-results'
        log = folder / 'optimizer.log'
        if folder.is_symlink() or log.is_symlink() or not log.is_file():
            return
        with log.open('rb') as stream:
            def lines():
                """Skip overlong diagnostic lines and check shutdown between reads."""
                while stream.tell() < 128 * 1024**2:
                    if stop and stop.is_set():
                        raise InterruptedError('Performance collection stopped')
                    line = stream.readline(8193)
                    if not line:
                        return
                    if len(line) <= 8192 and line.endswith(b'\n'):
                        yield line
            source = observations(lines())
            while chunk := list(islice(source, 512)):
                with self.connection() as db:
                    if not db.execute('SELECT 1 FROM runs WHERE id=?', (identifier,)).fetchone():
                        return
                    db.executemany('INSERT OR IGNORE INTO measurements VALUES (?,?,?,?)',
                                   ((identifier, *event) for event in chunk))

    def report_run(self, identifier):
        """Summarize private numeric series without including raw worker output."""
        run = self.get(identifier)
        if run is None:
            return None
        with self.connection() as db:
            observations = db.execute("""
                SELECT avg(CASE WHEN kind='hardware' THEN json_extract(payload,'$.sm_mhz') END) mhz,
                       avg(CASE WHEN kind='hardware' THEN json_extract(payload,'$.watts') END) watts,
                       avg(CASE WHEN kind='hardware' THEN json_extract(payload,'$.temp_c') END) temp,
                       sum(kind='trial') trials, sum(kind='plateau') plateaus
                FROM measurements WHERE run_id=?""", (identifier,)).fetchone()
            widths = db.execute('''
                SELECT DISTINCT json_extract(payload,'$.batch') AS width FROM measurements
                WHERE run_id=? AND kind='plateau' AND width BETWEEN 1 AND 10000000
                ORDER BY width LIMIT 32''', (identifier,)).fetchall()
        run['observations'] = dict(observations, plateau_batches=[int(row[0]) for row in widths])
        return run

    def storage_rows(self):
        """List logical payload sizes without attributing shared SQLite pages to files."""
        if not self.path.exists():
            return []
        with self.connection() as db:
            return db.execute("""
                WITH sizes AS (
                    SELECT run_id, sum(length(payload)) AS n FROM samples GROUP BY run_id
                    UNION ALL SELECT run_id, sum(length(payload)) FROM measurements GROUP BY run_id)
                SELECT id, updated, json_extract(payload,'$.status') AS status,
                       json_extract(payload,'$.hardware.gpu_name') AS gpu,
                       length(payload)+coalesce(extra.n,0) AS bytes
                FROM runs LEFT JOIN (SELECT run_id,sum(n) n FROM sizes GROUP BY run_id) extra
                  ON extra.run_id=runs.id""").fetchall()

    def delete_runs(self, identifiers, *, expected_updated=None):
        """Delete aggregate and sampled performance history for validated run IDs."""
        values = sorted({job_id(identifier) for identifier in identifiers})
        if not values:
            return 0
        placeholders = ','.join('?' for _ in values)
        with self.connection() as db:
            if expected_updated is not None:
                current = db.execute("SELECT updated FROM runs WHERE id=?", (values[0],)).fetchone()
                if len(values) != 1 or not current or current[0] != expected_updated:
                    return 0
            # An in-flight final sample must never resurrect a user-erased run.
            db.executemany('INSERT OR IGNORE INTO erased_runs VALUES (?)', [(i,) for i in values])
            db.execute(f'DELETE FROM measurements WHERE run_id IN ({placeholders})', values)
            removed = db.execute(
                f'DELETE FROM runs WHERE id IN ({placeholders})', values).rowcount
            db.execute(f'DELETE FROM samples WHERE run_id IN ({placeholders})', values)
        return removed


def collect_run(store, history, row, log_root, stop=None):
    """Snapshot a job from local immutable inputs and already synchronized logs only."""
    identifier = job_id(row['id'])
    prior = history.get(identifier)
    if (prior and row.get('status') in TERMINAL and prior.get('source_generation') == row.get('generation')
            and prior.get('workload', {}).get('fingerprint')):
        return prior
    lease = row.get('lease_id') or identifier
    try:
        intent_path = store.directory(lease) / 'intent.json'
        intent = store.read(lease, 'intent.json') if intent_path.is_file() else {}
    except VastError as exc:
        if exc.status != 404:
            raise
        intent = {}  # Already-retained history does not depend on rental retention.
    offer = intent.get('offer') or (prior or {}).get('hardware', {})
    image = intent.get('image') or (prior or {}).get('workload', {}).get('image')
    workload = prior.get('workload') if prior else None
    if not workload or not workload.get('dataset_fingerprint') or workload.get('image') != image:
        try:
            workload = workload_metadata(store, row, image, stop)
        except InterruptedError:
            raise
        except Exception as exc:
            _log(SERVICE, 'Workload identity unavailable: ' + type(exc).__name__, level='WARNING')
            workload = {'fingerprint': None, 'reason': 'Workload metadata unavailable', 'image': image}
    events = []
    log = Path(log_root) / ('vast_' + identifier + '.log')
    if log.is_file() and not log.is_symlink():
        with log.open('rb') as stream:
            stream.seek(max(0, os.fstat(stream.fileno()).st_size - LOG_TAIL_BYTES))
            tail = stream.read(LOG_TAIL_BYTES)
            observe_throughput(store, identifier, tail)
            if row.get('runtime') == 'pb9':
                from backend.vast.vast_measurements import observations
                events = list(observations(tail.splitlines()))
        row = store.read(identifier)
    if row.get('runtime') == 'pb9':
        from backend.vast.vast_runtime_metrics import GPU_FIELDS, capture_legacy_gpu_sample
        row = capture_legacy_gpu_sample(store, row)
    throughput = row.get('throughput') or {}
    now = time.time()
    run = {key: row.get(key) for key in ('id', 'config_name', 'status', 'created_at', 'started_at',
        'setup_started_at', 'finished_at', 'elapsed_seconds', 'stop_reason', 'deleted_at')}
    run.update(captured_at=now, source_generation=row.get('generation'), workload=workload,
               hardware={key: offer.get(key) for key in HARDWARE}, workers=row.get('workers'),
               cpu_allocation_resolved=row.get('cpu_allocation_resolved', False),
               gpu_tuning=copy.deepcopy(row.get('gpu_tuning'))
                   if isinstance(row.get('gpu_tuning'), dict) else None)
    if row.get('status') in TERMINAL:
        run['ended_at'] = row.get('finished_at') or (prior or {}).get('ended_at') or row.get('updated_at')
    start = row.get('setup_started_at')
    end = run.get('ended_at') or now
    price = offer.get('price_hour_usd')
    incoming = row.get('transfer_input_bytes', 0) if row.get('uploaded') else (row.get('upload_progress') or {}).get('bytes', 0)
    outgoing = (row.get('downloaded_bytes') or 0) + (row.get('live_pareto_bytes') or 0)
    transfer = (incoming or 0) / 1e9 * (offer.get('download_gb_usd') or 0) + outgoing / 1e9 * (offer.get('upload_gb_usd') or 0)
    compute = max(0, min(end, intent.get('deadline') or end) - start) / 3600 * price if start and price else None
    run['cost_estimate'] = {'compute_usd': compute, 'transfer_usd': transfer,
                            'total_usd': compute + transfer if compute is not None else None}
    metrics = row.get('runtime_metrics') or {}
    stamp = metrics.get('sampled_at')
    fresh = metrics.get('available') and isinstance(stamp, (int, float)) and 0 <= now - stamp <= 90
    telemetry = {'sampled_at': run.get('ended_at') or now, 'phase': row.get('status'),
                 'metrics_sampled_at': stamp if fresh else None,
                 **{key: metrics.get(key) if fresh else None for key in METRICS},
                 'exact_outstanding': (row.get('exact_queue') or {}).get('outstanding')
                     if now - (row.get('exact_queue') or {}).get('sampled_at', 0) <= 90 else None}
    if row.get('runtime') == 'pb9':
        from backend.vast.vast_throughput import with_block_rates
        run['valid_results'] = row.get('valid_results')
        stats = row.get('pb9_block_stats')
        if stats is not None:
            run['throughput'] = with_block_rates({'sampled_at': throughput.get('sampled_at')}, stats)
        elif prior and prior.get('throughput'):
            run['throughput'] = prior['throughput']
        run['workload'] = dict(workload, runtime='pb9', estimated_coin_candles=row.get('estimated_coin_candles'))
        run['deadline'] = intent.get('deadline')
        if fresh:
            telemetry.update({key: metrics.get(key) for key in GPU_FIELDS})
        run['runtime_metrics'] = {key: metrics.get(key) for key in
                                  (*METRICS, *GPU_FIELDS, 'sampled_at')}
        run['gpu_summary'] = row.get('gpu_summary') or {}
        if lease != identifier and (store.directory(lease) / 'state.json').is_file():
            worker = store.read(lease)
            billing = worker.get('billing') or {}
            if billing.get('instance_id') == worker.get('instance_id'):
                run['instance_cost_usd'] = billing.get('amount_usd')
        if run.get('instance_cost_usd') is None and prior:
            run['instance_cost_usd'] = prior.get('instance_cost_usd')
    run['last_metrics_sampled_at'] = stamp if fresh else (prior or {}).get('last_metrics_sampled_at')
    if prior and prior.get('status') == row.get('status') and (not fresh or stamp == prior.get('last_metrics_sampled_at')):
        telemetry = None
    if row.get('runtime') == 'pb9' and row.get('status') in TERMINAL and prior:
        history.complete_series(store, identifier, stop)
    return history.record(run, throughput.get('samples') or [], telemetry, events=events)


class PerformanceCollector:
    """API-owned local sampler with interruptible scheduling and deterministic shutdown."""

    def __init__(self, store, log_root, interval=60):
        """Bind the collector to one store; constructors do not start background work."""
        self.store, self.log_root, self.interval = store, Path(log_root), interval
        self.history = PerformanceHistory(store.root)
        self.stop_event = threading.Event()
        self.thread = None
        self._idle_states = {}
        self._tracked = set()
        self._recovered = False

    @staticmethod
    def _state_stamp(directory):
        """Detect state replacement/edits without decoding unchanged inactive jobs."""
        parent = directory.lstat()
        state = (directory / 'state.json').lstat()
        if not stat.S_ISDIR(parent.st_mode) or not stat.S_ISREG(state.st_mode):
            raise ValueError('Invalid performance job state')
        return (parent.st_dev, parent.st_ino, state.st_dev, state.st_ino,
                state.st_size, state.st_mtime_ns, state.st_ctime_ns)

    def _remember_idle(self, identifier, stamp):
        """Retain only a bounded file identity, never frozen input or job payloads."""
        if identifier in self._idle_states or len(self._idle_states) < 4096:
            self._idle_states[identifier] = stamp

    def scan(self):
        """Sample active jobs and their final transition; leave historical jobs alone."""
        if not self._recovered:
            self._tracked.update(self.history.pending_ids())
            self._recovered = True
        folder = self.store.root / 'jobs'
        if not folder.exists():
            self._idle_states.clear()
            self._tracked.clear()
            return
        seen = set()
        for directory in folder.iterdir():
            if self.stop_event.is_set():
                break
            if not re.fullmatch(r'[a-f0-9]{32}', directory.name) or directory.is_symlink() or not directory.is_dir():
                continue
            identifier = directory.name
            seen.add(identifier)
            try:
                stamp = self._state_stamp(directory)
                if identifier not in self._tracked and self._idle_states.get(identifier) == stamp:
                    continue
                row = self.store.read(identifier)
                if row.get('id') != identifier:
                    raise ValueError('Performance job identity mismatch')
                if row.get('kind') in {'worker', 'calibration'}:
                    self._tracked.discard(identifier)
                    self._remember_idle(identifier, stamp)
                    continue
                active = row.get('status') in SAMPLING_PHASES
                if not active and identifier not in self._tracked:
                    self._remember_idle(identifier, stamp)
                    continue
                # Retain retry ownership if recording or finalization fails.
                self._tracked.add(identifier)
                self._idle_states.pop(identifier, None)
                collect_run(self.store, self.history, row, self.log_root, self.stop_event)
                if not active:
                    self._tracked.discard(identifier)
                    self._remember_idle(identifier, stamp)
            except InterruptedError:
                break
            except Exception as exc:
                _log(SERVICE, 'Performance snapshot unavailable: ' + type(exc).__name__, level='WARNING')
        self._tracked.intersection_update(seen)
        self._idle_states = {key: value for key, value in self._idle_states.items() if key in seen}

    def run(self):
        """Keep recording without an open browser while the API is running."""
        while not self.stop_event.is_set():
            try:
                self.scan()
            except Exception as exc:
                _log(SERVICE, 'Performance scan unavailable: ' + type(exc).__name__, level='WARNING')
            if self.stop_event.wait(self.interval):
                break

    def start(self):
        """Start exactly one owned thread."""
        if self.thread is None:
            self.stop_event.clear()
            self.thread = threading.Thread(target=self.run, name='vast-performance', daemon=False)
            try:
                self.thread.start()
            except Exception:
                self.thread = None
                raise

    def stop(self):
        """Signal immediately; the API joins outside its event loop."""
        self.stop_event.set()

    def join(self):
        """Drain local reads and release the thread reference."""
        if self.thread is not None:
            self.thread.join()
            self.thread = None
        self._idle_states.clear()
        self._tracked.clear()
        self._recovered = False
