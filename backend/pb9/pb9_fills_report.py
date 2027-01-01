"""On-demand native PB9 fills reports for saved results, kept in a bounded cache.

PB9 renders the report offline from saved fills and its cached candles. Results
and archives are only read; every output belongs to PBGui's own report cache.
"""
from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import csv
import datetime as dt
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tempfile
import threading
import time

import numpy as np
import psutil

from backend.core.logging_helpers import human_log as _log
from backend.core.secure_files import ensure_private_directory
from backend.pb9.pb9_backtest_runtime import launch_environment

SERVICE = 'BacktestV9'
TIMEOUT_SECONDS = 300
MAX_PENDING = 8
MAX_JOBS = 64
MAX_REPORTS = 30
MAX_CACHE_BYTES = 300 * 1024 * 1024
MAX_REPORT_BYTES = 100 * 1024 * 1024
# About 27 coins over six years render in under a minute; larger runs start with 90 days.
AUTO_FULL_COIN_DAYS = 60_000
RANGE_DAYS = {'90d': 90, '365d': 365}
_HELPER = Path(__file__).with_name('pb9_fills_report_helper.py')
_SOURCES = ('src/fills_report.py', 'src/tools/backtest_report.py',
            'src/tools/fills_report_static/template.html', 'src/tools/fills_report_static/app.js')


class FillsReportError(ValueError):
    """An actionable reason why PB9 cannot render this result."""


def _candle_file(directory: Path, dataset: dict, key: str, allowed_root: Path | None) -> Path:
    """Resolve a dataset file like PB9; archives may only use PB9's own cache."""
    raw = dataset.get(key)
    if isinstance(raw, str) and raw and '\x00' not in raw:
        path = Path(raw)
        candidates = [path] if path.is_absolute() else [directory / path]
        cache = dataset.get('hlcv_cache_dir')
        if not path.is_absolute() and isinstance(cache, str) and cache:
            candidates.append(Path(cache) / path)
        for candidate in candidates:
            if candidate.is_file() and (allowed_root is None
                                        or candidate.resolve().is_relative_to(allowed_root.resolve())):
                return candidate.resolve()
    raise FillsReportError('The candle data of this backtest is no longer in the PB9 cache on this PC. '
                           'Run the backtest again to create its fills report.')


def _candle_shape(path: Path) -> tuple[int, int, int]:
    """Read rows, coins and byte size from the header without loading candles."""
    try:
        with (gzip.open(path, 'rb') if path.suffix == '.gz' else path.open('rb')) as stream:
            version = np.lib.format.read_magic(stream)
            reader = (np.lib.format.read_array_header_1_0 if version == (1, 0)
                      else np.lib.format.read_array_header_2_0)
            shape, _, dtype = reader(stream)
        rows, coins, columns = shape
    except (OSError, EOFError, ValueError) as exc:
        raise FillsReportError('The cached candle data of this backtest cannot be read.') from exc
    return rows, coins, rows * coins * columns * dtype.itemsize


def _last_fill_day(path: Path) -> dt.date:
    """Read only the ends of the native ledger and reject results without fills."""
    try:
        with path.open('rb') as stream:
            header = next(csv.reader([stream.readline().decode()]), [])
            stream.seek(0, os.SEEK_END)
            stream.seek(max(0, stream.tell() - 65536))
            last = next(csv.reader([stream.read().decode(errors='replace').strip().splitlines()[-1]]))
        if last == header:
            raise FillsReportError('This backtest has no fills.')
        value = last[header.index('timestamp')]
        if re.fullmatch(r'\d+(\.0)?', value):
            return dt.datetime.fromtimestamp(float(value) / 1000, tz=dt.timezone.utc).date()
        return dt.datetime.fromisoformat(value).date()
    except FillsReportError:
        raise
    except (OSError, ValueError, IndexError, StopIteration, OverflowError) as exc:
        raise FillsReportError('The saved fills of this backtest cannot be read.') from exc


def _window(selection: str, start, end, last_day: dt.date, coin_days: float) -> tuple[str, list[str]]:
    """Turn a menu choice into a UTC window; an empty window means the full run."""
    if selection == 'auto':
        selection = 'full' if coin_days <= AUTO_FULL_COIN_DAYS else '90d'
    if selection == 'full':
        return selection, []
    if selection in RANGE_DAYS:
        last = last_day + dt.timedelta(days=1)
        return selection, [(last - dt.timedelta(days=RANGE_DAYS[selection])).isoformat(), last.isoformat()]
    if selection != 'custom':
        raise FillsReportError('Unknown report range.')
    try:
        first, last = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
        # The selected end day is included.
        last += dt.timedelta(days=1)
    except (TypeError, ValueError, OverflowError):
        raise FillsReportError('Choose a valid start and end date.') from None
    if first >= last:
        raise FillsReportError('The start date must not be after the end date.')
    return selection, [first.isoformat(), last.isoformat()]


class FillsReports:
    """Own one render worker, its child process and the bounded report cache."""

    def __init__(self):
        """Create no thread before the first request."""
        self._lock = threading.Lock()
        self._jobs: OrderedDict[str, dict] = OrderedDict()
        self._executor = None
        self._stop = threading.Event()

    def request(self, root: Path, directory: Path, paths: dict, *, selection='auto', start=None, end=None,
                archived=False) -> dict:
        """Return a cached report or queue exactly one render for the same input."""
        source = Path(paths['pb9dir'])
        if not all((source / name).is_file() for name in _SOURCES):
            raise FillsReportError('The installed PB9 version has no fills report. Update PB9.')
        fills, dataset_path = directory / 'fills.csv', directory / 'dataset.json'
        try:
            dataset = json.loads(dataset_path.read_text(encoding='utf-8'))
            if not isinstance(dataset, dict):
                raise ValueError('dataset')
        except (OSError, ValueError) as exc:
            raise FillsReportError('The dataset information of this backtest is missing or invalid.') from exc
        last_day = _last_fill_day(fills)
        allowed = source / 'caches' if archived else None
        candles = _candle_file(directory, dataset, 'hlcvs_file', allowed)
        _candle_file(directory, dataset, 'timestamps_file', allowed)
        rows, coins, size = _candle_shape(candles)
        selection, window = _window(selection, start, end, last_day, rows / 1440 * coins)
        identity = [str(directory), window]
        for path in (fills, dataset_path, *(source / name for name in _SOURCES)):
            info = path.stat()
            identity.append([info.st_mtime_ns, info.st_size])
        key = hashlib.sha256(json.dumps(identity).encode()).hexdigest()[:32]
        with self._lock:
            if self._stop.is_set():
                raise FillsReportError('PBGui is shutting down.')
            job = self._jobs.get(key)
            if job is None or job['status'] in {'error', 'ready'}:
                job = {'status': 'ready', 'range': selection}
                report = self.path(root, key)
                if report.is_file():
                    os.utime(report)  # Keep recently opened reports in the cache.
                else:
                    if sum(item['status'] in {'queued', 'running'} for item in self._jobs.values()) >= MAX_PENDING:
                        raise FillsReportError('Too many fills reports are waiting. Try again shortly.')
                    job['status'] = 'queued'
                    if self._executor is None:
                        self._executor = ThreadPoolExecutor(1, thread_name_prefix='pb9-fills-report')
                    self._executor.submit(self._render, root, key, directory, paths, window, size)
                self._jobs[key] = job
                self._jobs.move_to_end(key)
                for old in [name for name, item in self._jobs.items()
                            if item['status'] in {'error', 'ready'}][:max(0, len(self._jobs) - MAX_JOBS)]:
                    del self._jobs[old]
            return {'id': key, **job}

    def status(self, root: Path, key: str) -> dict | None:
        """Report progress; a finished file remains valid after an API restart."""
        with self._lock:
            job = self._jobs.get(key)
            if job is not None and job['status'] != 'ready':
                return {'id': key, **job}
        return {'id': key, 'status': 'ready'} if self.path(root, key).is_file() else None

    @staticmethod
    def path(root: Path, key: str) -> Path:
        """Map only generated identifiers to cache files."""
        if not re.fullmatch(r'[0-9a-f]{32}', key):
            raise FillsReportError('Invalid report identifier.')
        return root / (key + '.html')

    def _render(self, root, key, directory, paths, window, size):
        """Publish one complete report or a retained, actionable error."""
        with self._lock:
            job = self._jobs[key]
            job['status'] = 'running'
        outcome = {'status': 'ready'}
        work = None
        try:
            # PB9 loads the whole candle array regardless of the selected window.
            needed = 500 * 1024 ** 2 + int(size * 1.2)
            available = psutil.virtual_memory().available
            if available < needed + 512 * 1024 ** 2:
                raise FillsReportError(f'Not enough free memory: this report needs about {needed / 1024 ** 3:.1f} GB, '
                                       f'{available / 1024 ** 3:.1f} GB are available.')
            ensure_private_directory(root)
            for stale in root.glob('.render-*'):
                if time.time() - stale.stat().st_mtime > 2 * TIMEOUT_SECONDS:
                    shutil.rmtree(stale, ignore_errors=True)
            work = Path(tempfile.mkdtemp(prefix='.render-', dir=root))
            self._run(directory, paths, window, work)
            report = work / 'fills.html'
            if not report.is_file() or report.stat().st_size > MAX_REPORT_BYTES:
                raise FillsReportError('PB9 did not create a usable fills report.')
            html = report.read_bytes()
            # The report supports PBGui's dark theme through this attribute.
            report.write_bytes(html.replace(b'<html lang="en">', b'<html lang="en" data-theme="dark">', 1))
            os.replace(report, self.path(root, key))
            self._evict(root, key)
        except FillsReportError as exc:
            outcome = {'status': 'error', 'detail': str(exc)}
            _log(SERVICE, f'PB9 fills report: {exc}', level='WARNING')
        except Exception as exc:
            outcome = {'status': 'error', 'detail': 'The fills report could not be created. See the PBGui log.'}
            _log(SERVICE, f'PB9 fills report failed: {type(exc).__name__}: {exc}', level='ERROR')
        finally:
            if work is not None:
                shutil.rmtree(work, ignore_errors=True)
            with self._lock:
                job.update(outcome)

    def _run(self, directory, paths, window, work):
        """Own the child process group until exit, timeout or API shutdown."""
        command = [paths['pb9venv'], '-I', '-B', str(_HELPER), paths['pb9dir'], str(directory), str(work), *window]
        environment = {**launch_environment(paths['pb9venv']), 'MPLBACKEND': 'Agg'}
        errors = work / 'stderr.log'
        with errors.open('wb') as stream:
            process = subprocess.Popen(command, cwd=work, env=environment, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.DEVNULL, stderr=stream, start_new_session=True)
            deadline = time.monotonic() + TIMEOUT_SECONDS
            try:
                while process.poll() is None:
                    if self._stop.wait(.1):
                        raise FillsReportError('PBGui stopped before the report was finished.')
                    if time.monotonic() > deadline:
                        raise FillsReportError('The report took too long. Choose a shorter range.')
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
        if process.returncode:
            lines = errors.read_text(encoding='utf-8', errors='replace').strip().splitlines()
            _log(SERVICE, f'PB9 report tool exited with {process.returncode}: {lines[-1][:500] if lines else ""}',
                 level='ERROR')
            raise FillsReportError('PB9 could not create this fills report. See the PBGui log.')

    @staticmethod
    def _evict(root, keep):
        """Remove the oldest reports beyond the file and size limits."""
        reports = sorted(((path.stat(), path) for path in root.glob('*.html') if path.stem != keep),
                         key=lambda item: item[0].st_mtime, reverse=True)
        total = (root / (keep + '.html')).stat().st_size
        for index, (info, path) in enumerate(reports, start=2):
            total += info.st_size
            if index > MAX_REPORTS or total > MAX_CACHE_BYTES:
                path.unlink(missing_ok=True)

    def start(self):
        """Accept requests again after an API lifespan restart."""
        self._stop.clear()

    def close(self):
        """Stop the child process and join the worker; safe to call repeatedly."""
        self._stop.set()
        with self._lock:
            executor, self._executor = self._executor, None
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=True)
        with self._lock:
            self._jobs.clear()
