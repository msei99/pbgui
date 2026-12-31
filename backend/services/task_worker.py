from __future__ import annotations

if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import asyncio
import json
import os
import select
import signal
import shlex
import shutil
import subprocess
import sys
import time
import threading
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import wraps
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import append_managed_transcript_line, human_log as _log

SERVICE = "TaskWorker"

from backend.market.hyperliquid_aws import (
    download_hyperliquid_l2book_aws,
    get_hyperliquid_archive_day_range_aws,
)
from backend.market.hyperliquid_best_1m import (
    _is_stock_perp_coin,
    classify_hyperliquid_pre_donor_gap,
    improve_best_hyperliquid_1m_archive_for_coin,
)
from backend.market.binance_best_1m import get_current_market_inception_ms, improve_best_binance_1m_for_coin, _coin_dir as _binance_storage_coin_dir
from backend.market.bybit_best_1m import finalize_bybit_1m_day_for_coin, get_day_path as get_bybit_day_path, improve_best_bybit_1m_for_coin, get_storage_coin_dir as _bybit_storage_coin_dir
from backend.market.bitget_best_1m import (
    DAY_MS as _BITGET_DAY_MS,
    INCEPTION_DEFAULT as _BITGET_INCEPTION_DEFAULT,
    MIN_DAY_CANDLES as _BITGET_MIN_DAY_CANDLES,
    BitgetUnavailableSymbolError,
    RateLimiter as _BitgetRateLimiter,
    REST_RATE_PER_SECOND as _BITGET_REST_RATE_PER_SECOND,
    REST_WORKERS as _BITGET_REST_WORKERS,
    _build_end_time_cursors as _bitget_build_end_time_cursors,
    _bucket_rows as _bitget_bucket_rows,
    _coin_to_bitget_symbol,
    _bitget_day_path,
    _day_start_ms as _bitget_day_start_ms,
    _find_inception_ms as _bitget_find_inception_ms,
    _read_day_npz as _bitget_read_day_npz,
    _rest_fetch_range as _bitget_rest_fetch_range,
    _write_candles_for_day as _bitget_write_candles_for_day,
    improve_best_bitget_1m_for_coin,
    get_storage_coin_dir as _bitget_storage_coin_dir,
)
from backend.market.okx_best_1m import (
    REST_RATE_PER_SECOND as _OKX_REST_RATE_PER_SECOND,
    RateLimiter as _OkxRateLimiter,
    improve_best_okx_1m_for_coin,
    get_storage_coin_dir as _okx_storage_coin_dir,
)
from backend.market.market_data import (
    append_exchange_download_log,
    get_market_data_root_dir,
    load_aws_profile_credentials,
    load_aws_profile_region,
    normalize_market_data_coin_dir,
)
from backend.market.market_data_sources import get_source_codes_for_day, get_oldest_day_with_source_code, remove_days_from_index, SOURCE_CODE_L2BOOK
from backend.market.market_data_integrity import (
    SUPPORTED_EXCHANGES,
    catalog_operation_lock,
    bybit_storage_market_status,
    catalog_summary,
    compare_catalogs_readonly,
    create_gzip_snapshot,
    daily_missing_minutes,
    install_reference_snapshot,
    integrity_job_lock,
    known_source_gap_minutes,
    list_integrity_issues,
    normalize_hyperliquid_fallback_envelopes,
    record_daily_file,
    record_proven_source_gap,
    reference_database_path,
    reference_operation_lock,
    remove_catalog_before_day,
    remove_removed_coin_data,
    repair_coin_from_storage,
    scan_exchange,
    storage_market_status,
    validation_to_dict,
)
from backend.core.github_archive import publish_release_asset, release_asset_url
from backend.core import pbgui_purefunc
from backend.services.task_queue import (
    _task_queue_lock,
    ensure_task_dirs,
    get_task_state_dir,
    get_job_log_path,
    is_pid_running,
    list_jobs,
    move_job_file,
    update_job_file,
    enqueue_job,
)
from backend.services.task_worker_ownership import acquire_task_worker_lifetime, claim_task_worker
from backend.services.inventory_cache import refresh_coin as _refresh_inventory_coin, sweep_cache_mtimes as _sweep_cache_mtimes


_STOP = False
OKX_BEST_1M_PIPELINE_WORKERS = 2
BITGET_DISTRIBUTED_CHUNK_DAYS = 30
BITGET_REMOTE_DOWNLOAD_WORKERS = 12
BITGET_DISTRIBUTED_SEGMENT_RETRIES = 2
BITGET_REMOTE_SEGMENT_RETRIES = 3
BITGET_SSH_OPTIONS = [
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=20",
    "-o", "ServerAliveInterval=15",
    "-o", "ServerAliveCountMax=2",
]
OHLCV_COPY_EXCHANGES: dict[str, dict[str, str]] = {
    "binance": {"label": "Binance USDM", "storage": "binanceusdm"},
    "binanceusdm": {"label": "Binance USDM", "storage": "binanceusdm"},
    "bybit": {"label": "Bybit", "storage": "bybit"},
    "okx": {"label": "OKX", "storage": "okx"},
    "bitget": {"label": "Bitget", "storage": "bitget"},
    "hyperliquid": {"label": "Hyperliquid", "storage": "hyperliquid"},
}


def _serialized_integrity_mutation(func):
    """Keep normal builders from overlapping integrity repair or deletion jobs."""
    @wraps(func)
    def wrapped(*args, **kwargs):
        with integrity_job_lock():
            return func(*args, **kwargs)

    return wrapped


def _fmt_bytes_short(value: Any) -> str:
    """Format byte counts for compact worker logs."""

    try:
        size = float(value or 0)
    except Exception:
        size = 0.0
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    unit = units[0]
    for unit in units:
        if abs(size) < 1024.0 or unit == units[-1]:
            break
        size /= 1024.0
    if unit == "B":
        return f"{int(size)} B"
    return f"{size:.2f} {unit}"

OHLCV_COPY_MODE = "update"
OHLCV_COPY_TARGET_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-@")
OHLCV_COPY_REMOTE_PATH_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789/._-")
OHLCV_COPY_RSYNC_STAT_LABELS = (
    "Number of files",
    "Number of regular files transferred",
    "Total file size",
    "Total transferred file size",
    "Total bytes sent",
    "Total bytes received",
)


def _handle_stop(signum, frame):
    global _STOP
    _STOP = True


def _parse_day(day: str) -> datetime:
    return datetime.strptime(str(day).strip(), "%Y%m%d")


def _iter_day_chunks(start_day: str, end_day: str, chunk_days: int) -> list[tuple[str, str]]:
    d0 = _parse_day(start_day).date()
    d1 = _parse_day(end_day).date()
    if d1 < d0:
        raise ValueError("end_day must be >= start_day")
    cur = d0
    out: list[tuple[str, str]] = []
    while cur <= d1:
        ce = min(d1, cur + timedelta(days=int(chunk_days) - 1))
        out.append((cur.strftime("%Y%m%d"), ce.strftime("%Y%m%d")))
        cur = ce + timedelta(days=1)
    return out


def _iter_days(start_day: str, end_day: str) -> list[str]:
    d0 = _parse_day(start_day).date()
    d1 = _parse_day(end_day).date()
    if d1 < d0:
        raise ValueError("end_day must be >= start_day")
    out: list[str] = []
    cur = d0
    while cur <= d1:
        out.append(cur.strftime("%Y%m%d"))
        cur = cur + timedelta(days=1)
    return out


def _requeue_stale_running_jobs(max_age_s: int = 3600) -> None:
    """Recover abandoned jobs under the queue lock, preserving live or launching jobs."""
    running_dir = get_task_state_dir("running")
    now = int(time.time())
    if not running_dir.is_dir():
        return
    with _task_queue_lock():
        for p in sorted(running_dir.glob("*.json")):
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                wpid = int(data.get("worker_pid") or 0)
                if wpid > 0 and is_pid_running(wpid):
                    continue
                age = now - int(p.stat().st_mtime)
                # Moving to running and publishing a worker PID are separate
                # steps. Never reclaim a newly claimed job during that handoff.
                threshold = 60 if wpid > 0 else max(60, int(max_age_s))
                if age < threshold:
                    continue
                cancelled = bool(data.get("cancel_requested"))
                state = "failed" if cancelled else "pending"
                update_job_file(p, mutate=lambda obj: obj.update({
                    "status": state,
                    "error": "cancelled" if cancelled else "requeued after worker exit",
                    "worker_pid": 0,
                    "run_started_ts": 0,
                    "finished_ts": now if cancelled else 0,
                    "manual_parallel": False,
                    "run_requested": False,
                    "run_requested_ts": 0,
                }))
                move_job_file(p, state)
                _job_log(f"recovered abandoned job {p.name} to {state} (age={age}s)", level="WARNING")
            except FileNotFoundError:
                continue
            except Exception as exc:
                _job_log(f"could not recover running job {p.name}: {exc}", level="WARNING")


@dataclass
class JobContext:
    path: Path
    obj: dict[str, Any]


def _load_job(path: Path) -> dict[str, Any] | None:
    try:
        import json

        obj = json.loads(path.read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def _is_cancel_requested(job_path: Path) -> bool:
    obj = _load_job(job_path)
    if not obj:
        return False
    return bool(obj.get("cancel_requested"))


def _job_log(msg: str, level: str = "INFO") -> None:
    append_exchange_download_log("hyperliquid", f"[worker] {msg}", level=level)


def _append_to_job_log(job_id: str, msg: str) -> None:
    """Append one timestamped line to the canonical managed job transcript."""
    try:
        p = get_job_log_path(job_id)
        ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        append_managed_transcript_line(p, f"{ts}  {msg}", "jobs")
    except Exception as exc:
        _log(
            SERVICE,
            f"Failed to append job transcript: {exc}",
            level="WARNING",
            meta={"operation": "append_job_log", "job_id": job_id},
        )


def _init_job_log(job_id: str) -> None:
    """Rotate any existing per-job log before a fresh run begins.

    Renames the old file to ``<job_id>.prev.log`` so crash history is
    preserved without polluting the current run's log with stale entries.
    Without this, a requeued job would APPEND to the log from the previous
    (crashed) run, making the log appear doubled.
    """
    try:
        p = get_job_log_path(job_id)
        p.parent.mkdir(parents=True, exist_ok=True)
        with advisory_file_lock(p):
            if p.exists():
                prev = p.with_name(f"{job_id}.prev.log")
                os.replace(p, prev)
    except Exception as exc:
        _log(
            SERVICE,
            f"Failed to initialize job transcript: {exc}",
            level="WARNING",
            meta={"operation": "init_job_log", "job_id": job_id},
        )


def _recent_corrupt_l2book_files(*, coin: str, since_ts: float) -> list[str]:
    coin_u = str(coin or "").strip().upper()
    if not coin_u:
        return []
    base = Path(__file__).resolve().parents[2] / "data" / "ohlcv" / "hyperliquid" / "l2Book" / coin_u
    if not base.exists():
        return []
    out: list[str] = []
    try:
        for p in base.glob("*.corrupt.*"):
            try:
                if p.stat().st_mtime >= float(since_ts):
                    out.append(p.name)
            except Exception:
                continue
    except Exception:
        return []
    return sorted(out)


def _hours_missing_in_1m_src(*, coin: str, day: str) -> list[int]:
    """Return hour numbers (0..23) where 1m_src has no minute coverage."""

    coin_dir = normalize_market_data_coin_dir("hyperliquid", coin)
    if not coin_dir:
        return list(range(24))

    codes = get_source_codes_for_day(exchange="hyperliquid", coin=coin_dir, day=day)
    if not isinstance(codes, list) or len(codes) < 1440:
        return list(range(24))

    out: list[int] = []
    for hour in range(24):
        h0 = hour * 60
        h1 = h0 + 60
        hour_codes = codes[h0:h1]
        if not any(int(c or 0) > 0 for c in hour_codes):
            out.append(hour)
    return out


class _DbSyncProgress:
    """Persist DB Sync progress in the shared task job file."""

    def __init__(self, job_path: Path, total: int) -> None:
        self.job_path = job_path
        self.total = max(1, int(total))
        self.completed = 0
        self.current = "Queued"
        self.steps: list[dict[str, Any]] = []
        self._publish()

    def _publish(self) -> None:
        update_job_file(
            self.job_path,
            mutate=lambda obj: obj.update(
                {
                    "progress": {
                        "total": self.total,
                        "completed": self.completed,
                        "current": self.current,
                        "steps": list(self.steps),
                    }
                }
            ),
        )
        if _is_cancel_requested(self.job_path):
            raise RuntimeError("cancelled")

    def set_current(self, label: str) -> None:
        self.current = str(label)
        self._publish()

    def advance(self, label: str, detail: Any = None) -> None:
        self.completed = min(self.total, self.completed + 1)
        self.current = str(label)
        self.steps.append({"label": self.current, "detail": detail, "completed": self.completed, "total": self.total})
        self._publish()


def _run_db_sync(job_path: Path, payload: dict[str, Any]) -> None:
    """Execute one DB Sync with a worker-owned short-lived SSH pool."""
    from api import db_tools
    from master.async_pool import AsyncSSHPool

    job = payload.get("job") if isinstance(payload.get("job"), dict) else {}
    if not job:
        raise ValueError("DB Sync job snapshot is missing")
    progress = _DbSyncProgress(job_path, int(payload.get("total") or 1))

    async def execute() -> dict[str, Any]:
        pool = AsyncSSHPool()
        pool.load_vps_configs()
        db_tools._monitor = SimpleNamespace(pool=pool, store=SimpleNamespace(host_meta={}))
        remote_hosts = {
            str(target)
            for target in [job.get("source"), *(job.get("targets") or [])]
            if str(target or "") and str(target) != "local"
        }
        try:
            for hostname in sorted(remote_hosts):
                if not await pool.connect(hostname):
                    raise ConnectionError(f"Unable to connect to DB Sync target {hostname}")
            return await db_tools.run_sync_job_snapshot(job, progress)
        finally:
            await pool.disconnect_all()

    result = asyncio.run(execute())
    update_job_file(
        job_path,
        mutate=lambda obj: obj.update(
            {
                "result": result,
                "progress": {
                    "total": progress.total,
                    "completed": progress.total,
                    "current": "Completed",
                    "steps": list(progress.steps),
                },
            }
        ),
    )


def _run_job(job_path: Path) -> None:
    obj = _load_job(job_path)
    if not obj:
        move_job_file(job_path, "failed")
        return

    if bool(obj.get("cancel_requested")):
        update_job_file(job_path, mutate=lambda o: o.update({"status": "failed", "error": "cancelled", "run_requested": False, "run_requested_ts": 0}))
        move_job_file(job_path, "failed")
        return

    jtype = str(obj.get("type") or "").strip()
    payload = obj.get("payload")
    payload = payload if isinstance(payload, dict) else {}

    def mark_error(err: str) -> None:
        update_job_file(job_path, mutate=lambda o: o.update({"status": "failed", "error": str(err), "run_requested": False, "run_requested_ts": 0, "finished_ts": int(time.time())}))

    # Stamp this worker's PID so _requeue_stale_running_jobs on a concurrent
    # worker startup can check whether we are still alive before stealing the job.
    update_job_file(job_path, mutate=lambda o: o.update({"status": "running", "error": "", "worker_pid": os.getpid(), "run_started_ts": int(time.time()), "finished_ts": 0}))

    try:
        if jtype == "hl_aws_l2book_auto":
            _run_hl_aws_l2book_auto(job_path, payload)
        elif jtype == "hl_best_1m":
            _run_hl_best_1m(job_path, payload)
        elif jtype == "binance_best_1m":
            _run_binance_best_1m(job_path, payload)
        elif jtype == "bybit_best_1m":
            _run_bybit_best_1m(job_path, payload)
        elif jtype == "bitget_best_1m":
            _run_bitget_best_1m(job_path, payload)
        elif jtype == "bitget_best_1m_distributed":
            _run_bitget_best_1m_distributed(job_path, payload)
        elif jtype == "okx_best_1m":
            _run_okx_best_1m(job_path, payload)
        elif jtype == "ohlcv_copy":
            _run_ohlcv_copy(job_path, payload)
        elif jtype == "ohlcv_copy_dry_run":
            _run_ohlcv_copy(job_path, payload, dry_run=True)
        elif jtype == "db_sync":
            _run_db_sync(job_path, payload)
        elif jtype == "ohlcv_integrity_scan":
            with integrity_job_lock():
                _run_ohlcv_integrity_scan(job_path, payload)
        elif jtype == "ohlcv_hyperliquid_normalize_fallback":
            with integrity_job_lock():
                _run_ohlcv_hyperliquid_normalize_fallback(job_path, payload)
        elif jtype == "ohlcv_integrity_repair":
            with integrity_job_lock():
                _run_ohlcv_integrity_repair(job_path, payload)
        elif jtype == "ohlcv_integrity_repair_all":
            with integrity_job_lock():
                _run_ohlcv_integrity_repair_all(job_path, payload)
        elif jtype == "ohlcv_removed_coin_delete":
            with integrity_job_lock():
                _run_ohlcv_removed_coin_delete(job_path, payload)
        elif jtype == "ohlcv_removed_coins_delete":
            with integrity_job_lock():
                _run_ohlcv_removed_coins_delete(job_path, payload)
        elif jtype == "ohlcv_checksum_publish":
            _run_ohlcv_checksum_publish(job_path, payload)
        elif jtype == "ohlcv_checksum_reference":
            _run_ohlcv_checksum_reference(job_path, payload)
        else:
            raise RuntimeError(f"Unknown job type: {jtype}")

        update_job_file(job_path, mutate=lambda o: o.update({"status": "done", "run_requested": False, "run_requested_ts": 0, "finished_ts": int(time.time())}))
        move_job_file(job_path, "done")
    except Exception as e:
        _job_log(f"job error {job_path.name}: {e}")
        cancel_requested = _is_cancel_requested(job_path)
        if _STOP and job_path.exists() and not cancel_requested:
            try:
                update_job_file(
                    job_path,
                    mutate=lambda o: o.update(
                        {
                            "status": "pending",
                            "error": "worker stopped; requeued",
                            "worker_pid": 0,
                            "run_started_ts": 0,
                            "finished_ts": 0,
                            "manual_parallel": False,
                            "run_requested": False,
                            "run_requested_ts": 0,
                        }
                    ),
                )
                move_job_file(job_path, "pending")
                _job_log(f"worker stopping; requeued job {job_path.name}", level="WARNING")
                return
            except Exception as requeue_exc:
                _job_log(f"failed to requeue stopped job {job_path.name}: {requeue_exc}", level="ERROR")
        mark_error("cancelled" if cancel_requested else str(e))
        move_job_file(job_path, "failed")


def _run_ohlcv_integrity_scan(job_path: Path, payload: dict[str, Any]) -> None:
    """Populate the daily checksum catalog from existing OHLCV files."""
    exchange = str(payload.get("exchange") or "").strip().lower()
    if exchange not in SUPPORTED_EXCHANGES:
        raise ValueError("Unsupported integrity scan exchange")
    job = _load_job(job_path) or {}
    job_id = str(job.get("id") or job_path.stem)
    _append_to_job_log(job_id, f"Starting {exchange} OHLCV integrity scan")

    def progress(value: dict[str, Any]) -> None:
        update_job_file(job_path, mutate=lambda obj: obj.update({"progress": value}))

    result = scan_exchange(
        exchange,
        progress_cb=progress,
        stop_check=lambda: bool(_STOP or _is_cancel_requested(job_path)),
    )
    update_job_file(job_path, mutate=lambda obj: obj.update({"result": result}))
    _append_to_job_log(
        job_id,
        f"Completed scan: {result['files_scanned']} files, {result['invalid_days']} invalid days",
    )


def _run_ohlcv_hyperliquid_normalize_fallback(job_path: Path, payload: dict[str, Any]) -> None:
    """Normalize envelope bounds for existing Hyperliquid fallback candles."""
    job = _load_job(job_path) or {}
    job_id = str(job.get("id") or job_path.stem)
    _append_to_job_log(job_id, "Starting Hyperliquid other-exchange envelope normalization")

    def progress(value: dict[str, Any]) -> None:
        update_job_file(job_path, mutate=lambda obj: obj.update({"progress": value}))

    result = normalize_hyperliquid_fallback_envelopes(
        progress_cb=progress,
        stop_check=lambda: bool(_STOP or _is_cancel_requested(job_path)),
        dry_run=bool(payload.get("dry_run", False)),
    )
    update_job_file(job_path, mutate=lambda obj: obj.update({"result": result}))
    _append_to_job_log(
        job_id,
        f"Completed normalization: files={result['files_changed']}, candles={result['candles_changed']}, still_invalid={result['still_invalid']}",
    )


def _run_ohlcv_integrity_repair(job_path: Path, payload: dict[str, Any]) -> None:
    """Repair and revalidate one damaged closed OHLCV day."""
    exchange = str(payload.get("exchange") or "").strip().lower()
    storage_coin = str(payload.get("coin") or "").strip()
    day = str(payload.get("day") or "").strip()
    if exchange not in SUPPORTED_EXCHANGES:
        raise ValueError("Unsupported integrity repair exchange")
    job = _load_job(job_path) or {}
    job_id = str(job.get("id") or job_path.stem)
    update_job_file(
        job_path,
        mutate=lambda obj: obj.update(
            {
                "progress": {
                    "stage": "repairing",
                    "step": 0,
                    "total": 1,
                    "exchange": exchange,
                    "coin": storage_coin,
                    "day": day,
                }
            }
        ),
    )
    _append_to_job_log(job_id, f"Repairing {exchange} {storage_coin} {day}")
    if _is_cancel_requested(job_path):
        raise RuntimeError("cancelled")
    result = _repair_ohlcv_integrity_day(exchange=exchange, storage_coin=storage_coin, day=day)
    validation = result["validation"]
    update_job_file(
        job_path,
        mutate=lambda obj: obj.update(
            {
                "result": result,
                "progress": {
                    "stage": "done",
                    "step": 1,
                    "total": 1,
                    "exchange": exchange,
                    "coin": storage_coin,
                    "day": day,
                    "last_result": result,
                },
            }
        ),
    )
    if validation["status"] == "not_applicable":
        _append_to_job_log(
            job_id,
            "Repair completed: removed "
            f"{int(result.get('removed_pre_inception') or 0)} obsolete local day(s) before "
            f"verified {exchange} inception {result.get('inception_day') or 'unknown'}",
        )
    else:
        _append_to_job_log(job_id, f"Repair completed: {validation['candles']} candles")


def _remove_pre_inception_data(
    *,
    exchange: str,
    storage_coin: str,
    coin_dir: Path,
    inception_day: date,
    extra_days: set[str] | None = None,
) -> dict[str, int]:
    """Remove one verified obsolete instrument generation and its indexes."""
    pre_inception_paths: list[Path] = []
    if coin_dir.exists():
        for candidate in coin_dir.glob("*.npz"):
            try:
                candidate_day = datetime.strptime(candidate.stem, "%Y-%m-%d").date()
            except ValueError:
                continue
            if candidate_day >= inception_day:
                continue
            if candidate.is_symlink():
                raise RuntimeError("Refusing to remove a symlinked pre-inception day")
            if candidate.is_file():
                pre_inception_paths.append(candidate)

    pre_inception_days = {path.stem for path in pre_inception_paths}
    pre_inception_days.update(extra_days or set())
    for day_path in sorted(pre_inception_paths):
        with advisory_file_lock(day_path):
            if day_path.is_symlink():
                raise RuntimeError("Refusing to remove a symlinked pre-inception day")
            day_path.unlink(missing_ok=True)
    removed_source_days = remove_days_from_index(
        exchange=exchange,
        coin=storage_coin,
        days_to_remove=pre_inception_days,
    )
    removed_rows = remove_catalog_before_day(
        exchange=exchange,
        coin=storage_coin,
        before_day=inception_day,
    )
    return {
        "removed_pre_inception": len(pre_inception_paths),
        "removed_source_days": removed_source_days,
        "removed_catalog_rows": removed_rows,
    }


def _repair_ohlcv_integrity_day(*, exchange: str, storage_coin: str, day: str) -> dict[str, Any]:
    """Repair and catalog one exact damaged day."""
    if exchange not in SUPPORTED_EXCHANGES:
        raise ValueError("Unsupported integrity repair exchange")
    market = (
        bybit_storage_market_status(storage_coin)
        if exchange == "bybit"
        else storage_market_status(exchange, storage_coin)
    )
    if market["status"] == "removed":
        raise RuntimeError(f"{exchange} market is unavailable; repair is not applicable")
    day_obj = datetime.strptime(day, "%Y-%m-%d").date()

    if exchange != "bybit":
        coin = repair_coin_from_storage(exchange, storage_coin)
        if not coin:
            raise ValueError("Invalid repair coin")
        day_path = get_market_data_root_dir() / exchange / "1m" / storage_coin / f"{day}.npz"
        binance_inception_day: date | None = None
        if exchange == "binanceusdm":
            inception_ms = get_current_market_inception_ms(coin)
            if inception_ms is not None:
                binance_inception_day = datetime.fromtimestamp(inception_ms / 1000, tz=timezone.utc).date()
            if binance_inception_day is not None and day_obj < binance_inception_day:
                with catalog_operation_lock():
                    cleanup = _remove_pre_inception_data(
                        exchange=exchange,
                        storage_coin=storage_coin,
                        coin_dir=day_path.parent,
                        inception_day=binance_inception_day,
                        extra_days={day},
                    )
                return {
                    "repair": {"result": "not_applicable", "inception_day": binance_inception_day.isoformat()},
                    "validation": {
                        "status": "not_applicable",
                        "candles": 0,
                        "missing_minutes": 0,
                        "sha256": "",
                        "first_ts": None,
                        "last_ts": None,
                        "error": "",
                    },
                    "inception_day": binance_inception_day.isoformat(),
                    **cleanup,
                }
        if exchange == "hyperliquid":
            repair = improve_best_hyperliquid_1m_archive_for_coin(
                coin=coin,
                start_date_override=day,
                end_date=day,
                dry_run=False,
                refetch=False,
                archive_l2book=False,
            )
        elif exchange == "binanceusdm":
            repair = improve_best_binance_1m_for_coin(
                coin=coin,
                start_date_override=day,
                end_date=day,
                refetch=True,
            )
        elif exchange == "okx":
            repair = improve_best_okx_1m_for_coin(
                coin=coin,
                start_date_override=day,
                end_date=day,
                refetch=True,
            )
        else:
            repair = improve_best_bitget_1m_for_coin(
                coin=coin,
                start_date_override=day,
                end_date=day,
                refetch=True,
            )
        repair_payload = repair.to_dict()
        cleanup: dict[str, int] = {}
        if binance_inception_day is not None and day_obj == binance_inception_day:
            with catalog_operation_lock():
                cleanup = _remove_pre_inception_data(
                    exchange=exchange,
                    storage_coin=storage_coin,
                    coin_dir=day_path.parent,
                    inception_day=binance_inception_day,
                )
        local_days = sorted(
            path.stem
            for path in day_path.parent.glob("*.npz")
            if path.is_file() and not path.is_symlink()
        )
        validation = record_daily_file(
            exchange=exchange,
            coin=storage_coin,
            day=day,
            path=day_path,
            allow_inception_prefix=bool(local_days and local_days[0] == day)
            or binance_inception_day == day_obj,
            allowed_source_gap_minutes=known_source_gap_minutes(exchange, storage_coin, day),
        )
        normalization: dict[str, Any] | None = None
        if exchange == "hyperliquid" and not validation.valid:
            normalization = normalize_hyperliquid_fallback_envelopes(
                coin=storage_coin,
                day=day,
            )
            if int(normalization.get("candles_changed") or 0) > 0:
                validation = record_daily_file(
                    exchange=exchange,
                    coin=storage_coin,
                    day=day,
                    path=day_path,
                )
        source_gap: dict[str, Any] | None = None
        if not validation.valid and exchange == "hyperliquid":
            missing_minutes = daily_missing_minutes(day_path, day)
            day_is_historical = day_obj <= datetime.now(timezone.utc).date() - timedelta(days=5)
            if day_is_historical:
                source_gap = classify_hyperliquid_pre_donor_gap(
                    coin=coin,
                    day=day_obj,
                    missing_minutes=missing_minutes,
                )
                if not source_gap.get("eligible"):
                    donor_checks_complete = True
                    for source_name, prefix in (("binanceusdm", "binance"), ("bybit", "bybit")):
                        source = (source_gap.get("sources") or {}).get(source_name, {})
                        if source.get("status") == "absent":
                            continue
                        requested = int(repair_payload.get(f"{prefix}_days_requested") or 0)
                        completed = int(repair_payload.get(f"{prefix}_days_completed") or 0)
                        errors = int(repair_payload.get(f"{prefix}_fetch_errors") or 0)
                        if requested <= 0 or completed != requested or errors:
                            donor_checks_complete = False
                            break
                    if donor_checks_complete and len(source_gap.get("sources") or {}) == 2:
                        source_gap = {
                            **source_gap,
                            "eligible": True,
                            "reason": "external donor queries completed without the remaining minutes",
                        }
                if source_gap.get("eligible"):
                    validation = record_proven_source_gap(
                        exchange=exchange,
                        coin=storage_coin,
                        day=day,
                        path=day_path,
                    )
        if not validation.valid:
            raise RuntimeError(validation.error or f"Repaired {exchange} day failed integrity validation")
        return {
            "repair": repair_payload,
            "validation": validation_to_dict(validation),
            **({"normalization": normalization} if normalization is not None else {}),
            **({"source_gap": source_gap} if source_gap and source_gap.get("eligible") else {}),
            **({"inception_day": binance_inception_day.isoformat(), **cleanup} if binance_inception_day else {}),
        }

    suffix = "_USDT:USDT"
    coin = storage_coin[:-len(suffix)] if storage_coin.upper().endswith(suffix) else pbgui_purefunc.coin_from_symbol_code(storage_coin)
    if not coin:
        raise ValueError("Invalid repair coin")
    source_gap_minutes = known_source_gap_minutes(exchange, storage_coin, day)
    if source_gap_minutes:
        source_gap_path = get_bybit_day_path(coin, day)
        validation = record_daily_file(
            exchange=exchange,
            coin=storage_coin,
            day=day,
            path=source_gap_path,
            allowed_source_gap_minutes=source_gap_minutes,
        )
        if validation.valid:
            return {
                "repair": {"result": "known_source_gap", "path": str(source_gap_path)},
                "validation": validation_to_dict(validation),
            }
    with catalog_operation_lock():
        repair = finalize_bybit_1m_day_for_coin(
            coin=coin,
            day=day,
            verify_inception_independently=True,
        )
        if repair.get("result") == "not_applicable":
            inception_day = datetime.strptime(str(repair.get("inception_day") or ""), "%Y-%m-%d").date()
            coin_dir = get_bybit_day_path(coin, inception_day.isoformat()).parent
            cleanup = _remove_pre_inception_data(
                exchange=exchange,
                storage_coin=storage_coin,
                coin_dir=coin_dir,
                inception_day=inception_day,
                extra_days={day},
            )
            return {
                "repair": repair,
                "validation": {
                    "status": "not_applicable",
                    "candles": 0,
                    "missing_minutes": 0,
                    "sha256": "",
                    "first_ts": None,
                    "last_ts": None,
                    "error": "",
                },
                "inception_day": inception_day.isoformat(),
                **cleanup,
            }
        if repair.get("result") != "ok":
            raise RuntimeError(str(repair.get("error") or "Bybit day repair failed"))
        validation = record_daily_file(
            exchange=exchange,
            coin=storage_coin,
            day=day,
            path=Path(str(repair["path"])),
            allow_inception_prefix=int(repair.get("minutes_written") or 0) < 1440,
        )
    if not validation.valid:
        raise RuntimeError(validation.error or "Repaired day failed integrity validation")
    return {"repair": repair, "validation": validation_to_dict(validation)}


def _run_ohlcv_integrity_repair_all(job_path: Path, payload: dict[str, Any]) -> None:
    """Sequentially repair every damaged day while retaining individual failures."""
    exchange = str(payload.get("exchange") or "bybit").strip().lower()
    if exchange not in SUPPORTED_EXCHANGES:
        raise ValueError("Unsupported integrity repair exchange")
    job = _load_job(job_path) or {}
    job_id = str(job.get("id") or job_path.stem)
    coin_filter = str(payload.get("coin") or "").strip()
    issues = list_integrity_issues(exchange=exchange, limit=1_000_000)["rows"]
    if coin_filter:
        issues = [issue for issue in issues if str(issue.get("coin") or "") == coin_filter]
    total = len(issues)
    repaired = 0
    source_gaps = 0
    failed = 0
    skipped_unavailable = 0
    removed_pre_inception = 0
    failures: list[dict[str, str]] = []
    scope = f" for {coin_filter}" if coin_filter else ""
    _append_to_job_log(job_id, f"Starting repair all{scope} for {total} damaged {exchange} days")

    for index, issue in enumerate(issues, start=1):
        if _STOP or _is_cancel_requested(job_path):
            raise RuntimeError("cancelled")
        storage_coin = str(issue.get("coin") or "")
        day = str(issue.get("day") or "")
        if str(issue.get("market_status") or "") == "removed":
            skipped_unavailable += 1
            continue
        progress = {
            "stage": "repairing",
            "step": index - 1,
            "total": total,
            "exchange": exchange,
            "coin": storage_coin,
            "day": day,
            "repaired": repaired,
            "source_gaps": source_gaps,
            "failed": failed,
            "skipped_unavailable": skipped_unavailable,
            "removed_pre_inception": removed_pre_inception,
        }
        update_job_file(job_path, mutate=lambda obj, value=progress: obj.update({"progress": value}))
        try:
            for attempt in range(2):
                try:
                    result = _repair_ohlcv_integrity_day(
                        exchange=exchange,
                        storage_coin=storage_coin,
                        day=day,
                    )
                    break
                except Exception as exc:
                    transient = any(token in str(exc).lower() for token in ("networkerror", "requesttimeout", "timed out", "timeout"))
                    if attempt == 0 and transient:
                        _append_to_job_log(job_id, f"Transient repair failure coin={storage_coin} day={day}; retrying once")
                        time.sleep(1.0)
                        continue
                    raise
            removed_now = int(result.get("removed_pre_inception") or 0)
            if removed_now:
                removed_pre_inception += removed_now
                _append_to_job_log(
                    job_id,
                    f"Removed {removed_now} obsolete local day(s) for {storage_coin} before "
                    f"verified {exchange} inception {result.get('inception_day') or 'unknown'}",
                )
            if result["validation"]["status"] == "source_gap":
                source_gaps += 1
            elif result["validation"]["status"] != "not_applicable":
                repaired += 1
            if repaired and repaired % 25 == 0:
                _append_to_job_log(job_id, f"Repair all progress: {index}/{total}, repaired={repaired}, failed={failed}")
        except Exception as exc:
            failed += 1
            if len(failures) < 500:
                failures.append({"coin": storage_coin, "day": day, "error": str(exc)})
            _append_to_job_log(job_id, f"Repair failed coin={storage_coin} day={day}: {exc}")

    result = {
        "exchange": exchange,
        "coin": coin_filter,
        "total": total,
        "repaired": repaired,
        "source_gaps": source_gaps,
        "failed": failed,
        "skipped_unavailable": skipped_unavailable,
        "removed_pre_inception": removed_pre_inception,
        "failures": failures,
        "failures_truncated": failed > len(failures),
    }
    update_job_file(
        job_path,
        mutate=lambda obj: obj.update(
            {
                "result": result,
                "progress": {
                    "stage": "done",
                    "step": total,
                    "total": total,
                    "exchange": exchange,
                    "repaired": repaired,
                    "source_gaps": source_gaps,
                    "failed": failed,
                    "skipped_unavailable": skipped_unavailable,
                    "removed_pre_inception": removed_pre_inception,
                },
            }
        ),
    )
    _append_to_job_log(
        job_id,
        f"Repair all completed: repaired={repaired}, source_gaps={source_gaps}, failed={failed}, "
        f"skipped_unavailable={skipped_unavailable}, removed_pre_inception={removed_pre_inception}",
    )
    if failed:
        raise RuntimeError(f"Repair all completed partially with {failed} failed day(s)")


def _run_ohlcv_removed_coin_delete(job_path: Path, payload: dict[str, Any]) -> None:
    """Delete all PBGui OHLCV data for one market revalidated as removed."""
    exchange = str(payload.get("exchange") or "").strip().lower()
    coin = str(payload.get("coin") or "").strip()
    job = _load_job(job_path) or {}
    job_id = str(job.get("id") or job_path.stem)
    update_job_file(
        job_path,
        mutate=lambda obj: obj.update(
            {"progress": {"stage": "removing", "step": 0, "total": 1, "exchange": exchange, "coin": coin}}
        ),
    )
    _append_to_job_log(job_id, f"Removing PBGui OHLCV data for removed market {exchange} {coin}")
    if _STOP or _is_cancel_requested(job_path):
        raise RuntimeError("cancelled")
    result = remove_removed_coin_data(exchange=exchange, coin=coin)
    update_job_file(
        job_path,
        mutate=lambda obj: obj.update(
            {
                "result": result,
                "progress": {
                    "stage": "done",
                    "step": 1,
                    "total": 1,
                    "exchange": exchange,
                    "coin": coin,
                },
            }
        ),
    )
    _append_to_job_log(
        job_id,
        f"Removed {result['files']} files and {result['catalog_rows']} catalog rows for {coin}",
    )


def _run_ohlcv_removed_coins_delete(job_path: Path, payload: dict[str, Any]) -> None:
    """Delete selected unavailable markets sequentially while retaining partial results."""
    exchange = str(payload.get("exchange") or "").strip().lower()
    raw_coins = payload.get("coins")
    if exchange not in SUPPORTED_EXCHANGES:
        raise ValueError("Unsupported removed-market batch exchange")
    if not isinstance(raw_coins, list):
        raise ValueError("Removed-market batch coins are required")
    coins = list(dict.fromkeys(str(coin or "").strip() for coin in raw_coins if str(coin or "").strip()))
    if not coins:
        raise ValueError("Removed-market batch coins are required")
    job = _load_job(job_path) or {}
    job_id = str(job.get("id") or job_path.stem)
    removed = 0
    files = 0
    total_bytes = 0
    catalog_rows = 0
    failures: list[dict[str, str]] = []
    _append_to_job_log(job_id, f"Removing {len(coins)} unavailable {exchange} markets")

    for index, coin in enumerate(coins, start=1):
        if _STOP or _is_cancel_requested(job_path):
            raise RuntimeError("cancelled")
        progress = {
            "stage": "removing",
            "step": index - 1,
            "total": len(coins),
            "exchange": exchange,
            "coin": coin,
            "removed": removed,
            "failed": len(failures),
            "files": files,
            "bytes": total_bytes,
        }
        update_job_file(job_path, mutate=lambda obj, value=progress: obj.update({"progress": value}))
        try:
            result = remove_removed_coin_data(exchange=exchange, coin=coin)
            removed += 1
            files += int(result.get("files") or 0)
            total_bytes += int(result.get("bytes") or 0)
            catalog_rows += int(result.get("catalog_rows") or 0)
            _append_to_job_log(job_id, f"Removed unavailable market {exchange} {coin}")
        except Exception as exc:
            failures.append({"coin": coin, "error": str(exc)})
            _append_to_job_log(job_id, f"Failed to remove unavailable market {exchange} {coin}: {exc}")

    result = {
        "exchange": exchange,
        "total": len(coins),
        "removed": removed,
        "failed": len(failures),
        "files": files,
        "bytes": total_bytes,
        "catalog_rows": catalog_rows,
        "failures": failures,
    }
    update_job_file(
        job_path,
        mutate=lambda obj: obj.update(
            {
                "result": result,
                "progress": {
                    "stage": "done",
                    "step": len(coins),
                    "total": len(coins),
                    "exchange": exchange,
                    "removed": removed,
                    "failed": len(failures),
                    "files": files,
                    "bytes": total_bytes,
                },
            }
        ),
    )
    _append_to_job_log(
        job_id,
        f"Unavailable-market batch completed: removed={removed}, failed={len(failures)}, files={files}",
    )
    if failures:
        raise RuntimeError(f"Unavailable-market batch completed partially with {len(failures)} failed market(s)")


def _run_ohlcv_checksum_publish(job_path: Path, payload: dict[str, Any]) -> None:
    """Publish a consistent checksum snapshot to the selected own archive."""
    archive_name = str(payload.get("archive") or "").strip()
    if not archive_name:
        raise ValueError("Publish archive is required")
    job = _load_job(job_path) or {}
    job_id = str(job.get("id") or job_path.stem)
    publish_root = get_market_data_root_dir() / "_publish"
    output = publish_root / job_id / "checksums.sqlite.gz"
    with advisory_file_lock(publish_root / ".operation"):
        update_job_file(job_path, mutate=lambda obj: obj.update({"progress": {"stage": "snapshot", "step": 0, "total": 2}}))
        _append_to_job_log(job_id, f"Creating checksum snapshot for archive {archive_name}")
        try:
            with catalog_operation_lock():
                _require_checksum_publish_ready(job_path)
                snapshot = create_gzip_snapshot(output_path=output)
            update_job_file(job_path, mutate=lambda obj: obj.update({"progress": {"stage": "uploading", "step": 1, "total": 2}}))
            published = publish_release_asset(archive_name=archive_name, asset_path=output)
            result = {"snapshot": {key: snapshot[key] for key in ("bytes", "sha256")}, "published": published}
            update_job_file(
                job_path,
                mutate=lambda obj: obj.update({"result": result, "progress": {"stage": "done", "step": 2, "total": 2}}),
            )
            _append_to_job_log(job_id, f"Published checksum snapshot to {published['repository']}")
        finally:
            output.unlink(missing_ok=True)
            try:
                output.parent.rmdir()
            except OSError:
                pass


def _require_checksum_publish_ready(job_path: Path) -> None:
    """Reject snapshots while the catalog is incomplete or being mutated."""
    incomplete = [
        exchange
        for exchange in SUPPORTED_EXCHANGES
        if not bool(catalog_summary(exchange=exchange).get("initial_scan_complete"))
    ]
    if incomplete:
        raise RuntimeError(f"Initial OHLCV integrity scans are incomplete: {', '.join(incomplete)}")
    current_id = str((_load_job(job_path) or {}).get("id") or job_path.stem)
    for job in list_jobs(states=["pending", "running"], limit=0):
        if str(job.get("id") or "") == current_id:
            continue
        if str(job.get("type") or "") in {
            "ohlcv_integrity_scan",
            "ohlcv_hyperliquid_normalize_fallback",
            "ohlcv_integrity_repair",
            "ohlcv_integrity_repair_all",
            "ohlcv_removed_coin_delete",
            "ohlcv_removed_coins_delete",
        }:
            raise RuntimeError("OHLCV integrity data is currently being updated")


def _run_ohlcv_checksum_reference(job_path: Path, payload: dict[str, Any]) -> None:
    """Refresh and compare the selected public checksum reference archive."""
    archive_name = str(payload.get("archive") or "").strip()
    if not archive_name:
        raise ValueError("Reference archive is required")
    job = _load_job(job_path) or {}
    job_id = str(job.get("id") or job_path.stem)
    update_job_file(job_path, mutate=lambda obj: obj.update({"progress": {"stage": "downloading", "step": 0, "total": 2}}))
    _append_to_job_log(job_id, f"Downloading public checksum reference from archive {archive_name}")
    reference_path = reference_database_path()
    with reference_operation_lock(reference_path):
        installed = install_reference_snapshot(url=release_asset_url(archive_name))
        update_job_file(job_path, mutate=lambda obj: obj.update({"progress": {"stage": "comparing", "step": 1, "total": 2}}))
        comparison = compare_catalogs_readonly(reference_path=reference_path)
    result = {"reference": installed, "comparison": comparison}
    update_job_file(
        job_path,
        mutate=lambda obj: obj.update({"result": result, "progress": {"stage": "done", "step": 2, "total": 2}}),
    )
    _append_to_job_log(
        job_id,
        f"Reference comparison complete: {comparison['counts']['mismatch']} checksum mismatches",
    )


def start_pending_job(job_id: str) -> tuple[bool, str]:
    """Move one pending job to running and launch a detached one-shot runner.

    This path is used by the API `Run` action so it works immediately even when
    the long-running queue worker has not been restarted yet.
    """

    jid = str(job_id or "").strip()
    if not jid:
        return False, "Job ID is empty"

    _requeue_stale_running_jobs(max_age_s=60)
    pending_path = get_task_state_dir("pending") / f"{jid}.json"
    obj = _load_job(pending_path)
    if not obj:
        return False, "Job not found or not in pending state"
    if str(obj.get("status") or "").strip().lower() != "pending":
        return False, "Job not found or not in pending state"

    jtype = str(obj.get("type") or "").strip()
    if not jtype:
        return False, "Job type is missing"

    same_type_running = 0
    same_type_manual = 0
    running_dir = get_task_state_dir("running")
    for running_path in sorted(running_dir.glob("*.json")):
        running_obj = _load_job(running_path)
        if not running_obj:
            continue
        if str(running_obj.get("type") or "").strip() != jtype:
            continue
        same_type_running += 1
        if bool(running_obj.get("manual_parallel")):
            same_type_manual += 1

    if same_type_running >= 2 or same_type_manual >= 1:
        return False, f"Another manual {jtype} job is already running"

    try:
        update_job_file(
            pending_path,
            mutate=lambda o: o.update(
                {
                    "status": "pending",
                    "error": "",
                    "run_requested": False,
                    "run_requested_ts": 0,
                }
            ),
        )
        running_path = move_job_file(pending_path, "running")
        update_job_file(
            running_path,
            mutate=lambda o: o.update(
                {
                    "status": "running",
                    "error": "",
                    "manual_parallel": True,
                    "run_requested": False,
                    "run_requested_ts": 0,
                }
            ),
        )
    except Exception as exc:
        return False, f"Failed to prepare job start: {exc}"

    try:
        subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve().parents[2] / "backend/services/task_worker.py"), "--run-job", str(running_path)],
            cwd=str(Path(__file__).resolve().parents[2]),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        _job_log(f"started manual job {running_path.name} type={jtype} manual_parallel=1")
        return True, ""
    except Exception as exc:
        try:
            update_job_file(
                running_path,
                mutate=lambda o: o.update(
                    {
                        "status": "pending",
                        "manual_parallel": False,
                        "run_requested": False,
                        "run_requested_ts": 0,
                    }
                ),
            )
            move_job_file(running_path, "pending")
        except Exception:
            pass
        return False, f"Failed to launch manual runner: {exc}"


def run_single_job_file(job_path_str: str) -> int:
    """Run exactly one job file and exit.

    Used for the detached manual `Run` action from the API.
    """

    job_path = Path(str(job_path_str or "").strip())
    if not job_path.exists():
        return 1
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    _run_job(job_path)
    return 0


def _normalize_ohlcv_copy_exchange(exchange: Any) -> str:
    """Return the supported copy exchange key for a request value."""

    ex = str(exchange or "").strip().lower().replace("-", "")
    if ex == "binanceusdm":
        return "binance"
    return ex


def _normalize_ohlcv_copy_exchanges(raw_exchanges: Any) -> list[str]:
    """Validate and de-duplicate requested OHLCV copy exchanges."""

    if not isinstance(raw_exchanges, list):
        raw_exchanges = []
    exchanges: list[str] = []
    for raw_exchange in raw_exchanges:
        ex = _normalize_ohlcv_copy_exchange(raw_exchange)
        if not ex:
            continue
        if ex not in OHLCV_COPY_EXCHANGES:
            raise ValueError(f"Unsupported exchange for OHLCV copy: {raw_exchange}")
        if ex not in exchanges:
            exchanges.append(ex)
    if not exchanges:
        raise ValueError("No exchanges selected for OHLCV copy")
    return exchanges


def _normalize_ohlcv_copy_target(target: Any) -> str:
    """Validate the rsync remote target host field."""

    text = str(target or "").strip()
    if not text:
        raise ValueError("Remote target is required")
    if any(ch.isspace() for ch in text) or any(ch in text for ch in ("/", "\\", "\x00", ":")):
        raise ValueError("Remote target must be a host or user@host without spaces, slashes, or a path")
    if any(ch not in OHLCV_COPY_TARGET_CHARS for ch in text):
        raise ValueError("Remote target contains unsupported characters")
    host = text.rsplit("@", 1)[-1]
    if text in (".", "..") or host.startswith("-"):
        raise ValueError("Remote target is invalid")
    return text


def _normalize_ohlcv_copy_destination_root(destination_root: Any) -> str:
    """Validate the absolute target-side data/ohlcv root path."""

    text = str(destination_root or "").strip()
    if not text:
        text = str(get_market_data_root_dir())
    if "\x00" in text or "\n" in text or "\r" in text or any(ch.isspace() for ch in text):
        raise ValueError("Destination root must not contain whitespace or control characters")
    if not text.startswith("/"):
        raise ValueError("Destination root must be an absolute path on the target host")
    if any(ch not in OHLCV_COPY_REMOTE_PATH_CHARS for ch in text):
        raise ValueError("Destination root contains unsupported characters")
    return text.rstrip("/") or "/"


def _parse_ohlcv_copy_ssh_args(ssh_command: Any) -> list[str]:
    """Parse the configured ssh command into argv for subprocess use."""

    text = str(ssh_command or "").strip() or "ssh"
    try:
        parts = shlex.split(text)
    except ValueError as exc:
        raise ValueError(f"Invalid SSH command: {exc}") from exc
    if not parts:
        parts = ["ssh"]
    if parts[0] != "ssh":
        raise ValueError("SSH command must start with the system ssh executable")
    normalized = ["ssh"]
    index = 1
    while index < len(parts):
        option = parts[index]
        if option not in {"-p", "-J"} or index + 1 >= len(parts):
            raise ValueError("SSH command only supports the -p port and -J jump-host options")
        value = parts[index + 1]
        if option == "-p":
            try:
                port = int(value)
            except ValueError as exc:
                raise ValueError("SSH port must be a number from 1 to 65535") from exc
            if port < 1 or port > 65535 or str(port) != value:
                raise ValueError("SSH port must be a number from 1 to 65535")
            normalized.extend(["-p", str(port)])
        else:
            normalized.extend(["-J", _normalize_ohlcv_copy_target(value)])
        index += 2
    return normalized


def _remote_ohlcv_copy_dir(destination_root: str, storage_name: str) -> str:
    """Build a POSIX target path for one exchange directory."""

    root = str(destination_root or "").rstrip("/") or "/"
    storage = str(storage_name or "").strip("/")
    return f"/{storage}" if root == "/" else f"{root}/{storage}"


def _build_ohlcv_copy_mkdir_command(*, target: str, ssh_args: list[str], remote_dir: str) -> list[str]:
    """Build the remote mkdir command for one exchange copy."""

    return list(ssh_args) + [str(target), "mkdir", "-p", str(remote_dir)]


def _build_ohlcv_copy_rsync_command(
    *,
    source_dir: Path,
    target: str,
    destination_root: str,
    storage_name: str,
    ssh_args: list[str],
    mode: str,
    dry_run: bool = False,
) -> list[str]:
    """Build the rsync argv for one exchange copy without using a local shell."""

    remote_dir = _remote_ohlcv_copy_dir(destination_root, storage_name)
    cmd = [
        "rsync",
        "-a",
        "--partial",
        "--partial-dir=.rsync-partial",
        "--delay-updates",
        "--human-readable",
        "--info=progress2,stats2",
    ]
    if dry_run:
        cmd.extend(["--dry-run", "--stats", "--itemize-changes"])
    cmd.extend([
        "-e",
        shlex.join(list(ssh_args)),
        f"{source_dir}/",
        f"{target}:{remote_dir}/",
    ])
    return cmd


def _terminate_ohlcv_copy_process(proc: subprocess.Popen[str]) -> None:
    """Terminate a running copy subprocess and its process group."""

    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except Exception:
        try:
            proc.terminate()
        except Exception:
            pass
    try:
        proc.wait(timeout=10)
    except Exception:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass


def _append_ohlcv_copy_output(job_id: str, raw_line: str) -> list[str]:
    """Append cleaned subprocess output lines to the job log and return them."""

    out: list[str] = []
    for part in str(raw_line or "").replace("\r", "\n").splitlines():
        text = part.strip()
        if text:
            out.append(text)
            _append_to_job_log(job_id, f"    {text}")
    return out


def _is_ohlcv_copy_rsync_stat_line(line: str) -> bool:
    """Return true when an rsync output line contains a summary stat."""

    text = str(line or "")
    return any(f"{label}:" in text for label in OHLCV_COPY_RSYNC_STAT_LABELS)


def _ohlcv_copy_stat_value(line: str, label: str) -> str:
    """Extract the value after one rsync stat label."""

    needle = f"{label}:"
    idx = str(line or "").find(needle)
    return "" if idx < 0 else str(line or "")[idx + len(needle):].strip()


def _parse_ohlcv_copy_count(value: Any) -> int | None:
    """Parse rsync integer counts with comma or dot thousands separators."""

    text = str(value or "").split("(", 1)[0].strip()
    if not text:
        return None
    text = text.replace(" ", "").replace(".", "").replace(",", "")
    try:
        return int(text)
    except Exception:
        return None


def _parse_ohlcv_copy_bytes(value: Any) -> int | None:
    """Parse rsync human-readable byte values into bytes."""

    import re

    text = str(value or "").strip()
    if not text:
        return None
    match = re.search(r"([0-9][0-9.,]*)\s*([KMGTPE]?)(?:i?B|bytes)?", text, re.IGNORECASE)
    if not match:
        return None
    number_text = str(match.group(1) or "")
    unit = str(match.group(2) or "").upper()
    if "," in number_text:
        number_text = number_text.replace(".", "").replace(",", ".")
    elif number_text.count(".") > 1:
        number_text = number_text.replace(".", "")
    elif not unit and "." in number_text and len(number_text.rsplit(".", 1)[-1]) == 3:
        number_text = number_text.replace(".", "")
    try:
        number = float(number_text)
    except Exception:
        return None
    power = {"K": 1, "M": 2, "G": 3, "T": 4, "P": 5, "E": 6}.get(unit, 0)
    return int(round(number * (1024 ** power)))


def _parse_ohlcv_copy_rsync_stats(lines: list[str]) -> dict[str, Any]:
    """Parse one rsync --stats output block."""

    out: dict[str, Any] = {
        "files_total": 0,
        "files_transferred": 0,
        "total_size_bytes": 0,
        "transfer_size_bytes": 0,
        "bytes_sent": 0,
        "bytes_received": 0,
        "stats_lines": [],
    }
    seen: set[str] = set()
    for line in lines or []:
        text = str(line or "").strip()
        if not _is_ohlcv_copy_rsync_stat_line(text):
            continue
        out["stats_lines"].append(text)
        if "Number of regular files transferred:" in text:
            value = _parse_ohlcv_copy_count(_ohlcv_copy_stat_value(text, "Number of regular files transferred"))
            if value is not None:
                out["files_transferred"] = value
                seen.add("files_transferred")
        elif "Number of files:" in text:
            value = _parse_ohlcv_copy_count(_ohlcv_copy_stat_value(text, "Number of files"))
            if value is not None:
                out["files_total"] = value
                seen.add("files_total")
        elif "Total transferred file size:" in text:
            value = _parse_ohlcv_copy_bytes(_ohlcv_copy_stat_value(text, "Total transferred file size"))
            if value is not None:
                out["transfer_size_bytes"] = value
                seen.add("transfer_size_bytes")
        elif "Total file size:" in text:
            value = _parse_ohlcv_copy_bytes(_ohlcv_copy_stat_value(text, "Total file size"))
            if value is not None:
                out["total_size_bytes"] = value
                seen.add("total_size_bytes")
        elif "Total bytes sent:" in text:
            value = _parse_ohlcv_copy_bytes(_ohlcv_copy_stat_value(text, "Total bytes sent"))
            if value is not None:
                out["bytes_sent"] = value
                seen.add("bytes_sent")
        elif "Total bytes received:" in text:
            value = _parse_ohlcv_copy_bytes(_ohlcv_copy_stat_value(text, "Total bytes received"))
            if value is not None:
                out["bytes_received"] = value
                seen.add("bytes_received")
    out["seen"] = sorted(seen)
    return out


def _build_ohlcv_copy_dry_run_result(stats: dict[str, Any], *, copied: list[str], skipped: list[str], duration_s: int) -> dict[str, Any]:
    """Build the structured dry-run result stored in the job progress."""

    return {
        "dry_run": True,
        "exchanges": list(copied),
        "skipped_exchanges": list(skipped),
        "remote_paths": list(stats.get("remote_paths") or []),
        "files_total": int(stats.get("files_total") or 0),
        "files_transferred": int(stats.get("files_transferred") or 0),
        "total_size_bytes": int(stats.get("total_size_bytes") or 0),
        "transfer_size_bytes": int(stats.get("transfer_size_bytes") or 0),
        "bytes_sent": int(stats.get("bytes_sent") or 0),
        "bytes_received": int(stats.get("bytes_received") or 0),
        "exchange_stats": list(stats.get("exchange_stats") or []),
        "duration_s": int(duration_s),
    }


def _run_ohlcv_copy_command(job_path: Path, job_id: str, cmd: list[str], label: str) -> list[str]:
    """Run one mkdir/rsync command, streaming output and honoring cancellation."""

    stats_lines: list[str] = []
    _append_to_job_log(job_id, f"  {label}: starting stdlib remote downloader")
    proc = subprocess.Popen(
        cmd,
        cwd=str(Path(__file__).resolve().parents[2]),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        start_new_session=True,
    )
    try:
        while True:
            if _STOP or _is_cancel_requested(job_path):
                _terminate_ohlcv_copy_process(proc)
                raise RuntimeError("cancelled")
            if proc.stdout:
                ready, _, _ = select.select([proc.stdout], [], [], 0.5)
                if ready:
                    line = proc.stdout.readline()
                    if line:
                        for text in _append_ohlcv_copy_output(job_id, line):
                            if _is_ohlcv_copy_rsync_stat_line(text):
                                stats_lines.append(text)
                        continue
            rc = proc.poll()
            if rc is not None:
                break
        if proc.stdout:
            for line in proc.stdout.readlines():
                for text in _append_ohlcv_copy_output(job_id, line):
                    if _is_ohlcv_copy_rsync_stat_line(text):
                        stats_lines.append(text)
        if proc.returncode != 0:
            raise RuntimeError(f"{label} failed with exit code {proc.returncode}")
        return stats_lines
    finally:
        if proc.poll() is None:
            _terminate_ohlcv_copy_process(proc)


def _run_ohlcv_copy(job_path: Path, payload: dict[str, Any], *, dry_run: bool = False) -> None:
    """Copy selected local OHLCV exchange directories to a remote PBGui data root."""

    started_ts = time.time()
    job_id = job_path.stem
    dry_run = bool(dry_run or payload.get("dry_run"))
    target = _normalize_ohlcv_copy_target(payload.get("target"))
    destination_root = _normalize_ohlcv_copy_destination_root(payload.get("destination_root"))
    ssh_args = _parse_ohlcv_copy_ssh_args(payload.get("ssh_command"))
    if len(ssh_args) > 1 and ssh_args[-1] == target:
        raise ValueError("SSH command must not include the target host")
    mode = OHLCV_COPY_MODE
    exchanges = _normalize_ohlcv_copy_exchanges(payload.get("exchanges"))
    if shutil.which("rsync") is None:
        raise RuntimeError("rsync is not installed or not available in PATH")

    total_steps = max(1, len(exchanges))
    step_i = 0
    copied: list[str] = []
    skipped: list[str] = []
    source_root = get_market_data_root_dir()
    dry_run_totals: dict[str, Any] = {
        "remote_paths": [],
        "files_total": 0,
        "files_transferred": 0,
        "total_size_bytes": 0,
        "transfer_size_bytes": 0,
        "bytes_sent": 0,
        "bytes_received": 0,
        "exchange_stats": [],
    }

    _init_job_log(job_id)
    _append_to_job_log(
        job_id,
        f"job started  target={target}  destination_root={destination_root}  exchanges={exchanges}  mode={mode}  dry_run={1 if dry_run else 0}",
    )
    _append_to_job_log(job_id, "safety  delete=disabled  update_changed=1  writes=" + ("0" if dry_run else "1"))

    def update_progress(**kw: Any) -> None:
        def mut(o: dict[str, Any]) -> None:
            pr = o.get("progress")
            pr = pr if isinstance(pr, dict) else {}
            pr.update(kw)
            pr["step"] = int(step_i)
            pr["total"] = int(total_steps)
            pr["mode"] = "ohlcv_copy_dry_run" if dry_run else "ohlcv_copy"
            o["progress"] = pr
        update_job_file(job_path, mutate=mut)

    update_progress(stage="starting", target=target, destination_root=destination_root, copied_exchanges=[], skipped_exchanges=[])

    for exchange in exchanges:
        if _STOP:
            raise RuntimeError("Worker stopping")
        if _is_cancel_requested(job_path):
            raise RuntimeError("cancelled")
        step_i += 1
        meta = OHLCV_COPY_EXCHANGES[exchange]
        storage = meta["storage"]
        label = meta["label"]
        source_dir = source_root / storage
        remote_dir = _remote_ohlcv_copy_dir(destination_root, storage)
        update_progress(stage="preparing", exchange=exchange, storage=storage, remote_dir=remote_dir)

        if not source_dir.is_dir():
            skipped.append(exchange)
            _append_to_job_log(job_id, f"[{step_i}/{total_steps}] {label} skipped  missing_source={source_dir}")
            update_progress(stage="skipped", skipped_exchanges=list(skipped))
            continue

        action_label = "dry run" if dry_run else "copy"
        _append_to_job_log(job_id, f"[{step_i}/{total_steps}] {label} {action_label} starting  source={source_dir}  remote={target}:{remote_dir}/")
        if dry_run:
            _append_to_job_log(job_id, f"  {label} mkdir skipped for dry run; no remote directories or files will be created")
        else:
            mkdir_cmd = _build_ohlcv_copy_mkdir_command(target=target, ssh_args=ssh_args, remote_dir=remote_dir)
            update_progress(stage="mkdir", exchange=exchange, storage=storage, remote_dir=remote_dir)
            _run_ohlcv_copy_command(job_path, job_id, mkdir_cmd, f"{label} mkdir")

        rsync_cmd = _build_ohlcv_copy_rsync_command(
            source_dir=source_dir,
            target=target,
            destination_root=destination_root,
            storage_name=storage,
            ssh_args=ssh_args,
            mode=mode,
            dry_run=dry_run,
        )
        update_progress(stage="rsync_dry_run" if dry_run else "rsync", exchange=exchange, storage=storage, remote_dir=remote_dir)
        rsync_stats_lines = _run_ohlcv_copy_command(job_path, job_id, rsync_cmd, f"{label} rsync{' dry run' if dry_run else ''}") or []
        copied.append(exchange)
        progress_payload: dict[str, Any] = {
            "stage": "running",
            "copied_exchanges": list(copied),
            "skipped_exchanges": list(skipped),
            "last_exchange": exchange,
        }
        if dry_run:
            exchange_stats = _parse_ohlcv_copy_rsync_stats(rsync_stats_lines)
            exchange_stats.update(
                {
                    "exchange": exchange,
                    "label": label,
                    "remote_path": f"{target}:{remote_dir}/",
                }
            )
            dry_run_totals["remote_paths"].append(f"{target}:{remote_dir}/")
            dry_run_totals["exchange_stats"].append(exchange_stats)
            for key in ("files_total", "files_transferred", "total_size_bytes", "transfer_size_bytes", "bytes_sent", "bytes_received"):
                dry_run_totals[key] = int(dry_run_totals.get(key) or 0) + int(exchange_stats.get(key) or 0)
            progress_payload["last_result"] = _build_ohlcv_copy_dry_run_result(
                dry_run_totals,
                copied=copied,
                skipped=skipped,
                duration_s=int(max(0, time.time() - started_ts)),
            )
        update_progress(**progress_payload)
        append_exchange_download_log("ohlcv", f"[{'ohlcv_copy_dry_run' if dry_run else 'ohlcv_copy'}] {label} {'dry run' if dry_run else 'copied'} to {target}:{remote_dir}/ mode={mode}")
        _append_to_job_log(job_id, f"[{step_i}/{total_steps}] {label} {'dry run ' if dry_run else ''}done")

    if not copied:
        raise RuntimeError("No selected source exchange directories exist")

    duration_s = int(max(0, time.time() - started_ts))
    if dry_run:
        last_result = _build_ohlcv_copy_dry_run_result(dry_run_totals, copied=copied, skipped=skipped, duration_s=duration_s)
    else:
        last_result = {"copied": len(copied), "skipped": len(skipped), "duration_s": duration_s}
    update_progress(
        stage="done",
        copied_exchanges=list(copied),
        skipped_exchanges=list(skipped),
        last_result=last_result,
    )
    _append_to_job_log(job_id, f"job finished  {'dry_run_exchanges' if dry_run else 'copied'}={len(copied)}  skipped={len(skipped)}  duration={int(time.time()-started_ts)}s")


def _run_hl_aws_l2book_auto(job_path: Path, payload: dict[str, Any]) -> None:
    job_id = job_path.stem
    profile = str(payload.get("profile") or "pbgui-hyperliquid").strip() or "pbgui-hyperliquid"
    region = str(payload.get("region") or "").strip()
    coins = payload.get("coins")
    coins = coins if isinstance(coins, list) else []
    # Keep original coin names (normalization happens in download function for S3 keys only)
    coins = [str(c).strip() for c in coins if str(c).strip()]

    if not coins:
        raise ValueError("No coins in job")

    only_missing_1m_src_hours = bool(payload.get("only_missing_1m_src_hours", True))

    chunk_days = int(payload.get("chunk_days") or 7)
    if chunk_days < 1:
        chunk_days = 7

    creds = load_aws_profile_credentials(profile)
    ak = str(creds.get("aws_access_key_id") or "").strip()
    sk = str(creds.get("aws_secret_access_key") or "").strip()
    if not ak or not sk:
        raise RuntimeError(f"Missing AWS credentials in profile '{profile}'")

    if not region:
        region = load_aws_profile_region(profile) or ""
    if not region:
        region = "us-east-2"

    def _get_ini_int(snapshot, section: str, key: str, default: int) -> int:
        raw = snapshot.get(section, key) if snapshot.has_option(section, key) else ""
        try:
            val = int(str(raw).strip())
            if val >= 1:
                return val
        except Exception:
            pass
        return int(default)

    def _get_ini_float(snapshot, section: str, key: str, default: float) -> float:
        raw = snapshot.get(section, key) if snapshot.has_option(section, key) else ""
        try:
            val = float(str(raw).strip())
            if val > 0:
                return val
        except Exception:
            pass
        return float(default)

    ini_snapshot = pbgui_purefunc.load_ini_snapshot()
    l2book_timeout_s = _get_ini_float(ini_snapshot, "market_data", "hl_l2book_scan_timeout_s", 5.0)
    l2book_workers = _get_ini_int(ini_snapshot, "market_data", "hl_l2book_scan_workers", 8)
    ini_signature = ini_snapshot.signature

    def _reload_l2book_settings() -> bool:
        nonlocal ini_signature, l2book_timeout_s, l2book_workers
        try:
            snapshot = pbgui_purefunc.load_ini_snapshot()
            if snapshot.signature == ini_signature:
                return False
            ini_signature = snapshot.signature
        except Exception:
            return False

        new_timeout = _get_ini_float(snapshot, "market_data", "hl_l2book_scan_timeout_s", 5.0)
        new_workers = _get_ini_int(snapshot, "market_data", "hl_l2book_scan_workers", 8)
        changed = (new_timeout != l2book_timeout_s) or (new_workers != l2book_workers)
        l2book_timeout_s = new_timeout
        l2book_workers = new_workers
        return changed

    # Determine archive range
    start_day = str(payload.get("start_day") or "").strip()
    end_day = str(payload.get("end_day") or "").strip()
    if not start_day or not end_day:
        oldest, newest = get_hyperliquid_archive_day_range_aws(
            aws_access_key_id=ak,
            aws_secret_access_key=sk,
            region_name=region,
        )
        start_day, end_day = str(oldest), str(newest)

    _job_log(
        "hl_aws_l2book_auto start profile=%s region=%s range=%s->%s coins=%s timeout_s=%s workers=%s only_missing_1m_src_hours=%s"
        % (profile, region, start_day, end_day, len(coins), l2book_timeout_s, l2book_workers, only_missing_1m_src_hours)
    )
    _init_job_log(job_id)
    _append_to_job_log(job_id, f"job started  coins={coins}  range={start_day}->{end_day}  profile={profile}  region={region}")

    days = _iter_days(start_day, end_day)
    coin_days: dict[str, list[str]] = {}
    for coin in coins:
        filtered = list(days)
        if only_missing_1m_src_hours:
            coin_dir = normalize_market_data_coin_dir("hyperliquid", coin)
            oldest_l2book_day = (
                get_oldest_day_with_source_code(
                    exchange="hyperliquid",
                    coin=coin_dir,
                    code=SOURCE_CODE_L2BOOK,
                )
                if coin_dir
                else None
            )
            if oldest_l2book_day:
                filtered = [d for d in filtered if d >= str(oldest_l2book_day)]
                if len(filtered) != len(days):
                    append_exchange_download_log(
                        "hyperliquid",
                        f"[INFO] [hl_aws_l2book_auto] {coin} skip_older_than_l2book_oldest={oldest_l2book_day} filtered_days={len(days)-len(filtered)}",
                    )
        coin_days[coin] = filtered

    total_steps = max(1, sum(len(v) for v in coin_days.values()))
    step_i = 0

    downloaded_total = 0
    skipped_total = 0
    failed_total = 0
    downloaded_bytes_total = 0
    skipped_bytes_total = 0
    failed_bytes_total = 0

    # Track coins with actual downloads to trigger Build OHLCV jobs
    coins_with_downloads: dict[str, int] = {}

    def update_progress(
        *,
        downloaded_total_override: int | None = None,
        skipped_total_override: int | None = None,
        failed_total_override: int | None = None,
        downloaded_bytes_override: int | None = None,
        skipped_bytes_override: int | None = None,
        failed_bytes_override: int | None = None,
        chunk_done: int | None = None,
        chunk_total: int | None = None,
        **kw,
    ):
        def mut(o):
            pr = o.get("progress")
            pr = pr if isinstance(pr, dict) else {}
            pr.update(kw)
            pr["step"] = int(step_i)
            pr["total"] = int(total_steps)
            pr["downloaded_total"] = int(downloaded_total if downloaded_total_override is None else downloaded_total_override)
            pr["skipped_existing_total"] = int(skipped_total if skipped_total_override is None else skipped_total_override)
            pr["failed_total"] = int(failed_total if failed_total_override is None else failed_total_override)
            pr["downloaded_bytes_total"] = int(
                downloaded_bytes_total if downloaded_bytes_override is None else downloaded_bytes_override
            )
            pr["skipped_existing_bytes_total"] = int(
                skipped_bytes_total if skipped_bytes_override is None else skipped_bytes_override
            )
            pr["failed_bytes_total"] = int(failed_bytes_total if failed_bytes_override is None else failed_bytes_override)
            if chunk_done is not None:
                pr["chunk_done"] = int(chunk_done)
            if chunk_total is not None:
                pr["chunk_total"] = int(chunk_total)
            o["progress"] = pr

        update_job_file(job_path, mutate=mut)

    update_progress(stage="starting", recent_keys=[])
    update_progress(stage="starting", recent_failed=[])

    for coin in coins:
        for day in coin_days.get(coin, []):
            if _STOP:
                raise RuntimeError("Worker stopping")
            if _is_cancel_requested(job_path):
                raise RuntimeError("cancelled")

            if _reload_l2book_settings():
                _job_log(
                    "hl_aws_l2book_auto updated settings timeout_s=%s workers=%s"
                    % (l2book_timeout_s, l2book_workers)
                )
            step_i += 1
            update_progress(coin=coin, chunk_start=day, chunk_end=day)

            hours_to_download: list[int] | None = None
            if only_missing_1m_src_hours:
                hours_to_download = _hours_missing_in_1m_src(coin=coin, day=day)
                if not hours_to_download:
                    res = {
                        "planned": 0,
                        "downloaded": 0,
                        "skipped_existing": 0,
                        "failed": 0,
                        "filtered_existing_1m_src_hours": 24,
                    }
                    append_exchange_download_log(
                        "hyperliquid",
                        f"[INFO] [hl_aws_l2book_auto] {coin} {day} skipped (1m_src already covers all hours)",
                    )
                    update_progress(last_result=res, stage="running", chunk_done=0, chunk_total=0)
                    continue

            # Download all hours (0-23) - missing files will be handled as 404 during download
            last_cb = 0.0
            cb_lock = threading.Lock()

            def progress_cb(snap: dict[str, Any]) -> None:
                nonlocal last_cb
                with cb_lock:
                    now = time.time()
                    if now - last_cb < 1.0 and int(snap.get("done", 0)) != int(snap.get("planned", 0)):
                        return
                    last_cb = now

                disp_downloaded = downloaded_total + int(snap.get("downloaded", 0))
                disp_skipped = skipped_total + int(snap.get("skipped_existing", 0))
                disp_failed = failed_total + int(snap.get("failed", 0))
                disp_dl_b = downloaded_bytes_total + int(snap.get("downloaded_bytes", 0))
                disp_sk_b = skipped_bytes_total + int(snap.get("skipped_existing_bytes", 0))
                disp_fl_b = failed_bytes_total + int(snap.get("failed_bytes", 0))

                update_progress(
                    stage="running",
                    recent_keys=snap.get("recent_keys"),
                    recent_failed=snap.get("recent_failed"),
                    active_downloads=snap.get("active_downloads"),
                    downloaded_total_override=disp_downloaded,
                    skipped_total_override=disp_skipped,
                    failed_total_override=disp_failed,
                    downloaded_bytes_override=disp_dl_b,
                    skipped_bytes_override=disp_sk_b,
                    failed_bytes_override=disp_fl_b,
                    chunk_done=int(snap.get("done", 0)),
                    chunk_total=int(snap.get("planned", 0)),
                )

            res = download_hyperliquid_l2book_aws(
                coin=coin,
                start_date=day,
                end_date=day,
                aws_access_key_id=ak,
                aws_secret_access_key=sk,
                region_name=region,
                overwrite=False,
                recent_keys_limit=8,
                progress_cb=progress_cb,
                hours=hours_to_download,
            )
            # Log concise summary instead of full result dict
            summary = (
                f"planned:{res.get('planned',0)} "
                f"downloaded:{res.get('downloaded',0)} "
                f"skipped:{res.get('skipped_existing',0)} "
                f"failed:{res.get('failed',0)}"
            )
            if res.get('total_bytes', 0) > 0:
                mb = res['total_bytes'] / (1024 * 1024)
                summary += f" ({mb:.1f} MB)"
            append_exchange_download_log("hyperliquid", f"[INFO] [hl_aws_l2book_auto] {coin} {day} {summary}")
            _append_to_job_log(job_id, f"  {coin}  {day}  {summary}")

            try:
                dl_count = int(res.get("downloaded", 0))
                downloaded_total += dl_count
                skipped_total += int(res.get("skipped_existing", 0))
                failed_total += int(res.get("failed", 0))
                downloaded_bytes_total += int(res.get("downloaded_bytes", 0))
                skipped_bytes_total += int(res.get("skipped_existing_bytes", 0))
                failed_bytes_total += int(res.get("failed_bytes", 0))

                # Track coins with actual downloads
                if dl_count > 0:
                    coins_with_downloads[coin] = coins_with_downloads.get(coin, 0) + dl_count
            except Exception:
                pass
            if isinstance(res.get("recent_keys"), list):
                update_progress(
                    last_result=res,
                    stage="running",
                    recent_keys=res.get("recent_keys"),
                    recent_failed=res.get("recent_failed"),
                    active_downloads=[],
                    chunk_done=int(res.get("planned", 0)),
                    chunk_total=int(res.get("planned", 0)),
                )
            else:
                update_progress(last_result=res, stage="running")
        # After all days for this coin: refresh l2Book inventory cache
        try:
            _refresh_inventory_coin("hyperliquid", "l2Book", coin)
        except Exception:
            pass

    _append_to_job_log(job_id, f"job finished  downloaded={downloaded_total}  skipped={skipped_total}  failed={failed_total}")

    # After all downloads: trigger Build OHLCV jobs for coins with new data
    if coins_with_downloads:
        end_day = datetime.utcnow().strftime("%Y%m%d")
        for coin in sorted(coins_with_downloads.keys()):
            try:
                job = enqueue_job(
                    job_type="hl_best_1m",
                    exchange="hyperliquid",
                    payload={
                        "coins": [coin],
                        "end_day": end_day,
                    },
                )
                append_exchange_download_log(
                    "hyperliquid",
                    f"[hl_aws_l2book_auto] Auto-triggered Build OHLCV for {coin}, job_id={job.job_id}",
                )
            except Exception as e:
                append_exchange_download_log(
                    "hyperliquid",
                    f"[hl_aws_l2book_auto] Failed to trigger Build OHLCV for {coin}: {e}",
                )


@_serialized_integrity_mutation
def _run_hl_best_1m(job_path: Path, payload: dict[str, Any]) -> None:
    started_ts = time.time()
    job_id = job_path.stem
    coins = payload.get("coins")
    coins = coins if isinstance(coins, list) else []
    coins = [str(c).strip().upper() for c in coins if str(c).strip()]

    if not coins:
        raise ValueError("No coins in job")

    end_day = str(payload.get("end_day") or "").strip()
    if not end_day:
        end_day = datetime.utcnow().strftime("%Y%m%d")
    start_day = str(payload.get("start_day") or "").strip()
    refetch = bool(payload.get("refetch") or False)

    total_steps = max(1, len(coins))
    step_i = 0

    _init_job_log(job_id)
    _append_to_job_log(job_id, f"job started  coins={coins}  end_day={end_day}  start_day={start_day or 'inception'}  refetch={refetch}")

    def update_progress(**kw):
        def mut(o):
            pr = o.get("progress")
            pr = pr if isinstance(pr, dict) else {}
            pr.update(kw)
            pr["step"] = int(step_i)
            pr["total"] = int(total_steps)
            pr["mode"] = "improve"
            o["progress"] = pr

        update_job_file(job_path, mutate=mut)

    update_progress(
        stage="starting",
        last_result={
            "days_checked": 0,
            "l2book_minutes_added": 0,
            "binance_minutes_filled": 0,
            "bybit_minutes_filled": 0,
            "duration_s": 0,
        },
        last_binance_fill_day="",
        day="",
    )

    for coin in coins:
        if _STOP:
            raise RuntimeError("Worker stopping")
        if _is_cancel_requested(job_path):
            raise RuntimeError("cancelled")
        step_i += 1
        _append_to_job_log(job_id, f"[{step_i}/{total_steps}] {coin}  starting")
        stock_coin = bool(_is_stock_perp_coin(coin))
        update_progress(
            stage="running",
            coin=coin,
            chunk_done=0,
            chunk_total=0,
            last_result={
                "days_checked": 0,
                "tiingo_minutes_filled": 0,
                "tiingo_month_requests_used": 0,
                "l2book_minutes_added": 0 if not stock_coin else None,
                "binance_minutes_filled": 0 if not stock_coin else None,
                "bybit_minutes_filled": 0 if not stock_coin else None,
                "duration_s": int(max(0, time.time() - started_ts)),
            },
            last_binance_fill_day="",
            day="",
        )
        last_chunk_update = 0.0
        last_log_stage: list[str] = [""]   # mutable cell for closure
        last_log_ts: list[float] = [0.0]

        def progress_cb(snap: dict[str, Any]) -> None:
            nonlocal last_chunk_update
            now = time.time()
            stage = str(snap.get("stage") or "running")

            # Log stage transitions and periodic heartbeat (every 60s)
            prev_stage = last_log_stage[0]
            if stage != prev_stage or now - last_log_ts[0] >= 60.0:
                day = str(snap.get("day") or snap.get("month_key") or "")
                done = snap.get("done")
                total = snap.get("total_days") or snap.get("planned")
                extra = ""
                if day:
                    extra += f"  day={day}"
                if done is not None and total is not None:
                    extra += f"  {done}/{total}"
                if snap.get("tiingo_wait_s") is not None:
                    extra += f"  wait={snap['tiingo_wait_s']}s ({snap.get('tiingo_wait_reason','')})"
                _append_to_job_log(job_id, f"    {coin}  stage={stage}{extra}")
                last_log_stage[0] = stage
                last_log_ts[0] = now

            if now - last_chunk_update < 0.5:
                return
            last_chunk_update = now
            planned = snap.get("planned")
            done = snap.get("done")
            total_days = snap.get("total_days")
            stage = str(snap.get("stage") or "running")
            kw = {"stage": stage}
            if total_days is not None:
                kw["chunk_total"] = int(total_days)
            elif planned is not None:
                kw["chunk_total"] = int(planned)
            if done is not None:
                kw["chunk_done"] = int(done)
            if snap.get("day"):
                kw["day"] = str(snap.get("day"))
            if snap.get("month_key"):
                kw["month_key"] = str(snap.get("month_key"))
            if snap.get("month_day_index") is not None:
                kw["month_day_index"] = int(snap.get("month_day_index") or 0)
            if snap.get("month_day_total") is not None:
                kw["month_day_total"] = int(snap.get("month_day_total") or 0)
            if snap.get("ticker"):
                kw["ticker"] = str(snap.get("ticker"))
            if snap.get("tiingo_wait_s") is not None:
                kw["tiingo_wait_s"] = int(snap.get("tiingo_wait_s") or 0)
            if snap.get("tiingo_wait_reason") is not None:
                kw["tiingo_wait_reason"] = str(snap.get("tiingo_wait_reason") or "")
            if snap.get("tiingo_wait_kind") is not None:
                kw["tiingo_wait_kind"] = str(snap.get("tiingo_wait_kind") or "")
            if stage == "binance_fill" and snap.get("day"):
                kw["last_binance_fill_day"] = str(snap.get("day"))
            if any(k in snap for k in ("days_checked", "l2book_minutes_added", "binance_minutes_filled", "bybit_minutes_filled", "tiingo_minutes_filled", "tiingo_month_requests_used")):
                if stock_coin:
                    kw["last_result"] = {
                        "days_checked": int(snap.get("days_checked") or 0),
                        "tiingo_minutes_filled": int(snap.get("tiingo_minutes_filled") or 0),
                        "tiingo_month_requests_used": int(snap.get("tiingo_month_requests_used") or 0),
                        "duration_s": int(max(0, time.time() - started_ts)),
                    }
                else:
                    kw["last_result"] = {
                        "days_checked": int(snap.get("days_checked") or 0),
                        "l2book_minutes_added": int(snap.get("l2book_minutes_added") or 0),
                        "binance_minutes_filled": int(snap.get("binance_minutes_filled") or 0),
                        "bybit_minutes_filled": int(snap.get("bybit_minutes_filled") or 0),
                        "duration_s": int(max(0, time.time() - started_ts)),
                    }
            update_progress(**kw)

        def _job_stop_check() -> bool:
            return bool(_STOP or _is_cancel_requested(job_path))

        try:
            res = improve_best_hyperliquid_1m_archive_for_coin(
                coin=coin,
                end_date=end_day,
                start_date_override=start_day or None,
                dry_run=False,
                refetch=refetch,
                progress_cb=progress_cb,
                stop_check=_job_stop_check,
            )
        except RuntimeError as e:
            if _is_cancel_requested(job_path):
                raise RuntimeError("cancelled") from e
            raise
        except Exception as e:
            _append_to_job_log(job_id, f"  {coin}  ERROR {e}")
            raise
        out = res.to_dict()
        if isinstance(out, dict):
            out["duration_s"] = int(max(0, time.time() - started_ts))
            if stock_coin:
                out.pop("l2book_minutes_added", None)
                out.pop("binance_minutes_filled", None)
                out.pop("bybit_minutes_filled", None)
        append_exchange_download_log("hyperliquid", f"[INFO] [hl_best_1m_job] {coin} {out}")
        update_progress(stage="running", last_result=out)
        _append_to_job_log(job_id, f"  {coin}  done  duration_s={int(time.time()-started_ts)}")
        try:
            _refresh_inventory_coin("hyperliquid", "1m", coin)
        except Exception:
            pass

    _append_to_job_log(job_id, f"job finished  duration={int(time.time()-started_ts)}s")


@_serialized_integrity_mutation
def _run_binance_best_1m(job_path: Path, payload: dict[str, Any]) -> None:
    started_ts = time.time()
    job_id = job_path.stem
    coins = payload.get("coins")
    coins = coins if isinstance(coins, list) else []
    coins = [str(c).strip().upper() for c in coins if str(c).strip()]

    if not coins:
        raise ValueError("No coins in job")

    end_day = str(payload.get("end_day") or "").strip()
    if not end_day:
        end_day = datetime.utcnow().strftime("%Y%m%d")
    start_day = str(payload.get("start_day") or "").strip()
    refetch = bool(payload.get("refetch") or False)

    total_steps = max(1, len(coins))
    step_i = 0

    _init_job_log(job_id)
    _append_to_job_log(job_id, f"job started  coins={coins}  end_day={end_day}  start_day={start_day or 'inception'}  refetch={refetch}")

    def update_progress(**kw):
        def mut(o):
            pr = o.get("progress")
            pr = pr if isinstance(pr, dict) else {}
            pr.update(kw)
            pr["step"] = int(step_i)
            pr["total"] = int(total_steps)
            pr["mode"] = "binance_best_1m"
            o["progress"] = pr
        update_job_file(job_path, mutate=mut)

    update_progress(stage="starting", last_result={"days_checked": 0, "minutes_written": 0, "duration_s": 0})

    for coin in coins:
        if _STOP:
            raise RuntimeError("Worker stopping")
        if _is_cancel_requested(job_path):
            raise RuntimeError("cancelled")
        step_i += 1
        _append_to_job_log(job_id, f"[{step_i}/{total_steps}] {coin}  starting")
        update_progress(stage="running", coin=coin, chunk_done=0, chunk_total=0,
                        last_result={"days_checked": 0, "minutes_written": 0,
                                     "duration_s": int(max(0, time.time() - started_ts))})

        last_chunk_update = 0.0
        last_logged_stage = ""
        last_log_ts2: list[float] = [0.0]

        def progress_cb(snap: dict[str, Any], _coin=coin) -> None:
            nonlocal last_chunk_update, last_logged_stage
            now = time.time()
            stage = str(snap.get("stage") or "running")
            # Log stage transitions and periodic heartbeat (every 60s)
            if stage != last_logged_stage or now - last_log_ts2[0] >= 60.0:
                last_logged_stage = stage
                last_log_ts2[0] = now
                extra = ""
                if snap.get("day"):
                    extra = f"  day={snap['day']}"
                elif snap.get("month_key"):
                    extra = f"  month={snap['month_key']}"
                elif snap.get("first_archive"):
                    extra = f"  first_archive={snap['first_archive']}"
                done = snap.get("done")
                total = snap.get("total_days")
                if done is not None and total is not None:
                    extra += f"  {done}/{total}"
                _append_to_job_log(job_id, f"  {_coin}  stage={stage}{extra}")
            if now - last_chunk_update < 0.5:
                return
            last_chunk_update = now
            kw: dict[str, Any] = {"stage": stage}
            if snap.get("day"):
                kw["day"] = str(snap["day"])
            if snap.get("month_key"):
                kw["month_key"] = str(snap["month_key"])
            if snap.get("month_day_index") is not None:
                kw["month_day_index"] = int(snap["month_day_index"])
            if snap.get("month_day_total") is not None:
                kw["month_day_total"] = int(snap["month_day_total"])
            done = snap.get("done")
            if done is not None:
                total_days = snap.get("total_days")
                kw["chunk_done"] = int(done)
                kw["chunk_total"] = int(total_days) if total_days else int(total_steps * 100)
            if any(k in snap for k in ("days_checked", "minutes_written")):
                kw["last_result"] = {
                    "days_checked": int(snap.get("days_checked") or 0),
                    "minutes_written": int(snap.get("minutes_written") or 0),
                    "duration_s": int(max(0, time.time() - started_ts)),
                }
            update_progress(**kw)

        def _job_stop_check() -> bool:
            return bool(_STOP or _is_cancel_requested(job_path))

        try:
            res = improve_best_binance_1m_for_coin(
                coin=coin,
                end_date=end_day,
                start_date_override=start_day or None,
                refetch=refetch,
                progress_cb=progress_cb,
                stop_check=_job_stop_check,
            )
        except RuntimeError as e:
            _append_to_job_log(job_id, f"  {coin}  ERROR {e}")
            if _is_cancel_requested(job_path):
                raise RuntimeError("cancelled") from e
            raise
        out = res.to_dict()
        if isinstance(out, dict):
            out["duration_s"] = int(max(0, time.time() - started_ts))
        append_exchange_download_log("binanceusdm", f"[INFO] [binance_best_1m_job] {coin} {out}")
        _append_to_job_log(job_id, f"  {coin}  done  days_checked={out.get('days_checked', 0)}  minutes_written={out.get('minutes_written', 0)}  notes={out.get('notes', [])}")
        update_progress(stage="running", last_result=out)
        try:
            _refresh_inventory_coin("binanceusdm", "1m", _binance_storage_coin_dir(coin))
        except Exception:
            pass

    _append_to_job_log(job_id, f"job finished  duration={int(time.time()-started_ts)}s")


@_serialized_integrity_mutation
def _run_bybit_best_1m(job_path: Path, payload: dict[str, Any]) -> None:
    started_ts = time.time()
    job_id = job_path.stem
    coins = payload.get("coins")
    coins = coins if isinstance(coins, list) else []
    coins = [str(c).strip().upper() for c in coins if str(c).strip()]

    if not coins:
        raise ValueError("No coins in job")

    end_day = str(payload.get("end_day") or "").strip()
    if not end_day:
        end_day = datetime.utcnow().strftime("%Y%m%d")
    start_day = str(payload.get("start_day") or "").strip()
    refetch = bool(payload.get("refetch") or False)

    total_steps = max(1, len(coins))
    step_i = 0

    _init_job_log(job_id)
    _append_to_job_log(job_id, f"job started  coins={coins}  end_day={end_day}  start_day={start_day or 'inception'}  refetch={refetch}")

    def update_progress(**kw):
        def mut(o):
            pr = o.get("progress")
            pr = pr if isinstance(pr, dict) else {}
            pr.update(kw)
            pr["step"] = int(step_i)
            pr["total"] = int(total_steps)
            pr["mode"] = "bybit_best_1m"
            o["progress"] = pr
        update_job_file(job_path, mutate=mut)

    update_progress(stage="starting", last_result={"days_checked": 0, "minutes_written": 0, "duration_s": 0})

    for coin in coins:
        if _STOP:
            raise RuntimeError("Worker stopping")
        if _is_cancel_requested(job_path):
            raise RuntimeError("cancelled")
        step_i += 1
        _append_to_job_log(job_id, f"[{step_i}/{total_steps}] {coin}  starting")
        update_progress(stage="running", coin=coin, chunk_done=0, chunk_total=0,
                        last_result={"days_checked": 0, "minutes_written": 0,
                                     "duration_s": int(max(0, time.time() - started_ts))})

        last_chunk_update = 0.0
        last_logged_stage = ""
        last_log_ts2: list[float] = [0.0]

        def progress_cb(snap: dict[str, Any], _coin=coin) -> None:
            nonlocal last_chunk_update, last_logged_stage
            now = time.time()
            stage = str(snap.get("stage") or "running")
            # Log stage transitions and periodic heartbeat (every 60s)
            if stage != last_logged_stage or now - last_log_ts2[0] >= 60.0:
                last_logged_stage = stage
                last_log_ts2[0] = now
                extra = ""
                if snap.get("day"):
                    extra = f"  day={snap['day']}"
                elif snap.get("first_archive"):
                    extra = f"  first_archive={snap['first_archive']}"
                done = snap.get("done")
                total = snap.get("total_days")
                if done is not None and total is not None:
                    extra += f"  {done}/{total}"
                _append_to_job_log(job_id, f"  {_coin}  stage={stage}{extra}")
            if now - last_chunk_update < 0.5:
                return
            last_chunk_update = now
            kw: dict[str, Any] = {"stage": stage}
            if snap.get("day"):
                kw["day"] = str(snap["day"])
            done = snap.get("done")
            if done is not None:
                total_days = snap.get("total_days")
                kw["chunk_done"] = int(done)
                kw["chunk_total"] = int(total_days) if total_days else int(total_steps * 100)
            if any(k in snap for k in ("days_checked", "minutes_written", "ccxt_days_fetched")):
                kw["last_result"] = {
                    "days_checked": int(snap.get("days_checked") or 0),
                    "ccxt_days_fetched": int(snap.get("ccxt_days_fetched") or 0),
                    "minutes_written": int(snap.get("minutes_written") or 0),
                    "duration_s": int(max(0, time.time() - started_ts)),
                }
            update_progress(**kw)

        def _job_stop_check() -> bool:
            return bool(_STOP or _is_cancel_requested(job_path))

        try:
            res = improve_best_bybit_1m_for_coin(
                coin=coin,
                end_date=end_day,
                start_date_override=start_day or None,
                refetch=refetch,
                progress_cb=progress_cb,
                stop_check=_job_stop_check,
            )
        except RuntimeError as e:
            _append_to_job_log(job_id, f"  {coin}  ERROR {e}")
            if _is_cancel_requested(job_path):
                raise RuntimeError("cancelled") from e
            raise
        out = res.to_dict()
        if isinstance(out, dict):
            out["duration_s"] = int(max(0, time.time() - started_ts))
        append_exchange_download_log("bybit", f"[INFO] [bybit_best_1m_job] {coin} {out}")
        _append_to_job_log(job_id, f"  {coin}  done  days_checked={out.get('days_checked', 0)}  ccxt_days_fetched={out.get('ccxt_days_fetched', 0)}  minutes_written={out.get('minutes_written', 0)}  notes={out.get('notes', [])}")
        update_progress(stage="running", last_result=out)
        try:
            _refresh_inventory_coin("bybit", "1m", _bybit_storage_coin_dir(coin))
        except Exception:
            pass

    _append_to_job_log(job_id, f"job finished  duration={int(time.time()-started_ts)}s")


def _normalize_bitget_distributed_hosts(raw_hosts: Any) -> list[dict[str, Any]]:
    """Validate distributed Bitget host payloads from the API queue endpoint."""

    if not isinstance(raw_hosts, list):
        raw_hosts = []
    hosts: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in raw_hosts:
        if not isinstance(raw, dict):
            continue
        hostname = str(raw.get("hostname") or "").strip()
        mode = str(raw.get("mode") or "").strip().lower()
        if mode == "master" or hostname.lower() == "master":
            key = "master"
            if key in seen:
                continue
            hosts.append(
                {
                    "hostname": "master",
                    "label": "Master (local downloader)",
                    "target": "master",
                    "ssh_args": [],
                    "ssh_command": "",
                    "mode": "master",
                }
            )
            seen.add(key)
            continue
        target = _normalize_ohlcv_copy_target(raw.get("target"))
        raw_ssh_command = str(raw.get("ssh_command") or "").strip()
        ssh_args = _parse_ohlcv_copy_ssh_args(raw_ssh_command)
        if not raw_ssh_command or raw_ssh_command == "ssh":
            ssh_args = ["ssh", *BITGET_SSH_OPTIONS]
        if len(ssh_args) > 1 and ssh_args[-1] == target:
            raise ValueError("Distributed Bitget SSH command must not include the target host")
        key = hostname or target
        if key in seen:
            continue
        hosts.append(
            {
                "hostname": hostname or target,
                "label": str(raw.get("label") or hostname or target).strip() or target,
                "target": target,
                "ssh_args": ssh_args,
                "ssh_command": shlex.join(ssh_args),
                "mode": "ssh",
            }
        )
        seen.add(key)
    if not hosts:
        raise ValueError("No distributed Bitget downloaders selected")
    return hosts


def _resolve_bitget_distributed_start_days(coins: list[str], *, start_day: str, end_day: str) -> dict[str, str]:
    """Resolve per-coin distributed Bitget start days, using inception when no override is set."""

    explicit_start = str(start_day or "").strip()
    end_date = _parse_day(end_day).date()
    if explicit_start:
        start_date = _parse_day(explicit_start).date()
        if end_date < start_date:
            raise ValueError("end_day must be >= start_day")
        return {str(coin).strip().upper(): start_date.strftime("%Y%m%d") for coin in coins if str(coin).strip()}

    limiter = _BitgetRateLimiter(_BITGET_REST_RATE_PER_SECOND)
    out: dict[str, str] = {}
    for coin in coins:
        coin_u = str(coin).strip().upper()
        if not coin_u:
            continue
        try:
            inception_ms = _bitget_find_inception_ms(coin_u, limiter=limiter)
        except BitgetUnavailableSymbolError:
            continue
        inception_date = datetime.fromtimestamp(int(inception_ms) / 1000, tz=timezone.utc).date()
        if inception_date <= end_date:
            out[coin_u] = inception_date.strftime("%Y%m%d")
    return out


def _build_bitget_distributed_segments(
    coins: list[str],
    *,
    start_day: str,
    end_day: str,
    chunk_days: int = BITGET_DISTRIBUTED_CHUNK_DAYS,
    coin_start_days: dict[str, str] | None = None,
) -> list[dict[str, str]]:
    """Split each coin date range into small chunks for dynamic worker scheduling."""

    if not end_day:
        raise ValueError("end_day is required for distributed Bitget backfill")
    explicit_start = _parse_day(start_day).date() if str(start_day or "").strip() else None
    end_date = _parse_day(end_day).date()
    if explicit_start and end_date < explicit_start:
        raise ValueError("end_day must be >= start_day")

    chunk_len = max(1, int(chunk_days or BITGET_DISTRIBUTED_CHUNK_DAYS))
    segments: list[dict[str, str]] = []
    for coin in coins:
        coin_u = str(coin).strip().upper()
        if not coin_u:
            continue
        raw_coin_start = (coin_start_days or {}).get(coin_u)
        coin_start = _parse_day(raw_coin_start).date() if raw_coin_start else _BITGET_INCEPTION_DEFAULT
        cur = explicit_start or coin_start
        if cur > end_date:
            continue
        while cur <= end_date:
            seg_end = min(end_date, cur + timedelta(days=chunk_len - 1))
            segments.append(
                {
                    "coin": coin_u,
                    "start_day": cur.strftime("%Y%m%d"),
                    "end_day": seg_end.strftime("%Y%m%d"),
                }
            )
            cur = seg_end + timedelta(days=1)
    return segments


def _bitget_distributed_days_to_fetch(coin: str, start_day: str, end_day: str, *, refetch: bool) -> list[date]:
    """Return Bitget days that are missing or incomplete for distributed download."""

    coin_u = str(coin or "").strip().upper()
    start_date = _parse_day(start_day).date()
    end_date = _parse_day(end_day).date()
    today = datetime.now(tz=timezone.utc).date()
    days: list[date] = []
    cur = start_date
    while cur <= end_date:
        if refetch:
            days.append(cur)
        else:
            day_s = cur.strftime("%Y-%m-%d")
            existing = _bitget_read_day_npz(_bitget_day_path(coin_u, day_s), day=day_s)
            if cur in (start_date, today):
                if not existing:
                    days.append(cur)
            elif len(existing) < _BITGET_MIN_DAY_CANDLES:
                days.append(cur)
        cur += timedelta(days=1)
    return days


def _build_bitget_distributed_segments_for_days(coin: str, days: list[date], *, chunk_days: int) -> list[dict[str, str]]:
    """Split missing Bitget days into consecutive distributed chunks."""

    if not days:
        return []
    coin_u = str(coin or "").strip().upper()
    chunk_len = max(1, int(chunk_days or BITGET_DISTRIBUTED_CHUNK_DAYS))
    out: list[dict[str, str]] = []
    run_start = run_end = sorted(days)[0]

    def add_run(start: date, end: date) -> None:
        cur = start
        while cur <= end:
            seg_end = min(end, cur + timedelta(days=chunk_len - 1))
            out.append({"coin": coin_u, "start_day": cur.strftime("%Y%m%d"), "end_day": seg_end.strftime("%Y%m%d")})
            cur = seg_end + timedelta(days=1)

    for day in sorted(days)[1:]:
        if day == run_end + timedelta(days=1):
            run_end = day
        else:
            add_run(run_start, run_end)
            run_start = run_end = day
    add_run(run_start, run_end)
    return out


def _bitget_remote_download_script() -> str:
    """Return a stdlib-only Python script that streams Bitget REST pages as JSON lines."""

    return r'''
import concurrent.futures
import http.client
import json
import random
import sys
import threading
import time
import urllib.parse

payload = json.loads(sys.argv[1])
symbol = str(payload["symbol"])
since_ms = int(payload["since_ms"])
end_ms = int(payload["end_ms"])
limit = int(payload.get("limit") or 200)
rate = float(payload.get("rate_per_second") or 18.0)
timeout_s = float(payload.get("timeout_s") or 30.0)
workers = int(payload.get("workers") or 12)
path = "/api/v2/mix/market/history-candles"
headers = {"Accept": "application/json", "User-Agent": "PBGui/bitget-remote-raw"}

class RateLimiter:
    def __init__(self, rate_per_second):
        self.interval = 1.0 / max(float(rate_per_second), 0.001)
        self.lock = threading.Lock()
        self.next_time = 0.0

    def wait(self):
        with self.lock:
            now = time.monotonic()
            if self.next_time > now:
                time.sleep(self.next_time - now)
                now = time.monotonic()
            self.next_time = max(now, self.next_time) + self.interval

    def penalize(self, seconds):
        with self.lock:
            self.next_time = max(self.next_time, time.monotonic() + max(0.0, float(seconds or 0.0)))

limiter = RateLimiter(rate)
thread_local = threading.local()

def get_conn():
    conn = getattr(thread_local, "conn", None)
    if conn is None:
        conn = http.client.HTTPSConnection("api.bitget.com", timeout=timeout_s)
        thread_local.conn = conn
    return conn

def reset_conn():
    conn = getattr(thread_local, "conn", None)
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass
    thread_local.conn = None

def fetch(end_time):
    params = {
        "symbol": symbol,
        "productType": "USDT-FUTURES",
        "granularity": "1m",
        "limit": limit,
        "endTime": int(end_time),
    }
    url = path + "?" + urllib.parse.urlencode(params)
    delay = 0.5
    for attempt in range(1, 9):
        limiter.wait()
        try:
            conn = get_conn()
            conn.request("GET", url, headers=headers)
            resp = conn.getresponse()
            body = resp.read().decode("utf-8")
            if resp.status == 429:
                limiter.penalize(3.0)
                reset_conn()
                raise RuntimeError("HTTP 429: " + body[:200])
            if resp.status >= 500:
                reset_conn()
                raise RuntimeError("HTTP {}: {}".format(resp.status, body[:200]))
            if resp.status >= 400:
                reset_conn()
                raise RuntimeError("HTTP {}: {}".format(resp.status, body[:200]))
            data = json.loads(body)
            code = str(data.get("code") or "")
            if code != "00000":
                if code.startswith("429"):
                    limiter.penalize(3.0)
                raise RuntimeError("Bitget code={} msg={}".format(code, data.get("msg") or data.get("message") or ""))
            rows = data.get("data")
            return rows if isinstance(rows, list) else []
        except Exception as exc:
            reset_conn()
            if attempt >= 8:
                raise
            text = str(exc)
            floor = 3.0 if "429" in text or "Too Many Requests" in text else 0.0
            sleep_s = min(max(delay, floor), 20.0)
            time.sleep(sleep_s + random.random() * min(sleep_s, 1.0))
            delay = min(delay * 2.0, 20.0)

cursor = int(end_ms)
step_ms = limit * 60_000
cursors = []
while cursor > since_ms:
    cursors.append(cursor)
    cursor -= step_ms

pages = 0
rows_total = 0
errors = []
lock = threading.Lock()

def fetch_cursor(cursor_value):
    return cursor_value, fetch(cursor_value)

with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(workers, len(cursors) or 1))) as executor:
    futures = [executor.submit(fetch_cursor, item) for item in cursors]
    for future in concurrent.futures.as_completed(futures):
        try:
            cursor_value, rows = future.result()
            with lock:
                pages += 1
                rows_total += len(rows)
            sys.stdout.write(json.dumps({"type": "rows", "cursor": cursor_value, "rows": rows}, separators=(",", ":")) + "\n")
            sys.stdout.flush()
            if pages == 1 or pages % 100 == 0:
                print("progress pages={} rows={} cursor={}".format(pages, rows_total, cursor_value), file=sys.stderr, flush=True)
        except Exception as exc:
            errors.append(str(exc))

if errors:
    print(json.dumps({"type": "error", "pages": pages, "rows": rows_total, "errors": errors[:3]}, separators=(",", ":")), file=sys.stderr, flush=True)
    raise SystemExit(1)
print(json.dumps({"type": "done", "pages": pages, "rows": rows_total, "workers": workers}, separators=(",", ":")), file=sys.stderr, flush=True)
'''.strip()


def _build_bitget_remote_download_command(
    host: dict[str, Any],
    segment: dict[str, str],
    *,
    symbol: str,
    since_ms: int,
    end_ms: int,
) -> list[str]:
    """Build an SSH command that runs only a stdlib Bitget downloader remotely."""

    payload = {
        "symbol": str(symbol),
        "since_ms": int(since_ms),
        "end_ms": int(end_ms),
        "limit": 200,
        "rate_per_second": _BITGET_REST_RATE_PER_SECOND,
        "timeout_s": 30.0,
        "workers": BITGET_REMOTE_DOWNLOAD_WORKERS,
    }
    remote_cmd = "python3 -c {} {}".format(
        shlex.quote(_bitget_remote_download_script()),
        shlex.quote(json.dumps(payload, separators=(",", ":"))),
    )
    return list(host.get("ssh_args") or ["ssh"]) + [str(host.get("target") or ""), remote_cmd]


def _run_bitget_remote_download_segment(
    job_path: Path,
    job_id: str,
    cmd: list[str],
    *,
    label: str,
    coin: str,
    since_ms: int,
    end_ms: int,
    refetch: bool,
) -> dict[str, Any]:
    """Run one remote raw downloader and write returned candles locally on master."""

    _append_to_job_log(job_id, f"  {label}: starting stdlib remote downloader")
    proc = subprocess.Popen(
        cmd,
        cwd=str(Path(__file__).resolve().parents[2]),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
        start_new_session=True,
    )
    buckets: dict[str, dict[int, dict[str, Any]]] = {}
    pages = 0
    rows_seen = 0
    payload_bytes = 0
    try:
        streams = [s for s in (proc.stdout, proc.stderr) if s is not None]
        while streams:
            if _STOP or _is_cancel_requested(job_path):
                _terminate_ohlcv_copy_process(proc)
                raise RuntimeError("cancelled")
            ready, _, _ = select.select(streams, [], [], 0.5)
            if not ready:
                if proc.poll() is not None:
                    break
                continue
            for stream in ready:
                line = stream.readline()
                if not line:
                    try:
                        streams.remove(stream)
                    except ValueError:
                        pass
                    continue
                text = line.strip()
                if not text:
                    continue
                if stream is proc.stderr:
                    _append_to_job_log(job_id, f"    {text}")
                    continue
                payload_bytes += len(line.encode("utf-8", errors="replace"))
                try:
                    obj = json.loads(text)
                except Exception:
                    _append_to_job_log(job_id, f"    remote stdout ignored: {text[:300]}")
                    continue
                if obj.get("type") != "rows":
                    continue
                rows = obj.get("rows")
                rows = rows if isinstance(rows, list) else []
                pages += 1
                rows_seen += len(rows)
                sub = _bitget_bucket_rows(rows, since_ms=since_ms, end_ms=end_ms)
                for day_s, candles in sub.items():
                    buckets.setdefault(day_s, {}).update(candles)

        if proc.stdout:
            for line in proc.stdout.readlines():
                text = line.strip()
                if not text:
                    continue
                payload_bytes += len(line.encode("utf-8", errors="replace"))
                try:
                    obj = json.loads(text)
                except Exception:
                    continue
                if obj.get("type") == "rows":
                    rows = obj.get("rows") if isinstance(obj.get("rows"), list) else []
                    pages += 1
                    rows_seen += len(rows)
                    sub = _bitget_bucket_rows(rows, since_ms=since_ms, end_ms=end_ms)
                    for day_s, candles in sub.items():
                        buckets.setdefault(day_s, {}).update(candles)
        if proc.stderr:
            for line in proc.stderr.readlines():
                text = line.strip()
                if text:
                    _append_to_job_log(job_id, f"    {text}")
        rc = proc.wait(timeout=5)
        if rc != 0:
            raise RuntimeError(f"{label} failed with exit code {rc}")

        minutes_written = 0
        for day_s, candles in sorted(buckets.items()):
            minutes_written += _bitget_write_candles_for_day(coin, day_s, candles, overwrite=bool(refetch))
        return {
            "pages": pages,
            "rows": rows_seen,
            "payload_bytes": payload_bytes,
            "days": len(buckets),
            "minutes_written": minutes_written,
        }
    finally:
        if proc.poll() is None:
            _terminate_ohlcv_copy_process(proc)


def _run_bitget_master_download_segment(
    *,
    coin: str,
    since_ms: int,
    end_ms: int,
    refetch: bool,
    stop_check: Any,
) -> dict[str, Any]:
    """Download one Bitget segment on the master and write local candles."""

    buckets, rows_seen = _bitget_rest_fetch_range(
        coin,
        since_ms,
        end_ms,
        timeout_s=30.0,
        workers=_BITGET_REST_WORKERS,
        stop_check=stop_check,
    )
    minutes_written = 0
    for day_s, candles in sorted(buckets.items()):
        minutes_written += _bitget_write_candles_for_day(coin, day_s, candles, overwrite=bool(refetch))
    return {
        "pages": len(_bitget_build_end_time_cursors(since_ms, end_ms)),
        "rows": rows_seen,
        "payload_bytes": 0,
        "days": len(buckets),
        "minutes_written": minutes_written,
    }


def _run_bitget_best_1m_distributed(job_path: Path, payload: dict[str, Any]) -> None:
    """Run Bitget Best 1m backfill across selected downloaders."""

    started_ts = time.time()
    job_id = job_path.stem
    coins = payload.get("coins")
    coins = coins if isinstance(coins, list) else []
    coins = [str(c).strip().upper() for c in coins if str(c).strip()]
    if not coins:
        raise ValueError("No coins in job")

    hosts = _normalize_bitget_distributed_hosts(payload.get("distributed_hosts"))
    end_day = str(payload.get("end_day") or "").strip() or datetime.utcnow().strftime("%Y%m%d")
    start_day = str(payload.get("start_day") or "").strip()
    refetch = bool(payload.get("refetch") or False)
    chunk_days = int(payload.get("chunk_days") or BITGET_DISTRIBUTED_CHUNK_DAYS)

    _init_job_log(job_id)
    _append_to_job_log(
        job_id,
        f"job planning  distributed=1  coins={coins}  downloaders={len(hosts)}  chunk_days={chunk_days}  "
        f"end_day={end_day}  start_day={start_day or 'per-coin-inception'}  refetch={refetch}",
    )
    progress_lock = threading.Lock()
    queue_lock = threading.Lock()
    queue_cond = threading.Condition(queue_lock)
    segments: list[dict[str, str]] = []
    segment_queue: list[dict[str, Any]] = []
    coin_start_days: dict[str, str] = {}
    planning_done = False
    planning_error: Exception | None = None
    completed_segments = 0
    completed_downloaders = 0
    segment_results: list[dict[str, Any]] = []
    downloader_stats: dict[str, dict[str, Any]] = {}
    skipped_coins: list[dict[str, str]] = []

    def downloader_stats_snapshot_locked() -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for item in downloader_stats.values():
            row = dict(item)
            coins_value = row.get("coins")
            row["coins"] = sorted(coins_value) if isinstance(coins_value, set) else []
            rows.append(row)
        return rows

    def update_progress(**kw: Any) -> None:
        with progress_lock:
            def mut(o: dict[str, Any]) -> None:
                pr = o.get("progress")
                pr = pr if isinstance(pr, dict) else {}
                old_last = pr.get("last_result")
                old_last = old_last if isinstance(old_last, dict) else {}
                pr.update(kw)
                new_last = pr.get("last_result")
                if isinstance(new_last, dict) and isinstance(old_last.get("downloaders"), list) and "downloaders" not in new_last:
                    merged_last = dict(old_last)
                    merged_last.update(new_last)
                    pr["last_result"] = merged_last
                pr["step"] = int(completed_segments)
                pr["total"] = int(len(segments))
                pr["mode"] = "bitget_best_1m_distributed"
                pr["distributed_hosts"] = len(hosts)
                pr["completed_hosts"] = int(completed_downloaders)
                pr["chunk_days"] = int(chunk_days)
                pr["duration_s"] = int(max(0, time.time() - started_ts))
                o["progress"] = pr
            update_job_file(job_path, mutate=mut)

    def next_segment() -> dict[str, Any] | None:
        with queue_cond:
            while not segment_queue and not planning_done:
                if _STOP:
                    raise RuntimeError("Worker stopping")
                if _is_cancel_requested(job_path):
                    raise RuntimeError("cancelled")
                queue_cond.wait(timeout=0.5)
            if segment_queue:
                return segment_queue.pop(0)
            if planning_error is not None:
                raise planning_error
            return None

    def requeue_segment(segment: dict[str, Any], attempt: int) -> None:
        segment["_attempts"] = int(attempt)
        with queue_cond:
            segment_queue.append(segment)
            queue_cond.notify()

    def plan_segments() -> None:
        nonlocal planning_done, planning_error
        try:
            end_date = _parse_day(end_day).date()
            limiter = _BitgetRateLimiter(_BITGET_REST_RATE_PER_SECOND)
            for coin in coins:
                if _STOP:
                    raise RuntimeError("Worker stopping")
                if _is_cancel_requested(job_path):
                    raise RuntimeError("cancelled")
                coin_u = str(coin).strip().upper()
                if not coin_u:
                    continue
                if start_day:
                    coin_start = start_day
                else:
                    _append_to_job_log(job_id, f"planning coin inception  coin={coin_u}")
                    update_progress(stage="planning_inception", coin=coin_u, last_result={"segments": len(segments), "duration_s": int(max(0, time.time() - started_ts))})
                    try:
                        inception_ms = _bitget_find_inception_ms(coin_u, limiter=limiter)
                    except BitgetUnavailableSymbolError as exc:
                        skipped = {"coin": coin_u, "reason": "unavailable", "error": str(exc)}
                        skipped_coins.append(skipped)
                        _append_to_job_log(job_id, f"planning coin skipped  coin={coin_u}  reason=unavailable  error={exc}")
                        update_progress(
                            stage="planning_skipped",
                            coin=coin_u,
                            last_result={"segments": len(segments), "coin_start_days": dict(coin_start_days), "skipped_coins": list(skipped_coins), "duration_s": int(max(0, time.time() - started_ts))},
                        )
                        continue
                    inception_date = datetime.fromtimestamp(int(inception_ms) / 1000, tz=timezone.utc).date()
                    if inception_date > end_date:
                        _append_to_job_log(job_id, f"planning coin skipped  coin={coin_u}  inception={inception_date.strftime('%Y%m%d')}  end_day={end_day}")
                        continue
                    coin_start = inception_date.strftime("%Y%m%d")
                coin_start_days[coin_u] = coin_start
                days_to_fetch = _bitget_distributed_days_to_fetch(coin_u, coin_start, end_day, refetch=refetch)
                planned = _build_bitget_distributed_segments_for_days(coin_u, days_to_fetch, chunk_days=chunk_days)
                if not planned:
                    _append_to_job_log(job_id, f"planning coin complete  coin={coin_u}  start_day={coin_start}  missing_days=0")
                    continue
                with queue_cond:
                    segments.extend(planned)
                    segment_queue.extend(planned)
                    queue_cond.notify_all()
                _append_to_job_log(job_id, f"planning coin queued  coin={coin_u}  start_day={coin_start}  missing_days={len(days_to_fetch)}  segments={len(planned)}  total_segments={len(segments)}")
                update_progress(
                    stage="planning_queued",
                    coin=coin_u,
                    last_result={"segments": len(segments), "coin_start_days": dict(coin_start_days), "missing_days": len(days_to_fetch), "duration_s": int(max(0, time.time() - started_ts))},
                )
        except Exception as exc:
            planning_error = exc
        finally:
            with queue_cond:
                planning_done = True
                queue_cond.notify_all()

    def run_downloader(host: dict[str, Any], host_index: int) -> dict[str, Any]:
        nonlocal completed_segments, completed_downloaders
        label = str(host.get("label") or host.get("hostname") or host.get("target") or f"host-{host_index + 1}")
        is_master = str(host.get("mode") or "").strip().lower() == "master"
        stat_key = f"{host_index}:{label}"
        with progress_lock:
            downloader_stats[stat_key] = {
                "host": label,
                "mode": "master" if is_master else "ssh",
                "status": "running",
                "segments": 0,
                "coins": set(),
                "pages": 0,
                "rows": 0,
                "payload_bytes": 0,
                "minutes_written": 0,
                "current_coin": "",
                "current_range": "",
            }
            start_snapshot = downloader_stats_snapshot_locked()
        _append_to_job_log(job_id, f"[{host_index + 1}/{len(hosts)}] {label} starting  mode={'master' if is_master else 'ssh'}")
        update_progress(stage="downloader_starting", host=label, last_result={"downloaders": start_snapshot, "duration_s": int(max(0, time.time() - started_ts))})
        host_coins: set[str] = set()
        host_segments_done = 0
        host_pages = 0
        host_rows = 0
        host_payload_bytes = 0
        host_minutes = 0
        host_failed = False
        host_failed_segments = 0
        while True:
            if _STOP:
                raise RuntimeError("Worker stopping")
            if _is_cancel_requested(job_path):
                raise RuntimeError("cancelled")
            segment = next_segment()
            if segment is None:
                break
            segment_attempt = int(segment.get("_attempts") or 0)
            coin = str(segment.get("coin") or "").strip().upper()
            try:
                host_coins.add(coin)
                range_start = _parse_day(str(segment.get("start_day") or "")).date()
                range_end = _parse_day(str(segment.get("end_day") or "")).date()
                since_ms = _bitget_day_start_ms(range_start)
                end_ms = _bitget_day_start_ms(range_end) + _BITGET_DAY_MS
                symbol = _coin_to_bitget_symbol(coin)
                current_range = f"{segment.get('start_day')}-{segment.get('end_day')}"
                with progress_lock:
                    if stat_key in downloader_stats:
                        downloader_stats[stat_key]["status"] = "running"
                        downloader_stats[stat_key]["current_coin"] = coin
                        downloader_stats[stat_key]["current_range"] = current_range
                    running_snapshot = downloader_stats_snapshot_locked()
                update_progress(stage="remote_running", host=label, coin=coin, day=segment.get("start_day"), last_result={"downloaders": running_snapshot, "duration_s": int(max(0, time.time() - started_ts))})
                _append_to_job_log(
                    job_id,
                    f"  {label} segment  coin={coin}  symbol={symbol}  range={segment.get('start_day')}-{segment.get('end_day')}",
                )
                if is_master:
                    segment_result = _run_bitget_master_download_segment(
                        coin=coin,
                        since_ms=since_ms,
                        end_ms=end_ms,
                        refetch=refetch,
                        stop_check=lambda: bool(_STOP or _is_cancel_requested(job_path)),
                    )
                else:
                    cmd = _build_bitget_remote_download_command(host, segment, symbol=symbol, since_ms=since_ms, end_ms=end_ms)
                    remote_label = f"{label} remote bitget raw {coin} {segment.get('start_day')}-{segment.get('end_day')}"
                    last_remote_error: Exception | None = None
                    for remote_attempt in range(1, BITGET_REMOTE_SEGMENT_RETRIES + 1):
                        try:
                            segment_result = _run_bitget_remote_download_segment(
                                job_path,
                                job_id,
                                cmd,
                                label=remote_label,
                                coin=coin,
                                since_ms=since_ms,
                                end_ms=end_ms,
                                refetch=refetch,
                            )
                            break
                        except Exception as exc:
                            if _STOP or _is_cancel_requested(job_path):
                                raise
                            last_remote_error = exc
                            if remote_attempt >= BITGET_REMOTE_SEGMENT_RETRIES:
                                raise
                            _append_to_job_log(
                                job_id,
                                f"  {label} ssh retry {remote_attempt + 1}/{BITGET_REMOTE_SEGMENT_RETRIES}  "
                                f"coin={coin}  range={segment.get('start_day')}-{segment.get('end_day')}  error={exc}",
                            )
                            update_progress(
                                stage="remote_retrying",
                                host=label,
                                coin=coin,
                                last_result={"error": str(exc), "duration_s": int(max(0, time.time() - started_ts))},
                            )
                    else:
                        raise RuntimeError(str(last_remote_error or "remote downloader failed"))
            except Exception as exc:
                if _STOP or _is_cancel_requested(job_path) or is_master:
                    raise
                next_attempt = segment_attempt + 1
                if next_attempt > BITGET_DISTRIBUTED_SEGMENT_RETRIES:
                    raise
                host_failed = True
                host_failed_segments += 1
                requeue_segment(segment, next_attempt)
                with progress_lock:
                    if stat_key in downloader_stats:
                        downloader_stats[stat_key]["status"] = "failed"
                        downloader_stats[stat_key]["error"] = str(exc)
                        downloader_stats[stat_key]["current_coin"] = ""
                        downloader_stats[stat_key]["current_range"] = ""
                    fail_snapshot = downloader_stats_snapshot_locked()
                _append_to_job_log(
                    job_id,
                    f"  {label} segment failed  coin={coin}  range={segment.get('start_day')}-{segment.get('end_day')}  "
                    f"attempt={next_attempt}/{BITGET_DISTRIBUTED_SEGMENT_RETRIES}  requeued=1  downloader_retired=1  error={exc}",
                )
                update_progress(
                    stage="downloader_failed",
                    host=label,
                    coin=coin,
                    last_result={"downloaders": fail_snapshot, "error": str(exc), "duration_s": int(max(0, time.time() - started_ts))},
                )
                break
            segment_result.update({"host": label, "coin": coin, "start_day": segment.get("start_day"), "end_day": segment.get("end_day"), "mode": "master" if is_master else "ssh"})
            host_segments_done += 1
            host_pages += int(segment_result.get("pages") or 0)
            host_rows += int(segment_result.get("rows") or 0)
            host_payload_bytes += int(segment_result.get("payload_bytes") or 0)
            host_minutes += int(segment_result.get("minutes_written") or 0)
            _append_to_job_log(
                job_id,
                f"  {label} segment done  coin={coin}  pages={segment_result.get('pages', 0)}  rows={segment_result.get('rows', 0)}  "
                f"payload={_fmt_bytes_short(segment_result.get('payload_bytes'))}  minutes_written={segment_result.get('minutes_written', 0)}",
            )
            with progress_lock:
                completed_segments += 1
                segment_results.append(dict(segment_result))
                stat = downloader_stats.setdefault(stat_key, {"host": label, "mode": "master" if is_master else "ssh", "status": "running", "segments": 0, "coins": set(), "pages": 0, "rows": 0, "payload_bytes": 0, "minutes_written": 0, "current_coin": "", "current_range": ""})
                stat["segments"] = int(stat.get("segments") or 0) + 1
                stat["status"] = "running"
                stat_coins = stat.get("coins")
                if isinstance(stat_coins, set):
                    stat_coins.add(coin)
                stat["pages"] = int(stat.get("pages") or 0) + int(segment_result.get("pages") or 0)
                stat["rows"] = int(stat.get("rows") or 0) + int(segment_result.get("rows") or 0)
                stat["payload_bytes"] = int(stat.get("payload_bytes") or 0) + int(segment_result.get("payload_bytes") or 0)
                stat["minutes_written"] = int(stat.get("minutes_written") or 0) + int(segment_result.get("minutes_written") or 0)
                stat["current_coin"] = ""
                stat["current_range"] = ""
                downloaders_snapshot = downloader_stats_snapshot_locked()
                total_payload_bytes = sum(int(item.get("payload_bytes") or 0) for item in segment_results)
                total_rows = sum(int(item.get("rows") or 0) for item in segment_results)
                total_pages = sum(int(item.get("pages") or 0) for item in segment_results)
                total_minutes = sum(int(item.get("minutes_written") or 0) for item in segment_results)
            update_progress(
                stage="remote_done",
                host=label,
                coin=coin,
                last_result={
                    **segment_result,
                    "downloaders": downloaders_snapshot,
                    "payload_bytes_total": total_payload_bytes,
                    "rows_total": total_rows,
                    "pages_total": total_pages,
                    "minutes_written_total": total_minutes,
                    "duration_s": int(max(0, time.time() - started_ts)),
                },
            )

        for coin in sorted(host_coins):
            if _STOP:
                raise RuntimeError("Worker stopping")
            if _is_cancel_requested(job_path):
                raise RuntimeError("cancelled")
            try:
                _refresh_inventory_coin("bitget", "1m", _bitget_storage_coin_dir(coin))
            except Exception:
                pass

        with progress_lock:
            completed_downloaders += 1
            if stat_key in downloader_stats:
                downloader_stats[stat_key]["status"] = "failed" if host_failed else "done"
                downloader_stats[stat_key]["current_coin"] = ""
                downloader_stats[stat_key]["current_range"] = ""
            done_snapshot = downloader_stats_snapshot_locked()
        update_progress(stage="host_done", host=label, last_result={"downloaders": done_snapshot, "duration_s": int(max(0, time.time() - started_ts))})
        status = "failed" if host_failed else "done"
        _append_to_job_log(job_id, f"[{host_index + 1}/{len(hosts)}] {label} {status}  segments={host_segments_done}  failed_segments={host_failed_segments}  pages={host_pages}  rows={host_rows}  payload={_fmt_bytes_short(host_payload_bytes)}  minutes_written={host_minutes}")
        return {"host": label, "mode": "master" if is_master else "ssh", "status": status, "segments": host_segments_done, "failed_segments": host_failed_segments, "coins": sorted(host_coins), "pages": host_pages, "rows": host_rows, "payload_bytes": host_payload_bytes, "minutes_written": host_minutes}

    _append_to_job_log(
        job_id,
        f"job started  distributed=1  coins={coins}  downloaders={len(hosts)}  segments=streaming  chunk_days={chunk_days}  "
        f"end_day={end_day}  start_day={start_day or 'per-coin-inception'}  refetch={refetch}",
    )
    update_progress(stage="starting", last_result={"segments": 0, "hosts": len(hosts), "duration_s": 0})
    results: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=len(hosts) + 1) as executor:
        planner_future = executor.submit(plan_segments)
        futures = []
        for idx, host in enumerate(hosts):
            futures.append(executor.submit(run_downloader, host, idx))
        for future in futures:
            results.append(future.result())
        planner_future.result()
    if not segments:
        raise ValueError("No distributed Bitget segments to run")

    fallback_segments: list[dict[str, Any]] = []
    with queue_cond:
        while segment_queue:
            fallback_segments.append(segment_queue.pop(0))
    if fallback_segments:
        fallback_label = "Master fallback"
        fallback_result = {
            "host": fallback_label,
            "mode": "master",
            "status": "done",
            "segments": 0,
            "coins": set(),
            "pages": 0,
            "rows": 0,
            "payload_bytes": 0,
            "minutes_written": 0,
        }
        _append_to_job_log(job_id, f"{fallback_label} starting  requeued_segments={len(fallback_segments)}")
        for segment in fallback_segments:
            if _STOP:
                raise RuntimeError("Worker stopping")
            if _is_cancel_requested(job_path):
                raise RuntimeError("cancelled")
            coin = str(segment.get("coin") or "").strip().upper()
            range_start = _parse_day(str(segment.get("start_day") or "")).date()
            range_end = _parse_day(str(segment.get("end_day") or "")).date()
            since_ms = _bitget_day_start_ms(range_start)
            end_ms = _bitget_day_start_ms(range_end) + _BITGET_DAY_MS
            _append_to_job_log(job_id, f"  {fallback_label} segment  coin={coin}  range={segment.get('start_day')}-{segment.get('end_day')}  attempts={segment.get('_attempts', 0)}")
            segment_result = _run_bitget_master_download_segment(
                coin=coin,
                since_ms=since_ms,
                end_ms=end_ms,
                refetch=refetch,
                stop_check=lambda: bool(_STOP or _is_cancel_requested(job_path)),
            )
            segment_result.update({"host": fallback_label, "coin": coin, "start_day": segment.get("start_day"), "end_day": segment.get("end_day"), "mode": "master"})
            fallback_result["segments"] = int(fallback_result.get("segments") or 0) + 1
            fallback_coins = fallback_result.get("coins")
            if isinstance(fallback_coins, set):
                fallback_coins.add(coin)
            fallback_result["pages"] = int(fallback_result.get("pages") or 0) + int(segment_result.get("pages") or 0)
            fallback_result["rows"] = int(fallback_result.get("rows") or 0) + int(segment_result.get("rows") or 0)
            fallback_result["minutes_written"] = int(fallback_result.get("minutes_written") or 0) + int(segment_result.get("minutes_written") or 0)
            with progress_lock:
                completed_segments += 1
                segment_results.append(dict(segment_result))
            update_progress(stage="master_fallback", host=fallback_label, coin=coin, last_result={**segment_result, "duration_s": int(max(0, time.time() - started_ts))})
            _append_to_job_log(job_id, f"  {fallback_label} segment done  coin={coin}  pages={segment_result.get('pages', 0)}  rows={segment_result.get('rows', 0)}  minutes_written={segment_result.get('minutes_written', 0)}")
        fallback_result["coins"] = sorted(fallback_result.get("coins")) if isinstance(fallback_result.get("coins"), set) else []
        results.append(fallback_result)
        _append_to_job_log(job_id, f"{fallback_label} done  segments={fallback_result.get('segments', 0)}  pages={fallback_result.get('pages', 0)}  rows={fallback_result.get('rows', 0)}  minutes_written={fallback_result.get('minutes_written', 0)}")

    last_result = {
        "coins": len(coins),
        "hosts": len(hosts),
        "segments": len(segments),
        "chunk_days": int(chunk_days),
        "coin_start_days": dict(coin_start_days),
        "skipped_coins": list(skipped_coins),
        "duration_s": int(max(0, time.time() - started_ts)),
        "host_results": results,
        "segments_done": len(segment_results),
        "pages": sum(int(item.get("pages") or 0) for item in segment_results),
        "rows": sum(int(item.get("rows") or 0) for item in segment_results),
        "payload_bytes": sum(int(item.get("payload_bytes") or 0) for item in segment_results),
        "minutes_written": sum(int(item.get("minutes_written") or 0) for item in segment_results),
    }
    update_progress(stage="done", last_result=last_result)
    append_exchange_download_log("bitget", f"[INFO] [bitget_best_1m_distributed_job] {last_result}")
    _append_to_job_log(job_id, f"job finished  duration={int(time.time()-started_ts)}s  distributed=1")


@_serialized_integrity_mutation
def _run_bitget_best_1m(job_path: Path, payload: dict[str, Any]) -> None:
    started_ts = time.time()
    job_id = job_path.stem
    coins = payload.get("coins")
    coins = coins if isinstance(coins, list) else []
    coins = [str(c).strip().upper() for c in coins if str(c).strip()]

    if not coins:
        raise ValueError("No coins in job")

    end_day = str(payload.get("end_day") or "").strip()
    if not end_day:
        end_day = datetime.utcnow().strftime("%Y%m%d")
    start_day = str(payload.get("start_day") or "").strip()
    refetch = bool(payload.get("refetch") or False)

    total_steps = max(1, len(coins))
    step_i = 0

    _init_job_log(job_id)
    _append_to_job_log(job_id, f"job started  coins={coins}  end_day={end_day}  start_day={start_day or 'inception'}  refetch={refetch}")

    def update_progress(**kw):
        def mut(o):
            pr = o.get("progress")
            pr = pr if isinstance(pr, dict) else {}
            pr.update(kw)
            pr["step"] = int(step_i)
            pr["total"] = int(total_steps)
            pr["mode"] = "bitget_best_1m"
            o["progress"] = pr
        update_job_file(job_path, mutate=mut)

    update_progress(stage="starting", last_result={"days_checked": 0, "minutes_written": 0, "duration_s": 0})

    for coin in coins:
        if _STOP:
            raise RuntimeError("Worker stopping")
        if _is_cancel_requested(job_path):
            raise RuntimeError("cancelled")
        step_i += 1
        _append_to_job_log(job_id, f"[{step_i}/{total_steps}] {coin}  starting")
        update_progress(stage="running", coin=coin, chunk_done=0, chunk_total=0,
                        last_result={"days_checked": 0, "minutes_written": 0,
                                     "duration_s": int(max(0, time.time() - started_ts))})

        last_chunk_update = 0.0
        last_logged_stage = ""
        last_log_ts2: list[float] = [0.0]

        def progress_cb(snap: dict[str, Any], _coin=coin) -> None:
            nonlocal last_chunk_update, last_logged_stage
            now = time.time()
            stage = str(snap.get("stage") or "running")
            if stage != last_logged_stage or now - last_log_ts2[0] >= 60.0:
                last_logged_stage = stage
                last_log_ts2[0] = now
                extra = ""
                if snap.get("day"):
                    extra = f"  day={snap['day']}"
                done = snap.get("done")
                total = snap.get("total_days")
                if done is not None and total is not None:
                    extra += f"  {done}/{total}"
                _append_to_job_log(job_id, f"  {_coin}  stage={stage}{extra}")
            if now - last_chunk_update < 0.5:
                return
            last_chunk_update = now
            kw: dict[str, Any] = {"stage": stage}
            if snap.get("day"):
                kw["day"] = str(snap["day"])
            done = snap.get("done")
            if done is not None:
                total_days = snap.get("total_days")
                kw["chunk_done"] = int(done)
                kw["chunk_total"] = int(total_days) if total_days else int(total_steps * 100)
            if any(k in snap for k in ("days_checked", "minutes_written", "rest_minutes_fetched", "repair_minutes_fetched")):
                kw["last_result"] = {
                    "days_checked": int(snap.get("days_checked") or 0),
                    "rest_minutes_fetched": int(snap.get("rest_minutes_fetched") or 0),
                    "repair_minutes_fetched": int(snap.get("repair_minutes_fetched") or 0),
                    "minutes_written": int(snap.get("minutes_written") or 0),
                    "duration_s": int(max(0, time.time() - started_ts)),
                }
            update_progress(**kw)

        def _job_stop_check() -> bool:
            return bool(_STOP or _is_cancel_requested(job_path))

        try:
            res = improve_best_bitget_1m_for_coin(
                coin=coin,
                end_date=end_day,
                start_date_override=start_day or None,
                refetch=refetch,
                progress_cb=progress_cb,
                stop_check=_job_stop_check,
            )
        except RuntimeError as e:
            _append_to_job_log(job_id, f"  {coin}  ERROR {e}")
            if _is_cancel_requested(job_path):
                raise RuntimeError("cancelled") from e
            raise
        out = res.to_dict()
        if isinstance(out, dict):
            out["duration_s"] = int(max(0, time.time() - started_ts))
        append_exchange_download_log("bitget", f"[INFO] [bitget_best_1m_job] {coin} {out}")
        _append_to_job_log(job_id, f"  {coin}  done  days_checked={out.get('days_checked', 0)}  minutes_written={out.get('minutes_written', 0)}  notes={out.get('notes', [])}")
        update_progress(stage="running", last_result=out)
        try:
            _refresh_inventory_coin("bitget", "1m", _bitget_storage_coin_dir(coin))
        except Exception:
            pass

    _append_to_job_log(job_id, f"job finished  duration={int(time.time()-started_ts)}s")


@_serialized_integrity_mutation
def _run_okx_best_1m(job_path: Path, payload: dict[str, Any]) -> None:
    started_ts = time.time()
    job_id = job_path.stem
    coins = payload.get("coins")
    coins = coins if isinstance(coins, list) else []
    coins = [str(c).strip().upper() for c in coins if str(c).strip()]

    if not coins:
        raise ValueError("No coins in job")

    end_day = str(payload.get("end_day") or "").strip()
    if not end_day:
        end_day = datetime.utcnow().strftime("%Y%m%d")
    start_day = str(payload.get("start_day") or "").strip()
    refetch = bool(payload.get("refetch") or False)

    total_steps = max(1, len(coins))
    completed_count = 0
    started_count = 0
    pipeline_workers = min(len(coins), OKX_BEST_1M_PIPELINE_WORKERS)
    try:
        requested_workers = int(payload.get("pipeline_workers") or 0)
        if requested_workers > 0:
            pipeline_workers = min(len(coins), max(1, min(4, requested_workers)))
    except Exception:
        pass

    _init_job_log(job_id)
    _append_to_job_log(job_id, f"job started  coins={coins}  end_day={end_day}  start_day={start_day or 'inception'}  refetch={refetch}")
    _append_to_job_log(job_id, f"pipeline  workers={pipeline_workers}  shared_rest_rate={_OKX_REST_RATE_PER_SECOND}/s")

    progress_lock = threading.Lock()
    log_lock = threading.Lock()
    state_lock = threading.Lock()
    ready_event = threading.Event()
    cancel_event = threading.Event()
    advanced_by_step: dict[int, bool] = {}
    rest_limiter = _OkxRateLimiter(_OKX_REST_RATE_PER_SECOND)
    advance_stages = {"archive_index", "archive_download", "archive_bucket", "archive_write", "repair", "rest_recent"}

    def append_job_log(line: str) -> None:
        with log_lock:
            try:
                _append_to_job_log(job_id, line)
            except Exception as exc:
                _log(SERVICE, f"Failed to append job transcript: {exc}", level="WARNING", meta={"operation": "append_job_log", "job_id": job_id})
                raise

    def update_progress(**kw):
        def mut(o):
            pr = o.get("progress")
            pr = pr if isinstance(pr, dict) else {}
            pr.update(kw)
            pr["step"] = int(completed_count)
            pr["total"] = int(total_steps)
            pr["pipeline_workers"] = int(pipeline_workers)
            pr["mode"] = "okx_best_1m"
            o["progress"] = pr
        with progress_lock:
            update_job_file(job_path, mutate=mut)

    update_progress(stage="starting", last_result={"days_checked": 0, "minutes_written": 0, "duration_s": 0})

    def _job_stop_check() -> bool:
        return bool(_STOP or cancel_event.is_set() or _is_cancel_requested(job_path))

    def run_coin(step_no: int, coin: str) -> dict[str, Any]:
        if _STOP:
            raise RuntimeError("Worker stopping")
        if _is_cancel_requested(job_path) or cancel_event.is_set():
            raise RuntimeError("cancelled")
        append_job_log(f"[{step_no}/{total_steps}] {coin}  starting")
        update_progress(stage="running", coin=coin, chunk_done=0, chunk_total=0,
                        last_result={"days_checked": 0, "minutes_written": 0,
                                     "duration_s": int(max(0, time.time() - started_ts))})

        last_chunk_update = 0.0
        last_logged_stage = ""
        last_log_ts2: list[float] = [0.0]
        advanced = False

        def progress_cb(snap: dict[str, Any], _coin=coin) -> None:
            nonlocal advanced, last_chunk_update, last_logged_stage
            now = time.time()
            stage = str(snap.get("stage") or "running")
            if not advanced and stage in advance_stages:
                advanced = True
                with state_lock:
                    advanced_by_step[int(step_no)] = True
                ready_event.set()
            if stage != last_logged_stage or now - last_log_ts2[0] >= 60.0:
                last_logged_stage = stage
                last_log_ts2[0] = now
                extra = ""
                if snap.get("day"):
                    extra = f"  day={snap['day']}"
                elif snap.get("month_key"):
                    extra = f"  month={snap['month_key']}"
                elif snap.get("first_archive"):
                    extra = f"  first_archive={snap['first_archive']}"
                done = snap.get("done")
                total = snap.get("total_days") or snap.get("planned")
                if done is not None and total is not None:
                    extra += f"  {done}/{total}"
                append_job_log(f"  {_coin}  stage={stage}{extra}")
            if now - last_chunk_update < 0.5:
                return
            last_chunk_update = now
            kw: dict[str, Any] = {"stage": stage}
            if snap.get("day"):
                kw["day"] = str(snap["day"])
            if snap.get("month_key"):
                kw["month_key"] = str(snap["month_key"])
            done = snap.get("done")
            if done is not None:
                total_days = snap.get("total_days") or snap.get("planned")
                kw["chunk_done"] = int(done)
                kw["chunk_total"] = int(total_days) if total_days else int(total_steps * 100)
            if any(k in snap for k in ("days_checked", "minutes_written", "rest_minutes_fetched", "repair_minutes_fetched")):
                kw["last_result"] = {
                    "days_checked": int(snap.get("days_checked") or 0),
                    "rest_minutes_fetched": int(snap.get("rest_minutes_fetched") or 0),
                    "repair_minutes_fetched": int(snap.get("repair_minutes_fetched") or 0),
                    "minutes_written": int(snap.get("minutes_written") or 0),
                    "duration_s": int(max(0, time.time() - started_ts)),
                }
            update_progress(**kw)

        res = improve_best_okx_1m_for_coin(
            coin=coin,
            end_date=end_day,
            start_date_override=start_day or None,
            refetch=refetch,
            progress_cb=progress_cb,
            stop_check=_job_stop_check,
            rest_limiter=rest_limiter,
        )
        out = res.to_dict()
        if isinstance(out, dict):
            out["duration_s"] = int(max(0, time.time() - started_ts))
        return out

    executor = ThreadPoolExecutor(max_workers=max(1, int(pipeline_workers)))
    active: dict[Any, tuple[int, str]] = {}

    def submit_next() -> None:
        nonlocal started_count
        if started_count >= len(coins):
            return
        if _STOP:
            raise RuntimeError("Worker stopping")
        if _is_cancel_requested(job_path) or cancel_event.is_set():
            raise RuntimeError("cancelled")
        started_count += 1
        coin = coins[started_count - 1]
        future = executor.submit(run_coin, started_count, coin)
        active[future] = (started_count, coin)

    try:
        submit_next()
        while active:
            done, _pending = wait(tuple(active.keys()), timeout=0.5, return_when=FIRST_COMPLETED)
            if _STOP or _is_cancel_requested(job_path):
                cancel_event.set()
                for future in active:
                    future.cancel()
                raise RuntimeError("cancelled" if _is_cancel_requested(job_path) else "Worker stopping")

            for future in done:
                step_no, coin = active.pop(future)
                try:
                    out = future.result()
                except RuntimeError as exc:
                    cancel_event.set()
                    append_job_log(f"  {coin}  ERROR {exc}")
                    for other in active:
                        other.cancel()
                    if _is_cancel_requested(job_path):
                        raise RuntimeError("cancelled") from exc
                    raise
                except Exception as exc:
                    cancel_event.set()
                    append_job_log(f"  {coin}  ERROR {exc}")
                    for other in active:
                        other.cancel()
                    raise

                completed_count += 1
                append_exchange_download_log("okx", f"[INFO] [okx_best_1m_job] {coin} {out}")
                append_job_log(f"  {coin}  done  days_checked={out.get('days_checked', 0)}  minutes_written={out.get('minutes_written', 0)}  notes={out.get('notes', [])}")
                update_progress(stage="running", coin=coin, last_result=out)
                with state_lock:
                    was_advanced = bool(advanced_by_step.pop(int(step_no), False))
                if not active or not was_advanced:
                    ready_event.set()
                try:
                    _refresh_inventory_coin("okx", "1m", _okx_storage_coin_dir(coin))
                except Exception:
                    pass

            if ready_event.is_set() and len(active) < pipeline_workers and started_count < len(coins):
                ready_event.clear()
                submit_next()
    finally:
        cancel = bool(cancel_event.is_set() or _STOP or _is_cancel_requested(job_path))
        executor.shutdown(wait=True, cancel_futures=cancel)

    update_progress(stage="running", last_result={"duration_s": int(max(0, time.time() - started_ts))})
    _append_to_job_log(job_id, f"job finished  duration={int(time.time()-started_ts)}s")


def _run_cache_sweep_thread(interval_s: float = 600.0) -> None:
    """Background daemon thread: periodically sweep inventory cache for external file changes.

    Checks all cached (exchange, dataset, coin) entries against current dir mtimes.
    Refreshes coins whose files changed (e.g. manually deleted/moved), removes
    entries whose directories no longer exist.
    Runs every `interval_s` seconds (default: 10 minutes).
    """
    while not _STOP:
        try:
            result = _sweep_cache_mtimes()
            if result["refreshed"] or result["deleted"]:
                _job_log(
                    f"[cache-sweep] refreshed={result['refreshed']}  "
                    f"deleted={result['deleted']}  unchanged={result['unchanged']}"
                )
        except Exception as e:
            _job_log(f"[cache-sweep] error: {e}")
        # Sleep in small increments so _STOP is checked promptly
        deadline = time.monotonic() + interval_s
        while not _STOP and time.monotonic() < deadline:
            time.sleep(5.0)


def main() -> int:
    from backend.credentials.credential_process_registry import ProcessCapabilityHeartbeat

    global _STOP

    ensure_task_dirs()
    ownership_manager, lifetime_lease = acquire_task_worker_lifetime()
    if lifetime_lease is None:
        return 0
    owner = None
    capability = None
    ownership_lost = False

    try:
        owner = claim_task_worker(ownership_manager)
        if owner is None:
            return 0
        capability = ProcessCapabilityHeartbeat(Path(__file__).resolve().parents[2], "Market Data worker")
        capability.__enter__()

        signal.signal(signal.SIGTERM, _handle_stop)
        signal.signal(signal.SIGINT, _handle_stop)

        pid = os.getpid()
        _job_log(f"worker started pid={pid}")

        # Start background cache sweep thread (checks external file changes every 10 min)
        _sweep_t = threading.Thread(
            target=_run_cache_sweep_thread,
            kwargs={"interval_s": 600.0},
            daemon=True,
            name="cache-sweep",
        )
        _sweep_t.start()

        # Keep one regular FIFO slot per job type. A manual run request may open one
        # additional same-type slot so one extra pending job can run in parallel.
        active_threads: dict[str, dict[str, Any]] = {}
        threads_lock = threading.Lock()

        def _run_job_thread(job_run: Path, job_id: str) -> None:
            """Thread target: run one job, handle requeue/fail, then unregister."""
            try:
                _run_job(job_run)
            except Exception as e:
                # Graceful worker stop: requeue so the job resumes after restart.
                if _STOP and job_run.exists() and not _is_cancel_requested(job_run):
                    try:
                        update_job_file(
                            job_run,
                            mutate=lambda o: o.update(
                                {"status": "pending", "error": "worker stopped; requeued"}
                            ),
                        )
                        move_job_file(job_run, "pending")
                        _job_log(f"worker stopping; requeued job {job_run.name}", level="WARNING")
                        return
                    except Exception:
                        pass
                _job_log(f"fatal in job runner: {e}")
                try:
                    if job_run.exists():
                        update_job_file(job_run, mutate=lambda o: o.update({"status": "failed", "error": str(e)}))
                        move_job_file(job_run, "failed")
                except Exception:
                    pass
            finally:
                with threads_lock:
                    active_threads.pop(job_id, None)

        # Recover abandoned jobs at startup, retaining live workers and the
        # short grace period for jobs whose launch is still in progress.
        _requeue_stale_running_jobs(max_age_s=0)

        consecutive_errors = 0
        fatal_loop_error = False
        while not _STOP:
            try:
                refreshed_owner = ownership_manager.heartbeat(owner)
                if refreshed_owner is None:
                    _job_log("worker ownership was lost; exiting", level="ERROR")
                    ownership_lost = True
                    _STOP = True
                    break
                owner = refreshed_owner

                _requeue_stale_running_jobs(max_age_s=60)
                running_dir = get_task_state_dir("running")
                running_counts: dict[str, dict[str, int]] = {}
                for running_path in running_dir.glob("*.json"):
                    running_obj = _load_job(running_path)
                    if not running_obj:
                        continue
                    running_type = str(running_obj.get("type") or "").strip()
                    if not running_type:
                        continue
                    bucket = running_counts.setdefault(running_type, {"running": 0, "manual": 0})
                    bucket["running"] += 1
                    if bool(running_obj.get("manual_parallel")):
                        bucket["manual"] += 1

                pending_dir = get_task_state_dir("pending")
                jobs: list[tuple[Path, dict[str, Any], bool, Any]] = []
                for job_src in pending_dir.glob("*.json"):
                    obj = _load_job(job_src)
                    if not obj:
                        continue
                    manual_run = bool(obj.get("run_requested")) and str(obj.get("status") or "").strip().lower() == "pending"
                    manual_run_ts = int(obj.get("run_requested_ts") or 0) if manual_run else 0
                    sort_key: Any = manual_run_ts if manual_run else job_src.name
                    jobs.append((job_src, obj, manual_run, sort_key))
                jobs.sort(key=lambda item: (0 if item[2] else 1, item[3]))

                if not jobs:
                    time.sleep(2.0)
                    consecutive_errors = 0
                    continue

                started_any = False
                for job_src, obj, manual_run, _sort_key in jobs:
                    if _STOP:
                        break
                    jtype = str(obj.get("type") or "").strip()
                    if not jtype:
                        continue
                    with threads_lock:
                        type_counts = running_counts.get(jtype, {"running": 0, "manual": 0})
                        same_type_running = int(type_counts.get("running") or 0)
                        same_type_manual = int(type_counts.get("manual") or 0)

                        if manual_run:
                            if same_type_running >= 2 or same_type_manual >= 1:
                                continue
                        elif same_type_running >= 1:
                            # Regular queue keeps a single FIFO slot per job type.
                            continue

                        try:
                            job_run = move_job_file(job_src, "running")
                        except Exception:
                            continue
                        job_id = job_run.stem
                        t = threading.Thread(
                            target=_run_job_thread,
                            args=(job_run, job_id),
                            daemon=True,
                            name=f"job-{jtype}-{job_id[:6]}",
                        )
                        active_threads[job_id] = {
                            "thread": t,
                            "type": jtype,
                            "manual_parallel": manual_run,
                        }
                        running_counts[jtype] = {
                            "running": same_type_running + 1,
                            "manual": same_type_manual + (1 if manual_run else 0),
                        }
                    t.start()
                    _job_log(
                        f"started job {job_run.name} type={jtype}"
                        + (" manual_parallel=1" if manual_run else "")
                    )
                    started_any = True

                if not started_any:
                    time.sleep(1.0)
                consecutive_errors = 0

            except Exception as loop_err:
                consecutive_errors += 1
                _job_log(f"unexpected error in main loop (#{consecutive_errors}): {loop_err}")
                if consecutive_errors >= 10:
                    _job_log("too many consecutive errors, worker exiting")
                    fatal_loop_error = True
                    _STOP = True
                    break
                time.sleep(min(5.0 * consecutive_errors, 30.0))

        # Wait for running threads to finish (each will requeue its job on _STOP).
        _job_log("worker stopping; waiting for active jobs...")
        for meta in list(active_threads.values()):
            thread = meta.get("thread") if isinstance(meta, dict) else meta
            if isinstance(thread, threading.Thread):
                thread.join()
        _job_log("worker stopping")
        return 1 if ownership_lost or fatal_loop_error else 0
    finally:
        if owner is not None:
            ownership_manager.release(owner)
        if capability is not None:
            capability.close()
        lifetime_lease.release()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--run-job":
        from backend.credentials.credential_process_registry import ProcessCapabilityHeartbeat

        with ProcessCapabilityHeartbeat(Path(__file__).resolve().parents[2], "Market Data worker"):
            raise SystemExit(run_single_job_file(sys.argv[2]))
    raise SystemExit(main())
