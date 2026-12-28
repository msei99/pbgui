"""FastAPI router: database cleanup and migration tools."""
from __future__ import annotations

import asyncio
from backend.dashboard import balance_snapshots
import json
import os
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import traceback
import urllib.request
import uuid
from dataclasses import dataclass
from contextlib import ExitStack, closing, nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from api.auth import SessionToken, require_auth
from api.page_templates import render_page_urls, script_json
from backend.core.logging_helpers import human_log as _log
from master.async_pool import remote_path_join
from backend.core import pbgui_purefunc
from backend.core.pbgui_purefunc import PBGDIR
from backend.services.task_queue import enqueue_running_job, force_fail_job, get_task_state_dir, is_pid_running, list_jobs, retry_failed_job

SERVICE = "DbTools"

router = APIRouter()

_monitor = None
_operations: dict[str, "OperationProgress"] = {}
_sync_jobs: dict[str, dict[str, Any]] = {}
_sync_scheduler_task: asyncio.Task | None = None
_background_tasks: set[asyncio.Task] = set()
_sync_job_locks: set[str] = set()
_SYNC_STATE_LOCK = threading.RLock()

MAIN_DB_NAME = "pbgui.db"
TRADES_DB_NAME = "pbgui_trades.db"
DB_FILE_NAMES = (MAIN_DB_NAME, TRADES_DB_NAME)


@dataclass(frozen=True)
class TableSpec:
    """Describes a user-owned SQLite table handled by the DB tools."""

    db_name: str
    table: str
    user_col: str = "user"
    timestamp_col: str | None = "timestamp"
    key_cols: tuple[str, ...] = ()


@dataclass
class OperationProgress:
    """Progress state for a running DB tools operation."""

    id: str
    kind: str
    total: int
    status: str = "running"
    completed: int = 0
    current: str = "Queued"
    result: dict[str, Any] | None = None
    error: str = ""
    steps: list[dict[str, Any]] | None = None
    created_at: str = ""
    updated_at: str = ""

    def __post_init__(self) -> None:
        now = datetime.now(timezone.utc).isoformat()
        self.created_at = now
        self.updated_at = now
        if self.steps is None:
            self.steps = []

    def set_current(self, label: str) -> None:
        self.current = label
        self.updated_at = datetime.now(timezone.utc).isoformat()

    def advance(self, label: str, detail: Any = None) -> None:
        self.completed = min(self.total, self.completed + 1)
        self.current = label
        self.updated_at = datetime.now(timezone.utc).isoformat()
        assert self.steps is not None
        self.steps.append({"label": label, "detail": detail, "completed": self.completed, "total": self.total})

    def finish(self, result: dict[str, Any]) -> None:
        self.status = "done"
        if not result.get("cancelled"):
            self.completed = self.total
        self.current = "Cancelled; completed batches retained" if result.get("cancelled") else "Completed"
        self.result = result
        self.updated_at = datetime.now(timezone.utc).isoformat()

    def fail(self, error: str) -> None:
        self.status = "error"
        self.error = error
        self.current = "Failed"
        self.updated_at = datetime.now(timezone.utc).isoformat()

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "kind": self.kind,
            "status": self.status,
            "completed": self.completed,
            "total": self.total,
            "percent": int((self.completed / self.total) * 100) if self.total else 0,
            "current": self.current,
            "steps": list(self.steps or []),
            "result": self.result,
            "error": self.error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


MAIN_TABLES: tuple[TableSpec, ...] = (
    TableSpec(MAIN_DB_NAME, "history", key_cols=("uniqueid",)),
    TableSpec(MAIN_DB_NAME, "position", key_cols=("user", "symbol", "side", "timestamp")),
    TableSpec(MAIN_DB_NAME, "orders", key_cols=("uniqueid",)),
    TableSpec(MAIN_DB_NAME, "prices", key_cols=("user", "symbol")),
    TableSpec(MAIN_DB_NAME, "balances", key_cols=("user",)),
    TableSpec(MAIN_DB_NAME, "history_scan_meta", timestamp_col="last_scan_ts", key_cols=("user", "exchange")),
)
TRADES_TABLES: tuple[TableSpec, ...] = (
    TableSpec(TRADES_DB_NAME, "executions", key_cols=("user", "exchange", "trade_id")),
)
TABLE_SPECS: tuple[TableSpec, ...] = MAIN_TABLES + TRADES_TABLES
APPEND_SYNC_TABLES = {(MAIN_DB_NAME, "history"), (TRADES_DB_NAME, "executions")}
SYNC_OVERLAP_MS = 5 * 60 * 1000


MAIN_SCHEMA: tuple[str, ...] = (
    balance_snapshots.SCHEMA,
    """CREATE TABLE IF NOT EXISTS history (
            id INTEGER PRIMARY KEY,
            symbol TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            income REAL NOT NULL,
            uniqueid text NOT NULL UNIQUE,
            user TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS position (
            id INTEGER PRIMARY KEY,
            symbol TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            psize REAL NOT NULL,
            upnl REAL NOT NULL,
            entry REAL NOT NULL,
            user TEXT NOT NULL,
            side TEXT
    );""",
    """CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY,
            symbol TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            amount REAL NOT NULL,
            price REAL NOT NULL,
            side TEXT NOT NULL,
            uniqueid text NOT NULL UNIQUE,
            user TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS prices (
            id INTEGER PRIMARY KEY,
            symbol TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            price REAL NOT NULL,
            user TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS balances (
            id INTEGER PRIMARY KEY,
            timestamp INTEGER NOT NULL,
            balance REAL NOT NULL,
            user TEXT NOT NULL UNIQUE
    );""",
    """CREATE TABLE IF NOT EXISTS history_scan_meta (
            user TEXT NOT NULL,
            exchange TEXT NOT NULL,
            last_scan_ts INTEGER NOT NULL,
            PRIMARY KEY (user, exchange)
    );""",
)
TRADES_SCHEMA: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS executions (
            id INTEGER PRIMARY KEY,
            exchange TEXT NOT NULL,
            symbol TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            side TEXT,
            price REAL,
            qty REAL,
            fee REAL,
            realized_pnl REAL,
            order_id TEXT,
            trade_id TEXT NOT NULL,
            user TEXT NOT NULL,
            raw_json TEXT,
            UNIQUE(user, exchange, trade_id)
    );""",
)


class TargetRef(BaseModel):
    """A DB tools target; `local` or a known remote master hostname."""

    target: str = "local"


class CleanupPreviewRequest(BaseModel):
    """Preview user-data cleanup."""

    target: str = "local"
    users: list[str] = Field(default_factory=list)
    cutoff_ms: int | None = None


class CleanupRunRequest(CleanupPreviewRequest):
    """Run user-data cleanup."""

    mode: Literal["all", "older"] = "all"


class CopyUsersRequest(BaseModel):
    """Copy selected users between known master targets."""

    source: str = "local"
    target: str = "local"
    users: list[str] = Field(default_factory=list)
    mode: Literal["replace", "add_missing"] = "add_missing"


class CopyDatabaseRequest(BaseModel):
    """Copy the complete DB files between known master targets."""

    source: str = "local"
    target: str = "local"


class DashboardCopyRequest(BaseModel):
    """Copy selected dashboard and template JSON files."""

    source: str = "local"
    target: str = "local"
    dashboards: list[str] = Field(default_factory=list)
    templates: list[str] = Field(default_factory=list)
    mode: Literal["replace_all", "add_missing"] = "add_missing"


class BackupActionRequest(BaseModel):
    """Restore or delete DB backup files for a target."""

    target: str = "local"
    backups: list[str] = Field(default_factory=list)


class SyncJobRequest(BaseModel):
    """Configure a one-way row-level user sync job."""

    id: str | None = None
    name: str = ""
    source: str = "local"
    targets: list[str] = Field(default_factory=list)
    users: list[str] = Field(default_factory=list)
    interval_seconds: int = 60
    enabled: bool = False


def init(monitor) -> None:
    """Inject the VPS monitor so this router can reuse its AsyncSSHPool."""

    global _monitor
    _monitor = monitor
    _load_sync_jobs()
    _ensure_sync_scheduler()


def _track_background_task(coroutine: Any, *, name: str) -> asyncio.Task:
    """Create and retain one API-owned task until it finishes."""
    task = asyncio.create_task(coroutine, name=name)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return task


async def shutdown() -> None:
    """Cancel and await all DB Tools scheduler and operation tasks."""
    global _sync_scheduler_task
    tasks = set(_background_tasks)
    if _sync_scheduler_task is not None and not _sync_scheduler_task.done():
        tasks.add(_sync_scheduler_task)
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    for operation in _operations.values():
        if operation.status == "running":
            operation.fail("Interrupted by API shutdown")
    _background_tasks.clear()
    with _SYNC_STATE_LOCK:
        _sync_job_locks.clear()
    _sync_scheduler_task = None
    _log(SERVICE, f"DB Tools shutdown completed; stopped {len(tasks)} background task(s)", level="INFO")


def restart_block_reason() -> str:
    """Describe API-owned DB operations that must finish before restart."""
    from backend.database.database_lock import DatabaseBusyError, recovery_record

    try:
        if recovery_record(Path(PBGDIR)):
            return "DB Tools recovery pending; recover the local target before restarting"
    except DatabaseBusyError as exc:
        return str(exc)
    if any((Path(PBGDIR) / "data" / "locks").glob("db-tools-remote-*.json")):
        return "Remote DB Tools outcome unresolved; recover the affected target before restarting"
    running = [operation.kind for operation in _operations.values() if operation.status == "running"]
    if not running:
        return ""
    labels = ", ".join(sorted(set(running)))
    return f"DB Tools operation(s) still running: {labels}"


def _operation_total(kind: str, item_count: int = 0, *, replace: bool = False, remote_target: bool = False) -> int:
    """Return the number of concrete progress steps for an operation type."""

    db_install_steps = 2 + 1 + 2 + 1
    if kind == "cleanup":
        return 2 + len(TABLE_SPECS)
    if kind == "copy-users":
        replace_steps = len(TABLE_SPECS) if replace else 0
        upload_steps = 2 if remote_target else 0
        return 2 + upload_steps + 2 + replace_steps + len(TABLE_SPECS)
    if kind == "copy-database":
        return 2 + db_install_steps
    if kind == "copy-dashboards":
        return 1 + max(item_count, 1)
    if kind == "restore-backups":
        return 2 + db_install_steps + max(item_count, 1)
    if kind == "sync-job":
        return 2 + item_count
    return 1


def _start_operation(kind: str, total: int, runner) -> OperationProgress:
    """Start an async operation and return its progress object."""

    _cleanup_operations()
    operation = OperationProgress(id=uuid.uuid4().hex, kind=kind, total=max(int(total), 1))
    _operations[operation.id] = operation

    async def _run() -> None:
        try:
            result = await runner(operation)
            operation.finish(result)
        except asyncio.CancelledError:
            operation.fail("Interrupted by API shutdown")
            raise
        except HTTPException as exc:
            operation.fail(str(exc.detail))
            _log(SERVICE, f"operation {operation.kind} failed: {exc.detail}", level="WARNING")
        except Exception as exc:
            operation.fail(str(exc))
            _log(SERVICE, f"operation {operation.kind} failed: {exc}", level="ERROR", meta={"traceback": traceback.format_exc()})

    _track_background_task(_run(), name=f"db-tools-{kind}-{operation.id[:8]}")
    return operation


def _cleanup_operations() -> None:
    """Keep only recent operation records in memory."""

    if len(_operations) <= 50:
        return
    removable = sorted(_operations.values(), key=lambda item: item.updated_at)[: len(_operations) - 50]
    for item in removable:
        if item.status != "running":
            _operations.pop(item.id, None)


def _data_dir() -> Path:
    return Path(PBGDIR) / "data"


def _backup_dir() -> Path:
    return _data_dir() / "backup" / "db-tools"


def _backup_remote_dir(target: str) -> str:
    return _remote_path(target, "data", "backup", "db-tools")


def _sync_dir() -> Path:
    return _data_dir() / "db_sync"


def _sync_jobs_file() -> Path:
    return _sync_dir() / "jobs.json"


def _sync_job_log_slug(name: str) -> str:
    value = str(name or "").strip()
    chars: list[str] = []
    last_was_separator = False
    for char in value:
        if char.isascii() and (char.isalnum() or char in {"_", "-"}):
            chars.append(char)
            last_was_separator = False
        else:
            if not last_was_separator:
                chars.append("_")
            last_was_separator = True
    slug = "".join(chars).strip("_-")[:80]
    return slug or "sync-job"


def _sync_job_log_relative(job_id: str, job_name: str | None = None) -> str:
    job = _sync_jobs.get(str(job_id), {})
    name = str(job_name or job.get("name") or "sync-job")
    return f"jobs/db-tools-sync-{_sync_job_log_slug(name)}.log"


def _sync_job_log_path(job_id: str, job_name: str | None = None) -> Path:
    return _data_dir() / "logs" / _sync_job_log_relative(job_id, job_name)


def _monitor_snapshot_file() -> Path:
    return _data_dir() / "state" / "vps_monitor" / "snapshot.json"


def _timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")


def _clean_users(users: list[str]) -> list[str]:
    result: list[str] = []
    for user in users or []:
        value = str(user or "").strip()
        if not value or value in result:
            continue
        if "/" in value or "\\" in value or "\x00" in value or value in {".", ".."}:
            raise HTTPException(status_code=400, detail=f"Invalid user name: {value}")
        result.append(value)
    return result


def _validate_item_name(name: str, kind: str) -> str:
    value = str(name or "").strip()
    if not value or "/" in value or "\\" in value or "\x00" in value or value in {".", ".."}:
        raise HTTPException(status_code=400, detail=f"Invalid {kind} name: {value}")
    return value


def _validate_backup_name(name: str) -> str:
    """Validate a DB tools backup filename and return it unchanged."""

    value = str(name or "").strip()
    if not value or "/" in value or "\\" in value or "\x00" in value or value in {".", ".."}:
        raise HTTPException(status_code=400, detail=f"Invalid backup name: {value}")
    if not any(value.endswith(db_name) for db_name in DB_FILE_NAMES):
        raise HTTPException(status_code=400, detail=f"Unsupported backup file: {value}")
    return value


def _backup_db_name(filename: str) -> str:
    for db_name in DB_FILE_NAMES:
        if filename.endswith(db_name):
            return db_name
    raise HTTPException(status_code=400, detail=f"Unsupported backup file: {filename}")


def _backup_label(filename: str, db_name: str) -> str:
    stem = filename[: -len(db_name)].rstrip("-")
    if stem.startswith("db-tools-"):
        parts = stem.split("-", 3)
        if len(parts) == 4:
            return parts[3]
    return stem


def _target_id(value: str) -> str:
    target = str(value or "local").strip()
    return "local" if target in {"", "local", "master"} else target


def _monitor_host_meta() -> dict[str, Any]:
    meta = getattr(getattr(_monitor, "store", None), "host_meta", {}) if _monitor is not None else {}
    if isinstance(meta, dict) and meta:
        return meta
    path = _monitor_snapshot_file()
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        _log(SERVICE, f"failed to read VPS monitor snapshot: {exc}", level="WARNING")
        return {}
    snapshot_meta = data.get("host_meta") if isinstance(data, dict) else {}
    return snapshot_meta if isinstance(snapshot_meta, dict) else {}


def _clean_targets(targets: list[str]) -> list[str]:
    result: list[str] = []
    for item in targets or []:
        target = _target_id(item)
        if target not in result:
            result.append(target)
    if not result:
        raise HTTPException(status_code=422, detail="Select at least one target")
    return result


def _pool():
    if _monitor is None or not getattr(_monitor, "pool", None):
        raise HTTPException(status_code=503, detail="VPS monitor SSH pool is not ready")
    return _monitor.pool


def _local_db_path(db_name: str) -> Path:
    return _data_dir() / db_name


def _sqlite_backup_file(src: Path, dst: Path, *, timeout: float = 30.0) -> None:
    """Publish a NEW coherent snapshot with an overall, busy-inclusive deadline.

    Callers supply trusted local DB paths and existing private staging/backup
    directories. Never unlink an earlier destination, even on a naming collision.
    """
    from backend.core.sqlite_backup import backup_sqlite_database

    backup_sqlite_database(src, dst, timeout=timeout)


async def _run_backup_worker(function, *args):
    """Keep the bounded worker owned until it closes files, including cancellation.

    The calling DBTools operation is registered in _background_tasks. Shield its
    worker and drain it before releasing leases or deleting its staging directory.
    """
    worker = asyncio.create_task(asyncio.to_thread(function, *args))
    cancelled = False
    while not worker.done():
        try:
            await asyncio.shield(worker)
        except asyncio.CancelledError:
            cancelled = True
        except Exception:
            break
    if cancelled:
        if not worker.cancelled():
            error = worker.exception()
            if error is not None:
                _log(SERVICE, f"Backup worker failed during cancellation: {type(error).__name__}", level="WARNING")
        raise asyncio.CancelledError
    return worker.result()


def _remove_sqlite_sidecars(db_path: Path) -> None:
    """Remove WAL/SHM files that belong to a replaced SQLite database."""

    for suffix in ("-wal", "-shm"):
        try:
            Path(str(db_path) + suffix).unlink(missing_ok=True)
        except Exception as exc:
            _log(SERVICE, f"failed to remove SQLite sidecar {db_path}{suffix}: {exc}", level="WARNING")


def _remote_pbgui_dir(target: str) -> str:
    entry = _pool().get_connection(target)
    if not entry:
        raise HTTPException(status_code=404, detail=f"Unknown master target: {target}")
    return str((getattr(entry, "data", {}) or {}).get("remote_pbgui_dir") or getattr(entry.config, "remote_pbgui_dir", None) or "software/pbgui").strip().rstrip("/") or "software/pbgui"


def _remote_path(target: str, *parts: str) -> str:
    return remote_path_join(_remote_pbgui_dir(target), *parts)


def _remote_sqlite_backup_command(src: str, dst: str, *, timeout: float = 30.0) -> str:
    """Publish a bounded remote snapshot without clobbering any destination entry.

    Keep this helper stdlib-only: staging also runs against remote installations
    that have not yet received the local SQLite helper module.
    """
    script = r"""
import math, os, pathlib, signal, sqlite3, sys, tempfile, time
from contextlib import closing

def cancelled(signum, frame):
    for pending in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(pending, signal.SIG_IGN)
    raise InterruptedError('SQLite backup cancelled')

for signum in (signal.SIGTERM, signal.SIGHUP):
    signal.signal(signum, cancelled)

source, destination = map(pathlib.Path, sys.argv[1:3])
budget = float(sys.argv[3])
if not math.isfinite(budget) or budget <= 0:
    raise ValueError('Invalid backup timeout')
deadline = time.monotonic() + budget

def progress(status=sqlite3.SQLITE_OK, remaining=0, total=0):
    if status != sqlite3.SQLITE_DONE and time.monotonic() >= deadline:
        raise TimeoutError('SQLite backup deadline exceeded')

destination.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
parent_fd = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
try:
    os.fchmod(parent_fd, 0o700)
    # Pin the publication directory; never open or unlink the final destination.
    with tempfile.TemporaryDirectory(prefix='.sqlite-backup-', dir=f'/proc/self/fd/{parent_fd}') as temporary:
        staged = pathlib.Path(temporary) / 'snapshot.db'
        fd = os.open(staged, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)
        progress()
        with closing(sqlite3.connect(source.absolute().as_uri() + '?mode=ro', uri=True, timeout=0.01)) as live:
            with closing(sqlite3.connect(staged, timeout=0.01)) as snapshot:
                live.backup(snapshot, pages=256, sleep=0.01, progress=progress)
        with staged.open('rb') as completed:
            os.fsync(completed.fileno())
        # Existing files and symlinks both cause FileExistsError, atomically.
        os.link(staged, destination.name, dst_dir_fd=parent_fd, follow_symlinks=False)
        os.fsync(parent_fd)
finally:
    os.close(parent_fd)
""".strip()
    return f"python3 -c {shlex.quote(script)} {shlex.quote(src)} {shlex.quote(dst)} {shlex.quote(str(timeout))}"


def _target_db_paths_local() -> dict[str, Path]:
    return {db_name: _local_db_path(db_name) for db_name in DB_FILE_NAMES}


async def _backup_target_dbs(target: str, label: str, operation: OperationProgress | None = None) -> list[str]:
    """Create WAL-safe backups for both target DB files without replacing them."""

    backups: list[str] = []
    for db_name in DB_FILE_NAMES:
        if operation:
            operation.set_current(f"Back up {db_name} on {target}")
        if target == "local":
            backups.append(await _run_backup_worker(_backup_local_file, _local_db_path(db_name), label))
        else:
            backups.append(await _backup_remote_file(target, _remote_path(target, "data", db_name), label))
        if operation:
            operation.advance(f"Backed up {db_name} on {target}", {"target": target, "db": db_name})
    return [item for item in backups if item]


async def _run_remote_python(target: str, script: str, args: list[str], timeout: int = 60, *, retry: bool = True) -> dict[str, Any]:
    """Run a small Python helper on a remote target and parse its JSON stdout."""

    pbgui_dir = _remote_pbgui_dir(target)
    if script in {_REMOTE_SYNC_APPLY_SCRIPT, _REMOTE_DELETE_SCRIPT, _REMOTE_COPY_SCRIPT}:
        script = (
            "from pathlib import Path\n"
            "if not Path('database_lock.py').is_file() or Path('backend/database/database_lock.py').is_file():\n"
            "    from backend.database.database_lock import acquire_database_lock\n"
            "else:\n"
            "    from database_lock import acquire_database_lock\n"
            "with acquire_database_lock(Path.cwd()):\n"
            f"    exec({script!r})\n"
        )
    command = (
        f"cd -- {shlex.quote(pbgui_dir)} || exit 1; "
        "if [ -x ../venv_pbgui/bin/python ]; then py=../venv_pbgui/bin/python; "
        "elif [ -x ../venv_pbgui312/bin/python ]; then py=../venv_pbgui312/bin/python; "
        "elif [ -x .venv/bin/python ]; then py=.venv/bin/python; "
        "else py=python3; fi; "
        f'"$py" -c {shlex.quote(script)} '
        + " ".join(shlex.quote(str(arg)) for arg in args)
    )
    options = {} if retry else {"retry": False}
    result = await _pool().run(target, command, timeout=timeout, **options)
    if not result or result.returncode != 0:
        detail = str(getattr(result, "stderr", "") or getattr(result, "stdout", "") or "remote command failed").strip()
        raise HTTPException(status_code=500, detail=detail or "Remote DB operation failed")
    try:
        return json.loads(str(result.stdout or "").strip().splitlines()[-1])
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Invalid remote DB response: {exc}") from exc


_REMOTE_DELETE_SCRIPT = r"""
import json, sqlite3, sys
db_path, table, user_col, ts_col, cutoff_raw, users_raw = sys.argv[1:7]
users = json.loads(users_raw)
cutoff = None if cutoff_raw == '' else int(cutoff_raw)
conn = sqlite3.connect(db_path, timeout=30)
try:
    conn.execute('PRAGMA busy_timeout=30000')
    exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    if not exists:
        print(json.dumps({'deleted': 0, 'missing': True}))
        sys.exit(0)
    placeholders = ','.join('?' for _ in users)
    params = list(users)
    sql = f'DELETE FROM "{table}" WHERE "{user_col}" IN ({placeholders})'
    if cutoff is not None and ts_col:
        sql += f' AND "{ts_col}" <= ?'
        params.append(cutoff)
    cur = conn.execute(sql, params)
    conn.commit()
    print(json.dumps({'deleted': int(cur.rowcount if cur.rowcount is not None else 0)}))
finally:
    conn.close()
""".strip()


_REMOTE_COPY_SCRIPT = r"""
import json, sqlite3, sys
dst_db, src_db, table, user_col, mode, key_cols_raw, users_raw = sys.argv[1:8]
users = json.loads(users_raw)
key_cols = json.loads(key_cols_raw)
conn = sqlite3.connect(dst_db, timeout=30)
try:
    conn.execute('PRAGMA busy_timeout=30000')
    conn.execute('ATTACH DATABASE ? AS srcdb', (src_db,))
    dst_exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    src_exists = conn.execute("SELECT 1 FROM srcdb.sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    if not dst_exists or not src_exists:
        print(json.dumps({'source': 0, 'inserted': 0, 'skipped': 0}))
        sys.exit(0)
    src_cols = [str(row[1]) for row in conn.execute(f'PRAGMA srcdb.table_info("{table}")')]
    dst_cols = [str(row[1]) for row in conn.execute(f'PRAGMA table_info("{table}")')]
    cols = [col for col in src_cols if col != 'id' and col in dst_cols]
    if user_col not in cols:
        print(json.dumps({'source': 0, 'inserted': 0, 'skipped': 0}))
        sys.exit(0)
    placeholders = ','.join('?' for _ in users)
    col_expr = ', '.join(f'"{col}"' for col in cols)
    rows = conn.execute(f'SELECT {col_expr} FROM srcdb."{table}" WHERE "{user_col}" IN ({placeholders})', users).fetchall()
    key_cols = [col for col in key_cols if col in cols and col in dst_cols]
    if mode == 'add_missing' and not key_cols:
        key_cols = cols
    insert_sql = f'INSERT OR IGNORE INTO "{table}" ({col_expr}) VALUES ({", ".join("?" for _ in cols)})'
    inserted = 0
    skipped = 0
    for row in rows:
        values = dict(zip(cols, row))
        if mode == 'add_missing':
            where = ' AND '.join(f'"{col}" IS ?' for col in key_cols)
            found = conn.execute(f'SELECT 1 FROM "{table}" WHERE {where} LIMIT 1', [values.get(col) for col in key_cols]).fetchone()
            if found:
                skipped += 1
                continue
        cur = conn.execute(insert_sql, [values.get(col) for col in cols])
        if cur.rowcount and cur.rowcount > 0:
            inserted += 1
        else:
            skipped += 1
    conn.commit()
    print(json.dumps({'source': len(rows), 'inserted': inserted, 'skipped': skipped}))
finally:
    conn.close()
""".strip()


_REMOTE_LIST_USERS_SCRIPT = r"""
import json, pathlib, sqlite3, sys
specs = json.loads(sys.argv[1])
users = {}
for spec in specs:
    db_path = pathlib.Path('data') / spec['db_name']
    if not db_path.exists():
        continue
    conn = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True, timeout=30)
    try:
        conn.execute('PRAGMA busy_timeout=30000')
        table = spec['table']
        user_col = spec['user_col']
        exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
        if not exists:
            continue
        table_key = f"{spec['db_name']}:{table}"
        for user, count in conn.execute(f'SELECT "{user_col}", COUNT(*) FROM "{table}" WHERE "{user_col}" IS NOT NULL AND "{user_col}" != \'\' GROUP BY "{user_col}"'):
            name = str(user)
            entry = users.setdefault(name, {'user': name, 'total': 0, 'tables': {}})
            value = int(count or 0)
            entry['tables'][table_key] = value
            entry['total'] += value
    finally:
        conn.close()
print(json.dumps({'users': sorted(users.values(), key=lambda item: item['user'].lower())}))
""".strip()


_REMOTE_COUNT_USERS_SCRIPT = r"""
import json, pathlib, sqlite3, sys
specs = json.loads(sys.argv[1])
users = json.loads(sys.argv[2])
cutoff_raw = sys.argv[3]
cutoff = None if cutoff_raw == '' else int(cutoff_raw)
tables = {}
total = 0
if users:
    placeholders = ','.join('?' for _ in users)
    for spec in specs:
        db_path = pathlib.Path('data') / spec['db_name']
        table_key = f"{spec['db_name']}:{spec['table']}"
        if not db_path.exists():
            tables[table_key] = 0
            continue
        conn = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True, timeout=30)
        try:
            conn.execute('PRAGMA busy_timeout=30000')
            table = spec['table']
            user_col = spec['user_col']
            ts_col = spec.get('timestamp_col') or ''
            exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            if not exists:
                tables[table_key] = 0
                continue
            params = list(users)
            sql = f'SELECT COUNT(*) FROM "{table}" WHERE "{user_col}" IN ({placeholders})'
            if cutoff is not None and ts_col:
                sql += f' AND "{ts_col}" <= ?'
                params.append(cutoff)
            row = conn.execute(sql, params).fetchone()
            count = int(row[0] if row else 0)
            tables[table_key] = count
            total += count
        finally:
            conn.close()
print(json.dumps({'total': total, 'tables': tables}))
""".strip()


_REMOTE_SYNC_FETCH_SCRIPT = r"""
import json, pathlib, sqlite3, sys
db_name, table, user_col, timestamp_col, mode, users_raw, cutoffs_raw = sys.argv[1:8]
users = json.loads(users_raw)
cutoffs = json.loads(cutoffs_raw or '{}')
db_path = pathlib.Path('data') / db_name
if not users or not db_path.exists():
    print(json.dumps({'columns': [], 'rows': []}))
    sys.exit(0)
conn = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True, timeout=30)
try:
    conn.execute('PRAGMA busy_timeout=30000')
    exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    if not exists:
        print(json.dumps({'columns': [], 'rows': []}))
        sys.exit(0)
    columns = [str(row[1]) for row in conn.execute(f'PRAGMA table_info("{table}")') if str(row[1]) != 'id']
    if user_col not in columns:
        print(json.dumps({'columns': [], 'rows': []}))
        sys.exit(0)
    col_expr = ', '.join(f'"{col}"' for col in columns)
    rows = []
    if mode == 'append' and timestamp_col:
        order_cols = [timestamp_col]
        for key in ('uniqueid', 'exchange', 'trade_id'):
            if key in columns and key not in order_cols:
                order_cols.append(key)
        order_expr = ', '.join(f'"{col}"' for col in order_cols)
        for user in users:
            cutoff = int(cutoffs.get(str(user), 0) or 0)
            sql = f'SELECT {col_expr} FROM "{table}" WHERE "{user_col}" = ? AND "{timestamp_col}" >= ? ORDER BY {order_expr}'
            rows.extend([list(row) for row in conn.execute(sql, (user, cutoff))])
    else:
        placeholders = ','.join('?' for _ in users)
        sql = f'SELECT {col_expr} FROM "{table}" WHERE "{user_col}" IN ({placeholders}) ORDER BY "{user_col}"'
        rows = [list(row) for row in conn.execute(sql, users)]
    print(json.dumps({'columns': columns, 'rows': rows}))
finally:
    conn.close()
""".strip()


_REMOTE_SYNC_APPLY_SCRIPT = (
    f"snapshot_schema = {balance_snapshots.SCHEMA!r}\ncapture = {balance_snapshots.CAPTURE!r}\n"
    + r"""
import json, pathlib, sqlite3, sys
db_name, table, user_col, mode, users_raw, payload_path = sys.argv[1:7]
users = json.loads(users_raw)
payload = json.loads(pathlib.Path(payload_path).read_text(encoding='utf-8'))
source_columns = [str(col) for col in payload.get('columns') or []]
source_rows = payload.get('rows') or []
db_path = pathlib.Path('data') / db_name
conn = sqlite3.connect(db_path, timeout=30)
try:
    conn.execute('PRAGMA busy_timeout=30000')
    exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    if not exists:
        print(json.dumps({'fetched': len(source_rows), 'inserted': 0, 'skipped': len(source_rows), 'deleted': 0}))
        sys.exit(0)
    target_columns = [str(row[1]) for row in conn.execute(f'PRAGMA table_info("{table}")') if str(row[1]) != 'id']
    columns = [col for col in source_columns if col in target_columns]
    if user_col not in columns:
        print(json.dumps({'fetched': len(source_rows), 'inserted': 0, 'skipped': len(source_rows), 'deleted': 0}))
        sys.exit(0)
    deleted = 0
    if db_name == 'pbgui.db' and table == 'balances' and mode == 'state':
        if not {'user','timestamp','balance'}.issubset(columns):
            raise ValueError('Balance sync payload is missing required columns')
        conn.execute('BEGIN IMMEDIATE')
        conn.execute(snapshot_schema)
        selected = set(users)
        seen = set()
        inserted = 0
        for user in selected:
            conn.execute(capture, (user,))
        for row in source_rows:
            values = dict(zip(source_columns, row))
            user = values['user']
            if user not in selected:
                continue
            seen.add(user)
            stamp = values['timestamp']
            if conn.execute('SELECT 1 FROM balances WHERE user=? AND timestamp>=?', (user, stamp)).fetchone():
                continue
            args = (stamp, values['balance'], user)
            if not conn.execute('UPDATE balances SET timestamp=?,balance=? WHERE user=?', args).rowcount:
                conn.execute('INSERT INTO balances(timestamp,balance,user) VALUES(?,?,?)', args)
            conn.execute(capture, (user,))
            inserted += 1
        for user in selected - seen:
            deleted += conn.execute('DELETE FROM balances WHERE user=?', (user,)).rowcount
        conn.commit()
        print(json.dumps(dict(fetched=len(source_rows), inserted=inserted,
                              skipped=len(source_rows)-inserted, deleted=deleted)))
        sys.exit(0)
    if mode == 'state' and users:
        placeholders = ','.join('?' for _ in users)
        cur = conn.execute(f'DELETE FROM "{table}" WHERE "{user_col}" IN ({placeholders})', users)
        deleted = int(cur.rowcount if cur.rowcount is not None else 0)
    quoted_cols = ', '.join('"' + col + '"' for col in columns)
    insert_sql = f'INSERT OR IGNORE INTO "{table}" ({quoted_cols}) VALUES ({", ".join("?" for _ in columns)})'
    inserted = 0
    skipped = 0
    for row in source_rows:
        values = dict(zip(source_columns, row))
        cur = conn.execute(insert_sql, [values.get(col) for col in columns])
        if cur.rowcount and cur.rowcount > 0:
            inserted += 1
        else:
            skipped += 1
    conn.commit()
    print(json.dumps({'fetched': len(source_rows), 'inserted': inserted, 'skipped': skipped, 'deleted': deleted}))
finally:
    conn.close()
""".strip()
)


_REMOTE_SYNC_STATS_SCRIPT = r"""
import json, pathlib, sqlite3, sys
specs = json.loads(sys.argv[1])
users = json.loads(sys.argv[2])
tables = {}
if users:
    placeholders = ','.join('?' for _ in users)
    for spec in specs:
        db_path = pathlib.Path('data') / spec['db_name']
        table_key = f"{spec['db_name']}:{spec['table']}"
        entry = {'count': 0, 'max_timestamp': 0, 'users': {}}
        if not db_path.exists():
            tables[table_key] = entry
            continue
        conn = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True, timeout=30)
        try:
            conn.execute('PRAGMA busy_timeout=30000')
            table = spec['table']
            user_col = spec['user_col']
            ts_col = spec.get('timestamp_col') or ''
            exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            if not exists:
                tables[table_key] = entry
                continue
            row = conn.execute(f'SELECT COUNT(*) FROM "{table}" WHERE "{user_col}" IN ({placeholders})', users).fetchone()
            entry['count'] = int(row[0] if row else 0)
            if ts_col:
                row = conn.execute(f'SELECT MAX("{ts_col}") FROM "{table}" WHERE "{user_col}" IN ({placeholders})', users).fetchone()
                entry['max_timestamp'] = int(row[0] if row and row[0] is not None else 0)
                for user, count, max_ts in conn.execute(
                    f'SELECT "{user_col}", COUNT(*), MAX("{ts_col}") FROM "{table}" WHERE "{user_col}" IN ({placeholders}) GROUP BY "{user_col}"',
                    users,
                ):
                    entry['users'][str(user)] = {'count': int(count or 0), 'max_timestamp': int(max_ts or 0)}
            else:
                for user, count in conn.execute(
                    f'SELECT "{user_col}", COUNT(*) FROM "{table}" WHERE "{user_col}" IN ({placeholders}) GROUP BY "{user_col}"',
                    users,
                ):
                    entry['users'][str(user)] = {'count': int(count or 0), 'max_timestamp': 0}
            tables[table_key] = entry
        finally:
            conn.close()
print(json.dumps({'tables': tables}))
""".strip()


async def _read_remote_text(target: str, remote_path: str) -> str:
    data = await _pool().read_remote_file(target, remote_path)
    if data is None:
        return ""
    return data.decode("utf-8", errors="replace")


async def _probe_remote_master(target: str) -> dict[str, Any] | None:
    pbgui_dir = _remote_pbgui_dir(target)
    script = """
import configparser, json
from pathlib import Path
cfg = configparser.ConfigParser()
path = Path('pbgui.ini')
if path.exists():
    cfg.read(path)
print(json.dumps({
    'pbname': cfg.get('main', 'pbname', fallback=''),
    'role': cfg.get('main', 'role', fallback=''),
}))
""".strip()
    cmd = f"cd {shlex.quote(pbgui_dir)} && python3 - <<'PY'\n{script}\nPY"
    result = await _pool().run(target, cmd, timeout=12)
    if not result or result.returncode != 0:
        return None
    try:
        data = json.loads(str(result.stdout or "").strip().splitlines()[-1])
    except Exception:
        return None
    role = str(data.get("role") or "").strip().lower()
    if role != "master":
        return None
    return {
        "id": target,
        "label": str(data.get("pbname") or target),
        "kind": "remote",
        "role": role,
        "connected": target in _pool().connected_hosts(),
        "remote_pbgui_dir": pbgui_dir,
    }


async def _known_targets() -> list[dict[str, Any]]:
    try:
        snapshot = pbgui_purefunc.load_ini_snapshot()
        local_name = snapshot.get("main", "pbname") if snapshot.has_option("main", "pbname") else "local"
        local_name = str(local_name).strip() or "local"
    except Exception:
        local_name = "local"
    targets = [{"id": "local", "label": local_name, "kind": "local", "role": "master", "connected": True}]
    if _monitor is None or not getattr(_monitor, "pool", None):
        return targets
    host_meta = _monitor_host_meta()
    connected = set(_pool().connected_hosts())
    for hostname in _pool().hostnames():
        meta = host_meta.get(hostname) if isinstance(host_meta, dict) else {}
        role = str((meta or {}).get("role") or "").strip().lower()
        if role != "master":
            continue
        entry = _pool().get_connection(hostname)
        remote_dir = "software/pbgui"
        if entry:
            remote_dir = str(
                (getattr(entry, "data", {}) or {}).get("remote_pbgui_dir")
                or getattr(entry.config, "remote_pbgui_dir", None)
                or "software/pbgui"
            ).strip().rstrip("/") or "software/pbgui"
        targets.append(
            {
                "id": hostname,
                "label": str((meta or {}).get("pbname") or hostname),
                "kind": "remote",
                "role": role,
                "connected": hostname in connected,
                "remote_pbgui_dir": remote_dir,
            }
        )
    return targets


async def _assert_known_target(target: str) -> None:
    if target == "local":
        return
    if _monitor is None or not getattr(_monitor, "pool", None):
        raise HTTPException(status_code=503, detail="VPS monitor SSH pool is not ready")
    entry = _pool().get_connection(target)
    if not entry:
        raise HTTPException(status_code=400, detail=f"Target is not a known VPS host: {target}")
    host_meta = _monitor_host_meta()
    meta = host_meta.get(target) if isinstance(host_meta, dict) else {}
    role = str((meta or {}).get("role") or "").strip().lower()
    if role and role != "master":
        raise HTTPException(status_code=400, detail=f"Target is not a known master: {target}")
    if target not in set(_pool().connected_hosts()):
        raise HTTPException(status_code=503, detail=f"Target master is not connected: {target}")
    if role == "master":
        return
    try:
        if await _probe_remote_master(target):
            return
    except Exception as exc:
        _log(SERVICE, f"Could not verify master role for '{target}': {type(exc).__name__}", level="WARNING")
    raise HTTPException(status_code=503, detail=f"Target master role could not be verified: {target}")


def _load_sync_jobs() -> None:
    """Load persisted sync jobs into memory."""

    with _SYNC_STATE_LOCK:
        _sync_jobs.clear()
        path = _sync_jobs_file()
        if not path.exists():
            return
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            _log(SERVICE, f"failed to load sync jobs: {exc}", level="WARNING")
            return
        for item in data if isinstance(data, list) else []:
            if not isinstance(item, dict):
                continue
            job_id = str(item.get("id") or "").strip()
            if job_id:
                if item.get("running") and not item.get("worker_job_id"):
                    item["running"] = False
                    item["last_error"] = "Interrupted before persistent worker migration"
                    item["next_run"] = datetime.now(timezone.utc).isoformat() if item.get("enabled") else ""
                _sync_jobs[job_id] = item


def _save_sync_jobs() -> None:
    """Persist sync jobs atomically."""

    with _SYNC_STATE_LOCK:
        path = _sync_jobs_file()
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(list(_sync_jobs.values()), indent=4), encoding="utf-8")
        os.replace(tmp, path)


def _sync_job_public(job: dict[str, Any]) -> dict[str, Any]:
    result = dict(job)
    job_id = str(result.get("id") or "").strip()
    if job_id:
        result["log_file"] = _sync_job_log_relative(job_id, str(result.get("name") or ""))
    return result


def _sync_log_list(value: Any) -> str:
    if isinstance(value, (list, tuple, set)):
        return ", ".join(str(item) for item in value) or "none"
    if value is None or value == "":
        return "none"
    return str(value)


def _sync_log_message(job_name: str, event: str, data: dict[str, Any]) -> str:
    name = job_name or "sync job"
    if event == "job_saved":
        enabled = "enabled" if data.get("enabled") else "disabled"
        return (
            f'Sync job "{name}" saved ({enabled}): source {data.get("source")}; '
            f'targets {_sync_log_list(data.get("targets"))}; users {_sync_log_list(data.get("users"))}.'
        )
    if event == "job_deleted":
        return f'Sync job "{name}" deleted.'
    if event == "run_start":
        run_type = "manual" if data.get("manual") else "scheduled"
        return (
            f'Sync job "{name}" started ({run_type}): source {data.get("source")} -> '
            f'{_sync_log_list(data.get("targets"))}; users {_sync_log_list(data.get("users"))}.'
        )
    if event == "safety_ok":
        return (
            f'Sync job "{name}" safety check passed: targets {_sync_log_list(data.get("targets"))}; '
            f'users {_sync_log_list(data.get("users"))}.'
        )
    if event == "target_start":
        return f'Sync job "{name}" started target {data.get("target")}.'
    if event == "target_done":
        verify = data.get("verify") if isinstance(data.get("verify"), dict) else {}
        verify_text = "verified" if verify.get("ok") else "verify mismatch"
        return (
            f'Sync job "{name}" finished target {data.get("target")}: '
            f'fetched {data.get("fetched", data.get("source_total", 0))}, inserted {data.get("inserted", 0)}, '
            f'already present {data.get("skipped", 0)}, state replaced {data.get("deleted", 0)}; '
            f'{verify_text}. No backup.'
        )
    if event == "run_success":
        return (
            f'Sync job "{name}" finished successfully: targets {_sync_log_list(data.get("targets"))}; '
            f'users {_sync_log_list(data.get("users"))}.'
        )
    if event == "run_error":
        return f'Sync job "{name}" failed: {data.get("error") or "unknown error"}.'
    details = "; ".join(f"{key}: {value}" for key, value in data.items() if value is not None)
    return f'Sync job "{name}" {event.replace("_", " ")}' + (f": {details}." if details else ".")


def _log_sync_job(job_id: str, event: str, **data: Any) -> None:
    """Write a sync job event through the standard logging system to its job log."""

    event_data = dict(data)
    job_name = str(
        event_data.pop("job_name", "")
        or event_data.pop("name", "")
        or _sync_jobs.get(job_id, {}).get("name")
        or "sync job"
    )
    level = "WARNING" if "error" in str(event).lower() else "INFO"
    log_path = _sync_job_log_path(job_id, job_name)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    _log(
        SERVICE,
        _sync_log_message(job_name, event, event_data),
        level=level,
        logfile=str(log_path),
    )


def _local_pbdata_active_users() -> dict[str, Any]:
    """Return PBData running state and configured writer users for the local master."""

    running = False
    try:
        pid_path = _data_dir() / "pid" / "pbdata.pid"
        pid = int(pid_path.read_text(encoding="utf-8").strip()) if pid_path.exists() else 0
        if pid > 0:
            cmdline_path = Path("/proc") / str(pid) / "cmdline"
            cmdline = cmdline_path.read_text(encoding="utf-8", errors="ignore") if cmdline_path.exists() else ""
            running = "PBData.py" in cmdline or "pbdata.py" in cmdline.lower()
    except Exception as exc:
        _log(SERVICE, f"local PBData active check failed: {exc}", level="WARNING")
    fetch_users: list[str] = []
    trades_users: list[str] = []
    try:
        import ast as _ast
        cfg = pbgui_purefunc.load_ini_snapshot().parser
        if cfg.has_option("pbdata", "fetch_users"):
            parsed = _ast.literal_eval(cfg.get("pbdata", "fetch_users"))
            fetch_users = [str(item) for item in parsed] if isinstance(parsed, list) else []
        if cfg.has_option("pbdata", "trades_users"):
            raw = str(cfg.get("pbdata", "trades_users") or "").strip()
            parsed = _ast.literal_eval(raw) if raw else []
            trades_users = [str(item) for item in parsed] if isinstance(parsed, list) else []
    except Exception as exc:
        _log(SERVICE, f"local PBData user config check failed: {exc}", level="WARNING")
    active = sorted(set(fetch_users + trades_users), key=str.lower) if running else []
    return {"running": running, "fetch_users": fetch_users, "trades_users": trades_users, "active_users": active}


_REMOTE_PBDATA_ACTIVE_SCRIPT = r"""
import ast, configparser, json, pathlib, subprocess
running = False
try:
    svc = subprocess.run(['systemctl', '--user', 'is-active', '--quiet', 'pbgui-pbdata.service'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    running = svc.returncode == 0
except Exception:
    running = False
pid_path = pathlib.Path('data/pid/pbdata.pid')
if not running and pid_path.exists():
    try:
        pid = int(pid_path.read_text().strip())
        cmdline_path = pathlib.Path('/proc') / str(pid) / 'cmdline'
        cmdline = cmdline_path.read_text(errors='ignore') if cmdline_path.exists() else ''
        running = 'PBData.py' in cmdline or 'pbdata.py' in cmdline.lower()
    except Exception:
        running = False
cfg = configparser.ConfigParser()
cfg.read('pbgui.ini')
def read_list(name):
    if not cfg.has_option('pbdata', name):
        return []
    raw = str(cfg.get('pbdata', name) or '').strip()
    if not raw:
        return []
    try:
        value = ast.literal_eval(raw)
        return [str(item) for item in value] if isinstance(value, list) else []
    except Exception:
        return []
fetch_users = read_list('fetch_users')
trades_users = read_list('trades_users')
active_users = sorted(set(fetch_users + trades_users), key=str.lower) if running else []
print(json.dumps({'running': running, 'fetch_users': fetch_users, 'trades_users': trades_users, 'active_users': active_users}))
"""


async def _pbdata_active_users(target: str) -> dict[str, Any]:
    target = _target_id(target)
    if target == "local":
        return _local_pbdata_active_users()
    await _assert_known_target(target)
    return await _run_remote_python(target, _REMOTE_PBDATA_ACTIVE_SCRIPT, [], timeout=30)


async def _assert_target_users_not_active(target: str, users: list[str]) -> None:
    status = await _pbdata_active_users(target)
    active = {str(item) for item in status.get("active_users") or []}
    blocked = sorted(active.intersection(users), key=str.lower)
    if blocked:
        raise HTTPException(
            status_code=409,
            detail=f"PBData is active for user(s) on target {target}: {', '.join(blocked)}",
        )


def _validate_sync_job_payload(payload: SyncJobRequest) -> dict[str, Any]:
    users = _clean_users(payload.users)
    if not users:
        raise HTTPException(status_code=422, detail="Select at least one user")
    source = _target_id(payload.source)
    targets = _clean_targets(payload.targets)
    if source in targets:
        raise HTTPException(status_code=400, detail="Source cannot also be a sync target")
    interval = max(30, int(payload.interval_seconds or 60))
    name = str(payload.name or "").strip() or f"{source} sync"
    job_id = str(payload.id or "").strip() or uuid.uuid4().hex
    now = datetime.now(timezone.utc).isoformat()
    with _SYNC_STATE_LOCK:
        existing = dict(_sync_jobs.get(job_id, {}))
    job = {
        "id": job_id,
        "name": name,
        "source": source,
        "targets": targets,
        "users": users,
        "interval_seconds": interval,
        "enabled": bool(payload.enabled),
        "created_at": existing.get("created_at") or now,
        "updated_at": now,
        "last_run": existing.get("last_run") or "",
        "last_ok": existing.get("last_ok") or "",
        "last_error": existing.get("last_error") or "",
        "last_result": existing.get("last_result") or None,
        "next_run": existing.get("next_run") or "",
        "running": bool(existing.get("running") or False),
    }
    return job


async def _validate_sync_job_safety(job: dict[str, Any]) -> None:
    await _assert_known_target(str(job.get("source") or "local"))
    for target in job.get("targets") or []:
        await _assert_known_target(str(target))
        await _assert_target_users_not_active(str(target), list(job.get("users") or []))
    _validate_sync_job_conflicts(job)


def _validate_sync_job_conflicts(job: dict[str, Any]) -> None:
    """Reject conflicting enabled jobs against the current in-memory state."""
    if not job.get("enabled"):
        return
    with _SYNC_STATE_LOCK:
        others = list(_sync_jobs.values())
    for other in others:
        if other.get("id") == job.get("id") or not other.get("enabled"):
            continue
        other_users = set(other.get("users") or [])
        shared_users = other_users.intersection(set(job.get("users") or []))
        if not shared_users:
            continue
        if str(other.get("source")) != str(job.get("source")):
            raise HTTPException(
                status_code=409,
                detail=f"User(s) already have another sync source: {', '.join(sorted(shared_users))}",
            )


def _next_sync_run_iso(interval_seconds: int) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=max(30, int(interval_seconds or 60)))).isoformat()


def _post_local_income_notification(user_name: str) -> None:
    """Notify the local API that synchronized income history changed."""

    port_value = pbgui_purefunc.load_ini("api_server", "port")
    port = int(port_value) if port_value and str(port_value).isdigit() else 8000
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/internal/notify/income",
        data=json.dumps({"user": user_name}).encode(),
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=2) as response:
        response.read(1)


async def _notify_local_income_users(users: list[str]) -> None:
    """Best-effort wake Profit Sweep for users with newly synchronized history."""

    for user_name in _clean_users(users):
        try:
            await asyncio.to_thread(_post_local_income_notification, user_name)
        except Exception as exc:
            _log(
                SERVICE,
                f"Profit Sweep income notification failed for {user_name}: {exc}",
                level="WARNING",
            )


async def _run_sync_job(
    job_id: str,
    *,
    manual: bool = False,
    operation: OperationProgress | None = None,
    job_override: dict[str, Any] | None = None,
    persist_state: bool = True,
) -> dict[str, Any]:
    job = job_override if job_override is not None else _sync_jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Sync job not found")
    if persist_state and job_id in _sync_job_locks:
        raise HTTPException(status_code=409, detail="Sync job is already running")
    if persist_state:
        _sync_job_locks.add(job_id)
        job["running"] = True
        job["last_run"] = datetime.now(timezone.utc).isoformat()
        job["updated_at"] = job["last_run"]
        _save_sync_jobs()
    try:
        users = _clean_users(list(job.get("users") or []))
        source = _target_id(str(job.get("source") or "local"))
        targets = _clean_targets(list(job.get("targets") or []))
        _log_sync_job(job_id, "run_start", manual=manual, source=source, targets=targets, users=users)
        if operation:
            operation.advance("Validated sync job", {"source": source, "targets": targets, "users": users})
        await _validate_sync_job_safety(job)
        _log_sync_job(job_id, "safety_ok", targets=targets, users=users)
        if operation:
            operation.advance("Safety check passed", {"targets": targets, "users": users})
        results: dict[str, Any] = {}
        with tempfile.TemporaryDirectory(prefix="pbgui-db-tools-sync-") as tmp:
            temp_dir = Path(tmp)
            for target in targets:
                _log_sync_job(job_id, "target_start", target=target)
                results[target] = await sync_user_rows_incremental(source, target, users, temp_dir, operation)
                target_result = results.get(target) or {}
                _log_sync_job(
                    job_id,
                    "target_done",
                    target=target,
                    source_total=target_result.get("source_total"),
                    fetched=target_result.get("fetched"),
                    inserted=target_result.get("inserted"),
                    skipped=target_result.get("skipped"),
                    deleted=target_result.get("deleted"),
                    verify=target_result.get("verify"),
                )
        verify_failed = [
            target
            for target, target_result in results.items()
            if not ((target_result.get("verify") or {}).get("ok"))
        ]
        result = {
            "ok": not verify_failed,
            "manual": manual,
            "source": source,
            "targets": targets,
            "users": users,
            "results": results,
            "verify_failed": verify_failed,
        }
        if not verify_failed:
            local_result = results.get("local") if isinstance(results.get("local"), dict) else {}
            changed_history_users = list(local_result.get("changed_history_users") or [])
            if changed_history_users:
                await _notify_local_income_users(changed_history_users)
        if not persist_state:
            return result
        now = datetime.now(timezone.utc).isoformat()
        if verify_failed:
            err = f"Sync verify failed for target(s): {', '.join(verify_failed)}"
            job.update({"last_error": err, "last_result": result, "next_run": _next_sync_run_iso(int(job.get("interval_seconds") or 60))})
            _log_sync_job(job_id, "run_error", error=err)
            _log(SERVICE, f"sync job {job.get('name')} failed verify: {err}", level="WARNING")
            return result
        job.update({"last_ok": now, "last_error": "", "last_result": result, "next_run": _next_sync_run_iso(int(job.get("interval_seconds") or 60))})
        _log_sync_job(job_id, "run_success", targets=targets, users=users)
        _log(SERVICE, f"sync job {job.get('name')} source={source} targets={targets} users={users}", level="INFO")
        return result
    except Exception as exc:
        if not persist_state:
            raise
        err = str(exc.detail) if isinstance(exc, HTTPException) else str(exc)
        job.update({"last_error": err, "next_run": _next_sync_run_iso(int(job.get("interval_seconds") or 60))})
        _log_sync_job(job_id, "run_error", error=err)
        _log(SERVICE, f"sync job {job.get('name')} failed: {err}", level="WARNING")
        if manual:
            raise
        return {"ok": False, "error": err}
    finally:
        if persist_state:
            job["running"] = False
            job["updated_at"] = datetime.now(timezone.utc).isoformat()
            _sync_job_locks.discard(job_id)
            _save_sync_jobs()


async def run_sync_job_snapshot(job: dict[str, Any], operation: Any = None) -> dict[str, Any]:
    """Execute an immutable sync-job snapshot inside a persistent worker."""
    job_id = str(job.get("id") or "").strip()
    if not job_id:
        raise ValueError("Sync job ID is missing")
    from backend.database.database_lock import acquire_database_lock

    touches_local = job.get("source") == "local" or "local" in (job.get("targets") or [])
    # Keep incremental cutoffs, all table writes, and scan metadata on the same
    # side of a restore, including work done by detached worker processes.
    with acquire_database_lock(Path(PBGDIR)) if touches_local else nullcontext():
        return await _run_sync_job(
            job_id,
            manual=bool(job.get("manual")),
            operation=operation,
            job_override=dict(job),
            persist_state=False,
        )


def _task_jobs_by_id() -> dict[str, dict[str, Any]]:
    tasks = {
        str(item.get("id") or ""): item
        for item in list_jobs(states=["pending", "running"], limit=0)
        if str(item.get("type") or "") == "db_sync"
    }
    known_ids = {
        str(job.get("worker_job_id") or "").strip()
        for job in _sync_jobs.values()
        if str(job.get("worker_job_id") or "").strip()
    }
    for job_id in known_ids - tasks.keys():
        for state in ("done", "failed"):
            path = get_task_state_dir(state) / f"{job_id}.json"
            if not path.is_file():
                continue
            try:
                item = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError, TypeError):
                continue
            if isinstance(item, dict) and str(item.get("type") or "") == "db_sync":
                item["_path"] = str(path)
                tasks[job_id] = item
            break
    return tasks


def _start_db_sync_worker(job_path: str) -> None:
    """Launch one detached DB Sync worker that survives FastAPI restarts."""
    subprocess.Popen(
        [sys.executable, str(Path(PBGDIR) / "backend/services/task_worker.py"), "--run-job", str(job_path)],
        cwd=str(PBGDIR),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        start_new_session=True,
    )


def _recover_db_sync_task(task: dict[str, Any]) -> None:
    """Restart a persisted DB Sync whose one-shot worker died unexpectedly."""
    from backend.services.task_queue import _task_queue_lock

    with _task_queue_lock():
        task = _task_jobs_by_id().get(str(task.get("id") or ""), {})
        if str(task.get("status") or "") not in {"running", "pending"}:
            return
        worker_pid = int(task.get("worker_pid") or 0)
        if worker_pid > 0 and is_pid_running(worker_pid):
            return
        started = int(task.get("run_started_ts") or task.get("created_ts") or 0)
        if int(datetime.now(timezone.utc).timestamp()) - started < 10:
            return
        job_id = str(task.get("id") or "")
        if task.get("status") == "running":
            if not force_fail_job(job_id, error="DB Sync worker interrupted") or not retry_failed_job(job_id):
                return
        from backend.services.task_worker import start_pending_job

        try:
            started_ok, message = start_pending_job(job_id)
        except Exception as exc:
            started_ok, message = False, str(exc)
        if not started_ok:
            force_fail_job(job_id, error=f"Failed to restart DB Sync: {message}")
            _log(SERVICE, f"failed to recover DB Sync worker {job_id}: {message}", level="WARNING")


def _task_job_operation(item: dict[str, Any]) -> dict[str, Any]:
    progress = item.get("progress") if isinstance(item.get("progress"), dict) else {}
    state = str(item.get("status") or "pending")
    status = "done" if state == "done" else "error" if state == "failed" else "running"
    total = max(1, int(progress.get("total") or 1))
    completed = min(total, int(progress.get("completed") or 0))
    return {
        "id": str(item.get("id") or ""),
        "kind": "sync-job",
        "status": status,
        "completed": completed,
        "total": total,
        "percent": int((completed / total) * 100),
        "current": str(progress.get("current") or ("Queued" if status == "running" else status.title())),
        "steps": list(progress.get("steps") or []),
        "result": item.get("result") if isinstance(item.get("result"), dict) else None,
        "error": str(item.get("error") or ""),
        "created_at": str(item.get("created_ts") or ""),
        "updated_at": str(item.get("updated_ts") or ""),
    }


def _reconcile_sync_worker_jobs() -> None:
    with _SYNC_STATE_LOCK:
        tasks = _task_jobs_by_id()
        for task in tasks.values():
            _recover_db_sync_task(task)
        tasks = _task_jobs_by_id()
        changed = False
        for job in _sync_jobs.values():
            worker_job_id = str(job.get("worker_job_id") or "")
            if not worker_job_id:
                active_matches = [
                    task
                    for task in tasks.values()
                    if str(task.get("status") or "") in {"pending", "running", "cancelling"}
                    and str((((task.get("payload") or {}).get("job") or {}).get("id") or "")) == str(job.get("id") or "")
                ]
                if active_matches:
                    active = max(active_matches, key=lambda task: int(task.get("created_ts") or 0))
                    worker_job_id = str(active.get("id") or "")
                    job["worker_job_id"] = worker_job_id
                    job["running"] = True
                    changed = True
            if not worker_job_id:
                continue
            task = tasks.get(worker_job_id)
            state = str((task or {}).get("status") or "missing")
            if state in {"pending", "running", "cancelling"}:
                job["running"] = True
                continue
            job["running"] = False
            job["worker_job_id"] = ""
            job["updated_at"] = datetime.now(timezone.utc).isoformat()
            job["next_run"] = _next_sync_run_iso(int(job.get("interval_seconds") or 60)) if job.get("enabled") else ""
            if state == "done":
                job["last_ok"] = job["updated_at"]
                job["last_error"] = ""
                job["last_result"] = task.get("result") if isinstance(task, dict) else None
            else:
                job["last_error"] = str((task or {}).get("error") or "Persistent DB Sync job disappeared")
            changed = True
        if changed:
            _save_sync_jobs()


def _dispatch_sync_job(job: dict[str, Any], *, manual: bool) -> dict[str, Any]:
    with _SYNC_STATE_LOCK:
        if job.get("running") or job.get("worker_job_id"):
            raise HTTPException(status_code=409, detail="Sync job is already running")
        target_steps = sum(len(TABLE_SPECS) + 1 for _target in job.get("targets") or [])
        total = _operation_total("sync-job", target_steps)
        snapshot = dict(job)
        snapshot["manual"] = manual
        active = [
            task for task in _task_jobs_by_id().values()
            if str(task.get("status") or "") in {"pending", "running", "cancelling"}
        ]
        if active:
            raise HTTPException(status_code=409, detail="Another DB Sync worker is already running")
        queued = enqueue_running_job(job_type="db_sync", payload={"job": snapshot, "total": total})
        try:
            _start_db_sync_worker(queued.path)
        except OSError as exc:
            force_fail_job(queued.job_id, error=str(exc))
            raise HTTPException(status_code=500, detail="Unable to start persistent DB Sync worker") from exc
        job["running"] = True
        job["worker_job_id"] = queued.job_id
        job["last_run"] = datetime.now(timezone.utc).isoformat()
        job["updated_at"] = job["last_run"]
        job["next_run"] = ""
        _save_sync_jobs()
        return _task_job_operation(_task_jobs_by_id().get(queued.job_id, {"id": queued.job_id, "status": "pending", "progress": {"total": total}}))


def _ensure_sync_scheduler() -> None:
    global _sync_scheduler_task
    if _sync_scheduler_task and not _sync_scheduler_task.done():
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    _sync_scheduler_task = loop.create_task(_sync_scheduler_loop(), name="db-tools-sync-scheduler")


def _run_sync_scheduler_tick() -> None:
    """Reconcile and dispatch DB Sync work without blocking the API event loop."""
    with _SYNC_STATE_LOCK:
        _reconcile_sync_worker_jobs()
        now_ts = datetime.now(timezone.utc).timestamp()
        tasks = _task_jobs_by_id()
        for job_id, job in list(_sync_jobs.items()):
            if not job.get("enabled") or job.get("running") or job_id in _sync_job_locks:
                continue
            next_raw = str(job.get("next_run") or "")
            if next_raw:
                try:
                    next_ts = datetime.fromisoformat(next_raw).timestamp()
                except Exception:
                    next_ts = 0
            else:
                next_ts = 0
            if next_ts and next_ts > now_ts:
                continue
            if any(
                str(task.get("status") or "") in {"pending", "running", "cancelling"}
                for task in tasks.values()
            ):
                continue
            _dispatch_sync_job(job, manual=False)
            break


async def _sync_scheduler_loop() -> None:
    while True:
        try:
            await asyncio.to_thread(_run_sync_scheduler_tick)
        except Exception as exc:
            _log(SERVICE, f"sync scheduler failed: {exc}", level="WARNING", meta={"traceback": traceback.format_exc()})
        await asyncio.sleep(10)


def _ensure_schema(db_path: Path, db_name: str) -> None:
    """Initialize sync schemas with the same lock wait as subsequent writes."""
    schema = MAIN_SCHEMA if db_name == MAIN_DB_NAME else TRADES_SCHEMA
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(str(db_path), timeout=30)) as conn:
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        for statement in schema:
            conn.execute(statement)
        conn.commit()


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    return row is not None


def _table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    return [str(row[1]) for row in conn.execute(f'PRAGMA table_info("{table}")').fetchall()]


def _placeholders(items: list[str]) -> str:
    return ",".join("?" for _ in items)


def _table_specs_json() -> str:
    """Serialize table specs for remote read helpers."""

    return json.dumps(
        [
            {
                "db_name": spec.db_name,
                "table": spec.table,
                "user_col": spec.user_col,
                "timestamp_col": spec.timestamp_col or "",
            }
            for spec in TABLE_SPECS
        ]
    )


def _connect_bundle(db_paths: dict[str, Path]) -> dict[str, sqlite3.Connection]:
    """Close already opened connections if a later database cannot be opened."""
    conns = {}
    try:
        for name, path in db_paths.items():
            conn = sqlite3.connect(str(path), timeout=30)
            conns[name] = conn
            conn.execute("PRAGMA busy_timeout=30000")
    except BaseException:
        _close_bundle(conns)
        raise
    return conns


def _close_bundle(conns: dict[str, sqlite3.Connection]) -> None:
    """Attempt every close and report failure before a maintenance lease is released."""
    errors = []
    for conn in conns.values():
        try:
            conn.close()
        except Exception as exc:
            _log(SERVICE, f"SQLite bundle connection close failed: {exc}", level="ERROR")
            errors.append(exc)
    if errors:
        raise errors[0]


def _count_for_spec(conn: sqlite3.Connection, spec: TableSpec, users: list[str], cutoff_ms: int | None = None) -> int:
    if not _table_exists(conn, spec.table):
        return 0
    params: list[Any] = list(users)
    sql = f'SELECT COUNT(*) FROM "{spec.table}" WHERE "{spec.user_col}" IN ({_placeholders(users)})'
    if cutoff_ms is not None and spec.timestamp_col:
        sql += f' AND "{spec.timestamp_col}" <= ?'
        params.append(int(cutoff_ms))
    row = conn.execute(sql, params).fetchone()
    return int(row[0] if row else 0)


def count_user_rows(db_paths: dict[str, Path], users: list[str], cutoff_ms: int | None = None) -> dict[str, Any]:
    """Return row counts for selected users across all DB tool tables."""

    users = _clean_users(users)
    if not users:
        return {"total": 0, "tables": {}}
    conns = _connect_bundle(db_paths)
    try:
        tables: dict[str, int] = {}
        total = 0
        for spec in TABLE_SPECS:
            count = _count_for_spec(conns[spec.db_name], spec, users, cutoff_ms)
            tables[f"{spec.db_name}:{spec.table}"] = count
            total += count
        return {"total": total, "tables": tables}
    finally:
        _close_bundle(conns)


def list_users_with_counts(db_paths: dict[str, Path]) -> list[dict[str, Any]]:
    """List all users found in handled tables with per-user row counts."""

    conns = _connect_bundle(db_paths)
    try:
        users: set[str] = set()
        grouped_tables: dict[str, dict[str, int]] = {}
        for spec in TABLE_SPECS:
            conn = conns[spec.db_name]
            grouped = grouped_tables[f"{spec.db_name}:{spec.table}"] = {}
            if not _table_exists(conn, spec.table):
                continue
            for row in conn.execute(
                f'SELECT "{spec.user_col}", COUNT(*) FROM "{spec.table}" GROUP BY "{spec.user_col}"'
            ):
                if row and row[0]:
                    name = str(row[0])
                    users.add(name)
                    grouped[name] = int(row[1])
        result: list[dict[str, Any]] = []
        for user in sorted(users, key=str.lower):
            # Preserve count_user_rows' validation and trimmed selection while
            # keeping the original discovered name in the listing.
            selected = _clean_users([user])
            tables = {key: grouped.get(selected[0], 0) for key, grouped in grouped_tables.items()} if selected else {}
            result.append({"user": user, "total": sum(tables.values()), "tables": tables})
        return result
    finally:
        _close_bundle(conns)


async def list_users_for_target(target: str) -> list[dict[str, Any]]:
    """List users on a target without transferring remote DB files."""

    target = _target_id(target)
    await _assert_known_target(target)
    if target == "local":
        return list_users_with_counts(_target_db_paths_local())
    data = await _run_remote_python(target, _REMOTE_LIST_USERS_SCRIPT, [_table_specs_json()], timeout=90)
    users = data.get("users") or []
    return users if isinstance(users, list) else []


async def count_user_rows_for_target(target: str, users: list[str], cutoff_ms: int | None = None) -> dict[str, Any]:
    """Count selected user rows on a target without transferring remote DB files."""

    target = _target_id(target)
    await _assert_known_target(target)
    users = _clean_users(users)
    if target == "local":
        return count_user_rows(_target_db_paths_local(), users, cutoff_ms)
    if not users:
        return {"total": 0, "tables": {}}
    data = await _run_remote_python(
        target,
        _REMOTE_COUNT_USERS_SCRIPT,
        [_table_specs_json(), json.dumps(users), "" if cutoff_ms is None else str(int(cutoff_ms))],
        timeout=90,
    )
    tables = data.get("tables") if isinstance(data, dict) else {}
    return {"total": int(data.get("total") or 0), "tables": tables if isinstance(tables, dict) else {}}


def _sync_table_key(spec: TableSpec) -> str:
    return f"{spec.db_name}:{spec.table}"


def _sync_table_mode(spec: TableSpec) -> Literal["append", "state"]:
    return "append" if (spec.db_name, spec.table) in APPEND_SYNC_TABLES else "state"


def _sync_select_columns(conn: sqlite3.Connection, spec: TableSpec) -> list[str]:
    if not _table_exists(conn, spec.table):
        return []
    columns = [col for col in _table_columns(conn, spec.table) if col != "id"]
    return columns if spec.user_col in columns else []


def _fetch_sync_rows_from_paths(
    db_paths: dict[str, Path],
    spec: TableSpec,
    users: list[str],
    mode: Literal["append", "state"],
    cutoffs: dict[str, int] | None = None,
) -> dict[str, Any]:
    path = db_paths[spec.db_name]
    if not path.exists():
        return {"columns": [], "rows": []}
    conn = sqlite3.connect(str(path), timeout=30)
    try:
        conn.execute("PRAGMA busy_timeout=30000")
        columns = _sync_select_columns(conn, spec)
        if not columns:
            return {"columns": [], "rows": []}
        col_expr = ", ".join(f'"{col}"' for col in columns)
        rows: list[list[Any]] = []
        if mode == "append" and spec.timestamp_col:
            order_cols = [spec.timestamp_col]
            for key in spec.key_cols:
                if key in columns and key not in order_cols:
                    order_cols.append(key)
            order_expr = ", ".join(f'"{col}"' for col in order_cols)
            for user in users:
                cutoff = int((cutoffs or {}).get(user, 0) or 0)
                rows.extend(
                    [
                        list(row)
                        for row in conn.execute(
                            f'SELECT {col_expr} FROM "{spec.table}" '
                            f'WHERE "{spec.user_col}" = ? AND "{spec.timestamp_col}" >= ? '
                            f"ORDER BY {order_expr}",
                            (user, cutoff),
                        )
                    ]
                )
        else:
            rows = [
                list(row)
                for row in conn.execute(
                    f'SELECT {col_expr} FROM "{spec.table}" '
                    f'WHERE "{spec.user_col}" IN ({_placeholders(users)}) ORDER BY "{spec.user_col}"',
                    users,
                )
            ]
        return {"columns": columns, "rows": rows}
    finally:
        conn.close()


def _apply_balance_state_rows(
    conn: sqlite3.Connection,
    users: list[str],
    source_columns: list[str],
    source_rows: list[list[Any]],
) -> dict[str, Any]:
    """Refresh selected balances without replacing existing SQLite rowids."""
    if not {"user", "timestamp", "balance"}.issubset(source_columns):
        raise ValueError("Balance sync payload is missing required columns")
    conn.execute("BEGIN IMMEDIATE")
    selected = set(users)
    for selected_user in selected:
        conn.execute(balance_snapshots.CAPTURE, (selected_user,))
    updated = set()
    source_users: set[str] = set()
    applied = 0
    skipped = 0
    for row in source_rows:
        values = dict(zip(source_columns, row))
        user = values["user"]
        if user not in selected:
            skipped += 1
            continue
        source_users.add(user)
        if conn.execute("SELECT 1 FROM balances WHERE user=? AND timestamp>=? LIMIT 1",
                        (user, values["timestamp"])).fetchone():
            skipped += 1
            continue
        cursor = conn.execute(
            'UPDATE balances SET timestamp = ?, balance = ? WHERE user = ?',
            (values["timestamp"], values["balance"], user),
        )
        if cursor.rowcount == 0:
            conn.execute(
                'INSERT INTO balances(timestamp, balance, user) VALUES (?, ?, ?)',
                (values["timestamp"], values["balance"], user),
            )
        elif cursor.rowcount > 1:
            conn.execute(
                'DELETE FROM balances WHERE user = ? AND id != '
                '(SELECT MAX(id) FROM balances WHERE user = ?)',
                (user, user),
            )
        conn.execute(balance_snapshots.CAPTURE, (user,))
        updated.add(user)
        applied += 1
    if source_users:
        cursor = conn.execute(
            f'DELETE FROM balances WHERE user IN ({_placeholders(users)}) '
            f'AND user NOT IN ({_placeholders(sorted(source_users))})',
            [*users, *sorted(source_users)],
        )
    else:
        cursor = conn.execute(
            f'DELETE FROM balances WHERE user IN ({_placeholders(users)})',
            users,
        )
    conn.commit()
    return {
        "fetched": len(source_rows),
        "inserted": applied,
        "skipped": skipped,
        "deleted": int(cursor.rowcount or 0),
        "inserted_users": sorted(updated),
    }


def _apply_sync_rows_to_paths(
    db_paths: dict[str, Path],
    spec: TableSpec,
    users: list[str],
    mode: Literal["append", "state"],
    payload: dict[str, Any],
) -> dict[str, Any]:
    path = db_paths[spec.db_name]
    _ensure_schema(path, spec.db_name)
    source_columns = [str(col) for col in payload.get("columns") or []]
    source_rows = list(payload.get("rows") or [])
    conn = sqlite3.connect(str(path), timeout=30)
    try:
        conn.execute("PRAGMA busy_timeout=30000")
        columns = [col for col in source_columns if col in _sync_select_columns(conn, spec)]
        fetched = len(source_rows)
        if spec.user_col not in columns:
            return {"fetched": fetched, "inserted": 0, "skipped": fetched, "deleted": 0, "inserted_users": []}
        if mode == "state" and spec.db_name == MAIN_DB_NAME and spec.table == "balances":
            return _apply_balance_state_rows(conn, users, source_columns, source_rows)
        deleted = 0
        if mode == "state":
            cur = conn.execute(
                f'DELETE FROM "{spec.table}" WHERE "{spec.user_col}" IN ({_placeholders(users)})',
                users,
            )
            deleted = int(cur.rowcount if cur.rowcount is not None else 0)
        quoted_cols = ", ".join(f'"{col}"' for col in columns)
        insert_sql = f'INSERT OR IGNORE INTO "{spec.table}" ({quoted_cols}) VALUES ({", ".join("?" for _ in columns)})'
        inserted = 0
        inserted_users: set[str] = set()
        skipped = 0
        for row in source_rows:
            values = dict(zip(source_columns, row))
            cur = conn.execute(insert_sql, [values.get(col) for col in columns])
            if cur.rowcount and cur.rowcount > 0:
                inserted += 1
                inserted_users.add(str(values[spec.user_col]))
            else:
                skipped += 1
        conn.commit()
        return {
            "fetched": fetched,
            "inserted": inserted,
            "skipped": skipped,
            "deleted": deleted,
            "inserted_users": sorted(inserted_users),
        }
    finally:
        conn.close()


def _sync_table_stats_from_paths(db_paths: dict[str, Path], users: list[str]) -> dict[str, Any]:
    users = _clean_users(users)
    if not users:
        return {"tables": {}}
    conns = _connect_bundle(db_paths)
    try:
        tables: dict[str, Any] = {}
        for spec in TABLE_SPECS:
            entry: dict[str, Any] = {"count": 0, "max_timestamp": 0, "users": {}}
            conn = conns[spec.db_name]
            if not _table_exists(conn, spec.table):
                tables[_sync_table_key(spec)] = entry
                continue
            row = conn.execute(
                f'SELECT COUNT(*) FROM "{spec.table}" WHERE "{spec.user_col}" IN ({_placeholders(users)})',
                users,
            ).fetchone()
            entry["count"] = int(row[0] if row else 0)
            if spec.timestamp_col:
                row = conn.execute(
                    f'SELECT MAX("{spec.timestamp_col}") FROM "{spec.table}" '
                    f'WHERE "{spec.user_col}" IN ({_placeholders(users)})',
                    users,
                ).fetchone()
                entry["max_timestamp"] = int(row[0] if row and row[0] is not None else 0)
                for user, count, max_ts in conn.execute(
                    f'SELECT "{spec.user_col}", COUNT(*), MAX("{spec.timestamp_col}") FROM "{spec.table}" '
                    f'WHERE "{spec.user_col}" IN ({_placeholders(users)}) GROUP BY "{spec.user_col}"',
                    users,
                ):
                    entry["users"][str(user)] = {"count": int(count or 0), "max_timestamp": int(max_ts or 0)}
            else:
                for user, count in conn.execute(
                    f'SELECT "{spec.user_col}", COUNT(*) FROM "{spec.table}" '
                    f'WHERE "{spec.user_col}" IN ({_placeholders(users)}) GROUP BY "{spec.user_col}"',
                    users,
                ):
                    entry["users"][str(user)] = {"count": int(count or 0), "max_timestamp": 0}
            tables[_sync_table_key(spec)] = entry
        return {"tables": tables}
    finally:
        _close_bundle(conns)


async def _sync_table_stats_for_target(target: str, users: list[str]) -> dict[str, Any]:
    target = _target_id(target)
    await _assert_known_target(target)
    users = _clean_users(users)
    if target == "local":
        return _sync_table_stats_from_paths(_target_db_paths_local(), users)
    if not users:
        return {"tables": {}}
    data = await _run_remote_python(target, _REMOTE_SYNC_STATS_SCRIPT, [_table_specs_json(), json.dumps(users)], timeout=90)
    tables = data.get("tables") if isinstance(data, dict) else {}
    return {"tables": tables if isinstance(tables, dict) else {}}


async def _fetch_sync_rows_for_target(
    target: str,
    spec: TableSpec,
    users: list[str],
    mode: Literal["append", "state"],
    cutoffs: dict[str, int] | None = None,
) -> dict[str, Any]:
    target = _target_id(target)
    await _assert_known_target(target)
    if target == "local":
        return _fetch_sync_rows_from_paths(_target_db_paths_local(), spec, users, mode, cutoffs)
    data = await _run_remote_python(
        target,
        _REMOTE_SYNC_FETCH_SCRIPT,
        [
            spec.db_name,
            spec.table,
            spec.user_col,
            spec.timestamp_col or "",
            mode,
            json.dumps(users),
            json.dumps(cutoffs or {}),
        ],
        timeout=120,
    )
    columns = data.get("columns") if isinstance(data, dict) else []
    rows = data.get("rows") if isinstance(data, dict) else []
    return {"columns": columns if isinstance(columns, list) else [], "rows": rows if isinstance(rows, list) else []}


async def _apply_sync_rows_for_target(
    target: str,
    spec: TableSpec,
    users: list[str],
    mode: Literal["append", "state"],
    payload: dict[str, Any],
    temp_dir: Path,
) -> dict[str, Any]:
    target = _target_id(target)
    await _assert_known_target(target)
    if target == "local":
        return _apply_sync_rows_to_paths(_target_db_paths_local(), spec, users, mode, payload)
    payload_key = uuid.uuid4().hex
    remote_relative_dir = f"data/tmp/db-tools/{payload_key}"
    remote_dir = _remote_path(target, "data", "tmp", "db-tools", payload_key)
    created = await _pool().run(target, f"mkdir -p {shlex.quote(remote_dir)}", timeout=15)
    if not created or created.returncode != 0:
        raise HTTPException(status_code=500, detail=f"Failed to create remote temp directory on {target}")
    local_payload = temp_dir / f"sync-{uuid.uuid4().hex}.json"
    local_payload.write_text(json.dumps(payload), encoding="utf-8")
    remote_payload = f"{remote_dir}/payload.json"
    script_payload = f"{remote_relative_dir}/payload.json"
    try:
        ok = await _pool().push_file(target, local_payload, remote_payload)
        if not ok:
            raise HTTPException(status_code=500, detail=f"Failed to upload sync payload to {target}")
        data = await _run_remote_python(
            target,
            _REMOTE_SYNC_APPLY_SCRIPT,
            [spec.db_name, spec.table, spec.user_col, mode, json.dumps(users), script_payload],
            timeout=120,
        )
        return {
            "fetched": int(data.get("fetched") or 0),
            "inserted": int(data.get("inserted") or 0),
            "skipped": int(data.get("skipped") or 0),
            "deleted": int(data.get("deleted") or 0),
        }
    finally:
        await _pool().run(target, f"rm -rf {shlex.quote(remote_dir)}", timeout=15)
        local_payload.unlink(missing_ok=True)


async def _verify_sync_target(source: str, target: str, users: list[str]) -> dict[str, Any]:
    source_stats = await _sync_table_stats_for_target(source, users)
    target_stats = await _sync_table_stats_for_target(target, users)
    source_tables = source_stats.get("tables") if isinstance(source_stats, dict) else {}
    target_tables = target_stats.get("tables") if isinstance(target_stats, dict) else {}
    tables: dict[str, Any] = {}
    ok = True
    for spec in TABLE_SPECS:
        key = _sync_table_key(spec)
        source_entry = source_tables.get(key, {}) if isinstance(source_tables, dict) else {}
        target_entry = target_tables.get(key, {}) if isinstance(target_tables, dict) else {}
        source_count = int(source_entry.get("count") or 0)
        target_count = int(target_entry.get("count") or 0)
        source_max = int(source_entry.get("max_timestamp") or 0)
        target_max = int(target_entry.get("max_timestamp") or 0)
        if _sync_table_mode(spec) == "append":
            # Append-only targets may retain older rows that no longer exist on
            # the source; syncing must not delete those local history rows.
            table_ok = target_count >= source_count and (not spec.timestamp_col or target_max >= source_max)
        else:
            table_ok = source_count == target_count and (not spec.timestamp_col or source_max == target_max)
        ok = ok and table_ok
        tables[key] = {
            "ok": table_ok,
            "source_count": source_count,
            "target_count": target_count,
            "source_max_timestamp": source_max,
            "target_max_timestamp": target_max,
        }
    return {"ok": ok, "tables": tables}


async def sync_user_rows_incremental(
    source: str,
    target: str,
    users: list[str],
    temp_dir: Path,
    operation: OperationProgress | None = None,
) -> dict[str, Any]:
    """Synchronize selected users without backups using incremental SQL for append tables."""

    source = _target_id(source)
    target = _target_id(target)
    await _assert_known_target(source)
    await _assert_known_target(target)
    users = _clean_users(users)
    if not users:
        raise HTTPException(status_code=422, detail="Select at least one user")
    target_stats = await _sync_table_stats_for_target(target, users)
    target_tables = target_stats.get("tables") if isinstance(target_stats, dict) else {}
    tables: dict[str, Any] = {}
    for spec in TABLE_SPECS:
        key = _sync_table_key(spec)
        mode = _sync_table_mode(spec)
        if operation:
            operation.set_current(f"Sync {key} to {target}")
        cutoffs: dict[str, int] = {}
        if mode == "append":
            table_stats = target_tables.get(key, {}) if isinstance(target_tables, dict) else {}
            user_stats = table_stats.get("users", {}) if isinstance(table_stats, dict) else {}
            for user in users:
                max_ts = int((user_stats.get(user, {}) if isinstance(user_stats, dict) else {}).get("max_timestamp") or 0)
                cutoffs[user] = max(0, max_ts - SYNC_OVERLAP_MS)
        payload = await _fetch_sync_rows_for_target(source, spec, users, mode, cutoffs)
        stats = await _apply_sync_rows_for_target(target, spec, users, mode, payload, temp_dir)
        stats["mode"] = mode
        tables[key] = stats
        if operation:
            operation.advance(f"Synced {key} to {target}", stats)
    verify = await _verify_sync_target(source, target, users)
    if operation:
        operation.advance(f"Verified sync target {target}", {"ok": verify.get("ok")})
    history = tables.get(f"{MAIN_DB_NAME}:history") or {}
    return {
        "source_total": sum(int(item.get("fetched") or 0) for item in tables.values()),
        "fetched": sum(int(item.get("fetched") or 0) for item in tables.values()),
        "inserted": sum(int(item.get("inserted") or 0) for item in tables.values()),
        "skipped": sum(int(item.get("skipped") or 0) for item in tables.values()),
        "deleted": sum(int(item.get("deleted") or 0) for item in tables.values()),
        "tables": tables,
        "verify": verify,
        "changed_history_users": list(history.get("inserted_users") or []) if target == "local" else [],
    }


def _delete_online_rows(db_paths, users, cutoff_ms, operation, owner):
    """Delete bounded batches only while each row still matches its full backup."""
    from backend.database.db_maintenance import MaintenanceCancelled

    deleted = {}
    cancelled = False
    conns = _connect_bundle({name: db_paths[name] for name in owner.snapshots})
    try:
        for spec in TABLE_SPECS:
            key = f"{spec.db_name}:{spec.table}"
            deleted[key] = 0
            owner.check()
            if spec.db_name not in conns or (cutoff_ms is not None and not spec.timestamp_col):
                continue
            snapshot = owner.snapshots[spec.db_name]
            with closing(sqlite3.connect(snapshot.as_uri() + "?mode=ro&immutable=1", uri=True)) as saved:
                if not _table_exists(saved, spec.table):
                    continue
                columns = _table_columns(saved, spec.table)
                params = list(users)
                query = f'SELECT rowid, * FROM "{spec.table}" WHERE "{spec.user_col}" IN ({_placeholders(users)})'
                if cutoff_ms is not None:
                    query += f' AND "{spec.timestamp_col}" <= ?'
                    params.append(int(cutoff_ms))
                rows = saved.execute(query, params)
                # Reading candidates from the immutable backup bounds the run and
                # avoids sorting/scanning a live user table under a write lock.
                reset_checkpoint = spec.table == "history_scan_meta" and cutoff_ms is None
                compare_indices = [idx for idx, col in enumerate(columns)
                                   if not reset_checkpoint or col in {"user", "exchange"}]
                same_values = " AND ".join('"' + columns[idx].replace('"', '""') + '" IS ?' for idx in compare_indices)
                # A full user cleanup invalidates its scan checkpoint even if a
                # scan advanced it after the backup. It is derived metadata.
                identity = "" if reset_checkpoint else "rowid=? AND "
                sql = f'DELETE FROM "{spec.table}" WHERE {identity}{same_values}'
                conn = conns[spec.db_name]
                while batch := rows.fetchmany(250):
                    owner.check()
                    if operation:
                        operation.set_current(f"Delete backed-up rows from {key} ({deleted[key]} committed)")
                    try:
                        conn.execute("BEGIN IMMEDIATE")
                        params = ([tuple(row[idx + 1] for idx in compare_indices) for row in batch]
                                  if reset_checkpoint else batch)
                        changed = conn.executemany(sql, params).rowcount
                        owner.check()
                        conn.commit()
                    except BaseException:
                        conn.rollback()
                        raise
                    deleted[key] += changed
                    owner.committed_rows += changed
                    # Yield write admission so continuously collecting accounts
                    # are not starved by immediately reacquiring SQLite's lock.
                    owner.cancel.wait(0.02)
                if operation:
                    operation.advance(f"Deleted rows from {key}", {"deleted": deleted[key]})
    except MaintenanceCancelled:
        cancelled = True
    except Exception as exc:
        backup_note = "Completed batches remain deleted; backups were retained. " if owner.committed_rows else "No cleanup rows were committed. "
        raise RuntimeError(f"Cleanup incomplete after {sum(deleted.values())} committed rows: {exc}. "
                           f"{backup_note}Retry cleanup to finish.") from exc
    finally:
        _close_bundle(conns)
    return {"total": sum(deleted.values()), "tables": deleted, "cancelled": cancelled}


def delete_user_rows(
    db_paths: dict[str, Path],
    users: list[str],
    cutoff_ms: int | None = None,
    operation: OperationProgress | None = None,
    *,
    _maintenance=None,
) -> dict[str, Any]:
    """Delete selected users' rows; optionally only rows older than cutoff."""

    users = _clean_users(users)
    if not users:
        raise HTTPException(status_code=422, detail="Select at least one user")
    if _maintenance is not None:
        _maintenance.assert_target(db_paths)
        if getattr(_maintenance, "online", False):
            return _delete_online_rows(db_paths, users, cutoff_ms, operation, _maintenance)
    if Path(db_paths[MAIN_DB_NAME]).resolve() == _local_db_path(MAIN_DB_NAME).resolve():
        if _maintenance is None:
            from backend.database.db_maintenance import run

            return run(Path(PBGDIR), {"id": uuid.uuid4().hex, "kind": "cleanup", "users": users,
                                      "cutoff_ms": cutoff_ms}, progress=operation)["deleted"]
        _maintenance.check()
    conns = _connect_bundle(db_paths)
    deleted: dict[str, int] = {}
    try:
        for spec in TABLE_SPECS:
            table_key = f"{spec.db_name}:{spec.table}"
            if _maintenance is not None:
                _maintenance.check()
            if operation:
                operation.set_current(f"Delete rows from {table_key}")
            conn = conns.get(spec.db_name)
            if conn is None or not _table_exists(conn, spec.table):
                deleted[table_key] = 0
                if operation:
                    operation.advance(f"Skipped missing table {table_key}", {"deleted": 0})
                continue
            params: list[Any] = list(users)
            sql = f'DELETE FROM "{spec.table}" WHERE "{spec.user_col}" IN ({_placeholders(users)})'
            if cutoff_ms is not None:
                if not spec.timestamp_col:
                    deleted[table_key] = 0
                    if operation:
                        operation.advance(f"Skipped table without timestamp {table_key}", {"deleted": 0})
                    continue
                sql += f' AND "{spec.timestamp_col}" <= ?'
                params.append(int(cutoff_ms))
            cur = conn.execute(sql, params)
            conn.commit()
            deleted_count = int(cur.rowcount if cur.rowcount is not None else 0)
            deleted[table_key] = deleted_count
            if operation:
                operation.advance(f"Deleted rows from {table_key}", {"deleted": deleted_count})
        return {"total": sum(deleted.values()), "tables": deleted}
    finally:
        _close_bundle(conns)


def _row_exists(conn: sqlite3.Connection, table: str, cols: list[str], values: dict[str, Any]) -> bool:
    clauses = [f'"{col}" IS ?' for col in cols]
    params = [values.get(col) for col in cols]
    row = conn.execute(f'SELECT 1 FROM "{table}" WHERE {" AND ".join(clauses)} LIMIT 1', params).fetchone()
    return row is not None


def _copy_spec_rows(
    src: sqlite3.Connection,
    dst: sqlite3.Connection,
    spec: TableSpec,
    users: list[str],
    mode: Literal["replace", "add_missing"],
) -> dict[str, int]:
    if not _table_exists(src, spec.table) or not _table_exists(dst, spec.table):
        return {"source": 0, "inserted": 0, "skipped": 0}
    src_cols = _table_columns(src, spec.table)
    dst_cols = _table_columns(dst, spec.table)
    cols = [col for col in src_cols if col != "id" and col in dst_cols]
    if spec.user_col not in cols:
        return {"source": 0, "inserted": 0, "skipped": 0}
    rows = src.execute(
        f'SELECT {", ".join(f"\"{col}\"" for col in cols)} FROM "{spec.table}" '
        f'WHERE "{spec.user_col}" IN ({_placeholders(users)})',
        users,
    ).fetchall()
    if not rows:
        return {"source": 0, "inserted": 0, "skipped": 0}

    key_cols = [col for col in spec.key_cols if col in cols and col in dst_cols]
    if mode == "add_missing" and not key_cols:
        key_cols = cols
    insert_sql = (
        f'INSERT OR IGNORE INTO "{spec.table}" ({", ".join(f"\"{col}\"" for col in cols)}) '
        f'VALUES ({", ".join("?" for _ in cols)})'
    )
    inserted = 0
    skipped = 0
    for row in rows:
        values = dict(zip(cols, row))
        if mode == "add_missing" and _row_exists(dst, spec.table, key_cols, values):
            skipped += 1
            continue
        cur = dst.execute(insert_sql, [values.get(col) for col in cols])
        if cur.rowcount and cur.rowcount > 0:
            inserted += 1
        else:
            skipped += 1
    dst.commit()
    return {"source": len(rows), "inserted": inserted, "skipped": skipped}


def copy_user_rows(
    source_paths: dict[str, Path],
    target_paths: dict[str, Path],
    users: list[str],
    mode: Literal["replace", "add_missing"],
    operation: OperationProgress | None = None,
    *,
    _maintenance=None,
) -> dict[str, Any]:
    """Copy selected users from source DB bundle into target DB bundle."""

    users = _clean_users(users)
    if not users:
        raise HTTPException(status_code=422, detail="Select at least one user")
    if _maintenance is not None:
        _maintenance.assert_target(target_paths)
    with ExitStack() as resources:
        if Path(target_paths[MAIN_DB_NAME]).resolve() == _local_db_path(MAIN_DB_NAME).resolve():
            if _maintenance is None:
                from backend.database.db_maintenance import run

                return run(Path(PBGDIR), {"id": uuid.uuid4().hex, "kind": "copy", "users": users,
                                          "mode": mode, "staged": source_paths}, progress=operation)["copied"]
            _maintenance.check()
        if mode == "replace":
            delete_user_rows(target_paths, users, operation=operation, _maintenance=_maintenance)

        source_conns = _connect_bundle(source_paths)
        resources.callback(_close_bundle, source_conns)
        target_conns = _connect_bundle(target_paths)
        resources.callback(_close_bundle, target_conns)
        tables: dict[str, dict[str, int]] = {}
        for spec in TABLE_SPECS:
            table_key = f"{spec.db_name}:{spec.table}"
            if _maintenance is not None:
                _maintenance.check()
            if operation:
                operation.set_current(f"Copy rows for {table_key}")
            stats = _copy_spec_rows(source_conns[spec.db_name], target_conns[spec.db_name], spec, users, mode)
            tables[table_key] = stats
            if operation:
                operation.advance(f"Copied rows for {table_key}", stats)
        return {
            "source_total": sum(item["source"] for item in tables.values()),
            "inserted": sum(item["inserted"] for item in tables.values()),
            "skipped": sum(item["skipped"] for item in tables.values()),
            "tables": tables,
        }


async def remote_delete_user_rows(
    target: str,
    users: list[str],
    cutoff_ms: int | None,
    operation: OperationProgress | None = None,
) -> dict[str, Any]:
    """Delete under one remote operation owner, never independent per-table commands."""
    result = await _maintain_target(target, {"kind": "cleanup", "users": _clean_users(users),
                                             "cutoff_ms": cutoff_ms}, operation)
    return result["deleted"]


async def _upload_source_snapshots(target: str, source_paths: dict[str, Path], operation: OperationProgress | None = None) -> dict[str, str]:
    """Upload source DB snapshots to a remote target for direct SQL import."""

    remote_dir = _remote_path(target, "data", "tmp", "db-tools", uuid.uuid4().hex)
    created = await _pool().run(target, f"mkdir -p -- {shlex.quote(remote_dir)}", timeout=15)
    if not created or created.returncode != 0:
        raise HTTPException(status_code=500, detail=f"Failed to create remote temp directory on {target}")
    remote_paths: dict[str, str] = {}
    try:
        for db_name, local_path in source_paths.items():
            if db_name not in DB_FILE_NAMES:
                raise HTTPException(status_code=400, detail="Unsupported snapshot database")
            if operation:
                operation.set_current(f"Upload source snapshot {db_name} to {target}")
            remote_path = f"{remote_dir}/{db_name}"
            ok = await _pool().push_file(target, local_path, remote_path)
            if not ok:
                raise HTTPException(status_code=500, detail=f"Failed to upload source snapshot {db_name} to {target}")
            remote_paths[db_name] = remote_path
            if operation:
                operation.advance(f"Uploaded source snapshot {db_name} to {target}", {"db": db_name})
    except BaseException:
        removed = await _pool().run(target, f"rm -rf -- {shlex.quote(remote_dir)}", timeout=15)
        if not removed or removed.returncode:
            _log(SERVICE, f"Failed to clean incomplete snapshot upload on {target}", level="ERROR")
        raise
    return remote_paths


async def _remove_remote_snapshots(target: str, remote_paths: dict[str, str]) -> None:
    """Remove uploaded remote source snapshots."""

    if not remote_paths:
        return
    approved = Path(_remote_path(target, "data", "tmp", "db-tools"))
    parents = set()
    for path in remote_paths.values():
        candidate = Path(path)
        try:
            relative = candidate.relative_to(approved)
            if len(relative.parts) != 2 or candidate.name not in DB_FILE_NAMES or uuid.UUID(relative.parts[0]).hex != relative.parts[0]:
                raise ValueError("Invalid staging identifier")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="Refusing cleanup outside an owned DB Tools staging directory") from exc
        parents.add(str(candidate.parent))
    for parent in sorted(parents):
        result = await _pool().run(target, f"rm -rf -- {shlex.quote(parent)}", timeout=15)
        if not result or result.returncode:
            raise HTTPException(status_code=500, detail=f"Failed to clean DB Tools staging on {target}")


async def remote_copy_user_rows(
    target: str,
    remote_source_paths: dict[str, str],
    users: list[str],
    mode: Literal["replace", "add_missing"],
    operation: OperationProgress | None = None,
) -> dict[str, Any]:
    """Import caller-owned uploaded snapshots under one remote maintenance lease."""
    result = await _maintain_target(target, {"kind": "copy", "users": _clean_users(users), "mode": mode,
                                             "staged": remote_source_paths, "_uploaded": True}, operation)
    return result["copied"]


async def _stage_db_bundle(target: str, temp_dir: Path, prefix: str, operation: OperationProgress | None = None) -> dict[str, Path]:
    await _assert_known_target(target)
    result: dict[str, Path] = {}
    for db_name in DB_FILE_NAMES:
        if operation:
            operation.set_current(f"Load {db_name} from {target}")
        local_path = temp_dir / f"{prefix}-{db_name}"
        if target == "local":
            src = _local_db_path(db_name)
            if src.exists():
                await _run_backup_worker(_sqlite_backup_file, src, local_path)
        else:
            remote = _remote_path(target, "data", db_name)
            snapshot = _remote_path(target, "data", "backup", "db-tools", f"stage-{_timestamp()}-{uuid.uuid4().hex}-{db_name}")
            backup_cmd = _remote_sqlite_backup_command(remote, snapshot)
            backup_result = await _pool().run(target, backup_cmd, timeout=60)
            if backup_result and backup_result.returncode == 0:
                ok = await _pool().pull_file(target, snapshot, local_path)
                await _pool().run(target, f"rm -f {shlex.quote(snapshot)}", timeout=10)
                if not ok:
                    local_path.unlink(missing_ok=True)
            else:
                local_path.unlink(missing_ok=True)
        if db_name == MAIN_DB_NAME and not local_path.exists():
            raise HTTPException(status_code=404, detail=f"Required database file not found on {target}: {db_name}")
        _ensure_schema(local_path, db_name)
        result[db_name] = local_path
        if operation:
            operation.advance(f"Loaded {db_name} from {target}", {"target": target, "db": db_name})
    return result


def _backup_local_file(path: Path, label: str) -> str:
    """Create a local backup with a collision-resistant SQLite publication name."""
    if not path.exists():
        return ""
    target_dir = _backup_dir()
    target_dir.mkdir(parents=True, exist_ok=True)
    nonce = f"-{uuid.uuid4().hex}" if path.name in DB_FILE_NAMES else ""
    backup = target_dir / f"db-tools-{_timestamp()}{nonce}-{label}-{path.name}"
    if path.name in DB_FILE_NAMES:
        _sqlite_backup_file(path, backup)
    else:
        shutil.copy2(path, backup)
    return str(backup)


async def _backup_remote_file(target: str, remote_path: str, label: str) -> str:
    """Create a distinct remote recovery snapshot, preserving earlier publications."""
    nonce = f"-{uuid.uuid4().hex}" if Path(remote_path).name in DB_FILE_NAMES else ""
    backup_remote = _remote_path(target, "data", "backup", "db-tools", f"db-tools-{_timestamp()}{nonce}-{label}-{Path(remote_path).name}")
    if Path(remote_path).name in DB_FILE_NAMES:
        cmd = f"if [ -f {shlex.quote(remote_path)} ]; then {_remote_sqlite_backup_command(remote_path, backup_remote)}; fi"
    else:
        cmd = (
            f"mkdir -p {shlex.quote(str(Path(backup_remote).parent))} && "
            f"if [ -f {shlex.quote(remote_path)} ]; then cp {shlex.quote(remote_path)} {shlex.quote(backup_remote)}; fi"
        )
    result = await _pool().run(target, cmd, timeout=45)
    if not result or result.returncode != 0:
        raise HTTPException(status_code=500, detail=f"Failed to create remote backup on {target}")
    return f"{target}:{backup_remote}"


def _backup_file_info(path: Path) -> dict[str, Any]:
    name = _validate_backup_name(path.name)
    db_name = _backup_db_name(name)
    stat = path.stat()
    return {
        "name": name,
        "db_name": db_name,
        "label": _backup_label(name, db_name),
        "size": stat.st_size,
        "mtime": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(),
    }


async def _list_backup_files(target: str) -> list[dict[str, Any]]:
    """List direct DB backup files for a target's DB tools backup folder."""

    if target == "local":
        base = _backup_dir()
        if not base.exists():
            return []
        items = [_backup_file_info(path) for path in base.iterdir() if path.is_file() and any(path.name.endswith(db_name) for db_name in DB_FILE_NAMES)]
        return sorted(items, key=lambda item: str(item.get("mtime") or ""), reverse=True)

    script = r"""
import json, pathlib
base = pathlib.Path('data/backup/db-tools')
allowed = ('pbgui.db', 'pbgui_trades.db')
items = []
if base.exists():
    for path in base.iterdir():
        if not path.is_file() or not path.name.endswith(allowed):
            continue
        stat = path.stat()
        db_name = next(db for db in allowed if path.name.endswith(db))
        stem = path.name[:-len(db_name)].rstrip('-')
        label = stem
        if stem.startswith('db-tools-'):
            parts = stem.split('-', 3)
            if len(parts) == 4:
                label = parts[3]
        items.append({'name': path.name, 'db_name': db_name, 'label': label, 'size': stat.st_size, 'mtime': stat.st_mtime})
items.sort(key=lambda item: item['mtime'], reverse=True)
print(json.dumps(items))
"""
    data = await _run_remote_python(target, script, [], timeout=30)
    result: list[dict[str, Any]] = []
    for item in data if isinstance(data, list) else []:
        name = _validate_backup_name(str(item.get("name") or ""))
        db_name = _backup_db_name(name)
        mtime = float(item.get("mtime") or 0)
        result.append(
            {
                "name": name,
                "db_name": db_name,
                "label": str(item.get("label") or _backup_label(name, db_name)),
                "size": int(item.get("size") or 0),
                "mtime": datetime.fromtimestamp(mtime, timezone.utc).isoformat() if mtime else "",
            }
        )
    return result


def _assert_sqlite_integrity(path: Path, *, timeout: float = 30.0) -> None:
    """Validate a private staged snapshot before any schema expressions can run."""
    from backend.core.sqlite_backup import InvalidBackupError, RestoreBusyError, validate_sqlite_snapshot

    try:
        validate_sqlite_snapshot(path, main=path.name.endswith(MAIN_DB_NAME), timeout=timeout)
    except RestoreBusyError as exc:
        raise HTTPException(status_code=409, detail="SQLite backup validation timed out") from exc
    except (InvalidBackupError, sqlite3.Error) as exc:
        raise HTTPException(status_code=400, detail=f"Backup is not a readable SQLite database: {path.name}") from exc


async def _stage_backup_files(target: str, backups: list[str], temp_dir: Path, operation: OperationProgress | None = None) -> dict[str, Path]:
    staged: dict[str, Path] = {}
    for raw_name in backups:
        name = _validate_backup_name(raw_name)
        db_name = _backup_db_name(name)
        if db_name in staged:
            raise HTTPException(status_code=400, detail=f"Only one backup can be restored per DB file: {db_name}")
        local_path = temp_dir / f"restore-{db_name}"
        if operation:
            operation.set_current(f"Load backup {name}")
        if target == "local":
            src = _backup_dir() / name
            if not src.exists() or not src.is_file():
                raise HTTPException(status_code=404, detail=f"Backup not found: {name}")
            shutil.copy2(src, local_path)
        else:
            remote = _remote_path(target, "data", "backup", "db-tools", name)
            ok = await _pool().pull_file(target, remote, local_path)
            if not ok:
                raise HTTPException(status_code=404, detail=f"Backup not found on {target}: {name}")
        await _run_backup_worker(_assert_sqlite_integrity, local_path)
        staged[db_name] = local_path
        if operation:
            operation.advance(f"Loaded backup {name}", {"target": target, "db": db_name})
    if not staged:
        raise HTTPException(status_code=400, detail="Select at least one backup")
    return staged


async def _delete_backup_files(target: str, backups: list[str]) -> list[str]:
    deleted: list[str] = []
    names = [_validate_backup_name(name) for name in backups]
    if not names:
        raise HTTPException(status_code=400, detail="Select at least one backup")
    if target == "local":
        base = _backup_dir()
        for name in names:
            path = base / name
            if path.exists() and path.is_file():
                path.unlink()
                deleted.append(name)
        return deleted
    script = r"""
import json, pathlib, sys
base = pathlib.Path('data/backup/db-tools')
deleted = []
for name in sys.argv[1:]:
    path = base / name
    if path.exists() and path.is_file():
        path.unlink()
        deleted.append(name)
print(json.dumps(deleted))
"""
    data = await _run_remote_python(target, script, names, timeout=30)
    return [str(item) for item in data if isinstance(item, str)] if isinstance(data, list) else []


def _pbdata_stop_local() -> str:
    try:
        svc = subprocess.run(["systemctl", "--user", "is-active", "--quiet", "pbgui-pbdata.service"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if svc.returncode == 0:
            stopped = subprocess.run(["systemctl", "--user", "stop", "pbgui-pbdata.service"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return "systemd" if stopped.returncode == 0 else "none"

        from backend.services.PBData import PBData

        pb = PBData()
        if pb.is_running():
            pb.stop()
            return "legacy"
    except Exception as exc:
        _log(SERVICE, f"local PBData stop failed: {exc}", level="WARNING", meta={"traceback": traceback.format_exc()})
    return "none"


def _pbdata_start_local(marker: str) -> None:
    if marker == "none":
        return
    try:
        if marker == "systemd":
            started = subprocess.run(["systemctl", "--user", "start", "pbgui-pbdata.service"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if started.returncode != 0:
                _log(SERVICE, "local PBData systemd start failed", level="WARNING")
            return

        from backend.services.PBData import PBData

        PBData().run()
    except Exception as exc:
        _log(SERVICE, f"local PBData start failed: {exc}", level="WARNING", meta={"traceback": traceback.format_exc()})


async def _pbdata_stop_remote(target: str) -> str:
    pbgui_dir = _remote_pbgui_dir(target)
    cmd = f"""
cd {shlex.quote(pbgui_dir)} || exit 1
if command -v systemctl >/dev/null 2>&1 && systemctl --user is-active --quiet pbgui-pbdata.service; then
  systemctl --user stop pbgui-pbdata.service && printf systemd
elif [ -f data/pid/pbdata.pid ] && kill -0 "$(cat data/pid/pbdata.pid 2>/dev/null)" 2>/dev/null; then
  python3 - <<'PY'
from backend.services.PBData import PBData
PBData().stop()
PY
  printf legacy
else
  printf none
fi
""".strip()
    result = await _pool().run(target, cmd, timeout=30)
    if not result or result.returncode != 0:
        _log(SERVICE, f"remote PBData stop failed on {target}", level="WARNING")
        return "none"
    marker = str(result.stdout or "").strip().splitlines()[-1] if str(result.stdout or "").strip() else "none"
    return marker if marker in {"systemd", "legacy"} else "none"


async def _pbdata_start_remote(target: str, marker: str) -> None:
    if marker == "none":
        return
    pbgui_dir = _remote_pbgui_dir(target)
    if marker == "systemd":
        cmd = "systemctl --user start pbgui-pbdata.service"
    else:
        cmd = (
            f"cd {shlex.quote(pbgui_dir)} || exit 1; "
            'script=backend/services/PBData.py; [ -f "$script" ] || script=PBData.py; '
            'nohup python3 -u "$script" >/dev/null 2>&1 &'
        )
    result = await _pool().run(target, cmd, timeout=15)
    if not result or result.returncode != 0:
        _log(SERVICE, f"remote PBData start failed on {target}", level="WARNING")


async def _stop_target_pbdata(target: str, operation: OperationProgress | None = None) -> bool | str:
    """Stop PBData on a DB write target before staging its database files."""

    if operation:
        operation.set_current(f"Stop PBData on {target}")
    marker: str
    if target == "local":
        marker = _pbdata_stop_local()
        detail = {"was_running": bool(marker and marker != "none"), "mode": marker}
    else:
        marker = await _pbdata_stop_remote(target)
        detail = {"was_running": bool(marker and marker != "none")}
    if operation:
        operation.advance(f"Stopped PBData on {target}", detail)
    return marker


async def _start_target_pbdata(target: str, marker: bool | str, operation: OperationProgress | None = None) -> None:
    """Restart PBData after a DB write operation if it was running before."""

    was_running = bool(marker and marker != "none")
    if operation:
        operation.set_current(f"Restart PBData on {target}")
    if target == "local":
        if was_running:
            _pbdata_start_local(str(marker or "none"))
            label = f"Restarted PBData on {target}"
        else:
            label = f"PBData restart not needed on {target}"
    else:
        await _pbdata_start_remote(target, str(marker or "none"))
        label = f"PBData restart checked on {target}"
    if operation:
        operation.advance(label, {"was_running": was_running})


async def _install_db_bundle(
    target: str,
    staged_paths: dict[str, Path],
    label: str,
    operation: OperationProgress | None = None,
    manage_pbdata: bool = True,
) -> dict[str, Any]:
    """Delegate the entire bundle transaction to its local or remote target owner."""
    if not manage_pbdata:
        raise HTTPException(status_code=409, detail="Bundle installation requires confirmed PBData ownership")
    return await _maintain_target(target, {"kind": "install", "staged": staged_paths, "label": label}, operation)


async def _maintain_target(target: str, request: dict, operation=None) -> dict:
    """Drain an owned local/remote worker on cancellation; retain uncertain remote outcomes."""
    from backend.database.database_lock import DatabaseBusyError
    from backend.core.master_update_lock import MasterUpdateBusyError
    from backend.database.db_maintenance import run

    request = {**request, "id": uuid.uuid4().hex}
    already_uploaded = request.pop("_uploaded", False)
    cancelled = threading.Event()
    remote_paths = {}
    previous_paths = {}
    previous_cancel_id = None
    marker = None
    settled = False
    resources = ExitStack()
    if operation:
        operation.set_current(f"Reserve and maintain databases on {target}")

    async def execute():
        """Keep all uploads and the single target-owned transaction inside one task."""
        nonlocal remote_paths, marker, previous_paths, previous_cancel_id, settled
        if target == "local":
            return await asyncio.to_thread(run, Path(PBGDIR), request, cancel=cancelled, progress=operation)
        from hashlib import sha256
        from backend.core.secure_files import atomic_write_private_text, ensure_private_directory, read_regular_file_nofollow
        from backend.database.db_maintenance import _owner_lock, _sync_directory

        # A capability failure precedes all uploads, service changes and DB writes.
        key = sha256(target.encode()).hexdigest()
        resources.enter_context(_owner_lock(Path(PBGDIR), f"db-tools-remote-{key}.lock"))
        directory = ensure_private_directory(Path(PBGDIR) / "data" / "locks")
        receipt = directory / f"db-tools-remote-{key}.json"
        if receipt.exists() or receipt.is_symlink():
            if request["kind"] != "recover":
                raise HTTPException(status_code=409, detail="Remote DB outcome unresolved; recover this target first")
            previous = json.loads(read_regular_file_nofollow(receipt, directory))
            if previous.get("target") != target:
                raise HTTPException(status_code=409, detail="Invalid remote recovery receipt; preserve it for repair")
            previous_paths = previous.get("staged", {})
            previous_cancel_id = previous.get("cancel_id", previous["id"])
        probe = "try:\n    from pathlib import Path\n    if Path('backend/database/db_maintenance.py').is_file():\n        from backend.database.db_maintenance import check_remote_capability\n    else:\n        from db_maintenance import check_remote_capability\nexcept ImportError:\n    raise RuntimeError('Update and restart remote PBGui/PBData before database maintenance; recovery guards are missing') from None\ncheck_remote_capability()\nprint('{}')"
        if request["kind"] == "cleanup":
            probe = probe.replace("import check_remote_capability", "import check_remote_capability, OnlineCleanup")
        try:
            await _run_remote_python(target, probe, [])
        except HTTPException as exc:
            raise HTTPException(status_code=409, detail=f"Remote maintenance unavailable on {target}: {exc.detail}") from exc
        if request.get("staged") and not already_uploaded:
            remote_paths = await _upload_source_snapshots(target, request["staged"], operation)
            request["staged"] = remote_paths
        marker = receipt
        atomic_write_private_text(marker, json.dumps({"target": target, "id": request["id"],
                                                     "staged": remote_paths or previous_paths,
                                                     "cancel_id": previous_cancel_id or request["id"]}, indent=4))
        _sync_directory(directory)
        script = "import json, sys\nfrom pathlib import Path\nif Path('backend/database/db_maintenance.py').is_file():\n    from backend.database.db_maintenance import remote_main\n    from backend.database.database_lock import recovery_record\nelse:\n    from db_maintenance import remote_main\n    from database_lock import recovery_record\ntry:\n    result = remote_main(json.loads(sys.argv[1]))\nexcept Exception as exc:\n    result = {'maintenance_error': str(exc), 'recovery_pending': recovery_record(Path.cwd()) is not None}\nprint(json.dumps(result))"
        result = await _run_remote_python(target, script, [json.dumps(request)], timeout=900, retry=False)
        if result.get("maintenance_error"):
            if result.get("recovery_pending") is False:
                settled = True
            raise HTTPException(status_code=409, detail=result["maintenance_error"])
        settled = True
        return result

    worker = asyncio.create_task(execute())
    interrupted = False
    cancel_task = None
    try:
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                interrupted = True
                cancelled.set()
                if target != "local" and cancel_task is None:
                    script = "import sys\nfrom pathlib import Path\nif Path('backend/database/db_maintenance.py').is_file():\n    from backend.database.db_maintenance import request_cancel\nelse:\n    from db_maintenance import request_cancel\nrequest_cancel(Path.cwd(), sys.argv[1])\nprint('{}')"
                    cancel_task = asyncio.create_task(_run_remote_python(target, script, [request["id"]]))
            except Exception:
                break
        if cancel_task is not None:
            while not cancel_task.done():
                try:
                    await asyncio.shield(cancel_task)
                except asyncio.CancelledError:
                    interrupted = True
                except Exception:
                    break
            if not cancel_task.cancelled() and cancel_task.exception() is not None:
                _log(SERVICE, f"Remote maintenance cancellation not acknowledged on {target}", level="ERROR")
        result = worker.result()
        if interrupted and request["kind"] != "cleanup":
            raise asyncio.CancelledError
        return result
    except (DatabaseBusyError, MasterUpdateBusyError) as exc:
        _log(SERVICE, f"Database maintenance blocked on {target}: {exc}", level="WARNING")
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        _log(SERVICE, f"Database maintenance failed on {target}: {exc}", level="ERROR", meta={"traceback": traceback.format_exc()})
        if interrupted and request["kind"] != "cleanup":
            raise asyncio.CancelledError from exc
        raise
    finally:
        # On uncertain outcomes, uploaded sources belong to recovery, not this API.
        async def cleanup():
            """Own final remote cleanup even when repeated shutdown cancellation arrives."""
            nonlocal marker
            if settled and target != "local":
                if remote_paths or previous_paths:
                    await _remove_remote_snapshots(target, remote_paths or previous_paths)
                if cancel_task is not None or previous_cancel_id:
                    script = "import sys\nfrom pathlib import Path\nif Path('backend/database/db_maintenance.py').is_file():\n    from backend.database.db_maintenance import clear_cancel\nelse:\n    from db_maintenance import clear_cancel\nclear_cancel(Path.cwd(), sys.argv[1])\nprint('{}')"
                    await _run_remote_python(target, script, [previous_cancel_id or request["id"]])
                if marker is not None:
                    from backend.database.db_maintenance import _sync_directory

                    marker.unlink(missing_ok=True)
                    _sync_directory(marker.parent)
                    marker = None

        cleanup_task = asyncio.create_task(cleanup())
        cleanup_interrupted = False
        try:
            while not cleanup_task.done():
                try:
                    await asyncio.shield(cleanup_task)
                except asyncio.CancelledError:
                    cleanup_interrupted = True
                except Exception:
                    break
            cleanup_task.result()
        finally:
            resources.close()
        if cleanup_interrupted and request["kind"] != "cleanup":
            raise asyncio.CancelledError


@router.post("/maintenance/recover")
async def recover_maintenance(payload: TargetRef, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Explicitly reconcile a journaled local/remote operation without new mutations."""
    del session
    target = _target_id(payload.target)
    await _assert_known_target(target)
    await _assert_maintenance_available(target, recovery=True)

    async def runner(operation):
        """Register recovery with the ordinary restart blocker and shutdown ownership."""
        return await _maintain_target(target, {"kind": "recover"}, operation)

    return {"operation": _start_operation("maintenance-recovery", 1, runner).to_dict()}


async def _assert_maintenance_available(target: str, *, recovery=False, online_cleanup=False) -> None:
    """Return useful HTTP 409 before queueing; worker-side admission closes the race."""
    from backend.database.db_maintenance import probe
    from backend.database.database_lock import DatabaseBusyError
    from backend.core.master_update_lock import MasterUpdateBusyError

    try:
        if target == "local":
            probe(Path(PBGDIR), recovery=recovery, online_cleanup=online_cleanup)
        else:
            from hashlib import sha256

            receipt = Path(PBGDIR) / "data" / "locks" / f"db-tools-remote-{sha256(target.encode()).hexdigest()}.json"
            if not recovery and (receipt.exists() or receipt.is_symlink()):
                raise DatabaseBusyError("Remote outcome unresolved; recover this target before new maintenance")
            script = "from pathlib import Path\ntry:\n    if Path('backend/database/db_maintenance.py').is_file():\n        from backend.database.db_maintenance import check_remote_capability, probe\n    else:\n        from db_maintenance import check_remote_capability, probe\nexcept ImportError:\n    raise RuntimeError('Update and restart remote PBGui/PBData; recovery guards are missing') from None\ncheck_remote_capability()\nprobe(Path.cwd(), recovery=" + repr(recovery) + ")\nprint('{}')"
            if online_cleanup:
                script = script.replace("import check_remote_capability, probe", "import check_remote_capability, probe, OnlineCleanup")
                script = script.replace("probe(Path.cwd(), recovery=False)", "probe(Path.cwd(), online_cleanup=True)")
            await _run_remote_python(target, script, [])
    except (DatabaseBusyError, MasterUpdateBusyError, HTTPException) as exc:
        detail = str(exc.detail) if isinstance(exc, HTTPException) else str(exc)
        _log(SERVICE, f"Database maintenance admission denied on {target}: {detail}", level="WARNING")
        raise HTTPException(status_code=409, detail=detail) from exc


def _dashboard_base_path(template: bool) -> Path:
    base = _data_dir() / "dashboards"
    return base / "templates" if template else base


async def _list_json_items(target: str, template: bool) -> list[str]:
    await _assert_known_target(target)
    if target == "local":
        base = _dashboard_base_path(template)
        return sorted(path.stem for path in base.glob("*.json") if path.is_file())
    remote_dir = _remote_path(target, "data", "dashboards", "templates" if template else "")
    entries = await _pool().list_remote_dir(target, remote_dir.rstrip("/"))
    return sorted(Path(name).stem for name in entries if str(name).endswith(".json"))


async def _read_json_item(target: str, name: str, template: bool) -> bytes | None:
    filename = f"{_validate_item_name(name, 'dashboard/template')}.json"
    if target == "local":
        path = _dashboard_base_path(template) / filename
        return path.read_bytes() if path.exists() else None
    remote = _remote_path(target, "data", "dashboards", "templates" if template else "", filename)
    return await _pool().read_remote_file(target, remote)


async def _write_json_item(target: str, name: str, template: bool, content: bytes, overwrite: bool, label: str) -> str:
    filename = f"{_validate_item_name(name, 'dashboard/template')}.json"
    if target == "local":
        path = _dashboard_base_path(template) / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        existed = path.exists()
        if existed and not overwrite:
            return "skipped"
        if existed:
            _backup_local_file(path, label)
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(content)
        tmp.replace(path)
        return "replaced" if existed else "created"
    remote_dir = _remote_path(target, "data", "dashboards", "templates" if template else "").rstrip("/")
    remote = f"{remote_dir}/{filename}"
    existing = set(await _list_json_items(target, template))
    if name in existing and not overwrite:
        return "skipped"
    if name in existing:
        await _backup_remote_file(target, remote, label)
    with tempfile.TemporaryDirectory(prefix="pbgui-db-tools-json-") as tmpdir:
        local = Path(tmpdir) / filename
        local.write_bytes(content)
        await _pool().run(target, f"mkdir -p {shlex.quote(remote_dir)}", timeout=15)
        ok = await _pool().push_file(target, local, remote + ".tmp")
        if not ok:
            raise HTTPException(status_code=500, detail=f"Failed to upload {filename} to {target}")
        move = await _pool().run(target, f"mv {shlex.quote(remote + '.tmp')} {shlex.quote(remote)}", timeout=15)
        if not move or move.returncode != 0:
            raise HTTPException(status_code=500, detail=f"Failed to install {filename} on {target}")
    return "replaced" if name in existing else "created"


@router.get("/main_page", response_class=HTMLResponse)
def get_main_page(request: Request, session: SessionToken = Depends(require_auth)) -> HTMLResponse:
    """Serve the standalone DB Tools page."""

    html_path = Path(__file__).parent.parent / "frontend" / "db_tools.html"
    html = html_path.read_text(encoding="utf-8")
    html = render_page_urls(request, html, "/api/db-tools")
    from backend.core.pbgui_purefunc import PBGUI_SERIAL, PBGUI_VERSION

    html = html.replace('"%%VERSION%%"', script_json(PBGUI_VERSION))
    html = html.replace("%%VERSION%%", PBGUI_VERSION)
    html = html.replace('"%%SERIAL%%"', script_json(PBGUI_SERIAL))
    html = html.replace("%%SERIAL%%", PBGUI_SERIAL)
    nav_js = Path(__file__).parent.parent / "frontend" / "pbgui_nav.js"
    nav_hash = str(int(nav_js.stat().st_mtime)) if nav_js.exists() else PBGUI_VERSION
    html = html.replace("%%NAV_HASH%%", nav_hash)
    return HTMLResponse(content=html, headers={"Cache-Control": "no-store"})


@router.get("/targets")
async def get_targets(session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return local and known remote master targets."""

    del session
    return {"targets": await _known_targets()}


@router.get("/operations/{operation_id}")
def get_operation(operation_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return progress for a running or recently finished DB tools operation."""

    del session
    operation = _operations.get(operation_id)
    if operation is not None:
        return {"operation": operation.to_dict()}
    task = _task_jobs_by_id().get(operation_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Operation not found")
    return {"operation": _task_job_operation(task)}


@router.get("/backups")
async def get_backups(target: str = "local", session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """List DB backup files for a target."""

    del session
    target = _target_id(target)
    await _assert_known_target(target)
    return {"target": target, "backups": await _list_backup_files(target)}


@router.post("/backups/restore/run")
async def restore_backups_run(payload: BackupActionRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Restore selected DB backup files to a target."""

    del session
    target = _target_id(payload.target)
    backups = [_validate_backup_name(name) for name in payload.backups]
    if not backups:
        raise HTTPException(status_code=400, detail="Select at least one backup")
    await _assert_known_target(target)
    await _assert_maintenance_available(target)

    async def runner(operation: OperationProgress) -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="pbgui-db-tools-restore-") as tmp:
            staged = await _stage_backup_files(target, backups, Path(tmp), operation)
            install = await _install_db_bundle(target, staged, "restore-backup", operation)
            _log(SERVICE, f"restore backups target={target} backups={backups}", level="INFO")
            return {"ok": True, "target": target, "restored": list(staged.keys()), "source_backups": backups, **install}

    operation = _start_operation("restore-backups", _operation_total("restore-backups", len(backups)), runner)
    return {"operation": operation.to_dict()}


@router.post("/backups/delete")
async def delete_backups(payload: BackupActionRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Delete selected DB backup files from a target."""

    del session
    target = _target_id(payload.target)
    await _assert_known_target(target)
    deleted = await _delete_backup_files(target, payload.backups)
    _log(SERVICE, f"delete backups target={target} backups={deleted}", level="INFO")
    return {"ok": True, "target": target, "deleted": deleted}


@router.get("/sync/jobs")
async def get_sync_jobs(session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """List configured one-way user sync jobs."""

    del session
    _ensure_sync_scheduler()
    _reconcile_sync_worker_jobs()
    with _SYNC_STATE_LOCK:
        jobs = [_sync_job_public(job) for job in sorted(_sync_jobs.values(), key=lambda item: str(item.get("name") or "").lower())]
    return {"jobs": jobs}


@router.post("/sync/safety")
async def sync_safety(payload: SyncJobRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Preview PBData writer conflicts for a sync job."""

    del session
    job = _validate_sync_job_payload(payload)
    await _assert_known_target(str(job.get("source") or "local"))
    users = set(job.get("users") or [])
    target_status: dict[str, Any] = {}
    blocked: dict[str, list[str]] = {}
    for target in job.get("targets") or []:
        await _assert_known_target(str(target))
        status = await _pbdata_active_users(str(target))
        active = {str(item) for item in status.get("active_users") or []}
        hits = sorted(active.intersection(users), key=str.lower)
        target_status[str(target)] = status
        if hits:
            blocked[str(target)] = hits
    conflicts: list[dict[str, Any]] = []
    if job.get("enabled"):
        with _SYNC_STATE_LOCK:
            others = list(_sync_jobs.values())
        for other in others:
            if other.get("id") == job.get("id") or not other.get("enabled"):
                continue
            shared_users = sorted(set(other.get("users") or []).intersection(users), key=str.lower)
            if shared_users and str(other.get("source")) != str(job.get("source")):
                conflicts.append({"job_id": other.get("id"), "job_name": other.get("name"), "source": other.get("source"), "users": shared_users})
    return {"ok": not blocked and not conflicts, "job": job, "targets": target_status, "blocked": blocked, "conflicts": conflicts}


@router.post("/sync/jobs")
async def save_sync_job(payload: SyncJobRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Create or update a one-way row-level user sync job."""

    del session
    _reconcile_sync_worker_jobs()
    job = _validate_sync_job_payload(payload)
    await _validate_sync_job_safety(job)
    with _SYNC_STATE_LOCK:
        existing = _sync_jobs.get(str(job["id"]))
        if existing and existing.get("running"):
            raise HTTPException(status_code=409, detail="Sync job is running")
        _validate_sync_job_conflicts(job)
        if job.get("enabled") and not job.get("next_run"):
            job["next_run"] = _next_sync_run_iso(int(job.get("interval_seconds") or 60))
        _sync_jobs[str(job["id"])] = job
        _save_sync_jobs()
    _ensure_sync_scheduler()
    _log_sync_job(str(job["id"]), "job_saved", name=job.get("name"), source=job.get("source"), targets=job.get("targets"), users=job.get("users"), enabled=job.get("enabled"))
    _log(SERVICE, f"save sync job name={job.get('name')} source={job.get('source')} targets={job.get('targets')} users={job.get('users')} enabled={job.get('enabled')}", level="INFO")
    return {"ok": True, "job": _sync_job_public(job)}


@router.delete("/sync/jobs/{job_id}")
async def delete_sync_job(job_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Delete a configured sync job."""

    del session
    _reconcile_sync_worker_jobs()
    with _SYNC_STATE_LOCK:
        if job_id in _sync_job_locks or bool((_sync_jobs.get(job_id) or {}).get("running")):
            raise HTTPException(status_code=409, detail="Sync job is running")
        removed = _sync_jobs.pop(job_id, None)
        if not removed:
            raise HTTPException(status_code=404, detail="Sync job not found")
        _log_sync_job(job_id, "job_deleted", name=removed.get("name"))
        _save_sync_jobs()
    _log(SERVICE, f"delete sync job name={removed.get('name')}", level="INFO")
    return {"ok": True, "deleted": job_id}


@router.post("/sync/jobs/{job_id}/run")
async def run_sync_job(job_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Queue a persistent sync job and return worker-backed operation progress."""

    del session
    _reconcile_sync_worker_jobs()
    with _SYNC_STATE_LOCK:
        job = _sync_jobs.get(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Sync job not found")
        operation = _dispatch_sync_job(job, manual=True)
    return {"operation": operation}


@router.get("/users")
async def get_users(target: str = "local", session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return users present in a target DB bundle with row counts."""

    del session
    target = _target_id(target)
    return {"target": target, "users": await list_users_for_target(target)}


@router.post("/cleanup/preview")
async def cleanup_preview(payload: CleanupPreviewRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Preview user data cleanup."""

    del session
    users = _clean_users(payload.users)
    target = _target_id(payload.target)
    return {
        "target": target,
        "users": users,
        "cutoff_ms": payload.cutoff_ms,
        "counts": await count_user_rows_for_target(target, users, payload.cutoff_ms),
    }


@router.post("/cleanup/run")
async def cleanup_run(payload: CleanupRunRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Delete user data from a target, with target DB backups."""

    del session
    target = _target_id(payload.target)
    users = _clean_users(payload.users)
    if not users:
        raise HTTPException(status_code=422, detail="Select at least one user")
    cutoff_ms = int(payload.cutoff_ms) if payload.mode == "older" and payload.cutoff_ms is not None else None
    if payload.mode == "older" and cutoff_ms is None:
        raise HTTPException(status_code=422, detail="cutoff_ms is required for older cleanup")
    await _assert_known_target(target)
    await _assert_maintenance_available(target, online_cleanup=True)

    async def runner(operation: OperationProgress) -> dict[str, Any]:
        result = await _maintain_target(target, {"kind": "cleanup", "users": users, "cutoff_ms": cutoff_ms}, operation)
        _log(SERVICE, f"cleanup target={target} users={users} mode={payload.mode} deleted={result['deleted']['total']}", level="INFO")
        return {"target": target, "users": users, **result}

    operation = _start_operation("cleanup", _operation_total("cleanup"), runner)
    return {"operation": operation.to_dict()}


@router.post("/users/copy/preview")
async def copy_users_preview(payload: CopyUsersRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Preview copying selected users between masters."""

    del session
    source = _target_id(payload.source)
    target = _target_id(payload.target)
    users = _clean_users(payload.users)
    if not users:
        raise HTTPException(status_code=422, detail="Select at least one user")
    if source == target:
        raise HTTPException(status_code=400, detail="Source and target must differ")
    return {
        "source": source,
        "target": target,
        "users": users,
        "mode": payload.mode,
        "source_counts": await count_user_rows_for_target(source, users),
        "target_counts": await count_user_rows_for_target(target, users),
    }


@router.post("/users/copy/run")
async def copy_users_run(payload: CopyUsersRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Copy selected users between masters."""

    del session
    source = _target_id(payload.source)
    target = _target_id(payload.target)
    users = _clean_users(payload.users)
    if source == target:
        raise HTTPException(status_code=400, detail="Source and target must differ")
    await _assert_known_target(source)
    await _assert_known_target(target)
    await _assert_maintenance_available(target)

    async def runner(operation: OperationProgress) -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="pbgui-db-tools-copy-") as tmp:
            tmp_path = Path(tmp)
            source_paths = await _stage_db_bundle(source, tmp_path, "source", operation)
            result = await _maintain_target(target, {"kind": "copy", "users": users, "mode": payload.mode,
                                                      "staged": source_paths}, operation)
            _log(SERVICE, f"copy users source={source} target={target} users={users} mode={payload.mode} inserted={result['copied']['inserted']}", level="INFO")
            return {"source": source, "target": target, "users": users, **result}

    operation = _start_operation(
        "copy-users",
        _operation_total("copy-users", replace=payload.mode == "replace", remote_target=target != "local"),
        runner,
    )
    return {"operation": operation.to_dict()}


@router.post("/database/copy/preview")
async def copy_database_preview(payload: CopyDatabaseRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Preview full DB copy between masters."""

    del session
    source = _target_id(payload.source)
    target = _target_id(payload.target)
    if source == target:
        raise HTTPException(status_code=400, detail="Source and target must differ")
    with tempfile.TemporaryDirectory(prefix="pbgui-db-tools-full-preview-") as tmp:
        source_paths = await _stage_db_bundle(source, Path(tmp), "source")
        files = []
        for db_name in DB_FILE_NAMES:
            files.append({"name": db_name, "size": source_paths[db_name].stat().st_size})
        return {"source": source, "target": target, "files": files, "backup_required": True}


@router.post("/database/copy/run")
async def copy_database_run(payload: CopyDatabaseRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Copy both PBGui DB files from source to target."""

    del session
    source = _target_id(payload.source)
    target = _target_id(payload.target)
    if source == target:
        raise HTTPException(status_code=400, detail="Source and target must differ")
    await _assert_known_target(source)
    await _assert_known_target(target)
    await _assert_maintenance_available(target)

    async def runner(operation: OperationProgress) -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="pbgui-db-tools-full-") as tmp:
            source_paths = await _stage_db_bundle(source, Path(tmp), "source", operation)
            install = await _install_db_bundle(target, source_paths, "full-db-copy", operation)
            _log(SERVICE, f"copy full database source={source} target={target}", level="INFO")
            return {"ok": True, "source": source, "target": target, **install}

    operation = _start_operation("copy-database", _operation_total("copy-database"), runner)
    return {"operation": operation.to_dict()}


@router.get("/dashboards")
async def get_dashboards(target: str = "local", session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """List dashboards and templates for a master target."""

    del session
    target = _target_id(target)
    return {
        "target": target,
        "dashboards": await _list_json_items(target, False),
        "templates": await _list_json_items(target, True),
    }


@router.post("/dashboards/copy/preview")
async def copy_dashboards_preview(payload: DashboardCopyRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Preview dashboard/template copy."""

    del session
    source = _target_id(payload.source)
    target = _target_id(payload.target)
    if source == target:
        raise HTTPException(status_code=400, detail="Source and target must differ")
    dashboards = [_validate_item_name(name, "dashboard") for name in payload.dashboards]
    templates = [_validate_item_name(name, "template") for name in payload.templates]
    target_dashboards = set(await _list_json_items(target, False))
    target_templates = set(await _list_json_items(target, True))
    return {
        "source": source,
        "target": target,
        "mode": payload.mode,
        "dashboards": {"selected": dashboards, "existing": sorted(set(dashboards) & target_dashboards)},
        "templates": {"selected": templates, "existing": sorted(set(templates) & target_templates)},
    }


@router.post("/dashboards/copy/run")
async def copy_dashboards_run(payload: DashboardCopyRequest, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Copy selected dashboards and templates between masters."""

    del session
    source = _target_id(payload.source)
    target = _target_id(payload.target)
    if source == target:
        raise HTTPException(status_code=400, detail="Source and target must differ")
    dashboards = [_validate_item_name(item, "dashboard") for item in payload.dashboards]
    templates = [_validate_item_name(item, "template") for item in payload.templates]
    await _assert_known_target(source)
    await _assert_known_target(target)

    async def runner(operation: OperationProgress) -> dict[str, Any]:
        overwrite = payload.mode == "replace_all"
        results: dict[str, dict[str, str]] = {"dashboards": {}, "templates": {}}
        operation.advance("Validated dashboard copy targets", {"source": source, "target": target})
        for name in dashboards:
            operation.set_current(f"Copy dashboard {name}")
            content = await _read_json_item(source, name, False)
            if content is None:
                results["dashboards"][name] = "missing_source"
                operation.advance(f"Dashboard missing on source: {name}", {"status": "missing_source"})
                continue
            status = await _write_json_item(target, name, False, content, overwrite, "dashboard")
            results["dashboards"][name] = status
            operation.advance(f"Copied dashboard {name}", {"status": status})
        for name in templates:
            operation.set_current(f"Copy template {name}")
            content = await _read_json_item(source, name, True)
            if content is None:
                results["templates"][name] = "missing_source"
                operation.advance(f"Template missing on source: {name}", {"status": "missing_source"})
                continue
            status = await _write_json_item(target, name, True, content, overwrite, "template")
            results["templates"][name] = status
            operation.advance(f"Copied template {name}", {"status": status})
        _log(SERVICE, f"copy dashboards source={source} target={target} mode={payload.mode}", level="INFO")
        return {"ok": True, "source": source, "target": target, "results": results}

    operation = _start_operation("copy-dashboards", _operation_total("copy-dashboards", len(dashboards) + len(templates)), runner)
    return {"operation": operation.to_dict()}
