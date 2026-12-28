from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from typing import Any
from uuid import uuid4

from backend.market.market_data import get_market_data_root_dir
from backend.core.file_lock import advisory_file_lock
from backend.core.secure_files import read_regular_file_nofollow
from backend.core.logging_helpers import human_log as _log

SERVICE = "TaskQueue"


def _task_queue_lock():
    """Return the global task queue transaction lock."""
    return advisory_file_lock(get_tasks_root_dir() / ".queue")


def _serialized_task_write(func):
    """Hold the queue lock across a complete task state transition."""
    @wraps(func)
    def wrapped(*args, **kwargs):
        with _task_queue_lock():
            return func(*args, **kwargs)

    return wrapped


def _atomic_write_json(path: Path, obj: dict[str, Any]) -> None:
    with _task_queue_lock():
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(obj, indent=2, sort_keys=True))
            f.flush()
            os.fsync(f.fileno())  # ensure bytes hit disk before rename
        os.replace(tmp, path)


def get_tasks_root_dir() -> Path:
    """Keep queue files and the transaction lock under the market data root."""
    root = get_market_data_root_dir() / "_tasks"
    if root.is_symlink():
        raise ValueError("Job queue root must not be a symlink")
    return root


TASK_STATES = ("pending", "running", "done", "failed")


def normalize_task_state(state: str) -> str:
    """Accept only queue states, never caller-supplied paths."""
    normalized = state.strip().lower() if isinstance(state, str) else ""
    if normalized not in TASK_STATES:
        raise ValueError("Invalid job state")
    return normalized


def get_task_state_dir(state: str) -> Path:
    """Validate the state before accessing the queue."""
    state = normalize_task_state(state)
    path = get_tasks_root_dir() / state
    if path.is_symlink():
        raise ValueError("Job state directory must not be a symlink")
    return path


def get_job_log_path(job_id: str) -> Path:
    """Return the path of the per-job log file (may not exist yet).

    Files live in data/logs/jobs/ to avoid cluttering the main logs directory.
    The WebSocket server is configured to serve this subdirectory.
    """
    from backend.core.pbgui_purefunc import PBGDIR
    return Path(PBGDIR) / "data" / "logs" / "jobs" / f"{str(job_id).strip()}.log"


def ensure_task_dirs() -> None:
    for s in TASK_STATES:
        get_task_state_dir(s).mkdir(parents=True, exist_ok=True)


@dataclass
class EnqueueResult:
    job_id: str
    path: str


@dataclass
class UniqueEnqueueResult:
    """Result from an idempotent active-job enqueue."""

    job_id: str
    path: str
    created: bool


@_serialized_task_write
def enqueue_job(*, job_type: str, payload: dict[str, Any], exchange: str = "") -> EnqueueResult:
    ensure_task_dirs()
    jid = f"{int(time.time())}-{uuid4().hex[:10]}"
    job = {
        "id": jid,
        "type": str(job_type).strip(),
        "exchange": str(exchange).strip().lower(),
        "created_ts": int(time.time()),
        "updated_ts": int(time.time()),
        "payload": payload or {},
        "status": "pending",
        "progress": {},
        "error": "",
    }
    path = get_task_state_dir("pending") / f"{jid}.json"
    _atomic_write_json(path, job)
    return EnqueueResult(job_id=jid, path=str(path))


@_serialized_task_write
def enqueue_unique_job(
    *,
    job_type: str,
    payload: dict[str, Any],
    exchange: str = "",
    dedupe_key: str,
    states: tuple[str, ...] = ("pending", "running"),
) -> UniqueEnqueueResult:
    """Enqueue one active job for a stable dedupe key."""
    ensure_task_dirs()
    key = str(dedupe_key or "").strip()
    if not key:
        raise ValueError("dedupe_key is required")
    allowed_states = tuple(state for state in states if state in {"pending", "running", "done", "failed"})
    if not allowed_states:
        raise ValueError("At least one valid dedupe state is required")
    for path in _iter_job_paths(list(allowed_states)):
        try:
            job = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(job, dict) and str(job.get("dedupe_key") or "") == key:
            return UniqueEnqueueResult(
                job_id=str(job.get("id") or path.stem),
                path=str(path),
                created=False,
            )

    jid = f"{int(time.time())}-{uuid4().hex[:10]}"
    job = {
        "id": jid,
        "type": str(job_type).strip(),
        "exchange": str(exchange).strip().lower(),
        "created_ts": int(time.time()),
        "updated_ts": int(time.time()),
        "payload": payload or {},
        "dedupe_key": key,
        "status": "pending",
        "progress": {},
        "error": "",
    }
    path = get_task_state_dir("pending") / f"{jid}.json"
    _atomic_write_json(path, job)
    return UniqueEnqueueResult(job_id=jid, path=str(path), created=True)


@_serialized_task_write
def enqueue_running_job(*, job_type: str, payload: dict[str, Any], exchange: str = "", manual_parallel: bool = True) -> EnqueueResult:
    """Create a job directly in running/ for an immediate one-shot worker."""

    ensure_task_dirs()
    jid = f"{int(time.time())}-{uuid4().hex[:10]}"
    job = {
        "id": jid,
        "type": str(job_type).strip(),
        "exchange": str(exchange).strip().lower(),
        "created_ts": int(time.time()),
        "updated_ts": int(time.time()),
        "payload": payload or {},
        "status": "running",
        "progress": {},
        "error": "",
        "manual_parallel": bool(manual_parallel),
        "run_requested": False,
        "run_requested_ts": 0,
    }
    path = get_task_state_dir("running") / f"{jid}.json"
    _atomic_write_json(path, job)
    return EnqueueResult(job_id=jid, path=str(path))


def list_jobs(
    *,
    states: list[str] | None = None,
    limit: int = 50,
    job_types: list[str] | None = None,
) -> list[dict[str, Any]]:
    states = [normalize_task_state(state) for state in (states or TASK_STATES)]
    ensure_task_dirs()
    allowed_types = {str(value or "").strip().lower() for value in (job_types or []) if str(value or "").strip()}
    out: list[dict[str, Any]] = []
    for s in states:
        d = get_task_state_dir(s)
        if not d.is_dir():
            continue
        for p in sorted(d.glob("*.json"), key=lambda x: x.name, reverse=True):
            try:
                obj = json.loads(read_regular_file_nofollow(p, get_tasks_root_dir()))
                if isinstance(obj, dict):
                    if allowed_types and str(obj.get("type") or "").strip().lower() not in allowed_types:
                        continue
                    obj["_path"] = str(p)
                    out.append(obj)
            except Exception:
                continue
            if limit and len(out) >= int(limit):
                return out
    return out


def get_job_by_id(job_id: str) -> dict[str, Any] | None:
    """Read one job under the transition lock without scanning queue history."""
    jid = str(job_id or "")
    if any(ord(char) < 32 or ord(char) == 127 for char in jid):
        return None
    jid = jid.strip()
    if not jid or jid in {".", ".."} or any(char in jid for char in "/\\"):
        return None
    root = get_tasks_root_dir()
    if not root.exists():
        return None
    with _task_queue_lock():
        for state in ("pending", "running", "done", "failed"):
            path = get_task_state_dir(state) / f"{jid}.json"
            try:
                if not path.exists():
                    continue
                obj = json.loads(read_regular_file_nofollow(path, root))
            except (OSError, ValueError, RuntimeError) as exc:
                _log(SERVICE, f"Could not read job in {state}: {type(exc).__name__}", level="WARNING")
                continue
            if isinstance(obj, dict) and str(obj.get("id", "")).strip() == jid:
                obj["_path"] = str(path)
                return obj
    return None


def _iter_job_paths(states: list[str]) -> list[Path]:
    ensure_task_dirs()
    out: list[Path] = []
    for s in states:
        d = get_task_state_dir(s)
        if not d.is_dir():
            continue
        files = (p for p in d.glob("*.json") if not p.is_symlink())
        out.extend(sorted(files, key=lambda p: p.name, reverse=True))
    return out


@_serialized_task_write
def request_cancel_job(job_id: str, *, reason: str = "cancel requested") -> bool:
    """Mark a job for cancellation.

    Cooperative: the worker checks the flag between chunks.
    Returns True if a matching job file was found and updated.
    """

    jid = str(job_id or "").strip()
    if not jid:
        return False

    for p in _iter_job_paths(["pending", "running"]):
        if p.stem != jid:
            continue

        def mut(o: dict[str, Any]) -> None:
            o["cancel_requested"] = True
            if str(o.get("status") or "").strip().lower() in {"pending", "running"}:
                o["status"] = "cancelling"
            pr = o.get("progress")
            pr = pr if isinstance(pr, dict) else {}
            pr["cancel_reason"] = str(reason or "cancel requested")
            o["progress"] = pr

        update_job_file(p, mutate=mut)
        return True
    return False


@_serialized_task_write
def request_run_job(job_id: str) -> bool:
    """Request that one pending job starts with manual priority.

    The worker keeps its normal FIFO slot per job type, but a manual run request
    may open one additional same-type slot so one extra job can run in parallel.
    Returns True if a matching pending job was found and marked.
    """

    jid = str(job_id or "").strip()
    if not jid:
        return False

    for p in _iter_job_paths(["pending"]):
        if p.stem != jid:
            continue
        try:
            obj = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return False
        if str(obj.get("status") or "").strip().lower() != "pending":
            return False

        update_job_file(
            p,
            mutate=lambda o: o.update(
                {"run_requested": True, "run_requested_ts": int(time.time())}
            ),
        )
        return True
    return False


@_serialized_task_write
def force_fail_job(job_id: str, *, error: str = "cancelled") -> bool:
    """Immediately mark job failed and move it to failed/.

    Use when you want an immediate UI effect and/or after killing the worker.
    Returns True if a matching job file was found and moved.
    """

    jid = str(job_id or "").strip()
    if not jid:
        return False

    for p in _iter_job_paths(["pending", "running"]):
        if p.stem != jid:
            continue

        update_job_file(
            p,
            mutate=lambda o: o.update(
                {
                    "status": "failed",
                    "error": str(error or "cancelled"),
                    "cancel_requested": True,
                }
            ),
        )
        try:
            move_job_file(p, "failed")
        except Exception:
            return False
        return True
    return False


@_serialized_task_write
def retry_failed_job(job_id: str) -> bool:
    """Move a failed job back to pending for retry.

    Returns True if a failed job with the given id was found and moved.
    """

    jid = str(job_id or "").strip()
    if not jid:
        return False

    for p in _iter_job_paths(["failed"]):
        if p.stem != jid:
            continue

        def mut(o: dict[str, Any]) -> None:
            o["status"] = "pending"
            o["error"] = ""
            o["cancel_requested"] = False
            o["run_requested"] = False
            o["run_requested_ts"] = 0
            o["progress"] = {}

        update_job_file(p, mutate=mut)
        try:
            move_job_file(p, "pending")
        except Exception:
            return False
        return True
    return False


@_serialized_task_write
def requeue_done_job(job_id: str) -> bool:
    """Create a new pending job with the same payload as a done job.

    The done job is kept intact (history preserved).
    Returns True if a done job with the given id was found and a new job was created.
    """
    jid = str(job_id or "").strip()
    if not jid:
        return False

    for p in _iter_job_paths(["done"]):
        if p.stem != jid:
            continue
        try:
            original = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return False
        payload = original.get("payload") if isinstance(original.get("payload"), dict) else {}
        job_type = str(original.get("type") or "").strip()
        exchange = str(original.get("exchange") or "").strip()
        if not job_type:
            return False
        enqueue_job(job_type=job_type, payload=payload, exchange=exchange)
        return True
    return False


@_serialized_task_write
def delete_job(job_id: str, *, states: list[str] | None = None) -> bool:
    """Delete a job file from selected states.

    By default, only non-running states are searched.
    Returns True if the job file was found and removed.
    """

    jid = str(job_id or "").strip()
    if not jid:
        return False

    with _task_queue_lock():
        search_states = states or ["pending", "done", "failed"]
        for p in _iter_job_paths(search_states):
            if p.stem != jid:
                continue
            try:
                p.unlink(missing_ok=True)  # type: ignore[arg-type]
                get_job_log_path(jid).unlink(missing_ok=True)
                return True
            except Exception:
                try:
                    if p.exists():
                        p.unlink()
                    get_job_log_path(jid).unlink(missing_ok=True)
                    return True
                except Exception:
                    return False
    return False


@_serialized_task_write
def delete_jobs_by_ids(job_ids: list[str], *, states: list[str] | None = None) -> int:
    """Delete multiple jobs and return number of successfully deleted files."""

    ids = [str(x).strip() for x in (job_ids or []) if str(x).strip()]
    if not ids:
        return 0

    deleted = 0
    for jid in ids:
        if delete_job(jid, states=states):
            deleted += 1
    return deleted


def move_job_file(src: Path, dst_state: str) -> Path:
    with _task_queue_lock():
        ensure_task_dirs()
        dst = get_task_state_dir(dst_state) / src.name
        os.replace(src, dst)
        return dst


def update_job_file(path: Path, *, mutate: callable) -> None:
    with _task_queue_lock():
        try:
            obj = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(obj, dict):
                return
        except Exception:
            return

        try:
            mutate(obj)
        except Exception:
            return

        obj["updated_ts"] = int(time.time())
        _atomic_write_json(path, obj)


def get_worker_pid_path() -> Path:
    return get_tasks_root_dir() / "worker.pid"


def is_pid_running(pid: int) -> bool:
    if pid <= 1:
        return False
    try:
        os.kill(pid, 0)
        return True
    except Exception:
        return False


def read_worker_pid() -> int | None:
    p = get_worker_pid_path()
    if not p.exists():
        return None
    try:
        return int(p.read_text(encoding="utf-8").strip())
    except Exception:
        return None


def write_worker_pid(pid: int) -> None:
    get_worker_pid_path().parent.mkdir(parents=True, exist_ok=True)
    get_worker_pid_path().write_text(str(int(pid)), encoding="utf-8")


def clear_worker_pid() -> None:
    try:
        get_worker_pid_path().unlink(missing_ok=True)  # type: ignore[arg-type]
    except Exception:
        try:
            if get_worker_pid_path().exists():
                get_worker_pid_path().unlink()
        except Exception:
            pass
