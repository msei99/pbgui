"""Cross-version slot arbitration for PB7/PB8/PB9 backtest launches."""

from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path

import psutil
from backend.services.linux_process_identity import (capture_identity_fields, identity_fields, process_record_matches, ProcessIdentityUncertain)

from backend.core.file_lock import advisory_file_lock
from backend.core.pbgui_purefunc import PBGDIR
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory

_PENDING_TTL_SECONDS = 180.0


def _state_root() -> Path:
    return Path(PBGDIR) / "data" / "locks"


def _state_path() -> Path:
    return _state_root() / "backtest-autostart.json"


def _lock_target() -> Path:
    return _state_root() / "backtest-autostart"


def _read_claims() -> list[dict]:
    path = _state_path()
    if not path.exists():
        return []
    if path.is_symlink() or not path.is_file():
        raise RuntimeError("Backtest autostart state is not a regular managed file")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Failed to read backtest autostart state: {exc}") from exc
    return [item for item in payload if isinstance(item, dict)] if isinstance(payload, list) else []


def _write_claims(claims: list[dict]) -> None:
    path = _state_path()
    if not claims:
        path.unlink(missing_ok=True)
        return
    atomic_write_private_text(path, json.dumps(claims, indent=4) + "\n")


def _process_matches(payload: dict) -> bool:
    try:
        pid = int(payload.get("pid") or 0)
        create_time = float(payload.get("create_time") or 0.0)
        process = psutil.Process(pid)
        command = [str(part) for part in process.cmdline()]
        markers = [str(marker) for marker in payload.get("command_markers") or [] if str(marker)]
        return bool(markers) and all(marker in command for marker in markers) and process_record_matches(payload, process)
    except (psutil.AccessDenied, OSError) as exc:
        raise ProcessIdentityUncertain('Process evidence is unavailable') from exc
    except (ValueError, TypeError, psutil.NoSuchProcess, psutil.ZombieProcess):
        return False


def _claim_is_active(payload: dict) -> bool:
    if payload.get("state") == "running":
        try:
            return _process_matches(payload)
        except ProcessIdentityUncertain:
            return True  # Keep the slot while identity evidence is unavailable.
    if payload.get("state") != "pending":
        return False
    try:
        claimed_at = float(payload.get("claimed_at") or 0.0)
        owner_pid = int(payload.get("owner_pid") or 0)
        owner_create_time = float(payload.get("owner_create_time") or 0.0)
        owner = psutil.Process(owner_pid)
        return time.time() - claimed_at < _PENDING_TTL_SECONDS and process_record_matches(payload, owner, 'owner_')
    except (ProcessIdentityUncertain, psutil.AccessDenied, OSError):
        return True
    except (ValueError, TypeError, psutil.NoSuchProcess, psutil.ZombieProcess):
        return False


def _belongs_to_pbgui(process, command: list[str], native_runner: bool) -> bool:
    """Associate an untracked launch with this checkout, never just its bot path."""
    root = Path(PBGDIR).resolve()

    def absolute(argument: str) -> Path:
        """Resolve relative command paths against their process, not this API."""
        path = Path(argument)
        return (path if path.is_absolute() else Path(process.cwd()) / path).resolve()

    if native_runner:
        return any(
            absolute(argument) == root / Path(argument).name
            for argument in command
            if Path(argument).name.lower() in {"pb8_backtest_runner.py", "pb9_backtest_runner.py"}
        )
    for index, argument in enumerate(command[:-1]):
        if Path(argument).name.lower() == "backtest.py":
            config = command[index + 1]
            if Path(config).suffix.lower() == ".json" and absolute(config).is_relative_to(root):
                return True
    # Legacy PB7 launches may use an external archive config. Associate those
    # with their actual PBGui coordinator; separate GUIs can share one PB7 tree.
    for parent in process.parents()[:3]:
        if Path(parent.cwd()).resolve() != root:
            continue
        args = parent.cmdline()
        if "PBApiServer:app" in args or any(
            Path(argument).name in {"PBApiServer.py", "PBGBacktests.py"} for argument in args
        ):
            return True
    return False


def _managed_processes() -> dict[int, float]:
    """Find this PBGui installation's untracked PB7/PB8/PB9 backtests."""
    active = {}
    for process in psutil.process_iter(["pid", "create_time", "cmdline"]):
        try:
            command = [str(part) for part in process.info.get("cmdline") or []]
            names = [Path(part).name.lower() for part in command]
            is_pb7 = "backtest.py" in names
            is_pb8 = any(name in names for name in ("pb8_backtest_runner.py", "pb9_backtest_runner.py")) and "backtest" in command
            if (is_pb7 or is_pb8) and _belongs_to_pbgui(process, command, is_pb8):
                active[int(process.info["pid"])] = float(process.info["create_time"])
        except (OSError, ValueError, TypeError, psutil.NoSuchProcess, psutil.ZombieProcess):
            continue
    return active


def _active_state() -> tuple[list[dict], int]:
    claims = [claim for claim in _read_claims() if _claim_is_active(claim)]
    tracked_pids = {int(claim["pid"]) for claim in claims if claim.get("state") == "running" and claim.get("pid")}
    untracked_processes = {pid: created for pid, created in _managed_processes().items() if pid not in tracked_pids}
    for claim in claims:
        if claim.get('state') != 'pending' or not claim.get('command_markers'):
            continue
        for pid, created in list(untracked_processes.items()):
            try:
                matched = _process_matches({**claim, 'pid': pid, 'create_time': created})
            except ProcessIdentityUncertain:
                continue
            if matched:
                del untracked_processes[pid]
                break
    return claims, len(claims) + len(untracked_processes)


def available_backtest_slots(limit: int) -> int:
    """Estimate free shared slots. Only a claim authorizes a launch."""
    ensure_private_directory(_state_root())
    with advisory_file_lock(_lock_target()):
        _, active = _active_state()
        return max(0, limit - active)


def claim_backtest_slot(version: str, job_id: str, limit: int, *, command_markers: list[str] | None = None) -> bool:
    """Reserve one shared automatic backtest slot across PB7, PB8 and PB9."""
    ensure_private_directory(_state_root())
    with advisory_file_lock(_lock_target()):
        claims, active_count = _active_state()
        if active_count >= max(1, int(limit)):
            _write_claims(claims)
            return False
        owner = psutil.Process(os.getpid())
        claims.append(
            {
                "state": "pending",
                "version": str(version),
                "job_id": str(job_id),
                "claimed_at": time.time(),
                "command_markers": list(command_markers or []),
                "owner_pid": os.getpid(),
                "owner_create_time": owner.create_time(),
            **{"owner_" + key: value for key, value in capture_identity_fields(owner.pid).items()},
            }
        )
        _write_claims(claims)
        return True


def publish_backtest_process(
    version: str,
    job_id: str,
    pid: int,
    create_time: float,
    command_markers: list[str],
    *, identity: dict | None = None,
) -> None:
    """Publish the verified process identity for a pending slot claim."""
    ensure_private_directory(_state_root())
    with advisory_file_lock(_lock_target()):
        claims, _active_count = _active_state()
        index = next(
            (
                idx
                for idx, claim in enumerate(claims)
                if claim.get("state") == "pending"
                and claim.get("version") == version
                and claim.get("job_id") == job_id
            ),
            None,
        )
        if index is None:
            raise RuntimeError("Backtest autostart claim ownership changed before launch publication")
        payload = {
            "state": "running",
            "version": str(version),
            "job_id": str(job_id),
            "pid": int(pid),
            "create_time": float(create_time),
            "command_markers": [str(marker) for marker in command_markers],
            "published_at": time.time(),
            **identity_fields(identity or {}),
        }
        if not _process_matches(payload):
            raise RuntimeError("Automatic backtest process identity could not be verified")
        claims[index] = payload
        _write_claims(claims)


def release_backtest_slot(version: str, job_id: str) -> None:
    """Release a failed pending claim without disturbing other running jobs."""
    ensure_private_directory(_state_root())
    with advisory_file_lock(_lock_target()):
        claims, _active_count = _active_state()
        claims = [
            claim
            for claim in claims
            if not (claim.get("version") == version and claim.get("job_id") == job_id)
        ]
        _write_claims(claims)


class BacktestQueueWorker:
    """Share API-controller lifecycle while native launchers own independent jobs."""

    def __init__(self, name):
        self._name = name
        self._task = None
        self._running = False

    def start(self):
        """Start at most one controller in the current API event loop."""
        if self._task is None or self._task.done():
            self._running = True
            self._task = asyncio.create_task(self._loop(), name=self._name)

    async def stop(self):
        """Drain owned scans/launch preparation without stopping published jobs."""
        self._running = False
        task = self._task
        if task is None:
            return
        if not task.done() and not task.cancelling():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        if self._task is task:
            self._task = None

    async def run_sync(self, function, *args):
        """Join a started executor job even if the controller is cancelled."""
        task = asyncio.create_task(asyncio.to_thread(function, *args), name=self._name + '-operation')
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await asyncio.gather(task, return_exceptions=True)
            raise
