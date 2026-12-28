"""Exact Linux process identities and race-resistant signalling helpers."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import errno
import json
import os
from pathlib import Path
import signal
import time

import psutil

from backend.core.secure_files import atomic_write_private_text
from backend.services.linux_process_identity import capture_identity_fields, valid_kernel_proof


_CREATE_TIME_TOLERANCE = 0.01
_PIDFD_FALLBACK_ERRNOS = {
    errno.EACCES,
    errno.EINVAL,
    errno.ENOSYS,
    errno.EPERM,
    getattr(errno, "ENOTSUP", errno.EINVAL),
    getattr(errno, "EOPNOTSUPP", errno.EINVAL),
}


class ExactProcessSignalError(RuntimeError):
    """Raised when an exact live process could not be signalled safely."""


@dataclass(frozen=True, order=True)
class ProcessIdentity:
    """PID plus kernel process creation time."""

    pid: int
    create_time: float
    boot_id: str | None = field(default=None, compare=False)
    start_ticks: int | None = field(default=None, compare=False)


def process_identity(pid: int) -> ProcessIdentity | None:
    """Return the current identity for a positive PID, or None after exit."""
    try:
        process = psutil.Process(int(pid))
        return ProcessIdentity(pid=int(pid), create_time=float(process.create_time()),
                               **capture_identity_fields(int(pid)))
    except (psutil.NoSuchProcess, ProcessLookupError):
        return None
    except (psutil.Error, OSError, IndexError, UnicodeError, ValueError) as exc:
        raise ExactProcessSignalError('Process identity is unavailable; owner retained') from exc


def identities_match(left: ProcessIdentity | None, right: ProcessIdentity | None) -> bool:
    """Return whether two snapshots identify the same process lifetime."""
    if not left or not right or left.pid != right.pid:
        return False
    left_proof = left.boot_id is not None or left.start_ticks is not None
    right_proof = right.boot_id is not None or right.start_ticks is not None
    if (left_proof and not valid_kernel_proof(asdict(left))
            or right_proof and not valid_kernel_proof(asdict(right))):
        return False
    if left_proof and right_proof:
        return bool(valid_kernel_proof(asdict(left)) and valid_kernel_proof(asdict(right))
                    and left.boot_id == right.boot_id
                    and left.start_ticks == right.start_ticks)
    return abs(left.create_time - right.create_time) < _CREATE_TIME_TOLERANCE



def exact_process_alive(identity: ProcessIdentity) -> bool:
    """Return whether the exact process lifetime still owns its PID."""
    return identities_match(process_identity(identity.pid), identity)


def identity_path(pid_file: Path) -> Path:
    """Return the private sidecar used beside a compatibility numeric PID file."""
    pid_file = Path(pid_file)
    return pid_file.with_name(f"{pid_file.name}.identity.json")


def write_process_identity(pid_file: Path, identity: ProcessIdentity) -> None:
    """Atomically persist an exact identity without changing numeric PID consumers."""
    value = asdict(identity)
    if identity.boot_id is None and identity.start_ticks is None:
        value.pop("boot_id"); value.pop("start_ticks")
    atomic_write_private_text(identity_path(pid_file), json.dumps(value, indent=4, sort_keys=True) + "\n")


def read_process_identity(pid_file: Path) -> ProcessIdentity | None:
    """Read persisted identity, distinguishing corrupt modern proof from an absent sidecar."""
    modern = False
    try:
        value = json.loads(identity_path(pid_file).read_text(encoding="utf-8"))
        modern = isinstance(value, dict) and ('boot_id' in value or 'start_ticks' in value)
        if modern and not valid_kernel_proof(value):
            raise ExactProcessSignalError('Invalid persisted kernel process identity; owner retained')
        identity = ProcessIdentity(pid=int(value["pid"]), create_time=float(value["create_time"]),
                                   boot_id=value.get("boot_id"), start_ticks=value.get("start_ticks"))
        if identity.pid <= 1 or identity.create_time <= 0:
            if modern:
                raise ExactProcessSignalError('Invalid persisted process metadata; owner retained')
            return None
        return identity
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
        if modern:
            raise ExactProcessSignalError('Invalid persisted process metadata; owner retained') from exc
        return None


def clear_process_identity(pid_file: Path, expected: ProcessIdentity | None = None) -> bool:
    """Remove a sidecar only when it still names the expected process lifetime."""
    path = identity_path(pid_file)
    if expected is not None and not identities_match(read_process_identity(pid_file), expected):
        return False
    path.unlink(missing_ok=True)
    return True


def signal_exact_process(identity: ProcessIdentity, signum: int) -> bool:
    """Signal only one process lifetime, preferring pidfd and safely falling back."""
    if not exact_process_alive(identity):
        return False

    pidfd_open = getattr(os, "pidfd_open", None)
    pidfd_send_signal = getattr(signal, "pidfd_send_signal", None)
    if pidfd_open is not None and pidfd_send_signal is not None:
        try:
            pidfd = pidfd_open(identity.pid, 0)
        except OSError as exc:
            if exc.errno == errno.ESRCH:
                return False
            if exc.errno not in _PIDFD_FALLBACK_ERRNOS:
                _raise_if_still_alive(identity, exc)
                return False
        else:
            try:
                if not exact_process_alive(identity):
                    return False
                try:
                    pidfd_send_signal(pidfd, signum, None, 0)
                    return True
                except OSError as exc:
                    if exc.errno == errno.ESRCH:
                        return False
                    if exc.errno not in _PIDFD_FALLBACK_ERRNOS:
                        _raise_if_still_alive(identity, exc)
                        return False
            finally:
                os.close(pidfd)

    try:
        process = psutil.Process(identity.pid)
        current = ProcessIdentity(identity.pid, float(process.create_time()),
                                  **(capture_identity_fields(identity.pid) if identity.boot_id is not None or identity.start_ticks is not None else {}))
        if not identities_match(current, identity):
            return False
        process.send_signal(signum)
        return True
    except (psutil.NoSuchProcess, ProcessLookupError):
        return False
    except (psutil.Error, OSError, ValueError, IndexError, UnicodeError) as exc:
        _raise_if_still_alive(identity, exc)
        return False


def wait_for_exact_process_exit(
    identity: ProcessIdentity,
    timeout: float,
    *,
    poll_interval: float = 0.05,
) -> bool:
    """Wait a bounded interval for one exact process lifetime to end."""
    deadline = time.monotonic() + max(0.0, float(timeout))
    while exact_process_alive(identity):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(max(0.01, poll_interval), remaining))
    return True


def _raise_if_still_alive(identity: ProcessIdentity, cause: BaseException) -> None:
    """Turn a failed signal against a still-live exact owner into a conflict."""
    try:
        process = psutil.Process(identity.pid)
        current = process_identity(identity.pid)
        still_alive = identities_match(current, identity) if current else psutil.pid_exists(identity.pid)
    except (psutil.NoSuchProcess, ProcessLookupError):
        still_alive = False
    except (psutil.Error, OSError, ValueError):
        still_alive = psutil.pid_exists(identity.pid)
    if still_alive:
        raise ExactProcessSignalError(
            f"Exact process PID {identity.pid} (created {identity.create_time:.6f}) remains alive after signal failure: {cause}"
        ) from cause
