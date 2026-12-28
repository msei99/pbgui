"""
Async Log Streamer — replaces master/log_streamer.py.

All operations are async coroutines running on the FastAPI event loop.
Uses ``AsyncSSHPool`` for remote SSH commands (no threads, no paramiko).
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
import stat
import subprocess
import time
from collections import deque
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Optional

from backend.core.file_lock import advisory_file_lock
from backend.core.secure_files import private_directory_at
from master.async_pool import AsyncSSHPool, remote_path_join, remote_shell_path
from backend.core.logging_helpers import canonical_log_lock_target, human_log as _log
from backend.core.pbgui_purefunc import pb7dir, pb8dir

SERVICE = "VPSMonitor"


# ── Known log file locations ─────────────────────────────────

SERVICE_LOGS: dict[str, str] = {
    "PBCluster": "data/logs/PBCluster.log",
    "PBRun":     "data/logs/PBRun.log",
    "PBCoinData": "data/logs/PBCoinData.log",
    "PBData":    "data/logs/PBData.log",
    "PBGui":     "data/logs/PBGui.log",
    "PBApiServer": "data/logs/PBApiServer.log",
    "VPSMonitor": "data/logs/VPSMonitor.log",
    "VPSManagerApi": "data/logs/VPSManagerApi.log",
}

MAX_REMOTE_LOG_LINES = 50_000
MAX_LOCAL_LOG_PARTIAL_BYTES = MAX_REMOTE_LOG_LINES
_REMOTE_LOG_FILE_RE = re.compile(r"^[^/\\\x00]+\.log(?:\.\d+)?$")


def normalize_remote_log_lines(value: object, default: int = 200) -> int:
    """Return a safe line count for remote shell log commands."""
    raw = default if value is None else value
    if isinstance(raw, bool):
        raise ValueError("lines must be an integer")
    if isinstance(raw, int):
        lines = raw
    elif isinstance(raw, str) and raw.strip().isdecimal():
        lines = int(raw.strip())
    else:
        raise ValueError("lines must be an integer")
    if lines < 0 or lines > MAX_REMOTE_LOG_LINES:
        raise ValueError(f"lines must be between 0 and {MAX_REMOTE_LOG_LINES}")
    return lines


def _validate_remote_log_instance_name(value: object) -> str:
    """Return a bot instance name which cannot escape its log directory."""
    name = str(value or "").strip()
    if (not name or len(name) > 255 or name in {".", ".."}
            or "/" in name or "\\" in name or "\x00" in name
            or any(ord(char) < 32 or ord(char) == 127 for char in name)):
        raise ValueError("Invalid bot instance name")
    return name


def _validate_remote_log_path(value: object) -> str:
    """Return a normalized log path restricted to supported remote log roots."""
    raw = str(value or "").strip()
    if not raw or raw.startswith(("/", "~")) or "\\" in raw or "\x00" in raw:
        raise ValueError("Invalid remote log path")
    raw_parts = raw.split("/")
    if any(part in {"", ".", ".."} for part in raw_parts):
        raise ValueError("Invalid remote log path")

    parts = PurePosixPath(raw).parts
    filename = parts[-1] if parts else ""
    valid_root = (
        (len(parts) == 3 and parts[:2] == ("data", "logs"))
        or (len(parts) == 4 and parts[:2] in {("data", "run_v7"), ("data", "run_v8"), ("data", "run_v9")}
            and filename in {"passivbot_err.log", "passivbot_err.log.old"})
        or (len(parts) == 3 and parts[:2] == ("pb7", "logs"))
        or (len(parts) == 3 and parts[:2] == ("pb8", "logs"))
        or (len(parts) == 3 and parts[:2] == ("pb9", "logs"))
        or (len(parts) == 4 and parts[:3] == ("software", "pb7", "logs"))
        or (len(parts) == 4 and parts[:3] == ("software", "pb8", "logs"))
        or (len(parts) == 4 and parts[:3] == ("software", "pb9", "logs"))
    )
    valid_filename = bool(_REMOTE_LOG_FILE_RE.fullmatch(filename)) or filename == "passivbot_err.log.old"
    if not valid_root or not valid_filename:
        raise ValueError("Remote log path is not allowed")
    if parts[:2] in {("data", "run_v7"), ("data", "run_v8"), ("data", "run_v9")}:
        _validate_remote_log_instance_name(parts[2])
    return "/".join(parts)


def _resolve_log_path(service_or_path: str) -> str:
    """Resolve a service name to a validated remote log path."""
    return _validate_remote_log_path(SERVICE_LOGS.get(service_or_path, service_or_path))


def _is_home_relative_log_path(log_path: str) -> bool:
    """Return True for remote paths rooted from HOME, not remote pbgui dir."""
    normalized = str(log_path or "").lstrip("./")
    return normalized.startswith("software/") or normalized.startswith(("pb7/logs/", "pb8/logs/", "pb9/logs/"))


def _remote_log_follow_command(log_path: str, full_path: str) -> str:
    """Build a remote tail command which follows native bot log aliases."""
    parts = PurePosixPath(log_path).parts
    is_native_bot_log = (
        (len(parts) == 4 and parts[0] == "software" and parts[1] in {"pb7", "pb8"}
         and parts[2] == "logs")
        or (len(parts) == 3 and parts[0] in {"pb7", "pb8"} and parts[1] == "logs")
    )
    if not is_native_bot_log:
        return f"tail -F -n 0 {full_path} 2>/dev/null"

    script = "\n".join((
        f"path={full_path}",
        'current=""',
        'if [ -f "$path" ]; then current=$(readlink -f -- "$path" 2>/dev/null || true); fi',
        'catch_up=200',
        'if [ -n "$current" ]; then catch_up=0; fi',
        'last=""',
        'tail_pid=""',
        'cleanup() {',
        '  if [ -n "$tail_pid" ]; then',
        '    kill "$tail_pid" 2>/dev/null || true',
        '    wait "$tail_pid" 2>/dev/null || true',
        '    tail_pid=""',
        '  fi',
        '}',
        "trap 'exit 0' HUP INT TERM",
        'trap cleanup EXIT',
        'while :; do',
        '  current=""',
        '  if [ -f "$path" ]; then current=$(readlink -f -- "$path" 2>/dev/null || true); fi',
        '  if [ -n "$current" ] && [ "$current" != "$last" ]; then',
        '    cleanup',
        '    tail -F -n "$catch_up" -- "$current" 2>/dev/null &',
        '    tail_pid=$!',
        '    last=$current',
        '    catch_up=200',
        '  fi',
        '  sleep 1',
        'done',
    ))
    return f"sh -c {shlex.quote(script)}"


def _normalize_pb_version(pb_version: object) -> str:
    """Return the supported Passivbot runtime version for a logical identifier."""
    value = str(pb_version or "7").strip().lower()
    aliases = {"7": "7", "v7": "7", "pb7": "7", "8": "8", "v8": "8", "pb8": "8",
               "9": "9", "v9": "9", "pb9": "9"}
    if value not in aliases:
        raise ValueError("Unsupported Passivbot version")
    return aliases[value]


def _split_bot_identifier(value: str) -> tuple[str, str]:
    """Split a local/remote Bot identifier without restricting colons in names."""
    raw = str(value or "").strip()
    name, separator, suffix = raw.rpartition(":")
    if separator and suffix.lower() in {"7", "v7", "pb7", "8", "v8", "pb8", "9", "v9", "pb9"}:
        return _validate_remote_log_instance_name(name), _normalize_pb_version(suffix)
    return _validate_remote_log_instance_name(raw), "7"


def resolve_bot_log_path(instance_name: str, pb_version: str) -> str:
    """Resolve a bot instance to its remote log file path (passivbot's own log)."""
    name = _validate_remote_log_instance_name(instance_name)
    version = _normalize_pb_version(pb_version)
    return _validate_remote_log_path(f"software/pb{version}/logs/{name}.log")


def _bot_log_path_from_pb7dir(pb7dir_value: str | None, instance_name: str) -> str:
    """Return the remote bot log path using cached pb7dir when available."""
    instance_name = _validate_remote_log_instance_name(instance_name)
    if pb7dir_value:
        return remote_path_join(pb7dir_value, "logs", f"{instance_name}.log")
    return resolve_bot_log_path(instance_name, "7")


def _pb7dir_for_host(pool: AsyncSSHPool, hostname: str) -> str:
    """Return cached remote pb7dir for a host, if the ini cache has it."""
    entry = pool.get_connection(hostname)
    return str((entry.data or {}).get("pb7dir") or "") if entry else ""


def _runtime_dir_for_host(pool: AsyncSSHPool, hostname: str, pb_version: str) -> str:
    """Return a configured runtime directory from the existing remote INI cache."""
    version = _normalize_pb_version(pb_version)
    entry = pool.get_connection(hostname)
    if not entry:
        return ""
    data = entry.data or {}
    key = f"pb{version}dir"
    cached = str(data.get(key) or "").strip()
    if cached:
        return cached
    ini = data.get("ini")
    if ini is not None:
        return str(ini.get("main", key, fallback="") or "").strip()
    return ""


def _bot_log_path_for_host(pool: AsyncSSHPool, hostname: str,
                           instance_name: str, pb_version: str) -> str:
    """Resolve one native bot log from an allowlisted runtime identifier."""
    version = _normalize_pb_version(pb_version)
    name = _validate_remote_log_instance_name(instance_name)
    runtime_dir = _runtime_dir_for_host(pool, hostname, version)
    if runtime_dir:
        return remote_path_join(runtime_dir, "logs", f"{name}.log")
    return resolve_bot_log_path(name, version)


def _remote_log_shell_path(pool: AsyncSSHPool, hostname: str, log_path: str) -> str:
    """Resolve a remote log path to a shell-safe absolute/HOME expression."""
    for version in ("7", "8"):
        prefixes = (f"software/pb{version}/logs/", f"pb{version}/logs/")
        if log_path.startswith(prefixes):
            runtime_dir = _runtime_dir_for_host(pool, hostname, version)
            if runtime_dir:
                return remote_shell_path(remote_path_join(runtime_dir, "logs", Path(log_path).name))
            if log_path.startswith(f"pb{version}/logs/"):
                return remote_shell_path(remote_path_join("software", log_path))
    return remote_shell_path(log_path)


def resolve_local_bot_log_path(instance_name: str, pb_version: str = "7") -> Path:
    """Resolve a local bot instance to the native passivbot log path."""
    version = _normalize_pb_version(pb_version)
    name = _validate_remote_log_instance_name(instance_name)
    if version == "9":
        return local_pb9_logs_dir() / f"{name}.log"
    configured_dir = str((pb8dir if version == "8" else pb7dir)() or "").strip()
    if configured_dir:
        return Path(configured_dir) / "logs" / f"{name}.log"
    return Path.home() / "software" / f"pb{version}" / "logs" / f"{name}.log"


def local_pb7_logs_dir() -> Path:
    """Return the configured local PB7 logs directory."""
    configured_pb7dir = str(pb7dir() or "").strip()
    if configured_pb7dir:
        return Path(configured_pb7dir) / "logs"
    return Path.home() / "software" / "pb7" / "logs"


def local_pb8_logs_dir() -> Path:
    """Return the configured local PB8 logs directory."""
    configured_pb8dir = str(pb8dir() or "").strip()
    if configured_pb8dir:
        return Path(configured_pb8dir) / "logs"
    return Path.home() / "software" / "pb8" / "logs"


def local_pb9_logs_dir() -> Path:
    """Use the explicitly configured local PB9 source, with no PB7/PB8 fallback."""
    from backend.core.pbgui_purefunc import load_ini_snapshot

    snapshot = load_ini_snapshot()
    value = snapshot.get("main", "pb9dir") if snapshot.has_option("main", "pb9dir") else ""
    if value and Path(value).expanduser().is_absolute():
        return Path(value).expanduser() / "logs"
    return _project_root() / "data" / "run_v9" / ".unconfigured-native-logs"


def resolve_local_bot_err_log_path(instance_name: str, pb_version: str = "7") -> Path:
    """Resolve a local bot instance to its supervisor stderr log path."""
    version = _normalize_pb_version(pb_version)
    name = _validate_remote_log_instance_name(instance_name)
    return _project_root() / "data" / f"run_v{version}" / name / "passivbot_err.log"


# ── Local log helpers ─────────────────────────────────────────

def _project_root() -> Path:
    """Return the project root directory."""
    return Path(__file__).resolve().parent.parent


def local_logs_dir() -> Path:
    """Return the local data/logs directory."""
    return _project_root() / "data" / "logs"


_TASK_LOG_ALIAS_RE = re.compile(r"(?P<stem>[A-Za-z0-9_-]+)(?:\.(?P<history>[0-9]+))?")
_TASK_LOG_FILE_RE = re.compile(r"(?P<stem>[A-Za-z0-9_-]+)\.log(?:\.(?P<history>[0-9]+))?")
_TASK_HOST_RE = re.compile(r"(?!\.{1,2}$)[A-Za-z0-9._-]{1,255}")
_PB7_ARCHIVE_LOG_RE = re.compile(r"^\d{8}_\d{6}__.*_config_run\..*\.log$")


def _task_log_filename_from_action(action: str, *, master: bool) -> Optional[str]:
    """Apply the same basename and scope rules to aliases, run files and rotations."""
    legacy = {"update": "vps_update.log"}
    if not master:
        legacy.update(init="vps_init.log", setup="vps_setup.log")
    if action in legacy:
        return legacy[action]
    match = _TASK_LOG_FILE_RE.fullmatch(action) or _TASK_LOG_ALIAS_RE.fullmatch(action)
    if not match:
        return None
    stem, history = match.groups()
    prefixes = ("master-", "master_") if master else ("master-", "master_", "vps-", "vps_")
    if stem in prefixes or (not stem.startswith(prefixes) and f"{stem}.log" not in legacy.values()):
        return None
    name = f"{stem}.log" + (f".{history}" if history else "")
    return name if len(name) <= 255 else None


@contextmanager
def _task_directory(directory: Path):
    """Pin every directory below the project root without following symlinks."""
    root = _project_root()
    with ExitStack() as stack:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, fd)
        for part in directory.relative_to(root).parts:
            fd = stack.enter_context(private_directory_at(fd, part, private=False))
        yield fd


def _task_action_from_filename(filename: str) -> Optional[str]:
    match = _TASK_LOG_FILE_RE.fullmatch(filename)
    if not match:
        return None
    stem = match.group("stem") or ""
    history = match.group("history")
    return f"{stem}.{history}" if history is not None else stem


def _task_log_names(root: Path, *, master: bool) -> list[str]:
    """List only regular task files that can be opened in this scope."""
    try:
        with _task_directory(root) as fd, os.scandir(fd) as entries:
            return sorted(entry.name for entry in entries
                          if _TASK_LOG_FILE_RE.fullmatch(entry.name)
                          and _task_log_filename_from_action(entry.name, master=master)
                          and entry.is_file(follow_symlinks=False))
    except (OSError, ValueError):
        return []


def _task_host_names(root: Path) -> list[str]:
    """Enumerate current host directories without a stat call for every ordinary entry."""
    try:
        with _task_directory(root) as fd, os.scandir(fd) as entries:
            return [entry.name for entry in entries
                    if _TASK_HOST_RE.fullmatch(entry.name) and entry.is_dir(follow_symlinks=False)]
    except (OSError, ValueError):
        return []


def _list_vps_task_log_aliases() -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    project = _project_root()
    canonical = project / "data" / "logs" / "vps-manager"
    legacy = project / "data" / "vpsmanager"
    for root in (canonical / "master", legacy):
        for filename in _task_log_names(root, master=True):
            action = _task_action_from_filename(filename)
            alias = f"MasterAction:{action}" if action else ""
            if alias and alias not in seen:
                seen.add(alias)
                result.append(alias)
    host_names = sorted({
        name
        for hosts_root in (canonical / "hosts", legacy / "hosts")
        for name in _task_host_names(hosts_root)
    })
    for host_name in host_names:
        for host_dir in (canonical / "hosts" / host_name, legacy / "hosts" / host_name):
            for filename in _task_log_names(host_dir, master=False):
                action = _task_action_from_filename(filename)
                alias = f"VPSAction:{host_name}:{action}" if action else ""
                if alias and alias not in seen:
                    seen.add(alias)
                    result.append(alias)
    return result


def _resolve_vps_action_log_path(filename: str) -> Optional[Path]:
    """Prefer current transcripts and allow legacy fallback only for absent files."""
    data = _project_root() / "data"
    current = data / "logs" / "vps-manager"
    legacy = data / "vpsmanager"
    master = filename.startswith("MasterAction:")
    if master:
        action = filename.partition(":")[2]
        directories = (current / "master", legacy)
    elif filename.startswith("VPSAction:"):
        parts = filename.split(":", 2)
        if len(parts) != 3 or not _TASK_HOST_RE.fullmatch(parts[1]):
            return None
        _, host, action = parts
        directories = (current / "hosts" / host, legacy / "hosts" / host)
    else:
        return None
    name = _task_log_filename_from_action(action, master=master)
    if not name:
        return None
    for directory in directories:
        try:
            with _task_directory(directory) as fd:
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
                return directory / name if stat.S_ISREG(info.st_mode) else None
        except FileNotFoundError:
            continue
        except (OSError, ValueError):
            return None
    # Subscriptions may start before the writer creates the transcript.
    return directories[0] / name


def resolve_local_log_path(filename: str) -> Optional[Path]:
    """Resolve a local log identifier to its absolute path.

    Handles regular log files (e.g. 'PBRun.log'), native bot logs
    (e.g. 'Bot:bybit_SANDUSDT'), and legacy bot stderr logs
    (e.g. 'BotErr:bybit_SANDUSDT').
    Returns None if the resolved path escapes allowed directories.
    """
    root = _project_root()
    if not isinstance(filename, str):
        return None
    if filename.startswith(("VPSAction:", "MasterAction:")):
        return _resolve_vps_action_log_path(filename)
    if filename.startswith("Bot:"):
        instance_name, version = _split_bot_identifier(filename[4:])
        fp = resolve_local_bot_log_path(instance_name, version)
        logs_root = ({"7": local_pb7_logs_dir, "8": local_pb8_logs_dir,
                      "9": local_pb9_logs_dir}[version])().resolve()
        if not fp.resolve().is_relative_to(logs_root):
            return None
        return fp
    if filename.startswith(("pb7/logs/", "software/pb7/logs/", "pb8/logs/", "software/pb8/logs/", "pb9/logs/", "software/pb9/logs/")):
        version = "9" if "/pb9/" in f"/{filename}" else "8" if "/pb8/" in f"/{filename}" else "7"
        relative_name = Path(filename).name
        logs_dir = local_pb9_logs_dir() if version == "9" else local_pb8_logs_dir() if version == "8" else local_pb7_logs_dir()
        fp = logs_dir / relative_name
        if not fp.resolve().is_relative_to(logs_dir.resolve()):
            return None
        return fp
    if filename.startswith("BotErr:"):
        instance_name, version = _split_bot_identifier(filename[7:])
        fp = resolve_local_bot_err_log_path(instance_name, version)
        run_root = (root / "data" / f"run_v{version}").resolve()
        if not fp.resolve().is_relative_to(run_root):
            return None
        return fp
    if filename.startswith("BotBackup:"):
        try:
            instance_name, version, backup_id, log_name = filename[10:].rsplit(":", 3)
            instance_name = _validate_remote_log_instance_name(instance_name)
        except (ValueError, TypeError):
            return None
        if version not in {"8", "9"} or not backup_id.isdigit() or log_name not in {
            "passivbot.log", "passivbot_err.log", "passivbot_err.log.old",
        }:
            return None
        backup_root = (root / "data" / "backup" / f"v{version}").resolve()
        fp = backup_root / instance_name / backup_id / log_name
        if fp.is_symlink() or not fp.resolve().is_relative_to(backup_root):
            return None
        return fp
    else:
        directory = local_logs_dir()
        fp = directory / filename
        # Action transcripts must pass through the scoped alias resolver.
        if fp.is_relative_to(directory / "vps-manager") or ".." in Path(filename).parts:
            return None
        resolved = fp.resolve()
        logs = directory.resolve()
        if not resolved.is_relative_to(logs) or resolved.is_relative_to(logs / "vps-manager"):
            return None
        return fp


def _local_log_read_lock(path: Path):
    """Use the writer's physical lock for files managed below this PBGui tree."""
    try:
        if path.resolve(strict=False).is_relative_to(_project_root().resolve(strict=False)):
            return advisory_file_lock(canonical_log_lock_target(path))
    except (OSError, ValueError):
        pass
    return nullcontext()


@contextmanager
def _open_local_log(path: Path):
    """Reopen action logs and their rotation locks relative to a pinned directory."""
    data = _project_root() / "data"
    if not path.is_relative_to(data / "logs" / "vps-manager") and not path.is_relative_to(data / "vpsmanager"):
        with _local_log_read_lock(path), path.open("rb") as handle:
            yield handle
        return

    import fcntl

    with _task_directory(path.parent) as directory, ExitStack() as stack:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        # A subscription can precede file creation. Never create locks for missing logs.
        if not stat.S_ISREG(os.stat(path.name, dir_fd=directory, follow_symlinks=False).st_mode):
            raise ValueError("Invalid task log file")
        # Match the writer's physical lock, including for rotated generations.
        lock_name = canonical_log_lock_target(path).name + ".lock"
        lock = os.open(lock_name, flags | os.O_CREAT, 0o600, dir_fd=directory)
        stack.callback(os.close, lock)
        if not stat.S_ISREG(os.fstat(lock).st_mode):
            raise ValueError("Invalid task log lock")
        fcntl.flock(lock, fcntl.LOCK_SH)
        fd = os.open(path.name, flags, dir_fd=directory)
        stack.callback(os.close, fd)
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("Invalid task log file")
        with os.fdopen(fd, "rb", closefd=False) as handle:
            yield handle


def _decode_local_log_line(line: bytes) -> str:
    """Decode one bounded line while normalizing a CRLF record terminator."""
    if line.endswith(b"\r"):
        line = line[:-1]
    return line[-MAX_LOCAL_LOG_PARTIAL_BYTES:].decode("utf-8", errors="replace")


def _tail_open_file(handle, size: int, n: int) -> tuple[list[str], bytes]:
    """Read a descriptor snapshot and return complete records plus its partial tail."""
    if size <= 0:
        return [], b""
    position = size
    suffix = b""
    partial = None
    lines = []
    # Count records instead of estimating their byte size. Keep only the bounded
    # end of a record spanning chunks, including an unterminated final record.
    while position > 0 and (n <= 0 or len(lines) < n):
        chunk_size = min(position, 65536)
        position -= chunk_size
        handle.seek(position)
        records = (handle.read(chunk_size) + suffix).split(b"\n")
        suffix = records[0][-(MAX_LOCAL_LOG_PARTIAL_BYTES + 1):]
        for record in reversed(records[1:]):
            if partial is None:
                partial = record[-MAX_LOCAL_LOG_PARTIAL_BYTES:]
            else:
                lines.append(_decode_local_log_line(record))
                if n > 0 and len(lines) >= n:
                    break
    if position == 0:
        if partial is None:
            partial = suffix[-MAX_LOCAL_LOG_PARTIAL_BYTES:]
        elif n <= 0 or len(lines) < n:
            lines.append(_decode_local_log_line(suffix))
    lines.reverse()
    return lines, partial if partial is not None else b""


def _read_local_log_snapshot(
    path: Path,
    n: int,
    *,
    retain_partial: bool = False,
) -> tuple[list[str], int, Optional[tuple[int, int]], bytes]:
    """Read one path through a single opened descriptor and matching ``fstat``."""
    try:
        with _open_local_log(path) as handle:
            stat_result = os.fstat(handle.fileno())
            size = stat_result.st_size
            lines, partial = _tail_open_file(handle, size, n)
            if partial and not retain_partial:
                lines.append(_decode_local_log_line(partial))
                if n > 0:
                    lines = lines[-n:]
                partial = b""
            return lines, size, (stat_result.st_dev, stat_result.st_ino), partial
    except Exception:
        return [], 0, None, b""


def tail_file(path: Path, n: int) -> list[str]:
    """Return the last *n* lines of *path* (all lines if n <= 0)."""
    lines, _size, _identity, _partial = _read_local_log_snapshot(path, n)
    return lines


# ── Active stream data ────────────────────────────────────────

@dataclass
class LogStream:
    """Represents an active remote log stream (tail -f via SSH)."""
    stream_id: str
    hostname: str
    log_path: str
    active: bool = True
    task: Optional[asyncio.Task] = field(default=None, repr=False)
    buffer: deque = field(default_factory=lambda: deque(maxlen=1000))
    last_activity: Optional[datetime] = None
    error: Optional[str] = None


@dataclass
class LocalLogSub:
    """Tracks a local log file subscription (file position for tail)."""
    file: Path
    name: str
    pos: int = 0
    sid: Optional[str] = None
    identity: Optional[tuple[int, int]] = None
    partial: bytes = field(default=b"", repr=False)
    replacement_pending: bool = False

    def reset_cursor(self) -> None:
        """Clear all descriptor-derived state when a subscription stops or resets."""
        self.pos = 0
        self.identity = None
        self.partial = b""
        self.replacement_pending = False


class AsyncLogStreamer:
    """
    Async log streamer for remote VPS and local log files.

    Supports:
    - One-shot remote log fetch (``get_recent_logs``, ``get_bot_log``)
    - Live remote log streaming (``start_stream`` / ``stop_stream``)
    - Local log listing and tailing (``list_local_logs``, ``get_local_logs``)
    """

    def __init__(self, pool: AsyncSSHPool):
        self._pool = pool
        self._streams: dict[str, LogStream] = {}
        self._stream_counter = 0

    # ── One-shot remote logs ──────────────────────────────────

    async def get_recent_logs(self, hostname: str, service_or_path: str,
                              lines: int = 100) -> Optional[str]:
        """Fetch the last N lines of a remote log file."""
        lines = normalize_remote_log_lines(lines, default=100)
        log_path = _resolve_log_path(service_or_path)
        result = None

        # Only HOME-rooted paths like software/pb7/logs/... bypass the remote
        # pbgui base dir. Relative paths like data/logs/PBRun.log must still be
        # resolved below each remote pbgui candidate.
        if _is_home_relative_log_path(log_path):
            full_path = _remote_log_shell_path(self._pool, hostname, log_path)
            if lines == 0:
                cmd = f"cat {full_path} 2>/dev/null"
            else:
                cmd = f"tail -n {lines} {full_path} 2>/dev/null"
            result = await self._pool.run(hostname, cmd, timeout=30)
            if result is None:
                _log(SERVICE, f"[log] Cannot fetch logs from {hostname}: no connection", level="WARNING")
                return None
            if result.exit_status == 0:
                return (result.stdout or "")
            return ""

        for base_dir in self._pool.get_remote_pbgui_dirs(hostname):
            full_path = remote_shell_path(remote_path_join(base_dir, log_path))
            if lines == 0:
                cmd = f"cat {full_path} 2>/dev/null"
            else:
                cmd = f"tail -n {lines} {full_path} 2>/dev/null"
            result = await self._pool.run(hostname, cmd, timeout=30)
            if result is None:
                _log(SERVICE, f"[log] Cannot fetch logs from {hostname}: no connection", level="WARNING")
                return None
            if result.exit_status == 0 and (result.stdout or '').strip():
                return result.stdout or ""
        return ""

    async def get_recent_log_files(
        self,
        hostname: str,
        paths: list[str],
        lines: int = 5000,
        *,
        contains: str | None = None,
    ) -> Optional[str]:
        """Fetch multiple monitor-discovered log files in one SSH round trip."""

        line_limit = normalize_remote_log_lines(lines, default=5000)
        commands: list[str] = []
        seen: set[str] = set()
        for raw_path in paths[:32]:
            try:
                log_path = _resolve_log_path(raw_path)
            except ValueError:
                continue
            if log_path in seen:
                continue
            seen.add(log_path)
            if _is_home_relative_log_path(log_path):
                candidates = [_remote_log_shell_path(self._pool, hostname, log_path)]
            else:
                candidates = [
                    remote_shell_path(remote_path_join(base_dir, log_path))
                    for base_dir in self._pool.get_remote_pbgui_dirs(hostname)
                ]
            branches: list[tuple[str, str]] = []
            for full_path in candidates:
                if contains is None:
                    read_command = f"tail -n {line_limit} {full_path} 2>/dev/null"
                else:
                    read_command = f"grep -hF -- {shlex.quote(contains)} {full_path} 2>/dev/null"
                branches.append((f"[ -f {full_path} ]", read_command))
            if branches:
                command = f"if {branches[0][0]}; then {branches[0][1]}"
                for condition, read_command in branches[1:]:
                    command += f"; elif {condition}; then {read_command}"
                commands.append(command + "; fi")
        if not commands:
            return ""
        command = "{ " + "; ".join(commands) + "; }"
        if line_limit > 0:
            command += f" | tail -n {line_limit}"
        result = await self._pool.run(hostname, command, timeout=30)
        if result is None:
            _log(SERVICE, f"[log] Cannot fetch grouped logs from {hostname}: no connection", level="WARNING")
            return None
        if result.exit_status == 0:
            return result.stdout or ""
        return ""

    async def get_bot_log(self, hostname: str, instance_name: str,
                          lines: int = 100,
                          pb_version: str = None) -> Optional[str]:
        """Fetch the most recent *lines* from the bot's own passivbot log.

        Passivbot writes its log below the configured PB7/PB8 ``logs``
        directory and manages rotation internally.
        """
        lines = normalize_remote_log_lines(lines, default=100)
        log_path = remote_shell_path(
            _bot_log_path_for_host(self._pool, hostname, instance_name, pb_version or "7")
        )
        if lines == 0:
            cmd = f"cat {log_path} 2>/dev/null"
        else:
            cmd = f"tail -n {lines} {log_path} 2>/dev/null"
        result = await self._pool.run(hostname, cmd, timeout=30)
        if result and result.exit_status == 0 and (result.stdout or "").strip():
            return result.stdout.rstrip("\n")
        return None

    async def get_log_info(self, hostname: str, service_or_path: str,
                           pb_version: str = None) -> Optional[dict]:
        """Get log file info (size in bytes)."""
        if service_or_path.startswith("Bot:"):
            bot_name, identifier_version = _split_bot_identifier(service_or_path[4:])
            version = pb_version or identifier_version
            log_path = _bot_log_path_for_host(self._pool, hostname, bot_name, version)
            full_path = remote_shell_path(log_path)
            result = await self._pool.run(
                hostname, f"stat -c '%s' {full_path} 2>/dev/null", timeout=10
            )
            if result and result.exit_status == 0:
                output = (result.stdout or "").strip()
                if output.isdigit():
                    return {"size": int(output)}
            return None
        else:
            log_path = _resolve_log_path(service_or_path)

        # Only HOME-rooted paths like software/pb7/logs/... bypass the remote
        # pbgui base dir. Relative paths like data/logs/PBRun.log must still be
        # resolved below each remote pbgui candidate.
        if _is_home_relative_log_path(log_path):
            full_path = _remote_log_shell_path(self._pool, hostname, log_path)
            result = await self._pool.run(
                hostname, f"stat -c '%s' {full_path} 2>/dev/null", timeout=10
            )
            if result and result.exit_status == 0:
                output = (result.stdout or "").strip()
                if output.isdigit():
                    return {"size": int(output)}
            return None

        for base_dir in self._pool.get_remote_pbgui_dirs(hostname):
            full_path = remote_shell_path(remote_path_join(base_dir, log_path))
            result = await self._pool.run(
                hostname, f"stat -c '%s' {full_path} 2>/dev/null", timeout=10
            )
            if result and result.exit_status == 0:
                output = (result.stdout or "").strip()
                if output.isdigit():
                    return {"size": int(output)}
        return None

    # ── Live remote log streaming ─────────────────────────────

    async def start_stream(self, hostname: str,
                           service_or_path: str) -> Optional[str]:
        """Start a live log stream (tail -f) as an async task."""
        log_path = _resolve_log_path(service_or_path)
        full_path = None

        # Only HOME-rooted paths like software/pb7/logs/... bypass the remote
        # pbgui base dir. Relative paths like data/logs/PBRun.log must still be
        # resolved below each remote pbgui candidate.
        if _is_home_relative_log_path(log_path):
            full_path = _remote_log_shell_path(self._pool, hostname, log_path)
        else:
            for base_dir in self._pool.get_remote_pbgui_dirs(hostname):
                candidate = remote_shell_path(remote_path_join(base_dir, log_path))
                result = await self._pool.run(hostname, f"test -f {candidate}", timeout=10)
                if result and result.exit_status == 0:
                    full_path = candidate
                    break
            if full_path is None:
                full_path = remote_shell_path(
                    remote_path_join(self._pool.get_remote_pbgui_dir(hostname), log_path)
                )

        self._stream_counter += 1
        stream_id = f"{hostname}:{log_path}:{self._stream_counter}"

        stream = LogStream(
            stream_id=stream_id,
            hostname=hostname,
            log_path=log_path,
        )

        task = asyncio.create_task(
            self._stream_worker(stream, full_path),
            name=f"log-stream-{stream_id}",
        )
        stream.task = task
        self._streams[stream_id] = stream

        _log(SERVICE, f"[log] Started stream {stream_id}")
        return stream_id

    def stop_stream(self, stream_id: str):
        """Stop an active log stream."""
        stream = self._streams.pop(stream_id, None)
        if stream:
            stream.active = False
            if stream.task and not stream.task.done():
                stream.task.cancel()
            _log(SERVICE, f"[log] Stopping stream {stream_id}")

    def stop_all_streams(self):
        """Stop all active log streams."""
        streams = list(self._streams.values())
        self._streams.clear()
        for stream in streams:
            stream.active = False
            if stream.task and not stream.task.done():
                stream.task.cancel()
        _log(SERVICE, "[log] Stopping all streams")

    def read_stream(self, stream_id: str,
                    max_lines: int = 100) -> list[str]:
        """Read buffered lines from a stream (non-blocking)."""
        stream = self._streams.get(stream_id)
        if not stream:
            return []
        lines: list[str] = []
        try:
            while len(lines) < max_lines and stream.buffer:
                lines.append(stream.buffer.popleft())
        except IndexError:
            pass
        return lines

    def get_stream_status(self, stream_id: str) -> Optional[dict]:
        """Get status info for a stream."""
        stream = self._streams.get(stream_id)
        if not stream:
            return None
        return {
            "stream_id": stream.stream_id,
            "hostname": stream.hostname,
            "log_path": stream.log_path,
            "active": stream.active,
            "buffered_lines": len(stream.buffer),
            "last_activity": (stream.last_activity.isoformat()
                              if stream.last_activity else None),
            "error": stream.error,
        }

    def cleanup_stopped(self):
        """Remove stopped streams from the internal registry."""
        stopped = [
            sid for sid, s in self._streams.items()
            if not s.active and (s.task is None or s.task.done())
        ]
        for sid in stopped:
            del self._streams[sid]

    async def _stream_worker(self, stream: LogStream, full_path: str):
        """Async worker that reads tail -f output from SSH.

        Retries automatically after transient connection drops (e.g. TCP
        timeout between VPS hosts).  On each failed attempt it waits up to
        60 s for the SSH pool to re-establish the connection before giving up.
        """
        _MAX_RETRIES = 5
        _RETRY_WAIT_S = 60   # max seconds to wait for reconnect per attempt
        _RETRY_PAUSE_S = 5   # pause between poll checks

        attempt = 0
        proc = None
        try:
            while stream.active and attempt <= _MAX_RETRIES:
                follow_command = _remote_log_follow_command(stream.log_path, full_path)
                proc = await self._pool.start_process(
                    stream.hostname, follow_command
                )
                if not proc:
                    attempt += 1
                    if attempt > _MAX_RETRIES:
                        stream.error = "No SSH connection (retries exhausted)"
                        stream.active = False
                        _log(SERVICE,
                             f"[log] Stream {stream.stream_id}: no connection "
                             f"after {_MAX_RETRIES} retries — giving up",
                             level="WARNING")
                        return
                    stream.error = f"No SSH connection (retry {attempt}/{_MAX_RETRIES})"
                    _log(SERVICE,
                         f"[log] Stream {stream.stream_id}: no connection, "
                         f"waiting for reconnect (attempt {attempt}/{_MAX_RETRIES})",
                         level="WARNING")
                    # Wait for the pool to reconnect, polling every few seconds
                    waited = 0
                    while stream.active and waited < _RETRY_WAIT_S:
                        await asyncio.sleep(_RETRY_PAUSE_S)
                        waited += _RETRY_PAUSE_S
                        # Check if connection is back
                        test = await self._pool.start_process(
                            stream.hostname, "echo ok"
                        )
                        if test:
                            try:
                                await test.wait_closed()
                            except Exception:
                                pass
                            break  # connection is back, retry tail
                    if not stream.active:
                        return
                    continue  # retry outer while loop

                stream.error = None
                attempt = 0  # reset on successful connect
                _log(SERVICE, f"[log] Stream worker started for "
                     f"{stream.stream_id}")

                async for line in proc.stdout:
                    if not stream.active:
                        break
                    line = line.rstrip("\n")
                    if line.endswith("\r"):
                        line = line[:-1]
                    stream.buffer.append(line)
                    stream.last_activity = datetime.now()

                # Process ended — check if it was an intentional stop
                if not stream.active:
                    break
                # Unexpected end (e.g. connection drop) — retry
                attempt += 1
                stream.error = f"Remote tail ended — retrying ({attempt}/{_MAX_RETRIES})"
                _log(SERVICE,
                     f"[log] Stream {stream.stream_id}: tail process ended "
                     f"unexpectedly, retrying ({attempt}/{_MAX_RETRIES})",
                     level="WARNING")
                await asyncio.sleep(_RETRY_PAUSE_S)

        except asyncio.CancelledError:
            pass
        except Exception as e:
            stream.error = str(e)
            _log(SERVICE, f"[log] Stream error for {stream.stream_id}: {e}",
                 level="WARNING")
        finally:
            if proc is not None:
                try:
                    proc.close()
                except Exception:
                    pass
            stream.active = False
            if self._streams.get(stream.stream_id) is stream:
                self._streams.pop(stream.stream_id, None)
            _log(SERVICE, f"[log] Stream worker ended for "
                 f"{stream.stream_id}")

    # ── Local logs ────────────────────────────────────────────

    @staticmethod
    def list_local_logs() -> list[str]:
        """Return sorted list of log identifiers.

        Includes daemon logs, native PB7/PB8 instance logs, and supervisor
        stderr logs from data/run_v7 and data/run_v8.
        """
        result: list[str] = []
        d = local_logs_dir()
        if d.exists():
            result.extend(
                sorted(p.name for p in d.glob("*.log") if p.is_file())
            )
        result.extend(_list_vps_task_log_aliases())
        pb7_logs = local_pb7_logs_dir()
        if pb7_logs.exists():
            for p in sorted(pb7_logs.glob("*.log")):
                if not p.is_file():
                    continue
                if _PB7_ARCHIVE_LOG_RE.match(p.name):
                    result.append(f"pb7/logs/{p.name}")
                else:
                    result.append(f"Bot:{p.stem}")
        pb8_logs = local_pb8_logs_dir()
        if pb8_logs.exists():
            result.extend(sorted(
                f"Bot:{p.stem}:8" for p in pb8_logs.glob("*.log") if p.is_file()
            ))
        pb9_logs = local_pb9_logs_dir()
        if pb9_logs.exists():
            result.extend(sorted(
                f"Bot:{p.stem}:9" for p in pb9_logs.glob("*.log") if p.is_file()
            ))
        for version in ("7", "8", "9"):
            run_root = _project_root() / "data" / f"run_v{version}"
            if not run_root.exists():
                continue
            suffix = "" if version == "7" else f":{version}"
            result.extend(sorted(
                f"BotErr:{p.parent.name}{suffix}"
                for p in run_root.glob("*/passivbot_err.log")
                if p.is_file()
            ))
        return list(dict.fromkeys(result))

    resolve_local_log_path = staticmethod(resolve_local_log_path)

    @staticmethod
    def get_local_logs(filename: str, lines: int = 200) -> tuple[list[str], int]:
        """Fetch last N lines from a local log file.

        Returns:
            (lines, file_size) tuple
        """
        if not filename:
            return [], 0
        fp = resolve_local_log_path(filename)
        if fp is None:
            return [], 0
        content, file_size, _identity, _partial = _read_local_log_snapshot(fp, lines)
        return content, file_size

    @staticmethod
    def initialize_local_log_subscription(
        file: Path,
        name: str,
        lines: int = 200,
        sid: Optional[str] = None,
        *,
        start_at_end: bool = False,
    ) -> tuple[list[str], int, LocalLogSub]:
        """Create cursor identity and position from the initial snapshot descriptor."""
        sub = LocalLogSub(file=file, name=name, sid=sid)
        if start_at_end:
            try:
                with _open_local_log(file) as handle:
                    stat_result = os.fstat(handle.fileno())
                    sub.pos = stat_result.st_size
                    sub.identity = (stat_result.st_dev, stat_result.st_ino)
                    return [], stat_result.st_size, sub
            except Exception:
                return [], 0, sub

        content, file_size, identity, partial = _read_local_log_snapshot(
            file, lines, retain_partial=True,
        )
        sub.pos = file_size
        sub.identity = identity
        sub.partial = partial
        return content, file_size, sub

    @staticmethod
    def read_local_log_delta(sub: LocalLogSub,
                             max_bytes: int = 65536) -> list[str]:
        """Read new lines since last position (for streaming).

        Updates descriptor identity, byte cursor, and partial record in-place.
        """
        try:
            read_limit = max(1, int(max_bytes))
            with _open_local_log(sub.file) as handle:
                stat_result = os.fstat(handle.fileno())
                identity = (stat_result.st_dev, stat_result.st_ino)
                replaced = False
                if sub.identity != identity:
                    sub.reset_cursor()
                    sub.identity = identity
                    sub.replacement_pending = True
                    replaced = True
                elif stat_result.st_size < sub.pos:
                    sub.pos = 0
                    sub.partial = b""
                    sub.replacement_pending = True
                    replaced = True

                if replaced and stat_result.st_size > read_limit:
                    # Atomic rewrites contain the complete old history.
                    # Start at the new tail, not byte zero, or the UI
                    # briefly displays stale lines before catching up.
                    handle.seek(stat_result.st_size - read_limit)
                    handle.readline()  # Drop an incomplete first line.
                    sub.pos = handle.tell()

                available = stat_result.st_size - sub.pos
                if available <= 0:
                    return []
                handle.seek(sub.pos)
                chunk = handle.read(min(read_limit, available))
                sub.pos = handle.tell()
        except Exception:
            return []

        records = (sub.partial + chunk).split(b"\n")
        sub.partial = records.pop()[-MAX_LOCAL_LOG_PARTIAL_BYTES:]
        return [_decode_local_log_line(record) for record in records]
