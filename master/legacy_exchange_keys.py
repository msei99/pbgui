"""Retire the former PB7 fallback only after verified local Cluster Sync."""

from __future__ import annotations

import os
from pathlib import Path
import stat
import subprocess

from backend.credentials.credential_runtime import CredentialRuntimeJournal
from backend.core.file_lock import advisory_file_lock
from backend.core.secure_files import read_regular_file_nofollow

SERVICE = "PBCluster"
_KEY = "api-keys.json"
_LOCK = ".api-keys.json.pbgui-merge.lock"


def _untracked(root: Path) -> bool:
    """Protect both tracked files and staged deletions, even on a custom branch."""
    for args in (("ls-files", "--cached"), ("ls-tree", "--name-only", "HEAD")):
        result = subprocess.run(
            ["git", "-C", str(root), *args, "--", _KEY, _LOCK],
            capture_output=True, timeout=5, check=True,
        )
        if result.stdout:
            return False
    return True


def _private_file(info: os.stat_result) -> bool:
    """Only the owner's private, single-link regular files qualify."""
    return (stat.S_ISREG(info.st_mode) and info.st_nlink == 1
            and info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o600)


def _unchanged(path: Path, before: os.stat_result) -> bool:
    """Refuse a replacement or a concurrent edit after verification."""
    now = path.lstat()
    return (os.path.samestat(before, now) and before.st_ctime_ns == now.st_ctime_ns
            and before.st_size == now.st_size and _private_file(now))


def cleanup_legacy_exchange_keys(root: Path, result: dict, *, max_bytes: int) -> str:
    """Remove only the obsolete duplicate and its idle lock. Never modify a bot file."""
    key, lock = root / _KEY, root / _LOCK
    if not lock.exists():
        return "review" if key.exists() else "absent"
    if os.name != "posix" or root.is_symlink() or not (root / ".git").exists():
        return "review"
    import fcntl

    paths = result.get("projection_paths") or {}
    if not result.get("ok") or result.get("status") not in {"current", "written"}:
        return "waiting"
    if not paths or not set(paths).issubset({"pb8", "pb9"}):
        return "review"
    credentials = root / "data" / "credentials"
    try:
        with advisory_file_lock(root / "data" / "api-keys" / ".write", blocking=False):
            if os.path.lexists(credentials / "exchange_publication.pending") or not _untracked(root):
                return "review"
            # Open the existing lock only. Never create, chmod or follow a replacement.
            with os.fdopen(os.open(lock, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as handle:
                info = os.fstat(handle.fileno())
                if not _private_file(info) or info.st_size:
                    return "review"
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                if not _unchanged(lock, info):
                    return "review"
                if os.path.lexists(key):
                    before = key.lstat()
                    if not _private_file(before) or not before.st_size:
                        return "review"
                    journal = CredentialRuntimeJournal(key, credentials / "pb7_projection.json")
                    if journal.public_status()["status"] in {"not_tracked", "projecting"}:
                        return "review"
                    legacy = read_regular_file_nofollow(key, root, max_bytes=max_bytes, require_single_link=True)
                    for value in paths.values():
                        target = Path(value)
                        if (target.name != _KEY or target.parent.resolve() == root.resolve()
                                or target.parent.parent.resolve() not in {root.resolve().parent, root.resolve() / "data"}
                                or not _private_file(target.lstat())):
                            return "review"
                        live = read_regular_file_nofollow(target, target.parent, max_bytes=max_bytes, require_single_link=True)
                        if legacy != live:
                            return "review"
                    if not _unchanged(key, before) or not _unchanged(lock, info):
                        return "review"
                    key.unlink()
                if not _unchanged(lock, info) or os.path.lexists(key):
                    return "review"
                lock.unlink()
                return "removed"
    except BlockingIOError:
        return "waiting"
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        # No raw exception details: this status is logged by PBCluster.
        return "review"
