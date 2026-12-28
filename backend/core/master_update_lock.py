"""Cross-process lease preventing concurrent local master updates."""

from __future__ import annotations

import argparse
from copy import deepcopy
import os
from pathlib import Path
import time

try:
    import fcntl
except ImportError:  # pragma: no cover - PBGui production targets Linux
    fcntl = None


class MasterUpdateBusyError(RuntimeError):
    """Raised when another local master update already owns the lease."""


def pb9_update_active(pbgui_dir: Path) -> bool:
    """Read the PB9-specific admission marker without blocking PB8-only updates."""
    root = Path(pbgui_dir).resolve()
    marker = root / 'data/locks/pb9-live-upgrade-active'
    if not (marker.exists() or marker.is_symlink()):
        return False
    owner = root.parent / '.pbgui-pb8-update-active'
    try:
        if not (owner.exists() or owner.is_symlink()):
            return False
        if not marker.is_symlink() and marker.stat().st_mtime_ns < owner.stat().st_mtime_ns:
            return False  # An old PB9 marker cannot block a newly owned PB8-only update.
    except OSError:
        return True
    # A remote controller may spend a long time building wheels with no local
    # updater child visible. Keep the writer's conservative four-hour lease.
    recover_orphaned_pb8_update_writer(root.parent, min_age=14_400, pbgui_dir=root)
    return owner.exists() or owner.is_symlink()


def release_pb9_update_admission(pbgui_dir: Path) -> dict:
    """Release policy admission and wake passive Cluster reconciliation after an update."""
    root = Path(pbgui_dir).resolve()
    if (root / 'data').is_symlink() or (root / 'data/locks').is_symlink():
        return {'released': False, 'sync_triggered': False}
    try:
        (root / 'data/locks/pb9-live-upgrade-active').unlink(missing_ok=True)
    except OSError:
        return {'released': False, 'sync_triggered': False}
    cluster = root / 'data/cluster'
    triggered = False
    if cluster.is_dir() and not cluster.is_symlink():
        try:
            fd = os.open(cluster / 'sync_request', os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            try:
                os.utime(fd, None)
                triggered = True
            finally:
                os.close(fd)
        except OSError:
            pass  # The regular safety poll remains available; never skip writer cleanup.
    return {'released': True, 'sync_triggered': triggered}


def safe_pb9_mode_change(before: dict, after: dict) -> bool:
    """Allow only unchanged policy plus explicit risk-reducing live mode changes."""
    if before == after:
        return True
    previous, current = deepcopy(before), deepcopy(after)
    if not isinstance(previous.get('live'), dict) or not isinstance(current.get('live'), dict):
        return False
    modes = current['live'].pop('modes', {})
    previous['live'].pop('modes', None)
    return (previous == current and isinstance(modes, dict) and set(modes) == {'long', 'short'}
            and all(isinstance(mode, str) and mode in {'panic', 'graceful_stop', 'tp_only'} for mode in modes.values()))


def require_runtime_update_idle(pbgui_dir: Path) -> None:
    """Keep policy writes stable while a PB9 upgrade validates its target."""
    if pb9_update_active(pbgui_dir):
        raise MasterUpdateBusyError('A Passivbot runtime update is active; retry the PB9 change after it finishes.')


class MasterUpdateLease:
    """Owner for one nonblocking local master update file lock."""

    def __init__(self, lock_file, path: Path) -> None:
        self._lock_file = lock_file
        self.path = path

    def release(self) -> None:
        """Release the lease once; repeated calls are harmless."""
        lock_file = self._lock_file
        if lock_file is None:
            return
        self._lock_file = None
        if fcntl is not None:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()

    def __enter__(self) -> "MasterUpdateLease":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        del exc_type, exc, traceback
        self.release()


def _ensure_private_lock_directory(path: Path) -> Path:
    """Create one owner-only lock directory without external module dependencies."""
    target = Path(path)
    if target.is_symlink():
        raise RuntimeError(f"Master update lock directory must not be a symlink: {target}")
    target.mkdir(parents=True, exist_ok=True)
    if not target.is_dir():
        raise RuntimeError(f"Master update lock path is not a directory: {target}")
    if os.name == "posix":
        os.chmod(target, 0o700)
    return target


def _acquire_master_lock(pbgui_dir: Path, mode: int, busy_message: str) -> MasterUpdateLease:
    """Acquire one nonblocking lease on the shared local-master lock file."""
    if fcntl is None:  # pragma: no cover - PBGui production targets Linux
        raise RuntimeError("Local master update locking requires fcntl support.")
    lock_dir = Path(pbgui_dir).expanduser().resolve(strict=False) / "data" / "locks"
    _ensure_private_lock_directory(lock_dir)
    lock_path = lock_dir / "master-update.lock"
    lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    lock_file = os.fdopen(lock_fd, "r+", encoding="utf-8")
    os.chmod(lock_path, 0o600)
    try:
        fcntl.flock(lock_file.fileno(), mode | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        lock_file.close()
        raise MasterUpdateBusyError(busy_message) from exc
    if mode == fcntl.LOCK_EX:
        lock_file.seek(0)
        lock_file.truncate()
        lock_file.write(f"pid={os.getpid()}\n")
        lock_file.flush()
        os.fsync(lock_file.fileno())
    return MasterUpdateLease(lock_file, lock_path)


def acquire_master_update_lock(pbgui_dir: Path) -> MasterUpdateLease:
    """Acquire the exclusive nonblocking lease for a local PBGui master update."""
    return _acquire_master_lock(
        pbgui_dir,
        fcntl.LOCK_EX if fcntl is not None else 0,
        "Another local master update is already running. Wait for it to finish and retry.",
    )


def acquire_master_restart_lock(pbgui_dir: Path) -> MasterUpdateLease:
    """Exclude source updates during API restart without excluding runtime readers.

    Restart never checks out or builds bot sources. Installers and branch changes
    keep acquire_master_update_lock's exclusive barrier; native launches retain
    their own source-read leases independently of the API lifecycle.
    """
    return _acquire_master_lock(
        pbgui_dir,
        fcntl.LOCK_SH if fcntl is not None else 0,
        "A local installation or update is running. Wait for it to finish before restarting PBGui.",
    )


def acquire_master_runtime_lock(pbgui_dir: Path) -> MasterUpdateLease:
    """Protect a short PB8 runtime launch from a concurrent local-master update."""
    return _acquire_master_lock(
        pbgui_dir,
        fcntl.LOCK_SH if fcntl is not None else 0,
        "PB8 is being installed or updated. The backtest remains queued until the update finishes.",
    )


def wait_for_master_update_barrier(pbgui_dir: Path, timeout: float = 120.0) -> None:
    """Wait until all short runtime-launch readers have crossed the update boundary."""
    deadline = time.monotonic() + max(0.0, timeout)
    while True:
        try:
            lease = acquire_master_update_lock(pbgui_dir)
        except MasterUpdateBusyError:
            if time.monotonic() >= deadline:
                raise MasterUpdateBusyError("Timed out waiting for PB8 runtime launches to finish.")
            time.sleep(0.05)
            continue
        lease.release()
        return


def acquire_pb8_update_writer(install_dir: Path, stale_after: float = 14_400.0) -> Path:
    """Atomically own one PB8 writer directory, recovering only old empty crash remnants."""
    owner_dir = Path(install_dir).expanduser().resolve(strict=False) / ".pbgui-pb8-update-active"
    if owner_dir.is_symlink():
        raise RuntimeError(f"PB8 update writer path must not be a symlink: {owner_dir}")
    try:
        owner_dir.mkdir(mode=0o700)
        return owner_dir
    except FileExistsError:
        try:
            age = max(0.0, time.time() - owner_dir.stat().st_mtime)
            if not owner_dir.is_dir() or any(owner_dir.iterdir()) or age < max(0.0, stale_after):
                raise RuntimeError("Another PB8 installation or update is already active.")
            owner_dir.rmdir()
            owner_dir.mkdir(mode=0o700)
            return owner_dir
        except OSError as exc:
            raise RuntimeError("Another PB8 installation or update is already active.") from exc


def _pb8_update_process_active(install_dir: Path) -> bool:
    """Return whether procfs shows an active PB8 update or build below this install root."""
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return True
    install_text = str(Path(install_dir).expanduser().resolve(strict=False))
    pb8_text = str(Path(install_text) / "pb8")
    playbook_markers = (
        "master-update-pb8.yml",
        "master-update-pb9.yml",
        "master-update-pbgui-pb8.yml",
        "vps-update-pb8.yml",
        "vps-update-pb9.yml",
        "vps-update-pbgui-pb8.yml",
    )
    build_markers = ("pip", "maturin", "cargo", "rustc")
    for entry in proc_root.iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            command = (entry / "cmdline").read_bytes()[:65_536].replace(b"\0", b" ").decode("utf-8", errors="ignore")
        except OSError:
            continue
        if not command:
            continue
        if "ansible-playbook" in command and any(marker in command for marker in playbook_markers):
            return True
        if 'pbgui-pb9-upgrade-' in command or 'pb9_upgrade_guard.py' in command and install_text in command:
            return True
        if (pb8_text in command or install_text in command) and any(marker in command for marker in build_markers):
            return True
    return False


def recover_orphaned_pb8_update_writer(install_dir: Path, min_age: float = 300.0, *, pbgui_dir: Path | None = None) -> bool:
    """Remove an old empty PB8 writer remnant only when no update/build process remains."""
    owner_dir = Path(install_dir).expanduser().resolve(strict=False) / ".pbgui-pb8-update-active"
    try:
        if owner_dir.is_symlink() or not owner_dir.is_dir() or any(owner_dir.iterdir()):
            return False
        age = max(0.0, time.time() - owner_dir.stat().st_mtime)
        if age < max(0.0, min_age) or _pb8_update_process_active(install_dir):
            return False
        owner_dir.rmdir()
        release_pb9_update_admission(pbgui_dir or Path(install_dir) / 'pbgui')
        return True
    except (FileNotFoundError, OSError):
        return False


def release_pb8_update_writer(install_dir: Path) -> None:
    """Release one empty PB8 writer directory; repeated cleanup is harmless."""
    owner_dir = Path(install_dir).expanduser().resolve(strict=False) / ".pbgui-pb8-update-active"
    try:
        owner_dir.rmdir()
    except FileNotFoundError:
        pass


def main() -> int:
    """Expose the runtime-launch barrier to remote update playbooks."""
    parser = argparse.ArgumentParser(description=__doc__)
    operations = parser.add_mutually_exclusive_group(required=True)
    operations.add_argument("--barrier", type=Path)
    operations.add_argument("--acquire-writer", type=Path)
    operations.add_argument("--release-writer", type=Path)
    operations.add_argument('--release-pb9-admission', type=Path)
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--stale-after", type=float, default=14_400.0)
    args = parser.parse_args()
    if args.barrier is not None:
        wait_for_master_update_barrier(args.barrier, args.timeout)
    elif args.acquire_writer is not None:
        acquire_pb8_update_writer(args.acquire_writer, args.stale_after)
    elif args.release_pb9_admission is not None:
        result = release_pb9_update_admission(args.release_pb9_admission)
        if not result['released']:
            raise RuntimeError('PB9 update admission could not be released safely')
    else:
        release_pb8_update_writer(args.release_writer)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
