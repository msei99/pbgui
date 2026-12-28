"""API-owned, bounded snapshots of the archive retest run index."""

from pathlib import Path
from pickle import HIGHEST_PROTOCOL, dumps, loads
from threading import RLock
from time import monotonic
from typing import Callable

SERVICE = "ArchiveRetestCache"


def retest_needs_attention(run):
    """Keep pending execution and unfinished cleanup visible without copying terminal history."""
    if not isinstance(run, dict):
        return False
    if run.get("status") in {"queued", "processing"}:
        return True
    if run.get("status") != "complete":
        return False
    result = run.get("result")
    cleanup = result.get("cleanup") if isinstance(result, dict) else None
    return (not cleanup or run.get("backtest_version") == "v9"
            and (not isinstance(cleanup, dict) or not cleanup.get("complete", False)))


class ArchiveRetestRunCache:
    """Reuse one unchanged index while giving callers independent mutable records."""

    def __init__(self, *, ttl_seconds: float = 300, max_file_bytes: int = 512 * 1024**2):
        """Bound the sole in-memory packed snapshot by age and encoded size."""
        self._ttl = ttl_seconds
        self._max_bytes = max_file_bytes
        self._lock = RLock()
        self._signature = None
        self._snapshot = None
        self._active_snapshot = None
        self._ids = frozenset()
        self._loaded_at = 0.0

    @staticmethod
    def _file_signature(path: Path):
        """Detect atomic replacements and same-size in-place updates on every read."""
        try:
            stat = path.stat()
        except OSError:
            return None
        return (str(path.absolute()), stat.st_dev, stat.st_ino, stat.st_size,
                stat.st_mtime_ns, stat.st_ctime_ns)

    def clear(self) -> None:
        """Release the sole retained snapshot on persistence or owner shutdown."""
        with self._lock:
            self._signature = None
            self._snapshot = None
            self._active_snapshot = None
            self._ids = frozenset()
            self._loaded_at = 0.0

    def read(self, path: Path, loader: Callable[[Path], dict]) -> list[dict]:
        """Coalesce unchanged reads without caching failed or concurrently changing loads."""
        return self._read_view(path, loader, "all")

    def read_active(self, path: Path, loader: Callable[[Path], dict]) -> list[dict]:
        """Copy only work requiring supervision, retaining independent mutable records."""
        return self._read_view(path, loader, "active")

    def known_ids(self, path: Path, loader: Callable[[Path], dict]) -> frozenset:
        """Return immutable recovery membership without unpacking completed result histories."""
        return self._read_view(path, loader, "ids")

    def _read_view(self, path, loader, view):
        """Share file generation, expiry and bounded ownership across all three views."""
        with self._lock:
            signature = self._file_signature(path)
            if (signature is not None and signature == self._signature
                    and self._snapshot is not None and monotonic() - self._loaded_at < self._ttl):
                # Only deserialize bytes made here from JSON data, never file-supplied pickle.
                if view == "ids":
                    return self._ids
                return loads(self._active_snapshot if view == "active" else self._snapshot)
            self.clear()
            data = loader(path)
            runs = data.get("runs") if isinstance(data, dict) else None
            if not isinstance(runs, list):
                return frozenset() if view == "ids" else []
            active = [run for run in runs if retest_needs_attention(run)]
            ids = frozenset(run["id"] for run in runs
                            if isinstance(run, dict) and isinstance(run.get("id"), str))
            if (signature is not None and signature[3] <= self._max_bytes
                    and signature == self._file_signature(path)):
                # A packed snapshot avoids retaining the full decoded graph. Its C-level
                # copy is also cheaper than deepcopy for large nested numeric histories.
                snapshot = dumps(runs, protocol=HIGHEST_PROTOCOL)
                active_snapshot = dumps(active, protocol=HIGHEST_PROTOCOL)
                if len(snapshot) + len(active_snapshot) <= self._max_bytes:
                    self._signature = signature
                    self._snapshot = snapshot
                    self._active_snapshot = active_snapshot
                    self._ids = ids
                    self._loaded_at = monotonic()
            return ids if view == "ids" else active if view == "active" else runs
