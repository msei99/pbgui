"""Event-aware queue summaries with fresh process evidence and authoritative audit fallback."""

import json
import os
import threading
from pathlib import Path

import psutil

SERVICE = "QueueScanIndex"
STAT_IDENTITIES_SUPPORTED = os.name == "posix"
_STATUS_FIELDS = ("filename", "status", "pid", "started_at", "loop_id")


def _status_row(row):
    """Keep exact scheduling/process fields without display metadata."""
    return {key: row[key] for key in _STATUS_FIELDS if key in row}


def _packed_row(row):
    """Pack both JSON-only views once without retaining a mutable record graph."""
    return (json.dumps(row, separators=(",", ":")).encode(),
            json.dumps(_status_row(row), separators=(",", ":")).encode())


class QueueSnapshot:
    """Immutable evidence from one scan, shared only by overlapping readers."""

    def __init__(self, rows):
        """Reuse immutable identity/full/status entries without copying per-row tuples."""
        self._rows = tuple(rows)

    @classmethod
    def from_rows(cls, rows):
        """Pack already validated JSON rows for uncached/platform fallback scans."""
        return cls((None, *_packed_row(row)) for row in rows)

    def rows(self, *, status_only=False):
        """Decode only the requested view into independently mutable caller records."""
        slot = 2 if status_only else 1
        return [json.loads(row[slot]) for row in self._rows]


def queue_row_is_dynamic(row):
    """Keep process uncertainty and launch-grace expiry outside the static index."""
    if row.get("status") in {"running", "unknown"}:
        return True
    if row.get("started_at") is not None and row.get("status") not in {"complete", "stopped"}:
        return True
    try:
        return bool(row.get("pid") and psutil.pid_exists(int(row["pid"])))
    except (TypeError, ValueError, OverflowError):
        return True


class QueueScanIndex:
    """Reuse event-covered metadata while keeping dynamic jobs and final evidence fresh."""

    def __init__(self, *, max_rows=8192, max_bytes=16 * 1024**2, event_layout=None):
        """Own a bounded index for one queue directory."""
        self._lock = threading.RLock()
        self._max_rows, self._max_bytes = max_rows, max_bytes
        self._root_signature = None
        self._root = None
        self._names = ()
        self._rows = {}
        self._static_rows = set()
        self._bytes = 0
        self._closed = False
        if event_layout not in {None, 'pb8', 'pb9'}:
            raise ValueError('Unsupported queue event layout')
        self._event_layout = event_layout
        self._events_enabled = False
        self._events = None

    def _reset(self):
        """Release retained metadata without affecting queue files or native processes."""
        self._root_signature = None
        self._root = None
        self._names = ()
        self._rows.clear()
        self._static_rows.clear()
        self._bytes = 0
        if self._events is not None:
            self._events.close()
            self._events = None

    def start(self):
        """Allow a new controller lifetime to retain summaries."""
        with self._lock:
            self._closed = False
            self._events_enabled = self._event_layout is not None

    def close(self):
        """Prevent late readers from reviving retained state after owner shutdown."""
        with self._lock:
            self._reset()
            self._closed = True
            self._events_enabled = False

    @staticmethod
    def _directory_signature(root):
        """Detect additions, removals and replacements, including restored mtimes."""
        try:
            value = root.lstat()
        except FileNotFoundError:
            return None
        return (str(root.absolute()), value.st_dev, value.st_ino, value.st_mode,
                value.st_size, value.st_mtime_ns, value.st_ctime_ns)

    def read(self, root, names, load, dynamic, stamp, *, status_only=False, as_snapshot=False):
        """Validate changed/dynamic rows; healthy inode events and periodic audits cover idle history."""
        root = Path(root)
        with self._lock:
            if self._closed or not STAT_IDENTITIES_SUPPORTED:
                rows = [row for key in sorted(names(root)) if (row := load(key)) is not None]
                if as_snapshot:
                    return QueueSnapshot.from_rows(rows)
                return [_status_row(row) for row in rows] if status_only else rows
            if self._root != root.absolute():
                self._reset()
                self._root = root.absolute()
            events, trusted, dirty = None, False, set()
            if self._events_enabled and dynamic is queue_row_is_dynamic:
                if self._events is None:
                    from backend.services.queue_file_events import QueueFileEvents
                    self._events = QueueFileEvents(self._event_layout, max_rows=self._max_rows)
                events = self._events
                trusted, dirty = events.begin(root)
            signature = self._directory_signature(root)
            if signature is None or signature != self._root_signature:
                trusted = False
                self._root_signature = None
                self._names = tuple(sorted(names(root)))
                for key in self._rows.keys() - set(self._names):
                    self._bytes -= sum(map(len, self._rows.pop(key)[1:]))
                    self._static_rows.discard(key)
                # A concurrent directory change must not be assigned the old listing.
                if signature == self._directory_signature(root):
                    self._root_signature = signature
            result = []
            for key in self._names:
                previous = self._rows.get(key)
                already_covered = events is not None and events.is_covered(key)
                covered = (events.cover(key) if events is not None and
                           (previous is not None or len(self._rows) < self._max_rows) else False)
                event_current = (trusted and already_covered and covered
                                 and key not in dirty and previous is not None)
                current = previous[0] if event_current else stamp(key)
                if current is not None and previous is not None and previous[0] == current:
                    if dynamic is queue_row_is_dynamic and key in self._static_rows:
                        result.append(previous if as_snapshot else
                                      json.loads(previous[2] if status_only else previous[1]))
                        continue
                    compact = status_only or as_snapshot and dynamic is queue_row_is_dynamic
                    row = json.loads(previous[2] if compact else previous[1])
                    if not dynamic(row):
                        result.append(previous if as_snapshot else row)
                        continue
                    if event_current:
                        current = stamp(key)
                if events is not None and previous is not None and current != previous[0]:
                    events.invalidate(key)
                    events.cover(key)
                    current = stamp(key)
                if previous is not None:
                    self._bytes -= sum(map(len, self._rows.pop(key)[1:]))
                self._static_rows.discard(key)
                row = load(key)
                if row is None:
                    continue
                content, compact = _packed_row(row)
                entry = (current, content, compact)
                result.append(entry if as_snapshot else
                              _status_row(row) if status_only else row)
                if current is not None and current == stamp(key):
                    if (len(self._rows) < self._max_rows
                            and self._bytes + len(content) + len(compact) <= self._max_bytes):
                        self._rows[key] = entry
                        self._bytes += len(content) + len(compact)
                        if (dynamic is queue_row_is_dynamic and row.get('pid') is None
                                and not queue_row_is_dynamic(row)):
                            self._static_rows.add(key)
            if events is not None:
                events.retain(set(self._rows))
            return QueueSnapshot(result) if as_snapshot else result
