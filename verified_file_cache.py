"""Process-owned bounded caches of file digests and successful verification identities."""

import hashlib
import os
import stat
import threading
import time
from collections import OrderedDict
from pathlib import Path

SERVICE = "VerifiedFileCache"
STAT_IDENTITIES_SUPPORTED = os.name == "posix"


def _identity(value):
    """Include ctime and ownership so preserved mtimes cannot hide a changed file."""
    return (value.st_dev, value.st_ino, value.st_mode, value.st_uid, value.st_gid,
            value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def file_set_identity(paths):
    """Fingerprint snapshot files and any link targets using current filesystem evidence."""
    result = []
    for path in paths:
        path = Path(path)
        value = path.lstat()
        result.append((str(path.absolute()), _identity(value),
                       _identity(path.stat()) if stat.S_ISLNK(value.st_mode) else None))
    return tuple(result)


class VerificationCache:
    """Remember successful immutable evidence only, never decoded cluster state or decisions."""

    def __init__(self, *, max_entries=256, ttl_seconds=300):
        """Bound process-local proof metadata by entry count and absolute age."""
        self._max_entries, self._ttl = max_entries, ttl_seconds
        self._values = OrderedDict()
        self._lock = threading.RLock()

    def contains(self, key):
        """Return whether this exact evidence was verified within the bounded lifetime."""
        with self._lock:
            deadline = self._values.get(key)
            if deadline is None:
                return False
            if deadline <= time.monotonic():
                self._values.pop(key, None)
                return False
            self._values.move_to_end(key)
            return True

    def add(self, key):
        """Publish proof only after the caller has completed its validation."""
        with self._lock:
            self._values[key] = time.monotonic() + self._ttl
            self._values.move_to_end(key)
            while len(self._values) > self._max_entries:
                self._values.popitem(last=False)

    def clear(self):
        """Release process-local verification metadata."""
        with self._lock:
            self._values.clear()


class FileDigestCache:
    """Hash unchanged regular files once while rechecking their identity on every access."""

    def __init__(self, *, max_entries=256, ttl_seconds=300):
        """Retain only bounded digest strings and current-file identities."""
        self._proofs = VerificationCache(max_entries=max_entries, ttl_seconds=ttl_seconds)
        self._digests = OrderedDict()
        self._max_entries = max_entries
        self._lock = threading.RLock()

    def sha256(self, path):
        """Never trust a cached digest across a replacement, write or permission change."""
        path = Path(path)
        with self._lock:
            before = _identity(path.lstat())
            if not stat.S_ISREG(before[2]):
                raise OSError("Expected a regular checkpoint file")
            key = (str(path.absolute()), before)
            if STAT_IDENTITIES_SUPPORTED and key in self._digests and self._proofs.contains(key):
                self._digests.move_to_end(key)
                return self._digests[key]
            descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
                                 | getattr(os, "O_NONBLOCK", 0))
            with os.fdopen(descriptor, "rb") as stream:
                if _identity(os.fstat(stream.fileno())) != before:
                    raise OSError("Checkpoint changed before hashing")
                digest = hashlib.sha256()
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
                if (_identity(os.fstat(stream.fileno())) != before
                        or _identity(path.lstat()) != before):
                    raise OSError("Checkpoint changed while hashing")
            result = digest.hexdigest()
            if not STAT_IDENTITIES_SUPPORTED:
                return result
            self._digests[key] = result
            self._proofs.add(key)
            while len(self._digests) > self._max_entries:
                self._digests.popitem(last=False)
            return result

    def clear(self):
        """Drop only digest metadata; no file descriptor is retained."""
        with self._lock:
            self._digests.clear()
            self._proofs.clear()
