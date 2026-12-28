"""Bounded Linux inode/directory notifications owned by one queue index, without threads."""

import ctypes
import errno
import os
from pathlib import Path
import re
import stat
import struct
import sys
from time import monotonic

from backend.core.logging_helpers import human_log as _log

SERVICE = 'QueueFileEvents'
_EVENT = struct.Struct('iIII')
_MODIFY, _ATTRIB, _CLOSE_WRITE = 0x2, 0x4, 0x8
_MOVED_FROM, _MOVED_TO, _CREATE, _DELETE = 0x40, 0x80, 0x100, 0x200
_DELETE_SELF, _MOVE_SELF = 0x400, 0x800
_UNMOUNT, _OVERFLOW, _IGNORED = 0x2000, 0x4000, 0x8000
_ONLYDIR, _NOFOLLOW = 0x01000000, 0x02000000
_SELF_LOST = _DELETE_SELF | _MOVE_SELF | _IGNORED
_FILE_MASK = _MODIFY | _ATTRIB | _CLOSE_WRITE | _DELETE_SELF | _MOVE_SELF | _NOFOLLOW
_DIR_MASK = _FILE_MASK | _MOVED_FROM | _MOVED_TO | _CREATE | _DELETE | _ONLYDIR


class QueueFileEvents:
    """Watch exactly PB8/PB9 queue evidence; loss of coverage always requires fresh stamps."""

    def __init__(self, layout, *, max_rows=8192, audit_seconds=30):
        """Retain bounded identities only; allocation is lazy in begin()."""
        if layout not in {'pb8', 'pb9'}:
            raise ValueError('Unsupported queue evidence layout')
        self.layout, self.max_rows = layout, max_rows
        self.audit_seconds = audit_seconds
        self._fd = None
        self._libc = None
        self._root = None
        self._directory_ids = None
        self._dirs = {}
        self._files = {}
        self._wd_paths = {}
        self._key_paths = {}
        self._covered = set()
        self._next_audit = 0
        self._retry_at = 0
        self._warned = False
        self._file_warning = False

    def close(self):
        """Release the sole descriptor and every watch, including partial startup failures."""
        if self._fd is not None:
            descriptor, self._fd = self._fd, None
            try:
                os.close(descriptor)
            except OSError as exc:
                if exc.errno != errno.EBADF:
                    _log(SERVICE, 'Queue notification descriptor close failed', level='WARNING')
        self._dirs.clear()
        self._files.clear()
        self._wd_paths.clear()
        self._key_paths.clear()
        self._covered.clear()
        self._root = self._directory_ids = None
        self._next_audit = self._retry_at = 0

    def _identities(self, root):
        """Check only directory identities each read, rejecting substituted links."""
        result = []
        paths = [root, root / 'state'] if self.layout == 'pb8' else [root]
        for path in paths:
            try:
                value = path.lstat()
            except FileNotFoundError:
                if path == root:
                    raise
                result.append(None)
                continue
            if not stat.S_ISDIR(value.st_mode):
                raise OSError('Expected queue evidence directory')
            result.append((value.st_dev, value.st_ino, value.st_mode))
        return tuple(result)

    def _add(self, path, mask):
        """Register without following a substituted symlink."""
        wd = self._libc.inotify_add_watch(self._fd, os.fsencode(path), mask)
        if wd < 0:
            raise OSError(ctypes.get_errno(), 'Queue watch unavailable')
        return wd

    def _open(self, root, identities, now):
        """Allocate a nonblocking close-on-exec descriptor before trusting any cached row."""
        self.close()
        if not sys.platform.startswith('linux'):
            raise OSError('Queue notifications require Linux')
        self._libc = ctypes.CDLL(None, use_errno=True)
        self._libc.inotify_init1.argtypes = [ctypes.c_int]
        self._libc.inotify_init1.restype = ctypes.c_int
        self._libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
        self._libc.inotify_add_watch.restype = ctypes.c_int
        self._libc.inotify_rm_watch.argtypes = [ctypes.c_int, ctypes.c_int]
        self._libc.inotify_rm_watch.restype = ctypes.c_int
        descriptor = self._libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if descriptor < 0:
            raise OSError(ctypes.get_errno(), 'Queue notifications unavailable')
        self._fd, self._root, self._directory_ids = descriptor, root, identities
        self._dirs[self._add(root, _DIR_MASK)] = 'root'
        if self.layout == 'pb8' and identities[1] is not None:
            self._dirs[self._add(root / 'state', _DIR_MASK)] = 'state'
        self._next_audit = now + self.audit_seconds

    def _key(self, name, scope):
        """Map only known evidence names to a row; never use event names as remote identifiers."""
        if self.layout == 'pb9':
            for suffix in ('.pid.json', '.state.json', '.json'):
                if name.endswith(suffix):
                    key = name[:-len(suffix)]
                    return key if re.fullmatch(r'[0-9a-f-]{36}', key) else None
            return None
        suffix = '.json' if scope == 'state' or name.endswith('.json') else '.pid'
        return name[:-len(suffix)] if name.endswith(suffix) else None

    def _forget_path(self, path):
        """Remove one binding without removing a shared hard-link inode watch."""
        previous = self._files.pop(path, None)
        if previous is None:
            return
        wd = previous[0]
        self._key_paths[previous[2]].discard(path)
        paths = self._wd_paths[wd]
        paths.discard(path)
        if not paths:
            self._wd_paths.pop(wd)
            self._libc.inotify_rm_watch(self._fd, wd)

    def _drain(self):
        """Bound event processing; overflow or a lost directory cannot authorize cache reuse."""
        dirty = set()
        for _ in range(16):
            try:
                data = os.read(self._fd, 65536)
            except BlockingIOError:
                return dirty
            if not data:
                raise OSError('Queue watch closed')
            position = 0
            while position < len(data):
                if position + _EVENT.size > len(data):
                    raise OSError('Truncated queue event')
                wd, mask, _, length = _EVENT.unpack_from(data, position)
                position += _EVENT.size
                if position + length > len(data) or mask & (_OVERFLOW | _UNMOUNT):
                    raise OSError('Queue notifications lost')
                name = os.fsdecode(data[position:position + length].split(b'\0', 1)[0])
                position += length
                if wd in self._dirs:
                    if mask & _SELF_LOST:
                        raise OSError('Queue directory watch lost')
                    key = self._key(name, self._dirs[wd])
                    if key is not None:
                        dirty.add(key)
                elif wd in self._wd_paths:
                    paths = tuple(self._wd_paths[wd])
                    dirty.update(self._files[path][2] for path in paths)
                    if mask & _SELF_LOST:
                        for path in paths:
                            self._forget_path(path)
        raise OSError('Queue event processing limit reached')

    def _disable(self, now):
        """Back off after owner-wide notification/resource failure, retaining no trusted watches."""
        self.close()
        self._retry_at = now + 60
        if not self._warned:
            _log(SERVICE, 'Queue notifications unavailable; using fresh file checks', level='WARNING')
            self._warned = True

    def begin(self, root):
        """Return healthy-event coverage and changed keys; audit periodically for mmap writes."""
        now = monotonic()
        try:
            root = Path(root).absolute()
            identities = self._identities(root)
            if self._fd is None and now < self._retry_at:
                return False, set()
            created = self._fd is None or root != self._root or identities != self._directory_ids
            if created:
                self._open(root, identities, now)
            dirty = self._drain()
            self._covered.difference_update(dirty)
            self._warned = False
            if created or now >= self._next_audit:
                self._next_audit = now + self.audit_seconds
                return False, dirty
            return True, dirty
        except FileNotFoundError:
            self.close()
            return False, set()
        except (OSError, AttributeError):
            self._disable(now)
            return False, set()

    def is_covered(self, key):
        """Report pre-existing coverage; new enrollment still needs a fresh baseline stamp."""
        return self._fd is not None and key in self._covered

    def cover(self, key):
        """Install inode watches before the caller verifies evidence stamps and caches a row."""
        if self._fd is None:
            return False
        if key in self._covered:
            return True
        if (not isinstance(key, str) or len(key) > 255
                or not key or key in {'.', '..'} or '/' in key or '\\' in key
                or any(ord(char) < 32 or ord(char) == 127 for char in key)
                or self.layout == 'pb9' and not re.fullmatch(r'[0-9a-f-]{36}', key)
                or key not in self._key_paths and len(self._key_paths) >= self.max_rows):
            return False
        if self.layout == 'pb9':
            sources = [self._root / (key + suffix) for suffix in ('.json', '.pid.json', '.state.json')]
        else:
            sources = [self._root / (key + '.json'), self._root / (key + '.pid'),
                       self._root / 'state' / (key + '.json')]
        self._key_paths.setdefault(key, set())
        try:
            for path in sources:
                try:
                    value = path.lstat()
                except FileNotFoundError:
                    self._forget_path(path)
                    continue
                if not stat.S_ISREG(value.st_mode):
                    raise OSError(errno.EINVAL, 'Invalid queue evidence')
                identity = (value.st_dev, value.st_ino)
                previous = self._files.get(path)
                if previous is not None and previous[1] == identity:
                    continue
                self._forget_path(path)
                wd = self._add(path, _FILE_MASK)
                self._files[path] = (wd, identity, key)
                self._wd_paths.setdefault(wd, set()).add(path)
                self._key_paths[key].add(path)
            self._covered.add(key)
            return True
        except OSError as exc:
            if exc.errno in {errno.ENOSPC, errno.EMFILE, errno.ENFILE, errno.ENOMEM}:
                self._disable(monotonic())
            else:
                self.release(key)
                if exc.errno not in {errno.ENOENT, errno.ENOTDIR, errno.EINVAL} and not self._file_warning:
                    _log(SERVICE, 'Queue inode watch unavailable; affected rows use fresh checks', level='WARNING')
                    self._file_warning = True
            return False

    def release(self, key):
        """Remove file watches for a deleted/uncached row, keeping ownership bounded."""
        self._covered.discard(key)
        for path in tuple(self._key_paths.get(key, ())):
            self._forget_path(path)
        self._key_paths.pop(key, None)

    def invalidate(self, key):
        """Re-enroll a row whose fresh stamps detected an unreported replacement."""
        self._covered.discard(key)

    def retain(self, keys):
        """Release watches whose rows are no longer retained by the owner."""
        for key in self._key_paths.keys() - keys:
            self.release(key)
