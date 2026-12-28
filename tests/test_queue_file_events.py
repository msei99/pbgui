"""Real Linux queue events, bounded fallback, live evidence and owner shutdown regressions."""

import json
import mmap
import os
from pathlib import Path
import re
import stat
import sys
import uuid

import pytest

from backend.services import queue_file_events as events
from backend.services import queue_scan_index as scan

pytestmark = pytest.mark.skipif(not sys.platform.startswith('linux'), reason='Linux inotify')


class QueueHarness:
    """Isolated managed queue with counted filesystem evidence and synthetic live PIDs."""

    def __init__(self, root, layout, *, max_rows=8192, start=True):
        """Create only temporary queue storage and an explicitly owned index."""
        self.root, self.layout = root, layout
        root.mkdir()
        self.index = scan.QueueScanIndex(event_layout=layout, max_rows=max_rows)
        self.reads, self.stamps, self.live = [], [], set()
        if start:
            self.index.start()

    def path(self, key, kind='job'):
        """Resolve the exact three managed evidence paths for this layout."""
        if kind == 'job':
            return self.root / (key + '.json')
        if self.layout == 'pb9':
            return self.root / (key + ('.pid.json' if kind == 'pid' else '.state.json'))
        return self.root / (key + '.pid') if kind == 'pid' else self.root / 'state' / (key + '.json')

    def put(self, key, value, kind='job'):
        """Publish temporary JSON using ordinary filesystem writes."""
        path = self.path(key, kind)
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps(value))

    def add(self, number=1):
        """Add a valid static job with mutable display metadata."""
        key = str(uuid.UUID(int=number))
        self.put(key, {'filename': key, 'status': 'complete', 'tag': 'aaa', 'nested': [1]})
        return key

    def _stamp(self, key):
        """Count authoritative regular-file identities, including missing companions."""
        self.stamps.append(key)
        result = []
        for kind in ('job', 'pid', 'state'):
            try:
                value = self.path(key, kind).lstat()
            except FileNotFoundError:
                result.append(None)
                continue
            if not stat.S_ISREG(value.st_mode):
                return None
            result.append((value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns))
        return tuple(result)

    def _load(self, key):
        """Read current local evidence without touching native binaries or real processes."""
        self.reads.append(key)
        row = json.loads(self.path(key).read_text())
        for kind in ('state', 'pid'):
            path = self.path(key, kind)
            if path.exists():
                row.update(json.loads(path.read_text()))
        if row.get('pid') in self.live:
            row['status'] = 'running'
        return row

    def read(self):
        """Return the same immutable shared snapshot used by the real PB8 scanner."""
        def names(root):
            """Exclude PB9 companion JSON files from primary queue inventory."""
            return (path.stem for path in root.glob('*.json')
                    if re.fullmatch(r'[0-9a-f-]{36}', path.stem))

        return self.index.read(self.root, names, self._load, scan.queue_row_is_dynamic,
                               self._stamp, as_snapshot=True).rows()

    def prime(self):
        """Require healthy coverage so these tests cannot silently pass via fallback."""
        self.read()
        assert self.index._events._fd is not None
        before = len(self.stamps)
        self.read()
        assert len(self.stamps) == before


@pytest.fixture
def queues(tmp_path, monkeypatch):
    """Own every descriptor and redirect all diagnostics away from real runtime logs."""
    from backend.core import logging_helpers
    monkeypatch.setattr(logging_helpers, 'LOG_ROOT', tmp_path / 'logs')
    monkeypatch.setattr(events, '_log', lambda *args, **kwargs: None)
    clock, owned = [100.0], []
    monkeypatch.setattr(events, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(scan.psutil, 'pid_exists', lambda pid: any(pid in q.live for q in owned))

    def create(layout='pb8', **kwargs):
        """Create independently owned queues in one test's temporary directory."""
        queue = QueueHarness(tmp_path / str(len(owned)), layout, **kwargs)
        owned.append(queue)
        return queue

    create.clock = clock
    yield create
    for queue in owned:
        queue.index.close()


@pytest.mark.parametrize('layout', ['pb8', 'pb9'])
def test_unchanged_history_uses_no_per_job_stamps_and_returns_independent_rows(queues, layout):
    """Normal idle reads preserve isolation without repeating every file probe."""
    queue = queues(layout)
    for number in range(1, 21):
        queue.add(number)
    queue.prime()
    stamps, loads = len(queue.stamps), len(queue.reads)
    rows = queue.read()
    rows[0]['nested'].append(2)
    assert queue.read()[0]['nested'] == [1]
    assert len(queue.stamps) == stamps and len(queue.reads) == loads
    assert len(queue.index._events._covered) == 20


@pytest.mark.parametrize('layout', ['pb8', 'pb9'])
@pytest.mark.parametrize('replace', [False, True])
def test_primary_updates_with_restored_mtime_are_visible_immediately(queues, layout, replace):
    """Both inode replacement and same-size writes invalidate cached static rows."""
    queue = queues(layout)
    key = queue.add()
    queue.prime()
    path = queue.path(key)
    before = path.stat()
    target = queue.root / 'replacement.tmp' if replace else path
    target.write_text(path.read_text().replace('aaa', 'bbb'))
    os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))
    if replace:
        os.replace(target, path)
    assert path.stat().st_size == before.st_size
    assert queue.read()[0]['tag'] == 'bbb'


@pytest.mark.parametrize('layout', ['pb8', 'pb9'])
def test_external_hardlink_writes_invalidate_inode_watch(queues, tmp_path, layout):
    """A write outside the watched directories still produces a file-inode notification."""
    queue = queues(layout)
    key = queue.add()
    link = tmp_path / 'external.json'
    os.link(queue.path(key), link)
    queue.prime()
    directory_stamp = queue.root.stat().st_mtime_ns
    before = link.stat()
    link.write_text(link.read_text().replace('aaa', 'bbb'))
    os.utime(link, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert queue.root.stat().st_mtime_ns == directory_stamp
    assert queue.read()[0]['tag'] == 'bbb'


@pytest.mark.parametrize('layout', ['pb8', 'pb9'])
@pytest.mark.parametrize('kind', ['pid', 'state'])
def test_new_companion_evidence_is_visible_and_live_processes_stay_fresh(queues, layout, kind):
    """Creation of previously absent evidence cannot hide behind a static queue record."""
    queue = queues(layout)
    key = queue.add()
    queue.prime()
    if kind == 'pid':
        queue.live.add(1234)
        queue.put(key, {'pid': 1234}, 'pid')
        assert queue.read()[0]['status'] == 'running'
        before = len(queue.stamps)
        queue.read()
        assert len(queue.stamps) > before
        queue.live.clear()
        assert queue.read()[0]['status'] == 'complete'
    else:
        queue.put(key, {'status': 'error'}, 'state')
        assert queue.read()[0]['status'] == 'error'


def test_state_directory_replacement_and_root_replacement_rebuild_coverage(queues):
    """Old directory watches cannot authorize a replacement directory's cached metadata."""
    queue = queues()
    key = queue.add()
    queue.put(key, {'status': 'complete'}, 'state')
    queue.prime()
    (queue.root / 'state').rename(queue.root / 'old-state')
    queue.put(key, {'status': 'error'}, 'state')
    assert queue.read()[0]['status'] == 'error'
    queue.root.rename(queue.root.with_name('old-root'))
    queue.root.mkdir()
    queue.put(key, {'filename': key, 'status': 'queued'})
    assert queue.read()[0]['status'] == 'queued'


def test_queue_overflow_falls_back_and_later_recovers(queues, monkeypatch):
    """A missing-event condition discards trust until fresh probes and coverage are restored."""
    queue = queues()
    key = queue.add()
    queue.prime()
    descriptor = queue.index._events._fd
    original, injected = os.read, []

    def overflow(fd, size):
        """Inject exactly one kernel overflow notification for this owner only."""
        if fd == descriptor and not injected:
            injected.append(1)
            return events._EVENT.pack(-1, events._OVERFLOW, 0, 0)
        return original(fd, size)

    monkeypatch.setattr(events.os, 'read', overflow)
    before = len(queue.stamps)
    assert queue.read()[0]['filename'] == key
    assert queue.index._events._fd is None and len(queue.stamps) > before
    before = len(queue.stamps)
    queue.read()
    assert len(queue.stamps) > before
    queues.clock[0] += 61
    queue.prime()


def test_periodic_audit_detects_mmap_updates_without_notifications(queues, monkeypatch):
    """Eventless writes have a bounded recovery interval; launch authorization remains separate."""
    queue = queues()
    key = queue.add()
    queue.prime()
    monkeypatch.setattr(queue.index._events, '_drain', lambda: set())
    path = queue.path(key)
    with path.open('r+b') as stream:
        with mmap.mmap(stream.fileno(), 0) as mapped:
            original = mapped[:]
            mapped[:] = original.replace(b'aaa', b'bbb')
            mapped.flush()
    assert queue.read()[0]['tag'] == 'aaa'
    queues.clock[0] += 31
    assert queue.read()[0]['tag'] == 'bbb'


def test_registration_failure_uses_fresh_checks_and_watch_bounds_do_not_hide_jobs(queues, monkeypatch):
    """A full watch budget or unavailable inode watch cannot drop or freeze queue rows."""
    queue = queues(max_rows=1)
    first, second = queue.add(1), queue.add(2)
    assert len(queue.read()) == 2
    assert len(queue.index._events._key_paths) <= 1
    queue.put(second, {'filename': second, 'status': 'error'})
    assert {row['filename']: row['status'] for row in queue.read()}[second] == 'error'
    watcher = queue.index._events
    add = watcher._add

    def unavailable(path, mask):
        """Fail only file registration, leaving directory watches operational."""
        if Path(path).name.endswith('.json'):
            raise OSError('Synthetic file watch exhaustion')
        return add(path, mask)

    watcher.release(first)
    monkeypatch.setattr(watcher, '_add', unavailable)
    before = len(queue.stamps)
    queue.read()
    assert len(queue.stamps) > before and first not in watcher._covered


def test_partial_watch_startup_failure_closes_descriptor_and_keeps_fresh_fallback(queues, monkeypatch):
    """An initialization failure after descriptor allocation cannot leak it or freeze metadata."""
    queue = queues()
    key = queue.add()
    allocated = []

    def unavailable(self, path, mask):
        """Fail the first directory registration after inotify_init1 succeeded."""
        allocated.append(self._fd)
        raise OSError('Synthetic directory watch exhaustion')

    monkeypatch.setattr(events.QueueFileEvents, '_add', unavailable)
    assert queue.read()[0]['tag'] == 'aaa'
    assert allocated and queue.index._events._fd is None
    with pytest.raises(OSError):
        os.fstat(allocated[0])
    queue.path(key).write_text(queue.path(key).read_text().replace('aaa', 'bbb'))
    assert queue.read()[0]['tag'] == 'bbb'
    assert len(allocated) == 1


def test_recovered_row_coverage_requires_new_baseline_after_unwatched_gap(queues, monkeypatch):
    """Re-enrollment cannot trust a cached stamp from before its watch existed."""
    queue = queues()
    key = queue.add()
    add = events.QueueFileEvents._add

    def unavailable(self, path, mask):
        """Retain directory events but deny this record's inode watch initially."""
        if Path(path).name.endswith('.json'):
            raise OSError('Synthetic file watch exhaustion')
        return add(self, path, mask)

    monkeypatch.setattr(events.QueueFileEvents, '_add', unavailable)
    queue.read()
    watcher = queue.index._events
    assert not watcher.is_covered(key)
    monkeypatch.setattr(watcher, '_drain', lambda: set())
    queue.path(key).write_text(queue.path(key).read_text().replace('aaa', 'bbb'))
    monkeypatch.setattr(events.QueueFileEvents, '_add', add)
    assert queue.read()[0]['tag'] == 'bbb'
    assert watcher.is_covered(key)


def test_inode_watch_resource_exhaustion_disables_owner_without_busy_retries(queues, monkeypatch):
    """Kernel watch exhaustion must restore the old read path, not retry every historical row."""
    import errno
    queue = queues()
    queue.add()
    add, attempts = events.QueueFileEvents._add, []

    def exhausted(self, path, mask):
        """Permit root watching but emulate a global kernel watch limit for files."""
        if Path(path).name.endswith('.json'):
            attempts.append(1)
            raise OSError(errno.ENOSPC, 'Synthetic inode watch limit')
        return add(self, path, mask)

    monkeypatch.setattr(events.QueueFileEvents, '_add', exhausted)
    assert len(queue.read()) == 1
    assert queue.index._events._fd is None
    before = len(queue.stamps)
    queue.read()
    assert len(queue.stamps) > before and len(attempts) == 1


def test_unstarted_and_closed_owners_never_allocate_watches(queues):
    """Only the API startup owner may allocate; shutdown releases the descriptor deterministically."""
    queue = queues(start=False)
    queue.add()
    queue.read()
    assert queue.index._events is None
    queue.index.start()
    queue.prime()
    watcher, descriptor = queue.index._events, queue.index._events._fd
    queue.index.close()
    queue.index.close()
    assert watcher._fd is None and not watcher._files and not watcher._key_paths
    with pytest.raises(OSError):
        os.fstat(descriptor)
    queue.read()
    assert queue.index._events is None


def test_pid_reuse_is_rechecked_without_any_file_event(queues):
    """A previously dead PID becoming live cannot use unchanged-file hints."""
    queue = queues()
    key = queue.add()
    queue.put(key, {'pid': 1234}, 'pid')
    queue.prime()
    before = len(queue.stamps)
    queue.live.add(1234)
    assert queue.read()[0]['status'] == 'running'
    assert len(queue.stamps) > before


def test_change_arriving_during_read_is_not_lost_before_next_read(queues, monkeypatch):
    """Events occurring after the first drain remain queued for the next consumer."""
    queue = queues()
    first, second = queue.add(1), queue.add(2)
    queue.prime()
    cover, changed = queue.index._events.cover, []

    def concurrent_change(key):
        """Write another record after begin() drained the original event batch."""
        if key == first and not changed:
            path = queue.path(second)
            path.write_text(path.read_text().replace('aaa', 'bbb'))
            changed.append(1)
        return cover(key)

    monkeypatch.setattr(queue.index._events, 'cover', concurrent_change)
    queue.read()
    assert {row['filename']: row['tag'] for row in queue.read()}[second] == 'bbb'


def test_clear_finished_rechecks_authoritative_status_when_snapshot_is_stale(tmp_path, monkeypatch, queues):
    """Bulk deletion must independently reject stale completed metadata after an eventless edit."""
    from collections import OrderedDict
    from api import backtest_v8 as bt
    monkeypatch.setattr(bt, 'PBGDIR', tmp_path)
    root = tmp_path / 'data' / 'bt_v8_queue'
    root.mkdir(parents=True)
    key = str(uuid.UUID(int=1))
    path = root / (key + '.json')
    path.write_text(json.dumps({'filename': key, 'name': 'synthetic', 'status_override': 'stopped'}))
    index = scan.QueueScanIndex(event_layout='pb8')
    index.start()
    monkeypatch.setattr(bt, '_queue_index', index)
    monkeypatch.setattr(bt, '_queue_item_cache', OrderedDict())
    monkeypatch.setattr(bt, '_queue_item_cache_size', 0)
    try:
        assert bt._load_queue()[0]['status'] == 'stopped'
        monkeypatch.setattr(index._events, '_drain', lambda: set())
        path.write_text(path.read_text().replace('stopped', 'queued'))
        stale = bt._load_queue()
        assert stale[0]['status'] == 'stopped'
        monkeypatch.setattr(bt, '_load_queue', lambda: stale)
        monkeypatch.setattr(bt, '_delete_queue_item_locked',
                            lambda key: pytest.fail('Stale snapshot authorized deletion'))
        assert bt.clear_finished()['removed'] == 0
        assert path.exists()
    finally:
        index.close()


def test_native_pb8_reader_rejects_symlinked_state_instead_of_reusing_history(tmp_path, monkeypatch, queues):
    """Losing safe event coverage cannot turn substituted evidence into a trusted cached row."""
    from collections import OrderedDict
    from api import backtest_v8 as bt
    monkeypatch.setattr(bt, 'PBGDIR', tmp_path)
    root = tmp_path / 'data' / 'bt_v8_queue'
    root.mkdir(parents=True)
    key = str(uuid.UUID(int=1))
    (root / (key + '.json')).write_text(json.dumps({'filename': key, 'name': 'synthetic', 'status_override': 'stopped'}))
    index = scan.QueueScanIndex(event_layout='pb8')
    index.start()
    monkeypatch.setattr(bt, '_queue_index', index)
    monkeypatch.setattr(bt, '_queue_item_cache', OrderedDict())
    monkeypatch.setattr(bt, '_queue_item_cache_size', 0)
    try:
        assert bt._load_queue()[0]['status'] == 'stopped'
        state = root / 'state'
        state.mkdir()
        outside = tmp_path / 'outside.json'
        outside.write_text('{"returncode":0}')
        (state / (key + '.json')).symlink_to(outside)
        monkeypatch.setattr(bt, '_read_json', lambda path: pytest.fail('Unsafe evidence was read'))
        assert bt._load_queue() == []
    finally:
        index.close()
