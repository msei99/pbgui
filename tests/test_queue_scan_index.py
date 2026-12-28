"""Incremental queue metadata remains fresh for external writes and live process changes."""

import json
import os

import pytest

from backend.services.queue_scan_index import QueueScanIndex, queue_row_is_dynamic


def _signature(path):
    """Use the same inode/ctime guarantees as the real queue evidence readers."""
    value = path.lstat()
    return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def _reader(root, *, max_rows=8192, max_bytes=16 * 1024**2):
    """Create a synthetic queue with counted decodes and directory enumerations."""
    index, reads, listings = QueueScanIndex(max_rows=max_rows, max_bytes=max_bytes), [], []
    def names(directory):
        """List the caller's temporary root only when its identity changes."""
        listings.append(directory)
        return (p.stem for p in directory.glob('*.json'))
    def load(key):
        """Model the real bounded queue JSON decoder."""
        reads.append(key)
        return json.loads((root / (key + '.json')).read_text())
    def read(*, status_only=False, as_snapshot=False):
        """Revalidate file identities and dynamic status on every call."""
        return index.read(root, names, load, queue_row_is_dynamic,
                          lambda key: _signature(root / (key + '.json')),
                          status_only=status_only, as_snapshot=as_snapshot)
    return index, reads, listings, read


def test_compact_and_full_reads_share_fresh_evidence_without_sharing_views(tmp_path):
    """Compact scheduling cannot decode/copy large display metadata or hide completion edits."""
    path = tmp_path / "job.json"
    row = {"filename": "job", "status": "queued", "pid": None, "loop_id": "loop",
           "exchange": ["bybit"], "display": ["x"] * 20000}
    path.write_text(json.dumps(row))
    index, reads, listings, read = _reader(tmp_path)
    first = read(status_only=True)
    assert first == [{"filename": "job", "status": "queued", "pid": None, "loop_id": "loop"}]
    first[0]["status"] = "corrupted"
    assert read() == [row]
    assert read(status_only=True)[0]["status"] == "queued"
    assert reads == ["job"] and len(listings) == 1
    row["status"] = "complete"
    path.write_text(json.dumps(row))
    assert read(status_only=True)[0]["status"] == "complete"
    assert read()[0] == row
    index.close()
    assert read(status_only=True)[0]["status"] == "complete"


def test_shared_snapshot_decodes_only_the_requested_view(tmp_path, monkeypatch):
    """Warm compact reads cannot deserialize large display records just to share evidence."""
    from backend.services import queue_scan_index as module
    row = {'filename': 'job', 'status': 'complete', 'exchange': ['bybit'] * 2000,
           'display': {'values': list(range(1000))}}
    (tmp_path / 'job.json').write_text(json.dumps(row))
    _index, reads, _listings, read = _reader(tmp_path)
    read()
    sizes, decode = [], json.loads

    def counted(data, *args, **kwargs):
        """Record actual bytes decoded during the warm compact status read."""
        sizes.append(len(data))
        return decode(data, *args, **kwargs)

    monkeypatch.setattr(module.json, 'loads', counted)
    snapshot = read(as_snapshot=True)
    assert snapshot.rows(status_only=True) == [{'filename': 'job', 'status': 'complete'}]
    assert len(reads) == 1 and sizes and max(sizes) < 1000
    monkeypatch.setattr(module.json, 'loads', decode)
    full = snapshot.rows()
    assert full == [row]
    full[0]['exchange'].append('mutated')
    assert snapshot.rows() == [row]


def test_later_snapshot_revalidates_external_edits_and_closed_owner(tmp_path):
    """Sharing overlapping reads never creates a TTL that hides later same-size updates."""
    path = tmp_path / 'job.json'
    path.write_text('{"filename":"job","status":"queued"}')
    index, reads, _listings, read = _reader(tmp_path)
    previous = read(as_snapshot=True)
    before = path.stat()
    path.write_text('{"filename":"job","status":"failed"}')
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert path.stat().st_size == before.st_size
    current = read(as_snapshot=True)
    assert previous.rows(status_only=True)[0]['status'] == 'queued'
    assert current.rows(status_only=True)[0]['status'] == 'failed'
    index.close()
    assert read(as_snapshot=True).rows()[0]['status'] == 'failed'
    assert reads == ['job', 'job', 'job'] and not index._rows


def test_unchanged_rows_skip_decodes_and_listing_without_sharing_mutable_data(tmp_path):
    """A large retained history can be reused without suppressing current evidence checks."""
    for key in ('one', 'two'):
        (tmp_path / (key + '.json')).write_text(json.dumps({'status': 'complete', 'nested': [1]}))
    _index, reads, listings, read = _reader(tmp_path)
    first = read()
    first[0]['nested'].append(2)
    assert read() == [{'status': 'complete', 'nested': [1]}] * 2
    assert reads == ['one', 'two'] and len(listings) == 1


@pytest.mark.parametrize('replacement', [False, True])
def test_same_size_external_changes_with_restored_mtime_are_not_hidden(tmp_path, replacement):
    """Atomic replacement and edits through an external hard link bypass no validation."""
    path = tmp_path / 'job.json'
    path.write_text('{"status":"queued"}')
    _index, reads, _listings, read = _reader(tmp_path)
    assert read()[0]['status'] == 'queued'
    old = path.stat()
    other = tmp_path.parent / (tmp_path.name + '-alias')
    if replacement:
        other.write_text('{"status":"failed"}')
    else:
        os.link(path, other)
        other.write_text('{"status":"failed"}')
    os.utime(other, ns=(old.st_atime_ns, old.st_mtime_ns))
    if replacement:
        os.replace(other, path)
    try:
        assert read()[0]['status'] == 'failed'
        assert reads == ['job', 'job']
    finally:
        other.unlink(missing_ok=True)


def test_add_remove_and_directory_replacement_restore_the_current_view(tmp_path):
    """New jobs, removed jobs and a replacement queue root cannot borrow stale rows."""
    root = tmp_path / 'queue'
    root.mkdir()
    (root / 'old.json').write_text('{"status":"complete"}')
    _index, _reads, _listings, read = _reader(root)
    assert read() == [{'status': 'complete'}]
    (root / 'new.json').write_text('{"status":"queued"}')
    (root / 'old.json').unlink()
    assert read() == [{'status': 'queued'}]
    root.rename(tmp_path / 'previous')
    root.mkdir()
    (root / 'new.json').write_text('{"status":"stopped"}')
    assert read() == [{'status': 'stopped'}]


def test_dynamic_rows_and_reused_pids_are_rechecked(tmp_path, monkeypatch):
    """Grace expiry and PID reuse stay on the live validation path without file changes."""
    path = tmp_path / 'job.json'
    path.write_text('{"status":"running","pid":123}')
    index, reads, _listings, read = _reader(tmp_path)
    monkeypatch.setattr('backend.services.queue_scan_index.psutil.pid_exists', lambda _pid: False)
    read(); read()
    assert reads == ['job', 'job']
    path.write_text('{"status":"complete","pid":123}')
    read(); read()
    assert len(reads) == 3
    monkeypatch.setattr('backend.services.queue_scan_index.psutil.pid_exists', lambda _pid: True)
    read()
    assert len(reads) == 4
    index.close()
    assert not index._rows
    read()
    assert not index._rows


def test_snapshot_rechecks_new_pid_evidence_and_later_pid_reuse(tmp_path, monkeypatch):
    """A static row without a PID must lose that shortcut when process evidence changes."""
    from backend.services import queue_scan_index as module
    path = tmp_path / 'job.json'
    path.write_text('{"filename":"job","status":"complete","pid":null}')
    index, reads, _listings, read = _reader(tmp_path)
    read(as_snapshot=True)
    assert 'job' in index._static_rows
    path.write_text('{"filename":"job","status":"complete","pid":1234}')
    live = [False]
    monkeypatch.setattr(module.psutil, 'pid_exists', lambda pid: live[0])
    read(as_snapshot=True)
    assert 'job' not in index._static_rows and len(reads) == 2
    read(as_snapshot=True)
    assert len(reads) == 2
    live[0] = True
    read(as_snapshot=True)
    assert len(reads) == 3


def test_custom_dynamic_checks_keep_their_full_record_in_shared_snapshots(tmp_path):
    """Only the standard queue classifier can use compact/static hints."""
    path = tmp_path / 'job.json'
    path.write_text('{"filename":"job","status":"complete","custom_dynamic":true}')
    index, reads = QueueScanIndex(), []

    def load(key):
        """Read isolated JSON with an extra field needed by a custom callback."""
        reads.append(key)
        return json.loads(path.read_text())

    def dynamic(row):
        """Require a field that deliberately is not in the compact queue view."""
        return row['custom_dynamic']

    for _ in range(3):
        snapshot = index.read(tmp_path, lambda root: ['job'], load, dynamic,
                              lambda key: _signature(path), as_snapshot=True)
        assert snapshot.rows()[0]['custom_dynamic'] is True
    assert reads == ['job'] * 3 and not index._static_rows


def test_failed_load_is_retried_and_cache_bounds_do_not_truncate_history(tmp_path):
    """Read failures cannot become cached success; limits affect retention, never results."""
    path = tmp_path / 'job.json'
    path.write_text('{')
    index, reads, _listings, read = _reader(tmp_path, max_rows=1, max_bytes=32)
    with pytest.raises(ValueError):
        read()
    with pytest.raises(ValueError):
        read()
    path.write_text('{"status":"complete"}')
    (tmp_path / 'other.json').write_text('{"status":"stopped"}')
    assert len(read()) == len(read()) == 2
    assert len(index._rows) <= 1 and index._bytes <= 32
    assert reads[:2] == ['job', 'job']


def test_native_v9_queue_decodes_only_changed_records(tmp_path, monkeypatch):
    """Retained native metadata is cached, while new completion evidence appears immediately."""
    import uuid
    from api import backtest_v9 as bt
    monkeypatch.setattr(bt, 'PBGDIR', tmp_path)
    monkeypatch.setattr(bt, '_queue_index', QueueScanIndex())
    root = tmp_path / 'data' / 'bt_v9_queue'
    root.mkdir(parents=True)
    ids = [str(uuid.UUID(int=i + 1)) for i in range(100)]
    for job in ids:
        (root / (job + '.json')).write_text(json.dumps({
            'filename': job, 'name': 'synthetic', 'created_at': 100,
            'status_override': 'stopped', 'config_snapshot': {'padding': 'x' * 8192},
        }))
    calls, original = [], bt._read
    def counted(path, *args, **kwargs):
        """Count real managed-file reads, not synthetic timing thresholds."""
        calls.append(path.name)
        return original(path, *args, **kwargs)
    monkeypatch.setattr(bt, '_read', counted)
    assert len(bt._queue()) == 100
    cold = len(calls)
    assert cold == 200
    assert len(bt._queue()) == 100 and len(calls) == cold
    (root / (ids[0] + '.state.json')).write_text('{"returncode":0}')
    rows = bt._queue()
    assert rows[0]['status'] == 'complete' and len(calls) == cold + 2
    assert 'config_snapshot' not in rows[0]


@pytest.mark.parametrize('as_snapshot', [False, True])
def test_v8_queue_sees_changes_inside_existing_state_directory(tmp_path, monkeypatch, as_snapshot):
    """A state-only update cannot hide behind an unchanged queue directory timestamp."""
    from api import backtest_v8 as bt
    monkeypatch.setattr(bt, '_queue_dir', lambda: tmp_path)
    monkeypatch.setattr(bt, '_queue_index', QueueScanIndex())
    (tmp_path / 'job.json').write_text('{"filename":"job","name":"synthetic"}')
    state = tmp_path / 'state'
    state.mkdir()
    target = state / 'job.json'
    target.write_text('{"returncode":0}')
    def rows():
        """Exercise both the existing direct reader and the shared scheduler snapshot."""
        return (bt._scan_queue_snapshot(tmp_path).rows(status_only=True) if as_snapshot
                else bt._scan_queue(tmp_path))

    assert rows()[0]['status'] == 'complete'
    old = tmp_path.stat().st_mtime_ns
    target.write_text('{"returncode":1}')
    assert tmp_path.stat().st_mtime_ns == old
    assert rows()[0]['status'] == 'error'
