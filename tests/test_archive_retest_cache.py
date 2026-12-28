"""Run-index caching preserves freshness, isolation, concurrency and shutdown ownership."""

import json
import os
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from backend.backtest import archive_retest_cache as cache_module
from backend.backtest.archive_retest_cache import ArchiveRetestRunCache


def _write(path, status="queued"):
    """Create isolated history with mutable nested result state."""
    path.write_text(json.dumps({"runs": [{"id": "run", "status": status, "result": {"items": [1]}}]}))


def _loader(calls):
    """Count actual decodes while matching the existing loader's error fallback."""
    def read(path):
        """Load only the test's temporary file."""
        calls.append(path)
        try:
            return json.loads(path.read_text())
        except (OSError, ValueError):
            return {}
    return read


def test_unchanged_index_decodes_once_and_returns_independent_records(tmp_path):
    """Caller mutations, including nested values, cannot change later reads."""
    path = tmp_path / "runs.json"
    _write(path)
    cache, calls = ArchiveRetestRunCache(), []
    first = cache.read(path, _loader(calls))
    first[0]["result"]["items"].append(2)
    first.append({"id": "unsaved"})
    assert cache.read(path, _loader(calls)) == [{"id": "run", "status": "queued", "result": {"items": [1]}}]
    assert len(calls) == 1


@pytest.mark.parametrize("replace", [False, True])
def test_same_size_update_with_restored_mtime_is_seen(tmp_path, replace):
    """Inode/ctime checks catch external writers even when size and mtime match."""
    path = tmp_path / "runs.json"
    _write(path, "queued")
    cache, calls = ArchiveRetestRunCache(), []
    cache.read(path, _loader(calls))
    previous = path.stat()
    target = tmp_path / "replacement.json" if replace else path
    _write(target, "failed")
    os.utime(target, ns=(previous.st_atime_ns, previous.st_mtime_ns))
    if replace:
        os.replace(target, path)
    assert path.stat().st_size == previous.st_size
    assert cache.read(path, _loader(calls))[0]["status"] == "failed"
    assert len(calls) == 2


def test_missing_or_invalid_file_does_not_keep_old_or_failed_snapshot(tmp_path):
    """Deletion and parse errors are retried rather than cached as stale history."""
    path = tmp_path / "runs.json"
    _write(path)
    cache, calls = ArchiveRetestRunCache(), []
    cache.read(path, _loader(calls))
    path.unlink()
    assert cache.read(path, _loader(calls)) == []
    path.write_text("{")
    assert cache.read(path, _loader(calls)) == []
    assert cache.read(path, _loader(calls)) == []
    _write(path, "failed")
    assert cache.read(path, _loader(calls))[0]["status"] == "failed"
    assert len(calls) == 5


def test_change_during_read_is_not_assigned_to_wrong_signature(tmp_path):
    """A concurrent replacement cannot label old decoded records as the new file."""
    path = tmp_path / "runs.json"
    _write(path)
    cache, calls = ArchiveRetestRunCache(), []
    def replacing_loader(path):
        """Model another process publishing after the old file was opened."""
        old = _loader(calls)(path)
        _write(path, "failed")
        return old
    assert cache.read(path, replacing_loader)[0]["status"] == "queued"
    assert cache.read(path, _loader(calls))[0]["status"] == "failed"
    assert len(calls) == 2


def test_ttl_size_and_single_path_bounds(tmp_path, monkeypatch):
    """Only one appropriately sized snapshot lives for the configured interval."""
    now = [0.0]
    monkeypatch.setattr(cache_module, "monotonic", lambda: now[0])
    path, other = tmp_path / "runs.json", tmp_path / "other.json"
    _write(path)
    _write(other)
    cache, calls = ArchiveRetestRunCache(ttl_seconds=10), []
    cache.read(path, _loader(calls))
    now[0] = 11
    cache.read(path, _loader(calls))
    cache.read(other, _loader(calls))
    cache.read(path, _loader(calls))
    assert len(calls) == 4
    small = ArchiveRetestRunCache(max_file_bytes=1)
    small.read(path, _loader(calls))
    small.read(path, _loader(calls))
    assert len(calls) == 6


def test_parallel_readers_share_one_decode_without_sharing_mutations(tmp_path):
    """Overlapping worker/API readers coalesce under the cache's reentrant lock."""
    path = tmp_path / "runs.json"
    _write(path)
    cache, calls, start = ArchiveRetestRunCache(), [], threading.Barrier(4)
    def read():
        """Enter together and mutate only the returned private record."""
        start.wait(timeout=3)
        result = cache.read(path, _loader(calls))
        result[0]["result"]["items"].append(2)
        return result
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: read(), range(4)))
    assert len(calls) == 1
    assert all(result[0]["result"]["items"] == [1, 2] for result in results)


def test_active_and_id_views_never_unpack_terminal_history(tmp_path, monkeypatch):
    """Repeated idle supervision copies only pending work, keeping history and IDs isolated."""
    path = tmp_path / "runs.json"
    terminal = {"id": "old", "status": "complete", "result": {"cleanup": {"complete": True},
                                                                       "history": list(range(20000))}}
    pending = {"id": "new", "status": "queued", "result": {"nested": [1]}}
    path.write_text(json.dumps({"runs": [terminal, pending]}))
    cache, calls = ArchiveRetestRunCache(), []
    assert cache.read_active(path, _loader(calls)) == [pending]
    unpacked, unpack = [], cache_module.loads

    def counted(data):
        """Record packed bytes touched during supervision, never the large full snapshot."""
        unpacked.append(len(data))
        return unpack(data)

    monkeypatch.setattr(cache_module, "loads", counted)
    for _ in range(3):
        assert cache.known_ids(path, _loader(calls)) == frozenset({"old", "new"})
        active = cache.read_active(path, _loader(calls))
        assert active == [pending]
        active[0]["result"]["nested"].append(2)
    assert len(calls) == 1 and len(unpacked) == 3
    assert max(unpacked) < 1000
    terminal["status"] = "processing"
    path.write_text(json.dumps({"runs": [terminal]}))
    assert cache.known_ids(path, _loader(calls)) == frozenset({"old"})
    assert cache.read_active(path, _loader(calls)) == [terminal]


@pytest.mark.parametrize("version,status,cleanup,expected", [
    ("v7", "complete", {"complete": True}, False),
    ("v7", "complete", {"errors": ["legacy"]}, False),
    ("v7", "complete", None, True),
    ("v9", "complete", {"complete": False}, True),
    ("v9", "complete", {"complete": True}, False),
    ("v9", "queued", None, True), ("v8", "processing", None, True),
    ("v9", "error", None, False),
])
def test_attention_projection_preserves_cleanup_retry_rules(version, status, cleanup, expected):
    """Terminal filtering keeps PB9 finalization and legacy cleanup semantics intact."""
    assert cache_module.retest_needs_attention({"backtest_version": version, "status": status,
                                               "result": {"cleanup": cleanup}}) is expected


def test_idle_supervision_avoids_full_history_and_updates_preserve_terminal_runs(tmp_path, monkeypatch):
    """Only actual pending changes hydrate history, under the existing transaction lock."""
    from api import backtest_v7 as bt
    from backend.pb9 import pb9_archive_retests
    monkeypatch.setattr(bt, "_archive_retests_dir", lambda: tmp_path)
    monkeypatch.setattr(bt, "_archive_retest_runs_cache", ArchiveRetestRunCache())
    monkeypatch.setattr(pb9_archive_retests, "recover_runs", lambda: None)
    monkeypatch.setattr(bt, "_mark_archive_retest_schedule_result", lambda *args: None)
    terminal = {"id": "old", "status": "complete", "result": {"cleanup": {"complete": True}, "history": [1, 2]}}
    pending = {"id": "active", "status": "queued", "queue_filename": "job", "backtest_version": "v8"}
    bt._save_archive_retest_runs([terminal, pending])
    reads, full_read = [], bt._load_archive_retest_runs

    def counted():
        """Count full history hydration across idle and changed worker ticks."""
        reads.append(1)
        return full_read()

    monkeypatch.setattr(bt, "_load_archive_retest_runs", counted)
    monkeypatch.setattr(bt, "_queue_status", lambda *args: "running")
    bt._process_archive_retest_completions()
    bt._process_archive_retest_completions()
    assert reads == []
    monkeypatch.setattr(bt, "_queue_status", lambda *args: "error")
    bt._process_archive_retest_completions()
    assert len(reads) == 1
    stored = full_read()
    assert stored[0] == terminal and stored[1]["status"] == "error"
    bt._process_archive_retest_completions()
    assert len(reads) == 1


def test_pb8_retest_status_reads_one_job_and_rejects_nested_names(tmp_path, monkeypatch):
    """A single-job status read keeps the managed-name boundary and deletion race behavior."""
    from fastapi import HTTPException
    from api import backtest_v7 as bt, backtest_v8 as native
    monkeypatch.setattr(native, '_queue_dir', lambda: tmp_path)
    (tmp_path / 'job.json').write_text('{}')
    calls = []

    def read(path):
        """Expose exactly which queue record was inspected."""
        calls.append(path.name)
        return {'status': 'complete'}

    monkeypatch.setattr(native, '_queue_item', read)
    monkeypatch.setattr(native, '_load_queue', lambda: pytest.fail('Single status scanned all jobs'))
    assert bt._queue_status('job', 'v8') == 'complete'
    assert calls == ['job.json']
    for invalid in ('nested/job', '../job', 'job\\other', 'job\x00other'):
        with pytest.raises(HTTPException):
            bt._queue_status(invalid, 'v8')
    assert calls == ['job.json']

    def deleted(path):
        """Model deletion after the existence check."""
        raise FileNotFoundError(path)

    monkeypatch.setattr(native, '_queue_item', deleted)
    assert bt._queue_status('job', 'v8') == 'missing'


def test_api_save_and_worker_shutdown_invalidate_snapshot(tmp_path, monkeypatch):
    """Persistence and controller shutdown release the API-owned cache."""
    import asyncio
    from api import backtest_v7 as bt
    cache = ArchiveRetestRunCache()
    monkeypatch.setattr(bt, "_archive_retest_runs_cache", cache)
    monkeypatch.setattr(bt, "_archive_retests_dir", lambda: tmp_path)
    calls = []
    monkeypatch.setattr(bt, "load_json_file", _loader(calls))
    bt._save_archive_retest_runs([{"id": "before"}])
    assert bt._load_archive_retest_runs() == [{"id": "before"}]
    bt._save_archive_retest_runs([{"id": "after"}])
    assert bt._load_archive_retest_runs() == [{"id": "after"}]
    asyncio.run(bt.ArchiveRetestWorker().stop())
    assert cache._snapshot is None
    assert bt._load_archive_retest_runs() == [{"id": "after"}]
    assert len(calls) == 3
