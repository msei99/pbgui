"""Offline regression tests for display coverage caching and external file changes."""

import os

import numpy as np
import pytest

from backend.market import market_data as market


@pytest.fixture(autouse=True)
def empty_cache():
    """Keep summary values isolated between tests and release them after each case."""
    market._cached_npz_hours.cache_clear()
    yield
    market._cached_npz_hours.cache_clear()


def _write(path, hours):
    """Write a small real NPZ file using only the temporary test tree."""
    candles = np.array([(hour * 3_600_000,) for hour in hours], dtype=[("ts", "i8")])
    with path.open("wb") as output:
        np.savez(output, candles=candles)


def test_unchanged_files_decode_once_and_return_independent_sets(tmp_path, monkeypatch):
    """Repeated inventory reads skip decompression without exposing mutable cached values."""
    path = tmp_path / "day.npz"
    _write(path, [0, 4, 4, 23])
    calls = []
    original = market.np.load

    def load(*args, **kwargs):
        """Count actual NPZ decoding."""
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(market.np, "load", load)
    first = market._hours_from_npz(path)
    first.clear()
    assert market._hours_from_npz(path) == {"00", "04", "23"}
    assert len(calls) == 1


@pytest.mark.parametrize("operation", ["replace", "preserved_mtime", "delete_recreate"])
def test_external_changes_are_visible_immediately(tmp_path, operation):
    """Replacement, in-place changes and deletion invalidate coverage without waiting for TTL."""
    path = tmp_path / "day.npz"
    _write(path, [1])
    assert market._hours_from_npz(path) == {"01"}
    original = path.stat()
    if operation == "replace":
        other = tmp_path / "new.npz"
        _write(other, [2])
        os.replace(other, path)
    else:
        if operation == "delete_recreate":
            path.unlink()
            assert market._hours_from_npz(path) == set()
        _write(path, [2])
        if operation == "preserved_mtime":
            os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns))
    assert market._hours_from_npz(path) == {"02"}


def test_corrupt_files_are_not_cached_and_can_be_repaired(tmp_path, monkeypatch):
    """Failed parsing retries even when no filesystem signature changed."""
    path = tmp_path / "day.npz"
    path.write_bytes(b"broken")
    assert market._hours_from_npz(path) == set()
    assert market._cached_npz_hours.cache_info().currsize == 0
    _write(path, [5])
    assert market._hours_from_npz(path) == {"05"}


def test_replacement_during_decode_is_not_cached(tmp_path, monkeypatch):
    """A concurrently replaced file cannot publish old coverage under a trusted identity."""
    path = tmp_path / "day.npz"
    other = tmp_path / "new.npz"
    _write(path, [1])
    _write(other, [2])
    original = market.np.load

    def load(*args, **kwargs):
        """Replace the path while its original descriptor remains open."""
        loaded = original(*args, **kwargs)
        os.replace(other, path)
        return loaded

    with monkeypatch.context() as scoped:
        scoped.setattr(market.np, "load", load)
        assert market._hours_from_npz(path) == set()
        assert market._cached_npz_hours.cache_info().currsize == 0
    assert market._hours_from_npz(path) == {"02"}


def test_expiry_and_bounded_retention(tmp_path, monkeypatch):
    """Stable identities still expire within five minutes and have a fixed entry cap."""
    path = tmp_path / "day.npz"
    _write(path, [3])
    now = [300.0]
    monkeypatch.setattr(market.time, "monotonic", lambda: now[0])
    assert market._hours_from_npz(path) == {"03"}
    assert market._hours_from_npz(path) == {"03"}
    assert market._cached_npz_hours.cache_info().misses == 1
    now[0] += 300
    assert market._hours_from_npz(path) == {"03"}
    assert market._cached_npz_hours.cache_info().misses == 2
    assert market._cached_npz_hours.cache_info().maxsize == 4096


def test_symlinks_remain_readable_without_cached_results(tmp_path):
    """Symlink readers see current targets while only regular paths retain summaries."""
    target, link = tmp_path / "target.npz", tmp_path / "link.npz"
    _write(target, [7])
    link.symlink_to(target)
    assert market._hours_from_npz(link) == {"07"}
    assert market._cached_npz_hours.cache_info().currsize == 0
    _write(target, [8])
    assert market._hours_from_npz(link) == {"08"}
