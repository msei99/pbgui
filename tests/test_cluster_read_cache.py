"""Unchanged verification evidence is reused without accepting changed cluster files."""

import hashlib
import json
import os
from pathlib import Path

import pytest

from backend.core import verified_file_cache as cache_module
from backend.core.verified_file_cache import FileDigestCache, VerificationCache, file_set_identity
from master import cluster_state as state

CLUSTER_ID = 'pbgui-cluster-00000000-0000-4000-8000-000000000001'
NODE_ID = 'pbgui-node-00000000-0000-4000-8000-00000000000a'


@pytest.fixture
def root(tmp_path, monkeypatch):
    """Publish signed synthetic membership below a private temporary cluster root."""
    path = tmp_path / 'cluster'
    monkeypatch.setattr(state, '_materialized_hash_proofs', VerificationCache())
    monkeypatch.setattr(state, '_checkpoint_file_digests', FileDigestCache())
    state.ensure_local_identity(path, cluster_id=CLUSTER_ID, node_id=NODE_ID, created_at=100)
    state.append_operation(path, 'ADD_NODE', {'node_id': NODE_ID, 'role': 'master', 'pbname': 'old'}, created_at=101)
    state.rebuild_materialized_state(path)
    return path


def test_unchanged_snapshot_reuses_hash_but_returns_independent_decoded_state(root, monkeypatch):
    """Only successful content verification is cached, not mutable state or authorization."""
    original, hashes = state._materialized_snapshot_hash, []
    def counted(value):
        """Count expensive canonical serialization after the initial publication."""
        hashes.append(True)
        return original(value)
    monkeypatch.setattr(state, '_materialized_snapshot_hash', counted)
    first = state.read_materialized_state(root)
    first['desired_state']['not_persisted'] = True
    assert 'not_persisted' not in state.read_materialized_state(root)['desired_state']
    assert len(hashes) == 1


def test_same_size_snapshot_tampering_with_restored_mtime_is_rejected(root):
    """Cached proof cannot hide a changed publication, even when size and mtime match."""
    state.read_materialized_state(root)
    path = root / 'cluster_nodes.json'
    before = path.stat()
    raw = path.read_text()
    assert '"old"' in raw
    path.write_text(raw.replace('"old"', '"bad"'))
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert path.stat().st_size == before.st_size
    with pytest.raises(state.ClusterStateError, match='incomplete'):
        state._read_committed_materialized_state(root)
    recovered = state.read_materialized_state(root)
    assert recovered['cluster_nodes']['nodes'][NODE_ID]['pbname'] == 'old'


def test_changed_expected_hash_is_revalidated_and_failure_is_not_cached(root, monkeypatch):
    """Replacing the commit cannot borrow the previous publication's successful proof."""
    state.read_materialized_state(root)
    path = root / 'snapshot_commit.json'
    commit = json.loads(path.read_text())
    commit['snapshot_hash'] = '0' * 64
    path.write_text(json.dumps(commit))
    calls, original = [], state._materialized_snapshot_hash
    def counted(value):
        """Invalid evidence must go through verification on every attempt."""
        calls.append(True)
        return original(value)
    monkeypatch.setattr(state, '_materialized_snapshot_hash', counted)
    for _ in range(2):
        with pytest.raises(state.ClusterStateError, match='incomplete'):
            state._read_committed_materialized_state(root)
    assert len(calls) == 2


def test_snapshot_change_while_decoding_does_not_use_old_proof(root, monkeypatch):
    """A publication changing between its read boundaries remains a retry/rebuild condition."""
    state.read_materialized_state(root)
    original = state._read_json
    def changing(path):
        """Change one temporary file after its old value has been decoded."""
        value = original(path)
        if Path(path).name == 'desired_state.json':
            Path(path).write_text(json.dumps({**value, 'changed': True}))
        return value
    monkeypatch.setattr(state, '_read_json', changing)
    with pytest.raises(state.ClusterStateError, match='changed during read'):
        state._read_committed_materialized_state(root)


@pytest.mark.parametrize('invalid_hash', [None, 123, [], {}])
def test_invalid_hash_types_never_borrow_existing_verification(root, invalid_hash):
    """Commit identity preserves the original strict comparison with a string digest."""
    state.read_materialized_state(root)
    path = root / 'snapshot_commit.json'
    value = json.loads(path.read_text())
    value['snapshot_hash'] = invalid_hash
    path.write_text(json.dumps(value))
    with pytest.raises(state.ClusterStateError, match='incomplete'):
        state._read_committed_materialized_state(root)


def test_digest_reuses_only_unchanged_regular_file_evidence(tmp_path, monkeypatch):
    """In-place hard-link edits, inode replacement and symlinks invalidate content reuse."""
    path, alias = tmp_path / 'object.json', tmp_path / 'alias'
    path.write_bytes(b'aaaa')
    cache, opens = FileDigestCache(), []
    original = cache_module.os.open
    def counted(*args, **kwargs):
        """Count actual file opens rather than depending on wall-clock timing."""
        opens.append(True)
        return original(*args, **kwargs)
    monkeypatch.setattr(cache_module.os, 'open', counted)
    assert cache.sha256(path) == cache.sha256(path) == hashlib.sha256(b'aaaa').hexdigest()
    assert len(opens) == 1
    before = path.stat()
    os.link(path, alias)
    alias.write_bytes(b'bbbb')
    os.utime(alias, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert cache.sha256(path) == hashlib.sha256(b'bbbb').hexdigest()
    other = tmp_path / 'replacement'
    other.write_bytes(b'cccc')
    os.utime(other, ns=(before.st_atime_ns, before.st_mtime_ns))
    os.replace(other, path)
    assert cache.sha256(path) == hashlib.sha256(b'cccc').hexdigest()
    path.unlink()
    path.symlink_to(alias)
    with pytest.raises(OSError, match='regular'):
        cache.sha256(path)
    assert len(opens) == 3


def test_digest_and_verification_caches_have_absolute_ttl_and_size_bounds(tmp_path, monkeypatch):
    """Hot reads do not extend the lifetime of successful verification evidence."""
    now, opens = [0.0], []
    monkeypatch.setattr(cache_module.time, 'monotonic', lambda: now[0])
    original = cache_module.os.open
    def counted(*args, **kwargs):
        """Observe real recomputation after expiration."""
        opens.append(True)
        return original(*args, **kwargs)
    monkeypatch.setattr(cache_module.os, 'open', counted)
    cache = FileDigestCache(max_entries=2, ttl_seconds=10)
    path = tmp_path / 'first'
    path.write_bytes(b'one')
    cache.sha256(path)
    now[0] = 9
    cache.sha256(path)
    now[0] = 11
    cache.sha256(path)
    assert len(opens) == 2
    for name in ('second', 'third'):
        item = tmp_path / name
        item.write_text(name)
        cache.sha256(item)
    assert len(cache._digests) <= 2 and len(cache._proofs._values) <= 2
    cache.clear()
    assert not cache._digests and not cache._proofs._values


def test_file_change_during_hashing_never_publishes_a_cached_digest(tmp_path, monkeypatch):
    """Both descriptor and path evidence must still match after reading the payload."""
    path = tmp_path / 'object'
    path.write_bytes(b'aaaa')
    before = path.stat()
    original = hashlib.sha256
    class ChangingHash:
        """Model an external write exactly while the old bytes are being hashed."""
        def __init__(self):
            """Keep the actual digest implementation for the old bytes."""
            self.value = original()
        def update(self, value):
            """Preserve size/mtime while changing the file through its real descriptor."""
            self.value.update(value)
            path.write_bytes(b'bbbb')
            os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        def hexdigest(self):
            """Expose the real result if publication were incorrectly attempted."""
            return self.value.hexdigest()
    monkeypatch.setattr(cache_module.hashlib, 'sha256', ChangingHash)
    cache = FileDigestCache()
    with pytest.raises(OSError, match='changed while hashing'):
        cache.sha256(path)
    assert not cache._digests and not cache._proofs._values


def test_checkpoint_permission_repair_does_not_churn_unchanged_ctime(tmp_path):
    """Owner-only checks remain active but do not chmod already correct checkpoint files."""
    from master.cluster_checkpoint import _read_checkpoint_commit_unlocked
    path = tmp_path / 'checkpoints' / 'commit.json'
    path.parent.mkdir()
    path.write_text('{"schema_version":1}')
    path.chmod(0o600)
    before = path.stat().st_ctime_ns
    assert _read_checkpoint_commit_unlocked(tmp_path) == {'schema_version': 1}
    assert path.stat().st_ctime_ns == before
    path.chmod(0o644)
    _read_checkpoint_commit_unlocked(tmp_path)
    assert path.stat().st_mode & 0o777 == 0o600


def test_snapshot_identity_checks_a_link_target_as_well_as_the_link(tmp_path):
    """The existing snapshot-reader semantics cannot hide a changed external target."""
    path, link = tmp_path / 'target', tmp_path / 'link'
    path.write_bytes(b'aaaa')
    link.symlink_to(path)
    before = file_set_identity((link,))
    path.write_bytes(b'bbbb')
    assert file_set_identity((link,)) != before


def test_unsupported_stat_identities_fall_back_to_full_hashing(tmp_path, monkeypatch):
    """Platforms without POSIX ctime guarantees retain the original full verification path."""
    monkeypatch.setattr(cache_module, 'STAT_IDENTITIES_SUPPORTED', False)
    path = tmp_path / 'object'
    path.write_bytes(b'test')
    cache = FileDigestCache()
    cache.sha256(path); cache.sha256(path)
    assert not cache._digests and not cache._proofs._values
