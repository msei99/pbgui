"""Offline regressions for stale cross-generation ownership after a Cluster stop."""

import json
from types import SimpleNamespace

import pytest

from backend.services import passivbot_account_guard as guard
from master.cluster_state import append_operation, ensure_local_identity, rebuild_materialized_state


@pytest.fixture
def stopped_account(tmp_path, monkeypatch):
    """Publish an authentic stop while retaining an older enabled PB7 config."""
    root = tmp_path / "data" / "cluster"
    identity = ensure_local_identity(root, role="master", pbname="fixture")
    append_operation(root, "UPSERT_CONFIG", {
        "instance": "old-pb7", "version": "7", "desired_state": "stopped",
        "assigned_host": identity["node_id"], "config_manifest_hash": "sha256:" + "a" * 64,
    })
    rebuild_materialized_state(root)
    directory = tmp_path / "data" / "run_v7" / "old-pb7"
    directory.mkdir(parents=True)
    (directory / "config.json").write_text(json.dumps({
        "live": {"user": "fixture"}, "pbgui": {"enabled_on": "remote", "version": 6},
    }))
    monkeypatch.setattr(guard.psutil, "process_iter", lambda: [])
    return tmp_path, root, directory


@pytest.mark.parametrize("runtime", ["pb8", "pb9"])
def test_committed_stop_supersedes_stale_enabled_config(stopped_account, runtime):
    """An authoritative stop releases the account without rewriting remote configs."""
    pbgdir, root, old = stopped_account
    before = (old / "config.json").read_bytes()
    with guard.account_start_lock(pbgdir, "fixture", runtime, pbgdir / "new"):
        pass
    assert (old / "config.json").read_bytes() == before


def test_stopped_account_still_blocks_while_process_runs(stopped_account, monkeypatch):
    """A stop operation never authorizes two live processes on the same account."""
    pbgdir, root, old = stopped_account
    process = SimpleNamespace(cmdline=lambda: ["python", str(old / "config_run.json")])
    monkeypatch.setattr(guard.psutil, "process_iter", lambda: [process])
    with pytest.raises(guard.AccountConflictError, match="still traded") as caught:
        guard.check_account_conflict(pbgdir, "fixture", "pb8", pbgdir / "new")
    assert caught.value.code == "process_running"


@pytest.mark.parametrize("change", ["missing", "corrupt", "foreign", "uncommitted", "newer_local"])
def test_unverified_or_older_stop_cannot_relax_ownership(stopped_account, change):
    """Missing, torn, foreign and outdated snapshots retain the ownership barrier."""
    pbgdir, root, old = stopped_account
    if change == "missing":
        (root / "snapshot_commit.json").unlink()
    elif change == "corrupt":
        (root / "desired_state.json").write_text("{")
    elif change == "foreign":
        (root / "cluster_id").write_text("pbgui-cluster-00000000-0000-4000-8000-000000000099")
    elif change == "uncommitted":
        path = root / "desired_state.json"
        desired = json.loads(path.read_text())
        desired["instances"]["old-pb7"]["version"] = "999"
        path.write_text(json.dumps(desired))
    else:
        path = old / "config.json"
        config = json.loads(path.read_text())
        config["pbgui"]["version"] = 8
        path.write_text(json.dumps(config))
    with pytest.raises(guard.AccountConflictError) as caught:
        guard.check_account_conflict(pbgdir, "fixture", "pb8", pbgdir / "new")
    assert caught.value.code == "enabled_elsewhere"


@pytest.mark.parametrize("state,conflicted", [("running", False), ("stopped", True), (None, False)])
def test_only_explicit_unconflicted_stop_releases_account(stopped_account, state, conflicted):
    """Running, conflicted and unspecified records never supersede enabled metadata."""
    pbgdir, root, old = stopped_account
    desired = {"instances": {"old-pb7": {
        "version": "7", "desired_state": state, "conflicted": conflicted,
    }}}
    assert not guard._cluster_confirms_stopped(desired, "pb7", old)
