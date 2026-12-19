"""Offline boundary checks for VPS and master action transcripts."""

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

import api.vps as vps
from master import async_logs as logs


@pytest.fixture
def project(tmp_path, monkeypatch):
    """Use an isolated project for every resolver, subscription and download."""
    monkeypatch.setattr(logs, "_project_root", lambda: tmp_path)
    monkeypatch.setattr(vps, "_streamer", logs.AsyncLogStreamer)
    return tmp_path


@pytest.mark.parametrize("alias", [
    "VPSAction:host:../vps-update.log", "VPSAction:host:/vps-update.log",
    r"VPSAction:host:vps-dir\other.log", "VPSAction:host:unrelated.log",
    "VPSAction:host:vps-update.log.bad", "VPSAction:host:vps-update.log\n",
    "VPSAction:host:vps-update\x00.log", "VPSAction:host:vps-update.2.3",
    "VPSAction:..:vps-update", "VPSAction:host\n:vps-update", "VPSAction::update",
    "VPSAction:host", "VPSAction:host:other:vps-update.log", "MasterAction:",
    "MasterAction:../master-update.log", "MasterAction:/master-update.log",
    "MasterAction:vps-setup.log", "MasterAction:master-update.log.1/other.log",
    "MasterAction:unrelated.log", "MasterAction:master-" + "a" * 256,
])
def test_rejected_action_never_reaches_generic_logs(project, alias, monkeypatch):
    """Invalid aliases are rejected before looking up files or creating subscriptions."""
    monkeypatch.setattr(logs, "local_logs_dir", lambda: pytest.fail("generic fallback"))
    monkeypatch.setattr(logs, "_task_directory", lambda _: pytest.fail("filesystem lookup"))
    assert logs.resolve_local_log_path(alias) is None
    assert logs.AsyncLogStreamer.get_local_logs(alias) == ([], 0)
    ws = AsyncMock()
    assert asyncio.run(vps._cmd_subscribe_local_logs(ws, {"file": alias})) is None
    assert ws.send_json.await_args.args[0]["type"] == "error"


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("alias,filename", [
    ("VPSAction:host-a:init", "vps_init.log"),
    ("VPSAction:host-a:setup", "vps_setup.log"),
    ("VPSAction:host-a:vps-update.2", "vps-update.log.2"),
    ("VPSAction:host-a:vps-setup--run-123.log", "vps-setup--run-123.log"),
    ("VPSAction:host-a:master-update-pbgui", "master-update-pbgui.log"),
    ("MasterAction:update", "vps_update.log"),
    ("MasterAction:master-update-pb9.log.1", "master-update-pb9.log.1"),
])
def test_action_snapshot_and_stream_use_the_selected_directory(project, legacy, alias, filename):
    """Both layouts support historical names, concrete runs and rotations."""
    root = project / ("data/vpsmanager" if legacy else "data/logs/vps-manager")
    if alias.startswith("VPSAction:"):
        root = root / "hosts/host-a"
    elif not legacy:
        root = root / "master"
    root.mkdir(parents=True)
    path = root / filename
    path.write_bytes(b"initial\n")
    assert logs.resolve_local_log_path(alias) == path
    assert logs.AsyncLogStreamer.get_local_logs(alias) == (["initial"], 8)
    assert path in [logs.resolve_local_log_path(name) for name in logs._list_vps_task_log_aliases()]
    ws = AsyncMock()
    sub = asyncio.run(vps._cmd_subscribe_local_logs(ws, {"file": alias, "start_at_end": True}))
    assert sub.pos == 8
    with path.open("ab") as handle:
        handle.write(b"added\n")
    assert logs.AsyncLogStreamer.read_local_log_delta(sub) == ["added"]


@pytest.mark.parametrize("directory", ["data/logs/vps-manager/hosts/host-a", "data/vpsmanager/hosts/host-a",
                                      "data/logs/vps-manager/master", "data/vpsmanager"])
@pytest.mark.parametrize("swap", ["file", "directory", "parent"])
def test_action_links_are_rejected_even_after_subscription(project, directory, swap):
    """A replaced file or intermediate directory cannot redirect a live cursor."""
    host = "hosts" in Path(directory).parts
    alias = "VPSAction:host-a:vps-update" if host else "MasterAction:master-update"
    path = project / directory / ("vps-update.log" if host else "master-update.log")
    path.parent.mkdir(parents=True)
    path.write_bytes(b"initial\n")
    stream = logs.AsyncLogStreamer
    _, _, sub = stream.initialize_local_log_subscription(path, alias)
    target = {"file": path, "directory": path.parent, "parent": path.parent.parent}[swap]
    moved = target.rename(project / "moved")
    target.symlink_to(moved, target_is_directory=swap != "file")
    with (moved / path.relative_to(target)).open("ab") as handle:
        handle.write(b"outside\n")
    assert alias not in logs._list_vps_task_log_aliases()
    assert logs.resolve_local_log_path(alias) is None
    assert stream.get_local_logs(alias) == ([], 0)
    assert stream.read_local_log_delta(sub) == []
    assert stream.initialize_local_log_subscription(path, alias, start_at_end=True)[1] == 0


def test_action_log_created_after_subscription(project):
    """Missing transcripts stay subscribable without creating any log or lock file."""
    alias = "MasterAction:master-update"
    path = logs.resolve_local_log_path(alias)
    path.parent.mkdir(parents=True)
    _, _, sub = logs.AsyncLogStreamer.initialize_local_log_subscription(path, alias)
    assert not list(path.parent.iterdir())
    path.write_bytes(b"started\n")
    assert logs.AsyncLogStreamer.read_local_log_delta(sub) == ["started"]
    assert logs.resolve_local_log_path("vps-manager/master/master-update.log") is None


def test_download_rejects_linked_task_lock(project):
    """A download cannot follow a linked rotation lock or change its target."""
    alias = "MasterAction:master-update.1"
    path = logs.resolve_local_log_path(alias)
    path.parent.mkdir(parents=True)
    path.write_bytes(b"transcript\n")
    target = project / "other"
    target.write_bytes(b"unchanged")
    lock = path.parent / "master-update.log.lock"
    lock.symlink_to(target)
    request = {"file": alias, "purpose": "download", "request_id": "fixture"}
    result = vps._cmd_get_local_logs(request)
    assert result["purpose"] == "download" and result["request_id"] == "fixture"
    assert result["lines"] == [] and result["file_size"] == 0
    assert target.read_bytes() == b"unchanged"
    lock.unlink()
    assert vps._cmd_get_local_logs(request)["lines"] == ["transcript"]


def test_direct_task_path_cannot_redirect_to_another_local_log(project):
    """Neither an action alias nor a generic file request can use a linked transcript."""
    directory = project / "data/logs"
    path = directory / "vps-manager/hosts/fixture/vps-update.log"
    path.parent.mkdir(parents=True)
    other = directory / "other.log"
    other.write_bytes(b"other\n")
    path.symlink_to(other)
    for name in ("VPSAction:fixture:vps-update.log", str(path.relative_to(directory))):
        result = vps._cmd_get_local_logs({"file": name, "purpose": "download"})
        assert result["lines"] == [] and result["file_size"] == 0
    assert logs.AsyncLogStreamer.get_local_logs("other.log") == (["other"], 6)
