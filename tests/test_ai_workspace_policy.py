"""Offline checks for approval-bound workspace snapshots."""

import asyncio
import hashlib
import json
import os
from pathlib import Path
import sys

import pytest

from backend.ai import ai_capabilities as ai
from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService as Service


@pytest.mark.parametrize("ids", [None, [], "pb7", [None], ["pb7", "pb7"], ["../pb7"], ["/tmp"]])
def test_invalid_roots(ids):
    """Only distinct logical root IDs can select a workspace."""
    with pytest.raises(AICapabilityError, match="invalid"):
        Service._resolve_python_workspace_roots(ids)


@pytest.mark.parametrize("kind", ["symlink", "directory_link", "hardlink", "large", "fifo"])
def test_unsafe_source(tmp_path, kind):
    """Reject links, special files and excessive source files before approval."""
    target = tmp_path / "other"
    target.mkdir()
    fixture = target / "passivbot.py"
    fixture.write_text("private fixture")
    src = tmp_path / "src"
    if kind == "directory_link":
        src.symlink_to(target)
    else:
        src.mkdir()
        path = src / "passivbot.py"
        if kind == "symlink":
            path.symlink_to(fixture)
        elif kind == "hardlink":
            path.hardlink_to(fixture)
        elif kind == "large":
            path.write_bytes(b"x" * (ai._MAX_SOURCE_FILE_BYTES + 1))
        else:
            os.mkfifo(path)
    with pytest.raises(AICapabilityError, match="unsafe"):
        Service._workspace_preview({"pb7": tmp_path})


@pytest.mark.parametrize("change", ["removed", "changed", "legacy", "extra", "link"])
def test_approval_cannot_expand(tmp_path, change):
    """Refuse stale approvals before creating any sandbox files."""
    roots = {"pb8": tmp_path}
    path = tmp_path / "src/passivbot.py"
    path.parent.mkdir()
    path.write_text("original")
    data = Service._workspace_preview(roots)
    if change == "legacy":
        data["schema_version"] = 1
    elif change == "extra":
        data["source_sha256"]["../other"] = "fake"
    elif change == "changed":
        path.write_text("modified")
    else:
        path.unlink()
        if change == "link":
            other = tmp_path / "other"
            other.write_text("original")
            path.symlink_to(other)
    with pytest.raises(AICapabilityError):
        Service._python_workspace_mounts(tmp_path, roots, data)
    assert not (tmp_path / "workspace").exists()


def test_workspace_approval_and_cleanup(tmp_path, monkeypatch):
    """Exercise persisted approval through command creation with a simulated launch failure."""
    root = tmp_path / "pb7"
    src = root / "src"
    src.mkdir(parents=True)
    source = src / "passivbot.py"
    source.write_bytes(b"sample_source")
    (src / "unlisted.py").write_text("private fixture")
    monkeypatch.setattr("backend.core.pbgui_purefunc.pb7dir", lambda: str(root))
    monkeypatch.setattr(ai, "PBGDIR", tmp_path)
    monkeypatch.setattr(ai, "_BWRAP_PATH", Path(sys.executable))
    monkeypatch.setattr(Service, "_python_analysis_seccomp_fd", staticmethod(lambda: os.open(os.devnull, os.O_RDONLY)))
    snapshots = []

    async def inspect_command(*args, **kwargs):
        """Inspect the command without executing any subprocess."""
        index = args.index("/workspace")
        assert args[index - 2] == "--ro-bind"
        assert str(root) not in args
        snapshot = Path(args[index - 1])
        snapshots.append(snapshot)
        source.write_text("changed after copying")
        copy = snapshot / "pb7/src/passivbot.py"
        assert copy.read_bytes() == b"sample_source"
        assert copy.stat().st_mode & 0o777 == 0o600
        assert [p for p in snapshot.rglob("*") if p.is_file()] == [copy]
        raise OSError("simulated launch failure")

    async def scenario():
        """Reload the proposal and execute its original digest."""
        service = Service(tmp_path / "capabilities")
        owner, chat = "a" * 32, "b" * 32
        result = await service._propose_workspace_python_analysis(owner, chat, {"roots": ["pb7"], "code": "print(1)"})
        data = result["preview"]["input_data"]
        assert data["source_sha256"] == {"pb7/src/passivbot.py": hashlib.sha256(b"sample_source").hexdigest()}
        assert "sample_source" not in json.dumps(result)
        assert "unlisted" not in json.dumps(result)
        (src / "backtest.py").write_text("added later")
        service = Service(tmp_path / "capabilities")
        pending, = await service.list_proposals(owner, chat)
        with pytest.raises((AICapabilityError, OSError)):
            await service.approve(owner, result["proposal_id"], pending["payload_digest"], chat)
        assert len(snapshots) == 1 and not snapshots[0].exists()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", inspect_command)
    asyncio.run(scenario())


def test_workspace_runtime_overlap(tmp_path, monkeypatch):
    """Runtime mounts must not implicitly include a project or its data."""
    monkeypatch.setattr(ai, "PBGDIR", tmp_path / "project")
    with pytest.raises(AICapabilityError, match="overlaps"):
        Service._check_workspace_runtime(tmp_path, {})
    with pytest.raises(AICapabilityError, match="overlaps"):
        Service._check_workspace_runtime(tmp_path / "runtime", {"pb8": tmp_path / "runtime/pb8"})


@pytest.mark.skipif(not ai._BWRAP_PATH.is_file(), reason="Bubblewrap is unavailable")
def test_workspace_summary_in_bubblewrap(tmp_path, monkeypatch):
    """Read a synthetic approved summary using the production sandbox command."""
    logs = tmp_path / "data/logs"
    logs.mkdir(parents=True)
    (logs / "PBRun.log").write_text("2026-12-19T12:00:00 [PBRun] [INFO] fixture\n")
    monkeypatch.setattr(ai, "PBGDIR", tmp_path)

    async def scenario():
        """Run a read-only analysis on the test snapshot."""
        service = Service(tmp_path / "capabilities")
        owner, chat = "a" * 32, "c" * 32
        code = "from pathlib import Path\nprint(Path('/workspace/pbgui_data/logs/summary.json').read_text())"
        created = await service._propose_workspace_python_analysis(owner, chat, {"roots": ["pbgui_data"], "code": code})
        pending, = await service.list_proposals(owner, chat)
        result = await service.approve(owner, created["proposal_id"], pending["payload_digest"], chat)
        if "bwrap:" in result["stderr"] and any(
            term in result["stderr"].lower() for term in ("permission denied", "operation not permitted", "no permissions")
        ):
            pytest.skip("Host denies Bubblewrap namespaces")
        assert result["analysis_status"] == "completed", result["stderr"]
        assert result["output"]["value"]["counts"] == {"PBRun.log": {"INFO": 1}}

    asyncio.run(scenario())
