"""Regression tests for safe existing-master maintenance in the installer."""

from __future__ import annotations

from contextlib import nullcontext
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from backend.core.master_update_lock import (
    MasterUpdateBusyError,
    acquire_master_update_lock,
    acquire_pb8_update_writer,
    recover_orphaned_pb8_update_writer,
    release_pb8_update_writer,
)
from setup.installer import core
from backend.vps import vps_manager_core as vps_core
from backend.vps import vps_manager_service as vps_service


def test_fresh_master_wheel_install_uses_offline_binaries_and_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fresh master's bot runtime comes from the verified bundle, not a local source build."""
    repo = tmp_path / "pb7"
    (repo / "passivbot-rust").mkdir(parents=True)
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    (bundle / "Cargo.lock").write_text("locked\n", encoding="utf-8")
    commands: list[list[str]] = []
    monkeypatch.setattr(core, "_run_command", lambda args, _log, **_kwargs: commands.append([str(x) for x in args]) or "")
    core._install_master_wheel(
        "pb7", repo, tmp_path / "venv_pb7", tmp_path / "pbgui", "a" * 40,
        bundle, {"python_wheel": "passivbot-7-cp312.whl", "rust_wheel": "passivbot_rust-7-cp312.whl"},
        lambda _line: None,
    )
    # A bot-only install can target a checkout from before the package move.
    assert commands[0][1] == str(core._installer_root() / "backend/pb8/pb8_wheels.py")
    operations = [" ".join(command) for command in commands]
    assert next(i for i, value in enumerate(operations) if "pip download" in value) < next(
        i for i, value in enumerate(operations) if " capacity " in value
    ) < next(i for i, value in enumerate(operations) if "pip install" in value)
    assert any("--no-index" in value and "--force-reinstall" in value for value in operations)
    assert any(" runtime --product pb7 " in value and "pb7-wheel.json" in value for value in operations)
    assert (repo / "passivbot-rust" / "Cargo.lock").read_text(encoding="utf-8") == "locked\n"


def test_remote_master_wheel_probe_rejects_unsupported_abi() -> None:
    """A remote master with an incompatible ABI is rejected before wheel transfer."""
    class Remote:
        """Minimal read-only SSH probe fixture."""

        def run_stream(self, _command, *, log, timeout):
            """Return an ARM/glibc probe without touching a remote machine."""
            log("aarch64")
            log("glibc 2.35")
            return 0

    with pytest.raises(ValueError, match="Linux x86_64"):
        core._remote_installer_wheel_target(Remote())


def test_wheel_prepare_parses_manifest_after_builder_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Builder stderr after JSON output cannot hide the verified wheel names."""
    commit = "b" * 40
    manifest = {"python_wheel": "python.whl", "rust_wheel": "rust.whl"}
    commands = []

    def run(args, _log, **_kwargs):
        """Return the relevant Git and builder protocol output."""
        commands.append(args)
        if "rev-parse" in args:
            return commit
        if "build" in args:
            return json.dumps(manifest) + "\nDownloaded build dependency"
        return ""

    monkeypatch.setattr(core, "_run_command", run)
    monkeypatch.setattr(core, "_run_streaming_command", run)
    actual_commit, bundle, actual_manifest = core._prepare_master_wheel(
        tmp_path / "pb8", "pb8", {"system": "Linux"}, tmp_path,
        tmp_path / "cache", "python3.12", lambda _line: None,
    )
    assert actual_commit == commit
    assert bundle == tmp_path / "pb8-bundle"
    assert actual_manifest == manifest
    assert any("source" in command and "--commit" in command for command in commands)
    assert not any("archive" in command and command[0] == "git" for command in commands)


def test_installer_streams_wheel_build_output() -> None:
    """Long wheel builds report progress before their final JSON result."""
    lines: list[str] = []
    output = core._run_streaming_command(
        [sys.executable, "-c", "print('building wheel', flush=True); print('{\"commit\": \"ok\"}')"],
        lines.append,
    )
    assert "building wheel" in lines
    assert '{"commit": "ok"}' in output


def _init_checkout(path: Path, *, origin: str = "") -> None:
    """Create a clean local Git checkout without network access."""
    path.mkdir(parents=True)
    subprocess.run(["git", "init", "-b", "main", str(path)], check=True, capture_output=True)
    (path / "tracked.txt").write_text("clean\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "tracked.txt"], check=True, capture_output=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(path),
            "-c",
            "user.name=PBGui Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-m",
            "test",
        ],
        check=True,
        capture_output=True,
    )
    if origin:
        subprocess.run(["git", "-C", str(path), "remote", "add", "origin", origin], check=True, capture_output=True)


def _existing_master(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Build an isolated coherent local-master layout for inspection tests."""
    install_dir = tmp_path / "software"
    pbgui_dir = install_dir / "pbgui"
    pb7_dir = install_dir / "pb7"
    _init_checkout(pbgui_dir, origin="https://github.com/msei99/pbgui.git")
    _init_checkout(pb7_dir)
    (pb7_dir / "monitor").mkdir()
    (pb7_dir / "monitor" / "runtime.json").write_text("{}\n", encoding="utf-8")

    pbgui_python = install_dir / "venv_pbgui" / "bin" / "python"
    pbgui_python.parent.mkdir(parents=True)
    pbgui_python.symlink_to(Path(sys.executable))
    ansible = pbgui_python.parent / "ansible-playbook"
    ansible.write_text("#!/bin/sh\n", encoding="utf-8")
    ansible.chmod(0o700)
    pb7_python = install_dir / "venv_pb7" / "bin" / "python"
    pb7_python.parent.mkdir(parents=True)
    pb7_python.symlink_to(Path(sys.executable))

    (pbgui_dir / "pbgui.ini").write_text(
        "[main]\n"
        "role = master\n"
        f"pb7dir = {pb7_dir}\n"
        f"pb7venv = {pb7_python}\n",
        encoding="utf-8",
    )
    (pbgui_dir / ".git" / "info" / "exclude").write_text("pbgui.ini\n", encoding="utf-8")
    unit_dir = tmp_path / "systemd"
    unit_dir.mkdir()
    (unit_dir / "pbgui-api.service").write_text(
        "[Service]\n"
        f"WorkingDirectory={pbgui_dir}\n"
        f"ExecStart={pbgui_python} {pbgui_dir / 'PBApiServer.py'}\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(core, "_local_systemd_unit_dir", lambda: unit_dir)
    return install_dir


def test_existing_master_detection_enables_safe_maintenance(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A coherent clean master enables PB8 maintenance and Update All."""
    install_dir = _existing_master(tmp_path, monkeypatch)

    status = core.inspect_local_master_install(str(install_dir))

    assert status["installed"] is True
    assert status["can_maintain_pb8"] is True
    assert status["can_update_all"] is True
    assert status["pb8_installed"] is False
    assert status["maintenance_errors"] == []
    assert status["update_all_errors"] == []


def test_local_versions_describe_each_installed_checkout(tmp_path, monkeypatch):
    """Report local tags, commits past a tag and untagged revisions independently."""
    root = _existing_master(tmp_path, monkeypatch)
    for product in ("pb8", "pb9"):
        _init_checkout(root / product)
        entry = root / f"venv_{product}" / "bin" / "passivbot"
        entry.parent.mkdir(parents=True)
        entry.touch()
    for product, tag in (("pbgui", "v2.18.2"), ("pb8", "v8.2.1"), ("pb9", "v9.0.0")):
        subprocess.run(["git", "-C", str(root / product), "tag", tag], check=True)
    subprocess.run(
        ["git", "-C", str(root / "pb9"), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
         "commit", "--quiet", "--allow-empty", "-m", "after tag"], check=True,
    )
    status = core.inspect_local_master_install(str(root))
    assert status["can_update_all"]
    assert status["versions"] == {
        "pbgui": "v2.18.2",
        "pb7": core._git_output(root / "pb7", "rev-parse", "--short=9", "HEAD"),
        "pb8": "v8.2.1",
        "pb9": "v9.0.0-1-g" + core._git_output(root / "pb9", "rev-parse", "--short=9", "HEAD"),
    }


def test_version_lookup_failure_does_not_block_maintenance(tmp_path, monkeypatch):
    """A failed optional description is distinct from a failed preflight."""
    root = _existing_master(tmp_path, monkeypatch)
    git_output = core._git_output

    def without_describe(checkout, *args):
        """Simulate a checkout whose version cannot be read."""
        if args[0] == "describe":
            raise subprocess.TimeoutExpired("git describe", 15)
        return git_output(checkout, *args)

    monkeypatch.setattr(core, "_git_output", without_describe)
    status = core.inspect_local_master_install(str(root))
    assert status["can_update_all"]
    assert status["versions"] == {"pbgui": "", "pb7": ""}


def test_dirty_pbgui_blocks_update_all_but_not_pb8_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """PBGui changes are preserved while independent PB8 installation remains available."""
    install_dir = _existing_master(tmp_path, monkeypatch)
    (install_dir / "pbgui" / "tracked.txt").write_text("changed\n", encoding="utf-8")

    status = core.inspect_local_master_install(str(install_dir))

    assert status["can_maintain_pb8"] is True
    assert status["can_update_all"] is False
    assert any("PBGui has local changes" in error for error in status["update_all_errors"])


@pytest.mark.parametrize(
    ("action", "expected_playbooks"),
    [
        ("local-pb8", ["master-update-pb8.yml"]),
        ("local-update-all", ["master-update-pb.yml", "master-update-pb8.yml"]),
    ],
)
def test_maintenance_dispatches_only_expected_playbooks(
    action: str,
    expected_playbooks: list[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PB8-only and Update All preserve their explicit playbook boundaries."""
    install_dir = tmp_path / "software"
    pbgui_dir = install_dir / "pbgui"
    pbgui_dir.mkdir(parents=True)
    (pbgui_dir / "master-update-pb8.yml").write_text("---\n", encoding="utf-8")
    (pbgui_dir / "pb7_guard.py").write_text("", encoding="utf-8")
    status = {
        "installed": True,
        "maintenance_errors": [],
        "update_all_errors": [],
        "pbgui_dir": str(pbgui_dir),
        "pbgui_python": "/venv/bin/python",
        "ansible_playbook": "/venv/bin/ansible-playbook",
        "pb7_dir": str(install_dir / "pb7"),
        "pb7_venv": str(install_dir / "venv_pb7"),
        "pb8_dir": str(install_dir / "pb8"),
    }
    calls: list[tuple[str, dict[str, object]]] = []

    def fake_run(args, _log, **_kwargs) -> None:
        """Capture playbook name and private extra-vars document."""
        vars_path = Path(str(args[args.index("--extra-vars") + 1])[1:])
        calls.append((Path(args[-1]).name, json.loads(vars_path.read_text(encoding="utf-8"))))

    monkeypatch.setattr(core, "inspect_local_master_install", lambda _path: dict(status))
    monkeypatch.setattr(core, "acquire_master_update_lock", lambda _path: nullcontext())
    monkeypatch.setattr(core, "_run_streaming_command", fake_run)

    result = core.run_local_master_maintenance(
        core.LocalMasterMaintenanceConfig(install_dir=str(install_dir), action=action),
        lambda _message: None,
        tmp_path / "artifacts",
    )

    assert [name for name, _variables in calls] == expected_playbooks
    assert all(variables["pbgdir"] == str(pbgui_dir) for _name, variables in calls)
    assert result["mode"] == action


def test_master_update_lock_rejects_a_concurrent_owner(tmp_path: Path) -> None:
    """Installer and VPS Manager cannot update one local master concurrently."""
    pbgui_dir = tmp_path / "pbgui"
    first = acquire_master_update_lock(pbgui_dir)
    try:
        with pytest.raises(MasterUpdateBusyError, match="already running"):
            acquire_master_update_lock(pbgui_dir)
    finally:
        first.release()

    second = acquire_master_update_lock(pbgui_dir)
    second.release()
    assert os.stat(second.path).st_mode & 0o777 == 0o600


def test_pb8_writer_directory_rejects_live_owner_and_recovers_old_empty_remnant(tmp_path: Path) -> None:
    """Writer exclusion remains fail-closed but a hard-crash remnant is not permanent."""
    owner = acquire_pb8_update_writer(tmp_path, stale_after=60)
    with pytest.raises(RuntimeError, match="already active"):
        acquire_pb8_update_writer(tmp_path, stale_after=60)
    old = 1_600_000_000
    os.utime(owner, (old, old))

    recovered = acquire_pb8_update_writer(tmp_path, stale_after=60)

    assert recovered == owner
    release_pb8_update_writer(tmp_path)


def test_gui_recovery_removes_only_old_empty_pb8_writer_without_active_process(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GUI retries recover crash remnants but preserve recent, populated, or active locks."""
    owner = tmp_path / ".pbgui-pb8-update-active"
    owner.mkdir()
    monkeypatch.setattr("backend.core.master_update_lock._pb8_update_process_active", lambda _root: False)

    assert recover_orphaned_pb8_update_writer(tmp_path, min_age=300) is False
    old = time.time() - 600
    os.utime(owner, (old, old))
    (owner / "unexpected").write_text("owned", encoding="utf-8")
    assert recover_orphaned_pb8_update_writer(tmp_path, min_age=300) is False
    (owner / "unexpected").unlink()
    os.utime(owner, (old, old))
    monkeypatch.setattr("backend.core.master_update_lock._pb8_update_process_active", lambda _root: True)
    assert recover_orphaned_pb8_update_writer(tmp_path, min_age=300) is False
    monkeypatch.setattr("backend.core.master_update_lock._pb8_update_process_active", lambda _root: False)

    assert recover_orphaned_pb8_update_writer(tmp_path, min_age=300) is True
    assert not owner.exists()


def test_vps_manager_logs_automatic_pb8_writer_recovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The local Update PB8 task reports automatic orphan recovery in its task log."""
    callbacks: dict[str, object] = {}
    monkeypatch.setattr(vps_core, "PB7DIR", str(tmp_path / "pb7"))
    monkeypatch.setattr(vps_core, "PB7VENV", str(tmp_path / "venv_pb7/bin/python"))

    class FakeLease:
        """Provide the update lease contract without touching a real lock."""

        def release(self) -> None:
            """Release is intentionally empty for this launch-only test."""

    monkeypatch.setattr(vps_core, "PBGDIR", tmp_path / "pbgui")
    monkeypatch.setattr(vps_core, "acquire_master_update_lock", lambda _path: FakeLease())
    monkeypatch.setattr(vps_core, "recover_orphaned_pb8_update_writer", lambda _path: True)
    monkeypatch.setattr(vps_core, "_ansible_envvars", lambda: {})
    monkeypatch.setattr(vps_core.ansible_runner, "run_async", lambda **kwargs: callbacks.update(kwargs))
    manager = object.__new__(vps_core.VPSManager)
    manager.command = "master-update-pb8"
    manager.command_text = "Update PB8"
    manager._master_update_lease = None
    manager.update_log = ""
    manager.remove_update_log = lambda: None
    messages = []
    manager._append_task_log = lambda message, **kwargs: messages.append((message, kwargs))

    manager.update_master()

    assert messages and "Recovered orphaned PB8 update lock" in messages[0][0]
    assert callbacks["playbook"].endswith("master-update-pb8.yml")


@pytest.mark.parametrize("command,debug,verbosity", [
    ("master-update-pb8", False, 1), ("master-update-pbgui", False, 0), ("master-update-pbgui", True, 3),
])
def test_vps_manager_holds_shared_lock_until_runner_finishes(
    command: str, debug: bool, verbosity: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The existing VPS Manager update path shares the installer lease lifetime."""
    callbacks: dict[str, object] = {}
    monkeypatch.setattr(vps_core, "PB7DIR", str(tmp_path / "pb7"))
    monkeypatch.setattr(vps_core, "PB7VENV", str(tmp_path / "venv_pb7/bin/python"))

    class FakeLease:
        """Record release without opening a production lock file."""

        released = False

        def release(self) -> None:
            self.released = True

    lease = FakeLease()
    monkeypatch.setattr(vps_core, "PBGDIR", tmp_path)
    monkeypatch.setattr(vps_core, "acquire_master_update_lock", lambda _path: lease)
    monkeypatch.setattr(vps_core, "_ansible_envvars", lambda: {})
    monkeypatch.setattr(vps_core.ansible_runner, "run_async", lambda **kwargs: callbacks.update(kwargs))

    manager = object.__new__(vps_core.VPSManager)
    manager.command = "master-update-pb8"
    manager.update_status = None
    manager.privat_data_dir = None
    manager.update_log = ""
    manager._master_update_lease = None
    manager.remove_update_log = lambda: None
    manager.update_finished = lambda _runner=None: callbacks.update(finished=True)

    manager.update_master(command=command, debug=debug)

    assert callbacks["verbosity"] == verbosity
    assert lease.released is False
    callbacks["finished_callback"]()
    assert callbacks["finished"] is True
    assert lease.released is True
    assert manager._master_update_lease is None


def test_master_update_events_keep_accepted_log_during_inventory_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refresh cannot redirect PB7 progress into the previous PB8 log."""
    monkeypatch.setattr(vps_core, "PB7DIR", str(tmp_path / "pb7"))
    monkeypatch.setattr(vps_core, "PB7VENV", str(tmp_path / "venv_pb7/bin/python"))
    callbacks: dict[str, object] = {}
    written: list[tuple[str, str]] = []
    lease = SimpleNamespace(release=lambda: None)
    monkeypatch.setattr(vps_core, "PBGDIR", tmp_path)
    monkeypatch.setattr(vps_core, "acquire_master_update_lock", lambda _path: lease)
    monkeypatch.setattr(vps_core, "_ansible_envvars", lambda: {})
    monkeypatch.setattr(vps_core.ansible_runner, "run_async", lambda **kwargs: callbacks.update(kwargs))
    manager = object.__new__(vps_core.VPSManager)
    manager.command = "master-update-pb8"
    manager.command_text = "Update PB8"
    manager.update_status = "successful"
    manager.update_log = ""
    manager._master_update_lease = None
    manager.remove_update_log = lambda: None
    manager._append_task_log = lambda dump, **kw: written.append((dump, kw["task_name"]))
    manager.update_finished = lambda _runner=None: None
    manager.update_master(command="master-update-pb7", command_text="Update PB7")
    assert manager.update_status == "starting"
    manager.command = "master-update-pb8"
    callbacks["event_handler"]({"stdout": "TASK [Prepare PB7 wheel]"})
    assert written == [("TASK [Prepare PB7 wheel]", "master-update-pb7")]
    callbacks["finished_callback"]()


def test_master_inventory_does_not_reload_saved_command_while_lease_active(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even a terminal status callback cannot replace the accepted run metadata."""
    monkeypatch.setattr(vps_service, "PBGDIR", tmp_path)
    loaded: list[bool] = []
    manager = SimpleNamespace(vpss=[], update_status="successful", _master_update_lease=object(),
                              load_master=lambda: loaded.append(True))
    service = object.__new__(vps_service.VPSManagerService)
    service.vpsmanager = manager
    service._prune_host_inventory_cache = lambda _files: None
    service._sync_vps_inventory()
    assert loaded == []
    manager._master_update_lease = None
    service._sync_vps_inventory()
    assert loaded == [True]


def test_rejected_parallel_master_command_does_not_replace_running_command(tmp_path: Path, monkeypatch) -> None:
    """A failed lock acquisition must leave the accepted master's command metadata untouched."""
    monkeypatch.setattr(vps_core, "PBGDIR", tmp_path)
    manager = object.__new__(vps_core.VPSManager)
    manager.command = "master-update-pb8"
    manager.command_text = "Update PB8"
    lease = acquire_master_update_lock(tmp_path)
    try:
        with pytest.raises(MasterUpdateBusyError):
            manager.update_master(command="master-update-pbgui", command_text="Update PBGui")
    finally:
        lease.release()

    assert manager.command == "master-update-pb8"
    assert manager.command_text == "Update PB8"


def test_master_update_releases_lease_when_setup_fails(tmp_path: Path, monkeypatch) -> None:
    """Failures before Ansible startup must not leave the in-process update lease registered."""
    class FakeLease:
        released = False

        def release(self) -> None:
            self.released = True

    lease = FakeLease()
    monkeypatch.setattr(vps_core, "PBGDIR", tmp_path)
    monkeypatch.setattr(vps_core, "acquire_master_update_lock", lambda _path: lease)
    manager = object.__new__(vps_core.VPSManager)
    manager.command = "master-update-pb8"
    manager.command_text = "Update PB8"
    manager._master_update_lease = None
    manager.remove_update_log = lambda: (_ for _ in ()).throw(RuntimeError("setup failed"))

    with pytest.raises(RuntimeError, match="setup failed"):
        manager.update_master()

    assert lease.released is True
    assert manager._master_update_lease is None


def test_web_installer_exposes_existing_master_maintenance_actions() -> None:
    """Browser wizard includes separate PB8-only and Update All choices."""
    source = Path("setup/installer/web.py").read_text(encoding="utf-8")

    assert '<option value="local-pb8"' in source
    assert '<option value="local-update-all" %%MAINTENANCE_SELECTED%%>Update PBGui and installed bots</option>' in source
    assert "Fresh/Reinstall is disruptive" in source
    assert "/api/local-master-status" in source
