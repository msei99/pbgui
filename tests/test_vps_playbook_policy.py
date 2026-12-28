"""Offline command policy checks through the VPS WebSocket and runner boundary."""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import api.vps_manager as api
from backend.vps import vps_manager_core as core
from backend.vps import vps_manager_service as service


@pytest.mark.parametrize("cmd,command,values", [
    ("run_master_command", "vps-update", None),
    ("run_vps_command", "master-update-pbgui", None),
    ("run_vps_command", "vps-setup", {}),
    ("run_vps_command", "vps-apply-config", {}),
    ("run_vps_command", "vps-fetch-logfile", {}),
    ("run_master_command", "../other", None),
    ("run_vps_command", "vps-update.yml", None),
    ("run_master_command", "master-update-pbgui", {"pbgdir": "unexpected"}),
    ("run_master_command", "master-update-linux", {"reboot": "false"}),
    ("run_vps_command", "vps-update", {"hostname": "unexpected"}),
    ("run_vps_command", "vps-update-pb7", {"pb7_min_free_bytes": 0}),
    ("run_vps_command", "vps-switch-pb7-branch", {"pb7_branch": "test", "user": "unexpected"}),
    ("run_vps_command", "vps-update-pb8", {"pb8_branch": ["test"]}),
    ("run_vps_command", "vps-update-pb9", {"pb9_selection": "unexpected"}),
    ("run_vps_command", "vps-update-pbgui", []),
    ("run_master_command", "master-reboot", False),
    ("run_vps_deploy", "invalid", None),
    ("run_vps_deploy", "vps-update-runtime", {"pbgui_update_pb7": True}),
    ("run_vps_deploy", "vps-deploy-logging", {"vps_logging_services": []}),
    ("run_vps_deploy", "vps-update-pb8", {"pb8_branch": "test"}),
    ("run_vps_deploy", "vps-update", {"reboot": False, "reboot_requested": True}),
    ("validate_and_stage_vps_deploy_host", "vps-update", {"target_hosts": "unexpected"}),
    ("validate_and_stage_vps_deploy_host", "unknown", {}),
])
def test_websocket_rejects_before_task_or_password_use(monkeypatch, cmd, command, values):
    """Invalid requests stop before host access, session storage or runner calls."""
    svc = object.__new__(service.VPSManagerService)
    svc.vpsmanager = Mock()
    svc._require_vps = Mock()
    svc._validate_vps_user_password = Mock()
    svc._store_session_secrets = Mock()
    svc.get_vps_deploy_settings = Mock()
    monkeypatch.setattr(api, "authenticate_websocket", AsyncMock(return_value=SimpleNamespace(token="test")))
    monkeypatch.setattr(api, "_get_service", lambda: svc)
    monkeypatch.setattr(api, "_push_loop", AsyncMock())
    monkeypatch.setattr(api, "_log", Mock())

    async def messages():
        """Yield one authenticated command without making a network connection."""
        yield json.dumps({"cmd": cmd, "command": command, "extra_vars": values,
                          "hostname": "test", "hostnames": ["test"], "mode": "parallel"})

    socket = SimpleNamespace(iter_text=messages, send_json=AsyncMock())
    asyncio.run(api.ws_vps_manager(socket))
    socket.send_json.assert_awaited_once()
    reply = socket.send_json.call_args.args[0]
    assert reply["type"] == "error" and reply["cmd"] == cmd
    assert "playbook" in reply["error"].lower() or "reboot" in reply["error"]
    assert "unexpected" not in reply["error"]
    assert not svc.vpsmanager.mock_calls
    for call in (svc._require_vps, svc._validate_vps_user_password,
                 svc._store_session_secrets, svc.get_vps_deploy_settings):
        call.assert_not_called()


@pytest.mark.parametrize("scope,command", [
    ("master", "master-update-linux"), ("vps", "vps-update"), ("deploy", "vps-update"),
])
@pytest.mark.parametrize("reboot", [True, False])
def test_linux_update_options(scope, command, reboot):
    """Both Linux update flags must be real, consistent booleans."""
    for key in ("reboot", "reboot_requested"):
        assert service._client_playbook_vars(command, {key: reboot}, scope=scope) == {
            "reboot": reboot, "reboot_requested": reboot,
        }


@pytest.mark.parametrize("scope", ["vps", "master"])
def test_pb7_upstream_and_configured_fork(monkeypatch, scope):
    """Keep the pinned release and configured forks while checking the remote pair."""
    monkeypatch.setattr(service, "_configured_pb7dir", lambda: "fixture")
    monkeypatch.setattr(service, "list_git_remotes", lambda _: ["fork"])
    url = "https://example.org/team/passivbot.git"
    monkeypatch.setattr(service, "get_git_remote_url", lambda *_: url)
    command = f"{scope}-switch-pb7-branch"
    upstream = {"pb7_branch": "master", "pb7_source_branch": "master", "pb7_use_pin": True,
                "pb7_remote_name": "origin", "pb7_remote_url": service.PB7_UPSTREAM_REMOTE_URL}
    fork = {"pb7_branch": "feature/test", "pb7_source_branch": "main", "pb7_commit": "a" * 40,
            "pb7_remote_name": "fork", "pb7_remote_url": url}
    for options in (upstream, fork):
        assert service._client_playbook_vars(command, options, scope=scope) == options
    for invalid in ({"pb7_remote_name": "origin"}, {"pb7_remote_url": url + ".other"},
                    {"pb7_branch": ".."}, {"pb7_commit": "invalid"}, {"pb7_use_pin": True},
                    {"pb7_source_branch": "-bad"}, {"pb7_use_pin": 1}):
        with pytest.raises(ValueError):
            service._client_playbook_vars(command, fork | invalid, scope=scope)


def test_playbook_catalogue():
    """All approved actions have a local playbook and deploy targets are runnable."""
    assert set(service.VPS_DEPLOY_ACTIONS) <= core.VPS_RUNNER_COMMANDS
    assert core.MASTER_COMMANDS.isdisjoint(core.VPS_COMMANDS)
    for command in core.MASTER_COMMANDS | core.VPS_RUNNER_COMMANDS:
        assert (core.PBGDIR / "playbooks" / f"{command}.yml").is_file()


@pytest.mark.parametrize("master", [True, False])
@pytest.mark.parametrize("kind", ["unknown", "symlink", "directory_symlink"])
def test_runner_refuses_unapproved_path_before_mutation(tmp_path, monkeypatch, master, kind):
    """A saved action cannot redirect the runner or acquire a master update lease."""
    monkeypatch.setattr(core, "PBGDIR", tmp_path)
    runner = Mock()
    monkeypatch.setattr(core.ansible_runner, "run_async", runner)
    monkeypatch.setattr(core, "acquire_master_update_lock", Mock())
    manager = object.__new__(core.VPSManager)
    command = "master-reboot" if master else "vps-reboot"
    directory = tmp_path / "playbooks"
    if kind == "directory_symlink":
        directory.symlink_to(tmp_path / "elsewhere", target_is_directory=True)
    else:
        directory.mkdir()
        (directory / f"{command}.yml").symlink_to(tmp_path / "other.yml")
    target = manager if master else SimpleNamespace()
    target.command = "../other" if kind == "unknown" else command
    with pytest.raises(ValueError, match="symbolic link|Unsupported playbook"):
        if master:
            manager.update_master()
        else:
            manager.update_vps(target)
    assert not hasattr(target, "update_status")
    runner.assert_not_called()
    core.acquire_master_update_lock.assert_not_called()


def test_log_fetch_ignores_previous_action(tmp_path, monkeypatch):
    """The log fetch uses its own fixed playbook regardless of the previous command."""
    monkeypatch.setattr(core, "PBGDIR", tmp_path)
    monkeypatch.setattr(core, "_ansible_envvars", lambda: {})
    runner = Mock()
    monkeypatch.setattr(core.ansible_runner, "run", runner)
    manager = object.__new__(core.VPSManager)
    vps = SimpleNamespace(command="vps-reboot", hostname="fixture", user="bot", path=tmp_path,
                          logfilename="logs/example.log", remote_pbgui_dir="software/pbgui",
                          save=Mock(), fetch_log_finished=Mock())
    manager.fetch_log(vps)
    assert runner.call_args.kwargs["playbook"] == str(tmp_path / "playbooks" / "vps-fetch-logfile.yml")


def test_master_linux_update_passes_only_reboot_options():
    """The service forwards the normalized reboot choice to the selected master action."""
    svc = object.__new__(service.VPSManagerService)
    svc.vpsmanager = Mock()
    svc.run_master_command(command="master-update-linux", command_text="Update Linux",
                           extra_vars={"reboot_requested": True})
    call = svc.vpsmanager.update_master.call_args.kwargs
    assert call["command"] == "master-update-linux"
    assert call["extra_vars"] == {"reboot": True, "reboot_requested": True}
