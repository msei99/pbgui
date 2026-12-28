"""Validate untrusted VPS metadata offline without invoking Ansible or SSH."""

from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

from backend.vps import vps_manager_core as core
from backend.vps import vps_manager_service as service


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    """Use temporary inventory and intercept all runner and key preparation calls."""
    for module in (core, service):
        monkeypatch.setattr(module, "PBGDIR", tmp_path)
        monkeypatch.setattr(module, "_log", Mock())
    monkeypatch.setattr(core, "_cluster_sync_extra_vars", lambda: {})
    monkeypatch.setattr(core, "_ansible_envvars", lambda: {})
    runner = Mock()
    monkeypatch.setattr(core.ansible_runner, "run_async", runner)
    monkeypatch.setattr(core.ansible_runner, "run", runner)
    vps = core.VPS()
    vps.hostname = "fixture"
    vps.user = "bot"
    vps.firewall_ssh_ips = "192.0.2.1"
    vps.firewall_ssh_port = 2222
    vps.save = Mock()
    manager = object.__new__(core.VPSManager)
    svc = object.__new__(service.VPSManagerService)
    svc._host_telemetry_fresh = lambda _: True
    svc._clear_vps_optional_config_pending = Mock()
    return svc, manager, vps, runner


@pytest.mark.parametrize("field,value", [
    ("firewall_ssh_ips", "{{ example }}"), ("firewall_ssh_ips", "192.0.2.1,invalid"),
    ("firewall_ssh_ips", "192.0.2.1,,192.0.2.2"), ("firewall_ssh_ips", ["192.0.2.1", None]),
    ("firewall_ssh_ips", "192.0.2.1/33"), ("firewall_ssh_ips", "192.0.2.1\n"),
    ("firewall_ssh_ips", None), ("firewall", "invalid"), ("firewall", ""), ("firewall_ssh_port", 0),
    ("firewall_ssh_port", True), ("firewall_ssh_port", 65536), ("firewall_ssh_port", "22.5"),
])
def test_rejected_telemetry_preserves_whole_firewall(isolated, field, value):
    """Bad telemetry cannot partially replace firewall rules or become an empty allowlist."""
    svc, _, vps, _ = isolated
    meta = {"firewall_settings_present": True, "firewall": False, "firewall_ssh_port": 22,
            "firewall_ssh_ips": "198.51.100.1", field: value}
    svc._sync_vps_config_from_host_meta(vps, {"meta": meta})
    assert (vps.firewall, vps.firewall_ssh_port, vps.firewall_ssh_ips) == (True, 2222, "192.0.2.1")
    vps.save.assert_not_called()


@pytest.mark.parametrize("field,value", [
    ("firewall_ssh_ips", "{% example %}"), ("firewall_ssh_port", -1),
    ("remote_pbgui_dir", "/home/bot/{{ example }}/pbgui"),
    ("remote_pbgui_dir", "software/../pbgui"), ("remote_pbgui_dir", "software/unsafe name"),
])
def test_import_validates_before_writing_hosts_or_installing_keys(isolated, field, value):
    """Reject invalid probe values before any import side effect."""
    svc, manager, _, _ = isolated
    svc.vpsmanager = manager
    manager.list = lambda: []
    svc.probe_existing_vps_import = lambda _: {"hostname": "fixture", "user": "bot",
        "local_hosts_update_required": True, "detected": {field: value}}
    svc.write_hosts_entry = Mock()
    svc._install_import_monitoring_key = Mock()
    with pytest.raises(ValueError, match="firewall|Install path"):
        svc.save_existing_vps_import("fixture", {"local_sudo_pw": "fixture"})
    svc.write_hosts_entry.assert_not_called()
    svc._install_import_monitoring_key.assert_not_called()


@pytest.mark.parametrize("method", ["setup_vps", "update_vps"])
@pytest.mark.parametrize("field,value", [
    ("firewall_ssh_ips", "192.0.2.1,{{ example }}"), ("firewall_ssh_port", "invalid"),
    ("remote_pbgui_dir", "/opt/{% example %}/pbgui"), ("remote_pbgui_dir", "a/../pbgui"),
    ("remote_pbgui_dir", "/pbgui"), ("user", "{{ example }}"),
])
def test_persisted_values_rechecked_before_task_start(isolated, method, field, value):
    """Existing inventory bypassing the import path cannot enter runner variables."""
    _, manager, vps, runner = isolated
    vps.command = "vps-update"
    setattr(vps, field, value)
    with pytest.raises(ValueError):
        getattr(manager, method)(vps)
    assert vps.update_status is None and vps.setup_status is None
    vps.save.assert_not_called()
    runner.assert_not_called()


@pytest.mark.parametrize("override", [
    {"install_dir": "/srv/../other"}, {"firewall_ssh_ips": ["invalid"]},
    {"firewall_ssh_port": 65536}, {"nested": [{"item": "{# example #}"}]},
    {"nested": {"{{ example }}": "value"}},
])
def test_final_overrides_cannot_bypass_validation(isolated, override):
    """Validate the merged variables without disclosing rejected values."""
    _, manager, vps, runner = isolated
    with pytest.raises(ValueError) as exc:
        manager.update_vps(vps, command="vps-apply-config", extra_vars=override)
    assert "example" not in str(exc.value)
    assert vps.command == "unknown"
    runner.assert_not_called()
    vps.save.assert_not_called()


@pytest.mark.parametrize("path,expected", [
    ("software/pbgui", "/home/bot/software"), ("~/custom/pbgui", "/home/bot/custom"),
    ("/opt/tools/pbgui/", "/opt/tools"), ("pbgui", "/home/bot"), (None, "/home/bot/software"),
])
def test_supported_install_paths(path, expected):
    """Keep existing absolute, relative and home-relative installation layouts."""
    assert core._install_dir_from_remote_pbgui_dir(path, "bot") == expected


@pytest.mark.parametrize("sources,expected", [
    ("", []), ("192.0.2.1, 198.51.100.0/24", ["192.0.2.1", "198.51.100.0/24"]),
    (["192.0.2.1"], ["192.0.2.1"]),
])
def test_runner_receives_typed_firewall_settings(isolated, monkeypatch, sources, expected):
    """Capture normalized variables at the mocked runner boundary."""
    _, manager, vps, runner = isolated
    vps.firewall_ssh_ips = sources
    vps.firewall_ssh_port = "2222"
    monkeypatch.setattr(vps, "remove_update_log", lambda: None)
    manager.update_vps(vps, command="vps-apply-config")
    values = runner.call_args.kwargs["extravars"]
    assert values["firewall"] is True and values["firewall_ssh_port"] == 2222
    assert values["firewall_ssh_ips"] == expected
    assert values["install_dir"] == "/home/bot/software"


@pytest.mark.parametrize("playbook", ["vps-setup.yml", "vps-update-firewall.yml"])
def test_firewall_plays_distinguish_empty_and_restricted_lists(playbook):
    """The two SSH rule branches must agree with the runner's list type."""
    source = Path("playbooks", playbook).read_text()
    assert yaml.safe_load(source)
    assert "when: firewall_ssh_ips | length == 0" in source
    assert "when: firewall_ssh_ips | length > 0" in source


@pytest.mark.parametrize("action", ["ALLOW", "ALLOW IN"])
def test_import_ufw_sources(action):
    """Both UFW output formats preserve IPv4 networks and reject malformed sources."""
    status = f"Status: active\n22/tcp  {action}  "
    assert service._parse_ufw_status(status + "192.0.2.0/24") == (True, "192.0.2.0/24")
    with pytest.raises(ValueError):
        service._parse_ufw_status(status + "invalid")


def test_init_uses_fresh_key_only_connections_before_and_after_reload():
    """Bootstrap credentials cannot satisfy the key login or sudo preflight."""
    _, bootstrap, verify = yaml.safe_load(Path("playbooks", "vps-init.yml").read_text())
    assert "ansible.posix.authorized_key" in bootstrap["tasks"][-1]
    assert bootstrap["tasks"][-1]["become"]
    assert "sshd_config" not in str(bootstrap["tasks"])
    assert verify["remote_user"] == "{{ user }}"
    settings = verify["vars"]
    assert "ansible_ssh_pass" not in settings
    assert settings["ansible_ssh_private_key_file"].endswith("/.ssh/id_rsa")
    for option in ("ControlPath=none", "StrictHostKeyChecking=yes", "BatchMode=yes",
                   "IdentitiesOnly=yes", "PreferredAuthentications=publickey", "PasswordAuthentication=no"):
        assert option in settings["ansible_ssh_args"].split()
    login, sudo, stage, activate, final, change_password, remove = verify["tasks"]
    assert login["ansible.builtin.command"] == final["ansible.builtin.command"] == "/usr/bin/id -un"
    assert all("stdout != user" in check["failed_when"] for check in (login, final))
    assert sudo["become"] and "stdout != '0'" in sudo["failed_when"]
    assert sudo["ansible.builtin.command"] == "/usr/bin/id -u"
    assert stage["block"] and activate["block"]
    assert change_password["ansible.builtin.user"]["name"] == "root"
    assert "init_user not in ['root', user]" in remove["when"]


def test_init_validates_staged_policy_and_stops_on_reload_error():
    """Preserve provider compatibility while keeping invalid edits away from the active file."""
    verify = yaml.safe_load(Path("playbooks", "vps-init.yml").read_text())[-1]
    stage, activate = verify["tasks"][2:4]
    _, _, includes, policy, check, install = stage["block"]
    assert includes["ansible.builtin.lineinfile"] == {
        "path": "{{ ssh_stage.path }}", "regexp": "^Include", "state": "absent",
    }
    settings = policy["ansible.builtin.blockinfile"]
    assert settings["path"] == "{{ ssh_stage.path }}" and settings["insertbefore"] == "BOF"
    assert settings["block"].splitlines() == ["PermitRootLogin no", "PasswordAuthentication yes"]
    assert check["ansible.builtin.command"]["argv"] == ["/usr/sbin/sshd", "-t", "-f", "{{ ssh_stage.path }}"]
    copy = install["ansible.builtin.copy"]
    assert copy["backup"] and copy["validate"] == "/usr/sbin/sshd -t -f %s"
    assert copy["src"] == "{{ ssh_stage.path }}" and copy["dest"] == "/etc/ssh/sshd_config"
    assert stage["always"][0]["ansible.builtin.file"]["state"] == "absent"
    assert activate["block"][0]["ansible.builtin.service"] == {"name": "ssh", "state": "reloaded"}
    assert "ignore_errors" not in str(verify)
    assert activate["rescue"][0]["ansible.builtin.copy"]["src"] == "{{ ssh_install.backup_file }}"
    assert "ansible.builtin.fail" in activate["rescue"][-1]


def test_ssh_copy_uses_private_pipe(isolated, monkeypatch, tmp_path):
    """A failed SSH helper must not expose a password in arguments, environment or logs."""
    import os
    from types import SimpleNamespace

    _, _, vps, _ = isolated
    monkeypatch.setenv("HOME", str(tmp_path))
    directory = tmp_path / ".ssh"
    directory.mkdir()
    for name in ("id_ed25519", "id_ed25519.pub"):
        (directory / name).write_text("fixture")
    vps.user_pw = "synthetic-password"
    descriptors = []

    def capture(argv, **options):
        """Read only the synthetic pipe before the parent closes it."""
        descriptors.append((argv, options, os.read(options["pass_fds"][0], 4096)))
        return SimpleNamespace(returncode=1, stdout=vps.user_pw, stderr=vps.user_pw)

    monkeypatch.setattr(core.subprocess, "run", capture)
    vps.install_ssh_key()
    (argv, options, value), = descriptors
    assert value == b"synthetic-password\n"
    assert argv[:3] == ["sshpass", "-d", str(options["pass_fds"][0])]
    assert vps.user_pw not in repr((argv, options, core._log.call_args_list))
    with pytest.raises(OSError):
        os.fstat(options["pass_fds"][0])
