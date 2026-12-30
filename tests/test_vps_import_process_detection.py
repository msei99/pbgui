"""Regression tests for Existing VPS import process and key handling."""

import asyncio
import builtins
from contextlib import nullcontext
import io
import json
import os
import subprocess
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

import api.v7_instances as v7_instances
import api.vps_manager as vps_manager_api
import master.async_monitor as monitor_mod
import master.async_logs as async_logs
import master.async_pool as async_pool
from backend.services import monitor_agent
from master.async_monitor import INSTANCE_COLLECT_SCRIPT, CpuHistoryStore, VPSMonitor, collect_live_alerts
from master.async_store import SystemMetrics
from backend.vps import vps_manager_core as core
from backend.vps import vps_manager_service as service_mod
from backend.vps.vps_manager_service import VPSManagerService, _ensure_import_public_key, _import_process_line_is_legacy, _set_import_key_check


@pytest.mark.parametrize("value", ["198.51.100.1", "10.8.0.0/24", "10.8.0.1/32", "0.0.0.0/0"])
def test_firewall_source_accepts_ipv4_addresses_and_cidr_networks(value: str) -> None:
    """Accept individual IPv4 addresses and CIDR sources supported by UFW."""
    assert service_mod._valid_ipv4_or_cidr(value) is True


@pytest.mark.parametrize("value", ["", "10.8.0.0/33", "10.8.0/24", "2001:db8::/32", "not-an-ip"])
def test_firewall_source_rejects_invalid_or_non_ipv4_values(value: str) -> None:
    """Reject malformed, out-of-range, and IPv6 firewall sources."""
    assert service_mod._valid_ipv4_or_cidr(value) is False


def test_async_pool_verifies_ip_connections_with_inventory_hostname() -> None:
    """Use the confirmed VPS hostname key while connecting to its configured IP."""
    source = Path(async_pool.__file__).read_text(encoding="utf-8")

    assert "host=cfg.ip" in source
    assert "host_key_alias=cfg.hostname" in source


class _FakeStdout:
    """Small stdout double returning a fixed byte payload."""

    def __init__(self, payload: bytes) -> None:
        """Store the payload returned by read()."""
        self._payload = payload

    def read(self) -> bytes:
        """Return the configured payload."""
        return self._payload


class _FakeStdin:
    """Small stdin double capturing written sudo passwords."""

    def __init__(self) -> None:
        """Initialize the write capture."""
        self.writes: list[str] = []

    def write(self, value: str) -> None:
        """Capture stdin writes."""
        self.writes.append(value)

    def flush(self) -> None:
        """No-op flush."""
        return None


def test_vps_package_status_is_monitor_agent_only() -> None:
    """VPS pages consume agent state while only the monitor owns the package probe."""
    relevant_paths = (
        "api/vps.py",
        "api/vps_manager.py",
        "backend/vps/vps_manager_core.py",
        "backend/vps/vps_manager_service.py",
        "backend/services/monitor_agent.py",
        "master/async_monitor.py",
    )
    sources = {
        path: Path(path).read_text(encoding="utf-8")
        for path in relevant_paths
    }

    assert not hasattr(core.VPS, "fetch_package_status")
    assert not hasattr(core.VPSManager, "fetch_package_status")
    assert not hasattr(VPSManagerService, "_refresh_local_package_status")
    for path in ("api/vps.py", "api/vps_manager.py", "backend/vps/vps_manager_core.py", "backend/vps/vps_manager_service.py"):
        assert "fetch_package_status" not in sources[path]
    assert "dist-upgrade" not in sources["backend/vps/vps_manager_core.py"]
    assert "dist-upgrade" not in sources["backend/vps/vps_manager_service.py"]
    assert [path for path, source in sources.items() if "dist-upgrade" in source] == [
        "master/async_monitor.py"
    ]
    package_script = sources["master/async_monitor.py"].split("PACKAGE_STATUS_SCRIPT =", 1)[1]
    assert "['apt-get', *apt_options, 'update']" in package_script
    assert "['apt-get', *apt_options, 'dist-upgrade', '-s']" in package_script


class _FakeUfwSshClient:
    """Paramiko SSHClient double for fetch_ufw_settings()."""

    output = ""
    errors = ""
    command = ""
    kwargs: dict[str, object] = {}
    stdin = _FakeStdin()

    def load_system_host_keys(self) -> None:
        """No-op known-hosts load."""
        return None

    def set_missing_host_key_policy(self, policy) -> None:
        """Accept the configured host-key policy."""
        del policy

    def connect(self, *args, **kwargs) -> None:
        """No-op SSH connection."""
        del args, kwargs

    def exec_command(self, command: str, **kwargs):
        """Return fake UFW output."""
        self.__class__.command = command
        self.__class__.kwargs = dict(kwargs)
        self.__class__.stdin = _FakeStdin()
        return self.__class__.stdin, _FakeStdout(self.output.encode("utf-8")), _FakeStdout(self.errors.encode("utf-8"))

    def close(self) -> None:
        """No-op close."""
        return None


class _FakeSftpFile:
    """Context-manager file double for SFTP reads."""

    def __init__(self, content: str) -> None:
        """Store text content for the fake remote file."""
        self._content = content

    def __enter__(self) -> "_FakeSftpFile":
        """Return the fake file handle."""
        return self

    def __exit__(self, *args) -> None:
        """No-op context-manager exit."""
        return None

    def read(self) -> bytes:
        """Return encoded fake file content."""
        return self._content.encode("utf-8")


class _FakeSftp:
    """SFTP double serving one pbgui.ini payload."""

    def __init__(self, content: str) -> None:
        """Store remote config content."""
        self._content = content

    def file(self, path: str, mode: str = "r") -> _FakeSftpFile:
        """Return a fake file when pbgui.ini is requested."""
        del mode
        if not path.endswith("/pbgui.ini"):
            raise FileNotFoundError(path)
        return _FakeSftpFile(self._content)

    def close(self) -> None:
        """No-op close."""
        return None


class _FakeSshClient:
    """Paramiko SSHClient double for fetch_vps_info()."""

    config_content = ""

    def load_system_host_keys(self) -> None:
        """No-op known-hosts load."""
        return None

    def set_missing_host_key_policy(self, policy) -> None:
        """Accept the configured host-key policy."""
        del policy

    def connect(self, *args, **kwargs) -> None:
        """No-op SSH connection."""
        del args, kwargs

    def exec_command(self, command: str, **kwargs):
        """Return a fake swap command result."""
        del command, kwargs
        stdout = _FakeStdout(b"/swapfile file 2G 0B -2\n")
        stdout.channel = SimpleNamespace(recv_exit_status=lambda: 0)
        return None, stdout, _FakeStdout(b"")

    def open_sftp(self) -> _FakeSftp:
        """Return fake SFTP access."""
        return _FakeSftp(self.config_content)

    def close(self) -> None:
        """No-op close."""
        return None


def test_import_process_line_ignores_systemd_managed_process() -> None:
    """A process row marked as systemd is not a legacy process."""
    line = "123\t/home/mani/software/pbgui\tsystemd\tpython -u /home/mani/software/pbgui/backend/services/PBRun.py"

    assert not _import_process_line_is_legacy(line, "/home/mani/software/pbgui")


def test_import_process_line_reports_matching_legacy_process() -> None:
    """A matching process row marked as legacy is reported."""
    line = "123\t/home/mani/software/pbgui\tlegacy\tpython -u /home/mani/software/pbgui/backend/services/PBRun.py"

    assert _import_process_line_is_legacy(line, "/home/mani/software/pbgui")


def test_import_process_line_preserves_old_three_column_rows() -> None:
    """Old probe rows without manager metadata remain legacy-compatible."""
    line = "123\t/home/mani/software/pbgui\tpython -u /home/mani/software/pbgui/backend/services/PBRun.py"

    assert _import_process_line_is_legacy(line, "/home/mani/software/pbgui")


def test_ensure_import_public_key_uses_existing_default_key(tmp_path: Path, monkeypatch) -> None:
    """Existing default key pairs are reused for import monitoring."""
    ssh_dir = tmp_path / ".ssh"
    ssh_dir.mkdir()
    private_key = ssh_dir / "id_ed25519"
    public_key = ssh_dir / "id_ed25519.pub"
    private_key.write_text("private-key-placeholder\n", encoding="utf-8")
    public_key.write_text("ssh-ed25519 AAAATEST pbgui-test\n", encoding="utf-8")
    monkeypatch.setattr(Path, "home", staticmethod(lambda: tmp_path))

    key_path, key = _ensure_import_public_key()

    assert key_path == public_key
    assert key == "ssh-ed25519 AAAATEST pbgui-test"


def test_set_import_key_check_updates_existing_check() -> None:
    """The save flow can replace the probe key-login check after installing a key."""
    probe = {"checks": [{"label": "SSH key login for monitoring", "ok": False, "detail": "failed"}]}

    _set_import_key_check(probe, True, "Key authentication succeeded.")

    assert probe["checks"] == [
        {"label": "SSH key login for monitoring", "ok": True, "detail": "Key authentication succeeded."}
    ]


def test_existing_vps_probe_allows_missing_local_hosts_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Existing VPS probe can continue via entered IPv4 before local /etc/hosts is updated."""
    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(list=lambda: [])

    class FakeKey:
        """Minimal SSH key double for host-key probe."""

        def get_name(self) -> str:
            """Return a deterministic key type."""
            return "ssh-ed25519"

    fetched_hosts: list[str] = []

    def fake_fetch_remote_host_key(host: str, port: int = 22, timeout: int = 10) -> FakeKey:
        """Capture the host used for key lookup."""
        del port, timeout
        fetched_hosts.append(host)
        return FakeKey()

    monkeypatch.setattr(service_mod, "_hosts_entry_status", lambda hostname, ip: {"ok": False, "has_hostname": False, "current_ip": ""})
    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", fake_fetch_remote_host_key)
    monkeypatch.setattr(service_mod, "_ssh_fingerprint_sha256", lambda key: "SHA256:test")
    monkeypatch.setattr(service_mod, "_known_host_key_status", lambda host, port, key: "unknown")

    result = service.probe_existing_vps_import({
        "hostname": "manibot90",
        "ip": "23.94.74.212",
        "user": "mani",
        "user_pw": "fresh-password",
        "install_dir": "/home/mani/software",
    })

    assert fetched_hosts == ["23.94.74.212"]
    assert result["local_hosts_ok"] is False
    assert result["local_hosts_update_required"] is True
    assert result["needs_host_key_confirmation"] is True
    assert result["blockers"] == []
    assert any("saving the import will add it" in warning for warning in result["warnings"])


def test_existing_vps_probe_offers_changed_host_key_confirmation(monkeypatch: pytest.MonkeyPatch) -> None:
    """A changed import host key is reviewable instead of producing an unrecoverable blocker."""

    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(list=lambda: [])

    class FakeKey:
        """Minimal SSH host key double."""

        def get_name(self) -> str:
            """Return a deterministic key type."""
            return "ssh-ed25519"

    monkeypatch.setattr(service_mod, "_hosts_entry_status", lambda hostname, ip: {"ok": True, "has_hostname": True, "current_ip": ip})
    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", lambda host, port=22, timeout=10: FakeKey())
    monkeypatch.setattr(service_mod, "_ssh_fingerprint_sha256", lambda key: "SHA256:changed")
    monkeypatch.setattr(service_mod, "_known_host_key_status", lambda host, port, key: "mismatch")

    result = service.probe_existing_vps_import({
        "hostname": "manibot50",
        "ip": "85.215.157.244",
        "user": "mani",
        "user_pw": "",
        "install_dir": "/home/mani/software",
    })

    assert result["needs_host_key_confirmation"] is True
    assert result["host_key"]["mismatch"] is True
    assert result["blockers"] == []
    assert any("trusted channel" in warning for warning in result["warnings"])


def test_existing_vps_probe_replaces_exactly_confirmed_changed_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exact changed-key confirmation atomically replaces hostname and IP aliases."""

    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(list=lambda: [])
    replaced: list[tuple[list[str], int, object]] = []

    class FakeKey:
        """Minimal SSH host key double."""

        def get_name(self) -> str:
            """Return a deterministic key type."""
            return "ssh-ed25519"

    key = FakeKey()
    monkeypatch.setattr(service_mod, "_hosts_entry_status", lambda hostname, ip: {"ok": False, "has_hostname": False, "current_ip": ""})
    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", lambda host, port=22, timeout=10: key)
    monkeypatch.setattr(service_mod, "_ssh_fingerprint_sha256", lambda remote_key: "SHA256:changed")
    monkeypatch.setattr(
        service_mod,
        "_known_host_key_status",
        lambda host, port, remote_key: "known" if replaced else "mismatch",
    )
    monkeypatch.setattr(
        service_mod,
        "_replace_known_host_keys",
        lambda hosts, port, remote_key: replaced.append((hosts, port, remote_key)),
    )

    result = service.probe_existing_vps_import({
        "hostname": "manibot50",
        "ip": "85.215.157.244",
        "user": "mani",
        "user_pw": "",
        "install_dir": "/home/mani/software",
        "accept_unknown_host": True,
        "accepted_host_key_fingerprint": "SHA256:changed",
    })

    assert replaced == [(["manibot50", "85.215.157.244"], 22, key)]
    assert result["host_key"]["status"] == "known"
    assert result["host_key"]["mismatch"] is False
    assert any(item["label"] == "SSH host key" and item["ok"] for item in result["checks"])
    assert any("password is required" in blocker.lower() for blocker in result["blockers"])


def test_existing_vps_probe_rejects_wrong_changed_key_confirmation(monkeypatch: pytest.MonkeyPatch) -> None:
    """A changed host key is never replaced when the submitted fingerprint differs."""

    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(list=lambda: [])
    replaced: list[object] = []

    class FakeKey:
        """Minimal SSH host key double."""

        def get_name(self) -> str:
            """Return a deterministic key type."""
            return "ssh-ed25519"

    monkeypatch.setattr(service_mod, "_hosts_entry_status", lambda hostname, ip: {"ok": True, "has_hostname": True, "current_ip": ip})
    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", lambda host, port=22, timeout=10: FakeKey())
    monkeypatch.setattr(service_mod, "_ssh_fingerprint_sha256", lambda key: "SHA256:changed")
    monkeypatch.setattr(service_mod, "_known_host_key_status", lambda host, port, key: "mismatch")
    monkeypatch.setattr(service_mod, "_replace_known_host_keys", lambda *args: replaced.append(args))

    result = service.probe_existing_vps_import({
        "hostname": "manibot50",
        "ip": "85.215.157.244",
        "user": "mani",
        "user_pw": "",
        "install_dir": "/home/mani/software",
        "accept_unknown_host": True,
        "accepted_host_key_fingerprint": "SHA256:wrong",
    })

    assert replaced == []
    assert result["needs_host_key_confirmation"] is True
    assert any("does not match" in blocker for blocker in result["blockers"])


def test_install_import_monitoring_key_rejects_unknown_host_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Monitoring key install requires prior fingerprint confirmation."""

    import paramiko

    service = object.__new__(VPSManagerService)
    remembered: list[tuple[str, int]] = []
    connects: list[dict[str, object]] = []

    class FakeKey:
        """Minimal SSH key double for known-hosts handling."""

        def get_name(self) -> str:
            """Return a deterministic key type."""
            return "ssh-ed25519"

    class FakeChannel:
        """stdout channel double returning a successful exit code."""

        def recv_exit_status(self) -> int:
            """Return successful command status."""
            return 0

    class FakeCommandOutput:
        """Command output double with Paramiko-like channel."""

        channel = FakeChannel()

        def __init__(self, payload: bytes = b"") -> None:
            """Store the payload returned by read()."""
            self._payload = payload

        def read(self) -> bytes:
            """Return command output bytes."""
            return self._payload

    class FakeSshClient:
        """Paramiko SSHClient double for key installation."""

        def load_system_host_keys(self) -> None:
            """No-op system key load."""
            return None

        def load_host_keys(self, path: str) -> None:
            """No-op user key load."""
            del path

        def set_missing_host_key_policy(self, policy) -> None:
            """Accept the configured host-key policy."""
            del policy

        def connect(self, **kwargs) -> None:
            """Capture SSH connect arguments."""
            connects.append(dict(kwargs))

        def exec_command(self, command: str, timeout: int = 10, get_pty: bool = False):
            """Return a successful authorized_keys install result."""
            del command, timeout, get_pty
            return _FakeStdin(), FakeCommandOutput(b"SSH key added\n"), FakeCommandOutput()

        def close(self) -> None:
            """No-op close."""
            return None

    monkeypatch.setattr(paramiko, "SSHClient", FakeSshClient)
    monkeypatch.setattr(service_mod, "_ensure_import_public_key", lambda: (Path("/tmp/id_ed25519.pub"), "ssh-ed25519 AAAATEST pbgui"))
    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", lambda host, port=22, timeout=10: FakeKey())
    monkeypatch.setattr(service_mod, "_known_host_key_status", lambda host, port, key: "unknown")
    monkeypatch.setattr(service_mod, "_remember_known_host_key", lambda host, port, key: remembered.append((host, port)))
    monkeypatch.setattr(VPSManagerService, "_test_import_key_login", lambda self, **kwargs: (True, "Key authentication succeeded."))

    ok, detail = service._install_import_monitoring_key(ssh_host="85.215.157.244", user="mani", user_pw="secret")

    assert ok is False
    assert "fingerprint confirmation" in detail.lower()
    assert remembered == []
    assert connects == []


def test_install_import_monitoring_key_blocks_host_key_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Monitoring key install does not overwrite mismatched known_hosts entries."""

    service = object.__new__(VPSManagerService)

    class FakeKey:
        """Minimal SSH key double for known-hosts handling."""

    monkeypatch.setattr(service_mod, "_ensure_import_public_key", lambda: (Path("/tmp/id_ed25519.pub"), "ssh-ed25519 AAAATEST pbgui"))
    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", lambda host, port=22, timeout=10: FakeKey())
    monkeypatch.setattr(service_mod, "_known_host_key_status", lambda host, port, key: "mismatch")

    ok, detail = service._install_import_monitoring_key(ssh_host="85.215.157.244", user="mani", user_pw="secret")

    assert ok is False
    assert "host key mismatch" in detail.lower()


def test_host_key_probe_requires_exact_fingerprint_before_trust(monkeypatch: pytest.MonkeyPatch) -> None:
    """Do not add an unknown host key without exact fingerprint confirmation."""
    remembered: list[tuple[str, int]] = []

    class FakeKey:
        """Minimal SSH host-key double."""

        def get_name(self) -> str:
            """Return a deterministic key type."""
            return "ssh-ed25519"

    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", lambda host, port, timeout=8: FakeKey())
    monkeypatch.setattr(service_mod, "_ssh_fingerprint_sha256", lambda key: "SHA256:expected")
    monkeypatch.setattr(service_mod, "_known_host_key_status", lambda host, port, key: "unknown")
    monkeypatch.setattr(service_mod, "_remember_known_host_key", lambda host, port, key: remembered.append((host, port)))

    result = service_mod._probe_and_maybe_trust_host_key(
        "192.0.2.10",
        22,
        ["test-vps"],
        accept_unknown_host=True,
        expected_fingerprint="SHA256:wrong",
    )

    assert result["needs_confirmation"] is True
    assert result["fingerprint"] == "SHA256:expected"
    assert remembered == []


def test_host_key_probe_trusts_confirmed_fingerprint_and_aliases(monkeypatch: pytest.MonkeyPatch) -> None:
    """Persist a confirmed key for both the connection address and hostname."""
    remembered: list[tuple[str, int]] = []

    class FakeKey:
        """Minimal SSH host-key double."""

        def get_name(self) -> str:
            """Return a deterministic key type."""
            return "ssh-ed25519"

    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", lambda host, port, timeout=8: FakeKey())
    monkeypatch.setattr(service_mod, "_ssh_fingerprint_sha256", lambda key: "SHA256:expected")
    monkeypatch.setattr(service_mod, "_known_host_key_status", lambda host, port, key: "unknown")
    monkeypatch.setattr(service_mod, "_remember_known_host_key", lambda host, port, key: remembered.append((host, port)))

    result = service_mod._probe_and_maybe_trust_host_key(
        "192.0.2.10",
        2222,
        ["test-vps"],
        accept_unknown_host=True,
        expected_fingerprint="SHA256:expected",
    )

    assert result["known"] is True
    assert remembered == [("192.0.2.10", 2222), ("test-vps", 2222)]


def test_host_key_probe_never_replaces_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject a changed known host key even when confirmation flags are supplied."""

    class FakeKey:
        """Minimal SSH host-key double."""

        def get_name(self) -> str:
            """Return a deterministic key type."""
            return "ssh-ed25519"

    monkeypatch.setattr(service_mod, "_fetch_remote_host_key", lambda host, port, timeout=8: FakeKey())
    monkeypatch.setattr(service_mod, "_ssh_fingerprint_sha256", lambda key: "SHA256:changed")
    monkeypatch.setattr(service_mod, "_known_host_key_status", lambda host, port, key: "mismatch")

    with pytest.raises(ValueError, match="host key mismatch"):
        service_mod._probe_and_maybe_trust_host_key(
            "192.0.2.10",
            22,
            ["test-vps"],
            accept_unknown_host=True,
            expected_fingerprint="SHA256:changed",
        )


def test_host_key_probe_replaces_mismatch_only_after_exact_opt_in(monkeypatch: pytest.MonkeyPatch) -> None:
    """Add preflight may replace a changed key only after exact confirmation."""
    replaced: list[tuple[list[str], int, object]] = []

    class FakeKey:
        """Minimal SSH host-key double."""

    key = FakeKey()
    probes = [
        {
            "status": "mismatch",
            "fingerprint": "SHA256:changed",
            "target_statuses": {"192.0.2.10": "mismatch", "test-vps": "mismatch"},
            "known": False,
            "needs_confirmation": True,
            "_key": key,
        },
        {
            "status": "mismatch",
            "fingerprint": "SHA256:changed",
            "target_statuses": {"192.0.2.10": "mismatch", "test-vps": "mismatch"},
            "known": False,
            "needs_confirmation": True,
            "_key": key,
        },
        {
            "status": "known",
            "fingerprint": "SHA256:changed",
            "target_statuses": {"192.0.2.10": "known", "test-vps": "known"},
            "known": True,
            "needs_confirmation": False,
            "_key": key,
        },
    ]
    monkeypatch.setattr(service_mod, "_probe_host_key", lambda host, port, aliases: dict(probes.pop(0)))
    monkeypatch.setattr(
        service_mod,
        "_replace_known_host_keys",
        lambda hosts, port, remote_key: replaced.append((hosts, port, remote_key)),
    )

    preview = service_mod._probe_and_maybe_trust_host_key(
        "192.0.2.10",
        22,
        ["test-vps"],
        allow_mismatch_confirmation=True,
    )
    result = service_mod._probe_and_maybe_trust_host_key(
        "192.0.2.10",
        22,
        ["test-vps"],
        expected_fingerprint="SHA256:changed",
        replace_existing=True,
        allow_mismatch_confirmation=True,
    )

    assert preview["replacement_required"] is True
    assert replaced == [(["192.0.2.10", "test-vps"], 22, key)]
    assert result["known"] is True


def test_replace_known_host_keys_updates_vps_aliases_atomically(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace stale hostname and IP entries without changing unrelated hosts."""
    import paramiko

    known_hosts_path = tmp_path / ".ssh" / "known_hosts"
    old_key = paramiko.RSAKey.generate(1024)
    new_key = paramiko.RSAKey.generate(1024)
    other_key = paramiko.RSAKey.generate(1024)
    stale_alternative_key = paramiko.ECDSAKey.generate(bits=256)
    host_keys = paramiko.HostKeys()
    host_keys.add("repair-vps", old_key.get_name(), old_key)
    host_keys.add("repair-vps", stale_alternative_key.get_name(), stale_alternative_key)
    host_keys.add("192.0.2.10", old_key.get_name(), old_key)
    host_keys.add("192.0.2.10", stale_alternative_key.get_name(), stale_alternative_key)
    host_keys.add("other-vps", other_key.get_name(), other_key)
    monkeypatch.setattr(service_mod, "_user_known_hosts_path", lambda: known_hosts_path)
    service_mod._save_user_known_hosts(host_keys)

    service_mod._replace_known_host_keys(["repair-vps", "192.0.2.10"], 22, new_key)

    loaded = paramiko.HostKeys(str(known_hosts_path))
    assert loaded.lookup("repair-vps")[new_key.get_name()].asbytes() == new_key.asbytes()
    assert loaded.lookup("192.0.2.10")[new_key.get_name()].asbytes() == new_key.asbytes()
    assert stale_alternative_key.get_name() not in loaded.lookup("repair-vps")
    assert stale_alternative_key.get_name() not in loaded.lookup("192.0.2.10")
    assert loaded.lookup("other-vps")[other_key.get_name()].asbytes() == other_key.asbytes()
    assert not list(known_hosts_path.parent.glob(".known_hosts.*.tmp"))


def test_known_host_alias_status_reports_changed_unknown_and_trusted() -> None:
    """Overview distinguishes stale, missing, and matching IP aliases."""
    import paramiko

    current_key = paramiko.RSAKey.generate(1024)
    stale_key = paramiko.RSAKey.generate(1024)
    preferred_key = paramiko.ECDSAKey.generate(bits=256)
    stale_alternative_key = paramiko.RSAKey.generate(1024)
    host_keys = paramiko.HostKeys()
    host_keys.add("changed-vps", current_key.get_name(), current_key)
    host_keys.add("192.0.2.10", stale_key.get_name(), stale_key)
    host_keys.add("unknown-vps", current_key.get_name(), current_key)
    host_keys.add("trusted-vps", current_key.get_name(), current_key)
    host_keys.add("192.0.2.30", current_key.get_name(), current_key)
    host_keys.add("preferred-vps", preferred_key.get_name(), preferred_key)
    host_keys.add("preferred-vps", current_key.get_name(), current_key)
    host_keys.add("192.0.2.40", preferred_key.get_name(), preferred_key)
    host_keys.add("192.0.2.40", stale_alternative_key.get_name(), stale_alternative_key)

    assert service_mod._known_host_alias_status("changed-vps", "192.0.2.10", 22, host_keys) == "mismatch"
    assert service_mod._known_host_alias_status("unknown-vps", "192.0.2.20", 22, host_keys) == "unknown"
    assert service_mod._known_host_alias_status("trusted-vps", "192.0.2.30", 22, host_keys) == "known"
    assert service_mod._known_host_alias_status("preferred-vps", "192.0.2.40", 22, host_keys) == "known"


def test_current_known_host_key_overrides_historical_monitor_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stale monitor error cannot keep a freshly confirmed import marked as changed."""

    monkeypatch.setattr(service_mod, "_known_host_alias_status", lambda *args: "known")

    status = service_mod._effective_host_key_status(
        "manibot50",
        "85.215.157.244",
        22,
        "Host key mismatch for manibot50",
    )

    assert status == "known"


def test_untrusted_current_host_key_keeps_monitor_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Historical errors remain visible while current known_hosts evidence is not trusted."""

    monkeypatch.setattr(service_mod, "_known_host_alias_status", lambda *args: "mismatch")

    status = service_mod._effective_host_key_status(
        "manibot50",
        "85.215.157.244",
        22,
        "Host key mismatch for manibot50",
    )

    assert status == "error"


def test_request_local_pbcluster_sync_touches_existing_cluster_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Accepted import keys trigger an immediate local PBCluster retry."""

    cluster_root = tmp_path / "data" / "cluster"
    cluster_root.mkdir(parents=True)
    monkeypatch.setattr(service_mod, "PBGDIR", tmp_path)

    requested = service_mod._request_local_pbcluster_sync()

    assert requested is True
    assert (cluster_root / "sync_request").is_file()


def test_trust_vps_host_key_replaces_confirmed_mismatch_and_reconnects(monkeypatch: pytest.MonkeyPatch) -> None:
    """GUI confirmation replaces an exact changed key and reconnects monitoring."""
    service = object.__new__(VPSManagerService)
    vps = SimpleNamespace(hostname="repair-vps", ip="192.0.2.10", firewall_ssh_port=22)
    service._require_vps = lambda hostname: vps
    refreshed: list[str] = []
    replaced: list[tuple[list[str], int, object]] = []

    class FakeKey:
        """Minimal SSH key used by the trust flow."""

    key = FakeKey()
    probes = [
        {
            "status": "mismatch",
            "fingerprint": "SHA256:confirmed",
            "target_statuses": {"repair-vps": "mismatch", "192.0.2.10": "mismatch"},
            "_key": key,
        },
        {
            "status": "known",
            "fingerprint": "SHA256:confirmed",
            "target_statuses": {"repair-vps": "known", "192.0.2.10": "known"},
            "_key": key,
        },
    ]
    monkeypatch.setattr(service_mod, "_probe_host_key", lambda host, port, aliases: dict(probes.pop(0)))
    monkeypatch.setattr(service_mod, "_replace_known_host_keys", lambda hosts, port, remote_key: replaced.append((hosts, port, remote_key)))
    service._refresh_vps_monitor_connection = lambda hostname: refreshed.append(hostname)

    result = service.trust_vps_host_key(
        "repair-vps",
        "SHA256:confirmed",
        replace_existing=True,
    )

    assert replaced == [(["repair-vps", "192.0.2.10"], 22, key)]
    assert refreshed == ["repair-vps"]
    assert result["status"] == "known"
    assert result["reconnect_requested"] is True


def test_trust_vps_host_key_rejects_changed_confirmation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Do not write known_hosts when the key changed after GUI review."""
    service = object.__new__(VPSManagerService)
    vps = SimpleNamespace(hostname="repair-vps", ip="192.0.2.10", firewall_ssh_port=22)
    service._require_vps = lambda hostname: vps
    replaced: list[object] = []
    monkeypatch.setattr(service_mod, "_probe_host_key", lambda host, port, aliases: {
        "status": "mismatch",
        "fingerprint": "SHA256:new",
        "target_statuses": {"repair-vps": "mismatch"},
        "_key": object(),
    })
    monkeypatch.setattr(service_mod, "_replace_known_host_keys", lambda *args: replaced.append(args))

    with pytest.raises(ValueError, match="changed while the confirmation dialog was open"):
        service.trust_vps_host_key(
            "repair-vps",
            "SHA256:reviewed",
            replace_existing=True,
        )

    assert replaced == []


def test_vps_monitor_refresh_enabled_host_reconnects_after_auth_fix(monkeypatch: pytest.MonkeyPatch) -> None:
    """The running monitor can reconnect one enabled host after SSH keys change."""

    monitor = object.__new__(VPSMonitor)
    monitor._enabled_hosts = {"manibot50"}
    monitor._last_host_meta_collect = {"manibot50": 1.0}
    monitor._last_package_status_collect = {"manibot50": 1.0}
    started: list[str] = []

    class FakePool:
        """Small pool double for refresh_enabled_host()."""

        def __init__(self) -> None:
            """Initialize call capture."""
            self.loaded = False
            self.removed: list[str] = []
            self.connected: list[str] = []
            self._hosts = ["manibot50", "disabled-host"]

        def load_vps_configs(self) -> list[str]:
            """Pretend configs were reloaded from disk."""
            self.loaded = True
            return list(self._hosts)

        def hostnames(self) -> list[str]:
            """Return currently known hosts."""
            return list(self._hosts)

        def remove_host(self, hostname: str) -> None:
            """Capture removed disabled hosts."""
            self.removed.append(hostname)
            self._hosts = [host for host in self._hosts if host != hostname]

        async def connect_with_result(self, hostname: str) -> async_pool.ConnectionAttemptResult:
            """Capture reconnect request with connection ownership metadata."""
            self.connected.append(hostname)
            return async_pool.ConnectionAttemptResult(True, None, False)

    pool = FakePool()
    monitor.pool = pool
    monitor._start_metrics_stream = lambda hostname: started.append(hostname)
    monkeypatch.setattr(monitor_mod, "load_ini", lambda section, parameter: "manibot50" if (section, parameter) == ("vps_monitor", "enabled_hosts") else "")

    ok = asyncio.run(monitor.refresh_enabled_host("manibot50"))

    assert ok is True
    assert pool.loaded is True
    assert pool.removed == ["disabled-host"]
    assert pool.connected == ["manibot50"]
    assert started == ["manibot50"]
    assert monitor._last_host_meta_collect == {}
    assert monitor._last_package_status_collect == {}


def test_stale_metrics_stream_does_not_disconnect_ssh() -> None:
    """A missing/stale monitor-agent stream must not make reachable SSH rows flap red."""
    monitor = object.__new__(VPSMonitor)
    monitor._stream_stale_counts = {"manibot50": monitor_mod.METRICS_STREAM_RECONNECT_AFTER_STALE_RESTARTS - 1}
    monitor._stream_stale_last_logged = {}
    updates: list[tuple[str, dict]] = []
    started: list[str] = []
    disconnected: list[str] = []

    class FakeStore:
        """Capture stream status updates."""

        def update_stream_info(self, hostname: str, payload: dict) -> None:
            """Store stream diagnostics updates."""
            updates.append((hostname, payload))

    class FakePool:
        """Fail the test if stale metrics force an SSH disconnect."""

        async def disconnect(self, hostname: str) -> None:
            """Capture unwanted disconnect calls."""
            disconnected.append(hostname)

    monitor.store = FakeStore()
    monitor.pool = FakePool()
    monitor._start_metrics_stream = lambda hostname: started.append(hostname)

    asyncio.run(monitor._restart_stale_metrics_stream("manibot50", stale_age=90.0, now=1000.0))

    assert disconnected == []
    assert started == ["manibot50"]
    assert updates[0][0] == "manibot50"
    assert updates[0][1]["stale"] is True
    assert monitor._stream_stale_counts["manibot50"] == monitor_mod.METRICS_STREAM_RECONNECT_AFTER_STALE_RESTARTS


def test_save_existing_vps_import_writes_missing_hosts_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Saving an import writes /etc/hosts with local sudo when the probe requires it."""
    writes: list[tuple[str, str, str]] = []
    saved: list[str] = []
    monitor_refreshes: list[str] = []
    cluster_sync_requests: list[bool] = []
    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(list=lambda: [], vpss=[])
    service.probe_existing_vps_import = lambda form: {
        "hostname": "manibot90",
        "ip": "23.94.74.212",
        "user": "mani",
        "local_hosts_update_required": True,
        "needs_host_key_confirmation": False,
        "blockers": [],
        "detected": {
            "remote_pbgui_dir": "/home/mani/software/pbgui",
            "swap": "2G",
            "credential_protocol_version": None,
            "credential_active": None,
            "cmc_catalog_generation": None,
            "cmc_materialized_generation": None,
            "cmc_active_key_count": None,
            "firewall": True,
            "firewall_ssh_port": 22,
            "firewall_ssh_ips": "198.51.100.1",
            "key_auth_ok": True,
        },
    }
    service.write_hosts_entry = lambda ip, hostname, sudo_pw: writes.append((ip, hostname, sudo_pw)) or {"ok": True}
    service._store_session_secrets = lambda token, hostname, values: None
    service._set_vps_monitor_enabled = lambda hostname, enabled: None
    service._refresh_vps_monitor_connection = lambda hostname: monitor_refreshes.append(hostname)
    service._build_vps_config = lambda token, vps: {"hostname": vps.hostname, "ip": vps.ip}
    monkeypatch.setattr(
        service_mod,
        "_request_local_pbcluster_sync",
        lambda: cluster_sync_requests.append(True) or True,
    )

    def fake_save(self) -> None:
        """Capture saved VPS hostnames."""
        saved.append(self.hostname)

    monkeypatch.setattr(service_mod.VPS, "save", fake_save)

    result = service.save_existing_vps_import(
        "token",
        {
            "hostname": "manibot90",
            "ip": "23.94.74.212",
            "user_pw": "fresh-password",
            "local_sudo_pw": "local-sudo-password",
        },
    )

    assert writes == [("23.94.74.212", "manibot90", "local-sudo-password")]
    assert saved == ["manibot90"]
    assert monitor_refreshes == ["manibot90"]
    assert cluster_sync_requests == [True]
    assert result["cluster_sync_requested"] is True
    assert result["hostname"] == "manibot90"


def test_update_vps_does_not_pass_raw_cmc_values(monkeypatch, tmp_path: Path) -> None:
    """Update playbooks never receive raw per-VPS CMC values."""
    captured: dict[str, object] = {}

    def fake_run_async(**kwargs) -> None:
        """Capture the ansible-runner call instead of executing a playbook."""
        captured.update(kwargs)

    monkeypatch.setattr(core, "PBGDIR", tmp_path)
    monkeypatch.setattr(core.ansible_runner, "run_async", fake_run_async)
    monkeypatch.setattr(core, "_ansible_envvars", lambda: {})

    vps = core.VPS()
    vps.hostname = "test-vps"
    vps.user = "mani"
    vps.user_pw = None
    vps.swap = "2G"
    vps.command = "vps-update-pbgui"

    manager = core.VPSManager()
    manager.update_vps(vps)

    extravars = captured["extravars"]
    assert "coinmarketcap_api_key" not in extravars


def test_update_vps_cleans_only_its_runner_private_dir(monkeypatch, tmp_path: Path) -> None:
    """Overlapping VPS runs do not let one callback delete another run's tmp dir."""
    observed: dict[str, Path] = {}

    def fake_run_async(**kwargs) -> None:
        """Capture runner dirs and invoke the finish callback immediately."""
        private_dir = Path(kwargs["private_data_dir"])
        other_dir = private_dir.parent / "other-run"
        other_dir.mkdir(parents=True)
        observed["private_dir"] = private_dir
        observed["other_dir"] = other_dir
        vps.privat_data_dir = other_dir
        kwargs["finished_callback"]()

    monkeypatch.setattr(core, "PBGDIR", tmp_path)
    monkeypatch.setattr(core.ansible_runner, "run_async", fake_run_async)
    monkeypatch.setattr(core, "_ansible_envvars", lambda: {})

    vps = core.VPS()
    vps.hostname = "test-vps"
    vps.user = "mani"
    vps.command = "vps-update-pb"

    manager = core.VPSManager()
    manager.update_vps(vps)

    assert observed["private_dir"].parent == tmp_path / "data" / "vpsmanager" / "hosts" / "test-vps" / "tmp"
    assert observed["private_dir"].name.startswith("run-")
    assert not observed["private_dir"].exists()
    assert observed["other_dir"].exists()


def test_fetch_vps_info_does_not_read_remote_ini_secrets(monkeypatch) -> None:
    """Remote settings refresh reads swap without opening pbgui.ini."""
    _FakeSshClient.config_content = """
[coinmarketcap]
api_key = remote-api-key

[firewall]
enabled = true
ssh_port = 2222
ssh_ips = 198.51.100.1,203.0.113.7
"""
    monkeypatch.setattr(core.paramiko, "SSHClient", _FakeSshClient)

    vps = core.VPS()
    vps.hostname = "test-vps"
    vps.ip = "127.0.0.1"
    vps.user = "mani"
    vps.remote_pbgui_dir = "software/pbgui"

    info = vps.fetch_vps_info()

    assert info["swap"] == "2G"
    assert "coinmarketcap" not in info


def test_fetch_ufw_settings_reads_specific_ips_without_pbgui_ini(monkeypatch) -> None:
    """Remote UFW reads parse real firewall rules independently of pbgui.ini."""
    _FakeUfwSshClient.output = """
Status: active

To                         Action      From
--                         ------      ----
22/tcp                     ALLOW IN    198.51.100.1
22/tcp                     ALLOW       203.0.113.7
22/tcp (v6)                ALLOW IN    Anywhere (v6)
"""
    _FakeUfwSshClient.errors = ""
    monkeypatch.setattr(core.paramiko, "SSHClient", _FakeUfwSshClient)
    vps = core.VPS()
    vps.hostname = "test-vps"
    vps.ip = "127.0.0.1"
    vps.user = "mani"
    vps.user_pw = "fresh-password"
    vps.firewall_ssh_port = 22

    enabled, allowed_ips = vps.fetch_ufw_settings()

    assert enabled is True
    assert allowed_ips == "198.51.100.1,203.0.113.7"
    assert vps.firewall_ssh_port == 22
    assert _FakeUfwSshClient.command == "LANG=C sudo -S -p '' ufw status"
    assert _FakeUfwSshClient.kwargs["get_pty"] is True
    assert _FakeUfwSshClient.stdin.writes == ["fresh-password\n"]


def test_fetch_ufw_settings_maps_anywhere_to_empty_ip_list(monkeypatch) -> None:
    """Open-to-any IPv4 UFW rules map to the existing empty Allowed SSH IPs form value."""
    _FakeUfwSshClient.output = """
Status: active

To                         Action      From
--                         ------      ----
22/tcp                     ALLOW IN    Anywhere
22/tcp (v6)                ALLOW IN    Anywhere (v6)
"""
    _FakeUfwSshClient.errors = ""
    monkeypatch.setattr(core.paramiko, "SSHClient", _FakeUfwSshClient)
    vps = core.VPS()
    vps.hostname = "test-vps"
    vps.ip = "127.0.0.1"
    vps.user = "mani"
    vps.user_pw = "fresh-password"

    enabled, allowed_ips = vps.fetch_ufw_settings()

    assert enabled is True
    assert allowed_ips == ""


def test_parse_ufw_numbered_status_returns_acl_rows() -> None:
    """Numbered UFW status output is parsed as ACL rows with comments."""
    output = """
Status: active

     To                         Action      From
     --                         ------      ----
[ 1] 1194/udp                   ALLOW IN    Anywhere                   # OpenVPN UDP
[ 2] 22/tcp                     ALLOW IN    213.188.243.180            # SSH from public IP
[ 3] 8000/tcp                   ALLOW IN    10.8.1.0/24                # PBGui via VPN
[ 4] 1194/udp (v6)              ALLOW IN    Anywhere (v6)              # OpenVPN UDP
"""

    parsed = service_mod._parse_ufw_numbered_status(output)

    assert parsed["enabled"] is True
    assert parsed["rules"][0] == {
        "number": 1,
        "to": "1194/udp",
        "action": "ALLOW IN",
        "from": "Anywhere",
        "comment": "OpenVPN UDP",
    }
    assert parsed["rules"][2]["from"] == "10.8.1.0/24"
    assert parsed["fingerprint"]


def test_ufw_safety_blocks_current_ssh_and_vpn_lockout() -> None:
    """UFW safety blocks changes that would drop the current SSH/VPN path."""
    rules = [
        {"number": 1, "to": "22/tcp", "action": "ALLOW IN", "from": "10.8.1.0/24", "comment": "SSH from VPN"},
        {"number": 2, "to": "1194/udp", "action": "ALLOW IN", "from": "Anywhere", "comment": "OpenVPN UDP"},
        {"number": 3, "to": "8000/tcp", "action": "ALLOW IN", "from": "10.8.1.0/24", "comment": "PBGui via VPN"},
    ]

    ssh_blocked = service_mod._simulate_ufw_changes(rules, [1], [], True, "10.8.1.23")
    vpn_blocked = service_mod._simulate_ufw_changes(rules, [2], [], True, "10.8.1.23")
    pbgui_warning = service_mod._simulate_ufw_changes(rules, [3], [], True, "10.8.1.23")

    assert ssh_blocked["ok"] is False
    assert any("SSH" in item for item in ssh_blocked["blocking"])
    assert vpn_blocked["ok"] is False
    assert any("1194/udp" in item for item in vpn_blocked["blocking"])
    assert pbgui_warning["ok"] is True
    assert any("8000/tcp" in item for item in pbgui_warning["warnings"])


def test_apply_ufw_rules_rejects_stale_fingerprint(monkeypatch) -> None:
    """Applying UFW changes rejects stale rule fingerprints before running commands."""
    service = object.__new__(VPSManagerService)
    current = {
        "enabled": True,
        "rules": [{"number": 1, "to": "22/tcp", "action": "ALLOW IN", "from": "Anywhere", "comment": "SSH"}],
        "fingerprint": "fresh",
        "ssh_client_ip": "203.0.113.5",
    }

    monkeypatch.setattr(service, "read_ufw_rules", lambda hostname, sudo_pw=None: current)
    monkeypatch.setattr(service, "_run_ufw_shell", lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("must not run ufw")))

    with pytest.raises(ValueError, match="changed since they were loaded"):
        service.apply_ufw_rules("", {"fingerprint": "stale", "enabled": True, "delete_numbers": [], "add_rules": []}, "pw")


def test_build_ufw_apply_script_deletes_descending_and_never_resets() -> None:
    """UFW apply script deletes numbered rules descending without resetting the firewall."""
    service = object.__new__(VPSManagerService)

    script = service._build_ufw_apply_script(
        True,
        [2, 10, 2],
        [{"port": "8000", "proto": "tcp", "from": "10.8.1.0/24", "comment": "PBGui via VPN"}],
    )

    assert "ufw reset" not in script
    assert script.index("ufw delete 10") < script.index("ufw delete 2")
    assert "ufw allow from 10.8.1.0/24 to any port 8000 proto tcp comment 'PBGui via VPN'" in script
    assert "ufw --force enable" in script


def test_vps_status_reports_unknown_credential_capability_explicitly() -> None:
    """Missing monitor capability metadata remains explicit unknown state."""
    service = object.__new__(VPSManagerService)
    service._vps_package_status_cache = {}
    service._vps_ssh_ok_cache = {}
    service._build_vps_overview_row = lambda hostname, host_state: {"updates": "N/A"}
    service._get_live_vps_package_status = lambda vps, host_state: None
    service._build_remote_pbgui_github_status = lambda host_state: ""
    service._build_remote_pb7_github_status = lambda host_state: ""
    service._host_online = lambda host_state: True
    service._host_telemetry_fresh = lambda host_state: True
    service._host_telemetry_age = lambda host_state: 1.0
    service._host_meta = lambda host_state: {}
    service._credential_capability_metadata = lambda hostname, host_state: {
        "credential_protocol_version": None,
        "credential_active": None,
        "cmc_catalog_generation": None,
        "cmc_materialized_generation": None,
        "cmc_active_key_count": None,
    }
    service._build_remote_server_metrics = lambda hostname, host_state: None
    service._get_vps_systemd_migration_status = lambda vps, host_state, quick=False: {}
    vps = SimpleNamespace(
        hostname="test-vps",
        init_status="successful",
        setup_status="successful",
        update_status="successful",
        user_pw="pw",
        command_text="Update PBGui",
        last_update="",
        last_setup="",
        last_init="",
        remote_pbgui_dir="software/pbgui",
        user="mani",
        is_vps_ssh_open=lambda: True,
        is_vps_in_hosts=lambda: True,
    )

    status = service._build_vps_status(vps, {})

    assert status["credential_active"] is None
    assert status["cmc_active_key_count"] is None


@pytest.mark.parametrize("blocked", [False, True])
def test_master_overview_row_is_online_without_remote_helper(monkeypatch: pytest.MonkeyPatch, blocked: bool) -> None:
    """The local master overview uses monitor-agent facts without subprocess probes."""
    service = object.__new__(VPSManagerService)
    service._get_local_host_meta = lambda: {
        "pbgv": "v2.0", "pbgpy": "3.12", "pbgb": "main", "pbgc": "a" * 40,
        "pb7v": "v7.0", "pb7py": "3.10", "pb7b": "master", "pb7c": "b" * 40,
        "pb8v": "v8.1", "pb8py": "3.12", "pb8b": "HEAD", "pb8c": "c" * 40,
        "pb8installed": True, "pb8ready": True, "pb8blocked": False,
    }
    service._get_local_agent_contract = lambda: ({"reboot_required": False, "available": True, "upgrades": 0}, {})
    service._build_master_pbgui_github_status = lambda branch, commit, **_kwargs: ""
    service._build_master_pb7_github_status = lambda branch, commit: ""
    service._build_pb8_github_status = lambda commit: ""
    monkeypatch.setattr(service_mod, "load_ini", lambda section, parameter: "")
    monkeypatch.setattr(service_mod, "PBGUI_VERSION", "v-current")
    monkeypatch.setattr(service_mod, "_local_no_new_privileges", lambda: blocked)
    monkeypatch.setattr(service_mod.subprocess, "run", lambda *_args, **_kwargs: pytest.fail("master overview ran a subprocess"))

    row = service._build_master_overview_row()

    assert row["online"] is True
    assert row["linux_update_supported"] is not blocked
    assert row["pbgui"] == "v-current /3.12"
    assert row["pb8"].startswith("v8.1")
    assert row["pb7_installed"] is True


def test_pinned_pb7_checkout_is_current_for_master_and_vps_status() -> None:
    """The PBGui PB7 pin is current even when official master has moved to PB8."""
    service = object.__new__(VPSManagerService)
    service._get_pb7_release = lambda: {
        "version": "v7.12.0",
        "origin_version": "v8.0.0",
        "origin_commit": "8" * 40,
        "branches": {"master": [{"full": "8" * 40}]},
    }
    service._host_meta = lambda host_state: host_state

    assert service._build_master_pb7_github_status("unknown", service_mod.PB7_PINNED_COMMIT) == "✅"
    assert service._build_remote_pb7_github_status({
        "pb7b": "unknown",
        "pb7c": service_mod.PB7_PINNED_COMMIT,
        "pb7v": "v7.12.0",
    }) == "✅"
    assert service_mod._pb7_branch_label("unknown", service_mod.PB7_PINNED_COMMIT) == "pinned"


def test_master_pb7_branch_state_reads_live_checkout_after_switch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Current shared host facts override stale release metadata after a branch switch."""
    service = object.__new__(VPSManagerService)
    service._get_pb7_release = lambda: {
        "current_branch": "unknown",
        "current_commit": service_mod.PB7_PINNED_COMMIT,
        "branches": {},
    }
    host_meta = {"pb7b": "unknown", "pb7c": service_mod.PB7_PINNED_COMMIT}
    service._get_local_host_meta = lambda: dict(host_meta)
    monkeypatch.setattr(service_mod, "_configured_pb7dir", lambda: "/tmp/pb7")
    monkeypatch.setattr(service_mod, "list_git_remotes", lambda repo: ["origin"])
    monkeypatch.setattr(service_mod, "get_git_remote_url", lambda repo, name: service_mod.PB7_UPSTREAM_REMOTE_URL)
    monkeypatch.setattr(service_mod, "get_git_branch_remote", lambda repo, branch: "origin")
    monkeypatch.setattr(service_mod, "get_git_branch_remotes", lambda repo, branches: {})

    assert service._build_master_pb7_branch_state()["current_branch"] == "pinned"
    host_meta["pb7b"] = "master"
    state = service._build_master_pb7_branch_state()

    assert state["current_branch"] == "master"
    assert state["current_commit"] == service_mod.PB7_PINNED_COMMIT


def test_run_vps_command_passes_secret_free_inactive_capability() -> None:
    """Update playbooks receive inactive capability without any raw key."""
    captured: dict[str, object] = {}

    def fake_update_vps(vps, debug=False, extra_vars=None, command=None, command_text=None) -> None:
        """Capture the command extra vars instead of running Ansible."""
        del vps, debug, command, command_text
        captured["extra_vars"] = extra_vars or {}

    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(update_vps=fake_update_vps)
    service._require_vps = lambda hostname: SimpleNamespace(
        hostname=hostname,
        user_pw=None,
    )
    service._apply_session_secrets_to_vps = lambda token, vps: None
    service._get_monitor_state = lambda: {"host_meta": {"test-vps": {"credential_protocol_version": 2, "credential_active": False}}}

    service.run_vps_command(
        token="token",
        hostname="test-vps",
        command="vps-update-pbgui",
        command_text="Update PBGui",
    )

    assert captured["extra_vars"]["credential_protocol_version"] == 2
    assert captured["extra_vars"]["credential_active"] is False
    assert "coinmarketcap_api_key" not in captured["extra_vars"]


def test_start_vps_deploy_host_blocks_active_vps_task() -> None:
    """A VPS deploy cannot start a second playbook for the same active host."""
    calls: list[str] = []
    service = object.__new__(VPSManagerService)
    service._host_task_start_locks = {}
    service._host_task_start_locks_lock = threading.Lock()
    service.vpsmanager = SimpleNamespace(update_vps=lambda *args, **kwargs: calls.append("update"))
    service._apply_session_secrets_to_vps = lambda token, vps: None
    service._should_treat_vps_process_as_active = lambda vps: True
    service._vps_playbook_process_exists = lambda vps: False
    service._require_vps = lambda hostname: SimpleNamespace(
        hostname=hostname,
        path=Path("/tmp") / hostname,
        user_pw="pw",
        command="vps-update-pb",
        command_text="Update PBGui and PB7",
    )

    with pytest.raises(ValueError, match="already has an active VPS task"):
        service._start_vps_deploy_host(
            "token",
            hostname="test-vps",
            command="vps-update-pb",
            debug=False,
            extra_vars=None,
        )

    assert calls == []


def test_run_vps_deploy_skips_active_hosts_and_starts_free_hosts() -> None:
    """Overview deploys continue with free hosts and report already-running hosts."""
    service = object.__new__(VPSManagerService)
    service.get_vps_deploy_settings = lambda: {}
    service._vps_deploy_extra_vars = lambda command, settings: {}

    def fake_start(token, *, hostname, command, debug, extra_vars):
        """Start free hosts and reject one active host."""
        del token, debug, extra_vars
        if hostname == "busy-vps":
            raise ValueError("busy-vps already has an active VPS task. Wait for it to finish before starting Update PBGui and PB7.")
        return {
            "command": command,
            "command_text": "Update PBGui and PB7",
            "started_at": "2026-06-11 18:00:00",
            "run_id": f"run-{hostname}",
            "filename": f"{command}--run-{hostname}.log",
            "file_alias": f"VPSAction:{hostname}:{command}--run-{hostname}.log",
        }

    service._start_vps_deploy_host = fake_start

    result = service.run_vps_deploy(
        "token",
        ["busy-vps", "free-vps"],
        command="vps-update-pb",
        mode="parallel",
        record_history=False,
    )

    assert result["count"] == 2
    assert result["started_count"] == 1
    assert result["skipped_hosts"] == [{
        "hostname": "busy-vps",
        "reason": "busy-vps already has an active VPS task. Wait for it to finish before starting Update PBGui and PB7.",
    }]
    assert result["entry"]["host_logs"]["busy-vps"]["status"] == "skipped"
    assert result["entry"]["host_logs"]["free-vps"]["run_id"] == "run-free-vps"


def test_start_vps_deploy_host_passes_remote_role_to_playbook() -> None:
    """Parallel deploys pass host-specific role metadata to remote update playbooks."""

    captured: dict[str, object] = {}
    service = object.__new__(VPSManagerService)
    vps = SimpleNamespace(
        command="",
        command_text="",
        command_run_id="run-123",
        user_pw=None,
        _task_log_path=lambda *_args: Path("vps-update-pbgui--run-123.log"),
    )
    service._host_task_start_lock = lambda _hostname: nullcontext()
    service._deploy_shutdown_requested = lambda: False
    service._require_vps = lambda _hostname: vps
    service._apply_session_secrets_to_vps = lambda *_args: None
    service._raise_if_vps_task_active = lambda *_args: None
    service._get_monitor_state = lambda: {"host_meta": {"remote-master": {"role": "master"}}}
    service._get_host_telemetry = lambda state, hostname: {"meta": state["host_meta"][hostname]}
    service._credential_playbook_vars = lambda _hostname, _state: {"pbgui_role": "master"}
    service.vpsmanager = SimpleNamespace(
        update_vps=lambda _vps, **kwargs: captured.update(kwargs),
    )

    result = service._start_vps_deploy_host(
        "token",
        hostname="remote-master",
        command="vps-update-pbgui",
        debug=False,
        extra_vars={"reboot": False},
    )

    assert captured["extra_vars"] == {"reboot": False, "pbgui_role": "master"}
    assert result["run_id"] == "run-123"


def test_start_vps_deploy_host_updates_all_confirmed_passivbot_installs() -> None:
    """Fresh PB7+PB8 telemetry must override a stale persisted PB7-only profile."""
    captured: dict[str, object] = {}
    service = object.__new__(VPSManagerService)
    vps = SimpleNamespace(
        command="",
        command_text="",
        command_run_id="run-456",
        runtime_profile="pb7",
        user_pw=None,
        _task_log_path=lambda *_args: Path("vps-update-pb7-pb8--run-456.log"),
    )
    host_state = {
        "meta": {
            "role": "slave",
            "pb7v": "v7.12.0",
            "pb7c": "a" * 40,
            "pb7py": "3.12",
            "pb8installed": True,
        }
    }
    service._host_task_start_lock = lambda _hostname: nullcontext()
    service._deploy_shutdown_requested = lambda: False
    service._require_vps = lambda _hostname: vps
    service._apply_session_secrets_to_vps = lambda *_args: None
    service._raise_if_vps_task_active = lambda *_args: None
    service._get_monitor_state = lambda: {}
    service._get_host_telemetry = lambda _state, _hostname: host_state
    service._host_telemetry_fresh = lambda _state: True
    service._credential_playbook_vars = lambda _hostname, _state: {}
    service.vpsmanager = SimpleNamespace(
        update_vps=lambda _vps, **kwargs: captured.update(kwargs),
    )

    result = service._start_vps_deploy_host(
        "token",
        hostname="legacy-combined",
        command="vps-update-runtime",
        debug=False,
        extra_vars=None,
    )

    assert result["command"] == "vps-update-pb7-pb8"
    assert result["command_text"] == "Update PB7 and PB8"
    assert vps.command == "vps-update-pb7-pb8"
    assert captured["extra_vars"] == {
        "pb7_min_free_bytes": 0,
        "pb8_min_free_bytes": 0,
    }


def test_deploy_progress_reads_completed_run_from_canonical_log_root(tmp_path, monkeypatch) -> None:
    """A run-specific transcript remains valid across a start-time second boundary."""
    hostname = "test-vps"
    filename = "vps-update-pbgui--run-123.log"
    log_path = tmp_path / "data" / "logs" / "vps-manager" / "hosts" / hostname / filename
    log_path.parent.mkdir(parents=True)
    log_path.write_text(
        "=== PLAYBOOK RUN START 2026-07-15 20:33:56 ===\n"
        "PLAY RECAP ***************************************************************\n"
        f"{hostname} : ok=11 changed=4 unreachable=0 failed=0 skipped=0 rescued=0 ignored=0\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(service_mod, "PBGDIR", tmp_path)
    service = object.__new__(VPSManagerService)
    service._deploy_progress_cache = {}
    service._deploy_progress_cache_lock = threading.Lock()

    rows = service._build_deploy_progress_rows(
        [{"hostname": hostname, "task_command": "vps-update-pbgui", "task_run_id": "run-123", "task_status": "successful"}],
        [{
            "command": "vps-update-pbgui",
            "command_text": "Update PBGui",
            "started_at": "2026-07-15 20:33:57",
            "hostnames": [hostname],
            "host_logs": {hostname: {
                "started_at": "2026-07-15 20:33:57",
                "run_id": "run-123",
                "filename": filename,
            }},
        }],
    )

    assert rows[0]["task_status"] == "successful"
    assert rows[0]["task_recap"] == {
        "ok": 11,
        "changed": 4,
        "unreachable": 0,
        "failed": 0,
        "skipped": 0,
        "rescued": 0,
        "ignored": 0,
    }


def test_deploy_progress_shows_each_resolved_passivbot_command(tmp_path, monkeypatch) -> None:
    """Logical bulk actions must display the PB7/PB8 playbook actually run per host."""
    hostname = "combined-vps"
    filename = "vps-update-pb7-pb8--run-456.log"
    log_path = tmp_path / "data" / "logs" / "vps-manager" / "hosts" / hostname / filename
    log_path.parent.mkdir(parents=True)
    log_path.write_text(
        "=== PLAYBOOK RUN START 2026-08-26 19:14:00 ===\n"
        "PLAY RECAP ***************************************************************\n"
        f"{hostname} : ok=22 changed=3 unreachable=0 failed=0 skipped=0 rescued=0 ignored=0\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(service_mod, "PBGDIR", tmp_path)
    service = object.__new__(VPSManagerService)
    service._deploy_progress_cache = {}
    service._deploy_progress_cache_lock = threading.Lock()

    rows = service._build_deploy_progress_rows(
        [{
            "hostname": hostname,
            "task_command": "vps-update-pb7-pb8",
            "task_run_id": "run-456",
            "task_status": "successful",
        }],
        [{
            "command": "vps-update-runtime",
            "command_text": "Update Passivbot (PB7/PB8)",
            "started_at": "2026-08-26 19:14:00",
            "hostnames": [hostname],
            "host_logs": {hostname: {
                "command": "vps-update-pb7-pb8",
                "command_text": "Update PB7 and PB8",
                "started_at": "2026-08-26 19:14:00",
                "run_id": "run-456",
                "filename": filename,
            }},
        }],
    )

    assert rows[0]["task_command"] == "vps-update-pb7-pb8"
    assert rows[0]["task_command_text"] == "Update PB7 and PB8"
    assert rows[0]["task_status"] == "successful"


def test_validate_and_stage_vps_deploy_host_skips_active_host() -> None:
    """Password deploy flow returns skipped for active hosts instead of failing the batch."""
    updates: list[dict[str, dict[str, object]]] = []
    service = object.__new__(VPSManagerService)
    service._deploy_sessions = {}
    service._deploy_sessions_lock = threading.Lock()
    service._validate_vps_user_password = lambda hostname, password, **kwargs: None
    service._store_session_secrets = lambda token, hostname, values: None
    service.get_vps_deploy_settings = lambda: {}
    service._vps_deploy_extra_vars = lambda command, settings: {}
    service._record_vps_deploy = lambda **kwargs: {
        "id": "entry-1",
        "command": kwargs["command"],
        "command_text": "Update Linux",
        "mode": kwargs["mode"],
        "hostnames": list(kwargs["hostnames"]),
        "host_logs": dict(kwargs["host_logs"]),
    }

    def fake_update(entry_id, *, host_logs=None):
        """Capture host-log updates."""
        updates.append(dict(host_logs or {}))
        return {
            "id": entry_id,
            "command": "vps-update",
            "command_text": "Update Linux",
            "mode": "parallel",
            "hostnames": ["busy-vps"],
            "host_logs": dict(host_logs or {}),
        }

    service._update_vps_deploy_entry = fake_update
    service._start_vps_deploy_host = lambda *args, **kwargs: (_ for _ in ()).throw(
        ValueError("busy-vps already has an active VPS task. Wait for it to finish before starting Update Linux.")
    )

    result = service.validate_and_stage_vps_deploy_host(
        "token",
        hostnames=["busy-vps"],
        hostname="busy-vps",
        password="pw",
        command="vps-update",
        mode="parallel",
    )

    assert result["started"] is False
    assert result["skipped"] is True
    assert result["hostname"] == "busy-vps"
    assert updates[0]["busy-vps"]["status"] == "skipped"


def test_sync_vps_config_scrubs_retired_pending_secret_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retired pending secret state is deleted without being loaded."""
    monkeypatch.setattr(service_mod, "PBGDIR", str(tmp_path))
    service = object.__new__(VPSManagerService)
    service._host_telemetry_fresh = lambda state: False
    vps = SimpleNamespace(hostname="test-vps")
    pending = tmp_path / "data" / "vpsmanager" / "hosts" / "test-vps" / "optional_config_pending.json"
    pending.parent.mkdir(parents=True)
    pending.write_text('{"coinmarketcap_api_key":"legacy-secret"}', encoding="utf-8")

    service._sync_vps_config_from_host_meta(vps, {})

    assert not pending.exists()


def test_sync_vps_config_from_host_meta_persists_remote_firewall_values() -> None:
    """Fresh VPS metadata updates locally saved firewall settings on other masters."""
    saves: list[tuple[bool, int, str]] = []
    service = object.__new__(VPSManagerService)
    service._host_telemetry_fresh = lambda state: True
    vps = SimpleNamespace(
        hostname="test-vps",
        firewall=False,
        firewall_ssh_port=22,
        firewall_ssh_ips="",
        save=lambda: saves.append((vps.firewall, vps.firewall_ssh_port, vps.firewall_ssh_ips)),
    )
    host_state = {
        "connection": {"status": "connected"},
        "stream": {"last_update": 1_700_000_000},
        "meta": {
            "firewall_settings_present": True,
            "firewall": True,
            "firewall_ssh_port": "2222",
            "firewall_ssh_ips": "198.51.100.1,203.0.113.7",
        },
    }

    service._sync_vps_config_from_host_meta(vps, host_state)

    assert vps.firewall is True
    assert vps.firewall_ssh_port == 2222
    assert vps.firewall_ssh_ips == "198.51.100.1,203.0.113.7"
    assert saves == [(True, 2222, "198.51.100.1,203.0.113.7")]


def test_sync_vps_config_from_host_meta_ignores_missing_firewall_section() -> None:
    """Old VPS metadata without [firewall] does not overwrite saved firewall settings."""
    saves: list[tuple[bool, int, str]] = []
    service = object.__new__(VPSManagerService)
    service._host_telemetry_fresh = lambda state: True
    vps = SimpleNamespace(
        hostname="test-vps",
        firewall=True,
        firewall_ssh_port=2222,
        firewall_ssh_ips="198.51.100.1",
        save=lambda: saves.append((vps.firewall, vps.firewall_ssh_port, vps.firewall_ssh_ips)),
    )
    host_state = {
        "connection": {"status": "connected"},
        "stream": {"last_update": 1_700_000_000},
        "meta": {
            "firewall_settings_present": False,
            "firewall": False,
            "firewall_ssh_port": "22",
            "firewall_ssh_ips": "",
        },
    }

    service._sync_vps_config_from_host_meta(vps, host_state)

    assert vps.firewall is True
    assert vps.firewall_ssh_port == 2222
    assert vps.firewall_ssh_ips == "198.51.100.1"
    assert saves == []


def test_run_vps_command_uses_fresh_remote_capability_values() -> None:
    """A second master's update command uses monitor-reported capability values."""
    captured: dict[str, object] = {}

    def fake_update_vps(vps, debug=False, extra_vars=None, command=None, command_text=None) -> None:
        """Capture the updated VPS object instead of running Ansible."""
        del vps, debug, command, command_text
        captured["extra_vars"] = extra_vars

    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(update_vps=fake_update_vps)
    vps = SimpleNamespace(
        hostname="test-vps",
        user_pw=None,
        save=lambda: None,
    )
    service._require_vps = lambda hostname: vps
    service._apply_session_secrets_to_vps = lambda token, vps: None
    service._get_monitor_state = lambda: {
        "connections": {"connections": {"test-vps": {"status": "connected"}}},
        "streams": {"test-vps": {"last_update": 1_700_000_000}},
        "host_meta": {
            "test-vps": {
                "credential_protocol_version": 2,
                "credential_active": True,
                "cmc_catalog_generation": 4,
                "cmc_materialized_generation": 4,
                "cmc_active_key_count": 2,
            }
        },
    }
    service._host_telemetry_fresh = lambda state: True

    service.run_vps_command(
        token="token",
        hostname="test-vps",
        command="vps-update-pbgui",
        command_text="Update PBGui",
    )

    assert captured["extra_vars"]["credential_active"] is True
    assert captured["extra_vars"]["cmc_active_key_count"] == 2


def test_run_vps_command_uses_master_playbook_for_remote_master_updates() -> None:
    """Remote master updates use master playbooks, not VPS playbooks."""
    captured: dict[str, object] = {}

    def fake_update_vps(vps, debug=False, extra_vars=None, command=None, command_text=None) -> None:
        """Capture extra vars instead of running Ansible."""
        captured["command"] = command
        vps.command = command
        vps.command_text = command_text
        del debug
        captured["extra_vars"] = extra_vars

    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(update_vps=fake_update_vps)
    vps = SimpleNamespace(
        hostname="manibot02",
        user="mani",
        remote_pbgui_dir="",
        user_pw=None,
        command_run_id="run-123",
        save=lambda: None,
    )
    vps._task_log_path = lambda command, fallback: Path(f"{command}--{vps.command_run_id}.log")
    service._require_vps = lambda hostname: vps
    service._apply_session_secrets_to_vps = lambda token, vps: None
    service._get_monitor_state = lambda: {
        "connections": {"connections": {"manibot02": {"status": "connected"}}},
        "streams": {"manibot02": {"last_update": 1_700_000_000}},
        "host_meta": {"manibot02": {"role": "master", "credential_protocol_version": 2, "credential_active": False}},
    }
    service._host_telemetry_fresh = lambda state: True

    result = service.run_vps_command(token="token", hostname="manibot02", command="vps-update-pbgui", command_text="Update PBGui")

    assert captured["command"] == "master-update-pbgui"
    assert result == {
        "hostname": "manibot02",
        "command": "master-update-pbgui",
        "run_id": "run-123",
        "filename": "master-update-pbgui--run-123.log",
        "file_alias": "VPSAction:manibot02:master-update-pbgui--run-123.log",
    }
    assert captured["extra_vars"] == {
        "target_hosts": "manibot02",
        "pbgdir": "/home/mani/software/pbgui",
        "pbgui_python": "/home/mani/software/venv_pbgui/bin/python",
        "pb7dir": "/home/mani/software/pb7",
        "pb7venv": "/home/mani/software/venv_pb7",
        "credential_protocol_version": 2,
        "credential_active": False,
        "cmc_catalog_generation": None,
        "cmc_materialized_generation": None,
        "cmc_active_key_count": None,
        "pbgui_role": "master",
    }


def test_vps_action_log_resolves_remote_master_task_logs(tmp_path, monkeypatch) -> None:
    """VPS task log aliases can point at remote-master master-update logs."""
    monkeypatch.setattr(async_logs, "_project_root", lambda: tmp_path)
    resolved = async_logs.resolve_local_log_path("VPSAction:manibot02:master-update-pbgui")

    assert resolved is not None
    assert resolved.as_posix().endswith("data/logs/vps-manager/hosts/manibot02/master-update-pbgui.log")


def test_vps_action_log_falls_back_to_known_legacy_location(tmp_path, monkeypatch) -> None:
    """A known legacy VPS transcript remains readable when canonical is absent."""
    legacy = tmp_path / "data" / "vpsmanager" / "hosts" / "host-a" / "vps-update.log"
    legacy.parent.mkdir(parents=True)
    legacy.write_text("legacy", encoding="utf-8")
    monkeypatch.setattr(async_logs, "_project_root", lambda: tmp_path)

    assert async_logs.resolve_local_log_path("VPSAction:host-a:vps-update") == legacy


def test_pbcoindata_expectation_is_unknown_without_capability() -> None:
    """Missing capability metadata cannot fabricate PBCoinData readiness."""

    monitor = object.__new__(VPSMonitor)
    monitor.store = SimpleNamespace(host_meta={"manibot90": {"optional_services": {"PBCoinData": False}}})
    monitor._local_optional_service_expected = lambda hostname, service_name: True

    assert monitor._optional_service_expected("manibot90", "PBCoinData") is None


def test_optional_pbrun_remote_unconfigured_prevents_restart() -> None:
    """Remote PBRun=false prevents auto-restarting PBRun on hosts without local bots."""

    monitor = object.__new__(VPSMonitor)
    monitor.store = SimpleNamespace(host_meta={"manibot01": {"optional_services": {"PBRun": False}}})
    monitor._local_optional_service_expected = lambda hostname, service_name: None

    assert monitor._optional_service_expected("manibot01", "PBRun") is False
    assert monitor._disabled_service_check("PBRun")["reason"] == "No local V7 run configs are enabled for this host"


def test_optional_pbdata_remote_unconfigured_prevents_restart() -> None:
    """Remote PBData=false prevents auto-restarting PBData when no users need it."""

    monitor = object.__new__(VPSMonitor)
    monitor.store = SimpleNamespace(host_meta={"manibot01": {"optional_services": {"PBData": False}}})
    monitor._local_optional_service_expected = lambda hostname, service_name: None

    assert monitor._optional_service_expected("manibot01", "PBData") is False
    assert monitor._disabled_service_check("PBData")["reason"] == "No PBData fetch_users or trades_users are configured"


def test_auto_heal_skips_disabled_optional_service() -> None:
    """Auto-heal does not restart services that are explicitly not expected."""

    monitor = object.__new__(VPSMonitor)
    monitor._auto_restart = True
    restarted: list[str] = []

    async def fake_restart(hostname: str, service_name: str) -> bool:
        restarted.append(f"{hostname}:{service_name}")
        return True

    async def fake_read_agent_json(hostname: str, filename: str, **kwargs) -> dict:
        del hostname, filename, kwargs
        return {"services": {
            "PBCluster": {"status": monitor_mod.ServiceStatus.RUNNING.value, "pid": 1, "error": None, "was_restarted": False},
            "PBRun": {"status": monitor_mod.ServiceStatus.STOPPED.value, "pid": None, "error": "down", "was_restarted": False},
            "PBData": {"status": monitor_mod.ServiceStatus.RUNNING.value, "pid": 2, "error": None, "was_restarted": False},
            "PBCoinData": {"status": monitor_mod.ServiceStatus.RUNNING.value, "pid": 3, "error": None, "was_restarted": False},
        }}

    monitor._read_monitor_agent_json = fake_read_agent_json
    monitor._optional_service_expected = lambda hostname, service_name: service_name != "PBRun"
    monitor._restart_service = fake_restart

    result = asyncio.run(monitor._check_and_heal_services(["manibot01"]))

    assert restarted == []
    assert result["manibot01"]["PBRun"]["status"] == monitor_mod.ServiceStatus.DISABLED.value


def test_auto_heal_does_not_restart_remote_services() -> None:
    """Remote service checks alert without restarting services owned by another host."""

    monitor = object.__new__(VPSMonitor)
    monitor._auto_restart = True
    restarted: list[str] = []

    async def fake_restart(hostname: str, service_name: str) -> bool:
        restarted.append(f"{hostname}:{service_name}")
        return True

    async def fake_read_agent_json(hostname: str, filename: str, **kwargs) -> dict:
        del hostname, filename, kwargs
        return {"services": {
            "PBCluster": {"status": monitor_mod.ServiceStatus.RUNNING.value, "pid": 1, "error": None, "was_restarted": False},
            "PBRun": {"status": monitor_mod.ServiceStatus.RUNNING.value, "pid": 2, "error": None, "was_restarted": False},
            "PBData": {"status": monitor_mod.ServiceStatus.STOPPED.value, "pid": None, "error": "down", "was_restarted": False},
            "PBCoinData": {"status": monitor_mod.ServiceStatus.RUNNING.value, "pid": 3, "error": None, "was_restarted": False},
        }}

    monitor._local_master_hostname = lambda: "local-master"
    monitor._read_monitor_agent_json = fake_read_agent_json
    monitor._optional_service_expected = lambda hostname, service_name: True
    monitor._restart_service = fake_restart

    result = asyncio.run(monitor._check_and_heal_services(["manibot02"]))

    assert restarted == []
    assert result["manibot02"]["PBData"]["status"] == monitor_mod.ServiceStatus.STOPPED.value
    assert result["manibot02"]["PBData"]["was_restarted"] is False


def test_host_meta_cache_miss_retains_last_known_without_direct_probe() -> None:
    """A missing agent cache retains metadata and never runs a direct collector."""

    class FakeStore:
        """Minimal monitor store for host metadata collection."""

        def __init__(self) -> None:
            """Initialize captured metadata."""

            self.host_meta = {"manibot01": {"pbgv": "v1.90.7", "source": "monitor-agent"}}
            self.streams = {}
            self.changed = SimpleNamespace(set=lambda: None)

        def update_host_meta(self, hostname: str, data: dict) -> None:
            """Capture host metadata updates."""

            self.host_meta.setdefault(hostname, {}).update(data)

        def update_stream_info(self, hostname: str, info: dict) -> None:
            """Capture monitor-agent diagnostics."""

            self.streams.setdefault(hostname, {}).update(info)

    class FakePool:
        """Return one missing monitor-agent cache result."""

        def __init__(self) -> None:
            """Initialize executed command capture."""

            self.commands = []

        def get_remote_pbgui_dir(self, hostname: str) -> str:
            """Return the configured remote PBGui checkout."""

            del hostname
            return "software/pbgui"

        async def run(self, hostname: str, command: str, timeout: float = 0, check: bool = True):
            """Simulate a missing host-meta cache file."""

            del hostname, timeout, check
            self.commands.append(command)
            return SimpleNamespace(exit_status=1, stdout="", stderr="missing")

    monitor = object.__new__(VPSMonitor)
    monitor.pool = FakePool()
    monitor.store = FakeStore()
    monitor._last_host_meta_collect = {"manibot01": 123.0}

    result = asyncio.run(monitor._read_monitor_agent_json(
        "manibot01",
        "host_meta.json",
        stale_after=30.0,
    ))

    assert result is None
    assert monitor.store.host_meta["manibot01"] == {"pbgv": "v1.90.7", "source": "monitor-agent"}
    assert monitor._last_host_meta_collect == {"manibot01": 123.0}
    assert len(monitor.pool.commands) == 1
    assert monitor.pool.commands[0].startswith("cat ")
    assert "data/monitor_agent/host_meta.json" in monitor.pool.commands[0]
    assert "python" not in monitor.pool.commands[0]
    health = monitor.store.streams["manibot01"]["monitor_agent"]["files"]["host_meta.json"]
    assert health["state"] == "missing"
    assert "missing" in health["error"]


def test_host_meta_skips_duplicate_collection_for_same_host() -> None:
    """Concurrent refresh requests do not launch another remote collector."""

    class FailPool:
        """Fail if a duplicate collection reaches SSH."""

        async def run(self, *_args, **_kwargs):
            """Reject unexpected SSH work."""

            pytest.fail("duplicate host metadata collection must not reach SSH")

    monitor = object.__new__(VPSMonitor)
    monitor.pool = FailPool()
    monitor._last_host_meta_collect = {}
    monitor._last_package_status_collect = {}
    monitor._host_meta_collecting = {"manibot01"}

    asyncio.run(monitor._collect_host_meta("manibot01", force=True))

    assert monitor._host_meta_collecting == {"manibot01"}


def test_vps_manager_unknown_context_host_resets_to_overview() -> None:
    """A stale URL hash for a deleted VPS does not raise through the websocket push path."""

    class FakeService:
        """Service double raising the same error as a deleted VPS detail lookup."""

        def build_vps_detail(self, token: str, hostname: str, quick: bool = False) -> dict:
            """Raise for the deleted host."""

            del token, quick
            raise ValueError(f"Unknown VPS: {hostname}")

    context = {"view": "vps", "hostname": "manibot93", "token": "token"}

    assert vps_manager_api._build_quick_detail_for_context(FakeService(), context) is None
    assert context["view"] == "overview"
    assert context["hostname"] == ""


def test_pbcluster_expected_only_for_sync_enabled_nodes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """PBCluster service alerts are tied to explicit Cluster Sync membership."""
    cluster_dir = tmp_path / "data" / "cluster"
    cluster_dir.mkdir(parents=True)
    (cluster_dir / "cluster_nodes.json").write_text(json.dumps({
        "nodes": {
            "node-a": {"hostname": "manibot90", "pbname": "manibot90", "enabled": True, "sync_enabled": True},
            "node-b": {"hostname": "manibot01", "pbname": "manibot01", "enabled": True, "sync_enabled": False},
        }
    }), encoding="utf-8")
    monkeypatch.setattr(monitor_mod, "PBGDIR", str(tmp_path))
    monitor = object.__new__(VPSMonitor)

    assert monitor._optional_service_expected("manibot90", "PBCluster") is True
    assert monitor._optional_service_expected("manibot01", "PBCluster") is False
    assert monitor._optional_service_expected("unknown-host", "PBCluster") is False
    assert monitor._disabled_service_check("PBCluster")["reason"] == "Cluster Sync is not enabled for this node"


def test_pbcluster_sync_off_alerts_clear_without_recovery_telegram(monkeypatch: pytest.MonkeyPatch) -> None:
    """False PBCluster alerts from Sync Off nodes clear silently instead of spamming recoveries."""
    monitor = object.__new__(VPSMonitor)
    monitor._alerts = {
        "service:manibot01:PBCluster": monitor_mod.AlertRecord(
            id="service:manibot01:PBCluster",
            kind=monitor_mod.ALERT_KIND_SERVICE,
            host="manibot01",
            name="PBCluster",
            severity="error",
            summary="PBCluster is down on manibot01",
            details="PBCluster is down on manibot01.",
            active=True,
        )
    }
    monitor.pool = SimpleNamespace(get_status_summary=lambda: {"connections": {}})
    monitor.store = SimpleNamespace(
        system={},
        instances={},
        services={},
        streams={},
        changed=SimpleNamespace(set=lambda: None),
    )
    monitor._load_alert_routes = lambda: None
    monitor._prune_alert_history = lambda now=None: False
    monitor._save_alert_state = lambda: None
    monitor._optional_service_expected = lambda host, service: False if service == "PBCluster" else True
    recoveries: list[str] = []

    async def fake_recovery(alert) -> None:
        recoveries.append(alert.name)

    monkeypatch.setattr(monitor, "_emit_recovery_event", fake_recovery)

    asyncio.run(monitor._sync_live_alerts())

    assert monitor._alerts["service:manibot01:PBCluster"].active is False
    assert recoveries == []


def test_acknowledged_active_alert_does_not_realert_on_deterioration(monkeypatch: pytest.MonkeyPatch) -> None:
    """Severity and detail changes within one active episode preserve acknowledgement."""
    monitor = object.__new__(VPSMonitor)
    alert_id = "system:manibot01:system"
    monitor._alerts = {
        alert_id: monitor_mod.AlertRecord(
            id=alert_id,
            kind=monitor_mod.ALERT_KIND_SYSTEM,
            host="manibot01",
            name="system",
            severity="warning",
            summary="System warning",
            details="memory warning",
            active=True,
            acknowledged=True,
            first_seen_ts=1.0,
            last_seen_ts=1.0,
        )
    }
    monitor.pool = SimpleNamespace(get_status_summary=lambda: {"connections": {}})
    monitor.store = SimpleNamespace(
        system={},
        instances={},
        services={},
        streams={},
        changed=threading.Event(),
    )
    monitor._load_alert_routes = lambda: None
    monitor._prune_alert_history = lambda now=None: False
    monitor._save_alert_state = lambda: None
    monitor._update_cpu_threshold_state = lambda config: None
    monitor._monitor_config = object()
    monitor._alert_gui_routes = {monitor_mod.ALERT_KIND_SYSTEM: True}
    monkeypatch.setattr(
        monitor_mod,
        "collect_live_alerts",
        lambda *_args, **_kwargs: [{
            "id": alert_id,
            "kind": monitor_mod.ALERT_KIND_SYSTEM,
            "host": "manibot01",
            "name": "system",
            "severity": "error",
            "summary": "System error",
            "details": "memory and swap error",
            "triggered_thresholds": ["memory", "swap"],
        }],
    )
    emitted: list[str] = []

    async def fake_problem(alert) -> None:
        emitted.append(alert.id)

    monitor._emit_problem_event = fake_problem

    asyncio.run(monitor._sync_live_alerts())

    assert monitor._alerts[alert_id].severity == "error"
    assert monitor._alerts[alert_id].acknowledged is True
    assert monitor._alerts[alert_id].episode == 1
    assert emitted == []


def test_pbcluster_check_requires_systemd_unit() -> None:
    """PBCluster is not considered healthy from a legacy PID fallback."""
    commands: list[str] = []

    class FakePool:
        """Return a missing systemd unit and fail if legacy fallback is used."""

        async def run(self, hostname: str, command: str, timeout: int = 0):
            """Capture commands and report the PBCluster unit as missing."""
            del hostname, timeout
            commands.append(command)
            return SimpleNamespace(exit_status=0, stdout="LoadState=not-found\n", stderr="")

        def get_remote_pbgui_dirs(self, hostname: str) -> list[str]:
            """Legacy PID fallback must not be used for PBCluster."""
            del hostname
            raise AssertionError("PBCluster used legacy PID fallback")

    monitor = object.__new__(VPSMonitor)
    monitor.pool = FakePool()
    monitor._optional_service_expected = lambda hostname, service: True

    result = asyncio.run(monitor._check_service("manibot90", monitor_mod.MONITORED_SERVICES["PBCluster"]))

    assert result["status"] == monitor_mod.ServiceStatus.STOPPED.value
    assert result["manager"] == "systemd"
    assert "systemd user unit" in result["error"]
    assert not any("data/pid/pbcluster.pid" in command for command in commands)


def test_monitor_agent_service_requires_systemd_unit() -> None:
    """PBMonitorAgent is exposed as a systemd-only monitored service."""
    commands: list[str] = []

    class FakePool:
        """Return a missing systemd unit and fail if PID fallback is used."""

        async def run(self, hostname: str, command: str, timeout: int = 0):
            """Capture commands and report the monitor-agent unit as missing."""
            del hostname, timeout
            commands.append(command)
            return SimpleNamespace(exit_status=0, stdout="LoadState=not-found\n", stderr="")

        def get_remote_pbgui_dirs(self, hostname: str) -> list[str]:
            """Legacy PID fallback must not be used for PBMonitorAgent."""
            del hostname
            raise AssertionError("PBMonitorAgent used legacy PID fallback")

    monitor = object.__new__(VPSMonitor)
    monitor.pool = FakePool()
    monitor._optional_service_expected = lambda hostname, service: True

    result = asyncio.run(monitor._check_service("manibot90", monitor_mod.MONITORED_SERVICES["PBMonitorAgent"]))

    assert monitor_mod.MONITORED_SERVICE_SYSTEMD_UNITS["PBMonitorAgent"] == "pbgui-monitor-agent.service"
    assert result["status"] == monitor_mod.ServiceStatus.STOPPED.value
    assert result["manager"] == "systemd"
    assert result["unit"] == "pbgui-monitor-agent.service"
    assert "systemd user unit" in result["error"]
    assert not any("data/pid/pbmonitoragent.pid" in command for command in commands)


def test_monitor_agent_prefers_live_legacy_process_over_inactive_systemd(monkeypatch: pytest.MonkeyPatch) -> None:
    """A live legacy PBData process must not be reported down because its unit is inactive."""

    monkeypatch.setattr(
        monitor_agent,
        "_systemd_service_status",
        lambda unit: {
            "status": "stopped",
            "pid": None,
            "error": "systemd inactive",
            "was_restarted": False,
            "manager": "systemd",
            "unit": unit,
        },
    )
    monkeypatch.setattr(
        monitor_agent,
        "_pid_file_service_status",
        lambda pid_file, process_match: {
            "status": "running",
            "pid": 123,
            "error": None,
            "was_restarted": False,
        },
    )

    status = monitor_agent._service_status("pbgui-pbdata.service", "data/pid/pbdata.pid", "pbdata.py")

    assert status["status"] == "running"
    assert status["pid"] == 123
    assert status["manager"] == "legacy"
    assert status["unit"] == "pbgui-pbdata.service"


def test_monitor_agent_locally_restarts_expected_service(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """PBMonitorAgent heals expected local app services and disables unconfigured ones."""

    (tmp_path / "pbgui.ini").write_text(
        "[main]\npbname=local-node\n[pbdata]\nfetch_users=['user1']\n[vps_monitor]\nauto_restart=true\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(monitor_agent, "PBGDIR", tmp_path)
    monkeypatch.setattr(monitor_agent, "DATA_DIR", tmp_path / "data" / "monitor_agent")

    def fake_status(unit: str, pid_file: str, process_match: str) -> dict:
        del pid_file, process_match
        if unit == "pbgui-monitor-agent.service":
            return {"status": "running", "pid": 10, "error": None, "was_restarted": False, "manager": "systemd", "unit": unit}
        return {"status": "stopped", "pid": None, "error": "down", "was_restarted": False, "manager": "systemd", "unit": unit}

    restarted: list[str] = []

    def fake_restart(service_name: str, unit: str) -> tuple[bool, str]:
        restarted.append(f"{service_name}:{unit}")
        return True, ""

    monkeypatch.setattr(monitor_agent, "_service_status", fake_status)
    monkeypatch.setattr(monitor_agent, "_restart_systemd_service", fake_restart)

    monitor_agent._run_service_status()

    payload = json.loads((tmp_path / "data" / "monitor_agent" / "service_status.json").read_text(encoding="utf-8"))
    services = payload["services"]

    assert restarted == ["PBData:pbgui-pbdata.service"]
    assert services["PBData"]["status"] == "restarting"
    assert services["PBData"]["was_restarted"] is True
    assert services["PBRun"]["status"] == "disabled"
    assert services["PBCoinData"]["status"] == "disabled"
    assert services["PBCoinData"]["expected"] is False
    assert services["PBMonitorAgent"]["status"] == "running"


def test_monitor_agent_first_local_restart_is_immediate(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first detected local service failure is not delayed by cooldown."""

    monkeypatch.setattr(monitor_agent, "_SERVICE_RESTART_HISTORY", {})

    allowed, reason = monitor_agent._restart_allowed("PBData", now=1000.0)

    assert allowed is True
    assert reason == ""


def test_pbcluster_restart_does_not_use_legacy_starter_fallback() -> None:
    """PBCluster auto-restart does not create orphan starter.py processes."""
    commands: list[str] = []

    class FakePool:
        """Return systemd-unit-missing for restart attempts."""

        async def run(self, hostname: str, command: str, timeout: int = 0):
            """Capture commands and simulate a missing unit from the systemd probe."""
            del hostname, timeout
            commands.append(command)
            return SimpleNamespace(exit_status=3, stdout="", stderr="")

        def get_remote_pbgui_dirs(self, hostname: str) -> list[str]:
            """Legacy starter fallback must not be used for PBCluster."""
            del hostname
            return ["/home/mani/software/pbgui"]

    monitor = object.__new__(VPSMonitor)
    monitor.pool = FakePool()
    monitor._optional_service_expected = lambda hostname, service: True
    monitor._can_restart = lambda hostname, service: True

    restarted = asyncio.run(monitor._restart_service("manibot90", "PBCluster"))

    assert restarted is False
    assert not any("starter.py" in command for command in commands)


def test_save_vps_config_ignores_retired_raw_cmc_form_field(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A legacy raw CMC form field is ignored and never starts a remote apply."""
    monkeypatch.setattr(service_mod, "PBGDIR", str(tmp_path))
    service = object.__new__(VPSManagerService)
    service._store_session_secrets = lambda token, hostname, form: None
    service._session_secret_value = lambda token, hostname, field: ""
    service._build_vps_config = lambda token, vps: {"swap": vps.swap}
    vps = SimpleNamespace(
        hostname="test-vps",
        path=tmp_path,
        user="mani",
        user_pw=None,
        swap="2G",
        remote_pbgui_dir="/home/mani/software/pbgui",
        firewall=True,
        firewall_ssh_port=22,
        firewall_ssh_ips="",
        command_run_id="",
        save=lambda: None,
        _task_log_path=lambda command, fallback: tmp_path / f"{command}.log",
    )
    service._require_vps = lambda hostname: vps

    result = service.save_vps_config(
        "token",
        "test-vps",
        {
            "swap": "2G",
            "coinmarketcap_api_key": "",
            "install_dir": "/home/mani/software",
            "firewall": True,
            "firewall_ssh_port": 22,
            "firewall_ssh_ips": "",
        },
    )

    assert result["remote_apply"]["started"] is False
    assert result["firewall_changed"] is False
    assert result["swap_changed"] is False
    assert result["config"] == {"swap": "2G"}


def test_save_vps_config_starts_remote_firewall_apply_without_optional_pending(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Saving changed firewall settings starts targeted apply without optional pending state."""
    monkeypatch.setattr(service_mod, "PBGDIR", str(tmp_path))
    captured: dict[str, object] = {}

    def fake_update_vps(vps, debug=False, extra_vars=None, command=None, command_text=None) -> None:
        """Capture the targeted firewall apply instead of running Ansible."""
        del debug
        assert service._host_task_start_lock(vps.hostname).locked()
        vps.command = command
        vps.command_text = command_text
        captured["command"] = vps.command
        captured["command_text"] = vps.command_text
        captured["extra_vars"] = extra_vars or {}
        vps.command_run_id = "run-firewall"

    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(update_vps=fake_update_vps)
    service._store_session_secrets = lambda token, hostname, form: None
    service._session_secret_value = lambda token, hostname, field: "fresh-password"
    service._apply_session_secrets_to_vps = lambda token, vps: setattr(vps, "user_pw", "fresh-password")
    service._get_monitor_state = lambda: {}
    service._credential_playbook_vars = lambda hostname, host_state: {"credential_active": True}
    service._build_vps_config = lambda token, vps: {
        "firewall": vps.firewall,
        "firewall_ssh_ips": vps.firewall_ssh_ips,
    }
    vps = SimpleNamespace(
        hostname="test-vps",
        path=tmp_path,
        user="mani",
        user_pw=None,
        swap="2G",
        remote_pbgui_dir="/home/mani/software/pbgui",
        firewall=False,
        firewall_ssh_port=22,
        firewall_ssh_ips="",
        command_run_id="",
        save=lambda: None,
        _task_log_path=lambda command, fallback: tmp_path / f"{command}.log",
    )
    service._require_vps = lambda hostname: vps

    result = service.save_vps_config(
        "token",
        "test-vps",
        {
            "swap": "2G",
            "install_dir": "/home/mani/software",
            "firewall": True,
            "firewall_ssh_port": 22,
            "firewall_ssh_ips": "198.51.100.1",
        },
        apply_remote=True,
    )

    assert captured["command"] == "vps-apply-config"
    assert captured["command_text"] == "Apply VPS Config"
    assert captured["extra_vars"] == {"apply_firewall": True, "apply_swap": False, "credential_active": True}
    assert result["firewall_changed"] is True
    assert result["remote_apply"]["started"] is True
    assert result["remote_apply"]["run_id"] == "run-firewall"
    assert result["config"]["firewall"] is True
    assert result["config"]["firewall_ssh_ips"] == "198.51.100.1"


def test_save_vps_config_starts_remote_swap_apply(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Saving a changed swap size starts targeted apply through Save VPS."""
    monkeypatch.setattr(service_mod, "PBGDIR", str(tmp_path))
    captured: dict[str, object] = {}

    def fake_update_vps(vps, debug=False, extra_vars=None, command=None, command_text=None) -> None:
        """Capture the targeted swap apply instead of running Ansible."""
        del debug
        assert service._host_task_start_lock(vps.hostname).locked()
        vps.command = command
        vps.command_text = command_text
        captured["command"] = vps.command
        captured["command_text"] = vps.command_text
        captured["extra_vars"] = extra_vars or {}
        vps.command_run_id = "run-swap"

    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(update_vps=fake_update_vps)
    service._store_session_secrets = lambda token, hostname, form: None
    service._session_secret_value = lambda token, hostname, field: "fresh-password"
    service._apply_session_secrets_to_vps = lambda token, vps: setattr(vps, "user_pw", "fresh-password")
    service._get_monitor_state = lambda: {}
    service._credential_playbook_vars = lambda hostname, host_state: {"credential_active": True}
    service._build_vps_config = lambda token, vps: {"swap": vps.swap}
    vps = SimpleNamespace(
        hostname="test-vps",
        path=tmp_path,
        user="mani",
        user_pw=None,
        swap="2G",
        remote_pbgui_dir="/home/mani/software/pbgui",
        firewall=True,
        firewall_ssh_port=22,
        firewall_ssh_ips="",
        command_run_id="",
        save=lambda: None,
        _task_log_path=lambda command, fallback: tmp_path / f"{command}.log",
    )
    service._require_vps = lambda hostname: vps

    result = service.save_vps_config(
        "token",
        "test-vps",
        {
            "swap": "4G",
            "install_dir": "/home/mani/software",
            "firewall": True,
            "firewall_ssh_port": 22,
            "firewall_ssh_ips": "",
        },
        apply_remote=True,
    )

    assert captured["command"] == "vps-apply-config"
    assert captured["command_text"] == "Apply VPS Config"
    assert captured["extra_vars"] == {"apply_firewall": False, "apply_swap": True, "credential_active": True}
    assert result["firewall_changed"] is False
    assert result["swap_changed"] is True
    assert result["remote_apply"]["started"] is True
    assert result["remote_apply"]["run_id"] == "run-swap"
    assert result["config"]["swap"] == "4G"


def test_read_vps_settings_uses_form_user_password() -> None:
    """Read VPS settings accepts a freshly entered form password."""
    saves: list[tuple[bool, str]] = []
    progress: list[tuple[str, str, str]] = []
    service = object.__new__(VPSManagerService)
    service._session_secrets = {}
    vps = SimpleNamespace(
        hostname="test-vps",
        user_pw=None,
        swap="0",
        can_login_ssh=lambda: vps.user_pw == "fresh-password",
        fetch_vps_info=lambda: {"swap": "2G"},
        fetch_ufw_settings=lambda: (True, "82.165.176.129"),
        write_vps_firewall_info=lambda: True,
        save=lambda: saves.append((vps.firewall, vps.firewall_ssh_ips)),
    )
    service._require_vps = lambda hostname: vps
    service._clear_vps_optional_config_pending = lambda vps: None
    service._build_vps_config = lambda token, vps: {
        "swap": vps.swap,
        "firewall": vps.firewall,
        "firewall_ssh_ips": vps.firewall_ssh_ips,
    }

    result = service.read_vps_settings(
        "token",
        "test-vps",
        {"user_pw": "fresh-password"},
        lambda step, label, status: progress.append((step, label, status)),
    )

    assert vps.user_pw == "fresh-password"
    assert service._session_secret_value("token", "test-vps", "user_pw") == "fresh-password"
    assert "coinmarketcap_api_key" not in result
    assert result["swap"] == "2G"
    assert result["firewall"] is True
    assert result["firewall_ssh_ips"] == "82.165.176.129"
    assert saves == [(True, "82.165.176.129")]
    assert [item[0] for item in progress] == ["start", "password", "ssh", "remote_config", "firewall", "save", "done"]
    assert progress[-1] == ("done", "VPS settings refreshed", "done")


def test_write_hosts_entry_returns_success_without_password_in_content(monkeypatch: pytest.MonkeyPatch) -> None:
    """Writing /etc/hosts returns ok and never sends the sudo password to tee."""
    captured: dict[str, object] = {}
    service = object.__new__(VPSManagerService)
    monkeypatch.setattr(
        VPSManagerService,
        "validate_local_sudo_password",
        lambda self, sudo_pw: {"ok": True},
    )

    def fake_open(path: str, mode: str = "r", *args, **kwargs):
        """Serve a minimal /etc/hosts file for the test."""
        del args, kwargs
        assert path == "/etc/hosts"
        assert mode == "r"
        return io.StringIO("127.0.0.1 localhost\n")

    class FakePopen:
        """Capture sudo tee invocation without touching the real file."""

        returncode = 0

        def __init__(self, args, **kwargs) -> None:
            """Store process construction arguments."""
            captured["args"] = args
            captured["kwargs"] = kwargs

        def communicate(self, input=None, timeout=None):
            """Record stdin payload and pretend tee succeeded."""
            captured["input"] = input
            captured["timeout"] = timeout
            return "", ""

    monkeypatch.setattr(builtins, "open", fake_open)
    monkeypatch.setattr(subprocess, "Popen", FakePopen)

    result = service.write_hosts_entry("82.165.176.129", "manibot02", "local-sudo-password")

    assert result == {"ok": True, "ip": "82.165.176.129", "hostname": "manibot02"}
    assert captured["args"] == ["sudo", "-n", "tee", "/etc/hosts"]
    assert "local-sudo-password" not in str(captured["input"])
    assert "82.165.176.129\tmanibot02" in str(captured["input"])


def test_vps_load_recovers_missing_hostname_from_file_path(tmp_path: Path) -> None:
    """Legacy/corrupt host JSON with missing hostname is recovered from file name."""
    host_dir = tmp_path / "manibot90"
    host_dir.mkdir()
    path = host_dir / "manibot90.json"
    path.write_text('{"_hostname": null, "ip": "23.94.74.212", "user": "mani"}', encoding="utf-8")

    vps = core.VPS()
    vps.load(str(path))

    assert vps.hostname == "manibot90"
    assert vps.ip == "23.94.74.212"


@pytest.mark.parametrize("hostname", ["../outside", "a/b", "a\\b", ".", "..", "bad\x00host", "bad\nhost"])
def test_vps_hostname_rejects_inventory_traversal(hostname: str) -> None:
    """Reject hostnames which cannot map to one inventory child directory."""
    vps = core.VPS()

    with pytest.raises(ValueError):
        vps.hostname = hostname


def test_vps_save_and_delete_revalidate_tampered_hostname(monkeypatch, tmp_path: Path) -> None:
    """Protect persistence even if an internal caller bypasses the hostname setter."""
    monkeypatch.setattr(core, "PBGDIR", tmp_path)
    outside = tmp_path / "data" / "outside"
    outside.mkdir(parents=True)
    sentinel = outside / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    vps = core.VPS()
    vps._hostname = "../outside"
    vps.path = outside

    with pytest.raises(ValueError):
        vps.save()
    with pytest.raises(ValueError):
        vps.delete()

    assert sentinel.read_text(encoding="utf-8") == "keep"


def test_vps_service_hostname_validation_uses_inventory_guard(monkeypatch, tmp_path: Path) -> None:
    """Apply the same traversal guard before service-level VPS creation."""
    monkeypatch.setattr(core, "PBGDIR", tmp_path)

    with pytest.raises(ValueError):
        service_mod._validate_import_hostname("../../outside")


def test_vps_manager_skips_inventory_with_traversal_hostname(monkeypatch, tmp_path: Path) -> None:
    """Do not hydrate persisted inventory entries containing unsafe hostnames."""
    monkeypatch.setattr(core, "PBGDIR", tmp_path)
    host_dir = tmp_path / "data" / "vpsmanager" / "hosts" / "safe-name"
    host_dir.mkdir(parents=True)
    (host_dir / "safe-name.json").write_text(
        json.dumps({"_hostname": "../../outside", "ip": "192.0.2.10"}),
        encoding="utf-8",
    )
    manager = object.__new__(core.VPSManager)
    manager.vpss = []

    manager.find_vps()

    assert manager.vpss == []


def test_vps_manager_context_detail_uses_quick_detail_for_fluid_switching() -> None:
    """WebSocket context changes should stay quick so host switching remains fluid."""
    source = Path("api/vps_manager.py").read_text(encoding="utf-8")
    start = source.index("async def _send_current_context_detail")
    next_def = source.find("\n\n", start + 1)
    end = next_def if next_def >= 0 else len(source)
    body = source[start:end]

    assert "_build_quick_detail_for_context" in body


def test_vps_manager_quick_master_detail_never_runs_deep_monitor_collectors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cold-cache quick master detail returns a local snapshot without subprocess collection."""
    service = object.__new__(VPSManagerService)
    service._master_monitor_payload_cache = None
    service._empty_monitor_payload = lambda: {"server": None, "v7": [], "v7_running": [], "logfiles": []}
    service._build_local_master_server_metrics = lambda hostname: {"hostname": hostname, "cpu": 1.0}
    service._collect_local_master_monitor_snapshot = lambda: pytest.fail("quick detail ran deep monitor collection")
    service._collect_local_master_live_bot_stats = lambda: pytest.fail("quick detail ran process collection")
    monkeypatch.setattr(service_mod, "_local_master_name", lambda: "local-master")

    payload = service._build_local_master_monitor_payload(refresh=False)

    assert payload["server"] == {"hostname": "local-master", "cpu": 1.0}
    assert payload["v7"] == []


def test_vps_manager_refresh_uses_cached_releases_without_git_probes() -> None:
    """Repeated state pushes perform inventory work without release-network probes."""
    calls: list[str] = []
    service = object.__new__(VPSManagerService)
    service._refresh_lock = threading.Lock()
    service._sync_vps_inventory = lambda: calls.append("inventory")
    service._refresh_completed_linux_updates = lambda: calls.append("linux-cache")

    service.refresh()
    service.refresh()

    assert calls == ["inventory", "linux-cache", "inventory", "linux-cache"]
    assert not hasattr(service, "_local_package_status_ts")
    assert not hasattr(service, "_refresh_local_package_status")
    source = Path("backend/vps/vps_manager_service.py").read_text(encoding="utf-8")
    refresh_body = source.split("    def refresh(self, *, force: bool = False)", 1)[1].split("\n    def ", 1)[0]
    assert "self._refresh_completed_linux_updates()" in refresh_body
    assert "subprocess" not in refresh_body


def test_forced_vps_manager_refresh_wakes_monitor_release_collector(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Manual refresh wakes the monitor owner without executing Git in the API."""
    calls: list[str] = []
    service = object.__new__(VPSManagerService)
    service._refresh_lock = threading.Lock()
    service._sync_vps_inventory = lambda: calls.append("inventory")
    service._refresh_completed_linux_updates = lambda: None
    monitor = SimpleNamespace(request_upstream_release_refresh=lambda: calls.append("release-refresh"))
    monkeypatch.setattr(service_mod, "get_monitor", lambda: monitor)

    service.refresh(force=True)

    assert calls == ["inventory", "release-refresh"]


def test_manual_package_checks_report_partial_bulk_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    """Selected-host checks run concurrently and retain successful per-host results."""
    loop = asyncio.new_event_loop()
    ready = threading.Event()

    def run_loop() -> None:
        """Own the fake monitor event loop in a background thread."""
        asyncio.set_event_loop(loop)
        ready.set()
        loop.run_forever()

    thread = threading.Thread(target=run_loop)
    thread.start()
    ready.wait(timeout=2)

    class FakeMonitor:
        """Return one package result and one host-specific failure."""

        def __init__(self) -> None:
            self.loop = loop

        @staticmethod
        async def check_package_status(hostname: str) -> dict[str, object]:
            """Return deterministic package-check outcomes."""
            if hostname == "vps-b":
                raise RuntimeError("monitor disconnected")
            return {"hostname": hostname, "generated_at": 20.0, "upgrades": "3", "reboot": False}

    service = object.__new__(VPSManagerService)
    known_hosts = {"vps-a", "vps-b"}
    service.vpsmanager = SimpleNamespace(
        find_vps_by_hostname=lambda hostname: SimpleNamespace(hostname=hostname) if hostname in known_hosts else None
    )
    monkeypatch.setattr(service_mod, "get_monitor", lambda: FakeMonitor())
    try:
        result = service.check_vps_package_status(["vps-a", "vps-b", "vps-a"])
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=2)
        loop.close()

    assert result["hostnames"] == ["vps-a", "vps-b"]
    assert result["checked_count"] == 1
    assert result["failed_count"] == 1
    assert result["results"] == [
        {"hostname": "vps-a", "success": True, "generated_at": 20.0, "upgrades": "3", "reboot": False},
        {"hostname": "vps-b", "success": False, "error": "monitor disconnected"},
    ]


def test_completed_linux_update_forces_one_fresh_package_cache_read() -> None:
    """Each successful Linux update run invalidates the master package snapshot exactly once."""
    service = object.__new__(VPSManagerService)
    vps = SimpleNamespace(
        hostname="manibot51",
        command=service_mod.COMMAND_VPS_UPDATE,
        update_status="successful",
        command_run_id="run-1",
        last_update="2026-07-23 08:00:00",
    )
    service.vpsmanager = SimpleNamespace(vpss=[vps])
    service._linux_update_package_refresh = {}
    refreshed: list[str] = []
    service._refresh_vps_package_status = lambda hostname: refreshed.append(hostname) or True

    service._refresh_completed_linux_updates()
    service._refresh_completed_linux_updates()
    vps.command_run_id = "run-2"
    service._refresh_completed_linux_updates()

    assert refreshed == ["manibot51", "manibot51"]


def test_linux_update_playbooks_refresh_package_cache_before_finishing() -> None:
    """Remote and local Linux updates materialize an authoritative package result."""
    remote_playbook = Path("playbooks", "vps-update.yml").read_text(encoding="utf-8")
    local_playbook = Path("playbooks", "master-update-linux.yml").read_text(encoding="utf-8")

    assert "setup/refresh_package_status.py --pbgdir {{ (install_dir ~ '/pbgui') | quote }} --verify" in remote_playbook
    assert '"{{ pbgdir }}/setup/refresh_package_status.py"' in local_playbook


@pytest.mark.parametrize("playbook", ["vps-update.yml", "master-update-linux.yml"])
def test_linux_update_always_refreshes_system_indexes(playbook: str) -> None:
    """Every explicit Linux update refreshes system indexes before resolving the upgrade."""
    plays = yaml.safe_load(Path("playbooks", playbook).read_text(encoding="utf-8"))
    upgrades = [
        task["apt"]
        for play in plays
        for outer in play.get("tasks", [])
        for task in outer.get("block", [outer])
        if task.get("apt", {}).get("upgrade") == "dist"
    ]
    assert len(upgrades) == 1
    assert upgrades[0]["update_cache"] is True
    assert upgrades[0].get("cache_valid_time", 0) == 0


def test_remote_linux_update_waits_for_other_apt_owners() -> None:
    """Remote apt tasks tolerate unattended-upgrades lock contention."""
    remote_playbook = Path("playbooks", "vps-update.yml").read_text(encoding="utf-8")

    assert remote_playbook.count("lock_timeout: 300") == 2


def test_remote_linux_update_refreshes_package_cache_after_optional_reboot() -> None:
    """The final VPS cache must describe the post-reboot system state."""

    remote_playbook = Path("playbooks", "vps-update.yml").read_text(encoding="utf-8")

    assert remote_playbook.index("- name: Reboot if required") < remote_playbook.index(
        "- name: refresh monitor package status after Linux update and optional reboot"
    )


def test_vps_manager_cluster_status_reads_materialized_nodes_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Quick VPS detail does not build the full Cluster bootstrap plan."""
    cluster_root = tmp_path / "data" / "cluster"
    cluster_root.mkdir(parents=True)
    (cluster_root / "cluster_nodes.json").write_text(
        json.dumps({"nodes": {"node-1": {"node_id": "node-1", "pbname": "manibot50"}}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(service_mod, "PBGDIR", tmp_path)
    service = object.__new__(VPSManagerService)

    status = service._cluster_node_status("manibot50")

    assert status == {
        "ok": True,
        "registered": True,
        "joined": True,
        "onboarding_complete": True,
        "action": "skip",
        "reason": "VPS node onboarding completed",
        "node_id": "node-1",
    }


def test_vps_manager_cluster_status_resumes_joined_v2_node_until_ack(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A joined Credential-v2 node remains resumable until its ACK is current."""

    cluster_root = tmp_path / "data" / "cluster"
    cluster_root.mkdir(parents=True)
    node_id = "pbgui-node-00000000-0000-4000-8000-000000000050"
    (cluster_root / "cluster_nodes.json").write_text(json.dumps({
        "credential_membership_generation": 2,
        "nodes": {node_id: {
            "node_id": node_id,
            "pbname": "manibot50",
            "state_replica": True,
            "credential_protocol_version": 2,
        }},
    }), encoding="utf-8")
    (cluster_root / "desired_state.json").write_text(json.dumps({
        "credential_materialization_acks": {},
    }), encoding="utf-8")
    monkeypatch.setattr(service_mod, "PBGDIR", tmp_path)
    service = object.__new__(VPSManagerService)

    pending = service._cluster_node_status("manibot50")
    assert pending["action"] == "resume"
    assert pending["onboarding_complete"] is False

    (cluster_root / "desired_state.json").write_text(json.dumps({
        "credential_materialization_acks": {node_id: {
            "op_id": f"{node_id}:00000002",
            "membership_generation": 1,
            "credential_generations": {},
            "recipient_generations": {},
        }},
    }), encoding="utf-8")
    stale = service._cluster_node_status("manibot50")
    assert stale["action"] == "resume"
    assert stale["onboarding_complete"] is False

    (cluster_root / "desired_state.json").write_text(json.dumps({
        "credential_materialization_acks": {node_id: {
            "op_id": f"{node_id}:00000003",
            "membership_generation": 2,
            "credential_generations": {},
            "recipient_generations": {},
        }},
    }), encoding="utf-8")
    complete = service._cluster_node_status("manibot50")
    assert complete["action"] == "skip"
    assert complete["onboarding_complete"] is True


def test_vps_manager_cluster_status_resumes_registered_v2_candidate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A crypto-registered node remains resumable after an erroneous local demotion."""

    cluster_root = tmp_path / "data" / "cluster"
    cluster_root.mkdir(parents=True)
    node_id = "pbgui-node-00000000-0000-4000-8000-000000000050"
    (cluster_root / "cluster_nodes.json").write_text(json.dumps({
        "credential_membership_generation": 2,
        "nodes": {node_id: {
            "node_id": node_id,
            "pbname": "manibot50",
            "state_replica": False,
            "credential_protocol_version": 2,
            "signing_key_id": "ed25519:remote",
            "encryption_key_id": "x25519:remote",
        }},
    }), encoding="utf-8")
    (cluster_root / "desired_state.json").write_text(json.dumps({
        "credential_materialization_acks": {},
    }), encoding="utf-8")
    monkeypatch.setattr(service_mod, "PBGDIR", tmp_path)
    service = object.__new__(VPSManagerService)

    status = service._cluster_node_status("manibot50")

    assert status["joined"] is False
    assert status["action"] == "resume"
    assert status["onboarding_complete"] is False


@pytest.mark.parametrize("fails", [False, True])
def test_cluster_onboarding_coalesces_active_starts_and_cleans_registries(
    monkeypatch: pytest.MonkeyPatch, fails: bool,
) -> None:
    """Synthetic repeated starts share one job/task and release active ownership."""
    monkeypatch.setattr(vps_manager_api, "_CLUSTER_ONBOARD_TASKS", {})
    monkeypatch.setattr(vps_manager_api, "_CLUSTER_ONBOARD_JOBS", {})
    monkeypatch.setattr(vps_manager_api, "_CLUSTER_ONBOARD_ACTIVE", {})
    logs = []
    monkeypatch.setattr(vps_manager_api, "_log", lambda *args, **kwargs: logs.append(args))

    async def scenario() -> None:
        """Bound every wait and dispose all synthetic tasks even after assertions fail."""
        started = asyncio.Event()
        release = asyncio.Event()
        calls = []
        owned_tasks = []

        class Service:
            """In-memory onboarding service with no SSH or filesystem operations."""

            async def add_vps_to_cluster(self, token, hostname, *, progress_callback=None):
                """Hold completion until the test releases this single operation."""
                calls.append(hostname)
                started.set()
                await release.wait()
                if fails:
                    raise RuntimeError("Synthetic onboarding failure")
                return {"hostname": hostname, "ok": True}

        service = Service()
        try:
            job, task = vps_manager_api._start_cluster_onboard(service, "synthetic", "fixture-node")
            owned_tasks.append(task)
            for _ in range(5):
                repeated, same_task = vps_manager_api._start_cluster_onboard(service, "synthetic", "fixture-node")
                assert repeated["job_id"] == job["job_id"]
                assert same_task is task
            await asyncio.wait_for(started.wait(), timeout=1)
            running, same_task = vps_manager_api._start_cluster_onboard(service, "synthetic", "fixture-node")
            assert running["job_id"] == job["job_id"]
            assert running["status"] == "running"
            assert same_task is task
            assert calls == ["fixture-node"]
            assert len(vps_manager_api._CLUSTER_ONBOARD_TASKS) == 1
            assert len(vps_manager_api._CLUSTER_ONBOARD_JOBS) == 1
            assert vps_manager_api._CLUSTER_ONBOARD_ACTIVE == {"fixture-node": job["job_id"]}
            release.set()
            if fails:
                with pytest.raises(RuntimeError, match="Synthetic onboarding failure"):
                    await asyncio.wait_for(asyncio.shield(task), timeout=1)
            else:
                assert await asyncio.wait_for(asyncio.shield(task), timeout=1) == {
                    "hostname": "fixture-node", "ok": True,
                }
            await asyncio.sleep(0)  # Run the registered completion callback.
            assert vps_manager_api._CLUSTER_ONBOARD_TASKS == {}
            assert vps_manager_api._CLUSTER_ONBOARD_ACTIVE == {}
            terminal = vps_manager_api._CLUSTER_ONBOARD_JOBS[job["job_id"]]
            assert terminal["status"] == ("error" if fails else "successful")
            assert bool(logs) is fails
            # Terminal job history remains readable; another attempt gets new ownership.
            next_job, next_task = vps_manager_api._start_cluster_onboard(service, "synthetic", "fixture-node")
            owned_tasks.append(next_task)
            assert next_job["job_id"] != job["job_id"]
            assert next_task is not task
        finally:
            for task in owned_tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*owned_tasks, return_exceptions=True)
            await asyncio.sleep(0)
            vps_manager_api._CLUSTER_ONBOARD_TASKS.clear()
            vps_manager_api._CLUSTER_ONBOARD_ACTIVE.clear()
            vps_manager_api._CLUSTER_ONBOARD_JOBS.clear()

    asyncio.run(scenario())


def test_cluster_onboarding_survives_request_cancellation() -> None:
    """Navigating away does not cancel an API-owned Cluster onboarding task."""

    async def scenario() -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        class Service:
            async def add_vps_to_cluster(self, token: str, hostname: str, *, progress_callback=None) -> dict[str, object]:
                started.set()
                if progress_callback:
                    progress_callback({"phase": "probing", "label": "Probing remote node...", "percent": 36})
                await release.wait()
                return {"hostname": hostname, "ok": True}

        vps_manager_api._CLUSTER_ONBOARD_TASKS.clear()
        vps_manager_api._CLUSTER_ONBOARD_JOBS.clear()
        vps_manager_api._CLUSTER_ONBOARD_ACTIVE.clear()
        waiter = asyncio.create_task(
            vps_manager_api._await_cluster_onboard(Service(), "session", "manibot50")
        )
        await started.wait()
        background = vps_manager_api._CLUSTER_ONBOARD_TASKS["manibot50"]
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        assert background.cancelled() is False

        release.set()
        assert await background == {"hostname": "manibot50", "ok": True}
        await asyncio.sleep(0)
        assert "manibot50" not in vps_manager_api._CLUSTER_ONBOARD_TASKS
        job = next(iter(vps_manager_api._CLUSTER_ONBOARD_JOBS.values()))
        assert job["status"] == "successful"
        assert any(event["phase"] == "probing" for event in job["events"])

    asyncio.run(scenario())


def test_vps_manager_full_detail_does_not_force_host_meta_refresh() -> None:
    """Opening a host leaves monitor-owned deep metadata collection in the background."""
    source = Path("backend/vps/vps_manager_service.py").read_text(encoding="utf-8")
    start = source.index("    def build_vps_detail(")
    end = source.index("\n    def get_cpu_history", start)

    assert "self.refresh(" not in source[start:end]
    assert "self._refresh_host_meta_now(" not in source[start:end]


def test_systemd_migration_complete_with_unconfigured_pbrun_pbdata_units() -> None:
    """Unconfigured PBRun/PBData units do not keep systemd migration pending."""
    service = object.__new__(VPSManagerService)
    output = """KV\tpbgui_dir_exists\tyes
KV\tpython_exists\tyes
KV\tstart_sh_exists\tno
KV\tsystemctl_exists\tyes
KV\tsystemctl_path\t/usr/bin/systemctl
KV\tpbrun_configured\tno
KV\tpbdata_configured\tno
KV\tcoindata_configured\tno
KV\tsystemd_user_manager\tyes
KV\tsystemd_user_manager_detail\tactive
SECTION\tunits\tBEGIN
pbgui-pbcluster.service\tyes\tenabled\tactive
pbgui-pbrun.service\tyes\tdisabled\tinactive
pbgui-pbdata.service\tyes\tdisabled\tinactive
pbgui-pbcoindata.service\tyes\tenabled\tactive
SECTION\tunits\tEND
SECTION\tcron\tBEGIN
SECTION\tcron\tEND
SECTION\tprocesses\tBEGIN
SECTION\tprocesses\tEND
"""

    parsed = service._parse_vps_systemd_migration_preview(output)
    status = service._build_vps_systemd_migration_status_from_preview(parsed)

    assert status["migration_complete"] is True
    assert status["migration_needed"] is False
    assert status["units_ready"] is True


def test_systemd_migration_requires_pbcluster_unit() -> None:
    """PBCluster is a required VPS systemd service, not an optional unit."""
    service = object.__new__(VPSManagerService)
    output = """KV\tpbgui_dir_exists\tyes
KV\tpython_exists\tyes
KV\tstart_sh_exists\tno
KV\tsystemctl_exists\tyes
KV\tsystemctl_path\t/usr/bin/systemctl
KV\tpbrun_configured\tyes
KV\tpbdata_configured\tno
KV\tcoindata_configured\tno
KV\tsystemd_user_manager\tyes
KV\tsystemd_user_manager_detail\tactive
SECTION\tunits\tBEGIN
pbgui-pbcluster.service\tno\tnot-found\tinactive
pbgui-pbrun.service\tyes\tenabled\tactive
pbgui-pbdata.service\tyes\tdisabled\tinactive
pbgui-pbcoindata.service\tno\tnot-found\tinactive
SECTION\tunits\tEND
SECTION\tcron\tBEGIN
SECTION\tcron\tEND
SECTION\tprocesses\tBEGIN
SECTION\tprocesses\tEND
"""

    parsed = service._parse_vps_systemd_migration_preview(output)
    status = service._build_vps_systemd_migration_status_from_preview(parsed)

    assert status["migration_complete"] is False
    assert status["migration_needed"] is True
    assert status["units_ready"] is False
    assert [item["unit"] for item in status["required_units"]] == ["pbgui-pbcluster.service", "pbgui-pbrun.service"]


def test_systemd_migration_running_status_does_not_reuse_stale_cache() -> None:
    """A running migration clears stale preview cache instead of keeping the sidebar orange."""
    service = object.__new__(VPSManagerService)
    service._vps_systemd_migration_status_cache = {
        "manibot92": {
            "state": "needed",
            "available": True,
            "migration_complete": False,
            "migration_needed": True,
            "units_ready": False,
            "checked_at": 9999999999,
        }
    }
    vps = SimpleNamespace(hostname="manibot92", command="vps-migrate-systemd", update_status="running")

    status = service._get_vps_systemd_migration_status(vps, {}, quick=False)

    assert status["state"] == "running"
    assert status["available"] is True
    assert status["migration_complete"] is False
    assert "manibot92" not in service._vps_systemd_migration_status_cache


def test_systemd_migration_status_uses_monitor_host_meta() -> None:
    """Migration status is read from monitor host metadata."""
    service = object.__new__(VPSManagerService)
    service._vps_systemd_migration_status_cache = {}
    vps = SimpleNamespace(
        hostname="manibot72",
        ip="167.86.69.219",
        user="mani",
        user_pw=None,
        remote_pbgui_dir="/home/mani/software/pbgui",
        command="vps-update",
        update_status="successful",
    )
    host_state = {
        "connection": {"status": "connected"},
        "meta": {
            "systemd_migration": {
                "state": "needed",
                "available": True,
                "migration_complete": False,
                "migration_needed": True,
                "units_ready": False,
                "legacy_start_sh_exists": True,
            }
        },
    }

    status = service._get_vps_systemd_migration_status(vps, host_state, quick=False)

    assert status["state"] == "needed"
    assert status["migration_needed"] is True
    assert status["legacy_start_sh_exists"] is True


def test_systemd_migration_status_unknown_without_monitor_meta() -> None:
    """Missing monitor host metadata stays neutral/unknown."""
    service = object.__new__(VPSManagerService)
    service._vps_systemd_migration_status_cache = {}
    service._host_online = lambda host_state: True
    vps = SimpleNamespace(hostname="manibot72", command="vps-update", update_status="successful")

    status = service._get_vps_systemd_migration_status(vps, {"connection": {"status": "connected"}}, quick=False)

    assert status["state"] == "unknown"
    assert status["migration_needed"] is False
    assert status["available"] is False


def test_monitor_host_meta_collects_systemd_migration_status() -> None:
    """Host metadata collector publishes systemd migration status for the sidebar."""
    source = Path("master/async_monitor.py").read_text(encoding="utf-8")
    assert "result['systemd_migration'] = build_systemd_migration_status" in source
    assert "required_units" in source
    assert "pbgui-pbcluster.service" in source
    assert "legacy_process_count" in source


def test_systemd_migration_playbook_uses_credential_capability() -> None:
    """Migration enables PBCoinData only from explicit credential capability."""
    playbook = Path("playbooks", "vps-migrate-systemd.yml").read_text(encoding="utf-8")

    assert "pbgui_credential_capability_known" in playbook
    assert "credential_active | default(false)" in playbook
    assert "--no-disable-excluded" in playbook
    assert "pbgui-pbcluster.service" in playbook
    assert "pbgui_enabled_services" in playbook
    assert "pbgui_enabled_services | join(',')" in playbook
    assert "- pbrun,pbremote,pbcoindata" not in playbook
    assert "for unit in {{ migration_stop_units | join(' ') }}" in playbook
    assert "pbgui-pbremote.service" in playbook
    assert "PBRemote.py" in playbook


@pytest.mark.parametrize("playbook_path", ["vps-update-pbgui.yml", "vps-update-pb.yml"])
def test_pbgui_code_update_playbooks_sync_systemd_units(playbook_path: str) -> None:
    """PBGui updates unconditionally reconcile systemd units idempotently."""
    playbook = Path("playbooks", playbook_path).read_text(encoding="utf-8")
    tasks = playbook.split("  handlers:", 1)[0]
    reconcile_block = tasks.split("- name: Reconcile PBGui systemd user services", 1)[1].split("\n    - name:", 1)[0]
    systemd_setup_block = playbook.split("register: systemd_setup_result", 1)[1].split("listen: \"restart pbgui\"", 1)[0]

    assert "Check required PBGui systemd units" not in playbook
    assert "register: systemd_reconcile_result" in reconcile_block
    assert "'changed=true' in (systemd_reconcile_result.stdout | default(''))" in reconcile_block
    assert "pbgui_repo.changed" not in reconcile_block
    assert "force_handlers: true" in playbook
    assert "pbgui_credential_capability_known" in playbook
    assert "credential_active | default(false)" in playbook
    assert "PBGUI_CREDENTIAL_ACTIVE" in playbook
    assert "pbgui_enabled_services" in playbook
    assert "pbgui_enabled_services | join(',')" in playbook
    assert "pbgui_role" in playbook
    assert "Normalize PBGui runtime role to master or slave" in playbook
    assert "else 'slave'" in playbook
    assert "pbgui_role_normalization.changed" in playbook
    assert "Restart remote master PBApiServer" in playbook
    assert "systemd-run --user" in playbook
    assert "setup/update.py" in reconcile_block and "systemd" in reconcile_block
    assert "--include-pbremote" not in playbook
    assert "--no-start" in playbook
    assert "failed_when: false" not in systemd_setup_block
    if playbook_path == "vps-update-pb.yml":
        assert "service restart PBCluster PBData PBCoinData PBMonitorAgent" in playbook
        assert "Restart PBRun after PBGui-only update" in playbook
        assert "when: not (pb7_update_required | default(false) | bool)" in playbook
    else:
        assert "service restart PBCluster PBRun PBData PBCoinData PBMonitorAgent" in playbook
    assert "service restart PBCluster PBRun PBRemote PBCoinData" not in playbook


def test_pbgui_branch_switch_playbook_retains_required_unit_probe() -> None:
    """The VPS branch switch keeps its valid pre-handler systemd repair probe."""
    playbook = Path("playbooks", "vps-switch-pbgui-branch.yml").read_text(encoding="utf-8")
    systemd_setup_block = playbook.split("register: systemd_setup_result", 1)[1].split("listen: \"restart pbgui\"", 1)[0]

    assert "Check required PBGui systemd units" in playbook
    assert "pbgui-pbcluster.service pbgui-pbrun.service pbgui-monitor-agent.service" in playbook
    assert "required_systemd_units" in playbook
    assert "target_user={{ user | default('', true) | quote }}" in playbook
    assert 'getent passwd "$target_user"' in playbook
    assert "setup/setup_systemd.sh" in playbook
    assert "--no-start" in playbook
    assert "changed_when: systemd_setup_result.rc == 0" in systemd_setup_block


@pytest.mark.parametrize(("playbook_path", "branch_variable"), [
    ("vps-update-pbgui.yml", "current_branch.stdout"),
    ("master-update-pbgui.yml", "current_branch.stdout"),
    ("vps-update-pb.yml", "current_pbgui_branch.stdout"),
    ("master-update-pb.yml", "current_pbgui_branch.stdout"),
])
def test_pbgui_update_playbooks_fetch_current_branch_explicitly(
    playbook_path: str,
    branch_variable: str,
) -> None:
    """PBGui updates must not depend on a repository's persisted fetch refspec."""

    playbook = Path("playbooks", playbook_path).read_text(encoding="utf-8")

    expected = f'refs/heads/{{{{ {branch_variable} }}}}:refs/remotes/origin/{{{{ {branch_variable} }}}}'
    assert expected in playbook


@pytest.mark.parametrize(("playbook_path", "requirements_file"), [
    ("vps-update-pbgui.yml", "requirements_vps.txt"),
    ("master-update-pbgui.yml", "requirements.txt"),
    ("vps-update-pb.yml", "requirements_vps.txt"),
    ("master-update-pb.yml", "requirements.txt"),
])
def test_regular_updates_reconcile_requirements_before_restart_handlers(
    playbook_path: str,
    requirements_file: str,
) -> None:
    """A normal update repairs dependency drift before any service restart can run."""

    playbook = Path("playbooks", playbook_path).read_text(encoding="utf-8")
    tasks, handlers = playbook.split("  handlers:", 1)

    assert "Reconcile pbgui requirements" in tasks
    from setup.update import REQUIREMENTS
    assert "setup/update.py" in tasks and "- requirements" in tasks
    role = "master" if playbook_path.startswith("master-") else "slave"
    assert REQUIREMENTS[role] == "setup/" + requirements_file
    assert tasks.index("Reconcile pbgui requirements") < tasks.index("- migrate") < tasks.index("Schedule PBGui restart")
    assert "Schedule PBGui restart after successful update" in tasks
    assert "Install pbgui requirements" not in handlers
    assert tasks.index("Reconcile pbgui requirements") < tasks.index("Schedule PBGui restart after successful update")


def test_metrics_stream_reads_monitor_agent_cache() -> None:
    """Master-side live metrics must tail the monitor-agent cache, not run collectors."""

    command = monitor_mod._monitor_agent_tail_command("software/pbgui")

    assert "data/monitor_agent/live_metrics.ndjson" in command
    assert "data/logs/monitor-agent/live_metrics.ndjson" in command
    assert " -nt " in command
    assert "tail -n 1 -F" in command
    assert "python3 -u -c" not in command


@pytest.mark.parametrize("filename", [
    "instance_snapshot.json",
    "host_meta.json",
    "service_status.json",
    "package_status.json",
])
def test_slow_monitor_reads_use_agent_cache(filename: str) -> None:
    """Master-side slow monitor paths read agent JSON cache files only."""

    command = monitor_mod._monitor_agent_cache_read_command("software/pbgui", filename)

    assert f"data/monitor_agent/{filename}" in command
    expected_reader = "head -c 1048577 -- " if filename == "package_status.json" else "cat "
    assert command.startswith(expected_reader)
    assert "python3 -u -c" not in command
    assert "systemctl" not in command


def test_vps_api_does_not_import_instance_collector_script() -> None:
    """The VPS API must not send the old instance collector over SSH."""

    source = Path("api/vps.py").read_text(encoding="utf-8")

    assert "INSTANCE_COLLECT_SCRIPT" not in source
    assert "get_recent_logs" in source
    assert "get_bot_log" in source


def test_host_meta_migration_status_requires_monitor_agent_unit() -> None:
    """Remote systemd migration status includes the monitor-agent unit."""

    source = Path("master/async_monitor.py").read_text(encoding="utf-8")
    agent_source = Path("backend/services/monitor_agent.py").read_text(encoding="utf-8")

    assert "pbgui-monitor-agent.service" in source
    assert "required_unit_names = ['pbgui-pbcluster.service', 'pbgui-monitor-agent.service']" in source
    assert '"PBMonitorAgent": ServiceInfo("PBMonitorAgent"' in source
    assert '"PBMonitorAgent": "pbgui-monitor-agent.service"' in source
    assert '"PBMonitorAgent": ("pbgui-monitor-agent.service"' in agent_source


@pytest.mark.parametrize("playbook_path", ["master-update-pbgui.yml", "master-update-pb.yml"])
def test_master_update_playbooks_repair_required_systemd_units(playbook_path: str) -> None:
    """Master updates reconcile unit files without overriding operator service state."""
    playbook = Path("playbooks", playbook_path).read_text(encoding="utf-8")
    tasks = playbook.split("  handlers:", 1)[0]
    reconcile_block = tasks.split("- name: Reconcile PBGui systemd user services", 1)[1].split("\n    - name:", 1)[0]
    systemd_setup_block = playbook.split("register: systemd_setup_result", 1)[1].split("listen: \"restart pbgui\"", 1)[0]

    assert "Check required PBGui systemd units" not in playbook
    assert "register: systemd_reconcile_result" in reconcile_block
    assert "'changed=true' in (systemd_reconcile_result.stdout | default(''))" in reconcile_block
    assert "pbgui_repo.changed" not in reconcile_block
    assert "{{ target_hosts | default('localhost') }}" in playbook
    assert "pbgui_python | default(ansible_playbook_python)" in playbook
    assert "force_handlers: true" in playbook
    assert "--preserve-state" in reconcile_block
    assert "--enable" not in reconcile_block
    assert "PBMonitorAgent" in playbook
    assert "PBGUI_REQUIRE_PBCOINDATA" in playbook
    assert 'PBGUI_RESTART_ACTIVE_ONLY: "1"' in playbook
    assert "Restart PBApiServer" in playbook
    assert "systemd-run --user" in playbook
    assert "systemctl --user enable pbgui-api.service" not in playbook
    assert "systemctl --user enable pbgui-vps-monitor.service" not in playbook
    assert "systemctl --user start pbgui-api.service" in playbook
    assert "setup/update.py" in reconcile_block and "systemd" in reconcile_block
    assert "Check whether PBApiServer was active" in playbook
    assert "Check whether persistent VPS Monitor was active" in playbook
    assert "PBGUI_VPS_MONITOR_WAS_ACTIVE" in playbook
    assert "when: (api_server_before.rc | default(1)) == 0" in playbook
    assert "failed_when: false" not in systemd_setup_block


def test_combined_master_update_defers_api_restart_until_after_pb7_handlers() -> None:
    """The API restart cannot terminate ansible-runner while PB7 rebuild handlers are active."""

    playbook = Path("playbooks", "master-update-pb.yml").read_text(encoding="utf-8")
    handlers = yaml.safe_load(playbook)[0]["handlers"]
    api_name = "Restart PBApiServer after PB7 handlers complete"
    api_index = next(index for index, handler in enumerate(handlers) if handler.get("name") == api_name)
    api_handler = handlers[api_index]
    pb7_indices = [index for index, handler in enumerate(handlers) if handler.get("listen") == "restart pb7"]

    assert pb7_indices
    assert all(index < api_index for index in pb7_indices)
    assert api_handler["listen"] == "restart pbgui"
    assert "systemd-run --user" in api_handler["shell"]
    assert "sleep 5" in api_handler["shell"]


def test_master_branch_switch_playbook_retains_required_unit_probe() -> None:
    """The master branch switch keeps its valid unit-state repair probe."""
    playbook = Path("playbooks", "master-switch-pbgui-branch.yml").read_text(encoding="utf-8")
    systemd_setup_block = playbook.split("register: systemd_setup_result", 1)[1].split("listen: \"restart pbgui\"", 1)[0]

    assert "Check required PBGui systemd units" in playbook
    assert "required_systemd_units" in playbook
    assert "is-enabled" in playbook
    assert "is-active" in playbook
    assert "repair=disabled" in playbook
    assert "repair=inactive" in playbook
    assert "target_user={{ user | default('', true) | quote }}" in playbook
    assert 'getent passwd "$target_user"' in playbook
    assert "setup/setup_systemd.sh" in playbook
    assert "--no-start" in playbook
    assert "changed_when: systemd_setup_result.rc == 0" in systemd_setup_block


@pytest.mark.parametrize("caller", ["legacy", "current", "standalone"])
@pytest.mark.parametrize(("pbrun", "pbdata"), [(True, False), (False, True), (False, False), (True, True)])
def test_master_switch_restarts_running_workers_only(
    tmp_path: Path, caller: str, pbrun: bool, pbdata: bool,
) -> None:
    """Both generations of the switch handler must respect stopped workers."""
    root = Path(__file__).resolve().parents[1]
    unit_dir = tmp_path / ".config/systemd/user"
    unit_dir.mkdir(parents=True)
    core_units = {"pbcluster", "pbcoindata", "monitor-agent"}
    for unit in core_units | {"pbrun", "pbdata"}:
        (unit_dir / f"pbgui-{unit}.service").touch()
    (tmp_path / "setup").mkdir()
    helper = tmp_path / "setup/vps_service_control.sh"
    helper.symlink_to(root / "setup/vps_service_control.sh")
    (tmp_path / "backend/services").mkdir(parents=True)
    (tmp_path / "backend/services/starter.py").write_text("echo PBCluster\n", encoding="utf-8")
    (tmp_path / "sleep").write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
    (tmp_path / "sleep").chmod(0o755)
    (tmp_path / "systemctl").write_text(
        """#!/bin/bash
case "$2" in
    is-active) test -f "$HOME/$4.active" ;;
    restart) shift 2; printf '%s\\n' "$@" >> "$HOME/restarted" ;;
    show-environment|show) exit 0 ;;
    *) exit 1 ;;
esac
""", encoding="utf-8")
    (tmp_path / "systemctl").chmod(0o755)
    active = set(core_units)
    if pbrun:
        active.add("pbrun")
    if pbdata:
        active.add("pbdata")
    for unit in active:
        (tmp_path / f"pbgui-{unit}.service.active").touch()

    env = {"PATH": f"{tmp_path}:/usr/bin:/bin", "HOME": str(tmp_path), "PBGUI_DIR": str(tmp_path)}
    command = ["bash", str(helper), "restart", "PBCluster", "PBCoinData", "PBMonitorAgent"]
    if caller == "legacy":
        env["PBGUI_REQUIRE_PBCOINDATA"] = "1"
    elif caller == "current":
        play = yaml.safe_load((root / "playbooks/master-switch-pbgui-branch.yml").read_text(encoding="utf-8"))[0]
        handler = next(h for h in play["handlers"] if h["name"] == "Restart PBGui services for target branch")
        shell = handler["shell"].replace("{{ pbgdir }}", str(tmp_path))
        shell = shell.replace("{{ pbgui_python | default(ansible_playbook_python) }}", "/bin/bash")
        env["PBGUI_REQUIRE_PBCOINDATA"] = handler["environment"]["PBGUI_REQUIRE_PBCOINDATA"]
        command = ["bash", "-c", shell]

    result = subprocess.run(command, env=env, cwd=tmp_path, text=True, capture_output=True, timeout=10)
    assert result.returncode == 0, result.stderr
    expected = core_units if caller == "standalone" else active
    restarted = (tmp_path / "restarted").read_text(encoding="utf-8").splitlines()
    assert sorted(restarted) == sorted(f"pbgui-{unit}.service" for unit in expected)


@pytest.mark.parametrize("playbook_path", [
    "master-update-pbgui.yml",
    "master-update-pb.yml",
    "vps-update-pbgui.yml",
    "vps-update-pb.yml",
    "master-switch-pbgui-branch.yml",
    "vps-switch-pbgui-branch.yml",
])
def test_monitor_handoff_stops_legacy_api_before_starting_daemon(playbook_path: str) -> None:
    """Update and branch handlers cannot overlap old API-owned and daemon monitors."""

    playbook = Path("playbooks", playbook_path).read_text(encoding="utf-8")
    handler_marker = "Restart PBApiServer" if playbook_path.startswith("master-") else "Restart remote master PBApiServer"
    handler = playbook.split(f"- name: {handler_marker}", 1)[1]

    switching = "switch-" in playbook_path
    legacy_stop = handler.index("setup/stop_legacy_api.sh" if switching else 'setup/update.py" stop-api')
    monitor_start = handler.index("systemctl --user restart pbgui-vps-monitor.service")
    api_start = handler.index("systemctl --user start pbgui-api.service")
    assert legacy_stop < monitor_start < api_start
    assert ("VPSMonitorRPCClient(timeout=1)" if switching else 'setup/update.py" monitor-ready') in handler
    assert "Restart persistent VPS Monitor" not in playbook


def test_service_control_uses_tri_state_credential_capability() -> None:
    """Unknown capability preserves inactive PBCoinData while allowing active restarts."""
    script = Path("setup/vps_service_control.sh").read_text(encoding="utf-8")

    assert "PBGUI_CREDENTIAL_ACTIVE" in script
    assert "printf '%s\\n' unknown" in script
    assert 'Leaving $service unchanged: credential capability is unknown' in script
    assert 'Restarting active $service while credential capability is unknown' in script


@pytest.mark.parametrize(("currently_active", "expected_restart"), [(True, True), (False, False)])
def test_service_control_active_only_restart_preserves_stopped_services(
    tmp_path: Path,
    currently_active: bool,
    expected_restart: bool,
) -> None:
    """PBGui update handlers restart active services without starting stopped services."""

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    calls_path = tmp_path / "systemctl.calls"
    fake_systemctl = fake_bin / "systemctl"
    fake_systemctl.write_text(
        "#!/usr/bin/env bash\n"
        "printf '%s\\n' \"$*\" >> \"$FAKE_SYSTEMCTL_CALLS\"\n"
        "if [[ \"$*\" == *\"is-active\"* ]]; then\n"
        "  [[ \"${FAKE_SYSTEMD_ACTIVE:-0}\" == \"1\" ]]\n"
        "  exit\n"
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    fake_systemctl.chmod(0o755)
    fake_sleep = fake_bin / "sleep"
    fake_sleep.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    fake_sleep.chmod(0o755)
    unit_dir = tmp_path / ".config" / "systemd" / "user"
    unit_dir.mkdir(parents=True)
    (unit_dir / "pbgui-pbcluster.service").write_text("[Service]\n", encoding="utf-8")

    result = subprocess.run(
        ["bash", "setup/vps_service_control.sh", "restart", "PBCluster"],
        cwd=Path(__file__).resolve().parents[1],
        env={
            **os.environ,
            "PATH": f"{fake_bin}:{os.environ['PATH']}",
            "HOME": str(tmp_path),
            "PBGUI_DIR": str(tmp_path / "pbgui"),
            "PBGUI_RESTART_ACTIVE_ONLY": "1",
            "FAKE_SYSTEMCTL_CALLS": str(calls_path),
            "FAKE_SYSTEMD_ACTIVE": "1" if currently_active else "0",
        },
        text=True,
        capture_output=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    calls = calls_path.read_text(encoding="utf-8")
    restarted = "--user restart pbgui-pbcluster.service" in calls
    assert restarted is expected_restart
    if not expected_restart:
        assert "Leaving PBCluster unchanged: service is not running" in result.stdout


@pytest.mark.parametrize(("currently_active", "expected_restart"), [(True, True), (False, False)])
def test_service_control_unknown_capability_restarts_only_active_pbcoindata(
    tmp_path: Path,
    currently_active: bool,
    expected_restart: bool,
) -> None:
    """Rolling updates restart an active old collector without enabling an inactive one."""

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    calls_path = tmp_path / "systemctl.calls"
    fake_systemctl = fake_bin / "systemctl"
    fake_systemctl.write_text(
        "#!/usr/bin/env bash\n"
        "printf '%s\\n' \"$*\" >> \"$FAKE_SYSTEMCTL_CALLS\"\n"
        "if [[ \"$*\" == *\"is-active\"* ]]; then\n"
        "  [[ \"${FAKE_SYSTEMD_ACTIVE:-0}\" == \"1\" ]]\n"
        "  exit\n"
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    fake_systemctl.chmod(0o755)
    unit_dir = tmp_path / ".config" / "systemd" / "user"
    unit_dir.mkdir(parents=True)
    (unit_dir / "pbgui-pbcoindata.service").write_text("[Service]\n", encoding="utf-8")

    result = subprocess.run(
        ["bash", "setup/vps_service_control.sh", "restart", "PBCoinData"],
        cwd=Path(__file__).resolve().parents[1],
        env={
            **os.environ,
            "PATH": f"{fake_bin}:{os.environ['PATH']}",
            "HOME": str(tmp_path),
            "PBGUI_DIR": str(tmp_path / "pbgui"),
            "PBGUI_CREDENTIAL_ACTIVE": "",
            "FAKE_SYSTEMCTL_CALLS": str(calls_path),
            "FAKE_SYSTEMD_ACTIVE": "1" if currently_active else "0",
        },
        text=True,
        capture_output=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    calls = calls_path.read_text(encoding="utf-8")
    restarted = "--user restart pbgui-pbcoindata.service" in calls
    assert restarted is expected_restart
    if expected_restart:
        assert "Restarting active PBCoinData while credential capability is unknown" in result.stdout
    else:
        assert "Leaving PBCoinData unchanged: credential capability is unknown" in result.stdout


@pytest.mark.parametrize(("currently_active", "expected_restart"), [(True, True), (False, False)])
def test_service_control_restarts_only_active_pbdata(
    tmp_path: Path,
    currently_active: bool,
    expected_restart: bool,
) -> None:
    """Master updates restart old PBData code without enabling an inactive service."""

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    calls_path = tmp_path / "systemctl.calls"
    fake_systemctl = fake_bin / "systemctl"
    fake_systemctl.write_text(
        "#!/usr/bin/env bash\n"
        "printf '%s\\n' \"$*\" >> \"$FAKE_SYSTEMCTL_CALLS\"\n"
        "if [[ \"$*\" == *\"is-active\"* ]]; then\n"
        "  [[ \"${FAKE_SYSTEMD_ACTIVE:-0}\" == \"1\" ]]\n"
        "  exit\n"
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    fake_systemctl.chmod(0o755)
    fake_sleep = fake_bin / "sleep"
    fake_sleep.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    fake_sleep.chmod(0o755)
    unit_dir = tmp_path / ".config" / "systemd" / "user"
    unit_dir.mkdir(parents=True)
    (unit_dir / "pbgui-pbdata.service").write_text("[Service]\n", encoding="utf-8")

    result = subprocess.run(
        ["bash", "setup/vps_service_control.sh", "restart", "PBData"],
        cwd=Path(__file__).resolve().parents[1],
        env={
            **os.environ,
            "PATH": f"{fake_bin}:{os.environ['PATH']}",
            "HOME": str(tmp_path),
            "PBGUI_DIR": str(tmp_path / "pbgui"),
            "FAKE_SYSTEMCTL_CALLS": str(calls_path),
            "FAKE_SYSTEMD_ACTIVE": "1" if currently_active else "0",
        },
        text=True,
        capture_output=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    calls = calls_path.read_text(encoding="utf-8")
    restarted = "--user restart pbgui-pbdata.service" in calls
    assert restarted is expected_restart
    if not expected_restart:
        assert "Leaving PBData unchanged: service is not running" in result.stdout


@pytest.mark.parametrize("playbook_path", ["master-update-pbgui.yml", "master-update-pb.yml"])
def test_master_update_playbooks_restart_active_pbdata(playbook_path: str) -> None:
    """Master PBGui updates refresh active PBRun and PBData before the API handoff."""

    playbook = Path("playbooks", playbook_path).read_text(encoding="utf-8")
    restart_index = playbook.index("restart PBCluster PBRun PBData PBCoinData PBMonitorAgent")
    api_restart_index = playbook.index("systemctl --user start pbgui-api.service")

    assert restart_index < api_restart_index
    assert 'PBGUI_RESTART_ACTIVE_ONLY: "1"' in playbook


def test_local_master_metrics_are_recorded_in_host_history(monkeypatch: pytest.MonkeyPatch) -> None:
    """Local master telemetry uses the same host metric history stores as VPS hosts."""
    service = object.__new__(VPSManagerService)
    recorded: list[tuple[str, str, object, bool, str]] = []

    class FakeStore:
        """Capture host metric history writes."""

        def __init__(self, name: str) -> None:
            """Store the metric name for assertions."""
            self.name = name
            self.flushes = 0

        def record(self, hostname: str, **kwargs) -> None:
            """Capture a history sample."""
            recorded.append((
                self.name,
                hostname,
                kwargs.get("value"),
                bool(kwargs.get("confirmed")),
                str(kwargs.get("same_minute_mode") or ""),
            ))

        def maybe_flush(self) -> None:
            """Capture flush attempts."""
            self.flushes += 1

    stores = {name: FakeStore(name) for name in ("cpu", "memory", "disk", "swap")}
    monkeypatch.setattr(service_mod, "get_monitor", lambda: SimpleNamespace(_host_metric_history=stores))

    service._record_local_master_server_metric_history(
        "magicnucpro",
        {
            "cpu_60s": 12.5,
            "cpu_60s_window": 60.0,
            "mem": {"usage_pct": 27, "total_mb": 63852},
            "disk": {"usage_pct": 58, "total_mb": 936737},
            "swap": {"usage_pct": 43, "total_mb": 8191},
        },
    )

    assert recorded == [
        ("cpu", "magicnucpro", 12.5, True, ""),
        ("memory", "magicnucpro", 27, True, "peak"),
        ("disk", "magicnucpro", 58, True, "peak"),
        ("swap", "magicnucpro", 43, True, "peak"),
    ]
    assert all(store.flushes == 1 for store in stores.values())


def test_system_cpu_alert_requires_sustained_live_cpu() -> None:
    """CPU alerts require a continuous over-threshold streak, not only a high 60s average."""
    config = SimpleNamespace(mem_error_server=128, swap_error_server=128, disk_error_server=128, cpu_error_server=95.0)
    metrics = {
        "timestamp": monitor_mod.time.time(),
        "cpu": 96.4,
        "cpu_60s": 96.4,
        "cpu_60s_window": 60.0,
        "cpu_threshold_duration": 59.0,
        "mem_total": 1024 * 1024 * 1024,
        "mem_available": 512 * 1024 * 1024,
        "swap_total": 2048 * 1024 * 1024,
        "swap_free": 1024 * 1024 * 1024,
        "disk_total": 10 * 1024 * 1024 * 1024,
        "disk_free": 2 * 1024 * 1024 * 1024,
    }

    assert collect_live_alerts({"manibot50": {"status": "connected"}}, {"manibot50": metrics}, {}, {}, config) == []

    metrics["cpu_threshold_duration"] = 60.0
    alerts = collect_live_alerts({"manibot50": {"status": "connected"}}, {"manibot50": metrics}, {}, {}, config)

    assert len(alerts) == 1
    assert alerts[0]["triggered_thresholds"] == ["cpu"]
    assert "for 60s" in alerts[0]["details"]


def test_vps_monitor_tracks_cpu_threshold_streak() -> None:
    """The monitor resets CPU alert duration as soon as live CPU falls below threshold."""
    monitor = object.__new__(VPSMonitor)
    metrics = SystemMetrics(timestamp=100.0, cpu=96.0)
    monitor.store = SimpleNamespace(system={"manibot50": metrics})
    config = SimpleNamespace(cpu_error_server=95.0)

    monitor._update_cpu_threshold_state(config, now=100.0)
    assert metrics.cpu_threshold_since == 100.0
    assert metrics.cpu_threshold_duration == 0.0

    metrics.timestamp = 160.0
    monitor._update_cpu_threshold_state(config, now=160.0)
    assert metrics.cpu_threshold_since == 100.0
    assert metrics.cpu_threshold_duration == 60.0

    metrics.timestamp = 161.0
    metrics.cpu = 40.0
    monitor._update_cpu_threshold_state(config, now=161.0)
    assert metrics.cpu_threshold_since == 0.0
    assert metrics.cpu_threshold_duration == 0.0


def test_cpu_history_store_keeps_confirmed_sample_for_same_minute(tmp_path: Path) -> None:
    """Unconfirmed same-minute CPU samples must not erase a confirmed value."""
    store = CpuHistoryStore(tmp_path, "cpu_history")

    store.record("master", minute=12345, value=12.5, confirmed=True)
    store.record("master", minute=12345, value=0.0, confirmed=False)

    payload = store.build_payload("master", hostname="master", end_minute=12345)
    assert payload["points"][-1] == 12.5


def test_vps_monitor_records_local_master_history_without_ui(monkeypatch: pytest.MonkeyPatch) -> None:
    """The monitor loop writes local master samples without relying on VPS Manager UI polling."""
    monitor = object.__new__(VPSMonitor)
    recorded: list[tuple[str, str, object, bool, str]] = []
    updated: list[tuple[str, SystemMetrics]] = []

    class FakeStore:
        """Capture monitor history writes."""

        def __init__(self, name: str) -> None:
            """Store the metric name for assertions."""
            self.name = name
            self.flushes = 0

        def record(self, hostname: str, **kwargs) -> None:
            """Capture a history sample."""
            recorded.append((self.name, hostname, kwargs.get("value"), bool(kwargs.get("confirmed")), str(kwargs.get("same_minute_mode") or "")))

        def maybe_flush(self, **kwargs) -> None:
            """Capture flush attempts."""
            del kwargs
            self.flushes += 1

    stores = {name: FakeStore(name) for name in ("cpu", "memory", "disk", "swap")}
    metrics = SystemMetrics(
        timestamp=120.0,
        cpu_60s=14.5,
        cpu_60s_window=61.0,
        mem_total=1024,
        mem_percent=25.0,
        disk_total=2048,
        disk_percent=50.0,
        swap_total=4096,
        swap_percent=5.0,
    )
    monitor.store = SimpleNamespace(
        update_system=lambda hostname, item: updated.append((hostname, item))
    )
    monitor._host_metric_history = stores
    monkeypatch.setattr(monitor, "_local_master_hostname", lambda: "master01")
    monkeypatch.setattr(monitor, "_build_local_master_system_metrics", lambda: metrics)

    monitor._record_local_master_metric_history()

    assert updated == [("master01", metrics)]
    assert recorded == [
        ("cpu", "master01", 14.5, True, ""),
        ("memory", "master01", 25.0, True, "peak"),
        ("disk", "master01", 50.0, True, "peak"),
        ("swap", "master01", 5.0, True, "peak"),
    ]
    assert all(store.flushes == 1 for store in stores.values())


def test_vps_monitor_initializes_local_master_history_buffers() -> None:
    """VPSMonitor startup must create local master history buffers before the loop runs."""
    monitor = VPSMonitor()

    assert monitor._local_master_cpu_history == []
    assert monitor._local_master_metric_history == {
        "memory": [],
        "disk": [],
        "swap": [],
    }


def test_instance_collect_script_reports_dynamic_ignore_flag() -> None:
    """Remote v7 instance telemetry includes dynamic_ignore state."""
    assert "dynamic_ignore = bool(pbgui.get('dynamic_ignore'))" in INSTANCE_COLLECT_SCRIPT
    assert "'di': dynamic_ignore" in INSTANCE_COLLECT_SCRIPT


def test_v7_host_dropdown_blocks_inactive_credential_capability(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Confirmed inactive credential capability disables dynamic_ignore."""
    host = "test-vps"
    (tmp_path / "pbgui.ini").write_text("[main]\npbname=master\n", encoding="utf-8")
    monitor = SimpleNamespace(
        store=SimpleNamespace(host_meta={host: {"credential_active": False}})
    )
    monkeypatch.setattr(v7_instances, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(v7_instances, "_monitor", monitor)

    detail = v7_instances._host_dropdown_detail(host)
    message = asyncio.run(v7_instances._target_dynamic_ignore_incompatibility_detail(
        "dynbot",
        {"pbgui": {"dynamic_ignore": True, "enabled_on": host}},
    ))

    assert detail["credential_active"] is False
    assert detail["dynamic_ignore_allowed"] is False
    assert "has no active CMC credential pool" in message


def test_v7_get_hosts_returns_only_confirmed_pb7_hosts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The v7 editor host list excludes PB8-only and unknown targets."""
    host = "test-vps"
    (tmp_path / "pbgui.ini").write_text("[main]\npbname=master\n", encoding="utf-8")
    monitor = SimpleNamespace(
        pool=True,
        enabled_hosts={host, "pb8-only", "unknown"},
        store=SimpleNamespace(host_meta={host: {"credential_active": True}}),
    )
    monkeypatch.setattr(v7_instances, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(v7_instances, "_monitor", monitor)
    monkeypatch.setattr(
        v7_instances,
        "_host_pb7_runtime_capability",
        lambda name: {
            "pb7_capable": name in {"master", host},
            "pb7_capability_confirmed": name != "unknown",
            "pb7_capability_source": "test",
            "pb7_capability_reason": "test capability",
            "pb7_capability_stale": name == "unknown",
            "runtime_profile": "pb8" if name == "pb8-only" else "pb7",
            "setup_status": "successful",
        } if name != "unknown" else {
            "pb7_capable": None,
            "pb7_capability_confirmed": False,
            "pb7_capability_source": "test",
            "pb7_capability_reason": "unknown",
            "pb7_capability_stale": True,
            "runtime_profile": None,
            "setup_status": None,
        },
    )

    response = v7_instances.get_hosts(session=SimpleNamespace())

    assert response["hosts"] == ["disabled", "master", host]
    assert response["host_capabilities"]["pb8-only"]["pb7_capable"] is False
    assert response["host_capabilities"]["unknown"]["pb7_capable"] is None


def test_v7_managed_runtime_inventory_excludes_pb8_only_host(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Authoritative managed VPS setup metadata takes precedence over host-meta fallback."""

    (tmp_path / "pbgui.ini").write_text("[main]\npbname=master\n", encoding="utf-8")
    inventory = {
        "pb7-host": SimpleNamespace(runtime_profile="pb7", setup_status="successful"),
        "legacy-pb7": SimpleNamespace(runtime_profile="pb7", setup_status=None),
        "pb8-host": SimpleNamespace(runtime_profile="pb8", setup_status="successful"),
        "setup-incomplete": SimpleNamespace(runtime_profile="pb7", setup_status="failed"),
    }
    manager = SimpleNamespace(find_vps_by_hostname=lambda hostname: inventory.get(hostname))
    monkeypatch.setattr(vps_manager_api, "_service", SimpleNamespace(vpsmanager=manager))
    monkeypatch.setattr(v7_instances, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(
        v7_instances.pbgui_purefunc,
        "pb7_runtime_status",
        lambda: {"ready": True},
    )
    monkeypatch.setattr(
        v7_instances,
        "_monitor",
        SimpleNamespace(
            pool=True,
            enabled_hosts={"legacy-pb7", "pb7-host", "pb8-host", "setup-incomplete"},
            store=SimpleNamespace(host_meta={
                "legacy-pb7": {
                    "generated_at": time.time(),
                    "pb7v": "v7.12.0",
                    "pb7_config_schema": "v7.12.0",
                    "pb7py": "3.12",
                },
                "pb8-host": {
                    "generated_at": time.time(),
                    "pb7v": "v7.12.0",
                    "pb7_config_schema": "v7.12.0",
                    "pb7py": "3.12",
                },
            }),
        ),
    )

    response = v7_instances.get_hosts(session=SimpleNamespace())

    assert response["hosts"] == ["disabled", "master", "legacy-pb7", "pb7-host"]
    assert response["host_capabilities"]["legacy-pb7"]["pb7_capability_source"] == "host_meta"
    assert response["host_capabilities"]["setup-incomplete"]["pb7_capable"] is None
    assert response["host_capabilities"]["setup-incomplete"]["pb7_capability_confirmed"] is False
    assert response["host_capabilities"]["pb8-host"] == {
        "name": "pb8-host",
        "pb7_capable": False,
        "pb7_capability_confirmed": True,
        "pb7_capability_source": "vps_inventory",
        "pb7_capability_reason": "VPS runtime profile is pb8",
        "pb7_capability_stale": False,
        "runtime_profile": "pb8",
        "setup_status": "successful",
    }


def test_v7_unmanaged_runtime_requires_fresh_complete_host_meta(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only fresh complete PB7 host metadata confirms an unmanaged remote target."""

    (tmp_path / "pbgui.ini").write_text("[main]\npbname=master\n", encoding="utf-8")
    monkeypatch.setattr(v7_instances, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(v7_instances.time, "time", lambda: 1000.0)
    monkeypatch.setattr(vps_manager_api, "_service", SimpleNamespace(
        vpsmanager=SimpleNamespace(find_vps_by_hostname=lambda _hostname: None),
    ))
    monkeypatch.setattr(v7_instances, "_monitor", SimpleNamespace(store=SimpleNamespace(host_meta={
        "fresh": {
            "generated_at": 999.0,
            "pb7v": "v7.12.0",
            "pb7_config_schema": "v7.12.0",
            "pb7py": "3.12",
        },
        "stale": {
            "generated_at": 900.0,
            "pb7v": "v7.12.0",
            "pb7_config_schema": "v7.12.0",
            "pb7py": "3.12",
        },
        "incomplete": {
            "generated_at": 999.0,
            "pb7v": "N/A",
            "pb7_config_schema": "N/A",
            "pb7py": "N/A",
        },
    })))

    assert v7_instances._host_pb7_runtime_capability("fresh")["pb7_capable"] is True
    stale = v7_instances._host_pb7_runtime_capability("stale")
    assert stale["pb7_capable"] is None
    assert stale["pb7_capability_stale"] is True
    assert v7_instances._host_pb7_runtime_capability("incomplete")["pb7_capable"] is False


def test_v7_runtime_compatibility_blocks_incompatible_and_new_unknown_targets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Server-side save/restore compatibility rejects bypassed target selections."""

    instance_dir = tmp_path / "data" / "run_v7" / "legacy"
    instance_dir.mkdir(parents=True)
    (instance_dir / "config.json").write_text(
        json.dumps({"pbgui": {"enabled_on": "legacy-host"}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(v7_instances, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(v7_instances, "_monitor", None)

    monkeypatch.setattr(v7_instances, "_host_pb7_runtime_capability", lambda _hostname: {
        "pb7_capable": False,
        "pb7_capability_reason": "VPS runtime profile is pb8",
    })
    with pytest.raises(v7_instances.HTTPException) as incompatible:
        asyncio.run(v7_instances._ensure_target_runtime_compatible(
            "legacy",
            {"pbgui": {"enabled_on": "legacy-host"}},
        ))
    assert incompatible.value.status_code == 409

    monkeypatch.setattr(v7_instances, "_host_pb7_runtime_capability", lambda _hostname: {
        "pb7_capable": None,
        "pb7_capability_reason": "PB7 runtime metadata is stale",
    })
    asyncio.run(v7_instances._ensure_target_runtime_compatible(
        "legacy",
        {"pbgui": {"enabled_on": "legacy-host"}},
    ))
    with pytest.raises(v7_instances.HTTPException) as unknown:
        asyncio.run(v7_instances._ensure_target_runtime_compatible(
            "new-instance",
            {"pbgui": {"enabled_on": "legacy-host"}},
        ))
    assert unknown.value.status_code == 409


@pytest.mark.parametrize("target", ["../host", "host/name", "host\\name", "host\x00name", " host"])
def test_v7_runtime_compatibility_rejects_non_exact_target_paths(target: str) -> None:
    """Enabled targets must be exact single-component host identifiers."""

    with pytest.raises(v7_instances.HTTPException) as invalid:
        asyncio.run(v7_instances._ensure_target_runtime_compatible(
            "instance",
            {"pbgui": {"enabled_on": target}},
        ))

    assert invalid.value.status_code == 400


def test_v7_frontend_disables_unconfirmed_pb7_hosts() -> None:
    """The editor disables unconfirmed choices but preserves its configured assignment."""

    source = Path("frontend/v7_edit.html").read_text(encoding="utf-8")

    assert "payload.host_capabilities || {}" in source
    assert "capability[runEditorAdapter.capabilityKey] !== true" in source
    assert "capabilityKey: isV8 ? 'pb8_capable' : 'pb7_capable'" in Path(
        "frontend/js/run_editor_adapter.js"
    ).read_text(encoding="utf-8")
    assert "allHosts.indexOf(selected) < 0" in source
    assert "select.value = selected" in source


def test_v7_dynamic_ignore_does_not_treat_coindata_service_as_cmc_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The CoinData service being expected does not prove CMC enrichment is configured."""
    host = "test-vps"
    (tmp_path / "pbgui.ini").write_text("[main]\npbname=master\n", encoding="utf-8")
    monitor = SimpleNamespace(
        store=SimpleNamespace(host_meta={host: {"optional_services": {"PBCoinData": True}}})
    )
    monkeypatch.setattr(v7_instances, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(v7_instances, "_monitor", monitor)

    detail = v7_instances._host_dropdown_detail(host)

    assert detail["credential_active"] is None
    assert detail["dynamic_ignore_allowed"] is False


def test_v7_dynamic_ignore_blocks_unknown_cmc_status(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A target host with unknown CMC status is not accepted for dynamic_ignore."""
    host = "test-vps"
    (tmp_path / "pbgui.ini").write_text("[main]\npbname=master\n", encoding="utf-8")
    monitor = SimpleNamespace(store=SimpleNamespace(host_meta={host: {}}))
    monkeypatch.setattr(v7_instances, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(v7_instances, "_monitor", monitor)

    detail = v7_instances._host_dropdown_detail(host)
    message = asyncio.run(v7_instances._target_dynamic_ignore_incompatibility_detail(
        "dynbot",
        {"pbgui": {"dynamic_ignore": True, "enabled_on": host}},
    ))

    assert detail["credential_active"] is None
    assert detail["dynamic_ignore_allowed"] is False
    assert "has no confirmed active CMC credential pool" in message


def test_vps_deploy_shutdown_joins_controller_without_stopping_remote_job() -> None:
    """VPS Manager shutdown joins API controllers and blocks new Ansible launches."""
    service = object.__new__(VPSManagerService)
    service._deploy_shutdown = threading.Event()
    service._deploy_sessions_lock = threading.Lock()
    service._deploy_sessions = {}
    worker = threading.Thread(target=service._deploy_shutdown.wait)
    cluster_worker = threading.Thread(target=service._deploy_shutdown.wait)
    service._deploy_threads = {"deploy": worker}
    service._cluster_import_jobs_lock = threading.Lock()
    service._cluster_import_threads = {"cluster": cluster_worker}
    worker.start()
    cluster_worker.start()

    service.shutdown()

    assert not worker.is_alive()
    assert not cluster_worker.is_alive()
    assert service._deploy_threads == {}
    assert service._cluster_import_threads == {}
    with pytest.raises(ValueError, match="shutting down"):
        service._start_vps_deploy_host(
            "token",
            hostname="host",
            command="update",
            debug=False,
            extra_vars=None,
        )


def test_vps_inventory_sync_parses_unchanged_host_files_once(tmp_path, monkeypatch) -> None:
    """Repeated inventory syncs reuse unchanged host files but still re-apply disk state (#387)."""
    from contextlib import nullcontext

    host_file = tmp_path / "data" / "vpsmanager" / "hosts" / "vps-1" / "vps-1.json"
    host_file.parent.mkdir(parents=True)
    host_file.write_text(json.dumps({"_hostname": "vps-1", "ip": "10.0.0.1", "firewall_ssh_ips": ["1.1.1.1"]}), encoding="utf-8")
    monkeypatch.setattr(service_mod, "PBGDIR", str(tmp_path))
    service = object.__new__(VPSManagerService)
    service.vpsmanager = SimpleNamespace(vpss=[], update_status="", load_master=lambda: None)
    service._host_task_start_lock = lambda _hostname: nullcontext()
    reads: list[str] = []
    original_open = builtins.open

    def counting_open(file, *args, **kwargs):
        if str(file) == str(host_file):
            reads.append(str(file))
        return original_open(file, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", counting_open)

    service._sync_vps_inventory()
    vps = service.vpsmanager.vpss[0]
    vps.ip = "changed-in-memory"
    vps.firewall_ssh_ips.append("2.2.2.2")
    service._sync_vps_inventory()
    service._sync_vps_inventory()

    assert len(reads) == 1
    assert service.vpsmanager.vpss[0] is vps
    assert vps.ip == "10.0.0.1"
    assert vps.firewall_ssh_ips == ["1.1.1.1"]

    host_file.write_text(json.dumps({"_hostname": "vps-1", "ip": "10.0.0.2"}), encoding="utf-8")
    service._sync_vps_inventory()
    assert len(reads) == 2
    assert vps.ip == "10.0.0.2"

    host_file.unlink()
    service._sync_vps_inventory()
    assert service._host_inventory_cache == {}


def test_git_branch_remotes_use_one_git_process(monkeypatch) -> None:
    """Tracking remotes for many branches are read with one batched git call (#387)."""
    from backend.core import pbgui_purefunc

    calls: list[list[str]] = []

    def fake_run(command, **_kwargs):
        calls.append(command)
        return SimpleNamespace(
            returncode=0,
            stdout="branch.main.remote origin\nbranch.release.1.0.remote fork\nbranch.other.remote origin\n",
        )

    monkeypatch.setattr(pbgui_purefunc.subprocess, "run", fake_run)
    remotes = pbgui_purefunc.get_git_branch_remotes("/repo", ["main", "release.1.0", "missing", ""])

    assert remotes == {"main": "origin", "release.1.0": "fork"}
    assert len(calls) == 1
    assert calls[0][:4] == ["git", "-C", "/repo", "config"]
    assert pbgui_purefunc.get_git_branch_remotes("/repo", []) == {}
    assert len(calls) == 1


@pytest.mark.parametrize("refresh_synced", [True, False])
def test_vps_push_loop_syncs_inventory_once_per_tick(monkeypatch, refresh_synced) -> None:
    """Each tick applies disk state exactly once, also when another refresh holds the lock (#387)."""
    calls: list[object] = []
    service = SimpleNamespace(
        refresh=lambda force=False: calls.append(("refresh", force)) or refresh_synced,
        build_state=lambda sync_inventory=True: calls.append(("state", sync_inventory)) or {"ok": True},
    )

    class FakeWebSocket:
        async def send_json(self, payload) -> None:
            calls.append(("send", payload["type"]))

    async def stop_after_first_tick(_delay):
        raise asyncio.CancelledError()

    monkeypatch.setattr(vps_manager_api.asyncio, "sleep", stop_after_first_tick)
    asyncio.run(vps_manager_api._push_loop(FakeWebSocket(), service, {"view": "overview"}))

    assert calls == [("refresh", False), ("state", not refresh_synced), ("send", "state")]


def test_vps_refresh_reports_whether_it_synced_inventory() -> None:
    """A non-forced refresh skipped by lock contention tells callers that nothing was synced."""
    calls: list[str] = []
    service = object.__new__(VPSManagerService)
    service._refresh_lock = threading.Lock()
    service._sync_vps_inventory = lambda: calls.append("inventory")
    service._refresh_completed_linux_updates = lambda: None

    assert service.refresh() is True
    with service._refresh_lock:
        assert service.refresh() is False
    assert calls == ["inventory"]


def _instance_threshold_fixture():
    """Return synthetic readings and limits without accessing runtime data."""
    config = SimpleNamespace(mem_error_v7=500, swap_error_v7=100, cpu_error_v7=80,
                             error_error_v7=10, traceback_error_v7=5,
                             cpu_error_server=95, mem_error_server=128,
                             swap_error_server=128, disk_error_server=128)
    instance = {'u': 'isolated-bot', 'm': [0] * 10, 'c': 99, 'cpu_60s': 0,
                'cpu_60s_window': 60, 'et': 0, 'tt': 0}
    return config, instance


@pytest.mark.parametrize(('key', 'detail'), [
    ('memory', 'Memory 600MB > 500MB'), ('swap', 'Swap 120MB > 100MB'),
    ('cpu', 'CPU 60s avg 90% > 80%'), ('errors', 'Errors today 11 > 10'),
    ('tracebacks', 'Tracebacks today 6 > 5'),
])
def test_instance_alert_identifies_trigger_and_limit(key, detail):
    """Each strict instance threshold reports its own reading, limit and units."""
    config, instance = _instance_threshold_fixture()
    if key == 'memory':
        instance['m'][0] = 600 * 1024 * 1024
    elif key == 'swap':
        instance['m'][9] = 120 * 1024 * 1024
    else:
        field, value = {'cpu': ('cpu_60s', 90), 'errors': ('et', 11), 'tracebacks': ('tt', 6)}[key]
        instance[field] = value
    alerts = collect_live_alerts({}, {}, {'isolated-host': [instance]}, {}, config)
    assert len(alerts) == 1
    assert alerts[0]['triggered_thresholds'] == [key]
    assert alerts[0]['summary'].endswith(': ' + key)
    assert detail in alerts[0]['details']
    assert 'Current: Memory' in alerts[0]['details']


@pytest.mark.parametrize(('average', 'window', 'stale', 'expected'), [
    (90, 60, False, True), (80, 60, False, False), (20, 60, False, False),
    (90, 59, False, False), (90, 60, True, False),
])
def test_instance_alert_cpu_confirmation_and_equal_limits(average, window, stale, expected):
    """CPU uses fresh confirmed averages; equality on all metrics never triggers."""
    config, instance = _instance_threshold_fixture()
    instance.update(cpu_60s=average, cpu_60s_window=window, et=10, tt=5)
    instance['m'][0] = 500 * 1024 * 1024
    instance['m'][9] = 100 * 1024 * 1024
    alerts = collect_live_alerts({}, {}, {'isolated-host': [instance]}, {}, config,
                                 {'isolated-host': {'stale': stale}})
    assert bool(alerts) is expected
    if expected:
        assert alerts[0]['triggered_thresholds'] == ['cpu']


def test_instance_threshold_changes_preserve_acknowledgement_and_persistence(tmp_path):
    """Updated active payloads retain Ack and survive an on-disk AlertRecord round trip."""
    config, instance = _instance_threshold_fixture()
    instance['m'][0] = 600 * 1024 * 1024
    instance['m'][9] = 120 * 1024 * 1024
    instance.update(cpu_60s=90, et=11, tt=6)
    monitor = object.__new__(VPSMonitor)
    monitor._alerts = {}
    monitor.pool = SimpleNamespace(get_status_summary=lambda: {'connections': {}})
    monitor.store = SimpleNamespace(system={}, instances={'isolated-host': [instance]}, services={},
                                    streams={}, changed=threading.Event())
    monitor._monitor_config = config
    monitor._load_alert_routes = lambda: None
    monitor._prune_alert_history = lambda now=None: False
    monitor._update_cpu_threshold_state = lambda config: None
    monitor._alert_gui_routes = {monitor_mod.ALERT_KIND_INSTANCE: True}
    saved = tmp_path / 'alerts.json'
    monitor._alert_state_path = saved
    monitor._legacy_alert_state_path = tmp_path / 'legacy-alerts.json'
    monitor._hl_expiry_last_warned = {}
    emitted = []

    async def emit(alert):
        """Record notifications without contacting any external service."""
        emitted.append(alert.id)

    monitor._emit_problem_event = emit
    asyncio.run(monitor._sync_live_alerts())
    alert = next(iter(monitor._alerts.values()))
    assert alert.triggered_thresholds == ['memory', 'swap', 'cpu', 'errors', 'tracebacks']
    assert all(key in alert.summary for key in alert.triggered_thresholds)
    assert monitor.acknowledge_alert(alert.id) is True
    config.mem_error_v7 = 550
    config.swap_error_v7 = 150
    asyncio.run(monitor._sync_live_alerts())
    assert len(monitor._alerts) == 1
    assert alert.triggered_thresholds == ['memory', 'cpu', 'errors', 'tracebacks']
    assert '600MB > 550MB' in alert.details
    assert alert.acknowledged is True
    assert emitted == [alert.id]
    restored = monitor_mod.AlertRecord.from_dict(json.loads(saved.read_text())['alerts'][alert.id])
    assert restored.to_dict() == alert.to_dict()
    reloaded = object.__new__(VPSMonitor)
    reloaded._alert_state_path = saved
    reloaded._legacy_alert_state_path = tmp_path / 'legacy-alerts.json'
    reloaded._load_alert_state()
    reloaded._load_alert_routes = lambda: None
    reloaded._prune_alert_history = lambda now=None: False
    history = reloaded.list_alert_history()
    assert len(history) == 1
    assert history[0]['triggered_thresholds'] == alert.triggered_thresholds
    assert history[0]['details'] == alert.details
    assert history[0]['acknowledged'] is True


@pytest.mark.parametrize(('metric', 'reading', 'limit', 'unit'), [
    ('memory', 500 * 1024 * 1024 + 1, 500.0, 'MB'),
    ('memory', 600 * 1024 * 1024, 500.000001, 'MB'),
    ('swap', 100 * 1024 * 1024 + 1, 100.0, 'MB'),
    ('cpu', 80.00000000000001, 80.0, '%'),
    ('errors', 11, 10.000001, ''),
    ('tracebacks', 6, 5.000001, ''),
])
def test_instance_alert_comparison_retains_reading_and_limit_precision(metric, reading, limit, unit):
    """Displayed comparisons must preserve distinct readings and exact configured float limits."""
    config, instance = _instance_threshold_fixture()
    if metric == 'memory':
        instance['m'][0] = reading
        config.mem_error_v7 = limit
        expected_reading = reading / 1024 / 1024
    elif metric == 'swap':
        instance['m'][9] = reading
        config.swap_error_v7 = limit
        expected_reading = reading / 1024 / 1024
    else:
        instance_field, config_field = {
            'cpu': ('cpu_60s', 'cpu_error_v7'),
            'errors': ('et', 'error_error_v7'),
            'tracebacks': ('tt', 'traceback_error_v7'),
        }[metric]
        instance[instance_field] = reading
        setattr(config, config_field, limit)
        expected_reading = reading
    alert, = collect_live_alerts({}, {}, {'isolated-host': [instance]}, {}, config)
    assert alert['triggered_thresholds'] == [metric]
    comparison = alert['details'].splitlines()[0]
    left, right = comparison.split(' > ')
    displayed_reading = left.rsplit(' ', 1)[1]
    displayed_limit = right
    if unit:
        assert displayed_reading.endswith(unit) and displayed_limit.endswith(unit)
        displayed_reading = displayed_reading[:-len(unit)]
        displayed_limit = displayed_limit[:-len(unit)]
    assert float(displayed_reading) == expected_reading
    assert float(displayed_limit) == limit
    assert float(displayed_reading) > float(displayed_limit)


@pytest.mark.parametrize('case', ['enabled', 'disabled', 'inactive', 'disabled-inactive', 'missing', 'legacy'])
def test_systemd_preview_and_status_ignore_optional_service_runtime_state(monkeypatch, case):
    """Installation, not enabled/running state, determines migration in preview and status."""
    from unittest.mock import Mock
    service = object.__new__(VPSManagerService)
    service._require_vps = lambda host: SimpleNamespace(hostname='fixture', user='fixture', ip='192.0.2.1', remote_pbgui_dir='/home/fixture/pbgui')
    service._store_session_secrets = lambda *args: None
    service._session_secret_value = lambda *args: ''
    service._get_monitor_state = lambda: {}
    service._get_host_telemetry = lambda *args: {}
    service._credential_capability_metadata = lambda *args: {'credential_active': False}
    values = {key: 'yes' for key in ['pbgui_dir_exists', 'python_exists', 'systemctl_exists', 'systemd_user_manager', 'pbdata_configured']}
    values['start_sh_exists'] = 'yes' if case == 'legacy' else 'no'
    unit = {'unit': 'pbgui-pbdata.service', 'exists': 'no' if case == 'missing' else 'yes',
            'enabled': 'disabled' if 'disabled' in case else 'enabled',
            'active': 'inactive' if 'inactive' in case else 'active'}
    out = '\n'.join('KV\t'+key+'\t'+value for key, value in values.items())
    out += '\nSECTION\tunits\tBEGIN\npbgui-pbcluster.service\tyes\tenabled\tactive\n'
    out += '\t'.join(unit[key] for key in ['unit', 'exists', 'enabled', 'active'])+'\nSECTION\tunits\tEND\n'
    ssh = Mock()
    output = Mock()
    output.read.return_value = out.encode()
    output.channel.recv_exit_status.return_value = 0
    ssh.exec_command.return_value = (None, output, io.BytesIO())
    monkeypatch.setattr(service_mod, '_strict_ssh_client', lambda: ssh)
    result = service.preview_vps_systemd_migration('fixture-token', 'fixture', {})
    complete = case not in ['missing', 'legacy']
    assert result['migration_complete'] is complete
    assert result['can_migrate'] is (not complete)
    if complete:
        assert not any(action['needed'] for action in result['actions'])
    status = service._build_vps_systemd_migration_status_from_preview(service._parse_vps_systemd_migration_preview(out))
    assert status['migration_complete'] is complete
    assert status['migration_needed'] is (not complete)
    ssh.close.assert_called_once()


@pytest.mark.parametrize('case', ['disabled', 'missing', 'legacy', 'unknown'])
def test_migration_reinterprets_existing_agent_evidence_without_autostart_requirement(case):
    """Existing agents' old needed status is normalized without changing host services."""
    service = object.__new__(VPSManagerService)
    service._vps_systemd_migration_status_cache = {}
    service._vps_systemd_migration_task_overlay = lambda *args: None
    raw = {'state': 'needed', 'migration_complete': False, 'migration_needed': True,
           'pbgui_dir_exists': True, 'python_exists': True, 'systemctl_exists': True,
           'systemd_user_manager': True, 'legacy_process_count': 0,
           'legacy_cron_count': int(case == 'legacy'), 'legacy_start_sh_exists': False,
           'required_units': [{'unit': 'pbgui-pbdata.service', 'exists': 'no' if case == 'missing' else 'yes', 'enabled': 'disabled', 'active': 'inactive'}]}
    if case == 'unknown': del raw['systemd_user_manager']
    service._host_meta = lambda state: {'systemd_migration': raw}
    result = service._get_vps_systemd_migration_status(SimpleNamespace(hostname='fixture'), {}, quick=True)
    assert result['migration_complete'] is (case == 'disabled')
    assert result['migration_needed'] is (case != 'disabled')
    assert raw['migration_complete'] is False


@pytest.mark.parametrize("playbook_path", ["vps-update-pbgui.yml", "vps-switch-pbgui-branch.yml", "vps-update-pb.yml"])
def test_remote_pbgui_updates_restart_active_pbdata_without_changing_autostart(playbook_path):
    """Remote updates refresh existing PBData while keeping its optional state."""
    source = Path("playbooks", playbook_path).read_text(encoding="utf-8")
    handlers = source.split("  handlers:", 1)[1]
    assert "--no-disable-pbdata" in handlers
    helper = "script: ../setup/vps_service_control.sh" if "switch-" in playbook_path else 'setup/update.py" service'
    restart = next(line for line in handlers.splitlines() if helper + " restart PBCluster" in line)
    assert " PBData " in restart
    assert "pbdata" not in next(line for line in source.splitlines() if "pbgui_enabled_services:" in line)
