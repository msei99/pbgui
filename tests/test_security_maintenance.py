"""Offline regressions for defense-in-depth changes in the security review."""

import ast
import asyncio
import json
from pathlib import Path
from unittest.mock import MagicMock, Mock, call

import pytest
from fastapi import HTTPException

from api import backtest_v7, dashboard, v7_instances
from backend.ai import ai_analysis_sandbox
from backend.core.logging_helpers import _redact_text
from setup.installer import core, ssh
from backend.support import support_debug
from backend.vast import vast_rsync
from backend.vast import vast_transfer

ROOT = Path(__file__).resolve().parents[1]


def test_analysis_filter_covers_queued_signals():
    """Check the policy without sending any signals."""
    assert {"rt_sigqueueinfo", "rt_tgsigqueueinfo", "kill", "tgkill"} <= set(ai_analysis_sandbox._DENIED_SYSCALLS)


@pytest.mark.parametrize("value", ["sk-proj-" + "z" * 40, "ghp_" + "t" * 36,
                                   "github_pat_" + "b" * 60, "0x" + "e" * 64])
def test_diagnostics_hide_unlabelled_credentials(value):
    """Free-form log and exported diagnostic text should not echo provider credentials."""
    for scrub in (_redact_text, support_debug.text):
        clean = scrub(f"issue ({value}) retry")
        assert value not in clean and "[REDACTED]" in clean
        public = "0x" + "1" * 40
        assert scrub(public) == public
        assert scrub("task-" + "a" * 32) == "task-" + "a" * 32


def test_vast_channels_preserve_pinning_without_forwarding(monkeypatch, tmp_path):
    """Inspect both generated argument lists without spawning SSH."""
    connection = object.__new__(vast_transfer.WorkerConnection)
    connection.identifier = connection.lease_id = "b" * 32
    connection.host, connection.port, connection.identity_directory = "8.8.8.8", 22, tmp_path
    seen = [vast_rsync.ssh_arguments(connection)]

    def capture(args, **kwargs):
        """Stop before process creation."""
        seen.append(args)
        raise InterruptedError("fixture")

    monkeypatch.setattr(vast_transfer.WorkerConnection, "check_upload", lambda *_: None)
    monkeypatch.setattr(vast_transfer, "check_work", lambda: None)
    monkeypatch.setattr(vast_transfer.subprocess, "Popen", capture)
    with pytest.raises((InterruptedError, vast_transfer.VastError)):
        connection.command("true")
    assert len(seen) == 2
    for args in seen:
        assert args[:3] == ["ssh", "-F", "/dev/null"]
        assert {"ForwardAgent=no", "StrictHostKeyChecking=yes", "ClearAllForwardings=yes",
                "HostKeyAlias=pbgui-" + connection.lease_id} <= set(args)


@pytest.mark.parametrize("filename", ["config", "CONFIG", "config_run", "ignored_coins", "approved_coins",
                                      "../other", "bad\\name", "bad\x00name", "", ".."])
def test_coin_routes_protect_managed_files(monkeypatch, tmp_path, filename):
    """All three coin methods and both override aliases must agree."""
    monkeypatch.setattr(v7_instances, "PBGDIR", tmp_path)
    directory = tmp_path / "data/run_v7/example"
    directory.mkdir(parents=True)
    target = directory / "config.json"
    target.write_text('{"version": 2}')
    for action in (
        lambda: v7_instances.get_coin_config("example", filename),
        lambda: v7_instances.save_coin_config("example", filename, {"bot": {}}),
        lambda: v7_instances.delete_coin_config("example", filename),
        lambda: v7_instances.get_instance_override_config("example", filename + ".json"),
        lambda: asyncio.run(v7_instances.save_instance_override_config("example", filename + ".json", None)),
    ):
        with pytest.raises(HTTPException) as exc:
            action()
        assert exc.value.status_code == 400
    assert target.read_text() == '{"version": 2}'


def test_coin_config_preserves_other_fields_and_rejects_links(monkeypatch, tmp_path):
    """Ordinary override updates retain unrelated sparse fields."""
    monkeypatch.setattr(v7_instances, "PBGDIR", tmp_path)
    directory = tmp_path / "data/run_v7/example"
    directory.mkdir(parents=True)
    path = directory / "BTC.json"
    path.write_text('{"live": {"fixture": 1}}')
    v7_instances.save_coin_config("example", "BTC", {"bot": {"long": {}}})
    assert json.loads(path.read_text()) == {"bot": {"long": {}}, "live": {"fixture": 1}}
    assert v7_instances.get_coin_config("example", "BTC") == {"bot": {"long": {}}}
    (directory / "other.json").symlink_to(path)
    with pytest.raises(HTTPException):
        v7_instances.save_coin_config("example", "other", {"bot": {}})
    v7_instances.delete_coin_config("example", "BTC")
    assert not path.exists()


def test_reserved_backtest_override(monkeypatch, tmp_path):
    """Do not replace the main backtest bundle through the sparse override editor."""
    monkeypatch.setattr(backtest_v7, "_bt_configs_dir", lambda: tmp_path)
    with pytest.raises(HTTPException):
        backtest_v7.save_override_config("test", "backtest.json", {})
    backtest_v7.save_override_config("test", "BTC.json", {"bot": {}})
    assert json.loads((tmp_path / "test/BTC.json").read_text()) == {"bot": {}, "live": {}}


def test_pending_limits_preserve_edits(monkeypatch):
    """Refuse excess only, permit updates and release storage on discard."""
    monkeypatch.setattr(dashboard, "_pending_full_configs", {})
    monkeypatch.setattr(dashboard, "_MAX_PENDING_DASHBOARDS", 2)
    monkeypatch.setattr(dashboard, "_MAX_DRAFT_BYTES", 32)
    monkeypatch.setattr(dashboard, "_MAX_PENDING_BYTES", 35)
    for name in ("a", "b"):
        dashboard.set_pending_full({"rows": 1}, name)
    dashboard.set_pending_full({"rows": 2}, "a")
    for name, value, status in [("c", "x", 409), ("a", "a" * 40, 413), ("a", "a" * 16, 409)]:
        with pytest.raises(HTTPException) as exc:
            dashboard.set_pending_full({"rows": value}, name)
        assert exc.value.status_code == status
    assert dashboard.get_pending_full("a")["config"] == {"rows": 2}
    dashboard.discard_pending_full("b")
    dashboard.set_pending_full({"rows": 4}, "c")


@pytest.mark.parametrize("value, expected", [
    ("", ([], False)), ("null", ([], False)), ("*", (["*"], False)),
    ("https://gui.test, null, file://host, https://name@host", (["https://gui.test"], True)),
    ("http://[::1]:8000,http://vpn_host:9000", (["http://[::1]:8000", "http://vpn_host:9000"], True)),
])
def test_configured_cors(value, expected):
    """Read only the isolated server helper without starting the real API."""
    tree = ast.parse((ROOT / "backend/services/PBApiServer.py").read_text())
    helper = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_configured_cors")
    env = {"load_ini": lambda *_: value, "_log": Mock(), "SERVICE": "fixture"}
    exec(compile(ast.Module(body=[helper], type_ignores=[]), "cors-fixture", "exec"), env)
    assert env["_configured_cors"]() == expected


def test_private_sftp_upload():
    """Exclusive create and restrict permissions before transmitting any JSON."""
    connection = object.__new__(ssh.SSHConnection)
    client = MagicMock()
    connection._require_client = lambda: client
    sftp = client.open_sftp.return_value.__enter__.return_value
    handle = sftp.open.return_value.__enter__.return_value
    connection.put_text("fixture", "example")
    sftp.open.assert_called_once_with("fixture", "wx")
    assert handle.method_calls == [call.chmod(0o600), call.write("example")]


def test_interrupted_install_attempts_cleanup(tmp_path, monkeypatch):
    """A stopped bootstrap should not leave its password file when SSH still works."""
    config = core.RemoteMasterConfig.from_mapping({"remote_host": "fixture.invalid", "ssh_password": "fixture"})
    monkeypatch.setattr(core.RemoteMasterConfig, "validate", lambda self: None)
    monkeypatch.setattr(core, "ensure_local_public_key", lambda _: "public")
    monkeypatch.setattr(core, "_remote_installer_wheel_target", lambda _: {})
    monkeypatch.setattr(core, "_require_command", lambda *_: "python")
    monkeypatch.setattr(core, "_runtime_products", lambda _: [])
    client = MagicMock()
    client.__enter__.return_value = client
    monkeypatch.setattr(core, "SSHConnection", lambda **kwargs: client)
    client.run_stream.side_effect = [0, KeyboardInterrupt, 0]
    with pytest.raises(KeyboardInterrupt):
        core.run_remote_master_install(config, Mock(), tmp_path)
    path, content = client.put_text.call_args.args
    assert "ssh_password" not in json.loads(content)
    assert client.run_stream.call_args.args[0] == "rm -f -- " + path


def test_downloaded_installer_artifacts_are_private(tmp_path):
    """Downloading a profile must never create a world-readable destination."""
    connection = object.__new__(ssh.SSHConnection)
    client = MagicMock()
    connection._require_client = lambda: client
    handle = client.open_sftp.return_value.__enter__.return_value.open.return_value.__enter__.return_value
    handle.read.return_value = b"synthetic-profile"
    target = tmp_path / "fixture.ovpn"
    connection.get_file("fixture", target)
    assert target.read_bytes() == b"synthetic-profile"
    assert target.stat().st_mode & 0o777 == 0o600
