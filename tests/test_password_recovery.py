"""Exercise PBGui password upgrades and local recovery on disposable installations."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import pty
import select
import shutil
import stat
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from fastapi import HTTPException, Response
import pytest
from starlette.requests import Request
from starlette.websockets import WebSocketState
import toml

from api import auth
from backend.credentials import pbgui_auth_store as store


@pytest.fixture
def installation(tmp_path, monkeypatch):
    """Use temporary auth, token and executable paths, with no service dependencies."""
    root = tmp_path / "pbgui"
    root.mkdir()
    for file in ("setup/pbgui.sh", "backend/credentials/pbgui_auth_store.py", "backend/core/secure_files.py", "backend/core/file_lock.py"):
        (root / file).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(Path(store.__file__).resolve().parents[2] / file, root / file)
    (tmp_path / "venv_pbgui").symlink_to(sys.prefix, target_is_directory=True)
    path = root / "data/auth/secrets.toml"
    monkeypatch.setattr(auth, "PBGDIR", root)
    monkeypatch.setattr(auth, "pbgui_auth_secrets_path", lambda: path)
    monkeypatch.setattr(auth, "_bootstrap_payload", lambda session: {"authenticated": bool(session)})
    monkeypatch.setattr(auth, "_clear_vps_manager_secrets", Mock())
    monkeypatch.setattr(auth, "_log", Mock())
    monkeypatch.setattr(auth, "_login_attempts", {})
    monkeypatch.setattr(auth, "load_ini", lambda *_: "0.0.0.0")
    return root, path


def _terminal(root, first, second):
    """Run the real shell command on a private PTY, checking both hidden prompts."""
    master, slave = pty.openpty()
    try:
        with subprocess.Popen([root / "setup/pbgui.sh", "reset-password"], cwd=root.parent,
                              stdin=slave, stdout=slave, stderr=slave, start_new_session=True) as proc:
            try:
                output = b""
                for prompt, value in [(b"New password: ", first), (b"Confirm new password: ", second)]:
                    while prompt not in output:
                        assert select.select([master], [], [], 8)[0], "Missing password prompt"
                        output += os.read(master, 4096)
                    os.write(master, value.encode() + b"\n")
                code = proc.wait(timeout=10)
                while select.select([master], [], [], 0)[0]:
                    output += os.read(master, 4096)
                assert first.encode() not in output and second.encode() not in output
                return code
            finally:
                if proc.poll() is None:
                    proc.kill()
    finally:
        os.close(slave)
        os.close(master)


def _request():
    """Return a same-origin request for synthetic login and password changes."""
    return Request({"type": "http", "method": "POST", "scheme": "https", "path": "/",
                    "headers": [(b"host", b"pbgui.test")], "client": ("127.0.0.1", 1)})


@pytest.mark.parametrize("previous", [None, "malformed =", 'auth_mode = "disabled"', 'password = "old-fixture"'])
def test_interactive_reset_replaces_credentials_and_revokes_sessions(installation, previous):
    """The real CLI works without an old credential and invalidates all live sessions."""
    root, path = installation
    if previous is not None:
        path.parent.mkdir(parents=True)
        path.write_text(previous)
    sessions = [auth.generate_token(user) for user in ("welcome:fixture", "api", "passwordless:fixture")]
    unrelated = root / "data/api_tokens/other.json"
    unrelated.write_text("{}")
    assert _terminal(root, "new-private-fixture", "new-private-fixture") == 0
    assert unrelated.is_file()
    settings = toml.load(path)
    assert set(settings) == {"auth_mode", "password_hash"}
    assert settings["auth_mode"] == "password" and settings["password_hash"].startswith("$argon2id$")
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    for session in sessions:
        assert auth.validate_token(session.token) is None
        assert auth.refresh_token(session.token) is None
    with pytest.raises(HTTPException) as rejected:
        auth.login(auth.LoginRequest(password="old-fixture"), _request(), Response())
    assert rejected.value.status_code == 401
    result = auth.login(auth.LoginRequest(password="new-private-fixture"), _request(), Response())
    assert result["authenticated"] and "password_hash" not in result


def test_cancel_or_mismatch_leaves_state_untouched(installation):
    """No credentials are accepted on argv, piped stdin or a mismatched confirmation."""
    root, path = installation
    store.install_password(root, "original")
    original = path.read_bytes()
    token = auth.generate_token("fixture")
    assert _terminal(root, "one-fixture", "two-fixture") != 0
    for args in (["reset-password"], ["reset-password", "extra"]):
        result = subprocess.run([root / "setup/pbgui.sh", *args], input=b"fixture\nfixture\n",
                                capture_output=True, timeout=10)
        assert result.returncode and b"fixture" not in result.stdout + result.stderr
    assert path.read_bytes() == original
    assert auth.validate_token(token.token) == token


@pytest.mark.parametrize("problem", ["wrong_owner", "linked_settings", "linked_tokens", "empty"])
def test_reset_refuses_unsafe_storage_or_empty_input(installation, monkeypatch, problem):
    """Fail before altering credentials, sessions or files outside the installation."""
    root, path = installation
    store.install_password(root, "original")
    session = auth.generate_token("fixture")
    monkeypatch.setattr(store.sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(store.getpass, "getpass", Mock(return_value=""))
    if problem == "wrong_owner":
        monkeypatch.setattr(store.os, "geteuid", lambda: -1)
    if problem == "linked_settings":
        path.rename(root / "outside")
        path.symlink_to(root / "outside")
    if problem == "linked_tokens":
        (root / "data/api_tokens").rename(root / "outside")
        (root / "data/api_tokens").symlink_to(root / "outside", target_is_directory=True)
    with pytest.raises((ValueError, PermissionError)):
        store.reset_password(root)
    if problem != "empty":
        store.getpass.getpass.assert_not_called()
    assert store.verify_password(toml.load(path)["password_hash"], "original")
    assert (root / "data/api_tokens" / f"{session.token}.json").exists()


def test_concurrent_migration_keeps_password_and_warning(installation):
    """Concurrent first reads publish one salted hash and preserve the old default warning."""
    _, path = installation
    path.parent.mkdir(parents=True)
    path.write_text(toml.dumps({"password": store._LEGACY_DEFAULT}))
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(store.load_settings, [path] * 4))
    assert all(item == results[0] for item in results)
    assert store._LEGACY_DEFAULT not in path.read_text()
    assert auth._password_state()["security_warnings"]
    assert store.verify_password(results[0]["password_hash"], store._LEGACY_DEFAULT)


def test_reset_closes_websocket_and_blocks_stale_change(installation, monkeypatch):
    """The running API observes CLI revocation on the next watchdog cycle."""
    root, path = installation
    store.install_password(root, "before")
    session = auth.generate_token("fixture")
    socket = Mock(client_state=WebSocketState.CONNECTED, close=AsyncMock())
    monkeypatch.setattr(store.sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(store.getpass, "getpass", lambda _: "after")
    store.reset_password(root)
    asyncio.run(asyncio.wait_for(auth._websocket_auth_watchdog(socket, session.token), timeout=4))
    socket.close.assert_awaited_once_with(code=4001, reason="Session expired or revoked")
    with pytest.raises(HTTPException) as exc:
        auth._rotate_password(auth.PasswordChangeRequest(current_password="after", new_password="stale"),
                              "fixture", session.token)
    assert exc.value.status_code == 401
    assert store.verify_password(store.load_settings(path)["password_hash"], "after")


def test_real_password_change_works_after_migration(installation):
    """Verify the prior password and rotate the current session without storing plaintext."""
    _, path = installation
    path.parent.mkdir(parents=True)
    path.write_text('password = "original-fixture"')
    old = auth.generate_token("fixture")
    with pytest.raises(HTTPException) as exc:
        auth._rotate_password(auth.PasswordChangeRequest(current_password="wrong", new_password="other"),
                              "fixture", old.token)
    assert exc.value.status_code == 400 and auth.validate_token(old.token) == old
    _, _, revoked, new = auth._rotate_password(
        auth.PasswordChangeRequest(current_password="original-fixture", new_password="changed-fixture"),
        "fixture", old.token,
    )
    assert revoked == [old.token] and auth.validate_token(old.token) is None
    assert auth.validate_token(new.token) == new
    assert "fixture" not in path.read_text()
    assert store.verify_password(store.load_settings(path)["password_hash"], "changed-fixture")


@pytest.mark.parametrize("invalid", [
    {"auth_mode": "password", "password_hash": "bad-fixture"},
    {"auth_mode": "password", "password": "old-fixture", "password_hash": "bad-fixture"},
    {"auth_mode": "disabled", "password_hash": "bad-fixture"},
])
def test_invalid_hash_never_falls_back_to_plaintext_or_disabled(installation, invalid):
    """A damaged or ambiguous hash must stop session creation without modifying the file."""
    _, path = installation
    path.parent.mkdir(parents=True)
    path.write_text(toml.dumps(invalid))
    with pytest.raises(HTTPException) as exc:
        auth.login(auth.LoginRequest(password="old-fixture"), _request(), Response())
    assert exc.value.status_code == 500 and "fixture" not in exc.value.detail
    assert toml.load(path) == invalid


def test_salt_is_unique_and_login_keeps_unicode(installation):
    """Equal Unicode passwords receive different salts and verify exactly."""
    _, path = installation
    password = "Fïxture-密碼-🔐"
    path.parent.mkdir(parents=True)
    path.write_text(toml.dumps({"password": password}), encoding="utf-8")
    first = store.load_settings(path)
    second = store.password_settings(password)
    assert first["password_hash"] != second["password_hash"]
    assert auth.login(auth.LoginRequest(password=password), _request(), Response())["authenticated"]
