"""Exercise the sole login configuration path with isolated fake credentials."""

from unittest.mock import Mock

import pytest
from fastapi import HTTPException, Response

from api import auth
from backend.credentials.pbgui_auth_store import _LEGACY_DEFAULT, verify_password


@pytest.fixture
def auth_files(monkeypatch, tmp_path):
    """Keep all credential and session operations inside this temporary installation."""
    current = tmp_path / "data" / "auth" / "secrets.toml"
    old = tmp_path / ".streamlit" / "secrets.toml"
    old.parent.mkdir()
    old.write_text('password = "retired-fixture"\n', encoding="utf-8")
    monkeypatch.setattr(auth, "PBGDIR", tmp_path)
    monkeypatch.setattr(auth, "pbgui_auth_secrets_path", lambda: current)
    monkeypatch.setattr(auth, "load_ini", lambda *_: "127.0.0.1")
    monkeypatch.setattr(auth, "require_same_origin", Mock())
    monkeypatch.setattr(auth, "_log", Mock())
    monkeypatch.setattr(auth, "generate_token", Mock())
    monkeypatch.setattr(auth, "_get_or_create_passwordless_session", Mock())
    return current, old


@pytest.mark.parametrize("problem", [
    "missing", "deleted", "linked_file", "linked_directory", "invalid_text",
    "invalid_toml", "empty", "missing_password", "invalid_mode", "invalid_password",
])
def test_invalid_auth_config_prevents_new_sessions(auth_files, problem):
    """No old file, default password or implicit no-login mode can restore access."""
    current, old = auth_files
    if problem == "deleted":
        auth._write_auth_secrets_toml(auth.password_settings("current-fixture"))
        current.unlink()
    elif problem == "linked_directory":
        current.parent.parent.mkdir()
        current.parent.symlink_to(old.parent, target_is_directory=True)
    elif problem == "linked_file":
        current.parent.mkdir(parents=True)
        current.symlink_to(old)
    elif problem != "missing":
        current.parent.mkdir(parents=True)
        current.write_bytes({
            "invalid_text": b"\xff",
            "invalid_toml": b'password = "invalid-fixture',
            "empty": b"",
            "missing_password": b'auth_mode = "password"',
            "invalid_mode": b'auth_mode = "invalid-fixture"',
            "invalid_password": b"password = false",
        }[problem])
    state = auth._password_state()
    assert state["mode"] == "error" and not state["missing"]
    assert "fixture" not in state["error"]
    for password in ("retired-fixture", _LEGACY_DEFAULT):
        with pytest.raises(HTTPException) as denied:
            auth.login(auth.LoginRequest(password=password), None, Response())
        assert denied.value.status_code == 500
    with pytest.raises(HTTPException) as denied:
        auth.passwordless_session(None, Response())
    assert denied.value.status_code == 500
    auth.generate_token.assert_not_called()
    auth._get_or_create_passwordless_session.assert_not_called()
    if problem in {"missing", "deleted"}:
        assert not current.exists()


@pytest.mark.parametrize("config,mode", [
    ({"password": "current-fixture"}, "password"),
    ({"auth_mode": "password", "password": "current-fixture"}, "password"),
    ({"auth_mode": "disabled"}, "disabled"),
    ({"password": ""}, "disabled"),
    ({"auth_mode": "disabled", "password": ""}, "disabled"),
])
def test_current_auth_file_is_authoritative(auth_files, config, mode):
    """Installed credentials and explicitly disabled authentication remain usable."""
    current, old = auth_files
    import toml
    current.parent.mkdir(parents=True)
    current.write_text(toml.dumps(config), encoding="utf-8")
    state = auth._password_state()
    assert not state["error"] and state["mode"] == mode
    if mode == "password":
        assert verify_password(state["password_hash"], config["password"])
        assert "current-fixture" not in current.read_text()
    assert "password" not in toml.load(current)
    before = current.stat().st_mtime_ns
    assert auth._password_state() == state
    assert current.stat().st_mtime_ns == before
    assert old.exists()
