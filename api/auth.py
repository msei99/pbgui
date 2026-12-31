"""Authentication, welcome page, and setup helpers for FastAPI endpoints."""

import asyncio
from functools import wraps
from collections import deque
from dataclasses import dataclass, field
import hashlib
import ipaddress
import json
import math
import re
import threading
import time
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, WebSocket
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from pydantic import BaseModel
from starlette._utils import get_route_path
from starlette.datastructures import MutableHeaders
from starlette.websockets import WebSocketState

from backend.core.logging_helpers import human_log as _log
from backend.core.ini_settings import apply_metadata_for
from backend.core.pbgui_purefunc import (
    PBGDIR,
    PBGUI_SERIAL,
    PBGUI_VERSION,
    load_ini,
    pb7_runtime_status,
    pb8_runtime_status,
    pbgui_auth_secrets_path,
    save_ini_section,
)
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory
from backend.credentials.pbgui_auth_store import auth_transaction, load_settings, password_settings, session_ids, verify_password, write_settings
from argon2.exceptions import HashingError, InvalidHashError

router = APIRouter()
SERVICE = "Auth"
SESSION_COOKIE_NAME = "pbgui_session"
_websocket_sessions: dict[str, set[WebSocket]] = {}
_websocket_watchdogs: dict[WebSocket, asyncio.Task] = {}
_LOGIN_FAILURE_WINDOW_SECONDS = 5 * 60
_LOGIN_FAILURE_LIMIT = 5
_LOGIN_INITIAL_LOCK_SECONDS = 30
_LOGIN_MAX_LOCK_SECONDS = 15 * 60
_LOGIN_STATE_TTL_SECONDS = 60 * 60
_LOGIN_STATE_MAX_ENTRIES = 4096
_PASSWORDLESS_SESSION_LIMIT = 4096
_LOGIN_BLOCK_LOG_RE = re.compile(
    r"^(?P<timestamp>\S+) \[Auth\] \[WARNING\] Login temporarily blocked for client "
    r"(?P<client>.+?) after repeated failures; retry in (?P<retry>\d+)s"
    r"(?:; event (?P<event_id>[a-f0-9]+))?$"
)


@dataclass
class _LoginAttemptState:
    """Process-local failed-login history for one direct client address."""

    failures: deque[float] = field(default_factory=deque)
    lock_until: float = 0.0
    lock_level: int = 0
    last_seen: float = 0.0


_login_attempts: dict[str, _LoginAttemptState] = {}
_login_attempts_lock = threading.Lock()
_login_block_count = 0
_login_last_block: dict[str, object] | None = None
_login_security_history_loaded = False
_passwordless_sessions_lock = threading.Lock()


def _login_now() -> float:
    """Return the wall-clock timestamp used by login-throttle calculations."""
    return time.time()


def _prune_login_attempts(now: float) -> None:
    """Remove inactive throttle entries while the registry lock is held."""
    expired = [
        host for host, state in _login_attempts.items()
        if now - state.last_seen >= _LOGIN_STATE_TTL_SECONDS
    ]
    for host in expired:
        _login_attempts.pop(host, None)


def _ensure_login_security_history() -> None:
    """Load retained login-lock history once while the throttle lock is held."""
    global _login_block_count, _login_last_block, _login_security_history_loaded
    if _login_security_history_loaded:
        return
    count = 0
    last_block = None
    log_dir = Path(PBGDIR) / "data" / "logs"
    for path in (log_dir / "Auth.log.1", log_dir / "Auth.log"):
        try:
            with path.open("r", encoding="utf-8", errors="replace") as handle:
                for line in handle:
                    match = _LOGIN_BLOCK_LOG_RE.match(line.strip())
                    if not match:
                        continue
                    count += 1
                    last_block = {
                        "blocked_at": match.group("timestamp"),
                        "client": match.group("client"),
                        "retry_seconds": int(match.group("retry")),
                    }
                    if match.group("event_id"):
                        last_block["event_id"] = match.group("event_id")
        except OSError:
            continue
    _login_block_count = count
    _login_last_block = last_block
    _login_security_history_loaded = True


def _login_security_ack_path() -> Path:
    """Return the private persisted login-security acknowledgement path."""
    return Path(PBGDIR) / "data" / "auth" / "login_security_ack.json"


def _load_login_security_ack() -> dict[str, object] | None:
    """Load the last acknowledged block event, logging malformed state."""
    path = _login_security_ack_path()
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        event = data.get("last_block") if isinstance(data, dict) else None
        return dict(event) if isinstance(event, dict) else None
    except (OSError, json.JSONDecodeError) as exc:
        _log(SERVICE, f"Unable to read login security acknowledgement: {exc}", level="WARNING")
        return None


def _login_security_event_key(event: dict[str, object] | None) -> tuple[object, ...] | None:
    """Return a restart-stable identity for a retained login block event."""
    if not event:
        return None
    if event.get("event_id"):
        return ("event_id", event["event_id"])
    return (
        "legacy",
        event.get("blocked_at"),
        event.get("client"),
        event.get("retry_seconds"),
    )


def _login_security_status(now: float | None = None) -> dict[str, object]:
    """Return authenticated login-lock status from memory and retained Auth logs."""
    current_time = _login_now() if now is None else now
    with _login_attempts_lock:
        _ensure_login_security_history()
        _prune_login_attempts(current_time)
        active_blocks = sum(1 for state in _login_attempts.values() if state.lock_until > current_time)
        last_block = dict(_login_last_block) if _login_last_block else None
        return {
            "active_blocks": active_blocks,
            "blocked_attempts": _login_block_count,
            "last_block": last_block,
            "acknowledged": last_block is None or (
                _login_security_event_key(_load_login_security_ack()) == _login_security_event_key(last_block)
            ),
        }


def _login_retry_after(client_host: str, now: float) -> int:
    """Return remaining lock seconds for a client, or zero when login may proceed."""
    with _login_attempts_lock:
        _prune_login_attempts(now)
        state = _login_attempts.get(client_host)
        if state is None:
            return 0
        state.last_seen = now
        if state.lock_until > now:
            return max(1, math.ceil(state.lock_until - now))
        state.lock_until = 0.0
        return 0


def _record_login_failure(client_host: str, now: float) -> int:
    """Record a failed login and return lock seconds when the threshold is reached."""
    global _login_block_count, _login_last_block
    with _login_attempts_lock:
        _ensure_login_security_history()
        _prune_login_attempts(now)
        if client_host not in _login_attempts and len(_login_attempts) >= _LOGIN_STATE_MAX_ENTRIES:
            oldest_host = min(_login_attempts, key=lambda host: _login_attempts[host].last_seen)
            _login_attempts.pop(oldest_host, None)
        state = _login_attempts.setdefault(client_host, _LoginAttemptState())
        state.last_seen = now
        if state.lock_until > now:
            return max(1, math.ceil(state.lock_until - now))
        cutoff = now - _LOGIN_FAILURE_WINDOW_SECONDS
        while state.failures and state.failures[0] <= cutoff:
            state.failures.popleft()
        state.failures.append(now)
        if len(state.failures) < _LOGIN_FAILURE_LIMIT:
            return 0
        lock_seconds = min(
            _LOGIN_INITIAL_LOCK_SECONDS * (2 ** min(state.lock_level, 5)),
            _LOGIN_MAX_LOCK_SECONDS,
        )
        state.lock_level += 1
        state.lock_until = now + lock_seconds
        _login_block_count += 1
        event_id = uuid4().hex
        _login_last_block = {
            "blocked_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
            "client": client_host,
            "retry_seconds": lock_seconds,
            "event_id": event_id,
        }
        _log(
            SERVICE,
            f"Login temporarily blocked for client {client_host} after repeated failures; "
            f"retry in {lock_seconds}s; event {event_id}",
            level="WARNING",
        )
        return lock_seconds


def _reset_login_attempts(client_host: str) -> None:
    """Forget all failures and lock escalation for one client."""
    with _login_attempts_lock:
        _login_attempts.pop(client_host, None)


def _raise_login_throttled(retry_after: int) -> None:
    """Raise the standard HTTP response for a temporarily blocked login."""
    raise HTTPException(
        status_code=429,
        detail=f"Too many login attempts. Try again in {retry_after} seconds.",
        headers={"Retry-After": str(retry_after)},
    )


def _clear_vps_manager_secrets(token: str) -> None:
    try:
        from api.vps_manager import _get_service as _get_vps_manager_service

        _get_vps_manager_service().clear_session_secrets(token)
    except Exception:
        pass


def _prune_vps_manager_secrets(valid_tokens: set[str]) -> None:
    try:
        from api.vps_manager import _get_service as _get_vps_manager_service

        _get_vps_manager_service().prune_session_secrets(valid_tokens)
    except Exception:
        pass


class SessionToken(BaseModel):
    """Session token data structure."""
    token: str
    user_id: str
    created_at: float
    expires_at: float


class LoginRequest(BaseModel):
    password: str = ""


class PasswordChangeRequest(BaseModel):
    current_password: str = ""
    new_password: str = ""
    disable_auth: bool = False


class SetupConfigRequest(BaseModel):
    pb7dir: str = ""
    pb7venv: str = ""
    pb8dir: Optional[str] = None
    pb8venv: Optional[str] = None
    pbname: str = ""
    role: str = "slave"


def _resolve_browse_path(raw_path: str) -> tuple[Path, str]:
    candidate = Path(str(raw_path or "").strip() or str(Path.home())).expanduser().resolve(strict=False)
    selected_path = ""

    if candidate.exists():
        if candidate.is_dir():
            return candidate, str(candidate)
        return candidate.parent, str(candidate)

    current_dir = candidate.parent if candidate.parent != candidate else Path.home().resolve()
    while not current_dir.exists() and current_dir.parent != current_dir:
        current_dir = current_dir.parent

    if not current_dir.exists():
        current_dir = Path.home().resolve()

    return current_dir, selected_path


def _validated_setup_path(value: str, label: str) -> str:
    """Validate a new runtime path before publishing it to pbgui.ini."""
    raw = str(value or "").strip()
    if not raw:
        return ""
    if len(raw) > 4096 or any(ord(char) < 32 or ord(char) == 127 for char in raw):
        raise HTTPException(status_code=400, detail=f"{label} contains invalid characters")
    path = Path(raw)
    if not path.is_absolute() or raw.startswith("~"):
        raise HTTPException(status_code=400, detail=f"{label} must be an absolute path")
    try:
        return str(path.resolve(strict=False))
    except OSError as exc:
        raise HTTPException(status_code=400, detail=f"{label} is invalid") from exc


def get_tokens_dir() -> Path:
    """Return directory where API tokens are stored."""
    return ensure_private_directory(Path(PBGDIR) / "data" / "api_tokens")


def _safe_token_file(token: str) -> Optional[Path]:
    """Resolve only canonical UUIDv4 tokens to non-symlink files in the token store."""
    if not isinstance(token, str):
        return None
    raw = token.strip()
    try:
        parsed = UUID(raw)
    except ValueError:
        return None
    if parsed.version != 4 or str(parsed) != raw:
        return None
    try:
        tokens_dir = get_tokens_dir().resolve()
        target = tokens_dir / f"{raw}.json"
        if target.is_symlink() or target.resolve().parent != tokens_dir:
            return None
        return target
    except (OSError, RuntimeError):
        _log(SERVICE, "Unable to resolve session token file", level="WARNING")
        return None


def _write_auth_secrets_toml(secrets: dict) -> None:
    """Persist only a hashed or explicitly disabled configuration."""
    write_settings(pbgui_auth_secrets_path(), secrets)


def _load_auth_secrets() -> tuple[dict, str | None]:
    """Load or migrate the installed configuration without exposing parser details."""
    try:
        return load_settings(pbgui_auth_secrets_path()), None
    except FileNotFoundError:
        return {}, "Authentication configuration is missing. Run ./pbgui.sh reset-password locally."
    except (OSError, RuntimeError, ValueError, InvalidHashError, HashingError):
        return {}, "Cannot read authentication configuration. Run ./pbgui.sh reset-password locally."


def _password_state() -> dict:
    """Describe the login policy and retain the verifier only for server-side use."""
    secrets, error = _load_auth_secrets()
    auth_mode = secrets.get("auth_mode") if not error else "error"
    password_required = auth_mode == "password"
    password_missing = auth_mode == "disabled"
    try:
        bind_host = str(load_ini("api_server", "host") or "0.0.0.0").strip()
    except Exception:
        bind_host = "0.0.0.0"
    uses_legacy_default = password_required and secrets.get("legacy_default") is True
    wildcard_bind = bind_host in {"", "0.0.0.0", "::", "[::]"}
    security_warnings = []
    if auth_mode == "disabled":
        if wildcard_bind:
            security_warnings.append(
                "Authentication is disabled while PBGui listens on all network interfaces. "
                "Anyone who can reach the API port has full PBGui access; verify VPN and firewall restrictions."
            )
        else:
            security_warnings.append(
                f"Authentication is disabled. Anyone who can reach PBGui on {bind_host} has full access."
            )
    elif uses_legacy_default and wildcard_bind:
        security_warnings.append(
            "PBGui listens on all network interfaces and still uses the known legacy default password. "
            "Verify that the API port is restricted to VPN or trusted networks, or set an individual password."
        )
    return {
        "error": error,
        "mode": auth_mode,
        "required": password_required,
        "missing": password_missing,
        "password_hash": secrets.get("password_hash", ""),
        "bind_host": bind_host,
        "wildcard_bind": wildcard_bind,
        "security_warnings": security_warnings,
    }


def auth_runtime_status() -> dict[str, object]:
    """Return non-secret authentication mode details for global UI status."""
    state = _password_state()
    return {
        "mode": state["mode"],
        "disabled": state["mode"] == "disabled",
        "bind_host": state["bind_host"],
        "wildcard_bind": state["wildcard_bind"],
        "error": state["error"],
    }


def _frontend_template_path(name: str) -> Path:
    return Path(__file__).parent.parent / "frontend" / name


def _request_origin(request: Request) -> str:
    """Return the validated visible authority, retaining IPv6 brackets and ports."""
    try:
        origin = f"{request.url.scheme}://{request.url.netloc}"
        if len(request.headers.getlist("host")) == 1 and _parsed_origin(origin) is not None:
            return origin
    except ValueError:
        pass
    _log(SERVICE, "Rejected page request: invalid origin authority", level="WARNING")
    raise HTTPException(status_code=400, detail="Invalid request origin")


def _main_page_url() -> str:
    return "/api/auth/main_page"


def _root_url() -> str:
    return "/"


def build_root_entry_response(
    request: Request,
    session: SessionToken | None = None,
) -> HTMLResponse | RedirectResponse:
    """Return the public root response.

    If a password is configured and no valid token is present, show the small
    root login page first. Otherwise jump straight to the Welcome page.
    """
    auth_state = _password_state()

    if auth_state["error"] or session is not None or not auth_state["required"]:
        return RedirectResponse(
            url=_main_page_url(), status_code=303,
            headers={"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"},
        )

    html = _frontend_template_path("root_login.html").read_text(encoding="utf-8")
    html = html.replace('"%%API_ORIGIN%%"', json.dumps(_request_origin(request)))
    return HTMLResponse(content=html, headers={"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"})


def _bootstrap_payload(session: SessionToken | None = None) -> dict:
    auth_state = _password_state()
    setup = pb7_runtime_status()
    pb8_setup = pb8_runtime_status()
    # The installer can provision a master with PB9 alone. Check only slot
    # selection here, never inspect or return PB9 artifacts before login.
    master = bool(setup.get("master"))
    pb9_master = master and any(load_ini("main", key).strip() for key in ("pb9dir", "pb9venv"))
    setup["pb7_required"] = not pb9_master or bool(setup.get("pb7dir") or setup.get("pb7venv"))
    pb8_setup["required"] = master and (
        not pb9_master or bool(pb8_setup.get("configured") or pb8_setup.get("installation_incomplete"))
    )
    setup["pb8"] = pb8_setup
    return {
        "version": PBGUI_VERSION,
        "serial": PBGUI_SERIAL,
        "auth": {
            "authenticated": session is not None,
            "auth_mode": auth_state["mode"],
            "password_required": auth_state["required"],
            "password_missing": auth_state["missing"],
            "error": auth_state["error"],
            "security_warnings": auth_state["security_warnings"] if session is not None else [],
            "login_security": _login_security_status() if session is not None else {},
            "user_id": session.user_id if session else "",
            "expires_at": session.expires_at if session else 0,
        },
        "setup": setup,
    }


def generate_token(user_id: str, expires_in_seconds: int = 86400) -> SessionToken:
    """Generate a new API token for a user.
    
    Args:
        user_id: User identifier
        expires_in_seconds: Token lifetime (default: 24 hours)
        
    Returns:
        SessionToken with token string and metadata
    """
    token = str(uuid4())
    now = time.time()
    
    session = SessionToken(
        token=token,
        user_id=user_id,
        created_at=now,
        expires_at=now + expires_in_seconds
    )
    
    # Save token to file
    token_file = get_tokens_dir() / f"{token}.json"
    atomic_write_private_text(
        token_file,
        json.dumps(session.model_dump(), indent=2),
    )
    
    return session


def _get_or_create_passwordless_session(client_host: str) -> SessionToken:
    """Issue an independent session; only the requesting browser's cookie permits reuse."""
    user_id = f"passwordless:{client_host}"
    with _passwordless_sessions_lock:
        sessions: list[SessionToken] = []
        for token_file in get_tokens_dir().glob("*.json"):
            session = validate_token(token_file.stem)
            if session is None or not session.user_id.startswith("passwordless:"):
                continue
            sessions.append(session)

        if len(sessions) >= _PASSWORDLESS_SESSION_LIMIT:
            oldest = min(sessions, key=lambda session: session.created_at)
            revoke_token(oldest.token)

        session = generate_token(user_id, expires_in_seconds=86400)
        _log(SERVICE, f"Passwordless session issued for client {client_host}", level="INFO")
        return session


def _revoke_all_sessions() -> list[str]:
    """Remove persisted sessions under the auth lock before issuing a replacement."""
    tokens = session_ids(Path(PBGDIR))
    for token in tokens:
        revoke_token(token)
    return tokens


def validate_token(token: str) -> Optional[SessionToken]:
    """Validate an API token and return session if valid.
    
    Args:
        token: Token string to validate
        
    Returns:
        SessionToken if valid and not expired, None otherwise
    """
    token_file = _safe_token_file(token)
    if token_file is None or not token_file.is_file():
        return None
    
    try:
        data = json.loads(token_file.read_text(encoding="utf-8"))
        session = SessionToken(**data)
        if session.token != token_file.stem:
            return None
        
        # Check expiration
        if session.expires_at < time.time():
            # Delete expired token
            token_file.unlink(missing_ok=True)
            _clear_vps_manager_secrets(token.strip())
            return None
        
        return session
        
    except Exception:
        return None


def revoke_token(token: str) -> bool:
    """Revoke (delete) a token.
    
    Args:
        token: Token to revoke
        
    Returns:
        True if token was found and deleted, False otherwise
    """
    token_file = _safe_token_file(token)
    if token_file is None:
        return False
    _clear_vps_manager_secrets(token.strip())
    if token_file.is_file():
        token_file.unlink(missing_ok=True)
        return True
    return False


def _session_cookie_name(host: str) -> str:
    """Scope browser sessions to the visible host and port."""
    normalized_host = str(host or "default").strip().lower()
    suffix = hashlib.sha256(normalized_host.encode("utf-8")).hexdigest()[:12]
    return f"{SESSION_COOKIE_NAME}_{suffix}"


def _request_session_cookie_name(request: Request | WebSocket) -> str:
    """Return the browser-session cookie name for one HTTP or WebSocket request."""
    return _session_cookie_name(request.headers.get("host", ""))


def _parsed_origin(value: str, *, referer: bool = False) -> tuple[str, str, int] | None:
    """Parse an HTTP origin without URL parser whitespace or authority leniency."""
    if not value or any(ord(char) <= 32 or ord(char) >= 127 for char in value) or "\\" in value:
        return None
    try:
        parts = urlsplit(value)
        if parts.scheme not in {"http", "https"} or not parts.netloc:
            return None
        if parts.fragment or "#" in value or (not referer and (parts.path or "?" in value)):
            return None
        if not re.fullmatch(r"(?:\[[0-9a-fA-F:.]+\]|[a-zA-Z0-9._-]+)(?::[0-9]+)?", parts.netloc):
            return None
        host = parts.hostname
        if ":" in host:
            host = str(ipaddress.IPv6Address(host))
        elif any(not label or label.startswith("-") or label.endswith("-") for label in host.removesuffix(".").split(".")):
            return None
        port = parts.port if parts.port is not None else (443 if parts.scheme == "https" else 80)
        return parts.scheme, host, port
    except ValueError:
        return None


def require_same_origin(connection: Request | WebSocket, *, require_origin: bool = False) -> None:
    """Require exact browser origin evidence; WebSockets must always send Origin.

    Session entry points may also require Origin instead of metadata fallbacks.
    Trust only the ASGI URL (including the proxy-validated scheme and preserved
    Host), never raw Forwarded/X-Forwarded-* headers. Metadata is a fallback only
    when Origin is absent; same-site is deliberately NOT equivalent to same-origin.
    """
    headers = connection.headers
    valid = False
    single_headers = ("host", "origin", "referer", "sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest")
    if len(headers.getlist("host")) == 1 and all(len(headers.getlist(name)) <= 1 for name in single_headers):
        try:
            scheme = {"ws": "http", "wss": "https"}.get(connection.url.scheme, connection.url.scheme)
            # Validate the preserved ASGI Host itself. Framework URL objects
            # may normalize or reconstruct netloc and hide malformed headers.
            target = _parsed_origin(f"{scheme}://{headers['host']}")
        except ValueError:
            target = None
        site = headers.get("sec-fetch-site")
        origin = headers.get("origin")
        referer = headers.get("referer")
        if target is not None:
            if origin is not None:
                valid = _parsed_origin(origin) == target and site in {None, "same-origin"}
            elif not require_origin and connection.scope["type"] != "websocket":
                valid = site == "same-origin"
                if referer is not None:
                    valid = _parsed_origin(referer, referer=True) == target and site in {None, "same-origin"}
            if referer is not None and _parsed_origin(referer, referer=True) != target:
                valid = False
    if not valid:
        # Do not log attacker-controlled origins, URLs, headers, or credentials.
        _log(SERVICE, "Rejected browser request: same-origin validation failed", level="WARNING")
        raise HTTPException(status_code=403, detail="Same-origin browser request required")


# FastAPI's built-in documentation already references these two bundles. Keep
# each exception confined to its own framework handler, never to a URL prefix.
_FASTAPI_DOC_SCRIPTS = {
    "swagger_ui_html": "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js",
    "redoc_html": "https://cdn.jsdelivr.net/npm/redoc@2/bundles/redoc.standalone.js",
}


def _apply_browser_security_headers(scope, message, path: str = "") -> None:
    """Protect response headers without consuming bodies or relaxing existing CSP."""
    headers = MutableHeaders(scope=message)
    headers["X-Content-Type-Options"] = "nosniff"
    if headers.get("referrer-policy") != "no-referrer":
        # Internal backtest navigation uses document.referrer.
        headers["Referrer-Policy"] = "same-origin"
    media_type = headers.get("content-type", "").split(";", 1)[0].strip().lower()
    document = media_type in {"text/html", "application/xhtml+xml"} or message["status"] == 304
    microphone = "()"
    if document and message["status"] in {200, 304}:
        if (path.startswith("/api/") and path.endswith("/main_page")) or (
            path.startswith("/app/") and path.endswith(".html")
        ):
            request = Request(scope)
            if _request_session_cookie_name(request) in request.cookies or SESSION_COOKIE_NAME in request.cookies:
                microphone = "(self)"
    headers.setdefault("Permissions-Policy", f"camera=(), microphone={microphone}, geolocation=()")
    if not document:
        return

    deny = any(value.strip().upper() == "DENY" for value in headers.getlist("x-frame-options"))
    headers["X-Frame-Options"] = "DENY" if deny else "SAMEORIGIN"
    ancestors = "'none'" if deny else "'self'"
    scripts = "'self' 'unsafe-inline'"
    endpoint = scope.get("endpoint")
    if getattr(endpoint, "__module__", "") == "fastapi.applications":
        bundle = _FASTAPI_DOC_SCRIPTS.get(getattr(endpoint, "__name__", ""))
        if bundle:
            scripts += " " + bundle
    # Leave connect-src unset for WebSockets and existing external integrations.
    policy = (
        f"frame-ancestors {ancestors}; base-uri 'none'; object-src 'none'; "
        f"form-action 'self'; script-src {scripts}; worker-src 'self' blob:"
    )
    if policy not in headers.getlist("content-security-policy"):
        headers.append("Content-Security-Policy", policy)


class BrowserOriginMiddleware:
    """Reject CSRF before routing, body parsing, dependencies, or CORS processing."""

    def __init__(self, app):
        """Wrap the application without owning background resources."""
        self.app = app

    async def __call__(self, scope, receive, send):
        """Guard browser requests and frame-protect HTML, including static responses."""
        if scope["type"] == "http":
            async def send_protected_response(message):
                """Include early authentication failures and cached responses."""
                if message["type"] == "http.response.start":
                    _apply_browser_security_headers(scope, message, path)
                await send(message)

            request = Request(scope)
            path = get_route_path(scope).rstrip("/")
            welcome = path == "/api/auth/main_page" and request.method == "GET"
            unsafe = request.method not in {"GET", "HEAD", "OPTIONS", "TRACE"}
            if unsafe or welcome:
                try:
                    if path == "/api/auth/passwordless-session":
                        require_same_origin(request, require_origin=True)
                    if "authorization" in request.headers:
                        # An explicit credential is not ambient browser authority.
                        # Invalid credentials must never downgrade to cookie auth.
                        token = get_token_from_request(request, request.headers["authorization"])
                        if validate_token(token) is None:
                            raise HTTPException(status_code=401, detail="Invalid or expired token")
                    elif not welcome and (
                        path in {"/api/auth/login", "/api/auth/passwordless-session"}
                        or _request_session_cookie_name(request) in request.cookies
                        or SESSION_COOKIE_NAME in request.cookies
                        or any(name in request.headers for name in ("origin", "referer", "sec-fetch-site"))
                    ):
                        require_same_origin(request)
                except HTTPException as exc:
                    response = JSONResponse(
                        {"detail": exc.detail}, status_code=exc.status_code,
                        headers={"Cache-Control": "no-store", **(exc.headers or {})},
                    )
                    await response(scope, receive, send_protected_response)
                    return

            await self.app(scope, receive, send_protected_response)
            return
        await self.app(scope, receive, send)


def set_session_cookie(response: Response, request: Request, session: SessionToken) -> None:
    """Set the browser session cookie without exposing the token to JavaScript URLs."""
    max_age = max(0, int(session.expires_at - time.time()))
    response.set_cookie(
        _request_session_cookie_name(request),
        session.token,
        max_age=max_age,
        httponly=True,
        secure=request.url.scheme == "https",
        samesite="strict",
        path="/",
    )


def unauthenticated_page_redirect(request: Request, status_code: int) -> Optional[RedirectResponse]:
    """Redirect unauthenticated browser page loads to login without altering API 401s."""
    accepts_html = "text/html" in request.headers.get("accept", "").lower()
    if request.method == "GET" and status_code == 401 and accepts_html:
        return RedirectResponse(
            url="/", status_code=303,
            headers={"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"},
        )
    return None


def _unregister_websocket(websocket: WebSocket, token: str) -> None:
    """Remove one WebSocket from the token-scoped active-session registry."""
    sockets = _websocket_sessions.get(token)
    if sockets is not None:
        sockets.discard(websocket)
        if not sockets:
            _websocket_sessions.pop(token, None)
    _websocket_watchdogs.pop(websocket, None)


async def _websocket_auth_watchdog(websocket: WebSocket, token: str) -> None:
    """Close an accepted WebSocket when its backing session is revoked or expires."""
    try:
        while websocket.client_state == WebSocketState.CONNECTED:
            await asyncio.sleep(1)
            if validate_token(token) is None:
                _clear_vps_manager_secrets(token)
                await websocket.close(code=4001, reason="Session expired or revoked")
                break
    except (asyncio.CancelledError, RuntimeError):
        pass
    finally:
        _unregister_websocket(websocket, token)


async def authenticate_websocket(websocket: WebSocket) -> Optional[SessionToken]:
    """Authenticate and track a browser WebSocket through its HttpOnly cookie."""
    try:
        require_same_origin(websocket)
    except HTTPException:
        await websocket.close(code=1008, reason="Same-origin browser request required")
        return None
    token = str(
        websocket.cookies.get(_request_session_cookie_name(websocket))
        or websocket.cookies.get(SESSION_COOKIE_NAME)
        or ""
    ).strip()
    session = validate_token(token)
    if session is None:
        await websocket.close(code=4001)
        return None
    await websocket.accept()
    _websocket_sessions.setdefault(token, set()).add(websocket)
    _websocket_watchdogs[websocket] = asyncio.create_task(
        _websocket_auth_watchdog(websocket, token),
        name="websocket-auth-watchdog",
    )
    return session



def authenticated_push_websocket(endpoint):
    """Own push-only endpoint, disconnect receiver and auth watchdog as one lifetime."""
    @wraps(endpoint)
    async def wrapped(websocket: WebSocket):
        """Stop and drain all socket tasks on disconnect, logout, error or shutdown."""
        session = await authenticate_websocket(websocket)
        if session is None:
            return
        tasks = []
        watchdog = _websocket_watchdogs.get(websocket)

        async def receive_disconnect():
            """Consume transport events even when the endpoint only sends updates."""
            while True:
                message = await websocket.receive()
                if message["type"] == "websocket.disconnect":
                    return

        try:
            tasks.append(asyncio.create_task(endpoint(websocket), name="websocket-push"))
            tasks.append(asyncio.create_task(receive_disconnect(), name="websocket-disconnect"))
            if watchdog is not None:
                tasks.append(watchdog)
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                if not task.cancelled():
                    task.result()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            _unregister_websocket(websocket, session.token)
    return wrapped

async def close_websocket_sessions(token: str) -> None:
    """Immediately close every active WebSocket authenticated by *token*."""
    sockets = list(_websocket_sessions.pop(str(token or "").strip(), set()))
    tasks: list[asyncio.Task] = []
    for websocket in sockets:
        try:
            await websocket.close(code=4001, reason="Session logged out")
        except RuntimeError:
            pass
        task = _websocket_watchdogs.pop(websocket, None)
        if task is not None:
            task.cancel()
            tasks.append(task)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def shutdown() -> None:
    """Close authenticated WebSockets and await every session watchdog."""
    sockets = {websocket for group in _websocket_sessions.values() for websocket in group}
    sockets.update(_websocket_watchdogs)
    _websocket_sessions.clear()
    tasks = list(_websocket_watchdogs.values())
    _websocket_watchdogs.clear()
    for websocket in sockets:
        try:
            await websocket.close(code=1001, reason="API shutting down")
        except RuntimeError:
            pass
    for task in tasks:
        if not task.done():
            task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


def cleanup_expired_tokens() -> int:
    """Delete all expired tokens.
    
    Returns:
        Number of tokens deleted
    """
    deleted = 0
    now = time.time()
    valid_tokens: set[str] = set()

    for token_file in get_tokens_dir().glob("*.json"):
        try:
            data = json.loads(token_file.read_text(encoding="utf-8"))
            if data.get("expires_at", 0) < now:
                token_file.unlink()
                _clear_vps_manager_secrets(token_file.stem)
                deleted += 1
            else:
                valid_tokens.add(token_file.stem)
        except Exception:
            # Delete corrupt token files
            token_file.unlink()
            _clear_vps_manager_secrets(token_file.stem)
            deleted += 1

    _prune_vps_manager_secrets(valid_tokens)

    return deleted


def refresh_token(token: str, extends_seconds: int = 86400) -> Optional[SessionToken]:
    """Extend an existing token's expiry by the given duration.

    Returns the updated SessionToken, or None if the token is invalid/expired.
    """
    token_file = _safe_token_file(token)
    if token_file is None or not token_file.is_file():
        return None

    with auth_transaction(Path(PBGDIR)):
        session = validate_token(token)
        if session is None:
            return None
        session.expires_at = time.time() + extends_seconds
        atomic_write_private_text(token_file, json.dumps(session.model_dump(), indent=4))
        return session


def get_token_from_request(
    request: Request,
    authorization: Optional[str] = Header(None, description="Bearer token"),
) -> str:
    """Extract a token from a Bearer header or the HttpOnly browser cookie."""
    if authorization is not None:
        scheme, separator, token = authorization.partition(" ")
        if (
            len(request.headers.getlist("authorization")) > 1
            or scheme.lower() != "bearer" or not separator or not token.strip()
            or any(char.isspace() for char in token.strip())
        ):
            raise HTTPException(status_code=401, detail="Invalid Authorization Bearer header")
        return token.strip()
    session_cookie = (
        request.cookies.get(_request_session_cookie_name(request))
        or request.cookies.get(SESSION_COOKIE_NAME)
    )
    if session_cookie:
        return session_cookie.strip()
    raise HTTPException(
        status_code=401,
        detail="Missing authentication token. Provide an Authorization Bearer header or session cookie."
    )


def require_auth(token_str: str = Depends(get_token_from_request)) -> SessionToken:
    """FastAPI dependency that requires valid authentication.
    
    Usage:
        @router.get("/protected")
        def protected_endpoint(session: SessionToken = Depends(require_auth)):
            return {"user": session.user_id}
    
    Raises:
        HTTPException(401) if token is missing or invalid
    """
    session = validate_token(token_str)
    
    if not session:
        raise HTTPException(
            status_code=401,
            detail="Invalid or expired token"
        )
    
    return session


def optional_auth(
    request: Request,
    authorization: Optional[str] = Header(None),
) -> Optional[SessionToken]:
    """FastAPI dependency for optional authentication.
    
    Returns SessionToken if valid token provided, None otherwise.
    Does not raise exception for missing/invalid tokens.
    """
    try:
        token_str = get_token_from_request(request, authorization)
    except HTTPException:
        return None
    return validate_token(token_str)


@router.get("/bootstrap")
def bootstrap(session: Optional[SessionToken] = Depends(optional_auth)) -> dict:
    """Return welcome-page bootstrap data for auth and runtime status."""
    return _bootstrap_payload(session)


@router.post("/passwordless-session")
def passwordless_session(request: Request, response: Response) -> dict:
    """Issue or reuse a browser session only after an explicit same-origin POST."""
    require_same_origin(request, require_origin=True)
    with auth_transaction(Path(PBGDIR)):
        auth_state = _password_state()
        if auth_state["error"]:
            _log(SERVICE, "Passwordless session refused: authentication configuration error", level="WARNING")
            raise HTTPException(status_code=500, detail="Authentication configuration error")
        if auth_state["required"] or auth_state["mode"] != "disabled":
            raise HTTPException(status_code=401, detail="Password authentication required")

        authorization = request.headers.get("authorization")
        session = optional_auth(request, authorization)
        if authorization is not None and session is None:
            raise HTTPException(status_code=401, detail="Invalid or expired token")
        if session is None:
            client_host = request.client.host if request.client else "local"
            session = _get_or_create_passwordless_session(client_host)
    response.headers["Cache-Control"] = "no-store"
    set_session_cookie(response, request, session)
    return _bootstrap_payload(session)


@router.post("/login-security/ack")
def acknowledge_login_security(session: SessionToken = Depends(require_auth)) -> dict:
    """Acknowledge the latest retained login-lock event for all browsers."""
    del session
    with _login_attempts_lock:
        _ensure_login_security_history()
        last_block = dict(_login_last_block) if _login_last_block else None
    if last_block is not None:
        path = _login_security_ack_path()
        try:
            ensure_private_directory(path.parent)
            atomic_write_private_text(
                path,
                json.dumps(
                    {
                        "last_block": last_block,
                        "acknowledged_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    },
                    indent=4,
                ),
            )
        except OSError as exc:
            _log(SERVICE, f"Unable to save login security acknowledgement: {exc}", level="ERROR")
            raise HTTPException(status_code=500, detail="Unable to save login security acknowledgement") from exc
    return {"ok": True, "login_security": _login_security_status()}


@router.post("/login")
def login(payload: LoginRequest, request: Request, response: Response) -> dict:
    """Authenticate the welcome page and return a fresh API token."""
    with auth_transaction(Path(PBGDIR)):
        auth_state = _password_state()
        if auth_state["error"]:
            raise HTTPException(status_code=500, detail=auth_state["error"])

        client_host = request.client.host if request.client else "local"
        now = _login_now()
        if auth_state["required"]:
            retry_after = _login_retry_after(client_host, now)
            if retry_after:
                _raise_login_throttled(retry_after)
            password_matches = verify_password(auth_state["password_hash"], payload.password)
            if not password_matches:
                retry_after = _record_login_failure(client_host, now)
                if retry_after:
                    _raise_login_throttled(retry_after)
                raise HTTPException(status_code=401, detail="Password incorrect")

        _reset_login_attempts(client_host)
        session = generate_token(f"welcome:{client_host}", expires_in_seconds=86400)
    set_session_cookie(response, request, session)
    result = _bootstrap_payload(session)
    result["message"] = "Authenticated"
    return result


@router.post("/logout")
async def logout(request: Request, response: Response, session: SessionToken = Depends(require_auth)) -> dict:
    """Revoke the current API token."""
    revoke_token(session.token)
    response.delete_cookie(
        _request_session_cookie_name(request),
        path="/",
        httponly=True,
        samesite="strict",
    )
    response.delete_cookie(SESSION_COOKIE_NAME, path="/", httponly=True, samesite="strict")
    await close_websocket_sessions(session.token)
    return {"ok": True}


def _rotate_password(payload: PasswordChangeRequest, client_host: str, token: str) -> tuple[str, str, list[str], SessionToken]:
    """Verify, replace and rotate under one lock without blocking the event loop."""
    if payload.disable_auth and payload.new_password:
        raise HTTPException(status_code=400, detail="New password must be empty when disabling authentication")
    if not payload.disable_auth and not payload.new_password:
        raise HTTPException(status_code=400, detail="Enter a new password or explicitly disable authentication")
    with auth_transaction(Path(PBGDIR)):
        if validate_token(token) is None:
            raise HTTPException(status_code=401, detail="Session expired or revoked")
        state = _password_state()
        if state["error"]:
            raise HTTPException(status_code=500, detail=state["error"])
        if state["required"] and not verify_password(state["password_hash"], payload.current_password):
            raise HTTPException(status_code=400, detail="Current password is incorrect")
        settings = password_settings(payload.new_password, disabled=payload.disable_auth)
        tokens = _revoke_all_sessions()
        _write_auth_secrets_toml(settings)
        new_session = generate_token(f"welcome:{client_host}", expires_in_seconds=86400)
        return state["mode"], settings["auth_mode"], tokens, new_session


@router.post("/change-password")
async def change_password(
    payload: PasswordChangeRequest,
    request: Request,
    response: Response,
    session: SessionToken = Depends(require_auth),
) -> dict:
    """Change password authentication mode and rotate every active session."""
    client_host = request.client.host if request.client else "local"
    previous_mode, new_mode, tokens, new_session = await asyncio.to_thread(
        _rotate_password, payload, client_host, session.token,
    )
    for token in tokens:
        await close_websocket_sessions(token)
    revoked_count = len(tokens)
    set_session_cookie(response, request, new_session)
    if new_mode == "disabled":
        _log(
            SERVICE,
            f"Authentication disabled by client {client_host}; revoked {revoked_count} existing sessions",
            level="WARNING",
        )
        message = "Authentication disabled"
    else:
        action = "Password authentication enabled" if previous_mode == "disabled" else "Password updated"
        _log(
            SERVICE,
            f"{action} by client {client_host}; revoked {revoked_count} existing sessions",
            level="INFO",
        )
        message = action

    result = _bootstrap_payload(new_session)
    result["message"] = message
    return result


@router.post("/setup")
def save_setup(payload: SetupConfigRequest, session: SessionToken = Depends(require_auth)) -> dict:
    """Persist PB7/PB8 paths and host identity from the welcome page."""
    from backend.pb9.pb9_runtime import PB9RuntimePathError, check_slot_change

    previous_setup = pb7_runtime_status()
    previous_pb8 = pb8_runtime_status()
    role = "master" if payload.role == "master" else "slave"
    pbname = payload.pbname.strip() or previous_setup["pbname"]

    setup_values = {
        "pb7dir": payload.pb7dir.strip(),
        "pb7venv": payload.pb7venv.strip(),
        "pbname": pbname,
        "role": role,
    }
    if payload.pb8dir is not None:
        setup_values["pb8dir"] = _validated_setup_path(payload.pb8dir, "Passivbot V8 path")
    if payload.pb8venv is not None:
        setup_values["pb8venv"] = _validated_setup_path(payload.pb8venv, "Passivbot V8 python interpreter")
    requested_interpreters = {"pb7venv": payload.pb7venv.strip()}
    if payload.pb8venv is not None:
        requested_interpreters["pb8venv"] = payload.pb8venv.strip()

    def validate_slot_change(parser, changed_keys):
        """Validate against the PB9 reservation from the locked INI generation."""
        check_slot_change(parser, changed_keys, requested_values=requested_interpreters)

    try:
        save_ini_section("main", setup_values, validate=validate_slot_change)
    except PB9RuntimePathError as exc:
        codes = ",".join(exc.error_codes)
        _log(SERVICE, "Setup path change rejected: PB9 runtime separation", level="WARNING",
             meta={"error_codes": list(exc.error_codes)})
        raise HTTPException(
            status_code=409,
            detail="Runtime paths conflict with the configured PB9 slot; setup was not saved.",
            headers={"X-PBGUI-Error-Codes": codes},
        ) from exc

    response = _bootstrap_payload(session)
    current_setup = response["setup"]
    changed_keys = {
        ("main", key)
        for key in ("pb7dir", "pb7venv", "pbname", "role")
        if str(previous_setup.get(key, "")) != str(current_setup.get(key, ""))
    }
    current_pb8 = current_setup.get("pb8") or {}
    changed_keys.update(
        ("main", key)
        for key in ("pb8dir", "pb8venv")
        if str(previous_pb8.get(key, "")) != str(current_pb8.get(key, ""))
    )
    apply = apply_metadata_for(changed_keys)
    response["apply"] = apply
    response["message"] = f"Setup saved. {apply['message']}."
    return response


@router.get("/browse")
def browse_files(
    path: str = Query(default="", description="Filesystem path to open"),
    mode: str = Query(default="directory", description="directory or python"),
    session: SessionToken = Depends(require_auth),
) -> dict:
    """Browse server-side paths for the Welcome setup page."""
    browse_mode = "python" if mode == "python" else "directory"
    current_dir, selected_path = _resolve_browse_path(path)

    try:
        children = sorted(
            current_dir.iterdir(),
            key=lambda child: (not child.is_dir(), child.name.lower()),
        )
    except OSError as exc:
        raise HTTPException(status_code=400, detail=f"Cannot open directory: {exc}") from exc

    entries: list[dict[str, object]] = []
    for child in children:
        is_dir = child.is_dir()
        is_file = child.is_file()

        if browse_mode == "directory" and not is_dir:
            continue
        if browse_mode == "python" and not is_dir and not child.name.startswith("python"):
            continue

        entries.append(
            {
                "name": child.name,
                "path": str(child),
                "is_dir": is_dir,
                "is_file": is_file,
            }
        )

    parent_path = current_dir.parent if current_dir.parent != current_dir else current_dir
    return {
        "current_path": str(current_dir),
        "selected_path": selected_path,
        "parent_path": str(parent_path),
        "mode": browse_mode,
        "entries": entries,
    }


@router.get("/main_page", response_class=HTMLResponse)
def main_page(
    request: Request,
    session: Optional[SessionToken] = Depends(optional_auth),
) -> Response:
    """Serve the Welcome shell; new passwordless sessions require a separate POST."""
    auth_state = _password_state()
    active_session = session
    if active_session is None and auth_state["required"] and not auth_state["error"]:
        return RedirectResponse(
            url=_root_url(), status_code=303,
            headers={"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"},
        )
    html_path = _frontend_template_path("welcome.html")
    html = html_path.read_text(encoding="utf-8")

    html = html.replace('"%%API_ORIGIN%%"', json.dumps(_request_origin(request)))
    html = html.replace('"%%VERSION%%"', json.dumps(PBGUI_VERSION))
    html = html.replace('%%VERSION%%', PBGUI_VERSION)
    html = html.replace('"%%SERIAL%%"', json.dumps(PBGUI_SERIAL))
    html = html.replace('%%SERIAL%%', PBGUI_SERIAL)

    nav_js = _frontend_template_path("pbgui_nav.js")
    nav_hash = str(int(nav_js.stat().st_mtime)) if nav_js.exists() else PBGUI_VERSION
    html = html.replace('%%NAV_HASH%%', nav_hash)

    response = HTMLResponse(
        content=html,
        headers={
            "Cache-Control": "no-store", "Referrer-Policy": "no-referrer",
            "Content-Security-Policy": "frame-ancestors 'self'", "X-Frame-Options": "SAMEORIGIN",
        },
    )
    if active_session is not None:
        set_session_cookie(response, request, active_session)
    return response
