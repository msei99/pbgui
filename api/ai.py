"""Authenticated FastAPI routes for persistent PBGui AI conversations."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import traceback

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from pydantic import BaseModel, ConfigDict, Field, StrictBool

from backend.ai.ai_chat import AIChatError, get_ai_chat_service, owner_key
from backend.ai.ai_capabilities import AICapabilityError, get_ai_capability_service
from api.auth import SessionToken, require_auth
from backend.core.logging_helpers import human_log as _log
from backend.ai.ai_setup import ModelTestRequest
from backend.ai.ai_chat_images import ChatImage
from backend.ai import ai_voice, ai_voice_setup as voice
from backend.ai.ai_claude_code import ClaudeCodeError


SERVICE = "AIChat"
_OPENCODE_GO_REFERRAL_URL = "https://opencode.ai/go?ref=XPFTXPFZVF"

router = APIRouter()


@router.post("/migration-request")
async def migration_request(body: dict, session: SessionToken = Depends(require_auth)):
    """Bind browser choices to the authenticated owner before opening a new chat."""
    from backend.ai.ai_migration import register
    return _json(register(get_ai_capability_service(), _owner(session), body))


@router.get("/providers/opencode-go/subscribe")
def open_opencode_go_subscription(
    session: SessionToken = Depends(require_auth),
) -> RedirectResponse:
    """Open the public OpenCode Go subscription page with the PBGui referral code."""
    return RedirectResponse(
        url=_OPENCODE_GO_REFERRAL_URL,
        status_code=307,
        headers={"Cache-Control": "no-store"},
    )


class GoConnectRequest(BaseModel):
    """OpenCode Go subscription key submitted once for server-side storage."""

    api_key: str = Field(min_length=16, max_length=1024)


class ChatRequest(BaseModel):
    """One legacy synchronous AI chat turn."""

    provider: str = Field(min_length=1, max_length=32)
    model: str = Field(default="", max_length=128)
    message: str = Field(min_length=1, max_length=12_000)
    conversation_id: str | None = Field(default=None, max_length=32)
    effort: str = Field(default="", max_length=64)


class ConversationCreateRequest(BaseModel):
    """Provider and model selected before the first cancellable chat turn."""

    provider: str = Field(min_length=1, max_length=32)
    model: str = Field(default="", max_length=128)
    effort: str = Field(default="", max_length=64)
    service_tier: str = Field(default="", max_length=64)
    context: dict | None = None
    profile: str = Field(default="default", max_length=32)


class TurnCreateRequest(BaseModel):
    """One message submitted to an existing persistent conversation."""

    message: str = Field(min_length=1, max_length=12_000)
    context: dict | None = None
    effort: str | None = Field(default=None, max_length=64)
    service_tier: str | None = Field(default=None, max_length=64)
    model: str | None = Field(default=None, max_length=128)
    provider: str | None = Field(default=None, min_length=1, max_length=32)
    jev_preview_id: str | None = Field(default=None, max_length=32)
    images: list[ChatImage] = Field(default_factory=list, max_length=5)


class LocalActionRequest(BaseModel):
    """One UI action already completed by the authenticated browser."""

    message: str = Field(min_length=1, max_length=12_000)
    context: dict | None = None


class AIPreferencesRequest(BaseModel):
    """Bounded owner-scoped AI drawer preferences."""

    drawer_width: int | None = Field(default=None, ge=180, le=100_000)
    drawer_open: bool | None = None
    drawer_pinned: bool | None = None
    jev_max_cost_usd: float | None = Field(default=None, ge=0.000001, le=1.0)
    selection: dict[str, str] | None = Field(default=None, max_length=5)
    approval_mode: str | None = Field(default=None, pattern="^(ask|auto)$")


class OpenRouterPrivacyRequest(BaseModel):
    """Explicit consent or revocation for one OpenRouter chat model."""

    model_config = ConfigDict(extra="forbid")
    model: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")
    allow_data_collection: StrictBool


class ConversationRewindRequest(BaseModel):
    """One persistent user-message rewind point."""

    message_index: int = Field(ge=0, le=1000)


class ProposalDecisionRequest(BaseModel):
    """Bind an approval decision to the displayed proposal and conversation."""

    payload_digest: str = Field(min_length=71, max_length=71)
    conversation_id: str = Field(min_length=32, max_length=32)
    review_token: str = Field(default="", max_length=64)


def _owner(session: SessionToken) -> str:
    """Return the opaque AI owner key for one authenticated PBGui user."""
    return owner_key(session.user_id)


class _SafeAIJSONResponse(JSONResponse):
    """Keep malformed legacy Unicode from breaking every AI conversation response."""

    def render(self, content: object) -> bytes:
        """Replace isolated UTF-16 surrogates while retaining normal JSON encoding."""
        return json.dumps(content, ensure_ascii=False, allow_nan=False, indent=None, separators=(",", ":")).encode("utf-8", errors="replace")


def _json(payload: object, status_code: int = 200) -> JSONResponse:
    """Return a no-store JSON response, including legacy malformed chat text."""
    return _SafeAIJSONResponse(payload, status_code=status_code, headers={"Cache-Control": "no-store"})


def _provider_error(operation: str, exc: Exception) -> HTTPException:
    """Log a provider failure and return a safe HTTP exception."""
    if isinstance(exc, (AIChatError, AICapabilityError)):
        _log(SERVICE, f"{operation} failed: {exc}", level="WARNING")
        return HTTPException(
            status_code=400,
            detail=str(exc),
            headers={"Cache-Control": "no-store"},
        )
    _log(
        SERVICE,
        f"{operation} failed: {type(exc).__name__}",
        level="ERROR",
        meta={"traceback": traceback.format_exc(), "operation": operation},
    )
    return HTTPException(
        status_code=500,
        detail="AI provider operation failed",
        headers={"Cache-Control": "no-store"},
    )


@router.get("/main_page", response_class=HTMLResponse)
def main_page(request: Request, session: SessionToken = Depends(require_auth)) -> HTMLResponse:
    """Serve AI Setup at the existing stable page URL."""
    del session
    html_path = Path(__file__).parent.parent / "frontend" / "ai_chat.html"
    html = html_path.read_text(encoding="utf-8")
    from api.page_templates import render_page_urls
    html = render_page_urls(request,html,'/api/ai')

    from backend.core.pbgui_purefunc import PBGUI_SERIAL, PBGUI_VERSION

    html = html.replace('"%%VERSION%%"', json.dumps(PBGUI_VERSION))
    html = html.replace('"%%SERIAL%%"', json.dumps(PBGUI_SERIAL))
    nav_js = Path(__file__).parent.parent / "frontend" / "pbgui_nav.js"
    nav_hash = str(int(nav_js.stat().st_mtime)) if nav_js.exists() else PBGUI_VERSION
    html = html.replace("%%NAV_HASH%%", nav_hash)
    return HTMLResponse(content=html, headers={"Cache-Control": "no-store"})


@router.post('/test-model')
async def test_model_connection(body: ModelTestRequest, request: Request, session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Run one explicit fixed-input model test without creating a chat or exposing tools."""
    from backend.ai.ai_setup import test_model
    try:
        return _json(await test_model(get_ai_chat_service(),_owner(session),body,request))
    except Exception as exc:
        raise _provider_error('test_model',exc) from exc


async def _voice_settings(session, *args, **kwargs):
    try:
        data = await asyncio.to_thread(voice.public_settings, get_ai_chat_service().credentials,
                                       _owner(session), *args, **kwargs)
        return _json(data)
    except voice.VoiceError as exc:
        raise HTTPException(400, str(exc)) from None
    except Exception:
        raise HTTPException(503, "Voice settings unavailable.") from None


@router.get("/voice")
async def voice_settings(session: SessionToken = Depends(require_auth)):
    return await _voice_settings(session)


@router.put("/voice")
async def save_voice(body: voice.VoiceSettings, session: SessionToken = Depends(require_auth)):
    return await _voice_settings(session, body)


@router.put("/voice/key")
async def save_voice_key(body: dict, session: SessionToken = Depends(require_auth)):
    key = body.get("api_key")
    if not isinstance(key, str) or not key.strip():
        raise HTTPException(400, "Enter an OpenAI API key.")
    return await _voice_settings(session, key=key.strip())


@router.delete("/voice/key")
async def remove_voice_key(session: SessionToken = Depends(require_auth)):
    return await _voice_settings(session, key="")


@router.get("/voice/models")
async def voice_models(session: SessionToken = Depends(require_auth)):
    try:
        data = await asyncio.to_thread(ai_voice.catalog.inventory)
        return _json({**data, **ai_voice.download_status()})
    except Exception:
        raise HTTPException(503, "Local model cache unavailable. Check the master requirements and cache permissions.") from None


@router.delete("/voice/models/{name}")
async def remove_voice_model(name: str, session: SessionToken = Depends(require_auth)):
    if name not in ai_voice.MODELS:
        raise HTTPException(400, "Unknown voice model.")
    try:
        await asyncio.to_thread(voice.remove_model, get_ai_chat_service().credentials, _owner(session), name)
    except voice.VoiceError as exc:
        raise HTTPException(409, str(exc)) from None
    except Exception:
        raise HTTPException(409, "Unable to remove this model. Check cache and permissions.") from None
    return _json({"model": name})


@router.post("/voice/models/{name}")
async def download_voice_model(name: str, session: SessionToken = Depends(require_auth)):
    if name not in ai_voice.MODELS:
        raise HTTPException(400, "Unknown voice model.")
    try:
        await asyncio.to_thread(ai_voice.download, name)
    except BlockingIOError:
        raise HTTPException(429, "Local dictation busy.") from None
    except Exception:
        raise HTTPException(503, "Check faster-whisper installation, disk space and Hugging Face access.") from None
    return _json({"model": name})


@router.post("/dictation")
async def dictation(request: Request, language: str, engine: str = "local", model: str = "small",
                    device: str = "cpu", share_hosts: bool = False, test: bool = False,
                    session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Transcribe one bounded utterance without creating a conversation or storing audio."""
    if request.headers.get("content-type") != "application/octet-stream":
        raise HTTPException(415, "Expected raw PCM audio")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > ai_voice.MAX_BYTES:
            raise HTTPException(413, "Dictation is too long")
        body.extend(chunk)
    try:
        options = voice.VoiceSettings(engine=engine, language=language, device=device, model=model, share_hosts=share_hosts)
        if len(body) < 3200 or len(body) % 2:
            raise ValueError
        if options.engine == "openai":
            service = get_ai_chat_service()
            saved, key = await asyncio.to_thread(voice.preferences, service.credentials, _owner(session))
            if not test and (saved.engine != engine or saved.share_hosts != share_hosts):
                raise voice.VoiceError("Voice settings changed. Restart dictation.")
            text = await voice.openai_transcribe(service, key, bytes(body), language, share_hosts)
        else:
            text = await asyncio.to_thread(ai_voice.transcribe, bytes(body), language, model, device)
        choices = await asyncio.to_thread(ai_voice.host_choices, text)
    except voice.VoiceError as exc:
        raise HTTPException(400, str(exc)) from None
    except ValueError:
        raise HTTPException(422, "Invalid dictation audio") from None
    except BlockingIOError:
        raise HTTPException(429, "Dictation busy. Please try again.") from None
    except ai_voice.VoiceUnclear:
        raise HTTPException(422, "Speech unclear. Check the microphone and repeat the phrase.") from None
    except ai_voice.VoiceUnavailable:
        raise HTTPException(503, "Check faster-whisper, the selected model and device under AI Setup → Voice.") from None
    except Exception:
        raise HTTPException(500, "Unable to transcribe audio") from None
    return _json({"text": text, **choices})


@router.get("/status")
async def status(session: SessionToken = Depends(require_auth), profile: str = "default") -> JSONResponse:
    """Return non-secret AI provider status."""
    try:
        return _json(await get_ai_chat_service().status(_owner(session), **({"profile": profile} if profile != "default" else {})))
    except Exception as exc:
        raise _provider_error("status", exc) from exc


@router.get("/usage")
async def provider_usage(provider: str, profile: str = "default", session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Return owner-scoped provider usage without credentials."""
    try:
        return _json(await get_ai_chat_service().usage(_owner(session), provider, profile))
    except HTTPException:
        raise
    except Exception as exc:
        raise _provider_error("usage", exc) from exc


@router.get("/preferences")
async def get_preferences(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Return owner-scoped AI UI preferences."""
    try:
        return _json(get_ai_chat_service().get_preferences(_owner(session)))
    except Exception as exc:
        raise _provider_error("get_preferences", exc) from exc


@router.put("/preferences")
async def save_preferences(
    body: AIPreferencesRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Persist owner-scoped AI UI preferences."""
    try:
        return _json(
            get_ai_chat_service().save_preferences(
                _owner(session), body.drawer_width, body.drawer_open, body.drawer_pinned, body.jev_max_cost_usd,
                **({"selection": body.selection} if body.selection is not None else {}),
                **({"approval_mode": body.approval_mode} if body.approval_mode is not None else {})
            )
        )
    except Exception as exc:
        raise _provider_error("save_preferences", exc) from exc


@router.post("/providers/claude-code/connect")
async def connect_claude(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Start Anthropic's native subscription sign-in for the authenticated owner."""
    try:
        return _json(await get_ai_chat_service().claude.start_login(_owner(session)))
    except ClaudeCodeError as exc:
        raise _provider_error("connect_claude", AIChatError(str(exc))) from exc


@router.post("/providers/claude-code/login-code")
async def claude_login_code(request: Request, session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Pass a one-time code in an authenticated body, never a URL or log."""
    try:
        if len(await request.body()) > 4096:
            raise AIChatError("Invalid Claude sign-in code")
        body = await request.json()
        if not isinstance(body, dict):
            raise AIChatError("Invalid Claude sign-in code")
        await get_ai_chat_service().claude.login_code(_owner(session), body.get("code"), body.get("login_id"))
        return _json({"submitted": True})
    except (ClaudeCodeError, ValueError, AIChatError) as exc:
        raise _provider_error("claude_login_code", AIChatError("Claude sign-in code could not be submitted")) from exc


@router.delete("/providers/claude-code/login")
async def cancel_claude_login(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Cancel the selected owner's pending native login."""
    await get_ai_chat_service().claude.cancel_login(_owner(session))
    return _json({"cancelled": True})


@router.delete("/providers/claude-code/connection")
async def disconnect_claude(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Stop owned Claude operations and sign out through the native runtime."""
    try:
        await get_ai_chat_service().disconnect_claude(_owner(session))
        return _json({"connected": False})
    except Exception as exc:
        raise _provider_error("disconnect_claude", exc) from exc


@router.post("/providers/opencode-go/connect")
async def connect_go(
    body: GoConnectRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Verify and store an OpenCode Go subscription key."""
    try:
        await get_ai_chat_service().connect_go(_owner(session), body.api_key)
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("connect_go", exc) from exc


@router.delete("/providers/opencode-go/connection")
async def disconnect_go(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Remove the current user's OpenCode Go connection."""
    try:
        await get_ai_chat_service().disconnect_go(_owner(session))
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("disconnect_go", exc) from exc


@router.post("/providers/openrouter/connect")
async def connect_openrouter(
    body: GoConnectRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Verify and privately store the current user's OpenRouter API key."""
    try:
        await get_ai_chat_service().connect_openrouter(_owner(session), body.api_key)
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("connect_openrouter", exc) from exc


@router.delete("/providers/openrouter/connection")
async def disconnect_openrouter(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Remove only the current user's OpenRouter connection."""
    try:
        await get_ai_chat_service().disconnect_openrouter(_owner(session))
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("disconnect_openrouter", exc) from exc


@router.put("/providers/openrouter/privacy")
async def save_openrouter_privacy(
    body: OpenRouterPrivacyRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Bind one model's data collection consent to the authenticated owner's connection."""
    try:
        return _json(await get_ai_chat_service().set_openrouter_privacy(
            _owner(session), body.model, body.allow_data_collection))
    except Exception as exc:
        raise _provider_error("save_openrouter_privacy", exc) from exc


@router.post("/providers/deepseek/connect")
async def connect_deepseek(
    body: GoConnectRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Verify and privately store the current user's DeepSeek API key."""
    try:
        await get_ai_chat_service().connect_deepseek(_owner(session), body.api_key)
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("connect_deepseek", exc) from exc


@router.delete("/providers/deepseek/connection")
async def disconnect_deepseek(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Remove only the current user's DeepSeek connection."""
    try:
        await get_ai_chat_service().disconnect_deepseek(_owner(session))
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("disconnect_deepseek", exc) from exc


@router.post("/providers/chatgpt/device-login")
async def start_chatgpt_login(session: SessionToken = Depends(require_auth), profile: str = "default") -> JSONResponse:
    """Start the official ChatGPT device-code login flow."""
    try:
        return _json(await get_ai_chat_service().start_codex_login(_owner(session), **({"profile": profile} if profile != "default" else {})))
    except Exception as exc:
        raise _provider_error("start_chatgpt_login", exc) from exc


@router.post("/providers/chatgpt/browser-login")
async def start_chatgpt_browser_login(session: SessionToken = Depends(require_auth), profile: str = "default") -> JSONResponse:
    """Start the official ChatGPT browser OAuth flow."""
    try:
        return _json(await get_ai_chat_service().start_codex_browser_login(_owner(session), **({"profile": profile} if profile != "default" else {})))
    except Exception as exc:
        raise _provider_error("start_chatgpt_browser_login", exc) from exc


@router.post("/providers/chatgpt/login-cancel")
async def cancel_chatgpt_login(session: SessionToken = Depends(require_auth), profile: str = "default") -> JSONResponse:
    """Cancel a pending ChatGPT device login."""
    try:
        await get_ai_chat_service().cancel_codex_login(_owner(session), **({"profile": profile} if profile != "default" else {}))
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("cancel_chatgpt_login", exc) from exc


@router.delete("/providers/chatgpt/connection")
async def disconnect_chatgpt(session: SessionToken = Depends(require_auth), profile: str = "default") -> JSONResponse:
    """Log the current user out from ChatGPT."""
    try:
        await get_ai_chat_service().logout_codex(_owner(session), **({"profile": profile} if profile != "default" else {}))
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("disconnect_chatgpt", exc) from exc


class ChatGPTProfileRequest(BaseModel):
    """A non-secret profile label and optional existing owner-bound identifier."""
    name: str = Field(min_length=1, max_length=80)
    profile: str | None = Field(default=None, max_length=32)


@router.post("/providers/chatgpt/profiles")
async def save_chatgpt_profile(body: ChatGPTProfileRequest, session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Create or rename a profile without accepting any authentication material."""
    try:
        return _json(get_ai_chat_service().save_chatgpt_profile(_owner(session), body.name, body.profile))
    except Exception as exc:
        raise _provider_error("save_chatgpt_profile", exc) from exc


@router.delete("/providers/chatgpt/profiles/{profile}")
async def remove_chatgpt_profile(profile: str, session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Disconnect and remove only the selected owner's profile."""
    try:
        await get_ai_chat_service().remove_chatgpt_profile(_owner(session), profile)
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("remove_chatgpt_profile", exc) from exc


@router.get("/models")
async def models(
    provider: str = Query(min_length=1, max_length=32),
    session: SessionToken = Depends(require_auth),
    profile: str = "default",
) -> JSONResponse:
    """List account-visible models supported by one native adapter."""
    try:
        return _json({"models": await get_ai_chat_service().models(_owner(session), provider, **({"profile": profile} if profile != "default" else {}))})
    except Exception as exc:
        raise _provider_error("models", exc) from exc


@router.post("/models/health-refresh")
async def refresh_model_health(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Queue a serial free-model health refresh for the current owner."""
    try:
        await get_ai_chat_service().request_model_health_refresh(_owner(session))
        return _json({"status": "queued"}, status_code=202)
    except Exception as exc:
        raise _provider_error("refresh_model_health", exc) from exc


@router.post("/chat")
async def chat(body: ChatRequest, session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Run one legacy synchronous turn with controlled PBGui tools."""
    try:
        result = await get_ai_chat_service().chat(
            _owner(session),
            body.provider,
            body.model,
            body.message,
            body.conversation_id,
            body.effort,
        )
        return _json(result)
    except Exception as exc:
        raise _provider_error("chat", exc) from exc


@router.post("/conversations")
async def create_conversation(
    body: ConversationCreateRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Create an owner-bound conversation before its first provider request."""
    try:
        conversation_id = await get_ai_chat_service().create_conversation(
            _owner(session), body.provider, body.model, body.effort, body.context,
            **({"profile": body.profile} if body.profile != "default" else {}), service_tier=body.service_tier,
        )
        return _json({"conversation_id": conversation_id}, status_code=201)
    except Exception as exc:
        raise _provider_error("create_conversation", exc) from exc


@router.get("/conversations")
async def list_conversations(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """List persistent owner-bound AI conversations."""
    try:
        conversations = await get_ai_chat_service().list_conversations(_owner(session))
        return _json({"conversations": conversations})
    except Exception as exc:
        raise _provider_error("list_conversations", exc) from exc


@router.get("/conversations/{conversation_id}")
async def get_conversation(
    conversation_id: str,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Return one persistent owner-bound conversation snapshot."""
    try:
        return _json(
            await get_ai_chat_service().get_conversation(_owner(session), conversation_id)
        )
    except Exception as exc:
        raise _provider_error("get_conversation", exc) from exc


class WinnerRunRequest(BaseModel):
    """Bind explicit user intent to the exact winner displayed in the report."""

    model_config = ConfigDict(extra="forbid")
    proposal_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    winner: str = Field(min_length=1, max_length=256)
    confirmed: StrictBool


@router.post("/conversations/{conversation_id}/migration-run")
async def migration_run(conversation_id: str, body: WinnerRunRequest,
                        session: SessionToken = Depends(require_auth)):
    """Save a disabled migration winner, never activate or replace an instance."""
    from backend.ai.ai_strategy_study import create_winner_run

    if not body.confirmed:
        raise HTTPException(422, "Explicit confirmation required")
    owner = _owner(session)
    service = get_ai_capability_service()
    try:
        conversation = await get_ai_chat_service().get_conversation(owner, conversation_id)
        offer = (conversation.get("migration_chart") or {}).get("run_offer") or {}
        if offer.get("proposal_id") != body.proposal_id or offer.get("winner") != body.winner:
            raise HTTPException(409, "The migration report changed or is no longer available")
        proposal = await service._owned_proposal(owner, body.proposal_id)
        return _json(await service._to_thread_uncancellable(
            create_winner_run, service, proposal, conversation_id, body.winner))
    except HTTPException:
        raise
    except Exception as exc:
        raise _provider_error("migration_run", exc) from exc


class JevPreviewRequest(BaseModel):
    """Explicit message, connection and model for one PBGui data-transfer preview."""

    message: str = Field(min_length=1, max_length=12_000)
    provider: str = Field(min_length=1, max_length=32)
    model: str = Field(min_length=1, max_length=128)


@router.post("/conversations/{conversation_id}/jev-preview")
async def preview_jev_transfer(
    conversation_id: str,
    body: JevPreviewRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Show the bounded provider payload before a Jev transfer."""
    try:
        result = await get_ai_chat_service().preview_jev_transfer(
            _owner(session), conversation_id, body.message, body.model, body.provider
        )
        return _json(result)
    except Exception as exc:
        raise _provider_error("preview_jev_transfer", exc) from exc


@router.delete("/conversations/{conversation_id}/jev-preview/{preview_id}")
async def discard_jev_preview(
    conversation_id: str,
    preview_id: str,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Discard an unapproved Jev transfer preview."""
    try:
        await get_ai_chat_service().discard_jev_preview(_owner(session), conversation_id, preview_id)
        return _json({"discarded": True})
    except Exception as exc:
        raise _provider_error("discard_jev_preview", exc) from exc


@router.post("/conversations/{conversation_id}/turns")
async def start_turn(
    conversation_id: str,
    body: TurnCreateRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Start one API-owned turn and return immediately."""
    try:
        result = await get_ai_chat_service().start_turn(
            _owner(session), conversation_id, body.message, body.context, body.effort, body.model, body.provider,
            jev_preview_id=body.jev_preview_id,
            service_tier=body.service_tier,
            **({"images": [image.model_dump() for image in body.images]} if body.images else {}),
        )
        return _json(result, status_code=202)
    except Exception as exc:
        raise _provider_error("start_turn", exc) from exc


@router.get("/conversations/{conversation_id}/images/{image_id}")
async def chat_image(conversation_id: str, image_id: str, session: SessionToken = Depends(require_auth)) -> Response:
    """Serve only images referenced by the authenticated owner's retained messages."""
    try:
        service = get_ai_chat_service()
        conversation = await service.get_conversation(_owner(session), conversation_id)
        image = next((image for item in conversation.get('messages', []) for image in item.get('images', []) if image.get('id') == image_id), None)
        if image is None:
            raise AIChatError('Chat image not found')
        _, data = service.image_store.read(_owner(session), conversation_id, image)
        return Response(data, media_type=image['media_type'], headers={'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff'})
    except (ValueError, OSError) as exc:
        raise _provider_error('chat_image', AIChatError('Chat image is unavailable')) from exc
    except Exception as exc:
        raise _provider_error('chat_image', exc) from exc


@router.post("/conversations/{conversation_id}/local-action")
async def record_local_action(
    conversation_id: str,
    body: LocalActionRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Record an already completed reversible browser action without invoking AI."""
    try:
        result = await get_ai_chat_service().record_local_action(
            _owner(session), conversation_id, body.message, body.context
        )
        return _json(result)
    except Exception as exc:
        raise _provider_error("record_local_action", exc) from exc


class UIActionAcknowledgement(BaseModel):
    """Optional current page evidence after a browser action completes."""
    context: dict | None = None
    explorer_result: dict | None = None
    compare_status: str | None = None


@router.post("/conversations/{conversation_id}/ui-actions/{action_id}/ack")
async def acknowledge_ui_action(
    conversation_id: str,
    action_id: str,
    session: SessionToken = Depends(require_auth),
    body: UIActionAcknowledgement | None = None,
) -> JSONResponse:
    """Acknowledge one browser action after an allowlisted page applied it."""
    try:
        kwargs = {"context": body.context} if body else {}
        if body and body.explorer_result is not None:
            kwargs["explorer_result"] = body.explorer_result
        if body and body.compare_status is not None:
            kwargs["compare_status"] = body.compare_status
        await get_ai_chat_service().acknowledge_ui_action(_owner(session), conversation_id, action_id, **kwargs)
        return _json({"status": "acknowledged"})
    except Exception as exc:
        raise _provider_error("acknowledge_ui_action", exc) from exc


@router.post("/conversations/{conversation_id}/rewind")
async def rewind_conversation(
    conversation_id: str,
    body: ConversationRewindRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Rewind one owner-bound conversation to before a selected user message."""
    try:
        result = await get_ai_chat_service().rewind_conversation(
            _owner(session), conversation_id, body.message_index
        )
        return _json(result)
    except Exception as exc:
        raise _provider_error("rewind_conversation", exc) from exc


@router.get("/conversations/{conversation_id}/activity")
async def conversation_activity(
    conversation_id: str,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Return non-sensitive progress for one active owner-bound conversation."""
    try:
        result = await get_ai_chat_service().conversation_activity(
            _owner(session), conversation_id
        )
        return _json(result)
    except Exception as exc:
        raise _provider_error("conversation_activity", exc) from exc


@router.post("/conversations/{conversation_id}/cancel")
async def cancel_chat(
    conversation_id: str,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Cancel one active chat turn."""
    try:
        await get_ai_chat_service().cancel(_owner(session), conversation_id)
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("cancel_chat", exc) from exc


@router.delete("/conversations/{conversation_id}")
async def delete_conversation(
    conversation_id: str,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Delete one persistent owner-bound conversation."""
    try:
        await get_ai_chat_service().delete_conversation(_owner(session), conversation_id)
        return _json({"success": True})
    except Exception as exc:
        raise _provider_error("delete_conversation", exc) from exc


@router.get("/proposals")
async def list_proposals(
    conversation_id: str = Query(default="", max_length=32),
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """List pending owner-bound action proposals."""
    try:
        proposals = await get_ai_capability_service().list_proposals(
            _owner(session), conversation_id
        )
        return _json({"proposals": proposals})
    except Exception as exc:
        raise _provider_error("list_proposals", exc) from exc


@router.get("/capabilities")
async def capability_registry(session: SessionToken = Depends(require_auth)) -> JSONResponse:
    """Return the current effect-aware path-free capability registry."""
    try:
        return _json(get_ai_capability_service().capability_registry(_owner(session)))
    except Exception as exc:
        raise _provider_error("capability_registry", exc) from exc


@router.get("/actions/history")
async def action_history(
    limit: int = Query(default=50, ge=1, le=200),
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Return durable owner-bound proposal decisions and execution outcomes."""
    try:
        records = await get_ai_capability_service().list_action_history(_owner(session), limit)
        return _json({"actions": records})
    except Exception as exc:
        raise _provider_error("action_history", exc) from exc


@router.post("/proposals/{proposal_id}/review")
async def review_config_change(
    proposal_id: str,
    body: ProposalDecisionRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Browser-only review capability; never exposed as a model tool."""
    try:
        service = get_ai_chat_service()
        await service._ensure_owner_loaded(_owner(session))
        conversation = service._owned_conversation(_owner(session), body.conversation_id)
        if conversation.busy:
            raise AIChatError("Wait until the current analysis completes before reviewing changes")
        return _json(await get_ai_capability_service().reviewed_changes.review(
            _owner(session), proposal_id, body.conversation_id, body.payload_digest))
    except Exception as exc:
        raise _provider_error("review_config_change", exc) from exc


@router.get("/proposals/{proposal_id}/host-status")
async def host_proposal_status(
    proposal_id: str,
    conversation_id: str,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Verify one owned host approval after transport loss without replaying it."""
    try:
        return _json(await get_ai_capability_service().read_host_action_status(
            _owner(session), conversation_id, {'proposal_id': proposal_id}))
    except Exception as exc:
        raise _provider_error('host_proposal_status', exc) from exc


@router.post("/proposals/{proposal_id}/approve")
async def approve_proposal(
    proposal_id: str,
    body: ProposalDecisionRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Execute one exact proposal after explicit browser approval."""
    try:
        result = await get_ai_capability_service().approve(
            _owner(session), proposal_id, body.payload_digest, body.conversation_id,
            **({"review_token": body.review_token} if body.review_token else {})
        )
        native_config_saved = (
            result.get("action") == "reviewed_config_change"
            and result.get("status") == "executed"
            and result.get("version") == "v9"
            and result.get("kind") == "optimizer"
            and result.get("mode") == "save"
        )
        if native_config_saved and get_ai_capability_service().analysis_only(_owner(session), body.conversation_id):
            result['continuation'] = {
                'status': 'blocked', 'code': 'analysis_only',
                'message': 'Config saved. This chat is analysis-only; jobs and rentals are disabled. Use New to continue with the saved config.',
            }
            _log(SERVICE, 'PB9 config saved; AI continuation blocked by analysis-only conversation', level='INFO')
            return _json(result)
        if result.get("action") == "reviewed_config_change" and not native_config_saved:
            return _json(result)  # Research-derived changes never restore action permissions.
        if result.get("status") == "executed" or (result.get('action') == 'vast_host_block' and result.get('status') == 'failed'):
            chat_service = get_ai_chat_service()
            from backend.ai.ai_capabilities import AICapabilityService
            from backend.ai.ai_market_data_tools import backtest_queue_receipt
            result = await AICapabilityService._to_thread_uncancellable(backtest_queue_receipt, result)
            from backend.ai.ai_job_followups import subscription
            watch = subscription(proposal_id, result)
            if watch:
                try:
                    registered = await chat_service.watch_jobs(_owner(session), body.conversation_id, proposal_id, watch)
                    if not registered or watch["kind"] in ("baseline", "strategy_study", "holdout_experiment"):
                        result = dict(result, continuation={"status": "watching" if registered else "registered"})
                        return _json(result)
                except Exception as exc:
                    _log(SERVICE, f"Job notification unavailable: {type(exc).__name__}", level="WARNING")
                    watch = None
            continuation_result = {
                key: result.get(key)
                for key in ("proposal_id", "status", "action", "name", "version", "kind", "mode", "names", "queued_count", "template", "jev_result", "issue_url", "review_id", "publication_status")
                if result.get(key) is not None
            }
            if result.get('action') == 'queue_backtests' and result.get('version') == 'v9':
                from backend.ai.ai_market_data_tools import continuation_jobs
                continuation_result['queued'] = continuation_jobs(result)
                continuation_result.update({key: result[key] for key in
                    ('autostart', 'execution_status', 'start_required', 'start_required_job_ids',
                     'job_states', 'next_step') if key in result})
            if result.get('action') == 'start_backtest_queue':
                continuation_result['job_id'] = result.get('job_id')
                continuation_result['next_step'] = ('Call get_pb9_backtest_job with no arguments to recover '
                    'the remaining approved jobs and their actual statuses. Use only job_id for the next '
                    'propose_start_pb9_backtest; do not reuse the start proposal_id as a queue approval ID. '
                    'Respect shared CPU capacity and do not create duplicate backtests.')
            if result.get('action') == 'run_vast_optimizer':
                continuation_result.update({key: result[key] for key in
                    ('job_id', 'worker_id', 'worker_status', 'rental_state', 'execution', 'ai_loop')
                    if key in result})
            if result.get('action') == 'vast_host_block':
                continuation_result.update({key: result[key] for key in
                    ('job_id', 'lease_id', 'machine_id', 'execution_status', 'blocked',
                     'host_block_revision', 'proposal_status', 'current_host_state', 'verification_error', 'error', 'target_verified', 'finalization_pending') if key in result})
            if result.get("action") == "python_analysis":
                try:
                    continuation_result.update(
                        await chat_service.record_approved_action_result(
                            _owner(session), body.conversation_id, result
                        )
                    )
                except Exception as exc:
                    _log(SERVICE, f"Approved analysis result could not be attached to chat: {type(exc).__name__}", level="WARNING")
            if native_config_saved:
                continuation_guidance = (
                    "The native PB9 optimizer config is saved. Continue the user's requested PB9 workflow; "
                    "prepare the separately reviewed Vast proposal if requested. Config approval does not "
                    "authorize queueing, job execution, a paid rental or changes to shared rental settings."
                )
            elif result.get('action') == 'queue_backtests' and result.get('version') == 'v9' and result.get('next_step'):
                continuation_guidance = result['next_step']
            elif result.get('kind') == 'holdout_experiment':
                continuation_guidance = (
                    "Automatic experiment monitoring is unavailable or submission was interrupted. "
                    "Read get_pb9_holdout_experiment using proposal_id. Report accepted and uncertain jobs. "
                    "Do not resubmit or rent. Local checks require monitoring."
                )
            elif result.get('kind') == 'strategy_study':
                continuation_guidance = (
                    "Automatic study monitoring is unavailable. Only the first round was queued. "
                    "Read get_pb9_strategy_study with the proposal_id. Explain that later rounds and automatic "
                    "saves require monitoring. Do not submit additional jobs."
                )
            elif result.get('kind') == 'training_baseline':
                continuation_guidance = (
                    "Call get_pb9_training_baseline once with the returned proposal_id. Automatic monitoring "
                    "is unavailable. Report the actual status. Only on completion "
                    "show each training window, worst metrics and requested limits. Do not start other jobs, "
                    "save configs or rent GPUs."
                )
            elif result.get('action') == 'run_vast_optimizer':
                continuation_guidance = (
                    "Use the returned job_id and version with get_vast_optimizer_job to check the actual "
                    "cloud job and its worker; report the verified status and open its log if requested. "
                    "Approval completion is not proof that optimization has started. Do not create or "
                    "start another job or rental for this completed approval."
                )
            elif result.get("action") == "jev_analysis":
                continuation_guidance = (
                    "Explain the Jev result from this approved action without calling Jev again "
                    "for the same decision."
                )
            else:
                continuation_guidance = "Use the completed action result to continue the user's request."
            if watch:
                continuation_guidance += (
                    " PBGui monitors this job batch and will automatically resume this chat when it ends. "
                    "Do not poll or ask the user to send another message to check completion."
                )
            continuation_message = (
                ("An approved PBGui host action failed or could not be confirmed. Explain its error and current verification; do not repeat a mutation. "
                 if result.get('action') == 'vast_host_block' and result.get('status') == 'failed'
                 else "An approved PBGui action completed successfully. ")
                + continuation_guidance
                + " If no requested step remains, briefly confirm completion. Approved action result:\n"
                + json.dumps(continuation_result, allow_nan=False, separators=(",", ":"))
            )
            try:
                continuation = await chat_service.start_turn(
                    _owner(session),
                    body.conversation_id,
                    continuation_message,
                    None,
                    None,
                    None,
                    None,
                    True,
                )
                result["continuation"] = continuation
            except Exception as exc:
                _log(SERVICE, f"Approved action continuation was not started: {type(exc).__name__}", level="WARNING")
                result["continuation"] = {"status": "not_started"}
        return _json(result)
    except Exception as exc:
        raise _provider_error("approve_proposal", exc) from exc


@router.post("/proposals/{proposal_id}/reject")
async def reject_proposal(
    proposal_id: str,
    body: ProposalDecisionRequest,
    session: SessionToken = Depends(require_auth),
) -> JSONResponse:
    """Reject one proposal without changing PBGui state."""
    try:
        result = await get_ai_capability_service().reject(
            _owner(session), proposal_id, body.payload_digest, body.conversation_id
        )
        return _json(result)
    except Exception as exc:
        raise _provider_error("reject_proposal", exc) from exc


class ResearchPreviewRequest(BaseModel):
    """An edited inline prompt; model selection comes only from the owning chat."""

    model_config = {"extra": "forbid"}
    prompt: str = Field(min_length=1, max_length=12000)


class ResearchApprovalRequest(BaseModel):
    """Approve a pinned preview; no replacement prompt or model is accepted."""

    model_config = {"extra": "forbid"}
    digest: str = Field(min_length=64, max_length=64)


@router.post("/conversations/{conversation_id}/research/preview")
async def preview_research(conversation_id: str, body: ResearchPreviewRequest, session: SessionToken = Depends(require_auth)):
    """Prepare isolated research for review, without generating a model answer."""
    try:
        return _json(await get_ai_chat_service().research.propose(_owner(session), conversation_id, body.prompt))
    except Exception as exc:
        raise _provider_error("research preview", exc) from exc


@router.post("/research/{research_id}/start")
async def start_research(research_id: str, body: ResearchApprovalRequest, session: SessionToken = Depends(require_auth)):
    """Start only the exact owner-scoped approved preview."""
    try:
        return _json(await get_ai_chat_service().research.approve(_owner(session), research_id, body.digest))
    except Exception as exc:
        raise _provider_error("research start", exc) from exc


@router.get("/research/{research_id}")
async def get_research(research_id: str, session: SessionToken = Depends(require_auth)):
    """Read a display-only result without exposing it to model message history."""
    try:
        service = get_ai_chat_service()
        await service._ensure_owner_loaded(_owner(session))
        return _json(service.research.get(_owner(session), research_id))
    except Exception as exc:
        raise _provider_error("research status", exc) from exc


@router.post("/research/{research_id}/cancel")
async def cancel_research(research_id: str, session: SessionToken = Depends(require_auth)):
    """Cancel an owned research task and await cleanup."""
    try:
        service = get_ai_chat_service()
        await service._ensure_owner_loaded(_owner(session))
        return _json(await service.research.cancel(_owner(session), research_id))
    except Exception as exc:
        raise _provider_error("research cancel", exc) from exc


@router.get('/loop-template-options')
def loop_template_options(session: SessionToken = Depends(require_auth), version: str = 'v8') -> JSONResponse:
    """Return local prompt-builder choices without starting jobs or fetching markets."""
    from backend.loops.loop_runtime import LoopRuntime
    try:
        api = LoopRuntime(version).api()
    except ValueError:
        raise HTTPException(422, 'Select PB8 or PB9 optimizer') from None
    _configs_dir, _CONFIG_FILENAME = api._configs_dir, api._CONFIG_FILENAME

    # Only names are needed here. The full listing scans managed backtests and
    # seed metadata, delaying choices even when result summaries are disabled.
    root = _configs_dir()
    configs = []
    if root.is_dir() and not root.is_symlink():
        configs = [{'name': directory.name} for directory in sorted(root.iterdir())
                   if directory.is_dir() and not directory.is_symlink()
                   and (directory / _CONFIG_FILENAME).is_file()
                   and not (directory / _CONFIG_FILENAME).is_symlink()]
    return _json({'configs': configs})
