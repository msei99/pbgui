"""Owner-scoped voice preferences and optional OpenAI transcription."""
from __future__ import annotations

import asyncio
import io
import json
import re
import wave
from typing import Literal

import aiohttp
from pydantic import BaseModel, ConfigDict, StrictBool, field_validator

from backend.ai import ai_voice
from backend.core.file_lock import advisory_file_lock
from backend.core.secure_files import atomic_write_private_text, read_regular_file_nofollow, secure_private_file


class VoiceSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    engine: Literal["local", "openai"] = "local"
    model: Literal["base", "small", "medium", "large-v3-turbo", "large-v3"] = "small"
    device: Literal["cpu", "cuda"] = "cpu"
    language: str = "de"
    share_hosts: StrictBool = False

    @field_validator("language")
    @classmethod
    def known_language(cls, value):
        if value not in ai_voice.LANGUAGES:
            raise ValueError("Unsupported voice language")
        return value


class VoiceError(RuntimeError):
    """Safe to display. Never include provider payloads, credentials or audio."""


def preferences(store, owner, settings=None, *, key=None):
    """Update preferences or the API key independently under the existing credential lock."""
    path = store._path(owner).with_suffix(".voice.json")
    with advisory_file_lock(store.lock_target):
        data = {}
        if path.is_symlink():
            raise VoiceError("Voice storage unavailable.")
        if path.exists():
            secure_private_file(path)
            data = json.loads(read_regular_file_nofollow(path, store.root, max_bytes=8192))
        saved = VoiceSettings.model_validate(data.get("settings", {}))
        secret = data.get("api_key", "")
        if key is not None:
            if key and not re.fullmatch(r"sk-[A-Za-z0-9_-]{13,1021}", key):
                raise VoiceError("Enter an OpenAI API key.")
            secret = key
            if not secret:
                saved = saved.model_copy(update={"engine": "local", "share_hosts": False})
        if settings is not None:
            if settings.engine == "openai" and not secret:
                raise VoiceError("Save an OpenAI API key first.")
            saved = settings
        if key is not None or settings is not None:
            atomic_write_private_text(path, json.dumps({"settings": saved.model_dump(), "api_key": secret}))
        return saved, secret


def public_settings(store, owner, *args, **kwargs):
    saved, key = preferences(store, owner, *args, **kwargs)
    return {**saved.model_dump(), "has_key": bool(key), "languages": ai_voice.LANGUAGES}


def remove_model(store, owner, name):
    """Serialize deletion with local inference and changes to any user's saved default."""
    if not ai_voice._inference.acquire(blocking=False):
        raise VoiceError("Local dictation busy.")
    try:
        with advisory_file_lock(store.lock_target):
            current = store._path(owner).with_suffix(".voice.json")
            if name == "small" and not current.exists():
                raise VoiceError("Save a different default first.")
            for path in store.root.glob("*.voice.json"):
                data = json.loads(read_regular_file_nofollow(path, store.root, max_bytes=8192))
                saved = VoiceSettings.model_validate(data.get("settings", {}))
                if saved.engine == "local" and saved.model == name:
                    raise VoiceError("This model is a saved local default. Change the default first.")
            ai_voice._model.cache_clear()
            ai_voice.catalog.remove(name)
    finally:
        ai_voice._inference.release()


def _wav(pcm: bytes) -> bytes:
    output = io.BytesIO()
    with wave.open(output, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(ai_voice.SAMPLE_RATE)
        wav.writeframes(pcm)
    return output.getvalue()


async def openai_transcribe(service, key: str, pcm: bytes, language: str, share_hosts: bool) -> str:
    """Send one WAV directly to the fixed transcription endpoint without redirects or retries."""
    if not key:
        raise VoiceError("Save an OpenAI API key under AI Setup → Voice.")
    form = aiohttp.FormData()
    form.add_field("model", "gpt-transcribe")
    form.add_field("file", _wav(pcm), filename="voice.wav", content_type="audio/wav")
    if language != "auto":
        form.add_field("languages[]", language)
    terms = ai_voice.TERMS
    if share_hosts:
        terms = await asyncio.to_thread(ai_voice._vocabulary)
    for term in terms.split(", "):
        form.add_field("keywords[]", term)
    try:
        http = await service._http_session()
        async with http.post("https://api.openai.com/v1/audio/transcriptions", data=form,
                             headers={"Authorization": "Bearer " + key}, allow_redirects=False,
                             timeout=aiohttp.ClientTimeout(total=60, connect=10)) as response:
            if response.status != 200:
                message = {401: "Check the OpenAI API key.", 403: "Check OpenAI project permissions.",
                           404: "GPT-Transcribe unavailable for this project.",
                           429: "Check OpenAI API credits and rate limits."}.get(response.status, "Transcription failed.")
                raise VoiceError(f"OpenAI HTTP {response.status}. {message}")
            payload = await service._read_json_response(response, expected_status=200, max_bytes=65536)
    except VoiceError:
        raise
    except Exception:
        raise VoiceError("OpenAI request failed. Check connectivity and API access.") from None
    text = payload.get("text") if isinstance(payload, dict) else None
    if not isinstance(text, str) or len(text) > 12000:
        raise VoiceError("Invalid transcription response.")
    return text.strip()
