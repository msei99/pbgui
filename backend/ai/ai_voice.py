"""Short, in-memory microphone utterances. Only download models on explicit setup requests."""
from functools import lru_cache
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic
from threading import Lock

from backend.ai import ai_voice_models as catalog
from backend.core.pbgui_purefunc import PBGDIR, load_ini

TERMS = "PBGui, Passivbot, VPS Manager, Update, Linux, Master"
MODELS = tuple(catalog.REPOS)
# Keep the language picker available even without the optional local runtime.
LANGUAGES = """auto af am ar as az ba be bg bn bo br bs ca cs cy da de el en es et eu fa fi fo fr gl gu ha haw
he hi hr ht hu hy id is it ja jw ka kk km kn ko la lb ln lo lt lv mg mi mk ml mn mr ms mt my ne nl nn no oc
pa pl ps pt ro ru sa sd si sk sl sn so sq sr su sv sw ta te tg th tk tl tr tt uk ur uz vi yi yo zh yue""".split()
_transfer = None
SAMPLE_RATE = 16000
MAX_BYTES = 25 * SAMPLE_RATE * 2
_inference = Lock()


class VoiceUnavailable(RuntimeError):
    """Optional local dictation is not installed or configured."""


class VoiceUnclear(RuntimeError):
    """Unreliable recognition must never become a chat command."""


def _vocabulary() -> str:
    """Give the decoder spelling hints, never an example command or host configuration."""
    hints = TERMS
    names = set()
    inventory = Path(PBGDIR) / "data/vpsmanager/hosts"
    try:
        if not inventory.is_symlink():
            names.update(path.name for path in inventory.iterdir() if not path.is_symlink() and path.is_dir())
    except OSError:
        pass
    local = str(load_ini("main", "pbname") or "")
    # Whisper limits its preceding context. Keep the local host and a bounded
    # set of short DNS names. No credentials, IPs, prompts or command examples.
    for name in [local, *sorted(names - {local})]:
        if not re.fullmatch(r"(?=[\w.-]*[a-zA-Z])[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}", name):
            continue
        if len(hints) + len(name) + 2 > 400:
            break
        hints += ", " + name
    return hints


@lru_cache(maxsize=1)
def _model(name="small", device="cpu"):
    from faster_whisper import WhisperModel

    return WhisperModel(name, device=device, compute_type="int8" if device == "cpu" else "float16",
                        cpu_threads=4, local_files_only=True)


def download_status():
    state = _transfer
    if state is None:
        return {"downloading": None}
    name, done, total, updated = state
    return {"downloading": name, "transfer": {"done": done, "total": total,
            "idle_seconds": int(monotonic() - updated)}}


def download(name: str):
    """Only explicit setup requests may download an allowlisted local model."""
    global _transfer
    if name not in MODELS:
        raise ValueError("Unknown model")
    if not _inference.acquire(blocking=False):
        raise BlockingIOError
    try:
        _transfer = (name, 0, 0, monotonic())
        worker = Path(__file__).with_name("ai_voice_download.py")
        with subprocess.Popen([sys.executable, str(worker), name], stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL, text=True, errors="replace") as process:
            for line in process.stdout:
                match = re.fullmatch(r"bytes (\d{1,12}) (\d{1,12})", line.strip())
                if match:
                    done, total = map(int, match.groups())
                    if 0 <= done <= total and total:
                        _transfer = (name, done, total, monotonic())
            if process.wait():
                raise RuntimeError("Model download failed")
        if not catalog.inspect_model(catalog.cache_root(), name)["installed"]:
            raise RuntimeError("Incomplete download")
    finally:
        _transfer = None
        _inference.release()


def host_choices(text: str) -> dict:
    """Require manual review of multiple inventory targets, or digits for numbered siblings."""
    names = _vocabulary().split(", ")[len(TERMS.split(", ")):]
    targets = [name for name in names
               for _ in re.finditer(r"(?<![\w.-])" + re.escape(name) + r"(?![\w-]|\.\w)", text, re.I)]
    if len(targets) > 1:
        return {"multiple_hosts": True}
    if targets:
        name = targets[0]
        match = re.fullmatch(r"(.+?)([0-9]+)", name)
        if match:
            pattern = re.escape(match[1]) + r"[0-9]{" + str(len(match[2])) + "}"
            siblings = [h for h in names if h != name and re.fullmatch(pattern, h, re.I)]
            if siblings:
                return {"host_choices": [name, *siblings]}
        return {"single_host": True}
    return {}


def transcribe(pcm: bytes, language: str, name="small", device="cpu") -> str:
    """Accept only raw 16 kHz mono signed little-endian samples."""
    import numpy as np

    if name not in MODELS or device not in {"cpu", "cuda"} or language not in LANGUAGES or not 3200 <= len(pcm) <= MAX_BYTES or len(pcm) % 2:
        raise ValueError("Invalid dictation audio")
    if not _inference.acquire(blocking=False):
        raise BlockingIOError("Dictation is busy")
    try:
        try:
            model = _model(name, device)
        except (ImportError, OSError, RuntimeError, ValueError) as exc:
            raise VoiceUnavailable from exc
        samples = np.frombuffer(pcm, dtype="<i2").astype(np.float32) / 32768
        segments, _ = model.transcribe(samples, language=None if language == "auto" else language, beam_size=3, temperature=0, vad_filter=True,
                                       hotwords=_vocabulary(),
                                       condition_on_previous_text=False, without_timestamps=True)
        parts = []
        for segment in segments:
            if segment.avg_logprob < -0.8 or segment.no_speech_prob > 0.6 or segment.compression_ratio > 2.4:
                raise VoiceUnclear
            parts.append(segment.text.strip())
        return " ".join(parts).strip()
    finally:
        _inference.release()
