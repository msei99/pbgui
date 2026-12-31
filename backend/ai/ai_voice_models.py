"""Inspect only the approved Faster Whisper repositories in the server's HF cache."""
from functools import lru_cache
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess

# Decimal MB, approximate full downloads. Keep the inventory usable without network access.
REPOS = {
    "base": ("Systran/faster-whisper-base", 148),
    "small": ("Systran/faster-whisper-small", 486),
    "medium": ("Systran/faster-whisper-medium", 1531),
    "large-v3-turbo": ("mobiuslabsgmbh/faster-whisper-large-v3-turbo", 1620),
    "large-v3": ("Systran/faster-whisper-large-v3", 3090),
}


def cache_root():
    from huggingface_hub.constants import HF_HUB_CACHE

    return Path(HF_HUB_CACHE).resolve()


def repository(root, name):
    return root / ("models--" + REPOS[name][0].replace("/", "--"))


def _complete(repo, external):
    """Check the main revision the local loader will actually use."""
    try:
        ref = repo / "refs/main"
        if ref.is_symlink() or ref.parent.is_symlink() or ref.stat().st_size > 128:
            return False
        revision = ref.read_text().strip()
        if not re.fullmatch("[a-f0-9]{40}", revision):
            return False
        snapshot = repo / "snapshots" / revision
        if snapshot.is_symlink() or snapshot.parent.is_symlink():
            return False
        def valid(filename):
            target = (snapshot / filename).resolve()
            return (target.is_relative_to(repo) or target in external) and target.is_file() and target.stat().st_size > 0

        return (all(valid(f) for f in ("model.bin", "config.json", "tokenizer.json"))
                and (valid("vocabulary.txt") or valid("vocabulary.json")))
    except (OSError, RuntimeError, UnicodeError):
        return False


def inspect_model(root, name):
    repo = repository(root, name)
    item = dict(name=name, download_bytes=REPOS[name][1] * 1_000_000, installed=False,
                present=False, size=0, reclaimable=0, shared=0, unsafe=False)
    if repo.is_symlink():
        return {**item, "unsafe": True}
    if not repo.is_dir():
        return item
    item["present"] = True
    external = set()
    seen = set()
    try:
        for folder, _, files in os.walk(repo, followlinks=False):
            for filename in files:
                path = Path(folder) / filename
                if path.is_symlink():
                    # Some installations deduplicate large files in a global blob store.
                    target = path.resolve()
                    if target.is_relative_to(root / "blobs") and target.is_file():
                        external.add(target)
                    continue
                info = path.stat(follow_symlinks=False)
                key = (info.st_dev, info.st_ino)
                if key in seen:
                    continue
                seen.add(key)
                item["size"] += info.st_size
                if info.st_nlink == 1:
                    item["reclaimable"] += info.st_size
        item["size"] += sum(path.stat().st_size for path in external)
        item["shared"] = item["size"] - item["reclaimable"]
        item["installed"] = _complete(repo, external)
    except (OSError, RuntimeError):
        item["unsafe"] = True
    return item


@lru_cache(maxsize=1)
def hardware():
    cpu = platform.processor() or platform.machine()
    try:
        with open("/proc/cpuinfo") as stream:
            cpu = next((line.split(":", 1)[1].strip() for line in stream if line.startswith("model name")), cpu)
    except OSError:
        pass
    try:
        import ctranslate2
        count = ctranslate2.get_cuda_device_count()
    except (ImportError, RuntimeError, OSError):
        count = 0
    gpu = f"{count} CUDA GPU(s)" if count else "No CUDA GPU detected"
    if count and shutil.which("nvidia-smi"):
        try:
            names = subprocess.check_output(["nvidia-smi", "--query-gpu=name", "--format=csv,noheader"],
                                            timeout=3, text=True, stderr=subprocess.DEVNULL)
            gpu = ", ".join(names.splitlines()) or gpu
        except (OSError, subprocess.SubprocessError):
            pass
    return {"cpu": cpu, "gpu": gpu, "cuda": bool(count)}


def inventory():
    root = cache_root()
    disk = next(p for p in (root, *root.parents) if p.exists())
    return {**hardware(), "free": shutil.disk_usage(disk).free,
            "models": [inspect_model(root, name) for name in REPOS]}


def remove(name):
    """Never follow a model directory link or unlink a shared cache target."""
    root = cache_root()
    repo = repository(root, name)
    if repo.is_symlink() or not repo.is_dir() or repo.is_mount():
        raise ValueError("Invalid model directory")
    shutil.rmtree(repo)
