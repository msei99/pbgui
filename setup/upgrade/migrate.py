"""Run only registered upgrade steps, with a durable checkpoint after each step."""

import json
import os
from pathlib import Path
import re
import runpy

from backend.core.file_lock import advisory_directory_lock
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory, read_regular_file_nofollow


def _completed(path: Path, ordered: tuple[str, ...]) -> list[str]:
    """Never guess that a damaged, newer or mismatched history means a fresh install."""
    if not path.exists() and not path.is_symlink():
        return []
    try:
        history = json.loads(read_regular_file_nofollow(path, path.parent, require_single_link=True))
    except (ValueError, OSError) as exc:
        raise RuntimeError("Cannot read the PBGui migration history. Restore it before retrying.") from exc
    done = history.get("completed") if isinstance(history, dict) else None
    if (not isinstance(done, list) or history.get("format") != 1
            or done != list(ordered[:len(done)])):
        raise RuntimeError("Incompatible PBGui migration history. Check the selected release.")
    return done


def migrate(root: Path, ordered: tuple[str, ...]) -> None:
    """Serialize upgrades per installation. Each migration must tolerate replay after a crash."""
    root = root.resolve(strict=True)
    data = root / "data"
    if data.is_symlink():
        raise RuntimeError("Refusing a linked PBGui data directory for migrations.")
    data.mkdir(mode=0o700, exist_ok=True)
    directory = ensure_private_directory(data / "upgrade")
    state = directory / "migrations.json"
    steps = []
    for index, name in enumerate(ordered, 1):
        if not re.fullmatch(fr"{index:03d}_[a-z][a-z0-9_]*", name):
            raise ValueError("Invalid or out-of-order PBGui migration")
        script = root / "setup/migrations" / (name + ".py")
        if script.resolve(strict=True) != script or not script.is_file():
            raise RuntimeError("Unsafe PBGui migration path")
        steps.append(script)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        with advisory_directory_lock(fd, timeout=60):
            done = _completed(state, ordered)
            for step in steps[len(done):]:
                runpy.run_path(str(step))["upgrade"](root)
                done.append(step.stem)
                history = {"format": 1, "completed": done}
                atomic_write_private_text(state, json.dumps(history, indent=4) + "\n")
    finally:
        os.close(fd)
