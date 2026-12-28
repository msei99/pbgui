"""Relocate restart commands for pre-upgrade transient Vast units."""

import os
from pathlib import Path
import re
import subprocess
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from backend.core.secure_files import atomic_write_private_text

_UNIT = re.compile(r"pbgui-vast-(?:pool|([0-9a-f]{32})-(run|guard))\.service")


def migrate(root: Path, runtime: Path, properties: str) -> bool:
    """Only remap the exact legacy launch command from this working directory."""
    changed = False
    for block in properties.strip().split("\n\n"):
        props = dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
        unit = props.get("Id", "")
        match = _UNIT.fullmatch(unit)
        if not match or props.get("Transient") != "yes" or props.get("WorkingDirectory") != str(root):
            continue
        identifier, mode = match.groups()
        runner = "vast_job_runner.py" if identifier else "vast_pool.py"
        arguments = f" {mode} {identifier}" if identifier else ""
        start = props.get("ExecStart", "")
        command = re.fullmatch(
            r"\{ path=(/[A-Za-z0-9_./~-]+) ; argv\[\]=\1 "
            + re.escape(str(root / runner) + arguments) + r" ; [^{}]*\}", start,
        )
        if not command:
            continue
        if not re.fullmatch(r"/[A-Za-z0-9_./~-]+", str(root)):
            raise ValueError("Unsupported Vast working directory")
        script = root / "backend/vast" / runner
        if not script.is_file():
            raise RuntimeError("Missing Vast supervisor")
        directory = runtime / "systemd/user" / (unit + ".d")
        if directory.resolve() != directory:
            raise RuntimeError("Refusing linked systemd override directory")
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        override = directory / "50-pbgui-v219.conf"
        content = f"[Service]\nExecStart=\nExecStart={command[1]} {script}{arguments}\n"
        if override.is_symlink() or (override.exists() and override.read_text() != content):
            raise RuntimeError("Unexpected Vast service override")
        if not override.exists():
            atomic_write_private_text(override, content)
        # Reissue the reload after an interrupted or failed first attempt.
        changed = True
    return changed


if __name__ == "__main__":
    result = subprocess.run(
        ["systemctl", "--user", "show", "--no-pager",
         "--property=Id,Transient,WorkingDirectory,ExecStart", "pbgui-vast-*.service"],
        text=True, capture_output=True, timeout=15, check=True,
    )
    if migrate(Path(__file__).resolve().parents[2], Path("/run/user") / str(os.getuid()), result.stdout):
        sys.stdout.write("reload\n")
