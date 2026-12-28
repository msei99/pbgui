"""Framework-independent live bundle files shared by APIs and minimal VPS workers."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import stat
from typing import Any
import uuid


SERVICE = "LiveBundleFiles"
MAX_PB9_CONFIG_FILE_BYTES = 8 * 1024 * 1024
MAX_PB9_SIDECAR_BYTES = 64 * 1024
MAX_PB9_NOTE_LENGTH = 2000


class BundleFileError(ValueError):
    """Carry a fixed, path-free reason why a stored bundle is unusable."""


def validate_target(hostname: Any) -> str:
    """Validate an exact enabled_on target without importing an HTTP framework."""
    if not isinstance(hostname, str) or hostname != hostname.strip():
        raise ValueError("Invalid enabled_on target")
    if not hostname or hostname in {".", ".."} or any(char in hostname for char in ("/", "\\", "\x00")):
        raise ValueError("Invalid enabled_on target")
    if any(ord(char) < 32 for char in hostname):
        raise ValueError("Invalid enabled_on target")
    return hostname


def read_json(path: Path, limit: int) -> Any:
    """Read one bounded regular JSON file without following a final symlink."""
    def reject_constant(value):
        """Reject nonfinite JSON constants in stored bundles."""
        raise ValueError("Nonfinite JSON constant")

    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    with os.fdopen(descriptor, "rb") as handle:
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            raise BundleFileError("A PB9 bundle file is not a regular file")
        data = handle.read(limit + 1)
    if len(data) > limit:
        raise BundleFileError("A PB9 bundle file exceeds its size limit")
    return json.loads(data.decode("utf-8"), parse_constant=reject_constant)


def checked_pb9_sidecar(raw: Any) -> dict[str, Any]:
    """Return owned runtime metadata and bounded non-secret editor preferences."""
    if not isinstance(raw, dict) or raw.get("runtime") != "pb9":
        raise BundleFileError("pbgui.json must declare the pb9 runtime")
    version = raw.get("version")
    if type(version) is not int or version < 1:
        raise BundleFileError("pbgui.json requires a positive integer version")
    note = raw.get("note", "")
    if not isinstance(note, str) or len(note) > MAX_PB9_NOTE_LENGTH:
        raise BundleFileError("pbgui.json has an invalid note")
    try:
        enabled_on = validate_target(raw.get("enabled_on"))
    except ValueError:
        raise BundleFileError("pbgui.json has an invalid enabled_on target") from None
    from backend.pb9.pb9_gui_preferences import filter_preferences
    try:
        preferences = filter_preferences(raw)
    except ValueError as exc:
        raise BundleFileError(str(exc)) from None
    return {"runtime": "pb9", "version": version, "enabled_on": enabled_on, "note": note,
            **({"cluster_managed": True} if raw.get("cluster_managed") is True else {}),
            **preferences}


def read_pb9_bundle(directory: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    """Read authored native source and its sidecar; never invoke native code."""
    if directory.is_symlink() or not directory.is_dir():
        raise BundleFileError("The PB9 bundle directory is missing or unsafe")
    native = read_json(directory / "config.json", MAX_PB9_CONFIG_FILE_BYTES)
    if not isinstance(native, dict) or "pbgui" in native:
        raise BundleFileError("config.json must be a native PB9 object without PBGui metadata")
    return native, checked_pb9_sidecar(read_json(directory / "pbgui.json", MAX_PB9_SIDECAR_BYTES))


def publish_staged_bundle(stage_dir: Path, target_dir: Path, *, generation_prefix: str, label: str,
                          on_publish=None) -> None:
    """Atomically replace one complete live bundle, restoring on placement failure."""
    previous_dir = target_dir.parent / f"{generation_prefix}-old-{uuid.uuid4().hex}"
    moved_previous = False
    placed = False
    try:
        if target_dir.exists():
            if target_dir.is_symlink() or not target_dir.is_dir():
                raise OSError(f"{label} target directory is unsafe")
            os.replace(target_dir, previous_dir)
            moved_previous = True
        os.replace(stage_dir, target_dir)
        placed = True
        if on_publish is not None:
            on_publish()
    except Exception:
        if placed:
            shutil.rmtree(target_dir)
        if moved_previous and previous_dir.is_dir() and not target_dir.exists():
            os.replace(previous_dir, target_dir)
        raise
    if moved_previous:
        shutil.rmtree(previous_dir, ignore_errors=True)
