"""File boundaries shared by PB7 sparse override endpoints."""

from pathlib import Path

from fastapi import HTTPException

SERVICE = "OverridePaths"
_RUN_RESERVED = {"config.json", "config_run.json", "ignored_coins.json", "approved_coins.json"}
_BACKTEST_RESERVED = {"backtest.json", "migration_report.json"}


def override_path(root: Path, name: str, filename: str, *, backtest: bool = False) -> Path:
    """Reject reserved names, path components and links before reading or mutating a bundle."""
    reserved = _BACKTEST_RESERVED if backtest else _RUN_RESERVED
    if (not filename.endswith(".json") or filename.startswith(".") or ".." in filename
            or filename.casefold() in reserved):
        raise HTTPException(400, "Invalid or reserved override filename")
    for part in (name, filename):
        if (not part or part in {".", ".."} or "/" in part or "\\" in part
                or any(ord(char) < 32 or ord(char) == 127 for char in part)):
            raise HTTPException(400, "Invalid override path")
    directory = root / name
    target = directory / filename
    if any(path.is_symlink() for path in (root, directory, target, target.with_suffix(".json.tmp"))):
        raise HTTPException(400, "Linked override paths are not supported")
    return target
