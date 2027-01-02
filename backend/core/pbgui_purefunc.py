import json
import hjson
import pprint
import ast
import configparser
import io
import os
import platform
import tempfile
from pathlib import Path, PurePath
import subprocess
import re
from dataclasses import dataclass
from typing import Callable, TypeVar

from backend.core.secure_files import atomic_write_private_text


def coin_from_symbol_code(symbol_code: str) -> str:
    """Return a normalized base coin from various symbol code formats.

    Examples:
    - "DOGE_USDT:USDT" -> "DOGE"
    - "BTC/USDT:USDT"  -> "BTC"
    - "BTCUSDC"        -> "BTC"
    - "kPEPEUSDC"      -> "PEPE"
    - "1000SHIBUSDT"   -> "SHIB"

    This is intentionally lightweight (pure string ops + regex), so it can be
    used across PBGui without pulling in heavier modules.
    """
    s = str(symbol_code or "").strip()
    if not s:
        return ""

    # Split on common separators used by ccxt/PB7 cache dirs
    # (take the base part before the quote/settle).
    for sep in ("_", "/", ":", "-"):
        if sep in s:
            s = s.split(sep, 1)[0]
            break

    s = s.strip()
    if not s:
        return ""

    # Remove quote currency suffixes if present.
    for quote in ("USDT", "USDC", "BUSD", "TUSD", "USD", "EUR", "GBP", "DAI"):
        if s.endswith(quote) and len(s) > len(quote):
            s = s[: -len(quote)]
            break

    # Hyperliquid multiplier prefix (kPEPE -> PEPE)
    if s.startswith("k") and len(s) > 1 and s[1].isupper():
        s = s[1:]

    # Numeric multiplier prefixes (1000SHIB -> SHIB)
    m = re.match(r"^(\d+)([A-Z].*)$", s)
    if m:
        multiplier, coin = m.groups()
        if multiplier in {"1000", "10000", "100000", "1000000", "10000000", "1000000000"}:
            s = coin

    return s.strip().upper()


def pbgui_ini_path() -> Path:
    return Path(__file__).resolve().parents[2] / "pbgui.ini"


@dataclass(frozen=True)
class IniSignature:
    """Identity and metadata for one published INI generation."""

    exists: bool
    mtime_ns: int | None
    size: int | None
    inode: int | None


class IniMissingValueError(LookupError):
    """Raised when a requested INI section or option is absent."""


class IniInvalidValueError(ValueError):
    """Raised when an existing INI option cannot be converted."""


_T = TypeVar("_T")

_RETIRED_CMC_INI_FIELDS = frozenset({
    "api_key",
    "credit_limit_monthly",
    "credit_limit_monthly_reset",
    "credit_limit_monthly_reset_timestamp",
    "credits_used_day",
    "credits_used_month",
    "credits_left",
})
_RETIRED_TRADFI_INI_FIELDS = frozenset(
    f"{provider}_{suffix}"
    for provider in ("alpaca", "polygon", "finnhub", "alphavantage", "tiingo")
    for suffix in (
        "api_key",
        "api_secret",
        "api_key_id",
        "api_secret_key",
        "key",
        "secret",
        "secret_key",
        "api_token",
        "access_token",
        "token",
    )
)


def _reject_retired_credential_ini_field(section: str, parameter: str) -> None:
    """Permanently reject exact legacy credential fields before any INI write."""

    normalized_section = str(section).strip().lower()
    normalized_parameter = str(parameter).strip().lower()
    denied = (
        normalized_section == "coinmarketcap"
        and normalized_parameter in _RETIRED_CMC_INI_FIELDS
    ) or (
        normalized_section == "tradfi_profiles"
        and normalized_parameter in _RETIRED_TRADFI_INI_FIELDS
    )
    if denied:
        from backend.credentials.credential_store import legacy_credential_writes_frozen

        if legacy_credential_writes_frozen(Path(pbgui_ini_path()).parent):
            raise ValueError(
                f"Legacy credential INI field is frozen during migration: "
                f"[{normalized_section}] {normalized_parameter}"
            )
        raise ValueError(
            f"Legacy credential INI field is permanently read-only: "
            f"[{normalized_section}] {normalized_parameter}"
        )


def _new_ini_parser() -> configparser.ConfigParser:
    return configparser.ConfigParser()


def _copy_ini_parser(source: configparser.ConfigParser) -> configparser.ConfigParser:
    target = _new_ini_parser()
    buffer = io.StringIO()
    source.write(buffer)
    target.read_string(buffer.getvalue())
    return target


@dataclass(frozen=True)
class IniSnapshot:
    """Read-only view of one coherently read INI file generation."""

    path: Path
    signature: IniSignature
    _parser: configparser.ConfigParser

    @property
    def parser(self) -> configparser.ConfigParser:
        """Return a mutable copy so the snapshot itself cannot be changed."""
        return _copy_ini_parser(self._parser)

    def has_option(self, section: str, option: str) -> bool:
        return self._parser.has_option(section, option)

    def get(self, section: str, option: str) -> str:
        if not self._parser.has_option(section, option):
            raise IniMissingValueError(f"Missing INI value [{section}] {option}")
        return self._parser.get(section, option)

    def get_typed(self, section: str, option: str, converter: Callable[[str], _T]) -> _T:
        value = self.get(section, option)
        try:
            return converter(value)
        except (TypeError, ValueError) as exc:
            raise IniInvalidValueError(f"Invalid INI value [{section}] {option}") from exc


def _canonical_ini_path(path: str | os.PathLike[str] | None = None) -> Path:
    return Path(path if path is not None else pbgui_ini_path()).expanduser().resolve(strict=False)


def _ini_signature(path: Path) -> IniSignature:
    try:
        stat_result = path.stat()
    except FileNotFoundError:
        return IniSignature(False, None, None, None)
    return IniSignature(
        True,
        stat_result.st_mtime_ns,
        stat_result.st_size,
        getattr(stat_result, "st_ino", None),
    )


def load_ini_snapshot(
    path: str | os.PathLike[str] | None = None,
    *,
    attempts: int = 5,
) -> IniSnapshot:
    """Read and parse one stable, atomically published INI generation."""
    if attempts < 1:
        raise ValueError("attempts must be at least 1")
    ini_path = _canonical_ini_path(path)
    for _ in range(attempts):
        before = _ini_signature(ini_path)
        if not before.exists:
            after = _ini_signature(ini_path)
            if before == after:
                return IniSnapshot(ini_path, before, _new_ini_parser())
            continue
        try:
            content = ini_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            continue
        after = _ini_signature(ini_path)
        if before != after:
            continue
        parser = _new_ini_parser()
        parser.read_string(content)
        return IniSnapshot(ini_path, after, parser)
    raise RuntimeError(f"INI file changed while being read: {ini_path}")


def pbgui_auth_secrets_path() -> Path:
    return Path(__file__).resolve().parents[2] / "data" / "auth" / "secrets.toml"


def _normalize_path_setting(value: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    candidate = Path(raw).expanduser()
    if not candidate.is_absolute() or ".." in raw or raw.startswith("~"):
        candidate = candidate.resolve(strict=False)
    return str(candidate)


def _normalize_ini_value(parameter: str, value: str) -> str:
    if parameter in {"pb7dir", "pb7venv", "pb8dir", "pb8venv"}:
        return _normalize_path_setting(value)
    return str(value)


def _write_ini_config(pb_config: configparser.ConfigParser, path: str | os.PathLike[str] | None = None) -> None:
    ini_path = _canonical_ini_path(path)
    buffer = io.StringIO()
    pb_config.write(buffer)
    atomic_write_private_text(ini_path, buffer.getvalue())


def update_ini(
    mutator: Callable[[configparser.ConfigParser], _T],
    path: str | os.PathLike[str] | None = None,
) -> _T:
    """Apply one locked read-modify-write transaction to an INI file."""
    from backend.core.file_lock import advisory_file_lock

    ini_path = _canonical_ini_path(path)
    with advisory_file_lock(ini_path):
        pb_config = load_ini_snapshot(ini_path).parser
        result = mutator(pb_config)
        if path is None:
            _write_ini_config(pb_config)
        else:
            _write_ini_config(pb_config, ini_path)
        return result


def save_ini(section : str, parameter : str, value : str):
    _reject_retired_credential_ini_field(section, parameter)

    def mutate(pb_config: configparser.ConfigParser) -> None:
        if not pb_config.has_section(section):
            pb_config.add_section(section)
        pb_config.set(section, parameter, _normalize_ini_value(parameter, value))

    update_ini(mutate)

def save_ini_section(
    section: str, values: dict[str, str], *,
    validate: Callable[[configparser.ConfigParser, set[tuple[str, str]]], None] | None = None,
) -> None:
    """Save a batch, optionally validating its changed keys under the same lock."""
    for parameter in (values or {}):
        _reject_retired_credential_ini_field(section, str(parameter))

    def mutate(pb_config: configparser.ConfigParser) -> None:
        """Validate the complete candidate parser before atomic publication."""
        if not pb_config.has_section(section):
            pb_config.add_section(section)
        changed_keys = set()
        for parameter, value in (values or {}).items():
            key = str(parameter)
            previous = (pb_config.get(section, key, raw=True)
                        if validate is not None and pb_config.has_option(section, key) else None)
            normalized = _normalize_ini_value(key, str(value))
            pb_config.set(section, key, normalized)
            if validate is not None and previous != normalized:
                changed_keys.add((section, pb_config.optionxform(key)))
        if validate is not None:
            validate(pb_config, changed_keys)

    update_ini(mutate)

def load_ini_section(section: str) -> dict[str, str]:
    snapshot = load_ini_snapshot()
    parser = snapshot.parser
    if not parser.has_section(section):
        return {}
    return {
        key: _normalize_ini_value(key, value)
        for key, value in parser.items(section)
    }

def load_ini(section : str, parameter : str):
    snapshot = load_ini_snapshot()
    if snapshot.has_option(section, parameter):
        return _normalize_ini_value(parameter, snapshot.get(section, parameter))
    else:
        return ""


def migrate_ini_sections():
    """One-time migration: rename [pbmaster] → [vps_monitor], [pbmaster_ui] → [vps_monitor_ui].

    Preserves all existing keys. Safe to call multiple times (no-op if already migrated).
    Called once at application startup.
    """
    ini_path = pbgui_ini_path()
    if not ini_path.exists():
        return
    from backend.core.file_lock import advisory_file_lock

    with advisory_file_lock(ini_path):
        cfg = load_ini_snapshot(ini_path).parser
        changed = False
        for old, new in [("pbmaster", "vps_monitor"), ("pbmaster_ui", "vps_monitor_ui")]:
            if cfg.has_section(old) and not cfg.has_section(new):
                cfg.add_section(new)
                for key, val in cfg.items(old):
                    cfg.set(new, key, val)
                cfg.remove_section(old)
                changed = True
        if changed:
            _write_ini_config(cfg, ini_path)

def pb7dir(): return load_ini("main", "pb7dir")

def pb7venv(): return load_ini("main", "pb7venv")

def pb8dir(): return load_ini("main", "pb8dir")

def pb8venv(): return load_ini("main", "pb8venv")


def pb7_runtime_status() -> dict:
    current_pb7dir = pb7dir()
    current_pb7venv = pb7venv()
    src_dir = str(Path(current_pb7dir) / "src") if current_pb7dir else ""
    passivbot_file = str(Path(src_dir) / "passivbot.py") if src_dir else ""
    config_load_file = str(Path(src_dir) / "config" / "load.py") if src_dir else ""

    pb7dir_exists = bool(current_pb7dir) and Path(current_pb7dir).is_dir()
    passivbot_exists = bool(passivbot_file) and Path(passivbot_file).is_file()
    config_load_exists = bool(config_load_file) and Path(config_load_file).is_file()
    pb7venv_exists = bool(current_pb7venv) and Path(current_pb7venv).is_file()
    interpreter_name_ok = bool(current_pb7venv) and PurePath(current_pb7venv).name.startswith("python")

    errors: list[str] = []
    warnings: list[str] = []

    if not current_pb7dir:
        errors.append("Passivbot V7 path is not configured.")
    elif not pb7dir_exists:
        errors.append(f"Passivbot V7 path does not exist: {current_pb7dir}")
    else:
        if not passivbot_exists:
            errors.append(f"Passivbot V7 path is missing src/passivbot.py: {passivbot_file}")
        if not config_load_exists:
            errors.append(f"Passivbot V7 path is missing src/config/load.py: {config_load_file}")

    if not current_pb7venv:
        errors.append("Passivbot V7 python interpreter is not configured.")
    elif not pb7venv_exists:
        errors.append(f"Passivbot V7 python interpreter does not exist: {current_pb7venv}")
    elif not interpreter_name_ok:
        errors.append(
            "Passivbot V7 python interpreter must point to a python executable "
            f"(got {PurePath(current_pb7venv).name})."
        )

    pbname = load_ini("main", "pbname").strip() or platform.node()
    role = load_ini("main", "role").strip() or "slave"
    is_master = role == "master"
    import_ready = pb7dir_exists and passivbot_exists and config_load_exists
    venv_ready = pb7venv_exists and interpreter_name_ok

    if import_ready and not venv_ready:
        warnings.append("PB7 source is available, but the configured Python interpreter is not ready.")

    return {
        "pb7dir": current_pb7dir,
        "pb7venv": current_pb7venv,
        "pbname": pbname,
        "role": role,
        "master": is_master,
        "src_dir": src_dir,
        "passivbot_file": passivbot_file,
        "config_load_file": config_load_file,
        "pb7dir_exists": pb7dir_exists,
        "passivbot_exists": passivbot_exists,
        "config_load_exists": config_load_exists,
        "pb7venv_exists": pb7venv_exists,
        "interpreter_name_ok": interpreter_name_ok,
        "import_ready": import_ready,
        "venv_ready": venv_ready,
        "ready": import_ready and venv_ready,
        "errors": errors,
        "warnings": warnings,
    }


def _literal_string_assignment(path: Path, name: str) -> str:
    """Read one bounded top-level string assignment without importing runtime code."""
    if path.stat().st_size > 256 * 1024:
        raise ValueError(f"{path.name} is too large to inspect safely")
    module = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    values: list[str] = []
    for node in module.body:
        if not isinstance(node, (ast.Assign, ast.AnnAssign)):
            continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        value = node.value
        if any(isinstance(target, ast.Name) and target.id == name for target in targets):
            if not isinstance(value, ast.Constant) or not isinstance(value.value, str):
                raise ValueError(f"{name} must be a string literal")
            values.append(value.value)
    if len(values) != 1:
        raise ValueError(f"{name} must be declared exactly once")
    return values[0]


def pb8_runtime_status() -> dict:
    """Return static PB8 artifact readiness without importing PB8 into PBGui."""
    current_pb8dir = pb8dir()
    current_pb8venv = pb8venv()
    src_dir = Path(current_pb8dir) / "src" if current_pb8dir else None
    version_file = src_dir / "passivbot_version.py" if src_dir else None
    schema_file = src_dir / "config" / "schema.py" if src_dir else None
    python_file = Path(current_pb8venv) if current_pb8venv else None
    cli_file = python_file.parent / "passivbot" if python_file else None

    errors: list[str] = []
    warnings: list[str] = []
    version = ""
    config_schema = ""
    pb8dir_exists = bool(current_pb8dir) and Path(current_pb8dir).is_dir()
    version_file_exists = version_file is not None and version_file.is_file()
    schema_file_exists = schema_file is not None and schema_file.is_file()
    python_exists = python_file is not None and python_file.is_file()
    interpreter_name_ok = python_file is not None and python_file.name.startswith("python")
    interpreter_executable = python_exists and os.access(python_file, os.X_OK)
    cli_exists = cli_file is not None and cli_file.is_file()
    cli_executable = cli_exists and os.access(cli_file, os.X_OK)
    src_rust_files = list(src_dir.glob("passivbot_rust*.so")) if src_dir and src_dir.is_dir() else []
    installed_package_rust_files: list[Path] = []
    installed_module_rust_files: list[Path] = []
    runtime_invalid_marker = Path(PBGDIR) / "data" / "locks" / "pb8-runtime-invalid"
    runtime_marked_invalid = runtime_invalid_marker.exists() or runtime_invalid_marker.is_symlink()
    if runtime_marked_invalid:
        errors.append("Passivbot V8 installation or update did not complete successfully; rerun the PB8 update.")
    if python_file:
        venv_dir = python_file.parent.parent
        site_packages_dirs = [venv_dir / "Lib" / "site-packages"]
        venv_lib = venv_dir / "lib"
        if venv_lib.is_dir():
            site_packages_dirs.extend(sorted(venv_lib.glob("python*/site-packages")))
        for site_packages in site_packages_dirs:
            if not site_packages.is_dir():
                continue
            for suffix in ("so", "pyd", "dll", "dylib"):
                installed_module_rust_files.extend(site_packages.glob(f"passivbot_rust*.{suffix}"))
                installed_package_rust_files.extend(site_packages.glob(f"passivbot_rust/passivbot_rust*.{suffix}"))
    src_rust_files = sorted(set(src_rust_files), key=str)
    installed_package_rust_files = sorted(set(installed_package_rust_files), key=str)
    installed_module_rust_files = sorted(set(installed_module_rust_files), key=str)
    installed_rust_files = installed_package_rust_files + installed_module_rust_files
    rust_files = sorted(set(src_rust_files + installed_rust_files), key=str)
    # PB8's rust_utils resolves the installed package before a top-level module.
    # Both wheels can install the same extension, but only the package copy is stamped.
    preferred_rust_files = installed_package_rust_files or installed_module_rust_files or src_rust_files
    try:
        preferred_rust = max(preferred_rust_files, key=lambda path: path.stat().st_mtime) if preferred_rust_files else None
    except OSError:
        preferred_rust = None
    rust_stamp_file = preferred_rust.with_name(f"{preferred_rust.name}.rust-src-sha256") if preferred_rust else None
    rust_stamped = bool(rust_stamp_file and rust_stamp_file.is_file())

    if not current_pb8dir:
        errors.append("Passivbot V8 path is not configured.")
    elif not pb8dir_exists:
        errors.append(f"Passivbot V8 path does not exist: {current_pb8dir}")
    else:
        if not version_file_exists:
            errors.append(f"Passivbot V8 path is missing src/passivbot_version.py: {version_file}")
        else:
            try:
                version = _literal_string_assignment(version_file, "__version__")
            except (OSError, SyntaxError, ValueError) as exc:
                errors.append(f"Passivbot V8 version is invalid: {exc}")
        if not schema_file_exists:
            errors.append(f"Passivbot V8 path is missing src/config/schema.py: {schema_file}")
        else:
            try:
                config_schema = _literal_string_assignment(schema_file, "CONFIG_SCHEMA_VERSION")
            except (OSError, SyntaxError, ValueError) as exc:
                errors.append(f"Passivbot V8 config schema is invalid: {exc}")
        if not rust_files:
            errors.append(
                f"Passivbot V8 Rust extension is missing from the configured runtime: "
                f"{current_pb8venv or src_dir}"
            )
        elif not rust_stamped:
            errors.append(
                "Passivbot V8 Rust extension has no source fingerprint stamp; "
                "rerun the PB8 update on this host."
            )

    version_major_ok = version.lstrip("v").startswith("8.")
    schema_major_ok = config_schema.lstrip("v").startswith("8.")
    if version and not version_major_ok:
        errors.append(f"Passivbot V8 source reports an unexpected version: {version}")
    if config_schema and not schema_major_ok:
        errors.append(f"Passivbot V8 config schema reports an unexpected version: {config_schema}")

    if not current_pb8venv:
        errors.append("Passivbot V8 python interpreter is not configured.")
    elif not python_exists:
        errors.append(f"Passivbot V8 python interpreter does not exist: {current_pb8venv}")
    elif not interpreter_name_ok:
        errors.append(f"Passivbot V8 python interpreter must point to a python executable (got {python_file.name}).")
    elif not interpreter_executable:
        errors.append(f"Passivbot V8 python interpreter is not executable: {current_pb8venv}")
    if current_pb8venv and not cli_exists:
        errors.append(f"Passivbot V8 CLI does not exist: {cli_file}")
    elif cli_exists and not cli_executable:
        errors.append(f"Passivbot V8 CLI is not executable: {cli_file}")

    source_ready = pb8dir_exists and version_file_exists and version_major_ok
    config_ready = schema_file_exists and schema_major_ok
    python_ready = python_exists and interpreter_name_ok and interpreter_executable
    cli_ready = cli_exists and cli_executable
    rust_ready = bool(preferred_rust) and rust_stamped
    ready = source_ready and config_ready and python_ready and cli_ready and rust_ready and not runtime_marked_invalid
    if source_ready and not ready:
        warnings.append("PB8 source is available, but one or more runtime artifacts are not ready.")

    return {
        "pb8dir": current_pb8dir,
        "pb8venv": current_pb8venv,
        "configured": bool(current_pb8dir or current_pb8venv),
        "installation_incomplete": runtime_marked_invalid,
        "src_dir": str(src_dir) if src_dir else "",
        "version_file": str(version_file) if version_file else "",
        "version": version,
        "config_schema_file": str(schema_file) if schema_file else "",
        "config_schema": config_schema,
        "cli_file": str(cli_file) if cli_file else "",
        "rust_file": str(preferred_rust) if preferred_rust else "",
        "rust_stamp_file": str(rust_stamp_file) if rust_stamp_file else "",
        "rust_stamped": rust_stamped,
        "pb8dir_exists": pb8dir_exists,
        "version_file_exists": version_file_exists,
        "version_major_ok": version_major_ok,
        "config_schema_exists": schema_file_exists,
        "config_schema_major_ok": schema_major_ok,
        "pb8venv_exists": python_exists,
        "interpreter_name_ok": interpreter_name_ok,
        "interpreter_executable": interpreter_executable,
        "cli_exists": cli_exists,
        "cli_executable": cli_executable,
        "rust_exists": bool(rust_files),
        "source_ready": source_ready,
        "config_ready": config_ready,
        "python_ready": python_ready,
        "cli_ready": cli_ready,
        "rust_ready": rust_ready,
        "ready": ready,
        "errors": errors,
        "warnings": warnings,
    }

def is_pb7_installed():
    return pb7_runtime_status()["import_ready"]


def pb7srcdir() -> str:
    return pb7_runtime_status()["src_dir"]


def import_passivbot_rust():
    """Import PB7's compiled Rust extension (passivbot_rust).

    This uses `pb7dir` from `pbgui.ini` and prepends `<pb7dir>/src` to `sys.path`.
    """
    import sys

    status = pb7_runtime_status()
    if not status["import_ready"]:
        raise RuntimeError("PB7 source is not ready: " + "; ".join(status["errors"]))

    src_dir = status["src_dir"]
    if src_dir and src_dir not in sys.path:
        sys.path.insert(0, src_dir)

    import passivbot_rust as pbr  # type: ignore

    return pbr

PBGDIR = Path(__file__).resolve().parents[2]
PBGUI_VERSION = "v2.20.12"
_serial_path = PBGDIR / 'api' / 'serial.txt'
PBGUI_SERIAL = _serial_path.read_text().strip() if _serial_path.exists() else ''

SYNC_EXCLUDE_FILES = frozenset({
    "ignored_coins.json", "approved_coins.json",
    "config_run.json", "running_version.txt",
})


def get_syncable_files(instance_name: str) -> list[tuple[str, bytes]]:
    """Return (filename, content) tuples for syncable config files.

    Includes config.json + coin configs. Excludes runtime files.
    """
    inst_dir = PBGDIR / "data" / "run_v7" / instance_name
    if not inst_dir.is_dir():
        return []
    files = []
    for f in sorted(inst_dir.iterdir()):
        if f.is_file() and f.suffix == ".json" and f.name not in SYNC_EXCLUDE_FILES:
            try:
                files.append((f.name, f.read_bytes()))
            except OSError:
                pass
    return files


def validateJSON(jsonData):
    try:
        json.loads(jsonData)
    except (ValueError,TypeError) as err:
        return False
    return True


def compute_pb7_entry_gating_ohlcv_df(
    cfg: dict,
    exchange: str,
    symbol_code: str,
    start_ms: int,
    end_ms: int,
    *,
    side: str = "long",
    warmup_days: int = 3,
    threshold_override: float | None = None,
    use_prev_minute_entry: bool = True,
):
    """Approximate PB7's initial-entry executor distance gate from 1m OHLCV.

    This is meant for PBGui diagnostics and visualization of minutes where the
    planned initial entry was close enough to market for the live executor gate
    to allow posting. It intentionally uses 1m OHLCV bounds (open/close +
    favorable extreme) as an approximation of the market price seen by PB7.

    Returns a pandas.DataFrame with UTC timestamps and columns:
      time, open, high, low, close,
      entry_price, gate_price,
      diff_open, diff_close, diff_best,
      gate_open_open, gate_open_close, gate_open_best,
      dip_only
    """

    from datetime import datetime, timedelta, timezone

    import numpy as np
    import pandas as pd

    ex = str(exchange or "").strip().lower()
    side_n = str(side or "").strip().lower()
    if side_n not in {"long", "short"}:
        raise ValueError("side must be 'long' or 'short'")

    coin = coin_from_symbol_code(symbol_code)
    if not coin:
        raise ValueError("symbol_code has no coin")

    # Parse needed parameters from v7 config.json
    bot = (cfg or {}).get("bot", {}) if isinstance(cfg, dict) else {}
    live = (cfg or {}).get("live", {}) if isinstance(cfg, dict) else {}
    side_cfg = bot.get(side_n, {}) if isinstance(bot, dict) else {}

    span0 = float(side_cfg.get("ema_span_0", 0.0) or 0.0)
    span1 = float(side_cfg.get("ema_span_1", 0.0) or 0.0)
    dist = float(side_cfg.get("entry_initial_ema_dist", 0.0) or 0.0)

    if span0 <= 0.0 or span1 <= 0.0:
        raise ValueError("ema_span_0/ema_span_1 missing or invalid")

    threshold = (
        float(threshold_override)
        if threshold_override is not None
        else float(live.get("initial_entry_exec_max_market_dist_pct", 0.0) or 0.0)
    )
    if threshold < 0.0:
        threshold = 0.0

    pb7_root = pb7dir()
    if not pb7_root:
        raise FileNotFoundError("pb7dir not configured in pbgui.ini")

    # PB7 stores daily 1m OHLCV as npy under historical_data/ohlcvs_<exchange>/<COIN>/YYYY-MM-DD.npy
    # Some exchanges have variants (binanceusdm vs binance).
    exchange_candidates = [ex]
    if ex == "binance":
        exchange_candidates = ["binanceusdm", "binance"]
    
    # Build date list with warmup
    start_dt = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc)
    end_dt = datetime.fromtimestamp(end_ms / 1000, tz=timezone.utc)
    start_day = (start_dt.date() - timedelta(days=max(0, int(warmup_days))))
    end_day = end_dt.date()

    def daterange(d0, d1):
        cur = d0
        while cur <= d1:
            yield cur
            cur = cur + timedelta(days=1)

    # Determine ohlcv_source_dir from backtest config (if set)
    backtest_cfg = (cfg or {}).get("backtest", {}) if isinstance(cfg, dict) else {}
    ohlcv_source_dir = str(backtest_cfg.get("ohlcv_source_dir") or "").strip() or None

    def _load_npy_dir(base: Path) -> list:
        """Load YYYY-MM-DD.npy files from a directory."""
        out = []
        if not base.exists():
            return out
        for d in daterange(start_day, end_day):
            p = base / f"{d.isoformat()}.npy"
            if not p.exists():
                continue
            try:
                a = np.load(p)
                if a is None or getattr(a, "size", 0) == 0:
                    continue
                out.append(a)
            except Exception:
                continue
        return out

    def _load_npz_dir(base: Path) -> list:
        """Load YYYY-MM-DD.npz (PBGui format) from a directory."""
        out = []
        if not base.exists():
            return out
        for d in daterange(start_day, end_day):
            p = base / f"{d.isoformat()}.npz"
            if not p.exists():
                continue
            try:
                z = np.load(p)
                candles = z.get("candles")
                if candles is None or getattr(candles, "size", 0) == 0:
                    continue
                plain = np.column_stack([
                    candles["ts"].astype("int64"),
                    candles["o"].astype(float),
                    candles["h"].astype(float),
                    candles["l"].astype(float),
                    candles["c"].astype(float),
                ])
                out.append(plain)
            except Exception:
                continue
        return out

    # Build candidate coin directory names for PBGui npz format
    pbgui_coin_dirs = [f"{coin}_USDC:USDC"]
    if coin.upper() not in ("USDC", "USDT"):
        pbgui_coin_dirs.append(f"{coin}_USDT:USDT")

    arrays = []
    searched_paths: list[str] = []

    # --- 1) If ohlcv_source_dir is set in config, search ONLY there ---
    if ohlcv_source_dir:
        src_root = Path(ohlcv_source_dir)
        for cand_ex in exchange_candidates:
            # PBGui layout: <ohlcv_source_dir>/<exchange>/1m/<COIN_USDC:USDC>/YYYY-MM-DD.npz
            for coin_dir_name in pbgui_coin_dirs:
                base = src_root / cand_ex / "1m" / coin_dir_name
                searched_paths.append(str(base))
                arrays = _load_npz_dir(base)
                if arrays:
                    break
            if arrays:
                break
            # Also try npy layout: <ohlcv_source_dir>/<exchange>/<coin>/YYYY-MM-DD.npy
            if not arrays:
                base = src_root / cand_ex / coin
                searched_paths.append(str(base))
                arrays = _load_npy_dir(base)
                if arrays:
                    break

        if not arrays:
            raise FileNotFoundError(
                f"No OHLCV data found for {coin} in configured backtest.ohlcv_source_dir={src_root} "
                f"(searched: {', '.join(searched_paths[:6])})"
            )

    # --- 2) PB7 historical_data fallback (only when no explicit source dir) ---
    if not arrays and not ohlcv_source_dir:
        for cand_ex in exchange_candidates:
            base = Path(pb7_root) / "historical_data" / f"ohlcvs_{cand_ex}" / coin
            searched_paths.append(str(base))
            arrays = _load_npy_dir(base)
            if arrays:
                break

    # --- 3) PBGui default data/ohlcv fallback (only when no explicit source dir) ---
    if not arrays and not ohlcv_source_dir:
        pbgui_root = Path(__file__).resolve().parents[2]
        for cand_ex in exchange_candidates:
            for coin_dir_name in pbgui_coin_dirs:
                base = pbgui_root / "data" / "ohlcv" / cand_ex / "1m" / coin_dir_name
                searched_paths.append(str(base))
                arrays = _load_npz_dir(base)
                if arrays:
                    break
            if arrays:
                break

    if not arrays:
        raise FileNotFoundError(
            f"No OHLCV data found for {coin} on {exchange_candidates} "
            f"(searched: {', '.join(searched_paths[:6])})"
        )

    arr = np.vstack(arrays)
    if arr.shape[1] < 5:
        raise ValueError("Unexpected OHLCV npy shape")

    ts = arr[:, 0].astype("int64")
    o = arr[:, 1].astype(float)
    h = arr[:, 2].astype(float)
    l = arr[:, 3].astype(float)
    c = arr[:, 4].astype(float)

    # Sort by timestamp to be safe.
    idx = np.argsort(ts)
    ts, o, h, l, c = ts[idx], o[idx], h[idx], l[idx], c[idx]

    # Filter to include warmup pre-window.
    lo_ms = int(start_ms - max(0, int(warmup_days)) * 86_400_000)
    hi_ms = int(end_ms)
    m = (ts >= lo_ms) & (ts <= hi_ms)
    ts, o, h, l, c = ts[m], o[m], h[m], l[m], c[m]
    if ts.size < 10:
        raise ValueError("Not enough OHLCV rows")

    def ema(series: np.ndarray, span: float) -> np.ndarray:
        span = float(span)
        alpha = 2.0 / (span + 1.0)
        out = np.empty_like(series, dtype=float)
        out[0] = float(series[0])
        for i in range(1, series.shape[0]):
            out[i] = out[i - 1] + alpha * (float(series[i]) - out[i - 1])
        return out

    s2 = (span0 * span1) ** 0.5
    e0 = ema(c, span0)
    e1 = ema(c, span1)
    e2 = ema(c, s2)
    lower = np.minimum(np.minimum(e0, e1), e2)
    upper = np.maximum(np.maximum(e0, e1), e2)

    if side_n == "long":
        entry_raw = lower * (1.0 - dist)
    else:
        entry_raw = upper * (1.0 + dist)

    entry_price = entry_raw.copy()
    if use_prev_minute_entry and entry_price.size > 1:
        entry_price[1:] = entry_price[:-1]
        entry_price[0] = np.nan

    # Gate price: market price must cross this bound for gating to open.
    if side_n == "long":
        gate_price = entry_price / (1.0 - threshold) if threshold < 1.0 else np.nan
        # diff = 1 - P/M
        diff_open = 1.0 - entry_price / o
        diff_close = 1.0 - entry_price / c
        diff_best = 1.0 - entry_price / l
        gate_open_open = o <= gate_price
        gate_open_close = c <= gate_price
        gate_open_best = l <= gate_price
    else:
        gate_price = entry_price / (1.0 + threshold)
        # diff = P/M - 1
        diff_open = entry_price / o - 1.0
        diff_close = entry_price / c - 1.0
        diff_best = entry_price / h - 1.0
        gate_open_open = o >= gate_price
        gate_open_close = c >= gate_price
        gate_open_best = h >= gate_price

    dip_only = gate_open_best & (~gate_open_open) & (~gate_open_close)

    df = pd.DataFrame(
        {
            "ts_ms": ts,
            "time": pd.to_datetime(ts, unit="ms", utc=True),
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "entry_price": entry_price,
            "gate_price": gate_price,
            "diff_open": diff_open,
            "diff_close": diff_close,
            "diff_best": diff_best,
            "gate_open_open": gate_open_open,
            "gate_open_close": gate_open_close,
            "gate_open_best": gate_open_best,
            "dip_only": dip_only,
        }
    )

    # Final filter to requested window
    df = df[(df["ts_ms"] >= int(start_ms)) & (df["ts_ms"] <= int(end_ms))].reset_index(drop=True)
    return df

def validateHJSON(hjsonData):
    try:
        hjson.loads(hjsonData)
    except (ValueError) as err:
        return False
    return True

def config_pretty_str(config: dict):
    try:
        return json.dumps(config, indent=4)
    except TypeError:
        pretty_str = pprint.pformat(config)
        for r in [("'", '"'), ("True", "true"), ("False", "false"), ("None", "null")]:
            pretty_str = pretty_str.replace(*r)
        return pretty_str

def load_symbols_from_ini(exchange: str, market_type: str):
    exchange = str(exchange or "").strip().lower()
    market_type = str(market_type or "").strip().lower()

    mapping_path = Path.cwd() / "data" / "coindata" / exchange / "mapping.json"
    if not mapping_path.exists():
        return []

    try:
        mapping = json.loads(mapping_path.read_text(encoding="utf-8"))
    except Exception:
        return []

    symbols = []
    for row in mapping if isinstance(mapping, list) else []:
        symbol = str(row.get("symbol") or "").strip().upper()
        if not symbol:
            continue
        if market_type == "swap":
            if bool(row.get("swap", False)) and bool(row.get("active", True)) and bool(row.get("linear", True)):
                symbols.append(symbol)
        elif market_type == "cpt":
            if bool(row.get("swap", False)) and bool(row.get("copy_trading", False)) and bool(row.get("active", True)):
                symbols.append(symbol)

    return sorted(set(symbols))


def list_remote_git_branches(remote_url: str, timeout_sec: int = 20) -> list[str]:
    """Return branch names from a remote URL (e.g. https://github.com/<user>/passivbot.git).

    Uses `git ls-remote --heads` and parses refs/heads/*.
    """
    remote_url = (remote_url or "").strip()
    if not remote_url:
        return []

    try:
        res = subprocess.run(
            ["git", "ls-remote", "--heads", remote_url],
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except subprocess.TimeoutExpired as e:
        raise RuntimeError(f"Timeout fetching remote branches ({timeout_sec}s).") from e
    except Exception as e:
        raise RuntimeError("Failed to run git to fetch remote branches.") from e

    if res.returncode != 0:
        msg = (res.stderr or "").strip() or "git ls-remote failed"
        raise RuntimeError(msg)

    branches: list[str] = []
    for line in (res.stdout or "").splitlines():
        parts = line.split()
        if len(parts) < 2:
            continue
        ref = parts[1]
        if ref.startswith("refs/heads/"):
            branches.append(ref[len("refs/heads/"):])

    return sorted(set(branches))


def list_remote_git_branch_heads(remote_url: str, timeout_sec: int = 30) -> list[dict[str, int | str]]:
    """Read every remote branch head and its commit time without fetching trees or blobs."""
    remote_url = (remote_url or "").strip()
    if not remote_url:
        return []

    try:
        with tempfile.TemporaryDirectory(prefix="pbgui-branch-heads-") as temp_dir:
            init = subprocess.run(
                ["git", "init", "--bare", "--quiet", temp_dir],
                capture_output=True, text=True, timeout=10, check=False,
            )
            if init.returncode != 0:
                raise RuntimeError("Could not initialize the temporary branch index.")
            env = dict(os.environ, GIT_TERMINAL_PROMPT="0")
            fetch = subprocess.run(
                ["git", f"--git-dir={temp_dir}", "-c", "protocol.version=2", "fetch",
                 "--quiet", "--no-tags", "--depth=1", "--filter=tree:0", remote_url,
                 "+refs/heads/*:refs/remotes/pbgui/*"],
                capture_output=True, text=True, timeout=timeout_sec, check=False, env=env,
            )
            if fetch.returncode != 0:
                raise RuntimeError("Could not fetch remote branch heads.")
            refs = subprocess.run(
                ["git", f"--git-dir={temp_dir}", "for-each-ref",
                 "--format=%(refname:strip=3)\t%(committerdate:unix)", "refs/remotes/pbgui"],
                capture_output=True, text=True, timeout=10, check=False,
            )
            if refs.returncode != 0:
                raise RuntimeError("Could not read remote branch dates.")
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("Timed out loading remote branch dates.") from exc
    except OSError as exc:
        raise RuntimeError("Could not run Git to load remote branch dates.") from exc

    rows: list[dict[str, int | str]] = []
    for line in refs.stdout.splitlines():
        name, separator, timestamp = line.partition("\t")
        if not separator or not name:
            continue
        try:
            updated_at = int(timestamp)
        except ValueError:
            continue
        rows.append({"name": name, "updated_at": updated_at})
    return rows


def list_remote_git_branch_commits(remote_url: str, branch_name: str, limit: int = 50, timeout_sec: int = 30) -> list[dict]:
    """Return commit history for a branch from a remote URL.

    This fetches the target branch into a temporary bare repository so git has
    access to the required objects before reading the commit log.
    """
    remote_url = (remote_url or "").strip()
    branch_name = (branch_name or "").strip()
    if not remote_url or not branch_name:
        return []

    try:
        with tempfile.TemporaryDirectory(prefix="pbgui-remote-log-") as temp_dir:
            init_result = subprocess.run(
                ["git", "init", "--bare", temp_dir],
                capture_output=True,
                text=True,
                timeout=timeout_sec,
                check=False,
            )
            if init_result.returncode != 0:
                msg = (init_result.stderr or "").strip() or "git init --bare failed"
                raise RuntimeError(msg)

            fetch_result = subprocess.run(
                [
                    "git",
                    f"--git-dir={temp_dir}",
                    "fetch",
                    "--depth",
                    str(max(int(limit), 1)),
                    remote_url,
                    f"refs/heads/{branch_name}:refs/heads/{branch_name}",
                ],
                capture_output=True,
                text=True,
                timeout=timeout_sec,
                check=False,
            )
            if fetch_result.returncode != 0:
                msg = (fetch_result.stderr or "").strip() or "git fetch failed"
                raise RuntimeError(msg)

            log_result = subprocess.run(
                [
                    "git",
                    f"--git-dir={temp_dir}",
                    "log",
                    f"refs/heads/{branch_name}",
                    "-n",
                    str(max(int(limit), 1)),
                    "--pretty=format:%h|%H|%an|%ar|%at|%B%x00",
                ],
                capture_output=True,
                text=True,
                timeout=timeout_sec,
                check=False,
            )
    except subprocess.TimeoutExpired as e:
        raise RuntimeError(f"Timeout fetching remote commit history ({timeout_sec}s).") from e
    except RuntimeError:
        raise
    except Exception as e:
        raise RuntimeError("Failed to run git to fetch remote commit history.") from e

    if log_result.returncode != 0:
        msg = (log_result.stderr or "").strip() or "git log failed"
        raise RuntimeError(msg)

    commits: list[dict] = []
    for block in (log_result.stdout or "").split("\x00"):
        row = block.strip()
        if not row:
            continue
        parts = row.split("|", 5)
        if len(parts) != 6:
            continue
        short_hash, full_hash, author, relative_date, timestamp_raw, message = parts
        commits.append(
            {
                "short": short_hash.strip(),
                "full": full_hash.strip(),
                "author": author.strip(),
                "date": relative_date.strip(),
                "timestamp": int(timestamp_raw.strip()) if str(timestamp_raw).strip().isdigit() else 0,
                "message": message.strip(),
            }
        )
    return commits


def list_git_remotes(repo_dir: str, timeout_sec: int = 10) -> list[str]:
    """List git remote names for a local repo directory."""
    repo_dir = (repo_dir or "").strip()
    if not repo_dir:
        return []
    try:
        res = subprocess.run(
            ["git", "-C", repo_dir, "remote"],
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except Exception:
        return []
    if res.returncode != 0:
        return []
    remotes = [ln.strip() for ln in (res.stdout or "").splitlines() if ln.strip()]
    return sorted(set(remotes))


def get_git_remote_url(repo_dir: str, remote_name: str, timeout_sec: int = 10) -> str:
    """Get remote URL from a local repo directory. Returns empty string on failure."""
    repo_dir = (repo_dir or "").strip()
    remote_name = (remote_name or "").strip()
    if not repo_dir or not remote_name:
        return ""
    try:
        res = subprocess.run(
            ["git", "-C", repo_dir, "remote", "get-url", remote_name],
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except Exception:
        return ""
    if res.returncode != 0:
        return ""
    return (res.stdout or "").strip()


def get_git_branch_remote(repo_dir: str, branch_name: str, timeout_sec: int = 10) -> str:
    """Get the configured tracking remote name for a local branch."""
    repo_dir = (repo_dir or "").strip()
    branch_name = (branch_name or "").strip()
    if not repo_dir or not branch_name:
        return ""
    try:
        res = subprocess.run(
            ["git", "-C", repo_dir, "config", "--get", f"branch.{branch_name}.remote"],
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except Exception:
        return ""
    if res.returncode != 0:
        return ""
    return (res.stdout or "").strip()


def get_git_branch_remotes(repo_dir: str, branch_names: list[str], timeout_sec: int = 10) -> dict[str, str]:
    """Get configured tracking remote names for a set of local branches with one git call."""
    repo_dir = (repo_dir or "").strip()
    wanted = {str(name or "").strip() for name in branch_names or []} - {""}
    if not repo_dir or not wanted:
        return {}
    try:
        res = subprocess.run(
            ["git", "-C", repo_dir, "config", "--get-regexp", r"^branch\..*\.remote$"],
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except Exception:
        return {}
    # Exit code 1 means no branch has a tracking remote configured.
    if res.returncode != 0:
        return {}
    remotes: dict[str, str] = {}
    for line in (res.stdout or "").splitlines():
        key, _, remote_name = line.partition(" ")
        branch = key[len("branch."):-len(".remote")] if key.startswith("branch.") and key.endswith(".remote") else ""
        remote_name = remote_name.strip()
        if branch in wanted and remote_name:
            remotes[branch] = remote_name
    return remotes


def pb7_suite_preflight_errors(config: dict) -> list[str]:
    """Return preflight errors for PB7 suite configs.

    PB7 behavior note:
    - Active HSL requires a strictly positive red threshold. Optimizer bounds
      that include zero can generate invalid candidates and abort the run.
    - If `backtest.suite.enabled` is true and `include_base_scenario` is false,
      PB7 builds the master coin universe ONLY from scenario `coins` and
      `coin_sources`. In that mode, `live.approved_coins` is effectively ignored
      for coin selection.

    This helper performs no I/O and validates conservatively.
    """

    errors: list[str] = []
    if not isinstance(config, dict):
        return ["Invalid config: expected a JSON object."]

    backtest = config.get("backtest")
    if not isinstance(backtest, dict):
        return ["Invalid config: missing or invalid 'backtest' section."]

    bot = config.get("bot") or {}
    optimize = config.get("optimize") or {}
    bounds = optimize.get("bounds") if isinstance(optimize, dict) else {}
    fixed_params = (
        set(optimize.get("fixed_params") or []) if isinstance(optimize, dict) else set()
    )
    runtime_overrides = (
        optimize.get("fixed_runtime_overrides") if isinstance(optimize, dict) else {}
    )
    if not isinstance(bounds, dict):
        bounds = {}
    if not isinstance(runtime_overrides, dict):
        runtime_overrides = {}

    for side in ("long", "short"):
        side_cfg = bot.get(side) if isinstance(bot, dict) else {}
        if not isinstance(side_cfg, dict):
            continue
        enabled = bool(
            runtime_overrides.get(f"bot.{side}.hsl_enabled", side_cfg.get("hsl_enabled"))
        )
        if not enabled:
            continue

        red_threshold = side_cfg.get("hsl_red_threshold")
        try:
            red_threshold_value = float(red_threshold)
        except (TypeError, ValueError):
            errors.append(f"{side.capitalize()} HSL red threshold must be numeric when HSL is enabled.")
            continue
        if red_threshold_value <= 0.0:
            errors.append(f"{side.capitalize()} HSL red threshold must be > 0.0 when HSL is enabled.")

        bound_key = f"{side}_hsl_red_threshold"
        if bound_key in fixed_params or bound_key not in bounds:
            continue
        raw_bound = bounds.get(bound_key)
        try:
            if isinstance(raw_bound, (list, tuple)):
                if not raw_bound:
                    continue
                low = float(raw_bound[0])
                high = float(raw_bound[1]) if len(raw_bound) > 1 else low
            else:
                low = high = float(raw_bound)
        except (TypeError, ValueError):
            errors.append(f"optimize.bounds.{bound_key} must be numeric when {side} HSL is enabled.")
            continue
        if min(low, high) <= 0.0:
            errors.append(
                f"optimize.bounds.{bound_key} lower bound must be > 0.0 when {side} HSL is enabled."
            )

    suite = backtest.get("suite") or {}
    if not isinstance(suite, dict) or not suite.get("enabled"):
        return errors

    scenarios = suite.get("scenarios") or []
    if not isinstance(scenarios, list) or not scenarios:
        errors.append("Suite is enabled but has no scenarios.")
        return errors

    include_base = bool(suite.get("include_base_scenario", False))
    if include_base:
        return errors

    def _has_any_coins(value) -> bool:
        if isinstance(value, dict):
            return any(_has_any_coins(v) for v in value.values())
        if isinstance(value, (list, tuple, set)):
            return any(str(x).strip() for x in value if x is not None)
        if isinstance(value, str):
            return bool(value.strip())
        return False

    live_section = config.get("live") or {}
    has_base_approved = _has_any_coins(live_section.get("approved_coins"))

    base_coin_sources = backtest.get("coin_sources") or {}
    has_base_coin_sources = isinstance(base_coin_sources, dict) and any(
        v is not None and str(v).strip() for v in base_coin_sources.values()
    )

    has_any_scenario_coins = False
    has_any_scenario_coin_sources = False
    for scenario in scenarios:
        if not isinstance(scenario, dict):
            continue
        coins = scenario.get("coins")
        if isinstance(coins, (list, tuple, set)):
            if any(str(x).strip() for x in coins if x is not None):
                has_any_scenario_coins = True
        elif isinstance(coins, str) and coins.strip():
            has_any_scenario_coins = True

        coin_sources = scenario.get("coin_sources")
        if isinstance(coin_sources, dict) and any(
            v is not None and str(v).strip() for v in coin_sources.values()
        ):
            has_any_scenario_coin_sources = True

    if not (
        has_base_coin_sources
        or has_any_scenario_coins
        or has_any_scenario_coin_sources
        or has_base_approved
    ):
        errors.append(
            "Suite is enabled with include_base_scenario=false, but no coins are defined in any scenario "
            "(and no coin_sources are set). PB7 will build an empty master coin list and fail with "
            "'No coin data found on any exchange for the requested date range.'\n"
            "Fix: enable include_base_scenario, OR set scenario coins, OR set coin_sources."
        )

    return errors
