"""FastAPI backend for isolated Passivbot V8 backtest management."""

from __future__ import annotations

import asyncio
import copy
import csv
import datetime
import gzip
import hashlib
import json
import math
import multiprocessing
import os
import re
import platform
import secrets
import signal
import shutil
import socket
import stat
import subprocess
import threading
import time
import traceback
import uuid
from collections import OrderedDict
from concurrent.futures import Future
from contextlib import contextmanager, nullcontext
from pathlib import Path
from shutil import rmtree, which
from typing import Optional

import psutil
from backend.services.linux_process_identity import (capture_identity_fields, identity_fields, process_record_matches, ProcessIdentityUncertain)
from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse

from api.archive_helpers import _read_json_object_nofollow, atomic_write_json, config_version_info
from backend.services.queue_scan_index import QueueScanIndex, queue_row_is_dynamic
from api.auth import SessionToken, authenticate_websocket, require_auth
from api.page_templates import render_page_urls, script_json
from api.backtest_price import build_market_price_payload
from api.backtest_queue_batches import BacktestQueueBatches
from api.v8_instances import store_v8_editor_draft
from api.pb8_ohlcv_tools import (
    PB8OhlcvUnavailableError,
    build_pb8_ohlcv_preflight,
    get_pb8_ohlcv_preload_job,
    start_pb8_ohlcv_preload_job,
    stop_pb8_ohlcv_preload_job,
)
from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log, rotate_managed_log_before_open
from backend.core.master_update_lock import MasterUpdateBusyError, acquire_master_runtime_lock
from backend.backtest.backtest_autostart import BacktestQueueWorker, claim_backtest_slot, publish_backtest_process, release_backtest_slot
from backend.backtest.backtest_result_index import attach_result_resources, invalidate_result as invalidate_result_index, load_indexed_results, _SUMMARY_SCHEMA_VERSION
from backend.backtest.backtest_result_discovery import ResultDiscoveryUnavailable, ResultDiscoveryWorker, discover_result_paths
from backend.optimize.ParetoDataLoader import _flatten_bot_params
from backend.optimize.pareto_preset_generator import (
    OPTIMIZE_PRESET_DIRECTIONS,
    _flatten_dotted_bounds,
    build_optimize_preset,
)
from api.v8_migration_context import (
    apply_legacy_churn_gate,
    extract_legacy_churn_gate,
    postprocess_v7_migration,
)
from backend.pb8.pb8_config import (
    PB8ConfigurationError,
    cache_prepared_pb8_config,
    get_pb8_result_metrics,
    get_pb8_coin_override_metadata,
    get_pb8_exchange_metadata,
    get_pb8_optimize_metadata,
    get_pb8_template_config,
    load_pb8_config,
    load_pb8_editor_config,
    preview_pb8_hsl_migration,
    migrate_pb7_config,
    prepare_pb8_config,
    validate_pb8_override_bundle,
    validate_pb8_optimizer_overrides,
    save_prepared_pb8_config,
)
from backend.core.pbgui_purefunc import (
    PBGDIR,
    PBGUI_SERIAL,
    PBGUI_VERSION,
    load_ini_section,
    pb7dir,
    pb8dir,
    pb8_runtime_status,
    save_ini_section,
)
from backend.core.secure_files import atomic_write_private_text

SERVICE = "BacktestV8"
router = APIRouter()
_result_path_snapshots = OrderedDict()
_result_path_snapshot_lock = threading.Lock()
_result_discovery_worker = None
_result_discovery_closing = False


def _result_page_paths(name, snapshot, session):
    """Keep one bounded, owner-bound discovery snapshot for a browser's page sequence."""
    if snapshot and snapshot != 'new' and not re.fullmatch(r'[0-9a-f]{32}', snapshot):
        raise HTTPException(422, 'Invalid result page snapshot')
    identity = (str(getattr(session, 'user_id', '')), str(_results_root().resolve()), name or '')
    now = time.monotonic()
    with _result_path_snapshot_lock:
        for key, entry in list(_result_path_snapshots.items()):
            if entry['expires'] <= now:
                _result_path_snapshots.pop(key)
        if snapshot and snapshot != 'new':
            cached = _result_path_snapshots.get(snapshot)
            if cached is None or cached['identity'] != identity:
                raise HTTPException(409, 'Result pages expired; reload the current result list.')
            cached['expires'] = now + 60
            _result_path_snapshots.move_to_end(snapshot)
            return cached['paths'], snapshot
    paths = _result_analysis_paths(name)
    if snapshot != 'new' or len(paths) > 40000:
        return paths, None
    token = uuid.uuid4().hex
    with _result_path_snapshot_lock:
        while _result_path_snapshots and (len(_result_path_snapshots) >= 8
                or sum(len(entry['paths']) for entry in _result_path_snapshots.values()) + len(paths) > 40000):
            _result_path_snapshots.popitem(last=False)
        created = time.monotonic()
        _result_path_snapshots[token] = {'identity': identity, 'paths': tuple(paths),
            'created': created, 'expires': created + 60}
    return paths, token


@router.post("/ohlcv-start-dates")
def start_ohlcv_start_date_lookup(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Use the same bounded inception lookup as the PB8 Optimize editor."""
    from api.optimize_v8 import start_ohlcv_start_date_lookup as shared
    return shared(body, session=session)


@router.get("/ohlcv-start-dates/{job_id}")
def get_ohlcv_start_date_lookup(job_id: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Read the shared editor lookup's progress and result."""
    from api.optimize_v8 import get_ohlcv_start_date_lookup as shared
    return shared(job_id, session=session)


@router.delete("/ohlcv-start-dates/{job_id}")
def stop_ohlcv_start_date_lookup(job_id: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Stop a lookup through the existing shared lifecycle."""
    from api.optimize_v8 import stop_ohlcv_start_date_lookup as shared
    return shared(job_id, session=session)


@router.get("/scenario-templates")
def get_scenario_templates(session: SessionToken = Depends(require_auth)) -> dict:
    """Expose the shared PB8 scenario catalog in the backtest namespace."""
    from api.optimize_v8 import get_scenario_templates as shared
    return shared(session=session)


@router.post("/scenario-templates/preview")
def preview_scenario_template(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Validate backtest windows with the same service as Optimize."""
    from api.optimize_v8 import preview_scenario_template as shared
    return shared(body, session=session)


@router.get("/scenario-templates/sources")
def scenario_chart_sources(exchange: str, session: SessionToken = Depends(require_auth)) -> dict:
    """List local scenario chart sources for the backtest editor."""
    from api.optimize_v8 import scenario_chart_sources as shared
    return shared(exchange, session=session)


@router.get("/scenario-templates/chart")
def scenario_chart_data(exchange: str, dataset: str, coin: str, start: str, end: str,
                        session: SessionToken = Depends(require_auth)) -> dict:
    """Read bounded local candles through the shared scenario chart service."""
    from api.optimize_v8 import scenario_chart_data as shared
    return shared(exchange, dataset, coin, start, end, session=session)

_QUEUE_SETTINGS_SECTION = "backtest_v7"
_MATERIALIZED_LOCK_FILENAME = ".materialized.lock.json"
_MATERIALIZED_OP_LOCK_DIRNAME = ".materialized.op.lock"
_MATERIALIZED_OP_LOCK_FILENAME = "lock.json"
_opt_draft_store: dict[str, tuple[float, dict]] = {}
_queue_draft_store: dict[str, tuple[float, list[dict]]] = {}
_DRAFT_TTL_SECONDS = 600
_MAX_DRAFTS = 100
_DRAFT_LOCK = threading.RLock()
_QUEUE_STARTING_GRACE_SECONDS = 5.0


def _clean_drafts(*, reserve_slot: bool = False) -> None:
    """Expire old cross-page handoffs and bound their in-memory footprint."""
    with _DRAFT_LOCK:
        now = time.time()
        for store in (_opt_draft_store, _queue_draft_store):
            expired = [key for key, (created_at, _) in store.items() if now - created_at > _DRAFT_TTL_SECONDS]
            for key in expired:
                store.pop(key, None)
            excess = len(store) - _MAX_DRAFTS + (1 if reserve_slot else 0)
            if excess > 0:
                oldest = sorted(store.items(), key=lambda item: item[1][0])[:excess]
                for key, _entry in oldest:
                    store.pop(key, None)


def _configuration_error(operation: str, exc: Exception, status_code: int = 422) -> HTTPException:
    """Log a PB8 config failure before returning a browser-safe HTTP error."""
    _log(SERVICE, f"{operation} failed: {exc}", level="WARNING")
    return HTTPException(status_code=int(getattr(exc, "status_code", status_code)), detail=str(exc))


def _data_dir() -> Path:
    return Path(PBGDIR) / "data"


def _configs_dir() -> Path:
    return _data_dir() / "bt_v8"


def _v7_configs_dir() -> Path:
    return _data_dir() / "bt_v7"


def _run_v7_dir() -> Path:
    return _data_dir() / "run_v7"


def _v7_results_dir() -> Path:
    return Path(pb7dir()) / "backtests" / "pbgui"


def _queue_dir() -> Path:
    return _data_dir() / "bt_v8_queue"


def _log_dir() -> Path:
    return _data_dir() / "logs" / "backtests_v8"


def _results_root() -> Path:
    return _backtests_root() / "pbgui"


def _backtests_root() -> Path:
    """Return the installed PB8 backtest root without broadening managed writes."""
    pb8_dir = str(pb8dir() or "")
    return Path(pb8_dir) / "backtests" if pb8_dir else _data_dir() / ".pb8-unavailable"


def _legacy_results_roots() -> list[Path]:
    """List direct regular PB8 result roots outside PBGui's managed namespace."""
    root = _backtests_root()
    if not root.is_dir() or root.is_symlink():
        return []
    resolved_root = root.resolve()
    roots = []
    for entry in sorted(root.iterdir()):
        if entry.name == "pbgui" or entry.is_symlink() or not entry.is_dir():
            continue
        try:
            resolved = entry.resolve()
            resolved.relative_to(resolved_root)
        except (OSError, ValueError):
            continue
        roots.append(resolved)
    return roots


def _legacy_result_analysis_paths() -> list[Path]:
    """Discover bounded valid PB8 legacy artifacts without following symlinks."""
    indexed = []
    scanned = 0
    for source_root in _legacy_results_roots():
        for current, directories, filenames in os.walk(source_root, followlinks=False):
            current_path = Path(current)
            directories[:] = [
                name
                for name in directories
                if not (current_path / name).is_symlink()
            ]
            scanned += 1
            if scanned > 10_000:
                break
            if "analysis.json" not in filenames:
                continue
            analysis_path = current_path / "analysis.json"
            if analysis_path.is_symlink() or not analysis_path.is_file():
                continue
            config = _result_config(current_path)
            try:
                if not config or config_version_info(config)["backtest_version"] != "v8":
                    continue
                resolved = analysis_path.resolve()
                resolved.relative_to(source_root)
                indexed.append((resolved.stat().st_mtime, str(resolved), resolved))
            except (KeyError, OSError, TypeError, ValueError):
                continue
        if scanned > 10_000:
            break
    indexed.sort(reverse=True)
    return [item[2] for item in indexed[:5000]]


def _validate_name(name: str) -> str:
    """Reject names that can escape a managed root."""
    value = str(name or "").strip()
    if not value or value.startswith(".") or value in {".", ".."} or any(char in value for char in ("/", "\\", "\x00")):
        raise HTTPException(status_code=400, detail="Invalid name")
    if any(ord(char) < 32 for char in value):
        raise HTTPException(status_code=400, detail="Invalid name")
    if len(value.encode("utf-8")) > 128:
        raise HTTPException(status_code=400, detail="Name is too long")
    return value


def _managed_base_dir(name: str) -> str:
    return f"backtests/pbgui/{name}"


def _normalize_suite_coin_lists(config: dict) -> bool:
    """Align a disabled suite side without changing the active trading universe."""
    if not config.get("backtest", {}).get("suite_enabled"):
        return False
    live = config.get("live", {})
    bot = config.get("bot", {})

    def disabled(side: str) -> bool:
        """Require an explicit zero position count or exposure limit."""
        values = bot.get(side, {})
        risk = values.get("risk", values)
        for key in ("n_positions", "total_wallet_exposure_limit"):
            try:
                if key in risk and float(risk[key]) == 0:
                    return True
            except (TypeError, ValueError):
                continue
        return False

    disabled_sides = [side for side in ("long", "short") if disabled(side)]
    changed = False
    for field in ("approved_coins", "ignored_coins"):
        lists = live.get(field)
        if not isinstance(lists, dict):
            continue
        long = lists.get("long", [])
        short = lists.get("short", [])
        if long == short or (isinstance(long, list) and isinstance(short, list) and sorted(long) == sorted(short)):
            continue
        if len(disabled_sides) != 1:
            raise HTTPException(status_code=422, detail=(
                f"PB8 scenario backtests require identical live.{field}.long and live.{field}.short lists. "
                "Automatic alignment is only possible when exactly one trading side is disabled."
            ))
        target = disabled_sides[0]
        source = "short" if target == "long" else "long"
        lists[target] = copy.deepcopy(lists.get(source, []))
        changed = True
    return changed


def _normalize_config(config: dict, name: str) -> dict:
    candidate = copy.deepcopy(config)
    backtest = candidate.setdefault("backtest", {})
    if not isinstance(backtest, dict):
        raise HTTPException(status_code=422, detail="backtest must be an object")
    backtest["base_dir"] = _managed_base_dir(name)
    exchanges = backtest.get("exchanges")
    scenarios = backtest.get("scenarios")
    if backtest.get("suite_enabled") and isinstance(exchanges, list) and isinstance(scenarios, list):
        canonical_exchanges = {
            exchange.strip().lower(): exchange.strip()
            for exchange in exchanges
            if isinstance(exchange, str) and exchange.strip()
        }
        filtered_scenarios = []
        for scenario in scenarios:
            if not isinstance(scenario, dict):
                filtered_scenarios.append(copy.deepcopy(scenario))
                continue
            scenario_exchanges = scenario.get("exchanges")
            if not isinstance(scenario_exchanges, list) or not scenario_exchanges:
                filtered_scenarios.append(copy.deepcopy(scenario))
                continue
            retained = []
            for exchange in scenario_exchanges:
                if not isinstance(exchange, str) or not exchange.strip():
                    retained.append(copy.deepcopy(exchange))
                    continue
                key = exchange.strip().lower()
                if key in canonical_exchanges and canonical_exchanges[key] not in retained:
                    retained.append(canonical_exchanges[key])
            if not retained:
                continue
            normalized_scenario = copy.deepcopy(scenario)
            normalized_scenario["exchanges"] = retained
            filtered_scenarios.append(normalized_scenario)
        backtest["scenarios"] = filtered_scenarios
    _normalize_suite_coin_lists(candidate)
    return candidate


def _v7_migration_source(body: dict) -> tuple[Path, Path, str]:
    """Resolve one supported V7 source without accepting arbitrary filesystem paths."""
    source_type = str(body.get("source_type") or "backtest_config")
    source_name = _validate_name(str(body.get("source_name") or ""))
    if source_type == "backtest_config":
        root = _v7_configs_dir()
        source = root / source_name / "backtest.json"
    elif source_type == "run_config":
        root = _run_v7_dir()
        source = root / source_name / "config.json"
    elif source_type == "backtest_result":
        root = _v7_results_dir()
        raw_path = str(body.get("source_path") or "").strip()
        if not raw_path:
            raise HTTPException(status_code=400, detail="source_path is required for a backtest result")
        try:
            result_dir = _safe_path(Path(raw_path), root)
            source = _safe_path(result_dir / "config.json", root)
            analysis = _safe_path(result_dir / "analysis.json", root)
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail="Invalid V7 result path") from exc
        if not analysis.is_file() or analysis.is_symlink():
            raise HTTPException(status_code=400, detail="Path is not a V7 backtest result")
    else:
        raise HTTPException(status_code=422, detail="Unsupported V7 migration source type")
    try:
        source = _safe_path(source, root)
    except RuntimeError as exc:
        raise HTTPException(status_code=400, detail="Invalid V7 migration source") from exc
    if not source.is_file() or source.is_symlink():
        raise HTTPException(status_code=404, detail=f"V7 source config '{source_name}' not found")
    return source, root, source_type


def _sanitize_v7_migration_payload(config: dict, source_type: str = "") -> tuple[dict, list[str]]:
    """Remove PBGui-only metadata that is not part of Passivbot's V7 strategy."""
    candidate = copy.deepcopy(config)
    removed = []
    if "pbgui" in candidate:
        candidate.pop("pbgui", None)
        removed.append("pbgui")
    live = candidate.get("live")
    if isinstance(live, dict) and "base_config_path" in live:
        live.pop("base_config_path", None)
        removed.append("live.base_config_path")
    if source_type == "run_config":
        if isinstance(live, dict):
            if "empty_means_all_approved" in live:
                live.pop("empty_means_all_approved", None)
                removed.append("live.empty_means_all_approved (retired)")
        bot = candidate.get("bot")
        if isinstance(bot, dict):
            for side in ("long", "short"):
                side_config = bot.get(side)
                if not isinstance(side_config, dict) or "filter_volatility_drop_pct" not in side_config:
                    continue
                legacy_filter = side_config.get("filter_volatility_drop_pct")
                if legacy_filter is None or legacy_filter is False or (
                    isinstance(legacy_filter, (int, float))
                    and not isinstance(legacy_filter, bool)
                    and legacy_filter == 0
                ):
                    side_config.pop("filter_volatility_drop_pct", None)
                    removed.append(f"bot.{side}.filter_volatility_drop_pct (retired and disabled)")
    elif source_type in {"backtest_config", "backtest_result"} and isinstance(live, dict):
        if "initial_entry_exec_max_market_dist_pct" in live:
            live.pop("initial_entry_exec_max_market_dist_pct", None)
            removed.append("live.initial_entry_exec_max_market_dist_pct (live-only; omitted for backtest)")
        if "price_distance_threshold" in live:
            live.pop("price_distance_threshold", None)
            removed.append("live.price_distance_threshold (live-only; omitted for backtest)")
        if "empty_means_all_approved" in live:
            live.pop("empty_means_all_approved", None)
            removed.append("live.empty_means_all_approved (live-only; omitted for backtest)")
    backtest = candidate.get("backtest")
    if isinstance(backtest, dict):
        if "aggregate" in backtest and "reducer" not in backtest:
            backtest["reducer"] = backtest.pop("aggregate")
            removed.append("backtest.aggregate -> backtest.reducer")
        exchange = str(backtest.get("exchange") or "").strip().lower()
        exchanges = backtest.get("exchanges")
        normalized_exchanges = [str(item or "").strip().lower() for item in exchanges] if isinstance(exchanges, list) else []
        if exchange and exchange in normalized_exchanges:
            backtest.pop("exchange", None)
            removed.append("backtest.exchange (duplicate of backtest.exchanges)")
    return candidate, removed


def _migration_review_payload(report: dict, source: dict, source_type: str = "") -> tuple[dict, dict]:
    """Return compact browser-safe review metadata and original unresolved values."""
    def relevant(field: str) -> bool:
        if source_type == "run_config":
            return not field.startswith(("backtest.", "optimize."))
        if source_type in {"backtest_config", "backtest_result"}:
            return not field.startswith(("live.", "optimize."))
        return True

    pbgui_fields = [
        str(item or "").strip()
        for item in report.get("pbgui_post_migration_review_fields") or []
        if str(item or "").strip()
    ]
    fields = []
    for key in ("manual_review_fields", "dropped_unsupported_fields"):
        for item in report.get(key) or []:
            value = str(item or "").strip()
            if value and (relevant(value) or value in pbgui_fields) and value not in fields:
                fields.append(value)
    manual_review_fields = [
        item
        for item in report.get("manual_review_fields") or []
        if relevant(str(item or "").strip()) or str(item or "").strip() in pbgui_fields
    ]
    dropped_unsupported_fields = [
        item
        for item in report.get("dropped_unsupported_fields") or []
        if relevant(str(item or "").strip())
    ]
    compact = {
        "source_version": report.get("source_version"),
        "destination_strategy_kind": report.get("destination_strategy_kind"),
        "status": report.get("status"),
        "manual_review_required": bool(manual_review_fields or dropped_unsupported_fields),
        "manual_review_fields": manual_review_fields,
        "dropped_unsupported_fields": dropped_unsupported_fields,
        "inserted_v8_defaults": list(report.get("inserted_v8_defaults") or []),
        "warnings": list(report.get("warnings") or []),
        "behavior_change_warnings": list(report.get("behavior_change_warnings") or []),
        "canonical_validation": copy.deepcopy(report.get("canonical_validation") or {}),
        "pbgui_post_migration_adjustments": copy.deepcopy(
            report.get("pbgui_post_migration_adjustments") or []
        ),
        "pbgui_post_migration_review_fields": pbgui_fields,
        "pbgui_review_decisions": copy.deepcopy(report.get("pbgui_review_decisions") or []),
        "review_recommended": bool(report.get("review_recommended")),
    }
    values = {}
    for field in fields:
        if " " in field or " conflicts with " in field:
            continue
        current = source
        try:
            for part in field.split("."):
                current = current[part]
        except (KeyError, TypeError):
            continue
        values[field] = copy.deepcopy(current)
    return compact, values


def _successful_migration_report(report: dict, review_report: dict) -> dict:
    """Return one context-consistent report while retaining filtered official findings."""
    contextual = copy.deepcopy(report)
    official_findings = {
        "status": report.get("status"),
        "manual_review_fields": list(report.get("manual_review_fields") or []),
        "dropped_unsupported_fields": list(report.get("dropped_unsupported_fields") or []),
    }
    contextual["manual_review_fields"] = list(review_report.get("manual_review_fields") or [])
    contextual["dropped_unsupported_fields"] = list(review_report.get("dropped_unsupported_fields") or [])
    contextual["manual_review_required"] = False
    if (
        contextual["manual_review_fields"] != official_findings["manual_review_fields"]
        or contextual["dropped_unsupported_fields"] != official_findings["dropped_unsupported_fields"]
    ):
        contextual["official_review"] = official_findings
    if contextual.get("pbgui_post_migration_adjustments"):
        contextual["status"] = "ok_with_adjustments"
    elif contextual.get("status") in {"manual_review_required", "unsafe_manual_review_output_written"}:
        contextual["status"] = "ok"
    return contextual


def _migration_review_config(config: dict, values: dict) -> tuple[dict, dict]:
    """Mark canonical fields for review without inserting retired source parameters."""
    review_config = copy.deepcopy(config)
    param_status = {"long": {}, "short": {}}
    for field in values:
        parts = field.split(".")
        target = review_config
        for part in parts[:-1]:
            child = target.get(part)
            if not isinstance(child, dict):
                target = None
                break
            target = child
        if target is None or parts[-1] not in target:
            continue
        if len(parts) >= 3 and parts[0] == "bot" and parts[1] in param_status:
            param_status[parts[1]][parts[2]] = "review"
    return review_config, param_status


def _override_filenames(config: dict) -> set[str]:
    """Return validated local override filenames referenced by a config."""
    overrides = config.get("coin_overrides")
    if overrides is None:
        return set()
    if not isinstance(overrides, dict):
        raise HTTPException(status_code=422, detail="coin_overrides must be an object")
    filenames = set()
    for override in overrides.values():
        if not isinstance(override, dict) or not override.get("override_config_path"):
            continue
        raw = _validate_override_filename(str(override["override_config_path"]))
        filenames.add(raw)
    return filenames


def _validate_override_filename(filename: str) -> str:
    """Return a safe sparse-override filename within one config bundle."""
    value = str(filename or "").strip()
    if (
        not value.endswith(".json")
        or value.startswith(".")
        or Path(value).name != value
        or value in {"backtest.json", "migration_report.json", ".", ".."}
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise HTTPException(status_code=422, detail=f"Invalid override config path: {value}")
    return value


def _validate_override_payloads(config: dict, payloads: object) -> dict[str, dict]:
    """Validate dirty sparse files supplied with a config-bundle save."""
    if payloads is None:
        return {}
    if not isinstance(payloads, dict):
        raise HTTPException(status_code=422, detail="override_configs must be an object")
    referenced = _override_filenames(config)
    validated = {}
    for raw_filename, payload in payloads.items():
        filename = _validate_override_filename(str(raw_filename))
        if filename not in referenced:
            raise HTTPException(status_code=422, detail=f"Unreferenced override config: {filename}")
        if not isinstance(payload, dict):
            raise HTTPException(status_code=422, detail=f"Override config {filename} must be an object")
        try:
            json.dumps(payload, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=422, detail=f"Override config {filename} is not valid JSON") from exc
        validated[filename] = copy.deepcopy(payload)
    return validated


def _copy_override_files(config: dict, source_dir: Path, destination_dir: Path, source_root: Path) -> None:
    """Copy all referenced overrides between validated managed directories."""
    for filename in _override_filenames(config):
        source = _safe_path(source_dir / filename, source_root)
        destination = _safe_path(destination_dir / filename, destination_dir)
        if not source.is_file() or source.is_symlink():
            raise HTTPException(status_code=422, detail=f"Override config not found: {filename}")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)


def _require_override_files(config: dict, config_dir: Path) -> None:
    """Reject configs whose local override references are unavailable."""
    for filename in _override_filenames(config):
        path = _safe_path(config_dir / filename, config_dir)
        if not path.is_file() or path.is_symlink():
            raise HTTPException(status_code=422, detail=f"Override config not found: {filename}")


def _load_override_payloads(config: dict, config_dir: Path) -> dict[str, dict]:
    """Load the complete referenced sparse override set from one managed bundle."""
    payloads = {}
    for filename in _override_filenames(config):
        path = _safe_path(config_dir / filename, config_dir)
        if not path.is_file() or path.is_symlink():
            raise HTTPException(status_code=422, detail=f"Override config not found: {filename}")
        payload = _read_json(path)
        if not isinstance(payload, dict):
            raise HTTPException(status_code=422, detail=f"Override config {filename} must be an object")
        payloads[filename] = payload
    return payloads


def _publish_config_bundle(stage_dir: Path, target_dir: Path) -> None:
    """Publish a validated config directory and restore the previous bundle on failure."""
    backup_dir = target_dir.parent / f".{target_dir.name}.backup-{uuid.uuid4().hex}"
    target_existed = target_dir.exists()
    if target_existed:
        if not target_dir.is_dir() or target_dir.is_symlink():
            raise HTTPException(status_code=409, detail=f"Config target '{target_dir.name}' is not a safe directory")
        os.replace(target_dir, backup_dir)
    try:
        os.replace(stage_dir, target_dir)
    except Exception:
        if target_existed and backup_dir.exists() and not target_dir.exists():
            os.replace(backup_dir, target_dir)
        raise
    if backup_dir.exists():
        rmtree(backup_dir, ignore_errors=True)


def _save_config_bundle_locked(
    name: str,
    config: dict,
    override_payloads: object,
    *,
    create_only: bool,
    source_name: str | None,
    inherit_existing_overrides: bool,
    migration_report: dict | None = None,
) -> dict:
    """Stage, validate, and publish one complete PB8 config bundle under the config lock."""
    root = _configs_dir()
    root.mkdir(parents=True, exist_ok=True)
    target_dir = _safe_path(root / name, root)
    if create_only and target_dir.exists():
        raise HTTPException(status_code=409, detail=f"Config '{name}' already exists")

    source_dir: Path | None = target_dir if inherit_existing_overrides else None
    if source_name and source_name != name:
        source_name = _validate_name(source_name)
        source_dir = _safe_path(root / source_name, root)
        if not _config_file(source_name).is_file():
            raise HTTPException(status_code=404, detail=f"Source config '{source_name}' not found")

    normalized = _normalize_config(config, name)
    payloads = _validate_override_payloads(normalized, override_payloads)
    referenced = _override_filenames(normalized)
    stage_dir = _safe_path(root / f".{name}.stage-{uuid.uuid4().hex}", root)
    stage_dir.mkdir(mode=0o700)
    try:
        for filename in referenced:
            destination = _safe_path(stage_dir / filename, stage_dir)
            if filename in payloads:
                atomic_write_json(destination, payloads[filename])
                continue
            if source_dir is None:
                raise HTTPException(status_code=422, detail=f"Override config not supplied: {filename}")
            source = _safe_path(source_dir / filename, root)
            if not source.is_file() or source.is_symlink():
                raise HTTPException(status_code=422, detail=f"Override config not found: {filename}")
            shutil.copy2(source, destination)

        if migration_report is not None:
            atomic_write_json(stage_dir / "migration_report.json", migration_report)
        elif source_dir is not None:
            report = _safe_path(source_dir / "migration_report.json", root)
            if report.is_file() and not report.is_symlink():
                shutil.copy2(report, stage_dir / report.name)

        prepared = prepare_pb8_config(normalized, base_config_path=str(stage_dir / "backtest.json"))
        if _override_filenames(prepared) != referenced:
            raise HTTPException(status_code=422, detail="PB8 preparation changed override-file references")
        _require_override_files(prepared, stage_dir)
        atomic_write_json(stage_dir / "backtest.json", prepared)
        validate_pb8_override_bundle(stage_dir / "backtest.json")
        _publish_config_bundle(stage_dir, target_dir)
        cache_prepared_pb8_config(prepared, target_dir / "backtest.json")
        return prepared
    finally:
        if stage_dir.exists():
            rmtree(stage_dir, ignore_errors=True)


def _config_file(name: str) -> Path:
    return _safe_path(_configs_dir() / name / "backtest.json", _configs_dir())


def _queue_file(filename: str) -> Path:
    return _safe_path(_queue_dir() / f"{filename}.json", _queue_dir())


def _pid_file(filename: str) -> Path:
    return _safe_path(_queue_dir() / f"{filename}.pid", _queue_dir())


def _state_file(filename: str) -> Path:
    return _safe_path(_queue_dir() / "state" / f"{filename}.json", _queue_dir())


def _launch_ready_file(filename: str) -> Path:
    return _safe_path(_queue_dir() / "state" / f"{filename}.launch-ready", _queue_dir())


def _snapshot_file(filename: str) -> Path:
    return _safe_path(_queue_dir() / "configs" / filename / "backtest.json", _queue_dir())


def _safe_path(path: Path, root: Path) -> Path:
    """Keep managed paths below a non-symlink root and reject symlink components."""
    absolute_root = Path(os.path.abspath(root))
    absolute_path = Path(os.path.abspath(path))
    try:
        relative = absolute_path.relative_to(absolute_root)
    except ValueError as exc:
        raise RuntimeError(f"Managed path escaped root: {path}") from exc
    current = absolute_root
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise RuntimeError(f"Managed path contains a symlink: {current}")
    if absolute_root.is_symlink():
        raise RuntimeError(f"Managed root must not be a symlink: {absolute_root}")
    return absolute_path


def _queue_lock():
    return advisory_file_lock(_safe_path(_queue_dir() / ".write", _queue_dir()))


def _recover_config_transactions(root: Path) -> None:
    """Recover or remove PBGui-owned directory-swap artifacts after a process crash."""
    if not root.is_dir() or root.is_symlink():
        return
    backups: dict[str, list[Path]] = {}
    for entry in root.iterdir():
        if not entry.name.startswith("."):
            continue
        body = entry.name[1:]
        target_name, separator, token = body.rpartition(".backup-")
        if separator and target_name and len(token) == 32 and all(char in "0123456789abcdef" for char in token):
            if entry.is_symlink() or not entry.is_dir():
                raise RuntimeError(f"Unsafe PB8 config transaction backup: {entry}")
            backups.setdefault(target_name, []).append(entry)
            continue
        stage_name, separator, token = body.rpartition(".stage-")
        if separator and stage_name and len(token) == 32 and all(char in "0123456789abcdef" for char in token):
            if entry.is_symlink() or not entry.is_dir():
                raise RuntimeError(f"Unsafe PB8 config transaction stage: {entry}")
            rmtree(entry, ignore_errors=True)
    for target_name, candidates in backups.items():
        target = _safe_path(root / target_name, root)
        ordered = sorted(candidates, key=lambda path: path.stat().st_mtime_ns, reverse=True)
        if not target.exists():
            os.replace(ordered.pop(0), target)
            _log(SERVICE, f"Recovered interrupted PB8 config save for {target_name}", level="WARNING")
        for backup in ordered:
            rmtree(backup, ignore_errors=True)


@contextmanager
def _config_lock():
    root = _configs_dir()
    root.mkdir(parents=True, exist_ok=True)
    with advisory_file_lock(_safe_path(root / ".write", root)):
        _recover_config_transactions(root)
        yield


def _get_pbgui_market_data_path() -> str:
    """Return the server-managed market-data root used by PB8 launches."""
    from backend.market.market_data import get_market_data_root_dir

    return str(get_market_data_root_dir())


def _clear_cloud_dataset_paths(config: dict) -> bool:
    """Remove only PBGui container-local dataset paths before a local backtest."""
    import re
    backtest = config.get('backtest')
    if not isinstance(backtest, dict):
        return False
    changed = False
    for key, pattern in (
        ('hlcvs_data_dir', r'/work/pbgui/jobs/[0-9a-f]{32}/input/dataset/?'),
        ('ohlcv_source_dir', r'/work/pbgui/(?:jobs/[0-9a-f]{32}/)?input/ohlcv/?'),
    ):
        value = backtest.get(key)
        if isinstance(value, str) and re.fullmatch(pattern, value):
            backtest.pop(key)
            changed = True
    return changed


def _apply_pbgui_market_data_override(config: dict, enabled: bool) -> tuple[bool, str]:
    """Apply the shared market-data setting without clearing custom source paths."""
    target_path = _get_pbgui_market_data_path()
    backtest = config.get("backtest")
    if not isinstance(backtest, dict):
        if not enabled:
            return False, target_path
        backtest = {}
        config["backtest"] = backtest
    current_path = str(backtest.get("ohlcv_source_dir") or "").strip()
    current_normalized = current_path.rstrip("/\\")
    target_normalized = target_path.rstrip("/\\")
    if not enabled:
        if current_normalized != target_normalized:
            return False, target_path
        backtest.pop("ohlcv_source_dir", None)
        return True, target_path
    if current_normalized == target_normalized:
        return False, target_path
    backtest["ohlcv_source_dir"] = target_path
    return True, target_path


def _read_json(path: Path) -> dict:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Failed to read {path.name}: {exc}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"{path.name} must contain an object")
    return payload


def _result_effective_fee_overrides(result_dir: Path, result_root: Path) -> dict[str, float | None]:
    """Infer effective linear-market fees recorded by one V7 result."""
    try:
        result_dir = _safe_path(result_dir, result_root)
        fills_path = _safe_path(result_dir / "fills.csv", result_root)
        dataset_path = _safe_path(result_dir / "dataset.json", result_root)
        if not fills_path.is_file() or not dataset_path.is_file():
            return {}

        dataset = _read_json(dataset_path)
        settings_value = str(dataset.get("market_specific_settings_file") or "").strip()
        if not settings_value:
            return {}
        pb7_root = Path(pb7dir())
        settings_candidate = Path(settings_value)
        if not settings_candidate.is_absolute():
            settings_candidate = pb7_root / settings_candidate
        settings_path = _safe_path(settings_candidate, pb7_root)
        if not settings_path.is_file():
            return {}
        market_settings = _read_json(settings_path)

        states = {
            "maker": {"count": 0, "sum": 0.0, "min": math.inf, "max": -math.inf, "supported": True},
            "taker": {"count": 0, "sum": 0.0, "min": math.inf, "max": -math.inf, "supported": True},
        }
        with fills_path.open("r", encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                liquidity = str(row.get("liquidity") or "").strip().lower()
                if liquidity not in states:
                    continue
                coin = str(row.get("coin") or "").strip()
                settings = market_settings.get(coin)
                if not isinstance(settings, dict) or settings.get("linear") is not True:
                    states[liquidity]["supported"] = False
                    continue
                try:
                    c_mult = float(settings.get("c_mult", 1.0))
                    qty = float(row.get("qty") or 0.0)
                    price = float(row.get("price") or 0.0)
                    fee_paid = float(row.get("fee_paid") or 0.0)
                    notional = abs(qty * price * c_mult)
                    rate = -fee_paid / notional
                except (TypeError, ValueError, ZeroDivisionError):
                    states[liquidity]["supported"] = False
                    continue
                if notional <= 0.0 or not math.isfinite(rate) or abs(rate) > 0.05:
                    states[liquidity]["supported"] = False
                    continue
                state = states[liquidity]
                state["count"] += 1
                state["sum"] += rate
                state["min"] = min(state["min"], rate)
                state["max"] = max(state["max"], rate)

        overrides: dict[str, float | None] = {}
        for liquidity, state in states.items():
            if not state["supported"] or not state["count"]:
                continue
            mean_rate = state["sum"] / state["count"]
            tolerance = max(1e-10, abs(mean_rate) * 1e-6)
            overrides[liquidity] = (
                mean_rate if state["max"] - state["min"] <= tolerance else None
            )
        return overrides
    except (OSError, RuntimeError, csv.Error) as exc:
        _log(SERVICE, f"Could not infer effective V7 result fees: {exc}", level="WARNING")
        return {}


def _apply_result_effective_fees(config: dict, result_dir: Path, result_root: Path) -> list[dict]:
    """Correct normalized V7 result defaults with fees evidenced by its fills."""
    backtest = config.get("backtest")
    if not isinstance(backtest, dict):
        return []
    adjustments = []
    for liquidity, effective_value in _result_effective_fee_overrides(result_dir, result_root).items():
        field = f"{liquidity}_fee_override"
        previous_value = backtest.get(field)
        values_match = previous_value is None and effective_value is None
        if not values_match and previous_value is not None and effective_value is not None:
            try:
                values_match = math.isclose(float(previous_value), effective_value, rel_tol=1e-12, abs_tol=1e-12)
            except (TypeError, ValueError):
                values_match = False
        if values_match:
            continue
        backtest[field] = effective_value
        adjustments.append(
            {
                "field": f"backtest.{field}",
                "result_config_value": previous_value,
                "effective_value": effective_value,
                "evidence": "fills.csv",
            }
        )
    return adjustments


def _read_process_record(filename: str) -> Optional[dict]:
    try:
        record = json.loads(_pid_file(filename).read_text(encoding="utf-8"))
        if not isinstance(record, dict):
            return None
        pid = int(record.get("pid") or 0)
        create_time = float(record.get("create_time") or 0)
        if pid <= 0 or (create_time <= 0 and not identity_fields(record)):
            return None
        return {"pid": pid, "create_time": create_time, **identity_fields(record)}
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return None


def _systemd_user_manager_available() -> bool:
    """Return whether a transient user unit can isolate a persistent backtest."""
    if platform.system() != "Linux" or which("systemd-run") is None:
        return False
    runtime_dir = Path(os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}")
    return (runtime_dir / "systemd" / "private").exists()


def _launch_backtest_runner(filename: str, command: list[str], cwd: Path, log_path: Path, *,
                           environment: dict | None = None, unit_name: str | None = None,
                           on_unit_started=None) -> subprocess.Popen | None:
    """Share persistent launch mechanics, with optional isolated native ownership."""
    env = (environment if environment is not None else
           {**os.environ, "PATH": str(Path(command[0]).parent) + os.pathsep + os.environ.get("PATH", "")})
    if _systemd_user_manager_available():
        atomic_write_private_text(log_path, "")
        unit = unit_name or f"pbgui-pb8-backtest-{filename}-{time.time_ns()}"
        runtime_dir = os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"
        launch_command = (command if environment is None else
                          ['/usr/bin/env', '-i', *[f'{key}={value}' for key, value in env.items()], *command])
        if on_unit_started is not None:
            on_unit_started()
        result = subprocess.run(
            [
                str(which("systemd-run")), "--user", "--quiet", "--collect", f"--unit={unit}",
                "--property=Type=exec", "--property=UMask=0077", f"--property=WorkingDirectory={cwd}",
                f"--property=StandardOutput=append:{log_path}", f"--property=StandardError=append:{log_path}",
                f"--setenv=PATH={env['PATH']}", "--", *launch_command,
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
            env={**env, "XDG_RUNTIME_DIR": runtime_dir},
        )
        if result.returncode != 0:
            detail = ((result.stderr or "") + (result.stdout or "")).strip()
            raise RuntimeError(f"Could not start persistent backtest unit: {detail or result.returncode}")
        return None

    descriptor = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, 'O_NOFOLLOW', 0), 0o600)
    if hasattr(os, 'fchmod'):
        os.fchmod(descriptor, 0o600)
    log_file = os.fdopen(descriptor, "w", encoding="utf-8")
    try:
        kwargs = {
            "cwd": str(cwd),
            "stdout": log_file,
            "stderr": log_file,
            "env": env,
            "stdin": subprocess.DEVNULL,
            "close_fds": True,
        }
        if platform.system() == "Windows":
            kwargs["creationflags"] = subprocess.DETACHED_PROCESS | subprocess.CREATE_NO_WINDOW
        else:
            kwargs["start_new_session"] = True
        return subprocess.Popen(command, **kwargs)
    finally:
        log_file.close()


def _process_matches(filename: str, record: dict) -> bool:
    """Verify a PID belongs to this V8 queue item before process control."""
    try:
        process = psutil.Process(int(record["pid"]))
        command = process.cmdline()
        snapshot = str(_snapshot_file(filename).resolve())
        runner = str(Path(PBGDIR) / "backend/pb8/pb8_backtest_runner.py")
        return (runner in command or str(Path(PBGDIR) / "pb8_backtest_runner.py") in command) and "backtest" in command and snapshot in command and process_record_matches(record, process)
    except ProcessIdentityUncertain as exc:
        _log(SERVICE, 'Backtest ownership uncertain; retaining record', level='WARNING')
        raise HTTPException(409, 'Backtest process ownership cannot be verified safely; record retained') from exc
    except (psutil.AccessDenied, OSError) as exc:
        _log(SERVICE, 'Backtest process evidence unavailable; retaining record', level='WARNING')
        raise HTTPException(409, 'Backtest process ownership cannot be verified safely; record retained') from exc
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False


def _terminate_process(pid: int) -> None:
    """Terminate one newly created detached runner and its process group."""
    try:
        process = psutil.Process(pid)
    except psutil.NoSuchProcess:
        return
    if platform.system() == "Windows":
        children = process.children(recursive=True)
        for child in children:
            child.terminate()
        process.terminate()
        _gone, alive = psutil.wait_procs([process, *children], timeout=5)
        for member in alive:
            member.kill()
        return
    try:
        process_group = os.getpgid(pid)
        if process_group == os.getpgrp():
            raise RuntimeError("Refusing to terminate the API process group")
        os.killpg(process_group, signal.SIGTERM)
        try:
            process.wait(timeout=1)
        except psutil.TimeoutExpired:
            pass
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                os.killpg(process_group, 0)
            except ProcessLookupError:
                return
            time.sleep(0.05)
        os.killpg(process_group, signal.SIGKILL)
        try:
            process.wait(timeout=1)
        except (psutil.TimeoutExpired, psutil.NoSuchProcess):
            pass
    except (ProcessLookupError, psutil.NoSuchProcess):
        return


def _terminate_verified(filename: str) -> None:
    """Terminate a queue-owned runner only after PID and start-time verification."""
    record = _read_process_record(filename)
    if record is None:
        return
    pid = int(record["pid"])
    if not psutil.pid_exists(pid):
        _pid_file(filename).unlink(missing_ok=True)
        return
    if not _process_matches(filename, record):
        if _read_runner_state(filename) is not None:
            _pid_file(filename).unlink(missing_ok=True)
            return
        raise HTTPException(status_code=409, detail="Queue process ownership could not be verified")
    _terminate_process(pid)
    _pid_file(filename).unlink(missing_ok=True)


def _read_runner_state(filename: str) -> Optional[dict]:
    try:
        state = _read_json(_state_file(filename))
        return state if isinstance(state.get("returncode"), int) else None
    except (OSError, RuntimeError):
        return None


def _queue_status(data: dict) -> tuple[str, Optional[int]]:
    filename = _validate_name(str(data.get("filename") or ""))
    record = _read_process_record(filename)
    try:
        if record and _process_matches(filename, record):
            return "running", int(record["pid"])
    except HTTPException as exc:
        if exc.status_code != 409:
            raise
        return "running", int(record["pid"])
    override = str(data.get("status_override") or "")
    if override in {"stopped", "error"}:
        return override, int(record["pid"]) if record else None
    state = _read_runner_state(filename)
    if state is not None:
        return ("complete" if state["returncode"] == 0 else "error"), int(record["pid"]) if record else None
    if record and psutil.pid_exists(int(record["pid"])):
        return "unknown", int(record["pid"])
    if data.get("started_at") is not None:
        try:
            starting_age = time.time() - float(data["started_at"])
        except (TypeError, ValueError):
            starting_age = _QUEUE_STARTING_GRACE_SECONDS
        if 0 <= starting_age < _QUEUE_STARTING_GRACE_SECONDS:
            return "running", None
    return ("error" if data.get("started_at") is not None else "queued"), int(record["pid"]) if record else None


_queue_item_cache = OrderedDict()
_queue_item_cache_lock = threading.RLock()
_queue_item_cache_size = 0
_QUEUE_ITEM_CACHE_BYTES = 4 * 1024 * 1024
_QUEUE_ITEM_CACHE_TTL = 30


def _clear_queue_item_cache():
    """Release API-owned immutable queue summaries at shutdown."""
    global _queue_item_cache_size
    with _queue_item_cache_lock:
        _queue_item_cache.clear()
        _queue_item_cache_size = 0


def _queue_item_stamp(path):
    """Revalidate all status sources without following substituted symlinks."""
    state_dir = path.parent / 'state'
    if state_dir.is_symlink():
        raise RuntimeError('Managed queue state directory must not be a symlink')
    stamps = []
    for source in (path, path.with_suffix('.pid'), state_dir / path.name):
        try:
            identity = source.lstat()
        except FileNotFoundError:
            stamps.append(None)
            continue
        if not stat.S_ISREG(identity.st_mode):
            raise RuntimeError('Managed queue status source must be a regular file')
        stamps.append((identity.st_dev, identity.st_ino, identity.st_size, identity.st_mtime_ns, identity.st_ctime_ns))
    return tuple(stamps)


def _queue_item(path: Path) -> dict:
    global _queue_item_cache_size
    path = _safe_path(path, _queue_dir())
    stamp = _queue_item_stamp(path)
    with _queue_item_cache_lock:
        cached = _queue_item_cache.get(path)
        if cached and (cached[0] != stamp or cached[3] <= time.monotonic()):
            _queue_item_cache.pop(path)
            _queue_item_cache_size -= len(cached[1])
            cached = None
    if cached and (cached[2] is None or not psutil.pid_exists(cached[2])):
        with _queue_item_cache_lock:
            if _queue_item_cache.get(path) is cached:
                _queue_item_cache.move_to_end(path)
                _queue_item_cache[path] = (*cached[:3], time.monotonic() + _QUEUE_ITEM_CACHE_TTL)
        return json.loads(cached[1])
    data = _read_json(path)
    filename = str(data.get("filename") or path.stem)
    if filename != path.stem:
        raise RuntimeError("Persisted queue filename does not match its file")
    _validate_name(filename)
    _validate_name(str(data.get("name") or ""))
    status, pid = _queue_status({**data, "filename": filename})
    item = {
        "filename": filename,
        "loop_id": data.get("loop_id"),
        "name": str(data.get("name") or filename),
        "exchange": data.get("exchange") or [],
        "status": status,
        "pid": pid,
        "created": datetime.datetime.fromtimestamp(path.stat().st_mtime).isoformat(),
        "started_at": data.get("started_at"),
        "pb8_version": data.get("pb8_version") or "",
        "pb8_commit": data.get("pb8_commit") or "",
    }
    if status in {'complete', 'error', 'stopped'} and (pid is None or not psutil.pid_exists(pid)):
        content = json.dumps(item, separators=(',', ':'), allow_nan=False).encode()
        if len(content) <= _QUEUE_ITEM_CACHE_BYTES // 2 and _queue_item_stamp(path) == stamp:
            with _queue_item_cache_lock:
                old = _queue_item_cache.pop(path, None)
                if old:
                    _queue_item_cache_size -= len(old[1])
                while _queue_item_cache and (len(_queue_item_cache) >= 4096
                        or _queue_item_cache_size + len(content) > _QUEUE_ITEM_CACHE_BYTES):
                    _, removed = _queue_item_cache.popitem(last=False)
                    _queue_item_cache_size -= len(removed[1])
                _queue_item_cache[path] = (stamp, content, pid, time.monotonic() + _QUEUE_ITEM_CACHE_TTL)
                _queue_item_cache_size += len(content)
    return item


_queue_scans = {}
_queue_scans_lock = threading.Lock()
_MAX_QUEUE_SCANS = 8


_queue_index = QueueScanIndex(event_layout='pb8')


def _scan_queue(directory: Path, *, status_only=False, as_snapshot=False):
    """Revalidate changed files and live process evidence, preserving every queue row."""
    directory.mkdir(parents=True, exist_ok=True)
    _safe_path(directory, directory)
    def load(filename):
        """Retain the existing per-entry validation and failure reporting."""
        path = directory / (filename + '.json')
        try:
            return _queue_item(path)
        except Exception as exc:
            _log(SERVICE, f"Failed to load V8 queue item {path.name}: {exc}", level="WARNING")
            return None
    def stamp(filename):
        """Check every status source; malformed entries follow the existing loader error path."""
        try:
            return _queue_item_stamp(directory / (filename + '.json'))
        except (OSError, RuntimeError):
            return None
    return _queue_index.read(
        directory, lambda root: (p.stem for p in root.glob('*.json')),
        load, queue_row_is_dynamic, stamp,
        status_only=status_only,
        as_snapshot=as_snapshot,
    )


def _scan_queue_snapshot(directory: Path):
    """Validate once for overlapping display and scheduler reads without decoding both views."""
    return _scan_queue(directory, as_snapshot=True)


def _load_queue(*, status_only=False) -> list[dict]:
    """Coalesce only overlapping reads; every subsequent scan revalidates native state."""
    directory = _queue_dir()
    scan_key = directory
    identity = threading.get_ident()
    with _queue_scans_lock:
        active = _queue_scans.get(scan_key)
        if active is not None and active[0] != identity:
            pending, producer = active[1], False
        elif active is not None or len(_queue_scans) >= _MAX_QUEUE_SCANS:
            pending, producer = None, True
        else:
            pending, producer = Future(), True
            _queue_scans[scan_key] = (identity, pending)
    if pending is None:
        return _scan_queue_snapshot(directory).rows(status_only=status_only)
    if not producer:
        return pending.result().rows(status_only=status_only)
    try:
        snapshot = _scan_queue_snapshot(directory)
        pending.set_result(snapshot)
        return snapshot.rows(status_only=status_only)
    except BaseException as exc:
        if not pending.done():
            pending.set_exception(exc)
        _log(SERVICE, f'V8 queue scan failed: {type(exc).__name__}', level='ERROR')
        raise
    finally:
        with _queue_scans_lock:
            if _queue_scans.get(scan_key) == (identity, pending):
                _queue_scans.pop(scan_key, None)


def _load_queue_statuses() -> list[dict]:
    """Read compact independent rows with fresh process/file evidence."""
    return _load_queue(status_only=True)


def _runtime_commit(pb8_dir: Path) -> str:
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=pb8_dir,
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
        return proc.stdout.strip() if proc.returncode == 0 else ""
    except (OSError, subprocess.TimeoutExpired):
        return ""


def _cpu_limit(settings: dict) -> int:
    """Return a bounded CPU setting even when an old INI value is malformed."""
    try:
        configured = int(settings.get("cpu", "1"))
    except (TypeError, ValueError):
        configured = 1
    return max(1, min(configured, multiprocessing.cpu_count()))


def _bounded_setting(settings: dict, key: str, default: int, minimum: int, maximum: int) -> int:
    """Read one bounded integer setting without trusting persisted INI text."""
    try:
        value = int(settings.get(key, str(default)))
    except (TypeError, ValueError):
        value = default
    return max(minimum, min(value, maximum))


def _pb8_materialized_lock_state(lock_path: Path) -> str:
    """Classify a PB8 materialized lock without importing its runtime modules."""
    if not lock_path.exists() and not lock_path.is_symlink():
        return "absent"
    if lock_path.is_symlink() or not lock_path.is_file():
        return "unknown"
    try:
        payload = json.loads(lock_path.read_text(encoding="utf-8"))
        pid = int(payload.get("pid"))
        hostname = str(payload.get("hostname") or "")
    except (OSError, json.JSONDecodeError, AttributeError, TypeError, ValueError):
        return "unknown"
    if pid <= 0 or not hostname:
        return "unknown"
    if hostname != socket.gethostname():
        return "active"
    return "active" if psutil.pid_exists(pid) else "stale"


@contextmanager
def _pb8_materialized_cleanup_guard(root: Path):
    """Acquire PB8's native operation-lock shape before pruning scratch runs."""
    lock_dir = root / _MATERIALIZED_OP_LOCK_DIRNAME
    acquired = False
    for _attempt in range(2):
        try:
            lock_dir.mkdir(mode=0o700)
            acquired = True
            now_ms = int(time.time() * 1000)
            atomic_write_private_text(
                lock_dir / _MATERIALIZED_OP_LOCK_FILENAME,
                json.dumps(
                    {
                        "pid": os.getpid(),
                        "hostname": socket.gethostname(),
                        "created_at_ms": now_ms,
                        "updated_at_ms": now_ms,
                    },
                    indent=4,
                )
                + "\n",
            )
            break
        except FileExistsError:
            state = _pb8_materialized_lock_state(lock_dir / _MATERIALIZED_OP_LOCK_FILENAME)
            if state != "stale":
                break
            rmtree(lock_dir, ignore_errors=True)
        except OSError:
            if acquired:
                rmtree(lock_dir, ignore_errors=True)
                acquired = False
            break
    try:
        yield acquired
    finally:
        if acquired:
            rmtree(lock_dir, ignore_errors=True)


def _cleanup_pb8_caches(retention_days: int) -> dict:
    """Remove expired PB8 HLCV cache directories from the configured PB8 root."""
    runtime = pb8_runtime_status()
    pb8_dir = Path(str(runtime.get("pb8dir") or ""))
    if not pb8_dir.is_dir():
        raise RuntimeError("PB8 directory is not available")
    cutoff = time.time() - max(1, retention_days) * 86400
    targets = [pb8_dir / "caches" / "hlcvs_data", pb8_dir / "caches" / "ohlcvs" / "materialized"]
    removed = 0
    freed = 0
    errors = 0
    skipped_locked = 0
    for root in targets:
        if not root.is_dir() or root.is_symlink():
            continue
        is_materialized = root.name == "materialized"
        guard = _pb8_materialized_cleanup_guard(root) if is_materialized else nullcontext(True)
        with guard as cleanup_allowed:
            if not cleanup_allowed:
                skipped_locked += 1
                continue
            for entry in root.iterdir():
                if not entry.is_dir() or entry.is_symlink() or entry.name == _MATERIALIZED_OP_LOCK_DIRNAME:
                    continue
                try:
                    if entry.stat().st_mtime >= cutoff:
                        continue
                    if is_materialized:
                        lock_state = _pb8_materialized_lock_state(entry / _MATERIALIZED_LOCK_FILENAME)
                        if lock_state in {"active", "unknown"}:
                            skipped_locked += 1
                            continue
                    size = sum(item.stat().st_size for item in entry.rglob("*") if item.is_file() and not item.is_symlink())
                    rmtree(entry)
                    removed += 1
                    freed += size
                except OSError as exc:
                    errors += 1
                    _log(SERVICE, f"Failed to clean PB8 cache {entry}: {exc}", level="WARNING")
    return {
        "removed": removed,
        "freed_mb": round(freed / (1024 * 1024)),
        "errors": errors,
        "skipped_locked": skipped_locked,
    }


def _scalar_metrics(analysis: dict) -> dict:
    preferred = (
        "starting_balance",
        "starting_balance_usd",
        "final_balance",
        "final_balance_usd",
        "final_equity",
        "final_equity_usd",
        "adg",
        "adg_usd",
        "adg_w_usd",
        "adg_per_exposure",
        "drawdown_max",
        "drawdown_worst",
        "drawdown_worst_usd",
        "drawdown_worst_w_usd",
        "equity_balance_diff_neg_max",
        "equity_balance_diff_neg_max_usd",
        "sharpe_ratio",
        "sharpe_ratio_usd",
        "sharpe_ratio_w_usd",
        "sortino_ratio",
        "n_fills",
    )
    result = {key: analysis[key] for key in preferred if isinstance(analysis.get(key), (int, float, str, bool))}
    if len(result) < 12:
        for key in sorted(analysis):
            value = analysis[key]
            if key not in result and isinstance(value, (int, float, str, bool)):
                result[key] = value
            if len(result) >= 12:
                break
    return result


def _analysis_value(analysis: dict, *keys: str, default=0):
    """Return the first scalar analysis value used by the shared results table."""
    for key in keys:
        value = analysis.get(key)
        if isinstance(value, (int, float, str, bool)):
            return value
    return default


def _numeric_analysis_value(analysis: dict, *keys: str, default=None):
    """Return the first numeric non-bool analysis value for derived result fields."""
    for key in keys:
        value = analysis.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value)):
            return value
    return default


def _result_config(result_dir: Path) -> dict:
    """Load a result config when PB8 emitted one, otherwise return an empty object."""
    for filename in ("config.json", "backtest.json"):
        path = result_dir / filename
        if path.is_file() and not path.is_symlink():
            try:
                return _read_json(path)
            except RuntimeError:
                return {}
    return {}


def _result_group(config: dict) -> dict | None:
    """Return bounded PBGui grouping metadata for an Optimize Validate result."""
    pbgui = config.get("pbgui") if isinstance(config.get("pbgui"), dict) else {}
    raw = pbgui.get("backtest_result_group")
    if not isinstance(raw, dict) or raw.get("kind") != "optimize_validate":
        return None
    schema_version = raw.get("schema_version")
    if not isinstance(schema_version, int) or isinstance(schema_version, bool) or schema_version != 1:
        return None

    def bounded_text(value: object, limit: int) -> str:
        if not isinstance(value, str):
            return ""
        text = value.strip()
        if not text or any(ord(char) < 32 for char in text):
            return ""
        return text[:limit]

    group_id = bounded_text(raw.get("id"), 160)
    label = bounded_text(raw.get("label"), 128)
    item = bounded_text(raw.get("item"), 128)
    if not group_id or not label:
        return None
    result = {"kind": "optimize_validate", "id": group_id, "label": label}
    if item:
        result["item"] = item
    return result


def _derived_optimize_result_group(config: dict, relative_parts: tuple[str, ...]) -> dict | None:
    """Derive grouping for Optimize candidate results written without PBGui metadata."""
    if not relative_parts:
        return None
    source_name = relative_parts[0]
    candidate = source_name[:64].lower()
    if len(candidate) != 64 or any(char not in "0123456789abcdef" for char in candidate):
        explorer = re.fullmatch(r"(backtests|pareto_config_[0-9]+)(_train_[A-Za-z0-9_.-]+|_holdout_[A-Za-z0-9_.-]+|_full_timerange)", source_name)
        if explorer is None:
            return None
        candidate, suffix = explorer.groups()
    else:
        suffix = source_name[64:]
    if suffix and not suffix.startswith(("_train_", "_holdout_", "_full_timerange")):
        return None

    identity = copy.deepcopy(config)
    identity.pop("pbgui", None)
    identity.pop("metrics", None)
    identity.pop("suite_metrics", None)
    backtest = identity.get("backtest")
    if isinstance(backtest, dict):
        for key in (
            "start_date",
            "end_date",
            "base_dir",
            "exchanges",
            "suite_enabled",
            "scenarios",
            "reducer",
            "aggregate",
        ):
            backtest.pop(key, None)
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    fingerprint = hashlib.sha256(encoded).hexdigest()[:16]

    item = suffix.removeprefix("_")
    if not item and "suite_runs" in relative_parts:
        suite_index = relative_parts.index("suite_runs")
        if len(relative_parts) > suite_index + 2:
            item = relative_parts[suite_index + 2]
    if not item:
        item = "full_timerange"
    return {
        "kind": "optimize_validate",
        "id": f"derived:{candidate}:{fingerprint}",
        "label": (f"Explorer candidate #{candidate.removeprefix('pareto_config_')}" if candidate.startswith('pareto_config_')
                  else f"Explorer validation {fingerprint}" if candidate == 'backtests' else candidate),
        "item": item[:128],
    }


def _sanitize_optimize_preset_name(value: object, *, default: str) -> str:
    """Return a filesystem-safe PB8 optimize preset name."""
    name = str(value or "").strip() or default
    for char in (' ', '/', '\\', ':', '*', '?', '"', '<', '>', '|', '\0'):
        name = name.replace(char, "_")
    return name.strip("._")[:64] or default


def _pb8_result_near_bounds(config: dict, *, tolerance: float) -> dict[str, object]:
    """Detect PB8 result bot leaves close to their dotted optimize bounds."""
    bounds = _flatten_dotted_bounds((config.get("optimize") or {}).get("bounds") or {})
    bot_params = _flatten_bot_params(config.get("bot") or {})
    at_lower: dict[str, dict[str, float]] = {}
    at_upper: dict[str, dict[str, float]] = {}
    within_range: list[str] = []
    for name, raw_bound in bounds.items():
        if not isinstance(raw_bound, (list, tuple)) or len(raw_bound) < 2:
            continue
        try:
            lower = float(raw_bound[0])
            upper = float(raw_bound[1])
            value = float(bot_params[name])
        except (KeyError, TypeError, ValueError):
            continue
        if not all(math.isfinite(item) for item in (lower, upper, value)):
            continue
        if lower > upper:
            lower, upper = upper, lower
        span = upper - lower
        if span < 1e-10:
            continue
        if value <= lower + span * tolerance:
            at_lower[name] = {"value": value, "bound": lower}
        elif value >= upper - span * tolerance:
            at_upper[name] = {"value": value, "bound": upper}
        else:
            within_range.append(name)
    return {"at_lower": at_lower, "at_upper": at_upper, "within_range": within_range}


def _resolve_result_dir(
    path: str,
    *,
    allow_archives: bool = True,
    allow_legacy: bool = True,
) -> Path:
    """Resolve a PB8 result below its local root or a read-only archive root."""
    raw = str(path or "")
    if not raw or any(ord(char) < 32 for char in raw) or "\\" in raw or ".." in Path(raw).parts:
        raise HTTPException(status_code=400, detail="Invalid result path")
    candidate = Path(raw)
    local_root = _results_root().resolve()
    archive_root = (_data_dir() / "archives").resolve()
    result_dir = candidate
    selected_root: Path | None = None
    legacy_roots = _legacy_results_roots() if allow_legacy else []
    for root in [local_root, *legacy_roots, *([archive_root] if allow_archives else [])]:
        try:
            result_dir = _safe_path(candidate if candidate.is_absolute() else root / candidate, root)
            result_dir.relative_to(root)
            if not candidate.is_absolute() and not result_dir.exists():
                continue
            selected_root = root
            break
        except (RuntimeError, ValueError):
            continue
    if selected_root is None:
        raise HTTPException(status_code=400, detail="Invalid result path")
    if not result_dir.is_dir() or result_dir.is_symlink():
        raise HTTPException(status_code=404, detail="Result not found")
    if result_dir == selected_root:
        raise HTTPException(status_code=400, detail="Result root cannot be selected")
    analysis_path = result_dir / "analysis.json"
    if not analysis_path.is_file() or analysis_path.is_symlink():
        raise HTTPException(status_code=400, detail="Path is not a PB8 result directory")
    if selected_root in legacy_roots:
        config = _result_config(result_dir)
        try:
            if not config or config_version_info(config)["backtest_version"] != "v8":
                raise HTTPException(status_code=400, detail="Legacy result does not belong to PB8")
        except (KeyError, TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="Invalid PB8 legacy result config") from exc
    if selected_root == archive_root:
        from backend.pb9.pb9_result_records import InvalidPB9ResultRecord
        try:
            config = _read_json_object_nofollow(result_dir / "config.json", archive_root, required=True)
            generation = config_version_info(config)["backtest_version"]
        except InvalidPB9ResultRecord:
            _log(SERVICE, 'Invalid or unsupported archived result envelope', level='WARNING')
            raise HTTPException(422, 'Invalid or unsupported archived result envelope') from None
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail="Invalid archived PB8 result") from exc
        if generation != "v8":
            raise HTTPException(status_code=400, detail="Archived result does not belong to PB8")
    return result_dir


def _resolve_result_file(result_dir: Path, filename: str) -> Path:
    """Resolve one relative result artifact without allowing traversal or symlinks."""
    raw = str(filename or "")
    relative = Path(raw)
    if (
        not raw
        or relative.is_absolute()
        or any(part in {"", ".", ".."} for part in relative.parts)
        or any(ord(char) < 32 for char in raw)
    ):
        raise HTTPException(status_code=400, detail="Invalid result filename")
    target = _safe_path(result_dir / relative, result_dir)
    if not target.is_file() or target.is_symlink():
        raise HTTPException(status_code=404, detail="Result file not found")
    return target


def _flatten_leaf_paths(value: dict, prefix: str = "") -> list[str]:
    """Return dotted leaf paths for V8 bot-side editor selectors."""
    paths = []
    for key, item in value.items():
        path = f"{prefix}.{key}" if prefix else str(key)
        if isinstance(item, dict):
            paths.extend(_flatten_leaf_paths(item, path))
        else:
            paths.append(path)
    return paths


def _flatten_leaf_metadata(value: dict, prefix: str = "") -> dict[str, dict]:
    """Return dotted leaf paths with value types for shared override controls."""
    metadata = {}
    for key, item in value.items():
        path = f"{prefix}.{key}" if prefix else str(key)
        if isinstance(item, dict):
            metadata.update(_flatten_leaf_metadata(item, path))
            continue
        if isinstance(item, bool):
            value_type = "boolean"
        elif isinstance(item, (int, float)):
            value_type = "number"
        elif isinstance(item, str):
            value_type = "string"
        elif item is None:
            value_type = "null"
        elif isinstance(item, list):
            value_type = "array"
        else:
            value_type = "json"
        metadata[path] = {"type": value_type, "default": item}
    return metadata


def _bot_risk_value(config: dict, side: str, key: str, default=0):
    side_config = ((config.get("bot") or {}).get(side) or {}) if isinstance(config, dict) else {}
    risk = side_config.get("risk") if isinstance(side_config, dict) else {}
    return risk.get(key, default) if isinstance(risk, dict) else default


def _result_terminal_balances(result_dir: Path) -> dict[str, float]:
    """Stream the authoritative terminal USD balance and equity from a PB8 result."""
    for filename in ("balance_and_equity.csv", "balance_and_equity.csv.gz"):
        path = result_dir / filename
        if not path.is_file() or path.is_symlink():
            continue
        values: dict[str, float] = {}
        last_row_valid = False
        try:
            opener = gzip.open if path.suffix == ".gz" else open
            with opener(path, "rt", encoding="utf-8", newline="") as handle:
                for row in csv.DictReader(handle):
                    last_row_valid = False
                    try:
                        balance = float(row.get("usd_total_balance", ""))
                        equity = float(row.get("usd_total_equity", ""))
                    except (TypeError, ValueError):
                        continue
                    if math.isfinite(balance) and math.isfinite(equity):
                        values = {"usd_total_balance": balance, "usd_total_equity": equity}
                        last_row_valid = True
            if values and last_row_valid:
                return values
        except (OSError, EOFError, UnicodeError, csv.Error) as exc:
            _log(SERVICE, f"Failed to read PB8 terminal balances from {path}: {exc}", level="WARNING")
    return {}


def _result_analysis_paths(name: Optional[str] = None) -> list[Path]:
    if _result_discovery_closing:
        _log(SERVICE, 'Backtest result discovery is shutting down', level='WARNING')
        raise HTTPException(503, 'Result discovery is shutting down')
    root = _results_root()
    if not root.is_dir():
        return []
    search_root = root
    if name:
        search_root = _safe_path(root / _validate_name(name), root)
        if not search_root.is_dir() or search_root.is_symlink():
            return []
    worker = _result_discovery_worker
    try:
        if worker is not None:
            return worker.discover(root, search_root)
        return [Path(path) for path in discover_result_paths(root, search_root)]
    except (OSError, ValueError, ResultDiscoveryUnavailable) as exc:
        _log(SERVICE, 'Backtest result discovery unavailable', level='WARNING',
             meta={'error_type': type(exc).__name__, 'reason': getattr(exc, 'code', 'io')})
        detail = str(exc) if isinstance(exc, ResultDiscoveryUnavailable) else 'Result discovery is temporarily unavailable; retry shortly.'
        raise HTTPException(503, detail) from exc



def _list_results(
    analysis_paths: Optional[list[Path]] = None,
    *,
    result_root: Optional[Path] = None,
    legacy: bool = False,
) -> list[dict]:
    root = result_root or _results_root()
    if not root.is_dir():
        return []
    if analysis_paths is None:
        analysis_paths = _result_analysis_paths()
    results = []
    for analysis_path in analysis_paths:
        try:
            resolved = analysis_path.resolve()
            relative = resolved.relative_to(root.resolve())
            analysis = _read_json(resolved)
            parts = relative.parts
            result_dir = resolved.parent
            config = _result_config(result_dir)
            result_group = _result_group(config) or (
                _derived_optimize_result_group(config, parts) if not legacy else None
            )
            backtest = config.get("backtest") if isinstance(config.get("backtest"), dict) else {}
            live = config.get("live") if isinstance(config.get("live"), dict) else {}
            approved = live.get("approved_coins") if isinstance(live.get("approved_coins"), dict) else {}
            coins = sorted(set((approved.get("long") or []) + (approved.get("short") or [])))
            metrics = _scalar_metrics(analysis)
            source_name = parts[0] if parts else ""
            exchange = source_name if legacy else (parts[1] if len(parts) > 1 else "")
            configured_exchanges = backtest.get("exchanges") or []
            if isinstance(configured_exchanges, str):
                configured_exchanges = [configured_exchanges]
            configured_exchanges = [
                str(item).strip()
                for item in configured_exchanges
                if str(item or "").strip() and str(item).strip().lower() not in {"combined", "suite_runs"}
            ]
            result_exchanges = configured_exchanges or (
                [exchange] if exchange and exchange.lower() not in {"combined", "suite_runs"} else []
            )
            starting_balance = _analysis_value(
                analysis,
                "starting_balance_usd",
                "starting_balance",
                default=backtest.get("starting_balance", 0),
            )
            gain = _analysis_value(analysis, "gain_usd", "gain_strategy_eq", "gain")
            final_balance = _numeric_analysis_value(
                analysis,
                "final_balance_usd",
                "final_balance",
                "final_balance_strategy_eq",
                default=None,
            )
            equity_balance_diff = _analysis_value(
                analysis,
                "equity_balance_diff_neg_max_usd",
                "equity_balance_diff_neg_max",
                "equity_balance_diff_max_usd",
                "equity_balance_diff_max",
                "balance_equity_diff",
                "equity_balance_diff",
            )
            final_equity = _numeric_analysis_value(
                analysis,
                "final_equity_usd",
                "final_equity",
                "final_equity_strategy_eq",
                default=None,
            )
            final_balance_estimated = False
            if final_balance is None:
                start_num = starting_balance if isinstance(starting_balance, (int, float)) and not isinstance(starting_balance, bool) else None
                gain_num = _numeric_analysis_value(analysis, "gain_usd", "gain", default=None)
                final_balance = start_num * gain_num if start_num is not None and gain_num is not None else None
                final_balance_estimated = final_balance is not None
            adg_usd = _analysis_value(analysis, "adg_usd", "adg_strategy_eq", "adg")
            adg_w_usd = _analysis_value(analysis, "adg_strategy_eq_w", "adg_w_usd", default=None)
            drawdown_worst_usd = _analysis_value(
                analysis,
                "drawdown_worst_usd",
                "drawdown_worst_strategy_eq",
                "drawdown_worst",
            )
            drawdown_worst_w_usd = _analysis_value(analysis, "drawdown_worst_w_usd", default=None)
            sharpe_ratio_usd = _analysis_value(
                analysis,
                "sharpe_ratio_usd",
                "sharpe_ratio_strategy_eq",
                "sharpe_ratio",
            )
            sharpe_ratio_w_usd = _analysis_value(
                analysis,
                "sharpe_ratio_strategy_eq_w",
                "sharpe_ratio_w_usd",
                default=None,
            )
            results.append(
                {
                    "config_name": (
                        Path(str(backtest.get("base_dir") or "")).name
                        if legacy and Path(str(backtest.get("base_dir") or "")).name not in {"", "backtests", "pbgui"}
                        else (f"Legacy {source_name}" if legacy else source_name)
                    ),
                    "display_name": str(result_dir.relative_to(root)),
                    "backtest_version": "v8",
                    "exchange": exchange,
                    "exchange_dir": exchange,
                    "exchanges": result_exchanges,
                    "run": (
                        "/".join(parts[1:-1])
                        if legacy
                        else ("/".join(parts[2:-1]) if len(parts) > 3 else (parts[-2] if len(parts) > 1 else ""))
                    ),
                    "result_name": result_dir.name,
                    "path": str(result_dir),
                    "coins": coins,
                    "coins_text": ", ".join(coins),
                    "strategy": str(live.get("strategy_kind") or "").strip(),
                    "modified": datetime.datetime.fromtimestamp(resolved.stat().st_mtime).isoformat(),
                    "metrics": metrics,
                    "adg": adg_usd,
                    "adg_usd": adg_usd,
                    "adg_w_usd": adg_w_usd,
                    "gain": gain,
                    "drawdown_worst": drawdown_worst_usd,
                    "drawdown_worst_usd": drawdown_worst_usd,
                    "drawdown_worst_w_usd": drawdown_worst_w_usd,
                    "sharpe_ratio": sharpe_ratio_usd,
                    "sharpe_ratio_usd": sharpe_ratio_usd,
                    "sharpe_ratio_w_usd": sharpe_ratio_w_usd,
                    "starting_balance": starting_balance,
                    "final_balance": final_balance,
                    "final_balance_estimated": final_balance_estimated,
                    "final_equity": final_equity,
                    "balance_equity_diff": equity_balance_diff,
                    "equity_balance_diff_neg_max": equity_balance_diff,
                    "btc_collateral_cap": backtest.get("btc_collateral_cap", 0),
                    "start_date": backtest.get("start_date", ""),
                    "end_date": backtest.get("end_date", ""),
                    "twe_long": _bot_risk_value(config, "long", "total_wallet_exposure_limit"),
                    "twe_short": _bot_risk_value(config, "short", "total_wallet_exposure_limit"),
                    "pos_long": _bot_risk_value(config, "long", "n_positions"),
                    "pos_short": _bot_risk_value(config, "short", "n_positions"),
                    "liquidated": bool(analysis.get("liquidated", False)),
                    **({"result_group": result_group} if result_group else {}),
                }
            )
        except (OSError, RuntimeError, ValueError) as exc:
            _log(SERVICE, f"Failed to read V8 result {analysis_path}: {exc}", level="WARNING")
    return sorted(results, key=lambda item: item["modified"], reverse=True)


class BacktestV8Worker(BacktestQueueWorker):
    """Launch queued V8 backtests while leaving child jobs independently running."""

    def __init__(self):
        super().__init__("backtest-v8-worker")
        self._last_cleanup_at = 0.0

    async def _loop(self) -> None:
        try:
            while self._running:
                settings = load_ini_section(_QUEUE_SETTINGS_SECTION)
                if str(settings.get("hlcvs_cleanup_enabled", "False")).lower() == "true":
                    interval = _bounded_setting(settings, "hlcvs_cleanup_interval_h", 24, 1, 168) * 3600
                    if time.time() - self._last_cleanup_at >= interval:
                        days = _bounded_setting(settings, "hlcvs_cleanup_days", 7, 1, 365)
                        try:
                            await self.run_sync(_cleanup_pb8_caches, days)
                        except Exception as exc:
                            _log(SERVICE, f"PB8 cache cleanup failed: {exc}", level="WARNING")
                        self._last_cleanup_at = time.time()
                if str(settings.get("autostart", "False")).lower() != "true":
                    await asyncio.sleep(5)
                    continue
                cpu_limit = _cpu_limit(settings)
                # A large retained Loop queue may take seconds to inspect. Keep
                # filesystem/PID probes off the API event loop, and join a started
                # read before shutdown so it cannot outlive this controller.
                items = await self.run_sync(_load_queue_statuses)
                running = sum(item["status"] == "running" for item in items)
                for item in items:
                    if item["status"] != "queued" or item.get("loop_id") or running >= cpu_limit:
                        continue
                    if not claim_backtest_slot("v8", item["filename"], cpu_limit):
                        break
                    try:
                        await self.run_sync(self._autostart_launch, item["filename"])
                        running += 1
                    except HTTPException as exc:
                        release_backtest_slot("v8", item["filename"])
                        if exc.status_code == 409:
                            _log(SERVICE, f"V8 backtest {item['filename']} remains queued: {exc.detail}", level="INFO")
                            continue
                        _log(SERVICE, f"Failed to launch queued V8 backtest {item['filename']}: {exc.detail}", level="ERROR")
                    except Exception as exc:
                        release_backtest_slot("v8", item["filename"])
                        _log(SERVICE, f"Failed to launch queued V8 backtest {item['filename']}: {exc}", level="ERROR")
                await asyncio.sleep(5)
        except asyncio.CancelledError:
            _log(SERVICE, "V8 backtest worker stopped", level="INFO")
        except Exception as exc:
            _log(
                SERVICE,
                f"V8 backtest worker failed: {exc}",
                level="ERROR",
                meta={"traceback": traceback.format_exc()},
            )

    def _autostart_launch(self, filename):
        """Publish a reserved job before its owned launch operation can be drained."""
        try:
            record = self.launch(filename)
            publish_backtest_process("v8", filename, record["pid"], record["create_time"], record["command_markers"], identity=record)
            return record
        except Exception:
            release_backtest_slot("v8", filename)
            raise

    def launch(self, filename: str, loop_id: str | None = None) -> dict:
        """Validate the queued snapshot and launch the configured PB8 CLI."""
        _validate_name(filename)
        with _queue_lock():
            path = _queue_file(filename)
            if path.is_file():
                data = _read_json(path)
                if data.get("loop_id"):
                    from backend.loops.pb8_loop_store import authorize_native_job
                    authorize_native_job(Path(PBGDIR), data, loop_id)
                    limit = _cpu_limit(load_ini_section(_QUEUE_SETTINGS_SECTION))
                    markers = [str(Path(PBGDIR) / "backend/pb8/pb8_backtest_runner.py"), str(_snapshot_file(filename).resolve())]
                    if not claim_backtest_slot("v8", filename, limit, command_markers=markers):
                        raise HTTPException(409, "All shared backtest slots are occupied")
                    try:
                        record = self._launch_locked(filename)
                        publish_backtest_process("v8", filename, record["pid"], record["create_time"],
                                                 record["command_markers"], identity=record)
                        return record
                    except BaseException:
                        release_backtest_slot("v8", filename)
                        raise
            return self._launch_locked(filename)

    def _launch_locked(self, filename: str, *, restart: bool = False) -> dict:
        queue_file = _queue_file(filename)
        if not queue_file.exists():
            raise HTTPException(status_code=404, detail="Queue item not found")
        data = _read_json(queue_file)
        status, _pid = _queue_status(data)
        if not restart and status != "queued":
            raise HTTPException(status_code=409, detail=f"Queue item is already {status}")
        snapshot = _snapshot_file(filename)
        if not snapshot.is_file() or snapshot.is_symlink():
            raise HTTPException(status_code=422, detail="Queue config snapshot is missing")
        runtime_invalid_marker = Path(PBGDIR) / "data" / "locks" / "pb8-runtime-invalid"
        if runtime_invalid_marker.exists() or runtime_invalid_marker.is_symlink():
            raise HTTPException(status_code=409, detail="PB8 installation or update is incomplete. The backtest remains queued.")
        try:
            runtime_lease = acquire_master_runtime_lock(Path(PBGDIR))
        except MasterUpdateBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        try:
            base_snapshot = data.get("config_snapshot")
            if isinstance(base_snapshot, dict):
                launch_config = prepare_pb8_config(copy.deepcopy(base_snapshot), base_config_path=str(snapshot))
            else:
                launch_config = load_pb8_config(snapshot)
            suite_coins_changed = _normalize_suite_coin_lists(launch_config)
            cloud_paths_changed = _clear_cloud_dataset_paths(launch_config)
            settings = load_ini_section(_QUEUE_SETTINGS_SECTION)
            explicit_market_data = data.get("use_pbgui_market_data")
            if isinstance(explicit_market_data, bool):
                use_pbgui_market_data = explicit_market_data
                market_data_changed, market_data_path = _apply_pbgui_market_data_override(
                    launch_config,
                    explicit_market_data,
                )
            else:
                use_pbgui_market_data = str(settings.get("use_pbgui_market_data", "False")).lower() == "true"
                if use_pbgui_market_data:
                    market_data_changed, market_data_path = _apply_pbgui_market_data_override(launch_config, True)
                else:
                    market_data_changed, market_data_path = False, _get_pbgui_market_data_path()
            if isinstance(base_snapshot, dict) or market_data_changed or cloud_paths_changed or suite_coins_changed:
                save_prepared_pb8_config(launch_config, snapshot)
            if cloud_paths_changed:
                _log(SERVICE, f"Removed container-only dataset paths before local PB8 backtest {filename}", level="INFO")
            if market_data_changed:
                action = "Set" if use_pbgui_market_data else "Cleared"
                detail = f" to {market_data_path}" if use_pbgui_market_data else ""
                _log(SERVICE, f"{action} backtest.ohlcv_source_dir{detail} before PB8 launch for {filename}", level="INFO")
            runtime = pb8_runtime_status()
            if not runtime.get("ready"):
                _log(SERVICE, f"PB8 runtime is not ready for queue item {filename}", level="WARNING")
                raise HTTPException(status_code=503, detail="PB8 runtime is not ready")
            pb8_dir = Path(runtime["pb8dir"])
            cli_path = str(runtime["cli_file"])
            log_path = _safe_path(_log_dir() / f"{filename}.log", _log_dir())
            log_path.parent.mkdir(parents=True, exist_ok=True)
            rotate_managed_log_before_open(log_path, "backtests_v8")
            data["started_at"] = time.time()
            data["pb8_version"] = runtime.get("version") or ""
            data["pb8_commit"] = _runtime_commit(pb8_dir)
            data.pop("status_override", None)
            _state_file(filename).unlink(missing_ok=True)
            _launch_ready_file(filename).unlink(missing_ok=True)
            atomic_write_json(queue_file, data)

            runner = str(Path(PBGDIR) / "backend/pb8/pb8_backtest_runner.py")
            command = [
                str(runtime["pb8venv"]),
                runner,
                "backtest",
                str(_state_file(filename)),
                str(_pid_file(filename)),
                str(_launch_ready_file(filename)),
                cli_path,
                str(pb8_dir),
                str(snapshot.resolve()),
            ]
            if data.get("loop_id"):
                command.append("--loop-ready")
            process = _launch_backtest_runner(filename, command, pb8_dir, log_path)
            try:
                record = None
                ready_deadline = time.monotonic() + 120
                while time.monotonic() < ready_deadline:
                    record = _read_process_record(filename)
                    if record and _launch_ready_file(filename).is_file():
                        ready_pid = int(_launch_ready_file(filename).read_text(encoding="utf-8").strip() or 0)
                        if ready_pid == record["pid"]:
                            break
                    if process is not None and hasattr(process, "poll") and process.poll() is not None:
                        raise RuntimeError("PB8 runner exited before acquiring the runtime launch lock")
                    time.sleep(0.05)
                else:
                    raise RuntimeError("PB8 runner did not acquire the runtime launch lock before timeout")
                _launch_ready_file(filename).unlink(missing_ok=True)
            except Exception as exc:
                record = record or _read_process_record(filename)
                try:
                    verified = bool(record and _process_matches(filename, record))
                except HTTPException as identity_error:
                    if identity_error.status_code != 409:
                        raise
                    verified = False
                if verified:
                    _terminate_process(int(record["pid"]))
                elif process is not None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                data["status_override"] = "error"
                atomic_write_json(queue_file, data)
                _log(SERVICE, f"Failed to publish V8 process ownership for {filename}: {exc}", level="ERROR")
                raise HTTPException(status_code=500, detail=f"Failed to publish PB8 process ownership: {exc}") from exc
            _log(SERVICE, f"Launched V8 backtest {data.get('name')} ({filename})", level="INFO")
            return {
                "pid": record["pid"],
                "create_time": record["create_time"],
                "command_markers": [runner, str(snapshot.resolve())],
                **identity_fields(record),
            }
        except HTTPException:
            raise
        except PB8ConfigurationError as exc:
            data["status_override"] = "error"
            atomic_write_json(queue_file, data)
            raise _configuration_error(f"Validating V8 queue item {filename}", exc) from exc
        except Exception as exc:
            data["status_override"] = "error"
            atomic_write_json(queue_file, data)
            _log(SERVICE, f"Failed to launch V8 backtest {filename}: {exc}", level="ERROR")
            raise HTTPException(status_code=500, detail=f"Failed to launch PB8 backtest: {exc}") from exc
        finally:
            runtime_lease.release()


_worker = BacktestV8Worker()


def _cleanup_orphan_queue_snapshots() -> None:
    """Remove UUID snapshot bundles which have no authoritative queue record."""
    snapshot_root = _queue_dir() / "configs"
    if not snapshot_root.is_dir() or snapshot_root.is_symlink():
        return
    with _queue_lock():
        for directory in snapshot_root.iterdir():
            if not directory.is_dir() or directory.is_symlink():
                continue
            try:
                parsed = uuid.UUID(directory.name)
            except ValueError:
                continue
            if str(parsed) != directory.name or _queue_file(directory.name).is_file():
                continue
            rmtree(directory, ignore_errors=True)


def startup() -> None:
    """Start the V8 queue controller for this API lifespan."""
    global _result_discovery_worker, _result_discovery_closing
    _result_discovery_closing = False
    _queue_index.start()
    _cleanup_orphan_queue_snapshots()
    _worker.start()
    _batch_submitter.start()
    if _result_discovery_worker is None:
        _result_discovery_worker = ResultDiscoveryWorker()


async def shutdown() -> None:
    """Stop only the controller; detached PB8 backtests remain running."""
    global _result_discovery_worker, _result_discovery_closing
    _result_discovery_closing = True
    discovery, _result_discovery_worker = _result_discovery_worker, None
    cleanup = [_worker.stop(), _batch_submitter.stop()]
    if discovery is not None:
        cleanup.append(asyncio.to_thread(discovery.close))
    outcomes = await asyncio.gather(*cleanup, return_exceptions=True)
    for outcome in outcomes:
        if isinstance(outcome, BaseException):
            _log(SERVICE, 'Backtest controller cleanup failed', level='ERROR',
                 meta={'error_type': type(outcome).__name__})
    _clear_queue_item_cache()
    _queue_index.close()
    with _result_path_snapshot_lock:
        _result_path_snapshots.clear()


@router.get("/main_page", response_class=HTMLResponse)
def main_page(request: Request, session: SessionToken = Depends(require_auth)) -> HTMLResponse:
    """Render V8 through the exact shared V7 backtest page and editor."""
    html_path = Path(PBGDIR) / "frontend" / "v7_backtest.html"
    if not html_path.exists():
        raise HTTPException(status_code=404, detail="v7_backtest.html not found")
    html = html_path.read_text(encoding="utf-8")
    html = render_page_urls(request, html, "/api/backtest-v8")
    replacements = {
        '"%%VERSION%%"': script_json(PBGUI_VERSION),
        "%%VERSION%%": PBGUI_VERSION,
        '"%%SERIAL%%"': script_json(PBGUI_SERIAL),
        "%%SERIAL%%": PBGUI_SERIAL,
        "%%BACKTEST_VERSION%%": "v8",
        "%%BACKTEST_LABEL%%": "V8",
        "%%BACKTEST_SUBTITLE%%": "PBv8 BACKTEST",
        "%%BACKTEST_NAV_CURRENT%%": "v8_backtest",
    }
    for old, new in replacements.items():
        html = html.replace(old, new)
    nav_path = Path(PBGDIR) / "frontend" / "pbgui_nav.js"
    nav_hash = str(int(nav_path.stat().st_mtime)) if nav_path.exists() else PBGUI_VERSION
    html = html.replace("%%NAV_HASH%%", nav_hash)
    return HTMLResponse(content=html, headers={"Cache-Control": "no-store"})


@router.get("/runtime")
def runtime_status(session: SessionToken = Depends(require_auth)) -> dict:
    """Return static PB8 readiness for the page banner."""
    return pb8_runtime_status()


@router.post("/optimize-draft")
def create_optimize_draft(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Store a PB8 config for a short-lived Optimize or Backtest handoff."""
    config = body.get("config") if isinstance(body, dict) else None
    if not isinstance(config, dict):
        raise HTTPException(status_code=422, detail="config must be a dict")
    override_configs = body.get("override_configs") or {}
    if not isinstance(override_configs, dict):
        raise HTTPException(status_code=422, detail="override_configs must be an object")
    override_configs = _validate_override_payloads(config, override_configs)
    with _DRAFT_LOCK:
        _clean_drafts(reserve_slot=True)
        draft_id = secrets.token_urlsafe(16)
        _opt_draft_store[draft_id] = (
            time.time(),
            {"config": copy.deepcopy(config), "override_configs": override_configs},
        )
    return {"draft_id": draft_id}


@router.get("/optimize-draft/{draft_id}")
def get_optimize_draft(draft_id: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Retrieve a short-lived PB8 Optimize or Backtest handoff."""
    with _DRAFT_LOCK:
        _clean_drafts()
        entry = _opt_draft_store.get(draft_id)
        if not entry:
            raise HTTPException(status_code=404, detail="Draft not found or expired")
        payload = copy.deepcopy(entry[1])
    if "config" in payload and "override_configs" in payload:
        return payload
    return {"config": payload, "override_configs": {}}


@router.post("/queue-draft")
def create_queue_draft(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Store PB8 configs for the shared Backtest queue parameter handoff."""
    items = body.get("items") if isinstance(body, dict) else None
    if not isinstance(items, list) or not items:
        raise HTTPException(status_code=422, detail="items must be a non-empty list")
    normalized: list[dict] = []
    for item in items:
        if not isinstance(item, dict):
            raise HTTPException(status_code=422, detail="each item must be an object")
        config = item.get("config")
        if not isinstance(config, dict):
            raise HTTPException(status_code=422, detail="each item.config must be a dict")
        override_configs = _validate_override_payloads(config, item.get("override_configs") or {})
        if set(override_configs) != _override_filenames(config):
            raise HTTPException(status_code=422, detail="each item must supply every referenced override config")
        preserve_timerange = item.get("preserve_timerange", False)
        if type(preserve_timerange) is not bool:
            raise HTTPException(status_code=422, detail="each item.preserve_timerange must be a boolean")
        preserve_exchanges = item.get("preserve_exchanges", False)
        if type(preserve_exchanges) is not bool:
            raise HTTPException(status_code=422, detail="each item.preserve_exchanges must be a boolean")
        normalized_item = {
            "name": str(item.get("name") or "rebacktest"),
            "config": copy.deepcopy(config),
            "override_configs": override_configs,
        }
        if preserve_timerange:
            normalized_item["preserve_timerange"] = True
        if preserve_exchanges:
            normalized_item["preserve_exchanges"] = True
        normalized.append(normalized_item)
    with _DRAFT_LOCK:
        _clean_drafts(reserve_slot=True)
        draft_id = secrets.token_urlsafe(16)
        _queue_draft_store[draft_id] = (time.time(), normalized)
    return {"draft_id": draft_id}


@router.get("/queue-draft/{draft_id}")
def get_queue_draft(draft_id: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Retrieve a short-lived PB8 Backtest queue handoff."""
    with _DRAFT_LOCK:
        _clean_drafts()
        entry = _queue_draft_store.get(draft_id)
        if not entry:
            raise HTTPException(status_code=404, detail="Draft not found or expired")
        items = copy.deepcopy(entry[1])
    return {"items": items}


@router.get("/settings")
def get_settings(session: SessionToken = Depends(require_auth)) -> dict:
    try:
        exchange_options = get_pb8_exchange_metadata()["backtest"]
    except PB8ConfigurationError as exc:
        raise _configuration_error("Loading PB8 backtest settings", exc, 503) from exc
    settings = load_ini_section(_QUEUE_SETTINGS_SECTION)
    cpu_max = multiprocessing.cpu_count()
    return {
        "autostart": str(settings.get("autostart", "False")).lower() == "true",
        "cpu": _cpu_limit(settings),
        "cpu_max": cpu_max,
        "use_pbgui_market_data": str(settings.get("use_pbgui_market_data", "False")).lower() == "true",
        "hsl_signal_modes": ["coin", "pside", "unified"],
        "exchange_options": exchange_options,
        "hlcvs_cleanup_enabled": str(settings.get("hlcvs_cleanup_enabled", "False")).lower() == "true",
        "hlcvs_cleanup_days": _bounded_setting(settings, "hlcvs_cleanup_days", 7, 1, 365),
        "hlcvs_cleanup_interval_h": _bounded_setting(settings, "hlcvs_cleanup_interval_h", 24, 1, 168),
    }


@router.post("/settings")
def update_settings(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    updates = {}
    if "autostart" in body:
        if type(body["autostart"]) is not bool:
            raise HTTPException(status_code=422, detail="autostart must be a boolean")
        updates["autostart"] = str(body["autostart"])
    if "cpu" in body:
        if type(body["cpu"]) is not int:
            raise HTTPException(status_code=422, detail="cpu must be an integer")
        updates["cpu"] = str(max(1, min(body["cpu"], multiprocessing.cpu_count())))
    if "use_pbgui_market_data" in body:
        if type(body["use_pbgui_market_data"]) is not bool:
            raise HTTPException(status_code=422, detail="use_pbgui_market_data must be a boolean")
        updates["use_pbgui_market_data"] = str(body["use_pbgui_market_data"])
    if "hlcvs_cleanup_enabled" in body:
        if type(body["hlcvs_cleanup_enabled"]) is not bool:
            raise HTTPException(status_code=422, detail="hlcvs_cleanup_enabled must be a boolean")
        updates["hlcvs_cleanup_enabled"] = str(body["hlcvs_cleanup_enabled"])
    if "hlcvs_cleanup_days" in body:
        if type(body["hlcvs_cleanup_days"]) is not int:
            raise HTTPException(status_code=422, detail="hlcvs_cleanup_days must be an integer")
        updates["hlcvs_cleanup_days"] = str(max(1, min(body["hlcvs_cleanup_days"], 365)))
    if "hlcvs_cleanup_interval_h" in body:
        if type(body["hlcvs_cleanup_interval_h"]) is not int:
            raise HTTPException(status_code=422, detail="hlcvs_cleanup_interval_h must be an integer")
        updates["hlcvs_cleanup_interval_h"] = str(max(1, min(body["hlcvs_cleanup_interval_h"], 168)))
    save_ini_section(_QUEUE_SETTINGS_SECTION, updates)
    return {"ok": True}


@router.post("/settings/hlcvs-cleanup-now")
async def cleanup_hlcvs_now(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Run the shared settings dialog's explicit PB8 cache cleanup action."""
    days = body.get("days", 7) if isinstance(body, dict) else 7
    if type(days) is not int:
        raise HTTPException(status_code=422, detail="days must be an integer")
    try:
        return await asyncio.to_thread(_cleanup_pb8_caches, max(1, min(days, 365)))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/configs/new-config")
def new_config(session: SessionToken = Depends(require_auth)) -> dict:
    try:
        return {"config": get_pb8_template_config(), "param_status": {}}
    except PB8ConfigurationError as exc:
        raise _configuration_error("Loading PB8 template", exc, 503) from exc


@router.post("/configs/prepare")
def prepare_config(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    config = body.get("config") if isinstance(body, dict) else None
    if not isinstance(config, dict):
        raise HTTPException(status_code=400, detail="config must be an object")
    try:
        return {"config": prepare_pb8_config(config), "param_status": {}}
    except PB8ConfigurationError as exc:
        raise _configuration_error("Preparing PB8 config", exc) from exc


@router.get("/bot-params")
def get_bot_params(session: SessionToken = Depends(require_auth)) -> dict:
    """Return V8 bot-side leaf paths for the shared suite editor."""
    try:
        template = get_pb8_template_config()
        long_config = ((template.get("bot") or {}).get("long") or {})
        return {"params": [{"key": key} for key in sorted(_flatten_leaf_paths(long_config))]}
    except PB8ConfigurationError as exc:
        raise _configuration_error("Loading PB8 bot parameters", exc, 503) from exc


@router.get("/result-metrics")
def get_result_metrics(session: SessionToken = Depends(require_auth)) -> dict:
    """Return metrics accepted by the installed PB8 visibility configuration."""
    try:
        return {"metrics": get_pb8_result_metrics()}
    except PB8ConfigurationError as exc:
        raise _configuration_error("Loading PB8 result metrics", exc, 503) from exc


@router.get("/override-params")
def get_override_params(
    hsl_signal_mode: str = Query(...),
    strategy_kind: str = Query(...),
    session: SessionToken = Depends(require_auth),
) -> dict:
    """Return PB8's typed coin-override policy for the effective config context."""
    try:
        return get_pb8_coin_override_metadata(hsl_signal_mode, strategy_kind)
    except PB8ConfigurationError as exc:
        raise _configuration_error("Loading PB8 override parameters", exc, 503) from exc


@router.get("/override-config/{config_name}/{filename}")
def get_override_config(config_name: str, filename: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Read one sparse V8 override config from a managed config bundle."""
    config_name = _validate_name(config_name)
    filename = _validate_name(filename)
    if not filename.endswith(".json") or Path(filename).name != filename:
        raise HTTPException(status_code=400, detail="Invalid override filename")
    path = _safe_path(_config_file(config_name).parent / filename, _configs_dir())
    try:
        with _config_lock():
            if not path.is_file() or path.is_symlink():
                raise HTTPException(status_code=404, detail=f"Override config '{filename}' not found")
            return {"config": _read_json(path)}
    except RuntimeError as exc:
        _log(SERVICE, f"Failed to read V8 override {config_name}/{filename}: {exc}", level="WARNING")
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.put("/override-config/{config_name}/{filename}")
def save_override_config(
    config_name: str,
    filename: str,
    body: dict,
    session: SessionToken = Depends(require_auth),
) -> dict:
    """Atomically save one sparse V8 override config."""
    config_name = _validate_name(config_name)
    filename = _validate_override_filename(filename)
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="override config must be an object")
    with _config_lock():
        config_path = _config_file(config_name)
        if not config_path.is_file() or config_path.is_symlink():
            raise HTTPException(status_code=404, detail=f"Config '{config_name}' not found")
        config = load_pb8_config(config_path)
        if filename not in _override_filenames(config):
            raise HTTPException(status_code=422, detail=f"Override config is not referenced: {filename}")
        _save_config_bundle_locked(
            config_name,
            config,
            {filename: body},
            create_only=False,
            source_name=None,
            inherit_existing_overrides=True,
        )
    return {"ok": True}


@router.get("/pbgui_data_path")
def get_pbgui_data_path(session: SessionToken = Depends(require_auth)) -> dict:
    """Return the PBGui-managed market-data root used by the shared editor."""
    from backend.market.market_data import get_market_data_root_dir

    return {"path": str(get_market_data_root_dir())}


@router.post("/ohlcv-preflight")
async def get_ohlcv_preflight(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Run PB8's read-only market-data readiness check for a V8 config."""
    config = body.get("config") if isinstance(body, dict) else None
    if not isinstance(config, dict):
        raise HTTPException(status_code=400, detail="config must be an object")
    try:
        return await build_pb8_ohlcv_preflight(config)
    except HTTPException:
        raise
    except Exception as exc:
        detail = str(exc).strip() or exc.__class__.__name__
        _log(SERVICE, f"V8 OHLCV readiness failed: {detail}", level="WARNING", meta={"traceback": traceback.format_exc()})
        status_code = 503 if isinstance(exc, PB8OhlcvUnavailableError) else 422
        raise HTTPException(status_code=status_code, detail=detail) from exc


@router.post("/ohlcv-preload")
def start_ohlcv_preload(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Start PB8's native detached OHLCV preparation for a V8 config."""
    config = body.get("config") if isinstance(body, dict) else None
    if not isinstance(config, dict):
        raise HTTPException(status_code=400, detail="config must be an object")
    try:
        return start_pb8_ohlcv_preload_job(config)
    except HTTPException:
        raise
    except Exception as exc:
        detail = str(exc).strip() or exc.__class__.__name__
        _log(SERVICE, f"V8 OHLCV preload failed: {detail}", level="WARNING", meta={"traceback": traceback.format_exc()})
        status_code = 503 if isinstance(exc, PB8OhlcvUnavailableError) else 422
        raise HTTPException(status_code=status_code, detail=detail) from exc


@router.get("/ohlcv-preload/{job_id}")
def get_ohlcv_preload(job_id: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Return one PB8 OHLCV preload job."""
    payload = get_pb8_ohlcv_preload_job(job_id)
    if payload is None:
        raise HTTPException(status_code=404, detail="OHLCV preload job not found")
    return payload


@router.delete("/ohlcv-preload/{job_id}")
def stop_ohlcv_preload(job_id: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Stop one PB8 OHLCV preload job."""
    payload = stop_pb8_ohlcv_preload_job(job_id)
    if payload is None:
        raise HTTPException(status_code=404, detail="OHLCV preload job not found")
    return payload


@router.get("/configs")
def list_configs(session: SessionToken = Depends(require_auth)) -> dict:
    configs = []
    root = _configs_dir()
    if root.is_dir() and not root.is_symlink():
        for directory in sorted(root.iterdir()):
            config_path = directory / "backtest.json"
            if not directory.is_dir() or directory.is_symlink() or not config_path.is_file() or config_path.is_symlink():
                continue
            try:
                config = _read_json(config_path)
                backtest = config.get("backtest") if isinstance(config.get("backtest"), dict) else {}
                live = config.get("live") if isinstance(config.get("live"), dict) else {}
                approved = live.get("approved_coins") if isinstance(live.get("approved_coins"), dict) else {}
                coins = set((approved.get("long") or []) + (approved.get("short") or []))
                bot = config.get("bot") if isinstance(config.get("bot"), dict) else {}
                result_count = len(list((_results_root() / directory.name).glob("**/analysis.json")))
                configs.append(
                    {
                        "name": directory.name,
                        "exchanges": backtest.get("exchanges") or [],
                        "strategy": str(live.get("strategy_kind") or "").strip(),
                        "coins": len(coins),
                        "start_date": backtest.get("start_date") or "",
                        "end_date": backtest.get("end_date") or "",
                        "starting_balance": backtest.get("starting_balance") or 0,
                        "twe_long": _bot_risk_value({"bot": bot}, "long", "total_wallet_exposure_limit"),
                        "twe_short": _bot_risk_value({"bot": bot}, "short", "total_wallet_exposure_limit"),
                        "pos_long": _bot_risk_value({"bot": bot}, "long", "n_positions"),
                        "pos_short": _bot_risk_value({"bot": bot}, "short", "n_positions"),
                        "results": result_count,
                        "modified": datetime.datetime.fromtimestamp(config_path.stat().st_mtime).isoformat(),
                    }
                )
            except Exception as exc:
                _log(SERVICE, f"Failed to list V8 config {directory.name}: {exc}", level="WARNING")
    return {"configs": configs}


@router.get("/configs/{name}")
def get_config(name: str, session: SessionToken = Depends(require_auth)) -> dict:
    name = _validate_name(name)
    path = _config_file(name)
    try:
        with _config_lock():
            if not path.is_file() or path.is_symlink():
                raise HTTPException(status_code=404, detail=f"Config '{name}' not found")
            editor_payload = load_pb8_editor_config(path, loader=load_pb8_config)
            config = editor_payload["config"]
            return {
                **editor_payload,
                "name": name,
                "config": config,
                "param_status": editor_payload.get("param_status", {}),
                "override_configs": _load_override_payloads(config, path.parent),
            }
    except PB8ConfigurationError as exc:
        raise _configuration_error(f"Loading PB8 config {name}", exc) from exc


@router.post("/configs/{name}/migrate-hsl")
def preview_hsl_migration(name: str, body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Preview the native HSL migration; the existing config remains untouched."""
    path = _config_file(_validate_name(name))
    with _config_lock():
        if not path.is_file() or path.is_symlink() or path.parent.is_symlink():
            raise HTTPException(status_code=404, detail="Config not found")
        try:
            editor_payload = load_pb8_editor_config(path, loader=load_pb8_config)
            _load_override_payloads(editor_payload["config"], path.parent)
            return preview_pb8_hsl_migration(path, body)
        except PB8ConfigurationError as exc:
            raise _configuration_error("Previewing PB8 HSL migration", exc) from exc


@router.put("/configs/{name}")
def save_config(
    name: str,
    body: dict,
    create_only: bool = False,
    source_name: Optional[str] = None,
    inherit_existing_overrides: bool = True,
    session: SessionToken = Depends(require_auth),
) -> dict:
    name = _validate_name(name)
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="config must be an object")
    bundle_request = "override_configs" in body
    config = body.get("config") if bundle_request else body
    override_payloads = body.get("override_configs") if bundle_request else {}
    migration_report = body.get("migration_report") if bundle_request else None
    if not isinstance(config, dict):
        raise HTTPException(status_code=400, detail="config must be an object")
    if migration_report is not None and not isinstance(migration_report, dict):
        raise HTTPException(status_code=422, detail="migration_report must be an object")
    try:
        with _config_lock():
            prepared = _save_config_bundle_locked(
                name,
                config,
                override_payloads,
                create_only=create_only,
                source_name=source_name,
                inherit_existing_overrides=inherit_existing_overrides,
                migration_report=migration_report,
            )
        return {"ok": True, "name": name, "config": prepared}
    except PB8ConfigurationError as exc:
        raise _configuration_error(f"Saving PB8 config {name}", exc) from exc


@router.delete("/configs/{name}")
def delete_config(name: str, remove_results: bool = False, session: SessionToken = Depends(require_auth)) -> dict:
    name = _validate_name(name)
    target = _configs_dir() / name
    with _config_lock():
        if not target.is_dir() or target.is_symlink():
            raise HTTPException(status_code=404, detail=f"Config '{name}' not found")
        rmtree(target)
    if remove_results:
        results_dir = _safe_path(_results_root() / name, _results_root())
        if results_dir.is_dir() and not results_dir.is_symlink():
            rmtree(results_dir)
    return {"ok": True}


def _unified_hsl_run_review(source: dict, intermediate: dict, report: dict) -> dict | None:
    """Propose the sole active HSL policy for review after native V7 conversion."""
    bot = intermediate.get("bot", {})
    if intermediate.get("live", {}).get("hsl_signal_mode") != "unified" or "hsl" in bot:
        return None
    sides = ("long", "short")
    active = [side for side in sides if bot.get(side, {}).get("hsl", {}).get("enabled") is True]
    if len(active) == 2:
        if (source.get("live", {}).get("hsl_position_during_cooldown_policy") != "panic"
                or any(source.get("bot", {}).get(side, {}).get("hsl_enabled") is not True
                       or bot[side]["hsl"].get("restart_after_red_policy") != "always" for side in sides)):
            return None
        # PB7 can apply two policies to one signal. PB8 has just one portfolio policy.
        # Preserve both sets of thresholds in a review-only per-side draft.
        candidate = copy.deepcopy(intermediate)
        candidate["live"]["hsl_signal_mode"] = "pside"
        for scope in sides:
            key = f"bot.{scope}.hsl_no_restart_drawdown_threshold"
            fixed = candidate.get("optimize", {}).get("fixed_runtime_overrides", {})
            if fixed.get(key, 1) != 1 or source["bot"][scope].get("hsl_no_restart_drawdown_threshold") != 1:
                return None
            fixed.pop(key, None)
        prepared = prepare_pb8_config(candidate)
        report.setdefault("manual_review_fields", []).append("live.hsl_signal_mode")
        report.setdefault("warnings", []).append(
            "Two independent HSL policies now use side-specific signals instead of shared equity. "
            "Review both stops and restart policies before saving.")
        report["canonical_validation"] = {"status": "ok"}
        report["manual_review_required"] = True
        report["status"] = "manual_review_required"
        return prepared
    if len(active) != 1:
        return None
    side = active[0]
    legacy = source.get("bot", {}).get(side, {})
    if (legacy.get("hsl_enabled") is not True
            or legacy.get("hsl_no_restart_drawdown_threshold") != 1
            or source.get("live", {}).get("hsl_position_during_cooldown_policy") != "panic"):
        return None
    candidate = copy.deepcopy(intermediate)
    portfolio = candidate["bot"]["hsl"] = copy.deepcopy(bot[side]["hsl"])
    if portfolio.get("restart_after_red_policy") != "always":
        return None
    optimize = candidate.get("optimize", {})
    fixed = optimize.get("fixed_runtime_overrides", {})
    for scope in sides:
        key = f"bot.{scope}.hsl_no_restart_drawdown_threshold"
        if key in fixed and fixed[key] != 1:
            return None
        fixed.pop(key, None)
        optimize.get("bounds", {}).get(scope, {}).pop("hsl", None)
    prepared = prepare_pb8_config(candidate)
    report["canonical_validation"] = {"status": "ok"}
    report["status"] = "manual_review_required"
    report["manual_review_required"] = True
    report.setdefault("manual_review_fields", []).append("live.hsl_signal_mode")
    report.setdefault("warnings", []).append(
        f"Review the unified portfolio HSL proposed from {side} with restart policy 'always'. "
        "Inactive side HSL bounds and retired restart overrides were omitted from this Run draft."
    )
    return prepared


@router.post("/migrate-v7")
def migrate_v7(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Prepare an unsaved editor draft through the selected native converter."""
    target = body.get("target_version", "v8")
    if target == "v8":
        return _convert_v7(body)
    if target != "v9" or body.get("source_type") != "run_config":
        raise HTTPException(422, "Choose a V7 Run config for a V9 draft")
    from api import backtest_v9, v9_instances, pb9_migration
    from backend.ai.ai_strategy_study import _migrate
    from backend.pb9.pb9_config import PB9ConfigError

    preview = {}
    document = _convert_v7(dict(body, allow_manual_review_output=True), run_preview=preview)
    if preview["original"].get("live", {}).get("user") != body["source_name"]:
        raise HTTPException(409, "Run account mismatch")
    try:
        seed, _ = _migrate(pb9_migration._clean(document))
        seed["live"]["account"]["user"] = v9_instances._validate_name(body["source_name"])
        seed["pbgui"] = _run_draft_metadata(preview["original"])
        prepared = v9_instances._prepare(seed, backtest_v9.PB9CancelSignal())
    except PB9ConfigError as exc:
        raise v9_instances._native_http_error(exc) from exc
    message = ("Disabled preview only. PB9 approximates the V7 grid with trailing martingale. "
               "Review entries, exits, coin selection, overrides, exposure and HSL before saving. "
               "Retired optimizer metrics are omitted.")
    if preview["review"]:
        message += " " + preview["review"]
    draft_id = v9_instances._store_draft({
        "config": prepared, "param_status": {}, "override_configs": {},
        "migration_report": {"manual_review_required": True, "target_version": "v9"},
        "migration_message": message,
    })
    return {"ok": True, "draft_id": draft_id, "editor": "run", "review_required": True}


def _run_draft_metadata(original):
    """Keep only coin filters, never a live host, version or rollout state."""
    gui = original.get("pbgui", {})
    return dict({k: copy.deepcopy(gui[k]) for k in (
        "market_cap", "vol_mcap", "tags", "only_cpt", "notices_ignore", "dynamic_ignore"
    ) if k in gui}, enabled_on="disabled")


def _contains_hsl(value):
    """Reject HSL overrides even when nested inside a per-coin patch."""
    return isinstance(value, dict) and any(
        "hsl" in key.lower() or _contains_hsl(child) for key, child in value.items())


def _prepare_disabled_study_hsl(candidate: dict) -> bool:
    """Normalize only a disposable PB7 study input with both stops explicitly off."""
    bot = candidate.get("bot", {})
    sides = ("long", "short")
    if (_contains_hsl(candidate.get("coin_overrides")) or "hsl" in bot
            or any(bot.get(side, {}).get("hsl_enabled") is not False
                   or "hsl" in bot.get(side, {}) for side in sides)):
        return False
    optimize = candidate.get("optimize", {})
    fixed = optimize.get("fixed_runtime_overrides", {})
    retired = {f"bot.{side}.hsl_no_restart_drawdown_threshold" for side in sides}
    if (not isinstance(fixed, dict)
            or any("hsl" in key and key not in retired for key in fixed)
            or any("hsl" in str(key) for key in optimize.get("enable_overrides", []))):
        return False
    live = candidate.get("live", {})
    # Unified mode requires a portfolio policy that PB7 never supplied.
    # Represent the two disabled sides directly instead of inventing one.
    if live.get("hsl_signal_mode") == "unified":
        live["hsl_signal_mode"] = "pside"
    live.pop("hsl_position_during_cooldown_policy", None)
    for side in sides:
        for key in ("hsl_no_restart_drawdown_threshold", "hsl_orange_tier_mode", "hsl_tier_ratios"):
            bot[side].pop(key, None)
    for key in retired:
        fixed.pop(key, None)
    return True


def _resolve_run_coins(candidate, exchange):
    """Resolve legacy contract names only on an unambiguous local linear market."""
    from backend.market.market_symbol_mapping import disambiguate_multiplier_market_coins

    names, aliases = set(), {}
    venues = [exchange] if exchange else ["bybit", "binance", "hyperliquid"]
    for exchange in venues:
        if not exchange or not re.fullmatch(r"[a-z0-9_]+", exchange):
            continue
        path = PBGDIR / "data" / "coindata" / exchange / "mapping.json"
        if not path.is_file():
            continue
        try:
            rows = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, OSError) as exc:
            raise HTTPException(422, "Cannot read exchange mapping") from exc
        quote = "USDC" if exchange == "hyperliquid" else "USDT"
        for row in disambiguate_multiplier_market_coins(rows):
            if not (row.get("swap") and row.get("linear", True) and row.get("quote") == quote and row.get("coin")):
                continue
            coin = row["coin"].upper()
            names.add(coin)
            base = str(row.get("ccxt_symbol") or "").split("/")[0].upper()
            for alias in (str(row.get("symbol") or "").upper(), base + quote, coin + quote):
                if alias and not alias.isdecimal():
                    aliases.setdefault(alias, set()).add(coin)

    def resolve(value):
        """Never reinterpret a native ticker that already exists."""
        key = value.upper()
        matches = aliases.get(key, set())
        return next(iter(matches)) if key not in names and len(matches) == 1 else value

    for field in ("approved_coins", "ignored_coins"):
        selection = candidate["live"].get(field)
        groups = selection.values() if isinstance(selection, dict) else [selection]
        for group in groups:
            if isinstance(group, list):
                group[:] = list(dict.fromkeys(map(resolve, group)))
    overrides = candidate.get("coin_overrides") or {}
    resolved = {resolve(key): patch for key, patch in overrides.items()}
    if len(resolved) != len(overrides):
        raise HTTPException(422, "Ambiguous duplicate coin overrides")
    if overrides:
        candidate["coin_overrides"] = resolved


def _normalized_v7_run(raw, directory):
    """Resolve legacy PB7 fields and local override precedence on a disposable copy."""
    from backend.pb7.pb7_config import prepare_pb7_config_dict

    data = copy.deepcopy(raw)
    live = data["live"]
    live.pop("base_config_path", None)
    for key in ("approved_coins", "ignored_coins"):
        if isinstance(live.get(key), str) and live[key].lower() not in ("", "all"):
            raise HTTPException(422, "Resolve external coin lists before migration")
    if any("-lc" in str(flag) for flag in (live.get("coin_flags") or {}).values()):
        raise HTTPException(422, "Resolve legacy external coin flags before migration")
    if _contains_hsl(data.get("coin_overrides")):
        raise HTTPException(422, "Review per-coin HSL overrides before migration")
    files = {}
    for filename in _override_filenames(data):
        path = _safe_path(directory / filename, directory)
        if not path.is_file() or (directory / filename).is_symlink():
            raise HTTPException(422, "Missing or unsafe PB7 override")
        extra = _read_json(path)
        if extra.get("coin_overrides") or extra.get("live", {}).get("coin_flags"):
            raise HTTPException(422, "Nested PB7 override files require review")
        files[filename] = extra
    candidate = prepare_pb7_config_dict(data)
    if candidate.get("coin_overrides"):
        from config.overrides import parse_overrides

        def load_local(config, coin):
            """Never allow the native loader to search outside this Run bundle."""
            filename = config["coin_overrides"][coin].get("override_config_path")
            if not filename:
                return {}
            extra = files[_validate_override_filename(filename)]
            return prepare_pb7_config_dict(extra) if "backtest" in extra else extra

        candidate = parse_overrides(candidate, verbose=False, override_loader=load_local,
                                    symbol_normalizer=lambda symbol: symbol)
        candidate["live"].pop("coin_flags", None)
    from api.v8_instances import _user_exchange_map
    exchange = _user_exchange_map().get(directory.name)
    _resolve_run_coins(candidate, exchange)
    return candidate


def _convert_v7(body, *, study_source=None, infer_result_fees=True, run_preview=None, study_coin_age=None):
    """Use the same official migration and review gates for drafts and AI studies.

    Studies that retest the original must not pin the fees of its old venue on the candidate only.
    """
    source, source_root, source_type = _v7_migration_source(body)
    source_name = _validate_name(str(body.get("source_name") or ""))
    target_name = _validate_name(str(body.get("target_name") or f"{source_name}_v8"))
    allow_manual_review = body.get("allow_manual_review_output", False)
    if type(allow_manual_review) is not bool:
        raise HTTPException(status_code=422, detail="allow_manual_review_output must be a boolean")
    stage_dir = _safe_path(_configs_dir() / f".migrate-{uuid.uuid4().hex}", _configs_dir())
    try:
        with _config_lock():
            stage_dir.mkdir(parents=True)
            output = stage_dir / "backtest.json"
            source_payload = _read_json(source)
            if study_source is not None and source_payload != study_source:
                raise HTTPException(409, "Migration source changed")
            full_run = source_type == "run_config" and all(
                "n_positions" in source_payload.get("bot", {}).get(side, {}) for side in ("long", "short"))
            if full_run:
                source_payload = _normalized_v7_run(source_payload, source.parent)
            migration_payload, source_adjustments = _sanitize_v7_migration_payload(source_payload, source_type)
            disabled_hsl = False
            if study_source is not None or full_run:
                disabled_hsl = _prepare_disabled_study_hsl(migration_payload)
                # Retired standalone metadata is removed from the disposable input only.
                backtest = migration_payload.get("backtest", {})
                legacy_suite = backtest.get("suite")
                if isinstance(legacy_suite, dict) and legacy_suite.get("enabled") is False:
                    backtest.pop("suite")
                bounds = migration_payload.get("optimize", {}).get("bounds", {})
                for side in ("long", "short"):
                    bounds.pop(f"{side}_filter_volatility_drop_pct", None)
            legacy_churn_plan = None
            if source_type == "run_config":
                try:
                    migration_payload, legacy_churn_plan, churn_adjustments = extract_legacy_churn_gate(
                        migration_payload
                    )
                except ValueError as exc:
                    raise HTTPException(status_code=422, detail=str(exc)) from exc
                source_adjustments.extend(churn_adjustments)
            result_fee_adjustments = []
            if source_type == "backtest_result" and infer_result_fees:
                result_fee_adjustments = _apply_result_effective_fees(
                    migration_payload,
                    source.parent,
                    source_root,
                )
            migration_source = stage_dir / ".source-v7.json"
            atomic_write_json(migration_source, migration_payload)
            _copy_override_files(source_payload, source.parent, stage_dir, source_root)
            result = migrate_pb7_config(
                migration_source,
                output,
                allow_manual_review_output=allow_manual_review,
                run_hsl_review=source_type == "run_config" and allow_manual_review,
            )
            report = result.get("report") if isinstance(result.get("report"), dict) else {}
            report = copy.deepcopy(report)
            if source_adjustments:
                report["pbgui_source_adjustments"] = source_adjustments
            if result_fee_adjustments:
                report["pbgui_result_fee_adjustments"] = result_fee_adjustments
            config = result.get("config")
            intermediate = result.get("unified_hsl_intermediate")
            run_review = False
            if (source_type == "run_config" and allow_manual_review and config is None
                    and isinstance(intermediate, dict)):
                config = _unified_hsl_run_review(migration_payload, intermediate, report)
                run_review = config is not None
            if isinstance(config, dict) and legacy_churn_plan is not None:
                config = prepare_pb8_config(apply_legacy_churn_gate(config, legacy_churn_plan))
            if isinstance(config, dict):
                # Only a choice bound to a result study resolves PBGui's extra age decision.
                age_chosen = (study_source is not None and source_type == "backtest_result"
                              and study_coin_age in ("keep", "zero"))
                config, report = postprocess_v7_migration(
                    migration_payload,
                    config,
                    report,
                    require_minimum_coin_age_review=(
                        source_type in {"backtest_config", "backtest_result"} and not age_chosen),
                )
                if age_chosen and study_coin_age == "zero":
                    config.setdefault("live", {})["minimum_coin_age_days"] = 0.0
                enable_overrides = (config.get("optimize") or {}).get("enable_overrides")
                if enable_overrides:
                    validate_pb8_optimizer_overrides(config, base_config_path=str(output.resolve()))
            review_report, review_values = _migration_review_payload(report, migration_payload, source_type)
            unresolved = review_report.get("manual_review_fields") or review_report.get("dropped_unsupported_fields")
            if disabled_hsl and isinstance(config, dict) and (
                config.get("live", {}).get("hsl_signal_mode") == "unified"
                or any(config.get("bot", {}).get(side, {}).get("hsl", {}).get("enabled") is not False
                       for side in ("long", "short"))
            ):
                raise HTTPException(422, "PB8 migration did not confirm disabled HSL on both sides")
            if run_preview is not None and isinstance(config, dict) and (report.get("output_written") or run_review):
                if _load_override_payloads(config, stage_dir):
                    raise HTTPException(422, "Resolve external overrides before PB9 migration")
                fields = review_report.get("manual_review_fields") or []
                if (review_report.get("dropped_unsupported_fields") or
                        (unresolved and (not run_review or any(not re.fullmatch(
                            r"live\.hsl_(signal_mode|position_during_cooldown_policy)|"
                            r"bot\.(long|short)\.hsl_(no_restart_drawdown_threshold|orange_tier_mode|tier_ratios)",
                            field) for field in fields)))):
                    raise HTTPException(422, "Resolve unsupported fields in the PB8 Run preview first")
                review = ""
                if run_review:
                    review = ("Review HSL. Both sides now use separate equity signals and restart automatically."
                              if config["live"]["hsl_signal_mode"] == "pside" else
                              "Review portfolio HSL. Automatic restart replaces the legacy 100% stop.")
                run_preview.update(original=source_payload, review=review)
                rmtree(stage_dir, ignore_errors=True)
                return config
            if run_preview is not None:
                raise HTTPException(422, "PB8 did not produce a validated Run preview")
            if full_run and study_source is None and isinstance(config, dict):
                config["pbgui"] = _run_draft_metadata(source_payload)
            if not report.get("output_written") or not isinstance(config, dict) or unresolved:
                message = "Migration requires manual review"
                fields = review_report.get("manual_review_fields") or review_report.get("dropped_unsupported_fields") or []
                if study_source is not None:
                    message = f"PB7 to PB8 migration of {source_name} requires manual review"
                    fields = fields or report.get("manual_review_fields") or report.get("dropped_unsupported_fields") or []
                    if not fields:
                        message += ". PB8 returned no valid config. Check the PB8 conversion preview."
                if fields:
                    message += ": " + "; ".join(str(item) for item in fields[:5])
                if run_review and config["live"]["hsl_signal_mode"] == "unified":
                    message = ("Review unified portfolio HSL before saving. Restart 'always' replaces "
                               "the V7 stop at 100% drawdown. " + message)
                if run_review and config["live"]["hsl_signal_mode"] == "pside":
                    message = "Review both HSL policies. They now use separate equity signals. " + message
                if allow_manual_review and (report.get("output_written") or run_review) and isinstance(config, dict):
                    migration_source.unlink(missing_ok=True)
                    override_payloads = _load_override_payloads(config, stage_dir)
                    review_config, param_status = _migration_review_config(
                        _normalize_config(config, target_name),
                        review_values,
                    )
                    if source_type == "run_config":
                        draft = store_v8_editor_draft(
                            review_config,
                            override_payloads,
                            param_status=param_status,
                            migration_report=review_report,
                            migration_review_values=review_values,
                            migration_message=message,
                        )
                        draft_id = draft["draft_id"]
                        editor = "run"
                    else:
                        with _DRAFT_LOCK:
                            _clean_drafts(reserve_slot=True)
                            draft_id = secrets.token_urlsafe(16)
                            _opt_draft_store[draft_id] = (
                                time.time(),
                                {
                                    "config": review_config,
                                    "override_configs": override_payloads,
                                    "param_status": param_status,
                                    "migration_report": review_report,
                                    "migration_review_values": review_values,
                                    "migration_message": message,
                                },
                            )
                        editor = "backtest"
                    rmtree(stage_dir, ignore_errors=True)
                    return {
                        "ok": False,
                        "review_required": True,
                        "draft_id": draft_id,
                        "name": target_name,
                        "editor": editor,
                        "message": message,
                        "report": review_report,
                    }
                raise HTTPException(
                    status_code=422,
                    detail={"code": "migration_manual_review", "message": message, "report": review_report},
                )
            if study_source is not None:
                if _load_override_payloads(config, stage_dir):
                    raise HTTPException(422, "External overrides require manual migration")
                rmtree(stage_dir, ignore_errors=True)
                return config
            report = _successful_migration_report(report, review_report)
            migration_source.unlink(missing_ok=True)
            if source_type == "run_config":
                override_payloads = _load_override_payloads(config, stage_dir)
                draft = store_v8_editor_draft(
                    config,
                    override_payloads,
                    migration_report=report,
                )
                rmtree(stage_dir, ignore_errors=True)
                return {
                    "ok": True,
                    "review_required": False,
                    "draft_id": draft["draft_id"],
                    "name": target_name,
                    "editor": "run",
                    "report": report,
                }
            override_payloads = _load_override_payloads(config, stage_dir)
            with _DRAFT_LOCK:
                _clean_drafts(reserve_slot=True)
                draft_id = secrets.token_urlsafe(16)
                _opt_draft_store[draft_id] = (
                    time.time(),
                    {
                        "config": _normalize_config(config, target_name),
                        "override_configs": override_payloads,
                        "migration_report": report,
                    },
                )
            rmtree(stage_dir, ignore_errors=True)
        _log(SERVICE, f"Prepared V8 Backtest draft from V7 {source_type} {source_name}", level="INFO")
        return {
            "ok": True,
            "review_required": False,
            "draft_id": draft_id,
            "name": target_name,
            "editor": "backtest",
            "report": report,
        }
    except HTTPException:
        rmtree(stage_dir, ignore_errors=True)
        raise
    except PB8ConfigurationError as exc:
        rmtree(stage_dir, ignore_errors=True)
        raise _configuration_error(f"Migrating V7 config {source_name}", exc) from exc
    except Exception as exc:
        rmtree(stage_dir, ignore_errors=True)
        _log(
            SERVICE,
            f"V7 to V8 migration failed for {source_name}: {exc}",
            level="ERROR",
            meta={"traceback": traceback.format_exc()},
        )
        raise HTTPException(status_code=500, detail="V7 to V8 migration failed") from exc


@router.get("/queue")
def get_queue(session: SessionToken = Depends(require_auth)) -> dict:
    return {"items": [row for row in _load_queue() if not row.get("loop_id")]}


_ws_clients: set[WebSocket] = set()
_ws_snapshot_lock = asyncio.Lock()
_ws_snapshot: Optional[dict] = None
_ws_snapshot_until = 0.0
_WS_ACTIVE_INTERVAL_S = 3.0
_WS_IDLE_INTERVAL_S = 8.0


def _queue_ws_payload() -> dict:
    """Build one queue_update message from a single queue scan."""
    items = _load_queue()
    settings = load_ini_section(_QUEUE_SETTINGS_SECTION)
    return {
        "type": "queue_update",
        "items": [row for row in items if not row.get("loop_id")],
        "settings": {
            "autostart": str(settings.get("autostart", "False")).lower() == "true",
            "cpu": _cpu_limit(settings),
            "use_pbgui_market_data": str(settings.get("use_pbgui_market_data", "False")).lower() == "true",
            "hlcvs_cleanup_enabled": str(settings.get("hlcvs_cleanup_enabled", "False")).lower() == "true",
            "hlcvs_cleanup_days": _bounded_setting(settings, "hlcvs_cleanup_days", 7, 1, 365),
            "hlcvs_cleanup_interval_h": _bounded_setting(settings, "hlcvs_cleanup_interval_h", 24, 1, 168),
        },
    }


def _queue_ws_interval(payload: dict) -> float:
    """Poll quickly only while jobs run or autostart can pick up queued work."""
    items = payload["items"]
    if any(item.get("status") == "running" for item in items):
        return _WS_ACTIVE_INTERVAL_S
    if payload["settings"]["autostart"] and any(item.get("status") == "queued" for item in items):
        return _WS_ACTIVE_INTERVAL_S
    return _WS_IDLE_INTERVAL_S


async def _queue_ws_snapshot(force: bool = False) -> dict:
    """Share one bounded queue scan across all Backtest WebSocket clients."""
    global _ws_snapshot, _ws_snapshot_until
    async with _ws_snapshot_lock:
        if not force and _ws_snapshot is not None and time.monotonic() < _ws_snapshot_until:
            return _ws_snapshot
        scan = asyncio.create_task(asyncio.to_thread(_queue_ws_payload))
        try:
            payload = await asyncio.shield(scan)
        except asyncio.CancelledError:
            await asyncio.gather(scan, return_exceptions=True)
            raise
        _ws_snapshot = payload
        _ws_snapshot_until = time.monotonic() + _queue_ws_interval(payload)
        return payload


def _apply_ws_client_message(raw: str, hidden: bool) -> tuple[bool, bool]:
    """Return (hidden, force_refresh) after one client control message."""
    try:
        message = json.loads(raw)
    except (TypeError, ValueError):
        return hidden, False
    if not isinstance(message, dict):
        return hidden, False
    if message.get("type") == "visibility":
        return bool(message.get("hidden")), False
    return hidden, message.get("type") == "refresh"


@router.websocket("/ws/bt8")
@router.websocket("/ws/bt7")
async def ws_backtest(websocket: WebSocket) -> None:
    """Push changed V8 queue state only, sharing scans and pausing for hidden tabs."""
    global _ws_snapshot, _ws_snapshot_until
    if await authenticate_websocket(websocket) is None:
        return
    _ws_clients.add(websocket)
    last_payload = None
    hidden = False
    force = False
    try:
        while True:
            timeout = None
            if not hidden:
                payload = await _queue_ws_snapshot(force=force)
                force = False
                if payload != last_payload:
                    await websocket.send_json(payload)
                    last_payload = payload
                timeout = _queue_ws_interval(payload)
            try:
                raw = await asyncio.wait_for(websocket.receive_text(), timeout=timeout)
            except asyncio.TimeoutError:
                continue
            hidden, force = _apply_ws_client_message(raw, hidden)
    except (WebSocketDisconnect, RuntimeError):
        return
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        _log(SERVICE, f"V8 queue WebSocket failed: {exc}", level="WARNING")
    finally:
        _ws_clients.discard(websocket)
        if not _ws_clients:
            _ws_snapshot = None
            _ws_snapshot_until = 0.0


def _write_queue_snapshot(config, config_path, supplied_overrides, snapshot):
    """Validate the same config and override bundle for ordinary and Loop jobs."""
    referenced = _override_filenames(config)
    for override_filename in referenced:
        destination = _safe_path(snapshot.parent / override_filename, snapshot.parent)
        if override_filename in supplied_overrides:
            atomic_write_json(destination, supplied_overrides[override_filename])
        elif config_path.parent.is_dir():
            source = _safe_path(config_path.parent / override_filename, _configs_dir())
            if not source.is_file() or source.is_symlink():
                raise HTTPException(status_code=422, detail=f"Override config not found: {override_filename}")
            shutil.copy2(source, destination)
        else:
            raise HTTPException(status_code=422, detail=f"Override config not supplied: {override_filename}")
    if set(supplied_overrides) != referenced and supplied_overrides:
        raise HTTPException(status_code=422, detail="Every referenced override config must be supplied")
    save_prepared_pb8_config(config, snapshot)
    if referenced:
        validate_pb8_override_bundle(snapshot)


def _enqueue_loop(body, identity):
    """Validate independent inline Loop snapshots outside the shared queue lock."""
    from backend.loops.loop_backtest_queue import enqueue_snapshot
    name = _validate_name(body["name"])
    config_path = _config_file(name)

    def build(filename, stage):
        """Prepare a self-contained bundle without reading other jobs or saved presets."""
        try:
            config = prepare_pb8_config(_normalize_config(body["config"], name), base_config_path=str(config_path))
            overrides = _validate_override_payloads(config, body.get("override_configs") or {})
            if set(overrides) != _override_filenames(config):
                raise HTTPException(422, "Loop snapshot requires all referenced overrides")
            _write_queue_snapshot(config, config_path, overrides, stage / "backtest.json")
            return {"name": name, "exchange": config["backtest"].get("exchanges") or [],
                    "config_snapshot": config, "created_at": time.time()}
        except PB8ConfigurationError as exc:
            raise _configuration_error(f"Snapshotting PB8 config {name}", exc) from exc

    def publish(filename, stage, payload):
        """Publish ownership together with the first visible queue record."""
        destination = _snapshot_file(filename).parent
        destination.parent.mkdir(parents=True, exist_ok=True)
        if _pid_file(filename).exists() or _state_file(filename).exists():
            raise HTTPException(409, "Backtest still has process evidence")
        _publish_config_bundle(stage, destination)
        atomic_write_json(_queue_file(filename), payload)

    return enqueue_snapshot("v8", identity, body["operation_id"], path_for=_queue_file,
                            lock=_queue_lock, read=_read_json, build=build, publish=publish)


@router.post("/queue")
def add_to_queue(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    name = _validate_name(str(body.get("name") or ""))
    operation_id = str(body.get("operation_id") or "").strip()
    if operation_id:
        operation_id = _validate_name(operation_id)
    config_path = _config_file(name)
    filename = str(uuid.uuid4())
    with _queue_lock():
        if operation_id:
            for path in _queue_dir().glob("*.json"):
                try:
                    existing = _read_json(path)
                except RuntimeError:
                    continue
                if existing.get("operation_id") == operation_id:
                    return {"ok": True, "filename": str(existing.get("filename") or path.stem), "idempotent": True}
        with _config_lock():
            try:
                provided = body.get("config") if isinstance(body, dict) else None
                if provided is not None and not isinstance(provided, dict):
                    raise HTTPException(status_code=400, detail="config must be an object")
                if isinstance(provided, dict):
                    config = prepare_pb8_config(_normalize_config(provided, name), base_config_path=str(config_path))
                    supplied_overrides = _validate_override_payloads(config, body.get("override_configs") or {})
                else:
                    if not config_path.is_file() or config_path.is_symlink():
                        raise HTTPException(status_code=404, detail=f"Config '{name}' not found")
                    config = _normalize_config(load_pb8_config(config_path), name)
                    supplied_overrides = {}
                backtest = config.get("backtest") if isinstance(config.get("backtest"), dict) else {}
                payload = {
                    "name": name,
                    "filename": filename,
                    "exchange": backtest.get("exchanges") or [],
                    "config_snapshot": config,
                    "created_at": time.time(),
                }
                if operation_id:
                    payload["operation_id"] = operation_id
                if isinstance(body.get("use_pbgui_market_data"), bool):
                    payload["use_pbgui_market_data"] = body["use_pbgui_market_data"]
                _queue_dir().mkdir(parents=True, exist_ok=True)
                snapshot = _snapshot_file(filename)
                snapshot.parent.mkdir(parents=True, exist_ok=True)
                _write_queue_snapshot(config, config_path, supplied_overrides, snapshot)
                atomic_write_json(_queue_file(filename), payload)
            except PB8ConfigurationError as exc:
                rmtree(_snapshot_file(filename).parent, ignore_errors=True)
                raise _configuration_error(f"Snapshotting PB8 config {name}", exc) from exc
            except Exception:
                rmtree(_snapshot_file(filename).parent, ignore_errors=True)
                raise
    return {"ok": True, "filename": filename}


_batch_submitter = BacktestQueueBatches(
    _queue_dir() / "batches",
    lambda item: add_to_queue(item, session=None),
)


@router.get("/queue/batches")
def list_queue_batches(session: SessionToken = Depends(require_auth)) -> dict:
    """Show this user's recent server-side queue submission progress."""
    return {"batches": _batch_submitter.list_for_owner(session.user_id)}


@router.post("/queue/batches")
def submit_queue_batch(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Accept one bounded durable command for all PB8 backtest jobs."""
    items = body.get("items") if isinstance(body, dict) else None
    if not isinstance(items, list) or not 1 <= len(items) <= 256:
        raise HTTPException(status_code=422, detail="Provide 1 to 256 backtest jobs")
    for item in items:
        if not isinstance(item, dict):
            raise HTTPException(status_code=422, detail="Each backtest job must be an object")
        _validate_name(str(item.get("name") or ""))
        if not isinstance(item.get("config"), dict) or not isinstance(item.get("override_configs", {}), dict):
            raise HTTPException(status_code=422, detail="Invalid backtest config or overrides")
        operation_id = item.get("operation_id")
        if operation_id is not None:
            _validate_name(str(operation_id))
    try:
        return _batch_submitter.submit(session.user_id, items)
    except ValueError as exc:
        raise HTTPException(status_code=413, detail=str(exc)) from exc


@router.post("/queue/batches/{batch_id}/retry")
def retry_queue_batch(batch_id: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Resume an errored server batch without duplicating confirmed jobs."""
    try:
        parsed = uuid.UUID(batch_id)
        if str(parsed) != batch_id:
            raise ValueError
        return _batch_submitter.retry(session.user_id, batch_id)
    except (KeyError, ValueError) as exc:
        raise HTTPException(status_code=404, detail="Backtest batch not found") from exc


@router.post("/queue/{filename}/start")
def start_queue_item(filename: str, session: SessionToken = Depends(require_auth)) -> dict:
    _worker.launch(_validate_name(filename))
    return {"ok": True}


@router.post("/queue/{filename}/restart")
def restart_queue_item(filename: str, session: SessionToken = Depends(require_auth)) -> dict:
    filename = _validate_name(filename)
    with _queue_lock():
        path = _queue_file(filename)
        if not path.is_file():
            raise HTTPException(status_code=404, detail="Queue item not found")
        data = _read_json(path)
        if data.get("loop_id"):
            raise HTTPException(status_code=409, detail="Loop backtests are scheduled and counted by their owning loop; manual restart is unavailable")
        _terminate_verified(filename)
        data.pop("started_at", None)
        data.pop("status_override", None)
        atomic_write_json(path, data)
        _state_file(filename).unlink(missing_ok=True)
        _launch_ready_file(filename).unlink(missing_ok=True)
        _worker._launch_locked(filename, restart=True)
    return {"ok": True}


@router.post("/queue/{filename}/stop")
def stop_queue_item(filename: str, session: SessionToken = Depends(require_auth)) -> dict:
    filename = _validate_name(filename)
    with _queue_lock():
        path = _queue_file(filename)
        if not path.is_file():
            raise HTTPException(status_code=404, detail="Queue item not found")
        _terminate_verified(filename)
        data = _read_json(path)
        data["status_override"] = "stopped"
        atomic_write_json(path, data)
    return {"ok": True}


@router.delete("/queue/{filename}")
def delete_queue_item(filename: str, session: SessionToken = Depends(require_auth)) -> dict:
    filename = _validate_name(filename)
    with _queue_lock():
        _delete_queue_item_locked(filename)
    return {"ok": True}


def _delete_queue_item_locked(filename: str) -> None:
    """Delete one queue item while the caller holds the queue lock."""
    if not _queue_file(filename).is_file():
        raise HTTPException(status_code=404, detail="Queue item not found")
    _terminate_verified(filename)
    _queue_file(filename).unlink(missing_ok=True)
    _pid_file(filename).unlink(missing_ok=True)
    _state_file(filename).unlink(missing_ok=True)
    rmtree(_snapshot_file(filename).parent, ignore_errors=True)
    _safe_path(_log_dir() / f"{filename}.log", _log_dir()).unlink(missing_ok=True)


@router.post("/queue/clear-finished")
def clear_finished(session: SessionToken = Depends(require_auth)) -> dict:
    removed = 0
    with _queue_lock():
        for item in _load_queue():
            if item.get("loop_id"):
                continue
            if item["status"] not in {"complete", "error", "stopped"}:
                continue
            current = _queue_item(_queue_file(item["filename"]))
            if current["status"] in {"complete", "error", "stopped"}:
                _delete_queue_item_locked(item["filename"])
                removed += 1
    return {"ok": True, "removed": removed}


@router.get("/queue/{filename}/log")
def queue_log(filename: str, session: SessionToken = Depends(require_auth)) -> dict:
    filename = _validate_name(filename)
    path = _safe_path(_log_dir() / f"{filename}.log", _log_dir())
    if not path.is_file():
        return {"exists": False, "log": ""}
    try:
        with path.open("rb") as handle:
            handle.seek(0, 2)
            handle.seek(max(0, handle.tell() - 100 * 1024))
            content = handle.read().decode("utf-8", errors="replace")
    except OSError as exc:
        _log(SERVICE, f"Failed to read V8 queue log {filename}: {exc}", level="WARNING")
        raise HTTPException(status_code=500, detail=f"Failed to read log: {exc}") from exc
    return {"exists": True, "log": content}


@router.get("/results")
def get_results(
    name: Optional[str] = None,
    offset: int = 0,
    limit: int = 0,
    session: SessionToken = Depends(require_auth),
    snapshot: str = '',
) -> dict:
    if offset < 0 or limit < 0 or limit > 100:
        raise HTTPException(status_code=422, detail="offset must be non-negative and limit must be between 0 and 100")
    started = time.monotonic()
    if offset == 0:
        _log(SERVICE, 'Backtest result discovery started', meta={'limit': limit})
    paths, snapshot = _result_page_paths(name, snapshot, session)
    if offset == 0:
        _log(SERVICE, 'Backtest result discovery complete',
             meta={'duration_seconds': round(time.monotonic() - started, 3), 'results': len(paths)})
    page_paths = paths[offset:] if limit == 0 else paths[offset : offset + limit]
    next_offset = offset + len(page_paths)
    warm = {}
    if _result_discovery_worker is not None and 0 < limit <= 100:
        try:
            warm = _result_discovery_worker.cached_page(_results_root(), page_paths, PBGUI_VERSION, _SUMMARY_SCHEMA_VERSION)
        except (OSError, ValueError, ResultDiscoveryUnavailable) as exc:
            _log(SERVICE, 'Isolated result cache read unavailable; using the index', level='WARNING',
                 meta={'error_type': type(exc).__name__})
    summaries = (attach_result_resources('v8', [warm[str(path.parent)] for path in page_paths])
        if page_paths and all(str(path.parent) in warm for path in page_paths)
        else load_indexed_results(
            "v8", page_paths, lambda selected: _list_results(selected),
            prune_missing=name is None and offset == 0 and limit == 0))
    elapsed = time.monotonic() - started
    if offset == 0 or elapsed >= 2:
        _log(SERVICE, 'Backtest result page ready',
             meta={'duration_seconds': round(elapsed, 3), 'offset': offset, 'results': len(summaries)})
    return {
        "results": summaries,
        "pagination": {
            "total": len(paths),
            "offset": offset,
            "limit": limit,
            "returned": len(page_paths),
            "has_more": next_offset < len(paths),
            "next_offset": next_offset,
            **({'snapshot': snapshot} if snapshot else {}),
        },
    }


@router.get("/legacy/results")
def list_legacy_results(session: SessionToken = Depends(require_auth)) -> dict:
    """List valid read-only PB8 artifacts outside the managed pbgui result root."""
    paths = _legacy_result_analysis_paths()
    return {
        "results": _list_results(paths, result_root=_backtests_root(), legacy=True),
        "read_only": True,
    }


@router.get("/results/analysis")
def get_result_analysis(path: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Return analysis JSON for the shared result details panel."""
    analysis_path = _resolve_result_dir(path) / "analysis.json"
    if not analysis_path.is_file() or analysis_path.is_symlink():
        raise HTTPException(status_code=404, detail="analysis.json not found")
    try:
        return _read_json(analysis_path)
    except RuntimeError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/results/config")
def get_result_config(path: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Return the canonical config emitted with a PB8 result."""
    result_dir = _resolve_result_dir(path)
    config = _result_config(result_dir)
    if not config:
        raise HTTPException(status_code=404, detail="Result config not found")
    return config


@router.post("/results/run-draft")
def create_result_run_draft(body: dict = Body(...), session: SessionToken = Depends(require_auth)) -> dict:
    """Create a Run editor draft directly from a canonical PB8 result config."""

    path = str(body.get("path") or "").strip() if isinstance(body, dict) else ""
    if not path:
        raise HTTPException(status_code=400, detail="Missing result path")
    result_dir = _resolve_result_dir(path, allow_legacy=False)
    config = _result_config(result_dir)
    if not config:
        raise HTTPException(status_code=404, detail="Result config not found")
    candidate = copy.deepcopy(config)
    logging_config = candidate.get("logging") if isinstance(candidate.get("logging"), dict) else {}
    log_dir = logging_config.get("dir")
    if log_dir is None or (isinstance(log_dir, str) and log_dir.strip().lower() in {"none", "null"}):
        logging_config["dir"] = "logs"
    candidate["logging"] = logging_config
    monitor_config = candidate.get("monitor") if isinstance(candidate.get("monitor"), dict) else {}
    monitor_root = monitor_config.get("root_dir")
    if monitor_root is None or (
        isinstance(monitor_root, str) and monitor_root.strip().lower() in {"none", "null"}
    ):
        monitor_config["root_dir"] = "monitor"
    candidate["monitor"] = monitor_config
    pbgui = candidate.get("pbgui") if isinstance(candidate.get("pbgui"), dict) else {}
    pbgui["runtime"] = "pb8"
    pbgui["enabled_on"] = "disabled"
    candidate["pbgui"] = pbgui
    draft = store_v8_editor_draft(candidate)
    draft["name"] = result_dir.name
    return draft


@router.post("/results/optimize-preset/build")
def build_result_optimize_preset(body: dict, session: SessionToken = Depends(require_auth)) -> dict:
    """Build a PB8 optimize preset from one PB8 backtest result."""
    request_body = body or {}
    path_text = str(request_body.get("result_path") or request_body.get("path") or "").strip()
    if not path_text:
        raise HTTPException(status_code=400, detail="Missing result_path")
    result_dir = _resolve_result_dir(path_text)
    config = _result_config(result_dir)
    if not config:
        raise HTTPException(status_code=404, detail="Result config not found")
    analysis = _read_json_object_nofollow(result_dir / "analysis.json", result_dir, required=True)
    optimize = config.get("optimize") if isinstance(config.get("optimize"), dict) else {}
    params = dict(request_body.get("preset") or {})
    direction = str(params.get("direction") or OPTIMIZE_PRESET_DIRECTIONS[0]).strip()
    if direction not in OPTIMIZE_PRESET_DIRECTIONS:
        direction = OPTIMIZE_PRESET_DIRECTIONS[0]
    params["direction"] = direction
    default_name = _sanitize_optimize_preset_name(
        f"bt_refine_{result_dir.parent.name}_{result_dir.name}",
        default="bt_refine_result",
    )
    safe_name = _sanitize_optimize_preset_name(params.get("preset_name"), default=default_name)
    near_bounds = None
    if bool(params.get("show_near_bounds", False)) or bool(params.get("only_adjust_near_bounds", False)):
        try:
            tolerance = float(params.get("near_bounds_tol", 0.10) or 0.10)
        except (TypeError, ValueError):
            tolerance = 0.10
        tolerance = max(0.01, min(0.25, tolerance))
        params["near_bounds_tol"] = tolerance
        near_bounds = _pb8_result_near_bounds(config, tolerance=tolerance)

    try:
        optimize_metadata = get_pb8_optimize_metadata()
    except PB8ConfigurationError as exc:
        raise _configuration_error("Loading PB8 optimize metadata", exc, 503) from exc
    payload = build_optimize_preset(
        config_context={
            "bounds": dict(optimize.get("bounds") or {}),
            "bot_params": _flatten_bot_params(config.get("bot") or {}),
            "suite_metrics": analysis,
            "optimize_settings": dict(optimize),
            "scoring_goals": dict(optimize_metadata.get("scoring_goals") or {}),
            "optimize_version": "v8",
            "config_index": 0,
        },
        full_config_data=config,
        params=params,
        near_bounds=near_bounds,
    )
    if not bool(request_body.get("include_config", True)):
        payload.pop("preset_config", None)
    return {
        "ok": True,
        "result_path": str(result_dir),
        "preset_name": safe_name,
        "directions": OPTIMIZE_PRESET_DIRECTIONS,
        **payload,
    }


@router.get("/results/files")
def get_result_files(path: str, session: SessionToken = Depends(require_auth)) -> dict:
    """List regular result files available to the shared result panel."""
    result_dir = _resolve_result_dir(path)
    return {
        "files": sorted(
            str(item.relative_to(result_dir))
            for item in result_dir.rglob("*")
            if item.is_file() and not item.is_symlink()
        )
    }


def _result_csv(path: str, filename: str) -> FileResponse:
    """Return a plain or gzip-compressed CSV result artifact."""
    result_dir = _resolve_result_dir(path)
    csv_path = _safe_path(result_dir / filename, result_dir)
    gzip_path = _safe_path(result_dir / f"{filename}.gz", result_dir)
    if csv_path.is_file() and not csv_path.is_symlink():
        return FileResponse(csv_path, media_type="text/csv", headers={"Cache-Control": "max-age=3600"})
    if gzip_path.is_file() and not gzip_path.is_symlink():
        return FileResponse(
            gzip_path,
            media_type="text/csv",
            headers={"Content-Encoding": "gzip", "Cache-Control": "max-age=3600"},
        )
    raise HTTPException(status_code=404, detail=f"{filename} not found")


@router.get("/results/equity")
def get_result_equity(path: str, session: SessionToken = Depends(require_auth)) -> FileResponse:
    """Serve PB8 balance/equity CSV through the shared V7 result contract."""
    return _result_csv(path, "balance_and_equity.csv")


@router.get("/results/price")
def get_result_price(
    path: str,
    exchange: str = Query(...),
    coin: str = Query(...),
    max_points: int = Query(default=6000, ge=2, le=10000),
    session: SessionToken = Depends(require_auth),
) -> dict:
    """Return a bounded PBGui MarketData close-price series for one result market."""
    result_dir = _resolve_result_dir(path)
    config = _result_config(result_dir)
    if not config:
        raise HTTPException(status_code=404, detail="Result config not found")
    try:
        return build_market_price_payload(config, exchange=exchange, coin=coin, max_points=max_points)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as exc:
        _log(SERVICE, f"Failed to load PBGui MarketData price series: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Unable to load PBGui MarketData price series") from exc


@router.get("/results/fills")
def get_result_fills(path: str, session: SessionToken = Depends(require_auth)) -> FileResponse:
    """Serve PB8 fills CSV through the shared V7 result contract."""
    return _result_csv(path, "fills.csv")


@router.get("/results/image")
def get_result_image(path: str, filename: str, session: SessionToken = Depends(require_auth)) -> FileResponse:
    """Serve one managed PB8 result image."""
    if Path(filename).suffix.lower() not in {".png", ".jpg", ".jpeg", ".webp"}:
        raise HTTPException(status_code=400, detail="Unsupported image file")
    result_dir = _resolve_result_dir(path)
    target = _resolve_result_file(result_dir, filename)
    return FileResponse(target)


@router.get("/results/{filename}")
def get_result_file(filename: str, path: str, session: SessionToken = Depends(require_auth)) -> FileResponse:
    """Serve one CSV or JSON artifact below a managed PB8 result directory."""
    filename = _validate_name(filename)
    result_dir = _resolve_result_dir(path)
    target = _safe_path(result_dir / filename, result_dir)
    if not target.is_file() or target.is_symlink():
        raise HTTPException(status_code=404, detail=f"{filename} not found")
    return FileResponse(target)


@router.delete("/results")
def delete_result(path: str, session: SessionToken = Depends(require_auth)) -> dict:
    """Delete one explicitly selected PB8 result directory."""
    result_dir = _resolve_result_dir(path, allow_archives=False, allow_legacy=False)
    rmtree(result_dir)
    invalidate_result_index("v8", result_dir)
    return {"ok": True}
