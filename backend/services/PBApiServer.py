"""
PBApiServer — FastAPI REST + WebSocket server for PBGui.

Provides:
- REST API for job operations (list, cancel, delete, retry, requeue)
- WebSocket endpoint for real-time job updates
- Static file serving for Vanilla JS frontend
- Token-based authentication

Runs as a background daemon, following the same pattern as PBRun etc.

Usage (same pattern as all other PB services):
    python backend/services/PBApiServer.py          # start the server directly
    uvicorn backend.services.PBApiServer:app        # for development with reload
"""

if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import asyncio
import json
import logging
import os
import pwd
import signal
import shlex
import subprocess
import sys
import traceback
import warnings
from contextlib import asynccontextmanager
from pathlib import Path, PurePath
import re
from time import monotonic, sleep, time_ns
from uuid import uuid4

# The script and lazy service imports must share the live app, leases and owners.
if __name__ == "__main__":
    sys.modules["backend.services.PBApiServer"] = sys.modules[__name__]

_PBGUI_ROOT = Path(__file__).resolve().parents[2]
try:
    os.chdir(_PBGUI_ROOT)
except OSError:
    pass

import psutil
import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, StreamingResponse
from api.http_compression import ConditionalStaticFiles, HTTPCompressionMiddleware
from api.read_stream_lifecycle import ReadStreamMiddleware, ReadStreamOwner
from api.restart_status_reader import RestartStatusReader, RestartStatusUnavailable

from backend.core.secure_files import harden_sensitive_paths
from backend.services.api_pid_handoff import (
    ApiPidOwnershipError,
    ApiReplacementStartupError,
    acknowledge_api_handoff_from_environment,
    cancel_api_replacement,
    claim_api_pid,
    release_api_pid,
    snapshot_api_owner,
    spawn_api_replacement,
    wait_for_api_replacement_ack,
)
from backend.services.process_identity import ExactProcessSignalError, exact_process_alive, signal_exact_process, wait_for_exact_process_exit

from api.auth import (
    BrowserOriginMiddleware,
    SessionToken,
    auth_runtime_status,
    authenticate_websocket,
    authenticated_push_websocket,
    build_root_entry_response,
    optional_auth,
    require_auth,
    router as auth_router,
    shutdown as auth_shutdown,
    unauthenticated_page_redirect,
)
from api.ai import router as ai_router
from api.pb9 import (router as pb9_router, startup as pb9_startup,
                     shutdown as pb9_shutdown, restart_block_reason as pb9_restart_block_reason)
from api.support_debug import router as support_debug_router
from backend.ai.ai_chat import restore_job_monitor, shutdown as ai_chat_shutdown
from backend.ai.ai_capabilities import (
    restart_block_reason as ai_restart_block_reason,
    startup as ai_capabilities_startup,
    prepare_startup as ai_capabilities_prepare_startup,
)
from api.api_keys import router as api_keys_router
from api.dashboard import router as dashboard_router, shutdown as dashboard_shutdown
from api.dashboards import router as dashboards_router
from api.db_tools import init as db_tools_init, shutdown as db_tools_shutdown
from api.db_tools import router as db_tools_router
from api.jobs import router as jobs_router
from api.logging import router as logging_router
from api.profit_sweep import (
    notify_income as profit_sweep_notify_income,
    restart_block_reason as profit_sweep_restart_block_reason,
    router as profit_sweep_router,
    shutdown as profit_sweep_shutdown,
    startup as profit_sweep_startup,
)
from api.market_data import router as market_data_router, shutdown as market_data_shutdown, startup as market_data_startup
from api.heatmap import router as heatmap_router, shutdown as heatmap_shutdown
from api.vps import router as vps_router
from api.vps_manager import (
    router as vps_manager_router,
    shutdown as vps_manager_shutdown,
    startup as vps_manager_startup,
)
from api.vast import startup as vast_startup, shutdown as vast_shutdown
from api.services import router as services_router
from api.storage import router as storage_router, startup as storage_startup, shutdown as storage_shutdown
from api.live import router as live_router, shutdown as live_shutdown
from api.v7_instances import router as v7_router
from api.v8_instances import router as v8_router
from api.v9_instances import router as v9_router
from api.v9_market import router as v9_market_router
from api.balance_calc import router as balance_calc_router
from api.coin_data import (
    router as coin_data_router,
    shutdown as coin_data_shutdown,
    startup as coin_data_startup,
)
from api.backtest_v7 import router as backtest_v7_router
from api.backtest_v7 import startup as bt7_startup, shutdown as bt7_shutdown
from api.backtest_v9 import router as backtest_v9_router, startup as bt9_startup, shutdown as bt9_shutdown
from api.backtest_v8 import router as backtest_v8_router
from api.backtest_v8 import startup as bt8_startup, shutdown as bt8_shutdown
from api.cluster import router as cluster_router, shutdown as cluster_shutdown
from api.optimize_v7 import router as optimize_v7_router
from api.optimize_v7 import startup as opt7_startup, shutdown as opt7_shutdown
from api.loop_optimizer_v8 import router as loop_optimizer_v8_router, startup as loop8_startup, shutdown as loop8_shutdown, configure_restart_gate as loop8_configure_restart_gate
from api.loop_optimizer_v9 import router as loop_optimizer_v9_router, startup as loop9_startup, shutdown as loop9_shutdown, configure_restart_gate as loop9_configure_restart_gate
from api.optimize_v8 import router as optimize_v8_router
from api.vast import router as vast_router
from api.optimize_v8 import startup as opt8_startup, shutdown as opt8_shutdown
from api.vast_v9 import router as vast_v9_router
from api.optimize_v9 import router as optimize_v9_router
from api.optimize_v9 import startup as opt9_startup, shutdown as opt9_shutdown
from api.pareto_explorer import router as pareto_explorer_router, shutdown as pareto_explorer_shutdown
from api.pb7_ohlcv_tools import startup as ohlcv_preload_startup
from api.strategy_explorer import router as strategy_explorer_router
from api.strategy_explorer_v8 import (
    router as strategy_explorer_v8_router,
    use_pb9 as strategy_explorer_pb9,
    shutdown as strategy_explorer_v8_shutdown,
    startup as strategy_explorer_v8_startup,
)
from backend.core.logging_helpers import (
    canonical_log_lock_target,
    get_rotate_settings,
    human_log as _log,
    logging_context,
    rotate_logfile_if_oversize,
    set_service_min_level,
)
from backend.core.file_lock import advisory_file_lock
from backend.core.master_update_lock import MasterUpdateBusyError, acquire_master_restart_lock
from backend.services.service_lifecycle_lock import ServiceLifecycleBusyError, acquire_service_lifecycle_lock
from backend.services.startup_migrations import run_startup_migrations
from backend.credentials.credential_migration import (
    credential_migration_restart_block_reason,
    persist_credential_migration_error,
    run_credential_migration,
)
from backend.credentials.credential_rolling_bootstrap import bootstrap_local_legacy_credentials
from backend.credentials.credential_reconciler import reconcile_pending_credentials
from backend.pb7.pb7_config import PB7ConfigurationError
from backend.core.pbgui_purefunc import PBGDIR, load_ini, save_ini, PBGUI_SERIAL, PBGUI_VERSION

SERVICE = "PBApiServer"
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")

# ── Server-restart watchdog (serial.txt) ─────────────────────

_SERIAL_FILE = Path(__file__).resolve().parents[2] / "api" / "serial.txt"
_API_SYSTEMD_UNIT = "pbgui-api.service"
_VPS_MONITOR_SYSTEMD_UNIT = "pbgui-vps-monitor.service"
_SYSTEMD_RESTART_WATCHDOG_SECONDS = 300
_RUNTIME_SYSTEMD_SERVICES = (
    {"service": "VPSMonitor", "label": "VPS Monitor", "unit": _VPS_MONITOR_SYSTEMD_UNIT},
    {"service": "VastPool", "label": "Vast GPU Pool", "unit": "pbgui-vast-pool.service"},
    {"service": "PBCluster", "label": "PBCluster", "unit": "pbgui-pbcluster.service"},
    {"service": "PBRun", "label": "PBRun", "unit": "pbgui-pbrun.service"},
    {"service": "PBData", "label": "PBData", "unit": "pbgui-pbdata.service"},
    {"service": "PBCoinData", "label": "PBCoinData", "unit": "pbgui-pbcoindata.service"},
    {"service": "PBMonitorAgent", "label": "PBMonitorAgent", "unit": "pbgui-monitor-agent.service"},
)
_startup_serial: int = 0
_api_instance_id = uuid4().hex
_needs_restart: bool = False
_runtime_restart_reasons: list[str] = []
_sse_subscribers: list[tuple[asyncio.Queue, asyncio.AbstractEventLoop]] = []
_SSE_CLOSE = object()
_api_restart_lease = None
_api_restart_handoff_task = None
_server_restart_task = None
_server_restart_request = {}
_read_stream_owner = ReadStreamOwner()
_api_shutdown_started = False


def _api_restart_pending() -> bool:
    """Close native admission while the existing restart reservation is held."""
    return _api_restart_lease is not None or (_server_restart_task is not None and not _server_restart_task.done())


loop8_configure_restart_gate(_api_restart_pending)
loop9_configure_restart_gate(_api_restart_pending)


def _read_serial() -> int:
    """Read current serial from api/serial.txt; return 0 on error."""
    try:
        return int(_SERIAL_FILE.read_text().strip())
    except Exception:
        return 0


def _refresh_restart_state() -> bool:
    """Recompute whether the running API process needs a restart."""
    global _needs_restart
    _needs_restart = _read_serial() != _startup_serial or bool(_runtime_restart_reasons)
    return _needs_restart


def _vast_supervisor_restart_state() -> list[dict]:
    """Discover stale local cloud controllers, including pre-versioned supervisors."""
    from backend.vast.vast_supervisor_restart import stale_supervisors
    return stale_supervisors(PBGDIR, _read_serial())


def _runtime_service_restart_state() -> dict:
    """Return active managed daemons whose startup serial is no longer current."""

    from backend.credentials.credential_process_registry import process_barrier_readiness, running_relevant_processes

    current_serial = str(_read_serial())
    try:
        processes = running_relevant_processes(Path(PBGDIR))
        readiness = process_barrier_readiness(Path(PBGDIR), processes=processes)
    except Exception as exc:
        _log(SERVICE, f"[restart] failed to inspect daemon code serials: {exc}", level="ERROR")
        return {"current_serial": current_serial, "stale_services": [], "inspection_error": type(exc).__name__}
    active_services = {str(item.get("service") or "") for item in processes}
    ready_services = {
        str(item.get("service") or ""): item
        for item in readiness.get("services") or []
        if isinstance(item, dict)
    }
    stale_services = []
    for configured in _RUNTIME_SYSTEMD_SERVICES:
        service = str(configured["service"])
        if service == "VPSMonitor":
            continue
        if service not in active_services:
            continue
        record = ready_services.get(service) or {}
        running_serial = str(record.get("code_serial") or "")
        if running_serial == current_serial:
            continue
        stale_services.append({
            **configured,
            "running_serial": running_serial,
            "current_serial": current_serial,
            "reason": "code serial not reported" if not running_serial else "outdated code serial",
        })
    monitor = _vps_monitor
    missing_release_capability = getattr(monitor, "upstream_release_capability", None) is False
    missing_package_check_capability = getattr(monitor, "package_check_capability", None) is False
    monitor_serial = getattr(monitor, "code_serial", "")
    monitor_serial = monitor_serial if isinstance(monitor_serial, str) else ""
    monitor_outdated = (
        not _vps_monitor_in_process
        and getattr(monitor, "available", False) is True
        and monitor_serial != current_serial
    )
    if (
        (missing_release_capability or missing_package_check_capability or monitor_outdated)
        and not any(item.get("service") == "VPSMonitor" for item in stale_services)
    ):
        configured = _RUNTIME_SYSTEMD_SERVICES[0]
        stale_services.insert(0, {
            **configured,
            "running_serial": monitor_serial or "legacy",
            "current_serial": current_serial,
            "reason": (
                "upstream release capability missing"
                if missing_release_capability
                else "package check capability missing" if missing_package_check_capability
                else "outdated code serial" if monitor_serial
                else "code serial not reported"
            ),
        })
    return {
        "current_serial": current_serial,
        "stale_services": stale_services,
        "inspection_error": "",
    }


def _vast_restart_activity() -> dict:
    """Read local cloud state for restart context without contacting Vast.ai."""
    try:
        from backend.vast.vast_queue import CloudQueue

        rows = CloudQueue().store.list()
        active_rentals = sum(row.get("kind") == "worker"
                             and row.get("rental_state") not in {"none", "deletion_verified"}
                             for row in rows)
        queued_jobs = sum(row.get("kind") not in {"worker", "calibration"}
                          and row.get("status") == "ready" for row in rows)
    except Exception as exc:
        _log(SERVICE, f"[restart] could not inspect local Vast activity: {type(exc).__name__}", level="WARNING")
        return {"state": "unknown", "active_rentals": None, "queued_jobs": None}
    return {"state": "active" if active_rentals else ("queued" if queued_jobs else "idle"),
            "active_rentals": active_rentals, "queued_jobs": queued_jobs}


def _restart_status_payload() -> dict:
    """Build the shared API and managed-daemon restart status payload."""

    current_serial = _read_serial()
    api_restart_required = _refresh_restart_state()
    runtime_state = _runtime_service_restart_state()
    restart_services = []
    if api_restart_required:
        restart_services.append({
            "service": SERVICE,
            "label": "PBGui API Server",
            "unit": _API_SYSTEMD_UNIT,
            "running_serial": str(_startup_serial),
            "current_serial": str(current_serial),
            "reason": "runtime settings changed" if _runtime_restart_reasons else "outdated code serial",
        })
    restart_services.extend(runtime_state.get("stale_services") or [])
    vast_services = _vast_supervisor_restart_state()
    restart_services.extend(vast_services)
    vast_activity = (_vast_restart_activity() if any(
        item.get("service") in {"VastPool", "VastSupervisor"} for item in restart_services
    ) else None)
    return {
        "needs_restart": bool(restart_services),
        "serial_restart_required": current_serial != _startup_serial,
        "runtime_restart_reasons": list(_runtime_restart_reasons),
        "startup_serial": _startup_serial,
        "api_instance_id": _api_instance_id,
        "current_serial": current_serial,
        "api_restart_required": api_restart_required,
        "service_restart_required": bool(runtime_state.get("stale_services") or vast_services),
        "restart_services": restart_services,
        "vast_activity": vast_activity,
        "restart_inspection_error": str(runtime_state.get("inspection_error") or ""),
    }


_restart_status_reader = RestartStatusReader(
    lambda: _restart_status_payload(),
    lambda: (_read_serial(), tuple(_runtime_restart_reasons)),
    ttl=3.0,
)


def _start_restart_reads():
    """Reopen the API-owned stream and passive status inspection owners together."""
    if _api_shutdown_started:
        return
    _restart_status_reader.start()
    _read_stream_owner.start()


async def _close_restart_reads():
    """Release streams and join their shared read worker before process shutdown."""
    try:
        await _read_stream_owner.close()
    finally:
        await _restart_status_reader.close()


async def _read_restart_status():
    """Expose a bounded passive inspection; action admission always stays fresh."""
    try:
        return await _restart_status_reader.read()
    except RestartStatusUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc), headers={"Retry-After": "1"}) from exc


def mark_runtime_restart_required(reason: str) -> None:
    """Mark this API process for restart and wake connected status streams."""
    safe_reason = str(reason or "API settings changed").strip() or "API settings changed"
    if safe_reason not in _runtime_restart_reasons:
        _runtime_restart_reasons.append(safe_reason)
    _refresh_restart_state()
    for queue, loop in list(_sse_subscribers):
        try:
            loop.call_soon_threadsafe(queue.put_nowait, True)
        except RuntimeError:
            if (queue, loop) in _sse_subscribers:
                _sse_subscribers.remove((queue, loop))


def _close_server_status_streams() -> None:
    """Wake all nav status streams so Uvicorn need not time them out on restart."""
    try:
        current_loop = asyncio.get_running_loop()
    except RuntimeError:
        current_loop = None
    for queue, loop in list(_sse_subscribers):
        try:
            if loop is current_loop:
                queue.put_nowait(_SSE_CLOSE)
            else:
                loop.call_soon_threadsafe(queue.put_nowait, _SSE_CLOSE)
        except RuntimeError:
            if (queue, loop) in _sse_subscribers:
                _sse_subscribers.remove((queue, loop))


def _restart_memory_block_reason() -> str:
    """Sample local operation owners synchronously immediately before handoff."""
    from api.cluster import restart_block_reason as cluster_restart_block_reason
    from api.coin_data import restart_block_reason as coin_data_restart_block_reason
    from api.db_tools import restart_block_reason as db_tools_restart_block_reason
    from api.dashboard import restart_block_reason as dashboard_restart_block_reason
    from api.pareto_explorer import restart_block_reason as pareto_restart_block_reason
    from api.vps_manager import restart_block_reason as vps_manager_restart_block_reason
    from backend.vast.vast_guard_migration import restart_block_reason as vast_guard_restart_block_reason
    from api.loop_optimizer_v8 import restart_block_reason as loop8_restart_block_reason
    from api.loop_optimizer_v9 import restart_block_reason as loop9_restart_block_reason

    local_reasons = [
        reason
        for reason in (
            db_tools_restart_block_reason(),
            dashboard_restart_block_reason(),
            cluster_restart_block_reason(),
            coin_data_restart_block_reason(),
            pareto_restart_block_reason(),
            vps_manager_restart_block_reason(),
            vast_guard_restart_block_reason(),
            loop8_restart_block_reason(),
            loop9_restart_block_reason(),
            pb9_restart_block_reason(app),
        )
        if reason
    ]
    return "; ".join(local_reasons)

async def _restart_block_state() -> tuple[bool, str]:
    """Validate operation ownership and persisted safety gates before restart."""
    reason = _restart_memory_block_reason()
    if reason:
        return True, reason

    def persisted_reasons():
        """Read persisted safety gates without blocking the API event loop."""
        return [reason for reason in (
            profit_sweep_restart_block_reason(),
            ai_restart_block_reason(),
            credential_migration_restart_block_reason(Path(PBGDIR)),
        ) if reason]

    disk_reasons, interrupted = await _finish_restart_worker(persisted_reasons)
    if interrupted:
        raise asyncio.CancelledError
    if disk_reasons:
        return True, "; ".join(disk_reasons)
    try:
        from api.vps_manager import get_service_instance as get_vps_manager_service
        deploy_state, interrupted = await _finish_restart_worker(
            get_vps_manager_service().active_vps_deploy_summary)
        if interrupted:
            raise asyncio.CancelledError
    except Exception as exc:
        _log(SERVICE, f"[restart] failed to inspect active VPS deploys: {exc}", level="WARNING")
        return True, "Could not verify whether a VPS or master update is still active. Retry shortly."
    if not isinstance(deploy_state, dict) or type(deploy_state.get("active")) is not bool:
        _log(SERVICE, "[restart] malformed active VPS deploy inspection", level="ERROR")
        return True, "Could not verify whether a VPS or master update is still active. Retry shortly."
    restart_blocked = deploy_state["active"]
    restart_block_reason = str(deploy_state.get("summary") or "") if restart_blocked and isinstance(deploy_state, dict) else ""
    return restart_blocked, restart_block_reason


def _local_master_name() -> str:
    """Return the configured local PBGui master name for UI chrome."""

    configured = str(load_ini("main", "pbname") or "").strip()
    if configured:
        return configured
    try:
        hostname = str(os.uname().nodename or "").strip()
    except Exception:
        hostname = ""
    return hostname or "local"


def _systemd_user_env() -> dict[str, str]:
    """Return an environment that can talk to the current user's systemd manager."""
    env = os.environ.copy()
    env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    return env


def _prepare_vps_monitor_systemd_unit() -> tuple[bool, str]:
    """Install and enable monitor/API units without changing running services."""

    setup_script = Path(PBGDIR) / "setup" / "setup_systemd.sh"
    if not setup_script.is_file():
        return False, "setup/setup_systemd.sh is missing"
    try:
        username = pwd.getpwuid(os.getuid()).pw_name
        proc = subprocess.run(
            [
                "/bin/bash",
                str(setup_script),
                "--user",
                username,
                "--pbgui-dir",
                str(Path(PBGDIR)),
                "--python",
                str(Path(sys.executable)),
                "--enable",
                "vps-monitor,api",
                "--no-start",
                "--no-disable-excluded",
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=120,
            cwd=str(Path(PBGDIR)),
            env=_systemd_user_env(),
        )
    except Exception as exc:
        return False, str(exc)
    output = ((proc.stdout or "") + (proc.stderr or "")).strip()
    if proc.returncode != 0:
        return False, output or f"setup_systemd.sh exited with {proc.returncode}"
    return True, output


def _queue_current_api_systemd_restart(service_units=(), *, monitor_handoff: bool = False) -> tuple[bool, str]:
    """Queue stale daemon restarts followed by API from an external transient unit."""

    allowed_units = {str(item["unit"]) for item in _RUNTIME_SYSTEMD_SERVICES}
    if any(str(unit).startswith('pbgui-vast-') for unit in service_units):
        allowed_units.update(item['unit'] for item in _vast_supervisor_restart_state())
    ordered_units = []
    for raw_unit in service_units:
        unit = str(raw_unit or "")
        if unit not in allowed_units:
            return False, f"unsupported PBGui systemd unit: {unit}"
        if unit not in ordered_units:
            ordered_units.append(unit)
    restart_unit = f"pbgui-api-restart-{os.getpid()}-{time_ns()}"
    restart_lines = ["set -Eeuo pipefail"]
    if monitor_handoff:
        restart_lines.extend([
            "api_stopped=0",
            "rollback_monitor_handoff() {",
            "  rc=$?",
            "  trap - ERR",
            "  set +e",
            "  if [ \"$api_stopped\" = 1 ]; then",
            f"    systemctl --user stop {shlex.quote(_VPS_MONITOR_SYSTEMD_UNIT)} >/dev/null 2>&1 || true",
            f"    systemctl --user disable {shlex.quote(_VPS_MONITOR_SYSTEMD_UNIT)} >/dev/null 2>&1 || true",
            f'    rm -f "$HOME/.config/systemd/user/default.target.wants/{_VPS_MONITOR_SYSTEMD_UNIT}" "$HOME/.config/systemd/user/{_VPS_MONITOR_SYSTEMD_UNIT}"',
            "    systemctl --user daemon-reload",
            f"    systemctl --user start {shlex.quote(_API_SYSTEMD_UNIT)}",
            "  fi",
            "  exit \"$rc\"",
            "}",
            "trap rollback_monitor_handoff ERR",
        ])
    restart_lines.append("sleep 0.5")
    restart_lines.extend(f"systemctl --user restart {shlex.quote(unit)}" for unit in ordered_units)
    if monitor_handoff:
        restart_lines.extend([
            f"systemctl --user stop {shlex.quote(_API_SYSTEMD_UNIT)}",
            "api_stopped=1",
            '/bin/bash "$PBGUI_DIR/setup/stop_legacy_api.sh" --pbgui-dir "$PBGUI_DIR"',
            f"systemctl --user restart {shlex.quote(_VPS_MONITOR_SYSTEMD_UNIT)}",
            "monitor_ready=0",
            "for _ in $(seq 1 30); do",
            '  if "$PBGUI_PYTHON" -c \'from master.vps_monitor_client import VPSMonitorRPCClient; result=VPSMonitorRPCClient(timeout=1).call("hello"); raise SystemExit(0 if result.get("service") == "VPSMonitor" else 1)\'; then',
            "    monitor_ready=1",
            "    break",
            "  fi",
            "  sleep 1",
            "done",
            '[ "$monitor_ready" = 1 ]',
            f"systemctl --user start {shlex.quote(_API_SYSTEMD_UNIT)}",
            "trap - ERR",
        ])
    else:
        restart_lines.append(f"systemctl --user restart {shlex.quote(_API_SYSTEMD_UNIT)}")
    restart_cmd = "\n".join(restart_lines)
    command = ["systemd-run", "--user", f"--unit={restart_unit}", "--collect"]
    if monitor_handoff:
        command.extend([
            f"--setenv=PBGUI_DIR={Path(PBGDIR)}",
            f"--setenv=PBGUI_PYTHON={Path(sys.executable)}",
            f"--working-directory={Path(PBGDIR)}",
        ])
    command.extend(["/bin/bash", "-lc", restart_cmd])
    try:
        proc = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
            env=_systemd_user_env(),
        )
    except Exception as exc:
        return False, str(exc)
    output = ((proc.stderr or "") + (proc.stdout or "")).strip()
    if proc.returncode != 0:
        return False, output or str(proc.returncode)
    return True, output or restart_unit


def _configured_cors() -> tuple[list[str], bool]:
    """Return configured CORS origins and whether credentials may be sent."""
    raw = str(load_ini("api_server", "cors_origins") or "").strip()
    if not raw:
        return [], False
    origins = [item.strip() for item in raw.replace("\n", ",").split(",") if item.strip()]
    if "*" in origins:
        return ["*"], False
    from api.auth import _parsed_origin

    valid = [origin for origin in origins if _parsed_origin(origin) is not None]
    if len(valid) != len(origins):
        _log(SERVICE, "Ignored invalid CORS origins in API settings", level="WARNING")
    return valid, bool(valid)


def _systemd_owns_current_api() -> bool:
    """Inspect whether the active systemd user API unit owns this process."""
    if not sys.platform.startswith("linux"):
        return False
    try:
        status = subprocess.run(
            ["systemctl", "--user", "show", _API_SYSTEMD_UNIT, "-p", "ActiveState", "-p", "MainPID"],
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
            env=_systemd_user_env(),
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    except Exception as exc:
        _log(
            SERVICE,
            f"[systemd] API ownership inspection failed: {type(exc).__name__}",
            level="ERROR",
            meta={"traceback": traceback.format_exc()},
        )
        return False

    if status.returncode != 0:
        return False

    props: dict[str, str] = {}
    for line in status.stdout.splitlines():
        key, sep, value = line.partition("=")
        if sep:
            props[key] = value
    try:
        main_pid = int(props.get("MainPID", "0") or "0")
    except ValueError:
        main_pid = 0
    return props.get("ActiveState") == "active" and main_pid == os.getpid()


def _close_read_streams_for_systemd_restart() -> None:
    """Join disposable streams on their owning loop from a restart worker."""
    loop = _read_stream_owner.loop
    if loop is not None and loop.is_running():
        async def drain():
            """Close streams and record only static names of remaining HTTP reads."""
            await _close_restart_reads()
            pending = _read_stream_owner.pending_operations()
            if pending:
                _log(SERVICE, "[restart] remaining read operations", level="INFO", meta={"operations": pending})
        asyncio.run_coroutine_threadsafe(drain(), loop).result()


def _resume_read_streams_after_failed_restart() -> None:
    """Allow ordinary reconnects when scheduling rejected the restart."""
    loop = _read_stream_owner.loop
    if loop is not None and loop.is_running():
        loop.call_soon_threadsafe(_start_restart_reads)


def _restart_current_api_systemd_unit(service_units=(), *, monitor_handoff: bool | None = None) -> bool:
    """Restart stale PBGui daemons and API when systemd owns this process."""
    if not _systemd_owns_current_api():
        return False

    if monitor_handoff is None:
        monitor_handoff = _vps_monitor_in_process
    if monitor_handoff:
        prepared, prepare_output = _prepare_vps_monitor_systemd_unit()
        if not prepared:
            raise RuntimeError(f"Could not prepare persistent VPS monitor: {prepare_output}")
        _log(SERVICE, "[restart] prepared persistent VPS monitor systemd unit", level="INFO")
    _close_read_streams_for_systemd_restart()
    try:
        ok, output = _queue_current_api_systemd_restart(service_units, monitor_handoff=monitor_handoff)
        if not ok:
            raise RuntimeError(output or "Could not schedule systemd restart")
    except BaseException:
        _resume_read_streams_after_failed_restart()
        raise
    _log(SERVICE, f"[restart] queued systemd restart for {_API_SYSTEMD_UNIT}: {output}", level="WARNING")
    return True


async def _serial_watcher_loop() -> None:
    """Watch api/serial.txt via inotify; set _needs_restart and notify SSE clients."""
    from watchfiles import awatch
    _log(SERVICE, "[serial-watcher] started", level="INFO")
    try:
        async for _ in awatch(str(_SERIAL_FILE)):
            current = _read_serial()
            previous = _needs_restart
            if _refresh_restart_state() and not previous:
                _log(SERVICE, f"[serial-watcher] serial changed {_startup_serial}→{current} — restart needed", level="WARNING")
                for q, _loop in list(_sse_subscribers):
                    try:
                        await q.put(True)
                    except Exception:
                        pass
    except asyncio.CancelledError:
        _log(SERVICE, "[serial-watcher] stopped", level="INFO")


# ── Route library logs through human_log ─────────────────────

class _HumanLogHandler(logging.Handler):
    """Bridges Python logging to the PBGui logfile format."""

    _LEVEL_MAP = {
        logging.DEBUG: "DEBUG",
        logging.INFO: "INFO",
        logging.WARNING: "WARNING",
        logging.ERROR: "ERROR",
        logging.CRITICAL: "CRITICAL",
    }

    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def emit(self, record: logging.LogRecord):
        try:
            msg = self.format(record)
            level = self._LEVEL_MAP.get(record.levelno, "INFO")
            _log(self.service, msg, level=level)
        except Exception:
            pass


def _setup_uvicorn_logging():
    """Replace uvicorn's default handlers with our human_log bridge."""
    handler = _HumanLogHandler(SERVICE)
    handler.setFormatter(logging.Formatter("%(message)s"))
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "py.warnings"):
        logger = logging.getLogger(name)
        logger.handlers = [handler]
        logger.propagate = False
    logging.captureWarnings(True)


def _setup_ssh_logging():
    """Route AsyncSSH logs to SSH.log and keep routine transport noise quiet."""
    level_name = str(load_ini("api_server", "ssh_log_level") or "WARNING").strip().upper()
    py_level = getattr(logging, level_name, logging.WARNING)
    if not isinstance(py_level, int):
        level_name = "WARNING"
        py_level = logging.WARNING
    set_service_min_level("SSH", level_name)
    handler = _HumanLogHandler("SSH")
    handler.setLevel(py_level)
    handler.setFormatter(logging.Formatter("%(message)s"))
    for name in ("asyncssh", "asyncssh.sftp"):
        logger = logging.getLogger(name)
        logger.handlers = [handler]
        logger.setLevel(py_level)
        logger.propagate = False
    try:
        import asyncssh
        asyncssh.set_log_level(py_level)
        asyncssh.set_sftp_log_level(py_level)
    except Exception as exc:
        _log(SERVICE, f"[logging] failed to configure AsyncSSH logging: {exc}", level="WARNING")


def _setup_root_logging():
    """Route uncategorized Python warnings/errors away from raw stderr."""
    handler = _HumanLogHandler(SERVICE)
    handler.setLevel(logging.WARNING)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger = logging.getLogger()
    logger.handlers = [handler]
    logger.setLevel(logging.WARNING)


def _setup_api_logging():
    """Configure API-server owned log routing."""
    _setup_root_logging()
    _setup_uvicorn_logging()
    _setup_ssh_logging()


class _LockedConsoleWriter:
    """Proxy API-owned console writes through the canonical log lock."""

    def __init__(self, path: Path, handle) -> None:
        self._lock_target = canonical_log_lock_target(path)
        self._handle = handle
        buffer = getattr(handle, "buffer", None)
        self.buffer = _LockedConsoleWriter(path, buffer) if buffer is not None else None

    def write(self, data):
        with advisory_file_lock(self._lock_target):
            return self._handle.write(data)

    def writelines(self, lines) -> None:
        with advisory_file_lock(self._lock_target):
            self._handle.writelines(lines)

    def flush(self) -> None:
        with advisory_file_lock(self._lock_target):
            self._handle.flush()

    def close(self) -> None:
        with advisory_file_lock(self._lock_target):
            self._handle.close()

    def fileno(self) -> int:
        return self._handle.fileno()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        del exc_type, exc, traceback
        self.close()

    def __getattr__(self, name):
        return getattr(self._handle, name)


def _open_api_console_log():
    """Open the raw stdout/stderr fallback log for child process redirection."""
    try:
        log_path = Path(PBGDIR) / "data" / "logs" / "PBApiServer.console.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        max_bytes, backup_count = get_rotate_settings(logfile=str(log_path))
        rotate_logfile_if_oversize(str(log_path), max_bytes, backup_count)
        return _LockedConsoleWriter(log_path, log_path.open("a", encoding="utf-8", buffering=1))
    except Exception:
        return open(os.devnull, "w", encoding="utf-8")


def _redirect_api_console_output():
    """Detach direct API-server starts from the terminal console."""
    if str(os.getenv("PBGUI_API_CONSOLE", "")).strip().lower() in {"1", "true", "yes", "on"}:
        return None
    log_handle = _open_api_console_log()
    try:
        sys.stdout.flush()
        sys.stderr.flush()
        os.dup2(log_handle.fileno(), sys.stdout.fileno())
        os.dup2(log_handle.fileno(), sys.stderr.fileno())
    except Exception:
        pass
    sys.stdout = log_handle
    sys.stderr = log_handle
    return log_handle


# ── VPS monitoring lifecycle ─────────────────────────────────

_vps_monitor = None
_vps_monitor_in_process = False

# ── Task-worker watchdog ──────────────────────────────────────

_WATCHDOG_INTERVAL_S = 60  # check every 60 seconds


async def _worker_watchdog_loop() -> None:
    """Periodically restart task_worker if it's dead but jobs are waiting.

    This prevents the queue from silently stalling when the worker process
    crashes or is killed without cleanly transitioning its jobs back to
    pending state (e.g. SIGKILL). The fix mirrors the auto-restart logic
    from the former polling panel but runs at the API-server
    level so it fires regardless of which UI is open.
    """
    from backend.services.task_queue import list_jobs
    from backend.services.task_worker_ownership import ensure_task_worker_started, get_task_worker_status
    from backend.services.pbcoindata_process import reap_children
    _log(SERVICE, "[watchdog] task-worker watchdog started", level="INFO")
    while True:
        try:
            await asyncio.sleep(_WATCHDOG_INTERVAL_S)
            reap_children()
            worker_status = await asyncio.to_thread(get_task_worker_status)
            if worker_status.running or worker_status.suppressed:
                continue
            active = await asyncio.to_thread(list_jobs, states=["pending", "running"], limit=1)
            if not active:
                continue
            # Worker is dead but jobs are queued — restart it.
            try:
                result = await asyncio.to_thread(ensure_task_worker_started)
                _log(
                    SERVICE,
                    "[watchdog] auto-restarted task_worker (worker dead, active jobs found)"
                    if result.spawned
                    else "[watchdog] task_worker start was already satisfied by another process",
                    level="WARNING",
                )
            except Exception as e:
                _log(SERVICE, f"[watchdog] failed to restart task_worker: {e}", level="ERROR")
        except asyncio.CancelledError:
            _log(SERVICE, "[watchdog] task-worker watchdog stopped", level="INFO")
            return
        except Exception as e:
            _log(SERVICE, f"[watchdog] unexpected error: {e}", level="ERROR")


def _startup_step(label, function, *args, **kwargs):
    """Measure mandatory startup steps without logging configuration or secrets."""
    started = monotonic()
    try:
        return function(*args, **kwargs)
    finally:
        _log(SERVICE, f"[startup-timing] {label}", level="INFO",
             meta={"duration_seconds": round(monotonic() - started, 3)})


@asynccontextmanager
async def _lifespan(app: FastAPI):
    """FastAPI lifespan: startup and graceful shutdown of VPS monitoring."""
    from backend.credentials.credential_process_registry import ProcessCapabilityHeartbeat

    global _vps_monitor, _vps_monitor_in_process, _api_shutdown_started
    _api_shutdown_started = False
    _start_restart_reads()
    capability_heartbeat = ProcessCapabilityHeartbeat(Path(PBGDIR), SERVICE)
    capability_heartbeat.__enter__()
    _runtime_restart_reasons.clear()
    try:
        configured_pb7 = str(load_ini("main", "pb7dir") or "").strip()
        _startup_step("private-permissions", harden_sensitive_paths,
            _PBGUI_ROOT,
            Path(configured_pb7) if configured_pb7 else None,
            Path.home() / ".aws",
        )
    except Exception as exc:
        _log(SERVICE, f"[security] failed to harden sensitive file permissions: {exc}", level="CRITICAL")
        raise
    _setup_api_logging()
    try:
        _startup_step("credential-bootstrap", bootstrap_local_legacy_credentials, Path(PBGDIR))
    except Exception as exc:
        _log(
            SERVICE,
            f"[credential-bootstrap] local rolling bootstrap failed: {type(exc).__name__}",
            level="ERROR",
            meta={"traceback": traceback.format_exc()},
        )
    startup_migrations_skipped = False
    try:
        migration_result = _startup_step("schema-migrations", run_startup_migrations, Path(PBGDIR))
        startup_migrations_skipped = bool(migration_result.get("skipped"))
        if migration_result["completed"]:
            _log(SERVICE, f"[startup-migrations] completed: {', '.join(migration_result['completed'])}", level="INFO")
    except Exception as exc:
        _log(SERVICE, f"[startup-migrations] failed and will retry: {exc}", level="ERROR")
    try:
        if not startup_migrations_skipped:
            credential_result = _startup_step("credential-migration", run_credential_migration, Path(PBGDIR),
                                            timing_callback=lambda timings: _log(SERVICE, "[startup-timing] credential-scan", level="INFO", meta=timings))
            if credential_result.get("phase") == "complete":
                _log(SERVICE, "[credential-migration] complete", level="INFO")
            elif credential_result.get("blocker_reason"):
                _log(
                    SERVICE,
                    f"[credential-migration] blocked in {credential_result.get('phase')}: "
                    f"{credential_result['blocker_reason']}",
                    level="WARNING",
                )
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}"
        try:
            persist_credential_migration_error(reason, Path(PBGDIR))
        except Exception as persist_exc:
            _log(
                SERVICE,
                f"[credential-migration] failed to persist blocker: {persist_exc}",
                level="ERROR",
            )
        _log(SERVICE, f"[credential-migration] failed and will retry: {reason}", level="ERROR")
    try:
        credential_reconciliation = _startup_step("credential-reconciliation", reconcile_pending_credentials, Path(PBGDIR))
        if credential_reconciliation.get("status") == "pending":
            _log(SERVICE, "[credential-reconciler] pending remote acknowledgements", level="INFO")
    except Exception as exc:
        _log(
            SERVICE,
            f"[credential-reconciler] startup recovery failed: {type(exc).__name__}",
            level="ERROR",
            meta={"traceback": traceback.format_exc()},
        )
    from api.vps import init as vps_init
    from api.v7_instances import init as v7_init
    from api.v8_instances import init as v8_init

    global _startup_serial
    _startup_serial = _read_serial()
    _log(SERVICE, f"[serial-watcher] startup serial: {_startup_serial}", level="INFO")

    # Clean up expired token files on startup
    try:
        from api.auth import cleanup_expired_tokens
        _n = cleanup_expired_tokens()
        if _n:
            _log(SERVICE, f"[auth] cleaned up {_n} expired token(s)", level="INFO")
    except Exception:
        pass

    _vps_monitor = None
    _vps_monitor_in_process = False
    lifecycle_tasks: list[asyncio.Task] = []
    try:
        monitor_unit = Path.home() / ".config" / "systemd" / "user" / "pbgui-vps-monitor.service"
        if monitor_unit.exists():
            from master.vps_monitor_client import RemoteLogStreamerProxy, VPSMonitorProxy

            monitor = VPSMonitorProxy()
            streamer = RemoteLogStreamerProxy(monitor.client)
            _log(SERVICE, "[lifespan] using persistent VPS monitor daemon", level="INFO")
        else:
            from master.async_logs import AsyncLogStreamer
            from master.async_monitor import VPSMonitor

            monitor = VPSMonitor()
            streamer = AsyncLogStreamer(monitor.pool)
            _vps_monitor_in_process = True
            if await asyncio.to_thread(_systemd_owns_current_api):
                _runtime_restart_reasons.append("VPS Monitor systemd migration required")
                _log(SERVICE, "[lifespan] using in-process VPS monitor compatibility mode", level="WARNING")
            else:
                _log(SERVICE, "[lifespan] using in-process VPS monitor", level="INFO")
        vps_init(monitor, streamer)
        v7_init(monitor)
        v8_init(monitor)
        db_tools_init(monitor)
        _vps_monitor = monitor

        # Start SSH connections + watchers in background so the server
        # can accept requests immediately (connections take ~2 min).
        async def _deferred_startup():
            await asyncio.sleep(0.1)
            await monitor.start()
            _log(SERVICE, "[lifespan] deferred startup complete", level="INFO")

        ai_started = monotonic()
        await ai_capabilities_prepare_startup()
        _log(SERVICE, "[startup-timing] ai-analysis-recovery", level="INFO",
             meta={"duration_seconds": round(monotonic() - ai_started, 3)})
        _startup_step("bt7_startup", bt7_startup)
        _startup_step("bt8_startup", bt8_startup)
        _startup_step("bt9_startup", bt9_startup)
        _startup_step("opt7_startup", opt7_startup)
        _startup_step("opt8_startup", opt8_startup)
        _startup_step("opt9_startup", opt9_startup)
        _startup_step("coin_data_startup", coin_data_startup)
        _startup_step("ohlcv_preload_startup", ohlcv_preload_startup)
        _startup_step("vps_manager_startup", vps_manager_startup)
        _startup_step("vast_startup", vast_startup)
        _startup_step("market_data_startup", market_data_startup)
        _startup_step("strategy_explorer_v8_startup", strategy_explorer_v8_startup)
        _startup_step("profit_sweep_startup", profit_sweep_startup)
        _startup_step("storage_startup", storage_startup)
        ai_started = monotonic()
        await ai_capabilities_startup()
        _log(SERVICE, "[startup-timing] ai-recovery", level="INFO",
             meta={"duration_seconds": round(monotonic() - ai_started, 3)})
        _startup_step("loop8_startup", loop8_startup)
        _startup_step("loop9_startup", loop9_startup)
        await restore_job_monitor()
        pb9_startup(app, restart_pending=_api_restart_pending, install_signal_hooks=True)

        lifecycle_tasks = [
            asyncio.create_task(_deferred_startup(), name="deferred-startup"),
            asyncio.create_task(_worker_watchdog_loop(), name="worker-watchdog"),
            asyncio.create_task(_serial_watcher_loop(), name="serial-watcher"),
        ]
        yield  # app runs here
    finally:
        _api_shutdown_started = True
        await _shutdown_requested_restart()
        await _close_restart_reads()
        for task in lifecycle_tasks:
            if not task.done():
                task.cancel()
        if lifecycle_tasks:
            await asyncio.gather(*lifecycle_tasks, return_exceptions=True)

        try:
            from backend.services.pbcoindata_process import reap_children
            reap_children()
        except Exception as exc:
            _log(SERVICE, f"[lifespan] PBCoinData child reaping failed: {type(exc).__name__}", level="ERROR", meta={"traceback": traceback.format_exc()})

        try:
            await loop8_shutdown()
        except Exception as exc:
            _log(SERVICE, f"[lifespan] pb8-loop shutdown failed: {type(exc).__name__}", level="ERROR", meta={"traceback": traceback.format_exc()})

        shutdown_steps = (
            ("pb9-loops", loop9_shutdown),
            ("backtest-v9", bt9_shutdown),
            ("pb9", lambda: pb9_shutdown(app)),
            ("auth", auth_shutdown),
            ("ai-chat", ai_chat_shutdown),
            ("live", live_shutdown),
            ("dashboard", dashboard_shutdown),
            ("heatmap", heatmap_shutdown),
            ("pareto-explorer", pareto_explorer_shutdown),
            ("strategy-explorer-v8", strategy_explorer_v8_shutdown),
            ("coin-data", coin_data_shutdown),
            ("market-data", market_data_shutdown),
            ("profit-sweep", profit_sweep_shutdown),
            ("vps-manager", vps_manager_shutdown),
            ("vast-input", vast_shutdown),
            ("cluster", cluster_shutdown),
            ("db-tools", db_tools_shutdown),
            ("storage", storage_shutdown),
            ("backtest-v7", bt7_shutdown),
            ("backtest-v8", bt8_shutdown),
            ("optimize-v7", opt7_shutdown),
            ("optimize-v8", opt8_shutdown),
            ("optimize-v9", opt9_shutdown),
        )

        async def _run_shutdown(name, shutdown_step):
            try:
                await shutdown_step()
            except Exception as exc:
                _log(
                    SERVICE,
                    f"[lifespan] {name} shutdown failed: {exc}",
                    level="ERROR",
                    meta={"traceback": traceback.format_exc()},
                )
        await asyncio.gather(
            *(_run_shutdown(name, shutdown_step) for name, shutdown_step in shutdown_steps),
            return_exceptions=True,
        )
        if _vps_monitor:
            try:
                await _vps_monitor.stop()
            except Exception as exc:
                _log(
                    SERVICE,
                    f"[lifespan] VPS monitor shutdown failed: {exc}",
                    level="ERROR",
                    meta={"traceback": traceback.format_exc()},
                )
            finally:
                _vps_monitor = None
        capability_heartbeat.close()


# ── FastAPI app ───────────────────────────────────────────────

app = FastAPI(
    lifespan=_lifespan,
    title="PBGui API",
    description=(
        "REST API + WebSocket for PBGui backend services.\n\n"
        "## Authentication\n"
        "All endpoints require an API token, passed through the HttpOnly browser session cookie "
        "or `Authorization: Bearer xxx` header.\n\n"
        "---\n\n"
        "## WebSocket — VPS Monitor (`/ws/vps`)\n"
        "Real-time VPS monitoring and log streaming.\n\n"
        "**Server → Client push messages:**\n"
        "- `{\"type\": \"state\", \"data\": {…}}` — full VPS state (connections, system metrics, instances, services)\n"
        "- `{\"type\": \"log_lines\", \"lines\": [...]}` — incremental remote log lines\n"
        "- `{\"type\": \"local_log_lines\", \"lines\": [...]}` — incremental local log lines\n\n"
        "**Client → Server commands:**\n"
        "- `{\"cmd\": \"get_logs\", \"host\": …, \"service\": …, \"lines\": 200}`\n"
        "- `{\"cmd\": \"subscribe_logs\", \"host\": …, \"service\": …}` / `unsubscribe_logs`\n"
        "- `{\"cmd\": \"restart_service\", \"host\": …, \"service\": …}`\n"
        "- `{\"cmd\": \"kill_instance\", \"host\": …, \"name\": …}`\n"
        "- `{\"cmd\": \"list_local_logs\"}` / `get_local_logs` / `subscribe_local_logs` / `unsubscribe_local_logs`\n\n"
        "---\n\n"
        "## WebSocket — Jobs (`/ws/jobs`)\n"
        "Pushes job queue state every 2 s. Auth via HttpOnly session cookie.\n\n"
        "**Server → Client:** `{\"type\": \"jobs\", \"data\": [...], \"timestamp\": ...}` — up to 50 pending/running jobs.\n\n"
        "---\n\n"
        "## WebSocket — Market Data (`/ws/market-data`)\n"
        "Pushes per-exchange status every 2 s. Auth via HttpOnly session cookie.\n\n"
        "**Query params:** `exchange` (required).\n\n"
        "**Server → Client:** `{\"type\": \"market_data_status\", \"exchange\": \"...\", \"running\": false, \"queued\": false, \"coins_done\": 0, \"coins_total\": 0, \"current_coin\": \"\", \"interval_seconds\": 0, \"coin_rows\": [...], \"timestamp\": ...}`.\n\n"
        "---\n\n"
        "## WebSocket — Heatmap Watch (`/ws/heatmap-watch`)\n"
        "Watches data file mtimes and notifies when heatmap data changes. Auth via HttpOnly session cookie.\n\n"
        "**Query params:** `exchange`, `dataset`, `coin` (all required).\n\n"
        "**Server → Client:** `{\"type\": \"updated\", \"mtime\": ...}` — sent when the underlying data files change (polls every 5 s).\n\n"
        "---\n\n"
        "## Additional WebSockets\n"
        "- `/ws/dashboard`: `balance_updated`, `income_updated`, `positions_updated`, `nav_request`, or `dashboard_action`.\n"
        "- `/ws/candles`: `candle`, `position`, `orders`, or `ping`. Query params: `user`, `symbol`, `tf`, `side`.\n"
        "- `/api/v7/ws/v7`: `{\"type\": \"instances\", \"data\": [...]}`.\n"
        "- `/api/v8/ws/v8`: PB8 live instance desired-state updates.\n"
        "- `/api/backtest-v7/ws/bt7`, `/api/backtest-v8/ws/bt7`, `/api/optimize-v7/ws/opt7`, and `/api/optimize-v8/ws/opt8`: `queue_update`; Backtest may also send `archive_update`.\n"
        "- `/api/vps-manager/ws`: `state`, `detail`, `result`, `error`, and command-specific response envelopes.\n"
    ),
    version=PBGUI_VERSION,
    openapi_tags=[
        {"name": "jobs", "description": "Background job queue — list, cancel, retry, delete, bulk-delete, view logs"},
        {"name": "market-data", "description": "Market data pipeline — status, trigger refresh, cancel, stop"},
        {"name": "heatmap", "description": "Gap / coverage heatmap — info, overview (with SSE progress streaming), minute-detail, mtime check"},
        {"name": "vps", "description": "VPS monitoring WebSocket (`/ws/vps`) — live metrics, log streaming, service control"},
    ],
)

_cors_origins, _cors_allow_credentials = _configured_cors()
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_credentials=_cors_allow_credentials,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Inside request-context and origin guards; event streams and archives bypass it.
app.add_middleware(HTTPCompressionMiddleware, minimum_size=1024, compresslevel=6)


@app.middleware("http")
async def redirect_unauthenticated_page(request: Request, call_next):
    """Bind request logging context and preserve browser login redirects."""
    supplied_request_id = request.headers.get("X-Request-ID", "")
    request_id = supplied_request_id if _REQUEST_ID_RE.fullmatch(supplied_request_id) else uuid4().hex
    operation = f"{request.method} {request.url.path}"
    with logging_context(request_id=request_id, operation=operation):
        response = await call_next(request)
        redirect = unauthenticated_page_redirect(request, response.status_code)
        response = redirect or response
        response.headers["X-Request-ID"] = request_id
        return response

# Register last so rejected browser requests never reach URL-based request logging.
app.add_middleware(BrowserOriginMiddleware)
app.add_middleware(ReadStreamMiddleware, owner=_read_stream_owner)

app.include_router(auth_router, prefix="/api/auth", tags=["auth"])
app.include_router(pb9_router, prefix="/api/pb9", tags=["pb9"])
app.include_router(v9_router, prefix="/api/v9", tags=["v9"])
app.include_router(v9_market_router, prefix="/api/v9", tags=["v9"])
app.include_router(ai_router, prefix="/api/ai", tags=["ai"])
app.include_router(support_debug_router, prefix="/api/debug", tags=["debug"])
app.include_router(api_keys_router, prefix="/api/api-keys", tags=["api-keys"])
app.include_router(dashboard_router, prefix="/api/dashboard", tags=["dashboard"])
app.include_router(dashboards_router, prefix="/api/dashboards", tags=["dashboards"])
app.include_router(db_tools_router, prefix="/api/db-tools", tags=["db-tools"])
app.include_router(storage_router, prefix="/api/storage", tags=["storage"])
app.include_router(jobs_router, prefix="/api/jobs", tags=["jobs"])
app.include_router(logging_router, prefix="/api/logging", tags=["logging"])
app.include_router(profit_sweep_router, prefix="/api/profit-sweep", tags=["profit-sweep"])
app.include_router(market_data_router, prefix="/api", tags=["market-data"])
app.include_router(heatmap_router, prefix="/api/heatmap", tags=["heatmap"])
app.include_router(vps_router, tags=["vps"])
app.include_router(vps_manager_router, prefix="/api/vps-manager", tags=["vps-manager"])
app.include_router(services_router, prefix="/api/services", tags=["services"])
app.include_router(live_router, prefix="/api/live", tags=["live"])
app.include_router(v7_router, prefix="/api/v7", tags=["v7"])
app.include_router(v8_router, prefix="/api/v8", tags=["v8"])
app.include_router(balance_calc_router, prefix="/api/balance-calc", tags=["balance-calc"])
app.include_router(coin_data_router, prefix="/api/coin-data", tags=["coin-data"])
app.include_router(backtest_v7_router, prefix="/api/backtest-v7", tags=["backtest-v7"])
app.include_router(backtest_v8_router, prefix="/api/backtest-v8", tags=["backtest-v8"])
app.include_router(backtest_v9_router, prefix="/api/backtest-v9", tags=["backtest-v9"])
app.include_router(cluster_router, prefix="/api/cluster", tags=["cluster"])
app.include_router(optimize_v7_router, prefix="/api/optimize-v7", tags=["optimize-v7"])
app.include_router(loop_optimizer_v8_router, prefix="/api/optimize-v8/loops", tags=["pb8-loops"])
app.include_router(loop_optimizer_v9_router, prefix="/api/optimize-v9/loops", tags=["pb9-loops"])
app.include_router(optimize_v8_router, prefix="/api/optimize-v8", tags=["optimize-v8"])
app.include_router(vast_v9_router, prefix="/api/vast-v9", tags=["vast-v9"])
app.include_router(optimize_v9_router, prefix="/api/optimize-v9", tags=["optimize-v9"])
app.include_router(vast_router, prefix="/api/vast", tags=["vast"])
app.include_router(pareto_explorer_router, prefix="/api/pareto-explorer", tags=["pareto-explorer"])
app.include_router(strategy_explorer_router, prefix="/api/strategy-explorer", tags=["strategy-explorer"])
app.include_router(strategy_explorer_v8_router, prefix="/api/strategy-explorer-v8", tags=["strategy-explorer-v8"])
app.include_router(strategy_explorer_v8_router, prefix="/api/strategy-explorer-v9",
                   dependencies=[Depends(strategy_explorer_pb9)], tags=["strategy-explorer-v9"])


@app.exception_handler(PB7ConfigurationError)
async def handle_pb7_configuration_error(request: Request, exc: PB7ConfigurationError):
    return JSONResponse(
        status_code=503,
        content={
            "error": "pb7_configuration_error",
            "detail": str(exc),
        },
    )


_notify_recent: dict[str, float] = {}
_NOTIFY_DEDUPE_SECONDS = 2.0

@app.post("/api/notify_log", tags=["ui"])
async def append_notify_log(request: Request, session: SessionToken = Depends(require_auth)):
    """Record a deduplicated UI notification through central logging."""
    try:
        body = await request.json()
        msg = str(body.get("msg", "")).strip()[:500]
        if not msg:
            return {"ok": True, "skipped": True}
        level = str(body.get("level", "info") or "info").strip().upper()[:12]
        now_ts = time_ns() / 1_000_000_000
        key = f"{level}:{msg}"
        for old_key, old_ts in list(_notify_recent.items()):
            if now_ts - old_ts > _NOTIFY_DEDUPE_SECONDS:
                _notify_recent.pop(old_key, None)
        if now_ts - _notify_recent.get(key, 0) <= _NOTIFY_DEDUPE_SECONDS:
            return {"ok": True, "duplicate": True}
        _notify_recent[key] = now_ts
        _log("PBV7UI", msg, level=level, meta={"operation": "append_notify_log"})
    except Exception as exc:
        _log(SERVICE, f"Failed to record UI notification: {exc}", level="WARNING", meta={"operation": "append_notify_log"})
    return {"ok": True}


frontend_dir = Path(__file__).resolve().parents[2] / "frontend"
if frontend_dir.exists():
    app.mount("/app", ConditionalStaticFiles(
        directory=str(frontend_dir), html=False,
        allowed_html={"help.html", "jobs_monitor.html"},
    ), name="frontend")


# ── WebSocket endpoints ───────────────────────────────────────

active_connections: list[WebSocket] = []

# Set of active /ws/dashboard connections (notified by PBData via internal POST)
dashboard_ws_clients: set[WebSocket] = set()


@app.websocket("/ws/jobs")
@authenticated_push_websocket
async def websocket_jobs(websocket: WebSocket):
    """WebSocket endpoint for real-time job updates."""
    active_connections.append(websocket)
    try:
        while True:
            from backend.services.task_queue import list_jobs
            jobs = list_jobs(states=["pending", "running"], limit=50)
            await websocket.send_json({
                "type": "jobs",
                "data": jobs,
                "timestamp": asyncio.get_event_loop().time()
            })
            await asyncio.sleep(2)
    except WebSocketDisconnect:
        if websocket in active_connections:
            active_connections.remove(websocket)
    except Exception as e:
        _log(SERVICE, f"[ws/jobs] Error: {e}", level="ERROR")
        if websocket in active_connections:
            active_connections.remove(websocket)

    finally:
        if websocket in active_connections:
            active_connections.remove(websocket)


@app.websocket("/ws/market-data")
@authenticated_push_websocket
async def websocket_market_data(websocket: WebSocket):
    """WebSocket endpoint for real-time market data status updates."""
    exchange = websocket.query_params.get("exchange", "").lower().strip()
    if not exchange:
        await websocket.send_json({"error": "Missing exchange parameter"})
        await websocket.close(code=1008)
        return
    active_connections.append(websocket)
    try:
        while True:
            from api.market_data import _get_exchange_status_key, _get_exchange_flag_prefix, _load_market_data_status
            from datetime import datetime
            status_key = _get_exchange_status_key(exchange)
            flag_prefix = _get_exchange_flag_prefix(exchange)
            if status_key and flag_prefix:
                all_status = _load_market_data_status()
                exchange_status = all_status.get(status_key, {})
                pbgdir = Path(__file__).resolve().parents[2]
                flag_path = pbgdir / "data" / "logs" / f"{flag_prefix}_run_now.flag"
                queued = flag_path.exists()
                running = bool(exchange_status.get("running", False))
                coins_data = exchange_status.get("coins", {})
                interval_s = int(exchange_status.get("interval_seconds", 0))
                coin_rows = []
                if isinstance(coins_data, dict):
                    now = datetime.now()
                    for coin, cst in sorted(coins_data.items()):
                        if not isinstance(cst, dict):
                            continue
                        last_fetch = str(cst.get("last_fetch") or "")
                        next_run = ""
                        if interval_s and last_fetch:
                            try:
                                last_fetch_clean = last_fetch.replace(" ", "T") if " " in last_fetch else last_fetch
                                last_dt = datetime.fromisoformat(last_fetch_clean)
                                next_run = max(0, int(interval_s - (now - last_dt).total_seconds()))
                            except Exception:
                                pass
                        api_res = cst.get("api_result", {})
                        coin_rows.append({
                            "coin": coin,
                            "last_fetch": last_fetch,
                            "result": cst.get("result", ""),
                            "lookback_days": cst.get("lookback_days", ""),
                            "minutes_written": api_res.get("minutes_written", "") if isinstance(api_res, dict) else "",
                            "newest_day": cst.get("newest_day", ""),
                            "next_run_in_s": next_run,
                            "note": cst.get("note") or cst.get("error") or "",
                        })
                await websocket.send_json({
                    "type": "market_data_status",
                    "exchange": exchange,
                    "running": running,
                    "queued": queued,
                    "coins_done": int(exchange_status.get("coins_done", 0)),
                    "coins_total": int(exchange_status.get("coins_total", 0)),
                    "current_coin": exchange_status.get("current_coin", ""),
                    "interval_seconds": interval_s,
                    "coin_rows": coin_rows,
                    "timestamp": asyncio.get_event_loop().time()
                })
            else:
                await websocket.send_json({"error": f"Unknown exchange: {exchange}"})
            await asyncio.sleep(2)
    except WebSocketDisconnect:
        if websocket in active_connections:
            active_connections.remove(websocket)
    except Exception as e:
        _log(SERVICE, f"[ws/market-data] Error: {e}", level="ERROR")
        if websocket in active_connections:
            active_connections.remove(websocket)

    finally:
        if websocket in active_connections:
            active_connections.remove(websocket)


@app.websocket("/ws/heatmap-watch")
@authenticated_push_websocket
async def websocket_heatmap_watch(websocket: WebSocket):
    """WebSocket endpoint: sends {type: 'updated', mtime: float} when data files change."""
    from api.heatmap import _latest_mtime
    exchange = websocket.query_params.get("exchange", "")
    dataset = websocket.query_params.get("dataset", "")
    coin = websocket.query_params.get("coin", "")
    last_mtime: float = 0.0
    try:
        while True:
            current = _latest_mtime(exchange, dataset, coin)
            if current != last_mtime:
                last_mtime = current
                await websocket.send_json({"type": "updated", "mtime": current})
            await asyncio.sleep(5)
    except WebSocketDisconnect:
        pass
    except Exception as e:
        _log(SERVICE, f"[ws/heatmap-watch] Error: {e}", level="ERROR")


@app.websocket("/ws/dashboard")
@authenticated_push_websocket
async def websocket_dashboard(websocket: WebSocket):
    """WebSocket endpoint for dashboard live updates.

    Clients receive {"type": "balance_updated"} whenever PBData writes
    fresh balance/position data to the database.
    """
    dashboard_ws_clients.add(websocket)
    try:
        while True:
            await asyncio.sleep(60)  # keep-alive; real pushes come from /api/internal/notify/balance
    except WebSocketDisconnect:
        pass
    except Exception as e:
        _log(SERVICE, f"[ws/dashboard] Error: {e}", level="ERROR")
    finally:
        dashboard_ws_clients.discard(websocket)


@app.websocket("/ws/candles")
async def websocket_candles(websocket: WebSocket):
    """WebSocket endpoint for live chart updates (Phase 2).

    Clients authenticate with the session cookie and subscribe with user/symbol/tf/side query parameters.
    They receive pre-formatted messages:
      {"type": "candle",   "candle":   [t,o,h,l,c,v]}
      {"type": "position", "position": {entry,size,upnl,side} | null}
      {"type": "orders",   "orders":   [{price,amount,side}, ...], "orders_unknown": bool}
    Data comes from ccxt.pro live streams when available, with polling fallback.
    """
    from api.dashboard import (register_chart_client, unregister_chart_client,
                                _set_event_loop)
    if await authenticate_websocket(websocket) is None:
        return

    user = websocket.query_params.get("user", "")
    symbol = websocket.query_params.get("symbol", "")
    tf = websocket.query_params.get("tf", "4h")
    side = websocket.query_params.get("side", "long")

    if not user or not symbol:
        await websocket.close(code=4002)
        return

    # Store event loop reference for the polling thread
    _set_event_loop(asyncio.get_running_loop())

    # One unified asyncio.Queue receives candle, position, and order messages
    q: asyncio.Queue = asyncio.Queue(maxsize=200)
    await register_chart_client(user, symbol, tf, side, q)

    try:
        while True:
            try:
                msg = await asyncio.wait_for(q.get(), timeout=30)
                await websocket.send_json(msg)
            except asyncio.TimeoutError:
                # No data for 30s — send heartbeat to detect dead connections
                try:
                    await asyncio.wait_for(
                        websocket.send_json({"type": "ping"}), timeout=5
                    )
                except Exception:
                    break
    except WebSocketDisconnect:
        pass
    except Exception as e:
        _log(SERVICE, f"[ws/candles] Error: {e}", level="ERROR")
    finally:
        await unregister_chart_client(user, symbol, tf, side, q)


@app.post("/api/internal/notify/balance")
async def internal_notify_balance(request: Request):
    """Internal endpoint called by PBData after writing balance/position data.

    Broadcasts {"type": "balance_updated"} to all connected /ws/dashboard clients.
    Only accepts requests from localhost.
    """
    client_host = request.client.host if request.client else ""
    if client_host not in ("127.0.0.1", "::1", "localhost"):
        raise HTTPException(status_code=403, detail="Internal endpoint")
    dead: set[WebSocket] = set()
    for ws in list(dashboard_ws_clients):
        try:
            await ws.send_json({"type": "balance_updated"})
        except Exception:
            dead.add(ws)
    dashboard_ws_clients.difference_update(dead)
    return {"ok": True, "notified": len(dashboard_ws_clients)}


@app.post("/api/internal/notify/income")
async def internal_notify_income(request: Request):
    """Internal endpoint called by PBData after writing history/income data.

    Broadcasts {"type": "income_updated", "user": "<name>"} to all /ws/dashboard clients.
    Clients filter by their configured user list — only reload when relevant.
    Only accepts requests from localhost.
    """
    client_host = request.client.host if request.client else ""
    if client_host not in ("127.0.0.1", "::1", "localhost"):
        raise HTTPException(status_code=403, detail="Internal endpoint")
    try:
        body = await request.json()
        user_name = body.get("user", "") if isinstance(body, dict) else ""
    except Exception:
        user_name = ""
    await profit_sweep_notify_income(user_name)
    dead: set[WebSocket] = set()
    for ws in list(dashboard_ws_clients):
        try:
            await ws.send_json({"type": "income_updated", "user": user_name})
        except Exception:
            dead.add(ws)
    dashboard_ws_clients.difference_update(dead)
    return {"ok": True, "notified": len(dashboard_ws_clients)}


@app.post("/api/internal/notify/positions")
async def internal_notify_positions(request: Request):
    """Internal endpoint called by PBData after writing position data.

    Reads the updated positions from DB and pushes them directly to all chart
    WebSocket subscribers watching that user (via dashboard._refresh_positions_for_user).
    Also broadcasts a dashboard positions update so Positions widgets reload the
    fresh local DB snapshot instead of waiting for the next income/balance event.
    This ensures the Orders widget entry line is corrected when PBData reconciles
    a position that was missed due to a WebSocket keepalive outage.
    Only accepts requests from localhost.
    """
    client_host = request.client.host if request.client else ""
    if client_host not in ("127.0.0.1", "::1", "localhost"):
        raise HTTPException(status_code=403, detail="Internal endpoint")
    try:
        body = await request.json()
        user_name = body.get("user", "") if isinstance(body, dict) else ""
    except Exception:
        user_name = ""
    try:
        from api.dashboard import refresh_positions_for_user
        await asyncio.get_running_loop().run_in_executor(
            None, refresh_positions_for_user, user_name
        )
    except Exception:
        pass
    dead: set[WebSocket] = set()
    for ws in list(dashboard_ws_clients):
        try:
            await ws.send_json({"type": "positions_updated", "user": user_name})
        except Exception:
            dead.add(ws)
    dashboard_ws_clients.difference_update(dead)
    return {"ok": True, "notified": len(dashboard_ws_clients)}


@app.post("/api/nav/request")
async def nav_request(request: Request, session: SessionToken = Depends(require_auth)):
    """Universal navigation bridge.

    Widget iframes POST ``{page: "...", params: {...}}`` here.
    The payload is broadcast as ``{type: "nav_request", ...}`` to all
    ``/ws/dashboard`` WebSocket clients so the browser-side dashboard shell can
    navigate without polling.
    """
    body: dict = {}
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON body")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="JSON body must be an object")

    page = body.get("page", "")
    action = body.get("action", "")
    params = body.get("params", {})
    if not page and not action:
        raise HTTPException(status_code=400, detail="Missing 'page' or 'action'")

    if action:
        _valid_actions = {
            'select_dashboard', 'new_dashboard', 'edit_dashboard',
            'save_dashboard', 'cancel_edit', 'delete_dashboard', 'refresh',
        }
        if action not in _valid_actions:
            raise HTTPException(status_code=400, detail="Invalid action")
        payload = {"type": "dashboard_action", "action": action, "params": params}
    else:
        payload = {"type": "nav_request", "page": page, "params": params}
    dead: set[WebSocket] = set()
    for ws in list(dashboard_ws_clients):
        try:
            await ws.send_json(payload)
        except Exception:
            dead.add(ws)
    dashboard_ws_clients.difference_update(dead)
    return {"ok": True, "notified": len(dashboard_ws_clients)}


# ── Docs endpoints ────────────────────────────────────────────

@app.get("/api/docs/index")
async def docs_index(lang: str = "EN", session: SessionToken = Depends(require_auth)):
    """Return the list of help topics for the given language.

    Returns ``[{title: str, file: str}, ...]`` where ``file`` is the bare
    filename (e.g. ``00_overview.md``) and ``title`` is the first ``#``
    heading or the filename.
    """
    ln = str(lang or "EN").strip().upper()
    root = Path(__file__).resolve().parents[2] / "docs"
    folder = "help_de" if ln == "DE" else "help"
    docs_dir = root / folder
    if not docs_dir.is_dir():
        return []

    result = []
    for p in sorted(docs_dir.glob("*.md")):
        title = p.name
        try:
            with open(p, "r", encoding="utf-8") as f:
                first = f.readline().strip()
            if first.startswith("#"):
                title = first.lstrip("#").strip() or p.name
        except Exception:
            pass
        result.append({"title": title, "file": p.name})
    return result


@app.get("/api/docs/content")
async def docs_content(file: str, lang: str = "EN", session: SessionToken = Depends(require_auth)):
    """Return the raw Markdown text for a help file.

    ``file`` must be a bare filename (no path separators), ``*.md`` only,
    and must exist in the appropriate ``docs/help[_de]/`` directory.
    """
    # Reject path traversal and non-markdown files
    safe_name = Path(file).name
    if safe_name != file or not safe_name.endswith(".md") or "/" in file or "\\" in file:
        raise HTTPException(status_code=400, detail="Invalid file parameter")

    ln = str(lang or "EN").strip().upper()
    root = Path(__file__).resolve().parents[2] / "docs"
    folder = "help_de" if ln == "DE" else "help"
    full_path = (root / folder / safe_name).resolve()

    # Must remain within the docs dir (additional safety)
    if not str(full_path).startswith(str((root / folder).resolve())):
        raise HTTPException(status_code=400, detail="Invalid file parameter")

    if not full_path.is_file():
        raise HTTPException(status_code=404, detail="File not found")

    try:
        content = full_path.read_text(encoding="utf-8")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Read error: {e}")

    return {"content": content}


# ── Help endpoints (FastAPI page, includes Strategy Explorer) ────────────────────────

@app.get("/api/help/index")
async def help_index(lang: str = "EN", session: SessionToken = Depends(require_auth)):
    """Return the list of help topics for the given language.
    
    Includes both general help docs and Strategy Explorer docs.
    Returns ``[{title: str, file: str, category: str}, ...]`` where ``category``
    is either "Help" or "Strategy Explorer".
    """
    ln = str(lang or "EN").strip().upper()
    root = Path(__file__).resolve().parents[2] / "docs"

    result = []
    
    # General help docs
    folder_help = "help_de" if ln == "DE" else "help"
    dirs = [(folder_help, "Help"), ("strategy_explorer_de" if ln == "DE" else "strategy_explorer", "Strategy Explorer")]
    
    for folder, category in dirs:
        docs_dir = root / folder
        if not docs_dir.is_dir():
            continue
        for p in sorted(docs_dir.glob("*.md")):
            # Skip movie_builder in main help (it's under Strategy Explorer)
            if folder == folder_help and p.name == "10_movie_builder.md":
                continue
            title = p.name
            try:
                with open(p, "r", encoding="utf-8") as f:
                    first = f.readline().strip()
                if first.startswith("#"):
                    title = first.lstrip("#").strip() or p.name
            except Exception:
                pass
            result.append({"title": title, "file": p.name, "category": category})
    return result


@app.get("/api/help/meta")
async def help_meta(session: SessionToken = Depends(require_auth)):
    """Return PBGui version metadata for the shared Help page."""
    return {"version": PBGUI_VERSION, "serial": PBGUI_SERIAL}


@app.get("/api/help/content")
async def help_content(file: str, lang: str = "EN", session: SessionToken = Depends(require_auth)):
    """Return the raw Markdown text for a help file.
    
    Automatically determines if file is in help or strategy_explorer directory.
    ``file`` must be a bare filename (no path separators), ``*.md`` only.
    """
    # Reject path traversal and non-markdown files
    safe_name = Path(file).name
    if safe_name != file or not safe_name.endswith(".md") or "/" in file or "\\" in file:
        raise HTTPException(status_code=400, detail="Invalid file parameter")

    ln = str(lang or "EN").strip().upper()
    root = Path(__file__).resolve().parents[2] / "docs"
    
    # Try help directory first, then strategy_explorer
    for folder in [("help_de" if ln == "DE" else "help"), 
                   ("strategy_explorer_de" if ln == "DE" else "strategy_explorer")]:
        full_path = (root / folder / safe_name).resolve()
        docs_base = (root / folder).resolve()
        
        # Must remain within the docs dir (additional safety)
        if not str(full_path).startswith(str(docs_base)):
            continue
        
        if full_path.is_file():
            try:
                content = full_path.read_text(encoding="utf-8")
                return {"content": content}
            except Exception as e:
                raise HTTPException(status_code=500, detail=f"Read error: {e}")
    
    raise HTTPException(status_code=404, detail="File not found")


# ── REST endpoints ────────────────────────────────────────────

@app.api_route("/static/plotly.min.js", methods=["GET", "HEAD"])
async def serve_plotly_js(request: Request):
    """Serve Plotly.js from the local Python package (no CDN needed)."""
    import plotly as _plotly
    path = Path(_plotly.__file__).parent / "package_data" / "plotly.min.js"
    return await ConditionalStaticFiles(directory=path.parent).get_response(path.name, request.scope)


@app.get("/", include_in_schema=False)
def root(
    request: Request,
    session: SessionToken | None = Depends(optional_auth),
):
    """UI root endpoint."""
    return build_root_entry_response(request=request, session=session)


@app.get("/health")
def health():
    """Health check endpoint."""
    return {
        "status": "ok",
        "websocket_clients": len(active_connections)
    }


@app.get("/api/server-status/stream")
async def server_status_stream(session: SessionToken = Depends(require_auth)):
    """Stream API and managed-daemon restart state changes."""
    queue: asyncio.Queue = asyncio.Queue()
    subscriber = (queue, asyncio.get_running_loop())
    _sse_subscribers.append(subscriber)

    async def event_gen():
        try:
            # Send initial state immediately
            payload = await _read_restart_status()
            payload["auth"] = auth_runtime_status()
            last_sent = json.dumps(payload, sort_keys=True)
            yield f"data: {json.dumps(payload)}\n\n"
            while True:
                force_send = False
                try:
                    # wait for change notification (or 25s keepalive)
                    notification = await asyncio.wait_for(queue.get(), timeout=25)
                    if notification is _SSE_CLOSE:
                        return
                    force_send = True
                except asyncio.TimeoutError:
                    pass

                payload = await _read_restart_status()
                payload["auth"] = auth_runtime_status()
                current_state = json.dumps(payload, sort_keys=True)
                if force_send or current_state != last_sent:
                    last_sent = current_state
                    yield f"data: {json.dumps(payload)}\n\n"
                else:
                    # keepalive comment so proxies don't close the connection
                    yield ": keepalive\n\n"
        except (GeneratorExit, asyncio.CancelledError, HTTPException):
            pass
        finally:
            if subscriber in _sse_subscribers:
                _sse_subscribers.remove(subscriber)

    return StreamingResponse(
        event_gen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/server-status")
async def server_status(session: SessionToken = Depends(require_auth)):
    """Read display state; full persisted admission checks belong to restart actions."""
    restart_block_reason = _restart_memory_block_reason()
    restart_blocked = bool(restart_block_reason)
    payload = await _read_restart_status()
    return {
        **payload,
        "restart_request": dict(_server_restart_request),
        "restart_blocked": restart_blocked,
        "restart_block_reason": restart_block_reason,
        "master_name": _local_master_name(),
        "auth": auth_runtime_status(),
    }


@app.post("/api/token-refresh")
async def token_refresh(request: Request, response: Response, session: SessionToken = Depends(require_auth)):
    """Extend the current token's expiry by another 24 hours.

    Called periodically by frontend pages to prevent token expiry
    while the user is actively using the page.
    """
    from api.auth import refresh_token, set_session_cookie
    updated = await asyncio.to_thread(refresh_token, session.token)
    if not updated:
        raise HTTPException(status_code=401, detail="Token refresh failed")
    set_session_cookie(response, request, updated)
    return {"ok": True, "expires_at": updated.expires_at}


def _acquire_api_restart_leases():
    """Acquire global, API, then update leases in one deadlock-safe order."""
    leases = []
    try:
        leases.append(acquire_service_lifecycle_lock(Path(PBGDIR), "all-services", "restart", timeout=5.0))
        leases.append(acquire_service_lifecycle_lock(Path(PBGDIR), "api-server", "restart", timeout=5.0))
        leases.append(acquire_master_restart_lock(Path(PBGDIR)))
        return tuple(leases)
    except Exception:
        for lease in reversed(leases):
            lease.release()
        raise


def _release_api_restart_leases(leases) -> None:
    """Release a complete restart reservation in reverse acquisition order."""
    for lease in reversed(tuple(leases)):
        lease.release()


def _detach_api_restart_lifecycle_leases(leases) -> None:
    """Prevent request-thread reentry after handing lifecycle leases to shutdown."""
    for lease in tuple(leases)[:2]:
        lease.detach()


def _direct_api_python(pbgdir: Path) -> Path:
    """Return the interpreter used for a direct API replacement."""
    for candidate in (
        pbgdir.parent / "venv_pbgui" / "bin" / "python",
        pbgdir.parent / "venv_pbgui312" / "bin" / "python",
        pbgdir.parent / "venv" / "bin" / "python",
        Path(sys.executable),
    ):
        if candidate.exists():
            return candidate
    raise ApiReplacementStartupError("No Python interpreter is available for API restart")


def _prepare_direct_api_replacement(*, console: bool):
    """Spawn and synchronously verify a child before the old API is signalled."""
    pbgdir = Path(PBGDIR)
    pid_file = pbgdir / "data" / "pid" / "api_server.pid"
    if not claim_api_pid(pid_file, pbgdir / "backend/services/PBApiServer.py", current_pid=os.getpid()):
        raise ApiPidOwnershipError("Another API process owns the PID file")
    if console:
        with _open_api_console_log() as console_log:
            replacement = spawn_api_replacement(
                _direct_api_python(pbgdir),
                pbgdir,
                os.getpid(),
                stdin=subprocess.DEVNULL,
                stdout=console_log,
                stderr=subprocess.STDOUT,
            )
    else:
        replacement = spawn_api_replacement(
            _direct_api_python(pbgdir),
            pbgdir,
            os.getpid(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    wait_for_api_replacement_ack(replacement)
    return replacement


async def _finish_restart_worker(function, *args, **kwargs):
    """Drain one owned synchronous step, including repeated request cancellation."""
    worker = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
    interrupted = False
    while True:
        try:
            return await asyncio.shield(worker), interrupted
        except asyncio.CancelledError:
            if worker.cancelled():
                raise
            interrupted = True


async def _perform_server_restart(on_wait):
    """Wait for protected work, then retain the established direct restart handoff."""
    global _api_restart_lease, _api_restart_handoff_task
    leases = ()
    replacement = None
    handed_off = False
    try:
        while True:
            try:
                leases, interrupted = await _finish_restart_worker(_acquire_api_restart_leases)
                if interrupted:
                    raise asyncio.CancelledError
                break
            except (ServiceLifecycleBusyError, MasterUpdateBusyError) as exc:
                on_wait(str(exc))
                await asyncio.sleep(1)
        restart_lease = leases[-1]
        _api_restart_lease = restart_lease
        # The executor thread may serve unrelated requests while this intent waits.
        # Transfer lock ownership now so it cannot reenter our lifecycle leases.
        _detach_api_restart_lifecycle_leases(leases)
        while True:
            restart_blocked, reason = await _restart_block_state()
            if restart_blocked:
                on_wait(reason or "Protected PBGui work is still running.")
                await asyncio.sleep(1)
                continue
            restart_state, interrupted = await _finish_restart_worker(_restart_status_payload)
            if interrupted:
                raise asyncio.CancelledError
            requested_units = {
                str(item.get("unit") or "")
                for item in restart_state.get("restart_services") or []
                if str(item.get("unit") or "") != _API_SYSTEMD_UNIT
            }
            stale_units = [str(item["unit"]) for item in _RUNTIME_SYSTEMD_SERVICES
                           if str(item["unit"]) in requested_units]
            stale_units.extend(sorted(unit for unit in requested_units
                                      if unit.startswith("pbgui-vast-") and unit not in stale_units))
            restart_labels = [str(item.get("label") or item.get("service") or "")
                              for item in restart_state.get("restart_services") or []]
            _log(SERVICE, "[restart] managed service restart requested by user: " + (
                ", ".join(restart_labels) or "API only"), level="WARNING")
            # Recheck after awaited status inspection; never interrupt new protected work.
            reason = _restart_memory_block_reason()
            if reason:
                on_wait(reason)
                await asyncio.sleep(1)
                continue
            break
        _server_restart_request.update(state="restarting", reason="")
        scheduled, interrupted = await _finish_restart_worker(_restart_current_api_systemd_unit, stale_units)
        if stale_units and not scheduled:
            raise HTTPException(status_code=409, detail="Managed daemon restarts require the systemd user service installation")
        if not scheduled:
            if interrupted:
                raise asyncio.CancelledError
            replacement, interrupted = await _finish_restart_worker(_prepare_direct_api_replacement, console=True)
            if interrupted:
                raise asyncio.CancelledError

        async def _do_restart():
            """Own accepted handoff until shutdown, failure or the systemd watchdog."""
            global _api_restart_lease
            signalled = False
            try:
                await asyncio.sleep(0.3)
                _close_server_status_streams()
                await _close_restart_reads()
                if scheduled:
                    await asyncio.sleep(_SYSTEMD_RESTART_WATCHDOG_SECONDS)
                    _log(SERVICE, "[restart] scheduled systemd handoff did not stop the API; restart reservation released", level="ERROR")
                    return
                await asyncio.sleep(0)
                if replacement is None:
                    raise RuntimeError("Replacement API acknowledgement is missing")
                # Signal is a nonblocking exact-identity operation. Do not admit new
                # work between SIGTERM and the lifespan's shutdown cleanup.
                signal_exact_process(replacement.old_identity, signal.SIGTERM)
                signalled = True
                await asyncio.Future()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                _log(SERVICE, f"[restart] handoff failed: {exc}", level="ERROR", meta={"traceback": traceback.format_exc()})
            finally:
                try:
                    if replacement is not None and not signalled:
                        await _finish_restart_worker(cancel_api_replacement, replacement)
                finally:
                    if _api_restart_lease is restart_lease:
                        _api_restart_lease = None
                    _release_api_restart_leases(leases)
                    if not signalled and not asyncio.current_task().cancelling():
                        _server_restart_request.update(state="failed", reason="The scheduled restart did not stop the API. Check service status.")
                        _start_restart_reads()

        _api_restart_handoff_task = asyncio.create_task(_do_restart(), name="api-restart-handoff")
        handed_off = True
        return {"ok": True, "message": "Restarting PBGui services...",
                "api_instance_id": _api_instance_id, "restart_services": restart_labels}
    except HTTPException:
        raise
    except (ServiceLifecycleBusyError, MasterUpdateBusyError, ApiPidOwnershipError) as exc:
        raise HTTPException(status_code=409, detail=f"Cannot restart PBGui services: {exc}") from exc
    except Exception as exc:
        _log(SERVICE, f"[restart] preparation failed: {exc}", level="ERROR", meta={"traceback": traceback.format_exc()})
        raise HTTPException(status_code=500, detail=f"Could not prepare PBGui restart: {exc}") from exc
    finally:
        if not handed_off:
            try:
                if replacement is not None:
                    await _finish_restart_worker(cancel_api_replacement, replacement)
            finally:
                if leases and _api_restart_lease is leases[-1]:
                    _api_restart_lease = None
                _release_api_restart_leases(leases)


@app.post("/api/server-restart")
async def server_restart(session: SessionToken = Depends(require_auth)):
    """Keep one owned restart intent; acknowledge waiting separately from scheduling."""
    global _server_restart_task, _server_restart_request
    if ((_server_restart_task is not None and not _server_restart_task.done())
            or (_api_restart_handoff_task is not None and not _api_restart_handoff_task.done())):
        return {"ok": True, "api_instance_id": _api_instance_id,
                "restart_request": dict(_server_restart_request)}
    notification = asyncio.get_running_loop().create_future()
    _server_restart_request = {"state": "preparing", "reason": ""}

    def waiting(reason):
        """Publish bounded progress and wake the original HTTP request once."""
        _server_restart_request.update(state="waiting", reason=str(reason)[:2000])
        if not notification.done():
            notification.set_result(None)

    async def run():
        """Own admission leases and errors until scheduling or deterministic shutdown."""
        try:
            return await _perform_server_restart(waiting)
        except asyncio.CancelledError:
            _server_restart_request.update(state="cancelled", reason="API shutdown cancelled the pending restart.")
            raise
        except HTTPException as exc:
            _server_restart_request.update(state="failed", reason=str(exc.detail)[:2000])
            raise

    task = asyncio.create_task(run(), name="api-restart-request")
    _server_restart_task = task
    # Observe errors even if a queued request's browser has disconnected.
    task.add_done_callback(lambda finished: None if finished.cancelled() else finished.exception())
    try:
        await asyncio.wait((task, notification), return_when=asyncio.FIRST_COMPLETED)
        if task.done():
            return task.result()
        return {"ok": True, "message": "Restart queued; waiting for protected work.",
                "api_instance_id": _api_instance_id, "restart_request": dict(_server_restart_request)}
    except asyncio.CancelledError:
        # A disconnected caller does not revoke its already registered restart intent.
        raise
    finally:
        if not notification.done():
            notification.cancel()


async def _shutdown_requested_restart() -> None:
    """Join the accepted restart handoff during API shutdown."""
    global _api_restart_handoff_task, _server_restart_task
    request_task = _server_restart_task
    if request_task is not None and request_task is not asyncio.current_task():
        if not request_task.done():
            request_task.cancel()
        await asyncio.gather(request_task, return_exceptions=True)
    _server_restart_task = None
    task = _api_restart_handoff_task
    if task is not None and task is not asyncio.current_task():
        # Let a just-created handoff establish its finally block before cancelling.
        await asyncio.sleep(0)
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    _api_restart_handoff_task = None


class PBGuiUvicornServer(uvicorn.Server):
    """Close API-owned read streams after listener close, before graceful drain."""

    async def _wait_tasks_to_complete(self) -> None:
        """Wake SSE clients before Uvicorn waits for connections and lifespan exit."""
        global _api_shutdown_started
        if not self.force_exit:
            _api_shutdown_started = True
            try:
                _close_server_status_streams()
                await _close_restart_reads()
            except Exception as exc:
                _log(SERVICE, f"[shutdown] read stream cleanup failed: {type(exc).__name__}", level="ERROR",
                     meta={"traceback": traceback.format_exc()})
        await super()._wait_tasks_to_complete()


def _run_api_server(config) -> None:
    """Retain Uvicorn's signal handling and nonzero startup-failure exit status."""
    server = PBGuiUvicornServer(config)
    try:
        server.run()
    except KeyboardInterrupt:
        pass
    if not server.started:
        sys.exit(3)


class PBApiServer:
    """
    FastAPI server daemon for PBGui.

    Lifecycle (same pattern as other services):
        api = PBApiServer()
        api.run()        # Start daemon in background
        api.stop()       # Stop daemon
        api.is_running() # Check if running
        api.restart()    # Stop + start
    """

    def __init__(self):
        self.piddir = Path(f'{PBGDIR}/data/pid')
        if not self.piddir.exists():
            self.piddir.mkdir(parents=True)
        self.pidfile = Path(f'{self.piddir}/api_server.pid')
        self.my_pid = None

        # Configuration (persisted in pbgui.ini)
        self._host = None
        self._port = None

    # ── Configuration properties (persisted in pbgui.ini) ──

    @property
    def host(self) -> str:
        """Bind address (0.0.0.0 = all interfaces, 127.0.0.1 = localhost only)."""
        if self._host is None:
            val = load_ini("api_server", "host")
            self._host = val.strip() if val and val.strip() else "0.0.0.0"
        return self._host

    @host.setter
    def host(self, value: str):
        if self._host != value:
            self._host = value.strip() if value else "0.0.0.0"
            save_ini("api_server", "host", self._host)

    @property
    def port(self) -> int:
        """API server port (default: 8000)."""
        if self._port is None:
            val = load_ini("api_server", "port")
            self._port = int(val) if val and val.isdigit() else 8000
        return self._port

    @port.setter
    def port(self, value: int):
        if self._port != value:
            self._port = max(1024, min(65535, value))
            save_ini("api_server", "port", str(self._port))

    # ── PID management (same pattern as PBRun, PBData, etc.) ──

    def load_pid(self):
        """Load PID from pidfile into self.my_pid."""
        if self.pidfile.exists():
            with open(self.pidfile) as f:
                pid = f.read().strip()
                try:
                    self.my_pid = int(pid) if pid.isnumeric() else None
                except ValueError:
                    self.my_pid = None

    def save_pid(self):
        """Write current process PID to pidfile. Called from the daemon process."""
        self.my_pid = os.getpid()
        from backend.core.secure_files import atomic_write_private_text

        atomic_write_private_text(self.pidfile, f"{self.my_pid}\n")

    def claim_pid(
        self,
        expected_old_pid: int | None = None,
        expected_old_create_time: float | None = None,
    ) -> bool:
        """Atomically claim PID ownership, optionally waiting for an old API process."""
        claimed = claim_api_pid(
            self.pidfile,
            Path(PBGDIR) / "backend/services/PBApiServer.py",
            expected_old_pid=expected_old_pid,
            expected_old_create_time=expected_old_create_time,
        )
        if claimed:
            self.my_pid = os.getpid()
        return claimed

    # ── Daemon lifecycle ──

    def is_running(self) -> bool:
        """Check if the API server daemon is running."""
        self.load_pid()
        if not self.my_pid:
            return False
        try:
            snapshot_api_owner(self.pidfile, Path(PBGDIR) / "backend/services/PBApiServer.py", self.my_pid)
            return True
        except ApiPidOwnershipError:
            return False

    def run(self):
        """Start the API server daemon in the background."""
        if not self.is_running():
            # Small delay + re-check to avoid double-spawn on rapid restart requests.
            sleep(0.3)
            if self.is_running():
                return
            pbgdir = Path(PBGDIR)
            venv_python = self._get_venv_python()
            cmd = [venv_python, '-u', str(PurePath(f'{pbgdir}/backend/services/PBApiServer.py'))]

            # Set environment variables for config
            env = os.environ.copy()
            env["PBGUI_API_HOST"] = self.host
            env["PBGUI_API_PORT"] = str(self.port)

            with _open_api_console_log() as console_log:
                subprocess.Popen(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=console_log,
                    stderr=subprocess.STDOUT,
                    cwd=pbgdir,
                    text=True,
                    env=env,
                    start_new_session=True,
                )
            count = 0
            while True:
                if count > 5:
                    _log(SERVICE, 'Error: Can not start API server', level='ERROR')
                    break
                sleep(2)
                if self.is_running():
                    break
                count += 1

    def stop(self):
        """Stop the API server daemon."""
        self.load_pid()
        if not self.my_pid:
            return
        try:
            owner = snapshot_api_owner(self.pidfile, Path(PBGDIR) / "backend/services/PBApiServer.py", self.my_pid)
        except ApiPidOwnershipError:
            return
        _log(SERVICE, 'Stop: API server', level='INFO')
        if signal_exact_process(owner, signal.SIGTERM) and not wait_for_exact_process_exit(owner, 5.0):
            if signal_exact_process(owner, signal.SIGKILL):
                wait_for_exact_process_exit(owner, 5.0)
        if exact_process_alive(owner):
            raise ExactProcessSignalError(
                f"API PID {owner.pid} remains alive after stop signals"
            )
        release_api_pid(self.pidfile, owner)

    def restart(self):
        """Restart the API server daemon (stop if running, then start)."""
        if self.is_running():
            self.stop()
        self.run()

    def _get_venv_python(self) -> str:
        """Get the path to the virtual environment Python executable."""
        venv_candidates = [
            Path(f"{PBGDIR}/../venv_pbgui/bin/python"),
            Path(f"{PBGDIR}/../venv_pbgui312/bin/python"),
            Path(f"{PBGDIR}/../venv/bin/python"),
        ]
        for venv_py in venv_candidates:
            if venv_py.exists():
                # Return the venv path (not .resolve()) so that the
                # venv's site-packages are on sys.path at runtime.
                return str(venv_py)
        return sys.executable


if __name__ == "__main__":
    _console_log_handle = _redirect_api_console_output()
    server = PBApiServer()
    try:
        expected_owner = acknowledge_api_handoff_from_environment(
            server.pidfile,
            Path(PBGDIR) / "backend/services/PBApiServer.py",
        )
        if not server.claim_pid(
            expected_owner.pid if expected_owner else None,
            expected_owner.create_time if expected_owner else None,
        ):
            _log(SERVICE, 'Already running - exit', level='INFO')
            sys.exit(0)
    except (ApiPidOwnershipError, ValueError) as exc:
        _log(SERVICE, f"API PID ownership failed: {exc}", level="ERROR")
        sys.exit(1)

    host = os.getenv("PBGUI_API_HOST", server.host)
    port = int(os.getenv("PBGUI_API_PORT", str(server.port)))

    _log(SERVICE, f"Starting PBGui API Server on {host}:{port}")
    _log(SERVICE, f"Docs: http://{host}:{port}/docs")
    _log(SERVICE, f"Frontend: http://{host}:{port}/app/jobs_monitor.html")

    _setup_api_logging()

    config = uvicorn.Config(
        app,
        host=host,
        port=port,
        log_level="info",
        log_config=None,
        timeout_graceful_shutdown=10,
    )
    _run_api_server(config)
