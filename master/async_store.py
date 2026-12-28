"""
Async in-memory store for VPS monitoring data.

Central data hub: monitoring tasks write here, WebSocket clients read.
Uses asyncio.Event to wake WebSocket push loops instantly on data change
(no polling interval needed).
"""

from __future__ import annotations

import asyncio
import copy
import time
from dataclasses import dataclass, field
from typing import Any, Optional


@dataclass
class SystemMetrics:
    """Latest system metrics from a VPS."""
    timestamp: float = 0.0
    cpu: float = 0.0
    cpu_60s: float = 0.0
    cpu_60s_window: float = 0.0
    cpu_60s_samples: int = 0
    cpu_threshold_since: float = 0.0
    cpu_threshold_duration: float = 0.0
    mem_total: int = 0
    mem_available: int = 0
    mem_percent: float = 0.0
    mem_60s_peak: float = 0.0
    mem_60s_window: float = 0.0
    mem_used: int = 0
    disk_total: int = 0
    disk_used: int = 0
    disk_free: int = 0
    disk_percent: float = 0.0
    disk_60s_peak: float = 0.0
    disk_60s_window: float = 0.0
    swap_total: int = 0
    swap_used: int = 0
    swap_free: int = 0
    swap_percent: float = 0.0
    swap_60s_peak: float = 0.0
    swap_60s_window: float = 0.0

    @classmethod
    def from_json(cls, data: dict) -> "SystemMetrics":
        """Parse from the remote agent's JSON output."""
        mem = data.get("mem", [0, 0, 0, 0])
        disk = data.get("disk", [0, 0, 0, 0])
        swap = data.get("swap", [0, 0, 0, 0])
        return cls(
            timestamp=data.get("ts", 0.0),
            cpu=data.get("cpu", 0.0),
            cpu_60s=data.get("cpu_60s", 0.0),
            cpu_60s_window=data.get("cpu_60s_window", 0.0),
            cpu_60s_samples=data.get("cpu_60s_samples", 0),
            cpu_threshold_since=data.get("cpu_threshold_since", 0.0),
            cpu_threshold_duration=data.get("cpu_threshold_duration", 0.0),
            mem_total=mem[0] if len(mem) > 0 else 0,
            mem_available=mem[1] if len(mem) > 1 else 0,
            mem_percent=mem[2] if len(mem) > 2 else 0.0,
            mem_60s_peak=data.get("mem_60s_peak", 0.0),
            mem_60s_window=data.get("mem_60s_window", 0.0),
            mem_used=mem[3] if len(mem) > 3 else 0,
            disk_total=disk[0] if len(disk) > 0 else 0,
            disk_used=disk[1] if len(disk) > 1 else 0,
            disk_free=disk[2] if len(disk) > 2 else 0,
            disk_percent=disk[3] if len(disk) > 3 else 0.0,
            disk_60s_peak=data.get("disk_60s_peak", 0.0),
            disk_60s_window=data.get("disk_60s_window", 0.0),
            swap_total=swap[0] if len(swap) > 0 else 0,
            swap_used=swap[1] if len(swap) > 1 else 0,
            swap_free=swap[2] if len(swap) > 2 else 0,
            swap_percent=swap[3] if len(swap) > 3 else 0.0,
            swap_60s_peak=data.get("swap_60s_peak", 0.0),
            swap_60s_window=data.get("swap_60s_window", 0.0),
        )

    def to_dict(self) -> dict:
        return {
            "timestamp": self.timestamp,
            "cpu": self.cpu,
            "cpu_60s": self.cpu_60s,
            "cpu_60s_window": self.cpu_60s_window,
            "cpu_60s_samples": self.cpu_60s_samples,
            "cpu_threshold_since": self.cpu_threshold_since,
            "cpu_threshold_duration": self.cpu_threshold_duration,
            "mem_total": self.mem_total,
            "mem_available": self.mem_available,
            "mem_percent": self.mem_percent,
            "mem_60s_peak": self.mem_60s_peak,
            "mem_60s_window": self.mem_60s_window,
            "mem_used": self.mem_used,
            "disk_total": self.disk_total,
            "disk_used": self.disk_used,
            "disk_free": self.disk_free,
            "disk_percent": self.disk_percent,
            "disk_60s_peak": self.disk_60s_peak,
            "disk_60s_window": self.disk_60s_window,
            "swap_total": self.swap_total,
            "swap_used": self.swap_used,
            "swap_free": self.swap_free,
            "swap_percent": self.swap_percent,
            "swap_60s_peak": self.swap_60s_peak,
            "swap_60s_window": self.swap_60s_window,
        }


class VPSStore:
    """
    Thread-safe in-memory store for all VPS monitoring data.

    All monitor tasks write here; WebSocket clients read via get_full_state().
    The ``changed`` event is set on every write — WebSocket push loops
    await it for instant delivery.
    """

    def __init__(self):
        # Per-host data
        self.system: dict[str, SystemMetrics] = {}
        self.instances: dict[str, list[dict]] = {}
        self.v7_instances: dict[str, list[dict]] = {}  # v7 config details per host
        self.v8_instances: dict[str, list[dict]] = {}
        self.v9_instances: dict[str, list[dict]] = {}
        self.v9_snapshot_times: dict[str, tuple[float, float]] = {}
        self.host_meta: dict[str, dict] = {}
        self.services: dict[str, dict] = {}
        self.streams: dict[str, dict] = {}  # stream diagnostics per host
        self.bot_logs: dict[str, dict[str, list[str]]] = {}  # old bot log files per host

        # asyncio.Event — set on every data update, cleared by readers
        self.changed = asyncio.Event()

        # UI settings (persisted in pbgui.ini)
        self._ui_settings: dict[str, str] = {}

    # ── Writers (called by monitor tasks) ───────────────────

    def update_system(self, hostname: str, metrics: SystemMetrics):
        """Update system metrics for a host."""
        self.system[hostname] = metrics
        self.changed.set()

    def update_instances(self, hostname: str, data: list[dict]):
        """Update bot metadata without discarding fresh live process metrics."""
        stream = self.streams.get(hostname) or {}
        last_update = float(stream.get("last_update") or 0)
        live_fresh = (
            stream.get("active") is True
            and not stream.get("stale")
            and last_update > 0
            and time.time() - last_update <= 15
        )
        if live_fresh:
            previous = {
                (str(item.get("p") or "7"), str(item.get("u") or item.get("name") or "")): item
                for item in self.instances.get(hostname, [])
            }
            for item in data:
                old = previous.get((str(item.get("p") or "7"), str(item.get("u") or item.get("name") or "")))
                if not old or "cpu_60s_window" not in old:
                    continue
                old_start = float(old.get("st") or 0)
                new_start = float(item.get("st") or 0)
                if old_start > 0 and new_start > 0 and old_start != new_start:
                    continue
                for key in ("c", "cpu_60s", "cpu_60s_window"):
                    if key in old:
                        item[key] = old[key]
                old_memory = old.get("m")
                new_memory = item.get("m")
                if isinstance(old_memory, list) and isinstance(new_memory, list) and len(old_memory) >= 10 and len(new_memory) >= 10:
                    new_memory[0] = old_memory[0]
                    new_memory[9] = old_memory[9]
        self.instances[hostname] = data
        self.changed.set()

    def update_instances_live(self, hostname: str, bots: list[dict]):
        """Merge live CPU/RSS/Swap from the metrics stream into existing instance entries.

        Only overwrites cpu (``c``), 60s cpu, rss (``m[0]``) and swap (``m[9]``);
        preserves the log-derived counters already collected into the instance snapshot.
        """
        existing = self.instances.get(hostname, [])
        if not existing:
            return
        merge_map = {
            (str(b.get("p") or "7"), b["name"]): b
            for b in bots if b.get("name")
        }
        for inst in existing:
            name = inst.get("u") or inst.get("name")
            live = merge_map.get((str(inst.get("p") or "7"), name))
            if not live:
                continue
            inst["c"] = live.get("cpu", inst.get("c", 0))
            inst["cpu_60s"] = live.get("cpu_60s", inst.get("cpu_60s", 0))
            inst["cpu_60s_window"] = live.get("cpu_60s_window", inst.get("cpu_60s_window", 0))
            rss = live.get("rss_mb", 0)
            if rss > 0 and "m" in inst and isinstance(inst["m"], list) and len(inst["m"]) >= 1:
                inst["m"][0] = int(rss * 1024 * 1024)
            swap = live.get("swap_mb", 0)
            if "m" in inst and isinstance(inst["m"], list) and len(inst["m"]) >= 10:
                inst["m"][9] = int(swap * 1024 * 1024)
        self.changed.set()

    def update_v7_instances(self, hostname: str, data: list[dict]):
        """Update v7 instance details (config_version, running_version, enabled_on)."""
        self.v7_instances[hostname] = data
        self.changed.set()

    def update_v8_instances(self, hostname: str, data: list[dict], *,
                            snapshot_generated_at: float | None = None,
                            snapshot_checked_at: float | None = None):
        """Publish copied PB8 rows with freshness bound to this exact collection."""
        self._update_native_instances("8", hostname, data, snapshot_generated_at=snapshot_generated_at,
                                      snapshot_checked_at=snapshot_checked_at)

    def update_v9_instances(self, hostname: str, data: list[dict], *,
                            snapshot_generated_at: float | None = None,
                            snapshot_checked_at: float | None = None):
        """Publish native PB9 rows through the same freshness contract as PB8."""
        self._update_native_instances("9", hostname, data, snapshot_generated_at=snapshot_generated_at,
                                      snapshot_checked_at=snapshot_checked_at)
        self.v9_snapshot_times.pop(hostname, None)
        if snapshot_generated_at is not None and snapshot_checked_at is not None:
            self.v9_snapshot_times[hostname] = (snapshot_generated_at, snapshot_checked_at)

    def _update_native_instances(self, version: str, hostname: str, data: list[dict], *,
                                 snapshot_generated_at=None, snapshot_checked_at=None):
        """Copy and stamp a validated snapshot without trusting agent-provided row stamps."""
        rows = copy.deepcopy(data)
        for row in rows:
            # Never trust stamp fields supplied by an agent or preserve them on invalidation.
            row.pop("snapshot_generated_at", None)
            row.pop("snapshot_checked_at", None)
            if snapshot_generated_at is not None and snapshot_checked_at is not None:
                row["snapshot_generated_at"] = snapshot_generated_at
                row["snapshot_checked_at"] = snapshot_checked_at
        getattr(self, "v" + version + "_instances")[hostname] = rows
        self.changed.set()

    def update_bot_logs(self, hostname: str, data: dict[str, Any]):
        """Update bot log file listings for a host.

        The collector may return either the legacy flat list format or a
        structured mapping with `errors`/`tracebacks`/`sidebar` groups.
        Store a flat sidebar-friendly view here; callers that need the richer
        structure should keep using the raw collector payload directly.
        """
        normalized: dict[str, list[str]] = {}
        for bot_name, payload in (data or {}).items():
            if isinstance(payload, list):
                normalized[str(bot_name)] = [str(item) for item in payload]
                continue
            if isinstance(payload, dict):
                sidebar = payload.get("sidebar")
                if isinstance(sidebar, list):
                    normalized[str(bot_name)] = [str(item) for item in sidebar]
                    continue
                merged: list[str] = []
                for key in ("errors", "tracebacks"):
                    values = payload.get(key)
                    if isinstance(values, list):
                        merged.extend(str(item) for item in values)
                normalized[str(bot_name)] = merged
        self.bot_logs[hostname] = normalized
        self.changed.set()

    def update_host_meta(self, hostname: str, data: dict):
        """Merge host metadata collected via SSH for a host."""
        current = dict(self.host_meta.get(hostname, {}))
        current.update(data)
        self.host_meta[hostname] = current
        self.changed.set()

    def update_services(self, results: dict):
        """Update service check results (all hosts at once)."""
        self.services = results
        self.changed.set()

    def update_stream_info(self, hostname: str, info: dict):
        """Update stream diagnostics for a host."""
        current = dict(self.streams.get(hostname, {}))
        current.update(info)
        self.streams[hostname] = current
        self.changed.set()

    def remove_host(self, hostname: str):
        """Remove all data for a host."""
        self.system.pop(hostname, None)
        self.instances.pop(hostname, None)
        self.v7_instances.pop(hostname, None)
        self.v8_instances.pop(hostname, None)
        self.v9_instances.pop(hostname, None)
        self.v9_snapshot_times.pop(hostname, None)
        self.host_meta.pop(hostname, None)
        self.streams.pop(hostname, None)
        # Don't clear services — they're host-keyed inside the dict
        self.services.pop(hostname, None)
        self.changed.set()

    # ── UI settings ─────────────────────────────────────────

    def set_ui_setting(self, key: str, value: str):
        self._ui_settings[key] = value

    def load_ui_settings(self):
        """Load UI settings from pbgui.ini."""
        from backend.core.pbgui_purefunc import load_ini
        for key in ("compact",):
            val = load_ini("vps_monitor_ui", key)
            if val:
                self._ui_settings[key] = val
        # debug_logging lives in [vps_monitor] section
        val = load_ini("vps_monitor", "debug_logging")
        if val:
            self._ui_settings["debug_logging"] = val

    # ── Reader (called by WebSocket push) ───────────────────

    def get_full_state(self, connection_summary: dict,
                       local_logs: list[str]) -> dict:
        """Build the complete state dict, matching the old WSServer format.

        Parameters
        ----------
        connection_summary : dict
            Output of ``AsyncSSHPool.get_status_summary()``.
        local_logs : list[str]
            Log file names in `data/logs/`.
        """
        return {
            "connections": connection_summary,
            "system": {
                h: m.to_dict() for h, m in self.system.items()
            },
            "instances": self.instances,
            "v7_instances": self.v7_instances,
            "v8_instances": self.v8_instances,
            "v9_instances": self.v9_instances,
            "v9_snapshot_times": dict(self.v9_snapshot_times),
            "host_meta": self.host_meta,
            "streams": self.streams,
            "services": self.services,
            "bot_logs": self.bot_logs,
            "local_logs": local_logs,
            "timestamp": time.time(),
            "ui_settings": dict(self._ui_settings),
        }
