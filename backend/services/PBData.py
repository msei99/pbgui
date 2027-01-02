if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import ast
import psutil
import subprocess
import sys
import os
from contextlib import asynccontextmanager
from pathlib import Path, PurePath
from time import sleep
from datetime import date, datetime, timedelta, timezone
import platform
import traceback
from dataclasses import dataclass
from math import isfinite
from backend.core.pbgui_purefunc import IniSnapshot, PBGDIR, load_ini_snapshot, save_ini
import json
import re
from pathlib import Path as _Path
from backend.database.Database import Database
from backend.database.database_lock import acquire_database_lock
from backend.credentials.User import Users
from collections import defaultdict
import asyncio
import random
from backend.core.logging_helpers import human_log as _human_log, set_service_min_level, is_debug_enabled

SERVICE = "PBData"
DB_MAINTENANCE_PROTOCOL = 1
from backend.market.Exchange import MAX_PRIVATE_WS_GLOBAL, set_ws_limits, Exchange as _Exchange
from backend.core.ini_watcher import IniWatcher
from backend.market.market_data import get_daily_hour_coverage_for_dataset, get_effective_enabled_coins, load_market_data_config, set_enabled_coins
from backend.core.rate_limit_budget import RateLimitBudget, EXCHANGE_RATE_LIMITS, get_weight
from backend.market.hyperliquid_best_1m import update_latest_hyperliquid_1m_api_for_coin
from backend.market.binance_best_1m import update_latest_binance_1m_for_coin
from backend.market.candle_public_clients import PublicCandleClients
from backend.market.okx_best_1m import update_latest_okx_1m_for_coin
from backend.market.bitget_best_1m import update_latest_bitget_1m_for_coin
from backend.services.inventory_cache import refresh_coin as _refresh_inventory_coin


@dataclass(frozen=True)
class PBDataRuntimeConfig:
    """Fully validated, immutable PBData runtime configuration."""

    ws_max: int = MAX_PRIVATE_WS_GLOBAL
    log_level: str = "INFO"
    pollers_delay_seconds: float = 60.0
    poll_interval_combined_seconds: int = 90
    poll_interval_history_seconds: int = 300
    poll_interval_executions_seconds: int = 1800
    poll_interval_balance_seconds: int = 300
    poll_interval_positions_seconds: int = 300
    poll_interval_orders_seconds: int = 60
    latest_1m_interval_seconds: int = 1800
    latest_1m_coin_pause_seconds: float = 2.0
    latest_1m_api_timeout_seconds: float = 30.0
    latest_1m_min_lookback_days: int = 2
    latest_1m_max_lookback_days: int = 4
    binance_latest_1m_interval_seconds: int = 3600
    binance_latest_1m_coin_pause_seconds: float = 0.5
    binance_latest_1m_api_timeout_seconds: float = 30.0
    binance_latest_1m_min_lookback_days: int = 2
    binance_latest_1m_max_lookback_days: int = 7
    bybit_latest_1m_interval_seconds: int = 3600
    bybit_latest_1m_coin_pause_seconds: float = 0.5
    bybit_latest_1m_api_timeout_seconds: float = 30.0
    bybit_latest_1m_min_lookback_days: int = 2
    bybit_latest_1m_max_lookback_days: int = 7
    okx_latest_1m_interval_seconds: int = 3600
    okx_latest_1m_coin_pause_seconds: float = 0.5
    okx_latest_1m_api_timeout_seconds: float = 30.0
    okx_latest_1m_min_lookback_days: int = 2
    okx_latest_1m_max_lookback_days: int = 7
    bitget_latest_1m_interval_seconds: int = 3600
    bitget_latest_1m_coin_pause_seconds: float = 0.5
    bitget_latest_1m_api_timeout_seconds: float = 30.0
    bitget_latest_1m_min_lookback_days: int = 2
    bitget_latest_1m_max_lookback_days: int = 7
    shared_rest_user_pause_seconds: float = 0.75
    shared_rest_pause_by_exchange: tuple[tuple[str, float], ...] = (("hyperliquid", 3.0), ("bybit", 3.0))
    price_watch_timeout: float = 120.0
    rest_semaphore_acquire_timeout: float = 5.0
    fetch_users: tuple[str, ...] = ()
    trades_users: tuple[str, ...] = ()


class PBDataConfigError(ValueError):
    """A safe configuration error identifying only its section and key."""

    def __init__(self, section: str, key: str):
        self.section = section
        self.key = key
        super().__init__(f"invalid [{section}] {key}")


def _bybit_cycle_window(now_utc: datetime | None = None) -> tuple[datetime, date, date, bool]:
    """Return one stable UTC snapshot for current-day refresh and finalization."""
    value = now_utc or datetime.now(timezone.utc)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    value = value.astimezone(timezone.utc)
    current_day = value.date()
    return value, current_day, current_day - timedelta(days=1), (value.hour, value.minute) >= (0, 15)


def _queue_daily_checksum_jobs(*, publish_ready: bool, day: date | None = None) -> list[str]:
    """Queue at most one automatic publish/reference job per UTC day."""
    from backend.market.market_data_integrity import SUPPORTED_EXCHANGES, catalog_summary
    from backend.services.task_queue import enqueue_unique_job

    snapshot = load_ini_snapshot()

    def setting(key: str) -> str:
        if not snapshot.has_option("market_data", key):
            return ""
        return str(snapshot.get("market_data", key) or "").strip()

    day_s = (day or datetime.now(timezone.utc).date()).isoformat()
    queued: list[str] = []
    reference_archive = setting("checksum_reference_archive")
    if reference_archive:
        result = enqueue_unique_job(
            job_type="ohlcv_checksum_reference",
            payload={"archive": reference_archive},
            exchange="bybit",
            dedupe_key=f"ohlcv-checksum-reference:{reference_archive}:{day_s}",
            states=("pending", "running", "done"),
        )
        if result.created:
            queued.append(result.job_id)

    publish_enabled = setting("checksum_publish_enabled").lower() in {"true", "1", "yes", "on"}
    publish_archive = setting("checksum_publish_archive")
    catalog_ready = (
        all(
            bool(catalog_summary(exchange=exchange).get("initial_scan_complete"))
            for exchange in SUPPORTED_EXCHANGES
        )
        if publish_ready and publish_enabled and publish_archive
        else False
    )
    if publish_ready and publish_enabled and publish_archive and catalog_ready:
        result = enqueue_unique_job(
            job_type="ohlcv_checksum_publish",
            payload={"archive": publish_archive},
            exchange="bybit",
            dedupe_key=f"ohlcv-checksum-publish:{publish_archive}:{day_s}",
            states=("pending", "running", "done"),
        )
        if result.created:
            queued.append(result.job_id)
    return queued


async def _wait_for_flag(flag_path: _Path, timeout: float) -> bool:
    """Wait until flag_path is created (or timeout expires).

    Uses Linux inotify so the coroutine sleeps with zero CPU usage and wakes
    up immediately when the file appears.  Falls back to 5-second polling if
    inotify is unavailable (non-Linux or permission error).

    Returns True if the flag was detected, False on timeout.
    """
    # If flag already exists (e.g. clicked during a run), consume and return immediately.
    if flag_path.exists():
        try:
            flag_path.unlink(missing_ok=True)
        except Exception:
            pass
        return True

    import struct as _struct
    import ctypes as _ct

    try:
        _libc = _ct.CDLL(None, use_errno=True)
        # inotify_init1(IN_NONBLOCK)
        _ifd = _libc.inotify_init1(0o4000)
        if _ifd < 0:
            raise OSError("inotify_init1 failed")
        # Watch the parent directory for file creation / atomic rename
        _wd = _libc.inotify_add_watch(
            _ifd,
            str(flag_path.parent).encode(),
            0x100 | 0x80 | 0x08,  # IN_CREATE | IN_MOVED_TO | IN_CLOSE_WRITE
        )
        if _wd < 0:
            os.close(_ifd)
            raise OSError("inotify_add_watch failed")

        # Check again after setting up the watch (race-free)
        if flag_path.exists():
            try:
                _libc.inotify_rm_watch(_ifd, _wd)
                os.close(_ifd)
            except Exception:
                pass
            try:
                flag_path.unlink(missing_ok=True)
            except Exception:
                pass
            return True

        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        _fname = flag_path.name.encode()

        def _readable():
            try:
                data = os.read(_ifd, 4096)
                offset = 0
                while offset + 16 <= len(data):
                    _wd2, _mask, _cookie, nlen = _struct.unpack_from('iIII', data, offset)
                    name = data[offset + 16: offset + 16 + nlen].rstrip(b'\x00')
                    offset += 16 + nlen
                    if name == _fname and not fut.done():
                        fut.set_result(True)
                        return
            except Exception:
                pass

        loop.add_reader(_ifd, _readable)
        try:
            return await asyncio.wait_for(asyncio.shield(fut), timeout=timeout)
        except asyncio.TimeoutError:
            return False
        finally:
            loop.remove_reader(_ifd)
            try:
                _libc.inotify_rm_watch(_ifd, _wd)
                os.close(_ifd)
            except Exception:
                pass
    except Exception:
        # Fallback: 5-second polling (non-Linux or inotify unavailable)
        elapsed = 0.0
        while elapsed < timeout:
            if flag_path.exists():
                try:
                    flag_path.unlink(missing_ok=True)
                except Exception:
                    pass
                return True
            await asyncio.sleep(5.0)
            elapsed += 5.0
        return False


async def _bounded_shutdown_step(awaitable, timeout: float, label: str) -> bool:
    """Run one shutdown awaitable without letting cancellation-resistant I/O block exit."""
    task = asyncio.ensure_future(awaitable)
    done, _pending = await asyncio.wait({task}, timeout=max(0.0, timeout))
    if task not in done:
        task.cancel()
        _human_log(SERVICE, f"[shutdown] {label} timed out after {timeout:g}s", level="WARNING")
        return False
    try:
        task.result()
        return True
    except asyncio.CancelledError:
        return False
    except Exception as exc:
        _human_log(SERVICE, f"[shutdown] {label} failed: {exc}", level="WARNING")
        return False


def _prune_coin_status_map(saved_coins: dict | None, enabled_coins: list[str]) -> dict:
    enabled = {
        str(coin).strip().upper()
        for coin in (enabled_coins or [])
        if str(coin).strip()
    }
    if not enabled or not isinstance(saved_coins, dict):
        return {}
    pruned: dict = {}
    for coin, coin_status in saved_coins.items():
        coin_key = str(coin).strip().upper()
        if coin_key in enabled and isinstance(coin_status, dict):
            pruned[coin_key] = coin_status
    return pruned


async def _notify_api_balance():
    """Fire-and-forget: POST to FastAPI to fan-out balance_updated to all /ws/dashboard clients.

    Called via asyncio.create_task() after each successful update_balances() write.
    Errors are silently swallowed — a missed notification is not critical.
    """
    import urllib.request
    from backend.core.pbgui_purefunc import load_ini
    try:
        port_val = load_ini("api_server", "port")
        port = int(port_val) if port_val and str(port_val).isdigit() else 8000
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/internal/notify/balance",
            data=b"",
            method="POST",
        )
        await asyncio.to_thread(urllib.request.urlopen, req, None, 2)
    except Exception as e:
        try:
            _human_log(SERVICE, f"[notify] balance notification to API failed: {e}", level='DEBUG')
        except Exception:
            pass


async def _notify_api_positions(user_name: str = ""):
    """Fire-and-forget: POST to FastAPI so chart subscribers get refreshed entry lines.

    Called via asyncio.create_task() after each successful update_positions() write.
    The API server reads the updated DB row and pushes it to all chart WS clients
    watching that user — this ensures the Orders widget clears stale Entry lines even
    when the WS missed the original 'position closed' event.
    Errors are silently swallowed — a missed notification is not critical.
    """
    import urllib.request
    from backend.core.pbgui_purefunc import load_ini
    try:
        port_val = load_ini("api_server", "port")
        port = int(port_val) if port_val and str(port_val).isdigit() else 8000
        body = json.dumps({"user": user_name}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/internal/notify/positions",
            data=body,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        await asyncio.to_thread(urllib.request.urlopen, req, None, 2)
    except Exception as e:
        try:
            _human_log(SERVICE, f"[notify] positions notification to API failed: {e}", level='DEBUG')
        except Exception:
            pass


async def _notify_api_income(user_name: str = ""):
    """Fire-and-forget: POST to FastAPI to fan-out income_updated to all /ws/dashboard clients.

    Called via asyncio.create_task() after each successful update_history() write.
    user_name is forwarded so clients can filter and only reload for their configured user(s).
    Errors are silently swallowed — a missed notification is not critical.
    """
    import urllib.request
    from backend.core.pbgui_purefunc import load_ini
    try:
        port_val = load_ini("api_server", "port")
        port = int(port_val) if port_val and str(port_val).isdigit() else 8000
        body = json.dumps({"user": user_name}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/internal/notify/income",
            data=body,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        await asyncio.to_thread(urllib.request.urlopen, req, None, 2)
    except Exception as e:
        try:
            _human_log(SERVICE, f"[notify] income notification to API failed: {e}", level='DEBUG')
        except Exception:
            pass


async def _notify_api_poller_metrics(payload: dict):
    """POST the latest PBData poller metrics to the API server memory cache."""
    import urllib.request
    from backend.core.pbgui_purefunc import load_ini
    try:
        port_val = load_ini("api_server", "port")
        port = int(port_val) if port_val and str(port_val).isdigit() else 8000
        body = json.dumps(payload or {}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/services/internal/poller-metrics",
            data=body,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        await asyncio.to_thread(urllib.request.urlopen, req, None, 2)
    except Exception as e:
        try:
            _human_log(SERVICE, f"[notify] poller metrics update to API failed: {e}", level='DEBUG')
        except Exception:
            pass


async def _notify_api_fetch_summary(payload: dict):
    """POST the latest PBData fetch summary to the API server memory cache."""
    import urllib.request
    from backend.core.pbgui_purefunc import load_ini
    try:
        port_val = load_ini("api_server", "port")
        port = int(port_val) if port_val and str(port_val).isdigit() else 8000
        body = json.dumps(payload or {}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/services/internal/fetch-summary",
            data=body,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        await asyncio.to_thread(urllib.request.urlopen, req, None, 2)
    except Exception as e:
        try:
            _human_log(SERVICE, f"[notify] fetch summary update to API failed: {e}", level='DEBUG')
        except Exception:
            pass


async def _notify_api_market_data_status(payload: dict):
    """POST the latest market-data status to the API server memory cache."""
    import urllib.request
    from backend.core.pbgui_purefunc import load_ini
    try:
        port_val = load_ini("api_server", "port")
        port = int(port_val) if port_val and str(port_val).isdigit() else 8000
        body = json.dumps(payload or {}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/market-data/internal/status",
            data=body,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        await asyncio.to_thread(urllib.request.urlopen, req, None, 2)
    except Exception as e:
        try:
            _human_log(SERVICE, f"[notify] market data status update to API failed: {e}", level='DEBUG')
        except Exception:
            pass


class PBData():
    def __init__(self):
        # Refuse startup before creating runtime resources during unresolved recovery.
        with acquire_database_lock(Path(PBGDIR)):
            pass
        self.piddir = Path(f'{PBGDIR}/data/pid')
        if not self.piddir.exists():
            self.piddir.mkdir(parents=True)
        self.pidfile = Path(f'{self.piddir}/pbdata.pid')
        self.my_pid = None
        self.db = Database()
        self.users = Users()
        self._fetch_users = []
        self._trades_users = []
        self._runtime_config = PBDataRuntimeConfig()
        self._config_generation = None
        self._config_changed = None
        self._config_schedule_changed = None
        self._config_reload_task = None
        self._ini_watcher = IniWatcher()
        self._price_exchange_tasks = {}
        self._price_exchange_config = {}
        # Track which symbols we have already subscribed to per exchange
        self._price_subscribed_symbols = {}

        # In-memory buffer for latest prices per (user, symbol).
        # Key: (user_name, symbol) -> (timestamp, price)
        self._price_buffer = {}
        # Async lock protecting _price_buffer
        self._price_buffer_lock = asyncio.Lock()
        # Flush interval in seconds for buffered price writes
        self._price_flush_interval = 10.0
        # Background writer task handle
        self._price_writer_task = None

        # Enable/disable price buffering via env var `PB_PRICE_BUFFER` (default: enabled)
        self._price_buffer_enabled = True

        # (IO tracking removed) -- process/db IO debugging variables removed

        self._history_rest_last = {}
        # Log level used when a REST slot is busy and an update is skipped.
        # Default to 'DEBUG' to avoid spamming the logs; set to 'INFO' when
        # you want to surface these events without treating them as warnings.
        self._rest_slot_busy_log_level = 'DEBUG'
        # Log level used when the debounce flusher gives up after retries.
        # These events are informational in normal operation; set to 'DEBUG'
        # so they don't fill logs during normal runs.
        self._debounce_giveup_log_level = 'DEBUG'
        self._last_fetch_users_snapshot = set()
        self._last_exchange_queue_counts = {}
        self._last_queue_log_ts = 0.0
        self._queue_log_every_secs = 60.0
        self._last_loop_log_ts = 0.0
        self._loop_log_every_secs = 60.0
        self._last_mapping_log_ts_by_exchange = {}
        self._price_ticks_count = {}
        # network error log throttle map: (exchange,user) -> ts
        self._last_network_error_log_ts = {}
        self._network_error_log_throttle = 30.0
        # Max number of symbols to subscribe in one watch_tickers call
        self._price_subscribe_chunk_size = 20
        # Per-exchange overrides for subscribe chunk sizes (symbols per watch_tickers call)
        self._price_subscribe_chunk_size_by_exchange = {
            'hyperliquid': 5,
            'bitget': 5,
            'binance': 5,
            # Bybit watch_tickers often yields one symbol per await; single-symbol
            # chunks prevent active positions from being starved by faster symbols.
            'bybit': 1,
        }
        # Stagger (ms) between starting private ws watchers to avoid bursts
        self._private_ws_stagger_ms = 200
        # Pause (s) between per-user REST calls in shared pollers to avoid bursts
        # Default small pause to reduce rate-limit triggers; can be overridden per-exchange
        # Tuned defaults to reduce observed 429s; adjust via pbgui.ini later if needed
        self._shared_rest_user_pause = 0.75
        self._shared_rest_pause_by_exchange = {
            # Increase hyperliquid pause to reduce 429s observed under load
            'hyperliquid': 3.0,
            # Increased to reduce REST fallback bursts that triggered 429s
            # (mitigation A): raised from 1.0 -> 3.0 seconds
            'bybit': 3.0,
        }
        # Per-exchange semaphore limits for REST slot gating are defined
        # near _rest_semaphores (see _rest_semaphore_limits_by_exchange).
        # Per-exchange limit for how many distinct users the price watcher may track
        # Some exchanges (hyperliquid) enforce a hard cap on tracked users for websocket topics.
        self._price_subscribe_user_limit_by_exchange = {
            'hyperliquid': 10,
        }
        self._mapping_rebuild_min_interval = 300.0  # seconds per exchange
        self._pollers_delay_seconds = 60.0
        self._pollers_enabled_after_ts = datetime.now().timestamp() + self._pollers_delay_seconds
        self._last_pollers_delay_log_after_ts = None
        # Shared poller intervals (seconds)
        self._shared_combined_interval_seconds = 90
        self._shared_history_interval_seconds = 300
        self._shared_executions_interval_seconds = 1800
        # Balance has its own (longer) cadence — purely informational, no rush.
        self._poll_interval_balance_seconds = 300
        # Positions cadence — only changes after fills/liquidations.
        self._poll_interval_positions_seconds = 300
        # Orders cadence — position-per-symbol calls are expensive on HL; 60 s is still fresh enough.
        self._poll_interval_orders_seconds = 60
        # Users whose balance/positions/orders should be refreshed on the next combined cycle
        # (set by history/executions pollers when new entries are detected).
        self._balance_stale_users: set = set()
        self._positions_stale_users: set = set()
        self._orders_stale_users: set = set()
        # Flag to restart shared poller tasks when intervals change
        self._poll_intervals_changed = False
        # Last loaded ws_max value from pbgui.ini (so we only reapply when changed)
        self._ws_max_loaded = None
        # Last loaded log_level for PBData (string like 'DEBUG'/'INFO')
        self._log_level_loaded = None
        # Snapshot of last trimmed allowed users per exchange to avoid repeated logs
        self._price_subscribe_trim_snapshot = {}
        # Track recent network-demoted users per exchange to avoid mass demotion
        self._exchange_network_error_users = defaultdict(dict)  # exchange -> {user_name: timestamp}
        self._network_error_locks = {}
        # Time window (seconds) during which only one demotion is allowed per exchange
        self._network_demotion_window = 60
        # Per-exchange backoff state and error tracking
        self._exchange_backoff_until = {}  # exchange -> timestamp until which we should backoff
        self._exchange_history_backoff_until = {}  # history-only backoff (long_history_poll) – does NOT block combined poller
        self._exchange_error_timestamps = defaultdict(list)  # exchange -> [ts1, ts2, ...]
        self._error_window_seconds = 30
        self._error_threshold = 6
        self._backoff_duration_seconds = 60
        # Timeout (seconds) used for asyncio.wait_for around ccxt.pro watch_* calls
        # Increase on slow VPS if you see ping-pong RequestTimeouts.
        self._price_watch_timeout = 120
        # Websocket restart-once state: track one restart per (exchange,user)
        # and consecutive successful watch messages to clear the restart marker.
        self._ws_restarted_once = set()  # set of (exchange, user_name)
        self._ws_success_counts = defaultdict(int)  # (exchange, user_name) -> consecutive successes
        self._ws_success_required = 3  # successes required to clear restart marker
        # Base sleep (s) before re-creating client. Increased to reduce
        # synchronized reconnect storms when many watchers detect keepalive
        # timeouts simultaneously.
        self._ws_restart_sleep = 1.5  # base sleep (s) before re-creating client
        # Per-exchange semaphore limiting concurrent reconnect attempts to 2.
        # When a Bybit/Hyperliquid server event drops all N connections at once,
        # without throttling all N tasks race to reconnect simultaneously, overwhelming
        # the asyncio event loop and delaying ping-pong for other exchanges.
        # Semaphore(2) lets at most 2 reconnects proceed at the same time; the rest
        # queue up naturally, spreading the reconnect storm over several seconds.
        self._exchange_reconnect_sem: dict = {}  # exchange -> asyncio.Semaphore(2)
        # Per-user last fetch timestamps (key: (user_name, kind) -> epoch seconds)
        # kind in {'balances','positions','orders','history'}
        self._last_fetch_ts = defaultdict(dict)
        # If a shared history poll takes longer than this (s) consider exchange overloaded
        # Increase threshold to avoid overly-aggressive backoffs for slower history endpoints
        self._long_poll_threshold_seconds = 60
        # Metrics task handle
        self._metrics_task = None
        # Metrics sampling interval (seconds), configurable via env PB_METRICS_INTERVAL
        self._metrics_interval = 10
        # ── Poller metrics (observable via API) ──────────────────
        # Per-exchange counters / timestamps that the GUI can display.
        # Published to the API server memory cache every _metrics_interval.
        self._poller_metrics = defaultdict(lambda: {
            'combined_last_ts': 0,        # epoch of last combined-poller cycle finish
            'combined_cycle_ms': 0,       # duration of last combined cycle (ms)
            'combined_users': 0,          # users polled in last combined cycle
            'history_last_ts': 0,         # epoch of last history-poller cycle finish
            'history_cycle_ms': 0,        # duration of last history cycle (ms)
            'history_users': 0,           # users polled in last history cycle
            'market_data_last_ts': 0,     # epoch of last market-data cycle finish
            'market_data_coins': 0,       # coins processed in last market-data cycle
            'rate_limit_429': 0,          # cumulative 429 count since startup
            'errors': 0,                  # cumulative error count since startup
            'rest_slot_timeouts': 0,      # cumulative REST slot timeout count
        })
        # ── Rate-limit budgets (token bucket per exchange) ───────
        self._rate_budgets: dict[str, RateLimitBudget] = {}
        # Per-exchange lock: ensures only ONE poller (combined/history/executions)
        # draws from the budget at a time, preventing concurrent token starvation.
        self._budget_poller_locks: dict[str, asyncio.Lock] = {}
        for _exch_name, _cfg in EXCHANGE_RATE_LIMITS.items():
            self._rate_budgets[_exch_name] = RateLimitBudget(**_cfg)
            self._budget_poller_locks[_exch_name] = asyncio.Lock()
        # (IO debugging disabled) -- per-metrics-cycle DB/process IO logging removed
        # Latest 1m candles (API) auto-refresh settings
        self._latest_1m_enabled = True
        self._latest_1m_interval_seconds = 1800
        self._latest_1m_coin_pause_seconds = 2.0
        self._latest_1m_api_timeout_seconds = 30.0
        self._latest_1m_min_lookback_days = 2
        self._latest_1m_max_lookback_days = 4
        self._latest_1m_gap_stale_minutes = 15
        self._latest_1m_hist_interval_seconds = 1800
        self._latest_1m_last_hist_scan_ts = 0.0
        self._latest_1m_task = None
        # Binance latest 1m auto-refresh settings
        self._binance_latest_1m_enabled = True
        self._binance_latest_1m_interval_seconds = 3600
        self._binance_latest_1m_coin_pause_seconds = 0.5
        self._binance_latest_1m_api_timeout_seconds = 30.0
        self._binance_latest_1m_min_lookback_days = 2
        self._binance_latest_1m_max_lookback_days = 7
        self._binance_latest_1m_task = None
        # Bybit latest 1m auto-refresh settings
        self._bybit_latest_1m_enabled = True
        self._bybit_latest_1m_interval_seconds = 3600
        self._bybit_latest_1m_coin_pause_seconds = 0.5
        self._bybit_latest_1m_api_timeout_seconds = 30.0
        self._bybit_latest_1m_min_lookback_days = 2
        self._bybit_latest_1m_max_lookback_days = 7
        self._bybit_latest_1m_task = None
        # OKX latest 1m auto-refresh settings
        self._okx_latest_1m_enabled = True
        self._okx_latest_1m_interval_seconds = 3600
        self._okx_latest_1m_coin_pause_seconds = 0.5
        self._okx_latest_1m_api_timeout_seconds = 30.0
        self._okx_latest_1m_min_lookback_days = 2
        self._okx_latest_1m_max_lookback_days = 7
        self._okx_latest_1m_task = None
        # Bitget latest 1m auto-refresh settings
        self._bitget_latest_1m_enabled = True
        self._bitget_latest_1m_interval_seconds = 3600
        self._bitget_latest_1m_coin_pause_seconds = 0.5
        self._bitget_latest_1m_api_timeout_seconds = 30.0
        self._bitget_latest_1m_min_lookback_days = 2
        self._bitget_latest_1m_max_lookback_days = 7
        self._bitget_latest_1m_task = None
        self._market_data_status: dict = {}
        self._market_data_status_lock = asyncio.Lock()
        self._market_data_status_generation = 0
        self._market_data_status_pending_generations: dict[str, int] = {}
        self._market_data_status_notify_task = None
        self._market_data_status_notify_interval = 5.0
        # Caller-side private-client manager (Queue + background manager task)
        # This manager serializes private-client creation requests from PBData
        # so that check+reserve logic can be performed atomically on the caller
        # side and duplicate cap-warning log spam is avoided.
        self._private_client_queue = None
        self._private_client_manager_task = None
        # manager_state contains transient reservation set and warned flags
        self._private_client_manager_state = {
            'inflight': set(),                # set of keys currently reserved by manager
            'warned_global': False,           # whether a global-cap warning was emitted
            'warned_per_exch': {},            # exchange -> bool
        }

        # REST-fallback throttling: per-exchange semaphores to limit concurrent
        # REST calls issued as fallbacks when WS handlers cannot persist data.
        self._rest_semaphores = {}
        # Tunable per-exchange concurrent REST slots (lower for sensitive exchanges)
        self._rest_semaphore_limits_by_exchange = {
            'bybit': 1,
            'hyperliquid': 2,
        }
        self._default_rest_semaphore_limit = 3
        # How long (s) to wait to acquire a REST slot before skipping the update
        self._rest_semaphore_acquire_timeout = 5.0

        # Debounce settings for WS-driven DB writes (seconds)
        self._debounce_interval_by_kind = {
            'balances': 2.0,
            'positions': 2.0,
            'orders': 5.0,
        }
        # Maximum time we'll retry gated REST writes before giving up (seconds)
        self._debounce_max_retry_seconds = 30.0

        # In-memory debounce buffers: { kind: { user_name: { 'user': User, 'first_ts': float, 'task': asyncio.Task } } }
        self._debounce_buffers = {
            'balances': {},
            'positions': {},
            'orders': {},
        }

        # Register with Exchange to be notified when private clients are closed
        try:
            from backend.market.Exchange import register_private_client_close_listener
            # register a small synchronous callback that schedules the async clear
            def _on_closed_cb(exchange_id, user_name):
                try:
                    loop = asyncio.get_running_loop()
                    loop.create_task(self._private_manager_maybe_clear_flags_for_exchange(exchange_id))
                except Exception:
                    pass
            register_private_client_close_listener(_on_closed_cb)
        except Exception:
            pass

        # Synchronous compatibility paths get one coherent initial generation.
        self._load_settings()





    # Logging is centralized via the module-level `_log_central` function.

    def _build_config_candidate(self, snapshot: IniSnapshot) -> PBDataRuntimeConfig:
        """Build one complete candidate without mutating live runtime state."""
        defaults = PBDataRuntimeConfig()

        def raw(section: str, key: str, default):
            if not snapshot.has_option(section, key):
                return default
            value = snapshot.get(section, key).strip()
            if not value:
                raise PBDataConfigError(section, key)
            return value

        def number(section: str, key: str, default, *, integer=False, allow_zero=False):
            value = raw(section, key, default)
            if not isinstance(value, str):
                return default
            try:
                parsed = float(value)
                if not isfinite(parsed) or parsed < 0 or (parsed == 0 and not allow_zero):
                    raise ValueError
                converted = int(parsed) if integer else parsed
                if converted < 0 or (converted == 0 and not allow_zero):
                    raise ValueError
                return converted
            except (TypeError, ValueError, OverflowError) as exc:
                raise PBDataConfigError(section, key) from exc

        def users(key: str) -> tuple[str, ...]:
            value = raw("pbdata", key, ())
            if value == ():
                return ()
            try:
                parsed = ast.literal_eval(value)
            except (SyntaxError, ValueError) as exc:
                raise PBDataConfigError("pbdata", key) from exc
            if not isinstance(parsed, list) or any(not isinstance(item, str) for item in parsed):
                raise PBDataConfigError("pbdata", key)
            valid = set(self.users.list())
            return tuple(item for item in parsed if item in valid)

        if snapshot.has_option("pbdata", "log_level") and not snapshot.get("pbdata", "log_level").strip():
            log_level = defaults.log_level
        else:
            log_level = str(raw("pbdata", "log_level", defaults.log_level)).upper()
        if log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise PBDataConfigError("pbdata", "log_level")

        override_value = raw("pbdata", "shared_rest_pause_by_exchange_json", None)
        if override_value is None:
            overrides = defaults.shared_rest_pause_by_exchange
        else:
            try:
                parsed_overrides = json.loads(override_value)
            except (TypeError, ValueError) as exc:
                raise PBDataConfigError("pbdata", "shared_rest_pause_by_exchange_json") from exc
            if not isinstance(parsed_overrides, dict):
                raise PBDataConfigError("pbdata", "shared_rest_pause_by_exchange_json")
            cleaned = dict(defaults.shared_rest_pause_by_exchange)
            for exchange, pause in parsed_overrides.items():
                exchange_name = str(exchange).strip()
                try:
                    pause_value = float(pause)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise PBDataConfigError("pbdata", "shared_rest_pause_by_exchange_json") from exc
                if not exchange_name or not isfinite(pause_value) or pause_value < 0:
                    raise PBDataConfigError("pbdata", "shared_rest_pause_by_exchange_json")
                cleaned[exchange_name] = pause_value
            overrides = tuple(sorted(cleaned.items()))

        values = {
            "ws_max": number("pbdata", "ws_max", defaults.ws_max, integer=True),
            "log_level": log_level,
            "pollers_delay_seconds": number("pbdata", "pollers_delay_seconds", defaults.pollers_delay_seconds, allow_zero=True),
            "poll_interval_combined_seconds": number("pbdata", "poll_interval_combined_seconds", defaults.poll_interval_combined_seconds, integer=True),
            "poll_interval_history_seconds": number("pbdata", "poll_interval_history_seconds", defaults.poll_interval_history_seconds, integer=True),
            "poll_interval_executions_seconds": number("pbdata", "poll_interval_executions_seconds", defaults.poll_interval_executions_seconds, integer=True),
            "poll_interval_balance_seconds": number("pbdata", "poll_interval_balance_seconds", defaults.poll_interval_balance_seconds, integer=True),
            "poll_interval_positions_seconds": number("pbdata", "poll_interval_positions_seconds", defaults.poll_interval_positions_seconds, integer=True),
            "poll_interval_orders_seconds": number("pbdata", "poll_interval_orders_seconds", defaults.poll_interval_orders_seconds, integer=True),
            "shared_rest_user_pause_seconds": number("pbdata", "shared_rest_user_pause_seconds", defaults.shared_rest_user_pause_seconds, allow_zero=True),
            "shared_rest_pause_by_exchange": overrides,
            "price_watch_timeout": number("pbdata", "price_watch_timeout", defaults.price_watch_timeout),
            "rest_semaphore_acquire_timeout": number("pbdata", "rest_semaphore_acquire_timeout", defaults.rest_semaphore_acquire_timeout),
            "fetch_users": users("fetch_users"),
            "trades_users": users("trades_users"),
        }
        exchanges = (("", "pbdata"), ("binance_", "binance_data"), ("bybit_", "bybit_data"), ("okx_", "okx_data"), ("bitget_", "bitget_data"))
        for prefix, section in exchanges:
            for suffix, integer, allow_zero in (
                ("interval_seconds", True, False), ("coin_pause_seconds", False, True),
                ("api_timeout_seconds", False, False), ("min_lookback_days", True, False),
                ("max_lookback_days", True, False),
            ):
                field = f"{prefix}latest_1m_{suffix}"
                values[field] = number(section, f"latest_1m_{suffix}", getattr(defaults, field), integer=integer, allow_zero=allow_zero)
            if values[f"{prefix}latest_1m_min_lookback_days"] > values[f"{prefix}latest_1m_max_lookback_days"]:
                raise PBDataConfigError(section, "latest_1m_min_lookback_days")
        return PBDataRuntimeConfig(**values)

    def _apply_config_candidate(self, candidate: PBDataRuntimeConfig, generation) -> None:
        """Publish a completely validated candidate and then its generation."""
        previous = self._runtime_config
        interval_fields = ("poll_interval_combined_seconds", "poll_interval_history_seconds", "poll_interval_executions_seconds")
        intervals_changed = any(getattr(previous, field) != getattr(candidate, field) for field in interval_fields)
        if candidate.ws_max != self._ws_max_loaded:
            set_ws_limits(global_max=candidate.ws_max)
        if candidate.log_level != self._log_level_loaded:
            set_service_min_level(SERVICE, candidate.log_level)

        old_enable_after = self._pollers_enabled_after_ts
        runtime_names = {
            "poll_interval_combined_seconds": "_shared_combined_interval_seconds",
            "poll_interval_history_seconds": "_shared_history_interval_seconds",
            "poll_interval_executions_seconds": "_shared_executions_interval_seconds",
            "shared_rest_user_pause_seconds": "_shared_rest_user_pause",
        }
        for field, value in candidate.__dict__.items():
            if field not in {"shared_rest_pause_by_exchange", "fetch_users", "trades_users"}:
                setattr(self, runtime_names.get(field, f"_{field}"), value)
        self._shared_rest_pause_by_exchange = dict(candidate.shared_rest_pause_by_exchange)
        self._fetch_users = list(candidate.fetch_users)
        self._trades_users = list(candidate.trades_users)
        self._ws_max_loaded = candidate.ws_max
        self._log_level_loaded = candidate.log_level
        if candidate.pollers_delay_seconds != previous.pollers_delay_seconds:
            now_ts = datetime.now().timestamp()
            if old_enable_after is not None and now_ts < old_enable_after:
                self._pollers_enabled_after_ts = now_ts + candidate.pollers_delay_seconds
        self._poll_intervals_changed = self._poll_intervals_changed or intervals_changed
        self._runtime_config = candidate
        self._config_generation = generation

    def _apply_config_snapshot(self, snapshot: IniSnapshot) -> bool:
        """Validate and atomically apply one snapshot generation."""
        if snapshot.signature == self._config_generation:
            return False
        candidate = self._build_config_candidate(snapshot)
        self._apply_config_candidate(candidate, snapshot.signature)
        return True

    def _load_settings(self):
        """Compatibility synchronous reload using exactly one snapshot read."""
        try:
            return self._apply_config_snapshot(load_ini_snapshot(self._ini_watcher._ini_path))
        except Exception as exc:
            key = f"[{exc.section}] {exc.key}" if isinstance(exc, PBDataConfigError) else "snapshot"
            _human_log(SERVICE, f"Config reload rejected for {key}; keeping last known good settings", level="WARNING")
            return False

    async def _config_reload_loop(self) -> None:
        """Coalesce watcher notifications and apply only complete generations."""
        while True:
            await self._config_changed.wait()
            self._config_changed.clear()
            self._ini_watcher.changed.clear()
            self._load_settings()
            self._config_schedule_changed.set()

    async def start_config_reload(self) -> None:
        """Start the sole PBData INI watcher and loop-owned async bridge."""
        if self._config_reload_task is not None and not self._config_reload_task.done():
            return
        loop = asyncio.get_running_loop()
        self._config_changed = asyncio.Event()
        self._config_schedule_changed = asyncio.Event()
        self._ini_watcher.bind_asyncio(loop, self._config_changed)
        self._ini_watcher.start()
        self._load_settings()
        self._config_reload_task = asyncio.create_task(self._config_reload_loop(), name="pbdata-config-reload")

    async def stop_config_reload(self) -> None:
        """Stop and release the watcher thread and async bridge deterministically."""
        task = self._config_reload_task
        self._config_reload_task = None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self._ini_watcher.stop()
        self._ini_watcher.unbind_asyncio()
        if self._config_changed is not None:
            self._config_changed.clear()
        if self._config_schedule_changed is not None:
            self._config_schedule_changed.clear()

    async def _restart_pollers_for_interval_change(self) -> None:
        """Cancel each interval-owned poller once and await it before recreation."""
        if not self._poll_intervals_changed:
            return
        cancelled = []
        for task_name in ("_shared_combined_task", "_shared_history_task", "_shared_executions_task"):
            task = getattr(self, task_name, None)
            if task is not None and not task.done():
                task.cancel()
                cancelled.append(task)
            setattr(self, task_name, None)
        for tasks_name in ("_shared_history_tasks_by_exchange", "_shared_combined_tasks_by_exchange"):
            for task in getattr(self, tasks_name, {}).values():
                if task is not None and not task.done():
                    task.cancel()
                    cancelled.append(task)
            setattr(self, tasks_name, {})
        if cancelled:
            await asyncio.gather(*set(cancelled), return_exceptions=True)
        self._poll_intervals_changed = False

    # -----------------------------
    # Private client manager (caller-side)
    # -----------------------------
    def _start_private_client_manager(self):
        """Lazily start the private client manager background task."""
        try:
            if self._private_client_queue is None:
                self._private_client_queue = asyncio.Queue()
            if self._private_client_manager_task is None or self._private_client_manager_task.done():
                self._private_client_manager_task = asyncio.create_task(self._private_client_manager_loop())
        except Exception:
            pass

    async def _update_market_data_status(self, key: str, value) -> None:
        """Atomically update a single top-level market-data status key in memory.

        Uses an asyncio.Lock so concurrent loops (HL, Binance, ...)
        never clobber each other's sections.
        """
        async with self._market_data_status_lock:
            existing: dict = dict(self._market_data_status or {})
            existing[key] = value
            existing["timestamp"] = datetime.now().isoformat(sep=" ", timespec="seconds")
            self._market_data_status = existing
            self._market_data_status_generation += 1
            self._market_data_status_pending_generations[key] = self._market_data_status_generation
            if self._market_data_status_notify_task is None or self._market_data_status_notify_task.done():
                self._market_data_status_notify_task = asyncio.create_task(self._publish_market_data_status())

    async def _publish_market_data_status(self) -> None:
        """Coalesce rapid status changes while ensuring the latest snapshot is published."""
        current_task = asyncio.current_task()
        try:
            while True:
                await asyncio.sleep(self._market_data_status_notify_interval)
                async with self._market_data_status_lock:
                    pending = dict(self._market_data_status_pending_generations)
                    snapshot = self._market_data_status or {}
                    payload = {"timestamp": snapshot.get("timestamp")}
                    payload.update({key: snapshot.get(key) for key in pending})
                    payload = json.loads(json.dumps(payload))
                await _notify_api_market_data_status(payload)
                async with self._market_data_status_lock:
                    for key, generation in pending.items():
                        if self._market_data_status_pending_generations.get(key) == generation:
                            self._market_data_status_pending_generations.pop(key, None)
                    if not self._market_data_status_pending_generations:
                        if self._market_data_status_notify_task is current_task:
                            self._market_data_status_notify_task = None
                        return
        finally:
            async with self._market_data_status_lock:
                if self._market_data_status_notify_task is current_task:
                    self._market_data_status_notify_task = None

    async def _latest_1m_loop(self):
        await asyncio.sleep(5)
        while True:
            try:
                if not self._latest_1m_enabled:
                    await asyncio.sleep(5)
                    continue

                cfg = load_market_data_config()
                coins, missing_saved_coins, auto_enable_new_coins = get_effective_enabled_coins("hyperliquid", cfg=cfg)
                coins = [str(c).strip().upper() for c in coins if str(c).strip()]
                invalid_live_meta_coins: set[str] = set()

                if missing_saved_coins and not auto_enable_new_coins:
                    try:
                        set_enabled_coins("hyperliquid", coins)
                        _human_log(SERVICE,
                            f"[market-data] pruned unavailable enabled coins from hyperliquid list: {', '.join(sorted(missing_saved_coins))}",
                            level="INFO",
                        )
                    except Exception as e:
                        _human_log(SERVICE, f"[market-data] failed to prune unavailable hyperliquid coins: {e}", level="WARNING")

                _coins_done_offset = 0

                now = datetime.now()
                now_ts = now.timestamp()
                # Seed with previous coin results so table stays filled during the run
                _prev_hl: dict = {}
                try:
                    _prev_hl = dict(self._market_data_status or {}).get("latest_1m", {}).get("coins", {})
                except Exception:
                    pass
                status = {
                    "exchange": "hyperliquid",
                    "interval_seconds": int(self._latest_1m_interval_seconds),
                    "last_run_ts": int(now_ts),
                    "running": True,
                    "current_coin": None,
                    "coins_done": _coins_done_offset,
                    "coins_total": len(coins),
                    "coins": _prune_coin_status_map(_prev_hl, coins),
                }
                try:
                    await self._update_market_data_status("latest_1m", status)
                except Exception:
                    pass

                for coin in coins:
                    coin_status = {
                        "last_fetch": None,
                        "result": "skipped",
                    }
                    max_lb = int(self._latest_1m_max_lookback_days)
                    lookback_days = int(self._latest_1m_min_lookback_days)
                    newest_day = ""
                    try:
                        cov = get_daily_hour_coverage_for_dataset("hyperliquid", "1m_api", coin)
                        newest_day = str(cov.get("newest_day") or "")
                        if newest_day:
                            d_new = datetime.strptime(newest_day, "%Y%m%d").date()
                            days_since = (datetime.utcnow().date() - d_new).days
                            if days_since < 0:
                                days_since = 0
                            lookback_days = max(lookback_days, days_since + 1)
                        else:
                            # No local API data yet: pull the full allowed lookback window.
                            lookback_days = max_lb
                            coin_status["note"] = "no_local_api_data"
                    except Exception as e:
                        coin_status["error"] = f"coverage:{type(e).__name__}"

                    if lookback_days > max_lb:
                        coin_status["note"] = "api_window_limited"
                        lookback_days = max_lb

                    try:
                        budget_lock = self._budget_poller_locks.get('hyperliquid')
                        budget_lock_acquired = False
                        if budget_lock:
                            # Keep the Hyperliquid latest-1m worker on the same lock as
                            # the shared pollers so large candleSnapshot requests do not
                            # get starved by continuously refilling competing pollers.
                            await budget_lock.acquire()
                            budget_lock_acquired = True

                        # Acquire rate budget for HL candleSnapshot.
                        # Weight = 44/day (20 base + ceil(1440 candles/60) = 44 per HL docs).
                        # update_latest_hyperliquid_1m_api_for_coin makes one API call per
                        # missing day → acquire the full upper bound up-front.
                        _cs_weight = get_weight('hyperliquid', 'candle_snapshot') * max(1, int(lookback_days))
                        if not await self._acquire_rate_budget('hyperliquid', 'candle_snapshot', timeout=120.0, weight_override=_cs_weight):
                            coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                            coin_status["result"] = "budget_timeout"
                        else:
                            res = await asyncio.to_thread(
                                update_latest_hyperliquid_1m_api_for_coin,
                                coin=coin,
                                lookback_days=int(lookback_days),
                                overwrite=False,
                                dry_run=False,
                                timeout_s=float(self._latest_1m_api_timeout_seconds),
                            )
                            coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                            coin_status["result"] = "ok"
                            coin_status["lookback_days"] = int(lookback_days)
                            coin_status["newest_day"] = newest_day
                            try:
                                if isinstance(res, dict) and bool(res.get("skipped")) and str(res.get("skip_reason") or "") == "not_in_live_meta":
                                    invalid_live_meta_coins.add(str(coin).strip().upper())
                            except Exception:
                                pass
                            try:
                                _refresh_inventory_coin("hyperliquid", "1m_api", coin)
                            except Exception:
                                pass
                    except Exception as e:
                        coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                        coin_status["result"] = "error"
                        coin_status["error"] = str(e)
                    finally:
                        if budget_lock and budget_lock_acquired:
                            try:
                                budget_lock.release()
                            except Exception:
                                pass

                    status["coins"][coin] = coin_status
                    status["coins_done"] = status.get("coins_done", 0) + 1
                    status["current_coin"] = coin
                    try:
                        await self._update_market_data_status("latest_1m", status)
                    except Exception:
                        pass

                    # Check stop flag
                    _hl_stop = _Path(f"{PBGDIR}/data/logs/hyperliquid_latest_1m_stop.flag")
                    if _hl_stop.exists():
                        try:
                            _hl_stop.unlink(missing_ok=True)
                        except Exception:
                            pass
                        status["running"] = False
                        status["current_coin"] = None
                        status["stopped"] = True
                        status["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                        try:
                            await self._update_market_data_status("latest_1m", status)
                        except Exception:
                            pass
                        break

                    # Pause between coins to avoid rate limits
                    if self._latest_1m_coin_pause_seconds > 0:
                        await asyncio.sleep(float(self._latest_1m_coin_pause_seconds))

                if invalid_live_meta_coins:
                    try:
                        updated_enabled = [c for c in coins if str(c).strip().upper() not in invalid_live_meta_coins]
                        set_enabled_coins("hyperliquid", updated_enabled)
                        _human_log(SERVICE,
                            f"[market-data] removed invalid live-meta coins from enabled list: {', '.join(sorted(invalid_live_meta_coins))}",
                            level="WARNING",
                        )
                    except Exception as e:
                        _human_log(SERVICE, f"[market-data] failed to auto-prune invalid live-meta coins: {e}", level="WARNING")

                if now_ts - float(self._latest_1m_last_hist_scan_ts or 0.0) >= float(self._latest_1m_hist_interval_seconds):
                    self._latest_1m_last_hist_scan_ts = now_ts
                    hist = {
                        "exchange": "hyperliquid",
                        "last_scan_ts": int(now_ts),
                        "coins": {},
                    }
                    for coin in coins:
                        cov = get_daily_hour_coverage_for_dataset("hyperliquid", "l2Book", coin)
                        hist["coins"][coin] = {
                            "oldest_day": str(cov.get("oldest_day") or ""),
                            "newest_day": str(cov.get("newest_day") or ""),
                            "missing_days_count": int(cov.get("missing_days_count") or 0),
                            "coverage_pct": float(cov.get("coverage_pct") or 0.0),
                        }
                    status["historical"] = hist

                status["running"] = False
                status["current_coin"] = None
                status["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                await self._update_market_data_status("latest_1m", status)
                if "historical" in status:
                    await self._update_market_data_status("historical", status["historical"])
            except Exception as e:
                try:
                    _human_log(SERVICE, f"[market-data] latest_1m loop error: {e}", level='WARNING')
                except Exception:
                    pass

            _hl_flag = _Path(f"{PBGDIR}/data/logs/hyperliquid_latest_1m_run_now.flag")
            try:
                _elapsed = datetime.now().timestamp() - now_ts
                _remaining_wait = max(0.0, float(self._latest_1m_interval_seconds) - _elapsed)
            except Exception:
                _remaining_wait = float(self._latest_1m_interval_seconds)
            if await _wait_for_flag(_hl_flag, _remaining_wait):
                try:
                    _hl_flag.unlink(missing_ok=True)
                except Exception:
                    pass

    async def _binance_latest_1m_loop(self):
        """Background loop: refresh Binance USDM 1m candles for enabled coins."""
        await asyncio.sleep(8)  # Slight offset from HL loop
        while True:
            clients = PublicCandleClients()
            try:
                if not self._binance_latest_1m_enabled:
                    await asyncio.sleep(5)
                    continue

                cfg = load_market_data_config()
                coins, missing_saved_coins, auto_enable_new_coins = get_effective_enabled_coins("binance", cfg=cfg)
                coins = [str(c).strip().upper() for c in coins if str(c).strip()]

                if missing_saved_coins and not auto_enable_new_coins:
                    try:
                        set_enabled_coins("binance", coins)
                        _human_log(SERVICE,
                            f"[market-data] pruned unavailable enabled coins from binance list: {', '.join(sorted(missing_saved_coins))}",
                            level="INFO",
                        )
                    except Exception as e:
                        _human_log(SERVICE, f"[market-data] failed to prune unavailable binance coins: {e}", level="WARNING")

                if not coins:
                    # First-time setup must wake as soon as Save/Refresh queues a run.
                    flag = _Path(f"{PBGDIR}/data/logs/binance_latest_1m_run_now.flag")
                    if await _wait_for_flag(flag, float(self._binance_latest_1m_interval_seconds)):
                        try:
                            flag.unlink(missing_ok=True)
                        except Exception:
                            pass
                    continue

                _coins_done_offset = 0

                now = datetime.now()
                now_ts = now.timestamp()
                # Seed with previous coin results so table stays filled during the run
                _prev_bnc: dict = {}
                try:
                    _prev_bnc = dict(self._market_data_status or {}).get("binance_latest_1m", {}).get("coins", {})
                except Exception:
                    pass
                status_bnc = {
                    "exchange": "binanceusdm",
                    "interval_seconds": int(self._binance_latest_1m_interval_seconds),
                    "last_run_ts": int(now_ts),
                    "running": True,
                    "current_coin": None,
                    "coins_done": _coins_done_offset,
                    "coins_total": len(coins),
                    "coins": _prune_coin_status_map(_prev_bnc, coins),
                }
                try:
                    await self._update_market_data_status("binance_latest_1m", status_bnc)
                except Exception:
                    pass

                for coin in coins:
                    coin_status: dict = {"last_fetch": None, "result": "skipped"}
                    max_lb = int(self._binance_latest_1m_max_lookback_days)
                    lookback_days = int(self._binance_latest_1m_min_lookback_days)

                    try:
                        from backend.market.binance_best_1m import get_newest_day
                        newest_day = get_newest_day(coin) or ""
                        if newest_day:
                            d_new = datetime.strptime(newest_day, "%Y%m%d").date()
                            days_since = (datetime.utcnow().date() - d_new).days
                            if days_since < 0:
                                days_since = 0
                            lookback_days = max(lookback_days, days_since + 1)
                        else:
                            lookback_days = max_lb
                            coin_status["note"] = "no_local_data"
                    except Exception as e:
                        coin_status["error"] = f"coverage:{type(e).__name__}"

                    if lookback_days > max_lb:
                        coin_status["note"] = "window_limited"
                        lookback_days = max_lb

                    try:
                        res = await asyncio.to_thread(
                            update_latest_binance_1m_for_coin,
                            coin=coin,
                            lookback_days=int(lookback_days),
                            overwrite=True,
                            timeout_s=float(self._binance_latest_1m_api_timeout_seconds),
                            clients=clients,
                        )
                        coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                        coin_status["result"] = "ok"
                        coin_status["lookback_days"] = int(lookback_days)
                        try:
                            from backend.market.binance_best_1m import _coin_dir as binance_storage_coin
                            _refresh_inventory_coin("binanceusdm", "1m", binance_storage_coin(coin))
                        except Exception:
                            pass
                    except Exception as e:
                        coin_status["last_fetch"] = now.isoformat(sep=" ", timespec="seconds")
                        coin_status["result"] = "error"
                        coin_status["error"] = str(e)

                    status_bnc["coins"][coin] = coin_status
                    status_bnc["coins_done"] = status_bnc.get("coins_done", 0) + 1
                    status_bnc["current_coin"] = coin
                    try:
                        await self._update_market_data_status("binance_latest_1m", status_bnc)
                    except Exception:
                        pass

                    # Check stop flag
                    _bnc_stop = _Path(f"{PBGDIR}/data/logs/binance_latest_1m_stop.flag")
                    if _bnc_stop.exists():
                        try:
                            _bnc_stop.unlink(missing_ok=True)
                        except Exception:
                            pass
                        status_bnc["running"] = False
                        status_bnc["current_coin"] = None
                        status_bnc["stopped"] = True
                        status_bnc["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                        try:
                            await self._update_market_data_status("binance_latest_1m", status_bnc)
                        except Exception:
                            pass
                        break

                    if self._binance_latest_1m_coin_pause_seconds > 0:
                        await asyncio.sleep(float(self._binance_latest_1m_coin_pause_seconds))

                # Merge into market data status (locked to avoid clobbering other loops)
                status_bnc["running"] = False
                status_bnc["current_coin"] = None
                status_bnc["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                try:
                    await self._update_market_data_status("binance_latest_1m", status_bnc)
                except Exception:
                    pass

            except Exception as e:
                try:
                    _human_log(SERVICE, f"[market-data] binance_latest_1m loop error: {e}", level='WARNING')
                except Exception:
                    pass

            finally:
                # A cancelled to_thread fetch may still own the client lock.
                await asyncio.to_thread(clients.close)

            _bnc_flag = _Path(f"{PBGDIR}/data/logs/binance_latest_1m_run_now.flag")
            try:
                _elapsed = datetime.now().timestamp() - now_ts
                _remaining_wait = max(0.0, float(self._binance_latest_1m_interval_seconds) - _elapsed)
            except Exception:
                _remaining_wait = float(self._binance_latest_1m_interval_seconds)
            if await _wait_for_flag(_bnc_flag, _remaining_wait):
                try:
                    _bnc_flag.unlink(missing_ok=True)
                except Exception:
                    pass

    async def _bybit_latest_1m_loop(self):
        """Refresh today hourly and finalize yesterday once after 00:15 UTC."""
        await asyncio.sleep(16)  # Slight offset from binance loop
        while True:
            clients = PublicCandleClients()
            try:
                if not self._bybit_latest_1m_enabled:
                    await asyncio.sleep(5)
                    continue

                try:
                    from backend.market.market_data_integrity import INITIAL_SCAN_VERSION, initial_scan_required
                    from backend.services.task_queue import enqueue_unique_job

                    if initial_scan_required("bybit"):
                        scan_job = enqueue_unique_job(
                            job_type="ohlcv_integrity_scan",
                            payload={"exchange": "bybit", "scan_version": INITIAL_SCAN_VERSION},
                            exchange="bybit",
                            dedupe_key=f"ohlcv-integrity-scan:bybit:v{INITIAL_SCAN_VERSION}",
                        )
                        if scan_job.created:
                            _human_log(
                                SERVICE,
                                f"[market-data] queued initial Bybit OHLCV integrity scan job={scan_job.job_id}",
                                level="INFO",
                            )
                except Exception as e:
                    _human_log(SERVICE, f"[market-data] failed to queue Bybit integrity scan: {e}", level="WARNING")

                try:
                    _queue_daily_checksum_jobs(publish_ready=False)
                except Exception as e:
                    _human_log(SERVICE, f"[market-data] failed to queue checksum reference refresh: {e}", level="WARNING")

                cfg = load_market_data_config()
                coins, missing_saved_coins, auto_enable_new_coins = get_effective_enabled_coins("bybit", cfg=cfg)
                coins = [str(c).strip().upper() for c in coins if str(c).strip()]

                if missing_saved_coins and not auto_enable_new_coins:
                    try:
                        set_enabled_coins("bybit", coins)
                        _human_log(SERVICE,
                            f"[market-data] pruned unavailable enabled coins from bybit list: {', '.join(sorted(missing_saved_coins))}",
                            level="INFO",
                        )
                    except Exception as e:
                        _human_log(SERVICE, f"[market-data] failed to prune unavailable bybit coins: {e}", level="WARNING")

                if not coins:
                    # First-time setup must wake as soon as Save/Refresh queues a run.
                    flag = _Path(f"{PBGDIR}/data/logs/bybit_latest_1m_run_now.flag")
                    if await _wait_for_flag(flag, float(self._bybit_latest_1m_interval_seconds)):
                        try:
                            flag.unlink(missing_ok=True)
                        except Exception:
                            pass
                    continue

                _coins_done_offset = 0

                cycle_now_utc, cycle_day, finalize_day, finalize_due = _bybit_cycle_window()
                now = datetime.now()
                now_ts = now.timestamp()
                _prev_bbt: dict = {}
                try:
                    _prev_bbt = dict(self._market_data_status or {}).get("bybit_latest_1m", {}).get("coins", {})
                except Exception:
                    pass
                status_bbt = {
                    "exchange": "bybit",
                    "interval_seconds": int(self._bybit_latest_1m_interval_seconds),
                    "last_run_ts": int(now_ts),
                    "running": True,
                    "current_coin": None,
                    "coins_done": _coins_done_offset,
                    "coins_total": len(coins),
                    "coins": _prune_coin_status_map(_prev_bbt, coins),
                    "cycle_day_utc": cycle_day.isoformat(),
                    "daily_finalize_after_utc": "00:15",
                    "daily_finalize_target": finalize_day.isoformat(),
                    "daily_finalize_due": len(coins) if finalize_due else 0,
                    "daily_finalize_succeeded": 0,
                    "daily_finalize_failed": 0,
                    "daily_finalize_pending": 0,
                    "catchup_failed": 0,
                }
                try:
                    await self._update_market_data_status("bybit_latest_1m", status_bbt)
                except Exception:
                    pass

                for coin in coins:
                    coin_status: dict = {"last_fetch": None, "result": "skipped"}

                    try:
                        from backend.market.bybit_best_1m import (
                            finalize_bybit_1m_day_for_coin,
                            get_day_path as bybit_day_path,
                            get_storage_coin_dir as bybit_storage_coin,
                            update_current_bybit_1m_for_coin,
                        )
                        from backend.market.market_data_integrity import (
                            catalog_operation_lock,
                            day_is_finalized,
                            oldest_unfinalized_day,
                            record_daily_file,
                        )

                        storage_coin = bybit_storage_coin(coin)
                        pending_finalize_day = None
                        target_finalize_day = finalize_day
                        yesterday_not_applicable = False
                        try:
                            if finalize_due:
                                yesterday_path = bybit_day_path(coin, finalize_day.isoformat())
                                if not day_is_finalized(
                                    exchange="bybit",
                                    coin=storage_coin,
                                    day=finalize_day,
                                    path=yesterday_path,
                                ):
                                    pending_finalize_day = finalize_day
                                else:
                                    pending_finalize_day = oldest_unfinalized_day(
                                        exchange="bybit",
                                        coin=storage_coin,
                                        through_day=finalize_day - timedelta(days=1),
                                        lookback_days=min(30, max(1, int(self._bybit_latest_1m_max_lookback_days))),
                                        path_for_day=lambda candidate: bybit_day_path(coin, candidate.isoformat()),
                                    )
                            target_finalize_day = pending_finalize_day or finalize_day
                            finalize_path = bybit_day_path(coin, target_finalize_day.isoformat())
                            coin_status["finalization_day"] = target_finalize_day.isoformat()
                            if not finalize_due:
                                coin_status["finalization_result"] = "not_due"
                            elif pending_finalize_day is None:
                                coin_status["finalization_result"] = "already_complete"
                                coin_status["last_finalized_day"] = finalize_day.isoformat()
                                status_bbt["daily_finalize_succeeded"] += 1
                            else:
                                def finalize_and_record() -> tuple[dict, object | None]:
                                    with catalog_operation_lock():
                                        result = finalize_bybit_1m_day_for_coin(
                                            coin=coin,
                                            day=target_finalize_day,
                                            timeout_s=float(self._bybit_latest_1m_api_timeout_seconds),
                                            clients=clients,
                                        )
                                        if str(result.get("result") or "error") != "ok":
                                            return result, None
                                        checked = record_daily_file(
                                            exchange="bybit",
                                            coin=storage_coin,
                                            day=target_finalize_day,
                                            path=finalize_path,
                                            allow_inception_prefix=int(result.get("minutes_written") or 0) < 1440,
                                        )
                                        return result, checked

                                finalized, validation = await asyncio.to_thread(finalize_and_record)
                                coin_status["finalization_result"] = str(finalized.get("result") or "error")
                                coin_status["finalization_minutes_written"] = int(finalized.get("minutes_written") or 0)
                                if coin_status["finalization_result"] == "ok":
                                    if validation is None or not validation.valid:
                                        raise RuntimeError(
                                            (validation.error if validation is not None else "")
                                            or "finalized day failed checksum validation"
                                        )
                                    coin_status["last_finalized_day"] = target_finalize_day.isoformat()
                                    status_bbt["daily_finalize_succeeded"] += 1
                                elif coin_status["finalization_result"] == "not_applicable":
                                    coin_status["inception_day"] = str(finalized.get("inception_day") or "")
                                    yesterday_not_applicable = target_finalize_day == finalize_day
                                    status_bbt["daily_finalize_succeeded"] += 1
                                else:
                                    coin_status["finalization_error"] = str(finalized.get("error") or "Bybit finalization failed")
                                    failure_key = "daily_finalize_failed" if target_finalize_day == finalize_day else "catchup_failed"
                                    status_bbt[failure_key] += 1
                        except Exception as finalize_exc:
                            coin_status["finalization_result"] = "error"
                            coin_status["finalization_error"] = str(finalize_exc)
                            if finalize_due:
                                failure_key = "daily_finalize_failed" if target_finalize_day == finalize_day else "catchup_failed"
                                status_bbt[failure_key] += 1

                        if finalize_due:
                            try:
                                yesterday_complete = yesterday_not_applicable or day_is_finalized(
                                    exchange="bybit",
                                    coin=storage_coin,
                                    day=finalize_day,
                                    path=bybit_day_path(coin, finalize_day.isoformat()),
                                )
                            except Exception as pending_exc:
                                yesterday_complete = False
                                coin_status.setdefault("finalization_error", str(pending_exc))
                            if not yesterday_complete:
                                status_bbt["daily_finalize_pending"] += 1

                        try:
                            res = await asyncio.to_thread(
                                update_current_bybit_1m_for_coin,
                                coin=coin,
                                now_utc=cycle_now_utc,
                                timeout_s=float(self._bybit_latest_1m_api_timeout_seconds),
                                clients=clients,
                            )
                            coin_status["current_result"] = str(res.get("result") or "error")
                            coin_status["current_minutes_written"] = int(res.get("minutes_written") or 0)
                            if coin_status["current_result"] != "ok":
                                coin_status["current_error"] = str(res.get("error") or "Bybit current-day refresh failed")
                        except Exception as current_exc:
                            coin_status["current_result"] = "error"
                            coin_status["current_minutes_written"] = 0
                            coin_status["current_error"] = str(current_exc)
                        coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                        coin_status["current_day"] = cycle_day.isoformat()
                        coin_status["minutes_written"] = coin_status["current_minutes_written"]
                        coin_status["result"] = (
                            "error"
                            if coin_status["current_result"] != "ok" or coin_status.get("finalization_result") == "error"
                            else "ok"
                        )
                        if coin_status["result"] != "ok":
                            coin_status["error"] = str(
                                coin_status.get("finalization_error")
                                or coin_status.get("current_error")
                                or "Bybit refresh failed"
                            )
                        try:
                            _refresh_inventory_coin("bybit", "1m", storage_coin)
                        except Exception:
                            pass
                    except Exception as e:
                        coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                        coin_status["result"] = "error"
                        coin_status["error"] = str(e)

                    status_bbt["coins"][coin] = coin_status
                    status_bbt["coins_done"] = status_bbt.get("coins_done", 0) + 1
                    status_bbt["current_coin"] = coin
                    try:
                        await self._update_market_data_status("bybit_latest_1m", status_bbt)
                    except Exception:
                        pass

                    _bbt_stop = _Path(f"{PBGDIR}/data/logs/bybit_latest_1m_stop.flag")
                    if _bbt_stop.exists():
                        try:
                            _bbt_stop.unlink(missing_ok=True)
                        except Exception:
                            pass
                        status_bbt["running"] = False
                        status_bbt["current_coin"] = None
                        status_bbt["stopped"] = True
                        status_bbt["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                        try:
                            await self._update_market_data_status("bybit_latest_1m", status_bbt)
                        except Exception:
                            pass
                        break

                    if self._bybit_latest_1m_coin_pause_seconds > 0:
                        await asyncio.sleep(float(self._bybit_latest_1m_coin_pause_seconds))

                status_bbt["running"] = False
                status_bbt["current_coin"] = None
                status_bbt["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                if (
                    finalize_due
                    and not status_bbt.get("stopped")
                    and int(status_bbt.get("coins_done") or 0) == int(status_bbt.get("coins_total") or 0)
                    and int(status_bbt.get("daily_finalize_failed") or 0) == 0
                    and int(status_bbt.get("daily_finalize_pending") or 0) == 0
                ):
                    try:
                        queued_jobs = _queue_daily_checksum_jobs(publish_ready=True, day=cycle_day)
                        if queued_jobs:
                            status_bbt["checksum_jobs_queued"] = queued_jobs
                    except Exception as e:
                        _human_log(SERVICE, f"[market-data] failed to queue checksum publication: {e}", level="WARNING")
                try:
                    await self._update_market_data_status("bybit_latest_1m", status_bbt)
                except Exception:
                    pass

            except Exception as e:
                try:
                    _human_log(SERVICE, f"[market-data] bybit_latest_1m loop error: {e}", level='WARNING')
                except Exception:
                    pass

            finally:
                # A cancelled to_thread fetch may still own the client lock.
                await asyncio.to_thread(clients.close)

            _bbt_flag = _Path(f"{PBGDIR}/data/logs/bybit_latest_1m_run_now.flag")
            try:
                _elapsed = datetime.now().timestamp() - now_ts
                _remaining_wait = max(0.0, float(self._bybit_latest_1m_interval_seconds) - _elapsed)
            except Exception:
                _remaining_wait = float(self._bybit_latest_1m_interval_seconds)
            if await _wait_for_flag(_bbt_flag, _remaining_wait):
                try:
                    _bbt_flag.unlink(missing_ok=True)
                except Exception:
                    pass

    async def _okx_latest_1m_loop(self):
        """Background loop: refresh OKX USDT-SWAP 1m candles for enabled coins."""
        await asyncio.sleep(24)  # Offset from HL/Binance/Bybit loops
        while True:
            try:
                if not self._okx_latest_1m_enabled:
                    await asyncio.sleep(5)
                    continue

                cfg = load_market_data_config()
                coins, missing_saved_coins, auto_enable_new_coins = get_effective_enabled_coins("okx", cfg=cfg)
                coins = [str(c).strip().upper() for c in coins if str(c).strip()]

                if missing_saved_coins and not auto_enable_new_coins:
                    try:
                        set_enabled_coins("okx", coins)
                        _human_log(SERVICE,
                            f"[market-data] pruned unavailable enabled coins from okx list: {', '.join(sorted(missing_saved_coins))}",
                            level="INFO",
                        )
                    except Exception as e:
                        _human_log(SERVICE, f"[market-data] failed to prune unavailable okx coins: {e}", level="WARNING")

                if not coins:
                    # First-time setup must wake as soon as Save/Refresh queues a run.
                    flag = _Path(f"{PBGDIR}/data/logs/okx_latest_1m_run_now.flag")
                    if await _wait_for_flag(flag, float(self._okx_latest_1m_interval_seconds)):
                        try:
                            flag.unlink(missing_ok=True)
                        except Exception:
                            pass
                    continue

                _coins_done_offset = 0
                now = datetime.now()
                now_ts = now.timestamp()
                _prev_okx: dict = {}
                try:
                    _prev_okx = dict(self._market_data_status or {}).get("okx_latest_1m", {}).get("coins", {})
                except Exception:
                    pass
                status_okx = {
                    "exchange": "okx",
                    "interval_seconds": int(self._okx_latest_1m_interval_seconds),
                    "last_run_ts": int(now_ts),
                    "running": True,
                    "current_coin": None,
                    "coins_done": _coins_done_offset,
                    "coins_total": len(coins),
                    "coins": _prune_coin_status_map(_prev_okx, coins),
                }
                try:
                    await self._update_market_data_status("okx_latest_1m", status_okx)
                except Exception:
                    pass

                for coin in coins:
                    coin_status: dict = {"last_fetch": None, "result": "skipped"}
                    max_lb = int(self._okx_latest_1m_max_lookback_days)
                    lookback_days = int(self._okx_latest_1m_min_lookback_days)

                    try:
                        from backend.market.okx_best_1m import get_newest_day as okx_get_newest_day
                        newest_day = okx_get_newest_day(coin) or ""
                        if newest_day:
                            d_new = datetime.strptime(newest_day, "%Y%m%d").date()
                            days_since = (datetime.utcnow().date() - d_new).days
                            if days_since < 0:
                                days_since = 0
                            lookback_days = max(lookback_days, days_since + 1)
                        else:
                            lookback_days = max_lb
                            coin_status["note"] = "no_local_data"
                    except Exception as e:
                        coin_status["error"] = f"coverage:{type(e).__name__}"

                    if lookback_days > max_lb:
                        coin_status["note"] = "window_limited"
                        lookback_days = max_lb

                    try:
                        res = await asyncio.to_thread(
                            update_latest_okx_1m_for_coin,
                            coin=coin,
                            lookback_days=int(lookback_days),
                            overwrite=True,
                            timeout_s=float(self._okx_latest_1m_api_timeout_seconds),
                        )
                        coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                        coin_status["result"] = "ok"
                        coin_status["lookback_days"] = int(lookback_days)
                        try:
                            from backend.market.okx_best_1m import get_storage_coin_dir as okx_storage_coin_dir
                            _refresh_inventory_coin("okx", "1m", okx_storage_coin_dir(coin))
                        except Exception:
                            pass
                    except Exception as e:
                        coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                        coin_status["result"] = "error"
                        coin_status["error"] = str(e)

                    status_okx["coins"][coin] = coin_status
                    status_okx["coins_done"] = status_okx.get("coins_done", 0) + 1
                    status_okx["current_coin"] = coin
                    try:
                        await self._update_market_data_status("okx_latest_1m", status_okx)
                    except Exception:
                        pass

                    _okx_stop = _Path(f"{PBGDIR}/data/logs/okx_latest_1m_stop.flag")
                    if _okx_stop.exists():
                        try:
                            _okx_stop.unlink(missing_ok=True)
                        except Exception:
                            pass
                        status_okx["running"] = False
                        status_okx["current_coin"] = None
                        status_okx["stopped"] = True
                        status_okx["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                        try:
                            await self._update_market_data_status("okx_latest_1m", status_okx)
                        except Exception:
                            pass
                        break

                    if self._okx_latest_1m_coin_pause_seconds > 0:
                        await asyncio.sleep(float(self._okx_latest_1m_coin_pause_seconds))

                status_okx["running"] = False
                status_okx["current_coin"] = None
                status_okx["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                try:
                    await self._update_market_data_status("okx_latest_1m", status_okx)
                except Exception:
                    pass

            except Exception as e:
                try:
                    _human_log(SERVICE, f"[market-data] okx_latest_1m loop error: {e}", level='WARNING')
                except Exception:
                    pass

            _okx_flag = _Path(f"{PBGDIR}/data/logs/okx_latest_1m_run_now.flag")
            try:
                _elapsed = datetime.now().timestamp() - now_ts
                _remaining_wait = max(0.0, float(self._okx_latest_1m_interval_seconds) - _elapsed)
            except Exception:
                _remaining_wait = float(self._okx_latest_1m_interval_seconds)
            if await _wait_for_flag(_okx_flag, _remaining_wait):
                try:
                    _okx_flag.unlink(missing_ok=True)
                except Exception:
                    pass

    async def _bitget_latest_1m_loop(self):
        """Background loop: refresh Bitget USDT-FUTURES 1m candles for enabled coins."""
        await asyncio.sleep(30)  # Offset from HL/Binance/Bybit/OKX loops
        while True:
            try:
                if not self._bitget_latest_1m_enabled:
                    await asyncio.sleep(5)
                    continue

                cfg = load_market_data_config()
                coins, missing_saved_coins, auto_enable_new_coins = get_effective_enabled_coins("bitget", cfg=cfg)
                coins = [str(c).strip().upper() for c in coins if str(c).strip()]

                if missing_saved_coins and not auto_enable_new_coins:
                    try:
                        set_enabled_coins("bitget", coins)
                        _human_log(SERVICE,
                            f"[market-data] pruned unavailable enabled coins from bitget list: {', '.join(sorted(missing_saved_coins))}",
                            level="INFO",
                        )
                    except Exception as e:
                        _human_log(SERVICE, f"[market-data] failed to prune unavailable bitget coins: {e}", level="WARNING")

                if not coins:
                    # First-time setup must wake as soon as Save/Refresh queues a run.
                    flag = _Path(f"{PBGDIR}/data/logs/bitget_latest_1m_run_now.flag")
                    if await _wait_for_flag(flag, float(self._bitget_latest_1m_interval_seconds)):
                        try:
                            flag.unlink(missing_ok=True)
                        except Exception:
                            pass
                    continue

                _coins_done_offset = 0
                now = datetime.now()
                now_ts = now.timestamp()
                _prev_bitget: dict = {}
                try:
                    _prev_bitget = dict(self._market_data_status or {}).get("bitget_latest_1m", {}).get("coins", {})
                except Exception:
                    pass
                status_bitget = {
                    "exchange": "bitget",
                    "interval_seconds": int(self._bitget_latest_1m_interval_seconds),
                    "last_run_ts": int(now_ts),
                    "running": True,
                    "current_coin": None,
                    "coins_done": _coins_done_offset,
                    "coins_total": len(coins),
                    "coins": _prune_coin_status_map(_prev_bitget, coins),
                }
                try:
                    await self._update_market_data_status("bitget_latest_1m", status_bitget)
                except Exception:
                    pass

                for coin in coins:
                    coin_status: dict = {"last_fetch": None, "result": "skipped"}
                    max_lb = int(self._bitget_latest_1m_max_lookback_days)
                    lookback_days = int(self._bitget_latest_1m_min_lookback_days)

                    try:
                        from backend.market.bitget_best_1m import get_newest_day as bitget_get_newest_day
                        newest_day = bitget_get_newest_day(coin) or ""
                        if newest_day:
                            d_new = datetime.strptime(newest_day, "%Y%m%d").date()
                            days_since = (datetime.utcnow().date() - d_new).days
                            if days_since < 0:
                                days_since = 0
                            lookback_days = max(lookback_days, days_since + 1)
                        else:
                            lookback_days = max_lb
                            coin_status["note"] = "no_local_data"
                    except Exception as e:
                        coin_status["error"] = f"coverage:{type(e).__name__}"

                    if lookback_days > max_lb:
                        coin_status["note"] = "window_limited"
                        lookback_days = max_lb

                    try:
                        res = await asyncio.to_thread(
                            update_latest_bitget_1m_for_coin,
                            coin=coin,
                            lookback_days=int(lookback_days),
                            overwrite=True,
                            timeout_s=float(self._bitget_latest_1m_api_timeout_seconds),
                        )
                        coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                        coin_status["result"] = "ok"
                        coin_status["lookback_days"] = int(lookback_days)
                        try:
                            from backend.market.bitget_best_1m import get_storage_coin_dir as bitget_storage_coin_dir
                            _refresh_inventory_coin("bitget", "1m", bitget_storage_coin_dir(coin))
                        except Exception:
                            pass
                    except Exception as e:
                        coin_status["last_fetch"] = datetime.now().isoformat(sep=" ", timespec="seconds")
                        coin_status["result"] = "error"
                        coin_status["error"] = str(e)

                    status_bitget["coins"][coin] = coin_status
                    status_bitget["coins_done"] = status_bitget.get("coins_done", 0) + 1
                    status_bitget["current_coin"] = coin
                    try:
                        await self._update_market_data_status("bitget_latest_1m", status_bitget)
                    except Exception:
                        pass

                    _bitget_stop = _Path(f"{PBGDIR}/data/logs/bitget_latest_1m_stop.flag")
                    if _bitget_stop.exists():
                        try:
                            _bitget_stop.unlink(missing_ok=True)
                        except Exception:
                            pass
                        status_bitget["running"] = False
                        status_bitget["current_coin"] = None
                        status_bitget["stopped"] = True
                        status_bitget["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                        try:
                            await self._update_market_data_status("bitget_latest_1m", status_bitget)
                        except Exception:
                            pass
                        break

                    if self._bitget_latest_1m_coin_pause_seconds > 0:
                        await asyncio.sleep(float(self._bitget_latest_1m_coin_pause_seconds))

                status_bitget["running"] = False
                status_bitget["current_coin"] = None
                status_bitget["last_run_duration_s"] = int(datetime.now().timestamp() - now_ts)
                try:
                    await self._update_market_data_status("bitget_latest_1m", status_bitget)
                except Exception:
                    pass

            except Exception as e:
                try:
                    _human_log(SERVICE, f"[market-data] bitget_latest_1m loop error: {e}", level='WARNING')
                except Exception:
                    pass

            _bitget_flag = _Path(f"{PBGDIR}/data/logs/bitget_latest_1m_run_now.flag")
            try:
                _elapsed = datetime.now().timestamp() - now_ts
                _remaining_wait = max(0.0, float(self._bitget_latest_1m_interval_seconds) - _elapsed)
            except Exception:
                _remaining_wait = float(self._bitget_latest_1m_interval_seconds)
            if await _wait_for_flag(_bitget_flag, _remaining_wait):
                try:
                    _bitget_flag.unlink(missing_ok=True)
                except Exception:
                    pass

    async def request_private_client(self, exchange_id: str, user, caller: str = None):
        """Public API for callers to request a private client.

        Returns a client instance or None. Internally queues request to
        manager which performs serialized check+reserve and calls
        Exchange.get_private_ws_client.
        """
        try:
            # Ensure manager task running
            self._start_private_client_manager()
            loop = asyncio.get_running_loop()
            fut = loop.create_future()
            await self._private_client_queue.put((exchange_id, user, caller, fut))
            return await fut
        except Exception:
            return None

    async def _private_client_manager_loop(self):
        """Background manager: serially process creation requests.

        For each request we compute current counts (via Exchange.get_client_metrics()),
        decide whether to reserve a slot or return None, and call
        Exchange.get_private_ws_client while the reservation is held.
        """
        from backend.market.Exchange import Exchange as _ExchCls
        from backend.market import Exchange as _ExMod
        while True:
            try:
                exchange_id, user, caller, fut = await self._private_client_queue.get()
            except asyncio.CancelledError:
                break
            except Exception:
                # Shouldn't happen, but protect the loop
                try:
                    fut.set_result(None)
                except Exception:
                    pass
                continue

            key = f"{('kucoinfutures' if exchange_id == 'kucoin' else exchange_id)}:{getattr(user,'name',None)}"
            try:
                # Fast path: if Exchange already has a private client, return it
                try:
                    client = _ExchCls._private_ws_clients.get(key)
                    if client is not None:
                        fut.set_result(client)
                        continue
                except Exception:
                    pass

                # Compute effective caps
                try:
                    global_cap = int(getattr(_ExMod, '_RUNTIME_MAX_PRIVATE_WS_GLOBAL')) if getattr(_ExMod, '_RUNTIME_MAX_PRIVATE_WS_GLOBAL', None) is not None else getattr(_ExMod, 'MAX_PRIVATE_WS_GLOBAL')
                except Exception:
                    global_cap = getattr(_ExMod, 'MAX_PRIVATE_WS_GLOBAL')

                try:
                    runtime_per = getattr(_ExMod, '_RUNTIME_MAX_PRIVATE_WS_PER_EXCHANGE') or {}
                except Exception:
                    runtime_per = {}

                # Count existing private clients
                try:
                    metrics = _ExchCls.get_client_metrics()
                    total_now = sum(v.get('private_count', 0) for v in metrics.values())
                except Exception:
                    total_now = len(_ExchCls._private_ws_clients.keys())

                inflight_count = len(self._private_client_manager_state['inflight'])

                # Global cap check
                if global_cap is not None and (total_now + inflight_count) >= global_cap:
                    # emit warning once (use DEBUG to avoid spamming production logs)
                    if not self._private_client_manager_state.get('warned_global'):
                        try:
                            # Include a compact snapshot to aid debugging: client metrics
                            # and currently reserved inflight keys. Keep it concise.
                            snapshot = dict(metrics) if isinstance(metrics, dict) else {}
                            infl = list(self._private_client_manager_state.get('inflight', []))
                            _human_log(SERVICE, f"[ws-manager] reached GLOBAL cap ({total_now + inflight_count}/{global_cap}); returning None for user={getattr(user,'name',None)} snapshot_metrics={snapshot} inflight={infl}", level='DEBUG', user=user)
                        except Exception:
                            pass
                        self._private_client_manager_state['warned_global'] = True
                    try:
                        fut.set_result(None)
                    except Exception:
                        pass
                    continue

                # Per-exchange cap
                base_key = 'kucoinfutures' if exchange_id == 'kucoin' else exchange_id
                try:
                    if runtime_per and base_key in runtime_per:
                        cap = int(runtime_per.get(base_key))
                    else:
                        cap = getattr(_ExMod, 'MAX_PRIVATE_WS_PER_EXCHANGE').get(base_key)
                except Exception:
                    cap = None

                if cap is not None:
                    try:
                        # current per-exchange existing
                        current = 0
                        for k in _ExchCls._private_ws_clients.keys():
                            if k.startswith(f"{base_key}:"):
                                current += 1
                    except Exception:
                        current = 0
                    inflight_for_exch = sum(1 for c in self._private_client_manager_state['inflight'] if c.startswith(f"{base_key}:"))
                    if (current + inflight_for_exch) >= cap:
                        warned = self._private_client_manager_state['warned_per_exch'].get(base_key, False)
                        if not warned:
                            try:
                                snapshot = dict(metrics) if isinstance(metrics, dict) else {}
                                infl = list(self._private_client_manager_state.get('inflight', []))
                                _human_log(SERVICE, f"[ws-manager] reached cap for {base_key} ({current + inflight_for_exch}/{cap}); returning None for user={getattr(user,'name',None)} snapshot_metrics={snapshot} inflight={infl}", level='DEBUG', user=user)
                            except Exception:
                                pass
                            self._private_client_manager_state['warned_per_exch'][base_key] = True
                        try:
                            fut.set_result(None)
                        except Exception:
                            pass
                        continue

                # Reserve an in-flight slot and perform creation
                try:
                    self._private_client_manager_state['inflight'].add(key)
                except Exception:
                    pass

                try:
                    # Call into Exchange to create/get client. Exchange itself may
                    # perform its own protections; manager ensures callers are
                    # serialized enough to avoid duplicate logs and overshoot.
                    client = await _ExchCls.get_private_ws_client(exchange_id, user, caller=caller)
                    try:
                        fut.set_result(client)
                    except Exception:
                        pass
                except Exception:
                    try:
                        fut.set_result(None)
                    except Exception:
                        pass
                finally:
                    try:
                        self._private_client_manager_state['inflight'].discard(key)
                    except Exception:
                        pass
                    # Maybe clear warning flags if capacity freed
                    try:
                        # Recompute counts and clear flags if below caps
                        metrics = _ExchCls.get_client_metrics()
                        total_now = sum(v.get('private_count', 0) for v in metrics.values())
                        if global_cap is not None and total_now + len(self._private_client_manager_state['inflight']) < global_cap:
                            self._private_client_manager_state['warned_global'] = False
                        # per-exchange
                        try:
                            curr_ex = 0
                            for k in _ExchCls._private_ws_clients.keys():
                                if k.startswith(f"{base_key}:"):
                                    curr_ex += 1
                        except Exception:
                            curr_ex = 0
                        if cap is not None and (curr_ex + sum(1 for c in self._private_client_manager_state['inflight'] if c.startswith(f"{base_key}:"))) < cap:
                            self._private_client_manager_state['warned_per_exch'][base_key] = False
                    except Exception:
                        pass
            except Exception:
                try:
                    fut.set_result(None)
                except Exception:
                    pass

    async def _private_manager_maybe_clear_flags_for_exchange(self, exchange_id: str):
        """Recompute client counts and clear manager warning flags if capacity freed.

        This is called when Exchange notifies PBData that a private client was
        closed (or by internal manager after finishing a creation) so that
        the manager's 'warned' flags don't stay stuck.
        """
        try:
            from backend.market.Exchange import Exchange as _ExchCls
            from backend.market import Exchange as _ExMod
            base_key = 'kucoinfutures' if exchange_id == 'kucoin' else exchange_id
            try:
                metrics = _ExchCls.get_client_metrics()
                total_now = sum(v.get('private_count', 0) for v in metrics.values())
            except Exception:
                total_now = len(_ExchCls._private_ws_clients.keys())

            # global cap
            try:
                global_cap = int(getattr(_ExMod, '_RUNTIME_MAX_PRIVATE_WS_GLOBAL')) if getattr(_ExMod, '_RUNTIME_MAX_PRIVATE_WS_GLOBAL', None) is not None else getattr(_ExMod, 'MAX_PRIVATE_WS_GLOBAL')
            except Exception:
                global_cap = getattr(_ExMod, 'MAX_PRIVATE_WS_GLOBAL')
            if global_cap is not None and total_now + len(self._private_client_manager_state['inflight']) < global_cap:
                self._private_client_manager_state['warned_global'] = False

            # per-exchange cap
            try:
                runtime_per = getattr(_ExMod, '_RUNTIME_MAX_PRIVATE_WS_PER_EXCHANGE') or {}
            except Exception:
                runtime_per = {}
            try:
                if runtime_per and base_key in runtime_per:
                    cap = int(runtime_per.get(base_key))
                else:
                    cap = getattr(_ExMod, 'MAX_PRIVATE_WS_PER_EXCHANGE').get(base_key)
            except Exception:
                cap = None
            try:
                curr_ex = metrics.get(base_key, {}).get('private_count', 0)
            except Exception:
                curr_ex = 0
            if cap is not None and (curr_ex + sum(1 for c in self._private_client_manager_state['inflight'] if c.startswith(f"{base_key}:"))) < cap:
                try:
                    self._private_client_manager_state['warned_per_exch'][base_key] = False
                except Exception:
                    pass
        except Exception:
            pass


    async def _enqueue_debounce(self, kind: str, user):
        """Enqueue a debounce flush for `kind` ('balances'|'positions'|'orders') for `user`.

        Multiple calls within the debounce interval reset the timer. The actual
        DB write is performed by `_debounce_flusher` which respects `_rest_slot`
        gating and will retry for up to `_debounce_max_retry_seconds` before
        dropping the update.
        """
        try:
            if kind not in self._debounce_buffers:
                return
            buf = self._debounce_buffers[kind]
            name = getattr(user, 'name', None)
            now = datetime.now().timestamp()
            entry = buf.get(name)
            # Cancel existing timer task if present (to reset debounce)
            if entry is None:
                task = asyncio.create_task(self._debounce_flusher(kind, name))
                buf[name] = {'user': user, 'first_ts': now, 'task': task}
            else:
                # update user reference and reset timer
                entry['user'] = user
                entry_task = entry.get('task')
                try:
                    if entry_task and not entry_task.done():
                        entry_task.cancel()
                except Exception:
                    pass
                entry['task'] = asyncio.create_task(self._debounce_flusher(kind, name))
        except Exception:
            try:
                _human_log(SERVICE, f"[debounce] failed to enqueue {kind} for {getattr(user,'name',None)}", level='DEBUG')
            except Exception:
                pass

    async def _debounce_flusher(self, kind: str, user_name: str):
        """Task that waits the debounce interval, then attempts to persist the
        latest update for `user_name`/`kind`. Respects REST semaphore gating and
        will retry with small backoff until `_debounce_max_retry_seconds` have
        elapsed since the first queued event.
        """
        try:
            buf = self._debounce_buffers.get(kind, {})
            entry = buf.get(user_name)
            if not entry:
                return
            interval = float(self._debounce_interval_by_kind.get(kind, 2.0))
            first_ts = entry.get('first_ts', datetime.now().timestamp())
            # initial debounce sleep
            await asyncio.sleep(interval)
            # retrieve latest user ref
            entry = buf.get(user_name)
            if not entry:
                return
            user = entry.get('user')
            # If user object missing, try to find by name
            if user is None:
                try:
                    user = self.users.find_user(user_name)
                except Exception:
                    user = None
            if not user:
                # Nothing to flush
                try:
                    buf.pop(user_name, None)
                except Exception:
                    pass
                return

            start_retry = datetime.now().timestamp()
            while True:
                tried = False
                try:
                    # Use rest_slot gating for the actual DB write
                    async with self._rest_slot(user.exchange) as got:
                        if got:
                            if kind == 'balances':
                                await asyncio.to_thread(self.db.update_balances, user)
                                asyncio.create_task(_notify_api_balance())
                            elif kind == 'positions':
                                await asyncio.to_thread(self.db.update_positions, user)
                                asyncio.create_task(_notify_api_positions(user.name))
                            elif kind == 'orders':
                                await asyncio.to_thread(self.db.update_orders, user)
                            try:
                                self._last_fetch_ts[(user.name, kind)] = datetime.now().timestamp()
                            except Exception:
                                pass
                            try:
                                self._write_fetch_summary()
                            except Exception:
                                pass
                            # success: remove from buffer and exit
                            try:
                                buf.pop(user_name, None)
                            except Exception:
                                pass
                            return
                        else:
                            tried = True
                            # Could not acquire REST slot; fall through to retry logic
                except asyncio.CancelledError:
                    # task was cancelled (likely due to a reset); stop quietly
                    return
                except Exception as e:
                    tried = True
                    try:
                        tb = traceback.format_exc()
                    except Exception:
                        tb = None
                    # Detect permanent auth errors (missing credentials) — no point retrying
                    is_auth_error = False
                    try:
                        try:
                            from ccxt.base.errors import AuthenticationError as _AuthError
                        except Exception:
                            _AuthError = None
                        if _AuthError is not None and isinstance(e, _AuthError):
                            is_auth_error = True
                    except Exception:
                        pass

                    if is_auth_error:
                        try:
                            _human_log(SERVICE, f"[debounce] permanent auth error for {kind} {user_name}: {e} (dropped, will not retry)", level='WARNING', meta={'traceback': tb} if tb else None)
                        except Exception:
                            pass
                        try:
                            buf.pop(user_name, None)
                        except Exception:
                            pass
                        return

                    # Detect ccxt InvalidNonce (recv_window / server timestamp mismatch)
                    is_invalid_nonce = False
                    try:
                        # Try import ccxt error class if available
                        try:
                            from ccxt.base.errors import InvalidNonce as _InvalidNonce
                        except Exception:
                            _InvalidNonce = None
                        if _InvalidNonce is not None and isinstance(e, _InvalidNonce):
                            is_invalid_nonce = True
                        else:
                            # fallback: inspect message for recv_window/server timestamp pattern
                            msg = str(e).lower()
                            if 'invalid request' in msg and 'recv_window' in msg:
                                is_invalid_nonce = True
                    except Exception:
                        is_invalid_nonce = False

                    if is_invalid_nonce:
                        # Parse recv_window/server timestamps if possible and include in logs
                        try:
                            parsed = self._parse_recv_window_from_exception(e)
                        except Exception:
                            parsed = {}
                        try:
                            meta = {'traceback': tb} if tb else {}
                            if parsed:
                                meta.update(parsed)
                            if not meta:
                                meta = None
                            _human_log(SERVICE, f"[debounce] InvalidNonce / recv_window error for {user.exchange} {user_name}: {e}", level='WARNING', meta=meta, user=user)
                        except Exception:
                            pass
                        try:
                            # Choose backoff duration based on observed timestamp delta when available.
                            dur = None
                            if parsed and parsed.get('delta_ms') is not None:
                                # If server timestamp is ahead of request by more than recv_window,
                                # backoff at least long enough for human-visible recovery; clamp to reasonable bounds.
                                delta_s = int(abs(int(parsed.get('delta_ms'))) / 1000)
                                dur = min(max(60, delta_s + 10), 600)
                            self._set_exchange_backoff(user.exchange, reason='invalid_nonce', duration=dur or 60, user=user)
                        except Exception:
                            pass
                        # Drop this buffered entry to avoid repeated immediate retries
                        try:
                            buf.pop(user_name, None)
                        except Exception:
                            pass
                        return
                    else:
                        try:
                            if tb:
                                _human_log(SERVICE, f"[debounce] write failed for {kind} {user_name}: {e}", level='WARNING', meta={'traceback': tb})
                            else:
                                _human_log(SERVICE, f"[debounce] write failed for {kind} {user_name}: {e}", level='WARNING')
                        except Exception:
                            try:
                                _human_log(SERVICE, f"[debounce] write failed for {kind} {user_name}: {e}", level='WARNING')
                            except Exception:
                                pass

                # Decide whether to retry or give up based on elapsed time since first event
                now_ts = datetime.now().timestamp()
                elapsed_since_first = now_ts - first_ts
                if elapsed_since_first >= float(self._debounce_max_retry_seconds):
                    try:
                        _human_log(SERVICE, f"[debounce] giving up flush for {kind} {user_name} after {int(elapsed_since_first)}s (dropped)", level=self._debounce_giveup_log_level)
                    except Exception:
                        pass
                    try:
                        buf.pop(user_name, None)
                    except Exception:
                        pass
                    return

                # Backoff a bit and retry; include jitter
                await asyncio.sleep(min(1.0 + random.random() * 1.5, self._debounce_max_retry_seconds))
        except Exception:
            try:
                _human_log(SERVICE, f"[debounce] unexpected error in flusher for {kind} {user_name}", level='ERROR', meta={'traceback': traceback.format_exc()})
            except Exception:
                pass


    @asynccontextmanager
    async def _rest_slot(self, exchange: str, timeout: float = None):
        """Async context manager to acquire a per-exchange REST slot.

        Yields True if slot acquired, False if timed out. Caller is expected
        to skip or defer the REST call when False is yielded.
        """
        # Simpler, safer implementation: do not attempt to yield again when
        # an exception is propagated into this generator (the asynccontextmanager
        # machinery will re-throw the with-block exception into this generator).
        # If that happens we must not perform another yield() from here or
        # Python will raise "generator didn't stop after athrow()". Instead
        # allow the exception to propagate after performing cleanup in
        # `finally`.
        if timeout is None:
            timeout = getattr(self, '_rest_semaphore_acquire_timeout', 5.0)
        sem = self._rest_semaphores.get(exchange)
        if sem is None:
            limit = self._rest_semaphore_limits_by_exchange.get(exchange, getattr(self, '_default_rest_semaphore_limit', 3))
            sem = asyncio.Semaphore(limit)
            self._rest_semaphores[exchange] = sem
        acquired = False
        try:
            await asyncio.wait_for(sem.acquire(), timeout=timeout)
            acquired = True
            yield True
        except asyncio.TimeoutError:
            # Timed out acquiring slot: signal caller to skip the REST update
            yield False
        finally:
            if acquired:
                try:
                    sem.release()
                except Exception:
                    pass

    async def _acquire_rate_budget(self, exchange: str, operation: str, timeout: float = 60.0, weight_override: int = None) -> bool:
        """Acquire rate-limit budget tokens for an API operation.

        Returns True if budget was acquired (or exchange has no budget tracking).
        Returns False if timed out waiting for budget — caller should skip the call.
        If *weight_override* is given it is used instead of the static table lookup.
        """
        budget = self._rate_budgets.get(exchange)
        if not budget:
            return True  # no budget tracking for this exchange
        weight = weight_override if weight_override is not None else get_weight(exchange, operation)
        acquired = await budget.acquire(weight=weight, timeout=timeout, tag=operation)
        if not acquired:
            try:
                _human_log(SERVICE, f"[budget] Rate budget timeout for {exchange} op={operation} weight={weight}", level='WARNING')
            except Exception:
                pass
        return acquired

    def _set_exchange_backoff(self, exchange: str, reason: str = None, duration: int = None, user=None):
        try:
            now = datetime.now().timestamp()
            dur = duration if duration is not None else self._backoff_duration_seconds
            # long_history_poll only blocks the history poller, not the combined poller
            if reason == 'long_history_poll':
                backoff_dict = self._exchange_history_backoff_until
            else:
                backoff_dict = self._exchange_backoff_until
            # If already in backoff, increase duration (exponential-ish) to avoid
            # repeated tight retry loops. Clamp to a reasonable maximum.
            prev_until = backoff_dict.get(exchange, 0)
            prev_remaining = max(0, prev_until - now)
            # If previously backing off, double the remaining time up to max
            if prev_remaining > 0:
                new_dur = min(max(self._backoff_duration_seconds, dur, int(prev_remaining * 2)), 3600)
            else:
                new_dur = dur
            until = now + new_dur
            backoff_dict[exchange] = until
            # Pass username as `user` kwarg to human_log (human_log supports `user`)
            _human_log(SERVICE, f"[BACKOFF] Entering backoff for exchange {exchange} for {int(new_dur)}s (reason={reason})", level='WARNING', user=getattr(user, 'name', None))
        except Exception:
            pass

    def _parse_recv_window_from_exception(self, e) -> dict:
        """Attempt to extract req_timestamp and server_timestamp from ccxt/bybit InvalidNonce error messages.

        Returns dict with keys 'req_ts', 'server_ts', 'delta_ms' if found, otherwise empty dict.
        """
        try:
            text = str(e)
            # First try JSON body inside the message
            m = re.search(r"\{.*\}", text)
            if m:
                try:
                    body = json.loads(m.group(0))
                except Exception:
                    body = None
            else:
                body = None
            # Try regex extraction like req_timestamp[123],server_timestamp[456]
            rx = re.search(r"req_timestamp\[(\d+)\].*server_timestamp\[(\d+)\]", text, flags=re.IGNORECASE)
            if rx:
                req_ts = int(rx.group(1))
                server_ts = int(rx.group(2))
                delta = server_ts - req_ts
                return {'req_ts': req_ts, 'server_ts': server_ts, 'delta_ms': delta, 'body': body}
            # Fallback: look for numeric 'time' in JSON body
            if body and isinstance(body, dict):
                if 'time' in body and isinstance(body['time'], int):
                    server_ts = int(body['time'])
                    # try to find req_timestamp in message text
                    rx2 = re.search(r"req_timestamp\[(\d+)\]", text, flags=re.IGNORECASE)
                    if rx2:
                        req_ts = int(rx2.group(1))
                        delta = server_ts - req_ts
                        return {'req_ts': req_ts, 'server_ts': server_ts, 'delta_ms': delta, 'body': body}
            return {}
        except Exception:
            return {}

    def _is_exchange_in_backoff(self, exchange: str) -> bool:
        """Return True if we are currently backing off for this exchange."""
        try:
            if not exchange:
                return False
            until = self._exchange_backoff_until.get(exchange, 0)
            return datetime.now().timestamp() < until
        except Exception:
            return False

    def _is_exchange_in_history_backoff(self, exchange: str) -> bool:
        """Return True if the history poller should back off for this exchange (long_history_poll reason)."""
        try:
            if not exchange:
                return False
            until = self._exchange_history_backoff_until.get(exchange, 0)
            return datetime.now().timestamp() < until
        except Exception:
            return False

    # Small helper: treat some close messages as "normal" (don't immediately demote)
    def _is_normal_ws_close(self, msg: str) -> bool:
        if not msg:
            return False
        lower = msg.lower()
        # Common benign closure patterns (code 1000 = normal closure)
        if "code 1000" in lower or "closing code 1000" in lower or "normal closure" in lower:
            return True
        return False

    # Throttled logging for repeated network errors (reduce log spam)
    def _throttled_log_network(self, key, msg: str, throttle: float = 30.0):
        now = datetime.now().timestamp()
        last = self._last_network_error_log_ts.get(key, 0.0)
        if now - last >= throttle:
            try:
                _human_log(SERVICE, msg, level='WARNING')
            except Exception:
                pass
            self._last_network_error_log_ts[key] = now

    def _get_reconnect_sem(self, exchange: str) -> 'asyncio.Semaphore':
        """Return a per-exchange semaphore that limits concurrent WS reconnects to 2.

        When a server-side event drops all N private connections at once, all N
        asyncio tasks wake up and race to reconnect simultaneously.  Without
        throttling this overwhelms the event loop and can delay ping-pong frames
        for other exchanges, causing cascading failures.  Limiting each exchange
        to 2 concurrent reconnects spreads the storm over several seconds.
        """
        if exchange not in self._exchange_reconnect_sem:
            self._exchange_reconnect_sem[exchange] = asyncio.Semaphore(2)
        return self._exchange_reconnect_sem[exchange]

    async def _metrics_loop(self):
        """Periodic metrics logger: logs counts of shared/private clients and backoff states."""
        while True:
            try:
                from backend.market.Exchange import Exchange
                metrics = Exchange.get_client_metrics()
                lines = []
                for exch, vals in metrics.items():
                    lines.append(f"{exch}: shared={vals.get('shared',0)} private={vals.get('private_count',0)}")
                # Also include exchanges in backoff
                backoffs = []
                now = datetime.now().timestamp()
                for exch, until in list(self._exchange_backoff_until.items()):
                    if until > now:
                        backoffs.append(f"{exch}:until={int(until-now)}s")
                for exch, until in list(self._exchange_history_backoff_until.items()):
                    if until > now:
                        backoffs.append(f"{exch}(hist):until={int(until-now)}s")
                if lines or backoffs:
                    _human_log(SERVICE, f"[METRICS] Clients: {', '.join(lines)}; Backoffs: {', '.join(backoffs) if backoffs else '(none)'}", level='INFO')
                # Publish poller metrics to the API server memory cache.
                try:
                    await _notify_api_poller_metrics(self._build_poller_metrics())
                except Exception:
                    pass
                # IO debugging removed: process/db IO summary logging disabled
                # Periodic cleanup of stale entries in unbounded data structures
                self._cleanup_stale_state()
            except Exception:
                try:
                    _human_log(SERVICE, f"[METRICS] failed to collect metrics", level='WARNING')
                except Exception:
                    pass
            await asyncio.sleep(self._metrics_interval)

    def _cleanup_stale_state(self):
        """Prune stale entries from unbounded dicts/sets to prevent slow memory growth.

        Called periodically from _metrics_loop (~every 60s).  Only removes entries
        whose user is no longer in the active fetch_users list, so active state is
        never touched.
        """
        try:
            active_users = set(self.fetch_users) if self.fetch_users else set()
            if not active_users:
                return  # no users → nothing to prune

            # --- _last_fetch_ts: keyed by (user_name, kind) ---
            stale_keys = [k for k in self._last_fetch_ts if k[0] not in active_users]
            for k in stale_keys:
                self._last_fetch_ts.pop(k, None)

            # --- _last_network_error_log_ts: keyed by (exchange, user_name) or similar ---
            stale_keys = []
            for k in self._last_network_error_log_ts:
                # key is (exchange, user_name) — check index 1
                try:
                    uname = k[1] if isinstance(k, tuple) and len(k) >= 2 else None
                    if uname and uname not in active_users:
                        stale_keys.append(k)
                except Exception:
                    pass
            for k in stale_keys:
                self._last_network_error_log_ts.pop(k, None)

            # --- _ws_success_counts: keyed by (exchange, user_name) ---
            stale_keys = [k for k in self._ws_success_counts
                          if isinstance(k, tuple) and len(k) >= 2 and k[1] not in active_users]
            for k in stale_keys:
                self._ws_success_counts.pop(k, None)

            # --- _ws_restarted_once: keyed by (exchange, user_name) ---
            stale_keys = {k for k in self._ws_restarted_once
                          if isinstance(k, tuple) and len(k) >= 2 and k[1] not in active_users}
            self._ws_restarted_once -= stale_keys

            # --- _exchange_network_error_users: exchange -> {user_name: ts} ---
            for exch in list(self._exchange_network_error_users):
                entry = self._exchange_network_error_users.get(exch, {})
                stale = [u for u in entry if u not in active_users]
                for u in stale:
                    entry.pop(u, None)
                if not entry:
                    self._exchange_network_error_users.pop(exch, None)

            if stale_keys:
                _human_log(SERVICE, f"[METRICS] cleaned stale state entries for inactive users", level='DEBUG')
        except Exception:
            pass

    # fetch_users

    # --- Price buffering and background writer ---
    async def buffer_price(self, user, symbol: str, timestamp: int, price_value: float):
        """Buffer the latest price for (user.name, symbol).

        This stores only the most recent tick per (user,symbol).
        """
        try:
            lock = getattr(self, '_price_buffer_lock', None)
            if lock is None:
                # lazily create if missing
                self._price_buffer_lock = asyncio.Lock()
                lock = self._price_buffer_lock
            if hasattr(lock, '__aenter__'):
                async with lock:
                    self._price_buffer[(user.name, symbol)] = (timestamp, price_value)
            else:
                # synchronous lock (fallback)
                with lock:
                    self._price_buffer[(user.name, symbol)] = (timestamp, price_value)
        except Exception:
            try:
                _human_log(SERVICE, f"[price_buffer] buffer_price error for {getattr(user,'name',user)} {symbol}", level='DEBUG')
            except Exception:
                pass

    async def _price_writer_loop(self):
        """Background task: periodically flush buffered prices to DB."""
        while True:
            try:
                await asyncio.sleep(self._price_flush_interval)
                try:
                    await self._flush_price_buffer()
                except Exception as e:
                    try:
                        _human_log(SERVICE, f"[price_writer] flush failed: {e}", level='WARNING')
                    except Exception:
                        pass
            except asyncio.CancelledError:
                # On cancellation, attempt a final flush then exit
                try:
                    await self._flush_price_buffer()
                except Exception:
                    pass
                raise
            except Exception:
                # swallow and continue
                try:
                    _human_log(SERVICE, "[price_writer] loop encountered error; continuing", level='DEBUG')
                except Exception:
                    pass

    async def _flush_price_buffer(self):
        """Snapshot buffer and flush via blocking batch DB call."""
        lock = getattr(self, '_price_buffer_lock', None)
        if lock is None:
            self._price_buffer_lock = asyncio.Lock()
            lock = self._price_buffer_lock
        if hasattr(lock, '__aenter__'):
            async with lock:
                if not self._price_buffer:
                    return
                snapshot = [(uname, sym, ts, pr) for (uname, sym), (ts, pr) in self._price_buffer.items()]
                self._price_buffer = {}
        else:
            with lock:
                if not self._price_buffer:
                    return
                snapshot = [(uname, sym, ts, pr) for (uname, sym), (ts, pr) in self._price_buffer.items()]
                self._price_buffer = {}
        try:
            await asyncio.to_thread(self._write_prices_batch_sync, snapshot)
        except BaseException:
            failed = {(uname, sym): (ts, pr) for uname, sym, ts, pr in snapshot}
            if hasattr(lock, '__aenter__'):
                async with lock:
                    for key, value in failed.items():
                        self._price_buffer.setdefault(key, value)
            else:
                with lock:
                    for key, value in failed.items():
                        self._price_buffer.setdefault(key, value)
            raise

    def _write_prices_batch_sync(self, rows: list):
        """Blocking function run in thread to write batch rows to DB.

        rows: list of (user_name, symbol, timestamp, price)
        """
        # Database.batch_upsert_prices expects rows as (user, symbol, timestamp, price)
        formatted = [(r[0], r[1], r[2], r[3]) for r in rows]
        if hasattr(self.db, 'batch_upsert_prices'):
            self.db.batch_upsert_prices(formatted)
            return
        for user, symbol, ts, pr in formatted:
            u = self.users.find_user(user)
            if u:
                self.db.upsert_price(u, symbol, ts, pr)

    @property
    def fetch_users(self):
        return self._fetch_users
    @fetch_users.setter
    def fetch_users(self, new_fetch_users):
        self._fetch_users = new_fetch_users
        self.save_fetch_users()

    @property
    def trades_users(self):
        return self._trades_users

    @trades_users.setter
    def trades_users(self, new_trades_users):
        self._trades_users = new_trades_users
        self.save_trades_users()

    def run(self):
        with acquire_database_lock(Path(PBGDIR)):
            pass
        if not self.is_running():
            cmd = [sys.executable, '-u', str(PurePath(f'{PBGDIR}/backend/services/PBData.py'))]
            if platform.system() == "Windows":
                creationflags = subprocess.DETACHED_PROCESS
                creationflags |= subprocess.CREATE_NO_WINDOW
                subprocess.Popen(cmd, stdout=None, stderr=None, cwd=PBGDIR, text=True, creationflags=creationflags)
            else:
                subprocess.Popen(cmd, stdout=None, stderr=None, cwd=PBGDIR, text=True, start_new_session=True)
            count = 0
            while True:
                if count > 5:
                    _human_log(SERVICE, 'Error: Can not start PBData', level='ERROR')
                    break
                sleep(1)
                if self.is_running():
                    break
                count += 1
    

    def stop(self):
        if self.is_running():
            _human_log(SERVICE, 'Stop: PBData', level='INFO')
            try:
                psutil.Process(self.my_pid).kill()
            except psutil.NoSuchProcess:
                pass

    def restart(self):
        if self.is_running():
            self.stop()
            self.run()

    def is_running(self):
        self.load_pid()
        try:
            if self.my_pid and psutil.pid_exists(self.my_pid) and any(sub.lower().endswith("pbdata.py") for sub in psutil.Process(self.my_pid).cmdline()):
                return True
        except psutil.NoSuchProcess:
            pass
        return False

    def load_pid(self):
        if self.pidfile.exists():
            with open(self.pidfile) as f:
                pid = f.read()
                self.my_pid = int(pid) if pid.isnumeric() else None

    def save_pid(self):
        self.my_pid = os.getpid()
        tmp_path = self.pidfile.with_suffix(self.pidfile.suffix + '.tmp')
        with tmp_path.open('w', encoding='utf-8') as f:
            f.write(str(self.my_pid))
        tmp_path.replace(self.pidfile)
    
    def load_fetch_users(self):
        """Compatibility wrapper that reloads one complete PBData generation."""
        return self._load_settings()

    def load_trades_users(self):
        """Load the user list which is allowed to download/store executions (trades).

        Default: empty list (no trades download) unless explicitly configured.
        """
        return self._load_settings()
    
    def save_fetch_users(self):
        save_ini("pbdata", "fetch_users", f'{self.fetch_users}')

    def save_trades_users(self):
        save_ini("pbdata", "trades_users", f'{self.trades_users}')

    async def _order_poll_loop(self, user, interval_seconds: int = 5):
        _human_log(SERVICE, f"[poll] Starting orders poller for {user.name}", level='INFO', user=user)
        while True:
            try:
                await asyncio.to_thread(self.db.update_orders, user)
                try:
                    self._last_fetch_ts[(user.name, 'orders')] = datetime.now().timestamp()
                except Exception:
                    pass
                try:
                    self._write_fetch_summary()
                except Exception:
                    pass
            except Exception as e:
                _human_log(SERVICE, f"[poll] Orders poll failed for {user.name}: {e}", level='ERROR', user=user)
            await asyncio.sleep(interval_seconds)

    async def _position_poll_loop(self, user, interval_seconds: int = 5):
        _human_log(SERVICE, f"[poll] Starting positions poller for {user.name}", level='INFO', user=user)
        while True:
            try:
                await asyncio.to_thread(self.db.update_positions, user)
                try:
                    self._last_fetch_ts[(user.name, 'positions')] = datetime.now().timestamp()
                except Exception:
                    pass
                try:
                    self._write_fetch_summary()
                except Exception:
                    pass
            except Exception as e:
                _human_log(SERVICE, f"[poll] Positions poll failed for {user.name}: {e}", level='ERROR', user=user)
            await asyncio.sleep(interval_seconds)

    async def _shared_poll_serial(
        self,
        kind: str,
        interval_seconds: int,
        per_exchange: bool = True,
        start_immediately: bool = False,
        start_delay_seconds: float = 0.0,
        initial_jitter_seconds: float = 0.0,
        exchange_filter: str = None,
    ):
        """Generic serial poller for 'positions', 'history', 'orders', 'balances', or 'executions'.

        By default, the poller sleeps for `interval_seconds` before the first run.
        If `start_immediately=True`, it runs one cycle early, optionally after a
        startup delay. With `start_delay_seconds` and `initial_jitter_seconds`,
        the first run is delayed by a random amount in the range
        `[start_delay_seconds - initial_jitter_seconds, start_delay_seconds + initial_jitter_seconds]`.
        After the first run, the poller follows the regular interval cadence.

        If `exchange_filter` is set, only users of that specific exchange are polled.
        This enables per-exchange parallel tasks — each exchange gets its own
        interval cycle independent of other slow exchanges.
        """
        backoff = 0
        max_backoff = 600
        base_interval = max(10, interval_seconds)
        exch_label = f" exchange={exchange_filter}" if exchange_filter else ""
        _human_log(SERVICE, f"[poll] Starting shared serial poller kind={kind} interval={base_interval}s{exch_label}", level='INFO')
        while True:
            if start_immediately:
                # Only the first iteration runs early.
                start_immediately = False
                try:
                    center = float(start_delay_seconds or 0.0)
                    jitter = float(initial_jitter_seconds or 0.0)
                    low = max(0.0, center - jitter)
                    high = max(low, center + jitter)
                    if high > 0:
                        await asyncio.sleep(random.uniform(low, high))
                except Exception:
                    pass
            else:
                delay = base_interval + backoff
                await asyncio.sleep(delay)
            users = [u for u in self.users if u.name in self.fetch_users]
            if exchange_filter:
                users = [u for u in users if u.exchange == exchange_filter]
            if kind == 'executions':
                try:
                    allowed = set(self.trades_users or [])
                except Exception:
                    allowed = set()
                users = [u for u in users if u.name in allowed]
            if not users:
                continue
            if per_exchange:
                groups = {}
                for u in users:
                    groups.setdefault(u.exchange, []).append(u)
                batches = groups.items()
            else:
                batches = [(None, users)]
            had_rate_limit = False
            _serial_cycle_start = datetime.now().timestamp()
            _serial_users_polled = 0
            for exch, batch_users in batches:
                # Skip this exchange while in backoff (not for budget-tracked exchanges).
                # For kind='history', also check history-specific backoff (long_history_poll).
                _has_budget_ex = exch and exch in self._rate_budgets
                in_backoff = exch and not _has_budget_ex and self._is_exchange_in_backoff(exch)
                if not in_backoff and not _has_budget_ex and kind == 'history':
                    in_backoff = exch and self._is_exchange_in_history_backoff(exch)
                if in_backoff:
                    _human_log(SERVICE, f"[poll] Skipping shared {kind} poll for {exch} due to backoff", level='INFO')
                    continue
                # Acquire per-exchange budget lock so pollers don't starve each other.
                _bpl2 = self._budget_poller_locks.get(exch)
                if _bpl2:
                    await _bpl2.acquire()
                try:
                    for user in batch_users:
                        try:
                            if kind == 'positions':
                                # Gate shared REST calls using per-exchange REST slot
                                exchange_for_slot = exch or user.exchange
                                try:
                                    async with self._rest_slot(exchange_for_slot) as got:
                                        if got:
                                            await asyncio.to_thread(self.db.update_positions, user)
                                            try:
                                                self._last_fetch_ts[(user.name, 'positions')] = datetime.now().timestamp()
                                            except Exception:
                                                pass
                                        else:
                                            # Could not acquire REST slot; skip this update
                                            try:
                                                _human_log(SERVICE, f"[poll] Skipped positions update for {user.name}; rest slot busy for {exchange_for_slot}", level=self._rest_slot_busy_log_level)
                                            except Exception:
                                                pass
                                            had_rate_limit = True
                                except Exception as e:
                                    # Handle InvalidNonce specially to avoid generator issues and retry storms
                                    try:
                                        msg = str(e).lower()
                                        if 'invalid request' in msg and 'recv_window' in msg:
                                            tb = traceback.format_exc()
                                            try:
                                                parsed = self._parse_recv_window_from_exception(e)
                                            except Exception:
                                                parsed = {}
                                            try:
                                                meta = {'traceback': tb} if tb else {}
                                                if parsed:
                                                    meta.update(parsed)
                                                if not meta:
                                                    meta = None
                                                _human_log(SERVICE, f"[poll] InvalidNonce / recv_window error for {user.name} ({user.exchange}): {e}", level='WARNING', meta=meta)
                                            except Exception:
                                                pass
                                            try:
                                                dur = None
                                                if parsed and parsed.get('delta_ms') is not None:
                                                    delta_s = int(abs(int(parsed.get('delta_ms'))) / 1000)
                                                    dur = min(max(60, delta_s + 10), 600)
                                                self._set_exchange_backoff(user.exchange, reason='invalid_nonce', duration=dur or 60, user=user)
                                            except Exception:
                                                pass
                                            had_rate_limit = True
                                            continue
                                    except Exception:
                                        pass
                            elif kind == 'orders':
                                exchange_for_slot = exch or user.exchange
                                try:
                                    async with self._rest_slot(exchange_for_slot) as got:
                                        if got:
                                            await asyncio.to_thread(self.db.update_orders, user)
                                            try:
                                                self._last_fetch_ts[(user.name, 'orders')] = datetime.now().timestamp()
                                            except Exception:
                                                pass
                                        else:
                                            try:
                                                _human_log(SERVICE, f"[poll] Skipped orders update for {user.name}; rest slot busy for {exchange_for_slot}", level=self._rest_slot_busy_log_level)
                                            except Exception:
                                                pass
                                            had_rate_limit = True
                                except Exception as e:
                                    try:
                                        msg = str(e).lower()
                                        if 'invalid request' in msg and 'recv_window' in msg:
                                            tb = traceback.format_exc()
                                            try:
                                                parsed = self._parse_recv_window_from_exception(e)
                                            except Exception:
                                                parsed = {}
                                            try:
                                                meta = {'traceback': tb} if tb else {}
                                                if parsed:
                                                    meta.update(parsed)
                                                if not meta:
                                                    meta = None
                                                _human_log(SERVICE, f"[poll] InvalidNonce / recv_window error for {user.name} ({user.exchange}): {e}", level='WARNING', meta=meta)
                                            except Exception:
                                                pass
                                            try:
                                                dur = None
                                                if parsed and parsed.get('delta_ms') is not None:
                                                    delta_s = int(abs(int(parsed.get('delta_ms'))) / 1000)
                                                    dur = min(max(60, delta_s + 10), 600)
                                                self._set_exchange_backoff(user.exchange, reason='invalid_nonce', duration=dur or 60, user=user)
                                            except Exception:
                                                pass
                                            had_rate_limit = True
                                            continue
                                    except Exception:
                                        pass
                            elif kind == 'history':
                                # Instrument shared history polling for debugging/tracing
                                key = (user.name, user.exchange)
                                start_ts = datetime.now().timestamp()
                                _human_log(SERVICE, f"[poll] Shared history poll START for {user.name} ({user.exchange})", level='INFO', user=user)
                                # Time the history update; if it is very long, mark exchange backoff
                                exchange_for_slot = exch or user.exchange
                                try:
                                    async with self._rest_slot(exchange_for_slot) as got:
                                        if not got:
                                            try:
                                                _human_log(SERVICE, f"[poll] Skipped history update for {user.name}; rest slot busy for {exchange_for_slot}", level=self._rest_slot_busy_log_level)
                                            except Exception:
                                                pass
                                            had_rate_limit = True
                                        else:
                                            # Acquire rate budget before history fetch
                                            _budget_ok = await self._acquire_rate_budget(exchange_for_slot, 'fetch_history')
                                            if not _budget_ok:
                                                pass  # budget timeout — skip but don't set backoff
                                            try:
                                                if _budget_ok:
                                                    await asyncio.to_thread(self.db.update_history, user)
                                                    asyncio.create_task(_notify_api_income(getattr(user, 'name', '')))
                                                    # Mark balance + positions + orders as stale so the next combined
                                                    # cycle refreshes them (fills/funding change both).
                                                    try:
                                                        self._balance_stale_users.add(user.name)
                                                        self._positions_stale_users.add(user.name)
                                                        self._orders_stale_users.add(user.name)
                                                    except Exception:
                                                        pass
                                            except Exception as e:
                                                # Some runtime errors seen under heavy load look like
                                                # "generator didn't stop after athrow()". Treat these
                                                # as transient and escalate to backoff while logging.
                                                msg = str(e)
                                                lower = msg.lower()
                                                if 'invalid request' in lower and 'recv_window' in lower:
                                                    tb = traceback.format_exc()
                                                    try:
                                                        parsed = self._parse_recv_window_from_exception(e)
                                                    except Exception:
                                                        parsed = {}
                                                    try:
                                                        meta = {'traceback': tb} if tb else {}
                                                        if parsed:
                                                            meta.update(parsed)
                                                        if not meta:
                                                            meta = None
                                                        _human_log(SERVICE, f"[poll] InvalidNonce / recv_window error for {user.name} ({user.exchange}): {e}", level='WARNING', meta=meta)
                                                    except Exception:
                                                        pass
                                                    try:
                                                        dur = None
                                                        if parsed and parsed.get('delta_ms') is not None:
                                                            delta_s = int(abs(int(parsed.get('delta_ms'))) / 1000)
                                                            dur = min(max(60, delta_s + 10), 600)
                                                        self._set_exchange_backoff(user.exchange, reason='invalid_nonce', duration=dur or 60, user=user)
                                                    except Exception:
                                                        pass
                                                    had_rate_limit = True
                                                elif 'generator didn\'t stop after athrow' in msg or 'athrow' in lower:
                                                    try:
                                                        _human_log(SERVICE, f"[poll] history update failed for {user.name}: {msg}", level='ERROR')
                                                    except Exception:
                                                        pass
                                                    had_rate_limit = True
                                                else:
                                                    # Re-raise unexpected exceptions to be handled by outer handler
                                                    raise
                                except Exception as e:
                                    raise
                                dur_ms = int((datetime.now().timestamp() - start_ts) * 1000)
                                if dur_ms / 1000.0 > self._long_poll_threshold_seconds:
                                    # mark exchange as overloaded and backoff longer (include user for logging)
                                    try:
                                        self._set_exchange_backoff(user.exchange, reason='long_history_poll', duration=self._backoff_duration_seconds * 2, user=user)
                                    except Exception:
                                        pass
                                # record last successful REST history poll time per user/exchange
                                try:
                                    self._history_rest_last[key] = start_ts
                                    try:
                                        self._last_fetch_ts[(user.name, 'history')] = start_ts
                                    except Exception:
                                        pass
                                except Exception:
                                    pass
                                try:
                                    self._write_fetch_summary()
                                except Exception:
                                    pass
                                _human_log(SERVICE, f"[poll] Shared history poll DONE for {user.name} ({user.exchange}) dur={dur_ms}ms", level='INFO', user=user)
                            elif kind == 'executions':
                                # Re-check allowed executions users before each fetch so that
                                # removing a user in the UI takes effect immediately even
                                # mid-cycle.
                                try:
                                    if user.name not in (self.trades_users or []):
                                        continue
                                except Exception:
                                    # Fail-safe: if we cannot determine the allow-list, skip.
                                    continue
                                start_ts = datetime.now().timestamp()
                                exchange_for_slot = exch or user.exchange
                                did_run = False
                                fetched = None
                                inserted = None
                                try:
                                    async with self._rest_slot(exchange_for_slot) as got:
                                        if not got:
                                            try:
                                                _human_log(SERVICE, f"[poll] Skipped executions update for {user.name}; rest slot busy for {exchange_for_slot}", level=self._rest_slot_busy_log_level)
                                            except Exception:
                                                pass
                                            had_rate_limit = True
                                        else:
                                            _exec_budget_ok = await self._acquire_rate_budget(exchange_for_slot, 'fetch_executions')
                                            if _exec_budget_ok:
                                                did_run = True
                                                res = await asyncio.to_thread(self.db.update_executions, user)
                                                if isinstance(res, dict) and res.get('error'):
                                                    raise RuntimeError(f"Execution update failed for {user.name}")
                                                try:
                                                    if isinstance(res, dict):
                                                        fetched = res.get('fetched')
                                                        inserted = res.get('inserted')
                                                        if inserted and inserted > 0:
                                                            self._balance_stale_users.add(user.name)
                                                            self._positions_stale_users.add(user.name)
                                                            self._orders_stale_users.add(user.name)
                                                except Exception:
                                                    pass
                                                try:
                                                    self._last_fetch_ts[(user.name, 'executions')] = start_ts
                                                except Exception:
                                                    pass
                                    try:
                                        self._write_fetch_summary()
                                    except Exception:
                                        pass
                                except Exception:
                                    # Let outer handler log traceback + handle rate-limit keywords.
                                    raise
                                if did_run:
                                    try:
                                        dur_ms = int((datetime.now().timestamp() - start_ts) * 1000)
                                        _human_log(SERVICE,
                                            f"[poll] Shared executions poll DONE for {user.name} ({user.exchange}) dur={dur_ms}ms fetched={fetched} inserted={inserted}",
                                            level='INFO',
                                            user=user,
                                        )
                                    except Exception:
                                        pass
                            elif kind == 'balances':
                                exchange_for_slot = exch or user.exchange
                                try:
                                    async with self._rest_slot(exchange_for_slot) as got:
                                        if got:
                                            await asyncio.to_thread(self.db.update_balances, user)
                                            asyncio.create_task(_notify_api_balance())
                                            try:
                                                self._last_fetch_ts[(user.name, 'balances')] = datetime.now().timestamp()
                                            except Exception:
                                                pass
                                            try:
                                                self._write_fetch_summary()
                                            except Exception:
                                                pass
                                        else:
                                            try:
                                                _human_log(SERVICE, f"[poll] Skipped balances update for {user.name}; rest slot busy for {exchange_for_slot}", level=self._rest_slot_busy_log_level)
                                            except Exception:
                                                pass
                                            had_rate_limit = True
                                except Exception as e:
                                    try:
                                        msg = str(e).lower()
                                        if 'invalid request' in msg and 'recv_window' in msg:
                                                tb = traceback.format_exc()
                                                try:
                                                    parsed = self._parse_recv_window_from_exception(e)
                                                except Exception:
                                                    parsed = {}
                                                try:
                                                    meta = {'traceback': tb} if tb else {}
                                                    if parsed:
                                                        meta.update(parsed)
                                                    if not meta:
                                                        meta = None
                                                    _human_log(SERVICE, f"[poll] InvalidNonce / recv_window error for {user.name} ({user.exchange}): {e}", level='WARNING', meta=meta)
                                                except Exception:
                                                    pass
                                                try:
                                                    dur = None
                                                    if parsed and parsed.get('delta_ms') is not None:
                                                        delta_s = int(abs(int(parsed.get('delta_ms'))) / 1000)
                                                        dur = min(max(60, delta_s + 10), 600)
                                                    self._set_exchange_backoff(user.exchange, reason='invalid_nonce', duration=dur or 60, user=user)
                                                except Exception:
                                                    pass
                                                had_rate_limit = True
                                                continue
                                    except Exception:
                                        pass
                            # (duplicate branches removed)
                        except Exception as e:
                            msg = str(e)
                            tb = traceback.format_exc()
                            try:
                                _human_log(SERVICE, f"[poll] Shared {kind} poll failed for {user.name}: {e}", level='ERROR', meta={'traceback': tb})
                            except Exception:
                                pass
                            _err_exch2 = getattr(user, 'exchange', None) or exch or 'unknown'
                            try:
                                self._poller_metrics[_err_exch2]['errors'] += 1
                            except Exception:
                                pass
                            lower = msg.lower()
                            if '429' in lower or 'too many requests' in lower or 'rate limit' in lower:
                                had_rate_limit = True
                                try:
                                    self._poller_metrics[_err_exch2]['rate_limit_429'] += 1
                                except Exception:
                                    pass
                        else:
                            _serial_users_polled += 1
                        # Small stagger between per-user REST requests to avoid bursts
                        # Skip for exchanges with budget tracking (budget handles pacing)
                        _has_budget2 = (exch or getattr(user, 'exchange', None) or '') in self._rate_budgets
                        if not _has_budget2:
                            try:
                                pause_val = self._shared_rest_pause_by_exchange.get(exch, self._shared_rest_user_pause)
                                if pause_val and pause_val > 0:
                                    jitter = random.uniform(0, pause_val * 0.2)
                                    await asyncio.sleep(pause_val + jitter)
                            except Exception:
                                pass
                finally:
                    if _bpl2:
                        _bpl2.release()
            # Record per-exchange history/serial-poller metrics
            if kind == 'history':
                _serial_cycle_end = datetime.now().timestamp()
                _serial_exch = exchange_filter or 'all'
                try:
                    m = self._poller_metrics[_serial_exch]
                    m['history_last_ts'] = _serial_cycle_end
                    m['history_cycle_ms'] = int((_serial_cycle_end - _serial_cycle_start) * 1000)
                    m['history_users'] = _serial_users_polled
                except Exception:
                    pass
            if had_rate_limit:
                # Skip backoff escalation for exchanges with budget tracking
                if exchange_filter and exchange_filter in self._rate_budgets:
                    pass
                else:
                    backoff = min(max_backoff, backoff + 30)
            else:
                if backoff:
                    _human_log(SERVICE, f"[poll] Shared {kind} poll recovered; resetting backoff", level='INFO')
                backoff = 0

    async def _shared_combined_poll_serial(self, interval_seconds: int = 60, per_exchange: bool = True, exchange_filter: str = None):
        """Shared poller that sequentially runs balances, positions and orders per user.

        This ensures only one REST "connection" worth of work is performed at a time
        for these combined kinds (per exchange), reducing parallel HTTP load.
        History polling remains separate because it can be long-running.
        If `exchange_filter` is set, only users of that specific exchange are polled.
        """
        backoff = 0
        max_backoff = 600
        base_interval = max(10, interval_seconds)
        exch_label = f" exchange={exchange_filter}" if exchange_filter else ""
        _human_log(SERVICE, f"[poll] Starting shared COMBINED poller interval={base_interval}s{exch_label}", level='INFO')
        # Persistent Exchange instances per user — keeps CCXT's markets cache alive
        # across poll cycles so load_markets() is only called once (not once per cycle).
        _user_exch: dict = {}
        while True:
            delay = base_interval + backoff
            await asyncio.sleep(delay)
            users = [u for u in self.users if u.name in self.fetch_users]
            if exchange_filter:
                users = [u for u in users if u.exchange == exchange_filter]
            if not users:
                continue
            if per_exchange:
                groups = {}
                for u in users:
                    groups.setdefault(u.exchange, []).append(u)
                batches = groups.items()
            else:
                batches = [(None, users)]
            had_rate_limit = False
            _combined_cycle_start = datetime.now().timestamp()
            _combined_users_polled = 0
            # Remove persistent instances for users no longer active
            _active_names = {u.name for u in users}
            for _stale_name in [n for n in list(_user_exch) if n not in _active_names]:
                try:
                    _user_exch.pop(_stale_name).close()
                except Exception:
                    pass
            for exch, batch_users in batches:
                if exch and exch not in self._rate_budgets and self._is_exchange_in_backoff(exch):
                    _human_log(SERVICE, f"[poll] Skipping shared COMBINED poll for {exch} due to backoff")
                    continue
                exchange_rate_limited = False
                # Acquire per-exchange budget lock so combined/history don't starve each other.
                _bpl = self._budget_poller_locks.get(exch)
                if _bpl:
                    await _bpl.acquire()
                try:
                    for user in batch_users:
                        if exchange_rate_limited:
                            break
                        try:
                            exchange_for_slot = exch or getattr(user, 'exchange', None) or 'unknown'
                            async with self._rest_slot(exchange_for_slot) as got:
                                if not got:
                                    _human_log(SERVICE, f"[poll] Shared COMBINED poll skipped {user.name}: REST slot timed out", level='DEBUG', user=user.name)
                                    try:
                                        self._poller_metrics[exchange_for_slot]['rest_slot_timeouts'] += 1
                                    except Exception:
                                        pass
                                    continue
                                # ── Balance: skip if timer not due AND user not stale ──
                                _balance_due = True
                                try:
                                    _last_bal = self._last_fetch_ts.get((user.name, 'balances'))
                                    if _last_bal is not None:
                                        _bal_age = datetime.now().timestamp() - _last_bal
                                        _bal_interval = getattr(self, '_poll_interval_balance_seconds', 300)
                                        _is_stale = user.name in getattr(self, '_balance_stale_users', set())
                                        if _bal_age < _bal_interval and not _is_stale:
                                            _balance_due = False
                                except Exception:
                                    pass
                                # ── Positions: skip if timer not due AND user not stale ──
                                _positions_due = True
                                try:
                                    _last_pos = self._last_fetch_ts.get((user.name, 'positions'))
                                    if _last_pos is not None:
                                        _pos_age = datetime.now().timestamp() - _last_pos
                                        _pos_interval = getattr(self, '_poll_interval_positions_seconds', 300)
                                        _is_pos_stale = user.name in getattr(self, '_positions_stale_users', set())
                                        if _pos_age < _pos_interval and not _is_pos_stale:
                                            _positions_due = False
                                except Exception:
                                    pass
                                # ── Orders: skip if timer not due AND user not stale ──
                                _orders_due = True
                                try:
                                    _last_ord = self._last_fetch_ts.get((user.name, 'orders'))
                                    if _last_ord is not None:
                                        _ord_age = datetime.now().timestamp() - _last_ord
                                        _ord_interval = getattr(self, '_poll_interval_orders_seconds', 60)
                                        _is_ord_stale = user.name in getattr(self, '_orders_stale_users', set())
                                        if _ord_age < _ord_interval and not _is_ord_stale:
                                            _orders_due = False
                                except Exception:
                                    pass
                                # Nothing to do for this user
                                if not _balance_due and not _positions_due and not _orders_due:
                                    _combined_users_polled += 1
                                    try:
                                        self._write_fetch_summary()
                                    except Exception:
                                        pass
                                    continue
                                # ── Persistent shared Exchange ──
                                # Reuse the same Exchange instance across poll cycles so that
                                # CCXT's markets cache (self.instance.markets) is not discarded
                                # between cycles.  On Hyperliquid, fetch_positions() calls
                                # load_markets() internally; with a fresh instance that means
                                # 3-4 extra REST calls per user per cycle → 429s.  With a
                                # persistent instance the cache hit skips those calls entirely.
                                _n_due = int(_balance_due) + int(_positions_due) + int(_orders_due)
                                from backend.market.Exchange import credential_fingerprint as _credential_fingerprint
                                current_fingerprint = _credential_fingerprint(user)
                                cached_exchange = _user_exch.get(user.name)
                                if cached_exchange is not None and getattr(cached_exchange, 'credential_fingerprint', '') != current_fingerprint:
                                    try:
                                        cached_exchange.close()
                                    finally:
                                        _user_exch.pop(user.name, None)
                                if user.name not in _user_exch:
                                    _user_exch[user.name] = _Exchange(user.exchange, user)
                                _shared_exch = _user_exch[user.name]
                                try:
                                    if _balance_due:
                                        if not await self._acquire_rate_budget(exchange_for_slot, 'fetch_balance'):
                                            continue
                                        await asyncio.to_thread(self.db.update_balances, user, _shared_exch)
                                        asyncio.create_task(_notify_api_balance())
                                        try:
                                            self._last_fetch_ts[(user.name, 'balances')] = datetime.now().timestamp()
                                        except Exception:
                                            pass
                                        try:
                                            self._balance_stale_users.discard(user.name)
                                        except Exception:
                                            pass
                                    if _positions_due:
                                        if not await self._acquire_rate_budget(exchange_for_slot, 'fetch_positions'):
                                            continue
                                        await asyncio.to_thread(self.db.update_positions, user, _shared_exch)
                                        try:
                                            self._last_fetch_ts[(user.name, 'positions')] = datetime.now().timestamp()
                                        except Exception:
                                            pass
                                        try:
                                            self._positions_stale_users.discard(user.name)
                                        except Exception:
                                            pass
                                        # Positions changed → orders probably changed too
                                        try:
                                            self._orders_stale_users.add(user.name)
                                        except Exception:
                                            pass
                                    if not _orders_due:
                                        _combined_users_polled += 1
                                        try:
                                            self._write_fetch_summary()
                                        except Exception:
                                            pass
                                        continue
                                    # Dynamic weight: fetch_open_orders is called once PER position
                                    _n_pos = 1
                                    try:
                                        _pos_rows = self.db.fetch_positions(user)
                                        if _pos_rows:
                                            _n_pos = max(1, len(_pos_rows))
                                    except Exception:
                                        pass
                                    _orders_weight = get_weight(exchange_for_slot, 'fetch_open_orders') * _n_pos
                                    if not await self._acquire_rate_budget(exchange_for_slot, 'fetch_open_orders', weight_override=_orders_weight):
                                        continue
                                    await asyncio.to_thread(self.db.update_orders, user, _shared_exch)
                                    try:
                                        self._last_fetch_ts[(user.name, 'orders')] = datetime.now().timestamp()
                                    except Exception:
                                        pass
                                    try:
                                        self._orders_stale_users.discard(user.name)
                                    except Exception:
                                        pass
                                    _combined_users_polled += 1
                                    try:
                                        self._write_fetch_summary()
                                    except Exception:
                                        pass
                                finally:
                                    # Do NOT close _shared_exch here — we keep it alive
                                    # so CCXT's markets cache survives to the next cycle.
                                    pass
                        except Exception as e:
                            msg = str(e)
                            tb = traceback.format_exc()
                            try:
                                _human_log(SERVICE, f"[poll] Shared COMBINED poll failed for {user.name}: {e}", level='ERROR', meta={'traceback': tb})
                            except Exception:
                                pass
                            _err_exch = getattr(user, 'exchange', None) or exch or 'unknown'
                            try:
                                self._poller_metrics[_err_exch]['errors'] += 1
                            except Exception:
                                pass
                            lower = msg.lower()
                            if '429' in lower or 'too many requests' in lower or 'rate limit' in lower:
                                had_rate_limit = True
                                exchange_rate_limited = True
                                try:
                                    self._poller_metrics[_err_exch]['rate_limit_429'] += 1
                                except Exception:
                                    pass
                                # Skip backoff for exchanges with budget tracking (budget handles pacing)
                                if _err_exch not in self._rate_budgets:
                                    try:
                                        self._set_exchange_backoff(user.exchange, reason='rate_limit_429', duration=45, user=user)
                                    except Exception:
                                        pass
                        if not exchange_rate_limited:
                            # Skip fixed pause for exchanges with budget tracking (budget handles pacing)
                            _has_budget = (exch or getattr(user, 'exchange', None) or '') in self._rate_budgets
                            if not _has_budget:
                                try:
                                    pause_val = self._shared_rest_pause_by_exchange.get(exch, self._shared_rest_user_pause)
                                    if pause_val and pause_val > 0:
                                        jitter = random.uniform(0, pause_val * 0.2)
                                        await asyncio.sleep(pause_val + jitter)
                                except Exception:
                                    pass
                finally:
                    if _bpl:
                        _bpl.release()
            # Record per-exchange combined-poller metrics
            _combined_cycle_end = datetime.now().timestamp()
            _combined_exch = exchange_filter or 'all'
            try:
                m = self._poller_metrics[_combined_exch]
                m['combined_last_ts'] = _combined_cycle_end
                m['combined_cycle_ms'] = int((_combined_cycle_end - _combined_cycle_start) * 1000)
                m['combined_users'] = _combined_users_polled
            except Exception:
                pass
            if had_rate_limit:
                # Skip backoff escalation for exchanges with budget tracking
                if exchange_filter and exchange_filter in self._rate_budgets:
                    pass
                else:
                    backoff = min(max_backoff, backoff + 30)
            else:
                if backoff:
                    _human_log(SERVICE, f"[poll] Shared COMBINED poll recovered; resetting backoff")
                backoff = 0

    async def _balance_poll_loop(self, user, interval_seconds: int = 30):
        _human_log(SERVICE, f"[poll] Starting balance poller for {user.name}", level='INFO', user=user)
        while True:
            try:
                await asyncio.to_thread(self.db.update_balances, user)
                asyncio.create_task(_notify_api_balance())
                try:
                    self._last_fetch_ts[(user.name, 'balances')] = datetime.now().timestamp()
                except Exception:
                    pass
            except Exception as e:
                _human_log(SERVICE, f"[poll] Balance poll failed for {user.name}: {e}", level='ERROR', user=user)
            await asyncio.sleep(interval_seconds)

    def _to_ccxt_symbol(self, symbol: str) -> str:
        if symbol.endswith('USDT'):
            return f"{symbol[:-4]}/USDT:USDT"
        if symbol.endswith('USDC'):
            return f"{symbol[:-4]}/USDC:USDC"
        return symbol

    async def _price_exchange_ws_loop(self, exchange: str):
        from backend.market.Exchange import Exchange
        last_price_write_ts = {}
        throttle_interval_sec = 1.0

        while True:
            exch = Exchange(exchange, None)
            ex = await Exchange.get_shared_ws_client(exchange)
            if not ex:
                _human_log(SERVICE, f"[ws] ccxtpro unavailable (price) for exchange {exchange}; retrying in 10s", level='WARNING')
                await asyncio.sleep(10)
                continue
            _human_log(SERVICE, f"[ws] Starting price watcher for exchange {exchange}", level='INFO')
            started_logged = False
            last_heartbeat_ts = 0
            self._price_ticks_count[exchange] = 0
            try:
                if hasattr(ex, 'load_markets'):
                    lm = ex.load_markets()
                    import asyncio as _asyncio  # local alias to check coroutine
                    if _asyncio.iscoroutine(lm):
                        await lm
                    else:
                        # Run sync load_markets without blocking loop
                        await asyncio.to_thread(ex.load_markets)
            except Exception as e:
                _human_log(SERVICE, f"[ws] load_markets failed for exchange {exchange}: {e}", level='WARNING')
            try:
                subscribe_backoff = 0
                batch_chunk_index = 0
                while True:
                    cfg = self._price_exchange_config.get(exchange, {})
                    symbols = sorted(set(cfg.get('symbols', set())))
                    mapping = cfg.get('mapping', {})
                    # Build a full list of unique users for this mapping so
                    # we can log and react deterministically to subscribe
                    # rejection errors (some exchanges impose a hard limit).
                    unique_users_all = []
                    seen_all = set()
                    for ccxt_sym, lst in mapping.items():
                        for user_name, _ in lst:
                            if user_name not in seen_all:
                                seen_all.add(user_name)
                                unique_users_all.append(user_name)
                    # Apply per-exchange user tracking limits if configured.
                    user_limit = self._price_subscribe_user_limit_by_exchange.get(exchange)
                    if user_limit is not None:
                        # Build ordered list of unique users from mapping and trim if necessary
                        unique_users = []
                        seen = set()
                        for ccxt_sym, lst in mapping.items():
                            for user_name, _ in lst:
                                if user_name not in seen:
                                    seen.add(user_name)
                                    unique_users.append(user_name)
                        if len(unique_users) > user_limit:
                            allowed_list = unique_users[:user_limit]
                            blocked_list = unique_users[user_limit:]
                            allowed = set(allowed_list)
                            # Build reduced mapping that only includes allowed users
                            reduced = {}
                            for ccxt_sym, lst in mapping.items():
                                filtered = [t for t in lst if t[0] in allowed]
                                if filtered:
                                    reduced[ccxt_sym] = filtered
                            # Persist reduced mapping back into the exchange config so
                            # subsequent iterations don't re-evaluate the full mapping
                            try:
                                cfg['mapping'] = reduced
                                cfg['symbols'] = set(reduced.keys())
                                self._price_exchange_config[exchange] = cfg
                            except Exception:
                                pass
                            # Log the trimming only when the allowed set changed
                            prev = self._price_subscribe_trim_snapshot.get(exchange)
                            curr_snapshot = tuple(allowed_list)
                            if prev != curr_snapshot:
                                _human_log(SERVICE, f"[ws] Exchange {exchange} has {len(unique_users)} users but limit is {user_limit}; subscribing only for {len(allowed_list)} users and falling back to REST for others", level='INFO')
                                try:
                                    _human_log(SERVICE, f"[ws] Allowed users for {exchange}: {', '.join(allowed_list)}", level='INFO')
                                    _human_log(SERVICE, f"[ws] Blocked users for {exchange}: {', '.join(blocked_list)}", level='INFO')
                                except Exception:
                                    pass
                                self._price_subscribe_trim_snapshot[exchange] = curr_snapshot
                            mapping = reduced
                    if not symbols:
                        await asyncio.sleep(1)
                        continue
                    supports_batch = False
                    try:
                        if hasattr(ex, 'has'):
                            has = ex.has
                            if isinstance(has, dict):
                                supports_batch = has.get('watchTickers', False)
                            else:
                                supports_batch = getattr(has, 'watchTickers', False)
                    except Exception:
                        supports_batch = False
                    now_ts = int(datetime.now().timestamp())
                    if now_ts - last_heartbeat_ts >= 120:
                        tick_count = self._price_ticks_count.get(exchange, 0)
                        _human_log(SERVICE, f"[ws] Price heartbeat for exchange {exchange}: {len(symbols)} symbol(s), mode={'batch' if supports_batch else 'per-symbol'}, ticks_since_last={tick_count}", level='INFO')
                        self._price_ticks_count[exchange] = 0
                        last_heartbeat_ts = now_ts
                    if not started_logged:
                        if supports_batch and exchange == 'binance' and hasattr(ex, 'watch_bids_asks'):
                            mode = 'batch watch_bids_asks'
                        else:
                            mode = 'batch watch_tickers' if supports_batch else 'per-symbol watch_ticker'
                        _human_log(SERVICE, f"[ws] Price stream active for exchange {exchange}: {len(symbols)} symbol(s), mode={mode}", level='INFO')
                        started_logged = True

                    if supports_batch:
                        # ccxt.pro watch_tickers() is both subscribe and receive; it returns
                        # only after a matching ticker arrives. Keep a stable chunked receive
                        # loop instead of treating a timeout as a failed subscribe ack.
                        requested_symbols = sorted(set(symbols))
                        per_ex_chunk = getattr(self, '_price_subscribe_chunk_size_by_exchange', None)
                        if per_ex_chunk and exchange in per_ex_chunk:
                            chunk_size = per_ex_chunk[exchange]
                        else:
                            chunk_size = getattr(self, '_price_subscribe_chunk_size', 20)
                        try:
                            chunk_size = max(1, int(chunk_size))
                        except Exception:
                            chunk_size = 20
                        chunks = [requested_symbols[i:i+chunk_size] for i in range(0, len(requested_symbols), chunk_size)]
                        if not chunks:
                            await asyncio.sleep(1)
                            continue
                        if batch_chunk_index >= len(chunks):
                            batch_chunk_index = 0
                        chunk_index = batch_chunk_index
                        chunk = chunks[chunk_index]
                        batch_chunk_index = (batch_chunk_index + 1) % len(chunks)
                        chunk_start = chunk_index * chunk_size
                        chunk_end = chunk_start + len(chunk)
                        use_bids_asks = exchange == 'binance' and hasattr(ex, 'watch_bids_asks')
                        watch_name = 'watch_bids_asks' if use_bids_asks else 'watch_tickers'
                        try:
                            timeout_val = getattr(self, '_price_watch_timeout', None)
                            if timeout_val:
                                if use_bids_asks:
                                    tickers = await asyncio.wait_for(ex.watch_bids_asks(chunk), timeout=timeout_val)
                                else:
                                    tickers = await asyncio.wait_for(ex.watch_tickers(chunk), timeout=timeout_val)
                            else:
                                if use_bids_asks:
                                    tickers = await ex.watch_bids_asks(chunk)
                                else:
                                    tickers = await ex.watch_tickers(chunk)
                        except asyncio.TimeoutError:
                            _human_log(SERVICE, f"[ws] {watch_name} TIMEOUT for exchange {exchange} (chunk {chunk_start}-{chunk_end} of {len(requested_symbols)}); backing off", level='WARNING')
                            subscribe_backoff = min(subscribe_backoff + 1, 6)
                            if subscribe_backoff >= 3:
                                try:
                                    await Exchange.close_shared_ws_client(exchange)
                                    ex = await Exchange.get_shared_ws_client(exchange)
                                except Exception:
                                    ex = None
                                if not ex:
                                    _human_log(SERVICE, f"[ws] ccxtpro unavailable (price) after timeout reconnect for exchange {exchange}", level='WARNING')
                                    return
                                await asyncio.sleep(30)
                            else:
                                await asyncio.sleep(min(5 * subscribe_backoff, 30))
                            continue
                        except Exception as e:
                            raw = str(e)
                            lower = raw.lower()
                            # If this was a benign/normal close (e.g. code 1000) attempt lightweight reconnect
                            if self._is_normal_ws_close(raw):
                                _human_log(SERVICE, f"[ws] {watch_name} normal websocket close for exchange {exchange}: {e}; attempting reconnect", level='WARNING')
                                ex = await Exchange.get_shared_ws_client(exchange)
                                if not ex:
                                    _human_log(SERVICE, f"[ws] ccxtpro unavailable (price) after normal close reconnect for exchange {exchange}", level='WARNING')
                                    return
                                await asyncio.sleep(1)
                                continue
                            # If the exchange enforces a hard subscribe limit, close client and backoff
                            if 'cannot track more than' in lower or 'cannot track more than' in raw:
                                try:
                                    _human_log(SERVICE, f"[ws] {watch_name} subscribe REJECTED by exchange {exchange}: {e}; users={len(unique_users_all)}; closing shared client and entering backoff", level='ERROR')
                                except Exception:
                                    pass
                                try:
                                    await Exchange.close_shared_ws_client(exchange)
                                except Exception:
                                    pass
                                try:
                                    self._set_exchange_backoff(exchange, reason='subscribe_limit')
                                except Exception:
                                    pass
                                await asyncio.sleep(30 + random.uniform(0, 5))
                                continue
                            # Treat ccxt RequestTimeout / connection timeouts as transient here too
                            if 'timeout' in lower or 'requesttimeout' in lower or 'connection timeout' in lower:
                                _human_log(SERVICE, f"[ws] {watch_name} REQUESTTIMEOUT for exchange {exchange} (chunk {chunk_start}-{chunk_end} of {len(requested_symbols)}): {e}; backing off", level='WARNING')
                                subscribe_backoff = min(subscribe_backoff + 1, 6)
                                if subscribe_backoff >= 3:
                                    try:
                                        await Exchange.close_shared_ws_client(exchange)
                                        ex = await Exchange.get_shared_ws_client(exchange)
                                    except Exception:
                                        ex = None
                                    if not ex:
                                        _human_log(SERVICE, f"[ws] ccxtpro unavailable (price) after reconnect for exchange {exchange}", level='WARNING')
                                        return
                                    await asyncio.sleep(30)
                                else:
                                    await asyncio.sleep(min(5 * subscribe_backoff, 30))
                                continue
                            # Some exchange implementations (e.g. bybit) raise an
                            # 'already subscribed' error when a topic is re-subscribed.
                            # Treat this as non-fatal.
                            if 'already subscribed' in lower:
                                _human_log(SERVICE, f"[ws] {watch_name}: already subscribed for exchange {exchange}: {e}; ignoring and continuing", level='DEBUG')
                                await asyncio.sleep(1)
                                continue
                            _human_log(SERVICE, f"[ws] {watch_name} ERROR for exchange {exchange} (chunk {chunk_start}-{chunk_end} of {len(requested_symbols)}): {e}", level='ERROR')
                            subscribe_backoff = min(subscribe_backoff + 1, 6)
                            if subscribe_backoff >= 3:
                                try:
                                    await Exchange.close_shared_ws_client(exchange)
                                    ex = await Exchange.get_shared_ws_client(exchange)
                                except Exception:
                                    ex = None
                                if not ex:
                                    _human_log(SERVICE, f"[ws] ccxtpro unavailable (price) after error reconnect for exchange {exchange}", level='WARNING')
                                    return
                                await asyncio.sleep(30)
                            else:
                                await asyncio.sleep(min(5 * subscribe_backoff, 30))
                            continue
                        subscribe_backoff = 0
                        if not isinstance(tickers, dict):
                            continue
                        self._price_ticks_count[exchange] = self._price_ticks_count.get(exchange, 0) + len(tickers)
                        ts_now = int(datetime.now().timestamp() * 1000)
                        for ccxt_symbol, ticker in tickers.items():
                            if not isinstance(ticker, dict):
                                continue
                            last = ticker.get('last')
                            if last is None:
                                bid = ticker.get('bid')
                                ask = ticker.get('ask')
                                try:
                                    if bid is not None and ask is not None:
                                        last = (float(bid) + float(ask)) / 2.0
                                    elif bid is not None:
                                        last = float(bid)
                                    elif ask is not None:
                                        last = float(ask)
                                except Exception:
                                    last = None
                            ts = ticker.get('timestamp') or ts_now
                            if last is None:
                                continue
                            for user_name, internal_symbol in mapping.get(ccxt_symbol, []):
                                try:
                                    user = self.users.find_user(user_name)
                                    if user:
                                        key = (user.name, internal_symbol)
                                        now_sec = datetime.now().timestamp()
                                        if now_sec - last_price_write_ts.get(key, 0.0) >= throttle_interval_sec:
                                            last_price_write_ts[key] = now_sec
                                            await self.buffer_price(user, internal_symbol, ts, last)
                                except Exception as e:
                                    _human_log(SERVICE, f"[ws] upsert_price failed {user_name} {internal_symbol}: {e}", level='WARNING', user=user_name)
                    else:
                        # Fallback: iterate symbols and watch individually (still single task)
                        ts_now = int(datetime.now().timestamp() * 1000)
                        for ccxt_symbol in symbols:
                            try:
                                timeout_val = getattr(self, '_price_watch_timeout', None)
                                if timeout_val:
                                    try:
                                        ticker = await asyncio.wait_for(ex.watch_ticker(ccxt_symbol), timeout=timeout_val)
                                    except asyncio.TimeoutError:
                                        _human_log(SERVICE, f"[ws] watch_ticker TIMEOUT exchange {exchange} {ccxt_symbol}; reconnecting price client", level='WARNING')
                                        ex = await Exchange.get_shared_ws_client(exchange)
                                        if not ex:
                                            _human_log(SERVICE, f"[ws] ccxtpro unavailable (price) after reconnect for exchange {exchange}", level='WARNING')
                                            raise RuntimeError("price client unavailable after watch_ticker timeout")
                                        continue
                                else:
                                    try:
                                        ticker = await ex.watch_ticker(ccxt_symbol)
                                    except Exception as e:
                                        raw = str(e)
                                        lower = raw.lower()
                                        if 'timeout' in lower or 'requesttimeout' in lower or 'connection timeout' in lower:
                                            _human_log(SERVICE, f"[ws] watch_ticker REQUESTTIMEOUT exchange {exchange} {ccxt_symbol}: {e}; reconnecting price client (transient)", level='WARNING')
                                            ex = await Exchange.get_shared_ws_client(exchange)
                                            if not ex:
                                                _human_log(SERVICE, f"[ws] ccxtpro unavailable (price) after reconnect for exchange {exchange}", level='WARNING')
                                                raise RuntimeError("price client unavailable after watch_ticker error")
                                            await asyncio.sleep(1)
                                            continue
                                        if self._is_normal_ws_close(raw):
                                            _human_log(SERVICE, f"[ws] watch_ticker normal websocket close exchange {exchange} {ccxt_symbol}: {e}; attempting reconnect", level='WARNING')
                                        else:
                                            _human_log(SERVICE, f"[ws] watch_ticker ERROR exchange {exchange} {ccxt_symbol}: {e}; reconnecting price client", level='ERROR')
                                        ex = await Exchange.get_shared_ws_client(exchange)
                                        if not ex:
                                            _human_log(SERVICE, f"[ws] ccxtpro unavailable (price) after reconnect for exchange {exchange}", level='WARNING')
                                            raise RuntimeError("price client unavailable after watch_ticker error")
                                        await asyncio.sleep(1)
                                        continue

                                last = ticker.get('last')
                                ts = ticker.get('timestamp') or ts_now
                                if last is None:
                                    continue
                                for user_name, internal_symbol in mapping.get(ccxt_symbol, []):
                                    try:
                                        user = self.users.find_user(user_name)
                                        if user:
                                            key = (user.name, internal_symbol)
                                            now_sec = datetime.now().timestamp()
                                            if now_sec - last_price_write_ts.get(key, 0.0) >= throttle_interval_sec:
                                                last_price_write_ts[key] = now_sec
                                                await self.buffer_price(user, internal_symbol, ts, last)
                                                # _human_log(SERVICE, f"[ws] upsert_price wrote {user.name} {internal_symbol} price={last} ts={ts}")
                                    except Exception as e:
                                        _human_log(SERVICE, f"[ws] upsert_price failed {user_name} {internal_symbol}: {e}", level='WARNING', user=user_name)
                            except Exception as e:
                                _human_log(SERVICE, f"[ws] watch_ticker error exchange {exchange} {ccxt_symbol}: {e}", level='ERROR')
                                await asyncio.sleep(0.5)
            except Exception as e:
                raw = str(e)
                # treat normal closes as less severe and attempt graceful reconnect
                if self._is_normal_ws_close(raw):
                    _human_log(SERVICE, f"[ws] price loop normal websocket close exchange {exchange}: {e}; restarting price watcher after short pause", level='WARNING')
                    await asyncio.sleep(2)
                    continue
                _human_log(SERVICE, f"[ws] price loop error exchange {exchange}: {e}; restarting price watcher", level='ERROR')
            finally:
                # Do not close the websocket client here. Closing a shared
                # client can abort other watchers that rely on the same
                # underlying connection. Leave cleanup to a centralized
                # manager (Exchange) or process shutdown logic.
                try:
                        _human_log(SERVICE, f"Leaving price ws client open for exchange {exchange}", level='DEBUG')
                except Exception:
                    pass
            # Small delay before recreating client to avoid tight restart loops
            await asyncio.sleep(5)

    async def _ensure_exchange_price_watcher(self, exchange: str, mapping: dict):
        # mapping: { ccxt_symbol: [(user_name, internal_symbol), ...] }
        symbols = set(mapping.keys())
        # If no symbols for this exchange, stop existing watcher if any
        if not symbols:
            task = self._price_exchange_tasks.pop(exchange, None)
            if task and not task.done():
                try:
                    task.cancel()
                except Exception:
                    pass
            _human_log(SERVICE, f"[ws] Stopped price watcher for exchange {exchange}: no symbols for fetch_users", level='INFO')
            self._price_exchange_config.pop(exchange, None)
            return
        cfg = self._price_exchange_config.get(exchange)
        if not cfg:
            self._price_exchange_config[exchange] = {'mapping': mapping, 'symbols': symbols}
            _human_log(SERVICE, f"[ws] Preparing price watcher for exchange {exchange}: {len(symbols)} symbol(s)", level='INFO')
        else:
            # Update mapping and symbols; log changes if any
            old_symbols = cfg.get('symbols', set())
            if old_symbols != symbols:
                added = symbols - old_symbols
                removed = old_symbols - symbols
                _human_log(SERVICE, f"[ws] Updated symbols for exchange {exchange}: {len(symbols)} now; +{len(added)} / -{len(removed)}", level='INFO')
            cfg['mapping'] = mapping
            cfg['symbols'] = symbols
        task = self._price_exchange_tasks.get(exchange)
        if not task or task.done():
            task = asyncio.create_task(self._price_exchange_ws_loop(exchange))
            self._price_exchange_tasks[exchange] = task

    async def _build_price_mapping_for_exchange(self, exchange: str, users: list):
        """Build and apply price mapping for a single exchange in the background.

        This runs in its own task so that expensive DB work (fetch_positions
        per user) does not block the main update_db_async loop.
        """
        try:
            now_ts = datetime.now().timestamp()
            # Throttle how often we actually rebuild the mapping per exchange.
            # When many background tasks are active, this prevents continuous fetch_positions load and lets the
            # price websocket loop run freely.
            last = self._last_mapping_log_ts_by_exchange.get(exchange, 0.0)
            if now_ts - last < self._mapping_rebuild_min_interval:
                return
            self._last_mapping_log_ts_by_exchange[exchange] = now_ts
            _human_log(SERVICE, f"[async] Building price mapping for exchange {exchange} with {len(users)} user(s)", level='INFO')
            mapping = {}
            for user in users:
                try:
                    positions = await asyncio.to_thread(self.db.fetch_positions, user)
                except Exception as e:
                    _human_log(SERVICE, f"[async] fetch_positions failed for {user.name} ({exchange}): {e}", level='ERROR', user=user)
                    continue
                for pos in positions:
                    internal_symbol = pos[1]
                    ccxt_symbol = self._to_ccxt_symbol(internal_symbol)
                    mapping.setdefault(ccxt_symbol, []).append((user.name, internal_symbol))
            # Always log the final symbol count so we know whether the
            # mapping contains anything for this exchange.
            _human_log(SERVICE, f"[async] Built price mapping for exchange {exchange}: {len(mapping)} symbol(s)", level='INFO')
            await self._ensure_exchange_price_watcher(exchange, mapping)
        except Exception as e:
            _human_log(SERVICE, f"[async] _build_price_mapping_for_exchange error {exchange}: {e}", level='ERROR')

    async def update_db_async(self):
        # Load users first so filtering in load_fetch_users is correct
        self.users.load()

        # If poll intervals changed via settings, restart shared pollers so
        # new intervals take effect without restarting PBData.
        try:
            await self._restart_pollers_for_interval_change()
        except Exception:
            pass
        now_ts = datetime.now().timestamp()
        # Only log active user queues when the set changes or periodically.
        current_users_set = set(self.fetch_users)
        if not current_users_set:
            self._last_fetch_users_snapshot = current_users_set
        elif current_users_set != self._last_fetch_users_snapshot or (now_ts - self._last_queue_log_ts) >= self._queue_log_every_secs:
            _human_log(SERVICE, f"[async] Will process users: {self.fetch_users}", level='INFO')
            self._last_fetch_users_snapshot = current_users_set
            self._last_queue_log_ts = now_ts
            try:
                # Print a summary of which users use websockets vs shared REST
                self.print_fetch_method_summary()
            except Exception:
                pass

        # Group users by exchange
        users_by_exchange = defaultdict(list)
        for user in self.users:
            if user.name in self.fetch_users:
                users_by_exchange[user.exchange].append(user)

        for exchange, users in users_by_exchange.items():
            # Log only when count changes for this exchange or periodically
            count = len(users)
            prev = self._last_exchange_queue_counts.get(exchange)
            if prev != count or (now_ts - self._last_queue_log_ts) >= self._queue_log_every_secs:
                _human_log(SERVICE, f"[async] Queueing {count} user(s) for exchange: {exchange}", level='INFO')
                self._last_exchange_queue_counts[exchange] = count

        # Start shared serial pollers only after a grace period so that
        # websocket startup and initial subscriptions don't coincide with
        # heavy REST history/position/order/balance traffic.
        now_ts = datetime.now().timestamp()
        if now_ts >= self._pollers_enabled_after_ts:
            try:
                # Per-exchange combined pollers: one task per exchange so that slow or
                # rate-limited exchanges (e.g. hyperliquid) don't block fast ones (e.g. binance).
                if not hasattr(self, "_shared_combined_tasks_by_exchange"):
                    self._shared_combined_tasks_by_exchange = {}
                # Determine the set of exchanges currently in fetch_users.
                _comb_exchanges = set()
                for _uname in self.fetch_users:
                    _u = self.users.find_user(_uname)
                    if _u and getattr(_u, 'exchange', None):
                        _comb_exchanges.add(_u.exchange)
                for _exch in _comb_exchanges:
                    _t = self._shared_combined_tasks_by_exchange.get(_exch)
                    if _t is None or _t.done():
                        self._shared_combined_tasks_by_exchange[_exch] = asyncio.create_task(
                            self._shared_combined_poll_serial(
                                self._shared_combined_interval_seconds,
                                per_exchange=False,
                                exchange_filter=_exch,
                            )
                        )
                # Legacy single-task attribute: keep for backwards compat (e.g. interval-change restart).
                if not hasattr(self, "_shared_combined_task") or self._shared_combined_task is None:
                    self._shared_combined_task = asyncio.create_task(asyncio.sleep(0))
                # Per-exchange history pollers: one task per exchange so that slow
                # exchanges (e.g. hyperliquid) don't block fast ones (e.g. binance).
                if not hasattr(self, "_shared_history_tasks_by_exchange"):
                    self._shared_history_tasks_by_exchange = {}
                # Determine the set of exchanges currently in fetch_users.
                _hist_exchanges = set()
                for _uname in self.fetch_users:
                    _u = self.users.find_user(_uname)
                    if _u and getattr(_u, 'exchange', None):
                        _hist_exchanges.add(_u.exchange)
                for _exch in _hist_exchanges:
                    _t = self._shared_history_tasks_by_exchange.get(_exch)
                    if _t is None or _t.done():
                        self._shared_history_tasks_by_exchange[_exch] = asyncio.create_task(
                            self._shared_poll_serial(
                                'history',
                                self._shared_history_interval_seconds,
                                per_exchange=False,
                                exchange_filter=_exch,
                            )
                        )
                # Legacy single-task attribute: keep for backwards compat (e.g. interval-change restart).
                # Always set to a dummy done sentinel so the old restart path doesn't spin up a second
                # all-exchanges task.
                if not hasattr(self, "_shared_history_task") or self._shared_history_task is None:
                    self._shared_history_task = asyncio.create_task(asyncio.sleep(0))
                if not hasattr(self, "_shared_executions_task") or self._shared_executions_task is None or self._shared_executions_task.done():
                    # Delay first executions run a bit to avoid a big startup burst.
                    # First run: ~60s ± 15s. Subsequent runs: every 30 minutes.
                    self._shared_executions_task = asyncio.create_task(
                        self._shared_poll_serial(
                            'executions',
                            self._shared_executions_interval_seconds,
                            per_exchange=True,
                            start_immediately=True,
                            start_delay_seconds=60,
                            initial_jitter_seconds=15,
                        )
                    )
                if not hasattr(self, "_latest_1m_task") or self._latest_1m_task is None or self._latest_1m_task.done():
                    self._latest_1m_task = asyncio.create_task(self._latest_1m_loop())
                if not hasattr(self, "_binance_latest_1m_task") or self._binance_latest_1m_task is None or self._binance_latest_1m_task.done():
                    self._binance_latest_1m_task = asyncio.create_task(self._binance_latest_1m_loop())
                if not hasattr(self, "_bybit_latest_1m_task") or self._bybit_latest_1m_task is None or self._bybit_latest_1m_task.done():
                    self._bybit_latest_1m_task = asyncio.create_task(self._bybit_latest_1m_loop())
                if not hasattr(self, "_okx_latest_1m_task") or self._okx_latest_1m_task is None or self._okx_latest_1m_task.done():
                    self._okx_latest_1m_task = asyncio.create_task(self._okx_latest_1m_loop())
                if not hasattr(self, "_bitget_latest_1m_task") or self._bitget_latest_1m_task is None or self._bitget_latest_1m_task.done():
                    self._bitget_latest_1m_task = asyncio.create_task(self._bitget_latest_1m_loop())
            except Exception as e:
                _human_log(SERVICE, f"Error starting shared pollers: {e}", level='DEBUG')
        else:
            try:
                enable_after_ts = int(self._pollers_enabled_after_ts)
                if self._last_pollers_delay_log_after_ts != enable_after_ts:
                    remaining = max(0, int(self._pollers_enabled_after_ts - now_ts))
                    _human_log(SERVICE, f"[poll] Shared pollers delayed: starting in {remaining}s (now={int(now_ts)} enable_after={enable_after_ts})", level='DEBUG')
                    self._last_pollers_delay_log_after_ts = enable_after_ts
            except Exception:
                pass

        # Ensure one price watcher per exchange with combined symbols across its users.
        # Run mapping building in background tasks so update_db_async returns quickly.
        for exchange, users in users_by_exchange.items():
                asyncio.create_task(self._build_price_mapping_for_exchange(exchange, users))

    def print_fetch_method_summary(self):
        """Log a summary which users use websocket watchers vs shared history/REST.

        For each configured fetch user, indicate whether balances/positions/orders
        are being updated via a running websocket watcher (ws) or via the
        shared REST poller (rest). History is always 'rest' (shared poller).
        """
        try:
            # Ensure user list is fresh
            try:
                self.users.load()
            except Exception:
                pass
            balances_ws = []
            balances_rest = []
            positions_ws = []
            positions_rest = []
            orders_ws = []
            orders_rest = []
            all_users = []
            for u in self.users:
                if u.name not in self.fetch_users:
                    continue
                all_users.append(u.name)
                balances_rest.append(u.name)
                positions_rest.append(u.name)
                orders_rest.append(u.name)

            # Include last-fetch (minutes ago) per user/kind where available
            now_ts = datetime.now().timestamp()
            def last_minutes(user_name, kind):
                try:
                    ts = self._last_fetch_ts.get((user_name, kind))
                    if not ts:
                        return '(never)'
                    mins = int((now_ts - ts) // 60)
                    if mins <= 0:
                        return '0m'
                    return f'{mins}m'
                except Exception:
                    return '(unknown)'

            # Build a single multi-line, human-friendly summary block
            def join_csv(lst):
                return ', '.join(lst) if lst else '(none)'

            summary_lines = []
            summary_lines.append("[summary] Fetch method summary:")
            summary_lines.append(f"[summary] Balances: ws={len(balances_ws)} rest={len(balances_rest)}")
            summary_lines.append(f"[summary]   ws: {join_csv(balances_ws)}")
            # append last-fetch per user for balances
            summary_lines.append(f"[summary]   last_fetch_balances: " + ", ".join([f"{u}={last_minutes(u,'balances')}" for u in all_users]))
            summary_lines.append(f"[summary]   rest: {join_csv(balances_rest)}")
            summary_lines.append(f"[summary] Positions: ws={len(positions_ws)} rest={len(positions_rest)}")
            summary_lines.append(f"[summary]   ws: {join_csv(positions_ws)}")
            summary_lines.append(f"[summary]   last_fetch_positions: " + ", ".join([f"{u}={last_minutes(u,'positions')}" for u in all_users]))
            summary_lines.append(f"[summary]   rest: {join_csv(positions_rest)}")
            summary_lines.append(f"[summary] Orders: ws={len(orders_ws)} rest={len(orders_rest)}")
            summary_lines.append(f"[summary]   ws: {join_csv(orders_ws)}")
            summary_lines.append(f"[summary]   last_fetch_orders: " + ", ".join([f"{u}={last_minutes(u,'orders')}" for u in all_users]))
            summary_lines.append(f"[summary]   rest: {join_csv(orders_rest)}")
            summary_lines.append(f"[summary] History last_fetch: " + ", ".join([f"{u}={last_minutes(u,'history')}" for u in all_users]))
            summary_lines.append(f"[summary] History (rest): {join_csv(all_users)}")
            try:
                # Also publish machine-readable summary for GUI/monitoring.
                try:
                    # Build machine-readable summary including last-fetch timestamps
                    lf = {}
                    # Execution-level polling is only meaningful for a subset of exchanges.
                    # Keep in sync with Database.update_executions() support.
                    try:
                        exec_users = [
                            u.name
                            for u in self.users
                            if u.name in self.fetch_users
                            and u.name in (self.trades_users or [])
                            and getattr(u, 'exchange', None) in ('hyperliquid', 'binance', 'bitget', 'bybit', 'kucoin', 'okx', 'gateio', 'bitunix', 'weex')
                        ]
                    except Exception:
                        exec_users = []
                    try:
                        for u in all_users:
                            # Prefer the unified _last_fetch_ts mapping, but history
                            # timestamps may also be tracked in _history_rest_last
                            # under keys (user, exchange). Use a fallback to fill
                            # history if the primary mapping is missing.
                            hist_ts = self._last_fetch_ts.get((u, 'history'))
                            if not hist_ts:
                                # search _history_rest_last for any matching user
                                try:
                                    found = None
                                    for (uname, exch), ts in list(self._history_rest_last.items()):
                                        if uname == u and ts:
                                            if not found or (ts and ts > found):
                                                found = ts
                                    if found:
                                        hist_ts = found
                                except Exception:
                                    pass
                            lf[u] = {
                                'balances': self._last_fetch_ts.get((u, 'balances')),
                                'positions': self._last_fetch_ts.get((u, 'positions')),
                                'orders': self._last_fetch_ts.get((u, 'orders')),
                                'history': hist_ts,
                                'executions': self._last_fetch_ts.get((u, 'executions')),
                            }
                    except Exception:
                        pass
                    # Build price watcher info per exchange
                    prices_info = {}
                    for exch_name, task in list(self._price_exchange_tasks.items()):
                        cfg = self._price_exchange_config.get(exch_name, {})
                        sym_count = len(cfg.get('symbols', set()))
                        active = bool(task and not task.done())
                        user_syms: list = []
                        try:
                            mapping = cfg.get('mapping', {})
                            seen_syms: set = set()
                            for pairs in mapping.values():
                                for _uname, internal_sym in pairs:
                                    if internal_sym not in seen_syms:
                                        seen_syms.add(internal_sym)
                                        user_syms.append(internal_sym)
                            user_syms.sort()
                        except Exception:
                            user_syms = []
                        prices_info[exch_name] = {'symbols': sym_count, 'active': active, 'symbol_list': user_syms}
                    summary_obj = {
                        'timestamp': datetime.now().isoformat(sep=' ', timespec='seconds'),
                        'balances': {'ws': balances_ws, 'rest': balances_rest},
                        'positions': {'ws': positions_ws, 'rest': positions_rest},
                        'orders': {'ws': orders_ws, 'rest': orders_rest},
                        'prices': prices_info,
                        'history': all_users,
                        'executions': exec_users,
                        'last_fetch_ts': lf,
                    }
                    self._publish_fetch_summary(summary_obj)
                except Exception:
                    pass
                # Note: remove multi-line human-readable summary log to avoid
                # making a single log entry out of many lines (which breaks
                # leading-tag parsing). The API memory cache remains the
                # canonical machine-readable summary.
            except Exception:
                # If publishing fails, fall back to logging a minimal error.
                try:
                    _human_log(SERVICE, f"[summary] Failed to publish fetch summary", level='WARNING')
                except Exception:
                    pass
        except Exception as e:
            try:
                _human_log(SERVICE, f"[summary] Failed to build fetch method summary: {e}", level='WARNING')
            except Exception:
                pass

    def _build_poller_metrics(self):
        """Build the poller metrics payload for the GUI metrics panel.

        Collects per-exchange counters from _poller_metrics dict, backoff states,
        semaphore stats, and market-data status. Safe to call from _metrics_loop.
        """
        try:
            now = datetime.now().timestamp()
            # Per-exchange poller counters
            exchanges = {}
            for exch, m in dict(self._poller_metrics).items():
                exchanges[exch] = dict(m)
                # Inject current backoff status
                bo_until = self._exchange_backoff_until.get(exch, 0)
                hbo_until = self._exchange_history_backoff_until.get(exch, 0)
                exchanges[exch]['backoff_remaining_s'] = max(0, int(bo_until - now)) if bo_until > now else 0
                exchanges[exch]['history_backoff_remaining_s'] = max(0, int(hbo_until - now)) if hbo_until > now else 0

            # REST semaphore stats
            semaphores = {}
            for exch, sem in dict(self._rest_semaphores).items():
                limit = self._rest_semaphore_limits_by_exchange.get(exch, self._default_rest_semaphore_limit)
                try:
                    available = sem._value  # asyncio.Semaphore internal counter
                except Exception:
                    available = -1
                semaphores[exch] = {
                    'slots': limit,
                    'available': available,
                    'in_use': max(0, limit - available) if available >= 0 else 0,
                }

            # Market data status summary from this process' memory snapshot.
            market_data = {}
            try:
                md = dict(self._market_data_status or {})
                for key in ('latest_1m', 'binance_latest_1m', 'bybit_latest_1m'):
                    if key in md:
                        entry = md[key]
                        market_data[key] = {
                            'exchange': entry.get('exchange', ''),
                            'running': entry.get('running', False),
                            'coins_done': entry.get('coins_done', 0),
                            'coins_total': entry.get('coins_total', 0),
                            'last_run_ts': entry.get('last_run_ts', 0),
                            'current_coin': entry.get('current_coin'),
                        }
            except Exception:
                pass

            # Rate-limit budgets
            budgets = {}
            for exch_name, budget in self._rate_budgets.items():
                try:
                    budgets[exch_name] = budget.peek()
                except Exception:
                    pass

            obj = {
                'timestamp': datetime.now().isoformat(sep=' ', timespec='seconds'),
                'exchanges': exchanges,
                'semaphores': semaphores,
                'market_data': market_data,
                'budgets': budgets,
            }
            return obj
        except Exception:
            return {}

    def _publish_fetch_summary(self, payload: dict):
        """Publish a fetch summary snapshot to the API server memory cache."""
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(_notify_api_fetch_summary(payload or {}))
        except RuntimeError:
            try:
                asyncio.run(_notify_api_fetch_summary(payload or {}))
            except Exception:
                pass
        except Exception:
            pass

    def _write_fetch_summary(self):
        """Publish machine-readable fetch summary from current in-memory state.

        Safe to call from websocket/poller loops; exceptions are swallowed.
        """
        try:
            try:
                self.users.load()
            except Exception:
                pass
            balances_ws = []
            balances_rest = []
            positions_ws = []
            positions_rest = []
            orders_ws = []
            orders_rest = []
            all_users = []
            for u in self.users:
                if u.name not in self.fetch_users:
                    continue
                all_users.append(u.name)
                balances_rest.append(u.name)
                positions_rest.append(u.name)
                orders_rest.append(u.name)

            # Executions polling is only meaningful for a subset of exchanges.
            # Keep in sync with Database.update_executions() support.
            try:
                exec_users = [
                    u.name
                    for u in self.users
                    if u.name in self.fetch_users
                    and u.name in (self.trades_users or [])
                    and getattr(u, 'exchange', None) in ('hyperliquid', 'binance', 'bitget', 'bybit', 'kucoin', 'okx', 'gateio', 'bitunix', 'weex')
                ]
            except Exception:
                exec_users = []

            # Compose last-fetch mapping with history fallback to _history_rest_last
            lf = {}
            for u in all_users:
                hist_ts = self._last_fetch_ts.get((u, 'history'))
                if not hist_ts:
                    try:
                        found = None
                        for (uname, exch), ts in list(self._history_rest_last.items()):
                            if uname == u and ts:
                                if not found or (ts and ts > found):
                                    found = ts
                        if found:
                            hist_ts = found
                    except Exception:
                        pass
                lf[u] = {
                    'balances': self._last_fetch_ts.get((u, 'balances')),
                    'positions': self._last_fetch_ts.get((u, 'positions')),
                    'orders': self._last_fetch_ts.get((u, 'orders')),
                    'history': hist_ts,
                    'executions': self._last_fetch_ts.get((u, 'executions')),
                }

            # Build price watcher info per exchange
            prices_info = {}
            for exch_name, task in list(self._price_exchange_tasks.items()):
                cfg = self._price_exchange_config.get(exch_name, {})
                sym_count = len(cfg.get('symbols', set()))
                active = bool(task and not task.done())
                # Collect unique user-facing (internal) symbols from the mapping
                user_syms: list = []
                try:
                    mapping = cfg.get('mapping', {})
                    seen_syms: set = set()
                    for pairs in mapping.values():
                        for _uname, internal_sym in pairs:
                            if internal_sym not in seen_syms:
                                seen_syms.add(internal_sym)
                                user_syms.append(internal_sym)
                    user_syms.sort()
                except Exception:
                    user_syms = []
                prices_info[exch_name] = {'symbols': sym_count, 'active': active, 'symbol_list': user_syms}
            summary_obj = {
                'timestamp': datetime.now().isoformat(sep=' ', timespec='seconds'),
                'balances': {'ws': balances_ws, 'rest': balances_rest},
                'positions': {'ws': positions_ws, 'rest': positions_rest},
                'orders': {'ws': orders_ws, 'rest': orders_rest},
                'prices': prices_info,
                'history': all_users,
                'executions': exec_users,
                'last_fetch_ts': lf,
            }
            self._publish_fetch_summary(summary_obj)
        except Exception:
            # never raise from this helper
            pass

def main():
    """Entry point kept synchronous; spins up an async loop internally."""
    from backend.credentials.credential_process_registry import ProcessCapabilityHeartbeat

    dest = Path(f'{PBGDIR}/data/logs')
    dest.mkdir(parents=True, exist_ok=True)
    pbdata = PBData()
    if pbdata.is_running():
        _human_log(SERVICE, 'Error: PBData already started', level='ERROR')
        sys.exit(1)
    _human_log(SERVICE, 'Start: PBData', level='INFO')
    pbdata.save_pid()
    capability = ProcessCapabilityHeartbeat(Path(PBGDIR), SERVICE)
    capability.__enter__()

    async def run_loop():
        await pbdata.start_config_reload()
        # Start metrics loop so periodic client/backoff metrics appear in logs
        try:
            if not hasattr(pbdata, '_metrics_task') or pbdata._metrics_task is None or pbdata._metrics_task.done():
                pbdata._metrics_task = asyncio.create_task(pbdata._metrics_loop())
        except Exception:
            pass

        # Start price writer background task if not already running
        try:
            if not hasattr(pbdata, '_price_writer_task') or pbdata._price_writer_task is None or getattr(pbdata, '_price_writer_task').done():
                pbdata._price_writer_task = asyncio.create_task(pbdata._price_writer_loop())
        except Exception:
            pass

        while True:
            try:
                try:
                    await pbdata.update_db_async()
                except Exception as e:
                    try:
                        tb = traceback.format_exc()
                        _human_log(SERVICE, f"[loop] update_db_async ERROR: {e}", level='ERROR', meta={'traceback': tb})
                    except Exception:
                        pass
                try:
                    await asyncio.wait_for(pbdata._config_schedule_changed.wait(), timeout=1)
                    pbdata._config_schedule_changed.clear()
                except asyncio.TimeoutError:
                    pass
            except Exception as e:
                try:
                    tb = traceback.format_exc()
                    _human_log(SERVICE, f"[loop] Unexpected error: {e}", level='ERROR', meta={'traceback': tb})
                except Exception:
                    pass

    async def _shutdown():
        try:
            try:
                _human_log(SERVICE, '[shutdown] Shutdown requested: closing ws clients', level='INFO')
            except Exception:
                pass
            await _bounded_shutdown_step(pbdata.stop_config_reload(), 3, "config reload stop")
            from backend.market.Exchange import Exchange
            await _bounded_shutdown_step(Exchange.close_all_ws_clients(), 5, "websocket close")
            # Disable further buffering and attempt a final flush before cancelling tasks
            try:
                try:
                    pbdata._price_buffer_enabled = False
                except Exception:
                    pass
                if hasattr(pbdata, '_price_writer_task') and pbdata._price_writer_task is not None:
                    # Ask PBData to flush buffer synchronously with a timeout
                    await _bounded_shutdown_step(pbdata._flush_price_buffer(), 5, "final price buffer flush")
                    # Cancel the writer task if it's still running and wait briefly
                    try:
                        if not pbdata._price_writer_task.done():
                            pbdata._price_writer_task.cancel()
                            await _bounded_shutdown_step(pbdata._price_writer_task, 2, "price writer stop")
                    except Exception:
                        pass
            except Exception:
                pass
            # Cancel remaining tasks (except current)
            try:
                cur = asyncio.current_task()
                for t in list(asyncio.all_tasks()):
                    if t is not cur:
                        try:
                            t.cancel()
                        except Exception:
                            pass
            except Exception:
                pass
            # Close any per-thread cached DB connections to release fds
            try:
                if hasattr(pbdata, 'db') and hasattr(pbdata.db, 'close_thread_connections'):
                    try:
                        pbdata.db.close_thread_connections()
                    except Exception:
                        pass
            except Exception:
                pass
        except Exception:
            pass
        msg = '[shutdown] Exiting'
        try:
            _human_log(SERVICE, msg, level='INFO')
        except Exception:
            pass
        capability.close()
        try:
            os._exit(0)
        except Exception:
            pass

    async def _runner_with_signals():
        try:
            loop = asyncio.get_running_loop()
            import signal as _signal
            for s in (_signal.SIGINT, _signal.SIGTERM):
                try:
                    loop.add_signal_handler(s, lambda sig=s: asyncio.create_task(_shutdown()))
                except Exception:
                    pass
        except Exception:
            pass
        await run_loop()

    try:
        try:
            asyncio.run(_runner_with_signals())
        except Exception:
            try:
                asyncio.run(run_loop())
            except Exception:
                pass
    finally:
        capability.close()

if __name__ == '__main__':
    main()
