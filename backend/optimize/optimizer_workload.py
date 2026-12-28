"""Conservative config-only estimates of full-candidate candle workload."""
from datetime import date
from functools import lru_cache
import json
import math
import os
from pathlib import Path
import re
import stat
from threading import RLock

from backend.core.logging_helpers import human_log as _log

SERVICE = "OptimizerWorkload"
_snapshot_cache_lock = RLock()
_MAX_SNAPSHOT_BYTES = 16 * 1024**2


def _snapshot_signature(value):
    """Bind a frozen metadata read to the exact file inspected by its caller."""
    return (value.st_mtime_ns, value.st_ctime_ns, value.st_size, value.st_dev, value.st_ino)


@lru_cache(maxsize=256)
def _estimate_snapshot_cached(path, signature, estimator=None, context=None):
    """Cache estimates by file identity, runtime owner and source revision."""
    if estimator is not None:
        return estimator(Path(path))
    # These are already prepared execution snapshots, not editable configs.
    # Read only metadata for the optional display estimate: normalizing through
    # a current bot helper can reject historical inputs and has no role here.
    descriptor = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0))
    with os.fdopen(descriptor, 'rb') as source:
        before = os.fstat(source.fileno())
        if not stat.S_ISREG(before.st_mode) or _snapshot_signature(before) != signature:
            return None
        raw = source.read(_MAX_SNAPSHOT_BYTES + 1)
        if len(raw) > _MAX_SNAPSHOT_BYTES or _snapshot_signature(os.fstat(source.fileno())) != signature:
            return None
    try:
        metadata = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        _log(SERVICE, 'Frozen optimizer workload metadata is invalid', level='WARNING',
             meta={'error_type': type(exc).__name__})
        return None
    if not isinstance(metadata, dict) or not re.fullmatch(r'v8\.\d+\.\d+', str(metadata.get('config_version', ''))):
        return None
    return estimate_coin_candles(metadata)


def _coins(value):
    """Accept explicit lists only; dynamic selections cannot be estimated."""
    if not isinstance(value, list) or any(not isinstance(x, str) or not x.strip() for x in value):
        raise ValueError("Explicit coins required")
    return {x.strip().upper() for x in value}


def estimate_coin_candles(config):
    """Sum inclusive scenario bars times distinct coin-exchange pairs.

    Counts one full candidate, without warm-up, data availability, holdouts
    or optimizer iteration/population multipliers.
    Return None when required inputs cannot be resolved conservatively.
    """
    try:
        if not isinstance(config, dict):
            return None
        bt, live = config.get('backtest'), config.get('live')
        if not isinstance(bt, dict) or not isinstance(live, dict):
            return None
        interval = bt.get('candle_interval_minutes', 1)
        if isinstance(interval, bool) or not isinstance(interval, (int, float)) or not math.isfinite(interval) or interval <= 0:
            return None
        approved = live.get('approved_coins')
        ignored = live.get('ignored_coins') or {}
        if not isinstance(approved, dict) or not isinstance(ignored, dict):
            return None
        base = set().union(*(_coins(approved.get(side, [])) - _coins(ignored.get(side, [])) for side in ('long', 'short')))
        base_exchanges = bt.get('exchanges')
        if not isinstance(base_exchanges, list) or not base_exchanges or any(
            not isinstance(exchange, str) or not exchange.strip() for exchange in base_exchanges
        ):
            return None
        base_exchanges = {exchange.strip().lower() for exchange in base_exchanges}
        scenarios = bt.get('scenarios') if bt.get('suite_enabled') else [{}]
        if not isinstance(scenarios, list) or not scenarios:
            return None
        total = 0
        for scenario in scenarios:
            if not isinstance(scenario, dict):
                return None
            overrides = scenario.get('overrides') or {}
            if not isinstance(overrides, dict) or any(str(key).split('.')[0] in ('live', 'backtest') for key in overrides):
                return None
            coins = base if scenario.get('coins') is None else _coins(scenario['coins'])
            coins = coins - _coins(scenario.get('ignored_coins') or [])
            if not coins:
                return None
            selected_exchanges = scenario.get('exchanges')
            if selected_exchanges is None:
                exchanges = base_exchanges
            elif isinstance(selected_exchanges, list) and selected_exchanges and all(
                isinstance(exchange, str) and exchange.strip() for exchange in selected_exchanges
            ):
                exchanges = {exchange.strip().lower() for exchange in selected_exchanges}
            else:
                return None
            start = date.fromisoformat(scenario.get('start_date') or bt['start_date'])
            end = date.fromisoformat(scenario.get('end_date') or bt['end_date'])
            days = (end - start).days + 1
            if days <= 0:
                return None
            total += math.ceil(days * 1440 / interval) * len(coins) * len(exchanges)
        return total
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def estimate_snapshot(path, root, *, estimator=None, context=None):
    """Read an existing contained config snapshot without changing runtime data."""
    path, root = Path(path), Path(root)
    try:
        if not path.exists():
            return None
        path.resolve().relative_to(root.resolve())
        stat = path.stat()
        if any(part.is_symlink() for part in (path, *path.parents)) or stat.st_size > _MAX_SNAPSHOT_BYTES:
            return None
        signature = _snapshot_signature(stat)
        context = context() if callable(context) else context
        with _snapshot_cache_lock:
            return _estimate_snapshot_cached(str(path.resolve()), signature, estimator, context)
    except (OSError, ValueError, TypeError, RuntimeError) as exc:
        _log(SERVICE, 'Cannot estimate optimizer snapshot: ' + type(exc).__name__, level='WARNING')
        return None
