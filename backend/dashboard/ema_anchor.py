"""Strategy Chart minute replay. Run this file in the matching Passivbot venv."""
import json
import math
import sys
from pathlib import Path

PB8 = ("ema_span_0", "ema_span_1", "offset", "offset_volatility_ema_span_1m",
       "offset_volatility_1m_weight", "offset_volatility_ema_span_1h",
       "offset_volatility_1h_weight", "offset_psize_weight")
PB9 = ("ema_span_0_minutes", "ema_span_1_minutes", "offset_base",
       "offset_log_range_ema_span_minutes", "offset_log_range_1m_slope",
       "offset_log_range_ema_span_1h_candles", "offset_log_range_1h_slope",
       "inventory_offset_exposure_coefficient")


TIMEFRAMES = {"1m": 1, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "2h": 120,
              "4h": 240, "6h": 360, "12h": 720, "1d": 1440, "1w": 10080}


def approximation_settings(params, strategy, side):
    """Expose EMA spans and an optional initial-entry reference, never position state."""
    spans = params.get("spans")
    if spans is None:
        spans = [params.get("ema_span_0", params.get("ema_span_0_minutes")),
                 params.get("ema_span_1", params.get("ema_span_1_minutes"))]
    if len(spans) < 2 or any(s is None or not math.isfinite(s) or s <= 0 for s in spans[:2]):
        return None
    result = dict(spans=list(spans[:2]), side=side)
    if strategy in ("trailing_grid_v7", "trailing_martingale") and params.get("gate") in ("initial", "all"):
        result["initial_distance"] = params["distance"]
    return result


def enabled_sides(config, version):
    active = []
    for side in ("long", "short"):
        section = config["bot"].get(side, {})
        if version == 9:
            enabled = section.get("enabled") is True
        else:
            risk = section if version == 7 else section.get("risk", {})
            enabled = float(risk.get("total_wallet_exposure_limit") or 0) > 0 and float(risk.get("n_positions") or 0) > 0
        if enabled:
            active.append(side)
    return active


def _day_rows(directory, stamp):
    import numpy as np
    from datetime import datetime, timezone
    from zipfile import BadZipFile

    day = datetime.fromtimestamp(stamp / 1000, timezone.utc).date()
    try:
        with np.load(Path(directory) / f"{day}.npz", allow_pickle=False) as archive:
            raw = archive["candles"]
        return np.column_stack([raw[k] for k in ("ts", "o", "h", "l", "c")])
    except (OSError, EOFError, ValueError, KeyError, IndexError, BadZipFile):
        return np.empty((0, 5))


def local_tail(directory, end):
    """Find the newest valid closed minute. The worker prepends the local history."""
    import numpy as np

    for day in range(5):
        rows = _day_rows(directory, end - 60000 - day * 86400000)
        valid = rows[(rows[:, 0] < end) & (rows[:, 0] >= end - 5000 * 60000)
                     & (rows[:, 0] % 60000 == 0) & np.isfinite(rows).all(axis=1)
                     & (rows[:, 1:] > 0).all(axis=1)]
        if len(valid):
            return [[int(valid[-1, 0]), *valid[-1, 1:].tolist()]]
    return []


def extend_minutes(candles, directory, limit, before=None):
    """Prepend contiguous local days only. Exchange minutes win on overlap."""
    import numpy as np

    recent = np.asarray(candles, dtype=float).reshape(-1, 5)
    if before is not None:
        recent = recent[recent[:, 0] < before]
    chunks = [recent]
    cursor = int(recent[0, 0]) if len(recent) else before
    end = int(recent[-1, 0]) + 60000 if len(recent) else before
    start = end - limit * 60000
    while directory and cursor > start:
        rows = _day_rows(directory, cursor - 60000)
        rows = rows[(rows[:, 0] < cursor) & (rows[:, 0] >= start)]
        if not len(rows) or rows[-1, 0] != cursor - 60000:
            break
        gaps = np.flatnonzero(np.diff(rows[:, 0]) != 60000)
        if len(gaps):
            rows = rows[gaps[-1]+1:]
        if not np.isfinite(rows).all() or np.any(rows[:, 1:] <= 0):
            break
        chunks.append(rows)
        cursor = int(rows[0, 0])
    return np.concatenate(chunks[::-1])


def strategy_kind(config, version):
    if version == 7:
        return "trailing_grid_v7"
    settings = config["live"] if version == 8 else config["bot"]["portfolio"]
    return settings["strategy_kind"]


def instances(root: Path):
    for version in (8, 9, 7):
        for path in sorted((root / f"run_v{version}").glob("*/config.json")):
            try:
                config = json.loads(path.read_text(encoding="utf-8"))
                live = config["live"]
                account = live if version != 9 else live["account"]
                kind = strategy_kind(config, version)
                if kind in ("ema_anchor", "trailing_martingale") or (kind == "trailing_grid_v7" and version in (7, 8)):
                    yield version, account["user"], config
            except (OSError, ValueError, KeyError, TypeError):
                continue


def parameters(config, version, side, coin, market=None):
    from backend.core.pbgui_purefunc import coin_from_symbol_code

    def normalized(value):
        text = str(value).strip()
        return coin_from_symbol_code(text if text.startswith("k") else text.upper())

    if any(normalized(key) == normalized(coin) for key in config.get("coin_overrides", {})):
        raise ValueError("Coin overrides are not supported for this chart.")
    if strategy_kind(config, version) == "trailing_grid_v7":
        from backend.dashboard.trailing_grid import parameters as grid_parameters
        return grid_parameters(config, version, side, market)
    if strategy_kind(config, version) == "trailing_martingale":
        from backend.dashboard import trailing_martingale
        return trailing_martingale.parameters(config, version, side, market)
    bot = config["bot"]
    params = {}
    for section in (bot.get("global", {}), bot[side]):
        params.update(section.get("strategy", {}).get("ema_anchor", {}))
    fields = PB8 if version == 8 else PB9
    return {key: float(params[key]) for key in fields}


def minute_state(ts, side, history):
    """Reverse fills after each close. Never project size before fill coverage."""
    import numpy as np

    closes = ts + 60000
    fills = history["events"]
    times = [row[0] for row in fills]
    indices = np.searchsorted(times, closes, side="left")
    changes = np.cumsum([0.] + [row[1] for row in fills])
    sizes = history["size"] - (changes[-1] - changes[indices])
    sizes = np.maximum(sizes, 0) if side == "long" else np.minimum(sizes, 0)
    sizes[np.abs(sizes) < 1e-12] = 0.
    if history["override"] > 0:
        balances = np.full(len(ts), history["override"], dtype=float)
    else:
        # Interpolate from the most recent observed wallet snapshot with the
        # known realised cash flows. Funding, transfers and other coins may differ.
        cash = np.cumsum([0.] + [row[2] for row in fills])
        samples = history["samples"]
        stamps, amounts = np.asarray(samples, dtype=float).T
        sample_idx = np.searchsorted(stamps, closes, side="left") - 1
        sample_idx = np.maximum(sample_idx, 0)
        at_sample = np.searchsorted(times, stamps, side="right")
        balances = amounts[sample_idx] + cash[indices] - cash[at_sample[sample_idx]]
    valid = (closes > history["since"]) & np.isfinite(balances) & (balances > 0)
    # Rust's quote-series binding assumes a unit exposure limit and c_mult=1.
    # Positions are in base units, so scale the wallet to its per-position budget.
    return np.where(valid, balances * history["limit"], 1.), np.where(valid, sizes, 0.), valid


def hourly_window(version, params, candles, directory, timeframe, before=None):
    """Request hourly seed data only when contiguous local minutes cannot warm it."""
    fields = PB8 if version == 8 else PB9
    hspan, weight = params.get(fields[5], 0), params.get(fields[6], 0)
    if not candles or hspan <= 0 or not weight:
        return None
    minutes = TIMEFRAMES[timeframe]
    warmup = max(params[fields[0]], params[fields[1]],
                 params[fields[3]] if params[fields[4]] else 0, hspan * 60)
    limit = min(420 * 1440, int(5 * warmup) + (min(1500, 365 * 1440 // minutes) + 1) * minutes)
    rows = extend_minutes(candles, directory, limit, before)
    if not len(rows) or len(rows) >= math.ceil(5 * hspan) * 60:
        return None
    hour = int(rows[0, 0]) // 3600000 * 3600000
    end = min(hour + 3600000, (int(rows[-1, 0]) + 60000) // 3600000 * 3600000)
    return max(0, hour - min(420 * 24, math.ceil(5 * hspan)) * 3600000), end


def calculate(version, params, side, step, candles, timeframe="1m", directory=None, inventory=None, before=None, strategy="ema_anchor", hourly_candles=None):
    import numpy as np
    import passivbot_rust as rust

    trailing = strategy in ("trailing_martingale", "trailing_grid_v7")
    if trailing:
        if __package__:
            from . import trailing_martingale as tm
        else:
            # Isolated PB interpreter (-I) excludes this worker's directory.
            sys.path.insert(0, str(Path(__file__).resolve().parent))
            import trailing_martingale as tm
        a, b, mspan, hspan = params["spans"]
        base, mw, hw = 0., 1., 1.
    else:
        a, b, base, mspan, mw, hspan, hw, coefficient = (params[k] for k in (PB8 if version == 8 else PB9))
    minutes = TIMEFRAMES[timeframe]
    warmup = max(a, b, mspan if mw else 0, hspan * 60 if hw else 0)
    page_size = min(1500, 365 * 1440 // minutes)
    limit = min(420 * 1440, int(5 * warmup) + (page_size + 1) * minutes)
    ts, opens, highs, lows, closes = extend_minutes(candles, directory, limit, before).T.copy()
    n = len(ts)
    if not n:
        return dict(points=[], has_more=False)
    state = minute_state(ts, side, inventory) if inventory else None
    if trailing:
        replay = tm.Replay(rust, version, params, step, side, inventory, state, (ts, highs, lows, closes))
    else:
        bids, asks = rust.calc_ema_anchor_quote_series_py(
            side, ts.astype(np.int64), highs, lows, closes, np.ones(n), np.zeros(n),
            price_step=step, **params,
        )
        covered = np.zeros(n, dtype=bool)
        if state:
            budgets, sizes, covered = state
            adjusted_bids, adjusted_asks = rust.calc_ema_anchor_quote_series_py(
                side, ts.astype(np.int64), highs, lows, closes, budgets, sizes,
                price_step=step, **params,
            )
    # Rust returns only bid/ask. Reproduce the underlying EMA envelope and
    # distance separately, before market-price clipping and tick rounding.
    alphas = [2 / (max(1, s) + 1) for s in (a, b, math.sqrt(a*b))]
    averages = [closes[0]] * 3

    def smoother(span):
        alpha = 2 / (max(1, span) + 1) if span > 0 else 0
        # PB9 bias-corrects range EMAs. PB8 initializes them at zero.
        num, den = 0., float(version == 8)

        def update(value):
            nonlocal num, den
            num = alpha * value + (1 - alpha) * num
            den = alpha + (1 - alpha) * den
            return num / den if den else 0.
        return update

    minute, hourly = smoother(mspan), smoother(hspan)
    # Only a contiguous suffix of closed hours preceding the first minute may
    # seed the EMA. An overlapping full hour is consumed at its close, never early.
    first_hour = int(ts[0]) // 3600000 * 3600000
    hourly_rows = {}
    for row in hourly_candles or []:
        if (len(row) >= 5 and all(math.isfinite(v) for v in row[:5])
                and row[0] % 3600000 == 0 and min(row[1:5]) > 0
                and row[2] >= max(row[1], row[3], row[4])
                and row[3] <= min(row[1], row[4]) and row[0] + 3600000 <= ts[-1] + 60000):
            hourly_rows[int(row[0])] = row
    seed = []
    cursor = first_hour - 3600000
    while cursor in hourly_rows and len(seed) < math.ceil(5 * hspan):
        seed.append(hourly_rows[cursor])
        cursor -= 3600000
    seeded = bool(seed) and not trailing and bool(hw)
    seeded_range = 0.
    if seeded:
        for row in reversed(seed):
            seeded_range = hourly(math.log(row[2] / row[3]))
    hour, high, low, hrange = ts[0] // 3600000, highs[0], lows[0], 0.
    if seeded:
        hrange = seeded_range

    def seeded_quotes(size, budget, close):
        shift = size * close / budget * coefficient
        bid = min(close, min(averages) * (1 - offset - shift))
        ask = max(close, max(averages) * (1 + offset - shift))
        def rounded(value, up):
            count = value / step
            nearest = round(count)
            if abs(value - nearest * step) <= 4 * sys.float_info.epsilon * max(abs(value), abs(nearest * step)):
                count = nearest
            return max(step, (math.ceil(count) if up else math.floor(count)) * step)
        return (rounded(bid, False) if bid > 0 else bid), rounded(ask, True)
    # UTC buckets, with Monday as the first day of a trading week.
    width = minutes * 60000
    origin = 4 * 86400000 if timeframe == "1w" else 0
    buckets = ((ts - origin) // width) * width + origin
    first = 0
    points = []
    # Detail is bounded independently of the long EMA warm-up and chart zoom.
    detail_start = max(0, n - 6 * 1440)
    path = []
    targets = {}
    fill_minutes = {event[0] // 60000 for event in inventory["events"]} if inventory else set()
    for i, t in enumerate(ts):
        if t // 3600000 != hour:
            full_hour = hourly_rows.get(int(hour) * 3600000) if seeded else None
            if full_hour is not None:
                high, low = full_hour[2], full_hour[3]
            hrange = hourly(math.log(high / low))
            hour, high, low = t // 3600000, highs[i], lows[i]
        high, low = max(high, highs[i]), min(low, lows[i])
        mrange = minute(math.log(highs[i] / lows[i]))
        vol = max(0., mrange * mw + hrange * hw)
        offset = base + (base * vol if version == 8 else vol)
        averages = [alpha * closes[i] + (1-alpha) * old for alpha, old in zip(alphas, averages)]
        if seeded:
            bids[i], asks[i] = seeded_quotes(0., 1., closes[i])
            if state and covered[i]:
                adjusted_bids[i], adjusted_asks[i] = seeded_quotes(sizes[i], budgets[i], closes[i])
        if buckets[i] < buckets[-1] - (page_size - 1) * width:
            first = i + 1
            continue
        closing = i == n - 1 or buckets[i+1] != buckets[i]
        detailed = minutes > 1 and i >= detail_start
        if trailing and (closing or detailed):
            levels = replay.at(i, min(averages), max(averages), mrange, hrange)
        if detailed:
            quote = [int((t - buckets[i]) // 60000), min(averages), max(averages)]
            if trailing:
                quote.extend(levels.get(field) for field in tm.FIELDS)
            elif math.isfinite(bids[i]) and math.isfinite(asks[i]):
                quote.extend([float(bids[i]), float(asks[i])])
                if covered[i]:
                    quote.extend([float(adjusted_bids[i]), float(adjusted_asks[i])])
            path.append(quote)
        # A trade cannot have used the close of its own, still-open minute.
        next_minute = int(t // 60000) + 1
        if not trailing and next_minute in fill_minutes and math.isfinite(bids[i]) and math.isfinite(asks[i]):
            targets[next_minute] = [float(bids[i]), float(asks[i])]
            if covered[i]:
                targets[next_minute].extend([float(adjusted_bids[i]), float(adjusted_asks[i])])
        if closing:
            ready = not trailing and math.isfinite(bids[i]) and math.isfinite(asks[i])
            points.append(dict(time=int(buckets[i] // 1000), open=opens[first],
                               high=max(highs[first:i+1]), low=min(lows[first:i+1]),
                               close=closes[i], lower=min(averages), upper=max(averages),
                               buy=float(bids[i]) if ready else None, sell=float(asks[i]) if ready else None,
                               offset=offset if ready else None))
            if path:
                points[-1]["path"] = path
                path = []
            if trailing:
                points[-1].update(levels)
            elif covered[i] and ready:
                points[-1].update(inventory_buy=float(adjusted_bids[i]), inventory_sell=float(adjusted_asks[i]),
                                  size=float(sizes[i]), shift=float(sizes[i] * closes[i] / budgets[i] * coefficient))
            first = i + 1
    projection = None
    if trailing and inventory and before is None and inventory.get("side_cost") is not None:
        if __package__:
            from . import strategy_preview
        else:
            import strategy_preview
        projection = strategy_preview.project(replay, inventory, points[-1], mrange, hrange)
    minute_ready = n >= 5 * max(a, b, mspan if mw else 0)
    replayed_hours = int((ts[-1] + 60000) // 3600000 - ts[0] // 3600000)
    hour_ready = not hw or hspan <= 0 or len(seed) + replayed_hours >= math.ceil(5 * hspan)
    return dict(projection=projection, strategy=strategy, has_more=bool(ts[0] < points[0]["time"] * 1000), targets=targets, interval_minutes=minutes, inventory_since=inventory["since"] if inventory else None,
                fixed_balance=bool(inventory and inventory["override"]), points=points, base=base, step=step, minutes=n,
                first_minute=int(ts[0] // 1000), last_minute=int(ts[-1] // 1000),
                hourly_warmup=len(seed) if seeded else 0,
                warming=n < warmup if trailing else not (minute_ready and hour_ready))


if __name__ == "__main__":
    print(json.dumps(calculate(**json.load(sys.stdin)), allow_nan=False))
