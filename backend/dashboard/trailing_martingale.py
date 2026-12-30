"""Minute replay for the dashboard's Trailing Martingale overlay."""
import math

FIELDS = ("average", "entry_threshold", "close_threshold", "entry_trigger", "close_trigger",
          "entry_extreme", "close_extreme", "entry_order", "close_order")


def parameters(config, version, side, market):
    bot = config["bot"]
    params, risk = {}, {}
    for section in (bot.get("global", {}), bot[side]):
        risk.update(section.get("risk", {}))
        for key, value in section.get("strategy", {}).get("trailing_martingale", {}).items():
            if key in ("entry", "close"):
                params.setdefault(key, {}).update(value)
            else:
                params[key] = value
    entry, close = params["entry"], params["close"]
    v9 = version == 9
    spans = entry if v9 else params
    suffix = "_minutes" if v9 else ""
    total = float(risk["total_wallet_exposure_limit_ratio" if v9 else "total_wallet_exposure_limit"])
    allowance = float(risk.get("we_excess_allowance_fraction" if v9 else "we_excess_allowance_pct", 0))
    limits = market.get("limits") or {}
    multiplier = float(market.get("contractSize") or 1)
    return dict(
        spans=[float(spans["ema_span_0" + suffix]), float(spans["ema_span_1" + suffix]),
               float(params["log_range_ema_span_minutes" if v9 else "volatility_ema_span_1m"]),
               float(params["log_range_ema_span_1h_candles" if v9 else "volatility_ema_span_1h"])],
        gate=entry.get("ema_gate_mode", "initial"),
        distance=float(entry["initial_ema_distance_fraction" if v9 else "initial_ema_dist"]),
        initial=float(entry["initial_qty_fraction" if v9 else "initial_qty_pct"]),
        factor=float(entry["reentry_qty_multiplier" if v9 else "double_down_factor"]),
        qty=float(close["qty_fraction" if v9 else "qty_pct"]),
        terms=[distance_terms(leg, name, version, leg is close and name == "threshold")
               for leg in (entry, close) for name in ("threshold", "retracement")],
        total=total, allowance=max(0., allowance),
        qty_step=float(market["precision"]["amount"]) * multiplier,
        min_qty=float((limits.get("amount") or {}).get("min") or 0) * multiplier,
        min_cost=float((limits.get("cost") or {}).get("min") or 0),
    )


def distance_terms(leg, name, version, signed):
    """PB8 and early PB9 use multipliers except for the signed close threshold."""
    if version == 8:
        base = float(leg[name + "_base_pct"])
        weights = [leg.get(name + "_" + k + "_weight", 0)
                   for k in ("volatility_1m", "volatility_1h", "we")]
    else:
        base = float(leg[name + "_base"] if name + "_base" in leg else leg[name + "_base_fraction"])
        weights = []
        for k in ("log_range_1m", "log_range_1h", "exposure_ratio"):
            prefix = name + "_" + k
            if prefix + "_slope" in leg:
                weights.append(float(leg[prefix + "_slope"]))
            else:
                weights.append(float(leg.get(prefix + "_coefficient", 0)) * (1 if signed else max(base, 0)))
    return (base, *map(float, weights))


def distances(terms, version, minute, hour, exposure):
    result = []
    for i, (base, m, h, we) in enumerate(terms):
        adjustment = m * minute + h * hour + we * exposure
        if i == 2:
            result.append(base + adjustment)
        elif version == 8:
            result.append(max(0., base) * (1 + max(0., adjustment)))
        else:
            result.append(base + max(0., adjustment))
    return result


def position_changes(history, side):
    """Replay weighted entries. Partial exits leave the average unchanged."""
    direction = 1 if side == "long" else -1
    events = history["events"]
    net = history["size"] - math.fsum(event[1] for event in events)
    average = None
    changes = []
    for stamp, delta, _, price, *_ in events:
        old = max(0., net * direction)
        net += delta
        new = max(0., net * direction)
        if abs(new - old) < 1e-10:
            continue
        if new < 1e-10:
            average = None
        elif new > old:
            if old < 1e-10:
                average = price or None
            elif average and price:
                average = (average * old + price * (new - old)) / new
            else:
                average = None
        changes.append((stamp, average))
    # The live average also anchors positions opened before the fill window.
    if history.get("entry") and history["size"] * direction > 0:
        if changes:
            changes[-1] = (changes[-1][0], history["entry"])

    return changes


class Replay:
    def __init__(self, rust, version, params, step, side, history, state, candles):
        self.rust, self.version, self.p, self.side = rust, version, params, side
        self.sign = 1 if side == "long" else -1
        self.market = (params["qty_step"], step, params["min_qty"], params["min_cost"], 1.)
        if "grid" in params:
            if __package__:
                from . import trailing_grid
            else:
                import trailing_grid
            self.grid = trailing_grid
        self.entry_fn = getattr(rust, f"calc_next_entry_{side}_py")
        self.close_fn = getattr(rust, f"calc_next_close_{side}_py")
        self.ts, self.highs, self.lows, self.closes = candles
        self.state = state
        self.changes = position_changes(history, side) if history else []
        self.index = self.start = 0
        self.last_reset = None
        # A live average is not a reset. Only actual fills establish extrema.
        self.average = history.get("entry") if history and not self.changes else None
        self.bundle = None
        self.limit = history["limit"] if history else 1.
        self.allowed = min(params["total"], self.limit * (1 + params["allowance"]))

    def at(self, i, lower, upper, minute, hour):
        import numpy as np

        p, sign = self.p, self.sign
        price = float(self.closes[i])
        ema = lower if sign == 1 else upper
        distance = p["distance"]
        tick = self.market[1]
        gate = sign * math.floor(sign * ema * (1 - sign * distance) / tick + 1e-9) * tick
        if self.state is None or not self.state[2][i]:
            return dict(entry_status="Unknown", close_status="Unknown")
        budgets, sizes, _ = self.state
        size = float(sizes[i])
        balance = float(budgets[i]) / self.limit
        while self.index < len(self.changes) and self.changes[self.index][0] < self.ts[i] + 60000:
            stamp, self.average = self.changes[self.index]
            self.index += 1
            self.last_reset = stamp
            self.start = int(np.searchsorted(self.ts, stamp // 60000 * 60000, side="right"))
            self.bundle = None
        if not size:
            initial = (sign * min(sign * price, sign * gate)
                       if p["gate"] in ("initial", "all") else price)
            return dict(size=0., entry_status="Initial", entry_order=initial, close_status="Flat")
        if not self.average:
            return dict(size=size, entry_status="Unknown", close_status="Unknown")
        # A live average alone cannot tell us the extrema before the recording.
        if self.last_reset is None or self.last_reset < self.ts[0]:
            if "grid" in p:
                return self.grid.levels(self, balance, size, price, lower, upper,
                                        self.rust.trailing_bundle_default_py(), hour, incomplete=True)
            return dict(average=self.average, size=size, entry_status="Incomplete", close_status="Incomplete")
        if self.start <= i:
            sl = slice(self.start, i + 1)
            self.bundle = self.rust.update_trailing_bundle_py(
                self.highs[sl], self.lows[sl], self.closes[sl], self.bundle)
            self.start = i + 1
        trailing = self.bundle or self.rust.trailing_bundle_default_py()
        low, _, high, _ = trailing
        exposure = abs(size) * self.average / (balance * self.allowed)
        if "grid" in p:
            return self.grid.levels(self, balance, size, price, lower, upper, trailing, hour)
        entry, close, (et, er, ct, cr) = self.orders(balance, size, price, ema, trailing, minute, hour)
        result = dict(average=self.average, size=size)
        for name, direction, threshold, retracement, order in (
                ("entry", -sign, et, er, entry), ("close", sign, ct, cr, close)):
            level = self.average * (1 + direction * threshold)
            extreme = high if direction > 0 else low
            active = threshold <= 0 or (self.bundle and direction * (extreme - level) > 0)
            if name == "entry" and exposure >= .999:
                status = "At limit"
            elif retracement <= 0:
                status = "Grid"
            else:
                if threshold > 0:
                    result[name + "_threshold"] = level
                status = "Active" if active else "Waiting"
                if active and self.bundle:
                    result[name + "_extreme"] = extreme
                    result[name + "_trigger"] = extreme * (1 - direction * retracement)
            if order[0] and order[1] > 0:
                target = order[1]
                if name == "entry" and p["gate"] in ("all", "reentry") and "initial" not in order[2]:
                    target = sign * min(sign * target, sign * gate)
                result[name + "_order"] = target
                result[name + "_qty"] = abs(order[0])
                if "trailing" in order[2]:
                    status = "Triggered"
                elif "initial" in order[2]:
                    status = "Initial"
            result[name + "_status"] = status
        return result

    def orders(self, balance, size, price, ema, trailing, minute, hour):
        p, distance = self.p, self.p["distance"]
        exposure = abs(size) * self.average / (balance * self.allowed)
        et, er, ct, cr = distances(p["terms"], self.version, minute, hour, exposure)
        # Feed already resolved distances into the native order functions so
        # independent threshold/retracement weights are applied exactly once.
        factor = p["factor"]
        initial_ema = ema if p["gate"] in ("initial", "all") else price
        initial_dist = distance if p["gate"] in ("initial", "all") else 0.
        entry = self.entry_fn(*self.market, factor, et, initial_dist, p["initial"], factor, er, et,
                              0., 0., 0., self.allowed, 0., balance, size, self.average,
                              *trailing, initial_ema, 0., 0., price)
        close = self.close_fn(*self.market, p["qty"], p["qty"], cr, ct, self.allowed, 0., 0.,
                              balance, size, self.average, *trailing, price)
        return entry, close, (et, er, ct, cr)
