"""Conditional entry sequence for the latest grid/trailing chart snapshot."""
import copy
import math


def next_entry(r, wallet, size, point, minute, hour):
    price = point["close"]
    lower, upper = point["lower"], point["upper"]
    ema = lower if r.sign > 0 else upper
    # Model a completed retracement independently of the displayed live state.
    # The native functions use these extrema for their trigger predicates only.
    activation = (price * 1e-6, price, price * 1e6, price)
    signed = size * r.sign
    if "grid" in r.p:
        orders = r.grid.pb7_orders if r.version == 7 else r.grid.pb8_orders
        return next(orders(r, wallet, signed, price, lower, upper, activation, hour))[-1]
    entry, _, _ = r.orders(wallet, signed, price, ema, activation, minute, hour)
    qty, target, kind = entry
    if r.p["gate"] in ("all", "reentry") and "initial" not in kind:
        tick = r.market[1]
        gate = r.sign * math.floor(r.sign * ema * (1 - r.sign * r.p["distance"]) / tick + 1e-9) * tick
        target = r.sign * min(r.sign * target, r.sign * gate)
    return qty, target, kind


def project(replay, history, point, minute, hour):
    r = copy.copy(replay)
    wallet = history["override"] or history["samples"][-1][1]
    cost = history["side_cost"]
    total = r.p["total"]
    if wallet <= 0 or total <= 0 or r.allowed <= 0:
        return None
    result = dict(twe=cost / wallet, limit=total)
    size = max(0., history["size"] * r.sign)
    r.average = history.get("entry") or 0.
    if size and r.average <= 0:
        return result
    if point.get("close_qty") and point.get("close_order") and size:
        result.update(close=min(size, point["close_qty"]), exit_price=point["close_order"])
    step, _, minimum, min_cost, _ = r.market
    position = size * r.average
    result.update(position_we=position / wallet, position_limit=r.allowed)
    result["upcoming"] = []
    for count in range(1000):
        available = min(wallet * total - cost, wallet * r.allowed - position)
        if available <= 0 or position >= .999 * wallet * r.allowed:
            result["remaining"] = count
            break
        qty, price, kind = next_entry(r, wallet, size, point, minute, hour)
        if not qty or price <= 0 or not math.isfinite(price):
            # An unavailable conditional order is not proof of a full position.
            break
        qty = min(abs(qty), math.floor(available / price / step + 1e-9) * step)
        if qty < max(step, minimum, min_cost / price) - step * 1e-9:
            result["remaining"] = count
            break
        cost += qty * price
        position += qty * price
        size += qty
        r.average = position / size
        if count < 3:
            result["upcoming"].append(dict(qty=qty, price=price, twe=cost / wallet))
    return result
