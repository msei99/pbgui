"""Reconstruct signed position at minute close using a recent fill window."""
import hashlib
import math
import secrets


def budget(config, version, side):
    bot = config["bot"]
    risk = {**bot.get("global", {}).get("risk", {}), **bot[side].get("risk", {})}
    if version == 7:
        risk = bot[side]
    suffix = "_ratio" if version == 9 else ""
    count = int(risk["max_positions" if version == 9 else "n_positions"])
    limit = float(risk.get("wallet_exposure_limit" + suffix) or 0)
    if limit <= 0:
        limit = float(risk["total_wallet_exposure_limit" + suffix]) / count
    if not math.isfinite(limit) or limit <= 0:
        raise ValueError("Missing position budget")
    live = config["live"]
    override = float(live.get("account", live).get("balance_override") or 0)
    return limit, override


# Stable across requests and pages without exposing exchange order IDs to the browser.
_GROUP_KEY = secrets.token_bytes(32)


def is_execution(trade):
    """Exclude accounting rows even when the exchange also sets side and size."""
    info = trade.get("info") or {}
    for row in (trade, info):
        for key in ("type", "execType", "exec_type", "executionType", "tradeType", "incomeType",
                    "eventType", "businessType", "bizType", "subType", "category", "dir"):
            value = str(row.get(key) or "").lower()
            if any(tag in value for tag in ("funding", "settlement", "transfer", "interest", "rebate")):
                return False
        if row.get("incomeType") or row.get("fundingRate") not in (None, ""):
            return False
    return True


def fill_events(trades, market, side, positions):
    """Keep only the selected leg, or rewind a confirmed one-way position."""
    multiplier = float(market.get("contractSize") or 1)
    events = []
    explicit, net = False, False
    for trade in trades:
        if trade.get("symbol") != market["symbol"] or not is_execution(trade):
            continue
        info = trade.get("info") or {}
        leg = str(trade.get("positionSide") or info.get("positionSide") or info.get("posSide") or "").lower()
        idx = str(info.get("positionIdx"))
        leg = {"1": "long", "2": "short"}.get(idx, leg)
        qty = float(trade["amount"]) * multiplier
        if trade["side"] not in ("buy", "sell") or not math.isfinite(qty) or qty <= 0:
            raise ValueError("Invalid execution")
        delta = qty if trade["side"] == "buy" else -qty
        if leg in ("long", "short"):
            explicit = True
            if leg != side:
                delta = 0.
        elif info.get("closedSize") not in (None, ""):
            # Bybit executions can omit positionIdx. A buy closes short first,
            # a sell closes long first. Only the remainder opens the other leg.
            closed = float(info["closedSize"]) * multiplier
            if not 0 <= closed <= qty + 1e-10:
                raise ValueError("Invalid closed size")
            explicit = True
            opening = (side == "long") == (delta > 0)
            delta = math.copysign(max(0., qty - closed) if opening else min(qty, closed), delta)
        elif leg in ("both", "net") or idx == "0" or info.get("startPosition") not in (None, ""):
            net = True
        else:
            raise ValueError("Unidentified execution side")
        fee = trade.get("fee") or {}
        cost = float(fee.get("cost") or 0) if fee.get("currency") in ("USDT", "USDC", "USD") else 0.
        pnl = float(info.get("realizedPnl") or info.get("closedPnl") or info.get("execPnl") or 0)
        order = trade.get("order") or info.get("orderId") or info.get("oid")
        group = None
        if order not in (None, "", 0, "0"):
            key = f"{market['symbol']}:{order}".encode()
            group = hashlib.blake2b(key, key=_GROUP_KEY, digest_size=16).hexdigest()
        events.append((int(trade["timestamp"]), delta, pnl - cost, float(trade.get("price") or 0), group))
    if net and (explicit or (positions["long"] and positions["short"])):
        raise ValueError("Ambiguous hedge fills")
    size = positions["long"] - positions["short"] if net else positions[side] * (1 if side == "long" else -1)
    return size, sorted(events, key=lambda event: event[0])


def execution_markers(history, side, start, end, width, origin):
    """Split one-way reversals at zero and retain each actual fill price."""
    if not history:
        return []
    markers = []
    after = history["size"]
    sign = 1 if side == "long" else -1
    for timestamp, delta, _, price, *group in reversed(history["events"]):
        before = after - delta
        # Only the part opening or closing the selected leg belongs on its chart.
        qty = max(0., sign * after) - max(0., sign * before)
        after = before
        if timestamp < start:
            break
        if timestamp >= end or abs(qty) < 1e-12 or not math.isfinite(price) or price <= 0:
            continue
        bucket = (timestamp - origin) // width * width + origin
        marker = dict(time=bucket // 1000, timestamp=timestamp, price=price,
                      qty=abs(qty), side="buy" if delta > 0 else "sell")
        if group and group[0] is not None:
            marker["group"] = group[0]
        markers.append(marker)
    return markers[::-1]


def cycle_summary(history, sign):
    """Count distinct opening/add orders back to the most recent flat position."""
    size = history["size"] * sign
    if size <= 1e-10:
        return 0, None
    groups = set()
    for event in reversed(history["events"]):
        delta = sign * event[1]
        if delta > 0:
            groups.add(event[4] if len(event) >= 5 else None)
        size -= delta
        if size <= 1e-10:
            return (None if None in groups else len(groups)), event[0]
    return None, None


def cycle_entries(history, sign):
    return cycle_summary(history, sign)[0]


def anchor_preview(history, config, version, side, market, point):
    """Static quote scenario using Passivbot EMA Anchor clip sizing in base units."""
    sign = 1 if side == "long" else -1
    size = max(0., history["size"] * sign)
    entries, opened = cycle_summary(history, sign)
    result = dict(entries=entries, opened=opened, size=size, unit=market["base"])
    bot = config["bot"]
    risk, params = {}, {}
    for section in (bot.get("global", {}), bot[side]):
        risk.update(section.get("risk", {}))
        params.update(section.get("strategy", {}).get("ema_anchor", {}))
    v9 = version == 9
    total = float(risk["total_wallet_exposure_limit_ratio" if v9 else "total_wallet_exposure_limit"])
    wallet = history["override"] or history["samples"][-1][1]
    cost = history.get("side_cost")
    if not wallet or cost is None or total <= 0:
        return result
    result.update(twe=cost/wallet, limit=total)
    if size and not history.get("entry"):
        return result
    limit = history["limit"]
    allowance = max(0., float(risk.get("we_excess_allowance_fraction" if v9 else "we_excess_allowance_pct", 0)))
    allowed = min(total, limit * (1 + allowance))
    result.update(position_we=size * (history.get("entry") or 0) / wallet, position_limit=allowed)
    fraction = float(params.get("base_qty_fraction" if v9 else "base_qty_pct", 0))
    factor = float(params.get("entry_qty_exposure_coefficient" if v9 else "entry_double_down_factor", 0))
    buy, sell = point.get("inventory_buy"), point.get("inventory_sell")
    if not buy or not sell or min(buy, sell, fraction) <= 0:
        return result
    price, exit_price = (buy, sell) if sign > 0 else (sell, buy)
    mult = float(market.get("contractSize") or 1)
    step = float(market["precision"]["amount"]) * mult
    limits = market.get("limits") or {}
    min_qty = float((limits.get("amount") or {}).get("min") or 0) * mult
    min_cost = float((limits.get("cost") or {}).get("min") or 0)

    def minimum(p):
        return max(step, min_qty, math.ceil(min_cost / p / step - 1e-9) * step)

    def rounded(qty):
        return math.floor(qty / step + .5) * step

    def clip(p):
        return max(minimum(p), rounded(wallet * allowed * fraction / p))

    close = clip(exit_price)
    if size - close < minimum(exit_price) - step * 1e-9:
        close = size
    result.update(close=close, price=price, exit_price=exit_price, upcoming=[])
    available = min(total * wallet - cost, allowed * wallet - size * (history.get("entry") or 0))
    base = clip(price)
    for count in range(1000):
        # Hold quotes and wallet constant, increasing only same-side inventory.
        bias = size * point["close"] / (wallet * limit)
        qty = min(rounded(base * max(1., 1 + factor * bias)),
                  math.floor(available / price / step + 1e-9) * step)
        if qty < minimum(price) - step * 1e-9:
            result["remaining"] = count
            break
        size += qty
        cost += qty * price
        available -= qty * price
        if count < 3:
            result["upcoming"].append(dict(qty=qty, twe=cost/wallet))
    return result
