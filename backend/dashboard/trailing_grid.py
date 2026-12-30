"""PB7 grid/trailing replay and PB8 trailing_grid_v7 diagnostics."""
import json


def parameters(config, version, side, market):
    leg = config["bot"][side]
    if version == 7:
        risk = leg
        grid = {name: {k[len(name)+1:]: v for k, v in leg.items() if k.startswith(name + "_")}
                for name in ("entry", "close")}
        grid.update(ema_span_0=leg["ema_span_0"], ema_span_1=leg["ema_span_1"])
        e, c = grid["entry"], grid["close"]
        e.setdefault("grid_spacing_we_weight", e.get("grid_spacing_weight", 0))
        e.setdefault("grid_spacing_volatility_weight", e.get("grid_spacing_log_weight", 0))
        e.setdefault("volatility_ema_span_hours", e.get("grid_spacing_log_span_hours", 0))
        e.setdefault("trailing_double_down_factor", e["grid_double_down_factor"])
        c.setdefault("grid_markup_end", c.get("grid_min_markup", 0))
        c.setdefault("grid_markup_start", c["grid_markup_end"] + c.get("grid_markup_range", 0))
    else:
        risk = leg["risk"]
        grid = leg["strategy"]["trailing_grid_v7"]
        e = grid["entry"]
    mult = float(market.get("contractSize") or 1)
    limits = market.get("limits") or {}
    return dict(grid=grid, spans=[grid["ema_span_0"], grid["ema_span_1"], 0, e["volatility_ema_span_hours"]],
                gate="initial", distance=e["initial_ema_dist"], total=risk["total_wallet_exposure_limit"],
                count=int(risk["n_positions"]),
                allowance=max(0., risk.get("risk_we_excess_allowance_pct" if version == 7 else "we_excess_allowance_pct", 0)),
                enforcer=risk.get("risk_wel_enforcer_threshold", 0) if version == 7 else
                (risk.get("position_exposure_enforcer_threshold", 0) if risk.get("position_exposure_enforcer_enabled") else 0),
                qty_step=market["precision"]["amount"] * mult,
                min_qty=((limits.get("amount") or {}).get("min") or 0) * mult,
                min_cost=(limits.get("cost") or {}).get("min") or 0)


def uses_trailing(ratio, exposure):
    if abs(ratio) >= 1:
        return True
    return exposure < ratio if ratio > 0 else ratio < 0 and exposure >= 1 + ratio


def pb7_orders(r, balance, size, price, lower, upper, trailing, hour):
    p = r.p
    e, c = p["grid"]["entry"], p["grid"]["close"]
    args = (r.limit, p["allowance"], balance, size, r.average, *trailing)
    entry = r.entry_fn(*r.market, e["grid_double_down_factor"], e["grid_spacing_volatility_weight"],
                       e["grid_spacing_we_weight"], e["grid_spacing_pct"], e["initial_ema_dist"],
                       e["initial_qty_pct"], e["trailing_double_down_factor"], e["trailing_grid_ratio"],
                       e["trailing_retracement_pct"], e.get("trailing_retracement_we_weight", 0),
                       e.get("trailing_retracement_volatility_weight", 0), e["trailing_threshold_pct"],
                       e.get("trailing_threshold_we_weight", 0), e.get("trailing_threshold_volatility_weight", 0),
                       *args, lower if r.sign == 1 else upper, hour, price)
    close = r.close_fn(*r.market, c["grid_markup_end"], c["grid_markup_start"], c["grid_qty_pct"],
                       c["trailing_grid_ratio"], c["trailing_qty_pct"], c["trailing_retracement_pct"],
                       c["trailing_threshold_pct"], r.limit, p["allowance"], p["enforcer"],
                       balance, size, r.average, *trailing, price)
    exposure = abs(size) * r.average / balance
    allowed = r.limit * (1 + p["allowance"])
    for name, leg, order in (("entry", e, entry), ("close", c, close)):
        ratio = leg["trailing_grid_ratio"]
        active = uses_trailing(ratio, exposure / (r.limit if name == "entry" else allowed))
        cap = min(allowed, r.limit * ratio * 1.01) if name == "entry" and 0 < ratio < 1 else allowed

        def distance(key):
            prefix = "trailing_" + key
            return leg[prefix + "_pct"] * max(0., 1 + exposure / cap * leg.get(prefix + "_we_weight", 0)
                                               + hour * leg.get(prefix + "_volatility_weight", 0))

        yield name, active, distance("threshold"), distance("retracement"), order


def pb8_orders(r, balance, size, price, lower, upper, trailing, hour):
    p = r.p
    payload = dict(pside=r.side, strategy_params=p["grid"], position=dict(size=size, price=r.average),
                   exchange=dict(zip(("qty_step", "price_step", "min_qty", "min_cost", "c_mult"), r.market),
                                 maker_fee=.0002, taker_fee=.00055),
                   state=dict(balance=balance, order_book=dict(bid=price, ask=price),
                              ema_bands=dict(lower=lower, upper=upper), volatility_ema_1m=0., volatility_ema_1h=hour),
                   bot_params=dict(n_positions=p["count"], wallet_exposure_limit=r.limit,
                                   total_wallet_exposure_limit=p["total"], risk_we_excess_allowance_pct=p["allowance"],
                                   risk_wel_enforcer_threshold=p["enforcer"]),
                   trailing=dict(zip(("min_since_open", "max_since_min", "max_since_open", "min_since_max"), trailing)))
    data = json.loads(r.rust.calc_trailing_grid_v7_diagnostic_py(json.dumps(payload)))
    for name in ("entry", "close"):
        d = data[name]
        order = d["order"]
        yield (name, d["selected_mode"] == "trailing", d["threshold_pct"] or 0., d["retracement_pct"] or 0.,
               (order["qty"], order["price"], order["order_type"]))


def levels(r, balance, size, price, lower, upper, trailing, hour, incomplete=False):
    orders = pb7_orders if r.version == 7 else pb8_orders
    result = dict(average=r.average, size=size)
    for name, tracking, threshold, retrace, order in orders(r, balance, size, price, lower, upper, trailing, hour):
        direction = r.sign if name == "close" else -r.sign
        status = "Grid"
        if name == "entry" and abs(size) * r.average >= .999 * balance * r.allowed:
            status = "At limit"
        elif tracking:
            extreme = trailing[2 if direction > 0 else 0]
            level = r.average * (1 + direction * threshold)
            if threshold > 0:
                result[name + "_threshold"] = level
            if incomplete and retrace > 0 and "initial" not in order[2].lower():
                result[name + "_status"] = "Incomplete"
                continue
            active = threshold <= 0 or (r.bundle and direction * (extreme - level) > 0)
            status = "Active" if active else "Waiting"
            if active and r.bundle and retrace > 0:
                result[name + "_extreme"] = extreme
                result[name + "_trigger"] = extreme * (1 - direction * retrace)
        if order[0] and order[1] > 0:
            result[name + "_order"] = order[1]
            result[name + "_qty"] = abs(order[0])
            if "trailing" in order[2].lower():
                status = "Triggered" if retrace > 0 else "Limit"
            elif "initial" in order[2].lower():
                status = "Initial"
            elif "grid" not in order[2].lower():
                status = "Reduce"
        result[name + "_status"] = status
    return result
