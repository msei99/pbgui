"""PB9 adapter for the shared native Strategy Explorer, loaded in the PB9 interpreter."""

from __future__ import annotations

import copy
import datetime as dt
import json
from contextlib import redirect_stdout
from pathlib import Path
import re
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from backend.pb8 import pb8_strategy_explorer_helper as shared
from backend.pb9.pb9_config_helper import check_inline_config

SERVICE = "StrategyExplorer"


class ExplorerInputError(ValueError):
    """A fixed, browser-safe native validation message."""


def _load(request):
    """Verify the selected source, schema and Rust wheel before importing the engine."""
    root = Path(request["pb9_dir"]).resolve()
    if root != Path.cwd().resolve() or (root / "src").is_symlink():
        raise ExplorerInputError("Invalid PB9 source directory.")
    sys.path.insert(0, str(root / "src"))
    from backend.pb9.pb9_backtest_runtime import verify_native_extension
    from config.schema import CONFIG_SCHEMA_VERSION, get_template_config
    from passivbot_version import __version__
    if CONFIG_SCHEMA_VERSION != request["config_schema"] or __version__ != request["package_version"]:
        raise ExplorerInputError("PB9 runtime changed. Check Install/Update PB9.")
    try:
        verify_native_extension(root)
    except (RuntimeError, ImportError, OSError) as exc:
        raise ExplorerInputError("PB9 Rust runtime unavailable or out of date. Check Install/Update PB9.") from exc
    import backtest
    import passivbot_rust
    from config.load import prepare_config
    from candlestick_manager import _rms_directionality_score
    from config.shared_bot import flatten_shared_bot_side, get_grouped_bot_value
    from config.strategy_spec import get_strategy_spec, get_supported_strategy_kinds
    from materialized_cache import release_materialized_payload
    from simulation_data import simulation_data_policy

    def template():
        """Make only the standalone example tradable. Never activate a handed-off side."""
        sample = get_template_config()
        sample["bot"]["long"]["enabled"] = True
        sample["backtest"]["offline"] = True
        sample["bot"]["global"]["universe"]["approved_coins"] = ["BTC", "ETH"]
        sample["backtest"]["start_date"] = (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=7)).isoformat()
        if request.get("default_source"):
            sample["backtest"]["ohlcv_source_dir"] = request["default_source"]
        return sample

    return dict(native9=sys.modules[__name__], root=root, label="PB9", engine="pb9_engine",
                schema=CONFIG_SCHEMA_VERSION, template_config=template, prepare_config=prepare_config,
                get_spec=get_strategy_spec, get_kinds=get_supported_strategy_kinds,
                shared_groups=(), shared_group_map={}, flatten_shared=flatten_shared_bot_side,
                grouped_value=get_grouped_bot_value, release=release_materialized_payload,
                backtest=backtest, pbr=passivbot_rust, data_policy=simulation_data_policy,
                rms_score=_rms_directionality_score, catalog=request.get("catalog", {}),
                market_ids=request.get("market_ids", {}))


def authored(config, modules):
    """Keep the sparse native document separate from the effective calculation inputs."""
    document = copy.deepcopy(config)
    document.pop("pbgui", None)
    # A managed result destination is not required by the in-memory replay.
    if isinstance(document.get("backtest"), dict) and "base_dir" in document["backtest"]:
        document["backtest"]["base_dir"] = "backtests"
    try:
        check_inline_config(document, modules["schema"], allow_inline_overrides=True)
    except (ValueError, RuntimeError) as exc:
        raise ExplorerInputError("Expected an inline PB9 configuration matching the installed schema.") from exc
    return document


def prepare(document, modules):
    """Resolve inheritance and validate activation, strategy and inline overrides in PB9."""
    try:
        return modules["prepare_config"](copy.deepcopy(document), base_config_path="", verbose=False,
                                         target="canonical", runtime=None)
    except (ValueError, TypeError, KeyError) as exc:
        raise ExplorerInputError("PB9 rejected the configuration. Check side activation, strategy and overrides.") from exc


def backtest_settings(prepared):
    """Expose only the native defaults used by the Explorer controls."""
    backtest = prepared.get("backtest", {})
    return {key: backtest[key] for key in ("starting_balance", "start_date", "end_date", "exchanges")
            if key in backtest}


def comparison_signature(document, modules):
    """Compare effective native policy without raw snapshots or inheritance provenance."""
    prepared = prepare(document, modules)
    return {key: prepared.get(key) for key in ("backtest", "bot", "coin_overrides", "live")}


def _coin_id(value):
    """Keep exchange-qualified IDs and native market symbols lossless."""
    value = value.strip()
    return value if any(char in value for char in ":/-") else value.upper()


def approved_by_side(config, exchange="", modules=None):
    """Respect inherited, empty, all and ignored coin lists without discovering files."""
    bot = config.get("bot") or {}
    common = (bot.get("global") or {}).get("universe") or {}
    result = {}
    for side in shared.SIDES:
        policy = (bot.get(side) or {}).get("universe") or {}

        def values(key):
            """Normalize one side's inline list without authoring a side override."""
            items = policy.get(key)
            if key not in policy or (key == "approved_coins" and items is None):
                items = common.get(key) or []
            if items is None:
                return []
            if isinstance(items, str):
                items = [items]
            return [_coin_id(part) for value in items for part in value.split(",") if part.strip()]

        coins = values("approved_coins")
        ignored = set(values("ignored_coins"))
        if "ALL" in coins and modules is not None:
            coins = modules.get("catalog", {}).get(exchange, [])
            for identifier, alias in modules.get("market_ids", {}).get(exchange, {}).items():
                if identifier in ignored or identifier.split("::", 1)[-1] in ignored:
                    ignored.add(alias)
        result[side] = list(dict.fromkeys(
            c for c in coins if c not in ignored and
            (not exchange or "::" not in c or c.split("::", 1)[0].lower() == exchange)
        ))
    return result


def markets(config, modules):
    """Return one market picker per configured exchange."""
    exchanges = shared._configured_exchanges(config)
    result = {}
    for exchange in exchanges:
        sides = approved_by_side(config, exchange, modules)
        active = [side for side in shared.SIDES if config.get("bot", {}).get(side, {}).get("enabled")]
        result[exchange] = list(dict.fromkeys(coin for side in active or shared.SIDES for coin in sides[side]))
    return dict(ok=True, exchanges=exchanges, coins_by_exchange=result,
                source="PB9 config-approved markets", network_used=False)


def market_choice(config, options, modules):
    """Constrain simulation to one approved native market and exchange."""
    if not any(config.get("bot", {}).get(side, {}).get("enabled") for side in shared.SIDES):
        raise ExplorerInputError("Enable Long or Short in Risk before running a PB9 replay.")
    available = markets(config, modules)["coins_by_exchange"]
    default_exchange = next((name for name, coins in available.items() if coins), "")
    exchange = str(options.get("exchange") or default_exchange).lower()
    if exchange not in available or not re.fullmatch(r"[a-z][a-z0-9_-]{0,39}", exchange):
        raise ExplorerInputError("Choose a configured PB9 backtest exchange.")
    choices = available[exchange]
    coin = _coin_id(str(options.get("coin") or (choices[0] if choices else "")))
    if (coin not in choices or len(coin) > 128 or ".." in coin
            or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.:-]*(?:/[A-Za-z0-9]+:[A-Za-z0-9]+)?", coin)):
        raise ExplorerInputError("Choose an approved PB9 coin or check the local Coin Data mapping.")
    return exchange, coin


def restrict(document, exchange, coin, modules):
    """Narrow only the disposable execution copy before compiling native inheritance."""
    approved = approved_by_side(document, exchange, modules)
    bot = document.setdefault("bot", {})
    for side in shared.SIDES:
        universe = bot.setdefault(side, {}).setdefault("universe", {})
        universe["approved_coins"] = [coin] if coin in approved[side] else []
    document["backtest"]["base_dir"] = "backtests"
    prepared = prepare(document, modules)
    prepared["backtest"]["coins"] = {exchange: [coin]}
    return prepared


def side_fields(config):
    """Expose actual effective PB9 leaves, including nested risk and cooldown settings."""
    groups = {"risk": ["enabled"]}
    fields = {"enabled": dict(path="enabled", label="Side enabled", type="bool", group="risk")}
    for group in ("risk", "entry_cooldown", "forager", "universe"):
        for path, value in shared._iter_leaves(config["bot"]["long"].get(group, {})):
            if not isinstance(value, (int, float, str, bool)):
                continue
            section = path[0] if path[0] in ("hsl", "unstuck") else group
            name = ".".join((group, *path))
            label = " / ".join(path).replace("_", " ").title()
            groups.setdefault(section, []).append(name)
            fields[name] = dict(path=name, label=label, type=shared._field_type(value, {}), group=section)
            # JSON numbers such as 1.0 round-trip through the browser as 1.
            # Only the position count is integral in the PB9 shared side schema.
            if name == "risk.max_positions":
                fields[name]["step"] = 1
    return groups, fields


def order_params(params, config, coin):
    """Convert native replay parameters into the strict PB9 ideal-order contract."""
    override = (config.get("coin_overrides", {}).get(coin) or {}).get("bot", {})
    for side, local in params.items():
        local.pop("enabled", None)
        local["n_positions"] = int(round(local["n_positions"]))
        hsl = {**config["bot"][side]["risk"]["hsl"], **override.get(side, {}).get("risk", {}).get("hsl", {})}
        local.update(hsl_enabled=hsl["enabled"], hsl_panic_close_order_type=hsl["panic_close_order_type"])
        if local["wallet_exposure_limit_ratio"] < 0:
            local["wallet_exposure_limit_ratio"] = local["total_wallet_exposure_limit_ratio"] / max(1, local["n_positions"])
    return params


def complete_input(value, data, row_idx, params, modules):
    """Add PB9 risk policy, inception, cooldown coverage and native RMS inputs."""
    pbr = modules["pbr"]
    symbol = value["symbols"][0]
    global_params = value["global"]
    for key in ("market_order_near_touch_threshold", "max_realized_loss_pct",
                "realized_pnl_cumsum_max", "realized_pnl_cumsum_last"):
        global_params.pop(key)
    for key in ("side_activation", "forager_score_hysteresis", "filter_by_min_effective_cost",
                "market_order_near_touch_fraction", "loss_gate_enabled", "loss_gate_max_drawdown_fraction",
                "market_order_slippage_fraction"):
        global_params[key] = params[key]
    global_params.update(realized_pnl_drawdown=0.0, limit_orders_post_only=True)
    symbol["inception_timestamp_ms"] = params["inception_timestamps_ms"][0]
    symbol["symbol"] = params["coins"][0]
    spans = set()
    for index, side in enumerate(shared.SIDES):
        symbol[side].update(minimum_coin_age_days=params["minimum_coin_age_days"][index],
                            cooldown_history_start_ms=int(data["timestamps"][0]))
        spans.add(float(symbol[side]["bot_params"]["rms_directionality_ema_span_minutes"]))
    bundle = symbol["emas"]["m1"]
    if "signed_rms_directionality" not in bundle:
        scores = []
        for span in sorted(spans):
            if span <= 0:
                continue
            count = pbr.rms_directionality_warmup_returns(span) + 1
            if count > 2_000_000:
                raise ExplorerInputError("PB9 directionality warmup exceeds the Explorer limit.")
            closes = data["hlcvs"][max(0, row_idx + 1 - count):row_idx + 1, 0, 2].tolist()
            if len(closes) >= 2:
                scores.append([span, modules["rms_score"](closes, span, count)])
        bundle["signed_rms_directionality"] = scores
    symbol["forager_m1"] = bundle


def safe_detail(exc):
    """Return only known diagnostics, keeping arbitrary values out of browser errors."""
    if type(exc).__name__ == "NoEvaluatedIntervalError":
        return "No PB9 candles remain after warmup. Choose a later start or a longer replay."
    if isinstance(exc, ValueError):
        detail = str(exc)
        if detail.startswith("invalid date "):
            return "Invalid backtest date. Use YYYY-MM-DD or now."
        if detail in {"invalid start_time; expected HH:MM",
                      "stored fills file exceeds the 64 MiB Strategy Explorer limit",
                      "stored fills file exceeds the 1,000,000 row Strategy Explorer limit",
                      "validated result has no safe fills.csv or fills.csv.gz",
                      "Compare requires validated stored fills or a distinct second config",
                      "Compare requires two runtime-distinct PB9 configs",
                      "selected replay start is after the available PB9 candle range",
                      "PB9 Native Replay does not support manual starting positions"}:
            return detail
        if re.fullmatch(r"PB9 Movie Builder coverage requires [0-9]+ one-minute candles; "
                        r"the safe limit is 20000\. Reduce Duration or Frame Step\.", detail):
            return detail
    return "PB9 calculation failed. Check the runtime, selected market and candle coverage."


def main():
    """Read one bounded request and return strict JSON without forwarding native diagnostics."""
    try:
        raw = sys.stdin.buffer.read(shared.MAX_REQUEST_BYTES + 1)
        if len(raw) > shared.MAX_REQUEST_BYTES:
            raise ExplorerInputError("Strategy Explorer request exceeds the 2 MiB limit.")
        request = json.loads(raw)
        with redirect_stdout(sys.stderr):
            modules = _load(request)
            result = shared.dispatch(request, modules)
        response = {"ok": True, "result": shared._json_safe(result)}
    except ExplorerInputError as exc:
        response = {"ok": False, "detail": str(exc)}
    except Exception as exc:
        response = {"ok": False, "detail": safe_detail(exc)}
    sys.stdout.write(json.dumps(response, separators=(",", ":"), allow_nan=False))
    return 0 if response["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
