"""Typed AI actions and bounded evidence for the current Strategy Explorer tab."""

from datetime import date
import json
import math
import re

SERVICE = "StrategyExplorer"
PAGES = frozenset(f"v{v}_strategy_explorer" for v in (7, 8, 9))
INSTANCE = re.compile(r"explorer_[a-f0-9]{16}_[0-9]{1,12}")
FIELD = r"[a-zA-Z][a-zA-Z0-9_]*(?:\.[a-zA-Z][a-zA-Z0-9_]*)*"
MARKET = r"[a-zA-Z0-9][a-zA-Z0-9_.:@$+-]*(?:/[a-zA-Z0-9]+:[a-zA-Z0-9]+)?"
SIDE = {"type": "string", "enum": ["long", "short"]}
PARAM = {"type": "string", "pattern": "^" + FIELD + "$", "maxLength": 128}
DATE = {"type": "string", "description": "UTC date YYYY-MM-DD", "format": "date"}
TIME = {"type": "string", "pattern": "^([01][0-9]|2[0-3]):[0-5][0-9]$"}
CANDLES = {"type": "integer", "minimum": 50, "maximum": 20000}
TOOLS = {
    "inspect_strategy_explorer": (
        "Inspect the open PB7/PB8/PB9 Explorer. Read the snapshot, available numeric/boolean parameters, "
        "orders, chart candles, current simulation fills, comparison or movie frames. Offset pages contain up to 32 rows.",
        {"view": {"type": "string", "enum": ["snapshot", "parameters", "orders", "candles", "fills", "comparison", "movie"]},
         "side": SIDE, "offset": {"type": "integer", "minimum": 0, "maximum": 20000}}, []),
    "configure_strategy_explorer": (
        "Update only the open Explorer sandbox, never a saved or live bot. Use an exact market and/or one "
        "side, parameter and value from inspect_strategy_explorer. Wait for the recalculated snapshot.",
        {"exchange": {"type": "string", "pattern": "^[a-z][a-z0-9_-]{0,39}$"},
         "coin": {"type": "string", "pattern": "^" + MARKET + "$", "maxLength": 128},
         "start_date": DATE, "start_time": TIME, "balance": {"type": "number", "exclusiveMinimum": 0, "maximum": 1e15},
         "side": SIDE, "parameter": PARAM, "value": {"anyOf": [{"type": "number"}, {"type": "boolean"}]}}, []),
    "simulate_strategy_explorer": (
        "Replay the open Explorer and return measured fills and drawdown. Optionally compare 1-4 numeric values "
        "of one inspected parameter against this baseline using temporary copies. PB7 can use local or native mode.",
        {"candles": CANDLES, "engine": {"type": "string", "enum": ["native", "local"]},
         "side": SIDE, "parameter": PARAM, "values": {"type": "array", "items": {"type": "number"}, "minItems": 1, "maxItems": 4}}, []),
    "compare_strategy_explorer": (
        "Run the Explorer's existing Compare against its stored backtest or pinned Pareto baseline. "
        "PB7 uses the selected comparison mode. Report partial coverage.",
        {"candles": CANDLES, "use_fills_range": {"type": "boolean"}, "mismatches_only": {"type": "boolean"}}, []),
    "strategy_explorer_movie": (
        "Generate a Movie Builder replay, play, pause or export_mp4 to the local Download MP4 link. "
        "Generate accepts a UTC start or a scene from the latest simulation, step_minutes, frames and side. "
        "For seven days at 15m use 672 frames. Native frames times step must be below 20000. "
        "Scenes use a new replay around the event. Export only on explicit request after generation.",
        {"operation": {"type": "string", "enum": ["generate", "play", "pause", "export_mp4"]},
         "scene": {"type": "string", "enum": ["largest_drawdown", "first_entry", "first_exit"]},
         "side": SIDE, "start_date": DATE, "start_time": TIME,
         "frames": {"type": "integer", "minimum": 10, "maximum": 2000},
         "step_minutes": {"type": "integer", "enum": [1, 5, 15, 60, 240, 1440]}}, ["operation"]),
}


def tool_specs():
    """Publish one contract for all tool-enabled providers."""
    return [{"name": name, "description": description, "effect": "ui", "versions": ["v7", "v8", "v9"],
             "schema": {"type": "object", "properties": properties, "required": required, "additionalProperties": False}}
            for name, (description, properties, required) in TOOLS.items()]


def _number(value):
    """Exclude bools, nonfinite values and oversized numeric inputs."""
    return type(value) in (int, float) and abs(value) <= 1e30 and math.isfinite(value)


def _field(value):
    """Parameter names must be safe dotted fields even in a forged receipt."""
    return (isinstance(value, str) and len(value) <= 128 and re.fullmatch(FIELD, value)
            and not re.search(r"constructor|prototype|password|token|secret|api_?key|credential|private_?key|cookie|session", value, re.I))


def bind(tool, arguments, context):
    """Derive the target from the last browser context, never from model arguments."""
    page = (context or {}).get("page_key")
    matches = [e for e in (context or {}).get("entities", []) if e.get("kind") == "strategy_explorer"]
    if (page not in PAGES or len(matches) != 1 or matches[0].get("version") != page[:2]
            or not INSTANCE.fullmatch(str(matches[0].get("name", "")))
            or {"id": tool, "entity_kind": "strategy_explorer"} not in context.get("actions", [])):
        raise ValueError("Open Strategy Explorer and enable Include page context first.")
    return {"page": page, "instance": matches[0]["name"], "arguments": arguments}


def _validate(key, value, spec):
    """Check the small supported JSON schema subset at the server boundary."""
    if key == "value":
        valid = _number(value) or isinstance(value, bool)
    elif key == "values":
        valid = isinstance(value, list) and 1 <= len(value) <= 4 and all(_number(v) for v in value)
    elif spec["type"] == "string":
        valid = (isinstance(value, str) and 0 < len(value) <= spec.get("maxLength", 128)
                 and re.fullmatch(spec.get("pattern", r".+"), value) and ".." not in value)
        if valid and key == "start_date":
            try:
                valid = date.fromisoformat(value).isoformat() == value
            except ValueError:
                valid = False
        if key == "parameter":
            valid = _field(value)
    elif spec["type"] == "boolean":
        valid = isinstance(value, bool)
    else:
        valid = (_number(value) and (spec["type"] != "integer" or type(value) is int)
                 and spec.get("minimum", 0) <= value <= spec.get("maximum", 1e15)
                 and ("exclusiveMinimum" not in spec or value > spec["exclusiveMinimum"]))
    if not valid or ("enum" in spec and value not in spec["enum"]):
        raise ValueError(f"Invalid Explorer {key}")


def action(tool, bound):
    """Build a strictly typed, ephemeral, generation-bound browser command."""
    page, instance, args = (bound.get(k) for k in ("page", "instance", "arguments"))
    if not isinstance(page, str) or page not in PAGES or not isinstance(instance, str) or not INSTANCE.fullmatch(instance):
        raise ValueError("Missing current Strategy Explorer context")
    _, fields, required = TOOLS[tool]
    if not isinstance(args, dict) or set(args) - fields.keys() or set(required) - args.keys():
        raise ValueError("Invalid Strategy Explorer arguments")
    for key, value in args.items():
        _validate(key, value, fields[key])
    if tool in {"configure_strategy_explorer", "simulate_strategy_explorer"}:
        group = {"side", "parameter", "value" if tool.startswith("configure") else "values"}
        if group.intersection(args) and not group.issubset(args):
            raise ValueError("Supply side, parameter and its value or values together")
    if tool.startswith("configure") and not args:
        raise ValueError("Choose at least one Explorer setting")
    if args.get("engine") == "local" and not page.startswith("v7"):
        raise ValueError("PB8 and PB9 require native replay")
    if tool == "strategy_explorer_movie":
        if args["operation"] != "generate" and len(args) != 1:
            raise ValueError("Only generate accepts movie settings")
        if "scene" in args and ("start_date" in args or "start_time" in args):
            raise ValueError("Choose a scene or a start time")
        if not page.startswith("v7") and args.get("frames", 0) * args.get("step_minutes", 0) >= 20000:
            raise ValueError("Native movie needs fewer than 20000 minutes")
    return {"status": "queued_for_browser", "action": tool, "ui_action": {
        "type": "page.perform_action", "target": {"page_key": page},
        "payload": {"action": tool, "entity": {"kind": "strategy_explorer", "name": instance},
                    "arguments": args}}}


# Only bounded numeric evidence, identifiers and controlled statuses may leave the tab.
NUMBERS = frozenset("""
balance price qty min max step start_ms end_ms timestamp_ms peak_ms trough_ms drawdown_fraction
long_fills short_fills total_fills first_equity last_equity entry_orders close_orders pnl fee_paid
pos_size pos_price wallet_balance wallet_exposure open high low close volume frames requested_frames
step_minutes bytes offset total candles match mismatch pb7_only b_only c_only pb7_and_b pb7_and_c
b_and_c actual_frames reference_price first_close last_close frame focus_ms entry_price close_price
""".split())
FLAGS = {"ok", "active", "available", "partial", "truncated", "download_ready", "playing", "has_baseline", "has_result"}
ENUMS = {"side": {"long", "short", "auto"}, "basis": {"wallet_balance", "strategy_equity", "unavailable"},
         "kind": {"entry", "close", "other", "candle", "frame", "fill"},
         "error": {"busy", "stale", "invalid_settings", "unavailable", "no_replay", "no_scene",
                   "no_movie", "no_comparison", "calculation_failed", "export_failed", "playback_failed"},
         "engine": {"local_simulation", "pb7_engine", "pb7_fills", "pb8_engine", "pb9_engine"}}


def validate_receipt(data, payload=None):
    """Reject untrusted paths, raw configs, free text and oversized or malformed acknowledgements."""
    def check(record, depth=0):
        """Bound nesting and validate every leaf, including variant and fill rows."""
        if not isinstance(record, dict) or depth > 3 or len(record) > 48:
            raise ValueError("Invalid Explorer evidence")
        for key, value in record.items():
            if key in NUMBERS:
                valid = _number(value)
            elif key in FLAGS:
                valid = isinstance(value, bool)
            elif key in ENUMS:
                valid = isinstance(value, str) and value in ENUMS[key]
            elif key in {"exchange", "coin"}:
                valid = isinstance(value, str) and len(value) <= 128 and re.fullmatch(MARKET, value) and ".." not in value
            elif key in {"parameter", "order_type"}:
                valid = _field(value)
            elif key == "value":
                valid = isinstance(value, bool) or _number(value)
            elif key in {"long", "short", "simulation", "movie", "comparison"}:
                check(value, depth + 1)
                continue
            elif key in {"rows", "variants"} and depth == 0 and isinstance(value, list) and len(value) <= (4 if key == "variants" else 32):
                for item in value:
                    check(item, depth + 1)
                continue
            else:
                valid = False
            if not valid:
                raise ValueError("Unsupported Explorer evidence")
    check(data)
    if not isinstance(data.get("ok"), bool) or data["ok"] == ("error" in data) or len(json.dumps(data)) > 24576:
        raise ValueError("Invalid Explorer receipt")
    if data["ok"] and payload:
        tool = payload["action"]
        args = payload["arguments"]
        if tool == "strategy_explorer_movie":
            operation = args["operation"]
            if data.get("frames", 0) <= 0 or (operation == "export_mp4" and (
                    data.get("download_ready") is not True or data.get("bytes", 0) <= 0)):
                raise ValueError("Incomplete movie receipt")
        elif tool == "simulate_strategy_explorer" and (
                "simulation" not in data or len(data.get("variants", [])) != len(args.get("values", []))):
            raise ValueError("Incomplete simulation receipt")
        elif tool == "compare_strategy_explorer" and not {"long", "short", "partial"}.issubset(data):
            raise ValueError("Incomplete comparison receipt")
    return data
