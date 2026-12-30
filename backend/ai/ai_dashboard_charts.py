"""Strategy Chart fields and reviewed multi-dashboard additions."""
from __future__ import annotations

import copy

from backend.ai.ai_capabilities import AICapabilityError
from backend.core.file_lock import advisory_file_lock

INTERVALS = ["1m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d", "1w"]
MODES = ["Inventory", "Neutral", "Both"]
FITS = ["Fit price", "Fit all levels"]


def instances():
    from api.dashboard import ema_anchor_instances
    return [item for item in ema_anchor_instances(session=object()) if item["sides"]]


def read(config, suffix):
    def value(field, default=None):
        return config.get(f"dashboard_anchor_{field}_{suffix}", default)

    users = value("users") or []
    return dict(users=users, bot=users[0] if users else None, version=value("version"),
                side=value("side", "long"), interval=value("interval", "1m"),
                mode=value("mode", "Inventory"), coin=value("coin", ""), fit=value("fit", FITS[0]))


def write(config, suffix, cell, available):
    old = read(config, suffix)
    users = cell.get("users", [cell["bot"]] if "bot" in cell else old["users"])
    version = cell.get("version", old["version"])
    if (not isinstance(users, list) or len(users) != 1 or not isinstance(users[0], str)
            or users[0] in ("", "ALL") or cell.get("bot", users[0]) != users[0]
            or type(version) is not int or version not in (7, 8, 9)):
        raise AICapabilityError("Strategy Chart requires one bot and its runtime version")
    match = next((i for i in available if i["user"] == users[0] and i["version"] == version), None)
    if not match:
        raise AICapabilityError("Unsupported Strategy Chart instance")
    changed = (users, version) != (old["users"], old["version"])
    side = cell.get("side", match["sides"][0] if changed else old["side"])
    interval = cell.get("interval", old["interval"])
    coin = cell.get("coin", "" if changed else old["coin"])
    mode, fit = cell.get("mode", old["mode"]), cell.get("fit", old["fit"])
    if (side not in match["sides"] or interval not in INTERVALS or mode not in MODES
            or fit not in FITS or not isinstance(coin, str) or len(coin) > 64):
        raise AICapabilityError("Invalid Strategy Chart side, interval, mode, fit or coin")
    config.pop(f"dashboard_anchor_symbol_{suffix}", None)
    for field, value in dict(users=users, version=version, side=side, interval=interval,
                             coin=coin, mode=mode, fit=fit).items():
        config[f"dashboard_anchor_{field}_{suffix}"] = value


def plan_one(service, name, current, available):
    layout = service._dashboard_layout_projection(name, current)
    cells = layout["cells"]
    if any(c["type"] == "EMA_ANCHOR" for c in cells):
        return "Strategy Chart already present"
    users = {user for c in cells for user in c.get("users", [])}
    if len(users) != 1 or "ALL" in users:
        return "Multiple or ALL users" if users else "No assigned bot"
    matches = [i for i in available if i["user"] in users]
    if len(matches) != 1:
        return "Multiple supported runtimes" if matches else "No supported strategy instance"
    empty = next((c for c in cells if c["type"] == "NONE"), None)
    row, col = (empty["row"], empty["column"]) if empty else (layout["rows"] + 1, 1)
    if row > 10:
        return "No empty cell and already at maximum rows"
    prepared = copy.deepcopy(current)
    if not empty:
        if any(current.get(f"dashboard_type_{row}_{n}", "NONE") != "NONE"
               for n in range(1, layout["columns"] + 1)):
            return "Hidden widgets in next row"
        prepared["rows"] = row
    suffix = f"{row}_{col}"
    for key in list(prepared):
        if key.startswith("dashboard_anchor_") and key.endswith("_" + suffix):
            del prepared[key]
    prepared[f"dashboard_type_{suffix}"] = "EMA_ANCHOR"
    bot = matches[0]
    write(prepared, suffix, {"bot": bot["user"], "version": bot["version"]}, matches)
    return dict(name=name, row=row, column=col, added_row=not empty, dashboard=prepared,
                expected=service._digest(current))


async def propose(service, owner, conversation_id, args):
    from api import dashboards

    if args.get("bulk_add_strategy_chart") is not True or set(args) - {"bulk_add_strategy_chart", "dashboard_names"}:
        raise AICapabilityError("Use only bulk_add_strategy_chart and optional dashboard_names")
    existing = dashboards.list_dashboards(session=object())["dashboards"]
    names = args.get("dashboard_names", existing)
    if not isinstance(names, list) or any(not isinstance(n, str) or n not in existing for n in names):
        raise AICapabilityError("Invalid dashboard selection")
    available = instances()
    targets, skipped, changes = [], [], []
    for name in dict.fromkeys(names):
        current = dashboards.get_dashboard(name, session=object())["config"]
        plan = plan_one(service, name, current, available)
        if isinstance(plan, str):
            skipped.append({"name": name, "reason": plan})
            continue
        targets.append(plan)
        row, col = plan["row"], plan["column"]
        chart = read(plan["dashboard"], f"{row}_{col}")
        changes.append(dict(path=f"dashboards.item_{len(targets)}", kind="added",
                            after=dict(name=name, row=row, column=col, added_row=plan["added_row"],
                                       bot=chart["bot"], version=chart["version"], side=chart["side"],
                                       interval=chart["interval"])))
    if not targets:
        return {"status": "no_changes", "skipped": skipped, "changed_count": 0}
    preview = dict(action="save_dashboard_layout", bulk_add_strategy_chart=True,
                   changes=changes, changed_count=len(changes), skipped=skipped, may_start_immediately=False)
    return await service._create_custom_proposal(
        owner, conversation_id, "save_dashboard_layout", "Strategy Charts",
        {"chart_targets": targets}, preview, create_only=False)


def execute(service, proposal):
    """Check the entire reviewed set before writing. Retries skip completed writes."""
    from api import dashboards

    targets = proposal.config["chart_targets"]
    available = instances()
    pending = []
    with advisory_file_lock(dashboards._dashboards_dir() / ".write"):
        existing = dashboards.list_dashboards(session=object())["dashboards"]
        for item in targets:
            name = item["name"]
            if name not in existing:
                raise AICapabilityError("Dashboard removed after review")
            current = dashboards.get_dashboard(name, session=object())["config"]
            if current == item["dashboard"]:
                continue
            if service._digest(current) != item["expected"] or plan_one(service, name, current, available) != item:
                raise AICapabilityError("Dashboard or strategy changed after proposal creation")
            pending.append(item)
        for item in pending:
            dashboards.save_dashboard(item["name"], item["dashboard"], session=object())
    return dict(proposal_id=proposal.id, status="executed", action="save_dashboard_layout",
                dashboard_names=[t["name"] for t in targets], idempotent=not pending)
