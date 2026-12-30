import asyncio

import pytest

from api import dashboard, dashboards
from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.core import pbgui_purefunc


@pytest.fixture
def service(tmp_path, monkeypatch):
    monkeypatch.setattr(pbgui_purefunc, "PBGDIR", tmp_path)
    monkeypatch.setattr(dashboards, "list_users", lambda session: {"users": ["alice", "bob"]})
    bots = [dict(user="alice", version=8, sides=["short"], strategy="ema_anchor"),
            dict(user="dual", version=7, sides=["long"], strategy="trailing_grid_v7"),
            dict(user="dual", version=9, sides=["long"], strategy="ema_anchor")]
    monkeypatch.setattr(dashboard, "ema_anchor_instances", lambda session: bots)
    return AICapabilityService(tmp_path / "capabilities")


def save(name, users, **extra):
    config = dict(rows=1, cols=2, dashboard_type_1_1="BALANCE", dashboard_balance_users_1_1=users)
    config.update(extra)
    dashboards.save_dashboard(name, config, session=object())
    return config


def load(name):
    return dashboards.get_dashboard(name, session=object())["config"]


def test_strategy_roundtrip(service):
    save("one", ["alice"])
    cell = dict(row=1, column=2, type="EMA_ANCHOR", bot="alice", version=8,
                side="short", interval="30m", mode="Both", fit="Fit all levels", coin="SOL")
    _, _, config, _ = service._prepare_dashboard_layout({"name": "one", "cells": [cell]})
    dashboards.save_dashboard("one", config, session=object())
    layout = service._get_dashboard_layout({"name": "one"})
    assert "EMA_ANCHOR" in layout["widget_types"]
    assert layout["cells"][1] == {**cell, "users": ["alice"]}
    assert layout["strategy_instances"][0]["version"] == 8
    _, _, edited, _ = service._prepare_dashboard_layout(
        {"name": "one", "cells": [{"row": 1, "column": 1, "users": ["bob"]}]})
    assert edited == {**config, "dashboard_balance_users_1_1": ["bob"]}
    for change in [dict(version=7), dict(side="long"), dict(interval="13m"), dict(users=["ALL"])]:
        with pytest.raises(AICapabilityError):
            service._prepare_dashboard_layout({"name": "one", "cells": [{**cell, **change}]})


@pytest.mark.parametrize("stale", [True, False])
def test_bulk_review(service, stale):
    first = save("a", ["alice"], dashboard_type_1_2="NONE")
    second = save("b", ["alice"], cols=1)
    save("aggregate", ["ALL"])
    save("many", ["alice", "bob"])
    save("existing", ["alice"], dashboard_type_1_2="EMA_ANCHOR")
    save("unknown", ["bob"])
    save("ambiguous", ["dual"])
    save("full", ["alice"], rows=10, cols=1, **{f"dashboard_type_{i}_1": "ORDERS" for i in range(2, 11)})

    async def review():
        owner, conversation = "a"*32, "b"*32
        result = await service._propose_dashboard_layout(owner, conversation, {"bulk_add_strategy_chart": True})
        preview = result["preview"]
        assert [c["after"]["name"] for c in preview["changes"]] == ["a", "b"]
        assert {s["name"] for s in preview["skipped"]} == {"aggregate","many","existing","unknown","ambiguous","full"}
        assert load("a") == first and load("b") == second
        proposal = service.proposals[result["proposal_id"]]
        if stale:
            save("b", ["bob"])
            with pytest.raises(AICapabilityError):
                service._execute_dashboard_layout_save(proposal)
            assert load("a") == first
            return
        applied = await service.approve(owner, proposal.id, proposal.payload_digest, conversation)
        assert applied["dashboard_names"] == ["a","b"]
        assert load("a")["dashboard_type_1_2"] == "EMA_ANCHOR"
        assert load("b")["dashboard_anchor_side_2_1"] == "short"
        assert load("b")["rows"] == 2
        assert service._execute_dashboard_layout_save(proposal)["idempotent"]
        again = await service._propose_dashboard_layout(owner, conversation, {
            "bulk_add_strategy_chart": True, "dashboard_names": ["a"]})
        assert again["status"] == "no_changes" and len(again["skipped"]) == 1

    asyncio.run(review())
