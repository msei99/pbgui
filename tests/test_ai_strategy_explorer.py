"""Offline tests for the tab-bound Strategy Explorer tools and browser receipts."""

import asyncio

import pytest

from backend.ai import ai_strategy_explorer as explorer
from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai.ai_chat import AIChatError, AIChatService


def context(version="v9", tab="a", revision=2):
    """Build the browser's minimal nonsecret Explorer context."""
    return {"page_key": version + "_strategy_explorer", "section": "analysis",
            "entities": [{"kind": "strategy_explorer", "version": version, "name": f"explorer_{tab * 16}_{revision}"}],
            "actions": [{"id": tool, "entity_kind": "strategy_explorer"} for tool in explorer.TOOLS]}


@pytest.mark.parametrize("tool,arguments", [
    ("inspect_strategy_explorer", {"view": "raw"}),
    ("inspect_strategy_explorer", {"offset": True}),
    ("configure_strategy_explorer", {}),
    ("configure_strategy_explorer", {"coin": "../data"}),
    ("configure_strategy_explorer", {"start_date": "2026-02-29"}),
    ("configure_strategy_explorer", {"start_time": "24:00"}),
    ("configure_strategy_explorer", {"parameter": "risk.x", "value": 1}),
    ("configure_strategy_explorer", {"parameter": "constructor.x", "side": "long", "value": 1}),
    ("configure_strategy_explorer", {"balance": float("nan")}),
    ("simulate_strategy_explorer", {"parameter": "risk.x", "side": "short", "values": [1] * 5}),
    ("simulate_strategy_explorer", {"engine": "local"}),
    ("simulate_strategy_explorer", {"candles": 20001}),
    ("compare_strategy_explorer", {"folder": "arbitrary"}),
    ("strategy_explorer_movie", {"operation": "export_mp4", "filename": "/tmp/test"}),
    ("strategy_explorer_movie", {"operation": "play", "frames": 20}),
    ("strategy_explorer_movie", {"operation": "generate", "scene": "first_entry", "start_time": "12:30"}),
    ("strategy_explorer_movie", {"operation": "generate", "step_minutes": 60, "frames": 1000}),
])
def test_rejects_unsafe_and_inconsistent_actions(tool, arguments):
    """Untrusted model input cannot choose a file, undeclared operation or oversized replay."""
    with pytest.raises(ValueError):
        explorer.action(tool, explorer.bind(tool, arguments, context()))


@pytest.mark.parametrize("data", [
    {"ok": True, "raw": {}}, {"ok": True, "rows": [{"order_type": "password"}]},
    {"ok": False}, {"ok": True, "error": "busy"}, {"ok": True, "rows": [{}] * 33},
    {"ok": True, "movie": {"url": "blob:download"}}, {"ok": True, "balance": float("inf")},
    {"ok": True, "variants": [{"value": "private"}]}, {"ok": True, "coin": "../foo"},
])
def test_rejects_unexpected_evidence(data):
    """Reject free text, arbitrary objects and oversize receipts."""
    with pytest.raises(ValueError):
        explorer.validate_receipt(data)


def test_requires_live_context_and_dedicated_tool():
    """A prompt cannot forge an entity via generic page actions or supply its own page."""
    tool = "inspect_strategy_explorer"
    for target in ({}, dict(context(), actions=[]), dict(context(), page_key="v8_strategy_explorer")):
        with pytest.raises(AICapabilityError):
            AICapabilityService.page_arguments(tool, {}, target)
    with pytest.raises(AICapabilityError):
        AICapabilityService._perform_page_action({"page_key": "v9_strategy_explorer", "action": tool,
            "entity_kind": "strategy_explorer", "entity_name": "explorer_" + "a" * 16 + "_2"})


@pytest.mark.parametrize("version", ["v7", "v8", "v9"])
def test_explorer_round_trip(tmp_path, version):
    """Preserve the originating tab and new revision through successive calls and cancellation."""
    async def scenario():
        """Run the actual provider-independent dispatcher and acknowledgement queue."""
        service = AIChatService(tmp_path / "ai")
        owner = "a" * 32
        conversation = await service._conversation(owner, "opencode-go", "model", None)
        conversation.context = context(version)
        for index, receipt in enumerate([{"ok": True, "coin": "BTC"}, {"ok": False, "error": "stale"}, None]):
            result = await service._dispatch_page_capability(owner, conversation.id, "configure_strategy_explorer", {"coin": "BTC"})
            task = asyncio.create_task(service._capture_ui_action(owner, conversation.id, result, wait_for_browser=True))
            await asyncio.sleep(0)
            assert conversation.ui_actions and not service._restore_ui_actions(conversation.ui_actions)
            action_id = conversation.ui_actions[0]["action_id"]
            assert result["ui_action"]["payload"]["entity"]["name"].endswith(f"_{index + 2}")
            if receipt is None:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert not conversation.ui_actions
                break
            for who, target, data in [(owner, context(version, "b"), receipt), ("b" * 32, context(version), receipt),
                                      (owner, context(version), {"ok": True, "path": "invalid"})]:
                with pytest.raises(AIChatError):
                    await service.acknowledge_ui_action(who, conversation.id, action_id, target, explorer_result=data)
            await service.acknowledge_ui_action(owner, conversation.id, action_id,
                                                context(version, revision=index + 3), explorer_result=receipt)
            await task
            assert result["status"] == ("browser_acknowledged" if receipt["ok"] else "browser_failed")
            assert result["explorer"] == receipt and "ui_action" not in result
            assert not conversation.ui_actions
        await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize("tool,args,data", [
    ("strategy_explorer_movie", {"operation": "export_mp4"}, {"frames": 5, "download_ready": True}),
    ("simulate_strategy_explorer", {"values": [1]}, {"simulation": {}}),
    ("compare_strategy_explorer", {}, {"long": {}, "short": {}}),
])
def test_incomplete_receipts_do_not_confirm_success(tool, args, data):
    """A generic success flag cannot confirm an export, variant list or comparison."""
    with pytest.raises(ValueError):
        explorer.validate_receipt({"ok": True, **data}, {"action": tool, "arguments": args})
