"""Offline contract tests for PBGui AI capabilities and proposals."""

from __future__ import annotations

import asyncio
import copy
from contextlib import nullcontext
import json
from pathlib import Path
import time

import pytest

from backend.ai import ai_capabilities
from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService, restart_block_reason


@pytest.mark.parametrize("existing", [False, True])
def test_optimizer_save_generates_reviewable_holdout_metadata(tmp_path, monkeypatch, existing):
    """Fresh and existing proposals save generated provenance without relaxing pbgui protection."""
    from backend.optimize.scenario_templates import generate_scenario_template
    parameters = {"template": "walk_forward", "start_date": "2025-01-01", "end_date": "2026-06-01",
                  "window_days": 90, "stride_days": 90, "training_windows": 4, "holdout_windows": 1}
    expected = generate_scenario_template(parameters)
    current = {"pbgui": {"note": "preserve"}, "optimize": {}} if existing else None
    monkeypatch.setattr(ai_capabilities, "load_ini_section", lambda section: {})

    async def scenario():
        """Inspect the immutable approval payload before any native save executes."""
        service = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(service, "_current_pb8_bundle", lambda name: (copy.deepcopy(current), {}, "digest" if existing else None))
        monkeypatch.setattr(service, "_validate_pb8_config", lambda name, config: copy.deepcopy(config))
        monkeypatch.setattr(service, "_queue_preview", lambda config, overrides: {})
        config = {"backtest": {}, "optimize": {}}
        result = await service._propose_pb8_optimizer_config("a" * 32, "b" * 32, {
            "name": "fresh_hype", "config": config, "action": "save", "scenario_template": parameters,
        })
        proposal = service.proposals[result["proposal_id"]]
        assert proposal.status == "awaiting_approval"
        assert proposal.config["pbgui"]["scenario_template"] == expected["provenance"]
        assert proposal.config["backtest"]["scenarios"] == expected["training_scenarios"]
        assert len(expected["training_scenarios"]) == 4 and len(expected["holdout_scenarios"]) == 1
        assert not any(row in proposal.config["backtest"]["scenarios"] for row in expected["holdout_scenarios"])
        assert any(row["path"].startswith("scenario_template") for row in result["preview"]["changes"])
        assert config == {"backtest": {}, "optimize": {}}
        if existing:
            assert proposal.config["pbgui"]["note"] == "preserve"
        second = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(second, "_current_pb8_bundle", lambda name: (copy.deepcopy(current), {}, "digest" if existing else None))
        monkeypatch.setattr(second, "_queue_preview", lambda config, overrides: {})
        restored = await second.list_proposals("a" * 32, "b" * 32)
        assert restored[0]["payload_digest"] == proposal.payload_digest
        assert second.proposals[result["proposal_id"]].config["pbgui"]["scenario_template"] == expected["provenance"]
        assert any(row["path"].startswith("scenario_template") for row in restored[0]["preview"]["changes"])
        await second.shutdown()
        with pytest.raises(AICapabilityError, match="runtime metadata"):
            await service._propose_pb8_optimizer_config("a" * 32, "c" * 32, {
                "name": "unsafe", "config": {"pbgui": {"scenario_template": expected["provenance"]}},
            })
        await service.shutdown()

    asyncio.run(scenario())


def test_candle_inventory_reads_native_dates_and_excludes_paths(tmp_path, monkeypatch):
    """Read real inventory projections, normalize symbols and distinguish missing data."""
    from api import market_data
    calls = []

    def inventory(exchange, view):
        """Supply synthetic native rows without touching market files or caches."""
        calls.append((exchange, view))
        if exchange == "bybit":
            return []
        return [{"coin": "HYPE_USDC:USDC", "oldest_day": "2024-12-14", "newest_day": "2026-09-27",
                 "n_days": 650, "coverage_pct": 97.5, "missing_days_count": 5,
                 "path": "/private/runtime", "unrelated_secret": "do not expose"},
                {"coin": "HYPE_USDC:USDC", "store": "dataset", "oldest_day": "2019-01-01", "newest_day": "2026-12-01"},
                {"coin": "BTC_USDC:USDC", "oldest_day": "2020-01-01", "newest_day": "2026-10-01"}]

    monkeypatch.setattr(market_data, "_collect_inventory_rows", inventory)

    async def scenario():
        """Use the provider dispatch path, including the analysis-only read boundary."""
        service = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(service, "analysis_only", lambda owner, chat: True)
        result = await service.dispatch("owner", "chat", "get_candle_inventory", {
            "exchanges": ["hyperliquid", "bybit"], "coins": ["hype"],
        })
        hl, bybit = result["results"]
        assert hl["start_date"] == "2024-12-14"
        assert hl["end_date"] == "2026-09-27"
        assert hl["available"]
        assert len(hl["datasets"]) == 4
        assert hl["datasets"][0]["coverage_pct"] == 97.5
        assert hl["datasets"][0]["missing_days_count"] == 5
        assert not bybit["available"]
        assert bybit["start_date"] is None and bybit["end_date"] is None
        assert calls == [("hyperliquid", "1m"), ("hyperliquid", "1m_api"), ("hyperliquid", "pb8_cache"), ("hyperliquid", "pb9_cache"),
                         ("bybit", "1m"), ("bybit", "pb8_cache"), ("bybit", "pb9_cache")]
        assert "private" not in json.dumps(result) and "unrelated_secret" not in json.dumps(result)
        await service.shutdown()

    asyncio.run(scenario())


def test_candle_inventory_finds_coins_stored_only_by_pb9(tmp_path, monkeypatch):
    """Real PB9 raw candles count as history; its prepared dataset alone does not."""
    from api import market_data
    from backend.market import passivbot_cache_inventory as caches
    from tests.market_data.passivbot_cache_files import ms, write_dataset, write_live, write_store

    root = tmp_path / "pb9"
    write_live(root, "bybit", "1h", "HYPE_USDT:USDT", "2026-01-02", range(24))
    write_store(root, "bybit", "HYPE/USDT:USDT", 2026, 1, [*range(10), *range(20, 30)])
    write_dataset(root, "bybit__SOL__x__abc", {"SOL": {}, "HYPE": {}}, ms(2025, 1, 1), 100)
    monkeypatch.setattr(caches, "_get_pb8_root_dir", lambda: None)
    monkeypatch.setattr(caches, "_get_pb9_root_dir", lambda: root)
    native = market_data._collect_inventory_rows
    monkeypatch.setattr(market_data, "_collect_inventory_rows",
                        lambda exchange, view: [] if view == "1m" else native(exchange, view))

    service = AICapabilityService(tmp_path / "capabilities")
    hype, sol = service._get_candle_inventory({"exchanges": ["bybit"], "coins": ["HYPE", "SOL"]})["results"]

    assert hype["available"] and (hype["start_date"], hype["end_date"]) == ("2026-01-01", "2026-01-02")
    assert [(row["source"], row["store"], row["timeframe"], row["status"]) for row in hype["datasets"]] == [
        ("pb9_cache", "live", "1h", "ok"), ("pb9_cache", "store", "1m", "gaps")]
    assert not sol["available"] and sol["datasets"] == []


@pytest.mark.parametrize("arguments", [
    {"exchanges": ["../bybit"], "coins": ["HYPE"]},
    {"exchanges": ["bybit"], "coins": ["../HYPE"]},
    {"exchanges": ["bybit"], "coins": ["HYPE\x00"]},
    {"exchanges": [], "coins": ["HYPE"]},
    {"exchanges": ["bybit"], "coins": ["HYPE"] * 21},
])
def test_candle_inventory_rejects_invalid_identifiers_before_read(tmp_path, monkeypatch, arguments):
    """Invalid external identifiers never reach inventory or filesystem helpers."""
    from api import market_data

    def unexpected_read(*args):
        """Fail if an invalid request gets as far as storage."""
        pytest.fail("Invalid request reached inventory")

    monkeypatch.setattr(market_data, "_collect_inventory_rows", unexpected_read)
    service = AICapabilityService(tmp_path / "capabilities")
    with pytest.raises(AICapabilityError):
        service._get_candle_inventory(arguments)


def test_pb8_patch_migrates_legacy_source_without_writing_it(tmp_path, monkeypatch):
    """Proposal snapshots migrate legacy HSL and keep stable conflict digests."""
    from api import optimize_v8
    from backend.pb8 import pb8_config

    source = tmp_path / "config.json"
    original = '{"legacy_hsl": true}'
    source.write_text(original)
    migrated = {"config_version": "v8.6.0", "optimize": {"iters": 20}}
    calls = []

    def strict_loader(path):
        """Simulate the native rejection of the still-unsaved legacy file."""
        assert path == source
        raise pb8_config.PB8ConfigurationError("use passivbot tool migrate-hsl")

    def migrate(operation, **kwargs):
        """Return the editor's native migration without touching the source."""
        calls.append(operation)
        assert kwargs["config_path"] == str(source)
        return {"config": copy.deepcopy(migrated), "hsl_migration_required": True}

    monkeypatch.setattr(optimize_v8, "_config_lock", nullcontext)
    monkeypatch.setattr(optimize_v8, "_config_file", lambda name: source)
    monkeypatch.setattr(optimize_v8, "_config_dir", lambda name: tmp_path)
    monkeypatch.setattr(optimize_v8, "load_pb8_config", strict_loader)
    monkeypatch.setattr(pb8_config, "_call_migration_helper", migrate)
    monkeypatch.setattr(optimize_v8, "_load_override_payloads", lambda config, directory: {})

    async def scenario():
        """Exercise patch preparation and repeated approval conflict snapshots."""
        service = AICapabilityService(tmp_path / "capabilities")
        first = service._current_pb8_bundle("legacy")
        assert first[0] == migrated
        assert service._current_pb8_bundle("legacy")[2] == first[2]
        captured = {}

        async def create(owner, conversation, action, name, config):
            """Capture a proposal without approval or runtime mutation."""
            captured.update(config)
            return {"proposal_id": "a" * 32}

        monkeypatch.setattr(service, "_validate_pb8_config", lambda name, config: config)
        monkeypatch.setattr(service, "_create_proposal", create)
        await service._propose_pb8_config_patch("owner", "chat", {
            "name": "legacy",
            "operations": [{"op": "replace", "path": "/optimize/iters", "value": 30}],
        })
        assert captured == {**migrated, "optimize": {"iters": 30}}
        migrated["optimize"]["iters"] = 40
        assert service._current_pb8_bundle("legacy")[2] != first[2]
        assert source.read_text() == original
        assert calls == ["load_hsl_editor"] * 4
        await service.shutdown()

    asyncio.run(scenario())


def test_registry_hides_jev_for_owner_without_openrouter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Owner-scoped discovery must not advertise an unusable Jev proposal."""
    from backend.ai import ai_chat

    service = AICapabilityService(tmp_path / "capabilities")
    service._runtime_fingerprints = lambda: {
        "v7": {"installed": True}, "v8": {"installed": True},
    }

    class FakeChat:
        """Expose a changing OpenRouter connection without a live provider."""

        class Credentials:
            """Return the test owner's connection state."""

            connected = False

            def openrouter_configured(self, owner: str) -> bool:
                """Match the exact owner under test."""
                assert owner == "owner"
                return self.connected

        credentials = Credentials()

    fake_chat = FakeChat()
    monkeypatch.setattr(ai_chat, "get_ai_chat_service", lambda: fake_chat)
    names = lambda: {item["name"] for item in service.capability_registry("owner")["capabilities"]}
    assert "propose_jev_optimizer_analysis" not in names()
    fake_chat.credentials.connected = True
    assert "propose_jev_optimizer_analysis" in names()


def test_tool_catalog_separates_reads_from_proposals(tmp_path: Path) -> None:
    """The initial catalog should expose no direct mutation function."""
    service = AICapabilityService(tmp_path / "capabilities")
    service._runtime_fingerprints = lambda: {
        "v7": {"installed": True},
        "v8": {"installed": True},
    }
    names = {item["function"]["name"] for item in service.chat_completion_tools()}
    response_names = {item["name"] for item in service.responses_tools()}
    message_names = {item["name"] for item in service.messages_tools()}

    assert {
        "read_pbgui_support_evidence",
        "get_github_support_status",
        "propose_github_issue",
        "get_pb9_ai_loop_configs",
        "get_pb9_ai_loop_runs",
        "get_pb9_ai_loop_confirmation_preview",
        "propose_pb9_ai_loop_confirmation",
        "read_pb9_ai_loop_log",
        "propose_pb9_ai_loop_config",
        "propose_pb9_ai_loop_run",
        "propose_pb9_ai_loop_gpu_replacement",
        "propose_pb9_optimizer_config",
        "get_ai_loop_configs",
        "get_ai_loop_runs",
        "get_ai_loop_confirmation_preview",
        "propose_ai_loop_confirmation",
        "read_ai_loop_log",
        "get_vast_preferences",
        "get_vast_host_action_status",
        "get_candle_inventory",
        "get_local_ohlcv_candles",
        "propose_market_data_download",
        "get_market_data_download",
        "get_coin_refresh_settings",
        "propose_coin_refresh_settings",
        "propose_start_pb9_backtest",
        "get_pb9_backtest_job",
        "read_pb9_backtest_log",
        "get_pb9_backtest_readiness",
        "get_vps_deploy_diagnostics",
        "list_bot_logs",
        "read_bot_log",
        "propose_ai_loop_config",
        "propose_ai_loop_run",
        "propose_ai_loop_gpu_replacement",
        "propose_vast_preferences",
        "propose_vast_host_block",
        "get_capability_registry",
        "list_optimizer_queue",
        "get_vast_optimizer_job",
        "list_vast_optimizer_jobs",
        "list_optimizer_configs",
        "get_optimizer_config",
        "list_run_configs",
        "get_run_config",
        "list_backtest_configs",
        "get_backtest_config",
        "get_backtest_result_config",
        "get_optimizer_metadata",
        "preview_pb8_scenario_template",
        "preview_optimizer_scenario_template",
        "list_optimizer_runs",
        "list_pb8_optimizer_queue",
        "list_backtests",
        "get_optimizer_run_analysis",
        "rank_optimizer_run_candidates",
        "get_pareto_candidate",
        "select_pareto_candidates",
        "select_backtest_results",
        "prepare_pb9_backtest_drafts",
        "perform_page_action",
        "inspect_strategy_explorer",
        "configure_strategy_explorer",
        "simulate_strategy_explorer",
        "compare_strategy_explorer",
        "strategy_explorer_movie",
        "present_user_choices",
        "get_backtest_projection",
        "list_dashboard_templates",
        "get_dashboard_layout",
        "get_live_daily_income",
        "list_config_drafts",
        "get_config_draft",
        "create_config_draft",
        "update_config_draft",
        "propose_pb8_optimizer_config",
        "propose_pb8_config_patch",
        "propose_queue_pb8_config",
        "propose_start_pb8_optimizer_queue",
        "propose_vast_optimizer_run",
        "propose_pareto_backtests",
        "propose_pb9_training_baseline",
        "get_pb9_training_baseline",
        "propose_ai_migration",
        "propose_pb9_strategy_study",
        "get_pb9_strategy_study",
        "get_pb9_holdout_experiment",
        "propose_pb9_backtest_variants",
        "propose_backtest_from_result",
        "propose_dashboard_from_template",
        "propose_dashboard_layout",
        "propose_jev_optimizer_analysis",
        "propose_web_research",
        "propose_reviewed_config_change",
        "list_research_results",
        "read_research_result",
        "propose_research_jev_analysis",
        "propose_python_analysis",
        "propose_optimizer_run_python_analysis",
        "propose_ohlcv_python_analysis",
        "propose_workspace_python_analysis",
        "get_python_analysis_result",
        "get_passivbot_installations",
        "read_pbgui_help_topic",
        "search_pbgui_help",
        "search_passivbot_docs",
        "search_passivbot_source",
        "read_passivbot_source",
    } == names
    assert response_names == names
    assert message_names == names
    assert all("parameters" in item for item in service.responses_tools())
    assert all("input_schema" in item for item in service.messages_tools())
    python_tool = next(
        item for item in service.responses_tools() if item["name"] == "propose_python_analysis"
    )
    assert python_tool["parameters"]["properties"]["input_data"]["type"] == "object"
    assert python_tool["parameters"]["properties"]["input_data"] != {}
    assert python_tool["strict"] is False
    assert not any(name.startswith(("save_", "queue_", "delete_", "start_")) for name in names)

    pareto_backtests = next(
        item for item in service.responses_tools() if item["name"] == "propose_pareto_backtests"
    )
    assert pareto_backtests["parameters"]["properties"]["version"]["enum"] == ["v8", "v9"]
    assert pareto_backtests["parameters"]["properties"]["validation_mode"]["enum"] == [
        "configured",
        "holdout",
        "full_timerange",
        "holdout_and_full_timerange",
        "configured_and_holdout_and_full_timerange",
    ]
    assert pareto_backtests["parameters"]["properties"]["candidate_resources"]["maxItems"] == 1000
    pareto_selection = next(
        item for item in service.responses_tools() if item["name"] == "select_pareto_candidates"
    )
    assert pareto_selection["parameters"]["properties"]["candidate_resources"]["maxItems"] == 1000
    backtest_list = next(
        item for item in service.responses_tools() if item["name"] == "list_backtests"
    )
    assert backtest_list["parameters"]["properties"]["limit"]["maximum"] == 100
    assert backtest_list["parameters"]["properties"]["limit"]["minimum"] == 0
    assert backtest_list["parameters"]["properties"]["offset"]["maximum"] == 5000
    assert backtest_list["parameters"]["properties"]["name"]["maxLength"] == 128
    backtest_selection = next(
        item for item in service.responses_tools() if item["name"] == "select_backtest_results"
    )
    assert backtest_selection["parameters"]["properties"]["resources"]["minItems"] == 1
    assert backtest_selection["parameters"]["properties"]["mode"]["enum"] == ["replace", "add"]
    assert "exchanges" not in pareto_backtests["parameters"]["required"]


def test_ai_executes_holdout_and_full_timerange_as_standalone_jobs(monkeypatch) -> None:
    """Approved combined validation queues immutable Holdout and continuous full-range jobs."""
    from api import backtest_v8

    queued = []

    def add_to_queue(body, session):
        queued.append(copy.deepcopy(body))
        return {"filename": f"job-{len(queued)}"}

    monkeypatch.setattr(backtest_v8, "add_to_queue", add_to_queue)
    source = {
        "backtest": {
            "start_date": "2024-01-01",
            "end_date": "2026-08-30",
            "exchanges": ["hyperliquid"],
            "suite_enabled": True,
            "scenarios": [{"label": "train_01"}],
            "reducer": {"default": "median"},
        },
        "pbgui": {"scenario_template": {"template": "sweep_cycles"}},
        "bot": {"long": {"risk": {"n_positions": 1}}},
    }
    proposal = ai_capabilities.ActionProposal(
        id="proposal",
        owner="a" * 32,
        conversation_id="b" * 32,
        action="queue_backtests",
        name="candidate",
        config={
            "validation_mode": "holdout_and_full_timerange",
            "candidates": [{
                "name": "candidate",
                "config": source,
                "override_configs": {"HYPE.json": {"bot": {}}},
                "validation_periods": [
                    {"label": "holdout_01", "start_date": "2026-06-01", "end_date": "2026-08-30"},
                    {"label": "full_timerange", "start_date": "2024-01-01", "end_date": "2026-08-30"},
                ],
            }],
            "exchanges": [],
        },
        expected_digest=None,
        create_only=False,
        preview={},
        payload_digest="digest",
    )

    result = AICapabilityService._execute_pareto_backtests(proposal)

    assert result["queued_count"] == 2
    assert [item["name"] for item in queued] == ["candidate_holdout_01", "candidate_full_timerange"]
    assert queued[0]["config"]["backtest"]["start_date"] == "2026-06-01"
    assert queued[1]["config"]["backtest"]["start_date"] == "2024-01-01"
    assert all("suite_enabled" not in item["config"]["backtest"] for item in queued)
    assert all("scenarios" not in item["config"]["backtest"] for item in queued)
    assert all("scenario_template" not in item["config"]["pbgui"] for item in queued)
    assert source["backtest"]["suite_enabled"] is True


def test_ai_executes_configured_holdout_and_full_range_as_one_compare_group(monkeypatch) -> None:
    """One approval queues every requested package and marks the exact batch for Compare."""
    from api import backtest_v8

    queued = []

    def add_to_queue(body, session):
        queued.append(copy.deepcopy(body))
        return {"filename": f"job-{len(queued)}"}

    monkeypatch.setattr(backtest_v8, "add_to_queue", add_to_queue)
    proposal = ai_capabilities.ActionProposal(
        id="proposal",
        owner="a" * 32,
        conversation_id="b" * 32,
        action="queue_backtests",
        name="candidate",
        config={
            "validation_mode": "configured_and_holdout_and_full_timerange",
            "candidates": [{
                "name": "candidate",
                "config": {
                    "backtest": {
                        "start_date": "2024-01-01",
                        "end_date": "2026-08-30",
                        "exchanges": ["hyperliquid"],
                    }
                },
                "override_configs": {},
                "validation_periods": [
                    {"label": "holdout_01", "start_date": "2026-06-01", "end_date": "2026-08-30"},
                    {"label": "full_timerange", "start_date": "2024-01-01", "end_date": "2026-08-30"},
                ],
            }],
            "exchanges": ["binance", "bybit"],
        },
        expected_digest=None,
        create_only=False,
        preview={},
        payload_digest="digest",
    )

    result = AICapabilityService._execute_pareto_backtests(proposal)

    assert result["queued_count"] == 4
    assert result["compare_after_completion"] is True
    assert [item["filename"] for item in result["queued"]] == ["job-1", "job-2", "job-3", "job-4"]
    assert [item["config"]["backtest"]["exchanges"] for item in queued[:2]] == [["binance"], ["bybit"]]
    assert [item["name"] for item in queued[2:]] == ["candidate_holdout_01", "candidate_full_timerange"]
    assert [item["operation_id"] for item in queued] == [
        "proposal_0_configured_0",
        "proposal_0_configured_1",
        "proposal_0_validation_0",
        "proposal_0_validation_1",
    ]


def test_ai_proposes_holdout_and_full_timerange_from_sweep_sidecar(
    tmp_path: Path, monkeypatch
) -> None:
    """Combined validation proposals bind Holdout dates and original candidate dates before approval."""
    from api import backtest_v8, optimize_v8

    service = AICapabilityService(tmp_path / "capabilities")
    captured = {}
    candidate_path = str(tmp_path / "result" / "pareto" / "candidate.json")
    monkeypatch.setattr(service, "_resource_uri", lambda value, kind, version: str(value))
    monkeypatch.setattr(
        service,
        "_resolve_listed_resource",
        lambda kind, version, resource: {"path": str(tmp_path / "result"), "name": "run"},
    )
    monkeypatch.setattr(service, "_virtual_uri", lambda kind, version, path: "candidate-resource")
    monkeypatch.setattr(
        optimize_v8,
        "list_paretos",
        lambda *args, **kwargs: {"paretos": [{"path": candidate_path, "name": "candidate"}]},
    )
    monkeypatch.setattr(
        optimize_v8,
        "get_pareto_file",
        lambda *args, **kwargs: {
            "config": {
                "backtest": {
                    "start_date": "2024-01-01",
                    "end_date": "2026-08-30",
                    "exchanges": ["hyperliquid"],
                }
            },
            "override_configs": {},
            "sweep_cycles": {
                "holdout_scenarios": [{
                    "label": "holdout_01",
                    "start_date": "2026-06-01",
                    "end_date": "2026-08-30",
                }]
            },
        },
    )
    monkeypatch.setattr(backtest_v8, "get_settings", lambda session: {"exchange_options": ["hyperliquid"], "autostart": False})

    async def create_proposal(owner, conversation_id, action, name, payload, preview):
        captured.update(payload=payload, preview=preview)
        return {"proposal_id": "proposal", "status": "awaiting_approval", "preview": preview}

    monkeypatch.setattr(service, "_create_custom_proposal", create_proposal)

    result = asyncio.run(service._propose_pareto_backtests(
        "a" * 32,
        "b" * 32,
        {
            "version": "v8",
            "run_resource": "run-resource",
            "candidate_resources": ["candidate-resource"],
            "validation_mode": "holdout_and_full_timerange",
        },
    ))

    periods = captured["payload"]["candidates"][0]["validation_periods"]
    assert [period["label"] for period in periods] == ["holdout_01", "full_timerange"]
    assert periods[1] == {
        "label": "full_timerange",
        "start_date": "2024-01-01",
        "end_date": "2026-08-30",
    }
    assert captured["preview"]["job_count"] == 2
    assert captured["preview"]["validation_mode"] == "holdout_and_full_timerange"
    assert result["status"] == "awaiting_approval"

    monkeypatch.setattr(
        optimize_v8,
        "get_pareto_file",
        lambda *args, **kwargs: {
            "config": {
                "backtest": {
                    "start_date": "2024-01-01",
                    "end_date": "2026-08-30",
                    "exchanges": ["hyperliquid"],
                }
            },
            "override_configs": {},
            "sweep_cycles": {"holdout_scenarios": []},
        },
    )
    captured.clear()
    asyncio.run(service._propose_pareto_backtests(
        "a" * 32,
        "b" * 32,
        {
            "version": "v8",
            "run_resource": "run-resource",
            "candidate_resources": ["candidate-resource"],
            "validation_mode": "holdout_and_full_timerange",
        },
    ))

    assert captured["payload"]["candidates"][0]["validation_periods"] == [{
        "label": "full_timerange",
        "start_date": "2024-01-01",
        "end_date": "2026-08-30",
    }]
    assert captured["preview"]["job_count"] == 1


def test_ai_pareto_backtest_proposal_accepts_exactly_1000_jobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The advertised 1000-job contract must be accepted rather than reduced to 100."""
    from api import backtest_v8, optimize_v8

    service = AICapabilityService(tmp_path / "capabilities")
    resources = [f"candidate-{index}" for index in range(1000)]
    captured = {}
    monkeypatch.setattr(service, "_resource_uri", lambda value, kind, version: str(value))
    monkeypatch.setattr(
        service,
        "_resolve_listed_resource",
        lambda kind, version, resource: {"path": "optimizer-run", "name": "run"},
    )
    monkeypatch.setattr(service, "_virtual_uri", lambda kind, version, path: str(path))
    monkeypatch.setattr(
        optimize_v8,
        "list_paretos",
        lambda *args, **kwargs: {
            "paretos": [{"path": resource, "name": resource} for resource in resources]
        },
    )
    monkeypatch.setattr(
        optimize_v8,
        "get_pareto_file",
        lambda *args, **kwargs: {
            "config": {"backtest": {"exchanges": ["hyperliquid"]}},
            "override_configs": {},
        },
    )
    monkeypatch.setattr(
        backtest_v8,
        "get_settings",
        lambda session: {"exchange_options": ["hyperliquid"], "autostart": False},
    )

    async def create_proposal(owner, conversation_id, action, name, payload, preview):
        captured.update(payload=payload, preview=preview)
        return {"proposal_id": "proposal", "status": "awaiting_approval", "preview": preview}

    monkeypatch.setattr(service, "_create_custom_proposal", create_proposal)
    result = asyncio.run(service._propose_pareto_backtests(
        "a" * 32,
        "b" * 32,
        {
            "version": "v8",
            "run_resource": "run-resource",
            "candidate_resources": resources,
            "exchanges": ["hyperliquid"],
            "validation_mode": "configured",
        },
    ))

    assert result["status"] == "awaiting_approval"
    assert captured["preview"]["job_count"] == 1000
    assert len(captured["payload"]["candidates"]) == 1000
    service._require_bounded_result(result)

    with pytest.raises(AICapabilityError, match="between 1 and 1000"):
        asyncio.run(service._propose_pareto_backtests(
            "a" * 32,
            "b" * 32,
            {
                "version": "v8",
                "run_resource": "run-resource",
                "candidate_resources": [*resources, "candidate-1000"],
                "exchanges": ["hyperliquid"],
            },
        ))


def test_passivbot_installations_return_exact_commits_without_local_paths(
    tmp_path: Path, monkeypatch
) -> None:
    """Models should identify installed checkouts without receiving filesystem locations."""
    service = AICapabilityService(tmp_path / "capabilities")

    monkeypatch.setattr(service, "_passivbot_root", lambda version: tmp_path / version)
    monkeypatch.setattr(
        service,
        "_passivbot_git_info",
        lambda root: (
            root.name[-1] * 40,
            "https://github.com/enarjord/passivbot",
        ),
    )
    monkeypatch.setattr(
        service,
        "_runtime_fingerprint",
        lambda version: {
            "installed": True,
            "commit": version[-1] * 40,
            "dirty": False,
            "state_digest": "",
        },
    )

    result = service._get_passivbot_installations({})

    assert result["installations"][0] == {
        "version": "v7",
        "installed": True,
        "commit": "7" * 40,
        "dirty": False,
        "runtime_fingerprint": "7" * 40,
        "official_source_url": "https://github.com/enarjord/passivbot/tree/" + "7" * 40,
    }
    assert result["installations"][1]["commit"] == "8" * 40
    assert result["installations"][2]["version"] == "v9"
    assert result["installations"][2]["commit"] == "9" * 40
    assert str(tmp_path) not in str(result)


def test_model_visible_config_removes_secrets_and_host_paths() -> None:
    """Config context must retain strategy data while removing secrets and paths."""
    config = {
        "backtest": {"base_dir": "/private", "start_date": "2024-01-01"},
        "api_key": "secret",
        "bot": {"long": {"risk": {"n_positions": 3}}},
        "pbgui": {"version": 1},
    }

    sanitized = AICapabilityService._sanitize_config(config)

    assert sanitized == {
        "backtest": {"start_date": "2024-01-01"},
        "bot": {"long": {"risk": {"n_positions": 3}}},
    }


@pytest.mark.parametrize("key", ["api_key", "password", "private_key", "token", "base_dir"])
def test_proposal_diff_redacts_sensitive_leaf_values(key: str) -> None:
    """Old and new secret/path values must never enter model or browser proposal context."""
    changes = AICapabilityService._changed_entries({key: "before-secret"}, {key: "after-secret"})

    assert changes == [
        {"path": key, "kind": "changed", "before": "[redacted]", "after": "[redacted]"}
    ]
    assert "secret" not in str(changes)


def test_proposal_diff_omits_unchanged_sensitive_values() -> None:
    """Equal protected values must not appear as meaningless redacted changes."""
    assert AICapabilityService._changed_entries(
        {"base_dir": "/same/path"}, {"base_dir": "/same/path"}
    ) == []


def test_codex_catalog_surfaces_model_authored_choices_and_jev(
    tmp_path: Path,
) -> None:
    """ChatGPT sees both decision aids early while retaining the complete tool catalog."""
    service = AICapabilityService(tmp_path / "capabilities")
    catalog = service.codex_dynamic_tools()
    names = [tool["name"] for tool in catalog[0]["tools"]]

    assert names[:2] == ["present_user_choices", "propose_jev_optimizer_analysis"]
    assert set(names) == {spec["name"] for spec in service._tool_specs()}
    assert "model can present its own" in catalog[0]["description"]


def test_quick_reply_capability_returns_typed_clickable_choices() -> None:
    """Clarifications should use bounded browser actions instead of long free-text questionnaires."""
    result = AICapabilityService._present_user_choices(
        {
            "question": "Which risk profile should I use?",
            "choices": [
                {"label": "Balanced", "value": "Use the balanced preset."},
                {"label": "Stability first", "value": "Use the stability-first preset."},
            ],
        }
    )

    assert result["status"] == "waiting_for_user_choice"
    assert result["ui_action"]["type"] == "chat.quick_replies"
    assert result["ui_action"]["payload"]["choices"][0]["label"] == "Balanced"


def test_backtest_compare_capability_resolves_exact_resources_without_paths(
    tmp_path: Path, monkeypatch
) -> None:
    """Backtest Compare should emit exact safe selectors and never browser-visible host paths."""
    service = AICapabilityService(tmp_path / "capabilities")
    resources = [f"pbgui://backtest/v8/{value * 32}" for value in ("a", "b")]
    items = {
        resources[0]: {
            "path": "/private/result-a",
            "config_name": "grid",
            "result_name": "candidate-a",
            "exchange_dir": "binance",
            "modified": "2026-08-28T10:00:00",
        },
        resources[1]: {
            "path": "/private/result-b",
            "config_name": "martingale",
            "result_name": "candidate-b",
            "exchange_dir": "bybit",
            "modified": "2026-08-28T10:01:00",
        },
    }
    monkeypatch.setattr(service, "_resolve_listed_resource", lambda kind, version, resource: items[resource])

    result = service._select_backtest_results({"version": "v8", "resources": resources})

    assert result["status"] == "queued_for_browser"
    assert result["selected"] == 2
    assert result["ui_action"]["type"] == "backtest.compare_results"
    assert result["ui_action"]["target"] == {"page_key": "v8_backtest", "version": "v8"}
    assert result["ui_action"]["payload"]["mode"] == "replace"
    assert "private" not in json.dumps(result)
    assert result["ui_action"]["payload"]["selectors"][0]["config_name"] == "grid"
    added = service._select_backtest_results(
        {"version": "v8", "resources": [resources[0]]}
    )
    assert added["selected"] == 1
    assert added["ui_action"]["payload"]["mode"] == "add"
    with pytest.raises(AICapabilityError, match="duplicates"):
        service._select_backtest_results({"version": "v8", "resources": [resources[0], resources[0]]})
    with pytest.raises(AICapabilityError, match="selection mode"):
        service._select_backtest_results(
            {"version": "v8", "resources": resources, "mode": "append"}
        )


def test_list_backtests_can_page_or_filter_to_an_exact_holdout(tmp_path: Path, monkeypatch) -> None:
    """AI result discovery must reach holdouts beyond the first global result page."""
    from api import backtest_v8

    service = AICapabilityService(tmp_path / "capabilities")
    calls = []

    def get_results(*, name, offset, limit, session):
        calls.append({"name": name, "offset": offset, "limit": limit})
        return {
            "results": [
                {
                    "path": "/private/holdout",
                    "config_name": name or "candidate_holdout_01_20260307_180d",
                    "result_name": "2026-09-04T15_10_00",
                    "exchange_dir": "combined",
                }
            ],
            "pagination": {
                "total": 52,
                "offset": offset,
                "limit": limit,
                "returned": 1,
                "has_more": False,
                "next_offset": 52,
            },
        }

    monkeypatch.setattr(backtest_v8, "get_results", get_results)
    filtered = service._list_backtests(
        {
            "version": "v8",
            "name": "candidate_holdout_01_20260307_180d",
            "limit": 100,
        }
    )
    paged = service._list_backtests({"version": "v8", "offset": 50, "limit": 100})
    all_results = service._list_backtests({"version": "v8", "limit": 0})

    assert calls == [
        {"name": "candidate_holdout_01_20260307_180d", "offset": 0, "limit": 100},
        {"name": None, "offset": 50, "limit": 100},
        {"name": None, "offset": 0, "limit": 0},
    ]
    assert paged["pagination"]["next_offset"] == 52
    assert all_results["returned"] == 1
    assert filtered["backtests"][0]["resource"].startswith("pbgui://backtest/v8/")
    assert "private" not in json.dumps(filtered)


def test_generic_page_capability_returns_exact_browser_action() -> None:
    """Page actions should transport only an advertised action and exact visible entity."""
    result = AICapabilityService._perform_page_action(
        {
            "page_key": "v8_optimize",
            "action": "show_log",
            "entity_kind": "optimizer_queue_item",
            "entity_name": "optimize_123",
        }
    )

    assert result == {
        "status": "queued_for_browser",
        "action": "show_log",
        "ui_action": {
            "type": "page.perform_action",
            "target": {"page_key": "v8_optimize"},
            "payload": {
                "action": "show_log",
                "entity": {"kind": "optimizer_queue_item", "name": "optimize_123"},
            },
        },
    }
    with pytest.raises(AICapabilityError, match="Invalid page action"):
        AICapabilityService._perform_page_action(
            {
                "page_key": "v8_optimize",
                "action": "show log",
                "entity_kind": "optimizer_queue_item",
                "entity_name": "optimize_123",
            }
        )
    value_result = AICapabilityService._perform_page_action(
        {
            "page_key": "v8_optimize",
            "action": "set_value",
            "entity_kind": "ui_control",
            "entity_name": "control_12",
            "value": "running",
        }
    )
    assert value_result["ui_action"]["payload"]["value"] == "running"
    cross_page = AICapabilityService._perform_page_action(
        {
            "page_key": "v8_backtest",
            "action": "activate_by_label",
            "entity_kind": "ui_control_label",
            "entity_name": "Git Push",
        }
    )
    assert cross_page["ui_action"] == {
        "type": "page.perform_action",
        "target": {"page_key": "v8_backtest"},
        "payload": {
            "action": "activate_by_label",
            "entity": {"kind": "ui_control_label", "name": "Git Push"},
        },
    }


def test_proposal_diff_only_includes_changed_array_entries() -> None:
    """Proposal review should not repeat unchanged list entries."""
    before = {"metrics": ["adg", "sharpe", "drawdown"]}
    after = {"metrics": ["adg", "sharpe", "drawdown", "gain"]}

    assert AICapabilityService._changed_entries(before, after) == [
        {"path": "metrics", "kind": "added", "after": "gain"}
    ]
    assert AICapabilityService._changed_paths(before, after) == ["metrics"]


def test_proposal_diff_recurses_into_changed_array_objects() -> None:
    """Nested object changes in arrays should be shown at the changed leaf."""
    before = {"limits": [{"metric": "drawdown", "value": 0.25}, {"metric": "adg", "value": 0.1}]}
    after = {"limits": [{"metric": "drawdown", "value": 0.2}, {"metric": "adg", "value": 0.1}]}

    assert AICapabilityService._changed_entries(before, after) == [
        {"path": "limits[drawdown].value", "kind": "changed", "before": 0.25, "after": 0.2}
    ]


def test_dashboard_layout_contract_creates_and_edits_semantic_cells(tmp_path: Path, monkeypatch) -> None:
    """AI dashboard operations should map stable cell fields onto validated legacy config keys."""
    from api import dashboards

    service = AICapabilityService(tmp_path / "capabilities")
    existing = {
        "name": "portfolio",
        "rows": 2,
        "cols": 2,
        "dashboard_type_1_1": "ADG",
        "dashboard_adg_users_1_1": ["alice"],
        "dashboard_adg_period_1_1": "ALL_TIME",
        "dashboard_adg_mode_1_1": "line",
    }
    monkeypatch.setattr(dashboards, "list_dashboards", lambda session=None: {"dashboards": ["portfolio"]})
    monkeypatch.setattr(dashboards, "get_dashboard", lambda name, session=None: {"config": copy.deepcopy(existing)})
    monkeypatch.setattr(dashboards, "list_users", lambda session=None: {"users": ["alice", "bob"]})

    name, current, prepared, expected_digest = service._prepare_dashboard_layout(
        {
            "name": "portfolio",
            "create": False,
            "cells": [
                {"row": 1, "column": 1, "users": ["bob"], "period": "LAST_30_DAYS", "mode": "bar"},
                {"row": 1, "column": 2, "type": "BALANCE", "users": ["ALL"]},
            ],
        }
    )

    assert name == "portfolio"
    assert current == existing
    assert expected_digest == service._digest(existing)
    assert prepared["dashboard_adg_users_1_1"] == ["bob"]
    assert prepared["dashboard_adg_period_1_1"] == "LAST_30_DAYS"
    assert prepared["dashboard_adg_mode_1_1"] == "bar"
    assert prepared["dashboard_type_1_2"] == "BALANCE"
    assert prepared["dashboard_balance_users_1_2"] == ["ALL"]


def test_dashboard_income_layout_accepts_zero_last_n_for_chart_mode(tmp_path: Path, monkeypatch) -> None:
    """AI dashboard edits should preserve zero as the Income chart-mode value."""
    from api import dashboards

    service = AICapabilityService(tmp_path / "capabilities")
    existing = {
        "name": "portfolio",
        "rows": 1,
        "cols": 1,
        "dashboard_type_1_1": "INCOME",
        "dashboard_income_users_1_1": ["ALL"],
        "dashboard_income_period_1_1": "ALL_TIME",
        "dashboard_income_last_1_1": 10,
        "dashboard_income_filter_1_1": 0,
    }
    monkeypatch.setattr(dashboards, "list_dashboards", lambda session=None: {"dashboards": ["portfolio"]})
    monkeypatch.setattr(dashboards, "get_dashboard", lambda name, session=None: {"config": copy.deepcopy(existing)})
    monkeypatch.setattr(dashboards, "list_users", lambda session=None: {"users": []})

    _, _, prepared, _ = service._prepare_dashboard_layout(
        {
            "name": "portfolio",
            "create": False,
            "cells": [{"row": 1, "column": 1, "last_n": 0}],
        }
    )
    projection = service._dashboard_layout_projection("portfolio", prepared)
    dashboard_tool = next(
        tool for tool in service.responses_tools() if tool["name"] == "propose_dashboard_layout"
    )
    last_n_schema = dashboard_tool["parameters"]["properties"]["cells"]["items"]["properties"]["last_n"]

    assert prepared["dashboard_income_last_1_1"] == 0
    assert projection["cells"][0]["last_n"] == 0
    assert last_n_schema["minimum"] == 0
    assert "0 shows the cumulative chart" in last_n_schema["description"]
    assert last_n_schema["maximum"] == 9999
    for last_n in (1, 100, 101, 500, 9999):
        _, _, table_config, _ = service._prepare_dashboard_layout(
            {"name": "portfolio", "create": False,
             "cells": [{"row": 1, "column": 1, "last_n": last_n}]}
        )
        assert table_config["dashboard_income_last_1_1"] == last_n
        assert service._dashboard_layout_projection("portfolio", table_config)["cells"][0]["last_n"] == last_n

    existing.pop("dashboard_income_last_1_1")
    _, _, prepared_default, _ = service._prepare_dashboard_layout(
        {
            "name": "portfolio",
            "create": False,
            "cells": [{"row": 1, "column": 1, "minimum_income": 1}],
        }
    )
    assert prepared_default["dashboard_income_last_1_1"] == 0
    assert service._dashboard_layout_projection("portfolio", existing)["cells"][0]["last_n"] == 0


@pytest.mark.parametrize("last_n", [-1, 10000])
def test_dashboard_income_layout_rejects_last_n_outside_range(
    tmp_path: Path,
    monkeypatch,
    last_n: int,
) -> None:
    """AI dashboard edits should enforce the Income Last N runtime bounds."""
    from api import dashboards

    service = AICapabilityService(tmp_path / "capabilities")
    existing = {"name": "portfolio", "rows": 1, "cols": 1, "dashboard_type_1_1": "INCOME"}
    monkeypatch.setattr(dashboards, "list_dashboards", lambda session=None: {"dashboards": ["portfolio"]})
    monkeypatch.setattr(dashboards, "get_dashboard", lambda name, session=None: {"config": copy.deepcopy(existing)})
    monkeypatch.setattr(dashboards, "list_users", lambda session=None: {"users": []})

    with pytest.raises(AICapabilityError, match="outside the supported range"):
        service._prepare_dashboard_layout(
            {"name": "portfolio", "create": False, "cells": [{"row": 1, "column": 1, "last_n": last_n}]}
        )


@pytest.mark.parametrize("last_n", [-0.5, 100.9, True, "0"])
def test_dashboard_income_layout_rejects_non_integer_last_n(
    tmp_path: Path,
    monkeypatch,
    last_n: object,
) -> None:
    """AI dashboard edits should enforce the integer Last N schema at runtime."""
    from api import dashboards

    service = AICapabilityService(tmp_path / "capabilities")
    existing = {"name": "portfolio", "rows": 1, "cols": 1, "dashboard_type_1_1": "INCOME"}
    monkeypatch.setattr(dashboards, "list_dashboards", lambda session=None: {"dashboards": ["portfolio"]})
    monkeypatch.setattr(dashboards, "get_dashboard", lambda name, session=None: {"config": copy.deepcopy(existing)})
    monkeypatch.setattr(dashboards, "list_users", lambda session=None: {"users": []})

    with pytest.raises(AICapabilityError, match="last_n is invalid"):
        service._prepare_dashboard_layout(
            {"name": "portfolio", "create": False, "cells": [{"row": 1, "column": 1, "last_n": last_n}]}
        )


def test_dashboard_layout_rejects_last_n_for_non_income_widget(tmp_path: Path, monkeypatch) -> None:
    """AI dashboard edits should not persist hidden Income settings on other widgets."""
    from api import dashboards

    service = AICapabilityService(tmp_path / "capabilities")
    existing = {"name": "portfolio", "rows": 1, "cols": 1, "dashboard_type_1_1": "BALANCE"}
    monkeypatch.setattr(dashboards, "list_dashboards", lambda session=None: {"dashboards": ["portfolio"]})
    monkeypatch.setattr(dashboards, "get_dashboard", lambda name, session=None: {"config": copy.deepcopy(existing)})
    monkeypatch.setattr(dashboards, "list_users", lambda session=None: {"users": []})

    with pytest.raises(AICapabilityError, match="only valid for INCOME"):
        service._prepare_dashboard_layout(
            {"name": "portfolio", "create": False, "cells": [{"row": 1, "column": 1, "last_n": 0}]}
        )


def test_jev_optimizer_projection_pages_all_metrics_and_targets_exact_run(tmp_path: Path, monkeypatch) -> None:
    """Jev can inspect every numeric column without confusing duplicate run labels."""
    from api import optimize_v8

    service = AICapabilityService(tmp_path / "capabilities")
    run = {"path": "managed/exact-run", "result": "exact-run", "name": "backtests", "pareto_count": 26}
    monkeypatch.setattr(optimize_v8, "list_results", lambda session=None: {"results": [run]})
    resource = service._virtual_uri("optimizer-run", "v8", run["path"])
    assert service._list_optimizer_runs({"version": "v8", "limit": 10})["runs"][0]["result_id"] == "exact-run"
    monkeypatch.setattr(service, "_resolve_listed_resource", lambda kind, version, selected: run)
    requested = []

    def list_paretos(result_path, scenario, statistic, session, metrics=""):
        """Model the default and full metric projections of one managed run."""
        requested.append(metrics)
        names = ["gain", "drawdown_worst", "unusual_metric"]
        return {"meta": {"available_metrics": names}, "paretos": [
            {"path": f"managed/exact-run/pareto/{index}.json", "name": f"candidate-{index}",
             "summary": {"gain": index, "drawdown_worst": 0.2, **({"unusual_metric": index * 3} if metrics else {})}}
            for index in range(26)
        ]}

    monkeypatch.setattr(optimize_v8, "list_paretos", list_paretos)
    first = service._get_optimizer_run_analysis({"version": "v8", "resource": resource, "all_metrics": True, "offset": 0, "limit": 24})
    second = service._get_optimizer_run_analysis({"version": "v8", "resource": resource, "all_metrics": True, "offset": 24, "limit": 24})
    assert first["total"] == second["total"] == 26
    assert first["returned"] == 24 and second["returned"] == 2
    assert second["pareto"][0]["metrics"]["unusual_metric"] == 72
    assert requested[:2] == ["", "gain,drawdown_worst,unusual_metric"]
    selected = service._select_pareto_candidates({"version": "v8", "run_resource": resource,
        "candidate_resources": [second["pareto"][0]["resource"]], "mode": "replace"})
    assert selected["ui_action"]["target"]["result_id"] == "exact-run"
    assert selected["ui_action"]["payload"]["candidate_names"] == ["candidate-24"]


def test_optimizer_run_ranking_scans_every_candidate(tmp_path: Path, monkeypatch) -> None:
    """Complete-run ranking must evaluate candidates beyond the old 200-row preview limit."""
    from api import optimize_v8

    service = AICapabilityService(tmp_path / "capabilities")
    run_resource = service._virtual_uri("optimizer-run", "v8", "managed/run")
    monkeypatch.setattr(
        service,
        "_resolve_listed_resource",
        lambda kind, version, resource: {"path": "managed/run", "name": "full-run"},
    )
    monkeypatch.setattr(
        optimize_v8,
        "list_paretos",
        lambda *args, **kwargs: {
            "paretos": [
                {"path": f"managed/run/pareto/{index}.json", "name": f"candidate-{index}", "summary": {"gain": index, "drawdown": index / 1000}}
                for index in range(759)
            ]
        },
    )

    ranked = service._rank_optimizer_run_candidates(
        {
            "version": "v8",
            "resource": run_resource,
            "criteria": [
                {"metric": "gain", "direction": "max", "weight": 2},
                {"metric": "drawdown", "direction": "min", "weight": 1},
            ],
            "limit": 3,
        }
    )

    assert ranked["scanned"] == 759
    assert ranked["eligible"] == 759
    assert ranked["complete_scan"] is True
    assert len(ranked["ranked"]) == 3

    relaxed = service._rank_optimizer_run_candidates(
        {
            "version": "v8",
            "resource": run_resource,
            "criteria": [{"metric": "gain", "direction": "max", "minimum": 10_000}],
            "limit": 3,
        }
    )
    missing = service._rank_optimizer_run_candidates(
        {
            "version": "v8",
            "resource": run_resource,
            "criteria": [{"metric": "not_a_metric", "direction": "max"}],
            "limit": 3,
        }
    )

    assert relaxed["eligible"] == 0
    assert relaxed["thresholds_relaxed"] is True
    assert relaxed["required_user_clarification"] is True
    assert relaxed["ranked"] == []
    assert len(relaxed["relaxed_suggestions"]) == 3
    assert missing["ranked"] == []
    assert missing["diagnostics"]["required_next_tool"] == "propose_optimizer_run_python_analysis"


def test_proposal_diff_matches_reordered_array_objects_by_identity() -> None:
    """Scoring changes should describe metrics instead of unrelated array indexes."""
    before = {"scoring": [{"metric": "adg", "goal": "max"}, {"metric": "drawdown", "goal": "max"}]}
    after = {"scoring": [{"metric": "drawdown", "goal": "min"}, {"metric": "sortino", "goal": "max"}]}

    assert AICapabilityService._changed_entries(before, after) == [
        {
            "path": "scoring",
            "kind": "removed",
            "item": "adg",
            "before": {"metric": "adg", "goal": "max"},
        },
        {
            "path": "scoring[drawdown].goal",
            "kind": "changed",
            "before": "max",
            "after": "min",
        },
        {
            "path": "scoring",
            "kind": "added",
            "item": "sortino",
            "after": {"metric": "sortino", "goal": "max"},
        },
    ]


def test_queue_preview_binds_runtime_and_override_digests() -> None:
    """Queue approval should expose launch semantics and every sparse override digest."""
    preview = AICapabilityService._queue_preview(
        {
            "backtest": {"exchanges": ["bybit"]},
            "live": {"strategy_kind": "trailing_grid_v7"},
            "optimize": {"backend": "pymoo", "n_cpus": 4, "scoring": ["adg"]},
        },
        {"BTC.json": {"bot": {"long": {"n_positions": 2}}}},
    )

    assert preview["runtime"] == {
        "mode": "fresh",
        "source_name": "",
        "fine_tune": None,
        "polish": None,
        "backend": "pymoo",
        "n_cpus": 4,
        "exchanges": ["bybit"],
        "strategy": "trailing_grid_v7",
        "scoring": ["adg"],
    }
    assert preview["override_files"][0]["name"] == "BTC.json"
    assert preview["override_files"][0]["digest"].startswith("sha256:")


def test_proposal_requires_owner_and_explicit_approval(tmp_path: Path, monkeypatch) -> None:
    """Creating a proposal must not execute it and only its owner may approve it."""
    async def scenario() -> None:
        service = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(service, "_current_pb8_bundle", lambda name: (None, {}, None))
        executed = []
        monkeypatch.setattr(
            service,
            "_execute_proposal",
            lambda proposal: executed.append(proposal.id)
            or {"proposal_id": proposal.id, "status": "executed", "action": proposal.action},
        )

        created = await service._create_proposal(
            "a" * 32,
            "c" * 32,
            "save",
            "ai_test",
            {"config_version": "v8.0.0"},
        )

        assert executed == []
        with pytest.raises(AICapabilityError, match="not found"):
            await service.approve(
                "b" * 32,
                created["proposal_id"],
                created["payload_digest"] if "payload_digest" in created else "",
                "c" * 32,
            )
        proposal = service.proposals[created["proposal_id"]]
        result = await service.approve(
            "a" * 32,
            created["proposal_id"],
            proposal.payload_digest,
            "c" * 32,
        )
        assert result["status"] == "executed"
        assert executed == [created["proposal_id"]]
        assert (
            await service.approve(
                "a" * 32,
                created["proposal_id"],
                proposal.payload_digest,
                "c" * 32,
            )
            == result
        )

    asyncio.run(scenario())


def test_recent_auto_expired_proposal_revives_after_restart(tmp_path: Path, monkeypatch) -> None:
    """Restart should restore recent auto-expired reviews but never explicit terminal decisions."""
    async def scenario() -> None:
        owner = "a" * 32
        first = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(first, "_current_pb8_bundle", lambda name: (None, {}, None))
        proposal = await first._create_proposal(owner, "b" * 32, "save", "demo", {"optimize": {}})
        selected = first.proposals[proposal["proposal_id"]]
        selected.status = "expired"
        selected.created_at = time.time() - 3600
        first._persist_proposal(selected)

        second = AICapabilityService(tmp_path / "capabilities")
        pending = await second.list_proposals(owner, "b" * 32)

        assert len(pending) == 1
        assert pending[0]["status"] == "awaiting_approval"
        await first.shutdown()
        await second.shutdown()

    asyncio.run(scenario())


def test_reject_conversation_loads_pending_proposals_after_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Advancing a conversation must reject durable proposals before they are listed."""

    async def scenario() -> None:
        owner = "a" * 32
        conversation = "b" * 32
        first = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(first, "_current_pb8_bundle", lambda name: (None, {}, None))
        created = await first._create_proposal(
            owner,
            conversation,
            "save",
            "demo",
            {"optimize": {}},
        )

        second = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(second, "_current_pb8_bundle", lambda name: (None, {}, None))
        await second.reject_conversation(owner, conversation)

        assert await second.list_proposals(owner, conversation) == []
        persisted = second._read_private_json(
            second._owner_path(second.proposal_root, owner, created["proposal_id"]),
            second.proposal_root,
        )
        assert persisted["status"] == "rejected"
        await first.shutdown()
        await second.shutdown()

    asyncio.run(scenario())


def test_pending_proposal_migrates_old_redacted_path_side_effects(tmp_path: Path, monkeypatch) -> None:
    """Restart loading should repair protected path normalization in still-current proposals."""
    async def scenario() -> None:
        owner = "a" * 32
        conversation = "b" * 32
        current = {
            "backtest": {"base_dir": "original", "ohlcv_source_dir": "ohlcv"},
            "optimize": {"x": 0},
        }
        first = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(
            first,
            "_current_pb8_bundle",
            lambda name: (copy.deepcopy(current), {}, "sha256:current"),
        )
        await first._create_proposal(
            owner,
            conversation,
            "save",
            "demo",
            {
                "backtest": {"base_dir": "/normalized", "ohlcv_source_dir": "/normalized-ohlcv"},
                "optimize": {"x": 1},
            },
        )

        second = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(
            second,
            "_current_pb8_bundle",
            lambda name: (copy.deepcopy(current), {}, "sha256:current"),
        )
        pending = await second.list_proposals(owner, conversation)

        assert [item["path"] for item in pending[0]["preview"]["changes"]] == ["optimize.x"]
        loaded = second.proposals[pending[0]["proposal_id"]]
        assert loaded.config["backtest"] == current["backtest"]
        await first.shutdown()
        await second.shutdown()

    asyncio.run(scenario())


def test_dispatch_rejects_unknown_and_oversized_calls(tmp_path: Path) -> None:
    """Model-supplied capability names and payload sizes must fail closed."""
    async def scenario() -> None:
        service = AICapabilityService(tmp_path / "capabilities")
        with pytest.raises(AICapabilityError, match="Unknown"):
            await service.dispatch("a" * 32, "c" * 32, "run_shell", {})
        with pytest.raises(AICapabilityError, match="too large"):
            await service.dispatch(
                "a" * 32,
                "c" * 32,
                "list_optimizer_configs",
                {"padding": "x" * (2 * 1024 * 1024 + 1)},
            )

    asyncio.run(scenario())


def test_save_and_queue_proposal_is_new_config_only(tmp_path: Path, monkeypatch) -> None:
    """The compensating MVP save-and-queue path must not overwrite existing configs."""
    async def scenario() -> None:
        service = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(
            service,
            "_current_pb8_bundle",
            lambda name: ({"config_version": "v8.0.0"}, {}, "sha256:current"),
        )

        with pytest.raises(AICapabilityError, match="limited to a new"):
            await service._create_proposal(
                "a" * 32,
                "c" * 32,
                "save_and_queue",
                "existing",
                {"config_version": "v8.0.0"},
            )

    asyncio.run(scenario())


def test_pb8_queue_start_is_exact_approval_gated_and_idempotent(
    tmp_path: Path, monkeypatch
) -> None:
    """Exact queued IDs should start only after approval and not restart on replay."""
    from api import optimize_v8

    async def scenario() -> None:
        owner = "a" * 32
        conversation = "c" * 32
        now = time.time()
        items = [
            {
                "filename": "1" * 36,
                "name": "martingale_compare",
                "status": "queued",
                "exchange": ["binance", "bybit"],
                "created": "2026-08-27T19:00:00",
                "started_at": None,
            },
            {
                "filename": "2" * 36,
                "name": "grid_compare",
                "status": "queued",
                "exchange": ["binance", "bybit"],
                "created": "2026-08-27T19:01:00",
                "started_at": None,
            },
        ]
        starts = []

        monkeypatch.setattr(optimize_v8, "get_queue", lambda session: {"items": copy.deepcopy(items)})
        monkeypatch.setattr(ai_capabilities, "load_ini_section", lambda section: {"autostart": "False"})

        def start_queue_item(filename, body, session):
            starts.append(filename)
            item = next(item for item in items if item["filename"] == filename)
            item["status"] = "running"
            item["started_at"] = now + 1
            return {"ok": True, "pid": 1000 + len(starts)}

        monkeypatch.setattr(optimize_v8, "start_queue_item", start_queue_item)
        service = AICapabilityService(tmp_path / "capabilities")

        listed = service._list_pb8_optimizer_queue({"limit": 10})
        monkeypatch.setattr(optimize_v8, "get_queue_config", lambda filename, session: {"config": {}})
        created = await service._propose_start_pb8_optimizer_queue(
            owner,
            conversation,
            {"execution": "local", "queue_ids": [items[0]["filename"], items[1]["filename"]]},
        )

        assert listed["autostart"] is False
        assert [item["queue_id"] for item in listed["items"]] == [items[0]["filename"], items[1]["filename"]]
        assert created["preview"]["job_count"] == 2
        assert starts == []
        proposal = service.proposals[created["proposal_id"]]
        result = await service.approve(owner, proposal.id, proposal.payload_digest, conversation)
        replay = await service.approve(owner, proposal.id, proposal.payload_digest, conversation)

        assert starts == [items[0]["filename"], items[1]["filename"]]
        assert result["action"] == "start_optimize_queue"
        assert result["started_count"] == 2
        assert replay == result
        await service.shutdown()

    asyncio.run(scenario())


def test_pb8_queue_start_revalidates_status_before_any_launch(
    tmp_path: Path, monkeypatch
) -> None:
    """A reviewed queue batch must fail before launching if any exact item changed."""
    from api import optimize_v8

    async def scenario() -> None:
        owner = "a" * 32
        conversation = "c" * 32
        items = [
            {"filename": "1" * 36, "name": "first", "status": "queued", "started_at": None},
            {"filename": "2" * 36, "name": "second", "status": "queued", "started_at": None},
        ]
        starts = []
        monkeypatch.setattr(optimize_v8, "get_queue", lambda session: {"items": copy.deepcopy(items)})
        monkeypatch.setattr(optimize_v8, "start_queue_item", lambda filename, body, session: starts.append(filename))
        service = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(optimize_v8, "get_queue_config", lambda filename, session: {"config": {}})
        created = await service._propose_start_pb8_optimizer_queue(
            owner,
            conversation,
            {"execution": "local", "queue_ids": [items[0]["filename"], items[1]["filename"]]},
        )
        items[1]["status"] = "error"
        items[1]["started_at"] = time.time() + 1
        proposal = service.proposals[created["proposal_id"]]

        with pytest.raises(AICapabilityError, match="queue changed"):
            await service.approve(owner, proposal.id, proposal.payload_digest, conversation)

        assert starts == []
        await service.shutdown()

    asyncio.run(scenario())


def test_passivbot_source_search_and_read_are_root_confined(tmp_path: Path, monkeypatch) -> None:
    """Source tools should return bounded exact-version excerpts and skip runtime data."""
    root = tmp_path / "passivbot"
    (root / "src").mkdir(parents=True)
    (root / "docs").mkdir()
    (root / "data").mkdir()
    (root / "passivbot-rust" / "target" / "generated").mkdir(parents=True)
    (root / "src" / "strategy.py").write_text(
        "def calculate_entry():\n    return 'needle'\n", encoding="utf-8"
    )
    (root / "docs" / "optimizer.md").write_text(
        "# Optimizer\nThe needle is documented here.\n", encoding="utf-8"
    )
    (root / "data" / "secret.py").write_text("needle = 'secret'\n", encoding="utf-8")
    (root / "passivbot-rust" / "target" / "generated" / "ignored.py").write_text(
        "needle = 'build artifact'\n", encoding="utf-8"
    )
    service = AICapabilityService(tmp_path / "capabilities")
    monkeypatch.setattr(service, "_passivbot_root", lambda version: root)
    monkeypatch.setattr(
        service,
        "_passivbot_git_info",
        lambda selected: ("a" * 40, "https://github.com/enarjord/passivbot"),
    )
    monkeypatch.setattr(service, "_checkout_is_clean", lambda selected: True)
    monkeypatch.setattr(service, "_source_is_clean", lambda selected, relative: True)
    walked = []
    real_walk = ai_capabilities.os.walk

    def tracked_walk(*args, **kwargs):
        for current, directories, filenames in real_walk(*args, **kwargs):
            walked.append(Path(current).relative_to(root).as_posix())
            yield current, directories, filenames

    monkeypatch.setattr(ai_capabilities.os, "walk", tracked_walk)

    source = service._search_passivbot_source({"version": "v8", "query": "needle"})
    docs = service._search_passivbot_docs({"version": "v8", "query": "needle"})
    content = service._read_passivbot_source(
        {"version": "v8", "path": "src/strategy.py", "start_line": 1, "end_line": 2}
    )

    assert [match["path"] for match in source["matches"]] == [
        "docs/optimizer.md",
        "src/strategy.py",
    ]
    assert [match["path"] for match in docs["matches"]] == ["docs/optimizer.md"]
    assert "data/secret.py" not in str(source)
    assert "passivbot-rust/target" not in walked
    assert content["content"] == "1: def calculate_entry():\n2:     return 'needle'"
    assert content["source_url"].endswith("src/strategy.py#L1-L2")


@pytest.mark.parametrize(
    "path",
    ["../secret.py", "/tmp/secret.py", ".git/config", "data/secret.py", "src/link.py"],
)
def test_passivbot_source_read_rejects_unsafe_paths(
    tmp_path: Path,
    monkeypatch,
    path: str,
) -> None:
    """Model-supplied source paths must not traverse, enter data, or follow symlinks."""
    root = tmp_path / "passivbot"
    (root / "src").mkdir(parents=True)
    target = root / "outside.py"
    target.write_text("secret = True\n", encoding="utf-8")
    if hasattr(Path, "symlink_to"):
        try:
            (root / "src" / "link.py").symlink_to(target)
        except OSError:
            pass
    service = AICapabilityService(tmp_path / "capabilities")
    monkeypatch.setattr(service, "_passivbot_root", lambda version: root)

    with pytest.raises(AICapabilityError):
        service._read_passivbot_source({"version": "v8", "path": path})


def test_registry_exposes_effects_resources_fingerprints_and_global_limits(
    tmp_path: Path, monkeypatch
) -> None:
    """Discovery must describe enforced effects and path-free runtime identities."""
    service = AICapabilityService(tmp_path / "capabilities")
    monkeypatch.setattr(
        service,
        "_runtime_fingerprints",
        lambda: {
            "v7": {"installed": True, "commit": "7" * 40, "dirty": False},
            "v8": {"installed": True, "commit": "8" * 40, "dirty": True},
        },
    )

    registry = service.capability_registry()
    effects = {item["name"]: item["effect"] for item in registry["capabilities"]}

    assert effects["get_backtest_projection"] == "analyze"
    assert effects["preview_pb8_scenario_template"] == "read"
    assert effects["create_config_draft"] == "draft"
    assert effects["propose_pb8_optimizer_config"] == "write"
    assert effects["propose_pb8_config_patch"] == "write"
    assert effects["propose_queue_pb8_config"] == "execute"
    assert effects["propose_start_pb8_optimizer_queue"] == "execute"
    assert effects["select_pareto_candidates"] == "ui"
    assert effects["select_backtest_results"] == "ui"
    assert effects["present_user_choices"] == "ui"
    assert effects["propose_pareto_backtests"] == "execute"
    assert effects["propose_dashboard_from_template"] == "write"
    assert effects["propose_dashboard_layout"] == "write"
    assert effects["propose_python_analysis"] == "execute"
    assert effects["rank_optimizer_run_candidates"] == "analyze"
    assert effects["propose_optimizer_run_python_analysis"] == "execute"
    assert effects["propose_workspace_python_analysis"] == "execute"
    assert effects["get_python_analysis_result"] == "analyze"
    assert registry["runtime_fingerprints"]["v8"]["dirty"] is True
    assert registry["limits"]["proposals_global"] == 200
    assert all(str(resource).startswith("pbgui://") for resource in registry["virtual_resources"])


def test_ai_scenario_preview_uses_deterministic_training_holdout_contract(tmp_path: Path) -> None:
    """The AI read tool shares generation semantics and cannot apply or persist its preview."""
    service = AICapabilityService(tmp_path / "capabilities")

    result = service._preview_pb8_scenario_template(
        {
            "template": "walk_forward",
            "start_date": "2023-01-01",
            "end_date": "2024-01-31",
            "window_days": 60,
            "stride_days": 60,
            "training_windows": 2,
            "holdout_windows": 1,
        }
    )

    assert len(result["training_scenarios"]) == 2
    assert len(result["holdout_scenarios"]) == 1
    assert result["provenance"]["holdout_scenarios"] == result["holdout_scenarios"]


def test_pb8_json_patch_supports_open_bounded_config_edits() -> None:
    """Existing configs should be patchable without regenerating the complete document."""
    config = {
        "optimize": {
            "scoring": [{"metric": "volume_pct_per_day_avg", "goal": "max"}],
            "limits": [{"metric": "drawdown_worst_strategy_eq", "value": 0.25}],
        }
    }

    AICapabilityService._apply_json_patch_operation(
        config,
        {"op": "replace", "path": "/optimize/scoring", "value": [{"metric": "adg_strategy_eq_w", "goal": "max"}]},
    )
    AICapabilityService._apply_json_patch_operation(
        config,
        {"op": "replace", "path": "/optimize/limits/0/value", "value": 0.2},
    )

    assert config["optimize"]["scoring"] == [{"metric": "adg_strategy_eq_w", "goal": "max"}]
    assert config["optimize"]["limits"][0]["value"] == 0.2
    with pytest.raises(AICapabilityError, match="Unsafe JSON Patch path"):
        AICapabilityService._apply_json_patch_operation(
            config, {"op": "replace", "path": "/api_key", "value": "secret"}
        )
    with pytest.raises(AICapabilityError, match="JSON Patch values"):
        AICapabilityService._apply_json_patch_operation(
            config,
            {"op": "replace", "path": "/optimize", "value": {"pbgui": {"version": 1}}},
        )
    with pytest.raises(AICapabilityError, match="JSON Patch values"):
        AICapabilityService._apply_json_patch_operation(
            config,
            {
                "op": "replace",
                "path": "/optimize/scoring",
                "value": [{"metric": "gain", "api_key": "secret"}],
            },
        )


def test_pb8_json_patch_limits_the_complete_result(monkeypatch) -> None:
    """Individually valid patch values cannot build an oversized final config."""

    monkeypatch.setattr("backend.ai.ai_capabilities._MAX_CONFIG_BYTES", 100)

    with pytest.raises(AICapabilityError, match="Patched config is too large"):
        AICapabilityService._require_bounded_config(
            {"first": "a" * 60, "second": "b" * 60},
            "Patched config",
        )


def test_patch_validation_preserves_existing_protected_paths() -> None:
    """Runtime normalization must not introduce unrelated redacted path changes."""
    original = {
        "backtest": {"base_dir": "original-base", "ohlcv_source_dir": "original-ohlcv"},
        "optimize": {"limits": [{"value": 0.25}]},
        "pbgui": {"scenario_template": {"template": "sweep_cycles"}},
    }
    prepared = {
        "backtest": {
            "base_dir": "/normalized/base",
            "ohlcv_source_dir": "/normalized/ohlcv",
            "checkpoint_path": "/new/path",
        },
        "optimize": {"limits": [{"value": 0.2}]},
    }

    AICapabilityService._preserve_protected_config_fields(original, prepared)

    assert prepared["backtest"] == {
        "base_dir": "original-base",
        "ohlcv_source_dir": "original-ohlcv",
    }
    assert prepared["optimize"]["limits"][0]["value"] == 0.2
    assert prepared["pbgui"] == original["pbgui"]


def test_pb8_patch_proposal_accepts_authoritative_pbgui_metadata(
    tmp_path: Path, monkeypatch
) -> None:
    """Stored PBGui provenance must survive safe model patches without draft rejection."""
    async def scenario() -> None:
        service = AICapabilityService(tmp_path / "capabilities")
        current = {
            "optimize": {"limits": [{"metric": "drawdown", "value": 0.25}]},
            "pbgui": {"scenario_template": {"template": "sweep_cycles"}},
        }
        monkeypatch.setattr(
            service,
            "_current_pb8_bundle",
            lambda name: (copy.deepcopy(current), {}, "sha256:current"),
        )
        monkeypatch.setattr(
            service,
            "_validate_pb8_config",
            lambda name, config: copy.deepcopy(config),
        )
        captured = {}

        async def capture(owner, conversation_id, action, name, config, **kwargs):
            captured["config"] = config
            return {"proposal_id": "a" * 32}

        monkeypatch.setattr(service, "_create_proposal", capture)
        await service._propose_pb8_config_patch(
            "b" * 32,
            "c" * 32,
            {
                "name": "DOGE_ema_sweep",
                "operations": [
                    {"op": "replace", "path": "/optimize/limits/0/value", "value": 0.2}
                ],
            },
        )

        assert captured["config"]["optimize"]["limits"][0]["value"] == 0.2
        assert captured["config"]["pbgui"] == current["pbgui"]
        await service.shutdown()

    asyncio.run(scenario())


def test_full_pb8_proposal_preserves_existing_protected_paths(tmp_path: Path, monkeypatch) -> None:
    """Full-config proposal tools must preserve protected fields just like patch proposals."""
    async def scenario() -> None:
        service = AICapabilityService(tmp_path / "capabilities")
        current = {"backtest": {"base_dir": "original", "ohlcv_source_dir": "ohlcv"}, "optimize": {}}
        prepared = {"backtest": {"base_dir": "/normalized", "ohlcv_source_dir": "/new"}, "optimize": {"x": 1}}
        monkeypatch.setattr(service, "_validate_pb8_config", lambda name, config: copy.deepcopy(prepared))
        monkeypatch.setattr(service, "_current_pb8_bundle", lambda name: (copy.deepcopy(current), {}, "sha256:current"))
        captured = {}

        async def capture(owner, conversation_id, action, name, config, **kwargs):
            captured["config"] = config
            return {"proposal_id": "a" * 32}

        monkeypatch.setattr(service, "_create_proposal", capture)
        await service._propose_pb8_optimizer_config(
            "b" * 32,
            "c" * 32,
            {"name": "demo", "config": {"optimize": {"x": 1}}, "action": "save"},
        )

        assert captured["config"]["backtest"] == current["backtest"]
        await service.shutdown()

    asyncio.run(scenario())


def test_owner_bound_drafts_persist_revise_validate_and_hide_paths(
    tmp_path: Path, monkeypatch
) -> None:
    """Drafts should survive service recreation and reject stale iterative updates."""
    owner = "a" * 32
    first = AICapabilityService(tmp_path / "capabilities")
    monkeypatch.setattr(
        first,
        "_validate_pb8_config",
        lambda name, config: {**config, "backtest": {"base_dir": "/private/runtime"}},
    )
    monkeypatch.setattr(first, "_runtime_fingerprint", lambda version: {"commit": "8" * 40})

    created = first._create_config_draft(owner, {"version": "v8", "config": {"bot": {}}})
    draft_id = created["draft_id"]

    assert created["validation"]["valid"] is True
    assert "private" not in str(created)
    second = AICapabilityService(tmp_path / "capabilities")
    monkeypatch.setattr(second, "_validate_pb8_config", lambda name, config: config)
    monkeypatch.setattr(second, "_runtime_fingerprint", lambda version: {"commit": "8" * 40})
    loaded = second._get_config_draft(owner, {"draft_id": draft_id})
    revised = second._update_config_draft(
        owner,
        {"draft_id": draft_id, "expected_revision": 1, "config": {"bot": {"long": {}}}},
    )

    assert loaded["revision"] == 1
    assert revised["revision"] == 2
    with pytest.raises(AICapabilityError, match="revision changed"):
        second._update_config_draft(
            owner,
            {"draft_id": draft_id, "expected_revision": 1, "config": {"bot": {}}},
        )
    with pytest.raises(AICapabilityError, match="secrets"):
        second._create_config_draft(owner, {"version": "v8", "config": {"api_key": "secret"}})


def test_proposals_and_terminal_history_survive_service_recreation(
    tmp_path: Path, monkeypatch
) -> None:
    """Pending approvals and their final audit records must be durable and owner-bound."""
    async def scenario() -> None:
        owner = "a" * 32
        conversation = "c" * 32
        first = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(first, "_current_pb8_bundle", lambda name: (None, {}, None))
        created = await first._create_proposal(
            owner, conversation, "save", "durable", {"config_version": "v8.0.0"}
        )

        second = AICapabilityService(tmp_path / "capabilities")
        pending = await second.list_proposals(owner)
        assert pending[0]["proposal_id"] == created["proposal_id"]
        result = await second.reject(
            owner,
            created["proposal_id"],
            pending[0]["payload_digest"],
            conversation,
        )
        history = await AICapabilityService(
            tmp_path / "capabilities"
        ).list_action_history(owner)

        assert result["status"] == "rejected"
        assert history[0]["proposal_id"] == created["proposal_id"]
        assert history[0]["status"] == "rejected"

    asyncio.run(scenario())


def test_restart_blocker_tracks_only_incomplete_durable_action_journals(tmp_path: Path) -> None:
    """An approved staged PB8 action must block restart until its journal completes."""
    root = tmp_path / "capabilities"
    journal = root / "journal"
    journal.mkdir(parents=True)
    path = journal / f"{'a' * 32}.json"
    path.write_text(json.dumps({"phase": "config_saved"}), encoding="utf-8")

    assert "require durable recovery" in restart_block_reason(root)
    path.write_text(json.dumps({"phase": "completed"}), encoding="utf-8")
    assert restart_block_reason(root) == ""


def test_dirty_source_file_never_receives_a_commit_citation(tmp_path: Path, monkeypatch) -> None:
    """A modified checkout file cannot be cited as if its contents came from HEAD."""
    root = tmp_path / "passivbot"
    (root / "src").mkdir(parents=True)
    (root / "src" / "strategy.py").write_text("needle = True\n", encoding="utf-8")
    service = AICapabilityService(tmp_path / "capabilities")
    monkeypatch.setattr(service, "_passivbot_root", lambda version: root)
    monkeypatch.setattr(
        service,
        "_passivbot_git_info",
        lambda selected: ("a" * 40, "https://github.com/enarjord/passivbot"),
    )
    monkeypatch.setattr(service, "_checkout_is_clean", lambda selected: False)
    source_checks = []
    monkeypatch.setattr(
        service,
        "_source_is_clean",
        lambda selected, relative: source_checks.append(relative) or False,
    )

    searched = service._search_passivbot_source({"version": "v8", "query": "needle"})
    assert source_checks == []
    read = service._read_passivbot_source({"version": "v8", "path": "src/strategy.py"})

    assert searched["source_state"] == "dirty"
    assert searched["matches"][0]["source_url"] == ""
    assert read["matches_runtime"] is False
    assert read["source_url"] == ""
    assert source_checks == [Path("src/strategy.py")]


def test_passivbot_source_search_has_cooperative_total_deadline(tmp_path: Path, monkeypatch) -> None:
    """A large source tree must return a truncated result once its total budget expires."""
    root = tmp_path / "passivbot"
    (root / "src").mkdir(parents=True)
    (root / "src" / "strategy.py").write_text("needle = True\n", encoding="utf-8")
    service = AICapabilityService(tmp_path / "capabilities")
    monkeypatch.setattr(service, "_passivbot_root", lambda version: root)
    monkeypatch.setattr(service, "_passivbot_git_info", lambda selected: ("a" * 40, ""))
    monkeypatch.setattr(service, "_checkout_is_clean", lambda selected: True)
    moments = iter((0.0, 16.0))
    monkeypatch.setattr(ai_capabilities.time, "monotonic", lambda: next(moments, 16.0))

    result = service._search_passivbot_source({"version": "v8", "query": "needle"})

    assert result["matches"] == []
    assert result["truncated"] is True


def test_backtest_csv_projection_is_bounded_and_path_free(tmp_path: Path) -> None:
    """Equity and fill projections should retain useful fields without artifact locations."""
    result = tmp_path / "result"
    result.mkdir()
    (result / "balance_and_equity.csv").write_text(
        "minute,usd_total_balance,usd_total_equity,private_path\n"
        + "\n".join(f"{index},{100 + index},{99 + index},/secret/{index}" for index in range(20))
        + "\n",
        encoding="utf-8",
    )

    projected = AICapabilityService._csv_projection(
        result,
        "balance_and_equity.csv",
        max_rows=5,
        preferred=("minute", "usd_total_balance", "usd_total_equity"),
    )

    assert len(projected["rows"]) == 5
    assert projected["scanned"] == 20
    assert projected["truncated"] is True
    assert "/secret" not in str(projected)


@pytest.mark.skipif(
    not Path("/usr/bin/bwrap").is_file() or not Path("/usr/bin/prlimit").is_file(),
    reason="Bubblewrap analysis runtime is unavailable",
)
def test_python_analysis_requires_exact_approval_and_runs_isolated(
    tmp_path: Path,
) -> None:
    """Approved code should receive only sanitized JSON in the bounded sandbox."""
    async def scenario() -> None:
        owner = "a" * 32
        conversation = "c" * 32
        service = AICapabilityService(tmp_path / "capabilities")
        code = """import json
import os
import socket
import sys
import numpy as np
import pandas as pd

data = json.load(sys.stdin)
try:
    socket.create_connection((\"1.1.1.1\", 53), timeout=0.1)
    network = True
except OSError:
    network = False
try:
    os.listdir(\"/home/mani\")
    host_home_readable = True
except OSError:
    host_home_readable = False
try:
    with open(\"/tmp/pbgui-ai-write-test\", \"w\", encoding=\"utf-8\") as handle:
        handle.write(\"blocked\")
    filesystem_writable = True
except OSError:
    filesystem_writable = False
print(json.dumps({
    \"sum\": float(np.asarray(data[\"values\"]).sum()),
    \"mean\": float(pd.Series(data[\"values\"]).mean()),
    \"cwd\": os.getcwd(),
    \"host_home_readable\": host_home_readable,
    \"filesystem_writable\": filesystem_writable,
    \"network\": network,
    \"keys\": sorted(data),
}))
"""
        created = await service._propose_python_analysis(
            owner,
            conversation,
            {
                "code": code,
                "input_data": {
                    "values": [1, 2, 3],
                    "api_key": "must-not-enter-proposal",
                    "base_dir": "/host/data",
                },
            },
        )
        pending = (await service.list_proposals(owner, conversation))[0]

        assert pending["preview"]["code"] == code
        assert pending["preview"]["input_data"] == {"values": [1, 2, 3]}
        assert pending["preview"]["input_summary"] == {
            "type": "object",
            "bytes": len(b'{"values":[1,2,3]}'),
            "keys": ["values"],
        }
        with pytest.raises(AICapabilityError, match="payload changed"):
            await service.approve(owner, created["proposal_id"], "sha256:" + "0" * 64, conversation)

        result = await service.approve(
            owner,
            created["proposal_id"],
            pending["payload_digest"],
            conversation,
        )

        assert result["analysis_status"] == "completed"
        assert result["output"]["format"] == "json"
        assert result["output"]["value"] == {
            "sum": 6.0,
            "mean": 2.0,
            "cwd": "/",
            "host_home_readable": False,
            "filesystem_writable": False,
            "network": False,
            "keys": ["values"],
        }
        assert not list((tmp_path / "capabilities" / "journal").glob("*.json"))
        assert restart_block_reason(tmp_path / "capabilities") == ""
        assert (await service._get_python_analysis_result(
            owner, conversation, {"proposal_id": created["proposal_id"]}
        )) == result
        history = await service.list_action_history(owner)
        assert history[0]["result"] == result

    asyncio.run(scenario())


def test_optimizer_run_python_analysis_binds_complete_resource_without_previewing_all_rows(
    tmp_path: Path, monkeypatch
) -> None:
    """Complete Pareto data should reach sandbox stdin without bloating model/browser previews."""
    async def scenario() -> None:
        from api import optimize_v8

        service = AICapabilityService(tmp_path / "capabilities")
        run_path = "managed/run"
        run_resource = service._virtual_uri("optimizer-run", "v8", run_path)
        monkeypatch.setattr(
            service,
            "_resolve_listed_resource",
            lambda kind, version, resource: {"path": run_path, "name": "full-run"},
        )
        monkeypatch.setattr(
            optimize_v8,
            "list_paretos",
            lambda *args, **kwargs: {
                "paretos": [
                    {"path": f"managed/run/pareto/{index}.json", "name": f"candidate-{index}", "summary": {"gain": index / 10, "drawdown": index / 100}}
                    for index in range(759)
                ]
            },
        )

        created = await service._propose_optimizer_run_python_analysis(
            "a" * 32,
            "c" * 32,
            {
                "version": "v8",
                "run_resource": run_resource,
                "code": "import json,sys\ndata=json.load(sys.stdin)\nprint(len(data['candidates']))",
            },
        )
        proposal = service.proposals[created["proposal_id"]]

        assert created["preview"]["input_resource"]["candidate_count"] == 759
        assert "input_data" not in created["preview"]
        assert len(proposal.config["input_data"]["candidates"]) == 759
        assert proposal.config["input_data"]["schema_version"] == 2
        assert proposal.config["input_data"]["scenarios"] == ["Aggregated"]
        assert proposal.config["input_data"]["metrics"] == ["drawdown", "gain"]
        assert proposal.preview["input_resource"]["digest"].startswith("sha256:")

    asyncio.run(scenario())


def test_optimizer_run_python_analysis_builds_compact_multi_scenario_matrix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cross-period analysis receives one stable candidate matrix instead of guessed nesting."""

    async def scenario() -> None:
        from api import optimize_v8

        service = AICapabilityService(tmp_path / "capabilities")
        run_resource = service._virtual_uri("optimizer-run", "v8", "managed/run")
        monkeypatch.setattr(
            service,
            "_resolve_listed_resource",
            lambda *_args: {"path": "managed/run", "name": "full-run"},
        )
        calls = []

        def list_paretos(_path, *, scenario, statistic, session, metrics):
            calls.append((scenario, statistic, metrics))
            offset = 1 if scenario == "train_10" else 2
            return {"paretos": [
                {
                    "path": f"managed/run/pareto/{index}.json",
                    "name": f"candidate-{index}",
                    "summary": {"gain": index + offset, "drawdown": index / 10, "ignored": 99},
                }
                for index in range(2)
            ]}

        monkeypatch.setattr(optimize_v8, "list_paretos", list_paretos)
        created = await service._propose_optimizer_run_python_analysis(
            "a" * 32,
            "c" * 32,
            {
                "version": "v8",
                "run_resource": run_resource,
                "scenarios": ["train_10", "train_11"],
                "metrics": ["gain", "drawdown"],
                "code": "import json,sys; print(len(json.load(sys.stdin)['candidates']))",
            },
        )
        proposal = service.proposals[created["proposal_id"]]
        dataset = proposal.config["input_data"]

        assert calls == [
            ("train_10", "mean", "gain,drawdown"),
            ("train_11", "mean", "gain,drawdown"),
        ]
        assert dataset["schema_version"] == 2
        assert dataset["scenarios"] == ["train_10", "train_11"]
        assert dataset["metrics"] == ["gain", "drawdown"]
        assert dataset["candidates"][0]["values"] == [[1, 0.0], [2, 0.0]]
        assert "ignored" not in str(dataset["candidates"])
        assert created["preview"]["input_resource"]["scenarios"] == ["train_10", "train_11"]
        reloaded = AICapabilityService(tmp_path / "capabilities")
        pending = await reloaded.list_proposals("a" * 32, "c" * 32)
        assert pending[0]["proposal_id"] == created["proposal_id"]

    asyncio.run(scenario())


def test_workspace_python_exposes_only_fixed_log_counts(tmp_path: Path, monkeypatch) -> None:
    """No contents or filenames from host stores appear in the approved projection."""
    root = tmp_path / "data"
    logs = root / "logs"
    logs.mkdir(parents=True)
    for relative in ("api_tokens/private-fixture.json", "cluster/ssh/pbgui_cluster_ed25519",
                     "cluster/crypto/operation_signing_ed25519", "vast/jobs/fixture/ssh-key",
                     "auth/secrets.toml", "private/new-format", "logs/session_token.log"):
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("private-fixture")
    (logs / "PBGui.log").write_text("2026-12-19T00:00:00 [worker] [ERROR] private-fixture\n")
    (root / "linked").symlink_to(logs, target_is_directory=True)
    monkeypatch.setattr(ai_capabilities, "PBGDIR", tmp_path)
    roots = AICapabilityService._resolve_python_workspace_roots(["pbgui_data"])
    approved = AICapabilityService._workspace_preview(roots)
    assert "private-fixture" not in json.dumps(approved)
    (logs / "PBGui.log").write_text("updated [worker] [INFO] other-fixture")
    run = tmp_path / "run"
    run.mkdir()
    mounts = AICapabilityService._python_workspace_mounts(run, roots, approved)
    snapshot = run / "workspace"
    assert mounts == ["--ro-bind", str(snapshot), "/workspace"]
    assert [p.relative_to(snapshot).as_posix() for p in snapshot.rglob("*") if p.is_file()] == [
        "pbgui_data/logs/summary.json"
    ]
    summary = json.loads((snapshot / "pbgui_data/logs/summary.json").read_text())
    assert summary["counts"] == {"PBGui.log": {"ERROR": 1}}
    assert "fixture" not in json.dumps(summary)


def test_standard_python_analysis_does_not_require_bubblewrap(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Landlock keeps dataset analysis available when Bubblewrap is unavailable."""
    async def scenario() -> None:
        owner = "a" * 32
        conversation = "c" * 32
        service = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(ai_capabilities, "_BWRAP_PATH", tmp_path / "missing-bwrap")
        created = await service._propose_python_analysis(
            owner,
            conversation,
            {"code": "print('unsafe fallback')", "input_data": {}},
        )
        pending = (await service.list_proposals(owner, conversation))[0]

        result = await service.approve(
            owner,
            created["proposal_id"],
            pending["payload_digest"],
            conversation,
        )

        assert result["analysis_status"] == "completed"
        assert service.proposals[created["proposal_id"]].status == "executed"
        assert restart_block_reason(tmp_path / "capabilities") == ""

    asyncio.run(scenario())


def test_workspace_python_analysis_fails_closed_without_bubblewrap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read-only workspace projection never degrades to direct host paths."""

    async def scenario() -> None:
        owner = "a" * 32
        conversation = "c" * 32
        (tmp_path / "data").mkdir()
        service = AICapabilityService(tmp_path / "capabilities")
        monkeypatch.setattr(ai_capabilities, "PBGDIR", tmp_path)
        monkeypatch.setattr(ai_capabilities, "_BWRAP_PATH", tmp_path / "missing-bwrap")
        created = await service._propose_workspace_python_analysis(
            owner,
            conversation,
            {"code": "print('never direct')", "roots": ["pbgui_data"]},
        )
        pending = (await service.list_proposals(owner, conversation))[0]

        with pytest.raises(AICapabilityError, match="workspace analysis sandbox is unavailable"):
            await service.approve(owner, created["proposal_id"], pending["payload_digest"], conversation)

        assert service.proposals[created["proposal_id"]].status == "failed"

    asyncio.run(scenario())


def test_python_analysis_fails_closed_without_seccomp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Network namespace compatibility must never fall back to host networking."""

    monkeypatch.setattr(ai_capabilities.ctypes.util, "find_library", lambda _name: None)

    with pytest.raises(AICapabilityError, match="network sandbox is unavailable"):
        AICapabilityService._python_analysis_seccomp_fd()


def test_python_analysis_workspace_command_uses_bubblewrap_and_seccomp() -> None:
    """Explicit workspace mounts retain the stronger Bubblewrap filesystem projection."""

    command = AICapabilityService._python_analysis_command(
        Path("/runtime"),
        Path("/runtime/bin/python"),
        Path("/private/analysis.py"),
        64,
        7,
    )

    assert "--unshare-all" in command
    assert "--share-net" in command
    assert "--cpu=30:30" in command
    assert command[command.index("--seccomp") + 1] == "7"


def test_python_analysis_standard_command_uses_landlock_without_bubblewrap(tmp_path: Path) -> None:
    """Dataset analysis must not depend on user or network namespace setup."""

    command = AICapabilityService._python_analysis_landlock_command(
        Path("/runtime"),
        Path("/runtime/bin/python"),
        tmp_path / "analysis.py",
        64,
    )

    assert str(ai_capabilities._BWRAP_PATH) not in command
    assert str(ai_capabilities._LANDLOCK_RUNNER_PATH) in command
    assert "--cpu=30:30" in command


def test_python_analysis_diagnostics_redact_host_paths(tmp_path: Path) -> None:
    """Sandbox diagnostics returned to a model or browser must not expose host paths."""
    service = AICapabilityService(tmp_path / "capabilities")
    script = tmp_path / "capabilities" / "analysis" / "run-private" / "analysis.py"
    diagnostic = f"{script}: failed in {Path.home()} and {Path(ai_capabilities.PBGDIR)}"

    redacted = service._redact_analysis_stderr(
        diagnostic,
        script,
        Path(ai_capabilities.sys.prefix).resolve(),
    )

    assert str(tmp_path) not in redacted
    assert str(Path.home()) not in redacted
    assert str(Path(ai_capabilities.PBGDIR)) not in redacted
    assert "/analysis.py" in redacted


def test_python_analysis_treats_closed_stdin_as_child_failure() -> None:
    """An early sandbox exit must preserve stderr/exit handling instead of raising RuntimeError."""
    class ClosedStdin:
        """Simulate asyncio's closed subprocess transport."""

        def __init__(self) -> None:
            self.closed = False

        def write(self, _payload: bytes) -> None:
            raise RuntimeError("unable to perform operation; the handler is closed")

        async def drain(self) -> None:
            raise AssertionError("drain should not run after write failed")

        def close(self) -> None:
            self.closed = True

    async def scenario() -> None:
        stdin = ClosedStdin()
        delivered = await AICapabilityService._write_python_analysis_stdin(
            type("Process", (), {"stdin": stdin})(), b"{}\n"
        )

        assert delivered is False
        assert stdin.closed is True

    asyncio.run(scenario())


def test_startup_records_interrupted_python_analysis_without_restart_blocking(
    tmp_path: Path,
) -> None:
    """An abruptly stopped analysis should become terminal and must never replay."""
    async def scenario() -> None:
        owner = "a" * 32
        conversation = "c" * 32
        root = tmp_path / "capabilities"
        first = AICapabilityService(root)
        created = await first._propose_python_analysis(
            owner,
            conversation,
            {"code": "print(1)", "input_data": {}},
        )
        path = first._owner_path(first.proposal_root, owner, created["proposal_id"])
        payload = first._read_private_json(path, first.proposal_root)
        payload["status"] = "executing"
        first._write_private_json(path, payload)

        second = AICapabilityService(root)
        await second.startup()
        loaded = await second._get_python_analysis_result(
            owner,
            conversation,
            {"proposal_id": created["proposal_id"]},
        )
        history = await second.list_action_history(owner)

        assert loaded["status"] == "interrupted"
        assert history[0]["status"] == "interrupted"
        assert restart_block_reason(root) == ""
        assert not list((root / "journal").glob("*.json"))

    asyncio.run(scenario())


@pytest.mark.skipif(
    not Path("/usr/bin/bwrap").is_file() or not Path("/usr/bin/prlimit").is_file(),
    reason="Bubblewrap analysis runtime is unavailable",
)
def test_python_analysis_is_cancelled_and_awaited_on_shutdown(tmp_path: Path) -> None:
    """Capability shutdown should kill, reap, and durably cancel sandbox analysis."""
    async def scenario() -> None:
        owner = "a" * 32
        conversation = "c" * 32
        service = AICapabilityService(tmp_path / "capabilities")
        created = await service._propose_python_analysis(
            owner,
            conversation,
            {"code": "import time\ntime.sleep(30)", "input_data": {}},
        )
        pending = (await service.list_proposals(owner, conversation))[0]
        approval = asyncio.create_task(
            service.approve(owner, created["proposal_id"], pending["payload_digest"], conversation)
        )
        for _ in range(100):
            if service.analysis_tasks:
                break
            await asyncio.sleep(0.01)
        assert service.analysis_tasks

        await service.shutdown()
        with pytest.raises(asyncio.CancelledError):
            await approval
        assert service.proposals[created["proposal_id"]].status == "cancelled"
        assert not service.execution_tasks
        assert not service.analysis_tasks
        assert restart_block_reason(tmp_path / "capabilities") == ""

    asyncio.run(scenario())


def test_jev_optimizer_tool_proposes_without_spending_until_approval(tmp_path: Path, monkeypatch) -> None:
    """A model may propose Jev; the owner must still approve exact cost and selection scope."""
    from backend.ai import ai_chat

    service = AICapabilityService(tmp_path / "capabilities")
    owner, conversation = "a" * 32, "b" * 32
    resource = "pbgui://optimizer-run/v8/" + "c" * 32
    service._resolve_listed_resource = lambda kind, version, selected: {
        "name": "run-one", "result": "result-one", "path": "managed-run"
    }

    class FakeChat:
        """Expose only the current request, budget, and approved Jev execution."""

        def __init__(self) -> None:
            self.jev_user_requests = {}
            self.calls = []
            self.credentials = self

        def openrouter_configured(self, selected_owner):
            """Expose an already connected OpenRouter key."""
            return selected_owner == owner

        def get_preferences(self, selected_owner):
            """Return one owner-scoped configured budget."""
            assert selected_owner == owner
            return {"jev_max_cost_usd": 0.002}

        async def _openrouter_jev_chat(self, *args, **kwargs):
            """Record the single approved provider call."""
            self.calls.append((args, kwargs))
            return "Jev chose candidate A"

    chat = FakeChat()
    monkeypatch.setattr(ai_chat, "get_ai_chat_service", lambda: chat)
    async def fake_preview(*args, **kwargs):
        """Return a stable exact transfer preview without loading runtime data."""
        assert kwargs["preview_only"] is True
        return {"requests": [{"model": "typesafe/jev-1.13", "state": {"candidate": "A"},
                              "questions": {"c1": {"type": "noul", "instructions": "Select?"}}}],
                "sha256": "d" * 64, "candidate_count": 1, "metric_count": 2}
    monkeypatch.setattr("backend.ai.ai_jev.decide_backtest_candidates", fake_preview)
    args = {"version": "v8", "run_resource": resource, "question": "Which candidates should I backtest?", "max_candidates": 5}

    async def exercise():
        """Create, review, and approve exactly one Jev analysis."""
        with pytest.raises(AICapabilityError, match="candidate limit"):
            await service._propose_jev_optimizer_analysis(owner, conversation, {**args, "max_candidates": 0})
        proposal = await service._propose_jev_optimizer_analysis(owner, conversation, args)
        assert proposal["preview"]["max_cost_usd"] == 0.002
        assert proposal["preview"]["max_candidates"] == 5
        assert "outbound_requests" not in proposal["preview"]
        assert service.proposals[proposal["proposal_id"]].preview["outbound_requests"][0]["state"]["candidate"] == "A"
        assert not chat.calls
        durable = service.proposals[proposal["proposal_id"]]
        result = await service.approve(owner, proposal["proposal_id"], durable.payload_digest, conversation)
        assert result["jev_result"] == "Jev chose candidate A"
        assert result["action"] == "jev_analysis"
        assert len(chat.calls) == 1
        assert chat.calls[0][1]["budget_override"] == 0.002
        assert chat.calls[0][1]["selection_limit"] == 5
        assert chat.calls[0][1]["expected_payload_digest"] == "d" * 64
        await service.shutdown()

    asyncio.run(exercise())


def test_native_pb8_error_retains_safe_reason(tmp_path, monkeypatch):
    """Native PB8 errors are actionable without leaking host paths or arguments."""
    from backend.pb8.pb8_config import PB8ConfigurationError
    logged = []
    monkeypatch.setattr(ai_capabilities, "_log", lambda *args, **kwargs: logged.append(args[1]))

    async def scenario():
        """Dispatch a synthetic native error through the actual capability boundary."""
        service = AICapabilityService(tmp_path / "caps")

        def invalid(args):
            """Reject a synthetic selector without reading a config."""
            raise PB8ConfigurationError("optimize.fixed_params selector matches no active bounds")

        monkeypatch.setattr(service, "_get_optimizer_config", invalid)
        with pytest.raises(AICapabilityError, match="PB8 validation failed: optimize.fixed_params"):
            await service.dispatch("owner", "chat", "get_optimizer_config", {})
        assert "get_optimizer_config" in logged[0] and "active bounds" in logged[0]
        assert "withheld" in service._path_free_error("invalid file '/private/config.json'")
        await service.shutdown()

    asyncio.run(scenario())


def test_recent_study_checkpoint_keeps_old_proposal(tmp_path):
    """Keep both halves of an active study through memory and startup pruning."""
    import os
    from types import SimpleNamespace

    service = AICapabilityService(tmp_path / "capabilities")
    proposal = SimpleNamespace(id="b"*32, owner="a"*32, created_at=1, status="executed")
    service.proposals[proposal.id] = proposal
    path = service._owner_path(service.proposal_root, proposal.owner, proposal.id)
    study = path.with_suffix(".study")
    service._write_private_json(path, vars(proposal))
    service._write_private_json(study, {"status": "running"})
    service._cleanup_proposals_unlocked()
    service._prune_durable_state()
    assert path.exists() and study.exists() and proposal.id in service.proposals
    os.utime(study, (1, 1))
    service._cleanup_proposals_unlocked()
    assert not path.exists() and not study.exists() and proposal.id not in service.proposals


def test_pb9_ranking_uses_all_rows_and_independent_statistics(tmp_path, monkeypatch):
    """A profitable leader beyond the preview wins only within the requested recovery limit."""
    from api.optimize_v9 import engine
    service = AICapabilityService(tmp_path / 'caps')
    resource = service._virtual_uri('optimizer-run', 'v9', 'run')
    monkeypatch.setattr(service, '_resolve_listed_resource', lambda *args: {'path': 'run'})
    gain, recovery = 'cagr_fraction_strategy_equity', 'peak_recovery_max_days_strategy_equity'
    changing = False

    def listing(path, *, scenario, statistic, session, metrics):
        """Return a different ordering per statistic with one over-limit outlier."""
        assert set(metrics.split(',')) == {gain, recovery}
        return {'paretos': [
            {'path': str(i), 'name': f'row{i}', 'modified': 'new' if changing and statistic == 'max' else 'old',
             'summary': {gain: i / 1000 if statistic == 'mean' else 0,
                         recovery: (60 if i == 999 else 40) if statistic == 'max' else 5}}
            for i in (range(1000) if statistic == 'mean' else reversed(range(1000)))]}

    monkeypatch.setattr(engine, 'list_paretos', listing)
    args = dict(version='v9', resource=resource, limit=3, criteria=[
        dict(metric=gain, statistic='mean', direction='max'),
        dict(metric=recovery, statistic='max', direction='min', maximum=45)])
    result = service._rank_optimizer_run_candidates(args)
    assert (result['scanned'], result['eligible'], result['returned']) == (1000, 999, 3)
    assert result['ranked'][0]['name'] == 'row998'
    assert result['diagnostics']['eligible_ranges'][gain]['max'] == .998
    changing = True
    with pytest.raises(AICapabilityError, match='changed during ranking'):
        service._rank_optimizer_run_candidates(args)


@pytest.mark.parametrize("version", ["v8", "v9"])
@pytest.mark.parametrize("mode", ["holdout", "holdout_and_full_timerange", "configured_and_holdout_and_full_timerange"])
def test_saved_pareto_windows_bind_review_and_queue(tmp_path, monkeypatch, version, mode):
    """Three candidates, same dates, two different structured markets from a real plan sidecar."""
    from api import backtest_v8, backtest_v9
    from backend.optimize.scenario_windows import VALIDATION_PLAN_FILENAME, preview_windows, validation_holdouts

    service = AICapabilityService(tmp_path / "ai")
    engine = service._optimizer_api(version)
    markets = ["bybit", "hyperliquid"]
    window = dict(start_date="2026-09-01", end_date="2026-12-25")
    training = dict(id="train", label="train", role="training", start_date="2025-01-16", end_date="2026-08-31")
    windows = [training] + [dict(window, id=m, label=f"window_{i}", role="holdout", scenario={"exchanges": [m]})
                            for i, m in enumerate(markets)]
    plan = preview_windows(dict(start_date=training["start_date"], end_date=window["end_date"], windows=windows))
    (tmp_path / VALIDATION_PLAN_FILENAME).write_text(json.dumps(plan["provenance"]))
    saved = validation_holdouts(tmp_path)
    assert [w["exchanges"] for w in saved] == [[m] for m in markets]
    base = dict(config_version=version + ".1.0", backtest=dict(start_date=training["start_date"],
                end_date=window["end_date"], exchanges=markets, suite_enabled=True,
                scenarios=plan["training_scenarios"], starting_balance=100000))
    original = copy.deepcopy(base)
    rows = [dict(name=name, path="run/pareto/" + name) for name in ("A", "B", "C")]
    monkeypatch.setattr(engine, "list_results", lambda session: {"results": [{"path": "run"}]})
    monkeypatch.setattr(engine, "list_paretos", lambda *a, **kw: {"paretos": rows})
    monkeypatch.setattr(engine, "get_pareto_file", lambda *a, **kw: dict(config=base, validation_holdouts=saved))
    queued, validated = [], []

    def enqueue(body, *args, **kwargs):
        """Capture the real standalone configs without executing any backtests."""
        queued.append(body["config"])
        return {"filename": str(len(queued))}

    if version == "v9":
        monkeypatch.setattr(engine.native, "exchanges", lambda: {"backtest": markets})
        monkeypatch.setattr(backtest_v9, "_queue_settings", lambda: {"autostart": False})
        monkeypatch.setattr(backtest_v9, "_native", lambda config, cancel: validated.append(copy.deepcopy(config)))
        monkeypatch.setattr(backtest_v9, "_enqueue", enqueue)
    else:
        monkeypatch.setattr(backtest_v8, "get_settings", lambda session: {"exchange_options": markets})
        monkeypatch.setattr(backtest_v8, "add_to_queue", enqueue)

    async def scenario():
        """Bind exactly the displayed exchange lists even if the source changes after review."""
        owner, chat = "a" * 32, "b" * 32
        args = dict(version=version, run_resource=service._virtual_uri("optimizer-run", version, "run"),
                    candidate_resources=[service._virtual_uri("pareto", version, row["path"]) for row in rows],
                    validation_mode=mode)
        configured = mode.startswith("configured")
        if configured:
            args["exchanges"] = ["hyperliquid"]
        review = await service.dispatch(owner, chat, "propose_pareto_backtests", args)
        assert not queued
        changes = review["preview"]["changes"][1:]
        expected = [[m] for m in markets] + ([markets] if mode != "holdout" else [])
        assert [change["after"]["exchanges"] for change in changes] == expected * 3
        assert [change["item"] for change in changes] == [row["name"] for row in rows for _ in expected]
        saved[0]["exchanges"].append("hyperliquid")
        proposal = service.proposals[review["proposal_id"]]
        result = await service.approve(owner, proposal.id, proposal.payload_digest, chat)
        assert base == original
        assert review["preview"]["job_count"] == len(queued) == result["queued_count"]
        if version == "v9":
            assert validated == queued
        assert [job["backtest"]["exchanges"] for job in queued] == (([["hyperliquid"]] if configured else []) + expected) * 3
        assert [d["exchanges"] for d in result["queued"] if "validation" in d] == expected * 3
        for job, detail in zip(queued, result["queued"], strict=True):
            if "validation" in detail:
                assert "scenarios" not in job["backtest"]
                if detail["validation"] != "full_timerange":
                    assert all(job["backtest"][k] == v for k, v in window.items())

    asyncio.run(scenario())


@pytest.mark.parametrize("version", ["v8", "v9"])
def test_holdout_inheritance_and_scenario_fields(version):
    """A market-looking label alone never changes markets and window patches remain isolated."""
    base = dict(config_version=version + ".1.0", bot={"long": {"risk": {"value": 2}}},
                backtest={"exchanges": ["bybit", "hyperliquid"], "starting_balance": 1000})
    holdout = dict(label="holdout_bybit", start_date="2026-09-01", end_date="2026-12-25",
                   coins=["HYPE"], ignored_coins=["ETH"], coin_sources={"HYPE": "bybit"},
                   overrides={"bot.long.risk.value": 3, "backtest.starting_balance": 500})
    period = ai_capabilities._holdout_period(holdout, 0, base["backtest"], set(base["backtest"]["exchanges"]))
    cfg = ai_capabilities._standalone_validation_config(base, period, "validation")
    assert cfg["backtest"]["exchanges"] == ["bybit", "hyperliquid"]
    assert cfg["bot"]["long"]["risk"]["value"] == 3 and base["bot"]["long"]["risk"]["value"] == 2
    assert cfg["backtest"]["starting_balance"] == 500 and cfg["backtest"]["coin_sources"] == {"HYPE": "bybit"}
    for side in ("long", "short"):
        if version == "v9":
            assert cfg["bot"][side]["universe"] == {"approved_coins": ["HYPE"], "ignored_coins": ["ETH"]}
        else:
            assert cfg["live"]["approved_coins"][side] == ["HYPE"]
            assert cfg["live"]["ignored_coins"][side] == ["ETH"]


@pytest.mark.parametrize("bad", [{"exchanges": "bybit"}, {"exchanges": ["unknown"]}, {"exchanges": []},
                                 {"exchanges": ["bybit", "bybit"]}, {"exchanges": [{}]}, {"coins": []},
                                 {"overrides": {"backtest.exchanges": ["bybit"]}},
                                 {"overrides": {"backtest.base_dir": "/tmp/other"}}])
def test_invalid_holdout_fields_cannot_fall_back_to_combined(bad):
    """Invalid explicit data cannot silently widen a holdout or redirect a job."""
    base = {"backtest": {"exchanges": ["bybit", "hyperliquid"]}}
    with pytest.raises(AICapabilityError):
        period = ai_capabilities._holdout_period(dict(bad, start_date="2026-09-01", end_date="2026-12-25"),
                                                0, base["backtest"], set(base["backtest"]["exchanges"]))
        ai_capabilities._standalone_validation_config(base, period, "validation")


def test_old_holdout_review_cannot_queue_combined_jobs(tmp_path, monkeypatch):
    """A pending review from before the exchange fix must be replaced, never guessed or replayed."""
    service = AICapabilityService(tmp_path / "old")
    monkeypatch.setattr(service, "_execute_proposal", lambda *_: pytest.fail("Unverified holdout queued"))

    async def scenario():
        """The obsolete card cannot block a corrected proposal."""
        owner, chat = "a" * 32, "b" * 32
        old = await service._create_custom_proposal(owner, chat, "queue_backtests", "old",
                    {"validation_mode": "holdout", "version": "v9", "kind": "pareto"}, {})
        proposal = service.proposals[old["proposal_id"]]
        with pytest.raises(AICapabilityError, match="new review"):
            await service.approve(owner, proposal.id, proposal.payload_digest, chat)
        assert not await service.list_proposals(owner, chat)

    asyncio.run(scenario())
