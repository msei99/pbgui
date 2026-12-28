"""Focused tests for PB8 optimize config, queue, results, and arbitration contracts."""

from __future__ import annotations

import asyncio
import copy
import json
import os
import threading
from pathlib import Path
from types import SimpleNamespace

import httpx
import msgpack
import psutil
import pytest
from fastapi import FastAPI, HTTPException
from starlette.requests import Request

from backend.optimize import optimize_autostart
from api import optimize_v8
from backend.pb8.pb8_config import PB8ConfigurationError, PB8RuntimeBusyError


def test_scenario_template_preview_uses_shared_deterministic_generator(monkeypatch) -> None:
    """The authenticated API boundary returns shared generator output unchanged."""
    expected = {"training_scenarios": [{"label": "train_01"}], "holdout_scenarios": []}
    calls = []
    monkeypatch.setattr(optimize_v8, "generate_scenario_template", lambda body: calls.append(body) or expected)

    assert optimize_v8.preview_scenario_template({"template": "rolling_windows"}, session=None) is expected
    assert calls == [{"template": "rolling_windows"}]


def test_scenario_template_discovery_lists_supported_generators() -> None:
    """The authenticated discovery route exposes the deterministic template IDs."""
    payload = optimize_v8.get_scenario_templates(session=None)

    assert [item["id"] for item in payload["templates"]] == ["rolling_windows", "walk_forward", "sweep_cycles"]


def test_scenario_template_preview_maps_validation_error_to_422(monkeypatch) -> None:
    """Invalid generator input is logged and exposed as a FastAPI validation response."""
    warnings = []
    monkeypatch.setattr(
        optimize_v8,
        "generate_scenario_template",
        lambda _body: (_ for _ in ()).throw(optimize_v8.ScenarioTemplateError("invalid window")),
    )
    monkeypatch.setattr(optimize_v8, "_log", lambda service, message, **kwargs: warnings.append((service, message, kwargs)))

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.preview_scenario_template({}, session=None)

    assert exc_info.value.status_code == 422
    assert exc_info.value.detail == "invalid window"
    assert "invalid window" in warnings[0][1]


def test_ohlcv_start_date_routes_start_poll_and_stop_owned_job(monkeypatch) -> None:
    """Authenticated Optimize routes expose the transient lookup lifecycle."""
    expected = {"job_id": "abc123def456", "status": "queued"}
    calls = []
    monkeypatch.setattr(
        optimize_v8,
        "start_pb8_ohlcv_start_date_job",
        lambda config: calls.append(config) or expected,
    )
    monkeypatch.setattr(optimize_v8, "get_pb8_ohlcv_start_date_job", lambda job_id: {**expected, "job_id": job_id, "status": "running"})
    monkeypatch.setattr(optimize_v8, "stop_pb8_ohlcv_start_date_job", lambda job_id: {**expected, "job_id": job_id, "status": "stopping"})

    started = optimize_v8.start_ohlcv_start_date_lookup({"config": {"backtest": {}}}, None)
    polled = optimize_v8.get_ohlcv_start_date_lookup("abc123def456", None)
    stopped = optimize_v8.stop_ohlcv_start_date_lookup("abc123def456", None)

    assert started is expected
    assert calls == [{"backtest": {}}]
    assert polled["status"] == "running"
    assert stopped["status"] == "stopping"


def test_ohlcv_start_date_start_error_does_not_expose_exception(monkeypatch) -> None:
    """Unexpected startup failures never leak their text through responses or logs."""
    logs = []
    monkeypatch.setattr(
        optimize_v8, "start_pb8_ohlcv_start_date_job",
        lambda _config: (_ for _ in ()).throw(RuntimeError("secret-token-123")),
    )
    monkeypatch.setattr(optimize_v8, "_log", lambda *args, **kwargs: logs.append((args, kwargs)))

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.start_ohlcv_start_date_lookup({"config": {}}, None)

    assert exc_info.value.status_code == 422
    assert "secret-token-123" not in exc_info.value.detail
    assert "secret-token-123" not in repr(logs)


@pytest.fixture
def optimize_v8_roots(tmp_path, monkeypatch):
    """Redirect every PB8 optimize managed root to isolated test storage."""
    data = tmp_path / "data"
    configs = data / "opt_v8"
    queue = data / "opt_v8_queue"
    logs = data / "logs" / "optimizes_v8"
    results = tmp_path / "pb8" / "optimize_results"
    backtests = tmp_path / "pb8" / "backtests" / "pbgui"
    v7_configs = data / "opt_v7"
    for path in (configs, queue, logs, results, backtests, v7_configs):
        path.mkdir(parents=True)
    monkeypatch.setattr(optimize_v8, "_configs_dir", lambda: configs)
    monkeypatch.setattr(optimize_v8, "_data_dir", lambda: data)
    monkeypatch.setattr(optimize_v8, "_queue_dir", lambda: queue)
    monkeypatch.setattr(optimize_v8, "_log_dir", lambda: logs)
    monkeypatch.setattr(optimize_v8, "_results_root", lambda: results)
    monkeypatch.setattr(optimize_v8, "_backtests_root", lambda: backtests)
    monkeypatch.setattr(optimize_v8, "_backtest_count_scans_accepting", True)
    monkeypatch.setattr(optimize_v8, "_v7_configs_dir", lambda: v7_configs)
    monkeypatch.setattr(optimize_v8, "prepare_pb8_config", lambda config, **kwargs: copy.deepcopy(config))
    monkeypatch.setattr(optimize_v8, "load_pb8_config", lambda path: json.loads(Path(path).read_text(encoding="utf-8")))
    monkeypatch.setattr("backend.pb8.pb8_config.load_pb8_config", optimize_v8.load_pb8_config)
    monkeypatch.setattr(optimize_v8, "validate_pb8_override_bundle", lambda _path: None)
    monkeypatch.setattr(optimize_v8, "validate_pb8_optimizer_overrides", lambda _config, **_kwargs: None)
    with optimize_v8._result_progress_cache_lock:
        optimize_v8._result_progress_cache.clear()
    with optimize_v8._result_listing_cache_lock:
        optimize_v8._result_listing_cache.clear()
    with optimize_v8._active_eval_count_cache_lock:
        optimize_v8._active_eval_count_cache.clear()
    with optimize_v8._backtest_count_cache_lock:
        optimize_v8._backtest_count_cache.clear()
    with optimize_v8._config_summary_cache_lock:
        optimize_v8._config_summary_cache.clear()
    with optimize_v8._pareto_list_cache_lock:
        optimize_v8._pareto_list_cache.clear()
        optimize_v8._pareto_warning_cache.clear()
    with optimize_v8._migration_draft_lock:
        optimize_v8._migration_drafts.clear()
    return configs, queue, logs, results


def test_main_page_renders_when_pb8_runtime_metadata_is_unavailable(monkeypatch) -> None:
    """An incomplete PB8 update should produce a diagnosable page instead of HTTP 500."""

    monkeypatch.setattr(
        optimize_v8,
        "get_pb8_optimize_metadata",
        lambda **_kwargs: (_ for _ in ()).throw(PB8ConfigurationError("PB8 update incomplete")),
    )
    warnings = []
    monkeypatch.setattr(optimize_v8, "_log", lambda service, message, **kwargs: warnings.append((service, message, kwargs)))
    request = Request({
        "type": "http",
        "scheme": "http",
        "server": ("testserver", 80),
        "path": "/api/optimize-v8/main_page",
        "query_string": b"",
        "headers": [],
    })

    response = optimize_v8.main_page(request, session=None)

    assert response.status_code == 200
    assert b"%%LIMITS_META%%" not in response.body
    assert warnings and warnings[0][2]["level"] == "WARNING"


def test_metadata_reports_incompatible_pb8_rust_extension(monkeypatch) -> None:
    """A Python/Rust optimizer schema mismatch should direct users to rebuild PB8."""
    raw_error = "optimize bound long_entry_ema_span_0 does not map to bot.long.entry_ema_span_0"
    monkeypatch.setattr(
        optimize_v8,
        "get_pb8_optimize_metadata",
        lambda **_kwargs: (_ for _ in ()).throw(PB8ConfigurationError(raw_error)),
    )
    warnings = []
    monkeypatch.setattr(optimize_v8, "_log", lambda service, message, **kwargs: warnings.append(message))

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.get_metadata(session=None)

    assert exc_info.value.status_code == 503
    assert exc_info.value.detail == (
        "PB8 optimizer metadata is incompatible with the installed Rust extension. "
        "Run Update PB8 to rebuild the PB8 runtime."
    )
    assert warnings == [f"Loading PB8 optimize metadata failed: {raw_error}"]


@pytest.mark.parametrize("optional", [
    {},
    {"backends": None, "optimize_defaults": None, "pymoo": None, "strategies": None},
    {"backends": [], "optimize_defaults": {}, "pymoo": {}, "strategies": []},
    {"backends": ["gpu", "pymoo"], "optimize_defaults": {"backend": "gpu", "bounds": {"long": {}}},
     "pymoo": {"algorithms": ["auto", "nsga3"], "ref_dir_methods": ["das_dennis"]},
     "strategies": ["ema_anchor"]},
    {"optimize_defaults": {"backend": None}, "pymoo": {"algorithms": [], "ref_dir_methods": None}},
])
def test_static_metadata_routes_preserve_full_response_contract(monkeypatch, optional) -> None:
    """Small responses equal the previous full-metadata projections for all defaults."""
    metadata = {
        "template": {"bot": {"long": {"entry": 0}}, "optimize": {"backend": "pymoo"}},
        "bot_parameter_paths": ["bot.short.skip", "bot.long.entry", "bot.long.nested.value"],
        "limits": {"metrics": ["adg"]},
        "backend_contract": {"contract_version": 1, "items": {"gpu": {"available": False}}},
        **optional,
    }
    calls = []
    def load(*, include_backend_contract=True):
        """Simulate the same cached runtime metadata with optional enrichment."""
        calls.append(include_backend_contract)
        return copy.deepcopy({key: value for key, value in metadata.items()
                              if include_backend_contract or key != "backend_contract"})
    monkeypatch.setattr(optimize_v8, "get_pb8_optimize_metadata", load)
    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {
        "autostart": "TRUE", "cpu": "3", "cpu_override": "False", "use_pbgui_market_data": "True"})
    monkeypatch.setattr(optimize_v8.multiprocessing, "cpu_count", lambda: 8)
    monkeypatch.setattr(optimize_v8, "get_pb8_exchange_metadata", lambda: {"optimize": ["binance", "weex"]})
    app = FastAPI()
    app.include_router(optimize_v8.router, prefix="/api/optimize-v8")
    app.dependency_overrides[optimize_v8.require_auth] = lambda: None
    async def fetch():
        """Exercise actual authenticated routes in an isolated ASGI app."""
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            return [await http.get("/api/optimize-v8" + path)
                    for path in ("/settings", "/bot-params", "/configs/new-config", "/metadata")]
    settings, params, config, full = asyncio.run(fetch())
    assert all(response.status_code == 200 for response in (settings, params, config, full))
    assert settings.json() == {
        "autostart": True, "cpu": 3, "cpu_override": False, "use_pbgui_market_data": True,
        "cpu_max": 8, "host_cpu_count": 8,
        "optimize_backend_options": metadata.get("backends") or [],
        "optimize_backend_default": (metadata.get("optimize_defaults") or {}).get("backend", "pymoo"),
        "pymoo_algorithm_options": (metadata.get("pymoo") or {}).get("algorithms") or [],
        "pymoo_ref_dir_method_options": (metadata.get("pymoo") or {}).get("ref_dir_methods") or [],
        "optimize_defaults": metadata.get("optimize_defaults") or {},
        "strategies": metadata.get("strategies") or [],
        "hsl_signal_modes": ["coin", "pside", "unified"], "exchange_options": ["binance", "weex"],
    }
    assert params.json() == {"params": [{"key": "entry"}, {"key": "nested.value"}]}
    assert config.json() == {"config": metadata["template"], "param_status": {}}
    assert full.json() == metadata
    assert calls == [False, False, False, True]
    for path in ("/settings", "/bot-params", "/configs/new-config", "/metadata"):
        route = next(route for route in optimize_v8.router.routes if route.path == path and "GET" in route.methods)
        assert not any(param.name == "include_backend_contract" for param in route.dependant.query_params)
        assert any(dependency.call is optimize_v8.require_auth for dependency in route.dependant.dependencies)


@pytest.mark.parametrize("endpoint", ["get_settings", "get_bot_params", "new_config", "get_metadata"])
@pytest.mark.parametrize("rust_error", [False, True])
def test_metadata_consumers_keep_logged_503_errors(monkeypatch, endpoint, rust_error) -> None:
    """Every metadata route keeps the same runtime and Rust incompatibility diagnostics."""
    raw = ("optimize bound long_entry does not map to bot.long.entry" if rust_error
           else "PB8 update incomplete")
    calls, messages = [], []
    def load(*, include_backend_contract=True):
        """Fail before returning any runtime metadata."""
        calls.append(include_backend_contract)
        raise PB8ConfigurationError(raw)
    monkeypatch.setattr(optimize_v8, "get_pb8_optimize_metadata", load)
    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {})
    monkeypatch.setattr(optimize_v8, "_log", lambda *args, **kwargs: messages.append((args, kwargs)))
    with pytest.raises(HTTPException) as error:
        getattr(optimize_v8, endpoint)(session=None)
    assert error.value.status_code == 503
    assert error.value.detail == (
        "PB8 optimizer metadata is incompatible with the installed Rust extension. "
        "Run Update PB8 to rebuild the PB8 runtime." if rust_error else raw)
    assert calls == [endpoint == "get_metadata"]
    assert messages


def test_main_page_uses_static_limits_without_backend_contract(monkeypatch) -> None:
    """Page rendering reads the same limits without a GPU capability request."""
    calls = []
    limits = {"metrics": ["adg"], "statistics": ["mean"]}
    def load(*, include_backend_contract=True):
        """Record the page's internal metadata mode."""
        calls.append(include_backend_contract)
        return {"limits": limits}
    monkeypatch.setattr(optimize_v8, "get_pb8_optimize_metadata", load)
    request = Request({"type": "http", "scheme": "http", "server": ("testserver", 80),
                       "path": "/api/optimize-v8/main_page", "query_string": b"", "headers": []})
    response = optimize_v8.main_page(request, session=None)
    assert response.status_code == 200
    assert json.dumps(limits).encode() in response.body
    assert calls == [False]


@pytest.fixture
def dash_runtime_roots(optimize_v8_roots):
    """Open Dash admission with clean in-memory state below the isolated data root."""
    with optimize_v8._dash_lock:
        optimize_v8._dash_sessions.clear()
        optimize_v8._dash_pending_sessions.clear()
        optimize_v8._dash_admission_open = True
    yield optimize_v8_roots
    with optimize_v8._dash_lock:
        optimize_v8._dash_sessions.clear()
        optimize_v8._dash_pending_sessions.clear()
        optimize_v8._dash_admission_open = False


def _full_pb8_config() -> dict:
    """Return a compact config containing all strategies and uncommon optimizer controls."""
    strategy_defaults = {
        "trailing_martingale": {"entry": {"grid_spacing_pct": 0.01}},
        "ema_anchor": {"entry": {"ema_dist": -0.02}},
        "trailing_grid_v7": {"entry": {"grid_spacing_pct": 0.03}},
    }
    strategy_bounds = {
        "trailing_martingale": {"entry": {"grid_spacing_pct": [0.001, 0.1]}},
        "ema_anchor": {"entry": {"ema_dist": [-0.2, 0.0]}},
        "trailing_grid_v7": {"entry": {"grid_spacing_pct": [0.001, 0.2]}},
    }
    return {
        "config_version": "v8.0.0",
        "backtest": {"exchanges": ["bybit", "binance"], "start_date": "2022-01-01", "end_date": "2026-01-01"},
        "live": {"strategy_kind": "ema_anchor"},
        "bot": {
            "long": {"strategy": copy.deepcopy(strategy_defaults), "risk": {"n_positions": 5}},
            "short": {"strategy": copy.deepcopy(strategy_defaults), "risk": {"n_positions": 3}},
        },
        "optimize": {
            "backend": "pymoo",
            "seed": 12345,
            "n_cpus": 7,
            "bounds": {
                "long": {"strategy": copy.deepcopy(strategy_bounds)},
                "short": {"strategy": copy.deepcopy(strategy_bounds)},
            },
            "pymoo": {
                "algorithm": "nsga3",
                "algorithms": {"nsga2": {}, "nsga3": {"ref_dirs": {"method": "das_dennis", "n_partitions": 8}}},
                "shared": {"eliminate_duplicates": False, "mutation_prob_var": 0.2},
            },
            "scoring": [{"metric": "adg_strategy_eq", "goal": "max"}],
            "limits": [{"metric": "drawdown_worst_strategy_eq", "penalize_if": "greater_than", "value": 0.5}],
            "fixed_params": ["bot.long.risk.n_positions"],
            "fixed_runtime_overrides": {"bot.short.risk.n_positions": 2},
            "enable_overrides": ["mirror_short_from_long"],
            "write_all_results": True,
            "compress_results_file": False,
        },
        "pbgui": {
            "optimize_runtime": {
                "mode": "fresh",
                "fine_tune_params": ["bot.long.risk.n_positions"],
                "polish_percentage": 10,
                "polish_bounds_mode": "override-all",
            },
            "additional_parameters": {"future_runtime_option": {"enabled": True}},
        },
    }


def _forager_search_config() -> dict:
    """Return a compact active-side config with tunable forager signals."""
    return {
        "backtest": {"exchanges": ["bybit"]},
        "bot": {
            "long": {
                "risk": {"n_positions": 1, "total_wallet_exposure_limit": 2.0},
                "forager": {
                    "score_weights": {"ema_readiness": 0.3, "volume": 0.4, "volatility": 0.3},
                    "volume_drop_pct": 0.0,
                    "volume_ema_span_1m": 1400.0,
                    "volatility_ema_span_1m": 360.0,
                },
            },
            "short": {"risk": {"n_positions": 0, "total_wallet_exposure_limit": 0.0}},
        },
        "optimize": {
            "bounds": {
                "long": {
                    "forager": {
                        "score_weights_volume": [0.0, 1.0, 0.01],
                        "score_weights_volatility": [0.0, 1.0, 0.01],
                        "volume_drop_pct": [0.0, 0.0, 0.01],
                        "volume_ema_span_1m": [0.0, 0.0, 1.0],
                        "volatility_ema_span_1m": [0.0, 0.0, 1.0],
                    }
                }
            },
            "fixed_params": [],
        },
    }


def _write_all_results(path: Path, *entries: dict) -> None:
    """Write complete MessagePack records to one isolated result artifact."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"".join(msgpack.packb(entry, use_bin_type=True) for entry in entries))


def _make_resumable_result(result: Path, config: dict | None = None) -> Path:
    """Create the minimum native artifacts required for exact PB8 resume."""
    result.mkdir(parents=True, exist_ok=True)
    (result / "checkpoint.pkl").write_bytes(b"managed-test-checkpoint")
    _write_all_results(result / "all_results.bin", copy.deepcopy(config or _full_pb8_config()))
    return result


def test_config_bundle_round_trips_all_strategies_and_optimizer_options(optimize_v8_roots) -> None:
    """PB8 nested strategies, bounds, backends, and expert fields must survive save/load unchanged."""
    config = _full_pb8_config()
    optimize_v8.save_config("all-options", config, session=None)
    loaded = optimize_v8.get_config("all-options", None)["config"]

    assert loaded["live"]["strategy_kind"] == "ema_anchor"
    assert set(loaded["bot"]["long"]["strategy"]) == {"trailing_martingale", "ema_anchor", "trailing_grid_v7"}
    assert set(loaded["optimize"]["bounds"]["long"]["strategy"]) == {
        "trailing_martingale",
        "ema_anchor",
        "trailing_grid_v7",
    }
    assert loaded["optimize"]["pymoo"]["algorithms"]["nsga3"]["ref_dirs"]["n_partitions"] == 8
    assert loaded["optimize"]["fixed_runtime_overrides"] == {"bot.short.risk.n_positions": 2}
    assert loaded["pbgui"]["additional_parameters"]["future_runtime_option"]["enabled"] is True


def test_open_reports_native_changes_until_explicit_save(optimize_v8_roots, monkeypatch) -> None:
    """Optimize reports default additions/removals without changing files before Save."""
    config = _full_pb8_config()
    config["optimize"]["backend"] = "gpu"
    config["optimize"]["n_cpus"] = None
    optimize_v8.save_config("old-config", config, session=None)
    path = optimize_v8._config_file("old-config")
    original = json.loads(path.read_text())
    original["live"]["retired_option"] = 7
    original["bot"]["long"].setdefault("hsl", {}).pop("scale_budget_with_excess_allowance", None)
    path.write_text(json.dumps(original))
    disk_before = path.read_bytes()

    def native_load(source):
        prepared = json.loads(Path(source).read_text())
        prepared["bot"]["long"]["hsl"]["scale_budget_with_excess_allowance"] = False
        prepared["live"].pop("retired_option", None)
        return prepared

    monkeypatch.setattr(optimize_v8, "load_pb8_config", native_load)
    for _ in range(2):
        opened = optimize_v8.get_config("old-config", session=None)
        changes = opened["param_status"]["config_changes"]
        assert changes["bot.long.hsl.scale_budget_with_excess_allowance"]["added"] is True
        assert changes["live.retired_option"]["removed"] is True
        assert "optimize.n_cpus" not in changes
        assert path.read_bytes() == disk_before
    optimize_v8.save_config("old-config", {"config": opened["config"]}, session=None)
    reopened = optimize_v8.get_config("old-config", session=None)
    assert reopened["param_status"]["config_changes"] == {}
    assert reopened["config"]["optimize"]["n_cpus"] is None


def test_save_and_queue_reject_strategy_incompatible_optimizer_overrides(
    optimize_v8_roots, monkeypatch
) -> None:
    """Invalid native optimizer helpers must fail before persistence or detached launch."""
    config = _full_pb8_config()
    config["optimize"]["enable_overrides"] = ["forward_tp_grid"]

    def reject(candidate, **_kwargs):
        if "forward_tp_grid" in candidate.get("optimize", {}).get("enable_overrides", []):
            raise PB8ConfigurationError(
                "optimizer override requires live.strategy_kind = 'trailing_grid_v7'; got 'ema_anchor'"
            )

    monkeypatch.setattr(optimize_v8, "validate_pb8_optimizer_overrides", reject)

    with pytest.raises(HTTPException) as save_error:
        optimize_v8.save_config("invalid-override", config, session=None)
    assert save_error.value.status_code == 422
    assert "trailing_grid_v7" in str(save_error.value.detail)

    config_dir = optimize_v8._config_dir("legacy-invalid-override")
    config_dir.mkdir(parents=True)
    optimize_v8._write_json(config_dir / optimize_v8._CONFIG_FILENAME, config)
    with pytest.raises(HTTPException) as queue_error:
        optimize_v8.add_to_queue({"name": "legacy-invalid-override"}, session=None)
    assert queue_error.value.status_code == 422
    assert "trailing_grid_v7" in str(queue_error.value.detail)

    monkeypatch.setattr(optimize_v8, "validate_pb8_optimizer_overrides", lambda _config, **_kwargs: None)
    filename = optimize_v8.add_to_queue({"name": "legacy-invalid-override"}, session=None)["filename"]
    released = []
    monkeypatch.setattr(optimize_v8, "validate_pb8_optimizer_overrides", reject)
    monkeypatch.setattr(
        optimize_v8,
        "acquire_master_runtime_lock",
        lambda _root: SimpleNamespace(release=lambda: released.append(True)),
    )
    with pytest.raises(HTTPException) as launch_error:
        optimize_v8._worker.launch(filename)
    assert launch_error.value.status_code == 422
    assert "trailing_grid_v7" in str(launch_error.value.detail)
    assert released == [True]


def test_gpu_queue_rejects_unavailable_runtime_before_snapshot(optimize_v8_roots, monkeypatch) -> None:
    """An unavailable GPU backend must fail before queue artifacts are created."""
    _configs, queue, _logs, _results = optimize_v8_roots
    config = _full_pb8_config()
    config["optimize"]["backend"] = "gpu"
    optimize_v8.save_config("gpu-unavailable", config, session=None)
    monkeypatch.setattr(
        optimize_v8,
        "validate_pb8_optimize_preflight",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            PB8ConfigurationError("PB8 GPU optimization requires Apple Silicon and Apple MPS.")
        ),
    )

    with pytest.raises(HTTPException) as error:
        optimize_v8.add_to_queue({"name": "gpu-unavailable"}, session=None)

    assert error.value.status_code == 422
    assert "Apple MPS" in str(error.value.detail)
    assert list(queue.glob("*.json")) == []
    assert not (queue / "snapshots").exists()


def test_gpu_log_status_parses_exact_dispatch_halving_and_completion() -> None:
    """Current PB8 GPU human logs must populate the structured progress contract."""
    parsed = optimize_v8._parse_optimize_log_status(
        "2026-08-29T10:00:00Z INFO Selected optimizer backend: gpu\n"
        "2026-08-29T10:00:01Z INFO GPU proxy dispatch progress | strategy=trailing_martingale chunks=2/8 candidates=1024/4096 elapsed=3.5s eta=10.5s\n"
        "2026-08-29T10:00:02Z INFO GPU successive halving | gen=9 rungs=25%:4096,50%:2048,100%:1024 full_history=1024/4096\n"
        "2026-08-29T10:00:03Z INFO GPU optimize | gen=10 proxy=7168 (2048.0/s) exact=80 inflight=8\n"
        "2026-08-29T10:00:04Z INFO GPU optimization complete | generations=11 proxy=8192 exact=100 wall=5.0s\n"
    )

    assert parsed["backend"] == "gpu"
    assert parsed["algorithm"] == "nsga2"
    assert parsed["phase"] == "complete"
    assert parsed["generation"] == 11
    assert parsed["proxy_evaluations"] == 8192
    assert parsed["exact_evaluations"] == parsed["evaluations"] == 100
    assert parsed["exact_inflight"] == 0
    assert parsed["dispatch"]["chunks_total"] == 8
    assert parsed["halving"]["full_history"] == 1024


def test_gpu_log_status_parses_current_pb8_temporal_replay() -> None:
    """PB8 suite replay context and bar progress remain visible in PBGui."""
    parsed = optimize_v8._parse_optimize_log_status(
        "2026-09-21T10:00:00Z INFO GPU temporal replay progress | "
        "suite_pass=2/7 scenarios=train_02 exchange=combined history=50.0% "
        "replay=12 candidates=4096 bars=250000/1000000 elapsed=40.0s\n"
    )

    assert parsed["backend"] == "gpu"
    assert parsed["stage"] == "proxy_replay"
    assert parsed["replay"] == {
        "state": "progress",
        "id": 12,
        "candidates": 4096,
        "bars_completed": 250000,
        "bars_total": 1000000,
        "elapsed_seconds": 40.0,
        "eta_seconds": 120.0,
        "suite_pass": 2,
        "suite_passes": 7,
        "scenarios": "train_02",
        "exchange": "combined",
        "history_percent": 50.0,
    }


@pytest.mark.parametrize(
    ("section", "key", "value", "expected_field"),
    [
        ("optimize", "gpu", {"successive_halving": {"enabled": True}}, "optimize.gpu"),
        ("backtest", "reducer", {"default": "median"}, "backtest.reducer"),
    ],
)
def test_resume_compatibility_includes_gpu_checkpoint_identity(section, key, value, expected_field) -> None:
    """GPU and canonical reducer changes must be visible before native resume starts."""
    original = _full_pb8_config()
    changed = copy.deepcopy(original)
    changed.setdefault(section, {})[key] = value

    fields = optimize_v8._resume_compatibility_fields(changed)

    assert fields[expected_field] == value
    assert fields[expected_field] != optimize_v8._resume_compatibility_fields(original)[expected_field]


def test_pb81_scenario_bases_survive_config_and_queue_round_trip(optimize_v8_roots) -> None:
    """PB8.1 objective, scoring, and limit scenario selection must remain structurally exact."""
    config = _full_pb8_config()
    config["config_version"] = "v8.1.0"
    config["backtest"].update(
        {
            "suite_enabled": True,
            "scenarios": [{"label": "bull"}, {"label": "bear"}],
            "aggregate": {"default": "mean"},
        }
    )
    config["optimize"]["objective_scenario"] = "bull"
    config["optimize"]["scoring"] = [
        {"metric": "adg_strategy_eq", "goal": "max"},
        {"metric": "sharpe_ratio_strategy_eq", "goal": "max", "scenario": None, "aggregate": "median"},
        {"metric": "drawdown_worst_strategy_eq", "goal": "min", "scenario": "bear"},
    ]
    config["optimize"]["limits"] = [
        {"metric": "drawdown_worst_strategy_eq", "penalize_if": "greater_than", "value": 0.5},
        {"metric": "drawdown_worst_strategy_eq", "penalize_if": "greater_than", "scenario": None, "stat": "max", "value": 0.4},
        {"metric": "drawdown_worst_strategy_eq", "penalize_if": "greater_than", "scenario": "bear", "value": 0.3},
    ]

    optimize_v8.save_config("scenario-bases", config, session=None)
    loaded = optimize_v8.get_config("scenario-bases", None)["config"]
    filename = optimize_v8.add_to_queue({"name": "scenario-bases"}, None)["filename"]
    snapshot = optimize_v8._read_json(optimize_v8._snapshot_file(filename))

    for candidate in (loaded, snapshot):
        assert candidate["optimize"]["objective_scenario"] == "bull"
        assert candidate["optimize"]["scoring"] == config["optimize"]["scoring"]
        assert candidate["optimize"]["limits"] == config["optimize"]["limits"]


def test_pb81_optimize_override_bundle_survives_save_duplicate_and_queue(
    optimize_v8_roots, monkeypatch
) -> None:
    """Optimize must stage, validate, duplicate, and snapshot referenced sparse overrides."""
    config = _full_pb8_config()
    config["config_version"] = "v8.1.0"
    config["coin_overrides"] = {"1000CATUSDT": {"override_config_path": "1000CATUSDT.json"}}
    overrides = {
        "1000CATUSDT.json": {
            "bot": {"long": {"risk": {"entry_cooldown_minutes": 0}}},
        }
    }
    validated = []
    monkeypatch.setattr(
        optimize_v8,
        "validate_pb8_override_bundle",
        lambda path: validated.append(Path(path)),
    )

    optimize_v8.save_config(
        "override-bundle",
        {"config": config, "override_configs": overrides},
        session=None,
    )
    loaded = optimize_v8.get_config("override-bundle", None)
    duplicated = optimize_v8.duplicate_config(
        "override-bundle", {"new_name": "override-copy"}, session=None
    )
    filename = optimize_v8.add_to_queue({"name": "override-copy"}, None)["filename"]
    queue_loaded = optimize_v8.get_queue_config(filename, None)

    assert loaded["override_configs"] == overrides
    assert duplicated["config"]["coin_overrides"] == config["coin_overrides"]
    assert queue_loaded["override_configs"] == overrides
    assert json.loads(
        (optimize_v8._snapshot_dir(filename) / "1000CATUSDT.json").read_text(encoding="utf-8")
    ) == overrides["1000CATUSDT.json"]
    assert len(validated) == 3
    assert validated[0].name == validated[1].name == optimize_v8._CONFIG_FILENAME
    assert validated[0].parent.name.startswith(".override-bundle.stage-")
    assert validated[1].parent.name.startswith(".override-copy.stage-")
    assert validated[2].name == optimize_v8._CONFIG_FILENAME
    assert validated[2].parent.name.startswith(f".{filename}.stage-")


def test_pb81_optimize_override_bundle_rejects_missing_file(optimize_v8_roots) -> None:
    """A config may not publish when one referenced sparse override is unavailable."""
    config = _full_pb8_config()
    config["coin_overrides"] = {"CAT": {"override_config_path": "CAT.json"}}

    with pytest.raises(HTTPException, match="Override config not supplied"):
        optimize_v8.save_config("missing-override", {"config": config, "override_configs": {}}, session=None)

    assert not optimize_v8._config_dir("missing-override").exists()


def test_config_save_moves_misplaced_hsl_values_to_pb8_bot_schema(optimize_v8_roots) -> None:
    """Old editor payloads must persist HSL values where PB8's loader accepts them."""
    config = _full_pb8_config()
    config["optimize"]["fixed_runtime_overrides"].update(
        {
            "bot.long.hsl.enabled": True,
            "bot.long.hsl.no_restart_drawdown_threshold": 0.75,
            "bot.long.hsl.restart_after_red_policy": "threshold",
        }
    )

    optimize_v8.save_config("hsl-schema", config, session=None)
    loaded = optimize_v8.get_config("hsl-schema", None)["config"]

    assert loaded["bot"]["long"]["hsl"] == {
        "enabled": True,
        "no_restart_drawdown_threshold": 0.75,
    }
    assert loaded["optimize"]["fixed_runtime_overrides"] == {
        "bot.short.risk.n_positions": 2,
        "bot.long.hsl.restart_after_red_policy": "threshold",
    }


def test_save_rejects_all_invalid_forager_span_ranges_together(optimize_v8_roots) -> None:
    """A search space must not emit Pareto configs that PB8 Backtest cannot reload."""
    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.save_config("invalid-forager", _forager_search_config(), session=None)

    assert exc_info.value.status_code == 422
    assert "volume_ema_span_1m must stay > 0" in exc_info.value.detail
    assert "volatility_ema_span_1m must stay > 0" in exc_info.value.detail
    assert not (optimize_v8_roots[0] / "invalid-forager").exists()


def test_forager_zero_spans_remain_valid_when_their_signals_are_fixed_off() -> None:
    """Zero spans remain available when no candidate can enable their signals."""
    config = _forager_search_config()
    forager_bounds = config["optimize"]["bounds"]["long"]["forager"]
    forager_bounds["score_weights_volume"] = [0.0, 0.0, 0.01]
    forager_bounds["score_weights_volatility"] = [0.0, 0.0, 0.01]
    config["bot"]["long"]["forager"]["score_weights"]["volume"] = 0.0
    config["bot"]["long"]["forager"]["score_weights"]["volatility"] = 0.0

    optimize_v8._validate_forager_optimize_search_space(config)


def test_fixed_forager_spans_use_current_positive_values() -> None:
    """Fixed span selectors must ignore dormant zero-valued optimize bounds."""
    config = _forager_search_config()
    config["optimize"]["fixed_params"] = [
        "bot.long.forager.volume_ema_span_1m",
        "bot.long.forager.volatility_ema_span_1m",
    ]

    optimize_v8._validate_forager_optimize_search_space(config)


def test_queue_snapshot_is_immutable_after_config_save(optimize_v8_roots) -> None:
    """Editing a managed config after queueing must not mutate the queued PB8 snapshot."""
    config = _full_pb8_config()
    config['live']['approved_coins'] = {'long':['ETH'], 'short':['ETH']}
    config['backtest'].update(start_date='2026-01-01', end_date='2026-01-02', candle_interval_minutes=1, suite_enabled=False)
    optimize_v8.save_config("immutable", config, session=None)
    filename = optimize_v8.add_to_queue({"name": "immutable"}, None)["filename"]
    snapshot_before = optimize_v8._read_json(optimize_v8._snapshot_file(filename))

    edited = copy.deepcopy(config)
    edited["optimize"]["seed"] = 999
    edited["backtest"]["end_date"] = "2026-02-01"
    optimize_v8.save_config("immutable", edited, session=None)

    snapshot_after = optimize_v8._read_json(optimize_v8._snapshot_file(filename))
    assert snapshot_before == snapshot_after
    assert snapshot_after["optimize"]["seed"] == 12345
    assert optimize_v8._queue_item(optimize_v8._queue_file(filename))["estimated_coin_candles"] == 5760


def test_queue_operation_id_is_persistently_idempotent(optimize_v8_roots) -> None:
    """Retrying one approved AI queue operation must return the original record."""
    _configs, queue, _logs, _results = optimize_v8_roots
    config = _full_pb8_config()
    operation_id = "a" * 32

    first = optimize_v8._create_queue_record(
        "idempotent",
        config,
        {"mode": "fresh", "source": ""},
        {},
        operation_id=operation_id,
    )
    second = optimize_v8._create_queue_record(
        "idempotent",
        config,
        {"mode": "fresh", "source": ""},
        {},
        operation_id=operation_id,
    )

    assert second == {"ok": True, "filename": first["filename"], "idempotent": True}
    records = list(queue.glob("*.json"))
    assert len(records) == 1
    assert json.loads(records[0].read_text(encoding="utf-8"))["operation_id"] == operation_id


@pytest.mark.parametrize('schema,runtime', [('v8.6.0', 'v8'), ('v9.0.0', 'v9')])
def test_loop_ownership_exists_in_first_published_queue_record(optimize_v8_roots, monkeypatch, schema, runtime):
    """A crash after the first public write must never leave an autostartable unowned job."""
    config = _full_pb8_config()
    config['config_version'] = schema
    written = []
    original = optimize_v8._write_json
    def observe(path, value):
        """Inspect the exact first publication while retaining actual atomic fixture writes."""
        if path.parent == optimize_v8._queue_dir() and value.get('filename'):
            written.append(copy.deepcopy(value))
        return original(path, value)
    monkeypatch.setattr(optimize_v8, '_write_json', observe)
    identity = {'loop_id': 'a'*32, 'loop_owner': 'b'*32}
    result = optimize_v8._create_queue_record('owned', config, {'mode': 'fresh', 'source': ''}, {},
        operation_id='c'*32, loop_identity=identity)
    assert len(written) == 1
    assert all(written[0][key] == value for key, value in {**identity, 'loop_runtime': runtime}.items())
    replay = optimize_v8._create_queue_record('owned', config, {'mode': 'fresh', 'source': ''}, {},
        operation_id='c'*32, loop_identity=identity)
    assert replay['filename'] == result['filename'] and replay['idempotent']
    with pytest.raises(ValueError, match='different AI Loop'):
        optimize_v8._create_queue_record('owned', config, {'mode': 'fresh', 'source': ''}, {}, operation_id='c'*32)
    with pytest.raises(ValueError, match='different AI Loop'):
        optimize_v8._create_queue_record('owned', config, {'mode': 'fresh', 'source': ''}, {},
            operation_id='c'*32, loop_identity={**identity, 'loop_owner': 'd'*32})
    assert optimize_v8._read_json(optimize_v8._queue_file(result['filename']))['loop_owner'] == 'b'*32


def test_reviewed_creation_checks_final_preparation_before_publication(optimize_v8_roots, monkeypatch):
    """A second normalization cannot write values omitted from the user's reviewed diff."""
    config = _full_pb8_config()
    expected = optimize_v8.prepare_pb8_config(optimize_v8._normalize_config(config, 'reviewed'))
    original = optimize_v8.prepare_pb8_config
    def changed(value, **kwargs):
        """Simulate runtime normalization changing between review and persistence."""
        result = original(value, **kwargs)
        result['optimize']['iters'] = result['optimize'].get('iters', 256) + 1
        return result
    monkeypatch.setattr(optimize_v8, 'prepare_pb8_config', changed)
    with pytest.raises(HTTPException, match='preparation changed after review'):
        optimize_v8._save_config_bundle('reviewed', config, create_only=True, override_payloads={}, expected_config=expected)
    assert not optimize_v8._config_dir('reviewed').exists()


def test_config_lock_recovers_interrupted_bundle_swap(optimize_v8_roots) -> None:
    """A bundle backup left between atomic renames must become the authoritative config again."""
    configs, _queue, _logs, _results = optimize_v8_roots
    backup = configs / f".recover-me.backup-{'a' * 32}"
    backup.mkdir()
    (backup / "optimize.json").write_text(json.dumps(_full_pb8_config()), encoding="utf-8")

    with optimize_v8._config_lock():
        pass

    assert (configs / "recover-me" / "optimize.json").is_file()
    assert not backup.exists()


def test_fresh_pareto_and_checkpoint_actions_are_distinct(optimize_v8_roots) -> None:
    """Fresh requeue, Pareto seeding, and checkpoint resume must persist separate next-launch modes."""
    _configs, _queue, _logs, results = optimize_v8_roots
    optimize_v8.save_config("modes", _full_pb8_config(), session=None)
    filename = optimize_v8.add_to_queue({"name": "modes"}, None)["filename"]
    result = results / "managed-result"
    pareto = result / "pareto" / "seed.json"
    pareto.parent.mkdir(parents=True)
    pareto.write_text(json.dumps(_full_pb8_config()), encoding="utf-8")
    _make_resumable_result(result)

    assert optimize_v8.requeue_fresh(filename, None)["mode"] == "fresh"
    assert optimize_v8.continue_from_pareto(filename, {"source": str(pareto)}, None)["mode"] == "pareto_seed"
    assert optimize_v8.resume_checkpoint(filename, {"source": str(result)}, None)["mode"] == "checkpoint_resume"
    assert optimize_v8._read_json(optimize_v8._queue_file(filename))["launch_options"]["source"] == str(result)


def test_pareto_directory_and_editor_seed_metadata_are_valid_launch_sources(optimize_v8_roots) -> None:
    """The shared editor's result/pareto path and self seed mode map to PB8 --start."""
    _configs, _queue, _logs, results = optimize_v8_roots
    pareto_dir = results / "managed-result" / "pareto"
    pareto_dir.mkdir(parents=True)
    (pareto_dir / "seed.json").write_text("{}", encoding="utf-8")

    directory_options = optimize_v8._validate_launch_options(
        {"mode": "pareto_seed", "source": str(pareto_dir)}
    )
    path_options = optimize_v8._runtime_options_from_config(
        {"pbgui": {"optimize_seed_mode": "path", "optimize_seed_path": str(pareto_dir)}}
    )
    self_options = optimize_v8._runtime_options_from_config(
        {"pbgui": {"optimize_seed_mode": "self"}}
    )

    assert directory_options["source"] == str(pareto_dir)
    assert path_options["mode"] == "pareto_seed"
    assert path_options["source"] == str(pareto_dir)
    assert self_options == {
        "mode": "pareto_seed",
        "source": "__self__",
        "fine_tune_params": [],
        "polish_percentage": None,
        "polish_bounds_mode": "clamp",
        "convergence_config": optimize_v8.validate_convergence_config({}),
    }


def test_polish_percentage_is_a_fraction_with_intentional_expansion_gating() -> None:
    """The runner value stays fractional and values above 100% require an override bounds mode."""
    fractional = optimize_v8._validate_launch_options(
        {"polish_percentage": 0.2, "polish_bounds_mode": "clamp"}
    )
    expanded = optimize_v8._validate_launch_options(
        {"polish_percentage": 1.5, "polish_bounds_mode": "override-all"}
    )

    assert fractional["polish_percentage"] == 0.2
    assert expanded["polish_percentage"] == 1.5
    with pytest.raises(HTTPException, match="100%"):
        optimize_v8._validate_launch_options(
            {"polish_percentage": 1.01, "polish_bounds_mode": "clamp"}
        )


def test_checkpoint_resume_rejects_unmanaged_pickle(optimize_v8_roots, tmp_path) -> None:
    """Checkpoint resume must never accept a pickle outside PBGui's PB8 result root."""
    external = tmp_path / "external-result"
    external.mkdir()
    (external / "checkpoint.pkl").write_bytes(b"untrusted")

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8._validate_launch_options({"mode": "checkpoint_resume", "source": str(external)})
    assert exc_info.value.status_code == 400


def test_process_ownership_requires_create_time_and_exact_runner_markers(optimize_v8_roots, monkeypatch) -> None:
    """PID reuse or a command mismatch must not grant process-control ownership."""
    filename = "ownership-job"
    expected_command = [
        "/venv/bin/python",
        str(Path(optimize_v8.PBGDIR) / "pb8_optimize_runner.py"),
        "optimize",
        str(optimize_v8._state_file(filename)),
        str(optimize_v8._pid_file(filename)),
        str(optimize_v8._ready_file(filename)),
        "/venv/bin/passivbot",
        "/pb8",
        str(optimize_v8._launch_config_file(filename).resolve()),
        str(optimize_v8._launch_options_file(filename).resolve()),
    ]

    class FakeProcess:
        """Minimal process identity returned by psutil."""

        def __init__(self, pid: int) -> None:
            self.pid = pid

        def create_time(self) -> float:
            return 50.0

        def cmdline(self) -> list[str]:
            return expected_command

    monkeypatch.setattr(optimize_v8.psutil, "Process", FakeProcess)

    assert optimize_v8._process_matches(filename, {"pid": 42, "create_time": 50.0}) is True
    with pytest.raises(HTTPException) as caught:
        optimize_v8._process_matches(filename, {"pid": 42, "create_time": 49.0})
    assert caught.value.status_code == 409
    expected_command[2] = "backtest"
    assert optimize_v8._process_matches(filename, {"pid": 42, "create_time": 50.0}) is False


def test_linux_optimizer_uses_separate_transient_systemd_unit(optimize_v8_roots, monkeypatch) -> None:
    """A PB8 optimizer must leave the API service cgroup so API restarts cannot stop it."""
    calls = []

    def fake_run(command, **kwargs):
        calls.append((command, kwargs))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(optimize_v8, "_systemd_user_manager_available", lambda: True)
    monkeypatch.setattr(optimize_v8, "which", lambda _name: "/usr/bin/systemd-run")
    monkeypatch.setattr(optimize_v8.subprocess, "run", fake_run)
    log_path = optimize_v8._log_dir() / "persistent-job.log"
    command = ["/venv/bin/python", "/pbgui/backend/pb8/pb8_optimize_runner.py", "optimize"]

    process = optimize_v8._launch_optimizer_runner("persistent-job", command, Path("/pb8"), log_path)

    assert process is None
    launched, kwargs = calls[0]
    assert launched[:4] == ["/usr/bin/systemd-run", "--user", "--quiet", "--collect"]
    assert any(part.startswith("--unit=pbgui-pb8-optimize-persistent-job-") for part in launched)
    assert "--property=Type=exec" in launched
    assert f"--property=StandardOutput=append:{log_path}" in launched
    assert "--setenv=PASSIVBOT_GPU_PROFILE=1" in launched
    assert launched[-3:] == command
    assert kwargs["timeout"] == 15
    assert log_path.read_text(encoding="utf-8") == ""


def test_all_results_parser_reconstructs_incremental_msgpack(tmp_path) -> None:
    """PB8 compressed all_results entries must be reconstructed rather than treated as standalone rows."""
    path = tmp_path / "all_results.bin"
    first = {"metrics": {"objectives": {"adg": 0.1, "drawdown": 0.4}}, "candidate": 1}
    diff = {
        "metrics": {"objectives": {"adg": 0.2, "drawdown": {"__passivbot_diff_delete__": True}}},
        "candidate": 2,
    }
    path.write_bytes(msgpack.packb(first, use_bin_type=True) + msgpack.packb(diff, use_bin_type=True))

    progress = optimize_v8._all_results_progress(path)

    assert progress["evaluations"] == 2
    assert progress["latest"] == {"adg": 0.2}
    assert progress["trailing_partial_entry"] is False

    path.write_bytes(path.read_bytes() + msgpack.packb({"candidate": "incomplete"}, use_bin_type=True)[:-2])
    partial_progress = optimize_v8._all_results_progress(path)
    assert partial_progress["evaluations"] == 2
    assert partial_progress["trailing_partial_entry"] is True


def test_suite_metrics_keep_names_goals_scenarios_and_median() -> None:
    """Suite summaries must prefer named metrics over engine-space objectives for every projection."""
    data = {
        "optimize": {
            "scoring": [
                {"metric": "adg_w_usd", "goal": "max"},
                {"metric": "drawdown_worst_usd", "goal": "min"},
            ]
        },
        "metrics": {"objectives": {"w_0": -1.0, "w_1": 2.0}},
        "suite_metrics": {
            "scenario_labels": ["bull", "bear"],
            "metrics": {
                "adg_w_usd": {
                    "aggregated": 0.12,
                    "stats": {"mean": 0.12, "min": 0.03, "max": 0.2, "std": 0.04, "median": 0.11},
                    "scenarios": {"bull": 0.2, "bear": 0.03},
                },
                "drawdown_worst_usd": {
                    "aggregated": 0.3,
                    "stats": {"mean": 0.3, "min": 0.2, "max": 0.4, "std": 0.1, "median": 0.28},
                    "scenarios": {"bull": 0.2, "bear": 0.4},
                },
            },
        },
    }

    assert optimize_v8._pareto_summary(data, "median") == {"adg_w_usd": 0.11, "drawdown_worst_usd": 0.28}
    assert optimize_v8._pareto_summary(data, "std") == {"adg_w_usd": 0.04, "drawdown_worst_usd": 0.1}
    assert optimize_v8._pareto_summary(data, "mean", "bear") == {"adg_w_usd": 0.03, "drawdown_worst_usd": 0.4}
    contract = optimize_v8._pareto_contract(data)
    assert contract == {
        "mode": "suite",
        "scenario_count": 2,
        "scenario_labels": ["bull", "bear"],
        "objectives": [
            {"metric": "adg_w_usd", "goal": "max"},
            {"metric": "drawdown_worst_usd", "goal": "min"},
        ],
    }
    single = {"metrics": {"objectives": {"w_0": 0.5, "w_1": 0.7}}}
    assert optimize_v8._pareto_contract(single)["mode"] == "stats"
    assert optimize_v8._pareto_summary(single, "mean") == {"w_0": 0.5, "w_1": 0.7}
    assert optimize_v8._pareto_contract({"analyses_combined": {}})["mode"] == "legacy"
    assert optimize_v8._pareto_contract({})["mode"] == "unknown"


def test_incremental_result_cache_appends_truncates_and_bounds_entries(tmp_path, monkeypatch) -> None:
    """Progress polling decodes append deltas, resets replacements, survives bad tails, and stays bounded."""
    first_path = tmp_path / "first.bin"
    _write_all_results(first_path, {"metrics": {"objectives": {"score": 1.0}}})
    assert optimize_v8._all_results_progress(first_path)["evaluations"] == 1

    with first_path.open("ab") as handle:
        handle.write(msgpack.packb({"metrics": {"objectives": {"score": 2.0}}}, use_bin_type=True))
    appended = optimize_v8._all_results_progress(first_path)
    assert appended["evaluations"] == 2
    assert appended["latest"] == {"score": 2.0}

    _write_all_results(first_path, {"metrics": {"objectives": {"replacement": 9.0}}})
    replaced = optimize_v8._all_results_progress(first_path)
    assert replaced["evaluations"] == 1
    assert replaced["latest"] == {"replacement": 9.0}

    with first_path.open("ab") as handle:
        handle.write(b"\xc1")
    malformed = optimize_v8._all_results_progress(first_path)
    assert malformed["evaluations"] == 1
    assert "error" in malformed

    monkeypatch.setattr(optimize_v8, "_RESULT_PROGRESS_CACHE_MAX_ENTRIES", 2)
    for index in range(3):
        path = tmp_path / f"cache-{index}.bin"
        _write_all_results(path, {"candidate": index})
        optimize_v8._all_results_progress(path)
    assert len(optimize_v8._result_progress_cache) == 2


def test_checkpoint_readiness_and_checkpoint_only_config_recovery(optimize_v8_roots) -> None:
    """Exact resume is advertised only for strict artifacts and can recover config without Pareto JSON."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = _make_resumable_result(results / "checkpoint-only")

    readiness = optimize_v8._checkpoint_resume_readiness(result)
    listed = optimize_v8.list_results(None)["results"][0]
    loaded = optimize_v8.get_result_config(str(result), None)["config"]

    assert readiness["ready"] is True
    assert listed["checkpoint"] is True
    assert listed["resumable"] is True
    assert listed["has_config"] is True
    assert listed["has_pareto"] is False
    assert listed["supports_3d"] is False
    assert listed["supports_dash"] is False
    assert loaded["optimize"]["write_all_results"] is True
    assert loaded["live"]["strategy_kind"] == "ema_anchor"

    (result / "all_results.bin").write_bytes(b"\xc1")
    rejected = optimize_v8._checkpoint_resume_readiness(result)
    assert rejected["ready"] is False
    assert any("malformed" in reason for reason in rejected["reasons"])


def test_large_result_listing_defers_full_stream_scan(optimize_v8_roots, monkeypatch) -> None:
    """Configs and results remain immediately visible before a large stream cache is warm."""
    _configs, _queue, _logs, results = optimize_v8_roots
    config = _full_pb8_config()
    optimize_v8._save_config_bundle("visible-config", config)
    result = results / "large-result"
    result.mkdir()
    (result / "checkpoint.pkl").write_bytes(b"checkpoint")
    _write_all_results(result / "all_results.bin", config)
    pareto = result / "pareto"
    pareto.mkdir()
    (pareto / "candidate.json").write_text(json.dumps(config), encoding="utf-8")
    monkeypatch.setattr(optimize_v8, "_RESULT_LIST_SCAN_LIMIT_BYTES", 0)
    monkeypatch.setattr(
        optimize_v8,
        "_all_results_progress",
        lambda _path: pytest.fail("large result stream must not be decoded for list views"),
    )

    listed_results = optimize_v8.list_results(None)["results"]
    listed_configs = optimize_v8.list_configs(None)["configs"]

    assert [item["result"] for item in listed_results] == ["large-result"]
    assert listed_results[0]["progress"]["scan_deferred"] is True
    assert listed_results[0]["resumable"] is True
    assert [item["name"] for item in listed_configs] == ["visible-config"]


def test_result_listing_never_cold_decodes_streams_and_scans_each_pareto_dir_once(
    optimize_v8_roots,
    monkeypatch,
) -> None:
    """Cold Results metadata stays bounded for Pareto and checkpoint-only result sets."""
    _configs, _queue, _logs, results = optimize_v8_roots
    config = _full_pb8_config()
    with_pareto = _make_resumable_result(results / "with-pareto", config)
    pareto_dir = with_pareto / "pareto"
    pareto_dir.mkdir()
    (pareto_dir / "candidate.json").write_text(json.dumps(config), encoding="utf-8")
    _make_resumable_result(results / "checkpoint-only", config)
    original_listing = optimize_v8._pareto_files_for_listing
    scans = []

    def counted_listing(result_dir: Path):
        scans.append(result_dir.name)
        return original_listing(result_dir)

    monkeypatch.setattr(optimize_v8, "_pareto_files_for_listing", counted_listing)
    monkeypatch.setattr(
        optimize_v8,
        "_scan_all_results",
        lambda _path: pytest.fail("Results listing must not fully decode all_results.bin"),
    )

    listed = optimize_v8.list_results(None)["results"]

    assert {item["result"] for item in listed} == {"with-pareto", "checkpoint-only"}
    assert all(item["progress"]["scan_deferred"] is True for item in listed)
    assert all(item["has_config"] is True for item in listed)
    assert sorted(scans) == ["checkpoint-only", "with-pareto"]


def test_result_listing_reuses_unchanged_summaries_and_invalidates_modified_pareto(
    optimize_v8_roots, monkeypatch,
) -> None:
    """Repeated Results polls avoid JSON/checkpoint reads until an artifact changes."""
    _configs, _queue, _logs, results = optimize_v8_roots
    config = _full_pb8_config()
    result = _make_resumable_result(results / "cached-result", config)
    pareto = result / "pareto"
    pareto.mkdir()
    candidate = pareto / "candidate.json"
    candidate.write_text(json.dumps(config), encoding="utf-8")
    original_json = optimize_v8._read_json
    original_readiness = optimize_v8._checkpoint_resume_readiness
    calls = {"json": 0, "readiness": 0}

    def counted_json(path: Path):
        calls["json"] += 1
        return original_json(path)

    def counted_readiness(*args, **kwargs):
        calls["readiness"] += 1
        return original_readiness(*args, **kwargs)

    monkeypatch.setattr(optimize_v8, "_read_json", counted_json)
    monkeypatch.setattr(optimize_v8, "_checkpoint_resume_readiness", counted_readiness)
    first = optimize_v8._list_results()
    assert calls["json"] > 0 and calls["readiness"] == 1
    unchanged_calls = calls.copy()
    assert optimize_v8._list_results() == first
    assert calls == unchanged_calls

    changed = copy.deepcopy(config)
    changed["backtest"]["base_dir"] = "updated-result-name"
    candidate.write_text(json.dumps(changed), encoding="utf-8")
    updated = optimize_v8._list_results()
    assert updated[0]["name"] == "updated-result-name"
    assert calls["json"] > unchanged_calls["json"]
    assert calls["readiness"] == 2


def test_result_listing_resolves_the_runtime_root_only_once(optimize_v8_roots, monkeypatch) -> None:
    """A result listing must reuse one runtime-root snapshot across all result checks."""
    _configs, _queue, _logs, results = optimize_v8_roots
    config = _full_pb8_config()
    _make_resumable_result(results / "first", config)
    _make_resumable_result(results / "second", config)
    calls = 0

    def counted_results_root() -> Path:
        nonlocal calls
        calls += 1
        return results

    monkeypatch.setattr(optimize_v8, "_results_root", counted_results_root)

    assert len(optimize_v8._list_results()) == 2
    assert calls == 1


def test_resume_compatibility_rejects_before_queue_mutation(optimize_v8_roots, monkeypatch) -> None:
    """A native-prepared incompatible checkpoint must not stop or alter the existing queue item."""
    _configs, _queue, _logs, results = optimize_v8_roots
    optimize_v8.save_config("resume-source", _full_pb8_config(), None)
    filename = optimize_v8.add_to_queue({"name": "resume-source"}, None)["filename"]
    incompatible = _full_pb8_config()
    incompatible["optimize"]["backend"] = "other-backend"
    result = _make_resumable_result(results / "incompatible", incompatible)
    terminated = []
    monkeypatch.setattr(optimize_v8, "_terminate_verified", lambda value: terminated.append(value))

    before = optimize_v8._read_json(optimize_v8._queue_file(filename))
    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.resume_checkpoint(filename, {"source": str(result)}, None)
    after = optimize_v8._read_json(optimize_v8._queue_file(filename))

    assert exc_info.value.status_code == 422
    assert "optimize.backend" in str(exc_info.value.detail)
    assert terminated == []
    assert after == before


@pytest.mark.parametrize(
    ("section", "key", "value", "expected_field"),
    [
        ("optimize", "objective_scenario", "bull", "optimize.objective_scenario"),
        ("backtest", "aggregate", {"default": "median"}, "backtest.aggregate"),
    ],
)
def test_resume_compatibility_includes_pb81_scenario_basis(
    optimize_v8_roots, section, key, value, expected_field
) -> None:
    """A checkpoint with a different effective suite basis must be rejected before launch."""
    _configs, _queue, _logs, results = optimize_v8_roots
    optimize_v8.save_config("resume-basis", _full_pb8_config(), None)
    filename = optimize_v8.add_to_queue({"name": "resume-basis"}, None)["filename"]
    incompatible = _full_pb8_config()
    incompatible[section][key] = value
    result = _make_resumable_result(results / f"incompatible-{key}", incompatible)

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.resume_checkpoint(filename, {"source": str(result)}, None)

    assert exc_info.value.status_code == 422
    assert expected_field in str(exc_info.value.detail)


def test_transactional_result_resume_supports_checkpoint_only_artifacts(optimize_v8_roots) -> None:
    """One result action creates a config and resumable queue item from native checkpoint artifacts only."""
    configs, queue, _logs, results = optimize_v8_roots
    result = _make_resumable_result(results / "checkpoint-only-transaction")

    response = optimize_v8.queue_result_resume(
        {"name": "checkpoint-only-resume", "path": str(result)},
        None,
    )

    assert response["ok"] is True
    assert (configs / "checkpoint-only-resume" / "optimize.json").is_file()
    record = optimize_v8._read_json(queue / f"{response['filename']}.json")
    assert record["name"] == "checkpoint-only-resume"
    assert record["launch_options"]["mode"] == "checkpoint_resume"
    assert record["launch_options"]["source"] == str(result)


def test_transactional_result_resume_rolls_back_new_config_on_queue_failure(optimize_v8_roots, monkeypatch) -> None:
    """A queue persistence failure must not leave the newly managed resume config behind."""
    configs, queue, _logs, results = optimize_v8_roots
    result = _make_resumable_result(results / "rollback-result")
    monkeypatch.setattr(
        optimize_v8,
        "_create_queue_record",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("queue unavailable")),
    )

    with pytest.raises(OSError, match="queue unavailable"):
        optimize_v8.queue_result_resume({"name": "rollback-resume", "path": str(result)}, None)

    assert not (configs / "rollback-resume").exists()
    assert list(queue.glob("*.json")) == []


def test_queue_record_creation_removes_partial_snapshot_on_write_failure(optimize_v8_roots, monkeypatch) -> None:
    """A failed queue record write must clean its generated immutable snapshot directory."""
    _configs, queue, _logs, _results = optimize_v8_roots
    original_write = optimize_v8._write_json

    def fail_queue_record(path: Path, payload: dict) -> None:
        if path.parent == queue and path.suffix == ".json":
            raise OSError("queue record write failed")
        original_write(path, payload)

    monkeypatch.setattr(optimize_v8, "_write_json", fail_queue_record)

    with pytest.raises(OSError, match="queue record write failed"):
        optimize_v8._create_queue_record("partial", _full_pb8_config(), {"mode": "fresh", "source": ""})

    assert list(queue.glob("*.json")) == []
    snapshots = queue / "snapshots"
    assert not snapshots.exists() or list(snapshots.iterdir()) == []


def test_transactional_result_resume_validates_before_creating_managed_state(optimize_v8_roots) -> None:
    """Malformed checkpoint artifacts are rejected before a config or queue artifact is created."""
    configs, queue, _logs, results = optimize_v8_roots
    result = results / "invalid-resume"
    result.mkdir()
    (result / "checkpoint.pkl").write_bytes(b"checkpoint")
    (result / "all_results.bin").write_bytes(b"\xc1")

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.queue_result_resume({"name": "must-not-exist", "path": str(result)}, None)

    assert exc_info.value.status_code == 422
    assert not (configs / "must-not-exist").exists()
    assert list(queue.glob("*.json")) == []


def test_nested_suite_3d_plot_uses_temporary_normalized_candidates(optimize_v8_roots, monkeypatch) -> None:
    """PB8 suite values are projected into a disposable stage without changing native Pareto files."""
    from api import optimize_v7

    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "suite-plot"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    original = {}
    for index in range(2):
        payload = {
            "backtest": {"base_dir": "backtests/pbgui/suite-plot"},
            "optimize": {
                "scoring": [
                    {"metric": "quality", "goal": "max"},
                    {"metric": "risk", "goal": "min"},
                    {"metric": "stability", "goal": "max"},
                ]
            },
            "suite_metrics": {
                "scenario_labels": ["bear"],
                "metrics": {
                    "quality": {"stats": {"median": 1.0 + index}, "scenarios": {"bear": 0.5 + index}},
                    "risk": {"stats": {"median": 0.2 + index}, "scenarios": {"bear": 0.4 + index}},
                    "stability": {"stats": {"median": 3.0 + index}, "scenarios": {"bear": 2.0 + index}},
                },
            },
        }
        path = pareto / f"candidate-{index}.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        original[path] = path.read_bytes()
    captured = {}

    def fake_plot(stage):
        captured["stage"] = Path(stage)
        captured["staged"] = {
            path.name: json.loads(path.read_text(encoding="utf-8"))
            for path in (Path(stage) / "pareto").glob("*.json")
        }
        return {"ok": True, "message": "PB7 staged", "html": "<div></div>", "output": "ok"}

    monkeypatch.setattr(optimize_v7, "_build_pareto_3d_plot_payload", fake_plot)
    response = optimize_v8.launch_result_3d_plot(
        {"path": str(result), "scenario": "bear", "statistic": "median"},
        None,
    )

    assert response["ok"] is True
    assert set(captured["staged"]) == {"candidate-0.json", "candidate-1.json"}
    expected_objectives = {
        "candidate-0.json": {"quality": 0.5, "risk": 0.4, "stability": 2.0},
        "candidate-1.json": {"quality": 1.5, "risk": 1.4, "stability": 3.0},
    }
    for name, objectives in expected_objectives.items():
        staged = captured["staged"][name]
        assert staged["result"]["objectives"] == objectives
        assert staged["optimize"]["scoring"] == [
            {"metric": "quality", "goal": "max"},
            {"metric": "risk", "goal": "min"},
            {"metric": "stability", "goal": "max"},
        ]
    assert not captured["stage"].exists()
    assert all(path.read_bytes() == content for path, content in original.items())


@pytest.mark.parametrize("blocker", ["optimizer", "dash", "queue_source"])
def test_result_deletion_blocks_every_active_owner(optimize_v8_roots, monkeypatch, blocker) -> None:
    """Optimizer ownership, exact Dash references, and queue sources each preserve result data."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / f"blocked-{blocker}"
    (result / "pareto").mkdir(parents=True)
    (result / "pareto" / "seed.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(optimize_v8, "_read_dash_registry", lambda: {})
    if blocker == "optimizer":
        optimize_v8._write_json(optimize_v8._pid_file("active-job"), {"pid": 77, "create_time": 7.0})
        monkeypatch.setattr(optimize_v8, "_process_matches", lambda filename, _record: filename == "active-job")
    elif blocker == "dash":
        monkeypatch.setattr(
            optimize_v8,
            "_read_dash_registry",
            lambda: {"a" * 12: {"result_dir": str(result)}},
        )
    else:
        _write_queue_job("source-job", 0)
        data = optimize_v8._read_json(optimize_v8._queue_file("source-job"))
        data["launch_options"] = {"mode": "pareto_seed", "source": str(result / "pareto")}
        optimize_v8._write_json(optimize_v8._queue_file("source-job"), data)

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.delete_result(str(result), None)

    assert exc_info.value.status_code == 409
    assert result.is_dir()


def test_result_deletion_blocks_exact_active_owner_but_allows_unrelated_result(optimize_v8_roots, monkeypatch) -> None:
    """An optimizer's open result file blocks only that immediate result directory."""
    _configs, _queue, _logs, results = optimize_v8_roots
    active = results / "active-result"
    old = results / "old-result"
    for result in (active, old):
        result.mkdir()
        (result / "all_results.bin").write_bytes(b"result")
    optimize_v8._write_json(optimize_v8._pid_file("active-queue"), {"pid": 77, "create_time": 7.0})

    class Process:
        """Expose the active artifact through a recursive optimizer child."""

        def __init__(self, open_files=(), children=()):
            self._open_files = open_files
            self._children = children

        def children(self, recursive=False):
            assert recursive is True
            return self._children

        def open_files(self):
            return [type("Opened", (), {"path": str(path)})() for path in self._open_files]

    child = Process([active / "all_results.bin"])
    monkeypatch.setattr(optimize_v8, "_process_matches", lambda *_args: True)
    monkeypatch.setattr(optimize_v8.psutil, "Process", lambda _pid: Process(children=[child]))
    monkeypatch.setattr(optimize_v8, "_read_dash_registry", lambda: {})

    assert optimize_v8.delete_result(str(old), None)["removed"] == 1
    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.delete_result(str(active), None)

    assert exc_info.value.status_code == 409
    assert "active-queue" in str(exc_info.value.detail)
    assert "active-result" in str(exc_info.value.detail)
    assert active.is_dir()


@pytest.mark.parametrize("failure", [psutil.AccessDenied(pid=77), psutil.NoSuchProcess(pid=77)])
def test_result_deletion_blocks_when_active_ownership_inspection_fails(
    optimize_v8_roots, monkeypatch, failure
) -> None:
    """Access denial and process races must not make a potentially owned result appear safe."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "possibly-active"
    result.mkdir()
    optimize_v8._write_json(optimize_v8._pid_file("uncertain-queue"), {"pid": 77, "create_time": 7.0})

    class Process:
        """Fail exact open-file inspection after process verification."""

        def children(self, recursive=False):
            return []

        def open_files(self):
            raise failure

    monkeypatch.setattr(optimize_v8, "_process_matches", lambda *_args: True)
    monkeypatch.setattr(optimize_v8.psutil, "Process", lambda _pid: Process())
    monkeypatch.setattr(optimize_v8, "_read_dash_registry", lambda: {})

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.delete_result(str(result), None)

    assert exc_info.value.status_code == 409
    assert "uncertain-queue" in str(exc_info.value.detail)
    assert result.is_dir()


def test_result_deletion_blocks_active_optimizer_before_result_is_observed(optimize_v8_roots, monkeypatch) -> None:
    """An active optimizer with no currently open result file must keep deletion conservative."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "unknown-active"
    result.mkdir()
    optimize_v8._write_json(optimize_v8._pid_file("unknown-queue"), {"pid": 77, "create_time": 7.0})

    class Process:
        """Expose a fully inspectable optimizer between result writes."""

        def children(self, recursive=False):
            assert recursive is True
            return []

        def open_files(self):
            return []

    monkeypatch.setattr(optimize_v8, "_process_matches", lambda *_args: True)
    monkeypatch.setattr(optimize_v8.psutil, "Process", lambda _pid: Process())
    monkeypatch.setattr(optimize_v8, "_read_dash_registry", lambda: {})

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.delete_result(str(result), None)

    assert exc_info.value.status_code == 409
    assert "unknown-queue" in str(exc_info.value.detail)
    assert result.is_dir()


def test_observed_optimizer_result_ownership_survives_open_file_gaps(optimize_v8_roots, monkeypatch) -> None:
    """Persisted optimizer ownership must bridge intervals with no open result file."""
    _configs, _queue, _logs, results = optimize_v8_roots
    active = results / "durable-active"
    old_first = results / "durable-old-first"
    old_second = results / "durable-old-second"
    for result in (active, old_first, old_second):
        result.mkdir()
    artifact = active / "all_results.bin"
    artifact.write_bytes(b"active")
    optimize_v8._write_json(optimize_v8._pid_file("durable-queue"), {"pid": 77, "create_time": 7.0})
    open_paths = [artifact]

    class Process:
        """Switch from an open result artifact to an idle optimizer interval."""

        def children(self, recursive=False):
            assert recursive is True
            return []

        def open_files(self):
            return [type("Opened", (), {"path": str(path)})() for path in open_paths]

    monkeypatch.setattr(optimize_v8, "_process_matches", lambda *_args: True)
    monkeypatch.setattr(optimize_v8.psutil, "Process", lambda _pid: Process())
    monkeypatch.setattr(optimize_v8, "_read_dash_registry", lambda: {})

    assert optimize_v8.delete_result(str(old_first), None)["removed"] == 1
    record = optimize_v8._read_json(optimize_v8._pid_file("durable-queue"))
    assert record["owned_results"] == [str(active)]

    open_paths.clear()
    assert optimize_v8.delete_result(str(old_second), None)["removed"] == 1
    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.delete_result(str(active), None)

    assert exc_info.value.status_code == 409
    assert active.is_dir()


def test_known_active_result_allows_unrelated_delete_despite_child_access_denied(optimize_v8_roots, monkeypatch) -> None:
    """A positive owner mapping remains useful when inspection of another child is denied."""
    _configs, _queue, _logs, results = optimize_v8_roots
    active = results / "known-active"
    old = results / "known-old"
    active.mkdir()
    old.mkdir()
    artifact = active / "all_results.bin"
    artifact.write_bytes(b"active")
    optimize_v8._write_json(optimize_v8._pid_file("known-queue"), {"pid": 77, "create_time": 7.0})

    class Process:
        """Expose one known result while recursive child enumeration is denied."""

        def children(self, recursive=False):
            raise psutil.AccessDenied(pid=77)

        def open_files(self):
            return [type("Opened", (), {"path": str(artifact)})()]

    monkeypatch.setattr(optimize_v8, "_process_matches", lambda *_args: True)
    monkeypatch.setattr(optimize_v8.psutil, "Process", lambda _pid: Process())
    monkeypatch.setattr(optimize_v8, "_read_dash_registry", lambda: {})

    response = optimize_v8.delete_result(str(old), None)

    assert response["removed"] == 1
    assert active.is_dir()


def test_batch_delete_preserves_conflict_detail_without_staged_remnants(optimize_v8_roots, monkeypatch) -> None:
    """A meaningful batch conflict is re-raised before any selected result is staged."""
    _configs, _queue, _logs, results = optimize_v8_roots
    first = results / "batch-first"
    blocked = results / "batch-blocked"
    first.mkdir()
    blocked.mkdir()

    def assert_deletable(result_dir: Path) -> None:
        if result_dir == blocked:
            raise HTTPException(status_code=409, detail="batch-blocked is an active continuation source")

    monkeypatch.setattr(optimize_v8, "_assert_result_deletable", assert_deletable)

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.delete_results({"paths": [str(first), str(blocked)]}, None)

    assert exc_info.value.status_code == 409
    assert exc_info.value.detail == "batch-blocked is an active continuation source"
    assert first.is_dir() and blocked.is_dir()
    assert list(results.glob(".*.delete-*")) == []


def test_batch_delete_handles_result_disappearance_deterministically(optimize_v8_roots, monkeypatch) -> None:
    """A result disappearing during staging is reported missing without rolling back other deletions."""
    _configs, _queue, _logs, results = optimize_v8_roots
    vanished = results / "vanished-during-delete"
    removed = results / "removed-normally"
    vanished.mkdir()
    removed.mkdir()
    original_stage = optimize_v8._stage_delete_result

    def stage_with_race(result_dir: Path) -> Path:
        if result_dir == vanished:
            optimize_v8.rmtree(result_dir)
            raise FileNotFoundError(str(result_dir))
        return original_stage(result_dir)

    monkeypatch.setattr(optimize_v8, "_assert_result_deletable", lambda _path: None)
    monkeypatch.setattr(optimize_v8, "_stage_delete_result", stage_with_race)

    response = optimize_v8.delete_results({"paths": [str(vanished), str(removed)]}, None)

    assert response == {"ok": True, "removed": 1, "missing": [str(vanished)]}
    assert not vanished.exists() and not removed.exists()
    assert list(results.glob(".*.delete-*")) == []


@pytest.mark.parametrize(
    ("statistic", "quality"),
    [("mean", 1.0), ("min", 2.0), ("max", 3.0), ("std", 4.0), ("median", 5.0)],
)
def test_pareto_stats_projection_prefers_stats_and_adds_canonical_gain(
    optimize_v8_roots, statistic, quality
) -> None:
    """Every supported statistic uses metric stats before scalar objective fallbacks."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "stats-result"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    values = {"aggregated": 101.0, "mean": 1.0, "min": 2.0, "max": 3.0, "std": 4.0, "median": 5.0}
    gain_values = {name: value + 10.0 for name, value in values.items()}
    drawdown_values = {name: value / 10.0 for name, value in values.items()}
    (pareto / "candidate.json").write_text(
        json.dumps(
            {
                "optimize": {"scoring": [{"metric": "quality", "goal": "max"}, {"metric": "risk", "goal": "min"}]},
                "metrics": {
                    "stats": {
                        "quality": values,
                        "gain_usd": gain_values,
                        "drawdown_worst_strategy_eq": drawdown_values,
                    },
                    "objectives": {"quality": 99.0, "risk": 0.25, "gain_usd": 999.0, "gain_strategy_eq": 888.0},
                },
            }
        ),
        encoding="utf-8",
    )

    payload = optimize_v8.list_paretos(str(result), "Aggregated", statistic, None)

    assert payload["paretos"][0]["summary"] == {
        "quality": quality,
        "risk": 0.25,
        "gain": quality + 10.0,
        "drawdown_worst": quality / 10.0,
    }
    assert payload["meta"]["selected_statistic"] == statistic
    assert [spec["metric"] for spec in payload["meta"]["objectives"]] == ["quality", "risk"]
    assert set(payload["meta"]["available_metrics"]) == {
        "gain",
        "drawdown_worst",
        "drawdown_worst_strategy_eq",
        "gain_strategy_eq",
        "gain_usd",
        "quality",
        "risk",
    }
    assert payload["meta"]["default_metrics"] == ["gain", "quality", "risk", "drawdown_worst"]


def test_suite_pareto_projection_catalogs_all_metrics_but_loads_only_selected_values(optimize_v8_roots) -> None:
    """The picker sees every metric while list rows retain only defaults and requested values."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "large-suite"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    metrics = {
        "quality": {"stats": {"median": 1.5}, "scenarios": {"bear": 1.1}},
        "gain_strategy_eq": {"stats": {"median": 2.5}, "scenarios": {"bear": 2.1}},
        "drawdown_worst_strategy_eq": {"stats": {"median": 0.25}, "scenarios": {"bear": 0.3}},
    }
    metrics.update({f"unrelated_{index}": {"stats": {"median": float(index)}} for index in range(150)})
    (pareto / "suite.json").write_text(
        json.dumps(
            {
                "optimize": {"scoring": [{"metric": "quality", "goal": "max"}]},
                "suite_metrics": {"scenario_labels": ["bear"], "metrics": metrics},
            }
        ),
        encoding="utf-8",
    )

    aggregated = optimize_v8.list_paretos(str(result), "Aggregated", "median", None)
    scenario = optimize_v8.list_paretos(str(result), "bear", "median", None)

    assert aggregated["paretos"][0]["summary"] == {
        "quality": 1.5,
        "gain": 2.5,
        "drawdown_worst": 0.25,
    }
    assert scenario["paretos"][0]["summary"] == {
        "quality": 1.1,
        "gain": 2.1,
        "drawdown_worst": 0.3,
    }
    assert aggregated["meta"]["mode"] == "suite"
    assert aggregated["meta"]["scenario_labels"] == ["bear"]
    assert "unrelated_149" not in aggregated["paretos"][0]["summary"]
    assert "unrelated_149" in aggregated["meta"]["available_metrics"]

    selected = optimize_v8.list_paretos(
        str(result), "Aggregated", "median", None, "unrelated_149",
    )
    assert selected["paretos"][0]["summary"]["unrelated_149"] == 149.0


def test_sweep_sidecar_adds_real_cashflow_metrics_and_candidate_detail(optimize_v8_roots) -> None:
    """Immutable sweep plans evaluate Suite gains in Pareto lists and file detail."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "sweep-suite"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    config = {
        "backtest": {
            "suite_enabled": True,
            "scenarios": [
                {"label": "train_01", "start_date": "2020-01-01", "end_date": "2020-03-30"},
                {"label": "train_02", "start_date": "2020-04-07", "end_date": "2020-07-05"},
            ]
        },
        "pbgui": {
            "scenario_template": {
                "template": "sweep_cycles",
                "parameters": {
                    "window_days": 90,
                    "stride_days": 97,
                    "sweep_policy": {
                        "starting_balance": 1000,
                        "balance_multiplier": 2,
                        "refill_cost": 25,
                        "cooldown_days": 7,
                    },
                },
                "holdout_scenarios": [{"label": "holdout_01"}],
            }
        },
    }
    plan = optimize_v8.build_sweep_plan(config)
    optimize_v8._write_json(result / optimize_v8.SWEEP_PLAN_FILENAME, plan)
    candidate = {
        "optimize": {"scoring": [{"metric": "gain_strategy_eq", "goal": "max"}]},
        "suite_metrics": {
            "scenario_labels": ["train_01", "train_02"],
            "metrics": {
                "gain_strategy_eq": {
                    "aggregated": 1.5,
                    "stats": {"mean": 1.5, "min": 1.5, "max": 1.5, "std": 0.0, "median": 1.5},
                    "scenarios": {"train_01": 1.5, "train_02": 1.5},
                }
            },
        },
    }
    candidate_path = pareto / "candidate.json"
    candidate_path.write_text(json.dumps(candidate), encoding="utf-8")

    payload = optimize_v8.list_paretos(str(result), "Aggregated", "mean", None)
    detail = optimize_v8.get_pareto_file(str(candidate_path), None)

    summary = payload["paretos"][0]["summary"]
    assert summary["sweep_total_swept"] == 1250.0
    assert summary["sweep_net_cashflow"] == 1250.0
    assert summary["sweep_cycles_completed"] == 1.0
    assert payload["meta"]["sweep_cycles"]["enabled"] is True
    assert "sweep_net_cashflow" in payload["meta"]["default_metrics"]
    assert detail["sweep_cycles"]["windows"][1]["action"] == "sweep_reset"
    assert detail["sweep_cycles"]["holdout_status"] == "pending_separate_validation"
    assert detail["sweep_cycles"]["holdout_scenarios"] == [
        {"label": "holdout_01", "start_date": "2020-07-13", "end_date": "2020-10-10"}
    ]


def test_sweep_cycles_requires_durable_all_results_at_save_boundary() -> None:
    """PBGui must not accept a sweep plan it cannot bind immutably to its result."""
    config = {
        "backtest": {
            "suite_enabled": True,
            "starting_balance": 1000,
            "scenarios": [{"label": "train_01", "start_date": "2020-01-01", "end_date": "2020-03-30"}],
        },
        "optimize": {"write_all_results": False},
        "pbgui": {
            "scenario_template": {
                "template": "sweep_cycles",
                "parameters": {
                    "window_days": 90,
                    "stride_days": 90,
                    "sweep_policy": {"starting_balance": 1000, "balance_multiplier": 2, "refill_cost": 0, "cooldown_days": 0},
                },
                "holdout_scenarios": [],
            }
        },
    }

    with pytest.raises(HTTPException, match="write_all_results=true"):
        optimize_v8._validate_sweep_cycles_config(config)


def test_sweep_cycles_rejects_base_and_policy_balance_mismatch() -> None:
    """Saved and launched Sweep configs must use the balance evaluated by PB8."""
    config = {
        "backtest": {
            "suite_enabled": True,
            "starting_balance": 100_000,
            "scenarios": [{"label": "train_01", "start_date": "2020-01-01", "end_date": "2020-03-30"}],
        },
        "optimize": {"write_all_results": True},
        "pbgui": {
            "scenario_template": {
                "template": "sweep_cycles",
                "parameters": {
                    "window_days": 90,
                    "stride_days": 90,
                    "sweep_policy": {"starting_balance": 1000, "balance_multiplier": 2, "refill_cost": 0, "cooldown_days": 0},
                },
                "holdout_scenarios": [],
            }
        },
    }

    with pytest.raises(HTTPException, match="backtest.starting_balance"):
        optimize_v8._validate_sweep_cycles_config(config)


def test_sweep_cycles_rejects_asymmetric_suite_coin_lists_before_launch() -> None:
    """PBGui must surface PB8 Suite's symmetric approved-coin contract before starting."""
    config = {
        "backtest": {
            "suite_enabled": True,
            "starting_balance": 1000,
            "scenarios": [{"label": "train_01", "start_date": "2020-01-01", "end_date": "2020-03-30"}],
        },
        "live": {"approved_coins": {"long": ["HYPE/USDC:USDC"], "short": []}},
        "optimize": {"write_all_results": True},
        "pbgui": {
            "scenario_template": {
                "template": "sweep_cycles",
                "parameters": {
                    "window_days": 90,
                    "stride_days": 90,
                    "sweep_policy": {"starting_balance": 1000, "balance_multiplier": 2, "refill_cost": 0, "cooldown_days": 0},
                },
                "holdout_scenarios": [],
            }
        },
    }

    with pytest.raises(HTTPException, match="identical live.approved_coins"):
        optimize_v8._validate_sweep_cycles_config(config)


@pytest.mark.parametrize("metrics", ("bad metric", "metric/path", "x" * 129))
def test_pareto_metric_projection_rejects_invalid_names(optimize_v8_roots, metrics: str) -> None:
    """Dynamic projection accepts only bounded metric identifiers from the advertised catalog."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "invalid-projection"
    (result / "pareto").mkdir(parents=True)

    with pytest.raises(HTTPException) as error:
        optimize_v8.list_paretos(str(result), "Aggregated", "mean", None, metrics)

    assert error.value.status_code == 422


def test_compact_pareto_cache_reuses_touches_prunes_and_clears(optimize_v8_roots, monkeypatch) -> None:
    """Only changed candidates are decoded again, deleted members vanish, and result deletion clears cache entries."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "cached-result"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    payload = {
        "optimize": {"scoring": [{"metric": "quality", "goal": "max"}]},
        "metrics": {
            "stats": {"quality": {"mean": 1.0}, "extra": {"mean": 2.0, "median": 3.0}},
            "objectives": {"quality": 0.0},
        },
    }
    paths = []
    for index in range(3):
        path = pareto / f"candidate-{index}.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        paths.append(path)
    original_read = optimize_v8._read_json
    reads = []

    def counted_read(path: Path) -> dict:
        if path.parent == pareto:
            reads.append(path.name)
        return original_read(path)

    monkeypatch.setattr(optimize_v8, "_read_json", counted_read)

    assert len(optimize_v8.list_paretos(str(result), "Aggregated", "mean", None)["paretos"]) == 3
    assert len(reads) == 3
    assert len(optimize_v8.list_paretos(str(result), "Aggregated", "median", None)["paretos"]) == 3
    assert len(reads) == 3

    projected = optimize_v8.list_paretos(str(result), "Aggregated", "mean", None, "extra")
    assert all(row["summary"]["extra"] == 2.0 for row in projected["paretos"])
    assert len(reads) == 6
    optimize_v8.list_paretos(str(result), "Aggregated", "median", None, "extra")
    assert len(reads) == 6

    touched_payload = copy.deepcopy(payload)
    touched_payload["unrelated_size_change"] = "force a new cache signature"
    paths[1].write_text(json.dumps(touched_payload), encoding="utf-8")
    optimize_v8.list_paretos(str(result), "Aggregated", "mean", None)
    assert reads.count(paths[1].name) == 3
    assert len(reads) == 7

    paths[2].unlink()
    assert len(optimize_v8.list_paretos(str(result), "Aggregated", "mean", None)["paretos"]) == 2
    assert len(reads) == 7

    monkeypatch.setattr(optimize_v8, "_assert_result_deletable", lambda _path: None)
    optimize_v8.delete_result(str(result), None)
    assert all(not key[0].startswith(str(result.resolve()) + os.sep) for key in optimize_v8._pareto_list_cache)


def test_compact_pareto_cache_has_bounded_lru_eviction(optimize_v8_roots, monkeypatch) -> None:
    """The compact per-file cache evicts least-recently-used entries at its configured bound."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "bounded-cache"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    payload = {"metrics": {"objectives": {"quality": 1.0}}}
    for index in range(3):
        (pareto / f"candidate-{index}.json").write_text(json.dumps(payload), encoding="utf-8")
    monkeypatch.setattr(optimize_v8, "_PARETO_LIST_CACHE_MAX_ENTRIES", 2)

    optimize_v8.list_paretos(str(result), "Aggregated", "mean", None)

    assert len(optimize_v8._pareto_list_cache) == 2


def test_pareto_cache_expiration_is_pruned_once_per_list_request(optimize_v8_roots, monkeypatch) -> None:
    """Large fronts avoid the former per-candidate full-cache expiration scan."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "single-prune"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    payload = {"metrics": {"stats": {"quality": {"mean": 1.0}}}}
    for index in range(5):
        (pareto / f"candidate-{index}.json").write_text(json.dumps(payload), encoding="utf-8")
    original_prune = optimize_v8._prune_pareto_list_cache
    calls = []

    def counted_prune(now=None) -> None:
        calls.append(now)
        original_prune(now)

    monkeypatch.setattr(optimize_v8, "_prune_pareto_list_cache", counted_prune)

    optimize_v8.list_paretos(str(result), "Aggregated", "mean", None)

    assert calls == [None]


def test_pareto_list_skips_active_file_churn_and_malformed_json(optimize_v8_roots, monkeypatch) -> None:
    """One disappearing or malformed PB8 candidate must not fail or suppress valid rows."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "churning-result"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    valid_payload = {"metrics": {"objectives": {"quality": 1.0}}}
    valid = pareto / "valid.json"
    churn = pareto / "churn.json"
    malformed = pareto / "malformed.json"
    valid.write_text(json.dumps(valid_payload), encoding="utf-8")
    churn.write_text(json.dumps(valid_payload), encoding="utf-8")
    malformed.write_text("{not-json", encoding="utf-8")
    original_read = optimize_v8._read_json
    warnings = []

    def churning_read(path: Path) -> dict:
        if path == churn:
            path.unlink()
        return original_read(path)

    monkeypatch.setattr(optimize_v8, "_read_json", churning_read)
    monkeypatch.setattr(optimize_v8, "_log", lambda _service, message, **kwargs: warnings.append((message, kwargs)))

    payload = optimize_v8.list_paretos(str(result), "Aggregated", "mean", None)

    assert [row["name"] for row in payload["paretos"]] == ["valid"]
    assert len(warnings) == 1
    assert "Skipped 2" in warnings[0][0]


def test_result_mtime_skips_files_replaced_during_active_optimize(tmp_path: Path) -> None:
    """Result listing must retain its directory when a scanned Pareto file disappears."""
    result = tmp_path / "active-result"
    result.mkdir()
    candidate = result / "candidate.json"
    candidate.write_text("{}", encoding="utf-8")
    candidate.unlink()

    modified = optimize_v8._latest_existing_mtime([candidate, result])

    assert modified == result.stat().st_mtime


def test_thousand_pareto_candidates_keep_structural_payload_bounded(optimize_v8_roots) -> None:
    """Large Pareto fronts return fixed compact summaries without timing-dependent assertions."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result = results / "thousand-candidates"
    pareto = result / "pareto"
    pareto.mkdir(parents=True)
    for index in range(1000):
        payload = {
            "optimize": {"scoring": [{"metric": "quality", "goal": "max"}]},
            "metrics": {
                "stats": {
                    "quality": {"mean": float(index)},
                    "gain_usd": {"mean": float(index + 1)},
                    "available_but_unselected": {"mean": float(index + 2)},
                },
                "objectives": {"unrelated": 999.0},
            },
        }
        (pareto / f"candidate-{index:04d}.json").write_text(json.dumps(payload), encoding="utf-8")

    response = optimize_v8.list_paretos(str(result), "Aggregated", "mean", None)

    assert len(response["paretos"]) == 1000
    assert all(set(row["summary"]) == {"quality", "gain"} for row in response["paretos"])
    assert "available_but_unselected" in response["meta"]["available_metrics"]
    assert len(json.dumps(response)) < 500_000


def test_queue_status_returns_complete_shared_dashboard_shape(optimize_v8_roots, monkeypatch) -> None:
    """PB8 queue status includes progress, runtime, process, host, log, totals, and runner sections."""
    _write_queue_job("status-job", 0)
    launch = optimize_v8._launch_dir("status-job")
    launch.mkdir(parents=True)
    optimize_v8._write_json(
        optimize_v8._launch_config_file("status-job"),
        {
            "backtest": {"exchanges": ["bybit"]},
            "optimize": {
                "backend": "pymoo",
                "iters": 200,
                "n_cpus": 4,
                "pymoo": {"algorithm": "nsga3"},
                "scoring": [
                    {"metric": "quality", "goal": "max"},
                    {"metric": "risk", "goal": "min"},
                ],
            },
        },
    )
    (optimize_v8._log_dir() / "status-job.log").write_text(
        "2026-07-21T12:00:00Z INFO Selected optimizer backend: pymoo\n"
        "2026-07-21T12:00:01Z INFO Using pymoo nsga3 | n_obj=2\n"
        "2026-07-21T12:00:02Z INFO Pareto update | eval=50 | front=4 | objectives=[quality=1.2,risk=0.3] | constraint=0\n",
        encoding="utf-8",
    )

    loads = []
    original_load = optimize_v8._load_queue

    def counted_load():
        """Count complete queue reads during one status request."""
        loads.append(True)
        return original_load()

    monkeypatch.setattr(optimize_v8, "_load_queue", counted_load)
    status = optimize_v8.get_queue_status("status-job", None)
    assert len(loads) == 1

    assert {"progress", "runtime", "metrics", "process", "system", "queue", "log", "runner"} <= status.keys()
    assert status["progress"]["evaluations"] == 50
    assert status["progress"]["target_evaluations"] == 200
    assert status["progress"]["percent"] == 25.0
    assert status["runtime"]["backend"] == "pymoo"
    assert status["runtime"]["algorithm"] == "nsga3"
    assert status["runtime"]["objective_count"] == 2
    assert status["metrics"]["ranges"] == {}
    assert status["log"]["exists"] is True
    assert status["queue"]["queued"] == 1
    assert {"cpu_percent", "memory_percent", "swap_percent"} <= status["system"].keys()


def test_running_queue_status_prefers_durable_results_over_stale_pareto_log(
    optimize_v8_roots, monkeypatch
) -> None:
    """Rejected Pareto duplicates must not leave running evaluation progress stale."""
    _write_queue_job("durable-progress", 0)
    queue_item = next(item for item in optimize_v8._load_queue() if item["filename"] == "durable-progress")
    queue_item["status"] = "running"
    monkeypatch.setattr(optimize_v8, "_load_queue", lambda: [copy.deepcopy(queue_item)])
    launch = optimize_v8._launch_dir("durable-progress")
    launch.mkdir(parents=True)
    optimize_v8._write_json(
        optimize_v8._launch_config_file("durable-progress"),
        {"optimize": {"backend": "pymoo", "iters": 300_000, "pymoo": {"algorithm": "nsga2"}}},
    )
    (optimize_v8._log_dir() / "durable-progress.log").write_text(
        "2026-08-31T12:00:00Z INFO Pareto update | eval=4429 | front=5\n"
        "2026-08-31T12:00:01Z INFO Dropping candidate whose obj score is already present with <= violation\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        optimize_v8,
        "_active_all_results_progress",
        lambda _filename: {"evaluations": 18_750, "result": "active-run", "trailing_partial_entry": False},
    )

    status = optimize_v8.get_queue_status("durable-progress", None)

    assert status["progress"]["evaluations"] == 18_750
    assert status["progress"]["percent"] == 6.25
    assert status["progress"]["evaluation_source"] == "fallback_scan"
    assert status["progress"]["estimated"] is True
    assert status["progress"]["result"] == "active-run"


def test_active_all_results_progress_uses_verified_open_result_file(
    optimize_v8_roots, monkeypatch
) -> None:
    """Only an immediate PB8 result file opened by the verified process is counted."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result_dir = results / "active-result"
    result_dir.mkdir(parents=True)
    all_results = result_dir / "all_results.bin"
    all_results.write_bytes(b"".join(msgpack.packb({"evaluation": index}) for index in range(3)))
    (result_dir / optimize_v8._EVALUATION_PROGRESS_FILENAME).write_text(
        json.dumps({"contract_version": 1, "evaluations": 3, "all_results_size": all_results.stat().st_size}),
        encoding="utf-8",
    )

    class Process:
        """Minimal verified process with one durable result file."""

        def children(self, recursive=False):
            assert recursive is True
            return []

        def open_files(self):
            return [SimpleNamespace(path=str(all_results))]

    monkeypatch.setattr(
        optimize_v8,
        "_read_process_record",
        lambda _filename: {"pid": 123, "create_time": 456.0, "owned_results": []},
    )
    monkeypatch.setattr(optimize_v8, "_process_matches", lambda _filename, _record: True)
    monkeypatch.setattr(optimize_v8.psutil, "Process", lambda _pid: Process())

    progress = optimize_v8._active_all_results_progress("active-job")

    assert progress == {
        "evaluations": 3,
        "result": "active-result",
        "trailing_partial_entry": False,
        "scan_complete": True,
        "bytes_scanned": all_results.stat().st_size,
        "total_bytes": all_results.stat().st_size,
        "scan_percent": 100.0,
        "source": "runner",
    }


def test_active_evaluation_counter_resumes_after_partial_messagepack_record(
    optimize_v8_roots,
) -> None:
    """A live partial append must not be counted until its MessagePack record is complete."""
    _configs, _queue, _logs, results = optimize_v8_roots
    result_dir = results / "partial-active-result"
    result_dir.mkdir(parents=True)
    path = result_dir / "all_results.bin"
    complete = [msgpack.packb({"evaluation": index}) for index in range(2)]
    pending = msgpack.packb({"evaluation": 2, "payload": "pending"})
    path.write_bytes(b"".join(complete) + pending[:-1])

    first = optimize_v8._all_results_evaluation_count(path)
    with path.open("ab") as handle:
        handle.write(pending[-1:])
    second = optimize_v8._all_results_evaluation_count(path)

    assert first["evaluations"] == 2
    assert first["trailing_partial_entry"] is True
    assert second["evaluations"] == 3
    assert second["trailing_partial_entry"] is False
    assert second["scan_complete"] is True


def test_active_evaluation_counter_spreads_cold_scan_across_requests(
    optimize_v8_roots, monkeypatch
) -> None:
    """Large histories advance by a bounded byte budget instead of blocking one status request."""
    _configs, _queue, _logs, results = optimize_v8_roots
    path = results / "budgeted-result" / "all_results.bin"
    path.parent.mkdir(parents=True)
    records = [msgpack.packb({"evaluation": index, "padding": "x" * 32}) for index in range(4)]
    path.write_bytes(b"".join(records))
    monkeypatch.setattr(optimize_v8, "_ACTIVE_EVAL_SCAN_BUDGET_BYTES", len(records[0]) + len(records[1]))
    monkeypatch.setattr(optimize_v8, "_ACTIVE_EVAL_SCAN_BUDGET_SECONDS", 60.0)

    first = optimize_v8._all_results_evaluation_count(path)
    second = optimize_v8._all_results_evaluation_count(path)

    assert first["evaluations"] == 2
    assert first["scan_complete"] is False
    assert first["scan_percent"] == 50.0
    assert second["evaluations"] == 4
    assert second["scan_complete"] is True
    assert second["scan_percent"] == 100.0


def test_active_evaluation_counter_obeys_wall_clock_budget(
    optimize_v8_roots, monkeypatch
) -> None:
    """Dense small records cannot monopolize a status request beyond its time slice."""
    _configs, _queue, _logs, results = optimize_v8_roots
    path = results / "timed-result" / "all_results.bin"
    path.parent.mkdir(parents=True)
    records = [msgpack.packb({"evaluation": index}) for index in range(5)]
    path.write_bytes(b"".join(records))
    monkeypatch.setattr(optimize_v8, "_ACTIVE_EVAL_SCAN_BUDGET_BYTES", 1024 * 1024)
    monkeypatch.setattr(optimize_v8, "_ACTIVE_EVAL_SCAN_BUDGET_SECONDS", 0.0)

    first = optimize_v8._all_results_evaluation_count(path)

    assert first["evaluations"] == 1
    assert first["scan_complete"] is False
    assert first["bytes_scanned"] < first["total_bytes"]


def test_log_evaluation_estimate_adds_visible_drops_after_latest_iter(tmp_path) -> None:
    """Legacy runs get an immediate labeled lower bound before exact history scanning finishes."""
    path = tmp_path / "optimize.log"
    path.write_text(
        "INFO Iter: 120 | Pareto up | size:4\n"
        "INFO Dropping candidate whose obj score is already present\n"
        "INFO Dropping candidate whose obj score is already present\n",
        encoding="utf-8",
    )

    assert optimize_v8._estimate_log_evaluations(path) == 122


def test_config_metadata_seed_backtests_and_result_mode(optimize_v8_roots) -> None:
    """Config rows use shared seed metadata, owned backtest counts, null uncertainty, and result mode."""
    configs, _queue, _logs, results = optimize_v8_roots
    config = _full_pb8_config()
    config["pbgui"] = {"optimize_runtime": {"mode": "fresh"}, "optimize_seed_mode": "self"}
    optimize_v8.save_config("owned", config, None)
    analysis = optimize_v8._backtests_root() / "owned" / "run-1" / "analysis.json"
    analysis.parent.mkdir(parents=True)
    analysis.write_text("{}", encoding="utf-8")

    optimize_v8.save_config("uncertain", _full_pb8_config(), None)
    uncertain_path = configs / "uncertain" / "optimize.json"
    uncertain = json.loads(uncertain_path.read_text(encoding="utf-8"))
    uncertain["backtest"]["base_dir"] = "custom/location"
    uncertain_path.write_text(json.dumps(uncertain), encoding="utf-8")

    pareto = results / "suite-owned" / "pareto" / "candidate.json"
    pareto.parent.mkdir(parents=True)
    suite_result = _full_pb8_config()
    suite_result["backtest"]["base_dir"] = "backtests/pbgui/owned"
    suite_result["suite_metrics"] = {
        "scenario_labels": ["bull", "bear"],
        "metrics": {"quality": {"aggregated": 1.0}},
    }
    pareto.write_text(json.dumps(suite_result), encoding="utf-8")

    rows = {row["name"]: row for row in optimize_v8.list_configs(None)["configs"]}
    result_rows = {row["name"]: row for row in optimize_v8.list_results(None)["results"]}

    assert rows["owned"]["seed_mode"] == "self"
    assert rows["owned"]["seed_source"] == "__self__"
    assert rows["owned"]["backtest_count"] == 1
    assert rows["owned"]["result_mode"] == "suite"
    assert rows["owned"]["scenario_count"] == 2
    assert rows["uncertain"]["backtest_count"] is None
    assert result_rows["owned"]["strategy"] == "ema_anchor"


def test_config_list_fast_mode_skips_expensive_result_summaries(optimize_v8_roots, monkeypatch) -> None:
    """The visual config table should not wait for optimize-result inspection it does not display."""
    configs, _queue, _logs, _results = optimize_v8_roots
    config_dir = configs / "fast"
    config_dir.mkdir()
    (config_dir / "optimize.json").write_text(json.dumps(_full_pb8_config()), encoding="utf-8")
    monkeypatch.setattr(
        optimize_v8,
        "_list_results",
        lambda: (_ for _ in ()).throw(AssertionError("result summaries must be skipped")),
    )

    rows = optimize_v8.list_configs(session=None, include_result_summary=False)["configs"]

    assert [row["name"] for row in rows] == ["fast"]
    assert rows[0]["result_mode"] == "unknown"


def test_pareto_seed_validation_rejects_empty_and_unrelated_sources(optimize_v8_roots) -> None:
    """Only confined native PB8 seed files and non-empty managed seed directories are accepted."""
    _configs, _queue, _logs, results = optimize_v8_roots
    pareto = results / "seed-validation" / "pareto"
    pareto.mkdir(parents=True)

    with pytest.raises(HTTPException) as empty_error:
        optimize_v8._validate_launch_options({"mode": "pareto_seed", "source": str(pareto)})
    assert empty_error.value.status_code == 422

    unrelated = pareto / "notes.txt"
    unrelated.write_text("not a seed", encoding="utf-8")
    with pytest.raises(HTTPException) as unrelated_error:
        optimize_v8._validate_launch_options({"mode": "pareto_seed", "source": str(unrelated)})
    assert unrelated_error.value.status_code == 422

    native = pareto / "population_pareto.txt"
    native.write_text("native seed", encoding="utf-8")
    assert optimize_v8._validate_launch_options({"mode": "pareto_seed", "source": str(native)})["source"] == str(native)
    assert optimize_v8._validate_launch_options({"mode": "pareto_seed", "source": str(pareto)})["source"] == str(pareto)


def test_global_autostart_claim_blocks_only_other_automatic_claims(tmp_path, monkeypatch) -> None:
    """One version's automatic claim blocks the other while manual launch code remains independent."""
    lock_root = tmp_path / "locks"
    monkeypatch.setattr(optimize_autostart, "_state_root", lambda: lock_root)
    monkeypatch.setattr(optimize_autostart, "_optimizer_process_running", lambda: False)

    assert optimize_autostart.claim_autostart("v7", "v7-job") is True
    assert optimize_autostart.claim_autostart("v8", "v8-job") is False
    optimize_autostart.release_autostart("v7", "v7-job")
    assert optimize_autostart.claim_autostart("v8", "v8-job") is True


@pytest.mark.parametrize(
    "command",
    [
        ["/venv/bin/python", "-u", "/pb7/src/optimize.py", "/tmp/config.json"],
        ["/venv/bin/python", "/pbgui/backend/pb8/pb8_optimize_runner.py", "optimize", "/tmp/state"],
        ["/venv/bin/passivbot", "optimize", "/tmp/config.json"],
    ],
)
def test_optimizer_command_recognizes_manual_and_managed_jobs(command) -> None:
    """Autostart arbitration recognizes every supported PB7/PB8 launch shape."""
    assert optimize_autostart._is_optimizer_command(command) is True


def test_autostart_waits_while_a_manual_optimizer_is_running(tmp_path, monkeypatch) -> None:
    """Automatic PB7/PB8 starts must not overlap an already manual optimizer job."""
    monkeypatch.setattr(optimize_autostart, "_state_root", lambda: tmp_path / "locks")
    monkeypatch.setattr(optimize_autostart, "_optimizer_process_running", lambda: True)

    assert optimize_autostart.claim_autostart("v8", "queued-v8-job") is False


def test_live_pending_autostart_claim_survives_ttl(tmp_path, monkeypatch) -> None:
    """A slow PB8 preparation handshake cannot lose its global slot while its API owner is alive."""
    monkeypatch.setattr(optimize_autostart, "_state_root", lambda: tmp_path / "locks")
    monkeypatch.setattr(optimize_autostart, "_optimizer_process_running", lambda: False)
    monkeypatch.setattr(optimize_autostart, "_PENDING_TTL_SECONDS", 1.0)

    assert optimize_autostart.claim_autostart("v8", "slow-job") is True
    state = optimize_autostart._read_state()
    monkeypatch.setattr(optimize_autostart.time, "time", lambda: float(state["claimed_at"]) + 1000.0)

    assert optimize_autostart._claim_is_active(state) is True
    assert optimize_autostart.claim_autostart("v7", "other-job") is False


def test_manual_start_does_not_acquire_autostart_slot(monkeypatch) -> None:
    """The explicit PB8 start endpoint must call the worker without global autostart arbitration."""
    captured = {}
    monkeypatch.setattr(optimize_v8, "claim_autostart", lambda *args: pytest.fail("manual start claimed autostart"))
    monkeypatch.setattr(
        optimize_v8._worker,
        "launch",
        lambda filename, options, automatic: captured.update(filename=filename, options=options, automatic=automatic)
        or {"pid": 42},
    )

    assert optimize_v8.start_queue_item("manual-job", {"launch_options": {"mode": "fresh"}}, None) == {
        "ok": True,
        "pid": 42,
    }
    assert captured == {"filename": "manual-job", "options": {"mode": "fresh"}, "automatic": False}


def test_route_surface_covers_configs_queue_results_and_paretos() -> None:
    """The PB8 router must expose the backend panels and distinct runtime actions."""
    routes = {(method, route.path) for route in optimize_v8.router.routes for method in getattr(route, "methods", set())}
    expected = {
        ("GET", "/configs"),
        ("PUT", "/configs/{name}"),
        ("POST", "/queue"),
        ("POST", "/queue/{filename}/requeue-fresh"),
        ("POST", "/queue/{filename}/continue-pareto"),
        ("POST", "/queue/{filename}/resume-checkpoint"),
        ("GET", "/results"),
        ("GET", "/paretos"),
        ("POST", "/paretos/seed-bundle"),
        ("POST", "/results/3d-plot"),
        ("POST", "/results/pareto-dash"),
        ("POST", "/results/resume"),
        ("GET", "/main_page"),
        ("POST", "/ohlcv-preflight"),
    }
    assert expected <= routes


def test_ohlcv_preflight_logs_and_transforms_runtime_unavailable(monkeypatch) -> None:
    """PB8 update/runtime failures must be logged and exposed as retryable HTTP 503."""
    messages = []

    async def fail_preflight(_config):
        raise optimize_v8.PB8OhlcvUnavailableError("PB8 update active")

    monkeypatch.setattr(optimize_v8, "build_pb8_ohlcv_preflight", fail_preflight)
    monkeypatch.setattr(
        optimize_v8,
        "_log",
        lambda service, message, **kwargs: messages.append((service, message, kwargs)),
    )

    with pytest.raises(HTTPException) as error:
        asyncio.run(optimize_v8.get_ohlcv_preflight({"config": {}}, None))

    assert error.value.status_code == 503
    assert error.value.detail == "PB8 update active"
    assert any("OHLCV readiness failed" in message for _service, message, _kwargs in messages)


def test_configuration_update_busy_preserves_retryable_http_status(monkeypatch) -> None:
    """Config helper update contention must remain an actionable HTTP 503."""
    monkeypatch.setattr(optimize_v8, "_log", lambda *_args, **_kwargs: None)

    error = optimize_v8._configuration_error(
        "Preparing PB8 config",
        PB8RuntimeBusyError("PB8 update active"),
    )

    assert error.status_code == 503
    assert error.detail == "PB8 update active"


def test_v7_pareto_migration_source_is_confined_to_managed_results(tmp_path, monkeypatch) -> None:
    """Official V7 migration may read Pareto JSON only from PB7's managed result root."""
    pb7_root = tmp_path / "pb7"
    pareto = pb7_root / "optimize_results" / "run" / "pareto" / "candidate.json"
    pareto.parent.mkdir(parents=True)
    pareto.write_text("{}", encoding="utf-8")
    outside = tmp_path / "candidate.json"
    outside.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(optimize_v8, "pb7dir", lambda: str(pb7_root))

    assert optimize_v8._resolve_v7_pareto_config(str(pareto)) == pareto.resolve()
    with pytest.raises(HTTPException) as exc_info:
        optimize_v8._resolve_v7_pareto_config(str(outside))
    assert exc_info.value.status_code == 400


def test_queue_settings_match_pb7_and_apply_only_to_launch_copy(monkeypatch) -> None:
    """PB8 queue settings expose and apply the same CPU and market-data semantics as PB7."""
    saved = {}
    monkeypatch.setattr(optimize_v8.multiprocessing, "cpu_count", lambda: 8)
    monkeypatch.setattr(
        optimize_v8,
        "load_ini_section",
        lambda _section: {
            "autostart": "True",
            "cpu": "6",
            "cpu_override": "True",
            "use_pbgui_market_data": "True",
        },
    )
    monkeypatch.setattr(optimize_v8, "_load_optimizer_metadata", lambda **_kwargs: {"backends": [], "optimize_defaults": {}})
    monkeypatch.setattr(optimize_v8, "get_pb8_exchange_metadata", lambda: {"optimize": ["binance", "weex"]})
    monkeypatch.setattr(optimize_v8, "save_ini_section", lambda section, values: saved.update(section=section, values=values))

    settings = optimize_v8.get_settings(None)
    assert settings["autostart"] is True
    assert settings["cpu"] == 6
    assert settings["cpu_override"] is True
    assert settings["use_pbgui_market_data"] is True
    assert settings["cpu_max"] == 8
    assert settings["hsl_signal_modes"] == ["coin", "pside", "unified"]
    assert settings["exchange_options"] == ["binance", "weex"]

    source = {"backtest": {"ohlcv_source_dir": "original"}, "optimize": {"n_cpus": 2, "gpu": {"exact_workers": None}}}
    automatic = optimize_v8._apply_queue_launch_settings(
        source,
        {"cpu": "6", "cpu_override": "True", "use_pbgui_market_data": "True"},
        automatic=True,
        pbgui_data_path="/managed/market-data",
    )
    manual = optimize_v8._apply_queue_launch_settings(
        source,
        {"cpu": "6", "cpu_override": "True", "use_pbgui_market_data": "True"},
        automatic=False,
        pbgui_data_path="/managed/market-data",
    )
    assert automatic["optimize"]["n_cpus"] == 6
    assert manual["optimize"]["n_cpus"] == 2
    assert automatic["backtest"]["ohlcv_source_dir"] == "/managed/market-data"
    assert automatic["optimize"]["gpu"]["exact_workers"] is None
    assert manual["optimize"]["gpu"]["exact_workers"] is None
    assert source == {"backtest": {"ohlcv_source_dir": "original"}, "optimize": {"n_cpus": 2, "gpu": {"exact_workers": None}}}

    optimize_v8.update_settings(
        {"autostart": False, "cpu": 99, "cpu_override": False, "use_pbgui_market_data": False},
        None,
    )
    assert saved == {
        "section": "optimize_v7",
        "values": {
            "autostart": "False",
            "cpu": "8",
            "cpu_override": "False",
            "use_pbgui_market_data": "False",
        },
    }
    assert optimize_v8._QUEUE_SETTINGS_SECTION == "optimize_v7"
    source = Path(optimize_v8.__file__).read_text(encoding="utf-8")
    assert 'load_ini_section("optimize_v8")' not in source
    assert 'save_ini_section("optimize_v8"' not in source


class _RunningDashProcess:
    """Minimal live Popen-like object for session lifecycle tests."""

    def poll(self):
        """Report that the fake Dash process remains active."""
        return None


def _dash_record(session_id: str, pid: int, create_time: float, port: int = 8050) -> dict:
    """Build one complete durable Dash record rooted in the active test cache."""
    stage_root = optimize_v8._dash_cache_root() / session_id
    script = Path("/test/pb8/src/tools/pareto_dash.py")
    command = [
        "/test/pb8venv/bin/python",
        "-u",
        str(script),
        "--data-root",
        str(stage_root / "runs"),
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
    ]
    return {
        "session_id": session_id,
        "pid": pid,
        "create_time": create_time,
        "owner_pid": os.getpid(),
        "owner_create_time": 1.0,
        "command": command,
        "command_markers": command[1:],
        "result_dir": "/test/pb8/optimize_results/run",
        "proxy_root": f"/api/optimize-v8/results/pareto-dash/{session_id}/",
        "port": port,
        "process": _RunningDashProcess(),
        "stage_root": str(stage_root),
        "created_at": 100.0,
        "last_access": 100.0,
    }


def _request(headers: list[tuple[bytes, bytes]], body: bytes = b"") -> Request:
    """Build one Starlette request without a live ASGI server."""
    sent = False

    async def receive():
        nonlocal sent
        if sent:
            return {"type": "http.disconnect"}
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    return Request(
        {
            "type": "http",
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/dash",
            "raw_path": b"/dash",
            "query_string": b"",
            "headers": headers,
            "client": ("127.0.0.1", 1234),
            "server": ("testserver", 80),
        },
        receive,
    )


def test_dash_proxy_forwards_only_allowlisted_request_headers(dash_runtime_roots, monkeypatch) -> None:
    """Cookies, bearer credentials, API keys, and origin metadata must never reach PB8 Dash."""
    session_id = "a" * 12
    record = _dash_record(session_id, 101, 10.0)
    with optimize_v8._dash_lock:
        optimize_v8._dash_sessions[session_id] = record
    captured = {}

    class FakeAsyncClient:
        """Capture the request that the proxy would send to PB8 Dash."""

        def __init__(self, **_kwargs) -> None:
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def request(self, method, url, **kwargs):
            captured.update(method=method, url=url, **kwargs)
            return httpx.Response(
                200,
                headers={"content-type": "application/json", "set-cookie": "dash_secret=value"},
                content=b'{"requests_pathname_prefix":"/"}',
            )

    monkeypatch.setattr(optimize_v8.httpx, "AsyncClient", FakeAsyncClient)
    monkeypatch.setattr(optimize_v8, "_persist_dash_session", lambda _session: None)
    monkeypatch.setattr(optimize_v8.time, "time", lambda: 105.0)
    request = _request(
        [
            (b"accept", b"application/json"),
            (b"content-type", b"application/json"),
            (b"user-agent", b"pytest"),
            (b"cookie", b"pbgui_session=secret"),
            (b"authorization", b"Bearer secret"),
            (b"proxy-authorization", b"Basic secret"),
            (b"x-api-key", b"secret"),
            (b"x-auth-token", b"secret"),
            (b"origin", b"https://credentialed.example"),
            (b"referer", b"https://credentialed.example/private"),
        ],
        b"{}",
    )

    response = asyncio.run(optimize_v8.proxy_result_pareto_dash(session_id, request, "", None))

    assert response.status_code == 200
    assert "set-cookie" not in response.headers
    assert response.body == (
        f'{{"requests_pathname_prefix":"{record["proxy_root"]}"}}'.encode("utf-8")
    )
    assert captured["headers"] == {
        "accept": "application/json",
        "content-type": "application/json",
        "user-agent": "pytest",
    }
    assert captured["content"] == b"{}"


@pytest.mark.parametrize("encoded_root", ["/", "\\/", "\\u002f", "\\u002F"])
def test_dash_proxy_rewrites_serialized_root_prefixes(encoded_root: str) -> None:
    """Dash config prefixes must stay below the authenticated PB8 proxy for every encoding."""
    proxy_root = "/api/optimize-v8/results/pareto-dash/abc123def456/"
    content = (
        '{"requests_pathname_prefix":"' + encoded_root
        + '","routes_pathname_prefix":null,"url_base_pathname":"' + encoded_root + '"}'
    ).encode("utf-8")

    rewritten = optimize_v8._rewrite_dash_content(content, "text/html", proxy_root).decode("utf-8")

    assert rewritten.count(proxy_root) == 3
    assert '"requests_pathname_prefix":"/"' not in rewritten


def test_dash_proxy_preserves_native_html_without_injected_theme() -> None:
    """The authenticated proxy must not override the native PB8 dashboard presentation."""
    html = optimize_v8._rewrite_dash_content(
        b"<html><head></head><body></body></html>",
        "text/html; charset=utf-8",
        "/api/optimize-v8/results/pareto-dash/abc123def456/",
    )
    payload = optimize_v8._rewrite_dash_content(
        b'{"background":"white"}',
        "application/json",
        "/api/optimize-v8/results/pareto-dash/abc123def456/",
    )

    assert html == b"<html><head></head><body></body></html>"
    assert b"pbgui-pareto-dash-dark" not in html
    assert payload == b'{"background":"white"}'


def test_dash_response_strips_set_cookie_and_declared_hop_headers() -> None:
    """Dash cannot set browser cookies or return static and Connection-declared hop headers."""
    headers = httpx.Headers(
        {
            "content-type": "text/html",
            "set-cookie": "dash_secret=value; HttpOnly",
            "connection": "keep-alive, x-private-hop",
            "keep-alive": "timeout=5",
            "x-private-hop": "remove-me",
            "transfer-encoding": "chunked",
            "x-safe": "keep-me",
        }
    )

    filtered = optimize_v8._dash_response_headers(headers)

    assert filtered == {"content-type": "text/html", "x-safe": "keep-me"}


def test_dash_session_cap_reaps_expired_sessions_before_admission(dash_runtime_roots, monkeypatch) -> None:
    """Idle sessions are removed before a new launch consumes the bounded session capacity."""
    monkeypatch.setattr(optimize_v8, "_DASH_MAX_ACTIVE_SESSIONS", 2)
    monkeypatch.setattr(optimize_v8, "_DASH_IDLE_TTL_SECONDS", 10)
    monkeypatch.setattr(optimize_v8.time, "time", lambda: 200.0)
    monkeypatch.setattr(optimize_v8, "_cleanup_dash_record", lambda *_args, **_kwargs: None)
    expired_id = "b" * 12
    active_id = "c" * 12
    with optimize_v8._dash_lock:
        optimize_v8._dash_sessions[expired_id] = {
            "process": _RunningDashProcess(),
            "created_at": 100.0,
            "last_access": 100.0,
        }
        optimize_v8._dash_sessions[active_id] = {
            "process": _RunningDashProcess(),
            "created_at": 195.0,
            "last_access": 195.0,
        }

    optimize_v8._reserve_dash_launch("d" * 12)

    assert expired_id not in optimize_v8._dash_sessions
    assert active_id in optimize_v8._dash_sessions
    assert "d" * 12 in optimize_v8._dash_pending_sessions
    with pytest.raises(HTTPException) as exc_info:
        optimize_v8._reserve_dash_launch("e" * 12)
    assert exc_info.value.status_code == 429


def test_dash_startup_recovery_signals_only_exact_process_owner(dash_runtime_roots, monkeypatch) -> None:
    """Recovery cleans every stale record but signals only a non-reused PID with an exact command."""
    verified_id = "1" * 12
    reused_id = "2" * 12
    verified = _dash_record(verified_id, 111, 11.0)
    reused = _dash_record(reused_id, 222, 22.0)
    from backend.services import linux_process_identity as kernel
    boot = '11111111-1111-4111-8111-111111111111'
    for record in (verified, reused):
        record.update(boot_id=boot, start_ticks=record['pid'], owner_boot_id=boot, owner_start_ticks=1)
    monkeypatch.setattr(kernel, 'kernel_identity', lambda pid: {'boot_id': boot, 'start_ticks': pid if pid == 111 else 999})
    for record in (verified, reused):
        stage = Path(record["stage_root"])
        stage.mkdir(parents=True)
        optimize_v8._dash_log_path(record["session_id"]).parent.mkdir(parents=True, exist_ok=True)
        optimize_v8._dash_log_path(record["session_id"]).write_text("test log", encoding="utf-8")
    with optimize_v8._dash_registry_lock():
        optimize_v8._write_dash_registry_unlocked({verified_id: verified, reused_id: reused})
    terminated = []

    class FakePsProcess:
        """Expose an exact process and one PID-reuse create-time mismatch."""

        def __init__(self, pid: int) -> None:
            self.pid = pid

        def create_time(self) -> float:
            return 11.0 if self.pid == 111 else 99.0

        def cmdline(self) -> list[str]:
            return verified["command"] if self.pid == 111 else reused["command"]

        def terminate(self) -> None:
            terminated.append(self.pid)

        def wait(self, timeout: float) -> None:
            return None

        def kill(self) -> None:
            terminated.append(self.pid)

    monkeypatch.setattr(optimize_v8.psutil, "Process", FakePsProcess)
    monkeypatch.setattr(optimize_v8.psutil, "pid_exists", lambda pid: pid in {111, 222})
    monkeypatch.setattr(optimize_v8.platform, "system", lambda: "Windows")

    optimize_v8._recover_dash_registry()

    assert terminated == [111]
    assert not Path(verified["stage_root"]).exists()
    assert not Path(reused["stage_root"]).exists()
    assert not optimize_v8._dash_log_path(verified_id).exists()
    assert optimize_v8._read_dash_registry() == {}


def test_dash_launch_racing_shutdown_cleans_ready_process(dash_runtime_roots, monkeypatch, tmp_path) -> None:
    """A Dash process becoming ready after shutdown admission closes must never be registered."""
    session_id = "3" * 12
    from backend.services import linux_process_identity as kernel
    monkeypatch.setattr(kernel, 'kernel_identity', lambda pid: {'boot_id': '11111111-1111-4111-8111-111111111111', 'start_ticks': pid})
    result_dir = tmp_path / "pb8" / "optimize_results" / "run"
    result_dir.mkdir(parents=True)
    pb8_dir = tmp_path / "pb8-runtime"
    script = pb8_dir / "src" / "tools" / "pareto_dash.py"
    script.parent.mkdir(parents=True)
    script.write_text("# test", encoding="utf-8")
    monkeypatch.setattr(
        optimize_v8,
        "pb8_runtime_status",
        lambda: {"ready": True, "pb8dir": str(pb8_dir), "pb8venv": str(tmp_path / "venv" / "python")},
    )
    monkeypatch.setattr(optimize_v8, "_find_free_local_port", lambda: 8123)
    monkeypatch.setattr(optimize_v8, "rotate_managed_log_before_open", lambda *_args, **_kwargs: None)

    class FakeLease:
        """Track no state; release is intentionally idempotent for this race."""

        def release(self) -> None:
            return None

    class FakePopen:
        """Represent the newly spawned Dash process."""

        def __init__(self, command, **_kwargs) -> None:
            self.pid = 333
            self.command = command

        def poll(self):
            return None

    class FakePsProcess:
        """Provide stable start times for Dash and its API owner."""

        def __init__(self, pid: int) -> None:
            self.pid = pid

        def create_time(self) -> float:
            return 33.0 if self.pid == 333 else 1.0

    terminated = []

    def close_admission(_process, _port) -> None:
        with optimize_v8._dash_lock:
            optimize_v8._dash_admission_open = False

    monkeypatch.setattr(optimize_v8, "acquire_master_runtime_lock", lambda _root: FakeLease())
    monkeypatch.setattr(optimize_v8.subprocess, "Popen", FakePopen)
    monkeypatch.setattr(optimize_v8.psutil, "Process", FakePsProcess)
    monkeypatch.setattr(optimize_v8, "_wait_for_dash", close_admission)
    monkeypatch.setattr(optimize_v8, "_dash_process_matches", lambda record: record.get("pid") == 333)
    monkeypatch.setattr(optimize_v8, "_terminate_dash_record", lambda record: terminated.append(record["pid"]))

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8._launch_dash_session(session_id, result_dir, f"/dash/{session_id}/")

    assert exc_info.value.status_code == 503
    assert terminated == [333]
    assert session_id not in optimize_v8._dash_sessions
    assert session_id not in optimize_v8._dash_pending_sessions
    assert not (optimize_v8._dash_cache_root() / session_id).exists()
    assert optimize_v8._read_dash_registry() == {}


def test_stop_all_dash_sessions_isolates_cleanup_failures(dash_runtime_roots, monkeypatch) -> None:
    """One broken session cleanup must not skip later sessions, and repeated cleanup is harmless."""
    first = "4" * 12
    second = "5" * 12
    with optimize_v8._dash_lock:
        optimize_v8._dash_sessions[first] = {"process": _RunningDashProcess()}
        optimize_v8._dash_sessions[second] = {"process": _RunningDashProcess()}
    calls = []

    def isolated_stop(session_id: str) -> None:
        calls.append(session_id)
        with optimize_v8._dash_lock:
            optimize_v8._dash_sessions.pop(session_id, None)
        if session_id == first:
            raise RuntimeError("test cleanup failure")

    monkeypatch.setattr(optimize_v8, "_stop_dash_session", isolated_stop)
    monkeypatch.setattr(optimize_v8, "_log", lambda *_args, **_kwargs: None)

    optimize_v8._stop_all_dash_sessions()
    optimize_v8._stop_all_dash_sessions()

    assert calls == [first, second]
    assert optimize_v8._dash_sessions == {}
    assert optimize_v8._dash_admission_open is False


def _write_queue_job(filename: str, order: int, *, snapshot: bool = True) -> None:
    """Create one minimal isolated PB8 queue record for recovery tests."""
    if snapshot:
        optimize_v8._snapshot_dir(filename).mkdir(parents=True, exist_ok=True)
        optimize_v8._write_json(optimize_v8._snapshot_file(filename), {"backtest": {}, "optimize": {}})
    optimize_v8._write_json(
        optimize_v8._queue_file(filename),
        {
            "filename": filename,
            "name": filename,
            "snapshot_path": str(optimize_v8._snapshot_file(filename)),
            "launch_options": {"mode": "fresh"},
            "order": order,
        },
    )


def test_permanent_head_failure_allows_next_autostart_job(optimize_v8_roots, monkeypatch) -> None:
    """A missing head snapshot becomes actionable error and no longer blocks the next queue item."""
    _write_queue_job("broken-head", 0, snapshot=False)
    _write_queue_job("next-job", 1)
    worker = optimize_v8.OptimizeV8Worker()
    worker._running = True
    launched = []

    def fake_launch(filename, options, automatic):
        launched.append(filename)
        if filename == "broken-head":
            return optimize_v8.OptimizeV8Worker().launch(filename, options, automatic)
        worker._running = False
        return {"pid": 99, "create_time": 9.0}

    async def immediate_to_thread(func, *args):
        return func(*args)

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {"autostart": "True"})
    monkeypatch.setattr(optimize_v8, "claim_autostart", lambda *_args: True)
    monkeypatch.setattr(optimize_v8, "release_autostart", lambda *_args: None)
    monkeypatch.setattr(optimize_v8, "publish_autostart_process", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(optimize_v8.asyncio, "to_thread", immediate_to_thread)
    monkeypatch.setattr(optimize_v8.asyncio, "sleep", no_sleep)
    monkeypatch.setattr(worker, "launch", fake_launch)

    asyncio.run(worker._loop())

    assert launched == ["broken-head", "next-job"]
    failed = optimize_v8._read_json(optimize_v8._queue_file("broken-head"))
    assert failed["status_override"] == "error"
    assert failed["error_code"] == "prelaunch_failed"
    assert "snapshot" in failed["error_reason"].lower()
    assert "snapshot" in (optimize_v8._log_dir() / "broken-head.log").read_text(encoding="utf-8").lower()


def test_transient_runtime_failure_stays_queued_for_retry(optimize_v8_roots, monkeypatch) -> None:
    """Temporary PB8 runtime unavailability retries the same item instead of skipping it."""
    _write_queue_job("retry-job", 0)
    worker = optimize_v8.OptimizeV8Worker()
    worker._running = True
    attempts = []

    def fake_launch(filename, _options, _automatic):
        attempts.append(filename)
        if len(attempts) == 1:
            raise HTTPException(status_code=503, detail="PB8 runtime is not ready")
        worker._running = False
        return {"pid": 100, "create_time": 10.0}

    async def immediate_to_thread(func, *args):
        return func(*args)

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {"autostart": "True"})
    monkeypatch.setattr(optimize_v8, "claim_autostart", lambda *_args: True)
    monkeypatch.setattr(optimize_v8, "release_autostart", lambda *_args: None)
    monkeypatch.setattr(optimize_v8, "publish_autostart_process", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(optimize_v8.asyncio, "to_thread", immediate_to_thread)
    monkeypatch.setattr(optimize_v8.asyncio, "sleep", no_sleep)
    monkeypatch.setattr(worker, "launch", fake_launch)

    asyncio.run(worker._loop())

    assert attempts == ["retry-job", "retry-job"]
    data = optimize_v8._read_json(optimize_v8._queue_file("retry-job"))
    assert "status_override" not in data
    assert "will retry" in data["launch_message"]


def test_stopped_item_is_actionable_and_requeue_preserves_log(optimize_v8_roots, monkeypatch) -> None:
    """Stop records a useful error and fresh requeue clears state without deleting diagnostics."""
    _write_queue_job("stop-job", 0)
    monkeypatch.setattr(optimize_v8, "_terminate_verified", lambda _filename: None)

    optimize_v8.stop_queue_item("stop-job", None)
    stopped = optimize_v8._read_json(optimize_v8._queue_file("stop-job"))
    assert stopped["status_override"] == "error"
    assert stopped["error_code"] == "stopped"
    log_path = optimize_v8._log_dir() / "stop-job.log"
    assert log_path.is_file()

    optimize_v8.requeue_fresh("stop-job", None)
    reset = optimize_v8._read_json(optimize_v8._queue_file("stop-job"))
    assert "status_override" not in reset
    assert "error_reason" not in reset
    assert log_path.is_file()


def test_stale_reused_pid_is_never_signalled_and_can_be_reset(optimize_v8_roots, monkeypatch) -> None:
    """A reused live PID loses ownership immediately and cannot block stop or repair actions."""
    _write_queue_job("reused-pid", 0)
    data = optimize_v8._read_json(optimize_v8._queue_file("reused-pid"))
    data["started_at"] = 1.0
    optimize_v8._write_json(optimize_v8._queue_file("reused-pid"), data)
    optimize_v8._write_json(optimize_v8._pid_file("reused-pid"), {"pid": 777, "create_time": 1.0})
    (optimize_v8._log_dir() / "reused-pid.log").write_text("Optimization complete\n", encoding="utf-8")
    signalled = []
    monkeypatch.setattr(optimize_v8.psutil, "pid_exists", lambda pid: pid == 777)
    monkeypatch.setattr(optimize_v8, "_process_matches", lambda *_args: False)
    monkeypatch.setattr(optimize_v8, "_terminate_process", lambda pid: signalled.append(pid))

    assert optimize_v8._queue_item(optimize_v8._queue_file("reused-pid"))["status"] == "complete"
    assert signalled == []
    assert not optimize_v8._pid_file("reused-pid").exists()

    optimize_v8.stop_queue_item("reused-pid", None)
    optimize_v8.requeue_fresh("reused-pid", None)
    assert optimize_v8._queue_item(optimize_v8._queue_file("reused-pid"))["status"] == "queued"


def test_repair_config_rewrites_immutable_snapshot_without_second_prepare(optimize_v8_roots, monkeypatch) -> None:
    """Repair binds the selected managed config and replaces snapshot content without losing queue options."""
    optimize_v8.save_config(
        "replacement",
        {"backtest": {"exchanges": ["bybit"]}, "optimize": {"seed": 44, "n_cpus": 8}},
        None,
    )
    _write_queue_job("repair-job", 3)
    before = optimize_v8._read_json(optimize_v8._queue_file("repair-job"))
    before["launch_options"] = {"mode": "fresh", "fine_tune_params": ["bot.long.x"]}
    optimize_v8._write_json(optimize_v8._queue_file("repair-job"), before)
    monkeypatch.setattr(
        optimize_v8,
        "prepare_pb8_config",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("config prepared twice")),
    )

    optimize_v8.repair_queue_config("repair-job", {"name": "replacement"}, None)

    repaired = optimize_v8._read_json(optimize_v8._queue_file("repair-job"))
    snapshot = optimize_v8._read_json(optimize_v8._snapshot_file("repair-job"))
    assert repaired["filename"] == "repair-job"
    assert repaired["order"] == 3
    assert repaired["launch_options"] == before["launch_options"]
    assert repaired["exchange"] == ["bybit"]
    assert snapshot["optimize"]["seed"] == 44
    assert snapshot["optimize"]["n_cpus"] == 8


def test_repair_config_rolls_back_snapshot_when_queue_write_fails(optimize_v8_roots, monkeypatch) -> None:
    """Repair must preserve the old queue record and snapshot if metadata persistence fails."""
    optimize_v8.save_config("replacement", {"backtest": {"exchanges": ["bybit"]}, "optimize": {"seed": 44}}, None)
    _write_queue_job("repair-rollback", 3)
    old_queue = optimize_v8._read_json(optimize_v8._queue_file("repair-rollback"))
    old_snapshot = optimize_v8._read_json(optimize_v8._snapshot_file("repair-rollback"))
    original_write = optimize_v8._write_json

    def fail_queue_write(path, payload):
        if Path(path) == optimize_v8._queue_file("repair-rollback"):
            raise OSError("injected queue write failure")
        return original_write(path, payload)

    monkeypatch.setattr(optimize_v8, "_write_json", fail_queue_write)

    with pytest.raises(OSError, match="injected queue write failure"):
        optimize_v8.repair_queue_config("repair-rollback", {"name": "replacement"}, None)

    assert optimize_v8._read_json(optimize_v8._queue_file("repair-rollback")) == old_queue
    assert optimize_v8._read_json(optimize_v8._snapshot_file("repair-rollback")) == old_snapshot


def test_startup_recovers_interrupted_queue_repair(optimize_v8_roots) -> None:
    """A durable repair journal restores the previous snapshot after process interruption."""
    _write_queue_job("repair-crash", 1)
    original = optimize_v8._read_json(optimize_v8._snapshot_file("repair-crash"))
    snapshot_root = optimize_v8._snapshot_dir("repair-crash").parent
    backup = snapshot_root / ".repair-crash.repair-backup-test"
    optimize_v8._snapshot_dir("repair-crash").replace(backup)
    optimize_v8._snapshot_dir("repair-crash").mkdir()
    optimize_v8._write_json(optimize_v8._snapshot_file("repair-crash"), {"optimize": {"seed": 99}})
    repair_root = optimize_v8._queue_dir() / "repair"
    repair_root.mkdir(parents=True)
    optimize_v8._write_json(
        repair_root / "repair-crash.json",
        {"filename": "repair-crash", "backup": backup.name},
    )

    optimize_v8._reconcile_queue_artifacts()

    assert optimize_v8._read_json(optimize_v8._snapshot_file("repair-crash")) == original
    assert not backup.exists()
    assert not (repair_root / "repair-crash.json").exists()


def test_optimize_override_payload_limits_preserve_existing_bundle(optimize_v8_roots) -> None:
    """Oversized sparse overrides fail before replacing an existing Optimize bundle."""
    config = {
        "backtest": {"exchanges": ["bybit"]},
        "coin_overrides": {"BTC": {"override_config_path": "BTC.json"}},
        "optimize": {},
    }
    optimize_v8.save_config(
        "bounded",
        {"config": {**config, "optimize": {"seed": 1}}, "override_configs": {"BTC.json": {"value": 1}}},
        None,
    )
    before = optimize_v8._read_json(optimize_v8._config_file("bounded"))

    with pytest.raises(HTTPException) as error:
        optimize_v8.save_config(
            "bounded",
            {"config": {**config, "optimize": {"seed": 2}}, "override_configs": {"BTC.json": {"value": "x" * (1024 * 1024)}}},
            None,
        )

    assert error.value.status_code == 413
    assert optimize_v8._read_json(optimize_v8._config_file("bounded")) == before


def test_migrate_v7_opens_unsaved_preview_and_report_persists_on_manual_save(optimize_v8_roots, monkeypatch) -> None:
    """Conversion must publish nothing until the preview is explicitly saved with its report."""
    source = optimize_v8._v7_configs_dir() / "legacy.json"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("{}", encoding="utf-8")
    report = {"output_written": True, "manual_review_fields": [], "status": "ok"}
    monkeypatch.setattr(
        optimize_v8,
        "migrate_pb7_config",
        lambda *_args, **_kwargs: {
            "report": report,
            "config": {"backtest": {}, "optimize": {}},
            "optimize_metadata": {"strategies": ["trailing_grid_v7"]},
        },
    )

    response = optimize_v8.migrate_v7({"source_name": "legacy", "target_name": "migrated"}, None)

    expected = {**report, "dropped_unsupported_fields": [], "manual_review_required": False}
    assert response["report"] == expected
    assert response["editor"] == "optimize"
    assert response["draft_id"]
    assert not optimize_v8._config_dir("migrated").exists()
    draft = optimize_v8.get_migration_draft(response["draft_id"], None)
    assert draft["migration_report"] == expected
    assert draft["optimize_metadata"] == {"strategies": ["trailing_grid_v7"]}

    optimize_v8.save_config(
        "migrated",
        {
            "config": draft["config"],
            "override_configs": draft["override_configs"],
            "migration_report": draft["migration_report"],
        },
        create_only=True,
        session=None,
    )

    assert optimize_v8._read_json(optimize_v8._config_dir("migrated") / "migration_report.json") == expected


def test_migrate_v7_optimize_uses_shared_postprocessing(optimize_v8_roots, monkeypatch) -> None:
    """Optimize conversion must apply the same deterministic override and side safety rules."""
    source = optimize_v8._v7_configs_dir() / "legacy.json"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("{}", encoding="utf-8")
    migrated = {
        "backtest": {},
        "live": {"strategy_kind": "trailing_grid_v7"},
        "bot": {
            "long": {
                "risk": {"n_positions": 4, "total_wallet_exposure_limit": 1.0},
                "hsl": {"no_restart_drawdown_threshold": 0.5},
            },
            "short": {
                "risk": {"n_positions": 0, "total_wallet_exposure_limit": 0.0},
                "hsl": {"no_restart_drawdown_threshold": 0.5},
            },
        },
        "optimize": {
            "enable_overrides": ["lossless_close_trailing", "forward_tp_grid"],
            "fixed_params": [],
            "fixed_runtime_overrides": {
                "bot.long.hsl_no_restart_drawdown_threshold": 1,
            },
            "bounds": {},
        },
    }
    monkeypatch.setattr(
        optimize_v8,
        "migrate_pb7_config",
        lambda *_args, **_kwargs: {
            "report": {"output_written": True, "manual_review_fields": [], "status": "ok"},
            "config": migrated,
        },
    )

    response = optimize_v8.migrate_v7({"source_name": "legacy", "target_name": "migrated"}, None)
    draft = optimize_v8.get_migration_draft(response["draft_id"], None)
    saved = draft["config"]

    assert saved["optimize"]["enable_overrides"] == ["forward_tp_grid"]
    assert saved["optimize"]["fixed_params"] == ["bot.short"]
    assert saved["optimize"]["fixed_runtime_overrides"] == {
        "bot.long.hsl.no_restart_drawdown_threshold": 1,
    }
    assert saved["bot"]["long"]["hsl"]["no_restart_drawdown_threshold"] == 0.5
    assert response["report"]["status"] == "ok_with_adjustments"
    assert not optimize_v8._config_dir("migrated").exists()


def test_migrate_v7_returns_official_manual_review_report(optimize_v8_roots, monkeypatch) -> None:
    """Rejected migration exposes the official report without publishing a config."""
    source = optimize_v8._v7_configs_dir() / "legacy.json"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("{}", encoding="utf-8")
    report = {"output_written": False, "manual_review_fields": ["bot.long.example"]}
    monkeypatch.setattr(optimize_v8, "migrate_pb7_config", lambda *_args, **_kwargs: {"report": report})

    with pytest.raises(HTTPException) as error:
        optimize_v8.migrate_v7({"source_name": "legacy", "target_name": "rejected"}, None)

    assert error.value.status_code == 422
    assert error.value.detail["report"] == {
        **report,
        "dropped_unsupported_fields": [],
        "manual_review_required": True,
        "status": "manual_review_required",
    }
    assert not optimize_v8._config_dir("rejected").exists()


def test_migrate_v7_filters_run_only_review_from_optimize_context(optimize_v8_roots, monkeypatch) -> None:
    """Live execution findings must not block a complete Optimize migration."""
    source = optimize_v8._v7_configs_dir() / "legacy.json"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("{}", encoding="utf-8")
    report = {
        "output_written": True,
        "manual_review_fields": ["live.execution_delay_seconds"],
        "dropped_unsupported_fields": [],
    }
    calls = {}

    def fake_migrate(*_args, **kwargs):
        calls.update(kwargs)
        return {"report": report, "config": {"backtest": {}, "bot": {}, "optimize": {}}}

    monkeypatch.setattr(optimize_v8, "migrate_pb7_config", fake_migrate)

    response = optimize_v8.migrate_v7({"source_name": "legacy", "target_name": "migrated"}, None)

    assert calls["allow_manual_review_output"] is True
    assert response["report"]["manual_review_fields"] == []
    assert response["report"]["manual_review_required"] is False
    assert response["report"]["status"] == "ok"
    draft = optimize_v8.get_migration_draft(response["draft_id"], None)
    draft_report = draft["migration_report"]
    assert draft_report["manual_review_fields"] == []
    assert draft_report["manual_review_required"] is False
    assert draft_report["status"] == "ok"
    assert draft_report["official_review"]["manual_review_fields"] == ["live.execution_delay_seconds"]
    assert not optimize_v8._config_dir("migrated").exists()


def test_migrate_v7_optimize_uses_pb8_canonical_churn_migration(optimize_v8_roots, monkeypatch) -> None:
    """Optimize migration must preserve legacy live behavior without reviewing retired names."""
    source = optimize_v8._v7_configs_dir() / "legacy.json"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text(
        json.dumps(
            {
                "live": {"initial_entry_exec_max_market_dist_pct": 0.006},
                "backtest": {},
                "bot": {},
                "optimize": {"max_pending_starting_evals_per_cpu": 1},
                "pbgui": {"note": "metadata"},
            }
        ),
        encoding="utf-8",
    )
    prepared_inputs = []

    def fake_migrate(source_path, _output_path, **_kwargs):
        migrated_source = optimize_v8._read_json(Path(source_path))
        assert "initial_entry_exec_max_market_dist_pct" not in migrated_source["live"]
        assert "pbgui" not in migrated_source
        assert "max_pending_starting_evals_per_cpu" not in migrated_source["optimize"]
        return {
            "report": {"output_written": True, "manual_review_fields": []},
            "config": {
                "live": {
                    "order_replacement_churn_gate_activation_count": 10,
                    "order_replacement_churn_gate_market_dist_pct": 0.005,
                    "order_replacement_churn_gate_stability_minutes": 2.0,
                    "order_replacement_churn_gate_window_minutes": 10.0,
                },
                "backtest": {},
                "bot": {},
                "optimize": {},
            },
        }

    def fake_prepare(config, **_kwargs):
        prepared_inputs.append(copy.deepcopy(config))
        prepared = copy.deepcopy(config)
        live = prepared.setdefault("live", {})
        if "initial_entry_exec_max_market_dist_pct" in live:
            value = live.pop("initial_entry_exec_max_market_dist_pct")
            live["order_replacement_churn_gate_activation_count"] = 10
            live["order_replacement_churn_gate_market_dist_pct"] = value
            live["order_replacement_churn_gate_stability_minutes"] = 2.0
            live["order_replacement_churn_gate_window_minutes"] = 10.0
        return prepared

    monkeypatch.setattr(optimize_v8, "migrate_pb7_config", fake_migrate)
    monkeypatch.setattr(optimize_v8, "prepare_pb8_config", fake_prepare)

    response = optimize_v8.migrate_v7({"source_name": "legacy", "target_name": "migrated"}, None)
    draft = optimize_v8.get_migration_draft(response["draft_id"], None)
    saved = draft["config"]

    first_live = prepared_inputs[0]["live"]
    assert first_live["initial_entry_exec_max_market_dist_pct"] == 0.006
    assert "order_replacement_churn_gate_market_dist_pct" not in first_live
    assert saved["live"]["order_replacement_churn_gate_market_dist_pct"] == 0.006
    assert "initial_entry_exec_max_market_dist_pct" not in saved["live"]
    assert not optimize_v8._config_dir("migrated").exists()
    assert response["report"]["manual_review_fields"] == []
    assert response["report"]["pbgui_source_adjustments"] == [
        "pbgui",
        "optimize.max_pending_starting_evals_per_cpu (retired default 1)",
        "live.initial_entry_exec_max_market_dist_pct -> PB8 canonical churn-gate migration",
    ]


def test_optimize_migration_keeps_nondefault_pending_eval_limit_for_review() -> None:
    """A nondefault legacy concurrency limit must not be discarded as redundant."""
    payload, adjustments = optimize_v8.sanitize_optimize_migration_source(
        {
            "pbgui": {"note": "metadata"},
            "optimize": {"max_pending_starting_evals_per_cpu": 2},
        }
    )

    assert "pbgui" not in payload
    assert payload["optimize"]["max_pending_starting_evals_per_cpu"] == 2
    assert adjustments == ["pbgui"]


def test_migrate_v7_optimize_review_keeps_backtest_bot_and_optimize_fields(
    optimize_v8_roots, monkeypatch
) -> None:
    """Every field that changes an Optimize evaluation must remain reviewable."""
    source = optimize_v8._v7_configs_dir() / "legacy.json"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("{}", encoding="utf-8")
    report = {
        "output_written": True,
        "manual_review_fields": [
            "live.execution_delay_seconds",
            "backtest.suite",
            "bot.long.example",
            "optimize.bounds.example",
        ],
        "dropped_unsupported_fields": [],
    }
    monkeypatch.setattr(
        optimize_v8,
        "migrate_pb7_config",
        lambda *_args, **_kwargs: {
            "report": report,
            "config": {"backtest": {}, "bot": {}, "optimize": {}},
        },
    )

    with pytest.raises(HTTPException) as error:
        optimize_v8.migrate_v7({"source_name": "legacy", "target_name": "rejected"}, None)

    assert error.value.detail["report"]["manual_review_fields"] == [
        "backtest.suite",
        "bot.long.example",
        "optimize.bounds.example",
    ]
    assert not optimize_v8._config_dir("rejected").exists()


def test_startup_reconciliation_repairs_partial_and_cleans_only_stale_orphans(optimize_v8_roots, monkeypatch) -> None:
    """Startup repairs partial queue metadata, preserves live orphans, and retains every orphan log."""
    optimize_v8._snapshot_dir("partial").mkdir(parents=True)
    optimize_v8._write_json(optimize_v8._snapshot_file("partial"), {"backtest": {}, "optimize": {}})
    optimize_v8._write_json(optimize_v8._queue_file("partial"), {"name": ""})
    for filename, pid in (("live-orphan", 10), ("stale-orphan", 20)):
        optimize_v8._snapshot_dir(filename).mkdir(parents=True)
        optimize_v8._launch_dir(filename).mkdir(parents=True)
        optimize_v8._write_json(optimize_v8._pid_file(filename), {"pid": pid, "create_time": float(pid)})
        optimize_v8._state_file(filename).parent.mkdir(parents=True, exist_ok=True)
        optimize_v8._state_file(filename).write_text("{}", encoding="utf-8")
        (optimize_v8._log_dir() / f"{filename}.log").write_text("keep\n", encoding="utf-8")
    monkeypatch.setattr(
        optimize_v8,
        "_process_matches",
        lambda filename, _record: filename == "live-orphan",
    )

    optimize_v8._reconcile_queue_artifacts()

    partial = optimize_v8._read_json(optimize_v8._queue_file("partial"))
    assert partial["filename"] == "partial"
    assert partial["name"] == "partial"
    assert isinstance(partial["order"], int)
    assert optimize_v8._snapshot_dir("live-orphan").exists()
    assert optimize_v8._launch_dir("live-orphan").exists()
    assert not optimize_v8._snapshot_dir("stale-orphan").exists()
    assert not optimize_v8._launch_dir("stale-orphan").exists()
    assert (optimize_v8._log_dir() / "live-orphan.log").exists()
    assert (optimize_v8._log_dir() / "stale-orphan.log").exists()


def test_partial_reorder_is_deterministic_and_recoverable(optimize_v8_roots, monkeypatch) -> None:
    """The reorder journal remains authoritative until every atomic queue-file update completes."""
    for index, filename in enumerate(("one", "two", "three")):
        _write_queue_job(filename, index)
    original_write = optimize_v8._write_json
    failed = False

    def interrupted_write(path, payload):
        nonlocal failed
        if path == optimize_v8._queue_file("one") and payload.get("order") == 1 and not failed:
            failed = True
            raise OSError("simulated interruption")
        return original_write(path, payload)

    monkeypatch.setattr(optimize_v8, "_write_json", interrupted_write)
    with pytest.raises(OSError):
        optimize_v8.reorder_queue({"filenames": ["three", "one", "two"]}, None)
    assert [item["filename"] for item in optimize_v8._load_queue()] == ["three", "one", "two"]

    monkeypatch.setattr(optimize_v8, "_write_json", original_write)
    with optimize_v8._queue_lock():
        optimize_v8._recover_pending_reorder_unlocked()
    assert [optimize_v8._read_json(optimize_v8._queue_file(name))["order"] for name in ("three", "one", "two")] == [0, 1, 2]
    assert not optimize_v8._reorder_file().exists()


def test_automatic_launch_revalidates_final_queue_order(optimize_v8_roots) -> None:
    """A worker selection made before a reorder cannot launch the old head."""
    _write_queue_job("old-head", 1)
    _write_queue_job("new-head", 0)

    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.OptimizeV8Worker().launch("old-head", None, True)

    assert exc_info.value.status_code == 409
    assert "order changed" in str(exc_info.value.detail).lower()


def test_worker_loop_retries_unexpected_iteration_error(monkeypatch) -> None:
    """An unexpected settings/read failure is logged and followed by another worker iteration."""
    worker = optimize_v8.OptimizeV8Worker()
    worker._running = True
    calls = 0

    def flaky_settings(_section):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("temporary read failure")
        worker._running = False
        return {"autostart": "False"}

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr(optimize_v8, "load_ini_section", flaky_settings)
    monkeypatch.setattr(optimize_v8.asyncio, "sleep", no_sleep)
    monkeypatch.setattr(optimize_v8, "_log", lambda *_args, **_kwargs: None)

    asyncio.run(worker._loop())

    assert calls == 2


@pytest.mark.parametrize('screening,reused,expected', [([], 0, 90112), ([], 100, 90012),
    ([{'candidate_count':8192},{'candidate_count':2048},{'candidate_count':512}], 0, 92672)])
def test_gpu_generation_profiles_advance_actual_proxy_count(screening, reused, expected):
    """Each generation advances native counted work between sparse summary lines."""
    profile = {'event':'generation','generation':11,'population_size':8192,'seed_proxy_reused':reused,
               'screening':screening,'exact_completed':700,'exact_inflight':64}
    line = '[gpu-profile] ' + json.dumps(profile) + '\n'
    parsed = optimize_v8._parse_optimize_log_status(
        'GPU optimize | gen=10 proxy=81920 (200.0/s) exact=640 inflight=0\n' + line + line)
    assert parsed['proxy_evaluations'] == expected
    assert parsed['generation'] == 11
    assert parsed['exact_evaluations'] == 700 and parsed['exact_inflight'] == 64


def test_gpu_generation_profiles_never_estimate_missing_work():
    """A log gap needs a new native counter anchor before accumulation can resume."""
    profile = lambda generation: '[gpu-profile] ' + json.dumps(
        {'event':'generation','generation':generation,'population_size':4000,'exact_completed':1000}) + '\n'
    text = 'GPU optimize | gen=10 proxy=81920 (200.0/s) exact=640 inflight=0\n' + profile(12) + profile(13)
    assert optimize_v8._parse_optimize_log_status(text)['proxy_evaluations'] == 81920
    parsed = optimize_v8._parse_optimize_log_status(text +
        'GPU optimize | gen=20 proxy=160000 (200.0/s) exact=1200 inflight=0\n' + profile(21))
    assert parsed['proxy_evaluations'] == 164000


@pytest.mark.parametrize('profile', [{'event':'generation','generation':11,'population_size':True},
    {'event':'generation','generation':11,'population_size':8192,'seed_proxy_reused':8193},
    {'event':'generation','generation':11,'population_size':8192,'screening':[{'candidate_count':-1}]},
    {'event':'generation','generation':11,'population_size':8192,'screening':[{'candidate_count':'8192'}]}])
def test_invalid_gpu_generation_profiles_cannot_trigger_budget_stop(profile):
    """Invalid counted-work fields cannot fabricate quota exhaustion."""
    parsed = optimize_v8._parse_optimize_log_status(
        'GPU optimize | gen=10 proxy=81920 (200.0/s) exact=640 inflight=0\n[gpu-profile] ' + json.dumps(profile))
    assert parsed['proxy_evaluations'] == 81920


def test_detached_local_optimizer_enables_gpu_generation_profiles(optimize_v8_roots, monkeypatch):
    """Local GPU limit supervision needs native generation events in detached launches."""
    calls = []
    monkeypatch.setattr(optimize_v8, '_systemd_user_manager_available', lambda: False)
    monkeypatch.setattr(optimize_v8.platform, 'system', lambda: 'Linux')
    monkeypatch.setattr(optimize_v8.subprocess, 'Popen', lambda command, **kwargs:calls.append((command,kwargs)))
    optimize_v8._launch_optimizer_runner('profile-job', ['/venv/bin/python','runner.py'],
                                         Path('/pb8'), optimize_v8._log_dir() / 'profile-job.log')
    assert calls[0][1]['env']['PASSIVBOT_GPU_PROFILE'] == '1'
    assert calls[0][1]['start_new_session'] is True


@pytest.mark.parametrize('counts', ['128 exact evaluations', '16 seed and 128 exact evaluations'])
def test_gpu_resume_restarts_proxy_counter_before_generation_profiles(counts):
    """Current and older checkpoint logs anchor a new native proxy budget at zero."""
    parsed = optimize_v8._parse_optimize_log_status(
        'GPU optimize | gen=100 proxy=999999 (200.0/s) exact=10000 inflight=0\n'
        'Resumed GPU optimizer at generation 20 with ' + counts + '\n'
        '[gpu-profile] ' + json.dumps({'event':'generation','generation':21,'population_size':1024}))
    assert parsed['proxy_evaluations'] == 1024 and parsed['generation'] == 21


@pytest.mark.parametrize('stage', ['gpu_proxy', 'generation_complete', 'exact_wait'])
def test_current_gpu_progress_restores_absolute_proxy_limit_counter(stage):
    """Modern cumulative counters survive tail-only logs without JSON profiling."""
    text = (f'2026-10-03T00:24:35Z INFO GPU optimizer progress | gen=115 phase={stage} | '
            'evolution_proxy_completed_run=117760 seed_proxy=999999 seed_exact=99 '
            'evolution_exact=3648/10000000 evolution_pending=32 front=997 feasible=997\n')
    parsed = optimize_v8._parse_optimize_log_status(text)
    assert parsed['proxy_evaluations'] == 117760
    assert parsed['exact_evaluations'] == 3648
    assert parsed['exact_inflight'] == 32
    assert parsed['generation'] == 115 and parsed['front'] == 997
    assert parsed['backend'] == 'gpu' and parsed['stage'] == stage
    # A matching optional profile must not add the generation population twice.
    text += '[gpu-profile] {"event":"generation","generation":115,"population_size":1024,"exact_completed":3648}\n'
    assert optimize_v8._parse_optimize_log_status(text)['proxy_evaluations'] == 117760


@pytest.mark.parametrize('counter', [
    'evolution_proxy_completed_run=-1 seed_proxy=999 evolution_exact=2/10000000 evolution_pending=64',
    'evolution_proxy_completed_run=1.5 seed_proxy=999 evolution_exact=2/10000000 evolution_pending=64',
    'evolution_proxy_completed_run=42 seed_proxy=999 evolution_exact=-2/10000000 evolution_pending=64',
    'evolution_proxy_completed_run=42 seed_proxy=999 evolution_exact=2/10000000 evolution_pending=-64',
    'seed_proxy=999 seed_exact=99 evolution_exact=2/10000000 evolution_pending=64',
])
def test_invalid_current_gpu_progress_cannot_authorize_proxy_stop(counter):
    """Seeds and malformed counters cannot silently consume the run allowance."""
    parsed = optimize_v8._parse_optimize_log_status('GPU optimizer progress | gen=1 phase=gpu_proxy | '+counter)
    assert parsed['proxy_evaluations'] is None


def test_log_terminal_status_reuses_unchanged_log_tail(optimize_v8_roots, monkeypatch) -> None:
    """Finished logs are read once until they are written again (#400)."""
    monkeypatch.setattr(optimize_v8, "_log_terminal_status_cache", {})
    log_path = optimize_v8._log_dir() / "cached-log.log"
    log_path.write_text("Optimization complete\n", encoding="utf-8")
    opened = []
    original_open = Path.open

    def counting_open(self, mode="r", *args, **kwargs):
        if self == log_path and mode == "rb":
            opened.append(self)
        return original_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", counting_open)
    assert optimize_v8._read_log_terminal_status("cached-log") == "complete"
    assert optimize_v8._read_log_terminal_status("cached-log") == "complete"
    assert len(opened) == 1

    log_path.write_text("crashed\n", encoding="utf-8")
    assert optimize_v8._read_log_terminal_status("cached-log") == "error"
    assert len(opened) == 2


def test_automatic_launch_order_check_skips_full_queue_load(optimize_v8_roots, monkeypatch) -> None:
    """The autostart recheck neither reloads display rows nor estimates candles (#400)."""
    _write_queue_job("head", 0)
    _write_queue_job("tail", 1)
    monkeypatch.setattr(optimize_v8, "_load_queue", lambda: pytest.fail("launch reloaded the full queue"))
    monkeypatch.setattr(optimize_v8, "estimate_snapshot", lambda *_args: pytest.fail("launch estimated candles"))
    checked = []
    original_status = optimize_v8._queue_status
    monkeypatch.setattr(optimize_v8, "_queue_status", lambda data: checked.append(data["filename"]) or original_status(data))

    assert optimize_v8._autostart_candidate() == "head"
    checked.clear()
    assert optimize_v8._first_manual_queued_filename() == "head"
    assert checked == ["head"]
    with pytest.raises(HTTPException) as exc_info:
        optimize_v8.OptimizeV8Worker().launch("tail", None, True)
    assert exc_info.value.status_code == 409
    assert "order changed" in str(exc_info.value.detail).lower()


def test_worker_stop_during_autostart_claim_releases_late_claim(monkeypatch) -> None:
    """A claim that completes after stop() is released instead of blocking autostart forever."""
    started = threading.Event()
    proceed = threading.Event()
    released = []

    def slow_claim():
        started.set()
        proceed.wait(5)
        return "claimed-job"

    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {"autostart": "True"})
    monkeypatch.setattr(optimize_v8.OptimizeV8Worker, "_claim_autostart_candidate", staticmethod(slow_claim))
    monkeypatch.setattr(optimize_v8, "release_autostart", lambda version, job: released.append((version, job)))
    worker = optimize_v8.OptimizeV8Worker()
    monkeypatch.setattr(worker, "launch", lambda *_args: pytest.fail("stopped worker launched a job"))

    async def scenario() -> None:
        worker._running = True
        worker._task = asyncio.create_task(worker._loop())
        await asyncio.to_thread(started.wait, 5)
        stopping = asyncio.create_task(worker.stop())
        await asyncio.sleep(0.05)
        assert not stopping.done(), "stop() returned while the claim thread could still reserve the slot"
        proceed.set()
        await asyncio.wait_for(stopping, 5)

    asyncio.run(scenario())
    assert released == [("v8", "claimed-job")]
    assert worker._task is None


def test_concurrent_worker_stops_wait_for_claim_and_release_it(monkeypatch) -> None:
    """A second stop() cannot interrupt claim cleanup; both stops wait for it (two browser tabs)."""
    started = threading.Event()
    proceed = threading.Event()
    released = []

    def slow_claim():
        started.set()
        proceed.wait(5)
        return "claimed-job"

    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {"autostart": "True"})
    monkeypatch.setattr(optimize_v8.OptimizeV8Worker, "_claim_autostart_candidate", staticmethod(slow_claim))
    monkeypatch.setattr(optimize_v8, "release_autostart", lambda version, job: released.append((version, job)))
    worker = optimize_v8.OptimizeV8Worker()
    monkeypatch.setattr(worker, "launch", lambda *_args: pytest.fail("stopped worker launched a job"))

    async def scenario() -> None:
        worker._running = True
        worker._task = asyncio.create_task(worker._loop())
        await asyncio.to_thread(started.wait, 5)
        first = asyncio.create_task(worker.stop())
        await asyncio.sleep(0.05)
        second = asyncio.create_task(worker.stop())
        await asyncio.sleep(0.05)
        assert not first.done() and not second.done(), "a stop returned while the claim thread was still running"
        proceed.set()
        await asyncio.wait_for(asyncio.gather(first, second), 5)

    asyncio.run(scenario())
    assert released == [("v8", "claimed-job")]
    assert worker._task is None


@pytest.mark.parametrize("launch_fails", [False, True])
def test_worker_stop_during_autostart_launch_settles_claim(monkeypatch, launch_fails) -> None:
    """Stopping mid-launch returns promptly; the late launch publishes ownership or releases its claim."""
    launching = threading.Event()
    proceed = threading.Event()
    events = []

    def slow_launch(filename, _options, automatic):
        assert automatic is True
        launching.set()
        proceed.wait(5)
        if launch_fails:
            raise RuntimeError("runner exited")
        return {"pid": 4321, "create_time": 1.0}

    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {"autostart": "True"})
    monkeypatch.setattr(optimize_v8.OptimizeV8Worker, "_claim_autostart_candidate", staticmethod(lambda: "job"))
    monkeypatch.setattr(optimize_v8, "release_autostart", lambda version, job: events.append(("release", job)))
    monkeypatch.setattr(optimize_v8, "publish_autostart_process", lambda version, job, pid, *_args, **_kwargs: events.append(("publish", job, pid)))
    monkeypatch.setattr(optimize_v8, "_record_launch_failure", lambda job, exc: events.append(("failure", job)) or False)
    monkeypatch.setattr(optimize_v8, "_launch_config_file", lambda job: Path("/tmp") / f"{job}.json")
    monkeypatch.setattr(optimize_v8, "_log", lambda *_args, **_kwargs: None)
    worker = optimize_v8.OptimizeV8Worker()
    monkeypatch.setattr(worker, "launch", slow_launch)

    async def scenario() -> None:
        worker._running = True
        worker._task = asyncio.create_task(worker._loop())
        await asyncio.to_thread(launching.wait, 5)
        await asyncio.wait_for(asyncio.gather(worker.stop(), worker.stop()), 1)
        assert events == []
        proceed.set()
        for _ in range(100):
            if events:
                break
            await asyncio.sleep(0.01)
        await worker.drain_autostart_launches()

    asyncio.run(scenario())
    expected = [("release", "job"), ("failure", "job")] if launch_fails else [("publish", "job", 4321)]
    assert events == expected


@pytest.mark.parametrize("launch_fails", [False, True])
def test_autostart_launch_settles_after_event_loop_closes(monkeypatch, launch_fails) -> None:
    """Closing the event loop cannot discard a running launch's success or failure."""
    launching = threading.Event()
    proceed = threading.Event()
    settled = threading.Event()
    events = []
    loop_errors = []

    def slow_launch(*_args):
        launching.set()
        assert proceed.wait(5)
        if launch_fails:
            raise RuntimeError("runner exited")
        return {"pid": 4321, "create_time": 1.0}

    def publish(*_args, **_kwargs):
        events.append("publish")
        settled.set()

    def log(*_args, **_kwargs):
        events.append("log")
        settled.set()

    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {"autostart": "True"})
    monkeypatch.setattr(optimize_v8, "release_autostart", lambda *_args: events.append("release"))
    monkeypatch.setattr(optimize_v8, "publish_autostart_process", publish)
    monkeypatch.setattr(optimize_v8, "_record_launch_failure", lambda *_args: events.append("failure") or False)
    monkeypatch.setattr(optimize_v8, "_launch_config_file", lambda _job: Path("/tmp/unused-launch-config.json"))
    monkeypatch.setattr(optimize_v8, "_log", log)
    worker = optimize_v8.OptimizeV8Worker()
    monkeypatch.setattr(worker, "_claim_autostart_candidate", lambda: "job")
    monkeypatch.setattr(worker, "launch", slow_launch)
    unblock = threading.Timer(0.1, proceed.set)

    async def scenario() -> None:
        asyncio.get_running_loop().set_exception_handler(lambda _loop, context: loop_errors.append(context))
        worker.start()
        assert await asyncio.to_thread(launching.wait, 5)
        await worker.stop()
        unblock.start()
        # asyncio.run now cancels remaining tasks and closes this event loop.

    try:
        asyncio.run(scenario())
        assert settled.wait(5), "launch result was lost when the event loop closed"
        assert events == (["release", "failure", "log"] if launch_fails else ["publish"])
        assert loop_errors == []
    finally:
        proceed.set()
        unblock.cancel()
        if unblock.ident is not None:
            unblock.join()
        asyncio.run(worker.drain_autostart_launches())


@pytest.mark.parametrize("launch_fails", [False, True])
def test_api_shutdown_drains_autostart_launch_before_resource_cleanup(monkeypatch, launch_fails) -> None:
    """API shutdown joins launch controllers before closing dependencies, preserving detached jobs."""
    launching = threading.Event()
    proceed = threading.Event()
    events = []

    def slow_launch(*_args):
        launching.set()
        assert proceed.wait(5)
        if launch_fails:
            raise RuntimeError("runner exited")
        return {"pid": 4321, "create_time": 1.0}

    monkeypatch.setattr(optimize_v8, "load_ini_section", lambda _section: {"autostart": "True"})
    monkeypatch.setattr(optimize_v8, "release_autostart", lambda *_args: events.append("release"))
    monkeypatch.setattr(optimize_v8, "publish_autostart_process", lambda *_args, **_kwargs: events.append("publish"))
    monkeypatch.setattr(optimize_v8, "_record_launch_failure", lambda *_args: events.append("failure") or False)
    monkeypatch.setattr(optimize_v8, "_launch_config_file", lambda _job: Path("/tmp/unused-launch-config.json"))
    monkeypatch.setattr(optimize_v8, "_log", lambda *_args, **_kwargs: None)
    for name in (
        "_stop_all_dash_sessions", "shutdown_pb8_ohlcv_start_date_jobs",
        "_shutdown_active_evaluation_scans", "interrupt_pb8_migration_helper",
        "shutdown_pb8_migration_helper",
    ):
        monkeypatch.setattr(optimize_v8, name, lambda: events.append("cleanup"))
    monkeypatch.setattr(optimize_v8, "_migration_helper_warmup_task", None)
    worker = optimize_v8.OptimizeV8Worker()
    monkeypatch.setattr(optimize_v8, "_worker", worker)
    monkeypatch.setattr(worker, "_claim_autostart_candidate", lambda: "job")
    monkeypatch.setattr(worker, "launch", slow_launch)

    async def scenario() -> None:
        worker.start()
        assert await asyncio.to_thread(launching.wait, 5)
        closing = asyncio.create_task(optimize_v8.shutdown())
        second_closing = asyncio.create_task(optimize_v8.shutdown())
        try:
            await asyncio.sleep(0.05)
            assert not closing.done() and not second_closing.done(), "API shutdown returned while its launch was still running"
            assert events == [], "dependencies were closed before launch settlement"
        finally:
            proceed.set()
            await asyncio.wait_for(asyncio.gather(closing, second_closing), 5)
        await optimize_v8.shutdown()  # Repeated shutdown is harmless.

    asyncio.run(scenario())
    expected = ["release", "failure"] if launch_fails else ["publish"]
    assert events[:len(expected)] == expected
    assert events[len(expected):] == ["cleanup"] * 15
    assert worker._launch_executor is None


@pytest.mark.parametrize('settings', [
    {'convergence_enabled': 'true'}, {'convergence_min_exact': True},
    {'convergence_min_exact': 255}, {'convergence_min_exact': 256.5},
    {'convergence_patience': 127}, {'convergence_patience': 10000001},
    {'convergence_tolerance_pct': float('nan')}, {'convergence_tolerance_pct': float('inf')},
    {'convergence_tolerance_pct': 0}, {'convergence_tolerance_pct': 10.1},
])
def test_local_convergence_validation_rejects_invalid_settings(settings):
    """Local reviewed settings use strict finite values and cloud-equivalent limits."""
    with pytest.raises(HTTPException) as error:
        optimize_v8._validate_launch_options({'convergence_config': settings})
    assert error.value.status_code == 422


def test_local_convergence_immutable_options_and_resume(optimize_v8_roots, monkeypatch):
    """A queued job retains its reviewed detector independently of saved/rental edits."""
    from backend.optimize.optimize_convergence import DEFAULTS
    config = _full_pb8_config()
    settings = {**DEFAULTS, 'convergence_enabled': True, 'convergence_min_exact': 256}
    config['pbgui']['optimize_runtime']['convergence_config'] = settings
    optimize_v8.save_config('local-convergence', config, None)
    filename = optimize_v8.add_to_queue({'name': 'local-convergence'}, None)['filename']
    config['pbgui']['optimize_runtime']['convergence_config'] = DEFAULTS
    optimize_v8.save_config('local-convergence', config, None)
    row = optimize_v8._read_json(optimize_v8._queue_file(filename))
    assert row['launch_options']['convergence_config'] == settings
    assert optimize_v8._read_json(optimize_v8._snapshot_file(filename))['pbgui']['optimize_runtime']['convergence_config'] == settings
    result = _make_resumable_result(optimize_v8_roots[3] / 'resumable', config)
    monkeypatch.setattr(optimize_v8, '_preflight_checkpoint_resume', lambda *_: None)
    optimize_v8.resume_checkpoint(filename, {'source': str(result)}, None)
    assert optimize_v8._read_json(optimize_v8._queue_file(filename))['launch_options']['convergence_config'] == settings


@pytest.mark.parametrize('legacy,stopped', [(False, False), (True, False), (False, True)])
def test_result_resume_preserves_reviewed_settings_and_convergence_history(
    optimize_v8_roots, monkeypatch, legacy, stopped,
):
    """Native results without pbgui survive result rename, immutable queueing and actual launch options."""
    from backend.pb8 import pb8_local_convergence as local
    from backend.optimize.optimize_convergence import advance, DEFAULTS
    configs, _queue, _logs, results = optimize_v8_roots

    def reject_host_process(*_args, **_kwargs):
        """Any accidental real process inspection invalidates this isolated scenario."""
        pytest.fail('Results-resume regression must not inspect host processes')

    monkeypatch.setattr(optimize_v8.psutil, 'Process', reject_host_process)
    native = _full_pb8_config()
    native.pop('pbgui')  # PB8's native saved config omits PBGui metadata.
    native['backtest']['base_dir'] = 'backtests/pbgui/original'
    native['optimize']['iters'] = 10000
    result = _make_resumable_result(results / 'native-result', native)
    (result / 'pareto').mkdir()
    point = result / 'pareto' / 'a.json'
    point.write_text(json.dumps({'metrics': {'constraint_violation': 0, 'unpenalized_objectives': [1]}}))
    store = SimpleNamespace(directory=str(result), n_iters=1000, _front=['a'],
        _entries={'a': str(point)}, _lock=threading.RLock())
    recorder = SimpleNamespace(store=store, scoring_specs=[SimpleNamespace(to_config=lambda: native['optimize']['scoring'][0])])
    settings = {**DEFAULTS, 'convergence_enabled': True}
    identity = (optimize_v8._legacy_convergence_identity if legacy else optimize_v8._convergence_identity)(native)
    monkeypatch.setattr(local, '_log', lambda *a, **k: None)
    first = local.LocalConvergence(SimpleNamespace(), {'mode': 'fresh', 'convergence_config': settings,
        'convergence_identity': identity}, results.parent / 'first.json', results)
    first.attach(recorder)
    first.observed = 1024 if stopped else 700
    first.state = advance(advance({}, [[1]], 512, settings), [[1]], first.observed, settings)
    first.shutdown['complete'] = stopped
    first.persist()
    response = optimize_v8.queue_result_resume({'name': 'native-result_resume', 'path': str(result)}, None)
    filename = response['filename']
    row = optimize_v8._read_json(optimize_v8._queue_file(filename))
    snapshot = optimize_v8._read_json(optimize_v8._snapshot_file(filename))
    saved = optimize_v8._read_json(configs / 'native-result_resume' / 'optimize.json')
    assert snapshot['backtest']['base_dir'] != native['backtest']['base_dir']
    assert row['launch_options']['convergence_config'] == settings
    assert saved['pbgui']['optimize_runtime']['convergence_config'] == settings
    assert snapshot['pbgui']['optimize_runtime']['convergence_config'] == settings

    # Exercise the real launch construction, but create no optimizer process or runtime reads.
    monkeypatch.setattr(optimize_v8, 'PBGDIR', str(results.parent))
    monkeypatch.setattr(optimize_v8, 'acquire_master_runtime_lock', lambda _root: SimpleNamespace(release=lambda: None))
    monkeypatch.setattr(optimize_v8, 'load_ini_section', lambda _section: {})
    monkeypatch.setattr(optimize_v8, 'pb8_runtime_status', lambda: {'ready': True,
        'pb8dir': str(results.parent), 'pb8venv': '/isolated/python', 'cli_file': '/isolated/passivbot'})
    monkeypatch.setattr(optimize_v8, '_runtime_commit', lambda _root: 'isolated')
    phase = 'prelaunch'
    ownership = {'pid': 123, 'create_time': 123.5, 'owned_results': [str(result)]}

    def read_ownership(job):
        """Ownership exists only for the expected job after the runner starts."""
        assert job == filename
        assert phase in ('prelaunch', 'started')
        return copy.deepcopy(ownership) if phase == 'started' else None

    def matches_ownership(job, record):
        """Model only the exact synthetic identity, never an arbitrary live PID."""
        assert job == filename
        assert phase == 'started'
        assert record == ownership
        assert record['pid'] == 123 and record['create_time'] > 0
        return True

    def ready_runner(job, _command, _cwd, _log_path):
        """Publish a complete identity and matching ready PID exactly once."""
        nonlocal phase
        assert job == filename
        assert phase == 'prelaunch', 'Unexpected duplicate runner launch'
        assert read_ownership(job) is None
        phase = 'started'
        optimize_v8._ready_file(filename).parent.mkdir(parents=True, exist_ok=True)
        optimize_v8._ready_file(filename).write_text(str(ownership['pid']))
        return None

    monkeypatch.setattr(optimize_v8, '_launch_optimizer_runner', ready_runner)
    monkeypatch.setattr(optimize_v8, '_read_process_record', read_ownership)
    monkeypatch.setattr(optimize_v8, '_process_matches', matches_ownership)
    assert optimize_v8._read_process_record(filename) is None
    assert optimize_v8._queue_status(row) == ('queued', None)
    launched = optimize_v8.OptimizeV8Worker().launch(filename)
    assert launched == ownership
    assert phase == 'started'
    assert optimize_v8._queue_status(optimize_v8._read_json(optimize_v8._queue_file(filename))) == ('running', ownership['pid'])
    options = optimize_v8._read_json(optimize_v8._launch_options_file(filename))
    assert options['convergence_config'] == settings
    assert options['convergence_identity'] == optimize_v8._convergence_identity(native)
    resumed = local.LocalConvergence(SimpleNamespace(), options, results.parent / 'second.json', results)
    resumed.attach(recorder)
    assert resumed.observed == (0 if stopped else 700)
    assert ('new convergence window' if stopped else 'Compatible convergence history restored') in resumed.state['reason']
    if stopped:
        assert resumed.previous_completion['completion_reason'] == 'convergence'
    else:
        assert resumed.state['scale'] == first.state['scale']
        assert resumed.state['baseline_hv'] == first.state['baseline_hv']
        assert resumed.state['stalled_exact'] == 188
    assert not resumed.observe(recorder)
    assert resumed.observed == (0 if stopped else 700)
    resumed.pool_by_recorder[id(recorder)] = object()
    store.n_iters += 1
    assert not resumed.observe(recorder)
    assert resumed.observed == (1 if stopped else 701)
    if not stopped:
        assert resumed.state['stalled_exact'] == 189


@pytest.mark.parametrize('fault', ['foreign', 'invalid_config', 'corrupt', 'symlink'])
def test_result_resume_rejects_invalid_convergence_settings_before_queueing(optimize_v8_roots, fault):
    """Unreadable/mismatched reviewed settings must not silently become disabled defaults."""
    configs, queue, _logs, results = optimize_v8_roots
    native = _full_pb8_config()
    native.pop('pbgui')
    result = _make_resumable_result(results / 'bad-history', native)
    path = result / optimize_v8.CONVERGENCE_STATE_FILENAME
    state = {'version': 1, 'signature': 'a' * 64, 'result': str(result), 'observed_exact': 0,
        'convergence': {}, 'config': {'convergence_enabled': True}}
    if fault == 'foreign':
        state['result'] = str(results / 'another-result')
    elif fault == 'invalid_config':
        state['config']['convergence_patience'] = 100
    path.write_text('{' if fault == 'corrupt' else json.dumps(state))
    if fault == 'symlink':
        target = results / 'other.json'
        path.rename(target)
        path.symlink_to(target)
    with pytest.raises(HTTPException) as error:
        optimize_v8.queue_result_resume({'name': 'must-not-queue', 'path': str(result)}, None)
    assert error.value.status_code == 422
    assert 'convergence settings' in error.value.detail
    assert not (configs / 'must-not-queue').exists()
    assert list(queue.glob('*.json')) == []


@pytest.mark.parametrize('section,key,value', [
    ('optimize', 'scoring', [{'metric': 'different', 'goal': 'min'}]),
    ('optimize', 'bounds', {}), ('optimize', 'limits', []), ('backtest', 'start_date', '2024-01-01'),
])
def test_convergence_identity_ignores_output_budget_resources_but_checks_evaluation(section, key, value):
    """Rename/resource changes preserve identity; evaluation/search/constraint changes invalidate it."""
    config = _full_pb8_config()
    renamed = copy.deepcopy(config)
    renamed['backtest']['base_dir'] = 'backtests/pbgui/renamed_resume'
    renamed['optimize'].update(n_cpus=1, iters=999999)
    renamed['pbgui']['name'] = 'renamed_resume'
    assert optimize_v8._convergence_identity(config) == optimize_v8._convergence_identity(renamed)
    renamed[section][key] = value
    assert optimize_v8._convergence_identity(config) != optimize_v8._convergence_identity(renamed)


@pytest.mark.parametrize('variant', ['convergence', 'manual', 'foreign', 'forced', 'cleanup', 'prior_error'])
def test_local_convergence_classification_across_queue_paths(optimize_v8_roots, monkeypatch, variant):
    """Queue, reconciliation, launch-failure handling and projection share the same proof."""
    optimize_v8.save_config('classification', _full_pb8_config(), None)
    filename = optimize_v8.add_to_queue({'name': 'classification'}, None)['filename']
    row = optimize_v8._read_json(optimize_v8._queue_file(filename))
    row['started_at'] = 1
    optimize_v8._write_json(optimize_v8._queue_file(filename), row)
    state = {'returncode': 130, 'run_id': 'this-run', 'evaluations': 384,
        'completion_reason': 'convergence',
        'convergence': {'stop_requested': True, 'request_run_id': 'this-run'},
        'shutdown': {'complete': True}}
    if variant == 'manual':
        state.pop('completion_reason')
    elif variant == 'foreign':
        state['convergence']['request_run_id'] = 'old-run'
    elif variant == 'forced':
        state['shutdown']['forced'] = True
    elif variant == 'cleanup':
        state['shutdown']['errors'] = True
    elif variant == 'prior_error':
        state['error'] = 'original failure'
    optimize_v8._write_json(optimize_v8._state_file(filename), state)
    good = variant == 'convergence'
    assert optimize_v8._queue_status(row)[0] == ('complete' if good else 'error')
    optimize_v8._reconcile_queue_artifacts()
    optimize_v8._record_launch_failure(filename, RuntimeError('launch returned early'))
    item = optimize_v8._queue_item(optimize_v8._queue_file(filename))
    assert item['status'] == ('complete' if good else 'error')
    assert item['completion_reason'] == ('convergence' if good else None)
    projected = optimize_v8.get_queue_status(filename, None)
    assert projected['progress']['evaluations'] == 384
    assert projected['progress']['evaluation_source'] == 'runner'
    assert projected['status'] == item['status']
    repaired = optimize_v8._read_json(optimize_v8._queue_file(filename))
    assert bool(repaired.get('error_reason')) is not good
    from backend.loops.pb8_loop_backend import LoopBackend
    repaired.update(loop_id='loop', loop_owner='owner')
    optimize_v8._write_json(optimize_v8._queue_file(filename), repaired)
    polled = LoopBackend(optimize_v8_roots[0], None).poll(
        {'id': 'loop', 'owner': 'owner', 'settings': {}},
        {'kind': 'optimizer', 'backend': {'execution': 'cpu', 'id': filename}})
    assert polled['status'] == item['status']


def test_convergence_sidecars_survive_api_reconciliation_and_forced_stop_is_error(optimize_v8_roots):
    """API restarts preserve current observations and cannot promote forced cleanup to success."""
    _write_queue_job('sidecars', 0)
    sidecar = optimize_v8._state_file('sidecars').with_suffix('.convergence.json')
    optimize_v8._write_json(sidecar, {'convergence': {'phase': 'tracking'}})
    optimize_v8._reconcile_queue_artifacts()
    assert sidecar.is_file()
    forced = optimize_v8._state_file('sidecars').with_suffix('.convergence.forced.json')
    optimize_v8._write_json(forced, {'returncode': 1, 'error': 'Graceful convergence shutdown timed out',
                                    'shutdown': {'forced': True}})
    row = optimize_v8._read_json(optimize_v8._queue_file('sidecars'))
    assert optimize_v8._queue_status(row)[0] == 'error'
    optimize_v8._remove_queue_item('sidecars')
    assert not sidecar.exists() and not forced.exists()


def test_loop_prepare_keeps_ordinary_launch_defaults_separate_from_round_patience(optimize_v8_roots, monkeypatch):
    """The real Loop prepare caller continues creating fresh jobs with local stopping disabled."""
    from backend.loops import pb8_loop_backend as backend_module
    from backend.loops.pb8_loop_store import fresh_optimizer_config
    from backend.ai import ai_loop_search_limits
    backend = backend_module.LoopBackend(optimize_v8_roots[0], None)
    monkeypatch.setattr(backend, 'authorized', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(backend_module, 'validate_change', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(backend_module, 'validate_hsl_policy', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(ai_loop_search_limits, 'exposure_ceiling', lambda *_args: 1)
    monkeypatch.setattr(ai_loop_search_limits, 'validate_exposure_ceiling', lambda *_args: None)
    config = fresh_optimizer_config(_full_pb8_config())
    result = backend.prepare({'id': 'a' * 32, 'owner': 'b' * 32, 'settings': {'execution': 'cpu'}},
        {'kind': 'optimizer', 'config': config, 'overrides': {}, 'name': 'loop-prepare', 'operation': 'f' * 32})
    row = optimize_v8._read_json(optimize_v8._queue_file(result['id']))
    assert row['loop_id'] == 'a' * 32 and row['loop_owner'] == 'b' * 32
    assert not row['launch_options']['convergence_config']['convergence_enabled']
    assert config['pbgui']['optimize_runtime'] == {'mode': 'fresh'}


def _write_list_config(configs, backtests, name, count=0):
    """Create small managed list fixtures without PB8/runtime data access."""
    directory = configs / name
    directory.mkdir()
    payload = {"backtest": {"base_dir": f"backtests/pbgui/{name}", "exchanges": ["binance"]},
               "live": {"strategy_kind": "ema_anchor"}}
    (directory / "optimize.json").write_text(json.dumps(payload), encoding="utf-8")
    (backtests / name).mkdir()
    for index in range(count):
        run = backtests / name / f"run-{index}"
        run.mkdir()
        (run / "analysis.json").write_text("{}", encoding="utf-8")
    return payload


def test_config_list_190_scan_free_and_bounded_warm_caches(optimize_v8_roots, monkeypatch):
    """190 rows load without root/scans and retain summary/count cache hits after a full pass."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    for index in range(190):
        _write_list_config(configs, root, f"config-{index:03d}", count=12)
    calls = {"root": 0, "scan": 0, "read": 0}
    read, scandir = optimize_v8._read_json, os.scandir

    def resolve():
        """Count root resolutions."""
        calls["root"] += 1
        return root

    def scan(path):
        """Count directory scans."""
        if isinstance(path, int) or Path(path).is_relative_to(root):
            calls["scan"] += 1
        return scandir(path)

    def read_config(path):
        """Count JSON reads."""
        calls["read"] += 1
        return read(path)

    monkeypatch.setattr(optimize_v8, "_backtests_root", resolve)
    monkeypatch.setattr(optimize_v8.os, "scandir", scan)
    monkeypatch.setattr(optimize_v8, "_read_json", read_config)
    monkeypatch.setattr(optimize_v8, "_list_results", lambda: pytest.fail("no result scan"))
    for _ in range(2):
        rows = optimize_v8.list_configs(None, include_result_summary=False, include_backtest_counts=False)["configs"]
        assert len(rows) == 190
        assert all(row["backtest_count"] is None and row["backtest_count_status"] == "pending" for row in rows)
    assert calls == {"root": 0, "scan": 0, "read": 190}
    cold = optimize_v8.list_configs(None, include_result_summary=False)["configs"]
    assert all(row["backtest_count"] == 12 for row in cold)
    assert calls == {"root": 1, "scan": 190 * 13, "read": 190}
    warm = optimize_v8.list_configs(None, include_result_summary=False)["configs"]
    assert warm == cold
    assert calls == {"root": 2, "scan": 190 * 13, "read": 190}
    for entry in optimize_v8._backtest_count_cache.values():
        entry["loaded_at"] -= 31
    expired = optimize_v8.list_configs(None, include_result_summary=False)["configs"]
    assert expired == cold
    assert calls == {"root": 3, "scan": 190 * 26, "read": 190}
    assert len(optimize_v8._backtest_count_cache) == 190
    assert len(optimize_v8._config_summary_cache) <= 512


@pytest.mark.parametrize("body,status", [
    ({"names": []}, 422), ({"names": ["a"] * 17}, 422), ({"names": "a"}, 422),
    ({"names": [1]}, 422), ({"names": [".."]}, 400), ({"names": ["a/b"]}, 400),
    ({"names": ["a\\b"]}, 400), ({"names": ["bad\nname"]}, 400),
    ({"names": ["a"], "path": "/tmp"}, 422),
])
def test_config_count_batch_rejects_untrusted_input(optimize_v8_roots, monkeypatch, body, status):
    """Malformed and path-bearing requests fail before runtime or filesystem resolution."""
    monkeypatch.setattr(optimize_v8, "_backtests_root", lambda: pytest.fail("unvalidated request"))
    with pytest.raises(HTTPException) as raised:
        optimize_v8.config_backtest_counts(body, None)
    assert raised.value.status_code == status


def test_config_count_batch_auth_and_statuses(optimize_v8_roots, monkeypatch):
    """The POST route requires auth, allows sixteen names, and returns honest zero/unknown values."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    for index in range(16):
        _write_list_config(configs, root, f"config-{index}", count=index)
    app = FastAPI()
    app.include_router(optimize_v8.router)

    async def request_counts():
        """Exercise auth dependency and JSON HTTP boundary offline."""
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            denied = await client.post("/configs/backtest-counts", json={"names": ["config-0"]})
            assert denied.status_code in (401, 403)
            app.dependency_overrides[optimize_v8.require_auth] = lambda: None
            reply = await client.post("/configs/backtest-counts", json={"names": [f"config-{i}" for i in range(16)]})
            assert reply.status_code == 200
            rows = reply.json()["configs"]
            assert [row["backtest_count"] for row in rows] == list(range(16))
            assert all(row["backtest_count_status"] == "known" for row in rows)
    asyncio.run(request_counts())
    missing = optimize_v8.config_backtest_counts({"names": ["missing"]}, None)["configs"][0]
    assert missing["backtest_count"] is None and missing["backtest_count_status"] == "unknown"


@pytest.mark.parametrize("link_kind", ["config", "config-directory", "backtest", "root", "nested", "analysis"])
def test_config_count_symlinks_never_followed(optimize_v8_roots, link_kind):
    """Symlinked configs/managed paths are unknown; links inside runs cannot inflate counts."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=1)
    outside = configs.parent / "outside"
    outside.mkdir()
    (outside / "analysis.json").write_text("{}")
    if link_kind == "config":
        path = configs / "owned" / "optimize.json"
        target = outside / "optimize.json"
        path.rename(target)
        path.symlink_to(target)
    elif link_kind == "config-directory":
        path = configs / "owned"
        target = outside / "owned"
        path.rename(target)
        path.symlink_to(target, target_is_directory=True)
    elif link_kind == "backtest":
        path = root / "owned"
        target = outside / "owned"
        path.rename(target)
        path.symlink_to(target, target_is_directory=True)
    elif link_kind == "root":
        target = root.with_name("outside-root")
        root.rename(target)
        root.symlink_to(target, target_is_directory=True)
    elif link_kind == "nested":
        (root / "owned" / "linked").symlink_to(outside, target_is_directory=True)
    else:
        (root / "owned" / "analysis.json").symlink_to(outside / "analysis.json")
    row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
    expected = 1 if link_kind in ("nested", "analysis") else None
    assert row["backtest_count"] == expected
    assert row["backtest_count_status"] == ("known" if expected is not None else "unknown")


@pytest.mark.parametrize("budget", ["time", "entries"])
def test_config_count_scan_budget_never_caches_partial_count(optimize_v8_roots, monkeypatch, budget):
    """A bounded scan returns unknown, and a later warm-filesystem retry can complete."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=2)
    with monkeypatch.context() as limited:
        if budget == "time":
            clock = iter([0.0, 0.02, 0.2])
            limited.setattr(optimize_v8.time, "monotonic", lambda: next(clock, 0.2))
        else:
            limited.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_MAX_ENTRIES", 2)
        row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
        assert row["backtest_count"] is None and row["backtest_count_status"] == "unknown"
        assert not optimize_v8._backtest_count_cache
    row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
    assert row["backtest_count"] == 2 and row["backtest_count_status"] == "known"


def test_config_summary_external_edits_actions_and_count_ttl(optimize_v8_roots):
    """Identity validation sees replacement, nested count changes, saves, duplicates and deletion."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    payload = _write_list_config(configs, root, "owned", count=1)

    def rows():
        """Read through the UI fast mode."""
        return optimize_v8.list_configs(None, False, False)["configs"]

    assert rows()[0]["strategy"] == "ema_anchor"
    path = configs / "owned" / "optimize.json"
    original = path.stat()
    payload["live"]["strategy_kind"] = "trailing_martingale"
    path.write_text(json.dumps(payload))
    os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns))
    assert rows()[0]["strategy"] == "trailing_martingale"
    payload["live"]["strategy_kind"] = "ema_anchor"
    replacement = path.with_suffix(".tmp")
    replacement.write_text(json.dumps(payload))
    os.replace(replacement, path)
    assert rows()[0]["strategy"] == "ema_anchor"
    assert optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]["backtest_count"] == 1
    nested = root / "owned" / "run-0" / "new"
    nested.mkdir()
    (nested / "analysis.json").write_text("{}")
    for entry in optimize_v8._backtest_count_cache.values():
        entry["loaded_at"] -= 31
    assert optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]["backtest_count"] == 2
    optimize_v8.save_config("owned", _full_pb8_config(), None)
    assert rows()[0]["strategy"] == "ema_anchor"
    optimize_v8.duplicate_config("owned", {"new_name": "copy"}, None)
    assert {row["name"] for row in rows()} == {"owned", "copy"}
    optimize_v8.delete_config("copy", None)
    assert [row["name"] for row in rows()] == ["owned"]
    # Imported configs are persisted by the same save boundary.
    optimize_v8.save_config("imported", _full_pb8_config(), None)
    assert {row["name"] for row in rows()} == {"owned", "imported"}


def test_config_list_default_and_internal_callers_remain_compatible(optimize_v8_roots, monkeypatch, tmp_path):
    """Default API, Vast, AI capability and Loop options retain names/counts and response shapes."""
    from api import vast, loop_optimizer_v8
    from backend.ai.ai_capabilities import AICapabilityService
    from backend.vast import vast_queue
    from backend.vast import vast_credentials

    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=1)
    monkeypatch.setattr(optimize_v8, "_list_results", lambda: [])
    default = optimize_v8.list_configs(None)
    assert set(default) == {"configs"}
    assert default["configs"][0]["backtest_count"] == 1
    assert vast.configs(None) == default
    service = AICapabilityService(tmp_path / "capabilities")
    ai = service._list_optimizer_configs({"version": "v8"})
    assert ai["configs"][0]["name"] == "owned"
    assert ai["configs"][0]["backtest_count"] == 1
    monkeypatch.setattr(vast_queue, "CloudQueue", lambda: SimpleNamespace(root=tmp_path / "cloud", read=lambda: {}))
    monkeypatch.setattr(vast_credentials, "VastCredentialStore", lambda _root: SimpleNamespace(metadata=lambda: {"configured": False}))
    response = asyncio.run(loop_optimizer_v8.options(config_name="", session=None, list_only=True))
    assert json.loads(response.body)["configs"] == ["owned"]


def test_config_list_runtime_failure_preserves_rows_and_resolves_once(optimize_v8_roots, monkeypatch):
    """Unavailable count runtime cannot remove otherwise usable summaries or retry per row."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    for index in range(3):
        _write_list_config(configs, root, f"config-{index}")
    calls = []

    def unavailable():
        """Simulate a failed runtime inspection in an isolated request."""
        calls.append(True)
        raise OSError("test runtime unavailable")

    monkeypatch.setattr(optimize_v8, "_backtests_root", unavailable)
    monkeypatch.setattr(optimize_v8, "_log", lambda *args, **kwargs: None)
    rows = optimize_v8.list_configs(None, include_result_summary=False)["configs"]
    assert len(rows) == 3 and calls == [True]
    assert all(row["backtest_count_status"] == "unknown" for row in rows)


def test_config_count_resumes_190_slow_scans_without_partial_counts(optimize_v8_roots, monkeypatch):
    """A fixed per-request budget makes progress for all 190 independently."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    for index in range(190):
        _write_list_config(configs, root, f"slow-{index:03d}", count=1)

    class Loop:
        """Record timers without starting a worker or touching the real event loop."""
        def call_soon_threadsafe(self, callback, *args):
            callback(*args)

        def call_later(self, _delay, _callback, *_args):
            return SimpleNamespace(cancel=lambda: None)

    clock = [0.0]

    def monotonic():
        """Make each filesystem step consume part of the fixed scan budget."""
        clock[0] += 0.03
        return clock[0]

    monkeypatch.setattr(optimize_v8, "_backtest_count_scan_loop", Loop())
    monkeypatch.setattr(optimize_v8.time, "monotonic", monotonic)
    names = [f"slow-{index:03d}" for index in range(190)]
    try:
        for name in names:
            row = optimize_v8.config_backtest_counts({"names": [name]}, None)["configs"][0]
            assert row == {"name": name, "backtest_count": None, "backtest_count_status": "pending"}
        assert len(optimize_v8._backtest_count_scans) == 190
        for name in names:
            for _ in range(12):
                row = optimize_v8.config_backtest_counts({"names": [name]}, None)["configs"][0]
                if row["backtest_count_status"] == "known":
                    break
                assert row["backtest_count"] is None and row["backtest_count_status"] == "pending"
            assert row["backtest_count"] == 1 and row["backtest_count_status"] == "known"
        assert not optimize_v8._backtest_count_scans
    finally:
        optimize_v8._shutdown_backtest_scans()


def test_config_count_continuation_invalidates_nested_changes_and_cleans_up(optimize_v8_roots, monkeypatch):
    """Changed descendants never publish a partial count; expiry closes the iterator."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=2)

    class Loop:
        """Provide cancellable timers under deterministic test control."""
        def call_soon_threadsafe(self, callback, *args):
            callback(*args)

        def call_later(self, _delay, _callback, *_args):
            return SimpleNamespace(cancel=lambda: None)

    clock = [0.0]

    def monotonic():
        """Advance enough to force a continuation before completion."""
        clock[0] += 0.03
        return clock[0]

    monkeypatch.setattr(optimize_v8, "_backtest_count_scan_loop", Loop())
    monkeypatch.setattr(optimize_v8.time, "monotonic", monotonic)
    try:
        first = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
        assert first["backtest_count_status"] == "pending"
        scan = next(iter(optimize_v8._backtest_count_scans.values()))
        while len(scan["directories"]) < 2:
            assert optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]["backtest_count_status"] == "pending"
        directory = scan["directories"][1][0]
        (directory / "changed.txt").write_text("test", encoding="utf-8")
        for _ in range(20):
            row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
            if row["backtest_count_status"] != "pending":
                break
        assert row["backtest_count_status"] == "unknown" and row["backtest_count"] is None
        assert not optimize_v8._backtest_count_cache
        row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
        assert row["backtest_count_status"] == "pending"
        key, scan = next(iter(optimize_v8._backtest_count_scans.items()))
        iterator = scan["iterator"]
        clock[0] += optimize_v8._BACKTEST_COUNT_SCAN_IDLE_SECONDS + 1
        optimize_v8._expire_backtest_scan(key, scan)
        assert not optimize_v8._backtest_count_scans
        assert scan["iterator"] is None
        if iterator is not None:
            assert list(iterator) == []
        row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
        assert row["backtest_count_status"] == "pending"
        key, scan = next(iter(optimize_v8._backtest_count_scans.items()))
        clock[0] += optimize_v8._BACKTEST_COUNT_SCAN_MAX_AGE_SECONDS + 1
        optimize_v8._expire_backtest_scan(key, scan)
        expired = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
        assert expired["backtest_count_status"] == "unknown" and expired["backtest_count"] is None
        assert not optimize_v8._backtest_count_scans
    finally:
        optimize_v8._shutdown_backtest_scans()


def test_config_count_identity_changes_cancel_timers_and_shutdown(optimize_v8_roots, monkeypatch):
    """Replacing a config repeatedly cancels every old timer and shutdown closes the last scan."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=2)
    timers = []

    class Timer:
        """Observe cleanup of one scheduled expiry."""
        cancelled = False

        def cancel(self):
            """Record cancellation."""
            self.cancelled = True

    class Loop:
        """Run timer registration synchronously for deterministic lifecycle checks."""
        def call_soon_threadsafe(self, callback, *args):
            callback(*args)

        def call_later(self, _delay, _callback, *_args):
            timer = Timer()
            timers.append(timer)
            return timer

    clock = [0.0]

    def monotonic():
        """Yield after a small amount of simulated scan work."""
        clock[0] += 0.03
        return clock[0]

    monkeypatch.setattr(optimize_v8, "_backtest_count_scan_loop", Loop())
    monkeypatch.setattr(optimize_v8.time, "monotonic", monotonic)
    path = configs / "owned" / "optimize.json"
    try:
        for index in range(30):
            row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
            assert row["backtest_count_status"] == "pending"
            assert len(optimize_v8._backtest_count_scans) == 1
            assert all(timer.cancelled for timer in timers[:-1])
            original = path.stat()
            os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns + index + 1))
        scan = next(iter(optimize_v8._backtest_count_scans.values()))
        optimize_v8._shutdown_backtest_scans()
        assert not optimize_v8._backtest_count_scans
        assert all(timer.cancelled for timer in timers)
        assert scan["iterator"] is None
    finally:
        optimize_v8._shutdown_backtest_scans()


def test_config_count_does_not_open_directory_replaced_by_symlink(optimize_v8_roots, monkeypatch, tmp_path):
    """A symlink introduced after path validation is rejected by descriptor-based opening."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=1)
    original_open = optimize_v8._open_backtest_scan_directory
    outside = tmp_path / "outside-run"
    swapped = []

    def swap_before_open(scan_root, directory):
        """Replace the managed child immediately before its descriptor is opened."""
        if directory.name == "run-0" and not swapped:
            directory.rename(outside)
            directory.symlink_to(outside, target_is_directory=True)
            swapped.append(True)
        return original_open(scan_root, directory)

    monkeypatch.setattr(optimize_v8, "_open_backtest_scan_directory", swap_before_open)
    monkeypatch.setattr(optimize_v8, "_log", lambda *args, **kwargs: None)
    row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
    assert swapped and row["backtest_count_status"] == "unknown"
    assert row["backtest_count"] is None and not optimize_v8._backtest_count_scans


def test_config_count_batch_runtime_error_returns_unknown(optimize_v8_roots, monkeypatch):
    """An unavailable runtime keeps all batch rows and reports unknown counts."""
    monkeypatch.setattr(optimize_v8, "_backtests_root", lambda: (_ for _ in ()).throw(OSError("unavailable")))
    logged = []
    monkeypatch.setattr(optimize_v8, "_log", lambda *args, **kwargs: logged.append((args, kwargs)))
    rows = optimize_v8.config_backtest_counts({"names": ["one", "two"]}, None)["configs"]
    assert [row["backtest_count_status"] for row in rows] == ["unknown", "unknown"]
    assert logged


def test_config_count_shutdown_continues_after_close_failure(optimize_v8_roots, monkeypatch):
    """One scan cleanup failure cannot prevent the remaining scans from closing."""
    closed = []
    logged = []
    scan_a = {"lock": threading.Lock(), "timer": None, "cancelled": False, "name": "a"}
    scan_b = {"lock": threading.Lock(), "timer": None, "cancelled": False, "name": "b"}
    optimize_v8._backtest_count_scans.update(a=scan_a, b=scan_b)

    def close(scan):
        """Fail the first close and record both cleanup attempts."""
        closed.append(scan["name"])
        if scan["name"] == "a":
            raise OSError("isolated close failure")

    monkeypatch.setattr(optimize_v8, "_close_backtest_scan", close)
    monkeypatch.setattr(optimize_v8, "_log", lambda *args, **kwargs: logged.append((args, kwargs)))
    optimize_v8._shutdown_backtest_scans()
    assert closed == ["a", "b"] and logged
    assert not optimize_v8._backtest_count_scans


def test_config_count_real_loop_expires_worker_scan(optimize_v8_roots, monkeypatch):
    """The API event loop closes idle descriptors created by a request thread."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=2)
    monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_SECONDS", 0.0)
    monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_IDLE_SECONDS", 0.02)

    async def check():
        """Exercise timer scheduling from a real worker thread."""
        monkeypatch.setattr(optimize_v8, "_backtest_count_scan_loop", asyncio.get_running_loop())
        try:
            row = await asyncio.to_thread(optimize_v8.config_backtest_counts, {"names": ["owned"]}, None)
            assert row["configs"][0]["backtest_count_status"] == "pending"
            scan = next(iter(optimize_v8._backtest_count_scans.values()))
            assert scan["iterator"] is not None
            await asyncio.sleep(0.1)
            assert not optimize_v8._backtest_count_scans
            assert scan["iterator"] is None and "directory_fd" not in scan
        finally:
            await asyncio.to_thread(optimize_v8._shutdown_backtest_scans)

    asyncio.run(check())


def test_config_count_unavailable_safe_directory_api_is_unknown(optimize_v8_roots, monkeypatch):
    """A platform without secure descriptor APIs never follows an unsafe fallback path."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=1)
    monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SAFE_SCANDIR_AVAILABLE", False)
    logged = []
    monkeypatch.setattr(optimize_v8, "_log", lambda *args, **kwargs: logged.append((args, kwargs)))
    row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
    assert row["backtest_count_status"] == "unknown" and row["backtest_count"] is None
    assert logged and not optimize_v8._backtest_count_scans


def test_config_count_close_failure_releases_scan_lock(optimize_v8_roots, monkeypatch):
    """A failure during iterator cleanup cannot strand its lock."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=1)
    monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_MAX_ENTRIES", 0)
    original_close = optimize_v8._close_backtest_scan
    seen = []

    def fail_once(scan):
        """Close the resource, then simulate an OS cleanup failure once."""
        seen.append(scan)
        original_close(scan)
        if len(seen) == 1:
            raise OSError("isolated close failure")

    monkeypatch.setattr(optimize_v8, "_close_backtest_scan", fail_once)
    monkeypatch.setattr(optimize_v8, "_log", lambda *args, **kwargs: None)
    row = optimize_v8.config_backtest_counts({"names": ["owned"]}, None)["configs"][0]
    assert row["backtest_count_status"] == "unknown" and seen
    assert seen[0]["lock"].acquire(blocking=False)
    seen[0]["lock"].release()
    assert not optimize_v8._backtest_count_scans


def test_config_count_shutdown_waits_for_pre_registration_request(optimize_v8_roots, monkeypatch):
    """Shutdown rejects a request paused before registration and waits for its exit."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=1)
    target = root / "owned"
    original_identity = optimize_v8._file_identity
    entered, release, stopped = threading.Event(), threading.Event(), threading.Event()
    opened = []
    result = []

    def blocked_identity(path):
        """Pause the request before it registers any scan."""
        if path == target and not entered.is_set():
            entered.set()
            assert release.wait(5)
        return original_identity(path)

    monkeypatch.setattr(optimize_v8, "_file_identity", blocked_identity)
    monkeypatch.setattr(optimize_v8, "_open_backtest_scan_directory", lambda *_: opened.append(True))
    config = {"backtest": {"base_dir": "backtests/pbgui/owned"}}
    request = threading.Thread(target=lambda: result.append(optimize_v8._managed_backtest_count_status("owned", config, root)))
    shutdown = threading.Thread(target=lambda: (optimize_v8._shutdown_backtest_scans(), stopped.set()))
    try:
        request.start()
        assert entered.wait(5)
        shutdown.start()
        with optimize_v8._backtest_count_scans_condition:
            assert optimize_v8._backtest_count_scans_condition.wait_for(
                lambda: not optimize_v8._backtest_count_scans_accepting, timeout=5,
            )
        assert not stopped.is_set()
        release.set()
        request.join(5)
        shutdown.join(5)
        assert not request.is_alive() and not shutdown.is_alive() and stopped.is_set()
        assert result == [("unknown", None)] and not opened
        assert not optimize_v8._backtest_count_scans
        assert optimize_v8._managed_backtest_count_status("owned", config, root) == ("unknown", None)
    finally:
        release.set()
        request.join(5)
        if shutdown.ident is not None:
            shutdown.join(5)


def test_config_count_shutdown_waits_for_expired_inflight_scan(optimize_v8_roots, monkeypatch):
    """An expired scan removed from the registry still belongs to its request until cleanup."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=1)
    original_open = optimize_v8._open_backtest_scan_directory
    opened, release, stopped = threading.Event(), threading.Event(), threading.Event()
    result = []

    def blocked_open(scan_root, directory):
        """Pause with a real managed directory descriptor held by the request."""
        descriptor = original_open(scan_root, directory)
        opened.set()
        assert release.wait(5)
        return descriptor

    monkeypatch.setattr(optimize_v8, "_open_backtest_scan_directory", blocked_open)
    config = {"backtest": {"base_dir": "backtests/pbgui/owned"}}
    request = threading.Thread(target=lambda: result.append(optimize_v8._managed_backtest_count_status("owned", config, root)))
    shutdown = threading.Thread(target=lambda: (optimize_v8._shutdown_backtest_scans(), stopped.set()))
    try:
        request.start()
        assert opened.wait(5)
        key, scan = next(iter(optimize_v8._backtest_count_scans.items()))
        scan["touched"] -= optimize_v8._BACKTEST_COUNT_SCAN_IDLE_SECONDS + 1
        optimize_v8._expire_backtest_scan(key, scan)
        assert not optimize_v8._backtest_count_scans
        shutdown.start()
        with optimize_v8._backtest_count_scans_condition:
            assert optimize_v8._backtest_count_scans_condition.wait_for(
                lambda: not optimize_v8._backtest_count_scans_accepting, timeout=5,
            )
        assert not stopped.is_set()
        release.set()
        request.join(5)
        shutdown.join(5)
        assert not request.is_alive() and not shutdown.is_alive() and stopped.is_set()
        assert result == [("unknown", None)] and scan["iterator"] is None
        assert "directory_fd" not in scan and not optimize_v8._backtest_count_scans
    finally:
        release.set()
        request.join(5)
        if shutdown.ident is not None:
            shutdown.join(5)


@pytest.mark.parametrize("age,expected", [(29, "known"), (31, "unknown")])
def test_config_count_verification_age_controls_publication(optimize_v8_roots, monkeypatch, age, expected):
    """A count cannot gain a fresh cache lifetime after a long verification."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=2)

    class Loop:
        """Keep continuation state without creating a background task in this test."""
        def call_soon_threadsafe(self, _callback, *_args):
            pass

    clock = [100.0]
    monkeypatch.setattr(optimize_v8, "_backtest_count_scan_loop", Loop())
    monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_SECONDS", 0.0)
    monkeypatch.setattr(optimize_v8.time, "monotonic", lambda: clock[0])
    config = {"backtest": {"base_dir": "backtests/pbgui/owned"}}
    try:
        started = None
        row = None
        for _ in range(50):
            status, count = optimize_v8._managed_backtest_count_status("owned", config, root)
            scan = optimize_v8._backtest_count_scans.get(str(root / "owned"))
            if started is None and scan and scan["verify_index"] is not None:
                started = scan["verify_started"]
                clock[0] += age
            if status != "pending":
                row = (status, count)
                break
        assert started == 100.0 and row == (expected, 2 if expected == "known" else None)
        if expected == "known":
            assert optimize_v8._backtest_count_cache[str(root / "owned")]["loaded_at"] == started
        else:
            assert not optimize_v8._backtest_count_cache
    finally:
        optimize_v8._shutdown_backtest_scans()


def test_config_count_failed_entry_cannot_be_resumed_by_parallel_request(optimize_v8_roots, monkeypatch):
    """Discard a consumed, failed entry before another request can publish a partial count."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    config = _write_list_config(configs, root, "owned", count=0)
    (root / "owned" / "analysis.json").write_text("{}", encoding="utf-8")
    original_scandir = os.scandir
    failed, logging, release = threading.Event(), threading.Event(), threading.Event()
    results = []

    class FailingIterator:
        """Consume one real entry, then fail its metadata check exactly once."""
        def __init__(self, descriptor):
            self.iterator = original_scandir(descriptor)

        def __iter__(self):
            return self

        def __next__(self):
            entry = next(self.iterator)
            if not failed.is_set():
                failed.set()

                def fail_stat(**_kwargs):
                    """Model a transient filesystem error after next() advanced the cursor."""
                    raise OSError("isolated entry stat failure")

                return SimpleNamespace(name=entry.name, is_symlink=entry.is_symlink,
                                       is_dir=entry.is_dir, is_file=fail_stat)
            return entry

        def close(self):
            """Release the underlying real directory iterator."""
            self.iterator.close()

    def block_error_log(*_args, **_kwargs):
        """Allow the second request to run before the first error handler finishes."""
        logging.set()
        assert release.wait(5)

    monkeypatch.setattr(optimize_v8.os, "scandir", FailingIterator)
    monkeypatch.setattr(optimize_v8, "_log", block_error_log)
    request = threading.Thread(target=lambda: results.append(
        optimize_v8._managed_backtest_count_status("owned", config, root)))
    try:
        request.start()
        assert logging.wait(5)
        # A fresh scan must include the entry consumed by the failed cursor.
        assert optimize_v8._managed_backtest_count_status("owned", config, root) == ("known", 1)
        assert next(iter(optimize_v8._backtest_count_cache.values()))["count"] == 1
    finally:
        release.set()
        request.join(5)
    assert not request.is_alive() and results == [("unknown", None)]
    assert not optimize_v8._backtest_count_scans


def test_config_count_delayed_filesystem_call_resumes_without_partial_value(optimize_v8_roots, monkeypatch):
    """An individually slow filesystem call yields pending, then completes on later requests."""
    import time

    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    _write_list_config(configs, root, "owned", count=2)
    original_identity = optimize_v8._descriptor_identity
    delayed = []

    def slow_first_identity(descriptor):
        """Delay one real descriptor inspection beyond the cooperative step budget."""
        identity = original_identity(descriptor)
        if not delayed:
            delayed.append(True)
            time.sleep(0.02)
        return identity

    monkeypatch.setattr(optimize_v8, "_descriptor_identity", slow_first_identity)
    monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_SECONDS", 0.005)

    async def check():
        """Own the continuation timers on a real event loop and drain them on exit."""
        monkeypatch.setattr(optimize_v8, "_backtest_count_scan_loop", asyncio.get_running_loop())
        try:
            reply = await asyncio.to_thread(optimize_v8.config_backtest_counts, {"names": ["owned"]}, None)
            assert delayed and reply["configs"][0]["backtest_count_status"] == "pending"
            assert reply["configs"][0]["backtest_count"] is None
            assert not optimize_v8._backtest_count_cache
            for _ in range(50):
                reply = await asyncio.to_thread(optimize_v8.config_backtest_counts, {"names": ["owned"]}, None)
                row = reply["configs"][0]
                if row["backtest_count_status"] == "known":
                    break
                assert row["backtest_count_status"] == "pending" and row["backtest_count"] is None
            assert row["backtest_count_status"] == "known" and row["backtest_count"] == 2
            assert not optimize_v8._backtest_count_scans
        finally:
            await asyncio.to_thread(optimize_v8._shutdown_backtest_scans)

    asyncio.run(check())


@pytest.mark.parametrize("caller", ["helper", "default", "vast", "ai", "loop"])
@pytest.mark.parametrize("api_loop", [False, True])
def test_config_count_slow_scan_preserves_synchronous_callers(
    optimize_v8_roots, monkeypatch, tmp_path, caller, api_loop,
):
    """Legacy callers wait for a complete count beyond one asynchronous scan step."""
    from api import vast, loop_optimizer_v8
    from backend.ai.ai_capabilities import AICapabilityService
    from backend.vast import vast_queue
    from backend.vast import vast_credentials

    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    config = _write_list_config(configs, root, "owned", count=2)
    original_identity = optimize_v8._descriptor_identity
    original_count = optimize_v8._managed_backtest_count
    clock, counts, root_calls = [100.0], [], []

    def delayed_identity(descriptor):
        """Model a directory access exceeding 100 ms without a timing assertion."""
        identity = original_identity(descriptor)
        clock[0] += 0.2
        return identity

    def record_count(*args, **kwargs):
        """Observe counts even for callers that only expose configuration names."""
        count = original_count(*args, **kwargs)
        counts.append(count)
        return count

    monkeypatch.setattr(optimize_v8, "_descriptor_identity", delayed_identity)
    monkeypatch.setattr(optimize_v8.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(optimize_v8, "_managed_backtest_count", record_count)
    monkeypatch.setattr(optimize_v8, "_backtests_root", lambda: root_calls.append(True) or root)
    monkeypatch.setattr(optimize_v8, "_list_results", lambda: [])
    if api_loop:
        monkeypatch.setattr(optimize_v8, "_backtest_count_scan_loop", SimpleNamespace(
            call_soon_threadsafe=lambda *_args: None,
        ))
    if caller == "helper":
        assert optimize_v8._managed_backtest_count("owned", config) == 2
    elif caller in ("default", "vast"):
        response = optimize_v8.list_configs(None) if caller == "default" else vast.configs(None)
        assert set(response) == {"configs"}
        assert response["configs"][0]["backtest_count"] == 2
        assert response["configs"][0]["backtest_count_status"] == "known"
    elif caller == "ai":
        service = AICapabilityService(tmp_path / "capabilities")
        response = service._list_optimizer_configs({"version": "v8"})
        assert response["configs"][0]["backtest_count"] == 2
    else:
        monkeypatch.setattr(vast_queue, "CloudQueue", lambda: SimpleNamespace(root=tmp_path / "cloud", read=lambda: {}))
        monkeypatch.setattr(vast_credentials, "VastCredentialStore", lambda _root: SimpleNamespace(metadata=lambda: {"configured": False}))
        response = asyncio.run(loop_optimizer_v8.options(config_name="", session=None, list_only=True))
        assert json.loads(response.body)["configs"] == ["owned"]
    if caller == "loop":
        assert counts == [] and root_calls == []
        assert clock[0] == 100.0, "Names-only Loop options must not scan backtests"
    else:
        assert counts == [2] and len(root_calls) == 1
        assert clock[0] > 100.1
    assert not optimize_v8._backtest_count_scans


@pytest.mark.parametrize("outcome", ["complete", "error", "shutdown"])
def test_config_count_synchronous_waiter_revalidates_after_shared_scan(
    optimize_v8_roots, monkeypatch, outcome,
):
    """A legacy waiter uses a verified count, retries a failed cursor, or exits on shutdown."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    config = _write_list_config(configs, root, "owned", count=2)
    original_identity = optimize_v8._descriptor_identity
    entered, waiting, release = threading.Event(), threading.Event(), threading.Event()
    first_result, second_result, errors = [], [], []
    monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_SECONDS", 30.0)
    monkeypatch.setattr(optimize_v8, "_log", lambda *_args, **_kwargs: None)

    def block_first_identity(descriptor):
        """Pause only the first scan while it owns the descriptor and cursor lock."""
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
            if outcome == "error":
                raise OSError("isolated first-request failure")
        return original_identity(descriptor)

    def request_first():
        """Capture any worker failure instead of hiding it in a thread warning."""
        try:
            first_result.append(optimize_v8._managed_backtest_count_status("owned", config, root))
        except Exception as exc:
            errors.append(exc)

    def request_second():
        """Invoke the synchronous interface against the already registered cursor."""
        try:
            second_result.append(optimize_v8._managed_backtest_count("owned", config, root))
        except Exception as exc:
            errors.append(exc)

    monkeypatch.setattr(optimize_v8, "_descriptor_identity", block_first_identity)
    first = threading.Thread(target=request_first)
    second = threading.Thread(target=request_second)
    shutdown = threading.Thread(target=optimize_v8._shutdown_backtest_scans)
    try:
        first.start()
        assert entered.wait(5)
        scan = next(iter(optimize_v8._backtest_count_scans.values()))
        original_lock = scan["lock"]

        class ObservedLock:
            """Observe the actual bounded wait on the same cursor lock."""
            def acquire(self, blocking=True, timeout=-1):
                if timeout != -1:
                    waiting.set()
                return original_lock.acquire(blocking, timeout)

            def release(self):
                """Release the real shared lock."""
                original_lock.release()

            def __enter__(self):
                self.acquire()
                return self

            def __exit__(self, *_args):
                self.release()

        scan["lock"] = ObservedLock()
        second.start()
        assert waiting.wait(5) and second.is_alive()
        if outcome == "shutdown":
            shutdown.start()
            with optimize_v8._backtest_count_scans_condition:
                assert optimize_v8._backtest_count_scans_condition.wait_for(
                    lambda: not optimize_v8._backtest_count_scans_accepting, timeout=5,
                )
        release.set()
        first.join(5)
        second.join(5)
        if shutdown.ident is not None:
            shutdown.join(5)
        assert not first.is_alive() and not second.is_alive() and not errors
        assert first_result == [("known", 2) if outcome == "complete" else ("unknown", None)]
        assert second_result == [None if outcome == "shutdown" else 2]
        assert not optimize_v8._backtest_count_scans
        assert optimize_v8._backtest_count_active_requests == 0
        if outcome == "shutdown":
            assert not shutdown.is_alive()
    finally:
        release.set()
        first.join(5)
        if second.ident is not None:
            second.join(5)
        if shutdown.ident is not None:
            shutdown.join(5)


@pytest.mark.parametrize("limit", ["entries", "paths", "lifetime"])
def test_config_count_synchronous_completion_keeps_safety_limits(optimize_v8_roots, monkeypatch, limit):
    """Synchronous compatibility cannot bypass bounded traversal or publish a partial count."""
    configs, *_ = optimize_v8_roots
    root = optimize_v8._backtests_root()
    config = _write_list_config(configs, root, "owned", count=2)
    if limit == "entries":
        monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_MAX_ENTRIES", 0)
    elif limit == "paths":
        monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_MAX_PATH_BYTES", 1)
    else:
        clock = [100.0]
        original_identity = optimize_v8._descriptor_identity

        def delayed_identity(descriptor):
            """Exceed the complete-request lifetime during one filesystem operation."""
            identity = original_identity(descriptor)
            clock[0] += 1.0
            return identity

        monkeypatch.setattr(optimize_v8.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(optimize_v8, "_descriptor_identity", delayed_identity)
        monkeypatch.setattr(optimize_v8, "_BACKTEST_COUNT_SCAN_MAX_AGE_SECONDS", 0.3)
    assert optimize_v8._managed_backtest_count("owned", config, root) is None
    assert not optimize_v8._backtest_count_cache and not optimize_v8._backtest_count_scans


@pytest.mark.parametrize("suffix", ["", "T00:00:00", " 00:00:00", "T23:30:00-05:00"])
def test_save_datetime_dates_through_shared_helper(tmp_path, monkeypatch, suffix):
    """Real optimize_v8 staging and validation persist date-only bounds for thirty scenarios."""
    from collections import OrderedDict
    from backend.pb8 import pb8_config
    from backend.pb8 import pb8_config_helper

    configs = tmp_path / "configs"
    monkeypatch.setattr(optimize_v8, "_configs_dir", lambda: configs)
    monkeypatch.setattr(optimize_v8, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(pb8_config, "_runtime_fingerprint", lambda: ("isolated",))
    monkeypatch.setattr(pb8_config, "_config_cache", OrderedDict())
    operations, validated = [], []

    def load_native(path, **_kwargs):
        """Replace only the external native file loader with isolated JSON input."""
        value = json.loads(Path(path).read_text(encoding="utf-8"))
        validated.append(copy.deepcopy(value))
        return value

    modules = {"prepare_config": lambda config, **_kwargs: config,
               "sanitize": lambda value: value,
               "load_prepared_config": load_native,
               "parse_overrides": lambda *_args, **_kwargs: None,
               "apply_optimizer_overrides": lambda _overrides, config, _side: config}
    monkeypatch.setattr(pb8_config_helper, "_load_pb8_modules", lambda _root: modules)

    def call_helper(operation, **payload):
        """Keep the actual dispatcher while replacing the native process transport."""
        operations.append(operation)
        return pb8_config_helper.handle(copy.deepcopy({"operation": operation,
            "pb8_dir": str(tmp_path), **payload}))

    monkeypatch.setattr(pb8_config, "_call_helper", call_helper)
    config = {"backtest": {"start_date": "2019-10-04" + suffix,
        "end_date": "2020-01-01" + suffix, "suite_enabled": True,
        "scenarios": [{"label": f"train_{index}", "start_date": "2019-10-04" + suffix,
                       "end_date": "2019-12-31" + suffix} for index in range(30)]}}
    before = copy.deepcopy(config)
    response = optimize_v8.save_config("calendar_dates", config, session=None)
    saved = json.loads((configs / "calendar_dates" / "optimize.json").read_text(encoding="utf-8"))
    expected = copy.deepcopy(saved)
    expected["backtest"].update(start_date="2019-10-04", end_date="2020-01-01")
    expected["backtest"]["scenarios"] = [{"label": f"train_{index}",
        "start_date": "2019-10-04", "end_date": "2019-12-31"} for index in range(30)]
    assert config == before
    assert response["ok"] is True
    assert response["config"] == saved == expected
    assert validated == [expected]
    assert "prepare" in operations and "validate_overrides" in operations
    assert not list(configs.glob(".calendar_dates.*"))
