"""Tests for Pareto optimize preset generation."""

from __future__ import annotations

import copy
import hashlib
import json
import stat
from pathlib import Path

import msgpack

from api import backtest_v7
from api import pareto_explorer
from backend.optimize.ParetoDataLoader import ParetoDataLoader
from backend.optimize import pareto_preset_generator as generator


def _metric_sets() -> dict[str, list[str]]:
    """Return a compact PB7 metric set for preset generator unit tests."""
    return {
        "currency_metrics": [
            "adg_w",
            "adg_w_per_exposure_long",
            "adg_w_per_exposure_short",
            "drawdown_worst",
            "drawdown_worst_mean_1pct",
            "expected_shortfall_1pct",
            "gain",
            "mdg_w",
            "sharpe_ratio",
        ],
        "shared_metrics": [
            "adg_strategy_eq",
            "equity_choppiness_w",
            "equity_jerkiness_w",
            "exponential_fit_error_w",
            "loss_profit_ratio",
            "mdg_strategy_eq_w",
            "adg_strategy_eq_w",
            "drawdown_worst_strategy_eq",
            "drawdown_worst_mean_1pct_strategy_eq",
            "peak_recovery_days_strategy_eq",
            "position_held_days_max",
            "position_held_days_mean",
            "position_held_hours_max",
            "position_held_hours_mean",
            "positions_held_per_day",
            "sortino_ratio_strategy_eq",
            "total_wallet_exposure_mean",
        ],
    }


def _default_goals(metric_names: list[str]) -> dict[str, str]:
    """Return PB7-style default goals for the compact test metrics."""
    minimum = {
        "drawdown_worst_usd",
        "drawdown_worst_mean_1pct_usd",
        "drawdown_worst_strategy_eq",
        "drawdown_worst_mean_1pct_strategy_eq",
        "expected_shortfall_1pct_usd",
        "loss_profit_ratio",
        "peak_recovery_days_strategy_eq",
        "position_held_days_max",
        "position_held_days_mean",
        "position_held_hours_max",
        "position_held_hours_mean",
        "positions_held_per_day",
        "total_wallet_exposure_mean",
    }
    return {metric: ("min" if metric in minimum else "max") for metric in metric_names}


def _patch_metric_helpers(monkeypatch) -> None:
    """Patch PB7 metric helper calls with compact deterministic fixtures."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)


def _base_context() -> tuple[dict, dict]:
    """Build a minimal selected-config context and source config."""
    full_config = {
        "backtest": {"base_dir": "backtests/pbgui/source"},
        "bot": {},
        "optimize": {
            "bounds": {
                "long_entry_grid_spacing_pct": [0.001, 0.1, 0.001],
                "long_n_positions": [1, 5, 1],
                "long_total_wallet_exposure_limit": [0.0, 10.0, 0.1],
            },
            "scoring": ["adg_w_usd", "loss_profit_ratio", "sharpe_ratio_usd"],
            "limits": [],
        },
    }
    context = {
        "config_index": 42,
        "bounds": copy.deepcopy(full_config["optimize"]["bounds"]),
        "bot_params": {
            "long_entry_grid_spacing_pct": 0.02,
            "long_n_positions": 3,
            "long_total_wallet_exposure_limit": 4.0,
        },
        "suite_metrics": {
            "drawdown_worst_usd": 0.20,
            "drawdown_worst_mean_1pct_usd": 0.15,
            "drawdown_worst_strategy_eq": 0.22,
            "drawdown_worst_mean_1pct_strategy_eq": 0.16,
            "peak_recovery_days_strategy_eq": 35.0,
            "adg_strategy_eq_w": 0.0018,
            "mdg_strategy_eq_w": 0.0011,
            "adg_w_per_exposure_long_usd": 0.0014,
            "adg_w_per_exposure_short_usd": 0.0010,
            "total_wallet_exposure_mean": 0.82,
            "expected_shortfall_1pct_usd": 0.18,
            "sortino_ratio_strategy_eq": 1.35,
            "sharpe_ratio_usd": 1.2,
        },
        "optimize_settings": {},
    }
    return context, full_config


def test_pb8_disabled_side_bounds_remain_unchanged() -> None:
    """PB8 dotted side parameters must not be adjusted when that side is disabled."""
    bounds = {
        "short.risk.n_positions": [0, 10, 1],
        "short.strategy.ema.entry_spacing": [0.0, 1.0, 0.01],
    }
    result = generator._build_new_bounds(
        bounds=bounds,
        bot_params={
            "short.risk.n_positions": 0,
            "short.risk.total_wallet_exposure_limit": 0.0,
            "short.strategy.ema.entry_spacing": 0.5,
        },
        direction="Balanced (keep run scoring)",
        risk_adjust=25,
        window_pct=20.0,
        near_map={},
        expand_near_bounds=False,
        near_bounds_expand_pct=0.0,
    )

    assert result == bounds


def test_backtest_result_optimize_preset_uses_shared_generator(tmp_path, monkeypatch):
    """Backtest-result preset previews should use the same preset generator as Pareto Explorer."""
    _patch_metric_helpers(monkeypatch)
    result_dir = tmp_path / "cfg" / "binance" / "2026-01-02"
    result_dir.mkdir(parents=True)
    (result_dir / "config.json").write_text("{}", encoding="utf-8")
    (result_dir / "analysis.json").write_text("{}", encoding="utf-8")
    config = {
        "backtest": {"base_dir": "backtests/pbgui/source_cfg"},
        "bot": {
            "long": {
                "entry_grid_spacing_pct": 0.011,
                "n_positions": 3,
                "total_wallet_exposure_limit": 4.0,
            },
            "short": {"n_positions": 0, "total_wallet_exposure_limit": 0.0},
        },
        "optimize": {
            "bounds": {
                "long_entry_grid_spacing_pct": [0.01, 0.10, 0.001],
                "long_n_positions": [1, 5, 1],
                "long_total_wallet_exposure_limit": [0.0, 10.0, 0.1],
            },
            "scoring": ["adg_w_usd", "loss_profit_ratio", "sharpe_ratio_usd"],
            "limits": [],
        },
    }
    analysis = {"drawdown_worst_usd": 0.20, "adg_w_usd": 0.01, "loss_profit_ratio": 0.3, "sharpe_ratio_usd": 1.4}
    monkeypatch.setattr(backtest_v7, "_resolve_result_dir", lambda path: result_dir)
    monkeypatch.setattr(backtest_v7, "load_pb7_config", lambda *args, **kwargs: copy.deepcopy(config))
    monkeypatch.setattr(backtest_v7, "load_json_file", lambda path: copy.deepcopy(analysis))

    payload = backtest_v7.build_result_optimize_preset({
        "result_path": str(result_dir),
        "include_config": False,
        "preset": {
            "preset_name": "from result",
            "only_adjust_near_bounds": True,
            "bounds_window_pct": 10,
            "direction": "Balanced (keep run scoring)",
            "risk_adjust": 0,
        },
    }, session=None)

    changed = {row["param"] for row in payload["bounds_preview_rows"]}
    assert payload["ok"] is True
    assert payload["preset_name"] == "from_result"
    assert "preset_config" not in payload
    assert changed == {"long_entry_grid_spacing_pct"}


def _loader_config(score: float, objectives: dict[str, float], scoring: list | None = None) -> dict:
    """Build a minimal PB7 all_results entry for loader regression tests."""

    stats = {"score": {"mean": score}}
    stats.update({metric: {"mean": value} for metric, value in objectives.items()})

    return {
        "bot": {
            "long": {"entry_initial_qty_pct": score / 1000.0},
            "short": {"entry_initial_qty_pct": score / 2000.0},
        },
        "metrics": {
            "constraint_violation": 0.0,
            "objectives": dict(objectives),
            "stats": stats,
        },
        "optimize": {"scoring": scoring or ["score"], "bounds": {}},
    }


def _write_loader_result(tmp_path: Path, configs: list[dict], saved_pareto: dict | None = None) -> Path:
    """Write a minimal optimize result with all_results.bin and optional pareto JSON."""

    result_dir = tmp_path / "result_001"
    result_dir.mkdir()
    with (result_dir / "all_results.bin").open("wb") as f:
        for config in configs:
            f.write(msgpack.packb(config, use_bin_type=True))

    if saved_pareto is not None:
        pareto_dir = result_dir / "pareto"
        pareto_dir.mkdir()
        digest = hashlib.sha256(json.dumps(saved_pareto, sort_keys=True).encode("utf-8")).hexdigest()
        (pareto_dir / f"{digest}.json").write_text(json.dumps(saved_pareto), encoding="utf-8")

    return result_dir


def test_loader_reconstructs_pb8_compressed_results_and_snapshot_boundary(tmp_path: Path, monkeypatch) -> None:
    """PB8 incremental rows must replay sequentially and reset at each 100-entry snapshot."""
    result_dir = tmp_path / "result_pb8"
    result_dir.mkdir()
    first = {
        "config_version": "v8.0.0",
        "bot": {"long": {"strategy": {"ema_anchor": {"entry": {"ema_dist": -0.1}}}, "risk": {"n_positions": 1}}},
        "backtest": {"suite_enabled": True, "scenarios": [{"name": "base"}]},
        "optimize": {
            "compress_results_file": True,
            "scoring": [{"metric": "adg", "goal": "max"}],
            "bounds": {"long": {"strategy": {"ema_anchor": {"entry": {"ema_dist": [-0.2, 0.0]}}}}},
        },
        "metrics": {"constraint_violation": 0.0, "objectives": {"adg": 0.0}},
        "suite_metrics": {
            "scenario_labels": ["base"],
            "metrics": {"adg": {"aggregated": 0.0, "stats": {"mean": 0.0, "std": 0.0}, "scenarios": {"base": 0.0}}},
        },
        "candidate": 0,
    }
    records = [first]
    for index in range(1, 100):
        records.append({
            "bot": {"long": {"risk": {"n_positions": index}}},
            "metrics": {"objectives": {"adg": index / 100.0}},
            "suite_metrics": {"metrics": {"adg": {"aggregated": index / 100.0}}},
            "candidate": index,
        })
    final_snapshot = copy.deepcopy(first)
    final_snapshot["bot"]["long"]["risk"]["n_positions"] = 100
    final_snapshot["metrics"]["objectives"]["adg"] = 1.0
    final_snapshot["suite_metrics"]["metrics"]["adg"]["aggregated"] = 1.0
    final_snapshot["candidate"] = 100
    records.append(final_snapshot)
    for index in range(101, 151):
        records.append({
            "bot": {"long": {"risk": {"n_positions": index}}},
            "metrics": {"objectives": {"adg": index / 100.0}},
            "suite_metrics": {"metrics": {"adg": {"aggregated": index / 100.0}}},
            "candidate": index,
        })
    with (result_dir / "all_results.bin").open("wb") as output:
        for record in records:
            output.write(msgpack.packb(record, use_bin_type=True))

    loader = ParetoDataLoader(str(result_dir))

    assert loader.load(load_strategy=["performance"], max_configs=2)
    assert loader.optimize_version == "v8"
    assert loader._diff_compressed_results is True
    assert [config.config_index for config in loader.configs] == [150, 149]
    assert loader.optimize_bounds == {"long.strategy.ema_anchor.entry.ema_dist": (-0.2, 0.0)}
    assert loader.backtest_scenarios == [{"name": "base"}]
    selected = loader.get_config_by_index(150)
    loader.ensure_bot_params(selected)
    assert selected.bot_params["long.risk.n_positions"] == 150
    assert selected.bot_params["long.strategy.ema_anchor.entry.ema_dist"] == -0.1
    assert loader.get_full_config(150)["candidate"] == 150
    assert loader.load_stats["selection_cache"] == "built"
    cache_meta_path = result_dir / "all_results.bin.scan_cache.meta.json"
    assert cache_meta_path.exists()
    assert (result_dir / "all_results.bin.scan_cache.npz").exists()
    assert json.loads(cache_meta_path.read_text(encoding="utf-8"))["diff_compressed"] is True

    def fail_full_scan(*_args, **_kwargs):
        raise AssertionError("valid PB8 checkpoint cache must avoid a second full scan")

    monkeypatch.setattr(ParetoDataLoader, "_iter_binary_file", fail_full_scan)
    cached_loader = ParetoDataLoader(str(result_dir))

    assert cached_loader.load(load_strategy=["performance"], max_configs=2)
    assert cached_loader.load_stats["scan_cache"] == "hit"
    assert cached_loader.load_stats["selection_cache"] == "hit"
    assert cached_loader.load_stats["checkpoint_blocks"] == 0
    assert [config.config_index for config in cached_loader.configs] == [150, 149]
    assert cached_loader.get_full_config(149)["candidate"] == 149

    coverage_loader = ParetoDataLoader(str(result_dir))
    assert coverage_loader.load(load_strategy=["coverage"], max_configs=3)
    assert coverage_loader.load_stats["scan_cache"] == "hit"
    assert coverage_loader.load_stats["selection_cache"] == "built"
    assert coverage_loader.load_stats["checkpoint_blocks"] == 2
    assert [config.config_index for config in coverage_loader.configs] == [0, 75, 150]

    def fail_checkpoint_reconstruction(*_args, **_kwargs):
        raise AssertionError("selection cache hit must avoid checkpoint reconstruction")

    monkeypatch.setattr(ParetoDataLoader, "_load_diff_selected_from_checkpoints", fail_checkpoint_reconstruction)
    cached_coverage_loader = ParetoDataLoader(str(result_dir))
    assert cached_coverage_loader.load(load_strategy=["coverage"], max_configs=3)
    assert cached_coverage_loader.load_stats["selection_cache"] == "hit"
    assert cached_coverage_loader.load_stats["checkpoint_blocks"] == 0
    assert [config.config_index for config in cached_coverage_loader.configs] == [0, 75, 150]


def test_selection_cache_is_private_and_invalidates_on_source_change(tmp_path: Path) -> None:
    """Persisted selected configs must be owner-only and tied to one source identity."""
    result_dir = tmp_path / "result"
    result_dir.mkdir()
    source = result_dir / "all_results.bin"
    source.write_bytes(b"initial")
    loader = ParetoDataLoader(str(result_dir))
    selected_order = [7]
    raw_configs = {7: {"candidate": 7}}

    assert loader._write_selection_cache(["performance"], 1, selected_order, raw_configs)
    cache_path = loader._selection_cache_path(["performance"], 1)
    assert stat.S_IMODE(cache_path.stat().st_mode) == 0o600
    assert Path(f"{source}.selection_cache.lock").is_file()
    assert not Path(f"{cache_path}.lock").exists()
    assert loader._load_selection_cache(["performance"], 1, selected_order) == raw_configs

    source.write_bytes(b"changed-source")

    assert loader._load_selection_cache(["performance"], 1, selected_order) is None


def test_full_load_rejects_source_changes_during_selected_reconstruction(tmp_path: Path, monkeypatch) -> None:
    """A growing result must not expose metrics and configs from different snapshots."""
    configs = [_loader_config(float(index), {"score": float(index)}) for index in range(4)]
    result_dir = _write_loader_result(tmp_path, configs)
    loader = ParetoDataLoader(str(result_dir))
    original_decode = loader._decode_msgpack_object
    source_changed = False

    def decode_and_grow_source(payload: bytes):
        nonlocal source_changed
        if not source_changed:
            source_changed = True
            with (result_dir / "all_results.bin").open("ab") as output:
                output.write(msgpack.packb(_loader_config(5.0, {"score": 5.0}), use_bin_type=True))
        return original_decode(payload)

    monkeypatch.setattr(loader, "_decode_msgpack_object", decode_and_grow_source)

    assert loader.load(load_strategy=["performance"], max_configs=2) is False
    assert "changed during the full scan" in str(loader.last_error)
    assert not (result_dir / "all_results.bin.scan_cache.meta.json").exists()


def test_pb7_flat_bound_normalization_remains_unchanged() -> None:
    """Adding nested PB8 bounds must not rename or reshape flat PB7 bounds."""
    bounds = {
        "long_entry_grid_spacing_pct": [0.001, 0.1, 0.001],
        "short_n_positions": {"lower": 1, "upper": 5},
    }

    assert ParetoDataLoader._normalize_optimize_bounds(bounds) == {
        "long_entry_grid_spacing_pct": (0.001, 0.1),
        "short_n_positions": (1.0, 5.0),
    }


def test_pb8_preset_restores_nested_bounds_and_uses_runtime_goals(monkeypatch) -> None:
    """PB8 refinement must preserve nested bounds and seed from the selected config."""
    _patch_metric_helpers(monkeypatch)
    full_config = {
        "config_version": "v8.0.0",
        "bot": {"long": {"strategy": {"ema_anchor": {"entry": {"ema_dist": -0.1}}}}},
        "optimize": {
            "bounds": {"long": {"strategy": {"ema_anchor": {"entry": {"ema_dist": [-0.2, 0.0]}}}}},
            "scoring": [{"metric": "custom_risk", "goal": "max"}],
            "limits": [],
        },
        "pbgui": {
            "execution": "vast",
            "optimize_runtime": {"mode": "checkpoint_resume", "checkpoint_path": "/tmp/stale",
                                 "convergence_config": {"convergence_enabled": True}},
            "additional_parameters": {"keep": True},
        },
    }
    context = {
        "config_index": 5,
        "optimize_version": "v8",
        "scoring_goals": {"drawdown_worst_strategy_eq": "min"},
        "bounds": {},
        "bot_params": {"long.strategy.ema_anchor.entry.ema_dist": -0.1},
        "suite_metrics": {"custom_risk": 0.2, "drawdown_worst_strategy_eq": 0.3},
        "optimize_settings": {},
    }

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={"direction": "Safer (lower drawdowns)", "bounds_window_pct": 10, "risk_adjust": 0},
    )

    preset = payload["preset_config"]
    assert preset["optimize"]["scoring"][0] == {"metric": "drawdown_worst_strategy_eq", "goal": "min"}
    assert preset["optimize"]["bounds"]["long"]["strategy"]["ema_anchor"]["entry"]["ema_dist"] == [-0.11, -0.09]
    assert preset["pbgui"]["optimize_runtime"] == {
        "mode": "pareto_seed",
        "source": "__self__",
        "fine_tune_params": [],
        "polish_percentage": None,
        "polish_bounds_mode": "clamp",
        "convergence_config": {"convergence_enabled": True},
    }
    assert preset["pbgui"]["execution"] == "vast"
    assert preset["pbgui"]["additional_parameters"] == {"keep": True}


def test_pb7_refinement_does_not_add_pb8_self_seed_metadata(monkeypatch) -> None:
    """The PB8 launch metadata fix must not change PB7 preset behavior."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={"direction": "Balanced (keep run scoring)", "bounds_window_pct": 20},
    )

    assert context.get("optimize_version", "v7") == "v7"
    assert "optimize_runtime" not in payload["preset_config"].get("pbgui", {})


def test_build_optimize_preset_uses_direction_and_existing_bounds(monkeypatch) -> None:
    """Safer presets should adjust scoring, limits, and bounds."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "bounds_window_pct": 5,
            "direction": "Safer (lower drawdowns)",
            "risk_adjust": -25,
            "show_near_bounds": False,
        },
    )

    preset = payload["preset_config"]
    assert payload["window_pct"] == 5
    assert preset["optimize"]["scoring"][:2] == [
        {"metric": "drawdown_worst_strategy_eq", "goal": "min"},
        {"metric": "drawdown_worst_mean_1pct_strategy_eq", "goal": "min"},
    ]
    assert any(item.get("metric") == "drawdown_worst_usd" for item in preset["optimize"]["limits"])
    assert preset["optimize"]["bounds"]["long_entry_grid_spacing_pct"] != full_config["optimize"]["bounds"]["long_entry_grid_spacing_pct"]
    assert payload["bounds_preview_rows"]


def test_generated_bound_float_cleanup_removes_precision_tails() -> None:
    """Generated bounds should not expose binary float precision tails."""

    assert generator._clean_generated_float(0.8691264999999999) == 0.8691265
    assert generator._clean_generated_float(1.2937049999999999) == 1.293705
    assert generator._clean_generated_float(10.455300000000003) == 10.4553
    assert generator._clean_generated_float(0.012106800000000001, 0.0001) == 0.0121


def test_near_bound_expansion_cleans_generated_bounds() -> None:
    """Near-bound expansion should return clean JSON-ready bounds."""

    bounds = {
        "long_close_grid_markup_range": [0.8691264999999999, 0.9806135],
        "long_close_trailing_grid_ratio": [0.012106800000000001, 0.0133812, 0.0001],
    }
    result = generator._build_new_bounds(
        bounds=bounds,
        bot_params={},
        direction="Balanced (keep run scoring)",
        risk_adjust=0,
        window_pct=0,
        near_map={
            "long_close_grid_markup_range": {"edge": "upper"},
            "long_close_trailing_grid_ratio": {"edge": "upper"},
        },
        expand_near_bounds=True,
        near_bounds_expand_pct=25,
    )

    assert result["long_close_grid_markup_range"][0] == 0.8691265
    assert result["long_close_trailing_grid_ratio"][0] == 0.0121
    assert "999999" not in json.dumps(result)
    assert "000000" not in json.dumps(result)


def test_full_load_does_not_pin_saved_pareto_configs(tmp_path: Path) -> None:
    """Full mode should keep the load-strategy winners, not force saved paretos in."""

    saved_pareto = _loader_config(1.0, {"x": 10.0, "y": 10.0})
    best = _loader_config(100.0, {"x": 1.0, "y": 5.0})
    second_best = _loader_config(90.0, {"x": 5.0, "y": 1.0})
    result_dir = _write_loader_result(tmp_path, [saved_pareto, best, second_best], saved_pareto=saved_pareto)

    loader = ParetoDataLoader(str(result_dir))

    assert loader.load(load_strategy=["performance"], max_configs=2)
    assert [config.config_index for config in loader.configs] == [1, 2]
    assert [config.is_pareto for config in loader.configs] == [True, True]
    assert loader.load_stats["selected_configs"] == 2
    assert loader.load_stats["pareto_configs"] == 2


def test_coverage_load_strategy_samples_the_full_optimize_timeline(tmp_path: Path) -> None:
    """Coverage selection must retain evenly spaced configs instead of another top-metric list."""
    configs = [
        _loader_config(float(index), {"x": float(index), "y": float(9 - index)})
        for index in range(10)
    ]
    result_dir = _write_loader_result(tmp_path, configs)
    loader = ParetoDataLoader(str(result_dir))

    assert loader.load(load_strategy=["coverage"], max_configs=4)
    assert [config.config_index for config in loader.configs] == [0, 3, 6, 9]
    assert loader.load_stats["selected_configs"] == 4
    assert loader.load_stats["total_parsed"] == 10


def test_full_load_recomputes_front_when_saved_pareto_hash_matches(tmp_path: Path) -> None:
    """A saved pareto hash must not short-circuit full-mode Pareto recomputation."""

    saved_pareto = _loader_config(80.0, {"x": 10.0, "y": 10.0})
    best = _loader_config(100.0, {"x": 1.0, "y": 5.0})
    second_best = _loader_config(90.0, {"x": 5.0, "y": 1.0})
    result_dir = _write_loader_result(tmp_path, [saved_pareto, best, second_best], saved_pareto=saved_pareto)

    loader = ParetoDataLoader(str(result_dir))

    assert loader.load(load_strategy=["performance"], max_configs=3)
    flags_by_index = {config.config_index: config.is_pareto for config in loader.configs}
    assert [config.config_index for config in loader.configs] == [1, 2, 0]
    assert flags_by_index == {0: False, 1: True, 2: True}
    assert loader.load_stats["pareto_configs"] == 2


def test_full_load_honors_max_scoring_goals_for_pareto_front(tmp_path: Path) -> None:
    """PB7 `goal: max` objectives should produce the upper Pareto frontier."""

    scoring = [{"metric": "x", "goal": "max"}, {"metric": "y", "goal": "max"}]
    weak = _loader_config(1.0, {"x": 1.0, "y": 1.0}, scoring=scoring)
    balanced = _loader_config(5.0, {"x": 5.0, "y": 5.0}, scoring=scoring)
    tradeoff = _loader_config(4.0, {"x": 4.0, "y": 6.0}, scoring=scoring)
    result_dir = _write_loader_result(tmp_path, [weak, balanced, tradeoff])

    loader = ParetoDataLoader(str(result_dir))

    assert loader.load(load_strategy=["performance"], max_configs=3)
    flags_by_index = {config.config_index: config.is_pareto for config in loader.configs}
    assert flags_by_index == {0: False, 1: True, 2: True}
    assert loader.load_stats["pareto_configs"] == 2


def test_drawdown_load_strategy_prefers_lowest_positive_drawdown(tmp_path: Path) -> None:
    """Drawdown strategy should rank smaller positive drawdown values first."""

    scoring = [{"metric": "adg_w_usd", "goal": "max"}]
    high_profit_high_dd = _loader_config(100.0, {"adg_w_usd": 0.003, "drawdown_worst_usd": 0.30}, scoring=scoring)
    low_dd = _loader_config(90.0, {"adg_w_usd": 0.001, "drawdown_worst_usd": 0.10}, scoring=scoring)
    mid_dd = _loader_config(80.0, {"adg_w_usd": 0.002, "drawdown_worst_usd": 0.20}, scoring=scoring)
    result_dir = _write_loader_result(tmp_path, [high_profit_high_dd, low_dd, mid_dd])

    for _ in range(2):
        loader = ParetoDataLoader(str(result_dir))

        assert loader.load(load_strategy=["drawdown"], max_configs=2)
        assert [config.config_index for config in loader.configs] == [1, 2]


def test_performance_load_strategy_honors_min_primary_goal(tmp_path: Path) -> None:
    """Performance strategy should prefer lower values when PB7 primary scoring goal is min."""

    scoring = [{"metric": "risk_score", "goal": "min"}]
    high_risk = _loader_config(100.0, {"risk_score": 0.30}, scoring=scoring)
    low_risk = _loader_config(90.0, {"risk_score": 0.10}, scoring=scoring)
    mid_risk = _loader_config(80.0, {"risk_score": 0.20}, scoring=scoring)
    result_dir = _write_loader_result(tmp_path, [high_risk, low_risk, mid_risk])

    for _ in range(2):
        loader = ParetoDataLoader(str(result_dir))

        assert loader.load(load_strategy=["performance"], max_configs=2)
        assert [config.config_index for config in loader.configs] == [1, 2]


def test_full_config_uses_selected_all_results_metrics(tmp_path: Path) -> None:
    """All-results full config should not keep metrics/objectives from the pareto template."""

    saved_pareto = _loader_config(10.0, {"score": 10.0, "x": 9.0})
    selected = _loader_config(100.0, {"score": 100.0, "x": 1.0})
    selected["bot"]["long"]["entry_initial_qty_pct"] = 0.123
    result_dir = _write_loader_result(tmp_path, [saved_pareto, selected], saved_pareto=saved_pareto)
    loader = ParetoDataLoader(str(result_dir))

    assert loader.load(load_strategy=["performance"], max_configs=2)
    full_config = loader.get_full_config(1)

    assert full_config["metrics"]["objectives"]["x"] == 1.0
    assert full_config["metrics"]["stats"]["x"]["mean"] == 1.0
    assert full_config["bot"]["long"]["entry_initial_qty_pct"] == 0.123


def test_loader_summary_best_metric_honors_min_goal() -> None:
    """Command-center summaries should show the best min-goal value, not max."""

    class FakeConfig:
        """Minimal pareto config with one metric."""

        is_pareto = True

        def __init__(self, value: float) -> None:
            self.suite_metrics = {"risk_score": value}

    class FakeLoader:
        """Minimal loader with min-goal scoring."""

        scoring_metrics = ["risk_score"]
        scoring_goals = {"risk_score": "min"}

        def __init__(self) -> None:
            self.configs = [FakeConfig(0.30), FakeConfig(0.10), FakeConfig(0.20)]
            self.scenario_labels = []

        def compute_overall_robustness(self, _config: FakeConfig) -> float:
            return 1.0

    summary = pareto_explorer._loader_summary(FakeLoader())

    assert summary["best_metric_value"] == 0.1


def test_single_scenario_insight_does_not_claim_robustness_consistency() -> None:
    """A saturated one-scenario score must not be presented as proven robustness."""

    class FakeConfig:
        """Minimal config used by the insight builder."""

    class FakeLoader:
        """Minimal one-scenario loader with saturated robustness."""

        scenario_labels = ["base"]

        def get_parameters_at_bounds(self, tolerance: float) -> dict:
            return {"at_lower": {}, "at_upper": {}}

        def get_pareto_configs(self) -> list:
            return [FakeConfig()]

        def compute_overall_robustness(self, _config: FakeConfig) -> float:
            return 1.0

        def compute_trading_style(self, _config: FakeConfig) -> str:
            return "Balanced"

    insights = pareto_explorer._build_insights(FakeLoader())
    texts = [str(item.get("text") or "") for item in insights]

    assert any("no multi-scenario spread" in text for text in texts)
    assert not any("Excellent" in text for text in texts)


def test_champions_rank_min_goal_primary_metric() -> None:
    """Champion ranking should normalize min-goal primary metrics in the right direction."""

    class FakeConfig:
        """Minimal pareto config with risk score."""

        is_pareto = True

        def __init__(self, config_index: int, value: float) -> None:
            self.config_index = config_index
            self.suite_metrics = {"risk_score": value}

    class FakeLoader:
        """Minimal loader exposing champion dependencies."""

        scoring_metrics = ["risk_score"]
        scoring_goals = {"risk_score": "min"}

        def __init__(self) -> None:
            self.configs = [FakeConfig(1, 0.30), FakeConfig(2, 0.10)]

        def get_pareto_configs(self) -> list[FakeConfig]:
            return list(self.configs)

        def compute_overall_robustness(self, _config: FakeConfig) -> float:
            return 1.0

        def compute_risk_profile_score(self, _config: FakeConfig) -> dict:
            return {"overall": 10.0}

        def compute_trading_style(self, _config: FakeConfig) -> str:
            return "Balanced"

    champions = pareto_explorer._build_champions(FakeLoader(), limit=2)

    assert [item["config_index"] for item in champions] == [2, 1]


def test_best_match_uses_chart_metrics_not_primary_scoring() -> None:
    """Profit vs Risk best match should rank ADG/drawdown, not the first PB7 scoring metric."""

    class FakeConfig:
        """Minimal config object with metrics and pareto flag."""

        is_pareto = True

        def __init__(self, config_index: int, suite_metrics: dict) -> None:
            self.config_index = config_index
            self.suite_metrics = suite_metrics

    class FakeLoader:
        """Minimal loader exposing pareto configs and robustness."""

        scoring_metrics = ["sharpe_ratio_usd", "adg_pnl"]

        def __init__(self) -> None:
            self.configs = [
                FakeConfig(1, {"sharpe_ratio_usd": 1.0, "adg_w_usd": 0.001, "drawdown_worst_usd": 0.10}),
                FakeConfig(2, {"sharpe_ratio_usd": 0.5, "adg_w_usd": 0.003, "drawdown_worst_usd": 0.15}),
            ]

        def get_pareto_configs(self) -> list[FakeConfig]:
            return list(self.configs)

        def compute_overall_robustness(self, config: FakeConfig) -> float:
            return 1.0

    best_match, score, primary_metric = pareto_explorer._compute_best_match(
        FakeLoader(),
        perf_weight=80,
        risk_weight=60,
        robust_weight=0,
        performance_metric="adg_w_usd",
        risk_metric="drawdown_worst_usd",
    )

    assert best_match.config_index == 2
    assert score == 0.571429
    assert primary_metric == "adg_w_usd"


def test_best_match_can_prioritize_low_drawdown() -> None:
    """Risk aversion should be able to choose the lower-drawdown tradeoff."""

    class FakeConfig:
        """Minimal config object with metrics and pareto flag."""

        is_pareto = True

        def __init__(self, config_index: int, suite_metrics: dict) -> None:
            self.config_index = config_index
            self.suite_metrics = suite_metrics

    class FakeLoader:
        """Minimal loader exposing pareto configs and robustness."""

        scoring_metrics = ["sharpe_ratio_usd", "adg_pnl"]

        def __init__(self) -> None:
            self.configs = [
                FakeConfig(1, {"sharpe_ratio_usd": 1.0, "adg_w_usd": 0.001, "drawdown_worst_usd": 0.10}),
                FakeConfig(2, {"sharpe_ratio_usd": 0.5, "adg_w_usd": 0.003, "drawdown_worst_usd": 0.15}),
            ]

        def get_pareto_configs(self) -> list[FakeConfig]:
            return list(self.configs)

        def compute_overall_robustness(self, config: FakeConfig) -> float:
            return 1.0

    best_match, score, _ = pareto_explorer._compute_best_match(
        FakeLoader(),
        perf_weight=20,
        risk_weight=100,
        robust_weight=0,
        performance_metric="adg_w_usd",
        risk_metric="drawdown_worst_usd",
    )

    assert best_match.config_index == 1
    assert score == 0.833333


def test_config_detail_score_uses_visible_score_context() -> None:
    """Selected config detail score should be normalized against visible configs when provided."""

    class FakeConfig:
        """Minimal config object for detail serialization."""

        is_pareto = True
        config_hash = "hash"
        objectives = {}
        constraint_violation = 0.0
        scenario_metrics = {}
        optimize_settings = {}
        scenario_details = []
        metric_stats = {}
        details_loaded = True
        bot_params_loaded = True
        bot_params = {}

        def __init__(self, config_index: int, adg: float) -> None:
            self.config_index = config_index
            self.suite_metrics = {"adg_w_usd": adg, "drawdown_worst_usd": 0.10}

    class FakeLoader:
        """Minimal loader exposing detail dependencies."""

        scoring_metrics = ["adg_w_usd"]
        scoring_goals = {"adg_w_usd": "max"}
        scenario_labels = []

        def __init__(self) -> None:
            self.configs = [FakeConfig(1, 0.5), FakeConfig(2, 1000.0)]

        def get_config_by_index(self, config_index: int) -> FakeConfig | None:
            return next((config for config in self.configs if config.config_index == config_index), None)

        def get_pareto_configs(self) -> list[FakeConfig]:
            return list(self.configs)

        def ensure_bot_params(self, _config: FakeConfig) -> None:
            return None

        def ensure_details(self, _config: FakeConfig) -> None:
            return None

        def compute_risk_profile_score(self, _config: FakeConfig) -> dict:
            return {"overall": 10.0}

        def get_full_config(self, config_index: int) -> dict:
            return {"config_index": config_index}

        def compute_trading_style(self, _config: FakeConfig) -> str:
            return "Balanced"

        def compute_overall_robustness(self, _config: FakeConfig) -> float:
            return 0.0

    loader = FakeLoader()
    visible_peer = FakeConfig(3, 0.0)

    detail = pareto_explorer._serialize_config_detail(
        loader,
        1,
        perf_weight=100,
        risk_weight=0,
        robust_weight=0,
        score_configs_override=[loader.configs[0], visible_peer],
    )

    assert detail["explorer_score"] == 1.0


def test_config_detail_top_metrics_keeps_gain_when_many_scoring_metrics() -> None:
    """Config detail top metrics should keep gain even when five scoring metrics already exist."""

    class FakeConfig:
        """Minimal config object with index and suite metrics."""

        config_index = 176
        is_pareto = True
        scenario_metrics = {}
        suite_metrics = {
            "sharpe_ratio_usd": 0.091537,
            "adg_pnl_w": 0.004136,
            "position_held_hours_max": 1523.983333,
            "loss_profit_ratio": 0.124496,
            "trade_loss_max": 0.021452,
            "gain_usd": 0.123456,
            "drawdown_worst_usd": 0.0,
        }

    class FakeLoader:
        """Minimal loader exposing config-detail dependencies."""

        scoring_metrics = [
            "sharpe_ratio_usd",
            "adg_pnl_w",
            "position_held_hours_max",
            "loss_profit_ratio",
            "trade_loss_max",
        ]
        scoring_goals = {"sharpe_ratio_usd": "max"}
        scenario_labels = []
        configs = [FakeConfig()]

        def get_config_by_index(self, _config_index: int) -> FakeConfig:
            return self.configs[0]

        def get_pareto_configs(self) -> list[FakeConfig]:
            return list(self.configs)

        def ensure_bot_params(self, _config: FakeConfig) -> None:
            return None

        def ensure_details(self, _config: FakeConfig) -> None:
            return None

        def compute_risk_profile_score(self, _config: FakeConfig) -> dict:
            return {"overall": 1.0}

        def get_full_config(self, _config_index: int) -> dict:
            return {}

        def compute_trading_style(self, _config: FakeConfig) -> str:
            return "Balanced"

        def compute_overall_robustness(self, _config: FakeConfig) -> float:
            return 1.0

    detail = pareto_explorer._serialize_config_detail(FakeLoader(), 176)

    assert [item["name"] for item in detail["top_metrics"]] == [
        "sharpe_ratio_usd",
        "adg_pnl_w",
        "position_held_hours_max",
        "loss_profit_ratio",
        "trade_loss_max",
        "gain",
    ]


def test_pb8_config_detail_loads_sparse_override_payloads(monkeypatch, tmp_path: Path) -> None:
    """Pareto detail must carry referenced PB8 override files into Explorer drafts."""

    class FakeConfig:
        """Minimal PB8 candidate used by config-detail serialization."""

        config_index = 7
        is_pareto = True
        scenario_metrics = {}
        suite_metrics = {"adg_w_usd": 0.1, "drawdown_worst_usd": 0.05}

    class FakeLoader:
        """Minimal PB8 loader with a managed result directory."""

        optimize_version = "v8"
        results_path = str(tmp_path)
        scoring_metrics = ["adg_w_usd"]
        scoring_goals = {"adg_w_usd": "max"}
        scenario_labels = []
        configs = [FakeConfig()]

        def get_config_by_index(self, _config_index: int) -> FakeConfig:
            return self.configs[0]

        def get_pareto_configs(self) -> list[FakeConfig]:
            return list(self.configs)

        def ensure_bot_params(self, _config: FakeConfig) -> None:
            return None

        def ensure_details(self, _config: FakeConfig) -> None:
            return None

        def compute_risk_profile_score(self, _config: FakeConfig) -> dict:
            return {"overall": 1.0}

        def get_full_config(self, _config_index: int) -> dict:
            return {"coin_overrides": {"BTC": {"override_config_path": "BTC.json"}}}

        def compute_trading_style(self, _config: FakeConfig) -> str:
            return "Balanced"

        def compute_overall_robustness(self, _config: FakeConfig) -> float:
            return 1.0

    (tmp_path / "BTC.json").write_text(
        json.dumps({"bot": {"long": {"risk": {"n_positions": 2}}}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(pareto_explorer, "_resolve_result_dir", lambda _path: tmp_path)

    detail = pareto_explorer._serialize_config_detail(FakeLoader(), 7)

    assert detail["override_error"] == ""
    assert detail["override_configs"]["BTC.json"]["bot"]["long"]["risk"]["n_positions"] == 2

    (tmp_path / "BTC.json").write_text("{", encoding="utf-8")
    malformed = pareto_explorer._serialize_config_detail(FakeLoader(), 7)
    assert "Failed to read BTC.json" in malformed["override_error"]
    assert malformed["override_configs"] == {}


def test_correlation_top_performers_deduplicates_configs() -> None:
    """Top Performer radar selection should not return the same config repeatedly."""

    class FakeConfig:
        """Minimal config with several top metrics."""

        def __init__(self, config_index: int, suite_metrics: dict) -> None:
            self.config_index = config_index
            self.suite_metrics = suite_metrics

    class FakeLoader:
        """Minimal loader exposing pareto configs and scoring goals."""

        scoring_metrics = ["adg_w_usd"]
        scoring_goals = {}

        def get_pareto_configs(self) -> list[FakeConfig]:
            return [
                FakeConfig(1, {"adg_w_usd": 0.30, "sharpe_ratio_w_usd": 3.0, "drawdown_worst_w_usd": 0.05}),
                FakeConfig(2, {"adg_w_usd": 0.10, "sharpe_ratio_w_usd": 1.0, "drawdown_worst_w_usd": 0.20}),
            ]

    selected, labels = pareto_explorer._select_correlation_configs(
        FakeLoader(),
        strategy="Top Performers",
        num_configs=3,
        use_weighted=True,
        use_btc=False,
    )

    assert selected == [1]
    assert len(labels) == 1


def test_preview_display_metrics_honor_weighted_toggle_for_scoring_metrics() -> None:
    """Preview axes should prefer available `_w` variants when weighted mode is enabled."""

    class FakeConfig:
        """Minimal config object with weighted and unweighted metrics."""

        suite_metrics = {
            "sharpe_ratio_usd": 0.10,
            "sharpe_ratio_w_usd": 0.11,
            "adg_pnl": 0.003,
            "adg_pnl_w": 0.004,
        }

    class FakeLoader:
        """Minimal loader exposing PB7 scoring metric names."""

        scoring_metrics = ["sharpe_ratio_usd", "adg_pnl"]

    assert pareto_explorer._preview_display_metrics(FakeLoader(), use_weighted=True, configs=[FakeConfig()]) == [
        "sharpe_ratio_w_usd",
        "adg_pnl_w",
    ]
    assert pareto_explorer._preview_display_metrics(FakeLoader(), use_weighted=False, configs=[FakeConfig()]) == [
        "sharpe_ratio_usd",
        "adg_pnl",
    ]


def test_best_match_scores_all_preview_metrics() -> None:
    """Preview Best Match should consider both axes and the color risk metric."""

    class FakeConfig:
        """Minimal config object with preview metrics."""

        is_pareto = True

        def __init__(self, config_index: int, suite_metrics: dict) -> None:
            self.config_index = config_index
            self.suite_metrics = suite_metrics

    class FakeLoader:
        """Minimal loader exposing pareto configs and robustness."""

        scoring_metrics = ["sharpe_ratio_w_usd", "adg_pnl_w"]

        def __init__(self) -> None:
            self.configs = [
                FakeConfig(1, {"sharpe_ratio_w_usd": 1.0, "adg_pnl_w": 0.0, "drawdown_worst_w_usd": 0.10}),
                FakeConfig(2, {"sharpe_ratio_w_usd": 0.8, "adg_pnl_w": 1.0, "drawdown_worst_w_usd": 0.10}),
                FakeConfig(3, {"sharpe_ratio_w_usd": 0.0, "adg_pnl_w": 0.0, "drawdown_worst_w_usd": 0.10}),
            ]

        def get_pareto_configs(self) -> list[FakeConfig]:
            return list(self.configs)

        def compute_overall_robustness(self, config: FakeConfig) -> float:
            return 0.0

    best_match, score, _ = pareto_explorer._compute_best_match(
        FakeLoader(),
        perf_weight=80,
        risk_weight=60,
        robust_weight=0,
        performance_metric="sharpe_ratio_w_usd",
        score_metrics=["sharpe_ratio_w_usd", "adg_pnl_w", "drawdown_worst_w_usd"],
    )

    assert best_match.config_index == 2
    assert score == 0.942857


def test_best_match_scores_3d_z_metric() -> None:
    """3D Best Match should include the third axis, not just x/y."""

    class FakeConfig:
        """Minimal config object with 3D metrics."""

        is_pareto = True

        def __init__(self, config_index: int, suite_metrics: dict) -> None:
            self.config_index = config_index
            self.suite_metrics = suite_metrics

    class FakeLoader:
        """Minimal loader exposing pareto configs and robustness."""

        scoring_metrics = ["adg_w_usd"]

        def __init__(self) -> None:
            self.configs = [
                FakeConfig(1, {"adg_w_usd": 0.1, "drawdown_worst_w_usd": 0.1, "equity_jerkiness_w_usd": 0.5}),
                FakeConfig(2, {"adg_w_usd": 0.1, "drawdown_worst_w_usd": 0.1, "equity_jerkiness_w_usd": 0.1}),
            ]

        def get_pareto_configs(self) -> list[FakeConfig]:
            return list(self.configs)

        def compute_overall_robustness(self, config: FakeConfig) -> float:
            return 0.0

    best_match, score, _ = pareto_explorer._compute_best_match(
        FakeLoader(),
        perf_weight=80,
        risk_weight=60,
        robust_weight=0,
        performance_metric="adg_w_usd",
        score_metrics=["adg_w_usd", "drawdown_worst_w_usd", "equity_jerkiness_w_usd"],
    )

    assert best_match.config_index == 2
    assert score == 1.0


def test_playground_3d_uses_compact_marker_sizes() -> None:
    """3D scatter markers should stay small enough to avoid hiding dense fronts."""

    class FakeConfig:
        """Minimal config object with 3D chart metrics."""

        def __init__(self, config_index: int, suite_metrics: dict, *, is_pareto: bool) -> None:
            self.config_index = config_index
            self.suite_metrics = suite_metrics
            self.is_pareto = is_pareto

    class FakeLoader:
        """Minimal loader exposing all and Pareto configs."""

        def __init__(self) -> None:
            self.configs = [
                FakeConfig(1, {"adg_w_usd": 0.1, "drawdown_worst_usd": 0.2, "equity_jerkiness_w_usd": 0.3}, is_pareto=False),
                FakeConfig(2, {"adg_w_usd": 0.2, "drawdown_worst_usd": 0.1, "equity_jerkiness_w_usd": 0.2}, is_pareto=True),
            ]

        def get_pareto_configs(self) -> list[FakeConfig]:
            return [config for config in self.configs if config.is_pareto]

    loader = FakeLoader()
    chart = pareto_explorer._build_playground_3d(
        loader,
        x_metric="adg_w_usd",
        y_metric="drawdown_worst_usd",
        z_metric="equity_jerkiness_w_usd",
        color_metric=None,
        show_all=True,
        best_match=loader.configs[1],
        title_prefix="3D Scatter",
    )

    sizes = {trace["name"]: trace["marker"]["size"] for trace in chart["traces"]}
    assert sizes == {"All Configs": 3, "Pareto Front": 4, "Best Match": 8}


def test_metric_lower_is_better_includes_volatility_variants() -> None:
    """Volatility metrics should be treated as stability risks where lower is better."""

    assert pareto_explorer._metric_lower_is_better("equity_volatility_usd")
    assert pareto_explorer._metric_lower_is_better("equity_volatility_w_usd")


def test_build_optimize_preset_reports_near_bounds_preview(monkeypatch) -> None:
    """Near-bound rows and expansion notes should be returned for the frontend preview."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "bounds_window_pct": 0,
            "direction": "Balanced (keep run scoring)",
            "risk_adjust": 0,
            "show_near_bounds": True,
            "expand_near_bounds": True,
            "near_bounds_expand_pct": 25,
        },
        near_bounds={
            "at_lower": {
                "long_total_wallet_exposure_limit": {"value": 0.0, "bound": 0.0},
            },
            "at_upper": {},
        },
    )

    assert payload["near_rows"] == [
        {"param": "long_total_wallet_exposure_limit", "edge": "lower", "value": 0.0, "bound": 0.0}
    ]
    assert payload["bounds_preview_rows"]


def test_balanced_preserves_modern_scoring_objects(monkeypatch) -> None:
    """Balanced presets should keep modern PB7 scoring objects and goals."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()
    full_config["optimize"]["scoring"] = [
        {"metric": "adg_w_usd", "goal": "max"},
        {"metric": "loss_profit_ratio", "goal": "min"},
    ]

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "bounds_window_pct": 0,
            "direction": "Balanced (keep run scoring)",
            "risk_adjust": 0,
            "show_near_bounds": False,
        },
    )

    assert payload["preset_config"]["optimize"]["scoring"] == [
        {"metric": "adg_w_usd", "goal": "max"},
        {"metric": "loss_profit_ratio", "goal": "min"},
    ]


def test_balanced_preserves_up_to_eight_scoring_objectives(monkeypatch) -> None:
    """Balanced presets should keep current PB7's eight-objective scoring shape."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()
    full_config["optimize"]["scoring"] = [
        {"metric": metric, "goal": _default_goals([metric])[metric]}
        for metric in generator.DEFAULT_PRESET_SCORING
    ]

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "bounds_window_pct": 0,
            "direction": "Balanced (keep run scoring)",
            "risk_adjust": 0,
            "show_near_bounds": False,
        },
    )

    scoring = payload["preset_config"]["optimize"]["scoring"]
    assert len(scoring) == 8
    assert [entry["metric"] for entry in scoring] == generator.DEFAULT_PRESET_SCORING


def test_missing_run_scoring_uses_modern_pb7_defaults(monkeypatch) -> None:
    """Missing run scoring should fall back to current PB7 strategy-equity defaults."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()
    full_config["optimize"].pop("scoring", None)
    context["optimize_settings"] = {}

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "bounds_window_pct": 0,
            "direction": "Balanced (keep run scoring)",
            "risk_adjust": 0,
            "show_near_bounds": False,
        },
    )

    scoring = payload["preset_config"]["optimize"]["scoring"]
    assert [entry["metric"] for entry in scoring] == generator.DEFAULT_PRESET_SCORING
    assert all("goal" in entry for entry in scoring)


def test_missing_pb7_default_goals_get_explicit_preset_fallbacks(monkeypatch) -> None:
    """Generated presets should stay valid when PB7 has no default goal for a metric."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", lambda _metrics: {})
    context, full_config = _base_context()
    full_config["optimize"].pop("scoring", None)
    context["optimize_settings"] = {}

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "bounds_window_pct": 0,
            "direction": "Balanced (keep run scoring)",
            "risk_adjust": 0,
            "show_near_bounds": False,
        },
    )

    scoring = payload["preset_config"]["optimize"]["scoring"]
    assert all(isinstance(entry, dict) and entry.get("goal") in {"min", "max"} for entry in scoring)
    goals = {entry["metric"]: entry["goal"] for entry in scoring}
    assert goals["peak_recovery_days_strategy_eq"] == "min"
    assert goals["position_held_days_max"] == "min"


def test_lower_exposure_prefers_exposure_efficiency_metrics(monkeypatch) -> None:
    """Lower-exposure presets should use PB7 exposure-aware metrics when available."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "bounds_window_pct": 0,
            "direction": "Lower exposure (safer sizing)",
            "risk_adjust": 0,
            "show_near_bounds": False,
        },
    )

    scoring = payload["preset_config"]["optimize"]["scoring"]
    assert scoring[:3] == [
        {"metric": "adg_w_per_exposure_long_usd", "goal": "max"},
        {"metric": "adg_w_per_exposure_short_usd", "goal": "max"},
        {"metric": "total_wallet_exposure_mean", "goal": "min"},
    ]


def test_fewer_shorter_holds_prefers_duration_exposure_and_quality(monkeypatch) -> None:
    """Less-time-in-market presets should prefer PB7 duration and exposure metrics."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "bounds_window_pct": 0,
            "direction": "Fewer/shorter holds (less time in market)",
            "risk_adjust": 0,
            "show_near_bounds": False,
        },
    )

    scoring = payload["preset_config"]["optimize"]["scoring"]
    assert scoring[:5] == [
        {"metric": "position_held_days_max", "goal": "min"},
        {"metric": "position_held_days_mean", "goal": "min"},
        {"metric": "total_wallet_exposure_mean", "goal": "min"},
        {"metric": "mdg_strategy_eq_w", "goal": "max"},
        {"metric": "sortino_ratio_strategy_eq", "goal": "max"},
    ]


def test_only_adjust_near_bounds_limits_window_changes(monkeypatch) -> None:
    """Near-bound scope should keep non-near parameters unchanged."""
    monkeypatch.setattr(generator, "get_optimize_metric_sets", _metric_sets)
    monkeypatch.setattr(generator, "get_optimize_scoring_default_goals", _default_goals)
    context, full_config = _base_context()

    payload = generator.build_optimize_preset(
        config_context=context,
        full_config_data=full_config,
        params={
            "only_adjust_near_bounds": True,
            "bounds_window_pct": 10,
            "direction": "Balanced (keep run scoring)",
            "risk_adjust": 0,
            "show_near_bounds": False,
        },
        near_bounds={
            "at_lower": {},
            "at_upper": {
                "long_total_wallet_exposure_limit": {"value": 10.0, "bound": 10.0},
            },
        },
    )

    bounds = payload["preset_config"]["optimize"]["bounds"]
    assert payload["only_adjust_near_bounds"] is True
    assert payload["near_bounds_count"] == 1
    assert bounds["long_entry_grid_spacing_pct"] == full_config["optimize"]["bounds"]["long_entry_grid_spacing_pct"]
    assert bounds["long_total_wallet_exposure_limit"] != full_config["optimize"]["bounds"]["long_total_wallet_exposure_limit"]
