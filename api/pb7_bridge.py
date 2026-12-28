"""Shared PB7 bridge helpers for FastAPI routers.

This module centralizes PB7 src import bootstrapping and schema/config lookups
used by the FastAPI routers, so upstream PB7 changes only need one adapter.
"""

from __future__ import annotations

import importlib
import sys
from pathlib import Path
from typing import Any

from backend.services import pbgui_help
from backend.core.pbgui_purefunc import pb7dir
from backend.pb7.pb7_config import PB7ConfigurationError
from backend.core.logging_helpers import human_log as _log

SERVICE = "PB7Bridge"

_OPTIMIZE_METRIC_GROUP_ORDER = (
    "Returns & Growth",
    "Risk Metrics",
    "Ratios & Efficiency",
    "Position & Execution Metrics",
    "Equity Curve Quality",
    "Other",
)

_OPTIMIZE_METRIC_GROUP_DESCRIPTIONS = {
    "Returns & Growth": "Return and growth metrics such as gain, ADG/MDG, exposure-normalized variants, and strategy-equity growth.",
    "Risk Metrics": "Drawdown, shortfall, divergence, trade-loss, and hard-stop risk metrics.",
    "Ratios & Efficiency": "Risk-adjusted and efficiency ratios such as Sharpe, Sortino, Omega, Calmar, Sterling, exposure and win-rate metrics.",
    "Position & Execution Metrics": "Holding-time, activity, recovery, high-exposure, hard-stop timeline, and completion metrics across hour/day variants.",
    "Equity Curve Quality": "Equity smoothness and fit-quality metrics.",
    "Other": "Miscellaneous metrics.",
}

_LIMIT_ONLY_SHARED_METRICS = {"backtest_completion_ratio"}


def ensure_pb7_src_importable() -> None:
    src = str(Path(pb7dir()) / "src")
    if src not in sys.path:
        sys.path.insert(0, src)


def _import_pb7_module(module_name: str):
    ensure_pb7_src_importable()
    try:
        return importlib.import_module(module_name)
    except ImportError as exc:
        detail = f"Failed to import PB7 module {module_name} from {Path(pb7dir()) / 'src'}: {exc}"
        _log(SERVICE, detail, level="WARNING")
        raise PB7ConfigurationError(detail) from exc


def get_template_config() -> dict[str, Any]:
    return _import_pb7_module("config.schema").get_template_config()


def get_bot_param_keys() -> list[str]:
    template = get_template_config()
    bot_long = template.get("bot", {}).get("long", {})
    return [key for key, value in sorted(bot_long.items()) if not isinstance(value, dict)]


def get_allowed_override_params() -> dict[str, Any]:
    return _import_pb7_module("config.overrides").get_allowed_modifications()


def get_hsl_signal_modes() -> list[str]:
    coerce_mod = _import_pb7_module("config.coerce")
    return [str(value) for value in getattr(coerce_mod, "HSL_SIGNAL_MODES", ())]


def get_optimize_backend_options() -> list[str]:
    backends_dir = Path(pb7dir()) / "src" / "optimization" / "backends"
    if not backends_dir.exists():
        return []
    options: list[str] = []
    for path in sorted(backends_dir.glob("*_backend.py")):
        name = path.stem.removesuffix("_backend").strip().lower()
        if name and name != "__init__":
            options.append(name)
    return options


def get_pymoo_algorithm_options() -> list[str]:
    coerce_mod = _import_pb7_module("config.coerce")
    return [str(value) for value in getattr(coerce_mod, "PYMOO_ALGORITHMS", ())]


def get_pymoo_ref_dir_method_options() -> list[str]:
    coerce_mod = _import_pb7_module("config.coerce")
    return [str(value) for value in getattr(coerce_mod, "PYMOO_REF_DIR_METHODS", ())]


def prepare_override_config(config: dict[str, Any], *, verbose: bool = False) -> dict[str, Any]:
    prepared_input = dict(config or {})
    if "live" not in prepared_input:
        prepared_input["live"] = {}
    prepare_config = _import_pb7_module("config.load").prepare_config
    strip_config_metadata = _import_pb7_module("config_utils").strip_config_metadata
    prepared = prepare_config(prepared_input, verbose=verbose)
    return strip_config_metadata(prepared)


def _metric_base_name(metric: str) -> str:
    metric_name = str(metric or "").strip()
    if metric_name.endswith(("_usd", "_btc")):
        return metric_name[:-4]
    return metric_name


def _group_optimize_metric(metric: str) -> str:
    base = _metric_base_name(metric)
    if not base:
        return "Other"

    if (
        base in {"gain", "gain_strategy_eq", "gain_strategy_pnl_rebased"}
        or base.startswith(("adg", "mdg"))
        or base.startswith(("gain_per_exposure_", "adg_per_exposure_", "mdg_per_exposure_"))
    ):
        return "Returns & Growth"

    if (
        base.startswith(("drawdown_", "expected_shortfall_", "equity_balance_diff_", "trade_loss_"))
        or base in {
            "hard_stop_halt_to_restart_equity_loss_pct",
            "hard_stop_trigger_drawdown_mean",
            "hard_stop_panic_close_loss_sum",
            "hard_stop_panic_close_loss_max",
        }
    ):
        return "Risk Metrics"

    if base.startswith(
        (
            "sharpe_ratio",
            "sortino_ratio",
            "omega_ratio",
            "sterling_ratio",
            "calmar_ratio",
            "loss_profit_ratio",
            "paper_loss_ratio",
            "paper_loss_mean_ratio",
            "exposure_ratio",
            "exposure_mean_ratio",
            "win_rate",
        )
    ):
        return "Ratios & Efficiency"

    if base.startswith(
        (
            "positions_held_per_day",
            "position_held_days_",
            "position_held_hours_",
            "position_unchanged_days_",
            "position_unchanged_hours_",
            "volume_pct_per_day_avg",
            "peak_recovery_days_",
            "peak_recovery_hours_",
            "high_exposure_days_",
            "high_exposure_hours_",
            "hard_stop_triggers_per_year",
            "hard_stop_restarts_per_year",
            "hard_stop_time_in_",
            "hard_stop_duration_minutes_",
            "hard_stop_flatten_time_minutes_",
            "hard_stop_post_restart_retrigger_pct",
            "backtest_completion_ratio",
        )
    ):
        return "Position & Execution Metrics"

    if base.startswith(("equity_choppiness", "equity_jerkiness", "exponential_fit_error")):
        return "Equity Curve Quality"

    return "Other"


def _grouped_metric_options(base_metrics: list[str]) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {group: [] for group in _OPTIMIZE_METRIC_GROUP_ORDER}
    for metric in sorted(set(base_metrics)):
        grouped.setdefault(_group_optimize_metric(metric), []).append(metric)
    return {group: metrics for group, metrics in grouped.items() if metrics}


def _metric_group_help_text(group: str, metrics: list[str]) -> str:
    if not metrics:
        return ""
    lines = [f"Available metrics ({group}) ({len(metrics)}):", ""]
    lines.extend(f"- `{metric}`" for metric in metrics)
    return "\n".join(lines)


def _metric_type_help_text(groups: list[str]) -> str:
    lines = [
        "Type filters the Metric list.",
        "all: show all available metrics",
        "",
        "Groups:",
    ]
    for group in groups:
        description = _OPTIMIZE_METRIC_GROUP_DESCRIPTIONS.get(group, "")
        lines.append(f"- {group}: {description}" if description else f"- {group}")
    return "\n".join(lines)


def get_optimize_limits_meta_payload() -> dict[str, Any]:
    """Describe limit fields exposed by legacy and current PB7 revisions."""
    limits_mod = _import_pb7_module("config.limits")
    scoring_mod = _import_pb7_module("config.scoring")

    metric_sets = get_optimize_metric_sets()
    currency_metrics = metric_sets["currency_metrics"]
    shared_metrics = metric_sets["shared_metrics"]
    all_base_metrics = sorted(set(currency_metrics).union(shared_metrics))
    grouped_metrics = _grouped_metric_options(all_base_metrics)
    groups = [group for group in _OPTIMIZE_METRIC_GROUP_ORDER if group in grouped_metrics]

    metrics_by_group = {"all": all_base_metrics}
    metric_help_by_group = {"all": _metric_group_help_text("all", all_base_metrics)}
    for group in groups:
        metrics_by_group[group] = grouped_metrics[group]
        metric_help_by_group[group] = _metric_group_help_text(group, grouped_metrics[group])

    all_valid_metrics = sorted(
        set(shared_metrics)
        .union(f"{metric}_usd" for metric in currency_metrics)
        .union(f"{metric}_btc" for metric in currency_metrics)
    )
    default_goal_map = {}
    for metric in all_valid_metrics:
        goal = scoring_mod.default_objective_goal(metric)
        if goal is not None:
            default_goal_map[metric] = goal

    stat_options = getattr(limits_mod, "SUPPORTED_LIMIT_STATS", None)
    limit_basis_field = "stat"
    if stat_options is None:
        limit_basis_field = "reducer"
        stat_options = getattr(limits_mod, "SUPPORTED_REDUCERS", None)
    if stat_options is None:
        try:
            reducers_mod = _import_pb7_module("config.reducers")
            stat_options = getattr(reducers_mod, "SUPPORTED_REDUCERS", None)
        except (ImportError, PB7ConfigurationError) as exc:
            _log(SERVICE, f"PB7 reducer metadata unavailable: {type(exc).__name__}", level="WARNING")
    if stat_options is None:
        _log(SERVICE, "PB7 exposes no reducer metadata; using legacy limit statistics", level="WARNING")
        stat_options = {"min", "max", "mean", "std", "median"}
        limit_basis_field = "stat"

    return {
        "type_options": ["all", *groups],
        "type_help": _metric_type_help_text(groups),
        "metrics_by_group": metrics_by_group,
        "metric_help_by_group": metric_help_by_group,
        "currency_metrics": currency_metrics,
        "shared_metrics": shared_metrics,
        "all_valid_metrics": all_valid_metrics,
        "currency_options": ["usd", "btc"],
        "penalize_if_options": [
            "greater_than",
            "greater_than_or_equal",
            "less_than",
            "less_than_or_equal",
            "equal_to",
            "not_equal",
            "outside_range",
            "inside_range",
            "auto",
        ],
        "stat_options": [""] + sorted(stat_options),
        "limit_basis_field": limit_basis_field,
        "goal_options": list(scoring_mod.OBJECTIVE_GOALS),
        "default_goal_map": default_goal_map,
        "currency_help": pbgui_help.limit_currency,
        "penalize_help": pbgui_help.limits_penalize_if,
        "stat_help": pbgui_help.limits_stat,
        "goal_help": "PB7 stores optimize.scoring as explicit {metric, goal} objects. Known metrics prefill Passivbot's default min/max goal; metrics without a PB7 default should be checked explicitly.",
        "value_help": pbgui_help.limit_value,
        "range_low_help": pbgui_help.limit_range_low,
        "range_high_help": pbgui_help.limit_range_high,
        "add_button_help": pbgui_help.add_limit_button,
    }


def get_optimize_metric_sets() -> dict[str, list[str]]:
    """Return optimize metric sets from the PB7 metrics module."""
    metrics_mod = _import_pb7_module("config.metrics")
    shared_metrics = set(metrics_mod.SHARED_METRICS)
    shared_metrics.update(getattr(metrics_mod, "ANALYSIS_SHARED_KEYS", ()))
    shared_metrics.update(_LIMIT_ONLY_SHARED_METRICS)
    return {
        "currency_metrics": sorted(set(metrics_mod.CURRENCY_METRICS)),
        "shared_metrics": sorted(shared_metrics),
    }


def get_optimize_scoring_default_goals(metric_names: list[str]) -> dict[str, str]:
    """Return PB7 default min/max goals for optimize scoring metrics."""
    scoring_mod = _import_pb7_module("config.scoring")
    goals: dict[str, str] = {}
    for metric in metric_names:
        metric_name = str(metric or "").strip()
        if not metric_name:
            continue
        goal = scoring_mod.default_objective_goal(metric_name)
        if goal is not None:
            goals[metric_name] = str(goal)
    return goals
