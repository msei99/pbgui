"""Tests for deterministic PB8 scenario template generation."""

import copy
from datetime import date

import pytest

from backend.optimize.scenario_templates import ScenarioTemplateError, generate_scenario_template, list_scenario_templates


@pytest.mark.parametrize('distribution', ['evenly_spaced', 'full_range'])
@pytest.mark.parametrize('end', ['2026-12-16', '2026-12-17'])
@pytest.mark.parametrize('training,holdouts', [(4, 1), (4, 2), (1, 0), (1, 3)])
@pytest.mark.parametrize('exchange_mode', ['inherit', 'per_exchange'])
@pytest.mark.parametrize('placement', [None, 'end', 'distributed'])
def test_distributed_windows_cover_range_without_leaking_holdouts(distribution, end, training, holdouts, exchange_mode, placement):
    """Odd days, centered holdouts, single windows and venue expansion keep exact counts."""
    payload = dict(template='walk_forward', start_date='2025-01-16', end_date=end,
                   window_days=90, stride_days=30, training_windows=training,
                   holdout_windows=holdouts, distribution=distribution,
                   exchange_mode=exchange_mode, exchanges=['bybit', 'hyperliquid'])
    if placement is not None:
        payload['holdout_placement'] = placement
    original = copy.deepcopy(payload)
    preview = generate_scenario_template(payload)
    assert payload == original
    assert preview == generate_scenario_template(payload)
    assert preview['parameters']['distribution'] == distribution
    assert preview['parameters']['holdout_placement'] == (placement or 'end')
    multiplier = 2 if exchange_mode == 'per_exchange' else 1
    assert len(preview['training_scenarios']) == training * multiplier
    assert len(preview['holdout_scenarios']) == holdouts * multiplier
    all_windows = preview['training_scenarios'] + preview['holdout_scenarios']
    groups = ['bybit', 'hyperliquid'] if multiplier == 2 else [None]
    for venue in groups:
        windows = sorted((s for s in all_windows if s.get('exchanges', [None]) == [venue]),
                         key=lambda scenario: scenario['start_date'])
        spans = [(date.fromisoformat(s['start_date']), date.fromisoformat(s['end_date'])) for s in windows]
        lengths = [(right-left).days+1 for left, right in spans]
        gaps = [(right[0]-left[1]).days-1 for left, right in zip(spans, spans[1:])]
        assert all(gap >= 0 for gap in gaps)
        assert all(date(2025, 1, 16) <= left <= right <= date.fromisoformat(end) for left, right in spans)
        if distribution == 'full_range':
            assert not any(gaps)
            assert max(lengths)-min(lengths) <= 1
            assert sum(lengths) == (date.fromisoformat(end)-date(2025, 1, 16)).days+1
        else:
            assert set(lengths) == {90}
            if gaps:
                assert max(gaps)-min(gaps) <= 1
            else:
                assert abs((spans[0][0]-date(2025, 1, 16)).days-(date.fromisoformat(end)-spans[-1][1]).days) <= 1
        if len(spans) > 1 or distribution == 'full_range':
            assert spans[0][0] == date(2025, 1, 16)
            assert spans[-1][1] == date.fromisoformat(end)
        if training == 4:
            positions = [i for i, s in enumerate(windows) if s['label'].startswith('holdout_')]
            assert positions == (([2] if holdouts == 1 else [1, 4]) if placement == 'distributed'
                                 else list(range(training, training + holdouts)))
        if placement != 'distributed' and holdouts:
            assert max(s['end_date'] for s in windows if s['label'].startswith('train_')) < min(
                s['start_date'] for s in windows if s['label'].startswith('holdout_'))
        for scenario, length in zip(windows, lengths):
            assert f'_{length}d' in scenario['label']


@pytest.mark.parametrize('override,message', [
    ({'distribution': 'invalid'}, 'distribution must'),
    ({'holdout_placement': 'invalid'}, 'holdout_placement must'),
    ({'holdout_placement': 'distributed', 'distribution': 'end_aligned'}, 'Distributed holdouts require'),
    ({'template': 'sweep_cycles'}, 'Sweep Cycles requires'),
    ({'window_days': 200}, 'does not fit'),
    ({'distribution': 'full_range', 'end_date': '2025-01-17'}, 'at least one day'),
    ({'distribution': 'full_range', 'training_windows': 1, 'holdout_windows': 0,
      'end_date': '2040-01-16'}, 'exceed 3650'),
])
def test_invalid_distribution_is_rejected_without_silent_overlap(override, message):
    """Impossible layouts and unsupported Sweep distribution fail with actionable errors."""
    payload = dict(template='walk_forward', distribution='evenly_spaced',
                   start_date='2025-01-16', end_date='2026-12-16',
                   window_days=90, stride_days=90, training_windows=4, holdout_windows=1)
    with pytest.raises(ScenarioTemplateError, match=message):
        generate_scenario_template(dict(payload, **override))


def test_list_scenario_templates_returns_supported_templates():
    """Template discovery exposes all supported deterministic generators."""
    assert [item["id"] for item in list_scenario_templates()] == [
        "rolling_windows",
        "walk_forward",
        "sweep_cycles",
    ]


def test_rolling_windows_are_chronological_and_deterministic():
    """Identical rolling-window input produces stable chronological scenarios."""
    payload = {
        "template": "rolling_windows",
        "start_date": "2023-01-01",
        "end_date": "2024-01-31",
        "window_days": 90,
        "stride_days": 30,
        "training_windows": 3,
    }

    first = generate_scenario_template(payload)
    second = generate_scenario_template(payload)

    assert first == second
    assert [(item["start_date"], item["end_date"]) for item in first["training_scenarios"]] == [
        ("2023-09-04", "2023-12-02"),
        ("2023-10-04", "2024-01-01"),
        ("2023-11-03", "2024-01-31"),
    ]


def test_walk_forward_keeps_holdout_out_of_training_scenarios():
    """Walk-forward holdout windows remain preview-only and persisted as provenance."""
    result = generate_scenario_template(
        {
            "template": "walk_forward",
            "start_date": "2023-01-01",
            "end_date": "2024-01-31",
            "window_days": 60,
            "stride_days": 60,
            "training_windows": 3,
            "holdout_windows": 1,
        }
    )

    assert len(result["training_scenarios"]) == 3
    assert len(result["holdout_scenarios"]) == 1
    assert result["holdout_scenarios"] == result["provenance"]["holdout_scenarios"]
    assert result["reducer"]["backtest_completion_ratio"] == "min"
    assert all(item["label"].startswith("train_") for item in result["training_scenarios"])
    assert result["holdout_scenarios"][0]["label"].startswith("holdout_")


def test_per_exchange_expansion_is_bounded_and_normalized():
    """Per-exchange mode expands each window with normalized exchange identifiers."""
    result = generate_scenario_template(
        {
            "template": "rolling_windows",
            "start_date": "2023-01-01",
            "end_date": "2024-01-31",
            "window_days": 30,
            "stride_days": 30,
            "training_windows": 2,
            "exchange_mode": "per_exchange",
            "exchanges": ["Binance", "bybit", "BINANCE"],
        }
    )

    assert len(result["training_scenarios"]) == 4
    assert [item["exchanges"] for item in result["training_scenarios"]] == [
        ["binance"],
        ["bybit"],
        ["binance"],
        ["bybit"],
    ]


def test_sweep_cycle_policy_is_provenance_only():
    """Sweep policy is persisted without adding unsupported PB8 scenario fields."""
    result = generate_scenario_template(
        {
            "template": "sweep_cycles",
            "start_date": "2022-01-01",
            "end_date": "2024-01-31",
            "window_days": 90,
            "stride_days": 97,
            "training_windows": 2,
            "holdout_windows": 1,
            "balance_multiplier": 3,
            "starting_balance": 2500,
            "refill_cost": 10,
            "cooldown_days": 7,
        }
    )

    assert result["parameters"]["sweep_policy"]["balance_multiplier"] == 3.0
    assert all("sweep_policy" not in item for item in result["training_scenarios"])
    assert result["reducer"]["backtest_completion_ratio"] == "min"


@pytest.mark.parametrize(
    ("override", "message"),
    [
        ({"start_date": "2024/01/01"}, "start_date must be an ISO date"),
        ({"window_days": 0}, "window_days must be between"),
        ({"holdout_windows": 1}, "rolling_windows does not support"),
        ({"exchange_mode": "per_exchange"}, "requires at least one exchange"),
        ({"exchange_mode": "per_exchange", "exchanges": ["../bad"]}, "each exchange must contain"),
    ],
)
def test_invalid_template_inputs_are_rejected(override, message):
    """Invalid dates, bounds, modes, and identifiers fail closed."""
    payload = {
        "template": "rolling_windows",
        "start_date": "2023-01-01",
        "end_date": "2024-01-31",
        "window_days": 30,
        "stride_days": 30,
        "training_windows": 2,
    }
    payload.update(override)

    with pytest.raises(ScenarioTemplateError, match=message):
        generate_scenario_template(payload)


def test_template_rejects_insufficient_date_range():
    """Requested windows must fit completely within the configured date range."""
    with pytest.raises(ScenarioTemplateError, match="template requires"):
        generate_scenario_template(
            {
                "template": "walk_forward",
                "start_date": "2024-01-01",
                "end_date": "2024-02-01",
                "window_days": 30,
                "stride_days": 30,
                "training_windows": 2,
                "holdout_windows": 1,
            }
        )


@pytest.mark.parametrize(
    ("override", "message"),
    [
        ({"stride_days": 96}, r"window_days \+ cooldown_days"),
        ({"exchange_mode": "per_exchange", "exchanges": ["binance"]}, "requires inherited combined exchanges"),
    ],
)
def test_sweep_cycles_reject_ambiguous_or_overlapping_tracks(override, message):
    """Real sequential sweep evaluation requires one non-overlapping combined track."""
    payload = {
        "template": "sweep_cycles",
        "start_date": "2020-01-01",
        "end_date": "2024-01-01",
        "window_days": 90,
        "stride_days": 97,
        "training_windows": 3,
        "holdout_windows": 1,
        "cooldown_days": 7,
    }
    payload.update(override)

    with pytest.raises(ScenarioTemplateError, match=message):
        generate_scenario_template(payload)


def test_sweep_cycles_auto_plan_uses_maximum_complete_coverage_windows():
    """Automatic Sweep planning derives stride and training count from the full date range."""
    result = generate_scenario_template(
        {
            "template": "sweep_cycles",
            "auto_windows": True,
            "start_date": "2024-12-31",
            "end_date": "2026-08-29",
            "window_days": 90,
            "stride_days": 1,
            "training_windows": 1,
            "holdout_windows": 1,
            "cooldown_days": 0,
        }
    )

    assert result["parameters"]["auto_windows"] is True
    assert result["parameters"]["stride_days"] == 90
    assert result["parameters"]["training_windows"] == 5
    assert len(result["training_scenarios"]) == 5
    assert len(result["holdout_scenarios"]) == 1
    assert result["coverage"]["unused_leading_days"] == 67
