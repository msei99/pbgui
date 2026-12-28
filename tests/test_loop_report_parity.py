"""Shared PB8/PB9 report metrics, read-only editor handoff and recovery boundaries."""
import asyncio
import copy
import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from backend.loops.pb8_loop_observer import OBSERVER_SUMMARY_VERSION, display_metrics, needs_observer_report


def test_native_report_metrics_keep_native_cagr_and_worst_drawdown():
    """Use actual native fields without interpreting CAGR as ADG or a gain factor."""
    metrics = display_metrics({'per_report': [
        {'cagr_fraction_strategy_equity': 2, 'drawdown_max_fraction_strategy_equity': .2,
         'peak_recovery_max_days_strategy_equity': 4, 'sharpe_ratio_strategy_equity': 1,
         'sortino_ratio_strategy_equity': 3},
        {'cagr_fraction_strategy_equity': 4, 'drawdown_max_fraction_strategy_equity': .4,
         'peak_recovery_max_days_strategy_equity': 8, 'sharpe_ratio_strategy_equity': 3,
         'sortino_ratio_strategy_equity': 5}]})
    assert metrics['cagr'] == 3
    assert metrics['drawdown'] == .4 and metrics['recovery_days'] == 8
    assert metrics['sharpe'] == 2 and metrics['sortino'] == 4
    assert metrics['adg'] is None and metrics['gain'] is None
    assert display_metrics({'per_report': [{'cagr_fraction_strategy_equity': 2}, {}]})['cagr'] is None


def test_native_summary_recovery_is_bounded_and_does_not_requeue_pb8():
    """Re-read completed native reports once; preserve PB8 and stop after repeated read failures."""
    job = {'status': 'complete', 'kind': 'observer_full_range', 'report_done': True,
           'config': {'config_version': 'v9.0.0'}}
    assert needs_observer_report(job)
    assert needs_observer_report({**job, 'metric_summary_version': OBSERVER_SUMMARY_VERSION - 1})
    assert not needs_observer_report({**job, 'metric_summary_version': OBSERVER_SUMMARY_VERSION})
    assert not needs_observer_report({**job, 'report_errors': 3})
    assert not needs_observer_report({**job, 'config': {'config_version': 'v8.6.0'}})


@pytest.mark.parametrize('runtime', ['v8', 'v9'])
@pytest.mark.parametrize('kind', ['baseline', 'validation', 'observer_holdout', 'observer_full_range'])
def test_backtest_handoff_preserves_exact_candidate_period_and_owner(runtime, kind, monkeypatch):
    """An authenticated editor handoff reads only its owner and never starts work or changes input."""
    from api.loop_optimizer_engine import LoopOptimizerEngine
    engine = LoopOptimizerEngine(runtime=runtime)
    operation = 'a' * 32
    job = {'operation': operation, 'kind': kind, 'status': 'complete', 'round': 2,
           'config': {'config_version': runtime + '.0.0', 'bot': {'global': {'risk': {'max_positions': 1}}},
                      'backtest': {'start_date': '2026-07-17', 'end_date': '2026-11-30'},
                      'pbgui': {'note': 'unchanged'}}, 'overrides': {'HYPE': {'risk': {'max_positions': 1}}}}
    row = {'jobs': [] if kind.startswith('observer_') else [job],
           'observer_jobs': [job] if kind.startswith('observer_') else []}
    before = copy.deepcopy(row)
    calls = []

    class Store:
        """Expose only the owned read, with no persistence or backend-start capabilities."""
        def read(self, owner, loop_id, **kwargs):
            """Return synthetic user-only backtest data."""
            calls.append((owner, loop_id))
            return row

    monkeypatch.setattr(engine, '_controller', SimpleNamespace(store=Store()))
    monkeypatch.setattr(engine, '_owner', lambda session: 'owner')
    response = asyncio.run(engine.backtest_config('b' * 32, engine.LoopDeepSearch(operation=operation), object()))
    result = json.loads(response.body)
    assert response.headers['cache-control'] == 'no-store'
    assert calls == [('owner', 'b' * 32)]
    assert result['config'] == job['config'] and result['override_configs'] == job['overrides']
    assert row == before
    for mutation in ({'operation': 'c' * 32}, {'status': 'running'}, {'kind': 'optimizer'}):
        changed = {**job, **mutation}
        with pytest.raises(HTTPException) as caught:
            engine._backtest_bundle({'jobs': [changed], 'observer_jobs': []}, operation)
        assert caught.value.status_code == 409
