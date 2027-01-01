"""Exact PB9 pair extrema, metric directions and bounded managed-resource integration."""
import json
import shutil
from pathlib import Path

import numpy as np
import pytest
from fastapi import HTTPException

from backend.ai.ai_backtest_comparison import compare_native
from backend.ai.ai_capabilities import AICapabilityError
from test_ai_backtest_projection import native_curve


def artifact(path, equity, times=None):
    """Write small native NPZs; no runtime data or network is involved."""
    path.mkdir(parents=True, exist_ok=True)
    equity = np.array(equity, dtype=float)
    if times is None:
        times = 1735689600000 + np.arange(len(equity), dtype=np.int64) * 60000
    np.savez(path / 'balance_and_equity.npz', schema_version=np.int64(1),
             timestamp_ms=np.array(times, dtype=np.int64), usd_total_balance=equity,
             usd_total_equity=equity)
    return path


def test_gap_and_return_spread_are_distinct_complete_native_extrema(tmp_path):
    """A late accumulated maximum must not be replaced by an earlier crash event."""
    a = artifact(tmp_path / 'a', [100, 110, 90, 120, 130, 150])
    b = artifact(tmp_path / 'b', [100, 105, 106, 100, 101, 110])
    result = compare_native(a, b, ['left', 'right'], [
        {'drawdown_max_fraction_strategy_equity': .49, 'sharpe_ratio_strategy_equity': 3.06},
        {'drawdown_max_fraction_strategy_equity': .51, 'sharpe_ratio_strategy_equity': 3.53}])
    assert result['shared_native_rows'] == 6 and result['all_stored_clocks_match'] is True
    assert result['largest_absolute_equity_gap']['absolute_gap_usd'] == 40
    assert result['largest_absolute_equity_gap']['timestamp_utc'] == '2025-01-01T00:05:00+00:00'
    spread = result['largest_one_minute_return_spread']
    assert spread['end_utc'] == '2025-01-01T00:03:00+00:00'
    assert spread['absolute_return_spread_fraction'] == pytest.approx(120/90 - 100/106)
    order = result['metric_order']
    assert order['drawdown_max_fraction_strategy_equity']['lower_resource'] == 'left'
    assert order['sharpe_ratio_strategy_equity']['higher_resource'] == 'right'
    assert '/tmp' not in json.dumps(result, allow_nan=False)


def test_pair_uses_only_exact_common_clocks_and_reports_exclusions(tmp_path):
    """Never interpolate different histories or call a multi-minute interval one minute."""
    t = 1735689600000 + np.arange(5, dtype=np.int64) * 60000
    a = artifact(tmp_path / 'a', [100, 200, 110, 800, 120], t)
    b = artifact(tmp_path / 'b', [90, 80, 70], t[[0, 2, 4]])
    result = compare_native(a, b, ['a', 'b'], [{}, {}])
    assert result['shared_native_rows'] == 3 and result['all_stored_clocks_match'] is False
    assert result['largest_absolute_equity_gap']['absolute_gap_usd'] == 50
    assert result['largest_one_minute_return_spread'] is None
    assert result['eligible_one_minute_intervals'] == 0 and result['excluded_intervals'] == 2


def test_pair_ties_zero_equity_and_invalid_metrics_remain_json_safe(tmp_path):
    """Equal gaps choose the first native tie; zero denominators do not create infinity."""
    a = artifact(tmp_path / 'a', [0, 10, 10])
    b = artifact(tmp_path / 'b', [0, 5, 5])
    result = compare_native(a, b, ['a', 'b'], [
        {'drawdown_max_fraction_strategy_equity': .2, 'sharpe_ratio_strategy_equity': True},
        {'drawdown_max_fraction_strategy_equity': .2, 'sharpe_ratio_strategy_equity': float('nan')}])
    assert result['largest_absolute_equity_gap']['timestamp_utc'] == '2025-01-01T00:01:00+00:00'
    assert result['excluded_intervals'] == 1
    assert result['metric_order']['drawdown_max_fraction_strategy_equity']['equal'] is True
    assert result['metric_order']['drawdown_max_fraction_strategy_equity']['lower_resource'] is None
    assert 'sharpe_ratio_strategy_equity' not in result['metric_order']
    json.dumps(result, allow_nan=False)


def test_pair_missing_overlap_and_symlinks_fail_closed(tmp_path):
    """Existing native safe-file validation also applies to the second result."""
    a = artifact(tmp_path / 'a', [1, 2])
    b = artifact(tmp_path / 'b', [1, 2], [1735776000000, 1735776060000])
    with pytest.raises(HTTPException) as error:
        compare_native(a, b, ['a', 'b'], [{}, {}])
    assert error.value.status_code == 422
    f = b / 'balance_and_equity.npz';f.unlink();f.symlink_to(a/'balance_and_equity.npz')
    with pytest.raises(HTTPException):
        compare_native(a, b, ['a', 'b'], [{}, {}])


def test_native_projection_pair_is_exact_even_when_display_has_one_point(native_curve):
    """Resolve exact opaque IDs and use all observations, independently of display sampling."""
    service, directory = native_curve
    other = directory.parent / 'second'
    shutil.copytree(directory, other)
    values = 1000 + np.arange(21, dtype=float);values[7] += 500
    artifact(other, values)
    resources = [x['resource'] for x in service._list_backtests({'version':'v9'})['backtests']]
    assert len(resources) == 2
    originals = {p: p.read_bytes() for root in (directory, other) for p in root.iterdir()}
    result = service._get_backtest_projection({'version':'v9', 'resource':resources[0],
                'comparison_resource':resources[1], 'max_points':1, 'max_fills':0})
    assert len(result['equity']['rows']) == 1
    pair = result['comparison'];assert pair['shared_native_rows'] == 21
    assert pair['largest_absolute_equity_gap']['absolute_gap_usd'] == 500
    assert pair['largest_absolute_equity_gap']['timestamp_utc'] == '2025-01-01T00:07:00+00:00'
    assert {p:p.read_bytes() for p in originals} == originals
    assert str(directory) not in json.dumps(pair, allow_nan=False)
    for invalid in (resources[0], resources[1].replace('/v9/', '/v8/'), str(other), 'pbgui://backtest/v9/'+'0'*32):
        with pytest.raises(AICapabilityError):
            service._get_backtest_projection({'version':'v9','resource':resources[0],
                'comparison_resource':invalid,'max_points':0,'max_fills':0})


def test_pair_schema_is_exposed_by_both_provider_formats(native_curve):
    """Both provider schemas advertise the same exact comparison resource boundary."""
    service, _ = native_curve
    for tools, key in ((service.responses_tools(), 'parameters'), (service.messages_tools(), 'input_schema')):
        schema = next(t[key] for t in tools if t['name'] == 'get_backtest_projection')
        assert schema['properties']['comparison_resource']['type'] == 'string'
    resource = service._list_backtests({'version':'v9'})['backtests'][0]['resource']
    result = service._get_backtest_projection({'version':'v9','resource':resource,'max_points':0,'max_fills':0})
    assert 'other exact selected page resource URI' in result['comparison_guidance']
    assert 'lower drawdown' in result['metric_definitions']['drawdown_max_fraction_strategy_equity']['interpretation']
