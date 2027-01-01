"""Exact, read-only PB9 pair evidence; full native clocks, bounded output, no causal guesses."""
from datetime import datetime, timezone
import math

import numpy as np
from fastapi import HTTPException

from backend.pb9.pb9_result_helpers import load_equity_arrays


def _utc(stamp):
    """Format the native millisecond clock without accepting an invalid datetime."""
    try:
        return datetime.fromtimestamp(int(stamp) / 1000, timezone.utc).isoformat()
    except (ValueError, OverflowError, OSError):
        raise HTTPException(422, 'Invalid native comparison clock') from None


def _orders(left, right, resources):
    """State numerical order explicitly, without treating a metric as a trading recommendation."""
    rows = {}
    units = {'drawdown_max_fraction_strategy_equity': 'fraction',
             'sharpe_ratio_strategy_equity': 'ratio', 'cagr_fraction_strategy_equity': 'fraction'}
    for key, unit in units.items():
        a, b = left.get(key), right.get(key)
        if (type(a) not in (int, float) or type(b) not in (int, float)
                or not math.isfinite(a) or not math.isfinite(b)):
            continue
        lower, higher = (resources if a < b else resources[::-1]) if a != b else (None, None)
        rows[key] = {'left': a, 'right': b, 'unit': unit, 'equal': a == b,
                     'lower_resource': lower, 'higher_resource': higher,
                     'scope': 'reported full-run native metric; not recomputed on overlap'}
    return rows


def compare_native(left_dir, right_dir, resources, metrics):
    """Compare complete stored USD equity on exact shared timestamps, with no interpolation."""
    lt, _, le = load_equity_arrays(left_dir / 'balance_and_equity.npz')
    rt, _, re = load_equity_arrays(right_dir / 'balance_and_equity.npz')
    common, li, ri = np.intersect1d(lt, rt, assume_unique=True, return_indices=True)
    if len(common) < 2:
        raise HTTPException(422, 'Comparison needs at least two exact shared native timestamps')
    a, b = le[li], re[ri]
    with np.errstate(over='ignore', invalid='ignore'):
        gaps = a - b
    if not np.isfinite(gaps).all():
        raise HTTPException(422, 'Native equity difference is not finite')
    index = int(np.argmax(np.abs(gaps)))
    largest = {'timestamp_utc': _utc(common[index]), 'left_equity_usd': float(a[index]),
               'right_equity_usd': float(b[index]), 'absolute_gap_usd': abs(float(gaps[index])),
               'left_minus_right_usd': float(gaps[index]),
               'definition': 'max(abs(left USD total equity - right USD total equity)) over every exact shared native timestamp; earliest tie'}
    # Distinguish the largest accumulated USD gap from the sharpest minute-level return difference.
    with np.errstate(over='ignore', divide='ignore', invalid='ignore'):
        ar, br = a[1:] / a[:-1] - 1, b[1:] / b[:-1] - 1
        spread = ar - br
    valid = ((np.diff(common) == 60000) & (a[:-1] > 0) & (b[:-1] > 0)
             & np.isfinite(ar) & np.isfinite(br) & np.isfinite(spread))
    eligible = np.flatnonzero(valid)
    shock = None
    if len(eligible):
        j = int(eligible[np.argmax(np.abs(spread[eligible]))])
        shock = {'start_utc': _utc(common[j]), 'end_utc': _utc(common[j + 1]),
                 'left_return_fraction': float(ar[j]), 'right_return_fraction': float(br[j]),
                 'absolute_return_spread_fraction': abs(float(spread[j])),
                 'definition': 'max absolute difference of adjacent one-minute USD equity returns on exact shared native clocks; not the largest accumulated USD gap or proof of cause'}
    return {'left_resource': resources[0], 'right_resource': resources[1],
            'basis': 'native usd_total_equity in USD, no normalization or interpolation',
            'left_native_rows': len(lt), 'right_native_rows': len(rt), 'shared_native_rows': len(common),
            'shared_start_utc': _utc(common[0]), 'shared_end_utc': _utc(common[-1]),
            'all_stored_clocks_match': len(common) == len(lt) == len(rt),
            'largest_absolute_equity_gap': largest, 'largest_one_minute_return_spread': shock,
            'eligible_one_minute_intervals': len(eligible),
            'excluded_intervals': len(common) - 1 - len(eligible),
            'metric_order': _orders(metrics[0], metrics[1], resources),
            'limitations': 'Exact for stored native observations on the shared clock only. USD gaps depend on capital and dates; verify configs. Minute returns are equity returns, not coin returns. Investigate event fills/candles separately; these extrema alone do not establish cause.'}
