"""Bounded, local comparison of managed standalone PB8 and PB9 backtests."""
import csv
import gzip
import math
import os
import re
import stat
from contextlib import contextmanager
from datetime import datetime, timezone

from fastapi import HTTPException

SERVICE = 'AIChat'
WINDOWS = (7, 14, 28, 60, 90)


class InvalidResult(HTTPException):
    """A readable result without usable evidence. Never used for identity, path or file errors."""

    def __init__(self, detail):
        super().__init__(422, detail)


@contextmanager
def _rows(path):
    """Stream complete CSVs, refusing oversized, special or incomplete inputs."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise HTTPException(422, 'Expected a regular backtest artifact')
        with gzip.GzipFile(fileobj=stream) if path.suffix == '.gz' else stream as data:
            def lines():
                """Bound both individual records and decompressed bytes."""
                total = 0
                while line := data.readline(131073):
                    total += len(line)
                    if len(line) > 131072 or total > 256 * 1024 * 1024:
                        raise HTTPException(413, 'Backtest artifact exceeds the analysis limit')
                    yield line.decode('utf-8')
            yield csv.DictReader(lines())


def _day(timestamp):
    """Use UTC calendar days for both native timestamps and UTC CSV rows."""
    moment = datetime.fromisoformat(timestamp)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return int(moment.timestamp() // 86400)


def _fills(path, end):
    """Aggregate every fill, including fees and gross losses, without exposing rows."""
    buckets = {'full': {}}
    with _rows(path) as rows:
        for row in rows:
            day = _day(row['timestamp'])
            kind = row['type']
            pnl, fee = float(row['pnl']), float(row['fee_paid'])
            if not re.fullmatch('[a-zA-Z0-9_]{1,80}', kind) or not all(map(math.isfinite, (pnl, fee))):
                raise HTTPException(422, 'Invalid fill data')
            for key in ['full', *(str(w) for w in WINDOWS if end-w < day <= end)]:
                groups = buckets.setdefault(key, {})
                item = groups.setdefault(kind, dict(count=0, pnl=0., fees=0., losses=0., losing_fills=0))
                if len(groups) > 96:
                    raise HTTPException(422, 'Too many different fill types')
                item['count'] += 1
                item['pnl'] += pnl
                item['fees'] += fee
                item['losses'] += min(0, pnl)
                item['losing_fills'] += int(pnl < 0)
    return buckets


def metrics(directory, version):
    """Read native drawdown, aligned daily USD equity, HSL events and unsampled fills."""
    from api import backtest_v9 as bt
    daily = {}
    analysis = bt._read(bt._safe(directory, 'analysis.json'), limit=8 * 1024 * 1024)
    if version in ('v7', 'v8'):
        path = bt._safe(directory, 'balance_and_equity.csv.gz')
        with _rows(path if path.exists() else bt._safe(directory, 'balance_and_equity.csv')) as rows:
            for row in rows:
                daily[_day(row.get('timestamp') or row[''])] = float(row['usd_total_equity'])
        dd = analysis['drawdown_worst_strategy_eq'] if 'drawdown_worst_strategy_eq' in analysis else analysis['drawdown_worst_usd']
    else:
        import numpy as np
        times, _, equity = bt._equity_arrays(directory)
        days = times // 86400000
        for idx in np.flatnonzero(np.r_[days[1:] != days[:-1], True]) if len(days) else ():
            daily[int(days[idx])] = float(equity[idx])
        dd = analysis['drawdown_max_fraction_strategy_equity']
    if 'liquidated' in analysis and type(analysis['liquidated']) is not bool:
        raise InvalidResult('Invalid liquidation status')
    liquidated = analysis.get('liquidated') is True
    end = max(daily) if daily else None
    final = daily.pop(end) if liquidated and daily else daily.get(end)
    if (not 2 <= len(daily) <= 20000 or not math.isfinite(dd) or dd < 0 or not math.isfinite(final)
            or not all(math.isfinite(v) and v > 0 for v in daily.values())):
        raise InvalidResult('A valid positive equity history is required')
    report = bt._safe(directory, 'hsl_report.json')
    triggers = None
    if report.exists():
        value = bt._read(report, limit=32 * 1024 * 1024)['summary'].get('triggers')
        if type(value) is int and value >= 0:
            triggers = value
    return {'daily': {str(k): v for k, v in daily.items()}, 'drawdown': dd, 'final': final,
            'liquidated': analysis.get('liquidated'), 'end_date': datetime.fromtimestamp(end*86400, timezone.utc).date().isoformat(),
            'hsl_triggers': triggers, 'fills': _fills(bt._safe(directory, 'fills.csv'), end)}


def compare(reference, result, objective):
    """Compare rebased daily paths on common dates and exact calendar windows."""
    if result.get('liquidated'):
        raise InvalidResult('Candidate liquidated on ' + result.get('end_date', 'unknown date'))
    recovery = reference.get('liquidated', False)
    base, trial = reference['daily'], result['daily']
    common = sorted(base.keys() & trial.keys(), key=int)
    required_days = len(base) if recovery else max(len(base), len(trial))
    if recovery and (str(_day(reference['end_date'])) not in trial
                     or len(trial) < .9 * (max(map(int, trial)) - min(map(int, trial)) + 1)):
        raise InvalidResult('Candidate does not cover the reference liquidation')
    if recovery and result.get('liquidated') is not False:
        raise InvalidResult('Missing explicit survival evidence')
    if len(common) < 2 or len(common) < .9 * required_days:
        raise InvalidResult('Insufficient shared dates for a meaningful comparison')
    first, last = common[0], common[-1]
    ratios = [math.log(trial[k]/trial[first]) - math.log(base[k]/base[first]) for k in common]
    distance = sum(map(abs, ratios))/len(ratios)
    windows = {}
    for w in WINDOWS:
        start = str(int(last) - w)
        if start in trial and start in base:
            windows[str(w)] = {'reference': base[last]/base[start]-1, 'candidate': trial[last]/trial[start]-1}
    recent = sum(abs(v['candidate']-v['reference']) for v in windows.values()) / max(1, len(windows))
    dd_delta = result['drawdown'] - reference['drawdown']
    extra = {}
    if recovery:
        # A smaller drawdown than a failed reference must never hurt the score.
        # Match only before the crash, penalize risk over the entire candidate run.
        end = max(trial, key=int)
        extra = dict(reference_liquidated=True, liquidation_date=reference['end_date'],
                     full_candidate_gain=trial[end]/trial[min(trial, key=int)],
                     full_candidate_returns={str(w): trial[end]/trial[str(int(end)-w)]-1
                                             for w in WINDOWS if str(int(end)-w) in trial},
                     comparison_basis='Pre-liquidation UTC days only. Candidate risk and final equity cover its full run.')
        score = distance + abs(ratios[-1]) + 2*result['drawdown'] + recent
    elif objective == 'match':
        score = distance + abs(ratios[-1]) + 2*abs(dd_delta) + recent
    else:
        score = -ratios[-1] + 2*max(0, dd_delta)
    return {**extra, 'score': round(score, 9), 'mean_abs_log_gap': distance, 'windows': windows,
            'common_days': len(common), 'first_day': datetime.fromtimestamp(int(first)*86400, timezone.utc).date().isoformat(),
            'last_day': datetime.fromtimestamp(int(last)*86400, timezone.utc).date().isoformat(),
            'reference_gain': base[last]/base[first], 'candidate_gain': trial[last]/trial[first],
            **{k: v for k, v in result.items() if k not in ('daily', 'fills')}}
