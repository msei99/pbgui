"""Bounded, non-secret Backtest filter requests and browser receipts."""

from datetime import date
import math


METRICS = frozenset(('adg', 'adg_w_usd', 'gain', 'drawdown_worst',
    'drawdown_worst_w_usd', 'sharpe_ratio', 'sharpe_ratio_w_usd',
    'starting_balance', 'final_balance', 'final_equity', 'balance_equity_diff',
    'twe_long', 'twe_short', 'pos_long', 'pos_short'))


def validate_filter_patch(value, *, draft=False):
    """Reject malformed patches atomically, retaining unspecified filters."""
    if not isinstance(value, dict) or set(value) - {'metrics', 'period', 'from', 'to', 'scope'}:
        raise ValueError('Invalid result filters')
    result = dict(value)
    for key, choices in (('period', ('all', '24h', '2d', '7d', 'custom')),
                         ('scope', ('all', 'training', 'holdout', 'full', 'other'))):
        if key in value and value[key] not in choices:
            raise ValueError('Invalid result filter ' + key)
    for key in ('from', 'to'):
        if key in value:
            item = value[key]
            if not isinstance(item, str) or (item and (len(item) != 10 or date.fromisoformat(item).isoformat() != item)):
                raise ValueError('Invalid result filter date')
    if not draft and value.get('from') and value.get('to') and value['from'] > value['to']:
        raise ValueError('From date must not be after To date')
    if 'metrics' in value:
        if not isinstance(value['metrics'], list) or len(value['metrics']) > 8:
            raise ValueError('Use at most eight metric filters')
        result['metrics'] = []
        for rule in value['metrics']:
            if (not isinstance(rule, dict) or set(rule) != {'metric', 'op', 'value'}
                    or not isinstance(rule['metric'], str) or rule['metric'] not in METRICS
                    or rule['op'] not in ('>', '>=', '<', '<=')
                    or type(rule['value']) not in (str, int, float)):
                raise ValueError('Invalid result metric filter')
            number = str(rule['value']).strip()
            if not (draft and number == '') and (not number or len(number) > 64 or not math.isfinite(float(number))):
                raise ValueError('Enter a finite numeric threshold')
            result['metrics'].append({'metric': rule['metric'], 'op': rule['op'], 'value': number})
    return result


def validate_filter_receipt(value):
    """Allow only compact filter state and counts, never rows or paths."""
    keys = {'state', 'matched', 'loaded', 'loading', 'error', 'config', 'name', 'version'}
    if not isinstance(value, dict) or set(value) != keys:
        raise ValueError('Invalid result filter receipt')
    if not isinstance(value['state'], dict) or set(value['state']) != {'metrics', 'period', 'from', 'to', 'scope'}:
        raise ValueError('Invalid result filter state')
    # In-progress empty thresholds and reversed date ranges remain readable.
    validated = validate_filter_patch(value['state'], draft=True)
    for key in ('matched', 'loaded'):
        if type(value[key]) is not int or not 0 <= value[key] <= 2**53 - 1:
            raise ValueError('Invalid result filter counts')
    if value['matched'] > value['loaded'] or type(value['loading']) is not bool:
        raise ValueError('Invalid result filter counts')
    if value['version'] not in ('v7', 'v8', 'v9', 'both'):
        raise ValueError('Invalid result filter version')
    for key in ('error', 'config', 'name'):
        if not isinstance(value[key], str) or len(value[key]) > 128 or any(ord(c) < 32 for c in value[key]):
            raise ValueError('Invalid result filter text')
    return dict(value, state=validated)
