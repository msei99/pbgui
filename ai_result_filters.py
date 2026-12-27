"""Bounded, non-secret Backtest filter requests and browser receipts."""

from datetime import date
import math


RESULT_ACTIONS = frozenset({'set_result_filters', 'read_result_filters', 'select_liquidated_results'})
FILTER_FIELDS = {'metrics', 'period', 'from', 'to', 'scope', 'show', 'coins'}
SELECTION_COUNTS = {'selected', 'liquidated', 'selected_liquidated'}


METRICS = frozenset(('adg', 'adg_w_usd', 'gain', 'drawdown_worst',
    'drawdown_worst_w_usd', 'sharpe_ratio', 'sharpe_ratio_w_usd',
    'starting_balance', 'final_balance', 'final_equity', 'balance_equity_diff',
    'twe_long', 'twe_short', 'pos_long', 'pos_short'))


def validate_filter_patch(value, *, draft=False):
    """Reject malformed patches atomically, retaining unspecified filters."""
    if not isinstance(value, dict) or set(value) - FILTER_FIELDS:
        raise ValueError('Invalid result filters')
    result = dict(value)
    if 'coins' in value:
        if not isinstance(value['coins'], list) or len(value['coins']) > 32:
            raise ValueError('Use a list of up to 32 coins')
        coins = []
        for item in value['coins']:
            coin = item.strip().upper() if isinstance(item, str) else ''
            if not 1 <= len(coin) <= 64 or not all(c.isalnum() or c in '._:@$+-' for c in coin):
                raise ValueError('Invalid result coin')
            if coin not in coins:
                coins.append(coin)
        result['coins'] = coins
    for key, choices in (('period', ('all', '24h', '2d', '7d', 'custom')),
                         ('show', ('all', 'selected', 'liquidated')),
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
    if not isinstance(value, dict) or set(value) not in (keys, keys | SELECTION_COUNTS):
        raise ValueError('Invalid result filter receipt')
    # Earlier tabs and saved conversations may predate Show and Coins.
    if not isinstance(value['state'], dict) or not FILTER_FIELDS - {'show', 'coins'} <= value['state'].keys():
        raise ValueError('Invalid result filter state')
    # In-progress empty thresholds and reversed date ranges remain readable.
    validated = validate_filter_patch(value['state'], draft=True)
    for key in {'matched', 'loaded'} | (SELECTION_COUNTS & value.keys()):
        if type(value[key]) is not int or not 0 <= value[key] <= 2**53 - 1:
            raise ValueError('Invalid result filter counts')
    if value['matched'] > value['loaded'] or type(value['loading']) is not bool:
        raise ValueError('Invalid result filter counts')
    if 'selected' in value:
        overlap = value['selected_liquidated']
        if (overlap > min(value['selected'], value['liquidated'])
                or value['selected'] + value['liquidated'] - overlap > value['matched']):
            raise ValueError('Invalid result selection counts')
    if value['version'] not in ('v7', 'v8', 'v9', 'both'):
        raise ValueError('Invalid result filter version')
    for key in ('error', 'config', 'name'):
        if not isinstance(value[key], str) or len(value[key]) > 128 or any(ord(c) < 32 for c in value[key]):
            raise ValueError('Invalid result filter text')
    return dict(value, state=validated)
