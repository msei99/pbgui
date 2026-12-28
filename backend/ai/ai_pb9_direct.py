"""One explicit chat command runs one bounded set of local PB9 result edits."""
import copy
import json
import math
import re
import time

from fastapi import HTTPException

from backend.core.logging_helpers import human_log as _log

SERVICE = "AIChat"
KIND = "direct_backtest"


def command(message):
    """Recognize only imperative user commands, never model replies or quoted questions."""
    text = message.casefold().strip().rstrip('.!')
    if re.fullmatch(r'(?:bitte )?(?:teste beide|teste die entwürfe|test both|test the drafts)', text):
        return 'pair' if text.endswith(('beide', 'both')) else 'drafts'
    if (re.match(r'^(?:bitte )?(?:teste direkt|backtest direkt|run local backtests?)[: ,]+\S', text)
            and not re.search(r'[?\n]|\b(?:nicht|nichts|kein\w*|nur vorbereiten|entw[uü]rf\w*|'
                              r'freigabe|no|not|never|don.t|drafts?|approval|vast|cloud|live)\b', text)):
        return 'new'
    return None


def submit(owner, action, pair=False):
    """Validate the complete owner-bound batch before the first idempotent native enqueue."""
    from api import backtest_v9 as bt
    from backend.ai.ai_pb9_backtests import MAX_VARIANTS
    key = action['action_id']
    links = action['payload']['drafts']
    if (not re.fullmatch('[0-9a-f]{32}', key) or not 1 <= len(links) <= MAX_VARIANTS
            or pair and len(links) != 2 or len({x['draft_id'] for x in links}) != len(links)):
        raise HTTPException(422, 'No matching PB9 draft batch')
    resources = [link.get('resource') for link in links]
    if not all(isinstance(uri, str) and re.fullmatch(r'pbgui://backtest/v9/[a-f0-9]{32}', uri) for uri in resources):
        raise HTTPException(422, 'Missing PB9 source result')
    configs = []
    with bt._LOCK:
        for link in links:
            value = bt._drafts.get(link['draft_id'])
            if not value or value['owner'] != ('ai', owner) or time.monotonic() - value['created'] > 600:
                raise HTTPException(404, 'PB9 drafts expired or unavailable')
            configs.append(copy.deepcopy(value['config']))
    cancel = bt.PB9CancelSignal()
    for config in configs:
        if config['backtest'].get('suite_enabled'):
            raise HTTPException(422, 'Only standalone local PB9 backtests are supported')
        bt._native(config, cancel)
    watch = dict(kind=KIND, version='v9', created=time.time(), ids=[], expected=len(configs),
                 manual=not bt._queue_settings()['autostart'], sources=resources)
    for i, config in enumerate(configs):
        try:
            job = bt._enqueue({'name': f'ai_{key[:12]}_test_{i+1}', 'config': config,
                               'operation_id': f'ai_{key}_direct_{i}'}, cancel)
            watch['ids'].append(job['filename'])
        except Exception as exc:
            _log(SERVICE, f'Local PB9 submission interrupted at job {i+1}: {type(exc).__name__}', level='ERROR')
            if not watch['ids']:
                raise
            break
    return watch


def _summary(bt, job, row):
    """Read only the single result produced by this exact native job."""
    root = bt._safe(bt._root('results'), bt._name(row['name']), job)
    files = list(root.glob('*/*/analysis.json'))
    if len(files) != 1:
        raise ValueError('Missing or ambiguous PB9 result')
    directory = bt._safe(root, *files[0].parent.relative_to(root).parts)
    analysis = bt._read(bt._safe(directory, 'analysis.json'))
    settings = row['config_snapshot']['backtest']
    _, _, equity = bt._equity_arrays(directory)
    numbers = dict(end_equity=float(equity[-1]), starting_balance=settings['starting_balance'],
                   drawdown=analysis['drawdown_max_fraction_strategy_equity'],
                   recovery_days=analysis.get('peak_recovery_max_days_strategy_equity'),
                   sharpe=analysis.get('sharpe_ratio_strategy_equity'))
    return {k: value for k, value in numbers.items() if type(value) in (float, int) and math.isfinite(value)} | {
        'liquidated': analysis.get('liquidated') if type(analysis.get('liquidated')) is bool else None}


def completion(key, item):
    """Follow only these jobs, respecting shared slots even in manual queue mode."""
    from api import backtest_v9 as bt
    rows, completed = [], []
    waiting = False
    for i, job in enumerate(item['ids']):
        result = {'job': job, 'source_resource': item['sources'][i]}
        rows.append(result)
        if job in item.get('blocked', []):
            result['status'] = 'unconfirmed'
            continue
        try:
            row = bt._read(bt._job_path(job))
            name = f'ai_{key[:12]}_test_{i+1}'
            if (row.get('operation_id') != f'ai_{key}_direct_{i}' or row.get('name') != name
                    or row.get('filename') != job or row.get('loop_id')):
                raise ValueError('PB9 job identity mismatch')
            result['name'] = name
            settings = row['config_snapshot']['backtest']
            result['exchanges'] = [e for e in settings['exchanges'] if re.fullmatch('[a-z0-9_-]{1,40}', e)]
            status = bt._job_status(job)[0]
            if status == 'queued' and item['manual'] and not row.get('started_at') and not bt._queue_settings()['autostart']:
                try:
                    bt._start(job, bt.PB9CancelSignal())
                except bt._QueueCapacityUnavailable:
                    pass
                except HTTPException:
                    if bt._job_status(job)[0] == 'queued':
                        raise
            if status in ('running', 'queued'):
                waiting = True
                continue
            result['status'] = status if status in ('complete', 'stopped', 'error') else 'unconfirmed'
            if status == 'complete':
                completed.append((result, row))
        except (HTTPException, OSError, ValueError, KeyError, TypeError, bt.PB9ConfigError) as exc:
            _log(SERVICE, f'Local PB9 job {job} unavailable: {type(exc).__name__}', level='WARNING')
            result['status'] = 'unconfirmed'
            item.setdefault('blocked', []).append(job)
    if waiting:
        return None
    for result, row in completed:
        try:
            result.update(_summary(bt, result['job'], row))
        except (HTTPException, OSError, ValueError, KeyError, TypeError, IndexError) as exc:
            _log(SERVICE, f'Local PB9 metrics unavailable: {type(exc).__name__}', level='WARNING')
            result['status'] = 'metrics_unavailable'
    return ('PBGui local PB9 tests finished. Report only the measured results in the user’s language. '
            'Compare each job to its source_resource via get_backtest_projection. State failures and missing jobs. '
            'Do not open pages, start or propose more work, or ask for input. '
            + json.dumps(dict(expected=item['expected'], jobs=rows), allow_nan=False))
