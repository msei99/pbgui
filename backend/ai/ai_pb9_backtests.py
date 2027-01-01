"""Approval-gated PB9 training baselines and local experiments from managed results."""
from datetime import date
import copy
import math
import json
import re

from fastapi import HTTPException

SERVICE = "AIPB9Backtests"
MAX_VARIANTS = 20
MAX_DRAFTS = 12
_PARAMETER = re.compile(r"bot\.(global|long|short)\.(strategy|risk|entry_cooldown)(?:\.[a-z][a-z0-9_]*){1,6}")


def canonical_backtest_exchanges(values):
    """Share Market Data's venue aliases; callers retain native support and duplicate checks."""
    from api.market_data import _normalize_settings_exchange
    if not isinstance(values, list):
        return values
    return [_normalize_settings_exchange(value) if isinstance(value, str) else value for value in values]


def _lookup(node, keys):
    """Read a nested native value without creating missing overrides."""
    for key in keys:
        if not isinstance(node, dict):
            return None
        node = node.get(key)
    return node


def _number(value):
    """Exclude booleans, unrepresentable integers and nonfinite floats."""
    return (type(value) is int and abs(value) < 2**53) or (type(value) is float and math.isfinite(value))


def _variant(source, change, *, config_parameters=False, template=None):
    """Apply one edit or a group to an independent working copy."""
    if isinstance(change, dict) and set(change) == {'changes'}:
        edits = change['changes']
        if not isinstance(edits, list) or not 1 <= len(edits) <= 12:
            raise HTTPException(422, 'Specify 1–12 changes per variant')
        details = []
        config = source
        for edit in edits:
            if not isinstance(edit, dict) or set(edit) != {'path', 'value'}:
                raise HTTPException(422, 'Expected path and value')
            config, detail = _variant(config, edit, config_parameters=config_parameters, template=template)
            if any(row['path'] == detail['path']
                   or row['path'].startswith(detail['path'] + '.')
                   or detail['path'].startswith(row['path'] + '.') for row in details):
                raise HTTPException(422, 'Duplicate or overlapping variant path')
            details.append(detail)
        group = {'changes': details}
        if any('warning' in detail for detail in details):
            group['warning'] = 'Outside optimizer bounds'
        return config, group
    path = change.get('path') if isinstance(change, dict) else None
    if config_parameters:
        if not isinstance(change, dict) or set(change) != {'path', 'value'}:
            raise HTTPException(422, 'Expected path and value')
        from backend.ai.ai_config_parameters import replace_parameter
        config, detail = replace_parameter(source, path, change['value'], template=template)
        keys = detail['path'].split('.')
        bounds = _lookup(source, ['optimize', 'bounds', *keys[1:]]) if keys[0] == 'bot' else None
        if (_number(change['value']) and isinstance(bounds, list) and len(bounds) >= 2
                and all(map(_number, bounds[:2]))):
            detail['optimizer_bounds'] = bounds[:2]
            if not bounds[0] <= change['value'] <= bounds[1]:
                detail['warning'] = 'Outside optimizer bounds. Backtest only. Search bounds remain unchanged.'
        return config, detail
    if (not isinstance(path, str) or len(path) > 180 or not _PARAMETER.fullmatch(path)
            or set(change) != {'path', 'value'}):
        raise HTTPException(422, 'Specify an existing PB9 strategy, risk or entry cooldown path and value')
    keys = path.split('.')
    old, value = _lookup(source, keys), change['value']
    gate = (path.endswith('.strategy.trailing_martingale.entry.ema_gate_mode')
            and isinstance(old, str) and value in ('initial', 'all', 'reentry', 'disabled'))
    toggle = path.endswith('.risk.unstuck.enabled') and type(old) is type(value) is bool
    if not gate and not toggle and (not _number(old) or not _number(value)):
        raise HTTPException(422, f'{path} requires an existing numeric field or boolean risk.unstuck.enabled')
    if old == value:
        raise HTTPException(422, f'{path} needs a different value')
    config = copy.deepcopy(source)
    _lookup(config, keys[:-1])[keys[-1]] = value
    detail = {'path': path, 'before': old, 'after': value}
    bounds = _lookup(source, ['optimize', 'bounds', *keys[1:]])
    if not (gate or toggle) and isinstance(bounds, list) and len(bounds) >= 2 and all(map(_number, bounds[:2])):
        detail['optimizer_bounds'] = bounds[:2]
        if not bounds[0] <= value <= bounds[1]:
            detail['warning'] = 'Outside optimizer bounds. Backtest only. Search bounds remain unchanged.'
    return config, detail


def _same_bot(source, executed):
    """Compare native inherited policies without ignoring genuine changes."""
    if source.get('bot') == executed.get('bot'):
        return True
    from api import backtest_v9 as bt
    from backend.pb9.pb9_config import get_pb9_optimize_effective
    paths = bt._paths()
    other = {k: v for k, v in paths.items() if not k.startswith('pb9')}

    def resolve(bot):
        """Use the same native defaults and validate both bot layouts."""
        return get_pb9_optimize_effective(
            {**source, 'bot': bot}, paths['pb9dir'], paths['pb9venv'], other,
            cancel_event=bt.PB9CancelSignal())['effective']['bot']

    return resolve(source['bot']) == resolve(executed['bot'])


def _source(service, args):
    """Resolve a listed standalone result and preserve its executed policy."""
    resource = service._resource_uri(args['resource'], 'backtest', 'v9')
    item = service._resolve_listed_resource('backtest', 'v9', resource)
    return resource, item, _checked_source(item)


def _checked_source(item):
    """Only replay standalone authored inputs that match the actual result."""
    from api import backtest_v9 as bt
    directory = bt._result(item.get('path'))
    source = copy.deepcopy(bt._result_source(directory))
    source.pop('pbgui', None)
    executed = bt._result_config_view(bt._read(bt._safe(directory, 'config.json')))
    settings = source.get('backtest')
    if not isinstance(settings, dict) or not isinstance(executed.get('backtest'), dict):
        raise HTTPException(422, 'PB9 result has no matching backtest settings')
    if (settings.get('suite_enabled') or executed['backtest'].get('suite_enabled')
            or source.get('coin_overrides') != executed.get('coin_overrides') or not _same_bot(source, executed)
            or any(settings.get(key) != executed['backtest'].get(key)
                   for key in ('start_date', 'end_date', 'exchanges', 'starting_balance'))):
        raise HTTPException(422, 'Choose a single PB9 result whose authored settings match its executed config')
    return source


def prepare_drafts(service, owner, args):
    """Validate every source before publishing any private, temporary editor link."""
    from api import backtest_v9 as bt
    resources = args.get('resources')
    if (set(args) != {'version', 'resources', 'changes'} or args['version'] != 'v9'
            or not isinstance(resources, list) or not 1 <= len(resources) <= MAX_DRAFTS
            or not all(isinstance(item, str) for item in resources) or len(set(resources)) != len(resources)):
        raise HTTPException(422, 'Choose 1–12 distinct PB9 result resources')
    prepared, summaries = [], []
    cancel = bt.PB9CancelSignal()
    for resource in resources:
        uri, item, source = _source(service, {'resource': resource})
        config, detail = _variant(source, {'changes': args['changes']}, config_parameters=True,
                                  template=lambda: service._optimizer_api('v9').native.metadata())
        try:
            bt._native(copy.deepcopy(config), cancel)
        except bt.PB9ConfigError as exc:
            raise HTTPException(422, f'PB9 draft failed validation ({exc.error_codes[0]})') from exc
        settings = config['backtest']
        name = bt._name(item['config_name'])
        summaries.append({'resource': uri, **detail, **{key: settings.get(key)
                          for key in ('start_date', 'end_date', 'exchanges')}})
        prepared.append((config, name, ', '.join(settings['exchanges'])))
    links = [{'draft_id': bt.store_draft(('ai', owner), config), 'name': name[:96] + '_draft_' + uri[-8:],
              'exchanges': markets, 'resource': uri}
             for (config, name, markets), uri in zip(prepared, resources, strict=True)]
    return {'status': 'drafts_ready', 'drafts': summaries, 'expires_in_seconds': 600,
            'ui_action': {'type': 'chat.backtest_drafts', 'target': {'page_key': 'v9_backtest'},
                          'payload': {'drafts': links}}}


def prepare(service, args):
    """Validate all variants before offering a single path-free review."""
    from api import backtest_v9 as bt
    variants = args.get('variants')
    if (set(args) != {'resource', 'version', 'variants'} or args['version'] != 'v9'
            or not isinstance(variants, list) or not 1 <= len(variants) <= MAX_VARIANTS):
        raise HTTPException(422, f'Specify a PB9 result and 1 to {MAX_VARIANTS} independent variants')
    resource, item, source = _source(service, args)
    settings = source['backtest']
    seen, details = set(), []
    cancel = bt.PB9CancelSignal()
    for index, change in enumerate(variants, 1):
        config, detail = _variant(source, change, config_parameters=True,
                                  template=lambda: service._optimizer_api('v9').native.metadata())
        identity = json.dumps(sorted((row['path'], row['after']) for row in detail.get('changes', [detail])),
                              sort_keys=True, allow_nan=False)
        if identity in seen:
            raise HTTPException(422, 'Duplicate PB9 backtest variant')
        seen.add(identity)
        try:
            bt._native(config, cancel)
        except bt.PB9ConfigError as exc:
            raise HTTPException(422, f'PB9 variant {index} failed validation ({exc.error_codes[0]})') from exc
        detail['backtest'] = {key: copy.deepcopy(config['backtest'].get(key))
                              for key in ('start_date', 'end_date', 'exchanges', 'starting_balance')}
        details.append(detail)
    preview = {'action': 'queue_backtests', 'version': 'v9', 'name': 'PB9_variants',
               'source_resource': resource, 'source_name': bt._name(item['config_name']),
               'job_count': len(details), 'changed_count': sum(len(d.get('changes', [d])) for d in details), 'variants': details,
               'may_start_immediately': bt._queue_settings()['autostart'], 'compare_after_completion': True,
               **{key: settings.get(key) for key in ('start_date', 'end_date', 'exchanges', 'starting_balance')}}
    return {'version': 'v9', 'source': source, 'resource': resource, 'variants': variants}, preview


def describe_exchange_batch(payload, preview):
    """Bind a separate exchange to each standalone job and show the approved dates."""
    payload['per_exchange'] = preview['per_exchange'] = True
    periods = set()
    for item, row in zip(payload['candidates'], preview['candidates'], strict=True):
        period, = item['validation_periods']
        _dates(period)
        row.update(start_date=period['start_date'], end_date=period['end_date'])
        periods.add((row['start_date'], row['end_date']))
    summary = preview['changes'][0]['after']
    summary.update(per_exchange=True, suite_enabled=False)
    if len(periods) == 1:
        start, end = periods.pop()
        preview.update(start_date=start, end_date=end)
        summary.update(start_date=start, end_date=end)
    summary['sources'] = [f"{item['name']} ({item['start_date']} to {item['end_date']})"
                          for item in preview['candidates']]


def prepare_reruns(service, args):
    """Freeze completed PB9 results for one approved result-by-exchange batch."""
    from backend.ai.ai_capabilities import _MAX_PARETO_BACKTEST_JOBS
    from api import backtest_v9 as bt
    if (set(args) - {'version', 'resource', 'resources', 'start_date', 'end_date', 'exchanges'}
            or ('resource' in args) == ('resources' in args)
            or ('start_date' in args) != ('end_date' in args)):
        raise HTTPException(422, 'Choose resource or resources, exchanges and optionally both dates')
    resources = args.get('resources', [args.get('resource')])
    exchanges = args.get('exchanges')
    if (not isinstance(exchanges, list) or not 1 <= len(exchanges) <= 5
            or any(not isinstance(value, str) or not value.strip() for value in exchanges)):
        raise HTTPException(422, 'Select between 1 and 5 backtest exchanges')
    exchanges = canonical_backtest_exchanges(exchanges)
    if not isinstance(resources, list) or not 1 <= len(resources) * len(exchanges) <= _MAX_PARETO_BACKTEST_JOBS:
        raise HTTPException(422, 'Select results and exchanges for 1 to 1000 jobs')
    resources = [service._resource_uri(value, 'backtest', 'v9') for value in resources]
    if len(set(resources)) != len(resources) or len(set(exchanges)) != len(exchanges):
        raise HTTPException(422, 'Duplicate PB9 result or exchange')
    allowed = service._optimizer_api('v9').native.exchanges()['backtest']
    if any(exchange not in allowed for exchange in exchanges):
        raise HTTPException(422, 'Unsupported PB9 backtest exchange')
    # Resolve all opaque IDs from one bounded, current native result listing.
    listed = {service._virtual_uri('backtest', 'v9', str(row['path'])): row
              for row in service._native_backtest_results(limit=0)['results'] if row.get('path')}
    if not all(resource in listed for resource in resources):
        raise HTTPException(422, 'One or more PB9 results are no longer available')
    candidates = []
    for resource in resources:
        item = listed[resource]
        source = _checked_source(item)
        dates = args if 'start_date' in args else source['backtest']
        period = {'label': 'rerun', 'start_date': dates.get('start_date'), 'end_date': dates.get('end_date')}
        candidates.append({'resource': resource, 'name': bt._name(item.get('config_name')),
                           'config': source, 'validation_periods': [period]})
    jobs = len(candidates) * len(exchanges)
    payload = {'version': 'v9', 'kind': 'result_rerun', 'candidates': candidates,
               'exchanges': exchanges, 'validation_mode': 'rerun'}
    preview = {'version': 'v9', 'kind': 'result_rerun', 'action': 'queue_backtests', 'name': 'PB9_reruns',
               'candidates': [{'resource': item['resource'], 'name': item['name']} for item in candidates],
               'exchanges': exchanges, 'validation_mode': 'rerun', 'job_count': jobs, 'changed_count': jobs,
               'may_start_immediately': bool(bt._queue_settings().get('autostart')), 'compare_after_completion': jobs >= 2,
               'changes': [{'path': 'backtests', 'kind': 'added', 'after': {
                   'results': len(candidates), 'exchanges': exchanges, 'jobs': jobs, 'strategy_parameters': 'Unchanged'}}]}
    describe_exchange_batch(payload, preview)
    validate_batch(payload, jobs)
    return payload, preview


def _batch_jobs(payload):
    """Expand the reviewed PB9 snapshots identically for validation and local enqueue."""
    from backend.ai.ai_capabilities import _standalone_validation_config
    mode = payload['validation_mode']
    for index, item in enumerate(payload['candidates'], 1):
        if item.get('override_configs'):
            raise HTTPException(422, 'PB9 Pareto backtests require self-contained native overrides')
        stem = re.sub(r'[^A-Za-z0-9_.-]+', '_', item['name']).strip('._-')[:64] or 'pareto'
        prefix = f'bt_{index}_{stem}'
        if mode in ('configured', 'configured_and_holdout_and_full_timerange'):
            for exchange in payload['exchanges']:
                config = copy.deepcopy(item['config'])
                config['backtest']['exchanges'] = [exchange]
                yield f'{prefix}_{exchange}', config, {'candidate': item['name'], 'exchange': exchange}
        for number, period in enumerate(item.get('validation_periods', []), 1):
            label = re.sub(r'[^A-Za-z0-9_.-]+', '_', period['label']).strip('._-')[:32] or 'validation'
            targets = payload['exchanges'] if payload.get('per_exchange') else [None]
            for exchange in targets:
                name = f'{prefix}_{number}_{label}' + (f'_{exchange}' if exchange else '')
                config = _standalone_validation_config(item['config'], period, name)
                detail = {'candidate': item['name'], 'validation': label}
                if exchange:
                    config['backtest']['exchanges'] = [exchange]
                    detail.update(exchange=exchange, resource=item['resource'])
                detail['exchanges'] = list(config['backtest'].get('exchanges') or [])
                yield name, config, detail


def validate_batch(payload, expected):
    """Fail before approval if any selected native backtest cannot be prepared."""
    from api import backtest_v9 as bt
    cancel = bt.PB9CancelSignal()
    count = 0
    for count, (name, config, _) in enumerate(_batch_jobs(payload), 1):
        bt._name(name)
        try:
            bt._native(config, cancel)
        except bt.PB9ConfigError as exc:
            raise HTTPException(422, f'PB9 backtest job {count} failed validation ({exc.error_codes[0]})') from exc
    if not count or count != expected:
        raise HTTPException(422, 'PB9 backtest job count changed during validation')


def execute(proposal):
    """Replay the approved batch using a stable operation ID per native queue job."""
    from api import backtest_v9 as bt
    payload = proposal.config
    queued = []
    cancel = bt.PB9CancelSignal()
    if payload.get('kind') in ('pareto', 'result_rerun'):
        for index, (name, config, detail) in enumerate(_batch_jobs(payload), 1):
            response = bt._enqueue({'name': name, 'config': config,
                                    'operation_id': f'ai_{proposal.id}_{payload["kind"]}_{index}'}, cancel)
            queued.append({'filename': response['filename'], **detail})
        return {'proposal_id': proposal.id, 'status': 'executed', 'action': 'queue_backtests',
                'version': 'v9', 'kind': payload['kind'], 'queued': queued,
                'queued_count': len(queued), 'compare_after_completion': len(queued) >= 2}
    if payload.get('kind') == 'training_baseline':
        response = bt._enqueue({'name': f'ai_train_{proposal.id[:12]}', 'config': payload['source'],
                                'operation_id': f'ai_{proposal.id}_train'}, cancel)
        return {'proposal_id': proposal.id, 'status': 'executed', 'action': 'queue_backtests',
                'version': 'v9', 'kind': 'training_baseline', 'job_id': response['filename'],
                'queued_count': 1, 'compare_after_completion': False}
    bodies, changes = [], []
    for index, change in enumerate(payload['variants'], 1):
        config, detail = _variant(payload['source'], change, config_parameters=True,
                                  template=lambda: service._optimizer_api('v9').native.metadata())
        label = detail.get('path', 'group').split('.')[-1][:60]
        name = f'ai_{proposal.id[:12]}_{index:02d}_{label}'
        bodies.append({'name': name, 'config': config, 'operation_id': f'ai_{proposal.id}_{index}'})
        changes.append(change)
    for body, change, response in zip(bodies, changes, bt._enqueue_batch(bodies, cancel), strict=True):
        queued.append({'candidate': body['name'], 'filename': response['filename'], **change})
    return {'proposal_id': proposal.id, 'status': 'executed', 'action': 'queue_backtests',
            'version': 'v9', 'source_resource': payload['resource'], 'queued': queued,
            'queued_count': len(queued), 'compare_after_completion': True}


def _dates(row):
    """Require explicit inclusive calendar dates."""
    try:
        start, end = (date.fromisoformat(row[key]) for key in ('start_date', 'end_date'))
        if start <= end and (start.isoformat(), end.isoformat()) == (row['start_date'], row['end_date']):
            return start, end
    except (ValueError, TypeError, KeyError):
        pass
    raise HTTPException(422, 'Expected an explicit PB9 date range')


def _training_windows(config, settings):
    """Accept date-only training scenarios, never user reports or scenario overrides."""
    suite = config.get('backtest', {})
    rows = suite.get('scenarios')
    holdouts = config.get('pbgui', {}).get('scenario_template', {}).get('holdout_scenarios', [])
    if (suite.get('suite_enabled') is not True or not isinstance(rows, list)
            or not 1 <= len(rows) <= 48 or not isinstance(holdouts, list)):
        raise HTTPException(422, 'Choose a saved PB9 optimizer training suite')
    excluded = [_dates(row) for row in holdouts]
    first, last = _dates(settings)
    seen = set()
    for row in rows:
        if (not isinstance(row, dict) or set(row) != {'label', 'start_date', 'end_date'}
                or not isinstance(row['label'], str) or not re.fullmatch(r'train_[A-Za-z0-9_-]{1,60}', row['label'])
                or row['label'] in seen):
            raise HTTPException(422, 'Expected unique train_ windows with dates only')
        seen.add(row['label'])
        start, end = _dates(row)
        if start < first or end > last or any(start <= b and a <= end for a, b in excluded):
            raise HTTPException(422, 'Training window outside result dates or overlapping a holdout')
    return copy.deepcopy(rows)


def prepare_training(service, args):
    """Snapshot the baseline and only the optimizer training calendar for review."""
    from api import backtest_v9 as bt
    required = {'resource', 'version', 'optimizer_name'}
    optional = {'drawdown_margin', 'drawdown_cap'}
    if set(args) not in (required, required | optional) or args['version'] != 'v9':
        raise HTTPException(422, 'Specify a PB9 result, optimizer and optionally both drawdown fractions')
    rule = {key: args[key] for key in optional if key in args}
    if rule and (not all(_number(v) and 0 <= v <= 1 for v in rule.values()) or not rule['drawdown_cap']):
        raise HTTPException(422, 'Use fractional drawdown values and a positive cap')
    resource, item, source = _source(service, args)
    name = service._name(args['optimizer_name'])
    optimizer = service._optimizer_config_payload('v9', name)['config']
    settings = source['backtest']
    windows = _training_windows(optimizer, settings)
    settings.update(suite_enabled=True, scenarios=windows, start_date=min(w['start_date'] for w in windows),
                    end_date=max(w['end_date'] for w in windows))
    try:
        bt._native(source, bt.PB9CancelSignal())
    except bt.PB9ConfigError as exc:
        raise HTTPException(422, f'PB9 training suite failed validation ({exc.error_codes[0]})') from exc
    payload = {'version': 'v9', 'kind': 'training_baseline', 'source': source, 'resource': resource,
               'optimizer_name': name, **rule}
    preview = {'action': 'queue_backtests', 'name': 'PB9_training', 'version': 'v9', 'kind': 'training_baseline',
               'source_resource': resource, 'source_name': bt._name(item['config_name']), 'optimizer_name': name,
               'training_windows': windows, 'job_count': 1, 'compare_after_completion': False,
               'may_start_immediately': bt._queue_settings()['autostart'], **rule,
               **{key: settings.get(key) for key in ('start_date', 'end_date', 'exchanges', 'starting_balance')}}
    return payload, preview


def _training_metrics(summary, payload):
    """Reduce complete training data only. No optimizer settings are changed."""
    windows = payload['source']['backtest']['scenarios']
    labels = [w['label'] for w in windows]
    metrics = _lookup(summary, ['suite_metrics', 'metrics'])
    if _lookup(summary, ['meta', 'scenarios']) != labels:
        raise HTTPException(409, 'PB9 suite does not match approved training windows')
    rows = copy.deepcopy(windows)
    worst = {}
    for key in ('backtest_completion_fraction', 'drawdown_max_fraction_strategy_equity',
                'cagr_fraction_strategy_equity', 'fills_gap_max_days', 'fills_gap_time_weighted_mean_hours',
                'ulcer_index_fraction_strategy_equity', 'peak_recovery_max_days_strategy_equity'):
        values = _lookup(metrics, [key, 'scenarios'])
        if (not isinstance(values, dict) or set(values) != set(labels) or not all(map(_number, values.values()))
                or (key == 'backtest_completion_fraction' and any(v != 1 for v in values.values()))
                or (key == 'drawdown_max_fraction_strategy_equity' and min(values.values()) < 0)):
            raise HTTPException(409, f'Incomplete or invalid PB9 training evidence for {key}')
        for row in rows:
            row[key] = values[row['label']]
        reduce = min if key in ('backtest_completion_fraction', 'cagr_fraction_strategy_equity') else max
        worst[key] = reduce(values.values())
    report = {'windows': rows, 'worst': worst}
    if 'drawdown_cap' in payload:
        for row in rows:
            row['suggested_drawdown_limit'] = min(
                payload['drawdown_cap'], row['drawdown_max_fraction_strategy_equity'] + payload['drawdown_margin'])
        report['suggested_common_drawdown_limit'] = max(row['suggested_drawdown_limit'] for row in rows)
    return report


def training_report(proposal):
    """Restrict suite reads to the single job produced by the approved operation."""
    from api import backtest_v9 as bt
    job = proposal.result['job_id']
    name = f'ai_train_{proposal.id[:12]}'
    item = bt._read(bt._job_path(job))
    if (item.get('operation_id') != f'ai_{proposal.id}_train' or item.get('name') != name
            or _lookup(item, ['config_snapshot', 'backtest', 'scenarios']) != proposal.config['source']['backtest']['scenarios']):
        raise HTTPException(409, 'PB9 training job no longer matches its approval')
    status = bt._job_status(job)[0]
    result = {'job_id': job, 'status': status}
    if status == 'queued':
        result['autostart'] = bt._queue_settings()['autostart']
    if status == 'complete':
        root = bt._safe(bt._root('results'), name, job, 'suite_runs')
        summaries = list(root.glob('*/suite_summary.json'))
        if len(summaries) != 1:
            raise HTTPException(409, 'Expected one completed PB9 training suite summary')
        path = bt._safe(root, summaries[0].parent.name, 'suite_summary.json')
        result.update(_training_metrics(bt._read(path, limit=8 * 1024 * 1024), proposal.config))
    return result
