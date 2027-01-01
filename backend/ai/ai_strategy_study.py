"""One approved, bounded local PB9 study per durable AI proposal."""
import copy
import re
from backend.ai import ai_migration
import json
import time

from fastapi import HTTPException
from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log

from backend.ai import ai_pb9_backtests as variants
from backend.ai import ai_strategy_advisor as advisor
from backend.ai.ai_strategy_metrics import WINDOWS, InvalidResult, compare, metrics

SERVICE = 'AIChat'
KIND = 'strategy_study'
MAX_IDLE = 7 * 86400


def _active(policy):
    """Ignore inactive sides, including enabled policies with zero position slots."""
    risk = policy.get('risk', {})
    return (policy.get('enabled', True) and risk.get('max_positions', 1) > 0
            and risk.get('total_wallet_exposure_limit_ratio', 1) > 0)


def _sparse_changes(base, updated):
    """Emit only changed strategy leaves for inline PB9 overrides."""
    return {k: _sparse_changes(base[k], v) if isinstance(v, dict) else v
            for k, v in updated.items() if base.get(k) != v}


def _grid_seed(policy, old):
    """Use the same PB9 approximation for global and per-coin grids."""
    entry, close = old['entry'], old['close']
    tm = policy['strategy']['trailing_martingale']
    tm['log_range_ema_span_1h_candles'] = entry['volatility_ema_span_hours']
    for block in (tm['entry'], tm['close']):
        for key in block:
            if key.endswith('_slope') or key == 'retracement_base':
                block[key] = 0
    qty, spacing = entry['initial_qty_pct'], entry['grid_spacing_pct']
    fraction = min(1, max(.01, 1 + entry['trailing_grid_ratio']) * 1.01)
    tm['entry'].update(
        ema_gate_mode='initial', ema_span_0_minutes=old['ema_span_0'], ema_span_1_minutes=old['ema_span_1'],
        reentry_qty_multiplier=entry['grid_double_down_factor'], initial_qty_fraction=qty,
        initial_ema_distance_fraction=entry['initial_ema_dist'], threshold_base=spacing,
        threshold_log_range_1h_slope=spacing * entry['grid_spacing_volatility_weight'],
        threshold_exposure_ratio_slope=spacing * entry['grid_spacing_we_weight'] / fraction)
    markup = round(close['grid_markup_start'], 4)
    tm['close'].update(qty_fraction=qty, threshold_base=markup + .03 * qty,
                       threshold_exposure_ratio_slope=-.03)
    return qty, markup


def _migrate(document):
    """Use native migration, explicitly approximating only the retired grid strategy."""
    from api import backtest_v9 as bt
    from backend.pb8.pb8_config import get_pb8_template_config
    from backend.pb9.pb9_config import migrate_pb8_config_to_pb9
    doc = copy.deepcopy(document)
    for side in ('long', 'short'):
        risk = doc.get('bot', {}).get(side, {}).get('risk', {})
        for prefix in ('position_exposure_enforcer', 'total_exposure_enforcer'):
            if risk.get(prefix + '_enabled') is False and risk.get(prefix + '_threshold') == 0:
                risk[prefix + '_threshold'] = 1.0
    grid = doc['live']['strategy_kind'] == 'trailing_grid_v7'
    kind = 'trailing_martingale'
    if grid:
        overrides = doc.get('coin_overrides') or {}
        if any(not patch for patch in overrides.values()):
            raise HTTPException(422, 'Empty coin override in grid migration')
        grid_patches = {}
        for coin, patch in overrides.items():
            for side, changes in patch.get('bot', {}).items():
                if 'strategy' in changes:
                    strategy = changes.pop('strategy')
                    if set(strategy) != {'trailing_grid_v7'}:
                        raise HTTPException(422, 'Unexpected coin strategy in grid migration')
                    grid_patches[coin, side] = strategy['trailing_grid_v7']
                risk = changes.get('risk', {})
                if risk.get('position_exposure_enforcer_threshold') == 0:
                    risk.pop('position_exposure_enforcer_threshold')
                    risk['position_exposure_enforcer_enabled'] = False
            if 'bot' in patch:
                patch['bot'] = {side: values for side, values in patch['bot'].items() if values}
                if not patch['bot']:
                    patch.pop('bot')
        if overrides:
            doc['coin_overrides'] = {coin: patch for coin, patch in overrides.items() if patch}
        template = get_pb8_template_config()
        doc['live']['strategy_kind'] = kind
        for side in ('long', 'short'):
            for tree, defaults in ((doc['bot'], template['bot']),
                                   (doc['optimize']['bounds'], template['optimize']['bounds'])):
                tree[side]['strategy'] = {kind: defaults[side]['strategy'][kind]}
        opt = doc['optimize']
        # A backtest seed never runs the optimizer. Omit only retired optimizer metrics.
        if isinstance(opt.get('limits'), list):
            opt['limits'] = [limit for limit in opt['limits'] if not (
                isinstance(limit, dict) and limit.get('metric') == 'equity_balance_diff_mean')]
        opt['enable_overrides'] = [v for v in opt.get('enable_overrides', []) if v != 'backward_tp_grid']
    paths = bt._paths()
    migration = migrate_pb8_config_to_pb9(
        {'config': doc, 'files': {}}, paths['pb9dir'], paths['pb9venv'],
        {k: v for k, v in paths.items() if not k.startswith('pb9')},
        cancel_event=bt.PB9CancelSignal())['migration']
    if migration['status'] != 'ready':
        raise HTTPException(422, 'PB9 migration requires manual review')
    source = migration['config']
    anchors = [{}, {}, {}]
    if grid:
        for side in ('long', 'short'):
            policy = source['bot'][side]
            if not _active(policy):
                continue
            old = document['bot'][side]['strategy']['trailing_grid_v7']
            close = old['close']
            qty, markup = _grid_seed(policy, old)
            prefix = f'bot.{side}.strategy.{kind}.close.'
            for point, slope, size in zip(anchors, (.032, .032, .07), (qty, close['trailing_qty_pct'], qty)):
                point[prefix + 'threshold_base'] = markup + slope * qty
                point[prefix + 'threshold_exposure_ratio_slope'] = -slope
                if size != qty:
                    point[prefix + 'qty_fraction'] = size
        for (coin, side), patch in grid_patches.items():
            old = copy.deepcopy(document['bot'][side]['strategy']['trailing_grid_v7'])
            for key, value in patch.items():
                if isinstance(value, dict):
                    old[key].update(value)
                else:
                    old[key] = value
            base = source['bot'][side]
            adjusted = copy.deepcopy(base)
            _grid_seed(adjusted, old)
            delta = _sparse_changes(base['strategy'], adjusted['strategy'])
            if delta:
                target = source.setdefault('coin_overrides', {}).setdefault(coin, {}).setdefault('bot', {})
                target.setdefault(side, {})['strategy'] = delta
    return source, anchors if grid else []


def _config(source, point):
    """Apply only approved strategy edits, keeping all other settings unchanged."""
    if not point:
        return copy.deepcopy(source)
    changes = [{'path': k, 'value': v} for k, v in point.items()]
    return variants._variant(source, {'changes': changes})[0]


def prepare(service, args, *, migration=None):
    """Freeze reference and validated search anchors before the user reviews the study."""
    from api import backtest_v8 as v8, backtest_v9 as bt, pb9_migration
    version, limit, save = args.get('version'), args.get('max_backtests'), args.get('save_top', 0)
    custom = args.get('variants', [])
    focus = args.get('focus_days', 60)
    if (type(focus) is not int or focus not in WINDOWS
            or set(args) - {'version', 'resource', 'max_backtests', 'save_top', 'variants', 'focus_days', 'exchange'}
            or version not in ('v8', 'v9') or type(limit) is not int or not 1 <= limit <= 20
            or type(save) is not int or not 0 <= save <= min(3, limit)
            or not isinstance(custom, list) or len(custom) > min(4, limit)):
        raise HTTPException(422, 'Choose 1–20 local backtests, up to four anchors and up to three saves')
    if 'exchange' in args and (version != 'v9' or migration is not None):
        raise HTTPException(422, 'Only a native PB9 result can select a study exchange')
    if migration is not None:
        document, name, reference = migration
        resource, item = args['resource'], {'config_name': name}
        source, defaults = _migrate(document)
        if limit > 1 and not defaults and not advisor.selection():
            raise HTTPException(422, 'Follow-up variants need an adaptive AI model for this strategy. '
                                     'Select a connected AI model in PBGui AI or set Max. variants to 1.')
    elif version == 'v8':
        resource = service._resource_uri(args['resource'], 'backtest', version)
        item = service._resolve_listed_resource('backtest', version, resource)
        directory = v8._resolve_result_dir(item['path'], allow_archives=False, allow_legacy=False)
        document = pb9_migration._clean(v8._read_json(v8._resolve_result_file(directory, 'config.json')))
        if document.get('backtest', {}).get('suite_enabled'):
            raise HTTPException(422, 'Choose a standalone PB8 result')
        source, defaults = _migrate(document)
    else:
        resource, item, source = variants._source(service, args)
        directory, defaults = bt._result(item['path']), []
    settings = source['backtest']
    new_reference = False
    if 'exchange' in args:
        exchange = args['exchange']
        if (not isinstance(exchange, str) or not exchange.strip()
                or exchange.strip().lower() not in service._optimizer_api('v9').native.exchanges()['backtest']):
            raise HTTPException(422, 'Choose a supported PB9 backtest exchange')
        target = [exchange.strip().lower()]
        if settings.get('exchanges') != target:
            if limit < 2 or max(save, len(custom)) >= limit:
                raise HTTPException(422, 'Reserve one backtest for the target exchange baseline and at least one variant')
            new_reference = True
            limit -= 1
            source = copy.deepcopy(source)
            settings = source['backtest']
            settings['exchanges'] = target
    if settings.get('suite_enabled') or len(settings['exchanges']) != 1:
        raise HTTPException(422, 'Choose one standalone, single-exchange result')
    seeds = [{}] if version == 'v8' else []
    if custom:
        for change in custom:
            _, detail = variants._variant(source, change)
            point = {d['path']: d['after'] for d in detail.get('changes', [detail])}
            if any('.strategy.' not in path for path in point) or point in seeds:
                raise HTTPException(422, 'Choose distinct strategy-only anchors')
            seeds.append(point)
    else:
        seeds.extend(defaults[:limit-1])
    fields = sorted(set().union(*seeds))
    if not seeds or len(seeds) > limit or len(fields) > 12 or (limit > 1 and not fields and not (migration and advisor.selection())):
        raise HTTPException(422, 'Supply distinct strategy variants within the budget, at most 12 paths in total')
    cancel = bt.PB9CancelSignal()
    source, runtime = bt._native(source, cancel)
    for point in seeds:
        if point:
            bt._native(_config(source, point), cancel)
    if any(path.split('.')[1] in ('long', 'short') and not _active(source['bot'][path.split('.')[1]])
           for path in fields):
        raise HTTPException(422, 'Choose parameters on active sides only')
    objective = 'match' if version == 'v8' else 'improve'
    payload = dict(version='v9', kind=KIND, resource=resource, source=source, seeds=seeds,
                   objective=objective, max_backtests=limit, save_top=save, commit=runtime['commit'],
                   reference=reference if migration else (None if new_reference else metrics(directory, version)))
    preview = dict(action='queue_backtests', kind=KIND, version='v9', name='PB9_study',
                   source_resource=resource, source_name=name if migration else bt._name(item['config_name']), source_version=version,
                   objective=objective, max_backtests=limit, save_top=save, anchors=seeds,
                   original_values={k: variants._lookup(source, k.split('.')) for k in fields},
                   method='Local CPU. Interpolate reviewed strategy values only. Save new backtest configs only.',
                   approximation=bool(defaults), may_start_immediately=bt._queue_settings()['autostart'],
                   **{k: settings.get(k) for k in ('start_date', 'end_date', 'exchanges', 'starting_balance')})
    preview['portfolio_hsl'] = variants._lookup(source, ['bot', 'portfolio', 'risk', 'hsl'])
    if new_reference:
        payload['target_reference'] = True
        preview.update(target_reference=True, total_jobs=limit + 1)
    preview['sides'] = {}
    for side in ('long', 'short'):
        policy = source['bot'].get(side)
        if policy and _active(policy):
            preview['sides'][side] = {k: policy.get('risk', {}).get(k) for k in
                                      ('max_positions', 'total_wallet_exposure_limit_ratio', 'hsl')}
    if defaults:
        preview['mapping'] = 'trailing_grid_v7 to trailing_martingale. Grid and trailing behavior differ.'
        preview['approximate_strategy'] = {s: source['bot'][s]['strategy'] for s in ('long','short')
                                           if _active(source['bot'][s])}
    selected = advisor.selection()
    if selected and limit > len(seeds):
        params = advisor.parameters(source, _active)
        if not params:
            raise HTTPException(422, 'No numeric strategy parameters available')
        if 'provider' in selected:
            from backend.ai.ai_strategy_transport import validate_selection
            try:
                validate_selection(selected)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from None
        payload['advisor'] = dict(**selected, parameters=params, focus_days=focus,
                                  max_calls=(limit-len(seeds)+3)//4)
        if version == 'v8':
            payload['advisor']['reference_parameters'] = advisor.parameters(document, ai_migration.side_active)
        preview['advisor'] = payload['advisor']
        preview['method'] = ('Local CPU. The reviewed model receives performance and fill summaries between rounds. '
                             'It may vary any listed numeric strategy field beyond initial values. '
                             'Native validation required. Risk settings and execution stay fixed.')
    return payload, preview


def _next(payload, trials):
    """Refine around the best completed point within the reviewed numeric intervals."""
    source = payload['source']
    ranked = sorted((row for row in trials if 'comparison' in row), key=lambda row: row['comparison']['score'])
    if not ranked:
        return []
    best = ranked[0]['point']
    seen = [row['point'] for row in trials]
    batch = []
    for fraction in (.5, .25, .75):
        for other in [*(row['point'] for row in ranked[1:]), {}]:
            point = {}
            for path in sorted(best.keys() | other.keys()):
                old = variants._lookup(source, path.split('.'))
                a, b = best.get(path, old), other.get(path, old)
                value = a if isinstance(a, str) else a + (b - a) * fraction
                if type(old) is int and type(a) is int and type(b) is int:
                    value = round(value)
                if value != old:
                    point[path] = value
            if point and point not in seen and point not in batch:
                batch.append(point)
                if len(batch) >= min(4, payload['max_backtests'] - len(trials)):
                    return batch
    return batch


def _path(service, proposal):
    """Keep private study state alongside its owned approval."""
    return service._owner_path(service.proposal_root, proposal.owner, proposal.id).with_suffix('.study')


def _name(proposal, index, market=None):
    """Derive a unique create-only backtest name without using model input."""
    options = proposal.config.get('migration')
    if options:
        stem = re.sub('[^A-Za-z0-9_-]', '_', options['source_name']).strip('_-')[:72] or 'migration'
        version = proposal.config['version'] if index else options['source_version']
        suffix = f'{index:02d}' if index else 'reference'
        return f'{stem}_{version}_AI_{proposal.id[:12]}_{suffix}' + (f'_{market}' if market else '')
    return f'ai_study_{proposal.id[:12]}_{index:02d}'


def _checkpoint(service, path, state):
    """Persist one step. Every durable change restarts the inactivity deadline."""
    state['progress'] = time.time()
    service._write_private_json(path, state)


def _settled(entry):
    """A result is either compared or disqualified, never both."""
    return 'comparison' in entry or 'invalid' in entry


def _publish(service, proposal, state, path):
    """Replay an interrupted batch using stable queue operation identifiers."""
    from api import backtest_v9 as bt
    payload = proposal.config
    cancel = bt.PB9CancelSignal()
    service.require_action_context(proposal.owner, proposal.conversation_id)
    options = payload.get('migration', {})
    markets = options.get('markets', [])
    if payload['version'] == 'v9' and bt._runtime(cancel)[0]['commit'] != payload['commit']:
        raise HTTPException(409, 'PB9 changed since review')
    if payload.get('target_reference') and 'reference' not in state:
        # No variants until the unchanged strategy has a verified target-market result.
        if 'reference_job' not in state:
            body = dict(name=_name(proposal, 0), config=copy.deepcopy(payload['source']),
                        operation_id=f'ai_{proposal.id}_study_0')
            state['reference_job'] = bt._enqueue(body, cancel)['filename']
            _checkpoint(service, path, state)
        return
    for market in markets:
        jobs = state.setdefault('reference_jobs', {})
        if market not in jobs:
            jobs[market] = ai_migration.enqueue(proposal, options['source_version'], _name(proposal, 0, market),
                ai_migration.market_config(payload, payload['reference_config'], market), market)
            _checkpoint(service, path, state)
    for i, row in enumerate(state['trials'], 1):
        if 'rejected' in row:
            continue
        for market in markets or [None]:
            entry = row.setdefault('markets', {}).setdefault(market, {}) if market else row
            if 'job' in entry:
                continue
            config = _config(payload['source'], row['point'])
            if market:
                config = ai_migration.market_config(payload, config, market)
            name = _name(proposal, i, market)
            if payload['version'] == 'v8':
                entry['job'] = ai_migration.enqueue(proposal, 'v8', name, config, market)
            else:
                operation = f'ai_{ai_migration.market_id(proposal, market)}_study_{i}'
                entry['job'] = bt._enqueue(dict(name=name, config=config, operation_id=operation), cancel)['filename']
            _checkpoint(service, path, state)


def _jobs(payload, state):
    """Flatten target receipts in approved exchange order, independent of JSON key ordering.

    Natively rejected points never get a job. Reviewed first-round points cannot be rejected.
    """
    markets = payload.get('migration', {}).get('markets')
    rows = [row for row in state['trials'] if 'rejected' not in row]
    if markets:
        return [row.get('markets', {}).get(m, {}).get('job') for row in rows for m in markets]
    return [row.get('job') for row in rows]


def _receipt_jobs(payload, state):
    """Bind the watcher to the first approved submission, including a baseline-only start."""
    return [state['reference_job']] if payload.get('target_reference') else _jobs(payload, state)


def _verify(service, proposal):
    """Recompute the approval digest for restored studies before any side effect."""
    if 'improvement' in proposal.config:
        raise HTTPException(409, 'This study type has been retired')
    digest = service._digest(dict(action=proposal.action, name=proposal.name, payload=proposal.config))
    if digest != proposal.payload_digest or proposal.config.get('kind') != KIND:
        raise HTTPException(409, 'Study proposal changed')


def execute(service, proposal):
    """Start only the first reviewed round after approval."""
    _verify(service, proposal)
    path = _path(service, proposal)
    with advisory_file_lock(path):
        if path.exists():
            state = service._read_private_json(path, service.proposal_root)
            if state['digest'] != proposal.payload_digest or [r['point'] for r in state['trials']] != proposal.config['seeds']:
                raise HTTPException(409, 'Study identity changed')
        else:
            state = dict(digest=proposal.payload_digest, status='running', saved=[],
                         trials=[dict(point=p, round=1) for p in proposal.config['seeds']])
            _checkpoint(service, path, state)
        if ('reference_config' in proposal.config and 'reference_job' not in state
                and not proposal.config['migration'].get('markets')):
            service.require_action_context(proposal.owner, proposal.conversation_id)
            state['reference_job'] = ai_migration.enqueue(
                proposal, proposal.config['migration']['source_version'], _name(proposal, 0),
                proposal.config['reference_config'])
            _checkpoint(service, path, state)
        _publish(service, proposal, state, path)
        submitted = _receipt_jobs(proposal.config, state)
        return dict(proposal_id=proposal.id, action='queue_backtests', kind=KIND, status='executed', version=proposal.config['version'],
                    queued=[{'filename': job} for job in submitted], queued_count=len(submitted),
                    max_backtests=proposal.config['max_backtests'] + int(bool(proposal.config.get('target_reference'))),
                    compare_after_completion=False)


def _ranked(state):
    """Sort completed trials only, retaining their stable trial numbers."""
    return sorted(((i, r) for i, r in enumerate(state['trials'], 1) if 'comparison' in r),
                  key=lambda pair: pair[1]['comparison']['score'])


def report(service, proposal, trial=None):
    """Return the leaderboard or full fill aggregates for one candidate or reference (zero)."""
    state = service._read_private_json(_path(service, proposal), service.proposal_root)
    if state['digest'] != proposal.payload_digest:
        raise HTTPException(409, 'Study identity changed')
    ref = proposal.config['reference'] or state.get('reference', {})
    markets = proposal.config.get('migration', {}).get('markets')
    if markets:
        ref = {m: dict(name=_name(proposal, 0, m), **{k: v for k, v in data.items() if k not in ('daily','fills')})
               for m, data in state.get('references', {}).items()}
    if trial is not None:
        if type(trial) is not int or not 0 <= trial <= len(state['trials']):
            raise HTTPException(422, 'Unknown trial')
        if markets:
            data = state.get('references', {}) if not trial else state['trials'][trial-1].get('markets', {})
            return dict(trial=trial, fills={m: v.get('fills') for m, v in data.items()})
        return {'trial': trial, 'fills': (ref if trial == 0 else state['trials'][trial-1]).get('fills')}
    count = len(markets or [None])
    references = len(state.get('reference_jobs', {})) if markets else int('reference_job' in state)
    return dict(target=proposal.config['version'], disabled_run=state.get('disabled_run'),
                max_backtests_scope='per exchange' if markets else 'total', submitted_references=references,
                total_jobs=count * (proposal.config['max_backtests'] + int('reference_config' in proposal.config
                                                                         or bool(proposal.config.get('target_reference')))),
                exchanges=proposal.config['source']['backtest'].get('exchanges', []),
                disqualified=[dict(trial=i, name=_name(proposal, i), changes=r['point'], round=r['round'],
                                   reason=r['invalid'])
                              for i, r in enumerate(state['trials'], 1) if 'invalid' in r],
                reference_name=_name(proposal, 0) if state.get('reference_job') else None,
                decisions=[dict(round=i, rationale=r['rationale']) for i, r in enumerate(state.get('decisions', []), 2)],
                focus_days=proposal.config.get('advisor', proposal.config.get('migration', {})).get('focus_days'),
                status=state['status'], reason=state.get('reason'), saved=state['saved'], objective=proposal.config['objective'],
                max_backtests=proposal.config['max_backtests'], submitted=sum(bool(job) for job in _jobs(proposal.config, state)),
                reference={k: v for k,v in ref.items() if k not in ('daily','fills')},
                ranking=[dict(trial=i, name=_name(proposal, i), changes=r['point'], round=r['round'],
                              **r['comparison']) for i, r in _ranked(state)])


def _step(service, proposal, state, path, decision=None):
    """Keep measured reference data outside the immutable approved payload."""
    options = proposal.config.get('migration', {})
    if proposal.config.get('target_reference'):
        if 'reference' not in state:
            result = _native_result(proposal, state, {'point': {}}, 0, state['reference_job'], _name(proposal, 0), None)
            if result is None:
                if state['status'] != 'running':
                    _checkpoint(service, path, state)
                return
            state['reference'] = result
            _checkpoint(service, path, state)
        proposal = copy.copy(proposal)
        proposal.config = dict(proposal.config, reference=state['reference'])
    elif options.get('markets'):
        refs = state.setdefault('references', {})
        for market in options['markets']:
            if market in refs:
                continue
            result = ai_migration.read_job(proposal, state['reference_jobs'][market], options['source_version'],
                _name(proposal, 0, market), ai_migration.market_config(proposal.config, proposal.config['reference_config'], market), market)
            if result is None:
                continue
            refs[market] = result
            _checkpoint(service, path, state)
        if any(market not in refs for market in options['markets']):
            return
    elif options.get('reference_job'):
        if 'reference' not in state:
            result = ai_migration.read_job(proposal, state['reference_job'], options['source_version'],
                                           _name(proposal, 0), proposal.config['reference_config'])
            if result is None:
                return
            state['reference'] = result
            _checkpoint(service, path, state)
        proposal = copy.copy(proposal)
        proposal.config = dict(proposal.config, reference=state['reference'])
    if proposal.config['version'] == 'v8':
        if len(state['trials']) != 1 or state['trials'][0]['point'] != {}:
            raise HTTPException(409, 'Unrecognized study parameters')
        if not _collect(service, proposal, state, path):
            return
        ai_migration.finish_v8(service, proposal, state, path)
        response = None
    else:
        response = _step_native(service, proposal, state, path, decision)
    if state['status'] == 'complete':
        if options.get('create_run') and not state.get('disabled_run'):
            _save_disabled_run(service, proposal, state, path)
        _checkpoint(service, path, state)
    return response


def _save_disabled_run(service, proposal, state, path, *, after_completion=False):
    """Create the approved copy once, resuming only an interrupted save of the same content."""
    payload, target = proposal.config, proposal.config['migration']['source_name']
    service.require_action_context(proposal.owner, proposal.conversation_id)
    winner, best = _ranked(state)[0]
    if _name(proposal, winner) not in state['saved']:
        raise HTTPException(409, 'Winner was not saved')
    config = _config(payload['source'], best['point'])
    exists = ai_migration.run_exists(payload)
    if exists and state.get('saving_run') == target:
        ai_migration.confirm_run(payload, config)
    elif exists:
        raise HTTPException(409, 'Target Run already exists')
    else:
        # The persisted study must stay resumable until the Run has its receipt.
        state.update(status='complete' if after_completion else 'running', saving_run=target)
        _checkpoint(service, path, state)
        ai_migration.save_run(payload, config)
    state.pop('saving_run', None)
    state.update(status='complete', disabled_run=target)


def _native_result(proposal, state, row, i, job, name, market):
    """Check the reviewed strategy, local worker and job identity before reading metrics."""
    from api import backtest_v9 as bt
    payload = proposal.config
    record = bt._read(bt._job_path(job))
    if (record.get('operation_id') != f'ai_{ai_migration.market_id(proposal, market)}_study_{i}' or record.get('name') != name
            or record.get('filename') != job or record.get('commit') != payload['commit']):
        raise HTTPException(409, 'Backtest identity changed')
    expected = _config(payload['source'], row['point'])
    if market:
        expected = ai_migration.market_config(payload, expected, market)
    snapshot = copy.deepcopy(record['config_snapshot'])
    for doc in (snapshot, expected):
        doc['backtest'].pop('base_dir', None)
    if snapshot != expected:
        raise HTTPException(409, 'Backtest settings changed')
    status = bt._job_status(job)[0]
    if status in ('queued', 'running'):
        return None
    if status != 'complete':
        state['status'] = 'stopped'
        return None
    root = bt._safe(bt._root('results'), name, job)
    files = list(root.glob('*/*/analysis.json'))
    if len(files) != 1:
        raise HTTPException(409, 'Missing or ambiguous result')
    return metrics(bt._safe(root, *files[0].parent.relative_to(root).parts), 'v9')


def _collect(service, proposal, state, path):
    """Only rank a point once every reviewed market has a verified comparison."""
    payload = proposal.config
    markets = payload.get('migration', {}).get('markets')
    if None in _jobs(payload, state):
        _publish(service, proposal, state, path)
        return False
    for i, row in enumerate(state['trials'], 1):
        if _settled(row):
            continue
        for market in markets or [None]:
            entry = row['markets'][market] if market else row
            if _settled(entry):
                continue
            ref = state['references'][market] if market else payload['reference']
            name = _name(proposal, i, market)
            try:
                if payload['version'] == 'v8':
                    config = ai_migration.market_config(payload, payload['source'], market) if market else payload['source']
                    result = ai_migration.read_job(proposal, entry['job'], 'v8', name, config, market)
                else:
                    result = _native_result(proposal, state, row, i, entry['job'], name, market)
                if result is None:
                    if state['status'] != 'running':
                        service._write_private_json(path, state)
                        return False
                    continue
                comparison = compare(ref, result, payload['objective'])
            except InvalidResult as exc:
                # Identity and settings were verified first. Those errors still stop the study.
                _log(SERVICE, f'Study variant {i} disqualified', level='WARNING')
                entry['invalid'] = exc.detail
                _checkpoint(service, path, state)
                continue
            entry.update(comparison=comparison, fills=result['fills'])
            if 'migration' in payload:
                entry['curve'] = ai_migration.curve(ref, result)
            if 'advisor' in payload:
                focus = payload['advisor']['focus_days']
                entry['diagnostics'] = advisor.diagnostics(result, ref, focus)
                recent = entry['comparison']['windows'].get(str(focus))
                if recent and payload['objective'] == 'match':
                    entry['comparison']['score'] = round(entry['comparison']['score'] +
                                                       abs(recent['candidate'] - recent['reference']), 9)
            _checkpoint(service, path, state)
        if markets and all(_settled(row['markets'][m]) for m in markets):
            invalid = [f"{m}: {row['markets'][m]['invalid']}" for m in markets if 'invalid' in row['markets'][m]]
            if invalid:
                # A mean over the remaining exchanges would favor the failing variant.
                row['invalid'] = '; '.join(invalid)
            else:
                results = {m: dict(name=_name(proposal, i, m), **row['markets'][m]['comparison']) for m in markets}
                row['comparison'] = dict(score=sum(v['score'] for v in results.values()) / len(markets), markets=results)
            _checkpoint(service, path, state)
    return all(_settled(row) for row in state['trials'])


def _step_native(service, proposal, state, path, decision=None):
    """Consume complete local jobs, enqueue one refinement round or save the winners."""
    from api import backtest_v9 as bt
    payload, trials = proposal.config, state['trials']
    if not 1 <= len(trials) <= payload['max_backtests']:
        raise HTTPException(409, 'Invalid trial count')
    # Replay each approved round from earlier scores before using saved points.
    offset, number, points = 0, 1, payload['seeds']
    while offset < len(trials):
        batch = trials[offset:offset + len(points)]
        if not points or [r['point'] for r in batch] != points or any(r['round'] != number for r in batch):
            raise HTTPException(409, 'Unrecognized study parameters')
        offset += len(points)
        if offset < len(trials):
            if 'advisor' in payload:
                points = advisor.validate(payload, trials[:offset], state['decisions'][number-1])
            else:
                points = _next(payload, trials[:offset])
            number += 1
    if 'advisor' in payload and len(state.get('decisions', [])) != number - 1:
        raise HTTPException(409, 'Unrecognized study parameters')
    if not _collect(service, proposal, state, path):
        return
    points = []
    if len(trials) < payload['max_backtests'] and 'advisor' in payload:
        if bt._runtime(bt.PB9CancelSignal())[0]['commit'] != payload['commit']:
            raise HTTPException(409, 'PB9 changed since review')
        if number > payload['advisor']['max_calls']:
            raise HTTPException(409, 'Unrecognized study parameters')
        if 'pending_round' not in state:
            if decision is not None:
                raise HTTPException(409, 'Unexpected AI study decision')
            evidence = advisor.request(payload, state)
            state['pending_round'] = number + 1
            _checkpoint(service, path, state)
            return dict(round=number + 1, evidence=evidence)
        # A lost response must not cause a second subscription call for the same round.
        if not decision or decision[0] != state['pending_round'] or decision[0] != number + 1:
            raise HTTPException(409, 'AI study decision interrupted')
        answer = decision[1]
        if isinstance(answer, dict) and set(answer) == {'error'}:
            raise HTTPException(409, 'AI study decision unavailable')
        try:
            points = advisor.validate(payload, trials, answer)
        except HTTPException as exc:
            raise HTTPException(422, 'Invalid AI study decision') from exc
    elif len(trials) < payload['max_backtests']:
        points = _next(payload, trials)
    if points:
        number = trials[-1]['round'] + 1
        rows = [dict(point=point, round=number) for point in points]
        for row in rows:
            try:
                bt._native(_config(payload['source'], row['point']), bt.PB9CancelSignal())
            except bt.PB9ConfigError as exc:
                if tuple(exc.error_codes) != ('native_config_rejected',):
                    raise
                # Keep the slot, so numbering, budget and replay stay unchanged.
                row.update(rejected=True, invalid='PB9 rejected this config')
        if 'advisor' in payload:
            state.setdefault('decisions', []).append(answer)
            del state['pending_round']
        trials.extend(rows)
        _checkpoint(service, path, state)
        _publish(service, proposal, state, path)
        return
    if not _ranked(state):
        raise HTTPException(422, 'No valid variant')
    winners = [(i,row,_name(proposal,i)) for i,row in _ranked(state)[:payload['save_top']]]
    if payload['save_top'] and bt._runtime(bt.PB9CancelSignal())[0]['commit'] != payload['commit']:
        raise HTTPException(409, 'PB9 changed since review')
    for i, row, name in winners:
        if name in state['saved']:
            continue
        body = {'config': _config(payload['source'], row['point'])}
        cancel = bt.PB9CancelSignal()
        if state.get('saving') == name and bt._cfg_path(name).exists():
            # An API interruption may follow the native save but precede its receipt.
            stored = bt._load_source(bt._cfg_path(name), cancel)
            expected = body['config']
            expected['backtest']['base_dir'] = str(bt._safe(bt._root('results'), name))
            if stored != expected:
                raise HTTPException(409, 'Saved config changed')
        elif bt._cfg_path(name).exists():
            raise HTTPException(409, 'Target config already exists')
        else:
            state['saving'] = name
            _checkpoint(service, path, state)
            bt._operation('bt9_save', cancel, json.dumps({'args': {'name': name}, 'body': body}).encode())
        state.pop('saving', None)
        state['saved'].append(name)
        _checkpoint(service, path, state)
    state['status'] = 'complete'


def advance(service, proposal, conversation_id, item, decision=None):
    """Advance only the approved chat's study, failing closed on expired or broken jobs."""
    if (proposal.status != 'executed' or proposal.action != 'queue_backtests'
            or proposal.conversation_id != conversation_id or proposal.config.get('kind') != KIND
            or (proposal.result or {}).get('kind') != KIND or item['version'] != proposal.config['version']
            or item['ids'] != [r['filename'] for r in proposal.result['queued']]):
        raise HTTPException(409, 'Unexpected study receipt')
    _verify(service, proposal)
    path = _path(service, proposal)
    with advisory_file_lock(path):
        state = service._read_private_json(path, service.proposal_root)
        if state['digest'] != proposal.payload_digest:
            raise HTTPException(409, 'Study identity changed')
        if _receipt_jobs(proposal.config, state)[:len(item['ids'])] != item['ids']:
            raise HTTPException(409, 'Unexpected study jobs')
        if state['status'] == 'running':
            try:
                service.require_action_context(proposal.owner, conversation_id)
                if time.time() - max(item['created'], state.get('progress', 0)) > MAX_IDLE:
                    state.update(status='expired', reason='No progress for seven days')
                    service._write_private_json(path, state)
                else:
                    request = _step(service, proposal, state, path, decision)
                    if request:
                        return request
            except Exception as exc:
                _log(SERVICE, f'PB9 study halted ({type(exc).__name__})', level='ERROR')
                state['reason'] = (exc.detail if isinstance(exc, HTTPException) and exc.detail in (
                    'Local migration backtest failed', 'Backtest settings changed', 'PB9 changed since review', 'Missing or ambiguous result',
                    'Backtest identity changed', 'Insufficient shared dates for a meaningful comparison',
                    'A valid positive equity history is required', 'Unrecognized study parameters',
                    'AI study decision interrupted', 'AI study decision unavailable', 'Invalid AI study decision',
                    'Claude study decision interrupted', 'Claude decision unavailable', 'Invalid Claude study decision',
                    'No valid variant', 'Saved config changed', 'Target config already exists',
                    'Saved Run changed', 'Target Run already exists')
                    else 'Check local queue, result files and config conflicts')
                state['status'] = 'failed'
                service._write_private_json(path, state)
        if state['status'] == 'running':
            return None
        return (f"PB{proposal.config['version'][1:]} study {state['status']}. Read get_pb9_strategy_study with proposal_id {proposal.id}. "
                "Explain the ranking, limitations and saved names. Do not start, retry or save anything.")


def create_winner_run(service, proposal, conversation_id, winner):
    """Create only the reviewed migration winner after an explicit browser confirmation."""
    if (proposal.conversation_id != conversation_id or proposal.status != 'executed'
            or proposal.action != 'queue_backtests' or (proposal.result or {}).get('kind') != KIND
            or not ai_migration.run_source(proposal)):
        raise HTTPException(409, 'No eligible Run migration for this conversation')
    _verify(service, proposal)
    path = _path(service, proposal)
    with advisory_file_lock(path):
        service.require_action_context(proposal.owner, conversation_id)
        state = service._read_private_json(path, service.proposal_root)
        ranked = _ranked(state)
        if (state['digest'] != proposal.payload_digest or state['status'] != 'complete'
                or not ranked or winner != _name(proposal, ranked[0][0])
                or winner not in state['saved']):
            raise HTTPException(409, 'The completed migration winner is unavailable or changed')
        if state.get('disabled_run'):
            raise HTTPException(409, 'A Run was already created for this migration')
        _save_disabled_run(service, proposal, state, path, after_completion=True)
        _checkpoint(service, path, state)
        return {'disabled_run': state['disabled_run']}
