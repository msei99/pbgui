"""Owner-bound GUI migration requests and local reference jobs for AI studies."""
import asyncio
import copy
from datetime import date, datetime, timezone
import json
import re
import time
from pathlib import Path
from uuid import UUID, uuid4, uuid5

from fastapi import HTTPException

from backend.ai.ai_strategy_metrics import WINDOWS, metrics

SERVICE = 'AIChat'
BACKTEST_EXCHANGES = ('binance', 'bybit', 'bitget', 'hyperliquid', 'kucoin', 'okx')
_CONFIG_LIMIT = 2 * 1024 * 1024


def register(service, owner, body):
    """Keep short-lived GUI choices server-side. Never send result paths to a model."""
    version, target = body.get('version'), body.get('target')
    run, create = body.get('run'), body.get('create_run')
    limit, save = body.get('max_backtests'), body.get('save_top')
    source = body.get('source')
    exchanges = body.get('exchanges', [])
    if (not isinstance(exchanges, list) or len(exchanges) > len(BACKTEST_EXCHANGES)
            or any(e not in BACKTEST_EXCHANGES for e in exchanges)
            or len(set(exchanges)) != len(exchanges)
            or ('exchanges' in body and ('exchange' in body or not exchanges))
            or body.get('exchange', '') not in ('', *BACKTEST_EXCHANGES)
            or ('coin_age' in body and (version != 'v7' or run or body['coin_age'] not in ('keep', 'zero')))
            or set(body) - {'exchange', 'exchanges', 'coin_age'} != {'version','target','run','create_run','source','max_backtests','save_top','focus_days','instructions'}
            or (version, target) not in (('v7','v8'), ('v7','v9'), ('v8','v9'))
            or type(run) is not bool or type(create) is not bool or (create and not run)
            or not isinstance(source, str) or not 1 <= len(source) <= 4096 or re.search(r'[\x00-\x1f]', source)
            or not isinstance(body['instructions'], str) or len(body['instructions']) > 800
            or type(limit) is not int or not (1 <= limit <= (1 if target == 'v8' else 20))
            or type(save) is not int or not 1 <= save <= min(3, limit)
            or type(body['focus_days']) is not int or body['focus_days'] not in WINDOWS):
        raise HTTPException(422, 'Invalid migration options')
    now = time.monotonic()
    pending = service.migration_requests
    for key in list(pending):
        if pending[key][0] <= now:
            del pending[key]
    if len(pending) >= 128:
        raise HTTPException(429, 'Too many outstanding migration requests')
    token = uuid4().hex
    pending[owner, token] = (now + 900, copy.deepcopy(body))
    return {'request_id': token}


def consume(service, owner, args):
    """Consume exactly one request in the API event loop."""
    token = args.get('request_id')
    if set(args) != {'request_id'} or not isinstance(token, str):
        raise HTTPException(422, 'Expected only the migration request ID')
    expiry, request = service.migration_requests.pop((owner, token), (0, None))
    if expiry <= time.monotonic():
        raise HTTPException(409, 'Migration request unavailable. Reopen AI Migration.')
    return request


def side_active(policy):
    """Recognize active PB7 (flat) and PB8 (nested risk) sides by their own field names."""
    risk = policy.get('risk', policy)
    return bool(policy.get('enabled', True) and risk.get('n_positions', 1) > 0
                and risk.get('total_wallet_exposure_limit', 1) > 0)


def _run_dates(config, exchange, *, available=None):
    """Use the union of local trading days for active markets on the chosen exchange."""
    from api import backtest_v8 as v8, backtest_v9 as bt
    from backend.market.market_symbol_mapping import disambiguate_multiplier_market_coins

    if not re.fullmatch(r'[a-z0-9_]+', exchange):
        raise HTTPException(422, 'Invalid Run exchange')
    mapping = bt._safe(v8.PBGDIR / 'data' / 'coindata', exchange, 'mapping.json')
    if not mapping.is_file():
        raise HTTPException(422, f'Coin Data mapping unavailable for {exchange}')
    try:
        rows = json.loads(mapping.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise HTTPException(422, 'Cannot read Run exchange Coin Data mapping') from exc
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise HTTPException(422, 'Invalid Run exchange Coin Data mapping')
    quote = 'USDC' if exchange == 'hyperliquid' else 'USDT'
    markets = {str(row['coin']).upper(): row['ccxt_symbol'].replace('/', '_')
               for row in disambiguate_multiplier_market_coins(rows)
               if row.get('swap') and row.get('linear', True) and row.get('quote') == quote
               and row.get('coin') and row.get('ccxt_symbol')}

    def coins(key, side):
        """Resolve both legacy shared lists and side-specific selectors."""
        value = config['live'].get(key, [])
        if isinstance(value, dict):
            value = value.get(side, [])
        if isinstance(value, str):
            value = [value] if value else []
        return {str(coin).strip().upper() for coin in value}

    selected = set()
    required = set()
    for side in ('long', 'short'):
        if not side_active(config['bot'].get(side, {})):
            continue
        approved = coins('approved_coins', side)
        ignored = coins('ignored_coins', side)
        if approved == {'ALL'} or (not approved and config['live'].get('empty_means_all_approved')):
            selected.update(markets.keys() - ignored)
        else:
            required.update(approved - ignored)
    selected.update(required)
    root = v8.PBGDIR / 'data' / 'ohlcv'
    folder = 'binanceusdm' if exchange == 'binance' and (root/'binanceusdm').is_dir() else exchange
    days = set()
    today = datetime.now(timezone.utc).date()
    if available is not None:
        selected.intersection_update(markets)
    missing = selected - markets.keys()
    if missing:
        raise HTTPException(422, f'Missing Market Data mapping on {exchange} for ' + ', '.join(sorted(missing)[:8]))
    for coin in selected:
        if Path(markets[coin]).name != markets[coin] or markets[coin] in ('.', '..'):
            raise HTTPException(422, 'Invalid market symbol')
        directory = bt._safe(root, folder, '1m', markets[coin])
        coin_days = set()
        for entry in directory.iterdir() if directory.is_dir() else ():
            if not re.fullmatch(r'\d{4}-\d{2}-\d{2}\.npz', entry.name):
                continue
            try:
                day = date.fromisoformat(entry.stem)
            except ValueError:
                continue
            if day <= today and not entry.is_symlink() and entry.is_file() and entry.stat().st_size:
                coin_days.add(day)
        if available is not None and coin_days:
            available.add(coin)
        if available is None and not coin_days and coin in required:
            raise HTTPException(422, f'No local 1m Market Data for {coin} on {exchange}')
        days.update(coin_days)
    if not selected:
        raise HTTPException(422, f'No active coins selected on {exchange}. Check the Run coin lists and filters.')
    if len(days) < 2:
        raise HTTPException(422, f'Need at least two days of local 1m Market Data for the selected coins on {exchange}')
    return dict(start_date=min(days).isoformat(), end_date=max(days).isoformat())


def _shared_run_coins(reference, candidate, venues):
    """Filter explicit active PB7 selections on both disposable comparison copies."""
    live = reference['live']
    required = {}
    for side in ('long', 'short'):
        if not side_active(reference['bot'][side]):
            continue
        approved = live['approved_coins'][side]
        ignored = live.get('ignored_coins', {})
        if isinstance(ignored, dict):
            ignored = ignored.get(side, [])
        if not isinstance(approved, list) or not approved or 'ALL' in {c.upper() for c in approved}:
            continue
        coins = {c.upper() for c in approved} - {c.upper() for c in ignored}
        if coins:
            required[side] = coins
    if not required:
        return {}
    requested = set.union(*required.values())
    excluded = {}
    for venue in venues:
        available = set()
        _run_dates(reference, venue, available=available)
        missing = requested - available
        if missing:
            excluded[venue] = sorted(missing)
    if not excluded:
        return {}
    removed = set().union(*excluded.values())
    for side, coins in required.items():
        if not coins - removed:
            raise HTTPException(422, f'No shared {side} markets with local candles. Check the selected exchanges.')
    for config in (reference, candidate):
        for side in required:
            selection = config['live']['approved_coins'][side]
            config['live']['approved_coins'][side] = [c for c in selection if c.upper() not in removed]
        for coin in list(config.get('coin_overrides') or {}):
            if coin.upper() in removed:
                del config['coin_overrides'][coin]
    return excluded


def prepare(service, request):
    """Freeze a managed source, official conversion and allowed outputs for review."""
    from api import backtest_v8 as v8, backtest_v9 as bt, v8_instances, pb9_migration
    from backend.ai import ai_strategy_study as study
    version, target, run = request['version'], request['target'], request['run']
    value = request['source']
    if run:
        name = v8._validate_name(value)
        root = v8._run_v7_dir() if version == 'v7' else v8_instances._run_root()
        directory = bt._safe(root, name)
    else:
        root = v8._v7_results_dir() if version == 'v7' else v8._results_root()
        if '..' in Path(value).parts or '\\' in value:
            raise HTTPException(422, 'Invalid result path')
        try:
            directory = v8._safe_path(root / value, root)
            relative = directory.relative_to(root.absolute())
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(422, 'Invalid result path') from exc
        if len(relative.parts) != 3:
            raise HTTPException(422, 'Choose a standalone managed result')
        name = v8._validate_name(relative.parts[0])
        value = str(directory)
    raw = bt._read(bt._safe(directory, 'config.json'), limit=2*1024*1024)
    legacy_suite = raw.get('backtest', {}).get('suite')
    legacy_run = run and version == 'v7' and all(
        'n_positions' in raw.get('bot', {}).get(side, {}) for side in ('long', 'short'))
    if (raw.get('backtest', {}).get('suite_enabled') or (raw.get('coin_overrides') and not legacy_run)
            or (isinstance(legacy_suite, dict) and legacy_suite.get('enabled'))):
        raise HTTPException(422, 'Choose a standalone source without coin overrides')
    if request['create_run']:
        from api import v9_instances
        dest = v9_instances if target == 'v9' else v8_instances
        if bt._safe(dest._run_root(), dest._validate_name(name)).exists():
            raise HTTPException(409, 'Target Run already exists. Choose Backtest only.')
    if run and raw.get('live', {}).get('user') != name:
        raise HTTPException(409, 'Run account mismatch')
    exchanges = request.get('exchanges', [])
    selected = exchanges[0] if exchanges else request.get('exchange', '')
    retest = run or bool(selected)
    conversion = {}
    notices = []
    excluded = {}
    if version == 'v7':
        # Fees inferred from old fills only fit a comparison with that same stored result.
        document = v8._convert_v7(dict(source_type='run_config' if run else 'backtest_result',
                                       source_name=name, source_path=value, target_name='AI_migration',
                                       allow_manual_review_output=legacy_run),
                                   study_source=raw, infer_result_fees=not retest,
                                   run_preview=conversion if legacy_run else None,
                                   study_coin_age=request.get('coin_age'))
        if request.get('coin_age'):
            days = document.get('live', {}).get('minimum_coin_age_days')
            notices.append(f'Minimum coin age per exchange: {days} days.' if days is not None
                           else 'Using the default minimum coin age.')
        if legacy_run:
            raw = conversion['original']
            if conversion['review']:
                notices.append(conversion['review'])
            if raw.get('coin_overrides'):
                notices.append('Review inline overrides and forced trading modes before use.')
    else:
        document = raw
    document = pb9_migration._clean(document)
    reference_config = pb9_migration._clean(raw) if retest else None
    if retest:
        # Both sides use the authored overrides, or the native fees of each tested exchange.
        authored = reference_config['backtest']
        for field in ('maker_fee_override', 'taker_fee_override'):
            if field in authored or field in document['backtest']:
                document['backtest'][field] = authored.get(field)
        exchange = selected or v8_instances._user_exchange_map().get(name)
        if not exchange:
            raise HTTPException(409, 'Run account exchange unavailable. Choose a backtest exchange or use the V8/V9 draft.')
        if selected and selected not in BACKTEST_EXCHANGES:
            raise HTTPException(422, 'Unsupported backtest exchange')
        if run and raw.get('pbgui', {}).get('dynamic_ignore'):
            from api.editor_market_data import filter_symbols
            gui = raw['pbgui']
            approved, ignored = filter_symbols(exchange, gui.get('market_cap', 0), gui.get('vol_mcap', 10),
                                                gui.get('only_cpt', False), gui.get('notices_ignore', False),
                                                ','.join(gui.get('tags') or []))
            snapshot = sorted(set(approved) - set(ignored))
            if not snapshot:
                raise HTTPException(422, 'Dynamic filters selected no markets. Check local Coin Data.')
            for config in (reference_config, document):
                for side in ('long', 'short'):
                    if side_active(reference_config['bot'][side]):
                        config['live']['approved_coins'][side] = list(snapshot)
            notices.append('Dynamic filters use a fixed snapshot of current Coin Data.')
        if legacy_run:
            excluded = _shared_run_coins(reference_config, document, exchanges or [exchange])
            if excluded:
                notices.append('Coins without a mapping or local candles are excluded from the original '
                               'and every variant across all selected exchanges. See excluded_coins_by_exchange.')
        dates = _run_dates(reference_config, exchange)
        for config in (reference_config, document):
            config['backtest'].update(exchanges=[exchange], ohlcv_source_dir=str(v8.PBGDIR / 'data' / 'ohlcv'),
                                      **dates)
    settings = document['backtest']
    if len(settings.get('exchanges', [])) != 1 or settings.get('suite_enabled'):
        raise HTTPException(422, 'Choose one exchange and a standalone backtest')
    reference = None if retest else metrics(directory, version)
    resource = service._virtual_uri('run' if run else 'backtest', version, value)
    if target == 'v9':
        args = {k: request[k] for k in ('max_backtests','save_top','focus_days')}
        payload, preview = study.prepare(service, dict(args, version='v8', resource=resource),
                                         migration=(document, name, reference))
    else:
        payload = dict(version='v8', kind=study.KIND, source=document, seeds=[{}], resource=resource,
                       objective='match', max_backtests=1, save_top=1, reference=reference)
        preview = dict(action='queue_backtests', kind=study.KIND, version='v8', name='PB8_migration',
                       source_name=name, source_resource=resource, max_backtests=1, save_top=1,
                       method='Official PB7 to PB8 conversion and one local validation backtest.',
                       may_start_immediately=v8.get_settings()['autostart'],
                       **{k: settings.get(k) for k in ('start_date','end_date','exchanges','starting_balance')})
    options = dict(source_version=version, reference_job=retest, create_run=request['create_run'],
                   source_name=name, instructions=request['instructions'], focus_days=request['focus_days'])
    if len(exchanges) > 1:
        periods = {selected: dates}
        for market in exchanges[1:]:
            periods[market] = _run_dates(reference_config, market)
        if target == 'v9':
            for market in exchanges[1:]:
                candidate = copy.deepcopy(payload['source'])
                candidate['backtest'].update(exchanges=[market], **periods[market])
                bt._native(candidate, bt.PB9CancelSignal())
        options['periods'] = periods
        options['markets'] = exchanges
        preview.update(exchanges=exchanges, total_jobs=len(exchanges) * (payload['max_backtests'] + 1))
    payload['migration'] = options
    preview.update(options)
    if excluded:
        preview['excluded_coins_by_exchange'] = excluded
    preview['method'] = preview.get('method', '') + (' Liquidated variants cannot win. If the original liquidates, match prior days '
                          'and penalize full-run drawdown. The winner is an alternative, not an exact migration.')
    if notices:
        preview['method'] += ' ' + ' '.join(notices)
    if run:
        options['run_filters'] = v8._run_draft_metadata(raw)
    if run and (excluded or options['run_filters'].get('dynamic_ignore')):
        notices_run = ' A disabled Run copy uses the tested coin selection and overrides. Review its coin filters before activation.'
        preview['method'] += notices_run
    if options['create_run']:
        preview['method'] = preview['method'].replace('Save new backtest configs only.', '').strip() + (
            ' Also create a disabled Run copy for the original account from the closest saved result.')
    if retest:
        payload['reference_config'] = reference_config
        from api import backtest_v7 as v7
        preview['reference_autostart'] = (v7 if version == 'v7' else v8).get_settings()['autostart']
    return payload, preview


def market_config(payload, base, market):
    """Keep the reviewed strategy identical and change only the data selection."""
    doc = copy.deepcopy(base)
    doc['backtest'].update(exchanges=[market], **payload['migration']['periods'][market])
    return doc


def market_id(proposal, market):
    """Allocate a stable independent queue operation for each exchange, including PB7 UUIDs."""
    return uuid5(UUID(proposal.id), market).hex if market else proposal.id


def enqueue(proposal, version, name, config, market=None):
    """Queue an idempotent, isolated PB7 or PB8 snapshot with no live config writes."""
    from api import backtest_v7 as v7, backtest_v8 as v8, backtest_v9 as bt
    operation = f'ai_{market_id(proposal, market)}_{version}'
    if version == 'v8':
        return v8.add_to_queue(dict(name=name, config=config, operation_id=operation))['filename']
    job = str(UUID(market_id(proposal, market)))
    root = v7._bt_queue_dir()
    root.mkdir(parents=True, exist_ok=True)
    path = bt._safe(root, job + '.json')
    if path.exists():
        if bt._read(path).get('operation_id') != operation:
            raise HTTPException(409, 'Reference queue conflict')
        return job
    snapshot = v7._normalize_backtest_base_dir(copy.deepcopy(config), name)
    location = bt._safe(root, 'configs', job, 'backtest.json')
    location.parent.mkdir(parents=True, exist_ok=True)
    v7.save_pb7_config(snapshot, location)
    v7.atomic_write_json(path, dict(name=name, filename=job, json=str(location), operation_id=operation,
                                    config_snapshot=snapshot, exchange=snapshot['backtest']['exchanges']))
    v7._store.notify()
    return job


def read_job(proposal, job, version, name, config, market=None):
    """Resolve only the reviewed queue snapshot and its unique result."""
    from api import backtest_v7 as v7, backtest_v8 as v8, backtest_v9 as bt
    if str(UUID(job)) != job:
        raise HTTPException(409, 'Invalid migration job')
    queue, root = ((v7._bt_queue_dir(), v8._v7_results_dir()) if version == 'v7'
                   else (v8._queue_dir(), v8._results_root()))
    record = bt._read(bt._safe(queue, job + '.json'), limit=2*1024*1024)
    if (record.get('operation_id') != f'ai_{market_id(proposal, market)}_{version}' or record.get('name') != name
            or record.get('filename') != job):
        raise HTTPException(409, 'Backtest identity changed')
    status = (v7._store._determine_status(v7._store._read_pid(job), v7._bt_log_dir() / (job + '.log'))
              if version == 'v7' else v8._queue_status(record)[0])
    if status in ('running', 'queued', 'backtesting'):
        return None
    if status != 'complete':
        raise HTTPException(409, 'Local migration backtest failed')
    expected = (v7._normalize_backtest_base_dir(copy.deepcopy(config), name) if version == 'v7'
                else v8.prepare_pb8_config(v8._normalize_config(config, name), base_config_path=str(v8._config_file(name))))
    if record.get('config_snapshot') != expected:
        raise HTTPException(409, 'Backtest settings changed')
    files = list(bt._safe(root, name).glob('*/*/analysis.json'))
    if len(files) != 1:
        raise HTTPException(409, 'Missing or ambiguous result')
    return metrics(bt._safe(root, *files[0].parent.relative_to(root).parts), version)


def _run_metadata(payload):
    """Use the same disabled filter settings for creation and recovery."""
    return dict(payload['migration'].get('run_filters', {}), enabled_on='disabled')


def save_run(payload, config):
    """Use the version-owned create-only writer. Never request activation or handover."""
    from api import v8_instances, v9_instances
    name = payload['migration']['source_name']
    config = copy.deepcopy(config)
    config['pbgui'] = _run_metadata(payload)
    if payload['version'] == 'v8':
        config['live']['user'] = name
        asyncio.run(v8_instances._save_instance(name, {'config': config}, True, disabled_copy=True))
    else:
        config['live']['account']['user'] = name
        v9_instances._save(name, config, expected_version=None, create_only=True, activate=False,
                           cancel_event=v9_instances.PB9CancelSignal())


def _normal_v8(document, path):
    """Apply the native PB8 normalization used by every writer, keeping PBGui metadata."""
    from api import backtest_v8 as v8
    prepared = v8.prepare_pb8_config(copy.deepcopy(document), base_config_path=str(path))
    # Writers prepare in a random staging directory. That location is not a setting.
    prepared.get('live', {}).pop('base_config_path', None)
    if 'pbgui' in document:
        prepared['pbgui'] = {**(prepared.get('pbgui') or {}), **document['pbgui']}
    return prepared


def run_exists(payload):
    """Check the target Run before recording an intent to create it."""
    from api import backtest_v9 as bt, v8_instances, v9_instances
    module = v8_instances if payload['version'] == 'v8' else v9_instances
    name = module._validate_name(payload['migration']['source_name'])
    return bt._safe(module._run_root(), name, 'config.json').exists()


def confirm_run(payload, config):
    """Accept an interrupted save only if the target is the exact disabled copy."""
    from api import backtest_v9 as bt, v8_instances, v9_instances
    name = payload['migration']['source_name']
    config = copy.deepcopy(config)
    config.pop('pbgui', None)
    if payload['version'] == 'v8':
        path = bt._safe(v8_instances._run_root(), v8_instances._validate_name(name), 'config.json')
        with v8_instances._run_lock():
            stored = bt._read(path, limit=_CONFIG_LIMIT)
        version = (stored.get('pbgui') or {}).get('version')
        config['live']['user'] = name
        config['pbgui'] = dict(_run_metadata(payload), runtime='pb8', version=version, note='')
        same = (type(version) is int and version > 0
                and _normal_v8(stored, path) == _normal_v8(config, path))
    else:
        with v9_instances._read_lock():
            _, stored, gui = v9_instances._load_instance(name)
        config['live']['account']['user'] = name
        preferences = v9_instances._filter_preferences
        same = (stored == config and gui.get('enabled_on') == 'disabled' and not gui.get('note')
                and preferences(gui) == preferences(_run_metadata(payload)))
    if not same:
        raise HTTPException(409, 'Saved Run changed')


def finish_v8(service, proposal, state, path):
    """Save the verified PB8 conversion once, resuming only its own interrupted save."""
    from api import backtest_v8 as v8, backtest_v9 as bt
    from backend.ai.ai_strategy_study import _checkpoint, _name, _ranked
    if not _ranked(state):
        raise HTTPException(422, 'No valid variant')
    source, name = proposal.config['source'], _name(proposal, 1)
    if not state['saved']:
        target = v8._config_file(name)
        if state.get('saving') == name and target.exists():
            with v8._config_lock():
                stored = bt._read(target, limit=_CONFIG_LIMIT)
            if _normal_v8(stored, target) != _normal_v8(v8._normalize_config(source, name), target):
                raise HTTPException(409, 'Saved config changed')
        else:
            if target.exists():
                raise HTTPException(409, 'Target config already exists')
            state['saving'] = name
            _checkpoint(service, path, state)
            v8.save_config(name, source, create_only=True, inherit_existing_overrides=False)
        state.pop('saving', None)
        state['saved'].append(name)
        _checkpoint(service, path, state)
    state['status'] = 'complete'


def curve(reference, result):
    """Sample both series on identical dates and rebase each to 100."""
    left, right = reference['daily'], result['daily']
    dates = sorted(left.keys() & right.keys(), key=int)
    count = min(240, len(dates))
    return [[round(values[dates[i*(len(dates)-1)//(count-1)]] / values[dates[0]] * 100, 4)
             for values in (left, right)] for i in range(count)]


def _chart_pair(proposal, state, row, ref, original, name, market=None):
    """Expose the two measured series and their native metrics for a single market."""
    from backend.ai.ai_strategy_study import _name, _ranked
    ranked = _ranked(state)
    comparison = row['comparison']
    compare = {}
    if state['status'] == 'complete':
        payload = proposal.config
        reference = dict(backtest_version=payload['migration']['source_version'], config_name=original)
        if not market and not state.get('reference_job'):
            reference['resource'] = payload['resource']
        selectors = [reference] + [
            dict(backtest_version=payload['version'], config_name=_name(proposal, index, market))
            for index, _ in ranked[:payload['save_top']]
        ]
        compare = dict(proposal_id=proposal.id, selectors=selectors)
    if comparison.get('reference_liquidated'):
        original += f" (liquidated {comparison['liquidation_date']}, chart ends before liquidation)"
    return dict(**compare, name=name, points=row.get('curve', []), original=original,
                final=[ref['final'], comparison['final']],
                drawdown=[ref['drawdown'], comparison['drawdown']],
                hsl=[ref.get('hsl_triggers'), comparison.get('hsl_triggers')],
                gain=[comparison['reference_gain'], comparison['candidate_gain']],
                windows=comparison['windows'],
                source=proposal.config['migration']['source_version'], target=proposal.config['version'],
                first=row['comparison']['first_day'], last=row['comparison']['last_day'],
                status=state['status'], completed=len(ranked), disabled_run=state.get('disabled_run'),
                disqualified=sum('invalid' in trial for trial in state['trials']))


def run_source(proposal):
    """Only migrations from a named Run may create a disabled copy of that account."""
    options = proposal.config.get('migration') or {}
    version = options.get('source_version')
    return ((version, proposal.config.get('version')) in (('v7','v8'), ('v7','v9'), ('v8','v9'))
            and re.fullmatch(f'pbgui://run/{version}/[0-9a-f]{{32}}', proposal.config.get('resource') or '') is not None
            and options.get('source_name') == proposal.config.get('reference_config', {}).get('live', {}).get('user'))


def chart(service, proposal):
    """Project only the current best comparison for its owning chat."""
    from backend.ai.ai_strategy_study import _name, _path, _ranked
    state = service._read_private_json(_path(service, proposal), service.proposal_root)
    if state['digest'] != proposal.payload_digest:
        raise HTTPException(409, 'Migration identity changed')
    ranked = _ranked(state)
    if not ranked:
        return None
    index, row = ranked[0]
    options = proposal.config['migration']
    action = {}
    if (state['status'] == 'complete' and not state.get('disabled_run')
            and _name(proposal, index) in state.get('saved', []) and run_source(proposal)):
        action['run_offer'] = dict(proposal_id=proposal.id, account=options['source_name'],
                                   version=proposal.config['version'], winner=_name(proposal, index))
    if options.get('markets'):
        return dict(**action, score=row['comparison']['score'], name=_name(proposal, index), markets=[
            dict(exchange=market, **_chart_pair(proposal, state, row['markets'][market],
                 state['references'][market], _name(proposal, 0, market), _name(proposal, index, market), market))
            for market in options['markets']])
    ref = proposal.config['reference'] or state['reference']
    original = _name(proposal, 0) if state.get('reference_job') else options['source_name']
    return dict(**action, **_chart_pair(proposal, state, row, ref, original, _name(proposal, index)))
