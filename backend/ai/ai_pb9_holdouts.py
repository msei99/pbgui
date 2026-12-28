"""One reviewed PB9 rotation, native Vast jobs and local out-of-sample checks."""
from __future__ import annotations

import copy
import json
import math
import re
import time
import uuid
from datetime import date, timedelta
from decimal import Decimal, ROUND_DOWN
from pathlib import Path

from fastapi import HTTPException

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log
from backend.core.secure_files import read_regular_file_nofollow
from backend.vast.vast_provider import VastError

SERVICE = 'AIChat'
KIND = 'holdout_experiment'
CAGR = 'cagr_fraction_strategy_equity'
DD = 'drawdown_max_fraction_strategy_equity'
RECOVERY = 'peak_recovery_max_days_strategy_equity'
COMPLETE = 'backtest_completion_fraction'
TOP = 3


def limits(args, overrides):
    """Divide an optional total down to cents, never rounding the authorized sum up."""
    from backend.ai.ai_capabilities import AICapabilityError
    if 'holdout_folds' not in args and 'total_budget' not in args:
        return
    count = args.get('holdout_folds')
    if (args.get('version') != 'v9' or type(count) is not int or not 2 <= count <= 10
            or 'existing_job_id' in args):
        raise AICapabilityError('Rotating holdouts require 2–10 new PB9 Vast jobs')
    if 'total_budget' in args:
        total = args['total_budget']
        if ('budget' in args or type(total) not in (int, float) or not 0 < total <= 100 * count):
            raise AICapabilityError('Use either total_budget for the experiment or budget per job')
        overrides['budget'] = float((Decimal(str(total)) / count).quantize(Decimal('.01'), rounding=ROUND_DOWN))


def _fold(service, source, periods, held):
    """Use the editor's explicit window contract for both training and result import."""
    bt = source['backtest']
    windows = []
    for index, period in enumerate(periods):
        for exchange in bt['exchanges']:
            label = f'block_{index + 1:02d}_{exchange}'
            windows.append(dict(period, id=label, label=label, role='holdout' if index == held else 'training',
                                scenario={'exchanges': [exchange]}))
    config, _ = service._apply_optimizer_scenario_template(source, dict(
        start_date=bt['start_date'], end_date=bt['end_date'], windows=windows, reducer=bt.get('reducer')))
    return config


def plan(service, payload, preview, count):
    """Freeze all training splits, selection policy, local runtime and aggregate cost before review."""
    from backend.ai.ai_capabilities import AICapabilityError
    from api import backtest_v9 as bt
    from backend.optimize.scenario_windows import build_validation_plan
    from backend.vast.vast_pb9 import validate
    source = payload['source']
    base = source['backtest']
    gui = source.get('pbgui') or {}
    runtime = gui.get('optimize_runtime') or {}
    if (runtime.get('scenarios') or runtime.get('preparation_manifest')
            or str(runtime.get('mode') or 'fresh').strip().lower() != 'fresh'
            or gui.get('optimize_seed_mode') in ('self', 'path')
            or (gui.get('scenario_template') or {}).get('template') == 'sweep_cycles'):
        raise AICapabilityError('Use a fresh optimizer without a scenario filter, restart or sweep policy')
    markets = base.get('exchanges')
    if (not isinstance(markets, list) or not 1 <= len(markets) <= 5
            or any(not isinstance(m, str) or not re.fullmatch('[a-z0-9_]{1,32}', m) for m in markets)
            or len(set(markets)) != len(markets)):
        raise AICapabilityError('Select 1–5 distinct PB9 exchanges')
    try:
        start, end = (date.fromisoformat(base[key]) for key in ('start_date', 'end_date'))
    except (KeyError, TypeError, ValueError):
        raise AICapabilityError('Rotating holdouts require fixed start and end dates') from None
    days = (end - start).days + 1
    if days < 2 * count:
        raise AICapabilityError('Each holdout needs at least two days')
    periods = [dict(start_date=(start + timedelta(days=i * days // count)).isoformat(),
                    end_date=(start + timedelta(days=(i + 1) * days // count - 1)).isoformat())
               for i in range(count)]
    digests = []
    for index in range(count):
        config = _fold(service, source, periods, index)
        opt = config['optimize']
        workers = (opt.get('gpu') or {}).get('exact_workers') or opt.get('n_cpus') or 4
        errors = validate(config, payload['iterations'], workers)
        if errors or not build_validation_plan(config):
            raise AICapabilityError(f'PB9 rejected fold {index + 1}: ' + (errors[0]['message'] if errors else 'missing plan'))
        digests.append(service._digest(config))
    commit = bt._runtime(bt.PB9CancelSignal())[0]['commit']
    total = float(Decimal(str(preview['budget'])) * count)
    maximum = count * TOP * len(markets)
    payload.update(kind=KIND, periods=periods, fold_digests=digests, commit=commit, top=TOP, total_budget=total)
    preview.update(kind=KIND, job_count=count, holdouts=periods, exchanges=markets,
                   total_budget=total, max_local_backtests=maximum, local_autostart=bt._queue_settings()['autostart'],
                   selection=f'Top {TOP} feasible, complete Pareto candidates per run by highest minimum training CAGR, '
                             'then lowest maximum drawdown and shortest maximum recovery.',
                   effect=f"Approve {count} paid PB9 Vast optimizations, up to USD {total:g} combined "
                          f"({preview['budget']:g} per job, {preview['max_price_per_hour']:g}/h, {preview['hours']:g} h each). "
                          f"Replace existing scenarios for this experiment only. Hold out one block on all exchanges per run. "
                          f"Queue up to {maximum} local holdout backtests under the current autostart policy. "
                          "Rental capacity, pause safeguards and automatic cleanup apply. Saved settings stay unchanged.")


def _child(key, index):
    """Give every paid job a separate, repeatable authorization identity."""
    return uuid.uuid5(uuid.UUID(hex=key), f'pb9-holdout-{index}').hex


def _input_id(key, index):
    """Match the native preparation ID even after interrupted publication."""
    return uuid.uuid5(uuid.NAMESPACE_URL, 'pbgui-vast-input:' + _child(key, index)).hex


def execute(service, proposal):
    """Freeze every input before opening any rental gate. Never retry an uncertain submission."""
    from backend.ai.ai_capabilities import AICapabilityError
    from backend.ai.ai_vast_optimizer import CloudQueue, _snapshot, _authorization
    from api import backtest_v9 as bt
    from backend.vast.vast_single_job import submit_authorized
    payload = proposal.config
    if (service._digest(dict(action=proposal.action, name=proposal.name, payload=payload)) != proposal.payload_digest
            or payload.get('version') != 'v9' or not 2 <= len(payload.get('periods', [])) <= 10):
        raise AICapabilityError('Experiment changed since review')
    api = service._optimizer_api('v9')
    queue = CloudQueue()
    store = queue.store
    periods = payload['periods']
    opt = payload['source']['optimize']
    workers = (opt.get('gpu') or {}).get('exact_workers') or opt.get('n_cpus') or 4

    def revalidate():
        """Recheck saved input, consent generation and both PB9 runtimes."""
        fresh = _snapshot(service, proposal.name, 'v9')
        if (any(payload.get(k) != v for k, v in fresh.items())
                or bt._runtime(bt.PB9CancelSignal())[0]['commit'] != payload['commit']):
            raise AICapabilityError('PB9, source, account, queue or rental settings changed since review')

    with advisory_file_lock(queue.root / ('.ai-optimizer-' + proposal.id)):
        revalidate()
        scopes = []
        for i, digest in enumerate(payload['fold_digests']):
            config = _fold(service, payload['source'], periods, i)
            if service._digest(config) != digest:
                raise AICapabilityError('Reviewed training windows changed')
            key = _child(proposal.id, i)
            job = store.create_preparation(proposal.name, payload['iterations'], workers, False,
                                           operation_id=key, runtime='pb9')
            if job['status'] == 'preparing':
                root = Path(api.PBGDIR) / 'data'
                job = store.prepare(proposal.name, config, digest, root / 'ohlcv', root / 'coindata',
                                    api._results_root(), payload['iterations'], workers, False, identifier=job['id'])
            scope = _authorization(payload, key, job['id'])
            if (job['id'] != _input_id(proposal.id, i) or job.get('rental_authorization_id') != key
                    or (job.get('approved_start') != scope and job['status'] != 'ready')
                    or store.read(job['id'], 'intent.json').get('source_config_sha256') != digest):
                raise AICapabilityError('Fold input identity changed')
            scopes.append(scope)
        if (len(scopes) != len(periods) or payload['top'] != TOP
                or float(sum(Decimal(str(s['budget'])) for s in scopes)) != payload['total_budget']):
            raise AICapabilityError('Reviewed experiment limits changed')
        accepted = []
        with api._config_lock():
            revalidate()
            for scope in scopes:
                try:
                    if store.read(scope['job_id']).get('approved_start') != scope:
                        submit_authorized(queue, scope)
                    accepted.append(scope['job_id'])
                except Exception as exc:
                    _log(SERVICE, f'Holdout submission interrupted ({type(exc).__name__})', level='ERROR')
                    # Dispatch can fail after durable acceptance. Preserve the exact
                    # uncertain ID and stop submitting. Never report "nothing started".
                    return _receipt(proposal, accepted, scope['job_id'])
        return _receipt(proposal, accepted)


def _receipt(proposal, ids, uncertain=None):
    """Expose only confirmed submissions and any interrupted dispatch."""
    return dict(proposal_id=proposal.id, status='executed', action='run_vast_optimizer',
                execution='vast', version='v9', kind=KIND, name=proposal.name, ai_loop=False,
                job_ids=ids, queued_count=len(ids), unconfirmed_job_id=uncertain,
                total_budget=proposal.config['total_budget'])


def _finite(value):
    """Exclude booleans and missing, infinite or nonnumeric result data."""
    return type(value) in (int, float) and math.isfinite(value)


def _training(record, labels):
    """Require feasible, complete metrics for precisely the reviewed training scenarios."""
    metrics = record.get('metrics') or {}
    suite = record.get('suite_metrics') or {}
    actual = suite.get('scenario_labels') or []
    violation = metrics.get('constraint_violation')
    if (metrics.get('liquidated') is True or not _finite(violation) or violation > 0
            or len(actual) != len(labels) or set(actual) != labels):
        return None
    values = {}
    for key, reducer in ((COMPLETE, min), (CAGR, min), (DD, max), (RECOVERY, max)):
        series = (suite.get('metrics', {}).get(key) or {}).get('scenarios') or {}
        if set(series) != labels or not all(map(_finite, series.values())):
            return None
        values[key] = reducer(series.values())
    if values[COMPLETE] < 1:
        return None
    return dict(min_cagr=values[CAGR], max_drawdown=values[DD], max_recovery_days=values[RECOVERY])


def _select(service, proposal, index, row):
    """Scan the final job-owned Pareto front and freeze the winners before testing."""
    from api import backtest_v9 as bt
    payload = proposal.config
    api = service._optimizer_api('v9')
    directory = api._resolve_result_path(row['result_path'])
    marker = json.loads(read_regular_file_nofollow(directory / '.pbgui_vast.json', directory, max_bytes=65536))
    if (marker.get('partial') or marker.get('job_id') != _input_id(proposal.id, index)
            or marker.get('source_config_sha256') != payload['fold_digests'][index]):
        raise ValueError('Mismatched Vast import')
    config = _fold(service, payload['source'], payload['periods'], index)
    labels = {item['label'] for item in config['backtest']['scenarios']}
    _, files = api._pareto_files_for_listing(directory)
    if not 1 <= len(files) <= 5000:
        raise ValueError('Empty or oversized Pareto front')
    best = []
    remaining = 256 * 1024**2
    eligible = 0
    for path in files:
        data = read_regular_file_nofollow(path, directory, max_bytes=min(remaining, 4 * 1024**2))
        remaining -= len(data)
        record = json.loads(data)
        score = _training(record, labels)
        if score is None:
            continue
        eligible += 1
        order = (-score['min_cagr'], score['max_drawdown'], score['max_recovery_days'], path.name)
        best.append((order, path, score, record))
        best.sort(key=lambda x: x[0])
        del best[payload['top']:]
    winners = []
    for _, path, score, record in best:
        native = api._pareto_file_config(directory, record)
        # Keep the candidate's strategy but never inherit worker data paths,
        # arbitrary market selections or validation dates from a result.
        native.pop('pbgui', None)
        native['backtest'] = copy.deepcopy(payload['source']['backtest'])
        native['backtest'].update(ohlcv_source_dir=bt._pbgui_data_path(), offline=True)
        winners.append(dict(candidate=path.stem[:100], resource=service._virtual_uri('pareto', 'v9', str(path)),
                            training=score, config=native, tests=[]))
    return dict(scanned=len(files), eligible=eligible, winners=winners)


def _local(service, proposal, index, rank, winner, path, state):
    """Queue exactly one standalone test per exchange using durable native operation IDs."""
    from backend.ai.ai_capabilities import _standalone_validation_config
    from api import backtest_v9 as bt
    payload = proposal.config
    markets = payload['source']['backtest']['exchanges']
    cancel = bt.PB9CancelSignal()
    for m, exchange in enumerate(markets):
        name = f'ai_holdout_{proposal.id}_{index + 1}_{rank + 1}_{m + 1}'
        config = _standalone_validation_config(winner['config'], payload['periods'][index], name)
        config['backtest']['exchanges'] = [exchange]
        if len(winner['tests']) == m:
            service.require_action_context(proposal.owner, proposal.conversation_id)
            if bt._runtime(cancel)[0]['commit'] != payload['commit']:
                raise ValueError('PB9 changed since review')
            receipt = bt._enqueue(dict(operation_id=name, name=name, config=config), cancel)
            winner['tests'].append(dict(exchange=exchange, filename=receipt['filename'], status='queued'))
            _save(service, path, state)
        test = winner['tests'][m]
        if test['status'] != 'queued':
            continue
        job = test['filename']
        try:
            record = bt._read(bt._job_path(job))
            config['backtest']['base_dir'] = str(bt._safe(bt._root('results'), name, job))
            if (record.get('operation_id') != name or record.get('name') != name
                    or record.get('filename') != job or record.get('commit') != payload['commit']
                    or record.get('config_snapshot') != config or test['exchange'] != exchange):
                raise ValueError('Backtest identity changed')
            status = bt._job_status(job)[0]
            if status in ('queued', 'running'):
                continue
            if status != 'complete':
                test.update(status='failed')
            else:
                root = bt._safe(bt._root('results'), name, job)
                files = list(root.glob('*/*/analysis.json'))
                if len(files) != 1:
                    raise ValueError('Ambiguous backtest result')
                data = bt._read(bt._safe(root, *files[0].relative_to(root).parts), limit=8 * 1024**2)
                if data.get('liquidated') is True:
                    test.update(status='liquidated')
                elif (not all(_finite(data.get(k)) for k in (CAGR, DD, RECOVERY, COMPLETE))
                      or data[COMPLETE] < 1):
                    test.update(status='incomplete')
                else:
                    test.update(status='complete', cagr=data[CAGR], drawdown=data[DD], recovery_days=data[RECOVERY])
        except (ValueError, HTTPException, OSError, KeyError) as exc:
            _log(SERVICE, f'Holdout backtest unverifiable ({type(exc).__name__})', level='WARNING')
            test.update(status='unverified')
        _save(service, path, state)


def _save(service, path, state):
    """Keep the owner's private checkpoint within the existing study retention policy."""
    state['progress'] = time.time()
    service._write_private_json(path, state)


def _step(service, proposal, state, path):
    """Wait for all paid runs, select on training only, then collect the local batch."""
    from backend.ai.ai_vast_optimizer import CloudQueue
    store = CloudQueue().store
    folds = state['folds']
    for index, fold in enumerate(folds):
        if fold['status'] != 'waiting':
            continue
        try:
            row = store.read(fold['job_id'])
            if (row.get('runtime') != 'pb9' or row.get('id') != _input_id(proposal.id, index)
                    or row.get('rental_authorization_id') != _child(proposal.id, index)
                    or row.get('deleted_at') or row.get('loop_id') or row.get('kind') == 'worker'):
                raise ValueError('Unverified optimizer')
            if row.get('start_dispatch') == 'blocked' or row['status'] in ('cancelled', 'failed', 'stopped', 'paused'):
                fold.update(status='stopped')
            elif row['status'] != 'completed':
                continue
            elif row.get('result_partial') or not row.get('result_path'):
                fold.update(status='missing_result')
            else:
                fold.update(_select(service, proposal, index, row))
                fold.update(status='selected' if fold['winners'] else 'no_eligible_candidates')
        except (OSError, ValueError, KeyError, HTTPException, VastError, RuntimeError) as exc:
            _log(SERVICE, f'Holdout training result unavailable ({type(exc).__name__})', level='WARNING')
            fold.update(status='unverified')
        _save(service, path, state)
    if any(f['status'] == 'waiting' for f in folds):
        return
    # Bound publication work per monitor pass so other chats can make progress.
    published = 0
    for index, fold in enumerate(folds):
        for rank, winner in enumerate(fold.get('winners', [])):
            previous = len(winner['tests'])
            _local(service, proposal, index, rank, winner, path, state)
            published += len(winner['tests']) - previous
            if published >= 6:
                return
    tests = [t for f in folds for w in f.get('winners', []) for t in w['tests']]
    if not any(t['status'] == 'queued' for t in tests):
        state['status'] = ('complete' if all(f['status'] == 'selected' for f in folds)
                           and all(t['status'] == 'complete' for t in tests) else 'incomplete')
        _save(service, path, state)


def _state(service, proposal):
    """Bind the persisted receipt and any restored study to exactly one owner and approval."""
    payload = proposal.config or {}
    result = proposal.result or {}
    ids = result.get('job_ids', [])
    expected = [_input_id(proposal.id, i) for i in range(len(payload.get('periods', [])))]
    if (proposal.status != 'executed' or proposal.action != 'run_vast_optimizer'
            or payload.get('kind') != KIND or payload.get('version') != 'v9' or result.get('kind') != KIND
            or service._digest(dict(action=proposal.action, name=proposal.name, payload=payload)) != proposal.payload_digest
            or (not result.get('unconfirmed_job_id') and ids != expected)
            or ids != expected[:len(ids)]):
        raise HTTPException(409, 'Invalid experiment approval')
    path = service._owner_path(service.proposal_root, proposal.owner, proposal.id).with_suffix('.study')
    return path, ids


def _load(service, path, proposal, ids):
    """Recover progress without reconstructing any paid submission."""
    if path.exists():
        state = service._read_private_json(path, service.proposal_root)
        if (state['digest'] != proposal.payload_digest or [f['job_id'] for f in state['folds']] != ids):
            raise HTTPException(409, 'Unexpected experiment checkpoint')
        return state
    return dict(digest=proposal.payload_digest, status='running',
                folds=[dict(job_id=job, status='waiting') for job in ids])


def advance(service, proposal, conversation_id, item):
    """Advance the monitored approval without any further paid operations."""
    path, ids = _state(service, proposal)
    if (proposal.conversation_id != conversation_id or item['ids'] != ids
            or item['version'] != 'v9' or proposal.result.get('unconfirmed_job_id')):
        raise HTTPException(409, 'Unexpected experiment watch')
    with advisory_file_lock(path):
        state = _load(service, path, proposal, ids)
        if state['status'] == 'running':
            try:
                service.require_action_context(proposal.owner, conversation_id)
                if time.time() - state.get('progress', item['created']) > 7 * 86400:
                    state['status'] = 'expired'
                    _save(service, path, state)
                else:
                    _step(service, proposal, state, path)
            except Exception as exc:
                _log(SERVICE, f'Holdout experiment halted ({type(exc).__name__})', level='ERROR')
                state['status'] = 'halted'
                _save(service, path, state)
        if state['status'] != 'running':
            return (f"PB9 rotating holdouts {state['status']}. Read get_pb9_holdout_experiment with proposal_id "
                    f"{proposal.id}. Compare training and unseen results by fold and exchange. Report incomplete "
                    "coverage and failures. Each candidate has only its own unseen block. No new actions or retries.")


def report(service, proposal):
    """Return compact comparable evidence without exposing raw configurations or paths."""
    path, ids = _state(service, proposal)
    with advisory_file_lock(path):
        state = _load(service, path, proposal, ids)
    folds, ranked = [], []
    for index, fold in enumerate(state['folds']):
        summary = dict(fold, holdout=proposal.config['periods'][index], winners=[])
        for winner in fold.get('winners', []):
            row = {k: v for k, v in winner.items() if k != 'config'}
            tests = row['tests']
            if (len(tests) == len(proposal.config['source']['backtest']['exchanges'])
                    and all(t['status'] == 'complete' for t in tests)):
                worst = dict(min_cagr=min(t['cagr'] for t in tests), max_drawdown=max(t['drawdown'] for t in tests),
                             max_recovery_days=max(t['recovery_days'] for t in tests))
                row['holdout_worst'] = worst
                combined = {k: reduce(worst[k], row['training'][k]) for k, reduce in (
                    ('min_cagr', min), ('max_drawdown', max), ('max_recovery_days', max))}
                ranked.append(dict(fold=index + 1, candidate=row['candidate'], **combined))
            summary['winners'].append(row)
        folds.append(summary)
    ranked.sort(key=lambda r: (-r['min_cagr'], r['max_drawdown'], r['max_recovery_days']))
    return dict(status='interrupted' if proposal.result.get('unconfirmed_job_id') else state['status'],
                expected_folds=len(proposal.config['periods']), total_budget=proposal.config['total_budget'],
                unconfirmed_job_id=proposal.result.get('unconfirmed_job_id'), folds=folds, ranked=ranked,
                method='Worst training and holdout CAGR across exchanges first, then worst drawdown and recovery. '
                       'Only one unseen block per candidate. Exploratory comparison, not a forward test.')
