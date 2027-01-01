"""Reviewed public candle downloads and exact owner-bound PB9 queue starts."""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import re
from uuid import UUID

from fastapi import HTTPException

SERVICE = 'AIChat'
ACTIONS = {'download_market_data', 'start_backtest_queue'}


def continuation_jobs(result):
    """Expose only canonical native job IDs from an approved queue receipt."""
    rows = []
    for item in (result.get('queued') or [])[:1000]:
        name = item.get('filename') if isinstance(item, dict) else None
        try:
            if isinstance(name, str) and str(UUID(name)) == name:
                rows.append(dict(filename=name))
        except ValueError:
            continue
    return rows


def backtest_readiness(service, args):
    """Inspect the native result-derived plan, including warmup and reference markets."""
    from threading import Event
    from backend.ai.ai_pb9_backtests import _source
    from api import pb9_ohlcv_tools
    if (set(args) - {'resource', 'exchanges', 'start_date', 'end_date'}
            or ('start_date' in args) != ('end_date' in args)):
        raise HTTPException(422, 'Specify a result, exchanges and optionally both dates')
    exchanges = args.get('exchanges')
    allowed = service._optimizer_api('v9').native.exchanges()['backtest']
    if (not isinstance(exchanges, list) or not 1 <= len(exchanges) <= 5
            or any(not isinstance(ex, str) or ex not in allowed for ex in exchanges)
            or len(set(exchanges)) != len(exchanges)):
        raise HTTPException(422, 'Select 1–5 distinct native PB9 backtest exchanges')
    resource, _, config = _source(service, args)
    settings = config['backtest']
    settings['exchanges'] = list(exchanges)
    if 'start_date' in args:
        start, end = _date(args['start_date']), _date(args['end_date'])
        if start > end:
            raise HTTPException(422, 'Use ordered backtest dates')
        settings.update(start_date=start.isoformat(), end_date=end.isoformat())
    report = service._strip_paths(pb9_ohlcv_tools.preflight(config, Event()))

    def safe(value):
        """Redact embedded paths as well as dedicated path fields."""
        if isinstance(value, dict):
            return {key: safe(item) for key, item in value.items()
                    if not str(key).lower().endswith(('_dir', '_path'))}
        if isinstance(value, list):
            return [safe(item) for item in value]
        return service._path_free_error(value) if isinstance(value, str) else value

    return dict(resource=resource, exchanges=exchanges, report=safe(report),
                guidance='Check every market_data exchange/coin including BTC reference and warmup dates. '
                'Download missing public candles through reviewed proposals, then repeat this check. '
                'BTC reference is not a trading coin; preserve the strategy/universe. Do not assume another '
                'exchange’s BTC store covers this venue. Ask before shortening the trading period. '
                'This check does not download data, queue jobs or change the source configuration.')


def read_result_log(service, args):
    """Read the exact retained PB9 log via a listed result URI, without browser actions."""
    from api import backtest_v9 as bt
    from backend.ai.ai_chat import AIChatService
    from backend.core.secure_files import read_regular_file_nofollow
    if set(args) - {'resource', 'lines'}:
        raise HTTPException(422, 'Specify only the selected result resource and optional lines')
    count = args.get('lines', 120)
    if type(count) is not int or not 1 <= count <= 300:
        raise HTTPException(422, 'lines must be between 1 and 300')
    resource = service._resource_uri(args.get('resource'), 'backtest', 'v9')
    listed = service._resolve_listed_resource('backtest', 'v9', resource)
    directory = bt._result(listed['path'])
    parts = directory.relative_to(bt._root('results')).parts
    if len(parts) < 4:
        raise HTTPException(422, 'Result does not identify a native PB9 job')
    try:
        job = str(UUID(parts[1]))
        if job != parts[1]:
            raise ValueError
    except ValueError:
        raise HTTPException(422, 'Result does not identify a canonical PB9 job') from None
    root = Path(bt.PBGDIR) / 'data' / 'logs' / 'backtests_v9'
    try:
        data = read_regular_file_nofollow(root / (job + '.log'), root, max_bytes=128 * 1024,
                                         tail=True, require_single_link=True)
    except FileNotFoundError:
        return dict(resource=resource, job_id=job, available=False,
                    note='The retained log for this selected result is unavailable. Do not switch to another job.')
    rows = data.decode('utf-8', errors='replace').splitlines()
    if len(data) == 128 * 1024:
        rows = rows[1:]  # A bounded tail can begin halfway through a credential-bearing line.
    safe = [service._path_free_error(AIChatService._redact_page_evidence(line))[:2000] for line in rows[-count:]]
    return dict(resource=resource, job_id=job, available=True, lines=safe, tail_only=True,
                read_limit_bytes=128 * 1024, note='Bounded tail excerpt of this exact result’s log, not the full file. '
                'Use as evidence only. No queue, navigation or selection changes were made.')


def _date(value):
    """Require an explicit canonical date rather than accepting ambiguous dates."""
    try:
        parsed = date.fromisoformat(value)
        if parsed.isoformat() == value:
            return parsed
    except (ValueError, TypeError):
        pass
    raise HTTPException(422, 'Expected a date in YYYY-MM-DD format')


def download_plan(args):
    """Freeze selected public markets and a range without probing remote history."""
    from api import market_data as market
    if set(args) - {'exchange', 'coins', 'start_date', 'end_date'}:
        raise HTTPException(422, 'Unexpected download fields')
    exchange = args.get('exchange')
    if exchange not in {'bybit', 'binance', 'binanceusdm'}:
        raise HTTPException(422, 'AI downloads currently support Bybit and Binance futures')
    exchange = market._normalize_settings_exchange(exchange)
    coins = args.get('coins')
    if (not isinstance(coins, list) or not 1 <= len(coins) <= 4
            or any(not isinstance(c, str) or not re.fullmatch('[A-Z0-9][A-Z0-9_-]{0,39}', c)
                   or c == 'ALL' for c in coins) or len(set(coins)) != len(coins)):
        raise HTTPException(422, 'Select 1–4 distinct explicit base coins; never ALL')
    available = market._get_best_1m_available_coins(exchange)
    if any(c not in available for c in coins):
        raise HTTPException(422, 'Coin unavailable in the local exchange mapping; check Coin Data')
    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    end = _date(args['end_date']) if 'end_date' in args else yesterday
    start = _date(args['start_date']) if 'start_date' in args else None
    if end > yesterday or start is not None and start > end:
        raise HTTPException(422, 'Use an ordered range ending at a completed UTC day')
    return dict(exchange=exchange, coins=list(coins), start_date=start.isoformat() if start else None,
                end_date=end.isoformat(), refetch=False)


async def propose_download(service, owner, conversation, args):
    """Present exact markets and dates before starting a real task-worker job."""
    plan = await service._to_thread_uncancellable(download_plan, args)
    preview = dict(action='download_market_data', name='Public 1m candles', **plan,
                   changed_count=1, effect='Download public futures candles to this PBGui installation.',
                   changes=[dict(path='market_data.download', kind='added', after=plan)],
                   note='No remote history probe. Omitted start requests all history supported by the downloader. '
                        'After completion inspect coverage; never shorten a backtest without asking.')
    return await service._create_custom_proposal(owner, conversation, preview['action'], preview['name'], plan, preview)


def execute_download(proposal):
    """Use the existing downloader and a durable operation ID to avoid duplicate jobs."""
    from api import market_data as market
    plan = proposal.config
    body = dict(coins=plan['coins'], selected_only=True, start_day=(plan['start_date'] or '').replace('-', ''),
                end_day=plan['end_date'].replace('-', ''), refetch=False, operation_id=proposal.id)
    result = market.queue_best_1m_job(plan['exchange'], body, session=object())
    if result.get('success') is not True:
        raise HTTPException(409, 'Market data download could not be queued; inspect the Jobs monitor')
    return dict(proposal_id=proposal.id, action='download_market_data', status='executed', version='v9',
                job_id=result['job_id'], exchange=plan['exchange'], coins=plan['coins'])


async def owned_download(service, owner, conversation, args):
    """Read only this conversation's approved job and actual local candle coverage."""
    if set(args) != {'proposal_id'}:
        raise HTTPException(422, 'Specify the download proposal_id')
    proposal = await service._owned_proposal(owner, args['proposal_id'])
    if (proposal.conversation_id != conversation or proposal.action != 'download_market_data'
            or proposal.status != 'executed' or not proposal.result):
        raise HTTPException(404, 'Approved download not found in this conversation')
    return await service._to_thread_uncancellable(download_status, service, proposal)


def download_status(service, proposal):
    """Separate worker errors from shorter coverage; never claim remote exhaustion."""
    from backend.services.task_queue import get_job_by_id
    from api import market_data as market
    plan = proposal.config
    job_id = proposal.result['job_id']
    if not re.fullmatch(r'\d{1,12}-[a-f0-9]{10}', job_id):
        raise HTTPException(422, 'Invalid download receipt')
    job = get_job_by_id(job_id)
    if job is None:
        return dict(job_id=job_id, status='missing', coverage=None)
    meta = market._best_1m_exchange_meta(plan['exchange'])
    expected = dict(coins=plan['coins'], start_day=(plan['start_date'] or '').replace('-', ''),
                    end_day=plan['end_date'].replace('-', ''), refetch=False)
    if (job.get('id') != job_id or job.get('dedupe_key') != 'best_1m_' + proposal.id
            or job.get('type') != meta['job_type'] or job.get('exchange') != meta['queue_exchange']
            or job.get('payload') != expected):
        raise HTTPException(409, 'Download job changed after approval')
    status = str(job.get('status') or '')
    progress = job.get('progress') or {}
    # No raw worker logs, local paths or untrusted messages enter the chat.
    counts = {k: v for k, v in progress.items() if k in {
        'done', 'total', 'completed', 'failed', 'coins_done', 'coins_total', 'days_done', 'days_total', 'percent'
    } and type(v) in (int, float) and v == v and abs(v) < 10**12}
    result = dict(job_id=job_id, status=status, requested=plan, progress=counts, coverage=None,
                  market_type='USDT linear perpetual futures',
                  storage_exchange='binanceusdm' if plan['exchange'] == 'binance' else plan['exchange'])
    if status in {'done', 'completed'}:
        result['coverage'] = service._get_candle_inventory(dict(exchanges=[plan['exchange']], coins=plan['coins']))
        # Other PB8 caches can be longer than the newly requested dataset.
        # Only report the 1m store written by this downloader as its coverage.
        for row in result['coverage']['results']:
            datasets = [d for d in row['datasets'] if d.get('source') == '1m']
            row['datasets'] = datasets
            starts = [d['oldest_day'] for d in datasets if d.get('oldest_day')]
            ends = [d['newest_day'] for d in datasets if d.get('newest_day')]
            row.update(available=bool(starts and ends), start_date=min(starts) if starts else None,
                       end_date=max(ends) if ends else None)
        result['coverage']['scope'] = 'downloaded_market_data_1m'
        result['guidance'] = ('Inspect stored dates AND missing days. A successful job does not prove the requested '
                              'range is complete or the exchange has no older data. If coverage is shorter, explain '
                              'the observed bounds and ask whether to backtest that available range. Never silently '
                              'change dates. Before queueing use get_pb9_backtest_readiness for the result and target '
                              'exchange: include its warmup and BTC reference requirements. Failed downloads are '
                              'not evidence of listing dates; inspect errors before proposing another download.')
    elif status in {'failed', 'cancelled'}:
        result['error'] = service._path_free_error(str(job.get('error') or 'Download did not complete'))[:500]
    return result


async def approved_job_ids(service, owner, conversation):
    """Recover exact queue receipts server-side; other chats and owners never contribute."""
    async with service.state_lock:
        service._load_proposals_for_owner(owner)
        jobs = []
        for proposal in service.proposals.values():
            result = proposal.result or {}
            if (proposal.owner != owner or proposal.conversation_id != conversation
                    or proposal.action != 'queue_backtests' or proposal.status != 'executed'
                    or result.get('version') != 'v9'):
                continue
            rows = list(result.get('queued') or [])
            if result.get('job_id'):
                rows.append(dict(filename=result['job_id']))
            for row in continuation_jobs(dict(queued=rows)):
                if row['filename'] not in jobs:
                    jobs.append(row['filename'])
        return jobs


async def _source_job(service, owner, conversation, args):
    """Resolve the exact approved job without relying on the model retaining a proposal ID."""
    if set(args) - {'proposal_id', 'job_id'} or 'job_id' not in args:
        raise HTTPException(422, 'Specify the exact job_id')
    # Legacy proposal_id is only a hint. Authorization always comes from the
    # server-owned exact job receipt in this same owner/conversation, never that hint.
    if args['job_id'] not in await approved_job_ids(service, owner, conversation):
        raise HTTPException(404, 'Approved PB9 job not found in this conversation')
    return args['job_id']


def _job_identity(service, job):
    """Bind the launch to an immutable native queue snapshot and reject Loop jobs."""
    from api import backtest_v9 as bt
    row = bt._read(bt._job_path(job))
    if row.get('filename') != job or row.get('loop_id'):
        raise HTTPException(409, 'Only an independent PB9 backtest may start')
    return service._digest({k: row.get(k) for k in ('filename', 'operation_id', 'config_snapshot', 'commit', 'schema')})


async def propose_start(service, owner, conversation, args):
    """Review a single exact job without changing global Autostart preferences."""
    from api import backtest_v9 as bt
    job = await _source_job(service, owner, conversation, args)
    digest = await service._to_thread_uncancellable(_job_identity, service, job)
    status = await service._to_thread_uncancellable(lambda: bt._job_status(job)[0])
    if status != 'queued':
        raise HTTPException(409, 'Only a queued PB9 job may start')
    plan = dict(job_id=job, digest=digest)
    preview = dict(action='start_backtest_queue', version='v9', name=job, job_count=1, changed_count=1,
                   effect='Start this exact local PB9 backtest; shared CPU slot limits still apply.',
                   changes=[dict(path='backtest.start', kind='added', after=dict(job_id=job))])
    return await service._create_custom_proposal(owner, conversation, preview['action'], job, plan, preview)


async def owned_backtest_status(service, owner, conversation, args):
    """Read one approved job so the model can distinguish waiting, failure and success."""
    from api import backtest_v9 as bt
    if not args:
        jobs = await approved_job_ids(service, owner, conversation)
        def read_all():
            """Recover bounded actual statuses without listing unrelated queue jobs."""
            rows = []
            for identifier in jobs[-20:]:
                try:
                    _job_identity(service, identifier)
                    state = bt._job_status(identifier)[0]
                except HTTPException as exc:
                    if exc.status_code != 404:
                        raise
                    state = 'missing'
                rows.append(dict(job_id=identifier, status=state))
            return dict(jobs=rows, total=len(jobs), truncated=len(jobs) > 20,
                        note='These exact jobs were approved in this conversation. Use job_id alone for an exact reviewed start.')
        return await service._to_thread_uncancellable(read_all)
    job = await _source_job(service, owner, conversation, args)

    def read():
        """Read validated native state without exposing snapshots or host paths."""
        _job_identity(service, job)
        state = bt._job_status(job)[0]
        return dict(job_id=job, status=state, autostart=bool(bt._queue_settings()['autostart']),
                    note='Queueing is not starting. If queued with Autostart off, propose_start_pb9_backtest '
                         'can start this exact job after approval. Native shared CPU limits apply.')

    return await service._to_thread_uncancellable(read)


def execute_start(service, proposal, journal):
    """Revalidate immediately before launch, adopting an already-started exact job on replay."""
    from api import backtest_v9 as bt
    job = proposal.config['job_id']
    with bt._job_lock(job):
        if _job_identity(service, job) != proposal.config['digest']:
            raise HTTPException(409, 'PB9 job changed after review')
        state = bt._job_status(job)[0]
        if state == 'queued':
            if journal.get('start_requested'):
                raise HTTPException(409, 'Previous start outcome is uncertain; inspect Queue before a new proposal')
            journal['start_requested'] = True
            service._write_private_json(service.journal_root / f'{proposal.id}.json', journal)
            try:
                bt._start(job, bt.PB9CancelSignal())
            except bt._QueueCapacityUnavailable:
                # Native admission proves that no process could start.
                journal['start_requested'] = False
                service._write_private_json(service.journal_root / f'{proposal.id}.json', journal)
                raise
        elif state not in {'running', 'complete'}:
            raise HTTPException(409, 'PB9 job is no longer queued or running')
    return dict(proposal_id=proposal.id, action='start_backtest_queue', status='executed', version='v9', job_id=job)


def specs():
    """Advertise the same typed contracts to every supported AI provider."""
    def obj(properties, required):
        return dict(type='object', properties=properties, required=required, additionalProperties=False)
    identifier = dict(type='string', pattern='^[a-f0-9]{32}$')
    day = dict(type='string', pattern=r'^\d{4}-\d{2}-\d{2}$')
    return [dict(name='get_pb9_backtest_readiness', versions=['v9'],
                 description='Read the native OHLCV Readiness report for a selected PB9 result rerun on explicit '
                 'target exchanges and optional dates. Use before queueing and after downloads. Includes native '
                 'warmup and BTC reference requirements per exchange. Review missing downloads through '
                 'propose_market_data_download, then recheck. Never adds BTC to trading coins or changes dates.',
                 schema=obj(dict(resource=dict(type='string', pattern=r'^pbgui://backtest/v9/[a-f0-9]{32}$'),
                                 exchanges=dict(type='array', minItems=1, maxItems=5, uniqueItems=True,
                                                items=dict(type='string')),
                                 start_date=day, end_date=day), ['resource', 'exchanges'])),
            dict(name='read_pb9_backtest_log', versions=['v9'],
                 description='Read a bounded, credential-redacted retained log for the exact selected local PB9 '
                 'backtest result URI from page context or list_backtests. Prefer this for log analysis in Results. '
                 'Do not navigate to Queue, open other jobs or change the selection just to read this log. '
                 'Missing retained logs are reported explicitly; output is only a tail excerpt.',
                 schema=obj(dict(resource=dict(type='string', pattern=r'^pbgui://backtest/v9/[a-f0-9]{32}$'),
                                 lines=dict(type='integer', minimum=1, maximum=300)), ['resource'])),
            dict(name='propose_market_data_download', effect='execute',
                 description='Propose a real public futures 1m candle download for 1–4 explicit coins. '
                 'Omit start_date for all history supported by the existing downloader; no remote history probe. '
                 'Approval required. After completion use get_market_data_download and ask before shortening '
                 'a backtest to observed coverage. Preserve original strategy/configs; failed jobs are not listing evidence.',
                 schema=obj(dict(exchange=dict(type='string', enum=['bybit', 'binance', 'binanceusdm']),
                                 coins=dict(type='array', minItems=1, maxItems=4, uniqueItems=True,
                                            items=dict(type='string', pattern='^[A-Z0-9][A-Z0-9_-]{0,39}$')),
                                 start_date=day, end_date=day), ['exchange', 'coins'])),
            dict(name='get_market_data_download', description='Read this conversation’s approved download status, '
                 'safe progress and actual local coverage including gaps after completion. No downloads or date changes.',
                 schema=obj(dict(proposal_id=identifier), ['proposal_id'])),
            dict(name='propose_start_pb9_backtest', effect='execute', versions=['v9'],
                 description='Propose starting one exact queued PB9 backtest from a previous approved queue_backtests '
                 'proposal in this conversation, even with Autostart OFF. Does not change Autostart or CPU limits. '
                 'Pass the exact job_id; PBGui resolves the source approval server-side. If IDs were lost, call '
                 'get_pb9_backtest_job with no arguments. Legacy proposal_id is optional. Approval required.',
                 schema=obj(dict(proposal_id=identifier, job_id=dict(type='string', format='uuid')), ['job_id'])),
            dict(name='get_pb9_backtest_job', versions=['v9'],
                 description='Read exact native status and Autostart for a job from this conversation’s approved '
                 'queue_backtests receipt. Omit all arguments to recover the approved job IDs and actual statuses. '
                 'Pass job_id alone for one job; legacy proposal_id is optional. Never starts anything.',
                 schema=obj(dict(proposal_id=identifier, job_id=dict(type='string', format='uuid')), []))]
