"""Independent PB9 backtest variants and review boundaries."""
import asyncio
import copy

import pytest
from fastapi import HTTPException

from backend.ai.ai_capabilities import AICapabilityService
from backend.ai.ai_pb9_backtests import _variant

QTY = 'bot.global.strategy.ema_anchor.base_qty_fraction'
TWE = 'bot.global.risk.total_wallet_exposure_limit_ratio'
RESOURCE = 'pbgui://backtest/v9/' + 'c' * 32


@pytest.fixture(autouse=True)
def isolated_batch_writer(monkeypatch):
    """Keep service-only approval tests on their existing mocked queue adapter."""
    from api import backtest_v9 as bt

    def publish(bodies, cancel):
        """Observe approved rows without touching native runtime files."""
        return [bt._enqueue(body, cancel) for body in bodies]

    monkeypatch.setattr(bt, '_enqueue_batch', publish)


SOURCE = {
    'bot': {'global': {'strategy': {'ema_anchor': {'base_qty_fraction': .055}},
                       'risk': {'total_wallet_exposure_limit_ratio': 7.99}}},
    'backtest': {'start_date': '2025-01-16', 'end_date': '2026-11-30',
                 'exchanges': ['bybit', 'hyperliquid'], 'starting_balance': 100000},
    'optimize': {'bounds': {'global': {'strategy': {'ema_anchor': {'base_qty_fraction': [.01, .08, .001]}}}}},
}


def test_pb9_result_rerun_accepts_storage_alias_without_changing_scope(exchange_batch, monkeypatch):
    """A download's USDM identifier maps to the same native venue before review and approval."""
    service, sources, validated, queued = exchange_batch
    monkeypatch.setattr(service._optimizer_api('v9').native, 'exchanges',
                        lambda: {'backtest': ['bybit', 'binance']})
    args = dict(version='v9', resource=service._virtual_uri('backtest', 'v9', next(iter(sources))),
                exchanges=['binanceusdm'])
    async def scenario():
        try:
            created = await service.dispatch('a'*32, 'b'*32, 'propose_backtest_from_result', args)
            assert created['preview']['exchanges'] == ['binance']
            assert not queued and len(validated) == 1
            proposal = service.proposals[created['proposal_id']]
            result = await service.approve('a'*32, proposal.id, proposal.payload_digest, 'b'*32)
            assert result['queued_count'] == len(queued) == 1
            assert queued[0]['config']['backtest']['exchanges'] == ['binance']
            assert args['exchanges'] == ['binanceusdm']
            from backend.ai.ai_capabilities import AICapabilityError
            with pytest.raises(AICapabilityError, match='Duplicate PB9 result or exchange'):
                await service.dispatch('a'*32, 'b'*32, 'propose_backtest_from_result',
                                       {**args, 'exchanges':['binance','binanceusdm']})
            assert len(queued) == len(validated) == 1
        finally:
            await service.shutdown()
    asyncio.run(scenario())


@pytest.mark.parametrize('change', [
    {'path': QTY, 'value': True}, {'path': QTY, 'value': float('nan')},
    {'path': QTY, 'value': .055}, {'path': QTY, 'value': .05, 'other': 1},
    {'path': 'backtest.starting_balance', 'value': 1},
    {'path': 'bot.global.risk.missing', 'value': 1}, {'path': '../config', 'value': 1},
])
def test_invalid_variant(change):
    """Forbid arbitrary edits, new leaves and ineffective changes."""
    with pytest.raises(HTTPException):
        _variant(SOURCE, change)


def test_pb9_variant_approval(tmp_path, monkeypatch):
    """Only approval queues immutable independent jobs and replay cannot duplicate them."""
    from api import backtest_v9 as bt
    service = AICapabilityService(tmp_path / 'review')
    source = copy.deepcopy(SOURCE)
    queued, validated = [], []
    owner, chat = 'a' * 32, 'b' * 32

    def resolve(kind, version, resource):
        """Require the exact PB9 result."""
        assert (kind, version, resource) == ('backtest', 'v9', RESOURCE)
        return {'path': str(tmp_path), 'config_name': 'original'}

    def enqueue(body, cancel):
        """Record the native queue body in memory only."""
        queued.append(body)
        return {'filename': body['operation_id']}

    monkeypatch.setattr(service, '_resolve_listed_resource', resolve)
    monkeypatch.setattr(bt, '_result', lambda path: tmp_path)
    monkeypatch.setattr(bt, '_result_source', lambda directory: source)
    monkeypatch.setattr(bt, '_read', lambda path: SOURCE)
    monkeypatch.setattr(bt, '_result_config_view', lambda document: document)
    monkeypatch.setattr(bt, '_native', lambda config, cancel: validated.append(config))
    monkeypatch.setattr(bt, '_enqueue', enqueue)
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': True})

    async def scenario():
        """Check the public proposal and the private approved snapshot."""
        try:
            args = {'resource': RESOURCE, 'version': 'v9',
                    'variants': [{'path': QTY, 'value': .11}, {'path': TWE, 'value': 4}]}
            created = await service.dispatch(owner, chat, 'propose_pb9_backtest_variants', args)
            preview = created['preview']
            assert preview['may_start_immediately'] and preview['job_count'] == 2
            assert 'warning' in preview['variants'][0] and 'warning' not in preview['variants'][1]
            assert str(tmp_path) not in str(preview)
            assert not queued and len(validated) == 2 and source == SOURCE
            source['backtest']['starting_balance'] = 1
            proposal = service.proposals[created['proposal_id']]
            result = await service.approve(owner, proposal.id, proposal.payload_digest, chat)
            assert result == await service.approve(owner, proposal.id, proposal.payload_digest, chat)
            assert result['source_resource'] == RESOURCE and result['compare_after_completion']
            assert len(queued) == 2 and queued[0]['operation_id'] != queued[1]['operation_id']
            for index, change in enumerate(args['variants']):
                assert queued[index]['config'] == validated[index] == _variant(SOURCE, change)[0]
            assert validated[0]['bot']['global']['risk']['total_wallet_exposure_limit_ratio'] == 7.99
            assert validated[1]['bot']['global']['strategy']['ema_anchor']['base_qty_fraction'] == .055
        finally:
            await service.shutdown()

    asyncio.run(scenario())


def test_training_baseline(tmp_path, monkeypatch):
    """Exercise review, idempotent local queueing and conversation-scoped suite reporting."""
    import json
    from backend.ai.ai_capabilities import AICapabilityError
    from api import backtest_v9 as bt
    service = AICapabilityService(tmp_path / 'review')
    owner, chat = 'a' * 32, 'b' * 32
    windows = [dict(label=f'train_0{i}', start_date=f'2025-0{i}-01', end_date=f'2025-0{i}-28')
               for i in range(2, 6)]
    optimizer = {'backtest': {'suite_enabled': True, 'scenarios': windows},
                 'pbgui': {'scenario_template': {'holdout_scenarios': [
                     dict(label='holdout_01', start_date='2025-06-01', end_date='2025-07-01')]}}}
    monkeypatch.setattr(bt, 'PBGDIR', tmp_path)
    monkeypatch.setattr(service, '_resolve_listed_resource', lambda *a: {'path': str(tmp_path), 'config_name': 'base'})
    monkeypatch.setattr(service, '_optimizer_config_payload', lambda *a: {'config': optimizer})
    monkeypatch.setattr(bt, '_result', lambda path: tmp_path)
    monkeypatch.setattr(bt, '_result_source', lambda directory: SOURCE)
    monkeypatch.setattr(bt, '_result_config_view', lambda document: document)
    (tmp_path / 'config.json').write_text(json.dumps(SOURCE))
    monkeypatch.setattr(bt, '_native', lambda config, cancel: (copy.deepcopy(config), {'commit': 'a'*40}))
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': False})
    monkeypatch.setattr(bt, '_save_source', lambda path, config, cancel: path.write_text(json.dumps(config)))
    monkeypatch.setitem(SOURCE, 'config_version', 'v9.0.0')

    async def scenario():
        """Check evidence against exactly the approved windows and job."""
        try:
            args = dict(resource=RESOURCE, version='v9', optimizer_name='study', drawdown_margin=.03, drawdown_cap=.15)
            created = await service.dispatch(owner, chat, 'propose_pb9_training_baseline', args)
            assert created['preview']['training_windows'] == windows and not bt._queue()
            proposal = service.proposals[created['proposal_id']]
            result = await service.approve(owner, proposal.id, proposal.payload_digest, chat)
            assert result == await service.approve(owner, proposal.id, proposal.payload_digest, chat)
            job = result['job_id']
            item = bt._read(bt._job_path(job))
            assert item['config_snapshot']['bot'] == SOURCE['bot']
            assert item['config_snapshot']['backtest']['end_date'] == '2025-05-28'
            assert len(bt._queue()) == 1
            query = {'proposal_id': proposal.id}
            tool = 'get_pb9_training_baseline'
            with pytest.raises(AICapabilityError):
                await service.dispatch(owner, 'd'*32, tool, query)
            assert (await service.dispatch(owner, chat, tool, query))['status'] == 'queued'
            from backend.ai import ai_job_followups as followups
            watch = followups.subscription(proposal.id, result)
            assert followups.completion(owner, proposal.id, watch) is None
            bt._job_path(job, '.state.json').write_text('{"returncode":0}')
            assert 'get_pb9_training_baseline' in followups.completion(owner, proposal.id, watch)
            root = bt._root('results') / item['name'] / job / 'suite_runs' / 'run'
            root.mkdir(parents=True)
            labels = [w['label'] for w in windows]
            metrics = {key: {'scenarios': dict.fromkeys(labels, 1)} for key in (
                'backtest_completion_fraction', 'drawdown_max_fraction_strategy_equity',
                'cagr_fraction_strategy_equity', 'fills_gap_max_days', 'fills_gap_time_weighted_mean_hours',
                'ulcer_index_fraction_strategy_equity', 'peak_recovery_max_days_strategy_equity')}
            summary = {'meta': {'scenarios': labels}, 'suite_metrics': {'metrics': metrics}}
            for dd, limit in [(.11, .14), (.14, .15)]:
                metrics['drawdown_max_fraction_strategy_equity']['scenarios'] = dict(zip(labels, [.07,.08,dd,.09]))
                (root / 'suite_summary.json').write_text(json.dumps(summary))
                report = await service.dispatch(owner, chat, tool, query)
                assert report['suggested_common_drawdown_limit'] == pytest.approx(limit)
                assert len(report['windows']) == 4
                assert report['windows'][0]['suggested_drawdown_limit'] == pytest.approx(.10)
            metrics['backtest_completion_fraction']['scenarios'][labels[0]] = .5
            (root / 'suite_summary.json').write_text(json.dumps(summary))
            with pytest.raises(AICapabilityError):
                await service.dispatch(owner, chat, tool, query)
        finally:
            await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('change', [{'label': 'holdout_01'}, {'label': 'full_range'}, {'end_date': '2026-02-01'},
                                    {'start_date': '2025-02-30'}, {'overrides': {}}])
def test_reject_ambiguous_calendar(change):
    """Never train on a holdout, invalid date or modified policy."""
    from backend.ai.ai_pb9_backtests import _training_windows
    row = dict(label='train_01', start_date='2025-02-01', end_date='2025-03-01')
    row.update(change)
    config = {'backtest': {'suite_enabled': True, 'scenarios': [row]},
              'pbgui': {'scenario_template': {'holdout_scenarios': [
                  dict(start_date='2026-01-01', end_date='2026-02-01')]}}}
    with pytest.raises(HTTPException):
        _training_windows(config, SOURCE['backtest'])


@pytest.mark.parametrize('mode,per_candidate', [('full_timerange', 1), ('holdout', 1),
                                                ('holdout_and_full_timerange', 2),
                                                ('configured', 1), ('configured_and_holdout_and_full_timerange', 3)])
def test_pb9_pareto_review_and_local_queue(tmp_path, monkeypatch, mode, per_candidate):
    """The exact selected PB9 snapshots must survive approval, edits and retries."""
    from backend.ai.ai_capabilities import AICapabilityError
    from api import backtest_v9 as bt
    from api.optimize_v9 import engine
    service = AICapabilityService(tmp_path / 'review')
    owner, chat = 'a' * 32, 'b' * 32
    run = service._virtual_uri('optimizer-run', 'v9', 'run')
    rows = [{'name': f'candidate_{i}', 'path': f'run/pareto/{i}.json'} for i in range(6)]
    ids = [service._virtual_uri('pareto', 'v9', row['path']) for row in rows]
    config = copy.deepcopy(SOURCE)
    config['backtest'].update(suite_enabled=True, scenarios=[{'label': 'training'}])
    config['coin_overrides'] = {'BTC': {'bot': {}}}
    holdout = {'label': 'final', 'start_date': '2026-10-01', 'end_date': '2026-11-30'}
    queued, validated = [], []

    def enqueue(body, cancel):
        """Record only synthetic native job identities."""
        queued.append(body)
        return {'filename': body['operation_id']}

    monkeypatch.setattr(service, '_resolve_listed_resource', lambda *args: {'path': 'run', 'name': 'optimizer'})
    monkeypatch.setattr(engine, 'list_paretos', lambda *a, **kw: {'paretos': rows})
    monkeypatch.setattr(engine, 'get_pareto_file', lambda path, session: {
        'config': copy.deepcopy(config), 'validation_holdouts': [holdout]})
    monkeypatch.setattr(engine.native, 'exchanges', lambda: {'backtest': ['bybit', 'hyperliquid']})
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': True})
    monkeypatch.setattr(bt, '_native', lambda value, cancel: validated.append(copy.deepcopy(value)))
    monkeypatch.setattr(bt, '_enqueue', enqueue)

    async def scenario():
        """Check the public action boundary and its immutable review."""
        try:
            args = dict(version='v9', run_resource=run, candidate_resources=ids, validation_mode=mode)
            if mode.startswith('configured'):
                args['exchanges'] = ['bybit']
            tool = 'propose_pareto_backtests'
            foreign = service._virtual_uri('pareto', 'v9', 'other/pareto/7.json')
            with pytest.raises(AICapabilityError, match='unavailable'):
                await service.dispatch(owner, chat, tool, dict(args, candidate_resources=[foreign]))
            created = await service.dispatch(owner, chat, tool, args)
            preview = created['preview']
            assert preview['version'] == 'v9' and preview['validation_mode'] == mode
            assert preview['may_start_immediately'] and preview['job_count'] == 6 * per_candidate
            assert [row['resource'] for row in preview['candidates']] == ids
            assert not queued and len(validated) == preview['job_count']
            config['backtest']['starting_balance'] = 1
            proposal = service.proposals[created['proposal_id']]
            result = await service.approve(owner, proposal.id, proposal.payload_digest, chat)
            assert result == await service.approve(owner, proposal.id, proposal.payload_digest, chat)
            assert result['kind'] == 'pareto' and result['version'] == 'v9' and result['compare_after_completion']
            assert len(queued) == len({item['operation_id'] for item in queued}) == 6 * per_candidate
            assert [item['config'] for item in queued] == validated
            for item, detail in zip(queued, result['queued'], strict=True):
                settings = item['config']['backtest']
                assert settings['starting_balance'] == 100000 and item['config']['coin_overrides'] == config['coin_overrides']
                if 'exchange' in detail:
                    assert settings['exchanges'] == ['bybit'] and settings['suite_enabled']
                else:
                    assert 'scenarios' not in settings and 'suite_enabled' not in settings
                    assert settings['exchanges'] == SOURCE['backtest']['exchanges']
                    period = SOURCE['backtest'] if detail['validation'] == 'full_timerange' else holdout
                    assert all(settings[key] == period[key] for key in ('start_date', 'end_date'))
                    if mode == 'full_timerange':
                        assert detail['validation'] == mode
        finally:
            await service.shutdown()

    asyncio.run(scenario())


@pytest.fixture
def exchange_batch(tmp_path, monkeypatch):
    """Provide two synthetic PB9 sources through both managed resource catalogs."""
    from api import backtest_v9 as bt
    from api.optimize_v9 import engine

    service = AICapabilityService(tmp_path / 'review')
    rows = [{'path': f'results/{i}', 'config_name': key, 'name': key}
            for i, key in enumerate(('7de72703', '238827f3'))]
    sources = {}
    for index, item in enumerate(rows):
        source = copy.deepcopy(SOURCE)
        source['backtest']['end_date'] = '2026-12-25'
        source['coin_overrides'] = {'HYPE': {'bot': {'long': {'risk': {'limit': index + 1}}}}}
        sources[item['path']] = source
    queued, validated = [], []

    def pareto(path, session):
        """Include the Suite that must be removed for full-range tests."""
        config = copy.deepcopy(sources[path])
        config['backtest'].update(suite_enabled=True, scenarios=[{'label': f'train-{i}'} for i in range(8)])
        return {'config': config}

    def enqueue(body, cancel):
        """Capture only offline, fake queue operations."""
        queued.append(body)
        return {'filename': body['operation_id']}

    monkeypatch.setattr(service, '_native_backtest_results', lambda limit: {'results': rows})
    monkeypatch.setattr(engine, 'list_results', lambda session: {'results': [{'path': 'run', 'name': 'sweep'}]})
    monkeypatch.setattr(engine, 'list_paretos', lambda *a, **kw: {'paretos': rows})
    monkeypatch.setattr(engine, 'get_pareto_file', pareto)
    monkeypatch.setattr(engine.native, 'exchanges', lambda: {'backtest': ['bybit', 'hyperliquid']})
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': True})
    monkeypatch.setattr(bt, '_result', lambda path: tmp_path / path)
    monkeypatch.setattr(bt, '_result_source', lambda directory: sources[str(directory.relative_to(tmp_path))])
    monkeypatch.setattr(bt, '_read', lambda path: sources[str(path.parent.relative_to(tmp_path))])
    monkeypatch.setattr(bt, '_result_config_view', lambda document: document)
    monkeypatch.setattr(bt, '_native', lambda config, cancel: validated.append(copy.deepcopy(config)))
    monkeypatch.setattr(bt, '_enqueue', enqueue)
    return service, sources, validated, queued


@pytest.mark.parametrize('origin', ['pareto', 'result', 'custom_dates', 'different_dates', 'single'])
def test_pb9_continuous_exchange_batch(exchange_batch, origin, tmp_path):
    """Two candidates × two exchanges give exactly four jobs without training or merged data."""
    service, sources, validated, queued = exchange_batch
    owner, chat = 'a' * 32, 'b' * 32
    args = {'version': 'v9', 'exchanges': ['Bybit', 'hyperliquid']}
    kind = 'pareto' if origin == 'pareto' else 'backtest'
    ids = [service._virtual_uri(kind, 'v9', path) for path in sources]
    if origin == 'pareto':
        tool = 'propose_pareto_backtests'
        args.update(run_resource=service._virtual_uri('optimizer-run', 'v9', 'run'),
                    candidate_resources=ids, validation_mode='full_timerange')
    else:
        tool = 'propose_backtest_from_result'
        if origin == 'single':
            ids = ids[:1]
            args.update(resource=ids[0], exchanges=['bybit'])
        else:
            args.update(resources=ids)
        if origin == 'custom_dates':
            args.update(start_date='2026-09-01', end_date='2026-11-30')
        if origin == 'different_dates':
            sources['results/1']['backtest']['start_date'] = '2025-05-01'
    original = copy.deepcopy(sources)
    count = 1 if origin == 'single' else 4

    async def scenario():
        """Exercise real tool dispatch, digest-bound approval and idempotent replay."""
        try:
            created = await service.dispatch(owner, chat, tool, args)
            preview = created['preview']
            assert preview['per_exchange'] and preview['job_count'] == len(validated) == count
            assert preview['may_start_immediately'] and not queued and sources == original
            assert preview['exchanges'] == [exchange.lower() for exchange in args['exchanges']]
            assert [row['resource'] for row in preview['candidates']] == ids
            assert ('start_date' in preview) == (origin != 'different_dates')
            assert str(tmp_path) not in str(preview)
            proposal = service.proposals[created['proposal_id']]
            sources.clear()
            result = await service.approve(owner, proposal.id, proposal.payload_digest, chat)
            assert await service.approve(owner, proposal.id, proposal.payload_digest, chat) == result
            assert result['compare_after_completion'] == (count >= 2)
            assert result['queued_count'] == len(queued) == count
            assert len({body['operation_id'] for body in queued}) == len({body['name'] for body in queued}) == count
            assert [body['config'] for body in queued] == validated
            expected = [(resource, exchange) for resource in ids for exchange in preview['exchanges']]
            assert [(row['resource'], row['exchange']) for row in result['queued']] == expected
            for i, body in enumerate(queued):
                source = original[f'results/{i // 2}']
                cfg = body['config']
                assert cfg['bot'] == source['bot'] and cfg['coin_overrides'] == source['coin_overrides']
                bt = cfg['backtest']
                assert bt['exchanges'] == [expected[i][1]]
                assert 'scenarios' not in bt and 'suite_enabled' not in bt
                for key in ('start_date', 'end_date'):
                    assert bt[key] == preview['candidates'][i // 2][key] == args.get(key, source['backtest'][key])
        finally:
            await service.shutdown()

    asyncio.run(scenario())


@pytest.mark.parametrize('change', [
    {'resources': []}, {'resources': [RESOURCE]}, {'resource': RESOURCE}, {'start_date': '2026-02-01'},
    {'start_date': '2026-02-30', 'end_date': '2026-03-01'}, {'exchanges': []}, {'exchanges': ['unknown']},
    {'exchanges': ['BYBIT', 'bybit']}, {'exchanges': [None]}, {'config': {}}, {'resources': [RESOURCE] * 501},
])
def test_pb9_invalid_exchange_batch(exchange_batch, change):
    """Reject malformed, unavailable or oversized batches before offering approval."""
    from backend.ai.ai_capabilities import AICapabilityError
    service, sources, validated, queued = exchange_batch
    args = {'version': 'v9', 'resources': [service._virtual_uri('backtest', 'v9', key) for key in sources],
            'exchanges': ['bybit', 'hyperliquid'], **change}
    with pytest.raises(AICapabilityError):
        asyncio.run(service.dispatch('a' * 32, 'b' * 32, 'propose_backtest_from_result', args))
    assert not service.proposals and not queued and not validated


@pytest.mark.parametrize('failure', ['suite', 'mismatch', 'last_job', 'duplicate', 'oversized_pareto'])
def test_exchange_batch_rejects_whole_request(exchange_batch, monkeypatch, failure):
    """An invalid source or final exchange cannot leave a partial review or queued work."""
    from backend.ai.ai_capabilities import AICapabilityError
    from api import backtest_v9 as bt

    service, sources, validated, queued = exchange_batch
    ids = [service._virtual_uri('backtest', 'v9', key) for key in sources]
    args = {'version': 'v9', 'resources': ids, 'exchanges': ['bybit', 'hyperliquid']}
    tool = 'propose_backtest_from_result'
    if failure == 'suite':
        sources['results/1']['backtest']['suite_enabled'] = True
    elif failure == 'mismatch':
        monkeypatch.setattr(bt, '_read', lambda path: {**SOURCE, 'coin_overrides': {}})
    elif failure == 'duplicate':
        args['resources'] = [ids[0], ids[0]]
    elif failure == 'oversized_pareto':
        tool = 'propose_pareto_backtests'
        args.pop('resources')
        args.update(validation_mode='full_timerange', run_resource=service._virtual_uri('optimizer-run', 'v9', 'run'),
                    candidate_resources=[service._virtual_uri('pareto', 'v9', str(i)) for i in range(501)])
    else:
        def fail_last(config, cancel):
            """Reject only the last native config after validating the preceding three."""
            validated.append(config)
            if len(validated) == 4:
                raise HTTPException(422, 'Last job is invalid')
        monkeypatch.setattr(bt, '_native', fail_last)
    with pytest.raises(AICapabilityError, match='1000 jobs' if failure == 'oversized_pareto' else None):
        asyncio.run(service.dispatch('a' * 32, 'b' * 32, tool, args))
    assert len(validated) == (4 if failure == 'last_job' else 0)
    assert not service.proposals and not queued


def test_claude_receives_pb9_exchange_options(exchange_batch):
    """Claude must see both paths and the precise meaning of explicit exchanges."""
    service = exchange_batch[0]
    tools = {item['name']: item for item in service.messages_tools()}
    for edit in [tools['prepare_pb9_backtest_drafts']['input_schema']['properties']['changes']['items'],
                 tools['propose_pb9_backtest_variants']['input_schema']['properties']['variants']['items']
                 ['anyOf'][1]['properties']['changes']['items']]:
        assert {'type': 'boolean'} in edit['properties']['value']['anyOf']
    reruns = tools['propose_backtest_from_result']['input_schema']
    assert 'v9' in reruns['properties']['version']['enum']
    assert 'resources' in reruns['properties'] and reruns['required'] == ['version', 'exchanges']
    assert 'full_timerange with exchanges' in tools['propose_pareto_backtests']['description']


@pytest.mark.parametrize('invalid', [1, 'true', None, False])
def test_unstuck_requires_real_changed_boolean(invalid):
    """Reject coercion, unchanged values and edits to unrelated boolean fields."""
    source = {'bot': {'global': {'risk': {'unstuck': {'enabled': False}, 'other': False}}}}
    with pytest.raises(HTTPException):
        _variant(source, {'path': 'bot.global.risk.unstuck.enabled', 'value': invalid})
    with pytest.raises(HTTPException):
        _variant(source, {'path': 'bot.global.risk.other', 'value': True})


def test_unsaved_pb9_drafts_from_separate_results(tmp_path, monkeypatch):
    """One chat action prepares two native owner-only drafts, preserving both sources."""
    import json
    from backend.ai.ai_chat import AIChatService, owner_key
    from api import backtest_v9 as bt
    from backend.ai import ai_pb9_backtests

    resources = [RESOURCE, RESOURCE.replace('c'*32, 'd'*32)]
    sources = {}
    for resource, exchange in zip(resources, ['bybit', 'hyperliquid']):
        source = copy.deepcopy(SOURCE)
        source['backtest'].update(exchanges=[exchange], end_date='2026-12-25')
        source['bot']['global']['risk']['unstuck'] = dict(enabled=False, exposure_trigger_ratio=.5526,
                                                         loss_allowance_fraction=.0037)
        sources[resource] = source
    original = copy.deepcopy(sources)
    changes = [{'path': 'bot.global.risk.unstuck.' + field, 'value': value}
               for field, value in [('enabled', True), ('exposure_trigger_ratio', .20), ('loss_allowance_fraction', .01)]]
    args = dict(version='v9', resources=resources, changes=changes)
    monkeypatch.setattr(bt, '_drafts', {})
    monkeypatch.setattr(ai_pb9_backtests, '_source', lambda service, a:
                        (a['resource'], {'config_name': 'example'}, sources[a['resource']]))
    checked = []
    monkeypatch.setattr(bt, '_native', lambda config, cancel: checked.append(config))
    monkeypatch.setattr(bt, '_enqueue', lambda *a: pytest.fail('Unexpected queue operation'))

    def fetch(draft_id, user):
        """Exercise the authenticated worker's private draft lookup."""
        body = json.dumps({'args': {'id': draft_id, 'owner': user}, 'body': {}}).encode()
        return bt._operation('bt9_draft_get', bt.PB9CancelSignal(), body)['config']

    async def scenario():
        """Keep draft IDs in the originating chat and remove them from provider results."""
        service = AIChatService(tmp_path / 'chat')
        service.capabilities = AICapabilityService(tmp_path / 'caps')
        owner = owner_key('alice')
        chat = await service._conversation(owner, 'opencode-go', 'model', None)
        try:
            result = await service.capabilities.dispatch(owner, chat.id, 'prepare_pb9_backtest_drafts', args)
            await service._capture_ui_action(owner, chat.id, result, wait_for_browser=True)
            assert 'ui_action' not in result and 'draft_id' not in json.dumps(result)
            assert result['status'] == 'drafts_ready' and not service.capabilities.proposals
            links = chat.ui_actions[0]['payload']['drafts']
            assert len(links) == len(checked) == 2
            for i, link in enumerate(links):
                expected = copy.deepcopy(original[resources[i]])
                expected['bot']['global']['risk']['unstuck'].update(enabled=True, exposure_trigger_ratio=.2,
                                                                   loss_allowance_fraction=.01)
                token = link['draft_id']
                assert fetch(token, 'alice') == checked[i] == expected
                with pytest.raises(HTTPException) as denied:
                    fetch(token, 'bob')
                assert denied.value.status_code == 404
                bt._drafts[token]['created'] -= 601
                with pytest.raises(HTTPException):
                    fetch(token, 'alice')
            assert sources == original
            bt._drafts.clear()
            sources[resources[1]]['bot']['global']['risk']['unstuck']['enabled'] = 'invalid boolean source'
            with pytest.raises(HTTPException):
                ai_pb9_backtests.prepare_drafts(service.capabilities, owner, args)
            assert not bt._drafts
        finally:
            await service.shutdown()
    asyncio.run(scenario())


@pytest.mark.parametrize('reject_last', [False, True])
def test_generic_parameters_are_natively_validated_and_only_approved_jobs_run(tmp_path, monkeypatch, reject_last):
    """Divider and list edits use native validation, atomic proposal creation and exact approved snapshots."""
    from backend.ai import ai_pb9_backtests as variants
    from backend.ai.ai_capabilities import AICapabilityError
    from api import backtest_v9 as bt
    service = AICapabilityService(tmp_path / 'review')
    source = copy.deepcopy(SOURCE)
    source['backtest']['balance_sample_divider'] = 60
    checked, queued = [], []
    owner, chat = 'a' * 32, 'b' * 32
    monkeypatch.setattr(variants, '_source', lambda *_: (RESOURCE, {'config_name': 'original'}, source))
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': False})

    def validate(config, cancel):
        """Native rejection of one candidate must prevent publishing/queueing any candidate."""
        checked.append(copy.deepcopy(config))
        if reject_last and config['backtest']['exchanges'] == ['binance']:
            raise HTTPException(422, 'Native rejected last candidate')

    def enqueue(body, cancel):
        """Observe exactly what the already-approved native writer receives."""
        queued.append(copy.deepcopy(body))
        return {'filename': body['operation_id']}

    monkeypatch.setattr(bt, '_native', validate)
    monkeypatch.setattr(bt, '_enqueue', enqueue)
    args = {'version': 'v9', 'resource': RESOURCE, 'variants': [
        {'path': 'backtest.balance_sample_divider', 'value': 1},
        {'path': 'backtest.exchanges', 'value': ['binance']}]}

    async def run():
        try:
            if reject_last:
                with pytest.raises(AICapabilityError, match='Native rejected'):
                    await service.dispatch(owner, chat, 'propose_pb9_backtest_variants', args)
                assert len(checked) == 2 and not queued and not service.proposals
                return
            result = await service.dispatch(owner, chat, 'propose_pb9_backtest_variants', args)
            assert not queued and len(checked) == 2
            item = service.proposals[result['proposal_id']]
            await service.approve(owner, item.id, item.payload_digest, chat)
            await service.approve(owner, item.id, item.payload_digest, chat)
            assert len(queued) == 2
            assert [body['config'] for body in queued] == checked
            assert queued[0]['config']['backtest']['exchanges'] == SOURCE['backtest']['exchanges']
            assert queued[1]['config']['backtest']['balance_sample_divider'] == 60
            assert source['backtest']['balance_sample_divider'] == 60
        finally:
            await service.shutdown()
    asyncio.run(run())


@pytest.mark.parametrize('count', [15, 20, 21])
def test_complete_twe_series_fits_one_review_and_keeps_original(count, monkeypatch):
    """The requested 15 TWE steps fit one bounded review; an oversized set is rejected."""
    from types import SimpleNamespace
    from backend.ai import ai_pb9_backtests as module
    from api import backtest_v9 as bt
    source = copy.deepcopy(SOURCE)
    validated = []
    monkeypatch.setattr(module, '_source', lambda *_: (RESOURCE, {'config_name': 'original'}, source))
    monkeypatch.setattr(bt, '_native', lambda config, cancel: validated.append(copy.deepcopy(config)))
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': True})
    changes = [{'path': TWE, 'value': 1 + i / 2} for i in range(count)]
    args = {'version': 'v9', 'resource': RESOURCE, 'variants': changes}
    if count > module.MAX_VARIANTS:
        with pytest.raises(HTTPException, match='1 to 20'):
            module.prepare(SimpleNamespace(), args)
        assert not validated
    else:
        payload, preview = module.prepare(SimpleNamespace(), args)
        assert preview['job_count'] == len(validated) == count
        assert [c['bot']['global']['risk']['total_wallet_exposure_limit_ratio'] for c in validated] == [c['value'] for c in changes]
        assert source == SOURCE and payload['variants'] == changes
