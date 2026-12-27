"""Independent PB9 backtest variants and review boundaries."""
import asyncio
import copy

import pytest
from fastapi import HTTPException

from ai_capabilities import AICapabilityService
from ai_pb9_backtests import _variant

QTY = 'bot.global.strategy.ema_anchor.base_qty_fraction'
TWE = 'bot.global.risk.total_wallet_exposure_limit_ratio'
RESOURCE = 'pbgui://backtest/v9/' + 'c' * 32
SOURCE = {
    'bot': {'global': {'strategy': {'ema_anchor': {'base_qty_fraction': .055}},
                       'risk': {'total_wallet_exposure_limit_ratio': 7.99}}},
    'backtest': {'start_date': '2025-01-16', 'end_date': '2026-11-30',
                 'exchanges': ['bybit', 'hyperliquid'], 'starting_balance': 100000},
    'optimize': {'bounds': {'global': {'strategy': {'ema_anchor': {'base_qty_fraction': [.01, .08, .001]}}}}},
}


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
    from ai_capabilities import AICapabilityError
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
            import ai_job_followups as followups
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
    from ai_pb9_backtests import _training_windows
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
    from ai_capabilities import AICapabilityError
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
    monkeypatch.setattr(engine.native, 'exchanges', lambda: {'backtest': ['bybit']})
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
