"""Offline study approvals, native result comparison and bounded continuation."""
import asyncio
import copy
import json
from uuid import uuid4

import pytest
from fastapi import HTTPException

from backend.ai.ai_capabilities import AICapabilityService
from backend.ai.ai_job_followups import subscription
from backend.ai import ai_pb9_backtests as variants
from backend.ai import ai_strategy_metrics as metrics
from backend.ai import ai_strategy_study as study

PARAM = 'bot.long.strategy.trailing_martingale.entry.'
SOURCE = {'bot': {'long': {'strategy': {'trailing_martingale': {
    'entry': {'ema_gate_mode': 'initial', 'threshold_base': .02}}}}},
    'backtest': {'exchanges': ['hyperliquid'], 'starting_balance': 1000}}
REF = dict(daily={str(day): 1000 + day for day in range(100)}, drawdown=.3,
           final=1099, hsl_triggers=2, fills={'full': {}})


def test_grouped_changes():
    """Grouped edits preserve their input and reject repeated keys and invalid modes."""
    edits = [{'path': PARAM + 'ema_gate_mode', 'value': 'all'},
             {'path': PARAM + 'threshold_base', 'value': .03}]
    result, detail = variants._variant(SOURCE, {'changes': edits})
    assert len(detail['changes']) == 2 and result != SOURCE
    assert variants._lookup(SOURCE, edits[0]['path'].split('.')) == 'initial'
    for bad in (edits * 2, [dict(edits[0], value='never')], []):
        with pytest.raises(HTTPException):
            variants._variant(SOURCE, {'changes': bad})


def test_native_equivalence(monkeypatch):
    """Compare inherited policies while retaining a real changed strategy."""
    from api import backtest_v9 as bt
    from backend.pb9 import pb9_config

    def resolve(config, *args, **kwargs):
        """Expand one native default for the mock runtime."""
        return {'effective': {'bot': {'global': {}, **config['bot']}}}

    monkeypatch.setattr(bt, '_paths', lambda: dict(pb9dir='', pb9venv=''))
    monkeypatch.setattr(pb9_config, 'get_pb9_optimize_effective', resolve)
    expanded = copy.deepcopy(SOURCE)
    expanded['bot']['global'] = {}
    assert variants._same_bot(SOURCE, expanded)
    expanded['bot']['global']['changed'] = True
    assert not variants._same_bot(SOURCE, expanded)


def test_metrics(tmp_path):
    """Use every fill and actual shared calendar windows."""
    path = tmp_path / 'fills.csv'
    path.write_text('timestamp,type,pnl,fee_paid\n' + '1970-01-01,exit,4,-1\n' * 1200 +
                    '1970-01-10,exit,-6,-1\n')
    stats = metrics._fills(path, 9)
    assert stats['full']['exit']['count'] == 1201
    assert stats['7']['exit']['losses'] == -6 and stats['7']['exit']['count'] == 1
    comparison = metrics.compare(REF, REF, 'match')
    assert comparison['score'] == 0 and set(comparison['windows']) == {'7','14','28','60','90'}
    with pytest.raises(HTTPException):
        metrics.compare(REF, dict(REF, daily={'1': 1}), 'match')


@pytest.mark.parametrize('outcome,provider',
    [(v, None) for v in ('complete', 'stopped', 'changed', 'claude', 'invalid', 'interrupted')] +
    [('claude', p) for p in ('claude-code', 'chatgpt', 'opencode-go', 'opencode-zen', 'deepseek', 'openrouter')] +
    [('invalid', 'opencode-go'), ('interrupted', 'chatgpt')])
def test_review_and_resume(tmp_path, monkeypatch, outcome, provider):
    """Exercise real approval, restart, adaptive rounds, stopping and create-only saves."""
    from api import backtest_v9 as bt
    root = tmp_path / 'review'
    owner, chat = 'a' * 32, 'b' * 32
    jobs, saves = {}, []
    guided = outcome in ('claude', 'invalid', 'interrupted')
    source = copy.deepcopy(SOURCE)
    source['bot']['long']['strategy']['trailing_martingale']['close'] = {'threshold_base': .03}
    resource = 'pbgui://backtest/v9/' + 'c' * 32
    monkeypatch.setattr(bt, 'PBGDIR', tmp_path)
    monkeypatch.setattr(bt, '_result', lambda path: tmp_path)
    monkeypatch.setattr(bt, '_native', lambda config, cancel: (config, {'commit': 'test'}))
    monkeypatch.setattr(bt, '_runtime', lambda cancel: ({'commit': 'test'}, {}))
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': True})
    monkeypatch.setattr(variants, '_source', lambda *a: (resource, {'config_name': 'original', 'path': 'sample'}, source))
    monkeypatch.setattr(study, 'metrics', lambda *a: REF)
    monkeypatch.setattr(bt, '_job_status', lambda job: (jobs[job], None))

    def enqueue(body, cancel):
        """Publish inert queue entries only under the test root."""
        uid = str(uuid4())
        jobs[uid] = 'complete' if guided else 'queued'
        path = bt._job_path(uid)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(dict(body, filename=uid, commit='test', config_snapshot=body['config'])))
        folder = bt._root('results') / body['name'] / uid / 'exchange' / 'run'
        folder.mkdir(parents=True)
        (folder / 'analysis.json').touch()
        return {'filename': uid}

    def save(operation, cancel, raw):
        """Check that the operation cannot overwrite an existing config."""
        assert operation == 'bt9_save' and set(json.loads(raw)['body']) == {'config'}
        saves.append(json.loads(raw)['args']['name'])

    monkeypatch.setattr(bt, '_enqueue', enqueue)
    monkeypatch.setattr(bt, '_operation', save)

    async def scenario():
        """Resume from a fresh capability service and the persisted receipt."""
        service = AICapabilityService(root)
        args = dict(resource=resource, version='v9', max_backtests=6, save_top=2,
                    variants=[dict(path=PARAM+'threshold_base', value=v) for v in (.01, .04)])
        try:
            if guided:
                from api import backtest_v8 as v8
                original = {'backtest': {}, 'bot': {'long': {'strategy': {
                    'trailing_grid_v7': {'entry': {'grid_spacing_pct': .012}}}}}}
                source['bot']['short'] = {'enabled': False}
                monkeypatch.setattr(service, '_resolve_listed_resource',
                                    lambda *a: {'config_name': 'grid', 'path': 'sample'})
                monkeypatch.setattr(v8, '_resolve_result_dir', lambda *a, **kw: tmp_path)
                monkeypatch.setattr(v8, '_resolve_result_file', lambda *a: tmp_path/'config.json')
                monkeypatch.setattr(v8, '_read_json', lambda *a: original)
                monkeypatch.setattr(study, '_migrate', lambda doc: (source, [
                    {PARAM+'threshold_base': v} for v in (.01, .04, .05)]))
                args = dict(resource=resource.replace('/v9/', '/v8/'), version='v8',
                            max_backtests=20, save_top=3, focus_days=60)
            token = study.advisor.chat_model.set('claude-fixture' if guided else None)
            selected = dict(provider=provider, model='claude-fixture', profile='reviewed-profile', effort='', service_tier='') if provider else None
            context_token = study.advisor.chat_selection.set(selected)
            try:
                created = await service.dispatch(owner, chat, 'propose_pb9_strategy_study', args)
            finally:
                study.advisor.chat_model.reset(token)
                study.advisor.chat_selection.reset(context_token)
            key = created['proposal_id']
            assert not jobs and created['preview']['max_backtests'] == args['max_backtests']
            proposal = service.proposals[key]
            receipt = await service.approve(owner, key, proposal.payload_digest, chat)
            assert len(jobs) == (4 if guided else 2) and not saves
            watch = subscription(key, receipt)
            assert watch['kind'] == 'strategy_study'
            if guided:
                assert created['preview']['advisor']['max_calls'] == 4
                if outcome == 'interrupted':
                    assert study.advance(service, proposal, chat, watch)['round'] == 2
            else:
                assert study.advance(service, proposal, chat, watch) is None
        finally:
            await service.shutdown()
        service = AICapabilityService(root)
        try:
            proposal = await service._owned_proposal(owner, key)
            with pytest.raises(HTTPException):
                study.advance(service, proposal, 'd'*32, watch)
            if guided:
                await _exercise_monitor(monkeypatch, service, owner, chat, proposal, watch, outcome, provider)
                summary = study.report(service, proposal)
                if outcome == 'claude':
                    assert summary['status'] == 'complete' and len(jobs) == 20
                    assert len(summary['decisions']) == 4 and len(set(saves)) == 3
                    assert summary['saved'] == saves
                else:
                    assert summary['status'] == 'failed' and len(jobs) == 4 and not saves
                return
            if outcome == 'changed':
                monkeypatch.setattr(bt, '_runtime', lambda cancel: ({'commit': 'other'}, {}))
            for _ in range(5):
                jobs.update(dict.fromkeys(jobs, 'stopped' if outcome == 'stopped' else 'complete'))
                if study.advance(service, proposal, chat, watch):
                    break
            summary = await service.dispatch(owner, chat, 'get_pb9_strategy_study', {'proposal_id': key})
            if outcome == 'complete':
                assert summary['status'] == 'complete' and len(jobs) == len(summary['ranking']) == 6
                assert summary['saved'] == saves and len(set(saves)) == 2
                assert study.advance(service, proposal, chat, watch) and len(saves) == 2
                assert study.report(service, proposal, 1)['fills'] == REF['fills']
            else:
                assert summary['status'] == ('failed' if outcome == 'changed' else 'stopped')
                assert len(jobs) == 2 and not saves
        finally:
            await service.shutdown()

    asyncio.run(scenario())


def test_grid_migration(monkeypatch):
    """Only approximate active grid sides and preserve native risk handling."""
    from backend.pb8 import pb8_config
    from backend.pb9 import pb9_config
    from api import backtest_v9 as bt
    grid = dict(ema_span_0=10, ema_span_1=48,
                entry=dict(initial_qty_pct=.2, grid_spacing_pct=.01, trailing_grid_ratio=-.25,
                           volatility_ema_span_hours=275, grid_double_down_factor=.57,
                           initial_ema_dist=.01, grid_spacing_volatility_weight=10, grid_spacing_we_weight=2),
                close=dict(grid_markup_start=.026044, trailing_qty_pct=.16))
    old = dict(live={'strategy_kind': 'trailing_grid_v7'},
               bot={'long': {'strategy': {'trailing_grid_v7': grid}}, 'short': {}},
               optimize={'bounds': {'long': {}, 'short': {}}, 'enable_overrides': ['backward_tp_grid']})
    template = {s: {'strategy': {'trailing_martingale': {'entry': {}, 'close': {}}}} for s in ('long','short')}
    monkeypatch.setattr(pb8_config, 'get_pb8_template_config', lambda: dict(bot=template, optimize={'bounds': template}))
    monkeypatch.setattr(bt, '_paths', lambda: dict(pb9dir='', pb9venv=''))

    def migrate(payload, *args, **kwargs):
        """Make the separate native migration mandatory."""
        doc = payload['config']
        assert doc['live']['strategy_kind'] == 'trailing_martingale'
        assert not doc['optimize']['enable_overrides']
        doc['bot']['short']['risk'] = {'max_positions': 0}
        return {'migration': {'config': doc, 'status': 'ready'}}

    monkeypatch.setattr(pb9_config, 'migrate_pb8_config_to_pb9', migrate)
    converted, anchors = study._migrate(old)
    assert old['live']['strategy_kind'] == 'trailing_grid_v7'
    tm = converted['bot']['long']['strategy']['trailing_martingale']
    override = {'HYPE': {'bot': {'long': {'strategy': {'trailing_grid_v7': {
        'entry': {'grid_double_down_factor': 1.24}}}}}}}
    patched, _ = study._migrate(dict(old, coin_overrides=override))
    delta = patched['coin_overrides']['HYPE']['bot']['long']['strategy']['trailing_martingale']
    assert delta == {'entry': {'reentry_qty_multiplier': 1.24}}
    assert 'trailing_grid_v7' in override['HYPE']['bot']['long']['strategy']
    assert tm['entry']['ema_gate_mode'] == 'initial'
    assert tm['close']['threshold_base'] == pytest.approx(.032)
    assert len(anchors) == 3 and all(k.startswith('bot.long.') for row in anchors for k in row)
    with pytest.raises(HTTPException):
        study._migrate(dict(old, coin_overrides={'HYPE': {}}))


async def _exercise_monitor(monkeypatch, service, owner, chat, proposal, watch, outcome, provider=None):
    """Use the actual background watcher with an isolated model and deterministic evidence."""
    from types import SimpleNamespace
    from backend.ai import ai_job_followups as followups
    from jsonschema import validate

    calls, notifications = [], []
    conversation = SimpleNamespace(owner=owner, id=chat, busy=False, closed=False,
                                   job_watches={proposal.id: watch})

    async def reply(account, model, history, instructions, **options):
        """Choose close changes even though the original review anchors changed entries only."""
        assert account == owner and model == 'claude-fixture' and not options.get('tools')
        evidence = json.loads(history[0]['content'])
        assert evidence['objective'] == 'match'
        assert evidence['reference']['original_pb8_parameters'] == {
            'bot.long.strategy.trailing_grid_v7.entry.grid_spacing_pct': .012}
        assert len(evidence['trials']) == 4 * (len(calls) + 1)
        assert evidence['trials'][-1]['windows']['60']['reference'] > 0
        assert 'relative_gaps' in evidence['trials'][-1]
        assert len(evidence['previous_reasons']) == len(calls)
        calls.append(evidence)
        path = PARAM.replace('.entry.', '.close.') + 'threshold_base'
        answer = dict(rationale='Compare exits', variants=[dict(changes=[
            dict(path=path, value=(len(calls)*10+i)/1000)]) for i in range(4)])
        if len(calls) == 3:
            answer['variants'][0]['changes'][0]['value'] = .039
        validate(answer, options['output_schema'])
        if outcome == 'invalid':
            answer['variants'][-1]['changes'][0]['path'] = 'bot.long.risk.max_positions'
        return json.dumps(answer)

    async def finished(account, identifier, message, **kwargs):
        """A single final chat turn consumes the one durable watch."""
        assert account == owner and identifier == chat and kwargs['internal']
        notifications.append(message)
        conversation.job_watches.clear()

    if provider:
        from backend.ai import ai_strategy_transport
        async def selected_reply(runtime, approved, evidence, instructions, schema):
            assert approved.config['advisor']['provider'] == provider
            assert approved.config['advisor']['profile'] == 'reviewed-profile'
            assert approved.owner == owner
            return await reply(owner, approved.config['advisor']['model'],
                               [{'role': 'user', 'content': json.dumps(evidence)}], instructions,
                               output_schema=schema)
        monkeypatch.setattr(ai_strategy_transport, 'reply', selected_reply)

    monkeypatch.setattr(followups, 'POLL_SECONDS', .001)
    runtime = SimpleNamespace(accepting_turns=True, capabilities=service, active_tasks={},
                              conversations={chat: conversation}, _claude_reply=reply, start_turn=finished)
    await asyncio.wait_for(followups.monitor(runtime), 5)
    assert len(notifications) == 1
    assert len(calls) == {'claude': 4, 'invalid': 1, 'interrupted': 0}[outcome]


@pytest.mark.parametrize('changes', [[], [.03], [.01], [.03, .03], [False, .05], [.06, float('inf')]])
def test_model_cannot_expand_budget_or_repeat_points(changes):
    """A malformed batch never becomes a partial set of queue jobs."""
    key = PARAM + 'threshold_base'
    payload = dict(source=SOURCE, advisor=dict(parameters={key: .02}), max_backtests=3)
    answer = dict(rationale='test', variants=[dict(changes=[dict(path=key, value=v)]) for v in changes])
    with pytest.raises(HTTPException):
        study.advisor.validate(payload, [{'point': {key: .01}}], answer)


def test_refinement_skips_disqualified_points():
    """Neither refine from nor repeat a disqualified point, and stop without a valid one."""
    key = PARAM + 'threshold_base'
    payload = dict(source=SOURCE, max_backtests=6)
    trials = [dict(point={key: .01}, invalid='No equity'), dict(point={key: .04}, comparison={'score': 1})]
    assert [point[key] for point in study._next(payload, trials)] == pytest.approx([.03, .035, .025])
    assert study._next(payload, trials[:1]) == []


def test_variant_limit_is_never_reduced_silently(monkeypatch):
    """Without an adaptive AI selection or grid anchors, never silently reduce the budget."""
    monkeypatch.setattr(study, '_migrate', lambda document: (copy.deepcopy(SOURCE), []))
    args = dict(version='v8', resource='sample', max_backtests=20, save_top=3, focus_days=60)
    with pytest.raises(HTTPException) as caught:
        study.prepare(None, args, migration=({}, 'sample', None))
    assert 'adaptive AI model' in caught.value.detail and 'Max. variants to 1' in caught.value.detail


def test_only_active_strategy_fields_are_advertised():
    """An inactive strategy block must never consume study slots."""
    source = copy.deepcopy(SOURCE)
    source['bot']['portfolio'] = {'strategy_kind': 'trailing_martingale'}
    source['bot']['long']['strategy']['ema_anchor'] = {'entry': {'span': 17}}
    source['bot']['short'] = dict(source['bot']['long'], enabled=False)
    assert study.advisor.parameters(source, study._active) == {PARAM + 'threshold_base': .02}


@pytest.mark.parametrize('outcome', ['adaptive', 'interpolate', 'stopped', 'changed'])
def test_one_approval_for_target_exchange_and_rounds(tmp_path, monkeypatch, outcome):
    """An exchange switch starts with one unchanged PB9 baseline inside the total budget."""
    from api import backtest_v9 as bt
    from api.optimize_v9 import engine

    owner, chat = 'a' * 32, 'b' * 32
    resource = 'pbgui://backtest/v9/' + 'c' * 32
    field = 'bot.global.strategy.ema_anchor.offset_base'
    source = {'bot': {'portfolio': {'strategy_kind': 'ema_anchor'}, 'long': {'enabled': True},
                      'short': {'enabled': False}, 'global': {'strategy': {'ema_anchor': {'offset_base': .02}},
                      'risk': {'max_positions': 2}}},
              'backtest': {'start_date': '2025-01-16', 'end_date': '2026-12-25',
                           'exchanges': ['bybit', 'hyperliquid'] if outcome == 'interpolate' else ['bybit']}}
    original = copy.deepcopy(source)
    jobs, statuses = {}, {}
    monkeypatch.setattr(bt, 'PBGDIR', tmp_path)
    monkeypatch.setattr(bt, '_result', lambda path: tmp_path)
    monkeypatch.setattr(bt, '_native', lambda config, cancel: (config, {'commit': 'fixture'}))
    monkeypatch.setattr(bt, '_runtime', lambda cancel: ({'commit': 'fixture'}, {}))
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': True})
    monkeypatch.setattr(variants, '_source', lambda *a: (resource, {'config_name': '4a8', 'path': 'sample'}, source))
    monkeypatch.setattr(engine.native, 'exchanges', lambda: {'backtest': ['bybit', 'hyperliquid']})
    monkeypatch.setattr(bt, '_job_status', lambda job: (statuses[job], None))
    monkeypatch.setattr(bt, '_read', lambda path: jobs[path.stem])

    def evidence(directory, version):
        """The previous Bybit metrics may never serve as the Hyperliquid baseline."""
        assert version == 'v9' and directory != tmp_path
        return dict(REF, final=1234 if '_00' in directory.parts[-4] else 1099)

    def enqueue(body, cancel):
        """Use synthetic PB9 receipts and result directories, never real jobs."""
        uid = str(uuid4())
        jobs[uid] = dict(body, filename=uid, commit='fixture', config_snapshot=body['config'])
        statuses[uid] = 'complete'
        folder = bt._root('results') / body['name'] / uid / 'hyperliquid' / 'run'
        folder.mkdir(parents=True)
        (folder / 'analysis.json').touch()
        return {'filename': uid}

    monkeypatch.setattr(bt, '_enqueue', enqueue)
    monkeypatch.setattr(study, 'metrics', evidence)

    async def scenario():
        """Approve once, restore the watcher, then advance the baseline and two rounds."""
        root = tmp_path / 'review'
        service = AICapabilityService(root)
        args = dict(version='v9', resource=resource, exchange='Hyperliquid', max_backtests=5,
                    variants=[dict(path=field, value=.01), dict(path=field, value=.03)])
        token = study.advisor.chat_model.set('claude-fixture' if outcome == 'adaptive' else None)
        try:
            for change in ({'exchange': 'unknown'}, {'exchange': None}, {'max_backtests': 2},
                           {'max_backtests': 21}, {'version': 'v8'}):
                with pytest.raises(HTTPException):
                    study.prepare(service, {**args, **change})
            created = await service.dispatch(owner, chat, 'propose_pb9_strategy_study', args)
            preview = created['preview']
            assert preview['exchanges'] == ['hyperliquid'] and preview['target_reference']
            assert preview['total_jobs'] == 5 and preview['max_backtests'] == 4
            assert not jobs and source == original
            key = created['proposal_id']
            proposal = service.proposals[key]
            receipt = await service.approve(owner, key, proposal.payload_digest, chat)
            assert receipt == await service.approve(owner, key, proposal.payload_digest, chat)
            assert len(jobs) == receipt['queued_count'] == 1 and receipt['max_backtests'] == 5
            watch = subscription(key, receipt)
            baseline = watch['ids'][0]
            assert jobs[baseline]['config']['bot'] == source['bot']
            statuses[baseline] = 'running'
            assert study.advance(service, proposal, chat, watch) is None and len(jobs) == 1
        finally:
            study.advisor.chat_model.reset(token)
            await service.shutdown()
        service = AICapabilityService(root)
        try:
            proposal = await service._owned_proposal(owner, key)
            statuses[baseline] = 'stopped' if outcome == 'stopped' else 'complete'
            if outcome == 'changed':
                jobs[baseline]['config_snapshot']['backtest']['exchanges'] = ['bybit']
            message = study.advance(service, proposal, chat, watch)
            if outcome in ('stopped', 'changed'):
                assert len(jobs) == 1 and ('stopped' if outcome == 'stopped' else 'failed') in message
                return
            assert message is None and len(jobs) == 3
            request = study.advance(service, proposal, chat, watch)
            if outcome == 'adaptive':
                assert request['evidence']['reference']['final'] == 1234
                assert request['evidence']['count'] == 2
                assert request['evidence']['baseline'] == {field: .02}
                answer = dict(rationale='Check nearby offsets', variants=[
                    dict(changes=[dict(path=field, value=v)]) for v in (.015, .025)])
                assert study.advance(service, proposal, chat, watch, (2, answer)) is None
            assert len(jobs) == 5 and 'complete' in study.advance(service, proposal, chat, watch)
            assert 'complete' in study.advance(service, proposal, chat, watch) and len(jobs) == 5
            assert len({row['operation_id'] for row in jobs.values()}) == 5
            for row in jobs.values():
                assert row['config']['backtest']['exchanges'] == ['hyperliquid']
                assert row['config']['bot']['global']['risk'] == original['bot']['global']['risk']
            report = study.report(service, proposal)
            assert report['total_jobs'] == 5 and report['submitted_references'] == 1
            assert report['reference']['final'] == 1234 and len(report['ranking']) == 4
            assert not report['saved'] and source == original
        finally:
            await service.shutdown()

    asyncio.run(scenario())


def test_study_only_offers_inherited_fields_in_use():
    """Do not let Claude vary shared values shadowed on every active side."""
    policy = {'strategy': {'ema_anchor': {'offset_base': .01, 'base_qty_fraction': .1}}}
    source = {'bot': {'global': policy, 'short': {'enabled': False},
                      'long': {'strategy': {'ema_anchor': {'offset_base': .015}}}}}
    assert study.advisor.parameters(source, study._active) == {
        'bot.global.strategy.ema_anchor.base_qty_fraction': .1, 'bot.long.strategy.ema_anchor.offset_base': .015}
