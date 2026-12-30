"""Offline GUI migration requests, supervised local jobs and create-only outputs."""
import asyncio
import json
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException

from backend.ai import ai_migration as migration
from backend.ai import ai_strategy_study as study
from backend.ai.ai_strategy_metrics import InvalidResult
from backend.ai.ai_capabilities import AICapabilityService
from backend.ai.ai_job_followups import subscription
from api import backtest_v7 as v7, backtest_v8 as v8, backtest_v9 as v9, v8_instances, v9_instances


def request(version='v7', target='v8', run=True):
    """Return a minimal bounded request."""
    return dict(version=version, target=target, run=run, create_run=run, source='alice' if run else 'alice/bybit/run',
                max_backtests=1, save_top=1, focus_days=60, instructions='Match recent returns')


def test_owner_bound_options(tmp_path):
    """An agent cannot replay a request or change its scope."""
    service = AICapabilityService(tmp_path)
    token = migration.register(service, 'one', request())
    for owner, args in [('two',token), ('one',dict(token, create_run=True))]:
        with pytest.raises(HTTPException):
            migration.consume(service, owner, args)
    assert migration.consume(service, 'one', token) == request()
    with pytest.raises(HTTPException):
        migration.consume(service, 'one', token)
    for patch in [dict(coin_age='keep'),dict(version='v9',target='v9'),dict(exchanges=[]),dict(exchanges=['bybit','bybit']),dict(exchanges=['../x']),
                  dict(exchanges=['bybit'],exchange='binance'),dict(exchange='../x'),dict(exchange=['bybit']),dict(version='v8'),dict(max_backtests=2),dict(run=False),dict(create_run=1),dict(target='v7')]:
        with pytest.raises(HTTPException):
            migration.register(service,'one',dict(request(),**patch))


def result(directory, source):
    """Write minimal CSV artifacts with the native PB7/PB8 column names."""
    directory.mkdir(parents=True, exist_ok=True)
    (directory/'config.json').write_text(json.dumps(source))
    (directory/'analysis.json').write_text('{"drawdown_worst_usd":0.1}')
    (directory/'balance_and_equity.csv').write_text(',usd_total_equity\n2025-01-01,1000\n2025-01-02,1100\n')
    (directory/'fills.csv').write_text('timestamp,type,pnl,fee_paid\n2025-01-02,exit,100,0\n')


@pytest.mark.parametrize('version,target', [('v7','v8'),('v7','v9'),('v8','v9')])
@pytest.mark.parametrize('run', [True,False])
@pytest.mark.parametrize('exchange', ['', 'binance', ['bybit','binance']])
def test_one_approval(tmp_path, monkeypatch, version, target, run, exchange):
    """Run the real approval and followup paths with inert runtimes and isolated files."""
    options = request(version,target,run)
    multi = isinstance(exchange, list)
    if exchange:
        options['exchanges' if multi else 'exchange'] = exchange
    retest = run or bool(exchange)
    source = dict(live={'user':'alice'},bot={},
                  backtest={'exchanges':['bybit'], 'end_date':'2020-01-01', 'taker_fee_override':.0007})
    monkeypatch.setattr(migration, '_run_dates', lambda config, exchange:
                        dict(start_date='2024-06-01' if exchange=='binance' else '2025-01-01', end_date='2025-01-02'))
    roots = {v:tmp_path/v for v in ('v7','v8','v9')}
    for module in (v7,v8,v9,v8_instances,v9_instances):
        monkeypatch.setattr(module,'PBGDIR',tmp_path,raising=False)
    for module in (v7,v8):
        monkeypatch.setattr(module,'get_settings',lambda: {'autostart':True})
    monkeypatch.setattr(v8,'_v7_results_dir',lambda: roots['v7'])
    monkeypatch.setattr(v8,'_results_root',lambda: roots['v8'])
    monkeypatch.setattr(v8_instances,'_user_exchange_map',lambda:{'alice':'bybit'})
    directory = tmp_path/'data'/('run_'+version)/'alice' if run else roots[version]/options['source']
    if version == 'v8' and run:
        source['pbgui'] = {'market_cap': 99, 'enabled_on': 'original'}
    result(directory,source)
    if version == 'v7':
        source['backtest']['suite'] = {'enabled':False,'scenarios':[]}
        source['optimize'] = {'bounds':{'long_filter_volatility_drop_pct':[0,1],
                                        'short_filter_volatility_drop_pct':[0,1], 'keep':[1,2]}}
        if not run:
            options['coin_age'] = 'zero' if exchange else 'keep'
            source['live']['minimum_coin_age_days'] = 30
        (directory/'config.json').write_text(json.dumps(source))
    original = (directory/'config.json').read_bytes()
    jobs, saves, copies = [], [], []
    def convert(path, output, **options):
        """The strict migrator must never see retired study-only fields."""
        doc = json.loads(path.read_text())
        assert not options['allow_manual_review_output']
        assert 'suite' not in doc['backtest']
        assert doc['optimize']['bounds'] == {'keep':[1,2]}
        doc['backtest'].setdefault('maker_fee_override', .0002)
        return dict(config=doc, report={'output_written':True})

    inferred = []

    def old_fees(config, result_dir, result_root):
        """Infer a fee that belongs to the original venue only."""
        config['backtest']['maker_fee_override'] = .0009
        inferred.append(result_dir)
        return [dict(field='backtest.maker_fee_override')]

    monkeypatch.setattr(v8,'migrate_pb7_config',convert)
    monkeypatch.setattr(v8,'_apply_result_effective_fees',old_fees)
    monkeypatch.setattr(v8,'prepare_pb8_config',lambda doc,**kw:doc)
    monkeypatch.setattr(v7,'save_pb7_config',lambda doc,path:path.write_text(json.dumps(doc)))
    monkeypatch.setattr(v7._store,'notify',lambda:None)
    monkeypatch.setattr(v7._store,'_read_pid',lambda job:None)
    pending = [retest]
    monkeypatch.setattr(v7._store,'_determine_status',lambda *a:'backtesting' if pending[0] else 'complete')
    monkeypatch.setattr(v8,'_queue_status',lambda record:('running' if pending[0] else 'complete',None))
    monkeypatch.setattr(v8,'_write_queue_snapshot',lambda *a:None)
    monkeypatch.setattr(v8,'save_config',lambda name,doc,**kw:saves.append((name,kw['create_only'])))
    monkeypatch.setattr(study,'_migrate',lambda doc:(dict(doc,live={'account':{'user':'alice'}}),[]))
    monkeypatch.setattr(v9,'_native',lambda doc,cancel:(doc,{'commit':'test'}))
    monkeypatch.setattr(v9,'_runtime',lambda cancel:({'commit':'test'},{}))
    monkeypatch.setattr(v9,'_queue_settings',lambda:{'autostart':True})
    monkeypatch.setattr(v9,'_job_status',lambda job:('complete',None))
    monkeypatch.setattr(v9,'_operation',lambda op,cancel,raw:saves.append((json.loads(raw)['args']['name'],True)))
    monkeypatch.setattr(study,'metrics',lambda path,ver:migration.metrics(directory,version))
    monkeypatch.setattr(v9_instances,'_save',lambda name,doc,**kw:copies.append((doc['pbgui'],kw['create_only'],kw['activate'])))

    async def copy_v8(name,body,create_only,disabled_copy):
        """Capture a disabled PB8 copy without touching a cluster."""
        copies.append((body['config']['pbgui'],create_only,not disabled_copy))

    monkeypatch.setattr(v8_instances,'_save_instance',copy_v8)

    def submit(body,cancel):
        """Create synthetic PB9 queue and result artifacts."""
        job = str(uuid4())
        jobs.append(job)
        record = v9._job_path(job)
        record.parent.mkdir(parents=True,exist_ok=True)
        record.write_text(json.dumps(dict(body,filename=job,config_snapshot=body['config'],commit='test')))
        result(v9._root('results')/body['name']/job/'bybit'/'run',source)
        return dict(filename=job)

    monkeypatch.setattr(v9,'_enqueue',submit)
    service = AICapabilityService(tmp_path/'ai')
    owner, chat = 'a'*32, 'b'*32

    async def scenario():
        """Queue only after approval, finish once, and preserve the original."""
        try:
            token = migration.register(service,owner,options)
            response = await service.dispatch(owner,chat,'propose_ai_migration',token)
            proposal = service.proposals[response['proposal_id']]
            assert proposal.preview['create_run'] is run
            if version == 'v7' and not run:
                days = 0.0 if exchange else 30
                assert f'Minimum coin age per exchange: {days} days' in proposal.preview['method']
                if target == 'v8':
                    assert proposal.config['source']['live']['minimum_coin_age_days'] == days
            assert proposal.config['source']['backtest']['end_date'] == ('2025-01-02' if retest else '2020-01-01')
            assert proposal.preview['exchanges'] == (exchange if multi else [exchange or 'bybit'])
            assert proposal.preview['reference_job'] is retest
            if retest:
                for key in ('start_date', 'end_date', 'exchanges'):
                    assert proposal.config['reference_config']['backtest'][key] == proposal.config['source']['backtest'][key]
            fees = proposal.config['source']['backtest']
            assert fees['taker_fee_override'] == .0007
            if retest:
                # Same authored fees on both sides, never those inferred from the old venue.
                for market in exchange if multi else [None]:
                    pair = [proposal.config[k] if market is None else migration.market_config(proposal.config, proposal.config[k], market)
                            for k in ('source', 'reference_config')]
                    for key in ('maker_fee_override', 'taker_fee_override'):
                        assert pair[0]['backtest'].get(key) == pair[1]['backtest'].get(key)
                assert not inferred
            elif version == 'v7':
                assert len(inferred) == 1 and fees['maker_fee_override'] == .0009
            assert not jobs and not copies and not saves
            receipt = await service.approve(owner,proposal.id,proposal.payload_digest,chat)
            watch = subscription(proposal.id,receipt)
            assert watch, receipt
            if multi:
                assert proposal.preview['total_jobs'] == 4
                assert len(set(watch['ids'])) == 2
                assert len(jobs) == (2 if target == 'v9' else 0)
                if jobs:
                    backtests = [v9._read(v9._job_path(j))['config_snapshot']['backtest'] for j in jobs]
                    assert [(b['exchanges'], b['start_date']) for b in backtests] == [
                        (['bybit'],'2025-01-01'), (['binance'],'2024-06-01')]
            if retest:
                assert await asyncio.to_thread(study.advance,service,proposal,chat,watch) is None
                assert not saves and not copies
                pending[0] = False
                for m in exchange if multi else [None]:
                    result(roots[version]/study._name(proposal,0,m)/(m or 'bybit')/'run',source)
            if target=='v8':
                for m in exchange if multi else [None]:
                    result(roots[target]/study._name(proposal,1,m)/(m or 'bybit')/'run',source)
            if multi and target == 'v9':
                monkeypatch.setattr(v9, '_job_status', lambda job: ('running' if job == jobs[-1] else 'complete', None))
                assert await asyncio.to_thread(study.advance,service,proposal,chat,watch) is None
                assert migration.chart(service,proposal) is None and not saves and not copies
                monkeypatch.setattr(v9, '_job_status', lambda job: ('complete', None))
            for _ in range(2):
                assert 'complete' in await asyncio.to_thread(study.advance,service,proposal,chat,watch)
            assert saves == [(study._name(proposal,1),True)]
            expected_gui = {'enabled_on': 'disabled'}
            if version == 'v8':
                expected_gui['market_cap'] = 99
            assert copies == ([(expected_gui,True,False)] if run else [])
            assert study.report(service,proposal)['ranking'][0]['score'] == 0
            chart = migration.chart(service,proposal)
            if multi:
                assert [c['exchange'] for c in chart['markets']] == exchange
                assert chart['score'] == 0 and chart['name'] == saves[0][0]
                assert set(study.report(service,proposal,0)['fills']) == set(exchange)
                assert set(study.report(service,proposal)['ranking'][0]['markets']) == set(exchange)
                chart = chart['markets'][0]
            assert chart['proposal_id'] == proposal.id
            original_selector, winner_selector = chart['selectors']
            assert original_selector['backtest_version'] == version
            assert original_selector['config_name'] == chart['original']
            assert ('resource' in original_selector) == (not retest)
            assert winner_selector == dict(backtest_version=target, config_name=chart['name'])
            assert chart['points'] == [[100,100],[110,110]]
            assert chart['name'] == saves[0][0] + ('_bybit' if multi else '')
            assert chart['original'] == (study._name(proposal,0,'bybit' if multi else None) if retest else 'alice')
            assert chart['final'] == [1100,1100] and chart['drawdown'] == [0.1,0.1]
            assert chart['gain'] == [1.1,1.1] and chart['hsl'] == [None,None]
            assert (directory/'config.json').read_bytes() == original
        finally:
            await service.shutdown()
    asyncio.run(scenario())


@pytest.mark.parametrize('field', ['bot.long.hsl_tier_ratios', 'backtest.max_warmup_minutes', 'optimize.bounds.unknown'])
def test_study_review_reason(tmp_path, monkeypatch, field):
    """A withheld output always identifies its stage, source and unresolved field."""
    monkeypatch.setattr(v8, 'PBGDIR', tmp_path)
    raw = {'live': {'user': 'demo'}, 'backtest': {}}
    result(v8._run_v7_dir()/'demo', raw)
    monkeypatch.setattr(v8, 'migrate_pb7_config', lambda *a, **kw: {
        'report': {'manual_review_fields': [field], 'output_written': False}})
    with pytest.raises(HTTPException) as caught:
        v8._convert_v7({'source_type':'run_config','source_name':'demo'}, study_source=raw)
    message = caught.value.detail['message']
    assert 'PB7 to PB8' in message and 'demo' in message and field in message
    assert not list(v8._configs_dir().glob('.migrate-*'))


def test_enabled_legacy_suite_blocked(tmp_path, monkeypatch):
    """Only disabled legacy suites are inert."""
    monkeypatch.setattr(v8, 'PBGDIR', tmp_path)
    result(v8._run_v7_dir()/'alice', {'backtest': {'suite': {'enabled': True}}})
    with pytest.raises(HTTPException, match='standalone'):
        migration.prepare(None, request())


@pytest.mark.parametrize('exchange,folder', [('bybit','bybit'), ('binance','binanceusdm')])
def test_run_history(tmp_path, monkeypatch, exchange, folder):
    """Use both active coins, ignoring disabled sides, excluded coins and partial files."""
    monkeypatch.setattr(v8, 'PBGDIR', tmp_path)
    mapping = tmp_path/'data'/'coindata'/exchange/'mapping.json'
    mapping.parent.mkdir(parents=True)
    rows = []
    for coin, day in [('A','2024-01-01'), ('B','2025-06-01'), ('C','2020-01-01'), ('D','2021-01-01')]:
        rows.append(dict(coin=coin, quote='USDT', swap=True, ccxt_symbol=coin+'/USDT:USDT'))
        directory = tmp_path/'data'/'ohlcv'/folder/'1m'/(coin+'_USDT:USDT')
        directory.mkdir(parents=True)
        (directory/(day+'.npz')).write_bytes(b'data')
        (directory/'2019-01-01.npz.lock').touch()
        (directory/'2018-01-01.npz').touch()
    mapping.write_text(json.dumps(rows))
    config = dict(live=dict(approved_coins=dict(long=['A','B','C'], short=['D']), ignored_coins=['C']),
                  bot=dict(short=dict(risk=dict(n_positions=0))))
    assert migration._run_dates(config, exchange) == dict(start_date='2024-01-01', end_date='2025-06-01')
    config['live']['approved_coins']['long'] = ['UNKNOWN']
    with pytest.raises(HTTPException, match='Market Data'):
        migration._run_dates(config, exchange)


def test_equal_weight_and_advisor(monkeypatch):
    """A cross-market match beats an exact match on only one exchange."""
    markets = ['bybit', 'binance']
    payload = dict(version='v9', migration=dict(markets=markets, instructions='', source_name='test'), reference=None,
                   objective='match', max_backtests=4, advisor=dict(focus_days=60, parameters={}))
    proposal = SimpleNamespace(config=payload, id='a'*32)
    def sample(final):
        """Return one synthetic daily trajectory."""
        return dict(daily={'1':100, '2':final}, drawdown=0, final=final, hsl_triggers=0, fills={})
    state = dict(references={m:sample(100) for m in markets}, trials=[
        dict(round=1, point={}, markets={m:dict(job=str(i)) for m in markets}) for i in (1,2)])
    def read(proposal, state, row, i, job, name, market):
        """The first point excels only on Bybit."""
        return sample(110 if i == 2 else 100 if market == 'bybit' else 160)
    monkeypatch.setattr(study, '_native_result', read)
    assert study._collect(SimpleNamespace(_write_private_json=lambda *_:None), proposal, state, None)
    assert study._ranked(state)[0][0] == 2
    first = state['trials'][0]['comparison']
    assert first['score'] == first['markets']['binance']['score']/2
    evidence = study.advisor.request(payload,state)
    assert set(evidence['reference']) == set(markets)
    assert evidence['trials'][0]['markets']['binance']['final'] == 160


POINT = 'bot.long.strategy.trailing_martingale.entry.threshold_base'
MARKETS = ['bybit', 'binance']
INVALID = 'A valid positive equity history is required'


class Crash(BaseException):
    """Simulate process death, which no handler inside the study can record."""


def sample(gain):
    """Return 100 days of steady growth with a recognizable final equity."""
    return dict(daily={str(day): 1000 * (1 + gain*day/99) for day in range(100)}, drawdown=.1,
                final=1000 * (1 + gain), hsl_triggers=0, fills={'full': {}})


class Lab:
    """Drive a two-exchange PB9 study on real state files with inert runtimes."""

    def __init__(self, root, monkeypatch):
        """Give every exchange and trial distinct metrics, so any mix-up changes the outcome."""
        source = dict(bot=dict(long=dict(strategy=dict(trailing_martingale=dict(entry=dict(threshold_base=.02))))),
                      live=dict(account=dict(user='alice')), backtest=dict(exchanges=['bybit'], starting_balance=1000))
        periods = {m: dict(start_date=f'202{i}-01-01', end_date='2025-01-01') for i, m in enumerate(MARKETS)}
        config = dict(version='v9', kind=study.KIND, source=source, seeds=[{}], objective='match', max_backtests=3,
                      save_top=2, commit='test', reference=None, reference_config=dict(backtest={}),
                      advisor=dict(model='fixture', parameters={POINT: .02}, focus_days=60, max_calls=1),
                      migration=dict(source_version='v8', source_name='alice', markets=MARKETS, periods=periods,
                                     create_run=True, reference_job=True, instructions='', focus_days=60))
        self.results = {(1, 'bybit'): sample(.1), (1, 'binance'): sample(.2), (2, 'bybit'): sample(.4),
                        (2, 'binance'): sample(.8), (3, 'bybit'): sample(.5), (3, 'binance'): sample(.95)}
        self.operations, self.running, self.saves, self.runs = {}, set(), [], []
        self.crash = None
        self.proposal = SimpleNamespace(id='a'*32, owner='owner', conversation_id='chat', name='study', status='executed',
                                        action='queue_backtests', config=config, result=None)
        self.service = SimpleNamespace(
            proposal_root=root, _owner_path=lambda base, owner, key: base / key,
            _digest=lambda value: json.dumps(value, sort_keys=True), require_action_context=lambda *a: None,
            _write_private_json=lambda path, value: path.write_text(json.dumps(value)),
            _read_private_json=lambda path, base: json.loads(path.read_text()))
        self.proposal.payload_digest = self.service._digest(
            dict(action=self.proposal.action, name=self.proposal.name, payload=config))
        for module in (v9, v9_instances):
            monkeypatch.setattr(module, 'PBGDIR', root)
        monkeypatch.setattr(migration, 'enqueue', lambda proposal, version, name, config, market=None: str(uuid4()))
        monkeypatch.setattr(migration, 'read_job', lambda *a: sample(.5 if a[-1] == 'bybit' else 1.))
        monkeypatch.setattr(v9, '_runtime', lambda cancel: ({'commit': 'test'}, {}))
        monkeypatch.setattr(v9, '_native', lambda config, cancel: (config, {'commit': 'test'}))
        monkeypatch.setattr(v9, '_job_status', lambda job: ('running' if job in self.running else 'complete', None))
        monkeypatch.setattr(v9, '_enqueue', self.enqueue)
        monkeypatch.setattr(v9, '_operation', self.save)
        monkeypatch.setattr(v9, '_load_source', lambda path, cancel: json.loads(path.read_text()))
        monkeypatch.setattr(study, 'metrics', self.metrics)
        monkeypatch.setattr(v9_instances, '_save', self.save_run)
        monkeypatch.setattr(v9_instances, '_load_instance', lambda name: (
            None, *(json.loads((self.run/f).read_text()) for f in ('config.json', 'pbgui.json'))))
        self.run = v9_instances._run_root()/'alice'

    def interrupt(self, stage):
        """Die once, directly after the named external write."""
        if self.crash == stage:
            self.crash = None
            raise Crash

    def enqueue(self, body, cancel):
        """Replay known operations like the real queue."""
        key = body['operation_id']
        if key not in self.operations:
            job = self.operations[key] = str(uuid4())
            path = v9._job_path(job)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(dict(body, filename=job, commit='test', config_snapshot=body['config'])))
            directory = v9._root('results')/body['name']/job/'exchange'/'run'
            directory.mkdir(parents=True)
            (directory/'analysis.json').touch()
        if len(self.operations) == 4:
            self.interrupt('enqueue')
        return dict(filename=self.operations[key])

    def metrics(self, directory, version):
        """Resolve each result by its reviewed job name."""
        value = next(value for (i, market), value in self.results.items()
                     if study._name(self.proposal, i, market) in directory.parts)
        if isinstance(value, Exception):
            raise value
        return value

    def save(self, operation, cancel, raw):
        """Write the config like the native create-only save."""
        body = json.loads(raw)
        name, config = body['args']['name'], body['body']['config']
        config['backtest']['base_dir'] = str(v9._root('results')/name)
        path = v9._cfg_path(name)
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(config))
        self.saves.append(name)
        self.interrupt('config')

    def save_run(self, name, config, **options):
        """Accept only the disabled create-only copy."""
        assert options['create_only'] and not options['activate'] and not self.run.exists()
        gui = config.pop('pbgui')
        assert gui == {'enabled_on': 'disabled'}
        self.write_run(config, dict(gui, runtime='pb9', version=1, note=''))
        self.runs.append(name)
        self.interrupt('run')

    def write_run(self, config, gui):
        """Store one Run bundle."""
        self.run.mkdir(parents=True, exist_ok=True)
        (self.run/'config.json').write_text(json.dumps(config))
        (self.run/'pbgui.json').write_text(json.dumps(gui))

    def start(self):
        """Approve and queue the first round."""
        self.proposal.result = study.execute(self.service, self.proposal)
        self.watch = dict(version='v9', created=time.time(), ids=[r['filename'] for r in self.proposal.result['queued']])

    def advance(self, decision=None):
        """Poll once through the public entry point."""
        return study.advance(self.service, self.proposal, 'chat', self.watch, decision)

    def follow_up(self):
        """Finish round one and queue two variants chosen by Claude."""
        request = self.advance()
        assert request['round'] == 2
        self.advance((2, dict(rationale='test', variants=[
            dict(changes=[dict(path=POINT, value=value)]) for value in (.03, .04)])))
        return request['evidence']

    def report(self):
        """Read the public summary."""
        return study.report(self.service, self.proposal)


@pytest.fixture
def lab(tmp_path, monkeypatch):
    """Isolate every study in its own directory."""
    return Lab(tmp_path, monkeypatch)


def test_adaptive_round_skips_failed_exchange(lab):
    """One bad exchange disqualifies only that variant. Claude continues and the best valid one wins."""
    lab.results[1, 'binance'] = InvalidResult(INVALID)
    lab.start()
    trial = lab.follow_up()['trials'][0]
    assert trial['disqualified'] == 'binance: ' + INVALID and 'score' not in trial
    assert trial['markets']['binance'] == {'disqualified': INVALID}
    assert trial['markets']['bybit']['final'] == pytest.approx(1100)
    assert 'complete' in lab.advance()
    report = lab.report()
    assert [r['trial'] for r in report['ranking']] == [3, 2]
    assert [(r['trial'], r['reason']) for r in report['disqualified']] == [(1, 'binance: ' + INVALID)]
    assert lab.saves == report['saved'] == [study._name(lab.proposal, i) for i in (3, 2)]
    assert lab.runs == ['alice'] and report['disabled_run'] == 'alice'
    assert (report['total_jobs'], report['submitted'], report['submitted_references']) == (8, 6, 2)
    assert report['max_backtests'] == 3 and report['max_backtests_scope'] == 'per exchange'
    chart = migration.chart(lab.service, lab.proposal)
    assert [c['exchange'] for c in chart['markets']] == MARKETS
    assert [c['final'] for c in chart['markets']] == [pytest.approx([1500, 1500]), pytest.approx([2000, 1950])]
    assert all(c['disqualified'] == 1 for c in chart['markets'])
    for pair in chart['markets']:
        assert [s['config_name'] for s in pair['selectors']] == [
            study._name(lab.proposal, i, pair['exchange']) for i in (0, 3, 2)]


def test_missing_dates_disqualify(lab):
    """Too few shared days on one exchange are a result error of that variant."""
    short = sample(.95)
    short['daily'] = {k: v for k, v in short['daily'].items() if int(k) < 50}
    lab.results[3, 'binance'] = short
    lab.start()
    lab.follow_up()
    assert 'complete' in lab.advance()
    report = lab.report()
    assert [r['trial'] for r in report['ranking']] == [2, 1]
    assert 'Insufficient shared dates' in report['disqualified'][0]['reason']


@pytest.mark.parametrize('code,status', [('native_config_rejected', 'complete'), ('helper_cancelled', 'failed')])
def test_native_rejection(lab, monkeypatch, code, status):
    """Only a genuine config rejection skips a point. Runtime errors still stop the study."""
    def native(config, cancel):
        """Reject one of the two follow-up points."""
        if config['bot']['long']['strategy']['trailing_martingale']['entry']['threshold_base'] == .04:
            raise v9.PB9ConfigError(code)
        return config, {'commit': 'test'}

    monkeypatch.setattr(v9, '_native', native)
    lab.start()
    lab.follow_up()
    lab.advance()
    report = lab.report()
    assert report['status'] == status
    if status == 'complete':
        assert [r['trial'] for r in report['ranking']] == [2, 1] and report['disqualified'][0]['trial'] == 3
        assert report['submitted'] == len(lab.operations) == 4
    else:
        assert len(lab.operations) == 2 and not lab.saves


def test_no_valid_variant(lab):
    """Never save or copy a disqualified strategy."""
    lab.results = {key: InvalidResult(INVALID) for key in lab.results}
    lab.start()
    lab.follow_up()
    assert 'failed' in lab.advance()
    report = lab.report()
    assert report['reason'] == 'No valid variant' and len(report['disqualified']) == 3
    assert not report['ranking'] and not lab.saves and not lab.runs and not lab.run.exists()
    assert migration.chart(lab.service, lab.proposal) is None


@pytest.mark.parametrize('damage,reason', [('swap', 'Backtest identity changed'), ('settings', 'Backtest settings changed')])
def test_identity_errors_stop(lab, damage, reason):
    """Swapped exchange jobs or edited snapshots are never treated as invalid variants."""
    lab.start()
    first = lab.watch['ids'][0]
    if damage == 'swap':
        path = study._path(lab.service, lab.proposal)
        state = json.loads(path.read_text())
        pair = state['trials'][0]['markets']
        pair['bybit'], pair['binance'] = pair['binance'], pair['bybit']
        path.write_text(json.dumps(state))
        lab.watch['ids'].reverse()
        lab.proposal.result['queued'].reverse()
    else:
        path = v9._job_path(first)
        record = json.loads(path.read_text())
        record['config_snapshot']['backtest']['starting_balance'] = 1
        path.write_text(json.dumps(record))
    assert 'failed' in lab.advance()
    report = lab.report()
    assert report['reason'] == reason and not report['disqualified'] and not lab.saves


def test_partial_round_resumes(lab):
    """A crash between queue record and receipt neither loses nor repeats a job."""
    lab.start()
    lab.crash = 'enqueue'
    with pytest.raises(Crash):
        lab.follow_up()
    assert len(lab.operations) == 4 and lab.report()['submitted'] == 3
    assert lab.advance() is None
    assert len(lab.operations) == lab.report()['submitted'] == 6
    assert 'complete' in lab.advance()
    assert [r['trial'] for r in lab.report()['ranking']] == [3, 2, 1]


@pytest.mark.parametrize('stage', ['config', 'run'])
def test_interrupted_save_resumes(lab, stage):
    """Acknowledge the exact target of an interrupted save without writing it twice."""
    lab.start()
    lab.follow_up()
    lab.crash = stage
    with pytest.raises(Crash):
        lab.advance()
    assert lab.report()['status'] == 'running'
    assert 'complete' in lab.advance()
    report = lab.report()
    assert lab.saves == report['saved'] and len(set(lab.saves)) == 2
    assert lab.runs == ['alice'] and report['disabled_run'] == 'alice'


@pytest.mark.parametrize('damage,reason', [('content', 'Saved Run changed'), ('enabled', 'Saved Run changed'),
                                           ('foreign', 'Target Run already exists')])
def test_unrelated_run_is_kept(lab, damage, reason):
    """Reject a changed, enabled or unrelated Run and leave it untouched."""
    lab.start()
    lab.follow_up()
    if damage == 'foreign':
        lab.write_run({'live': {}}, {'enabled_on': 'disabled'})
    else:
        lab.crash = 'run'
        with pytest.raises(Crash):
            lab.advance()
        path = lab.run/('config.json' if damage == 'content' else 'pbgui.json')
        document = json.loads(path.read_text())
        document.update({'extra': 1} if damage == 'content' else {'enabled_on': 'host'})
        path.write_text(json.dumps(document))
    before = [(p.name, p.read_bytes()) for p in sorted(lab.run.iterdir())]
    assert 'failed' in lab.advance()
    report = lab.report()
    assert report['reason'] == reason and report['disabled_run'] is None
    assert [(p.name, p.read_bytes()) for p in sorted(lab.run.iterdir())] == before


def test_progress_extends_deadline(lab, monkeypatch):
    """Expire after seven idle days, not seven days after approval."""
    lab.start()
    start, day = time.time(), 86400
    now = [start]
    monkeypatch.setattr(study, 'time', SimpleNamespace(time=lambda: now[0]))
    lab.running.update(lab.watch['ids'])
    assert lab.advance() is None
    now[0] = start + 6*day
    lab.running.discard(lab.watch['ids'][0])
    assert lab.advance() is None
    now[0] = start + 12*day
    assert lab.advance() is None and lab.report()['status'] == 'running'
    now[0] = start + 13*day + 60
    assert 'expired' in lab.advance()
    assert lab.report()['reason'] == 'No progress for seven days' and not lab.saves


@pytest.fixture
def pb8(tmp_path, monkeypatch):
    """Use the real PB8 bundle writer with a stand-in for the native preparation."""
    (tmp_path/'data').mkdir()
    for module in (v8, v8_instances):
        monkeypatch.setattr(module, 'PBGDIR', tmp_path)

    def prepare(config, base_config_path=None):
        """Fill one default and record the file location, like a native loader."""
        return {**config, 'filled': config.get('filled', True),
                'live': {**config.get('live', {}), 'base_config_path': base_config_path}}

    monkeypatch.setattr(v8, 'prepare_pb8_config', prepare)
    monkeypatch.setattr(v8, 'validate_pb8_override_bundle', lambda path: None)
    monkeypatch.setattr(v8, 'cache_prepared_pb8_config', lambda *a: None)
    return prepare


@pytest.mark.parametrize('damage', [None, 'content', 'foreign'])
def test_interrupted_pb8_config(pb8, monkeypatch, damage):
    """Resume a PB8 save only for the same normalized content and a recorded intent."""
    source = dict(live={'user': 'alice'}, bot={}, backtest={'exchanges': ['bybit']})
    proposal = SimpleNamespace(id='a'*32, config=dict(version='v8', source=source, migration=dict(
        source_version='v7', source_name='alice')))
    disk = []
    service = SimpleNamespace(_write_private_json=lambda path, state: disk.append(json.dumps(state)))
    state = dict(status='running', saved=[], trials=[dict(point={}, comparison=dict(score=0))])
    write = v8.save_config

    def crash(*args, **options):
        """Finish the real write, then lose the process."""
        assert options['create_only']
        write(*args, **options)
        raise Crash

    monkeypatch.setattr(v8, 'save_config', crash)
    with pytest.raises(Crash):
        migration.finish_v8(service, proposal, state, None)
    monkeypatch.setattr(v8, 'save_config', lambda *a, **kw: pytest.fail('Existing config must not be written again'))
    state, name = json.loads(disk[-1]), study._name(proposal, 1)
    assert state['saving'] == name and not state['saved']
    path = v8._config_file(name)
    if damage == 'content':
        path.write_text(json.dumps(dict(json.loads(path.read_text()), bot={'changed': 1})))
    elif damage == 'foreign':
        del state['saving']
    before = path.read_bytes()
    if damage:
        with pytest.raises(HTTPException, match='changed' if damage == 'content' else 'already exists'):
            migration.finish_v8(service, proposal, state, None)
        assert not state['saved']
    else:
        migration.finish_v8(service, proposal, state, None)
        assert state['saved'] == [name] and state['status'] == 'complete' and 'saving' not in state
    assert path.read_bytes() == before


@pytest.mark.parametrize('damage', [None, dict(bot={'changed': 1}), dict(pbgui=dict(runtime='pb8', version=1, enabled_on='host', note='')),
                                    dict(pbgui=dict(runtime='pb8', version=1, enabled_on='disabled', note='mine'))])
def test_confirm_pb8_run(pb8, damage):
    """Recognize only the untouched disabled PB8 copy of this study."""
    payload = dict(version='v8', migration=dict(source_name='alice', run_filters=dict(market_cap=99)))
    config = dict(live={'user': 'other'}, bot={}, backtest={})
    assert not migration.run_exists(payload)
    with v8_instances._run_lock():
        directory = v8_instances._run_root()/'alice'
        directory.mkdir()
        stored = pb8(dict(config, live={'user': 'alice'}, pbgui=dict(
            runtime='pb8', version=1, enabled_on='disabled', market_cap=99, note='')), base_config_path='/stage/config.json')
        (directory/'config.json').write_text(json.dumps({**stored, **(damage or {})}))
    assert migration.run_exists(payload)
    if damage:
        with pytest.raises(HTTPException, match='Saved Run changed'):
            migration.confirm_run(payload, config)
    else:
        migration.confirm_run(payload, config)


def test_only_evidence_errors_are_skippable(tmp_path):
    """Exhausted equity disqualifies a variant. Missing artifacts remain hard errors."""
    result(tmp_path, {})
    (tmp_path/'balance_and_equity.csv').write_text(',usd_total_equity\n2025-01-01,1000\n2025-01-02,0\n')
    with pytest.raises(InvalidResult):
        migration.metrics(tmp_path, 'v8')
    result(tmp_path, {})
    (tmp_path/'fills.csv').unlink()
    with pytest.raises(OSError):
        migration.metrics(tmp_path, 'v8')


@pytest.mark.parametrize('policy,active', [({}, True), (dict(enabled=False), False), (dict(n_positions=0), False),
    (dict(risk=dict(n_positions=0)), False), (dict(risk=dict(total_wallet_exposure_limit=0)), False),
    (dict(risk=dict(n_positions=1, total_wallet_exposure_limit=1)), True)])
def test_pb8_reference_parameters(policy, active):
    """Claude sees original parameters of active PB7 and PB8 sides only."""
    strategy = {'trailing_grid_v7': {'entry': {'grid_spacing_pct': .01}}}
    document = dict(live={'strategy_kind': 'trailing_grid_v7'}, bot={'short': dict(policy, strategy=strategy)})
    assert bool(study.advisor.parameters(document, migration.side_active)) is active


def test_migration_report_anchor():
    """Keep comparisons at their report even with hidden activity and later mentions."""
    from backend.ai.ai_chat import AIChatService
    key = 'f'*32
    name = 'demo_AI_' + key[:12] + '_01'
    messages = [dict(role='user', content='Use propose_ai_migration once with request_id fixture'),
                dict(role='assistant', content='Review'),
                dict(role='user', hidden=True, content='Internal'),
                dict(role='assistant', content=name),
                dict(role='user', content='New question'),
                dict(role='assistant', content=name)]
    locate = AIChatService._migration_report_index
    assert locate(messages, key) == 2
    messages[3]['content'] = 'Completed'
    messages[-1]['content'] = 'Answer'
    assert locate(messages, key) == 2
    messages[3]['job_report_id'] = key
    messages[1]['content'] = name
    assert locate(messages, key) == 2
    assert locate(messages[4:], key) is None


def test_later_disabled_run_from_finished_migration(lab):
    """Only the same conversation and its saved winner may create a disabled copy once."""
    proposal = lab.proposal
    proposal.config['migration']['create_run'] = False
    proposal.config['resource'] = 'pbgui://run/v8/' + 'a'*32
    proposal.config['reference_config']['live'] = {'user':'alice'}
    proposal.payload_digest = lab.service._digest(dict(action=proposal.action,name=proposal.name,payload=proposal.config))
    lab.start()
    lab.follow_up()
    assert 'complete' in lab.advance()
    assert not lab.runs
    winner = migration.chart(lab.service,proposal)['run_offer']['winner']
    for chat, name in [('wrong',winner),('chat','other')]:
        with pytest.raises(HTTPException):
            study.create_winner_run(lab.service,proposal,chat,name)
    assert not lab.runs
    study.create_winner_run(lab.service,proposal,'chat',winner)
    assert lab.runs == ['alice']
    assert 'run_offer' not in migration.chart(lab.service,proposal)
    with pytest.raises(HTTPException):
        study.create_winner_run(lab.service,proposal,'chat',winner)


@pytest.mark.parametrize("case", ["disabled", "active", "missing", "override", "enabled_output", "other_review"])
def test_disabled_hsl_study_input(tmp_path, monkeypatch, case):
    """Only inert HSL fields on the temporary study copy may skip legacy review."""
    import copy

    monkeypatch.setattr(v8, "PBGDIR", tmp_path)
    raw = {"live": {"user": "demo", "hsl_signal_mode": "unified",
                    "hsl_position_during_cooldown_policy": "panic"},
           "bot": {side: {"hsl_enabled": False, "hsl_no_restart_drawdown_threshold": 1,
                          "hsl_orange_tier_mode": "tp_only_with_active_entry_cancellation",
                          "hsl_tier_ratios": {"orange": .75, "yellow": .5}} for side in ("long", "short")},
           "optimize": {"fixed_runtime_overrides": {"bot.long.hsl_no_restart_drawdown_threshold": 1}},
           "backtest": {}}
    if case == "active":
        raw["bot"]["short"]["hsl_enabled"] = True
    if case == "missing":
        del raw["bot"]["long"]["hsl_enabled"]
    if case == "override":
        raw["optimize"]["fixed_runtime_overrides"]["bot.long.hsl_enabled"] = True
    original = copy.deepcopy(raw)
    result(v8._run_v7_dir() / "demo", raw)

    def migrate(source, output, **kwargs):
        """Check the input and simulate the native conversion gate."""
        data = v8._read_json(source)
        if case in ("active", "missing", "override"):
            assert data["bot"] == raw["bot"] and data["live"] == raw["live"]
            return {"report": {"manual_review_fields": ["bot.long.hsl_tier_ratios"]}}
        assert data["live"] == {"user": "demo", "hsl_signal_mode": "pside"}
        assert not data["optimize"]["fixed_runtime_overrides"]
        for side in ("long", "short"):
            assert data["bot"][side] == {"hsl_enabled": False}
            data["bot"][side] = {"hsl": {"enabled": case == "enabled_output"}}
        fields = ["bot.long.unknown"] if case == "other_review" else []
        return {"config": data, "report": {"output_written": True, "manual_review_fields": fields}}

    monkeypatch.setattr(v8, "migrate_pb7_config", migrate)
    monkeypatch.setattr(v8, "postprocess_v7_migration", lambda src, cfg, report, **kw: (cfg, report))
    body = {"source_type": "run_config", "source_name": "demo"}
    if case == "disabled":
        assert v8._convert_v7(body, study_source=raw)["live"]["hsl_signal_mode"] == "pside"
    else:
        with pytest.raises(HTTPException) as exc:
            v8._convert_v7(body, study_source=raw)
        assert exc.value.status_code == 422
    assert raw == original
    assert not list(v8._configs_dir().glob(".migrate-*"))


def test_survivor_refinement_on_mixed_markets(lab, monkeypatch):
    """A crash on one reference allows a later survivor, never a failed candidate."""
    ref = sample(.5)
    ref.update(liquidated=True, end_date='1970-03-02', final=50, drawdown=.99,
               daily={key: val for key, val in ref['daily'].items() if int(key) < 60})
    monkeypatch.setattr(migration, 'read_job', lambda *a: ref if a[-1] == 'bybit' else sample(1.))
    for (i, market), row in lab.results.items():
        row.update(liquidated=(i == 1 and market == 'bybit'), end_date='1970-04-10')
    lab.start()
    evidence = lab.follow_up()
    assert evidence['reference']['bybit']['liquidated']
    assert 'liquidated' in evidence['trials'][0]['disqualified']
    assert 'complete' in lab.advance()
    report = lab.report()
    assert len(report['ranking']) == len(lab.saves) == 2
    for row in report['ranking']:
        assert row['markets']['bybit']['last_day'] == '1970-03-01'
        assert row['markets']['binance']['last_day'] == '1970-04-10'
        assert row['trial'] != 1


def test_run_contract_aliases_and_override_collisions(tmp_path, monkeypatch):
    """Resolve multiplier symbols on the selected linear market without guessing aliases."""
    monkeypatch.setattr(v8, 'PBGDIR', tmp_path)
    mapping = tmp_path / 'data/coindata/bybit/mapping.json'
    mapping.parent.mkdir(parents=True)
    mapping.write_text(json.dumps([
        dict(symbol='SHIB1000USDT', coin='SHIB', ccxt_symbol='SHIB1000/USDT:USDT',
             swap=True, linear=True, quote='USDT'),
        dict(symbol='DOGEUSDT', coin='DOGE', ccxt_symbol='DOGE/USDT:USDT',
             swap=False, linear=True, quote='USDT'),
    ]))
    doc = dict(live={'approved_coins': {'long': ['SHIB1000USDT', 'SHIB', 'DOGEUSDT']}},
               coin_overrides={'SHIB1000USDT': {'live': {'forced_mode_long': 'panic'}}})
    v8._resolve_run_coins(doc, 'bybit')
    assert doc['live']['approved_coins']['long'] == ['SHIB', 'DOGEUSDT']
    assert doc['coin_overrides']['SHIB']['live']['forced_mode_long'] == 'panic'
    doc['coin_overrides']['SHIB1000USDT'] = {}
    with pytest.raises(HTTPException, match='duplicate'):
        v8._resolve_run_coins(doc, 'bybit')


def test_run_preview_never_inherits_deployment(monkeypatch):
    """The PB9 shortcut validates the actual seed and stores only a disabled editor draft."""
    drafts = []

    def convert(body, *, run_preview):
        """Supply a reviewed PB8 intermediate without touching a live Run."""
        run_preview.update(original={'live': {'user': 'demo'}, 'pbgui': {'enabled_on': 'host', 'version': 27,
                                               'dynamic_ignore': True}}, review='Check HSL')
        return {'bot': {}}

    monkeypatch.setattr(v8, '_convert_v7', convert)
    monkeypatch.setattr(study, '_migrate', lambda doc: ({'live': {'account': {}}}, []))
    monkeypatch.setattr(v9_instances, '_validate_native', lambda doc, cancel: None)
    monkeypatch.setattr(v9_instances, '_store_draft', lambda payload: drafts.append(payload) or 'isolated')
    body = dict(source_type='run_config', source_name='demo', target_version='v9')
    assert v8.migrate_v7(body)['draft_id'] == 'isolated'
    assert drafts[0]['config']['live']['account']['user'] == 'demo'
    assert drafts[0]['config']['pbgui'] == dict(enabled_on='disabled', runtime='pb9', dynamic_ignore=True)
    assert 'Check HSL' in drafts[0]['migration_message']
    with pytest.raises(HTTPException):
        v8.migrate_v7(dict(body, source_type='backtest_result'))
    assert len(drafts) == 1


def test_two_hsl_policies_require_review(monkeypatch):
    """Both thresholds survive a switch to per-side signals only for known restart policies."""
    monkeypatch.setattr(v8, 'prepare_pb8_config', lambda config: config)
    sides = ('long', 'short')
    src = dict(live={'hsl_position_during_cooldown_policy': 'panic'},
               bot={side: dict(hsl_enabled=True, hsl_no_restart_drawdown_threshold=1) for side in sides})
    mid = dict(live={'hsl_signal_mode': 'unified'},
               bot={side: dict(hsl=dict(enabled=True, red_threshold=red, restart_after_red_policy='always'))
                    for side, red in zip(sides, (.25, .01))})
    report = {}
    result = v8._unified_hsl_run_review(src, mid, report)
    assert result['live']['hsl_signal_mode'] == 'pside'
    assert result['bot'] == mid['bot']
    assert report['manual_review_required']
    assert mid['live']['hsl_signal_mode'] == 'unified'
    src['bot']['short']['hsl_no_restart_drawdown_threshold'] = .4
    assert v8._unified_hsl_run_review(src, mid, {}) is None


def test_shared_run_coins(tmp_path, monkeypatch):
    """One missing mapping and one missing history must produce identical comparison sets."""
    import copy
    monkeypatch.setattr(v8, 'PBGDIR', tmp_path)
    for venue in ('bybit', 'binance'):
        mapping = tmp_path/'data'/'coindata'/venue/'mapping.json'
        mapping.parent.mkdir(parents=True)
        rows = []
        for coin in ('A', 'B', 'C'):
            if venue == 'bybit' and coin == 'B':
                continue
            rows.append(dict(coin=coin, quote='USDT', swap=True, ccxt_symbol=coin+'/USDT:USDT'))
            if venue == 'binance' and coin == 'C':
                continue
            directory = tmp_path/'data'/'ohlcv'/venue/'1m'/(coin+'_USDT:USDT')
            directory.mkdir(parents=True)
            for day in ('2024-01-01', '2024-01-02'):
                (directory/(day+'.npz')).write_bytes(b'data')
        mapping.write_text(json.dumps(rows))
    reference = dict(live=dict(approved_coins=dict(long=['A','B','C'], short=[])),
                     bot=dict(long={}, short=dict(n_positions=0)), coin_overrides={'B': {'live': {}}})
    candidate = copy.deepcopy(reference)
    assert migration._shared_run_coins(reference, candidate, ['bybit','binance']) == {
        'bybit': ['B'], 'binance': ['C']}
    assert reference == candidate
    assert reference['live']['approved_coins'] == dict(long=['A'], short=[])
    assert not reference['coin_overrides']
    reference['live']['approved_coins']['long'] = ['B','C']
    with pytest.raises(HTTPException, match='No shared long'):
        migration._shared_run_coins(reference, candidate, ['bybit','binance'])
    assert reference['live']['approved_coins']['long'] == ['B','C']
