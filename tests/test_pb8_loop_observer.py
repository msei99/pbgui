"""Offline user-only simulations: immutable periods, lifecycle, UI data and AI isolation."""
import asyncio
import copy
import json
import time

import pytest
from fastapi import HTTPException

from api.loop_optimizer_v8 import _observer_reports
from backend.loops.pb8_loop_ai import LoopAI
from backend.loops.pb8_loop_backend import LoopBackend
from backend.loops.pb8_loop_controller import LoopController, owned_thread
from backend.loops.pb8_loop_observer import ObserverJobs, display_metrics
from backend.loops.pb8_loop_store import authorize_native_job, run_deletable
from test_pb8_loop_optimizer import OWNER, RULE, FakeAI, FakeBackend, config, record


class Backend(FakeBackend):
    """Controlled detached workers; no filesystem/process/provider operations."""
    observer_config = LoopBackend.observer_config
    validation_config = LoopBackend.validation_config

    def __init__(self):
        super().__init__()
        self.done = False
        self.broken = False

    def poll(self, row, job):
        """Keep observers running independently until the test completes them."""
        if not job.get('observer_only'):
            return super().poll(row, job)
        if job['operation'] in self.stops:
            return {'status':'cancelled', 'started':job['operation'] in self.starts}
        return {'status':'complete' if self.done else 'running' if job['operation'] in self.starts else 'queued',
                'started':job['operation'] in self.starts}

    def observations(self, row, job):
        """Return deliberately extreme monitor values, never optimization evidence."""
        if not job.get('observer_only'):
            return super().observations(row, job)
        if self.broken:
            raise ValueError('Observer report unavailable')
        return {'reports':1, 'per_report':[{'gain_strategy_eq':900000, 'drawdown_worst_strategy_eq':.2}],
                'assessment':{'simulation_complete':True,'comparable':True,'score':1,'hard_targets_met':True}}


def reference(store, row, rounds=1):
    """Create fixed comparison evidence and immutable round candidate snapshots."""
    jobs, history = [], []
    for number in range(rounds):
        operation = str(number + 1) * 32
        candidate = {'id':'candidate_'+str(number), 'config':config(), 'overrides':{'BTC.json':{'test':number}}}
        jobs.append({'operation':operation,'kind':'validation','round':number,'candidate':candidate,
                     'status':'complete','backend':None})
        history.append({'round':number,'observations':[{'operation':operation, 'assessment':{
            'comparable':True,'simulation_complete':True,'hard_targets_met':True,'score':1}}]})
    return store.update(OWNER,row['id'],lambda current:current.update(observer_enabled=True, jobs=jobs,
        history=history, baseline={'assessment':{'score':0}}, rubric=RULE,
        observer_holdouts=[{'label':'holdout','start_date':'2020-02-01','end_date':'2020-03-01',
                            'exchanges':['binance'],'starting_balance':1000}], comparison={**config()['backtest'],
        'suite_enabled':True,'scenarios':[{'start_date':'2020-01-01','end_date':'2020-01-10'}]}))


def test_fixed_periods_and_overrides_are_immutable(record):
    """Full range uses original dates; Holdout windows remain fixed even after final use."""
    store,row=record
    row=reference(store,row)
    row['holdouts']=[]
    candidate=copy.deepcopy(row['jobs'][0]['candidate'])
    candidate['config']['backtest']['start_date']='2020-01-09'
    candidate['config']['pbgui']['scenario_template']={'changed':True}
    original=copy.deepcopy(row)
    backend=Backend()
    holdout=backend.observer_config(row,candidate,'observer_holdout')
    full=backend.observer_config(row,candidate,'observer_full_range')
    assert holdout['backtest']['start_date']=='2020-02-01'
    assert holdout['backtest']['starting_balance']==1000
    assert 'starting_balance' not in holdout['backtest']['scenarios'][0]
    assert full['backtest']['start_date']=='2020-01-01'
    assert full['backtest']['end_date']=='2020-02-01'
    assert not full['backtest']['suite_enabled'] and 'scenarios' not in full['backtest']
    assert full['pbgui']=={'execution':'local'}
    assert row==original
    observer=ObserverJobs(store,backend,owned_thread)
    planned=observer.plan(row)
    assert len(planned['observer_jobs'])==4
    assert all(job['overrides']==candidate['overrides'] for job in planned['observer_jobs'] if job['round']==0)
    assert len(observer.plan(planned)['observer_jobs'])==4


def test_missing_holdout_still_runs_full_range(record):
    """An omitted Holdout cannot suppress Full Time Range reports."""
    store, row = record
    row = reference(store, row)
    row = store.update(OWNER, row['id'], lambda current: current.update(observer_holdouts=[]))
    backend = Backend()
    backend.done = True
    observer = ObserverJobs(store, backend, owned_thread)
    asyncio.run(observer.tick(row))
    current = store.read(OWNER, row['id'])
    assert len(current['observer_jobs']) == 2
    assert all(job['kind'] == 'observer_full_range' and job['report_done'] for job in current['observer_jobs'])
    assert not observer.pending(current)


@pytest.mark.parametrize('previous_phase', ['interpret', 'bootstrap', 'baseline', 'evaluate'])
def test_new_optimizer_launch_precedes_report_preparation(record, tmp_path, monkeypatch, previous_phase):
    """A transition releases its claim so slow reports cannot precede the new launch."""
    store, row = record
    store.update(OWNER, row['id'], lambda current: current.update(phase=previous_phase))
    backend = Backend()
    controller = LoopController(tmp_path, store, backend, FakeAI())
    original_tick = controller._tick
    reports = []

    async def transition(current):
        """Persist a ready next round, then exercise the real optimizer launch path."""
        if current['phase'] == previous_phase:
            job = {'operation': 'f' * 32, 'name': 'next', 'kind': 'optimizer', 'round': 1,
                   'config': config(), 'overrides': {}, 'status': 'planned', 'started': False, 'backend': None}
            await owned_thread(store.update, OWNER, row['id'],
                               lambda value: value.update(phase='optimize', round=1, jobs=[job]))
        else:
            await original_tick(current)

    async def report_pass(current):
        """A real next training launch must already have happened before report work."""
        assert 'f' * 32 in backend.starts
        reports.append(current['round'])

    monkeypatch.setattr(controller, '_tick', transition)
    monkeypatch.setattr(controller.observers, 'tick', report_pass)
    asyncio.run(controller.tick(OWNER, row['id']))
    assert reports == [] and backend.starts == []
    asyncio.run(controller.tick(OWNER, row['id']))
    assert reports == [1] and 'f' * 32 in backend.starts


@pytest.mark.parametrize('previous_phase,next_phase', [('optimize', 'select'), ('select', 'evaluate')])
def test_training_decision_transitions_precede_observer_work(record, tmp_path, monkeypatch, previous_phase, next_phase):
    """User reports cannot delay importing training results or starting their AI evaluation."""
    store, row = record
    store.update(OWNER, row['id'], lambda current: current.update(phase=previous_phase, optimizer_research_version=1))
    controller = LoopController(tmp_path, store, Backend(), FakeAI())

    async def transition(current):
        """Persist the next foreground phase without launching external work."""
        await owned_thread(store.update, OWNER, row['id'], lambda value: value.update(phase=next_phase))

    async def forbidden(current):
        """Report planning is deferred until the next optimizer is actually running."""
        pytest.fail('Observer work delayed the next training decision')

    monkeypatch.setattr(controller, '_tick', transition)
    monkeypatch.setattr(controller.observers, 'tick', forbidden)
    asyncio.run(controller.tick(OWNER, row['id']))
    assert store.read(OWNER, row['id'])['phase'] == next_phase


@pytest.mark.parametrize('status,started,limited', [('planned', False, None), ('queued', False, None),
                                                  ('queued', True, None), ('running', True, 'proxy')])
def test_pending_training_launch_or_stop_precedes_reports(record, tmp_path, monkeypatch, status, started, limited):
    """Temporary slot shortages and quota cancellation cannot start slow foreground reports."""
    store, row = record
    row = store.update(OWNER, row['id'], lambda current: current.update(
        optimizer_research_version=1, phase='optimize', jobs=[{
            'operation': 'f'*32, 'kind': 'optimizer', 'round': 0, 'status': status,
            'started': started, 'limit_reached': limited}]))
    controller = LoopController(tmp_path, store, Backend(), FakeAI())

    async def waiting(current):
        """Model an occupied Vast slot or an unacknowledged stop without external actions."""
        return None

    report_calls = []

    async def existing_only(current, *, allow_launch=True):
        """Waiting slots permit collection but never slow planning or report launch."""
        assert not allow_launch
        report_calls.append(allow_launch)

    monkeypatch.setattr(controller, '_tick', waiting)
    monkeypatch.setattr(controller.observers, 'tick', existing_only)
    asyncio.run(controller.tick(OWNER, row['id']))
    assert report_calls == ([] if limited else [False])


def test_waiting_training_collects_existing_reports_without_preparing_new_ones(record, monkeypatch):
    """Keep already finished results current while preserving priority for the queued GPU job."""
    store, row = record
    row = reference(store, row)
    backend = Backend(); backend.done = True
    observer = ObserverJobs(store, backend, owned_thread)
    row = observer.plan(row)

    def existing(current):
        """Restore one accepted native report alongside unprepared user reports."""
        current.update(optimizer_research_version=1, phase='optimize')
        current['observer_jobs'][0].update(backend={'id': 'existing'}, status='queued')

    row = store.update(OWNER, row['id'], existing)

    def forbidden(*args, **kwargs):
        """Waiting training must not perform planning, prepare or start side effects."""
        pytest.fail('Queued training was delayed by new report work')

    monkeypatch.setattr(observer, 'plan', forbidden)
    monkeypatch.setattr(backend, 'prepare', forbidden)
    monkeypatch.setattr(backend, 'start', forbidden)
    monkeypatch.setattr(backend, 'stop', forbidden)
    asyncio.run(observer.tick(row, allow_launch=False))
    current = store.read(OWNER, row['id'])
    assert current['observer_jobs'][0]['report_done'] and current['observer_jobs'][0]['status'] == 'complete'
    assert all(job.get('backend') is None for job in current['observer_jobs'][1:])


def test_research_report_rotation_keeps_training_checks_timely_and_does_not_starve_waiting_jobs(record):
    """One report per active-training pass rotates past running and queued head jobs."""
    store, row = record
    row.update(optimizer_research_version=1, phase='optimize')
    observer = ObserverJobs(store, Backend(), owned_thread)
    pending = [{'operation': str(index), 'status': 'running' if index == 0 else 'planned',
                'backend': {'id': str(index)} if index == 0 else None} for index in range(6)]
    assert [observer._poll_batch(row, pending)[0]['operation'] for _ in range(6)] == [str(i) for i in range(6)]
    row['status'] = 'completed'
    assert observer._poll_batch(row, pending) == pending[:4]


def test_training_report_cycles_revisit_existing_jobs_despite_continuous_arrivals(record):
    """Appending new reports cannot keep completed older backends behind a moving cursor."""
    store, row = record
    row.update(optimizer_research_version=1, phase='optimize')
    row['observer_jobs'] = [{'operation': f'old{i}', 'status': 'running', 'backend': {'id': str(i)}}
                            for i in range(3)]
    observer = ObserverJobs(store, Backend(), owned_thread)
    visited = []
    for index in range(4):
        visited.append(observer._poll_batch(row, row['observer_jobs'])[0]['operation'])
        row['observer_jobs'].append({'operation': f'new{index}', 'status': 'queued',
                                     'backend': {'id': f'new{index}'}})
    assert visited == ['old0', 'old1', 'old2', 'old0']


def test_training_report_cycle_survives_completed_cursor_leaving_pending(record):
    """A completed cursor and boundary retain stable positions in the archived job list."""
    store, row = record
    row.update(optimizer_research_version=1, phase='optimize')
    row['observer_jobs'] = [{'operation': str(i), 'status': 'running'} for i in range(3)]
    observer = ObserverJobs(store, Backend(), owned_thread)
    assert observer._poll_batch(row, row['observer_jobs'])[0]['operation'] == '0'
    row['observer_jobs'][0]['status'] = 'complete'
    row['observer_jobs'].append({'operation': '3', 'status': 'planned'})
    pending = row['observer_jobs'][1:]
    assert observer._poll_batch(row, pending)[0]['operation'] == '1'
    row['observer_jobs'][2]['status'] = 'complete'
    pending = [row['observer_jobs'][1], row['observer_jobs'][3]]
    assert observer._poll_batch(row, pending)[0]['operation'] == '1'
    assert observer._poll_batch(row, pending)[0]['operation'] == '3'


@pytest.mark.parametrize('template', [False, True])
def test_next_optimizer_and_terminal_collection_do_not_wait_for_observers(record, tmp_path, template):
    """A background monitor cannot block the next round or final normal completion."""
    store,row=record
    if template:
        from tests.test_ai_loop_windows import run_record
        store, row = run_record(tmp_path)
    row=reference(store,row)
    row=store.update(OWNER,row['id'],lambda current:current.update(phase='optimize',round=1,
        jobs=current['jobs']+[{'operation':'f'*32,'name':'next','kind':'optimizer','round':1,
                             'config':config(),'overrides':{},'status':'planned','started':False,'backend':None}]))
    backend=Backend();controller=LoopController(tmp_path,store,backend,FakeAI())
    asyncio.run(controller.tick(OWNER,row['id']))
    assert 'f'*32 in backend.starts
    current=store.read(OWNER,row['id'])
    assert len(current['observer_jobs'])==4
    assert all(job['status']=='running' for job in current['observer_jobs'])
    history=copy.deepcopy(current['history'])
    assert store.knowledge(OWNER)['entries']==[]
    store.update(OWNER,row['id'],lambda value:value.update(status='unconfirmed',cleanup_done=True))
    backend.done=True
    controller=LoopController(tmp_path,store,backend,FakeAI())
    asyncio.run(controller.tick(OWNER,row['id']))
    asyncio.run(controller.observers.tick(store.read(OWNER,row['id'])))
    current=store.read(OWNER,row['id'])
    assert all(job['report_done'] and job['simulation_complete'] for job in current['observer_jobs'])
    assert current['status']=='unconfirmed' and current['history']==history
    assert current['validation_count']==0 and current['best']==row['best'] and current['stagnation']==0
    assert store.knowledge(OWNER)['entries']==[]
    assert not controller.observers.pending(current)


@pytest.mark.parametrize('status', ['paused','stopped'])
def test_pause_and_explicit_stop_guard_observer_launch(record,status):
    """Pause preserves planned jobs; stopping training does not discard user reports."""
    store,row=record;row=reference(store,row)
    row=store.update(OWNER,row['id'],lambda current:current.update(status=status))
    backend=Backend();observer=ObserverJobs(store,backend,owned_thread)
    asyncio.run(observer.tick(row))
    current=store.read(OWNER,row['id'])
    assert bool(backend.starts) == (status == 'stopped')
    assert all(job['status'] == ('planned' if status == 'paused' else 'running') for job in current['observer_jobs'])
    assert observer.pending(current)


def test_failed_ai_evaluation_recovers_current_round_without_changing_history(record):
    """An AI timeout cannot discard completed exact checkpoints or user-only checks."""
    store,row=record;row=reference(store,row,rounds=2)
    item=copy.deepcopy(row['history'][1]['observations'][0])
    item.update(exact=True,candidate=copy.deepcopy(row['jobs'][1]['candidate']))
    row=store.update(OWNER,row['id'],lambda current:current.update(status='failed',phase='evaluate',round=1,
        history=current['history'][:1],observations=[item],pending_ai={'stage':'evaluate'},errors=1,cleanup_done=True))
    original=copy.deepcopy(row)
    backend=Backend();backend.done=True
    observer=ObserverJobs(store,backend,owned_thread)
    assert [number for number,_ in observer.sources(row)]==[-1,0,1]
    for _ in range(3):
        asyncio.run(observer.tick(store.read(OWNER,row['id'])))
    current=store.read(OWNER,row['id'])
    checks=[job for job in current['observer_jobs'] if job['round']==1]
    assert {job['kind'] for job in checks}=={'observer_holdout','observer_full_range'}
    assert all(job['status']=='complete' and job['report_done'] for job in checks)
    assert len(current['observer_jobs'])==6 and not observer.pending(current)
    for key in ('status','history','observations','pending_ai','best','errors','stagnation','validation_count'):
        assert current[key]==original[key]


@pytest.mark.parametrize('rejection', ['not_exact','incomplete','failed_job','foreign_round'])
def test_current_checkpoint_requires_complete_exact_owned_round(record,rejection):
    """Unfinished or unrelated simulations cannot become recovered observer sources."""
    from backend.loops.pb8_loop_store import completed_round_observations
    store,row=record;row=reference(store,row)
    item=copy.deepcopy(row['history'][0]['observations'][0]);item['exact']=True
    row.update(history=[],phase='evaluate',observations=[item])
    if rejection=='not_exact':item['exact']=False
    elif rejection=='incomplete':item['assessment']['simulation_complete']=False
    elif rejection=='failed_job':row['jobs'][0]['status']='failed'
    else:row['jobs'][0]['round']=1
    assert completed_round_observations(row,0)==[]


def test_running_observers_finish_after_training_stop(record):
    """Stopping training preserves already required background reports."""
    store,row=record;row=reference(store,row)
    backend=Backend();observer=ObserverJobs(store,backend,owned_thread)
    asyncio.run(observer.tick(row))
    def stop(current):
        current.update(status='stopped',cleanup_done=True)
        current['observer_jobs'][0].update(status='complete',report_done=False)
    row=store.update(OWNER,row['id'],stop)
    assert not run_deletable(row)
    backend.done = True
    asyncio.run(observer.tick(row))
    current=store.read(OWNER,row['id'])
    assert not backend.stops and run_deletable(current)
    assert not observer.pending(current)


def test_training_deadline_does_not_discard_background_reports(record):
    """Local reports complete independently of the optimizer/rental time limit."""
    store,row=record;row=reference(store,row)
    backend=Backend();observer=ObserverJobs(store,backend,owned_thread)
    asyncio.run(observer.tick(row))
    row=store.update(OWNER,row['id'],lambda current:current.update(deadline=time.time()-1))
    backend.done=True
    asyncio.run(observer.tick(row))
    assert all(job['simulation_complete'] for job in store.read(OWNER,row['id'])['observer_jobs'])
    assert len(backend.starts)==4
    asyncio.run(observer.tick(store.read(OWNER,row['id'])))
    assert len(backend.starts)==4
    assert all(job['status']=='complete' for job in store.read(OWNER,row['id'])['observer_jobs'])


def test_report_failure_never_changes_optimizer_state(record, tmp_path):
    """Report retries remain isolated from global errors, repair logic and learning."""
    store,row=record;row=reference(store,row)
    backend=Backend();controller=LoopController(tmp_path,store,backend,FakeAI())
    row=store.update(OWNER,row['id'],lambda current:current.update(status='unconfirmed',cleanup_done=True))
    asyncio.run(controller.tick(OWNER,row['id']))
    backend.done=backend.broken=True
    for _ in range(3):
        asyncio.run(controller.tick(OWNER,row['id']))
    current=store.read(OWNER,row['id'])
    assert current['status']=='unconfirmed' and current['errors']==0
    assert not current.get('repair_error') and current['best'] is None
    assert all(job['report_done'] and job['error']=='Observer report unavailable' for job in current['observer_jobs'])
    assert all(job['display_status']=='report error' for job in _observer_reports(current))
    assert not controller.observers.pending(current)
    assert store.knowledge(OWNER)['entries']==[]


def test_permanent_observer_start_failure_cancels_only_owned_waiting_jobs(record):
    """A rejected start is reconciled and does not retry forever or block later rounds."""
    store,row=record;row=reference(store,row)
    class Rejected(Backend):
        """Simulate a local schema/version rejection before any simulation starts."""
        def start(self,current,job):
            raise ValueError('PB8 version changed')
    backend=Rejected();observer=ObserverJobs(store,backend,owned_thread)
    asyncio.run(observer.tick(row))
    current=store.read(OWNER,row['id'])
    assert len(backend.stops)==4 and not backend.starts
    assert not observer.pending(current) and current['errors']==0
    assert all(job['report_done'] and job['error']=='PB8 version changed' for job in current['observer_jobs'])


def test_delete_waits_for_successful_result_collection(record):
    """Finished simulations cannot be deleted while their metric reports are pending."""
    store,row=record
    row=store.update(OWNER,row['id'],lambda current:current.update(status='unconfirmed',cleanup_done=True,
        observer_jobs=[{'status':'complete','report_done':False}]))
    assert not run_deletable(row)


def test_ai_payload_and_learning_never_include_user_metrics(record,monkeypatch):
    """Inspect the actual serialized AI request after a dramatic user-only result."""
    store,row=record
    marker='PRIVATE_OBSERVER_RESULT'
    row=store.update(OWNER,row['id'],lambda current:current.update(rubric=RULE,
        observer_jobs=[{'name':marker,'metrics':{'gain':987654321}}]))
    ai=LoopAI(store)
    async def preflight(*args):
        return {'output_limit':1000}
    async def request(current,metadata,content,output_tokens):
        payload=json.dumps(content)
        assert marker not in payload and '987654321' not in payload
        assert 'observer_jobs' not in payload
        return '{"winner_operation":null,"finish":true}',{}
    monkeypatch.setattr(ai,'preflight',preflight);monkeypatch.setattr(ai,'_request',request)
    asyncio.run(ai.decide(row,'evaluate',{'observations':[]}))
    assert store.knowledge(OWNER)['entries']==[]


@pytest.mark.parametrize('status',['unconfirmed','completed','failed','stopping','stopped'])
@pytest.mark.parametrize('expired', [False, True])
def test_native_authorization_requires_exact_owned_observer_binding(record,tmp_path,status,expired):
    """Only an owned user report can launch after training stops or expires."""
    store,row=record
    data={'loop_id':row['id'],'loop_owner':OWNER,'filename':'native','operation_id':'f'*32,'loop_observer':True}
    row=store.update(OWNER,row['id'],lambda current:current.update(status=status,
        deadline=time.time()-1 if expired else current['deadline'], observer_jobs=[{
        'observer_only':True,'operation':'f'*32,'backend':{'id':'native'}}]))
    authorize_native_job(tmp_path,data,row['id'])
    backend=LoopBackend(tmp_path,store)
    assert backend.authorized(row,observer=True)['status']==status
    with pytest.raises(ValueError):backend.authorized(row)
    for mutation in ({'filename':'foreign'}, {'operation_id':'b'*32}, {'loop_observer':False}, {'loop_owner':'b'*32}):
        with pytest.raises(HTTPException):
            authorize_native_job(tmp_path,{**data,**mutation},row['id'])


def test_reducers_and_delta_projection_are_independent_of_rubric():
    """Incomplete/missing reports cannot claim improvement; reducers are fixed."""
    metrics=display_metrics({'per_report':[{'gain_strategy_eq':2,'drawdown_worst_strategy_eq':.2,'n_fills':2},
                                           {'gain_strategy_eq':4,'drawdown_worst_strategy_eq':.5,'n_fills':3}]})
    assert metrics['gain']==3 and metrics['drawdown']==.5 and metrics['trades']==5
    assert metrics['sharpe'] is None
    jobs=[{'operation':str(number+2)*32,'kind':'observer_holdout','round':number,'status':'complete',
           'metrics':{'gain':number+2,'drawdown':.5-number*.1},'simulation_complete':True,'report_done':True}
          for number in (-1,0,1)]
    reports=_observer_reports({'observer_jobs':jobs})
    assert reports[2]['delta_start']['gain']==2
    assert reports[2]['delta_previous']['gain']==1
    assert reports[2]['delta_previous']['drawdown']==pytest.approx(-.1)
    jobs[2]['simulation_complete']=False
    assert _observer_reports({'observer_jobs':jobs})[2]['display_status']=='incomplete'
    assert _observer_reports({'observer_jobs':jobs})[2]['delta_start']=={}


@pytest.mark.parametrize('completed_at', [130, 90, float('nan'), float('inf'), 10**12, None])
def test_report_duration_uses_native_completion_not_delayed_collection(record, monkeypatch, completed_at):
    """Late report polling preserves real runtime and rejects invalid native timestamps."""
    store, row = record
    row = reference(store, row)
    backend = Backend()
    observer = ObserverJobs(store, backend, owned_thread)
    row = observer.plan(row)
    operation = row['observer_jobs'][0]['operation']

    def prepared(value):
        """Create only temporary detached report state; never start a real process."""
        for job in value['observer_jobs']:
            job.update(status='skipped', report_done=True)
        job = value['observer_jobs'][0]
        job.update(status='running', started=True, run_started_at=100,
                   backend={'id': 'test', 'execution': 'validation'}, report_done=False)

    store.update(OWNER, row['id'], prepared)
    monkeypatch.setattr(backend, 'poll', lambda *_: {
        'status': 'complete', 'started': True,
        'source': {'started_at': 100, 'completed_at': completed_at}})
    before = time.time()
    asyncio.run(observer.tick(store.read(OWNER, row['id'])))
    job = next(job for job in store.read(OWNER, row['id'])['observer_jobs'] if job['operation'] == operation)
    assert job['report_done']
    assert job['ended_at'] == 130 if completed_at == 130 else job['ended_at'] >= before


def test_completed_native_summaries_recover_without_launching_backtests(record, monkeypatch):
    """Recollect saved native summaries once without preparing, starting or stopping simulations."""
    store, row = record
    row = reference(store, row)
    backend = Backend()
    observer = ObserverJobs(store, backend, owned_thread)
    row = observer.plan(row)

    def complete(current):
        """Simulate older completed native reports whose GUI summaries predate native metrics."""
        for job in current['observer_jobs']:
            job.update(status='complete', started=True, report_done=True,
                       backend={'execution': 'validation', 'id': job['operation']},
                       config={**job['config'], 'config_version': 'v9.0.0'},
                       metric_summary_version=2, metrics={'drawdown': None})

    row = store.update(OWNER, row['id'], complete)
    monkeypatch.setattr(backend, 'poll', lambda *_: {'status': 'complete', 'started': True})
    collected = []

    def collect(current, job):
        """Read retained native observations without provider access."""
        collected.append(job['operation'])
        return {'reports': 1, 'per_report': [{'cagr_fraction_strategy_equity': .8,
                'drawdown_max_fraction_strategy_equity': .25}],
                'user_only_metrics': {'gain': 1.3},
                'assessment': {'simulation_complete': True, 'comparable': True, 'hard_targets_met': True}}

    def forbidden(*args):
        """Fail on any simulation lifecycle mutation during recovery."""
        pytest.fail('Completed report recovery must not launch or stop a backtest')

    monkeypatch.setattr(backend, 'observations', collect)
    for name in ('prepare', 'start', 'stop', 'poll'):
        monkeypatch.setattr(backend, name, forbidden)
    asyncio.run(observer.tick(row, allow_launch=False))
    result = store.read(OWNER, row['id'])
    assert len(collected) == len(row['observer_jobs'])
    assert all(job['metric_summary_version'] == 3 and job['metrics']['cagr'] == .8
               and job['metrics']['drawdown'] == .25 and job['metrics']['gain'] == 1.3 for job in result['observer_jobs'])
    asyncio.run(observer.tick(result, allow_launch=False))
    assert len(collected) == len(row['observer_jobs'])


def test_training_collection_has_own_bounded_cycle_amid_planned_report_backlog(record):
    """Completed native jobs need not wait for every newly planned report to launch."""
    store, row = record
    row.update(optimizer_research_version=1, phase='optimize')
    row['observer_jobs'] = [
        {'operation': f'old{i}', 'status': 'running', 'started': True, 'backend': {'id': str(i)}}
        for i in range(2)] + [{'operation': f'new{i}', 'status': 'planned', 'backend': None} for i in range(100)]
    observer = ObserverJobs(store, Backend(), owned_thread)
    assert observer._poll_batch(row, row['observer_jobs'])[0]['operation'] == 'old0'
    assert observer._poll_batch(row, row['observer_jobs'])[0]['operation'] == 'old1'
    batch = observer._poll_batch(row, row['observer_jobs'])
    assert [job['operation'] for job in batch] == ['new0', 'old0']
    assert batch[1]['_poll_only'] and len(batch) <= 2
    assert '_poll_only' not in row['observer_jobs'][0]
    row['status'] = 'completed'
    assert observer._poll_batch(row, row['observer_jobs']) == row['observer_jobs'][:4]
    assert not observer._training_collect_cursors


@pytest.mark.parametrize('native_state', ['complete', 'queued'])
def test_extra_training_collection_cannot_launch_or_stop_backends(record, monkeypatch, native_state):
    """At most the regular slot prepares/starts work; the added slot only reconciles."""
    store, row = record
    row = reference(store, row)
    backend = Backend()
    observer = ObserverJobs(store, backend, owned_thread)
    row = observer.plan(row)
    old, new = [job['operation'] for job in row['observer_jobs'][:2]]

    def prepare_state(current):
        """Use isolated owned fixtures for one existing job and one planned report."""
        current.update(optimizer_research_version=1, phase='optimize')
        for job in current['observer_jobs'][2:]:
            job.update(status='skipped', report_done=True)
        current['observer_jobs'][0].update(status='running', started=True, backend={'id': 'old'})

    row = store.update(OWNER, row['id'], prepare_state)
    observer._training_poll_cursors[(OWNER, row['id'])] = (
        old, row['observer_jobs'][-1]['operation'], time.monotonic())
    monkeypatch.setattr(backend, 'poll', lambda current, job: {
        'status': native_state if job['operation'] == old else 'queued',
        'started': job['operation'] == old})
    asyncio.run(observer.tick(row))
    assert list(backend.prepared) == [new]
    assert backend.starts == [new] and not backend.stops
    saved = store.read(OWNER, row['id'])
    result = saved['observer_jobs'][0]
    assert result['status'] == native_state
    assert bool(result.get('report_done')) == (native_state == 'complete')
    assert all('_poll_only' not in job for job in saved['observer_jobs'])


@pytest.mark.parametrize('broken', [False, True])
def test_terminal_pb9_summary_backlog_uses_bounded_atomic_batches(record, monkeypatch, broken):
    """A real archived backlog advances without per-row hydration or any job lifecycle calls."""
    store, row = record
    backend = Backend()
    observer = ObserverJobs(store, backend, owned_thread)
    row = observer.plan(reference(store, row))
    sample = row['observer_jobs'][0]
    def completed(current):
        """Simulate retained PB9 reports before Gain was collected."""
        current.update(status='failed', cleanup_done=True, observer_jobs=[{
            **copy.deepcopy(sample), 'operation': format(index + 1, '032x'),
            'status': 'complete', 'report_done': True, 'metric_summary_version': 2,
            'config': {**sample['config'], 'config_version': 'v9.0.0'}} for index in range(26)])
    row = store.update(OWNER, row['id'], completed)
    collected, writes = [], []
    def collect(current, job):
        """Return display-only gain without invoking native execution."""
        collected.append(job['operation'])
        if broken and job['operation'] == format(1, '032x'):
            raise ValueError('Unreadable retained report')
        return {'reports': 1, 'per_report': [{'cagr_fraction_strategy_equity': .8}],
                'user_only_metrics': {'gain': 1.3}, 'assessment': {'simulation_complete': True}}
    def forbidden(*args, **kwargs):
        """Recovery cannot start/stop/poll jobs or re-read the whole run per report."""
        pytest.fail('Unexpected lifecycle or per-report runtime read')
    monkeypatch.setattr(backend, 'observations', collect)
    for method in ('prepare', 'start', 'stop', 'poll'):
        monkeypatch.setattr(backend, method, forbidden)
    monkeypatch.setattr(store, 'read_runtime', forbidden)
    original = store.update_runtime_fields
    def persist(*args, **kwargs):
        """Count one merge under the existing cross-process lock per batch."""
        writes.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr(store, 'update_runtime_fields', persist)
    asyncio.run(observer.tick(row, allow_launch=False))
    assert len(collected) == 20 and len(writes) == 1
    asyncio.run(observer.tick(store.read(OWNER, row['id']), allow_launch=False))
    current = store.read(OWNER, row['id'])
    assert len(writes) == 2
    assert sum(j.get('metrics', {}).get('gain') == 1.3 for j in current['observer_jobs']) == (25 if broken else 26)
    assert current['status'] == 'failed' and current['cleanup_done']
    if broken:
        for _ in range(2):
            asyncio.run(observer.tick(store.read(OWNER, row['id']), allow_launch=False))
        assert store.read(OWNER, row['id'])['observer_jobs'][0]['report_errors'] == 3


def test_completed_report_batch_preserves_concurrent_newer_metrics(record, monkeypatch):
    """A later collector/control action wins over the recovery's older snapshot."""
    store, row = record
    backend = Backend()
    observer = ObserverJobs(store, backend, owned_thread)
    row = observer.plan(reference(store, row))
    def completed(current):
        """Retain one historical PB9 result."""
        current.update(status='failed', cleanup_done=True, observer_jobs=current['observer_jobs'][:1])
        current['observer_jobs'][0].update(status='complete', report_done=True,
            metric_summary_version=2, config={'config_version': 'v9.0.0'})
    row = store.update(OWNER, row['id'], completed)
    def collect(current, job):
        """Publish a newer report while the old read completes."""
        def newer(saved):
            saved.update(status='paused')
            saved['observer_jobs'][0].update(metric_summary_version=3, metrics={'gain': 9.})
        store.update(OWNER, row['id'], newer)
        return {'reports': 1, 'per_report': [], 'user_only_metrics': {'gain': 1.3},
                'assessment': {'simulation_complete': True}}
    monkeypatch.setattr(backend, 'observations', collect)
    asyncio.run(observer.tick(row, allow_launch=False))
    saved = store.read(OWNER, row['id'])
    assert saved['status'] == 'paused' and saved['observer_jobs'][0]['metrics']['gain'] == 9.
