"""Regression evidence for the real episode 1.3 AI workflow failures."""
import asyncio
import copy
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from backend.ai.ai_capabilities import AICapabilityService
from backend.ai import ai_market_data_tools as tools
from tests.test_backtest_v9_api import native, operation
from api import backtest_v9 as bt


def test_approved_starts_wait_and_recover_without_autostart(native, monkeypatch):
    """Two authorized jobs share one slot, survive API restart and never admit a third."""
    source, _, root = native
    service = AICapabilityService(root / 'review')
    jobs = [operation('enqueue', {'name': 'sample', 'config': source})['filename'] for _ in range(3)]
    busy, launches = [True], []
    def start(job, cancel, automatic=False):
        """Model native shared-slot admission with no real process."""
        if busy[0]:
            raise bt._QueueCapacityUnavailable(409, 'All shared backtest slots are occupied')
        busy[0] = True
        launches.append(job)
        row = bt._read(bt._job_path(job))
        row['status_override'] = 'running'
        bt._write(bt._job_path(job), row)
        return {'ok': True}
    monkeypatch.setattr(bt, '_start', start)
    monkeypatch.setattr(bt, '_queue_settings', lambda: {'autostart': False, 'cpu': 1})
    proposals = [SimpleNamespace(id=str(n)*32, owner='a'*32, conversation_id='b'*32,
        config={'job_id':job, 'digest':tools._job_identity(service, job)}) for n,job in enumerate(jobs[:2], 1)]
    for p in proposals:
        receipt = tools.execute_start(service, p, {})
        assert receipt['execution_status'] == 'waiting_capacity'
    assert not launches
    assert tools.execute_start(service, proposals[0], {})['execution_status'] == 'waiting_capacity'
    # Reconstructed native controller owns the durable requests, without an AI continuation.
    worker = bt.BacktestV9Worker(); worker._running = True
    busy[0] = False
    asyncio.run(worker._cycle())
    assert launches == jobs[:1]
    # Native completion frees the sole slot.
    bt._write(bt._job_path(jobs[0], '.state.json'), {'returncode': 0})
    busy[0] = False
    asyncio.run(worker._cycle())
    assert launches == jobs[:2]
    assert tools.execute_start(service, proposals[0], {})['execution_status'] == 'complete'
    asyncio.run(worker._cycle())
    assert launches == jobs[:2] and bt._job_status(jobs[2])[0] == 'queued'


def test_start_intent_cancel_and_identity_fail_closed(native, monkeypatch):
    """Cancellation and edited immutable snapshots cannot revive an approved start."""
    source, _, root = native
    svc = AICapabilityService(root / 'review')
    job = operation('enqueue', {'name':'sample', 'config':source})['filename']
    p = SimpleNamespace(id='c'*32, owner='a'*32, conversation_id='b'*32,
        config={'job_id':job, 'digest':tools._job_identity(svc,job)})
    monkeypatch.setattr(bt, '_start', lambda *a,**k: (_ for _ in ()).throw(bt._QueueCapacityUnavailable(409,'busy')))
    tools.execute_start(svc,p,{})
    changed = copy.copy(p); changed.owner = 'd'*32
    with pytest.raises(HTTPException): tools.execute_start(svc,changed,{})
    bt._stop(job)
    with pytest.raises(HTTPException): tools.execute_start(svc,p,{})
    worker = bt.BacktestV9Worker(); worker._running = True
    asyncio.run(worker._cycle())
    assert bt._job_status(job)[0] == 'stopped'


@pytest.mark.parametrize('binance', ['binance', 'binanceusdm', 'binance-usdm'])
def test_readiness_checks_each_exchange_and_redacts_success(tmp_path, monkeypatch, binance):
    """Binance missing HYPE must block comparison readiness, with fresh warmup/BTC evidence."""
    from api import pb9_ohlcv_tools
    from backend.ai import ai_pb9_backtests
    svc = AICapabilityService(tmp_path/'review')
    monkeypatch.setattr(svc, '_optimizer_api', lambda _: SimpleNamespace(native=SimpleNamespace(
        exchanges=lambda:{'backtest':['bybit','binance']})))
    source = {'backtest':{'start_date':'2025-06-30','end_date':'2026-12-31'}}
    monkeypatch.setattr(ai_pb9_backtests, '_source', lambda *a: ('resource',{},copy.deepcopy(source)))
    available, seen = [False], []
    def preflight(config,cancel):
        """Reflect the native best-per-coin trap when a request combines exchanges."""
        ex = config['backtest']['exchanges']; seen.append(ex)
        missing = ex == ['binance'] and not available[0]
        return {'aggregation_mode':'best_per_coin','summary':{'overall_status':'blocked' if missing else 'legacy',
            'headline':'Configured OHLCV source is incomplete' if missing else 'Configured source can satisfy the request'},
            'notes':['PB9 explicit source checked read-only: /private/ohlcv'],
            'market_data':{'start_date':'2025-05-30','coins':['BTC','HYPE']},
            'start_date_validation':{'valid':not missing},
            'exchanges':[{'exchange':ex[0],'counts':{'missing_local':int(missing)}}]}
    monkeypatch.setattr(pb9_ohlcv_tools,'preflight',preflight)
    args = {'resource':'resource','exchanges':['bybit',binance]}
    result = tools.backtest_readiness(svc,args)['report']
    assert result['summary']['overall_status'] == 'blocked'
    assert seen == [['bybit'],['binance']]
    assert result['per_exchange']['binance']['market_data']['coins'] == ['BTC','HYPE']
    assert '/private' not in str(result) and 'rejected' not in str(result)
    available[0] = True
    assert tools.backtest_readiness(svc,args)['report']['summary']['overall_status'] == 'ready'


def test_path_redaction_preserves_real_failure_and_success():
    """Redaction cannot invent a rejection in valid native reports or disclose host paths."""
    safe = AICapabilityService._path_free_error
    assert 'rejected' not in safe('PB9 explicit source checked read-only: /private/ohlcv')
    assert '/private' not in safe('PB9 explicit source checked read-only: /private/ohlcv')
    assert 'invalid' in safe("invalid config in '/private/config.json'")
    assert 'withheld' in safe("invalid config in '/private/config.json'")


@pytest.mark.parametrize('failure', ['snapshot', 'runtime', 'uncertain'])
def test_nontransient_start_failure_never_retries(native, monkeypatch, failure):
    """Edited identity, runtime rejection and uncertain launches require intervention."""
    source, _, root = native
    svc = AICapabilityService(root/'review')
    job = operation('enqueue',{'name':'sample','config':source})['filename']
    p = SimpleNamespace(id='c'*32,owner='a'*32,conversation_id='b'*32,
                        config={'job_id':job,'digest':tools._job_identity(svc,job)})
    calls = []
    def busy(*args,**kwargs):
        """Only the typed slot conflict authorizes later admission."""
        calls.append('busy')
        raise bt._QueueCapacityUnavailable(409,'busy')
    monkeypatch.setattr(bt,'_start',busy)
    tools.execute_start(svc,p,{})
    if failure != 'runtime':
        row=bt._read(bt._job_path(job))
        if failure == 'snapshot': row['config_snapshot']['backtest']['starting_balance']=1
        else: row['started_at']=__import__('time').time()
        bt._write(bt._job_path(job),row)
    def reject(*args,**kwargs):
        """A real nontransient runtime error cannot become a retry loop."""
        calls.append('reject')
        raise HTTPException(409,'PB9 source changed since enqueue')
    monkeypatch.setattr(bt,'_start',reject)
    worker=bt.BacktestV9Worker();worker._running=True
    asyncio.run(worker._cycle())
    # Even global autostart cannot revive a failed explicit start.
    monkeypatch.setattr(bt,'_queue_settings',lambda:{'autostart':True,'cpu':1})
    asyncio.run(worker._cycle())
    assert calls == (['busy','reject'] if failure=='runtime' else ['busy'])
    assert bt._read(bt._job_path(job,'.start.json'))['state']=='failed'


def test_completed_result_resolution_uses_native_job_directory(native, monkeypatch):
    """Resolve renamed AI results from the exact queue job, never the original source name."""
    source, _, root = native
    svc=AICapabilityService(root/'review')
    job=operation('enqueue',{'name':'ai_changed_name','config':source})['filename']
    seen=[]
    def discover(result_root,search,owner,snapshot):
        """Capture the exact native search root without reading runtime artifacts."""
        seen.append(search.relative_to(result_root).parts)
        return [str(search/'binance'/'2027-01-01'/'analysis.json')],None
    monkeypatch.setattr(bt,'_result_page_paths',discover)
    monkeypatch.setattr(bt,'_summaries',lambda paths:[{'path':str(paths[0].parent),'config_name':'ai_changed_name'}])
    monkeypatch.setattr(svc,'_resource_projection',lambda kind,version,item:{'resource':'fixture-result'})
    assert tools._completed_job_results(svc,job)['backtests']==[{'resource':'fixture-result'}]
    assert seen==[('ai_changed_name',job)]


@pytest.mark.parametrize('real_cancel', [True, False])
def test_shutdown_recovers_only_verified_unpublished_cancellation(native, monkeypatch, real_cancel):
    """A shutdown race cannot turn a real runtime failure into a retryable request."""
    from backend.pb9.pb9_config import PB9ConfigError, PB9CancelSignal
    source,_,root=native
    svc=AICapabilityService(root/'review')
    job=operation('enqueue',{'name':'sample','config':source})['filename']
    authority={'owner':'a'*32,'conversation_id':'b'*32,'proposal_id':'c'*32,
               'digest':tools._job_identity(svc,job)}
    cancel=PB9CancelSignal()
    def interrupted(*args,**kwargs):
        """Model shutdown during unpublished native preparation."""
        cancel.set()
        if real_cancel: raise PB9ConfigError('helper_cancelled')
        raise HTTPException(409,'PB9 source changed since enqueue')
    monkeypatch.setattr(bt,'_start',interrupted)
    with pytest.raises((PB9ConfigError,HTTPException)):
        bt._request_approved_start(job,authority,cancel)
    assert bt._read(bt._job_path(job,'.start.json'))['state']==('pending' if real_cancel else 'failed')
    if real_cancel:
        launches=[]
        monkeypatch.setattr(bt,'_start',lambda job,cancel: launches.append(job))
        restored=bt.BacktestV9Worker();restored._running=True
        asyncio.run(restored._cycle())
        assert launches==[job]


def test_redaction_keeps_errors_and_removes_credentials():
    """Path redaction preserves failure wording without returning credentials or Windows paths."""
    result=AICapabilityService._path_free_error(r'Invalid input C:\private\config.json password=very-secret')
    assert 'Invalid input' in result and 'very-secret' not in result and 'C:\\private' not in result


@pytest.mark.parametrize('status,retained', [('running','launched'),('complete','launched'),('stopped','cancelled'),('error','failed')])
def test_restart_reconciles_published_or_terminal_native_intents(native, monkeypatch, status, retained):
    """An API crash after publication cannot retain a ghost wait or relaunch a settled job."""
    source,_,root=native
    svc=AICapabilityService(root/'review')
    job=operation('enqueue',{'name':'sample','config':source})['filename']
    authority={'owner':'a'*32,'conversation_id':'b'*32,'proposal_id':'c'*32,'digest':tools._job_identity(svc,job)}
    monkeypatch.setattr(bt,'_start',lambda *a,**k: (_ for _ in ()).throw(bt._QueueCapacityUnavailable(409,'busy')))
    bt._request_approved_start(job,authority,bt.PB9CancelSignal())
    row=bt._read(bt._job_path(job));row['status_override']=status;bt._write(bt._job_path(job),row)
    assert bt._pending_start_jobs()==set()
    assert bt._read(bt._job_path(job,'.start.json'))['state']==retained
