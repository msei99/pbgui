"""Offline PB9 pipeline calibration: real cohort boundaries, full matrix and exact scope."""
from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.vast.vast_native_pipeline import (NativePipelineReader, case_settings, host_identity,
                                  pipeline_decision, pipeline_plan, validate_case,
                                  validate_plan, workload_fingerprint)


def cohort(generation, width=1024, *, phase='generation', rows=None, status='complete'):
    """Emit the exact native INFO shape, including its independent GPU row counter."""
    return (f'GPU cohort | gen={generation} phase={phase} status={status} | attempts={width} '
            f'prefilter=0 gpu_rows={width*4 if rows is None else rows} wall_s=300.000 attempts/s=1 gpu_rows/s=4\n')


def row(case, rate=10):
    """Build internally consistent full-cohort measurements at a controlled throughput."""
    count = case['search_cohort_size'] * 100
    return dict(case, source='native_pipeline_v2', clock='monotonic_observer_v1', valid=True,
                warmup_cohorts=1, completed_cohorts=100, completed_candidates=count,
                gpu_rows=count*4, scenario_count=4, rate_window_seconds=count/rate,
                rate_per_second=rate, dispatch_count=10, dispatch_min=1,
                dispatch_max=case['requested_batch_size'])


def complete_matrix(plan=None):
    """Drive the production planner; 6144 wins width and 512 wins survivor population."""
    plan = pipeline_plan() if plan is None else plan; cases = {}
    while True:
        decision = pipeline_decision(cases, plan)
        case = decision['next_case']
        if case is None:
            return cases, decision['recommended_case']
        rate = 5 + (case['requested_batch_size'] == 6144)*5 + (case['population_size'] == 512)*2
        cases[case['id']] = row(case, rate)


def test_matrix_never_stops_at_small_plateau_and_tests_population_separately():
    """A 128/512 plateau still reaches all larger CUDA paths before population tests."""
    plan = pipeline_plan(); cases, chosen = complete_matrix(plan)
    assert [x['requested_batch_size'] for x in list(cases.values())[:7]] == plan['batch_sizes']
    assert all(x['population_size'] == 128 for x in list(cases.values())[:7])
    assert [x['population_size'] for x in list(cases.values())[7:]] == [256, 512, 1024]
    assert chosen == case_settings(512, 6144)
    assert chosen['population_size'] != chosen['requested_batch_size']


@pytest.mark.parametrize('change', [
    {'batch_sizes':[128,256]}, {'batch_sizes':[512,128]}, {'batch_sizes':[128,True,512]},
    {'batch_sizes':[128,512,512]}, {'case_timeout_seconds':False}, {'sample_seconds':1},
    {'sample_seconds':1800, 'case_timeout_seconds':600},
    {'tuning_mode':'off'}, {'population_sizes':[128,1024]}, {'extra':1},
])
def test_plan_rejects_ambiguous_or_unbounded_matrix(change):
    """A review cannot silently become a different or undersized test."""
    with pytest.raises(ValueError): validate_plan(dict(pipeline_plan(), **change))


def test_reader_counts_only_whole_following_cohorts_with_monotonic_wall(tmp_path):
    """Seed startup and zero-work gen1 are excluded; search gaps belong to the rate."""
    now = [10.0]; case = case_settings(128,1024); reader = NativePipelineReader(case, clock=lambda:now[0])
    path=tmp_path/'native.log'; path.write_text(cohort(0,phase='seeds')+cohort(1,width=0))
    assert reader.read(path) is None
    now[0]=370.0
    with path.open('a') as f:
        f.write('GPU replay start | batch_candidates=927\n'+cohort(2))
        f.write('GPU replay start | batch_candidates=17\n'+cohort(3,status='interrupted'))
    result=reader.read(path); validate_case(result,case,300)
    assert result['completed_candidates']==1024 and result['gpu_rows']==4096
    assert result['rate_window_seconds']==360.0 and result['dispatch_max']==927
    assert result['dispatch_min']==927  # The following interrupted batch is not evidence.
    assert reader.read(path)==result


def test_reader_never_credits_already_buffered_work(tmp_path):
    """A delayed first read cannot borrow precomputed results into a short timer."""
    path=tmp_path/'log';path.write_text(cohort(0,phase='seeds')+cohort(1)+cohort(2))
    now=[100.0];r=NativePipelineReader(case_settings(128,1024),clock=lambda:now[0])
    assert r.read(path) is None
    now[0]=400
    with path.open('a') as f:f.write('GPU replay start | batch_candidates=512\n'+cohort(3))
    result=r.read(path)
    assert result['completed_cohorts']==1 and result['rate_window_seconds']==300
    assert result['warmup_cohorts']==3


@pytest.mark.parametrize('broken', [
    cohort(2,width=512),cohort(2,rows=0),cohort(2,status='failed'),
    'GPU replay start | batch_candidates=2048\n'+cohort(2),cohort(0),
    cohort(2).replace('wall_s=300.000','wall_s=1.2.3'),
    cohort(2).replace('wall_s=300.000','wall_s=.'),
])
def test_reader_rejects_wrong_or_unproven_work(tmp_path,broken):
    """Changed cohorts, wrong GPU row counts and duplicate generations fail closed."""
    path=tmp_path/'log';path.write_text(cohort(0));now=[0.0]
    r=NativePipelineReader(case_settings(128,1024),clock=lambda:now[0]);r.read(path);now[0]=400
    with path.open('a') as f:f.write(broken)
    assert r.read(path) is None


@pytest.mark.parametrize('change', [
    {'rate_per_second':float('nan')},{'rate_window_seconds':1},{'completed_candidates':128},
    {'dispatch_max':99999},{'clock':'wall_clock'},{'tuning_mode':'off'},{'scenario_count':False},
])
def test_profile_validation_recomputes_measured_rate(change):
    """Fabricated speed, partial work and axis conflation cannot be applied."""
    case=case_settings(128,1024)
    with pytest.raises(ValueError):validate_case(dict(row(case),**change),case,300)


def test_workload_identity_preserves_policy_and_data_but_excludes_test_axes():
    """Profiles bind strategy, dataset, mode and work cap, independently of search axes."""
    base={'config_version':'v9.0.0','bot':{'portfolio':{'strategy_kind':'ema_anchor'}},
          'backtest':{'start_date':'2024-01-01'},'optimize':{'n_cpus':12,'population_size':None,
          'gpu':{'batch_size':None,'search_cohort_size':None,'tuning_mode':'max'}}}
    changed=deepcopy(base);changed['optimize'].update(population_size=512)
    changed['optimize']['gpu'].update(batch_size=6144,search_cohort_size=6144)
    assert workload_fingerprint(base)==workload_fingerprint(changed)
    for mode,budget in [('off',None),('max',123)]:
        changed=deepcopy(base);changed['optimize']['gpu'].update(tuning_mode=mode,max_dispatch_candidate_bars=budget)
        assert workload_fingerprint(base)!=workload_fingerprint(changed)
    changed=deepcopy(base);changed['backtest']['start_date']='2025-01-01'
    assert workload_fingerprint(base)!=workload_fingerprint(changed)
    assert host_identity({'cpu_model':'Example CPU','cpu_cores':15.36})=={'cpu_model':'EXAMPLE CPU','cpu_cores':15.36}


@pytest.mark.parametrize('stop_tail', [False, True, 'invalid'])
@pytest.mark.parametrize('protocol', [6, 7])
def test_worker_runs_same_matrix_without_cuda_or_runtime_data(worker_image_imports, tmp_path,monkeypatch,stop_tail,protocol):
    """Exercise shared production process ownership, stopping and independent knobs."""
    from setup.vast_gpu_benchmark import cloud_worker as w
    from backend.vast import vast_native_pipeline as pipeline
    monkeypatch.setattr(w,'ROOT',tmp_path);monkeypatch.setattr(w,'GUARD_ROOT',tmp_path)
    monkeypatch.setattr(w,'seed_calibration_case_caches',lambda *_:None)
    monkeypatch.setattr(w,'gpu_memory_used_bytes',lambda:100)
    monkeypatch.setattr(w,'gpu_power_sample',lambda:(90,99))
    monkeypatch.setattr(w,'optimizer_command',lambda p:[str(p)])
    monkeypatch.setattr(w.time,'sleep',lambda _:None)
    (tmp_path/'guard.json').write_text(json.dumps({'deadline':w.time.time()+10000}))
    seen=[];clock=[0.0];RealReader=NativePipelineReader
    monkeypatch.setattr(pipeline,'NativePipelineReader',lambda c, **kw:RealReader(c,clock=lambda:clock[0], **kw))
    class Process:
        """Flush cold and measured records in separate observer iterations."""
        def __init__(self,args,**kwargs):
            self.config=json.loads(Path(args[0]).read_text());seen.append(self.config)
            self.stream=kwargs['stdout'];self.count=0;self.returncode=None
        def poll(self):
            """Advance only this isolated process's monotonic observation clock."""
            if self.returncode is not None:return self.returncode
            width=self.config['optimize']['gpu']['search_cohort_size']
            if self.count==0:
                clock[0]=0
                cold=cohort(0,width,phase='seeds')
                if stop_tail=='invalid':cold=cold.replace('wall_s=300.000','wall_s=1.2.3')
                self.stream.write(cold.encode())
            elif self.count==1:
                clock[0]=360;self.stream.write(('GPU replay start | batch_candidates='+str(self.config['optimize']['gpu']['batch_size'])+'\n'+cohort(2,width)).encode())
            elif self.count==2:
                clock[0]=720;self.stream.write(('GPU replay start | batch_candidates='+str(self.config['optimize']['gpu']['batch_size'])+'\n'+cohort(3,width)).encode())
            self.count+=1;self.stream.flush();return None
        def wait(self):
            """Return the controlled native shutdown outcome."""
            return self.returncode
    monkeypatch.setattr(w.subprocess,'Popen',Process)
    def stop_process(process):
        """A native cancellation tail must not invalidate an accepted window."""
        if stop_tail:
            width=process.config['optimize']['gpu']['search_cohort_size']
            process.stream.write(cohort(3,width,status='failed').encode());process.stream.flush()
        process.returncode=130
    monkeypatch.setattr(w,'stop_process',stop_process)
    config={'config_version':'v9.0.0','backtest':{'exchanges':['bybit']},
            'optimize':{'population_size':None,'gpu':{},'n_cpus':12}}
    source=deepcopy(config)
    result=w.run_calibration(config,{'vram_bytes':12*1024**3},{},pipeline_plan([128,512,1024], protocol=protocol))
    if stop_tail=='invalid':
        assert result['status']=='failed' and result['stop_reason']=='invalid_evidence'
        assert len(seen)==1 and config==source
        return
    assert result['status']=='completed' and result['stop_reason']=='matrix_complete'
    assert config==source
    if protocol == 7:
        assert result['selected_case_id']=='p8192-b1024-c8192-max'
        assert len(seen)==9
        assert any(c['optimize']['population_size']==8192 and c['optimize']['gpu']['batch_size']==1024
                   and c['optimize']['gpu']['search_cohort_size']==8192 for c in seen)
        return
    assert result['selected_case_id']=='p128-b1024-c1024-max'
    assert [c['optimize']['gpu']['batch_size'] for c in seen]==[128,512,1024,1024,1024,1024]
    assert [c['optimize']['population_size'] for c in seen]==[128,128,128,256,512,1024]
    assert all(c['optimize']['gpu']['tuning_mode']=='max' for c in seen)


@pytest.fixture(params=[6, 7])
def measured_profile(monkeypatch, request):
    """Supply isolated complete evidence; never read the user's calibration catalog."""
    from backend.vast import vast_calibration as calibration
    from backend.vast.vast_worker_profiles import worker_profile
    native = worker_profile('pb9')
    plan = pipeline_plan(protocol=request.param); cases, chosen = complete_matrix(plan)
    config = {'config_version':'v9.0.0','optimize':{'population_size':None,'n_cpus':12,
              'gpu':{'tuning_mode':'max','batch_size':None,'search_cohort_size':None}}}
    state = {'workers':12,'hardware':{'gpu':'RTX 3060','vram_bytes':12*1024**3,
              'pci_device_id':'2504','compute_capability':'8.6','cpu_model':'Example CPU','cpu_cores':12},
              'runtime_metrics':{'gpu_power_limit_watts':170}}
    identity = calibration.gpu_variant_identity({},dict(state['hardware'],gpu_power_limit_watts=170))
    evidence = dict(id='a'*64,protocol=request.param,runtime='pb9',measurement='native_pipeline_v2',
                    selected_case_id=chosen['id'],plan=plan,cases=cases,
                    population_size=chosen['population_size'],requested_batch_size=chosen['requested_batch_size'],
                    search_cohort_size=chosen['search_cohort_size'],tuning_mode='max',
                    hardware_identity=identity,gpu_variant_fingerprint=identity['fingerprint'],
                    host_identity=host_identity(state['hardware']),cpu_workers=12,
                    worker_image=native.image,pb8_revision=native.revision,
                    workload_fingerprint=workload_fingerprint(config, protocol=request.param))
    class Catalog:
        """Read only this fixture's profile rows."""
        def __init__(self,*args,**kwargs):
            """Avoid the real profile catalog."""
        def list(self):
            """Return the isolated measured row."""
            return [evidence]
    monkeypatch.setattr(calibration,'CalibrationProfiles',Catalog)
    monkeypatch.setattr(calibration,'PIPELINE_CALIBRATION_IMAGES',{native.image})
    if request.param == 7:
        monkeypatch.setattr(calibration,'WIDE_PIPELINE_CALIBRATION_IMAGES',{native.image})
    return config,state,evidence


def test_complete_profile_applies_independent_auto_axes(measured_profile):
    """A measured batch can be much larger than the retained population, without disabling Max."""
    from backend.vast.vast_pb9 import resolve_gpu_settings
    config,state,evidence=measured_profile
    result=resolve_gpu_settings(config,state,{})
    assert result['applied_by']=='native_calibration'
    assert config['optimize']['population_size']==512
    assert config['optimize']['gpu']=={'tuning_mode':'max','batch_size':6144,'search_cohort_size':6144}
    assert result['preserved']['batch_size'] is None


@pytest.mark.parametrize('field,value',[('population_size',128),('batch_size',1024),('search_cohort_size',512),('tuning_mode','off')])
def test_explicit_values_prevent_pipeline_override(measured_profile,field,value):
    """A saved explicit search/execution choice cannot be replaced by a faster profile."""
    from backend.vast.vast_pb9 import resolve_gpu_settings
    config,state,_=measured_profile
    owner=config['optimize'] if field=='population_size' else config['optimize']['gpu'];owner[field]=value
    before=deepcopy(config);result=resolve_gpu_settings(config,state,{})
    assert config==before and result['calibration_profile_id'] is None


@pytest.mark.parametrize('change', ['cpu_model','cpu_cores','workers','revision','image','workload','gpu_power'])
def test_profile_never_crosses_host_or_source_scope(measured_profile,change):
    """Measured pipeline throughput is not portable to a different CPU, policy or source."""
    from backend.vast.vast_native_pipeline import matching_profile
    config,state,evidence=measured_profile
    if change in ('cpu_model','cpu_cores'):state['hardware'][change]='Other CPU' if change=='cpu_model' else 8
    elif change=='workers':state['workers']=8
    elif change=='revision':evidence['pb8_revision']='b'*40
    elif change=='image':evidence['worker_image']='other'
    elif change=='workload':config['backtest']={'start_date':'2025-01-01'}
    else:state['runtime_metrics']['gpu_power_limit_watts']=130
    assert matching_profile(config,state,{}) is None


def test_finalize_refuses_partial_matrix_before_source_or_credentials():
    """Timeouts and incomplete followup generations never create an automatic profile."""
    from backend.vast.vast_native_pipeline import finalize_result
    class Store:
        """Fail if partial evidence reaches any external/runtime read."""
        def read(self,*_):pytest.fail('Unnecessary persistent or credential access')
    with pytest.raises(ValueError,match='did not complete'):
        finalize_result(Store(),'a'*32,{'schema':1,'protocol':6,'status':'failed',
                        'stop_reason':'rental_deadline','cases':{}},{'calibration_plan':pipeline_plan()})


def test_partial_and_buffered_cohorts_cannot_inflate_rate(tmp_path):
    """All first-read backlog is cold; incomplete later generations add no candidates."""
    clock=[0.0];path=tmp_path/'log';case=case_settings(128,1024)
    reader=NativePipelineReader(case,clock=lambda:clock[0])
    path.write_text(cohort(0)+cohort(2))
    assert reader.read(path) is None
    clock[0]=360
    with path.open('a') as f:f.write('GPU replay start | batch_candidates=900\n'+cohort(3,status='interrupted'))
    assert reader.read(path) is None
    with path.open('a') as f:f.write(cohort(4))
    result=reader.read(path)
    assert result['completed_candidates']==1024 and result['rate_window_seconds']==360


@pytest.mark.parametrize('prior_growth', [False, True])
def test_finalize_complete_matrix_through_shared_boundary(tmp_path,monkeypatch,measured_profile,prior_growth):
    """Only a complete reviewed matrix from the bound worker becomes a local profile."""
    from backend.vast.vast_calibration import finalize_calibration_result
    from backend.vast import vast_pb9
    config,state,evidence=measured_profile
    identifier='a'*32;lease='b'*32;root=tmp_path/identifier
    (root/'final-results').mkdir(parents=True)
    state.update(runtime='pb9',lease_id=lease,calibration_plan=evidence['plan'])
    result={'schema':1,'protocol':evidence['protocol'],'status':'completed','stop_reason':'matrix_complete',
            'population_size':evidence['population_size'],'selected_case_id':evidence['selected_case_id'],
            'cases':evidence['cases'],'hardware':state['hardware']}
    (root/'final-results/calibration-result.json').write_text(json.dumps(result))
    class Store:
        """Expose only fixture state and allowlisted immutable intents."""
        def __init__(self):
            """Bind the temporary test root."""
            self.root=tmp_path
        def read(self,owner,filename='state.json'):
            """Return no credentials or production data."""
            if filename=='state.json':return state
            return dict(image=evidence['worker_image'],pb8_revision=evidence['pb8_revision'],
                        offer={'machine_id':7,'gpu_name':'RTX 3060','vram_gb':12,'gpu_max_power_watts':170})
        def directory(self,owner):
            """Keep every source/result read in the test root."""
            return tmp_path/owner
    monkeypatch.setattr(vast_pb9,'_adapter',lambda:SimpleNamespace(load=lambda _:deepcopy(config)))
    if prior_growth:
        from backend.vast.vast_worker_profiles import PB9_PRIOR_GROWTH
        from backend.vast import vast_calibration as calibration
        evidence['worker_image'] = PB9_PRIOR_GROWTH.image
        evidence['pb8_revision'] = PB9_PRIOR_GROWTH.revision
        registry = 'WIDE_PIPELINE_CALIBRATION_IMAGES' if evidence['protocol'] == 7 else 'PIPELINE_CALIBRATION_IMAGES'
        monkeypatch.setattr(calibration, registry, {PB9_PRIOR_GROWTH.image})
        assert not calibration.calibration_worker_available(PB9_PRIOR_GROWTH.image, evidence['protocol'])
    profile=finalize_calibration_result(Store(),identifier)
    assert profile['worker_image'] == evidence['worker_image']
    assert profile['requested_batch_size']==6144 and profile['population_size']==512
    assert profile['host_identity']['cpu_model']=='EXAMPLE CPU'
    assert profile['hardware_identity']['provider']['machine_id']==7
    assert profile['workload_fingerprint']==workload_fingerprint(config, protocol=evidence['protocol'])
    result['cases'].pop(next(iter(result['cases'])))
    (root/'final-results/calibration-result.json').write_text(json.dumps(result))
    with pytest.raises((ValueError,TypeError)):finalize_calibration_result(Store(),identifier)


def test_measured_host_order_never_guesses_unknown_cpu_speed(monkeypatch,measured_profile):
    """Only exact measured machine/workload/CPU evidence can reorder affordable offers."""
    from backend.vast.vast_native_pipeline import measured_host_scores
    from backend.vast import vast_calibration
    config,state,evidence=measured_profile
    offers=[];profiles=[]
    for machine,model,rate in [(1,'Slow CPU',5),(2,'Fast CPU',15)]:
        offer={'id':machine,'machine_id':machine,'cpu_name':model,'cpu_cores':12,
               'gpu_name':'RTX 3060','vram_gb':12,'gpu_max_power_watts':170,'price_hour_usd':.1}
        candidate=deepcopy(evidence);candidate['host_identity']=host_identity({'cpu_model':model,'cpu_cores':12})
        candidate['hardware_identity']['provider']={'machine_id':machine,'gpu_name':'RTX 3060','vram_gb':12}
        chosen=candidate['selected_case_id'];case=candidate['cases'][chosen]
        candidate['cases'][chosen]=row({k:case[k] for k in ('id','population_size','requested_batch_size','search_cohort_size','tuning_mode')},rate)
        # Preserve the selected winner in both full matrices.
        for value in candidate['cases'].values():
            if value['id']!=chosen:
                rate = 2 if value['population_size']==128 and value['requested_batch_size']==6144 else 1
                value.update(rate_per_second=rate,rate_window_seconds=value['completed_candidates']/rate)
        profiles.append(candidate);offers.append(offer)
    monkeypatch.setattr(vast_calibration,'CalibrationProfiles',lambda *_a,**_k:SimpleNamespace(list=lambda:profiles))
    scores=measured_host_scores(offers,config,automatic_cpus=True)
    assert scores[2]>scores[1]
    offers[1]['cpu_name']='Unknown CPU'
    assert measured_host_scores(offers,config,automatic_cpus=True) is None


def test_reader_fails_fast_if_completed_cohorts_lack_dispatches(tmp_path):
    """Missing INFO dispatch evidence cannot consume the entire paid case timeout."""
    path=tmp_path/'log';path.write_text(cohort(0));now=[0.0]
    reader=NativePipelineReader(case_settings(128,1024),clock=lambda:now[0]);reader.read(path)
    now[0]=400
    with path.open('a') as stream:stream.write(cohort(1)+cohort(2)+cohort(3))
    assert reader.read(path) is None and reader.failed


def test_measured_host_order_accepts_native_auto_spellings(monkeypatch, measured_profile):
    """Native Auto strings must not be mistaken for authored numeric constraints."""
    from backend.vast.vast_native_pipeline import measured_host_scores
    from backend.vast import vast_calibration
    config,state,evidence=measured_profile
    config['optimize']['population_size']='auto'
    config['optimize']['gpu'].update(batch_size='auto',search_cohort_size='auto')
    evidence['workload_fingerprint']=workload_fingerprint(config, protocol=evidence['protocol'])
    evidence['hardware_identity']['provider']={'machine_id':7,'gpu_name':'RTX 3060','vram_gb':12}
    monkeypatch.setattr(vast_calibration,'CalibrationProfiles',lambda *_a,**_k:SimpleNamespace(list=lambda:[evidence]))
    offer={'id':7,'machine_id':7,'cpu_name':'Example CPU','cpu_cores':12,
           'gpu_name':'RTX 3060','vram_gb':12,'gpu_max_power_watts':170,'price_hour_usd':.1}
    assert measured_host_scores([offer],config,automatic_cpus=True)[7]>0


def test_reader_rejects_backlog_instead_of_crediting_old_work(tmp_path):
    """A buffered log exceeding one bounded observation cannot inflate measured speed."""
    path=tmp_path/'log'
    with path.open('wb') as stream:stream.truncate(8*1024*1024+1)
    reader=NativePipelineReader(case_settings(128,1024))
    assert reader.read(path) is None and reader.failed


def test_newer_complete_profile_is_preferred_without_duplicate_pin_registration(monkeypatch, measured_profile):
    """Catalog order cannot make legacy evidence shadow the wider complete matrix."""
    from backend.vast import vast_calibration as calibration
    from backend.vast.vast_native_pipeline import matching_profile, measured_host_scores
    config, state, evidence = measured_profile
    if evidence['protocol'] != 7:
        return
    legacy = deepcopy(evidence)
    plan, chosen = None, None
    legacy['plan'] = pipeline_plan()
    legacy['cases'], chosen = complete_matrix(legacy['plan'])
    legacy.update(protocol=6, id='6'*64, selected_case_id=chosen['id'],
                  workload_fingerprint=workload_fingerprint(config, protocol=6))
    selected = legacy['cases'][chosen['id']]
    selected['rate_per_second'] *= 2
    selected['rate_window_seconds'] /= 2
    evidence['id'] = '7'*64
    for item in (legacy, evidence):
        item['hardware_identity']['provider'] = {'machine_id':7, 'gpu_name':'RTX 3060', 'vram_gb':12}
    monkeypatch.setattr(calibration, 'CalibrationProfiles', lambda *_a, **_k: SimpleNamespace(list=lambda:[legacy,evidence]))
    monkeypatch.setattr(calibration, 'PIPELINE_CALIBRATION_IMAGES', frozenset())
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset({evidence['worker_image']}))
    assert matching_profile(config, state, {})['protocol'] == 7
    offer = {'id':7, 'machine_id':7, 'cpu_name':'Example CPU', 'cpu_cores':12,
             'gpu_name':'RTX 3060', 'vram_gb':12, 'gpu_max_power_watts':170, 'price_hour_usd':.1}
    assert measured_host_scores([offer], config, automatic_cpus=True)[7] == evidence['cases'][evidence['selected_case_id']]['rate_per_second']/.1


def test_invalid_catalog_row_does_not_shadow_valid_profile(monkeypatch, measured_profile):
    """An incomplete old matrix is ignored by matching and host ranking."""
    from backend.vast import vast_calibration as calibration
    from backend.vast import vast_native_pipeline as pipeline
    config, state, evidence = measured_profile
    evidence['hardware_identity']['provider'] = {'machine_id':7, 'gpu_name':'RTX 3060', 'vram_gb':12}
    broken = deepcopy(evidence)
    broken['cases'] = {'incomplete': True}
    decide = pipeline.pipeline_decision
    monkeypatch.setattr(pipeline, 'pipeline_decision', lambda cases, plan: (
        {'recommended_case': None} if cases == {'incomplete': True} else decide(cases, plan)))
    monkeypatch.setattr(calibration, 'CalibrationProfiles', lambda *_a, **_k: SimpleNamespace(list=lambda:[broken,evidence]))
    assert pipeline.matching_profile(config, state, {})['selected_case_id'] == evidence['selected_case_id']
    offer = {'id':7, 'machine_id':7, 'cpu_name':'Example CPU', 'cpu_cores':12,
             'gpu_name':'RTX 3060', 'vram_gb':12, 'gpu_max_power_watts':170, 'price_hour_usd':.1}
    assert pipeline.measured_host_scores([offer], config, automatic_cpus=True)[7] > 0
