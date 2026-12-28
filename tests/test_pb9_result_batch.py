"""Native result batches preserve single-record validation and bounded process ownership."""
import copy
import json
import os
from pathlib import Path
import threading
import time
from datetime import date,timedelta

import pytest

from backend.pb9 import pb9_config
from tests.test_pb9_config import runtime, validation_runtime, result_runtime


@pytest.fixture
def counted_runtime(result_runtime):
    """Count real isolated helper imports and validations without importing any real bot code."""
    value=result_runtime
    value.imports=value.root/'batch-imports.txt'
    value.calls=value.root/'batch-validations.txt'
    value.pid=value.root/'batch-pid.txt'
    value.loader.write_text(value.loader.read_text()+
        f'\nimport os\nPath({str(value.imports)!r}).open("a").write("import\\n")\n'
        f'Path({str(value.pid)!r}).write_text(str(os.getpid()))\n'
        '_batch_original=prepare_config\n'
        'def prepare_config(config, **kwargs):\n'
        f'    Path({str(value.calls)!r}).open("a").write("validate\\n")\n'
        '    return _batch_original(config, **kwargs)\n')
    return value


def documents(count):
    """Supply ordered authored configs with native result-only fields and distinct GUI provenance."""
    return [{'config_version':'v9.0.0','bot':{'long':{},'short':{'enabled':False}},
        'backtest':{'start_date':(date(2025,1,1)+timedelta(days=index)).isoformat(),'coins':{'bybit':['HYPE']},'cache_dir':'/fixture/cache'},
        'metrics':{'objectives':{'fixture':index/100}},'disable_plotting':True,
        'pbgui':{'note':str(index)}} for index in range(count)]


def batch(env, values, **kwargs):
    """Use the real transport and temporary native environment only."""
    return pb9_config.validate_pb9_result_documents(values,env.root,env.python,**kwargs)


def test_51_results_need_two_imports_but_51_canonical_validations(counted_runtime):
    """Reduce process/import count while preserving sparse config, ordering and GUI metadata."""
    env=counted_runtime;values=documents(51);before=copy.deepcopy(values)
    checked=batch(env,values)
    assert len(checked)==51 and values==before
    assert len(env.imports.read_text().splitlines())==2
    assert len(env.calls.read_text().splitlines())==51
    assert [item['pbgui']['note'] for item in checked]==[str(index) for index in range(51)]
    for item,original in zip(checked,before):
        assert item['config']=={'config_version':'v9.0.0','bot':original['bot'],'backtest':{'start_date':original['backtest']['start_date']}}
        assert item['source']['result_records_module_file']==str(env.records)
    assert 'pbgui' not in json.loads(env.extract_marker.read_text())
    single=pb9_config.validate_pb9_document(values[0],env.root,env.python,validation_target='result')
    assert checked[0]==single
    checked[0]['pbgui']['note']='changed'
    assert checked[1]['pbgui']['note']=='1' and values==before


def test_request_size_splits_before_transport_limit(counted_runtime):
    """Small record counts with large documents still respect the existing one-MB request cap."""
    env=counted_runtime;values=documents(4)
    for value in values:value['note']='x'*300000
    assert len(batch(env,values))==4
    assert len(env.imports.read_text().splitlines())==2
    assert len(env.calls.read_text().splitlines())==4


def test_native_reader_shared_objects_cannot_alias_other_results(counted_runtime):
    """A native reader reusing a scratch dictionary cannot overwrite an earlier result in its batch."""
    env=counted_runtime
    env.records.write_text(env.records.read_text()+
        '\n_original_extract=extract_result_config\n_shared={}\n'
        'def extract_result_config(source):\n'
        '    _shared.clear()\n    _shared.update(_original_extract(source))\n    return _shared\n')
    values=documents(4)
    checked=batch(env,values)
    assert [item['config']['backtest']['start_date'] for item in checked]==[item['backtest']['start_date'] for item in values]


def test_large_single_document_preserves_legacy_envelope_and_order(counted_runtime):
    """A valid near-limit record falls back to one owned request without changing adjacent order."""
    env=counted_runtime;values=documents(3)
    values[1]['note']='x'*(pb9_config.MAX_VALIDATION_BYTES-8192+500)
    checked=batch(env,values)
    assert [item['pbgui']['note'] for item in checked]==['0','1','2']
    assert checked[1]['config']['note']==values[1]['note']
    assert len(env.imports.read_text().splitlines())==3


def test_cancellation_between_batches_does_not_start_another_helper(counted_runtime,monkeypatch):
    """A completed first chunk cannot revive processing after its owner cancels."""
    env=counted_runtime;cancel=pb9_config.PB9CancelSignal();original=pb9_config._run_helper;calls=[]
    def helper(*args,**kwargs):
        """Request cancellation as soon as the first isolated helper has completed."""
        calls.append(True)
        result=original(*args,**kwargs)
        cancel.set()
        return result
    monkeypatch.setattr(pb9_config,'_run_helper',helper)
    with pytest.raises(pb9_config.PB9ConfigError) as error:batch(env,documents(51),cancel_event=cancel)
    assert error.value.error_codes==('helper_cancelled',)
    assert len(calls)==1 and len(env.calls.read_text().splitlines())==32


def test_invalid_record_stops_import_without_weakening_native_rejection(counted_runtime):
    """A bad record aborts the ordered result, including after a successful earlier chunk."""
    env=counted_runtime;values=documents(70)
    values[35]['backtest']['unknown_field']=1
    with pytest.raises(pb9_config.PB9ConfigError) as error:batch(env,values)
    assert error.value.error_codes==('native_config_rejected',)
    assert len(env.imports.read_text().splitlines())==2
    assert len(env.calls.read_text().splitlines())==36


@pytest.mark.parametrize('value',[None,{},[None],[{'pbgui':None}],[{'bad':float('nan')}]])
def test_malformed_batch_never_imports_native_modules(counted_runtime,value):
    """Protocol-invalid input cannot cross the native boundary."""
    env=counted_runtime
    with pytest.raises(pb9_config.PB9ConfigError):batch(env,value)
    assert not env.imports.exists()


def test_source_module_identity_remains_strict_for_batches(counted_runtime,tmp_path):
    """A selected runtime cannot substitute a result reader from outside its source root."""
    env=counted_runtime;outside=tmp_path/'outside-records.py'
    outside.write_text(env.records.read_text());env.records.unlink();env.records.symlink_to(outside)
    with pytest.raises(pb9_config.PB9ConfigError) as error:batch(env,documents(2))
    assert error.value.error_codes==('runtime_identity_mismatch',)


def test_cancelled_batch_joins_and_reaps_its_helper(counted_runtime):
    """Cancellation during a native check leaves no child process or partially accepted cohort."""
    env=counted_runtime
    env.loader.write_text(env.loader.read_text()+
        '\n_batch_slow_original=prepare_config\n'
        'def prepare_config(config, **kwargs):\n'
        '    import time\n    time.sleep(10)\n'
        '    return _batch_slow_original(config, **kwargs)\n')
    cancel=pb9_config.PB9CancelSignal()
    def stop():
        """Wait for this isolated helper to own its PID before cancelling the request."""
        deadline=time.monotonic()+5
        while not env.pid.exists() and time.monotonic()<deadline:time.sleep(.01)
        cancel.set()
    worker=threading.Thread(target=stop);worker.start()
    try:
        with pytest.raises(pb9_config.PB9ConfigError) as error:batch(env,documents(8),cancel_event=cancel)
        assert error.value.error_codes==('helper_cancelled',)
    finally:worker.join(timeout=6)
    assert not worker.is_alive()
    assert env.pid.exists()
    with pytest.raises(ChildProcessError):os.waitpid(int(env.pid.read_text()),os.WNOHANG)


def test_batch_output_cap_is_not_increased(counted_runtime,monkeypatch):
    """Large/untrusted responses retain the existing bounded transport and cleanup."""
    monkeypatch.setattr(pb9_config,'MAX_RESPONSE_BYTES',100)
    with pytest.raises(pb9_config.PB9ConfigError) as error:batch(counted_runtime,documents(2))
    assert error.value.error_codes==('helper_output_limit',)


def test_misaligned_response_cannot_drop_or_reorder_results(monkeypatch):
    """The batch envelope must return exactly one validated config per requested record."""
    monkeypatch.setattr(pb9_config,'_config_operation',lambda *args,**kwargs:{'configs':[],'source':{}})
    with pytest.raises(pb9_config.PB9ConfigError) as error:
        pb9_config.validate_pb9_result_documents(documents(2),'unused','unused')
    assert error.value.error_codes==('invalid_response',)


@pytest.mark.parametrize('historical',[False,True])
def test_loop_batches_only_candidates_with_metrics_and_allowed_training_windows(tmp_path,monkeypatch,historical):
    """Loop import preserves ordering, metrics and Holdout filtering while issuing one bulk request."""
    from types import SimpleNamespace
    from backend.loops.loop_runtime import LoopRuntime
    from backend.loops.pb8_loop_backend import LoopBackend
    from backend.loops.pb8_loop_store import LoopStore
    artifacts=[tmp_path/(str(index)+'.json') for index in range(3)]
    values=[{'config':{'config_version':'v9.0.0','bot':{'long':{'value':index}}},
             'backtest':{'allowed':index==2},'summary':{'gain':index} if index!=1 else {}} for index in range(3)]
    calls=[]
    def configs(records):
        """Observe the actual ordered native adapter boundary without a runtime or subprocess."""
        calls.append(copy.deepcopy(records))
        return [copy.deepcopy(item['config']) for item in records]
    api=SimpleNamespace(_resolve_result_path=lambda path:tmp_path,
        _pareto_files_for_listing=lambda path:(tmp_path,artifacts),
        _read_json=lambda path:values[int(path.stem)],_pareto_summary=lambda record,mode:record['summary'],
        _suite_metric_payload=lambda record:({},[]),native=SimpleNamespace(result_configs=configs))
    monkeypatch.setattr(LoopRuntime,'api',lambda profile:api)
    monkeypatch.setattr('backend.ai.ai_loop_windows.protected_holdout_plan',lambda record:{} if historical else None)
    monkeypatch.setattr('backend.ai.ai_loop_windows.historical_training_windows',lambda record,bt:{'labels':['training']} if bt['allowed'] else None)
    backend=LoopBackend(tmp_path,LoopStore(tmp_path/'loops'),runtime='v9')
    record={'settings':{'execution':'gpu'},'rubric':[{'metrics':['gain'],'direction':'max'}]}
    source={'path':'fixture','result':'fixture','modified':1}
    result=backend._result_candidates(record,source,{'operation':'a'*32,'config':{},'overrides':{}},historical=historical)
    expected=[2] if historical else [0,2]
    assert len(calls)==1 and [item['summary']['gain'] for item in calls[0]]==expected
    assert [item['metrics']['gain'] for item in result]==expected
    assert [item['source']['artifact'] for item in result]==[str(index)+'.json' for index in expected]
    assert all(item['source']['usable_candidates']==len(expected) for item in result)


def test_native_adapter_preserves_batch_gui_metadata_and_cancellation(monkeypatch):
    """The Loop adapter uses the batch gateway with its operation-scoped cancellation owner."""
    from backend.pb9.pb9_optimize_adapter import NativeOptimizeAdapter,REQUEST_CANCEL
    adapter=NativeOptimizeAdapter(None)
    monkeypatch.setattr(adapter,'options',lambda:('fixture-source','fixture-python',{}))
    selected=pb9_config.PB9CancelSignal();calls=[]
    def gateway(values,*args,**kwargs):
        """Record the shared native boundary and return detached canonical configs."""
        calls.append((values,args,kwargs))
        return [{'config':{'config_version':'v9.0.0'},'pbgui':{'note':'kept'}}]
    monkeypatch.setattr('backend.pb9.pb9_optimize_adapter.validate_pb9_result_documents',gateway)
    token=REQUEST_CANCEL.set(selected)
    try:result=adapter.result_configs([{'fixture':True}])
    finally:REQUEST_CANCEL.reset(token)
    assert calls[0][2]['cancel_event'] is selected
    assert result==[{'config_version':'v9.0.0','pbgui':{'note':'kept'}}]
