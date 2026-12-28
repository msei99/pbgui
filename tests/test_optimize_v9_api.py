"""Native optimizer isolation and shared engine contracts with temporary data only."""

import copy
import asyncio
import hashlib
import json
from pathlib import Path
from time import perf_counter

from fastapi import HTTPException
import pytest

from api import optimize_v9
from api.optimize_engine import OptimizeEngine
from backend.optimize.optimize_profile import OptimizeProfile
from backend.pb9.pb9_config import PB9CancelSignal


@pytest.fixture
def native_optimizer(tmp_path, monkeypatch):
    """Use real shared persistence/locks and replace only the native interpreter boundary."""
    from backend.pb9 import pb9_optimize_adapter as adapter
    from backend.pb9 import pb9_config_storage as storage
    metadata=json.loads((Path(__file__).parent/'fixtures/pb9_optimize_metadata.json').read_text())
    engine=optimize_v9.NativeOptimizeEngine();engine.PBGDIR=tmp_path
    monkeypatch.setattr(optimize_v9,'engine',engine)
    paths={'pb9dir':str(tmp_path/'source'),'pb9venv':str(tmp_path/'env/bin/python')}
    monkeypatch.setattr(engine.native,'paths',lambda:paths)
    monkeypatch.setattr(engine.native,'metadata',lambda **kwargs:copy.deepcopy(metadata))
    engine.get_pb8_optimize_metadata=engine.native.metadata
    runtime={**paths,'ready':True,'detected':True,'commit':'a'*40,'config_schema':'v9.0.0','version':'8.2.0.dev0',
             'source_clean':True,'source_error':''}
    monkeypatch.setattr(engine.native,'runtime',lambda **_kwargs:copy.deepcopy(runtime))
    engine.pb8_runtime_status=engine.native.runtime
    def validate(document,*args,**kwargs):
        """Require the explicit native Optimize target and preserve sparse authored values."""
        assert kwargs['validation_target']=='optimize'
        value=copy.deepcopy(document)
        assert value['config_version']=='v9.0.0'
        gui=value.pop('pbgui',None)
        return {'config':value,'pbgui':gui,'source':runtime}
    monkeypatch.setattr(adapter,'validate_pb9_document',validate)
    monkeypatch.setattr(storage,'validate_pb9_document',validate)
    monkeypatch.setattr(engine.subprocess,'Popen',lambda *args,**kwargs:pytest.fail('native execution during offline test'))
    monkeypatch.setattr(engine,'load_ini_section',lambda section:{})
    monkeypatch.setattr(engine,'save_ini_section',lambda *args:pytest.fail('unexpected settings write'))
    monkeypatch.setattr(engine, 'get_pbgui_data_path', lambda _session: {'path': str(tmp_path / 'candles')})
    from api import pb9_ohlcv_tools
    monkeypatch.setattr(pb9_ohlcv_tools, 'preflight', lambda *args: {})
    return engine,metadata,runtime


@pytest.mark.parametrize('statistic,expected', [('mean', 0.25), ('min', 0.1), ('max', 0.4),
                                             ('median', 0.25), ('std', 0.11180339887498948)])
def test_sparse_native_pareto_stats_show_selected_drawdown(native_optimizer, statistic, expected):
    """The actual cached list projects missing display reducers from all saved windows."""
    engine, _, _ = native_optimizer
    root = engine._results_root() / 'sparse-stats'
    directory = root / 'pareto'
    directory.mkdir(parents=True)
    metric = 'drawdown_max_fraction_strategy_equity'
    record = {'optimize': {'scoring': [{'metric': 'cagr_fraction_strategy_equity', 'goal': 'max'}]},
              'suite_metrics': {'scenario_labels': ['a', 'b', 'c', 'd'], 'metrics': {
                  metric: {'stats': {'max': 0.4}, 'scenarios': dict(zip(['a', 'b', 'c', 'd'], [0.1, 0.3, 0.2, 0.4]))},
                  'cagr_fraction_strategy_equity': {'stats': {'mean': 99}, 'scenarios': dict.fromkeys(['a', 'b', 'c', 'd'], 1)},
                  'cagr_fraction_strategy_equity_ew': {'stats': {'min': 2}, 'scenarios': dict(zip(['a', 'b', 'c', 'd'], [8, 2, 4, 6]))}}}}
    path = directory / 'candidate.json'
    path.write_text(json.dumps(record))
    before = path.read_bytes()
    engine.list_paretos(str(root), 'Aggregated', 'mean', None)
    for _ in range(2):
        rows = engine.list_paretos(str(root), 'Aggregated', statistic, None,
                                  metric + ',drawdown_max,cagr_fraction_strategy_equity_ew')
        summary = rows['paretos'][0]['summary']
        assert summary[metric] == pytest.approx(expected)
        assert summary['drawdown_max'] == pytest.approx(expected)
    assert engine.list_paretos(str(root), 'a', 'mean', None, metric)['paretos'][0]['summary'][metric] == 0.1
    assert engine._pareto_summary(record, 'mean')['cagr_fraction_strategy_equity'] == 99
    assert path.read_bytes() == before
    assert 'mean' not in record['suite_metrics']['metrics'][metric]['stats']


@pytest.mark.parametrize('invalid', [None, False, '0.3', float('inf'), 10 ** 400, 'missing'])
def test_native_display_reducers_require_complete_finite_scenarios(native_optimizer, invalid):
    """Incomplete or invalid windows cannot fabricate a valid aggregate or zero."""
    engine, _, _ = native_optimizer
    metric = {'stats': {'max': 0.4}, 'scenarios': {'a': 0.2, 'b': invalid}}
    if invalid == 'missing':
        metric['scenarios'].pop('b')
    data = {'suite_metrics': {'scenario_labels': ['a', 'b'], 'metrics': {'risk': metric}}}
    enriched, _ = engine._suite_metric_payload(data)
    assert engine._metric_value(enriched['risk'], 'mean') is None
    assert engine._metric_value(enriched['risk'], 'max') == 0.4


def test_explicit_null_and_legacy_missing_statistics_remain_unavailable(native_optimizer):
    """A native explicit null stays unknown, and PB8 data is not reinterpreted."""
    engine, _, _ = native_optimizer
    data = {'suite_metrics': {'scenario_labels': ['a'], 'metrics': {
        'risk': {'stats': {'mean': None}, 'scenarios': {'a': 0.2}},
        'zero': {'stats': {'max': 0.0}, 'scenarios': {'a': 0.0}}}}}
    native, _ = engine._suite_metric_payload(data)
    assert engine._metric_value(native['risk'], 'mean') is None
    assert engine._metric_value(native['zero'], 'mean') == 0.0
    legacy = OptimizeEngine()
    original, _ = legacy._suite_metric_payload(data)
    assert legacy._metric_value(original['zero'], 'mean') is None


@pytest.mark.parametrize('fail', [False, True])
def test_owned_optimizer_operation_releases_validation_scope(native_optimizer, monkeypatch, fail):
    """The real request owner enables reuse and always drops it on success/error."""
    from backend.pb9.pb9_config import _VALIDATION_SCOPE
    from backend.pb9.pb9_optimize_adapter import REQUEST_CANCEL
    engine, _, _ = native_optimizer
    cancel = PB9CancelSignal()
    def save(name, body, session=None):
        """Observe the scope directly without persistence or native processes."""
        assert _VALIDATION_SCOPE.get() == {}
        assert REQUEST_CANCEL.get() is cancel
        _VALIDATION_SCOPE.get()['temporary'] = 'fixture'
        if fail:
            raise ValueError('fixture failure')
        return {'ok': True}
    monkeypatch.setattr(engine, 'save_config', save)
    payload = json.dumps({'args': {'name': 'fixture'}, 'body': {}}).encode()
    if fail:
        with pytest.raises(ValueError, match='fixture failure'):
            optimize_v9._operation('opt9_save_config', cancel, payload)
    else:
        assert optimize_v9._operation('opt9_save_config', cancel, payload) == {'ok': True}
    assert _VALIDATION_SCOPE.get() is None
    assert REQUEST_CANCEL.get() is None


def test_native_and_legacy_engines_share_implementation_without_runtime_state(native_optimizer):
    """Sharing code never shares mutable caches, workers, paths or native hooks."""
    native,_,_=native_optimizer
    legacy=OptimizeEngine();legacy.PBGDIR=native.PBGDIR
    assert native._configs_dir()!=legacy._configs_dir()
    assert native._queue_dir()!=legacy._queue_dir()
    assert native._dash_sessions is not legacy._dash_sessions
    assert native._backtest_count_scans is not legacy._backtest_count_scans
    assert native._worker is not legacy._worker
    assert native._worker.engine is native and legacy._worker.engine is legacy
    assert native._QUEUE_SETTINGS_SECTION=='optimize_v9'
    assert legacy._QUEUE_SETTINGS_SECTION=='optimize_v7'
    assert native.profile.text('/ws/opt8')=='/ws/opt9'


def test_native_config_list_is_subsecond_without_runtime_or_result_work(native_optimizer, monkeypatch):
    """List cold config summaries without native helpers, scans or a configured bot."""
    engine, metadata, _ = native_optimizer
    for index in range(20):
        engine.save_config(f'fixture-{index:02}', {'config': copy.deepcopy(metadata['template'])}, session=None)
    engine._config_summary_cache.clear()
    def forbidden(*args, **kwargs):
        """Fail if lightweight browsing starts unrelated expensive work."""
        pytest.fail('config list attempted native runtime/result work')
    for method in ('metadata', 'runtime', 'load', 'prepare', 'effective'):
        monkeypatch.setattr(engine.native, method, forbidden)
    monkeypatch.setattr(engine, '_list_results', forbidden)
    monkeypatch.setattr(engine, '_backtests_root', forbidden)
    started = perf_counter()
    rows = engine.list_configs(None, include_result_summary=False, include_backtest_counts=False)['configs']
    assert perf_counter() - started < 1.0
    assert len(rows) == 20
    assert all(row['backtest_count_status'] == 'pending' for row in rows)


@pytest.mark.parametrize('version', ['v8', 'v9'])
def test_shared_config_list_never_reads_private_transaction_directories(tmp_path, monkeypatch, version):
    """Concurrent atomic-save stages/backups are not user configs or validation errors."""
    from backend.optimize.optimize_profile import OptimizeProfile
    engine = OptimizeEngine(OptimizeProfile(version)) if version == 'v8' else optimize_v9.NativeOptimizeEngine()
    engine.PBGDIR = tmp_path
    root = engine._configs_dir()
    root.mkdir(parents=True)
    source = {'backtest': {'exchanges': ['bybit']}, 'bot': {}, 'live': {}}
    public = root / 'PB8_named_config'
    public.mkdir()
    (public / engine._CONFIG_FILENAME).write_text(json.dumps(source))
    hidden = []
    for suffix in ('stage', 'backup'):
        directory = root / (f'.PB8_named_config.{suffix}-' + 'a' * 32)
        directory.mkdir()
        (directory / engine._CONFIG_FILENAME).write_text('not a published document')
        hidden.append(directory)
    logs = []
    monkeypatch.setattr(engine, '_log', lambda *args, **kwargs: logs.append(args))
    original = engine._validate_name
    def validate(name):
        """The public validator must never even receive an internal transaction name."""
        assert not name.startswith('.')
        return original(name)
    monkeypatch.setattr(engine, '_validate_name', validate)
    result = engine.list_configs(None, include_result_summary=False, include_backtest_counts=False)
    assert [row['name'] for row in result['configs']] == ['PB8_named_config']
    assert logs == []
    assert all(directory.is_dir() for directory in hidden)


@pytest.mark.parametrize('version', ['v8', 'v9'])
def test_shared_optimizer_errors_name_the_owning_generation(tmp_path, monkeypatch, version):
    """Shared diagnostics identify PB9 while preserving names containing PB8."""
    from backend.optimize.optimize_profile import OptimizeProfile
    from backend.pb8.pb8_config import PB8ConfigurationError
    engine = OptimizeEngine(OptimizeProfile(version)) if version == 'v8' else optimize_v9.NativeOptimizeEngine()
    engine.PBGDIR = tmp_path
    messages = []
    monkeypatch.setattr(engine, '_log', lambda service, message, **kwargs: messages.append(message))
    error = engine._configuration_error(f'Queueing {engine.label} optimize config PB8_keep_name', PB8ConfigurationError('native failure'))
    assert error.status_code == 422
    assert messages == [f'Queueing {engine.label} optimize config PB8_keep_name failed: native failure']
    engine._configuration_error('Saving optimize config PB8_keep_name', PB8ConfigurationError('native failure'))
    assert messages[-1] == 'Saving optimize config PB8_keep_name failed: native failure'
    def unavailable(**kwargs):
        """Exercise the real shared metadata route's generation-labelled failure path."""
        raise engine.PB8ConfigurationError('native_failure')
    monkeypatch.setattr(engine, 'get_pb8_optimize_metadata', unavailable)
    with pytest.raises(HTTPException):
        engine._load_optimizer_metadata()
    assert messages[-1] == f'Loading {engine.label} optimize metadata failed: {engine.PB8ConfigurationError("native_failure")}'


def test_native_cli_options_survive_snapshot_and_result_resume(native_optimizer):
    """Freeze scenario selection in the queue and restore it from the result sidecar."""
    from backend.pb9.pb9_optimize_options import OPTIONS_FILENAME
    engine, metadata, _ = native_optimizer
    metadata['native_cli_options'] = ['scenarios', 'filter_starting_configs', 'compress_starting_configs', 'preparation_manifest']
    source = copy.deepcopy(metadata['template'])
    source['backtest'].update(suite_enabled=True, scenarios=[{'label': 'train'}, {'label': 'holdout'}])
    source['pbgui'] = {'optimize_runtime': {'scenarios': ['train']}}
    engine.save_config('native-cli', {'config': source}, session=None)
    filename = engine.add_to_queue({'name': 'native-cli'}, session=None)['filename']
    record = engine._read_json(engine._queue_file(filename))
    assert record['launch_options']['scenarios'] == ['train']
    stored = engine._read_json(engine._snapshot_file(filename))
    assert stored['pbgui']['optimize_runtime']['scenarios'] == ['train']
    result = engine.PBGDIR/'result'; result.mkdir()
    (result/OPTIONS_FILENAME).write_text(json.dumps(record['launch_options']))
    assert engine._result_launch_options(result, stored)['scenarios'] == ['train']
    assert engine._result_launch_options(result, stored)['mode'] == 'checkpoint_resume'
    (result/OPTIONS_FILENAME).write_text('[]')
    with pytest.raises(HTTPException, match='Invalid native result launch options'):
        engine._result_launch_options(result, stored)
    stored['backtest']['scenarios'] = []
    with pytest.raises(HTTPException):
        engine._validate_options_for_config(record['launch_options'], stored)


def test_native_cli_unknown_capability_is_rejected_before_queue(native_optimizer):
    """Old native parsers cannot silently ignore newly selected launch controls."""
    engine, metadata, _ = native_optimizer
    metadata['native_cli_options'] = []
    source = copy.deepcopy(metadata['template'])
    source['backtest']['scenarios'] = [{'label': 'train'}]
    source['pbgui'] = {'optimize_runtime': {'scenarios': ['train']}}
    with pytest.raises(HTTPException, match='does not advertise'):
        engine.save_config('unsupported-cli', {'config': source}, session=None)


def test_native_manifest_import_is_small_in_config_and_frozen_in_queue(native_optimizer):
    """The authenticated import route stores content; queue options capture verified bytes."""
    engine, metadata, _ = native_optimizer
    metadata['native_cli_options'] = ['preparation_manifest']
    text = json.dumps({'schema_version':1, 'kind':'prepared-inputs', 'consumer':'optimize',
        'suite':{}, 'datasets':[{'manifest_present':True, 'manifest_sha256':'a'*64}], 'cases':[{}]})
    reference = optimize_v9.import_preparation_manifest({'name':'prepared.json', 'text':text}, None)['manifest']
    source = copy.deepcopy(metadata['template'])
    source['pbgui'] = {'optimize_runtime':{'preparation_manifest':reference}}
    engine.save_config('manifest', {'config':source}, session=None)
    filename = engine.add_to_queue({'name':'manifest'}, session=None)['filename']
    snapshot = engine._read_json(engine._snapshot_file(filename))
    assert snapshot['pbgui']['optimize_runtime']['preparation_manifest'] == reference
    frozen = engine._read_json(engine._queue_file(filename))['launch_options']['preparation_manifest']
    assert frozen['text'] == text
    (engine._manifest_root()/(reference['artifact'] + '.json')).unlink()
    assert engine._validate_launch_options({'preparation_manifest':frozen})['preparation_manifest']['text'] == text
    with pytest.raises(HTTPException, match='missing or invalid'):
        engine._runtime_options_from_config(snapshot)


def test_native_save_and_queue_use_shared_gateway_and_exact_provenance(native_optimizer):
    """Native source stays sparse and its immutable queue snapshot binds the selected runtime."""
    engine,metadata,runtime=native_optimizer
    source=copy.deepcopy(metadata['template'])
    source['bot']['short']={'enabled':False}
    source['pbgui']={'execution':'local','note':'native preference'}
    engine.save_config('native',{'config':source},session=None)
    saved=engine.native.load(engine._config_file('native'))
    assert saved['bot']['short']=={'enabled':False}
    result=engine.add_to_queue({'name':'native','operation_id':'owned-request'},session=None)
    filename=result['filename'];record=engine._read_json(engine._queue_file(filename))
    assert record['runtime']=='pb9' and record['commit']==runtime['commit']
    assert record['schema']=='v9.0.0'
    assert record['snapshot_sha256']==hashlib.sha256(engine._snapshot_file(filename).read_bytes()).hexdigest()
    assert engine._read_json(engine._snapshot_file(filename))['bot']['short']=={'enabled':False}
    assert 'pbgui' not in engine._execution_config(saved)
    assert source['pbgui']['note']=='native preference'


@pytest.mark.parametrize('existing,changed_after_review', [(False, False), (True, False), (False, True), (True, True)])
def test_reviewed_native_ai_save_uses_real_bundle_gateway(native_optimizer, tmp_path, monkeypatch, existing, changed_after_review):
    """Real AI approval creates/updates through native storage and rejects concurrent changes."""
    from backend.ai.ai_capabilities import AICapabilityService, AICapabilityError
    engine, metadata, _ = native_optimizer
    caps = AICapabilityService(tmp_path / 'ai-capabilities')
    monkeypatch.setattr(caps, '_optimizer_api', lambda version: engine if version == 'v9' else pytest.fail('legacy gateway'))
    monkeypatch.setattr(caps, '_runtime_fingerprint', lambda version: {'installed': True, 'state_digest': 'fixture'})
    owner, cid, name = 'a' * 32, 'b' * 32, 'reviewed-native'
    source = copy.deepcopy(metadata['template'])
    source['pbgui'] = {'note': 'retained native note'}
    if existing:
        engine.save_config(name, {'config': source}, session=None)
    parameters = {'template': 'custom_windows', 'start_date': '2024-01-01', 'end_date': '2024-01-06',
        'training_windows': 1, 'exchanges': ['bybit'], 'windows': [
        {'id': 'train', 'label': 'train', 'role': 'training', 'start_date': '2024-01-01', 'end_date': '2024-01-04'},
        {'id': 'holdout', 'label': 'holdout', 'role': 'holdout', 'start_date': '2024-01-05', 'end_date': '2024-01-06'},
    ]}

    async def run():
        receipt = await caps.dispatch(owner, cid, 'propose_pb9_optimizer_config', {
            'name': name, 'config': caps._sanitize_config(source), 'scenario_template': parameters})
        proposal = caps.proposals[receipt['proposal_id']]
        review = await caps.reviewed_changes.review(owner, proposal.id, cid, proposal.payload_digest)
        if changed_after_review:
            concurrent = copy.deepcopy(source)
            concurrent['pbgui']['note'] = 'concurrent writer must survive'
            engine.save_config(name, {'config': concurrent}, session=None)
            before = engine._config_file(name).read_bytes()
            with pytest.raises(AICapabilityError, match='changed'):
                await caps.approve(owner, proposal.id, proposal.payload_digest, cid, review_token=review['review_token'])
            assert engine._config_file(name).read_bytes() == before
        else:
            result = await caps.approve(owner, proposal.id, proposal.payload_digest, cid, review_token=review['review_token'])
            assert result['status'] == 'executed'
            saved = engine.native.load(engine._config_file(name))
            assert saved == proposal.config['config']
            assert saved['pbgui']['scenario_template']['holdout_scenarios'][0]['label'] == 'holdout'
            if existing:
                assert saved['pbgui']['note'] == 'retained native note'
        assert not list(engine._configs_dir().glob('.*.stage-*'))
        assert not engine._queue_dir().exists()
    asyncio.run(run())


@pytest.mark.parametrize('changed',['snapshot','commit','schema','runtime','source_sha256'])
def test_native_launch_identity_rejects_changed_or_legacy_input(native_optimizer,changed):
    """No native launch can accept a mismatched generation, schema, source or snapshot."""
    engine,metadata,runtime=native_optimizer
    engine.save_config('native',{'config':metadata['template']},session=None)
    filename=engine.add_to_queue({'name':'native'},session=None)['filename']
    record=engine._read_json(engine._queue_file(filename));snapshot=engine._snapshot_file(filename)
    if changed=='snapshot':snapshot.write_bytes(snapshot.read_bytes()+b' ')
    else:record[changed]='changed'
    with pytest.raises(HTTPException) as exc:
        engine._verify_queue_identity(record,runtime,snapshot)
    assert exc.value.status_code==409


def test_native_owned_dispatch_propagates_cancel_and_validates_arguments(native_optimizer,monkeypatch):
    """The shared PB9 worker selects an allowlisted engine operation with a request stop owner."""
    engine,_,_=native_optimizer;cancel=PB9CancelSignal()
    def metadata(session=None):
        """Observe the actual operation context rather than a module-global override."""
        assert engine.native.stop_flag() is cancel
        return {'native':True}
    monkeypatch.setattr(engine,'get_metadata',metadata)
    assert optimize_v9._operation('opt9_get_metadata',cancel,json.dumps({'args':{},'body':None}).encode())=={'native':True}
    assert engine.native.stop_flag() is engine.native.cancel
    with pytest.raises(HTTPException):
        optimize_v9._operation('opt9_get_metadata',cancel,json.dumps({'args':{'unsafe':True},'body':None}).encode())


def test_native_process_environment_excludes_credentials_and_python_injection(native_optimizer,monkeypatch):
    """Both direct and systemd launches use the existing native safe environment policy."""
    engine,_,_=native_optimizer
    monkeypatch.setenv('PYTHONPATH','/untrusted')
    monkeypatch.setenv('EXCHANGE_API_SECRET','fixture-only-secret')
    environment=engine._optimizer_environment('/private/env/bin/python')
    assert 'PYTHONPATH' not in environment and 'EXCHANGE_API_SECRET' not in environment
    command=engine._optimizer_command(['python','-I','native.py'],environment)
    assert command[:2]==['/usr/bin/env','-i']
    assert not any('fixture-only-secret' in value for value in command)
    assert engine._runner_python_flags()==['-I','-B']


def test_unknown_optimizer_generation_never_defaults_to_legacy():
    """An unsupported profile fails before constructing any queue or worker state."""
    with pytest.raises(ValueError):OptimizeProfile('v10')


def test_native_settings_use_exchange_capabilities_not_template_selection(native_optimizer):
    """Unselected supported venues remain available without altering the template defaults."""
    engine,metadata,_=native_optimizer
    choices=engine.get_settings(session=None)['exchange_options']
    assert choices==metadata['exchange_options']['optimize']
    assert 'hyperliquid' in choices and 'okx' in choices
    assert metadata['template']['backtest']['exchanges']==['binance','bybit']


@pytest.mark.parametrize('preference', [None, 'True', 'False'])
def test_new_native_draft_shows_selected_candle_source(native_optimizer, monkeypatch, preference):
    """PBGui data is the visible default; an explicit native-source choice survives."""
    engine, metadata, _ = native_optimizer
    original = copy.deepcopy(metadata)
    monkeypatch.setattr(engine, 'load_ini_section', lambda section: (
        {} if preference is None else {'use_pbgui_market_data': preference}))
    monkeypatch.setattr(engine, 'get_pbgui_data_path', lambda session: {'path': str(engine.PBGDIR/'candles')})
    result = engine.new_config(session=None)
    expected = (metadata['template']['backtest'].get('ohlcv_source_dir') if preference == 'False'
                else str(engine.PBGDIR/'candles'))
    assert result['config']['backtest'].get('ohlcv_source_dir') == expected
    assert result['config']['optimize']['population_size'] is None
    assert metadata == original


@pytest.mark.parametrize('namespace,status',[('backtests/pbgui/..',400),('backtests/pbgui/a/../../other',422),
    ('/backtests/pbgui/native',422),('backtests/pbgui/a\\b',400),('backtests/pbgui/unsafe\x00',400)])
def test_native_execution_namespace_rejects_unsafe_names(native_optimizer,namespace,status):
    """Launch artifacts cannot redirect the shared result namespace through a saved path."""
    engine,metadata,_=native_optimizer
    config=copy.deepcopy(metadata['template']);config['backtest']['base_dir']=namespace
    with pytest.raises(HTTPException) as exc:engine._execution_config(config)
    assert exc.value.status_code==status


def test_sparse_native_execution_uses_installed_defaults_without_saving_them(native_optimizer):
    """Backend/write-all requirements follow native defaults even in sparse authored configs."""
    engine,metadata,_=native_optimizer
    config={'optimize':{}}
    for key in ('backend','write_all_results'):
        assert engine._effective_optimize_value(config,key)==metadata['optimize_defaults'][key]
    assert config=={'optimize':{}}
    assert engine._effective_optimize_value({'optimize':{'write_all_results':False}},'write_all_results') is False


def test_resume_and_convergence_use_the_native_effective_policy(native_optimizer,monkeypatch):
    """Inline coin overrides participate in both identities; no PB8 projection is consulted."""
    engine,metadata,_=native_optimizer
    def effective(config):
        """Represent the separately tested native helper boundary without running its interpreter."""
        return {'bot':copy.deepcopy(config['bot']),'coin_overrides':copy.deepcopy(config.get('coin_overrides',{}))}
    monkeypatch.setattr(engine.native,'effective',effective)
    config=copy.deepcopy(metadata['template']);config['coin_overrides']={'BTC':{'bot':{'long':{'enabled':False}}}}
    first=engine._convergence_identity(config)
    assert engine._resume_compatibility_fields(config)['coin_overrides']==config['coin_overrides']
    config['coin_overrides']['BTC']['bot']['long']['enabled']=True
    assert engine._convergence_identity(config)!=first


def test_pareto_handoff_uses_native_result_extraction_and_preserves_original(native_optimizer, monkeypatch):
    """A managed result is converted before config consumers see runtime dataset membership."""
    from backend.pb9 import pb9_optimize_adapter as adapter
    engine, metadata, runtime = native_optimizer
    record = copy.deepcopy(metadata['template'])
    record['backtest']['coins'] = {'bybit': ['HYPE']}
    record['metrics'] = {'objectives': {'fixture': 0.2}}
    record['pbgui'] = {'note': 'retained'}
    path = engine._results_root() / 'fixture-result' / 'pareto' / 'candidate.json'
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(record))
    before = path.read_bytes()
    calls = []

    def extract(document, *args, **kwargs):
        """Represent the separately exercised isolated native result reader."""
        calls.append((copy.deepcopy(document), kwargs))
        assert kwargs['validation_target'] == 'result'
        config = copy.deepcopy(document)
        gui = config.pop('pbgui')
        config.pop('metrics')
        config['backtest'].pop('coins')
        return {'config': config, 'pbgui': gui, 'source': runtime}

    monkeypatch.setattr(adapter, 'validate_pb9_document', extract)
    response = engine.get_pareto_file(str(path), session=None)
    assert len(calls) == 1 and calls[0][0] == record
    assert response['config']['config_version'] == 'v9.0.0'
    assert response['config']['bot'] == record['bot']
    assert response['config']['backtest'] == metadata['template']['backtest']
    assert response['config']['pbgui'] == record['pbgui']
    assert response['override_configs'] == {}
    assert path.read_bytes() == before


@pytest.mark.parametrize('entry', ['pareto', 'result_config'])
@pytest.mark.parametrize('mismatch', [False, True])
def test_wrapped_native_result_restores_exact_holdout_before_handoff(native_optimizer, monkeypatch, entry, mismatch):
    """PB9 envelopes are decoded before plan checks; unrelated plans still fail closed."""
    from backend.optimize.scenario_windows import VALIDATION_PLAN_FILENAME, preview_windows
    engine, metadata, _ = native_optimizer
    plan = preview_windows({'start_date': '2025-01-01', 'end_date': '2025-09-30', 'windows': [
        {'id': 'one', 'label': 'train_01', 'role': 'training', 'start_date': '2025-01-01', 'end_date': '2025-03-31'},
        {'id': 'two', 'label': 'train_02', 'role': 'training', 'start_date': '2025-04-01', 'end_date': '2025-06-30'},
        {'id': 'three', 'label': 'holdout_01', 'role': 'holdout', 'start_date': '2025-07-01', 'end_date': '2025-09-30'},
    ]})
    config = copy.deepcopy(metadata['template'])
    config['backtest'].update(suite_enabled=True, start_date='2025-01-01', end_date='2025-09-30',
                              scenarios=copy.deepcopy(plan['training_scenarios']))
    config['optimize']['write_all_results'] = True
    config['backtest']['ohlcv_source_dir'] = '/work/pbgui/jobs/' + 'a' * 32 + '/input/ohlcv'
    local_source = str(engine.PBGDIR / 'data' / 'ohlcv')
    monkeypatch.setattr(engine, 'get_pbgui_data_path', lambda _session: {'path': local_source})
    if mismatch:
        config['backtest']['scenarios'][0]['end_date'] = '2025-03-30'
    for scenario in config['backtest']['scenarios']:
        for field in ('start_date', 'end_date'):
            scenario[field] += 'T00:00:00'
    record = {'result_version': 1, 'config': config, 'suite_metrics': {'fixture': 'retained'}}
    root = engine._results_root() / 'wrapped-suite'
    path = root / 'pareto' / 'candidate.json'
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(record))
    sidecar = root / VALIDATION_PLAN_FILENAME
    sidecar.write_text(json.dumps(plan['provenance']))
    before = path.read_bytes(), sidecar.read_bytes()
    decoded = []
    def native_decode(document):
        """Replace only the separately tested native interpreter boundary."""
        assert document == (record if entry == 'pareto' else config)
        decoded.append(True)
        return copy.deepcopy(document.get('config', document))
    monkeypatch.setattr(engine.native, 'result_config', native_decode)
    read = (lambda: engine.get_pareto_file(str(path), session=None)) if entry == 'pareto' else (
            lambda: engine.get_result_config(str(root), session=None))
    if mismatch:
        with pytest.raises(HTTPException) as error:
            read()
        assert error.value.status_code == 422 and 'Training/Holdout' in error.value.detail
    else:
        result = read()
        assert result['config']['pbgui']['scenario_template'] == plan['provenance']
        assert result['config']['backtest']['scenarios'] == plan['training_scenarios']
        assert result['config']['bot'] == config['bot']
        assert result['config']['backtest']['ohlcv_source_dir'] == local_source
        if entry == 'pareto':
            assert result['validation_holdouts'] == plan['holdout_scenarios']
    assert decoded == [True]
    assert (path.read_bytes(), sidecar.read_bytes()) == before
    assert not engine._queue_dir().exists()


@pytest.mark.parametrize('runtime', ['pb8', 'pb9'])
@pytest.mark.parametrize('source,exported', [
    ('/work/pbgui/jobs/' + 'a' * 32 + '/input/ohlcv', True),
    ('/work/pbgui/jobs/' + 'b' * 32 + '/input/ohlcv/', True),
    ('/work/pbgui/input/ohlcv', True),
    ('/custom/ohlcv', False), (None, False), ('', False),
    ('/work/pbgui/jobs/not-a-job/input/ohlcv', False),
    ('/work/pbgui/input/ohlcv-custom', False),
])
def test_result_handoff_restores_only_exported_candle_paths(native_optimizer, monkeypatch, runtime, source, exported):
    """Shared PB8/PB9 handoffs restore worker paths while retaining authored sources."""
    native, metadata, _ = native_optimizer
    engine = native if runtime == 'pb9' else OptimizeEngine()
    engine.PBGDIR = native.PBGDIR
    config = copy.deepcopy(metadata['template'])
    config['backtest']['ohlcv_source_dir'] = source
    record = {'result_version': 1, 'config': config} if runtime == 'pb9' else config
    before = copy.deepcopy(record)
    local = str(native.PBGDIR / 'data' / 'ohlcv')
    monkeypatch.setattr(engine, 'get_pbgui_data_path', lambda _session: {'path': local})
    if runtime == 'pb9':
        monkeypatch.setattr(engine.native, 'result_config', lambda value: copy.deepcopy(value['config']))
    decoded = engine._result_record_config(record)
    assert decoded['backtest']['ohlcv_source_dir'] == (local if exported else source)
    assert decoded['bot'] == config['bot']
    assert record == before


def test_native_results_list_retains_retired_and_wrapped_records_without_validation(native_optimizer, monkeypatch):
    """One incompatible historical config cannot hide every optimize result."""
    engine, metadata, _ = native_optimizer
    for name, wrapped in [('retired', False), ('current', True)]:
        config = copy.deepcopy(metadata['template'])
        config['optimize']['write_all_results'] = True
        if not wrapped:
            config['bot'] = {'long': {'hsl': {'enabled': False}}, 'short': {}}
        record = {'result_version': 1, 'config': config, 'metrics': {}} if wrapped else config
        path = engine._results_root() / name / 'pareto' / 'candidate.json'
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(record))
    def no_native(*args, **kwargs):
        """Listing is an artifact read, never a current-source compatibility check."""
        pytest.fail('result listing invoked the native runtime')
    monkeypatch.setattr(engine.native, 'result_config', no_native)
    monkeypatch.setattr(engine.native, 'metadata', no_native)
    monkeypatch.setattr(engine.native, 'runtime', no_native)
    rows = engine.list_results(session=None)['results']
    assert len(rows) == 2
    assert all(row['pareto_count'] == 1 for row in rows)
    assert not engine._queue_dir().exists()


@pytest.mark.parametrize('version,wrapped,artifact', [
    ('v9', True, 'pareto'), ('v9', True, 'all_results'),
    ('v9', False, 'pareto'), ('v8', False, 'pareto'),
])
def test_result_listing_uses_config_name_for_queue_results_filter(native_optimizer, monkeypatch, version, wrapped, artifact):
    """Queue names match native envelopes and legacy records without helper execution."""
    native, metadata, _ = native_optimizer
    engine = native if version == 'v9' else OptimizeEngine(OptimizeProfile('v8'))
    engine.PBGDIR = native.PBGDIR
    root = native.PBGDIR / 'results'
    monkeypatch.setattr(engine, '_results_root', lambda: root)
    config = copy.deepcopy(metadata['template'])
    config['backtest']['base_dir'] = '/installed/bot/backtests/pbgui/queue-config-name'
    record = {'result_version': 1, 'config': config, 'metrics': {}} if wrapped else config
    directory = root / '2026-11-30T12_30_57Z_HYPE_combined_run-fixture'
    directory.mkdir(parents=True)
    if artifact == 'pareto':
        path = directory / 'pareto' / 'candidate.json'
        path.parent.mkdir()
        path.write_text(json.dumps(record))
    else:
        path = directory / 'all_results.bin'
        path.write_bytes(engine.msgpack.packb(record, use_bin_type=True))
    before = path.read_bytes()
    monkeypatch.setattr(engine, '_checkpoint_resume_readiness', lambda *args, **kwargs:
        {'ready': False, 'config': config, 'reasons': ['No checkpoint']})
    rows = engine.list_results(session=None)['results']
    assert len(rows) == 1
    assert rows[0]['name'] == 'queue-config-name'
    assert rows[0]['result'] == directory.name
    assert rows[0]['pareto_count'] == int(artifact == 'pareto')
    assert path.read_bytes() == before


def test_native_queue_workload_shares_counting_without_loading_pb8(native_optimizer, monkeypatch):
    """Native training plans count once and cache independently of legacy source loaders."""
    from backend.pb8 import pb8_config
    from backend.pb9 import pb9_optimize_adapter as adapter
    engine, metadata, runtime = native_optimizer
    root = engine._queue_dir()
    root.mkdir(parents=True, exist_ok=True)
    path = root / 'workload.json'
    path.write_text('{}')
    source = copy.deepcopy(metadata['template'])
    source['pbgui'] = {'note': 'GUI only'}
    loaded, planned = [], []
    monkeypatch.setattr(pb8_config, 'load_pb8_config', lambda *_: pytest.fail('PB9 called PB8 helper'))
    monkeypatch.setattr(engine.native, 'load', lambda path: loaded.append(path) or copy.deepcopy(source))

    def plan(config, *args, **kwargs):
        """Supply native-resolved per-scenario universes and exchange choices."""
        planned.append(config)
        assert 'pbgui' not in config and config['config_version'] == 'v9.0.0'
        assert args[0] == runtime['pb9dir']
        def window(start, end, exchanges, coins):
            """Match the existing native export's data-plan representation."""
            return {'backtest': {'start_date': start, 'end_date': end,
                    'exchanges': exchanges, 'suite_enabled': True},
                    'live': {'approved_coins': {'long': coins, 'short': coins}}}
        return {'data_plans': [
            window('2026-01-01', '2026-12-31', ['bybit', 'hyperliquid'], ['HYPE']),
            window('2026-01-01', '2026-01-01', ['bybit', 'hyperliquid'], ['HYPE']),
            window('2026-01-03', '2026-01-04', ['bybit'], ['BTC', 'ETH'])]}

    monkeypatch.setattr(adapter, 'get_pb9_optimize_cloud_plan', plan)
    assert engine.estimate_snapshot.__self__ is engine.native
    assert engine.estimate_snapshot(path, root) == 8640
    assert engine.estimate_snapshot(path, root) == 8640
    assert len(loaded) == len(planned) == 1
    runtime['commit'] = 'b' * 40
    assert engine.estimate_snapshot(path, root) == 8640
    assert len(loaded) == len(planned) == 2
    assert engine.estimate_snapshot(path, root / 'other') is None
    assert len(loaded) == 2


def test_dynamic_native_workload_is_unknown_without_requesting_a_concrete_plan(native_optimizer, monkeypatch):
    """Unresolved all-coins policy stays unknown instead of causing repeated helper failures."""
    from backend.pb9 import pb9_optimize_adapter as adapter
    engine, metadata, _runtime = native_optimizer
    source = copy.deepcopy(metadata['template'])
    source['bot']['global']['universe']['approved_coins'] = 'all'
    root = engine._queue_dir()
    root.mkdir(parents=True, exist_ok=True)
    path = root / 'dynamic.json'
    path.write_text('{}')
    monkeypatch.setattr(engine.native, 'load', lambda _: copy.deepcopy(source))
    monkeypatch.setattr(adapter, 'get_pb9_optimize_cloud_plan', lambda *_args, **_kwargs: pytest.fail('dynamic plan requested'))
    assert engine.estimate_snapshot(path, root) is None


@pytest.mark.parametrize('rejected,stopping', [(False, False), (True, False), (False, True)])
def test_native_combined_cloud_save_queues_frozen_source_without_reloading(native_optimizer, monkeypatch, tmp_path, rejected, stopping):
    """Reuse the saved native snapshot and the owned export executor, never local execution."""
    from concurrent.futures import Future
    from types import SimpleNamespace
    from api import vast
    from backend.vast.vast_jobs import JobStore, digest
    engine, metadata, _ = native_optimizer
    store = JobStore(tmp_path / 'vast')
    dispatched, validated = [], []

    def submit(*args):
        """Capture a background submission without running export or renting a GPU."""
        dispatched.append(args)
        future = Future()
        future.set_result(None)
        return future

    def validate(config, iterations, workers, *, use_adg):
        """Cloud admission receives the same authored TWE and job execution policy."""
        validated.append((copy.deepcopy(config), iterations, workers, use_adg))
        return [{'message':'Fixture worker mismatch','status':409}] if rejected else []

    monkeypatch.setattr(vast, 'JobStore', lambda: store)
    monkeypatch.setattr(vast, '_PREPARATION_EXECUTOR', SimpleNamespace(submit=submit))
    monkeypatch.setattr(vast, '_PREPARATION_TASKS', {})
    monkeypatch.setattr(vast, '_PREPARATION_STOPPING', stopping)
    monkeypatch.setattr('backend.vast.vast_pb9.validate', validate)
    original_load = engine.native.load

    def staging_load(path, **kwargs):
        """Keep bundle verification; reject a second read of the published named config."""
        assert '.stage-' in Path(path).parent.name, 'Do not reload the published config to queue it'
        return original_load(path, **kwargs)

    monkeypatch.setattr(engine.native, 'load', staging_load)
    source=copy.deepcopy(metadata['template'])
    source['optimize'].update(iters=20_000_000, backend='gpu', n_cpus=21)
    source['optimize'].setdefault('bounds', {}).setdefault('global', {}).setdefault('risk', {})['total_wallet_exposure_limit_ratio']=[.5,8,.01]
    source['pbgui']={'execution':'vast','optimize_runtime':{'mode':'fresh','convergence_config':{
        'convergence_enabled':True,'convergence_min_exact':32768,'convergence_patience':32768,'convergence_tolerance_pct':.2}}}
    body={'name':'native-cloud','config':source,'override_configs':{}}
    if rejected or stopping:
        with pytest.raises(HTTPException) as caught:
            engine.add_to_queue(body,session=None)
        assert caught.value.status_code == 409
        assert not dispatched
        assert not list(store.root.glob('jobs/*/state.json'))
        return
    result=engine.add_to_queue(body,session=None)
    assert result['execution']=='vast'
    job=store.read(result['filename'])
    assert job['runtime']=='pb9' and job['status']=='preparing'
    assert job['iterations']==20_000_000
    assert len(dispatched)==len(validated)==1
    _, submitted_store, identifier, name, config, checksum, iterations, workers, use_adg=dispatched[0]
    assert submitted_store is store and identifier==job['id'] and name=='native-cloud'
    assert checksum==digest(engine._config_file(name))
    assert iterations==20_000_000 and workers==21 and use_adg is False
    assert config['optimize']['bounds']['global']['risk']['total_wallet_exposure_limit_ratio']==[.5,8,.01]
    assert config['pbgui']==source['pbgui']
    source['optimize']['iters']=2048
    assert config['optimize']['iters']==20_000_000
    assert not list(engine._queue_dir().glob('*.json'))
