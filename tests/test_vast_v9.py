"""PB9 shares Vast controls without ever using PB8 jobs, images or provider calls."""
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import vast_v9 as native, vast as shared
from api.auth import require_auth
from backend.vast.vast_jobs import JobStore
from backend.vast.vast_provider import VastError
from backend.vast.vast_worker_profiles import config_runtime,worker_profile

ROOT=Path(__file__).resolve().parents[1]


@pytest.fixture
def client(monkeypatch,tmp_path):
    """Use an isolated job store and replace authenticated ownership only."""
    from backend.vast import vast_worker_profiles
    monkeypatch.setattr(vast_worker_profiles, 'PB9', replace(vast_worker_profiles.PB9, image=None))
    store=JobStore(tmp_path/'vast')
    monkeypatch.setattr(native,'JobStore',lambda:store)
    monkeypatch.setattr(shared,'JobStore',lambda:store)
    app=FastAPI();app.include_router(native.router,prefix='/api/vast-v9')
    app.dependency_overrides[require_auth]=lambda:SimpleNamespace(user='test')
    with TestClient(app) as client:
        yield client,store


def test_profile_pending_does_not_read_credentials_or_call_provider(client,monkeypatch):
    """All paid entry points reject before even consulting an API credential."""
    client,store=client
    monkeypatch.setattr(shared,'VastClient',lambda *_:pytest.fail('provider called'))
    monkeypatch.setattr(shared,'VastCredentialStore',lambda *_:pytest.fail('credential read'))
    response=client.get('/api/vast-v9/profile')
    assert response.json()['published'] is False
    response=client.post('/api/vast-v9/jobs/prepare',json={'config_name':'native'})
    assert response.status_code==503
    assert not store.root.exists()
    response=client.post('/api/vast-v9/queue/start',json={'accept_rental_and_cleanup':True})
    assert response.status_code==503
    assert not store.root.exists()


def test_native_job_controls_reject_legacy_job_ids(client):
    """Even an authenticated native page cannot act on a legacy rental by ID."""
    client,store=client
    row=store.create_preparation('legacy',512,4,False)
    response=client.post('/api/vast-v9/jobs/'+row['id']+'/stop')
    assert response.status_code==404
    assert store.read(row['id'])['status']=='preparing'


def test_shared_preparation_records_runtime_atomically(tmp_path):
    """PB9 ownership is part of initial durable job publication, with PB8 unchanged."""
    store=JobStore(tmp_path/'vast')
    native=store.create_preparation('native',512,4,False,runtime='pb9')
    legacy=store.create_preparation('legacy',512,4,False)
    assert store.read(native['id'])['runtime']=='pb9'
    assert 'runtime' not in store.read(legacy['id'])
    with pytest.raises(VastError):store.create_preparation('unknown',512,4,False,runtime='pb10')


@pytest.mark.parametrize('value', ['v10.0.0','v9',7,None])
def test_unknown_worker_profile_never_uses_pb8(value):
    """Only a missing legacy schema remains an intentional compatibility default."""
    if value is None:assert config_runtime({})=='pb8'
    else:
        with pytest.raises(VastError):config_runtime({'config_version':value})
    assert config_runtime({'config_version':'v9.0.0'})=='pb9'
    assert worker_profile('pb8').published
    with pytest.raises(VastError):replace(worker_profile('pb9'), image=None).require_published()


def test_native_published_profile_is_bound_to_reviewed_digest_and_source():
    """Native rentals use the exact verified native image, independently of PB8."""
    profile = worker_profile('pb9').require_published()
    assert profile.image == 'ghcr.io/msei99/pbgui-pb9-worker@sha256:d7a04bbd56f781fab4f2ab3b58f6baa1ef3cbfa85bcfd22e151c0baeb2516099'
    assert profile.revision == '6cbb0431aaf85965915a64a29658b7b9e4c400ae'
    assert profile.image != worker_profile('pb8').image
    from backend.vast.vast_calibration import calibration_worker_available
    assert calibration_worker_available(profile.image, protocol=6)
    from backend.vast.vast_image_layers import IMAGE_LAYERS
    assert len(IMAGE_LAYERS[profile.image]) == 117
    assert all(size > 0 for size in IMAGE_LAYERS[profile.image].values())


def test_previous_pb9_rental_identity_survives_worker_update():
    """An updated current worker cannot orphan already persisted PR-2305 rentals."""
    from backend.vast.vast_jobs import SUPPORTED_RENTAL_IMAGE_REVISIONS
    assert SUPPORTED_RENTAL_IMAGE_REVISIONS['ghcr.io/msei99/pbgui-pb9-worker@sha256:ced3a905d4f6ce68e0fab57c47ac65f48b26a0c9a67ef647e714ee99742b2db7'] == 'ce9c2e4e1d1cd9089f55fbd10f9badf78a50f782'
    previous = 'ghcr.io/msei99/pbgui-pb9-worker@sha256:9a8a4bbb6c5dfb8f927e1652dd52894da83f4bff03b74d0422814d0b3941d99b'
    assert SUPPORTED_RENTAL_IMAGE_REVISIONS[previous] == '1b5805ed52c9fdf8eab6d21ed938e2c73edda85b'
    assert SUPPORTED_RENTAL_IMAGE_REVISIONS['ghcr.io/msei99/pbgui-pb9-worker@sha256:edc3d288dd52a6bed79cc3bd0ef11a3da5b669643002a918f23943f396fb9e76'] == '4c278756e0c85450cee8e12f3a788ad3e3372168'
    assert SUPPORTED_RENTAL_IMAGE_REVISIONS['ghcr.io/msei99/pbgui-pb9-worker@sha256:e3459cbbf12b23bfc66854f5f1a03640cf301a2b25272a296bbc39cb0efc54ec'] == '9004fcd799586a217c65d6d71500b2672694687f'


def test_native_calibration_rejects_before_credentials_or_provider(tmp_path, monkeypatch):
    """Image publication must not authorize a legacy calibration on native GPU cohorts."""
    from fastapi import HTTPException
    from backend.vast.vast_calibration import calibration_worker_available, NATIVE_CALIBRATION_UNAVAILABLE
    monkeypatch.setattr('backend.vast.vast_calibration.NATIVE_CALIBRATION_IMAGES', frozenset())
    monkeypatch.setattr('backend.vast.vast_calibration.PIPELINE_CALIBRATION_IMAGES', frozenset())
    assert worker_profile('pb9').published
    assert not calibration_worker_available(worker_profile('pb9').image)
    assert not calibration_worker_available(worker_profile('pb9').image, protocol=4)
    assert not calibration_worker_available(None)
    monkeypatch.setattr(shared, 'CloudQueue', lambda: pytest.fail('Queue consulted'))
    monkeypatch.setattr(shared, 'VastCredentialStore', lambda *_: pytest.fail('Credentials read'))
    monkeypatch.setattr(shared, 'VastClient', lambda *_: pytest.fail('Provider called'))
    for endpoint in (shared._start_calibration, shared._start_configurable_calibration,
                     shared._start_calibration_watch):
        with pytest.raises(HTTPException) as error:
            endpoint(SimpleNamespace(accept_rental_and_cleanup=True), runtime='pb9')
        assert error.value.status_code == 409
        assert error.value.detail == NATIVE_CALIBRATION_UNAVAILABLE
    store = JobStore(tmp_path / 'vast')
    row = store.create_preparation('native', 512, 4, False, runtime='pb9')
    store.update(row['id'], status='ready')
    with pytest.raises(VastError, match='PB9 performance tuning requires'):
        store.create_calibration(row['id'], {})
    store.update(row['id'], kind='calibration')
    monkeypatch.setattr('backend.vast.vast_jobs.services_available', lambda: True)
    with pytest.raises(VastError, match='PB9 performance tuning requires'):
        store.start(row['id'], {'id': 1, 'price_hour_usd': .1, 'cuda_max_good': 13, 'compute_cap': 860,
                               'disk_gb': 40, 'cpu_cores': 4}, .25, .1)


@pytest.mark.parametrize('legacy_count', [1, 101])
def test_native_job_list_skips_legacy_snapshots_before_projection(client, monkeypatch, legacy_count):
    """PB8 work cannot delay or consume the native list's one-hundred-row limit."""
    from backend.vast.vast_queue import CloudQueue
    client, store = client
    monkeypatch.setattr(shared, 'CloudQueue', lambda: CloudQueue(store))
    monkeypatch.setattr(shared, 'services_available', lambda: True)
    native_row = store.create_preparation('native', 512, 4, False, runtime='pb9')
    store.update(native_row['id'], status='ready', exchanges=['binance'], estimated_coin_candles=1234)
    native_input = store.directory(native_row['id']) / 'input'
    native_input.mkdir()
    (native_input / 'optimize.json').write_text('{}')
    for index in range(legacy_count):
        row = store.create_preparation('legacy_' + str(index), 512, 4, False)
        store.update(row['id'], status='completed', exchanges=['bybit'])
        folder = store.directory(row['id']) / 'input'
        folder.mkdir()
        (folder / 'optimize.json').write_text('{}')
    monkeypatch.setattr(shared, '_cached_display_estimate', lambda *args: pytest.fail('PB8 snapshot inspected'))
    response = client.get('/api/vast-v9/jobs')
    assert response.status_code == 200, response.text
    assert [row['id'] for row in response.json()['jobs']] == [native_row['id']]
    assert response.json()['jobs'][0]['estimated_coin_candles'] == 1234


def test_legacy_list_never_inspects_native_snapshots(client, monkeypatch):
    """The PB8 list filters native rows before row limits and snapshot estimates."""
    from fastapi import Response
    from backend.vast.vast_queue import CloudQueue
    _client, store = client
    monkeypatch.setattr(shared, 'CloudQueue', lambda: CloudQueue(store))
    monkeypatch.setattr(shared, 'services_available', lambda: True)
    legacy = store.create_preparation('legacy', 512, 4, False)
    native = store.create_preparation('native', 512, 4, False, runtime='pb9')
    for row in (legacy, native):
        store.update(row['id'], status='ready')
    folder = store.directory(native['id']) / 'input'
    folder.mkdir()
    (folder / 'optimize.json').write_text('{}')
    monkeypatch.setattr(shared, '_cached_display_estimate', lambda *args: pytest.fail('Native snapshot inspected'))
    assert [row['id'] for row in shared.jobs(Response(), None)['jobs']] == [legacy['id']]


def test_native_estimate_failures_remain_optional(tmp_path, monkeypatch):
    """A failed native source inspection cannot fail a display-only estimate."""
    from api.optimize_v9 import engine
    from backend.pb9.pb9_config import PB9ConfigError
    path = tmp_path / 'native.json'
    path.write_text('{}')
    def broken_context():
        """Simulate a missing native source without reading local runtimes."""
        raise PB9ConfigError('runtime_not_detected')
    monkeypatch.setattr(engine.native, '_workload_context', broken_context)
    assert engine.native.estimate_snapshot(path, tmp_path) is None


def test_native_build_context_shares_recipe_and_excludes_private_files(tmp_path):
    """Only allowlisted public files enter the Docker context, including its shared worker."""
    from setup.vast_gpu_benchmark.build_worker_context import prepare
    context=prepare('pb9',tmp_path/'worker')
    assert sorted(p.name for p in context.iterdir())==['Dockerfile','cloud_worker.py','optimize_cli.py','pb9_optimize_options.py','run.py','vast_native_calibration.py','vast_native_pipeline.py','verify_native_calibration.py','verify_native_pipeline.py','worker_candidate.json']
    candidate=json.loads((context/'worker_candidate.json').read_text())
    assert candidate['base_revision']==worker_profile('pb9').revision
    assert candidate['runtime']=='pb9'
    assert candidate['overlays']==[]
    assert candidate['upstream_repository']==worker_profile('pb9').repository
    recipe=(context/'Dockerfile').read_text()
    assert 'COPY cloud_worker.py /opt/pbgui/worker.py' in recipe
    assert 'COPY optimize_cli.py pb9_optimize_options.py vast_native_calibration.py vast_native_pipeline.py verify_native_calibration.py verify_native_pipeline.py /opt/pbgui/' in recipe
    assert 'ENV PBGUI_WORKER_RUNTIME=pb9' in (context/'Dockerfile').read_text()
    assert (context/'cloud_worker.py').read_bytes()==(ROOT/'setup/vast_gpu_benchmark/cloud_worker.py').read_bytes()


def test_native_candidate_can_target_merged_source_without_changing_active_profile(tmp_path):
    """Build a candidate against a new source while paid jobs retain the old pin."""
    from setup.vast_gpu_benchmark.build_worker_context import prepare
    previous = worker_profile('pb9')
    revision = 'a' * 40
    context = prepare('pb9', tmp_path/'candidate', revision=revision,
                      repository='https://github.com/enarjord/passivbot', reuse_runtime_base=True)
    provenance = json.loads((context/'worker_candidate.json').read_text())
    recipe = (context/'Dockerfile').read_text()
    assert provenance['base_revision'] == revision
    assert provenance['runtime_base'] == previous.image
    assert f'FROM {previous.image} AS runtime' in recipe
    assert 'RUN rm -rf /opt/passivbot' in recipe
    assert '/opt/pbgui/native-preparation /opt/pbgui/verify_native_preparation.py' in recipe
    assert 'verify_native_calibration.py --official-source' in recipe
    assert 'LABEL pbgui.worker.overlays="none"' in recipe
    assert 'LABEL pbgui.worker.native.preparation="upstream"' in recipe
    assert f'LABEL pbgui.passivbot.base-revision="{revision}"' in recipe
    assert 'git apply' not in recipe
    assert 'verify_native_calibration.py' in recipe
    assert 'https://github.com/enarjord/passivbot.git' in recipe
    assert worker_profile('pb9') == previous


@pytest.mark.parametrize('options', [
    {'revision':'main'}, {'revision':'a'*40+';touch /tmp/bad'},
    {'repository':'https://example.invalid/unreviewed'},
    {'repository':'https://token@github.com/enarjord/passivbot'},
])
def test_native_candidate_rejects_untrusted_build_overrides_before_writes(tmp_path, options):
    """Candidate source arguments cannot inject Docker commands or private sources."""
    from setup.vast_gpu_benchmark.build_worker_context import prepare
    with pytest.raises(ValueError):
        prepare('pb9', tmp_path/'candidate', **options)
    assert not (tmp_path/'candidate').exists()


def test_native_gpu_tuning_keeps_native_fields_and_explicit_policy():
    """PB8 auto-sizing must not reintroduce population_size/exact_workers inside native GPU."""
    from backend.vast.vast_gpu_tuning import resolve_gpu_settings
    config=json.loads((ROOT/'tests/fixtures/pb9_optimize_metadata.json').read_text())['template']
    config['optimize']['backend']='gpu'
    source=json.loads(json.dumps(config))
    record=resolve_gpu_settings(config,{'hardware':{'vram_bytes':24*1024**3}}, {'gpu_name':'fixture'})
    assert config==source
    assert record['runtime']=='pb9'
    assert record['applied_by']=='native_pb9'
    assert not {'exact_workers','population_size','auto_lean_parallelism'} & config['optimize']['gpu'].keys()
    assert len(record['fingerprint'])==64


def test_native_max_cannot_be_disabled_by_fixed_calibration(monkeypatch):
    """Conservative cohort evidence cannot replace native adaptive Max execution."""
    from backend.vast.vast_pb9 import resolve_gpu_settings
    from backend.vast import vast_calibration
    config=json.loads((ROOT/'tests/fixtures/pb9_optimize_metadata.json').read_text())['template']
    config['optimize'].update(backend='gpu', population_size=None)
    config['optimize']['gpu'].update(tuning_mode='max', batch_size=None)
    source=json.loads(json.dumps(config))

    def forbidden(*args, **kwargs):
        """A fixed-cohort lookup has no authority over adaptive Max sizing."""
        pytest.fail('Max mode must not use fixed-cohort calibration')

    monkeypatch.setattr(vast_calibration.CalibrationProfiles, 'match', forbidden)
    for override in (None, {'population_size':512,'batch_size':512,'max_dispatch_candidate_bars':500000000}):
        record=resolve_gpu_settings(config,{'hardware':{'vram_bytes':12*1024**3}},
                                    {'gpu_name':'RTX 3060'},override)
        assert config == source
        assert record['applied_by'] == 'native_pb9'


def test_native_snapshot_contract_rejects_legacy_fields():
    """Frozen native jobs are checked independently of the local CUDA/runtime installation."""
    from backend.vast.vast_pb9 import snapshot_errors
    metadata=json.loads((ROOT/'tests/fixtures/pb9_optimize_metadata.json').read_text())
    config=metadata['template'];config['backtest']['offline']=True;config['optimize']['backend']='gpu'
    assert snapshot_errors(config,worker_profile('pb9').revision)==[]
    config['optimize']['gpu']['exact_workers']=4
    assert any(item['path']=='optimize.gpu' for item in snapshot_errors(config,worker_profile('pb9').revision))
    assert any(item['path']=='config_version' for item in snapshot_errors(config,'wrong-source'))


def test_rolling_median_metric_requires_updated_worker():
    """An archived worker cannot silently accept a newer replay metric."""
    from backend.vast.vast_pb9 import snapshot_errors
    from backend.vast.vast_worker_profiles import PB9_PREVIOUS, PB9_LAST_GROWTH, PB9_EC674B9
    config = json.loads((ROOT/'tests/fixtures/pb9_optimize_metadata.json').read_text())['template']
    config['backtest']['offline'] = True
    config['optimize']['backend'] = 'gpu'
    assert not snapshot_errors(config, PB9_PREVIOUS.revision)
    assert not snapshot_errors(config, PB9_LAST_GROWTH.revision)
    assert not snapshot_errors(config, PB9_EC674B9.revision)
    config['optimize']['scoring'] = [{'metric': 'cagr_fraction_strategy_equity_median'}]
    assert not snapshot_errors(config, worker_profile('pb9').revision)
    assert snapshot_errors(config, PB9_PREVIOUS.revision)[0]['path'] == 'optimize.scoring.0.metric'


def test_native_rental_sizing_retains_authored_audit_and_retries_from_source():
    """Transfer retries derive the same launch policy from the immutable authored snapshot."""
    import copy
    from backend.vast.vast_gpu_tuning import resolve_gpu_settings
    source=json.loads((ROOT/'tests/fixtures/pb9_optimize_metadata.json').read_text())['template']
    source['optimize']['gpu']['tuning_mode']='conservative'
    override={'population_size':6656,'batch_size':6656,'max_dispatch_candidate_bars':4_000_000_000}
    results=[]
    for _ in range(2):
        launch=copy.deepcopy(source)
        record=resolve_gpu_settings(launch,{'hardware':{'gpu':'fixture'}},{'gpu_name':'fixture'},override)
        assert record['preserved']==source['optimize']['gpu']
        assert record['automatic']['population_size']==6656
        assert 'tuning_mode' not in record['automatic']
        assert launch['optimize']['gpu']['tuning_mode']=='conservative'
        assert launch['optimize']['population_size']==6656
        assert not {'population_size','exact_workers'} & launch['optimize']['gpu'].keys()
        results.append((launch,record))
    assert results[0]==results[1]


def test_native_paid_controls_reject_body_ids_owned_by_legacy(client):
    """Body identifiers are checked before profile/provider lookup, just like URL identifiers."""
    client,store=client
    legacy=store.create_preparation('legacy',512,4,False)
    response=client.post('/api/vast-v9/queue/start',json={'accept_rental_and_cleanup':True,
        'gpu_job_profile_overrides':{legacy['id']:{'population_size':6656,'batch_size':6656,
        'max_dispatch_candidate_bars':4_000_000_000}}})
    assert response.status_code==404,response.text


def test_native_performance_remains_readable_after_job_removal(client,monkeypatch):
    """Retained native history is a free read and must not depend on published images/jobs."""
    from backend.vast.vast_performance import PerformanceHistory
    from backend.vast.vast_queue import CloudQueue
    client,store=client;history=PerformanceHistory(store.root)
    monkeypatch.setattr(shared,'CloudQueue',lambda:CloudQueue(store=store))
    for runtime,identifier in [('pb8','a'*32),('pb9','b'*32)]:
        history.record({'id':identifier,'created_at':1000,'captured_at':1000,
            'workload':{'runtime':runtime,'fingerprint':'f'*64},'hardware':{}},[])
    response=client.get('/api/vast-v9/performance')
    assert response.status_code==200,response.text
    assert [row['id'] for row in response.json()['runs']]==['b'*32]
    response=client.post('/api/vast-v9/performance/compare',json={'ids':['b'*32]})
    assert response.status_code==200,response.text
    export='/api/vast-v9/performance/export'
    result=client.post(export,json={'ids':['b'*32],'format':'html','entire_workload':True})
    assert result.status_code==200 and 'PB9 · Workload' in result.json()['content']
    assert client.post(export,json={'ids':['a'*32],'format':'html'}).status_code==404
    assert not (store.root/'jobs'/('b'*32)).exists()
    assert client.post('/api/vast-v9/performance/compare',json={'ids':['a'*32]}).status_code==404


def test_previous_7e3f6d4_pb9_rental_identity_survives_worker_update():
    """Existing rentals keep their reviewed source when the current pin advances."""
    from backend.vast.vast_jobs import SUPPORTED_RENTAL_IMAGE_REVISIONS
    assert SUPPORTED_RENTAL_IMAGE_REVISIONS['ghcr.io/msei99/pbgui-pb9-worker@sha256:2570575aa0cc7c9745b5e86382a2dfdf162279bb42850a981e57eaffb342f258'] == '7e3f6d4ea37e6ff0713ffb37a73a52a886072706'


def test_native_preparation_context_keeps_official_base_and_declares_overlay(tmp_path):
    """The historical overlay remains reproducible only on its original source."""
    from setup.vast_gpu_benchmark.build_worker_context import prepare
    revision = '9004fcd799586a217c65d6d71500b2672694687f'
    context = prepare('pb9', tmp_path/'native', revision=revision, reuse_runtime_base=True, native_preparation=True)
    manifest = json.loads((context/'worker_candidate.json').read_text())
    assert manifest['base_revision'] == revision
    assert manifest['overlays'] and manifest['rust_unchanged'] is True
    recipe = (context/'Dockerfile').read_text()
    assert f"FROM {manifest['runtime_base']}" in recipe
    assert 'git apply --check' in recipe
    assert 'PYTHONPATH=/opt/pbgui:/opt/passivbot/src' in recipe
    assert (context/'pb9_native_preparation.patch').is_file()
    assert (context/'verify_native_preparation.py').is_file()
    assert all(name.startswith('src/') and name.endswith('.py') for name in manifest['source_sha256'])


@pytest.mark.parametrize('options', [
    {'reuse_runtime_base':False}, {'revision':'a'*40, 'reuse_runtime_base':True},
])
def test_native_preparation_rejects_unreviewed_source_before_writes(tmp_path, options):
    """An overlay is specific to its reviewed source, never an automatic rebase."""
    from setup.vast_gpu_benchmark.build_worker_context import prepare
    with pytest.raises(ValueError, match='reviewed official PB9'):
        prepare('pb9', tmp_path/'bad', native_preparation=True, **options)
    assert not (tmp_path/'bad').exists()


def test_previous_official_pipeline_worker_remains_valid_for_owned_rentals():
    """Changing the production pin never invalidates an existing immutable lease."""
    from backend.vast.vast_jobs import SUPPORTED_RENTAL_IMAGE_REVISIONS
    old = 'ghcr.io/msei99/pbgui-pb9-worker@sha256:1066828d93c7d002194ae6017a0b4be30f978f00476841b61f7f70aab1990961'
    assert SUPPORTED_RENTAL_IMAGE_REVISIONS[old] == '9004fcd799586a217c65d6d71500b2672694687f'
    overlay = 'ghcr.io/msei99/pbgui-pb9-worker@sha256:f61226848312a7be731a987b2db9ab43be83db2184c9b9f3da36cb9243bb6690'
    assert SUPPORTED_RENTAL_IMAGE_REVISIONS[overlay] == '9004fcd799586a217c65d6d71500b2672694687f'


def test_current_official_context_does_not_apply_the_historical_overlay(tmp_path):
    """Normal builds retain official sources; obsolete default overlay requests fail."""
    from setup.vast_gpu_benchmark.build_worker_context import prepare
    context = prepare('pb9', tmp_path/'official', reuse_runtime_base=True)
    manifest = json.loads((context/'worker_candidate.json').read_text())
    recipe = (context/'Dockerfile').read_text()
    assert manifest['base_revision'] == worker_profile('pb9').revision
    assert manifest['overlays'] == []
    assert f"FROM {worker_profile('pb9').image}" in recipe
    assert 'git apply' not in recipe
    assert not (context/'pb9_native_preparation.patch').exists()
    with pytest.raises(ValueError, match='reviewed official PB9'):
        prepare('pb9', tmp_path/'obsolete', reuse_runtime_base=True, native_preparation=True)
    assert not (tmp_path/'obsolete').exists()


def test_native_preparation_checks_patch_hash_before_creating_context(tmp_path, monkeypatch):
    """A damaged public build input is rejected before output files exist."""
    import setup.vast_gpu_benchmark.build_worker_context as builder
    source = tmp_path/'recipe'
    source.mkdir()
    original = ROOT/'setup/vast_gpu_benchmark'
    (source/'worker_candidate_pb9_native_preparation.json').write_bytes(
        (original/'worker_candidate_pb9_native_preparation.json').read_bytes())
    (source/'pb9_native_preparation.patch').write_text('damaged patch')
    monkeypatch.setattr(builder, '__file__', str(source/'build_worker_context.py'))
    with pytest.raises(ValueError, match='checksum mismatch'):
        builder.prepare('pb9', tmp_path/'bad', revision='9004fcd799586a217c65d6d71500b2672694687f',
                        reuse_runtime_base=True, native_preparation=True)
    assert not (tmp_path/'bad').exists()


@pytest.mark.parametrize('field', ['approved_coins', 'ignored_coins'])
def test_suite_lists_checked_before_rent_and_transfer(tmp_path, monkeypatch, field):
    """A disabled short side still needs the same PB9 Suite universe as long."""
    from backend.vast.vast_jobs import write_json
    from backend.vast.vast_pb9 import suite_coin_errors, snapshot_errors
    from backend.vast.vast_queue import preflight_gpu_snapshots
    from backend.vast.vast_transfer import WorkerConnection
    from backend.core.secure_files import ensure_private_directory
    config = json.loads((ROOT/'tests/fixtures/pb9_optimize_metadata.json').read_text())['template']
    config['backtest'].update(suite_enabled=True, scenarios=[{'label':'train'}], offline=True)
    config['optimize']['backend'] = 'gpu'
    config['bot']['short']['enabled'] = False
    for side in ('long', 'short'):
        config['bot'][side].setdefault('universe', {})[field] = ['BTC', 'ETH'] if side == 'long' else []
    assert any(field in issue['message'] for issue in snapshot_errors(config, worker_profile('pb9').revision))
    store = JobStore(tmp_path/'vast')
    row = store.create_preparation('suite', 512, 4, False, runtime='pb9')
    folder = ensure_private_directory(store.directory(row['id'])/'input')
    write_json(folder/'optimize.json', config)
    with pytest.raises(VastError, match=field):
        preflight_gpu_snapshots(store, [row], reject=True)
    connection = WorkerConnection(store, row['id'], {'public_ipaddr':'8.8.8.8','ports':{'22/tcp':[{'HostPort':22}]}})
    monkeypatch.setattr(connection, 'command', lambda *a,**kw: pytest.fail('unexpected SSH'))
    with pytest.raises(VastError, match=field):
        connection.upload(10)
    config['backtest']['suite_enabled'] = False
    assert not suite_coin_errors(config)
    assert suite_coin_errors(config, selected=True)
    write_json(folder/'optimize.json', config)
    write_json(folder/'launch_options.json', {'scenarios':['train']})
    with pytest.raises(VastError, match=field):
        connection.upload(10)
    config['backtest']['suite_enabled'] = True
    config['bot']['short']['universe'][field] = ['ETH', 'BTC', 'BTC']
    assert not suite_coin_errors(config)
    assert config['bot']['short']['enabled'] is False


def test_cuda_overlay_requires_the_exact_prepared_image(monkeypatch):
    """Sharing a source revision cannot mix inputs between worker overlays."""
    from backend.vast.vast_queue import worker_compatible_jobs
    from backend.vast.vast_worker_profiles import PB9, PB9_PRIOR_GROWTH, PB9_LAST_GROWTH, PB9_EC674B9, pb9_result_profile
    from backend.vast.vast_worker_capabilities import supports

    assert PB9_LAST_GROWTH.revision == PB9_PRIOR_GROWTH.revision
    assert PB9.image != PB9_PRIOR_GROWTH.image
    assert all(supports(p.image, 'multi_day') for p in (PB9, PB9_EC674B9, PB9_LAST_GROWTH, PB9_PRIOR_GROWTH))
    rows = [{'id': 'a' * 32}]
    snapshot = {'config_version': PB9.schema, 'backtest': {'offline': True}}
    previous = dict(image=PB9_PRIOR_GROWTH.image, pb8_revision=PB9_PRIOR_GROWTH.revision)
    current = dict(image=PB9.image, pb8_revision=PB9.revision)
    assert pb9_result_profile(previous, current) != PB9_PRIOR_GROWTH
    monkeypatch.setattr('backend.vast.vast_pb9.snapshot_errors', lambda *_: [])
    monkeypatch.setattr('backend.vast.vast_ohlcv_integrity.require_manifest_proof', lambda *_: None)
    last = dict(image=PB9_LAST_GROWTH.image, pb8_revision=PB9_LAST_GROWTH.revision)
    assert pb9_result_profile(last, last) == PB9_LAST_GROWTH
    old = dict(image=PB9_EC674B9.image, pb8_revision=PB9_EC674B9.revision)
    assert pb9_result_profile(old, old) == PB9_EC674B9
    assert pb9_result_profile(old, current) != PB9_EC674B9
    for intent in (previous, last, old, current):
        store = SimpleNamespace(read=lambda _, name: intent if name == 'intent.json' else snapshot)
        for profile in (PB9, PB9_EC674B9, PB9_LAST_GROWTH, PB9_PRIOR_GROWTH):
            accepted = worker_compatible_jobs(store, rows, image=profile.image,
                                              revision=profile.revision, report_errors=False)
            assert accepted == (rows if intent['image'] == profile.image else [])
