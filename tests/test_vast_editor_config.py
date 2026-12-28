"""Frozen cloud editor settings use private fixtures, never providers or real jobs."""
import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import vast, vast_v9
from api.auth import require_auth
from backend.vast.vast_jobs import JobStore, digest, write_json


@pytest.fixture
def cloud_editor(tmp_path, monkeypatch):
    """Use both authenticated runtime routes with a temporary artifact store."""
    from api.optimize_v8 import engine as legacy
    from api.optimize_v9 import engine as native
    store = JobStore(tmp_path / 'vast')
    for module in (vast, vast_v9):
        monkeypatch.setattr(module, 'JobStore', lambda: store)
    for engine in (legacy, native):
        monkeypatch.setattr(engine, 'get_pbgui_data_path', lambda _: {'path': str(tmp_path / 'ohlcv')})
    app = FastAPI()
    app.include_router(vast.router, prefix='/api/vast')
    app.include_router(vast_v9.router, prefix='/api/vast-v9')
    app.dependency_overrides[require_auth] = lambda: SimpleNamespace()
    template = json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())['template']
    with TestClient(app) as client:
        yield client, store, template, tmp_path


def frozen_job(store, template, runtime, *, authored=True):
    """Create a verified job whose run overrides differ from the saved config."""
    source = copy.deepcopy(template)
    if runtime == 'pb8':
        source['config_version'] = 'v8.6.0'
    source['optimize'].update(iters=2048, n_cpus=4, backend='pymoo')
    source['backtest']['ohlcv_source_dir'] = '/original/local/candles'
    source['pbgui'] = {'execution':'local', 'note':'original note', 'custom_fixture':{'retain':True},
        'optimize_runtime':{'mode':'fresh', 'convergence_config':{'convergence_enabled':False}}}
    row = store.create_preparation('frozen-name', 20_000_000, 21, False, runtime=runtime)
    directory = store.directory(row['id'])
    folder = directory / 'input'
    folder.mkdir()
    prepared = copy.deepcopy(source)
    prepared.pop('pbgui')
    prepared['optimize'].update(iters=20_000_000, backend='gpu', n_cpus=21)
    prepared['backtest'].update(offline=True, ohlcv_source_dir='/work/pbgui/jobs/'+row['id']+'/input/ohlcv')
    write_json(folder / 'optimize.json', prepared)
    manifest = {'config_sha256':digest(folder / 'optimize.json'), 'validation_plan':None}
    write_json(folder / 'manifest.json', manifest)
    convergence = {'convergence_enabled':True, 'convergence_min_exact':32768,
        'convergence_patience':32768, 'convergence_tolerance_pct':0.2}
    intent = {'convergence_config': convergence, 'manifest_sha256': digest(folder / 'manifest.json')}
    if authored:
        write_json(directory / 'editor.json', {'config':source})
        intent['editor_sha256'] = digest(directory / 'editor.json')
    write_json(directory / 'intent.json', intent)
    store.update(row['id'], status='completed', convergence_config=convergence)
    return row['id'], source, prepared, convergence


@pytest.mark.parametrize('runtime,prefix', [('pb8','vast'), ('pb9','vast-v9')])
@pytest.mark.parametrize('authored', [False, True])
def test_cloud_editor_preserves_snapshot_and_authoritative_run_controls(cloud_editor, runtime, prefix, authored):
    """Twenty million iterations and enabled stagnation never fall back to defaults."""
    client, store, template, root = cloud_editor
    identifier, original, prepared, convergence = frozen_job(store, template, runtime, authored=authored)
    before = {p: p.read_bytes() for p in store.directory(identifier).rglob('*.json')}
    response = client.get(f'/api/{prefix}/jobs/{identifier}/config')
    assert response.status_code == 200, response.text
    assert response.headers['cache-control'] == 'no-store'
    data = response.json()
    expected = copy.deepcopy(original if authored else prepared)
    expected['optimize'].update(iters=20_000_000, backend='gpu')
    if not authored:
        expected['backtest']['ohlcv_source_dir'] = str(root / 'ohlcv')
    gui = expected.setdefault('pbgui', {})
    gui['execution'] = 'vast'
    gui.setdefault('optimize_runtime', {})['convergence_config'] = convergence
    assert data['name'] == 'frozen-name'
    assert data['config'] == expected
    assert all(p.read_bytes() == content for p, content in before.items())


@pytest.mark.parametrize('failure', ['tampered', 'symlink', 'missing', 'wrong_runtime', 'worker'])
def test_cloud_editor_rejects_unavailable_or_unowned_settings(cloud_editor, failure):
    """A broken job fails visibly instead of loading a same-name default config."""
    client, store, template, root = cloud_editor
    identifier, _, _, _ = frozen_job(store, template, 'pb9')
    path = store.directory(identifier) / 'editor.json'
    if failure == 'tampered':
        path.write_text('{}')
    elif failure == 'symlink':
        outside = root / 'outside.json'
        outside.write_text(path.read_text())
        path.unlink()
        path.symlink_to(outside)
    elif failure == 'missing':
        path.unlink()
    elif failure == 'wrong_runtime':
        store.update(identifier, runtime='pb8')
    else:
        store.update(identifier, kind='worker')
    response = client.get(f'/api/vast-v9/jobs/{identifier}/config')
    assert response.status_code in (404, 409, 422)


def test_requeued_cloud_editor_resolves_the_owned_original_snapshot(cloud_editor):
    """Reference-based cloud retries retain the original config without copying candles."""
    client, store, template, _ = cloud_editor
    identifier, original, _, convergence = frozen_job(store, template, 'pb9')
    row = store.create_preparation('retry-name', 30_000_000, 8, False, runtime='pb9')
    store.update(row['id'], snapshot_source_id=identifier, convergence_config=convergence)
    response = client.get(f"/api/vast-v9/jobs/{row['id']}/config")
    assert response.status_code == 200, response.text
    data = response.json()
    assert data['name'] == 'retry-name'
    assert data['config']['bot'] == original['bot']
    assert data['config']['optimize']['iters'] == 30_000_000
    assert not (store.directory(row['id']) / 'input').exists()


def test_legacy_cloud_editor_restores_frozen_training_and_holdout_plan(cloud_editor):
    """Older exported inputs reattach verified GUI windows through the shared reader."""
    from backend.optimize.scenario_templates import generate_scenario_template
    client, store, template, _ = cloud_editor
    identifier, _, prepared, _ = frozen_job(store, template, 'pb9', authored=False)
    folder = store.directory(identifier) / 'input'
    generated = generate_scenario_template({'start_date':'2025-01-01','end_date':'2025-12-31','windows':[
        {'id':'a','label':'a','role':'training','start_date':'2025-01-01','end_date':'2025-03-31'},
        {'id':'h','label':'h','role':'holdout','start_date':'2025-04-01','end_date':'2025-04-30'},
        {'id':'b','label':'b','role':'training','start_date':'2025-05-01','end_date':'2025-12-31'}]})
    prepared['backtest'].update(start_date='2025-01-01', end_date='2025-12-31',
        suite_enabled=True, scenarios=generated['training_scenarios'])
    prepared['optimize']['write_all_results'] = True
    write_json(folder / 'optimize.json', prepared)
    manifest = store.read(identifier, 'input/manifest.json')
    manifest.update(config_sha256=digest(folder / 'optimize.json'), validation_plan=generated['provenance'])
    write_json(folder / 'manifest.json', manifest)
    intent = store.read(identifier, 'intent.json')
    intent['manifest_sha256'] = digest(folder / 'manifest.json')
    write_json(store.directory(identifier) / 'intent.json', intent)
    response = client.get(f'/api/vast-v9/jobs/{identifier}/config')
    assert response.status_code == 200, response.text
    config = response.json()['config']
    assert config['backtest']['scenarios'] == generated['training_scenarios']
    assert config['pbgui']['scenario_template']['holdout_scenarios'] == generated['provenance']['holdout_scenarios']


@pytest.mark.parametrize('corrupt', [False, True])
def test_legacy_cloud_editor_restores_verified_launch_options(cloud_editor, corrupt):
    """Selected scenarios and seed controls cannot silently become a fresh run."""
    client, store, template, _ = cloud_editor
    identifier, _, _, _ = frozen_job(store, template, 'pb9', authored=False)
    folder = store.directory(identifier) / 'input'
    launch = {'mode':'pareto_seed', 'source':'starting_configs', 'scenarios':['train_2'],
              'filter_starting_configs':True, 'compress_starting_configs':8}
    write_json(folder / 'launch_options.json', launch)
    manifest = store.read(identifier, 'input/manifest.json')
    manifest['files'] = [{'path':'launch_options.json','sha256':digest(folder / 'launch_options.json')}]
    write_json(folder / 'manifest.json', manifest)
    intent = store.read(identifier, 'intent.json')
    intent['manifest_sha256'] = digest(folder / 'manifest.json')
    write_json(store.directory(identifier) / 'intent.json', intent)
    if corrupt:
        write_json(folder / 'launch_options.json', {**launch, 'mode':'fresh'})
    response = client.get(f'/api/vast-v9/jobs/{identifier}/config')
    if corrupt:
        assert response.status_code == 409
    else:
        assert response.status_code == 200, response.text
        options = response.json()['config']['pbgui']['optimize_runtime']
        for key in ('mode','scenarios','filter_starting_configs','compress_starting_configs'):
            assert options[key] == launch[key]
        assert options['source'] == str(folder / 'starting_configs')
