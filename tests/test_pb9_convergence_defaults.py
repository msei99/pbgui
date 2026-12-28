"""Native candidate patience stays independent of PB8's selected validations."""

import copy
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.optimize.optimize_convergence import DEFAULTS, PB9_DEFAULTS, advance, cloud_preferences, runtime_defaults, validate_config


@pytest.mark.parametrize('tolerance', [0.2, 0.25])
def test_old_shared_preset_uses_native_defaults_without_mutation(tolerance):
    """The old implicit PB8 preset cannot silently shorten a new PB9 run."""
    state = {'gpu_preferences': {**DEFAULTS, 'convergence_enabled': True,
                                'convergence_tolerance_pct': tolerance, 'budget': 5}}
    before = copy.deepcopy(state)
    assert cloud_preferences(state, 'pb9') == {**PB9_DEFAULTS, 'convergence_enabled': True}
    assert cloud_preferences(state, 'pb8') == {key: state['gpu_preferences'][key] for key in DEFAULTS}
    assert state == before


def test_custom_and_explicit_native_preferences_remain_authoritative():
    """Custom legacy settings and explicitly saved 512 values are never remapped."""
    custom = {**DEFAULTS, 'convergence_min_exact': 4096, 'convergence_patience': 8192}
    state = {'gpu_preferences': custom}
    assert cloud_preferences(state, 'pb9') == custom
    state['pb9_convergence_preferences'] = {**DEFAULTS, 'convergence_tolerance_pct': 0.2}
    assert cloud_preferences(state, 'pb9') == state['pb9_convergence_preferences']
    state['pb9_convergence_preferences']['convergence_patience'] = 0
    with pytest.raises(ValueError, match='convergence_patience'):
        cloud_preferences(state, 'pb9')


@pytest.mark.parametrize('runtime,expected', [('pb8', DEFAULTS), ('pb9', PB9_DEFAULTS)])
def test_runtime_defaults_and_explicit_job_config(runtime, expected):
    """Only omitted fields get new defaults; frozen job settings stay intact."""
    assert runtime_defaults(runtime) == expected
    assert validate_config({}, runtime=runtime) == expected
    assert validate_config(DEFAULTS, runtime=runtime) == DEFAULTS
    detached = runtime_defaults(runtime)
    detached['convergence_patience'] = 0
    assert runtime_defaults(runtime) == expected


def test_native_patience_waits_for_full_minimum_and_observation_window():
    """A flat front cannot stop at the former 512-candidate threshold."""
    config = {**PB9_DEFAULTS, 'convergence_enabled': True}
    state = {}
    for count in [512, 4096, 32767, 32768, 33280, 65535]:
        state = advance(state, [[1.0, 1.0]], count, config)
        assert not state.get('stop_requested')
    state = advance(state, [[1.0, 1.0]], 65536, config)
    assert state['stop_requested'] is True


@pytest.mark.parametrize('version,expected', [('v8', DEFAULTS), ('v9', PB9_DEFAULTS)])
def test_local_launch_defaults_and_explicit_values(version, expected):
    """Local fresh launches follow the same defaults without changing saved overrides."""
    from api import optimize_v8, optimize_v9
    engine = optimize_v9.engine if version == 'v9' else optimize_v8.engine
    assert engine._validate_launch_options({})['convergence_config'] == expected
    assert engine._validate_launch_options({'convergence_config': DEFAULTS})['convergence_config'] == DEFAULTS


@pytest.fixture
def preferences_client(tmp_path, monkeypatch):
    """Use real authenticated route wrappers and locked temporary persistence only."""
    from api import vast, vast_v9
    from api.auth import require_auth
    from backend.vast.vast_jobs import JobStore
    from backend.vast.vast_queue import CloudQueue
    queue = CloudQueue(JobStore(tmp_path / 'vast'))
    queue.update(gpu_preferences=vast.RentalPreferences(budget=5, hours=12).model_dump())
    monkeypatch.setattr(vast, 'CloudQueue', lambda: queue)
    app = FastAPI()
    app.include_router(vast.router, prefix='/api/vast')
    app.include_router(vast_v9.router, prefix='/api/vast-v9')
    app.dependency_overrides[require_auth] = lambda: SimpleNamespace(user='test')
    with TestClient(app) as client:
        yield client, queue


def test_versioned_preference_routes_preserve_other_runtime_and_shared_limits(preferences_client):
    """GET is read-only; partial saves isolate stop values while sharing rental limits."""
    client, queue = preferences_client
    before = queue.read()
    native = client.get('/api/vast-v9/gpu-preferences')
    assert native.status_code == 200
    assert {key: native.json()[key] for key in DEFAULTS} == PB9_DEFAULTS
    assert client.get('/api/vast/gpu-preferences').json()['convergence_patience'] == 512
    assert queue.read() == before
    response = client.patch('/api/vast-v9/gpu-preferences', json={'convergence_enabled': True})
    assert response.status_code == 200, response.text
    assert response.json()['convergence_patience'] == 32768
    assert queue.read()['gpu_preferences'] == before['gpu_preferences']
    saved_native = queue.read()['pb9_convergence_preferences']
    response = client.patch('/api/vast/gpu-preferences', json={'convergence_patience': 1024, 'budget': 6})
    assert response.status_code == 200, response.text
    assert queue.read()['pb9_convergence_preferences'] == saved_native
    native = client.get('/api/vast-v9/gpu-preferences').json()
    assert native['budget'] == 6 and native['hours'] == 12
    assert native['convergence_patience'] == 32768


@pytest.mark.parametrize('explicit', [False, True])
def test_native_full_save_uses_native_defaults_only_for_omitted_fields(preferences_client, explicit):
    """Pydantic PB8 model defaults do not leak into native POSTs or override user input."""
    client, queue = preferences_client
    values = {'budget': 5, 'hours': 12}
    if explicit:
        values.update(DEFAULTS)
    response = client.post('/api/vast-v9/gpu-preferences', json=values)
    assert response.status_code == 200, response.text
    expected = DEFAULTS if explicit else PB9_DEFAULTS
    assert {key: response.json()[key] for key in DEFAULTS} == expected
    assert queue.read()['pb9_convergence_preferences'] == expected
    assert queue.read()['gpu_preferences']['convergence_patience'] == 512


@pytest.mark.parametrize('runtime', ['pb8', 'pb9'])
@pytest.mark.parametrize('changed', [None, 'budget', 'account', 'patience'])
def test_actual_paid_rental_boundary_uses_reviewed_generation(preferences_client, monkeypatch, runtime, changed):
    """Real rental revalidation accepts native defaults and still rejects changed consent."""
    from api.vast import RentalPreferences
    from backend.vast.vast_credentials import VastCredentialStore
    from backend.vast.vast_provider import VastError
    from backend.vast.vast_queue import check_job_rental_settings
    _, queue = preferences_client
    row = queue.store.create_preparation('isolated', 20000000, 4, False, runtime=runtime)
    state = queue.read()
    settings = RentalPreferences.model_validate({**state['gpu_preferences'], **cloud_preferences(state, runtime)}).model_dump()
    scope = {'job_id': row['id'], 'settings': settings, 'hours': settings['hours'],
             'budget': settings['budget'], 'credential_generation': 1, 'queue_pause_generation': 0}
    monkeypatch.setattr(VastCredentialStore, 'metadata', lambda self: {'generation': 2 if changed == 'account' else 1})
    if changed == 'budget':
        queue.update(gpu_preferences={**state['gpu_preferences'], 'budget': settings['budget'] + 1})
    if changed == 'patience':
        if runtime == 'pb9':
            queue.update(pb9_convergence_preferences={**cloud_preferences(state, runtime), 'convergence_patience': 8192})
        else:
            queue.update(gpu_preferences={**state['gpu_preferences'], 'convergence_patience': 8192})
    if changed:
        with pytest.raises(VastError, match='changed after approval'):
            check_job_rental_settings(queue, scope)
    else:
        check_job_rental_settings(queue, scope)
