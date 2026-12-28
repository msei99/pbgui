"""Native Backtest preset construction uses isolated result files and runtime stubs."""
import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from api import backtest_v9 as bt
from backend.optimize.pareto_preset_generator import OPTIMIZE_PRESET_DIRECTIONS
from tests.test_backtest_v9_api import native, operation


@pytest.fixture
def preset_result(native, monkeypatch):
    """Preserve actual ownership/path helpers while faking only native helper calls."""
    source, _, root = native
    from backend.pb9 import pb9_config
    from backend.optimize import pareto_preset_generator
    metadata = json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())
    source = copy.deepcopy(source)
    source['bot'] = {'global': {'risk': {'max_positions': 4}}, 'long': {'enabled': True}, 'short': {'enabled': False}}
    source['optimize'] = {'bounds': {'long': {'risk': {'max_positions': [1, 5, 1]}}},
                          'scoring': [{'metric': 'cagr_fraction_strategy_equity', 'goal': 'max', 'reducer': 'mean'}],
                          'limits': [{'metric': 'backtest_completion_fraction', 'penalize_if': 'less_than', 'value': .99}]}
    result = bt._root('results') / 'fixture' / 'bybit' / 'result'
    result.mkdir(parents=True)
    bt._write(result / 'config.json', source)
    bt._write(result / 'analysis.json', {'cagr_fraction_strategy_equity': .25})
    calls = []

    def effective(config, *args, **kwargs):
        """Resolve inherited values only for bound arithmetic, never persistence."""
        assert config['config_version'] == 'v9.0.0'
        assert 'pbgui' not in config
        assert kwargs['cancel_event'] is not None
        calls.append('effective')
        view = copy.deepcopy(config)
        view['bot']['long']['risk'] = {'max_positions': 4}
        return {'effective': view}

    def validate(config, *args, **kwargs):
        """Require the final generated candidate to use the native Optimize contract."""
        assert kwargs['validation_target'] == 'optimize'
        assert config['config_version'] == 'v9.0.0'
        assert config['bot'] == source['bot']
        assert all(item['metric'] in metadata['scoring']['metrics'] for item in config['optimize']['scoring'])
        candidate = copy.deepcopy(config)
        pbgui = candidate.pop('pbgui', None)
        calls.append('validate')
        return {'config': candidate, 'pbgui': pbgui}

    monkeypatch.setattr(pb9_config, 'get_pb9_optimize_metadata', lambda *a, **k: copy.deepcopy(metadata))
    monkeypatch.setattr(pb9_config, 'get_pb9_optimize_effective', effective)
    monkeypatch.setattr(pb9_config, 'validate_pb9_document', validate)
    monkeypatch.setattr(pareto_preset_generator, 'get_optimize_metric_sets',
                        lambda: pytest.fail('PB9 must not inspect a PB7 runtime'))
    return result, source, metadata, calls


@pytest.mark.parametrize('direction', OPTIMIZE_PRESET_DIRECTIONS)
def test_native_result_preset_preserves_sparse_policy_and_result_files(preset_result, direction):
    """Each goal produces native metrics/bounds without saving or changing result input."""
    result, source, _, calls = preset_result
    before = {path.name: path.read_bytes() for path in result.iterdir()}
    response = operation('result_optimize_preset', {'result_path': str(result), 'preset': {
        'preset_name': 'native_refine', 'direction': direction, 'bounds_window_pct': 20}})
    config = response['preset_config']
    assert response['ok'] and response['preset_name'] == 'native_refine'
    assert config['bot'] == source['bot']
    assert config['optimize']['limits'] == source['optimize']['limits']
    assert config['optimize']['bounds']['long']['risk']['max_positions'] != [1, 5, 1]
    assert config['pbgui']['optimize_runtime']['mode'] == 'pareto_seed'
    assert calls == ['effective', 'validate']
    assert {path.name: path.read_bytes() for path in result.iterdir()} == before
    assert not bt._root('queue').exists()
    assert not bt._root('configs').exists()


@pytest.mark.parametrize('enabled', [False, True])
def test_archive_refinement_preserves_suite_definitions_and_activation(preset_result, monkeypatch, tmp_path, enabled):
    """Archived examples and real Suite scenarios survive refinement and draft handoff exactly."""
    from api import backtest_v7

    result, source, _, _ = preset_result
    source['backtest'].update(suite_enabled=enabled, aggregate={'default': 'median'}, scenarios=[
        {'label': 'base'}, {'label': 'subset', 'coins': ['HYPE']},
        {'label': 'bear_2022', 'start_date': '2022-01-01', 'end_date': '2023-06-01'},
        {'label': 'cost_stress', 'overrides': {'backtest.maker_fee_override_fraction': .001}},
    ])
    archives = tmp_path/'archives'
    monkeypatch.setattr(backtest_v7, '_archives_dir', lambda: archives)
    archived = archives/'own'/'hype'/'result'
    archived.mkdir(parents=True)
    bt._write(archived/'config.json', source)
    bt._write(archived/'analysis.json', bt._read(result/'analysis.json'))
    original = (archived/'config.json').read_bytes()
    refined = operation('result_optimize_preset', {'result_path': str(archived),
        'preset': {'bounds_window_pct': 20, 'risk_adjust': 0}})['preset_config']
    token = operation('draft_create', {'config': refined, 'validation_target': 'optimize'},
                      owner='suite-owner')['draft_id']
    draft = operation('draft_get', id=token, owner='suite-owner')
    for candidate in (refined, draft['config']):
        for key in ('suite_enabled', 'scenarios', 'aggregate'):
            assert candidate['backtest'][key] == source['backtest'][key]
    assert (archived/'config.json').read_bytes() == original


def test_refine_preserves_vast_and_stopping_policy_through_owned_draft(preset_result):
    """A bounds-only refinement retains execution, work and protected window metadata."""
    result, source, _, calls = preset_result
    source['optimize'].update(iters=20_000_000, backend='gpu', gpu={'batch_size': 1024})
    source['pbgui'] = {'execution': 'vast', 'scenario_template': {'fixture': 'protected'},
        'optimize_runtime': {'mode': 'checkpoint_resume', 'checkpoint_path': '/tmp/old-run',
            'convergence_config': {'convergence_enabled': True, 'convergence_min_exact': 32768,
                'convergence_patience': 65536, 'convergence_tolerance_pct': .2}}}
    bt._write(result / 'config.json', source)
    original = (result / 'config.json').read_bytes()
    refined = operation('result_optimize_preset', {'result_path': str(result),
        'preset': {'bounds_window_pct': 20, 'risk_adjust': 0}})['preset_config']
    token = operation('draft_create', {'config': refined, 'validation_target': 'optimize'},
                      owner='alice')['draft_id']
    restored = operation('draft_get', id=token, owner='alice')['config']
    assert restored['pbgui']['execution'] == 'vast'
    assert restored['pbgui']['scenario_template'] == source['pbgui']['scenario_template']
    assert restored['pbgui']['optimize_runtime']['convergence_config'] == source['pbgui']['optimize_runtime']['convergence_config']
    assert restored['pbgui']['optimize_runtime']['mode'] == 'pareto_seed'
    assert 'checkpoint_path' not in restored['pbgui']['optimize_runtime']
    assert restored['optimize']['iters'] == 20_000_000
    assert restored['optimize']['gpu'] == source['optimize']['gpu']
    assert restored['backtest'] == refined['backtest']
    assert restored['optimize']['bounds'] != source['optimize']['bounds']
    assert calls == ['effective', 'validate', 'validate']
    assert (result / 'config.json').read_bytes() == original
    with pytest.raises(HTTPException) as error:
        operation('draft_get', id=token, owner='bob')
    assert error.value.status_code == 404


@pytest.mark.parametrize('target', ['result', 'load', None, {}, []])
def test_refine_draft_rejects_invalid_validation_target(preset_result, target):
    """Only the explicit Optimize contract can preserve optimizer draft metadata."""
    _, source, _, calls = preset_result
    with pytest.raises(HTTPException) as error:
        operation('draft_create', {'config': source, 'validation_target': target}, owner='alice')
    assert error.value.status_code == 422
    assert not bt._drafts and not calls


def test_refine_draft_native_rejection_does_not_publish(preset_result, monkeypatch):
    """Preserving GUI options does not bypass native validation or publish failed drafts."""
    from backend.pb9 import pb9_config
    _, source, _, _ = preset_result
    def reject(*args, **kwargs):
        """Reject the candidate as the installed native Optimize validator would."""
        raise pb9_config.PB9ConfigError('native_config_rejected')
    monkeypatch.setattr(pb9_config, 'validate_pb9_document', reject)
    with pytest.raises(HTTPException) as error:
        operation('draft_create', {'config': source, 'validation_target': 'optimize'}, owner='alice')
    assert error.value.status_code == 422
    assert not bt._drafts


def test_native_result_preset_detects_inherited_near_bounds_and_omits_config(preset_result):
    """Near-bound filtering uses resolved native policy and preview can exclude config bytes."""
    result, source, _, _ = preset_result
    source['optimize']['bounds']['long']['risk']['max_positions'] = [1, 4, 1]
    bt._write(result / 'config.json', source)
    response = operation('result_optimize_preset', {'result_path': str(result), 'include_config': False,
        'preset': {'only_adjust_near_bounds': True, 'bounds_window_pct': 20}})
    assert 'preset_config' not in response
    assert response['near_bounds_count'] == 1
    assert response['bounds_preview_rows'][0]['param'] == 'long.risk.max_positions'


def test_native_result_without_optimizer_uses_native_template_defaults(preset_result):
    """A plain Backtest result gets a usable native optimizer without modifying its input."""
    result, source, metadata, _ = preset_result
    source.pop('optimize')
    bt._write(result / 'config.json', source)
    original = (result / 'config.json').read_bytes()
    response = operation('result_optimize_preset', {'result_path': str(result)})
    assert response['preset_config']['optimize']['bounds'] == metadata['template']['optimize']['bounds']
    assert response['preset_config']['optimize']['scoring']
    assert (result / 'config.json').read_bytes() == original


@pytest.mark.parametrize('optimizer', [[], 'invalid', 7])
def test_native_result_rejects_malformed_optimizer_before_helper(preset_result, optimizer):
    """Untrusted result data cannot become an implicit dictionary update or native input."""
    result, source, _, calls = preset_result
    source['optimize'] = optimizer
    bt._write(result / 'config.json', source)
    with pytest.raises(HTTPException) as error:
        operation('result_optimize_preset', {'result_path': str(result)})
    assert error.value.status_code == 422
    assert calls == []


@pytest.mark.parametrize('params', [[], 'bad', {'near_bounds_tol': 'bad', 'show_near_bounds': True},
                                         {'near_bounds_tol': 'Infinity', 'show_near_bounds': True}])
def test_native_result_preset_rejects_malformed_parameters(preset_result, params):
    """Malformed requests fail before generating a candidate or writing user state."""
    result, _, _, _ = preset_result
    with pytest.raises(HTTPException) as error:
        operation('result_optimize_preset', {'result_path': str(result), 'preset': params})
    assert error.value.status_code == 422


@pytest.mark.parametrize('path', ['/tmp/outside-result', '../../other', '', None])
def test_native_result_preset_rejects_unowned_result_paths(preset_result, path):
    """Only native results below managed local/archive roots can feed the builder."""
    with pytest.raises(HTTPException):
        operation('result_optimize_preset', {'result_path': path})


def test_native_result_preset_route_requires_auth_and_owned_dispatch(monkeypatch):
    """The authenticated route hands work to the bounded PB9 executor with its request body."""
    from api.auth import require_auth
    app = FastAPI()
    app.include_router(bt.router)
    dispatch = AsyncMock(return_value={'ok': True})
    monkeypatch.setattr(bt, '_call', dispatch)
    with TestClient(app) as client:
        assert client.post('/results/optimize-preset/build', json={}).status_code in {401, 403}
        app.dependency_overrides[require_auth] = lambda: SimpleNamespace(user_id='fixture')
        assert client.post('/results/optimize-preset/build', json={}).json() == {'ok': True}
    assert dispatch.await_count == 1
    assert dispatch.await_args.args[1] == 'result_optimize_preset'
    assert dispatch.await_args.kwargs == {'body': True}
