"""Regressions for native cloud candidate → Backtest → Refine provenance."""
import copy
import json

import pytest
from fastapi import HTTPException

from api import backtest_v9 as bt, optimize_v9
from backend.pb9.pb9_optimizer_origin import cloud_preferences, restore_backtest_origin
from backend.optimize.scenario_windows import VALIDATION_PLAN_FILENAME, preview_windows
from tests.test_backtest_v9_api import native, operation
from tests.test_pb9_backtest_presets import preset_result


def test_pareto_config_rejection_is_client_error(monkeypatch):
    """An invalid native result must not cause an unhandled server error."""
    def reject(*args, **kwargs):
        """Simulate native validation of an unsupported result."""
        raise optimize_v9.PB9ConfigError("native_config_rejected")

    monkeypatch.setattr(optimize_v9.OptimizeEngine, "get_pareto_file", reject)
    with pytest.raises(HTTPException) as error:
        optimize_v9.engine.get_pareto_file("fixture", session=None)
    assert error.value.status_code == 422


@pytest.fixture
def origin_case(preset_result, monkeypatch):
    """Keep real endpoints/persistence; fake only the verified cloud-input reader."""
    _, source, _, _ = preset_result
    source = copy.deepcopy(source)
    plan = preview_windows({'start_date': '2025-01-01', 'end_date': '2025-09-30', 'windows': [
        {'id': 'a', 'label': 'train_01', 'role': 'training', 'start_date': '2025-01-01', 'end_date': '2025-03-31'},
        {'id': 'b', 'label': 'train_02', 'role': 'training', 'start_date': '2025-04-01', 'end_date': '2025-06-30'},
        {'id': 'c', 'label': 'holdout_01', 'role': 'holdout', 'start_date': '2025-07-01', 'end_date': '2025-09-30'}]})
    source['backtest'].update(suite_enabled=True, start_date='2025-01-01', end_date='2025-09-30',
                              scenarios=plan['training_scenarios'])
    source['optimize'].update(iters=20_000_000, backend='gpu', write_all_results=True,
                              gpu={'batch_size': 1024, 'population_size': 4096})
    convergence = {'convergence_enabled': True, 'convergence_min_exact': 32768,
                   'convergence_patience': 65536, 'convergence_tolerance_pct': .2}
    editor = copy.deepcopy(source)
    editor['pbgui'] = {'execution': 'vast', 'optimize_runtime': {'convergence_config': convergence},
                       'scenario_template': plan['provenance']}
    identifier, fingerprint = 'a' * 32, 'b' * 64
    from backend.vast.vast_jobs import JobStore
    def read(store, job, filename='state.json'):
        """Assert the exact result-bound job, independent of any current saved config."""
        assert job == identifier and filename == 'intent.json'
        return {'source_config_sha256': fingerprint}
    def saved(store, job, *, expected_runtime):
        """Replace only JobStore's independently tested immutable snapshot read."""
        assert job == identifier and expected_runtime == 'pb9'
        return {'config': copy.deepcopy(editor)}
    monkeypatch.setattr(JobStore, 'read', read)
    monkeypatch.setattr(JobStore, 'editor_config', saved)
    engine = optimize_v9.NativeOptimizeEngine()
    engine.PBGDIR = bt.PBGDIR
    monkeypatch.setattr(optimize_v9, 'engine', engine)
    results = bt.PBGDIR / 'source' / 'optimize_results'
    monkeypatch.setattr(engine, '_results_root', lambda: results)
    monkeypatch.setattr(engine, 'get_pbgui_data_path', lambda _: {'path': str(bt.PBGDIR / 'data/ohlcv')})
    candidate_id = 'c' * 24
    result = results / 'cloud-result'
    path = result / 'pareto' / (candidate_id + '.json')
    path.parent.mkdir(parents=True)
    record = {'result_version': 1, 'config': source, 'provenance': {}}
    path.write_text(json.dumps(record))
    (result / VALIDATION_PLAN_FILENAME).write_text(json.dumps(plan['provenance']))
    (result / '.pbgui_vast.json').write_text(json.dumps({'job_id': identifier,
                                                     'source_config_sha256': fingerprint}))
    return source, editor, engine, result, candidate_id


@pytest.mark.parametrize('missing', ['job', 'snapshot'])
def test_pareto_backtest_outlives_vast_job(origin_case, monkeypatch, missing):
    """A missing job cannot block candidate drafts or weaken later Refine checks."""
    from backend.vast.vast_jobs import JobStore
    source, _, engine, directory, candidate_id = origin_case
    path = directory / 'pareto' / (candidate_id + '.json')
    before = path.read_bytes()

    def unavailable(store, job, *args, **kwargs):
        """Resolve a removed job or the removed owner of its input snapshot."""
        return store.directory(job if missing == 'job' else 'd' * 32)

    monkeypatch.setattr(JobStore, 'read' if missing == 'job' else 'editor_config', unavailable)
    monkeypatch.setattr(engine, '_result_record_config', lambda record: copy.deepcopy(record['config']))
    response = engine.get_pareto_file(str(path), session=None)
    config = response['config']
    assert config['bot'] == source['bot']
    assert config['backtest'] == source['backtest']
    assert response['validation_holdouts'][0]['label'] == 'holdout_01'
    assert config['pbgui']['optimizer_origin']['job_id'] == 'a' * 32
    assert 'optimize_runtime' not in config['pbgui']
    prepared = operation('prepare', {'config': config})['config']
    draft = operation('draft_create', {'config': prepared}, owner='alice')['draft_id']
    restored = operation('draft_get', id=draft, owner='alice')['config']
    assert restored['bot'] == prepared['bot']
    with pytest.raises(ValueError, match='unavailable'):
        restore_backtest_origin(restored, 'unused', engine)
    with pytest.raises(HTTPException) as error:
        engine._restore_result_window_plan(directory, copy.deepcopy(source))
    assert error.value.status_code == 422
    assert path.read_bytes() == before


@pytest.mark.parametrize('legacy', [False, True])
def test_cloud_candidate_survives_backtest_publication_and_refine(origin_case, monkeypatch, legacy):
    """An actual native record without pbgui must not become Local after any handoff."""
    from backend.pb9.pb9_backtest_runtime import publish_result_source
    source, editor, engine, directory, candidate_id = origin_case
    before = {str(p): p.read_bytes() for p in directory.rglob('*') if p.is_file()}
    candidate = (copy.deepcopy(source) if legacy else
                 engine._restore_result_window_plan(directory, copy.deepcopy(source)))
    candidate['backtest'].update(start_date='2025-07-01', end_date='2025-09-30')
    for key in ('suite_enabled', 'scenarios', 'reducer', 'aggregate'):
        candidate['backtest'].pop(key, None)
    candidate.setdefault('pbgui', {}).pop('scenario_template', None)
    # Exercise prepare, draft storage, native queue snapshot and publication.
    candidate = operation('prepare', {'config': candidate})['config']
    draft = operation('draft_create', {'config': candidate}, owner='alice')['draft_id']
    candidate = operation('draft_get', id=draft, owner='alice')['config']
    job = operation('enqueue', {'name': candidate_id + '_holdout_01', 'config': candidate})['filename']
    snapshot_path = bt._job_path(job, '.config.json')
    snapshot = bt._read(snapshot_path)
    assert 'pbgui' not in snapshot
    result = bt._root('results') / (candidate_id + '_holdout_01') / job / 'combined' / 'run'
    result.mkdir(parents=True)
    bt._write(result / 'analysis.json', {'cagr_fraction_strategy_equity': .2})
    publish_result_source(snapshot_path)
    if not legacy:
        # The durable job/hash reference works even if the Pareto file is removed.
        (directory / 'pareto' / (candidate_id + '.json')).unlink()
    refined = operation('result_optimize_preset', {'result_path': str(result),
                         'preset': {'bounds_window_pct': 20}})['preset_config']
    token = operation('draft_create', {'config': refined, 'validation_target': 'optimize'}, owner='alice')['draft_id']
    output = operation('draft_get', id=token, owner='alice')['config']
    assert output['pbgui']['execution'] == 'vast'
    assert output['pbgui']['optimize_runtime']['convergence_config'] == editor['pbgui']['optimize_runtime']['convergence_config']
    assert output['pbgui']['optimize_runtime']['mode'] == 'pareto_seed'
    assert output['pbgui']['optimize_runtime']['source'] == '__self__'
    assert output['backtest'] == source['backtest']
    assert output['pbgui']['scenario_template'] == editor['pbgui']['scenario_template']
    assert output['optimize']['iters'] == 20_000_000
    assert output['optimize']['gpu'] == source['optimize']['gpu']
    assert output['optimize']['scoring'] == source['optimize']['scoring']
    assert output['optimize']['limits'] == source['optimize']['limits']
    for name, content in before.items():
        path = directory / name
        if path.exists():
            assert path.read_bytes() == content


@pytest.mark.parametrize('marker_prefix', ['', 'sha256:'])
@pytest.mark.parametrize('intent_prefix', ['', 'sha256:'])
def test_cloud_hash_formats_restore_the_same_verified_preferences(
        origin_case, monkeypatch, marker_prefix, intent_prefix):
    """Actual cloud hash notation and legacy bare hashes bind the same exact job."""
    from backend.vast.vast_jobs import JobStore
    source, editor, engine, directory, candidate_id = origin_case
    marker = directory / '.pbgui_vast.json'
    provenance = json.loads(marker.read_text())
    fingerprint = provenance['source_config_sha256']
    provenance['source_config_sha256'] = marker_prefix + fingerprint
    marker.write_text(json.dumps(provenance))
    before = marker.read_bytes()
    original_read = JobStore.read

    def read(store, job, filename='state.json'):
        """Keep the fixture's exact job assertion, changing only hash notation."""
        intent = original_read(store, job, filename)
        return {**intent, 'source_config_sha256': intent_prefix + fingerprint}

    monkeypatch.setattr(JobStore, 'read', read)
    # Exercise the Pareto endpoint used before Queue Backtest/Validation. Native
    # result decoding is covered separately; keep this fixture independent of PB9.
    monkeypatch.setattr(engine, '_result_record_config', lambda record: copy.deepcopy(record['config']))
    response = engine.get_pareto_file(str(directory / 'pareto' / (candidate_id + '.json')), session=None)
    restored = response['config']
    prefs = restored['pbgui']
    assert prefs['execution'] == 'vast'
    assert prefs['optimize_runtime'] == editor['pbgui']['optimize_runtime']
    assert prefs['optimizer_origin'] == {'job_id': provenance['job_id'],
                                        'source_config_sha256': fingerprint}
    assert restored['backtest'] == source['backtest']
    assert response['validation_holdouts'][0]['label'] == 'holdout_01'
    # The canonical reference must remain usable after a Backtest handoff.
    restored = restore_backtest_origin(restored, 'unused', engine)
    assert restored['pbgui']['execution'] == 'vast'
    assert marker.read_bytes() == before


@pytest.mark.parametrize('location', ['marker', 'intent'])
@pytest.mark.parametrize('fingerprint', [
    'sha256:' + 'f' * 64, 'sha256:' + 'b' * 63, 'sha256:sha256:' + 'b' * 64,
    'SHA256:' + 'b' * 64, 'sha256:' + 'b' * 64 + '\n', None,
])
def test_cloud_hash_notation_never_bypasses_identity_checks(
        origin_case, monkeypatch, location, fingerprint):
    """Malformed and genuinely different digests reject reuse before reading settings."""
    from backend.vast.vast_jobs import JobStore
    source, _, engine, directory, _ = origin_case
    marker = directory / '.pbgui_vast.json'
    if location == 'marker':
        provenance = json.loads(marker.read_text())
        provenance['source_config_sha256'] = fingerprint
        marker.write_text(json.dumps(provenance))
    else:
        original_read = JobStore.read

        def read(store, job, filename='state.json'):
            """Return a malformed or mismatched immutable intent hash."""
            intent = original_read(store, job, filename)
            return {**intent, 'source_config_sha256': fingerprint}

        monkeypatch.setattr(JobStore, 'read', read)
    monkeypatch.setattr(JobStore, 'editor_config',
                        lambda *args, **kwargs: pytest.fail('Unverified input was read'))
    with pytest.raises(HTTPException) as error:
        engine._restore_result_window_plan(directory, copy.deepcopy(source))
    assert error.value.status_code == 422


@pytest.mark.parametrize('invalid', ['hash', 'symlink', 'job'])
def test_invalid_cloud_origin_never_silently_falls_back_to_local(origin_case, invalid):
    """Tampered identity/path metadata blocks reuse without using unrelated settings."""
    source, _, engine, directory, _ = origin_case
    marker = directory / '.pbgui_vast.json'
    value = json.loads(marker.read_text())
    if invalid == 'symlink':
        other = directory.parent / 'other.json'
        other.write_text(marker.read_text())
        marker.unlink()
        marker.symlink_to(other)
    else:
        value['source_config_sha256' if invalid == 'hash' else 'job_id'] = 'f' * (64 if invalid == 'hash' else 4)
        marker.write_text(json.dumps(value))
    with pytest.raises(HTTPException) as error:
        engine._restore_result_window_plan(directory, copy.deepcopy(source))
    assert error.value.status_code == 422
    assert 'Vast settings' in error.value.detail
    with pytest.raises(HTTPException) as error:
        engine._restore_result_window_plan(directory, copy.deepcopy(source), allow_missing_job=True)
    assert error.value.status_code == 422


def test_local_result_without_cloud_marker_does_not_inherit_vast(origin_case):
    """Native local results keep their own settings and never read global rental defaults."""
    _, _, _, directory, _ = origin_case
    (directory / '.pbgui_vast.json').unlink()
    assert cloud_preferences(directory, directory / 'unused') == {}


def test_legacy_origin_rejects_ambiguous_exact_candidates(origin_case):
    """Identical candidates in two runs cannot silently pick one run's settings."""
    source, _, engine, directory, candidate_id = origin_case
    duplicate = directory.parent / 'another-run' / 'pareto' / (candidate_id + '.json')
    duplicate.parent.mkdir(parents=True)
    duplicate.write_bytes((directory / 'pareto' / duplicate.name).read_bytes())
    with pytest.raises(ValueError, match='ambiguous'):
        restore_backtest_origin(source, candidate_id + '_full_timerange', engine)


def test_candidate_name_alone_cannot_adopt_unrelated_cloud_preferences(origin_case):
    """The historical lookup must prove content equality, not just trust a group name."""
    source, _, engine, _, candidate_id = origin_case
    source = copy.deepcopy(source)
    source['bot']['long']['enabled'] = False
    output = restore_backtest_origin(source, candidate_id + '_full_timerange', engine)
    assert output == source
    assert 'pbgui' not in output


def test_archived_standalone_result_can_still_be_refined(preset_result, monkeypatch):
    """An approved archived path outside the live queue tree needs no cloud metadata."""
    directory, source, _, _ = preset_result
    archived = bt.PBGDIR / 'data/config_archives/fixture/backtests/result'
    archived.mkdir(parents=True)
    bt._write(archived / 'config.json', source)
    (archived / 'analysis.json').write_bytes((directory / 'analysis.json').read_bytes())
    monkeypatch.setattr(bt, '_read_result', lambda path: archived)
    response = operation('result_optimize_preset', {'result_path': str(archived)})
    assert response['preset_config']['bot'] == source['bot']
    assert 'execution' not in response['preset_config']['pbgui']


def test_backtest_preferences_exclude_launch_paths_and_secrets():
    """Only the explicit execution/stopping/origin allowlist crosses Backtest storage."""
    from backend.pb9.pb9_gui_preferences import backtest_preferences
    prefs = backtest_preferences({'pbgui': {'execution': 'vast', 'token': 'secret',
        'optimize_runtime': {'checkpoint_path': '/unrelated/path', 'mode': 'checkpoint_resume',
            'source': '/private/source', 'convergence_config': {'convergence_enabled': True}},
        'optimizer_origin': {'job_id': 'a' * 32, 'source_config_sha256': 'b' * 64}}})
    assert set(prefs) == {'execution', 'optimize_runtime', 'optimizer_origin'}
    assert set(prefs['optimize_runtime']) == {'convergence_config'}
    assert prefs['optimize_runtime']['convergence_config']['convergence_enabled'] is True
