"""Keep native GPU initialization outside the stagnation observation window."""

import pytest
import msgpack

from backend.vast.vast_convergence import DEFAULTS, advance, observe, observe_points
from backend.vast.vast_jobs import JobStore, write_json


def _job(tmp_path, monkeypatch, runtime='pb9'):
    """Create an isolated job and a verified feasible front, without a provider."""
    monkeypatch.setattr('backend.vast.vast_convergence._log', lambda *args, **kwargs: None)
    store, identifier = JobStore(tmp_path), 'a' * 32
    directory = store.root / 'jobs' / identifier
    front = directory / 'partial-results/optimize_results/run/pareto'
    front.mkdir(parents=True)
    config = {**DEFAULTS, 'convergence_enabled': True}
    write_json(directory / 'state.json', {
        'id': identifier, 'status': 'running', 'runtime': runtime,
        'exact_completed': 512, 'convergence_config': config,
        'convergence': {**advance({}, [[1, 1]], 512, config),
                        **({'snapshot_basis': 'native_records_v1'} if runtime == 'pb9' else {})},
        'throughput': {'counter_kind': 'pb9_candidates', 'native_phase': 'seeds'},
    })
    write_json(directory / 'control.json', {'stop': False, 'cleanup': False})
    write_json(front / 'point.json', {'metrics': {
        'unpenalized_objectives': [1, 1], 'constraint_violation': 0,
    }})
    return store, identifier


def _observe(store, identifier, count, route):
    """Exercise both archive-backed and bounded live-snapshot observations."""
    store.update(identifier, exact_completed=count)
    if route == 'archive' and store.read(identifier).get('runtime') == 'pb9':
        binary = store.directory(identifier) / 'partial-results/optimize_results/run/all_results.bin'
        binary.write_bytes(msgpack.packb({'metrics': {
            'constraint_violation': 0, 'unpenalized_objectives': [1, 1]}}) * count)
    return (observe(store, identifier) if route == 'archive'
            else observe_points(store, identifier, [[1, 1]], count, snapshot_basis='native_records_v1'))


@pytest.mark.parametrize('route', ['archive', 'live'])
@pytest.mark.parametrize('last_seed_count', [7000, 8192])
def test_native_seed_cohort_cannot_stagnate_before_search(tmp_path, monkeypatch, route, last_seed_count):
    """A large random seed cohort finishes before its first patience baseline."""
    store, identifier = _job(tmp_path, monkeypatch)
    for count in (1024, 2048, last_seed_count):
        assert not _observe(store, identifier, count, route)
        state = store.read(identifier)['convergence']
        assert state['phase'] == 'initializing'
        assert state['checked_exact'] == count
        assert 'last_improvement_exact' not in state
        assert not store.read(identifier, 'control.json')['stop']
    store.update(identifier, throughput={
        'counter_kind': 'pb9_candidates', 'native_phase': 'generation',
    })
    assert not _observe(store, identifier, 8192, route)
    state = store.read(identifier)['convergence']
    assert state['phase'] == 'tracking'
    assert 'reason' not in state
    assert state['last_improvement_exact'] == 8192
    assert _observe(store, identifier, 8704, route)
    assert store.read(identifier, 'control.json')['stop']


@pytest.mark.parametrize('route', ['archive', 'live'])
@pytest.mark.parametrize('runtime,throughput', [
    ('pb8', {'native_phase': 'seeds', 'counter_kind': 'pb9_candidates'}),
    ('pb9', {}),
    ('pb9', ['invalid legacy telemetry']),
    ('pb9', {'native_phase': 'seeds', 'counter_kind': 'proxy_exact'}),
    ('pb9', {'native_phase': 'generation', 'counter_kind': 'pb9_candidates'}),
])
def test_other_progress_retains_authored_patience(tmp_path, monkeypatch, route, runtime, throughput):
    """PB8 and existing native workers keep the existing candidate-based policy."""
    store, identifier = _job(tmp_path, monkeypatch, runtime)
    store.update(identifier, throughput=throughput)
    assert _observe(store, identifier, 1024, route)


@pytest.mark.parametrize('route', ['archive', 'live'])
def test_seed_telemetry_never_undoes_an_existing_stop(tmp_path, monkeypatch, route):
    """Delayed seed telemetry cannot revive a job whose stop was already accepted."""
    store, identifier = _job(tmp_path, monkeypatch)
    store.update(identifier, convergence={'phase': 'stopping', 'stop_requested': True})
    assert _observe(store, identifier, 1024, route)
    assert store.read(identifier)['convergence']['stop_requested']


def test_final_snapshot_remains_a_retrospective_check_during_initialization(tmp_path, monkeypatch):
    """Initialization never blocks final auditing or starts a retrospective stop."""
    from backend.vast.vast_convergence import observe
    from backend.vast.vast_jobs import write_json
    store, identifier = _job(tmp_path, monkeypatch)
    store.update(identifier, evaluations=8192)
    front = store.directory(identifier) / 'final-results/optimize_results/run/pareto'
    front.mkdir(parents=True)
    write_json(front / 'point.json', {'metrics': {
        'unpenalized_objectives': [1, 1], 'constraint_violation': 0,
    }})
    (front.parent / 'all_results.bin').write_bytes(msgpack.packb({'metrics': {
        'unpenalized_objectives': [1, 1], 'constraint_violation': 0}}) * 8192)
    assert not observe(store, identifier, final=True)
    final = store.read(identifier)['convergence']['final']
    assert final['checked_exact'] == 8192
    assert final['phase'] == 'tracking'
    assert final['threshold_reached']
    assert not store.read(identifier, 'control.json')['stop']
