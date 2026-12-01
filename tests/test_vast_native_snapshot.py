"""PB9 stagnation must pair objectives with their own completed-record count."""

import json
import math
import shlex
import subprocess
import sys

import msgpack
import pytest

from vast_convergence import DEFAULTS, observe, observe_points
from vast_jobs import JobStore, write_json
from vast_native_snapshot import native_result_snapshot
from vast_provider import VastError
from vast_transfer import WorkerConnection


def _record(point=(1., 1.), violation=0):
    """Create a full metrics record with no application/runtime dependencies."""
    return {'metrics': {'unpenalized_objectives': list(point), 'constraint_violation': violation}}


def _write(path, records):
    """Write an isolated append-only MessagePack fixture."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('wb') as stream:
        for record in records:
            stream.write(msgpack.packb(record))


def _job(tmp_path, monkeypatch):
    """Build a native job whose displayed counter deliberately lags its results."""
    monkeypatch.setattr('vast_convergence._log', lambda *a, **kw: None)
    store, identifier = JobStore(tmp_path), 'a' * 32
    directory = store.root / 'jobs' / identifier
    directory.mkdir(parents=True)
    write_json(directory / 'state.json', {'id': identifier, 'runtime': 'pb9', 'status': 'running',
        'exact_completed': 512, 'convergence_config': {**DEFAULTS, 'convergence_enabled': True}})
    write_json(directory / 'control.json', {'stop': False, 'cleanup': False})
    return store, identifier, directory / 'partial-results/optimize_results/run/all_results.bin'


def test_live_counter_catching_up_to_unchanged_front_cannot_trigger_stop(tmp_path, monkeypatch):
    """Reproduce a newer front paired with an old counter, then counter-only catchup."""
    store, identifier, binary = _job(tmp_path, monkeypatch)
    _write(binary, [_record()] * 512 + [_record((.9, .9))] * 512)
    write_json(binary.parent / 'pareto/point.json', _record((.9, .9)))
    assert not observe(store, identifier)
    assert store.read(identifier)['convergence']['last_improvement_exact'] == 1024
    store.update(identifier, exact_completed=2048)
    assert not observe(store, identifier)
    assert not store.read(identifier, 'control.json')['stop']
    assert store.read(identifier)['convergence']['checked_exact'] == 1024
    with binary.open('ab') as stream:
        stream.write(msgpack.packb(_record((.9, .9))) * 512)
    assert observe(store, identifier)
    assert store.read(identifier)['convergence']['stalled_exact'] == 512


def test_missing_record_prefix_suspends_native_stop_without_losing_history(tmp_path, monkeypatch):
    """A Pareto-only archive cannot borrow the independent display counter."""
    store, identifier, binary = _job(tmp_path, monkeypatch)
    history = {'checked_exact': 512, 'last_improvement_exact': 512, 'baseline_hv': 2}
    store.update(identifier, exact_completed=9999, convergence=history)
    write_json(binary.parent / 'pareto/point.json', _record())
    assert not observe(store, identifier)
    result = store.read(identifier)['convergence']
    assert result['phase'] == 'waiting'
    assert result['checked_exact'] == 512 and result['baseline_hv'] == 2
    assert not store.read(identifier, 'control.json')['stop']


def test_first_coherent_snapshot_replaces_unbound_legacy_baseline(tmp_path, monkeypatch):
    """Upgrading an active job cannot reuse a contaminated progress/front pair."""
    store, identifier, binary = _job(tmp_path, monkeypatch)
    store.update(identifier, convergence={'checked_exact': 100, 'last_improvement_exact': 100,
        'baseline_hv': 9999})
    _write(binary, [_record()] * 1024)
    assert not observe(store, identifier)
    state = store.read(identifier)['convergence']
    assert state['last_improvement_exact'] == 1024
    assert state['snapshot_basis'] == 'native_records_v1'
    assert not store.read(identifier, 'control.json')['stop']


def test_native_live_points_require_bound_snapshot_evidence(tmp_path, monkeypatch):
    """The old raw front plus live counter route is no longer valid for PB9."""
    store, identifier, _ = _job(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match='coherent'):
        observe_points(store, identifier, [[1, 1]], 4096)
    assert not store.read(identifier, 'control.json')['stop']


def test_native_prefix_handles_metric_diffs_infeasible_rows_and_partial_tail(tmp_path):
    """Only complete records count, including rejected records but not their objectives."""
    path = tmp_path / 'records.bin'
    _write(path, [_record(), {'metrics': {'unpenalized_objectives': [.5, .5]}},
                  _record((0, 0), 1)])
    with path.open('ab') as stream:
        stream.write(msgpack.packb(_record())[:5])
    result = native_result_snapshot(path)
    assert result == {'basis': 'native_records_v1', 'exact_completed': 3, 'points': [[.5, .5]]}


@pytest.mark.parametrize('rejection', [
    {'constraint_violation': 1e18, 'liquidated': True},
    {'constraint_violation': 1, 'liquidated': False},
    {'constraint_violation': 0, 'liquidated': True},
])
def test_rejected_native_records_without_objectives_count_and_do_not_block_later_results(tmp_path, rejection):
    """Match the real liquidation envelope that stopped scans after record 1195."""
    path = tmp_path / 'records.bin'
    rejected = {'result_version': 1, 'metrics': rejection}
    recovered = {'result_version': 1, **_record((.5, .5))}
    _write(path, [_record()] * 1195 + [rejected, {}, recovered])
    assert native_result_snapshot(path) == {
        'basis':'native_records_v1', 'exact_completed':1198, 'points':[[.5, .5]]}


def test_rejected_rows_never_become_feasible_through_inherited_objectives(tmp_path):
    """A missing feasible objective must still fail after a rejected full record."""
    path = tmp_path / 'records.bin'
    _write(path, [_record(), {'result_version':1, 'metrics':{
        'constraint_violation':1e18, 'liquidated':True}},
        {'metrics':{'constraint_violation':0, 'liquidated':False}}])
    with pytest.raises(ValueError, match='objectives'):
        native_result_snapshot(path)


def test_liquidation_without_objectives_allows_verified_stagnation_stop(tmp_path, monkeypatch):
    """Rejected completed records advance patience without improving the feasible front."""
    store, identifier, binary = _job(tmp_path, monkeypatch)
    _write(binary, [_record()] * 1024)
    assert not observe(store, identifier)
    with binary.open('ab') as stream:
        stream.write(msgpack.packb({'result_version':1, 'metrics':{
            'constraint_violation':1e18, 'liquidated':True}}))
        for _ in range(1024):
            stream.write(msgpack.packb({}))
    assert observe(store, identifier)
    state=store.read(identifier)['convergence']
    assert state['checked_exact']==2049
    assert state['last_improvement_exact']==1024
    assert store.read(identifier, 'control.json')['stop']


def test_noop_diffs_and_explicit_false_values_are_preserved(tmp_path):
    """Duplicate records count; false and zero must undo earlier rejection state."""
    path = tmp_path / 'records.bin'
    rejected = _record((0, 0), 1)
    rejected['metrics']['liquidated'] = True
    _write(path, [rejected, {'metrics': {'constraint_violation': 0, 'liquidated': False,
                                      'unpenalized_objectives': [.5, .5]}}, {}, {'config': {}}])
    assert native_result_snapshot(path) == {
        'basis': 'native_records_v1', 'exact_completed': 4, 'points': [[.5, .5]]}


def test_deleted_required_metric_never_inherits_old_value(tmp_path):
    """An explicit delete marker is not the same as an unchanged delta field."""
    path = tmp_path / 'records.bin'
    _write(path, [_record(), {'metrics': {'constraint_violation': {'__passivbot_diff_delete__': True}}}])
    with pytest.raises(ValueError):
        native_result_snapshot(path)


def test_temporarily_unavailable_evidence_preserves_baseline_and_recovers(tmp_path, monkeypatch):
    """A transient read error cannot erase history or leak its waiting reason after recovery."""
    from vast_convergence import suspend_native_observation
    store, identifier, binary = _job(tmp_path, monkeypatch)
    _write(binary, [_record()] * 512)
    assert not observe(store, identifier)
    baseline = store.read(identifier)['convergence']['baseline_hv']
    suspend_native_observation(store, identifier)
    assert store.read(identifier)['convergence']['baseline_hv'] == baseline
    assert store.read(identifier)['convergence']['phase'] == 'waiting'
    assert not observe(store, identifier)
    assert store.read(identifier)['convergence']['phase'] == 'tracking'
    assert 'reason' not in store.read(identifier)['convergence']


def test_append_during_read_does_not_advance_the_frozen_prefix(tmp_path, monkeypatch):
    """New results arriving during inspection wait for the next observation."""
    import os
    path = tmp_path / 'records.bin'
    _write(path, [_record()])
    read = os.read
    def append(fd, size):
        """Append after the reader has frozen its byte boundary."""
        block = read(fd, size)
        with path.open('ab') as stream:
            stream.write(msgpack.packb(_record((.1, .1))))
        return block
    monkeypatch.setattr(os, 'read', append)
    assert native_result_snapshot(path)['exact_completed'] == 1


@pytest.mark.parametrize('record', [_record((math.nan, 1)), _record((True, 1)),
                                    _record((1, 2, 3, 4)), _record(violation=math.inf), {}])
def test_invalid_record_cannot_supply_stop_evidence(tmp_path, record):
    """Malformed or unsupported objectives fail closed."""
    path = tmp_path / 'records.bin'
    _write(path, [record])
    with pytest.raises(ValueError):
        native_result_snapshot(path)


def test_reader_rejects_symlink(tmp_path):
    """Convergence scans never follow a replaced result file outside its directory."""
    path = tmp_path / 'records.bin'
    _write(path, [_record()])
    link = tmp_path / 'link.bin'
    link.symlink_to(path)
    with pytest.raises(OSError):
        native_result_snapshot(link)


def test_reader_has_a_bounded_time_allowance(tmp_path, monkeypatch):
    """A slow history scan suspends evidence gathering instead of blocking indefinitely."""
    import time
    path = tmp_path / 'records.bin'
    _write(path, [_record()])
    values = iter([0, 46])
    monkeypatch.setattr(time, 'monotonic', lambda: next(values))
    with pytest.raises(ValueError, match='time allowance'):
        native_result_snapshot(path)


def test_large_record_buffer_failure_is_a_validation_error(tmp_path, monkeypatch):
    """Oversized MessagePack records follow the same fail-closed waiting path."""
    path = tmp_path / 'records.bin'
    _write(path, [_record()])
    class Full:
        """Simulate a record exceeding the decoder's bounded buffer."""
        def __init__(self, **kwargs):
            """Accept the decoder limits without allocating a large fixture."""
        def feed(self, block):
            """Report the native decoder's actual buffer-limit exception."""
            raise msgpack.BufferFull()
    monkeypatch.setattr(msgpack, 'Unpacker', Full)
    with pytest.raises(ValueError, match='record exceeds'):
        native_result_snapshot(path)


def test_remote_reader_executes_the_identical_self_contained_function(tmp_path):
    """Run the actual SSH script locally against isolated data, without networking."""
    root = tmp_path / 'job'
    _write(root / 'output/optimize_results/run/all_results.bin', [_record()] * 1024)
    connection = object.__new__(WorkerConnection)
    connection.remote_root = str(root)
    def command(value, **kwargs):
        """Replace only the remote interpreter with the test environment's Python."""
        argv = shlex.split(value)
        return subprocess.run([sys.executable, *argv[1:]], check=True,
                              capture_output=True, timeout=kwargs['timeout']).stdout
    connection.command = command
    assert connection.native_convergence_snapshot() == {
        'basis': 'native_records_v1', 'exact_completed': 1024, 'points': [[1., 1.]]}


@pytest.mark.parametrize('payload', [[], {'basis': 'native_records_v1', 'exact_completed': True, 'points': []},
    {'basis': 'other', 'exact_completed': 1024, 'points': []},
    {'basis': 'native_records_v1', 'exact_completed': 1024, 'points': [[math.inf]]}])
def test_remote_proof_validation_rejects_invalid_evidence(payload):
    """Untrusted command output cannot select the old loose-counter protocol."""
    connection = object.__new__(WorkerConnection)
    connection.remote_root = '/work/pbgui/jobs/' + 'a' * 32
    connection.command = lambda *_a, **_kw: json.dumps(payload).encode()
    with pytest.raises(VastError, match='coherent'):
        connection.native_convergence_snapshot()
