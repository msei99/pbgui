"""Clock-independent process ownership and conservative legacy recovery regressions."""
from dataclasses import asdict
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
import psutil

from backend.services import linux_process_identity as kernel
from backend.services import process_identity as lifecycle
from backend.optimize.optimizer_process_identity import inspect_optimizer_process
from test_optimizer_process_diagnostics import local_optimizer, OWNER

BOOT = '11111111-1111-4111-8111-111111111111'
OTHER_BOOT = '22222222-2222-4222-8222-222222222222'


@pytest.fixture
def proof(monkeypatch):
    """Replace only kernel inspection; never inspect or signal a real PID."""
    value = {'boot_id': BOOT, 'start_ticks': 12345}
    monkeypatch.setattr(kernel, 'kernel_identity', lambda _pid: dict(value))
    return value


def test_stat_parser_handles_parentheses_and_spaces(tmp_path):
    """Field 22 follows the final comm parenthesis, independent of embedded whitespace."""
    boot = tmp_path / 'sys/kernel/random/boot_id'
    boot.parent.mkdir(parents=True)
    boot.write_text(BOOT)
    folder = tmp_path / '123'
    folder.mkdir()
    (folder / 'stat').write_text('123 (worker ) with ( spaces) S ' + ' '.join(['0'] * 18 + ['987654']) + '\n')
    assert kernel.kernel_identity(123, tmp_path) == {'boot_id': BOOT, 'start_ticks': 987654}


@pytest.mark.parametrize('delta', [0, 1, 2, 4, -2, .37])
def test_modern_identity_ignores_wall_clock_steps(proof, delta):
    """Exact kernel identity remains valid for both integer and fractional clock changes."""
    record = {'pid': 123, 'create_time': 50.0, **proof}
    assert kernel.process_record_matches(record, SimpleNamespace(create_time=lambda: 50 + delta))


@pytest.mark.parametrize('changed', [{'start_ticks': 12346}, {'boot_id': OTHER_BOOT}])
def test_reused_pid_or_reboot_never_matches(proof, changed):
    """An unchanged wall-clock timestamp cannot authorize a different process or kernel boot."""
    record = {'pid': 123, 'create_time': 50, **proof}
    proof.update(changed)
    assert not kernel.process_record_matches(record, SimpleNamespace(create_time=lambda: 50))


@pytest.mark.parametrize('bad', [{'boot_id': BOOT}, {'start_ticks': 12345},
                               {'boot_id': 'bad', 'start_ticks': 12345},
                               {'boot_id': BOOT, 'start_ticks': True},
                               {'boot_id': BOOT, 'start_ticks': -1}])
def test_malformed_proofs_cannot_downgrade_to_legacy(proof, bad):
    """A partial or invalid modern record fails closed even when create_time matches."""
    with pytest.raises(kernel.ProcessIdentityUncertain):
        kernel.process_record_matches({'pid': 123, 'create_time': 50, **bad}, SimpleNamespace(create_time=lambda: 50))


def test_unreadable_kernel_proof_is_uncertain(proof, monkeypatch):
    """Missing permission must not certify a timestamp fallback."""
    monkeypatch.setattr(kernel, 'kernel_identity', lambda _pid: (_ for _ in ()).throw(PermissionError()))
    with pytest.raises(kernel.ProcessIdentityUncertain):
        kernel.process_record_matches({'pid': 123, 'create_time': 50, **proof}, SimpleNamespace(create_time=lambda: 50))


def test_legacy_and_non_linux_keep_strict_timestamp_policy(monkeypatch):
    """Older records remain supported without accepting matching fractional ticks after reuse."""
    monkeypatch.setattr(kernel.sys, 'platform', 'darwin')
    assert kernel.capture_identity_fields(123) == {}
    assert kernel.process_record_matches({'pid': 123, 'create_time': 50}, SimpleNamespace(create_time=lambda: 50))
    with pytest.raises(kernel.ProcessIdentityUncertain):
        kernel.process_record_matches({'pid': 123, 'create_time': 50}, SimpleNamespace(create_time=lambda: 52))


@pytest.mark.parametrize('delta', [1, 2, 4, -2])
def test_optimizer_queue_and_support_share_kernel_authority(local_optimizer, proof, monkeypatch, delta):
    """PB8/PB9 ownership survives clock steps without exposing the machine's boot identifier."""
    engine, name, _, service, version = local_optimizer
    record = {'pid': 1234, 'create_time': 50, **proof}
    engine._pid_file(name).write_text(json.dumps(record))
    monkeypatch.setattr(engine.psutil.Process, 'create_time', lambda self: 50 + delta)
    monkeypatch.setattr(engine, '_queue_status', type(engine)._queue_status.__get__(engine))
    before = engine._pid_file(name).read_bytes()
    assert engine._queue_status({'filename': name}) == ('running', 1234)
    assert engine._read_process_record(name) == {**record, 'owned_results': []}
    evidence = service.support_tools.optimizer_evidence(OWNER, version, name)
    assert evidence['process_identity']['status'] == 'verified'
    assert evidence['process_identity']['checks']['kernel_identity'] is True
    assert BOOT not in json.dumps(evidence)
    assert 'start_ticks' not in json.dumps(evidence)
    assert engine._pid_file(name).read_bytes() == before


def test_unavailable_owner_blocks_stop_and_cleanup(local_optimizer, proof, monkeypatch):
    """Uncertain ownership never loses its record or reaches process control."""
    engine, name, _, _, _ = local_optimizer
    record = {'pid': 1234, 'create_time': 50, **proof}
    engine._pid_file(name).write_text(json.dumps(record))
    monkeypatch.setattr(kernel, 'kernel_identity', lambda _pid: (_ for _ in ()).throw(PermissionError()))
    monkeypatch.setattr(engine.psutil, 'pid_exists', lambda pid: True)
    monkeypatch.setattr(engine, '_queue_status', type(engine)._queue_status.__get__(engine))
    assert engine._queue_status({'filename': name}) == ('running', 1234)
    for operation in (lambda: engine._process_matches(name, record),
                      lambda: engine._clear_stale_process_record(name, record),
                      lambda: engine._terminate_verified(name)):
        with pytest.raises(HTTPException) as caught:
            operation()
        assert caught.value.status_code == 409
        assert json.loads(engine._pid_file(name).read_text()) == record


def test_owned_result_rewrite_keeps_kernel_proof(local_optimizer, proof, monkeypatch, tmp_path):
    """Learning a running job's result ownership cannot erase its stable process proof."""
    engine, name, _, _, _ = local_optimizer
    results = tmp_path / 'results'
    results.mkdir()
    run = results / 'native-run'
    run.mkdir()
    monkeypatch.setattr(engine, '_results_root', lambda: results)
    monkeypatch.setattr(engine.psutil.Process, 'children', lambda self, recursive=True: [], raising=False)
    monkeypatch.setattr(engine.psutil.Process, 'open_files', lambda self: [SimpleNamespace(path=str(run / 'result.json'))], raising=False)
    engine._pid_file(name).write_text(json.dumps({'pid': 1234, 'create_time': 50, **proof}))
    with pytest.raises(HTTPException) as caught:
        engine._assert_result_deletable(run)
    assert caught.value.status_code == 409
    saved = json.loads(engine._pid_file(name).read_text())
    assert kernel.identity_fields(saved) == proof
    assert str(run) in saved['owned_results']


def test_shared_sidecar_and_signal_survive_clock_shift(proof, monkeypatch, tmp_path):
    """Exact signalling rechecks the immutable proof after pidfd setup and persists it intact."""
    before = lifecycle.ProcessIdentity(123, 50, **proof)
    after = lifecycle.ProcessIdentity(123, 54, **proof)
    assert lifecycle.identities_match(before, after)
    assert not lifecycle.identities_match(before, lifecycle.ProcessIdentity(123, 50, BOOT, 999))
    path = tmp_path / 'worker.pid'
    lifecycle.write_process_identity(path, before)
    assert asdict(lifecycle.read_process_identity(path)) == asdict(before)
    calls = []
    monkeypatch.setattr(lifecycle, 'process_identity', lambda _pid: after)
    monkeypatch.setattr(lifecycle.os, 'pidfd_open', None)
    monkeypatch.setattr(lifecycle.psutil, 'Process', lambda pid: SimpleNamespace(create_time=lambda: 54, send_signal=calls.append))
    assert lifecycle.signal_exact_process(before, 15)
    assert calls == [15]


@pytest.mark.parametrize('module_name', [
    'backend.optimize.optimize_autostart',
    'backend.backtest.backtest_autostart',
])
def test_autostart_claims_keep_proof_and_uncertain_capacity(proof, monkeypatch, tmp_path, module_name):
    """Clock changes keep published capacity; inaccessible proofs never free a live slot."""
    import importlib
    module = importlib.import_module(module_name)
    monkeypatch.setattr(module, 'PBGDIR', tmp_path)
    process = SimpleNamespace(pid=123, create_time=lambda: 54, cmdline=lambda: ['runner', 'snapshot'])
    monkeypatch.setattr(module.psutil, 'Process', lambda _pid: process)
    pending = {'state': 'pending', 'version': 'v9', 'job_id': 'job',
               'claimed_at': module.time.time(), 'owner_pid': 123, 'owner_create_time': 50,
               **{'owner_' + key: value for key, value in proof.items()}}
    module._state_root().mkdir(parents=True)
    module._state_path().write_text(json.dumps(pending if module_name.endswith('.optimize_autostart') else [pending]))
    if module_name.endswith('.optimize_autostart'):
        module.publish_autostart_process('v9', 'job', 123, 50, ['runner', 'snapshot'], identity=proof)
        saved = module._read_state()
    else:
        monkeypatch.setattr(module, '_managed_processes', lambda: {})
        module.publish_backtest_process('v9', 'job', 123, 50, ['runner', 'snapshot'], identity=proof)
        saved = module._read_claims()[0]
    assert kernel.identity_fields(saved) == proof
    assert module._claim_is_active(saved)
    monkeypatch.setattr(kernel, 'kernel_identity', lambda _pid: (_ for _ in ()).throw(PermissionError()))
    assert module._claim_is_active(saved)


def test_dash_uncertainty_preserves_registry_and_artifacts(local_optimizer, proof, monkeypatch):
    """Recovery and explicit stop retain an uncertain Dash session without deleting its files."""
    from test_optimize_v8_api import _dash_record
    engine, _, _, _, _ = local_optimizer
    monkeypatch.setattr(engine, '_dash_sessions', {})
    monkeypatch.setattr(engine, '_dash_pending_sessions', {})
    session = 'a' * 12
    record = _dash_record(session, 1234, 50)
    record.update(proof)
    record.update({'owner_' + key: value for key, value in proof.items()})
    record['stage_root'] = str(engine._dash_cache_root() / session)
    record['command'][4] = str(Path(record['stage_root']) / 'runs')
    record['command_markers'] = record['command'][1:]
    stage = Path(record['stage_root'])
    stage.mkdir(parents=True)
    engine._write_dash_registry_unlocked({session: record})
    monkeypatch.setattr(kernel, 'kernel_identity', lambda _pid: (_ for _ in ()).throw(PermissionError()))
    engine._recover_dash_registry()
    assert session in engine._read_dash_registry()
    assert stage.exists()
    monkeypatch.setattr(engine, '_dash_admission_open', True)
    monkeypatch.setattr(engine, '_reap_dash_sessions', lambda: None)
    engine._reserve_dash_launch('b' * 12)
    assert 'b' * 12 in engine._dash_pending_sessions
    monkeypatch.setattr(engine.psutil.Process, 'cmdline', lambda self: record['command'])
    engine._dash_sessions[session] = record
    with pytest.raises(HTTPException) as caught:
        engine._stop_dash_session(session)
    assert caught.value.status_code == 409
    assert session in engine._read_dash_registry()
    assert engine._dash_sessions[session] is record
    assert stage.exists()


@pytest.mark.parametrize('delta', [1, 4, -2])
def test_backtest_v9_recovery_and_delete_guard(proof, monkeypatch, tmp_path, delta):
    """PB9 restart recovery retains modern ownership and blocks deletion after a clock jump."""
    from api import backtest_v9 as backtest
    monkeypatch.setattr(backtest, 'PBGDIR', tmp_path)
    job = '11111111-1111-4111-8111-111111111111'
    record = {'pid': 123, 'create_time': 50, **proof}
    command = ['python', 'runner']
    backtest._write(backtest._job_path(job), {'launch_command': command})
    backtest._write(backtest._job_path(job, '.pid.json'), record)
    process = SimpleNamespace(create_time=lambda: 50 + delta, cmdline=lambda: command,
                              cwd=lambda: str(backtest._working_dir(job)), status=lambda: 'running')
    monkeypatch.setattr(backtest.psutil, 'Process', lambda _pid: process)
    assert backtest._job_status(job) == ('running', record)
    with pytest.raises(HTTPException) as caught:
        backtest._remove_job_files(job)
    assert caught.value.status_code == 409
    assert backtest._job_path(job, '.pid.json').exists()


def test_backtest_v8_status_proof_round_trip(proof, monkeypatch, tmp_path):
    """The legacy PB8 API reader preserves kernel proof before checking command identity."""
    from api import backtest_v8 as backtest
    monkeypatch.setattr(backtest, 'PBGDIR', tmp_path)
    monkeypatch.setattr(backtest, '_queue_dir', lambda: tmp_path / 'queue')
    record = {'pid': 123, 'create_time': 50, **proof}
    pid_file = backtest._pid_file('job')
    pid_file.parent.mkdir(parents=True, exist_ok=True)
    pid_file.write_text(json.dumps(record))
    command = [str(tmp_path / 'pb8_backtest_runner.py'), 'backtest', str(backtest._snapshot_file('job').resolve())]
    monkeypatch.setattr(backtest.psutil, 'Process', lambda _pid: SimpleNamespace(cmdline=lambda: command, create_time=lambda: 54))
    assert backtest._read_process_record('job') == record
    assert backtest._process_matches('job', record)


@pytest.mark.parametrize('value', [{'boot_id': BOOT}, {'boot_id': None, 'start_ticks': None},
                                  {'boot_id': BOOT, 'start_ticks': True}])
def test_invalid_sidecars_cannot_be_treated_as_missing(tmp_path, value):
    """Corrupt modern proof must not authorize legacy sidecar adoption or replacement."""
    pid_file = tmp_path / 'worker.pid'
    lifecycle.identity_path(pid_file).write_text(json.dumps({'pid': 123, 'create_time': 50, **value}))
    with pytest.raises(lifecycle.ExactProcessSignalError):
        lifecycle.read_process_identity(pid_file)


def test_unreadable_shared_identity_is_not_process_exit(proof, monkeypatch):
    """Process lookup errors and unreadable kernel metadata have distinct lifecycle outcomes."""
    monkeypatch.setattr(lifecycle.psutil, 'Process', lambda _pid: SimpleNamespace(create_time=lambda: 50))
    monkeypatch.setattr(kernel, 'kernel_identity', lambda _pid: (_ for _ in ()).throw(PermissionError()))
    with pytest.raises(lifecycle.ExactProcessSignalError):
        lifecycle.process_identity(123)


def test_child_proof_rejects_reparented_or_reused_pid(monkeypatch):
    """A child disappearing between enumeration and capture cannot authorize an unrelated PID."""
    monkeypatch.setattr(kernel, 'kernel_identity', lambda pid, **kwargs: {'boot_id': BOOT, 'start_ticks': 5, 'ppid': 999})
    with pytest.raises(ProcessLookupError):
        kernel.capture_child_identity(123, 20)


@pytest.mark.parametrize('failure', ['clock', 'permission'])
def test_backtest_v9_uncertain_owner_stays_visible_and_blocks_stop(monkeypatch, tmp_path, failure):
    """Uncertain legacy or unreadable records retain capacity and cannot reach process control."""
    from api import backtest_v9 as backtest
    monkeypatch.setattr(backtest, 'PBGDIR', tmp_path)
    job = BOOT
    record = {'pid': 123, 'create_time': 50}
    command = ['python', 'runner']
    backtest._write(backtest._job_path(job), {'launch_command': command})
    backtest._write(backtest._job_path(job, '.pid.json'), record)
    def process(_pid):
        """No live process inspection or signalling is permitted."""
        if failure == 'permission':
            raise psutil.AccessDenied(123)
        return SimpleNamespace(create_time=lambda: 54, cmdline=lambda: command,
                               cwd=lambda: str(backtest._working_dir(job)), status=lambda: 'running')
    monkeypatch.setattr(backtest.psutil, 'Process', process)
    assert backtest._job_status(job) == ('running', record)
    with pytest.raises(HTTPException) as caught:
        backtest._stop(job)
    assert caught.value.status_code == 409
    assert json.loads(backtest._job_path(job, '.pid.json').read_text()) == record
