"""Local optimizer support evidence is precise, bounded and strictly read-only."""
import asyncio
import json
from pathlib import Path

import psutil
import pytest

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai.ai_support_tools import ChatSupportTools

OWNER = 'a' * 32
CHAT = 'b' * 32


@pytest.fixture(params=['v8', 'v9'])
def local_optimizer(request, tmp_path, monkeypatch):
    """Use the real shared engine and verifier with synthetic queue and process records."""
    from api import optimize_v8, optimize_v9
    engine = optimize_v8.engine if request.param == 'v8' else optimize_v9.engine
    monkeypatch.setattr(engine, 'PBGDIR', tmp_path)
    monkeypatch.setattr(engine, '_data_dir', lambda: tmp_path / 'data')
    monkeypatch.setattr(engine, '_log', lambda *args, **kwargs: None)
    filename = 'fixture-job'
    command = ['/env/python', *engine._runner_python_flags(),
               str(tmp_path / f'pb{request.param[1:]}_optimize_runner.py'), 'optimize',
               str(engine._state_file(filename)), str(engine._pid_file(filename)),
               str(engine._ready_file(filename)), 'CLI_SECRET', 'BOT_PATH_SECRET',
               str(engine._launch_config_file(filename)), str(engine._launch_options_file(filename))]

    def put(path, value):
        """Write fixture JSON only below tmp_path."""
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))

    put(engine._queue_file(filename), {'filename': filename, 'status_override': 'error',
                                     'config': {'password': 'CONFIG_SECRET'}})
    put(engine._pid_file(filename), {'pid': 1234, 'create_time': 50.0, 'api_key': 'PID_SECRET',
                                    'command_markers': ['ARGUMENT_SECRET'], 'owned_results': ['RESULT_PATH_SECRET']})
    put(engine._state_file(filename), {'returncode': 1, 'error': 'failure password=STATE_SECRET'})

    class Process:
        """Synthetic live optimizer; no real PID inspection or process control."""
        def __init__(self, pid):
            """Record only the fixture PID."""
            self.pid = pid

        def create_time(self):
            """Return the matching synthetic creation timestamp."""
            return 50.0

        def cmdline(self):
            """Return fixture arguments for individual predicate mutations."""
            return command

    monkeypatch.setattr(psutil, 'Process', Process)
    monkeypatch.setattr(engine, '_queue_status', lambda *_: pytest.fail('Support must not reconcile the queue'))
    monkeypatch.setattr(engine, '_terminate_process', lambda *_: pytest.fail('Support must never signal a PID'))
    service = AICapabilityService(tmp_path / 'capabilities')
    monkeypatch.setattr(service, '_runtime_fingerprints', lambda: {})
    service.support_tools = ChatSupportTools(service, tmp_path)
    return engine, filename, command, service, request.param


def test_native_support_dispatch_reads_live_process_without_mutation(local_optimizer):
    """Every native provider can inspect the actual verifier without exposing argv or secrets."""
    engine, filename, command, service, version = local_optimizer
    before = {p: p.read_bytes() for p in Path(engine.PBGDIR).joinpath('data').rglob('*') if p.is_file()}
    result = asyncio.run(service.dispatch(OWNER, CHAT, 'read_pbgui_support_evidence', {
        'tool': 'inspect_optimizer', 'path': filename, 'version': version}))
    assert result['read_only'] is True
    assert result['process_identity']['status'] == 'verified'
    assert all(result['process_identity']['checks'].values())
    assert result['process_identity']['command_arg_count'] == len(command)
    assert result['records']['queue']['status_override'] == 'error'
    assert result['records']['runner']['returncode'] == 1
    assert result['launch_ready']['present'] is False  # Normal after successful handshake.
    assert all(p.read_bytes() == content for p, content in before.items())
    assert {p for p in Path(engine.PBGDIR).joinpath('data').rglob('*') if p.is_file()} == set(before)
    encoded = json.dumps(result)
    for private in ['CLI_SECRET', 'BOT_PATH_SECRET', 'CONFIG_SECRET', 'PID_SECRET', 'STATE_SECRET',
                    'ARGUMENT_SECRET', 'RESULT_PATH_SECRET', str(engine.PBGDIR)]:
        assert private not in encoded
    assert engine._process_matches(filename, {'pid': 1234, 'create_time': 50.0})


@pytest.mark.parametrize(('index', 'reason'), [
    (1, 'runner_script_mismatch'), (2, 'operation_mismatch'), (3, 'state_file_mismatch'),
    (4, 'ownership_file_mismatch'), (5, 'ready_file_mismatch'),
    (8, 'config_file_mismatch'), (9, 'options_file_mismatch'),
])
def test_every_command_marker_has_a_specific_safe_reason(local_optimizer, index, reason):
    """A support verdict and the real ownership predicate use the same exact comparisons."""
    engine, filename, command, service, version = local_optimizer
    command[index + len(engine._runner_python_flags())] = 'UNTRUSTED_ARGUMENT_SECRET'
    result = service.support_tools.optimizer_evidence(OWNER, version, filename)
    assert result['process_identity']['reason'] == reason
    assert result['process_identity']['status'] == 'mismatch'
    assert engine._process_matches(filename, {'pid': 1234, 'create_time': 50.0}) is False
    assert 'UNTRUSTED_ARGUMENT_SECRET' not in json.dumps(result)


@pytest.mark.parametrize(('failure', 'reason'), [
    (psutil.AccessDenied(1234), 'process_access_denied'),
    (psutil.NoSuchProcess(1234), 'process_missing'),
    (psutil.ZombieProcess(1234), 'process_zombie'),
    (OSError('PRIVATE_ERROR'), 'process_read_failed'),
])
def test_probe_failures_remain_distinguishable(local_optimizer, monkeypatch, failure, reason):
    """Access denied and a dead process are different evidence; raw errors remain private."""
    engine, filename, _, service, version = local_optimizer
    def fail(_pid):
        """Simulate each psutil failure at the process boundary."""
        raise failure
    monkeypatch.setattr(psutil, 'Process', fail)
    result = service.support_tools.optimizer_evidence(OWNER, version, filename)
    assert result['process_identity']['reason'] == reason
    assert result['process_identity']['status'] == 'unavailable'
    assert engine._pid_file(filename).exists()
    assert 'PRIVATE_ERROR' not in json.dumps(result)


def test_retained_identity_survives_ownership_cleanup(local_optimizer):
    """Legacy timestamp uncertainty blocks cleanup and retains the original owner record."""
    from fastapi import HTTPException
    engine, filename, _, service, version = local_optimizer
    path = engine._pid_file(filename)
    path.write_text(json.dumps({'pid': 1234, 'create_time': 49.0}))
    before = path.read_bytes()
    with pytest.raises(HTTPException) as caught:
        engine._clear_stale_process_record(filename, {'pid': 1234, 'create_time': 49.0})
    assert caught.value.status_code == 409
    assert path.read_bytes() == before
    result = service.support_tools.optimizer_evidence(OWNER, version, filename)
    assert result['process_identity']['reason'] == 'legacy_identity_uncertain'
    assert result['process_identity']['status'] == 'unavailable'
    assert result['process_identity']['recorded_create_time'] == 49.0
    assert result['process_identity']['process_create_time'] == 50.0
    assert not engine._state_file(filename).with_suffix('.identity.json').exists()


def test_reconciliation_preserves_current_evidence_and_removes_orphans(local_optimizer, monkeypatch):
    """The startup artifact scan associates the diagnostic suffix with its real queue entry."""
    engine, filename, _, _, _ = local_optimizer
    identity = engine._state_file(filename).with_suffix('.identity.json')
    identity.write_text(json.dumps({'reason': 'operation_mismatch', 'observed_at': 1}))
    orphan = engine._state_file('orphan-job').with_suffix('.identity.json')
    orphan.write_text(json.dumps({'reason': 'process_missing'}))
    monkeypatch.setattr(engine, '_append_queue_log', lambda *_: None)
    engine._reconcile_queue_artifacts()
    assert identity.exists()
    assert not orphan.exists()


@pytest.mark.parametrize('name', ['../escape', '.', 'bad/name', 'bad\\name', 'bad\x00name'])
def test_diagnostic_identifiers_do_not_escape_managed_queue(local_optimizer, name):
    """A model cannot use the process evidence operation as an arbitrary file reader."""
    _, _, _, service, version = local_optimizer
    with pytest.raises(AICapabilityError):
        service.support_tools.optimizer_evidence(OWNER, version, name)


def test_other_owner_and_symlink_records_are_unavailable(local_optimizer, tmp_path):
    """Owner-bound records and symlink targets stay outside the read boundary."""
    engine, filename, _, service, version = local_optimizer
    path = engine._queue_file(filename)
    path.write_text(json.dumps({'owner': 'c' * 32, 'filename': filename}))
    with pytest.raises(AICapabilityError):
        service.support_tools.optimizer_evidence(OWNER, version, filename)
    path.unlink()
    target = tmp_path / 'outside.json'
    target.write_text('{"error":"PRIVATE_FILE"}')
    path.symlink_to(target)
    with pytest.raises(AICapabilityError):
        service.support_tools.optimizer_evidence(OWNER, version, filename)


def test_process_shape_and_python_flags_are_reported(local_optimizer):
    """Extra arguments and missing PB9 isolation flags fail the original strict predicate."""
    engine, filename, command, service, version = local_optimizer
    command.append('EXTRA_SECRET')
    result = service.support_tools.optimizer_evidence(OWNER, version, filename)
    assert result['process_identity']['reason'] == 'argument_count_mismatch'
    command.pop()
    if version == 'v9':
        command[1] = '-WRONG'
        assert service.support_tools.optimizer_evidence(OWNER, version, filename)['process_identity']['reason'] == 'python_flags_mismatch'


def test_inspection_requires_explicit_runtime(local_optimizer):
    """A PB9 support request must not silently fall back to the PB8 queue."""
    _, filename, _, service, _ = local_optimizer
    with pytest.raises(AICapabilityError, match='requires version'):
        asyncio.run(service.dispatch(OWNER, CHAT, 'read_pbgui_support_evidence', {
            'tool': 'inspect_optimizer', 'path': filename}))
