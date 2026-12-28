"""Offline timed upload recovery tests without SSH, rental changes or real sleeps."""
from types import SimpleNamespace

import pytest

from backend.vast import vast_job_runner as runner
from backend.vast.vast_jobs import JobStore, IMAGE, REVISION, digest, write_json
from backend.vast.vast_provider import VastError
from backend.pb8.pb8_config import PB8RuntimeBusyError


class UploadFinished(BaseException):
    """Stop a simulated runner when it advances beyond input transfer."""


@pytest.fixture
def recovery(tmp_path, monkeypatch):
    """Provide a healthy worker with an old setup timer and a fake wall clock."""
    store = JobStore(tmp_path / 'vast')
    identifier = 'a' * 32
    folder = store.root / 'jobs' / identifier
    folder.mkdir(parents=True)
    (folder / 'input.tar.gz').write_bytes(b'test input')
    write_json(folder / 'state.json', dict(id=identifier, status='uploading', rental_state='active',
        worker_ready=True, setup_started_at=1, upload_attempts=2))
    write_json(folder / 'control.json', dict(stop=False, cleanup=False))
    write_json(folder / 'intent.json', dict(id=identifier, image=IMAGE, pb8_revision=REVISION,
        label='pbgui-vast-' + identifier, offer={'id': 7}, accepted_at=1, deadline=5000,
        budget_usd=1, bundle_sha256=digest(folder / 'input.tar.gz')))
    clock = [1000.0]
    sleeps = []

    def sleep(seconds):
        """Advance fake time while asserting cancellation is checked frequently."""
        assert 0 < seconds <= 5
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(runner, 'time', SimpleNamespace(time=lambda: clock[0], sleep=sleep))
    monkeypatch.setattr(runner, 'VastCredentialStore', lambda _: SimpleNamespace(secrets=lambda: {'api_key': 'fake'}))
    monkeypatch.setattr(runner, 'VastClient', lambda _: object())
    monkeypatch.setattr(runner, 'owned_instance', lambda *a: {'id': 7, 'actual_status': 'running'})
    return store, identifier, clock, sleeps


def connection(monkeypatch, upload):
    """Stub transport and stop before running the optimizer."""
    def operation(*args, **kwargs):
        """Successful upload must lead to optimizer status, not another transfer."""
        raise UploadFinished()
    monkeypatch.setattr(runner, 'WorkerConnection', lambda *a, **kw: SimpleNamespace(
        bootstrap=lambda client: None, upload=upload, operation=operation,
        verify_upload_input=lambda *args, **kwargs: None))


@pytest.mark.parametrize('lease_stop', [False, True])
@pytest.mark.parametrize('started', [False, True])
def test_stop_at_upload_completion_is_collected_before_optimizer_start(recovery, monkeypatch, lease_stop, started):
    """Fresh job/lease control wins even when Stop arrives as upload returns."""
    store, identifier, _, _ = recovery
    lease_id = 'b' * 32 if lease_stop else None
    if lease_id:
        store.publish(dict(store.read(identifier), id=lease_id), intent=store.read(identifier, 'intent.json'))
        intent = store.read(lease_id, 'intent.json')
        intent.update(id=lease_id, label='pbgui-vast-' + lease_id)
        write_json(store.directory(lease_id) / 'intent.json', intent)
    calls = []
    def upload(timeout):
        """Only mutate an isolated temporary control file at the transport boundary."""
        store.control(lease_id or identifier, 'stop')
    def collect(_connection, _store, selected, _intent, **kwargs):
        """Only an already-started optimizer needs result collection."""
        calls.append((selected, kwargs.get('lease_id')))
        return True
    def status(name, **kwargs):
        """Inspect startup without ever starting an optimizer."""
        assert name == 'status'
        return {'started': started}
    monkeypatch.setattr(runner, 'WorkerConnection', lambda *args, **kwargs: SimpleNamespace(
        bootstrap=lambda client: None, upload=upload, operation=status,
        verify_upload_input=lambda *args, **kwargs: None))
    monkeypatch.setattr(runner, 'stop_and_collect', collect)
    runner.run_loop(store, identifier, lease_id=lease_id)
    assert calls == ([(identifier, lease_id)] if started else [])
    if not started:
        assert store.read(identifier)['status'] == 'cancelled'
        assert (store.directory(identifier) / 'input.tar.gz').exists()
        assert store.read(identifier, 'control.json')['cleanup'] == (not lease_stop)
    assert store.read(identifier, 'control.json')['stop']


def test_retries_for_minutes_then_succeeds_despite_old_setup_timer(recovery, monkeypatch):
    """Repeated early SSH timeouts no longer spend a two-attempt quota."""
    store, identifier, clock, sleeps = recovery
    calls = []

    def upload(timeout):
        """Fail ten times without sending data, then recover."""
        calls.append(clock[0])
        assert timeout > 180
        if len(calls) <= 10:
            raise VastError('SSH worker operation failed: connection timed out')

    connection(monkeypatch, upload)
    with pytest.raises(UploadFinished):
        runner.run_loop(store, identifier)
    assert len(calls) == 11
    assert calls[1] - calls[0] == 15
    assert calls[2] - calls[1] == 30
    assert calls[-1] - calls[0] >= 8 * 60
    state = store.read(identifier)
    assert state['uploaded'] and state['upload_attempts'] == 13
    assert state['upload_retry_at'] is None and state['error'] is None
    assert not store.read(identifier, 'control.json')['cleanup']


def test_no_progress_eventually_fails_after_full_recovery_window(recovery, monkeypatch):
    """A dead connection receives fifteen minutes but cannot retry forever."""
    store, identifier, clock, _ = recovery

    def upload(timeout):
        """Simulate immediate connection refusal on every attempt."""
        raise VastError('SSH worker operation failed: connection refused')

    connection(monkeypatch, upload)
    runner.run_loop(store, identifier)
    assert clock[0] >= 1900
    assert '15 minutes' in store.read(identifier)['error']
    assert 'connection refused' in store.read(identifier)['error']
    assert store.read(identifier)['status'] == 'failed'
    assert store.read(identifier, 'control.json')['cleanup']



def test_generic_rsync_exit_255_uses_bounded_recovery(recovery):
    """An unclassified rsync transport failure must not fail a paid test immediately."""
    store, identifier, clock, _ = recovery
    error = VastError('Rsync file synchronization failed: remote rsync or SSH operation failed '
                      '(exit 255); partial files retained', 502)
    runner.schedule_upload_retry(store, identifier, error, 5000)
    state = store.read(identifier)
    assert state['status'] == 'uploading'
    assert state['upload_retry_at'] == clock[0] + 15
    assert state['upload_use_relay']
    runner.schedule_upload_retry(store, identifier, error, 5000)
    assert not store.read(identifier)['upload_use_relay']
    assert state['upload_progress']['stage'] == 'reconnecting'

def test_new_transfer_progress_renews_recovery_window(recovery):
    """Growing partial data earns recovery time; repeated same bytes do not."""
    store, identifier, clock, _ = recovery
    error = VastError('Rsync file synchronization failed: connection interrupted (exit 255); partial files retained')
    runner.schedule_upload_retry(store, identifier, error, 5000)
    clock[0] += 890
    store.update(identifier, upload_progress={'transferred_bytes': 1024, 'total': 4096})
    runner.schedule_upload_retry(store, identifier, error, 5000)
    assert store.read(identifier)['upload_recovery_since'] == clock[0]
    clock[0] += 890
    runner.schedule_upload_retry(store, identifier, error, 5000)
    clock[0] += 11
    with pytest.raises(VastError, match='15 minutes'):
        runner.schedule_upload_retry(store, identifier, error, 5000)


def test_local_pb8_update_lock_retries_without_discarding_upload(recovery):
    """A temporary local PB8 update lock cannot fail an otherwise resumable cloud upload."""
    store, identifier, clock, _ = recovery
    store.update(identifier, upload_progress={"transferred_bytes": 137_000_000, "total": 2_400_000_000})

    runner.schedule_upload_retry(
        store, identifier, PB8RuntimeBusyError("PB8 is being installed or updated"), 5000
    )

    state = store.read(identifier)
    assert state["status"] == "uploading"
    assert state["upload_retry_bytes"] == 137_000_000
    assert state["upload_retry_at"] == clock[0] + 15
    assert "retrying" in state["error"]


def test_retry_state_survives_controller_restart(recovery):
    """Reading persisted state cannot reset an already exhausted retry window."""
    store, identifier, clock, _ = recovery
    error = VastError('SSH worker operation failed: connection reset by peer')
    runner.schedule_upload_retry(store, identifier, error, 5000)
    clock[0] += 901
    with pytest.raises(VastError, match='15 minutes'):
        runner.schedule_upload_retry(JobStore(store.root), identifier, error, 5000)


@pytest.mark.parametrize('message,status', [('Invalid rsync destination', 422),
    ('SSH worker operation failed: host identity verification failed', 502),
    ('SSH worker operation failed: remote disk full', 502), ('Input checksum mismatch', 502)])
def test_permanent_failures_do_not_retry(recovery, monkeypatch, message, status):
    """Waiting must not bypass identity, disk or integrity failures."""
    store, identifier, clock, sleeps = recovery

    def upload(timeout):
        """Emit one permanent upload failure."""
        raise VastError(message, status)

    connection(monkeypatch, upload)
    runner.run_loop(store, identifier)
    assert not sleeps
    assert store.read(identifier)['error'] == message
    assert store.read(identifier)['status'] == 'failed'


def test_stop_during_backoff_is_responsive(recovery, monkeypatch):
    """Stop remains effective within five seconds while awaiting another attempt."""
    store, identifier, clock, _ = recovery

    def upload(timeout):
        """Record a transient error before requesting cancellation."""
        raise VastError('SSH operation interrupted; reconnecting')

    def sleep(seconds):
        """The user presses stop during the first retry wait."""
        clock[0] += seconds
        store.control(identifier, 'stop')

    connection(monkeypatch, upload)
    monkeypatch.setattr(runner.time, 'sleep', sleep)
    runner.run_loop(store, identifier)
    assert clock[0] <= 1005
    assert store.read(identifier)['status'] == 'cancelled'


def test_rental_deadline_limits_recovery(recovery, monkeypatch):
    """Backoff cannot extend the paid rental or spend its collection reserve."""
    store, identifier, clock, _ = recovery
    intent = store.read(identifier, 'intent.json')
    intent['deadline'] = 1200
    write_json(store.directory(identifier) / 'intent.json', intent)

    def upload(timeout):
        """Keep failing close to the original rental deadline."""
        raise VastError('SSH worker operation failed: connection refused')

    connection(monkeypatch, upload)
    runner.run_loop(store, identifier)
    assert clock[0] <= 1020
    assert 'collection reserve' in store.read(identifier)['error']
    assert store.read(identifier, 'intent.json')['deadline'] == 1200


@pytest.mark.parametrize('host,port,accepted', [
    ('ssh2.vast.ai', '12345', True), ('ssh2.vast.ai.invalid', 22, False),
    ('ssh2.vast.ai', 65536, False), ('localhost', 22, False), ('ssh2.vast.ai', '-o', False)])
def test_relay_keeps_pinned_identity(recovery, host, port, accepted):
    """Relay fallback is constrained to provider endpoints and the original lease key."""
    from backend.vast.vast_transfer import WorkerConnection
    from backend.vast.vast_rsync import ssh_arguments
    store, identifier, _, _ = recovery
    row = dict(public_ipaddr='8.8.8.8', ports={'22/tcp': [{'HostPort': 22}]},
               ssh_host=host, ssh_port=port)
    conn = WorkerConnection(store, identifier, row)
    assert conn.use_upload_relay() is accepted
    assert conn.host == (host if accepted else '8.8.8.8')
    args = ssh_arguments(conn)
    assert 'StrictHostKeyChecking=yes' in args
    assert 'HostKeyAlias=pbgui-' + identifier in args
    assert args[-1] == ('12345' if accepted else '22')


def test_setup_uses_lease_relay_after_unreachable_route(recovery, monkeypatch):
    """A pre-upload SSH routing failure changes the next connection, never its host pin."""
    import subprocess
    import sys
    from backend.vast import vast_transfer
    from backend.vast.vast_rsync import ssh_arguments
    store, identifier, _, _ = recovery
    store.update(identifier, instance_id=23, worker_ready=False, status='provisioning')
    row = dict(id=23, public_ipaddr='8.8.8.8', ports={'22/tcp':[{'HostPort':22}]},
               ssh_host='ssh2.vast.ai', ssh_port=14222)
    direct = vast_transfer.WorkerConnection(store, identifier, row)
    direct._record_transport_failure('host identity verification failed')
    assert not store.read(identifier).get('ssh_relay_instance_id')
    popen = subprocess.Popen
    calls = []
    def fail_route(args, **kwargs):
        """Reproduce an unreachable direct SSH route without network I/O."""
        calls.append(args)
        return popen([sys.executable, '-c', 'import sys; sys.stderr.write("No route to host"); sys.exit(255)'], **kwargs)
    monkeypatch.setattr(vast_transfer.subprocess, 'Popen', fail_route)
    with pytest.raises(VastError, match='no route to host'):
        direct.command('true')
    assert len(calls) == 1
    relay = vast_transfer.WorkerConnection(store, identifier, row)
    assert (relay.host, relay.port) == ('ssh2.vast.ai', 14222)
    assert 'HostKeyAlias=pbgui-' + identifier in ssh_arguments(relay)
    assert 'StrictHostKeyChecking=yes' in ssh_arguments(relay)
    relay._record_transport_failure('connection refused')
    assert vast_transfer.WorkerConnection(store, identifier, row).host == '8.8.8.8'
