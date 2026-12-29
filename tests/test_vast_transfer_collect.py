"""Regression coverage for verified Vast result-snapshot accounting."""

import hashlib
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import io
import json
from pathlib import Path
import tarfile
import threading
from types import SimpleNamespace

import pytest

from backend.vast import vast_transfer
from backend.vast.vast_provider import VastError


@pytest.mark.parametrize('protocol', [3, 4, 5])
@pytest.mark.parametrize('valid', [False, True])
def test_calibration_start_transfers_only_valid_supported_plans(monkeypatch, protocol, valid):
    """Exercise real start dispatch for fixed and configurable calibration plans."""
    from backend.vast.vast_calibration import configurable_calibration_plan
    plan = configurable_calibration_plan(4096, 4096, 8192, .10, 300, 600,
                                         protocol=5 if protocol == 5 else 4)
    if protocol == 3:
        plan.update(protocol=3, max_population=131072)
        plan.pop('case_timeout_seconds')
    if not valid:
        plan['vram_reserve_ratio'] = .14
    connection = object.__new__(vast_transfer.WorkerConnection)
    connection.identifier = 'a' * 32
    connection.remote_root = '/work/pbgui/jobs/' + connection.identifier
    connection.store = SimpleNamespace(read=lambda _id, *names: (
        {'files': []} if names else {'kind': 'calibration', 'calibration_plan': plan,
                                    'runtime': 'pb9' if protocol == 5 else 'pb8'}))
    monkeypatch.setattr('backend.vast.vast_market_cache.stage_public_markets', lambda _connection: None)
    monkeypatch.setattr('backend.vast.vast_inception.stage_inception', lambda _connection: None)
    connection.proxy_budget_command = lambda: None
    payloads, commands = [], []
    def command(text, *, stdin=None, **_kwargs):
        """Capture only temporary protocol payloads; perform no SSH operations."""
        commands.append(text)
        if stdin is not None:
            payloads.append(json.load(stdin))
    connection.command = command
    if valid:
        connection.start()
        assert payloads == [plan]
        assert sum('nohup ' in text for text in commands) == 1
    else:
        with pytest.raises(VastError, match='Invalid GPU calibration plan'):
            connection.start()
        assert payloads == [] and commands == []


@pytest.mark.parametrize('outcome,payload', [
    ('interrupted', b'go'),
    ('checksum', b'bad!'),
    ('verified', b'good'),
])
def test_collect_counts_only_verified_downloads(tmp_path, monkeypatch, outcome, payload):
    """Failed and corrupt snapshots preserve the prior result and quota."""
    identifier = 'a' * 32
    state = {'downloaded_bytes': 5}

    def update(_identifier, **changes):
        """Track snapshot quota and completion updates in memory."""
        state.update(changes)

    connection = object.__new__(vast_transfer.WorkerConnection)
    connection.identifier = identifier
    connection.directory = tmp_path
    connection.remote_root = '/work/pbgui/jobs/' + identifier
    connection.store = SimpleNamespace(read=lambda _identifier, *_args: dict(state), update=update)
    connection.operation = lambda _action, **_kwargs: {
        'bytes': 4, 'sha256': hashlib.sha256(b'good').hexdigest()}

    def command(_command, *, stdout, **_kwargs):
        """Simulate one complete, corrupt or interrupted network download."""
        stdout.write(payload)
        if outcome == 'interrupted':
            raise VastError('SSH connection interrupted')

    connection.command = command
    extracted = tmp_path / 'extracted'
    def extract(*_args, check=None, merge=False):
        """Verify extraction receives the same remaining collection deadline."""
        assert 0 < check() <= 30
        assert merge is False
        return extracted
    monkeypatch.setattr(vast_transfer, 'extract_results', extract)
    destination = tmp_path / 'partial.tar.gz'
    destination.write_bytes(b'old')

    if outcome == 'verified':
        assert connection.collect(final=False, timeout=30) == extracted
        assert destination.read_bytes() == b'good'
        assert state['downloaded_bytes'] == 9
        assert state['last_backup_at'] > 0
    else:
        with pytest.raises(VastError):
            connection.collect(final=False, timeout=30)


@pytest.mark.parametrize('available,allowed', [(4, True), (3, False), (0, False)])
def test_manual_snapshot_volume_preserves_final_transfer_reserve(tmp_path, monkeypatch, available, allowed):
    """The entire new archive must fit below the cumulative partial allowance."""
    from backend.vast.vast_snapshot import work_boundary
    state = {'downloaded_bytes': 1024**3 - available}
    connection = object.__new__(vast_transfer.WorkerConnection)
    connection.identifier, connection.directory = 'a'*32, tmp_path
    connection.remote_root = '/work/pbgui/jobs/' + connection.identifier
    connection.store = SimpleNamespace(read=lambda _id, *_args: dict(state),
        update=lambda _id, **changes: state.update(changes))
    connection.operation = lambda *_args, **_kwargs: {'bytes': 4,
        'sha256': hashlib.sha256(b'good').hexdigest()}
    downloads = []
    def download(_command, *, stdout, **_kwargs):
        """Download only the synthetic archive payload."""
        downloads.append(True)
        stdout.write(b'good')
    connection.command = download
    monkeypatch.setattr(vast_transfer, 'extract_results', lambda *_args, **_kwargs: tmp_path / 'extracted')
    with work_boundary(lambda: 30):
        if allowed:
            connection.collect(False, timeout=30)
            assert state['downloaded_bytes'] == 1024**3
        else:
            with pytest.raises(VastError, match='allowance'):
                connection.collect(False, timeout=30)
            assert not downloads


@pytest.mark.parametrize('phase', ['quota', 'backup'])
@pytest.mark.parametrize('interruption', ['deadline', 'shutdown'])
def test_manual_transfer_state_wait_obeys_budget_and_shutdown(tmp_path, monkeypatch, phase, interruption):
    """Neither transport metadata write may strand a manual owner on .state-lock."""
    from backend.core.file_lock import advisory_file_lock
    from backend.vast.vast_jobs import JobStore, write_json
    from backend.vast.vast_snapshot import work_boundary
    from backend.vast import vast_collect
    identifier = 'a' * 32
    directory = tmp_path / 'cloud/jobs' / identifier
    directory.mkdir(parents=True)
    store = JobStore(tmp_path / 'cloud')
    write_json(directory / 'state.json', dict(id=identifier, status='running', downloaded_bytes=0))
    write_json(directory / 'control.json', dict(stop=False, cleanup=False))
    archive = io.BytesIO()
    manifest = json.dumps({'files': []}).encode()
    with tarfile.open(fileobj=archive, mode='w:gz') as writer:
        entry = tarfile.TarInfo('manifest.json')
        entry.size = len(manifest)
        writer.addfile(entry, io.BytesIO(manifest))
    payload = archive.getvalue()
    destination = directory / 'partial.tar.gz'
    destination.write_bytes(b'previous verified archive')
    begin, held, release, attempted, expired = (threading.Event() for _ in range(5))
    def holder():
        """Keep the real legacy state lock until the test explicitly releases it."""
        if begin.wait(3):
            with advisory_file_lock(directory / '.state-lock'):
                held.set()
                release.wait(5)
    def block_state():
        """Install contention at the chosen metadata boundary."""
        begin.set()
        assert held.wait(2)
    original_lock = vast_transfer.bounded_lock
    @contextmanager
    def tracked_lock(target, **kwargs):
        """Observe the production bounded state acquisition, not an implementation mock."""
        if Path(target).name == '.state-lock':
            attempted.set()
        with original_lock(target, **kwargs):
            yield
    monkeypatch.setattr(vast_transfer, 'bounded_lock', tracked_lock)
    connection = object.__new__(vast_transfer.WorkerConnection)
    connection.store, connection.identifier, connection.directory = store, identifier, directory
    connection.remote_root = '/work/pbgui/jobs/' + identifier
    connection.operation = lambda *_args, **_kwargs: dict(bytes=len(payload), sha256=hashlib.sha256(payload).hexdigest())
    def download(_command, *, stdout, **_kwargs):
        """Write only the valid in-memory archive; never start SSH."""
        stdout.write(payload)
        if phase == 'quota':
            block_state()
    connection.command = download
    original_extract = vast_transfer.extract_results
    def extract(*args, **kwargs):
        """Reach the second state write only after real local verification/extraction."""
        result = original_extract(*args, **kwargs)
        if phase == 'backup':
            block_state()
        return result
    monkeypatch.setattr(vast_transfer, 'extract_results', extract)
    def collect():
        """Use the real API owner and a controllably expiring cooperative allowance."""
        with vast_collect.owned_work() as cancel:
            def remaining():
                """Represent the same cancellation and deadline contract as manual Collect."""
                if cancel.is_set():
                    raise VastError('Pareto collection cancelled during API shutdown', 409)
                if expired.is_set():
                    raise VastError('Pareto collection timed out', 409)
                return 30
            with work_boundary(remaining):
                return connection.collect(False, timeout=30)
    thread = threading.Thread(target=holder)
    vast_collect.startup()
    thread.start()
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            future = pool.submit(collect)
            try:
                assert held.wait(2) and attempted.wait(2)
                if interruption == 'deadline':
                    expired.set()
                    shutdown = None
                else:
                    shutdown = pool.submit(asyncio.run, vast_collect.shutdown())
                with pytest.raises(VastError, match='timed out|shutdown') as error:
                    future.result(timeout=2)
                assert error.value.status == 409
                if shutdown is not None:
                    shutdown.result(timeout=2)
                assert thread.is_alive() and not release.is_set()
                assert not vast_collect._ACTIVE
                state = store.read(identifier)
                assert state['status'] == 'running'
                assert state['downloaded_bytes'] == (0 if phase == 'quota' else len(payload))
                assert 'last_backup_at' not in state and not state.get('final_collected')
                assert store.read(identifier, 'control.json') == dict(stop=False, cleanup=False)
                assert destination.read_bytes() == (b'previous verified archive' if phase == 'quota' else payload)
            finally:
                release.set()
    finally:
        release.set()
        thread.join(3)
        vast_collect.startup()
def test_partial_snapshot_skips_existing_pareto_files(tmp_path, monkeypatch):
    """The worker omits content-addressed Pareto files the controller already has."""
    from setup.vast_gpu_benchmark import cloud_worker
    monkeypatch.setattr(cloud_worker, 'ROOT', tmp_path)
    monkeypatch.setattr(cloud_worker, 'GUARD_ROOT', tmp_path)
    pareto = tmp_path / 'output' / 'optimize_results' / 'run' / 'pareto'
    pareto.mkdir(parents=True)
    for name in ('a.json', 'b.json', 'c.json'):
        (pareto / name).write_text('{}')
    (tmp_path / 'partial-skip.json').write_text(json.dumps({'skip': ['a.json']}))
    assert cloud_worker.snapshot(False)['final'] is False
    with tarfile.open(tmp_path / 'partial.tar.gz', 'r:gz') as archive:
        manifest = json.loads(archive.extractfile('manifest.json').read())
    pareto_paths = {entry['path'] for entry in manifest['files'] if '/pareto/' in entry['path']}
    assert pareto_paths == {'optimize_results/run/pareto/b.json', 'optimize_results/run/pareto/c.json'}


def test_native_final_snapshot_roundtrips_launch_and_session_metadata(worker_image_imports, tmp_path, monkeypatch):
    """The actual worker archive passes the shared importer with native provenance intact."""
    from setup.vast_gpu_benchmark import cloud_worker
    from backend.pb9.pb9_optimize_options import OPTIONS_FILENAME
    monkeypatch.setattr(cloud_worker, 'ROOT', tmp_path)
    monkeypatch.setenv('PBGUI_WORKER_RUNTIME', 'pb9')
    folder = tmp_path/'input'; folder.mkdir()
    (folder/'launch_options.json').write_text(json.dumps({'scenarios':['train']}))
    result = tmp_path/'output/optimize_results/run'
    (result/'pareto').mkdir(parents=True)
    (result/'pareto/one.json').write_text('{}')
    (result/'all_results.bin').write_bytes(b'fixture')
    (result/'checkpoint.pkl').write_bytes(b'fixture checkpoint; never unpickled')
    (result/'session.json').write_text('{"preparation":{"report":{"kind":"prepared-inputs"}}}')
    (result/'search.json').write_text('{"seed":42}')
    (tmp_path/'finished.json').write_text('{"exit_code":0}')
    cloud_worker.snapshot(True)
    extracted = vast_transfer.extract_results(tmp_path/'final.tar.gz', tmp_path, 'native')
    restored = extracted/'optimize_results/run'
    assert json.loads((restored/OPTIONS_FILENAME).read_text())['scenarios'] == ['train']
    assert (restored/'session.json').read_bytes() == (result/'session.json').read_bytes()
    assert (restored/'search.json').read_bytes() == (result/'search.json').read_bytes()


def test_partial_collect_sends_skip_request_and_merges(tmp_path, monkeypatch):
    """Partial collection skips already-verified Pareto files and merges the delta."""
    from backend.vast.vast_snapshot import work_boundary
    monkeypatch.setattr('backend.vast.vast_worker_capabilities.supports', lambda image, feature: True)
    identifier = 'a' * 32
    state = {'downloaded_bytes': 0}
    connection = object.__new__(vast_transfer.WorkerConnection)
    connection.identifier, connection.directory, connection.remote_root = identifier, tmp_path, '/work/pbgui/jobs/' + identifier
    connection.store = SimpleNamespace(read=lambda _id, *_args: dict(state),
        update=lambda _id, **changes: state.update(changes))
    existing = tmp_path / 'partial-results' / 'optimize_results' / 'run' / 'pareto'
    existing.mkdir(parents=True)
    (existing / 'old.json').write_text('{}')
    connection.operation = lambda *_args, **_kwargs: {'bytes': 4,
        'sha256': hashlib.sha256(b'good').hexdigest()}
    sent, downloads = {}, []
    def command(cmd, *, stdin=None, stdout=None, **_kwargs):
        if 'partial-skip.json' in cmd:
            sent['skip'] = json.loads(stdin.read())['skip']
        else:
            downloads.append(True)
            stdout.write(b'good')
    connection.command = command
    seen = {}
    def extract(_destination, _directory, name, *, check, merge=False):
        seen['merge'] = merge
        return tmp_path / (name + '-results')
    monkeypatch.setattr(vast_transfer, 'extract_results', extract)
    with work_boundary(lambda: 30):
        connection.collect(False, timeout=30)
    assert sent['skip'] == ['old.json']
    assert seen['merge'] is True
    assert downloads


def test_final_collection_ignores_partial_quota(tmp_path, monkeypatch):
    """The final collection bypasses the 1 GiB partial allowance gate."""
    from backend.vast.vast_snapshot import work_boundary
    state = {'downloaded_bytes': 1024**3 + 100}
    connection = object.__new__(vast_transfer.WorkerConnection)
    connection.identifier, connection.directory = 'a'*32, tmp_path
    connection.remote_root = '/work/pbgui/jobs/' + connection.identifier
    connection.store = SimpleNamespace(read=lambda _id, *_args: dict(state),
        update=lambda _id, **changes: state.update(changes))
    connection.operation = lambda *_args, **_kwargs: {'bytes': 4,
        'sha256': hashlib.sha256(b'good').hexdigest()}
    downloads = []
    def command(cmd, *, stdin=None, stdout=None, **_kwargs):
        if 'partial-skip.json' not in cmd:
            downloads.append(True)
            stdout.write(b'good')
    connection.command = command
    monkeypatch.setattr(vast_transfer, 'extract_results', lambda *_args, **_kwargs: tmp_path / 'extracted')
    with work_boundary(lambda: 30):
        connection.collect(False, timeout=30, ignore_quota=True)
    assert downloads
    assert state['downloaded_bytes'] == 1024**3 + 104


def test_legacy_worker_keeps_full_snapshot_without_delta_capability(tmp_path, monkeypatch):
    """A source-only worker change must never enable skip/merge for a published old image."""
    connection = object.__new__(vast_transfer.WorkerConnection)
    connection.identifier, connection.directory = 'a' * 32, tmp_path
    state = {'downloaded_bytes': 0}
    connection.store = SimpleNamespace(read=lambda *_args: dict(state),
                                       update=lambda _id, **changes: state.update(changes))
    existing = tmp_path / 'partial-results/optimize_results/run/pareto'
    existing.mkdir(parents=True)
    (existing / 'old.json').write_text('{}')
    connection.operation = lambda *_args, **kwargs: {'bytes': 4, 'sha256': hashlib.sha256(b'good').hexdigest()}
    def download(_command, *, stdout, **kwargs):
        stdout.write(b'good')
    connection.command = download
    connection.remote_root = '/work/pbgui/jobs/' + connection.identifier
    def reject_delta(*args):
        raise AssertionError('Old image must not receive a delta request')
    connection._request_pareto_delta = reject_delta
    def extract(*args, merge=False, **kwargs):
        assert merge is False
        return tmp_path / 'extracted'
    monkeypatch.setattr(vast_transfer, 'extract_results', extract)
    connection.collect(False, timeout=30)
