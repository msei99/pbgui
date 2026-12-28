"""Offline regressions for Vast issues 345, 350–353 and 361."""
import json
import shlex
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest
import msgpack
from fastapi import HTTPException

from api import vast
from backend.vast import vast_job_runner as runner
from backend.vast import vast_market_cache
from backend.vast.vast_jobs import IMAGE, REVISION, JobStore, write_json
from vast_direction_fixtures import complete_direction, direction_config
from vast_integrity_fixtures import freeze_test_proof
from backend.vast.vast_provider import VastError
from backend.vast.vast_queue import CloudQueue, worker_step
from backend.vast.vast_transfer import WorkerConnection


@pytest.fixture
def queue(tmp_path):
    """Provide one paid worker and one later-added job with temporary storage."""
    store = JobStore(tmp_path / 'vast')
    queue = CloudQueue(store)
    for identifier, state in [('a'*32, dict(kind='worker', status='idle', rental_state='active', workers=4,
            deadline=5000, deadline_protocol=2, transfer_reserved_used=.05, idle_since=1, idle_seconds=300)),
            ('b'*32, dict(status='ready', rental_state='none', workers=4, input_bytes=100))]:
        folder = store.root / 'jobs' / identifier
        folder.mkdir(parents=True)
        write_json(folder / 'state.json', dict(id=identifier, **state))
        write_json(folder / 'control.json', dict(stop=False, cleanup=False))
    write_json(store.directory('a'*32) / 'intent.json', dict(id='a'*32, image=IMAGE, pb8_revision=REVISION,
        accepted_at=0, deadline=5000,
        budget_usd=1, transfer_reserve_usd=.05, offer=dict(price_hour_usd=.5, download_gb_usd=0, upload_gb_usd=.02)))
    queue.update(worker_id='a'*32)
    return queue


@pytest.fixture
def reserve_queue(queue, monkeypatch):
    """Add a valid frozen GPU input only for transfer-reserve scheduling tests."""
    monkeypatch.setattr(time, 'time', lambda: 1000)
    write_json(queue.store.directory('b'*32) / 'input/optimize.json', complete_direction(direction_config()))
    freeze_test_proof(queue.store, 'b'*32)
    return queue


@pytest.mark.parametrize('protocol', [2, 3])
def test_reserve_rebalance_waits_for_guard_acknowledgement(reserve_queue, monkeypatch, protocol):
    """A later job can use unused time budget only after a shorter deadline is confirmed."""
    queue = reserve_queue
    queue.store.update('a'*32, deadline_protocol=protocol)
    monkeypatch.setattr('backend.vast.vast_deadline.time.time', lambda: 1000)
    assert worker_step(queue, 'a'*32, now=1000) is None
    worker = queue.store.read('a'*32)
    request = worker['deadline_request']
    assert request['transfer_reserve_usd'] == pytest.approx(.11)
    assert request['deadline'] < 5000
    assert not queue.store.read('a'*32, 'control.json')['cleanup']
    assert queue.store.read('b'*32)['status'] == 'ready'
    assert worker_step(queue, 'a'*32, now=1001) is None
    assert queue.store.read('a'*32)['deadline_request'] == request
    queue.store.update('a'*32, deadline_request=None, deadline_confirmed=request,
                       transfer_reserve_confirmed=request['transfer_reserve_usd'], deadline=request['deadline'])
    assert worker_step(queue, 'a'*32, now=1002) == 'b'*32
    assert queue.store.read('a'*32, 'intent.json')['budget_usd'] == 1


@pytest.mark.parametrize('protocol', [0, 1])
def test_old_guard_does_not_spend_unacknowledged_reserve(reserve_queue, protocol):
    """Unsupported guards retain a visible manual-recovery reason."""
    queue = reserve_queue
    queue.store.update('a'*32, deadline_protocol=protocol, idle_since=None)
    assert worker_step(queue, 'a'*32, now=1000) is None
    assert 'Adjust Transfer reserve/Budget' in queue.store.read('b'*32)['error']
    assert not queue.store.read('a'*32).get('deadline_request')
    assert queue.store.read('b'*32)['status'] == 'ready'


@pytest.mark.parametrize('protocol', [2, 3])
def test_rejected_auto_reserve_is_not_resubmitted_forever(reserve_queue, monkeypatch, protocol):
    """An explicit worker rejection remains actionable instead of resetting idle forever."""
    queue = reserve_queue
    queue.store.update('a'*32, deadline_protocol=protocol)
    monkeypatch.setattr('backend.vast.vast_deadline.time.time', lambda: 1000)
    worker_step(queue, 'a'*32, now=1000)
    queue.store.update('a'*32, deadline_request=None, deadline_error='Worker rejected the deadline change')
    worker_step(queue, 'a'*32, now=1001)
    assert queue.store.read('a'*32)['deadline_request'] is None
    assert 'cannot confirm' in queue.store.read('b'*32)['error']


def test_insufficient_budget_does_not_dispatch_later_job(reserve_queue, monkeypatch):
    """Reserve rebalancing cannot consume cleanup time or exceed authorized funds."""
    queue = reserve_queue
    monkeypatch.setattr('backend.vast.vast_deadline.time.time', lambda: 4700)
    queue.store.update('a'*32, idle_since=None)
    assert worker_step(queue, 'a'*32, now=4700) is None
    assert '10 minutes' in queue.store.read('b'*32)['error']
    assert not queue.store.read('a'*32).get('deadline_request')


@pytest.mark.parametrize('payload_size', [512 * 1024, 512 * 1024 + 1, 1024 * 1024])
def test_log_tail_has_transport_margin_and_bounded_local_copy(queue, tmp_path, monkeypatch, payload_size):
    """A bounded noisy transport does not fail at exactly 512 KiB of log output."""
    from backend.vast import vast_jobs
    monkeypatch.setattr(vast_jobs, 'PROJECT', tmp_path)
    calls = []

    def command(value, **kwargs):
        """Return bounded log bytes without any remote connection."""
        assert 'tail -c 524288 ' in value
        calls.append(kwargs)
        return b'x' * payload_size

    runner.sync_optimizer_log(SimpleNamespace(command=command, remote_root='/work/test'), queue.store, 'b'*32)
    assert calls == [{'max_output': 1024 * 1024}]
    path = tmp_path / 'data/logs/optimizes_v8' / ('vast_' + 'b'*32 + '.log')
    assert path.stat().st_size == 512 * 1024
    assert queue.store.read('b'*32)['log_error'] is None


def test_log_failure_is_separate_from_job_failure(queue):
    """Telemetry oversize is recorded without aborting the caller's lifecycle step."""
    def command(*args, **kwargs):
        """Simulate a stream that exceeds even the safety margin."""
        raise VastError('SSH output exceeds the permitted transfer size')
    runner.sync_optimizer_log(SimpleNamespace(command=command, remote_root='/work/test'), queue.store, 'b'*32)
    assert 'transfer size' in queue.store.read('b'*32)['log_error']
    assert queue.store.read('b'*32)['status'] == 'ready'


@pytest.mark.parametrize('runtime', ['pb8', 'pb9'])
def test_native_completed_log_updates_only_pb9_controller_progress(queue, tmp_path, monkeypatch, runtime):
    """Native completed candidates unlock PB9 backups without changing legacy Exact units."""
    from backend.vast import vast_jobs
    monkeypatch.setattr(vast_jobs, 'PROJECT', tmp_path)
    queue.store.update('b'*32, runtime=runtime)
    raw = (b'2026-11-25T22:15:00Z INFO GPU optimizer progress | gen=32 phase=generation | '
           b'completed=3968 screened=0 prefilter_rejected=0 pending=67 completed/s=1.4\n')
    remote = SimpleNamespace(remote_root='/work/test', command=lambda *a, **kw: raw)
    runner.sync_optimizer_log(remote, queue.store, 'b'*32)
    row = queue.store.read('b'*32)
    assert row.get('exact_completed', 0) == (3968 if runtime == 'pb9' else 0)


@pytest.mark.parametrize('kind', ['optimizer', 'calibration', 'live', 'unchanged'])
@pytest.mark.parametrize('catching_up', [False, True])
def test_native_log_progress_drives_partial_collection_and_convergence(queue, tmp_path, monkeypatch, kind, catching_up):
    """An older worker reporting zero still reaches backups and stagnation checks for PB9."""
    from backend.vast import vast_jobs
    monkeypatch.setattr(vast_jobs, 'PROJECT', tmp_path)
    identifier = 'a' * 32
    queue.store.update(identifier, runtime='pb9', kind=kind, uploaded=True, worker_ready=True, started_at=100,
        status='running', convergence_config={'convergence_enabled':True, 'convergence_min_exact':512,
                            'convergence_patience':512, 'convergence_tolerance_pct':.25})
    monkeypatch.setattr(runner, 'validate_intent', lambda value, _: value)
    monkeypatch.setattr(runner, 'time', SimpleNamespace(time=lambda:1000, sleep=lambda _:None))
    monkeypatch.setattr(runner, 'VastCredentialStore', lambda _:SimpleNamespace(secrets=lambda:{'api_key':'fake'}))
    monkeypatch.setattr(runner, 'VastClient', lambda _:object())
    monkeypatch.setattr(runner, 'owned_instance', lambda *a:{'id':7, 'actual_status':'running'})
    monkeypatch.setattr('backend.vast.vast_runtime_metrics.sample_metrics', lambda *a:None)
    raw = (b'2026-11-25T22:15:00Z INFO GPU optimizer progress | gen=32 phase=generation | '
           b'completed=3968 screened=0 prefilter_rejected=0 pending=67\n')
    collected = []
    if kind in ('live', 'unchanged'):
        queue.store.update(identifier, kind='optimizer', downloaded_bytes=1024**3 + 1,
                           result_path='native', result_partial=True, live_pareto_cached=True,
                           live_pareto_exact=3968 if kind == 'unchanged' else 3000)
        monkeypatch.setattr(runner, 'sync_live_pareto', lambda *a: collected.append('live'))
    remote = SimpleNamespace(bootstrap=lambda _:None, remote_root='/work/test',
        operation=lambda action:{'started':True, 'finished':False, 'exact_completed':0, 'gpu_candidates':0},
        command=lambda *a, **kw:raw, collect=lambda final, **kw:collected.append(final),
        native_convergence_snapshot=lambda **kw:{'basis':'native_records_v1', 'points':[[1,1]], 'exact_completed':4200, 'valid_count':13,
            **({'scan': {'complete':False, 'offset':100, 'target_bytes':200}} if catching_up else {})})
    monkeypatch.setattr(runner, 'WorkerConnection', lambda *a, **kw:remote)
    monkeypatch.setattr(runner, 'import_results', lambda *a, **kw:{})

    class Observed(BaseException):
        """Exit the isolated controller after its verified snapshot reaches convergence."""

    def observe(store, ident, points, exact, **kwargs):
        """The coherent snapshot wins over the independent, lagging live counter."""
        assert not catching_up
        assert store.read(ident)['exact_completed'] == 3968
        assert store.read(ident)['valid_results'] == {'valid':13, 'checked':4200}
        assert exact == 4200 and kwargs['snapshot_basis'] == 'native_records_v1'
        raise Observed()

    monkeypatch.setattr('backend.vast.vast_convergence.observe_points', observe)
    if catching_up:
        def suspend(store, ident, *, scan):
            """A partially reconstructed prefix cannot consume patience or stop a job."""
            assert scan == {'complete':False, 'offset':100, 'target_bytes':200}
            assert 'valid_results' not in store.read(ident)
            assert not store.read(ident, 'control.json').get('stop')
            raise Observed()
        monkeypatch.setattr('backend.vast.vast_convergence.suspend_native_observation', suspend)
    if kind == 'calibration':
        monkeypatch.setattr(runner.time, 'sleep', lambda _: (_ for _ in ()).throw(Observed()))
    with pytest.raises(Observed):
        runner.run_loop(queue.store, identifier)
    assert collected == {'optimizer': [False], 'live': ['live']}.get(kind, [])


def test_lightweight_convergence_snapshot_is_bounded_and_validated():
    """Only finite one-to-three-axis objective rows cross the SSH boundary."""
    connection = object.__new__(WorkerConnection)
    connection.remote_root = '/work/pbgui/jobs/' + 'a'*32
    calls = []
    connection.command = lambda command, **kwargs: (calls.append((command, kwargs)) or
        json.dumps({'points':[[1, 2, 3], [.5, 2.5, 1.5]]}).encode())

    assert connection.convergence_snapshot() == [[1.0, 2.0, 3.0], [.5, 2.5, 1.5]]
    assert calls[0][1] == {'timeout':60, 'max_output':16 * 1024 * 1024}
    assert '/work/pbgui/jobs/' + 'a'*32 in shlex.split(calls[0][0])[-1]

    connection.command = lambda *args, **kwargs: b'{"points":[[1,true]]}'
    with pytest.raises(VastError, match='Invalid convergence snapshot'):
        connection.convergence_snapshot()


def test_runner_uses_lightweight_front_after_archive_budget(queue, monkeypatch):
    """The 1 GiB backup cap switches convergence to metrics-only SSH reads."""
    identifier = 'a' * 32
    queue.store.update(identifier, uploaded=True, worker_ready=True, started_at=100,
        status='running', downloaded_bytes=1024**3,
        convergence_config={'convergence_enabled':True, 'convergence_min_exact':512,
                            'convergence_patience':512, 'convergence_tolerance_pct':.25})
    monkeypatch.setattr(runner, 'validate_intent', lambda value, _: value)
    monkeypatch.setattr(runner, 'time', SimpleNamespace(time=lambda:1000, sleep=lambda _:None))
    monkeypatch.setattr(runner, 'VastCredentialStore', lambda _:SimpleNamespace(secrets=lambda:{'api_key':'fake'}))
    monkeypatch.setattr(runner, 'VastClient', lambda _:object())
    monkeypatch.setattr(runner, 'owned_instance', lambda *a:{'id':7, 'actual_status':'running'})
    monkeypatch.setattr(runner, 'sync_optimizer_log', lambda *a:None)
    monkeypatch.setattr('backend.vast.vast_runtime_metrics.sample_metrics', lambda *a:None)

    class Reached(BaseException):
        """Stop the controller after proving the lightweight branch was reached."""

    remote = SimpleNamespace(bootstrap=lambda _:None,
        operation=lambda action:{'started':True, 'finished':False, 'exact_completed':1200,
                                 'gpu_candidates':10000} if action == 'status' else {},
        collect=lambda *a, **kw: pytest.fail('full partial archive must remain capped'),
        convergence_snapshot=lambda: (_ for _ in ()).throw(Reached()))
    monkeypatch.setattr(runner, 'WorkerConnection', lambda *a, **kw:remote)

    with pytest.raises(Reached):
        runner.run_loop(queue.store, identifier)


def test_uploaded_unstarted_stop_skips_empty_collection(queue, monkeypatch):
    """Replacing during upload preserves input without publishing empty stop results."""
    identifier = 'a'*32
    queue.store.update(identifier, uploaded=True, worker_ready=True, status='uploading')
    queue.store.control(identifier, 'stop')
    monkeypatch.setattr(runner, 'validate_intent', lambda value, _: value)
    monkeypatch.setattr(runner, 'time', SimpleNamespace(time=lambda:1000, sleep=lambda _:None))
    monkeypatch.setattr(runner, 'VastCredentialStore', lambda _:SimpleNamespace(secrets=lambda:{'api_key':'fake'}))
    monkeypatch.setattr(runner, 'VastClient', lambda _:object())
    monkeypatch.setattr(runner, 'owned_instance', lambda *a:{'id':7, 'actual_status':'running'})
    remote = SimpleNamespace(bootstrap=lambda _:None, operation=lambda action:{'started':False})
    monkeypatch.setattr(runner, 'WorkerConnection', lambda *a, **kw:remote)
    monkeypatch.setattr(runner, 'stop_and_collect', lambda *a, **kw:pytest.fail('unstarted job must not collect'))
    runner.run_loop(queue.store, identifier)
    row = queue.store.read(identifier)
    assert row['status'] == 'cancelled' and not row.get('stop_results_published')


def test_native_gpu_front_stagnation_stops_without_cpu_validation(queue, tmp_path, monkeypatch):
    """Native feasible Pareto snapshots and completed counters suffice for stopping."""
    from backend.vast.vast_convergence import observe
    from backend.vast import vast_jobs
    monkeypatch.setattr(vast_jobs, 'PROJECT', tmp_path)
    identifier = 'b'*32
    queue.store.update(identifier, runtime='pb9', status='running',
        convergence_config={'convergence_enabled':True, 'convergence_min_exact':512,
                            'convergence_patience':512, 'convergence_tolerance_pct':.2})
    front = queue.store.directory(identifier) / 'partial-results/optimize_results/native/pareto'
    front.mkdir(parents=True)
    write_json(front / 'point.json', {'config':{'config_version':'v9.0.0'},
        'metrics':{'constraint_violation':0.0, 'liquidated':False,
                   'unpenalized_objectives':[-1.5,-1.2]}})
    for count, stopped in [(512, False), (1024, True)]:
        (front.parent / 'all_results.bin').write_bytes(msgpack.packb({'metrics': {
            'constraint_violation': 0, 'unpenalized_objectives': [-1.5, -1.2]}}) * count)
        raw = f'2026-11-25T22:15:00Z INFO GPU optimizer progress | gen=8 phase=generation | completed={count} screened=0 pending=0\n'.encode()
        remote = SimpleNamespace(remote_root='/work/synthetic', command=lambda *a, **kw:raw)
        runner.sync_optimizer_log(remote, queue.store, identifier)
        assert observe(queue.store, identifier) is stopped
    assert queue.store.read(identifier, 'control.json')['stop'] is True
    assert not queue.store.read(identifier, 'control.json')['cleanup']


def test_native_seed_phase_is_persisted_without_browser(queue, tmp_path, monkeypatch):
    """Owned log sync alone carries initialization into both stop and display state."""
    from backend.vast.vast_convergence import DEFAULTS, observe
    from backend.vast import vast_jobs
    monkeypatch.setattr(vast_jobs, 'PROJECT', tmp_path)
    identifier = 'b' * 32
    queue.store.update(identifier, runtime='pb9',
        convergence_config={**DEFAULTS, 'convergence_enabled': True})
    front = queue.store.directory(identifier) / 'partial-results/optimize_results/run/pareto'
    front.mkdir(parents=True)
    write_json(front / 'point.json', {'metrics': {
        'constraint_violation': 0.0, 'unpenalized_objectives': [-1.5, -1.2],
    }})
    for count in (512, 2048, 7000):
        (front.parent / 'all_results.bin').write_bytes(msgpack.packb({'metrics': {
            'constraint_violation': 0, 'unpenalized_objectives': [-1.5, -1.2]}}) * count)
        raw = ('2026-11-25T22:15:00Z INFO GPU optimizer progress | gen=0 phase=seeds | '
               f'completed={count} screened=0 pending={8192-count}\n').encode()
        remote = SimpleNamespace(remote_root='/work/synthetic', command=lambda *a, **kw: raw)
        runner.sync_optimizer_log(remote, queue.store, identifier)
        state = queue.store.read(identifier)
        assert state['throughput']['native_phase'] == 'seeds'
        assert state['throughput']['exact_total'] == count
        assert not observe(queue.store, identifier)
        assert queue.store.read(identifier)['convergence']['phase'] == 'initializing'
    assert not queue.store.read(identifier, 'control.json')['stop']


def test_log_failure_cannot_prevent_final_collection(queue, monkeypatch):
    """Issue 353: even persistent telemetry failures leave result collection reachable."""
    identifier = 'a'*32
    queue.store.update(identifier, uploaded=True, worker_ready=True, started_at=100, status='running')
    monkeypatch.setattr(runner, 'validate_intent', lambda value, _: value)
    monkeypatch.setattr(runner, 'time', SimpleNamespace(time=lambda: 1000, sleep=lambda _: None))
    monkeypatch.setattr(runner, 'VastCredentialStore', lambda _: SimpleNamespace(secrets=lambda: {'api_key':'fake'}))
    monkeypatch.setattr(runner, 'VastClient', lambda _: object())
    monkeypatch.setattr(runner, 'owned_instance', lambda *a: {'id':7, 'actual_status':'running'})
    monkeypatch.setattr('backend.vast.vast_runtime_metrics.sample_metrics', lambda *a: None)

    class Collected(BaseException):
        """Exit after reaching final collection."""

    def command(*args, **kwargs):
        """Fail only the optional log stream."""
        raise VastError('SSH output exceeds the permitted transfer size')

    def collect(final, **kwargs):
        """Assert finished results still get fetched."""
        assert final
        raise Collected()

    remote = SimpleNamespace(bootstrap=lambda _: None, remote_root='/work/test', command=command,
        operation=lambda *a: {'started':True, 'finished':True, 'exact_completed':5}, collect=collect)
    monkeypatch.setattr(runner, 'WorkerConnection', lambda *a, **kw: remote)
    with pytest.raises(Collected):
        runner.run_loop(queue.store, identifier)
    assert queue.store.read(identifier)['status'] == 'collecting'


@pytest.mark.parametrize('minimum,cores,accepted', [(4, 4, True), (16, 4, False), (16, 16, True)])
def test_auto_cpu_uses_explicit_cloud_minimum(queue, monkeypatch, minimum, cores, accepted):
    """Local n_cpus does not silently become a cloud rental requirement."""
    queue.store.update('a'*32, rental_state='deletion_verified')
    queue.store.update('b'*32, auto_cpu_workers=True, workers=32)
    monkeypatch.setattr(vast, 'CloudQueue', lambda: queue)
    monkeypatch.setattr(vast, 'VastCredentialStore', lambda: SimpleNamespace(secrets=lambda: {'api_key': 'fake'}))
    offer = dict(id=42, machine_id=70, gpu_name='RTX 5090', num_gpus=1, cuda_max_good=13, compute_cap=860, price_hour_usd=.2,
                 vram_gb=32, ram_gb=64, cpu_cores=cores, disk_gb=40, verified=True)
    queries = []

    def offers(**kwargs):
        """Return a provider row even when it violates the requested minimum."""
        queries.append(kwargs)
        return [offer]

    monkeypatch.setattr(vast, 'VastClient', lambda key: SimpleNamespace(offers=offers))
    monkeypatch.setattr(queue, 'start', lambda selected, *args: selected)
    body = vast.StartJobRequest(preferences=vast.GpuPreferences(min_cpu=minimum), accept_rental_and_cleanup=True)
    if accepted:
        assert vast.start_queue(body, session=None)['cpu_cores'] == cores
    else:
        with pytest.raises(HTTPException):
            vast.start_queue(body, session=None)
    assert queries[0]['min_cpu'] == minimum


@pytest.mark.parametrize('failure', [False, True])
def test_optimizer_starts_only_after_fresh_markets_are_staged(queue, tmp_path, monkeypatch, failure):
    """Legacy input without caches is made safe before the cloud optimizer starts."""
    identifier = 'b'*32
    directory = queue.store.directory(identifier)
    (directory / 'input').mkdir()
    write_json(directory / 'input/manifest.json', {'files': []})
    queue.store.update(identifier, exchanges=['bybit', 'binance'])
    remote = tmp_path / 'remote'
    launches = []
    stamp = time.time() - 10

    async def fetch(exchanges):
        """Fetch synthetic metadata on the PBGui side only."""
        if failure:
            raise OSError('local exchange unavailable')
        return {ex: {'markets': {'ETH/USDT:USDT': {'swap': True}}, 'fetched_at': stamp} for ex in exchanges}

    def command(value, stdin=None, **kwargs):
        """Execute only the metadata staging script locally; intercept worker start."""
        if 'nohup' in value:
            for ex in ('bybit', 'binance'):
                path = remote / 'output/caches' / ex / 'markets.json'
                assert path.is_file() and abs(path.stat().st_mtime - stamp) < .01
            launches.append(value)
        else:
            subprocess.run([sys.executable, '-c', shlex.split(value)[2]], stdin=stdin, check=True)
        return b''

    monkeypatch.setattr(vast_market_cache, 'fetch_markets', fetch)
    monkeypatch.setattr('backend.vast.vast_inception.stage_inception', lambda connection: None)
    connection = SimpleNamespace(store=queue.store, identifier=identifier, directory=directory,
                                 remote_root=str(remote), command=command, proxy_budget_command=lambda: None)
    if failure:
        with pytest.raises(VastError, match='not started'):
            WorkerConnection.start(connection)
        assert not launches
    else:
        WorkerConnection.start(connection)
        assert len(launches) == 1


@pytest.mark.parametrize('snapshot', [{}, {'bybit': {'markets': {}, 'fetched_at': 1}},
                                     {'bybit': {'markets': {'x': {}}, 'fetched_at': 1}}])
def test_incomplete_or_expired_market_metadata_never_reaches_worker(monkeypatch, snapshot):
    """Freshness validation cannot silently turn partial snapshots into a remote fetch."""
    async def fetch(exchanges):
        """Return an invalid local snapshot."""
        return snapshot
    monkeypatch.setattr(vast_market_cache, 'fetch_markets', fetch)
    connection = SimpleNamespace(identifier='test', store=SimpleNamespace(read=lambda _, relative='state.json': {'exchanges': ['bybit']} if relative=='state.json' else {}))
    with pytest.raises(VastError) as error:
        vast_market_cache.stage_public_markets(connection)
    assert error.value.status == 422
