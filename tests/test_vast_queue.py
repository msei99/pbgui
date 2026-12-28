"""Offline shared-rental scheduling, queue cancellation and cached transfer contracts."""
import json
import shutil
import time
from pathlib import Path

import pytest

from backend.core.secure_files import ensure_private_directory
from backend.vast.vast_jobs import JobStore, write_json, IMAGE, REVISION
from backend.vast.vast_queue import CloudQueue, worker_step
from backend.vast.vast_job_runner import rental_payload
from setup.vast_gpu_benchmark import cloud_worker
from vast_direction_fixtures import direction_config
from vast_integrity_fixtures import freeze_test_proof
from test_vast_ohlcv_integrity import preparation


@pytest.fixture
def queue(tmp_path):
    """Make an isolated worker and two pending jobs without provider access."""
    store = JobStore(tmp_path / 'vast')
    queue = CloudQueue(store)
    worker = 'a' * 32
    for i, identifier in enumerate((worker, 'b'*32, 'c'*32)):
        directory = ensure_private_directory(store.root / 'jobs' / identifier)
        write_json(directory/'state.json', {'id':identifier,'kind':'worker' if i==0 else 'job',
                   'status':'running' if i==0 else 'ready','rental_state':'active' if i==0 else 'none',
                   'workers':4,'deadline':10000,'created_at':i,'input_bytes':100,'idle_seconds':300})
        write_json(directory/'control.json', {'stop':False,'cleanup':False})
        write_json(directory/'intent.json', {'id':identifier,'image':IMAGE,'pb8_revision':REVISION,
                   'transfer_reserve_usd':1,'offer':{'download_gb_usd':.01,'upload_gb_usd':.01}})
        if i:
            ensure_private_directory(directory / 'input')
            write_json(directory / 'input/optimize.json', direction_config())
            freeze_test_proof(store, identifier)
    queue.update(worker_id=worker)
    return queue, worker


def test_two_jobs_share_worker_and_deadline(queue):
    """Finishing one job starts the next without resetting or deleting the rental."""
    queue, worker = queue
    first = worker_step(queue, worker, now=100)
    assert first == 'b'*32
    queue.store.update(first, status='completed', final_collected=True)
    second = worker_step(queue, worker, now=200)
    assert second == 'c'*32
    assert queue.store.read(second)['lease_id'] == worker
    assert queue.store.read(worker)['deadline'] == 10000
    assert not queue.store.read(worker, 'control.json')['cleanup']
    assert worker_step(queue, worker, now=201) == second


@pytest.mark.parametrize('paused', [False, True])
def test_single_optimizer_approval_never_claims_other_jobs_and_replays_once(queue, monkeypatch, paused):
    """An approved normal cloud run owns one worker, frozen stop policy and cleanup."""
    from api.vast import RentalPreferences
    from backend.vast.vast_credentials import VastCredentialStore
    from backend.vast.vast_queue import single_job_worker_id
    queue, previous_worker = queue
    store = queue.store
    store.update(previous_worker, rental_state='deletion_verified', status='completed')
    settings = RentalPreferences(budget=5, hours=24).model_dump()
    queue.update(gpu_preferences=settings, paused=paused)
    approval = 'd' * 32
    target, unrelated = 'c' * 32, 'b' * 32
    store.update(target, rental_authorization_id=approval)
    convergence = {'convergence_enabled': True, 'convergence_min_exact': 512,
                   'convergence_patience': 512, 'convergence_tolerance_pct': .2}
    scope = {'id': approval, 'job_id': target, 'budget': 5, 'hours': 24,
             'convergence': convergence, 'settings': settings, 'credential_generation': 1,
             'queue_pause_generation': 0}
    calls = []
    monkeypatch.setattr(VastCredentialStore, 'metadata', lambda self: {'generation': 1})
    monkeypatch.setattr('backend.vast.vast_queue.preflight_local_metadata', lambda *args, **kwargs: None)

    def start(identifier, offer, hours, budget):
        """Stand in for paid rental creation while retaining real durable state."""
        calls.append(identifier)
        intent = store.read(identifier, 'intent.json')
        intent.update(offer={'download_gb_usd': .01, 'upload_gb_usd': .01}, transfer_reserve_usd=1)
        write_json(store.directory(identifier) / 'intent.json', intent)
        return store.update(identifier, rental_state='active', deadline=10000, status='idle')

    monkeypatch.setattr(store, 'start', start)
    before = queue.read()
    assert [row['id'] for row in queue.waiting()] == [unrelated]
    worker = queue.start({'id': 123, 'machine_id': 456}, 24, 5, 0, job_authorization=scope)
    assert worker['id'] == single_job_worker_id(approval)
    assert queue.read() == before
    assert worker_step(queue, worker['id'], now=100) == target
    assert store.read(target)['convergence_config'] == convergence
    assert store.read(unrelated)['status'] == 'ready'
    store.update(target, status='completed', final_collected=True)
    assert worker_step(queue, worker['id'], now=200) is None
    assert store.read(worker['id'], 'control.json')['cleanup'] is True
    store.update(worker['id'], rental_state='deletion_verified', status='completed')
    replay = queue.start({'id': 999}, 24, 5, 0, job_authorization=scope)
    assert replay['rental_state'] == 'deletion_verified'
    assert calls == [worker['id']]
    assert store.read(unrelated)['status'] == 'ready'


@pytest.mark.parametrize('change', ['budget', 'account', 'new_pause', 'scope'])
def test_single_optimizer_rejects_changed_rental_consent(queue, monkeypatch, change):
    """Native callers also enforce account, resource and exact job approval."""
    from api.vast import RentalPreferences
    from backend.vast.vast_credentials import VastCredentialStore
    from backend.vast.vast_provider import VastError
    from backend.optimize.optimize_convergence import DEFAULTS
    queue, worker = queue
    queue.store.update(worker, rental_state='deletion_verified', status='completed')
    settings = RentalPreferences(budget=5, hours=24).model_dump()
    queue.update(gpu_preferences=settings, paused=True)
    approval = 'd' * 32
    queue.store.update('c' * 32, rental_authorization_id=approval)
    scope = {'id': approval, 'job_id': 'c' * 32, 'budget': 5, 'hours': 24,
             'convergence': dict(DEFAULTS), 'settings': dict(settings), 'credential_generation': 1,
             'queue_pause_generation': 0}
    if change == 'budget':
        queue.update(gpu_preferences={**settings, 'budget': 10})
    if change == 'scope':
        scope['job_id'] = 'b' * 32
    if change == 'new_pause':
        queue.action('pause')
    monkeypatch.setattr(VastCredentialStore, 'metadata', lambda self: {'generation': 2 if change == 'account' else 1})
    monkeypatch.setattr(queue.store, 'start', lambda *args: pytest.fail('No rental may start'))
    with pytest.raises(VastError):
        queue.start({'id': 123, 'machine_id': 456}, 24, 5, 0, job_authorization=scope)


@pytest.mark.parametrize('control', ['pause', 'end', 'worker_end', 'cleanup'])
def test_independent_optimizer_still_honors_subsequent_controls(queue, monkeypatch, control):
    """A start consent bypasses only the old pause, never a newer user command."""
    from api.vast import RentalPreferences
    from backend.optimize.optimize_convergence import DEFAULTS
    queue, worker = queue
    store, approval, target = queue.store, 'd' * 32, 'c' * 32
    settings = RentalPreferences().model_dump()
    scope = {'id': approval, 'job_id': target, 'budget': 1, 'hours': 1,
             'convergence': dict(DEFAULTS), 'settings': settings, 'credential_generation': 1,
             'queue_pause_generation': 0}
    store.update(target, rental_authorization_id=approval)
    store.update(worker, job_authorization=scope, queue_pause_generation=0)
    intent = store.read(worker, 'intent.json')
    intent['job_authorization'] = scope
    write_json(store.directory(worker) / 'intent.json', intent)
    queue.update(paused=True)
    monkeypatch.setattr(store, 'launch_service', lambda *args: None)
    if control in {'pause', 'end'}:
        queue.action(control)
    elif control == 'worker_end':
        queue.worker_action(worker, 'end')
    else:
        store.control(worker, 'cleanup')
    assert worker_step(queue, worker, now=100) is None
    assert store.read(target)['status'] == 'ready'
    assert store.read('b' * 32)['status'] == 'ready'
    if control == 'pause':
        assert queue.read()['queue_pause_generation'] == 1
        # Resuming only this worker cannot release the unrelated shared queue.
        queue.worker_action(worker, 'start')
        assert queue.read()['paused'] is True
        assert worker_step(queue, worker, now=101) == target
        assert store.read('b' * 32)['status'] == 'ready'


def test_new_pause_during_single_job_preflight_cancels_rental(queue, monkeypatch):
    """The native start rechecks controls after slow metadata work, under its lock."""
    from api.vast import RentalPreferences
    from backend.optimize.optimize_convergence import DEFAULTS
    from backend.vast.vast_credentials import VastCredentialStore
    from backend.vast.vast_provider import VastError
    queue, worker = queue
    queue.store.update(worker, rental_state='deletion_verified', status='completed')
    settings = RentalPreferences().model_dump()
    queue.update(gpu_preferences=settings, paused=True)
    approval = 'd' * 32
    queue.store.update('c' * 32, rental_authorization_id=approval)
    scope = {'id': approval, 'job_id': 'c' * 32, 'budget': 1, 'hours': 1,
             'convergence': dict(DEFAULTS), 'settings': settings, 'credential_generation': 1,
             'queue_pause_generation': 0}
    monkeypatch.setattr(VastCredentialStore, 'metadata', lambda self: {'generation': 1})
    monkeypatch.setattr('backend.vast.vast_queue.preflight_local_metadata', lambda *args, **kwargs: queue.action('pause'))
    monkeypatch.setattr(queue.store, 'start', lambda *args: pytest.fail('New pause must prevent renting'))
    with pytest.raises(VastError, match='paused or ended after review'):
        queue.start({'id': 123, 'machine_id': 456}, 1, 1, 0, job_authorization=scope)


def test_unpaid_single_job_reservation_cannot_reclaim_reassigned_input(queue, monkeypatch):
    """A stale AI/manual approval cannot rent after a newer manual review took the job."""
    from api.vast import RentalPreferences
    from backend.optimize.optimize_convergence import DEFAULTS
    from backend.vast.vast_credentials import VastCredentialStore
    from backend.vast.vast_provider import VastError
    from backend.vast.vast_queue import single_job_worker_id
    queue, previous_worker = queue
    queue.store.update(previous_worker, rental_state='deletion_verified', status='completed')
    settings = RentalPreferences().model_dump()
    queue.update(gpu_preferences=settings)
    approval, target = 'd' * 32, 'c' * 32
    scope = {'id': approval, 'job_id': target, 'hours': 1, 'budget': 1, 'settings': settings,
             'convergence': dict(DEFAULTS), 'credential_generation': 1, 'queue_pause_generation': 0}
    worker = single_job_worker_id(approval)
    queue.store.publish({'id': worker, 'kind': 'worker', 'status': 'ready', 'rental_state': 'none'},
                        intent={'job_authorization': scope})
    queue.store.update(target, rental_authorization_id='e' * 32)
    monkeypatch.setattr(VastCredentialStore, 'metadata', lambda self: {'generation': 1})
    monkeypatch.setattr(queue.store, 'start', lambda *args: pytest.fail('Stale reservation cannot rent'))
    with pytest.raises(VastError, match='no longer belongs'):
        queue.start({'id': 123}, 1, 1, 0, job_authorization=scope)


@pytest.mark.parametrize('change', ['completed', 'failed', 'cancelled', 'ready', 'lease', 'collected'])
def test_rental_end_rechecks_inventory_under_state_lock(queue, monkeypatch, change):
    """Rental-end writes use current lease/status/result evidence, never the list snapshot."""
    queue, worker = queue
    store, identifier = queue.store, 'b'*32
    store.update(worker, rental_state='deletion_verified')
    store.update(identifier, status='collecting', lease_id=worker)
    original = store.list_with_errors

    def changed_after_snapshot():
        """Commit a concurrent state change after listing and before the conditional writer."""
        rows = original()
        if change == 'lease':
            store.update(identifier, lease_id='d'*32)
        elif change == 'collected':
            store.update(identifier, final_collected=True)
        else:
            store.update(identifier, status=change)
        return rows

    monkeypatch.setattr(store, 'list_with_errors', changed_after_snapshot)
    assert worker_step(queue, worker, now=100) is None
    row = store.read(identifier)
    if change == 'collected':
        assert row['status'] == 'failed'
        assert row['error'] == 'Raw results saved locally; result import needs retry'
    elif change == 'lease':
        assert row['status'] == 'collecting' and row['lease_id'] == 'd'*32
    else:
        assert row['status'] == change


@pytest.mark.parametrize('order', ['recover_first', 'rental_first'])
def test_rental_end_and_recover_both_orders(queue, tmp_path, monkeypatch, order):
    """Real threads exercise both rental-end/publication orderings without a lock inversion."""
    import threading
    import msgpack
    from contextlib import contextmanager
    from concurrent.futures import ThreadPoolExecutor
    from backend.vast import vast_job_runner as runner
    from backend.vast import vast_queue
    queue, worker = queue
    store, identifier = queue.store, 'b'*32
    store.update(worker, rental_state='deletion_verified')
    store.update(identifier, status='collecting', lease_id=worker, final_collected=True)
    final = ensure_private_directory(store.directory(identifier) / 'final-results')
    result = ensure_private_directory(final / 'optimize_results/run')
    (result / 'all_results.bin').write_bytes(msgpack.packb({'metrics': {}}))
    write_json(final / 'finished.json', {'exit_code': 0})
    write_json(store.directory(identifier) / 'input/manifest.json', {})
    intent = store.read(identifier, 'intent.json')
    intent.update(results_root=str(tmp_path / 'optimize_results'), source_config_sha256='synthetic')
    write_json(store.directory(identifier) / 'intent.json', intent)
    importing, release_import, state_attempt, release_state, rental_written = [threading.Event() for _ in range(5)]
    original_import, original_lock, update = runner.import_results, vast_queue.advisory_file_lock, store.update

    def held_import(*args, **kwargs):
        """Keep Finalize owned while the queue obtains its inventory."""
        importing.set()
        assert release_import.wait(5)
        return original_import(*args, **kwargs)

    @contextmanager
    def tracked_lock(target):
        """Delay only the queue's State acquisition, without holding State or acquiring Finalize."""
        if Path(target) == store.directory(identifier) / '.state-lock':
            state_attempt.set()
            if order == 'recover_first':
                assert release_state.wait(5)
        with original_lock(target):
            yield

    def tracked_update(identifier, **changes):
        """Signal after the rental writer's conditional State transaction."""
        row = update(identifier, **changes)
        if changes.get('error') == 'Raw results saved locally; result import needs retry':
            rental_written.set()
        return row

    monkeypatch.setattr(runner, 'import_results', held_import)
    monkeypatch.setattr(vast_queue, 'advisory_file_lock', tracked_lock)
    monkeypatch.setattr(store, 'update', tracked_update)
    with ThreadPoolExecutor(max_workers=2) as executor:
        api = executor.submit(runner.finalize_collected_results, store, identifier)
        try:
            assert importing.wait(5)
            rental = executor.submit(worker_step, queue, worker, now=100)
            assert state_attempt.wait(5)
            if order == 'rental_first':
                assert rental_written.wait(5)
            release_import.set()
            assert api.result(timeout=5)['status'] == 'completed'
        finally:
            release_import.set()
            release_state.set()
        assert rental.result(timeout=5) is None
    assert store.read(identifier)['status'] == 'completed'
    assert store.read(identifier)['error'] is None


def test_reserved_rental_profile_can_change_only_before_first_job(queue):
    """The shared manual rental stores one editable profile until queue start."""
    from backend.vast.vast_jobs import VastError
    queue, worker = queue
    queue.store.update(worker, awaiting_queue_start=True)
    selected = {'population_size': 6656, 'batch_size': 6656,
                'max_dispatch_candidate_bars': 4_000_000_000}
    queue.set_rental_gpu_profile(worker, selected)
    assert queue.store.read(worker)['rental_gpu_profile'] == selected
    assert queue.store.read(worker, 'intent.json')['rental_gpu_profile'] == selected
    queue.set_rental_gpu_profile(worker, None)
    assert queue.store.read(worker, 'intent.json')['rental_gpu_profile'] is None
    queue.store.update(worker, awaiting_queue_start=False)
    with pytest.raises(VastError) as exc:
        queue.set_rental_gpu_profile(worker, selected)
    assert exc.value.status == 409


def test_reserved_rental_job_profiles_are_bounded_and_target_waiting_jobs(queue):
    """Manual rental choices persist per job and reject unknown or stale IDs."""
    from backend.vast.vast_jobs import VastError
    queue, worker = queue
    queue.store.update(worker, awaiting_queue_start=True)
    first = 'b' * 32
    second = 'c' * 32
    profiles = {first: {'population_size': 7168, 'batch_size': 7168,
                        'max_dispatch_candidate_bars': 130_170_880_000},
                second: {'population_size': 8192, 'batch_size': 8192,
                         'max_dispatch_candidate_bars': 159_252_480_000}}
    queue.set_rental_gpu_profile(worker, None, profiles)
    assert queue.store.read(worker, 'intent.json')['rental_job_gpu_profiles'] == profiles
    assert queue.store.read(worker)['rental_job_gpu_profiles'] == profiles
    with pytest.raises(VastError) as exc:
        queue.set_rental_gpu_profile(worker, None, {'d' * 32: profiles[first]})
    assert exc.value.status == 409
    with pytest.raises(VastError) as exc:
        queue.set_rental_gpu_profile(worker, None, {first: None})
    assert exc.value.status == 422
    queue.store.update(first, status='completed')
    with pytest.raises(VastError) as exc:
        queue.set_rental_gpu_profile(worker, None, profiles)
    assert exc.value.status == 409
    assert queue.store.read(worker, 'intent.json')['rental_job_gpu_profiles'] == profiles


def test_reserved_rental_profile_cannot_select_incompatible_waiting_job(queue):
    """An older rental rejects a per-job profile for a new HSL snapshot."""
    from backend.vast.vast_provider import VastError
    queue, worker = queue
    queue.store.update(worker, awaiting_queue_start=True)
    intent = queue.store.read(worker, 'intent.json')
    intent.update(image='ghcr.io/msei99/pbgui-pb8-worker@sha256:47032b1e42076555a29909a9b888cd24efb69dec6ccd80d06ac26b0bc653ac99',
                  pb8_revision='00ce7d0ddf123071ae67db149753d6b3619f52ac')
    write_json(queue.store.directory(worker) / 'intent.json', intent)
    first = 'b' * 32
    config = queue.store.read(first, 'input/optimize.json')
    config['bot']['long'].setdefault('hsl', {})['scale_budget_with_excess_allowance'] = True
    write_json(queue.store.directory(first) / 'input/optimize.json', config)
    before = queue.store.read(worker, 'intent.json')
    with pytest.raises(VastError):
        queue.set_rental_gpu_profile(worker, None, {first: {
            'population_size': 7168, 'batch_size': 7168,
            'max_dispatch_candidate_bars': 130_170_880_000}})
    assert queue.store.read(worker, 'intent.json') == before
    assert queue.store.read(first)['status'] == 'ready'

def test_completed_calibration_worker_cleans_up_without_claiming_normal_job(queue):
    """An isolated calibration rental can never fall through to ordinary queue work."""
    queue, worker = queue
    calibration = 'b' * 32
    queue.store.update(worker, calibration_job_id=calibration, active_job=calibration)
    queue.store.update(calibration, kind='calibration', status='completed', lease_id=worker)
    assert worker_step(queue, worker, now=100) is None
    assert queue.store.read(worker, 'control.json')['cleanup'] is True
    assert queue.store.read('c' * 32)['status'] == 'ready'
    assert queue.store.read('c' * 32).get('lease_id') is None


def test_idle_timeout_and_new_job_cancel_countdown(queue):
    """The queue waits five minutes and resumes the same worker when work arrives."""
    queue, worker = queue
    for row in queue.waiting(): queue.store.update(row['id'], status='completed')
    assert worker_step(queue, worker, now=100) is None
    assert not queue.store.read(worker, 'control.json')['cleanup']
    queue.store.update('b'*32, status='ready')
    assert worker_step(queue, worker, now=350) == 'b'*32
    assert queue.store.read(worker)['idle_since'] is None
    queue.store.update('b'*32, status='completed')
    worker_step(queue, worker, now=400)
    worker_step(queue, worker, now=700)
    assert queue.store.read(worker, 'control.json')['cleanup']


def test_deadline_idle_policy_keeps_reusable_worker(queue):
    """Deadline retention never requests cleanup merely because the queue is idle."""
    queue, worker = queue
    for row in queue.waiting():
        queue.store.update(row['id'], status='completed')
    queue.store.update(worker, idle_seconds=-1)
    assert worker_step(queue, worker, now=100) is None
    assert worker_step(queue, worker, now=9_000) is None
    assert not queue.store.read(worker, 'control.json')['cleanup']


@pytest.mark.parametrize('phase', ['validate', 'evaluate', 'select', 'optimize', 'baseline', 'bootstrap'])
def test_active_loop_reserves_worker_between_rounds(queue, monkeypatch, phase):
    """Local comparisons and AI decisions retain the rental past its idle timeout."""
    from backend.loops.pb8_loop_store import LoopStore
    queue, worker = queue
    loop_id, owner = 'd'*32, 'e'*32
    loop = {'status':'running', 'phase':phase, 'deadline':9000}
    monkeypatch.setattr(LoopStore, 'read', lambda self, found_owner, found_id: loop)
    queue.store.update(worker, loop_id=loop_id, loop_owner=owner, idle_seconds=0)
    for job in queue.waiting():
        queue.store.update(job['id'], status='completed')
    for now in [100, 1000]:
        assert worker_step(queue, worker, now=now) is None
        assert queue.store.read(worker)['status']=='reserved'
        assert queue.store.read(worker)['idle_since'] is None
        assert not queue.store.read(worker, 'control.json')['cleanup']
    queue.store.update('b'*32, status='ready', loop_id=loop_id, loop_owner=owner)
    assert worker_step(queue, worker, now=1100)=='b'*32
    assert queue.store.read('b'*32)['lease_id']==worker
    assert queue.store.read(worker)['deadline']==10000


@pytest.mark.parametrize('status', ['paused', 'finishing', 'completed', 'failed', 'stopping', 'stopped'])
def test_inactive_loop_resumes_worker_idle_policy(queue, monkeypatch, status):
    """Finishing or pausing a loop does not retain an idle rental indefinitely."""
    from backend.loops.pb8_loop_store import LoopStore
    queue, worker = queue
    loop = {'status':'running', 'deadline':9000}
    monkeypatch.setattr(LoopStore, 'read', lambda *args: loop)
    queue.store.update(worker, loop_id='d'*32, loop_owner='e'*32)
    for job in queue.waiting():
        queue.store.update(job['id'], status='completed')
    worker_step(queue, worker, now=100)
    loop['status']=status
    worker_step(queue, worker, now=1000)
    assert queue.store.read(worker)['idle_since']==1000
    worker_step(queue, worker, now=1300)
    assert queue.store.read(worker, 'control.json')['cleanup']


@pytest.mark.parametrize('boundary', ['stop', 'cleanup', 'rental_deadline', 'loop_deadline', 'missing_loop'])
def test_loop_retention_honors_cleanup_and_deadlines(queue, monkeypatch, boundary):
    """Retention cannot bypass a stop, a deadline, or missing loop authorization."""
    from backend.loops.pb8_loop_store import LoopStore
    queue, worker = queue
    loop = {'status':'running', 'deadline':150 if boundary=='loop_deadline' else 9000}
    def read_loop(*args):
        """Resolve isolated loop state or simulate deleted authorization."""
        if boundary=='missing_loop':
            raise FileNotFoundError('Loop removed')
        return loop
    monkeypatch.setattr(LoopStore, 'read', read_loop)
    queue.store.update(worker, loop_id='d'*32, loop_owner='e'*32, idle_seconds=0)
    for job in queue.waiting():
        queue.store.update(job['id'], status='completed')
    if boundary in {'stop','cleanup'}:
        queue.store.control(worker, boundary)
    worker_step(queue, worker, now=9800 if boundary=='rental_deadline' else 100)
    assert queue.store.read(worker, 'control.json')['cleanup']


def test_stop_job_does_not_mark_complete_before_collection(queue):
    """Cancellation cannot release the GPU while an old process still runs."""
    queue, worker = queue
    first = worker_step(queue, worker, now=100)
    queue.store.control(first, 'stop')
    assert queue.store.read(first)['status'] == 'provisioning'
    assert worker_step(queue, worker, now=110) == first
    assert not queue.store.read(worker, 'control.json')['cleanup']


def test_pause_and_end_never_start_next_job(queue):
    """A paused or ending rental cannot consume ready jobs."""
    queue, worker = queue
    queue.update(paused=True)
    assert worker_step(queue, worker, now=100) is None
    queue.store.control(worker, 'stop')
    assert worker_step(queue, worker, now=101) is None
    assert queue.store.read(worker, 'control.json')['cleanup']
    assert len(queue.waiting()) == 2


def test_rental_deadline_does_not_dispatch_more_jobs(queue):
    """Leave time for cleanup and retain waiting jobs for a future authorized rent."""
    queue, worker = queue
    assert worker_step(queue, worker, now=9800) is None
    assert len(queue.waiting()) == 2
    assert queue.store.read(worker, 'control.json')['cleanup']


def test_public_payload_never_sends_registry_credentials():
    """Even legacy saved registry credentials cannot leak into public rentals."""
    payload = rental_payload({'id':'a'*32,'image':IMAGE,'label':'pbgui-vast-'+'a'*32,
                             'deadline':10000,'offer':{'disk_gb':40}}, 'legacy_private_token')
    assert 'image_login' not in payload
    assert 'legacy_private_token' not in json.dumps(payload)
    assert len(payload['onstart'].encode()) < 1024
    assert 'cp /opt/pbgui/worker.py /work/pbgui/worker.py' in payload['onstart']
    assert 'b64decode' not in payload['onstart']


def test_cache_is_shared_and_revalidates_content(tmp_path, monkeypatch):
    """Two jobs reuse verified data but reject a corrupted shared blob."""
    root = tmp_path/'worker'; root.mkdir(); (root/'cache').mkdir()
    first = root/'jobs'/'first'; first.mkdir(parents=True)
    blob = first/'data'; blob.write_bytes(b'market-data')
    digest = cloud_worker.file_hash(blob)
    (root/'cache'/digest).write_bytes(blob.read_bytes())
    manifest = {'files':[{'path':'ohlcv/a.npz','bytes':11,'sha256':digest}]}
    monkeypatch.setattr(cloud_worker,'GUARD_ROOT',root)
    for name in ('first','second'):
        jobroot = root/'jobs'/name; jobroot.mkdir(exist_ok=True)
        (jobroot/'cache-request.json').write_text(json.dumps(manifest))
        monkeypatch.setattr(cloud_worker,'ROOT',jobroot)
        assert cloud_worker.cache_missing() == {'missing':[]}
    (root/'cache'/digest).write_bytes(b'bad')
    assert cloud_worker.cache_missing() == {'missing':[digest]}


def test_cached_worker_input_is_hard_linked_after_verification(tmp_path):
    """Reused immutable input must avoid another multi-gigabyte byte copy."""
    cached = tmp_path / 'cache' / 'blob'
    cached.parent.mkdir()
    cached.write_bytes(b'market-data')
    target = tmp_path / 'job' / 'ohlcv' / 'a.npz'
    checksum = cloud_worker.file_hash(cached)
    cloud_worker.install_cached_file(target, cached, cached.stat().st_size, checksum)
    assert target.read_bytes() == b'market-data'
    assert target.stat().st_ino == cached.stat().st_ino


def test_cached_worker_input_rejects_corruption(tmp_path):
    """A wrong cache key cannot be linked into a prepared optimizer job."""
    cached = tmp_path / 'cache' / 'blob'
    cached.parent.mkdir()
    cached.write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='missing or corrupt'):
        cloud_worker.install_cached_file(tmp_path / 'job' / 'a.npz', cached, 7, '0' * 64)


def test_config_queue_honors_cloud_target_without_local_cuda(tmp_path, monkeypatch):
    """Queue Selected uses the saved cloud target and bypasses local CUDA checks."""
    from contextlib import nullcontext
    from types import SimpleNamespace
    from api import optimize_v8
    from backend.vast import vast_jobs
    config = {'pbgui':{'execution':'vast'},'optimize':{'iters':512,'n_cpus':4}}
    path = tmp_path/'config.json'; path.write_text(json.dumps(config))
    monkeypatch.setattr(optimize_v8,'_config_lock',nullcontext)
    monkeypatch.setattr(optimize_v8,'_config_file',lambda name:path)
    monkeypatch.setattr(optimize_v8,'load_pb8_config',lambda path:config)
    monkeypatch.setattr(optimize_v8,'_results_root',lambda:tmp_path/'optimize_results')
    monkeypatch.setattr(optimize_v8,'PBGDIR',str(tmp_path))
    def no_local_cuda(*args, **kwargs):
        """Fail if the local optimizer backend validator is incorrectly invoked."""
        raise AssertionError('Local CUDA validation must not run')
    monkeypatch.setattr(optimize_v8,'_validate_optimize_backend',no_local_cuda)
    calls=[]
    monkeypatch.setattr(vast_jobs,'JobStore',lambda:SimpleNamespace(prepare=lambda *args:calls.append(args) or {'id':'b'*32}))
    result=optimize_v8.add_to_queue({'name':'cloud-config'},session=None)
    assert result == {'ok':True,'filename':'b'*32,'execution':'vast'}
    assert calls[0][0] == 'cloud-config'
    assert calls[0][-3:] == (512,4,False)


def test_private_image_blocks_before_any_provider_call(queue, monkeypatch):
    """Image publication failures never cause a paid instance request."""
    from backend.vast import vast_jobs
    from backend.vast import vast_image
    from backend.vast.vast_provider import VastError
    queue, worker = queue
    queue.store.update(worker,rental_state='deletion_verified')
    monkeypatch.setattr('backend.vast.vast_queue.preflight_local_metadata', lambda *args: None)
    monkeypatch.setattr(vast_jobs,'services_available',lambda:True)
    def unavailable(*args):
        """Simulate an inaccessible public manifest."""
        raise VastError('Image not public',409)
    monkeypatch.setattr(vast_image,'require_public_image',unavailable)
    def no_provider(*args):
        """No account or rental call is allowed before image verification."""
        raise AssertionError('Provider called before image verification')
    monkeypatch.setattr(vast_jobs,'VastClient',no_provider)
    with pytest.raises(VastError,match='Image not public'):
        queue.start({'id':42,'machine_id':70,'price_hour_usd':.15,'cuda_max_good':13, 'compute_cap': 860,'disk_gb':40,'cpu_cores':8},1,1,300)
    assert queue.worker()['id'] == worker
    assert queue.worker()['rental_state'] == 'deletion_verified'
    assert not queue.workers()


def test_recover_claim_after_controller_crash(queue):
    """A crash between claim persistence and worker update cannot orphan a job."""
    queue, worker = queue
    queue.store.update('b'*32,lease_id=worker,status='provisioning')
    assert worker_step(queue,worker,now=100)=='b'*32
    assert queue.store.read(worker)['active_job']=='b'*32
    assert queue.store.read('c'*32)['status']=='ready'


def test_repeated_start_reuses_authorization_and_reserves_remaining_budget(queue, monkeypatch):
    """One queue start creates one pair of supervisors and keeps spare transfer budget."""
    from types import SimpleNamespace
    from backend.vast import vast_jobs
    from backend.vast import vast_image
    queue, previous = queue
    queue.store.update(previous, rental_state='deletion_verified')
    monkeypatch.setattr('backend.vast.vast_queue.preflight_local_metadata', lambda *args: None)
    monkeypatch.setattr(vast_jobs, 'services_available', lambda: True)
    monkeypatch.setattr(vast_image, 'require_public_image', lambda image: None)
    monkeypatch.setattr(vast_jobs, 'VastCredentialStore', lambda root: SimpleNamespace(secrets=lambda:{'api_key':'fake','generation':1}))
    monkeypatch.setattr(vast_jobs, 'VastClient', lambda key: SimpleNamespace(account=lambda:{'balance_usd':10}))
    launches=[]
    monkeypatch.setattr(queue.store,'launch_service',lambda identifier,mode:launches.append((identifier,mode)))
    offer={'id':42,'machine_id':70,'price_hour_usd':.15,'cuda_max_good':13, 'compute_cap': 860,'disk_gb':40,'cpu_cores':8,
           'download_gb_usd':.01,'upload_gb_usd':.01}
    first=queue.start(offer,1,1,300)
    second=queue.start(offer,1,1,300)
    assert first['id']==second['id']
    assert launches==[(first['id'],'run'),(first['id'],'guard')]
    intent=queue.store.read(first['id'],'intent.json')
    assert intent['transfer_reserve_usd']==pytest.approx(.85)
    assert intent['deadline']-intent['accepted_at']==3600
    assert first['allocated_cpus']==8


def test_remove_waiting_job_prevents_claim_and_preserves_artifacts(queue):
    """Queue removal is durable, idempotent and leaves job data intact."""
    queue, worker = queue
    identifier = 'b' * 32
    assert queue.remove_job(identifier)['deleted']
    assert queue.remove_job(identifier)['deleted']
    assert queue.store.directory(identifier).exists()
    assert queue.store.read(identifier)['status'] == 'cancelled'
    assert worker_step(queue, worker, now=100) == 'c' * 32


def test_purge_job_history_removes_lineage_but_keeps_performance(queue):
    """Job deletion preserves independent measurements for every retry."""
    from backend.vast.vast_performance import PerformanceHistory
    queue, _ = queue
    original = 'b' * 32
    retry = 'd' * 32
    directory = ensure_private_directory(queue.store.root / 'jobs' / retry)
    write_json(directory / 'state.json', {'id': retry, 'kind': 'job', 'status': 'failed',
               'rental_state': 'none', 'requeue_from': original, 'created_at': 4})
    history = PerformanceHistory(queue.store.root)
    for identifier in (original, retry):
        history.record({'id': identifier, 'captured_at': 100, 'source_generation': 1,
                        'workload': {'fingerprint': identifier}, 'hardware': {}}, [], None)

    result = queue.purge_job_history(retry)

    assert result['purged_ids'] == [original, retry]
    assert not (queue.store.root / 'jobs' / original).exists()
    assert not (queue.store.root / 'jobs' / retry).exists()
    assert history.get(original) is not None
    assert history.get(retry) is not None


def test_purge_job_history_rejects_lineage_with_active_attempt(queue):
    """History deletion validates the complete retry lineage before changing any attempt."""
    from backend.vast.vast_provider import VastError
    queue, _ = queue
    original = 'b' * 32
    retry = 'd' * 32
    directory = ensure_private_directory(queue.store.root / 'jobs' / retry)
    write_json(directory / 'state.json', {'id': retry, 'kind': 'job', 'status': 'running',
               'rental_state': 'none', 'requeue_from': original, 'created_at': 4})

    with pytest.raises(VastError, match='Stop every retry attempt'):
        queue.purge_job_history(original)

    assert queue.store.directory(original).exists()
    assert queue.store.directory(retry).exists()
    assert not queue.store.read(original).get('deleted_at')


def test_legacy_deleted_jobs_are_purged_without_touching_visible_retry(queue):
    """Startup recovery removes old tombstones but preserves a visible retry lineage."""
    from backend.vast.vast_performance import PerformanceHistory

    queue, _ = queue
    original = 'b' * 32
    retry = 'c' * 32
    obsolete = 'd' * 32
    queue.store.update(original, status='cancelled', deleted_at=1)
    queue.store.update(retry, requeue_from=original)
    directory = ensure_private_directory(queue.store.root / 'jobs' / obsolete)
    write_json(directory / 'state.json', {
        'id': obsolete, 'kind': 'job', 'status': 'failed',
        'rental_state': 'none', 'deleted_at': 1, 'created_at': 3,
    })
    (directory / 'input.tar.gz').write_bytes(b'old input')
    history = PerformanceHistory(queue.store.root)
    history.record({'id': obsolete, 'captured_at': 100, 'source_generation': 1,
                    'workload': {'fingerprint': obsolete}, 'hardware': {}}, [], None)

    removed, retained, failed = queue.recover_deleted_job_histories()

    assert removed == [obsolete]
    assert retained == 1
    assert failed == []
    assert history.get(obsolete) is not None
    assert not directory.exists()
    assert queue.store.directory(original).exists()
    assert queue.store.directory(retry).exists()

    queue.store.update(retry, status='cancelled', deleted_at=2)
    removed, retained, failed = queue.recover_deleted_job_histories()
    assert set(removed) == {original, retry}
    assert retained == 0
    assert failed == []


def test_legacy_deleted_active_job_is_retained(queue):
    """A stale deletion marker cannot remove a running job."""
    queue, _ = queue
    identifier = 'b' * 32
    queue.store.update(identifier, status='running', deleted_at=1)
    removed, retained, failed = queue.recover_deleted_job_histories()
    assert removed == []
    assert retained == 1
    assert failed == []
    assert queue.store.directory(identifier).exists()

def test_deleted_parent_of_completed_retry_is_purged(queue):
    """A completed visible retry no longer needs the deleted parent's snapshot."""
    queue, worker = queue
    original, retry = 'b' * 32, 'c' * 32
    queue.store.update(original, status='cancelled', deleted_at=1, lease_id=worker)
    queue.store.update(retry, status='completed', requeue_from=original, lease_id=worker)
    (queue.store.directory(original) / 'input.tar.gz').write_bytes(b'old input')

    removed, retained, failed = queue.recover_deleted_job_histories()

    assert removed == [original]
    assert retained == 0
    assert failed == []
    assert not (queue.store.root / 'jobs' / original).exists()
    assert queue.store.directory(retry).exists()


def test_closed_unreferenced_workers_are_purged(queue):
    """Retain visible-job leases and active rentals, but clear a stale current worker."""
    queue, worker = queue
    orphan = 'd' * 32
    directory = ensure_private_directory(queue.store.root / 'jobs' / orphan)
    write_json(directory / 'state.json', {'id': orphan, 'kind': 'worker',
               'status': 'completed', 'rental_state': 'deletion_verified', 'created_at': 4})
    queue.store.update(worker, status='completed', rental_state='deletion_verified')
    queue.store.update('b' * 32, status='completed', lease_id=orphan)
    queue.update(selected_offer={'id': 1})

    removed, failed = queue.recover_orphaned_workers()

    assert removed == [worker]
    assert failed == []
    assert queue.read()['worker_id'] is None
    assert queue.read()['selected_offer'] is None
    assert not (queue.store.root / 'jobs' / worker).exists()
    assert queue.store.directory(orphan).exists()
    assert queue.store.directory('b' * 32).exists()


def test_purge_job_histories_batches_independent_jobs(queue):
    """Bulk deletion scans and removes independent queue entries together."""
    queue, _ = queue

    result = queue.purge_job_histories(['b' * 32, 'c' * 32])

    assert result['requested_ids'] == ['b' * 32, 'c' * 32]
    assert result['purged_ids'] == ['b' * 32, 'c' * 32]
    assert not (queue.store.root / 'jobs' / ('b' * 32)).exists()
    assert not (queue.store.root / 'jobs' / ('c' * 32)).exists()



@pytest.mark.parametrize('cleanup_fails', [False, True])
def test_purge_keeps_queue_readable_and_unlocked_during_snapshot_cleanup(queue, monkeypatch, cleanup_fails):
    """Slow or failed snapshot deletion cannot break polling or block another job."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    import shutil
    from backend.vast.vast_provider import VastError

    queue, worker = queue
    preparing = queue.store.create_preparation('preparing', 100, 4, False)['id']
    cleanup_started, release_cleanup = Event(), Event()
    original_rmtree = shutil.rmtree

    def slow_cleanup(directory):
        """Pause after removing state, as happens during a large recursive delete."""
        (directory / 'state.json').unlink()
        cleanup_started.set()
        assert release_cleanup.wait(5)
        if cleanup_fails:
            raise OSError('Simulated cleanup failure')
        original_rmtree(directory)

    monkeypatch.setattr('backend.vast.vast_queue.shutil.rmtree', slow_cleanup)
    with ThreadPoolExecutor(max_workers=2) as executor:
        deletion = executor.submit(queue.purge_job_histories, ['b' * 32, 'c' * 32])
        try:
            assert cleanup_started.wait(5)
            assert {row['id'] for row in queue.store.list()} == {worker, preparing}
            updated = executor.submit(queue.update, paused=True).result(timeout=2)
            assert updated['paused'] is True
            assert queue.store.update(preparing, input_progress={'stage': 'copying'})['status'] == 'preparing'
        finally:
            release_cleanup.set()
        if cleanup_fails:
            with pytest.raises(VastError, match='could not be removed completely'):
                deletion.result(timeout=5)
            monkeypatch.setattr('backend.vast.vast_queue.shutil.rmtree', original_rmtree)
            assert queue.recover_staged_deletions() == (2, [])
            assert not list((queue.root / 'jobs').glob('.*.delete-*'))
        else:
            assert deletion.result(timeout=5)['purged_ids'] == ['b' * 32, 'c' * 32]
            assert queue.recover_staged_deletions() == (0, [])
            assert not list((queue.root / 'jobs').glob('.*.delete-*'))
    assert {row['id'] for row in queue.store.list()} == {worker, preparing}


def test_remove_claimed_job_is_rejected(queue):
    """A scheduler claim cannot be hidden by a subsequent deletion request."""
    from backend.vast.vast_provider import VastError
    queue, worker = queue
    identifier = worker_step(queue, worker, now=100)
    with pytest.raises(VastError, match='Stop the job'):
        queue.remove_job(identifier)
    with pytest.raises(VastError, match='Stop the job'):
        queue.remove_job(worker)
    assert not queue.store.read(identifier).get('deleted_at')


@pytest.mark.parametrize('change', [None, 'active', 'unverified', 'claimed', 'missing', 'wrong-owner', 'own-rental'])
def test_waiting_job_with_ended_lease_can_only_be_purged_after_verified_release(queue, change):
    """Closed old leases cannot strand queue history or weaken active-rental protection."""
    from backend.vast.vast_provider import VastError
    from backend.vast.vast_queue import can_remove_job
    queue, worker = queue
    identifier = 'b' * 32
    queue.store.update(worker, status='completed', rental_state='deletion_verified', active_job=None)
    queue.store.update(identifier, status='ready', lease_id=worker)
    if change == 'active':
        queue.store.update(worker, status='running', rental_state='active')
    elif change == 'unverified':
        queue.store.update(worker, rental_state='deletion_requested')
    elif change == 'claimed':
        queue.store.update(worker, active_job=identifier)
    elif change == 'own-rental':
        queue.store.update(identifier, rental_state='active')
    row, owner = queue.store.read(identifier), queue.store.read(worker)
    if change in ('missing', 'wrong-owner'):
        owner = None if change == 'missing' else {**owner, 'id': 'f' * 32}
        assert not can_remove_job(row, owner)
        return
    assert can_remove_job(row, owner) is (change is None)
    if change is None:
        result = queue.purge_job_histories([identifier, 'c' * 32])
        assert set(result['purged_ids']) == {identifier, 'c' * 32}
        assert queue.store.read(worker)['rental_state'] == 'deletion_verified'
    else:
        with pytest.raises(VastError, match='Stop every retry attempt'):
            queue.purge_job_histories([identifier, 'c' * 32])
        assert queue.store.directory(identifier).is_dir()
        assert queue.store.directory('c' * 32).is_dir()


def test_convergence_preferences_are_frozen_at_dispatch(queue):
    """Setup changes affect subsequent jobs, never an already claimed run."""
    from backend.vast.vast_convergence import DEFAULTS
    queue, worker = queue
    settings = {**DEFAULTS, 'convergence_enabled': True, 'convergence_patience': 256}
    queue.update(gpu_preferences=settings)
    first = worker_step(queue, worker, now=100)
    assert queue.store.read(first)['convergence_config'] == settings
    queue.update(gpu_preferences={**settings, 'convergence_enabled': False})
    assert worker_step(queue, worker, now=150) == first
    assert queue.store.read(first)['convergence_config'] == settings
    queue.store.update(first, status='completed')
    second = worker_step(queue, worker, now=200)
    assert not queue.store.read(second)['convergence_config']['convergence_enabled']


@pytest.mark.parametrize('explicit', [None, 512])
def test_native_dispatch_uses_candidate_defaults_and_preserves_explicit_job_settings(queue, monkeypatch, explicit):
    """Isolate dispatch from native dataset preparation while retaining real queue persistence."""
    from backend.optimize.optimize_convergence import DEFAULTS
    queue, worker = queue
    queue.store.update(worker, runtime='pb9')
    for identifier in ['b' * 32, 'c' * 32]:
        queue.store.update(identifier, runtime='pb9')
    monkeypatch.setattr('backend.vast.vast_queue.preflight_gpu_snapshots', lambda store, candidates: candidates)
    monkeypatch.setattr('backend.vast.vast_queue.worker_compatible_jobs', lambda store, candidates, **kwargs: candidates)
    queue.update(gpu_preferences={**DEFAULTS, 'convergence_enabled': True})
    if explicit is not None:
        write_json(queue.store.directory('b' * 32) / 'intent.json', {
            **queue.store.read('b' * 32, 'intent.json'), 'convergence_config': DEFAULTS})
    first = worker_step(queue, worker, now=100)
    assert first == 'b' * 32
    assert queue.store.read(first)['convergence_config']['convergence_patience'] == (32768 if explicit is None else 512)
    queue.update(pb9_convergence_preferences={**DEFAULTS, 'convergence_patience': 1024})
    assert worker_step(queue, worker, now=150) == first
    assert queue.store.read(first)['convergence_config']['convergence_patience'] == (32768 if explicit is None else 512)


def test_invalid_default_stagnation_preferences_wait_without_crashing_dispatch(queue):
    """Malformed saved controls cannot claim a job or crash the shared controller step."""
    queue, worker = queue
    queue.update(gpu_preferences={'convergence_patience': 0})
    assert worker_step(queue, worker, now=100) is None
    assert 'invalid stagnation settings' in queue.store.read('b' * 32)['error']
    assert queue.store.read('b' * 32)['status'] == 'ready'


def test_new_dispatch_resets_setup_timer_but_recovery_does_not(queue):
    """A fresh dispatch gets a setup window; polling never extends it or the lease."""
    queue, worker = queue
    job = 'b' * 32
    queue.store.update(job, setup_started_at=1, worker_ready=True, uploaded=False)
    assert worker_step(queue, worker, now=1500) == job
    assert queue.store.read(job)['setup_started_at'] is None
    queue.store.update(job, setup_started_at=1501)
    assert worker_step(queue, worker, now=1600) == job
    assert queue.store.read(job)['setup_started_at'] == 1501
    assert queue.store.read(worker)['deadline'] == 10000


def test_manual_rental_waits_for_start_and_then_uses_idle_policy(queue, monkeypatch):
    """Reservation survives idle timeout but releases normally after the first run."""
    queue, worker = queue
    queue.update(paused=True)
    queue.store.update(worker, awaiting_queue_start=True, idle_seconds=0)
    assert worker_step(queue, worker, now=100) is None
    assert worker_step(queue, worker, now=1000) is None
    assert not queue.store.read(worker, 'control.json')['cleanup']
    assert queue.store.read(worker)['status'] == 'reserved'
    monkeypatch.setattr(queue.store, 'launch_service', lambda *args: None)
    queue.worker_action(worker, 'start')
    assert worker_step(queue, worker, now=1001) == 'b'*32
    assert queue.store.read(worker)['awaiting_queue_start'] is False
    for item in ('b'*32, 'c'*32):
        queue.store.update(item, status='completed')
    worker_step(queue, worker, now=1002)
    assert queue.store.read(worker, 'control.json')['cleanup']


def test_resume_repairs_manual_reservation_after_partial_start(queue, monkeypatch):
    """Resume clears the manual start gate even when the queue is already unpaused."""
    queue, worker = queue
    queue.update(paused=False)
    queue.store.update(worker, awaiting_queue_start=True, status='reserved')
    monkeypatch.setattr(queue.store, 'launch_service', lambda *args: None)
    queue.action('resume')
    assert queue.read()['paused'] is False
    assert queue.store.read(worker)['awaiting_queue_start'] is False


@pytest.mark.parametrize('stop,now', [(True, 100), (False, 9900)])
def test_manual_rental_can_end_and_cannot_outlive_deadline(queue, stop, now):
    """Manual reservation never suppresses explicit release or deadline cleanup."""
    queue, worker = queue
    queue.update(paused=True)
    queue.store.update(worker, awaiting_queue_start=True)
    if stop:
        queue.store.control(worker, 'stop')
    worker_step(queue, worker, now=now)
    assert queue.store.read(worker, 'control.json')['cleanup']


@pytest.mark.parametrize('expired_bundle', [False, True])
def test_missing_local_metadata_blocks_rental_before_worker_creation(preparation, tmp_path, monkeypatch, expired_bundle):
    """Genuinely admitted input still cannot rent with missing or expired metadata."""
    from backend.vast import vast_market_cache
    from backend.vast import vast_queue
    from backend.vast.vast_ohlcv_integrity import require_manifest_proof
    from backend.vast.vast_provider import VastError

    p = preparation
    store, row = p.store, p.run()
    assert row['status'] == 'ready' and row['rental_state'] == 'none'
    manifest = require_manifest_proof(store, row['id'])
    assert len(manifest['files']) == 2
    immutable = {name: (store.directory(row['id']) / name).read_bytes() for name in
                 ('input/manifest.json', 'input/optimize.json', 'input.tar.gz')}
    market_root = tmp_path / 'data/coindata'
    shutil.copytree(p.mapping, market_root / 'bybit')
    monkeypatch.setattr(vast_queue, 'PROJECT', tmp_path)
    monkeypatch.setattr(vast_market_cache, 'MARKET_ROOT', market_root)

    rental_calls = []
    refresh_calls = []
    def unavailable(exchange):
        """A failed public refresh stays before rental admission, without real HTTP."""
        refresh_calls.append(exchange)
        raise OSError('isolated public endpoint unavailable')
    monkeypatch.setattr(vast_market_cache, '_fetch_public_markets', unavailable)
    monkeypatch.setattr(vast_market_cache, '_REFRESH_FAILURES', {})
    def start(*args, **kwargs):
        """Fail at the local rental boundary before any provider or supervisor access."""
        rental_calls.append(args)
        pytest.fail('Metadata rejection must precede rental startup')

    monkeypatch.setattr(store, 'start', start)
    if expired_bundle:
        # Age the real proof without rewriting/resealing its immutable snapshot.
        expired = manifest['metadata_snapshot']['markets']['bybit']['fetched_at'] + 86401
        monkeypatch.setattr(time, 'time', lambda: expired)
        reason = 'Queue a cloud optimizer config first'
    else:
        (market_root / 'bybit/ccxt_markets.json').unlink()
        reason = 'Public market metadata refresh failed for bybit'
    queue = CloudQueue(store)
    with pytest.raises(VastError, match=reason):
        queue.start({'id': 42, 'machine_id': 70}, 1, 1, 300)
    if expired_bundle:
        failed = store.read(row['id'])
        assert failed['status'] == 'failed'
        assert 'Prepared market metadata is missing or expired' in failed['error']
    assert rental_calls == []
    assert refresh_calls == ([] if expired_bundle else ['bybit'])
    assert not any(item.get('kind') == 'worker' for item in store.list())
    assert queue.worker() is None
    assert queue.read().get('worker_id') is None
    assert all((store.directory(row['id']) / name).read_bytes() == data for name, data in immutable.items())


def test_rent_without_jobs_starts_services_immediately(tmp_path, monkeypatch):
    """Two explicit rentals get separate supervisors and remain reserved."""
    queue = CloudQueue(JobStore(tmp_path/'vast'))
    calls = []
    def start(identifier, offer, hours, budget):
        """Capture the rental boundary without launching real services."""
        calls.append(identifier)
        return queue.store.update(identifier, rental_state='creation_pending', offer_id=offer['id'])
    monkeypatch.setattr(queue.store, 'start', start)
    first = queue.start({'id':123, 'machine_id':70}, 1, 1, 300, manual=True)
    with pytest.raises(Exception, match='reserved GPU rental'):
        queue.start({'id':456, 'machine_id':71}, 1, 1, 300, manual=True)
    queue.store.update(first['id'], awaiting_queue_start=False)
    second = queue.start({'id':456, 'machine_id':71}, 1, 1, 300, manual=True)
    assert calls == [first['id'], second['id']]
    assert second['id'] != first['id']
    assert second['awaiting_queue_start']
    assert queue.read()['paused']
    queue.store.update(second['id'], awaiting_queue_start=False)
    with pytest.raises(Exception, match='already rented'):
        queue.start({'id':456, 'machine_id':71}, 1, 1, 300, manual=True)


def test_deleted_worker_finishes_claimed_job_and_preserves_waiting_queue(queue):
    """Release a disappeared lease even when its job controller has not returned."""
    queue, worker = queue
    claimed = worker_step(queue, worker, now=100)
    queue.store.update(claimed, status='running', result_path='saved-local-snapshot')
    queue.store.update(worker, rental_state='deletion_verified', rental_end_reason='provider_instance_missing')
    assert worker_step(queue, worker, now=110) is None
    assert queue.store.read(claimed)['status'] == 'failed'
    assert queue.store.read(claimed)['result_path'] == 'saved-local-snapshot'
    assert 'disappeared' in queue.store.read(claimed)['error']
    assert queue.store.read('c'*32)['status'] == 'ready'
    assert queue.store.read(worker)['active_job'] is None
    assert queue.store.read(worker)['rental_state'] == 'deletion_verified'
    assert queue.read()['paused']
    assert worker_step(queue, worker, now=120) is None


def test_rejected_worker_creation_explains_that_no_instance_existed(queue):
    """A calibration claim receives the provider create failure, not a disappearance."""
    queue, worker = queue
    claimed = worker_step(queue, worker, now=100)
    queue.store.update(worker, rental_state='deletion_verified',
                       rental_end_reason='provider_creation_failed',
                       creation_error='Vast request failed (HTTP 400)')
    assert worker_step(queue, worker, now=110) is None
    error = queue.store.read(claimed)['error']
    assert 'Rental was not created: Vast request failed (HTTP 400)' in error
    assert 'select another host' in error
    assert 'disappeared' not in error


def test_deleted_worker_keeps_collected_results_recoverable(queue):
    """An interrupted local import retains its final snapshot and retry metadata."""
    queue, worker = queue
    claimed = worker_step(queue, worker, now=100)
    queue.store.update(claimed, status='collecting', final_collected=True)
    queue.store.update(worker, rental_state='deletion_verified', rental_end_reason='provider_instance_missing')
    worker_step(queue, worker, now=110)
    job = queue.store.read(claimed)
    assert job['final_collected'] and job['status'] == 'failed'
    assert job['error'] == 'Raw results saved locally; result import needs retry'


def test_guard_closes_missing_shared_rental_without_worker_controller(queue):
    """The guard alone releases a lost shared lease and finishes its claimed job."""
    from backend.vast.vast_job_runner import guard_step
    queue, worker = queue
    claimed = worker_step(queue, worker, now=100)
    queue.store.update(worker, instance_id=123)
    intent = {**queue.store.read(worker, 'intent.json'), 'label':'pbgui-vast-'+worker,
              'accepted_at':0, 'deadline':10000}

    class MissingProvider:
        """A fresh successful empty account; no mutation method is supplied."""
        def instances(self, *, fresh=False):
            """Reject cached reads and never return an owned instance."""
            assert fresh
            return []

    assert not guard_step(queue.store, worker, MissingProvider(), intent, '', now=200)
    assert queue.store.read(claimed)['status'] not in {'failed', 'cancelled'}
    assert guard_step(queue.store, worker, MissingProvider(), intent, '', now=210)
    assert queue.store.read(worker)['rental_state'] == 'deletion_verified'
    assert queue.store.read(claimed)['status'] == 'failed'
    assert queue.read()['paused']
    assert queue.store.read('c'*32)['status'] == 'ready'
    # Re-running verification is idempotent and must not change the waiting job.
    assert guard_step(queue.store, worker, MissingProvider(), intent, '', now=220)
    assert queue.store.read('c'*32)['status'] == 'ready'


def test_second_manual_rental_preserves_running_worker_and_waits_for_start(queue, monkeypatch):
    """Another selected GPU can be rented without pausing or claiming running work."""
    from types import SimpleNamespace
    from backend.vast import vast_jobs
    from backend.vast import vast_image

    queue, original = queue
    queue.store.update(original, offer_id=10, active_job='b' * 32)
    queue.store.update('b' * 32, status='running', lease_id=original)
    from contextlib import contextmanager
    from backend.vast import vast_queue
    real_lock = vast_queue.advisory_file_lock
    queue_lock_held = [False]
    preflight_calls = []

    @contextmanager
    def tracked_lock(path):
        """Expose whether the queue lock is held during a metadata call."""
        with real_lock(path):
            if path.name == '.queue-lock':
                queue_lock_held[0] = True
            try:
                yield
            finally:
                if path.name == '.queue-lock':
                    queue_lock_held[0] = False

    def preflight(_store, _jobs, resolve_missing=True):
        """Slow resolution precedes the lock; the locked pass only validates."""
        preflight_calls.append((resolve_missing, queue_lock_held[0]))

    monkeypatch.setattr(vast_queue, 'advisory_file_lock', tracked_lock)
    monkeypatch.setattr(vast_queue, 'preflight_local_metadata', preflight)
    monkeypatch.setattr(vast_jobs, 'services_available', lambda: True)
    monkeypatch.setattr(vast_image, 'require_public_image', lambda image: None)
    monkeypatch.setattr(vast_jobs, 'VastCredentialStore', lambda root: SimpleNamespace(
        secrets=lambda: {'api_key': 'fake', 'generation': 1}))
    monkeypatch.setattr(vast_jobs, 'VastClient', lambda key: SimpleNamespace(
        account=lambda: {'balance_usd': 10}))
    launches = []
    monkeypatch.setattr(queue.store, 'launch_service', lambda identifier, mode: launches.append((identifier, mode)))
    offer = {'id': 42, 'machine_id': 70, 'price_hour_usd': .15, 'cuda_max_good': 13, 'compute_cap': 860,
             'disk_gb': 40, 'cpu_cores': 8, 'download_gb_usd': .01, 'upload_gb_usd': .01}
    second = queue.start(offer, 1, 1, 300, manual=True)
    assert second['id'] != original
    assert second['offer_id'] == 42
    assert queue.read()['paused'] is False
    assert queue.store.read(original)['active_job'] == 'b' * 32
    assert queue.store.read('c' * 32)['status'] == 'ready'
    assert worker_step(queue, second['id']) is None
    assert queue.store.read('c' * 32)['status'] == 'ready'
    queue.worker_action(second['id'], 'start')
    assert worker_step(queue, second['id']) == 'c' * 32
    assert queue.store.read('c' * 32)['lease_id'] == second['id']
    assert queue.store.read(original)['active_job'] == 'b' * 32
    assert preflight_calls == [(True, False), (False, True)]
    assert len(launches) == 4


def test_manual_start_prefers_selected_gpu_with_other_rentals_and_paused_queue(queue, monkeypatch):
    """A selected rental claims its waiting job even when another GPU keeps the pool paused."""
    queue, original = queue
    queue.store.update(original, active_job='b' * 32)
    queue.store.update('b' * 32, status='running', lease_id=original)
    selected, other_idle = 'd' * 32, 'e' * 32
    for identifier in (selected, other_idle):
        directory = ensure_private_directory(queue.store.root / 'jobs' / identifier)
        write_json(directory / 'state.json', {
            'id': identifier, 'kind': 'worker', 'status': 'reserved' if identifier == selected else 'idle',
            'rental_state': 'active', 'workers': 4, 'deadline': 10000, 'created_at': 3,
            'input_bytes': 100, 'idle_seconds': 300,
            'awaiting_queue_start': identifier == selected,
        })
        write_json(directory / 'control.json', {'stop': False, 'cleanup': False})
        intent = queue.store.read(original, 'intent.json')
        write_json(directory / 'intent.json', {**intent, 'id': identifier})
    queue.update(paused=True, worker_id=selected)
    monkeypatch.setattr(queue.store, 'launch_service', lambda *args: None)

    assert worker_step(queue, selected, now=100) is None
    queue.worker_action(selected, 'start')
    assert queue.read()['paused'] is False
    assert queue.read()['start_worker_id'] == selected
    assert worker_step(queue, other_idle, now=101) is None
    assert queue.store.read('c' * 32)['status'] == 'ready'
    assert worker_step(queue, selected, now=102) == 'c' * 32
    assert queue.store.read('c' * 32)['lease_id'] == selected
    assert queue.read()['start_worker_id'] is None
    assert queue.store.read(original)['active_job'] == 'b' * 32


def test_global_pause_cancels_selected_gpu_claim(queue, monkeypatch):
    """An explicit pool pause still prevents a manually started GPU from claiming work."""
    queue, worker = queue
    queue.update(paused=True)
    queue.store.update(worker, awaiting_queue_start=True)
    monkeypatch.setattr(queue.store, 'launch_service', lambda *args: None)
    queue.worker_action(worker, 'start')
    assert queue.read()['start_worker_id'] == worker
    queue.action('pause')
    assert queue.read()['paused'] is True
    assert queue.read()['start_worker_id'] is None
    assert worker_step(queue, worker, now=100) is None
    assert queue.store.read('b' * 32)['status'] == 'ready'


@pytest.mark.parametrize('seconds', [12,900,5400])
def test_custom_idle_timeout_obeys_saved_duration(queue, seconds):
    """Custom delays are enforced exactly like presets without provider operations."""
    queue, worker = queue
    for job in queue.waiting():
        queue.store.update(job['id'], status='completed')
    queue.store.update(worker,idle_seconds=seconds)
    worker_step(queue,worker,now=100)
    worker_step(queue,worker,now=100+seconds-1)
    assert not queue.store.read(worker,'control.json')['cleanup']
    worker_step(queue,worker,now=100+seconds)
    assert queue.store.read(worker,'control.json')['cleanup']


@pytest.mark.parametrize('seconds', [-2,True,1.5,'900'])
def test_worker_start_rejects_invalid_custom_idle_delay(queue,seconds):
    """Direct worker starts enforce integer idle policies before any rental action."""
    from backend.vast.vast_provider import VastError
    queue,_ = queue
    with pytest.raises(VastError,match='Idle timeout'):
        queue.start({'id':123},1,1,seconds)


def test_per_job_convergence_does_not_change_rental_preferences(queue):
    """Deep search uses frozen job controls without modifying shared rental defaults."""
    queue, worker = queue
    target = 'b'*32
    intent = queue.store.read(target,'intent.json')
    from backend.optimize.optimize_convergence import DEFAULTS
    config = {**DEFAULTS, 'convergence_enabled':True, 'convergence_patience':768}
    intent['convergence_config'] = config
    write_json(queue.store.directory(target)/'intent.json',intent)
    before = queue.read()
    assert worker_step(queue,worker,now=100) == target
    assert queue.store.read(target)['convergence_config'] == config
    assert queue.read() == before
