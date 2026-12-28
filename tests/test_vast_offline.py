"""Offline outage handling with real local admission and mocked paid effects."""
import json
import time
import pytest

from test_vast_approved_queue import approved_queue
from test_vast_pool import add_row
from vast_integrity_fixtures import freeze_test_proof
from backend.vast.vast_jobs import write_json, digest
from backend.vast.vast_offline import observation, handle_outage, rental_policy, remaining, resume_pending, prepare_restart
from backend.vast.vast_provider import VastError
from backend.vast.vast_queue import blocked_machine_ids, worker_step
from backend.vast.vast_single_job import execution_status, resume_authorized


@pytest.fixture
def outage(approved_queue, monkeypatch):
    """Create a paid worker with a synthetic job, without credentials or provider access."""
    queue, calls, settings, _ = approved_queue
    settings.update(auto_rent=True, offline_action='replace')
    state = queue.update(gpu_preferences=settings, paused=False, pool_enabled=True,
        pool_authorization=dict(id='a'*32, settings=settings, credential_generation=1))
    store = queue.store
    lease = add_row(queue, 1, worker=True)
    active = add_row(queue, 2)
    now = time.time()
    worker = store.update(lease, instance_id=12, host_machine_id=88, provider_status='offline',
        offline_since=now-900, provider_checked_at=now, active_job=active, rental_state='active',
        started_at=now-3600, budget_usd=5, price_hour_usd=.1,
        offline_policy=rental_policy(state, managed=True))
    write_json(store.directory(lease)/'intent.json', dict(credential_generation=1))
    config = store.read(active,'input/optimize.json')
    config['optimize'].update(iters=1000,n_cpus=4)
    write_json(store.directory(active)/'input/optimize.json',config)
    intent = store.read(active,'intent.json')
    intent.update(results_root=str(queue.root/'results'), source_config_sha256='b'*64)
    write_json(store.directory(active)/'intent.json',intent)
    freeze_test_proof(store, active)
    store.update(active, lease_id=lease, status='running', config_name='synthetic', use_adg=False,
                 iterations=1000, input_progress={'stage':'complete'}, result_partial=True)
    monkeypatch.setattr('backend.vast.vast_billing.instance_charges', lambda *_: dict(instance_id=12, amount_usd=1.25,reported_at=now))
    return queue, worker, calls


def test_restart_rejects_changed_archive(outage):
    """A corrupted original must never be linked into an approved successor."""
    queue, worker, calls = outage
    store = queue.store
    source = store.update(worker['active_job'], status='cancelled')
    (store.directory(source['id'])/'input.tar.gz').write_bytes(b'changed')
    with pytest.raises(VastError, match='integrity proof'):
        prepare_restart(store, source, worker['id'])
    assert not calls


def test_offline_observation():
    """Online, unknown and long gaps cannot inherit a prior outage timer."""
    prior = dict(provider_status='offline', provider_checked_at=1000, offline_since=50)
    assert observation(prior, 'offline', 1010)['offline_since'] == 50
    assert observation(prior, 'offline', 1200)['offline_since'] == 1200
    assert observation(prior, 'running', 1010) == dict(offline_since=None, offline_seconds=960)
    assert observation(prior, 'unknown', 1010)['offline_since'] is None


@pytest.mark.parametrize('case', ['wait','early','stop','revoked','legacy','loop'])
def test_no_unapproved_replacement(outage, case):
    """No automatic spend for wait, user cancellation, legacy leases or AI Loops."""
    queue, worker, calls = outage
    if case == 'revoked':
        queue.update(paused=True)
    elif case == 'loop':
        worker['loop_id'] = '1'*32
    elif case == 'early':
        worker['offline_since'] += 1
    elif case == 'legacy':
        worker.pop('offline_policy')
    else:
        worker['offline_policy']['action'] = case
        queue.store.update(worker['id'], offline_policy=worker['offline_policy'])
    handle_outage(queue.store, worker, worker['provider_checked_at'])
    assert queue.store.read(worker['id'],'control.json')['cleanup'] == (case in ('stop','revoked'))
    assert not queue.read().get('offline_pending') and not calls


@pytest.mark.parametrize('job_price', [None, .15])
def test_restart_after_verified_absence_only(outage, job_price):
    """One approved replacement uses a fresh job, capped budget, deadline and host exclusion."""
    queue, worker, calls = outage
    store, lease = queue.store, worker['id']
    if job_price:
        from backend.optimize.optimize_convergence import DEFAULTS
        settings = queue.read()['gpu_preferences']
        previous = dict(id='b' * 32, job_id=worker['active_job'], hours=settings['hours'], budget=5,
                        settings={**settings, 'max_price': job_price}, convergence=dict(DEFAULTS),
                        credential_generation=1, queue_pause_generation=0,
                        rental_defaults={'max_price': settings['max_price']})
        store.update(worker['active_job'], approved_start=previous)
    assert execution_status(queue,store.read(worker['active_job']))['execution_phase']=='offline'
    handle_outage(store, worker, worker['provider_checked_at'])
    resume_pending(queue)
    assert not calls and blocked_machine_ids(queue.read()) == [88]
    assert not blocked_machine_ids(queue.read(), permanent_only=True)
    from backend.vast.vast_job_runner import guard_step
    from types import SimpleNamespace
    requested = []
    now = worker['provider_checked_at']
    rows = [dict(id=12, label='worker', actual_status='offline', machine_id=88)]
    provider = SimpleNamespace(instances=lambda fresh: rows, request=lambda *args: requested.append(args))
    intent = dict(label='worker', deadline=worker['deadline'], accepted_at=now-3600)
    assert not guard_step(store,lease,provider,intent,'',now=now+10)
    assert requested == [('DELETE','/instances/12/')]
    rows.clear()
    assert not guard_step(store,lease,provider,intent,'',now=now+20)
    resume_pending(queue)
    assert not calls
    assert guard_step(store,lease,provider,intent,'',now=now+31)
    resume_pending(queue)
    old = store.read(worker['active_job'])
    assert old['result_partial'] and old['offline_successor'], old.get('error')
    child = store.read(old['offline_successor'])
    assert child['approved_start']['budget'] == 3.75
    if job_price:
        assert child['approved_start']['settings']['max_price'] == job_price
    assert not queue.waiting()
    started = resume_authorized(queue)
    assert started, store.read(child['id']).get('start_error')
    assert started['budget_usd']==3.75 and started['deadline']<=worker['deadline']
    resume_pending(queue)
    assert not resume_authorized(queue) and calls.count('offer')==1


@pytest.mark.parametrize('amount', [None, 5, 9, -1])
def test_no_budget_reset(outage, amount):
    """Missing or exhausted credit must never become a fresh allowance."""
    _,worker,_=outage
    with pytest.raises(VastError):
        remaining(worker,dict(amount_usd=amount,instance_id=12,reported_at=time.time()),time.time())


@pytest.mark.parametrize('with_seeds', [False, True])
def test_native_restart_seeds_only_local_partial(outage, monkeypatch, with_seeds):
    """PB9 successor carries the saved front without changing the frozen original."""
    from backend.vast.vast_worker_profiles import worker_profile
    from backend.vast.vast_ohlcv_integrity import seal_manifest
    queue, worker, _ = outage
    store, active = queue.store,worker['active_job']
    source=store.update(active,status='cancelled',runtime='pb9',pareto_count=int(with_seeds))
    base=store.directory(active)
    path=base/'partial-results/optimize_results/run/pareto/a.json'
    path.parent.mkdir(parents=True)
    write_json(path,{'bot':{}})
    launch=base/'input/launch_options.json'
    write_json(launch,{'mode':'fresh'})
    manifest=store.read(active,'input/manifest.json')
    profile=worker_profile('pb9')
    manifest.update(runtime='pb9',pb8_revision=profile.revision,
        files=[dict(path='launch_options.json',sha256=digest(launch),bytes=launch.stat().st_size)])
    manifest['ohlcv_integrity']=seal_manifest(manifest)
    write_json(base/'input/manifest.json',manifest)
    intent=store.read(active,'intent.json')
    intent.update(runtime='pb9',image=profile.image,pb8_revision=profile.revision,manifest_sha256=digest(base/'input/manifest.json'))
    write_json(base/'intent.json',intent)
    if not with_seeds:
        from backend.vast.vast_ohlcv_integrity import require_manifest_proof
        monkeypatch.setattr('backend.vast.vast_offline._write_input_archive',
                            lambda *a, **kw: pytest.fail('Repacked unchanged input'))
        child = prepare_restart(store, source, worker['id'])
        folder = store.directory(child['id'])
        assert child['requeue_from'] == child['snapshot_source_id'] == active
        assert (folder/'input.tar.gz').samefile(base/'input.tar.gz')
        assert not (folder/'input/launch_options.json').exists()
        assert require_manifest_proof(store, child['id']) == manifest
        assert prepare_restart(store, source, worker['id'])['id'] == child['id']
        write_json(launch, {'mode': 'changed'})
        with pytest.raises(VastError, match='bytes changed'):
            require_manifest_proof(store, child['id'])
        return
    child=prepare_restart(store,source,worker['id'])
    assert child['offline_seeds']==1
    assert json.loads((store.directory(child["id"])/"input/launch_options.json").read_text())['mode']=='pareto_seed'
    assert (store.directory(child['id'])/'input/starting_configs/0000.json').read_bytes()==path.read_bytes()
    assert json.loads(launch.read_text())['mode']=='fresh'


def test_offline_fees_pause_and_host_expiry(outage):
    """A confirmed outage freezes estimated compute charges and expires only temporary blocks."""
    from api.vast import _run_cost_estimate
    queue, worker, _ = outage
    rental = dict(active_job='job', offline_since=3700, offline_seconds=600, offer={'price_hour_usd':1})
    estimate = _run_cost_estimate(dict(id='job', setup_started_at=100), rental, 9000)
    assert estimate['compute_usd'] == pytest.approx(3000/3600)
    handle_outage(queue.store, worker, worker['provider_checked_at'])
    blocks = queue.read()['offline_blocks']
    assert blocks['88'] == worker['provider_checked_at'] + 86400
    assert blocked_machine_ids(dict(offline_blocks={'88':1}, blocked_machine_ids=[99])) == [99]


@pytest.mark.parametrize('case', ['pause','billing','account','expired','cancel'])
def test_approval_rechecked_after_cleanup(outage, monkeypatch, case):
    """A stop, changed approval, stale charges or expired lease cannot start a paid successor."""
    queue, worker, calls = outage
    store, lease = queue.store, worker['id']
    handle_outage(store, worker, worker['provider_checked_at'])
    store.update(lease, rental_state='deletion_verified')
    worker_step(queue,lease)
    if case == 'pause':
        queue.update(paused=True)
    elif case == 'billing':
        monkeypatch.setattr('backend.vast.vast_billing.instance_charges', lambda *_: None)
    elif case == 'account':
        write_json(store.directory(lease)/'intent.json', dict(credential_generation=2))
    elif case == 'cancel':
        store.control(lease,'stop')
    else:
        store.update(lease, deadline=time.time()+600)
    resume_pending(queue)
    assert store.read(lease)['offline_result']=='blocked'
    assert not resume_authorized(queue) and not calls


@pytest.mark.parametrize('rates,expected', [
    ((13000, 13000), True), ((128*1024, 13000), False), ((13000, 500000), False),
    ((500000, 13000, 13000), True), ((0, 0), True)])
def test_slow_payload_windows(rates, expected):
    """Require consecutive slow windows after the first payload instead of a lifetime average."""
    from backend.vast.vast_rsync import UploadWatch
    watch = UploadWatch()
    total = 1139837815
    for second in range(200):
        assert watch.sample(second, 0, total) is None
    count = 4096
    assert watch.sample(200, count, total) is None
    for i, rate in enumerate(rates):
        for second in range(1, 61):
            count += rate
            decision = watch.sample(200 + i * 60 + second, count, total)
            if i < len(rates)-1 or second < 60:
                assert decision is None
    assert bool(decision) == expected


@pytest.mark.parametrize('case', ['small', 'quick', 'reset', 'gap', 'finished'])
def test_upload_watch_rejects_false_positives(case):
    """A short remaining transfer, reset or interrupted observation cannot evict the GPU."""
    from backend.vast.vast_rsync import UploadWatch
    watch = UploadWatch()
    total = {'small':10_000_000, 'quick':30_000_000}.get(case, 10**9)
    for second in range(121):
        count = (second + 1) * (60000 if case == 'quick' else 13000)
        if case == 'gap' and 40 <= second < 55:
            continue
        if case == 'reset' and second == 90:
            count = 1
        if case == 'finished' and second == 120:
            count = total
        assert watch.sample(second, count, total) is None


@pytest.mark.parametrize('case', ['slow','paused','cancel','legacy','started','reuse','replaced','stale','retry','handover','wait','changed'])
def test_slow_upload_ownership(outage, case):
    """Only a fresh first upload can spend the original one-replacement allowance."""
    from types import SimpleNamespace
    from backend.vast.vast_offline import handle_slow_upload
    queue, worker, calls = outage
    store, lease, active = queue.store, worker['id'], worker['active_job']
    connection = SimpleNamespace(store=store, lease_id=lease, identifier=active)
    progress = dict(stage='sending', transport='rsync', transferred_bytes=1600000, total=10**9)
    store.update(lease, provider_status='running', offline_since=None, first_upload_job=active)
    store.update(active, status='uploading', upload_attempts=1, upload_progress=progress)
    if case == 'paused':
        queue.update(paused=True)
    elif case == 'cancel':
        store.control(active, 'stop')
    elif case == 'legacy':
        store.update(lease, offline_policy={})
    elif case == 'started':
        store.update(active, started_at=time.time())
    elif case == 'reuse':
        store.update(lease, first_upload_job='b'*32)
    elif case == 'replaced':
        store.update(active, offline_parent='c'*32)
    elif case == 'stale':
        store.update(lease, provider_checked_at=time.time()-100)
    elif case == 'retry':
        store.update(active, upload_attempts=2)
    elif case == 'handover':
        store.update(lease, job_handover={'status':'pending'})
    elif case == 'wait':
        store.update(lease, offline_policy={'action':'wait','slow_upload':False})
    elif case == 'changed':
        queue.update(gpu_preferences={})
    handled = handle_slow_upload(connection, 1600000, 10**9, 13000, 120)
    assert handled == (case in ('slow','replaced'))
    assert store.read(lease,'control.json')['cleanup'] == handled
    assert bool(queue.read().get('offline_pending')) == (case == 'slow')
    assert blocked_machine_ids(queue.read()) == ([88] if handled else [])
    assert not calls
    if case == 'slow':
        assert not handle_slow_upload(connection, 1600000, 10**9, 13000, 120)
        resume_pending(queue)
        assert not calls
        store.update(lease, rental_state='deletion_verified', active_job=None)
        store.update(active, status='cancelled')
        resume_pending(queue)
        assert store.read(lease)['offline_result']=='queued', store.read(active).get('error')
        new = resume_authorized(queue)
        assert new['deadline'] <= worker['deadline'] and new['budget_usd'] == 3.75
        assert calls.count('offer') == 1
