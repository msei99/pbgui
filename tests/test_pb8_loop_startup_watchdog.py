"""Image-startup watchdog safety with temporary stores and no provider access."""
import copy
import asyncio
import time
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from api.loop_optimizer_engine import LoopStart
from backend.loops.pb8_loop_controller import LoopController
from backend.loops.pb8_loop_gpu_replacement import GPUReplacement, open_replacement
from backend.loops.pb8_loop_startup_watchdog import StartupWatchdog, progress, progressed, projection
from backend.vast.vast_provider import VastError
from tests.test_pb8_loop_gpu_replacement import environment, OWNER, WORKER, NATIVE


@pytest.fixture
def watched(environment, monkeypatch):
    """A deterministic clock and provider stand in for one clean loading rental."""
    loops, queue, row, backend = environment
    clock = SimpleNamespace(now=time.time())
    monkeypatch.setattr('backend.loops.pb8_loop_startup_watchdog.time.time', lambda: clock.now)
    evidence = {'loading': True, 'verifiable': True, 'text': 'abcdef123456: Retrying in 1 second'}
    calls = []
    def observe(*args):
        """Return only fixture provider evidence, recording unexpected access."""
        calls.append(clock.now)
        return copy.deepcopy(evidence)
    monkeypatch.setattr('backend.loops.pb8_loop_startup_watchdog.observe', observe)
    row = loops.update(OWNER, row['id'], lambda r: r['settings'].update(
        auto_startup_replacement=True, startup_replacement_limit=5))
    return loops, queue, row, backend, clock, evidence, calls


def run_stalled(watched, *, samples=11):
    """Observe five minutes of repeated verified stalls through the real intent path."""
    loops, queue, row, backend, clock, _, _ = watched
    watcher = StartupWatchdog(loops, queue, backend)
    for _ in range(samples):
        watcher.tick(loops.read(OWNER, row['id']))
        clock.now += 30
    return loops.read(OWNER, row['id'])


@pytest.mark.parametrize('unit,expected', [('B', 1), ('kB', 1000), ('MB', 10**6), ('GB', 10**9),
                                          ('KiB', 1024), ('MiB', 1024**2), ('GiB', 1024**3)])
def test_real_partial_bytes_and_completed_layers_are_progress(unit, expected):
    """Large layers must not be replaced while their byte counters keep increasing."""
    first = progress(f'abcdef123456: Downloading [==>] 1{unit}/20{unit}')
    second = progress(f'abcdef123456: Downloading [==>] 2{unit}/20{unit}', first)
    assert second['bytes']['abcdef123456'] == expected * 2
    assert progressed(first, second)
    assert not progressed(second, progress('abcdef123456: Retrying in 5 seconds', second))
    assert progressed(second, progress('abcdef123456: Download complete', second))
    assert not progressed({}, progress('abcdef123456: Waiting'))


def test_progress_is_bounded_and_rejects_untrusted_values():
    """Provider output cannot grow persistent markers without bounds."""
    marker = progress('\n'.join(f'{i:012x}: Downloading 1MB/2MB' for i in range(600)))
    assert len(marker['bytes']) == 512
    assert not progress('abcdef123456: Downloading 999999999999999GB/100GB')['bytes']
    assert not progress('', cached={'layers': {'secret': 9, 'a'*64: 'bad'}})['layers']


def test_stall_creates_one_durable_replacement_and_survives_reconstruction(watched):
    """Exactly one operation consumes authority; API restart/replay cannot duplicate it."""
    loops, queue, original, backend, clock, _, calls = watched
    row = run_stalled(watched)
    operation = open_replacement(row)
    assert row['status'] == 'replacing_gpu'
    assert operation['automatic_startup'] and not operation['startup_stop_only']
    assert operation['old_worker_id'] == WORKER
    assert row['startup_watchdog']['used'] == 1
    assert row['settings']['vast'] == original['settings']['vast']
    assert row['deadline'] == original['deadline']
    assert projection(row)['limit'] == 5
    assert len(calls) == 11
    assert StartupWatchdog(loops, queue, backend).tick(row) is False
    assert len(loops.read(OWNER, row['id'])['gpu_replacements']) == 1
    assert len(calls) == 11


def test_watchdog_uses_the_already_held_controller_claim(watched):
    """Real controller ownership must not self-reject the automatic begin flock."""
    from backend.loops.pb8_loop_handover import controller_claims
    loops, queue, row, backend, _, _, _ = watched
    run_stalled(watched, samples=10)
    with controller_claims(loops, OWNER, row['id']):
        assert StartupWatchdog(loops, queue, backend).tick(loops.read(OWNER, row['id']))
    assert open_replacement(loops.read(OWNER, row['id']))


def test_real_controller_tick_dispatches_the_automatic_replacement(watched, monkeypatch):
    """Exercise the actual API-owned async integration under its real claim."""
    from backend.loops.pb8_loop_handover import controller_claims
    loops, queue, row, backend, _, _, _ = watched
    run_stalled(watched, samples=10)
    monkeypatch.setattr('backend.vast.vast_queue.CloudQueue', lambda: queue)
    controller = LoopController(loops.root.parent.parent, store=loops, backend=backend)
    with controller_claims(loops, OWNER, row['id']):
        asyncio.run(controller._tick(loops.read_execution(OWNER, row['id'])))
    current = loops.read(OWNER, row['id'])
    assert current['status'] == 'replacing_gpu'
    assert current['startup_watchdog']['used'] == 1
    assert not backend.prepared


@pytest.mark.parametrize('change', ['disabled', 'cpu', 'gpu', 'paused', 'complete', 'started', 'setup', 'foreign', 'ambiguous'])
def test_ineligible_work_never_reads_provider_or_publishes_intent(watched, change):
    """No provider polling/effects for idle, unrelated, ambiguous or already working jobs."""
    loops, queue, row, backend, _, _, calls = watched
    def alter(r):
        """Change one authorization/binding boundary in the isolated run."""
        if change == 'disabled':
            r['settings']['auto_startup_replacement'] = False
        elif change in {'cpu', 'gpu'}:
            r['settings']['execution'] = change
        elif change in {'paused', 'complete'}:
            r['status'] = change
        elif change == 'ambiguous':
            r['jobs'].append(dict(r['jobs'][0], operation='f'*32))
    row = loops.update(OWNER, row['id'], alter)
    if change in {'started', 'setup'}:
        queue.store.update(NATIVE, **{('started_at' if change == 'started' else 'setup_started_at'): time.time()})
    if change == 'foreign':
        queue.store.update(WORKER, loop_owner='f'*32)
    assert not StartupWatchdog(loops, queue, backend).tick(row)
    assert not calls and not open_replacement(loops.read(OWNER, row['id']))


@pytest.mark.parametrize('condition', ['bytes', 'layers', 'unavailable', 'running', 'long_gap'])
def test_progress_or_missing_evidence_prevents_automatic_replacement(watched, condition):
    """Fresh bytes/stages reset the timer; unknown/restart gaps never count as observed stall."""
    loops, queue, row, backend, clock, evidence, _ = watched
    watch = StartupWatchdog(loops, queue, backend)
    for n in range(15):
        if condition == 'bytes':
            evidence['text'] = f'abcdef123456: Downloading {n+1}MB/2000MB'
        elif condition == 'layers':
            evidence['text'] = f'{n:012x}: Pull complete'
        elif condition == 'unavailable':
            evidence['verifiable'] = False
        elif condition == 'running':
            evidence['loading'] = False
        clock.now += 180 if condition == 'long_gap' else 30
        assert not watch.tick(loops.read(OWNER, row['id']))
    assert not open_replacement(loops.read(OWNER, row['id']))


def test_poll_throttling_and_monotonic_count_across_pause(watched):
    """Repeated UI/controller requests cannot increase polling or reset spent switches."""
    loops, queue, row, backend, _, _, calls = watched
    watch = StartupWatchdog(loops, queue, backend)
    watch.tick(row)
    row = loops.read(OWNER, row['id'])
    for _ in range(20):
        assert not watch.tick(row)
    assert len(calls) == 1
    assert row['startup_watchdog'].get('used', 0) == 0


def test_final_intent_rechecks_newer_control_and_startup(watched, monkeypatch):
    """A race after observation must never publish a stale destructive operation."""
    loops, queue, row, backend, clock, _, _ = watched
    run_stalled(watched, samples=10)
    original = GPUReplacement.begin
    def started(service, *args, **kwargs):
        """Simulate the independent runner starting after the provider response."""
        queue.store.update(NATIVE, setup_started_at=clock.now)
        return original(service, *args, **kwargs)
    monkeypatch.setattr(GPUReplacement, 'begin', started)
    assert not StartupWatchdog(loops, queue, backend).tick(loops.read(OWNER, row['id']))
    assert not open_replacement(loops.read(OWNER, row['id']))


def test_five_switches_exhausted_cleanup_then_pause_and_manual_resume(watched):
    """The sixth stalled rental is ended without authorizing a sixth automatic rental."""
    loops, queue, row, backend, clock, _, _ = watched
    loops.update(OWNER, row['id'], lambda r: r.update(startup_watchdog={'used': 5}))
    row = run_stalled(watched)
    service = GPUReplacement(loops, queue, backend)
    assert open_replacement(row)['startup_stop_only']
    assert row['startup_watchdog']['used'] == 5
    row = service.step(row)
    queue.store.update(NATIVE, status='cancelled', final_collected=False)
    row = service.step(row)
    assert open_replacement(row)['step'] == 'deletion'
    # One absence is not enough for a completed cleanup or the pause transition.
    queue.store.update(WORKER, rental_state='deletion_verified', absent_checks=1, provider_checked_at=clock.now)
    row = service.step(row)
    assert row['status'] == 'replacing_gpu'
    queue.store.update(WORKER, absent_checks=2)
    row = service.step(row)
    row = service.step(row)
    assert row['status'] == 'paused'
    assert open_replacement(row)['step'] == 'capacity'
    assert len(row['jobs']) == 1 and not backend.prepared
    assert row['startup_watchdog']['used'] == 5
    assert not open_replacement(service.step(row)).get('successor')
    controller = LoopController(loops.root.parent.parent, store=loops, backend=backend)
    row = controller.action(OWNER, row['id'], 'resume')
    assert not open_replacement(row)['automatic_startup']
    assert not open_replacement(row)['startup_stop_only']
    assert row['startup_watchdog']['used'] == 5


def test_automatic_stop_aborts_if_worker_advanced_before_stop(watched):
    """The watchdog must not stop a worker that just finished the image download."""
    loops, queue, row, backend, clock, _, _ = watched
    row = run_stalled(watched)
    queue.store.update(NATIVE, setup_started_at=clock.now)
    row = GPUReplacement(loops, queue, backend).step(row)
    assert row['status'] == 'running'
    assert not open_replacement(row)
    assert not queue.store.read(WORKER, 'control.json').get('stop')
    assert row['startup_watchdog']['used'] == 0


@pytest.mark.parametrize('kind', ['provider_running', 'partial_bytes'])
def test_fresh_provider_progress_cancels_reserved_stop(watched, kind):
    """Recheck fresh image state immediately before ending a stalled rental."""
    loops, queue, _, backend, _, evidence, _ = watched
    row = run_stalled(watched)
    if kind == 'provider_running':
        evidence['loading'] = False
    else:
        evidence['text'] = 'abcdef123456: Downloading 10MB/1000MB'
    row = GPUReplacement(loops, queue, backend).step(row)
    assert row['status'] == 'running' and not open_replacement(row)
    assert not queue.store.read(WORKER, 'control.json').get('stop')
    assert row['startup_watchdog']['used'] == 0


def test_replacement_capacity_retries_cannot_bypass_the_five_switch_limit(watched):
    """A failed replacement rental consumes another switch before retrying capacity."""
    loops, queue, row, backend, clock, _, _ = watched
    loops.update(OWNER, row['id'], lambda r: r.update(startup_watchdog={'used': 4}))
    row = run_stalled(watched)
    service = GPUReplacement(loops, queue, backend)
    assert row['startup_watchdog']['used'] == 5
    row = service.step(row)
    queue.store.update(NATIVE, status='cancelled', final_collected=False)
    row = service.step(row)
    queue.store.update(WORKER, rental_state='deletion_verified', absent_checks=2, provider_checked_at=clock.now)
    row = service.step(row)
    # Reconstruct the capacity step after a previously rented successor ended.
    row = loops.update(OWNER, row['id'], lambda r: open_replacement(r).update(startup_attempt_reserved=False))
    row = service.step(row)
    assert open_replacement(row)['startup_stop_only']
    row = service.step(row)
    assert row['status'] == 'paused' and row['startup_watchdog']['used'] == 5
    assert len(row['jobs']) == 1 and not backend.prepared


@pytest.mark.parametrize('case', ['fresh', 'stale', 'oversized', 'missing', 'placeholder', 'foreign', 'symlink'])
def test_observation_requires_exact_provider_ownership_and_complete_fresh_log(environment, monkeypatch, case):
    """Read fixture-only provider/log evidence without accepting truncated or foreign evidence."""
    from backend.loops.pb8_loop_startup_watchdog import observe
    loops, queue, row, _ = environment
    worker, native = queue.store.read(WORKER), queue.store.read(NATIVE)
    intent = queue.store.read(WORKER, 'intent.json')
    label = 'foreign' if case == 'foreign' else intent['label']
    def instances(*, fresh=False):
        """The real ownership helper must explicitly request fresh provider state."""
        assert fresh
        return [{'id': 11, 'label': label, 'actual_status': 'loading', 'status_msg': ''}]
    monkeypatch.setattr('backend.vast.vast_provider.VastClient', lambda _: SimpleNamespace(instances=instances))
    monkeypatch.setattr('backend.vast.vast_credentials.VastCredentialStore.secrets', lambda _: {'api_key': 'isolated'})
    root = queue.root.parent / 'logs/optimizes_v8'
    root.mkdir(parents=True)
    path = root / ('vast_' + NATIVE + '_provider.log')
    if case == 'symlink':
        secret = root / 'unrelated.txt'
        secret.write_text('DO NOT READ')
        path.symlink_to(secret)
    elif case != 'missing':
        path.write_text('Waiting for provider logs; automatic retry in 60 seconds.' if case == 'placeholder'
                        else 'abcdef123456: Downloading 10MB/500MB\n' + ('x'*65536 if case == 'oversized' else ''))
    if case == 'stale':
        import os
        os.utime(path, (time.time()-120, time.time()-120))
    if case in {'foreign', 'symlink'}:
        with pytest.raises((VastError, OSError)):
            observe(queue, native, worker)
    else:
        value = observe(queue, native, worker)
        assert value['loading']
        assert value['verifiable'] == (case == 'fresh')
        assert ('10MB' in value['text']) == (case == 'fresh')


@pytest.mark.parametrize('limit', [0, 6, True, 2.5, '5'])
def test_schema_does_not_authorize_more_than_five_or_coerce_limits(limit):
    """Typed settings are shared by the editor and internal AI approval proposal."""
    with pytest.raises(ValidationError):
        LoopStart(config_name='fixture', provider='chatgpt', model='fixture', max_rounds=1,
                  execution='vast', auto_startup_replacement=True, startup_replacement_limit=limit)


def test_schema_is_opt_in_and_vast_only():
    """No migration silently enables automatic spending for existing or local Loops."""
    body = dict(config_name='fixture', provider='chatgpt', model='fixture', max_rounds=1)
    value = LoopStart(**body)
    assert not value.auto_startup_replacement and value.startup_replacement_limit == 5
    with pytest.raises(ValidationError, match='only to Vast'):
        LoopStart(**body, auto_startup_replacement=True)
