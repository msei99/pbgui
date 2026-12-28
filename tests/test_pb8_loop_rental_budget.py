"""Explicit total Loop rental authorizations cannot be renewed past the user's cap."""
import concurrent.futures
from types import SimpleNamespace

import pytest

from backend.core.file_lock import advisory_file_lock
from backend.loops.pb8_loop_evidence import LoopAIPause
from backend.loops.pb8_loop_rental_budget import require_rental_allowance
from backend.vast.vast_jobs import JobStore

OWNER, LOOP = 'a' * 32, 'b' * 32


@pytest.fixture
def allowance(tmp_path):
    """Use an isolated real cloud store, with no provider or credentials."""
    queue = SimpleNamespace(store=JobStore(tmp_path / 'vast'))
    record = {'id': LOOP, 'owner': OWNER, 'settings': {'max_total_rental_budget_usd': 2}}
    return queue, record


def worker(queue, identifier='c' * 32, *, budget=2, state='deletion_verified', owner=OWNER, loop=LOOP):
    """Publish a durable authorization, including failed/deleted reservations."""
    intent = {'id': identifier}
    if budget is not None:
        intent.update(budget_usd=budget, accepted_at=100)
    queue.store.publish({'id': identifier, 'kind': 'worker', 'status': 'completed',
        'rental_state': state, 'loop_id': loop, 'loop_owner': owner, 'created_at': 100}, intent=intent)


def test_first_rental_is_allowed_but_deleted_or_failed_reservation_stays_charged(allowance):
    """A two-dollar total authorization buys at most one two-dollar lease."""
    queue, record = allowance
    require_rental_allowance(queue, record, 2)
    worker(queue)
    with pytest.raises(LoopAIPause) as error:
        require_rental_allowance(queue, record, 2)
    assert error.value.reason == 'rental_budget_exhausted'
    assert error.value.details['authorized_usd'] == 2


def test_only_this_loop_consumes_its_cap(allowance):
    """Other owners and runs neither authorize spending nor consume this allowance."""
    queue, record = allowance
    worker(queue, loop='d' * 32, owner='e' * 32)
    require_rental_allowance(queue, record, 2)


def test_smaller_reservations_accumulate_and_higher_confirmed_budget_is_retained(allowance):
    """A later confirmed increase cannot disappear by reading the original intent."""
    queue, record = allowance
    worker(queue, budget=1)
    require_rental_allowance(queue, record, 1)
    queue.store.update('c' * 32, budget_confirmed=1.5)
    with pytest.raises(LoopAIPause, match='Total rental authorization limit'):
        require_rental_allowance(queue, record, 1)


@pytest.mark.parametrize('state', ['active', 'creation_uncertain'])
def test_unknown_paid_obligation_blocks_new_rental(allowance, state):
    """Uncertain provider acceptance must not be interpreted as free credit."""
    queue, record = allowance
    worker(queue, budget=None, state=state)
    with pytest.raises(LoopAIPause) as error:
        require_rental_allowance(queue, record, 2)
    assert error.value.reason == 'rental_budget_unverified'


def test_unpaid_preparation_failure_does_not_consume_credit(allowance):
    """A record without any paid-start evidence can safely be retried."""
    queue, record = allowance
    worker(queue, budget=None, state='none')
    require_rental_allowance(queue, record, 2)


@pytest.mark.parametrize('invalid', [0, -1, float('nan'), float('inf'), '2', True])
def test_invalid_financial_evidence_fails_closed(allowance, invalid, monkeypatch):
    """Malformed amounts never create an apparent remaining balance."""
    queue, record = allowance
    worker(queue)
    monkeypatch.setattr(queue.store, 'read', lambda *args: {
        'id': 'c' * 32, 'budget_usd': invalid, 'accepted_at': 100})
    with pytest.raises(LoopAIPause) as error:
        require_rental_allowance(queue, record, .1)
    assert error.value.reason == 'rental_budget_unverified'


def test_unreadable_history_and_foreign_identity_fail_closed(allowance, monkeypatch):
    """Missing accounting proof or mismatched ownership cannot fund another lease."""
    queue, record = allowance
    monkeypatch.setattr(queue.store, 'list_with_errors', lambda: ([], [{'code': 'unreadable'}]))
    with pytest.raises(LoopAIPause):
        require_rental_allowance(queue, record, 2)
    monkeypatch.undo()
    worker(queue, owner='d' * 32)
    with pytest.raises(LoopAIPause):
        require_rental_allowance(queue, record, 2)


def test_legacy_loops_do_not_scan_or_change_accounting_policy(allowance, monkeypatch):
    """An absent total cap preserves the existing per-rental contract."""
    queue, record = allowance
    record['settings'].clear()
    monkeypatch.setattr(queue.store, 'list_with_errors', lambda: pytest.fail('Unexpected legacy scan'))
    require_rental_allowance(queue, record, 2)


def test_concurrent_admission_under_queue_lock_reserves_only_once(allowance):
    """The final queue transaction serializes admission and durable publication."""
    queue, record = allowance
    def reserve(identifier):
        """Model the existing CloudQueue.start admission transaction."""
        with advisory_file_lock(queue.store.root / '.queue-lock'):
            try:
                require_rental_allowance(queue, record, 2)
            except LoopAIPause:
                return False
            worker(queue, identifier, state='active')
            return True
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(reserve, ['c' * 32, 'd' * 32])) == [False, True]


def test_loop_start_accepts_only_explicit_finite_vast_caps():
    """Public request validation binds the ceiling to the cloud workflow."""
    from api.loop_optimizer_engine import LoopStart
    from pydantic import ValidationError
    body = {'config_name': 'test', 'provider': 'claude-code', 'model': 'fixture',
            'execution': 'vast', 'max_rounds': 2, 'max_runs': 2, 'max_total_rental_budget_usd': 2}
    assert LoopStart(**body).max_total_rental_budget_usd == 2
    with pytest.raises(ValidationError):
        LoopStart(**dict(body, execution='gpu'))
    with pytest.raises(ValidationError):
        LoopStart(**dict(body, max_total_rental_budget_usd=float('inf')))


def test_cloud_start_blocks_second_paid_start_before_provider(allowance, monkeypatch):
    """The real queue entry point enforces the cap before creating another worker."""
    import time
    from api.vast import RentalPreferences
    from backend.vast.vast_queue import CloudQueue
    queue, record = allowance
    queue = CloudQueue(queue.store)
    preferences = RentalPreferences(budget=2).model_dump()
    queue.update(gpu_preferences=preferences)
    worker(queue)
    record.update(status='running', deadline=time.time() + 3600)
    record['settings']['vast'] = preferences
    monkeypatch.setattr('backend.loops.loop_runtime.store_for_job', lambda *args: SimpleNamespace(read=lambda *args: record))
    monkeypatch.setattr('backend.vast.vast_queue.preflight_gpu_snapshots', lambda *args, **kwargs: [])
    monkeypatch.setattr(queue.store, 'start', lambda *args: pytest.fail('No second paid start'))
    with pytest.raises(LoopAIPause) as error:
        queue.start({'id': 123, 'machine_id': 456, 'num_gpus': 1,
                     'gpu_name': preferences['gpu_name']}, preferences['hours'], 2,
                    preferences['idle_seconds'], loop_id=LOOP, loop_owner=OWNER,
                    loop_limits=preferences, runtime='pb9')
    assert error.value.reason == 'rental_budget_exhausted'
