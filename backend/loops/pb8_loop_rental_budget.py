"""Conservative total rental authorization caps for explicitly bounded Loop runs."""
from __future__ import annotations

import math

from backend.loops.pb8_loop_evidence import LoopAIPause

SERVICE = 'PB8Loop'


def require_rental_allowance(queue, record, budget, *, replacement_authorization=None):
    """Reserve complete authorizations; only exact approved replacements settle old costs.

    Call under the cloud queue lock before publishing a new worker. Existing
    runs without an explicit total cap retain their previous rental policy. Deleted
    unrelated leases remain fully reserved; an authorized replacement needs fresh
    deletion/cost proof and still fits old costs plus its successor under the cap.
    """
    cap = record.get('settings', {}).get('max_total_rental_budget_usd')
    if cap is None:
        return
    def amount(value):
        """Only finite nonnegative numeric evidence is usable for financial admission."""
        return type(value) in (int, float) and math.isfinite(value) and value >= 0
    if not amount(cap) or cap <= 0 or not amount(budget) or budget <= 0:
        raise LoopAIPause('rental_budget_unverified', 'The total rental allowance could not be verified')
    rows, errors = queue.store.list_with_errors()
    if errors:
        raise LoopAIPause('rental_budget_unverified', 'Cloud history is unreadable; no additional rental is authorized')
    settled_chain, observed_chain = set(), set()
    replacement_worker = None
    settled_cost = 0.0
    if replacement_authorization is not None:
        from backend.loops.pb8_loop_gpu_replacement import validate_rental_authorization, chain_spending
        operation, _limits = validate_rental_authorization(queue, record, replacement_authorization)
        if replacement_authorization.get('budget') != budget:
            raise LoopAIPause('rental_budget_unverified', 'Replacement budget differs from its exact authorization')
        settled_chain = set(operation['chain'])
        replacement_worker = replacement_authorization['worker_id']
        # Only an explicitly approved replacement with confirmed provider deletion
        # can settle these past obligations. Retain elapsed cost, transfer reserves
        # and provider billing; unreadable amounts keep the full-budget fallback.
        settled_cost = chain_spending(queue, operation['chain'])
        if not amount(settled_cost):
            raise LoopAIPause('rental_budget_unverified', 'Replacement chain costs could not be verified')
    committed = 0.0
    for worker in rows:
        if worker.get('kind') != 'worker' or worker.get('loop_id') != record['id']:
            continue
        if worker.get('loop_owner') != record['owner']:
            raise LoopAIPause('rental_budget_unverified', 'Loop rental ownership could not be verified')
        try:
            intent = queue.store.read(worker['id'], 'intent.json')
        except (OSError, ValueError, RuntimeError) as exc:
            raise LoopAIPause('rental_budget_unverified', 'A previous rental authorization is unreadable') from exc
        if intent.get('id') != worker['id']:
            raise LoopAIPause('rental_budget_unverified', 'A previous rental authorization has an invalid identity')
        reserved = intent.get('budget_usd')
        if reserved is None:
            # Admission failed before a paid reservation was durably published.
            if (intent.get('accepted_at') is not None or worker.get('creation_sent')
                    or worker.get('lease_id') or worker.get('rental_state') not in {'none', 'deletion_verified'}):
                raise LoopAIPause('rental_budget_unverified', 'A previous rental cost is unknown; no additional rental is authorized')
            continue
        if not amount(reserved) or reserved <= 0:
            raise LoopAIPause('rental_budget_unverified', 'A previous rental budget is invalid')
        confirmed = worker.get('budget_confirmed')
        if confirmed is not None:
            if not amount(confirmed):
                raise LoopAIPause('rental_budget_unverified', 'A confirmed rental budget is invalid')
        if worker['id'] in settled_chain:
            observed_chain.add(worker['id'])
            continue
        if worker['id'] == replacement_worker:
            if (intent.get('gpu_replacement') != replacement_authorization or reserved != budget
                    or confirmed is not None and confirmed > budget):
                raise LoopAIPause('rental_budget_unverified', 'Existing replacement reservation differs from its authorization')
            continue  # The same durable successor is included once by requested budget.
        committed += max(reserved, confirmed or 0)
    if observed_chain != settled_chain:
        raise LoopAIPause('rental_budget_unverified', 'Replacement chain history is incomplete')
    committed += settled_cost
    if committed + budget > cap + 1e-9:
        raise LoopAIPause('rental_budget_exhausted',
            f'Total rental authorization limit reached ({cap:g} USD). No additional GPU will be rented.',
            limit_usd=cap, authorized_usd=committed, requested_usd=budget)
