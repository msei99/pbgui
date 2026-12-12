"""Conservative total rental authorization caps for explicitly bounded Loop runs."""
from __future__ import annotations

import math

from pb8_loop_evidence import LoopAIPause

SERVICE = 'PB8Loop'


def require_rental_allowance(queue, record, budget):
    """Reserve complete lifetime authorizations; never assume deleted rentals were free.

    Call under the cloud queue lock before publishing a new worker. Existing
    runs without an explicit total cap retain their previous rental policy.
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
        committed += reserved
        confirmed = worker.get('budget_confirmed')
        if confirmed is not None:
            if not amount(confirmed):
                raise LoopAIPause('rental_budget_unverified', 'A confirmed rental budget is invalid')
            committed += max(0, confirmed - reserved)
    if committed + budget > cap + 1e-9:
        raise LoopAIPause('rental_budget_exhausted',
            f'Total rental authorization limit reached ({cap:g} USD). No additional GPU will be rented.',
            limit_usd=cap, authorized_usd=committed, requested_usd=budget)
