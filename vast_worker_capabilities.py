"""Lazy imports made by pre-2.19 Vast supervisors that survive the checkout."""

from backend.vast.vast_worker_capabilities import (
    multi_day_guard,
    supports,
    maximum_rental_hours,
)

__all__ = (
    "multi_day_guard",
    "supports",
    "maximum_rental_hours",
)
