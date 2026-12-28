"""Lazy imports made by pre-2.19 Vast supervisors that survive the checkout."""

from backend.vast.vast_calibration import (
    finalize_calibration_result,
    calibration_worker_available,
    configurable_calibration_plan,
    ANCHOR_POPULATIONS,
    PROTOCOL_VERSION,
    CONFIGURABLE_PROTOCOL_VERSION,
)

__all__ = (
    "finalize_calibration_result",
    "calibration_worker_available",
    "configurable_calibration_plan",
    "ANCHOR_POPULATIONS",
    "PROTOCOL_VERSION",
    "CONFIGURABLE_PROTOCOL_VERSION",
)
