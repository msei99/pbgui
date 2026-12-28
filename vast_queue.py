"""Lazy imports made by pre-2.19 Vast supervisors that survive the checkout."""

from backend.vast.vast_queue import (
    CloudQueue,
    worker_step,
    worker_loop,
    validated_job_authorization,
    preflight_gpu_snapshots,
)

__all__ = (
    "CloudQueue",
    "worker_step",
    "worker_loop",
    "validated_job_authorization",
    "preflight_gpu_snapshots",
)
