"""
Job Queue API endpoints.

Provides REST API for job management (list, cancel, delete, retry).
"""

from pathlib import Path

from fastapi import APIRouter, HTTPException, Depends, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from typing import Optional

from backend.services.task_queue import (
    get_job_by_id,
    normalize_task_state,
    list_jobs,
    request_cancel_job,
    delete_job,
    retry_failed_job,
    requeue_done_job,
)
from api.auth import require_auth, SessionToken, get_token_from_request
from api.page_templates import render_page_urls
from backend.core.logging_helpers import human_log as _log
from backend.services.task_worker import start_pending_job

SERVICE = "TaskQueue"

router = APIRouter()


def _validated_state(value: str) -> str:
    """Reject invalid state filters at the HTTP boundary."""
    try:
        return normalize_task_state(value)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid job state") from exc


def _parse_states(states: str) -> list[str]:
    """Validate every entry before accessing any queue state."""
    return [_validated_state(value) for value in states.split(",")]


class CancelJobRequest(BaseModel):
    """Request payload for canceling a job."""
    job_id: str
    reason: Optional[str] = "user cancel"


@router.get("/main_page", response_class=HTMLResponse)
def get_main_page(request: Request, session: SessionToken = Depends(require_auth)) -> HTMLResponse:
    """Serve the authenticated Jobs Monitor with same-origin mounted URLs."""
    html_path = Path(__file__).resolve().parent.parent / "frontend" / "jobs_monitor.html"
    if not html_path.is_file():
        _log(SERVICE, "Jobs Monitor template is missing", level="ERROR")
        raise HTTPException(status_code=500, detail="Jobs Monitor template is unavailable")
    try:
        html = html_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        _log(SERVICE, f"Failed to read Jobs Monitor template: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Jobs Monitor template is unavailable") from None
    html = render_page_urls(request, html, "/api")
    return HTMLResponse(content=html, headers={"Cache-Control": "no-store"})


@router.get("/")
def get_jobs(
    states: str = "pending,running",
    limit: int = 50,
    job_type: str = "",
    session: SessionToken = Depends(require_auth)
):
    """List jobs by state.
    
    Args:
        states: Comma-separated list of states (pending,running,done,failed)
        limit: Maximum number of jobs to return
        job_type: Optional comma-separated job types applied before the limit
        session: Authenticated session (auto-injected)
        
    Returns:
        {"jobs": [...], "worker_running": bool}
    """
    state_list = _parse_states(states)
    job_types = [value.strip() for value in job_type.split(",") if value.strip()]
    jobs = list_jobs(states=state_list, limit=limit, job_types=job_types)
    
    # Include worker status
    from backend.services.task_worker_ownership import get_task_worker_status

    worker_status = get_task_worker_status()
    
    return {
        "jobs": jobs,
        "worker_running": worker_status.running,
        "worker_pid": worker_status.pid
    }


@router.get("/{job_id}")
def get_job(job_id: str, session: SessionToken = Depends(require_auth)):
    """Get a single job by ID.
    
    Returns:
        Job dict or 404 if not found
    """
    job = get_job_by_id(job_id)
    if job is not None:
        return job
    raise HTTPException(status_code=404, detail=f"Job {job_id} not found")


@router.post("/cancel")
def cancel_job(req: CancelJobRequest, session: SessionToken = Depends(require_auth)):
    """Request job cancellation.
    
    This is cooperative: worker checks the flag between chunks.
    """
    ok = request_cancel_job(req.job_id, reason=req.reason)
    if not ok:
        raise HTTPException(status_code=404, detail="Job not found or not cancelable")
    return {"success": True, "job_id": req.job_id}


@router.post("/{job_id}/run")
def run_job(job_id: str, session: SessionToken = Depends(require_auth)):
    """Start one pending job immediately as a manual same-type parallel runner."""
    ok, detail = start_pending_job(job_id)
    if not ok:
        raise HTTPException(
            status_code=409 if detail and "already running" in detail else 404,
            detail=detail or "Job not found or not in pending state"
        )
    return {"success": True, "job_id": job_id}


@router.delete("/{job_id}")
def delete_job_endpoint(job_id: str, states: Optional[str] = None, session: SessionToken = Depends(require_auth)):
    """Delete a job.
    
    Args:
        job_id: Job ID to delete
        states: Optional comma-separated list of states to search (default: pending,done,failed)
    """
    search_states = None
    if states is not None:
        search_states = _parse_states(states)
    
    ok = delete_job(job_id, states=search_states)
    if not ok:
        raise HTTPException(status_code=404, detail="Job not found or not deletable")
    return {"success": True, "job_id": job_id}


@router.post("/{job_id}/retry")
def retry_job(job_id: str, session: SessionToken = Depends(require_auth)):
    """Retry a failed job (moves it back to pending)."""
    job_type = ""
    for job in list_jobs(states=["failed"], limit=1000):
        if str(job.get("id", "")).strip() == str(job_id).strip():
            job_type = str(job.get("type") or "").strip()
            break
    ok = retry_failed_job(job_id)
    if not ok:
        raise HTTPException(
            status_code=404,
            detail="Job not found or not in failed state"
        )
    runner_started = False
    if job_type in {"bitget_best_1m", "bitget_best_1m_distributed"}:
        start_ok, detail = start_pending_job(job_id)
        if not start_ok:
            raise HTTPException(
                status_code=409 if detail and "already running" in detail else 500,
                detail=detail or "Failed to start Bitget retry runner"
            )
        runner_started = True
    return {"success": True, "job_id": job_id, "runner_started": runner_started}


@router.post("/{job_id}/requeue")
def requeue_job(job_id: str, session: SessionToken = Depends(require_auth)):
    """Create a new pending job with the same payload as a done job."""
    ok = requeue_done_job(job_id)
    if not ok:
        raise HTTPException(
            status_code=404,
            detail="Job not found or not in done state"
        )
    return {"success": True, "job_id": job_id}


@router.post("/bulk-delete")
def bulk_delete_jobs(request: dict, session: SessionToken = Depends(require_auth)):
    """Delete multiple jobs by IDs or all jobs in a state.
    
    Request body:
        {
            "job_ids": ["id1", "id2", ...],  // optional: specific job IDs to delete
            "state": "done",  // optional: state to delete from (used with delete_all)
            "delete_all": true,  // optional: delete all jobs in the state
            "exchange": "hyperliquid"  // optional: exchange filter (jobs without exchange field are also deleted)
        }
    """
    from backend.services.task_queue import delete_jobs_by_ids, list_jobs
    
    job_ids = request.get("job_ids", [])
    state = request.get("state")
    if state is not None:
        state = _validated_state(state)
    delete_all = request.get("delete_all", False)
    exchange_filter = (request.get("exchange") or "").strip().lower()
    
    if delete_all and state:
        # Delete all jobs in the specified state (with optional exchange filter)
        all_jobs = list_jobs(states=[state], limit=1000)
        
        # Apply exchange filter if provided
        if exchange_filter:
            filtered_jobs = []
            for j in all_jobs:
                job_exchange = (j.get("exchange") or "").strip().lower()
                job_type = (j.get("type") or "").strip().lower()
                
                # Match explicit exchange field
                if job_exchange == exchange_filter:
                    filtered_jobs.append(j)
                # Fallback: derive from job_type for legacy jobs
                elif not job_exchange:
                    if exchange_filter == "hyperliquid" and (job_type.startswith("hl_") or "hyperliquid" in job_type):
                        filtered_jobs.append(j)
                    elif exchange_filter == "binanceusdm" and (job_type.startswith("binance_") or "binance" in job_type):
                        filtered_jobs.append(j)
                    elif exchange_filter == "bybit" and (job_type.startswith("bybit_") or "bybit" in job_type):
                        filtered_jobs.append(j)
                    elif exchange_filter == "bitget" and (job_type.startswith("bitget_") or "bitget" in job_type):
                        filtered_jobs.append(j)
            all_jobs = filtered_jobs
        
        job_ids = [j.get("id") for j in all_jobs if j.get("id")]
    
    if not job_ids:
        raise HTTPException(status_code=400, detail="No job IDs provided or no matching jobs found")
    
    states_list = [state] if state else None
    deleted_count = delete_jobs_by_ids(job_ids, states=states_list)
    
    return {
        "success": True,
        "deleted": deleted_count,
        "total": len(job_ids)
    }


@router.get("/{job_id}/log")
def get_job_log(job_id: str, lines: int = 500, session: SessionToken = Depends(require_auth)):
    """Get log file content for a job.
    
    Args:
        job_id: Job ID
        lines: Number of trailing lines to return (default: 500, maximum: 5000).
            Zero or negative values only check existence without reading content.
    
    Returns:
        {"log": ["line1", "line2", ...], "exists": bool}
    """
    from collections import deque
    from pathlib import Path
    from backend.core.pbgui_purefunc import PBGDIR
    
    if (
        not job_id
        or job_id in {".", ".."}
        or any(char in "/\\" or ord(char) < 32 or ord(char) == 127 for char in job_id)
    ):
        raise HTTPException(status_code=400, detail="Invalid job ID")

    base_dir = (Path(PBGDIR) / "data" / "logs" / "jobs").resolve()
    try:
        log_file = (base_dir / f"{job_id}.log").resolve()
    except (OSError, RuntimeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid job ID") from None
    if not log_file.is_relative_to(base_dir):
        raise HTTPException(status_code=400, detail="Invalid job ID")
    
    if not log_file.exists():
        return {"log": [], "exists": False}

    if lines <= 0:
        return {"log": [], "exists": True}
    
    try:
        # Retain only the bounded tail while streaming through the file.
        with open(log_file, 'r', encoding='utf-8', errors='replace') as f:
            log_lines = deque(f, maxlen=min(lines, 5000))
            log_lines = [line.rstrip('\n\r') for line in log_lines]
        
        return {"log": log_lines, "exists": True}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to read log: {str(e)}"
        )
