"""Own and reap bounded, on-demand official PB9 reference query processes."""
import asyncio
import json
import os
from pathlib import Path
import signal
import sys

from fastapi import HTTPException

SERVICE = 'PB9Versions'
_tasks: set[asyncio.Task] = set()
_closed = False
SCRIPT = Path(__file__).resolve().parents[1] / 'backend/pb9/pb9_versions.py'


def startup() -> None:
    """Reopen admission for a new API lifespan without creating background work."""
    global _closed
    if _tasks:
        raise RuntimeError('PB9 version queries are still shutting down')
    _closed = False


async def shutdown() -> None:
    """Cancel requests and await process-group cleanup before API exit."""
    global _closed
    already_closed = _closed
    _closed = True
    tasks = list(_tasks)
    if not already_closed:
        for task in tasks:
            task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def query(operation: str, pin: str, selection: dict | None = None) -> dict:
    """Run at most two request-owned queries; cancellation kills Git children too."""
    if _closed:
        raise HTTPException(503, 'PB9 version service is stopping')
    if len(_tasks) >= 2:
        raise HTTPException(429, 'PB9 version lookup is busy; please try again shortly')
    if operation not in {'catalog', 'resolve'}:
        raise ValueError('Unsupported PB9 lookup')
    task = asyncio.current_task()
    _tasks.add(task)
    process = None
    creation = None
    try:
        argv = [sys.executable, '-I', '-B', str(SCRIPT), operation, '--pin', pin]
        if selection is not None:
            argv += ['--selection', json.dumps(selection)]
        creation = asyncio.create_task(asyncio.create_subprocess_exec(
            *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            env={'PATH': os.defpath, 'LANG': 'C.UTF-8'}, start_new_session=True))
        process = await asyncio.shield(creation)
        output, _stderr = await asyncio.wait_for(process.communicate(), timeout=130)
        if process.returncode or len(output) > 1024 * 1024:
            raise RuntimeError('Official PB9 lookup failed; check the reference and connection')
        value = json.loads(output)
        if not isinstance(value, dict):
            raise ValueError('Invalid PB9 lookup response')
        return value
    finally:
        try:
            if process is None and creation is not None:
                process = await creation
            if process is not None:
                # On errors/cancellation also reap Git transport children. A
                # successful parent already joined them; do not signal its PID.
                if process.returncode != 0:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                await process.communicate()
        finally:
            _tasks.discard(task)
