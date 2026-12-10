"""Regression test for #536: SSE stream must exit on lifespan shutdown
instead of hanging until Uvicorn force-cancels it (16 CancelledError
tracebacks on every restart).

Mirrors the exact wait pattern from PBApiServer.server_status_stream:
race queue.get() vs shutdown Event with a keepalive timeout.
"""
import asyncio
import pathlib

import pytest

_SRC = (pathlib.Path(__file__).resolve().parent.parent / "PBApiServer.py").read_text(encoding="utf-8")


def test_shutdown_event_wired_in_lifespan_and_stream():
    assert "_api_shutdown_event = asyncio.Event()" in _SRC
    assert "_api_shutdown_event.set()" in _SRC
    assert "_api_shutdown_event.wait()" in _SRC
    assert "_api_shutdown_event.is_set()" in _SRC


async def _wait_once(queue: asyncio.Queue, shutdown: asyncio.Event):
    waiters = {asyncio.create_task(queue.get()), asyncio.create_task(shutdown.wait())}
    done, _ = await asyncio.wait(waiters, timeout=5, return_when=asyncio.FIRST_COMPLETED)
    for w in waiters:
        if not w.done():
            w.cancel()
    if shutdown.is_set():
        return "shutdown"
    if not done:
        raise asyncio.TimeoutError
    return done.pop().result()


@pytest.mark.asyncio
async def test_stream_wakes_promptly_on_shutdown():
    queue: asyncio.Queue = asyncio.Queue()
    shutdown = asyncio.Event()
    waiter = asyncio.create_task(_wait_once(queue, shutdown))
    await asyncio.sleep(0.05)
    shutdown.set()
    assert await asyncio.wait_for(waiter, timeout=2) == "shutdown"


@pytest.mark.asyncio
async def test_stream_still_wakes_on_notification():
    queue: asyncio.Queue = asyncio.Queue()
    shutdown = asyncio.Event()
    waiter = asyncio.create_task(_wait_once(queue, shutdown))
    await asyncio.sleep(0.05)
    await queue.put(True)
    assert await asyncio.wait_for(waiter, timeout=2) is True
