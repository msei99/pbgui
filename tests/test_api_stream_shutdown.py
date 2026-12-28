"""Real loopback Uvicorn shutdown with sixteen open production SSE generators."""
import asyncio
from contextlib import AsyncExitStack, asynccontextmanager, nullcontext
import logging
import os
from pathlib import Path
import socket
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
import httpx
import pytest
import uvicorn

from backend.services import PBApiServer as server_module
from api.auth import BrowserOriginMiddleware
from api.read_stream_lifecycle import ReadStreamMiddleware, ReadStreamOwner


def test_managed_entrypoint_exits_nonzero_on_real_lifespan_startup_failure(tmp_path):
    """systemd Restart=on-failure must see Uvicorn's established startup-failure exit code."""
    script = '''
from contextlib import asynccontextmanager
from fastapi import FastAPI
import uvicorn
from backend.services.PBApiServer import _run_api_server
@asynccontextmanager
async def lifespan(app):
    raise RuntimeError("isolated startup failure")
    yield
_run_api_server(uvicorn.Config(FastAPI(lifespan=lifespan), lifespan="on", log_config=None, port=0))
'''
    environment = {**os.environ, 'PYTHONPATH':str(Path(__file__).resolve().parents[1])}
    result = subprocess.run([sys.executable, '-c', script], cwd=tmp_path,
                            env=environment, capture_output=True, text=True, timeout=20)
    assert result.returncode == 3, result.stderr


def test_managed_entrypoint_swallows_normal_keyboard_interrupt(monkeypatch):
    """A started server interrupted through the terminal retains Uvicorn's clean exit."""
    def interrupt():
        """Model the signal re-raised by Uvicorn after a successful startup."""
        raise KeyboardInterrupt
    monkeypatch.setattr(server_module, 'PBGuiUvicornServer',
                        lambda config: SimpleNamespace(started=True, run=interrupt))
    server_module._run_api_server(SimpleNamespace())


@pytest.mark.parametrize('managed', [False, True], ids=['baseline-timeout', 'managed-clean-drain'])
def test_sixteen_sse_streams_close_before_lifespan_without_cancelling_other_work(monkeypatch, caplog, managed):
    """A lifespan-only closer times out; the managed server drains the same real connections."""
    owner = ReadStreamOwner()
    monkeypatch.setattr(server_module, '_read_stream_owner', owner)
    monkeypatch.setattr(server_module, '_restart_status_reader', SimpleNamespace(close=AsyncMock()))
    monkeypatch.setattr(server_module, '_sse_subscribers', [])
    monkeypatch.setattr(server_module, '_api_shutdown_started', False)
    monkeypatch.setattr(server_module, '_read_restart_status', AsyncMock(return_value={'needs_restart':False}))
    monkeypatch.setattr(server_module, 'auth_runtime_status', lambda: {})
    stages = []

    @asynccontextmanager
    async def lifespan(app):
        """Own only this fixture's streams, with no PBGui daemon startup."""
        owner.start()
        try:
            yield
        finally:
            stages.append('lifespan')
            await owner.close()

    app = FastAPI(lifespan=lifespan)
    app.middleware('http')(server_module.redirect_unauthenticated_page)
    app.add_middleware(BrowserOriginMiddleware)
    app.add_middleware(ReadStreamMiddleware, owner=owner)

    @app.get('/api/server-status/stream')
    async def stream():
        """Use the production generator with synthetic nonsecret status metadata."""
        return await server_module.server_status_stream(SimpleNamespace())

    async def scenario():
        """Hold client responses open while the real HTTP server shuts down."""
        listener = socket.socket()
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
        config = uvicorn.Config(app, host='127.0.0.1', port=port, log_config=None,
            access_log=False, lifespan='on', timeout_graceful_shutdown=.5)
        cls = server_module.PBGuiUvicornServer if managed else uvicorn.Server
        server = cls(config)
        server.capture_signals = lambda: nullcontext()
        task = asyncio.create_task(server.serve(sockets=[listener]))
        independent = asyncio.create_task(asyncio.Event().wait())
        try:
            async with httpx.AsyncClient(timeout=3, limits=httpx.Limits(max_connections=32)) as client:
                async with AsyncExitStack() as stack:
                    async def ready():
                        """Fail promptly if this isolated server never starts."""
                        while not server.started:
                            if task.done():
                                await task
                                raise AssertionError('Fixture server stopped during startup')
                            await asyncio.sleep(.005)
                    await asyncio.wait_for(ready(), 3)
                    for _ in range(16):
                        response = await stack.enter_async_context(client.stream('GET',
                            f'http://127.0.0.1:{port}/api/server-status/stream'))
                        assert response.status_code == 200
                        assert (await anext(response.aiter_lines())).startswith('data: ')
                    assert len(owner.tasks) == len(server_module._sse_subscribers) == 16
                    server.should_exit = True
                    await asyncio.wait_for(asyncio.shield(task), 4)
                    assert not independent.done()
                    assert not owner.tasks and not owner.requests
                    assert not server_module._sse_subscribers
        finally:
            server.should_exit = True
            if not task.done():
                await asyncio.wait_for(task, 4)
            independent.cancel()
            await asyncio.gather(independent, return_exceptions=True)
            listener.close()

    with caplog.at_level(logging.ERROR, logger='uvicorn.error'):
        asyncio.run(scenario())
    errors = [record for record in caplog.records if record.name == 'uvicorn.error' and record.levelno >= logging.ERROR]
    assert stages == ['lifespan']
    if managed:
        assert not errors
    else:
        assert any('timeout graceful shutdown exceeded' in record.getMessage() for record in errors)
