"""Authenticated version lookup routes and owned subprocess shutdown contracts."""
import asyncio
import json
from unittest.mock import AsyncMock

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
import pytest

from api.auth import require_auth
import api.pb9_version_queries as queries
import api.vps_manager as manager

PIN = 'a' * 40


def test_catalog_and_resolution_require_auth_and_validate_before_query(monkeypatch):
    """No Git query is admitted without authentication or with an invalid selector."""
    app = FastAPI()
    app.include_router(manager.router, prefix='/api/vps-manager')
    lookup = AsyncMock(return_value={'kind': 'recommended', 'ref': '', 'commit': PIN})
    monkeypatch.setattr(queries, 'query', lookup)
    def denied():
        """Provide deterministic auth denial without loading a real session store."""
        raise HTTPException(401, 'Not authenticated')
    app.dependency_overrides[require_auth] = denied
    with TestClient(app) as client:
        assert client.get('/api/vps-manager/pb9/versions').status_code == 401
        assert client.post('/api/vps-manager/pb9/versions/resolve', json={'kind': 'recommended'}).status_code == 401
        lookup.assert_not_called()
        app.dependency_overrides[require_auth] = lambda: object()
        assert client.post('/api/vps-manager/pb9/versions/resolve', json={'kind': 'tag', 'ref': '../bad'}).status_code == 400
        lookup.assert_not_called()
        response = client.post('/api/vps-manager/pb9/versions/resolve', json={'kind': 'recommended'})
        assert response.status_code == 200
        assert response.json()['commit'] == PIN


def test_query_preserves_busy_http_status(monkeypatch):
    """A bounded-admission rejection must not be converted to an upstream failure."""
    monkeypatch.setattr(queries, 'query', AsyncMock(side_effect=HTTPException(429, 'busy')))
    with pytest.raises(HTTPException) as result:
        asyncio.run(manager.pb9_versions_catalog(object()))
    assert result.value.status_code == 429


def test_shutdown_reaps_all_owned_git_groups_and_rejects_new_queries(monkeypatch):
    """Cancellation stops children, drains requests and is idempotent."""
    created = []
    killed = []

    class Process:
        """A pipe-owning subprocess that completes only after group termination."""
        returncode = None
        def __init__(self):
            """Assign a fake identity and independent completion event."""
            self.pid = 10000 + len(created)
            self.stopped = asyncio.Event()
        async def communicate(self):
            """Block the first read until cleanup signals this process group."""
            await self.stopped.wait()
            return b'{}', b''

    async def create(*argv, **kwargs):
        """Capture an environment that contains no user/provider credentials."""
        assert kwargs['start_new_session'] is True
        assert set(kwargs['env']) == {'PATH', 'LANG'}
        process = Process()
        created.append(process)
        return process

    def kill(pid, _signal):
        """Complete pipes and record deterministic cleanup."""
        killed.append(pid)
        next(process for process in created if process.pid == pid).stopped.set()

    monkeypatch.setattr(asyncio, 'create_subprocess_exec', create)
    monkeypatch.setattr(queries.os, 'killpg', kill)

    async def scenario():
        """Admit two, reject a third, then drain owned requests on shutdown."""
        queries.startup()
        tasks = [asyncio.create_task(queries.query('catalog', PIN)) for _ in range(2)]
        while len(created) < 2:
            await asyncio.sleep(0)
        with pytest.raises(HTTPException) as busy:
            await queries.query('catalog', PIN)
        assert busy.value.status_code == 429
        await queries.shutdown()
        await queries.shutdown()
        assert all(task.cancelled() for task in tasks)
        assert not queries._tasks
        with pytest.raises(HTTPException) as stopping:
            await queries.query('catalog', PIN)
        assert stopping.value.status_code == 503
        queries.startup()

    asyncio.run(scenario())
    assert killed == [process.pid for process in created] or sorted(killed) == sorted(process.pid for process in created)


def test_failed_process_creation_removes_registry_entry(monkeypatch):
    """Partial startup cannot permanently consume query admission."""
    monkeypatch.setattr(asyncio, 'create_subprocess_exec', AsyncMock(side_effect=OSError('fixture')))
    async def scenario():
        """Cleanly fail before any child exists."""
        queries.startup()
        with pytest.raises(OSError):
            await queries.query('catalog', PIN)
        assert not queries._tasks
    asyncio.run(scenario())
