"""Regression tests for PB8 backtest persistence and process isolation."""

from __future__ import annotations

import copy
import asyncio
import gzip
import json
import os
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from backend.backtest import backtest_result_index
from api import backtest_v8
from backend.core.master_update_lock import acquire_master_update_lock


@pytest.mark.parametrize('name,argument', [
    ('start_ohlcv_start_date_lookup', {'config': {'backtest': {}}}),
    ('get_ohlcv_start_date_lookup', 'owned-job'),
    ('stop_ohlcv_start_date_lookup', 'owned-job'),
])
def test_start_date_shortcuts_reuse_optimize_handlers(monkeypatch, name, argument):
    """Backtest forwards the exact request and session to the existing shared path."""
    from api import optimize_v8
    session = object()
    received = []
    result = {'status': 'completed'}

    def shared(value, session):
        """Record forwarding without invoking a runtime or starting a job."""
        received.append((value, session))
        return result

    monkeypatch.setattr(optimize_v8, name, shared)
    assert getattr(backtest_v8, name)(argument, session=session) is result
    assert received == [(argument, session)]


def test_start_date_shortcut_preserves_shared_http_error(monkeypatch):
    """A missing shared job remains HTTP 404 rather than a success or generic error."""
    from api import optimize_v8

    def missing(job_id, session):
        """Simulate the existing authenticated progress route's missing-job result."""
        raise HTTPException(status_code=404, detail='OHLCV start-date lookup job not found')

    monkeypatch.setattr(optimize_v8, 'get_ohlcv_start_date_lookup', missing)
    with pytest.raises(HTTPException) as error:
        backtest_v8.get_ohlcv_start_date_lookup('missing', session=None)
    assert error.value.status_code == 404


def test_start_date_lookup_requires_json_request_content_type(monkeypatch):
    """Browser text/plain JSON fails body validation before any runtime job starts."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from api import optimize_v8
    from api.auth import require_auth

    app = FastAPI()
    app.include_router(backtest_v8.router, prefix='/api/backtest-v8')
    app.dependency_overrides[require_auth] = lambda: None
    calls = []

    def start(config):
        """Record validated input without touching runtime data or a bot process."""
        calls.append(config)
        return {'job_id': 'synthetic', 'status': 'queued'}

    monkeypatch.setattr(optimize_v8, 'start_pb8_ohlcv_start_date_job', start)
    with TestClient(app) as client:
        body = json.dumps({'config': {'backtest': {}}})
        invalid = client.post('/api/backtest-v8/ohlcv-start-dates', content=body,
                              headers={'Content-Type': 'text/plain;charset=UTF-8'})
        assert invalid.status_code == 422
        assert isinstance(invalid.json()['detail'], list)
        assert calls == []
        valid = client.post('/api/backtest-v8/ohlcv-start-dates', content=body,
                            headers={'Content-Type': 'application/json'})
        assert valid.status_code == 200
        assert calls == [{'backtest': {}}]


def test_result_pages_reuse_owned_discovery_and_new_load_sees_new_files(tmp_path, monkeypatch):
    """Only one scan is needed per load; filters/owners and new arrivals remain isolated."""
    root = tmp_path / 'results'
    paths = []
    for name in ('first', 'second'):
        directory = root / name
        directory.mkdir(parents=True)
        path = directory / 'analysis.json'
        path.write_text('{"gain": 1.1}')
        paths.append(path)
    scans = []

    def scan(name=None):
        """Return a detached discovery snapshot like the real filesystem scanner."""
        scans.append(name)
        return list(paths)

    monkeypatch.setattr(backtest_v8, '_results_root', lambda: root)
    monkeypatch.setattr(backtest_v8, '_result_analysis_paths', scan)
    monkeypatch.setattr(backtest_v8, '_result_path_snapshots', backtest_v8.OrderedDict())
    monkeypatch.setattr(backtest_result_index, 'PBGDIR', str(tmp_path))
    owner = SimpleNamespace(user_id='fixture')
    first = backtest_v8.get_results(offset=0, limit=1, session=owner, snapshot='new')
    token = first['pagination']['snapshot']
    paths.reverse()
    second = backtest_v8.get_results(offset=1, limit=1, session=owner, snapshot=token)
    assert [row['config_name'] for row in first['results'] + second['results']] == ['first', 'second']
    assert scans == [None]
    for wrong in ({'session': SimpleNamespace(user_id='other')}, {'name': 'other', 'session': owner}):
        with pytest.raises(HTTPException) as denied:
            backtest_v8.get_results(offset=1, limit=1, snapshot=token, **wrong)
        assert denied.value.status_code == 409
    monkeypatch.setattr(backtest_v8, '_results_root', lambda: root / 'changed-installation')
    with pytest.raises(HTTPException) as changed_root:
        backtest_v8.get_results(offset=1, limit=1, session=owner, snapshot=token)
    assert changed_root.value.status_code == 409
    monkeypatch.setattr(backtest_v8, '_results_root', lambda: root)
    fresh = backtest_v8.get_results(offset=0, limit=1, session=owner, snapshot='new')
    assert fresh['results'][0]['config_name'] == 'second' and scans == [None, None]
    backtest_v8._result_path_snapshots[token]['expires'] = 0
    with pytest.raises(HTTPException) as expired:
        backtest_v8.get_results(offset=1, limit=1, session=owner, snapshot=token)
    assert expired.value.status_code == 409
    with pytest.raises(HTTPException) as invalid:
        backtest_v8.get_results(session=owner, snapshot='../escape')
    assert invalid.value.status_code == 422


def test_result_root_reads_current_configured_path_without_runtime_artifact_scan(tmp_path, monkeypatch):
    """Result reads need only the configured directory, even when the runtime is unavailable."""
    configured = [str(tmp_path / 'first')]
    monkeypatch.setattr(backtest_v8, 'pb8dir', lambda: configured[0])

    def unexpected_scan():
        """Forbid readiness work when resolving a result directory."""
        raise AssertionError('Result path lookup must not scan runtime artifacts')

    monkeypatch.setattr(backtest_v8, 'pb8_runtime_status', unexpected_scan)
    monkeypatch.setattr(backtest_v8, '_data_dir', lambda: tmp_path / 'data')
    assert backtest_v8._results_root() == tmp_path / 'first' / 'backtests' / 'pbgui'
    configured[0] = str(tmp_path / 'second')
    assert backtest_v8._results_root() == tmp_path / 'second' / 'backtests' / 'pbgui'
    configured[0] = ''
    assert backtest_v8._backtests_root() == tmp_path / 'data' / '.pb8-unavailable'


def test_active_pagination_can_finish_long_reads_but_idle_snapshots_expire(tmp_path, monkeypatch):
    """A bounded live page sequence must not restart after an arbitrary wall-time limit."""
    clock = [0.0]
    paths = [tmp_path / 'config' / 'run' / 'analysis.json']
    scans = []

    def scan(name=None):
        """Record discovery while avoiding any runtime filesystem access."""
        scans.append(name)
        return list(paths)

    monkeypatch.setattr(backtest_v8, '_results_root', lambda: tmp_path)
    monkeypatch.setattr(backtest_v8, '_result_analysis_paths', scan)
    monkeypatch.setattr(backtest_v8, '_result_path_snapshots', backtest_v8.OrderedDict())
    monkeypatch.setattr(backtest_v8.time, 'monotonic', lambda: clock[0])
    owner = SimpleNamespace(user_id='fixture')
    first, token = backtest_v8._result_page_paths(None, 'new', owner)
    for now in (50, 100, 150, 200, 250):
        clock[0] = now
        page, reused = backtest_v8._result_page_paths(None, token, owner)
        assert list(page) == first and reused == token
    assert scans == [None]
    clock[0] = 311
    with pytest.raises(HTTPException) as expired:
        backtest_v8._result_page_paths(None, token, owner)
    assert expired.value.status_code == 409


def test_result_discovery_scans_once_per_directory_and_excludes_links(tmp_path, monkeypatch):
    """Recursive discovery retains ordering/containment without glob's duplicate scans."""
    root = tmp_path / 'results'
    for name, stamp in (('older', 100), ('newer/nested', 200)):
        directory = root / name
        directory.mkdir(parents=True)
        analysis = directory / 'analysis.json'
        analysis.write_text('{}')
        os.utime(analysis, (stamp, stamp))
    external = tmp_path / 'outside'
    external.mkdir()
    (external / 'analysis.json').write_text('{}')
    (root / 'external-directory').symlink_to(external, target_is_directory=True)
    (root / 'older' / 'linked-analysis').symlink_to(external / 'analysis.json')
    (root / 'linked').mkdir()
    (root / 'linked' / 'analysis.json').symlink_to(external / 'analysis.json')
    (root / 'newer' / 'unrelated.txt').write_text('unrelated')
    visited = []
    scandir = os.scandir

    def counted(directory):
        """Count actual opens without changing the directory iterator contract."""
        visited.append(Path(directory))
        return scandir(directory)

    monkeypatch.setattr(backtest_v8, '_results_root', lambda: root)
    monkeypatch.setattr(backtest_v8.os, 'scandir', counted)
    assert backtest_v8._result_analysis_paths() == [
        root / 'newer' / 'nested' / 'analysis.json', root / 'older' / 'analysis.json']
    assert len(visited) == len(set(visited)) == 5
    assert external not in visited
    visited.clear()
    assert backtest_v8._result_analysis_paths('older') == [root / 'older' / 'analysis.json']
    assert visited == [root / 'older']


def test_result_discovery_worker_lifespan_is_owned_and_shutdown_is_idempotent(monkeypatch):
    """Controller failures cannot skip reader shutdown or retain pagination snapshots."""
    calls = []

    class Controller:
        """Represent an independent queue controller without starting real work."""

        def start(self):
            """Record the controller's start."""
            calls.append('start')

        async def stop(self):
            """Exercise the shared cleanup failure path."""
            raise RuntimeError('fixture controller stop failure')

    class Reader:
        """Own only the fixture reader lifecycle."""

        def __init__(self):
            calls.append('reader created')

        def close(self):
            """Record that no detached job process is touched."""
            calls.append('reader closed')

    monkeypatch.setattr(backtest_v8, '_worker', Controller())
    monkeypatch.setattr(backtest_v8, '_batch_submitter', Controller())
    monkeypatch.setattr(backtest_v8, '_cleanup_orphan_queue_snapshots', lambda: None)
    monkeypatch.setattr(backtest_v8, '_clear_queue_item_cache', lambda: None)
    monkeypatch.setattr(backtest_v8, 'ResultDiscoveryWorker', Reader)
    monkeypatch.setattr(backtest_v8, '_result_discovery_worker', None)
    monkeypatch.setattr(backtest_v8, '_result_discovery_closing', False)
    monkeypatch.setattr(backtest_v8, '_result_path_snapshots', {'fixture': {}})
    backtest_v8.startup()
    backtest_v8.startup()
    asyncio.run(backtest_v8.shutdown())
    asyncio.run(backtest_v8.shutdown())
    assert calls.count('reader created') == calls.count('reader closed') == 1
    assert backtest_v8._result_discovery_worker is None
    assert not backtest_v8._result_path_snapshots
    with pytest.raises(HTTPException) as error:
        backtest_v8._result_analysis_paths()
    assert error.value.status_code == 503


def test_result_discovery_busy_is_explicit_retryable_http_error(tmp_path, monkeypatch):
    """A bounded reader rejects excess work without reporting an empty result set."""
    from backend.backtest.backtest_result_discovery import ResultDiscoveryUnavailable
    monkeypatch.setattr(backtest_v8, '_results_root', lambda: tmp_path)

    def busy(root, selected):
        """Refuse a new read while both owned slots are occupied."""
        raise ResultDiscoveryUnavailable('fixture busy')

    monkeypatch.setattr(backtest_v8, '_result_discovery_worker', SimpleNamespace(discover=busy))
    with pytest.raises(HTTPException) as error:
        backtest_v8._result_analysis_paths()
    assert error.value.status_code == 503


def test_pb8_queue_websocket_has_canonical_and_legacy_routes() -> None:
    """New clients use bt8 while the historical bt7 path remains compatible."""

    paths = {
        route.path
        for route in backtest_v8.router.routes
        if getattr(route, "endpoint", None) is backtest_v8.ws_backtest
    }
    assert paths == {"/ws/bt7", "/ws/bt8"}


def _patch_roots(tmp_path: Path, monkeypatch) -> tuple[Path, Path, Path, Path]:
    """Redirect all PB8 backtest state to an isolated temporary tree."""
    configs = tmp_path / "data" / "bt_v8"
    v7_configs = tmp_path / "data" / "bt_v7"
    queue = tmp_path / "data" / "bt_v8_queue"
    logs = tmp_path / "data" / "logs" / "backtests_v8"
    monkeypatch.setattr(backtest_v8, "_configs_dir", lambda: configs)
    monkeypatch.setattr(backtest_v8, "_v7_configs_dir", lambda: v7_configs)
    monkeypatch.setattr(backtest_v8, "_queue_dir", lambda: queue)
    monkeypatch.setattr(backtest_v8, "_log_dir", lambda: logs)
    monkeypatch.setattr(backtest_v8, "PBGDIR", str(tmp_path))
    return configs, v7_configs, queue, logs


def test_optimize_and_queue_drafts_round_trip_isolated_copies() -> None:
    """PB8 cross-page drafts must validate payloads and not expose mutable store values."""
    backtest_v8._opt_draft_store.clear()
    backtest_v8._queue_draft_store.clear()
    config = {"config_version": "v8.0.0", "bot": {"long": {"risk": {"n_positions": 3}}}}

    optimize_id = backtest_v8.create_optimize_draft({"config": config}, session=None)["draft_id"]
    config["bot"]["long"]["risk"]["n_positions"] = 99
    optimize_payload = backtest_v8.get_optimize_draft(optimize_id, session=None)
    assert optimize_payload["config"]["bot"]["long"]["risk"]["n_positions"] == 3
    assert optimize_payload["override_configs"] == {}

    queue_id = backtest_v8.create_queue_draft(
        {"items": [{
            "name": "candidate",
            "config": optimize_payload["config"],
            "preserve_timerange": True,
            "preserve_exchanges": True,
        }]},
        session=None,
    )["draft_id"]
    queue_payload = backtest_v8.get_queue_draft(queue_id, session=None)
    assert queue_payload["items"] == [{
        "name": "candidate",
        "config": optimize_payload["config"],
        "override_configs": {},
        "preserve_timerange": True,
        "preserve_exchanges": True,
    }]

    with pytest.raises(HTTPException) as error:
        backtest_v8.create_queue_draft({"items": []}, session=None)
    assert error.value.status_code == 422

    with pytest.raises(HTTPException) as error:
        backtest_v8.create_queue_draft(
            {"items": [{"config": optimize_payload["config"], "preserve_exchanges": "yes"}]},
            session=None,
        )
    assert error.value.status_code == 422

    with pytest.raises(HTTPException) as error:
        backtest_v8.create_queue_draft(
            {"items": [{"config": optimize_payload["config"], "preserve_timerange": "yes"}]},
            session=None,
        )
    assert error.value.status_code == 422


@pytest.mark.parametrize(
    ("started_at", "expected"),
    [
        (None, "queued"),
        (99.0, "running"),
        (95.0, "error"),
        (90.0, "error"),
        ("invalid", "error"),
    ],
)
def test_queue_status_does_not_flash_error_while_runner_publishes_pid(
    monkeypatch, started_at, expected: str
) -> None:
    """Only a freshly started queue item remains running during the bounded PID publication gap."""
    monkeypatch.setattr(backtest_v8, "_read_process_record", lambda _filename: None)
    monkeypatch.setattr(backtest_v8, "_read_runner_state", lambda _filename: None)
    monkeypatch.setattr(backtest_v8.time, "time", lambda: 100.0)

    data = {"filename": "job"}
    if started_at is not None:
        data["started_at"] = started_at
    assert backtest_v8._queue_status(data) == (expected, None)


def test_pb8_legacy_results_are_read_only_safe_and_exclude_managed_root(
    tmp_path: Path, monkeypatch
) -> None:
    """PB8 should discover valid legacy artifacts without widening managed deletion."""
    backtests = tmp_path / "pb8" / "backtests"
    legacy_result = backtests / "combined" / "2026-08-27T01_00_00"
    managed_result = backtests / "pbgui" / "managed" / "combined" / "2026-08-27T02_00_00"
    invalid_result = backtests / "binance" / "invalid"
    for result_dir in (legacy_result, managed_result, invalid_result):
        result_dir.mkdir(parents=True)
        (result_dir / "analysis.json").write_text(json.dumps({"gain_usd": 1.2}), encoding="utf-8")
    config = {
        "config_version": "v8.0.0",
        "backtest": {
            "base_dir": "backtests",
            "exchanges": ["binance", "bybit"],
            "starting_balance": 1000,
        },
        "live": {
            "strategy_kind": "trailing_martingale",
            "approved_coins": {"long": ["LTC"], "short": []},
        },
        "bot": {
            "long": {"risk": {"n_positions": 1, "total_wallet_exposure_limit": 1.0}},
            "short": {"risk": {"n_positions": 0, "total_wallet_exposure_limit": 0.0}},
        },
    }
    for result_dir in (legacy_result, managed_result):
        (result_dir / "config.json").write_text(json.dumps(config), encoding="utf-8")
    (invalid_result / "config.json").write_text(
        json.dumps({"config_version": "v7.0.0", "backtest": {}}), encoding="utf-8"
    )
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "analysis.json").write_text("{}", encoding="utf-8")
    try:
        (backtests / "linked").symlink_to(outside, target_is_directory=True)
    except OSError:
        pass
    monkeypatch.setattr(backtest_v8, "_backtests_root", lambda: backtests)

    payload = backtest_v8.list_legacy_results(session=None)

    assert payload["read_only"] is True
    assert len(payload["results"]) == 1
    result = payload["results"][0]
    assert result["path"] == str(legacy_result)
    assert result["config_name"] == "Legacy combined"
    assert result["exchange_dir"] == "combined"
    assert result["backtest_version"] == "v8"
    assert result["strategy"] == "trailing_martingale"
    assert backtest_v8.get_result_analysis(str(legacy_result), session=None)["gain_usd"] == 1.2
    with pytest.raises(HTTPException) as delete_error:
        backtest_v8.delete_result(str(legacy_result), session=None)
    assert delete_error.value.status_code == 400
    with pytest.raises(HTTPException) as draft_error:
        backtest_v8.create_result_run_draft({"path": str(legacy_result)}, session=None)
    assert draft_error.value.status_code == 400
    assert legacy_result.is_dir()


def test_build_optimize_preset_from_pb8_backtest_result(tmp_path: Path, monkeypatch, pb7_config_runtime) -> None:
    """PB8 backtest results generate nested PB8 optimize bounds and scoring."""
    result_dir = tmp_path / "demo" / "result-1"
    result_dir.mkdir(parents=True)
    config = {
        "config_version": "v8.0.0",
        "backtest": {"base_dir": "demo"},
        "bot": {
            "long": {"risk": {"n_positions": 3}},
            "short": {"risk": {"n_positions": 0}},
        },
        "optimize": {
            "bounds": {"long": {"risk": {"n_positions": [1, 5, 1]}}},
            "scoring": [{"metric": "adg", "goal": "maximize"}],
            "limits": [],
        },
    }
    (result_dir / "config.json").write_text(json.dumps(config), encoding="utf-8")
    (result_dir / "analysis.json").write_text(json.dumps({"adg": 0.02}), encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "_resolve_result_dir", lambda _path, **_kwargs: result_dir)
    monkeypatch.setattr(
        backtest_v8,
        "get_pb8_optimize_metadata",
        lambda: {"scoring_goals": {"adg": "maximize"}},
    )

    result = backtest_v8.build_result_optimize_preset(
        {
            "result_path": str(result_dir),
            "preset": {
                "direction": "Balanced (keep run scoring)",
                "bounds_window_pct": 10,
                "show_near_bounds": True,
            },
        },
        session=None,
    )

    assert result["ok"] is True
    assert result["preset_config"]["config_version"] == "v8.0.0"
    assert result["preset_config"]["optimize"]["bounds"]["long"]["risk"]["n_positions"] == [3.0, 4.0, 1.0]
    assert result["near_bounds_count"] == 0


def test_result_run_draft_reuses_canonical_result_without_pb8_prepare(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Add to Run stores the emitted PB8 result directly instead of re-preparing it."""

    result_dir = tmp_path / "result-1"
    result_dir.mkdir()
    config = {
        "live": {"user": "alice"},
        "logging": {"dir": "None", "level": 1},
        "monitor": {"root_dir": "None", "enabled": True},
        "pbgui": {"enabled_on": "old-host"},
    }
    (result_dir / "config.json").write_text(json.dumps(config), encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "_resolve_result_dir", lambda _path, **_kwargs: result_dir)
    captured = {}

    def store(candidate: dict) -> dict:
        captured["config"] = candidate
        return {"draft_id": "draft-1", "expires_in": 300}

    monkeypatch.setattr(backtest_v8, "store_v8_editor_draft", store)

    result = backtest_v8.create_result_run_draft({"path": "result-1"}, session=None)

    assert result == {"draft_id": "draft-1", "expires_in": 300, "name": "result-1"}
    assert captured["config"]["live"]["user"] == "alice"
    assert captured["config"]["logging"] == {"dir": "logs", "level": 1}
    assert captured["config"]["monitor"] == {"root_dir": "monitor", "enabled": True}
    assert captured["config"]["pbgui"] == {"enabled_on": "disabled", "runtime": "pb8"}


def test_shared_backtest_refine_builder_routes_pb8_actions_to_pb8() -> None:
    """The shared result builder must save, queue, and open PB8 presets in PB8 APIs."""
    source = (Path(__file__).parents[1] / "frontend" / "js" / "optimize_preset_builder.js").read_text(encoding="utf-8")
    page = (Path(__file__).parents[1] / "frontend" / "v7_backtest.html").read_text(encoding="utf-8")

    assert "'/api/optimize-'" in source
    assert "'/api/backtest-'" in source
    assert "credentials: 'same-origin'" in source
    assert "Authorization" not in source
    assert "var version = archived" in page
    assert "restored.version : resultData.backtest_version || 'v7').toLowerCase() : BACKTEST_VERSION" in page
    assert "saveOptimizePresetConfig(name, config, version)" in page
    assert "queueOptimizePreset(name, version)" in page
    assert "openOptimizeSeedDraft(config, name, version, isCurrent)" in page
    assert "optimize_preset_builder.js?v=8" in page


def test_concurrent_pb8_draft_creation_stays_bounded() -> None:
    """Parallel FastAPI worker threads must not corrupt or overfill draft stores."""
    backtest_v8._opt_draft_store.clear()
    backtest_v8._queue_draft_store.clear()
    errors: list[Exception] = []

    def create_drafts(worker: int) -> None:
        try:
            for index in range(40):
                backtest_v8.create_optimize_draft({"config": {"worker": worker, "index": index}}, session=None)
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=create_drafts, args=(worker,)) for worker in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)

    assert errors == []
    assert all(not thread.is_alive() for thread in threads)
    assert len(backtest_v8._opt_draft_store) == backtest_v8._MAX_DRAFTS


def test_run_to_backtest_draft_preserves_sparse_override_bundle() -> None:
    """PB8 Run handoffs retain referenced override files as isolated copies."""
    backtest_v8._opt_draft_store.clear()
    config = {
        "coin_overrides": {"BTC": {"override_config_path": "BTC.json"}},
        "bot": {"long": {"risk": {"n_positions": 3}}},
    }
    override = {"bot": {"long": {"risk": {"n_positions": 1}}}}

    draft_id = backtest_v8.create_optimize_draft(
        {"config": config, "override_configs": {"BTC.json": override}},
        session=None,
    )["draft_id"]
    override["bot"]["long"]["risk"]["n_positions"] = 99
    payload = backtest_v8.get_optimize_draft(draft_id, session=None)

    assert payload["override_configs"]["BTC.json"]["bot"]["long"]["risk"]["n_positions"] == 1


def test_ohlcv_preload_logs_and_transforms_validation_failure(monkeypatch) -> None:
    """PB8 preload validation failures must be logged and exposed as HTTP 422."""
    messages = []
    monkeypatch.setattr(
        backtest_v8,
        "start_pb8_ohlcv_preload_job",
        lambda _config: (_ for _ in ()).throw(ValueError("source not ready")),
    )
    monkeypatch.setattr(
        backtest_v8,
        "_log",
        lambda service, message, **kwargs: messages.append((service, message, kwargs)),
    )

    with pytest.raises(HTTPException) as error:
        backtest_v8.start_ohlcv_preload({"config": {}}, None)

    assert error.value.status_code == 422
    assert error.value.detail == "source not ready"
    assert any("OHLCV preload failed" in message for _service, message, _kwargs in messages)


def test_migrate_v7_keeps_source_and_opens_unsaved_draft(tmp_path, monkeypatch) -> None:
    """Successful conversion must leave PB7 unchanged and publish nothing before manual Save."""
    configs, v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    source = v7_configs / "demo" / "backtest.json"
    source.parent.mkdir(parents=True)
    source_payload = {
        "config_version": "v7",
        "backtest": {"starting_balance": 1000},
        "live": {"base_config_path": "/tmp/stale.json"},
        "pbgui": {"market_cap": 25},
    }
    source.write_text(json.dumps(source_payload), encoding="utf-8")
    report = {"output_written": True, "status": "ok", "manual_review_fields": []}
    migrated = {"config_version": "v8.0.0", "backtest": {}}

    def fake_migrate(source_path, output_path, **_kwargs):
        assert Path(source_path) != source
        assert json.loads(Path(source_path).read_text(encoding="utf-8")) == {
            "config_version": "v7",
            "backtest": {"starting_balance": 1000},
            "live": {},
        }
        Path(output_path).write_text(json.dumps(migrated), encoding="utf-8")
        return {"report": report, "config": migrated}

    monkeypatch.setattr(backtest_v8, "migrate_pb7_config", fake_migrate)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("Convert must not save")),
    )
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)

    response = backtest_v8.migrate_v7(
        {"source_name": "demo", "target_name": "demo_v8"},
        session=None,
    )

    assert response["name"] == "demo_v8"
    assert response["editor"] == "backtest"
    assert response["draft_id"]
    assert json.loads(source.read_text(encoding="utf-8")) == source_payload
    draft = backtest_v8.get_optimize_draft(response["draft_id"], session=None)
    assert draft["migration_report"]["status"] == "ok"
    assert draft["migration_report"]["pbgui_source_adjustments"] == ["pbgui", "live.base_config_path"]
    assert draft["config"]["backtest"]["base_dir"] == "backtests/pbgui/demo_v8"
    assert not (configs / "demo_v8").exists()


def test_migrate_v7_postprocesses_optimizer_safety_before_publish(tmp_path, monkeypatch) -> None:
    """Backtest conversion must publish the same optimizer-safe shape as the Optimize editor."""
    configs, v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    source = v7_configs / "demo" / "backtest.json"
    source.parent.mkdir(parents=True)
    source.write_text(
        json.dumps(
            {
                "bot": {
                    "long": {
                        "risk_wel_enforcer_threshold": 0.938,
                        "risk_twel_enforcer_threshold": 1.01,
                    },
                    "short": {},
                }
            }
        ),
        encoding="utf-8",
    )
    migrated = {
        "config_version": "v8.0.0",
        "backtest": {},
        "live": {"strategy_kind": "trailing_grid_v7"},
        "bot": {
            "long": {
                "risk": {
                    "n_positions": 4,
                    "total_wallet_exposure_limit": 1.6,
                    "position_exposure_enforcer_enabled": False,
                    "position_exposure_enforcer_threshold": 0.938,
                    "total_exposure_enforcer_enabled": False,
                    "total_exposure_enforcer_threshold": 1.01,
                },
                "hsl": {"no_restart_drawdown_threshold": 0.5},
            },
            "short": {
                "risk": {"n_positions": 0, "total_wallet_exposure_limit": 0.0},
                "hsl": {"no_restart_drawdown_threshold": 0.5},
            },
        },
        "optimize": {
            "enable_overrides": ["lossless_close_trailing", "forward_tp_grid"],
            "fixed_params": [],
            "fixed_runtime_overrides": {
                "bot.long.hsl_no_restart_drawdown_threshold": 1,
                "bot.short.hsl_no_restart_drawdown_threshold": 1,
            },
            "bounds": {},
            "scoring": [],
            "limits": [],
        },
    }

    def fake_migrate(_source_path, output_path, **_kwargs):
        Path(output_path).write_text(json.dumps(migrated), encoding="utf-8")
        return {
            "report": {"output_written": True, "status": "ok", "manual_review_fields": []},
            "config": migrated,
        }

    def fake_save(config, path):
        Path(path).write_text(json.dumps(config), encoding="utf-8")
        return config

    validated = []
    monkeypatch.setattr(backtest_v8, "migrate_pb7_config", fake_migrate)
    monkeypatch.setattr(backtest_v8, "save_prepared_pb8_config", fake_save)
    monkeypatch.setattr(
        backtest_v8,
        "validate_pb8_optimizer_overrides",
        lambda config, **_kwargs: validated.append(copy.deepcopy(config)),
    )
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)

    response = backtest_v8.migrate_v7(
        {"source_name": "demo", "target_name": "demo_v8"},
        session=None,
    )

    draft = backtest_v8.get_optimize_draft(response["draft_id"], session=None)
    saved = draft["config"]
    assert saved["optimize"]["enable_overrides"] == ["forward_tp_grid"]
    assert saved["optimize"]["fixed_runtime_overrides"] == {
        "bot.long.hsl.no_restart_drawdown_threshold": 1,
        "bot.short.hsl.no_restart_drawdown_threshold": 1,
    }
    assert saved["optimize"]["fixed_params"] == ["bot.short"]
    assert saved["bot"]["long"]["risk"]["position_exposure_enforcer_enabled"] is True
    assert saved["bot"]["long"]["risk"]["total_exposure_enforcer_enabled"] is True
    assert validated[0]["optimize"]["enable_overrides"] == ["forward_tp_grid"]
    assert response["report"]["status"] == "ok_with_adjustments"
    assert response["report"]["manual_review_required"] is False
    assert any(
        "lossless_close_trailing" in item["detail"]
        for item in response["report"]["pbgui_post_migration_adjustments"]
    )
    assert not (configs / "demo_v8").exists()


def test_migration_sanitizer_resolves_context_safe_legacy_fields() -> None:
    """Backtest-only migration drops live execution gates and uses canonical reducer aliases."""
    source = {
        "live": {
            "empty_means_all_approved": False,
            "price_distance_threshold": 0.006,
        },
        "bot": {
            "long": {"filter_volatility_drop_pct": 0.0},
            "short": {"filter_volatility_drop_pct": 0},
        },
        "backtest": {
            "aggregate": {"default": "mean"},
            "exchange": "binance",
            "exchanges": ["binance", "bybit"],
        },
        "optimize": {"bounds": {"long_filter_volatility_drop_pct": [0.0, 0.0]}},
    }

    backtest, adjustments = backtest_v8._sanitize_v7_migration_payload(source, "backtest_result")
    run, _run_adjustments = backtest_v8._sanitize_v7_migration_payload(source, "run_config")
    run, churn_plan, churn_adjustments = backtest_v8.extract_legacy_churn_gate(run)

    assert "initial_entry_exec_max_market_dist_pct" not in backtest["live"]
    assert "price_distance_threshold" not in backtest["live"]
    assert "empty_means_all_approved" not in backtest["live"]
    assert "initial_entry_exec_max_market_dist_pct" not in run["live"]
    assert "price_distance_threshold" not in run["live"]
    assert churn_plan == {
        "source_field": "live.price_distance_threshold",
        "value": 0.006,
        "explicit_churn_keys": [],
    }
    assert churn_adjustments == ["live.price_distance_threshold -> PB8 canonical churn-gate migration"]
    assert "empty_means_all_approved" not in run["live"]
    assert "filter_volatility_drop_pct" not in run["bot"]["long"]
    assert "filter_volatility_drop_pct" not in run["bot"]["short"]
    assert run["backtest"]["reducer"] == {"default": "mean"}
    assert "aggregate" not in run["backtest"]
    assert run["optimize"] == source["optimize"]
    assert backtest["backtest"]["reducer"] == {"default": "mean"}
    assert "aggregate" not in backtest["backtest"]
    assert "exchange" not in backtest["backtest"]
    assert "live.price_distance_threshold (live-only; omitted for backtest)" in adjustments
    assert "backtest.aggregate -> backtest.reducer" in adjustments


def test_normalize_config_filters_suite_scenarios_to_selected_exchanges() -> None:
    """Removing a base exchange must remove or narrow stale PB8 suite scenarios."""
    config = {
        "backtest": {
            "exchanges": ["hyperliquid"],
            "suite_enabled": True,
            "scenarios": [
                {"label": "hyperliquid", "exchanges": ["hyperliquid"]},
                {"label": "bybit", "exchanges": ["bybit"]},
                {"label": "mixed", "exchanges": ["bybit", "hyperliquid"]},
                {"label": "inherits-base"},
            ],
        }
    }

    normalized = backtest_v8._normalize_config(config, "suite")

    assert normalized["backtest"]["scenarios"] == [
        {"label": "hyperliquid", "exchanges": ["hyperliquid"]},
        {"label": "mixed", "exchanges": ["hyperliquid"]},
        {"label": "inherits-base"},
    ]
    assert config["backtest"]["scenarios"][1]["exchanges"] == ["bybit"]


def test_normalize_config_preserves_malformed_suite_exchanges_for_pb8_validation() -> None:
    """PBGui must not hide malformed exchange values while removing stale valid names."""
    config = {
        "backtest": {
            "exchanges": ["hyperliquid", 42, ""],
            "suite_enabled": True,
            "scenarios": [
                {"label": "invalid", "exchanges": ["bybit", 42, ""]},
            ],
        }
    }

    normalized = backtest_v8._normalize_config(config, "suite")

    assert normalized["backtest"]["exchanges"] == ["hyperliquid", 42, ""]
    assert normalized["backtest"]["scenarios"] == [
        {"label": "invalid", "exchanges": [42, ""]},
    ]


def test_migration_review_marks_only_existing_canonical_fields() -> None:
    """Review metadata must never recreate retired V7 paths in a V8 draft."""
    config = {"bot": {"long": {"example": 1}, "short": {}}, "live": {}}

    review, param_status = backtest_v8._migration_review_config(
        config,
        {"bot.long.example": 42, "live.retired_parameter": 0.1},
    )

    assert review["bot"]["long"]["example"] == 1
    assert "retired_parameter" not in review["live"]
    assert param_status == {"long": {"example": "review"}, "short": {}}


def test_postprocess_review_fields_block_even_when_optimize_findings_are_context_filtered() -> None:
    """PBGui safety conflicts must block a Backtest bundle that could later crash Optimize."""
    field = "optimize.fixed_runtime_overrides.bot.long.hsl_no_restart_drawdown_threshold"
    review, _values = backtest_v8._migration_review_payload(
        {
            "status": "manual_review_required",
            "manual_review_fields": [field],
            "pbgui_post_migration_review_fields": [field],
        },
        {},
        "backtest_config",
    )

    assert review["manual_review_required"] is True
    assert review["manual_review_fields"] == [field]


def test_success_report_keeps_filtered_official_findings_separate() -> None:
    """Published context status must agree with its fields without discarding official provenance."""
    report = {
        "status": "unsafe_manual_review_output_written",
        "manual_review_required": True,
        "manual_review_fields": ["live.execution_delay_seconds"],
        "dropped_unsupported_fields": [],
    }
    review = {
        "manual_review_fields": [],
        "dropped_unsupported_fields": [],
    }

    contextual = backtest_v8._successful_migration_report(report, review)

    assert contextual["status"] == "ok"
    assert contextual["manual_review_required"] is False
    assert contextual["manual_review_fields"] == []
    assert contextual["official_review"]["manual_review_fields"] == ["live.execution_delay_seconds"]


def test_legacy_churn_alias_conflict_is_rejected_before_migration() -> None:
    """Two contradictory retired distance fields must not be resolved silently."""
    with pytest.raises(ValueError, match="conflicts with"):
        backtest_v8.extract_legacy_churn_gate(
            {
                "live": {
                    "price_distance_threshold": 0.006,
                    "initial_entry_exec_max_market_dist_pct": 0.005,
                }
            }
        )


@pytest.mark.parametrize(
    ("source_type", "filename"),
    [("run_config", "config.json"), ("backtest_result", "config.json")],
)
def test_migrate_v7_accepts_managed_run_and_result_sources(
    tmp_path, monkeypatch, source_type: str, filename: str
) -> None:
    """Run and result conversions must use only their managed source roots."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    run_root = tmp_path / "data" / "run_v7"
    result_root = tmp_path / "pb7" / "backtests" / "pbgui"
    monkeypatch.setattr(backtest_v8, "_run_v7_dir", lambda: run_root)
    monkeypatch.setattr(backtest_v8, "_v7_results_dir", lambda: result_root)
    source_dir = run_root / "demo" if source_type == "run_config" else result_root / "demo" / "bybit" / "run-1"
    source_dir.mkdir(parents=True)
    (source_dir / filename).write_text(json.dumps({"backtest": {}}), encoding="utf-8")
    if source_type == "backtest_result":
        (source_dir / "analysis.json").write_text("{}", encoding="utf-8")
    migrated = {"config_version": "v8.0.0", "backtest": {}}

    def fake_migrate(_source_path, output_path, **_kwargs):
        Path(output_path).write_text(json.dumps(migrated), encoding="utf-8")
        return {"report": {"output_written": True, "manual_review_fields": []}, "config": migrated}

    monkeypatch.setattr(backtest_v8, "migrate_pb7_config", fake_migrate)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("Convert must not save")),
    )
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)
    body = {"source_type": source_type, "source_name": "demo", "target_name": f"{source_type}_v8"}
    if source_type == "backtest_result":
        body["source_path"] = str(source_dir)

    response = backtest_v8.migrate_v7(body, session=None)

    assert response["name"] == f"{source_type}_v8"
    if source_type == "run_config":
        assert response["editor"] == "run"
        assert response["draft_id"]
        assert not (configs / f"{source_type}_v8").exists()
    else:
        assert response["editor"] == "backtest"
        assert response["draft_id"]
        assert not (configs / f"{source_type}_v8").exists()


def test_migrate_v7_result_uses_effective_fees_recorded_in_fills(tmp_path, monkeypatch) -> None:
    """Result conversion must replace normalized fee defaults with historical fill rates."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    pb7_root = tmp_path / "pb7"
    result_root = pb7_root / "backtests" / "pbgui"
    result_dir = result_root / "demo" / "bybit" / "run-1"
    result_dir.mkdir(parents=True)
    source_payload = {
        "config_version": "v7.12.0",
        "backtest": {"maker_fee_override": 0.0004, "taker_fee_override": None},
    }
    (result_dir / "config.json").write_text(json.dumps(source_payload), encoding="utf-8")
    (result_dir / "analysis.json").write_text("{}", encoding="utf-8")
    settings_path = pb7_root / "caches" / "market_specific_settings.json"
    settings_path.parent.mkdir(parents=True)
    settings_path.write_text(
        json.dumps({"HYPE": {"linear": True, "c_mult": 1.0}}),
        encoding="utf-8",
    )
    (result_dir / "dataset.json").write_text(
        json.dumps({"market_specific_settings_file": str(settings_path)}),
        encoding="utf-8",
    )
    (result_dir / "fills.csv").write_text(
        "coin,fee_paid,qty,price,liquidity\n"
        "HYPE,-0.02,1,100,maker\n"
        "HYPE,-0.04,2,100,maker\n"
        "HYPE,-0.055,1,100,taker\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(backtest_v8, "pb7dir", lambda: str(pb7_root))
    monkeypatch.setattr(backtest_v8, "_v7_results_dir", lambda: result_root)
    captured = {}
    migrated = {"config_version": "v8.0.0", "backtest": {}}

    def fake_migrate(source_path, output_path, **_kwargs):
        captured.update(json.loads(Path(source_path).read_text(encoding="utf-8")))
        Path(output_path).write_text(json.dumps(migrated), encoding="utf-8")
        return {
            "report": {"output_written": True, "status": "ok", "manual_review_fields": []},
            "config": migrated,
        }

    monkeypatch.setattr(backtest_v8, "migrate_pb7_config", fake_migrate)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("Convert must not save")),
    )
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)

    response = backtest_v8.migrate_v7(
        {
            "source_type": "backtest_result",
            "source_name": "demo",
            "source_path": str(result_dir),
            "target_name": "demo_v8",
        },
        session=None,
    )

    assert captured["backtest"]["maker_fee_override"] == pytest.approx(0.0002)
    assert captured["backtest"]["taker_fee_override"] == pytest.approx(0.00055)
    assert json.loads((result_dir / "config.json").read_text(encoding="utf-8")) == source_payload
    adjustments = response["report"]["pbgui_result_fee_adjustments"]
    assert adjustments == [
        {
            "field": "backtest.maker_fee_override",
            "result_config_value": 0.0004,
            "effective_value": pytest.approx(0.0002),
            "evidence": "fills.csv",
        },
        {
            "field": "backtest.taker_fee_override",
            "result_config_value": None,
            "effective_value": pytest.approx(0.00055),
            "evidence": "fills.csv",
        },
    ]
    draft = backtest_v8.get_optimize_draft(response["draft_id"], session=None)
    assert draft["migration_report"]["pbgui_result_fee_adjustments"] == response["report"]["pbgui_result_fee_adjustments"]
    assert not (configs / "demo_v8").exists()


def test_migrate_v7_rejects_result_path_outside_pb7_root(tmp_path, monkeypatch) -> None:
    """Browser-provided result paths must not select arbitrary config files."""
    _patch_roots(tmp_path, monkeypatch)
    result_root = tmp_path / "pb7" / "backtests" / "pbgui"
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "config.json").write_text("{}", encoding="utf-8")
    (outside / "analysis.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "_v7_results_dir", lambda: result_root)

    with pytest.raises(HTTPException) as error:
        backtest_v8.migrate_v7(
            {
                "source_type": "backtest_result",
                "source_name": "demo",
                "source_path": str(outside),
                "target_name": "demo_v8",
            },
            session=None,
        )

    assert error.value.status_code == 400


def test_migrate_v7_existing_target_still_opens_unsaved_draft(tmp_path, monkeypatch) -> None:
    """Convert must not open or overwrite an existing target before the user reviews the draft."""
    configs, v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    source = v7_configs / "demo" / "backtest.json"
    source.parent.mkdir(parents=True)
    source.write_text("{}", encoding="utf-8")
    target = configs / "demo_v8"
    target.mkdir(parents=True)
    (target / "backtest.json").write_text('{"existing": true}', encoding="utf-8")
    migrated = {"config_version": "v8.0.0", "backtest": {}}
    monkeypatch.setattr(
        backtest_v8,
        "migrate_pb7_config",
        lambda *_args, **_kwargs: {
            "report": {"output_written": True, "status": "ok", "manual_review_fields": []},
            "config": migrated,
        },
    )
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)

    response = backtest_v8.migrate_v7(
        {"source_name": "demo", "target_name": "demo_v8"},
        session=None,
    )

    assert response["editor"] == "backtest"
    assert response["draft_id"]
    assert (target / "backtest.json").read_text(encoding="utf-8") == '{"existing": true}'


def test_failed_migration_publishes_no_v8_config(tmp_path, monkeypatch) -> None:
    """Manual-review migration output must not leave a usable target or staging directory."""
    configs, v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    source = v7_configs / "demo" / "backtest.json"
    source.parent.mkdir(parents=True)
    source.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        backtest_v8,
        "migrate_pb7_config",
        lambda *_args, **_kwargs: {
            "report": {"output_written": False, "manual_review_fields": ["bot.long.example"]}
        },
    )

    with pytest.raises(HTTPException) as error:
        backtest_v8.migrate_v7(
            {"source_name": "demo", "target_name": "demo_v8"},
            session=None,
        )

    assert error.value.status_code == 422
    assert error.value.detail["code"] == "migration_manual_review"
    assert error.value.detail["report"]["manual_review_fields"] == ["bot.long.example"]
    assert not (configs / "demo_v8").exists()
    assert not list(configs.glob(".migrate-*"))


def test_manual_review_output_is_not_published_as_runnable_config(tmp_path, monkeypatch) -> None:
    """Best-effort PB8 output opens as a draft while remaining unpublished."""
    configs, v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    source = v7_configs / "demo" / "backtest.json"
    source.parent.mkdir(parents=True)
    source.write_text(json.dumps({"bot": {"long": {"example": 42}}}), encoding="utf-8")
    monkeypatch.setattr(
        backtest_v8,
        "migrate_pb7_config",
        lambda *_args, **_kwargs: {
            "report": {"output_written": True, "manual_review_fields": ["bot.long.example"]},
            "config": {"config_version": "v8.0.0", "backtest": {}},
        },
    )

    result = backtest_v8.migrate_v7(
        {
            "source_name": "demo",
            "target_name": "demo_v8",
            "allow_manual_review_output": True,
        },
        session=None,
    )
    draft = backtest_v8.get_optimize_draft(result["draft_id"], session=None)

    assert result["review_required"] is True
    assert draft["config"]["config_version"] == "v8.0.0"
    assert "bot" not in draft["config"]
    assert draft["param_status"] == {"long": {}, "short": {}}
    assert draft["migration_report"]["manual_review_fields"] == ["bot.long.example"]
    assert draft["migration_review_values"] == {"bot.long.example": 42}
    assert not (configs / "demo_v8").exists()
    assert not list(configs.glob(".migrate-*"))


def test_run_migration_review_uses_run_editor_draft_store(tmp_path, monkeypatch) -> None:
    """V7 Run review output must stay in the PB8 Run editor and never enter Backtest storage."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    source = tmp_path / "data" / "run_v7" / "demo" / "config.json"
    source.parent.mkdir(parents=True)
    source.write_text(
        json.dumps(
            {
                "live": {"example": 42},
                "backtest": {"suite": {"enabled": False}},
                "optimize": {"bounds": {"example": [0.0, 1.0]}},
            }
        ),
        encoding="utf-8",
    )
    migrated = {"config_version": "v8.0.0", "backtest": {}, "live": {}, "bot": {}, "optimize": {}}
    monkeypatch.setattr(
        backtest_v8,
        "migrate_pb7_config",
        lambda *_args, **_kwargs: {
            "report": {
                "output_written": True,
                "manual_review_fields": [
                    "live.example",
                    "backtest.suite",
                    "optimize.bounds.example",
                ],
            },
            "config": migrated,
        },
    )

    result = backtest_v8.migrate_v7(
        {
            "source_type": "run_config",
            "source_name": "demo",
            "target_name": "demo_v8",
            "allow_manual_review_output": True,
        },
        session=None,
    )
    from api import v8_instances
    draft = v8_instances.get_v8_editor_draft(result["draft_id"], session=None)

    assert result["editor"] == "run"
    assert "example" not in draft["config"]["live"]
    assert draft["migration_report"]["manual_review_fields"] == ["live.example"]
    assert draft["migration_review_values"] == {"live.example": 42}
    assert not (configs / "demo_v8").exists()


def test_run_legacy_churn_gate_is_canonicalized_by_pb8_without_review(tmp_path, monkeypatch) -> None:
    """Retired Run distance gates must use PB8's canonical automatic migration."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    source = tmp_path / "data" / "run_v7" / "demo" / "config.json"
    source.parent.mkdir(parents=True)
    source.write_text(
        json.dumps(
            {
                "live": {"price_distance_threshold": 0.006},
                "backtest": {"suite": {"enabled": False}},
                "optimize": {"bounds": {"example": [0.0, 1.0]}},
            }
        ),
        encoding="utf-8",
    )
    migrated = {
        "config_version": "v8.0.0",
        "live": {
            "order_replacement_churn_gate_activation_count": 10,
            "order_replacement_churn_gate_market_dist_pct": 0.005,
            "order_replacement_churn_gate_stability_minutes": 2.0,
            "order_replacement_churn_gate_window_minutes": 10.0,
        },
        "backtest": {},
        "bot": {},
        "optimize": {},
    }
    captured = {}

    def fake_migrate(source_path, _output_path, **_kwargs):
        migrated_source = json.loads(Path(source_path).read_text(encoding="utf-8"))
        assert "price_distance_threshold" not in migrated_source["live"]
        assert "initial_entry_exec_max_market_dist_pct" not in migrated_source["live"]
        return {
            "report": {"output_written": True, "manual_review_fields": ["backtest.suite"]},
            "config": migrated,
        }

    def fake_prepare(config, **_kwargs):
        captured.update(config["live"])
        prepared = copy.deepcopy(config)
        prepared["live"].pop("initial_entry_exec_max_market_dist_pct")
        prepared["live"]["order_replacement_churn_gate_activation_count"] = 10
        prepared["live"]["order_replacement_churn_gate_market_dist_pct"] = 0.006
        prepared["live"]["order_replacement_churn_gate_stability_minutes"] = 2.0
        prepared["live"]["order_replacement_churn_gate_window_minutes"] = 10.0
        return prepared

    monkeypatch.setattr(backtest_v8, "migrate_pb7_config", fake_migrate)
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", fake_prepare)

    result = backtest_v8.migrate_v7(
        {
            "source_type": "run_config",
            "source_name": "demo",
            "target_name": "demo_v8",
            "allow_manual_review_output": True,
        },
        session=None,
    )
    from api import v8_instances
    draft = v8_instances.get_v8_editor_draft(result["draft_id"], session=None)

    assert result["review_required"] is False
    assert captured["initial_entry_exec_max_market_dist_pct"] == 0.006
    assert "order_replacement_churn_gate_market_dist_pct" not in captured
    assert draft["config"]["live"]["order_replacement_churn_gate_market_dist_pct"] == 0.006
    assert "initial_entry_exec_max_market_dist_pct" not in draft["config"]["live"]
    assert draft["migration_report"]["manual_review_fields"] == []
    assert draft["migration_report"]["manual_review_required"] is False
    assert draft["migration_report"]["official_review"]["manual_review_fields"] == ["backtest.suite"]
    assert not (configs / "demo_v8").exists()


def test_create_only_save_rejects_concurrent_existing_name(tmp_path, monkeypatch) -> None:
    """Create semantics must return 409 instead of replacing a config from another tab."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    target = configs / "demo" / "backtest.json"
    target.parent.mkdir(parents=True)
    target.write_text("{}", encoding="utf-8")

    with pytest.raises(HTTPException) as error:
        backtest_v8.save_config(
            "demo",
            {"config_version": "v8.0.0", "backtest": {}},
            create_only=True,
            session=None,
        )

    assert error.value.status_code == 409
    assert target.read_text(encoding="utf-8") == "{}"


def test_bundle_save_publishes_new_sparse_override_with_config(tmp_path, monkeypatch) -> None:
    """A new PB8 config and its sparse override must become visible as one bundle."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda config, **_kwargs: config)
    monkeypatch.setattr(backtest_v8, "cache_prepared_pb8_config", lambda *_args: None)
    monkeypatch.setattr(backtest_v8, "validate_pb8_override_bundle", lambda *_args: None)
    config = {
        "config_version": "v8.0.0",
        "backtest": {},
        "coin_overrides": {"HYPE": {"override_config_path": "HYPE.json"}},
    }
    sparse = {"bot": {"long": {"risk": {"entry_cooldown_minutes": 3}}}}

    result = backtest_v8.save_config(
        "demo",
        {"config": config, "override_configs": {"HYPE.json": sparse}},
        create_only=True,
        session=None,
    )

    assert result["ok"] is True
    assert json.loads((configs / "demo" / "HYPE.json").read_text(encoding="utf-8")) == sparse
    assert json.loads((configs / "demo" / "backtest.json").read_text(encoding="utf-8"))["coin_overrides"] == config["coin_overrides"]


def test_manual_draft_save_persists_migration_report_with_bundle(tmp_path, monkeypatch) -> None:
    """The migration report should reach disk only when the user explicitly saves the draft."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda config, **_kwargs: config)
    monkeypatch.setattr(backtest_v8, "cache_prepared_pb8_config", lambda *_args: None)
    monkeypatch.setattr(backtest_v8, "validate_pb8_override_bundle", lambda *_args: None)
    report = {
        "status": "ok_with_adjustments",
        "manual_review_required": False,
        "pbgui_post_migration_adjustments": [{"code": "freeze_disabled_side"}],
    }

    backtest_v8.save_config(
        "converted",
        {
            "config": {"config_version": "v8.0.0", "backtest": {}},
            "override_configs": {},
            "migration_report": report,
        },
        create_only=True,
        inherit_existing_overrides=False,
        session=None,
    )

    assert json.loads((configs / "converted" / "migration_report.json").read_text(encoding="utf-8")) == report


def test_confirmed_fresh_replacement_does_not_inherit_target_overrides(tmp_path, monkeypatch) -> None:
    """Replacing from an import/new editor must reject missing files instead of borrowing target contents."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    target = configs / "demo"
    target.mkdir(parents=True)
    (target / "backtest.json").write_text("{}", encoding="utf-8")
    (target / "HYPE.json").write_text('{"old": true}', encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda config, **_kwargs: config)
    config = {"backtest": {}, "coin_overrides": {"HYPE": {"override_config_path": "HYPE.json"}}}

    with pytest.raises(HTTPException) as error:
        backtest_v8.save_config(
            "demo",
            {"config": config, "override_configs": {}},
            inherit_existing_overrides=False,
            session=None,
        )

    assert error.value.status_code == 422
    assert (target / "HYPE.json").read_text(encoding="utf-8") == '{"old": true}'


def test_config_name_cannot_mimic_transaction_artifact(tmp_path, monkeypatch) -> None:
    """Hidden config names must not be deletable by transaction recovery parsing."""
    _patch_roots(tmp_path, monkeypatch)

    with pytest.raises(HTTPException) as error:
        backtest_v8.save_config(f".demo.stage-{'a' * 32}", {"backtest": {}}, session=None)

    assert error.value.status_code == 400


def test_failed_bundle_save_preserves_existing_config_and_override(tmp_path, monkeypatch) -> None:
    """Preparation failure must leave the previously published PB8 bundle unchanged."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    target = configs / "demo"
    target.mkdir(parents=True)
    original_config = {"backtest": {}, "coin_overrides": {"HYPE": {"override_config_path": "HYPE.json"}}}
    original_override = {"bot": {"long": {"risk": {"n_positions": 1}}}}
    (target / "backtest.json").write_text(json.dumps(original_config), encoding="utf-8")
    (target / "HYPE.json").write_text(json.dumps(original_override), encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("invalid")))

    with pytest.raises(RuntimeError, match="invalid"):
        backtest_v8.save_config(
            "demo",
            {"config": original_config, "override_configs": {"HYPE.json": {"bot": {"long": {}}}}},
            session=None,
        )

    assert json.loads((target / "backtest.json").read_text(encoding="utf-8")) == original_config
    assert json.loads((target / "HYPE.json").read_text(encoding="utf-8")) == original_override
    assert not list(configs.glob(".demo.*"))


def test_config_lock_recovers_interrupted_directory_swap(tmp_path, monkeypatch) -> None:
    """The next config operation must restore a backup left by a process crash mid-publish."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    configs.mkdir(parents=True)
    backup = configs / f".demo.backup-{'a' * 32}"
    backup.mkdir()
    (backup / "backtest.json").write_text('{"backtest": {}}', encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)

    with backtest_v8._config_lock():
        assert (configs / "demo" / "backtest.json").is_file()

    assert not backup.exists()


def test_main_page_renders_shared_editor_without_exposing_session_token(monkeypatch) -> None:
    """The V8 route must render the V7 editor template with V8 route metadata and cookie auth."""
    monkeypatch.setattr(backtest_v8, "PBGUI_VERSION", "v-test")
    monkeypatch.setattr(backtest_v8, "PBGUI_SERIAL", "123")
    request = Request(
        {
            "type": "http",
            "method": "GET",
            "scheme": "https",
            "server": ("example.test", 443),
            "path": "/api/backtest-v8/main_page",
            "root_path": "",
            "query_string": b"",
            "headers": [],
        }
    )

    response = backtest_v8.main_page(request, session=object())
    html = response.body.decode("utf-8")

    assert "PBGui — V8 Backtest" in html
    assert "PBv8 BACKTEST" in html
    assert "current:  BACKTEST_NAV_CURRENT" in html
    assert "backtestEditorAdapter.isV8 ? 'v8_backtest' : 'v7_backtest'" in html
    assert 'var BACKTEST_VERSION = "v8"' in html
    assert 'var API_BASE      = "/api/backtest-v8"' in html
    assert "window.location.host + BASE_PREFIX" in html
    assert "example.test" not in html
    assert "var TOKEN" not in html
    assert "function showConfigEditor(" in html
    assert "Canonical V8 Config" not in html


def test_add_to_queue_captures_v8_config_snapshot(tmp_path, monkeypatch) -> None:
    """Queued V8 work must remain independent from later editor saves and PB7 state."""
    configs, _v7_configs, queue, _logs = _patch_roots(tmp_path, monkeypatch)
    config_path = configs / "demo" / "backtest.json"
    config_path.parent.mkdir(parents=True)
    config_path.write_text("{}", encoding="utf-8")
    snapshot = {
        "config_version": "v8.0.0",
        "backtest": {"exchanges": ["bybit"], "base_dir": "backtests/pbgui/demo"},
        "coin_overrides": {"HYPE": {"override_config_path": "HYPE.json"}},
    }
    override = config_path.parent / "HYPE.json"
    override.write_text('{"live": {}}', encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "load_pb8_config", lambda _path: snapshot)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda config, path: Path(path).write_text(json.dumps(config), encoding="utf-8") or config,
    )
    monkeypatch.setattr(backtest_v8, "validate_pb8_override_bundle", lambda _path: None)

    response = backtest_v8.add_to_queue({"name": "demo"}, session=None)

    queue_payload = json.loads((queue / f"{response['filename']}.json").read_text(encoding="utf-8"))
    assert queue_payload["config_snapshot"] == snapshot
    assert queue_payload["exchange"] == ["bybit"]
    assert (queue / "configs" / response["filename"] / "HYPE.json").read_text(encoding="utf-8") == '{"live": {}}'
    assert not (tmp_path / "data" / "bt_v7_queue").exists()


def test_add_named_config_to_queue_normalizes_stale_suite_scenarios(tmp_path, monkeypatch) -> None:
    """Named queue requests must apply the same suite filtering as inline drafts."""
    configs, _v7_configs, queue, _logs = _patch_roots(tmp_path, monkeypatch)
    config_path = configs / "suite" / "backtest.json"
    config_path.parent.mkdir(parents=True)
    config_path.write_text("{}", encoding="utf-8")
    snapshot = {
        "config_version": "v8.0.0",
        "backtest": {
            "exchanges": ["hyperliquid"],
            "suite_enabled": True,
            "scenarios": [
                {"label": "hyperliquid", "exchanges": ["hyperliquid"]},
                {"label": "bybit", "exchanges": ["bybit"]},
            ],
        },
    }
    monkeypatch.setattr(backtest_v8, "load_pb8_config", lambda _path: snapshot)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda config, path: Path(path).write_text(json.dumps(config), encoding="utf-8") or config,
    )

    response = backtest_v8.add_to_queue({"name": "suite"}, session=None)
    queued = json.loads((queue / f"{response['filename']}.json").read_text(encoding="utf-8"))

    assert queued["config_snapshot"]["backtest"]["scenarios"] == [
        {"label": "hyperliquid", "exchanges": ["hyperliquid"]},
    ]
    assert snapshot["backtest"]["scenarios"][1]["exchanges"] == ["bybit"]


def test_add_to_queue_accepts_shared_editor_inline_result_config(tmp_path, monkeypatch) -> None:
    """Shared multi-rebacktest flows can queue an unsaved canonical V8 config snapshot."""
    _configs, _v7_configs, queue, _logs = _patch_roots(tmp_path, monkeypatch)
    config = {
        "config_version": "v8.0.0",
        "backtest": {"exchanges": ["bybit"]},
        "bot": {"long": {"risk": {"n_positions": 3}}},
    }
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda value, **_kwargs: value)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda value, path: Path(path).write_text(json.dumps(value), encoding="utf-8") or value,
    )

    response = backtest_v8.add_to_queue({"name": "result-retest", "config": config}, session=None)
    saved = json.loads((queue / f"{response['filename']}.json").read_text(encoding="utf-8"))

    assert saved["config_snapshot"]["bot"]["long"]["risk"]["n_positions"] == 3
    assert saved["config_snapshot"]["backtest"]["base_dir"] == "backtests/pbgui/result-retest"


def test_add_to_queue_is_idempotent_for_ai_operation_id(tmp_path, monkeypatch) -> None:
    """Approval recovery must not duplicate an already published PB8 backtest job."""
    _configs, _v7_configs, queue, _logs = _patch_roots(tmp_path, monkeypatch)
    config = {"config_version": "v8.0.0", "backtest": {"exchanges": ["bybit"]}}
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda value, **_kwargs: value)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda value, path: Path(path).write_text(json.dumps(value), encoding="utf-8") or value,
    )

    first = backtest_v8.add_to_queue(
        {"name": "ai-retest", "config": config, "operation_id": "a" * 32 + "_0_0"}, session=None
    )
    second = backtest_v8.add_to_queue(
        {"name": "ai-retest", "config": config, "operation_id": "a" * 32 + "_0_0"}, session=None
    )

    assert second == {"ok": True, "filename": first["filename"], "idempotent": True}
    assert len(list(queue.glob("*.json"))) == 1


@pytest.mark.parametrize("suite_source", [None, "config_snapshot", "disk"])
def test_worker_launches_pb8_cli_with_queue_snapshot(tmp_path, monkeypatch, suite_source) -> None:
    """The worker must launch the PB8 CLI from PB8 cwd using its isolated snapshot."""
    _configs, _v7_configs, queue, _logs = _patch_roots(tmp_path, monkeypatch)
    filename = "queue-demo"
    queue.mkdir(parents=True)
    payload = {
        "name": "demo",
        "filename": filename,
        "config_snapshot": {"config_version": "v8.0.0", "backtest": {}},
    }
    config = payload["config_snapshot"]
    if suite_source:
        config["backtest"]["suite_enabled"] = True
        config["live"] = {"approved_coins": {"long": ["BTC"], "short": []}}
        config["bot"] = {"short": {"risk": {"n_positions": 0}}}
    if suite_source == "disk":
        del payload["config_snapshot"]
    (queue / f"{filename}.json").write_text(json.dumps(payload), encoding="utf-8")
    snapshot_path = queue / "configs" / filename / "backtest.json"
    snapshot_path.parent.mkdir(parents=True)
    snapshot_path.write_text(json.dumps(config), encoding="utf-8")
    pb8_dir = tmp_path / "pb8"
    cli = tmp_path / "venv_pb8" / "bin" / "passivbot"
    pb8_dir.mkdir()
    cli.parent.mkdir(parents=True)
    cli.write_text("", encoding="utf-8")
    captured = {}

    class FakeProcess:
        pid = 4248

    def fake_popen(command, **kwargs):
        captured["command"] = command
        captured["cwd"] = kwargs["cwd"]
        ownership = Path(command[4])
        ownership.parent.mkdir(parents=True, exist_ok=True)
        ownership.write_text(json.dumps({"pid": 4248, "create_time": 123.0}), encoding="utf-8")
        ready = Path(command[5])
        ready.parent.mkdir(parents=True, exist_ok=True)
        ready.write_text("4248\n", encoding="utf-8")
        return FakeProcess()

    monkeypatch.setattr(backtest_v8, "load_pb8_config", lambda path: json.loads(Path(path).read_text(encoding="utf-8")))
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda config, **_kwargs: config)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda config, path: Path(path).write_text(json.dumps(config), encoding="utf-8") or config,
    )
    monkeypatch.setattr(
        backtest_v8,
        "pb8_runtime_status",
        lambda: {
            "ready": True,
            "pb8dir": str(pb8_dir),
            "pb8venv": "/venv_pb8/bin/python",
            "cli_file": str(cli),
            "version": "8.0.0",
        },
    )
    monkeypatch.setattr(backtest_v8, "_runtime_commit", lambda _path: "abc123")
    monkeypatch.setattr(backtest_v8, "load_ini_section", lambda _section: {"use_pbgui_market_data": "True"})
    monkeypatch.setattr(backtest_v8, "_get_pbgui_market_data_path", lambda: str(tmp_path / "market-data"))
    monkeypatch.setattr(backtest_v8, "rotate_managed_log_before_open", lambda *_args: None)
    monkeypatch.setattr(backtest_v8, "_systemd_user_manager_available", lambda: False)
    monkeypatch.setattr(backtest_v8.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(backtest_v8.psutil, "Process", lambda _pid: type("Proc", (), {"create_time": lambda self: 123.0})())
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)

    backtest_v8.BacktestV8Worker().launch(filename)

    assert captured["command"][0] == "/venv_pb8/bin/python"
    assert captured["command"][2] == "backtest"
    assert captured["command"][6] == str(cli)
    assert captured["command"][-1] == str(snapshot_path.resolve())
    assert captured["cwd"] == str(pb8_dir)
    process_record = json.loads((queue / f"{filename}.pid").read_text(encoding="utf-8"))
    assert process_record == {"pid": 4248, "create_time": 123.0}
    saved_queue = json.loads((queue / f"{filename}.json").read_text(encoding="utf-8"))
    assert saved_queue["pb8_version"] == "8.0.0"
    assert saved_queue["pb8_commit"] == "abc123"
    assert json.loads(snapshot_path.read_text(encoding="utf-8"))["backtest"]["ohlcv_source_dir"] == str(tmp_path / "market-data")
    if suite_source != "disk":
        assert saved_queue["config_snapshot"]["backtest"].get("ohlcv_source_dir") is None
    if suite_source:
        launched = json.loads(snapshot_path.read_text(encoding="utf-8"))
        assert launched["live"]["approved_coins"] == {"long": ["BTC"], "short": ["BTC"]}
        assert launched["bot"]["short"]["risk"]["n_positions"] == 0


def test_linux_backtest_uses_separate_transient_systemd_unit(tmp_path, monkeypatch) -> None:
    """A PB8 backtest must leave the API service cgroup so API restarts cannot stop it."""
    _configs, _v7_configs, _queue, logs = _patch_roots(tmp_path, monkeypatch)
    calls = []

    def fake_run(command, **kwargs):
        calls.append((command, kwargs))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(backtest_v8, "_systemd_user_manager_available", lambda: True)
    monkeypatch.setattr(backtest_v8, "which", lambda _name: "/usr/bin/systemd-run")
    monkeypatch.setattr(backtest_v8.subprocess, "run", fake_run)
    log_path = logs / "persistent-job.log"
    log_path.parent.mkdir(parents=True)
    command = ["/venv/bin/python", "/pbgui/backend/pb8/pb8_backtest_runner.py", "backtest"]

    process = backtest_v8._launch_backtest_runner("persistent-job", command, Path("/pb8"), log_path)

    assert process is None
    launched, kwargs = calls[0]
    assert launched[:4] == ["/usr/bin/systemd-run", "--user", "--quiet", "--collect"]
    assert any(part.startswith("--unit=pbgui-pb8-backtest-persistent-job-") for part in launched)
    assert "--property=Type=exec" in launched
    assert f"--property=StandardOutput=append:{log_path}" in launched
    assert launched[-3:] == command
    assert kwargs["timeout"] == 15


def test_worker_leaves_backtest_queued_while_pb8_update_lock_is_held(tmp_path, monkeypatch) -> None:
    """A PB8 update blocks only new launches and does not corrupt the queued item."""
    _configs, _v7_configs, queue, _logs = _patch_roots(tmp_path, monkeypatch)
    filename = "wait-for-update"
    queue.mkdir(parents=True)
    payload = {"name": "demo", "filename": filename, "config_snapshot": {"backtest": {}}}
    (queue / f"{filename}.json").write_text(json.dumps(payload), encoding="utf-8")
    snapshot = queue / "configs" / filename / "backtest.json"
    snapshot.parent.mkdir(parents=True)
    snapshot.write_text(json.dumps(payload["config_snapshot"]), encoding="utf-8")
    lease = acquire_master_update_lock(tmp_path)
    try:
        with pytest.raises(HTTPException) as error:
            backtest_v8.BacktestV8Worker().launch(filename)
    finally:
        lease.release()

    assert error.value.status_code == 409
    assert json.loads((queue / f"{filename}.json").read_text(encoding="utf-8")) == payload


def test_startup_removes_only_orphan_uuid_queue_snapshots(tmp_path, monkeypatch) -> None:
    """Crash leftovers without queue records are removed while valid and non-UUID directories remain."""
    _configs, _v7_configs, queue, _logs = _patch_roots(tmp_path, monkeypatch)
    orphan = str(uuid.uuid4())
    valid = str(uuid.uuid4())
    for name in (orphan, valid, "manual"):
        (queue / "configs" / name).mkdir(parents=True)
    (queue / f"{valid}.json").write_text(json.dumps({"filename": valid}), encoding="utf-8")

    backtest_v8._cleanup_orphan_queue_snapshots()

    assert not (queue / "configs" / orphan).exists()
    assert (queue / "configs" / valid).is_dir()
    assert (queue / "configs" / "manual").is_dir()


def test_config_list_reports_active_pb8_strategy(tmp_path, monkeypatch) -> None:
    """Saved PB8 backtest summaries should expose canonical live.strategy_kind."""
    configs, _v7_configs, _queue, _logs = _patch_roots(tmp_path, monkeypatch)
    config_dir = configs / "demo"
    config_dir.mkdir(parents=True)
    (config_dir / "backtest.json").write_text(
        json.dumps({
            "backtest": {"exchanges": ["bybit"]},
            "live": {"strategy_kind": "ema_anchor", "approved_coins": {}},
            "bot": {},
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: tmp_path / "results")

    rows = backtest_v8.list_configs(session=None)["configs"]

    assert len(rows) == 1
    assert rows[0]["strategy"] == "ema_anchor"


@pytest.mark.parametrize('layout', ['demo/bybit/run-1', 'demo/2026-10-10_12-00-00_ETH_bybit_2020-2025_abcd1234', 'demo/2026-10-10_12-00-00_ETH_suite_2020-2025_abcd1234/train_01'])
def test_results_are_read_only_from_pb8_root(tmp_path, monkeypatch, layout) -> None:
    """The V8 result parser must not discover analysis files under PB7 roots."""
    pb8_root = tmp_path / "pb8" / "backtests" / "pbgui"
    pb8_analysis = pb8_root / layout / "analysis.json"
    pb8_analysis.parent.mkdir(parents=True)
    pb8_analysis.write_text(
        json.dumps(
            {
                "adg_w_usd": 0.02,
                "adg_strategy_eq_w": 0.03,
                "adg": 0.01,
                "gain_usd": 1.25,
                "drawdown_worst_usd": 0.12,
                "drawdown_worst_w_usd": 0.18,
                "sharpe_ratio_usd": 1.8,
                "sharpe_ratio_w_usd": 2.4,
                "sharpe_ratio_strategy_eq_w": 2.8,
                "final_equity_usd": 6300,
                "equity_balance_diff_neg_max": 0.04,
            }
        ),
        encoding="utf-8",
    )
    (pb8_analysis.parent / "config.json").write_text(
        json.dumps(
            {
                "backtest": {"starting_balance": 5000, "btc_collateral_cap": 0.25, "start_date": "2026-01-01", "end_date": "2026-07-01"},
                "bot": {"long": {"risk": {"total_wallet_exposure_limit": 2.0, "n_positions": 6}}},
                "live": {
                    "strategy_kind": "ema_anchor",
                    "approved_coins": {"long": ["BTC"], "short": ["ETH"]},
                },
                "pbgui": {
                    "backtest_result_group": {
                        "schema_version": 1,
                        "kind": "optimize_validate",
                        "id": "validation-123:0",
                        "label": "candidate-a",
                        "item": "holdout_01",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    pb7_analysis = tmp_path / "pb7" / "backtests" / "pbgui" / "legacy" / "analysis.json"
    pb7_analysis.parent.mkdir(parents=True)
    pb7_analysis.write_text(json.dumps({"adg": 99}), encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: pb8_root)

    results = backtest_v8._list_results()

    assert len(results) == 1
    assert results[0]["config_name"] == "demo"
    assert results[0]["metrics"]["adg_w_usd"] == 0.02
    assert results[0]["adg"] == 0.01
    assert results[0]["adg_usd"] == 0.01
    assert results[0]["adg_w_usd"] == 0.03
    assert results[0]["gain"] == 1.25
    assert results[0]["drawdown_worst"] == 0.12
    assert results[0]["drawdown_worst_w_usd"] == 0.18
    assert results[0]["sharpe_ratio"] == 1.8
    assert results[0]["sharpe_ratio_w_usd"] == 2.8
    assert results[0]["starting_balance"] == 5000
    assert results[0]["final_balance"] == 6250
    assert results[0]["final_equity"] == 6300
    assert results[0]["equity_balance_diff_neg_max"] == 0.04
    assert results[0]["balance_equity_diff"] == 0.04
    assert results[0]["btc_collateral_cap"] == 0.25
    assert results[0]["start_date"] == "2026-01-01"
    assert results[0]["end_date"] == "2026-07-01"
    assert results[0]["coins_text"] == "BTC, ETH"
    assert results[0]["strategy"] == "ema_anchor"
    assert results[0]["twe_long"] == 2.0
    assert results[0]["pos_long"] == 6
    assert results[0]["result_group"] == {
        "kind": "optimize_validate",
        "id": "validation-123:0",
        "label": "candidate-a",
        "item": "holdout_01",
    }


def test_results_derive_optimize_candidate_groups_without_pbgui_metadata(tmp_path, monkeypatch) -> None:
    """Historical Suite, Holdout, and Full results group by candidate and strategy identity."""
    root = tmp_path / "pb8" / "backtests" / "pbgui"
    candidate = "d38a64d850004376ebe771dc927be6c0c849cebbfd93a743ba8afc2a0a036482"
    common = {
        "backtest": {"starting_balance": 1000, "exchanges": ["hyperliquid"]},
        "bot": {"long": {"risk": {"total_wallet_exposure_limit": 6.55}}},
        "live": {"strategy_kind": "trailing_martingale", "approved_coins": {}},
    }

    def write_result(
        relative: Path,
        *,
        start: str,
        end: str,
        twe: float = 6.55,
        exchanges: list[str] | None = None,
        result_metrics: str = "metrics",
    ) -> Path:
        """Write one minimal PB8 result with period-specific orchestration fields."""
        result_dir = root / relative
        result_dir.mkdir(parents=True)
        config = copy.deepcopy(common)
        config["backtest"].update(
            {
                "base_dir": f"backtests/pbgui/{relative.parts[0]}",
                "start_date": start,
                "end_date": end,
                "exchanges": exchanges or ["hyperliquid"],
            }
        )
        config["bot"]["long"]["risk"]["total_wallet_exposure_limit"] = twe
        config[result_metrics] = {"gain_usd": 1.2}
        (result_dir / "analysis.json").write_text(json.dumps({"gain_usd": 1.2}), encoding="utf-8")
        (result_dir / "config.json").write_text(json.dumps(config), encoding="utf-8")
        return result_dir / "analysis.json"

    suite = write_result(
        Path(candidate) / "suite_runs" / "2026-08-31T21_19_57" / "train_05_20260303_90d" / "hyperliquid" / "run-suite",
        start="2026-03-03",
        end="2026-05-31",
        result_metrics="suite_metrics",
    )
    holdout = write_result(
        Path(f"{candidate}_holdout_01") / "hyperliquid" / "run-holdout",
        start="2026-06-01",
        end="2026-08-31",
    )
    full = write_result(
        Path(candidate) / "hyperliquid" / "run-full",
        start="2020-03-03",
        end="2026-09-01",
        exchanges=["binance", "hyperliquid"],
    )
    changed = write_result(
        Path(candidate) / "hyperliquid" / "run-changed",
        start="2020-03-03",
        end="2026-09-01",
        twe=5.0,
    )
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: root)

    by_path = {item["path"]: item for item in backtest_v8._list_results([suite, holdout, full, changed])}

    grouped = [by_path[str(path.parent)]["result_group"] for path in (suite, holdout, full)]
    assert len({group["id"] for group in grouped}) == 1
    assert [group["item"] for group in grouped] == ["train_05_20260303_90d", "holdout_01", "full_timerange"]
    assert by_path[str(changed.parent)]["result_group"]["id"] != grouped[0]["id"]


def test_results_support_newest_first_pagination_and_config_filter(tmp_path, monkeypatch) -> None:
    """PB8 result pages should avoid parsing unrelated configs before the first response."""
    root = tmp_path / "pb8" / "backtests" / "pbgui"
    for index, name in enumerate(("older", "newer"), start=1):
        result_dir = root / name / "bybit" / "run-1"
        result_dir.mkdir(parents=True)
        analysis_path = result_dir / "analysis.json"
        analysis_path.write_text(json.dumps({"gain_usd": index}), encoding="utf-8")
        (result_dir / "config.json").write_text(
            json.dumps({"backtest": {"starting_balance": 1000}, "bot": {}, "live": {"approved_coins": {}}}),
            encoding="utf-8",
        )
        os.utime(analysis_path, (index, index))
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: root)
    monkeypatch.setattr(backtest_result_index, "PBGDIR", str(tmp_path))

    first_page = backtest_v8.get_results(offset=0, limit=1, session=None)
    filtered = backtest_v8.get_results(name="older", offset=0, limit=20, session=None)

    assert [item["config_name"] for item in first_page["results"]] == ["newer"]
    assert first_page["pagination"] == {
        "total": 2,
        "offset": 0,
        "limit": 1,
        "returned": 1,
        "has_more": True,
        "next_offset": 1,
    }
    assert [item["config_name"] for item in filtered["results"]] == ["older"]
    assert filtered["pagination"]["has_more"] is False


def test_results_reuse_persistent_summary_index(tmp_path, monkeypatch) -> None:
    """A warm PB8 result request must not parse unchanged analysis and config files again."""
    root = tmp_path / "pb8" / "backtests" / "pbgui"
    result_dir = root / "demo" / "bybit" / "run-1"
    result_dir.mkdir(parents=True)
    (result_dir / "analysis.json").write_text(json.dumps({"gain_usd": 1.2}), encoding="utf-8")
    (result_dir / "config.json").write_text(
        json.dumps({"backtest": {"starting_balance": 1000}, "bot": {}, "live": {}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: root)
    monkeypatch.setattr(backtest_result_index, "PBGDIR", str(tmp_path))

    first = backtest_v8.get_results(offset=0, limit=0, session=None)
    monkeypatch.setattr(
        backtest_v8,
        "_list_results",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("warm cache rebuilt")),
    )
    second = backtest_v8.get_results(offset=0, limit=0, session=None)

    assert second == first


def test_isolated_warm_page_retains_managed_result_identity(tmp_path, monkeypatch) -> None:
    """The reader shortcut returns the same managed identity as a cold index read."""
    from backend.ai.ai_capabilities import AICapabilityService

    root = tmp_path / 'pb8' / 'backtests' / 'pbgui'
    result_dir = root / 'demo' / 'bybit' / 'run-1'
    result_dir.mkdir(parents=True)
    analysis = result_dir / 'analysis.json'
    analysis.write_text(json.dumps({'gain_usd': 1.2}))
    (result_dir / 'config.json').write_text(json.dumps({
        'backtest': {'starting_balance': 1000}, 'bot': {}, 'live': {}}))
    monkeypatch.setattr(backtest_v8, '_results_root', lambda: root)
    monkeypatch.setattr(backtest_v8, '_result_analysis_paths', lambda *_: [analysis])
    monkeypatch.setattr(backtest_v8, '_result_discovery_worker', None)
    monkeypatch.setattr(backtest_result_index, 'PBGDIR', str(tmp_path))
    cold = backtest_v8.get_results(offset=0, limit=100, session=None)
    cached = backtest_result_index._cached_payloads('v8', {
        str(result_dir): backtest_result_index.result_signature(analysis, version='v8')})
    assert 'resource' not in cached[str(result_dir)]
    monkeypatch.setattr(backtest_v8, '_result_discovery_worker', SimpleNamespace(
        cached_page=lambda *_: copy.deepcopy(cached)))
    monkeypatch.setattr(backtest_v8, '_list_results',
        lambda *_: pytest.fail('A complete warm page must not rebuild its summaries'))
    monkeypatch.setattr(backtest_v8, 'load_indexed_results',
        lambda *_args, **_kwargs: pytest.fail('The isolated warm-page shortcut must be exercised'))
    warm = backtest_v8.get_results(offset=0, limit=100, session=None)
    expected = AICapabilityService._virtual_uri('backtest', 'v8', str(result_dir))
    assert cold['results'][0]['resource'] == expected
    assert warm['results'] == cold['results']
    assert str(tmp_path) not in warm['results'][0]['resource']


def test_result_list_uses_analysis_terminal_values_without_opening_large_csv(tmp_path, monkeypatch) -> None:
    """Modern compact summaries must not stream balance history during list loading."""
    root = tmp_path / "pb8" / "backtests" / "pbgui"
    result_dir = root / "demo" / "bybit" / "run-1"
    result_dir.mkdir(parents=True)
    (result_dir / "analysis.json").write_text(
        json.dumps(
            {
                "starting_balance_usd": 1000,
                "final_balance_usd": 1250,
                "final_equity_usd": 1240,
                "gain_usd": 1.25,
            }
        ),
        encoding="utf-8",
    )
    (result_dir / "config.json").write_text(
        json.dumps({"backtest": {"starting_balance": 1000}, "live": {"approved_coins": {}}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: root)
    monkeypatch.setattr(
        backtest_v8,
        "_result_terminal_balances",
        lambda _path: (_ for _ in ()).throw(AssertionError("large balance CSV opened")),
    )

    result = backtest_v8._list_results()[0]

    assert result["final_balance"] == 1250
    assert result["final_equity"] == 1240


def test_combined_results_report_configured_exchanges(tmp_path, monkeypatch) -> None:
    """Combined PB8 result directories must retain the real exchanges needed by chart controls."""
    root = tmp_path / "pb8" / "backtests" / "pbgui"
    result_dir = root / "demo" / "combined" / "run-1"
    result_dir.mkdir(parents=True)
    (result_dir / "analysis.json").write_text(json.dumps({"gain_usd": 1.2}), encoding="utf-8")
    (result_dir / "config.json").write_text(
        json.dumps(
            {
                "backtest": {"exchanges": ["binance", "bybit"], "starting_balance": 1000},
                "live": {"approved_coins": {"long": ["HYPE"], "short": []}},
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: root)

    results = backtest_v8._list_results()

    assert results[0]["exchange_dir"] == "combined"
    assert results[0]["exchanges"] == ["binance", "bybit"]
    assert results[0]["coins"] == ["HYPE"]


def test_terminal_balance_reader_uses_last_values_from_gzip_csv(tmp_path, monkeypatch) -> None:
    """Lazy PB8 detail reads retain authoritative compressed CSV support."""
    root = tmp_path / "pb8-results"
    result_dir = root / "demo" / "bybit" / "run-1"
    result_dir.mkdir(parents=True)
    (result_dir / "analysis.json").write_text(json.dumps({"gain_usd": 9.0}), encoding="utf-8")
    (result_dir / "config.json").write_text(json.dumps({"backtest": {"starting_balance": 1000}}), encoding="utf-8")
    with gzip.open(result_dir / "balance_and_equity.csv.gz", "wt", encoding="utf-8", newline="") as handle:
        handle.write("minute,usd_total_balance,usd_total_equity\n0,1000,990\n1,1234.5,1201.25\n")
    result = backtest_v8._result_terminal_balances(result_dir)

    assert result["usd_total_balance"] == 1234.5
    assert result["usd_total_equity"] == 1201.25


def test_results_fall_back_to_gzip_when_plain_terminal_csv_is_invalid(tmp_path, monkeypatch) -> None:
    """A corrupt preferred CSV must not hide a valid compressed PB8 terminal artifact."""
    root = tmp_path / "pb8-results"
    result_dir = root / "demo" / "bybit" / "run-1"
    result_dir.mkdir(parents=True)
    (result_dir / "analysis.json").write_text("{}", encoding="utf-8")
    (result_dir / "balance_and_equity.csv").write_bytes(b"\xff\xfeinvalid")
    with gzip.open(result_dir / "balance_and_equity.csv.gz", "wt", encoding="utf-8", newline="") as handle:
        handle.write("usd_total_balance,usd_total_equity\n1500,1400\n")
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)

    result = backtest_v8._result_terminal_balances(result_dir)

    assert result["usd_total_balance"] == 1500
    assert result["usd_total_equity"] == 1400


def test_results_ignore_incomplete_plain_terminal_row_before_gzip_fallback(tmp_path, monkeypatch) -> None:
    """A truncated final plain row must not make an older pair override a complete gzip artifact."""
    root = tmp_path / "pb8-results"
    result_dir = root / "demo" / "bybit" / "run-1"
    result_dir.mkdir(parents=True)
    (result_dir / "analysis.json").write_text("{}", encoding="utf-8")
    (result_dir / "balance_and_equity.csv").write_text(
        "usd_total_balance,usd_total_equity\n1000,990\n1100,\n",
        encoding="utf-8",
    )
    with gzip.open(result_dir / "balance_and_equity.csv.gz", "wt", encoding="utf-8", newline="") as handle:
        handle.write("usd_total_balance,usd_total_equity\n1500,1400\n")
    result = backtest_v8._result_terminal_balances(result_dir)

    assert result["usd_total_balance"] == 1500
    assert result["usd_total_equity"] == 1400


def test_result_delete_rejects_root_and_intermediate_directories(tmp_path, monkeypatch) -> None:
    """Result deletion must only accept a leaf directory containing analysis.json."""
    root = tmp_path / "pb8" / "backtests" / "pbgui"
    leaf = root / "demo" / "bybit" / "run-1"
    leaf.mkdir(parents=True)
    (leaf / "analysis.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: root)

    for unsafe in (root, root / "demo", root / "demo" / "bybit"):
        with pytest.raises(HTTPException) as error:
            backtest_v8.delete_result(str(unsafe), session=None)
        assert error.value.status_code == 400

    assert leaf.is_dir()
    assert (leaf / "analysis.json").is_file()


@pytest.mark.parametrize('layout', ['demo/bybit', 'demo/2026-10-10_ETH_suite_abcd1234'])
def test_result_delete_removes_selected_result_directory(tmp_path, monkeypatch, layout) -> None:
    """Deleting a validated PB8 result must remove only that result directory."""
    root = tmp_path / "pb8" / "backtests" / "pbgui"
    leaf = root / layout / "run-1"
    sibling = root / layout / "run-2"
    leaf.mkdir(parents=True)
    sibling.mkdir(parents=True)
    (leaf / "analysis.json").write_text("{}", encoding="utf-8")
    (sibling / "analysis.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: root)

    response = backtest_v8.delete_result(str(leaf), session=None)

    assert response == {"ok": True}
    assert not leaf.exists()
    assert sibling.is_dir()


def test_result_files_include_nested_plots_without_allowing_traversal(tmp_path, monkeypatch) -> None:
    """The shared PB7 result panel can discover safe nested PB8 plot images."""
    root = tmp_path / "pb8" / "backtests" / "pbgui"
    leaf = root / "demo" / "bybit" / "run-1"
    plot = leaf / "fills_plots" / "BTC.png"
    plot.parent.mkdir(parents=True)
    (leaf / "analysis.json").write_text("{}", encoding="utf-8")
    plot.write_bytes(b"png")
    monkeypatch.setattr(backtest_v8, "_results_root", lambda: root)

    files = backtest_v8.get_result_files(str(leaf), session=None)
    response = backtest_v8.get_result_image(str(leaf), "fills_plots/BTC.png", session=None)

    assert "fills_plots/BTC.png" in files["files"]
    assert Path(response.path) == plot
    with pytest.raises(HTTPException) as error:
        backtest_v8.get_result_image(str(leaf), "../outside.png", session=None)
    assert error.value.status_code == 400


def test_override_param_metadata_preserves_v8_leaf_types(monkeypatch) -> None:
    """Shared override controls receive enough type data for booleans and strings."""
    monkeypatch.setattr(backtest_v8, "get_pb8_coin_override_metadata", lambda mode, strategy: {
        "contract_version": 1,
        "hsl_signal_mode": mode,
        "strategy_kind": strategy,
        "params": {
            "bot": {"long": {"hsl.enabled": {"type": "boolean", "default": False}, "hsl.restart_after_red_policy": {"type": "string", "default": "threshold"}}, "short": {}},
            "live": {"leverage": {"type": "number", "default": 10}},
        },
    })

    params = backtest_v8.get_override_params("coin", "trailing_martingale", session=None)["params"]

    assert params["bot"]["long"]["hsl.enabled"] == {"type": "boolean", "default": False}
    assert params["bot"]["long"]["hsl.restart_after_red_policy"] == {"type": "string", "default": "threshold"}
    assert params["live"]["leverage"] == {"type": "number", "default": 10}


def test_result_metrics_come_from_installed_pb8_runtime(monkeypatch) -> None:
    """The editor should receive the current runtime's accepted metric names."""
    monkeypatch.setattr(
        backtest_v8,
        "get_pb8_result_metrics",
        lambda: ["adg", "hard_stop_triggers_per_year"],
    )

    assert backtest_v8.get_result_metrics(session=None) == {
        "metrics": ["adg", "hard_stop_triggers_per_year"]
    }


def test_second_start_cannot_launch_same_queue_item_twice(tmp_path, monkeypatch) -> None:
    """A persisted process record must make a concurrent or repeated start return 409."""
    _configs, _v7_configs, queue, _logs = _patch_roots(tmp_path, monkeypatch)
    filename = "queue-once"
    queue.mkdir(parents=True)
    payload = {"name": "demo", "filename": filename, "config_snapshot": {"backtest": {}}}
    (queue / f"{filename}.json").write_text(json.dumps(payload), encoding="utf-8")
    snapshot = queue / "configs" / filename / "backtest.json"
    snapshot.parent.mkdir(parents=True)
    snapshot.write_text(json.dumps(payload["config_snapshot"]), encoding="utf-8")
    pb8_dir = tmp_path / "pb8"
    pb8_dir.mkdir()
    cli = tmp_path / "venv_pb8" / "bin" / "passivbot"
    cli.parent.mkdir(parents=True)
    cli.write_text("", encoding="utf-8")
    launches = []

    class FakeProcessHandle:
        pid = 4250

    class FakePsutilProcess:
        def __init__(self, _pid):
            pass

        def create_time(self):
            return 123.0

        def cmdline(self):
            return launches[0]

    def fake_popen(command, **_kwargs):
        launches.append(command)
        ownership = Path(command[4])
        ownership.parent.mkdir(parents=True, exist_ok=True)
        ownership.write_text(json.dumps({"pid": 4250, "create_time": 123.0}), encoding="utf-8")
        ready = Path(command[5])
        ready.parent.mkdir(parents=True, exist_ok=True)
        ready.write_text("4250\n", encoding="utf-8")
        return FakeProcessHandle()

    monkeypatch.setattr(backtest_v8, "load_pb8_config", lambda _path: payload["config_snapshot"])
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda config, **_kwargs: config)
    monkeypatch.setattr(
        backtest_v8,
        "save_prepared_pb8_config",
        lambda config, path: Path(path).write_text(json.dumps(config), encoding="utf-8") or config,
    )
    monkeypatch.setattr(
        backtest_v8,
        "pb8_runtime_status",
        lambda: {
            "ready": True,
            "pb8dir": str(pb8_dir),
            "pb8venv": "/venv_pb8/bin/python",
            "cli_file": str(cli),
            "version": "8.0.0",
        },
    )
    monkeypatch.setattr(backtest_v8, "_runtime_commit", lambda _path: "abc123")
    monkeypatch.setattr(backtest_v8, "rotate_managed_log_before_open", lambda *_args: None)
    monkeypatch.setattr(backtest_v8, "_systemd_user_manager_available", lambda: False)
    monkeypatch.setattr(backtest_v8.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(backtest_v8.psutil, "Process", FakePsutilProcess)
    monkeypatch.setattr(backtest_v8, "_log", lambda *_args, **_kwargs: None)

    worker = backtest_v8.BacktestV8Worker()
    worker.launch(filename)
    with pytest.raises(HTTPException) as error:
        worker.launch(filename)

    assert error.value.status_code == 409
    assert len(launches) == 1


def test_backtest_settings_share_the_pb7_configuration(monkeypatch) -> None:
    """PB8 must read and write the one existing PB7 Backtest queue settings section."""
    saved = {}
    monkeypatch.setattr(backtest_v8.multiprocessing, "cpu_count", lambda: 16)
    monkeypatch.setattr(
        backtest_v8,
        "load_ini_section",
        lambda section: {
            "autostart": "True",
            "cpu": "8",
            "use_pbgui_market_data": "True",
            "hlcvs_cleanup_enabled": "True",
            "hlcvs_cleanup_days": "9",
            "hlcvs_cleanup_interval_h": "12",
        }
        if section == "backtest_v7"
        else pytest.fail(f"Unexpected settings section: {section}"),
    )
    monkeypatch.setattr(backtest_v8, "save_ini_section", lambda section, values: saved.update(section=section, values=values))
    monkeypatch.setattr(backtest_v8, "get_pb8_exchange_metadata", lambda: {"backtest": ["binance", "weex"]})

    settings = backtest_v8.get_settings(None)
    assert settings == {
        "autostart": True,
        "cpu": 8,
        "cpu_max": 16,
        "use_pbgui_market_data": True,
        "hsl_signal_modes": ["coin", "pside", "unified"],
        "exchange_options": ["binance", "weex"],
        "hlcvs_cleanup_enabled": True,
        "hlcvs_cleanup_days": 9,
        "hlcvs_cleanup_interval_h": 12,
    }

    backtest_v8.update_settings(
        {
            "autostart": False,
            "cpu": 6,
            "use_pbgui_market_data": False,
            "hlcvs_cleanup_enabled": False,
            "hlcvs_cleanup_days": 7,
            "hlcvs_cleanup_interval_h": 24,
        },
        None,
    )
    assert saved["section"] == "backtest_v7"
    assert backtest_v8._QUEUE_SETTINGS_SECTION == "backtest_v7"
    source = Path(backtest_v8.__file__).read_text(encoding="utf-8")
    assert 'load_ini_section("backtest_v8")' not in source
    assert 'save_ini_section("backtest_v8"' not in source


def test_pb8_cache_cleanup_preserves_active_foreign_and_unknown_materialized_locks(tmp_path, monkeypatch) -> None:
    """PB8 cleanup removes stale data but never deletes materialized runs with unsafe locks."""
    pb8_dir = tmp_path / "pb8"
    hlcvs_root = pb8_dir / "caches" / "hlcvs_data"
    materialized_root = pb8_dir / "caches" / "ohlcvs" / "materialized"
    hlcvs_root.mkdir(parents=True)
    materialized_root.mkdir(parents=True)
    old_time = time.time() - 3 * 86400

    def old_directory(root: Path, name: str, lock_payload=None) -> Path:
        directory = root / name
        directory.mkdir()
        (directory / "payload.dat").write_bytes(b"data")
        if lock_payload is not None:
            lock_text = lock_payload if isinstance(lock_payload, str) else json.dumps(lock_payload)
            (directory / ".materialized.lock.json").write_text(lock_text, encoding="utf-8")
        os.utime(directory, (old_time, old_time))
        return directory

    old_directory(hlcvs_root, "old-dataset")
    unlocked = old_directory(materialized_root, "unlocked")
    stale = old_directory(
        materialized_root,
        "stale",
        {"pid": 333, "hostname": backtest_v8.socket.gethostname()},
    )
    active = old_directory(
        materialized_root,
        "active",
        {"pid": 111, "hostname": backtest_v8.socket.gethostname()},
    )
    foreign = old_directory(materialized_root, "foreign", {"pid": 222, "hostname": "another-host"})
    malformed = old_directory(materialized_root, "malformed", "{not-json")

    monkeypatch.setattr(backtest_v8, "pb8_runtime_status", lambda: {"pb8dir": str(pb8_dir)})
    monkeypatch.setattr(backtest_v8, "pb8dir", lambda: str(pb8_dir))
    monkeypatch.setattr(backtest_v8.psutil, "pid_exists", lambda pid: pid == 111)

    result = backtest_v8._cleanup_pb8_caches(1)

    assert result == {"removed": 3, "freed_mb": 0, "errors": 0, "skipped_locked": 3}
    assert not unlocked.exists()
    assert not stale.exists()
    assert active.exists()
    assert foreign.exists()
    assert malformed.exists()


def test_pb8_cache_cleanup_respects_active_materialized_operation_lock(tmp_path, monkeypatch) -> None:
    """PBGui must not race PB8 while its root-level materialized operation lock is active."""
    pb8_dir = tmp_path / "pb8"
    materialized_root = pb8_dir / "caches" / "ohlcvs" / "materialized"
    run_dir = materialized_root / "old-run"
    operation_lock = materialized_root / ".materialized.op.lock"
    run_dir.mkdir(parents=True)
    operation_lock.mkdir()
    (operation_lock / "lock.json").write_text(
        json.dumps({"pid": 111, "hostname": backtest_v8.socket.gethostname()}),
        encoding="utf-8",
    )
    old_time = time.time() - 3 * 86400
    os.utime(run_dir, (old_time, old_time))
    monkeypatch.setattr(backtest_v8, "pb8_runtime_status", lambda: {"pb8dir": str(pb8_dir)})
    monkeypatch.setattr(backtest_v8, "pb8dir", lambda: str(pb8_dir))
    monkeypatch.setattr(backtest_v8.psutil, "pid_exists", lambda pid: pid == 111)

    result = backtest_v8._cleanup_pb8_caches(1)

    assert result["removed"] == 0
    assert result["skipped_locked"] == 1
    assert run_dir.exists()
    assert operation_lock.exists()


@pytest.fixture
def cached_queue(tmp_path, monkeypatch):
    """Use only temporary queue sources and an isolated bounded summary cache."""
    root = tmp_path / 'queue'
    root.mkdir()
    (root / 'state').mkdir()
    path = root / 'job.json'
    path.write_text(json.dumps({'filename': 'job', 'name': 'first', 'exchange': ['bybit'], 'started_at': 1}))
    (root / 'state' / 'job.json').write_text('{"returncode": 0}')
    monkeypatch.setattr(backtest_v8, '_queue_dir', lambda: root)
    monkeypatch.setattr(backtest_v8, '_queue_item_cache', backtest_v8.OrderedDict())
    monkeypatch.setattr(backtest_v8, '_queue_item_cache_size', 0)
    return path


def test_settled_queue_cache_reuses_unchanged_files_and_returns_independent_rows(cached_queue, monkeypatch):
    """Avoid repeated completed-job JSON reads without hiding edits or sharing mutable lists."""
    reads = []
    original = backtest_v8._read_json

    def read(path):
        """Count actual source reads rather than timing filesystem-dependent work."""
        reads.append(path)
        return original(path)

    monkeypatch.setattr(backtest_v8, '_read_json', read)
    first = backtest_v8._queue_item(cached_queue)
    count = len(reads)
    first['exchange'].append('caller-only')
    assert backtest_v8._queue_item(cached_queue)['exchange'] == ['bybit']
    assert len(reads) == count
    data = json.loads(cached_queue.read_text())
    cached_queue.write_text(json.dumps({**data, 'name': 'other'}))
    assert backtest_v8._queue_item(cached_queue)['name'] == 'other'
    (cached_queue.parent / 'state' / 'job.json').write_text('{"returncode": 1}')
    assert backtest_v8._queue_item(cached_queue)['status'] == 'error'


def test_settled_queue_cache_rechecks_live_pids_and_new_process_records(cached_queue, monkeypatch):
    """A changed PID record or a live cached PID always forces current ownership/status probes."""
    assert backtest_v8._queue_item(cached_queue)['status'] == 'complete'
    cached_queue.with_suffix('.pid').write_text('{"pid": 123, "create_time": 1}')
    live = [False]
    monkeypatch.setattr(backtest_v8.psutil, 'pid_exists', lambda _pid: live[0])
    monkeypatch.setattr(backtest_v8, '_process_matches', lambda *_: live[0])
    assert backtest_v8._queue_item(cached_queue)['pid'] == 123
    live[0] = True
    assert backtest_v8._queue_item(cached_queue)['status'] == 'running'
    live[0] = False
    assert backtest_v8._queue_item(cached_queue)['status'] == 'complete'


@pytest.mark.parametrize('source', ['queue', 'pid', 'state', 'state_dir'])
def test_settled_queue_cache_rejects_substituted_symlinks(cached_queue, monkeypatch, source):
    """Cached summaries never bypass the filesystem boundary checks for any status source."""
    backtest_v8._queue_item(cached_queue)
    targets = {'queue': cached_queue, 'pid': cached_queue.with_suffix('.pid'),
               'state': cached_queue.parent / 'state' / 'job.json', 'state_dir': cached_queue.parent / 'state'}
    target = targets[source]
    outside = cached_queue.parent.parent / 'outside'
    if source == 'state_dir':
        target.rename(outside)
        target.symlink_to(outside, target_is_directory=True)
    else:
        target.unlink(missing_ok=True)
        outside.write_text('{"untrusted": true}')
        target.symlink_to(outside)
    with pytest.raises(RuntimeError, match='symlink|regular file'):
        backtest_v8._queue_item(cached_queue)


def _reset_ws_snapshot(monkeypatch) -> None:
    import asyncio
    monkeypatch.setattr(backtest_v8, "_ws_snapshot_lock", asyncio.Lock())
    monkeypatch.setattr(backtest_v8, "_ws_snapshot", None)
    monkeypatch.setattr(backtest_v8, "_ws_snapshot_until", 0.0)
    monkeypatch.setattr(backtest_v8, "_ws_clients", set())


def test_autostart_scan_keeps_api_responsive_and_shutdown_joins_read(monkeypatch) -> None:
    """Slow queue inspection yields the event loop and cannot launch after shutdown."""
    import asyncio
    heartbeat, entered, release, finished = (threading.Event() for _ in range(4))
    responsive, launches = [], []
    worker = backtest_v8.BacktestV8Worker()

    def scan():
        """Require an API-loop heartbeat while the real scanner would still be busy."""
        responsive.append(heartbeat.wait(2))
        entered.set()
        try:
            assert release.wait(5)
            return [{"filename": "queued-test", "status": "queued"}]
        finally:
            finished.set()

    monkeypatch.setattr(backtest_v8, '_load_queue_statuses', scan)
    monkeypatch.setattr(backtest_v8, 'load_ini_section', lambda *_: {'autostart': 'True'})
    monkeypatch.setattr(backtest_v8, '_cpu_limit', lambda *_: 1)
    monkeypatch.setattr(backtest_v8, '_log', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(backtest_v8, 'claim_backtest_slot', lambda *_: launches.append('claim') or False)

    async def exercise():
        """Repeated stop requests wait for one owned read and never cancel its worker."""
        worker.start()
        asyncio.get_running_loop().call_soon(heartbeat.set)
        try:
            assert await asyncio.to_thread(entered.wait, 4)
            assert responsive == [True], 'queue scan blocked the API heartbeat'
            stopping = asyncio.create_task(worker.stop())
            await asyncio.sleep(0)
            again = asyncio.create_task(worker.stop())
            await asyncio.sleep(0)
            assert not stopping.done() and not finished.is_set()
        finally:
            release.set()
            await worker.stop()
        await asyncio.gather(stopping, again)
        assert finished.is_set() and launches == [] and worker._task is None

    asyncio.run(exercise())


def test_queue_websocket_clients_share_one_scan_and_refresh_forces_rescan(monkeypatch) -> None:
    """Concurrent clients share one queue scan; an explicit refresh bypasses it (#396)."""
    import asyncio
    _reset_ws_snapshot(monkeypatch)
    scans = []
    rows = [{"filename": "job", "status": "queued"}, {"filename": "loop", "loop_id": "abc"}]
    monkeypatch.setattr(backtest_v8, "_load_queue", lambda: scans.append(1) or [dict(row) for row in rows])
    monkeypatch.setattr(backtest_v8, "load_ini_section", lambda _section: {"autostart": "False"})

    async def exercise() -> None:
        payloads = await asyncio.gather(*(backtest_v8._queue_ws_snapshot() for _ in range(5)))
        assert len(scans) == 1
        assert payloads[0]["items"] == [rows[0]]
        assert backtest_v8._queue_ws_interval(payloads[0]) == backtest_v8._WS_IDLE_INTERVAL_S
        rows[0]["status"] = "running"
        refreshed = await backtest_v8._queue_ws_snapshot(force=True)
        assert len(scans) == 2
        assert refreshed["items"][0]["status"] == "running"
        assert backtest_v8._queue_ws_interval(refreshed) == backtest_v8._WS_ACTIVE_INTERVAL_S

    asyncio.run(exercise())


def test_queue_websocket_suppresses_unchanged_frames_and_pauses_when_hidden(monkeypatch) -> None:
    """Identical snapshots are not resent and a hidden tab stops scanning until visible (#396)."""
    import asyncio
    from fastapi import WebSocketDisconnect
    _reset_ws_snapshot(monkeypatch)
    scans = []
    monkeypatch.setattr(backtest_v8, "_load_queue", lambda: scans.append(1) or [])
    monkeypatch.setattr(backtest_v8, "load_ini_section", lambda _section: {"autostart": "False"})

    async def authenticated(_websocket):
        return object()

    monkeypatch.setattr(backtest_v8, "authenticate_websocket", authenticated)
    messages = [
        None,  # idle timeout -> rescan, unchanged frame suppressed
        json.dumps({"type": "visibility", "hidden": True}),
        json.dumps({"type": "visibility", "hidden": False}),
        json.dumps({"type": "refresh"}),
    ]
    timeouts = []

    class FakeWebSocket:
        def __init__(self) -> None:
            self.sent = []

        async def send_json(self, payload) -> None:
            self.sent.append(payload)

        async def receive_text(self) -> str:
            if not messages:
                raise WebSocketDisconnect()
            message = messages.pop(0)
            if message is None:
                raise asyncio.TimeoutError()
            return message

    async def fake_wait_for(awaitable, timeout):
        timeouts.append(timeout)
        if timeout is None:
            assert len(scans) == 2, "hidden tab triggered a queue scan"
        backtest_v8._ws_snapshot_until = 0.0
        return await awaitable

    monkeypatch.setattr(backtest_v8.asyncio, "wait_for", fake_wait_for)
    websocket = FakeWebSocket()
    asyncio.run(backtest_v8.ws_backtest(websocket))

    assert len(websocket.sent) == 1
    assert timeouts == [backtest_v8._WS_IDLE_INTERVAL_S, backtest_v8._WS_IDLE_INTERVAL_S, None,
                        backtest_v8._WS_IDLE_INTERVAL_S, backtest_v8._WS_IDLE_INTERVAL_S]
    assert len(scans) == 4
    assert backtest_v8._ws_clients == set()


@pytest.mark.parametrize("suffix", ["", "T00:00:00", " 00:00:00", "T23:30:00-05:00"])
def test_save_datetime_dates_through_shared_helper(tmp_path, monkeypatch, suffix):
    """Real backtest_v8 staging and validation persist date-only bounds for thirty scenarios."""
    from collections import OrderedDict
    from backend.pb8 import pb8_config
    from backend.pb8 import pb8_config_helper

    configs = tmp_path / "configs"
    monkeypatch.setattr(backtest_v8, "_configs_dir", lambda: configs)
    monkeypatch.setattr(backtest_v8, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(pb8_config, "_runtime_fingerprint", lambda: ("isolated",))
    monkeypatch.setattr(pb8_config, "_config_cache", OrderedDict())
    operations, validated = [], []

    def load_native(path, **_kwargs):
        """Replace only the external native file loader with isolated JSON input."""
        value = json.loads(Path(path).read_text(encoding="utf-8"))
        validated.append(copy.deepcopy(value))
        return value

    modules = {"prepare_config": lambda config, **_kwargs: config,
               "sanitize": lambda value: value,
               "load_prepared_config": load_native,
               "parse_overrides": lambda *_args, **_kwargs: None,
               "apply_optimizer_overrides": lambda _overrides, config, _side: config}
    monkeypatch.setattr(pb8_config_helper, "_load_pb8_modules", lambda _root: modules)

    def call_helper(operation, **payload):
        """Keep the actual dispatcher while replacing the native process transport."""
        operations.append(operation)
        return pb8_config_helper.handle(copy.deepcopy({"operation": operation,
            "pb8_dir": str(tmp_path), **payload}))

    monkeypatch.setattr(pb8_config, "_call_helper", call_helper)
    config = {"backtest": {"start_date": "2019-10-04" + suffix,
        "end_date": "2020-01-01" + suffix, "suite_enabled": True,
        "scenarios": [{"label": f"train_{index}", "start_date": "2019-10-04" + suffix,
                       "end_date": "2019-12-31" + suffix} for index in range(30)]}}
    before = copy.deepcopy(config)
    response = backtest_v8.save_config("calendar_dates", config, session=None)
    saved = json.loads((configs / "calendar_dates" / "backtest.json").read_text(encoding="utf-8"))
    expected = copy.deepcopy(saved)
    expected["backtest"].update(start_date="2019-10-04", end_date="2020-01-01")
    expected["backtest"]["scenarios"] = [{"label": f"train_{index}",
        "start_date": "2019-10-04", "end_date": "2019-12-31"} for index in range(30)]
    assert config == before
    assert response["ok"] is True
    assert response["config"] == saved == expected
    assert validated == [expected]
    assert "prepare" in operations and "validate_overrides" in operations
    assert not list(configs.glob(".calendar_dates.*"))


def test_autostart_shutdown_publishes_owned_launch_before_controller_finishes(monkeypatch):
    """A PB8 launch drained during shutdown still publishes its reserved native process."""
    import asyncio
    entered, release = threading.Event(), threading.Event()
    published = []
    worker = backtest_v8.BacktestV8Worker()
    monkeypatch.setattr(backtest_v8, 'load_ini_section', lambda *_: {'autostart': 'True'})
    monkeypatch.setattr(backtest_v8, '_load_queue_statuses', lambda: [{'filename': 'queued', 'status': 'queued'}])
    monkeypatch.setattr(backtest_v8, 'claim_backtest_slot', lambda *_: True)
    monkeypatch.setattr(backtest_v8, 'publish_backtest_process', lambda *args, **kwargs: published.append(args))
    monkeypatch.setattr(backtest_v8, 'release_backtest_slot', lambda *_: pytest.fail('successful launch released'))
    monkeypatch.setattr(backtest_v8, '_log', lambda *args, **kwargs: None)
    def launch(_):
        """Keep native preparation alive while API shutdown begins."""
        entered.set()
        assert release.wait(5)
        return {'pid': 123, 'create_time': 1.5, 'command_markers': ['fixture-runner']}
    monkeypatch.setattr(worker, 'launch', launch)
    async def exercise():
        """The owner waits for publication and never launches another queue item."""
        worker.start()
        assert await asyncio.to_thread(entered.wait, 2)
        stopping = asyncio.create_task(worker.stop())
        await asyncio.sleep(.02)
        assert not stopping.done()
        release.set()
        await stopping
    try:
        asyncio.run(exercise())
    finally:
        release.set()
    assert published == [('v8', 'queued', 123, 1.5, ['fixture-runner'])]


@pytest.mark.parametrize('case', ['busy', 'started', 'failed'])
def test_loop_backtest_reserves_shared_queue_slot(tmp_path, monkeypatch, case):
    """Loop starts use the native CPU setting and release failed reservations."""
    _, _, queue, _ = _patch_roots(tmp_path, monkeypatch)
    queue.mkdir(parents=True)
    name = 'loop-test'
    (queue / (name + '.json')).write_text(json.dumps({'filename': name, 'loop_id': 'test'}))
    calls = []
    monkeypatch.setattr('backend.loops.pb8_loop_store.authorize_native_job', lambda *args: calls.append('authorized'))
    monkeypatch.setattr(backtest_v8, 'load_ini_section', lambda section: {'cpu':'8', 'autostart':'False'})
    monkeypatch.setattr(backtest_v8.multiprocessing, 'cpu_count', lambda: 16)
    def reserve(version, job, limit, **kwargs):
        """Confirm the same backtest slot pool is consulted."""
        assert (version, job, limit) == ('v8', name, 8)
        calls.append('reserve')
        return case != 'busy'
    def launch(filename):
        """Stand in for the detached runner without creating a process."""
        calls.append('launch')
        if case == 'failed':
            raise RuntimeError('simulated')
        return dict(pid=1, create_time=2, command_markers=['runner'])
    monkeypatch.setattr(backtest_v8, 'claim_backtest_slot', reserve)
    monkeypatch.setattr(backtest_v8, 'publish_backtest_process', lambda *a, **kw: calls.append('publish'))
    monkeypatch.setattr(backtest_v8, 'release_backtest_slot', lambda *a: calls.append('release'))
    worker = backtest_v8.BacktestV8Worker()
    monkeypatch.setattr(worker, '_launch_locked', launch)
    if case == 'busy':
        with pytest.raises(backtest_v8.HTTPException) as exc:
            worker.launch(name, loop_id='test')
        assert exc.value.status_code == 409
        assert calls == ['authorized', 'reserve']
    elif case == 'failed':
        with pytest.raises(RuntimeError, match='simulated'):
            worker.launch(name, loop_id='test')
        assert calls == ['authorized', 'reserve', 'launch', 'release']
    else:
        worker.launch(name, loop_id='test')
        assert calls == ['authorized', 'reserve', 'launch', 'publish']


def test_loop_snapshot_parallel_preparation_without_queue_scan(tmp_path, monkeypatch):
    """Distinct Loop snapshots prepare concurrently and retries read only their own UUID."""
    from concurrent.futures import ThreadPoolExecutor
    import threading
    from backend.loops.pb8_loop_backend import LoopBackend
    from backend.loops.pb8_loop_store import LoopStore
    _, _, queue, _ = _patch_roots(tmp_path, monkeypatch)
    queue.mkdir(parents=True)
    backend = LoopBackend(tmp_path, LoopStore(tmp_path / 'loops'))
    record = dict(id='a' * 32, owner='b' * 32)
    barrier = threading.Barrier(2, timeout=5)
    original = backtest_v8._read_json
    def prepare(value, **kwargs):
        """Both native helpers must enter before either is allowed to finish."""
        barrier.wait()
        return value
    def checked_read(path):
        """Fail on any unrelated history access."""
        assert path.stem.replace('-', '') in {'c'*32, 'd'*32}
        return original(path)
    def enqueue(operation):
        """Exercise the backend bridge as well as private snapshot publication."""
        return backend._prepare_backtest(record, dict(operation=operation, queue_by_operation=True),
            backtest_v8, 'fixture', {'config_version':'v8.0.0','backtest':{'exchanges':['bybit']}}, {})
    monkeypatch.setattr(backtest_v8, '_read_json', checked_read)
    monkeypatch.setattr(backtest_v8, 'prepare_pb8_config', prepare)
    monkeypatch.setattr(backtest_v8, 'save_prepared_pb8_config',
                        lambda value, path: path.write_text(json.dumps(value)))
    (queue/'old.json').write_text('{}')
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(enqueue, ['c'*32, 'd'*32]))
    for operation, result in zip(['c'*32, 'd'*32], results):
        assert enqueue(operation) == result
        row = original(backtest_v8._queue_file(result['id']))
        assert row['loop_id'] == record['id'] and row['loop_owner'] == record['owner']
        assert row['operation_id'] == operation and backtest_v8._snapshot_file(result['id']).exists()
    record['owner'] = 'e' * 32
    with pytest.raises(ValueError, match='different AI Loop'):
        enqueue('c'*32)
    assert not list(queue.glob('.loop-*'))


@pytest.mark.parametrize("case", ["single", "both", "override", "threshold", "cooldown"])
def test_unified_hsl_run_review(tmp_path, monkeypatch, case) -> None:
    """Only offer a validated Run draft for an unambiguous legacy portfolio policy."""
    import copy

    configs, *_ = _patch_roots(tmp_path, monkeypatch)
    source = tmp_path / "data/run_v7/demo/config.json"
    source.parent.mkdir(parents=True)
    original = {
        "live": {"hsl_signal_mode": "unified",
                 "hsl_position_during_cooldown_policy": "hold" if case == "cooldown" else "panic"},
        "bot": {"long": {"hsl_enabled": True,
                         "hsl_no_restart_drawdown_threshold": 0.4 if case == "threshold" else 1}},
    }
    source.write_text(json.dumps(original), encoding="utf-8")
    policy = {"enabled": True, "red_threshold": 0.025, "restart_after_red_policy": "always"}
    intermediate = {
        "live": {"hsl_signal_mode": "unified"}, "backtest": {},
        "bot": {"long": {"hsl": policy}, "short": {"hsl": {"enabled": case == "both"}}},
        "optimize": {"bounds": {"long": {"hsl": {}, "other": [1, 2]}},
                     "fixed_runtime_overrides": {
                         "bot.long.hsl_no_restart_drawdown_threshold": 0.5 if case == "override" else 1}},
    }
    snapshot = copy.deepcopy(intermediate)
    def migrate(*args, **kwargs):
        """Simulate the official converter rejecting the missing portfolio policy."""
        assert kwargs["run_hsl_review"]
        return {"report": {"output_written": False, "status": "invalid_migrated_config",
                           "manual_review_fields": ["bot.long.hsl_no_restart_drawdown_threshold"]},
                "unified_hsl_intermediate": intermediate}

    validated = []
    monkeypatch.setattr(backtest_v8, "migrate_pb7_config", migrate)
    monkeypatch.setattr(backtest_v8, "prepare_pb8_config", lambda cfg: validated.append(cfg) or cfg)
    body = {"source_type": "run_config", "source_name": "demo", "allow_manual_review_output": True}
    if case == "single":
        result = backtest_v8.migrate_v7(body, session=None)
        assert result["review_required"] and result["editor"] == "run"
        assert "100%" in result["message"]
        assert validated[0]["bot"]["hsl"] == policy
        assert validated[0]["optimize"]["bounds"]["long"] == {"other": [1, 2]}
        assert not validated[0]["optimize"]["fixed_runtime_overrides"]
    else:
        with pytest.raises(HTTPException) as exc:
            backtest_v8.migrate_v7(body, session=None)
        assert exc.value.status_code == 422
        assert not validated
    assert intermediate == snapshot
    assert json.loads(source.read_text()) == original
    assert not list(configs.glob(".migrate-*"))
