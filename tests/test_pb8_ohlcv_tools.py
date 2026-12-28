"""Offline tests for PB8-native OHLCV planning and preload ownership."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import io
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from api import pb8_ohlcv_tools
from api import pb8_ohlcv_runtime_helper
from backend.core.master_update_lock import MasterUpdateBusyError


class _Lease:
    """Minimal runtime lease used by isolated tests."""

    def __init__(self, released: list[bool] | None = None) -> None:
        self.released = released

    def release(self) -> None:
        if self.released is not None:
            self.released.append(True)


@pytest.fixture
def pb8_runtime(tmp_path, monkeypatch):
    """Build a fake PB8 source, virtualenv, and PBGui market-data root."""
    pb8_dir = tmp_path / "pb8"
    (pb8_dir / "src").mkdir(parents=True)
    python = tmp_path / "venv_pb8" / "bin" / "python"
    cli = python.parent / "passivbot"
    python.parent.mkdir(parents=True)
    for executable in (python, cli):
        executable.write_text("#!/bin/sh\n", encoding="utf-8")
        executable.chmod(0o700)
    market_root = tmp_path / "pbgui" / "data" / "ohlcv"
    market_root.mkdir(parents=True)
    status = {
        "ready": True,
        "pb8dir": str(pb8_dir),
        "pb8venv": str(python),
        "cli_file": str(cli),
        "errors": [],
    }
    monkeypatch.setattr(pb8_ohlcv_tools, "pb8_runtime_status", lambda: status)
    monkeypatch.setattr(pb8_ohlcv_tools, "PBGDIR", str(tmp_path / "pbgui"))
    monkeypatch.setattr(pb8_ohlcv_tools, "_pbgui_market_data_root", lambda: market_root)
    monkeypatch.setattr(pb8_ohlcv_tools, "acquire_master_runtime_lock", lambda _root: _Lease())
    with pb8_ohlcv_tools._LOCK:
        pb8_ohlcv_tools._JOBS.clear()
        pb8_ohlcv_tools._REAPERS.clear()
        monkeypatch.setattr(pb8_ohlcv_tools, "_RESTORED", False)
    with pb8_ohlcv_tools._START_DATE_LOCK:
        pb8_ohlcv_tools._START_DATE_JOBS.clear()
        pb8_ohlcv_tools._START_DATE_PROCESSES.clear()
        pb8_ohlcv_tools._START_DATE_THREADS.clear()
    return status, pb8_dir, python, cli, market_root


def test_relative_default_and_pbgui_absolute_sources_resolve_to_approved_roots(pb8_runtime) -> None:
    """PB8 relative/default paths stay under PB8 while PBGui absolute roots remain valid."""
    status, pb8_dir, _python, _cli, market_root = pb8_runtime

    default_config, default_source, catalog = pb8_ohlcv_tools.resolve_pb8_ohlcv_paths(
        {"backtest": {}}, status
    )
    relative_config, relative_source, _catalog = pb8_ohlcv_tools.resolve_pb8_ohlcv_paths(
        {"backtest": {"ohlcv_source_dir": "market-cache"}}, status
    )
    absolute_config, absolute_source, _catalog = pb8_ohlcv_tools.resolve_pb8_ohlcv_paths(
        {"backtest": {"ohlcv_source_dir": str(market_root)}}, status
    )

    assert default_source is None
    assert "ohlcv_source_dir" not in default_config["backtest"]
    assert catalog == pb8_dir / "caches" / "ohlcvs" / "catalog.sqlite"
    assert relative_source == pb8_dir / "market-cache"
    assert relative_config["backtest"]["ohlcv_source_dir"] == str(relative_source)
    assert absolute_source == market_root
    assert absolute_config["backtest"]["ohlcv_source_dir"] == str(market_root)


def test_preflight_uses_pb8_python_cwd_and_never_pb7(pb8_runtime, monkeypatch) -> None:
    """Read-only planning must execute only the configured PB8 helper runtime."""
    _status, pb8_dir, python, _cli, _market_root = pb8_runtime
    captured = {}

    class Proc:
        returncode = 0
        stdout = json.dumps({"ok": True, "result": {"summary": {"overall_status": "ready"}}})
        stderr = ""

    def fake_run(command, **kwargs):
        captured.update(command=command, kwargs=kwargs)
        return Proc()

    monkeypatch.setattr(pb8_ohlcv_tools.subprocess, "run", fake_run)

    result = asyncio.run(pb8_ohlcv_tools.build_pb8_ohlcv_preflight({"backtest": {}}))

    assert result["summary"]["overall_status"] == "ready"
    assert captured["command"][0] == str(python)
    assert captured["command"][1] == "-I"
    assert captured["kwargs"]["cwd"] == str(pb8_dir)
    assert captured["command"][2].endswith("pb8_ohlcv_runtime_helper.py")
    assert "pb7" not in " ".join(captured["command"]).lower()
    assert json.loads(captured["kwargs"]["input"])["pb8_dir"] == str(pb8_dir)
    assert json.loads(captured["kwargs"]["input"])["include_start_date_options"] is False


def test_start_date_lookup_enables_explicit_runtime_mode(pb8_runtime, monkeypatch) -> None:
    """The explicit lookup flag and longer timeout are isolated from read-only preflight."""
    _status, _pb8_dir, _python, _cli, _market_root = pb8_runtime
    captured = {}

    class Proc:
        returncode = 0
        stdout = json.dumps({"ok": True, "result": {"start_date_options": {"earliest": {}}}})
        stderr = ""

    def fake_run(_command, **kwargs):
        captured.update(kwargs)
        return Proc()

    monkeypatch.setattr(pb8_ohlcv_tools.subprocess, "run", fake_run)

    result = asyncio.run(pb8_ohlcv_tools.build_pb8_ohlcv_start_dates({"backtest": {}}))

    request = json.loads(captured["input"])
    assert request["include_start_date_options"] is True
    assert captured["timeout"] == 180
    assert "start_date_options" in result


def test_start_date_progress_parser_returns_bounded_pair_progress() -> None:
    """Only prefixed valid JSON lines become browser-visible progress."""
    parsed = pb8_ohlcv_tools._parse_start_date_progress_line(
        pb8_ohlcv_tools._START_DATE_PROGRESS_PREFIX
        + json.dumps(
            {
                "phase": "resolving_pair",
                "completed": 3,
                "total": 8,
                "coin": "HYPE",
                "exchange": "hyperliquid",
                "message": "Resolved HYPE on hyperliquid",
            }
        )
    )

    assert parsed == {
        "phase": "resolving_pair",
        "completed": 3,
        "total": 8,
        "percent": 37.5,
        "coin": "HYPE",
        "exchange": "hyperliquid",
        "message": "Resolved HYPE on hyperliquid",
    }
    assert pb8_ohlcv_tools._parse_start_date_progress_line("ordinary PB8 log") is None


def test_start_date_job_streams_progress_and_publishes_result(pb8_runtime, monkeypatch) -> None:
    """The transient worker consumes real helper progress before publishing completion."""
    status, pb8_dir, python, _cli, _market_root = pb8_runtime
    del status
    released = []

    class Process:
        """Minimal completed helper process with two progress events."""

        pid = 4242

        def __init__(self):
            self.stdin = io.BytesIO()
            self.stdout = io.BytesIO(json.dumps({"ok": True, "result": {
                "start_date_options": {"earliest": {"available": True, "start_date": "2021-01-01"}}
            }}).encode())
            self.stderr = io.BytesIO((pb8_ohlcv_tools._START_DATE_PROGRESS_PREFIX
                + '{"phase":"resolving_pair","completed":2,"total":2,"message":"Resolved ETH"}\n').encode())
            self.returncode = None

        def wait(self, timeout=None):
            del timeout
            self.returncode = 0
            return 0

        def poll(self):
            return self.returncode

    process = Process()
    monkeypatch.setattr(pb8_ohlcv_tools, "_acquire_runtime_lease", lambda: _Lease(released))
    monkeypatch.setattr(
        pb8_ohlcv_tools,
        "_runtime",
        lambda: {"pb8dir": str(pb8_dir), "pb8venv": str(python)},
    )
    monkeypatch.setattr(
        pb8_ohlcv_tools,
        "resolve_pb8_ohlcv_paths",
        lambda config, _status: (config, None, pb8_dir / "catalog.sqlite"),
    )
    monkeypatch.setattr(pb8_ohlcv_tools.subprocess, "Popen", lambda *_args, **_kwargs: process)
    job_id = "a1b2c3d4e5f6"
    with pb8_ohlcv_tools._START_DATE_LOCK:
        pb8_ohlcv_tools._START_DATE_JOBS[job_id] = {
            "job_id": job_id,
            "status": "queued",
            "created_at": 1,
            "stop_requested": False,
            "progress": {},
        }

    pb8_ohlcv_tools._run_start_date_job(job_id, {"backtest": {}})
    result = pb8_ohlcv_tools.get_pb8_ohlcv_start_date_job(job_id)

    assert result["status"] == "completed"
    assert result["progress"]["completed"] == 2
    assert result["progress"]["percent"] == 100.0
    assert result["result"]["start_date_options"]["earliest"]["start_date"] == "2021-01-01"
    assert released == [True]


def test_stop_and_shutdown_target_only_registered_start_date_jobs(pb8_runtime, monkeypatch) -> None:
    """Stop and shutdown control registered lookup processes and join their threads."""
    stopped = []
    joined = []

    class Process:
        """Opaque registered process identity."""

    class Thread:
        """Track deterministic shutdown joins."""

        def join(self, timeout=None):
            joined.append(timeout)

    job_id = "abcdef123456"
    process = Process()
    with pb8_ohlcv_tools._START_DATE_LOCK:
        pb8_ohlcv_tools._START_DATE_JOBS[job_id] = {
            "job_id": job_id,
            "status": "running",
            "created_at": 1,
            "stop_requested": False,
            "progress": {},
        }
        pb8_ohlcv_tools._START_DATE_PROCESSES[job_id] = process
        pb8_ohlcv_tools._START_DATE_THREADS[job_id] = Thread()
    monkeypatch.setattr(pb8_ohlcv_tools, "_terminate_start_date_process", lambda target: stopped.append(target))

    response = pb8_ohlcv_tools.stop_pb8_ohlcv_start_date_job(job_id)
    pb8_ohlcv_tools.shutdown_pb8_ohlcv_start_date_jobs()

    assert response["status"] == "stopping"
    assert response["stop_requested"] is True
    assert stopped == [process, process]
    assert joined == [5]


def test_runtime_preserves_symlinked_virtualenv_python(pb8_runtime, tmp_path) -> None:
    """A venv Python symlink must not move the expected CLI directory to the system bin path."""
    _status, _pb8_dir, python, cli, _market_root = pb8_runtime
    system_python = tmp_path / "system" / "python3.12"
    system_python.parent.mkdir()
    system_python.write_text("#!/bin/sh\n", encoding="utf-8")
    system_python.chmod(0o700)
    python.unlink()
    python.symlink_to(system_python)

    runtime = pb8_ohlcv_tools._runtime()

    assert runtime["pb8venv"] == str(python.absolute())
    assert runtime["cli_file"] == str(cli.resolve())


def test_v8_routes_do_not_import_pb7_ohlcv_runtime() -> None:
    """Both PB8 editors must remain disconnected from the PB7 OHLCV helper."""
    api_dir = Path(pb8_ohlcv_tools.__file__).resolve().parent

    for filename in ("optimize_v8.py", "backtest_v8.py"):
        source = (api_dir / filename).read_text(encoding="utf-8")
        assert "api.pb7_ohlcv_tools" not in source


def test_preload_uses_native_pb8_download_command_and_runtime_cwd(pb8_runtime, monkeypatch) -> None:
    """Persistent preparation jobs must call PB8's installed passivbot download command."""
    _status, pb8_dir, _python, cli, _market_root = pb8_runtime
    captured = {}
    released = []

    def fake_spawn(job_id: str) -> None:
        captured.update(pb8_ohlcv_tools._JOBS[job_id])

    monkeypatch.setattr(pb8_ohlcv_tools, "_spawn_worker", fake_spawn)
    monkeypatch.setattr(
        pb8_ohlcv_tools,
        "acquire_master_runtime_lock",
        lambda _root: _Lease(released),
    )
    (pb8_dir / "caches" / "ohlcv").mkdir(parents=True)

    payload = pb8_ohlcv_tools.start_pb8_ohlcv_preload_job(
        {"backtest": {"ohlcv_source_dir": "caches/ohlcv"}, "pbgui": {"private": "not-runtime"}}
    )

    assert payload["status"] == "queued"
    assert captured["command"] == [str(cli), "download", captured["config_path"]]
    assert captured["cwd"] == str(pb8_dir)
    assert "pb7" not in " ".join(captured["command"]).lower()
    persisted = json.loads(Path(captured["config_path"]).read_text(encoding="utf-8"))
    assert persisted["backtest"]["ohlcv_source_dir"] == str(pb8_dir / "caches" / "ohlcv")
    assert "pbgui" not in persisted
    assert released == [True]


def test_linux_preload_supervisor_uses_independent_user_systemd_unit(pb8_runtime, monkeypatch, tmp_path) -> None:
    """Linux preloads must leave the API cgroup through a private transient user unit."""
    captured = {}
    log_path = tmp_path / "preload.log"

    class Result:
        returncode = 0
        stdout = ""
        stderr = ""

    def fake_run(command, **kwargs):
        captured.update(command=command, kwargs=kwargs)
        return Result()

    monkeypatch.setattr(pb8_ohlcv_tools, "_systemd_user_manager_available", lambda: True)
    monkeypatch.setattr(pb8_ohlcv_tools, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(pb8_ohlcv_tools.subprocess, "run", fake_run)
    monkeypatch.setattr(
        pb8_ohlcv_tools.subprocess,
        "Popen",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("fallback Popen used")),
    )

    proc, unit = pb8_ohlcv_tools._launch_supervisor("a" * 12, ["/venv/bin/python", "worker.py"], log_path)

    assert proc is None
    assert unit.startswith(f"pbgui-pb8-ohlcv-{'a' * 12}-")
    assert "--user" in captured["command"]
    assert "--collect" in captured["command"]
    assert "--property=Type=exec" in captured["command"]
    assert "--property=UMask=0077" in captured["command"]
    assert f"--property=WorkingDirectory={pb8_ohlcv_tools.PBGDIR}" in captured["command"]
    assert captured["command"][-3:] == ["--", "/venv/bin/python", "worker.py"]
    assert log_path.read_text(encoding="utf-8") == ""


def test_spawn_persists_systemd_ownership_before_supervisor_launch(pb8_runtime, monkeypatch) -> None:
    """A restarted API must know the transient unit even before the worker publishes its PID."""
    job_id = "b" * 12
    state_path = pb8_ohlcv_tools._state_path(job_id)
    job = {
        "job_id": job_id,
        "status": "queued",
        "state_path": str(state_path),
        "log_path": str(pb8_ohlcv_tools._log_path(job_id)),
    }
    with pb8_ohlcv_tools._LOCK:
        pb8_ohlcv_tools._JOBS[job_id] = job
        pb8_ohlcv_tools._persist_locked(job)

    def fake_launch(_job_id, command, _log_path, *, systemd_unit, allow_systemd):
        persisted = json.loads(state_path.read_text(encoding="utf-8"))
        assert allow_systemd is True
        assert persisted["systemd_unit"] == systemd_unit
        persisted.update(status="completed", returncode=0, finished_at=1)
        state_path.write_text(json.dumps(persisted), encoding="utf-8")
        return None, systemd_unit

    monkeypatch.setattr(pb8_ohlcv_tools, "_systemd_user_manager_available", lambda: True)
    monkeypatch.setattr(pb8_ohlcv_tools, "_launch_supervisor", fake_launch)

    pb8_ohlcv_tools._spawn_worker(job_id)

    assert pb8_ohlcv_tools._JOBS[job_id]["status"] == "completed"
    assert pb8_ohlcv_tools._systemd_unit_for_job(pb8_ohlcv_tools._JOBS[job_id]) is not None


def test_systemd_unit_validation_rejects_foreign_numeric_name() -> None:
    """Persisted state must never authorize control of an unrelated user unit."""
    assert pb8_ohlcv_tools._systemd_unit_for_job({"job_id": "c" * 12, "systemd_unit": "123"}) is None


def test_reconcile_does_not_overwrite_newer_worker_completion(pb8_runtime, monkeypatch) -> None:
    """A completion published during process probing must win over stale reconciliation."""
    job_id = "d" * 12
    state_path = pb8_ohlcv_tools._state_path(job_id)
    job = {"job_id": job_id, "status": "running", "state_path": str(state_path), "stop_requested": False}
    pb8_ohlcv_tools._JOBS[job_id] = job
    pb8_ohlcv_tools._persist_locked(job)

    def finish_during_probe(_job):
        persisted = json.loads(state_path.read_text(encoding="utf-8"))
        persisted.update(status="completed", returncode=0, finished_at=1)
        state_path.write_text(json.dumps(persisted), encoding="utf-8")
        return False

    monkeypatch.setattr(pb8_ohlcv_tools, "_process_identity", finish_during_probe)
    monkeypatch.setattr(pb8_ohlcv_tools, "_systemd_unit_active", lambda _job: False)

    pb8_ohlcv_tools._reconcile_locked(job)

    persisted = json.loads(state_path.read_text(encoding="utf-8"))
    assert persisted["status"] == "completed"
    assert persisted["returncode"] == 0


@pytest.mark.parametrize(("control_ok", "expected_status"), [(True, "stopped"), (False, "launching")])
def test_stop_launching_systemd_job_requires_successful_unit_control(
    pb8_runtime, monkeypatch, control_ok: bool, expected_status: str
) -> None:
    """A PID-less launching unit is stopped by ownership, never by an assumed process state."""
    job_id = "e" * 12
    state_path = pb8_ohlcv_tools._state_path(job_id)
    job = {
        "job_id": job_id,
        "status": "launching",
        "pid": None,
        "systemd_unit": f"pbgui-pb8-ohlcv-{job_id}-123",
        "state_path": str(state_path),
        "log_path": str(pb8_ohlcv_tools._log_path(job_id)),
        "stop_requested": False,
    }
    pb8_ohlcv_tools._JOBS[job_id] = job
    pb8_ohlcv_tools._persist_locked(job)
    controls = []

    def control(_job, action):
        controls.append(action)
        return control_ok

    monkeypatch.setattr(pb8_ohlcv_tools, "_cleanup_jobs", lambda **_kwargs: None)
    monkeypatch.setattr(pb8_ohlcv_tools, "_control_systemd_unit", control)
    monkeypatch.setattr(pb8_ohlcv_tools, "_systemd_unit_active", lambda _job: not control_ok)

    payload = pb8_ohlcv_tools.stop_pb8_ohlcv_preload_job(job_id)

    assert controls == ["stop"]
    assert payload["status"] == expected_status


@pytest.mark.parametrize("operation", ["preflight", "preload"])
def test_update_lock_blocks_pb8_ohlcv_without_starting_subprocess(
    pb8_runtime, monkeypatch, operation: str
) -> None:
    """An active update must fail safely before any PB8 helper or worker starts."""
    monkeypatch.setattr(
        pb8_ohlcv_tools,
        "acquire_master_runtime_lock",
        lambda _root: (_ for _ in ()).throw(MasterUpdateBusyError("update active")),
    )
    monkeypatch.setattr(
        pb8_ohlcv_tools.subprocess,
        "run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("PB8 helper started")),
    )
    monkeypatch.setattr(
        pb8_ohlcv_tools,
        "_spawn_worker",
        lambda *_args: (_ for _ in ()).throw(AssertionError("PB8 worker started")),
    )

    with pytest.raises(pb8_ohlcv_tools.PB8OhlcvBusyError, match="Retry"):
        if operation == "preflight":
            pb8_ohlcv_tools._run_preflight_helper({"backtest": {}})
        else:
            pb8_ohlcv_tools.start_pb8_ohlcv_preload_job({"backtest": {}})


def test_missing_explicit_source_returns_actionable_unsupported_status(pb8_runtime, monkeypatch) -> None:
    """PB8 must not pretend it can download into a missing caller-managed source."""
    monkeypatch.setattr(
        pb8_ohlcv_tools,
        "_spawn_worker",
        lambda *_args: (_ for _ in ()).throw(AssertionError("worker started")),
    )

    with pytest.raises(pb8_ohlcv_tools.PB8OhlcvUnsupportedError, match="Populate it"):
        pb8_ohlcv_tools.start_pb8_ohlcv_preload_job(
            {"backtest": {"ohlcv_source_dir": "missing-source"}}
        )


@pytest.mark.parametrize(("identity", "expected_status", "signal_count"), [(True, "stopped", 1), (None, "running", 0)])
def test_stop_preload_signals_only_verified_supervisor(
    pb8_runtime, monkeypatch, identity: bool | None, expected_status: str, signal_count: int
) -> None:
    """Stop requests must never signal or falsely stop an unverified process."""
    _status, _pb8_dir, _python, _cli, _market_root = pb8_runtime
    job_id = "a" * 12
    signals = []
    job = {
        "job_id": job_id,
        "status": "running",
        "pid": 4242,
        "process_created_at": 10.0,
        "started_at": 1,
        "finished_at": None,
        "returncode": None,
        "error": None,
        "log_path": str(Path(pb8_ohlcv_tools.PBGDIR) / "preload.log"),
        "state_path": str(Path(pb8_ohlcv_tools.PBGDIR) / "preload.state.json"),
        "stop_requested": False,
    }
    pb8_ohlcv_tools._JOBS[job_id] = job
    monkeypatch.setattr(pb8_ohlcv_tools, "_cleanup_jobs", lambda **_kwargs: None)
    monkeypatch.setattr(pb8_ohlcv_tools, "_refresh_locked", lambda _job: None)
    monkeypatch.setattr(pb8_ohlcv_tools, "_persist_locked", lambda _job: None)
    monkeypatch.setattr(pb8_ohlcv_tools, "_process_identity", lambda _job: identity)
    monkeypatch.setattr(pb8_ohlcv_tools.psutil, "pid_exists", lambda _pid: False)
    monkeypatch.setattr(pb8_ohlcv_tools.os, "killpg", lambda pid, sig: signals.append((pid, sig)))

    payload = pb8_ohlcv_tools.stop_pb8_ohlcv_preload_job(job_id)

    assert payload["status"] == expected_status
    assert len(signals) == signal_count
    assert job["stop_requested"] is True


def test_explicit_source_gaps_disable_remote_preload() -> None:
    """PB8's read-only explicit source mode must not advertise a remote warmup."""
    counts = pb8_ohlcv_runtime_helper._counts()
    counts["missing_local"] = 2

    explicit = pb8_ohlcv_runtime_helper._summary(counts, 2, explicit_source=True)
    default = pb8_ohlcv_runtime_helper._summary(counts, 2, explicit_source=False)

    assert explicit["overall_status"] == "blocked"
    assert explicit["preload_supported"] is False
    assert "read-only" in explicit["preload_detail"]
    assert default["overall_status"] == "preload"
    assert default["preload_supported"] is True


def test_start_date_options_distinguish_earliest_and_all_market_coverage() -> None:
    """Common coverage starts after the newest inception while earliest uses the oldest."""
    def timestamp(day: str) -> int:
        return int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp() * 1000)

    def date_string(value: int) -> str:
        return datetime.fromtimestamp(value / 1000, timezone.utc).strftime("%Y-%m-%d")

    entries = {
        "BTC": [
            {"coin": "BTC", "requested_exchange": "binance", "status": "store_complete", "_available_start_ts": timestamp("2020-01-01")},
            {"coin": "BTC", "requested_exchange": "bybit", "status": "store_complete", "_available_start_ts": timestamp("2020-02-01")},
        ],
        "ETH": [
            {"coin": "ETH", "requested_exchange": "binance", "status": "store_complete", "_available_start_ts": timestamp("2020-03-01")},
            {"coin": "ETH", "requested_exchange": "bybit", "status": "store_complete", "_available_start_ts": timestamp("2020-04-01")},
        ],
    }

    options = pb8_ohlcv_runtime_helper._build_start_date_options(
        entries,
        ["BTC", "ETH"],
        ["binance", "bybit"],
        1440,
        timestamp("2021-01-01"),
        lambda value: date_string(value) + "T00:00:00",
    )

    assert options["earliest"] == {
        "available": True,
        "data_date": "2020-01-01",
        "start_date": "2020-01-02",
        "detail": "Earliest known OHLCV date among the selected markets, plus warmup.",
    }
    assert options["all_markets"]["data_date"] == "2020-04-01"
    assert options["all_markets"]["start_date"] == "2020-04-02"
    assert options["pair_count"] == options["known_pair_count"] == 4


def test_all_market_start_date_reports_missing_exchange_pair() -> None:
    """A coin absent from one selected exchange must block common-all coverage."""
    entries = {
        "BTC": [
            {"coin": "BTC", "requested_exchange": "binance", "status": "store_complete", "_available_start_ts": 86_400_000},
            {"coin": "BTC", "requested_exchange": "bybit", "status": "missing_market"},
        ]
    }

    options = pb8_ohlcv_runtime_helper._build_start_date_options(
        entries, ["BTC"], ["binance", "bybit"], 0, 864_000_000, lambda _value: "1970-01-02T00:00:00"
    )

    assert options["earliest"]["available"] is True
    assert options["all_markets"]["available"] is False
    assert options["missing_market_pairs"] == [{"coin": "BTC", "exchange": "bybit"}]


def test_gpu_suite_readiness_requires_every_scenario_exchange() -> None:
    """GPU suite readiness must retain strict scenario-only exchange datasets."""
    config = {
        "optimize": {"backend": "gpu"},
        "backtest": {
            "suite_enabled": True,
            "scenarios": [
                {"label": "base"},
                {"label": "bybit_only", "exchanges": ["bybit"], "coins": ["ETH"]},
            ],
        },
    }

    requirements = pb8_ohlcv_runtime_helper._gpu_suite_exchange_requirements(config, ["binance"])

    assert requirements == {"binance": ["base"], "bybit": ["bybit_only"]}
    datasets = pb8_ohlcv_runtime_helper._gpu_suite_dataset_requirements(config, ["binance"], ["BTC", "ETH"])
    assert datasets == {
        "binance": {"labels": ["base"], "coins": ["BTC", "ETH"]},
        "bybit": {"labels": ["bybit_only"], "coins": ["ETH"]},
    }
    config["optimize"]["backend"] = "pymoo"
    assert pb8_ohlcv_runtime_helper._gpu_suite_exchange_requirements(config, ["binance"]) == {}


@pytest.fixture
def start_date_helper_process(pb8_runtime, monkeypatch):
    """Launch only isolated Python helpers with short test deadlines and owned pipes."""
    _status, pb8_dir, _python, _cli, _market_root = pb8_runtime
    real_popen = subprocess.Popen
    processes = []
    released = []
    monkeypatch.setattr(pb8_ohlcv_tools, "_acquire_runtime_lease", lambda: _Lease(released))
    monkeypatch.setattr(pb8_ohlcv_tools, "_START_DATE_TIMEOUT_SECONDS", 0.6)
    monkeypatch.setattr(pb8_ohlcv_tools, "_START_DATE_TERM_SECONDS", 0.1)
    monkeypatch.setattr(pb8_ohlcv_tools, "_START_DATE_KILL_SECONDS", 0.5)

    def start(script, config=None):
        """Substitute the helper executable without touching a configured PB8 runtime."""
        def spawn(_command, **kwargs):
            process = real_popen([sys.executable, "-I", "-c", script], **kwargs)
            processes.append(process)
            return process

        monkeypatch.setattr(pb8_ohlcv_tools.subprocess, "Popen", spawn)
        return pb8_ohlcv_tools.start_pb8_ohlcv_start_date_job(config or {"backtest": {}})["job_id"]

    yield start, processes, released
    pb8_ohlcv_tools.shutdown_pb8_ohlcv_start_date_jobs()
    for process in processes:
        assert process.poll() is not None
        assert all(getattr(process, name).closed for name in ("stdin", "stdout", "stderr"))
    assert released == [True] * len(processes)


def _finished_start_date_job(job_id):
    """Wait for the isolated worker and its I/O threads to finish, with a hard test bound."""
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        with pb8_ohlcv_tools._START_DATE_LOCK:
            finished = job_id not in pb8_ohlcv_tools._START_DATE_THREADS
        if finished:
            assert job_id not in pb8_ohlcv_tools._START_DATE_PROCESSES
            assert not any(thread.name.startswith(f"pb8-start-{job_id}-") for thread in threading.enumerate())
            return pb8_ohlcv_tools.get_pb8_ohlcv_start_date_job(job_id)
        time.sleep(0.01)
    pytest.fail("isolated start-date helper or its owned I/O threads did not finish")


@pytest.mark.parametrize(
    ("helper_detail", "expected"),
    [
        ("OHLCV start-date lookup requires explicitly selected approved coins", "explicitly selected approved coins"),
        ("configuration contains secret-token-123", "Check the configuration and PB8 runtime"),
    ],
)
def test_start_date_job_exposes_only_safe_helper_errors(start_date_helper_process, monkeypatch, helper_detail, expected):
    """Helper exceptions cannot expose configuration or secrets in responses or logs."""
    start, _processes, _released = start_date_helper_process
    logs = []
    monkeypatch.setattr(pb8_ohlcv_tools, "_log", lambda *args, **kwargs: logs.append((args, kwargs)))
    script = (
        "import sys,json; json.load(sys.stdin); "
        f"print(json.dumps({{'ok':False,'detail':{helper_detail!r}}}),flush=True)"
    )
    result = _finished_start_date_job(start(script))

    assert result["status"] == "error"
    assert expected in result["error"]
    assert "secret-token-123" not in repr(result)
    assert "secret-token-123" not in repr(logs)


@pytest.mark.parametrize("result_size", [524288, 4 * 1024 * 1024])
def test_start_date_large_stdout_does_not_deadlock_progress_pipe(start_date_helper_process, result_size):
    """A result larger than pipe capacity completes while stderr remains open until exit."""
    start, _processes, _released = start_date_helper_process
    script = '''import sys,json,time
json.load(sys.stdin)
print('PBGUI_OHLCV_START_PROGRESS '+json.dumps({'phase':'complete','message':'OHLCV start dates resolved'}),file=sys.stderr,flush=True)
print(json.dumps({'ok':True,'result':{'start_date_options':{'all_markets':{'available':True,'start_date':'2024-01-01'}},'padding':'x'*524288}}),flush=True)
time.sleep(0.05)
'''
    result = _finished_start_date_job(start(script.replace("524288", str(result_size))))
    assert result["status"] == "completed"
    assert len(result["result"]["padding"]) == result_size


@pytest.mark.parametrize("scenario", ["after_complete", "blocked_stdin", "closed_pipes", "oversized", "oversized_progress"])
def test_start_date_deadline_bounds_all_helper_io(start_date_helper_process, monkeypatch, scenario):
    """A stalled read/write or excessive response fails without retaining worker capacity."""
    start, _processes, _released = start_date_helper_process
    scripts = {
        "after_complete": "import sys,time,json; json.load(sys.stdin); print('PBGUI_OHLCV_START_PROGRESS '+json.dumps({'phase':'complete','message':'OHLCV start dates resolved'}),file=sys.stderr,flush=True); time.sleep(60)",
        "blocked_stdin": "import time; time.sleep(60)",
        "closed_pipes": "import sys,json,os,time; json.load(sys.stdin); os.close(1); os.close(2); time.sleep(60)",
        "oversized": "import sys,json,time; json.load(sys.stdin); sys.stdout.write('x'*131072); sys.stdout.flush(); time.sleep(60)",
        "oversized_progress": "import sys,json,time; json.load(sys.stdin); sys.stderr.write('PBGUI_OHLCV_START_PROGRESS '+ 'x'*20000); sys.stderr.flush(); time.sleep(60)",
    }
    if scenario == "oversized":
        monkeypatch.setattr(pb8_ohlcv_tools, "_START_DATE_OUTPUT_LIMIT", 65536)
    config = {"backtest": {}, "padding": "x" * (2 * 1024 * 1024)} if scenario == "blocked_stdin" else None
    result = _finished_start_date_job(start(scripts[scenario], config))
    assert result["status"] == "error"
    assert "size limit" in result["error"] if scenario.startswith("oversized") else "timed out" in result["error"]
    assert result["result"] is None


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX private process groups")
@pytest.mark.parametrize("action", ["timeout", "stop", "shutdown"])
def test_start_date_leader_exit_does_not_abandon_pipe_owning_child(
    start_date_helper_process, tmp_path, action
):
    """Terminate the owned group even after its leader exits with inherited pipes open."""
    start, processes, _released = start_date_helper_process
    pid_file = tmp_path / "child.pid"
    child_script = "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(60)"
    script = (
        "import sys,json,subprocess,pathlib; json.load(sys.stdin); "
        f"child=subprocess.Popen([sys.executable,'-I','-c',{child_script!r}]); "
        f"pathlib.Path({str(pid_file)!r}).write_text(str(child.pid))"
    )
    job_id = start(script)
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if pid_file.exists() and processes and processes[0].poll() is not None:
            break
        time.sleep(0.01)
    assert pid_file.exists()
    assert processes[0].poll() == 0
    child_pid = int(pid_file.read_text())
    if action == "stop":
        pb8_ohlcv_tools.stop_pb8_ohlcv_start_date_job(job_id)
    elif action == "shutdown":
        pb8_ohlcv_tools.shutdown_pb8_ohlcv_start_date_jobs()
    result = _finished_start_date_job(job_id)
    assert result["status"] == ("error" if action == "timeout" else "stopped")
    try:
        child = pb8_ohlcv_tools.psutil.Process(child_pid)
        assert child.status() == pb8_ohlcv_tools.psutil.STATUS_ZOMBIE
    except pb8_ohlcv_tools.psutil.NoSuchProcess:
        pass


def test_start_date_stop_during_result_parse_wins_over_completion(start_date_helper_process, monkeypatch):
    """A stop accepted during JSON parsing cannot be overwritten by completed publication."""
    start, _processes, _released = start_date_helper_process
    parsing = threading.Event()
    resume = threading.Event()
    original_loads = json.loads

    def paused_loads(value, *args, **kwargs):
        """Pause only the completed helper response, outside the job lock."""
        if isinstance(value, bytes):
            parsing.set()
            assert resume.wait(timeout=3)
        return original_loads(value, *args, **kwargs)

    monkeypatch.setattr(pb8_ohlcv_tools.json, "loads", paused_loads)
    job_id = start("import sys,json; json.load(sys.stdin); print(json.dumps({'ok':True,'result':{'start_date_options':{}}}))")
    try:
        assert parsing.wait(timeout=3)
        response = pb8_ohlcv_tools.stop_pb8_ohlcv_start_date_job(job_id)
        assert response["stop_requested"] is True
    finally:
        resume.set()
    result = _finished_start_date_job(job_id)
    assert result["status"] == "stopped"
    assert result["result"] is None


@pytest.mark.parametrize("stage,category", [
    ("configuration", "invalid_input"),
    ("warmup", "invalid_input"),
    ("market_resolution", "timeout"),
    ("runtime", "unavailable"),
    ("helper", "unavailable"),
])
def test_start_date_main_reports_safe_stage_from_actual_failure(tmp_path, monkeypatch, stage, category):
    """The real helper entry point retains a stage without serializing exception text."""
    secret = "secret-token-123 /private/config.json <script>unsafe</script>"
    config = {"backtest": {"exchanges": ["binance", "bybit"], "start_date": "2021-04-20",
                           "end_date": "2026-07-21"},
              "live": {"approved_coins": {"long": ["HYPE"], "short": []}, "minimum_coin_age_days": 0}}

    def require(config, key):
        """Read only the synthetic fixture's requested field."""
        value = config
        for part in key.split("."):
            value = value[part]
        return value

    def fail(*args, **kwargs):
        """Raise a deliberately sensitive exception only in the selected operation."""
        kind = ImportError if stage == "runtime" else OSError if stage == "helper" else ValueError
        raise kind(secret)

    async def format_coins(config, exchanges):
        """Exercise the market-resolution boundary without network requests."""
        raise TimeoutError(secret)

    modules = {
        "prepare_config": fail if stage == "configuration" else lambda config, **kwargs: config,
        "require_config_value": require, "require_live_value": lambda config, key: config["live"][key],
        "format_end_date": lambda value: value, "date_to_ts": lambda value: 1_700_000_000_000,
        "compute_backtest_warmup_minutes": fail if stage == "warmup" else lambda config: 60,
        "format_approved_ignored_coins": format_coins, "OhlcvCatalog": fail,
    }
    if stage == "helper":
        catalog = tmp_path / "caches" / "ohlcvs" / "catalog.sqlite"
        catalog.parent.mkdir(parents=True)
        catalog.touch()
    monkeypatch.setattr(pb8_ohlcv_runtime_helper, "_load_modules", fail if stage == "runtime" else lambda root: modules)
    stdin = io.StringIO(json.dumps({"pb8_dir": str(tmp_path), "config": config, "include_start_date_options": True}))
    stdout, stderr = io.StringIO(), io.StringIO()
    monkeypatch.setattr(sys, "stdin", stdin)
    monkeypatch.setattr(sys, "stdout", stdout)
    monkeypatch.setattr(sys, "stderr", stderr)
    assert pb8_ohlcv_runtime_helper.main() == 1
    response = json.loads(stdout.getvalue())
    assert response == {"ok": False, "error": "StartDateLookupError",
                        "detail": "PB8 OHLCV start-date lookup failed.",
                        "error_stage": stage, "error_category": category}
    assert secret not in stdout.getvalue() + stderr.getvalue()


@pytest.mark.parametrize("stage,category,expected_stage,expected_category", [
    ("configuration", "invalid_input", "configuration", "invalid_input"),
    ("warmup", "failure", "warmup", "failure"),
    ("market_resolution", "timeout", "market_resolution", "timeout"),
    ("runtime", "unavailable", "runtime", "unavailable"),
    ("helper", "failure", "helper", "failure"),
    ("secret-token-123 /private/config.json", "<script>unsafe</script>", "helper", "failure"),
    (["secret-token-123"], {"secret": "token"}, "helper", "failure"),
    (None, None, "helper", "failure"),
])
def test_start_date_job_allowlists_diagnostic_codes(start_date_helper_process, monkeypatch,
                                                   stage, category, expected_stage, expected_category):
    """Status and logs retain only allowlisted codes and fixed actionable hints."""
    start, _processes, _released = start_date_helper_process
    logs = []
    monkeypatch.setattr(pb8_ohlcv_tools, "_log", lambda *args, **kwargs: logs.append((args, kwargs)))
    response = {"ok": False, "detail": "secret-token-123 /private/config.json <script>unsafe</script>",
                "error_stage": stage, "error_category": category}
    script = "import sys,json; json.load(sys.stdin); print(json.dumps(" + repr(response) + "),flush=True)"
    result = _finished_start_date_job(start(script))
    assert result["status"] == "error"
    assert (result["error_stage"], result["error_category"]) == (expected_stage, expected_category)
    code = f"[{expected_stage}/{expected_category}]"
    assert code in result["error"] and code in repr(logs)
    for forbidden in ("secret-token-123", "/private/config.json", "<script>unsafe</script>"):
        assert forbidden not in repr(result) + repr(logs)
    assert "Check the configuration and PB8 runtime" in result["error"]


@pytest.mark.parametrize("stage", ["runtime", "configuration"])
def test_start_date_parent_failure_retains_safe_stage(pb8_runtime, monkeypatch, stage):
    """Runtime/path preparation failures get codes without leaking their exception data."""
    logs = []

    def fail(*args, **kwargs):
        """Reject synthetic inputs before any helper process starts."""
        raise ValueError("secret-token-123 /private/config.json")

    monkeypatch.setattr(pb8_ohlcv_tools, "_log", lambda *args, **kwargs: logs.append((args, kwargs)))
    monkeypatch.setattr(pb8_ohlcv_tools, "_runtime" if stage == "runtime" else "resolve_pb8_ohlcv_paths", fail)
    result = _finished_start_date_job(pb8_ohlcv_tools.start_pb8_ohlcv_start_date_job({"backtest": {}})["job_id"])
    assert result["status"] == "error" and result["error_stage"] == stage
    assert result["error_category"] == "invalid_input"
    assert f"[{stage}/invalid_input]" in result["error"]
    assert "secret-token-123" not in repr(result) + repr(logs)
    assert "/private/config.json" not in repr(result) + repr(logs)


def test_start_date_isolated_main_preserves_diagnosis_through_job(start_date_helper_process, monkeypatch):
    """Python -I runs the actual helper entry point with only a synthetic failing runtime."""
    start, _processes, _released = start_date_helper_process
    # An actual helper entry point can need more startup time than a one-line stub.
    monkeypatch.setattr(pb8_ohlcv_tools, "_START_DATE_TIMEOUT_SECONDS", 3)
    helper_path = str(Path(pb8_ohlcv_runtime_helper.__file__).resolve())
    script = f'''import runpy
ns = runpy.run_path({helper_path!r}, run_name="isolated_diagnostic_probe")
def unavailable(root):
    raise ImportError("secret-token-123 /private/config.json")
ns["main"].__globals__["_load_modules"] = unavailable
raise SystemExit(ns["main"]())
'''
    result = _finished_start_date_job(start(script))
    assert result["status"] == "error"
    assert (result["error_stage"], result["error_category"]) == ("runtime", "unavailable")
    assert "[runtime/unavailable]" in result["error"]
    assert "secret-token-123" not in repr(result)
    assert "/private/config.json" not in repr(result)


def test_start_date_main_preserves_safe_pair_limit(tmp_path, monkeypatch):
    """The diagnostic boundary preserves the existing bounded pair-limit explanation."""
    config = {"backtest": {"exchanges": ["binance", "bybit"], "start_date": "2021-04-20",
                           "end_date": "2026-07-21"},
              "live": {"approved_coins": {"long": [f"TEST{i}" for i in range(101)], "short": []},
                       "minimum_coin_age_days": 0}}

    def require(config, key):
        """Resolve a fixture-only nested config path."""
        value = config
        for part in key.split("."):
            value = value[part]
        return value

    async def format_coins(config, exchanges):
        """Keep the explicitly selected synthetic coins unchanged."""

    modules = {"prepare_config": lambda config, **kwargs: config,
               "require_config_value": require, "require_live_value": lambda config, key: config["live"][key],
               "format_end_date": lambda value: value, "date_to_ts": lambda value: 1_700_000_000_000,
               "compute_backtest_warmup_minutes": lambda config: 0,
               "format_approved_ignored_coins": format_coins}
    monkeypatch.setattr(pb8_ohlcv_runtime_helper, "_load_modules", lambda root: modules)
    stdout = io.StringIO()
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"config": config, "pb8_dir": str(tmp_path),
                                                            "include_start_date_options": True})))
    monkeypatch.setattr(sys, "stdout", stdout)
    monkeypatch.setattr(sys, "stderr", io.StringIO())
    assert pb8_ohlcv_runtime_helper.main() == 1
    response = json.loads(stdout.getvalue())
    assert response["detail"] == "OHLCV start-date lookup expands to 202 exchange/coin pairs; maximum is 200"
    assert (response["error_stage"], response["error_category"]) == ("configuration", "invalid_input")
    assert pb8_ohlcv_tools.safe_start_date_error(RuntimeError(response["detail"])) == response["detail"]


@pytest.mark.parametrize("scope", ["bot.long.hsl", "bot.short.hsl", "bot.hsl"])
def test_hsl_lookup_prerequisite_names_only_allowlisted_field(tmp_path, monkeypatch, scope):
    """The native missing-choice template becomes a fixed actionable lookup diagnostic."""
    original = {"backtest": {}, "bot": {"long": {"hsl": {"enabled": True, "restart_after_red_policy": None}}}}
    detail = scope + ".restart_after_red_policy requires an explicit choice of always or never; threshold is removed"

    def prepare(config, **kwargs):
        """Reproduce only the verified native prerequisite, before any market lookup."""
        assert config == original
        raise ValueError(detail)

    monkeypatch.setattr(pb8_ohlcv_runtime_helper, "_load_modules", lambda root: {"prepare_config": prepare})
    stdout = io.StringIO()
    payload = {"config": original, "pb8_dir": str(tmp_path), "include_start_date_options": True}
    unchanged = json.dumps(payload, sort_keys=True)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(payload)))
    monkeypatch.setattr(sys, "stdout", stdout)
    monkeypatch.setattr(sys, "stderr", io.StringIO())
    assert pb8_ohlcv_runtime_helper.main() == 1
    response = json.loads(stdout.getvalue())
    assert scope + ".restart_after_red_policy" in response["detail"]
    assert "always or never" in response["detail"]
    assert "Bounds & Overrides" in response["detail"]
    assert "Unresolved policies default to always" in response["detail"]
    assert (response["error_stage"], response["error_category"]) == ("configuration", "invalid_input")
    assert pb8_ohlcv_tools.safe_start_date_error(ValueError(response["detail"])) == response["detail"]
    assert pb8_ohlcv_tools.safe_start_date_error(ValueError(detail)) == response["detail"]
    assert json.dumps(payload, sort_keys=True) == unchanged


@pytest.mark.parametrize("detail", [
    "bot.other.hsl.restart_after_red_policy requires an explicit choice of always or never; threshold is removed",
    "coin_overrides.secret.hsl.restart_after_red_policy requires an explicit choice of always or never; threshold is removed",
    "bot.long.hsl.restart_after_red_policy requires an explicit choice of always or never; threshold is removed /private/config.json",
    "/private/config.json: bot.long.hsl.restart_after_red_policy requires an explicit choice of always or never; threshold is removed",
    "bot.long.hsl.restart_after_red_policy must be always or never: secret-token-123",
])
def test_hsl_lookup_prerequisite_rejects_unapproved_error_templates(detail):
    """Similar but unapproved paths/messages cannot reach status or log as raw text."""
    helper_detail = str(pb8_ohlcv_runtime_helper._StartDateFailure("configuration", "invalid_input", detail))
    assert helper_detail == "PB8 OHLCV start-date lookup failed."
    public_detail = pb8_ohlcv_tools.safe_start_date_error(ValueError(detail))
    assert "Check the configuration and PB8 runtime" in public_detail
    assert detail not in public_detail


@pytest.mark.parametrize("scope", ["bot.long.hsl", "bot.short.hsl", "bot.hsl"])
@pytest.mark.parametrize("native_detail", [False, True])
def test_hsl_lookup_prerequisite_survives_job_and_log(start_date_helper_process, monkeypatch, scope, native_detail):
    """Only the fixed field decision reaches the public job and log; no policy is selected."""
    start, _processes, _released = start_date_helper_process
    logs = []
    monkeypatch.setattr(pb8_ohlcv_tools, "_log", lambda *args, **kwargs: logs.append((args, kwargs)))
    native = scope + ".restart_after_red_policy requires an explicit choice of always or never; threshold is removed"
    detail = native if native_detail else str(pb8_ohlcv_runtime_helper._StartDateFailure("configuration", "invalid_input", native))
    response = {"ok": False, "detail": detail, "error_stage": "configuration", "error_category": "invalid_input"}
    script = "import sys,json; data=json.load(sys.stdin); assert data['config']['bot']['long']['hsl']['restart_after_red_policy'] is None; print(json.dumps(" + repr(response) + "),flush=True)"
    config = {"backtest": {}, "bot": {"long": {"hsl": {"enabled": True, "restart_after_red_policy": None}}}}
    result = _finished_start_date_job(start(script, config))
    assert result["status"] == "error"
    assert scope + ".restart_after_red_policy" in result["error"]
    assert "always or never" in result["error"] and "Bounds & Overrides" in result["error"]
    assert result["error"] in repr(logs)
    assert config["bot"]["long"]["hsl"] == {"enabled": True, "restart_after_red_policy": None}
    assert pb8_ohlcv_runtime_helper._START_DATE_HSL_RESTART_CHOICES == pb8_ohlcv_tools._START_DATE_HSL_RESTART_CHOICES
