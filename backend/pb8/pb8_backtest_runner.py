"""Detached PB8 backtest runner which persists one job's final exit status."""

from __future__ import annotations

if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import asyncio
import importlib
import json
import os
import sys
import time
import traceback
from pathlib import Path

import psutil
from backend.services.linux_process_identity import capture_identity_fields

from backend.core.master_update_lock import MasterUpdateBusyError, acquire_master_runtime_lock
from backend.core.secure_files import atomic_write_private_text
from backend.core.logging_helpers import human_log as _log, _redact_text

SERVICE = "BacktestsV8"


def configure_loop_output():
    """Use line-buffered Python output even when the runner writes to a log file."""
    if sys.argv[-1:] == ['--loop-ready']:
        for stream in (sys.stdout, sys.stderr):
            if hasattr(stream, 'reconfigure'):
                stream.reconfigure(line_buffering=True, write_through=True)


def _progress(message):
    """Publish a visible lifecycle event before waiting for native output."""
    sys.stderr.write(f"[Loop backtest] {message}\n")
    sys.stderr.flush()


def main(argv: list[str] | None = None, *, runtime: str = "v8") -> int:
    """Run one PB8 CLI backtest and atomically publish its return code."""
    if runtime not in {"v8", "v9"}:
        raise ValueError("Unsupported backtest runtime")
    arguments = list(sys.argv[1:] if argv is None else argv)
    loop_ready = len(arguments) == 8 and arguments[-1] == "--loop-ready"
    if loop_ready:
        arguments.pop()
    if len(arguments) != 7 or arguments[0] != "backtest":
        raise SystemExit("usage: backend/pb8/pb8_backtest_runner.py backtest STATE OWNERSHIP READY CLI PB8_DIR CONFIG")
    _operation, state_path, ownership_path, ready_path, cli_path, pb8_dir, config_path = arguments
    started_at = time.time()
    runner_start = time.monotonic()
    native_start = None
    native_seconds = None
    returncode = 1
    error = ""
    try:
        ownership = {"pid": os.getpid(), "create_time": psutil.Process(os.getpid()).create_time(),
                     **capture_identity_fields(os.getpid())}
        atomic_write_private_text(Path(ownership_path), json.dumps(ownership, indent=4) + "\n")
        pbgui_dir = Path(__file__).resolve().parents[2]
        invalid_marker = pbgui_dir / "data" / "locks" / f"pb{runtime[1:]}-runtime-invalid"
        if invalid_marker.exists() or invalid_marker.is_symlink():
            raise RuntimeError("PB8 installation or update is incomplete")
        try:
            runtime_lease = acquire_master_runtime_lock(pbgui_dir)
        except MasterUpdateBusyError as exc:
            raise RuntimeError(str(exc)) from exc
        previous_argv = sys.argv[:]
        try:
            if invalid_marker.exists() or invalid_marker.is_symlink():
                raise RuntimeError("PB8 installation or update is incomplete")
            # The detached runner now owns the PID and shared runtime lease.
            # Loop siblings may import concurrently. Later errors still go
            # through the same durable runner state and captured stderr.
            if loop_ready:
                _progress(f"PB{runtime[1:]} runner ready, loading backtest module")
                atomic_write_private_text(Path(ready_path), f"{os.getpid()}\n")
            sys.argv = [cli_path, config_path]
            if runtime == "v9":
                from backend.pb9.pb9_backtest_runtime import prepare_native_import
                prepare_native_import(Path(pb8_dir), Path(config_path))
                sys.argv.extend(["--skip-rust-compile", "--fail-on-stale-rust"])
            backtest_module = importlib.import_module("backtest")
            if not loop_ready:
                atomic_write_private_text(Path(ready_path), f"{os.getpid()}\n")
        finally:
            runtime_lease.release()
        if loop_ready:
            _progress(f"Starting native backtest after {time.monotonic() - runner_start:.3f}s")
            native_start = time.monotonic()
        try:
            try:
                if runtime == 'v9':
                    from backend.pb9.pb9_backtest_retry import run_backtest
                    result = asyncio.run(run_backtest(backtest_module))
                else:
                    result = asyncio.run(backtest_module.main())
                returncode = int(result) if isinstance(result, int) else 0
            except SystemExit as exc:
                returncode = int(exc.code) if isinstance(exc.code, int) else (0 if exc.code is None else 1)
                if returncode:
                    error = f"SystemExit: {exc.code}"
        finally:
            if native_start is not None:
                native_seconds = round(time.monotonic() - native_start, 4)
            sys.argv = previous_argv
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        detail = _redact_text(traceback.format_exc())
        sys.stderr.write(detail + "\n")
        sys.stderr.flush()
        _log("BacktestsV9" if runtime == "v9" else SERVICE, error, level="ERROR", meta={"traceback": detail})
    if runtime == "v9" and returncode == 0:
        try:
            from backend.pb9.pb9_backtest_runtime import publish_result_source
            publish_result_source(Path(config_path))
        except Exception as exc:
            returncode = 1
            error = f"PB9 source publication failed: {type(exc).__name__}"
    if returncode and not error:
        error = f"PB{runtime[1:]} backtest exited with code {returncode}"
    if error:
        error = _redact_text(error)
        sys.stderr.write(f"[Backtests{runtime.upper()}] [ERROR] {error}\n")
        sys.stderr.flush()
    payload = {
        "started_at": started_at,
        "completed_at": time.time(),
        "returncode": returncode,
    }
    if loop_ready:
        elapsed = round(time.monotonic() - runner_start, 4)
        _progress(f"Finished with code {returncode} after {elapsed:.3f}s")
        _log('PB8Loop', 'Loop backtest timing', level='INFO', meta={
            'queue_id': Path(state_path).name.split('.')[0],
            'runtime': runtime, 'phase': 'runner', 'seconds': elapsed,
            'startup_seconds': round(native_start - runner_start, 4) if native_start is not None else None,
            'backtest_seconds': native_seconds, 'success': returncode == 0,
        })
    if error:
        payload["error"] = error
    atomic_write_private_text(Path(state_path), json.dumps(payload, indent=4) + "\n")
    return returncode


if __name__ == "__main__":
    configure_loop_output()
    raise SystemExit(main())
