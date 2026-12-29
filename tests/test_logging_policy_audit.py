"""Repository-wide logging policy and embedded remote logger guardrails."""

import ast
import builtins
import os
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
EXCLUDED_PARTS = {".local", ".gitnexus", ".local-work", "tests", "data", "upstream", "vendor", "generated", ".git", ".venv", "venv"}
DOCUMENTED_SCRIPT_DIRS = {
    "scripts": "One-off maintenance and diagnostic scripts are human-facing CLIs.",
    "tools": "Developer audit and comparison tools intentionally report to stdout.",
}
PRINT_ALLOWLIST = {
    "tools/probe_public_performance.py": "Manual Pages CLI reports public provider names, probe states and success.",
    "tools/update_public_trading.py": "Scheduled Pages CLI reports aggregate coverage and snapshot warnings.",
    "backend/pb9/pb9_versions.py": "Standalone version-selection CLI returns validated version metadata as JSON to the installer.",
    "setup/vast_gpu_benchmark/verify_native_pipeline.py": "Explicit offline worker-verification CLI prints a fixed non-secret completion message; synthetic diagnostics stay in its owned temporary directory.",
    "setup/vast_gpu_benchmark/verify_native_preparation.py": "Explicit image-verification CLI prints a fixed completion message after synthetic replay and source/Rust checks, without runtime credentials.",
    "setup/vast_gpu_benchmark/verify_pb8_current.py": "Offline worker-verification CLI emits only source fingerprints and synthetic verification results as JSON from its explicit main entry point.",
    "backend/pb8/pb8_wheels.py": "Offline wheel-build CLI prints its non-secret result for the invoking playbook.",
    "backend/core/pb_wheel_status.py": "Runtime wheel-status CLI prints its non-secret receipt result for the invoking playbook.",
    "tools/code_impact.py": "Offline developer CLI emits the reviewed AST impact inventory as JSON on stdout.",
    "scripts/stress_inventory_cache_init.py": "Temporary-database concurrency stress CLI reports isolated trial results without production data.",
    "backend/support/support_debug_crypto.py": "The operator-only decryption CLI prints a fixed completion message, never report contents or key material.",
    "setup/vast_gpu_benchmark/verify_fresh_population.py": "Offline worker-verification CLI emits its non-secret validation result as JSON.",
    "setup/vast_gpu_benchmark/verify_native_launch.py": "Offline native CPU smoke CLI emits only synthetic verification results as JSON.",
    "setup/vast_gpu_benchmark/verify_native_calibration.py": "Offline image probe reports only its fixed non-secret validation result; it does not run CUDA or a provider.",
    "setup/vast_gpu_benchmark/resolve_local_inception.py": "Isolated resolver returns machine-readable candle metadata to its parent on stdout.",
    "setup/vast_gpu_benchmark/sync_input.py": "Remote input-sync helper returns a JSON manifest on stdout to its caller.",
    "setup/vast_gpu_benchmark/cloud_worker.py": "Remote worker stdout is the machine-readable SSH control protocol.",
    "setup/vast_gpu_benchmark/prepare.py": "Isolated benchmark preparation CLI reports its export path.",
    "setup/vast_gpu_benchmark/export_metric_contract.py": "CLI exports the machine-readable PB8 metric contract.",
    "setup/vast_gpu_benchmark/reproduce_hsl_terminal_balance.py": "Disposable GPU reproduction CLI emits synthetic candidate results as JSON.",
    "setup/vast_gpu_benchmark/probe_hsl_terminal_balance.py": "Disposable CUDA boundary probe emits non-secret synthetic results as JSON.",
    "setup/vast_gpu_benchmark/verify_hsl_terminal_balance.py": "Offline artifact verification CLI reports its comparison result.",
    "setup/vast_gpu_benchmark/store_pull_key.py": "Credential storage CLI reports completion without secrets.",
    "backend/pb7/pb7_guard.py": "PB7 guard is a human-facing install/update safety CLI.",
    "backend/services/starter.py": "Starter is the human-facing service-control CLI.",
    "backend/market/reprocess_tradfi_splits.py": "Maintenance CLI prints progress and its final report.",
    "setup/installer/cli.py": "Installer CLI output is its user interface.",
    "setup/installer/web.py": "Installer subprocess output is forwarded to its transcript.",
    "backend/services/task_worker.py": "Worker stdout is a machine-readable parent-process protocol.",
    "scripts/audit_hip3_missing_minutes.py": "Read-only data coverage audit CLI.",
    "scripts/bench_aws_l2book.py": "Download benchmark CLI.",
    "scripts/compare_candle_sizes.py": "Storage comparison CLI.",
    "scripts/migrate_jsonl_to_npz.py": "Explicit candle migration CLI.",
    "tools/probe_bybit_data.py": "Public market-data probe CLI.",
    "scripts/restore_mig_to_npz.py": "Explicit candle restore CLI.",
    "scripts/test_binance_compare.py": "Public market-data comparison CLI.",
    "scripts/test_binance_ohlcv.py": "Public OHLCV probe CLI.",
    "scripts/test_tiingo_1m_history.py": "TradFi history probe CLI.",
    "tools/_tmp_bybit_no_symbol_test.py": "Temporary exchange diagnostic CLI.",
    "tools/backfill_executions.py": "Explicit execution backfill CLI.",
    "tools/binance_income_history_depth.py": "Exchange history-depth probe CLI.",
    "tools/binance_trade_history_depth.py": "Exchange history-depth probe CLI.",
    "tools/bitget_ledger_history_depth.py": "Exchange history-depth probe CLI.",
    "tools/bitget_trade_history_depth.py": "Exchange history-depth probe CLI.",
    "tools/bybit_trade_history_depth.py": "Exchange history-depth probe CLI.",
    "tools/compare_bitget_exec_fetch_old_vs_new.py": "Execution comparison CLI.",
    "tools/gateio_trade_history_depth.py": "Exchange history-depth probe CLI.",
    "tools/pb7_audit_metrics_limits.py": "PB7 schema audit CLI.",
    "tools/run_pb7_compare.py": "PB7 calculation comparison CLI.",
    "tools/strategy_explorer_parity_smoke.py": "Strategy Explorer parity CLI.",
    "tools/test_advanced_optimizations.py": "Performance benchmark CLI.",
    "tools/test_build_performance.py": "Performance benchmark CLI.",
    "tools/test_final_comparison.py": "Performance comparison CLI.",
    "tools/test_l2book_optimizations.py": "Performance benchmark CLI.",
    "tools/test_orjson_bytes.py": "Parser benchmark CLI.",
    "tools/test_orjson_float_accuracy.py": "Parser accuracy CLI.",
    "tools/test_regex_accuracy.py": "Parser accuracy CLI.",
    "tools/verify_executions_db_vs_exchange.py": "Read-only execution verification CLI.",
}
APPEND_ALLOWLIST = {
    "setup/vast_gpu_benchmark/verify_native_pipeline.py": "Synthetic native diagnostics fixture appends only to native.log inside its owned TemporaryDirectory; never a production log sink.",
    "backend/vast/vast_job_runner.py": "Advisory per-role process lock, not a log sink.",
    "setup/vast_gpu_benchmark/cloud_worker.py": "Worker lock and dedicated optimizer subprocess transcript.",
    "setup/vast_gpu_benchmark/rental.py": "Advisory rental ownership lock, not a log sink.",
    "setup/vast_gpu_benchmark/cleanup.py": "Advisory cleanup ownership lock, not a log sink.",
    "backend/services/PBApiServer.py": "Managed API console transcript.",
    "backend/core/file_lock.py": "Advisory lock file, not a log sink.",
    "backend/core/logging_helpers.py": "Central logging fallback and lock implementation.",
    "backend/market/hyperliquid_best_1m.py": "Pipeline advisory lock file, not a log sink.",
    "backend/market/market_data_sources.py": "Pipeline advisory lock file, not a log sink.",
    "backend/services/task_worker_ownership.py": "Resident worker lifetime lock file, not a log sink.",
    "backend/services/PBRun.py": "Dedicated bot stderr transcript.",
    "backend/vps/vps_manager_core.py": "User-visible VPS task transcripts.",
    "backend/services/task_worker.py": "Dedicated worker protocol/task transcript.",
    "api/optimize_v7.py": "Dedicated optimization job transcript.",
    "api/ohlcv_preload_worker.py": "Detached child owns one canonical managed preload descriptor.",
}
LOGGING_CALL_ALLOWLIST = {
    "backend/services/PBApiServer.py": "Bridges third-party logger records into human_log.",
}
HUMAN_LOG_SERVICE_MODULES = {
    "backend/database/Database.py", "backend/market/Exchange.py", "backend/optimize/ParetoDataLoader.py", "backend/vps/vps_manager_core.py",
    "backend/services/PBRun.py", "backend/services/PBCoinData.py", "backend/services/PBData.py", "backend/market/market_data.py", "backend/market/binance_best_1m.py",
    "backend/market/hyperliquid_aws.py", "backend/market/tradfi_sync.py", "api/live.py",
}
TIER_3_SERVICES = {
    "SupportDebug",
    "PB7Bridge",
    "TaskQueue",
    "AIChat", "AIOpenRouterChat", "AIResearch", "PB8Loop", "PB9Loop", "AILoop", "PB8Config", "PB9Config", "V9Instances", "OptimizerWorkload", "PB9CandleSnapshot",
    "ApiKeyState", "ApiKeys", "ApiLogging", "Auth", "BacktestQueueAPI", "BacktestV9", "OptimizeV9", "QueueFileEvents",
    "BalanceCalc", "BitgetUTA", "Cluster", "CoinDataUI", "Config", "Dashboard", "DbTools",
    "HyperliquidAWS", "LiveSession", "MarketDataAPI", "PB7OhlcvAPI", "PBV7UI",
    "ParetoDataLoader", "ParetoExplorer", "ProfitSweep", "Services", "Status", "Storage", "User", "V7Instances", "V8Instances", "VPSManager",
    "VPSManagerApi", "Vast", "ScenarioChart", "ScenarioWindows", "StrategyExplorer",
}
DEDICATED_SERVICES = {
    "Database", "Exchange", "MarketData", "OptimizeQueueAPI", "PBApiServer",
    "PBCluster", "PBCoinData", "PBData", "PBMonitorAgent", "PBRun", "SSH",
    "TaskWorker", "VPSMonitor", "tradfi_sync",
}


def _production_trees(*, include_documented_scripts=False):
    """Yield parsed production modules while excluding documented script trees."""
    for directory, subdirs, files in os.walk(ROOT, followlinks=False):
        # Prune before traversing: ignored research/runtime trees are not product code.
        subdirs[:] = [name for name in subdirs if name not in EXCLUDED_PARTS and not (Path(directory) == ROOT and name == "pb7")
                      and not (Path(directory) == ROOT and not include_documented_scripts
                               and name in DOCUMENTED_SCRIPT_DIRS)]
        for name in files:
            if not name.endswith('.py'):
                continue
            path = Path(directory) / name
            if path.is_symlink():
                continue
            relative = path.relative_to(ROOT)
            yield relative.as_posix(), ast.parse(path.read_text(encoding="utf-8"), filename=str(relative))


def _call_name(node):
    """Return a dotted call target for direct name and attribute calls."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _call_name(node.value)
        return f"{parent}.{node.attr}" if parent else node.attr
    return ""


def _append_open_calls(tree):
    """Yield append-mode built-in or pathlib open calls."""
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or _call_name(node.func).split(".")[-1] != "open":
            continue
        positional_index = 0 if isinstance(node.func, ast.Attribute) else 1
        mode = node.args[positional_index] if len(node.args) > positional_index else next(
            (keyword.value for keyword in node.keywords if keyword.arg == "mode"), None
        )
        if isinstance(mode, ast.Constant) and isinstance(mode.value, str) and "a" in mode.value and set(mode.value) <= set("abt+"):
            yield node


def _embedded_helper_source():
    """Extract only the standalone helper definitions from the remote command string."""
    module = ast.parse((ROOT / "master" / "async_monitor.py").read_text(encoding="utf-8"))
    assignment = next(
        node for node in module.body
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "INSTANCE_COLLECT_SCRIPT" for target in node.targets)
    )
    command = ast.literal_eval(assignment.value)
    assert command.startswith('python3 -u -c "') and command.endswith('"')
    source = command[len('python3 -u -c "'):-1]
    return source[:source.index("TODAY_START =")]


def test_forbidden_logging_calls_do_not_return():
    """Production code must not revive traceback printing or direct stdlib level calls."""
    violations = []
    levels = {"debug", "info", "warning", "error", "exception", "critical"}
    for relative, tree in _production_trees():
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = _call_name(node.func)
            if name == "traceback.print_exc":
                violations.append(f"{relative}:{node.lineno}: {name}")
            if name.startswith("logging.") and name.rsplit(".", 1)[-1] in levels and relative not in LOGGING_CALL_ALLOWLIST:
                violations.append(f"{relative}:{node.lineno}: {name}")
    assert not violations, "Unapproved logging calls:\n" + "\n".join(violations)


def test_alternative_loggers_and_direct_appenders_do_not_return():
    """Alternative logger modules and new append sinks require explicit ownership review."""
    assert not (ROOT / "Log.py").exists()
    violations = []
    for relative, tree in _production_trees():
        for node in ast.walk(tree):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                names = [alias.name for alias in node.names]
                if getattr(node, "module", None) == "Log" or "Log" in names:
                    violations.append(f"{relative}:{node.lineno}: imports Log.py")
            if isinstance(node, (ast.ClassDef, ast.FunctionDef)) and node.name == "LogHandler":
                violations.append(f"{relative}:{node.lineno}: defines LogHandler")
        if relative not in APPEND_ALLOWLIST:
            violations.extend(f"{relative}:{node.lineno}: append-mode open" for node in _append_open_calls(tree))
    assert not violations, "Unapproved logger or appender:\n" + "\n".join(violations)


def test_pbgui_transcript_writers_use_canonical_log_root():
    """Known PBGui-owned transcript writers must not target legacy state directories."""
    forbidden = {
        "backend/services/task_worker.py": ("data/market_data/_tasks/logs",),
        "backend/vps/vps_manager_core.py": ("data/vpsmanager/hosts/{host}/*.log", "data/vpsmanager/*.log"),
        "api/pb7_ohlcv_tools.py": ('"ohlcv_preload" / "logs"',),
    }
    violations = []
    for relative, patterns in forbidden.items():
        source = (ROOT / relative).read_text(encoding="utf-8")
        violations.extend(f"{relative}: {pattern}" for pattern in patterns if pattern in source)
    assert not violations, "Noncanonical PBGui transcript writer:\n" + "\n".join(violations)


def test_external_pb7_log_paths_remain_external():
    """PB7 native bot logs remain outside PBGui's managed transcript scopes."""
    from backend.core import logging_helpers

    assert logging_helpers.resolve_managed_log_scope(ROOT.parent / "pb7" / "logs" / "bot.log") is None
    source = (ROOT / "master" / "async_logs.py").read_text(encoding="utf-8")
    assert 'pb7dir_value, "logs"' in source


def test_runtime_prints_are_explicitly_allowlisted():
    """Only reviewed CLI, installer, maintenance, and worker protocols may print."""
    violations = []
    for relative, tree in _production_trees(include_documented_scripts=True):
        if relative in PRINT_ALLOWLIST:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and _call_name(node.func) in {"print", "builtins.print"}:
                violations.append(f"{relative}:{node.lineno}")
    assert not violations, "Unapproved runtime print calls:\n" + "\n".join(violations)


def test_human_log_modules_define_service_constants():
    """Requested human_log adopters must expose a stable module SERVICE identity."""
    for relative in HUMAN_LOG_SERVICE_MODULES:
        tree = ast.parse((ROOT / relative).read_text(encoding="utf-8"), filename=relative)
        assignments = {
            target.id
            for node in tree.body if isinstance(node, (ast.Assign, ast.AnnAssign))
            for target in ((node.targets if isinstance(node, ast.Assign) else [node.target]))
            if isinstance(target, ast.Name)
        }
        assert "SERVICE" in assignments, f"{relative} uses human_log without SERVICE"


def test_human_log_modules_use_service_constants_at_call_sites():
    """Reviewed modules must not repeat their own service string in log calls."""
    violations = []
    for relative in HUMAN_LOG_SERVICE_MODULES:
        tree = ast.parse((ROOT / relative).read_text(encoding="utf-8"), filename=relative)
        service_value = next(
            node.value.value
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "SERVICE" for target in node.targets)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
        )
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or _call_name(node.func) not in {"_log", "_human_log"} or not node.args:
                continue
            first = node.args[0]
            if isinstance(first, ast.Constant) and first.value == service_value:
                violations.append(f"{relative}:{node.lineno}: use SERVICE")
    assert not violations, "Repeated service literals:\n" + "\n".join(violations)


def test_tier_ownership_contract_remains_explicit():
    """Tier-3 services stay grouped while daemon and pipeline logs stay dedicated."""
    from backend.core import logging_helpers

    assert set(logging_helpers.LOG_GROUPS) == TIER_3_SERVICES
    assert set(logging_helpers.LOG_GROUPS.values()) == {"PBGui"}
    assert DEDICATED_SERVICES.isdisjoint(logging_helpers.LOG_GROUPS)


def test_logging_monitor_remains_cookie_only():
    """Logging Monitor must not regain token placeholders or authorization injection."""
    backend = (ROOT / "api" / "logging.py").read_text(encoding="utf-8")
    frontend = (ROOT / "frontend" / "logging_monitor.html").read_text(encoding="utf-8")
    for forbidden in ("%%TOKEN%%", "Authorization", "session.token", "pbgui_session"):
        assert forbidden not in backend
        assert forbidden not in frontend


def test_embedded_remote_logger_rotates_and_redacts(tmp_path, monkeypatch):
    """The standalone VPS logger uses PBGDIR, bounded backups, and broad redaction."""
    monkeypatch.setenv("PBGUI_PBGDIR", str(tmp_path))
    namespace = {}
    exec(compile(_embedded_helper_source(), "<vps-monitor-helper>", "exec"), namespace)
    namespace["LOG_MAX_BYTES"] = 256
    secrets = (
        'AuThOrIzAtIoN: Bearer auth-secret {"ToKeN": "json-secret"} '
        "url=https://host/path?api_key=query-secret&ok=1 password='pass-secret' "
        "-----BEGIN PRIVATE KEY-----\npem-secret\n-----END PRIVATE KEY-----"
    )
    for index in range(8):
        namespace["_log"]("VPSMonitor", f"{secrets} record-{index}", level="ERROR")

    log_dir = tmp_path / "data" / "logs"
    files = sorted(log_dir.glob("VPSMonitor.log*"))
    assert (log_dir / "VPSMonitor.log") in files
    assert not (log_dir / "VPSMonitor.log.4").exists()
    content = "".join(path.read_text(encoding="utf-8") for path in files if path.suffix != ".lock")
    for secret in ("auth-secret", "json-secret", "query-secret", "pass-secret", "pem-secret"):
        assert secret not in content
    assert content.count("[REDACTED]") >= 5
    assert "&ok=1" in content


def test_embedded_remote_logger_sanitizes_stderr_fallback(tmp_path, monkeypatch, capsys):
    """Last-resort stderr output must never expose the original exception text secret."""
    monkeypatch.setenv("PBGUI_PBGDIR", str(tmp_path))
    namespace = {}
    exec(compile(_embedded_helper_source(), "<vps-monitor-helper>", "exec"), namespace)
    real_open = builtins.open

    def failing_open(path, *args, **kwargs):
        if str(path).endswith("VPSMonitor.log.lock"):
            raise OSError("password=fallback-exception-secret")
        return real_open(path, *args, **kwargs)

    namespace["open"] = failing_open
    namespace["_log"]("VPSMonitor", "Cookie: fallback-cookie exception token=exception-secret")
    stderr = capsys.readouterr().err
    assert "fallback-cookie" not in stderr
    assert "exception-secret" not in stderr
    assert "fallback-exception-secret" not in stderr
    assert "[REDACTED]" in stderr


def test_embedded_source_is_a_reviewed_protocol_exception():
    """Embedded code remains standalone and avoids importing PBGui logging modules."""
    source = _embedded_helper_source()
    tree = ast.parse(source)
    imports = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
    assert "logging_helpers" not in imports
    assert not any(
        isinstance(node, ast.Call) and _call_name(node.func) in {"print", "builtins.print"}
        for node in ast.walk(tree)
    )


def test_append_detector_distinguishes_archive_members_from_file_modes():
    """A ZIP member name containing 'a' is not an append mode; real appends remain detected."""
    tree = ast.parse("archive.open('candles.npy')\npath.open('ab')\nopen('file', 'a+')")
    assert [node.lineno for node in _append_open_calls(tree)] == [2, 3]


@pytest.mark.parametrize('include_scripts', [False, True])
def test_production_audit_does_not_read_private_or_runtime_trees(tmp_path, monkeypatch, include_scripts):
    """Audit shipped code and explicit CLIs, never local research, runtime or index artifacts."""
    import sys

    for directory in ['.local', '.local-work', '.gitnexus', 'data', 'tests']:
        root = tmp_path / directory
        root.mkdir()
        (root / 'private.py').write_text('This is deliberately not parseable Python')
    (tmp_path / 'active.py').write_text('SERVICE = "Active"')
    (tmp_path / 'tools').mkdir()
    (tmp_path / 'tools' / 'cli.py').write_text('print("CLI")')
    monkeypatch.setattr(sys.modules[__name__], 'ROOT', tmp_path)
    names = {relative for relative, _ in _production_trees(include_documented_scripts=include_scripts)}
    assert names == ({'active.py', 'tools/cli.py'} if include_scripts else {'active.py'})
