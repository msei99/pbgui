"""Isolated one-request client for native PB9 templates and inline validation."""

from __future__ import annotations

import json
import hashlib
from contextlib import contextmanager
from contextvars import ContextVar
import math
import os
from pathlib import Path
import re
import selectors
import signal
import subprocess
import sys
import threading
import time

from backend.core.logging_helpers import human_log as _log
from backend.pb9.pb9_runtime import inspect_pb9_runtime
from backend.pb9.pb9_config_helper import DIAGNOSTIC_KINDS, DIAGNOSTIC_STAGES, MAX_VALIDATION_BYTES, RESULT_BATCH_SIZE, INCOMPATIBLE_PB9_MESSAGE, _HelperError, _require_json_value, check_inline_config, check_migration_input, checked_validation_issue


SERVICE = "PB9Config"
_VALIDATION_SCOPE = ContextVar('pb9_validation_scope', default=None)


@contextmanager
def pb9_validation_scope():
    """Reuse at most eight successful optimizer validations in one owned request."""
    cache = {}
    token = _VALIDATION_SCOPE.set(cache)
    try:
        yield
    finally:
        cache.clear()
        _VALIDATION_SCOPE.reset(token)


def _validation_cache_key(status, config):
    """Bind reuse to clean source, inspected runtime and actual environment files."""
    from backend.pb9.pb9_backtest_runtime import source_identity
    try:
        identity = source_identity(Path(status['pb9dir']))
        files = []
        for key in ('pb9venv', 'cli_file', 'rust_file', 'rust_stamp_file'):
            if status.get(key):
                try:
                    stat = Path(status[key]).stat()
                except FileNotFoundError:
                    files.append((key, None))
                else:
                    files.append((key, stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns))
        payload = json.dumps((identity, status, files, config), sort_keys=True, allow_nan=False)
        return hashlib.sha256(payload.encode()).hexdigest()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return None

MAX_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_DOCUMENT_BYTES = 1024 * 1024
_HELPER_PATH = Path(__file__).with_name("pb9_config_helper.py")
_SUPPORTED_PLATFORM = sys.platform.startswith("linux") and hasattr(os, "waitid")
_ENV_KEYS = {"PATH", "HOME", "LANG", "LC_ALL", "LC_CTYPE", "SYSTEMROOT", "WINDIR",
             "TMPDIR", "TMP", "TEMP", "TZ"}
_HELPER_CODES = {"invalid_request", "runtime_identity_mismatch", "native_template_failed",
                 "incompatible_pb9_config", "gpu_policy_unsupported", "runtime_upgrade_required",
                 "helper_output_limit", "invalid_template", "invalid_config", "config_version_mismatch",
                 "external_reference_rejected", "native_config_rejected", "native_validation_failed", "native_metadata_failed", "native_ohlcv_failed",
                 "ohlcv_metadata_missing", "ohlcv_coins_required", "ohlcv_pair_limit", "ohlcv_dataset_override"}


class PB9ConfigError(RuntimeError):
    """Report fixed config failure codes without exposing subprocess data."""

    def __init__(self, code: str):
        """Keep codes available for later authenticated API error mapping."""
        self.error_codes = (code,)
        self.diagnostic = {}
        self.validation_issue = {}
        message = (INCOMPATIBLE_PB9_MESSAGE if code == 'incompatible_pb9_config' else
                   'Update the separate PB9 runtime: PBGui requires the current post-PR #2318 risk layout.'
                   if code == 'runtime_upgrade_required' else
                   'GPU execution does not support this PB9 risk policy. Use the CPU backend; no settings were changed.'
                   if code == 'gpu_policy_unsupported' else "PB9 config request failed: " + code)
        super().__init__(message)


class PB9CancelSignal:
    """A poll-only stop flag whose setter never waits on an Event condition lock.

    The API's process signal handler only stores this boolean. Worker threads
    poll it, so cancellation does not depend on a responsive ASGI event loop.
    """

    def __init__(self):
        """Start with admission and native execution allowed."""
        self._requested = False

    def set(self) -> None:
        """Request cancellation without blocking or allocating synchronization state."""
        self._requested = True

    def is_set(self) -> bool:
        """Return the current cancellation request for bounded transport polling."""
        return self._requested


def _run_helper(status: dict, timeout: float, *, operation: str = "template", config: dict | None = None,
                 cancel_event: threading.Event | PB9CancelSignal | None = None, probe_context=None, progress_callback=None) -> bytes:
    """Own one process group and nonblocking pipes under a single deadline.

    Requires normal SIGCHLD handling: no SIG_IGN or external child reaper.
    Cleanup covers descendants remaining in this group, not detached sessions.
    """
    payload = {
        "operation": operation, "pb9_dir": status["pb9dir"],
        "config_schema": status["config_schema"], "package_version": status["package_version"],
    }
    if operation in {"validate", "validate_live", "validate_backtest", "validate_optimize", "optimize_cloud_plan", "optimize_effective", "result_config", "result_configs", "migrate_v8", "ohlcv_preflight", "ohlcv_start_dates"}:
        payload["config"] = config
    if operation in {"ohlcv_preflight", "ohlcv_start_dates", "market_identifiers"}:
        payload.update(probe_context or {})
    request = json.dumps(payload, allow_nan=False).encode("utf-8")
    if len(request) > (MAX_VALIDATION_BYTES if operation in {"validate", "validate_live", "validate_backtest", "validate_optimize", "optimize_cloud_plan", "optimize_effective", "result_config", "result_configs", "migrate_v8", "ohlcv_preflight", "ohlcv_start_dates", "market_identifiers"} else 16384):
        raise PB9ConfigError("invalid_request")
    env = {key: value for key, value in os.environ.items() if key.upper() in _ENV_KEYS}
    env["PATH"] = os.pathsep.join((str(Path(status["pb9venv"]).parent), os.defpath))
    output = bytearray()
    if cancel_event is not None and cancel_event.is_set():
        raise PB9ConfigError("helper_cancelled")
    proc = subprocess.Popen(
        [status["pb9venv"], "-I", "-B", str(_HELPER_PATH)], cwd=status["pb9dir"], env=env,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE if progress_callback else subprocess.DEVNULL, bufsize=0,
        start_new_session=True,
    )
    selector = None
    deadline = time.monotonic() + timeout

    def stop_group() -> None:
        """Signal the owned group while its leader is still unreaped, preventing PID reuse."""
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass  # The group can disappear naturally before cleanup.

    def exited_without_reaping() -> bool:
        """Observe exit without releasing the leader PID before group cleanup."""
        return os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None

    try:
        selector = selectors.DefaultSelector()
        os.set_blocking(proc.stdin.fileno(), False)
        os.set_blocking(proc.stdout.fileno(), False)
        selector.register(proc.stdin, selectors.EVENT_WRITE, "input")
        selector.register(proc.stdout, selectors.EVENT_READ, "output")
        progress_buffer = bytearray()
        progress_size = 0
        if progress_callback:
            os.set_blocking(proc.stderr.fileno(), False)
            selector.register(proc.stderr, selectors.EVENT_READ, "progress")
        remaining_input = memoryview(request)
        group_stopped = False
        while selector.get_map():
            if cancel_event is not None and cancel_event.is_set():
                raise PB9ConfigError("helper_cancelled")
            remaining_time = deadline - time.monotonic()
            if remaining_time <= 0:
                raise PB9ConfigError("helper_timeout")
            if not group_stopped and exited_without_reaping():
                # A successful leader may leave descendants holding its pipe.
                stop_group()
                group_stopped = True
            for key, _events in selector.select(min(remaining_time, 0.05)):
                try:
                    if key.data == "input":
                        count = os.write(key.fd, remaining_input)
                        remaining_input = remaining_input[count:]
                        if not remaining_input:
                            selector.unregister(key.fileobj)
                            key.fileobj.close()
                    else:
                        chunk = os.read(key.fd, 65536)
                        if not chunk:
                            selector.unregister(key.fileobj)
                            key.fileobj.close()
                        elif key.data == "progress":
                            progress_size += len(chunk)
                            if progress_size > 32 * 1024 * 1024:
                                raise PB9ConfigError("helper_output_limit")
                            progress_buffer.extend(chunk)
                            while b'\n' in progress_buffer:
                                line, _, tail = progress_buffer.partition(b'\n')
                                progress_buffer[:] = tail
                                if line.startswith(b'PBGUI_OHLCV_START_PROGRESS ') and len(line) <= 16384:
                                    progress_callback(line.decode('utf-8', errors='replace'))
                            if len(progress_buffer) > 16384:
                                progress_buffer.clear()
                        elif len(output) + len(chunk) > MAX_RESPONSE_BYTES:
                            raise PB9ConfigError("helper_output_limit")
                        else:
                            output.extend(chunk)
                except BlockingIOError:
                    continue
        while not exited_without_reaping():
            if cancel_event is not None and cancel_event.is_set():
                raise PB9ConfigError("helper_cancelled")
            remaining_time = deadline - time.monotonic()
            if remaining_time <= 0:
                raise PB9ConfigError("helper_timeout")
            time.sleep(min(remaining_time, 0.01))
    finally:
        try:
            # Never poll/wait before this: an unreaped leader reserves the PGID.
            stop_group()
        finally:
            if selector is not None:
                selector.close()
            proc.stdin.close()
            proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()
            proc.wait()
    if proc.returncode != 0:
        raise PB9ConfigError("helper_failed")
    return bytes(output)


def _checked_response(raw: bytes, status: dict, *, operation: str = "template") -> dict:
    """Bind the native result to the selected source and static schema identity."""
    try:
        def reject_constant(_value):
            """The protocol permits strict JSON only, even on unexpected responses."""
            raise ValueError("nonfinite JSON constant")

        response = json.loads(raw, parse_constant=reject_constant)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise PB9ConfigError("invalid_response") from exc
    if not isinstance(response, dict) or not isinstance(response.get("ok"), bool):
        raise PB9ConfigError("invalid_response")
    if not response["ok"]:
        code = response.get("error_code")
        error = PB9ConfigError(code if isinstance(code, str) and code in _HELPER_CODES else "helper_failed")
        if code == 'native_config_rejected':
            error.validation_issue = checked_validation_issue(response.get('validation_issue'))
        diagnostic = response.get('diagnostic')
        if isinstance(diagnostic, dict):
            stage, kind = diagnostic.get('stage'), diagnostic.get('kind')
            if isinstance(stage, str) and stage in DIAGNOSTIC_STAGES and isinstance(kind, str) and kind in DIAGNOSTIC_KINDS:
                error.diagnostic = {'stage': stage, 'kind': kind}
        raise error
    result = response.get("result")
    if not isinstance(result, dict):
        raise PB9ConfigError("invalid_response")
    if operation == "template" and not isinstance(result.get("config"), dict):
        raise PB9ConfigError("invalid_response")
    if operation in {"validate", "validate_live", "validate_backtest", "validate_optimize", "optimize_cloud_plan", "optimize_effective", "result_config", "result_configs"} and result.get("valid") is not True:
        raise PB9ConfigError("invalid_response")
    src = (Path(status["pb9dir"]) / "src").resolve()
    module_keys = ("schema_module_file", "version_module_file")
    if operation in {"validate", "validate_live", "validate_backtest", "validate_optimize", "optimize_cloud_plan", "optimize_effective", "result_config", "result_configs"}:
        module_keys += ("load_module_file",)
    elif operation == "migrate_v8":
        module_keys += ("converter_module_file",)
    elif operation in {"metadata", "optimize_metadata"}:
        module_keys += ("registry_module_file", "strategy_module_file")
    elif operation == "market_identifiers":
        module_keys += ("resolver_module_file",)
    if operation in {"result_config", "result_configs"}:
        module_keys += ("result_records_module_file",)
    for key in module_keys:
        value = result.get(key)
        if not isinstance(value, str) or not Path(value).is_absolute() or not Path(value).resolve().is_relative_to(src):
            raise PB9ConfigError("runtime_identity_mismatch")
    if (result.get("config_schema") != status["config_schema"]
            or result.get("package_version") != status["package_version"]
            or operation == "template" and result["config"].get("config_version") != status["config_schema"]):
        raise PB9ConfigError("runtime_identity_mismatch")
    source = {
        "repo_dir": status["pb9dir"], "config_schema": status["config_schema"],
        "package_version": status["package_version"], "commit": status["commit"],
        "commit_available": status["commit_available"],
        "schema_module_file": result["schema_module_file"],
        "version_module_file": result["version_module_file"],
    }
    if operation == "market_identifiers":
        catalog = result.get('market_catalog')
        if (not isinstance(catalog,dict) or catalog.get('contract_version') != 1
                or not isinstance(catalog.get('symbols'),list) or len(catalog['symbols']) > 20000
                or any(not isinstance(value,str) or not value for value in catalog['symbols'])
                or not isinstance(catalog.get('catalog'),list) or len(catalog['catalog']) > 20000
                or any(not isinstance(row,dict) or not isinstance(row.get('config_id'),str)
                       or not isinstance(row.get('display'),str) or not isinstance(row.get('coin'),str)
                       or not isinstance(row.get('resolutions'),list) for row in catalog['catalog'])
                or not isinstance(catalog.get('statuses'),dict) or len(catalog['statuses']) > 1000
                or not isinstance(catalog.get('exchanges'),list)):
            raise PB9ConfigError('invalid_response')
        return {'market_catalog':catalog,'source':source}
    if operation in {"ohlcv_preflight", "ohlcv_start_dates"}:
        if not isinstance(result.get("summary"), dict) or not isinstance(result.get("request"), dict):
            raise PB9ConfigError("invalid_response")
        return {"report": {key: value for key, value in result.items() if key not in {"config_schema", "package_version", "schema_module_file", "version_module_file"}}, "source": source}
    if operation in {"validate", "validate_live", "validate_backtest", "validate_optimize", "optimize_cloud_plan", "optimize_effective", "result_config", "result_configs"}:
        source["load_module_file"] = result["load_module_file"]
        if operation == 'result_configs':
            configs = result.get('configs')
            if not isinstance(configs,list) or not 1<=len(configs)<=RESULT_BATCH_SIZE:
                raise PB9ConfigError('invalid_response')
            for config in configs:
                check_inline_config(config,status['config_schema'],allow_inline_overrides=True)
            source['result_records_module_file'] = result['result_records_module_file']
            return {'configs':configs,'source':source}
        if operation == 'result_config':
            config = result.get('config')
            check_inline_config(config, status['config_schema'], allow_inline_overrides=True)
            source['result_records_module_file'] = result['result_records_module_file']
            return {'config': config, 'source': source}
        if operation == 'optimize_effective':
            effective=result.get('effective')
            if not isinstance(effective,dict) or effective.get('config_version')!=status['config_schema']:
                raise PB9ConfigError('invalid_response')
            _require_json_value(effective)
            return {'effective':effective,'source':source}
        if operation == 'optimize_cloud_plan':
            plans = result.get('data_plans')
            if (not isinstance(plans,list) or not 1 <= len(plans) <= 256
                    or any(not isinstance(plan,dict) or not isinstance(plan.get('backtest'),dict)
                           or not isinstance(plan.get('live'),dict) or type(plan.get('warmup_minutes')) is not int
                           or plan['warmup_minutes'] < 0 for plan in plans)):
                raise PB9ConfigError('invalid_response')
            check_inline_config(result.get('config'), status['config_schema'])
            return {'config':result['config'], 'data_plans':plans, 'source':source}
        return {"valid": True, "source": source}
    if operation == "migrate_v8":
        migration = result.get('migration')
        if not isinstance(migration, dict) or migration.get('status') not in {'ready', 'blocked'}:
            raise PB9ConfigError('invalid_response')
        if migration['status'] == 'ready':
            check_inline_config(migration.get('config'), status['config_schema'], allow_inline_overrides=True)
            if not isinstance(migration.get('report'), dict):
                raise PB9ConfigError('invalid_response')
        elif not isinstance(migration.get('message'), str):
            raise PB9ConfigError('invalid_response')
        source['converter_module_file'] = result['converter_module_file']
        return {'migration': migration, 'source': source}
    if operation in {"metadata", "optimize_metadata"}:
        metadata = result.get("metadata")
        if (not isinstance(metadata, dict) or metadata.get("contract_version") != 1
                or not isinstance(metadata.get("template"), dict)
                or metadata["template"].get("config_version") != status["config_schema"]
                or not isinstance(metadata.get("prototype"), dict)
                or metadata["prototype"].get("config_version") != status["config_schema"]
                or not isinstance(metadata.get("fields"), list)
                or len(metadata["fields"]) > 10000):
            raise PB9ConfigError("invalid_response")
        kinds = metadata.get("strategies")
        if (not isinstance(kinds, list) or not kinds
                or any(not isinstance(kind, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", kind) for kind in kinds)
                or len(kinds) != len(set(kinds))
                or not isinstance(metadata.get("strategy_specs"), dict)
                or set(metadata["strategy_specs"]) != set(kinds)
                or not isinstance(metadata.get("strategy_defaults"), dict)):
            raise PB9ConfigError("invalid_response")
        for field in metadata["fields"]:
            if (not isinstance(field, dict) or not isinstance(field.get("path"), list) or not field["path"]
                    or any(not isinstance(part, str) or not part for part in field["path"])
                    or not isinstance(field.get("types"), list) or not field["types"]
                    or any(not isinstance(kind, str) or kind not in {"boolean", "integer", "float", "string", "array", "object"} for kind in field["types"])
                    or type(field.get("nullable")) is not bool):
                raise PB9ConfigError("invalid_response")
        catalog = metadata.get('exchange_options')
        if (not isinstance(catalog, dict) or set(catalog) != {'live','backtest','optimize','suite'}
                or any(not isinstance(values,list) or not values or len(values)>64
                       or any(not isinstance(value,str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}',value) for value in values)
                       or len(set(values))!=len(values) for values in catalog.values())):
            raise PB9ConfigError('invalid_response')
        rust_file = result.get("rust_module_file")
        environment = Path(status["pb9venv"]).absolute().parent.parent.resolve()
        if not isinstance(rust_file, str) or not Path(rust_file).is_absolute() or not Path(rust_file).resolve().is_relative_to(environment):
            raise PB9ConfigError("runtime_identity_mismatch")
        source.update({key: result[key] for key in ("registry_module_file", "strategy_module_file", "rust_module_file")})
        source["rust_source_agreement"] = "not_checked"
        _require_json_value(metadata)
        if operation == 'optimize_metadata':
            if (not isinstance(metadata.get('all_bounds'), dict) or not isinstance(metadata.get('backend_contract'), dict)
                    or not isinstance(metadata.get('scoring'), dict) or not isinstance(metadata.get('limits'), dict)):
                raise PB9ConfigError('invalid_response')
            return {**metadata, 'source':source}
        return {key: metadata[key] for key in ("contract_version", "template", "prototype", "fields", "strategies", "strategy_specs", "strategy_defaults", "exchange_options")} | {"source": source}
    return {"config": result["config"], "source": source}


def load_pb9_template(pb9dir: str | Path | None, pb9venv: str | Path | None,
                      other_slots: dict | None = None, *, timeout: float = 60,
                      cancel_event: threading.Event | PB9CancelSignal | None = None) -> dict:
    """Load one native authored template, without preparation, validation or saving.

    No INI, PB8 client, persistent process or cache is used. The synchronous call
    owns its Linux process group and pipes until cleanup. A future API binding must
    offload this call and register in-flight ownership with shutdown handling.
    Commit metadata describes the inspected declarations, not full-tree cleanliness.
    """
    return _config_operation("template", pb9dir, pb9venv, other_slots, timeout=timeout, cancel_event=cancel_event)


def get_pb9_editor_metadata(pb9dir, pb9venv, other_slots=None, *, timeout=60, cancel_event=None) -> dict:
    """Read the selected native field registry, strategy contracts and defaults."""
    return _config_operation("metadata", pb9dir, pb9venv, other_slots, timeout=timeout, cancel_event=cancel_event)


def validate_pb9_live_config(config, pb9dir, pb9venv, other_slots=None, *, timeout=60, cancel_event=None) -> dict:
    """Validate native live source with inline overrides, never compile or launch it."""
    return _config_operation("validate_live", pb9dir, pb9venv, other_slots, timeout=timeout,
                             config=config, cancel_event=cancel_event)


def validate_pb9_backtest_config(config, pb9dir, pb9venv, other_slots=None, *, timeout=60, cancel_event=None):
    """Check native backtest source with inline overrides without changing its sparse form."""
    return _config_operation("validate_backtest", pb9dir, pb9venv, other_slots, timeout=timeout,
                             config=config, cancel_event=cancel_event)


def get_pb9_optimize_metadata(pb9dir, pb9venv, other_slots=None, *, timeout=60, cancel_event=None):
    """Read native optimizer contracts through the existing isolated helper."""
    return _config_operation('optimize_metadata', pb9dir, pb9venv, other_slots, timeout=timeout,
                             cancel_event=cancel_event)


def validate_pb9_optimize_config(config, pb9dir, pb9venv, other_slots=None, *, timeout=60, cancel_event=None):
    """Check native search bounds and config acceptance without executing optimization."""
    return _config_operation('validate_optimize', pb9dir, pb9venv, other_slots, timeout=timeout,
                             config=config, cancel_event=cancel_event)


def validate_pb9_config(config: dict, pb9dir: str | Path | None, pb9venv: str | Path | None,
                        other_slots: dict | None = None, *, timeout: float = 60,
                        cancel_event: threading.Event | PB9CancelSignal | None = None) -> dict:
    """Validate supported inline native source, retaining the caller's original dict.

    GUI/internal metadata, file-backed coins/overrides and symbolmap-dependent
    coin_sources are intentionally unsupported. Native preparation is used only
    to check acceptance; its expanded result is discarded. No file load/save,
    version migration or runtime compilation is requested.
    """
    return _config_operation("validate", pb9dir, pb9venv, other_slots, timeout=timeout, config=config,
                             cancel_event=cancel_event)


def validate_pb9_document(document: dict, pb9dir: str | Path | None, pb9venv: str | Path | None,
                          other_slots: dict | None = None, *, timeout: float = 60,
                          cancel_event: threading.Event | PB9CancelSignal | None = None,
                          validation_target: str = "config") -> dict:
    """Validate an authored snapshot, keeping root GUI metadata out of native code.

    Return separate ``config``, ``pbgui`` and inspected ``source`` fields. Missing
    root ``pbgui`` remains None; a present value must be a strict JSON object.
    The strict JSON snapshot is independent of caller-owned nested objects, and
    native preparation never replaces it with hydrated defaults. This is an
    in-memory boundary only: no loading, saving, migration or metadata rewriting.
    The explicit ``result`` target instead extracts authored config through the
    selected native result reader before canonical validation, without hydrating
    defaults into the returned source. GUI metadata remains separate.
    Source identity is reported separately, never trusted from GUI metadata.
    The document limit counts ASCII-escaped JSON bytes. The separate helper
    request cap also includes runtime identity, so near-limit native payloads can
    still fail with ``invalid_request`` after runtime inspection, before launch.
    """
    try:
        if not isinstance(document, dict):
            raise PB9ConfigError("invalid_document")
        _require_json_value(document)
        encoded = json.dumps(document, allow_nan=False).encode("utf-8")
        if len(encoded) > MAX_DOCUMENT_BYTES:
            raise PB9ConfigError("invalid_document")
        snapshot = json.loads(encoded)
        if "pbgui" in snapshot and not isinstance(snapshot["pbgui"], dict):
            raise PB9ConfigError("invalid_document")
    except (ValueError, TypeError, RuntimeError) as exc:
        error = exc if isinstance(exc, PB9ConfigError) else PB9ConfigError("invalid_document")
        _log(SERVICE, "PB9 config document rejected", level="ERROR",
             meta={"operation": "document", "error_codes": list(error.error_codes)})
        if error is exc:
            raise
        raise error from exc
    metadata = snapshot.pop("pbgui", None)
    options = {"cancel_event": cancel_event} if cancel_event is not None else {}
    if validation_target == "result":
        validation = _config_operation("result_config", pb9dir, pb9venv, other_slots,
                                       timeout=timeout, config=snapshot, **options)
        return {"config": validation["config"], "pbgui": metadata, "source": validation["source"]}
    if validation_target not in {"config", "backtest", "optimize"}:
        raise PB9ConfigError("invalid_document")
    validator = {"backtest": validate_pb9_backtest_config, "optimize": validate_pb9_optimize_config}.get(validation_target, validate_pb9_config)
    validation = validator(snapshot, pb9dir, pb9venv, other_slots, timeout=timeout, **options)
    return {"config": snapshot, "pbgui": metadata, "source": validation["source"]}


def validate_pb9_result_documents(documents, pb9dir, pb9venv, other_slots=None, *, timeout=60, cancel_event=None):
    """Validate ordered results in bounded native batches, with no retained helper/cache."""
    if not isinstance(documents,list):
        raise PB9ConfigError('invalid_document')
    if cancel_event is not None:
        if not isinstance(cancel_event,(threading.Event,PB9CancelSignal)):
            raise PB9ConfigError('invalid_request')
        if cancel_event.is_set():
            raise PB9ConfigError('helper_cancelled')
    result, chunk, metadata, size = [], [], [], 0

    def flush():
        """Never publish a partial/misaligned helper response or caller-owned metadata."""
        if not chunk:
            return
        checked = _config_operation('result_configs',pb9dir,pb9venv,other_slots,
            timeout=timeout,config=chunk,cancel_event=cancel_event)
        if len(checked['configs']) != len(chunk):
            raise PB9ConfigError('invalid_response')
        result.extend({'config':config,'pbgui':gui,'source':dict(checked['source'])}
                      for config,gui in zip(checked['configs'],metadata))
        chunk.clear();metadata.clear()

    for document in documents:
        if cancel_event is not None and cancel_event.is_set():
            raise PB9ConfigError('helper_cancelled')
        try:
            if not isinstance(document,dict):
                raise PB9ConfigError('invalid_document')
            _require_json_value(document)
            encoded = json.dumps(document,allow_nan=False).encode('utf-8')
            if len(encoded)>MAX_DOCUMENT_BYTES:
                raise PB9ConfigError('invalid_document')
            snapshot = json.loads(encoded)
            if 'pbgui' in snapshot and not isinstance(snapshot['pbgui'],dict):
                raise PB9ConfigError('invalid_document')
        except (ValueError,TypeError,RuntimeError) as exc:
            _log(SERVICE,'PB9 result batch document rejected',level='ERROR',
                 meta={'operation':'result_configs','error_codes':['invalid_document']})
            raise PB9ConfigError('invalid_document') from exc
        gui = snapshot.pop('pbgui',None)
        item_size = len(json.dumps(snapshot,allow_nan=False).encode('utf-8'))+2
        budget = MAX_VALIDATION_BYTES-8192
        if chunk and (len(chunk)>=RESULT_BATCH_SIZE or size+item_size>budget):
            flush();size=0
        if item_size>budget:
            # Keep the existing single-document envelope behavior at its limit.
            result.append(validate_pb9_document(document,pb9dir,pb9venv,other_slots,
                validation_target='result',timeout=timeout,cancel_event=cancel_event))
        else:
            chunk.append(snapshot);metadata.append(gui);size+=item_size
    flush()
    return result


def _config_operation(operation: str, pb9dir, pb9venv, other_slots, *, timeout: float, config=None, probe_context=None,
                      cancel_event: threading.Event | PB9CancelSignal | None = None) -> dict:
    """Apply shared preflight, isolation and sanitized failure mapping."""
    try:
        if cancel_event is not None:
            if not isinstance(cancel_event, (threading.Event, PB9CancelSignal)):
                raise PB9ConfigError("invalid_request")
            if cancel_event.is_set():
                raise PB9ConfigError("helper_cancelled")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout <= 120 or not math.isfinite(timeout):
            raise PB9ConfigError("invalid_timeout")
        if not _SUPPORTED_PLATFORM:
            raise PB9ConfigError("unsupported_platform")
        validating = operation in {"validate", "validate_live", "validate_backtest", "validate_optimize", "optimize_cloud_plan", "optimize_effective", "result_config", "result_configs"}
        probing = operation in {"ohlcv_preflight", "ohlcv_start_dates"}
        if operation == "migrate_v8":
            check_migration_input(config)
        if operation in {"result_config", "result_configs"}:
            _require_json_value(config)
            if (operation=='result_configs' and (not isinstance(config,list) or not 1<=len(config)<=RESULT_BATCH_SIZE
                    or any(not isinstance(item,dict) for item in config))
                    or operation=='result_config' and not isinstance(config,dict)):
                raise PB9ConfigError("invalid_document")
        elif validating or probing:
            check_inline_config(config, allow_inline_overrides=probing or operation in {"validate_live", "validate_backtest", "validate_optimize", "optimize_cloud_plan", "optimize_effective"})
        status = (inspect_pb9_runtime(pb9dir, pb9venv, other_slots, cancel_event=cancel_event)
                  if cancel_event is not None else inspect_pb9_runtime(pb9dir, pb9venv, other_slots))
        if cancel_event is not None and cancel_event.is_set():
            raise PB9ConfigError("helper_cancelled")
        if not status["detected"]:
            raise PB9ConfigError("runtime_not_detected")
        cache = _VALIDATION_SCOPE.get() if operation == 'validate_optimize' else None
        cache_key = _validation_cache_key(status, config) if cache is not None else None
        if cancel_event is not None and cancel_event.is_set():
            raise PB9ConfigError('helper_cancelled')
        if cache_key is not None and cache_key in cache:
            return json.loads(cache[cache_key])
        if operation == 'market_identifiers':
            raw = _run_helper(status, timeout, operation=operation, cancel_event=cancel_event, probe_context=probe_context)
        elif probing:
            check_inline_config(config, status["config_schema"], allow_inline_overrides=True)
            raw = _run_helper(status, timeout, operation=operation, config=config, cancel_event=cancel_event, probe_context=probe_context)
        elif operation == "migrate_v8":
            raw = _run_helper(status, timeout, operation=operation, config=config, cancel_event=cancel_event)
        elif validating:
            if operation not in {"result_config", "result_configs"}:
                check_inline_config(config, status["config_schema"], allow_inline_overrides=operation in {"validate_live", "validate_backtest", "validate_optimize", "optimize_cloud_plan", "optimize_effective"})
            options = {"cancel_event": cancel_event} if cancel_event is not None else {}
            raw = _run_helper(status, timeout, operation=operation, config=config, **options)
        elif operation in {"metadata", "optimize_metadata"}:
            options = {"cancel_event": cancel_event} if cancel_event is not None else {}
            raw = _run_helper(status, timeout, operation=operation, **options)
        elif cancel_event is not None:
            raw = _run_helper(status, timeout, cancel_event=cancel_event)
        else:
            raw = _run_helper(status, timeout)
        result = _checked_response(raw, status, operation=operation)
        if cache_key is not None and _validation_cache_key(status, config) == cache_key:
            if len(cache) >= 8:
                cache.pop(next(iter(cache)))
            cache[cache_key] = json.dumps(result, allow_nan=False)
        return result
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        error = (exc if isinstance(exc, PB9ConfigError) else
                 PB9ConfigError(str(exc) if isinstance(exc, _HelperError) and str(exc) in _HELPER_CODES else "helper_failed"))
        _log(SERVICE, "PB9 config request failed", level="ERROR",
             meta={"operation": operation, "error_codes": list(error.error_codes), **error.diagnostic})
        if error is exc:
            raise
        raise error from exc


def migrate_pb8_config_to_pb9(bundle, pb9dir, pb9venv, other_slots=None, *, timeout=90, cancel_event=None):
    """Preview an official PB8 migration using the existing isolated PB9 process owner."""
    return _config_operation('migrate_v8', pb9dir, pb9venv, other_slots, timeout=timeout,
                             config=bundle, cancel_event=cancel_event)


def get_pb9_optimize_cloud_plan(config,pb9dir,pb9venv,other_slots=None,*,timeout=60,cancel_event=None):
    """Ask the selected native helper for exact bounds-aware cloud data requirements."""
    return _config_operation('optimize_cloud_plan',pb9dir,pb9venv,other_slots,config=config,
        timeout=timeout,cancel_event=cancel_event)


def get_pb9_optimize_effective(config,pb9dir,pb9venv,other_slots=None,*,timeout=60,cancel_event=None):
    """Resolve native policy for resume comparison without rewriting authored source."""
    return _config_operation('optimize_effective',pb9dir,pb9venv,other_slots,config=config,
        timeout=timeout,cancel_event=cancel_event)
