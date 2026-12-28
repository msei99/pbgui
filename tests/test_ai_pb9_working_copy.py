"""Native AI config migration is read-only, explicit in results, and fail-closed."""

import copy
import hashlib
import json
import threading
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai.ai_loop_tools import AILoopTools
from backend.pb9.pb9_config import PB9ConfigError


@pytest.fixture
def working_source(tmp_path, monkeypatch):
    """Use the real no-follow migration snapshot with a synthetic native converter."""
    from api import optimize_v9
    from backend.pb9 import pb9_config

    root = tmp_path / "configs"
    path = root / "old" / "optimize.json"
    path.parent.mkdir(parents=True)
    original = {"config_version": "v9.0.0", "bot": {"global": {"strategy": {
        "ema_anchor": {"offset_fraction": 0.01}}}}, "optimize": {"bounds": {}}}
    path.write_text(json.dumps(original))
    path.chmod(0o600)
    converted = copy.deepcopy(original)
    converted["bot"]["global"]["strategy"]["ema_anchor"] = {"offset_base": 0.01}
    service = AICapabilityService(tmp_path / "ai")
    calls = []
    stop = threading.Event()

    def get_config(*_args, **_kwargs):
        """Match the typed native failure wrapped by the common optimizer API."""
        raise HTTPException(422, "native_config_rejected") from PB9ConfigError("native_config_rejected")

    def migrate(bundle, *_args, **kwargs):
        """Convert a detached snapshot without acknowledging risk or writing a config."""
        calls.append((copy.deepcopy(bundle), kwargs))
        return {"migration": {"status": "ready", "config": copy.deepcopy(converted), "report": {
            "source_version": "v9.0.0", "target_version": "v9.0.0", "mode": "best_effort",
            "changes": [], "warnings": ["Re-backtest the additive conversion"], "decisions": {},
            "requires_rebacktest": True, "requires_fresh_optimization": True}}}

    def prepare(value):
        """Require the converted fields before any working copy can leave native validation."""
        assert value == converted
        return copy.deepcopy(value)

    engine = SimpleNamespace(
        get_config=get_config, _validate_name=service._name, _configs_dir=lambda: root,
        _config_file=lambda name: root / name / "optimize.json", _config_lock=nullcontext,
        native=SimpleNamespace(options=lambda: ("/native", "/python", {}),
                               stop_flag=lambda: stop, prepare=prepare),
    )
    monkeypatch.setattr(optimize_v9, "engine", engine)
    monkeypatch.setattr(pb9_config, "migrate_pb8_config_to_pb9", migrate)
    monkeypatch.setattr(service, "_optimizer_api", lambda _version: engine)
    return SimpleNamespace(service=service, engine=engine, path=path, calls=calls,
                           converted=converted, original=original, stop=stop)


def test_ai_reads_native_migrated_working_copy_without_persisting(working_source):
    """A failed legacy read returns current fields and a report while preserving source bytes."""
    env = working_source
    before = env.path.read_bytes()
    result = env.service._get_optimizer_config({"version": "v9", "name": "old"})
    assert result["config"] == env.converted
    assert result["migration"]["working_copy"] is True
    assert result["migration"]["original_unchanged"] is True
    assert result["migration"]["report"]["requires_rebacktest"] is True
    assert result["migration"]["report"]["requires_fresh_optimization"] is True
    assert result["migration"]["report"]["warnings"]
    assert env.calls[0][0] == {"config": env.original, "files": {}}
    assert "migration_options" not in env.calls[0][0]
    assert env.calls[0][1]["cancel_event"] is env.stop
    assert env.path.read_bytes() == before
    assert list(env.path.parent.iterdir()) == [env.path]
    assert not env.service.proposals


def test_current_config_keeps_normal_read_without_conversion(working_source):
    """A current source is returned unchanged and never sent through the converter."""
    env = working_source
    env.engine.get_config = lambda *_a, **_kw: {"config": copy.deepcopy(env.converted)}
    result = env.service._get_optimizer_config({"version": "v9", "name": "old"})
    assert result["config"] == env.converted
    assert "migration" not in result
    assert not env.calls


def test_legacy_generation_never_uses_native_pb9_migration(working_source):
    """An explicitly requested PB8 read cannot be redirected into the PB9 converter."""
    env = working_source
    with pytest.raises(HTTPException):
        env.service._get_optimizer_config({"version": "v8", "name": "old"})
    assert not env.calls


@pytest.mark.parametrize("parent", [False, True])
def test_migration_rejects_symlinked_saved_sources(working_source, tmp_path, parent):
    """The recovery path retains the same no-follow filesystem boundary as explicit migration."""
    env = working_source
    original = env.path.read_bytes()
    if parent:
        moved = env.path.parent.with_name("moved")
        env.path.parent.rename(moved)
        env.path.parent.symlink_to(moved, target_is_directory=True)
    else:
        other = tmp_path / "outside.json"
        other.write_bytes(original)
        env.path.unlink()
        env.path.symlink_to(other)
    with pytest.raises(HTTPException):
        env.service._get_optimizer_config({"version": "v9", "name": "old"})
    assert not env.calls


def test_migration_warnings_do_not_expose_host_paths(working_source, monkeypatch):
    """Native warnings stay actionable without leaking temporary or operator filesystem paths."""
    from backend.pb9 import pb9_config
    env = working_source
    converter = pb9_config.migrate_pb8_config_to_pb9

    def warning(*args, **kwargs):
        """Attach an adversarial native diagnostic without altering the source."""
        value = converter(*args, **kwargs)
        value["migration"]["report"]["warnings"].append("Failed at /private/operator/config.json")
        return value

    monkeypatch.setattr(pb9_config, "migrate_pb8_config_to_pb9", warning)
    result = env.service._get_optimizer_config({"version": "v9", "name": "old"})
    assert "/private/operator" not in json.dumps(result)
    assert result["migration"]["report"]["changes"][0]["path"].startswith("bot.")


@pytest.mark.parametrize("code", ["helper_cancelled", "runtime_not_detected", "external_reference_rejected"])
def test_unrelated_failures_do_not_trigger_migration(working_source, code):
    """Cancellation, runtime and input-boundary failures retain their existing error type."""
    env = working_source

    def fail(*_a, **_kw):
        """Raise the actual typed cause instead of an untrusted error string."""
        raise HTTPException(422, code) from PB9ConfigError(code)

    env.engine.get_config = fail
    with pytest.raises(HTTPException):
        env.service._get_optimizer_config({"version": "v9", "name": "old"})
    assert not env.calls


def test_plain_error_text_cannot_authorize_native_migration(working_source):
    """Only a genuine native rejection may select migration, never matching message text."""
    env = working_source

    def fail(*_a, **_kw):
        """Simulate a different backend returning similar text."""
        raise HTTPException(422, "native_config_rejected")

    env.engine.get_config = fail
    with pytest.raises(HTTPException):
        env.service._get_optimizer_config({"version": "v9", "name": "old"})
    assert not env.calls


def test_required_migration_choice_is_not_guessed(working_source, monkeypatch):
    """A converter's blocked decision does not expose a config or create approvals/jobs."""
    env = working_source
    monkeypatch.setattr("backend.pb9.pb9_config.migrate_pb8_config_to_pb9", lambda *_a, **_kw: {
        "migration": {"status": "blocked", "required_decisions": ["realized_loss_memory"]}})
    before = env.path.read_bytes()
    with pytest.raises(AICapabilityError, match="Migrate"):
        env.service._get_optimizer_config({"version": "v9", "name": "old"})
    assert env.path.read_bytes() == before
    assert not env.service.proposals


@pytest.mark.parametrize('stage', ['snapshot', 'converter'])
def test_current_invalid_config_retains_original_native_rejection(working_source, monkeypatch, stage):
    """A source the converter cannot migrate retains its real field rejection, not a false migration hint."""
    env = working_source
    rejection = HTTPException(422, 'native_config_rejected')

    def fail(*_args, **_kwargs):
        """Retain the exact original error for identity and diagnostics checks."""
        raise rejection from PB9ConfigError('native_config_rejected')

    env.engine.get_config = fail
    if stage == 'snapshot':
        def unsupported(*_args, **_kwargs):
            """Reject an unsupported source without fabricating a config."""
            raise HTTPException(422, 'Unsupported source schema')
        monkeypatch.setattr('api.pb9_migration.source_snapshot', unsupported)
    else:
        monkeypatch.setattr('backend.pb9.pb9_config.migrate_pb8_config_to_pb9', lambda *_a, **_kw: {
            'migration': {'status': 'blocked', 'message': 'Still invalid'}})
    with pytest.raises(HTTPException) as caught:
        env.service._get_optimizer_config({'version': 'v9', 'name': 'old'})
    assert caught.value is rejection
    assert isinstance(caught.value.__cause__, PB9ConfigError)
    assert caught.value.__cause__.error_codes == ('native_config_rejected',)


@pytest.mark.parametrize('missing', ['source_version', 'target_version', 'mode', 'warnings'])
def test_incomplete_native_report_is_a_typed_protocol_failure(working_source, monkeypatch, missing):
    """Malformed helper evidence never leaks a KeyError or returns an undocumented migration."""
    from backend.pb9 import pb9_config
    env = working_source
    original = pb9_config.migrate_pb8_config_to_pb9

    def incomplete(*args, **kwargs):
        """Omit one required report member while leaving config validation valid."""
        result = original(*args, **kwargs)
        result['migration']['report'].pop(missing)
        return result

    monkeypatch.setattr(pb9_config, 'migrate_pb8_config_to_pb9', incomplete)
    with pytest.raises(PB9ConfigError) as caught:
        env.service._get_optimizer_config({'version': 'v9', 'name': 'old'})
    assert caught.value.error_codes == ('invalid_response',)


def test_converted_config_must_pass_native_optimizer_validation(working_source):
    """Conversion never grants permission to bypass the native optimizer validator."""
    env = working_source

    def reject(_config):
        """Fail after migration to prove the returned copy is validated again."""
        raise PB9ConfigError("native_config_rejected")

    env.engine.native.prepare = reject
    with pytest.raises(PB9ConfigError):
        env.service._get_optimizer_config({"version": "v9", "name": "old"})
    assert env.calls


@pytest.mark.parametrize('response', [None, {}, {'migration': None}, {'migration': {}}, {'migration': {'status': []}},
    {'migration': {'status': 'ready'}}, {'migration': {'status': 'ready', 'config': []}}])
def test_malformed_conversion_envelope_is_a_typed_failure(working_source, monkeypatch, response):
    """An incomplete native result cannot escape as a raw KeyError or be treated as a working copy."""
    monkeypatch.setattr('backend.pb9.pb9_config.migrate_pb8_config_to_pb9', lambda *_a, **_kw: response)
    with pytest.raises(PB9ConfigError) as caught:
        working_source.service._get_optimizer_config({'version': 'v9', 'name': 'old'})
    assert caught.value.error_codes == ('invalid_response',)


def test_native_loop_source_captures_same_working_copy_and_migration(working_source, tmp_path, monkeypatch):
    """A fresh Loop proposal can capture the converted input without saving its source config."""
    env = working_source
    tools = AILoopTools(env.service, runtime="v9")
    store = SimpleNamespace(definition_path=lambda *_: tmp_path / "no-definition")
    monkeypatch.setattr(tools, "_runtime", lambda: SimpleNamespace(_controller=SimpleNamespace(store=store)))
    before = hashlib.sha256(env.path.read_bytes()).hexdigest()
    bundle, source, previous = tools._source("owner", "fresh-loop", "old", None)
    assert bundle == {"config": env.converted, "override_configs": {}}
    assert source["config_migration"]["working_copy"] is True
    assert previous == {}
    assert hashlib.sha256(env.path.read_bytes()).hexdigest() == before
    assert not store.definition_path().exists()
