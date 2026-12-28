"""Reviewed PB9 migration saves compare legacy source without trying to execute it."""
import asyncio
import copy
import json
from pathlib import Path

import pytest

from backend.ai.ai_capabilities import AICapabilityError
from backend.pb9.pb9_config import PB9ConfigError
from backend.pb9.pb9_config_storage import PB9FileContext
from backend.core.secure_files import atomic_write_private_text
from test_ai_pb9_working_copy import working_source

OWNER, CID = 'a' * 32, 'b' * 32


@pytest.fixture
def migration_save(working_source, monkeypatch):
    """Use real source inspection/review with isolated, strictly checked native writes."""
    env = working_source
    env.original['pbgui'] = {'holdout': {'start_date':'2026-01-01'}, 'execution':'vast'}
    env.path.write_text(json.dumps(env.original))
    env.writes = []
    env.failure = None

    def load(path):
        """Model an old native-rejected source and a subsequently valid saved replacement."""
        if env.failure:
            raise PB9ConfigError(env.failure)
        value = json.loads(Path(path).read_text())
        if 'offset_fraction' in value['bot']['global']['strategy']['ema_anchor']:
            raise PB9ConfigError('native_config_rejected')
        return value

    def prepare(value):
        """Accept the converted native policy only; GUI metadata remains authored."""
        if value.get('bot') != env.converted['bot']:
            raise PB9ConfigError('native_config_rejected')
        return copy.deepcopy(value)

    def save(name, value, **kwargs):
        """Persist only the exact explicitly reviewed test document, never a job or rental."""
        assert name == 'old' and kwargs['create_only'] is False
        assert kwargs['expected_config'] == value
        prepare(value)
        atomic_write_private_text(env.path, json.dumps(value))
        env.writes.append(copy.deepcopy(value))

    env.engine.native.load = load
    env.engine.native.prepare = prepare
    env.engine.native.context = lambda path: PB9FileContext(Path(path).parent, '/native', '/python', {},
                                                           validation_target='optimize', cancel_event=env.stop)
    env.engine.prepare_pb8_config = prepare
    env.engine._save_config_bundle = save
    monkeypatch.setattr(env.service, '_validate_optimizer_config', lambda version, name, value: prepare(value))
    return env


async def _propose(env):
    """Create a native save proposal through the model-facing capability dispatcher."""
    receipt = await env.service.dispatch(OWNER, CID, 'propose_pb9_optimizer_config',
                                        {'name':'old', 'config':copy.deepcopy(env.converted)})
    return next(row for row in await env.service.list_proposals(OWNER, CID)
                if row['proposal_id'] == receipt['proposal_id'])


def test_migrated_working_copy_can_be_reviewed_and_saved_only_after_explicit_approval(migration_save):
    """Native rejection of the old source must not prevent reviewing its valid replacement."""
    env = migration_save
    before = env.path.read_bytes()

    async def scenario():
        """Review stays inert and preserves holdout metadata; a one-use ticket permits the save."""
        item = await _propose(env)
        assert env.path.read_bytes() == before and not env.writes
        changes = item['preview']['changes']
        assert any('offset_fraction' in row['path'] for row in changes)
        with pytest.raises(AICapabilityError, match='review'):
            await env.service.approve(OWNER, item['proposal_id'], item['payload_digest'], CID)
        review = await env.service.reviewed_changes.review(OWNER, item['proposal_id'], CID, item['payload_digest'])
        assert env.path.read_bytes() == before and not env.writes
        result = await env.service.approve(OWNER, item['proposal_id'], item['payload_digest'], CID,
                                           review_token=review['review_token'])
        assert result['status'] == 'executed' and len(env.writes) == 1
        saved = json.loads(env.path.read_text())
        assert saved['bot'] == env.converted['bot']
        assert saved['pbgui'] == env.original['pbgui']
    asyncio.run(scenario())


@pytest.mark.parametrize('when', ['before_review', 'after_review', 'added_override'])
def test_legacy_source_changes_still_invalidate_migration_save(migration_save, when):
    """All original bytes and bundle members remain bound through review and execution."""
    env = migration_save

    async def scenario():
        """An intervening edit must never be overwritten by a previously prepared migration."""
        item = await _propose(env)
        review = (await env.service.reviewed_changes.review(OWNER, item['proposal_id'], CID, item['payload_digest'])
                  if when != 'before_review' else None)
        if when == 'added_override':
            env.path.with_name('BTC.json').write_text('{}')
        else:
            env.path.write_text(env.path.read_text() + '\n')
        with pytest.raises(AICapabilityError, match='changed'):
            if review:
                await env.service.approve(OWNER, item['proposal_id'], item['payload_digest'], CID,
                                         review_token=review['review_token'])
            else:
                await env.service.reviewed_changes.review(OWNER, item['proposal_id'], CID, item['payload_digest'])
        assert not env.writes
    asyncio.run(scenario())


@pytest.mark.parametrize('code', ['helper_timeout', 'helper_cancelled', 'runtime_identity_mismatch'])
def test_unrelated_native_failures_never_select_metadata_comparison(migration_save, code):
    """Only a typed config rejection permits inspecting a non-executable legacy baseline."""
    env = migration_save
    env.failure = code
    with pytest.raises(PB9ConfigError) as error:
        env.service.reviewed_changes._prepare_optimizer({'name':'old', 'config':env.converted})
    assert error.value.error_codes == (code,)
    assert not env.writes


def test_invalid_replacement_is_still_rejected_natively(migration_save):
    """The metadata fallback never makes an invalid new config saveable."""
    env = migration_save
    candidate = copy.deepcopy(env.original)
    candidate.pop('pbgui')
    with pytest.raises(PB9ConfigError):
        env.service.reviewed_changes._prepare_optimizer({'name':'old', 'config':candidate})
    assert not env.writes


@pytest.mark.parametrize('payload', [
    '{"config_version":"v9.0.0","config_version":"v9.0.0"}',
    '{"config_version":"v9.0.0","bot":{"value":NaN}}',
    '{"config_version":"v8.2.1","bot":{}}',
])
def test_rejected_baseline_inspection_still_requires_strict_pb9_json(migration_save, payload):
    """A typed native rejection cannot make malformed or foreign-generation source acceptable."""
    env = migration_save
    env.failure = 'native_config_rejected'
    env.path.write_text(payload)
    with pytest.raises(PB9ConfigError):
        env.service.reviewed_changes._prepare_optimizer({'name':'old', 'config':env.converted})
    assert env.path.read_text() == payload and not env.writes


@pytest.mark.parametrize('parent', [False, True])
def test_rejected_baseline_cannot_follow_symlinks(migration_save, parent):
    """Comparison evidence keeps the managed no-follow boundary even on native rejection."""
    env = migration_save
    if parent:
        moved = env.path.parent.with_name('moved')
        env.path.parent.rename(moved)
        env.path.parent.symlink_to(moved, target_is_directory=True)
    else:
        moved = env.path.with_name('moved.json')
        env.path.rename(moved)
        env.path.symlink_to(moved)
    with pytest.raises(AICapabilityError, match='unsafe'):
        env.service.reviewed_changes._prepare_optimizer({'name':'old', 'config':env.converted})
    assert not env.writes
