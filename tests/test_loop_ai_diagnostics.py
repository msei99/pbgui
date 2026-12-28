"""Read-only decision evidence remains reachable, bounded and private across PB8/PB9."""
import asyncio
import copy
import json
from types import SimpleNamespace

import pytest

from backend.loops.loop_ai_diagnostics import project_loop_ai_diagnostics
from backend.loops.pb8_loop_store import LoopStore
from tests.test_support_debug import fixture_root, OWNER, OTHER


def paused_record(store):
    """Persist the same pause shape as a rejected Claude evaluation, using synthetic secrets."""
    row = store.create(OWNER, {'hours': 1, 'max_runs': 25, 'max_rounds': 25,
        'config_name': 'fixture', 'execution': 'cpu', 'provider': 'claude-code',
        'model': 'loop-decision-model', 'effort': 'medium'}, {}, {}, {}, [], {})
    rejection = {'kind': 'decision_contract', 'message': 'Expand cooldown; token=PRIVATE_TOKEN /home/private/model.json',
                 'error_type': 'ValueError', 'round': 0, 'stage': 'evaluate',
                 'call_id': 'e' * 32, 'response_sha256': 'f' * 64,
                 'response_characters': 2000, 'response': 'RAW_MODEL_OUTPUT',
                 'prompt': 'RAW_PROMPT', 'config': {'api_key': 'PRIVATE_CONFIG'}}
    def pause(value):
        """Write only isolated test state, never a live Loop."""
        value.update(status='paused', phase='evaluate', ai_pause={
            'reason': 'evidence_recovery', 'message': 'Claude could not complete the required evidence and decision contract',
            'phase': 'evaluate', 'details': {'stage': 'evaluate', 'attempts': 2, 'rejections': [rejection],
                                            'prompt': 'PRIVATE_PAUSE_PROMPT'}},
            claude_decision_rejections=[rejection],
            last_ai_request={'id': 'e' * 32, 'stage': 'evaluate', 'provider': 'claude-code',
                             'outcome': 'completed', 'decision_status': 'rejected', 'rejection': rejection,
                             'request': {'messages': ['PRIVATE_REQUEST']}},
            ai_evidence_status={'snapshot': 'a' * 32, 'required_pages': 3, 'dialogs': 2},
            initial_config={'api_key': 'PRIVATE_CONFIG'})
    return store.update(OWNER, row['id'], pause)


def test_diagnostic_projection_is_bounded_redacted_and_idempotent(tmp_path):
    """Only approved parser/validator facts survive repeated support redaction."""
    from backend.support.support_debug import scrub
    store = LoopStore(tmp_path / 'loops')
    row = paused_record(store)
    row['claude_decision_rejections'] *= 40
    row['ai_pause']['details']['rejections'].append({'kind': 'missing_evidence', 'missing_pages': list(range(100))})
    before = copy.deepcopy(row)
    value = project_loop_ai_diagnostics(row)
    assert len(value['claude_decision_rejections']) == 4
    assert value['ai_pause']['details']['rejections'][-1]['missing_pages'] == list(range(16))
    assert value['ai_model']['model'] == 'loop-decision-model'
    text = json.dumps(value)
    for secret in ('PRIVATE_TOKEN', '/home/private', 'RAW_MODEL_OUTPUT', 'RAW_PROMPT',
                   'PRIVATE_CONFIG', 'PRIVATE_PAUSE_PROMPT', 'PRIVATE_REQUEST'):
        assert secret not in text
    assert row == before
    assert scrub({'loop_ai_diagnostics': value}) == {'loop_ai_diagnostics': value}
    assert len(text) < 9000


@pytest.mark.parametrize('version', ['v8', 'v9'])
def test_versioned_ai_run_tool_exposes_owned_rejections_and_loop_model(tmp_path, monkeypatch, version):
    """Real native tool dispatch returns stored facts without consulting the chat's model."""
    from backend.ai.ai_capabilities import AICapabilityService, AICapabilityError
    from backend.core.pbgui_purefunc import PBGUI_VERSION
    store = LoopStore(tmp_path / ('loops-' + version))
    row = paused_record(store)
    service = AICapabilityService(tmp_path / 'ai')
    service.restrict_to_analysis(OWNER, 'c' * 32)
    tools = service.pb9_loop_tools if version == 'v9' else service.loop_tools
    monkeypatch.setattr(tools, '_runtime', lambda: SimpleNamespace(_controller=SimpleNamespace(store=store)))
    name = 'get_pb9_ai_loop_runs' if version == 'v9' else 'get_ai_loop_runs'
    async def scenario():
        """Query through the same owner-scoped capability used by the internal assistant."""
        try:
            result = await service.dispatch(OWNER, 'c' * 32, name, {'loop_id': row['id']})
            detail = result['runs'][0]
            assert result['pbgui_version'] == PBGUI_VERSION and result['runtime'] == version
            assert detail['ai_pause']['details']['rejections'][0]['kind'] == 'decision_contract'
            assert detail['last_ai_request']['rejection']['error_type'] == 'ValueError'
            assert detail['ai_model']['model'] == 'loop-decision-model'
            assert 'RAW_MODEL_OUTPUT' not in json.dumps(result) and 'PRIVATE_TOKEN' not in json.dumps(result)
            with pytest.raises(AICapabilityError):
                await service.dispatch(OTHER, 'c' * 32, name, {'loop_id': row['id']})
        finally:
            await service.shutdown()
    asyncio.run(scenario())
    assert store.read(OWNER, row['id']) == row


@pytest.mark.parametrize('archived', [False, True])
def test_native_loop_support_export_and_catalog_keep_archived_rejections(fixture_root, archived):
    """PB9 selection, archive hydration and the assistant's second redaction agree."""
    from backend.support import support_debug
    from backend.support.support_diagnosis import EvidenceWorkspace
    store = LoopStore(fixture_root / 'data/loop_optimizer_v9')
    row = paused_record(store)
    manifest = store.path(OWNER, row['id'])
    assert '_loop_storage' in json.loads(manifest.read_text())
    if not archived:
        manifest.write_text(json.dumps(row))
    files = {str(path): (path.stat().st_mtime_ns, path.read_bytes())
             for path in fixture_root.rglob('*') if path.is_file()}
    catalog = support_debug.collect(fixture_root, OWNER, [])
    assert 'loop_optimizer_v9/' + row['id'] in catalog['records']
    report = support_debug.collect(fixture_root, OWNER, [], loop_id=row['id'])
    projected = report['records']['selected_loop']['loop_ai_diagnostics']
    assert projected['claude_decision_rejections'][0]['error_type'] == 'ValueError'
    workspace = EvidenceWorkspace(fixture_root, report, inspect_source=False)
    selected = json.loads(workspace.diagnostics['records/selected_loop'])
    assert selected['loop_ai_diagnostics'] == projected
    assert 'PRIVATE_TOKEN' not in json.dumps(report) and 'RAW_MODEL_OUTPUT' not in json.dumps(report)
    assert files == {str(path): (path.stat().st_mtime_ns, path.read_bytes())
                     for path in fixture_root.rglob('*') if path.is_file()}
    with pytest.raises(FileNotFoundError):
        support_debug.collect(fixture_root, OTHER, [], loop_id=row['id'])


def test_cross_generation_id_collision_does_not_guess_a_loop(fixture_root):
    """An ID present in both generations cannot silently select the wrong record."""
    from backend.support import support_debug
    from tests.test_support_debug import LOOP, put
    put(fixture_root, f'data/loop_optimizer_v9/{OWNER}/{LOOP}.json',
        {'owner': OWNER, 'id': LOOP, 'status': 'paused'})
    with pytest.raises(ValueError, match='ambiguous'):
        support_debug.collect(fixture_root, OWNER, [], loop_id=LOOP)


@pytest.mark.parametrize('rejection', [
    {'kind': 'missing_evidence', 'missing_pages': [0, 1500]},
    {'kind': 'invalid_json', 'message': 'Expecting comma delimiter', 'line': 3, 'column': 8, 'position': 42},
    {'kind': 'decision_contract', 'message': 'Missing optimizer assessment', 'error_type': 'ValueError'},
])
def test_all_persisted_rejection_kinds_survive_projection(rejection):
    """Mandatory-page offsets and JSON/parser/validator facts remain exact."""
    row = {'ai_pause': {'details': {'attempts': 2, 'rejections': [rejection]}}}
    assert project_loop_ai_diagnostics(row)['ai_pause']['details']['rejections'] == [rejection]


def test_native_debug_rejects_foreign_record_and_symlinks(fixture_root, tmp_path):
    """PB9 support selection must not follow links or trust a foreign owner in its own directory."""
    from backend.support import support_debug
    from tests.test_support_debug import put
    identity = 'd' * 32
    path = put(fixture_root, f'data/loop_optimizer_v9/{OWNER}/{identity}.json',
               {'owner': OTHER, 'id': identity, 'status': 'paused'})
    with pytest.raises(FileNotFoundError):
        support_debug.collect(fixture_root, OWNER, [], loop_id=identity)
    path.unlink()
    outside = tmp_path / 'outside.json'
    outside.write_text(json.dumps({'owner': OWNER, 'id': identity, 'reason': 'PRIVATE_OUTSIDE'}))
    path.symlink_to(outside)
    with pytest.raises(FileNotFoundError):
        support_debug.collect(fixture_root, OWNER, [], loop_id=identity)


@pytest.mark.parametrize('execution,kind,log_dir,prefix', [
    ('gpu', 'optimizer', 'optimizes_v9', ''),
    ('validation', 'validation', 'backtests_v9', ''),
    ('vast', 'optimizer', 'optimizes_v8', 'vast_'),
])
def test_native_support_prioritizes_the_actual_job_log(fixture_root, execution, kind, log_dir, prefix):
    """Local PB9 paths and shared cloud mirrors are selected before generic log discovery."""
    from backend.support import support_debug
    store = LoopStore(fixture_root / 'data/loop_optimizer_v9')
    row = paused_record(store)
    native_id = 'd' * 32
    store.update(OWNER, row['id'], lambda value: value.update(jobs=[{
        'operation': 'e' * 32, 'kind': kind, 'round': 0, 'status': 'complete',
        'backend': {'id': native_id, 'execution': execution}}]))
    relative = f'data/logs/{log_dir}/{prefix}{native_id}.log'
    path = fixture_root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('retained native job evidence\n')
    report = support_debug.collect(fixture_root, OWNER, [], loop_id=row['id'])
    log_sources = [item['source'] for item in report['coverage']['sources']
                   if item['source'].startswith('data/logs/')]
    assert log_sources[0] == relative
    assert 'retained native job evidence' in report['logs'][f'{log_dir}/{prefix}{native_id}.log'][0]
