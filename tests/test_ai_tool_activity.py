"""Tool progress is specific, shared across providers and safe for persisted activity."""
import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.ai.ai_tool_activity import capability_activity


@pytest.mark.parametrize('tool,label', [('search_source', 'Searching PBGui source code'),
    ('read_source', 'Reading PBGui source code'), ('read_diagnostic', 'Reading PBGui diagnostic evidence'),
    ('inspect_optimizer', 'Checking optimizer process ownership')])
def test_support_operations_are_distinct_without_echoing_arguments(tool, label):
    """Do not persist raw queries, paths, tokens or optimizer/config contents."""
    args = {'tool': tool, 'query': 'PRIVATE_TOKEN', 'path': '/home/private/PRIVATE_PASSWORD.py'}
    value = capability_activity('read_pbgui_support_evidence', args)
    assert value == label
    assert 'PRIVATE' not in value


def test_verified_source_location_and_bounded_result_count():
    """The completed read identifies public source and count without copying code lines."""
    result = {'path': 'pb8_loop_gpu_replacement.py', 'lines': [{'text': 'PRIVATE_SOURCE'}]}
    value = capability_activity('read_pbgui_support_evidence', {'tool': 'read_source'}, result=result, done=True)
    assert 'pb8_loop_gpu_replacement.py' in value and '1 lines loaded' in value
    assert 'PRIVATE' not in value
    result = {'matches': [{'text': 'PRIVATE_SOURCE'}, {'text': 'PRIVATE_SOURCE'}]}
    value = capability_activity('read_pbgui_support_evidence', {'tool': 'search_source'}, result=result, done=True)
    assert '2 matches returned' in value and 'PRIVATE' not in value


@pytest.mark.parametrize('path', ['/home/private/test.py', '../test.py', 'api/../test.py', 'data/private.py',
                               'api/private.py\nPRIVATE_TOKEN', '.env', 'https://private/test.py'])
def test_unverified_or_private_source_locations_stay_out_of_activity(path):
    """Do not let a result path bypass the narrow relative public-code presentation rule."""
    value = capability_activity('read_pbgui_support_evidence', {'tool': 'read_source'},
                                result={'path': path, 'text': 'PRIVATE_TOKEN'}, done=True)
    assert value == 'PBGui source section loaded'


def test_loop_summary_uses_only_known_state_and_replacement_step():
    """Show what was learned rather than copying arbitrary reason strings into the timeline."""
    result = {'runs': [{'status': 'replacing_gpu', 'reason': 'PRIVATE_TOKEN',
        'gpu_replacement': {'step': 'rent', 'error': {'reason': 'PRIVATE_TOKEN'}}}]}
    value = capability_activity('get_pb9_ai_loop_runs', {}, done=True, result=result)
    assert value == 'PB9 AI Loop status loaded · replacing GPU · renting replacement · replacement error recorded'
    assert 'PRIVATE' not in value
    result['runs'][0].update(status='PRIVATE_TOKEN', gpu_replacement={'step': 'PRIVATE_TOKEN'})
    assert capability_activity('get_pb9_ai_loop_runs', {}, done=True, result=result) == 'PB9 AI Loop status loaded'


def test_public_registered_fallback_does_not_expose_unknown_names():
    """Future registered tools remain readable; invented names never become a secret channel."""
    assert capability_activity('get_pb9_optimizer_archive', {}, known_names={'get_pb9_optimizer_archive'}) == 'Reading PB9 optimizer archive'
    assert capability_activity('PRIVATE_TOKEN', {}) == 'Using a PBGui tool'
    assert capability_activity('get_private_password', {}, done=True) == 'PBGui tool completed'
    assert capability_activity({}, {}, done=True) == 'PBGui tool completed'


def test_failed_support_read_does_not_claim_success_or_copy_failure_text():
    """A failure remains visible without leaking raw diagnostics."""
    value = capability_activity('read_pbgui_support_evidence', {'tool': 'read_diagnostic'},
                                done=True, result={'error': 'PRIVATE_TOKEN'})
    assert value.endswith('request failed') and 'PRIVATE' not in value


@pytest.mark.parametrize('provider_path', ['shared_agent', 'codex'])
def test_real_provider_paths_persist_specific_activity(tmp_path: Path, provider_path):
    """Claude/shared agents and Codex use the same operation/result presentation."""
    from backend.ai.ai_chat import AIChatService, CodexRuntime

    async def scenario():
        """Exercise actual activity persistence under one synthetic authenticated owner."""
        service = AIChatService(tmp_path / 'ai')
        service.capabilities = SimpleNamespace(dispatch=AsyncMock(return_value={
            'path': 'pb8_loop_gpu_replacement.py', 'lines': [{'text': 'PRIVATE_SOURCE'}]}))
        owner = 'a' * 32
        conversation = await service._conversation(owner, 'chatgpt', 'gpt-test', None)
        conversation.busy = True
        args = {'tool': 'read_source', 'path': 'pb8_loop_gpu_replacement.py'}
        try:
            if provider_path == 'shared_agent':
                result = await service._agent_capability_result(owner, conversation.id,
                    'read_pbgui_support_evidence', args, {})
            else:
                runtime = CodexRuntime(owner, tmp_path / 'codex')
                runtime.active_turn_id = 'turn-1'
                conversation.codex_thread_id = 'thread-1'
                conversation.codex_runtime = runtime
                result = await service._handle_codex_tool(owner, runtime, {'namespace': 'pbgui',
                    'tool': 'read_pbgui_support_evidence', 'threadId': 'thread-1', 'turnId': 'turn-1', 'arguments': args})
            assert result['success'] is True
            assert conversation.activity == 'PBGui source section loaded · pb8_loop_gpu_replacement.py · 1 lines loaded'
            messages = [entry['message'] for entry in conversation.activity_history]
            assert 'Reading PBGui source code' in messages
            assert not any('PRIVATE' in message for message in messages)
        finally:
            await service.shutdown()
    asyncio.run(scenario())
