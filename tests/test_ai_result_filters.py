"""Isolated semantic Result filter admission and compact browser receipts."""
import asyncio
import json

import pytest

from ai_capabilities import AICapabilityError, AICapabilityService
from ai_chat import AIChatError, AIChatService
from ai_result_filters import validate_filter_patch, validate_filter_receipt


def receipt():
    """Return a synthetic browser receipt without paths or stored results."""
    return {'state': {'period': '2d', 'metrics': [{'metric': 'gain', 'op': '>', 'value': '5'}],
                      'from': '', 'to': '', 'scope': 'all'},
            'matched': 2, 'loaded': 8, 'loading': False, 'error': '',
            'config': '', 'name': '', 'version': 'v9'}


@pytest.mark.parametrize('patch', [None, [], {'unknown': 1}, {'period': 'week'},
    {'scope': 'hidden'}, {'from': '2026-02-30'}, {'from': '2026-02-02', 'to': '2026-02-01'},
    {'metrics': [{'metric': 'gain', 'op': '>', 'value': True}]},
    {'metrics': [{'metric': 'gain', 'op': '>', 'value': 'nan'}]},
    {'metrics': [{'metric': '../gain', 'op': '>', 'value': '5'}]},
    {'metrics': [{'metric': 'gain', 'op': '==', 'value': '5'}]},
    {'metrics': [{'metric': 'gain', 'op': '>', 'value': ''}]},
    {'metrics': [{'metric': 'gain', 'op': '>', 'value': '5'}] * 9}])
def test_invalid_patch_is_rejected(patch):
    """Invalid values cannot silently become a weaker or empty filter."""
    with pytest.raises((ValueError, TypeError)):
        validate_filter_patch(patch)


def test_semantic_admission_and_read_contract():
    """Only exact Backtest targets can submit these typed browser actions."""
    args = {'page_key': 'v9_backtest', 'action': 'set_result_filters',
            'entity_kind': 'backtest_results', 'entity_name': 'results',
            'value': json.dumps({'period': '2d', 'metrics': [{'metric': 'gain', 'op': '>', 'value': 5}]})}
    result = AICapabilityService._perform_page_action(args)
    assert result['status'] == 'queued_for_browser'
    assert json.loads(result['ui_action']['payload']['value'])['metrics'][0]['value'] == '5'
    for changes in ({'page_key': 'v9_optimize'}, {'entity_kind': 'ui_control'}, {'entity_name': 'other'}, {'value': '{bad'}):
        with pytest.raises(AICapabilityError):
            AICapabilityService._perform_page_action(dict(args, **changes))
    args.pop('value')
    assert AICapabilityService._perform_page_action(dict(args, action='read_result_filters'))['action'] == 'read_result_filters'


def test_receipts_allow_drafts_but_reject_unbounded_or_untrusted_fields():
    """Incomplete user edits remain readable without accepting rows/paths or false counts."""
    draft = receipt()
    draft['state']['metrics'][0]['value'] = ''
    draft['state'].update(period='custom', **{'from': '2026-02-02', 'to': '2026-02-01'})
    draft['error'] = 'From date must not be after To date.'
    assert validate_filter_receipt(draft) == draft
    for key, value in [('matched', 9), ('loaded', True), ('loading', 'no'), ('rows', [])]:
        with pytest.raises(ValueError):
            validate_filter_receipt(dict(receipt(), **{key: value}))
    with pytest.raises(AIChatError):
        AIChatService._validate_page_context({'result_filters': dict(receipt(), secret='forbidden')})


@pytest.mark.parametrize('navigated', [False, True])
def test_filter_acknowledgement_is_compact_and_owner_scoped(tmp_path, navigated):
    """Large normal control catalogues never enter this action's model receipt."""
    async def scenario():
        """A real pending UI action is acknowledged through the existing service."""
        owner = 'a' * 32
        service = AIChatService(tmp_path / 'ai')
        conversation = await service._conversation(owner, 'opencode-go', 'model', None)
        context = {'page_key': 'v9_backtest', 'section': 'results', 'result_filters': receipt(),
                   'controls': [{'id': 'control_' + str(i), 'role': 'select', 'name': 'Synthetic', 'label': 'Synthetic',
                                 'operations': ['set_value'],
                                 'options': [{'value': str(j), 'label': 'x' * 80} for j in range(12)]} for i in range(60)]}
        result = AICapabilityService._perform_page_action({'page_key': 'v9_backtest', 'action': 'read_result_filters',
            'entity_kind': 'backtest_results', 'entity_name': 'results'})
        task = asyncio.create_task(service._capture_ui_action(owner, conversation.id, result, wait_for_browser=True))
        while not conversation.ui_actions:
            await asyncio.sleep(0)
        action_id = conversation.ui_actions[0]['action_id']
        with pytest.raises(AIChatError):
            await service.acknowledge_ui_action('b' * 32, conversation.id, action_id, context=context)
        if navigated:
            context = {'page_key': 'v9_backtest', 'section': 'configs'}
        await service.acknowledge_ui_action(owner, conversation.id, action_id, context=context)
        await task
        if navigated:
            assert result['status'] == 'browser_unconfirmed'
            assert 'page_context' not in result
            await service.shutdown()
            return
        assert result['status'] == 'browser_acknowledged'
        assert result['page_context']['result_filters'] == receipt()
        assert len(json.dumps(result['page_context'])) < 1500
        assert len(json.dumps(conversation.context)) > 50000
        assert 'controls' not in result['page_context']
        assert not conversation.ui_actions
        await service.shutdown()
    asyncio.run(scenario())
