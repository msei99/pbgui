"""Isolated semantic Result filter admission and compact browser receipts."""
import asyncio
import json

import pytest

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai.ai_chat import AIChatError, AIChatService
from backend.ai.ai_result_filters import validate_filter_patch, validate_filter_receipt


def receipt():
    """Return a synthetic browser receipt without paths or stored results."""
    return {'state': {'period': '2d', 'metrics': [{'metric': 'gain', 'op': '>', 'value': '5'}],
                      'from': '', 'to': '', 'scope': 'all'},
            'matched': 2, 'loaded': 8, 'loading': False, 'error': '',
            'config': '', 'name': '', 'version': 'v9'}


@pytest.mark.parametrize('patch', [None, [], {'unknown': 1}, {'period': 'week'},
    {'show': 'winners'}, {'show': True}, {'scope': 'hidden'}, {'from': '2026-02-30'}, {'from': '2026-02-02', 'to': '2026-02-01'},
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


@pytest.mark.parametrize('action,navigated,counts,confirmed', [
    ('read_result_filters', False, {}, True),
    ('read_result_filters', True, {}, False),
    ('select_liquidated_results', False, {}, False),
    ('select_liquidated_results', None, dict(selected=1, liquidated=1, selected_liquidated=1), False),
    ('select_liquidated_results', False, dict(selected=1, liquidated=1, selected_liquidated=1), True),
    ('select_liquidated_results', False, dict(selected=1, liquidated=1, selected_liquidated=0), False),
    ('select_liquidated_results', False, dict(selected=0, liquidated=0, selected_liquidated=0, loading=True), False),
])
def test_filter_acknowledgement_is_compact_and_owner_scoped(tmp_path, action, navigated, counts, confirmed):
    """Large normal control catalogues never enter this action's model receipt."""
    async def scenario():
        """A real pending UI action is acknowledged through the existing service."""
        owner = 'a' * 32
        service = AIChatService(tmp_path / 'ai')
        conversation = await service._conversation(owner, 'opencode-go', 'model', None)
        context = {'page_key': 'v9_backtest', 'section': 'results', 'result_filters': dict(receipt(), **counts),
                   'controls': [{'id': 'control_' + str(i), 'role': 'select', 'name': 'Synthetic', 'label': 'Synthetic',
                                 'operations': ['set_value'],
                                 'options': [{'value': str(j), 'label': 'x' * 80} for j in range(12)]} for i in range(60)]}
        result = AICapabilityService._perform_page_action({'page_key': 'v9_backtest', 'action': action,
            'entity_kind': 'backtest_results', 'entity_name': 'results'})
        task = asyncio.create_task(service._capture_ui_action(owner, conversation.id, result, wait_for_browser=True))
        while not conversation.ui_actions:
            await asyncio.sleep(0)
        action_id = conversation.ui_actions[0]['action_id']
        with pytest.raises(AIChatError):
            await service.acknowledge_ui_action('b' * 32, conversation.id, action_id, context=context)
        if navigated is None:
            conversation.context = context
            context = None
        elif navigated:
            context = {'page_key': 'v9_backtest', 'section': 'configs'}
        await service.acknowledge_ui_action(owner, conversation.id, action_id, context=context)
        await task
        if not confirmed:
            assert result['status'] == 'browser_unconfirmed'
            assert 'page_context' not in result
            await service.shutdown()
            return
        assert result['status'] == 'browser_acknowledged'
        assert result['page_context']['result_filters'] == dict(receipt(), **counts)
        assert len(json.dumps(result['page_context'])) < 1500
        assert len(json.dumps(conversation.context)) > 50000
        assert 'controls' not in result['page_context']
        assert not conversation.ui_actions
        await service.shutdown()
    asyncio.run(scenario())


@pytest.mark.parametrize('version', ['v7', 'v8', 'v9'])
def test_liquidated_selection_is_a_scoped_action_without_arguments(version):
    """Reject arbitrary row descriptors and actions on other entities or pages."""
    args = dict(page_key=version + '_backtest', action='select_liquidated_results',
                entity_kind='backtest_results', entity_name='results')
    result = AICapabilityService._perform_page_action(args)
    assert result['ui_action']['type'] == 'page.perform_action'
    assert result['ui_action']['payload']['action'] == 'select_liquidated_results'
    for patch in [dict(value='{}'), dict(page_key='v9_optimize'), dict(entity_name='other'), dict(entity_kind='ui_control')]:
        with pytest.raises(AICapabilityError):
            AICapabilityService._perform_page_action(dict(args, **patch))
    for counts in [dict(selected=1), dict(selected=True, liquidated=1, selected_liquidated=1),
                   dict(selected=2, liquidated=1, selected_liquidated=2),
                   dict(selected=2, liquidated=2, selected_liquidated=0)]:
        with pytest.raises(ValueError):
            validate_filter_receipt(dict(receipt(), **counts))


@pytest.mark.parametrize('show', ['selected', 'liquidated', 'all'])
def test_result_view_filter_round_trip(show):
    """The exact display predicate survives the AI action and browser confirmation."""
    result = AICapabilityService._perform_page_action(dict(page_key='v9_backtest', action='set_result_filters',
        entity_kind='backtest_results', entity_name='results', value=json.dumps({'show': show})))
    patch = json.loads(result['ui_action']['payload']['value'])
    assert patch == {'show': show}
    context = receipt()
    context['state'].update(patch)
    assert validate_filter_receipt(context) == context


@pytest.mark.parametrize('version', ['v7', 'v8', 'v9'])
def test_coin_filter_action_and_receipt(version):
    """Coin filters are case-insensitive and preserve qualified coin identifiers."""
    args = dict(page_key=version + '_backtest', action='set_result_filters',
                entity_kind='backtest_results', entity_name='results',
                value=json.dumps({'coins': [' hype ', 'HYPE', 'xyz::Tsla', '1000Pepe', '币安人生']}))
    payload = AICapabilityService._perform_page_action(args)['ui_action']['payload']
    patch = json.loads(payload['value'])
    assert patch == {'coins': ['HYPE', 'XYZ::TSLA', '1000PEPE', '币安人生']}
    context = receipt()
    context['state'].update(patch, show='all')
    assert validate_filter_receipt(context) == context
    assert validate_filter_patch({'coins': []}) == {'coins': []}


@pytest.mark.parametrize('coins', ['HYPE', None, [0], [True], [''], ['../x'], ['A,B'], ['B T C'],
                                  ['x' * 65], ['HYPE'] * 33])
def test_invalid_coin_filters_are_rejected(coins):
    """Reject unbounded or malformed filter data in both directions."""
    with pytest.raises(ValueError):
        validate_filter_patch({'coins': coins})
    context = receipt()
    context['state'].update(coins=coins)
    with pytest.raises(ValueError):
        validate_filter_receipt(context)
