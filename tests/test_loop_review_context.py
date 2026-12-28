"""Owned Loop review evidence explains search changes without granting new authority."""
import asyncio
import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.loops.loop_review_context import project_loop_review_context
from backend.loops.pb8_loop_research import VERSION
from backend.loops.pb8_loop_store import LoopStore
from tests.test_loop_ai_diagnostics import paused_record, OWNER, OTHER


def review_record():
    """Keep original goals, initial filters and actual changes as distinct evidence."""
    return {'optimizer_research_version': VERSION,
        'settings': {'goals': {'text': 'DD <= 0.20 in the worst training window',
                              'max_twe': 8, 'targets': {'drawdown': .2}},
                     'source': {'loop_request': {'text': 'Find better optimizer settings; keep DD <= 0.20.',
                                                 'mode': 'new'}, 'api_key': 'PRIVATE_SOURCE'},
                     'strategy_enabled': False, 'scenario_enabled': False, 'hsl_mode': 'off'},
        'initial_config': {'optimize': {'limits': [{'metric': 'peak_recovery_max_days_strategy_equity', 'value': 90}],
                                        'scoring': [{'metric': 'cagr_fraction_strategy_equity', 'goal': 'max'}]},
                           'live': {'api_key': 'PRIVATE_CONFIG'}},
        'observer_jobs': [{'metrics': {'holdout': 'PRIVATE_OBSERVER'}}],
        'history': [{'round': i, 'reason': 'Training experiment; token=PRIVATE_TOKEN /home/private/file.json',
                     'observations': [{'private': 'PRIVATE_OBSERVATIONS'}], 'prompt': 'PRIVATE_PROMPT',
                     'changes': [{'fields': [
                         {'path': 'optimize.limits', 'before': [{'metric': 'peak_recovery_max_days_strategy_equity', 'value': 90}], 'after': []},
                         {'path': 'optimize.scoring', 'before': [], 'after': [{'metric': 'ulcer_index_fraction_strategy_equity', 'goal': 'min', 'prompt': 'PRIVATE_PROMPT'}]},
                         {'path': 'optimize.bounds.long.offset_base', 'before': [0, .1], 'after': [0, .2]},
                         {'path': 'live.api_key', 'before': '', 'after': 'PRIVATE_CHANGE'},
                     ]}]} for i in range(7)]}


def test_review_projection_separates_requirements_filters_and_paged_changes():
    """No automatic permission verdict is inferred from an initial recovery filter."""
    row = review_record()
    original = copy.deepcopy(row)
    result = project_loop_review_context(row)
    assert result['original_request']['text'] == row['settings']['source']['loop_request']['text']
    assert result['goals']['targets']['drawdown'] == .2
    assert result['optimizer_settings_research']
    assert result['initial_optimizer']['limits'][0]['value'] == 90
    assert result['history'][0]['optimizer_changes'][0]['after'] == []
    assert result['history'][0]['display_round'] == 1
    assert result['pagination'] == {'offset': 0, 'returned': 5, 'total': 7, 'next_offset': 5}
    assert [item['display_round'] for item in project_loop_review_context(row, 5, 2)['history']] == [6, 7]
    assert project_loop_review_context(row, 5, 2)['pagination']['next_offset'] is None
    assert 'not automatically immutable' in result['interpretation']
    assert 'cannot establish a training-limit violation' in result['interpretation']
    serialized = json.dumps(result, allow_nan=False)
    assert 'PRIVATE_' not in serialized and '/home/private' not in serialized
    assert 'observer_jobs' not in result and 'observations' not in serialized
    assert row == original


def test_missing_and_partial_evidence_stays_explicitly_unconfirmed():
    """Missing bindings never silently become goals, and bounded values disclose incompleteness."""
    row = review_record()
    row['settings']['source'] = {}
    row['settings']['goals']['text'] = 'x' * 9000
    row['history'][0]['changes'][0]['fields'][0]['before'] = {'summary': 'old summarized value', 'sha256': 'a' * 64}
    row['history'][0]['changes'][0]['fields'][1]['after'] = [{'metric': 'x' * 4000}]
    result = project_loop_review_context(row)
    assert not result['original_request']['available'] and result['original_request']['text'] is None
    assert result['goal_text_truncated'] and len(result['goal_text']) == 8000
    changes = result['history'][0]['optimizer_changes']
    assert changes[0]['values_incomplete']
    assert changes[1]['values_incomplete'] and changes[1]['after']['omitted']
    assert 'unconfirmed' in result['interpretation']


@pytest.mark.parametrize('version', ['v8', 'v9'])
@pytest.mark.parametrize('archived', [False, True])
def test_owned_dispatch_hydrates_review_history_without_changing_run(tmp_path, monkeypatch, version, archived):
    """The actual AI tool returns cold archived evidence only for its owner and requested page."""
    store = LoopStore(tmp_path / ('loops-' + version))
    row = paused_record(store)
    context = review_record()
    store.update(OWNER, row['id'], lambda value: value.update(
        settings={**value['settings'], **context['settings']}, history=context['history'],
        initial_config=context['initial_config'], optimizer_research_version=VERSION))
    expected = store.read(OWNER, row['id'])
    if not archived:
        store.path(OWNER, row['id']).write_text(json.dumps(expected))
    store = LoopStore(store.root)
    files = {str(path): path.read_bytes() for path in tmp_path.rglob('*') if path.is_file()}
    service = AICapabilityService(tmp_path / 'ai')
    tools = service.pb9_loop_tools if version == 'v9' else service.loop_tools
    monkeypatch.setattr(tools, '_runtime', lambda: SimpleNamespace(_controller=SimpleNamespace(store=store)))
    monkeypatch.setattr(store, 'list', lambda *args: pytest.fail('Exact reads must not enumerate every Loop'))
    name = 'get_pb9_ai_loop_runs' if version == 'v9' else 'get_ai_loop_runs'
    async def scenario():
        """Use the same owner checks and threaded capability path as the internal assistant."""
        try:
            result = await service.dispatch(OWNER, 'c' * 32, name,
                {'loop_id': row['id'], 'history_offset': 5, 'history_limit': 2})
            context = result['runs'][0]['review_context']
            assert context['pagination']['returned'] == 2
            assert context['history'][0]['display_round'] == 6
            assert context['original_request']['available']
            assert 'PRIVATE_' not in json.dumps(context)
            with pytest.raises(AICapabilityError):
                await service.dispatch(OTHER, 'c' * 32, name, {'loop_id': row['id']})
        finally:
            await service.shutdown()
    asyncio.run(scenario())
    assert store.read(OWNER, row['id']) == expected
    assert all(Path(path).exists() and Path(path).read_bytes() == content for path, content in files.items())


@pytest.mark.parametrize('args', [{'history_offset': -1}, {'history_limit': 11}, {'history_offset': True},
                                 {'history_limit': 0}, {'history_limit': 2}])
def test_history_selectors_are_bounded_and_require_an_exact_loop(tmp_path, monkeypatch, args):
    """Invalid selectors must fail before any list/read can access runtime records."""
    service = AICapabilityService(tmp_path / 'ai')
    monkeypatch.setattr(service.loop_tools, '_runtime', lambda: SimpleNamespace())
    async def scenario():
        """Exercise public dispatch error conversion without production runtime access."""
        try:
            with pytest.raises(AICapabilityError):
                await service.dispatch(OWNER, 'c' * 32, 'get_ai_loop_runs', args)
        finally:
            await service.shutdown()
    asyncio.run(scenario())


def test_providers_advertise_review_history_and_rules(tmp_path):
    """Every provider receives the generation-specific read schema and shared evidence rule."""
    from backend.ai.ai_chat import _agent_rules
    service = AICapabilityService(tmp_path / 'ai')
    service._runtime_fingerprints = lambda: {'v8': {'installed': True}, 'v9': {'installed': True}}
    for tools, schema_key in ((service.responses_tools(), 'parameters'), (service.messages_tools(), 'input_schema')):
        catalog = {tool['name']: tool for tool in tools}
        for name in ('get_ai_loop_runs', 'get_pb9_ai_loop_runs'):
            properties = catalog[name][schema_key]['properties']
            assert properties['history_limit']['maximum'] == 10
            assert 'review_context' in catalog[name]['description']
    rules = _agent_rules()
    assert 'review_context.original_request' in rules
    assert 'not automatically immutable user requirements' in rules
    assert 'A Full Time Range or Holdout metric cannot prove its violation' in rules


def chronology_record():
    """Reproduce two distinct filter removals while old prose incorrectly groups them."""
    row = review_record()
    recovery = {'metric': 'peak_recovery_max_days_strategy_equity', 'value': 90, 'reducer': 'max'}
    cagr = {'metric': 'cagr_fraction_strategy_equity', 'value': 1.5, 'penalize_if': 'less_than', 'reducer': 'min'}
    drawdown = {'metric': 'drawdown_max_fraction_strategy_equity', 'value': .2, 'reducer': 'max'}
    row['jobs'] = []
    for number, filters in enumerate(([recovery, cagr, drawdown], [recovery, drawdown],
                                      [recovery, drawdown], [drawdown])):
        snapshot = {'optimize': {'limits': copy.deepcopy(filters), 'scoring': [
            {'metric': 'cagr_fraction_strategy_equity', 'goal': 'max', 'reducer': 'min'}]}}
        row['jobs'].append({'operation': str(number + 1) * 32, 'kind': 'optimizer', 'round': number,
                            'status': 'completed', 'started': True, 'executed_config': snapshot,
                            'config': {'optimize': {'limits': [], 'scoring': []}},
                            'provider_output': 'PRIVATE_PROVIDER_OUTPUT'})
    row['history'] = row['history'][:4]
    row['history'][1]['reason'] = 'Next experiment: remove both CAGR and Recovery filters.'
    return row


def test_chronology_uses_executed_snapshots_not_plans_or_initial_diffs():
    """CAGR disappears in displayed round 2; Recovery remains until displayed round 4."""
    row = chronology_record()
    before = copy.deepcopy(row)
    context = project_loop_review_context(row)
    rounds = context['optimizer_rounds']
    assert [item['display_round'] for item in rounds] == [1, 2, 3, 4]
    second, third, fourth = [item['trials'][0] for item in rounds[1:]]
    assert [(event['metric'], event['change']) for event in second['filter_transitions']] == [
        ('cagr_fraction_strategy_equity', 'deactivated')]
    assert any(rule['metric'] == 'peak_recovery_max_days_strategy_equity' for rule in second['limits'])
    assert third['filter_transitions'] == [] and third['filter_transition_comparison_available']
    assert fourth['filter_transitions'] == [{
        'metric': 'peak_recovery_max_days_strategy_equity', 'penalize_if': 'greater_than',
        'scenario': None, 'reducer': 'max', 'change': 'deactivated', 'previous_threshold': 90,
        'threshold': None, 'previous_display_round': 3, 'display_round': 4}]
    assert fourth['previous_operation'] == '3' * 32
    assert all(item['optimizer_changes_basis'] == 'initial_config_vs_trial_config' for item in context['history'])
    assert row == before and 'PRIVATE_PROVIDER_OUTPUT' not in json.dumps(context)
    # Paging must retain the predecessor proof even when that round is outside the page.
    page = project_loop_review_context(row, 3, 1)
    assert page['optimizer_rounds'][0]['trials'][0]['filter_transitions'] == fourth['filter_transitions']


@pytest.mark.parametrize('missing', ['snapshot', 'gap', 'parallel', 'planned_only', 'malformed'])
def test_ambiguous_chronology_does_not_invent_a_filter_transition(missing):
    """Absent/unsupported execution evidence and parallel trials remain explicitly unconfirmed."""
    row = chronology_record()
    if missing == 'snapshot':
        row['jobs'][2].pop('executed_config')
    elif missing == 'gap':
        row['jobs'].pop(2)
    elif missing == 'parallel':
        row['jobs'].append({**copy.deepcopy(row['jobs'][2]), 'operation': 'f' * 32})
    elif missing == 'planned_only':
        row['jobs'][2].update(status='queued', started=False)
    else:
        row['jobs'][2]['executed_config']['optimize']['limits'] = ['unsupported']
    fourth = project_loop_review_context(row)['optimizer_rounds'][3]['trials'][0]
    assert fourth['filter_transitions'] == []
    assert not fourth['filter_transition_comparison_available']


def test_filter_reactivation_threshold_and_reordering_are_distinct():
    """Canonical filter/scoring comparison ignores presentation order and tracks each semantic rule."""
    row = chronology_record()
    row['jobs'][2]['executed_config']['optimize']['limits'].reverse()
    context = project_loop_review_context(row)
    assert context['optimizer_rounds'][2]['trials'][0]['filter_transitions'] == []
    assert context['optimizer_rounds'][2]['trials'][0]['scoring_changed_from_previous_round'] is False
    recovery = {'metric': 'peak_recovery_max_days_strategy_equity', 'value': 120, 'reducer': 'max'}
    row['jobs'][3]['executed_config']['optimize']['limits'].append(recovery)
    change = project_loop_review_context(row)['optimizer_rounds'][3]['trials'][0]['filter_transitions']
    assert change[0]['change'] == 'threshold_changed' and change[0]['threshold'] == 120
    row['jobs'][2]['executed_config']['optimize']['limits'] = [
        rule for rule in row['jobs'][2]['executed_config']['optimize']['limits'] if rule['metric'] != recovery['metric']]
    change = project_loop_review_context(row)['optimizer_rounds'][3]['trials'][0]['filter_transitions']
    assert change[0]['change'] == 'activated'
