"""Offline admission guards bind native CPU drawdown rules to reviewed user goals."""
import asyncio
import copy
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from backend.ai.ai_loop_hard_constraints import METRIC, required_cpu_constraints, validate_hard_cpu_constraints
from backend.ai.ai_loop_objectives import validate_template_rubric
from api.loop_optimizer_engine import LoopStart
from backend.loops.loop_review_context import project_loop_review_context
from backend.loops.pb8_loop_ai_v2 import validate_decision
from backend.loops.pb8_loop_controller import LoopController
from backend.loops.pb8_loop_evidence import LoopAIPause
from backend.loops.pb8_loop_store import LoopStore
from tests.test_pb9_ai_loops import native_config

OWNER = 'a' * 32
REQUEST = 'Harte Vorgabe: maximal 20 % Drawdown im schlechtesten Trainingsfenster.'
CAGR = 'cagr_fraction_strategy_equity'


def settings(text=REQUEST, **changes):
    """Create a bounded CPU fixture without live runtime or rental access."""
    return LoopStart(config_name='fixture', provider='chatgpt', model='fixture',
        max_rounds=1, max_runs=2, goals={'presets': [], 'text': text}, **changes).model_dump()


def rule(**changes):
    """A standalone upper ceiling is independent of optimizer scoring and search filters."""
    return {'goal': 'custom', 'metrics': [METRIC], 'direction': 'min', 'target': .2, **changes}


@pytest.mark.parametrize('text', [REQUEST, 'max drawdown 20%', 'Drawdown <= 0.20',
    'DD ≤ 20 Prozent', 'Drawdown höchstens 0,20 im schlechtesten Trainingsfenster',
    'Maximum drawdown: 20 percent', 'drawdown limit of 0.2',
    'drawdown_max_fraction_strategy_equity <= 0.2', 'at most 20% drawdown',
    'Max drawdown 20%. DD <= 0.20.', REQUEST + ' Holdout/Full Time Range bleiben Nutzerberichte.'])
def test_explicit_percent_fraction_and_repeated_ceiling(native_config, text):
    """Supported DE/EN numeric forms preserve the exact reviewed fraction and training scope."""
    assert required_cpu_constraints(settings(text), native_config) == [
        {'metric': METRIC, 'direction': 'min', 'target': .2, 'scope': 'each_training_window'}]


@pytest.mark.parametrize('text', ['Max drawdown 20', 'Max drawdown -1%', 'Drawdown <= 101%',
    'Drawdown <= twenty percent', 'DD <= 0.2; DD <= 0.3',
    'Max drawdown bananas', 'Drawdown <= 0.2e-1', 'Drawdown <= 0.20xyz',
    'DD <= 0.2; Drawdown <= 0.20e-2', 'DD <= 20%; drawdown < 10%',
    'Holdout drawdown <= 20%', 'Full Time Range: max drawdown 20%'])
def test_ambiguous_invalid_or_observer_only_limits_fail_closed(native_config, text):
    """Never guess percentage units, resolve conflicting limits or train on observer rules."""
    with pytest.raises(ValueError):
        required_cpu_constraints(settings(text), native_config)


@pytest.mark.parametrize('text', [
    'Drawdown <= 0.25, in jedem Trainingsfenster.',
    'Drawdown <= 25%, in every training window.',
    'Drawdown <= 0,25, in jedem Trainingsfenster.',
    'Maximum drawdown 25 percent, in each training window.',
    'DD <= 0.25, DD <= 25%.',
    'Harte Grenzen:\n- Drawdown <= 0.25 in jedem einzelnen Trainingsfenster.\n'
    '- base_qty_fraction <= 0.10.\n- entry_qty_exposure_coefficient <= 0.75.\n'
    'Holdout und Full Time Range ausschließlich als Nutzerberichte.\n'
    'Vorschau: hard_cpu_constraints: Drawdown <= 0.25, Geltungsbereich each_training_window.\n'
    'max_rounds=25, max_runs=30, max_validations=121, max_total_rental_budget_usd=5.',
])
def test_clause_commas_do_not_reject_reviewed_numeric_caps(native_config, text):
    """Accept fraction/percentage punctuation, including the repeated scoring-study request."""
    assert required_cpu_constraints(settings(text), native_config) == [
        {'metric': METRIC, 'direction': 'min', 'target': .25, 'scope': 'each_training_window'}]


@pytest.mark.parametrize('text', [
    'Drawdown <= 0.25,5', 'Drawdown <= 25%,5', 'Drawdown <= 0,25.5',
    'Drawdown <= 0.25xyz, training windows.', 'Drawdown <= 0.25, DD <= 0.20.',
    'Holdout drawdown <= 25%, user report.',
])
def test_clause_comma_fix_keeps_invalid_or_conflicting_caps_blocked(native_config, text):
    """Punctuation must not turn malformed numbers or observer ceilings into training rules."""
    with pytest.raises(ValueError):
        required_cpu_constraints(settings(text), native_config)


def test_structured_goal_and_legacy_scope(native_config):
    """Typed goals remain supported; starting optimizer filters do not invent hard goals."""
    source = settings('Maximize profit and minimize drawdown.')
    native_config['optimize']['limits'] = [{'metric': METRIC, 'value': .2}]
    assert required_cpu_constraints(source, native_config) == []
    source['goals']['targets'] = {'drawdown': .2}
    assert required_cpu_constraints(source, native_config)[0]['target'] == .2
    source['goals']['text'] = 'DD <= 0.3'
    with pytest.raises(ValueError, match='Conflicting'):
        required_cpu_constraints(source, native_config)
    assert required_cpu_constraints(source, {'config_version': 'v8.2.1'}) == []


@pytest.mark.parametrize('rubric', [[], [rule(target=None)], [rule(target=.3)], [rule(target=.1)],
    [rule(direction='max')], [rule(metrics=[CAGR, METRIC])], [rule(metrics=[CAGR])],
    [rule(enabled=False)], [rule(reducer='mean')], [rule(target=True)]])
def test_missing_changed_inverted_or_fallback_rule_blocks(native_config, rubric):
    """A current native rule cannot bypass the exact contract, even on a CPU-only run."""
    row = {'settings': settings(), 'phase': 'validate'}
    original = copy.deepcopy(rubric)
    with pytest.raises(ValueError, match='Preserve the reviewed hard CPU constraint'):
        validate_template_rubric(row, native_config, rubric)
    assert rubric == original


@pytest.mark.parametrize('reducer', [None, 'max', 'worst'])
def test_valid_rule_and_interpretation_admission(native_config, reducer):
    """Interpretation is allowed before a rubric exists; backend phases require the ceiling."""
    row = {'settings': settings(), 'phase': 'interpret'}
    assert validate_hard_cpu_constraints(row, native_config, [])
    validate_template_rubric(row, native_config, [rule(reducer=reducer)])
    row['phase'] = 'evaluate'
    validate_template_rubric(row, native_config, [rule(reducer=reducer)])


def test_model_repair_gate_enforces_contract(native_config):
    """The model receives a correctable contract error rather than silently dropping the cap."""
    row = {'settings': settings(), 'initial_config': native_config, 'phase': 'interpret'}
    with pytest.raises(ValueError, match='hard CPU constraint'):
        validate_decision(row, 'interpret', {}, json.dumps({'rubric': [rule(target=None)]}))
    assert validate_decision(row, 'interpret', {}, json.dumps({'rubric': [rule()]}))['rubric'][0]['target'] == .2


@pytest.mark.parametrize('worst,qualified', [(.2, True), (.25, False), (None, False)])
def test_independent_cpu_qualification_checks_each_training_window(tmp_path, monkeypatch, native_config, worst, qualified):
    """One violation or missing risk metric disqualifies even a low-mean training cohort."""
    from backend.loops.loop_runtime import LoopRuntime
    from backend.loops.pb8_loop_backend import LoopBackend
    source = settings()
    row = {'settings': source, 'initial_config': native_config, 'rubric': [rule()]}
    reports = {'train_01': {METRIC: .05, 'backtest_completion_fraction': 1},
               'train_02': {'backtest_completion_fraction': 1}}
    if worst is not None:
        reports['train_02'][METRIC] = worst
    api = SimpleNamespace(_result_analysis_paths=lambda name: list(reports), _read_json=reports.__getitem__)
    monkeypatch.setattr(LoopRuntime, 'api', lambda *args: api)
    monkeypatch.setattr('backend.loops.pb8_loop_reports.report_contexts', lambda *args: [])
    backend = LoopBackend(tmp_path, SimpleNamespace(), runtime='v9')
    validate_template_rubric(row, native_config, row['rubric'])
    result = backend.observations(row, {'name': 'isolated', 'config': {'backtest': {
        'suite_enabled': True, 'scenarios': [{'label': 'train_01'}, {'label': 'train_02'}]}}})
    assert result['assessment']['hard_targets_met'] is qualified
    assert result['assessment']['achieved'] is qualified
    if worst == .25:
        assert sum(report[METRIC] for report in reports.values()) / 2 < .2


@pytest.mark.parametrize('valid', [False, True])
def test_interpretation_blocks_backend_until_cpu_rule_is_verified(tmp_path, monkeypatch, native_config, valid):
    """A real controller tick cannot create work or rent before validating the returned rubric."""
    store = LoopStore(tmp_path / 'loops')
    row = store.create(OWNER, settings(), native_config, {}, {}, [], native_config['backtest'])
    backend = SimpleNamespace(existing_candidates=Mock(return_value=[]), start=Mock(), rent=Mock())
    controller = LoopController(tmp_path, store=store, backend=backend, ai=SimpleNamespace(), runtime='v9')
    monkeypatch.setattr('backend.loops.pb9_loop_policy.metric_catalog', lambda: ({METRIC, CAGR}, {'max', 'min'}))
    created = Mock(return_value={'kind': 'optimizer', 'operation': 'fixture', 'status': 'queued'})
    monkeypatch.setattr(controller, 'job', created)
    evidence_seen = []

    async def decide(record, stage, evidence):
        """Return unpaid deterministic interpretation through the real admission boundary."""
        assert stage == 'interpret'
        evidence_seen.append(evidence)
        return {'rubric': [rule(target=.2 if valid else None)]}

    monkeypatch.setattr(controller, 'decision', decide)
    if valid:
        asyncio.run(controller._tick(row))
        assert store.read(OWNER, row['id'])['phase'] == 'optimize'
        created.assert_called_once()
    else:
        with pytest.raises(LoopAIPause, match='hard CPU constraint'):
            asyncio.run(controller._tick(row))
        assert store.read(OWNER, row['id'])['jobs'] == []
        created.assert_not_called()
        backend.existing_candidates.assert_not_called()
    assert evidence_seen[0]['required_cpu_constraints'][0]['target'] == .2
    backend.start.assert_not_called()
    backend.rent.assert_not_called()


@pytest.mark.parametrize('status,action', [('queued', 'start'), ('paused', 'resume')])
def test_existing_unsafe_run_cannot_start_or_resume(tmp_path, native_config, status, action):
    """Old missing rubrics cannot be revived; failed admission leaves durable results intact."""
    store = LoopStore(tmp_path / 'loops')
    row = store.create(OWNER, settings(), native_config, {}, {}, [], native_config['backtest'])
    row = store.update(OWNER, row['id'], lambda value: value.update(
        status=status, phase='validate', rubric=[rule(target=.3)], history=[{'round': 0, 'result': 'retained'}]))
    controller = LoopController(tmp_path, store=store, backend=SimpleNamespace(), ai=SimpleNamespace(), runtime='v9')
    before = store.read(OWNER, row['id'])
    with pytest.raises(ValueError, match='hard CPU constraint'):
        controller.action(OWNER, row['id'], action)
    assert store.read(OWNER, row['id']) == before
    review = project_loop_review_context(before)
    assert review['hard_cpu_constraints']['status'] == 'blocked'
    assert review['hard_cpu_constraints']['required'][0]['target'] == .2
    assert review['cpu_rubric'][0]['target'] == .3


def test_definition_preview_binds_original_request(tmp_path, monkeypatch, native_config):
    """The approval discloses a derived typed ceiling without inheriting assistant targets."""
    from backend.ai.ai_capabilities import AICapabilityService
    from backend.ai.ai_loop_tools import AILoopTools
    caps = AICapabilityService(tmp_path / 'ai')
    tools = AILoopTools(caps, runtime='v9')
    store = LoopStore(tmp_path / 'loops')
    runtime = SimpleNamespace(LoopStart=LoopStart, _controller=SimpleNamespace(store=store),
        migrate_loop_bundle=lambda bundle: bundle, config_defaults=lambda config: {})
    monkeypatch.setattr(tools, '_runtime', lambda: runtime)
    monkeypatch.setattr(tools, '_source', lambda *args: ({'config': native_config, 'override_configs': {}},
                                                       {'kind': 'config', 'id': 'fixture'}, {}))
    monkeypatch.setattr(tools, '_validate_rental', lambda settings: None)
    from backend.ai.ai_loop_request import current_request
    request = current_request('b' * 32, {'messages': [{'role': 'user', 'content': REQUEST}]})
    payload, preview = tools._prepare_loop(OWNER, {'name': 'fresh', 'config_name': 'fixture',
        'settings': {'max_rounds': 1, 'goals': {'targets': {'drawdown': .9}}}}, request)
    assert payload['settings']['goals']['targets'] == {}
    assert preview['original_request'] == REQUEST
    assert preview['hard_cpu_constraints'][0]['target'] == .2
    assert not store.list(OWNER)

