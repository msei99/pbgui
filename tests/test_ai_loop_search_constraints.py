"""Reviewed PB9 order-size ceilings remain invariant across optimizer experiments."""
import asyncio
import copy
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from backend.ai.ai_loop_hard_constraints import required_search_constraints
from backend.ai.ai_loop_search_constraints import validate_search_constraints
from backend.loops.loop_runtime import LoopRuntime
from backend.loops.pb8_loop_bounds import diagnose, validate_response
from backend.loops.pb8_loop_controller import LoopController
from backend.loops.pb8_loop_evidence import LoopAIPause
from backend.loops.pb8_loop_store import LoopStore
from tests.test_ai_loop_hard_constraints import settings, OWNER
from tests.test_pb9_ai_loops import native_config

REQUEST = 'base_qty_fraction höchstens 0.10; entry_qty_exposure_coefficient <= 0.75'
CAPS = {'base_qty_fraction': .1, 'entry_qty_exposure_coefficient': .75}


@pytest.fixture
def bounded(native_config):
    """Keep explicit seeds and shared native bounds inside both independently reviewed caps."""
    native_config['bot']['portfolio']['strategy_kind'] = 'ema_anchor'
    anchor = native_config['bot']['global']['strategy'].setdefault('ema_anchor', {})
    anchor.update(base_qty_fraction=.06, entry_qty_exposure_coefficient=.59)
    native_config['optimize']['bounds'] = {'global': {'strategy': {'ema_anchor': {
        'base_qty_fraction': [.01, .08], 'entry_qty_exposure_coefficient': [0, .75]}}}}
    return native_config


@pytest.mark.parametrize('text', [REQUEST,
    'Maximum base_qty_fraction: 0.1. Max entry_qty_exposure_coefficient 0.75.',
    '`base_qty_fraction` ≤ **0,10**; entry_qty_exposure_coefficient höchstens 0,75',
    'at most 10% base_qty_fraction; entry_qty_exposure_coefficient <= 75%'])
def test_reviewed_contract_is_explicit_numeric_and_native_only(bounded, text):
    """Recognize named caps without accepting assistant-added hidden ceilings or PB8 aliases."""
    result = required_search_constraints(settings(text), bounded)
    assert {item['parameter'].split('.')[-1]: item['maximum'] for item in result} == CAPS
    assert required_search_constraints(settings(text), {'config_version': 'v8.2.1'}) == []
    assert required_search_constraints(settings('Find frequent small entries.'), bounded) == []


@pytest.mark.parametrize('text', ['base_qty_fraction <= 0.1; base_qty_fraction <= 0.2',
    'base_qty_fraction <= 0.1e-1', 'entry_qty_exposure_coefficient höchstens unknown',
    'at most 0.1e-1 base_qty_fraction', 'höchstens unknown entry_qty_exposure_coefficient',
    'base_qty_fraction < 0.1', 'base_qty_fraction <= -1'])
def test_conflicting_or_ambiguous_numeric_caps_are_rejected(bounded, text):
    """Do not guess, silently truncate a value or choose between two different hard maxima."""
    with pytest.raises(ValueError):
        required_search_constraints(settings(text), bounded)


@pytest.mark.parametrize('parameter', CAPS)
@pytest.mark.parametrize('scope', ['global', 'long', 'short'])
@pytest.mark.parametrize('location', ['seed', 'bounds'])
def test_authored_scalar_and_bound_endpoints_cannot_exceed_cap(bounded, parameter, scope, location):
    """Shadowing and currently disabled sides cannot hide an authored violation."""
    value = CAPS[parameter] + .01
    root = bounded['bot'] if location == 'seed' else bounded['optimize']['bounds']
    root.setdefault(scope, {}).setdefault('strategy', {}).setdefault('ema_anchor', {})[parameter] = (
        value if location == 'seed' else [0, value])
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        validate_search_constraints(settings(REQUEST), bounded)


@pytest.mark.parametrize('location', ['fixed', 'scenario', 'coin'])
@pytest.mark.parametrize('style', ['leaf', 'parent', 'nested'])
@pytest.mark.parametrize('parameter', CAPS)
def test_override_paths_cannot_evade_caps(bounded, location, style, parameter):
    """Every native patch representation is checked before a backend can prepare work."""
    value = CAPS[parameter] + .01
    patch = ({'bot.long.strategy.ema_anchor.' + parameter: value} if style == 'leaf' else
             {'bot.long.strategy.ema_anchor': {parameter: value}} if style == 'parent' else
             {'bot': {'long': {'strategy': {'ema_anchor': {parameter: value}}}}})
    if location == 'fixed':
        bounded['optimize']['fixed_runtime_overrides'] = patch
    elif location == 'scenario':
        bounded['backtest']['scenarios'] = [{'overrides': patch}]
    else:
        bounded['coin_overrides'] = {'HYPE': patch}
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        validate_search_constraints(settings(REQUEST), bounded)


def test_parent_reset_and_combined_overlays_cannot_restore_unknown_defaults(bounded):
    """Two individually safe replacements may remove both shared and side values together."""
    bounded['bot']['long']['strategy'] = {'ema_anchor': {'base_qty_fraction': .05}}
    bounded['coin_overrides'] = {'HYPE': {'bot.global.strategy.ema_anchor': {'offset_base': .03}}}
    validate_search_constraints(settings('base_qty_fraction <= 0.10'), bounded)
    bounded['backtest']['scenarios'] = [{'overrides': {'bot.long.strategy.ema_anchor': {'offset_base': .02}}}]
    with pytest.raises(ValueError, match='must be explicit'):
        validate_search_constraints(settings('base_qty_fraction <= 0.10'), bounded)


def test_scenario_cannot_activate_an_unverified_inactive_side(bounded):
    """An overlay-enabled side is checked even when the initial direction was long-only."""
    bounded['bot']['long']['strategy'] = {'ema_anchor': {'base_qty_fraction': .05}}
    bounded['backtest']['scenarios'] = [{'overrides': {
        'bot.global.strategy.ema_anchor': {'offset_base': .03}, 'bot.short.enabled': True}}]
    with pytest.raises(ValueError, match='must be explicit'):
        validate_search_constraints(settings('base_qty_fraction <= 0.10'), bounded)


def test_parent_override_composition_is_order_independent_for_admission(bounded):
    """Do not depend on a shadowing order to hide a reset to an unverified default."""
    bounded['bot']['long']['strategy'] = {'ema_anchor': {'base_qty_fraction': .05}}
    bounded['coin_overrides'] = {'HYPE': {'bot.global.strategy.ema_anchor': {'offset_base': .03},
                                        'bot.long.strategy.ema_anchor.base_qty_fraction': .04}}
    bounded['backtest']['scenarios'] = [{'overrides': {'bot.long.strategy.ema_anchor': {'offset_base': .02}}}]
    with pytest.raises(ValueError, match='must be explicit'):
        validate_search_constraints(settings('base_qty_fraction <= 0.10'), bounded)


def test_only_endpoints_count_and_missing_bounds_do_not_remove_seed_guard(bounded):
    """A quantization step is not exposure; fixed valid values need no search interval."""
    bounded['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'] = [.01, .08, 1]
    validate_search_constraints(settings(REQUEST), bounded)
    bounded['optimize']['bounds'] = {}
    validate_search_constraints(settings(REQUEST), bounded)
    bounded['bot']['global']['strategy']['ema_anchor']['base_qty_fraction'] = .2
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        validate_search_constraints(settings(REQUEST), bounded)


def test_initial_search_range_can_expand_within_reviewed_cap(bounded):
    """Do not confuse the starting 0.08 bound with the user's independently stated 0.10 ceiling."""
    before = copy.deepcopy(bounded)
    bounded['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'][1] = .1
    validate_search_constraints(settings(REQUEST), bounded)
    assert before['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'][1] == .08


def test_native_variant_rejected_before_helper_or_save(bounded, monkeypatch):
    """All provider decisions use the same native validator before any paid backend work."""
    from backend.loops.pb9_loop_policy import validate_change
    original = copy.deepcopy(bounded)
    bounded['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'][1] = .11
    helper = Mock()
    monkeypatch.setattr(LoopRuntime, 'prepare', helper)
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        validate_change({'settings': settings(REQUEST), 'initial_config': original}, bounded, {})
    helper.assert_not_called()


@pytest.mark.parametrize('value', [None, False, '0.1', float('inf'), float('nan')])
def test_non_numeric_or_unverifiable_seed_fails_closed(bounded, value):
    """Missing defaults, strings and booleans cannot stand in for a verified policy value."""
    bounded['bot']['global']['strategy']['ema_anchor']['base_qty_fraction'] = value
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        validate_search_constraints(settings(REQUEST), bounded)


def test_launch_guard_runs_before_any_backend_save_or_rental(tmp_path, bounded, monkeypatch):
    """Persisted job inputs are rechecked even if the earlier proposal was admitted."""
    from backend.loops.pb8_loop_backend import LoopBackend
    bounded['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'][1] = .11
    api = SimpleNamespace(_save_config_bundle=Mock())
    monkeypatch.setattr(LoopRuntime, 'api', lambda *args: api)
    backend = LoopBackend(tmp_path, SimpleNamespace(), runtime='v9')
    monkeypatch.setattr(backend, 'authorized', lambda *args, **kwargs: None)
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        backend.prepare({'settings': settings(REQUEST)}, {'kind': 'optimizer', 'config': bounded,
            'overrides': {}, 'name': 'isolated', 'operation': 'isolated'})
    api._save_config_bundle.assert_not_called()


def test_approval_preview_and_read_diagnostics_disclose_both_caps(tmp_path, bounded, monkeypatch):
    """Bind exact original text to a reviewable contract without saving or launching work."""
    from backend.ai.ai_capabilities import AICapabilityService
    from backend.ai.ai_loop_tools import AILoopTools
    from backend.ai.ai_loop_request import current_request
    from api.loop_optimizer_engine import LoopStart
    from backend.loops.loop_review_context import project_loop_review_context
    caps = AICapabilityService(tmp_path / 'ai')
    tools = AILoopTools(caps, runtime='v9')
    store = LoopStore(tmp_path / 'loops')
    runtime = SimpleNamespace(LoopStart=LoopStart, _controller=SimpleNamespace(store=store),
        migrate_loop_bundle=lambda bundle: bundle, config_defaults=lambda config: {})
    monkeypatch.setattr(tools, '_runtime', lambda: runtime)
    monkeypatch.setattr(tools, '_source', lambda *args: ({'config': bounded, 'override_configs': {}},
                                                       {'kind': 'config', 'id': 'fixture'}, {}))
    monkeypatch.setattr(tools, '_validate_rental', lambda settings: None)
    request = current_request('b' * 32, {'messages': [{'role': 'user', 'content': REQUEST}]})
    args = {'name': 'fresh', 'config_name': 'fixture', 'settings': {'max_rounds': 1}}
    payload, preview = tools._prepare_loop(OWNER, args, request)
    assert preview['protected_search_constraints'] == required_search_constraints(settings(REQUEST), bounded)
    assert payload['settings']['goals']['text'] == REQUEST
    context = project_loop_review_context({'settings': payload['settings'], 'initial_config': bounded})
    assert context['protected_search_constraints']['status'] == 'validated'
    assert not store.list(OWNER)
    bounded['bot']['global']['strategy']['ema_anchor']['base_qty_fraction'] = .11
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        tools._prepare_loop(OWNER, args, request)
    context = project_loop_review_context({'settings': payload['settings'], 'initial_config': bounded})
    assert context['protected_search_constraints']['status'] == 'blocked'


def boundary_fixture(bounded, high):
    """Make independently qualified native candidates press both upper endpoints."""
    for parameter, maximum in CAPS.items():
        value = maximum if high == 'at' else maximum - .001
        bounded['bot']['global']['strategy']['ema_anchor'][parameter] = value
        bounded['optimize']['bounds']['global']['strategy']['ema_anchor'][parameter] = [0, value]
    row = {'settings': settings(REQUEST), 'initial_config': bounded,
           'rubric': [{'metrics': ['gain'], 'target': None, 'direction': 'max'}],
           'jobs': [{'kind': 'optimizer', 'operation': 'o', 'round': 0, 'config': bounded},
                    {'kind': 'validation', 'operation': 'v', 'candidate': {
                        'config': bounded, 'optimizer_job': 'o', 'overrides': {}}}]}
    options = {'v': {'per_report': [{'gain': 2}], 'assessment': {
        'comparable': True, 'hard_targets_met': True, 'simulation_complete': True}}}
    return row, options


@pytest.mark.parametrize('high', ['at', 'below'])
def test_boundary_diagnostics_never_recommend_crossing_caps(bounded, monkeypatch, high):
    """At a cap retain it; just below it suggest only the remaining admissible movement."""
    monkeypatch.setattr('backend.loops.pb9_loop_policy.bound_domains', lambda config: {})
    row, options = boundary_fixture(bounded, high)
    report = diagnose(row, options)
    signals = [item for item in report['parameters'] if item['edge'] == 'upper']
    assert len(signals) == 2
    for signal in signals:
        maximum = CAPS[signal['parameter'].split('.')[-1]]
        assert signal['user_ceiling'] == maximum
        assert signal['suggested_endpoint'] <= maximum
        assert signal['protected'] is (high == 'at')
        if high == 'at':
            assert signal['minimum_adjustment'] == 0
            assert not signal['batch_recommended'] and not signal['batch_required']
    variant = {'config': copy.deepcopy(bounded), 'experiment': {'purpose': 'explore'},
               'boundary_response': [{'id': item['id'], 'action': 'retain', 'reason': 'Respect reviewed ceiling'}
                                     for item in report['parameters']]}
    validate_response(row, report, variant)
    variant['config']['optimize']['bounds']['global']['strategy']['ema_anchor']['base_qty_fraction'][1] = .11
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        validate_response(row, report, variant)


def test_bad_persisted_initial_policy_blocks_tick_and_start_without_ai(tmp_path, bounded):
    """Restored runs fail closed before an AI call, job creation or rental; no results change."""
    bounded['bot']['global']['strategy']['ema_anchor']['base_qty_fraction'] = .11
    store = LoopStore(tmp_path / 'loops')
    row = store.create(OWNER, settings(REQUEST), bounded, {}, {}, [], bounded['backtest'])
    backend = SimpleNamespace()
    controller = LoopController(tmp_path, store=store, backend=backend, ai=SimpleNamespace(), runtime='v9')
    decision = AsyncMock()
    controller.decision = decision
    with pytest.raises(LoopAIPause, match='reviewed search ceiling'):
        asyncio.run(controller._tick(row))
    decision.assert_not_called()
    store.update(OWNER, row['id'], lambda value: value.update(status='queued'))
    before = store.read(OWNER, row['id'])
    with pytest.raises(ValueError, match='reviewed search ceiling'):
        controller.action(OWNER, row['id'], 'start')
    assert store.read(OWNER, row['id']) == before
