"""Generic native parameter editing without granting file or runtime permissions."""
import copy
import json
from pathlib import Path

import pytest
from fastapi import HTTPException

from backend.ai.ai_config_parameters import replace_parameter
from backend.ai.ai_pb9_backtests import _variant


@pytest.fixture
def config():
    """Use the actual native registry fixture rather than invented tuning fields."""
    return json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())['template']


@pytest.mark.parametrize('path,value', [
    ('backtest.balance_sample_divider', 1),
    ('/backtest/exchanges', ['binance']),
    ('/backtest/exchanges/0', 'hyperliquid'),
    ('backtest.start_date', '2025-01-01'),
    ('backtest.starting_balance', 12345),
    ('optimize.iters', 231),
    ('optimize.write_all_results', False),
    ('optimize.scoring', ['drawdown_max_fraction_strategy_equity']),
    ('optimize.population_size', 12),
    ('live.account.leverage', 3),
    ('logging.level', 2),
    ('monitor.enabled', False),
    ('bot.global.risk.max_positions', 3),
])
def test_native_parameter_types_and_source_preservation(config, path, value):
    """Permit parameter families generically while preserving the rest of the snapshot."""
    original = copy.deepcopy(config)
    result, detail = replace_parameter(config, path, value)
    assert config == original
    assert detail['after'] == value
    parts = detail['path'].split('.')
    parent = original
    for part in parts[:-1]:
        parent = parent[int(part)] if isinstance(parent, list) else parent[part]
    if isinstance(parent, list):
        parent[int(parts[-1])] = value
    else:
        parent[parts[-1]] = value
    assert result == original


def test_optional_field_uses_native_default_without_hydrating_source(config):
    """Only the requested optional field is added, not all defaults or a new schema key."""
    source = {'bot': {}, 'backtest': {'starting_balance': 1000.0}}
    result, detail = replace_parameter(source, 'backtest.balance_sample_divider', 1, template=lambda: config)
    assert result == {**source, 'backtest': {**source['backtest'], 'balance_sample_divider': 1}}
    assert detail['before'] == config['backtest']['balance_sample_divider']
    assert detail['before_is_native_default'] and detail['kind'] == 'added'
    assert 'balance_sample_divider' not in source['backtest']
    with pytest.raises(HTTPException, match='absent'):
        replace_parameter(source, 'backtest.invented_setting', 1, template=lambda: config)


@pytest.mark.parametrize('path,value', [
    ('backtest.balance_sample_divider', True),
    ('backtest.balance_sample_divider', '1'),
    ('backtest.balance_sample_divider', 1.5),
    ('backtest.balance_sample_divider', float('nan')),
    ('backtest.balance_sample_divider', float('inf')),
    ('optimize.scoring', {'wrong': 'shape'}),
    ('pbgui.execution', {'mode': 'cloud'}),
    ('config_version', '999'),
    ('/backtest/base_dir', '/tmp/escape'),
    ('/logging/dir', '/tmp/escape'),
    ('/monitor/root_dir', '/tmp/escape'),
    ('/live/api/api_key', 'secret'),
    ('/live/account/user', 'someone'),
    ('/live/account/credential', 'secret'),
    ('/backtest/organillo_csv', '/tmp/escape.csv'),
    ('backtest..starting_balance', 3),
    ('/backtest/~2', 3),
    ('/backtest/exchanges/-1', 'binance'),
    ('/backtest/exchanges/01', 'binance'),
    ('/backtest/exchanges/99', 'binance'),
    ('/bot/global/risk', {'max_positions': 3, 'secret': 'hidden'}),
])
def test_reject_unsafe_or_wrongly_typed_changes(config, path, value):
    """Neither broad parameter coverage nor parent replacement can smuggle protected data."""
    with pytest.raises(HTTPException):
        replace_parameter(config, path, value)


def test_parent_replacement_cannot_remove_protected_binding(config):
    """A path-bearing parent cannot hide the deletion of its runtime binding."""
    with pytest.raises(HTTPException):
        replace_parameter(config, 'backtest', {'starting_balance': 2})
    with pytest.raises(HTTPException):
        replace_parameter(config, '/live/account', {'leverage': 3, 'user': 'hidden'})


def test_variant_can_group_lists_switches_and_backtest_parameters(config):
    """Explicit variants support generic values; autonomous studies keep their strategy envelope."""
    changes = [{'path': 'backtest.balance_sample_divider', 'value': 1},
               {'path': 'backtest.exchanges', 'value': ['binance']},
               {'path': 'monitor.enabled', 'value': False}]
    result, detail = _variant(config, {'changes': changes}, config_parameters=True)
    assert result['backtest']['balance_sample_divider'] == 1
    assert result['backtest']['exchanges'] == ['binance']
    assert len(detail['changes']) == 3
    with pytest.raises(HTTPException):
        _variant(config, changes[0])


def test_declared_float_integer_and_nullable_types(config):
    """Native declarations prevent integer truncation without rejecting fractional balances."""
    metadata = json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())
    updated, _ = replace_parameter(config, 'backtest.starting_balance', 12345.5, template=metadata)
    assert updated['backtest']['starting_balance'] == 12345.5
    for path, value in [('backtest.balance_sample_divider', 1.5),
                        ('backtest.balance_sample_divider', None),
                        ('optimize.population_size', 1.5)]:
        with pytest.raises(HTTPException):
            replace_parameter(config, path, value, template=metadata)
    config['optimize']['population_size'] = 128
    result, _ = replace_parameter(config, 'optimize.population_size', None, template=metadata)
    assert result['optimize']['population_size'] is None


def test_overlapping_variants_and_pointer_aliases_are_rejected(config):
    """Every displayed change is independent and survives into the reviewed config."""
    for changes in [
        [{'path': 'backtest.balance_sample_divider', 'value': 1},
         {'path': '/backtest/balance_sample_divider', 'value': 2}],
        [{'path': 'backtest.exchanges', 'value': ['hyperliquid']},
         {'path': '/backtest/exchanges/0', 'value': 'bybit'}],
    ]:
        with pytest.raises(HTTPException, match='overlapping'):
            _variant(config, {'changes': changes}, config_parameters=True)


def test_all_model_catalogs_advertise_generic_parameter_values(tmp_path):
    """Every provider gets the same expanded edit schema, including grouped edits."""
    from backend.ai.ai_capabilities import AICapabilityService
    caps = AICapabilityService(tmp_path / 'ai')
    tools = {tool['name']: tool for tool in caps.messages_tools()}
    drafts = tools['prepare_pb9_backtest_drafts']['input_schema']['properties']['changes']['items']
    variants = tools['propose_pb9_backtest_variants']['input_schema']['properties']['variants']['items']
    for edit in (drafts, variants['anyOf'][0], variants['anyOf'][1]['properties']['changes']['items']):
        assert {item['type'] for item in edit['properties']['value']['anyOf']} == {
            'number', 'boolean', 'string', 'array', 'object', 'null'}
        assert edit['properties']['path']['maxLength'] == 512
    assert 'balance_sample_divider' in tools['propose_pb9_backtest_variants']['description']


def test_native_field_registry_is_bounded_and_paged(tmp_path, monkeypatch):
    """The assistant can discover types without dumping the complete registry into every request."""
    from types import SimpleNamespace
    from backend.ai.ai_capabilities import AICapabilityService
    caps = AICapabilityService(tmp_path / 'ai')
    metadata = json.loads((Path(__file__).parent / 'fixtures/pb9_optimize_metadata.json').read_text())
    monkeypatch.setattr(caps, '_optimizer_api', lambda version: SimpleNamespace(
        native=SimpleNamespace(metadata=lambda: metadata)))
    result = caps._get_optimizer_metadata({'version': 'v9', 'section': 'fields', 'offset': 0, 'limit': 2})
    assert len(result['metadata']['fields']) == 2
    assert result['pagination']['total'] == len(metadata['fields'])
    assert result['pagination']['next_offset'] == 2
    assert 'fields' not in caps._get_optimizer_metadata({'version': 'v9'})['metadata']
