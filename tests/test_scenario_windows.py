"""Explicit training/holdout plans survive validation and result collection."""
import copy
import json
from types import SimpleNamespace

import pytest

from backend.optimize.scenario_templates import generate_scenario_template, ScenarioTemplateError
from backend.optimize.scenario_windows import build_validation_plan, validation_holdouts, VALIDATION_PLAN_FILENAME


def _payload():
    """Provide two training windows surrounding a distributed holdout."""
    return {'template': 'rolling_windows', 'start_date': '2024-01-01', 'end_date': '2024-12-31',
            'reducer': {'default': 'median', 'drawdown_worst_strategy_eq': 'max'},
            'windows': [dict(id=key, label=key, role=role, start_date=start, end_date=end,
                             scenario={'coins': ['ETH']}) for key, role, start, end in [
                ('train_a', 'training', '2024-01-01', '2024-03-31'),
                ('holdout_a', 'holdout', '2024-04-01', '2024-04-30'),
                ('train_b', 'training', '2024-05-01', '2024-12-31')]]}


@pytest.mark.parametrize('distribution', ['evenly_spaced', 'full_range'])
@pytest.mark.parametrize('placement', ['end', 'distributed'])
def test_distribution_round_trip_keeps_holdouts_out_of_training(tmp_path, distribution, placement):
    """Both generated and explicitly applied plans preserve distributed Holdout provenance."""
    payload = dict(template='walk_forward', distribution=distribution, start_date='2025-01-16',
                   end_date='2026-12-16', training_windows=4, holdout_windows=2,
                   window_days=90, stride_days=90, holdout_placement=placement)
    generated = generate_scenario_template(payload)
    windows = []
    for role, key in [('training', 'training_scenarios'), ('holdout', 'holdout_scenarios')]:
        for index, scenario in enumerate(generated[key]):
            windows.append(dict(id=f'{role}_{index}', label=scenario['label'], role=role,
                                start_date=scenario['start_date'], end_date=scenario['end_date'], scenario=scenario))
    explicit = generate_scenario_template(dict(payload, windows=windows))
    assert explicit['parameters']['distribution'] == distribution
    assert explicit['parameters']['holdout_placement'] == placement
    for preview in (generated, explicit):
        config = {'backtest': {'suite_enabled': True, 'scenarios': preview['training_scenarios']},
                  'pbgui': {'scenario_template': preview['provenance']}}
        plan = build_validation_plan(config)
        assert plan['holdout_scenarios'] == generated['holdout_scenarios']
        (tmp_path/VALIDATION_PLAN_FILENAME).write_text(json.dumps(plan))
        assert validation_holdouts(tmp_path) == generated['holdout_scenarios']
        assert all(not s['label'].startswith('holdout_') for s in config['backtest']['scenarios'])


@pytest.mark.parametrize('distribution', ['evenly_spaced', 'full_range'])
def test_old_frozen_distribution_retains_implicit_holdout_positions(distribution):
    """Old generated plans replay their original Holdouts without adopting a new default."""
    preview = generate_scenario_template(dict(template='walk_forward', distribution=distribution,
        holdout_placement='distributed', start_date='2025-01-16', end_date='2026-12-16',
        window_days=90, stride_days=90, training_windows=4, holdout_windows=1))
    preview['provenance']['parameters'].pop('holdout_placement')
    config = {'backtest': {'suite_enabled': True, 'scenarios': preview['training_scenarios']},
              'pbgui': {'scenario_template': preview['provenance']}}
    original = copy.deepcopy(config)
    restored = build_validation_plan(config)
    assert restored['holdout_scenarios'] == preview['holdout_scenarios']
    assert config == original


def test_distributed_windows_preserve_reducer_and_metadata(tmp_path):
    """Only training is exported, while holdouts remain available in result metadata."""
    payload = _payload()
    result = generate_scenario_template(payload)
    assert result['reducer'] == payload['reducer']
    assert [s['label'] for s in result['training_scenarios']] == ['train_a', 'train_b']
    assert all(s['coins'] == ['ETH'] for s in result['training_scenarios'])
    plan = build_validation_plan({'pbgui': {'scenario_template': result['provenance']}})
    (tmp_path / VALIDATION_PLAN_FILENAME).write_text(json.dumps(plan))
    assert validation_holdouts(tmp_path) == result['holdout_scenarios']
    assert plan['parameters']['windows'] == result['parameters']['windows']


@pytest.mark.parametrize('change', ['overlap', 'outside', 'duplicate', 'role', 'no_training'])
def test_reject_invalid_window_plans(change):
    """Invalid roles, bounds, names and training/holdout leakage fail before Apply."""
    payload = _payload()
    if change == 'overlap':
        payload['windows'][1]['start_date'] = '2024-03-30'
    elif change == 'outside':
        payload['windows'][0]['start_date'] = '2023-12-31'
    elif change == 'duplicate':
        payload['windows'][1]['id'] = payload['windows'][0]['id']
    elif change == 'role':
        payload['windows'][0]['role'] = 'unknown'
    else:
        for item in payload['windows']:
            item['role'] = 'holdout'
    with pytest.raises(ScenarioTemplateError):
        generate_scenario_template(payload)


def test_training_overlap_allowed_but_sweep_rejects_it():
    """Overlapping training remains useful except for chronological Sweep accounting."""
    payload = _payload()
    payload['windows'] = [payload['windows'][0], copy.deepcopy(payload['windows'][0])]
    payload['windows'][1].update(id='other', label='other')
    assert 'overlap' in generate_scenario_template(payload)['warnings'][0]
    payload['template'] = 'sweep_cycles'
    with pytest.raises(ScenarioTemplateError, match='Sweep'):
        generate_scenario_template(payload)


def test_runner_persists_generic_validation_without_fake_sweep(tmp_path, monkeypatch):
    """The detached runner stores generic holdouts without inventing a Sweep plan."""
    from backend.pb8 import pb8_optimize_runner as runner
    folder = tmp_path / 'optimize_results' / 'one'
    folder.mkdir(parents=True)
    monkeypatch.setattr(runner.psutil, 'Process', lambda *_: SimpleNamespace(open_files=lambda: [SimpleNamespace(path=str(folder / 'all_results.bin'))]))
    plan = generate_scenario_template(_payload())['provenance']
    assert runner._persist_open_sweep_plan(tmp_path, {'_validation_windows': plan, '_sweep_cycles': None})
    assert validation_holdouts(folder) == plan['holdout_scenarios']
    assert not (folder / '.pbgui_sweep_cycles.json').exists()


def test_sweep_dragged_roles_keep_two_distributed_holdouts(tmp_path):
    """Applying eight dragged Sweep windows retains six training and two holdouts."""
    from datetime import date, timedelta

    start = date(2026, 1, 16)
    windows = []
    for index in range(8):
        left = start + timedelta(days=30 * index)
        right = left + timedelta(days=29)
        prefix = 'holdout' if index == 7 else 'train'
        windows.append(dict(id=f'w{index}', label=f'{prefix}_{index+1:02d}_{left:%Y%m%d}_30d',
                            role='holdout' if index in (1, 4) else 'training',
                            start_date=left.isoformat(), end_date=right.isoformat()))
    result = generate_scenario_template(dict(template='sweep_cycles', windows=windows,
        start_date='2026-01-01', end_date='2026-09-12'))
    assert len(result['training_scenarios']) == 6
    assert all(s['label'].startswith('train_') for s in result['training_scenarios'])
    assert [s['start_date'] for s in result['holdout_scenarios']] == ['2026-02-15', '2026-05-16']
    assert all(s['label'].startswith('holdout_') for s in result['holdout_scenarios'])
    plan = build_validation_plan({'pbgui': {'scenario_template': result['provenance']}})
    (tmp_path / VALIDATION_PLAN_FILENAME).write_text(json.dumps(plan))
    assert validation_holdouts(tmp_path) == result['holdout_scenarios']


@pytest.mark.parametrize('template,exchange_mode', [('walk_forward', 'inherit'),
                                                   ('walk_forward', 'per_exchange'), ('sweep_cycles', 'inherit')])
def test_generated_contract_one_retains_holdouts(tmp_path, template, exchange_mode):
    """AI-generated date plans retain independently regenerated holdouts in results."""
    preview = generate_scenario_template({'template': template, 'start_date': '2024-12-12',
        'end_date': '2026-10-03', 'window_days': 132, 'stride_days': 132,
        'training_windows': 4, 'holdout_windows': 1,
        'exchange_mode': exchange_mode, 'exchanges': ['bybit', 'hyperliquid']})
    assert preview['provenance']['contract_version'] == 1
    config = {'pbgui': {'scenario_template': preview['provenance']},
              'backtest': {'suite_enabled': True, 'scenarios': preview['training_scenarios']}}
    plan = build_validation_plan(config)
    assert plan['holdout_scenarios'] == preview['holdout_scenarios']
    assert {row['start_date'] for row in plan['holdout_scenarios']} == {'2026-05-25'}
    (tmp_path / VALIDATION_PLAN_FILENAME).write_text(json.dumps(plan))
    assert validation_holdouts(tmp_path) == preview['holdout_scenarios']
    config['pbgui']['scenario_template']['holdout_scenarios'] = []
    assert build_validation_plan(config)['holdout_scenarios'] == preview['holdout_scenarios']
    config['backtest']['scenarios'][0] = copy.deepcopy(preview['holdout_scenarios'][0])
    with pytest.raises(ScenarioTemplateError, match='no longer match training'):
        build_validation_plan(config)
