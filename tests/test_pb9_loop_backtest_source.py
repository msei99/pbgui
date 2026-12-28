"""HIP-3 Loop backtests receive managed candles through private native queue inputs."""
import copy
from types import SimpleNamespace

import pytest

from backend.loops.pb8_loop_backend import LoopBackend
from backend.loops.pb8_loop_store import LoopStore
from backend.loops.pb9_loop_backtest import NativeBacktestLoopAPI


@pytest.fixture
def bridge(tmp_path, monkeypatch):
    """Use the real Loop bridge with an isolated queue boundary and no native process."""
    calls = []
    root = tmp_path / 'managed-candles'

    def enqueue(body, cancel, **kwargs):
        """Capture the exact immutable native input without writing production data."""
        calls.append((copy.deepcopy(body), copy.deepcopy(kwargs)))
        return {'filename': 'private-test-job'}

    module = SimpleNamespace(_pbgui_data_path=lambda: str(root), _enqueue=enqueue)
    api = NativeBacktestLoopAPI()
    monkeypatch.setattr(api, 'module', lambda: module)
    body = {'name': 'loop_274db439_9e175591', 'operation_id': '9' * 32,
            'loop_identity': {'loop_id': 'a' * 32, 'loop_owner': 'b' * 32, 'loop_observer': False},
            'config': {'config_version': 'v9.0.0',
                       'bot': {'global': {'universe': {'approved_coins': ['xyz:AMZN']}},
                               'long': {'enabled': True}, 'short': {'enabled': False}},
                       'backtest': {'exchanges': ['hyperliquid'], 'ohlcv_source_dir': None,
                                    'hlcvs_data_dir': None, 'offline': True,
                                    'enable_archive_candle_fetch': False,
                                    'gap_tolerance_ohlcvs_minutes': 120}, 'pbgui': {}}}
    return api, module, root, calls, body


@pytest.mark.parametrize('identifier', ['xyz:AMZN', 'xyz:BABA', 'XYZ-AMZN'])
@pytest.mark.parametrize('offline', [False, True])
def test_hip3_queue_uses_managed_source_without_rewriting_input(bridge, identifier, offline):
    """Source-less HIP-3 jobs bypass the unsupported native cache branch using the known root."""
    api, _module, root, calls, body = bridge
    body['config']['bot']['global']['universe']['approved_coins'] = [identifier]
    body['config']['backtest']['offline'] = offline
    before = copy.deepcopy(body)
    assert api.add_to_queue(body)['filename'] == 'private-test-job'
    queued, kwargs = calls[0]
    assert queued['config']['backtest']['ohlcv_source_dir'] == str(root)
    assert queued['config']['backtest'] == {**body['config']['backtest'], 'ohlcv_source_dir': str(root)}
    assert queued['config']['bot'] == body['config']['bot']
    assert kwargs['loop_identity'] == body['loop_identity']
    assert queued['operation_id'] == body['operation_id'] and body == before


@pytest.mark.parametrize('field', ['ohlcv_source_dir', 'hlcvs_data_dir'])
def test_explicit_candle_or_materialized_source_is_preserved(bridge, field):
    """Never replace an authored data source with the managed default."""
    api, module, _root, calls, body = bridge
    body['config']['backtest'][field] = '/explicit/owned-source'
    module._pbgui_data_path = lambda: pytest.fail('Explicit source must not request a default')
    before = copy.deepcopy(body)
    api.add_to_queue(body)
    assert calls[0][0] == before and body == before


def test_non_hip3_backtests_keep_existing_default_policy(bridge):
    """Normal crypto backtests retain native cache behavior and do not read another source."""
    api, module, _root, calls, body = bridge
    body['config']['bot']['global']['universe']['approved_coins'] = ['HYPE']
    body['config']['bot']['global']['universe']['ignored_coins'] = ['xyz:AMZN']
    module._pbgui_data_path = lambda: pytest.fail('Normal crypto policy must stay unchanged')
    before = copy.deepcopy(body)
    api.add_to_queue(body)
    assert calls[0][0] == before and body == before


def test_scenario_only_hip3_selection_gets_the_same_managed_source(bridge):
    """Native dotted scenario overrides cannot lose the HIP-3 data handoff."""
    api, _module, root, calls, body = bridge
    body['config']['bot']['global']['universe']['approved_coins'] = ['HYPE']
    body['config']['backtest'].update(suite_enabled=True, scenarios=[{
        'label': 'stock', 'overrides': {'bot.global.universe.approved_coins': ['xyz:AMZN']}}])
    before = copy.deepcopy(body)
    api.add_to_queue(body)
    assert calls[0][0]['config']['backtest']['ohlcv_source_dir'] == str(root)
    assert body == before


@pytest.mark.parametrize('observer', [False, True])
def test_validation_projection_then_native_enqueue_binds_local_data(bridge, tmp_path, observer):
    """Exercise the actual private validation projection after a worker-owned source path."""
    api, _module, root, calls, body = bridge
    initial = copy.deepcopy(body['config'])
    record = {'initial_config': initial, 'comparison': copy.deepcopy(initial['backtest'])}
    candidate = copy.deepcopy(initial)
    candidate['backtest']['ohlcv_source_dir'] = '/work/input/ohlcv'
    before = copy.deepcopy((record, candidate))
    backend = LoopBackend(tmp_path, LoopStore(tmp_path / 'loops'), runtime='v9')
    body['config'] = backend.validation_config(record, {'config': candidate})
    body['loop_identity']['loop_observer'] = observer
    api.add_to_queue(body)
    assert calls[0][0]['config']['backtest']['ohlcv_source_dir'] == str(root)
    assert calls[0][1]['loop_identity']['loop_observer'] is observer
    assert (record, candidate) == before
