"""Generation-isolated AI Backtest curve reads with synthetic managed artifacts."""

import asyncio
import json
from pathlib import Path

import numpy as np
import pytest
from fastapi import HTTPException

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService


@pytest.fixture
def native_curve(tmp_path, monkeypatch):
    """Use the real PB9 result index and NPZ reader without local runtime access."""
    from api import backtest_v8, backtest_v9
    from backend.backtest import backtest_result_index

    monkeypatch.setattr(backtest_v9, 'PBGDIR', tmp_path)
    monkeypatch.setattr(backtest_result_index, 'PBGDIR', tmp_path)
    def reject_legacy(**kwargs):
        """PB9 must never enumerate PB8 results."""
        pytest.fail('PB9 read used the PB8 result namespace')
    monkeypatch.setattr(backtest_v8, 'get_results', reject_legacy)
    directory = tmp_path / 'data/bt_v9_results/hype/combined/run'
    directory.mkdir(parents=True)
    config = {'config_version': 'v9.0.0', 'backtest': {'starting_balance': 1000,
              'exchanges': ['bybit'], 'start_date': '2025-01-01', 'end_date': '2025-01-02'},
              'bot': {'portfolio': {'strategy_kind': 'ema_anchor'}, 'long': {'enabled': True}}}
    (directory / 'config.json').write_text(json.dumps(config))
    (directory / 'analysis.json').write_text(json.dumps({
        'cagr_fraction_strategy_equity': 0.42, 'drawdown_max_fraction_strategy_equity': 0.2,
        'private_path': '/private/not-for-model',
    }))
    np.savez(directory / 'balance_and_equity.npz', schema_version=np.int64(1),
             timestamp_ms=1735689600000 + np.arange(21, dtype=np.int64) * 60000,
             usd_total_balance=np.arange(21, dtype=float),
             usd_total_equity=1000 + np.arange(21, dtype=float))
    (directory / 'fills.csv').write_text(
        'timestamp,symbol,side,price,qty,pnl,api_key\n'
        '2025-01-01T00:00:00Z,HYPE,long,10,2,0,never-forward\n')
    service = AICapabilityService(tmp_path / 'ai')
    return service, directory


def test_native_curve_is_read_through_public_ai_dispatch(native_curve):
    """List and read the exact native result, retaining endpoints and safe fills."""
    service, directory = native_curve
    originals = {path.name: path.read_bytes() for path in directory.iterdir()}
    async def scenario():
        """Exercise the same provider-independent calls used by PBGui AI."""
        listing = await service.dispatch('a' * 32, 'b' * 32, 'list_backtests', {'version': 'v9'})
        assert listing['returned'] == 1
        resource = listing['backtests'][0]['resource']
        assert resource.startswith('pbgui://backtest/v9/')
        result = await service.dispatch('a' * 32, 'b' * 32, 'get_backtest_projection', {
            'version': 'v9', 'resource': resource, 'max_points': 5, 'max_fills': 1,
        })
        assert result['resource'] == resource
        assert result['metrics']['drawdown_max_fraction_strategy_equity'] == 0.2
        assert result['metrics']['cagr_fraction_strategy_equity'] == 0.42
        assert result['time_alignment']['equity_and_fills'] == 'Native stored timestamps, not relabelled by PBGui.'
        assert 'do not assume a one-minute shift' in result['time_alignment']['warning']
        curve = result['equity']
        assert curve['scanned'] == 21 and curve['truncated'] is True
        assert len(curve['rows']) == 5
        assert curve['rows'][0] == {'timestamp': '2025-01-01T00:00:00+00:00',
                                    'usd_total_balance': 0.0, 'usd_total_equity': 1000.0}
        assert curve['rows'][-1]['usd_total_equity'] == 1020.0
        assert result['fills']['rows'][0]['symbol'] == 'HYPE'
        assert '/private' not in json.dumps(result)
        assert str(directory) not in json.dumps(result)
        assert 'never-forward' not in json.dumps(result)
        json.dumps(result, allow_nan=False)
        await service.shutdown()
    asyncio.run(scenario())
    assert originals == {path.name: path.read_bytes() for path in directory.iterdir()}


@pytest.mark.parametrize('points', [0, 1, 21, 1000])
def test_native_equity_projection_limits(native_curve, points):
    """Zero skips the artifact, one keeps the final point, larger limits stay bounded."""
    service, directory = native_curve
    result = service._native_backtest_equity(directory, points)
    assert len(result['rows']) == min(points, 21)
    if points:
        assert result['rows'][-1]['usd_total_equity'] == 1020
    else:
        assert result['scanned'] == 0


def test_native_equity_rejects_links_and_invalid_npz(native_curve, tmp_path):
    """The native reader remains fail-closed and never follows a substituted artifact."""
    service, directory = native_curve
    artifact = directory / 'balance_and_equity.npz'
    artifact.unlink()
    assert service._native_backtest_equity(directory, 5)['status'] == 'unavailable'
    external = tmp_path / 'external.npz'
    external.write_bytes(b'not a native archive')
    artifact.symlink_to(external)
    with pytest.raises(HTTPException):
        service._native_backtest_equity(directory, 5)
    artifact.unlink()
    artifact.write_bytes(b'not a native archive')
    with pytest.raises(HTTPException):
        service._native_backtest_equity(directory, 5)


def test_native_result_resources_cannot_cross_versions_or_outlive_result(native_curve):
    """Opaque IDs must resolve to a currently managed result of the requested generation."""
    service, directory = native_curve
    resource = service._list_backtests({'version': 'v9'})['backtests'][0]['resource']
    for invalid in (str(directory), resource.replace('/v9/', '/v8/'), resource + '?token=bad'):
        with pytest.raises(AICapabilityError, match='Invalid virtual resource'):
            service._get_backtest_projection({'version': 'v9', 'resource': invalid})
    (directory / 'analysis.json').unlink()
    with pytest.raises(AICapabilityError, match='no longer available'):
        service._get_backtest_projection({'version': 'v9', 'resource': resource})


@pytest.mark.parametrize('total,empty_first', [(107, False), (107, True), (5100, False)])
def test_native_result_listing_follows_native_pages(native_curve, monkeypatch, total, empty_first):
    """Native limit=0 means bounded multiple pages, not just PB9's first hundred rows."""
    from api import backtest_v9
    service, _ = native_curve
    rows = [{'path': 'native/result-' + str(index)} for index in range(total)]
    calls = []
    def page(operation, cancel, payload):
        """Represent PB9's native pagination contract."""
        assert operation == 'bt9_results'
        args = json.loads(payload)['args']; calls.append(args)
        offset, limit = args['offset'], args['limit']
        selected = rows[offset:offset + limit]
        return {'results': [] if empty_first and offset == 0 else selected,
                'pagination': {'total': len(rows), 'next_offset': offset + len(selected),
                'has_more': offset + len(selected) < len(rows)}}
    monkeypatch.setattr(backtest_v9, '_operation', page)
    result = service._list_backtests({'version': 'v9', 'limit': 0, 'name': 'native'})
    expected = min(total, 5000) - (100 if empty_first else 0)
    assert result['returned'] == expected
    assert [item['offset'] for item in calls] == list(range(0, min(total, 5000), 100))
    assert result['pagination']['has_more'] is (total > 5000)
    assert all(item['name'] == 'native' for item in calls)
    resource = result['backtests'][-1]['resource']
    assert service._resolve_listed_resource('backtest', 'v9', resource) == rows[min(total, 5000) - 1]


@pytest.mark.parametrize('version', ['v7', 'v8'])
def test_legacy_backtest_curve_reads_remain_csv(tmp_path, monkeypatch, version):
    """PB7/PB8 retain their original API and CSV projection contracts."""
    from api import backtest_v7, backtest_v8
    module = backtest_v8 if version == 'v8' else backtest_v7
    directory = tmp_path / version
    directory.mkdir()
    (directory / 'balance_and_equity.csv').write_text('minute,balance,equity\n0,100,101\n1,105,106\n')
    rows = [{'path': 'managed/result', 'config_name': 'legacy'}]
    monkeypatch.setattr(module, 'get_results' if version == 'v8' else 'list_results', lambda **kwargs: {'results': rows})
    monkeypatch.setattr(module, '_resolve_result_dir', lambda path: directory)
    monkeypatch.setattr(module, 'get_result_analysis', lambda *args, **kwargs: {'gain': 1.06})
    service = AICapabilityService(tmp_path / 'ai')
    resource = service._list_backtests({'version': version})['backtests'][0]['resource']
    result = service._get_backtest_projection({'version': version, 'resource': resource})
    assert result['metrics'] == {'gain': 1.06}
    assert result['equity']['rows'][-1]['equity'] == 106.0


def test_native_curve_tools_are_advertised_for_all_providers(tmp_path):
    """A PB9-only installation exposes native reads without enabling legacy draft mutations."""
    service = AICapabilityService(tmp_path / 'ai')
    service._runtime_fingerprints = lambda: {'v9': {'installed': True}}
    for tools, key in ((service.responses_tools(), 'parameters'),
                       (service.messages_tools(), 'input_schema')):
        catalog = {item['name']: item for item in tools}
        for name in ('list_backtests', 'get_backtest_projection', 'get_backtest_result_config'):
            assert 'v9' in catalog[name][key]['properties']['version']['enum']
    with pytest.raises(AICapabilityError):
        service._version({'version': 'v9'})


@pytest.mark.parametrize('envelope', [False, True])
def test_native_executed_config_read_is_historical_and_redacted(native_curve, monkeypatch, envelope):
    """Read the exact PB9 snapshot through dispatch, without migration or legacy fallback."""
    from api import backtest_v7, backtest_v8
    from backend.pb9 import pb9_config
    service, directory = native_curve
    config = json.loads((directory / 'config.json').read_text())
    config['bot']['global'] = {'strategy': {'ema_anchor': {'offset_base': .0564, 'base_qty_fraction': .1747}},
                               'risk': {'total_wallet_exposure_limit_ratio': 6.77}}
    config['bot']['long'] = {'risk': {'max_positions': 1}}
    config['live'] = {'api_key': 'synthetic-secret'}
    config['nested'] = {'password': 'synthetic-password', 'source_path': '/private/path'}
    document = {'result_version': 1, 'config': config, 'metrics': {},
                'provenance': {'private_path': '/private/provenance'}} if envelope else config
    (directory / 'config.json').write_text(json.dumps(document))
    before = {path.name: path.read_bytes() for path in directory.iterdir()}
    def forbidden(*args, **kwargs):
        """Reading historical PB9 parameters must not select a runtime or another generation."""
        pytest.fail('Historical PB9 config read invoked an execution/legacy handoff')
    monkeypatch.setattr(backtest_v7, 'get_result_config', forbidden)
    monkeypatch.setattr(backtest_v8, 'get_result_config', forbidden)
    monkeypatch.setattr(pb9_config, '_run_helper', forbidden)
    async def scenario():
        """Resolve the result through the same opaque-resource dispatch used by AI providers."""
        resource = service._list_backtests({'version': 'v9'})['backtests'][0]['resource']
        result = await service.dispatch('a' * 32, 'b' * 32, 'get_backtest_result_config',
                                        {'version': 'v9', 'resource': resource})
        assert result['config']['bot'] == config['bot']
        assert result['config']['bot']['long'] == {'risk': {'max_positions': 1}}
        assert 'synthetic-' not in json.dumps(result) and '/private' not in json.dumps(result)
        assert 'result_version' not in result['config'] and 'provenance' not in result['config']
        for invalid in (str(directory), resource.replace('/v9/', '/v8/'), resource + '?token=bad'):
            with pytest.raises(AICapabilityError):
                service._get_backtest_result_config({'version': 'v9', 'resource': invalid})
        await service.shutdown()
    asyncio.run(scenario())
    assert before == {path.name: path.read_bytes() for path in directory.iterdir()}


def test_native_projection_defines_weighted_means_and_sample_limits(native_curve):
    """Keep native numbers unchanged and prevent treating sampled fills as full-run statistics."""
    service, directory = native_curve
    metrics = {'fills_gap_time_weighted_mean_hours': 607.7857400967954,
               'position_held_time_weighted_mean_hours': 289.9594776876488}
    (directory / 'analysis.json').write_text(json.dumps(metrics))
    (directory / 'fills.csv').write_text('timestamp,type,qty,api_key\n' + ''.join(
        f'2025-01-01T00:{i:02d}:00Z,entry_ema_anchor_long,1,synthetic-secret\n' for i in range(20)))
    resource = service._list_backtests({'version': 'v9'})['backtests'][0]['resource']
    result = service._get_backtest_projection({'version': 'v9', 'resource': resource, 'max_fills': 2})
    assert result['metrics'] == metrics
    for key in metrics:
        definition = result['metric_definitions'][key]
        assert definition['aggregation'] == 'time_weighted_mean' and definition['unit'] == 'hours'
        assert 'not an arithmetic mean' in definition['interpretation']
        assert definition['formula'] == 'sum(duration_hours ** 2) / sum(duration_hours)'
    assert result['fills']['truncated'] and len(result['fills']['rows']) <= 2
    assert 'do not derive full-run counts' in result['fills']['sampling_note']
    assert 'synthetic-secret' not in json.dumps(result)


@pytest.mark.parametrize('invalid', ['symlink', 'oversized', 'missing', 'invalid_envelope'])
def test_native_executed_config_revalidates_artifact_after_listing(native_curve, tmp_path, monkeypatch, invalid):
    """Reject artifact substitution between opaque-resource resolution and the bounded read."""
    service, directory = native_curve
    resource = service._list_backtests({'version': 'v9'})['backtests'][0]['resource']
    raw = service._resolve_listed_resource('backtest', 'v9', resource)
    monkeypatch.setattr(service, '_resolve_listed_resource', lambda *args: raw)
    artifact = directory / 'config.json'
    if invalid == 'symlink':
        artifact.unlink()
        outside = tmp_path / 'outside.json'
        outside.write_text('{"password":"synthetic-secret"}')
        artifact.symlink_to(outside)
    elif invalid == 'oversized':
        artifact.write_text(' ' * (2 * 1024 * 1024 + 1))
    elif invalid == 'missing':
        artifact.unlink()
    else:
        artifact.write_text('{"result_version":2,"config":{}}')
    with pytest.raises(HTTPException) as caught:
        service._get_backtest_result_config({'version': 'v9', 'resource': resource})
    assert caught.value.status_code == {'symlink': 422, 'oversized': 413, 'missing': 404, 'invalid_envelope': 422}[invalid]


def test_verified_pb9_optimizer_input_from_result(native_curve, monkeypatch):
    """Read original settings separately from candidate values and redact launch paths."""
    from backend.pb9 import pb9_optimizer_origin
    service, directory = native_curve
    origin = {'job_id': 'c' * 32, 'source_config_sha256': 'd' * 64}
    controls = dict(convergence_enabled=True, convergence_min_exact=32768,
                    convergence_patience=32768, convergence_tolerance_pct=0.2)
    template = {'holdout_scenarios': [{'label': 'holdout_01'}]}

    def original(identity, root):
        """Require the exact origin from the selected result."""
        assert identity == origin
        assert root == directory.parents[3] / 'vast'
        return {'optimize': {'seed': 1820169055}, 'pbgui': {'scenario_template': template,
                'optimize_runtime': {'mode': 'fresh', 'source': '/private/seed', 'convergence_config': controls}}}

    async def scenario():
        """Missing provenance must never silently select global defaults."""
        async def call(tool, args):
            """Read the isolated PB9 test result."""
            return await service.dispatch('a' * 32, 'b' * 32, tool, {'version': 'v9', **args})
        resource = (await call('list_backtests', {}))['backtests'][0]['resource']
        args = {'resource': resource, 'optimizer_source': True}
        with pytest.raises(AICapabilityError, match='Cannot verify'):
            await call('get_backtest_result_config', args)
        (directory / 'pbgui.source.json').write_text(json.dumps({'pbgui': {'optimizer_origin': origin}}))
        monkeypatch.setattr(pb9_optimizer_origin, '_cloud_config', original)
        response = await call('get_backtest_result_config', args)
        assert response['optimizer_job_id'] == origin['job_id']
        assert response['config']['optimize']['seed'] == 1820169055
        assert response['config']['pbgui']['optimize_runtime'] == {'convergence_config': controls}
        assert response['config']['pbgui']['scenario_template'] == template
        assert '/private' not in json.dumps(response)
        await service.shutdown()

    asyncio.run(scenario())


def test_ai_curve_preserves_brief_crash_and_peak(native_curve):
    """Sparse AI curves must not erase the brief native maximum drawdown."""
    service, directory = native_curve
    count = 20001
    equity = np.full(count, 1500.)
    equity[10003], equity[10007] = 2000., 1017.4
    np.savez(directory / 'balance_and_equity.npz', schema_version=np.int64(1),
             timestamp_ms=1735689600000 + np.arange(count, dtype=np.int64) * 60000,
             usd_total_balance=np.full(count, 1000.), usd_total_equity=equity)
    result = service._native_backtest_equity(directory, 200)
    values = [row['usd_total_equity'] for row in result['rows']]
    assert len(values) <= 200
    assert 2000. in values and 1017.4 in values
    assert result['truncated'] is True


def test_native_fill_window_is_exact_and_pageable(native_curve):
    """Read all selected native UTC fills without the sparse full-run sample."""
    service, directory = native_curve
    resource = service._list_backtests({'version': 'v9'})['backtests'][0]['resource']
    (directory / 'fills.csv').write_text('timestamp,coin,price,qty,psize,type,api_key\n' +
        ''.join(f'2025-01-01 00:{index:02d}:00,HYPE,{index},1,2,entry_long,never-forward\n'
                for index in range(10)))
    args = {'version': 'v9', 'resource': resource, 'max_points': 0, 'max_fills': 2,
            'fills_start_utc': '2025-01-01T00:03:00Z', 'fills_end_utc': '2025-01-01T00:07:00Z'}
    first = service._get_backtest_projection(args)['fills']
    assert [row['price'] for row in first['rows']] == [3, 4]
    assert first['matched'] == 4 and first['next_offset'] == 2
    assert first['window_complete'] is False
    second = service._get_backtest_projection({**args, 'fills_offset': 2})['fills']
    assert [row['price'] for row in second['rows']] == [5, 6]
    assert second['next_offset'] is None
    assert second['time_basis'] == 'native PB9 timestamp, UTC; end exclusive'
    assert 'never-forward' not in json.dumps(first)
    assert str(directory) not in json.dumps(first)


@pytest.mark.parametrize('extra', [
    {'fills_start_utc': '2025-01-01T00:00:00Z'},
    {'fills_start_utc': '2025-01-01', 'fills_end_utc': '2025-01-02'},
    {'fills_start_utc': '2025-01-01T00:00:00+02:00', 'fills_end_utc': '2025-01-02T00:00:00Z'},
    {'fills_start_utc': '2025-01-01T00:00:00Z', 'fills_end_utc': '2025-02-01T00:00:00Z'},
])
def test_native_fill_window_rejects_ambiguous_or_large_boundaries(native_curve, extra):
    """A precise evidence request cannot silently use ambiguous clock boundaries."""
    service, _ = native_curve
    resource = service._list_backtests({'version': 'v9'})['backtests'][0]['resource']
    with pytest.raises(AICapabilityError):
        service._get_backtest_projection({'version': 'v9', 'resource': resource, **extra})


def test_native_fill_window_refuses_symlink_and_scan_limit(native_curve, tmp_path, monkeypatch):
    """Never follow a substituted fill file or call a bounded scan complete."""
    import backend.ai.ai_capabilities as capabilities
    service, directory = native_curve
    args = {'fills_start_utc': '2025-01-01T00:00:00Z', 'fills_end_utc': '2025-01-01T01:00:00Z'}
    artifact = directory / 'fills.csv'
    artifact.unlink()
    target = tmp_path / 'outside.csv'
    target.write_text('timestamp,coin,price\n2025-01-01 00:01:00,HYPE,1\n')
    artifact.symlink_to(target)
    with pytest.raises(AICapabilityError, match='unavailable'):
        service._native_fill_window(directory, args, 20)
    artifact.unlink()
    artifact.write_text('timestamp,coin,price\n2025-01-01 00:01:00,HYPE,1\n2025-01-01 00:02:00,HYPE,2\n')
    monkeypatch.setattr(capabilities, '_MAX_PROJECTION_ROWS', 1)
    result = service._native_fill_window(directory, args, 20)
    assert result['scan_limit_reached'] is True
    assert result['matched'] is None and result['window_complete'] is False


def test_exact_fill_window_through_public_dispatch(native_curve):
    """The advertised public AI schema actually accepts exact window arguments."""
    service, _ = native_curve
    async def scenario():
        """Exercise normal provider-independent AI read dispatch."""
        listing = await service.dispatch('a' * 32, 'b' * 32, 'list_backtests', {'version': 'v9'})
        resource = listing['backtests'][0]['resource']
        result = await service.dispatch('a' * 32, 'b' * 32, 'get_backtest_projection', {
            'version': 'v9', 'resource': resource, 'max_points': 0,
            'fills_start_utc': '2025-01-01T00:00:00Z', 'fills_end_utc': '2025-01-01T01:00:00Z'})
        assert result['fills']['window_complete'] is True
        assert len(result['fills']['rows']) == 1
        await service.shutdown()
    asyncio.run(scenario())


def test_native_fill_window_missing_timestamp_is_not_partial_success(native_curve):
    """A malformed CSV row cannot silently produce an exact partial receipt."""
    service, directory = native_curve
    (directory / 'fills.csv').write_text('coin,qty,timestamp\nHYPE,1\n')
    with pytest.raises(AICapabilityError, match='unavailable or invalid'):
        service._native_fill_window(directory, {
            'fills_start_utc': '2025-01-01T00:00:00Z', 'fills_end_utc': '2025-01-01T01:00:00Z'}, 20)
