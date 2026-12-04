"""Generation-isolated AI Backtest curve reads with synthetic managed artifacts."""

import asyncio
import json
from pathlib import Path

import numpy as np
import pytest
from fastapi import HTTPException

from ai_capabilities import AICapabilityError, AICapabilityService


@pytest.fixture
def native_curve(tmp_path, monkeypatch):
    """Use the real PB9 result index and NPZ reader without local runtime access."""
    from api import backtest_v8, backtest_v9
    import backtest_result_index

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
        for name in ('list_backtests', 'get_backtest_projection'):
            assert 'v9' in catalog[name][key]['properties']['version']['enum']
    with pytest.raises(AICapabilityError):
        service._version({'version': 'v9'})
