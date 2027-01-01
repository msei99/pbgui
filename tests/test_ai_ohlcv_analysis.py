"""Offline coverage and isolation regressions for selected-candle Python analysis."""
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path

import numpy as np
import pytest

from backend.ai import ai_capabilities
from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai.ai_ohlcv_analysis import candle_dataset


def _fixture(root: Path, count: int = 1440) -> dict:
    """Build one isolated market mapping and day of candles."""
    mapping = root / 'data/coindata/hyperliquid/mapping.json'
    mapping.parent.mkdir(parents=True)
    mapping.write_text(json.dumps([{'base': 'ADA', 'quote': 'USDC', 'swap': True, 'ccxt_symbol': 'ADA/USDC:USDC'}]))
    directory = root / 'data/ohlcv/hyperliquid/1m/ADA_USDC:USDC'
    directory.mkdir(parents=True)
    a = np.zeros(count, dtype=[('ts','i8'), ('o','f4'), ('h','f4'), ('l','f4'), ('c','f4'), ('bv','f4')])
    start = int(datetime(2026, 11, 8, tzinfo=timezone.utc).timestamp() * 1000)
    a['ts'] = start + np.arange(count) * 60000
    for k,v in [('o',1),('h',1.1),('l',.9),('c',1),('bv',10)]:a[k] = v
    np.savez_compressed(directory/'2026-11-08.npz', candles=a)
    return {'exchange':'hyperliquid','coins':['ADA'],'start_time':'2026-11-08','end_time':'2026-11-09'}


def test_exact_minutes_and_missing_coverage(tmp_path: Path) -> None:
    """No interpolation, sampling or 1000-row projection limit is applied."""
    args = _fixture(tmp_path, 1385)
    data = candle_dataset(tmp_path/'data', args)
    assert len(data['series'][0]['candles']) == 1385
    assert data['series'][0]['coverage']['missing_minutes'] == 55
    assert data['interpolated'] is False
    args['end_time'] = '2026-11-08T00:02:00Z'
    assert len(candle_dataset(tmp_path/'data',args)['series'][0]['candles']) == 2


@pytest.mark.parametrize('change',[
    {'coins':['../secret']}, {'exchange':'../data'}, {'dataset':'../logs'},
    {'coins':['ADA','ADA']}, {'start_time':'2026-11-09'},
    {'start_time':'2026-11-08T00:00:00'}, {'start_time':'2026-11-08T00:00:00+01:00'},
    {'start_time':'2026-01-01','end_time':'2027-01-01'},
])
def test_reject_invalid_selection_before_reading(tmp_path: Path, change: dict) -> None:
    """Unsafe identifiers, ambiguous dates and excessive work are rejected."""
    args = _fixture(tmp_path);args.update(change)
    with pytest.raises(ValueError):candle_dataset(tmp_path/'data',args)


@pytest.mark.parametrize('target',['mapping','directory','archive'])
def test_reject_symlink_sources(tmp_path: Path, target: str) -> None:
    """No source component may redirect the broker outside approved data."""
    args = _fixture(tmp_path)
    paths = {'mapping':tmp_path/'data/coindata/hyperliquid/mapping.json',
             'directory':tmp_path/'data/ohlcv/hyperliquid/1m/ADA_USDC:USDC',
             'archive':tmp_path/'data/ohlcv/hyperliquid/1m/ADA_USDC:USDC/2026-11-08.npz'}
    path=paths[target];outside=tmp_path/'outside';path.rename(outside);path.symlink_to(outside,target_is_directory=outside.is_dir())
    with pytest.raises(ValueError,match='unsafe'):candle_dataset(tmp_path/'data',args)


def test_corrupt_archive_and_absent_candles(tmp_path: Path) -> None:
    """Corruption cannot be silently treated as a market gap."""
    args=_fixture(tmp_path)
    p=tmp_path/'data/ohlcv/hyperliquid/1m/ADA_USDC:USDC/2026-11-08.npz'
    p.write_bytes(b'not npz')
    with pytest.raises(ValueError,match='Invalid local candles'):candle_dataset(tmp_path/'data',args)
    p.unlink()
    with pytest.raises(ValueError,match='No local candles'):candle_dataset(tmp_path/'data',args)


def test_frozen_candles_approval_without_bubblewrap(tmp_path: Path, monkeypatch) -> None:
    """Approval runs exact >1000-row input while host files and networking remain blocked."""
    async def scenario() -> None:
        args=_fixture(tmp_path,1385)
        secret=tmp_path/'private.txt';secret.write_text('must not be read')
        monkeypatch.setattr(ai_capabilities,'PBGDIR',tmp_path)
        monkeypatch.setattr(ai_capabilities,'_BWRAP_PATH',tmp_path/'no-bwrap')
        service=AICapabilityService(tmp_path/'capabilities')
        args['code']=f'''import json,sys,socket
x=json.load(sys.stdin)
print(len(x['series'][0]['candles']))
for operation in [lambda:open({str(secret)!r}).read(),lambda:socket.socket(),lambda:open('/tmp/analysis-write-test','w')]:
    try:operation();print('UNSAFE')
    except PermissionError:print('blocked')
'''
        created=await service._propose_ohlcv_python_analysis('a'*32,'c'*32,args)
        proposal=service.proposals[created['proposal_id']]
        assert len(proposal.config['input_data']['series'][0]['candles'])==1385
        assert 'input_data' not in created['preview']
        assert 'workspace_roots' not in proposal.config
        assert created['preview']['input_resource']['series'][0]['coverage']['missing_minutes']==55
        assert str(tmp_path) not in json.dumps(created['preview']['input_resource'])
        # A source change after review never changes the approved snapshot.
        (tmp_path/'data/ohlcv/hyperliquid/1m/ADA_USDC:USDC/2026-11-08.npz').unlink()
        reloaded=AICapabilityService(tmp_path/'capabilities')
        pending=(await reloaded.list_proposals('a'*32,'c'*32))[0]
        result=await reloaded.approve('a'*32,created['proposal_id'],pending['payload_digest'],'c'*32)
        assert result['analysis_status']=='completed'
        assert result['output']['text'].strip().splitlines()==['1385','blocked','blocked','blocked']
    asyncio.run(scenario())


@pytest.mark.parametrize('mutation', ['nan', 'duplicate', 'wrong_day', 'inverted_range'])
def test_reject_invalid_candle_content(tmp_path: Path, mutation: str) -> None:
    """Malformed market values must never reach approved numerical input."""
    args = _fixture(tmp_path)
    path = tmp_path/'data/ohlcv/hyperliquid/1m/ADA_USDC:USDC/2026-11-08.npz'
    with np.load(path, allow_pickle=False) as archive:
        candles = archive['candles'].copy()
    if mutation == 'nan':
        candles['c'][0] = float('nan')
    elif mutation == 'duplicate':
        candles['ts'][1] = candles['ts'][0]
    elif mutation == 'wrong_day':
        candles['ts'][0] -= 86400000
    else:
        candles['h'][0] = .1
    np.savez_compressed(path, candles=candles)
    with pytest.raises(ValueError, match='Invalid local candles'):
        candle_dataset(tmp_path/'data', args)


def test_optional_config_snapshot_and_byte_limit(tmp_path: Path, monkeypatch) -> None:
    """Config context stays frozen with candles and oversized requests fail before proposal creation."""
    async def scenario() -> None:
        from backend.ai import ai_ohlcv_analysis
        args = _fixture(tmp_path)
        args.update(config_name='selected', config_kind='run', code='print(1)')
        monkeypatch.setattr(ai_capabilities, 'PBGDIR', tmp_path)
        service = AICapabilityService(tmp_path/'capabilities')
        calls = []
        def config(kind: str, selection: dict) -> dict:
            """Emulate the existing sanitized native config reader."""
            calls.append((kind, selection))
            return {'config': {'bot': {'long': {'risk': {'total_wallet_exposure_limit': 8}}}}, 'override_configs': {}}
        monkeypatch.setattr(service, '_get_managed_config', config)
        created = await service._propose_ohlcv_python_analysis('a'*32, 'c'*32, args)
        assert calls == [('run', {'version':'v8','name':'selected'})]
        proposal = service.proposals[created['proposal_id']]
        assert proposal.config['input_data']['config']['bot']['long']['risk']['total_wallet_exposure_limit'] == 8
        monkeypatch.setattr(ai_ohlcv_analysis, 'MAX_INPUT_BYTES', 1)
        with pytest.raises(AICapabilityError, match='split'):
            await service._propose_ohlcv_python_analysis('b'*32, 'd'*32, args)
        assert len(service.proposals) == 1
    asyncio.run(scenario())


def test_local_candle_read_is_exact_bounded_and_needs_no_proposal(tmp_path, monkeypatch):
    """A plain event read reaches public dispatch without arbitrary Python or state changes."""
    args = _fixture(tmp_path, 2);args['end_time']='2026-11-08T00:03:00Z'
    monkeypatch.setattr(ai_capabilities, 'PBGDIR', tmp_path)
    service = AICapabilityService(tmp_path/'ai')
    originals = {p:p.read_bytes() for p in (tmp_path/'data').rglob('*') if p.is_file()}
    async def scenario():
        """Exercise the same owner-authenticated read dispatcher as a model."""
        result = await service.dispatch('a'*32, 'b'*32, 'get_local_ohlcv_candles', args)
        assert len(result['series'][0]['candles']) == 2
        assert result['series'][0]['coverage']['missing_minutes'] == 1
        assert result['interpolated'] is False and 'No Python' in result['evidence_note']
        assert str(tmp_path) not in json.dumps(result, allow_nan=False)
        assert not service.proposals
        await service.shutdown()
    asyncio.run(scenario())
    assert originals == {p:p.read_bytes() for p in originals}


@pytest.mark.parametrize('change', [
    {'end_time':'2026-11-08T02:01:00Z'}, {'code':'print(1)'}, {'config_name':'private'},
    {'start_time':'2026-11-08T00:00:00'}, {'coins':['../../secret']},
    {'coins':['ADA','ADA']}, {'exchange':'../logs'}, {'dataset':'../logs'},
])
def test_local_candle_read_rejects_unsafe_or_large_selection(tmp_path, monkeypatch, change):
    """Tiny read access cannot be expanded into large analysis or arbitrary sources/code."""
    args = _fixture(tmp_path);args['end_time']='2026-11-08T00:03:00Z';args.update(change)
    monkeypatch.setattr(ai_capabilities, 'PBGDIR', tmp_path)
    service = AICapabilityService(tmp_path/'ai')
    with pytest.raises(AICapabilityError):service._get_local_ohlcv_candles(args)
    assert not service.proposals


def test_local_candle_read_uses_existing_no_follow_broker(tmp_path, monkeypatch):
    """Even a tiny window cannot follow a source symlink outside the native data root."""
    args = _fixture(tmp_path);args['end_time']='2026-11-08T00:01:00Z'
    source=next((tmp_path/'data/ohlcv').rglob('*.npz'))
    external=tmp_path/'outside.npz';source.replace(external);source.symlink_to(external)
    monkeypatch.setattr(ai_capabilities,'PBGDIR',tmp_path)
    with pytest.raises(AICapabilityError):AICapabilityService(tmp_path/'ai')._get_local_ohlcv_candles(args)


def test_local_candle_read_byte_budget_includes_evidence_notes(tmp_path, monkeypatch):
    """Metadata cannot silently enlarge the model-visible response beyond 32 KiB."""
    from backend.ai import ai_ohlcv_analysis
    monkeypatch.setattr(ai_ohlcv_analysis,'candle_dataset',lambda *a:{'padding':'x'*(32768-30)})
    service=AICapabilityService(tmp_path/'ai')
    with pytest.raises(AICapabilityError,match='32 KiB'):
        service._get_local_ohlcv_candles({'exchange':'bybit','coins':['HYPE'],
            'start_time':'2025-10-10T21:20:00Z','end_time':'2025-10-10T21:22:00Z'})


def test_local_read_labels_each_close_with_its_own_candle_interval(tmp_path, monkeypatch):
    """A crash close cannot silently be attributed to the adjacent minute."""
    args = _fixture(tmp_path, 2)
    source = next((tmp_path/'data/ohlcv').rglob('*.npz'))
    with np.load(source, allow_pickle=False) as archive:
        candles = archive['candles'].copy()
    start = int(datetime(2026, 11, 8, 21, 20, tzinfo=timezone.utc).timestamp() * 1000)
    candles['ts'] = [start, start + 60000]
    candles['o'] = [40, 22.455]
    candles['h'] = [41, 35]
    candles['l'] = [20, 22]
    candles['c'] = [22.455, 31.973]
    np.savez_compressed(source, candles=candles)
    args.update(start_time='2026-11-08T21:20:00Z', end_time='2026-11-08T21:22:00Z')
    monkeypatch.setattr(ai_capabilities, 'PBGDIR', tmp_path)
    data = AICapabilityService(tmp_path/'ai')._get_local_ohlcv_candles(args)
    first, second = data['series'][0]['candles']
    assert data['schema_version'] == 2 and 'columns' not in data
    assert data['time_semantics']['timestamp_ms'] == 'candle_open_time'
    assert first['candle_open_utc'] == '2026-11-08T21:20:00+00:00'
    assert first['candle_end_utc_exclusive'] == second['candle_open_utc'] == '2026-11-08T21:21:00+00:00'
    assert first['close'] == pytest.approx(22.455)
    assert second['close'] == pytest.approx(31.973)
    assert second['candle_end_utc_exclusive'] == '2026-11-08T21:22:00+00:00'
    # Reviewed Python analysis continues to receive the existing compact row layout.
    frozen = candle_dataset(tmp_path/'data', args)
    assert frozen['schema_version'] == 1
    assert frozen['columns'] == ['timestamp_ms', 'open', 'high', 'low', 'close', 'base_volume']
    assert frozen['series'][0]['candles'][1][4] == second['close']


def test_local_candle_end_rolls_into_next_utc_day(tmp_path, monkeypatch):
    """An exclusive midnight end is the next day, with no relabelling of the open."""
    args = _fixture(tmp_path)
    args['start_time'] = '2026-11-08T23:59:00Z'
    monkeypatch.setattr(ai_capabilities, 'PBGDIR', tmp_path)
    result = AICapabilityService(tmp_path/'ai')._get_local_ohlcv_candles(args)
    row = result['series'][0]['candles'][0]
    assert row['candle_open_utc'] == '2026-11-08T23:59:00+00:00'
    assert row['candle_end_utc_exclusive'] == '2026-11-09T00:00:00+00:00'


def test_named_candles_retain_the_full_small_window_within_byte_budget(tmp_path, monkeypatch):
    """Explicit labels still allow the advertised 120 ordinary one-coin observations."""
    args = _fixture(tmp_path, 120)
    args['end_time'] = '2026-11-08T02:00:00Z'
    monkeypatch.setattr(ai_capabilities, 'PBGDIR', tmp_path)
    service = AICapabilityService(tmp_path/'ai')
    result = service._get_local_ohlcv_candles(args)
    assert len(result['series'][0]['candles']) == 120
    assert len(json.dumps(result, allow_nan=False, separators=(',', ':')).encode()) <= 32768
    assert not service.proposals
