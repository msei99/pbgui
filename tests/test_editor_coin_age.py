"""Offline market-age checks for the shared editor filter endpoints."""
import json
import sqlite3
from datetime import datetime, timezone

import pytest
from fastapi import HTTPException

from api import editor_market_data as markets


def stamp(day):
    """Return UTC milliseconds for a fixture listing."""
    return int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp() * 1000)


@pytest.fixture
def local_data(tmp_path, monkeypatch):
    """Provide isolated listings, native first candles and local market history."""
    from backend.services import PBCoinData
    from backend.core import pbgui_purefunc

    class FixtureData:
        """Use synthetic cached swap markets only."""

        def load_mapping(self, exchange):
            """Expose fixture symbols in the PB7 format."""
            return [dict(coin=name, swap=True, quote='USDT', ccxt_symbol=name+'/USDT:USDT')
                    for name in ['BTC', 'ASTER', 'UNKNOWN', 'EARLY']]

        def load_ccxt_markets(self, exchange):
            """Only BTC has a published exchange launch time."""
            return {'BTC/USDT:USDT': {'created': stamp('2020-01-01')}}

    monkeypatch.setattr(PBCoinData, 'CoinData', FixtureData)
    monkeypatch.setattr(pbgui_purefunc, 'PBGDIR', tmp_path)
    monkeypatch.setattr(pbgui_purefunc, 'load_ini', lambda section, key: str(tmp_path))
    cache = tmp_path / 'caches'
    cache.mkdir()
    prefix = cache / 'first_ohlcv_timestamps_unified_exchange_specific'
    prefix.with_suffix('.json').write_text(json.dumps({'ASTER': {
        'bybit': stamp('2025-09-19'), 'another': stamp('2018-01-01')}}))
    (cache / (prefix.name + '_symbols.json')).write_text(json.dumps({'ASTER': {'bybit':'ASTER/USDT:USDT'}}))
    root = tmp_path / 'data' / 'ohlcv'
    root.mkdir(parents=True)
    db = sqlite3.connect(root / 'checksums.sqlite')
    try:
        db.execute('CREATE TABLE daily_checksums(exchange, timeframe, coin, status, first_ts, day)')
        db.execute("INSERT INTO daily_checksums VALUES ('bybit','1m','EARLY_USDT:USDT','valid',?,1)",
                   (stamp('2019-01-01'),))
        db.commit()
    finally:
        db.close()
    return {'approved': ['BTC', 'ASTER', 'EARLY', 'UNKNOWN'], 'ignored': ['OTHER']}


@pytest.mark.parametrize('runtime', ['pb7','pb8','pb9'])
def test_editor_age_and_side_override(runtime, local_data):
    """A young or undated market cannot pass Long but zero Short retains the original list."""
    catalog = None if runtime == 'pb7' else {'catalog': [
        {'config_id': coin, 'resolutions':[{'exchange':'bybit','symbol':coin+'/USDT:USDT'}]}
        for coin in local_data['approved']]}
    result = markets.filter_age(local_data, 'bybit', runtime, 1000, 0, '2026-12-20', catalog)
    assert result['approved'] == ['BTC','EARLY']
    assert result['ignored'] == ['ASTER','OTHER','UNKNOWN']
    assert result['age_unknown'] == ['UNKNOWN']
    assert result['approved_short'] == local_data['approved']
    assert result['ignored_short'] == ['OTHER']


@pytest.mark.parametrize('age,allowed', [(0, True), (1, True), (1.001, False), (1000, False)])
def test_boundary_and_historical_cutoff(local_data, age, allowed):
    """One full day at the historical end is eligible, fractional ages remain exact."""
    result = markets.filter_age(local_data, 'bybit', 'pb7', age, end_date='2025-09-20')
    assert ('ASTER' in result['approved']) is allowed
    if not age:
        assert result == local_data


def test_exact_market_identity(local_data):
    """An old symbol must not grant eligibility to a different contract on that venue."""
    catalog = {'catalog':[{'config_id':'bybit::ASTER', 'resolutions':[
        {'exchange':'bybit', 'symbol':'NEWASTER/USDT:USDT'}]}]}
    result = markets.filter_age({'approved':['bybit::ASTER'], 'ignored':[]}, 'bybit','pb9', 1, catalog=catalog)
    assert result['age_unknown'] == result['ignored'] == ['bybit::ASTER']


@pytest.mark.parametrize('age', [-1, float('inf'), float('nan')])
def test_invalid_filter_age(age):
    """Reject nonfinite and negative controls before reading any local data."""
    with pytest.raises(HTTPException) as error:
        markets.filter_age({}, 'bybit', 'pb7', age)
    assert error.value.status_code == 422


@pytest.mark.parametrize('runtime', ['pb7', 'pb8', 'pb9'])
def test_filter_api_projects_aster(monkeypatch, local_data, runtime):
    """Exercise the actual route handlers and the bounded PB9 worker with local fixtures."""
    from api import pb9, v7_instances, v8_instances, v9_market
    from backend.pb9.pb9_config import PB9CancelSignal

    monkeypatch.setattr(markets, 'filter_symbols', lambda *args: (local_data['approved'], local_data['ignored']))
    catalog = {'catalog': [
        {'config_id': name, 'coin':name, 'resolutions':[{'exchange':'bybit','symbol':name+'/USDT:USDT'}]}
        for name in local_data['approved'] + local_data['ignored']]}
    kwargs = dict(exchange='bybit', market_cap=0, vol_mcap=10, only_cpt=False, notices_ignore=False,
                  tags='', minimum_coin_age_days=1000, short_age_days=0, end_date='2026-12-20')
    if runtime == 'pb7':
        result = v7_instances.filter_coins(session=None, **kwargs)
    elif runtime == 'pb8':
        monkeypatch.setattr(v8_instances, 'get_pb8_market_identifiers', lambda exchanges: catalog)
        result = v8_instances.filter_v8_coins(session=None, **kwargs)
    else:
        monkeypatch.setattr(pb9, '_read_paths', lambda: None)
        monkeypatch.setattr(v9_market, 'get_market_identifiers', lambda *args: catalog)
        result = pb9._operation('market_filter_age', PB9CancelSignal(), json.dumps(kwargs).encode())
    assert result['approved'] == ['BTC','EARLY']
    assert 'ASTER' in result['ignored']
    assert 'ASTER' in result['approved_short']
