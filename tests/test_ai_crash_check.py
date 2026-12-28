"""Offline tests for liquidation-aware studies and optional public price checks."""
import json

import pytest
from fastapi import HTTPException

from backend.ai import ai_crash_check as crash
from backend.ai.ai_strategy_metrics import compare, metrics, InvalidResult
from api import backtest_v9 as bt


def _reference(root):
    """Simulate a clipped PB7 final equity after a valid history."""
    (root / 'analysis.json').write_text('{"liquidated":true,"drawdown_worst_usd":0.999}')
    (root / 'balance_and_equity.csv').write_text(
        'timestamp,usd_total_equity\n1970-01-01,100\n1970-01-02,110\n1970-01-03,50\n')
    (root / 'fills.csv').write_text('timestamp,type,pnl,fee_paid\n')
    return metrics(root, 'v7')


def test_survival_match(tmp_path):
    """Never reward imitating a liquidation, or count later days against overlap."""
    ref = _reference(tmp_path)
    assert ref['final'] == 50 and ref['daily'] == {'0': 100, '1': 110}
    row = dict(daily={str(i): 100 + i*10 for i in range(70)}, drawdown=.1, liquidated=False)
    result = compare(ref, row, 'match')
    assert result['last_day'] == '1970-01-02'
    assert result['full_candidate_gain'] == 7.9 and '60' in result['full_candidate_returns']
    assert result['score'] < compare(ref, dict(row, drawdown=.9), 'match')['score']
    for bad in (dict(row, liquidated=True), dict(row, liquidated=None),
                dict(row, daily={'0': 100, '1': 110, '3': 120}), dict(row, daily={'0': 100, '2': 110})):
        with pytest.raises(InvalidResult):
            compare(ref, bad, 'match')
    with pytest.raises(InvalidResult):
        compare(dict(ref, liquidated=False), row, 'match')


@pytest.mark.parametrize('version', ['v7', 'v8'])
def test_reprice_no_orders(tmp_path, monkeypatch, version):
    """Reprice the latest size at the requested minute, ignoring a later fill."""
    monkeypatch.setattr(bt, 'PBGDIR', tmp_path)
    mapping = tmp_path / 'data/coindata/bybit/mapping.json'
    mapping.parent.mkdir(parents=True)
    mapping.write_text(json.dumps([dict(coin='SHIB', symbol='SHIB1000USDT', quote='USDT',
                                        swap=True, linear=True, exchange='bybit')]))
    config = dict(backtest=dict(exchanges=['bybit'], start_date='2025-01-01', end_date='2025-11-01'),
                  bot=dict(short=dict(n_positions=0) if version == 'v7' else dict(risk=dict(n_positions=0))))
    (tmp_path / 'config.json').write_text(json.dumps(config))
    (tmp_path / 'analysis.json').write_text('{"liquidated":true}')
    (tmp_path / 'fills.csv').write_text(
        'timestamp,coin,psize,pprice,usd_total_balance\n2025-10-10 21:17:00,SHIB,1,20,100\n'
        '2025-10-10 21:19:00,SHIB,4,15,99\n2025-10-10 21:20:00,SHIB,0,0,80\n')

    def prices(client, symbol, stamp, deadline):
        """No network calls in this test."""
        assert symbol == 'SHIB1000USDT' and stamp == 1760131140000
        return 5, 8

    monkeypatch.setattr(crash, '_prices', prices)
    info = crash.reprice(tmp_path, version, '2025-10-10T21:19Z')
    assert info['close_equity'] == 59 and info['mark_equity'] == 71
    for bad in ('2025-10-10T21:21Z', '2025-10-10', '2024-01-01T21:19Z'):
        with pytest.raises(HTTPException):
            crash.reprice(tmp_path, version, bad)
    mapping.write_text('[]')
    with pytest.raises(HTTPException, match='symbol'):
        crash.reprice(tmp_path, version, '2025-10-10T21:19Z')


@pytest.mark.parametrize('stamp', [60000, 120000])
def test_exact_public_candle(stamp):
    """Reject a different minute even if Bybit returns a successful response."""
    from contextlib import nullcontext
    from types import SimpleNamespace
    import time

    calls = []

    def get(url, **kwargs):
        """Emulate a single public price response."""
        calls.append(url)
        assert not kwargs['allow_redirects']
        body = dict(retCode=0, result=dict(symbol='OPUSDT', category='linear', list=[[stamp, 0, 0, 0, '2']]))
        raw = SimpleNamespace(read=lambda *a, **kw: json.dumps(body).encode())
        return nullcontext(SimpleNamespace(status_code=200, raw=raw))

    client = SimpleNamespace(get=get)
    if stamp != 60000:
        with pytest.raises(HTTPException, match='matching Bybit candle'):
            crash._prices(client, 'OPUSDT', 60000, time.monotonic() + 2)
    else:
        assert crash._prices(client, 'OPUSDT', 60000, time.monotonic() + 2) == [2, 2]
        assert calls == ['https://api.bybit.com/v5/market/' + kind for kind in ('kline', 'mark-price-kline')]
