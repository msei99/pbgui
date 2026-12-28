"""Read-only, bounded repricing of Bybit linear long backtest positions."""
import json
import math
import re
import time
from datetime import datetime, timezone

import requests
from fastapi import HTTPException

from backend.ai.ai_strategy_metrics import _rows

SERVICE = "AIChat"


def _symbols(root, coins):
    """Use only unambiguous local linear USDT mappings."""
    from api.backtest_v9 import _safe

    path = _safe(root, 'data', 'coindata', 'bybit', 'mapping.json')
    if not path.is_file() or path.stat().st_size > 32 * 1024 * 1024:
        raise HTTPException(422, 'Bybit symbol mapping unavailable')
    mapping = json.loads(path.read_bytes())
    symbols = {}
    for coin in coins:
        matches = {row['symbol'] for row in mapping if row.get('coin') == coin
                   and row.get('exchange') == 'bybit' and row.get('quote') == 'USDT'
                   and row.get('linear') is True and row.get('swap') is True}
        if len(matches) != 1 or not re.fullmatch(r'[A-Z0-9]{1,32}USDT', next(iter(matches))):
            raise HTTPException(422, 'Missing or ambiguous linear Bybit symbol')
        symbols[coin] = matches.pop()
    return symbols


def _prices(client, symbol, minute, deadline):
    """Use the exact, closed UTC minute from both public Bybit series."""
    prices = []
    for endpoint in ('kline', 'mark-price-kline'):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise HTTPException(504, 'Bybit price lookup timed out')
        with client.get('https://api.bybit.com/v5/market/' + endpoint,
                        params=dict(category='linear', symbol=symbol, interval=1, start=minute,
                                    end=minute + 59999, limit=1),
                        timeout=min(4, remaining), allow_redirects=False, stream=True) as response:
            if response.status_code != 200:
                raise HTTPException(502, 'Bybit public price service unavailable')
            raw = response.raw.read(16385, decode_content=True)
            if len(raw) > 16384:
                raise HTTPException(502, 'Oversized Bybit price response')
            data = json.loads(raw)
        result = data.get('result') or {}
        rows = result.get('list', [])
        if (data.get('retCode') != 0 or result.get('symbol') != symbol or result.get('category') != 'linear'
                or len(rows) != 1 or int(rows[0][0]) != minute):
            raise HTTPException(422, 'Missing matching Bybit candle')
        value = float(rows[0][4])
        if not math.isfinite(value) or value <= 0:
            raise HTTPException(422, 'Invalid Bybit close')
        prices.append(value)
    return prices


def _positions(path, moment, liquidated):
    """Use post-fill sizes, never sum individual order quantities."""
    positions = {}
    previous = balance = None
    for_time = None
    with _rows(path) as rows:
        for row in rows:
            at = datetime.fromisoformat(row['timestamp'])
            at = at.replace(tzinfo=timezone.utc) if at.tzinfo is None else at.astimezone(timezone.utc)
            if previous and at < previous:
                raise HTTPException(422, 'Unordered backtest fills')
            previous = at
            if at > moment:
                break
            for_time = at
            balance, size, entry = (float(row[k]) for k in ('usd_total_balance', 'psize', 'pprice'))
            coin = row['coin']
            if (not math.isfinite(balance) or not math.isfinite(size) or size < 0
                    or not re.fullmatch(r'[A-Za-z0-9]{1,32}', coin)
                    or (size and (not math.isfinite(entry) or entry <= 0))):
                raise HTTPException(422, 'Unsupported backtest position')
            if size:
                positions[coin] = (size, entry)
            else:
                positions.pop(coin, None)
    if liquidated and previous and previous < moment:
        raise HTTPException(422, 'Cannot extrapolate beyond the last fill of a liquidated run')
    if not positions or len(positions) > 12:
        raise HTTPException(422, 'Requires 1–12 open long positions')
    return balance, positions, for_time.isoformat()


def reprice(directory, version, minute_utc):
    """Revalue recorded positions without simulating orders or exchange margin rules."""
    from api import backtest_v9 as bt

    try:
        if not isinstance(minute_utc, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}Z', minute_utc):
            raise HTTPException(422, 'Expected YYYY-MM-DDTHH:MMZ')
        moment = datetime.strptime(minute_utc, '%Y-%m-%dT%H:%MZ').replace(tzinfo=timezone.utc)
        stamp = int(moment.timestamp()) * 1000
        config = bt._read(bt._safe(directory, 'config.json'), 8 * 1024 * 1024)
        if version == 'v9':
            config = bt._result_config_view(config)
        settings = config['backtest']
        short = config['bot']['short']
        risk = short.get('risk', short)
        if (settings.get('exchanges') != ['bybit'] or settings.get('coin_sources')
                or settings.get('btc_collateral_target_ratio') or settings.get('btc_collateral_cap')
                or settings.get('candle_interval_minutes', 1) != 1
                or risk.get('max_positions', risk.get('n_positions')) != 0
                or settings.get('market_settings', {}).get('overrides')
                or settings.get('market_settings', {}).get('overrides_by_exchange')
                or not settings['start_date'] <= minute_utc[:10] < settings['end_date']
                or stamp + 60000 > time.time() * 1000):
            raise HTTPException(422, 'Requires a closed minute in a Bybit-only 1m USD long-only backtest')
        analysis = bt._read(bt._safe(directory, 'analysis.json'), 8 * 1024 * 1024)
        balance, positions, last = _positions(bt._safe(directory, 'fills.csv'), moment, analysis.get('liquidated'))
        symbols = _symbols(bt.PBGDIR, positions)
        total = mark = balance
        details = []
        deadline = time.monotonic() + 20
        with requests.Session() as client:
            client.trust_env = False
            for coin, (size, entry) in positions.items():
                close, price = _prices(client, symbols[coin], stamp, deadline)
                total += (close - entry) * size
                mark += (price - entry) * size
                details.append(dict(symbol=symbols[coin], size=size, entry=entry, close=close,
                                    mark_close=price, mark_pnl=(price - entry) * size))
        if not all(map(math.isfinite, (total, mark))):
            raise HTTPException(422, 'Invalid repriced equity')
        return dict(minute_utc=minute_utc, last_fill_utc=last, balance=balance, close_equity=total,
                    mark_equity=mark, positions=details, source='Bybit public V5 kline and mark-price-kline',
                    limitation='Fixed simulated positions, unit contract multiplier. No live positions, '
                               'intraminute margin checks or changed fills. Not proof of live liquidation.')
    except requests.RequestException as exc:
        raise HTTPException(502, 'Bybit public prices unavailable') from exc
    except (KeyError, ValueError, TypeError, IndexError, AttributeError, OverflowError) as exc:
        raise HTTPException(422, 'Incomplete price or position data for this UTC minute') from exc
