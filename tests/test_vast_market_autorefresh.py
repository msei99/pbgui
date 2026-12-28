"""Expired public market inputs recover before cloud preparation, never by touching timestamps."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from types import SimpleNamespace
import time

import pytest

from backend.vast import vast_market_cache as cache
from backend.vast.vast_provider import VastError


@pytest.fixture
def markets(tmp_path, monkeypatch):
    """Use only isolated public snapshots and explicit fake network clients."""
    root=tmp_path/'coindata'
    value={'HYPE/USDT:USDT':{'symbol':'HYPE/USDT:USDT','quote':'USDT','swap':True,'linear':True}}
    state=SimpleNamespace(root=root,value=value,calls=[],source=root/'bybit/ccxt_markets.json')
    monkeypatch.setattr(cache,'MARKET_ROOT',root)
    monkeypatch.setattr(cache,'_REFRESH_FAILURES',{})
    monkeypatch.setattr(cache,'human_log',lambda *args,**kwargs:None)
    def fetch(exchange):
        """Return genuinely new fetched content instead of certifying the old file."""
        state.calls.append(exchange)
        return value
    monkeypatch.setattr(cache,'_fetch_public_markets',fetch)
    return state


def write_snapshot(state, age):
    """Age only synthetic test input; no real market data is read or overwritten."""
    state.source.parent.mkdir(parents=True,exist_ok=True)
    state.source.write_text(json.dumps(state.value))
    stamp=time.time()-age
    os.utime(state.source,(stamp,stamp))


@pytest.mark.parametrize('missing',[False,True])
def test_missing_and_expired_inputs_refresh_before_preparation(markets, missing):
    """A fresh successful fetch satisfies the unchanged strict 24-hour loader."""
    if not missing:write_snapshot(markets,3*86400)
    result=cache.prepare_local_markets(['bybit'])
    assert markets.calls==['bybit']
    assert result['bybit']['markets']==markets.value
    assert time.time()-result['bybit']['fetched_at']<5
    assert cache._load_local_markets(['bybit'])==result


def test_fresh_input_never_fetches(markets):
    """Idle/repeated reads remain local and retain the true original fetch age."""
    write_snapshot(markets,30)
    before=markets.source.stat().st_mtime_ns
    for _ in range(3):cache.prepare_local_markets(['bybit'])
    assert not markets.calls and markets.source.stat().st_mtime_ns==before


def test_concurrent_preparations_share_a_successful_refresh(markets, monkeypatch):
    """CoinData's exchange lock prevents simultaneous callers from duplicating a fetch."""
    write_snapshot(markets,3*86400)
    def fetch(exchange):
        """Keep the isolated request open while the competing caller reaches its lock."""
        markets.calls.append(exchange);time.sleep(.05)
        return markets.value
    monkeypatch.setattr(cache,'_fetch_public_markets',fetch)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(lambda _:cache.prepare_local_markets(['bybit']),range(2)))
    assert markets.calls==['bybit'] and results[0]==results[1]


@pytest.mark.parametrize('failure',['network','empty','wrong_quote'])
def test_failed_fetch_preserves_expired_source_and_throttles_retries(markets, monkeypatch, failure):
    """A failed/invalid fetch cannot extend trust in old metadata or hammer the provider."""
    write_snapshot(markets,3*86400)
    before=markets.source.read_bytes(),markets.source.stat().st_mtime_ns
    def fetch(exchange):
        """Return untrusted provider output or a transient failure, with no real network."""
        markets.calls.append(exchange)
        if failure=='network':raise RuntimeError('private provider response must stay hidden')
        if failure=='empty':return {}
        return {'HYPE/USDC:USDC':{'symbol':'HYPE/USDC:USDC','quote':'USDC','swap':True,'linear':True}}
    monkeypatch.setattr(cache,'_fetch_public_markets',fetch)
    for _ in range(2):
        with pytest.raises(VastError) as error:cache.prepare_local_markets(['bybit'])
        assert 'private provider response' not in str(error.value)
    assert markets.calls==['bybit']
    assert (markets.source.read_bytes(),markets.source.stat().st_mtime_ns)==before
    with pytest.raises(cache.MarketMetadataRefreshNeeded):cache._load_local_markets(['bybit'])


@pytest.mark.parametrize('names',[['../bad'],[{}],None])
def test_unknown_exchange_cannot_fetch_or_publish(markets,names):
    """Persisted identifiers are validated before filesystem or network changes."""
    with pytest.raises(VastError):cache.prepare_local_markets(names)
    assert not markets.calls and not markets.root.exists()


def test_symlinked_cache_root_is_not_refreshed(markets,tmp_path,monkeypatch):
    """A missing file below a symlink cannot redirect automatic writes."""
    destination=tmp_path/'elsewhere';destination.mkdir()
    markets.root.symlink_to(destination,target_is_directory=True)
    with pytest.raises(VastError):cache.prepare_local_markets(['bybit'])
    assert not markets.calls and not list(destination.iterdir())


def test_public_client_is_credential_free_and_closed_even_on_error(monkeypatch):
    """The bounded HTTP client cannot retain sessions or receive account credentials."""
    import ccxt
    closed=[]
    def construct(options):
        """Model the standard public client with explicit network timeout and close ownership."""
        assert options['timeout']==15000 and options['enableRateLimit'] is True
        assert not any(key in options for key in ('apiKey','secret','password'))
        def load():
            """An HTTP failure must still close this request's transport."""
            raise RuntimeError('isolated HTTP failure')
        return SimpleNamespace(load_markets=load,session=SimpleNamespace(close=lambda:closed.append(True)))
    monkeypatch.setattr(ccxt,'bybit',construct)
    with pytest.raises(RuntimeError):cache._fetch_public_markets('bybit')
    assert closed==[True]
