"""Offline unit contracts for the PB8-native exchange helper."""

from __future__ import annotations

import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.pb8 import pb8_exchange_helper


def test_weex_wallet_balance_excludes_unrealized_pnl() -> None:
    """WEEX equity must be normalized back to realised wallet balance."""
    fetched = {"info": [{"asset": "USDT", "balance": "100.25", "unrealizePnl": "-1.75"}]}

    assert pb8_exchange_helper._weex_wallet_balance(fetched) == 102.0


@pytest.mark.parametrize(
    "fetched",
    [
        {"info": []},
        {"info": [{"asset": "USDT", "balance": "nan", "unrealizePnl": "0"}]},
        {"info": [{"asset": "USDC", "balance": "10", "unrealizePnl": "0"}]},
    ],
)
def test_weex_wallet_balance_fails_closed(fetched) -> None:
    """Malformed or non-finite WEEX account rows must not enter the Dashboard."""
    with pytest.raises(ValueError):
        pb8_exchange_helper._weex_wallet_balance(fetched)


def test_credentials_require_weex_passphrase() -> None:
    """The isolated helper independently enforces WEEX's credential contract."""
    with pytest.raises(ValueError, match="passphrase"):
        pb8_exchange_helper._credentials(
            {"credentials": {"key": "key", "secret": "secret"}},
            "weex",
        )


@pytest.mark.parametrize("version", ["8.1.0", "8.2.0", "8.2.1", "8.2.2", "9.0.0"])
def test_load_modules_requires_final_pb8_version(monkeypatch, tmp_path, version) -> None:
    """Only the reviewed PB8 release may serve native exchange requests."""
    monkeypatch.setattr(sys, "path", sys.path.copy())
    src = tmp_path / "src"
    src.mkdir()
    fake_modules = {
        "exchanges.bitunix": SimpleNamespace(BitunixClient=object),
        "exchanges.weex": SimpleNamespace(AsyncWeex=object),
        "fill_events_manager": SimpleNamespace(BitunixFetcher=object, WeexFetcher=object),
        "passivbot_version": SimpleNamespace(__version__=version),
    }
    monkeypatch.setitem(sys.modules, "exchanges.bitunix", fake_modules["exchanges.bitunix"])
    monkeypatch.setitem(sys.modules, "exchanges.weex", fake_modules["exchanges.weex"])
    monkeypatch.setitem(sys.modules, "fill_events_manager", fake_modules["fill_events_manager"])
    monkeypatch.setitem(sys.modules, "passivbot_version", fake_modules["passivbot_version"])

    if version == "8.2.1":
        assert pb8_exchange_helper._load_modules(tmp_path)["version"] == version
        return
    with pytest.raises(RuntimeError) as exc:
        pb8_exchange_helper._load_modules(tmp_path)
    assert str(exc.value) == f"PB8 exchange bridge requires 8.2.1; installed runtime is {version}"


@pytest.mark.parametrize("exchange", ["bitunix", "weex"])
def test_native_account_snapshot(monkeypatch, tmp_path, exchange):
    """Check the read-only wallet, positions, orders and ticker contracts."""
    symbol = "BTC/USDT:USDT"
    positions = [{"symbol": symbol, "contracts": 1}]
    orders = [{"symbol": symbol, "id": "test-order"}]
    balance = (
        {"total": {"USDT": 100}}
        if exchange == "bitunix"
        else {"info": [{"asset": "USDT", "balance": "102", "unrealizePnl": "2"}]}
    )
    client = SimpleNamespace(
        options={}, markets={symbol: {"id": "BTCUSDT"}}, MAX_DEPTH_FALLBACK_SYMBOLS=8,
        load_markets=AsyncMock(), close=AsyncMock(),
        fetch_balance=AsyncMock(return_value=balance),
        fetch_positions=AsyncMock(return_value=positions),
        fetch_open_orders=AsyncMock(return_value=orders),
        fetch_tickers=AsyncMock(return_value={symbol: {"last": 101}}),
        contract_get_capi_v3_market_ticker_bookticker=AsyncMock(return_value=[
            {"symbol": "BTCUSDT", "bidPrice": "100", "askPrice": "102", "time": 1234},
        ]),
    )
    modules = {"version": "8.2.1", "BitunixClient" if exchange == "bitunix" else "AsyncWeex": lambda _: client}
    monkeypatch.setattr(pb8_exchange_helper, "_load_modules", lambda _: modules)
    result = asyncio.run(pb8_exchange_helper._dispatch({
        "pb8_dir": str(tmp_path), "exchange": exchange, "operation": "account_snapshot",
        "credentials": {"key": "test", "secret": "test", "passphrase": "test"},
    }))
    assert result["version"] == "8.2.1"
    assert result["balance"] == 100
    assert result["positions"] == positions
    assert result["orders"] == orders
    assert result["tickers"][symbol]["last"] == 101
    client.close.assert_awaited_once()


def test_oversized_fill_result_requests_smaller_window(monkeypatch, tmp_path) -> None:
    """The helper signals bounded pagination without returning or dropping an oversized event set."""
    class Client:
        async def load_markets(self):
            return None

        async def close(self):
            return None

    class Fetcher:
        def __init__(self, _client):
            pass

        async def fetch(self, _since, _until, _state):
            return [{}] * (pb8_exchange_helper.MAX_FILLS + 1)

    modules = {
        "version": "8.2.1",
        "BitunixFetcher": Fetcher,
        "WeexFetcher": Fetcher,
    }
    monkeypatch.setattr(pb8_exchange_helper, "_load_modules", lambda _path: modules)

    async def build_client(*_args):
        return Client()

    monkeypatch.setattr(pb8_exchange_helper, "_build_client", build_client)

    result = asyncio.run(pb8_exchange_helper._dispatch({
        "pb8_dir": str(tmp_path),
        "exchange": "bitunix",
        "operation": "fills",
        "credentials": {"key": "key", "secret": "secret"},
        "since": 0,
        "until": 10,
    }))

    assert result == {"version": "8.2.1", "fills": [], "too_many": True}


def test_bitunix_saturated_trade_page_requests_smaller_window(monkeypatch, tmp_path) -> None:
    """A full Bitunix page is ambiguous and must be paged instead of accepted as complete."""
    class Client:
        async def load_markets(self):
            return None

        async def close(self):
            return None

    class Fetcher:
        trade_limit = 100

        def __init__(self, _client):
            pass

        async def fetch(self, _since, _until, _state):
            return [{"id": str(index)} for index in range(self.trade_limit)]

    monkeypatch.setattr(pb8_exchange_helper, "_load_modules", lambda _path: {
        "version": "8.2.1",
        "BitunixFetcher": Fetcher,
        "WeexFetcher": Fetcher,
    })

    async def build_client(*_args):
        return Client()

    monkeypatch.setattr(pb8_exchange_helper, "_build_client", build_client)

    result = asyncio.run(pb8_exchange_helper._dispatch({
        "pb8_dir": str(tmp_path),
        "exchange": "bitunix",
        "operation": "fills",
        "credentials": {"key": "key", "secret": "secret"},
        "since": 0,
        "until": 10,
    }))

    assert result == {"version": "8.2.1", "fills": [], "too_many": True}
