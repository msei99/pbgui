"""Offline regressions for public candle client ownership and market reuse."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from backend.market import binance_best_1m as binance
from backend.market import bybit_best_1m as bybit
from backend.market import candle_public_clients as clients_module
from backend.market.candle_public_clients import PublicCandleClients, public_candle_client


@pytest.fixture
def exchanges(monkeypatch):
    """Record public client construction, implicit metadata loads and session cleanup."""
    created = []

    class Exchange:
        """Model CCXT loading market metadata only on the first OHLCV call."""

        def __init__(self, options):
            self.options = options
            self.closed = 0
            self.market_loads = 0
            self.fetches = []
            self.session = self
            created.append(self)

        def close(self):
            """Count deterministic session cleanup."""
            self.closed += 1

        def fetch_ohlcv(self, symbol, **kwargs):
            """Return no candles while recording per-client market initialization."""
            if not self.fetches:
                self.market_loads += 1
            self.fetches.append((symbol, kwargs))
            return []

    import ccxt

    monkeypatch.setattr(ccxt, "bybit", Exchange)
    monkeypatch.setattr(ccxt, "binanceusdm", Exchange)
    monkeypatch.setattr(bybit, "_coin_to_ccxt_symbol", lambda coin: coin + "/USDT:USDT")
    monkeypatch.setattr(binance, "_coin_to_ccxt_symbol", lambda coin: coin + "/USDT:USDT")
    monkeypatch.setattr(bybit, "append_exchange_download_log", lambda *args, **kwargs: None)
    monkeypatch.setattr(binance, "append_exchange_download_log", lambda *args, **kwargs: None)
    return created


@pytest.mark.parametrize("exchange", ["bybit", "binanceusdm"])
def test_actual_coin_fetches_reuse_one_market_load(exchanges, exchange):
    """Two real public fetch entry points share metadata within an explicit owner."""
    owner = PublicCandleClients()
    try:
        for coin in ("BTC", "ETH"):
            if exchange == "bybit":
                assert bybit._fetch_bybit_1m_range(
                    coin=coin, start_ms=0, end_ms=60_000, timeout_s=3, clients=owner,
                ) == ({}, 0, None)
            else:
                binance.update_latest_binance_1m_for_coin(coin=coin, timeout_s=3, clients=owner)
        assert len(exchanges) == 1
        assert exchanges[0].market_loads == 1
        assert [row[0] for row in exchanges[0].fetches] == ["BTC/USDT:USDT", "ETH/USDT:USDT"]
        assert exchanges[0].options["enableRateLimit"] is (exchange == "binanceusdm")
        if exchange == "bybit":
            assert exchanges[0].options["options"]["fetchMarkets"]["types"] == ["linear"]
    finally:
        owner.close()
    assert exchanges[0].closed == 1


def test_timeout_change_expiry_and_cycles_refresh_metadata(monkeypatch, exchanges):
    """Changed timeouts, five-minute expiry and a new cycle cannot reuse old metadata."""
    now = [100.0]
    monkeypatch.setattr(clients_module.time, "monotonic", lambda: now[0])
    owner = PublicCandleClients()
    with owner.borrow("bybit", 3):
        pass
    with owner.borrow("bybit", 4):
        pass
    assert exchanges[0].closed == 1
    now[0] += 300
    with owner.borrow("bybit", 4):
        pass
    assert exchanges[1].closed == 1
    owner.close()
    owner.close()
    with public_candle_client("bybit", 4):
        pass
    assert len(exchanges) == 4
    assert [client.closed for client in exchanges] == [1, 1, 1, 1]
    with pytest.raises(RuntimeError, match="closed"):
        with owner.borrow("bybit", 4):
            pass


def test_standalone_fetch_failure_closes_session(monkeypatch, exchanges):
    """A failed fetch outside PBData has its own short-lived client and leaves no session."""
    with public_candle_client("bybit", 2) as client:
        client_type = type(client)

    def fail(*args, **kwargs):
        """Simulate a transient exchange failure."""
        raise TimeoutError("offline test")

    monkeypatch.setattr(client_type, "fetch_ohlcv", fail)
    result = bybit._fetch_bybit_1m_range(coin="BTC", start_ms=0, end_ms=60_000, timeout_s=2)
    assert "TimeoutError" in result[2]
    assert all(client.closed == 1 for client in exchanges)


def test_borrowing_serializes_workers_and_close_waits(exchanges):
    """Cleanup never closes a session underneath an active fetch in another thread."""
    owner = PublicCandleClients()
    entered, release, close_started = threading.Event(), threading.Event(), threading.Event()

    def fetch():
        """Hold the client as a blocking synchronous request would."""
        with owner.borrow("bybit", 3):
            entered.set()
            assert release.wait(5)
            assert exchanges[0].closed == 0

    def close():
        """Signal that cleanup is waiting for the fetch to leave."""
        close_started.set()
        owner.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        fetching = pool.submit(fetch)
        try:
            assert entered.wait(5)
            closing = pool.submit(close)
            assert close_started.wait(5)
            assert not closing.done()
        finally:
            release.set()
        fetching.result(timeout=5)
        closing.result(timeout=5)
    assert exchanges[0].closed == 1


def test_cancelled_thread_fetch_closes_after_worker_returns(exchanges):
    """Async cancellation still allows cleanup to drain the synchronous borrower."""
    owner = PublicCandleClients()
    entered, release = threading.Event(), threading.Event()

    def fetch():
        """Simulate a request continuing briefly after to_thread cancellation."""
        with owner.borrow("bybit", 3):
            entered.set()
            assert release.wait(5)
            assert exchanges[0].closed == 0

    async def exercise():
        """Cancel the async waiter, then perform PBData's off-thread owner cleanup."""
        task = asyncio.create_task(asyncio.to_thread(fetch))
        try:
            assert await asyncio.to_thread(entered.wait, 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            release.set()
            await asyncio.to_thread(owner.close)

    asyncio.run(exercise())
    assert exchanges[0].closed == 1


def test_one_broken_close_does_not_skip_other_clients(monkeypatch, exchanges):
    """One session failing cleanup does not leak the other exchange session."""
    owner = PublicCandleClients()
    with owner.borrow("bybit", 3):
        pass
    with owner.borrow("binanceusdm", 3):
        pass

    def fail():
        """Simulate a broken session cleanup."""
        raise OSError("offline cleanup failure")

    monkeypatch.setattr(exchanges[0], "close", fail)
    owner.close()
    assert exchanges[1].closed == 1


def test_installed_bybit_dispatches_only_linear_market_metadata(monkeypatch):
    """The actual installed CCXT parser honors the linear-only public client option."""
    owner = PublicCandleClients()
    categories = []

    def futures(params):
        """Capture metadata requests without any network access."""
        categories.append(params["category"])
        return []

    def unexpected(*args, **kwargs):
        """Reject spot/options metadata requests in the perpetual-only path."""
        pytest.fail("Unrelated market metadata requested")

    try:
        with owner.borrow("bybit", 3) as client:
            monkeypatch.setattr(client, "fetch_future_markets", futures)
            monkeypatch.setattr(client, "fetch_spot_markets", unexpected)
            monkeypatch.setattr(client, "fetch_option_markets", unexpected)
            monkeypatch.setattr(client, "load_time_difference", lambda: 0)
            assert client.fetch_markets() == []
    finally:
        owner.close()
    assert categories == ["linear"]


@pytest.mark.parametrize("exchange", ["bybit", "binance"])
def test_pbdata_cycles_own_and_close_clients(monkeypatch, tmp_path, exchanges, exchange):
    """Actual daemon loops share one owner per cycle, then close before waiting or cancellation."""
    from backend.services import PBData as pbdata_module
    from backend.services.PBData import PBData

    owner = PBData.__new__(PBData)
    setattr(owner, f"_{exchange}_latest_1m_enabled", True)
    for key, value in {"interval_seconds": 60, "coin_pause_seconds": 0,
                       "min_lookback_days": 1, "max_lookback_days": 2,
                       "api_timeout_seconds": 3}.items():
        setattr(owner, f"_{exchange}_latest_1m_{key}", value)
    owner._market_data_status = {}
    monkeypatch.setattr(pbdata_module, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(pbdata_module, "load_market_data_config", lambda: None)
    monkeypatch.setattr(pbdata_module, "get_effective_enabled_coins", lambda *args, **kwargs: (["BTC", "ETH"], [], False))
    monkeypatch.setattr(pbdata_module, "_refresh_inventory_coin", lambda *args: None)
    monkeypatch.setattr(binance, "get_newest_day", lambda coin: "")
    monkeypatch.setattr(pbdata_module, "_queue_daily_checksum_jobs", lambda **kwargs: [])
    monkeypatch.setattr("backend.market.market_data_integrity.initial_scan_required", lambda exchange: False)
    monkeypatch.setattr("backend.market.market_data_integrity.day_is_finalized", lambda **kwargs: True)
    monkeypatch.setattr("backend.market.market_data_integrity.oldest_unfinalized_day", lambda **kwargs: None)
    monkeypatch.setattr(bybit, "get_storage_coin_dir", lambda coin: coin)
    monkeypatch.setattr(bybit, "get_day_path", lambda coin, day: tmp_path / f"{coin}-{day}.npz")
    now = pbdata_module.datetime(2026, 1, 3, 1, tzinfo=pbdata_module.timezone.utc)
    monkeypatch.setattr(pbdata_module, "_bybit_cycle_window", lambda: (now, now.date(), now.date() - pbdata_module.timedelta(days=1), True))
    waits = []

    async def publish(*args):
        """Keep daemon monitoring in memory only."""

    async def sleep(seconds):
        """Skip startup offsets and empty per-coin delays in the isolated loop."""

    async def wait(*args):
        """Verify close before the scheduled wait and stop after two completed cycles."""
        waits.append(1)
        assert len(exchanges) == len(waits)
        assert all(client.closed == 1 for client in exchanges)
        assert all(len(client.fetches) == 2 for client in exchanges)
        if len(waits) == 2:
            raise asyncio.CancelledError
        return True

    monkeypatch.setattr(owner, "_update_market_data_status", publish)
    monkeypatch.setattr(pbdata_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(pbdata_module, "_wait_for_flag", wait)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(getattr(owner, f"_{exchange}_latest_1m_loop")())
    assert len(waits) == 2
