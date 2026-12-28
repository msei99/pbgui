"""Tests for market-data source index label handling."""

from __future__ import annotations

import json
import random

import pytest

from backend.market import market_data_sources as sources
from backend.market import market_data_tradfi as tradfi


@pytest.mark.parametrize("length", [0, 1, 17, 359, 360, 361])
def test_packed_counts_match_independent_minute_decoding(length) -> None:
    """Count every byte pattern and randomized day lengths without changing source semantics."""
    blocks = [bytes([value]) for value in range(256)]
    blocks.append(random.Random(17).randbytes(length))
    for block in blocks:
        decoded = [(value >> shift) & 3 for value in block for shift in (0, 2, 4, 6)]
        assert sources._count_source_codes(block) == {code: decoded.count(code) for code in range(4)}


@pytest.mark.parametrize("exchange", ["bybit", "hyperliquid"])
@pytest.mark.parametrize("cutoff_minute,lag", [(0, 0), (615, 5), (1439, 0)])
def test_daily_counts_preserve_cutoff_lag_and_legacy_labels(monkeypatch, exchange, cutoff_minute, lag) -> None:
    """Packed counting preserves current-day missing cutoffs and exchange-specific labels."""
    from datetime import datetime, timezone

    codes = [(minute // 7) % 4 for minute in range(1440)]
    block = bytes(sum(codes[offset + slot] << (slot * 2) for slot in range(4)) for offset in range(0, 1440, 4))
    monkeypatch.setattr(sources, "get_source_index_path", lambda *args: None)
    monkeypatch.setattr(sources, "_read_index", lambda path: (20240101, 1, block))
    cutoff = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000) + cutoff_minute * 60_000
    actual = sources.get_daily_source_counts_for_range(exchange=exchange, coin="BTC", cutoff_ts_ms=cutoff, lag_minutes=lag)
    other = codes.count(3) if exchange == "hyperliquid" else 0
    assert actual == {"20240101": {
        "missing": codes[:cutoff_minute - lag + 1].count(0),
        "api": codes.count(1) + (0 if exchange == "hyperliquid" else codes.count(3)),
        "l2Book_mid": codes.count(2),
        "other_exchange": other,
    }}


class _JsonResponse:
    """Minimal urllib response context manager for Tiingo tests."""

    def __init__(self, payload) -> None:
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        return None

    def read(self) -> bytes:
        return json.dumps(self.payload).encode("utf-8")


def test_non_hyperliquid_other_code_is_reported_as_api(monkeypatch, tmp_path) -> None:
    """Legacy OKX archive source code 3 displays as official API data."""

    monkeypatch.setattr(
        sources,
        "get_source_index_path",
        lambda exchange, coin: tmp_path / str(exchange) / str(coin) / "sources.idx",
    )

    sources.update_source_index_for_day(
        exchange="okx",
        coin="BTC_USDT:USDT",
        day="2024-01-01",
        minute_indices=[0, 1],
        code=sources.SOURCE_CODE_OTHER,
    )

    minutes = sources.get_source_minutes_for_range(exchange="okx", coin="BTC_USDT:USDT")
    counts = sources.get_daily_source_counts_for_range(exchange="okx", coin="BTC_USDT:USDT")

    assert minutes["20240101"]["00"] == {0: "api", 1: "api"}
    assert counts["20240101"]["api"] == 2
    assert counts["20240101"]["other_exchange"] == 0


def test_hyperliquid_other_code_stays_other_exchange(monkeypatch, tmp_path) -> None:
    """Hyperliquid fallback source code 3 keeps the other_exchange label."""

    monkeypatch.setattr(sources, "get_source_index_path", lambda exchange, coin: tmp_path / str(exchange) / str(coin) / "sources.idx")

    sources.update_source_index_for_day(
        exchange="hyperliquid",
        coin="BTC_USDC:USDC",
        day="2024-01-01",
        minute_indices=[0],
        code=sources.SOURCE_CODE_OTHER,
    )

    minutes = sources.get_source_minutes_for_range(exchange="hyperliquid", coin="BTC_USDC:USDC")
    counts = sources.get_daily_source_counts_for_range(exchange="hyperliquid", coin="BTC_USDC:USDC")

    assert minutes["20240101"]["00"] == {0: "other_exchange"}
    assert counts["20240101"]["api"] == 0
    assert counts["20240101"]["other_exchange"] == 1


def test_source_index_contains_code_detects_requested_minute_source(monkeypatch, tmp_path) -> None:
    """Fast source presence checks should distinguish Tiingo/fallback history from API minutes."""
    monkeypatch.setattr(
        sources,
        "get_source_index_path",
        lambda exchange, coin: tmp_path / str(exchange) / str(coin) / "sources.idx",
    )
    sources.update_source_index_for_day(
        exchange="hyperliquid",
        coin="XYZ-AAPL_USDC:USDC",
        day="2024-01-01",
        minute_indices=[0],
        code=sources.SOURCE_CODE_API,
    )

    assert sources.source_index_contains_code(
        exchange="hyperliquid",
        coin="XYZ-AAPL_USDC:USDC",
        code=sources.SOURCE_CODE_API,
    ) is True
    assert sources.source_index_contains_code(
        exchange="hyperliquid",
        coin="XYZ-AAPL_USDC:USDC",
        code=sources.SOURCE_CODE_OTHER,
    ) is False

    sources.update_source_index_for_day(
        exchange="hyperliquid",
        coin="XYZ-AAPL_USDC:USDC",
        day="2024-01-01",
        minute_indices=[1],
        code=sources.SOURCE_CODE_OTHER,
    )

    assert sources.source_index_contains_code(
        exchange="hyperliquid",
        coin="XYZ-AAPL_USDC:USDC",
        code=sources.SOURCE_CODE_OTHER,
    ) is True


def test_replace_source_index_clears_stale_minutes(monkeypatch, tmp_path) -> None:
    """Replacing a day must remove source bits for candles no longer on disk."""
    monkeypatch.setattr(sources, "get_source_index_path", lambda exchange, coin: tmp_path / str(exchange) / str(coin) / "sources.idx")

    sources.update_source_index_for_day(
        exchange="bybit",
        coin="BTC_USDT:USDT",
        day="2024-01-01",
        minute_indices=range(1440),
        code=sources.SOURCE_CODE_API,
    )
    sources.update_source_index_for_day(
        exchange="bybit",
        coin="BTC_USDT:USDT",
        day="2024-01-02",
        minute_indices=range(1440),
        code=sources.SOURCE_CODE_API,
    )
    sources.replace_source_index_for_day(
        exchange="bybit",
        coin="BTC_USDT:USDT",
        day="2024-01-01",
        minute_indices=range(1000),
        code=sources.SOURCE_CODE_API,
    )

    counts = sources.get_daily_source_counts_for_range(
        exchange="bybit",
        coin="BTC_USDT:USDT",
        start_day="20240101",
        end_day="20240102",
    )
    assert counts["20240101"]["api"] == 1000
    assert counts["20240101"]["missing"] == 440
    assert counts["20240102"]["api"] == 1440
    assert counts["20240102"]["missing"] == 0


def test_tiingo_refresh_preserves_valid_cache_when_requests_fail(monkeypatch, tmp_path) -> None:
    """Transient Tiingo failures must not replace valid mapped quotes with an empty cache."""
    cache_path = tmp_path / "tradfi_quote_cache.json"
    cache_path.write_text(
        json.dumps(
            {
                "fetched_at": "2026-07-10T12:00:00+00:00",
                "quotes": {
                    "AAPL": {"price": 200.0, "source": "iex_all"},
                    "eurusd": {"price": 1.17, "source": "fx_top"},
                    "REMOVED": {"price": 5.0, "source": "iex_all"},
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(tradfi, "tradfi_quote_cache_path", lambda: cache_path)

    def fail_request(*args, **kwargs):
        raise OSError("Tiingo unavailable")

    monkeypatch.setattr("urllib.request.urlopen", fail_request)

    result = tradfi.refresh_tradfi_quote_cache(
        api_key="test-key",
        records=[{"tiingo_ticker": "AAPL"}, {"tiingo_fx_ticker": "EURUSD"}],
    )

    saved = json.loads(cache_path.read_text(encoding="utf-8"))
    assert saved["fetched_at"] == "2026-07-10T12:00:00+00:00"
    assert saved["quotes"] == {
        "AAPL": {"price": 200.0, "source": "iex_all"},
        "eurusd": {"price": 1.17, "source": "fx_top"},
    }
    assert result["quotes_saved"] == 2


def test_tiingo_refresh_merges_fresh_quotes_with_cached_failed_provider(monkeypatch, tmp_path) -> None:
    """A successful equity refresh must retain cached FX quotes when only FX fails."""
    cache_path = tmp_path / "tradfi_quote_cache.json"
    cache_path.write_text(
        json.dumps(
            {
                "fetched_at": "2026-07-10T12:00:00+00:00",
                "quotes": {
                    "AAPL": {"price": 190.0, "source": "iex_all"},
                    "eurusd": {"price": 1.17, "source": "fx_top"},
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(tradfi, "tradfi_quote_cache_path", lambda: cache_path)

    def partial_response(request, timeout):
        if request.full_url.startswith("https://api.tiingo.com/iex?"):
            return _JsonResponse([{"ticker": "AAPL", "tngoLast": 205.0, "timestamp": "fresh"}])
        raise OSError("Tiingo FX unavailable")

    monkeypatch.setattr("urllib.request.urlopen", partial_response)

    result = tradfi.refresh_tradfi_quote_cache(
        api_key="test-key",
        records=[{"tiingo_ticker": "AAPL"}, {"tiingo_fx_ticker": "EURUSD"}],
    )

    saved = json.loads(cache_path.read_text(encoding="utf-8"))
    assert saved["quotes"]["AAPL"]["price"] == 205.0
    assert saved["quotes"]["AAPL"]["quote_timestamp"] == "fresh"
    assert saved["quotes"]["eurusd"] == {"price": 1.17, "source": "fx_top"}
    assert saved["fetched_at"] != "2026-07-10T12:00:00+00:00"
    assert result["quotes_saved"] == 2
