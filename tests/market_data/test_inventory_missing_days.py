"""Coverage includes missing tails and ages even when no candle file changes."""

from datetime import date, datetime

import pytest

from backend.market import market_data_sources as sources
from backend.services import inventory_cache as cache


class Clock(datetime):
    """Expose a controllable UTC clock without changing date parsing."""
    value = datetime(2027, 1, 2, 9, 0)

    @classmethod
    def utcnow(cls):
        """Return the test's current UTC time."""
        return cls.value


class UtcDate(date):
    """Keep directory inventory dates aligned with the test clock."""
    @classmethod
    def today(cls):
        """Return the current test day."""
        return Clock.value.date()


@pytest.fixture
def store(tmp_path, monkeypatch):
    """Create isolated candle directories, source indexes and an inventory database."""
    monkeypatch.setattr(Clock, "value", datetime(2027, 1, 2, 9, 0))
    monkeypatch.setattr(cache, "datetime", Clock)
    monkeypatch.setattr(cache, "date", UtcDate)
    monkeypatch.setattr(sources, "datetime", Clock)
    monkeypatch.setattr(cache, "_db_path", lambda: tmp_path / "inventory.db")
    monkeypatch.setattr(cache, "get_missing_lag_minutes", lambda exchange: 0)
    monkeypatch.setattr(cache, "get_exchange_raw_root_dir", lambda ex: tmp_path / ex)

    def index_path(exchange, coin):
        """Resolve the source index below the temporary data root."""
        return tmp_path / exchange / "1m_src" / coin / "sources.idx"

    monkeypatch.setattr(sources, "get_source_index_path", index_path)
    monkeypatch.setattr(cache, "get_source_index_path", index_path)

    def add(exchange, day, minutes):
        """Write a day's source bits and create its inventory file entry."""
        path = tmp_path / exchange / "1m" / "BTC_USDT:USDT"
        path.mkdir(parents=True, exist_ok=True)
        (path / f"{day}.npz").touch()
        sources.update_source_index_for_day(
            exchange=exchange, coin=path.name, day=day,
            minute_indices=minutes, code=sources.SOURCE_CODE_API,
        )

    return add


@pytest.mark.parametrize("exchange", ["binanceusdm", "bybit", "okx", "bitget", "hyperliquid"])
def test_missing_tail_after_december_31_is_counted(store, exchange):
    """Every supported exchange includes trailing missing days through the UTC cutoff."""
    store(exchange, "2026-12-31", range(1440))
    row, = cache.get_inventory(exchange, "1m", lag_minutes=5)
    # January 1 is entirely absent; January 2 is expected only through 08:55 UTC.
    assert row["missing_days_count"] == 2
    assert row["missing_days_sample"] == "20270101,20270102"
    assert row["missing_minutes"] == 1440 + 536
    assert row["coverage_pct"] == round(1440 / (1440 + 1440 + 536) * 100, 2)
    assert row["expected_hours"] == round((1440 + 1440 + 536) / 60, 2)
    assert row["newest_day"] == "20261231"


def test_partial_closed_day_counts_but_current_future_minutes_do_not(store):
    """Count incomplete closed days without marking future minutes as missing."""
    store("bybit", "2026-12-31", range(1440))
    store("bybit", "2027-01-01", range(1000))
    store("bybit", "2027-01-02", range(541))
    row, = cache.get_inventory("bybit", "1m")
    assert row["missing_days_count"] == 1
    assert row["missing_days_sample"] == "20270101"
    assert row["missing_minutes"] == 440
    assert row["coverage_pct"] == round((1440 + 1000 + 541) / (2880 + 541) * 100, 2)


def test_complete_elapsed_current_day_is_not_a_missing_day(store):
    """A current day complete through the cutoff reports full coverage."""
    store("binanceusdm", "2027-01-01", range(1440))
    store("binanceusdm", "2027-01-02", range(541))
    row, = cache.get_inventory("binanceusdm", "1m")
    assert row["missing_days_count"] == 0
    assert row["missing_minutes"] == 0
    assert row["coverage_pct"] == 100


def test_lag_crossing_midnight_does_not_create_a_missing_current_day(store, monkeypatch):
    """A grace period spanning midnight excludes the not-yet-due day."""
    monkeypatch.setattr(Clock, "value", datetime(2027, 1, 2, 0, 2))
    store("binanceusdm", "2027-01-01", range(1440))
    row, = cache.get_inventory("binanceusdm", "1m", lag_minutes=5)
    assert row["missing_days_count"] == 0
    assert row["missing_minutes"] == 0
    assert row["coverage_pct"] == 100


def test_background_sweep_updates_january_3_without_any_file_change(store, monkeypatch):
    """Elapsed time alone adds missing days and reduces cached coverage."""
    store("binanceusdm", "2026-12-31", range(1440))
    before, = cache.get_inventory("binanceusdm", "1m")
    assert before["missing_days_count"] == 2
    monkeypatch.setattr(Clock, "value", datetime(2027, 1, 3, 9, 0))
    assert cache.sweep_cache_mtimes() == {"refreshed": 1, "deleted": 0, "unchanged": 0}
    after, = cache.get_inventory("binanceusdm", "1m")
    assert after["missing_days_count"] == 3
    assert after["missing_days_sample"] == "20270101,20270102,20270103"
    assert after["missing_minutes"] == 2880 + 541
    assert after["coverage_pct"] < before["coverage_pct"]


def test_sweep_replaces_old_incorrect_cached_coverage(store):
    """A background sweep repairs metrics cached before the fix."""
    store("binanceusdm", "2026-12-31", range(1440))
    cache.get_inventory("binanceusdm", "1m")
    with cache._get_conn() as conn:
        conn.execute("UPDATE inventory SET coverage_pct=100, missing_days_count=0, missing_minutes=0")
        conn.commit()
    cache.sweep_cache_mtimes()
    row, = cache.get_inventory("binanceusdm", "1m")
    assert row["missing_days_count"] == 2
    assert row["coverage_pct"] < 100


def test_background_sweep_preserves_configured_grace_period(store, monkeypatch):
    """Background refreshes use the same grace period as foreground inventory."""
    monkeypatch.setattr(Clock, "value", datetime(2027, 1, 2, 0, 2))
    monkeypatch.setattr(cache, "get_missing_lag_minutes", lambda exchange: 5)
    store("binanceusdm", "2027-01-01", range(1440))
    cache.get_inventory("binanceusdm", "1m", lag_minutes=5)
    cache.sweep_cache_mtimes()
    row, = cache.get_inventory("binanceusdm", "1m")
    assert row["missing_days_count"] == 0
    assert row["missing_minutes"] == 0
    assert row["coverage_pct"] == 100


@pytest.mark.parametrize("exchange", ["binanceusdm", "bybit", "okx", "bitget", "hyperliquid"])
def test_immediate_refresh_matches_grace_period_across_minute_boundary(store, monkeypatch, exchange):
    """Coins finishing on either side of a minute boundary use the same configured grace."""
    from backend.market import market_data_tradfi as tradfi

    monkeypatch.setattr(tradfi, "tradfi_canonical_type_for_coin", lambda coin: "")
    monkeypatch.setattr(cache, "get_missing_lag_minutes", lambda ex: 60)
    store(exchange, "2027-01-01", range(1440))
    store(exchange, "2027-01-02", range(540))  # Through 08:59; 09:00 is not stored yet.
    for now in (datetime(2027, 1, 2, 8, 59, 59), datetime(2027, 1, 2, 9, 0, 1)):
        monkeypatch.setattr(Clock, "value", now)
        cache.refresh_coin(exchange, "1m", "BTC_USDT:USDT")
        immediate, = cache.get_inventory(exchange, "1m")
        assert immediate["missing_days_count"] == 0
        assert immediate["missing_minutes"] == 0
        assert immediate["coverage_pct"] == 100
        cache.sweep_cache_mtimes()
        swept, = cache.get_inventory(exchange, "1m")
        assert swept == immediate


def test_explicit_zero_grace_still_reports_elapsed_missing_minute(store, monkeypatch):
    """An explicit zero overrides the configured grace instead of being treated as omitted."""
    monkeypatch.setattr(cache, "get_missing_lag_minutes", lambda ex: 60)
    store("binanceusdm", "2027-01-01", range(1440))
    store("binanceusdm", "2027-01-02", range(540))
    cache.refresh_coin("binanceusdm", "1m", "BTC_USDT:USDT", lag_minutes=0)
    row, = cache.get_inventory("binanceusdm", "1m")
    assert row["missing_days_count"] == 1
    assert row["missing_minutes"] == 1


def test_downloading_missing_tail_clears_the_gap(store):
    """Persisting the missing candles clears the previous inventory gap."""
    store("binanceusdm", "2026-12-31", range(1440))
    before, = cache.get_inventory("binanceusdm", "1m")
    assert before["missing_days_count"] == 2
    store("binanceusdm", "2027-01-01", range(1440))
    store("binanceusdm", "2027-01-02", range(541))
    cache.refresh_coin("binanceusdm", "1m", "BTC_USDT:USDT")
    after, = cache.get_inventory("binanceusdm", "1m")
    assert after["newest_day"] == "20270102"
    assert after["missing_days_count"] == 0
    assert after["missing_minutes"] == 0
    assert after["coverage_pct"] == 100


def test_explicit_source_range_includes_days_before_and_after_index(store):
    """Explicit source ranges include absent boundary days and exclude future gaps."""
    store("bybit", "2026-12-31", range(1440))
    counts = sources.get_daily_source_counts_for_range(
        exchange="bybit", coin="BTC_USDT:USDT", start_day="20261230", end_day="20270103",
    )
    assert counts["20261230"]["missing"] == 1440
    assert counts["20261231"]["api"] == 1440
    assert counts["20270101"]["missing"] == 1440
    assert counts["20270102"]["missing"] == 541
    assert counts["20270103"]["missing"] == 0


def test_tradfi_market_closures_remain_excluded_during_background_refresh(store, monkeypatch):
    """Background updates keep non-trading sessions out of missing coverage."""
    from backend.market import market_data_tradfi as tradfi

    store("hyperliquid", "2026-12-31", range(100))
    monkeypatch.setattr(tradfi, "tradfi_canonical_type_for_coin", lambda coin: "equity")
    monkeypatch.setattr(
        tradfi, "tradfi_expected_indices_for_type",
        lambda day, kind: set(range(100)) if day == date(2026, 12, 31) else set(),
    )
    cache.refresh_coin("hyperliquid", "1m", "BTC_USDT:USDT")
    cache.sweep_cache_mtimes()
    row, = cache.get_inventory("hyperliquid", "1m")
    assert row["missing_days_count"] == 0
    assert row["missing_minutes"] == 0
    assert row["coverage_pct"] == 100
    assert row["expected_hours"] == round(100 / 60, 2)
