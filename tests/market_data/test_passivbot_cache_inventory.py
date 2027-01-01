"""Read-only PB8/PB9 cache inventory, detail views and version separation."""

from pathlib import Path
import sqlite3

from fastapi import FastAPI
from fastapi.testclient import TestClient
import numpy as np
import pytest

from api import heatmap, market_data
from api.auth import require_auth
from backend.market import passivbot_cache_inventory as caches
from tests.market_data.passivbot_cache_files import (
    MINUTE, ms, snapshot, write_dataset, write_live, write_store,
)

LIVE_BTC = ("bybit", "pb9_cache:1m", "BTC_USDT:USDT")


@pytest.fixture
def roots(tmp_path, monkeypatch):
    """Provide separate PB8 and PB9 checkouts without touching configured ones."""
    found = {name: tmp_path / name for name in ("pb8", "pb9")}
    for path in found.values():
        (path / "caches").mkdir(parents=True)
    monkeypatch.setattr(caches, "_get_pb8_root_dir", lambda: found["pb8"])
    monkeypatch.setattr(caches, "_get_pb9_root_dir", lambda: found["pb9"])
    monkeypatch.setattr(market_data, "_inventory_tradfi_mapping_statuses", dict)
    return found


@pytest.fixture
def client(roots):
    """Serve the real Market Data and heatmap routes with a signed-in user."""
    app = FastAPI()
    app.include_router(market_data.router, prefix="/api")
    app.include_router(heatmap.router, prefix="/api/heatmap")
    app.dependency_overrides[require_auth] = lambda: None
    return TestClient(app)


def only(rows):
    """Return the single expected row."""
    assert len(rows) == 1, rows
    return rows[0]


def test_versions_and_source_stores_stay_separate(roots):
    """Each generation lists its own source candles while prepared arrays stay excluded."""
    write_live(roots["pb8"], "bybit", "1m", "ETH_USDT:USDT", "2026-01-02", range(1440))
    write_live(roots["pb9"], "bybit", "1h", "BTC_USDT:USDT", "2026-01-02", range(24))
    write_store(roots["pb9"], "bybit", "BTC/USDT:USDT", 2026, 1, range(100))
    write_dataset(roots["pb9"], "bybit__BTC__x__abc", {"BTC": {}}, ms(2026, 1, 1), 2880)

    pb8, pb9 = (caches.list_rows(view, "bybit") for view in ("pb8_cache", "pb9_cache"))

    assert only(pb8)["dataset"] == "pb8_cache:1m"
    assert pb8[0]["coin"] == "ETH_USDT:USDT"
    assert [row["dataset"] for row in pb9] == [
        "pb9_cache:1h", "pb9_cache:store:1m"]
    assert [row["timeframe"] for row in pb9] == ["1h", "1m"]
    assert [row["n_files"] for row in pb9] == [1, 2]
    assert all(row["total_bytes"] > 0 and row["status"] == "ok" for row in pb9)
    assert len({row["row_id"] for row in pb8 + pb9}) == 3


def test_live_period_counts_stored_candles_and_missing_days(roots):
    """Start and end dates never imply that the candles between them exist."""
    write_live(roots["pb9"], "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", range(1440))
    write_live(roots["pb9"], "bybit", "1m", "BTC_USDT:USDT", "2026-01-03", range(720))

    row = only(caches.list_rows("pb9_cache", "bybit"))

    assert (row["first_candle"], row["last_candle"]) == ("2026-01-01 00:00", "2026-01-03 11:59")
    assert (row["candles"], row["expected_candles"], row["coverage_pct"]) == (2160, 3600, 60.0)
    assert (row["missing_days_count"], row["missing_days_sample"]) == (1, "20260102")
    assert row["status"] == "gaps"


def test_duplicate_and_invalid_live_candles_never_hide_missing_ones(roots, client):
    """Table, heatmap and chart agree on the distinct valid candles of a shard."""
    path = write_live(roots["pb9"], "bybit", "1m", "BTC_USDT:USDT", "2026-01-01",
                      [*range(720), 719, *range(721, 1440)])
    row = only(caches.list_rows("pb9_cache", "bybit"))
    assert (row["candles"], row["expected_candles"], row["coverage_pct"]) == (1439, 1440, 99.93)
    assert (row["missing_days_count"], row["status"]) == (1, "partial")
    assert row["status_detail"] == "1 duplicate timestamp ignored"

    rows = np.load(path)
    rows["ts"][10] += 1  # off the minute grid
    rows["ts"][20] -= caches.DAY_MS  # another day
    rows["c"][30] = np.nan
    np.save(path, rows[::-1])  # unsorted
    row = only(caches.list_rows("pb9_cache", "bybit"))
    assert row["candles"] == 1436
    assert row["status_detail"] == "1 duplicate timestamp ignored; 3 invalid candles ignored"
    ref = caches.parse_ref(*LIVE_BTC)
    presence, candles = caches.load_presence(ref), caches.load_candles(ref)
    stored = ms(2026, 1, 1) + np.flatnonzero(presence["days"]["20260101"]) * MINUTE
    assert candles["ts"].tolist() == stored.tolist()
    assert len(stored) == 1436
    assert presence["problems"] == ["2026-01-01.npy: 1 duplicate timestamp ignored",
                                    "2026-01-01.npy: 3 invalid candles ignored"]


def test_month_entries_without_prices_are_not_counted(roots):
    """A validity mark without usable prices is no stored candle in any view."""
    path = write_store(roots["pb9"], "bybit", "BTC/USDT:USDT", 2026, 1, range(100))
    body = np.load(path)
    body[50, 2] = np.nan
    np.save(path, body)
    row = only(caches.list_rows("pb9_cache", "bybit"))
    assert (row["candles"], row["coverage_pct"], row["status_detail"]) == (99, 99.0, "1 invalid candle ignored")
    ref = caches.parse_ref("bybit", "pb9_cache:store:1m", "BTC_USDT:USDT")
    assert int(caches.load_presence(ref)["days"]["20260101"].sum()) == len(caches.load_candles(ref)) == 99


def test_preallocated_month_counts_only_valid_candles(roots):
    """A full-size month file is not evidence of a complete month."""
    write_store(roots["pb8"], "bybit", "BTC/USDT:USDT", 2026, 1, [*range(10, 20), *range(1440, 2880)])
    row = only(caches.list_rows("pb8_cache", "bybit"))

    assert row["candles"] == 1450
    assert (row["first_candle"], row["last_candle"]) == ("2026-01-01 00:10", "2026-01-02 23:59")
    assert row["missing_days_sample"] == "20260101"
    assert row["coverage_pct"] == 50.52

    presence = caches.load_presence(caches.parse_ref(row["exchange"], row["dataset"], row["coin"]))
    assert {day: int(mask.sum()) for day, mask in presence["days"].items()} == {"20260101": 10, "20260102": 1440}
    assert presence["problems"] == []


def test_exchange_and_symbol_mapping(roots):
    """Binance aliases, combined sources and HIP-3 symbols land on the right exchange."""
    write_live(roots["pb9"], "binanceusdm", "1m", "BTC_USDT:USDT", "2026-01-01", range(5))
    write_live(roots["pb9"], "hyperliquid", "1m", "XYZ-GOOGL_USDC:USDC", "2026-01-01", range(5))
    write_dataset(roots["pb9"], "combined__2__x__abc",
                  {"BTC": {"exchange": "binanceusdm"}, "ETH": {"exchange": "bybit"}, "XRP": {}}, ms(2026, 1, 1), 100)

    binance = caches.list_rows("pb9_cache", "binance")
    assert [(row["exchange"], row["coin"]) for row in binance] == [("binanceusdm", "BTC_USDT:USDT")]
    assert caches.list_rows("pb9_cache", "bybit") == []
    rows = market_data._collect_inventory_rows("hyperliquid", "pb9_cache")
    assert rows[0]["coin"] == "XYZ-GOOGL_USDC:USDC"
    assert market_data._filter_inventory_rows(rows, "googl", "xyz")


def test_prepared_datasets_are_not_scanned_or_counted(roots, monkeypatch):
    """Prepared computation caches are not part of the source candle inventory."""
    for version, root in roots.items():
        write_dataset(root, "bybit__2__x__abc", {"BTC": {}, "ETH": {}}, ms(2026, 1, 1), 100)
    before = {name: snapshot(root) for name, root in roots.items()}
    directories = caches._directories
    def only_source_directories(path):
        assert path.name != "hlcvs_data", "Prepared datasets must not even be scanned"
        return directories(path)
    monkeypatch.setattr(caches, "_directories", only_source_directories)
    for view in ("pb8_cache", "pb9_cache"):
        payload = market_data._build_inventory_dataset_payload("bybit", view)
        assert payload["rows"] == []
        metrics = {item["label"]: item["value"] for item in payload["metrics"]}
        assert metrics["coins"] == metrics["files"] == "0"
    assert before == {name: snapshot(root) for name, root in roots.items()}


def test_damaged_empty_and_unsupported_stocks_are_explained(roots):
    """Broken files never stop the list or count as candles."""
    root = roots["pb9"]
    write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", range(1440))
    write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-02", range(1440)).write_bytes(b"broken")
    (root / "caches/ohlcv/bybit/1m/EMPTY_USDT:USDT").mkdir()
    (root / "caches/ohlcv/bybit/notes").mkdir()
    write_store(root, "bybit", "OLD/USDT:USDT", 2026, 1, range(10), schema=99)
    write_store(root, "bybit", "CUT/USDT:USDT", 2026, 1, range(10)).write_bytes(b"x")
    write_store(root, "bybit", "GONE/USDT:USDT", 2026, 1, range(10)).unlink()
    (root / "caches/ohlcvs/data/bybit/1m/GONE_USDT_USDT/2026/01.valid.npy").unlink()
    write_store(root, "bybit", "LOOSE/USDT:USDT", 2026, 1, range(10), register=False)
    cut = write_dataset(root, "bybit__A__x__1", {"A": {}}, ms(2026, 1, 1), 100) / "hlcvs.npy.gz"
    cut.write_bytes(cut.read_bytes()[:-20])
    (write_dataset(root, "bybit__B__x__2", {"B": {}}, ms(2026, 1, 1), 100) / "manifest.json").write_text("{")
    write_dataset(root, "bybit__C__x__3", {"C": {}}, ms(2026, 1, 1), 100, schema=99)
    (root / "caches/hlcvs_data/bybit__D__x__4").mkdir()

    found = {row["coin"] or row["dataset"]: row for row in caches.list_rows("pb9_cache", "bybit")}

    def state(name):
        return found[name]["status"], found[name]["status_detail"]

    assert state("BTC_USDT:USDT") == ("damaged", "1 unreadable file")
    assert found["BTC_USDT:USDT"]["candles"] == 1440
    assert state("EMPTY_USDT:USDT") == ("empty", "No candles stored")
    assert found["notes"]["status"] == "unsupported"
    assert state("OLD_USDT:USDT") == ("partial", "1 month in an unsupported format")
    assert state("CUT_USDT:USDT") == ("damaged", "1 unreadable month")
    assert state("GONE_USDT:USDT") == ("partial", "1 registered month without files")
    assert state("LOOSE_USDT_USDT") == ("partial", "1 month not registered in the catalog")
    assert not any(found[name]["has_detail"] for name in ("EMPTY_USDT:USDT", "OLD_USDT:USDT"))


def test_temporary_files_and_links_are_not_listed(roots, tmp_path):
    """Publish directories, materialized runs, locks and links are no stocks."""
    root = roots["pb9"]
    (root / "caches/ohlcvs/materialized/run").mkdir(parents=True)
    (root / "caches/hlcvs_data/.bybit__BTC.tmp-1").mkdir(parents=True)
    (root / "caches/ohlcv/fake").mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "caches/ohlcv/bybit/1m").mkdir(parents=True)
    (root / "caches/ohlcv/bybit/1m/LINK_USDT:USDT").symlink_to(outside)
    shard = write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", range(5))
    (shard.parent / "2026-13-01.npy").write_bytes(b"")
    (shard.parent / "index.json").write_text("{}")
    (shard.parent / ".2026-01-02.npy.tmp").write_bytes(b"")

    assert only(caches.list_rows("pb9_cache", "bybit"))["n_files"] == 1
    with pytest.raises(caches.CacheDetailUnavailable, match="Linked"):
        caches.load_presence(caches.parse_ref("bybit", "pb9_cache:1m", "LINK_USDT:USDT"))


@pytest.mark.parametrize("exchange,dataset,coin", [
    ("..", "pb9_cache:1m", "BTC"), ("bybit", "pb9_cache:1m", "../BTC"), ("bybit", "pb9_cache:dataset:../x", "BTC"),
    ("bybit", "pb9_cache:dataset:.hidden", "BTC"), ("bybit", "pb9_cache:7m", "BTC"), ("bybit", "pb7_cache:1m", "BTC"),
    ("bybit", "pb9_cache:live:1m", "BTC"), ("bybit", "pb9_cache", "BTC"), ("", "pb9_cache:1m", "BTC"),
])
def test_invalid_references_are_rejected(exchange, dataset, coin):
    """Browser-supplied names cannot leave the cache stores."""
    with pytest.raises(caches.CacheDetailUnavailable):
        caches.parse_ref(exchange, dataset, coin)


def test_changed_files_update_the_inventory(roots):
    """Summaries are reused only while their files stay unchanged."""
    write_live(roots["pb9"], "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", range(10))
    first = market_data._build_inventory_dataset_payload("bybit", "pb9_cache")
    assert market_data._build_inventory_dataset_payload("bybit", "pb9_cache")["revision"] == first["revision"]
    write_live(roots["pb9"], "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", range(20))
    second = market_data._build_inventory_dataset_payload("bybit", "pb9_cache")
    assert second["rows"][0]["candles"] == 20
    assert second["revision"] != first["revision"]


def test_catalog_is_read_without_side_files_and_follows_an_active_writer(roots):
    """An idle WAL catalog gains no side files; a running writer stays readable."""
    write_store(roots["pb9"], "bybit", "BTC/USDT:USDT", 2026, 1, range(10))
    catalog = roots["pb9"] / "caches/ohlcvs/catalog.sqlite"
    writer = sqlite3.connect(catalog)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.close()
    before = snapshot(roots["pb9"])
    assert only(caches.list_rows("pb9_cache", "bybit"))["status"] == "ok"
    assert snapshot(roots["pb9"]) == before

    writer = sqlite3.connect(catalog)
    writer.execute("DELETE FROM chunks")
    writer.commit()
    assert "not registered" in only(caches.list_rows("pb9_cache", "bybit"))["status_detail"]
    writer.close()
    catalog.write_bytes(b"not a database" * 100)
    row = only(caches.list_rows("pb9_cache", "bybit"))
    assert row["candles"] == 10
    assert "Catalog unreadable" in row["status_detail"]


def test_changed_month_is_reported_against_its_checksum(roots):
    """Detail views name a month whose content no longer matches the catalog."""
    path = write_store(roots["pb9"], "bybit", "BTC/USDT:USDT", 2026, 1, range(10))
    body = np.load(path)
    body[0] = 1
    np.save(path, body)
    assert caches.load_presence(caches.parse_ref("bybit", "pb9_cache:store:1m", "BTC_USDT:USDT"))["problems"] == [
        "2026-01 does not match its catalog checksum"]


def test_views_serve_every_store_and_change_nothing(roots, client):
    """Inventory, heatmaps and charts work end to end without writing to a cache."""
    root = roots["pb9"]
    for day in ("2026-01-01", "2026-01-02"):
        write_live(root, "bybit", "1m", "BTC_USDT:USDT", day, range(1440))
    write_live(root, "bybit", "1h", "BTC_USDT:USDT", "2026-01-02", range(24))
    write_store(root, "bybit", "BTC/USDT:USDT", 2026, 1, range(3000))
    write_dataset(root, "bybit__BTC__x__abc", {"BTC": {}}, ms(2026, 1, 1), 2880)
    before = snapshot(root)

    payload = client.get("/api/market-data/inventory/bybit", params={"view": "pb9_cache"}).json()
    assert payload["read_only"] is True
    assert len(payload["rows"]) == 3
    for row in payload["rows"]:
        query = {key: row[key] for key in ("exchange", "dataset", "coin")}
        info = client.get("/api/heatmap/info", params=query).json()
        assert info["is_candles"] is (row["timeframe"] == "1m")
        assert info["months"] == ["2026-01"]
        overview = client.get("/api/heatmap/overview", params=query).json()
        assert overview["error"] is None and "candles stored" in overview["figure"]
        minutes = client.get("/api/heatmap/minutes", params={**query, "month": "2026-01"}).json()
        assert bool(minutes["figure"]) is (row["timeframe"] == "1m")
        chart = client.get("/api/market-data/inventory/chart/ohlcv", params=query)
        assert chart.status_code == 200
        assert "no-store" in chart.headers["cache-control"]
        assert ("var NOOPEN=false" in chart.text) is (row["store"] == "live")
        update = client.get("/api/market-data/inventory/chart/ohlcv", params={**query, "data_only": True}).json()
        assert update["layers"]["1h"]["ts"]
        layers = client.get("/api/market-data/inventory/chart/ohlcv/layers", params={
            **query, "need_tf": "1m" if row["timeframe"] == "1m" else "1h",
            "range_start": "2026-01-02 00:00", "range_end": "2026-01-02 06:00"})
        assert layers.status_code == 200, layers.text
        assert layers.json()
    assert snapshot(root) == before


def test_detail_views_explain_unavailable_data(roots, client):
    """A missing source-candle entry gives a reason instead of an error."""
    query = dict(zip(("exchange", "dataset", "coin"), LIVE_BTC))
    assert "no longer exists" in client.get("/api/heatmap/overview", params=query).json()["error"]
    chart = client.get("/api/market-data/inventory/chart/ohlcv", params=query)
    assert chart.status_code == 200 and "no longer exists" in chart.text


@pytest.mark.parametrize("view", ["pb8_cache", "pb9_cache"])
def test_prepared_dataset_detail_routes_are_not_available(roots, client, view):
    """Old prepared-dataset links cannot expose calculation caches through Market Data."""
    root = roots[view.replace("_cache", "")]
    write_dataset(root, "bybit__2__x__abc", {"BTC": {}, "ETH": {}}, ms(2026, 1, 1), 100)
    before = snapshot(root)
    query = {"exchange": "bybit", "dataset": view + ":dataset:bybit__2__x__abc", "coin": "BTC_USDT:USDT"}
    with pytest.raises(caches.CacheDetailUnavailable):
        caches.parse_ref(**query)
    for endpoint in ("/api/heatmap/overview", "/api/heatmap/minutes"):
        data = client.get(endpoint, params={**query, "month": "2026-01"}).json()
        assert data.get("error")
        assert not data.get("figure")
    chart = client.get("/api/market-data/inventory/chart/ohlcv", params=query)
    assert "Invalid cache selection" in chart.text
    assert "var L=" not in chart.text
    assert snapshot(root) == before


def test_raw_candle_totals_ignore_prepared_datasets(roots):
    """Source file totals are independent of prepared arrays containing the same coins."""
    write_live(roots["pb9"], "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", range(100))
    expected = market_data._build_inventory_dataset_payload("bybit", "pb9_cache")
    write_dataset(roots["pb9"], "bybit__2__x__abc", {"BTC": {}, "ETH": {}}, ms(2026, 1, 1), 100)
    actual = market_data._build_inventory_dataset_payload("bybit", "pb9_cache")
    assert actual["rows"] == expected["rows"]
    assert actual["metrics"] == expected["metrics"]


@pytest.mark.parametrize("view", ["pb8_cache", "pb9_cache"])
def test_mutation_routes_reject_both_views(roots, client, view):
    """No delete route accepts a Passivbot runtime cache."""
    root = roots[view[:3]]
    write_live(root, "bybit", "1m", "BTC_USDT:USDT", "2026-01-01", range(5))
    before = snapshot(root)
    for action in ("delete-selected", "delete-older", "clear-dataset"):
        result = client.post(f"/api/market-data/inventory/bybit/{action}", json={
            "view": view, "coins": ["BTC_USDT:USDT"], "cutoff_day": "20270101"}).json()
        assert result["success"] is False, action
        assert "read-only" in result["error"]
    assert snapshot(root) == before


def test_missing_runtime_is_explained(monkeypatch):
    """A machine without PB9 shows a clear empty view."""
    monkeypatch.setattr(caches, "_get_pb9_root_dir", lambda: None)
    payload = market_data._build_inventory_dataset_payload("bybit", "pb9_cache")
    assert payload["rows"] == []
    assert "Check the PB9 installation" in payload["empty_message"]
