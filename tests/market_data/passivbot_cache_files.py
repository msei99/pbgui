"""Synthetic PB8/PB9 caches in the formats written by the real checkouts."""

from calendar import monthrange
from datetime import datetime, timezone
import gzip
import io
import json
from pathlib import Path
import sqlite3

import numpy as np

from backend.market import passivbot_cache_inventory as caches

MINUTE = 60_000
LIVE_DTYPE = [("ts", "<i8"), ("o", "<f4"), ("h", "<f4"), ("l", "<f4"), ("c", "<f4"), ("bv", "<f4")]


def ms(*parts: int) -> int:
    """Return a UTC timestamp in milliseconds."""
    return int(datetime(*parts, tzinfo=timezone.utc).timestamp() * 1000)


def write_live(root: Path, exchange: str, timeframe: str, coin: str, day: str, offsets) -> Path:
    """Write one daily shard of the live candle manager."""
    step = caches.timeframe_ms(timeframe)
    start = ms(*map(int, day.split("-")))
    rows = np.array([(start + offset * step, 100, 103, 98, 101, 5) for offset in offsets], dtype=LIVE_DTYPE)
    path = root / "caches/ohlcv" / exchange / timeframe / coin / f"{day}.npy"
    path.parent.mkdir(parents=True, exist_ok=True)
    np.save(path, rows)
    return path


def write_store(root: Path, exchange: str, symbol: str, year: int, month: int, stored,
                *, schema: int = 1, register: bool = True) -> Path:
    """Write one pre-allocated 1m month with its validity mask and catalog record."""
    rows = monthrange(year, month)[1] * 1440
    valid = np.zeros(rows, dtype=bool)
    valid[list(stored)] = True
    body = np.full((rows, 4), np.nan, dtype=np.float32)
    body[valid] = (103, 98, 101, 5)
    folder = root / "caches/ohlcvs/data" / exchange / "1m" / caches._store_directory_name(symbol) / str(year)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{month:02d}.npy"
    np.save(path, body)
    np.save(folder / f"{month:02d}.valid.npy", valid)
    with sqlite3.connect(root / "caches/ohlcvs/catalog.sqlite") as connection:
        connection.execute("CREATE TABLE IF NOT EXISTS chunks (exchange TEXT, timeframe TEXT, symbol TEXT, year INTEGER,"
                           " month INTEGER, rows INTEGER, schema_version INTEGER, checksum TEXT)")
        if register:
            connection.execute("INSERT INTO chunks VALUES (?,?,?,?,?,?,?,?)", (
                exchange, "1m", symbol, year, month, rows, schema, caches._chunk_checksum(body, valid)))
    connection.close()
    return path


def write_dataset(root: Path, name: str, coins: dict[str, dict], start: int, rows: int, *, schema: int = 1) -> Path:
    """Write one prepared backtest dataset; ``coins`` holds exchange and gap facts."""
    folder = root / "caches/hlcvs_data" / name
    folder.mkdir(parents=True, exist_ok=True)
    sources, settings = {}, {}
    for coin, facts in coins.items():
        sources[coin] = {"symbol": f"{coin}/USDT:USDT", "ohlcv_exchange": facts.get("exchange")}
        gaps = facts.get("gaps", [])
        missing = sum((stop - first) // MINUTE + 1 for first, stop in gaps)
        settings[coin] = {} if facts.get("unrecorded") else {
            "coverage_valid_start_ts": start, "coverage_valid_end_ts": start + (rows - 1) * MINUTE,
            "coverage_valid_rows": rows - missing, "coverage_internal_gap_minutes": missing,
            "coverage_internal_gap_windows": gaps}
    values = np.zeros((rows, len(coins), 4), dtype=np.float64)
    values[:] = (103, 98, 101, 5)
    raw = io.BytesIO()
    np.save(raw, values)
    (folder / "hlcvs.npy.gz").write_bytes(gzip.compress(raw.getvalue(), 1))
    (folder / "coins.json").write_text(json.dumps(list(coins)))
    (folder / "market_specific_settings.json").write_text(json.dumps(settings))
    (folder / "manifest.json").write_text(json.dumps({
        "schema_version": schema, "sources": sources,
        "effective": {"start_ts": start, "end_ts": start + (rows - 1) * MINUTE},
        "files": {"hlcvs": {"shape": values.shape, "dtype": "float64"}}}))
    return folder


def snapshot(root: Path) -> dict[str, tuple]:
    """Record every path with size, modification time and mode."""
    return {str(path.relative_to(root)): (path.lstat().st_size, path.lstat().st_mtime_ns, path.lstat().st_mode)
            for path in root.rglob("*")}
