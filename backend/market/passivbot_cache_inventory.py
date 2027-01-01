"""Read-only Market Data inventory of PB8/PB9 source candle caches.

Only live daily candles (caches/ohlcv) and the catalogued monthly candle store
(caches/ohlcvs) belong here. Prepared backtest arrays in caches/hlcvs_data are
internal computation caches: they are not scanned, listed or served by this reader.
Coverage comes from validated stored timestamps and validity masks. No bot code
is imported and no cache files are written, converted or removed.
"""

from __future__ import annotations

import hashlib
import math
import os
import re
import sqlite3
import threading
from collections import OrderedDict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

import numpy as np

from backend.market.market_data import _get_pb8_root_dir, _get_pb9_root_dir

DAY_MS = 86_400_000
LIVE, STORE = "live", "store"
STORE_LABELS = {LIVE: "Live candles", STORE: "Candle store"}

_SUMMARY_CACHE_LIMIT = 4096
_TIMEFRAME = re.compile(r"(\d{1,4})([mhd])")
_DAY_FILE = re.compile(r"(\d{4})-(\d{2})-(\d{2})\.npy")
_YEAR = re.compile(r"\d{4}")
_MONTH_FILE = re.compile(r"(0[1-9]|1[0-2])(\.valid)?\.npy")


class CacheDetailUnavailable(ValueError):
    """Explain why a stored cache cannot provide the requested detail."""


@dataclass(frozen=True)
class CacheAdapter:
    """Locations and accepted formats of one Passivbot generation."""

    view: str
    label: str
    root: Callable[[], Path | None]
    live_dir: str = "ohlcv"
    store_dir: str = "ohlcvs"
    store_schemas: frozenset[int] = frozenset({1})

    def caches(self) -> Path | None:
        """Return the configured checkout's cache directory, if it exists."""
        root = self.root()
        path = root / "caches" if root is not None else None
        return path if path is not None and path.is_dir() else None


# The root lookups stay late-bound so configuration changes apply immediately.
ADAPTERS: dict[str, CacheAdapter] = {
    "pb8_cache": CacheAdapter("pb8_cache", "PB8", lambda: _get_pb8_root_dir()),
    "pb9_cache": CacheAdapter("pb9_cache", "PB9", lambda: _get_pb9_root_dir()),
}


@dataclass(frozen=True)
class CacheRef:
    """One validated cache location addressed by the browser."""

    adapter: CacheAdapter
    store: str
    value: str  # stored candle timeframe
    exchange: str
    coin: str


@dataclass
class _Coverage:
    """Evidence about stored candles; ``incomplete`` is None when days are unknown."""

    step_ms: int = 0
    incomplete: list[str] | None = None
    first_ts: int | None = None
    last_ts: int | None = None
    candles: int | None = 0
    problems: list[str] = field(default_factory=list)
    status: str = ""


# ---------------------------------------------------------------- identifiers

def is_cache_dataset(dataset: str) -> bool:
    """Return whether a dataset key belongs to the PB8 or PB9 cache view."""
    return str(dataset or "").split(":", 1)[0].lower() in ADAPTERS


def _safe_name(value: str) -> bool:
    return bool(value) and not value.startswith(".") and len(value) <= 255 and not any(
        char in "/\\" or ord(char) < 32 or ord(char) == 127 for char in value)


def timeframe_ms(timeframe: str) -> int:
    """Return a candle interval in milliseconds, or 0 for an unknown name."""
    match = _TIMEFRAME.fullmatch(str(timeframe or "").strip().lower())
    if not match:
        return 0
    step = int(match[1]) * {"m": 60_000, "h": 3_600_000, "d": DAY_MS}[match[2]]
    return step if step and DAY_MS % step == 0 else 0


def parse_ref(exchange: str, dataset: str, coin: str) -> CacheRef:
    """Validate a browser-supplied cache address without touching any file."""
    parts = str(dataset or "").split(":")
    adapter = ADAPTERS.get(parts[0].lower())
    store, value = (LIVE, parts[1]) if len(parts) == 2 else (parts[1], parts[2]) if len(parts) == 3 else ("", "")
    exchange, coin = str(exchange or "").strip().lower(), str(coin or "").strip()
    if (adapter is None or store not in STORE_LABELS or (len(parts) == 3 and store == LIVE)
            or not all(_safe_name(name) for name in (value, exchange, coin))
            or not timeframe_ms(value)):
        raise CacheDetailUnavailable("Invalid cache selection.")
    return CacheRef(adapter, store, value, exchange, coin)


def _canonical_exchange(name: str) -> str:
    """Map a Passivbot cache exchange to the exchange key used by Market Data."""
    value = str(name or "").strip().lower()
    return "binance" if value in {"binanceusdm", "binance-usdm"} else value


def _store_directory_name(symbol: str) -> str:
    return symbol.replace("/", "_").replace(":", "_").replace("\\", "_")


def _coin_name(symbol: str) -> str:
    """Return the symbol form shared by all Market Data cache rows."""
    return str(symbol).replace("/", "_")


def _directories(path: Path) -> list[Path]:
    """List visible real subdirectories; links are not followed."""
    try:
        with os.scandir(path) as entries:
            return sorted(Path(entry.path) for entry in entries
                          if not entry.name.startswith(".") and entry.is_dir(follow_symlinks=False))
    except OSError:
        return []


def _files(path: Path) -> dict[str, os.stat_result]:
    """Return stat results of visible regular files, without following links."""
    found: dict[str, os.stat_result] = {}
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                try:
                    if not entry.name.startswith(".") and entry.is_file(follow_symlinks=False):
                        found[entry.name] = entry.stat(follow_symlinks=False)
                except OSError:
                    continue  # removed while listing
    except OSError:
        return {}
    return found


def _day(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000, timezone.utc).strftime("%Y%m%d")


def _day_ms(day: str) -> int:
    return int(datetime.strptime(day, "%Y%m%d").replace(tzinfo=timezone.utc).timestamp() * 1000)


def _minute_label(ts_ms: int | None) -> str:
    return "" if ts_ms is None else datetime.fromtimestamp(ts_ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M")


def _count(number: int, noun: str) -> str:
    return f"{number} {noun}" + ("" if number == 1 else "s")


# -------------------------------------------------------------- summary cache

_summaries: OrderedDict[tuple[str, ...], tuple[str, Any]] = OrderedDict()
_summaries_lock = threading.Lock()


def _fingerprint(files: dict[str, os.stat_result], *extra: Any) -> str:
    """Identify file contents by name, size and modification time."""
    state = [(name, info.st_size, info.st_mtime_ns) for name, info in sorted(files.items())]
    return hashlib.sha256(repr((state, extra)).encode()).hexdigest()[:20]


def _cached(key: tuple[str, ...], fingerprint: str, compute: Callable[[], Any]) -> Any:
    """Reuse one summary while its files are unchanged (bounded, process-local)."""
    with _summaries_lock:
        known = _summaries.get(key)
        if known and known[0] == fingerprint:
            _summaries.move_to_end(key)
            return known[1]
    value = compute()
    with _summaries_lock:
        _summaries[key] = (fingerprint, value)
        _summaries.move_to_end(key)
        while len(_summaries) > _SUMMARY_CACHE_LIMIT:
            _summaries.popitem(last=False)
    return value


def _incomplete_days(days: dict[str, int], first: int | None, last: int | None, step: int) -> list[str]:
    """Return days between the first and last candle that miss at least one candle."""
    if first is None or last is None:
        return []
    found = []
    day = first - first % DAY_MS
    while day <= last:
        wanted = (min(last, day + DAY_MS - step) - max(first, day)) // step + 1
        if days.get(_day(day), 0) < wanted:
            found.append(_day(day))
        day += DAY_MS
    return found


# ----------------------------------------------------------------- live store

def _live_shards(path: Path) -> dict[str, tuple[str, os.stat_result]]:
    """Return ``{YYYYMMDD: (file name, stat)}`` for valid daily shard names."""
    shards = {}
    for name, info in _files(path).items():
        match = _DAY_FILE.fullmatch(name)
        if match:
            try:
                datetime(*map(int, match.groups()))
            except ValueError:
                continue
            shards["".join(match.groups())] = (name, info)
    return shards


def _live_array(path: Path) -> np.ndarray:
    """Map one shard and accept only the formats the candle manager reads."""
    array = np.load(path, mmap_mode="r", allow_pickle=False)
    names = array.dtype.names or ()
    if not ({"ts", "o", "h", "l", "c"} <= set(names) and array.ndim == 1
            or not names and array.ndim == 2 and array.shape[1] >= 6):
        raise ValueError("unsupported shard format")
    return array


def _live_ts(array: np.ndarray) -> np.ndarray:
    return np.asarray(array["ts"] if array.dtype.names else array[:, 0], dtype=np.int64)


def _live_candles(path: Path, day: str, step: int) -> tuple[np.ndarray, np.ndarray, int, int]:
    """Return one shard's rows and slots of distinct valid candles, plus duplicate and invalid counts.

    Table, heatmap and chart all use this result. A valid candle lies on the
    timeframe grid of its day and has finite prices; the last duplicate wins.
    """
    array = np.asarray(_live_array(path))
    columns = [array[key] for key in "ohlc"] if array.dtype.names else [array[:, index] for index in range(1, 5)]
    with np.errstate(invalid="ignore"):
        offsets = _live_ts(array) - _day_ms(day)
    usable = (offsets >= 0) & (offsets < DAY_MS) & (offsets % step == 0)
    for column in columns:
        usable &= np.isfinite(column)
    rows = np.flatnonzero(usable)
    slots, last = np.unique(offsets[rows][::-1] // step, return_index=True)
    return array[rows[::-1][last]], slots, len(rows) - len(slots), len(array) - len(rows)


def _live_summary(path: Path, shards: dict[str, tuple[str, os.stat_result]], step: int) -> _Coverage:
    """Count distinct valid candles; rows of a file alone prove nothing."""
    result = _Coverage(step_ms=step)
    days: dict[str, int] = {}
    damaged = duplicates = invalid = 0
    for day, (name, _) in sorted(shards.items()):
        try:
            _, slots, repeated, rejected = _live_candles(path / name, day, step)
        except (OSError, ValueError, EOFError):
            damaged += 1
            continue
        duplicates += repeated
        invalid += rejected
        if not len(slots):
            continue
        first, last = (_day_ms(day) + int(slot) * step for slot in slots[[0, -1]])
        days[day] = len(slots)
        result.candles += len(slots)
        result.first_ts = first if result.first_ts is None else min(first, result.first_ts)
        result.last_ts = last if result.last_ts is None else max(last, result.last_ts)
    if damaged:
        result.problems.append(_count(damaged, "unreadable file"))
    if duplicates:
        result.problems.append(_count(duplicates, "duplicate timestamp") + " ignored")
    if invalid:
        result.problems.append(_count(invalid, "invalid candle") + " ignored")
    result.incomplete = _incomplete_days(days, result.first_ts, result.last_ts, step)
    return result


def _live_rows(adapter: CacheAdapter, caches: Path, exchange: str) -> Iterator[dict[str, Any]]:
    for exchange_dir in _directories(caches / adapter.live_dir):
        if _canonical_exchange(exchange_dir.name) != exchange:
            continue
        for timeframe_dir in _directories(exchange_dir):
            step = timeframe_ms(timeframe_dir.name)
            if not step:
                files = _files(timeframe_dir)
                yield _row(adapter, LIVE, timeframe_dir.name, exchange_dir.name, timeframe_dir.name, "",
                           len(files), sum(info.st_size for info in files.values()),
                           _Coverage(candles=None, status="unsupported",
                                     problems=["Unknown folder layout, contents not read"]),
                           _fingerprint(files))
                continue
            for coin_dir in _directories(timeframe_dir):
                shards = _live_shards(coin_dir)
                fingerprint = _fingerprint(dict(shards.values()))
                coverage = _cached((adapter.view, str(coin_dir)), fingerprint,
                                   lambda: _live_summary(coin_dir, shards, step))
                yield _row(adapter, LIVE, timeframe_dir.name, exchange_dir.name, coin_dir.name, timeframe_dir.name,
                           len(shards), sum(info.st_size for _, info in shards.values()), coverage, fingerprint)


# --------------------------------------------------------- catalogued candles

def _read_catalog(path: Path) -> tuple[dict[tuple, dict[str, Any]], str]:
    """Read registered chunks without creating SQLite side files.

    An idle WAL catalog opens as immutable. While a writer is active, only its
    already existing WAL and shared-memory files are used.
    """
    wal, shm = (path.with_name(path.name + suffix) for suffix in ("-wal", "-shm"))
    try:
        if not path.is_file():
            return {}, "Catalog missing"
        active = wal.exists() and wal.stat().st_size > 0
        if active and not shm.exists():
            return {}, "Catalog needs recovery by Passivbot"
        uri = path.resolve().as_uri() + ("?mode=ro" if active else "?mode=ro&immutable=1")
        with closing(sqlite3.connect(uri, uri=True, timeout=2)) as connection:
            connection.row_factory = sqlite3.Row
            rows = connection.execute(
                "SELECT exchange, timeframe, symbol, year, month, rows, schema_version, checksum FROM chunks")
            return {(row["exchange"], row["timeframe"], _store_directory_name(row["symbol"]),
                     int(row["year"]), int(row["month"])): dict(row) for row in rows}, ""
    except (OSError, sqlite3.Error, TypeError, ValueError):
        return {}, "Catalog unreadable"


def _catalog(adapter: CacheAdapter, caches: Path) -> tuple[dict[tuple, dict[str, Any]], str, str]:
    """Return registered chunks, a problem text and the catalog state."""
    path = caches / adapter.store_dir / "catalog.sqlite"
    state = []
    for name in (path, path.with_name(path.name + "-wal")):
        try:
            info = name.stat()
            state.append((info.st_size, info.st_mtime_ns))
        except OSError:
            state.append(None)
    fingerprint = repr(state)
    chunks, problem = _cached((adapter.view, str(path)), fingerprint, lambda: _read_catalog(path))
    return chunks, problem, fingerprint


def _month_bounds(year: int, month: int, step: int) -> tuple[int, int]:
    """Return the first timestamp and the candle count of one UTC month."""
    start = datetime(year, month, 1, tzinfo=timezone.utc)
    end = datetime(year + month // 12, month % 12 + 1, 1, tzinfo=timezone.utc)
    return int(start.timestamp() * 1000), int((end - start).total_seconds() * 1000) // step


def _store_months(path: Path) -> dict[tuple[int, int], dict[str, tuple[Path, os.stat_result]]]:
    """Return body and validity files grouped by month."""
    months: dict[tuple[int, int], dict[str, tuple[Path, os.stat_result]]] = {}
    for year_dir in _directories(path):
        if not _YEAR.fullmatch(year_dir.name) or not int(year_dir.name):
            continue
        for name, info in _files(year_dir).items():
            match = _MONTH_FILE.fullmatch(name)
            if match:
                months.setdefault((int(year_dir.name), int(match[1])), {})[
                    "valid" if match[2] else "body"] = (year_dir / name, info)
    return months


def _store_chunk(files: dict[str, tuple[Path, os.stat_result]], rows: int) -> tuple[np.ndarray, np.ndarray]:
    """Map one month body and load its validity mask after strict shape checks."""
    if set(files) != {"body", "valid"}:
        raise ValueError("incomplete month")
    body = np.load(files["body"][0], mmap_mode="r", allow_pickle=False)
    valid = np.load(files["valid"][0], allow_pickle=False)
    if body.shape != (rows, 4) or valid.shape != (rows,) or body.dtype != np.float32 or valid.dtype != np.bool_:
        raise ValueError("unexpected month format")
    return body, valid


def _priced(body: np.ndarray, valid: np.ndarray) -> np.ndarray:
    """Return the candles marked valid whose prices can really be used."""
    rows = np.flatnonzero(valid)
    priced = valid.copy()
    priced[rows[~np.isfinite(body[rows, :3]).all(axis=1)]] = False
    return priced


def _chunk_checksum(body: np.ndarray, valid: np.ndarray) -> str:
    """Reproduce the checksum Passivbot stores in its catalog."""
    digest = hashlib.sha256()
    for array in (body, valid):
        contiguous = np.ascontiguousarray(array)
        digest.update(str(contiguous.dtype).encode())
        digest.update(str(contiguous.shape).encode())
        digest.update(contiguous.data)
    return digest.hexdigest()


def _store_summary(adapter: CacheAdapter, months: dict, registered: dict[tuple[int, int], dict[str, Any]],
                   catalog_problem: str, step: int) -> _Coverage:
    """Count candles from validity masks; pre-allocated rows alone prove nothing."""
    result = _Coverage(step_ms=step)
    days: dict[str, int] = {}
    damaged = unregistered = unsupported = invalid = 0
    for (year, month), files in sorted(months.items()):
        start, rows = _month_bounds(year, month, step)
        record = registered.get((year, month))
        if record is None and not catalog_problem:
            unregistered += 1
        if record is not None and int(record["schema_version"]) not in adapter.store_schemas:
            unsupported += 1
            continue
        try:
            body, marked = _store_chunk(files, rows)
        except (OSError, ValueError, EOFError):
            damaged += 1
            continue
        valid = _priced(body, marked)
        invalid += int(marked.sum() - valid.sum())
        present = np.flatnonzero(valid)
        if not len(present):
            continue
        per_day = DAY_MS // step
        counts = valid.reshape(-1, per_day).sum(axis=1)
        for offset in np.flatnonzero(counts):
            days[_day(start + int(offset) * DAY_MS)] = int(counts[offset])
        result.candles += len(present)
        first, last = start + int(present[0]) * step, start + int(present[-1]) * step
        result.first_ts = first if result.first_ts is None else min(first, result.first_ts)
        result.last_ts = last if result.last_ts is None else max(last, result.last_ts)
    missing = len(set(registered) - set(months))
    result.problems += [text for text in (
        _count(damaged, "unreadable month") if damaged else "",
        _count(invalid, "invalid candle") + " ignored" if invalid else "",
        f"{_count(unsupported, 'month')} in an unsupported format" if unsupported else "",
        f"{_count(missing, 'registered month')} without files" if missing else "",
        f"{_count(unregistered, 'month')} not registered in the catalog" if unregistered else "",
        catalog_problem) if text]
    result.incomplete = _incomplete_days(days, result.first_ts, result.last_ts, step)
    return result


def _store_rows(adapter: CacheAdapter, caches: Path, exchange: str) -> Iterator[dict[str, Any]]:
    chunks, problem, state = _catalog(adapter, caches)
    registered: dict[tuple[str, str, str], dict[tuple[int, int], dict[str, Any]]] = {}
    for (venue, timeframe, name, year, month), record in chunks.items():
        registered.setdefault((venue, timeframe, name), {})[(year, month)] = record
    base = caches / adapter.store_dir / "data"
    found = {(venue.name, timeframe.name, coin.name)
             for venue in _directories(base) if _canonical_exchange(venue.name) == exchange
             for timeframe in _directories(venue) for coin in _directories(timeframe)}
    # Registered candles whose files were removed stay visible as such.
    found |= {key for key in registered if _canonical_exchange(key[0]) == exchange and all(map(_safe_name, key))}
    for venue, timeframe, name in sorted(found):
        step = timeframe_ms(timeframe)
        months = _store_months(base / venue / timeframe / name)
        records = registered.get((venue, timeframe, name), {})
        files = {f"{year}-{month}-{kind}": entry[1] for (year, month), group in months.items()
                 for kind, entry in group.items()}
        fingerprint = _fingerprint(files, state)
        coverage = (_cached((adapter.view, str(base / venue / timeframe / name)), fingerprint,
                            lambda: _store_summary(adapter, months, records, problem, step))
                    if step else _Coverage(candles=None, status="unsupported",
                                           problems=["Unknown timeframe, contents not read"]))
        symbol = _coin_name(next(iter(records.values()))["symbol"]) if records else name
        yield _row(adapter, STORE, timeframe, venue, symbol, timeframe if step else "", len(files),
                   sum(info.st_size for info in files.values()), coverage, fingerprint)


# ------------------------------------------------------------------ inventory

def _row(adapter: CacheAdapter, store: str, value: str, exchange: str, coin: str, timeframe: str,
         n_files: int, total_bytes: int, coverage: _Coverage, fingerprint: str) -> dict[str, Any]:
    """Build one table row; unknown facts stay None."""
    dataset = f"{adapter.view}:{value}" if store == LIVE else f"{adapter.view}:{store}:{value}"
    first, last, step = coverage.first_ts, coverage.last_ts, coverage.step_ms
    expected = (last - first) // step + 1 if first is not None and last is not None and step else None
    percent = None
    if expected and coverage.candles is not None:
        percent = math.floor(coverage.candles / expected * 10_000) / 100
    incomplete = coverage.incomplete if expected else None
    status = coverage.status or ("damaged" if any("unreadable" in text for text in coverage.problems)
                                 else "partial" if coverage.problems
                                 else "gaps" if coverage.candles and incomplete
                                 else "ok" if coverage.candles else "empty")
    title = f"{adapter.label} cache · {STORE_LABELS[store]} · " + (exchange + " " + value)
    return {
        "row_id": f"{dataset}|{exchange}|{coin}",
        "dataset": dataset,
        "store": store,
        "store_label": STORE_LABELS[store],
        "title": title,
        "exchange": exchange,
        "coin": coin,
        "timeframe": timeframe,
        "n_files": n_files,
        "total_bytes": total_bytes,
        "oldest_day": _day(first) if first is not None else "",
        "newest_day": _day(last) if last is not None else "",
        "first_candle": _minute_label(first),
        "last_candle": _minute_label(last),
        "n_days": (_day_ms(_day(last)) - _day_ms(_day(first))) // DAY_MS + 1 if expected else 0,
        "candles": coverage.candles,
        "expected_candles": expected,
        "coverage_pct": percent,
        "missing_days_count": None if incomplete is None else len(incomplete),
        "missing_days_sample": ",".join((incomplete or [])[:10]) + (",..." if len(incomplete or []) > 10 else ""),
        "status": status,
        "status_detail": "; ".join(coverage.problems) or ("No candles stored" if status == "empty" else ""),
        "has_detail": bool(exchange and coin and timeframe and coverage.candles),
        "revision": fingerprint,
    }


def runtime_available(view: str) -> bool:
    """Return whether the configured checkout has a cache directory."""
    return ADAPTERS[view].caches() is not None


def list_rows(view: str, exchange: str) -> list[dict[str, Any]]:
    """Return source candles only; prepared backtest arrays are never scanned."""
    adapter = ADAPTERS[view]
    caches = adapter.caches()
    if caches is None:
        return []
    exchange = _canonical_exchange(exchange)
    return [row for reader in (_live_rows, _store_rows) for row in reader(adapter, caches, exchange)]


# -------------------------------------------------------------------- details

def _location(ref: CacheRef) -> Path:
    """Resolve a validated reference to an existing directory below its store."""
    caches = ref.adapter.caches()
    if caches is None:
        raise CacheDetailUnavailable(f"{ref.adapter.label} cache directory is not available.")
    if ref.store == LIVE:
        parts = (ref.adapter.live_dir, ref.exchange, ref.value, ref.coin)
    else:
        parts = (ref.adapter.store_dir, "data", ref.exchange, ref.value, _store_directory_name(ref.coin))
    path = caches / parts[0]
    for part in parts[1:]:
        path = path / part
        if path.is_symlink():
            raise CacheDetailUnavailable("Linked cache directories are not read.")
    if not path.is_dir():
        raise CacheDetailUnavailable("This cache entry no longer exists.")
    return path


def _selected(day: str, start_day: str, end_day: str) -> bool:
    return (not start_day or day >= start_day) and (not end_day or day <= end_day)


def revision(ref: CacheRef) -> float:
    """Return the newest modification time of the referenced files."""
    path = _location(ref)
    folders = [path, *_directories(path)] if ref.store == STORE else [path]
    return max((info.st_mtime for folder in folders for name, info in _files(folder).items()
                if not name.endswith(".lock")), default=0.0)


def load_presence(ref: CacheRef, start_day: str = "", end_day: str = "") -> dict[str, Any]:
    """Return stored candles per UTC day as boolean arrays, plus read problems."""
    path = _location(ref)
    days: dict[str, np.ndarray] = {}
    problems: list[str] = []
    if ref.store == LIVE:
        step = timeframe_ms(ref.value)
        for day, (name, _) in sorted(_live_shards(path).items()):
            if not _selected(day, start_day, end_day):
                continue
            try:
                _, slots, duplicates, invalid = _live_candles(path / name, day, step)
            except (OSError, ValueError, EOFError):
                problems.append(f"{name} is unreadable")
                continue
            if duplicates:
                problems.append(f"{name}: {_count(duplicates, 'duplicate timestamp')} ignored")
            if invalid:
                problems.append(f"{name}: {_count(invalid, 'invalid candle')} ignored")
            if len(slots):
                days[day] = np.zeros(DAY_MS // step, dtype=bool)
                days[day][slots] = True
    else:
        step = timeframe_ms(ref.value)
        per_day = DAY_MS // step
        for start, _, valid in _store_chunks(ref, path, step, start_day, end_day, problems):
            for offset in np.flatnonzero(valid.reshape(-1, per_day).any(axis=1)):
                day = _day(start + int(offset) * DAY_MS)
                if _selected(day, start_day, end_day):
                    days[day] = np.array(valid[offset * per_day:(offset + 1) * per_day])
    return {"step_ms": step, "days": days, "problems": problems}


def _store_chunks(ref: CacheRef, path: Path, step: int, start_day: str, end_day: str,
                  problems: list[str]) -> Iterator[tuple[int, np.ndarray, np.ndarray]]:
    """Yield readable months and report those contradicting the catalog."""
    chunks, problem, _ = _catalog(ref.adapter, ref.adapter.caches())
    if problem:
        problems.append(problem)
    for (year, month), files in sorted(_store_months(path).items()):
        label = f"{year:04d}-{month:02d}"
        start, rows = _month_bounds(year, month, step)
        if (end_day and _day(start) > end_day) or (start_day and _day(start + (rows - 1) * step) < start_day):
            continue
        record = chunks.get((ref.exchange, ref.value, path.name, year, month))
        if record is not None and int(record["schema_version"]) not in ref.adapter.store_schemas:
            problems.append(f"{label} uses an unsupported format")
            continue
        try:
            body, valid = _store_chunk(files, rows)
        except (OSError, ValueError, EOFError):
            problems.append(f"{label} is unreadable")
            continue
        if record is not None and record["checksum"] and _chunk_checksum(body, valid) != record["checksum"]:
            problems.append(f"{label} does not match its catalog checksum")
        priced = _priced(body, valid)
        if priced.sum() != valid.sum():
            problems.append(f"{label}: {_count(int(valid.sum() - priced.sum()), 'invalid candle')} ignored")
        yield start, body, priced


def has_open_prices(ref: CacheRef) -> bool:
    """Only live shards store an open price; the other stores keep HLCV."""
    return ref.store == LIVE


def chart_timeframe(ref: CacheRef) -> str:
    """Return the stored candle interval of one cache reference."""
    return ref.value.lower()


def load_candles(ref: CacheRef, start_day: str = "", end_day: str = ""):
    """Return stored candles as ``ts,o,h,l,c,v``; missing opens repeat the close."""
    import pandas as pd

    path = _location(ref)
    columns = ["ts", "o", "h", "l", "c", "v"]
    frames = []
    if ref.store == LIVE:
        step = timeframe_ms(ref.value)
        for day, (name, _) in sorted(_live_shards(path).items()):
            if not _selected(day, start_day, end_day):
                continue
            try:
                array, slots, _, _ = _live_candles(path / name, day, step)
            except (OSError, ValueError, EOFError):
                continue
            names = array.dtype.names
            volume = next((key for key in ("bv", "v") if names and key in names), None)
            values = ([array[key] for key in columns[1:5]] + [array[volume] if volume else np.zeros(len(array))]
                      if names else [array[:, index] for index in range(1, 6)])
            frames.append((_day_ms(day) + slots.astype(np.int64) * step, values))
    elif ref.store == STORE:
        step = timeframe_ms(ref.value)
        for start, body, valid in _store_chunks(ref, path, step, start_day, end_day, []):
            present = np.flatnonzero(valid)
            high, low, close, volume = np.asarray(body[present]).T
            frames.append((start + present.astype(np.int64) * step, [close, high, low, close, volume]))
    if not frames:
        return pd.DataFrame(columns=columns)
    table = pd.concat([pd.DataFrame({"ts": ts, **{key: np.asarray(value, dtype=np.float64)
                                                  for key, value in zip(columns[1:], values)}})
                       for ts, values in frames], ignore_index=True)
    return (table.replace([np.inf, -np.inf], np.nan).dropna(subset=columns[:5]).sort_values("ts")
            .drop_duplicates(subset=["ts"], keep="last").reset_index(drop=True))


def months_between(days: dict[str, Any]) -> list[str]:
    """Return every YYYY-MM from the first to the last stored day."""
    if not days:
        return []
    current = datetime.strptime(min(days)[:6], "%Y%m")
    last = datetime.strptime(max(days)[:6], "%Y%m")
    months = []
    while current <= last:
        months.append(current.strftime("%Y-%m"))
        current = (current + timedelta(days=32)).replace(day=1)
    return months
