"""Generation-neutral market metadata helpers for config editors."""

from __future__ import annotations

from typing import Any

from backend.core.logging_helpers import human_log as _log


SERVICE = "EditorMarketData"


def normalize_exchanges(values: Any) -> list[str]:
    """Normalize an exchange string or list without accepting combined aliases."""
    items = values.split(",") if isinstance(values, str) else values if isinstance(values, list) else []
    result: list[str] = []
    for item in items:
        exchange = str(item or "").strip().lower()
        if exchange and exchange != "combined" and exchange not in result:
            result.append(exchange)
    return result


def symbols(exchange: str) -> list[str]:
    """Return active normalized perp symbols for one exchange."""
    from backend.services.PBCoinData import CoinData

    approved, ignored = CoinData().filter_mapping(
        exchange=exchange,
        market_cap_min_m=0,
        vol_mcap_max=float("inf"),
        only_cpt=False,
        notices_ignore=False,
        tags=[],
        quote_filter=None,
        active_only=True,
        use_cache=True,
    )
    return sorted(set(approved) | set(ignored))


def tags(exchange: str) -> list[str]:
    """Return current CoinData tags for one exchange."""
    from backend.services.PBCoinData import CoinData

    return CoinData().get_mapping_tags(exchange=exchange, use_cache=True)


def filter_symbols(
    exchange: str,
    market_cap: int,
    vol_mcap: float,
    only_cpt: bool,
    notices_ignore: bool,
    selected_tags: str,
) -> tuple[list[str], list[str]]:
    """Apply the common PBGui coin filters for an editor preview."""
    import re
    from fastapi import HTTPException
    from backend.services.PBCoinData import CoinData

    if not re.fullmatch(r"[a-z0-9_-]{1,64}", exchange):
        raise HTTPException(422, "Invalid exchange")
    tag_list = [item.strip() for item in selected_tags.split(",") if item.strip()]
    return CoinData().filter_mapping(
        exchange=exchange,
        market_cap_min_m=market_cap,
        vol_mcap_max=vol_mcap,
        only_cpt=only_cpt,
        notices_ignore=notices_ignore,
        tags=tag_list,
        quote_filter=None,
        use_cache=True,
    )


def classify_coins(exchanges: list[str], coins: list[str]) -> dict[str, dict]:
    """Resolve selected coin names against current exchange mappings."""
    from backend.services.PBCoinData import (
        CoinData, build_symbol_mappings, normalize_symbol,
        _hip3_qualified_base, _normalize_hyperliquid_hip3_alias,
    )

    if not exchanges or not coins:
        return {}
    coin_data = CoinData()
    active_coins: set[str] = set()
    symbol_mappings: dict[str, str] = {}
    hip3_records: list[dict] = []
    for exchange in exchanges:
        try:
            approved, ignored = coin_data.filter_mapping(
                exchange=exchange,
                market_cap_min_m=0,
                vol_mcap_max=float("inf"),
                only_cpt=False,
                notices_ignore=False,
                tags=[],
                quote_filter=None,
                active_only=True,
                use_cache=True,
            )
            active_coins.update(approved)
            active_coins.update(ignored)
            mapping = coin_data.load_mapping(exchange=exchange, use_cache=True)
            raw_symbols = [
                str(record.get("symbol") or "").strip().upper()
                for record in mapping
                if str(record.get("symbol") or "").strip()
            ]
            symbol_mappings.update(build_symbol_mappings(raw_symbols))
            if exchange == "hyperliquid":
                hip3_records.extend(record for record in mapping if record.get("is_hip3"))
        except Exception as exc:
            _log(SERVICE, f"Failed to classify coins for exchange {exchange}: {exc}", level="WARNING")

    statuses: dict[str, dict] = {}
    for raw_coin in coins:
        value = str(raw_coin or "").strip()
        if not value:
            continue
        if value.lower() == "all":
            statuses[value] = {"input": value, "normalized": "all", "status": "valid"}
            continue
        upper = value.upper()
        if upper in active_coins:
            # A canonical mapping name must never lose a quote-like ticker ending.
            normalized = upper
        elif "hyperliquid" in exchanges and _hip3_qualified_base(value) is not None:
            candidates = {_normalize_hyperliquid_hip3_alias(value)}
            candidates.update(_normalize_hyperliquid_hip3_alias(value, record) for record in hip3_records)
            candidates.discard("")
            # Never guess a different ticker by stripping an unconfirmed HIP-3 alias.
            normalized = next(iter(candidates)) if len(candidates) == 1 else upper
        else:
            normalized = str(normalize_symbol(upper, symbol_mappings) or value).upper()
        statuses[value] = {
            "input": value,
            "normalized": normalized,
            "status": "valid" if normalized in active_coins else "invalid",
        }
    return statuses


def project_filtered_catalog(resolved, approved, ignored) -> dict:
    """Project shared Coin Data filters onto an unchanged native resolver catalog."""
    approved_coins = {str(item).upper() for item in approved}
    ignored_coins = {str(item).upper() for item in ignored}
    projected_approved, projected_ignored, matched = [], [], set()
    for entry in resolved['catalog']:
        if not isinstance(entry.get('resolutions'), list) or not entry['resolutions']:
            continue
        coin = str(entry.get('coin') or '').upper()
        coin_aliases = {coin}
        if ':' in coin:
            namespace, market_name = coin.split(':', 1)
            if namespace and market_name:
                coin_aliases.add(f'{namespace.upper()}-{market_name.upper()}')
        config_id = str(entry.get('config_id') or '')
        if not config_id:
            continue
        approved_match = coin_aliases & approved_coins
        ignored_match = coin_aliases & ignored_coins
        if approved_match:
            projected_approved.append(config_id)
            matched.update(approved_match)
        elif ignored_match:
            projected_ignored.append(config_id)
            matched.update(ignored_match)
    return {'approved':projected_approved, 'ignored':projected_ignored,
            'unresolved':sorted((approved_coins | ignored_coins) - matched)}


def exact_market_catalog(root, exchanges, identifiers=None) -> dict:
    """Resolve exact native IDs using published local mappings, without network IO.

    Always qualify catalog IDs by venue. Coin aliases resolve only when there
    is exactly one eligible mapping per venue; collisions never choose a row.
    """
    import json
    import re
    from pathlib import Path
    from fastapi import HTTPException
    from backend.core.secure_files import read_regular_file_nofollow

    if (not isinstance(exchanges, list) or not 1 <= len(exchanges) <= 16
            or any(not isinstance(x, str) or not re.fullmatch(r"[a-z0-9_-]+", x) for x in exchanges)):
        raise HTTPException(422, "Invalid exchange selection")
    identifiers = [] if identifiers is None else identifiers
    if (not isinstance(identifiers, list) or len(identifiers) > 1000
            or any(not isinstance(x, str) or not x or x != x.strip() or len(x) > 256
                   or any(ord(c) < 32 or ord(c) == 127 for c in x) for x in identifiers)):
        raise HTTPException(422, "Invalid market identifiers")
    base = Path(root) / "data" / "coindata"
    catalog, aliases = [], {}
    for exchange in dict.fromkeys(exchanges):
        # Match the native resolver's default settlement quote; all market
        # identities still come exclusively from the published mapping rows.
        quote = "USDC" if exchange in {"hyperliquid", "lighter"} else "USDT"
        path = base / exchange / "mapping.json"
        if not path.exists():
            raise HTTPException(503, "Market mapping is not available; check Coin Data")
        try:
            if path.stat().st_size > 32 * 1024 * 1024:
                raise ValueError("Oversize mapping")
            rows = json.loads(read_regular_file_nofollow(path, base))
            if not isinstance(rows, list):
                raise ValueError("Invalid mapping")
        except (OSError, ValueError) as exc:
            _log(SERVICE, "Market mapping could not be read", level="WARNING")
            raise HTTPException(503, "Market mapping is unavailable") from exc
        seen = set()
        for row in rows:
            if (not isinstance(row, dict) or row.get("quote") != quote
                    or row.get("swap") is not True or row.get("active") is False
                    or row.get("linear") is False):
                continue
            native = row.get("symbol")
            symbol = row.get("ccxt_symbol") or native
            coin = row.get("coin")
            if not all(isinstance(x, str) and x and not any(ord(c) < 32 for c in x)
                       for x in (native, symbol, coin)):
                continue
            if native in seen:
                continue
            seen.add(native)
            config_id = exchange + "::" + native
            record = {"config_id": config_id, "coin": coin, "display": coin,
                      "resolutions": [{"exchange": exchange, "symbol": symbol}]}
            catalog.append(record)
            for alias in {config_id, native, symbol, coin}:
                aliases.setdefault(alias, []).append(record)
    catalog.sort(key=lambda item: item["config_id"])
    statuses = {}
    for value in identifiers:
        candidates = aliases.get(value, [])
        venues = [x["resolutions"][0]["exchange"] for x in candidates]
        ambiguous = len(venues) != len(set(venues))
        valid = bool(candidates) and not ambiguous
        if value.lower() == "all":
            valid, candidates = True, []
        statuses[value] = {"input": value, "normalized": value, "status": "valid" if valid else "invalid",
                           "reason": "resolved" if valid else "ambiguous" if ambiguous else "unknown",
                           "detail": "" if valid else "Select an exact market from the catalog",
                           "resolutions": [r for c in candidates for r in c["resolutions"]] if valid else [],
                           "display": candidates[0]["display"] if valid and candidates else value}
    counts = {}
    for record in catalog:
        counts[record["display"]] = counts.get(record["display"], 0) + 1
    for record in catalog:
        if counts[record["display"]] > 1:
            record["display"] += " (" + record["config_id"] + ")"
    return {"symbols": [r["config_id"] for r in catalog], "catalog": catalog,
            "statuses": statuses, "exchanges": list(dict.fromkeys(exchanges))}


def _first_candles(runtime, exchange):
    """Read only venue-specific first candles, with exact symbol binding for PB8/9."""
    import json
    from pathlib import Path
    from backend.core.pbgui_purefunc import load_ini
    from backend.core.secure_files import read_regular_file_nofollow

    configured = load_ini("main", runtime + "dir")
    if not configured or not Path(configured).is_absolute():
        return {}
    root = Path(configured) / "caches"
    stem = "first_ohlcv_timestamps_unified_exchange_specific"

    def read(suffix):
        """Read an existing local cache without invoking the runtime or downloading data."""
        path = root / (stem + suffix + ".json")
        if not path.is_file():
            return {}
        value = json.loads(read_regular_file_nofollow(path, root, max_bytes=16 * 1024**2))
        return value if isinstance(value, dict) else {}

    try:
        times = read("")
        symbols = read("_symbols") if runtime != "pb7" else {}
    except (OSError, ValueError, RuntimeError) as exc:
        _log(SERVICE, f"Cannot read {runtime} first candles: {type(exc).__name__}", level="WARNING")
        return {}
    result = {}
    for coin, venues in times.items():
        if not isinstance(venues, dict):
            continue
        names = symbols.get(coin)
        key = coin.upper() if runtime == "pb7" else names.get(exchange) if isinstance(names, dict) else None
        if isinstance(key, str):
            result[key] = venues.get(exchange)
    return result


def _listing_dates(runtime, exchange, identities):
    """Resolve exchange listings, then use validated local candles as age evidence."""
    from contextlib import closing
    import sqlite3
    import time
    from backend.services.PBCoinData import CoinData
    from backend.core.pbgui_purefunc import PBGDIR

    venue = "binanceusdm" if exchange == "binance" else exchange
    candles = _first_candles(runtime, venue)
    data = CoinData()
    markets = data.load_ccxt_markets(exchange)
    now = time.time() * 1000
    dates, missing = {}, {}
    if identities is None:
        identities = {row["coin"].upper(): row["ccxt_symbol"] for row in data.load_mapping(exchange)
                      if row.get("swap") and row.get("linear") is not False and row.get("coin")
                      and row.get("ccxt_symbol") and row.get("quote") == (
                          "USDC" if exchange in ("hyperliquid", "lighter") else "USDT")}
    for key, symbol in identities.items():
        market = markets.get(symbol) or {}
        info = market.get("info") or {}
        for value in (candles.get(key if runtime == "pb7" else symbol), market.get("created"),
                      info.get("launchTime"), info.get("onboardDate"), info.get("openTime")):
            if isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 13:
                value = int(value)
            if type(value) in (float, int) and 1262304000000 < value <= now:
                dates[key] = value
                break
        else:
            missing[key] = symbol.replace("/", "_")
    path = PBGDIR / "data" / "ohlcv" / "checksums.sqlite"
    if missing and path.is_file():
        try:
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
                for key, coin in missing.items():
                    row = db.execute(
                        "SELECT first_ts FROM daily_checksums WHERE exchange=? AND timeframe='1m' "
                        "AND coin=? AND status IN ('valid','inception_partial','terminal_partial','current') "
                        "AND first_ts > 1262304000000 AND first_ts <= ? ORDER BY day LIMIT 1",
                        (venue, coin, now)).fetchone()
                    if row:
                        dates[key] = row[0]
        except sqlite3.Error as exc:
            _log(SERVICE, f"Cannot read local candle dates: {type(exc).__name__}", level="WARNING")
    return dates


def filter_age(result, exchange, runtime, minimum_coin_age_days=0, short_age_days=None, end_date=None, catalog=None):
    """Restrict already approved markets separately for each side at the UTC cutoff."""
    from datetime import date, datetime, timezone
    import math
    import re
    from fastapi import HTTPException

    long = minimum_coin_age_days
    short = long if short_age_days is None else short_age_days
    if any(type(days) not in (int, float) or not math.isfinite(days) or days < 0 for days in (long, short)):
        raise HTTPException(422, "Minimum coin age must be a finite non-negative number")
    if not (long or short):
        return result
    now = datetime.now(timezone.utc)
    cutoff = now.timestamp() * 1000
    if end_date and end_date != "now":
        try:
            end = date.fromisoformat(end_date)
        except ValueError:
            raise HTTPException(422, "Invalid filter end date") from None
        cutoff = min(cutoff, datetime(end.year, end.month, end.day, tzinfo=timezone.utc).timestamp() * 1000)
    identities = None
    if catalog is not None:
        identities = {item["config_id"]: res["symbol"] for item in catalog["catalog"]
                      for res in item.get("resolutions", []) if res.get("exchange") == exchange
                      and isinstance(res.get("symbol"), str)}
    approved = result["approved"]
    if identities is not None:
        identities = {key: identities[key] for key in approved if key in identities}
    dates = _listing_dates(runtime, exchange, identities) if approved else {}
    unknown = [key for key in approved if key not in dates]
    output = {**result, "age_unknown": unknown}
    for suffix, days in (("", long), ("_short", short)):
        if suffix and short == long:
            break
        rejected = {key for key in approved if days and (
            key not in dates or cutoff - dates[key] < days * 86400000)}
        output["approved" + suffix] = [key for key in approved if key not in rejected]
        output["ignored" + suffix] = sorted(set(result["ignored"]) | rejected)
    return output
