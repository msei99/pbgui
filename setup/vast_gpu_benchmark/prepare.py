"""Export a private, isolated PB8 optimizer benchmark bundle from PBGui."""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
from pathlib import Path
import re
import shutil
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory, secure_private_file
from backend.vast.vast_exchanges import CCXT_EXCHANGES, SUPPORTED_EXCHANGES, quote_currency
SERVICE = "VastGpuBenchmark"
PB8_REVISION = "ee2b7d49fd53ef790a66a28e2c85f2a6c8faebe8"


def safe_component(value: str) -> str:
    """Reject traversal and control characters in exported identifiers."""
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_:.+-]+", value) or value in (".", ".."):
        raise ValueError("Invalid path component")
    return value


def contained_file(root: Path, candidate: Path) -> Path:
    """Resolve a source file without permitting symlink escapes."""
    resolved = candidate.resolve(strict=True)
    resolved.relative_to(root.resolve(strict=True))
    if not resolved.is_file():
        raise ValueError("Expected a regular source file")
    return resolved


def benchmark_configs(source: dict, iterations: int, seed: int, *, gpu_adg_objective: bool = False) -> dict:
    """Build comparable workload copies without changing the source config."""
    if not 256 <= iterations <= 10000:
        raise ValueError("Iterations must be between 256 and 10000")
    base = copy.deepcopy(source)
    if gpu_adg_objective:
        for objective in base["optimize"]["scoring"]:
            if objective["metric"] == "gain_strategy_eq":
                objective["metric"] = "adg_strategy_eq"
    base.pop("pbgui", None)
    base["live"]["user"] = "benchmark"
    base["backtest"]["ohlcv_source_dir"] = "/work/input/ohlcv"
    base["backtest"]["hlcvs_data_dir"] = None
    base["backtest"]["base_dir"] = "backtests"
    base["optimize"].update(iters=iterations, seed=seed)
    cases = {}
    for name, backend, workers in (("cpu4", "pymoo", 4), ("gpu1", "gpu", 1), ("gpu2", "gpu", 2), ("gpu4", "gpu", 4)):
        config = copy.deepcopy(base)
        config["optimize"].update(backend=backend, n_cpus=workers)
        if backend == "gpu":
            config["optimize"]["gpu"].update(exact_workers=workers, auto_lean_parallelism=False)
        cases[name] = config
    return cases


def _hip3_row_aliases(row: dict) -> set[str]:
    """Read only explicit qualified identities; never strip a DEX to its ticker."""
    from PBCoinData import _normalize_hyperliquid_hip3_alias
    return {alias for key in ('coin', 'base', 'symbol', 'ccxt_symbol')
            if (alias := (_normalize_hyperliquid_hip3_alias(row.get(key))
                          or _normalize_hyperliquid_hip3_alias(row.get(key), row)))}


def _market_candidates(exchange: str, coin: str, rows: list) -> tuple[str, list]:
    """Resolve native HIP-3 aliases through the same mapping as Market Data."""
    alias = ''
    if exchange == 'hyperliquid':
        from PBCoinData import get_hyperliquid_hip3_alias, _normalize_hyperliquid_hip3_alias
        alias = _normalize_hyperliquid_hip3_alias(coin) or get_hyperliquid_hip3_alias(coin, rows)
    if alias:
        return alias, [row for row in rows if isinstance(row, dict) and alias in _hip3_row_aliases(row)]
    return coin, [row for row in rows if isinstance(row, dict) and row.get('coin') == coin]


def _market_diagnostic(exchange: str, coin: str, normalized: str, candidates: list) -> dict:
    """Retain bounded public market identities, excluding unrelated mapping contents."""
    def label(value):
        """Do not leak arbitrary mapping fields or control characters into diagnostics."""
        return value if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_:.+()/-]{1,160}', value) else '<invalid>'
    return {'exchange': exchange, 'requested': label(coin), 'normalized': label(normalized),
            'candidate_count': len(candidates),
            'candidates': [{'coin': label(row.get('coin')), 'symbol': label(row.get('ccxt_symbol')),
                            'quote': label(row.get('quote')), 'swap': row.get('swap') is True,
                            'linear': row.get('linear') is True} for row in candidates[:8]]}


class MarketResolutionError(ValueError):
    """Expose only bounded, non-secret market evidence to the Loop admission guard."""

    def __init__(self, message: str, markets: list[dict]):
        """Preserve the existing error category plus actionable requested/candidate IDs."""
        self.markets = markets[:16]
        details = []
        for item in self.markets:
            candidates = ', '.join(row['symbol'] for row in item['candidates']) or 'none'
            details.append(f"{item['exchange']}/{item['requested']} (normalized={item['normalized']}; "
                           f"candidates={candidates}; count={item['candidate_count']})")
        self.summary = '; '.join(details)[:3000]
        super().__init__(message + ' ' + self.summary)


def select_shards(config: dict, market_root: Path, mapping_root: Path, *, warmup_minutes=None,
                  require_btc_reference=True) -> list[tuple[Path, Path]]:
    """Export the suite's complete mapped market pool, including BTC and warmup.

    PB8 preloads shared datasets before applying scenario selections. Include all
    mapped candidate venues in that pool so its best-per-coin choice cannot use
    an accidentally incomplete export. A coin need not be listed on every venue.
    """
    from backend.vast.vast_scenarios import scenario_plan

    if type(require_btc_reference) is not bool:
        raise ValueError("BTC reference policy must be explicit")
    bt = config["backtest"]
    if config.get("coin_overrides") or bt.get("market_settings_sources"):
        raise ValueError("Cloud export does not package per-coin or market-settings overrides")
    contexts, sources, errors = scenario_plan(config)
    if errors:
        raise ValueError('; '.join(item['path'] + ': ' + item['message'] for item in errors))
    from backend.vast.vast_history import history_window
    first_day, last_day = history_window(config, contexts, **({"warmup_minutes":warmup_minutes} if warmup_minutes is not None else {}))
    approved = config["live"]["approved_coins"]
    if not isinstance(approved, dict) or any(not isinstance(approved.get(side), list) for side in ("long", "short")):
        raise ValueError("Explicit approved coin lists are required")
    coins = {"BTC"}
    traded_coins = set()
    exchanges = set(bt["exchanges"])
    for context in contexts:
        coins.update(context['coins'])
        traded_coins.update(context['coins'])
        exchanges.update(context['exchanges'])
    exchanges.update(sources.values())
    selected, available, diagnostics = {}, {}, {}
    for coin in coins:
        safe_component(coin)
    for exchange in sorted(exchanges):
        if exchange not in SUPPORTED_EXCHANGES:
            raise ValueError(f"Unsupported cloud exchange {exchange!r}; supported: " + ", ".join(SUPPORTED_EXCHANGES))
        try:
            mapping = contained_file(mapping_root, mapping_root / exchange / "mapping.json")
            rows = json.loads(mapping.read_text())
        except FileNotFoundError as exc:
            raise ValueError(f"Missing Market Data mapping for {exchange}; refresh its mappings before queueing") from exc
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid mapping for {exchange}") from exc
        if not isinstance(rows, list):
            raise ValueError(f"Expected a market mapping list for {exchange}")
        for coin in sorted(coins):
            if coin != 'BTC' and sources.get(coin, exchange) != exchange:
                continue
            quote = quote_currency(exchange)
            normalized, candidates = _market_candidates(exchange, coin, rows)
            detail = _market_diagnostic(exchange, coin, normalized, candidates)
            diagnostics[exchange, coin] = detail
            matches = [row for row in candidates if row.get("quote") == quote
                       and row.get("swap") is True and row.get("linear") is True]
            if len(matches) > 1:
                raise MarketResolutionError(f"Missing or ambiguous {quote} linear perpetual mapping: {exchange}/{coin}; refresh Market Data mappings", [detail])
            if not matches:
                continue  # Another candidate venue may supply this coin.
            symbol_value = matches[0].get('ccxt_symbol')
            if not isinstance(symbol_value, str):
                raise MarketResolutionError(f"Invalid market symbol mapping: {exchange}/{coin}", [detail])
            if exchange == 'hyperliquid':
                from PBCoinData import get_hyperliquid_hip3_alias
                alias = get_hyperliquid_hip3_alias(coin, rows)
                row = matches[0]
                if alias and (get_hyperliquid_hip3_alias(symbol_value, [row]) != alias
                              or _hip3_row_aliases(row) != {alias}
                              or (row.get('dex') is not None
                                  and str(row['dex']).lower() != alias.split('-', 1)[0].lower())):
                    raise MarketResolutionError(f"Invalid market symbol mapping: {exchange}/{coin}", [detail])
            symbol = safe_component(symbol_value.replace("/", "_"))
            folder = market_root / CCXT_EXCHANGES[exchange] / "1m" / symbol
            shards = sorted(path for path in folder.glob("*")
                            if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.(npz|npy)", path.name)
                            and first_day <= path.stem <= last_day)
            consumers = [context['label'] for context in contexts if coin in context['coins'] and exchange in context['exchanges']]
            label = ', '.join(consumers) or ('BTC reference' if coin == 'BTC' else 'Shared suite dataset')
            if not shards:
                if coin == 'BTC' and not require_btc_reference and coin not in traded_coins:
                    continue
                raise ValueError(f"{label}: no local OHLCV files for {exchange}/{coin} ({symbol_value}) in {first_day} through {last_day}, including warmup. Download 1m history in Market Data before queueing.")
            available.setdefault(coin, set()).add(exchange)
            for shard in shards:
                destination = Path(exchange) / "1m" / symbol / shard.name
                selected[destination] = contained_file(market_root, shard)
    for exchange in exchanges if require_btc_reference else ():
        if exchange not in available.get('BTC', set()):
            raise ValueError(f"BTC reference: Missing or ambiguous {quote_currency(exchange)} perpetual mapping for {exchange}/BTC")
    for context in contexts:
        for coin in context['coins']:
            candidates = set(context['exchanges'])
            if coin in sources:
                candidates &= {sources[coin]}
            if not candidates & available.get(coin, set()):
                venues = ', '.join(sorted(candidates)) or ', '.join(context['exchanges'])
                forced = f"; coin_sources requires {sources[coin]}" if coin in sources else ''
                details = [diagnostics[exchange, coin] for exchange in sorted(candidates)
                           if (exchange, coin) in diagnostics]
                raise MarketResolutionError(f"{context['label']}: Missing or ambiguous mapped perpetual data for {coin} on {venues}{forced}. Check scenario exchanges, coin_sources and Market Data mappings.", details)
    return [(source, relative) for relative, source in sorted(selected.items())]


def vast_benchmark_main() -> None:
    """Prepare a new bundle locally; never connect to Vast or start an optimizer."""
    from backend.pb8.pb8_config import load_pb8_config, save_pb8_config, shutdown_pb8_migration_helper

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="gpu_test")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--iterations", type=int, default=512)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--gpu-adg-objective", action="store_true", help="Explicitly replace gain_strategy_eq scoring with adg_strategy_eq in every benchmark copy; changes the optimization objective")
    args = parser.parse_args()
    name = safe_component(args.config)
    source = contained_file(ROOT / "data/opt_v8", ROOT / "data/opt_v8" / name / "optimize.json")
    output = args.output.resolve()
    if output.exists():
        raise FileExistsError("Choose a new output directory; existing bundles are never overwritten")
    try:
        config = load_pb8_config(source)
        cases = benchmark_configs(config, args.iterations, args.seed, gpu_adg_objective=args.gpu_adg_objective)
        shards = select_shards(config, ROOT / "data/ohlcv", ROOT / "data/coindata")
        output.mkdir(mode=0o700, parents=True, exist_ok=False)
        ensure_private_directory(output)
        ensure_private_directory(output / "configs")
        config_hashes = {}
        for case, value in cases.items():
            destination = output / "configs" / f"{case}.json"
            save_pb8_config(value, destination)
            secure_private_file(destination)
            config_hashes[case] = hashlib.sha256(destination.read_bytes()).hexdigest()
        entries = []
        for origin, relative in shards:
            target = output / "ohlcv" / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(origin, target)
            entries.append({"path": str(relative), "bytes": target.stat().st_size, "sha256": hashlib.sha256(target.read_bytes()).hexdigest()})
        manifest = {"schema_version": 1, "pb8_revision": PB8_REVISION, "source_config_sha256": hashlib.sha256(source.read_bytes()).hexdigest(), "iterations": args.iterations, "seed": args.seed, "cases": list(cases), "config_sha256": config_hashes, "files": entries, "data_bytes": sum(entry["bytes"] for entry in entries), "coverage_validated": False}
        if args.gpu_adg_objective and any(item["metric"] == "gain_strategy_eq" for item in config["optimize"]["scoring"]):
            manifest["benchmark_adjustments"] = [{"surface": "optimize.scoring.metric", "from": "gain_strategy_eq", "to": "adg_strategy_eq", "explicit_cli_option": "--gpu-adg-objective"}]
        atomic_write_private_text(output / "manifest.json", json.dumps(manifest, indent=4) + "\n")
        print(f"Prepared {len(cases)} cases and {len(entries)} shards ({manifest['data_bytes']} bytes) in {output}")
    finally:
        shutdown_pb8_migration_helper()


if __name__ == "__main__":
    vast_benchmark_main()
