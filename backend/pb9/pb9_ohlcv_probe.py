"""Adapt native PB9 universe policy to the shared read-only OHLCV planner."""
from __future__ import annotations

import asyncio
import copy
import importlib.util
import os
import sys
from contextlib import nullcontext
from datetime import date
from pathlib import Path

SERVICE = "BacktestV9"
PROBE_ERROR_MESSAGES = {
    "ohlcv_metadata_missing": "PB9 cached market/listing metadata is incomplete. Prepare the native PB9 cache online before using offline mode.",
    "ohlcv_coins_required": "Select explicit approved coins on an enabled side with positive exposure and positions before using 1st/All.",
    "ohlcv_pair_limit": "Reduce the selection to at most 200 exchange/coin pairs for 1st/All.",
    "ohlcv_dataset_override": "1st/All is unavailable with hlcvs_data_dir. Use the prepared dataset's dates.",
}


class ProbeError(ValueError):
    """Expose only a fixed public diagnostic, never native exception contents."""

    def __init__(self, code):
        """Keep user-visible diagnostics independent of native source messages."""
        self.error_code = code
        super().__init__(PROBE_ERROR_MESSAGES[code])


def _plan_catalog_range(planner, *, legacy_root, **request):
    """Adapt the shared PB8 call to PB9's catalog-only planner contract.

    PB9 no longer accepts legacy_root here. Explicit source folders and absent
    catalogs are handled separately by the shared reader, before this call.
    Keep the selected read-only catalog and all range/gap checks unchanged.
    """
    return planner(**request)


async def check_source_window(manager, coin, start_ts, end_ts, *, offline_error,
                              repo=None, offline_policy=None):
    """Ask the native loader to admit the first source day, without copying/importing it."""
    previous = (manager.start_ts, manager.end_ts)
    previous_cwd = Path.cwd()
    first_day_end = min(end_ts, (start_ts // 86_400_000 + 1) * 86_400_000 - 60_000)
    try:
        # Native date-based setters truncate the end to midnight. Preserve the
        # exact acquisition window and consult the actual execution catalog.
        if repo is not None:
            os.chdir(repo)
        manager.update_timestamp_range(start_ts, first_day_end)
        with offline_policy({'backtest': {'offline': True}}) if offline_policy else nullcontext():
            frame = await manager.get_ohlcvs(coin, source_dir_only=True)
        if not frame.empty:
            return {}
    except offline_error:
        pass
    finally:
        try:
            manager.update_timestamp_range(*previous)
        finally:
            os.chdir(previous_cwd)
    return {'status':'missing_local', 'status_label':'Native source rejected',
            'note':'PB9 rejects the beginning of this source range. File presence alone does not establish native source eligibility; see the PB9 Guide.'}


def _source_coin_bounds(root, exchange, coin, symbol, modules):
    """Read two boundary days using native alias/format precedence, never full history."""
    root = Path(root).resolve()
    exchange_root = root / modules['to_standard_exchange_name'](exchange) / '1m'
    files = {}
    for name in modules['source_directory_candidates'](coin, symbol):
        directory = (exchange_root / name).resolve()
        if not directory.is_relative_to(root) or not directory.is_dir():
            continue
        alias_files = {}
        for path in directory.iterdir():
            if path.suffix not in {'.npz', '.npy'}:
                continue
            try:
                day = date.fromisoformat(path.stem).isoformat()
            except ValueError:
                continue
            if day != path.stem:
                continue
            # Match native precedence when both formats exist on one day.
            if day not in alias_files or path.suffix == '.npz':
                alias_files[day] = path
        for day, path in alias_files.items():
            files.setdefault(day, path)
    if not files:
        return None
    edges = []
    for day in dict.fromkeys((min(files), max(files))):
        path = files[day].resolve()
        if not path.is_relative_to(root):
            return None
        frame = modules['load_ohlcv_data'](str(path), repair_duplicates_on_disk=False)
        if frame.empty:
            return None
        stamps = frame['timestamp']
        edges.append((int(stamps.min()), int(stamps.max())))
    return edges[0][0], edges[-1][1]


def _source_btc_bounds(root, exchange, symbol, modules):
    """Retain the native BTC reference boundary contract."""
    return _source_coin_bounds(root, exchange, 'BTC', symbol, modules)


def _btc_reference_datasets(config, exchanges, modules):
    """Use native collateral and Suite policy to select reference-required datasets."""
    backtest = config.get('backtest', {})
    canonical = modules['to_ccxt_exchange_id']
    selected = list(dict.fromkeys(canonical(ex) for ex in backtest.get('exchanges', exchanges)))
    required = modules.get('requires_btc_collateral')
    # Older native runtimes without an explicit optional-reference policy retain
    # the conservative existing guard, rather than guessing from draft fields.
    datasets = [selected] if not callable(required) or required(config) else []
    if backtest.get('suite_enabled'):
        if callable(required):
            scenarios, _ = modules['build_scenarios'](backtest, base_exchanges=backtest.get('exchanges', exchanges))
            for scenario in scenarios:
                candidate = copy.deepcopy(config)
                modules['apply_scenario_overrides'](candidate, scenario.overrides or {})
                if not required(candidate):
                    continue
                venues = list(dict.fromkeys(canonical(ex) for ex in
                    (scenario.exchanges or candidate.get('backtest', {}).get('exchanges', selected))))
                # Retain native Suite's individual non-base datasets.
                if set(venues) != set(selected):
                    datasets.extend([venue] for venue in venues)
                else:
                    datasets.append(selected)
        else:
            for scenario in backtest.get('scenarios') or []:
                if isinstance(scenario, dict) and scenario.get('exchanges'):
                    venues = list(dict.fromkeys(canonical(ex) for ex in scenario['exchanges']))
                    if set(venues) != set(selected):
                        datasets.extend([venue] for venue in venues)
    return [list(dataset) for dataset in dict.fromkeys(tuple(dataset) for dataset in datasets)]


async def constrain_btc_start_dates(options, *, config, exchanges, warmup_minutes,
                                    end_ts, modules, repo):
    """Constrain 1st/All only where native policy requires local BTC references."""
    datasets = _btc_reference_datasets(config, exchanges, modules)
    if not datasets:
        result = copy.deepcopy(options)
        result['btc_reference'] = {'required': False, 'available': None, 'coin': 'BTC',
            'sources': [], 'unavailable_sources': [],
            'detail': 'BTC reference is optional for these USD-only datasets. Trading-coin date checks are unchanged.'}
        return result
    backtest = config.get('backtest', {})
    source = str(backtest.get('ohlcv_source_dir') or '').strip()
    catalog_path = repo / 'caches' / 'ohlcvs' / 'catalog.sqlite'
    catalog = modules['OhlcvCatalog'](catalog_path) if catalog_path.exists() else None
    requests = []
    for dataset in datasets:
        candidates = [(ex, bool(source)) for ex in dataset]
        # Direct online single-venue preparation does not give its Binance
        # fallback an external folder; combined/offline preparation does.
        candidates.append(('binanceusdm', bool(source) and
                           (len(dataset) > 1 or backtest.get('offline') is True or 'binanceusdm' in dataset)))
        requests.append(list(dict.fromkeys(candidates)))
    bounds = {}
    issues = []
    for exchange, use_source in dict.fromkeys(pair for candidates in requests for pair in candidates):
        manager = modules['HLCVManager'](
            exchange, modules['ts_to_date'](0), modules['ts_to_date'](end_ts),
            gap_tolerance_ohlcvs_minutes=backtest.get('gap_tolerance_ohlcvs_minutes', 0),
            ohlcv_source_dir=source if use_source else None)
        try:
            # A date suggestion must never acquire extra BTC data/metadata.
            with modules['simulation_data_policy']({'backtest': {'offline': True}}):
                await manager.load_markets()
                if not manager.has_coin('BTC'):
                    continue
                symbol = manager.get_symbol('BTC')
                pair = (_source_btc_bounds(source, exchange, symbol, modules) if use_source else
                        catalog.get_symbol_bounds(modules['to_standard_exchange_name'](exchange), '1m', symbol)
                        if catalog is not None else None)
                if pair and pair[0] is not None and pair[1] is not None:
                    first, last = int(pair[0]), int(pair[1])
                    if 0 < first <= last and last >= end_ts - 60_000:
                        bounds[exchange, use_source] = first
        except (modules['OfflineDataError'], OSError, ValueError, KeyError, OverflowError):
            # A missing/corrupt local reference cannot justify a safe date.
            issues.append(exchange)
        finally:
            try:
                await manager.aclose()
            finally:
                if manager.cc:
                    await manager.cc.close()
    starts = []
    for dataset in requests:
        candidates = [bounds[pair] for pair in dataset if pair in bounds]
        if not candidates:
            starts = []
            break
        starts.append(min(candidates))
    reference = {'required': True, 'available': bool(starts), 'coin': 'BTC',
                 'sources': [{'exchange': ex, 'source': 'source_dir' if external else 'catalog',
                              'data_date': modules['ts_to_date'](ts)} for (ex, external), ts in bounds.items()],
                 'unavailable_sources': issues,
                 'detail': 'Local BTC reference bounds only; OHLCV Readiness still checks internal gaps.'}
    result = copy.deepcopy(options)
    result['btc_reference'] = reference
    for key in ('earliest', 'all_markets'):
        option = result[key]
        if not starts:
            option.update(available=False, start_date=None,
                          detail='No local BTC reference covers the configured end date. Download BTC history in Market Data, then retry 1st/All.')
        elif option.get('available') and option.get('start_date'):
            first = max(starts)
            required = first + max(0, int(warmup_minutes)) * 60_000
            start = ((required + 86_399_999) // 86_400_000) * 86_400_000
            start = max(start, int(modules['date_to_ts'](option['start_date'])))
            if start > end_ts:
                option.update(available=False, start_date=None,
                              detail='The first usable BTC reference date including warmup is after the configured end date.')
            else:
                option['start_date'] = modules['ts_to_date'](start)[:10]
                option['detail'] += ' Includes the local BTC reference plus warmup; internal gaps require OHLCV Readiness.'
    return result


def _native_modules(repo: Path) -> dict:
    """Load the v9 API, whose date helpers differ from the legacy adapter."""
    sys.path.insert(0, str(repo / "src"))
    from config.access import require_config_value, require_live_value
    from config.age_policy import minimum_coin_age_days
    from config.universe import get_side_universe_sources
    from backtest_universe import backtest_side_enabled
    from config.load import prepare_config
    from hlcv_preparation import HLCVManager
    import hlcv_preparation
    from suite_runner import build_scenarios, apply_scenario_overrides
    requires_btc_collateral = getattr(hlcv_preparation, '_requires_btc_collateral', None)
    from ohlcv_catalog import OhlcvCatalog as NativeOhlcvCatalog
    from ohlcv_legacy_import import inspect_legacy_range
    from ohlcv_planner import plan_local_symbol_range as native_plan_local_symbol_range
    from utils import (date_to_ts, ts_to_date, format_approved_ignored_coins,
                       format_end_date, to_ccxt_exchange_id, to_standard_exchange_name)
    from warmup_utils import compute_backtest_warmup_minutes
    from simulation_data import OfflineDataError, simulation_data_policy
    from external_ohlcv_source import source_directory_candidates
    from ohlcv_utils import load_ohlcv_data
    from functools import partial
    plan_local_symbol_range = partial(_plan_catalog_range, native_plan_local_symbol_range)
    source_window_check = partial(check_source_window, offline_error=OfflineDataError,
                                  repo=repo, offline_policy=simulation_data_policy)
    age_gate_limits_acquisition = False
    validate_inception_warmup = True
    def OhlcvCatalog(path):
        """Inspect the actual execution catalog without creating or updating it."""
        return NativeOhlcvCatalog(path, read_only=True)
    modules = locals()
    modules['source_window_check'] = source_window_check
    modules['source_coverage_bounds'] = partial(_source_coin_bounds, modules=modules)
    modules['start_date_reference_check'] = partial(constrain_btc_start_dates, modules=modules, repo=repo)
    return modules


def _shared_planner():
    """Load only PBGui's standard-library planner/report shell by its exact file."""
    path = Path(__file__).resolve().parents[2] / "api" / "pb8_ohlcv_runtime_helper.py"
    spec = importlib.util.spec_from_file_location("_pbgui_shared_ohlcv_probe", path)
    shared = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(shared)
    return shared


def build(config: dict, repo: Path, *, work: Path, metadata_roots=(), start_dates=False) -> dict:
    """Use only this PB9 checkout's planner, universe, warmup and data policy."""
    if type(config.get("backtest", {}).get("offline", False)) is not bool:
        raise ValueError("backtest.offline must be a boolean")
    if config.get("backtest", {}).get("hlcvs_data_dir"):
        if start_dates:
            raise ProbeError("ohlcv_dataset_override")
        return {"runtime":"pb9", "summary":{"overall_status":"unknown", "headline":"Prepared dataset selected",
                "detail":"Raw OHLCV readiness does not apply. Native PB9 validates the selected dataset at backtest start.",
                "counts":{}, "preload_supported":False, "preload_label":"Prepared dataset"},
                "request":{"source_dir":config['backtest']['hlcvs_data_dir']}, "universe":{}, "notes":[], "exchanges":[]}
    shared = _shared_planner()
    modules = _native_modules(repo)
    # The source path remains first; only trusted PBGui metadata helpers follow it.
    original_path = list(sys.path)
    try:
        sys.path.insert(1, str(Path(__file__).resolve().parents[2]))
        from backend.pb9.pb9_backtest_runtime import prepare_market_metadata, require_cached_market_metadata
        from backend.core import secure_files  # preload its private-directory helper for the call below
    finally:
        sys.path[:] = original_path
    get_side_universe_sources = modules["get_side_universe_sources"]

    age_days = modules["minimum_coin_age_days"]
    def enabled_sides(prepared):
        """Use native activation, exposure and position-count policy."""
        return [side for side in ("long", "short") if modules["backtest_side_enabled"](prepared, side)]

    def approved_sources(prepared):
        """Retain exact identifiers and the native null/inherited side semantics."""
        values = get_side_universe_sources(prepared, "approved_coins", {})
        return {side: values.get(side, []) for side in enabled_sides(prepared)}

    modules["approved_sources"] = approved_sources
    if not start_dates:
        modules["reference_coins"] = ["BTC"]
    modules["minimum_coin_age_days"] = lambda cfg: max((age_days(cfg, side) for side in enabled_sides(cfg)), default=0)
    modules["coin_minimum_age_ms"] = lambda cfg, sides: int(min((age_days(cfg, side) for side in sides), default=0) * 86_400_000)
    # Metadata lookup owns a disposable working directory. Candle coverage
    # comes from the same persistent native cache used by Backtest and Optimize.
    payload = {"pb8_dir": str(work), "config": config, "include_start_date_options": bool(start_dates)}
    policy = modules.get("simulation_data_policy")
    if config.get("backtest", {}).get("offline") and policy is None:
        raise ValueError("PB9 offline policy is unavailable")
    metadata_config = copy.deepcopy(config)
    metadata_config.setdefault("backtest", {})["offline"] = True
    if config.get('backtest', {}).get('offline') is True:
        try:
            require_cached_market_metadata(repo, config)
        except ValueError:
            raise ProbeError('ohlcv_metadata_missing') from None
    cached_metadata = True
    try:
        prepare_market_metadata(work, metadata_config, Path(__file__).resolve().parents[2] / "data" / "coindata", repo, metadata_roots)
    except ValueError:
        cached_metadata = False
        if config.get("backtest", {}).get("offline") is True:
            raise ProbeError("ohlcv_metadata_missing") from None
    if start_dates and modules.get('start_date_reference_check'):
        # Expose optional existing fallback metadata to the private reader too.
        # Missing fallback metadata must not prevent using a selected venue.
        fallback_config = copy.deepcopy(metadata_config)
        fallback_config['backtest']['exchanges'] = ['binanceusdm']
        try:
            prepare_market_metadata(work, fallback_config, Path(__file__).resolve().parents[2] / 'data' / 'coindata', repo, metadata_roots)
        except ValueError:
            pass  # Optional local metadata is absent; never fetch it here.
    previous = Path.cwd()
    def run(policy_config):
        """Preserve native failures internally; expose only known selection errors."""
        try:
            with policy(policy_config) if policy else nullcontext():
                return asyncio.run(shared._build(payload, modules=modules, cache_root=repo / 'caches'))
        except ValueError as exc:
            message = str(exc)
            if message in {"OHLCV start-date lookup requires explicitly selected approved coins",
                           "Select at least one approved coin before looking up an OHLCV start date"}:
                raise ProbeError("ohlcv_coins_required") from None
            if message.startswith("OHLCV start-date lookup expands to "):
                raise ProbeError("ohlcv_pair_limit") from None
            raise
    try:
        os.chdir(work)
        result = None
        # Published metadata links are read-only even when the user's backtest
        # permits acquisition. An online fallback first removes those links so
        # native cache writes can only affect the private temporary workspace.
        if cached_metadata:
            try:
                result = run(metadata_config)
            except modules["OfflineDataError"]:
                if config.get("backtest", {}).get("offline") is True:
                    raise ProbeError("ohlcv_metadata_missing") from None
        if result is None:
            for path in work.rglob('*'):
                if path.is_symlink():
                    path.unlink()
            result = run(config)
    finally:
        os.chdir(previous)
    # Shared reporting labels refer to the selected runtime, not a PB8 execution.
    def labels(value, key=""):
        """Translate only report prose, never a source path or market identifier."""
        if isinstance(value, dict):
            return {name: labels(item, name) for name, item in value.items()}
        if isinstance(value, list):
            return [labels(item, key) for item in value]
        if key == 'status_label' and value == 'Local source import':
            return 'Configured source available'
        prose = {"note", "notes", "detail", "headline", "status_label", "preload_detail", "preload_label"}
        return value.replace("PB8", "PB9") if isinstance(value, str) and key in prose else value
    result = labels(result)
    result["runtime"] = "pb9"
    result["summary"].update(preload_supported=False, preload_label="Use Market Data",
                              preload_detail="Use PBGui Market Data to acquire missing candles for the selected source.")
    result.setdefault("notes", []).append("Readiness does not copy or import candles. Side-specific minimum ages use the first eligible enabled side per coin.")
    return result
