"""
ParetoDataLoader - Loads and analyzes all_results.bin from Passivbot optimization runs
Provides comprehensive metrics, robustness scores, and parameter analysis
"""

import os
import math
import copy
import heapq
import msgpack
import numpy as np
from typing import Dict, List, Tuple, Optional, Any, Iterator
from dataclasses import dataclass
import json
import glob
from pathlib import Path, PurePath
import re
import time
import hashlib
import traceback
from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log
from backend.pb9.pb9_result_records import InvalidPB9ResultRecord, result_config_view
from backend.core.secure_files import atomic_write_private_bytes

SERVICE = "ParetoDataLoader"

try:
    import msgspec  # type: ignore
except Exception:
    msgspec = None

_HAS_MSGSPEC = (msgspec is not None) and (os.environ.get("PBG_DISABLE_MSGSPEC") != "1")
_MSGSPEC_MSGPACK_DECODER = msgspec.msgpack.Decoder() if _HAS_MSGSPEC else None

_DISABLE_SCAN_CACHE = os.environ.get("PBG_DISABLE_SCAN_CACHE") == "1"
_FULL_SCAN_CACHE = os.environ.get("PBG_FULL_SCAN_CACHE") == "1"
_SCAN_CACHE_VERSION = 11
_SELECTION_CACHE_VERSION = 3
_DIFF_SNAPSHOT_INTERVAL = 100


@dataclass
class ConfigMetrics:
    """Holds all metrics and analysis for a single config"""
    config_index: int
    config_hash: str
    
    # Objectives
    objectives: Dict[str, float]
    constraint_violation: float
    
    # Suite metrics (aggregated)
    suite_metrics: Dict[str, float]
    
    # Scenario-specific metrics
    scenario_metrics: Dict[str, Dict[str, float]]  # scenario -> metric -> value
    
    # Robustness scores
    robustness_scores: Dict[str, float]  # metric -> robustness score (1/CV)
    
    # Bot parameters
    bot_params: Dict[str, Any]
    
    # Optimize bounds (parameter search space)
    bounds: Dict[str, Tuple[float, float]] = None
    
    # Optimize settings (scoring, limits, etc)
    optimize_settings: Dict[str, Any] = None
    
    # Backtest scenarios details
    scenario_details: List[Dict[str, Any]] = None
    
    # Stats for each metric (mean, min, max, std across scenarios)
    metric_stats: Dict[str, Dict[str, float]] = None
    
    # Is this config on the Pareto front?
    is_pareto: bool = False

    # Cached overall robustness score [0, 1] used when `robustness_scores` isn't loaded.
    overall_robustness: float = 0.0

    # Lazy-loading flags (all_results.bin mode)
    details_loaded: bool = True
    bot_params_loaded: bool = True


def _native_metric_value(metric_data: Any) -> Optional[float]:
    """Read PB9 aggregates or saved reductions without fabricating missing values.

    An explicit aggregate (including null) takes precedence. Non-suite PB9
    records often save only the requested reduction, e.g. ``{"max": value}``.
    A mean is the conventional display statistic; without one a sole reduction
    is unambiguous. Dispersion statistics alone are not a metric value.
    Both decoded JSON and raw msgpack dictionaries are supported.
    """
    if isinstance(metric_data, dict):
        data = {
            key.decode("utf-8") if isinstance(key, bytes) else key: value
            for key, value in metric_data.items()
        }
        if "aggregated" in data:
            return _native_metric_value(data["aggregated"])
        if "stats" in data:
            return _native_metric_value(data["stats"])
        if "mean" in data:
            return _native_metric_value(data["mean"])
        reductions = [value for key, value in data.items()
                      if key in {"min", "max", "median", "p10", "p25", "p50", "p75", "p90"}]
        return _native_metric_value(reductions[0]) if len(reductions) == 1 else None
    if isinstance(metric_data, (int, float)) and not isinstance(metric_data, bool):
        value = float(metric_data)
        return value if math.isfinite(value) else None
    return None


def _native_scenario_stats(row: Dict) -> Tuple[Dict, Optional[float]]:
    """Derive population spread from PB9 scenarios, independent of the saved reducer."""
    scenarios = row.get('scenarios', row.get(b'scenarios')) or {}
    values = [value for label, value in scenarios.items()
              if label not in ('metric_status', b'metric_status')
              and isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)]
    if len(values) >= 2:
        mean = math.fsum(values) / len(values)
        std = math.sqrt(math.fsum((value - mean) ** 2 for value in values) / len(values))
        stats = {'mean': mean, 'std': std, 'min': min(values), 'max': max(values)}
    else:
        saved = row.get('stats', row.get(b'stats', row)) or {}
        stats = {key: saved.get(key, saved.get(key.encode())) for key in ('mean', 'std', 'min', 'max')}
        mean, std = _native_metric_value(stats['mean']), _native_metric_value(stats['std'])
        if mean is None or std is None or std < 0:
            return stats, None
    # 1/(1+CV), including zero-mean series with nonzero dispersion.
    return stats, abs(mean) / (abs(mean) + std) if std else 1.0


def _native_overall_robustness(metrics: Dict) -> float:
    """Use the same available scenario comparisons in raw scans and selected rows."""
    scores = []
    for row in metrics.values():
        if isinstance(row, dict) and _native_metric_value(row) is not None:
            _, score = _native_scenario_stats(row)
            if score is not None:
                scores.append(score)
    return math.fsum(scores) / len(scores) if scores else 0.0


def _extract_scoring_metric_names(scoring_list: list) -> List[str]:
    """Extract metric name strings from scoring entries.

    PB7 < v7.9 stores scoring as ``["adg_w_usd", ...]``.
    PB7 >= v7.9 stores scoring as ``[{"metric": "adg_w_usd", "goal": "max"}, ...]``.
    This helper normalises both formats to a plain list of metric-name strings.
    """
    names: List[str] = []
    for entry in scoring_list:
        if isinstance(entry, str):
            names.append(entry)
        elif isinstance(entry, dict):
            m = entry.get('metric') or entry.get(b'metric')
            if m:
                names.append(m if isinstance(m, str) else m.decode('utf-8', errors='replace'))
        elif isinstance(entry, bytes):
            names.append(entry.decode('utf-8', errors='replace'))
    return names


def _extract_scoring_metric_goals(scoring_list: list) -> Dict[str, str]:
    """Extract PB7 scoring goals keyed by metric name."""
    goals: Dict[str, str] = {}
    for entry in scoring_list:
        if not isinstance(entry, dict):
            continue
        metric = entry.get('metric') or entry.get(b'metric')
        goal = entry.get('goal') or entry.get(b'goal')
        if isinstance(metric, bytes):
            metric = metric.decode('utf-8', errors='replace')
        if isinstance(goal, bytes):
            goal = goal.decode('utf-8', errors='replace')
        metric = str(metric or '').strip()
        goal = str(goal or '').strip().lower()
        if metric and goal in {'min', 'max'}:
            goals[metric] = goal
    return goals


def _scoring_goal_for_metric(scoring_goals: Dict[str, str], metric_name: str, default: str = 'max') -> str:
    """Return PB7 scoring goal for a metric name, tolerating weighted variants."""
    goals = scoring_goals or {}
    metric = str(metric_name or '').strip()
    candidates = [metric]
    if metric.endswith('_w_usd'):
        candidates.append(metric[:-6] + '_usd')
    elif metric.endswith('_w_btc'):
        candidates.append(metric[:-6] + '_btc')
    elif metric.endswith('_w'):
        candidates.append(metric[:-2])
    if '_w_' in metric:
        candidates.append(metric.replace('_w_', '_', 1))

    for candidate in candidates:
        goal = str(goals.get(candidate, '')).strip().lower()
        if goal in {'min', 'max'}:
            return goal
    return default


def _apply_incremental_result_diff(base: Dict, diff: Dict) -> Dict:
    """Apply one PB8 incremental result entry without mutating the prior snapshot."""
    result: Dict = {}
    for key in base.keys() | diff.keys():
        if key not in diff:
            result[key] = base[key]
            continue
        value = diff[key]
        delete_marker = isinstance(value, dict) and (
            value == {"__passivbot_diff_delete__": True}
            or value == {b"__passivbot_diff_delete__": True}
        )
        if delete_marker:
            continue
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            result[key] = _apply_incremental_result_diff(base[key], value)
        else:
            result[key] = value
    return result


def _suite_metrics_payload(config_data: Dict) -> Tuple[Dict, List[str]]:
    """Return one metric-per-key suite shape for current and legacy suite payloads."""
    suite_metrics = config_data.get('suite_metrics', {}) or {}
    if not isinstance(suite_metrics, dict):
        return {}, []
    labels = suite_metrics.get('scenario_labels') or suite_metrics.get('scenarios') or []
    labels = [str(label) for label in labels] if isinstance(labels, list) else []
    metrics = suite_metrics.get('metrics')
    if isinstance(metrics, dict):
        if not labels:
            labels = list(dict.fromkeys(
                label for row in metrics.values() if isinstance(row, dict)
                for label in (row.get('scenarios') or {}) if label != 'metric_status'
            ))
        return metrics, labels

    aggregate = suite_metrics.get('aggregate', {}) or {}
    if not isinstance(aggregate, dict):
        return {}, labels
    stats = aggregate.get('stats', {}) or {}
    aggregated = aggregate.get('aggregated', {}) or {}
    if not isinstance(stats, dict):
        stats = {}
    if not isinstance(aggregated, dict):
        aggregated = {}
    normalized = {}
    for metric_name in stats.keys() | aggregated.keys():
        metric_stats = stats.get(metric_name, {}) or {}
        aggregated_value = aggregated.get(metric_name)
        if aggregated_value is None and isinstance(metric_stats, dict):
            aggregated_value = metric_stats.get('mean')
        normalized[metric_name] = {
            'stats': metric_stats if isinstance(metric_stats, dict) else {},
            'aggregated': aggregated_value,
            'scenarios': {},
        }
    return normalized, labels


def _backtest_scenarios(backtest_config: Any) -> List[Dict]:
    """Read PB8 canonical suite fields or PB7's nested suite block."""
    if not isinstance(backtest_config, dict):
        return []
    if backtest_config.get('suite_enabled'):
        scenarios = backtest_config.get('scenarios', []) or []
        return scenarios if isinstance(scenarios, list) else []
    suite = backtest_config.get('suite', {}) or {}
    if isinstance(suite, dict) and suite.get('enabled'):
        scenarios = suite.get('scenarios', []) or []
        return scenarios if isinstance(scenarios, list) else []
    return []


def _flatten_bot_params(bot_config: Any) -> Dict[str, Any]:
    """Preserve flat PB7 keys and expose nested PB8/PB9 leaves as dotted keys.

    PB9 stores shared and account-wide policy under ``global`` and
    ``portfolio``; their leaves use the same dotted keys as PB9 bounds.
    """
    flattened: Dict[str, Any] = {}
    if not isinstance(bot_config, dict):
        return flattened

    def _walk(value: Dict, prefix: str) -> None:
        for raw_key, item in value.items():
            key = raw_key.decode('utf-8', errors='replace') if isinstance(raw_key, bytes) else str(raw_key)
            path = f'{prefix}.{key}'
            if isinstance(item, dict):
                _walk(item, path)
            else:
                flattened[path] = item

    for raw_side, side_config in bot_config.items():
        side = raw_side.decode('utf-8', errors='replace') if isinstance(raw_side, bytes) else str(raw_side)
        if side not in {'long', 'short', 'global', 'portfolio'} or not isinstance(side_config, dict):
            continue
        for raw_key, item in side_config.items():
            key = raw_key.decode('utf-8', errors='replace') if isinstance(raw_key, bytes) else str(raw_key)
            if isinstance(item, dict):
                _walk(item, f'{side}.{key}')
            else:
                flattened[f'{side}_{key}'] = item
    return flattened


class ParetoDataLoader:
    """Loads and analyzes all_results.bin from optimize runs"""
    
    def __init__(self, results_path: str):
        """
        Initialize loader with results directory
        
        Args:
            results_path: Path to optimize_results directory (contains all_results.bin)
        """
        self.results_path = results_path
        self.all_results_path = os.path.join(results_path, "all_results.bin")
        self.pareto_dir = os.path.join(results_path, "pareto")
        
        self.configs: List[ConfigMetrics] = []
        self.pareto_hashes: set = set()
        self.scoring_metrics: List[str] = []
        self.scoring_goals: Dict[str, str] = {}
        self.scenario_labels: List[str] = []
        
        # Cache for pareto JSON configs (index -> full config)
        self.pareto_configs_cache: Dict[int, Dict] = {}
        
        # Cache for raw config_data from all_results.bin (config_index -> config_data)
        # This avoids re-reading the entire file for each config
        self.raw_configs_cache: Dict[int, Dict] = {}

        # If a load fails for a known, user-facing reason, store it here.
        # The UI can surface it without a stack trace.
        self.last_error: Optional[str] = None
        
        # Global optimization settings (same for all configs)
        self.optimize_bounds: Dict[str, Tuple[float, float]] = {}
        self.optimize_limits: List[Dict] = []
        self.backtest_scenarios: List[Dict] = []
        self.optimize_version = "v7"
        self._diff_compressed_results = False

    def _result_settings(self, record: Dict) -> Dict:
        """Read authored settings without changing the original record used for handoffs."""
        config = result_config_view(record)
        nested = record.get('config')
        if (config is record and isinstance(nested, dict) and 'bot' not in record
                and ('metrics' in record or 'suite_metrics' in record)
                and (self.optimize_version == 'v9' or str(nested.get('config_version')).startswith('v9.'))):
            config = nested  # Legacy unversioned PB9 wrapper.
        schema = str(config.get('config_version') or '').lower()
        if schema.startswith(('v8.', 'v9.')):
            self.optimize_version = schema.split('.')[0]
        return config

    def _scan_cache_paths(self) -> Tuple[str, str]:
        """Return (meta_json_path, npz_path) for the persistent scan cache."""
        base = self.all_results_path + ".scan_cache"
        return base + ".meta.json", base + ".npz"

    def _all_results_signature(self) -> Dict[str, int]:
        """Return the filesystem identity used to validate scan snapshots."""
        source_stat = os.stat(self.all_results_path)
        return {
            "device": int(source_stat.st_dev),
            "inode": int(source_stat.st_ino),
            "size": int(source_stat.st_size),
            "mtime_ns": int(source_stat.st_mtime_ns),
        }

    @staticmethod
    def _normalize_optimize_bounds(bounds: Dict) -> Dict[str, Tuple[float, float]]:
        """Normalize flat PB7 or nested PB8 bounds to dotted (lower, upper) pairs.

        PB7 may store bounds as e.g. [lower, upper, step].
        PB8 nests bounds under side/strategy/risk objects.
        This converts list/tuple/dict formats into (lower, upper) floats.
        Unparseable entries are skipped.
        """

        def _to_pair(v):
            if v is None:
                return None
            if isinstance(v, dict):
                for lo_key, hi_key in (("lower", "upper"), ("min", "max"), ("lo", "hi")):
                    if lo_key in v and hi_key in v:
                        try:
                            return float(v[lo_key]), float(v[hi_key])
                        except Exception:
                            return None
                if "bounds" in v:
                    return _to_pair(v.get("bounds"))
                return None
            if isinstance(v, (list, tuple)):
                if len(v) < 2:
                    return None
                try:
                    return float(v[0]), float(v[1])
                except Exception:
                    return None
            return None

        out: Dict[str, Tuple[float, float]] = {}
        if not isinstance(bounds, dict):
            return out
        def _walk(node: Dict, prefix: str = '') -> None:
            for k, v in node.items():
                if not isinstance(k, str):
                    continue
                key = f'{prefix}.{k}' if prefix else k
                pair = _to_pair(v)
                if pair:
                    lo, hi = pair
                    if lo > hi:
                        lo, hi = hi, lo
                    out[key] = (lo, hi)
                elif isinstance(v, dict):
                    _walk(v, key)

        _walk(bounds)
        return out

    def _is_scan_cache_valid(self) -> bool:
        """Check if scan cache exists and matches current all_results.bin (mtime+size)."""
        meta_path, npz_path = self._scan_cache_paths()
        try:
            with advisory_file_lock(Path(meta_path)):
                if not os.path.exists(meta_path) or not os.path.exists(npz_path):
                    return False
                if not os.path.exists(self.all_results_path):
                    return False
                with open(meta_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                src = meta.get("source") or {}
                return (
                    int(meta.get("version") or -1) == _SCAN_CACHE_VERSION
                    and src == self._all_results_signature()
                    and bool(meta.get("diff_compressed")) == bool(self._diff_compressed_results)
                )
        except Exception:
            return False

    def _load_scan_cache(self) -> Optional[Dict[str, Any]]:
        """Load scan cache (meta + numpy arrays). Returns dict or None on failure."""
        meta_path, npz_path = self._scan_cache_paths()
        try:
            with advisory_file_lock(Path(meta_path)):
                with open(meta_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                with np.load(npz_path, allow_pickle=False) as archive:
                    arrays = {name: archive[name] for name in archive.files}
                return {"meta": meta, "arrays": arrays}
        except Exception:
            return None

    def _write_scan_cache(self, meta: Dict[str, Any], arrays: Dict[str, np.ndarray]) -> bool:
        """Write scan cache to disk (best-effort)."""
        meta_path, npz_path = self._scan_cache_paths()
        nonce = f"{os.getpid()}.{time.time_ns()}"
        tmp_meta = str(Path(meta_path).with_name(f".{Path(meta_path).name}.{nonce}.tmp"))
        tmp_npz = str(Path(npz_path).with_name(f".{Path(npz_path).name}.{nonce}.tmp.npz"))
        try:
            os.makedirs(os.path.dirname(meta_path) or ".", exist_ok=True)
            with advisory_file_lock(Path(meta_path)):
                cutoff = time.time() - 3600.0
                cache_dir = Path(meta_path).parent
                for pattern in (f".{Path(meta_path).name}.*.tmp", f".{Path(npz_path).name}.*.tmp.npz"):
                    for stale_tmp in cache_dir.glob(pattern):
                        try:
                            if stale_tmp.stat().st_mtime < cutoff:
                                stale_tmp.unlink()
                        except OSError:
                            continue
                with open(tmp_meta, "w", encoding="utf-8") as f:
                    json.dump(meta, f)
                np.savez(tmp_npz, **arrays)
                os.replace(tmp_npz, npz_path)
                os.replace(tmp_meta, meta_path)
            return True
        except Exception as exc:
            # Cache is an optimization; never fail loading due to cache write.
            _log(SERVICE, f'Failed to write Pareto scan cache: {exc}', level='WARNING')
            try:
                if os.path.exists(tmp_meta):
                    os.remove(tmp_meta)
                if os.path.exists(tmp_npz):
                    os.remove(tmp_npz)
            except Exception:
                pass
            return False

    def _selection_cache_path(self, load_strategy: List[str], max_configs: int) -> Path:
        """Return the bounded persistent cache path for one candidate selection."""
        options = json.dumps(
            [list(load_strategy), int(max_configs)],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        suffix = hashlib.sha256(options).hexdigest()[:16]
        return Path(f"{self.all_results_path}.selection_cache.{suffix}.msgpack")

    def _selection_cache_lock_path(self) -> Path:
        """Return one shared lock target for all candidate-selection variants."""
        return Path(f"{self.all_results_path}.selection_cache")

    def _load_selection_cache(
        self,
        load_strategy: List[str],
        max_configs: int,
        selected_order: List[int],
    ) -> Optional[Dict[int, Dict]]:
        """Load reconstructed selected configs when source and options still match."""
        path = self._selection_cache_path(load_strategy, max_configs)
        try:
            with advisory_file_lock(self._selection_cache_lock_path()):
                payload = msgpack.unpackb(path.read_bytes(), raw=False, strict_map_key=False)
            if not isinstance(payload, dict):
                return None
            if int(payload.get("version") or -1) != _SELECTION_CACHE_VERSION:
                return None
            if payload.get("source") != self._all_results_signature():
                return None
            if list(payload.get("load_strategy") or []) != list(load_strategy):
                return None
            if int(payload.get("max_configs") or -1) != int(max_configs):
                return None
            items = payload.get("configs")
            if not isinstance(items, list):
                return None
            cached_indices = [int(item[0]) for item in items if isinstance(item, list) and len(item) == 2]
            if cached_indices != [int(idx) for idx in selected_order]:
                return None
            configs = {
                int(item[0]): item[1]
                for item in items
                if isinstance(item, list) and len(item) == 2 and isinstance(item[1], dict)
            }
            return configs if len(configs) == len(selected_order) else None
        except Exception:
            return None

    def _write_selection_cache(
        self,
        load_strategy: List[str],
        max_configs: int,
        selected_order: List[int],
        raw_configs: Dict[int, Dict],
    ) -> bool:
        """Persist reconstructed candidates atomically and bound old option variants."""
        path = self._selection_cache_path(load_strategy, max_configs)
        try:
            configs = [[int(idx), raw_configs[int(idx)]] for idx in selected_order if int(idx) in raw_configs]
            if len(configs) != len(selected_order):
                return False
            payload = {
                "version": _SELECTION_CACHE_VERSION,
                "source": self._all_results_signature(),
                "load_strategy": list(load_strategy),
                "max_configs": int(max_configs),
                "configs": configs,
            }
            packed = msgpack.packb(payload, use_bin_type=True)
            with advisory_file_lock(self._selection_cache_lock_path()):
                atomic_write_private_bytes(path, packed)
                variants = sorted(
                    path.parent.glob(f"{Path(self.all_results_path).name}.selection_cache.*.msgpack"),
                    key=lambda item: item.stat().st_mtime_ns,
                    reverse=True,
                )
                for stale in variants[3:]:
                    stale.unlink(missing_ok=True)
            return True
        except Exception as exc:
            _log(SERVICE, f'Failed to write Pareto selection cache: {exc}', level='WARNING')
            return False

    def _load_diff_selected_from_checkpoints(
        self,
        selected_order: List[int],
        offsets: Any,
        *,
        progress_callback=None,
    ) -> Tuple[Dict[int, Dict], int]:
        """Replay PB8 snapshots or the continuous PB9 overlay stream."""
        total_rows = int(len(offsets))
        selected = sorted({int(idx) for idx in selected_order if 0 <= int(idx) < total_rows})
        if not selected:
            return {}, 0

        targets_by_checkpoint: Dict[int, set[int]] = {}
        for idx in selected:
            checkpoint = 0 if self.optimize_version == 'v9' else idx - (idx % _DIFF_SNAPSHOT_INTERVAL)
            targets_by_checkpoint.setdefault(checkpoint, set()).add(idx)

        reconstructed: Dict[int, Dict] = {}
        completed = 0
        with open(self.all_results_path, 'rb') as f:
            for checkpoint, targets in sorted(targets_by_checkpoint.items()):
                f.seek(int(offsets[checkpoint]))
                unpacker = msgpack.Unpacker(f, raw=True, strict_map_key=False, read_size=256 * 1024)
                current: Dict = {}
                last_target = max(targets)
                for idx, obj in enumerate(unpacker, checkpoint):
                    if idx > last_target:
                        break
                    snapshot = idx == checkpoint or (self.optimize_version == 'v9' and b'result_version' in obj)
                    current = obj if snapshot else _apply_incremental_result_diff(current, obj)
                    if idx in targets:
                        reconstructed[idx] = current
                completed += len(targets)
                if progress_callback:
                    progress_callback(
                        completed,
                        len(selected),
                        f"Reconstructed {completed}/{len(selected)} selected PB8 configs from checkpoints",
                    )
        return reconstructed, len(targets_by_checkpoint)

    def _merge_selected_with_pareto_indices(
        self,
        selected_order: List[int],
        fill_order: List[int],
        pareto_indices: List[int],
        max_configs: int,
    ) -> List[int]:
        """Ensure known pareto entries survive max_configs down-selection."""
        final_order: List[int] = []
        seen: set = set()

        for idx in sorted({int(i) for i in pareto_indices if int(i) >= 0}):
            if idx in seen:
                continue
            seen.add(idx)
            final_order.append(idx)
            if len(final_order) >= max_configs:
                return final_order

        for source in (selected_order, fill_order):
            for idx in source:
                idx = int(idx)
                if idx in seen:
                    continue
                seen.add(idx)
                final_order.append(idx)
                if len(final_order) >= max_configs:
                    return final_order

        return final_order

    def _is_legacy_results_format(self) -> bool:
        """Detect older optimize_results formats which this UI does not support.

        Legacy signature (observed):
        - `pareto/*.json` filenames start with a numeric score prefix like `001.2345_<hash>.json`.
        - `pareto/*.json` content lacks `suite_metrics` (often contains `analyses*` keys instead).
        """
        try:
            if not os.path.exists(self.pareto_dir):
                return False
            json_files = glob.glob(os.path.join(self.pareto_dir, "*.json"))
            if not json_files:
                return False

            sample_file = os.path.basename(sorted(json_files)[0])
            if re.match(r"^\d+\.\d+_", sample_file):
                return True

            # Content-based fallback (cheap: inspect one file)
            sample_path = sorted(json_files)[0]
            with open(sample_path, "r", encoding="utf-8") as f:
                obj = json.load(f)
            if isinstance(obj, dict) and "suite_metrics" not in obj and ("analyses" in obj or "analyses_combined" in obj):
                return True

            return False
        except Exception:
            # Never block loading due to detection issues.
            return False

    def _decode_msgpack_object(self, payload: bytes) -> Any:
        """Decode a single msgpack object from a bytes slice.

        Prefers msgspec if installed; falls back to msgpack.
        """
        if _HAS_MSGSPEC and _MSGSPEC_MSGPACK_DECODER is not None:
            return _MSGSPEC_MSGPACK_DECODER.decode(payload)
        return msgpack.loads(payload, raw=False, strict_map_key=False)
        
    def load(self, load_strategy: List[str] = None, max_configs: int = 2000, progress_callback=None) -> bool:
        """
        Load all_results.bin and parse all configs
        
        Args:
            load_strategy: List of criteria to use for selecting top configs
                         Options: 'performance', 'robustness', 'sharpe', 'drawdown', 
                                 'calmar', 'sortino', 'omega', 'volatility', 'recovery'
                         Default: ['performance'] (Passivbot official)
            max_configs: Maximum number of configs to keep (default: 2000)
            progress_callback: Optional callback(current, total, message) for progress updates
        
        Returns:
            True if successful, False otherwise
        """
        self.last_error = None

        if self._is_legacy_results_format():
            self.last_error = "Old format not supported"
            return False
        if load_strategy is None:
            load_strategy = ['performance']  # Default: Passivbot official
        
        if not os.path.exists(self.all_results_path):
            self.last_error = f"File not found: {self.all_results_path}"
            return False
        try:
            load_source_signature = self._all_results_signature()
        except Exception:
            self.last_error = f"File unavailable: {self.all_results_path}"
            return False
        
        t_total0 = time.perf_counter()

        # Reset state
        self.configs = []
        self.raw_configs_cache = {}
        self.pareto_configs_cache = {}
        self.scoring_metrics = []
        self.scoring_goals = {}
        self.scenario_labels = []
        self.optimize_bounds = {}
        self.optimize_limits = []
        self.backtest_scenarios = []

        # Full mode should rank all_results.bin by the selected load strategy.
        # Saved pareto/*.json files belong to fast mode and must not pin or override
        # the full-mode front, especially with compact PB7 all_results rows.
        self.pareto_hashes = set()
        t_load_pareto_hashes = 0.0

        # Preload globals from first object (cheap) so the main scan can run in raw=True mode.
        try:
            with open(self.all_results_path, 'rb') as f:
                u0 = msgpack.Unpacker(f, raw=False, strict_map_key=False, read_size=1024 * 1024)
                first_obj = next(iter(u0))
            if isinstance(first_obj, dict):
                settings = self._result_settings(first_obj)
                optimize_block = settings.get('optimize', {}) or {}
                self._diff_compressed_results = bool(
                    self.optimize_version in {'v8', 'v9'}
                    and isinstance(optimize_block, dict)
                    and optimize_block.get('compress_results_file')
                )
                # populate scoring_metrics, optimize bounds/limits, scenarios, scenario_labels
                try:
                    optimize_config = optimize_block
                    scoring = optimize_config.get('scoring', []) or []
                    self.scoring_metrics = _extract_scoring_metric_names(scoring)
                    self.scoring_goals = _extract_scoring_metric_goals(scoring)
                    self.optimize_bounds = self._normalize_optimize_bounds(optimize_config.get('bounds', {}) or {})
                    self.optimize_limits = optimize_config.get('limits', []) or []
                except Exception:
                    pass

                try:
                    if 'suite_metrics' in first_obj:
                        _metrics, labels = _suite_metrics_payload(first_obj)
                        if not self.scenario_labels:
                            self.scenario_labels = labels
                    backtest_config = settings.get('backtest', {}) or {}
                    self.backtest_scenarios = _backtest_scenarios(backtest_config)
                except Exception:
                    pass
        except InvalidPB9ResultRecord as exc:
            self.last_error = str(exc)
            return False
        except Exception:
            pass

        try:
            if self._all_results_signature() != load_source_signature:
                self.last_error = "all_results.bin changed before the full scan started; retry after the optimize writer is idle"
                return False
        except Exception:
            self.last_error = "all_results.bin became unavailable before the full scan started"
            return False

        # -------- Persistent scan cache fast-path --------
        # If the cache is valid, avoid decoding the entire all_results.bin.
        # We'll select indices from cached arrays and only unpack selected configs by offsets.
        t_cache_load0 = time.perf_counter()
        scan_cache = self._load_scan_cache() if (
            not _DISABLE_SCAN_CACHE
            and self._is_scan_cache_valid()
        ) else None
        t_cache_load = time.perf_counter() - t_cache_load0

        if scan_cache is not None:
            meta = scan_cache.get("meta") or {}
            arrays = scan_cache.get("arrays")
            try:
                # Restore globals from cache
                self.scoring_metrics = _extract_scoring_metric_names(meta.get("scoring_metrics") or [])
                self.scoring_goals = meta.get("scoring_goals") or self.scoring_goals or {}
                self.scenario_labels = meta.get("scenario_labels") or []
                self.optimize_bounds = self._normalize_optimize_bounds(meta.get("optimize_bounds") or {})
                self.optimize_limits = meta.get("optimize_limits") or []
                self.backtest_scenarios = meta.get("backtest_scenarios") or []

                # If cache doesn't include fields required by the current strategy, fall back.
                strategy = list(load_strategy) if load_strategy else ['performance']

                required_fields = {"offsets", "constraint_violation", "primary"}
                if 'robustness' in strategy:
                    required_fields.add("overall_robustness")
                if 'sharpe' in strategy:
                    required_fields.add("sharpe")
                if 'drawdown' in strategy:
                    required_fields.add("drawdown")
                if 'calmar' in strategy:
                    required_fields.add("calmar")
                if 'sortino' in strategy:
                    required_fields.add("sortino")
                if 'omega' in strategy:
                    required_fields.add("omega")
                if 'volatility' in strategy:
                    required_fields.add("volatility")
                if 'recovery' in strategy:
                    required_fields.add("recovery")

                available_fields = set(arrays.keys()) if isinstance(arrays, dict) else set(getattr(arrays, "files", []) or [])
                missing = required_fields - available_fields
                if missing:
                    scan_cache = None
                    raise RuntimeError(f"scan cache missing fields: {sorted(missing)}")

                offsets = arrays["offsets"]
                constraint_v = arrays["constraint_violation"]
                primary_v = arrays["primary"]
                overall_rob_v = arrays["overall_robustness"] if "overall_robustness" in available_fields else None
                sharpe_v = arrays["sharpe"] if "sharpe" in available_fields else None
                drawdown_v = arrays["drawdown"] if "drawdown" in available_fields else None
                calmar_v = arrays["calmar"] if "calmar" in available_fields else None
                sortino_v = arrays["sortino"] if "sortino" in available_fields else None
                omega_v = arrays["omega"] if "omega" in available_fields else None
                volatility_v = arrays["volatility"] if "volatility" in available_fields else None
                recovery_v = arrays["recovery"] if "recovery" in available_fields else None

                total_parsed = int(len(offsets))
                if total_parsed <= 0:
                    scan_cache = None
                else:
                    idxs = np.arange(total_parsed, dtype=np.int32)
                    configs_per_criterion = max(1, int(max_configs // len(strategy))) if strategy else max_configs

                    def _topk_by(keys: Tuple[np.ndarray, ...], k: int) -> np.ndarray:
                        order = np.lexsort(keys)
                        return order[:k]

                    # Precompute full performance ordering (used for fill).
                    # PB7 scoring goals decide whether the primary metric is minimized or maximized.
                    primary_key_v = primary_v if _scoring_goal_for_metric(self.scoring_goals, self.scoring_metrics[0] if self.scoring_metrics else 'adg_w_usd') == 'min' else -primary_v
                    perf_order = np.lexsort((idxs, primary_key_v, constraint_v))[: min(max_configs, total_parsed)]

                    selected_order: List[int] = []
                    selected_set: set = set()

                    for criterion in strategy:
                        if criterion == 'performance':
                            order = perf_order[: min(configs_per_criterion, total_parsed)]
                        elif criterion == 'coverage':
                            order = np.linspace(
                                0,
                                total_parsed - 1,
                                num=min(configs_per_criterion, total_parsed),
                                dtype=np.int64,
                            )
                        elif criterion == 'robustness':
                            if overall_rob_v is None:
                                scan_cache = None
                                raise RuntimeError('scan cache missing overall_robustness')
                            order = np.lexsort((idxs, constraint_v, -overall_rob_v))[: min(configs_per_criterion, total_parsed)]
                        elif criterion == 'sharpe':
                            if sharpe_v is None:
                                scan_cache = None
                                raise RuntimeError('scan cache missing sharpe')
                            order = np.lexsort((idxs, -sharpe_v, constraint_v))[: min(configs_per_criterion, total_parsed)]
                        elif criterion == 'drawdown':
                            if drawdown_v is None:
                                scan_cache = None
                                raise RuntimeError('scan cache missing drawdown')
                            order = np.lexsort((idxs, drawdown_v, constraint_v))[: min(configs_per_criterion, total_parsed)]
                        elif criterion == 'calmar':
                            if calmar_v is None:
                                scan_cache = None
                                raise RuntimeError('scan cache missing calmar')
                            order = np.lexsort((idxs, -calmar_v, constraint_v))[: min(configs_per_criterion, total_parsed)]
                        elif criterion == 'sortino':
                            if sortino_v is None:
                                scan_cache = None
                                raise RuntimeError('scan cache missing sortino')
                            order = np.lexsort((idxs, -sortino_v, constraint_v))[: min(configs_per_criterion, total_parsed)]
                        elif criterion == 'omega':
                            if omega_v is None:
                                scan_cache = None
                                raise RuntimeError('scan cache missing omega')
                            order = np.lexsort((idxs, -omega_v, constraint_v))[: min(configs_per_criterion, total_parsed)]
                        elif criterion == 'volatility':
                            if volatility_v is None:
                                scan_cache = None
                                raise RuntimeError('scan cache missing volatility')
                            order = np.lexsort((idxs, volatility_v, constraint_v))[: min(configs_per_criterion, total_parsed)]
                        elif criterion == 'recovery':
                            if recovery_v is None:
                                scan_cache = None
                                raise RuntimeError('scan cache missing recovery')
                            order = np.lexsort((idxs, recovery_v, constraint_v))[: min(configs_per_criterion, total_parsed)]
                        else:
                            order = perf_order[: min(configs_per_criterion, total_parsed)]

                        for cand in order.tolist():
                            if cand in selected_set:
                                continue
                            selected_set.add(int(cand))
                            selected_order.append(int(cand))

                    selected_order = self._merge_selected_with_pareto_indices(
                        selected_order,
                        perf_order.tolist(),
                        [],
                        max_configs,
                    )

                    # Parse selected configs by offsets or PB8 full-snapshot checkpoints.
                    if progress_callback:
                        progress_callback(0, max(1, len(selected_order)), "Parsing selected configs (scan cache)...")

                    t_parse_selected0 = time.perf_counter()
                    pairs = [(int(offsets[i]), int(i)) for i in selected_order if 0 <= int(i) < total_parsed]
                    pairs.sort(key=lambda x: x[0])

                    idx_to_metrics: Dict[int, ConfigMetrics] = {}
                    idx_to_raw: Dict[int, Dict] = {}
                    checkpoint_blocks = 0
                    selection_cache_status = 'miss'
                    cached_selection = self._load_selection_cache(load_strategy, max_configs, selected_order)

                    if cached_selection is not None:
                        idx_to_raw = cached_selection
                        selection_cache_status = 'hit'
                        for n_done, i in enumerate(selected_order, 1):
                            config_data = idx_to_raw[i]
                            pre_rob = None
                            if overall_rob_v is not None:
                                try:
                                    pre_rob = float(overall_rob_v[i])
                                except Exception:
                                    pre_rob = None
                            if isinstance(config_data, dict) and any(isinstance(k, bytes) for k in config_data.keys()):
                                metrics = self._parse_config_light_raw(i, config_data, precomputed_overall_robustness=pre_rob)
                            else:
                                metrics = self._parse_config_light(
                                    i,
                                    config_data,
                                    precomputed_overall_robustness=pre_rob,
                                    compute_overall_robustness=False,
                                )
                            idx_to_metrics[i] = metrics
                            if progress_callback and (n_done % 25 == 0 or n_done == len(selected_order)):
                                progress_callback(n_done, len(selected_order), f"Parsed {n_done}/{len(selected_order)} selection-cache configs")
                    elif self._diff_compressed_results:
                        idx_to_raw, checkpoint_blocks = self._load_diff_selected_from_checkpoints(
                            selected_order,
                            offsets,
                            progress_callback=progress_callback,
                        )
                        for n_done, i in enumerate(selected_order, 1):
                            config_data = idx_to_raw[i]
                            pre_rob = None
                            if overall_rob_v is not None:
                                try:
                                    pre_rob = float(overall_rob_v[i])
                                except Exception:
                                    pre_rob = None
                            idx_to_metrics[i] = self._parse_config_light_raw(
                                i,
                                config_data,
                                precomputed_overall_robustness=pre_rob,
                            )
                            if progress_callback and (n_done % 25 == 0 or n_done == len(selected_order)):
                                progress_callback(n_done, len(selected_order), f"Parsed {n_done}/{len(selected_order)} reconstructed configs")
                    else:
                        with open(self.all_results_path, 'rb') as f:
                            file_size = os.path.getsize(self.all_results_path)
                            for n_done, (off, i) in enumerate(pairs, 1):
                                try:
                                    # Prefer decoding from a bounded bytes slice so msgspec can be used.
                                    end = int(offsets[i + 1]) if (int(i) + 1) < total_parsed else int(file_size)
                                    if end <= int(off):
                                        raise ValueError("invalid offset range")
                                    f.seek(int(off))
                                    payload = f.read(int(end - int(off)))
                                    config_data = self._decode_msgpack_object(payload)
                                    pre_rob = None
                                    if overall_rob_v is not None:
                                        try:
                                            pre_rob = float(overall_rob_v[i])
                                        except Exception:
                                            pre_rob = None

                                    if isinstance(config_data, dict) and any(isinstance(k, bytes) for k in config_data.keys()):
                                        metrics = self._parse_config_light_raw(i, config_data, precomputed_overall_robustness=pre_rob)
                                    else:
                                        metrics = self._parse_config_light(
                                            i,
                                            config_data,
                                            precomputed_overall_robustness=pre_rob,
                                            compute_overall_robustness=False,
                                        )
                                    idx_to_metrics[i] = metrics
                                    idx_to_raw[i] = config_data
                                except Exception:
                                    # Fall back to legacy per-object unpack.
                                    try:
                                        f.seek(int(off))
                                        unpacker = msgpack.Unpacker(f, raw=True, strict_map_key=False)
                                        config_data = next(iter(unpacker))
                                        pre_rob = None
                                        if overall_rob_v is not None:
                                            try:
                                                pre_rob = float(overall_rob_v[i])
                                            except Exception:
                                                pre_rob = None
                                        metrics = self._parse_config_light_raw(i, config_data, precomputed_overall_robustness=pre_rob)
                                        idx_to_metrics[i] = metrics
                                        idx_to_raw[i] = config_data
                                    except Exception:
                                        continue
                                if progress_callback and (n_done % 50 == 0 or n_done == len(pairs)):
                                    progress_callback(n_done, len(pairs), f"Parsed {n_done}/{len(pairs)} selected configs")

                    self.configs = [idx_to_metrics[i] for i in selected_order if i in idx_to_metrics]
                    self.raw_configs_cache = idx_to_raw
                    t_parse_selected = time.perf_counter() - t_parse_selected0

                    source = meta.get("source") or {}
                    if source != self._all_results_signature():
                        raise RuntimeError("all_results.bin changed while reading the scan cache")
                    if selection_cache_status == 'miss' and self._write_selection_cache(
                        load_strategy,
                        max_configs,
                        selected_order,
                        idx_to_raw,
                    ):
                        selection_cache_status = 'built'

                    # Compute Pareto front
                    t_pareto0 = time.perf_counter()
                    self._compute_pareto_front_fast()
                    t_pareto = time.perf_counter() - t_pareto0

                    t_total = time.perf_counter() - t_total0
                    self.load_stats = {
                        'total_parsed': total_parsed,
                        'selected_configs': len(self.configs),
                        'pareto_configs': sum(1 for c in self.configs if c.is_pareto),
                        'scenarios': self.scenario_labels,
                        'scoring_metrics': self.scoring_metrics,
                        'load_strategy': load_strategy,
                        'max_configs': max_configs,
                        'scan_cache': 'hit',
                        'selection_cache': selection_cache_status,
                        'checkpoint_blocks': checkpoint_blocks,
                        'timings': {
                            'total': t_total,
                            'load_pareto_hashes': t_load_pareto_hashes,
                            'parse_all_results': t_cache_load + t_parse_selected,
                            'scan_all_results': 0.0,
                            'parse_selected_configs': t_parse_selected,
                            'select_top_configs': 0.0,
                            'compute_pareto_front': t_pareto,
                        },
                    }
                    return True
            except Exception:
                # Fall back to full scan
                scan_cache = None

        scan_source_signature = load_source_signature

        # Parse configs streaming from msgpack (avoid materializing entire file as a list)
        if progress_callback:
            progress_callback(0, os.path.getsize(self.all_results_path), "Loading/parsing all_results.bin...")

        def _metrics_dict_from_config_data(config_data: Dict) -> Dict:
            if 'suite_metrics' in config_data:
                metrics, labels = _suite_metrics_payload(config_data)
                if not self.scenario_labels:
                    self.scenario_labels = labels
                return metrics
            metrics_block = config_data.get('metrics', {}) or {}
            return metrics_block.get('stats', {}) or {}

        def _ensure_globals_from_config_data(config_data: Dict) -> None:
            if 'optimize' in config_data:
                optimize_config = config_data.get('optimize', {}) or {}
                if not self.scoring_metrics:
                    scoring = optimize_config.get('scoring', []) or []
                    self.scoring_metrics = _extract_scoring_metric_names(scoring)
                    self.scoring_goals = _extract_scoring_metric_goals(scoring)
                if not self.optimize_bounds:
                    self.optimize_bounds = self._normalize_optimize_bounds(optimize_config.get('bounds', {}) or {})
                if not self.optimize_limits:
                    self.optimize_limits = optimize_config.get('limits', []) or []

            if not self.backtest_scenarios and 'backtest' in config_data:
                backtest_config = config_data.get('backtest', {}) or {}
                self.backtest_scenarios = _backtest_scenarios(backtest_config)

        def _aggregated_metric_value(metric_data: Any) -> float:
            if self.optimize_version == 'v9':
                value = _native_metric_value(metric_data)
                return value if value is not None else float('nan')
            if isinstance(metric_data, dict):
                if 'aggregated' in metric_data:
                    try:
                        return float(metric_data.get('aggregated') or 0.0)
                    except Exception:
                        return 0.0
                if 'mean' in metric_data:
                    try:
                        return float(metric_data.get('mean') or 0.0)
                    except Exception:
                        return 0.0
                stats = metric_data.get('stats')
                if isinstance(stats, dict):
                    try:
                        return float(stats.get('mean') or 0.0)
                    except Exception:
                        return 0.0
                return 0.0
            if isinstance(metric_data, (int, float)):
                return float(metric_data)
            return 0.0

        def _mean_std_from_metric_data(metric_data: Any) -> Tuple[float, float]:
            if not isinstance(metric_data, dict):
                return 0.0, 0.0
            if 'stats' in metric_data and isinstance(metric_data.get('stats'), dict):
                stats = metric_data.get('stats', {}) or {}
                mean = stats.get('mean', 0.0)
                std = stats.get('std', 0.0)
            else:
                mean = metric_data.get('mean', 0.0)
                std = metric_data.get('std', 0.0)
            try:
                return float(mean or 0.0), float(std or 0.0)
            except Exception:
                return 0.0, 0.0

        parsed_count = 0
        total_parsed = 0

        strategy = list(load_strategy) if load_strategy else ['performance']
        only_performance = len(strategy) == 1 and strategy[0] == 'performance'
        configs_per_criterion = max_configs // len(strategy) if strategy else max_configs
        configs_per_criterion = max(1, int(configs_per_criterion))
        needs_robustness = 'robustness' in strategy

        needs_sharpe = 'sharpe' in strategy
        needs_drawdown = 'drawdown' in strategy
        needs_calmar = 'calmar' in strategy
        needs_sortino = 'sortino' in strategy
        needs_omega = 'omega' in strategy
        needs_volatility = 'volatility' in strategy
        needs_recovery = 'recovery' in strategy

        # Heaps store (priority_tuple, idx, key_tuple)
        heaps: Dict[str, List[Tuple[Tuple[float, ...], int, Tuple[float, ...]]]] = {
            criterion: [] for criterion in strategy if criterion != 'coverage'
        }
        perf_fill_heap: List[Tuple[Tuple[float, ...], int, Tuple[float, ...]]] = []

        def _push_candidate(heap: List, k: int, idx: int, key: Tuple[float, ...]):
            priority = tuple(-float(x) for x in key)
            item = (priority, int(idx), key)
            if len(heap) < k:
                heapq.heappush(heap, item)
                return
            if item[0] > heap[0][0]:
                heapq.heapreplace(heap, item)

        # For building a persistent scan cache
        offsets_all: List[int] = []
        constraint_all: List[float] = []
        primary_all: List[float] = []

        # Default: cache only fields required by the current strategy.
        # Opt-in full cache (faster strategy switching, slower first scan) via PBG_FULL_SCAN_CACHE=1.
        cache_full = bool(_FULL_SCAN_CACHE)
        store_sharpe = cache_full or needs_sharpe
        store_drawdown = cache_full or needs_drawdown
        store_calmar = cache_full or needs_calmar
        store_sortino = cache_full or needs_sortino
        store_omega = cache_full or needs_omega
        store_volatility = cache_full or needs_volatility
        store_recovery = cache_full or needs_recovery
        store_overall_rob = cache_full or needs_robustness

        fast_perf_scan = bool(only_performance and not cache_full)
        sharpe_all: Optional[List[float]] = [] if store_sharpe else None
        drawdown_all: Optional[List[float]] = [] if store_drawdown else None
        calmar_all: Optional[List[float]] = [] if store_calmar else None
        sortino_all: Optional[List[float]] = [] if store_sortino else None
        omega_all: Optional[List[float]] = [] if store_omega else None
        volatility_all: Optional[List[float]] = [] if store_volatility else None
        recovery_all: Optional[List[float]] = [] if store_recovery else None
        overall_rob_all: Optional[List[float]] = [] if store_overall_rob else None

        # Use raw=True for the scan to avoid decoding all strings on first load.
        # We'll parse selected configs with raw=False afterwards.
        primary_metric = self.scoring_metrics[0] if self.scoring_metrics else 'adg_w_usd'
        primary_metric_b = primary_metric.encode('utf-8', errors='ignore')

        def _get(d: Any, k: Any, default=None):
            if isinstance(d, dict):
                return d.get(k, default)
            return default

        def _metrics_dict_from_raw(obj: Dict) -> Dict:
            if b'suite_metrics' in obj:
                suite = _get(obj, b'suite_metrics', {}) or {}
                metrics = _get(suite, b'metrics')
                if isinstance(metrics, dict):
                    return metrics
                aggregate = _get(suite, b'aggregate', {}) or {}
                stats = _get(aggregate, b'stats', {}) or {}
                aggregated = _get(aggregate, b'aggregated', {}) or {}
                if not isinstance(stats, dict):
                    stats = {}
                if not isinstance(aggregated, dict):
                    aggregated = {}
                normalized = {}
                for metric_name in stats.keys() | aggregated.keys():
                    metric_stats = stats.get(metric_name, {}) or {}
                    value = aggregated.get(metric_name)
                    if value is None and isinstance(metric_stats, dict):
                        value = metric_stats.get(b'mean')
                    normalized[metric_name] = {
                        b'stats': metric_stats if isinstance(metric_stats, dict) else {},
                        b'aggregated': value,
                    }
                return normalized
            m = _get(obj, b'metrics', {}) or {}
            return _get(m, b'stats', {}) or {}

        def _aggregated_metric_value_raw(metric_data: Any) -> float:
            if self.optimize_version == 'v9':
                value = _native_metric_value(metric_data)
                return value if value is not None else float('nan')
            if isinstance(metric_data, dict):
                if b'aggregated' in metric_data:
                    v = metric_data.get(b'aggregated')
                    try:
                        return float(v or 0.0)
                    except Exception:
                        return 0.0
                if b'mean' in metric_data:
                    v = metric_data.get(b'mean')
                    try:
                        return float(v or 0.0)
                    except Exception:
                        return 0.0
                stats = metric_data.get(b'stats')
                if isinstance(stats, dict):
                    v = stats.get(b'mean')
                    try:
                        return float(v or 0.0)
                    except Exception:
                        return 0.0
                return 0.0
            if isinstance(metric_data, (int, float)):
                return float(metric_data)
            return 0.0

        def _mean_std_from_metric_data_raw(metric_data: Any) -> Tuple[float, float]:
            if not isinstance(metric_data, dict):
                return 0.0, 0.0
            if b'stats' in metric_data and isinstance(metric_data.get(b'stats'), dict):
                stats = metric_data.get(b'stats', {}) or {}
                mean = stats.get(b'mean', 0.0)
                std = stats.get(b'std', 0.0)
            else:
                mean = metric_data.get(b'mean', 0.0)
                std = metric_data.get(b'std', 0.0)
            try:
                return float(mean or 0.0), float(std or 0.0)
            except Exception:
                return 0.0, 0.0

        t_scan0 = time.perf_counter()
        try:
            for idx, (offset, config_data) in enumerate(self._iter_binary_file(progress_callback=progress_callback, with_offsets=True, raw_mode=True)):
                total_parsed += 1

                offsets_all.append(int(offset))

                # raw=True scan extraction
                metrics_dict = _metrics_dict_from_raw(config_data)
                metrics_block = _get(config_data, b'metrics', {}) or {}
                try:
                    constraint_violation = float(metrics_block.get(b'constraint_violation', 0.0) or 0.0)
                except Exception:
                    constraint_violation = 0.0

                primary_val = _aggregated_metric_value_raw(metrics_dict.get(primary_metric_b))

                if fast_perf_scan:
                    constraint_all.append(float(constraint_violation))
                    primary_all.append(float(primary_val))
                    sharpe_val = drawdown_val = calmar_val = sortino_val = omega_val = volatility_val = recovery_val = 0.0
                    overall_robustness = 0.0
                else:
                    sharpe_val = _aggregated_metric_value_raw(metrics_dict.get(b'sharpe_ratio_usd')) if store_sharpe else 0.0
                    drawdown_val = _aggregated_metric_value_raw(metrics_dict.get(b'drawdown_worst_usd')) if store_drawdown else 0.0
                    calmar_val = _aggregated_metric_value_raw(metrics_dict.get(b'calmar_ratio_usd')) if store_calmar else 0.0
                    sortino_val = _aggregated_metric_value_raw(metrics_dict.get(b'sortino_ratio_usd')) if store_sortino else 0.0
                    omega_val = _aggregated_metric_value_raw(metrics_dict.get(b'omega_ratio_usd')) if store_omega else 0.0
                    volatility_val = _aggregated_metric_value_raw(metrics_dict.get(b'equity_volatility_usd')) if store_volatility else 0.0
                    recovery_val = _aggregated_metric_value_raw(metrics_dict.get(b'drawdown_recovery_hours_mean')) if store_recovery else 0.0

                    overall_robustness = 0.0
                    if store_overall_rob and self.optimize_version == 'v9':
                        overall_robustness = _native_overall_robustness(metrics_dict)
                    elif store_overall_rob and metrics_dict:
                        # Match compute_overall_robustness() semantics without allocating dicts
                        score_sum = 0.0
                        score_n = 0
                        for metric_data in metrics_dict.values():
                            if not isinstance(metric_data, dict):
                                continue
                            mean, std = _mean_std_from_metric_data_raw(metric_data)
                            if abs(mean) > 1e-10:
                                cv = abs(std / mean)
                                score_sum += 1.0 / (1.0 + cv)
                            else:
                                score_sum += 1.0
                            score_n += 1
                        overall_robustness = (score_sum / score_n) if score_n else 0.0

                    constraint_all.append(float(constraint_violation))
                    primary_all.append(float(primary_val))
                    if sharpe_all is not None:
                        sharpe_all.append(float(sharpe_val))
                    if drawdown_all is not None:
                        drawdown_all.append(float(drawdown_val))
                    if calmar_all is not None:
                        calmar_all.append(float(calmar_val))
                    if sortino_all is not None:
                        sortino_all.append(float(sortino_val))
                    if omega_all is not None:
                        omega_all.append(float(omega_val))
                    if volatility_all is not None:
                        volatility_all.append(float(volatility_val))
                    if recovery_all is not None:
                        recovery_all.append(float(recovery_val))
                    if overall_rob_all is not None:
                        overall_rob_all.append(float(overall_robustness))

                primary_key_val = primary_val if _scoring_goal_for_metric(self.scoring_goals, primary_metric) == 'min' else -primary_val
                key_perf = (constraint_violation, primary_key_val, int(idx))

                # Always maintain performance heap for fill.
                _push_candidate(perf_fill_heap, max_configs, idx, key_perf)

                for criterion in strategy:
                    if criterion == 'performance':
                        key = key_perf
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    elif criterion == 'coverage':
                        continue
                    elif criterion == 'robustness':
                        key = (-overall_robustness, constraint_violation, int(idx))
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    elif criterion == 'sharpe':
                        key = (constraint_violation, -sharpe_val, int(idx))
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    elif criterion == 'drawdown':
                        key = (constraint_violation, drawdown_val, int(idx))
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    elif criterion == 'calmar':
                        key = (constraint_violation, -calmar_val, int(idx))
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    elif criterion == 'sortino':
                        key = (constraint_violation, -sortino_val, int(idx))
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    elif criterion == 'omega':
                        key = (constraint_violation, -omega_val, int(idx))
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    elif criterion == 'volatility':
                        key = (constraint_violation, volatility_val, int(idx))
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    elif criterion == 'recovery':
                        key = (constraint_violation, recovery_val, int(idx))
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)
                    else:
                        key = key_perf
                        _push_candidate(heaps[criterion], configs_per_criterion, idx, key)

                parsed_count += 1
        except Exception as e:
            _log(SERVICE, f'Error during scan: {e}', level='ERROR',
                 meta={'traceback': traceback.format_exc()})
            return False
        t_scan = time.perf_counter() - t_scan0

        if parsed_count == 0:
            return False

        # Determine selected indices in stable order (same semantics as _select_top_configs_by_strategy)
        t_select0 = time.perf_counter()
        selected_order: List[int] = []
        selected_set: set = set()

        for criterion in strategy:
            if criterion == 'coverage':
                candidates = np.linspace(
                    0,
                    total_parsed - 1,
                    num=min(configs_per_criterion, total_parsed),
                    dtype=np.int64,
                ).tolist()
            else:
                heap_items = heaps.get(criterion) or []
                candidates = [int(cand_idx) for _, cand_idx, _ in sorted(heap_items, key=lambda x: x[2])]
            for cand_idx in candidates:
                if cand_idx in selected_set:
                    continue
                selected_set.add(cand_idx)
                selected_order.append(cand_idx)

        selected_order = self._merge_selected_with_pareto_indices(
            selected_order,
            [int(cand_idx) for _, cand_idx, _ in sorted(perf_fill_heap, key=lambda x: x[2])],
            [],
            max_configs,
        )
        selected_set = set(selected_order)

        t_select = time.perf_counter() - t_select0

        # Parse selected configs by offsets (no second full-file pass; no candidate dict caching)
        if progress_callback:
            progress_callback(0, max(1, len(selected_order)), "Parsing selected configs (offsets)...")

        t_parse_selected0 = time.perf_counter()
        parsed_selected: Dict[int, ConfigMetrics] = {}
        raw_selected: Dict[int, Dict] = {}
        checkpoint_blocks = 0
        if self._diff_compressed_results:
            raw_selected, checkpoint_blocks = self._load_diff_selected_from_checkpoints(
                selected_order,
                offsets_all,
                progress_callback=progress_callback,
            )
            for n_done, idx in enumerate(selected_order, 1):
                config_data = raw_selected[idx]
                pre_rob = None
                if overall_rob_all is not None:
                    try:
                        pre_rob = float(overall_rob_all[idx])
                    except Exception:
                        pre_rob = None
                metrics = self._parse_config_light_raw(idx, config_data, precomputed_overall_robustness=pre_rob)
                parsed_selected[idx] = metrics
                if progress_callback and (n_done % 25 == 0 or n_done == len(selected_order)):
                    progress_callback(n_done, len(selected_order), f"Parsed {n_done}/{len(selected_order)} reconstructed configs")
        else:
            pairs = [(int(offsets_all[i]), int(i)) for i in selected_order if 0 <= int(i) < len(offsets_all)]
            pairs.sort(key=lambda x: x[0])
            with open(self.all_results_path, 'rb') as f:
                file_size = os.path.getsize(self.all_results_path)
                for n_done, (off, idx) in enumerate(pairs, 1):
                    try:
                        # Prefer decoding from a bounded bytes slice so msgspec can be used.
                        end = int(offsets_all[idx + 1]) if (int(idx) + 1) < len(offsets_all) else int(file_size)
                        if end <= int(off):
                            raise ValueError("invalid offset range")
                        f.seek(int(off))
                        payload = f.read(int(end - int(off)))

                        config_data = self._decode_msgpack_object(payload)

                        # Use precomputed robustness from the scan phase (if available) to skip recomputation here.
                        pre_rob = None
                        if overall_rob_all is not None:
                            try:
                                pre_rob = float(overall_rob_all[idx])
                            except Exception:
                                pre_rob = None

                        if isinstance(config_data, dict) and any(isinstance(k, bytes) for k in config_data.keys()):
                            metrics = self._parse_config_light_raw(idx, config_data, precomputed_overall_robustness=pre_rob)
                        else:
                            metrics = self._parse_config_light(
                                idx,
                                config_data,
                                precomputed_overall_robustness=pre_rob,
                                compute_overall_robustness=False,
                            )

                        parsed_selected[idx] = metrics
                        raw_selected[idx] = config_data
                    except Exception:
                        # Fall back to legacy per-object unpack
                        try:
                            f.seek(int(off))
                            unpacker = msgpack.Unpacker(f, raw=True, strict_map_key=False)
                            config_data = next(iter(unpacker))
                            pre_rob = None
                            if overall_rob_all is not None:
                                try:
                                    pre_rob = float(overall_rob_all[idx])
                                except Exception:
                                    pre_rob = None
                            metrics = self._parse_config_light_raw(idx, config_data, precomputed_overall_robustness=pre_rob)
                            parsed_selected[idx] = metrics
                            raw_selected[idx] = config_data
                        except Exception:
                            continue
                    if progress_callback and (n_done % 50 == 0 or n_done == len(pairs)):
                        progress_callback(n_done, len(pairs), f"Parsed {n_done}/{len(pairs)} selected configs")

        self.raw_configs_cache = raw_selected
        self.configs = [parsed_selected[i] for i in selected_order if i in parsed_selected]
        t_parse_selected = time.perf_counter() - t_parse_selected0

        try:
            if scan_source_signature is None or self._all_results_signature() != scan_source_signature:
                self.last_error = "all_results.bin changed during the full scan; retry after the optimize writer is idle"
                return False
        except Exception:
            self.last_error = "all_results.bin became unavailable during the full scan"
            return False

        total_parsed = total_parsed
        t_parse = t_scan + t_parse_selected

        # Write persistent scan cache (best-effort).
        scan_cache_status = 'disabled' if _DISABLE_SCAN_CACHE else 'miss'
        selection_cache_status = 'disabled' if _DISABLE_SCAN_CACHE else 'miss'
        if not _DISABLE_SCAN_CACHE:
            try:
                cache_meta = {
                    "version": _SCAN_CACHE_VERSION,
                    "source": scan_source_signature,
                    "optimize_version": self.optimize_version,
                    "diff_compressed": bool(self._diff_compressed_results),
                    "diff_snapshot_interval": (_DIFF_SNAPSHOT_INTERVAL
                                               if self._diff_compressed_results and self.optimize_version != "v9"
                                               else None),
                    "scoring_metrics": self.scoring_metrics,
                    "scoring_goals": self.scoring_goals,
                    "scenario_labels": self.scenario_labels,
                    "optimize_bounds": self.optimize_bounds,
                    "optimize_limits": self.optimize_limits,
                    "backtest_scenarios": self.backtest_scenarios,
                    "has_overall_robustness": bool(store_overall_rob),
                    "cached_fields": [
                        "offsets",
                        "constraint_violation",
                        "primary",
                        *( ["sharpe"] if sharpe_all is not None else [] ),
                        *( ["drawdown"] if drawdown_all is not None else [] ),
                        *( ["calmar"] if calmar_all is not None else [] ),
                        *( ["sortino"] if sortino_all is not None else [] ),
                        *( ["omega"] if omega_all is not None else [] ),
                        *( ["volatility"] if volatility_all is not None else [] ),
                        *( ["recovery"] if recovery_all is not None else [] ),
                        *( ["overall_robustness"] if overall_rob_all is not None else [] ),
                    ],
                }
                cache_arrays = {
                    "offsets": np.asarray(offsets_all, dtype=np.int64),
                    "constraint_violation": np.asarray(constraint_all, dtype=np.float32),
                    "primary": np.asarray(primary_all, dtype=np.float32),
                }
                if sharpe_all is not None:
                    cache_arrays["sharpe"] = np.asarray(sharpe_all, dtype=np.float32)
                if drawdown_all is not None:
                    cache_arrays["drawdown"] = np.asarray(drawdown_all, dtype=np.float32)
                if calmar_all is not None:
                    cache_arrays["calmar"] = np.asarray(calmar_all, dtype=np.float32)
                if sortino_all is not None:
                    cache_arrays["sortino"] = np.asarray(sortino_all, dtype=np.float32)
                if omega_all is not None:
                    cache_arrays["omega"] = np.asarray(omega_all, dtype=np.float32)
                if volatility_all is not None:
                    cache_arrays["volatility"] = np.asarray(volatility_all, dtype=np.float32)
                if recovery_all is not None:
                    cache_arrays["recovery"] = np.asarray(recovery_all, dtype=np.float32)
                if overall_rob_all is not None:
                    cache_arrays["overall_robustness"] = np.asarray(overall_rob_all, dtype=np.float32)
                if self._write_scan_cache(cache_meta, cache_arrays):
                    scan_cache_status = 'built'
            except Exception:
                pass
            if self._write_selection_cache(load_strategy, max_configs, selected_order, raw_selected):
                selection_cache_status = 'built'

        # Compute Pareto front based on objectives (optimized)
        t_pareto0 = time.perf_counter()
        self._compute_pareto_front_fast()
        t_pareto = time.perf_counter() - t_pareto0

        t_total = time.perf_counter() - t_total0

        # Store stats for GUI display
        self.load_stats = {
            'total_parsed': total_parsed,
            'selected_configs': len(self.configs),
            'pareto_configs': sum(1 for c in self.configs if c.is_pareto),
            'scenarios': self.scenario_labels,
            'scoring_metrics': self.scoring_metrics,
            'load_strategy': load_strategy,
            'max_configs': max_configs,
            'scan_cache': scan_cache_status,
            'selection_cache': selection_cache_status,
            'checkpoint_blocks': checkpoint_blocks,
            'timings': {
                'total': t_total,
                'load_pareto_hashes': t_load_pareto_hashes,
                'parse_all_results': t_parse,
                'scan_all_results': t_scan,
                'parse_selected_configs': t_parse_selected,
                'select_top_configs': t_select,
                'compute_pareto_front': t_pareto,
            },
        }

        return True
    def _select_top_configs_by_strategy(self, all_configs: List[ConfigMetrics], 
                                        strategy: List[str], 
                                        max_count: int = 2000) -> List[ConfigMetrics]:
        """
        Select top configs based on multiple criteria
        
        Args:
            all_configs: List of all parsed configs
            strategy: List of selection criteria
            max_count: Maximum number of configs to keep
        
        Returns:
            Selected configs (deduplicated)
        """
        if len(all_configs) <= max_count:
            return all_configs
        
        primary_metric = self.scoring_metrics[0] if self.scoring_metrics else 'adg_w_usd'
        primary_goal = _scoring_goal_for_metric(self.scoring_goals, primary_metric)
        
        # Calculate how many configs per criterion
        configs_per_criterion = max_count // len(strategy) if strategy else max_count
        
        selected_configs = []  # Use list (ConfigMetrics is not hashable)
        selected_indices = set()  # Track indices to avoid duplicates
        
        for criterion in strategy:
            if criterion == 'coverage':
                positions = np.linspace(
                    0,
                    len(all_configs) - 1,
                    num=min(configs_per_criterion, len(all_configs)),
                    dtype=np.int64,
                )
                for position in positions.tolist():
                    config = all_configs[int(position)]
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)

            elif criterion == 'performance':
                # Sort by constraint_violation, then primary metric (Passivbot official)
                top = heapq.nsmallest(
                    configs_per_criterion,
                    all_configs,
                    key=lambda c: (
                        c.constraint_violation,
                        c.suite_metrics.get(primary_metric, float('inf') if primary_goal == 'min' else float('-inf')) if primary_goal == 'min' else -c.suite_metrics.get(primary_metric, float('-inf')),
                        c.config_index,
                    ),
                )
                for config in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
            
            elif criterion == 'robustness':
                # Sort by robustness score (low CV across scenarios)
                configs_with_robustness = [
                    (c, self.compute_overall_robustness(c)) for c in all_configs
                ]
                top = heapq.nsmallest(
                    configs_per_criterion,
                    configs_with_robustness,
                    key=lambda x: (-x[1], x[0].constraint_violation, x[0].config_index),
                )
                for config, _ in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
            
            elif criterion == 'sharpe':
                # Best Sharpe ratio
                top = heapq.nsmallest(
                    configs_per_criterion,
                    all_configs,
                    key=lambda c: (
                        c.constraint_violation,
                        -c.suite_metrics.get('sharpe_ratio_usd', float('-inf')),
                        c.config_index,
                    ),
                )
                for config in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
            
            elif criterion == 'drawdown':
                # Lowest positive drawdown is better.
                top = heapq.nsmallest(
                    configs_per_criterion,
                    all_configs,
                    key=lambda c: (
                        c.constraint_violation,
                        c.suite_metrics.get('drawdown_worst_usd', float('inf')),
                        c.config_index,
                    ),
                )
                for config in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
            
            elif criterion == 'calmar':
                # Best Calmar ratio
                top = heapq.nsmallest(
                    configs_per_criterion,
                    all_configs,
                    key=lambda c: (
                        c.constraint_violation,
                        -c.suite_metrics.get('calmar_ratio_usd', float('-inf')),
                        c.config_index,
                    ),
                )
                for config in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
            
            elif criterion == 'sortino':
                # Best Sortino ratio
                top = heapq.nsmallest(
                    configs_per_criterion,
                    all_configs,
                    key=lambda c: (
                        c.constraint_violation,
                        -c.suite_metrics.get('sortino_ratio_usd', float('-inf')),
                        c.config_index,
                    ),
                )
                for config in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
            
            elif criterion == 'omega':
                # Best Omega ratio
                top = heapq.nsmallest(
                    configs_per_criterion,
                    all_configs,
                    key=lambda c: (
                        c.constraint_violation,
                        -c.suite_metrics.get('omega_ratio_usd', float('-inf')),
                        c.config_index,
                    ),
                )
                for config in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
            
            elif criterion == 'volatility':
                # Lowest volatility (stable returns)
                top = heapq.nsmallest(
                    configs_per_criterion,
                    all_configs,
                    key=lambda c: (
                        c.constraint_violation,
                        c.suite_metrics.get('equity_volatility_usd', float('inf')),
                        c.config_index,
                    ),
                )
                for config in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
            
            elif criterion == 'recovery':
                # Fastest recovery from drawdowns
                top = heapq.nsmallest(
                    configs_per_criterion,
                    all_configs,
                    key=lambda c: (
                        c.constraint_violation,
                        c.suite_metrics.get('drawdown_recovery_hours_mean', float('inf')),
                        c.config_index,
                    ),
                )
                for config in top:
                    if config.config_index not in selected_indices:
                        selected_configs.append(config)
                        selected_indices.add(config.config_index)
        
        # If we still need more configs to reach max_count, fill with best by performance
        if len(selected_configs) < max_count:
            remaining = max_count - len(selected_configs)
            top = heapq.nsmallest(
                max_count,
                all_configs,
                key=lambda c: (
                    c.constraint_violation,
                    c.suite_metrics.get(primary_metric, float('inf') if primary_goal == 'min' else float('-inf')) if primary_goal == 'min' else -c.suite_metrics.get(primary_metric, float('-inf')),
                    c.config_index,
                ),
            )
            for config in top:
                if len(selected_configs) >= max_count:
                    break
                if config.config_index not in selected_indices:
                    selected_configs.append(config)
                    selected_indices.add(config.config_index)
        
        return selected_configs
    
    def get_view_slice(self, start_rank: int, end_rank: int) -> List[ConfigMetrics]:
        """
                Get configs in rank range.

                IMPORTANT:
                - This must be fast: it's used by the UI slider.
                - It must not recompute Pareto or mutate `is_pareto` flags.
                    Pareto membership is computed once when loading (based on objectives / pareto hashes).
        
        Args:
            start_rank: First rank to include (0-indexed)
            end_rank: Last rank to include (exclusive, like Python slicing)
        
        Returns:
            List of configs in range
        """
        # Use _full_configs if available (prevents corruption from repeated filtering)
        source_configs = getattr(self, '_full_configs', self.configs)
        
        # Get slice (already sorted by load strategy)
        start_idx = max(0, start_rank)
        end_idx = min(len(source_configs), end_rank)
        
        if start_idx >= end_idx:
            return []
        
        view_configs = source_configs[start_idx:end_idx]

        return view_configs
    
    def _compute_pareto_front_for_configs(self, configs: List[ConfigMetrics]):
        """
        Compute Pareto front for given config list (modifies is_pareto flag in-place)
        Uses efficient Skyline algorithm for large datasets
        
        Args:
            configs: List of configs to compute Pareto front for
        """
        if not configs:
            return
        
        if len(configs) == 1:
            configs[0].is_pareto = True
            return
        
        # Extract objectives (minimize all)
        objective_keys = sorted(configs[0].objectives.keys())
        objectives = np.array([[c.objectives[key] for key in objective_keys] for c in configs])
        n_points = len(configs)
        
        # EFFICIENT SKYLINE ALGORITHM for all dataset sizes
        # Sort by first objective (helps prune dominated points early)
        sorted_indices = np.argsort(objectives[:, 0])
        is_pareto = np.zeros(n_points, dtype=bool)
        
        # Process points in sorted order
        for idx in sorted_indices:
            # Check if current point is dominated by any already-found Pareto point
            is_dominated = False
            
            for pareto_idx in np.where(is_pareto)[0]:
                # Check if pareto_idx dominates idx
                # (all objectives better or equal, at least one strictly better)
                better_equal = np.all(objectives[pareto_idx] <= objectives[idx])
                strictly_better = np.any(objectives[pareto_idx] < objectives[idx])
                
                if better_equal and strictly_better:
                    is_dominated = True
                    break
            
            if not is_dominated:
                is_pareto[idx] = True
        
        # Mark Pareto configs
        for i, config in enumerate(configs):
            config.is_pareto = bool(is_pareto[i])
    
    def load_pareto_jsons_only(self) -> bool:
        """
        Fast load: Load only Pareto configs from pareto/*.json files
        This is much faster than loading all_results.bin for large optimizations.
        
        Returns:
            True if successful, False otherwise
        """
        self.last_error = None

        if self._is_legacy_results_format():
            self.last_error = "Old format not supported"
            return False

        if not os.path.exists(self.pareto_dir):
            self.last_error = f"Pareto directory not found: {self.pareto_dir}"
            return False
        
        t_total0 = time.perf_counter()

        # Reset state
        self.configs = []
        self.raw_configs_cache = {}
        self.pareto_configs_cache = {}

        # Find all JSON files in pareto directory
        self.scoring_metrics = []
        self.scoring_goals = {}
        self.scenario_labels = []
        self.optimize_bounds = {}
        self.optimize_limits = []
        self.backtest_scenarios = []
        json_pattern = os.path.join(self.pareto_dir, "*.json")
        json_files = sorted(glob.glob(json_pattern))
        
        if not json_files:
            self.last_error = f"No JSON files found in {self.pareto_dir}"
            return False
        
        # Parse each JSON file
        parsed_count = 0
        t_parse0 = time.perf_counter()
        for json_file in json_files:
            try:
                with open(json_file, 'r', encoding='utf-8') as f:
                    config_data = json.load(f)
                    
                    # Create ConfigMetrics from JSON
                    metrics = self._parse_json_config(config_data, parsed_count)
                    if metrics:
                        metrics.is_pareto = True  # All configs in pareto/ are Pareto-optimal
                        self.configs.append(metrics)
                        self.pareto_configs_cache[parsed_count] = config_data
                        parsed_count += 1
            except Exception as e:
                if parsed_count < 3:  # Show first 3 errors
                    _log(SERVICE, f'Error parsing {json_file}: {e}', level='ERROR',
                         meta={'traceback': traceback.format_exc()})
                continue

            t_parse = time.perf_counter() - t_parse0
        
        if parsed_count == 0:
            return False
        
        # Extract scenario labels and scoring metrics from first config
        # NOTE: Use optimize.scoring, not all suite_metrics, for consistency with all_results.bin mode
        if self.configs:
            first_config = self.configs[0]
            if first_config.scenario_metrics and not self.scenario_labels:
                self.scenario_labels = list(first_config.scenario_metrics.keys())
            # Only legacy results use file order as a scoring fallback. PB9 often
            # starts with backtest_completion_fraction, which is not a ranking.
            if self.optimize_version != 'v9' and not self.scoring_metrics and first_config.suite_metrics:
                self.scoring_metrics = list(first_config.suite_metrics.keys())[:3]
        
        t_total = time.perf_counter() - t_total0

        # Store stats
        self.load_stats = {
            'total_parsed': parsed_count,
            'selected_configs': parsed_count,
            'pareto_configs': parsed_count,  # All are Pareto
            'scenarios': self.scenario_labels,
            'scoring_metrics': self.scoring_metrics,
            'load_strategy': ['pareto_only'],
            'max_configs': parsed_count,
            'timings': {
                'total': t_total,
                'parse_pareto_jsons': t_parse,
                'pareto_json_files': len(json_files),
            },
        }
        
        return True
    
    def _compute_pareto_front_fast(self):
        """Compute Pareto front for the full loaded set.

        - Prefer feasible solutions (`constraint_violation` ~ 0).
        - Compute a true Pareto front using the objective vector stored in `metrics.objectives`.
        - Modern PB7 scoring goals are honored (`max` metrics are sign-flipped to minimization).
        """

        # Reset
        for c in self.configs:
            c.is_pareto = False

        if not self.configs:
            return

        eps_cv = 1e-12
        feasible = [c for c in self.configs if float(getattr(c, "constraint_violation", 0.0) or 0.0) <= eps_cv]
        candidates = feasible
        if not candidates:
            min_cv = min(float(getattr(c, "constraint_violation", 0.0) or 0.0) for c in self.configs)
            candidates = [c for c in self.configs if float(getattr(c, "constraint_violation", 0.0) or 0.0) <= min_cv + eps_cv]

        if not candidates:
            return

        # Determine objective keys
        first_obj = candidates[0].objectives if isinstance(getattr(candidates[0], "objectives", None), dict) else {}
        objective_keys = sorted(first_obj.keys())
        if not objective_keys:
            # No objectives available: best we can do is mark the feasible/min-cv group.
            for c in candidates:
                c.is_pareto = True
            return

        # Filter candidates to those with numeric objective values for all keys.
        valid: List[ConfigMetrics] = []
        obj_rows = []
        for c in candidates:
            o = c.objectives if isinstance(getattr(c, "objectives", None), dict) else {}
            row = []
            ok = True
            for k in objective_keys:
                try:
                    row.append(float(o[k]))
                except Exception:
                    ok = False
                    break
            if ok:
                valid.append(c)
                obj_rows.append(row)

        if not valid:
            for c in candidates:
                c.is_pareto = True
            return

        objective_signs = np.asarray([
            -1.0 if _scoring_goal_for_metric(self.scoring_goals, k, default='min') == 'max' else 1.0
            for k in objective_keys
        ], dtype=float)

        # 1D objective: Pareto front = best transformed objective value.
        if len(objective_keys) == 1:
            vals = [r[0] * float(objective_signs[0]) for r in obj_rows]
            best = min(vals)
            tol = 1e-12 if best == 0 else abs(best) * 1e-12
            for c, v in zip(valid, vals):
                if v <= best + tol:
                    c.is_pareto = True
            return

        objectives = np.asarray(obj_rows, dtype=float) * objective_signs
        n_points = len(valid)
        sorted_indices = np.argsort(objectives[:, 0])
        is_pareto = np.zeros(n_points, dtype=bool)

        # Maintain the current Pareto set explicitly and test dominance in vectorized form.
        # This avoids the Python-level nested loop over previously-marked Pareto indices.
        pareto_objs = np.empty((0, objectives.shape[1]), dtype=float)
        pareto_idxs = np.empty((0,), dtype=np.int32)

        for idx in sorted_indices:
            p = objectives[idx]

            if pareto_objs.shape[0]:
                dominates_p = np.all(pareto_objs <= p, axis=1) & np.any(pareto_objs < p, axis=1)
                if np.any(dominates_p):
                    continue

                dominated_by_p = np.all(p <= pareto_objs, axis=1) & np.any(p < pareto_objs, axis=1)
                if np.any(dominated_by_p):
                    is_pareto[pareto_idxs[dominated_by_p]] = False
                    keep = ~dominated_by_p
                    pareto_objs = pareto_objs[keep]
                    pareto_idxs = pareto_idxs[keep]

            pareto_objs = np.vstack([pareto_objs, p])
            pareto_idxs = np.append(pareto_idxs, np.int32(idx))
            is_pareto[idx] = True

        for i, config in enumerate(valid):
            config.is_pareto = bool(is_pareto[i])

    def _iter_binary_file(self, progress_callback=None, with_offsets: bool = False, raw_mode: bool = False) -> Iterator[Any]:
        """
        Stream msgpack objects from all_results.bin (handles multiple packed objects).
        Avoids loading the entire file into memory as a Python list.

        Args:
            progress_callback: Optional callback(current, total, message) for progress updates.
                               In this method, current/total are byte offsets.
        Yields:
            Each unpacked object (dict).
        """
        file_size = os.path.getsize(self.all_results_path)
        with open(self.all_results_path, 'rb') as f:
            unpacker = msgpack.Unpacker(f, raw=bool(raw_mode), strict_map_key=False, read_size=8 * 1024 * 1024)
            count = 0
            last_pos = unpacker.tell()
            current: Dict = {}
            for obj in unpacker:
                cur_pos = unpacker.tell()
                if self._diff_compressed_results and isinstance(obj, dict):
                    snapshot = count % _DIFF_SNAPSHOT_INTERVAL == 0
                    if self.optimize_version == 'v9':
                        snapshot = count == 0 or (b'result_version' if raw_mode else 'result_version') in obj
                    current = obj if snapshot else _apply_incremental_result_diff(current, obj)
                    obj = current
                count += 1
                if progress_callback and count % 100 == 0:
                    progress = (f.tell() / file_size) if file_size else 1.0
                    progress_callback(
                        f.tell(),
                        file_size,
                        f"Loading binary file: {count:,} configs ({progress*100:.0f}%)",
                    )
                if with_offsets:
                    yield last_pos, obj
                else:
                    yield obj
                last_pos = cur_pos
    
    def _load_binary_file(self, progress_callback=None) -> List[Dict]:
        """
        Load msgpack binary file (handles multiple packed objects)
        
        Args:
            progress_callback: Optional callback for progress updates
        """
        configs: List[Dict] = []

        # Get file size for final progress update
        file_size = os.path.getsize(self.all_results_path)

        for obj in self._iter_binary_file(progress_callback=progress_callback):
            configs.append(obj)

        if progress_callback:
            progress_callback(file_size, file_size, f"Loaded {len(configs)} configs from binary file")

        return configs
    
    def _load_pareto_hashes(self):
        """Load config hashes from pareto/*.json files"""
        if not os.path.exists(self.pareto_dir):
            return
        
        for filename in os.listdir(self.pareto_dir):
            if filename.endswith('.json'):
                config_hash = filename.replace('.json', '')
                self.pareto_hashes.add(config_hash)
    
    def _compute_config_hash(self, config_data: Dict) -> str:
        """
        Compute the PB7-compatible config hash used for pareto/<hash>.json filenames.

        PB7 persists Pareto entries by hashing the full entry with:
        json.dumps(entry, sort_keys=True) + sha256(...).hexdigest().
        The loader must reproduce that exact hash for all_results.bin rows so
        Pareto membership matches the JSON files on disk.
        """
        def _to_hashable(obj: Any) -> Any:
            if isinstance(obj, dict):
                return {str(key): _to_hashable(value) for key, value in obj.items()}
            if isinstance(obj, (list, tuple)):
                return [_to_hashable(value) for value in obj]
            if isinstance(obj, bytes):
                try:
                    return obj.decode('utf-8', errors='ignore')
                except Exception:
                    return ''
            try:
                if hasattr(obj, 'item') and callable(obj.item):
                    return _to_hashable(obj.item())
            except Exception:
                pass
            if isinstance(obj, (str, int, float, bool)) or obj is None:
                return obj
            return str(obj)

        try:
            normalized = _to_hashable(self._deep_decode_bytes(config_data))
            payload = json.dumps(normalized, sort_keys=True).encode('utf-8')
            return hashlib.sha256(payload).hexdigest()
        except Exception:
            if isinstance(config_data, dict):
                results_filename = config_data.get('results_filename') or config_data.get(b'results_filename')
                if isinstance(results_filename, bytes):
                    try:
                        results_filename = results_filename.decode('utf-8', errors='ignore')
                    except Exception:
                        results_filename = ''
                if isinstance(results_filename, str) and results_filename:
                    base = os.path.basename(results_filename)
                    if base and base != 'all_results.bin':
                        return base[:-5] if base.endswith('.json') else base
            return "config_unknown"

    def _deep_decode_bytes(self, obj: Any) -> Any:
        """Recursively decode bytes keys/values into str.

        Used only on-demand (e.g., ensure_details) to keep load fast.
        """
        if isinstance(obj, dict):
            out: Dict[Any, Any] = {}
            for k, v in obj.items():
                if isinstance(k, bytes):
                    try:
                        k = k.decode('utf-8', errors='ignore')
                    except Exception:
                        k = str(k)
                out[k] = self._deep_decode_bytes(v)
            return out
        if isinstance(obj, list):
            return [self._deep_decode_bytes(x) for x in obj]
        if isinstance(obj, tuple):
            return tuple(self._deep_decode_bytes(x) for x in obj)
        if isinstance(obj, bytes):
            try:
                return obj.decode('utf-8', errors='ignore')
            except Exception:
                return ''
        return obj

    def _parse_config_light_raw(
        self,
        idx: int,
        config_data: Dict,
        precomputed_overall_robustness: Optional[float] = None,
    ) -> ConfigMetrics:
        """Light parse for bytes-keyed msgpack objects (raw=True)."""
        if self.optimize_version == 'v9' or b'result_version' in config_data or b'config' in config_data:
            return self._parse_config_light(
                idx, self._deep_decode_bytes(config_data),
                precomputed_overall_robustness=precomputed_overall_robustness,
            )

        def _get(d: Any, k: bytes, default=None):
            if isinstance(d, dict):
                return d.get(k, default)
            return default

        metrics_block = _get(config_data, b'metrics', {}) or {}
        objectives_raw = _get(metrics_block, b'objectives', {}) or {}
        objectives: Dict[str, float] = {}
        if isinstance(objectives_raw, dict):
            for k, v in objectives_raw.items():
                if isinstance(k, bytes):
                    try:
                        k = k.decode('utf-8', errors='ignore')
                    except Exception:
                        k = str(k)
                try:
                    objectives[str(k)] = float(v or 0.0)
                except Exception:
                    objectives[str(k)] = 0.0

        try:
            constraint_violation = float(_get(metrics_block, b'constraint_violation', 0.0) or 0.0)
        except Exception:
            constraint_violation = 0.0

        if b'suite_metrics' in config_data:
            suite_metrics_block = _get(config_data, b'suite_metrics', {}) or {}
            metrics_dict = _get(suite_metrics_block, b'metrics')
            if not isinstance(metrics_dict, dict):
                aggregate = _get(suite_metrics_block, b'aggregate', {}) or {}
                stats = _get(aggregate, b'stats', {}) or {}
                aggregated = _get(aggregate, b'aggregated', {}) or {}
                if not isinstance(stats, dict):
                    stats = {}
                if not isinstance(aggregated, dict):
                    aggregated = {}
                metrics_dict = {}
                for metric_name in stats.keys() | aggregated.keys():
                    metric_stats = stats.get(metric_name, {}) or {}
                    value = aggregated.get(metric_name)
                    if value is None and isinstance(metric_stats, dict):
                        value = metric_stats.get(b'mean')
                    metrics_dict[metric_name] = {b'stats': metric_stats, b'aggregated': value}
            if not self.scenario_labels:
                raw_labels = _get(suite_metrics_block, b'scenario_labels') or _get(suite_metrics_block, b'scenarios', []) or []
                if isinstance(raw_labels, list):
                    self.scenario_labels = [
                        (x.decode('utf-8', errors='ignore') if isinstance(x, bytes) else str(x)) for x in raw_labels
                    ]
        else:
            metrics_dict = _get(metrics_block, b'stats', {}) or {}

        suite_metrics: Dict[str, float] = {}
        if isinstance(metrics_dict, dict):
            for metric_name, metric_data in metrics_dict.items():
                if isinstance(metric_name, bytes):
                    try:
                        metric_name = metric_name.decode('utf-8', errors='ignore')
                    except Exception:
                        metric_name = str(metric_name)
                if isinstance(metric_data, dict):
                    aggregated = metric_data.get(b'aggregated', metric_data.get(b'mean', 0.0))
                    if self.optimize_version == 'v9':
                        aggregated = _native_metric_value(metric_data)
                        if aggregated is None:
                            continue
                    try:
                        suite_metrics[str(metric_name)] = float(aggregated or 0.0)
                    except Exception:
                        suite_metrics[str(metric_name)] = 0.0
                else:
                    try:
                        suite_metrics[str(metric_name)] = float(metric_data or 0.0)
                    except Exception:
                        suite_metrics[str(metric_name)] = 0.0

        optimize_settings: Dict[str, Any] = {}
        opt = _get(config_data, b'optimize')
        if isinstance(opt, dict):
            scoring = opt.get(b'scoring', [])
            if isinstance(scoring, list):
                scoring = [self._deep_decode_bytes(x) for x in scoring]
            if not self.scoring_goals:
                self.scoring_goals = _extract_scoring_metric_goals(scoring or [])
            optimize_settings = {
                'scoring': _extract_scoring_metric_names(scoring) if scoring else [],
                'limits': opt.get(b'limits', []) or [],
                'iters': opt.get(b'iters', 0) or 0,
                'population_size': opt.get(b'population_size', 0) or 0,
                'pareto_max_size': opt.get(b'pareto_max_size', 0) or 0,
            }

        scenario_details = None
        backtest = _get(config_data, b'backtest')
        if isinstance(backtest, dict):
            if backtest.get(b'suite_enabled'):
                scenario_details = backtest.get(b'scenarios', []) or []
            else:
                suite = backtest.get(b'suite')
                if isinstance(suite, dict) and suite.get(b'enabled'):
                    scenario_details = suite.get(b'scenarios', []) or []

        config_hash = self._compute_config_hash(config_data)
        is_pareto = config_hash in self.pareto_hashes

        overall_robustness = float(precomputed_overall_robustness or 0.0)

        return ConfigMetrics(
            config_index=idx,
            config_hash=config_hash,
            objectives=objectives,
            constraint_violation=constraint_violation,
            suite_metrics=suite_metrics,
            scenario_metrics={},
            robustness_scores={},
            bot_params={},
            bounds=self.optimize_bounds,
            optimize_settings=optimize_settings,
            scenario_details=scenario_details,
            metric_stats={},
            is_pareto=is_pareto,
            overall_robustness=overall_robustness,
            details_loaded=False,
            bot_params_loaded=False,
        )
    
    def get_full_config(self, config_index: int) -> Optional[Dict]:
        """
        Get full config for a specific index
        
        Two modes:
        1. Fast mode (pareto JSONs only): Return the successfully parsed snapshot
        2. All results mode: Merge all_results.bin[index] with pareto JSON template
        
        Args:
            config_index: Index in self.configs list (0-based)
            
        Returns:
            Complete config dict with all sections (backtest, bot, optimize, live, etc.)
            or None if not found
        """
        # Check cache first
        if config_index in self.pareto_configs_cache:
            return self.pareto_configs_cache[config_index]

        try:
            if 'pareto_only' in self.load_stats.get('load_strategy', []):
                return None

            # Get sorted pareto JSON files
            pareto_files = sorted([f for f in os.listdir(self.pareto_dir) if f.endswith('.json')]) if os.path.isdir(self.pareto_dir) else []
            
            # Get config_data from cache (avoids re-reading entire file!)
            config_data = self.raw_configs_cache.get(config_index)
            if config_data:
                if isinstance(config_data, dict) and any(isinstance(k, bytes) for k in config_data.keys()):
                    config_data = self._deep_decode_bytes(config_data)
                if isinstance(config_data, dict):
                    if self.optimize_version == 'v9':
                        # The native converter needs this exact snapshot, including provenance.
                        self.pareto_configs_cache[config_index] = config_data
                        return config_data
                    if pareto_files:
                        template_file = os.path.join(self.pareto_dir, pareto_files[0])
                        with open(template_file, 'r', encoding='utf-8') as f:
                            merged_config = json.load(f)
                    else:
                        merged_config = {}
                    for key, value in config_data.items():
                        key_name = key.decode('utf-8', errors='ignore') if isinstance(key, bytes) else str(key)
                        merged_config[key_name] = value
                    full_config = merged_config

                # Cache and return
                self.pareto_configs_cache[config_index] = full_config
                return full_config
            
            return None
            
        except Exception as e:
            _log(SERVICE, f'Error loading full config for index {config_index}: {e}', level='ERROR',
                 meta={'traceback': traceback.format_exc()})
            return None

    def _parse_config_light(
        self,
        idx: int,
        config_data: Dict,
        precomputed_overall_robustness: Optional[float] = None,
        compute_overall_robustness: bool = True,
    ) -> ConfigMetrics:
        """Parse a config cheaply for fast initial UI rendering.

        Keeps:
        - objectives / constraint_violation
        - suite_metrics (aggregated)
        - overall_robustness scalar (computed from mean/std if present)

        Defers:
        - scenario_metrics
        - metric_stats
        - robustness_scores (per-metric)
        - bot_params
        """
        settings = self._result_settings(config_data)
        metrics_block = config_data.get('metrics', {}) or {}
        objectives = metrics_block.get('objectives', {}) or {}
        try:
            constraint_violation = float(metrics_block.get('constraint_violation', 0.0) or 0.0)
        except Exception:
            constraint_violation = 0.0

        if 'suite_metrics' in config_data:
            metrics_dict, labels = _suite_metrics_payload(config_data)
            if not self.scenario_labels:
                self.scenario_labels = labels
        else:
            metrics_dict = metrics_block.get('stats', {}) or {}

        if not self.scoring_metrics and 'optimize' in settings:
            optimize_config = settings.get('optimize', {}) or {}
            scoring = optimize_config.get('scoring', []) or []
            self.scoring_metrics = _extract_scoring_metric_names(scoring)
            self.scoring_goals = _extract_scoring_metric_goals(scoring)
            if not self.optimize_bounds:
                self.optimize_bounds = self._normalize_optimize_bounds(optimize_config.get('bounds', {}) or {})
                self.optimize_limits = optimize_config.get('limits', []) or []

        if not self.backtest_scenarios and 'backtest' in settings:
            backtest_config = settings.get('backtest', {}) or {}
            self.backtest_scenarios = _backtest_scenarios(backtest_config)

        suite_metrics: Dict[str, float] = {}
        if self.optimize_version == 'v9' and precomputed_overall_robustness is None:
            precomputed_overall_robustness = _native_overall_robustness(metrics_dict)
        do_robustness = bool(compute_overall_robustness) and precomputed_overall_robustness is None
        score_sum = 0.0
        score_n = 0

        for metric_name, metric_data in metrics_dict.items():
            if isinstance(metric_data, dict):
                aggregated = metric_data.get('aggregated', metric_data.get('mean', 0.0))
                if self.optimize_version == 'v9':
                    aggregated = _native_metric_value(metric_data)
                    if aggregated is None:
                        continue
                try:
                    suite_metrics[metric_name] = float(aggregated or 0.0)
                except Exception:
                    suite_metrics[metric_name] = 0.0

                if do_robustness:
                    if 'stats' in metric_data and isinstance(metric_data.get('stats'), dict):
                        stats = metric_data.get('stats', {}) or {}
                        mean = stats.get('mean', 0.0)
                        std = stats.get('std', 0.0)
                    else:
                        mean = metric_data.get('mean', 0.0)
                        std = metric_data.get('std', 0.0)

                    try:
                        mean_f = float(mean or 0.0)
                        std_f = float(std or 0.0)
                    except Exception:
                        mean_f = 0.0
                        std_f = 0.0

                    if abs(mean_f) > 1e-10:
                        cv = abs(std_f / mean_f)
                        score_sum += 1.0 / (1.0 + cv)
                    else:
                        score_sum += 1.0
                    score_n += 1
            else:
                # Non-dict format: treat as already-aggregated
                try:
                    suite_metrics[metric_name] = float(metric_data or 0.0)
                except Exception:
                    suite_metrics[metric_name] = 0.0

        if precomputed_overall_robustness is not None:
            overall_robustness = float(precomputed_overall_robustness)
        elif do_robustness:
            overall_robustness = (score_sum / score_n) if score_n else 0.0
        else:
            overall_robustness = 0.0

        optimize_settings: Dict[str, Any] = {}
        if 'optimize' in settings:
            opt = settings.get('optimize', {}) or {}
            optimize_settings = {
                'scoring': _extract_scoring_metric_names(opt.get('scoring', []) or []),
                'limits': opt.get('limits', []) or [],
                'iters': opt.get('iters', 0) or 0,
                'population_size': opt.get('population_size', 0) or 0,
                'pareto_max_size': opt.get('pareto_max_size', 0) or 0,
            }

        scenario_details = None
        if 'backtest' in settings:
            scenario_details = _backtest_scenarios(settings.get('backtest', {}) or {}) or None

        config_hash = self._compute_config_hash(config_data)
        is_pareto = config_hash in self.pareto_hashes

        return ConfigMetrics(
            config_index=idx,
            config_hash=config_hash,
            objectives=objectives,
            constraint_violation=constraint_violation,
            suite_metrics=suite_metrics,
            scenario_metrics={},
            robustness_scores={},
            bot_params={},
            bounds=self.optimize_bounds,
            optimize_settings=optimize_settings,
            scenario_details=scenario_details,
            metric_stats={},
            is_pareto=is_pareto,
            overall_robustness=float(overall_robustness),
            details_loaded=False,
            bot_params_loaded=False,
        )

    def ensure_bot_params(self, config: ConfigMetrics) -> None:
        """Populate bot params for a config (without parsing scenario details)."""
        if config.bot_params_loaded:
            return
        config_data = self.raw_configs_cache.get(config.config_index)
        if not isinstance(config_data, dict):
            return

        if self.optimize_version == 'v9' and b'config' in config_data:
            bot_config = config_data[b'config'].get(b'bot')
        elif 'config' in config_data:
            bot_config = self._result_settings(config_data).get('bot')
        else:
            bot_config = config_data.get('bot', config_data.get(b'bot'))
        config.bot_params = _flatten_bot_params(bot_config or {})
        config.bot_params_loaded = True

    def ensure_details(self, config: ConfigMetrics) -> None:
        """Populate scenario_metrics/metric_stats/robustness_scores (expensive)."""
        if config.details_loaded:
            return
        was_pareto = bool(getattr(config, 'is_pareto', False))
        config_data = self.raw_configs_cache.get(config.config_index)
        if not isinstance(config_data, dict):
            return

        # raw=True cache stores bytes keys/values; decode only when details are requested.
        if isinstance(config_data, dict) and any(isinstance(k, bytes) for k in config_data.keys()):
            config_data = self._deep_decode_bytes(config_data)
        full = self._parse_config(config.config_index, config_data)
        config.objectives = full.objectives
        config.constraint_violation = full.constraint_violation
        config.suite_metrics = full.suite_metrics
        config.scenario_metrics = full.scenario_metrics
        config.robustness_scores = full.robustness_scores
        config.bot_params = full.bot_params
        config.bot_params_loaded = True
        config.bounds = full.bounds
        config.optimize_settings = full.optimize_settings
        config.scenario_details = full.scenario_details
        config.metric_stats = full.metric_stats
        config.config_hash = full.config_hash
        # Preserve already-known Pareto membership from the initial load.
        # Some lazy full-detail parses do not reliably reconstruct the same
        # Pareto flag that the initial loader established from the persisted set.
        config.is_pareto = bool(full.is_pareto or was_pareto)
        config.overall_robustness = full.overall_robustness
        config.details_loaded = True
    
    def _parse_config(self, idx: int, config_data: Dict) -> ConfigMetrics:
        """Parse a single config from all_results.bin"""
        
        # Extract objectives
        settings = self._result_settings(config_data)
        metrics_block = config_data.get('metrics', {})
        objectives = metrics_block.get('objectives', {})
        constraint_violation = metrics_block.get('constraint_violation', 0.0)
        
        # Extract suite metrics - support both suite and non-suite formats
        # Suite format: {"suite_metrics": {"metrics": {...}}}
        # Non-suite format: {"metrics": {"stats": {...}, "objectives": {...}}}
        if 'suite_metrics' in config_data:
            metrics_dict, labels = _suite_metrics_payload(config_data)
            # Store scenario labels (first time only)
            if not self.scenario_labels:
                self.scenario_labels = labels
        else:
            # Non-suite format: metrics.stats contains the actual metrics
            metrics_block = config_data.get('metrics', {})
            metrics_dict = metrics_block.get('stats', {})
        
        # Extract scoring metrics from optimize config (first time only)
        if not self.scoring_metrics and 'optimize' in settings:
            optimize_config = settings['optimize']
            scoring = optimize_config.get('scoring', [])
            self.scoring_metrics = _extract_scoring_metric_names(scoring)
            self.scoring_goals = _extract_scoring_metric_goals(scoring)
            
            # Extract global optimize settings (first time only)
            if not self.optimize_bounds:
                self.optimize_bounds = self._normalize_optimize_bounds(optimize_config.get('bounds', {}) or {})
                self.optimize_limits = optimize_config.get('limits', [])
        
        # Extract backtest scenarios (first time only)
        if not self.backtest_scenarios and 'backtest' in settings:
            backtest_config = settings['backtest']
            self.backtest_scenarios = _backtest_scenarios(backtest_config)
        
        # Parse aggregated suite metrics
        suite_metrics = {}
        scenario_metrics = {}
        robustness_scores = {}
        metric_stats = {}
        
        for metric_name, metric_data in metrics_dict.items():
            if self.optimize_version == 'v9':
                aggregated = _native_metric_value(metric_data)
                if aggregated is None:
                    continue
                suite_metrics[metric_name] = aggregated
                if isinstance(metric_data, dict):
                    stats, score = _native_scenario_stats(metric_data)
                    metric_stats[metric_name] = stats
                    if score is not None:
                        robustness_scores[metric_name] = score
                    for label, value in (metric_data.get('scenarios') or {}).items():
                        if label != 'metric_status':
                            scenario_metrics.setdefault(label, {})[metric_name] = value
                continue
            if isinstance(metric_data, dict):
                # Try to get aggregated value, fallback to mean if not present
                aggregated = metric_data.get('aggregated', metric_data.get('mean', 0.0))
                try:
                    suite_metrics[metric_name] = float(aggregated or 0.0)
                except Exception:
                    suite_metrics[metric_name] = 0.0
                
                # Stats - either from nested 'stats' dict or direct dict values
                if 'stats' in metric_data:
                    stats = metric_data.get('stats', {})
                    std = stats.get('std', 0.0)
                    mean = stats.get('mean', 0.0)
                    min_val = stats.get('min', 0.0)
                    max_val = stats.get('max', 0.0)
                else:
                    # Direct format: {"mean": X, "std": Y, ...}
                    std = metric_data.get('std', 0.0)
                    mean = metric_data.get('mean', 0.0)
                    min_val = metric_data.get('min', 0.0)
                    max_val = metric_data.get('max', 0.0)
                
                # Store full stats
                metric_stats[metric_name] = {
                    'mean': mean,
                    'std': std,
                    'min': min_val,
                    'max': max_val
                }
                
                # Robustness score = 1 / CV (Coefficient of Variation)
                # Lower CV = more robust (consistent across scenarios)
                if abs(mean) > 1e-10:
                    cv = abs(std / mean)
                    robustness_scores[metric_name] = 1.0 / (1.0 + cv)  # Normalize to [0, 1]
                else:
                    robustness_scores[metric_name] = 1.0
                
                # Scenario-specific values
                scenarios = metric_data.get('scenarios', {})
                for scenario_label, scenario_value in scenarios.items():
                    if scenario_label not in scenario_metrics:
                        scenario_metrics[scenario_label] = {}
                    scenario_metrics[scenario_label][metric_name] = scenario_value
        
        # Extract bot parameters
        bot_params = _flatten_bot_params(settings.get('bot', {}))
        
        # Extract optimize settings for this config
        optimize_settings = {}
        if 'optimize' in settings:
            opt = settings['optimize']
            optimize_settings = {
                'scoring': _extract_scoring_metric_names(opt.get('scoring', [])),
                'limits': opt.get('limits', []),
                'iters': opt.get('iters', 0),
                'population_size': opt.get('population_size', 0),
                'pareto_max_size': opt.get('pareto_max_size', 0),
            }
        
        # Extract scenario details
        scenario_details = None
        if 'backtest' in settings:
            scenario_details = _backtest_scenarios(settings['backtest']) or None
        
        # Compute config hash
        config_hash = self._compute_config_hash(config_data)
        is_pareto = config_hash in self.pareto_hashes

        overall_robustness = float(np.mean(list(robustness_scores.values()))) if robustness_scores else 0.0
        
        return ConfigMetrics(
            config_index=idx,
            config_hash=config_hash,
            objectives=objectives,
            constraint_violation=constraint_violation,
            suite_metrics=suite_metrics,
            scenario_metrics=scenario_metrics,
            robustness_scores=robustness_scores,
            bot_params=bot_params,
            bounds=self.optimize_bounds,
            optimize_settings=optimize_settings,
            scenario_details=scenario_details,
            metric_stats=metric_stats,
            is_pareto=is_pareto,
            overall_robustness=overall_robustness,
            details_loaded=True,
            bot_params_loaded=True,
        )
    
    def _parse_json_config(self, config_data: Dict, idx: int) -> Optional[ConfigMetrics]:
        """
        Parse a single config from pareto/*.json file
        Similar to _parse_config but adapted for JSON format
        """
        try:
            self._result_settings(config_data)
            if self.optimize_version == 'v9':
                parsed = self._parse_config(idx, config_data)
                parsed.is_pareto = True
                return parsed
            # Extract objectives
            metrics_block = config_data.get('metrics', {})
            objectives = metrics_block.get('objectives', {})
            constraint_violation = metrics_block.get('constraint_violation', 0.0)
            
            # Extract suite metrics - support both suite and non-suite formats
            if 'suite_metrics' in config_data:
                metrics_dict, labels = _suite_metrics_payload(config_data)
                # Store scenario labels (first time only)
                if not self.scenario_labels:
                    self.scenario_labels = labels
            else:
                # Non-suite format
                metrics_dict = metrics_block.get('stats', {})
            
            # Extract scoring metrics (first time only)
            if not self.scoring_metrics and 'optimize' in config_data:
                optimize_config = config_data['optimize']
                scoring = optimize_config.get('scoring', [])
                self.scoring_metrics = _extract_scoring_metric_names(scoring)
                self.scoring_goals = _extract_scoring_metric_goals(scoring)
                
                # Extract global optimize settings
                if not self.optimize_bounds:
                    self.optimize_bounds = self._normalize_optimize_bounds(optimize_config.get('bounds', {}) or {})
                    self.optimize_limits = optimize_config.get('limits', [])
            
            # Extract backtest scenarios (first time only)
            if not self.backtest_scenarios and 'backtest' in config_data:
                backtest_config = config_data['backtest']
                self.backtest_scenarios = _backtest_scenarios(backtest_config)
            
            # Parse metrics (same logic as _parse_config)
            suite_metrics = {}
            scenario_metrics = {}
            robustness_scores = {}
            metric_stats = {}
            
            for metric_name, metric_data in metrics_dict.items():
                if isinstance(metric_data, dict):
                    aggregated = metric_data.get('aggregated', metric_data.get('mean', 0.0))
                    if self.optimize_version == 'v9':
                        aggregated = _native_metric_value(metric_data)
                        if aggregated is None:
                            continue
                    try:
                        suite_metrics[metric_name] = float(aggregated or 0.0)
                    except Exception:
                        suite_metrics[metric_name] = 0.0
                    
                    # Stats
                    if 'stats' in metric_data:
                        stats = metric_data.get('stats', {})
                        std = stats.get('std', 0.0)
                        mean = stats.get('mean', 0.0)
                        min_val = stats.get('min', 0.0)
                        max_val = stats.get('max', 0.0)
                    else:
                        # Fallback: use direct dict values
                        std = metric_data.get('std', 0.0)
                        mean = metric_data.get('mean', aggregated)
                        min_val = metric_data.get('min', aggregated)
                        max_val = metric_data.get('max', aggregated)
                    
                    metric_stats[metric_name] = {
                        'mean': mean,
                        'std': std,
                        'min': min_val,
                        'max': max_val
                    }
                    
                    # Robustness score: 1/(1+CV) normalized to [0,1]
                    # Higher score = more consistent across scenarios
                    if std > 0 and abs(mean) > 1e-10:
                        cv = abs(std / mean)
                        robustness_scores[metric_name] = 1.0 / (1.0 + cv)
                    else:
                        robustness_scores[metric_name] = 1.0  # Perfect consistency
                        robustness_scores[metric_name] = 1.0  # Perfect consistency
                    
                    # Scenario-specific metrics
                    scenarios = metric_data.get('scenarios', {})
                    for scenario_name, scenario_value in scenarios.items():
                        if scenario_name not in scenario_metrics:
                            scenario_metrics[scenario_name] = {}
                        scenario_metrics[scenario_name][metric_name] = scenario_value
                else:
                    # Simple value
                    try:
                        suite_metrics[metric_name] = float(metric_data or 0.0)
                    except Exception:
                        suite_metrics[metric_name] = 0.0
            
            # Extract bot parameters
            bot_params = _flatten_bot_params(config_data.get('bot', {}))
            
            # Extract optimize settings
            optimize_settings = {}
            if 'optimize' in config_data:
                opt = config_data['optimize']
                optimize_settings = {
                    'scoring': _extract_scoring_metric_names(opt.get('scoring', [])),
                    'limits': opt.get('limits', []),
                    'iters': opt.get('iters', 0),
                    'population_size': opt.get('population_size', 0),
                    'pareto_max_size': opt.get('pareto_max_size', 0),
                }
            
            # Extract scenario details
            scenario_details = None
            if 'backtest' in config_data:
                scenario_details = _backtest_scenarios(config_data['backtest']) or None
            
            # Compute config hash
            config_hash = self._compute_config_hash(config_data)

            overall_robustness = float(np.mean(list(robustness_scores.values()))) if robustness_scores else 0.0
            
            return ConfigMetrics(
                config_index=idx,
                config_hash=config_hash,
                objectives=objectives,
                constraint_violation=constraint_violation,
                suite_metrics=suite_metrics,
                scenario_metrics=scenario_metrics,
                robustness_scores=robustness_scores,
                bot_params=bot_params,
                bounds=self.optimize_bounds,
                optimize_settings=optimize_settings,
                scenario_details=scenario_details,
                metric_stats=metric_stats,
                is_pareto=True,  # All JSON configs are Pareto
                overall_robustness=overall_robustness,
                details_loaded=True,
                bot_params_loaded=True,
            )
        
        except Exception as e:
            _log(SERVICE, f'Error parsing JSON config at index {idx}: {e}', level='ERROR',
                 meta={'traceback': traceback.format_exc()})
            return None
    
    def get_pareto_configs(self) -> List[ConfigMetrics]:
        """Get only Pareto-optimal configs"""
        return [c for c in self.configs if c.is_pareto]
    
    def get_all_configs(self) -> List[ConfigMetrics]:
        """Get all configs"""
        return self.configs
    
    def get_config_by_index(self, config_index: int) -> Optional[ConfigMetrics]:
        """Get a config by its config_index"""
        return next((c for c in self.configs if c.config_index == config_index), None)
    
    def to_dataframe(self, pareto_only: bool = False) -> "pd.DataFrame":
        """
        Convert configs to pandas DataFrame for easy analysis
        
        Args:
            pareto_only: If True, only return Pareto configs
        
        Returns:
            DataFrame with all metrics and parameters
        """
        import pandas as pd

        configs = self.get_pareto_configs() if pareto_only else self.get_all_configs()
        
        if not configs:
            return pd.DataFrame()
        
        rows = []
        for config in configs:
            # Export should include rich fields; keep this lazy to speed up initial load.
            if not config.details_loaded:
                self.ensure_details(config)
            row = {
                'config_index': config.config_index,
                'config_hash': config.config_hash,
                'is_pareto': config.is_pareto,
                'constraint_violation': config.constraint_violation,
            }
            
            # Add objectives
            for key, value in config.objectives.items():
                row[f'obj_{key}'] = value
            
            # Add suite metrics
            row.update(config.suite_metrics)
            
            # Add robustness scores
            for metric, score in config.robustness_scores.items():
                row[f'robust_{metric}'] = score
            
            # Add bot parameters (flatten nested dicts like forager_score_weights)
            if not config.bot_params_loaded or not config.bot_params:
                self.ensure_bot_params(config)
            for k, v in config.bot_params.items():
                if isinstance(v, dict):
                    for sub_k, sub_v in v.items():
                        row[f'{k}_{sub_k}'] = sub_v
                else:
                    row[k] = v
            
            # Add scenario-specific metrics (optional)
            for scenario, metrics in config.scenario_metrics.items():
                for metric, value in metrics.items():
                    row[f'scenario_{scenario}_{metric}'] = value
            
            rows.append(row)
        
        return pd.DataFrame(rows)
    
    def get_metric_summary(self, metric_name: str) -> Dict[str, float]:
        """
        Get summary statistics for a specific metric across all configs
        
        Args:
            metric_name: Name of the metric
        
        Returns:
            Dict with min, max, mean, std, median
        """
        values = [c.suite_metrics.get(metric_name, 0.0) for c in self.configs]
        values = [v for v in values if v is not None]
        
        if not values:
            return {}
        
        return {
            'min': float(np.min(values)),
            'max': float(np.max(values)),
            'mean': float(np.mean(values)),
            'std': float(np.std(values)),
            'median': float(np.median(values)),
            'count': len(values)
        }
    
    def get_top_configs(self, metric_name: str, n: int = 10, 
                       ascending: bool = False, pareto_only: bool = False) -> List[ConfigMetrics]:
        """
        Get top N configs sorted by a specific metric
        
        Args:
            metric_name: Metric to sort by
            n: Number of configs to return
            ascending: If True, sort ascending (lower is better)
            pareto_only: If True, only consider Pareto configs
        
        Returns:
            List of top N configs
        """
        configs = self.get_pareto_configs() if pareto_only else self.get_all_configs()
        
        # Sort by metric
        sorted_configs = sorted(
            configs,
            key=lambda c: c.suite_metrics.get(metric_name, float('inf') if ascending else float('-inf')),
            reverse=not ascending
        )
        
        return sorted_configs[:n]
    
    def compute_overall_robustness(self, config: ConfigMetrics) -> float:
        """
        Compute overall robustness score for a config
        Average of all individual robustness scores
        
        Args:
            config: ConfigMetrics instance
        
        Returns:
            Overall robustness score [0, 1] (higher is more robust)
        """
        if getattr(self, 'optimize_version', '') == 'v9' and len(self.scenario_labels or []) < 2:
            return 0.0
        if config.robustness_scores:
            scores = list(config.robustness_scores.values())
            return float(np.mean(scores))
        return float(getattr(config, 'overall_robustness', 0.0) or 0.0)
    
    def find_similar_configs(self, reference_config: ConfigMetrics, 
                            n: int = 5, 
                            param_subset: Optional[List[str]] = None) -> List[Tuple[ConfigMetrics, float]]:
        """
        Find configs similar to a reference config based on parameter distance
        
        Args:
            reference_config: Reference config to compare against
            n: Number of similar configs to return
            param_subset: Optional list of parameters to consider (default: all)
        
        Returns:
            List of (config, distance) tuples, sorted by distance
        """
        if param_subset is None:
            param_subset = list(reference_config.bot_params.keys())
        
        distances = []
        for config in self.configs:
            if config.config_index == reference_config.config_index:
                continue
            
            # Compute euclidean distance in parameter space
            dist = 0.0
            for param in param_subset:
                ref_val = reference_config.bot_params.get(param, 0.0)
                cfg_val = config.bot_params.get(param, 0.0)
                if not isinstance(ref_val, (int, float)) or not isinstance(cfg_val, (int, float)):
                    continue
                dist += (ref_val - cfg_val) ** 2
            
            dist = np.sqrt(dist)
            distances.append((config, dist))
        
        # Sort by distance and return top N
        distances.sort(key=lambda x: x[1])
        return distances[:n]
    
    def get_parameters_at_bounds(self, tolerance: float = 0.05, top_n: int = 10) -> Dict[str, Dict]:
        """
        Find parameters that are at or near bounds limits in TOP performing configs
        
        Args:
            tolerance: How close to bounds (0.05 = within 5% of limit)
            top_n: Only check top N configs by composite score (default: 10)
        
        Returns:
            Dict with 'at_lower', 'at_upper' dicts containing param info
            Example: {'at_lower': {'param_name': {'value': 0.01, 'bound': 0.01}}, ...}
        """
        at_lower = {}
        at_upper = {}
        within_range = []
        
        # Get top N Pareto configs by composite score (performance × robustness)
        pareto_configs = self.get_pareto_configs()
        if not pareto_configs:
            return {'at_lower': {}, 'at_upper': {}, 'within_range': []}
        
        # Sort by goal-aware composite score
        primary_metric = self.scoring_metrics[0] if self.scoring_metrics else 'adg_w_usd'
        primary_goal = _scoring_goal_for_metric(self.scoring_goals, primary_metric)
        primary_values = []
        for c in pareto_configs:
            try:
                primary_values.append(float(c.suite_metrics.get(primary_metric)))
            except Exception:
                continue
        primary_min = min(primary_values) if primary_values else 0.0
        primary_max = max(primary_values) if primary_values else 0.0
        primary_span = primary_max - primary_min

        def _primary_score(config: ConfigMetrics) -> float:
            try:
                value = float(config.suite_metrics.get(primary_metric))
            except Exception:
                return 0.0
            if abs(primary_span) <= 1e-12:
                return 1.0
            score = (value - primary_min) / primary_span
            if primary_goal == 'min':
                score = 1.0 - score
            return max(0.0, min(1.0, score))

        scored_configs = [
            (c, _primary_score(c) * (1.0 if getattr(self, 'optimize_version', '') == 'v9'
                                     and len(self.scenario_labels or []) < 2
                                     else self.compute_overall_robustness(c)))
            for c in pareto_configs
        ]
        scored_configs.sort(key=lambda x: x[1], reverse=True)
        
        # Take only top N
        top_configs = [c for c, score in scored_configs[:top_n]]

        def _bounds_to_pair(v):
            """Return (lower, upper) as floats for various bounds formats.

            PB7 optimize bounds may be stored as:
            - [lower, upper]
            - [lower, upper, step]
            - (lower, upper)
            - {'lower': x, 'upper': y} / {'min': x, 'max': y}
            """
            if v is None:
                return None
            if isinstance(v, dict):
                for lo_key, hi_key in (("lower", "upper"), ("min", "max"), ("lo", "hi")):
                    if lo_key in v and hi_key in v:
                        try:
                            return float(v[lo_key]), float(v[hi_key])
                        except Exception:
                            return None
                if "bounds" in v:
                    return _bounds_to_pair(v.get("bounds"))
                return None
            if isinstance(v, (list, tuple)):
                if len(v) < 2:
                    return None
                # Common PB7 format: [lower, upper, step]
                try:
                    return float(v[0]), float(v[1])
                except Exception:
                    return None
            return None

        # Parameter analysis requires bot params
        for cfg in top_configs:
            self.ensure_bot_params(cfg)
        
        # Check if long/short are enabled by looking at key parameters
        long_np = _bounds_to_pair(self.optimize_bounds.get('long_n_positions')) or (0.0, 0.0)
        long_twel = _bounds_to_pair(self.optimize_bounds.get('long_total_wallet_exposure_limit')) or (0.0, 0.0)
        short_np = _bounds_to_pair(self.optimize_bounds.get('short_n_positions')) or (0.0, 0.0)
        short_twel = _bounds_to_pair(self.optimize_bounds.get('short_total_wallet_exposure_limit')) or (0.0, 0.0)
        long_enabled = (long_np[1] > 0) or (long_twel[1] > 0)
        short_enabled = (short_np[1] > 0) or (short_twel[1] > 0)
        
        for param_name, bounds in self.optimize_bounds.items():
            pair = _bounds_to_pair(bounds)
            if not pair:
                continue
            lower, upper = pair
            if lower > upper:
                lower, upper = upper, lower
            # Skip disabled side (long/short)
            if param_name.startswith('long_') and not long_enabled:
                continue
            if param_name.startswith('short_') and not short_enabled:
                continue
            
            # Skip parameters where bounds are both 0 (disabled)
            if lower == 0 and upper == 0:
                continue
            
            param_range = upper - lower
            
            # Skip if range is too small (essentially disabled)
            if param_range < 1e-10:
                continue
            
            threshold_lower = lower + (param_range * tolerance)
            threshold_upper = upper - (param_range * tolerance)
            
            # Check TOP configs only
            values = [v for c in top_configs for v in [c.bot_params.get(param_name)] if isinstance(v, (int, float))]
            
            if not values:
                continue
            
            min_val = min(values)
            max_val = max(values)
            
            if min_val <= threshold_lower:
                at_lower[param_name] = {'value': min_val, 'bound': lower}
            elif max_val >= threshold_upper:
                at_upper[param_name] = {'value': max_val, 'bound': upper}
            else:
                within_range.append(param_name)
        
        return {
            'at_lower': at_lower,
            'at_upper': at_upper,
            'within_range': within_range
        }
    
    def get_special_metrics(self) -> Dict[str, List[str]]:
        """
        Categorize metrics by type for easier visualization
        
        Returns:
            Dict with categorized metric lists
        """
        all_metrics = list(self.configs[0].suite_metrics.keys()) if self.configs else []
        
        categories = {
            'performance': [],
            'risk': [],
            'quality': [],
            'activity': [],
            'risk_adjusted': []
        }
        
        for metric in all_metrics:
            metric_lower = metric.lower()
            
            # Performance metrics
            if any(x in metric_lower for x in ['adg', 'gain', 'profit']):
                categories['performance'].append(metric)
            
            # Risk metrics
            elif any(x in metric_lower for x in ['drawdown', 'loss', 'shortfall', 'equity_balance_diff_neg']):
                categories['risk'].append(metric)
            
            # Quality metrics (equity curve quality)
            elif any(x in metric_lower for x in ['choppiness', 'jerkiness', 'exponential_fit']):
                categories['quality'].append(metric)
            
            # Activity metrics
            elif any(x in metric_lower for x in ['position', 'volume', 'held', 'recovery_hours']):
                categories['activity'].append(metric)
            
            # Risk-adjusted metrics
            elif any(x in metric_lower for x in ['sharpe', 'sortino', 'calmar', 'omega', 'sterling']):
                categories['risk_adjusted'].append(metric)
        
        return categories
    
    def compute_trading_style(self, config: ConfigMetrics) -> str:
        """
        Classify config into trading style based on activity metrics
        
        Args:
            config: ConfigMetrics instance
        
        Returns:
            Style label: "Sniper", "Scalper", "Balanced", "Idle"
        """
        if getattr(self, 'optimize_version', '') == 'v9':
            return "Activity classification unavailable"
        positions_per_day = config.suite_metrics.get('positions_held_per_day', 0)
        holding_hours_mean = config.suite_metrics.get('position_held_hours_mean', 0)
        volume_pct = config.suite_metrics.get('volume_pct_per_day_avg', 0)
        
        # Classification logic
        if positions_per_day < 0.5 and holding_hours_mean > 20:
            return "🎯 Sniper (Low frequency, long holds)"
        elif positions_per_day > 2 and holding_hours_mean < 5:
            return "⚡ Scalper (High frequency, quick trades)"
        elif volume_pct < 0.2:
            return "💤 Idle (Very low activity)"
        else:
            return "⚖️ Balanced (Moderate trading)"
    
    def compute_risk_profile_score(self, config: ConfigMetrics) -> Dict[str, float]:
        """
        Compute multi-dimensional risk profile
        
        Args:
            config: ConfigMetrics instance
        
        Returns:
            Dict with risk scores [0-10] for different dimensions
        """
        if getattr(self, 'optimize_version', '') == 'v9':
            names = (
                'drawdown_max_fraction_strategy_equity',
                'ulcer_index_fraction_strategy_equity',
                'pain_index_fraction_strategy_equity',
                'peak_recovery_max_days_strategy_equity',
                'volatility_annual_fraction_strategy_equity',
                'gross_exposure_max_ratio_strategy_equity',
                'loss_profit_ratio',
            )
            return {name: float(config.suite_metrics[name]) for name in names
                    if isinstance(config.suite_metrics.get(name), (int, float))
                    and math.isfinite(config.suite_metrics[name])}
        # Extract key risk metrics (normalize to 0-10 scale)
        dd = config.suite_metrics.get('drawdown_worst_usd', 0)
        choppiness = config.suite_metrics.get('equity_choppiness_usd', 0)
        jerkiness = config.suite_metrics.get('equity_jerkiness_usd', 0)
        shortfall = config.suite_metrics.get('expected_shortfall_1pct_usd', 0)
        loss_profit = config.suite_metrics.get('loss_profit_ratio', 0)
        
        # Normalize (lower risk = higher score)
        dd_score = max(0, 10 - (dd / 0.01))  # 0.1 DD = score 0
        chop_score = max(0, 10 - choppiness)
        jerk_score = max(0, 10 - (jerkiness / 0.001))
        shortfall_score = max(0, 10 - (shortfall / 0.01))
        lpr_score = max(0, 10 - (loss_profit / 0.05))
        
        return {
            'drawdown': min(10, dd_score),
            'choppiness': min(10, chop_score),
            'jerkiness': min(10, jerk_score),
            'tail_risk': min(10, shortfall_score),
            'loss_magnitude': min(10, lpr_score),
            'overall': np.mean([dd_score, chop_score, jerk_score, shortfall_score, lpr_score])
        }
