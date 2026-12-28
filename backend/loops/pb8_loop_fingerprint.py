"""Content-bound Loop dataset comparison and bounded, non-secret diagnostics."""
from __future__ import annotations

import hashlib
import json
import os
import stat

SERVICE = 'PB8Loop'


class FingerprintUnavailable(ValueError):
    """An unavailable input is not proof that the reviewed input changed."""

    def __init__(self, code, message, *, diagnostic=None):
        """Keep a machine-readable, retryable failure separate from changed input."""
        super().__init__(message)
        self.code = code
        self.diagnostic = diagnostic or {}


def planning_failure(exc, stage):
    """Describe failed input admission without exposing arbitrary exception/config contents."""
    from setup.vast_gpu_benchmark.prepare import MarketResolutionError
    message = str(exc)
    issue, advice = 'input_planning_failed', 'Check the native data plan and local Market Data inputs.'
    if message.startswith('Missing Market Data mapping for '):
        issue, advice = 'mapping_missing', 'Required exchange mappings are missing from Market Data.'
    elif message.startswith(('Invalid mapping for ', 'Expected a market mapping list for ')):
        issue, advice = 'mapping_invalid', 'Required exchange mappings are invalid in Market Data.'
    elif ': no local OHLCV files for ' in message:
        issue, advice = 'history_missing', 'Download the required training and warmup history in Market Data.'
    elif message.startswith('BTC reference:'):
        issue, advice = 'btc_reference_missing', 'This data plan requires mapped BTC reference history.'
    elif message.startswith(('Missing or ambiguous ', 'Invalid market symbol mapping:')) or ': Missing or ambiguous mapped perpetual data for ' in message:
        issue, advice = 'market_unresolved', 'Required trading markets could not be resolved from Market Data mappings.'
    diagnostic = {'stage': stage, 'issue': issue}
    if isinstance(exc, MarketResolutionError):
        diagnostic['markets'] = exc.markets
        advice += ' ' + exc.summary
    return FingerprintUnavailable('input_unavailable',
        f'PB9 training data could not be verified ({stage}: {issue}). {advice}', diagnostic=diagnostic)


def file_identity(value):
    """Detect replacements and in-place edits even with a restored mtime."""
    return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def open_candles(path):
    """Open only regular final-component files and never retain a descriptor."""
    if path.is_symlink():
        raise OSError('Symlink candle input is not allowed')
    source = os.fdopen(os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0)
                              | getattr(os, 'O_NONBLOCK', 0)), 'rb')
    if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
        source.close()
        raise OSError('Candle input is not a regular file')
    return source


def native_ranges(plan):
    """Reuse the export integrity contract, including shared preloads and warmup."""
    from backend.vast.vast_scenarios import scenario_plan
    from backend.vast.vast_history import integrity_requirements
    contexts, _sources, errors = scenario_plan(plan)
    if errors:
        raise ValueError('Native training windows could not be resolved')
    windows = integrity_requirements(plan, contexts, warmup_minutes=[plan['warmup_minutes']])
    # Native export plans include the base preload as well as patched scenarios.
    # Retain it even when the integrity groups select active scenario windows.
    import copy
    base = copy.deepcopy(plan)
    base['backtest'].update(suite_enabled=False, scenarios=[])
    windows.extend(integrity_requirements(base, scenario_plan(base)[0], warmup_minutes=[plan['warmup_minutes']]))
    return windows


def candle_digest(path, ranges, expected_identity=None):
    """Hash actual structured candle values in inclusive, native preload windows."""
    import numpy as np
    if path.suffix != '.npz':
        # Unknown/legacy encodings retain the conservative whole-file boundary.
        with open_candles(path) as source:
            return hashlib.file_digest(source, 'sha256').hexdigest(), 'whole_file'
    import zipfile
    with open_candles(path) as source:
        identity = file_identity(os.fstat(source.fileno()))
        if expected_identity is not None and identity != expected_identity:
            raise ValueError('Candle file changed before value verification')
        with zipfile.ZipFile(source) as archive:
            if sum(item.file_size for item in archive.infolist()) > 256 * 1024 * 1024:
                raise ValueError('Daily candle archive exceeds the fingerprint limit')
        source.seek(0)
        with np.load(source, allow_pickle=False) as archive:
            candles = archive['candles']
        if file_identity(os.fstat(source.fileno())) != identity:
            raise ValueError('Candle file changed during value verification')
    if candles.ndim != 1 or not candles.dtype.names or 'ts' not in candles.dtype.names:
        raise ValueError('Daily candle timestamp structure is unavailable')
    stamps = candles['ts']
    if stamps.dtype.kind not in 'iu' or len(stamps) > 1440:
        raise ValueError('Invalid daily candle timestamps')
    selected = np.zeros(len(candles), dtype=bool)
    for start, end in ranges:
        selected |= (stamps >= start) & (stamps <= end)
    candles = candles[selected]
    order = np.argsort(candles['ts'], kind='stable')
    candles = candles[order]
    if not len(candles):
        return None, 'native_window_values'
    if len(candles) > 1 and np.any(np.diff(candles['ts']) <= 0):
        raise ValueError('Duplicate daily candle timestamps')
    signature = hashlib.sha256()
    signature.update(json.dumps([len(candles), sorted(candles.dtype.names)],
                                separators=(',', ':')).encode('utf-8') + b'\0')
    for name in sorted(candles.dtype.names):
        values = candles[name]
        if values.ndim != 1 or values.dtype.kind not in 'iuf':
            raise ValueError('Unsupported candle field')
        # Canonical encoding excludes ZIP headers/compression and dtype padding.
        canonical = values.astype('<i8' if name == 'ts' else '<f8')
        if not np.all(np.isfinite(canonical)):
            raise ValueError('Nonfinite training candle value')
        signature.update(name.encode('utf-8') + b'\0')
        signature.update(canonical.tobytes())
    return signature.hexdigest(), 'native_window_values'


def comparable(actual, expected):
    """Upgrade older signatures only with their original, independent proof."""
    if actual.get('pb8') != expected.get('pb8') or actual.get('data_status') != expected.get('data_status'):
        return False
    version = expected.get('data_signature_version', 1)
    value = (actual.get('data') if version >= 3 else
             actual.get('legacy_data', actual.get('data')) if version == 2 else
             actual.get('metadata_data', actual.get('data')))
    return value == expected.get('data')


def difference(expected, actual, *, operation=None):
    """Retain exact fingerprints and a bounded file delta without absolute paths."""
    def public(value):
        """Keep complete aggregate evidence; per-file diagnostics are bounded separately."""
        return {key: value.get(key) for key in ('pb8', 'runtime', 'data', 'data_status',
                'data_signature_version', 'metadata_data', 'legacy_data')}
    before = {item['path']: item for item in expected.get('files', [])}
    after = {item['path']: item for item in actual.get('files', [])}
    known = isinstance(expected.get('files'), list) and isinstance(actual.get('files'), list)
    field = 'sha256' if expected.get('data_signature_version', 1) >= 3 else 'raw_sha256'
    changed = [name for name in sorted(before.keys() | after.keys())
               if name not in before or name not in after or before[name].get(field) != after[name].get(field)]
    if not known:
        changed = []
    version_changed = expected.get('pb8') != actual.get('pb8')
    return {'code': 'runtime_changed' if version_changed else 'input_data_changed',
            'operation': operation, 'expected': public(expected), 'actual': public(actual),
            'file_evidence_available': known, 'changed_file_count': len(changed) if known else None,
            'changed_files': [{'path': name, 'expected': before.get(name), 'actual': after.get(name)}
                              for name in changed[:100]], 'files_truncated': len(changed) > 100}
