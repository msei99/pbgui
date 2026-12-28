"""Resolve authoritative first-candle metadata locally for isolated PB8/PB9 workers."""

import gzip
import hashlib
import json
import math
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
import time

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log
from backend.core.pbgui_purefunc import pb8dir, pb8venv, load_ini_snapshot
from backend.core.secure_files import atomic_write_private_text, read_regular_file_nofollow
from backend.vast.vast_jobs import PROJECT
from backend.vast.vast_provider import VastError

from backend.vast.vast_exchanges import SUPPORTED_EXCHANGES, quote_currency

SERVICE = 'VastRunner'
CACHE_VERSION = 2  # Resolver format shared by the pinned PB8 and PB9 workers.
CACHE_FILES = (
    'first_ohlcv_timestamps_unified.json',
    'first_ohlcv_timestamps_unified_exchange_specific.json',
    'first_ohlcv_timestamps_unified_exchange_specific_symbols.json',
)


def required_markets(manifest, mapping_root):
    """Resolve exactly the exported datasets through PBGui's market mappings."""
    datasets = set()
    for item in manifest['files']:
        name = item['path']
        if not isinstance(name, str):
            raise VastError('Invalid input manifest path', 422)
        if not name.startswith('ohlcv/'):
            continue
        parts = name.split('/')
        if (len(parts) != 5 or parts[1] not in SUPPORTED_EXCHANGES or parts[2] != '1m'
                or any(part in ('', '.', '..') or '\\' in part or any(ord(c) < 32 for c in part) for part in parts)):
            raise VastError('Invalid OHLCV dataset path', 422)
        datasets.add((parts[1], parts[3]))
    if not datasets:
        raise VastError('No OHLCV datasets available for inception metadata', 422)
    result = {}
    for exchange in sorted({ex for ex, _ in datasets}):
        path = Path(mapping_root) / exchange / 'mapping.json'
        if not path.resolve().is_relative_to(Path(mapping_root).resolve()):
            raise VastError('Invalid market mapping path', 422)
        if not path.is_file():
            raise VastError('Missing market mapping for ' + exchange, 422)
        try:
            rows = json.loads(path.read_text())
        except (ValueError, OSError):
            raise VastError('Invalid market mapping for ' + exchange, 422) from None
        if not isinstance(rows, list):
            raise VastError('Invalid market mapping for ' + exchange, 422)
        selected = {}
        for _, dataset in sorted(pair for pair in datasets if pair[0] == exchange):
            matches = [row for row in rows if isinstance(row, dict)
                       and row.get('quote') == quote_currency(exchange) and row.get('swap') is True and row.get('linear') is True
                       and isinstance(row.get('ccxt_symbol'), str)
                       and row['ccxt_symbol'].replace('/', '_') == dataset]
            if len(matches) != 1 or not isinstance(matches[0].get('coin'), str) or not matches[0]['coin']:
                raise VastError('Missing or ambiguous inception mapping: ' + exchange + '/' + dataset, 422)
            row = matches[0]
            if (not re.fullmatch(r'[A-Za-z0-9_:.+-]+', row['coin'])
                    or not re.fullmatch(r'[A-Za-z0-9_:.+/-]+', row['ccxt_symbol'])):
                raise VastError('Invalid inception market identifier', 422)
            if row['coin'] in selected and selected[row['coin']] != row['ccxt_symbol']:
                raise VastError('Ambiguous inception coin mapping', 422)
            selected[row['coin']] = row['ccxt_symbol']
        result[exchange] = selected
    return result


def _runtime_paths(runtime):
    """Select only the requested generation, without a PB9-to-PB8 fallback."""
    if runtime == 'pb8':
        configured, interpreter = pb8dir(), pb8venv()
    elif runtime == 'pb9':
        snapshot = load_ini_snapshot()
        configured = snapshot.get('main', 'pb9dir') if snapshot.has_option('main', 'pb9dir') else ''
        interpreter = snapshot.get('main', 'pb9venv') if snapshot.has_option('main', 'pb9venv') else ''
    else:
        raise VastError('Unsupported first-candle runtime', 422)
    if not configured or not str(configured).strip():
        raise VastError(f'Local {runtime.upper()} runtime is unavailable for first-candle preparation', 422)
    source = Path(configured).expanduser()
    if not source.is_absolute() or not source.is_dir():
        raise VastError(f'Local {runtime.upper()} source directory is unavailable', 422)
    return source.resolve() / 'caches', interpreter


def _read_cache(root, runtime, *, allow_missing=False):
    """Read verified cache data; incomplete first builds are unresolved, never proof."""
    def read(name):
        try:
            return read_regular_file_nofollow(root / name, root)
        except FileNotFoundError:
            if not allow_missing or (root / name).is_symlink():
                raise
            return None
    try:
        raw_version = read('first_ohlcv_timestamps_unified.version')
        version = int(raw_version.strip()) if raw_version is not None else None
        if version is not None and version != CACHE_VERSION:
            raise ValueError('incompatible version')
        values = []
        for name in CACHE_FILES[1:]:
            raw = read(name)
            value = json.loads(raw) if raw is not None else None
            if value is not None and (not isinstance(value, dict)
                                      or any(not isinstance(row, dict) for row in value.values())):
                raise ValueError('invalid structure')
            # An explicit JSON null is not an absent file.
            if raw is not None and value is None:
                raise ValueError('invalid structure')
            values.append(value)
        if version is None or any(value is None for value in values):
            return {}, {}
        return tuple(values)
    except (OSError, RuntimeError, ValueError, TypeError):
        raise VastError(f'Local {runtime.upper()} first-candle cache is missing, invalid or incompatible', 422) from None


def _inception_snapshot(markets, specific, symbols):
    """Validate exact market identities and expose only the requested pairs."""
    selected_specific, selected_symbols = {}, {}
    for exchange, coins in markets.items():
        identifier = 'binanceusdm' if exchange == 'binance' else exchange
        for coin, symbol in coins.items():
            timestamp = specific.get(coin, {}).get(identifier) if isinstance(specific.get(coin), dict) else None
            cached_symbol = symbols.get(coin, {}).get(identifier) if isinstance(symbols.get(coin), dict) else None
            if (type(timestamp) not in (int, float) or not math.isfinite(timestamp)
                    or not 1262304000000 < timestamp <= time.time() * 1000 or cached_symbol != symbol):
                raise VastError(
                    f'Local first-candle cache is missing or outdated for {exchange}/{coin}; prepare it before renting',
                    422,
                )
            selected_specific.setdefault(coin, {})[identifier] = timestamp
            selected_symbols.setdefault(coin, {})[identifier] = symbol
    if not selected_specific:
        raise VastError('No local first-candle metadata for the exported markets', 422)
    unified = {coin: min(values.values()) for coin, values in selected_specific.items()}
    return {'version': CACHE_VERSION, 'files': dict(zip(CACHE_FILES, (unified, selected_specific, selected_symbols)))}


def load_local_inception(markets, *, runtime='pb8'):
    """Build a complete resolver-v2 snapshot without network access or cache creation."""
    root, _ = _runtime_paths(runtime)
    if not root.is_dir():
        raise VastError(f'Local {runtime.upper()} first-candle cache is missing', 422)
    with advisory_file_lock(root / 'first_ohlcv_timestamps_unified'):
        specific, symbols = _read_cache(root, runtime)
        return _inception_snapshot(markets, specific, symbols)


def ensure_local_inception(markets, *, runtime='pb8'):
    """Resolve absent metadata with the selected native resolver before any rental."""
    root, interpreter = _runtime_paths(runtime)
    with advisory_file_lock(root / 'first_ohlcv_timestamps_unified'):
        specific, symbols = _read_cache(root, runtime, allow_missing=True)
    missing = {}
    for exchange, coins in markets.items():
        identifier = 'binanceusdm' if exchange == 'binance' else exchange
        for coin, symbol in coins.items():
            cached = specific.get(coin, {})
            cached_symbols = symbols.get(coin, {})
            timestamp = cached.get(identifier) if isinstance(cached, dict) else None
            cached_symbol = cached_symbols.get(identifier) if isinstance(cached_symbols, dict) else None
            if (type(timestamp) not in (int, float) or not math.isfinite(timestamp)
                    or not 1262304000000 < timestamp <= time.time() * 1000 or cached_symbol != symbol):
                missing.setdefault(exchange, {})[coin] = symbol
    if not missing:
        return _inception_snapshot(markets, specific, symbols)
    if not interpreter:
        raise VastError(f'Local {runtime.upper()} interpreter is unavailable for first-candle preparation', 422)

    helper = Path(__file__).resolve().parents[2] / 'setup/vast_gpu_benchmark/resolve_local_inception.py'
    try:
        # subprocess.run kills and reaps the direct child on timeout/abort.
        # Its TemporaryDirectory cannot run a finalizer after SIGKILL, so the
        # parent owns the enclosing directory until the child has been reaped.
        with tempfile.TemporaryDirectory(prefix='pbgui-vast-inception-owner-') as temporary_root:
            completed = subprocess.run(
                [str(Path(interpreter).expanduser().absolute()), '-I', str(helper)],
                input=json.dumps({'repo_dir': str(root.parent), 'runtime': runtime, 'markets': missing, 'temporary_root': temporary_root}),
                cwd=str(root.parent), text=True, capture_output=True, timeout=300, check=False,
            )
        if completed.returncode or len(completed.stdout) > 1024 * 1024:
            raise ValueError('Native resolver failed')
        resolved = json.loads(completed.stdout)
    except (OSError, subprocess.TimeoutExpired, ValueError, TypeError):
        human_log(SERVICE, 'Local first-candle resolver failed before Vast rental', level='ERROR')
        raise VastError(f'Could not prepare local {runtime.upper()} first-candle metadata; no Vast rental started', 422) from None

    for exchange, coins in missing.items():
        for coin, symbol in coins.items():
            venue_result = resolved.get(exchange) if isinstance(resolved, dict) else None
            item = venue_result.get(coin) if isinstance(venue_result, dict) else None
            timestamp = item.get('timestamp') if isinstance(item, dict) else None
            if (not isinstance(item, dict) or item.get('symbol') != symbol
                    or type(timestamp) not in (int, float) or not math.isfinite(timestamp)
                    or not 1262304000000 < timestamp <= time.time() * 1000):
                raise VastError(f'{runtime.upper()} could not resolve a matching first candle for {exchange}/{coin}; no Vast rental started', 422)

    with advisory_file_lock(root / 'first_ohlcv_timestamps_unified'):
        # Network work stays outside the lock. Re-read to retain concurrent additions.
        specific, symbols = _read_cache(root, runtime, allow_missing=True)
        for exchange, coins in missing.items():
            identifier = 'binanceusdm' if exchange == 'binance' else exchange
            for coin in coins:
                specific.setdefault(coin, {})[identifier] = resolved[exchange][coin]['timestamp']
                symbols.setdefault(coin, {})[identifier] = resolved[exchange][coin]['symbol']
        result = _inception_snapshot(markets, specific, symbols)
        unified = {}
        for coin, venues in specific.items():
            valid = [stamp for venue, stamp in venues.items()
                     if type(stamp) in (int, float) and math.isfinite(stamp)
                     and 1262304000000 < stamp <= time.time() * 1000
                     and isinstance(symbols.get(coin, {}).get(venue), str)]
            if valid:
                unified[coin] = min(valid)
        try:
            payloads = [(name, json.dumps(value, indent=4, sort_keys=True, allow_nan=False) + '\n')
                        for name, value in zip(CACHE_FILES, (unified, specific, symbols))]
            # Invalidate the previous commit marker before replacing multiple files.
            # An interrupted publication must not leave a mixed cache marked valid.
            (root / 'first_ohlcv_timestamps_unified.version').unlink(missing_ok=True)
            for name, payload in payloads:
                atomic_write_private_text(root / name, payload)
            atomic_write_private_text(root / 'first_ohlcv_timestamps_unified.version', str(CACHE_VERSION))
        except (OSError, RuntimeError, ValueError, TypeError):
            raise VastError(f'Local {runtime.upper()} first-candle cache could not be published; no Vast rental started', 409) from None
        return result



def stage_inception(connection):
    """Install complete first-timestamp caches before starting any optimizer process."""
    try:
        manifest = connection.store.read(connection.identifier, 'input/manifest.json')
        snapshot = (manifest.get('metadata_snapshot') or {}).get('inception')
        if snapshot is None:  # Keep already running legacy jobs recoverable.
            markets = required_markets(manifest, PROJECT / 'data/coindata')
            runtime = connection.store.read(connection.identifier).get('runtime', 'pb8')
            snapshot = load_local_inception(markets, **({'runtime': runtime} if runtime != 'pb8' else {}))
    except Exception as exc:
        human_log(SERVICE, 'Local first-candle metadata preparation failed; optimizer was not started',
                  level='ERROR', meta={'error_type': type(exc).__name__})
        if isinstance(exc, VastError):
            raise
        raise VastError('Local first-candle metadata could not be prepared on PBGui; optimizer was not started') from None
    payload = json.dumps(snapshot, allow_nan=False).encode()
    if len(payload) > 8 * 1024**2:
        raise VastError('Inception metadata exceeds transfer limit', 422)
    helper = (Path(__file__).resolve().parents[2] / 'setup/vast_gpu_benchmark/inception_cache.py').read_text()
    checksum = hashlib.sha256(payload).hexdigest()
    with tempfile.TemporaryFile() as stream:
        stream.write(gzip.compress(payload))
        stream.seek(0)
        connection.command('/usr/local/bin/python -c ' + shlex.quote(helper)
                           + ' ' + shlex.quote(connection.remote_root) + ' ' + checksum,
                           stdin=stream, timeout=60)
    human_log(SERVICE, 'Local first-candle metadata installed for ' + str(len(snapshot['files'][CACHE_FILES[0]]))
              + ' coins; remote inception lookups are no longer needed', level='INFO')
