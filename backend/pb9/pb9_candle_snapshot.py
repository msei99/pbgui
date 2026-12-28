"""Job-owned immutable candle views for native PB9 preparation on Linux."""
from __future__ import annotations

from contextlib import contextmanager
from functools import wraps
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import time

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory_tree, read_regular_file_nofollow

SERVICE = "PB9CandleSnapshot"
DATA = Path(__file__).resolve().parents[2] / "data"
_DAY = re.compile(r"\d{4}-\d{2}-\d{2}\.np[yz]")
_KEY = re.compile(r"[0-9a-f]{64}")


def _digest(value):
    """Stable local identity, independent of scan order."""
    return hashlib.sha256(repr(value).encode()).hexdigest()


def _private(parent, path):
    """Keep cache directories under their private owner."""
    return ensure_private_directory_tree(parent, path)


def _versions(folder):
    """Only operate on our generated directories, never follow directory links."""
    for path in folder.iterdir():
        if _KEY.fullmatch(path.name) and not path.is_symlink() and path.is_dir():
            yield path


def _lease(path, exclusive=False):
    """Kernel releases the lease even when the detached owner is killed."""
    import fcntl
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, (fcntl.LOCK_EX | fcntl.LOCK_NB) if exclusive else fcntl.LOCK_SH)
        return fd
    except BaseException:
        os.close(fd)
        raise


def _live_versions(root):
    """Remove released or abandoned views under the publication lock."""
    live = set()
    for view in _versions(root / 'views'):
        try:
            fd = _lease(view, exclusive=True)
        except BlockingIOError:
            entries = json.loads(read_regular_file_nofollow(view / 'members.json', view))
            live.update(tuple(pair) for pair in entries)
        else:
            os.close(fd)
            shutil.rmtree(view)
    return live


def _reap(root, *, startup=False):
    """Keep live views and one warm version per symbol."""
    live = _live_versions(root)
    for pool in _versions(root / 'symbols'):
        current = pool / 'current'
        keep = read_regular_file_nofollow(current, pool).decode() if current.exists() else ''
        if keep and not _KEY.fullmatch(keep):
            raise ValueError('Invalid PB9 snapshot generation')
        removed = False
        retained = []
        for version in _versions(pool):
            if version.name == keep or (pool.name, version.name) in live:
                retained.append(version)
            else:
                shutil.rmtree(version)
                removed = True
        objects = pool / 'objects'
        if objects.is_symlink():
            raise ValueError('Invalid PB9 snapshot storage')
        if (removed or startup or (pool / 'dirty').exists()) and objects.is_dir():
            stage = pool / 'building'
            if stage.exists():
                shutil.rmtree(stage)
            (objects / '.copy').unlink(missing_ok=True)
            used = set()
            for version in retained:
                used.update(json.loads(read_regular_file_nofollow(version / 'files.json', version)).values())
            for obj in objects.iterdir():
                if _KEY.fullmatch(obj.name) and obj.name not in used:
                    obj.unlink()
            (pool / 'dirty').unlink(missing_ok=True)


def cleanup(data=DATA):
    """Recover dead owners on startup without touching still running jobs."""
    root = data / 'pb9_candle_views'
    if not root.exists():
        return
    _private(data, root)
    with advisory_file_lock(root / '.lock'):
        for name in ('views', 'symbols'):
            _private(root, root / name)
        _reap(root, startup=True)


def cleanup_after_stop(data):
    """An inaccessible cache must not prevent publishing the actual job exit."""
    try:
        cleanup(data)
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        human_log(SERVICE, f'Cleanup after stop failed: {type(exc).__name__}', level='ERROR')


def _stamp(info):
    """Catch replacement and in-place writes even if size and mtime are restored."""
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _scan(folder):
    """Index only PB9 candle files and reject links to unrelated data."""
    rows = {}
    with os.scandir(folder) as files:
        for entry in files:
            if _DAY.fullmatch(entry.name):
                info = entry.stat(follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode):
                    raise ValueError('Invalid candle source file')
                rows[entry.name] = _stamp(info)
    return rows


def _copy(source, target, expected, conflict):
    """Publish an independent inode. Linking raw files would alter PB9 ctime checks."""
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    temp = target.with_name('.copy')
    try:
        if _stamp(os.fstat(fd)) != expected:
            raise conflict('Candle changed before snapshot')
        with os.fdopen(fd, 'rb', closefd=False) as stream, temp.open('xb') as output:
            os.fchmod(output.fileno(), 0o600)
            shutil.copyfileobj(stream, output)
        if _stamp(os.fstat(fd)) != expected or temp.stat().st_size != expected[2]:
            raise conflict('Candle changed during snapshot')
        os.replace(temp, target)
    finally:
        os.close(fd)
        temp.unlink(missing_ok=True)


def _generation(root, relative, source, rows, conflict, live):
    """Reuse every unchanged daily object, including across overlapping versions."""
    pool = _private(root, root / 'symbols' / _digest(str(relative)))
    version = pool / _digest(sorted(rows.items()))
    current = pool / 'current'
    old = read_regular_file_nofollow(current, pool).decode() if current.exists() else ''
    if old and not _KEY.fullmatch(old):
        raise ValueError('Invalid PB9 snapshot generation')
    if version.is_symlink():
        raise ValueError('Invalid candle view')
    if not version.exists():
        objects = _private(pool, pool / 'objects')
        (objects / '.copy').unlink(missing_ok=True)
        atomic_write_private_text(pool / 'dirty', '1')
        stage = pool / 'building'
        if stage.exists():
            shutil.rmtree(stage)
        # A released version has no observers. Reuse its directory and replace
        # just the changed dates. A concurrent reader always gets a separate tree.
        prior = {}
        shared = (pool.name, old) in live
        if old and (pool / old).is_dir():
            if (pool / old).is_symlink():
                raise ValueError('Invalid prior candle generation')
            prior = json.loads(read_regular_file_nofollow(pool / old / 'files.json', pool / old))
            if not all(_DAY.fullmatch(name) for name in prior):
                raise ValueError('Invalid snapshot manifest')
        files = {name: _digest((name, stamp)) for name, stamp in rows.items()}
        required = sum(rows[name][2] for name, key in files.items() if prior.get(name) != key)
        if required and shutil.disk_usage(pool).free < required + (1 << 30):
            raise OSError('Insufficient free space for PB9 candle snapshot')
        for name, key in files.items():
            if prior.get(name) == key:
                continue
            target = objects / key
            if target.is_symlink():
                raise ValueError('Invalid candle object')
            if not target.exists():
                _copy(source / name, target, rows[name], conflict)
        if prior and not shared:
            os.replace(pool / old, stage)
        else:
            _private(pool, stage)
        if not shared:
            for name, key in prior.items():
                if files.get(name) != key:
                    (stage / name).unlink()
        # Link the relative directory entries, never the candle inodes. PB9
        # fingerprints the target's ctime, so live readers see no changes.
        flags = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY
        out_fd = os.open(stage, flags)
        try:
            in_fd = os.open(pool / old, flags) if shared else None
            try:
                for name, key in files.items():
                    if prior.get(name) != key:
                        os.symlink('../objects/' + key, name, dir_fd=out_fd)
                    elif shared:
                        os.link(name, name, src_dir_fd=in_fd, dst_dir_fd=out_fd, follow_symlinks=False)
            finally:
                if in_fd is not None:
                    os.close(in_fd)
        finally:
            os.close(out_fd)
        atomic_write_private_text(stage / 'files.json', json.dumps(files, indent=4))
        os.replace(stage, version)
    if old != version.name:
        atomic_write_private_text(current, version.name)
    return version


@contextmanager
def snapshot(data, directories, conflict):
    """Pin a deterministic source path until native preparation releases it."""
    base = (data / 'ohlcv').resolve(strict=True)
    root = _private(data, data / 'pb9_candle_views')
    fd = None
    try:
        with advisory_file_lock(root / '.lock'):
            views = _private(root, root / 'views')
            _private(root, root / 'symbols')
            live = _live_versions(root)
            members = {}
            for relative in sorted(set(directories)):
                if (relative.is_absolute() or '..' in relative.parts or len(relative.parts) < 3
                        or relative.parts[1] != '1m' or any(ord(c) < 32 for c in str(relative))):
                    raise ValueError('Invalid PB9 candle path')
                source = (base / relative).resolve()
                if not source.is_relative_to(base):
                    raise ValueError('External candle directory')
                if not source.is_dir():
                    continue
                try:
                    rows = _scan(source)
                    if rows:
                        members[relative] = _generation(root, relative, source, rows, conflict, live)
                except FileNotFoundError as exc:
                    raise conflict('Candle replaced during snapshot') from exc
            # A symbol can have both coin and slash-separated names. Never
            # descend through a previously created directory link.
            if any(parent in members for name in members for parent in name.parents):
                raise ValueError('Overlapping candle source directories')
            keys = [(p.parent.name, p.name) for p in members.values()]
            view = views / _digest(keys)
            if view.is_symlink():
                raise ValueError('Invalid PB9 source view')
            if not view.exists():
                _private(views, view)
                for relative, version in members.items():
                    _private(view, (view / relative).parent)
                    (view / relative).symlink_to(version, target_is_directory=True)
                atomic_write_private_text(view / 'members.json', json.dumps(keys, indent=4))
            fd = _lease(view)
        yield view
    finally:
        if fd is not None:
            os.close(fd)
        with advisory_file_lock(root / '.lock'):
            _reap(root)


def _directories(native, config, exchange):
    """Mirror PB9's native symbol selection including fallback BTC pricing."""
    from external_ohlcv_source import source_directory_candidates
    identities = list(native._cache_market_identities(config, exchange))
    for venue in {venue for venue, _, _ in identities} | {'binance'}:
        try:
            symbol = native.coin_to_symbol('BTC', venue, verbose=False)
        except native.MarketIdentifierResolutionError:
            symbol = None
        identities.append((venue, 'BTC', symbol))
    return {Path(venue) / '1m' / name for venue, coin, symbol in identities
            for name in source_directory_candidates(coin, symbol)}


@contextmanager
def prepared_source(native, config, exchange):
    """Substitute only the PBGui source during preparation, never in saved configs."""
    bt = config.get('backtest', {})
    source = bt.get('ohlcv_source_dir')
    if (not source or bt.get('hlcvs_data_dir') or os.name != 'posix'
            or not hasattr(native, '_cache_market_identities')
            or Path(source).resolve() != (DATA / 'ohlcv').resolve()):
        yield
        return
    names = _directories(native, config, exchange)
    started = time.monotonic()
    with snapshot(DATA, names, native.ExternalSourceChangedError) as view:
        human_log(SERVICE, f'Pinned PB9 candles in {time.monotonic()-started:.3f}s', level='INFO')
        bt['ohlcv_source_dir'] = str(view)
        try:
            yield
        finally:
            bt['ohlcv_source_dir'] = source


async def run_optimizer(optimizer):
    """Cover both the direct optimizer import and native suite imports in this runner."""
    import sys
    native = sys.modules.get('backtest')
    prepare = getattr(native, 'prepare_hlcvs_mss', None)
    if not prepare or not hasattr(native, 'ExternalSourceChangedError'):
        return await optimizer.main()

    @wraps(prepare)
    async def pinned(config, exchange, *args, **kwargs):
        """Keep the source lease through awaited preparation."""
        from copy import deepcopy
        working = deepcopy(config)
        with prepared_source(native, working, exchange):
            result = await prepare(working, exchange, *args, **kwargs)
        config.clear()
        config.update(working)
        return result

    direct = getattr(optimizer, 'prepare_hlcvs_mss', None)
    native.prepare_hlcvs_mss = pinned
    if direct is prepare:
        optimizer.prepare_hlcvs_mss = pinned
    try:
        return await optimizer.main()
    finally:
        native.prepare_hlcvs_mss = prepare
        if direct is prepare:
            optimizer.prepare_hlcvs_mss = direct
