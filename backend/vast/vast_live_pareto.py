"""Read-only PB9 Pareto deltas over the owned SSH connection, independent of archives."""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import tempfile
import time

from backend.core.secure_files import read_regular_file_nofollow
from backend.vast.vast_jobs import job_id, write_json
from backend.vast.vast_provider import VastError
from backend.vast.vast_snapshot import bounded_lock, snapshot

SERVICE = 'VastRunner'
# Queue reserves three decimal GB of egress per job. Keep the entire two-GiB
# archive allowance available for normal backups and the final result.
LIVE_LIMIT = 3_000_000_000 - 2 * 1024**3
MAX_RESPONSE = 64 * 1024**2
MAX_FILE = 8 * 1024**2
MAX_FRONT = 2 * 1024**3
NAME = re.compile(r'[a-f0-9]{24}\.json')

# No worker-side files, shell paths, or extensions. Hash exact bytes, not just
# names. A changing front invalidates the stream before the commit marker.
_READER = r"""
import gzip, hashlib, json, os, pathlib, re, sys
req = json.load(sys.stdin)
root = pathlib.Path(req['root'])
folder = root/'output'/'optimize_results'/req['run']/'pareto'
if not folder.is_dir() or folder.resolve() != folder or not folder.is_relative_to(root):
    raise ValueError('Invalid Pareto directory')
def inventory():
    result = {}
    for path in folder.glob('*.json'):
        if not re.fullmatch('[a-f0-9]{24}[.]json', path.name) or path.is_symlink() or not path.is_file():
            raise ValueError('Invalid Pareto file')
        st = path.stat()
        result[path.name] = (st.st_ino, st.st_size, st.st_mtime_ns)
    return result
before = inventory()
if not 0 < len(before) <= 100000 or sum(x[1] for x in before.values()) > req['max_front']:
    raise ValueError('Invalid Pareto inventory')
with gzip.GzipFile(fileobj=sys.stdout.buffer, mode='wb', compresslevel=3) as out:
    for name in sorted(before):
        if not 0 < before[name][1] <= req['max_file']:
            raise ValueError('Invalid Pareto size')
        with os.fdopen(os.open(folder/name, os.O_RDONLY | os.O_NOFOLLOW), 'rb') as f:
            data = f.read(req['max_file'] + 1)
        if len(data) != before[name][1]:
            raise ValueError('Changed Pareto size')
        digest = hashlib.sha256(data).hexdigest()
        changed = req['known'].get(name) != digest
        out.write(json.dumps([name, digest, len(data) if changed else 0]).encode() + b'\n')
        if changed:
            out.write(data)
    if before != inventory():
        raise ValueError('Pareto inventory changed')
    out.write(b'END\n')
"""


def eligible(row):
    """Only a live native job with an existing owned publication can use a delta."""
    return (row.get('runtime') == 'pb9' and row.get('status') == 'running'
            and row.get('downloaded_bytes', 0) >= 1024**3
            and row.get('result_partial') is True and bool(row.get('result_path'))
            and not row.get('final_collected') and not row.get('collection_incomplete')
            and 0 <= row.get('live_pareto_bytes', 0) < LIVE_LIMIT)


def _read_delta(raw, known, stage, check):
    """Verify the complete membership and every changed JSON before publication."""
    seen, changed, total = {}, [], 0
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
        while True:
            line = stream.readline(256)
            if line == b'END\n':
                if not seen or stream.read(1):
                    raise ValueError('Incomplete Pareto inventory')
                return seen, changed
            if not line.endswith(b'\n') or len(seen) >= 100000:
                raise ValueError('Invalid Pareto frame')
            name, digest, size = json.loads(line)
            if (not isinstance(name, str) or not NAME.fullmatch(name) or name in seen
                    or not isinstance(digest, str) or not re.fullmatch('[a-f0-9]{64}', digest)
                    or type(size) is not int or not 0 <= size <= MAX_FILE):
                raise ValueError('Invalid Pareto entry')
            if len(seen) % 32 == 0:
                check()
            seen[name] = digest
            if not size:
                if known.get(name) != digest:
                    raise ValueError('Unverified Pareto reference')
                continue
            total += size
            if total > MAX_FRONT:
                raise ValueError('Pareto transfer too large')
            data = stream.read(size)
            if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
                raise ValueError('Invalid Pareto checksum')
            record = json.loads(data)
            if (not isinstance(record, dict) or not isinstance(record.get('config'), dict)
                    or not isinstance(record.get('metrics'), dict)):
                raise ValueError('Invalid PB9 Pareto record')
            path = stage / 'pareto' / name
            path.write_bytes(data)
            path.chmod(0o600)
            changed.append(path)


def _prepare_cache(stage, target, seen, changed, check):
    """Rebuild exact membership for offline recovery before replacing either view."""
    cache = stage / 'cache'
    folder = cache / 'optimize_results' / target.name.rsplit('_vast_', 1)[0] / 'pareto'
    folder.mkdir(parents=True, mode=0o700)
    entries, total = [], 0
    names = {path.name for path in changed}
    for index, (name, digest) in enumerate(seen.items()):
        if index % 32 == 0:
            check()
        path = folder / name
        if name in names:
            os.link(stage / 'pareto' / name, path)
        else:
            data = read_regular_file_nofollow(target / 'pareto' / name, target, max_bytes=MAX_FILE)
            if hashlib.sha256(data).hexdigest() != digest:
                raise VastError('Local Pareto content changed during sync', 409)
            path.write_bytes(data)
            path.chmod(0o600)
        size = path.stat().st_size
        total += size
        if total > MAX_FRONT:
            raise VastError('Live Pareto front exceeds the size bound', 409)
        entries.append(dict(path=path.relative_to(cache).as_posix(), bytes=size, sha256=digest))
    write_json(cache / 'manifest.json', {'files': entries})
    return cache


def sync(connection, check):
    """Update one published front under the same locks as Stop and final collection."""
    from backend.vast.vast_transfer import _publish_result_batch, _result_metadata
    store, identifier = connection.store, job_id(connection.identifier)
    directory = store.directory(identifier)
    with snapshot(store, identifier, check=check):
        row = store.read(identifier)
        if not eligible(row) or (row.get('lease_id') or identifier) != connection.lease_id:
            raise VastError('Live Pareto collection is no longer available', 409)
        root = Path(store.read(identifier, 'intent.json')['results_root'])
        target = Path(row['result_path'])
        suffix = '_vast_' + identifier[:12]
        run = target.name.removesuffix(suffix)
        if (not root.is_absolute() or root.name != 'optimize_results' or root.is_symlink()
                or target.parent != root or target.name != run + suffix
                or not re.fullmatch('[a-zA-Z0-9_-]+', run)
                or target.is_symlink() or (target / 'pareto').is_symlink()):
            raise VastError('Invalid live result destination', 409)
        marker = target / '.pbgui_vast.json'
        previous = read_regular_file_nofollow(marker, root, max_bytes=1024**2)
        provenance = json.loads(previous)
        if provenance.get('job_id') != identifier or provenance.get('partial') is not True:
            raise VastError('Live Pareto ownership changed', 409)
        known = {}
        for path in (target / 'pareto').glob('*.json'):
            if not NAME.fullmatch(path.name) or len(known) >= 100000:
                raise VastError('Unexpected PB9 Pareto filename', 409)
            if len(known) % 32 == 0:
                check()
            data = read_regular_file_nofollow(path, root, max_bytes=MAX_FILE)
            known[path.name] = hashlib.sha256(data).hexdigest()
        used = row.get('live_pareto_bytes', 0)
        limit = min(MAX_RESPONSE, LIVE_LIMIT - used)
        with tempfile.TemporaryFile() as request:
            request.write(json.dumps(dict(root=connection.remote_root, run=run, known=known,
                                          max_file=MAX_FILE, max_front=MAX_FRONT)).encode())
            request.seek(0)
            raw = connection.command('/usr/local/bin/python -I -B -c ' + shlex.quote(_READER),
                                     stdin=request, timeout=check(), max_output=limit)
        store.update(identifier, live_pareto_bytes=used + len(raw))
        with tempfile.TemporaryDirectory(dir=directory) as temporary:
            stage = Path(temporary)
            (stage / 'pareto').mkdir(mode=0o700)
            try:
                seen, changed = _read_delta(raw, known, stage, check)
            except (ValueError, TypeError, EOFError, OSError, RecursionError) as exc:
                raise VastError('Incomplete PB9 Pareto transfer. Previous results retained.', 409) from exc
            stale = [target / 'pareto' / name for name in known.keys() - seen.keys()]
            rebuild = changed or stale or not row.get('live_pareto_cached')
            if rebuild:
                cache = _prepare_cache(stage, target, seen, changed, check)
            count = int(row['exact_completed'])
            with bounded_lock(directory / '.state-lock', check=check), bounded_lock(root / '.vast-import', check=check):
                current = store.read(identifier)
                if (not eligible(current) or current.get('result_path') != str(target)
                        or (current.get('lease_id') or identifier) != connection.lease_id
                        or read_regular_file_nofollow(marker, root, max_bytes=1024**2) != previous
                        or count < provenance.get('evaluations', 0)):
                    raise VastError('Pareto destination changed during transfer', 409)
                if rebuild:
                    progress = dict(published_files=len(seen), total_files=len(seen))
                    provenance.update(evaluations=count, collection_incomplete=False, collection_progress=progress)
                    provenance.pop('collection_snapshot', None)
                    previous_cache = directory / 'partial-results'
                    backup = stage / 'previous'
                    if previous_cache.is_symlink():
                        raise VastError('Invalid partial result cache', 409)
                    if previous_cache.exists():
                        os.replace(previous_cache, backup)
                    try:
                        os.replace(cache, previous_cache)
                        _publish_result_batch(root, stage, target, changed, stale, provenance, shutil.copy2, check)
                    except BaseException:
                        if previous_cache.exists():
                            os.replace(previous_cache, cache)
                        if backup.exists():
                            os.replace(backup, previous_cache)
                        raise
                fields = _result_metadata(target, True, count, published=len(seen), total=len(seen))
                if changed or stale:
                    fields['last_backup_at'] = time.time()
                return store.update(identifier, **fields, live_pareto_exact=count, live_pareto_cached=True)
