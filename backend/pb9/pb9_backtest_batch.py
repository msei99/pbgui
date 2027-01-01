"""Prepare reviewed local batches before enabling their native queue starts."""
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

from fastapi import HTTPException

MAX_JOBS = 20


def _manifest(bt, batch):
    """Keep server-generated batch receipts outside the UUID job namespace."""
    if not isinstance(batch, str) or not re.fullmatch(r'[0-9a-f]{32}', batch):
        raise HTTPException(409, 'Invalid PB9 batch identity')
    return bt._safe(bt._root('queue'), f'batch-{batch}.json')


def require_ready(bt, item):
    """Prevent any native start before the whole approved batch is published."""
    batch = item.get('batch_id')
    if batch is None:
        return
    path = _manifest(bt, batch)
    if not path.is_file():
        raise HTTPException(409, 'PB9 batch preparation is not complete')
    receipt = bt._read(path)
    jobs = receipt.get('jobs')
    if (receipt.get('ready') is not True or not isinstance(jobs, list)
            or not 1 <= len(jobs) <= MAX_JOBS
            or not all(isinstance(job, str) and re.fullmatch(r'[0-9a-f-]{36}', job) for job in jobs)
            or len(set(jobs)) != len(jobs)
            or item.get('filename') not in jobs):
        raise HTTPException(409, 'PB9 batch preparation is not complete')


def enqueue(bt, bodies, cancel):
    """Stage native validation and publish an idempotent, start-gated job set."""
    from backend.loops.loop_runtime import queue_identity

    if not isinstance(bodies, list) or not 1 <= len(bodies) <= MAX_JOBS:
        raise HTTPException(422, f'Choose between 1 and {MAX_JOBS} PB9 batch jobs')
    operations = [bt._name(body.get('operation_id')) for body in bodies]
    names = [bt._name(body.get('name')) for body in bodies]
    if len(set(operations)) != len(operations):
        raise HTTPException(422, 'Duplicate PB9 batch operation')
    batch = hashlib.sha256(json.dumps(operations).encode()).hexdigest()[:32]
    root = bt._root('queue')
    bt.ensure_private_directory(root)

    def existing():
        """Recover only this exact operation set, excluding loop-owned records."""
        result = {}
        for row in bt._queue():
            operation = row.get('operation_id')
            if operation not in operations:
                continue
            queue_identity(None, 'v9', row)
            item = bt._read(bt._job_path(row['filename']))
            if item.get('batch_id') not in (None, batch):
                raise HTTPException(409, 'PB9 operation belongs to another batch')
            result[operation] = item
        return result

    with bt._LOCK, bt._storage_lock():
        found = existing()
    prepared = {}
    with tempfile.TemporaryDirectory(prefix='.batch-', dir=root) as directory:
        stage = Path(directory)
        for name, operation, body in zip(names, operations, bodies, strict=True):
            if cancel.is_set():
                raise bt.PB9ConfigError('helper_cancelled')
            if operation in found:
                continue
            job = str(bt.uuid.uuid4())
            path = stage / f'{job}.config.json'
            item = bt._build_snapshot(body.get('config'), name, job, operation, {}, cancel, path)
            item['batch_id'] = batch
            prepared[operation] = (item, path)
        with bt._LOCK, bt._storage_lock():
            found = existing()
            items = [found[op] if op in found else prepared[op][0] for op in operations]
            if len({(item['commit'], item['schema']) for item in items}) != 1:
                raise HTTPException(409, 'PB9 source changed during batch preparation')
            results = []
            for operation, item in zip(operations, items, strict=True):
                if cancel.is_set():
                    raise bt.PB9ConfigError('helper_cancelled')
                job = item['filename']
                if operation not in found:
                    snapshot = bt._job_path(job, '.config.json')
                    os.replace(prepared[operation][1], snapshot)
                    try:
                        bt._write(bt._job_path(job), item)
                    except Exception:
                        if not bt._job_path(job).exists():
                            snapshot.unlink(missing_ok=True)
                        raise
                results.append({'ok': True, 'filename': job, 'idempotent': operation in found})
            if cancel.is_set():
                raise bt.PB9ConfigError('helper_cancelled')
            bt._write(_manifest(bt, batch), {'ready': True, 'jobs': [row['filename'] for row in results]})
    return results
