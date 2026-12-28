"""Direct lookup and atomic publication for newly planned Loop backtests."""
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from backend.loops.loop_runtime import queue_identity
from backend.loops.pb8_loop_store import identifier

SERVICE = 'PB8Loop'


def enqueue_snapshot(runtime, identity, operation, *, path_for, lock, read, build, publish):
    """Prepare privately and recheck the operation under the queue lock before publication."""
    ownership = queue_identity(identity, runtime)
    if not ownership:
        raise ValueError('Missing Loop ownership')
    filename = str(UUID(hex=identifier(operation)))

    def existing():
        """Only acknowledge the exact persisted job, including its observer role."""
        path = path_for(filename)
        if not path.exists():
            return None
        row = read(path)
        if row.get('operation_id') != operation or row.get('filename') != filename:
            raise ValueError('Backtest operation collision')
        queue_identity(identity, runtime, row)
        return {'ok': True, 'filename': filename, 'idempotent': True}

    with lock():
        found = existing()
        if found:
            return found
        root = path_for(filename).parent
        root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root, prefix='.loop-') as stage:
        payload = build(filename, Path(stage))
        payload.update(ownership, filename=filename, operation_id=operation)
        with lock():
            found = existing()
            if found:
                return found
            publish(filename, Path(stage), payload)
    return {'ok': True, 'filename': filename}
