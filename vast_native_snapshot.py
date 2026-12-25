"""Coherent PB9 convergence evidence from one completed-record prefix."""

SERVICE = 'VastRunner'


def native_result_snapshot(path, checkpoint=None, *, incremental=False, counts_only=False,
                           max_seconds=8, max_bytes=128 * 1024**2):
    """Stream one bounded append-only prefix; derive both its front and counter.

    This function is self-contained so the controller can run the same reader
    through the existing authenticated SSH connection without a worker rebuild.
    No live progress counters or independently published Pareto files are used.
    """
    import math
    import os
    import stat
    import time
    import msgpack
    import hashlib
    import uuid

    started = time.monotonic()
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            raise ValueError('Invalid native result file')
        offset, count, valid, dimensions = 0, 0, 0, None
        metrics, front = {}, []
        source_id = uuid.uuid4().hex if incremental else None

        def anchor(start, length):
            return hashlib.sha256(os.pread(fd, length, start)).hexdigest()

        if incremental and checkpoint is not None:
            if (not isinstance(checkpoint, dict) or checkpoint.get('version') != 1
                    or any(type(checkpoint.get(key)) is not int or checkpoint[key] < 0
                           for key in ('offset', 'count', 'observed_size', 'mtime_ns'))
                    or checkpoint['offset'] > checkpoint['observed_size']
                    or not isinstance(checkpoint.get('metrics'), dict)
                    or not isinstance(checkpoint.get('points'), list)
                    or len(checkpoint['points']) > 100_000
                    or checkpoint.get('dimensions') not in (None, 1, 2, 3)
                    or not isinstance(checkpoint.get('source_id'), str)
                    or len(checkpoint['source_id']) != 32
                    or any(c not in '0123456789abcdef' for c in checkpoint['source_id'])
                    or any(not isinstance(point, list) or len(point) != checkpoint['dimensions']
                           or any(type(x) not in (int, float) or not math.isfinite(x) for x in point)
                           for point in checkpoint['points'])):
                raise ValueError('Invalid native convergence checkpoint')
            boundary = checkpoint['offset']
            length = min(boundary, 65536)
            if (checkpoint.get('file') == [before.st_dev, before.st_ino]
                    and before.st_size >= checkpoint['observed_size']
                    and (before.st_size != checkpoint['observed_size']
                         or before.st_mtime_ns == checkpoint['mtime_ns'])
                    and checkpoint.get('prefix_hash') == anchor(0, length)
                    and checkpoint.get('tail_hash') == anchor(boundary - length, length)):
                source_id = checkpoint['source_id']
                # Re-read legacy prefixes once. A Pareto front cannot tell us how
                # many feasible evaluations were dominated or identical.
                if ('valid_count' in checkpoint and checkpoint.get('counts_only') is counts_only):
                    valid = checkpoint['valid_count']
                    if type(valid) is not int or not 0 <= valid <= checkpoint['count']:
                        raise ValueError('Invalid native feasible count')
                    offset, count, dimensions = boundary, checkpoint['count'], checkpoint['dimensions']
                    metrics = dict(checkpoint['metrics'])
                    front = [list(point) for point in checkpoint['points']]
        os.lseek(fd, offset, os.SEEK_SET)
        base_offset = committed_offset = offset
        remaining = before.st_size - offset
        read_bytes, budget_exhausted = 0, False
        unpacker = msgpack.Unpacker(raw=False, strict_map_key=False, max_buffer_size=64 * 1024**2)
        while remaining:
            if time.monotonic() - started > (max_seconds if incremental else 45):
                if incremental:
                    budget_exhausted = True
                    break
                raise ValueError('Native convergence scan exceeded its time allowance')
            if incremental and read_bytes >= max_bytes:
                budget_exhausted = True
                break
            block = os.read(fd, min(256 * 1024, remaining,
                                   max_bytes - read_bytes if incremental else 256 * 1024))
            if not block:
                raise ValueError('Native result prefix was truncated')
            remaining -= len(block)
            read_bytes += len(block)
            unpacker.feed(block)
            for record in unpacker:
                if time.monotonic() - started > (max_seconds if incremental else 45):
                    if incremental:
                        budget_exhausted = True
                        break
                    raise ValueError('Native convergence scan exceeded its time allowance')
                if not isinstance(record, dict) or ('metrics' in record and not isinstance(record['metrics'], dict)):
                    raise ValueError('Invalid native result record')
                if 'result_version' in record:
                    metrics = {}  # A full versioned record starts a new overlay.
                delta = record.get('metrics', {})
                for key in ('constraint_violation', 'liquidated', 'unpenalized_objectives'):
                    if key in delta:
                        value = delta[key]
                        if value == {'__passivbot_diff_delete__': True}:
                            metrics.pop(key, None)
                        else:
                            metrics[key] = value
                violation = metrics.get('constraint_violation')
                liquidated = metrics.get('liquidated', False)
                if (type(violation) not in (int, float) or not math.isfinite(violation)
                        or type(liquidated) is not bool):
                    raise ValueError('Invalid native convergence constraints')
                # Native liquidation/failure records can deliberately omit objectives.
                # They still complete an evaluation, but cannot establish front quality.
                count += 1
                if incremental:
                    committed_offset = base_offset + unpacker.tell()
                if violation > 0 or liquidated:
                    continue
                valid += 1
                if counts_only:
                    continue
                values = metrics.get('unpenalized_objectives')
                if (not isinstance(values, list) or not 1 <= len(values) <= 3
                        or any(type(value) not in (int, float) or not math.isfinite(value) for value in values)):
                    raise ValueError('Invalid native convergence objectives')
                if dimensions is not None and dimensions != len(values):
                    raise ValueError('Native objective dimensions changed')
                dimensions = len(values)
                point = list(values)
                if any(all(a <= b for a, b in zip(old, point)) for old in front):
                    continue
                front = [old for old in front if not all(a <= b for a, b in zip(point, old))]
                front.append(point)
                if len(front) > 100_000:
                    raise ValueError('Native convergence front exceeds its limit')
            if budget_exhausted:
                break
        after = os.fstat(fd)
        current = os.stat(path, follow_symlinks=False)
        if (not stat.S_ISREG(current.st_mode)
                or (current.st_dev, current.st_ino) != (before.st_dev, before.st_ino)
                or after.st_size < before.st_size
                or (after.st_size == before.st_size and after.st_mtime_ns != before.st_mtime_ns)):
            raise ValueError('Native result source changed during inspection')
        # A concurrently appended record may be incomplete at our fixed byte
        # boundary. Only fully decoded records contribute to either value.
        result = {'basis': 'native_records_v1', 'exact_completed': count, 'valid_count': valid, 'points': front}
        if incremental:
            length = min(committed_offset, 65536)
            result.update(source_id=source_id,
                scan={'complete': not budget_exhausted and remaining == 0,
                      'offset': committed_offset, 'target_bytes': before.st_size},
                checkpoint={'version': 1, 'file': [before.st_dev, before.st_ino],
                    'observed_size': before.st_size, 'mtime_ns': before.st_mtime_ns,
                    'offset': committed_offset, 'count': count, 'dimensions': dimensions,
                    'valid_count': valid, 'counts_only': counts_only,
                    'metrics': metrics, 'points': front, 'source_id': source_id,
                    'prefix_hash': anchor(0, length),
                    'tail_hash': anchor(committed_offset - length, length)})
        return result
    except msgpack.BufferFull:
        raise ValueError('Native result record exceeds its limit') from None
    finally:
        os.close(fd)
