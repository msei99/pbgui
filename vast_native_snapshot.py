"""Coherent PB9 convergence evidence from one completed-record prefix."""

SERVICE = 'VastRunner'


def native_result_snapshot(path):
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

    started = time.monotonic()
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            raise ValueError('Invalid native result file')
        remaining = before.st_size
        unpacker = msgpack.Unpacker(raw=False, strict_map_key=False, max_buffer_size=64 * 1024**2)
        count, dimensions = 0, None
        metrics, front = {}, []
        while remaining:
            if time.monotonic() - started > 45:
                raise ValueError('Native convergence scan exceeded its time allowance')
            block = os.read(fd, min(256 * 1024, remaining))
            if not block:
                raise ValueError('Native result prefix was truncated')
            remaining -= len(block)
            unpacker.feed(block)
            for record in unpacker:
                if time.monotonic() - started > 45:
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
                if violation > 0 or liquidated:
                    count += 1
                    continue
                values = metrics.get('unpenalized_objectives')
                if (not isinstance(values, list) or not 1 <= len(values) <= 3
                        or any(type(value) not in (int, float) or not math.isfinite(value) for value in values)):
                    raise ValueError('Invalid native convergence objectives')
                if dimensions is not None and dimensions != len(values):
                    raise ValueError('Native objective dimensions changed')
                dimensions = len(values)
                count += 1
                point = list(values)
                if any(all(a <= b for a, b in zip(old, point)) for old in front):
                    continue
                front = [old for old in front if not all(a <= b for a, b in zip(point, old))]
                front.append(point)
                if len(front) > 100_000:
                    raise ValueError('Native convergence front exceeds its limit')
        after = os.fstat(fd)
        current = os.stat(path, follow_symlinks=False)
        if (not stat.S_ISREG(current.st_mode)
                or (current.st_dev, current.st_ino) != (before.st_dev, before.st_ino)
                or after.st_size < before.st_size
                or (after.st_size == before.st_size and after.st_mtime_ns != before.st_mtime_ns)):
            raise ValueError('Native result source changed during inspection')
        # A concurrently appended record may be incomplete at our fixed byte
        # boundary. Only fully decoded records contribute to either value.
        return {'basis': 'native_records_v1', 'exact_completed': count, 'points': front}
    except msgpack.BufferFull:
        raise ValueError('Native result record exceeds its limit') from None
    finally:
        os.close(fd)
