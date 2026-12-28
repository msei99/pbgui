"""Bounded, read-only utilization sampling for an existing GPU worker."""

import json
import math
import re
import shlex
import time
from pathlib import Path

from backend.core.logging_helpers import human_log as _log
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory
from backend.vast.vast_provider import VastError

SERVICE = 'VastRunner'
OPTIMIZER_OBSERVATION_MAX_AGE = 45
PROBE = r'''
import json, math, os, time, subprocess
from pathlib import Path
r = {'clock': time.monotonic()}
try:
    cores = float(len(os.sched_getaffinity(0)))
    root = Path('/sys/fs/cgroup')
    if (root / 'cpu.stat').exists():
        stat = dict(line.split() for line in (root / 'cpu.stat').read_text().splitlines())
        r['cpu_seconds'] = int(stat['usage_usec']) / 1e6
        quota, period = (root / 'cpu.max').read_text().split()
        if quota != 'max': cores = min(cores, int(quota) / int(period))
    else:
        r['cpu_seconds'] = int((root / 'cpuacct/cpuacct.usage').read_text()) / 1e9
        quota = int((root / 'cpu/cpu.cfs_quota_us').read_text())
        period = int((root / 'cpu/cpu.cfs_period_us').read_text())
        if quota > 0: cores = min(cores, quota / period)
    r['cpu_cores'] = cores
except (OSError, ValueError, KeyError): pass
try:
    root = Path('/sys/fs/cgroup')
    current = root / 'memory.current'
    limit = root / 'memory.max'
    if not current.exists():
        current = root / 'memory/memory.usage_in_bytes'
        limit = root / 'memory/memory.limit_in_bytes'
    used = int(current.read_text()); maximum = limit.read_text().strip()
    host_total = next(int(line.split()[1])*1024 for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemTotal:'))
    r['ram_used_bytes'] = used
    r['ram_total_bytes'] = host_total if maximum == 'max' else min(int(maximum), host_total)
except (OSError, ValueError, StopIteration): pass
base = 'utilization.gpu,memory.used,memory.total,power.draw,power.limit'
extended = ',power.default_limit,clocks.current.graphics,clocks.current.memory,temperature.gpu'
reasons = ('sw_power_cap','hw_power_brake_slowdown','sw_thermal_slowdown','hw_thermal_slowdown')
fields = ['gpu_percent','vram_used_bytes','vram_total_bytes','gpu_power_watts','gpu_power_limit_watts',
          'gpu_default_watts','gpu_clock_mhz','memory_clock_mhz','gpu_temperature_c']
try:
    flags = ''.join(',clocks_throttle_reasons.' + name for name in reasons)
    for query in (base + extended + flags, base + extended, base):
        p = subprocess.run(['nvidia-smi', '--query-gpu=' + query, '--format=csv,noheader,nounits'],
                           capture_output=True, text=True, timeout=2)
        if p.returncode != 0 or not p.stdout.strip():
            continue
        values = [v.strip() for v in p.stdout.splitlines()[0].split(',')]
        for key, value, scale in zip(fields, values, [1,1048576,1048576,1,1,1,1,1,1]):
            try:
                number = float(value) * scale
                if math.isfinite(number): r[key] = number
            except ValueError: pass
        for key, value in zip(reasons, values[len(fields):]):
            if value.lower() in ('active','not active'):
                r[key] = value.lower() == 'active'
        break
except (OSError, subprocess.TimeoutExpired, IndexError): pass
print(json.dumps(r, allow_nan=False))
'''

OPTIMIZER_PROBE = r'''
import json, os, re, time
from pathlib import Path

root = Path('/work/pbgui').resolve()
matches = []
for proc in Path('/proc').iterdir():
    if not proc.name.isdigit():
        continue
    try:
        args = [value.decode('utf-8') for value in (proc / 'cmdline').read_bytes().split(b'\0') if value]
        index = next(index for index, value in enumerate(args) if Path(value).name == 'optimize.py')
        config_arg = Path(args[index + 1])
        process_cwd = (proc / 'cwd').resolve(strict=True)
        config = (config_arg if config_arg.is_absolute()
                  else process_cwd / config_arg).resolve(strict=True)
        relative = config.relative_to(root)
        if config.name != 'optimize.json' or config.is_symlink():
            continue
        log = (proc / 'fd/1').resolve(strict=True)
        log.relative_to(root)
        if log.name != 'optimizer.log' or log.is_symlink() or not log.is_file():
            continue
        container = relative.parts[1] if relative.parts[:1] == ('jobs',) and len(relative.parts) > 1 else relative.parts[0]
        name = re.sub(r'[^A-Za-z0-9_.-]+', '_', container)[:128] or 'PB8 optimizer'
        matches.append({'pid': int(proc.name), 'ppid': os.getppid() if int(proc.name) == os.getpid()
                        else int((proc / 'stat').read_text().split()[3]), 'name': name, 'log_path': log})
    except (OSError, ValueError, StopIteration, IndexError, UnicodeDecodeError):
        continue
pids = {match['pid'] for match in matches}
roots = [match for match in matches if match['ppid'] not in pids]
result = {'running': len(roots) == 1, 'ambiguous': len(roots) > 1, 'sampled_at': time.time()}
if len(roots) == 1:
    match = roots[0]
    with match.pop('log_path').open('rb') as stream:
        stream.seek(max(0, stream.seek(0, 2) - 256 * 1024))
        match['log'] = stream.read().decode('utf-8', errors='replace')
    match.pop('ppid', None)
    result.update(match)
print(json.dumps(result, allow_nan=False))
'''


def normalize_optimizer_observation(raw: dict, now: float) -> tuple[dict | None, str | None]:
    """Keep a bounded public snapshot and local log from one observed optimizer."""
    if not isinstance(raw, dict) or raw.get('running') is not True:
        return None, None
    pid = raw.get('pid')
    name = raw.get('name')
    log = raw.get('log')
    if (type(pid) is not int or pid <= 0 or not isinstance(name, str)
            or not name or len(name) > 128 or not isinstance(log, str)
            or len(log.encode('utf-8')) > 256 * 1024):
        raise ValueError('Invalid optimizer observation')
    exact_completed = 0
    gpu_candidates = 0
    activity = 'Optimizer process detected'
    for line in log.splitlines():
        if ("GPU proxy dispatch progress |" in line
                or "GPU temporal replay " in line):
            activity = line.split('INFO', 1)[-1].strip()[:500]
            candidates = re.search(r'\bcandidates=(\d+)(?:/\d+)?\b', line)
            if candidates:
                gpu_candidates = max(gpu_candidates, int(candidates.group(1)))
        match = re.search(r'Iter:\s*(\d+)', line)
        if match:
            exact_completed = max(exact_completed, int(match.group(1)))
        if '[gpu-profile] ' in line:
            try:
                event = json.loads(line.split('[gpu-profile] ', 1)[1])
                exact_completed = max(exact_completed, int(event.get('exact_completed') or 0))
                if event.get('generation'):
                    gpu_candidates = max(
                        gpu_candidates,
                        int(event['generation']) * int(event.get('population_size') or 0),
                    )
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
    from backend.vast.vast_throughput import parse_throughput
    measured = parse_throughput(log.encode('utf-8'))
    if measured and measured.get('counter_kind') == 'pb9_candidates':
        exact_completed = gpu_candidates = measured['exact_total']
        activity = 'PB9 optimizer: ' + str(exact_completed) + ' completed candidates'
    return ({'running': True, 'pid': pid, 'name': name, 'sampled_at': now,
             'activity': activity, 'exact_completed': exact_completed,
             'gpu_candidates': gpu_candidates}, log)


def observe_optimizer(connection, store, identifier: str) -> dict | None:
    """Observe one otherwise-unowned PB8 process without taking lifecycle control."""
    now = time.time()
    try:
        raw = connection.command('/usr/local/bin/python -c ' + shlex.quote(OPTIMIZER_PROBE),
                                 timeout=10, max_output=600 * 1024)
        observation, log = normalize_optimizer_observation(json.loads(raw), now)
        if observation is not None and log is not None:
            log_root = ensure_private_directory(Path(store.root).parent / 'logs/optimizes_v8')
            atomic_write_private_text(log_root / ('vast_' + identifier + '.log'), log)
        store.update(identifier, observed_optimizer=observation)
        return observation
    except (VastError, OSError, ValueError, TypeError, json.JSONDecodeError):
        _log(SERVICE, f'{identifier}: external optimizer observation temporarily unavailable', level='WARNING')
        previous = store.read(identifier).get('observed_optimizer')
        sampled_at = previous.get('sampled_at') if isinstance(previous, dict) else None
        if (type(sampled_at) not in (int, float)
                or now - sampled_at > OPTIMIZER_OBSERVATION_MAX_AGE):
            store.update(identifier, observed_optimizer=None)
            return None
        return previous


GPU_FLAGS = ('sw_power_cap', 'hw_power_brake_slowdown', 'sw_thermal_slowdown', 'hw_thermal_slowdown')
GPU_FIELDS = ('gpu_power_watts', 'gpu_power_limit_watts', 'gpu_default_watts',
              'gpu_clock_mhz', 'memory_clock_mhz', 'gpu_temperature_c', *GPU_FLAGS)


def gpu_summary(row, metrics):
    """Count each observed optimization sample once, with independent denominators."""
    summary = dict(row.get('gpu_summary') or {})
    stamp = metrics.get('sampled_at')
    if (row.get('status') != 'running' or not metrics.get('available')
            or not row.get('started_at') or not isinstance(stamp, (int, float))
            or stamp < row['started_at'] or stamp <= summary.get('sampled_at', 0)):
        return summary
    summary['sampled_at'] = stamp
    for key in ('gpu_power_watts', 'gpu_clock_mhz', 'memory_clock_mhz'):
        value = metrics.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            continue
        count = summary.get(key + '_count', 0) + 1
        mean = summary.get(key, 0)
        summary[key] = mean + (value - mean) / count
        summary[key + '_count'] = count
        if key == 'gpu_power_watts':
            summary['peak_watts'] = max(summary.get('peak_watts', 0), value)
    for flag in GPU_FLAGS:
        if type(metrics.get(flag)) is bool:
            summary[flag] = summary.get(flag, False) or metrics[flag]
    return summary


def capture_legacy_gpu_sample(store, row):
    """Include snapshots from already running supervisors without restarting them."""
    from backend.core.file_lock import advisory_file_lock

    if gpu_summary(row, row.get('runtime_metrics') or {}) == (row.get('gpu_summary') or {}):
        return row
    identifier = row['id']
    with advisory_file_lock(store.directory(identifier) / '.state-lock'):
        current = store.read(identifier)
        summary = gpu_summary(current, current.get('runtime_metrics') or {})
        if summary != (current.get('gpu_summary') or {}):
            return store.update(identifier, gpu_summary=summary)
        return current


def normalize_sample(raw, previous, now):
    """Whitelist finite values and derive CPU percent against allocated capacity."""
    result = {'sampled_at': now, 'available': True}
    for key in ('clock', 'cpu_seconds', 'cpu_cores', 'gpu_percent', 'ram_used_bytes',
                'ram_total_bytes', 'vram_used_bytes', 'vram_total_bytes',
                *GPU_FIELDS):
        value = raw.get(key)
        if type(value) in (int, float) and math.isfinite(value) and value >= 0:
            result[key] = value
    if result.get('gpu_percent', 0) > 100:
        result.pop('gpu_percent')
    if result.get('gpu_power_limit_watts', 0) <= 0:
        result.pop('gpu_power_limit_watts', None)
    for key in GPU_FLAGS:
        result.pop(key, None)
        if type(raw.get(key)) is bool:
            result[key] = raw[key]
    for key in ('gpu_default_watts', 'gpu_clock_mhz', 'memory_clock_mhz'):
        if not result.get(key):
            result.pop(key, None)
    old = previous or {}
    elapsed = result.get('clock', 0) - old.get('clock', 0)
    consumed = result.get('cpu_seconds', 0) - old.get('cpu_seconds', 0)
    if ('cpu_seconds' in old and 'cpu_seconds' in result and elapsed > 0 and consumed >= 0
            and result.get('cpu_cores', 0) > 0 and result.get('cpu_cores') == old.get('cpu_cores')):
        result['cpu_percent'] = min(100.0, 100 * consumed / elapsed / result['cpu_cores'])
    return result


def sample_metrics(connection, store, identifier):
    """Persist a sample; telemetry failure must never interrupt optimization."""
    row = store.read(identifier)
    previous = row.get('runtime_metrics') or {}
    now = time.time()
    try:
        raw = connection.command('python3 -c ' + shlex.quote(PROBE), timeout=10, max_output=4096)
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError('Invalid metrics response')
        result = normalize_sample(data, previous, now)
    except (VastError, OSError, ValueError, TypeError):
        if previous.get('available') is not False:
            _log(SERVICE, f'{identifier}: utilization temporarily unavailable', level='WARNING')
        result = {**previous, 'available': False, 'checked_at': now}
    if row.get('runtime') == 'pb9' and result['available']:
        from backend.core.file_lock import advisory_file_lock

        with advisory_file_lock(store.directory(identifier) / '.state-lock'):
            current = store.read(identifier)
            if now > (current.get('runtime_metrics') or {}).get('sampled_at', 0):
                store.update(identifier, runtime_metrics=result, gpu_summary=gpu_summary(current, result))
    else:
        store.update(identifier, runtime_metrics=result)
