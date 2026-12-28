"""Measured optimizer throughput from bounded, timestamped native GPU log tails."""

from datetime import datetime, timezone
import json
import math
import re

SERVICE = "VastThroughput"
LOG_TAIL_BYTES = 512 * 1024
_STAMP = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?Z\b")
_COUNTERS = re.compile(
    r"GPU (?:optimize\s*\|\s*gen=\d+\s+proxy=(\d+)\s+\([0-9.]+/s\)\s+exact=(\d+)"
    r"|optimization complete\s*\|\s*generations=\d+\s+proxy=(\d+)\s+exact=(\d+)"
    r"|optimizer progress\s*\|[^\n]*?\bevolution_proxy_completed_run=(\d+)(?=\s|$)"
    r"[^\n]*?\bevolution_exact=(\d+)/\d+(?=\s|$))"
)
_REPORTED_PROXY_RATE = re.compile(r"GPU optimize\s*\|[^\n]*?\bproxy=\d+\s+\(([0-9.]+)/s\)")
_PB9_COUNTERS = re.compile(
    r"GPU optimizer progress\s*\|[^\n]*?\bcompleted=(\d+)\s+screened=(\d+)(?=\s|$)"
)
_DURATION = re.compile(r'(?:(\d{1,6})h)?(?:(\d{1,2})m)?(?:(\d{1,2})s)?')
_REPLAY = re.compile(r'GPU replay (start|progress|complete) \| [^|]*?\breplay=(\d{1,12}) \|')


def _seconds(token):
    """Read the native h/m/s log format, excluding unknown and malformed times."""
    match = _DURATION.fullmatch(token)
    if match and token:
        hours, minutes, seconds = (int(part or 0) for part in match.groups())
        if minutes < 60 and seconds < 60:
            return hours * 3600 + minutes * 60 + seconds
    return None


def _native_rates(line, sample):
    """Use PB9's run averages, which already exclude any resumed baseline."""
    elapsed = re.search(r'\brun_elapsed=(\S+)', line)
    duration = _seconds(elapsed[1]) if elapsed else None
    if duration is not None:
        sample['run_seconds'] = duration
    for key, total in (('completed', 'exact_total'), ('screened', 'proxy_total')):
        match = re.search(r'\b' + key + r'/s=(\d{1,15}(?:\.\d{1,10})?)(?=\s|$)', line)
        if not match:
            continue
        rate = float(match[1])
        # PB9 rounds seconds to whole numbers and rates to four decimals.
        if duration and (rate - 0.00005) * (duration - 0.5) > sample[total]:
            continue
        sample[key + '_per_minute'] = rate * 60


def _replay_event(line, match, timestamp):
    """Read one scenario replay without counting a partial batch as candidates."""
    event = dict(id=int(match[2]), sampled_at=timestamp, percent=0.0)
    if match[1] == 'start':
        return event
    percent = re.search(r'\bprogress=(\d{1,3}(?:\.\d{1,3})?)%(?=\s|$)', line)
    if not percent or float(percent[1]) > 100:
        return None
    event['percent'] = float(percent[1])
    event['complete'] = match[1] == 'complete'
    eta = re.search(r'\beta_batch=(\S+)', line)
    if eta and not event['complete']:
        event['eta_seconds'] = _seconds(eta[1])
    return event


def parse_throughput(raw_log: bytes, previous: dict | None = None) -> dict | None:
    """Use PB9 run averages or measured counter deltas for legacy logs."""
    samples = []
    reset = False
    reported_proxy_rate = None
    replay = (previous or {}).get('replay')
    for line in raw_log[-LOG_TAIL_BYTES:].decode("utf-8", errors="replace").splitlines():
        stamp = _STAMP.match(line)
        if not stamp:
            continue
        if 'GPU replay ' in line:
            match = _REPLAY.search(line)
            if match:
                try:
                    timestamp = datetime.strptime(stamp[1], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
                except ValueError:
                    continue
                event = _replay_event(line, match, timestamp)
                if event and (not replay or timestamp >= replay['sampled_at']):
                    replay = event
            continue
        counts = _COUNTERS.search(line)
        native_counts = _PB9_COUNTERS.search(line) if counts is None else None
        progress = None
        if counts is None and native_counts is None and '[gpu-profile] ' in line:
            try:
                progress = json.loads(line.split('[gpu-profile] ', 1)[1])
            except json.JSONDecodeError:
                continue
            if not isinstance(progress, dict) or progress.get('event') != 'exact_progress':
                continue
        elif counts is None and native_counts is None:
            continue
        try:
            sampled_at = datetime.strptime(stamp[1], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
            kind = 'pb9_candidates' if native_counts is not None else 'proxy_exact'
            if native_counts is not None:
                # Reuse the shared rate/history pipeline, with an explicit unit
                # tag: PB9 screening and completed candidates are not PB8 GPU
                # proxy rows or independent CPU exact checks.
                exact, proxy = (int(value) for value in native_counts.groups())
            elif counts is not None:
                pair = next((counts[index], counts[index + 1]) for index in (1, 3, 5) if counts[index] is not None)
                proxy, exact = (int(value) for value in pair)
            else:
                exact = progress.get('exact_completed')
                if type(exact) is not int or exact < 0:
                    continue
                proxy = samples[-1]['proxy_total'] if samples else (previous or {}).get('proxy_total')
                if type(proxy) is not int:
                    continue
        except (ValueError, OverflowError):
            continue
        if max(proxy, exact) > 2**53 - 1:
            continue
        if counts is not None:
            rate_match = _REPORTED_PROXY_RATE.search(line)
            if rate_match:
                native_rate = float(rate_match[1]) * 60
                if math.isfinite(native_rate):
                    reported_proxy_rate = native_rate
        sample = dict(sampled_at=sampled_at, proxy_total=proxy, exact_total=exact)
        if kind == 'pb9_candidates':
            sample['counter_kind'] = kind
            _native_rates(line, sample)
            pending = re.search(r'\bpending=(\d{1,16})(?=\s|$)', line)
            phase = re.search(r'\bphase=([a-z_]+)\b', line)
            if pending and int(pending[1]) <= 2**53 - 1:
                sample['pending_candidates'] = int(pending[1])
            if phase:
                sample['native_phase'] = phase[1]
        if samples:
            last = samples[-1]
            if kind != last.get('counter_kind', 'proxy_exact'):
                reported_proxy_rate = None
            if (kind != last.get('counter_kind', 'proxy_exact')
                    or sampled_at < last['sampled_at'] or proxy < last['proxy_total']
                    or exact < last['exact_total']):
                samples = []  # A restarted counter/clock must not create a cross-run rate.
                if replay and replay['sampled_at'] < sampled_at:
                    replay = None
                reset = True
            elif sampled_at == last['sampled_at']:
                samples.pop()  # One-second log precision: retain the last counters in that second.
        samples.append(sample)
        samples = samples[-128:]
    if not samples:
        if previous and previous.get('counter_kind') == 'pb9_candidates' and replay:
            return dict(previous, replay=replay)
        return previous
    latest = samples[-1]
    if previous and isinstance(previous.get('samples'), list) and previous['samples']:
        old = previous['samples'][-1]
        if latest['sampled_at'] < old['sampled_at']:
            return previous  # A delayed HTTP snapshot must not roll telemetry backwards.
        if latest == old:
            if latest.get('counter_kind') == 'pb9_candidates' and replay:
                return dict(previous, replay=replay)
            return previous
        if (not reset and latest.get('counter_kind', 'proxy_exact') == old.get('counter_kind', 'proxy_exact')
                and latest['proxy_total'] >= old['proxy_total']
                and latest['exact_total'] >= old['exact_total']):
            prefix = [sample for sample in previous['samples'][-128:]
                      if sample['sampled_at'] < samples[0]['sampled_at']
                      and sample['proxy_total'] <= samples[0]['proxy_total']
                      and sample['exact_total'] <= samples[0]['exact_total']]
            samples = (prefix + samples)[-128:]
        elif (latest.get('counter_kind', 'proxy_exact') != old.get('counter_kind', 'proxy_exact')
              or latest['proxy_total'] < old['proxy_total'] or latest['exact_total'] < old['exact_total']):
            samples = [latest]
            if replay and replay['sampled_at'] < latest['sampled_at']:
                replay = None
            reset = True
    latest = samples[-1]
    baseline = samples[0]
    for sample in samples[:-1]:
        if sample['sampled_at'] <= latest['sampled_at'] - 60:
            baseline = sample
    seconds = latest['sampled_at'] - baseline['sampled_at']
    proxy_delta = latest['proxy_total'] - baseline['proxy_total']
    exact_delta = latest['exact_total'] - baseline['exact_total']
    last_proxy_rate = (previous or {}).get('proxy_per_minute') if not reset else None
    last_exact_rate = (previous or {}).get('exact_per_minute') if not reset else None
    proxy_rate = (proxy_delta * 60 / seconds if seconds >= 10 and proxy_delta > 0
                  else reported_proxy_rate if reported_proxy_rate is not None
                  else last_proxy_rate if last_proxy_rate is not None
                  else 0 if seconds >= 10 else None)
    exact_rate = (exact_delta * 60 / seconds if seconds >= 10 and exact_delta > 0
                  else last_exact_rate if last_exact_rate is not None
                  else 0 if seconds >= 10 else None)
    if latest.get('counter_kind') == 'pb9_candidates':
        exact_rate = latest.get('completed_per_minute', exact_delta * 60 / seconds if seconds >= 10 else None)
        proxy_rate = latest.get('screened_per_minute', proxy_delta * 60 / seconds if seconds >= 10 else None)
        if replay:
            latest = dict(latest, replay=replay)
    return dict(latest, samples=samples, window_seconds=seconds,
                proxy_per_minute=proxy_rate, exact_per_minute=exact_rate,
                proxy_per_exact=latest['proxy_total'] / latest['exact_total'] if latest['exact_total'] else None)


_COHORT = re.compile(
    r'GPU cohort \| gen=(\d{1,12}) phase=[a-z_]+ status=complete \| '
    r'attempts=(\d{1,15})\b[^|]*?\bwall_s=(\d{1,9}(?:\.\d{1,9})?)(?=\s|$)'
)


_TUNING = re.compile(r'GPU auto-tune (trial|accepted|retained|plateau) \| batch=(\d{1,8})\b')
_REPLAY_BATCH = re.compile(r'GPU replay start \| [^|]*\| batch_candidates=(\d{1,8})\b')
BLOCK_HISTORY_LIMIT = 24


def _record_batch_event(stats, line, at):
    """Keep the actual replay width independent of a trial target or rollback."""
    replay = _REPLAY_BATCH.search(line)
    if replay and at >= stats.get('batch_at', 0):
        stats.update(batch_at=at, batch=int(replay[1]))
    tuning = _TUNING.search(line)
    if tuning and at >= stats.get('tuning_at', 0):
        stats.update(tuning_at=at, tuning=tuning[1], target=int(tuning[2]))


def block_comparison(stats):
    """Project bounded cohort history and like-for-like stability for one run."""
    blocks = stats.get('blocks', [])
    batch = stats.get('batch') or (blocks[-1]['size'] if blocks else None)
    recent = []
    for block in reversed(blocks):
        if block['size'] != batch:
            break
        recent.append(block['rate'])
    stability = 'Waiting' if not stats.get('measured_count') else 'Warming up'
    if len(recent) >= 3:
        mean = sum(recent[:3]) / 3
        stability = ('Stable' if mean and all(abs(rate - mean) <= .05 * mean for rate in recent[:3])
                     else 'Unstable')
    elif stats.get('tuning') == 'trial' and stats.get('measured_count'):
        stability = 'Testing'
    gain = None
    if recent and len(recent) < len(blocks):
        prior = blocks[-len(recent)-1]
        if prior['rate'] > 0:
            gain = 100 * (blocks[-len(recent)]['rate'] / prior['rate'] - 1)
    return dict(blocks=blocks, batch=batch, tuning=stats.get('tuning'), target=stats.get('target'),
                stability=stability, gain=gain, workload=stats.get('workload'),
                completed=stats.get('completed'), last_at=stats.get('last_at'))


def _workload_key(store, identifier):
    """Match only the exact frozen archive and worker release, without exposing inputs."""
    import hashlib
    from backend.vast.vast_provider import VastError

    path = store.directory(identifier) / 'intent.json'
    if not path.is_file() or path.is_symlink():
        return None
    try:
        intent = store.read(identifier, 'intent.json')
    except (OSError, VastError, ValueError) as exc:
        from backend.core.logging_helpers import human_log
        human_log(SERVICE, 'Cannot identify comparison workload: ' + type(exc).__name__, level='WARNING')
        return None
    bundle = intent.get('bundle_sha256')
    image, revision = intent.get('image'), intent.get('pb8_revision')
    if not (isinstance(bundle, str) and re.fullmatch('[a-f0-9]{64}', bundle) and image and revision):
        return None
    return hashlib.sha256(json.dumps([bundle, image, revision]).encode()).hexdigest()


def completed_block_stats(raw_log, sample, previous=None):
    """Accumulate completed PB9 work once across overlapping, bounded log tails."""
    stats = dict(previous or {})
    # A fresh optimizer may reuse a job's log after restarting its clock.
    elapsed = sample.get('run_seconds')
    stamp = sample['sampled_at']
    if elapsed is not None:
        started = stamp - elapsed
        if started < stats.get('started', started) - 5:
            return stats
        if started > stats.get('started', started) + 5:
            stats.clear()
        stats.setdefault('started', started)
    # Backfill the chart for existing observations without recounting totals.
    blocks = {b['generation']: b for b in stats.get('blocks', [])}
    for line in raw_log[-LOG_TAIL_BYTES:].decode('utf-8', errors='replace').splitlines():
        if not any(marker in line for marker in ('GPU cohort |', 'GPU replay start |', 'GPU auto-tune ')):
            continue
        match = _COHORT.search(line)
        when = _STAMP.match(line)
        if not when:
            continue
        try:
            at = datetime.strptime(when[1], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc).timestamp()
        except ValueError:
            continue
        if at < stats.get('started', 0) - 1:
            continue
        if not match:
            _record_batch_event(stats, line, at)
            continue
        generation, attempts, seconds = int(match[1]), int(match[2]), float(match[3])
        if attempts and seconds and not sample['proxy_total']:
            blocks[generation] = dict(generation=generation, size=attempts, seconds=seconds,
                                      rate=60 * attempts / seconds, at=at)
        if (not attempts or not seconds or at < stats.get('started', 0) - 1
                or at < stats.get('last_at', 0) or generation <= stats.get('generation', -1)):
            continue
        stats.update(generation=generation, last_at=at, count=stats.get('count', 0) + 1,
                     attempts=stats.get('attempts', 0) + attempts,
                     seconds=stats.get('seconds', 0) + seconds)
    # INFO attempts combine completed and screened work. Never invent per-block
    # completed rates from a mixed count when its split is unknown.
    stats['blocks'] = [blocks[g] for g in sorted(blocks)[-BLOCK_HISTORY_LIMIT:]]
    # PB9 attempts include screened candidates. Only split a mixed workload
    # when the progress counters align with the finished cohort boundary.
    attempts = stats.get('attempts', 0)
    screened = sample['proxy_total']
    if attempts and (not screened or sample['exact_total'] + screened == attempts):
        stats.update(measured_count=stats['count'], measured_seconds=stats['seconds'],
                     completed=attempts - screened, screened=screened)
    return stats


def with_block_rates(sample, stats):
    """Keep live counters and replay telemetry separate from finished-block rates."""
    seconds = stats.get('measured_seconds')
    exact = stats['completed'] * 60 / seconds if seconds else None
    proxy = stats['screened'] * 60 / seconds if seconds else None
    return dict(sample, exact_per_minute=exact, proxy_per_minute=proxy,
                completed_per_minute=exact, screened_per_minute=proxy,
                comparison=block_comparison(stats), finished_blocks=stats.get('measured_count', 0), finished_seconds=seconds)


def observe_throughput(store, identifier: str, raw_log: bytes) -> dict | None:
    """Persist only new observations under the job's reentrant cross-process state lock."""
    from backend.core.file_lock import advisory_file_lock

    with advisory_file_lock(store.directory(identifier) / '.state-lock'):
        state = store.read(identifier)
        previous = state.get('throughput')
        result = parse_throughput(raw_log, previous)
        changes = {'throughput': result} if result != previous else {}
        if state.get('runtime') == 'pb9' and result and result.get('counter_kind') == 'pb9_candidates':
            # Separate state survives older detached workers refreshing raw counters.
            stats = completed_block_stats(raw_log, result, state.get('pb9_block_stats'))
            if 'workload' not in stats:
                stats['workload'] = _workload_key(store, identifier)
            if stats != state.get('pb9_block_stats'):
                changes['pb9_block_stats'] = stats
            result = with_block_rates(result, stats)
            # Readers must see phase and its counters in one atomic record,
            # whether the observation comes from the controller or the browser.
            counters = dict(exact_completed=max(state.get('exact_completed', 0), result['exact_total']),
                            gpu_candidates=max(state.get('gpu_candidates', 0), result['exact_total']),
                            progress_counter_kind='pb9_candidates')
            changes.update({key: value for key, value in counters.items() if state.get(key) != value})
        if changes:
            store.update(identifier, **changes)
    return {key: value for key, value in result.items() if key != 'samples'} if result else None
