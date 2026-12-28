"""Offline statistics checks against native GPU counter log formats."""

import json

import pytest

from backend.vast.vast_throughput import parse_throughput


def line(seconds, proxy, exact, *, complete=False, reported_rate=9999.0):
    """Emit a native counter record with a deterministic UTC observation time."""
    prefix = f"2026-09-16T10:{seconds // 60:02}:{seconds % 60:02}Z INFO "
    text = (f"GPU optimization complete | generations=100 proxy={proxy} exact={exact}" if complete
            else f"GPU optimize | gen=100 proxy={proxy} ({reported_rate}/s) exact={exact} inflight=4")
    return (prefix + text + '\n').encode()


def modern_line(seconds, proxy, exact, phase='generation_complete'):
    """Emit current PB8 progress with separate seed and completed evolution counters."""
    return (f'2026-09-16T10:{seconds // 60:02}:{seconds % 60:02}Z INFO '
            f'GPU optimizer progress | gen=2 phase={phase} | '
            f'evolution_proxy_completed_run={proxy} seed_proxy=999 seed_exact=99 '
            f'evolution_exact={exact}/10000000 evolution_pending=64 front=47\n').encode()


def pb9_line(seconds, completed, screened=0):
    """Emit PB9's native candidate counters without interpreting scenario rows."""
    return (f'2026-09-16T10:{seconds // 60:02}:{seconds % 60:02}Z INFO '
            f'GPU optimizer progress | gen=4 phase=generation | completed={completed} '
            f'screened={screened} prefilter_rejected=0 pending=999 '
            f'completed/s=9999 screened/s=9999 phase_elapsed=1m run_elapsed=5m\n').encode()


def test_native_pb9_measures_completed_and_screened_candidates():
    """Only completed cumulative work drives rates, not rates, pending or GPU rows."""
    raw = pb9_line(0, 128, 10) + b'2026-09-16T10:00:30Z INFO GPU cohort | attempts=128 gpu_rows=512 wall_s=5\n' + pb9_line(60, 256, 30)
    result = parse_throughput(raw)
    assert result['counter_kind'] == 'pb9_candidates'
    assert result['exact_total'] == 256 and result['proxy_total'] == 30
    assert result['exact_per_minute'] == 128 and result['proxy_per_minute'] == 20
    assert result['proxy_per_exact'] == 30 / 256
    assert result['pending_candidates'] == 999
    assert result['native_phase'] == 'generation'
    assert parse_throughput(raw, result) == result


@pytest.mark.parametrize('pending', ['9' * 5000, '9007199254740992', '1.5', '-1'])
def test_native_pb9_invalid_pending_does_not_hide_completed_work(pending):
    """Invalid optional pending counts cannot break or misstate native progress."""
    raw = pb9_line(0, 128).replace(b'pending=999', ('pending=' + pending).encode())
    result = parse_throughput(raw)
    assert result['exact_total'] == 128
    assert 'pending_candidates' not in result


def test_native_pb9_zero_screening_and_disjoint_poll_windows():
    """Disabled screening is zero, and successive log tails keep real baselines."""
    first = parse_throughput(pb9_line(0, 128))
    assert first['exact_per_minute'] is None
    second = parse_throughput(pb9_line(60, 256), first)
    assert second['exact_per_minute'] == 128 and second['proxy_per_minute'] == 0
    assert parse_throughput(pb9_line(0, 128), second) == second
    reset = parse_throughput(pb9_line(90, 1), second)
    assert reset['exact_per_minute'] is None and len(reset['samples']) == 1


@pytest.mark.parametrize('completed,screened', [('-1', '0'), ('nan', '0'), ('2', '-1'), (str(2**54), '0')])
def test_native_pb9_invalid_counters_are_not_measurements(completed, screened):
    """Reject negative, noninteger and browser-unsafe candidate counters."""
    assert parse_throughput(pb9_line(0, completed, screened)) is None


def test_native_pb9_never_combines_pb8_counter_units():
    """Changing units starts a new baseline within a tail and across polls."""
    previous = parse_throughput(line(0, 100, 10))
    result = parse_throughput(pb9_line(60, 128, 120), previous)
    assert result['exact_per_minute'] is None and result['proxy_per_minute'] is None
    assert len(result['samples']) == 1
    result = parse_throughput(line(0, 100, 10) + pb9_line(60, 128, 120))
    assert result['exact_per_minute'] is None and len(result['samples']) == 1
    assert result['proxy_per_minute'] is None


def test_performance_summary_does_not_bridge_native_unit_changes():
    """A retained history measures the PB9 interval, never a PB8/PB9 transition."""
    from backend.vast.vast_performance import summarize
    previous = parse_throughput(line(0, 100, 10))
    native = parse_throughput(pb9_line(60, 128, 120) + pb9_line(120, 256, 140))
    result = summarize(previous['samples'] + native['samples'])
    assert result['covered_seconds'] == 60
    assert result['exact_per_minute'] == 128 and result['proxy_per_minute'] == 20


def test_current_pb8_progress_measures_completed_evolution_work():
    """Current progress uses logged work rather than seeds, pending tasks or population."""
    raw=modern_line(0,8192,64)+b'2026-09-16T10:00:00Z INFO GPU optimizer progress | gen=2 phase=generation_complete | run_elapsed=58s\n'+modern_line(60,16384,128)
    result=parse_throughput(raw)
    assert result['proxy_total']==16384 and result['exact_total']==128
    assert result['proxy_per_minute']==8192 and result['exact_per_minute']==64
    assert result['proxy_per_exact']==128 and result['window_seconds']==60


def test_current_progress_phases_resume_completion_and_legacy_logs():
    """Phase changes and terminal progress retain compatible timestamped histories."""
    previous=parse_throughput(line(0,100,10))
    current=parse_throughput(modern_line(60,700,40,'gpu_proxy'),previous)
    assert current['proxy_per_minute']==600 and current['exact_per_minute']==30
    assert parse_throughput(modern_line(0,100,10),current)==current
    final=parse_throughput(modern_line(120,1300,70,'complete'),current)
    assert final['proxy_per_minute']==600 and final['exact_per_minute']==30
    assert parse_throughput(modern_line(120,1300,70,'complete'),final)==final
    reset=parse_throughput(modern_line(150,0,0),final)
    assert reset['proxy_per_minute'] is None and reset['exact_per_minute'] is None
    assert len(reset['samples'])==1


@pytest.mark.parametrize('counters',[
    'evolution_proxy_completed_run=8192',
    'evolution_exact=64/10000000',
    'population=8192 seed_proxy=8192 seed_exact=64 evolution_pending=64',
    'evolution_proxy_completed_run=-1 evolution_exact=64/10000000',
    'evolution_proxy_completed_run=1.5 evolution_exact=64/10000000',
    'evolution_proxy_completed_run=8192 evolution_exact=-1/10000000',
    'evolution_proxy_completed_run=8192 evolution_exact=1.5/10000000',
    f'evolution_proxy_completed_run={2**54} evolution_exact=64/10000000',
])
def test_current_progress_rejects_partial_invalid_and_estimated_work(counters):
    """Only complete browser-safe native count pairs can establish a measurement."""
    assert parse_throughput(('2026-09-16T10:00:00Z INFO GPU optimizer progress | gen=1 phase=gpu_proxy | '+counters+'\n').encode()) is None


def test_rates_use_counter_deltas_not_reported_rate_or_total_runtime():
    """Use the last minute of actual counters, including nonzero resume baselines."""
    result = parse_throughput(line(0, 10000, 100) + line(30, 14000, 120)
                              + line(60, 17000, 130) + line(90, 20000, 150))
    assert result['window_seconds'] == 60
    assert result['proxy_per_minute'] == 6000
    assert result['exact_per_minute'] == 30
    assert result['proxy_per_exact'] == pytest.approx(20000 / 150)


def test_repeated_logs_and_partial_records_do_not_refresh_sample():
    """Refetching unchanged output preserves the timestamp and ignores incomplete data."""
    raw = line(0, 0, 0) + line(60, 600, 6)
    result = parse_throughput(raw)
    assert parse_throughput(raw + b'2026-09-16T10:01:20Z INFO GPU optimize | gen=100 proxy=') == result
    assert parse_throughput(raw) == result


@pytest.mark.parametrize('raw', [b'', b'[gpu-profile] {"generation":100,"population_size":1000}',
    b'2026-99-16T10:00:00Z INFO GPU optimize | gen=1 proxy=30 (2.0/s) exact=1'])
def test_missing_or_invalid_native_counters_remain_unknown(raw):
    """Population estimates and broken timestamps must not become measured work."""
    assert parse_throughput(raw) is None


@pytest.mark.parametrize('raw', [line(0, 100, 10), line(0, 100, 10) + line(5, 200, 20),
    line(0, 100, 10) + line(0, 200, 20), line(0, 100, 10) + line(60, 50, 5),
    line(60, 100, 10) + line(0, 200, 20)])
def test_insufficient_intervals_or_resets_do_not_fabricate_rates(raw):
    """Handle initial observations, clock rollback, same-second records and restarts."""
    result = parse_throughput(raw)
    assert result['proxy_per_minute'] == 9999 * 60
    assert result['exact_per_minute'] is None


def test_zero_work_is_a_valid_measurement_and_zero_exact_has_no_ratio():
    """Measured idle intervals are zero; division by zero is unavailable."""
    result = parse_throughput(line(0, 100, 0, reported_rate=0.0) + line(60, 100, 0, reported_rate=0.0))
    assert result['proxy_per_minute'] == result['exact_per_minute'] == 0
    assert result['proxy_per_exact'] is None


def test_completion_and_sparse_log_interval_are_preserved():
    """A final counter line measures a real longer interval without extrapolating a minute."""
    result = parse_throughput(line(0, 100, 10) + line(180, 1000, 100, complete=True))
    assert result['window_seconds'] == 180
    assert result['proxy_per_minute'] == 300
    assert result['exact_per_minute'] == 30


def test_counter_input_is_bounded_and_browser_safe():
    """Ignore oversized counts and old samples outside the bounded tail."""
    assert parse_throughput(line(0, 2**54, 1)) is None
    raw = line(0, 100, 10) + b'x' * (512 * 1024) + b'\n' + line(60, 200, 20)
    assert parse_throughput(raw)['exact_per_minute'] is None


def test_counter_pair_survives_more_than_64_kib_of_intervening_log():
    """Read the longer synchronized tail to retain a valid earlier baseline."""
    raw = line(0, 100, 10) + b'x' * (70 * 1024) + b'\n' + line(60, 700, 40)
    result = parse_throughput(raw)
    assert result['proxy_per_minute'] == 600
    assert result['exact_per_minute'] == 30


def test_disjoint_tails_preserve_rates_and_reject_delayed_snapshots():
    """A replacement log tail can be joined to earlier counters without refreshing old data."""
    first = parse_throughput(line(0, 100, 10))
    second = parse_throughput(line(60, 700, 40), first)
    assert second['proxy_per_minute'] == 600
    assert second['exact_per_minute'] == 30
    assert parse_throughput(line(0, 100, 10), second) == second
    assert parse_throughput(line(60, 700, 40), second) == second
    assert parse_throughput(b'partial output', second) == second
    reset = parse_throughput(line(90, 10, 0), second)
    assert reset['proxy_per_minute'] == 9999 * 60
    assert len(reset['samples']) == 1


def test_native_exact_progress_and_last_proxy_rate_survive_sparse_gpu_summaries():
    """One native GPU rate and frequent CPU completions remain useful between generations."""
    def progress(seconds, exact):
        """Emit one cumulative native Exact progress event."""
        stamp = f"2026-09-16T10:{seconds // 60:02}:{seconds % 60:02}Z INFO [gpu-profile] "
        return (stamp + json.dumps({'event': 'exact_progress', 'exact_completed': exact}) + '\n').encode()

    first = parse_throughput(line(0, 8192, 0, reported_rate=47.1)
                             + progress(30, 10) + progress(60, 30))
    assert first['proxy_total'] == 8192
    assert first['exact_total'] == 30
    assert first['proxy_per_minute'] == 2826
    assert first['exact_per_minute'] == 30
    assert first['proxy_per_exact'] == pytest.approx(8192 / 30)
    second = parse_throughput(progress(90, 45), first)
    assert second['proxy_per_minute'] == 2826
    assert second['exact_per_minute'] == 35
    assert second['exact_total'] == 45
    stalled = parse_throughput(progress(180, 45), second)
    assert stalled['proxy_per_minute'] == 2826
    assert stalled['exact_per_minute'] == 35  # Keep the last valid rate during a quiet interval.


def test_history_is_bounded_across_many_snapshots():
    """The persisted job record cannot grow with run duration."""
    result = None
    for second in range(200):
        result = parse_throughput(line(second, second * 100, second), result)
    assert len(result['samples']) == 128
    assert result['window_seconds'] == 60
    assert result['proxy_per_minute'] == 6000


def test_observations_survive_store_reconstruction_without_duplicate_writes(tmp_path):
    """Repeated polls are read-only; new measurements preserve unrelated job state."""
    from backend.core.secure_files import ensure_private_directory
    from backend.vast.vast_jobs import JobStore, write_json
    from backend.vast.vast_throughput import observe_throughput
    store = JobStore(tmp_path)
    identifier = 'd' * 32
    folder = ensure_private_directory(tmp_path / 'jobs' / identifier)
    write_json(folder / 'state.json', {'id':identifier, 'status':'running'})
    first = observe_throughput(store, identifier, line(0, 100, 10))
    assert 'samples' not in first
    generation = store.read(identifier)['generation']
    assert observe_throughput(store, identifier, line(0, 100, 10)) == first
    assert store.read(identifier)['generation'] == generation
    store.update(identifier, stop_requested=True)
    second = observe_throughput(JobStore(tmp_path), identifier, line(60, 700, 40))
    assert second['proxy_per_minute'] == 600
    assert store.read(identifier)['stop_requested'] is True
    assert store.read(identifier)['status'] == 'running'


def test_native_phase_and_counters_are_published_in_one_record(tmp_path, monkeypatch):
    """Lock-free readers never see the new phase paired with an older candidate count."""
    from backend.core.secure_files import ensure_private_directory
    from backend.vast.vast_jobs import JobStore, write_json
    from backend.vast.vast_throughput import observe_throughput
    store = JobStore(tmp_path)
    identifier = 'e' * 32
    folder = ensure_private_directory(tmp_path / 'jobs' / identifier)
    write_json(folder / 'state.json', {'id': identifier, 'status': 'running',
        'runtime': 'pb9', 'exact_completed': 0, 'gpu_candidates': 0,
        'stop_requested': True})
    published = []
    original = store.update

    def capture(*args, **changes):
        """Read each atomically published record as another consumer would."""
        result = original(*args, **changes)
        published.append(store.read(identifier))
        return result

    monkeypatch.setattr(store, 'update', capture)
    raw = b'2026-11-25T22:15:00Z INFO GPU optimizer progress | gen=0 phase=seeds | completed=1024 screened=0 pending=7168\n'
    assert observe_throughput(store, identifier, raw)['native_phase'] == 'seeds'
    assert len(published) == 1
    assert published[0]['throughput']['native_phase'] == 'seeds'
    assert published[0]['exact_completed'] == 1024
    assert published[0]['gpu_candidates'] == 1024
    assert published[0]['stop_requested']
    observe_throughput(store, identifier, raw)
    assert len(published) == 1


def test_overlapping_multi_line_tails_keep_earlier_persisted_baseline():
    """Parsing several current lines must not shadow the previous persisted history."""
    previous = parse_throughput(line(0, 0, 0) + line(30, 300, 30))
    result = parse_throughput(line(30, 300, 30) + line(60, 600, 60), previous)
    assert result['window_seconds'] == 60
    assert len(result['samples']) == 3
    assert result['proxy_per_minute'] == 600


def test_pb9_run_average_survives_batch_jump_and_quiet_minutes():
    """One posted cohort must never masquerade as a one-minute rate."""
    raw = pb9_line(0, 1024) + pb9_line(60, 2048).replace(
        b'completed/s=9999 screened/s=9999 phase_elapsed=1m run_elapsed=5m',
        b'completed/s=0.5246 screened/s=0.0000 run_elapsed=1h05m04s')
    first = parse_throughput(raw)
    assert first['exact_per_minute'] == pytest.approx(31.476)
    assert first['run_seconds'] == 3904
    assert first['proxy_per_minute'] == 0
    quiet = parse_throughput(pb9_line(120, 2048).replace(b'completed/s=9999', b'completed/s=0.5166'), first)
    assert quiet['exact_per_minute'] == pytest.approx(30.996)
    assert parse_throughput(pb9_line(180, 2048), quiet)['exact_per_minute'] == 0


def test_pb9_replay_is_independent_of_candidate_samples():
    """Replay progress, completion and the next scenario may arrive between counters."""
    line = b'2026-09-16T10:00:30Z INFO GPU replay progress | phase=gpu_backtest group=1/1 replay=14 | progress=28.0% eta_batch=2m36s\n'
    first = parse_throughput(pb9_line(0, 1024))
    result = parse_throughput(line, first)
    assert result['replay']['eta_seconds'] == 156
    assert result['replay']['percent'] == 28
    assert result['samples'] == first['samples']
    done = parse_throughput(line.replace(b'progress |', b'complete |').replace(b'28.0%', b'100%'), result)
    assert done['replay']['complete'] and 'eta_seconds' not in done['replay']
    new = parse_throughput(line.replace(b'progress |', b'start |').replace(b'replay=14', b'replay=15'), done)
    assert new['replay']['id'] == 15 and new['replay']['percent'] == 0
    assert 'eta_seconds' not in new['replay']
    assert 'replay' not in parse_throughput(pb9_line(60, 0), new)


def _cohort(gen, attempts, seconds, minute):
    """Return an actual PB9 INFO cohort line, including its elapsed wall time."""
    return (f'2026-09-16T10:{minute:02}:00Z INFO GPU cohort | gen={gen} phase=generation '
            f'status=complete | attempts={attempts} prefilter=0 gpu_rows={attempts*6} wall_s={seconds}\n').encode()


def test_finished_blocks_ignore_pending_time_and_partial_candidates(tmp_path):
    """Hold rates across overlapping tails, old runner writes and incomplete work."""
    from backend.core.secure_files import ensure_private_directory
    from backend.vast.vast_jobs import JobStore, write_json
    from backend.vast.vast_throughput import observe_throughput
    store = JobStore(tmp_path)
    identifier = 'a' * 32
    folder = ensure_private_directory(tmp_path / 'jobs' / identifier)
    write_json(folder / 'state.json', dict(id=identifier, runtime='pb9', status='running'))
    def progress(minutes, count):
        """Keep the same optimizer start across snapshots."""
        return pb9_line(minutes * 60, count).replace(b'run_elapsed=5m', f'run_elapsed={minutes}m'.encode())
    first = progress(1, 0)
    assert observe_throughput(store, identifier, first)['exact_per_minute'] is None
    raw = first + _cohort(0, 1024, 1800, 30) + progress(31, 1024)
    result = observe_throughput(store, identifier, raw)
    assert result['exact_per_minute'] == pytest.approx(1024 / 30)
    assert observe_throughput(store, identifier, raw) == result
    partial = progress(40, 1536)
    store.update(identifier, throughput=parse_throughput(partial))
    held = observe_throughput(store, identifier, partial)
    assert held['exact_total'] == 1536 and held['exact_per_minute'] == result['exact_per_minute']
    last = _cohort(1, 0, 20, 41) + _cohort(2, 512, 600, 42)
    last += _cohort(3, 800, 100, 43).replace(b'status=complete', b'status=cancelled')
    changed = observe_throughput(store, identifier, last + progress(44, 1536))
    assert changed['finished_blocks'] == 2
    assert changed['exact_per_minute'] == pytest.approx(1536 / 40)
    assert observe_throughput(store, identifier, raw)['exact_per_minute'] == changed['exact_per_minute']
    reset = observe_throughput(store, identifier, progress(45, 0).replace(b'45m', b'0s'))
    assert reset['finished_blocks'] == 0 and reset['exact_per_minute'] is None


def test_finished_block_screening_is_not_counted_as_completed():
    """Native attempts include screening, so match the counters before splitting."""
    from backend.vast.vast_throughput import completed_block_stats, with_block_rates
    sample = parse_throughput(pb9_line(300, 100, 20))
    stats = completed_block_stats(_cohort(0, 120, 300, 5), sample)
    measured = with_block_rates(sample, stats)
    assert measured['exact_per_minute'] == 20
    assert measured['proxy_per_minute'] == 4


def test_comparison_replays_trials_backfill_and_stability():
    """Backfill old totals, distinguish trial targets, and never recount a rotated tail."""
    from backend.vast.vast_throughput import block_comparison, completed_block_stats
    sample = parse_throughput(pb9_line(300, 300))
    raw = b''.join(_cohort(i, 100, sec, i+1) for i, sec in enumerate([60, 61, 59]))
    old = dict(generation=2, count=3, attempts=300, seconds=180)
    stats = completed_block_stats(raw, sample, old)
    assert stats['count'] == len(stats['blocks']) == 3
    assert block_comparison(stats)['stability'] == 'Stable'
    trial = b'2026-09-16T10:04:00Z INFO GPU auto-tune trial | batch=200 previous=100 reason=throughput_probe\n'
    stats = completed_block_stats(raw + trial, sample, stats)
    result = block_comparison(stats)
    assert result['batch'] == 100 and result['target'] == 200 and result['tuning'] == 'trial'
    start = b'2026-09-16T10:04:10Z INFO GPU replay start | phase=gpu_backtest group=1/1 replay=5 | batch_candidates=200 history_bars=123\n'
    stats = completed_block_stats(start, sample, stats)
    assert block_comparison(stats)['stability'] == 'Testing'
    assert block_comparison(stats)['batch'] == 200
    stats = completed_block_stats(_cohort(3, 200, 100, 5), sample, stats)
    assert block_comparison(stats)['gain'] == pytest.approx(18)
    assert completed_block_stats(raw + trial, sample, stats) == stats
    decision = b'2026-09-16T10:05:01Z INFO GPU auto-tune retained | batch=100 trial_batch=200\n'
    result = block_comparison(completed_block_stats(decision, sample, stats))
    assert result['target'] == 100 and result['tuning'] == 'retained'


def test_comparison_history_bounded_and_unstable():
    """Detect variable speed and keep a bounded series without trimming totals."""
    from backend.vast.vast_throughput import block_comparison, completed_block_stats, BLOCK_HISTORY_LIMIT
    sample = parse_throughput(pb9_line(1800, 3000).replace(b'run_elapsed=5m', b'run_elapsed=30m'))
    raw = b''.join(_cohort(i, 100, 60 if i%2 else 30, i+1) for i in range(30))
    stats = completed_block_stats(raw, sample)
    assert stats['count'] == 30 and len(stats['blocks']) == BLOCK_HISTORY_LIMIT
    assert block_comparison(stats)['stability'] == 'Unstable'
    assert completed_block_stats(raw, sample, stats) == stats


def test_comparison_keeps_only_latest_tuning_decision():
    """Legacy details do not leak into the compact comparison on repeated reads."""
    from backend.vast.vast_throughput import block_comparison, completed_block_stats
    sample = parse_throughput(pb9_line(300, 300))
    event = b'2026-09-16T10:02:04Z INFO GPU auto-tune trial | batch=5120 previous=4096\n'
    raw = event * 2 + _cohort(7, 6144, 100, 3) + event.replace(b'02:04', b'03:05').replace(b'trial', b'retained')
    stats = completed_block_stats(raw, sample)
    assert completed_block_stats(raw, sample, stats) == stats
    result = block_comparison(dict(stats, scenario_states={'old': {}}, tuning_pending=[1]))
    assert result['tuning'] == 'retained' and result['target'] == 5120
    assert not {'scenarios', 'tuning_round', 'tuning_pending'}.intersection(result)
