"""Isolated SQLite history, workload identity, sampling and lifecycle regression tests."""
import copy
import hashlib
import json
from pathlib import Path
import threading
import time

import numpy as np
import pytest

from backend.vast import vast_performance as performance
from backend.pb8.pb8_config import save_prepared_pb8_config
from backend.core.secure_files import ensure_private_directory
from backend.vast.vast_jobs import IMAGE, REVISION, JobStore, write_json


@pytest.fixture
def bundle(tmp_path, monkeypatch):
    """Create actual tiny candle snapshots with a mocked canonical config loader."""
    store = JobStore(tmp_path / 'vast')
    configs = {}
    monkeypatch.setattr(performance, 'load_config', lambda path: copy.deepcopy(configs[str(path)]))
    monkeypatch.setattr("backend.pb8.pb8_config.load_pb8_config", performance.load_config)

    def create(character='a', workers=4, seed=7, candles=10):
        """Build a frozen test job and same-dataset-independent rental metadata."""
        identifier = character * 32
        folder = ensure_private_directory(store.root / 'jobs' / identifier)
        input_dir = ensure_private_directory(folder / 'input')
        path = input_dir / 'ohlcv/binance/1m/BTC_USDT:USDT/2026-01-01.npz'
        ensure_private_directory(path.parent)
        np.savez_compressed(path, candles=np.zeros((candles, 6)))
        config = {'config_version':'v8.6.0', 'pbgui': {'private':'do-not-persist'}, 'live': {'user':'private-user', 'approved_coins':{'long':['BTC'], 'short':[]}},
                  'bot':{'long':{'n_positions':1}},
                  'backtest':{'ohlcv_source_dir':'/work/jobs/' + identifier, 'exchanges':['binance'],
                              'start_date':'2026-01-01', 'end_date':'2026-02-01', 'scenarios':[]},
                  'optimize':{'n_cpus':workers, 'seed':seed, 'iters':512, 'backend':'gpu',
                              'population_size':1024, 'bounds':{'foo':[0,1]}, 'scoring':[{'metric':'adg'}],
                              'gpu':{'exact_workers':workers, 'private_token':'do-not-persist'}}}
        save_prepared_pb8_config(config, input_dir / 'optimize.json')
        configs[str(input_dir / 'optimize.json')] = config
        write_json(input_dir / 'manifest.json', {'pb8_revision':REVISION,
            'config_sha256':hashlib.sha256((input_dir/'optimize.json').read_bytes()).hexdigest(),
            'files':[{'path':str(path.relative_to(input_dir)), 'bytes':path.stat().st_size,
                      'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}]})
        write_json(folder / 'state.json', {'id':identifier, 'status':'running', 'generation':1,
            'config_name':'test', 'created_at':1000, 'setup_started_at':1000, 'workers':workers,
            'cpu_allocation_resolved':True})
        write_json(folder / 'intent.json', {'image':IMAGE, 'deadline':9999999999,
            'offer':{'gpu_name':'Test GPU', 'machine_id':workers, 'cpu_cores':workers, 'price_hour_usd':.5}})
        return store.read(identifier)
    return store, create


def counters(stamp, proxy, exact):
    """Return a complete native observation without estimated population counters."""
    return {'sampled_at':stamp, 'proxy_total':proxy, 'exact_total':exact}


def _native_bundle(bundle, monkeypatch, *, selector=None):
    """Build a checksum-verified historical PB9 snapshot that no current helper may load."""
    from backend.pb9 import pb9_config
    from backend.vast import vast_pb9
    store, create = bundle
    row = create()
    row = store.update(row['id'], runtime='pb9')
    folder = store.directory(row['id']) / 'input'
    path = folder / 'optimize.json'
    document = json.loads(path.read_text())
    document['config_version'] = 'v9.0.0'
    document['bot'] = {
        'global': {'universe': {'approved_coins': ['BTC', 'ETH'] if selector is None else selector,
                                'ignored_coins': ['ETH']}},
        'portfolio': {'strategy_kind': 'historical_strategy'},
        'long': {}, 'short': {'enabled': False},
    }
    # Frozen historical values may be rejected by a newer native schema. History
    # must inspect exactly these recorded values rather than normalize them.
    path.write_text(json.dumps(document))
    manifest = store.read(row['id'], 'input/manifest.json')
    manifest['config_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
    write_json(folder / 'manifest.json', manifest)
    monkeypatch.setattr(vast_pb9, '_adapter', lambda: pytest.fail('Native adapter invoked for history'))
    monkeypatch.setattr(pb9_config, '_run_helper', lambda *a, **k: pytest.fail('Config helper invoked for history'))
    monkeypatch.setattr(performance, 'load_config', lambda *a: pytest.fail('PB8 loader invoked for PB9 history'))
    return store, row, path


def test_pb9_history_metadata_never_validates_frozen_config(bundle, monkeypatch):
    """Performance collection is independent of current PB9 schema/runtime availability."""
    store, row, path = _native_bundle(bundle, monkeypatch)
    before = path.read_bytes()
    workload = performance.workload_metadata(store, row, IMAGE)
    assert workload['fingerprint']
    assert workload['runtime'] == 'pb9'
    assert workload['coins'] == ['BTC']
    assert workload['coin_count'] == 1
    assert workload['exported_candles'] == 10
    assert workload['estimated_coin_candles'] is None
    assert path.read_bytes() == before


def test_pb9_history_dynamic_selectors_remain_unknown(bundle, monkeypatch):
    """A recorded selector such as all is never mistaken for individual coin letters."""
    store, row, _ = _native_bundle(bundle, monkeypatch, selector='all')
    workload = performance.workload_metadata(store, row, IMAGE)
    assert workload['fingerprint']
    assert workload['coins'] == []
    assert workload['coin_count'] is None


@pytest.mark.parametrize('status', ['running', 'completed'])
def test_pb9_collector_retains_metadata_without_repeated_runtime_work(bundle, monkeypatch, tmp_path, status):
    """Subsequent scans reuse recorded frozen identity for active and terminal jobs."""
    store, row, _ = _native_bundle(bundle, monkeypatch)
    row = store.update(row['id'], status=status)
    history = performance.PerformanceHistory(store.root)
    first = performance.collect_run(store, history, row, tmp_path / 'logs')
    assert first['fingerprint']
    monkeypatch.setattr(performance, 'workload_metadata', lambda *a: pytest.fail('Metadata rescanned'))
    second = performance.collect_run(store, history, row, tmp_path / 'logs')
    assert second['fingerprint'] == first['fingerprint']
    assert second['workload']['runtime'] == 'pb9'


def test_pb9_history_checks_hash_and_honors_shutdown(bundle, monkeypatch):
    """Native history refuses modified frozen bytes and stops before collecting metadata."""
    store, row, path = _native_bundle(bundle, monkeypatch)
    before = path.read_bytes()
    path.write_bytes(before + b' ')
    assert performance.workload_metadata(store, row, IMAGE)['reason'] == 'Frozen config checksum mismatch'
    path.write_bytes(before)
    stopped = threading.Event()
    stopped.set()
    with pytest.raises(InterruptedError):
        performance.workload_metadata(store, row, IMAGE, stopped)


def run(identifier='a', fingerprint='f'*64):
    """Build a public run payload with only allowlisted hardware information."""
    return {'id':identifier*32, 'captured_at':time.time(), 'config_name':'test', 'status':'completed',
            'workload':{'fingerprint':fingerprint}, 'hardware':{'price_hour_usd':.5}, 'created_at':900}


def test_identical_workloads_ignore_host_cpu_and_transient_paths(bundle):
    """Different allocations are comparison axes, while seed and data alter identity."""
    store, create = bundle
    a = performance.workload_metadata(store, create('a', workers=4), IMAGE)
    b = performance.workload_metadata(store, create('b', workers=16), IMAGE)
    assert a['fingerprint'] == b['fingerprint']
    assert a['exported_candles'] == 10 and a['consumed_candles'] is None
    assert a['scenario_count'] == a['coin_count'] == a['parameter_count'] == 1
    assert 'do-not-persist' not in json.dumps(a)
    assert performance.workload_metadata(store, create('c', seed=8), IMAGE)['fingerprint'] != a['fingerprint']
    assert performance.workload_metadata(store, create('d', candles=20), IMAGE)['fingerprint'] != a['fingerprint']
    assert performance.workload_metadata(store, store.read('a'*32), 'other-image')['fingerprint'] != a['fingerprint']


def test_invalid_manifest_cannot_read_outside_job(bundle, tmp_path):
    """Traversal and unknown snapshots cannot be marked as verified workloads."""
    store, create = bundle
    row = create()
    folder = store.directory(row['id'])
    manifest = store.read(row['id'], 'input/manifest.json')
    manifest['files'][0]['path'] = '../../outside.npz'
    write_json(folder / 'input/manifest.json', manifest)
    assert performance.workload_metadata(store, row, IMAGE)['fingerprint'] is None
    (folder / 'input/optimize.json').write_text('tampered')
    assert performance.workload_metadata(store, row, IMAGE)['reason'] == 'Frozen config checksum mismatch'


def test_history_survives_job_removal_and_database_reopen(tmp_path):
    """The history owns copies and does not require surviving queue records."""
    history = performance.PerformanceHistory(tmp_path / 'vast')
    history.record(run(), [counters(1000, 1000, 100), counters(1060, 7000, 160)])
    reopened = performance.PerformanceHistory(tmp_path / 'vast')
    row = reopened.get('a'*32)
    assert row['summary']['proxy_per_minute'] == 6000
    assert row['summary']['exact_per_minute'] == 60
    assert row['summary']['exact_per_usd'] == 7200
    assert reopened.list_runs()['total'] == 1
    assert reopened.series('a'*32)['counter'][-1]['exact_total'] == 160
    assert (history.path.stat().st_mode & 0o777) == 0o600


def test_duplicate_and_stale_observations_do_not_add_work(tmp_path):
    """Per-minute UPSERT keeps newer counters and repeated imports remain idempotent."""
    history = performance.PerformanceHistory(tmp_path)
    samples = [counters(1000, 1000, 100), counters(1060, 7000, 160)]
    history.record(run(), samples)
    history.record(run(), samples)
    history.record(run(), [counters(1050, 10, 1)])
    assert len(history.series('a'*32)['counter']) == 2
    assert history.get('a'*32)['summary']['proxy_per_minute'] == 6000


def test_weighted_average_resets_and_sparse_intervals():
    """Average counts over seconds, not unweighted rate means or across restarts."""
    result = performance.summarize([counters(0, 0, 0), counters(60, 600, 60),
        counters(180, 6600, 180), counters(240, 0, 0), counters(300, 600, 60)])
    assert result['proxy_per_minute'] == 1800  # 7200 across 240 measured seconds.
    assert result['exact_per_minute'] == 60
    assert result['proxy_rate_min'] == 600 and result['proxy_rate_max'] == 3000


def test_concurrent_records_and_workload_pagination(tmp_path):
    """Concurrent collectors retain distinct runs and filter exact workload groups."""
    history = performance.PerformanceHistory(tmp_path)
    errors = []
    def write(character):
        """Record independently and expose any thread failure to pytest."""
        try:
            history.record(run(character), [counters(1000, 1, 1)])
        except Exception as exc:
            errors.append(exc)
    threads = [threading.Thread(target=write, args=(character,)) for character in 'abcdef']
    for thread in threads: thread.start()
    for thread in threads: thread.join()
    assert not errors
    assert history.list_runs(limit=2)['total'] == 6
    assert len(history.list_runs(limit=2, offset=2)['runs']) == 2
    assert history.list_runs(fingerprint='0'*64)['total'] == 0


@pytest.mark.parametrize('status', ['ready', 'preparing', 'completed', 'failed', 'cancelled'])
def test_idle_collector_leaves_old_and_prepared_jobs_alone(bundle, tmp_path, monkeypatch, status):
    """No workload parsing or performance database activity occurs for idle job history."""
    store, create = bundle
    row = create()
    store.update(row['id'], status=status)
    collector = performance.PerformanceCollector(store, tmp_path / 'logs')
    reads, read = [], store.read

    def counted(identifier, filename='state.json'):
        """Only one initial state decode is allowed while an inactive job stays unchanged."""
        reads.append(filename)
        return read(identifier, filename)

    monkeypatch.setattr(store, 'read', counted)
    monkeypatch.setattr(performance, 'workload_metadata',
                        lambda *args: pytest.fail('Idle collector parsed frozen inputs'))
    for _ in range(4):
        collector.scan()
    assert reads == ['state.json']
    assert not collector.history.path.exists()
    assert not collector._tracked


def test_idle_collector_wakes_for_running_job_and_finalizes_once(bundle, tmp_path, monkeypatch):
    """Queue transitions resume sampling automatically; unknown fingerprints cannot rescan history."""
    store, create = bundle
    row = create()
    store.update(row['id'], status='ready')
    collector = performance.PerformanceCollector(store, tmp_path / 'logs')
    samples, collect = [], performance.collect_run

    def counted(*args):
        """Observe actual successful recordings without replacing persistence."""
        samples.append(args[2]['status'])
        return collect(*args)

    monkeypatch.setattr(performance, 'collect_run', counted)
    monkeypatch.setattr(performance, 'workload_metadata', lambda *args: {
        'fingerprint': None, 'reason': 'Unresolved selectors', 'estimated_coin_candles': None})
    collector.scan()
    assert samples == []
    store.update(row['id'], status='running')
    collector.scan()
    store.update(row['id'], status='completed')
    collector.scan()
    assert collector.history.get(row['id'])['status'] == 'completed'
    for _ in range(3):
        collector.scan()
    assert samples == ['running', 'completed']
    assert not collector._tracked


def test_idle_inventory_detects_new_job_and_releases_deleted_identities(bundle, tmp_path):
    """An all-idle inventory cannot hide a newly created active job or retain deleted entries."""
    import shutil
    store, create = bundle
    old = create()
    store.update(old['id'], status='completed')
    collector = performance.PerformanceCollector(store, tmp_path / 'logs')
    collector.scan()
    new = create('b')
    collector.scan()
    assert collector.history.get(new['id'])['status'] == 'running'
    shutil.rmtree(store.directory(old['id']))
    collector.scan()
    assert old['id'] not in collector._idle_states
    collector.stop()
    collector.join()
    assert not collector._idle_states and not collector._tracked


def test_inactive_state_edit_with_restored_mtime_is_rechecked(bundle, tmp_path, monkeypatch):
    """An in-place same-size state update cannot be hidden by the inactive identity cache."""
    import os
    store, create = bundle
    row = create()
    row = store.update(row['id'], status='completed')
    collector = performance.PerformanceCollector(store, tmp_path / 'logs')
    collector.scan()
    path = store.directory(row['id']) / 'state.json'
    before = path.stat()
    content = path.read_text()
    assert '"generation": 2' in content
    path.write_text(content.replace('"generation": 2', '"generation": 3'))
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    reads, read = [], store.read

    def counted(identifier, filename='state.json'):
        """Record only state revalidation, not workload or historical reads."""
        reads.append(filename)
        return read(identifier, filename)

    monkeypatch.setattr(store, 'read', counted)
    collector.scan()
    collector.scan()
    assert reads == ['state.json']
    assert not collector.history.path.exists()


def test_restart_recovers_unfinished_observation_without_resampling_completed_history(bundle, tmp_path, monkeypatch):
    """An API restart preserves final recording for work previously seen running."""
    store, create = bundle
    row = create()
    first = performance.PerformanceCollector(store, tmp_path / 'logs')
    first.scan()
    store.update(row['id'], status='completed')
    second = performance.PerformanceCollector(store, tmp_path / 'logs')
    second.scan()
    assert second.history.get(row['id'])['status'] == 'completed'
    third = performance.PerformanceCollector(store, tmp_path / 'logs')
    monkeypatch.setattr(performance, 'collect_run',
                        lambda *args: pytest.fail('Restart recollected completed history'))
    third.scan()
    third.scan()


def test_failed_final_recording_remains_owned_for_retry(bundle, tmp_path, monkeypatch):
    """Only a successful final write makes a formerly active job idle."""
    store, create = bundle
    row = create()
    collector = performance.PerformanceCollector(store, tmp_path / 'logs')
    collector.scan()
    store.update(row['id'], status='completed')
    collect, attempts = performance.collect_run, []

    def transient(*args):
        """Fail the first final write, then persist the same current job normally."""
        attempts.append(1)
        if len(attempts) == 1:
            raise OSError('Synthetic temporary write failure')
        return collect(*args)

    monkeypatch.setattr(performance, 'collect_run', transient)
    collector.scan()
    assert row['id'] in collector._tracked
    collector.scan()
    collector.scan()
    assert len(attempts) == 2 and not collector._tracked


def test_collector_records_without_browser_and_retains_deleted_runs(bundle, tmp_path, monkeypatch):
    """Scan locally, retain workload metadata, and join promptly on shutdown."""
    store, create = bundle
    row = create()
    logs = tmp_path / 'logs'; logs.mkdir()
    (logs / ('vast_' + row['id'] + '.log')).write_text(
        '2026-09-16T10:00:00Z INFO GPU optimize | gen=1 proxy=100 (1.0/s) exact=10 inflight=0\n'
        '2026-09-16T10:01:00Z INFO GPU optimize | gen=2 proxy=700 (1.0/s) exact=40 inflight=0\n')
    collector = performance.PerformanceCollector(store, logs, interval=60)
    collector.scan()
    retained = collector.history.get(row['id'])
    assert retained['summary']['proxy_per_minute'] == 600
    assert retained['workload']['fingerprint']
    assert collector.history.series(row['id'])['telemetry'][0]['phase'] == 'running'
    store.update(row['id'], status='completed', deleted_at=time.time())
    collector.scan()
    assert collector.history.get(row['id'])['status'] == 'completed'
    called = threading.Event()
    monkeypatch.setattr(collector, 'scan', called.set)
    collector.start(); assert called.wait(2)
    collector.stop(); collector.join(); collector.join()
    assert collector.thread is None


def test_database_rejects_symlinks(tmp_path):
    """A database path cannot redirect history writes outside its owned root."""
    target = tmp_path / 'outside'; target.write_text('untouched')
    root = tmp_path / 'vast'; root.mkdir()
    (root / 'performance.sqlite3').symlink_to(target)
    with pytest.raises(RuntimeError):
        performance.PerformanceHistory(root).list_runs()
    assert target.read_text() == 'untouched'


def test_delayed_collector_cannot_overwrite_newer_terminal_state(tmp_path):
    """Database transactions preserve the newest source generation across collectors."""
    history = performance.PerformanceHistory(tmp_path)
    newest = dict(run(), status='completed', source_generation=20)
    history.record(newest, [counters(1000, 100, 10), counters(1060, 700, 40)])
    stale = dict(run(), status='running', source_generation=10)
    history.record(stale, [counters(1000, 100, 10)])
    assert history.get('a'*32)['status'] == 'completed'
    assert history.get('a'*32)['source_generation'] == 20


@pytest.mark.parametrize('field,value', [('seed',9), ('population_size',2048), ('scoring',[{'metric':'sharpe'}]), ('bounds',{'foo':[0,2]})])
def test_optimizer_complexity_changes_split_comparison_groups(bundle, monkeypatch, field, value):
    """Algorithm workload settings remain part of the fingerprint."""
    store, create = bundle
    row = create()
    before = performance.workload_metadata(store, row, IMAGE)['fingerprint']
    original = performance.load_config
    def modified(path):
        """Simulate a canonical configuration with a different optimizer task."""
        config = original(path); config['optimize'][field] = value
        return config
    monkeypatch.setattr(performance, 'load_config', modified)
    assert performance.workload_metadata(store, row, IMAGE)['fingerprint'] != before


def test_collector_phase_snapshots_do_not_manufacture_utilization(bundle, tmp_path):
    """Provisioning and old metrics remain visible as phases with unknown utilization."""
    store, create = bundle
    row = create()
    store.update(row['id'], status='provisioning', runtime_metrics={'available':True,'sampled_at':1,'gpu_percent':99})
    history = performance.PerformanceHistory(store.root)
    performance.collect_run(store, history, store.read(row['id']), tmp_path / 'missing-logs')
    samples = history.series(row['id'])['telemetry']
    assert samples[0]['phase'] == 'provisioning' and samples[0]['gpu_percent'] is None
    performance.collect_run(store, history, store.read(row['id']), tmp_path / 'missing-logs')
    assert history.series(row['id'])['telemetry'] == samples


def test_collector_retains_applied_gpu_tuning_profile(bundle, tmp_path):
    """History binds measured throughput to the immutable execution profile."""
    store, create = bundle
    row = create()
    tuning = {'schema_version': 1, 'automatic': {'population_size': 8192},
              'fingerprint': 'f' * 64}
    store.update(row['id'], gpu_tuning=tuning)
    history = performance.PerformanceHistory(store.root)
    result = performance.collect_run(
        store, history, store.read(row['id']), tmp_path / 'missing-logs'
    )
    assert result['gpu_tuning'] == tuning
    assert history.get(row['id'])['gpu_tuning'] == tuning


def test_bad_legacy_config_keeps_measurements_but_never_verified_identity(bundle, tmp_path, monkeypatch):
    """A broken config loader must not discard useful historical counters."""
    store, create = bundle
    row = create()
    store.update(row['id'], throughput={'samples':[counters(1000, 0, 0),counters(1060, 600, 60)]})
    def broken(path):
        """Represent an unavailable canonical config loader without running PB8."""
        raise ValueError('invalid legacy config')
    monkeypatch.setattr(performance, 'load_config', broken)
    history = performance.PerformanceHistory(store.root)
    result = performance.collect_run(store, history, store.read(row['id']), tmp_path / 'logs')
    assert result['fingerprint'] is None
    assert result['summary']['proxy_per_minute'] == 600


def test_corrupt_job_does_not_block_other_history_records(bundle, tmp_path):
    """One malformed state file cannot interrupt the collector's whole batch."""
    store, create = bundle
    good = create()
    bad = ensure_private_directory(store.root / 'jobs' / ('f'*32))
    (bad / 'state.json').write_text('{broken')
    collector = performance.PerformanceCollector(store, tmp_path / 'logs')
    collector.scan()
    assert collector.history.get(good['id'])['workload']['fingerprint']


def test_missing_rental_keeps_previously_recorded_workload_and_hardware(bundle, tmp_path):
    """A retained completed job does not depend on keeping its rental intent forever."""
    store, create = bundle
    row = create()
    history = performance.PerformanceHistory(store.root)
    first = performance.collect_run(store, history, row, tmp_path / 'logs')
    (store.directory(row['id']) / 'intent.json').unlink()
    store.update(row['id'], status='completed')
    second = performance.collect_run(store, history, store.read(row['id']), tmp_path / 'logs')
    assert second['fingerprint'] == first['fingerprint']
    assert second['hardware'] == first['hardware']


def test_legacy_history_estimate_uses_retained_snapshot(bundle):
    """Old history gains a display estimate without changing fingerprints or disk records."""
    store, create = bundle
    row = create()
    history = performance.PerformanceHistory(store.root)
    history.record(dict(row, captured_at=1000, workload={'fingerprint':'f'*64}), [])
    loaded = history.get(row['id'])
    assert loaded['workload']['estimated_coin_candles'] == 32 * 1440
    assert loaded['fingerprint'] == 'f'*64
    assert history.list_runs()['runs'][0]['workload']['estimated_coin_candles'] == 32 * 1440
    (store.directory(row['id']) / 'input/optimize.json').unlink()
    assert history.get(row['id'])['workload']['estimated_coin_candles'] is None


def test_pb9_retained_block_comparison_survives_removal(bundle, monkeypatch, tmp_path):
    """Preserve the comparison, price and last hardware sample independently of live jobs."""
    store, row, _ = _native_bundle(bundle, monkeypatch)
    identifier = row['id']
    intent = store.read(identifier, 'intent.json')
    write_json(store.directory(identifier) / 'intent.json', dict(intent, bundle_sha256='a'*64, pb8_revision='native'))
    row = store.update(identifier, status='running', started_at=10, runtime_metrics={
        'gpu_power_watts': 112, 'gpu_clock_mhz': 1375, 'sampled_at': 12, 'available': True,
        'gpu_temperature_c': 55, 'sw_power_cap': True})
    logs = tmp_path / 'logs'
    logs.mkdir(exist_ok=True)
    (logs / ('vast_' + identifier + '.log')).write_text(
        '2026-01-01T00:01:00Z INFO GPU cohort | gen=0 phase=seeds status=complete | attempts=128 wall_s=60\n'
        '2026-01-01T00:01:00Z INFO GPU optimizer progress | gen=1 phase=generation | completed=128 screened=0 run_elapsed=1m00s\n')
    history = performance.PerformanceHistory(store.root)
    performance.collect_run(store, history, row, logs)
    row = store.update(identifier, status='completed')
    performance.collect_run(store, history, row, logs)
    store.directory(identifier).rename(tmp_path / 'archived')
    retained = performance.PerformanceHistory(store.root).list_runs(runtime='pb9')['runs'][0]
    assert retained['throughput']['comparison']['blocks'][0]['rate'] == 128
    assert retained['throughput']['exact_per_minute'] == 128
    assert len(retained['throughput']['comparison']['workload']) == 64
    assert retained['hardware']['price_hour_usd'] == .5
    assert retained['runtime_metrics']['gpu_power_watts'] == 112
    assert retained['runtime_metrics']['gpu_temperature_c'] == 55
    assert retained['gpu_summary']['gpu_clock_mhz'] == 1375
    assert retained['gpu_summary']['gpu_power_watts_count'] == 1
    assert retained['gpu_summary']['sw_power_cap'] is True


def test_compact_manifest_identity(bundle, monkeypatch):
    """Bound a stripped snapshot to its saved manifest, launch settings and worker."""
    store, row, path = _native_bundle(bundle, monkeypatch)
    folder = path.parent
    (folder / 'ohlcv').rename(folder / 'offline')
    manifest = store.read(row['id'], 'input/manifest.json')
    manifest['files'].append({'path':'launch_options.json', 'bytes':2, 'sha256':'d'*64})
    write_json(folder / 'manifest.json', manifest)
    intent = {'manifest_sha256':hashlib.sha256((folder/'manifest.json').read_bytes()).hexdigest(),
              'history_multiplier':1}
    write_json(folder.parent/'intent.json', intent)
    first = performance.workload_metadata(store, row, IMAGE)
    assert first['fingerprint'] and first['data_files'] == 1
    assert first['exported_candles'] is None
    write_json(folder.parent/'intent.json', dict(intent,history_multiplier=4))
    assert performance.workload_metadata(store, row, IMAGE)['fingerprint'] != first['fingerprint']
    write_json(folder.parent/'intent.json', dict(intent,manifest_sha256='a'*64))
    assert performance.workload_metadata(store, row, IMAGE)['fingerprint'] is None


def test_numeric_archive_and_public_report(tmp_path):
    """Overlapping log tails cannot duplicate events or expose private fields."""
    from backend.vast.vast_benchmark_report import html_report, csv_report
    from backend.vast.vast_measurements import observations
    history = performance.PerformanceHistory(tmp_path)
    identifier = 'a'*32
    tail = [b'PBGUI_GPU_V2 {"kind":"hardware","ts_ms":1000,"sm_mhz":2100,"watts":90,"temp_c":47,"device_id":123,"secret":"private"}',
            b'2026-12-21T09:15:10Z INFO GPU auto-tune trial | batch=2048 reason=private',
            b'2026-12-21T09:15:12Z INFO GPU auto-tune plateau | batch=2048 ceiling=8192',
            b'PBGUI_GPU_V2 {"kind":"bad","ts_ms":1000,"watts":0}',
            b'PBGUI_GPU_V2 {invalid']
    events = list(observations(tail))
    assert len(events)==3 and 'private' not in str(events) and 'device_id' not in str(events)
    for _ in range(2):
        history.record(dict(id=identifier, captured_at=123, config_name='private', hardware={
            'gpu_name':'=HYPERLINK("private")','machine_id':987654321,'price_hour_usd':0.12},
            workload={'fingerprint':'f'*64,'runtime':'pb9'},status='completed'),
            [{'sampled_at':100,'proxy_total':0,'exact_total':0},
             {'sampled_at':160,'proxy_total':100,'exact_total':100}],events=events)
    run=history.report_run(identifier)
    assert run['observations']==dict(mhz=2100,watts=90,temp=47,trials=1,plateaus=1,plateau_batches=[2048])
    for output in (html_report([[run]]),csv_report([run])):
        assert '0.02000' in output and '2100' in output
        assert all(x not in output for x in ('private','987654321',identifier,'HYPERLINK','<script'))
    with pytest.raises(ValueError):
        html_report([[run,dict(run,fingerprint='b'*64)]])


def test_structured_pb9_headers(tmp_path):
    """Read native record-array headers without loading or executing array contents."""
    path = tmp_path / 'candles.npz'
    fields = [('ts','<i8')] + [(name,'<f4') for name in ('o','h','l','c','bv')]
    np.savez_compressed(path, candles=np.zeros(1440, dtype=fields))
    assert performance.candle_rows(path) == 1440
    np.savez_compressed(path, candles=np.zeros(1, dtype=[('ts','O')]))
    with pytest.raises(ValueError):
        performance.candle_rows(path)


def test_final_history_backfills_dropped_tail(bundle):
    """Merge the full final series once even when a live sample was already present."""
    from backend.vast.vast_measurements import observations
    store, create = bundle
    row = create()
    job = row['id']
    history = performance.PerformanceHistory(store.root)
    folder = ensure_private_directory(store.directory(job) / 'final-results')
    line = b'2026-12-21T09:15:10Z INFO GPU auto-tune trial | batch=2048\n'
    (folder/'optimizer.log').write_bytes(line+b'PBGUI_GPU_V2 {"kind":"hardware","ts_ms":42,"watts":140}\n')
    history.record(dict(row,captured_at=12,workload={},hardware={}),[],events=observations([line]))
    history.complete_series(store,job)
    history.complete_series(store,job)
    result = history.report_run(job)['observations']
    assert result['trials']==1 and result['watts']==140


def test_geometry_probe_archive(tmp_path):
    """Only retain numeric block measurements in both result and performance archives."""
    from backend.vast.vast_measurements import observations
    from backend.vast.vast_transfer import _retain_gpu_series

    root = tmp_path / 'optimize_results' / 'one'
    root.mkdir(parents=True)
    line = (b'PBGUI_GPU_V2 {"kind":"geometry","ts_ms":1234,"selected":16,"default":8,'
            b'"verified":1,"ms_8":20.5,"ms_16":17,"device_id":54,"private":"text",'
            b'"ms_64":null,"ms_4":-1,"ms_32":true,"watts":12}\n')
    (tmp_path / 'optimizer.log').write_bytes(line)
    _retain_gpu_series(tmp_path, lambda: None)
    expected = dict(selected=16, default=8, verified=1, ms_8=20.5, ms_16=17)
    assert json.loads((root / '.pbgui_gpu_v2.jsonl').read_text()) == dict(kind='geometry', ts_ms=1234, **expected)
    [(kind, stamp, data)] = observations([line])
    assert (kind, stamp, json.loads(data)) == ('geometry', 1234, expected)
