"""Optional wide PB9 calibration preserves legacy workers and rejects false evidence."""
from copy import deepcopy
import json
from pathlib import Path

import pytest

from backend.vast.vast_native_pipeline import (
    NativePipelineReader, WIDE_PROTOCOL, case_settings, failed_case,
    pipeline_decision, pipeline_plan, validate_case, validate_plan, workload_fingerprint,
)


def _row(case, rate=10):
    """Provide internally consistent complete warm cohorts without executing a job."""
    count = case['search_cohort_size'] * 100
    return dict(case, source='native_pipeline_v2', clock='monotonic_observer_v1', valid=True,
                warmup_cohorts=1, completed_cohorts=100, completed_candidates=count,
                gpu_rows=count * 4, scenario_count=4, rate_window_seconds=count / rate,
                rate_per_second=rate, dispatch_count=10, dispatch_min=1,
                dispatch_max=case['requested_batch_size'])


def _complete(failure=None):
    """Drive the real bounded planner until all requested cases are measured."""
    plan = pipeline_plan(protocol=WIDE_PROTOCOL)
    cases = {}
    for _ in range(17):
        decision = pipeline_decision(cases, plan)
        case = decision['next_case']
        if case is None:
            return plan, cases, decision
        if failure and failure(case):
            cases[case['id']] = failed_case(case, 'vram_limit', 1)
        else:
            rate = 12 if case['requested_batch_size'] == 6144 else 10
            if case['population_size'] == 8192 and case['requested_batch_size'] == 2048:
                rate = 30
            cases[case['id']] = _row(case, rate)
    pytest.fail('Wide calibration exceeded its sixteen-case bound')


def test_wide_matrix_tests_decoupled_batches_and_all_populations():
    """The actual planner must reach wide survivors at smaller execution batches."""
    plan, cases, decision = _complete()
    assert pipeline_plan()['protocol'] == 6
    assert pipeline_plan()['population_sizes'] == [128, 256, 512, 1024]
    assert plan['population_sizes'] == [128, 256, 512, 1024, 2048, 4096, 8192]
    assert len(cases) <= 16
    for batch in (1024, 2048, 4096):
        assert cases[f'p8192-b{batch}-c8192-max']['search_cohort_size'] == 8192
    assert decision['recommended_case'] == case_settings(8192, 2048)
    assert decision['stop_reason'] == 'matrix_complete'


@pytest.mark.parametrize('change', [
    {'population_sizes': [128, 256, 512, 1024]},
    {'case_timeout_seconds': 1199},
    {'batch_sizes': list(range(128, 128 + 13 * 128, 128))},
    {'batch_sizes': [128, 131072]},
    {'protocol': 8},
])
def test_wide_plan_rejects_unsupported_or_too_short_tests(change):
    """Reject an excessive matrix or insufficient warm-measurement budget upfront."""
    with pytest.raises(ValueError):
        validate_plan(dict(pipeline_plan(protocol=7), **change))


@pytest.mark.parametrize('failure', ['vram_limit', 'case_timeout'])
def test_capacity_failures_cannot_win_or_abort_remaining_wide_cases(failure):
    """Failed large cases carry no fabricated throughput and valid cases still qualify."""
    plan, cases, decision = _complete(lambda c: c['population_size'] == 8192)
    for key, value in list(cases.items()):
        if value.get('valid') is False:
            cases[key] = failed_case(case_settings(value['population_size'], value['requested_batch_size']), failure, 130)
    result = pipeline_decision(cases, plan)
    assert result == decision
    assert result['recommended_case']['population_size'] < 8192
    assert all('rate_per_second' not in row for row in cases.values() if row['valid'] is False)


def test_all_failed_widths_do_not_create_a_profile():
    """No valid physical rate means no recommendation or automatic sizing."""
    _, cases, result = _complete(lambda _: True)
    assert len(cases) == 7
    assert result == {'next_case': None, 'recommended_case': None, 'stop_reason': 'no_valid_cases'}


@pytest.mark.parametrize('change', [
    {'failure': 'invalid_evidence'}, {'rate_per_second': 1000000},
    {'exit_code': True}, {'requested_batch_size': 9999},
])
def test_failed_evidence_remains_strictly_bound_to_requested_case(change):
    """A failed capacity case must never smuggle settings or a winning rate."""
    plan = pipeline_plan(protocol=7)
    case = pipeline_decision({}, plan)['next_case']
    row = dict(failed_case(case, 'vram_limit', 1), **change)
    with pytest.raises(ValueError):
        pipeline_decision({case['id']: row}, plan)


def _cohort(generation, *, phase='generation'):
    """Write the actual native INFO grammar for one four-scenario 8192 cohort."""
    return (f'GPU cohort | gen={generation} phase={phase} status=complete | attempts=8192 '
            'prefilter=0 gpu_rows=32768 wall_s=205.000\n')


def test_wide_reader_requires_two_whole_warm_cohorts(tmp_path):
    """A single large cohort cannot qualify merely by crossing the time threshold."""
    case = case_settings(8192, 1024)
    clock = [0.0]
    reader = NativePipelineReader(case, clock=lambda: clock[0], minimum_cohorts=2)
    path = tmp_path / 'native.log'
    path.write_text(_cohort(0, phase='seeds'))
    assert reader.read(path) is None
    clock[0] = 360
    with path.open('a') as out:
        out.write('GPU replay start | batch_candidates=1024\n' + _cohort(2))
    assert reader.read(path) is None
    clock[0] = 720
    with path.open('a') as out:
        out.write('GPU replay start | batch_candidates=1024\n' + _cohort(3))
    result = reader.read(path)
    validate_case(result, case, 300, minimum_cohorts=2)
    assert result['completed_candidates'] == 16384
    assert result['rate_window_seconds'] == 720
    result['completed_cohorts'] = 1
    result['completed_candidates'] = 8192
    result['gpu_rows'] = 32768
    result['rate_per_second'] = 8192 / 720
    with pytest.raises(ValueError):
        validate_case(result, case, 300, minimum_cohorts=2)


def test_wide_plan_is_rejected_before_renting_on_old_worker(monkeypatch):
    """Published protocol-six workers must never receive an unsupported paid test."""
    from backend.vast import vast_calibration as calibration
    from backend.vast.vast_worker_profiles import worker_profile
    image = worker_profile('pb9').image
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset())
    assert not calibration.calibration_worker_available(image, protocol=7)
    with pytest.raises(ValueError, match='protocol-7 worker'):
        calibration.calibration_plan_for_runtime(pipeline_plan(protocol=7), 'pb9')
    assert calibration.calibration_plan_for_runtime(pipeline_plan(), 'pb9')['protocol'] == 6


def test_matrix_protocol_is_in_workload_identity():
    """Old and wider calibration evidence cannot share a workload identity."""
    config = {'backtest': {'start_date': '2024-01-01'}, 'optimize': {'gpu': {}}}
    assert workload_fingerprint(config, protocol=6) != workload_fingerprint(config, protocol=7)


def test_custom_wide_ladder_is_bounded_before_renting():
    """Twelve custom widths plus survivors/crossovers fit the explicit 21-case ceiling."""
    widths = [128, 256, 384, 512, 768, 1024, 1536, 2048, 3072, 4096, 6144, 8192]
    plan = pipeline_plan(widths, protocol=7)
    cases = {}
    for _ in range(22):
        result = pipeline_decision(cases, plan)
        case = result['next_case']
        if case is None:
            assert len(cases) <= 21
            assert result['stop_reason'] == 'matrix_complete'
            return
        cases[case['id']] = _row(case)
    pytest.fail('Custom matrix exceeded its upfront bound')


def test_verified_new_worker_selects_wide_protocol_for_shared_controls(monkeypatch):
    """Capability determines new plans; an explicit legacy plan stays legacy."""
    from backend.vast import vast_calibration as calibration
    from backend.vast.vast_worker_profiles import worker_profile
    image = worker_profile('pb9').image
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset({image}))
    plan = calibration.configurable_calibration_plan(128, 128, 8192, .1, 300, 3600, protocol=5)
    resolved = calibration.calibration_plan_for_runtime(plan, 'pb9')
    assert resolved['protocol'] == 7
    assert 256 in resolved['batch_sizes']
    assert calibration.calibration_plan_for_runtime(pipeline_plan(), 'pb9')['protocol'] == 6


@pytest.mark.parametrize('failure', ['vram_limit', 'case_timeout', 'unknown_error', 'host_memory', 'late_crash', 'late_invalid_evidence', 'timeout_crash'])
def test_worker_records_only_resource_failures_and_keeps_process_ownership(worker_image_imports, tmp_path, monkeypatch, failure):
    """The production controller continues only classified failed wide cases."""
    from setup.vast_gpu_benchmark import cloud_worker as worker
    from backend.vast import vast_native_pipeline as pipeline
    monkeypatch.setattr(worker, 'ROOT', tmp_path)
    monkeypatch.setattr(worker, 'GUARD_ROOT', tmp_path)
    monkeypatch.setattr(worker, 'seed_calibration_case_caches', lambda *_: None)
    monkeypatch.setattr(worker, 'gpu_memory_used_bytes', lambda: 100)
    monkeypatch.setattr(worker, 'gpu_power_sample', lambda: (100, 90))
    monkeypatch.setattr(worker, 'optimizer_command', lambda path: [str(path)])
    monkeypatch.setattr(worker.time, 'sleep', lambda _: None)
    clock = [0.0]
    monkeypatch.setattr(worker.time, 'monotonic', lambda: clock[0])
    (tmp_path / 'guard.json').write_text(json.dumps({'deadline': worker.time.time() + 100000}))
    active = []
    stopped = []

    class Process:
        """Model owned fresh subprocesses; never execute optimizer or runtime data."""
        def __init__(self, args, **kwargs):
            config = json.loads(Path(args[0]).read_text())
            opt = config['optimize']
            self.case = case_settings(opt['population_size'], opt['gpu']['batch_size'])
            assert opt['gpu']['search_cohort_size'] == self.case['search_cohort_size']
            self.resource_case = opt['population_size'] == 8192 and opt['gpu']['batch_size'] == 1024
            self.stream = kwargs['stdout']
            self.started = clock[0]
            self.returncode = None
            active[:] = [self]
        def poll(self):
            """Only one designated process fails; other cases stop on valid evidence."""
            if self.returncode is not None:
                return self.returncode
            clock[0] += 1
            if self.resource_case and failure not in {'case_timeout', 'timeout_crash'}:
                if failure.startswith('late_'):
                    clock[0] = self.started + 1300
                if failure == 'late_invalid_evidence':
                    return None
                message = ('torch.OutOfMemoryError: CUDA out of memory\n' if failure == 'vram_limit'
                           else 'GPU cohort running\nMemoryError: out of memory\n' if failure == 'host_memory'
                           else 'invalid risk schema\n')
                self.stream.write(message.encode())
                self.stream.flush()
                self.returncode = 1
                return 1
            if self.resource_case:
                clock[0] = self.started + 1300
            return None
        def wait(self):
            """The controller must reap even already-exited processes."""
            return self.returncode

    class Reader:
        """Use complete synthetic warm evidence except for the designated failure."""
        failed = False
        def __init__(self, case, *, minimum_cohorts):
            assert minimum_cohorts == 2
            self.case = case
        def read(self, _path):
            self.failed = active[0].resource_case and failure == 'late_invalid_evidence'
            return None if active[0].resource_case else _row(self.case)

    def stop(process):
        """Record controller-owned stop and synchronous reaping."""
        stopped.append(process)
        process.returncode = 1 if process.resource_case and failure == 'timeout_crash' else 130

    monkeypatch.setattr(worker.subprocess, 'Popen', Process)
    monkeypatch.setattr(worker, 'stop_process', stop)
    monkeypatch.setattr(pipeline, 'NativePipelineReader', Reader)
    config = {'config_version': 'v9.0.0', 'backtest': {'exchanges': ['bybit']},
              'optimize': {'population_size': None, 'gpu': {}, 'n_cpus': 12}}
    original = deepcopy(config)
    result = worker.run_calibration(config, {'vram_bytes': 12 * 1024**3}, {},
                                    pipeline_plan(protocol=7, case_timeout_seconds=1200))
    assert config == original
    assert stopped
    if failure in {'unknown_error', 'host_memory', 'late_crash', 'late_invalid_evidence', 'timeout_crash'}:
        assert result['status'] == 'failed' and result['stop_reason'] == 'invalid_evidence'
        assert 'selected_case_id' not in result
    else:
        assert result['status'] == 'completed' and result['stop_reason'] == 'matrix_complete'
        failed = result['cases']['p8192-b1024-c8192-max']
        assert failed['valid'] is False and failed['failure'] == failure
        assert 'rate_per_second' not in failed
        assert result['selected_case_id'] != failed['id']


def test_unpublished_matrix_cannot_create_a_calibration_snapshot(monkeypatch):
    """Reject before copying input, creating a job or reaching any provider action."""
    from backend.vast import vast_calibration as calibration
    from backend.vast.vast_jobs import JobStore
    from backend.vast.vast_provider import VastError
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset())
    store = object.__new__(JobStore)
    monkeypatch.setattr(store, 'read', lambda *_: {'runtime': 'pb9', 'status': 'ready'})
    monkeypatch.setattr(store, 'create_preparation', lambda *_args, **_kw: pytest.fail('Must reject before creating a job'))
    with pytest.raises(VastError, match='protocol-7 worker'):
        store.create_calibration('a' * 32, pipeline_plan(protocol=7))


def test_profile_catalog_rejects_unverified_or_mixed_wide_evidence(monkeypatch):
    """The profile store binds the matrix protocol and immutable worker capability."""
    from backend.vast import vast_calibration as calibration
    plan, cases, decision = _complete()
    chosen = decision['recommended_case']
    image = 'ghcr.io/example/pb9@sha256:' + 'c' * 64
    row = dict(chosen, id='a' * 64, gpu_variant_fingerprint='b' * 64,
               runtime='pb9', protocol=7, plan=plan, cases=cases,
               measurement='native_pipeline_v2', selected_case_id=chosen['id'], worker_image=image)
    payload = {'schema': 1, 'profiles': [row]}
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset())
    with pytest.raises(ValueError, match='pipeline calibration profile'):
        calibration.CalibrationProfiles._validated(payload, 'fixture')
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset({image}))
    assert calibration.CalibrationProfiles._validated(payload, 'fixture')[0]['protocol'] == 7
    mixed = deepcopy(payload)
    mixed['profiles'][0]['protocol'] = 6
    with pytest.raises(ValueError, match='pipeline calibration profile'):
        calibration.CalibrationProfiles._validated(mixed, 'fixture')


@pytest.mark.parametrize("text,expected", [
    ("torch.OutOfMemoryError: CUDA out of memory. Tried allocating bytes", "vram_limit"),
    ("torch.cuda.OutOfMemoryError: allocation failed", "vram_limit"),
    ("cupy.cuda.memory.OutOfMemoryError: out of memory allocating buffer", "vram_limit"),
    ("RuntimeError: CUDA error: out of memory", "vram_limit"),
    ("GPU cohort running\nMemoryError: out of memory", None),
    ("GPU backtest\nRuntimeError: CPU allocator out of memory", None),
    ("config note: CUDA out of memory", None),
])
def test_wide_oom_classifier_requires_accelerator_exception(tmp_path, text, expected):
    """A GPU log elsewhere cannot turn a host crash into a recoverable VRAM case."""
    from setup.vast_gpu_benchmark.cloud_worker import calibration_failure_reason
    path = tmp_path / 'case.log'
    path.write_text(text)
    assert calibration_failure_reason(path, strict=True) == expected


def test_wide_image_capability_alone_supports_creation_and_legacy_requests(monkeypatch):
    """Register one verified capability without maintaining duplicate image pin lists."""
    from backend.vast import vast_calibration as calibration
    from backend.vast.vast_worker_profiles import worker_profile
    image = worker_profile('pb9').image
    monkeypatch.setattr(calibration, 'PIPELINE_CALIBRATION_IMAGES', frozenset())
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset({image}))
    assert calibration.calibration_worker_available(image)
    assert calibration.calibration_worker_available(image, protocol=6)
    assert calibration.calibration_worker_available(image, protocol=7)


@pytest.mark.parametrize("timeout,maximum,step", [(600, 8192, 128), (3600, 16384, 256)])
def test_shared_legacy_controls_fall_back_without_invalid_promotion(monkeypatch, timeout, maximum, step):
    """A new dual-protocol image must keep accepting previously valid controls."""
    from backend.vast import vast_calibration as calibration
    from backend.vast.vast_worker_profiles import worker_profile
    image = worker_profile('pb9').image
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset({image}))
    plan = calibration.configurable_calibration_plan(128, step, maximum, .1, 300, timeout, protocol=5)
    resolved = calibration.calibration_plan_for_runtime(plan, 'pb9')
    assert resolved['protocol'] == 6
    assert resolved['case_timeout_seconds'] == timeout
    assert resolved['batch_sizes'][-1] == maximum


@pytest.mark.parametrize('protocol,verified,malformed', [(6, False, False), (7, True, False), (7, False, False), (7, True, True)])
def test_real_transfer_start_preserves_verified_native_matrix(monkeypatch, protocol, verified, malformed):
    """Exercise the actual SSH Start boundary, not only plan or job admission."""
    import json
    from types import SimpleNamespace
    from backend.vast import vast_calibration as calibration
    from backend.vast.vast_provider import VastError
    from backend.vast.vast_transfer import WorkerConnection
    from backend.vast.vast_worker_profiles import worker_profile
    image = worker_profile('pb9').image
    monkeypatch.setattr(calibration, 'WIDE_PIPELINE_CALIBRATION_IMAGES', frozenset({image}) if verified else frozenset())
    monkeypatch.setattr('backend.vast.vast_market_cache.stage_public_markets', lambda *_: None)
    monkeypatch.setattr('backend.vast.vast_inception.stage_inception', lambda *_: None)
    plan = pipeline_plan(protocol=protocol)
    if malformed:
        plan['sample_seconds'] = 1
    state = {'kind': 'calibration', 'runtime': 'pb9', 'calibration_plan': plan}

    def read(_identifier, filename=None):
        """Return isolated state; provider credentials and real input are inaccessible."""
        if filename == 'input/manifest.json':
            return {'public_market_cache_mtimes': {}}
        if filename == 'intent.json':
            return {'image': image}
        assert filename is None
        return state

    calls = []

    def command(text, *, stdin=None, timeout):
        """Capture the real serialized plan and launch argv without SSH or a GPU."""
        calls.append((text, stdin.read() if stdin is not None else None))

    connection = object.__new__(WorkerConnection)
    connection.store = SimpleNamespace(read=read)
    connection.identifier = 'a' * 32
    connection.remote_root = '/work/pbgui/jobs/' + connection.identifier
    connection.command = command
    connection.proxy_budget_command = lambda: None
    if malformed or protocol == 7 and not verified:
        reason = 'Invalid GPU calibration plan' if malformed else 'verified protocol-7 worker'
        with pytest.raises(VastError, match=reason) as error:
            connection.start()
        assert error.value.status == (422 if malformed else 409)
        assert not calls
    else:
        connection.start()
        assert json.loads(calls[0][1]) == plan
        assert 'calibration.json' in calls[0][0]
        assert 'nohup' in calls[1][0]
