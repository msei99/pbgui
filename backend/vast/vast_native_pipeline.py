"""Shared PB9 end-to-end GPU qualification contract, independent of PB8 proxy tuning."""
import copy
import math
import re
import time
from pathlib import Path
from statistics import median

SERVICE = 'VastCalibration'
BATCH_SIZES = (128, 512, 1024, 2048, 4096, 6144, 8192)
POPULATIONS = (128, 256, 512, 1024)
PROTOCOL = 6
WIDE_PROTOCOL = 7
SUPPORTED_PROTOCOLS = frozenset({PROTOCOL, WIDE_PROTOCOL})
WIDE_POPULATIONS = (128, 256, 512, 1024, 2048, 4096, 8192)
MEASUREMENT = 'native_pipeline_v2'
_COHORT = re.compile(r'GPU cohort \| gen=(\d+) phase=(seeds|generation) status=(\w+) \| attempts=(\d+) prefilter=(\d+) gpu_rows=(\d+|unknown) wall_s=([0-9.]+)')
_DISPATCH = re.compile(r'GPU replay start[^\n]*batch_candidates=(\d+)')


def pipeline_plan(batch_sizes=BATCH_SIZES, *, sample_seconds=300, case_timeout_seconds=3600, protocol=PROTOCOL):
    """Freeze a bounded matrix; never infer a plateau from adjacent small widths."""
    plan = {'protocol': protocol, 'batch_sizes': list(batch_sizes),
            'population_sizes': list(WIDE_POPULATIONS if protocol == WIDE_PROTOCOL else POPULATIONS), 'tuning_mode': 'max',
            'sample_seconds': sample_seconds, 'case_timeout_seconds': case_timeout_seconds,
            'warmup_cohorts': 1, 'vram_reserve_ratio': .15, 'seed': 193705}
    return validate_plan(plan)


def validate_plan(plan):
    """Reject unbounded, ambiguous or changed test settings before renting."""
    keys = {'protocol', 'batch_sizes', 'population_sizes', 'tuning_mode', 'sample_seconds',
            'case_timeout_seconds', 'warmup_cohorts', 'vram_reserve_ratio', 'seed'}
    if (not isinstance(plan, dict) or set(plan) != keys or type(plan['protocol']) is not int
            or plan['protocol'] not in SUPPORTED_PROTOCOLS or plan['tuning_mode'] != 'max'
            or plan['population_sizes'] != list(WIDE_POPULATIONS if plan['protocol'] == WIDE_PROTOCOL else POPULATIONS) or plan['warmup_cohorts'] != 1
            or plan['vram_reserve_ratio'] != .15 or type(plan['seed']) is not int
            or plan['seed'] != 193705
            or type(plan['sample_seconds']) is not int or not 300 <= plan['sample_seconds'] <= 1800
            or type(plan['case_timeout_seconds']) is not int
            or not (1200 if plan['protocol'] == WIDE_PROTOCOL else 600) <= plan['case_timeout_seconds'] <= 7200
            or plan['case_timeout_seconds'] <= plan['sample_seconds']):
        raise ValueError('Invalid PB9 pipeline calibration plan')
    widths = plan['batch_sizes']
    if (not isinstance(widths, list) or not 2 <= len(widths) <= 12
            or any(type(x) is not int or not 128 <= x <= 131072 for x in widths)
            or widths != sorted(set(widths)) or not any(x >= 512 for x in widths)):
        raise ValueError('PB9 calibration must include larger physical batch candidates')
    if plan['protocol'] == WIDE_PROTOCOL and any(x > 8192 for x in widths):
        raise ValueError('Wide PB9 calibration must stay within the native 8192-candidate ceiling')
    return copy.deepcopy(plan)


def case_settings(population, width):
    """Keep survivors, generation cohort and execution batch independently recorded."""
    cohort = max(population, width)
    return {'id': f'p{population}-b{width}-c{cohort}-max', 'population_size': population,
            'requested_batch_size': width, 'search_cohort_size': cohort, 'tuning_mode': 'max'}


def validate_case(row, case, sample_seconds, *, minimum_cohorts=1):
    """Recompute the completed-candidate rate and require physical-dispatch evidence."""
    if not isinstance(row, dict) or any(row.get(k) != v for k, v in case.items()):
        raise ValueError('PB9 pipeline settings do not match the measured case')
    seconds, rate = row.get('rate_window_seconds'), row.get('rate_per_second')
    integer_keys = ('completed_cohorts', 'completed_candidates', 'gpu_rows', 'scenario_count',
                    'dispatch_count', 'dispatch_min', 'dispatch_max')
    if (row.get('source') != MEASUREMENT or row.get('clock') != 'monotonic_observer_v1' or row.get('valid') is not True
            or type(row.get('warmup_cohorts')) is not int or row['warmup_cohorts'] < 1
            or any(type(row.get(k)) is not int or row[k] <= 0 for k in integer_keys)
            or row['completed_cohorts'] < minimum_cohorts
            or row['completed_candidates'] != case['search_cohort_size'] * row['completed_cohorts']
            or row['gpu_rows'] != row['completed_candidates'] * row['scenario_count']
            or not 1 <= row['dispatch_min'] <= row['dispatch_max'] <= case['requested_batch_size']
            or type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds < sample_seconds
            or type(rate) not in (int, float) or not math.isfinite(rate) or rate <= 0
            or not math.isclose(rate, row['completed_candidates'] / seconds, rel_tol=1e-9)):
        raise ValueError('Invalid PB9 completed pipeline evidence')


def failed_case(case, failure, exit_code):
    """Represent a measured capacity/timeout failure without inventing throughput."""
    if failure not in {'vram_limit', 'case_timeout'} or type(exit_code) is not int:
        raise ValueError('Invalid PB9 capacity failure')
    return dict(case, source=MEASUREMENT, valid=False, failure=failure, exit_code=exit_code)


def _measured_or_failed(row, case, plan):
    if plan['protocol'] == WIDE_PROTOCOL and isinstance(row, dict) and row.get('valid') is False:
        expected = failed_case(case, row.get('failure'), row.get('exit_code'))
        if row != expected:
            raise ValueError('Invalid PB9 failed-case evidence')
        return False
    validate_case(row, case, plan['sample_seconds'],
                  minimum_cohorts=2 if plan['protocol'] == WIDE_PROTOCOL else 1)
    return True


def pipeline_decision(cases, plan):
    """Measure widths, survivors and bounded wide-population pipeline crossovers."""
    plan = validate_plan(plan)
    if not isinstance(cases, dict) or len(cases) > (21 if plan['protocol'] == WIDE_PROTOCOL else 16):
        raise ValueError('Invalid PB9 pipeline case inventory')
    wide = plan['protocol'] == WIDE_PROTOCOL
    ordered = [case_settings(128, width) for width in plan['batch_sizes']]
    valid = []

    def inspect(case):
        if case['id'] not in cases:
            return {'next_case': case, 'recommended_case': None, 'stop_reason': None}
        if _measured_or_failed(cases[case['id']], case, plan):
            valid.append(case)
        return None

    for case in ordered:
        pending = inspect(case)
        if pending:
            return pending
    if not valid:
        if set(cases) != {c['id'] for c in ordered}:
            raise ValueError('Unexpected PB9 pipeline calibration cases')
        return {'next_case': None, 'recommended_case': None, 'stop_reason': 'no_valid_cases'}
    # Watts never affect ranking. Keep the existing smaller-width tie break.
    best = max(valid, key=lambda c: (cases[c['id']]['rate_per_second'], -c['requested_batch_size']))
    for population in plan['population_sizes'][1:]:
        if not wide and population > best['search_cohort_size']:
            continue
        case = case_settings(population, best['requested_batch_size'])
        ordered.append(case)
        pending = inspect(case)
        if pending:
            return pending
    if wide:
        for width in (1024, 2048, 4096):
            if width not in plan['batch_sizes']:
                continue
            case = case_settings(8192, width)
            if case['id'] in {c['id'] for c in ordered}:
                continue
            ordered.append(case)
            pending = inspect(case)
            if pending:
                return pending
    if set(cases) != {c['id'] for c in ordered}:
        raise ValueError('Unexpected PB9 pipeline calibration cases')
    best = max(valid, key=lambda c: (cases[c['id']]['rate_per_second'], -c['requested_batch_size'], -c['population_size']))
    return {'next_case': None, 'recommended_case': best, 'stop_reason': 'matrix_complete'}


def host_identity(hardware):
    """Whole-pipeline rates are portable only to the same measured host CPU shape."""
    model, cores = hardware.get('cpu_model'), hardware.get('cpu_cores')
    if (not isinstance(model, str) or not model.strip() or len(model) > 256
            or any(ord(c) < 32 for c in model) or type(cores) not in (int, float) or not math.isfinite(cores) or not 0 < cores <= 4096):
        return None
    return {'cpu_model': ' '.join(model.upper().split()), 'cpu_cores': round(cores, 2)}


class NativePipelineReader:
    """Incrementally time complete cohorts, including work between native cohorts."""

    def __init__(self, case, *, clock=None, minimum_cohorts=1):
        """Bind one fresh process to reviewed settings and a monotonic observer."""
        if type(minimum_cohorts) is not int or minimum_cohorts not in (1, 2):
            raise ValueError('Invalid minimum complete cohort count')
        self.minimum_cohorts = minimum_cohorts
        self.case = case
        self.clock = clock or time.monotonic
        self.read_id, self.warm_read_id, self.observed_time = 0, None, 0.0
        self.offset, self.partial, self.identity = 0, b'', None
        self.failed, self.last_generation = False, -1
        self.warm_end = self.end = None
        self.cohorts = self.candidates = self.rows = 0
        self.warmup_cohorts = 0
        self.scenarios = None
        self.dispatches, self.measured_dispatches = [], []

    def _line(self, line):
        """Never credit cold, buffered, partial or CPU-only work as steady GPU throughput."""
        dispatch = _DISPATCH.search(line)
        if dispatch and self.warm_end is not None:
            value = int(dispatch[1])
            if not 0 < value <= self.case['requested_batch_size'] or len(self.dispatches) >= 65536:
                self.failed = True
            else:
                self.dispatches.append(value)
        match = _COHORT.search(line)
        if not match:
            return
        generation, phase, status, attempts, rejected, rows, wall = match.groups()
        if status == 'failed':
            self.failed = True
        if status != 'complete' or int(attempts) == 0:
            return
        if int(generation) <= self.last_generation:
            self.failed = True
            return
        self.last_generation = int(generation)
        try:
            wall_seconds = float(wall)
        except ValueError:
            self.failed = True
            return
        if (int(attempts) != self.case['search_cohort_size'] or int(rejected)
                or rows == 'unknown' or not math.isfinite(wall_seconds) or wall_seconds <= 0):
            self.failed = True
            return
        count, gpu_rows = int(attempts), int(rows)
        if gpu_rows < count or gpu_rows % count:
            self.failed = True
            return
        scenarios = gpu_rows // count
        if self.warm_end is None or self.warm_read_id == self.read_id:
            # Exclude every cohort already buffered when the cold boundary is
            # first observed, rather than borrowing earlier preparation work.
            self.warm_end = self.end = self.observed_time
            self.warm_read_id = self.read_id
            self.warmup_cohorts += 1
            self.scenarios = scenarios
            self.dispatches = []
            return
        if self.observed_time < self.end or scenarios != self.scenarios or phase != 'generation':
            self.failed = True
            return
        self.end = self.observed_time
        self.cohorts += 1
        self.candidates += count
        self.rows += gpu_rows
        self.measured_dispatches = list(self.dispatches)
        if self.cohorts >= 3 and not self.measured_dispatches:
            self.failed = True

    def read(self, path):
        """Reject replaced/truncated files; bound reads and timestamp each observation once."""
        if not path.is_file():
            return None
        self.read_id += 1
        self.observed_time = self.clock()
        stat = path.stat(); identity = (stat.st_dev, stat.st_ino)
        if (self.identity is not None and self.identity != identity) or stat.st_size < self.offset:
            self.failed = True
        if stat.st_size - self.offset > 8 * 1024 * 1024:
            # Do not time an old backlog as freshly completed work on later
            # reads. A missing observation window cannot qualify a profile.
            self.failed = True
            return None
        self.identity = identity
        with path.open('rb') as stream:
            stream.seek(self.offset)
            chunk = stream.read(8 * 1024 * 1024)
            self.offset = stream.tell()
        lines = (self.partial + chunk).split(b'\n')
        self.partial = lines.pop()
        if len(self.partial) > 65536:
            self.failed = True
            self.partial = b''
        for line in lines:
            self._line(line.decode(errors='replace'))
        if self.failed or self.cohorts < self.minimum_cohorts or not self.measured_dispatches:
            return None
        seconds = self.end - self.warm_end
        if seconds <= 0:
            return None
        return {**self.case, 'source': MEASUREMENT, 'clock': 'monotonic_observer_v1',
                'valid': True, 'warmup_cohorts': self.warmup_cohorts, 'completed_cohorts': self.cohorts,
                'completed_candidates': self.candidates, 'gpu_rows': self.rows,
                'scenario_count': self.scenarios, 'rate_window_seconds': seconds,
                'rate_per_second': self.candidates / seconds,
                'dispatch_count': len(self.measured_dispatches), 'dispatch_min': min(self.measured_dispatches),
                'dispatch_max': max(self.measured_dispatches), 'dispatch_median': median(self.measured_dispatches)}


def workload_fingerprint(config, *, protocol=PROTOCOL):
    """Bind strategy/data shape and native policy while excluding the calibrated axes."""
    import hashlib
    import json
    from backend.vast.vast_calibration import calibration_workload_fingerprint
    normalized = copy.deepcopy(config)
    gpu = normalized.setdefault('optimize', {}).setdefault('gpu', {})
    mode = gpu.get('tuning_mode', 'conservative')
    budget = gpu.get('max_dispatch_candidate_bars') or 500_000_000
    gpu.pop('search_cohort_size', None)
    scope = {'protocol': protocol, 'workload': calibration_workload_fingerprint(normalized),
             'tuning_mode': mode, 'dispatch_budget': budget}
    return hashlib.sha256(json.dumps(scope, sort_keys=True, allow_nan=False).encode()).hexdigest()


def finalize_result(store, identifier, result, state):
    """Accept only a complete matrix from the exact published native worker and CPU host."""
    import hashlib
    import json
    from backend.vast.vast_calibration import gpu_variant_identity, native_calibration_protocol_verified
    from backend.vast.vast_worker_profiles import pb9_result_profile
    from backend.vast.vast_pb9 import _adapter
    plan = validate_plan(state.get('calibration_plan'))
    if (result.get('schema') != 1 or result.get('protocol') != plan['protocol']
            or result.get('status') != 'completed' or result.get('stop_reason') != 'matrix_complete'
            or not isinstance(result.get('cases'), dict)):
        raise ValueError('PB9 pipeline matrix did not complete; no profile accepted')
    chosen = pipeline_decision(result['cases'], plan)['recommended_case']
    if chosen is None or result.get('selected_case_id') != chosen['id'] or result.get('population_size') != chosen['population_size']:
        raise ValueError('PB9 pipeline recommendation differs from measured evidence')
    intent = store.read(identifier, 'intent.json')
    lease_intent = store.read(state.get('lease_id') or identifier, 'intent.json')
    profile = pb9_result_profile(intent, lease_intent)
    if (not native_calibration_protocol_verified(profile.image, plan['protocol']) or intent.get('image') != profile.image
            or intent.get('pb8_revision') != profile.revision):
        raise ValueError('PB9 pipeline worker identity is not verified')
    hardware = dict(state.get('hardware') or {})
    power = (state.get('runtime_metrics') or {}).get('gpu_power_limit_watts')
    if power is not None:
        hardware['gpu_power_limit_watts'] = power
    identity = gpu_variant_identity(lease_intent.get('offer') or {}, hardware)
    cpu = host_identity(hardware)
    workers = state.get('workers')
    if (not identity.get('runtime_verified') or identity.get('gpu_power_limit_source') != 'runtime_nvidia_smi' or cpu is None or type(workers) is not int or workers <= 0):
        raise ValueError('PB9 pipeline CPU/GPU identity is not verified')
    config = copy.deepcopy(_adapter().load(store.directory(identifier)/'input/optimize.json'))
    config['optimize']['n_cpus'] = workers
    config['optimize'].setdefault('gpu', {})['tuning_mode'] = plan['tuning_mode']
    evidence = {'schema': 1, 'protocol': plan['protocol'], 'runtime': 'pb9', 'measurement': MEASUREMENT,
                'gpu_variant_fingerprint': identity['fingerprint'], 'hardware_identity': identity,
                'host_identity': cpu, 'cpu_workers': workers,
                'workload_fingerprint': workload_fingerprint(config, protocol=plan['protocol']),
                'worker_image': profile.image, 'pb8_revision': profile.revision,
                'population_size': chosen['population_size'], 'requested_batch_size': chosen['requested_batch_size'],
                'search_cohort_size': chosen['search_cohort_size'], 'tuning_mode': chosen['tuning_mode'],
                'selected_case_id': chosen['id'], 'cases': result['cases'], 'plan': plan,
                'stop_reason': result['stop_reason'], 'source_job_id': identifier,
                'finished_at': result.get('finished_at')}
    evidence['id'] = hashlib.sha256(json.dumps(evidence, sort_keys=True, allow_nan=False).encode()).hexdigest()
    return evidence


def matching_profile(config, state, offer):
    """Require exact workload, host and immutable worker evidence before applying a profile."""
    from backend.vast.vast_calibration import CalibrationProfiles, gpu_variant_identity, calibration_worker_available
    from backend.vast.vast_worker_profiles import worker_profile
    native = worker_profile('pb9')
    if not calibration_worker_available(native.image):
        return None
    hardware = dict(state.get('hardware') or {})
    power = (state.get('runtime_metrics') or {}).get('gpu_power_limit_watts')
    if power is not None:
        hardware['gpu_power_limit_watts'] = power
    identity = gpu_variant_identity(offer, hardware); cpu = host_identity(hardware)
    if (not identity.get('runtime_verified') or identity.get('gpu_power_limit_source') != 'runtime_nvidia_smi' or cpu is None):
        return None
    profiles = CalibrationProfiles(Path(__file__).resolve().parents[2]/'data/vast', runtime='pb9')
    for row in sorted(profiles.list(), key=lambda row: row.get('protocol') != WIDE_PROTOCOL):
        if (row.get('runtime') != 'pb9' or row.get('protocol') not in SUPPORTED_PROTOCOLS
                or row.get('worker_image') != native.image or row.get('pb8_revision') != native.revision
                or row.get('gpu_variant_fingerprint') != identity['fingerprint']
                or row.get('workload_fingerprint') != workload_fingerprint(config, protocol=row['protocol']) or row.get('host_identity') != cpu
                or row.get('cpu_workers') != state.get('workers')):
            continue
        chosen = pipeline_decision(row['cases'], row['plan'])['recommended_case']
        if chosen is None or row.get('selected_case_id') != chosen['id']:
            continue
        return dict(row, match_type='exact_pipeline')
    return None


def measured_host_scores(offers, config, *, automatic_cpus):
    """Rank only fully measured matching hosts; unknown CPUs retain normal offer ordering."""
    from backend.vast.vast_calibration import CalibrationProfiles, calibration_worker_available
    from backend.vast.vast_worker_profiles import worker_profile
    from backend.vast.vast_pb9 import _automatic_population_value
    profile = worker_profile('pb9')
    if not offers or not calibration_worker_available(profile.image):
        return None
    catalog = CalibrationProfiles(Path(__file__).resolve().parents[2]/'data/vast', runtime='pb9').list()
    scores = {}
    for offer in offers:
        cores = offer.get('cpu_cores'); model = offer.get('cpu_name')
        cpu = host_identity({'cpu_model': model, 'cpu_cores': cores})
        price = offer.get('price_hour_usd')
        if cpu is None or type(price) not in (int, float) or not math.isfinite(price) or price <= 0:
            return None
        request = copy.deepcopy(config)
        if automatic_cpus:
            request['optimize']['n_cpus'] = max(1, int(cores))
        for row in sorted(catalog, key=lambda row: row.get('protocol') != WIDE_PROTOCOL):
            provider = (row.get('hardware_identity') or {}).get('provider') or {}
            if (row.get('protocol') not in SUPPORTED_PROTOCOLS or row.get('runtime') != 'pb9'
                    or row.get('worker_image') != profile.image or row.get('pb8_revision') != profile.revision
                    or row.get('workload_fingerprint') != workload_fingerprint(request, protocol=row['protocol']) or row.get('host_identity') != cpu
                    or row.get('cpu_workers') != request['optimize'].get('n_cpus')
                    or provider.get('machine_id') != offer.get('machine_id')
                    or provider.get('gpu_name') != str(offer.get('gpu_name', '')).upper()
                    or provider.get('vram_gb') != offer.get('vram_gb')
                    or (row.get('hardware_identity') or {}).get('gpu_power_limit_watts') != offer.get('gpu_max_power_watts')):
                continue
            chosen = pipeline_decision(row['cases'], row['plan'])['recommended_case']
            if chosen is None:
                continue
            opt = request['optimize']; gpu = opt.get('gpu') or {}
            authored = (opt.get('population_size'), gpu.get('batch_size'), gpu.get('search_cohort_size'))
            resolved = (chosen['population_size'], chosen['requested_batch_size'], chosen['search_cohort_size'])
            if any(not _automatic_population_value(a) and a != b for a, b in zip(authored, resolved)):
                continue
            score = row['cases'][chosen['id']]['rate_per_second'] / price
            if not math.isfinite(score) or score <= 0:
                return None
            scores[offer['id']] = score
            break
        if offer['id'] not in scores:
            return None
    return scores
