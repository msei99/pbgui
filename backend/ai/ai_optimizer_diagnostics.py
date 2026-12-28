"""Bounded PB9 training diagnostics for managed results and owned Vast jobs."""
from __future__ import annotations

import inspect
import json
import math
import re
import tempfile
import threading
import time

from backend.core.logging_helpers import human_log as _log
from backend.core.secure_files import read_regular_file_nofollow
from backend.vast.vast_provider import VastError

SERVICE = 'AIChat'
_SCAN_SLOT = threading.BoundedSemaphore(1)


def _summarize(records, dd_limit, days, *, windows=None):
    """Aggregate only numerical evidence. This function also runs on the worker."""
    import math

    def number(value):
        """Reject unavailable and non-finite metrics."""
        return type(value) in (float, int) and math.isfinite(value)

    out = dict(checked=0, feasible=0, constraint_measured=0, liquidated=0, missing_suite_metrics=0,
               incomplete=0, complete=0, any_zero_cagr=0, all_zero_cagr=0,
               positive_all=0, positive_and_dd_ok=0, minimum_recovery_days=None,
               best_min_cagr_before_dd_and_recovery=None, zero_min_cagr_tiny_violation=0, max_fill_gap_days=None,
               first_4096_positive_all=0, gap_measured=0, recovery_sweep={},
               scenarios_with_fill_counts=0, scenarios_without_fills=0)
    for day in days:
        out['recovery_sweep'][str(day)] = dict(count=0, best_min_cagr=None)
    for metrics, suite in records:
        out['checked'] += 1
        if metrics.get('liquidated') is True:
            out['liquidated'] += 1
            continue
        violation = metrics.get('constraint_violation')
        if number(violation):
            out['constraint_measured'] += 1
            out['feasible'] += violation <= 0
        labels = suite.get('scenario_labels')
        values = suite.get('metrics') or {}
        if (not isinstance(labels, list) or not 1 <= len(labels) <= 256
                or not all(isinstance(label, str) for label in labels) or len(set(labels)) != len(labels)):
            out['missing_suite_metrics'] += 1
            continue

        def series(key):
            """Only compare metrics available for the same complete scenario set."""
            raw = (values.get(key) or {}).get('scenarios') or {}
            if (isinstance(raw, dict) and len(raw) == len(labels)
                    and all(number(raw.get(label)) for label in labels)):
                return raw.values()
            return None

        completion = series('backtest_completion_fraction')
        if completion and min(completion) < 1:
            out['incomplete'] += 1
            continue
        returns = series('cagr_fraction_strategy_equity')
        # Only local Pareto files supply per-window fill evidence. Use the
        # trusted settings order rather than returning labels from the worker.
        metadata = metrics.get('analysis_metadata') or {}
        for label in (labels if windows is not None else ()):
            window = windows.get(label)
            if window is not None and returns:
                value = values['cagr_fraction_strategy_equity']['scenarios'][label]
                window['measured'] += 1
                window['positive'] += value > 0
                window['zero'] += value == 0
            exchanges = metadata.get(label) or {}
            counts = [item.get('metric_metadata', {}).get('fill_count') for item in exchanges.values()
                      if isinstance(item, dict)]
            if counts and len(counts) == len(exchanges) and all(type(n) is int and n >= 0 for n in counts):
                out['scenarios_with_fill_counts'] += 1
                out['scenarios_without_fills'] += sum(counts) == 0
                if window is not None:
                    window['fill_counts_available'] += 1
                    window['without_fills'] += sum(counts) == 0
        dd = series('drawdown_max_fraction_strategy_equity')
        recovery = series('peak_recovery_max_days_strategy_equity')
        if not (completion and returns and dd and recovery):
            out['missing_suite_metrics'] += 1
            continue
        out['complete'] += 1
        gap = series('fills_gap_max_days')
        if gap:
            out['gap_measured'] += 1
            out['max_fill_gap_days'] = max(out['max_fill_gap_days'] or 0, max(gap))
        worst = min(returns)
        out['any_zero_cagr'] += 0 in returns
        out['all_zero_cagr'] += worst == 0 and max(returns) == 0
        if worst == 0 and number(violation) and 0 < violation <= 0.000010001:
            out['zero_min_cagr_tiny_violation'] += 1
        if out['best_min_cagr_before_dd_and_recovery'] is None or worst > out['best_min_cagr_before_dd_and_recovery']:
            out['best_min_cagr_before_dd_and_recovery'] = worst
        if worst <= 0:
            continue
        out['positive_all'] += 1
        out['first_4096_positive_all'] += out['checked'] <= 4096
        if dd_limit is None or max(dd) > dd_limit:
            continue
        out['positive_and_dd_ok'] += 1
        longest = max(recovery)
        if out['minimum_recovery_days'] is None or longest < out['minimum_recovery_days']:
            out['minimum_recovery_days'] = longest
        for day in days:
            if longest <= day:
                bucket = out['recovery_sweep'][str(day)]
                bucket['count'] += 1
                bucket['best_min_cagr'] = max(bucket['best_min_cagr'] or 0, worst)
    return out


def _scan_binary(path, dd_limit, days):
    """Scan a bounded complete-record prefix, reconstructing native sparse deltas."""
    import os
    import stat
    import time
    import msgpack

    def merge(base, delta):
        """Apply Passivbot's nested deletion and replacement convention."""
        for key, value in delta.items():
            if isinstance(value, dict) and value == {'__passivbot_diff_delete__': True}:
                base.pop(key, None)
            elif isinstance(value, dict) and isinstance(base.get(key), dict):
                merge(base[key], value)
            else:
                base[key] = value

    end = time.monotonic() + 15
    consumed = 0
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as file:
        before = os.fstat(file.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise ValueError('Regular file required')

        def records():
            """Never count a partial trailing record or read past the captured size."""
            nonlocal consumed
            unpacker = msgpack.Unpacker(raw=False, strict_map_key=False, max_buffer_size=16 * 1024**2)
            remaining = min(before.st_size, 256 * 1024**2)
            suite, metrics = {}, {}
            while remaining and time.monotonic() < end:
                block = file.read(min(remaining, 256 * 1024))
                if not block:
                    break
                remaining -= len(block)
                unpacker.feed(block)
                for record in unpacker:
                    if time.monotonic() >= end:
                        return
                    if 'result_version' in record:
                        suite, metrics = {}, {}
                    delta = record.get('suite_metrics', {})
                    if delta == {'__passivbot_diff_delete__': True}:
                        suite = {}
                    else:
                        merge(suite, {k: delta[k] for k in ('scenario_labels', 'metrics') if k in delta})
                    delta = record.get('metrics', {})
                    if delta == {'__passivbot_diff_delete__': True}:
                        metrics = {}
                    for key in ('liquidated', 'constraint_violation'):
                        if key in delta:
                            if delta[key] == {'__passivbot_diff_delete__': True}:
                                metrics.pop(key, None)
                            else:
                                metrics[key] = delta[key]
                    consumed = unpacker.tell()
                    yield metrics, suite

        report = _summarize(records(), dd_limit, days)
        after = os.fstat(file.fileno())
        if after.st_size < before.st_size or not os.path.samestat(before, os.stat(path, follow_symlinks=False)):
            raise ValueError('Result source changed')
        report['truncated'] = consumed != before.st_size
        return report


def _settings(config):
    """Expose only analytical settings from the frozen input, never host paths."""
    opt = config.get('optimize', {})
    bt = config.get('backtest', {})
    limits = [{k: item[k] for k in ('metric', 'penalize_if', 'value', 'reducer') if k in item}
              for item in opt.get('limits', []) if item.get('enabled', True)]
    dd = [item.get('value') for item in limits
          if item.get('metric') == 'drawdown_max_fraction_strategy_equity'
          and item.get('reducer') == 'max' and item.get('penalize_if') == 'greater_than'
          and type(item.get('value')) in (float, int) and math.isfinite(item['value'])]
    windows = [{k: item[k] for k in ('label', 'start_date', 'end_date', 'exchanges') if k in item}
               for item in (bt.get('scenarios') or [])] if bt.get('suite_enabled') else []
    return dict(limits=limits[:64], scoring=opt.get('scoring'), exchanges=bt.get('exchanges'),
                start_date=bt.get('start_date'), end_date=bt.get('end_date'),
                scenario_count=len(windows), scenarios=windows[:32], bounds=opt.get('bounds'),
                drawdown_limit=min(dd, default=None))


def _days(args):
    """Accept only bounded numeric recovery thresholds."""
    from backend.ai.ai_capabilities import AICapabilityError
    days = args.get('recovery_days', [14, 30, 45, 60, 90])
    if not isinstance(days, list) or not 1 <= len(days) <= 12 or any(
            type(day) is not int or not 1 <= day <= 3650 for day in days):
        raise AICapabilityError('Choose 1–12 integer recovery thresholds between 1 and 3650 days.')
    return sorted(set(days))


def _diagnose(config, args, *, paths=None, scan=None):
    """Keep the saved Pareto population separate from the full evaluation stream."""
    from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
    days = _days(args)
    settings = _settings(config)
    dd = settings['drawdown_limit']
    result = dict(settings=AICapabilityService._strip_paths(AICapabilityService._sanitize_config(settings)),
                  sweep_basis='Complete non-liquidated suites with positive CAGR in every scenario, '
                              'within the configured max drawdown and each recovery threshold. '
                              'Other limits are not reapplied. Missing drawdown limit disables this sweep. '
                              'For a proposed minimum CAGR use only that day bucket’s best_min_cagr. '
                              'A higher floor leaves zero matches among those checked.')
    if not _SCAN_SLOT.acquire(blocking=False):
        raise AICapabilityError('Another optimizer diagnostic is running. Try again shortly.')
    try:
        if paths:
            end = time.monotonic() + 10

            def records():
                """Read a bounded, stable list and report skipped or changed candidates."""
                remaining = 256 * 1024**2
                for path in paths[:5000]:
                    if remaining <= 0 or time.monotonic() >= end:
                        break
                    try:
                        data = read_regular_file_nofollow(path, path.parent, max_bytes=min(remaining, 4 * 1024**2))
                        remaining -= len(data)
                        record = json.loads(data)
                        yield record['metrics'], record.get('suite_metrics', {})
                    except (ValueError, KeyError, OSError, RuntimeError, TypeError) as exc:
                        _log(SERVICE, 'Skipped PB9 diagnostic record', level='WARNING', meta={'error_type': type(exc).__name__})
                        break

            windows = {item['label']: dict(scenario_index=index, measured=0, positive=0, zero=0,
                                            fill_counts_available=0, without_fills=0)
                       for index, item in enumerate(settings['scenarios']) if isinstance(item.get('label'), str)}
            report = _summarize(records(), dd, days, windows=windows)
            report['by_scenario'] = list(windows.values())
            report.pop('first_4096_positive_all')  # File order has no generation semantics.
            report.update(listed=len(paths), truncated=report['checked'] != len(paths))
            result['pareto'] = report
        if scan:
            try:
                result['all_results'] = scan(dd, days)
            except (ValueError, OSError, RuntimeError, TypeError, KeyError, AttributeError, OverflowError) as exc:
                _log(SERVICE, 'PB9 evaluation diagnostic unavailable', level='WARNING', meta={'error_type': type(exc).__name__})
                result['all_results_unavailable'] = True
        samples = [result[key] for key in ('all_results', 'pareto') if key in result]
        if any(r['complete'] and r['constraint_measured'] for r in samples) and not any(r['feasible'] for r in samples):
            result['next_run'] = {
                'tool': 'propose_pb9_optimizer_config',
                'guidance': 'When recommending new limits, include a save-only review now. For a standalone '
                            'Vast job use a new name, verified source_job_id and limit_updates. Check the '
                            'joint recovery_sweep first. Use present_user_choices for essential decisions. '
                            'Respect analysis-only requests. No stop, queue, launch or rental.'}
        return result
    finally:
        _SCAN_SLOT.release()


def saved_run(engine, result_path, args):
    """Resolve only the managed optimizer directory enumerated by PBGui."""
    from backend.ai.ai_capabilities import AICapabilityError
    root = engine._resolve_result_path(result_path)
    _, paths = engine._pareto_files_for_listing(root)
    binary = root / 'all_results.bin'
    if paths:
        first = json.loads(read_regular_file_nofollow(paths[0], root, max_bytes=4 * 1024**2))
    else:
        first = engine._all_results_first(binary)
    if not first or not isinstance(first.get('config'), dict):
        raise AICapabilityError('No saved native PB9 optimizer settings available.')
    result = _diagnose(first['config'], args, paths=paths,
                       scan=(lambda dd, days: _scan_binary(binary, dd, days)) if binary.is_file() else None)
    history = result.get('all_results')
    marker = root / '.pbgui_vast.json'
    if marker.exists() and (history or 'next_run' in result):
        try:
            source = json.loads(read_regular_file_nofollow(marker, root, max_bytes=64 * 1024))
            identifier = source.get('job_id')
            if 'next_run' in result and isinstance(identifier, str) and re.fullmatch('[0-9a-f]{32}', identifier):
                result['next_run']['verify_job_id_against_run_resource'] = identifier
            if not history:
                return result
            total = source.get('evaluations')
            if source.get('partial') or source.get('collection_incomplete'):
                history['truncated'] = True
            elif type(total) is int and total >= history['checked']:
                history['reported_total'] = total
                history['truncated'] |= total > history['checked']
        except (OSError, RuntimeError, ValueError, AttributeError) as exc:
            _log(SERVICE, 'PB9 diagnostic coverage unavailable', level='WARNING', meta={'error_type': type(exc).__name__})
            if history:
                history['truncated'] = True
    if history and history['truncated']:
        history['coverage'] = 'Partial prefix only. Report checked versus reported_total when available. Do not extrapolate.'
    return result


def _checked_report(raw, dd, days):
    """Only fixed keys and finite numeric aggregates may cross the worker boundary."""
    report = json.loads(raw)
    template = _summarize((), dd, days)
    template['truncated'] = False

    def check(value, expected):
        """Reject additions, strings, missing fields and invalid counters."""
        if isinstance(expected, dict):
            return (isinstance(value, dict) and value.keys() == expected.keys()
                    and all(check(value[k], v) for k, v in expected.items()))
        if expected is None:
            return value is None or (type(value) in (float, int) and math.isfinite(value))
        if type(expected) is bool:
            return type(value) is bool
        return type(value) is int and 0 <= value <= report['checked'] <= 2**53 - 1

    if (not check(report, template) or not report['feasible'] <= report['constraint_measured'] <= report['checked'] - report['liquidated']
            or sum(report[k] for k in ('complete', 'incomplete', 'liquidated', 'missing_suite_metrics')) != report['checked']
            or not report['positive_and_dd_ok'] <= report['positive_all'] <= report['complete']
            or any(v['count'] > report['positive_and_dd_ok'] for v in report['recovery_sweep'].values())):
        raise ValueError('Invalid worker diagnostics')
    return report


def _live_scan(store, identifier, lease, dd, days):
    """Run fixed PBGui code on the verified existing worker. No model-provided code or paths."""
    from backend.vast.vast_collect import owned_work
    from backend.vast.vast_credentials import VastCredentialStore
    from backend.vast.vast_job_runner import owned_instance, validate_intent
    from backend.vast.vast_provider import VastClient
    from backend.vast.vast_snapshot import work_boundary
    from backend.vast.vast_transfer import WorkerConnection

    with owned_work() as cancel:
        end = time.monotonic() + 35

        def remaining():
            """Cancel on shutdown and keep connection and processing time bounded."""
            seconds = end - time.monotonic()
            if seconds <= 0 or cancel.is_set():
                raise VastError('Optimizer diagnostic interrupted', 409)
            return seconds

        def verify():
            """Bind the scan to one active job and the same rental throughout."""
            row = store.read(identifier)
            rental = store.read(lease)
            if (row.get('status') != 'running' or row.get('deleted_at') or row.get('runtime') != 'pb9'
                    or row.get('loop_id') or row.get('kind') in ('worker', 'calibration')
                    or (row.get('lease_id') or identifier) != lease
                    or rental.get('instance_id') != instance or rental.get('rental_state') != 'active'
                    or (lease != identifier and rental.get('active_job') != identifier)):
                raise VastError('Optimizer ownership changed', 409)

        with work_boundary(remaining):
            instance = store.read(lease).get('instance_id')
            if type(instance) is not int or instance <= 0:
                raise VastError('No active optimizer worker', 409)
            verify()
            intent = validate_intent(store.read(lease, 'intent.json'), lease)
            identity = store.directory(lease)
            if not all((identity / name).is_file() and not (identity / name).is_symlink()
                       for name in ('known_hosts', 'ssh-key', 'ssh-attached.json')):
                raise VastError('Worker identity unavailable', 409)
            client = VastClient(VastCredentialStore(store.root).secrets()['api_key'])
            row = owned_instance(client, intent, fresh=True, expected_id=instance)
            if not row or row.get('id') != instance or row.get('actual_status') != 'running':
                raise VastError('Verified optimizer worker unavailable', 409)
            verify()
            conn = WorkerConnection(store, identifier, row, lease_id=lease)
            script = inspect.getsource(_summarize) + '\n' + inspect.getsource(_scan_binary) + (
                '\nimport json, os, pathlib\nos.nice(10)\n'
                'root = pathlib.Path(' + repr(conn.remote_root) + ') / "output/optimize_results"\n'
                'file, = root.glob("*/all_results.bin")\n'
                'if file.resolve() != file: raise ValueError("Unexpected path")\n'
                f'print(json.dumps(_scan_binary(file, {dd!r}, {days!r}), allow_nan=False))\n'
            )
            with tempfile.TemporaryFile() as stream:
                stream.write(script.encode())
                stream.seek(0)
                raw = conn.command('/usr/local/bin/python -IB -', stdin=stream, timeout=remaining(),
                                   max_output=16384, cancel_event=cancel, record_transport_failure=False)
            verify()
            return _checked_report(raw, dd, days)


def cloud_job(store, identifier, row, args):
    """Inspect reviewed cloud input and optionally aggregate its active exact records."""
    from backend.vast.vast_jobs import job_id
    config = store.read(identifier, 'input/optimize.json')
    lease = job_id(row.get('lease_id') or identifier)
    result = _diagnose(config, args, scan=(lambda dd, days: _live_scan(store, identifier, lease, dd, days))
                       if row.get('status') == 'running' else None)
    if 'next_run' in result:
        result['next_run']['source_job_id'] = identifier
    return result
