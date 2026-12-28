"""Bounded read-only evidence for explaining an owned Loop's reviewed search scope."""
from __future__ import annotations

import math
import json
import re

from backend.core.logging_helpers import _redact_text

SERVICE = 'AILoop'


def _text(value, limit=2000):
    """Redact persisted text before exposing it as untrusted historical evidence."""
    if not isinstance(value, str):
        return None
    value = _redact_text(value[:32000])
    value = re.sub(r'https?://[^\s\"\'<>]+', '[URL]', value)
    value = re.sub(r'(?<![\w.])(?:/[\w./:+@%~-]+|[A-Za-z]:\\[^\s\"\'<>]+)', '[PATH]', value)
    return re.sub(r'[\x00-\x08\x0b-\x1f\x7f]', ' ', value)[:limit]


def _public(value, depth=0):
    """Keep bounded public parameters, never arbitrary nested source/config payloads."""
    if depth > 6:
        return None
    if value is None or type(value) is bool:
        return value
    if type(value) in (int, float):
        return value if abs(value) <= 10**18 and math.isfinite(value) else None
    if isinstance(value, str):
        return _text(value)
    if isinstance(value, list):
        return [_public(item, depth + 1) for item in value[:40]]
    if isinstance(value, dict):
        result = {}
        for key, child in list(value.items())[:40]:
            if not isinstance(key, str):
                continue
            normalized = re.sub('[^a-z0-9]', '', key.lower())
            if normalized in {'config', 'overrides', 'prompt', 'response', 'modeloutput', 'provideroutput'}:
                continue
            if any(part in normalized for part in ('secret', 'token', 'password', 'credential',
                                                   'apikey', 'privatekey', 'cookie', 'authorization', 'path')):
                continue
            result[_text(key, 160)] = _public(child, depth + 1)
        return result
    return None


def _value(value, max_bytes=768):
    """Omit oversized/summarized change values instead of implying complete evidence."""
    projected = _public(value)
    truncated = (len(json.dumps(value, ensure_ascii=False, default=str).encode('utf-8')) > max_bytes
                 or isinstance(value, dict) and 'summary' in value)
    if len(json.dumps(projected, ensure_ascii=False).encode('utf-8')) > max_bytes:
        return {'omitted': True, 'reason': 'Value exceeds the bounded evidence size'}, True
    return projected, truncated


def _trial_state(job):
    """Read canonical search settings only from a retained executed optimizer snapshot."""
    from backend.loops.pb8_loop_exploration import _limits, _scoring
    result = {'operation': _text(job.get('operation'), 80), 'status': _text(job.get('status'), 80),
              'configuration_source': 'executed_config', 'limits_available': False, 'scoring_available': False}
    config = job.get('executed_config')
    if (not isinstance(config, dict) or not isinstance(config.get('optimize'), dict)
            or not job.get('started') and job.get('status') not in {'running', 'completed', 'complete'}):
        result['configuration_source'] = 'executed_snapshot_unavailable'
        return result, None, None
    limits = scoring = None
    for section, normalize in (('limits', _limits), ('scoring', _scoring)):
        raw = config['optimize'].get(section)
        if not isinstance(raw, list) or len(raw) > 40:
            continue
        if any(not isinstance(entry, dict) or not isinstance(entry.get('metric'), str)
               or 'enabled' in entry and type(entry['enabled']) is not bool for entry in raw):
            continue
        try:
            normalized = normalize(config)
        except (ValueError, TypeError, KeyError):
            continue
        if section == 'limits':
            limits = normalized
            public = []
            for key, threshold in sorted(limits.items()):
                metric, operator, scenario, reducer = json.loads(key)
                public.append({'metric': metric, 'penalize_if': operator, 'scenario': scenario,
                               'reducer': reducer, 'threshold': threshold})
        else:
            scoring = normalized
            public = scoring
        result[section], result[section + '_incomplete'] = _value(public, 4000)
        result[section + '_available'] = True
    return result, limits, scoring


def _optimizer_chronology(row, selected_rounds):
    """Compute adjacent-round transitions; do not turn baseline diffs or AI prose into a timeline."""
    grouped = {}
    for job in row.get('jobs') or []:
        number = job.get('round')
        if (job.get('kind') == 'optimizer' and not job.get('observer_only')
                and type(number) is int and 0 <= number <= 10000):
            grouped.setdefault(number, []).append(job)
    result = []
    for number in sorted(selected_rounds):
        jobs, previous = grouped.get(number, []), grouped.get(number - 1, [])
        trials = []
        for job in jobs[:4]:
            state, limits, scoring = _trial_state(job)
            state['comparison_basis'] = 'unavailable'
            state['filter_transitions'] = []
            state['filter_transition_comparison_available'] = False
            if len(jobs) == 1 and len(previous) == 1:
                _, old_limits, old_scoring = _trial_state(previous[0])
                state['comparison_basis'] = 'adjacent_round_snapshot_incomplete'
                state['previous_display_round'] = number
                state['previous_operation'] = _text(previous[0].get('operation'), 80)
                if limits is not None and old_limits is not None:
                    state['comparison_basis'] = 'previous_round_executed_single_trial'
                    for key in sorted(limits.keys() | old_limits.keys()):
                        if key in limits and key in old_limits and limits[key] == old_limits[key]:
                            continue
                        metric, operator, scenario, reducer = json.loads(key)
                        state['filter_transitions'].append({
                            'metric': _text(metric, 160), 'penalize_if': _text(operator, 80),
                            'scenario': _public(scenario), 'reducer': _public(reducer),
                            'change': 'activated' if key not in old_limits else 'deactivated' if key not in limits else 'threshold_changed',
                            'previous_threshold': _public(old_limits.get(key)), 'threshold': _public(limits.get(key)),
                            'previous_display_round': number, 'display_round': number + 1})
                    state['filter_transition_comparison_available'] = True
                if scoring is not None and old_scoring is not None:
                    state['scoring_changed_from_previous_round'] = scoring != old_scoring
            elif len(jobs) > 1 or len(previous) > 1:
                state['comparison_basis'] = 'parallel_trials_no_unique_predecessor'
            trials.append(state)
        result.append({'round': number, 'display_round': number + 1, 'trials': trials,
                       'trial_count': len(jobs), 'trials_truncated': len(jobs) > len(trials)})
    return result


def project_loop_review_context(row, offset=0, limit=5):
    """Separate recorded requirements from starting filters and paged AI-reported changes."""
    from backend.loops.pb8_loop_research import enabled
    settings = row.get('settings') or {}
    source = settings.get('source') or {}
    request = source.get('loop_request') or {}
    original = request.get('text') if isinstance(request, dict) else None
    goals = settings.get('goals') or {}
    initial = (row.get('initial_config') or {}).get('optimize') or {}
    history = row.get('history') or []
    pages = []
    for item in history[offset:offset + limit]:
        if not isinstance(item, dict):
            pages.append({'evidence_unavailable': True})
            continue
        changes = []
        truncated = False
        for trial in item.get('changes') or []:
            for field in trial.get('fields') or []:
                path = field.get('path')
                if not isinstance(path, str) or not re.fullmatch(r'optimize\.(?:bounds(?:\.[A-Za-z0-9_]+)*|limits|scoring)', path):
                    continue
                if len(changes) >= 20:
                    truncated = True
                    continue
                before, before_incomplete = _value(field.get('before'))
                after, after_incomplete = _value(field.get('after'))
                changes.append({'operation': _text(trial.get('operation'), 80),
                                'path': path[:160], 'before': before, 'after': after,
                                'values_incomplete': before_incomplete or after_incomplete})
        number = item.get('round')
        number = number if type(number) is int and 0 <= number <= 10000 else None
        pages.append({'round': number, 'display_round': number + 1 if number is not None else None,
                      'optimizer_changes_basis': 'initial_config_vs_trial_config',
                      'reported_reason': _text(item.get('reason'), 1000), 'optimizer_changes': changes,
                      'changes_truncated': truncated})
    initial, initial_incomplete = _value({key: initial[key] for key in ('limits', 'scoring') if key in initial}, 4000)
    goals, goals_incomplete = _value({key: goals[key] for key in
                                    ('coins', 'direction', 'positions', 'max_twe', 'positions_by_side', 'presets', 'targets') if key in goals}, 4000)
    from backend.ai.ai_loop_hard_constraints import required_cpu_constraints, validate_hard_cpu_constraints
    constraint_state = {'required': [], 'status': 'not_requested'}
    try:
        constraint_state['required'] = required_cpu_constraints(settings, row.get('initial_config') or {})
        if constraint_state['required']:
            if not row.get('rubric') and row.get('phase') in {None, 'interpret'}:
                constraint_state['status'] = 'pending_interpretation'
            else:
                validate_hard_cpu_constraints(row, row.get('initial_config') or {}, row.get('rubric'))
                constraint_state['status'] = 'validated'
    except ValueError as exc:
        constraint_state.update(status='blocked', error=_text(str(exc)))
    search_state = {'required': [], 'status': 'not_requested'}
    try:
        from backend.ai.ai_loop_hard_constraints import required_search_constraints
        from backend.ai.ai_loop_search_constraints import validate_search_constraints
        search_state['required'] = required_search_constraints(settings, row.get('initial_config') or {})
        if search_state['required']:
            validate_search_constraints(settings, row['initial_config'])
            search_state['status'] = 'validated'
    except ValueError as exc:
        search_state.update(status='blocked', error=_text(str(exc)))
    rubric, rubric_incomplete = _value([{key: rule[key] for key in
        ('goal', 'metrics', 'direction', 'target', 'reducer', 'enabled') if key in rule}
        for rule in (row.get('rubric') or []) if isinstance(rule, dict)], 4000)
    return {
        'original_request': {'available': isinstance(original, str) and bool(original.strip()),
                             'text': _text(original, 8000),
                             'redacted': isinstance(original, str) and _text(original, 8000) != original[:8000],
                             'truncated': isinstance(original, str) and len(original) > 8000,
                             'mode': _text(request.get('mode'), 80) if isinstance(request, dict) else None,
                             'source': 'settings.source.loop_request.text'},
        'goals': goals, 'goals_incomplete': goals_incomplete,
        'goal_text': _text((settings.get('goals') or {}).get('text'), 8000),
        'goal_text_truncated': len(str((settings.get('goals') or {}).get('text') or '')) > 8000,
        'optimizer_settings_research': enabled(row),
        'fixed_controls': {key: _public(settings[key]) for key in
                           ('strategy_enabled', 'scenario_enabled', 'hsl_mode') if key in settings},
        'initial_optimizer': initial, 'initial_optimizer_incomplete': initial_incomplete,
        'hard_cpu_constraints': constraint_state, 'cpu_rubric': rubric, 'cpu_rubric_incomplete': rubric_incomplete,
        'protected_search_constraints': search_state,
        'history': pages,
        'optimizer_rounds': _optimizer_chronology(row, {item['round'] for item in pages if item.get('round') is not None}),
        'pagination': {'offset': offset, 'returned': len(pages), 'total': len(history),
                       'next_offset': offset + limit if offset + limit < len(history) else None},
        'interpretation': (
            'Historical evidence only; this read grants no permission. In optimizer-settings research, '
            'Bounds/Limits/Scoring may vary subject to the recorded user requirements. Starting filters '
            'are not automatically immutable requirements. Read the original request and relevant history '
            'together with goal_text (a preserved-reuse request may only say to start existing objectives) '
            'before alleging unauthorized changes; missing or truncated evidence leaves that unconfirmed. '
            'reported_reason is the recorded AI explanation, not independent causal proof. '
            'Use optimizer_rounds for chronology: filter_transitions are computed from retained executed '
            'snapshots of consecutive single-trial rounds. History optimizer_changes compare to the INITIAL '
            'configuration, not the previous round. A reason may discuss the next experiment. '
            'Missing snapshots, round gaps and parallel trials do not establish a unique transition. '
            'Training limits must be checked against matching training windows; Holdout/Full Time Range '
            'reports cannot establish a training-limit violation. Round numbers in stored history are zero-based.'),
    }
