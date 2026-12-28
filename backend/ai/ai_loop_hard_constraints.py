"""Deterministic PB9 contracts for explicit numeric user ceilings."""
from __future__ import annotations

import math
import re

SERVICE = 'AILoop'
METRIC = 'drawdown_max_fraction_strategy_equity'
SEARCH_PARAMETERS = ('base_qty_fraction', 'entry_qty_exposure_coefficient')
_DD = r'(?:drawdown_max_fraction_strategy_equity|drawdown|dd)\b'
_MAX = (r'(?:max(?:imum|imal(?:er|en)?)?\.?|h[oö]chstens|hoechstens|at\s+most|'
        r'no\s+more\s+than|must\s+not\s+exceed|nicht\s+mehr\s+als|<=|≤)')
_VALUE = (r'(?P<number>[+-]?(?:\d+(?:[.,]\d+)?|[.,]\d+))\s*'
          r'(?P<unit>%|prozent\b|percent\b)?(?![\w%]|[.,]\d)')
_PATTERNS = tuple(re.compile(r'(?<!\w)' + pattern, re.IGNORECASE) for pattern in (
    _MAX + r'\s+(?:von\s+|of\s+)?' + _VALUE + r'\s*' + _DD,
    _DD + r'\s*' + _MAX + r'\s*(?:von\s+|of\s+|[:=]\s*)?' + _VALUE,
    _MAX + r'\s*' + _DD + r'\s*(?:von\s+|of\s+|[:=]\s*)?' + _VALUE,
    _DD + r'\s*[- ]?(?:grenze|limit|ceiling|obergrenze)\s*(?:von\s+|of\s+|[:=]\s*)?' + _VALUE,
))


def _drawdown_ceiling(goals):
    """Recognize explicit DE/EN numeric caps; never invent percentages or resolve conflicts."""
    text = goals.get('text') or ''
    values = []
    matched_spans = []
    for pattern in _PATTERNS:
        for match in pattern.finditer(text):
            value = float(match['number'].replace(',', '.'))
            if match['unit']:
                value /= 100
            if not math.isfinite(value) or not 0 <= value <= 1:
                raise ValueError('State maximum drawdown as a fraction from 0 to 1 or an explicit percentage, e.g. 20%')
            # User reports are not permitted to become autonomous training evidence.
            boundary = r'[\n;!?]|(?<!\d)\.|\.(?!\d)'
            before = re.split(boundary, text[:match.start()])[-1][-70:]
            after = re.split(boundary, text[match.end():])[0][:90]
            clause = before + match.group() + after
            if re.search(r'holdout|full[ -]time[ -]range', clause, re.I) and not re.search(r'train', clause, re.I):
                raise ValueError('Clarify the hard drawdown ceiling for training windows; Holdout/Full Time Range are user-only reports')
            values.append(value)
            matched_spans.append(match.span())
    target = (goals.get('targets') or {}).get('drawdown')
    if target is not None:
        if type(target) not in (int, float) or not math.isfinite(target) or not 0 <= target <= 1:
            raise ValueError('Explicit drawdown target must be a finite fraction from 0 to 1')
        values.append(float(target))
    if len(set(values)) > 1:
        raise ValueError('Conflicting drawdown ceilings: review one explicit maximum for the training windows')
    cap_request = (_DD + r'\s*(?:' + _MAX + r'|<|[- ]?(?:grenze|limit|ceiling|obergrenze))'
                   + r'|' + _MAX + r'\s+(?:' + _DD + r'|[^\n;.!?]{0,30}\s+' + _DD + r')')
    for marker in re.finditer(cap_request, text, re.I):
        if not any(start <= marker.start() and marker.end() <= end for start, end in matched_spans):
            raise ValueError('State the hard training drawdown ceiling numerically, e.g. Drawdown <= 20%')
    return values[0] if values else None


def required_cpu_constraints(settings, config):
    """Derive the contract from reviewed goals, never optimizer filters or AI replies."""
    from backend.loops.loop_runtime import native
    if not native(config):
        return []
    ceiling = _drawdown_ceiling(settings.get('goals') or {})
    return [] if ceiling is None else [{'metric': METRIC, 'direction': 'min', 'target': ceiling,
                                       'scope': 'each_training_window'}]


def required_search_constraints(settings, config):
    """Bind explicitly named PB9 EMA Anchor ceilings, without freezing starting bounds."""
    from backend.loops.loop_runtime import native
    if not native(config):
        return []
    text = ((settings.get('goals') or {}).get('text') or '').replace('`', '').replace('**', '')
    result = []
    for parameter in SEARCH_PARAMETERS:
        name = re.escape(parameter) + r'\b'
        patterns = (
            name + r'\s*' + _MAX + r'\s*(?:von\s+|of\s+|[:=]\s*)?' + _VALUE,
            _MAX + r'\s*' + name + r'\s*(?:von\s+|of\s+|[:=]\s*)?' + _VALUE,
            _MAX + r'\s+' + _VALUE + r'\s*' + name,
        )
        values, spans = [], []
        for pattern in patterns:
            for match in re.finditer(r'(?<!\w)' + pattern, text, re.I):
                value = float(match['number'].replace(',', '.')) / (100 if match['unit'] else 1)
                if not math.isfinite(value) or value < 0:
                    raise ValueError('State a finite nonnegative maximum for ' + parameter)
                values.append(value)
                spans.append(match.span())
        if len(set(values)) > 1:
            raise ValueError('Conflicting reviewed maximums for ' + parameter)
        marker_pattern = (name + r'\s*(?:' + _MAX + r'|<)|' + _MAX + r'\s*(?:' + name
                          + r'|\s+[^\s;!?]+(?:\s+(?:%|percent|prozent))?\s+' + name + r')')
        for marker in re.finditer(r'(?<!\w)(?:' + marker_pattern + ')', text, re.I):
            if not any(start <= marker.start() and marker.end() <= end for start, end in spans):
                raise ValueError('State the reviewed search ceiling numerically: ' + parameter + ' <= number')
        if values:
            result.append({'parameter': 'strategy.ema_anchor.' + parameter, 'maximum': values[0],
                           'scope': 'all_native_policies_and_overrides'})
    return result


def search_ceiling_for_path(constraints, path):
    """Resolve an active native bound path; quantization steps are not ceiling values."""
    scope, _, tail = path.removeprefix('bot.').partition('.')
    if scope in {'global', 'long', 'short'}:
        return next((item['maximum'] for item in constraints if item['parameter'] == tail), None)
    return None


def validate_hard_cpu_constraints(record, config, rubric):
    """Block missing, loosened, inverted or fallback-metric rules before new backend work."""
    required = required_cpu_constraints(record.get('settings') or {}, config)
    if not rubric and record.get('phase') in {None, 'interpret'}:
        return required  # Interpretation may run, but no optimizer/rental is admitted yet.
    for constraint in required:
        valid = any(isinstance(rule, dict) and rule.get('metrics') == [constraint['metric']]
                    and rule.get('direction') == 'min' and rule.get('enabled', True) is True
                    and type(rule.get('target')) in (int, float) and rule['target'] == constraint['target']
                    and rule.get('reducer') in (None, 'max', 'worst') for rule in (rubric or []))
        if not valid:
            raise ValueError('Preserve the reviewed hard CPU constraint: ' + constraint['metric']
                             + ' <= ' + str(constraint['target'])
                             + ' in every training window; require a standalone min rule with that exact target. New work is blocked.')
    return required
