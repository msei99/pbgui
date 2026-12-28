"""Bounded, non-secret read projections of persisted Loop decision failures."""
from __future__ import annotations

import math
import re

from backend.core.logging_helpers import _redact_text

SERVICE = 'AILoop'
ARCHIVE_FIELDS = {'settings', 'ai_pause', 'claude_decision_rejections',
                  'last_ai_request', 'ai_evidence_status'}


def _scalar(value):
    """Redact credentials, URLs and filesystem paths before bounding persisted text."""
    if value is None or type(value) is bool:
        return value
    if type(value) is int:
        return value if abs(value) <= 10**18 else None
    if type(value) is float:
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        value = _redact_text(value[:8000])
        value = re.sub(r'https?://[^\s\"\'<>]+', '[URL]', value)
        value = re.sub(r'(?<![\w.])(?:/[\w./:+@%~-]+|[A-Za-z]:\\[^\s\"\'<>]+)', '[PATH]', value)
        return re.sub(r'[\x00-\x1f\x7f]', ' ', value)[:500]
    return None


def _fields(value, names):
    """Unknown nested objects, configs, prompts and response bodies are never projected."""
    return {key: _scalar(value[key]) for key in names if key in value
            and (value[key] is None or type(value[key]) in (bool, int, float, str))} if isinstance(value, dict) else {}


def _rejection(value):
    """Keep rejection kinds and parser/validator facts, without model output."""
    result = _fields(value, ('kind', 'message', 'error_type', 'line', 'column', 'position',
                             'call_id', 'round', 'stage', 'response_characters', 'response_sha256', 'at'))
    if isinstance(value, dict) and isinstance(value.get('missing_pages'), list):
        result['missing_pages'] = [_scalar(item) for item in value['missing_pages'][:16]
                                   if type(item) in (str, int)]
    return result


def project_loop_ai_diagnostics(row):
    """Project one owned run, idempotently through the support redaction boundary."""
    pause = row.get('ai_pause') or {}
    result = {'diagnostics_version': 1,
              'ai_model': _fields(row.get('settings') or row.get('ai_model') or {},
                                  ('provider', 'model', 'effort', 'service_tier')),
              'ai_pause': _fields(pause, ('reason', 'message', 'at', 'phase')),
              'last_ai_request': _fields(row.get('last_ai_request'),
                  ('id', 'stage', 'provider', 'model', 'phase', 'started_at', 'ended_at', 'outcome',
                   'decision_status', 'missing_required_pages', 'compactions', 'input_characters')),
              'ai_evidence_status': _fields(row.get('ai_evidence_status'),
                  ('snapshot', 'tool_calls', 'dialogs', 'required_pages', 'optional_read_budget_notices'))}
    details = pause.get('details') if isinstance(pause, dict) else None
    if isinstance(details, dict):
        result['ai_pause']['details'] = _fields(details, ('stage', 'attempts', 'code', 'reason'))
        if isinstance(details.get('rejections'), list):
            result['ai_pause']['details']['rejections'] = [_rejection(item) for item in details['rejections'][-4:]]
    rejected = row.get('claude_decision_rejections')
    if isinstance(rejected, list):
        result['claude_decision_rejections'] = [_rejection(item) for item in rejected[-4:]]
    request = row.get('last_ai_request')
    if isinstance(request, dict) and isinstance(request.get('rejection'), dict):
        result['last_ai_request']['rejection'] = _rejection(request['rejection'])
    return result
