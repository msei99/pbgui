"""Public tool activity describes verified operations without revealing raw arguments/results."""
from __future__ import annotations

import re

SERVICE = 'AIChat'
SPECIAL_TOOLS = {'read_pbgui_support_evidence', 'get_ai_loop_runs', 'get_pb9_ai_loop_runs'}
_SOURCE_PATH = re.compile(r'(?:[A-Za-z0-9_-]+\.py|(?:api|frontend)/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_.-]+\.(?:py|js|html|css))')
_SUPPORT = {'list_sources': ('Listing PBGui source files', 'PBGui source files loaded'),
            'search_source': ('Searching PBGui source code', 'PBGui source search complete'),
            'read_source': ('Reading PBGui source code', 'PBGui source section loaded'),
            'read_diagnostic': ('Reading PBGui diagnostic evidence', 'PBGui diagnostic evidence loaded'),
            'inspect_optimizer': ('Checking optimizer process ownership', 'Optimizer ownership check complete')}
_STATES = {'queued': 'queued', 'ready': 'ready', 'running': 'running', 'paused': 'paused',
           'replacing_gpu': 'replacing GPU', 'completed': 'completed', 'failed': 'failed',
           'stopped': 'stopped', 'unconfirmed': 'unconfirmed', 'stopping': 'stopping',
           'provisioning': 'provisioning', 'uploading': 'transferring inputs'}
_STEPS = {'collect': 'collecting old worker', 'deletion': 'confirming old rental deletion',
          'capacity': 'waiting for capacity', 'prepare': 'preparing replacement input',
          'rent': 'renting replacement', 'resume': 'waiting for replacement worker', 'done': 'replacement complete'}


def _count(result):
    """Count only bounded known collections; never copy their contents into activity."""
    for key, label in (('matches', 'matches returned'), ('files', 'files returned'),
                       ('lines', 'lines loaded'), ('diagnostic_keys', 'diagnostic entries'),
                       ('runs', 'runs returned'), ('jobs', 'jobs returned'), ('configs', 'configs returned')):
        if isinstance(result.get(key), list):
            return str(len(result[key])) + ' ' + label
    return ''


def capability_activity(name, arguments, *, started=None, completed=None, result=None, done=False, known_names=()):
    """Use public registered tool names and narrow factual summaries, never free-text evidence."""
    args = arguments if isinstance(arguments, dict) else {}
    data = result if isinstance(result, dict) else {}
    if not isinstance(name, str):
        return 'PBGui tool completed' if done else 'Using a PBGui tool'
    if name == 'read_pbgui_support_evidence':
        labels = _SUPPORT.get(args.get('tool'))
        if not labels:
            return 'Reading PBGui support evidence' if not done else 'PBGui support evidence loaded'
        message = labels[bool(done)]
        path = data.get('path') if done else None
        if args.get('tool') in {'read_source', 'search_source'} and isinstance(path, str) and _SOURCE_PATH.fullmatch(path):
            message += ' · ' + path[:160]
        count = _count(data) if done else ''
        return message + (' · request failed' if done and data.get('error') else ' · ' + count if count else '')
    if name in {'get_ai_loop_runs', 'get_pb9_ai_loop_runs'}:
        prefix = 'PB9 AI Loop' if name.startswith('get_pb9_') else 'AI Loop'
        if not done:
            return 'Reading ' + prefix + ' status, jobs and diagnostics'
        runs = data.get('runs')
        if isinstance(runs, list) and len(runs) == 1 and isinstance(runs[0], dict):
            row = runs[0]
            parts = [prefix + ' status loaded']
            status = row.get('status')
            if isinstance(status, str) and status in _STATES:
                parts.append(_STATES[status])
            replacement = row.get('gpu_replacement')
            step = replacement.get('step') if isinstance(replacement, dict) else None
            if isinstance(step, str) and step in _STEPS:
                parts.append(_STEPS[step])
            if isinstance(replacement, dict) and replacement.get('error'):
                parts.append('replacement error recorded')
            return ' · '.join(parts)
        count = _count(data)
        return prefix + ' status loaded' + (' · ' + count if count else '')
    if done and completed:
        return completed
    if not done and started:
        return started
    # A model-invented name must never become an argument/secret display channel.
    if not isinstance(name, str) or name not in known_names or not re.fullmatch(r'[a-z][a-z0-9_]{1,90}', name):
        return 'PBGui tool completed' if done else 'Using a PBGui tool'
    words = name.split('_')
    action = {'get': 'Reading', 'read': 'Reading', 'list': 'Listing', 'search': 'Searching',
              'propose': 'Preparing proposal for', 'preview': 'Checking preview of',
              'select': 'Selecting', 'inspect': 'Inspecting'}.get(words[0], 'Using')
    labels = {'pb9': 'PB9', 'pb8': 'PB8', 'pb7': 'PB7', 'ai': 'AI', 'pbgui': 'PBGui', 'vast': 'Vast.ai'}
    subject = ' '.join(labels.get(word, word) for word in words[1:])
    if not done:
        return action + ' ' + subject
    count = _count(data)
    return 'Completed: ' + subject + (' · ' + count if count else '')
