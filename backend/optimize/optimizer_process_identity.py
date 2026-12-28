"""Read-only, path-free evidence for the shared local optimizer ownership check."""
from __future__ import annotations

import math
from pathlib import Path
import psutil
from backend.services.linux_process_identity import identity_fields, process_record_matches, ProcessIdentityUncertain


def inspect_optimizer_process(record, markers, python_flags=(), *, process_api=psutil):
    """Check immutable identity plus trusted runner markers without exposing private proof or argv."""
    evidence = {'status': 'unavailable', 'reason': 'invalid_ownership', 'checks': {}}
    modern = bool(identity_fields(record)) if isinstance(record, dict) else False
    try:
        pid, created = int(record['pid']), float(record['create_time'])
        if pid <= 0 or (not modern and (not math.isfinite(created) or created <= 0)):
            return evidence
        evidence.update(pid=pid, recorded_create_time=created)
        process = process_api.Process(pid)
        current = float(process.create_time())
        if not math.isfinite(current):
            evidence['reason'] = 'invalid_process_create_time'
            return evidence
        evidence['process_create_time'] = current
        identity_key = 'kernel_identity' if modern else 'create_time'
        uncertain = None
        try:
            identity_ok = process_record_matches(record, process)
        except ProcessIdentityUncertain:
            identity_ok = False
            uncertain = 'kernel_identity_unavailable' if modern else 'legacy_identity_uncertain'
        checks = evidence['checks']
        checks[identity_key] = identity_ok
        command = [str(part) for part in process.cmdline()]
        evidence['command_arg_count'] = len(command)
        flags = list(python_flags)
        checks['python_flags'] = command[1:1 + len(flags)] == flags
        if not checks['python_flags']:
            evidence.update(status='mismatch', reason='python_flags_mismatch')
            return evidence
        command = command[:1] + command[1 + len(flags):]
        checks['argument_count'] = len(command) == 10
        for name, (index, expected) in markers.items():
            allowed = {str(expected)}
            if name == 'runner_script':
                path = Path(expected)
                # Detached jobs launched before the checkout moved retain the old argv.
                for generation in ('pb8', 'pb9'):
                    if path.parts[-3:] == ('backend', generation, f'{generation}_optimize_runner.py'):
                        allowed.add(str(path.parents[2] / path.name))
            checks[name] = len(command) > index and command[index] in allowed
        failed = next((name for name, passed in checks.items() if name != identity_key and not passed), None)
        if failed:
            evidence.update(status='mismatch', reason=f'{failed}_mismatch')
        elif uncertain:
            evidence.update(status='unavailable', reason=uncertain)
        elif not identity_ok:
            evidence.update(status='mismatch', reason=f'{identity_key}_mismatch')
        else:
            evidence.update(status='verified', reason='matched')
    except process_api.ZombieProcess:
        evidence['reason'] = 'process_zombie'
    except process_api.NoSuchProcess:
        evidence['reason'] = 'process_missing'
    except process_api.AccessDenied:
        evidence['reason'] = 'process_access_denied'
    except OSError:
        evidence['reason'] = 'process_read_failed'
    except (KeyError, ValueError, TypeError, OverflowError):
        evidence['reason'] = 'kernel_identity_unavailable' if modern else 'invalid_ownership'
    return evidence
