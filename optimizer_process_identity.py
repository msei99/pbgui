"""Read-only, path-free evidence for the shared local optimizer ownership check."""
from __future__ import annotations

import math

import psutil


def inspect_optimizer_process(record, markers, python_flags=(), *, process_api=psutil):
    """Return individual checks without exposing argv, environment or exception text.

    Marker indices address the command after removing the required Python flags.
    Only the caller supplies trusted expected markers; nothing here signals a PID.
    """
    evidence = {'status': 'unavailable', 'reason': 'invalid_ownership', 'checks': {}}
    try:
        pid = int(record['pid'])
        created = float(record['create_time'])
        if pid <= 0 or not math.isfinite(created) or created <= 0:
            return evidence
        evidence.update(pid=pid, recorded_create_time=created)
        process = process_api.Process(pid)
        current = float(process.create_time())
        if not math.isfinite(current):
            evidence['reason'] = 'invalid_process_create_time'
            return evidence
        evidence['process_create_time'] = current
        checks = evidence['checks']
        checks['create_time'] = abs(current - created) <= 0.01
        if not checks['create_time']:
            evidence.update(status='mismatch', reason='create_time_mismatch')
            return evidence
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
            checks[name] = len(command) > index and command[index] == str(expected)
        failed = next((name for name, passed in checks.items() if not passed), None)
        evidence.update(status='mismatch' if failed else 'verified',
                        reason=f'{failed}_mismatch' if failed else 'matched')
    except process_api.ZombieProcess:
        evidence['reason'] = 'process_zombie'
    except process_api.NoSuchProcess:
        evidence['reason'] = 'process_missing'
    except process_api.AccessDenied:
        evidence['reason'] = 'process_access_denied'
    except OSError:
        evidence['reason'] = 'process_read_failed'
    except (KeyError, ValueError, TypeError, OverflowError):
        evidence['reason'] = 'invalid_ownership'
    return evidence
