"""Immutable Linux process proofs, with strict compatibility for legacy records."""
from __future__ import annotations

import math
from pathlib import Path
import sys
import uuid


class ProcessIdentityUncertain(RuntimeError):
    """An existing owner cannot be verified; retain it and block destructive actions."""


def identity_fields(record: dict, prefix: str = "") -> dict:
    """Preserve complete or malformed proofs so readers cannot silently downgrade."""
    return {prefix + key: record[prefix + key] for key in ("boot_id", "start_ticks")
            if prefix + key in record}


def valid_kernel_proof(record: dict, prefix: str = '') -> bool:
    """Validate both proof fields without reading a PID or accepting partial records."""
    boot, ticks = record.get(prefix + 'boot_id'), record.get(prefix + 'start_ticks')
    try:
        return (isinstance(boot, str) and str(uuid.UUID(boot)) == boot
                and type(ticks) is int and ticks >= 0)
    except (ValueError, AttributeError):
        return False


def kernel_identity(pid: int, proc_root: Path = Path('/proc'), *, include_parent: bool = False) -> dict:
    """Read field 22 after comm's last parenthesis, bound to one kernel boot."""
    if type(pid) is not int or pid <= 0:
        raise ValueError('Invalid process PID')
    boot_path = proc_root / 'sys/kernel/random/boot_id'
    boot = boot_path.read_text(encoding='ascii').strip()
    if str(uuid.UUID(boot)) != boot:
        raise ValueError('Invalid kernel boot identifier')
    try:
        raw = (proc_root / str(pid) / 'stat').read_bytes()
    except FileNotFoundError as exc:
        raise ProcessLookupError(pid) from exc
    head, separator, suffix = raw.rpartition(b')')
    if not separator or int(head.split(b'(', 1)[0].strip()) != pid:
        raise ValueError('Invalid process stat record')
    fields = suffix.split()
    ticks = int(fields[19])
    if ticks < 0 or boot_path.read_text(encoding='ascii').strip() != boot:
        raise ValueError('Process boot identity changed')
    return {'boot_id': boot, 'start_ticks': ticks, **({'ppid': int(fields[1])} if include_parent else {})}


def capture_child_identity(pid: int, parent_pid: int) -> dict:
    """Bind a discovered child to its owner in the same kernel stat observation."""
    if sys.platform != 'linux':
        raise ProcessIdentityUncertain('Child kernel identity unavailable')
    proof = kernel_identity(pid, include_parent=True)
    if proof.pop('ppid') != parent_pid:
        raise ProcessLookupError(pid)
    return proof


def capture_identity_fields(pid: int) -> dict:
    """Require a kernel proof for new Linux launches; other platforms retain legacy identity."""
    if sys.platform != 'linux':
        return {}
    return kernel_identity(int(pid))


def process_record_matches(record: dict, process, prefix: str = '') -> bool:
    """Verify modern proofs exactly; never accept clock drift for old timestamp-only records."""
    pid = record.get(prefix + 'pid')
    if type(pid) is not int or pid <= 0:
        raise ProcessIdentityUncertain('Invalid process PID')
    proof = identity_fields(record, prefix)
    if proof:
        boot, ticks = record.get(prefix + 'boot_id'), record.get(prefix + 'start_ticks')
        if sys.platform != 'linux' or not valid_kernel_proof(record, prefix):
            raise ProcessIdentityUncertain('Invalid kernel process identity proof')
        try:
            if str(uuid.UUID(boot)) != boot:
                raise ValueError('Invalid boot identifier')
            current = kernel_identity(pid)
        except ProcessLookupError:
            return False
        except (OSError, ValueError, IndexError, UnicodeError) as exc:
            raise ProcessIdentityUncertain('Kernel process identity is unavailable') from exc
        return current['boot_id'] == boot and current['start_ticks'] == ticks
    created, current = float(record[prefix + 'create_time']), float(process.create_time())
    if not math.isfinite(created) or not math.isfinite(current) or created <= 0:
        raise ProcessIdentityUncertain('Invalid legacy process creation time')
    if abs(current - created) > .01:
        raise ProcessIdentityUncertain('Legacy process identity changed; owner retained')
    return True
