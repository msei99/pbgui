"""Resume cloud input archives over one owned, strictly authenticated SSH stream."""

import ipaddress
import gzip
import json
import os
from pathlib import Path
import re
import selectors
import shlex
import shutil
import signal
import subprocess
import tempfile
import time

from backend.core.logging_helpers import human_log
from backend.vast.vast_jobs import digest, job_id
from backend.vast.vast_provider import VastError, vast_relay_endpoint
from setup.vast_gpu_benchmark.cloud_worker import safe_path

SERVICE = "VastRunner"
FILE_PROGRESS_TIMEOUT = 180
_PROGRESS = re.compile(rb"^\s*([\d,]+)\s+\d+%\s")


def _safe_rsync_diagnostic(diagnostic: str) -> str:
    """Turn rsync's untrusted stderr into a short public failure category."""
    categories = (
        ('permission denied', 'authentication or permission denied'),
        ('host key verification failed', 'host identity verification failed'),
        ('no space left', 'remote disk full'),
        ('connection timed out', 'connection timed out'),
        ('connection reset', 'connection reset by peer'),
        ('broken pipe', 'connection interrupted'),
        ('connection refused', 'connection refused'),
        ('could not resolve', 'hostname resolution failed'),
    )
    return next((label for token, label in categories if token in diagnostic),
                'remote rsync or SSH operation failed')


def available(connection, timeout):
    """Retain the old transport only when either endpoint lacks rsync."""
    if shutil.which('rsync') is None:
        return False
    return connection.command(
        "if command -v rsync >/dev/null 2>&1; then printf rsync; fi",
        timeout=min(30, timeout)).strip() == b'rsync'


def ssh_arguments(connection):
    """Preserve the same pinned host identity used by the worker command channel."""
    job_id(connection.identifier)
    job_id(connection.lease_id)
    relay = vast_relay_endpoint(getattr(connection, 'row', {}))
    if relay != (connection.host, connection.port) and (
            not ipaddress.ip_address(connection.host).is_global or not 1 <= int(connection.port) <= 65535):
        raise VastError('Invalid rsync SSH endpoint', 422)
    return ['ssh', '-F', '/dev/null', '-o', 'ForwardAgent=no', '-o', 'ClearAllForwardings=yes', '-T', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
            '-o', 'ServerAliveInterval=10', '-o', 'ServerAliveCountMax=2',
            '-o', 'StrictHostKeyChecking=yes', '-o', 'IdentitiesOnly=yes',
            '-o', 'Compression=no', '-o', 'HostKeyAlias=pbgui-' + connection.lease_id,
            '-o', 'UserKnownHostsFile=' + str(connection.identity_directory / 'known_hosts'),
            '-i', str(connection.identity_directory / 'ssh-key'), '-p', str(connection.port)]


def _cancelled(connection):
    """Observe both job cancellation and rental cleanup while the child is running."""
    for identifier in {connection.identifier, connection.lease_id}:
        control = connection.store.read(identifier, 'control.json')
        if control.get('stop') or control.get('cleanup'):
            return True
    return False


class UploadWatch:
    """Measure two separate minutes of actual rsync progress within a single transfer."""

    def __init__(self):
        """Start the clock only once rsync reports payload bytes."""
        self.window = None
        self.slow_since = None
        self.previous = None

    def sample(self, now, count, total):
        """Return rate and duration only for sustained, materially costly slowdowns."""
        previous = self.previous
        self.previous = now, count
        if (not 0 < count < total or self.window is None or previous is None
                or not 0 <= now - previous[0] <= 10 or count < previous[1]):
            self.window = (now, count) if 0 < count < total else None
            self.slow_since = None
            return None
        start, initial = self.window
        if now - start < 60:
            return None
        self.window = now, count
        rate = (count - initial) / (now - start)
        if rate >= 128 * 1024 or total - count < max(16 * 1024**2, 900 * rate):
            self.slow_since = None
            return None
        if self.slow_since is None:
            self.slow_since = start
            return None
        return rate, now - self.slow_since


def _attempt(connection, args, deadline, total, offset, report, *, statistics=None):
    """Drain bounded progress/error streams and always reap rsync plus its SSH child."""
    process = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, start_new_session=True, env={**os.environ, 'LC_ALL': 'C'})
    pending = b''
    diagnostic = bytearray()
    started = time.monotonic()
    last_report = 0.0
    processed = offset
    last_progress = started
    watch = UploadWatch()
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            selector.register(process.stderr, selectors.EVENT_READ)
            while selector.get_map() or process.poll() is None:
                now = time.monotonic()
                if now >= deadline:
                    raise VastError('Rsync upload deadline reached; partial data retained')
                if now - last_report >= 1:
                    if _cancelled(connection):
                        raise VastError('Rsync upload cancelled; partial data retained', 422)
                    report(processed, max(0, processed - offset) / max(.001, now - started))
                    # SSH keepalives and file-list traffic can keep rsync's own
                    # timeout alive while no data reaches the GPU.
                    if (statistics is not None and now - last_progress >= FILE_PROGRESS_TIMEOUT
                            and process.poll() is None):
                        raise VastError('Rsync input transfer stalled; partial files retained', 502)
                    slow = watch.sample(now, processed - offset, total - offset)
                    if slow and not offset and process.poll() is None:
                        from backend.vast.vast_offline import handle_slow_upload
                        if handle_slow_upload(connection, processed, total, *slow):
                            raise VastError('Sustained slow upload. Rental cleanup requested.', 422)
                    last_report = now
                for key, _ in selector.select(.25):
                    value = os.read(key.fileobj.fileno(), 65536)
                    if not value:
                        selector.unregister(key.fileobj)
                    elif key.fileobj is process.stderr:
                        diagnostic.extend(value[:max(0, 8192 - len(diagnostic))])
                    else:
                        lines = re.split(rb'[\r\n]', pending + value)
                        pending = lines.pop()
                        if len(pending) > 8192:
                            raise VastError('Invalid rsync progress output', 422)
                        for line in lines:
                            if statistics is not None:
                                for title, field in ((b'Total transferred file size:', 'changed_bytes'),
                                                     (b'Literal data:', 'literal_bytes'),
                                                     (b'Total bytes sent:', 'sent_bytes')):
                                    if line.startswith(title):
                                        value = line[len(title):].strip().split()[0].replace(b',', b'')
                                        if value.isdigit():
                                            statistics[field] = int(value)
                            match = _PROGRESS.match(line)
                            if match:
                                count = int(match[1].replace(b',', b''))
                                # Append verification may resend a corrupt prefix;
                                # progress2 then includes both passes cumulatively.
                                if not 0 <= count <= 2 * total:
                                    raise VastError('Invalid rsync progress count', 422)
                                if min(total, count) > processed:
                                    last_progress = now
                                processed = min(total, count)
            code = process.wait(timeout=max(.01, deadline - time.monotonic()))
            report(processed, max(0, processed - offset) / max(.001, time.monotonic() - started))
            return code, diagnostic.decode(errors='replace').lower()
    finally:
        from backend.vast.vast_transfer import reap_process_group
        reap_process_group(process)


def upload(connection, archive: Path, *, timeout: int):
    """Resume a hash-named partial file, then publish only after full SHA256 verification."""
    archive = archive.resolve(strict=True)
    if not archive.is_relative_to(connection.directory.resolve()) or not archive.is_file():
        raise VastError('Invalid rsync input archive', 422)
    ssh = ssh_arguments(connection)
    deadline = time.monotonic() + timeout
    from backend.vast.vast_transfer import checked_digest
    def check():
        """Bound the initial archive hash as well as the actual rsync transfer."""
        if _cancelled(connection):
            raise VastError('Rsync upload cancelled; partial archive retained', 422)
        if time.monotonic() >= deadline:
            raise VastError('Rsync upload deadline reached; partial archive retained')
    total, checksum = archive.stat().st_size, checked_digest(archive, check)
    root = '/work/pbgui/jobs/' + job_id(connection.identifier)
    if connection.remote_root != root:
        raise VastError('Invalid rsync destination', 422)
    destination = root + '/rsync-' + checksum + '.tar.gz'

    def remaining():
        """Bound retries and verification by the rental's remaining upload time."""
        seconds = int(deadline - time.monotonic())
        if seconds <= 0:
            raise VastError('Rsync upload deadline reached; partial archive retained')
        return seconds

    def report(count, rate=0, stage='sending', verified=False):
        """Distinguish rsync progress from the final checksum-verified archive."""
        connection.store.update(connection.identifier, upload_progress={
            'transport': 'rsync', 'stage': stage, 'bytes': total if verified else 0,
            'transferred_bytes': count, 'total': total, 'bytes_per_second': rate})

    host = '[' + connection.host + ']' if ':' in connection.host else connection.host
    args = ['rsync', '--partial', '--append-verify', '--protect-args', '--no-compress',
            '--info=progress2', '--outbuf=L', '--timeout=60', '--chmod=F600',
            '-e', shlex.join(ssh), '--', str(archive), 'root@' + host + ':' + destination]
    for attempt in range(3):
        if _cancelled(connection):
            raise VastError('Rsync upload cancelled; partial archive retained', 422)
        script = ('import pathlib,hashlib; p=pathlib.Path(' + repr(destination) + '); '
                  'p.parent.mkdir(parents=True,exist_ok=True); '
                  'assert not p.is_symlink()\n'
                  'if p.exists() and p.stat().st_size >= ' + str(total) + ':\n'
                  ' with p.open("rb") as stream: valid=hashlib.file_digest(stream,"sha256").hexdigest()==' + repr(checksum) + '\n'
                  ' if not valid: p.unlink()\n'
                  'print(p.stat().st_size if p.exists() else 0)')
        raw = connection.command('python3 -c ' + shlex.quote(script), timeout=remaining())
        try:
            offset = int(raw)
            if not 0 <= offset <= total:
                raise ValueError('size')
        except ValueError:
            raise VastError('Invalid partial rsync archive size', 422) from None
        report(offset)
        code, diagnostic = _attempt(connection, args, deadline, total, offset, report)
        if code == 0:
            break
        permanent = any(token in diagnostic for token in (
            'permission denied', 'host key verification failed', 'no space left',
            'command not found', 'unknown option'))
        if permanent or code not in {10, 12, 30, 35, 255} or attempt == 2:
            raise VastError('Rsync upload failed: ' + _safe_rsync_diagnostic(diagnostic)
                            + ' (exit ' + str(code) + '); partial archive retained',
                            422 if permanent else 502)
        report(offset, stage='reconnecting')
        human_log(SERVICE, 'Rsync connection interrupted; resuming partial input archive', level='WARNING')
        remaining()
    report(total, stage='verifying')
    verify = (
        'import pathlib,hashlib,os; p=pathlib.Path(' + repr(destination) + '); '
        'assert p.is_file() and not p.is_symlink() and p.stat().st_size==' + str(total) + '; '
        'h=hashlib.sha256()\n'
        'with p.open("rb") as stream:\n'
        ' for block in iter(lambda:stream.read(1048576),b""): h.update(block)\n'
        'assert h.hexdigest()==' + repr(checksum) + '\n'
        'os.replace(p,' + repr(root + '/input.tar.gz') + ')')
    connection.command('python3 -c ' + shlex.quote(verify), timeout=remaining())
    report(total, stage='verified', verified=True)


def sync_files(connection, config_root: Path, *, timeout: int):
    """Synchronize immutable data files directly; rsync alone decides what to send."""
    identifier = job_id(connection.identifier)
    root = '/work/pbgui/jobs/' + identifier
    if connection.remote_root != root:
        raise VastError('Invalid rsync destination', 422)
    config_root = config_root.resolve(strict=True)
    if not config_root.is_relative_to(connection.directory.resolve()):
        raise VastError('Invalid rsync source', 422)
    manifest = json.loads(safe_path(config_root, 'manifest.json').read_text())
    deadline = time.monotonic() + timeout
    next_control_check = 0.0
    helper = (Path(__file__).resolve().parents[2] / 'setup/vast_gpu_benchmark/sync_input.py').read_bytes()

    def remaining():
        """Bound preparation, synchronization and publication by one deadline."""
        nonlocal next_control_check
        now = time.monotonic()
        if now >= next_control_check:
            if _cancelled(connection):
                raise VastError('Rsync synchronization cancelled; partial files retained', 422)
            next_control_check = now + 1
        seconds = int(deadline - now)
        if seconds <= 0:
            raise VastError('Rsync synchronization deadline reached; partial files retained')
        return seconds

    previous = connection.store.read(identifier).get('upload_progress') or {}
    retained = previous.get('transferred_bytes', 0) if previous.get('mode') == 'files' else 0
    retained = retained if type(retained) is int and retained > 0 else 0
    total = previous.get('total', 0)
    cached = 0

    def report(count, rate=0, stage='sending', **fields):
        """Keep the last known position until the worker reports its actual cache."""
        nonlocal retained
        if stage == 'sending':
            retained = min(total, cached + count)
        elif stage in ('installing', 'synchronized'):
            retained = total
        connection.store.update(identifier, upload_progress={
            'transport': 'rsync', 'mode': 'files', 'stage': stage,
            'bytes': 0, 'transferred_bytes': retained, 'total': total,
            'cached_bytes': cached, 'bytes_per_second': rate, **fields})

    def worker_step(action):
        """Retry idempotent remote preparation/publication without spending an upload attempt."""
        if action == 'prepare':
            metadata = {
                name: safe_path(config_root, name).read_text()
                for name in ('manifest.json', 'optimize.json')
            }
            state = connection.store.read(identifier)
            reusable_job = state.get('snapshot_source_id') or state.get('requeue_from')
            if reusable_job is not None:
                metadata['_reuse_job_id'] = job_id(reusable_job)
            payload = json.dumps(metadata).encode()
        else:
            payload = None
        if payload is not None:
            compressed = gzip.compress(payload, compresslevel=1, mtime=0)
            if len(compressed) < len(payload):
                payload = compressed
        for attempt in range(3):
            try:
                with tempfile.TemporaryFile() as stream:
                    if payload is not None:
                        stream.write(len(payload).to_bytes(8, "big"))
                        stream.write(payload)
                    stream.seek(0)
                    def metadata_progress():
                        """Report bytes submitted to SSH separately from acknowledged input data."""
                        remaining()
                        if payload is not None:
                            report(0, stage='preparing_worker', metadata_total=len(payload),
                                   metadata_submitted=min(len(payload), max(0, stream.tell() - 8)))
                    metadata_progress()
                    return connection.command('PBGUI_WORKDIR=' + root + ' /usr/local/bin/python -c '
                                              + shlex.quote(helper.decode()) + ' ' + action,
                                              stdin=stream, timeout=remaining(), progress=metadata_progress)
            except VastError as exc:
                if exc.status == 422 or attempt == 2:
                    raise VastError('Worker input ' + action + ' failed after '
                                    + str(attempt + 1) + ' SSH attempts: ' + str(exc), exc.status) from None
                report(0, stage='reconnecting')
                human_log(SERVICE, 'Worker input ' + action + ' interrupted; retrying pinned SSH operation '
                     + str(attempt + 2) + '/3', level='WARNING')

    report(0, stage='preparing_files')
    entries = {}
    seen = {'manifest.json', 'optimize.json'}
    for item in manifest['files']:
        remaining()
        key, size = item['sha256'], item['bytes']
        if (not isinstance(key, str) or not re.fullmatch(r'[0-9a-f]{64}', key)
                or type(size) is not int or size < 0 or item['path'] in seen):
            raise VastError('Invalid rsync data manifest', 422)
        seen.add(item['path'])
        name = 'rsync-data/' + key
        if name in entries:
            if entries[name][1] != size:
                raise VastError('Conflicting rsync data identity', 422)
        else:
            entries[name] = (item['path'], size)
    total = sum(size for _, size in entries.values())
    if total > 12 * 1024**3:
        raise VastError('Input files exceed the transfer limit', 422)
    def check_cache():
        """Refresh the baseline after a disconnect before counting new rsync bytes."""
        nonlocal cached, retained
        report(0, stage='checking_cache')
        try:
            status = json.loads(worker_step('cache-complete'))
        except (TypeError, ValueError):
            raise VastError('Invalid worker cache status', 422) from None
        if not isinstance(status, dict) or type(status.get('complete')) is not bool:
            raise VastError('Invalid worker cache status', 422)
        size = total if status['complete'] else status.get('cached_bytes')
        if type(size) is not int or not 0 <= size <= total:
            raise VastError('Invalid worker cache size', 422)
        cached = retained = size
        report(0, stage='checking_cache')
        return status['complete']

    worker_step('prepare')
    if check_cache():
        statistics = {'total_bytes': total, 'changed_bytes': 0, 'literal_bytes': 0,
                      'sent_bytes': 0, 'reused_bytes': total}
        connection.store.update(identifier, transfer_input_bytes=0)
        report(total, stage='installing', network_bytes=0, changed_bytes=0, reused_bytes=total)
        worker_step('publish')
        report(total, stage='synchronized', network_bytes=0, changed_bytes=0, reused_bytes=total)
        connection.store.update(identifier, sync_statistics=statistics)
        return

    with tempfile.TemporaryDirectory(prefix='rsync-input-', dir=connection.directory) as temporary:
        source = Path(temporary)
        input_directory = connection.store.prepared_input_directory(identifier)
        for name, (relative, size) in entries.items():
            remaining()
            # execution-input contains only CPU-adjusted config/manifest;
            # frozen OHLCV files remain in the original prepared input tree.
            original = safe_path(input_directory, relative)
            if not original.is_file() or original.stat().st_size != size:
                raise VastError('Prepared input file is missing or changed', 422)
            target = source / name
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.link(original, target)
        file_list = source / 'files.list'
        file_list.write_bytes(b''.join(name.encode() + b'\0' for name in entries))
        connection.store.update(identifier, transfer_input_bytes=total)

        host = '[' + connection.host + ']' if ':' in connection.host else connection.host
        args = ['rsync', '--recursive', '--times', '--size-only', '--protect-args', '--stats',
                '--partial-dir=.rsync-partial', '--compress', '--info=progress2',
                '--outbuf=L', '--timeout=60', '--chmod=D700,F600',
                '--from0', '--files-from=' + str(file_list),
                '-e', shlex.join(ssh_arguments(connection)), '--', str(source) + '/',
                'root@' + host + ':/work/pbgui/']
        # A content hash is the immutable filename, so same name+size is a safe
        # quick-check identity even when another prepared job has newer mtimes.
        # No --checksum, --inplace or --delete: rsync validates changed transfers
        # and atomically renames them; interrupted files never become cache hits.
        sent_bytes = 0
        for attempt in range(3):
            remaining()
            if attempt:
                check_cache()
            report(0)
            statistics = {}
            code, diagnostic = _attempt(connection, args, deadline, total, 0, report, statistics=statistics)
            sent_bytes += statistics.get('sent_bytes', statistics.get('literal_bytes', 0))
            if code == 0:
                break
            permanent = any(token in diagnostic for token in (
                'permission denied', 'host key verification failed', 'no space left',
                'command not found', 'unknown option'))
            if permanent or code not in {10, 12, 30, 35, 255} or attempt == 2:
                raise VastError('Rsync file synchronization failed: ' + _safe_rsync_diagnostic(diagnostic)
                                + ' (exit ' + str(code)
                                + '); partial files retained', 422 if permanent else 502)
            report(0, stage='reconnecting')
            human_log(SERVICE, 'Rsync connection interrupted; reusing completed and partial input files', level='WARNING')
        changed_bytes = statistics.get('changed_bytes')
        reused_bytes = max(0, total - changed_bytes) if changed_bytes is not None else None
        final_statistics = {
            'network_bytes': sent_bytes,
            'changed_bytes': changed_bytes,
            'reused_bytes': reused_bytes,
        }
        report(total, stage='installing', **final_statistics)
        worker_step('publish')
        report(total, stage='synchronized', **final_statistics)
        connection.store.update(identifier, transfer_input_bytes=sent_bytes, sync_statistics={
            'total_bytes': total, 'changed_bytes': changed_bytes,
            'literal_bytes': statistics.get('literal_bytes'), 'sent_bytes': sent_bytes,
            'reused_bytes': reused_bytes})
