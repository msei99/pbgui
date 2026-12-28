"""Strict SSH transport and verified result import for owned Vast jobs."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import contextmanager
import threading
from functools import wraps
import gzip
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import selectors
import signal
import shlex
import shutil
import subprocess
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log
from backend.vast.vast_snapshot import bounded_lock, snapshot_method, snapshot_import, check_work
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory, read_regular_file_nofollow
from backend.vast.vast_jobs import PROJECT, JobStore, digest, write_json, job_id
from backend.vast.vast_provider import NoRedirect, VastClient, VastError, positive_id, vast_relay_endpoint
from setup.vast_gpu_benchmark.cloud_worker import safe_path

from backend.vast.vast_exchanges import SUPPORTED_EXCHANGES
from backend.vast.vast_collection_config import collection_setting

SERVICE = "VastRunner"
WORKER = "/usr/local/bin/python /work/pbgui/worker.py "


def checked_digest(path, check=lambda: None):
    """Hash local files in bounded blocks with cooperative cancellation."""
    value = hashlib.sha256()
    with path.open('rb') as stream:
        while block := stream.read(1024 * 1024):
            check()
            value.update(block)
    check()
    return value.hexdigest()


def upload_boundary(function):
    """Own cancellation for every transfer path and restore it before Stop/collect."""
    @wraps(function)
    def bounded(connection, *args, **kwargs):
        previous = getattr(connection, '_upload_deadline', None)
        timeout = kwargs.get('timeout', args[0] if args else 30)
        deadline = time.monotonic() + timeout
        connection._upload_deadline = min(previous, deadline) if previous else deadline
        try:
            connection.check_upload()
            return function(connection, *args, **kwargs)
        finally:
            connection._upload_deadline = previous
    return bounded


def reap_process_group(process):
    """Terminate the owned process group, escalate and reap its direct child."""
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()
    process.stdout.close()
    process.stderr.close()


def host_key_from_output(value: str) -> str:
    """Accept only an ED25519 public host key obtained via provider execution."""
    for line in value.splitlines():
        match = re.fullmatch(r"ssh-ed25519 ([A-Za-z0-9+/]{40,100}={0,2})(?: .*)?", line.strip())
        if match:
            import base64
            decoded = base64.b64decode(match[1], validate=True)
            if len(decoded) == 51 and decoded[:19] == b"\x00\x00\x00\x0bssh-ed25519\x00\x00\x00\x20":
                return "ssh-ed25519 " + match[1]
    raise VastError("The provider has not returned a valid SSH host identity")


def fetch_host_key_result(url: str, *, lease_id: str | None = None) -> str:
    """Read only the provider's bounded S3 result, without forwarding API auth."""
    parsed = urllib.parse.urlsplit(url)
    valid = (parsed.hostname == "s3.amazonaws.com" and parsed.path.startswith(("/vast.ai/instance_logs/", "/public.vast.ai/instance_logs/"))) or (
        parsed.hostname == "vast.ai.s3.amazonaws.com" and parsed.path.startswith("/instance_logs/"))
    if not valid or parsed.scheme != "https" or parsed.username or parsed.password or parsed.port not in (None, 443) or parsed.fragment or "/../" in parsed.path:
        raise VastError("Provider returned an unsupported host-identity URL")
    try:
        with urllib.request.build_opener(NoRedirect()).open(url, timeout=10) as response:
            raw = response.read(1024 * 1024 + 1)
        if len(raw) > 1024 * 1024:
            raise VastError("Host-identity response exceeds limit")
        output = raw.decode("utf-8")
        if lease_id is not None:
            prefix = "PBGUI_HOST_KEY " + job_id(lease_id) + " "
            keys = set()
            lines = output.splitlines()
            for index, line in enumerate(lines):
                if not line.startswith(prefix):
                    continue
                value = line[len(prefix):]
                if re.fullmatch(r'(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) [A-Z][a-z]{2} +\d{1,2} \d\d:\d\d:\d\d UTC \d{4}', value):
                    value = lines[index + 1] if index + 1 < len(lines) else ''
                keys.add(host_key_from_output(value))
            if len(keys) != 1:
                raise VastError("Waiting for this rental's SSH identity in the container log")
            return keys.pop()
        return host_key_from_output(output)
    except (OSError, ValueError, urllib.error.URLError):
        raise VastError("SSH host identity is not available yet") from None


class WorkerConnection:
    """Own one job's SSH identity and short-lived bounded commands."""

    def __init__(self, store: JobStore, identifier: str, row: dict, *, lease_id: str | None = None) -> None:
        """Bind the direct endpoint to a previously matched provider instance."""
        self.store, self.identifier = store, identifier
        self.directory = store.directory(identifier)
        self.lease_id = lease_id or identifier
        self.identity_directory = store.directory(self.lease_id)
        self.remote_root = "/work/pbgui/jobs/" + identifier
        self.worker_command = "PBGUI_WORKDIR=" + self.remote_root + " " + WORKER
        self.row = row
        host = str(row.get("public_ipaddr") or "")
        try:
            if not ipaddress.ip_address(host).is_global:
                raise ValueError("not public")
            ports = row.get("ports") or {}
            port = int(ports["22/tcp"][0]["HostPort"])
            if not 1 <= port <= 65535:
                raise ValueError("port")
        except (ValueError, KeyError, IndexError, TypeError):
            raise VastError("Waiting for a direct public SSH endpoint") from None
        self.host, self.port = host, port
        if (vast_relay_endpoint(row) and type(row.get('id')) is int
                and self.store.read(self.lease_id).get('ssh_relay_instance_id') == row['id']):
            self.use_upload_relay()

    def _record_transport_failure(self, category):
        """Change the next connection path without replaying the failed command."""
        relay = vast_relay_endpoint(self.row)
        instance = self.row.get('id')
        if not relay or type(instance) is not int or instance <= 0 or category not in {
                'connection timed out', 'connection reset by peer', 'connection interrupted',
                'connection refused', 'no route to host', 'network is unreachable'}:
            return
        with advisory_file_lock(self.identity_directory / '.state-lock'):
            state = self.store.read(self.lease_id)
            if state.get('instance_id') != instance or state.get('rental_state') != 'active':
                return
            failed_relay = (self.host, self.port) == relay
            if failed_relay != (state.get('ssh_relay_instance_id') == instance):
                return
            self.store.update(self.lease_id, ssh_relay_instance_id=None if failed_relay else instance)
            route = 'direct SSH' if failed_relay else 'pinned Vast relay'
            _log(SERVICE, f'{self.lease_id}: {category}, next connection via {route}', level='WARNING')

    def use_upload_relay(self):
        """Switch transport only, keeping the lease key, pinned alias and identity."""
        endpoint = vast_relay_endpoint(self.row)
        if not endpoint:
            return False
        self.host, self.port = endpoint
        return True

    def bootstrap(self, client: VastClient) -> None:
        """Attach a job-specific client key and authenticate the server via Vast."""
        key = self.identity_directory / "ssh-key"
        if not key.exists():
            result = subprocess.run(["ssh-keygen", "-t", "ed25519", "-N", "", "-C", "pbgui-vast", "-f", str(key)],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
            if result.returncode:
                raise VastError("Could not generate the job SSH key")
        if key.is_symlink() or (self.identity_directory / "ssh-key.pub").is_symlink():
            raise VastError("Invalid SSH key files")
        key.chmod(0o600)
        identifier = positive_id(self.row["id"])
        marker = self.identity_directory / "ssh-attached.json"
        if not marker.exists():
            client.request("POST", f"/instances/{identifier}/ssh/", {"ssh_key": (self.identity_directory / "ssh-key.pub").read_text().strip()})
            write_json(marker, {"instance_id": identifier})
        known_hosts = self.identity_directory / "known_hosts"
        if not known_hosts.exists():
            # Execute supports only constrained filesystem commands, not cat.
            # The startup script publishes the public host key to container stdout;
            # retrieve it through the authenticated provider log API instead.
            result_file = self.identity_directory / "host-identity-log.json"
            saved = json.loads(result_file.read_text()) if result_file.exists() else {}
            if not saved or time.time() - saved.get("requested_at", 0) >= 60:
                result = client.request("PUT", f"/instances/request_logs/{identifier}/",
                                        {"tail": "1000"})
                url = result.get("result_url")
                if not isinstance(url, str):
                    raise VastError("Vast did not return an SSH host-identity result")
                write_json(result_file, {"url": url, "requested_at": time.time()})
            url = json.loads(result_file.read_text())["url"]
            public_key = fetch_host_key_result(url, lease_id=self.lease_id)
            atomic_write_private_text(known_hosts, f"pbgui-{self.lease_id} {public_key}\n")

    def command(self, command: str, *, stdin=None, stdout=None, timeout: int = 30, max_output: int = 1024 * 1024, progress=None, idle_timeout: int | None = None, cancel_event=None, record_transport_failure: bool = True) -> bytes:
        """Execute only fixed internal operations with strict host-key verification."""
        args = ["ssh", "-F", "/dev/null", "-o", "ForwardAgent=no", "-o", "ClearAllForwardings=yes",
                "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=10",
                "-o", "ServerAliveCountMax=2", "-o", "StrictHostKeyChecking=yes", "-o", "IdentitiesOnly=yes",
                "-o", "HostKeyAlias=pbgui-" + self.lease_id, "-o", "UserKnownHostsFile=" + str(self.identity_directory / "known_hosts"),
                "-i", str(self.identity_directory / "ssh-key"), "-p", str(self.port), "root@" + self.host,
                "cd /opt/passivbot && " + command]
        captured = bytearray()
        received = 0
        process = None
        try:
            WorkerConnection.check_upload(self)
            check_work()
            process = subprocess.Popen(args, stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
            deadline = time.monotonic() + max(1, timeout)
            last_progress = 0.0
            last_received = time.monotonic()
            diagnostic = bytearray()
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                selector.register(process.stderr, selectors.EVENT_READ)
                # EOF on one pipe does not mean SSH has exited. Keep draining
                # both streams and checking cancellation until it really exits.
                while selector.get_map() or process.poll() is None:
                    WorkerConnection.check_upload(self)
                    check_work()
                    if cancel_event is not None and cancel_event.is_set():
                        raise VastError("SSH upload cancelled after another chunk failed", 422)
                    if progress is not None and time.monotonic() - last_progress >= 2:
                        progress()
                        last_progress = time.monotonic()
                    if time.monotonic() >= deadline:
                        raise VastError("SSH operation timed out; reconnecting")
                    if idle_timeout and time.monotonic() - last_received >= idle_timeout:
                        raise VastError("SSH upload stalled; no receiver progress, reconnecting")
                    events = selector.select(min(.25, max(.01, deadline - time.monotonic())))
                    for key, _ in events:
                        if key.fileobj is process.stderr:
                            error_bytes = os.read(process.stderr.fileno(), 8192)
                            diagnostic.extend(error_bytes[:max(0, 8192-len(diagnostic))])
                            if not error_bytes:
                                selector.unregister(process.stderr)
                            continue
                        chunk = os.read(process.stdout.fileno(), 65536)
                        if not chunk:
                            selector.unregister(process.stdout)
                            continue
                        last_received = time.monotonic()
                        received += len(chunk)
                        if received > max_output:
                            raise VastError("SSH output exceeds the permitted transfer size")
                        if stdout is None:
                            captured.extend(chunk)
                        elif stdout != subprocess.DEVNULL:
                            stdout.write(chunk)
                if process.wait(timeout=max(.01, deadline - time.monotonic())):
                    # Report only known categories, never raw remote output or credentials.
                    detail = diagnostic.decode('utf-8', errors='replace').lower()
                    category = next((label for token, label in (
                        ('permission denied', 'authentication or permission denied'),
                        ('host key verification failed', 'host identity verification failed'),
                        ('no space left', 'remote disk full'),
                        ('no route to host', 'no route to host'),
                        ('network is unreachable', 'network is unreachable'),
                        ('connection timed out', 'connection timed out'),
                        ('connection reset', 'connection reset by peer'),
                        ('broken pipe', 'connection interrupted'),
                        ('connection refused', 'connection refused'),
                        ('could not resolve', 'hostname resolution failed'),
                    ) if token in detail), 'remote command or connection failed')
                    if process.returncode == 255 and record_transport_failure:
                        self._record_transport_failure(category)
                    raise VastError('SSH worker operation failed: ' + category)
                if progress is not None:
                    progress()
        except (OSError, subprocess.TimeoutExpired):
            raise VastError("SSH operation interrupted; reconnecting") from None
        finally:
            if process is not None:
                reap_process_group(process)
        return bytes(captured)

    def check_upload(self):
        """Check job and lease Stop during transfers, packaging and hashes at least each second."""
        deadline = getattr(self, '_upload_deadline', None)
        if deadline is None:
            return
        now = time.monotonic()
        if now >= deadline:
            raise VastError('Input upload deadline reached; verified partial files retained', 422)
        if now >= getattr(self, '_next_upload_control_check', 0):
            self._next_upload_control_check = now + 1
            for owner in {self.identifier, getattr(self, 'lease_id', self.identifier)}:
                control = self.store.read(owner, 'control.json')
                if control.get('stop') or control.get('cleanup'):
                    raise VastError('Input upload cancelled; verified partial files retained', 422)

    def operation(self, action: str, timeout: int = 30) -> dict:
        """Decode a bounded response from an allowlisted worker command."""
        if action not in {"health", "install", "status", "stop", "partial", "final", "cache-missing"}:
            raise VastError("Invalid worker operation", 422)
        raw = self.command(self.worker_command + action, timeout=timeout)
        if len(raw) > 1024 * 1024:
            raise VastError("Worker response exceeds limit")
        try:
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise ValueError("invalid")
            if value.get("error"):
                raise VastError("Worker preflight failed: " + str(value["error"])[:500], 422)
            return value
        except ValueError:
            raise VastError("Invalid worker response") from None

    def pareto_file_count(self, *, timeout):
        """Estimate collection work with a bounded remote filename listing only."""
        script = ('import pathlib; root=pathlib.Path(' + repr(self.remote_root) + ') / "output"; '
                  'print(sum(1 for _ in root.glob("optimize_results/*/pareto/*.json")))')
        raw = self.command('/usr/local/bin/python -c ' + shlex.quote(script),
                           timeout=min(30, timeout), max_output=128)
        try:
            count = int(raw)
            if not 0 <= count <= 100_000:
                raise ValueError
            return count
        except ValueError:
            raise VastError('Invalid remote Pareto file count', 409) from None

    def native_convergence_snapshot(self, *, counts_only=False) -> dict:
        """Read PB9 objectives and their counter from the same result prefix."""
        checkpoint_path = self.directory / 'native-convergence-checkpoint.json'
        with bounded_lock(checkpoint_path, timeout=35, check=check_work):
            checkpoint = None
            if checkpoint_path.exists():
                if checkpoint_path.stat().st_size > 16 * 1024**2:
                    raise VastError('Native convergence checkpoint exceeds its limit')
                try:
                    saved = json.loads(read_regular_file_nofollow(checkpoint_path, self.store.root))
                    if saved.get('lease_id') == self.lease_id and saved.get('remote_root') == self.remote_root:
                        checkpoint = saved.get('checkpoint')
                except (ValueError, AttributeError):
                    # A fresh scan receives a new source epoch, so stale quality
                    # history cannot trigger a stop after private-cache recovery.
                    checkpoint = None
            result = self._native_convergence_chunk(checkpoint, counts_only=counts_only)
            saved = {'lease_id': self.lease_id, 'remote_root': self.remote_root,
                     'checkpoint': result.pop('checkpoint')}
            atomic_write_private_text(checkpoint_path, json.dumps(saved, allow_nan=False, indent=4) + '\n')
            return result

    def _native_convergence_chunk(self, checkpoint, *, counts_only=False) -> dict:
        """Bound one read pass; exchange only private checkpoint state over stdin."""
        import inspect
        from backend.vast.vast_native_snapshot import native_result_snapshot
        script = inspect.getsource(native_result_snapshot) + (
            '\nimport json,pathlib,sys\n'
            'root=pathlib.Path(' + repr(self.remote_root) + ')/"output"\n'
            'files=list(root.glob("optimize_results/*/all_results.bin"))\n'
            'assert len(files)==1\n'
            'checkpoint=json.load(sys.stdin)\n'
            f'print(json.dumps(native_result_snapshot(files[0],checkpoint,incremental=True,counts_only={bool(counts_only)}),allow_nan=False))\n'
        )
        with tempfile.TemporaryFile() as input_stream:
            input_stream.write(json.dumps(checkpoint, allow_nan=False).encode())
            input_stream.seek(0)
            raw = self.command('/usr/local/bin/python -c ' + shlex.quote(script), timeout=30,
                               stdin=input_stream, max_output=16 * 1024 * 1024)
        try:
            result = json.loads(raw)
            if (not isinstance(result, dict) or set(result) != {'basis', 'exact_completed', 'valid_count', 'points', 'source_id', 'scan', 'checkpoint'}
                    or result['basis'] != 'native_records_v1' or type(result['exact_completed']) is not int
                    or not 0 <= result['exact_completed'] <= 2**53 - 1
                    or type(result['valid_count']) is not int or not 0 <= result['valid_count'] <= result['exact_completed']
                    or not isinstance(result['points'], list) or len(result['points']) > 100_000):
                raise ValueError('Invalid result prefix')
            dimensions = len(result['points'][0]) if result['points'] else None
            if any(not isinstance(point, list) or not 1 <= len(point) <= 3 or len(point) != dimensions
                   or any(type(value) not in (int, float) or not math.isfinite(value) for value in point)
                   for point in result['points']):
                raise ValueError('Invalid result objectives')
            scan, saved = result['scan'], result['checkpoint']
            if (not isinstance(scan, dict) or type(scan.get('complete')) is not bool
                    or any(type(scan.get(key)) is not int or scan[key] < 0 for key in ('offset', 'target_bytes'))
                    or scan['offset'] > scan['target_bytes']
                    or not isinstance(result['source_id'], str)
                    or not re.fullmatch('[0-9a-f]{32}', result['source_id'])
                    or not isinstance(saved, dict) or saved.get('version') != 1
                    or saved.get('source_id') != result['source_id']
                    or saved.get('offset') != scan['offset']
                    or saved.get('observed_size') != scan['target_bytes']
                    or saved.get('count') != result['exact_completed']
                    or saved.get('counts_only') is not counts_only
                    or type(saved.get('valid_count')) is not int or saved['valid_count'] != result['valid_count']
                    or (not counts_only and bool(result['valid_count']) != bool(result['points']))
                    or saved.get('points') != result['points']):
                raise ValueError('Invalid native checkpoint evidence')
            return result
        except (KeyError, TypeError, ValueError):
            raise VastError('Invalid coherent PB9 convergence snapshot') from None

    def convergence_snapshot(self) -> list[list[float]]:
        """Read only bounded feasible Pareto objectives after full backups stop."""
        script = (
            'import json,math,pathlib\n'
            'root=pathlib.Path(' + repr(self.remote_root) + ')/"output"\n'
            'files=list(root.glob("optimize_results/*/pareto/*.json"))\n'
            'assert len(files)<=100000\n'
            'points=[]; dims=None\n'
            'for path in files:\n'
            ' assert not path.is_symlink() and path.stat().st_size<=4*1024*1024\n'
            ' metrics=json.loads(path.read_text()).get("metrics",{})\n'
            ' violation=float(metrics["constraint_violation"])\n'
            ' if not math.isfinite(violation) or violation>0 or metrics.get("liquidated"): continue\n'
            ' values=[float(value) for value in metrics["unpenalized_objectives"]]\n'
            ' assert 1<=len(values)<=3 and all(math.isfinite(value) for value in values)\n'
            ' dims=len(values) if dims is None else dims; assert len(values)==dims\n'
            ' points.append(values)\n'
            'print(json.dumps({"points":points},allow_nan=False))\n'
        )
        raw = self.command('/usr/local/bin/python -c ' + shlex.quote(script), timeout=60,
                           max_output=16 * 1024 * 1024)
        try:
            payload = json.loads(raw)
            points = payload['points']
            if (not isinstance(payload, dict) or set(payload) != {'points'} or not isinstance(points, list)
                    or len(points) > 100_000):
                raise ValueError('invalid')
            dimensions = len(points[0]) if points else None
            if any(not isinstance(point, list) or not 1 <= len(point) <= 3 or len(point) != dimensions
                   or any(type(value) not in (int, float) or not math.isfinite(value) for value in point)
                   for point in points):
                raise ValueError('invalid')
            return [[float(value) for value in point] for point in points]
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            raise VastError('Invalid convergence snapshot from worker') from None

    @upload_boundary
    def upload(self, timeout: int) -> None:
        """Transfer only data missing from the shared content-addressed worker cache."""
        upload_deadline = time.monotonic() + timeout
        def remaining():
            """Keep packaging, transfer and install inside the caller's deadline."""
            self.check_upload()
            seconds = int(upload_deadline-time.monotonic())
            if seconds <= 0:
                raise VastError('Upload deadline reached; verified chunks retained')
            return seconds
        if self.store.read(self.identifier).get('runtime') == 'pb9':
            from backend.vast.vast_pb9 import require_frozen_suite
            require_frozen_suite(self.store, self.identifier)
        config_root = execution_input(self.store, self.identifier)
        from backend.vast.vast_rsync import available as rsync_available
        if rsync_available(self, remaining()):
            from backend.vast.vast_rsync import sync_files
            # The capability check just proved the authenticated SSH path works.
            if self.store.read(self.identifier).get('upload_retry_failures'):
                self.store.update(self.identifier, error=None, upload_retry_at=None)
            sync_files(self, config_root, timeout=remaining())
            return
        manifest = json.loads((config_root / 'manifest.json').read_text())
        def cache_progress(checked, total):
            """Persist acknowledged pages so reopening the UI retains real progress."""
            self.store.update(self.identifier, upload_progress={
                'stage': 'checking_cache', 'files_checked': checked, 'files_total': total})
        missing = self.missing_cache_files(manifest['files'], remaining, progress=cache_progress)
        self.store.update(self.identifier, upload_progress={'stage': 'packing'})
        delta = self.directory / 'upload.tar.gz'
        # A stable gzip header preserves chunk hashes across retries.
        fd, temporary_name = tempfile.mkstemp(prefix='upload-', suffix='.tmp', dir=self.directory)
        temporary = Path(temporary_name)
        try:
            with os.fdopen(fd, 'wb') as target:
                with gzip.GzipFile(filename='', fileobj=target, mode='wb', mtime=0) as compressed:
                    with tarfile.open(fileobj=compressed, mode='w') as archive:
                        connection = self
                        class CheckedReader:
                            """Bound every tar member, including large config/manifest metadata."""
                            def __init__(self, stream):
                                self.stream = stream
                            def read(self, size):
                                connection.check_upload()
                                return self.stream.read(size)
                        members = [(config_root / name, name) for name in ('manifest.json', 'optimize.json')]
                        for item in manifest['files']:
                            if item['sha256'] in missing:
                                members.append((safe_path(self.store.prepared_input_directory(self.identifier), item['path']), item['path']))
                        for source, name in members:
                            self.check_upload()
                            info = archive.gettarinfo(source, arcname='input/' + name)
                            with source.open('rb') as stream:
                                archive.addfile(info, CheckedReader(stream))
            temporary.chmod(0o600)
            os.replace(temporary, delta)
        finally:
            temporary.unlink(missing_ok=True)
        delta.chmod(0o600)
        self.store.update(self.identifier, transfer_input_bytes=delta.stat().st_size,
                          cached_files=sum(item['sha256'] not in missing for item in manifest['files']))
        from backend.vast.vast_rsync import available as rsync_available, upload as rsync_upload
        if rsync_available(self, remaining()):
            rsync_upload(self, delta, timeout=remaining())
        else:
            self.upload_archive(delta, timeout=remaining())
        self.store.update(self.identifier, upload_progress={'stage': 'installing',
                          'bytes': delta.stat().st_size, 'total': delta.stat().st_size})
        self.operation('install', timeout=remaining())

    @upload_boundary
    def verify_upload_input(self, expected, *, timeout):
        """Validate the immutable archive without blocking Stop on a full-file hash."""
        if checked_digest(self.directory / 'input.tar.gz', self.check_upload) != expected:
            raise VastError('Local input bundle changed after authorization', 422)

    def missing_cache_files(self, files: list[dict], remaining, *, progress=None) -> set[str]:
        """Check bounded manifest pages using the existing worker protocol."""
        missing = set()
        if progress is not None:
            progress(0, len(files))
        for offset in range(0, len(files), 1024):
            page = files[offset:offset + 1024]
            # Send only cache identity and size; paths are not needed by the worker.
            request = {'files': [{'sha256': item['sha256'], 'bytes': item['bytes']} for item in page]}
            with tempfile.TemporaryFile() as source:
                source.write(json.dumps(request).encode()); source.seek(0)
                self.command('mkdir -p ' + self.remote_root + ' && cat > ' + self.remote_root + '/cache-request.json',
                             stdin=source, stdout=subprocess.DEVNULL, timeout=remaining())
            response = self.operation('cache-missing', timeout=remaining())
            keys = response.get('missing')
            expected = {item['sha256'] for item in page}
            if (not isinstance(keys, list) or len(keys) > len(page)
                    or any(not isinstance(key, str) or key not in expected for key in keys)):
                raise VastError('Invalid remote cache response', 422)
            missing.update(keys)
            if progress is not None:
                progress(offset + len(page), len(files))
        return missing

    @upload_boundary
    def upload_archive(self, archive: Path, *, timeout: int, chunk_bytes: int = 2 * 1024**2) -> None:
        """Resume verified content-addressed chunks after interrupted SSH transfers."""
        import hashlib
        started = time.monotonic()
        total = archive.stat().st_size
        chunks = []
        with archive.open('rb') as source:
            while data := source.read(chunk_bytes):
                self.check_upload()
                chunks.append([hashlib.sha256(data).hexdigest(), len(data)])
        root = self.remote_root + '/upload-chunks'
        def remaining():
            """Bound the whole upload, including all short SSH connections."""
            self.check_upload()
            seconds = int(timeout - (time.monotonic() - started))
            if seconds <= 0:
                raise VastError('SSH upload timed out; verified chunks will be reused')
            return seconds
        script = ('import pathlib,hashlib,json; root=pathlib.Path(' + repr(root) + '); '
                  'root.mkdir(parents=True,exist_ok=True); chunks=' + repr(chunks) + '; '
                  'print(json.dumps([h for h,n in chunks if (root/h).is_file() and not (root/h).is_symlink() '
                  'and (root/h).stat().st_size==n and hashlib.sha256((root/h).read_bytes()).hexdigest()==h]))')
        present = json.loads(self.command('python3 -c ' + shlex.quote(script), timeout=remaining()))
        expected = {h for h, _ in chunks}
        if not isinstance(present, list) or any(h not in expected for h in present):
            raise VastError('Invalid upload chunk inventory', 422)
        present = set(present)
        confirmed = sum(size for checksum, size in chunks if checksum in present)
        uploaded_bytes = 0
        retry_bytes = 0
        in_flight = {}
        lock = threading.RLock()
        cancelled = threading.Event()
        def report(stage='sending'):
            """Publish one consistent aggregate across the two upload connections."""
            with lock:
                self.store.update(self.identifier, upload_progress={'bytes': confirmed, 'total': total,
                    'bytes_per_second': uploaded_bytes / max(.001, time.monotonic()-started),
                    'in_flight_bytes': sum(in_flight.values()), 'stage': stage})
        report()
        # Equal content is uploaded once even when it occurs at multiple offsets.
        pending_chunks = {}
        offset = 0
        for checksum, size in chunks:
            if checksum not in present:
                if checksum in pending_chunks:
                    pending_chunks[checksum][2] += size
                else:
                    pending_chunks[checksum] = [offset, size, size]
            offset += size

        def send_chunk(item):
            """Own one file handle and SSH subprocess; verify before counting bytes."""
            nonlocal confirmed, retry_bytes, uploaded_bytes
            checksum, (offset, size, logical_size) = item
            if cancelled.is_set():
                return
            with archive.open('rb') as source:
                source.seek(offset)
                data = source.read(size)
            if hashlib.sha256(data).hexdigest() != checksum:
                raise VastError('Local upload archive changed', 422)
            destination = root + '/' + checksum
            verify = ('import pathlib,hashlib,os; p=pathlib.Path(' + repr(destination + '.tmp') + '); '
                      'assert p.stat().st_size==' + str(size) + '; '
                      'assert hashlib.sha256(p.read_bytes()).hexdigest()==' + repr(checksum) + '; '
                      'os.replace(p,' + repr(destination) + ')')
            for attempt in range(3):
                if cancelled.is_set():
                    return
                try:
                    with lock:
                        in_flight[checksum] = 0
                    class ReceiverProgress:
                        """Validate per-connection acknowledgements before aggregation."""
                        pending = b''
                        received = 0
                        last_report = 0.0
                        def write(self, value):
                            self.pending += value
                            lines = self.pending.split(b'\n')
                            self.pending = lines.pop()
                            if len(self.pending) > 32:
                                raise VastError('Invalid upload progress acknowledgement', 422)
                            for line in lines:
                                if not line.isdigit() or not self.received <= int(line) <= size:
                                    raise VastError('Invalid upload progress acknowledgement', 422)
                                self.received = int(line)
                            with lock:
                                in_flight[checksum] = self.received
                                if time.monotonic()-self.last_report >= 2:
                                    report()
                                    self.last_report = time.monotonic()
                    receiver = ('import sys,os; p=' + repr(destination + '.tmp') + '; n=0\n'
                                'with open(p,"wb") as out:\n'
                                ' while True:\n'
                                '  data=sys.stdin.buffer.read1(65536)\n'
                                '  if not data: break\n'
                                '  out.write(data); out.flush(); n+=len(data); print(n,flush=True)\n')
                    with tempfile.TemporaryFile() as chunk:
                        chunk.write(data); chunk.seek(0)
                        self.command('python3 -c ' + shlex.quote(receiver) + ' && python3 -c ' + shlex.quote(verify),
                                     stdin=chunk, stdout=ReceiverProgress(), timeout=remaining(),
                                     idle_timeout=120, max_output=max(1024*1024, size*8), cancel_event=cancelled)
                    with lock:
                        confirmed += logical_size
                        uploaded_bytes += size
                        in_flight.pop(checksum, None)
                        report()
                    return
                except VastError as exc:
                    with lock:
                        retry_bytes += size
                        in_flight.pop(checksum, None)
                        if exc.status != 502 or attempt == 2 or retry_bytes > total:
                            raise
                        report('reconnecting')
                    if cancelled.wait(min(2 * (attempt + 1), remaining())):
                        return

        items = iter(pending_chunks.items())
        with ThreadPoolExecutor(max_workers=2, thread_name_prefix='vast-upload') as pool:
            futures = set()
            try:
                for _ in range(2):
                    item = next(items, None)
                    if item is not None:
                        futures.add(pool.submit(send_chunk, item))
                while futures:
                    self.check_upload()
                    done, futures = wait(futures, timeout=.25, return_when=FIRST_COMPLETED)
                    for future in done:
                        future.result()
                    for _ in done:
                        item = next(items, None)
                        if item is not None:
                            futures.add(pool.submit(send_chunk, item))
            finally:
                cancelled.set()
                for future in futures:
                    future.cancel()
                # Pool exit joins both owners; command() terminates cancelled SSH children.
        report('verifying')
        script = ('import pathlib,hashlib,os; root=pathlib.Path(' + repr(root) + '); '
                  'target=pathlib.Path(' + repr(self.remote_root + '/input.tar.gz') + '); '
                  'tmp=target.with_suffix(".tmp"); h=hashlib.sha256(); chunks=' + repr(chunks) + '\n'
                  'with tmp.open("wb") as out:\n'
                  ' for key,size in chunks:\n'
                  '  p=root/key; assert not p.is_symlink(); data=p.read_bytes(); '
                  'assert len(data)==size and hashlib.sha256(data).hexdigest()==key; out.write(data); h.update(data)\n'
                  'assert h.hexdigest()==' + repr(checked_digest(archive, self.check_upload)) + '\n'
                  'os.replace(tmp,target)')
        self.command('python3 -c ' + shlex.quote(script), timeout=remaining())

    def start(self) -> None:
        """Idempotently start the remote wrapper, which owns its optimizer group."""
        manifest = self.store.read(self.identifier, 'input/manifest.json')
        cache_times = manifest.get('public_market_cache_mtimes', {})
        if not cache_times:
            from backend.vast.vast_market_cache import stage_public_markets
            stage_public_markets(self)
        if cache_times:
            if not isinstance(cache_times, dict) or set(cache_times) - set(SUPPORTED_EXCHANGES):
                raise VastError('Invalid public market cache metadata', 422)
            for exchange, stamp in cache_times.items():
                if (type(stamp) not in (int, float) or not 0 <= time.time() - stamp < 86400):
                    raise VastError('Public market cache expired; prepare fresh input before starting', 422)
                relative = 'caches/' + exchange + '/markets.json'
                expected = next((entry for entry in manifest['files'] if entry['path'] == relative), None)
                source_input = self.store.prepared_input_directory(self.identifier)
                if expected is None or digest(source_input / relative) != expected['sha256']:
                    raise VastError('Public market cache is missing or changed', 422)
            # The immutable image starts PB8 from output/. Keep source freshness:
            # extraction/copy time must never make an old market snapshot fresh.
            script = (
                'import pathlib,shutil,os,time; '
                'root=pathlib.Path(' + repr(self.remote_root) + '); '
                'stamps=' + repr(cache_times) + '; '
                'assert all(0 <= time.time()-t < 86400 for t in stamps.values()); '
                '\nfor exchange,stamp in stamps.items():\n'
                ' source=root/"input"/"caches"/exchange/"markets.json"\n'
                ' target=root/"output"/"caches"/exchange/"markets.json"\n'
                ' target.parent.mkdir(parents=True,exist_ok=True)\n'
                ' shutil.copyfile(source,target)\n'
                ' os.utime(target,(stamp,stamp))\n'
            )
            self.command('/usr/local/bin/python -c ' + shlex.quote(script), timeout=30)
        from backend.vast.vast_inception import stage_inception
        stage_inception(self)
        state = self.store.read(self.identifier)
        if state.get('kind') == 'calibration':
            from backend.vast.vast_calibration import (ANCHOR_POPULATIONS, PROTOCOL_VERSION,
                                          CONFIGURABLE_PROTOCOL_VERSION, configurable_calibration_plan)
            plan = state.get('calibration_plan') or {}
            if plan.get('protocol') in (6, 7) and state.get('runtime') == 'pb9':
                from backend.vast.vast_native_pipeline import validate_plan
                try:
                    valid_plan = validate_plan(plan) == plan
                except (ValueError, TypeError, KeyError):
                    valid_plan = False
                if valid_plan and plan['protocol'] == 7:
                    from backend.vast.vast_calibration import calibration_worker_available
                    intent = self.store.read(self.identifier, 'intent.json')
                    if not calibration_worker_available(intent.get('image'), protocol=7):
                        raise VastError('Wide PB9 calibration requires a verified protocol-7 worker', 409)
            elif plan.get('protocol') in (CONFIGURABLE_PROTOCOL_VERSION, 5):
                try:
                    expected_plan = configurable_calibration_plan(
                        plan['populations'][0], plan['population_step'], plan['max_population'],
                        plan['min_scale_gain'], plan['sample_seconds'], plan['case_timeout_seconds'],
                        protocol=5 if state.get('runtime') == 'pb9' else 4)
                except (ValueError, TypeError, KeyError, IndexError):
                    expected_plan = None
                valid_plan = expected_plan is not None and plan == expected_plan
            else:
                valid_plan = not (plan.get('protocol') != PROTOCOL_VERSION
                    or plan.get('populations') != list(ANCHOR_POPULATIONS)
                    or plan.get('sample_seconds') != 300
                    or plan.get('population_step') != 4096
                    or plan.get('min_scale_gain') != .10
                    or plan.get('max_population') != 131072
                    or plan.get('vram_reserve_ratio') != .15)
            if not valid_plan:
                raise VastError('Invalid GPU calibration plan', 422)
            payload = json.dumps(plan, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
            if len(payload) > 4096:
                raise VastError('GPU calibration plan is too large', 422)
            script = (
                'import pathlib,sys,os; root=pathlib.Path(' + repr(self.remote_root) + '); '
                'tmp=root/"calibration.json.tmp"; target=root/"calibration.json"; '
                'data=sys.stdin.buffer.read(4097); assert 0<len(data)<=4096; '
                'tmp.write_bytes(data); os.replace(tmp,target)'
            )
            with tempfile.TemporaryFile() as stream:
                stream.write(payload); stream.seek(0)
                self.command('/usr/local/bin/python -c ' + shlex.quote(script), stdin=stream, timeout=30)
        guarded = self.proxy_budget_command()
        launch = guarded or ("env PBGUI_WORKDIR=" + self.remote_root + " " + WORKER + "run")
        self.command("mkdir -p " + self.remote_root + " && nohup " + launch + " > " + self.remote_root + "/runner.log 2>&1 < /dev/null &", timeout=15)
        if guarded:
            self.confirm_proxy_budget()

    def proxy_budget_limit(self):
        """Resolve the fixed user limit from the exact owned Loop operation."""
        state = self.store.read(self.identifier)
        if not state.get('loop_id') or state.get('kind') == 'calibration':
            return None
        from backend.loops.loop_runtime import store_for_job
        record = store_for_job(PROJECT, state).read(
            state['loop_owner'], state['loop_id'], fields={'settings', 'jobs'})
        settings = record['settings']
        if settings.get('run_limit_mode') != 'proxy':
            return None
        job = next((job for job in record['jobs']
                    if job.get('operation') == state.get('loop_operation')
                    and job.get('kind') == 'optimizer'
                    and (job.get('backend') or {}).get('id') == self.identifier
                    and (job.get('backend') or {}).get('execution') == 'vast'), None)
        limit = settings.get('run_proxy')
        if job is None or type(limit) is not int or limit <= 0:
            raise VastError('Cannot authorize remote Loop proxy limit', 422)
        budget = (job.get('research') or {}).get('budget')
        if budget and (budget.get('mode') != 'proxy' or budget.get('value') != limit):
            raise VastError('Loop proxy budget differs from fixed user limit', 422)
        return limit

    def proxy_budget_command(self):
        """Install only the job-scoped watchdog; retain the immutable native worker."""
        limit = self.proxy_budget_limit()
        if limit is None:
            return None
        source = PROJECT / 'setup/vast_gpu_benchmark/proxy_budget_worker.py'
        if source.is_symlink():
            raise VastError('Invalid proxy watchdog source', 422)
        payload = source.read_bytes()
        checksum = hashlib.sha256(payload).hexdigest()
        target = self.remote_root + '/proxy-budget-' + checksum + '.py'
        script = (
            'import pathlib,sys,os,hashlib; root=pathlib.Path(' + repr(self.remote_root) + '); '
            'assert not any(p.is_symlink() for p in (root,*root.parents)); '
            'root.mkdir(parents=True,exist_ok=True); data=sys.stdin.buffer.read(65537); '
            'assert 0<len(data)<=65536 and hashlib.sha256(data).hexdigest()==' + repr(checksum) + '; '
            'target=pathlib.Path(' + repr(target) + '); assert not target.is_symlink(); '
            'tmp=target.with_suffix(".tmp"); '
            'fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_NOFOLLOW,0o600); '
            'f=os.fdopen(fd,"wb"); f.write(data); f.close(); os.replace(tmp,target)'
        )
        with tempfile.TemporaryFile() as stream:
            stream.write(payload); stream.seek(0)
            self.command('/usr/local/bin/python -c ' + shlex.quote(script), stdin=stream, timeout=30)
        self.store.update(self.identifier, proxy_budget_guard={'sha256': checksum, 'limit': limit})
        return '/usr/local/bin/python ' + shlex.quote(target) + ' ' + shlex.quote(self.remote_root) + ' ' + str(limit)

    def attach_proxy_budget(self):
        """Attach the same bounded job guard to an already running native wrapper."""
        command = self.proxy_budget_command()
        if command is None:
            return False
        self.command('nohup ' + command + ' attach > ' + self.remote_root
                     + '/proxy-budget.log 2>&1 < /dev/null &', timeout=15)
        self.confirm_proxy_budget()
        return True

    def confirm_proxy_budget(self):
        """Require a live job lock or recorded local Stop, never a stale PID alone."""
        limit = self.store.read(self.identifier)['proxy_budget_guard']['limit']
        script = (
            'import pathlib,json,time,fcntl,os; root=pathlib.Path(' + repr(self.remote_root) + '); '
            'assert not any(p.is_symlink() for p in (root,*root.parents)); '
            'ok=False\n'
            'for _ in range(40):\n'
            ' if (root/"finished.json").is_file(): ok=True; break\n'
            ' try:\n'
            '  p=root/"proxy-budget-state.json"; assert not p.is_symlink(); state=json.loads(p.read_text())\n'
            '  assert state.get("limit")== ' + str(limit) + '\n'
            '  if state.get("stop_requested_at") and (root/"stop").is_file(): ok=True; break\n'
            '  fd=os.open(root/"proxy-budget.lock",os.O_RDWR|os.O_NOFOLLOW)\n'
            '  try:\n'
            '   try: fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)\n'
            '   except BlockingIOError: ok=True\n'
            '  finally: os.close(fd)\n'
            '  if ok: break\n'
            ' except (OSError,ValueError,AssertionError): pass\n'
            ' time.sleep(.1)\n'
            'assert ok,"Remote proxy watchdog did not acknowledge ownership"\n'
        )
        self.command('/usr/local/bin/python -c ' + shlex.quote(script), timeout=10)
        self.store.update(self.identifier, proxy_budget_guard_confirmed_at=time.time())

    @contextmanager
    def _collection_state_lock(self):
        """Bound manual state waits without changing independent supervisor writes."""
        if check_work() is None:
            yield
        else:
            with bounded_lock(self.directory / '.state-lock'):
                yield

    @snapshot_method
    def collect(self, final: bool, timeout: int, *, ignore_quota: bool = False) -> Path:
        """Download and verify a bounded snapshot before replacing the last copy."""
        state = self.store.read(self.identifier)
        if state.get('final_collected'):
            return self.directory / 'final-results'
        deadline = time.monotonic() + timeout
        def remaining():
            """Metadata, download, verification and extraction share one deadline."""
            manual = check_work()
            seconds = min(deadline - time.monotonic(), manual) if manual is not None else deadline - time.monotonic()
            if seconds <= 0:
                raise VastError('Result collection deadline reached; last verified snapshot retained')
            return seconds
        action = "final" if final else "partial"
        from backend.vast.vast_worker_capabilities import supports
        skip = set() if final else self._existing_pareto_names()
        if skip:
            image = self.store.read(self.identifier, 'intent.json').get('image', '')
            if not supports(image, 'pareto_delta'):
                skip = set()
        if skip:
            self._request_pareto_delta(skip, remaining)
        metadata = self.operation(action, timeout=remaining())
        size = metadata.get("bytes")
        if type(size) is not int or not 0 < size <= 2 * 1024**3 or not re.fullmatch(r"[0-9a-f]{64}", str(metadata.get("sha256"))):
            raise VastError("Invalid result snapshot metadata")
        state = self.store.read(self.identifier)
        if check_work() is not None and not final and not ignore_quota and int(state.get("downloaded_bytes", 0)) + size > 1024**3:
            raise VastError('Partial transfer allowance reached; final collection reserve retained', 409)
        if int(state.get("downloaded_bytes", 0)) + size > 2 * 1024**3:
            raise VastError("Job transfer limit reached; collection cannot exceed 2 GB")
        destination = self.directory / (action + ".tar.gz")
        temporary = destination.with_suffix(".tmp")
        try:
            with temporary.open("wb") as stream:
                temporary.chmod(0o600)
                self.command(f"head -c {size + 1} {self.remote_root}/{action}.tar.gz", stdout=stream,
                             timeout=remaining(), max_output=size + 1)
            # Network work has finished. Admit the local verification/accounting
            # transaction before accepting this archive, using the manual budget.
            with self._collection_state_lock():
                if temporary.stat().st_size != size or checked_digest(temporary, remaining) != metadata["sha256"]:
                    raise VastError("Result archive checksum mismatch")
                os.replace(temporary, destination)
                self.store.update(self.identifier, downloaded_bytes=int(state.get("downloaded_bytes", 0)) + size)
        finally:
            temporary.unlink(missing_ok=True)
        extracted = extract_results(destination, self.directory, action, check=remaining, merge=bool(skip))
        log = extracted / "optimizer.log"
        if log.is_file():
            log_root = ensure_private_directory(PROJECT / "data/logs/optimizes_v8")
            with log.open("rb") as stream:
                stream.seek(max(0, log.stat().st_size - 1024 * 1024))
                text = stream.read(1024 * 1024).decode("utf-8", errors="replace")
            atomic_write_private_text(log_root / ("vast_" + self.identifier + ".log"), text)
        with self._collection_state_lock():
            self.store.update(self.identifier, last_backup_at=time.time(), final_collected=final or state.get("final_collected", False))
        return extracted

    def _existing_pareto_names(self) -> set[str]:
        """Names of Pareto files already verified in the local partial snapshot."""
        root = self.directory / 'partial-results' / 'optimize_results'
        return {path.name for path in root.glob('*/pareto/*.json')
                if path.is_file() and not path.is_symlink()}

    def _request_pareto_delta(self, names: set[str], remaining) -> None:
        """Ask the worker to skip already-present Pareto files for a partial sync."""
        request = {'skip': sorted(names)}
        with tempfile.TemporaryFile() as source:
            source.write(json.dumps(request).encode()); source.seek(0)
            self.command('mkdir -p ' + self.remote_root + ' && cat > ' + self.remote_root + '/partial-skip.json',
                         stdin=source, stdout=subprocess.DEVNULL, timeout=remaining())


_GPU_SERIES = ".pbgui_gpu_v2.jsonl"


def _retain_gpu_series(stage: Path, check) -> None:
    """Derive bounded numeric telemetry from a verified log inside private staging."""
    log = stage / "optimizer.log"
    roots = list((stage / "optimize_results").glob("*"))
    if not log.is_file() or len(roots) != 1 or not roots[0].is_dir():
        return
    def token(value):
        """Accept only short machine labels."""
        return isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,48}", value)

    marker = b"PBGUI_GPU_V2 "
    target = roots[0] / _GPU_SERIES
    with log.open("rb") as stream, target.open("xb") as output:
        target.chmod(0o600)
        remaining = 0
        continuation = False
        while line := stream.readline(8192):
            remaining -= len(line)
            if remaining <= 0:
                check()
                remaining = 1024 * 1024
            skip = continuation
            continuation = not line.endswith(b"\n")
            if skip or continuation or marker not in line:
                continue
            try:
                row = json.loads(line.partition(marker)[2])
            except (ValueError, RecursionError):
                continue
            if (not isinstance(row, dict) or row.get("kind") not in ("hardware", "round", "replay", "batch", "scenario", "geometry")
                    or type(row.get("ts_ms")) is not int or len(row) > 64):
                continue
            if row["kind"] == "geometry":
                from backend.vast.vast_measurements import geometry_values
                fields = geometry_values(row)
                if not fields:
                    continue
                row = dict(kind="geometry", ts_ms=row["ts_ms"], **fields)
            # No free-form log messages, device IDs or arbitrary nested payloads.
            if not all(token(key) and (value is None or type(value) is int
                       or (type(value) is float and math.isfinite(value))
                       or (key in ("kind", "phase", "status") and token(value))
                       or (key in ("limits", "reasons") and isinstance(value, list)
                           and len(value) <= 16 and all(token(item) for item in value)))
                       for key, value in row.items()):
                continue
            output.write(json.dumps(row, separators=(",", ":")).encode() + b"\n")
            if output.tell() >= 128 * 1024**2:
                _log(SERVICE, "GPU telemetry export capped at 128 MiB. Full data in optimizer.log", level="WARNING")
                break
    if not target.stat().st_size:
        target.unlink()


def extract_results(archive_path: Path, directory: Path, name: str, *, check=lambda: None, merge: bool = False) -> Path:
    """Extract only regular expected result files and validate their manifest."""
    destination = directory / (name + "-results")
    with tempfile.TemporaryDirectory(dir=directory) as temporary:
        stage = Path(temporary)
        names = set()
        total = 0
        with tarfile.open(archive_path, "r:gz") as archive:
            for item in archive:
                check()
                path = safe_path(stage, item.name)
                if not item.isfile() or item.name in names:
                    raise VastError("Invalid result archive entry")
                parts = Path(item.name).parts
                allowed = item.name in {"manifest.json", "finished.json", "optimizer.log", "calibration-result.json"} or (
                    len(parts) in (3, 4) and parts[0] == "optimize_results" and (
                        len(parts) == 3 and parts[2] in {"all_results.bin", "checkpoint.pkl", "session.json", "search.json", ".pbgui_native_launch.json"} or
                        len(parts) == 4 and parts[2] == "pareto" and re.fullmatch(r"[A-Za-z0-9_-]+\.json", parts[3])))
                total += item.size
                if not allowed or total > 2 * 1024**3 or len(names) >= 100_000:
                    raise VastError("Unexpected or oversized result archive")
                names.add(item.name)
                path.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(item) as source, path.open("xb") as target:
                    while block := source.read(1024 * 1024):
                        check()
                        target.write(block)
                path.chmod(0o600)
        manifest = json.loads((stage / "manifest.json").read_text())
        expected = {"manifest.json"}
        for entry in manifest["files"]:
            path = safe_path(stage, entry["path"])
            if entry["path"] in expected or path.stat().st_size != entry["bytes"] or checked_digest(path, check) != entry["sha256"]:
                raise VastError("Result file checksum mismatch")
            expected.add(entry["path"])
        if expected != names:
            raise VastError("Result manifest does not match the archive")
        if name == "final" and "optimizer.log" in names:
            _retain_gpu_series(stage, check)
        if destination.is_symlink():
            raise VastError("Invalid snapshot destination")
        if merge:
            # Delta sync: keep the previously verified Pareto cache and add only
            # the files this snapshot actually transferred.
            for path in stage.rglob('*'):
                if path.is_file() and not path.is_symlink():
                    target = destination / path.relative_to(stage)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(path, target)
        else:
            if destination.exists():
                shutil.rmtree(destination)  # Only the owned replaceable snapshot cache.
            os.replace(stage, destination)
    return destination


def allocated_cpu_workers(quota, rented_quota) -> int:
    """Respect both measured container capacity and the rented CPU allocation."""
    import math
    for label, value in (('measured', quota), ('rented', rented_quota)):
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise VastError('Invalid ' + label + ' CPU allocation', 422)
    return max(1, math.floor(min(quota, rented_quota)))


def execution_input(store: JobStore, identifier: str) -> Path:
    """Prepare a hardware-adjusted execution copy, preserving the source snapshot."""
    from backend.pb8.pb8_config import load_pb8_config, save_prepared_pb8_config
    from backend.vast.vast_gpu_tuning import resolve_gpu_settings
    from backend.vast.vast_worker_profiles import config_runtime
    native=store.read(identifier).get('runtime','pb8')=='pb9'
    if native:
        from backend.vast.vast_pb9 import _adapter,save
        load_pb8_config=_adapter().load
        save_prepared_pb8_config=save
    directory = store.directory(identifier)
    row = store.read(identifier)
    source = directory / 'input'
    if not row.get('auto_cpu_workers'):
        return source
    if not row.get('cpu_allocation_resolved') or type(row.get('workers')) is not int or row['workers'] < 1:
        raise VastError('CPU allocation has not been measured', 422)
    remote_ohlcv = '/work/pbgui/jobs/' + identifier + '/input/ohlcv'
    target = directory / 'execution-input'
    with advisory_file_lock(directory / '.execution-lock'):
        if target.is_symlink():
            raise VastError('Invalid execution input', 422)
        source_manifest = store.read(identifier, 'input/manifest.json')
        if digest(source / 'optimize.json') != source_manifest['config_sha256']:
            raise VastError('Source config changed before execution', 422)
        config = load_pb8_config(source / 'optimize.json')
        config['backtest']['ohlcv_source_dir'] = remote_ohlcv
        config['optimize']['n_cpus'] = row['workers']
        if not native:config['optimize'].setdefault('gpu', {})['exact_workers'] = row['workers']
        intent_owner = row.get('lease_id') or identifier
        intent_path = store.directory(intent_owner) / 'intent.json'
        intent = store.read(intent_owner, 'intent.json') if intent_path.is_file() else {}
        job_profiles = intent.get('rental_job_gpu_profiles')
        selected_profile = (job_profiles.get(identifier) if isinstance(job_profiles, dict) else None)
        tuning = resolve_gpu_settings(
            config,
            row,
            intent.get('offer') or {},
            selected_profile or intent.get('rental_gpu_profile'),
        )
        if target.exists():
            manifest = json.loads((target / 'manifest.json').read_text())
            target_config = load_pb8_config(target / 'optimize.json')
            if digest(target / 'optimize.json') != manifest.get('config_sha256'):
                raise VastError('Execution input changed after preparation', 422)
            if (manifest.get('execution_workers') == row['workers']
                    and manifest.get('execution_gpu_profile') == tuning['fingerprint']
                    and target_config.get('backtest', {}).get('ohlcv_source_dir') == remote_ohlcv):
                store.update(identifier, gpu_tuning=manifest.get('gpu_tuning') or tuning)
                return target
            shutil.rmtree(target)
        with tempfile.TemporaryDirectory(dir=directory) as temporary:
            stage = Path(temporary) / 'execution'
            stage.mkdir(mode=0o700)
            save_prepared_pb8_config(config, stage / 'optimize.json')
            source_manifest.update(config_sha256=digest(stage / 'optimize.json'), execution_workers=row['workers'],
                                   execution_gpu_profile=tuning['fingerprint'], gpu_tuning=tuning)
            write_json(stage / 'manifest.json', source_manifest)
            os.replace(stage, target)
        store.update(identifier, gpu_tuning=tuning)
    return target


def _result_metadata(target, partial, count, *, published=None, total=None):
    """Describe only committed files; progress counts this snapshot's Pareto JSONs."""
    result = {"result_path": str(target), "result_partial": partial, "evaluations": count,
              "pareto_count": len(list((target / 'pareto').glob('*.json')))}
    if published is not None:
        result.update(collection_incomplete=published < total, collection_error=None,
                      collection_progress={'published_files': published, 'total_files': total})
    return result


def _publish_result_batch(root, source, target, files, stale, provenance, copy_checked, check):
    """Stage a whole batch and rollback copies, then commit without cancellation.

    Obsolete Pareto files are removed only with the last batch, so an interrupted
    refresh never deletes the preceding publication's unprocessed files.
    """
    with tempfile.TemporaryDirectory(prefix='.vast-batch-', dir=root) as temporary:
        stage = Path(temporary)
        replacements, backups, created = [], [], []
        affected = {target / path.relative_to(source) for path in files} | set(stale)
        provenance_path = target / '.pbgui_vast.json'
        affected.add(provenance_path)
        for index, destination in enumerate(sorted(affected)):
            check()
            if destination.is_symlink() or destination.parent.is_symlink():
                raise VastError('Invalid result destination')
            if destination.exists():
                backup = stage / ('backup-' + str(index))
                copy_checked(destination, backup)
                backups.append((backup, destination))
            else:
                created.append(destination)
        for index, source_file in enumerate(files):
            prepared = stage / ('new-' + str(index))
            copy_checked(source_file, prepared)
            replacements.append((prepared, target / source_file.relative_to(source)))
        write_json(stage / 'provenance', provenance)
        check()
        try:
            for prepared, destination in replacements:
                destination.parent.mkdir(exist_ok=True, mode=0o700)
                os.replace(prepared, destination)
            for old in stale:
                old.unlink()
            os.replace(stage / 'provenance', provenance_path)
        except BaseException:
            for backup, destination in backups:
                os.replace(backup, destination)
            for destination in created:
                destination.unlink(missing_ok=True)
            raise


def _import_result_batches(store, identifier, source, target, intent, partial, count,
                           pareto, batch_files, copy_checked, check):
    """Publish resumable batches while State, Snapshot and publication are owned.

    The verified archive manifest identifies an unchanged snapshot on retries.
    Direct/local import callers without an archive use source file identities.
    Final results remain marked partial until *all* batches and pruning commit.
    """
    binary = source / 'all_results.bin'
    manifest = source.parent.parent / 'manifest.json'
    if manifest.is_file():
        # The extractor has already verified these entries against file contents.
        entries = json.loads(manifest.read_text())['files']
        prefix = source.relative_to(source.parent.parent).as_posix() + '/'
        identity = sorted((entry['path'], entry['bytes'], entry['sha256'])
                          for entry in entries if entry['path'].startswith(prefix)
                          and not entry['path'].endswith('/checkpoint.pkl'))
    else:
        identity = [(path.name, path.stat().st_size, path.stat().st_mtime_ns)
                    for path in ([binary] if binary.is_file() else []) + pareto]
    signature = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    provenance = (json.loads((target / '.pbgui_vast.json').read_text()) if target.exists() else
                  {'job_id': identifier, 'image': intent['image'],
                   'source_config_sha256': intent['source_config_sha256'], 'pb8_revision': intent['pb8_revision']})
    total, published = len(pareto), 0
    if provenance.get('collection_incomplete') and provenance.get('collection_snapshot') == signature:
        offset = (provenance.get('collection_progress') or {}).get('published_files', 0)
        if type(offset) is int and 0 <= offset < total and all(
                (target / 'pareto' / path.name).is_file() and not (target / 'pareto' / path.name).is_symlink()
                for path in pareto[:offset]):
            published = offset
    try:
        while published < total:
            # No batch starts after the deadline; cancellation during preparation
            # also discards only that uncommitted batch, never previous commits.
            check()
            end = min(total, published + batch_files)
            last = end == total
            batch = pareto[published:end]
            next_provenance = dict(provenance, partial=partial or not last, evaluations=count,
                collection_snapshot=signature, collection_incomplete=not last,
                collection_progress={'published_files': end, 'total_files': total})
            if not target.exists():
                with tempfile.TemporaryDirectory(prefix='.vast-import-', dir=target.parent) as temporary:
                    stage = Path(temporary) / 'result'
                    selected = {path.name for path in batch}
                    def ignore(folder, names):
                        """Keep native metadata but only this batch of Pareto JSONs."""
                        return [name for name in names if name == 'checkpoint.pkl' or
                                (Path(folder) == source / 'pareto' and name not in selected)]
                    shutil.copytree(source, stage, ignore=ignore, copy_function=copy_checked)
                    _write_result_plans(store, identifier, stage)
                    write_json(stage / '.pbgui_vast.json', next_provenance)
                    for path in [stage, *stage.rglob('*')]:
                        check()
                        path.chmod(0o700 if path.is_dir() else 0o600)
                    check()
                    os.replace(stage, target)
            else:
                files = ([binary] if published == 0 and binary.is_file() else []) + batch
                if last and not partial and (source / _GPU_SERIES).is_file():
                    files.append(source / _GPU_SERIES)
                stale = [path for path in (target / 'pareto').glob('*.json')
                         if not (source / 'pareto' / path.name).exists()] if last else []
                _publish_result_batch(target.parent, source, target, files, stale,
                                      next_provenance, copy_checked, check)
            published = end
            provenance = next_provenance
            # No cancellation point between the batch commit and its metadata.
            store.update(identifier, **_result_metadata(target, partial or not last, count,
                         published=published, total=total))
    except VastError as exc:
        message, status = str(exc), exc.status
        if 'timed out' in message.lower() or 'deadline' in message.lower():
            message = f'Pareto collection timed out after {published}/{total} files; published files retained'
            status = 409
        changes = dict(collection_incomplete=True, collection_error=message,
                       collection_progress={'published_files': published, 'total_files': total})
        if published:
            changes.update(_result_metadata(target, True, count))
        store.update(identifier, **changes)
        raise VastError(message, status) from exc
    return _result_metadata(target, partial, count, published=published, total=total)


def _write_result_plans(store, identifier, stage):
    """Retain distributed validation and sweep metadata on initial publication."""
    manifest = store.read(identifier, 'input/manifest.json')
    if manifest.get('validation_plan'):
        from backend.optimize.scenario_windows import build_validation_plan, VALIDATION_PLAN_FILENAME
        plan = build_validation_plan({'pbgui': {'scenario_template': manifest['validation_plan']}})
        if plan is not None:
            write_json(stage / VALIDATION_PLAN_FILENAME, plan)
    if manifest.get('sweep_plan'):
        write_json(stage / '.pbgui_sweep_cycles.json', manifest['sweep_plan'])


@snapshot_import
def import_results(store: JobStore, identifier: str, *, partial: bool = False, check=lambda: None) -> dict:
    """Import verified native results idempotently, never unpickle a checkpoint."""
    import msgpack
    check()
    def copy_checked(source, target):
        """Keep local publication within the same cooperative collection deadline."""
        with Path(source).open('rb') as incoming, Path(target).open('wb') as outgoing:
            while block := incoming.read(1024 * 1024):
                check()
                outgoing.write(block)
        shutil.copystat(source, target)
        check()
        return target
    directory = store.directory(identifier)
    intent = store.read(identifier, "intent.json")
    sources = list((directory / ("partial-results" if partial else "final-results") / "optimize_results").glob("*"))
    if len(sources) != 1:
        raise VastError("No single complete native result directory found")
    source = sources[0]
    if (source / _GPU_SERIES).is_symlink():
        raise VastError("Invalid GPU series source")
    binary = source / "all_results.bin"
    if partial and not list((source / 'pareto').glob('*.json')):
        raise VastError('No Pareto results are ready yet; previous results are retained', 409)
    count, complete = 0, 0
    if binary.is_file():
        with binary.open("rb") as stream:
            unpacker = msgpack.Unpacker(stream, raw=False, strict_map_key=False, max_buffer_size=64 * 1024 * 1024)
            for record in unpacker:
                check()
                if not isinstance(record, dict):
                    raise VastError("Invalid native result record")
                count += 1
                complete = unpacker.tell()
        if not count or complete != binary.stat().st_size:
            raise VastError("Native result binary is empty or incomplete")
    elif partial and list((source / "pareto").glob("*.json")):
        # Lightweight worker backups contain the Pareto front, not the full
        # evaluation history. Keep the true counter rather than inventing rows.
        count = int(store.read(identifier).get("exact_completed", 0))
    else:
        raise VastError("Native result binary is empty or incomplete")
    root = Path(intent["results_root"])
    if not root.is_absolute() or root.is_symlink() or root.name != "optimize_results":
        raise VastError("Invalid configured optimizer result root")
    root.mkdir(parents=True, exist_ok=True)
    target = root / (source.name + "_vast_" + identifier[:12])
    pareto = sorted((source / 'pareto').glob('*.json'))
    batch_files = collection_setting('collect_batch_files', integer=True) or 100
    # State precedes publication even for supervisor/direct callers: persistence
    # following a file commit must not enter an unbounded lock wait.
    with bounded_lock(directory / '.state-lock', check=check), bounded_lock(root / ".vast-import", check=check):
        check()
        if target.is_symlink():
            raise VastError("Invalid existing result destination")
        if target.exists():
            provenance = json.loads((target / ".pbgui_vast.json").read_text())
            if provenance.get("job_id") != identifier:
                raise VastError("Existing result belongs to another import")
            if provenance.get("partial"):
                if count < int(provenance.get("evaluations", 0)):
                    raise VastError("Result snapshot is older than the published results")
                if len(pareto) > batch_files:
                    return _import_result_batches(store, identifier, source, target, intent, partial, count,
                                                  pareto, batch_files, copy_checked, check)
                # Prepare every new file and every rollback copy before changing
                # the publication. Cancellation is allowed only before commit.
                with tempfile.TemporaryDirectory(prefix='.vast-update-', dir=root) as temporary:
                    stage = Path(temporary)
                    files = ([binary] if binary.is_file() else []) + sorted((source / 'pareto').glob('*.json'))
                    if not partial and (source / _GPU_SERIES).is_file():
                        files.append(source / _GPU_SERIES)
                    replacements, backups, created = [], [], []
                    old_files = list((target / 'pareto').glob('*.json'))
                    affected = {target / item.relative_to(source) for item in files} | set(old_files)
                    provenance_path = target / '.pbgui_vast.json'
                    affected.add(provenance_path)
                    for index, destination in enumerate(sorted(affected)):
                        check()
                        if destination.is_symlink() or destination.parent.is_symlink():
                            raise VastError('Invalid result destination')
                        if destination.exists():
                            backup = stage / ('backup-' + str(index))
                            copy_checked(destination, backup)
                            backups.append((backup, destination))
                        else:
                            created.append(destination)
                    for index, source_file in enumerate(files):
                        prepared = stage / ('new-' + str(index))
                        copy_checked(source_file, prepared)
                        replacements.append((prepared, target / source_file.relative_to(source)))
                    provenance.update(partial=partial, evaluations=count)
                    if 'collection_progress' in provenance:
                        provenance.update(collection_incomplete=False,
                            collection_progress={'published_files': len(pareto), 'total_files': len(pareto)})
                    write_json(stage / 'provenance', provenance)
                    check()
                    try:
                        for prepared, destination in replacements:
                            destination.parent.mkdir(exist_ok=True, mode=0o700)
                            os.replace(prepared, destination)
                        for old in old_files:
                            if not (source / 'pareto' / old.name).exists():
                                old.unlink()
                        os.replace(stage / 'provenance', provenance_path)
                    except BaseException:
                        for backup, destination in backups:
                            os.replace(backup, destination)
                        for destination in created:
                            destination.unlink(missing_ok=True)
                        raise
            elif partial:
                return {"result_path": str(target), "result_partial": False,
                        "evaluations": provenance.get('evaluations', 0),
                        "pareto_count": len(list((target / 'pareto').glob('*.json')))}
            elif checked_digest(target / "all_results.bin", check) != checked_digest(binary, check):
                raise VastError("Existing result belongs to another import")
        else:
            if len(pareto) > batch_files:
                return _import_result_batches(store, identifier, source, target, intent, partial, count,
                                              pareto, batch_files, copy_checked, check)
            with tempfile.TemporaryDirectory(prefix=".vast-import-", dir=root) as temporary:
                stage = Path(temporary) / "result"
                shutil.copytree(source, stage, ignore=shutil.ignore_patterns("checkpoint.pkl"), copy_function=copy_checked)
                _write_result_plans(store, identifier, stage)
                write_json(stage / ".pbgui_vast.json", {"job_id": identifier, "image": intent["image"],
                           "source_config_sha256": intent["source_config_sha256"], "pb8_revision": intent["pb8_revision"],
                           "partial": partial, "evaluations": count})
                for path in [stage, *stage.rglob("*")]:
                    check()
                    path.chmod(0o700 if path.is_dir() else 0o600)
                check()
                os.replace(stage, target)
    progress = len(pareto) > batch_files or 'collection_progress' in store.read(identifier)
    return _result_metadata(target, partial, count, published=len(pareto) if progress else None, total=len(pareto))
