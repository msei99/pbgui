"""Validate managed PB9 configs with staged target binaries before runtime changes."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager, redirect_stdout

SERVICE = 'PB9UpgradeGuard'
MAX_CONFIG_BYTES = 1024 * 1024
MAX_INSTANCES = 1000
MAX_TOTAL_BYTES = 32 * 1024 * 1024


def _run(argv, *, payload=None, timeout=180, cwd=None):
    """Own an isolated child group and suppress private native diagnostics."""
    env = {key: value for key, value in os.environ.items()
           if key in {'PATH', 'LANG', 'LC_ALL', 'HOME', 'TMPDIR'}}
    env['PATH'] = os.pathsep.join((str(Path(argv[0]).parent), os.defpath))
    env.update(PIP_CONFIG_FILE=os.devnull, PIP_DISABLE_PIP_VERSION_CHECK='1', PIP_NO_CACHE_DIR='1')
    process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL, start_new_session=True, env=env, cwd=cwd)
    try:
        output, _ = process.communicate(payload, timeout=timeout)
        if process.returncode or len(output) > 65536:
            raise RuntimeError('Target PB9 validation failed; existing runtimes were not changed')
        return output
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        raise
    finally:
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        process.wait()
        for stream in (process.stdin, process.stdout):
            if stream is not None:
                try:
                    stream.close()
                except BrokenPipeError:
                    pass  # Expected when terminating a child before it consumes input.


def snapshot_configs(pbgdir: Path) -> dict[str, bytes]:
    """Read bounded regular live files with no-follow directory descriptors."""
    descriptors = []
    try:
        current = os.open(pbgdir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        descriptors.append(current)
        for part in ('data', 'run_v9'):
            try:
                current = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=current)
            except FileNotFoundError:
                return {}
            descriptors.append(current)
        result = {}
        for name in sorted(os.listdir(current)):
            if name.startswith('.'):
                continue
            info = os.stat(name, dir_fd=current, follow_symlinks=False)
            if (not stat.S_ISDIR(info.st_mode) or name != name.strip() or len(name.encode('utf-8')) > 128
                    or any(char in name for char in ('/', '\\', '\x00')) or any(ord(char) < 32 for char in name)):
                raise RuntimeError('Unsafe PB9 instance storage; no runtime was changed')
            directory = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=current)
            try:
                try:
                    descriptor = os.open('config.json', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
                except FileNotFoundError:
                    continue  # The Run list also ignores incomplete, config-less directories.
                with os.fdopen(descriptor, 'rb') as stream:
                    if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                        raise RuntimeError('Unsafe PB9 config file')
                    raw = stream.read(MAX_CONFIG_BYTES + 1)
                if (len(raw) > MAX_CONFIG_BYTES or len(result) >= MAX_INSTANCES
                        or sum(map(len, result.values())) + len(raw) > MAX_TOTAL_BYTES):
                    raise RuntimeError('PB9 upgrade validation exceeds its bounded input limit')
                result[name] = raw
            finally:
                os.close(directory)
        return result
    finally:
        for descriptor in reversed(descriptors):
            os.close(descriptor)


@contextmanager
def _live_lock(root):
    """Wait briefly for an already admitted writer without holding up risk controls."""
    from file_lock import advisory_file_lock
    deadline = time.monotonic() + 30
    while True:
        lease = advisory_file_lock(root / '.write', blocking=False)
        try:
            lease.__enter__()
            break
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise RuntimeError('PB9 live config writer is busy; retry the update') from None
            time.sleep(.05)
    try:
        yield
    finally:
        lease.__exit__(None, None, None)


def validate_target(pbgdir: Path, bundle: Path, archive: Path, commit: str, helper: Path, *, runtime_python=None) -> int:
    """Stage a complete target runtime privately; never install over a running slot."""
    from pb8_wheels import unpack_source, verify_bundle
    from master_update_lock import safe_pb9_mode_change

    manifest = verify_bundle(bundle, commit, product='pb9')
    root = pbgdir / 'data' / 'run_v9'
    if pbgdir.is_symlink() or (pbgdir / 'data').is_symlink() or root.is_symlink():
        raise RuntimeError('Unsafe PB9 instance storage')
    if not root.exists():
        return 0
    with _live_lock(root):
        if not snapshot_configs(pbgdir):
            return 0
    runtime_python = shutil.which(str(runtime_python or sys.executable))
    if not runtime_python:
        raise RuntimeError('PB9 upgrade validation requires the target Python 3.12 interpreter')
    _run([runtime_python, '-I', '-c', 'import sys; assert sys.version_info[:2] == (3, 12)'])
    with tempfile.TemporaryDirectory(prefix='pbgui-pb9-upgrade-', dir=pbgdir / 'data') as stage:
        stage = Path(stage)
        source = stage / 'source'
        source.mkdir(mode=0o700)
        unpack_source(archive, source)
        environment = stage / 'venv'
        _run([runtime_python, '-I', '-m', 'venv', str(environment)])
        python = str(environment / 'bin' / 'python')
        _run([python, '-I', '-m', 'pip', 'install', '--no-index', '--only-binary=:all:',
              '--find-links', str(bundle), str(bundle / manifest['python_wheel'])], timeout=600)
        with _live_lock(root):
            configs = snapshot_configs(pbgdir)
        decoded, malformed = {}, []
        for name, raw in configs.items():
            try:
                document = json.loads(raw)
                json.dumps(document, allow_nan=False)
                decoded[name] = document
            except (ValueError, UnicodeError, TypeError, RecursionError):
                malformed.append(name)
        if malformed:
            raise RuntimeError('PB9 update blocked by unreadable live configs: ' + ', '.join(malformed)
                               + '. Fix the saved JSON before updating. No bots were stopped.')
        payload = json.dumps({'source': str(source), 'helper': str(helper.resolve()),
                              'fingerprint': manifest['source_fingerprint'],
                              'configs': decoded},
                             allow_nan=False).encode()
        output = json.loads(_run([python, '-I', '-B', str(Path(__file__).resolve()), '--validate'],
                                 payload=payload, timeout=min(600, max(120, len(configs) * 5)), cwd=stage))
        failures = output.get('incompatible')
        if not isinstance(failures, list) or any(name not in configs for name in failures):
            raise RuntimeError('Invalid target PB9 validation response')
        if failures:
            raise RuntimeError('PB9 update blocked by incompatible live configs: '
                               + ', '.join(failures)
                               + '. Migrate copies and re-backtest before updating. No bots were stopped.')
        with _live_lock(root):
            latest = snapshot_configs(pbgdir)
            if (set(latest) != set(configs)
                    or any(not safe_pb9_mode_change(json.loads(raw), json.loads(latest[name]))
                           for name, raw in configs.items())):
                raise RuntimeError('PB9 configs changed during validation; retry the update')
    return len(configs)


def _validate_worker():
    """Use the staged official source and its matching installed Rust extension."""
    from importlib.util import module_from_spec, spec_from_file_location

    raw = sys.stdin.buffer.read(MAX_TOTAL_BYTES + 65537)
    if len(raw) > MAX_TOTAL_BYTES + 65536:
        raise RuntimeError('Upgrade validation input exceeds its bound')
    payload = json.loads(raw)
    source = Path(payload['source'])
    os.chdir(source)
    sys.path.insert(0, str(source / 'src'))
    failures = []
    with redirect_stdout(sys.stderr):
        import passivbot_rust
        from rust_utils import source_fingerprint, verify_loaded_runtime_extension
        fingerprint = source_fingerprint(source / 'passivbot-rust')
        if fingerprint != payload['fingerprint']:
            raise RuntimeError('Target source and wheel identity differ')
        verify_loaded_runtime_extension(fingerprint=fingerprint)
        spec = spec_from_file_location('_pbgui_upgrade_config_helper', payload['helper'])
        helper = module_from_spec(spec)
        spec.loader.exec_module(helper)
        from config.schema import CONFIG_SCHEMA_VERSION
        from passivbot_version import __version__
        for name, config in payload['configs'].items():
            try:
                helper.handle({'operation': 'validate_live', 'pb9_dir': str(source),
                               'config_schema': CONFIG_SCHEMA_VERSION, 'package_version': __version__,
                               'config': config})
            except helper._HelperError as exc:
                # Names were boundary-validated by the parent; native diagnostics
                # can contain private authored values and never cross this channel.
                if str(exc) not in {'invalid_config', 'config_version_mismatch', 'incompatible_pb9_config',
                                    'external_reference_rejected', 'native_config_rejected'}:
                    raise
                failures.append(name)
    sys.stdout.write(json.dumps({'incompatible': failures}))


def main():
    """Run the installer preflight or its isolated native validation child."""
    def terminate(signum, _frame):
        """Unwind child ownership and private staging when Ansible cancels us."""
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--validate', action='store_true')
    parser.add_argument('--pbgdir', type=Path)
    parser.add_argument('--bundle', type=Path)
    parser.add_argument('--archive', type=Path)
    parser.add_argument('--commit')
    parser.add_argument('--helper', type=Path)
    parser.add_argument('--python', dest='runtime_python', default='python3.12')
    args = parser.parse_args()
    if args.validate:
        _validate_worker()
        return
    if any(value is None for value in (args.pbgdir, args.bundle, args.archive, args.commit, args.helper)):
        parser.error('pbgdir, bundle, archive, commit and helper are required')
    try:
        count = validate_target(args.pbgdir.absolute(), args.bundle.absolute(), args.archive.absolute(), args.commit, args.helper,
                                runtime_python=args.runtime_python)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        # Only fixed messages and validated instance names are public.
        message = str(exc) if isinstance(exc, RuntimeError) else 'PB9 target validation failed; no runtime was changed'
        sys.stderr.write(message + '\n')
        raise SystemExit(1) from None
    sys.stdout.write(json.dumps({'validated_live_configs': count}) + '\n')


if __name__ == '__main__':
    main()
