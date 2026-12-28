"""Official PB9 selectors and host-owned, verified installation preferences.

Also transferred as a standalone Ansible script; keep dependencies in stdlib.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile

SERVICE = 'PB9Versions'
UPSTREAM = 'https://github.com/enarjord/passivbot.git'
SHA = re.compile(r'[0-9a-f]{40}\Z')


def validate_selection(value: dict, *, resolved: bool = True) -> dict:
    """Accept only a recommended pin, official tag, full commit or master."""
    if not isinstance(value, dict) or set(value) - {'kind', 'ref', 'commit'}:
        raise ValueError('Invalid PB9 version selection')
    kind, ref = value.get('kind'), value.get('ref', '')
    if not isinstance(ref, str):
        raise ValueError('Invalid PB9 version reference')
    if kind == 'recommended':
        if ref:
            raise ValueError('Recommended PB9 does not accept a reference')
    elif kind == 'branch':
        if ref != 'master':
            raise ValueError('Only the official master branch is supported')
    elif kind == 'tag':
        if not re.fullmatch(r'v9\.[0-9]+\.[0-9]+(?:[-.][A-Za-z0-9]+)*', ref):
            raise ValueError('Choose an official v9 release tag')
    elif kind == 'commit':
        if not SHA.fullmatch(ref):
            raise ValueError('Enter the full 40-character PB9 commit')
    else:
        raise ValueError('Unknown PB9 version selection')
    result = {'kind': kind, 'ref': ref}
    if resolved:
        commit = value.get('commit', '')
        if not isinstance(commit, str) or not SHA.fullmatch(commit):
            raise ValueError('PB9 selection must have an immutable commit')
        if kind == 'commit' and commit != ref:
            raise ValueError('PB9 commit does not match the selected reference')
        result['commit'] = commit
    return result


def _git(*args: str, cwd: str | None = None) -> str:
    """Run bounded, noninteractive official Git requests without credentials."""
    env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
    env.update(GIT_TERMINAL_PROMPT='0', GIT_CONFIG_GLOBAL=os.devnull,
               GIT_CONFIG_NOSYSTEM='1', GIT_ALLOW_PROTOCOL='https')
    return subprocess.check_output(['git', '-c', 'credential.helper=', *args],
                                   cwd=cwd, env=env, stderr=subprocess.PIPE,
                                   text=True, timeout=120).strip()


def resolve_selection(value: dict, pin: str) -> dict:
    """Resolve official references on demand, never from a target's remotes."""
    selection = validate_selection(value, resolved=False)
    if not SHA.fullmatch(pin):
        raise ValueError('Invalid recommended PB9 pin')
    kind, ref = selection['kind'], selection['ref']
    if kind == 'recommended':
        commit = pin
    elif kind == 'commit':
        with tempfile.TemporaryDirectory(prefix='pbgui-pb9-ref-') as directory:
            _git('init', '-q', directory)
            _git('fetch', '--no-tags', '--depth=1', UPSTREAM, ref, cwd=directory)
            commit = _git('rev-parse', 'FETCH_HEAD^{commit}', cwd=directory)
        if commit != ref:
            raise ValueError('Official source returned a different commit')
    else:
        namespace = f'refs/heads/{ref}' if kind == 'branch' else f'refs/tags/{ref}'
        lines = _git('ls-remote', '--exit-code', UPSTREAM, namespace, namespace + '^{}').splitlines()
        refs = dict(line.split('\t', 1)[::-1] for line in lines)
        commit = refs.get(namespace + '^{}', refs.get(namespace, ''))
    return validate_selection({**selection, 'commit': commit})


def release_tags() -> list[str]:
    """List bounded official v9 release names, including annotated tags."""
    lines = _git('ls-remote', '--tags', '--refs', UPSTREAM, 'refs/tags/v9.*').splitlines()
    tags = []
    for line in lines[:2000]:
        ref = line.split('\t')[-1].removeprefix('refs/tags/')
        try:
            validate_selection({'kind': 'tag', 'ref': ref}, resolved=False)
        except ValueError:
            continue
        tags.append(ref)
    return sorted(set(tags), key=lambda tag: tuple(int(n) for n in re.findall(r'\d+', tag)), reverse=True)


def _state_dir(root: Path, *, create: bool = False) -> Path:
    """Reject redirected state paths before reading or replacing preferences."""
    root = Path(root)
    if not root.is_absolute() or root.is_symlink():
        raise ValueError('Invalid PBGui root')
    directory = root / 'data' / 'state'
    for path in (root, root / 'data', directory):
        if path.is_symlink():
            raise ValueError('Symlink PB9 state directory')
    if create:
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    return directory


def _read(path: Path) -> dict | None:
    """Read only bounded regular JSON without following the final symlink."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(descriptor, 'r') as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > 4096:
            raise ValueError('Invalid PB9 state file')
        value = json.load(handle)
    if not isinstance(value, dict):
        raise ValueError('Invalid PB9 state document')
    return value


def stored_selection(root: Path, pin: str) -> dict:
    """Read the target host preference; missing legacy state uses the pin."""
    value = _read(_state_dir(root) / 'pb9-target.json')
    return validate_selection(value if value is not None else
                              {'kind': 'recommended', 'ref': '', 'commit': pin})


def save_selection(root: Path, value: dict) -> dict:
    """Persist only after the same host has verified the selected Rust wheel."""
    selection = validate_selection(value)
    directory = _state_dir(root, create=True)
    lock_fd = os.open(directory / 'pb9-target.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(lock_fd, 'r+') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        receipt = _read(directory / 'pb9-wheel.json') or {}
        if receipt.get('product') != 'pb9' or receipt.get('commit') != selection['commit']:
            raise ValueError('PB9 selection lacks a matching verified wheel receipt')
        destination = directory / 'pb9-target.json'
        if destination.is_symlink():
            raise ValueError('Symlink PB9 version preference')
        fd, temporary = tempfile.mkstemp(prefix='.pb9-target-', dir=directory)
        try:
            with os.fdopen(fd, 'w') as handle:
                json.dump(selection, handle, indent=4)
                handle.write('\n')
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, destination)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
    return selection


def main() -> None:
    """Serve the standalone target-side Ansible state protocol."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=['catalog', 'resolve', 'stored', 'select', 'save'])
    parser.add_argument('--root', type=Path)
    parser.add_argument('--pin', default='')
    parser.add_argument('--selection', default='')
    args = parser.parse_args()
    if args.operation == 'catalog':
        result = {'tags': release_tags(), 'recommended_commit': args.pin}
    elif args.operation == 'resolve':
        result = resolve_selection(json.loads(args.selection), args.pin)
    elif args.root is None:
        parser.error('--root is required for target state operations')
    elif args.operation == 'save':
        result = save_selection(args.root, json.loads(args.selection))
    elif args.operation == 'select' and args.selection:
        result = validate_selection(json.loads(args.selection))
        if result['kind'] == 'recommended' and result['commit'] != args.pin:
            raise ValueError('Recommended version changed; select it again')
    else:
        result = stored_selection(args.root, args.pin)
        if result['kind'] == 'recommended':
            result = validate_selection({**result, 'commit': args.pin})
    print(json.dumps(result))  # Standalone script protocol, never GUI logging.


if __name__ == '__main__':
    main()
