"""Retry one failed Ubuntu upgrade using isolated APT sources and signed indexes."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

SERVICE = "UbuntuSecurityRetry"
_SECURITY = re.compile(rb"(?<!\S)https?://security\.ubuntu\.com/ubuntu(?=/?(?:\s|$))")


class NoSecuritySource(RuntimeError):
    """No standard Ubuntu security source exists for an archive fallback."""


def prepare_sources(etc: Path, work: Path, *, reconcile=False, alternate=True) -> list[str]:
    """Preserve suite, components, pinning and Signed-By without editing system files."""
    parts = work / "sources.list.d"
    parts.mkdir(mode=0o700)
    main = work / "sources.list"
    main.touch(mode=0o600)
    changed = False
    mirror = b"https://security.ubuntu.com/ubuntu" if reconcile else b"https://archive.ubuntu.com/ubuntu"
    for source in [etc / "sources.list", *sorted((etc / "sources.list.d").glob("*"))]:
        if not source.is_file() or not re.fullmatch(r"[A-Za-z0-9_.-]+\.(list|sources)", source.name):
            continue
        target = main if source.parent == etc else parts / source.name
        data = source.read_bytes()
        rewritten = b"".join(
            _SECURITY.sub(mirror, line)
            if alternate and not line.lstrip().startswith(b"#") else line for line in data.splitlines(keepends=True))
        changed |= rewritten != data
        target.touch(mode=0o600)
        target.write_bytes(rewritten)
    if not changed and not reconcile:
        raise NoSecuritySource("No Ubuntu security source available for retry")
    (work / "lists").mkdir()
    work.chmod(0o711)
    return [f"-oDir::Etc::sourcelist={main}", f"-oDir::Etc::sourceparts={parts}",
            f"-oDir::State::lists={work / 'lists'}", "-oDir::Cache::pkgcache=",
            "-oDir::Cache::srcpkgcache=", "-oDPkg::Lock::Timeout=300"]


def _security_index_out_of_sync(stderr: str) -> bool:
    """Only retry inconsistent Ubuntu security indexes, never trust or unrelated failures."""
    failures = [line for line in stderr.splitlines() if line.startswith("E:")]
    fetch = "E: Failed to fetch https://security.ubuntu.com/ubuntu/dists/"
    return any(line.startswith(fetch) and ("File has unexpected size" in line or
               "Hash Sum mismatch" in line) for line in failures) and all(
        line.startswith((fetch, "E: Some index files failed to download.")) for line in failures
    )


def _install(temporary_root, *, reconcile, alternate):
    """Run one retry, requiring a successful refresh before resolving the upgrade."""
    with tempfile.TemporaryDirectory(dir=temporary_root, prefix="pbgui-apt-") as directory:
        options = {"reconcile": True, "alternate": alternate} if reconcile else {}
        apt = ["/usr/bin/apt-get", *prepare_sources(Path("/etc/apt"), Path(directory), **options)]
        env = dict(os.environ, DEBIAN_FRONTEND="noninteractive", LC_ALL="C")
        apt.extend(["-q", "-oAcquire::http::No-Cache=true", "-oAcquire::https::No-Cache=true"])
        apt.append("-oAcquire::Languages=none")
        try:
            refresh = subprocess.run([*apt, "-oAPT::Update::Error-Mode=any", "update"],
                                     check=True, env=env, stderr=subprocess.PIPE, text=True)
        except subprocess.CalledProcessError as exc:
            sys.stderr.write(exc.stderr or "")
            if reconcile and alternate and _security_index_out_of_sync(exc.stderr or ""):
                sys.stderr.write("Ubuntu security index out of sync. Retrying via archive.ubuntu.com.\n")
                return False
            raise
        if refresh and refresh.stderr:
            sys.stderr.write(refresh.stderr)
        if reconcile and alternate:
            # Some mirrors serve older signed indexes even after a successful refresh.
            plan = subprocess.run([*apt, "-s", "--auto-remove", "dist-upgrade"],
                                  check=True, env=env, stdout=subprocess.PIPE, text=True)
            if not re.search(r"^(Inst|Remv) ", plan.stdout, re.MULTILINE):
                return False
        subprocess.run([*apt, "-oDpkg::Options::=--force-confdef", "-oDpkg::Options::=--force-confold",
                        "--auto-remove", "-y", "dist-upgrade"], check=True, env=env)
        return True


def retry(temporary_root="/var/tmp", *, reconcile=False, alternate=True):
    """Try the archive once for an inconsistent or stale security index."""
    if _install(temporary_root, reconcile=reconcile, alternate=alternate):
        return
    # Only standard Ubuntu sources have an alternative. Never repeat an install.
    try:
        _install(temporary_root, reconcile=False, alternate=True)
    except NoSecuritySource:
        return


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reconcile", choices=("original", "security"))
    args = parser.parse_args()
    retry(reconcile=bool(args.reconcile), alternate=args.reconcile != "original")
