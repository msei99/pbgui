"""Run by the controller over stdin before changing the PBGui checkout.

The only file required from a future commit is its isolated setup/update.py.
This file runs under system Python with isolated mode and no site packages.
"""

import fcntl
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


def git(*args):
    """Read local Git objects without forwarding remote URLs or file contents."""
    result = subprocess.run(["git", *args], capture_output=True, timeout=60)
    if result.returncode:
        raise SystemExit("Cannot inspect the selected PBGui revision.")
    return result.stdout


def bootstrap(branch):
    """Pin one origin commit and execute its regular-file updater outside the checkout."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", branch):
        raise SystemExit("Invalid PBGui update branch.")
    git("check-ref-format", "--branch", branch)
    if Path(os.fsdecode(git("rev-parse", "--show-toplevel").strip())) != Path.cwd():
        raise SystemExit("Expected the PBGui checkout root.")
    directory = os.open(os.fsdecode(git("rev-parse", "--absolute-git-dir").strip()), os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Another PBGui checkout update is in progress.") from None
        if git("branch", "--show-current").strip() != branch.encode():
            raise SystemExit("PBGui branch changed during update.")
        source = git("rev-parse", "HEAD").decode().strip()
        target = git("rev-parse", "refs/remotes/origin/" + branch).decode().strip()
        git("merge-base", "--is-ancestor", source, target)
        entry = git("ls-tree", target, "--", "setup/update.py")
        if not entry.startswith((b"100644 blob ", b"100755 blob ")):
            raise SystemExit("Selected revision lacks a regular setup/update.py. Checkout unchanged.")
        with tempfile.TemporaryDirectory(prefix="pbgui-update-") as temp:
            updater = Path(temp) / "update.py"
            updater.write_bytes(git("cat-file", "blob", target + ":setup/update.py"))
            result = subprocess.run([sys.executable, "-I", "-S", str(updater), "apply",
                                     branch, source, target], timeout=300)
            if result.returncode:
                raise SystemExit("Target PBGui updater failed. Review the error before retrying.")
    finally:
        os.close(directory)


if __name__ == "__main__":
    bootstrap(sys.argv[1])
