"""Prepare the legacy tip in a disposable clone of the tested stable commit."""

import argparse
from pathlib import Path
import re
import subprocess


def prepare(root: Path, source: str, target: str) -> None:
    """Write only the compatibility layer, without committing or publishing."""
    root = root.resolve(strict=True)
    if root == Path(__file__).resolve().parents[2] or not (root / ".git").is_dir():
        raise ValueError("Use a separate disposable clone")

    def git(*args: str) -> str:
        """Read Git metadata for this isolated clone."""
        return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()

    for branch in (source, target):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", branch):
            raise ValueError("Expected a literal branch name")
        git("check-ref-format", "--branch", branch)
    if source == target or git("status", "--porcelain") or git("branch", "--show-current") != source:
        raise ValueError("Expected a clean clone on the legacy branch")
    revision = git("rev-parse", "HEAD")
    if revision != git("rev-parse", f"refs/heads/{target}"):
        raise ValueError("The bridge must start at the tested target commit")
    for name in ("requirements.txt", "requirements_vps.txt"):
        if not (root / "setup" / name).is_file():
            raise ValueError("Missing packaged requirements")
        with (root / name).open("x") as output:
            output.write(f"-r setup/{name}\n")
    # Installed 2.18.x controllers parse the literal without importing this module.
    version = re.search(r'^PBGUI_VERSION = "(v[0-9]+\.[0-9]+\.[0-9]+)"$',
                        (root / "backend/core/pbgui_purefunc.py").read_text(), re.MULTILINE)
    if not version:
        raise ValueError("Missing packaged PBGui release version")
    with (root / "pbgui_purefunc.py").open("x") as output:
        output.write(version.group(0) + "\n")
        output.write("from backend.core.pbgui_purefunc import load_ini, save_ini\n")
    for name in ("starter", "VPSMonitor", "cluster_ssh_setup"):
        domain = "cluster" if name == "cluster_ssh_setup" else "services"
        with (root / f"{name}.py").open("x") as output:
            output.write(f'import runpy\nif __name__ == "__main__":\n    runpy.run_module("backend.{domain}.{name}", run_name="__main__")\n')
    script = root / "setup/setup_systemd.sh"
    original = script.read_text()
    prefix = f'''#!/usr/bin/env bash
set -euo pipefail
# Compatibility with the previous master's already-loaded Update PBGui playbook.
migrate="${{PBGUI_MIGRATE_BRANCH:-0}}"
for arg in "$@"; do
  if [[ "$arg" == --preserve-state ]]; then migrate=1; fi
done
if [[ "$migrate" == 1 ]]; then
  here="$(cd -- "$(dirname -- "${{BASH_SOURCE[0]}}")" && pwd -P)"
  python3 -I -S "$here/upgrade/switch_branch.py" {source} {target} {revision}
  echo "changed=true"
  exec /bin/bash "$here/setup_systemd.sh" "$@"
fi
'''
    script.write_text(prefix + original)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("clone", type=Path)
    parser.add_argument("--source", default="main")
    parser.add_argument("--target", default="stable")
    args = parser.parse_args()
    prepare(args.clone, args.source, args.target)
