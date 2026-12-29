"""Stable PBGui update interface. Keep 'apply' independent of site packages."""

from __future__ import annotations

import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ('001_cluster_commands',)
REQUIREMENTS = {"master": "setup/requirements.txt", "slave": "setup/requirements_vps.txt"}
SHELL = {
    "systemd": "setup/setup_systemd.sh",
    "service": "setup/vps_service_control.sh",
    "stop-api": "setup/stop_legacy_api.sh",
}
PYTHON = {
    "cluster": "backend/cluster/cluster_ssh_setup.py",
    "pb7-guard": "backend/pb7/pb7_guard.py",
    "starter": "backend/services/starter.py",
}
PENDING = "refs/pbgui/pending"


def git(*args: str) -> str:
    """Run a local Git command and keep potentially private output out of task logs."""
    result = subprocess.run(["git", *args], capture_output=True, timeout=120)
    if result.returncode:
        raise SystemExit(f"PBGui {args[0]} failed. Check the local branch and working tree.")
    return os.fsdecode(result.stdout).rstrip("\n")


def required_paths() -> set[str]:
    """List direct launch dependencies for this release only."""
    required = {*REQUIREMENTS.values(), *SHELL.values(), *PYTHON.values(),
                "setup/update.py", "setup/upgrade/migrate.py", "backend/core/pbgui_purefunc.py",
                "backend/services/PBApiServer.py", "master/vps_monitor_client.py"}
    required.update(f"setup/migrations/{name}.py" for name in MIGRATIONS)
    required.update({"backend/core/file_lock.py", "backend/core/secure_files.py",
                     "backend/cluster/cluster_sync_forced_command.sh", "setup/__init__.py"})
    return required


def preflight(target: str) -> None:
    """Validate the target layout and migration syntax before changing any tracked file."""
    required = required_paths()
    tree = git("ls-tree", "-r", "-z", target, "--", *sorted(required))
    files = {line.split("\t", 1)[1] for line in tree.split("\0")
             if line.startswith(("100644 blob ", "100755 blob "))}
    if required != files:
        raise SystemExit("Incomplete PBGui target. Missing a required file or found an unsafe link.")
    for path in sorted(files):
        if path.startswith("setup/") and path.endswith(".py"):
            compile(git("cat-file", "blob", target + ":" + path), path, "exec")
    if git("ls-tree", target, "--", "data", "pbgui.ini", "api-keys.json"):
        raise SystemExit("PBGui update cannot replace local runtime data.")


def apply(branch: str, source: str, target: str) -> None:
    """Fast-forward to exactly the checked revision and retain a code recovery point."""
    if not all(re.fullmatch("[0-9a-f]{40}", value) for value in (source, target)):
        raise SystemExit("Invalid PBGui revision.")
    preflight(target)
    if (git("branch", "--show-current") != branch or git("rev-parse", "HEAD") != source
            or git("rev-parse", "refs/remotes/origin/" + branch) != target):
        raise SystemExit("PBGui branch or revision changed during preflight.")
    # The controller has just verified any exceptional legacy files by type/content.
    legacy = {"?? " + name for name in ("api-keys.json", ".api-keys.json.pbgui-merge.lock",
                                       "start_streamlit.sh", "streamlit.log", "nohup.out")}
    status = git("status", "--porcelain", "--untracked-files=normal", "--ignore-submodules=none")
    if set(status.splitlines()) - legacy:
        raise SystemExit("PBGui update blocked by local changes.")
    pending = git("for-each-ref", "--format=%(objectname)", PENDING)
    if source != target:
        git("merge-base", "--is-ancestor", source, target)
        if not pending:
            git("update-ref", "refs/pbgui/previous", source)
        git("update-ref", PENDING, target)
        git("merge", "--ff-only", "--no-autostash", "--no-overwrite-ignore", target)
    if git("rev-parse", "HEAD") != target:
        raise SystemExit("PBGui checkout could not be verified.")
    # Retry the service handoff even after a previous pip or migration failure.
    if source != target or pending:
        sys.stdout.write((target if source != target else pending) + "\n")


def main(action: str, *args: str) -> None:
    """Dispatch only the stable operations used by already-loaded playbooks."""
    if action == "apply":
        apply(*args)
        return
    os.chdir(ROOT)
    sys.path.insert(0, str(ROOT))
    if action in SHELL:
        if action == "systemd" and "--preserve-state" in args:
            # A packaged master can finish its entire play on stable. Legacy
            # masters invoke setup_systemd.sh directly with the same argument.
            os.environ["PBGUI_MIGRATE_BRANCH"] = "1"
        os.execv("/bin/bash", ["/bin/bash", str(ROOT / SHELL[action]), *args])
    elif action in PYTHON:
        os.execv(sys.executable, [sys.executable, "-I", str(ROOT / PYTHON[action]), *args])
    elif action == "requirements" and len(args) == 1 and args[0] in REQUIREMENTS:
        os.execv(sys.executable, [sys.executable, "-I", "-m", "pip", "install", "--upgrade", "pip",
                                  "-r", str(ROOT / REQUIREMENTS[args[0]])])
    elif action == "migrate" and not args:
        from setup.upgrade.migrate import migrate
        migrate(ROOT, MIGRATIONS)
    elif action == "master-role" and not args:
        from backend.core.pbgui_purefunc import load_ini, save_ini
        if not load_ini("main", "role").strip():
            save_ini("main", "role", "master")
            sys.stdout.write("changed=true\n")
    elif action == "monitor-ready" and not args:
        from master.vps_monitor_client import VPSMonitorRPCClient
        VPSMonitorRPCClient(timeout=1).call("hello")
    elif action == "finish" and len(args) == 1 and re.fullmatch("[0-9a-f]{40}", args[0]):
        # Compare-and-delete, so a late handler cannot acknowledge a newer update.
        git("update-ref", "-d", PENDING, args[0])
    else:
        raise SystemExit("Invalid PBGui update operation.")


if __name__ == "__main__":
    main(*sys.argv[1:])
