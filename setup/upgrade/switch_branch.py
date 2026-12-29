"""Enter the exact stable commit shipped as the bridge's first parent."""

from pathlib import Path
import re
import subprocess
import sys


def switch(root: Path, source: str, target: str, revision: str) -> None:
    """Change branches only after verifying the source, destination and worktree."""
    def git(*args: str) -> str:
        """Capture Git results without exposing checkout paths or remote URLs."""
        result = subprocess.run(["git", *args], cwd=root, capture_output=True, text=True, timeout=60)
        if result.returncode:
            raise RuntimeError(f"Migration blocked during git {args[0]}. Check your checkout and local branches.")
        return result.stdout.strip()

    for branch in (source, target):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", branch):
            raise ValueError("Invalid migration branch")
        git("check-ref-format", "--branch", branch)
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or source == target:
        raise ValueError("Invalid migration destination")
    if Path(git("rev-parse", "--show-toplevel")).resolve() != root:
        raise RuntimeError("Unexpected PBGui checkout")
    if git("branch", "--show-current") == target and git("rev-parse", "HEAD") == revision:
        return
    if (git("branch", "--show-current") != source or
            git("rev-parse", "HEAD") != git("rev-parse", f"refs/remotes/origin/{source}") or
            git("rev-parse", "HEAD^1") != revision):
        raise RuntimeError("Unexpected migration source. Check the local PBGui branch.")
    status = git("status", "--porcelain=v1", "-z", "--untracked-files=normal", "--ignore-submodules=none")
    if status:
        # Recheck the same exact untracked artefacts accepted by the controller.
        # Do not ignore arbitrary files, tracked edits, links or directories.
        from runpy import run_path
        entries = set(status.rstrip("\0").split("\0"))
        if entries - {"?? start_streamlit.sh", "?? streamlit.log", "?? nohup.out"}:
            raise RuntimeError("PBGui migration blocked by local changes.")
        legacy = run_path(str(root / "setup/pbgui_legacy_streamlit.py"))["is_legacy_streamlit_file"]
        if not all(legacy(root / item[3:]) for item in entries):
            raise RuntimeError("PBGui migration blocked by local changes.")
    existing = git("for-each-ref", "--format=%(objectname)", f"refs/heads/{target}")
    if existing and existing != revision:
        git("merge-base", "--is-ancestor", existing, revision)
    # Single-branch clones otherwise keep fetching only the old branch.
    # Preserve other refspecs. The existing updater already fetched the new
    # objects through the bridge, so the handoff needs no second network call.
    fetch_specs = git("config", "--get-all", "remote.origin.fetch").splitlines()
    target_ref = f"refs/heads/{target}"
    target_spec = f"{target_ref}:refs/remotes/origin/{target}"
    branch_config = set(git("config", "--local", "--name-only", "--list").splitlines())
    tracking = {f"branch.{target}.remote": "origin", f"branch.{target}.merge": target_ref}
    for key, value in tracking.items():
        if key in branch_config and git("config", "--local", "--get-all", key) != value:
            raise RuntimeError("PBGui migration blocked by custom branch tracking.")
    if not {target_spec, "refs/heads/*:refs/remotes/origin/*"}.intersection(
        spec.removeprefix("+") for spec in fetch_specs
    ):
        git("remote", "set-branches", "--add", "origin", target)
    for key, value in tracking.items():
        if key not in branch_config:
            git("config", "--local", key, value)
    args = ["--no-track", "-B" if existing else "-b", target, revision]
    git("checkout", "--no-overwrite-ignore", *args)
    if git("rev-parse", "HEAD") != revision or git("branch", "--show-current") != target:
        raise RuntimeError("Could not verify the migrated PBGui branch.")


if __name__ == "__main__":
    switch(Path(__file__).resolve().parents[2], *sys.argv[1:])
