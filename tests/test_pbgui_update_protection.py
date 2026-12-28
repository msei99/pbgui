"""Exercise the shipped checkout tasks against disposable, offline Git repositories."""

import os
import shutil
from pathlib import Path
import subprocess
import sys

import pytest

from setup.pbgui_legacy_streamlit import is_legacy_streamlit_file


_LAUNCHER = b'''#!/usr/bin/env bash
set -euo pipefail

STREAMLIT_SCRIPT="pbgui.py"

# Function to check if Streamlit is running
is_streamlit_running() {
    pgrep -f "streamlit run $STREAMLIT_SCRIPT" > /dev/null 2>&1
}

# Change directory to where your app is located
cd "/home/fixture/pbgui"

# Activate the virtual environment
source "/home/fixture/venv_pbgui/bin/activate"

# Check if Streamlit is already running
if is_streamlit_running; then
    echo "[INFO] Streamlit is already running. Skipping start."
else
    echo "[INFO] Streamlit is not running. Starting streamlit..."
    nohup streamlit run "$STREAMLIT_SCRIPT" &
    echo "[INFO] Streamlit started."
fi
'''
_LOG = (b"\n  \x1b[34mYou can now view your Streamlit app in your browser.\x1b[0m\n\n"
        b"  Local URL: http://localhost:8501\n")


@pytest.mark.parametrize("name,content", [
    ("start_streamlit.sh", _LAUNCHER),
    ("streamlit.log", _LOG),
    ("nohup.out", b"nohup: ignoring input\n" + _LOG),
])
def test_streamlit_detection_rejects_unrelated_or_linked_files(tmp_path, name, content):
    """Recognise generated files but refuse custom content, links and other names."""
    path = tmp_path / name
    path.write_bytes(content)
    assert is_legacy_streamlit_file(path)
    path.write_bytes(_LAUNCHER + b"echo custom\n" if name.endswith(".sh") else b"unrelated\n" + content)
    assert not is_legacy_streamlit_file(path)
    path.unlink()
    other = tmp_path / "test-req.txt"
    other.write_bytes(content)
    assert not is_legacy_streamlit_file(other)
    path.symlink_to(other)
    assert not is_legacy_streamlit_file(path)
    path.unlink()
    path.hardlink_to(other)
    assert not is_legacy_streamlit_file(path)


@pytest.mark.parametrize("operation", ["update", "switch"])
def test_checkout_preserves_local_work(tmp_path, operation):
    """Refuse local edits and commits, then allow a clean update or explicit rollback."""
    executable = Path(sys.executable).with_name("ansible-playbook")
    if not executable.exists():
        pytest.skip("ansible-playbook unavailable")
    env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
               ANSIBLE_LOCAL_TEMP=str(tmp_path / "ansible"), ANSIBLE_CONFIG=str(tmp_path / "ansible.cfg"),
               ANSIBLE_REMOTE_TEMP=str(tmp_path / "remote"), GIT_ALLOW_PROTOCOL="file")
    repo = tmp_path / "checkout"
    origin = tmp_path / "origin"
    origin.mkdir()

    def git(directory, *args):
        """Run Git only in the isolated checkout or its local source."""
        return subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=test@example.invalid",
                               *args], cwd=directory, env=env, check=True,
                              capture_output=True, text=True).stdout.strip()

    git(origin, "init", "-b", "main")
    for version in ("first", "second"):
        if version == "second":
            (origin / ".gitignore").write_bytes(Path(".gitignore").read_bytes())
            git(origin, "add", "--force", ".gitignore")
            # Supply a complete target for the isolated pre-merge updater.
            from setup.update import required_paths
            for name in required_paths():
                (origin / name).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(name, origin / name)
            git(origin, "add", "setup", "backend", "master")
        (origin / "code").write_text(version)
        git(origin, "add", "code")
        git(origin, "commit", "-m", version)
        if version == "first":
            first = git(origin, "rev-parse", "HEAD")
            git(tmp_path, "clone", str(origin), str(repo))
    git(repo, "fetch", "origin", "main:refs/remotes/pbgui-selected/main")
    if operation == "switch":
        git(repo, "merge", "--ff-only", "refs/remotes/pbgui-selected/main")
    original = git(repo, "rev-parse", "HEAD")
    tasks = Path("setup", f"pbgui_{operation}_checkout.yml").resolve()
    play = tmp_path / "playbooks" / "fixture.yml"
    play.parent.mkdir()
    (tmp_path / "setup").symlink_to(tasks.parent, target_is_directory=True)
    play.write_text(f"""- hosts: localhost
  connection: local
  gather_facts: false
  vars:
    ansible_python_interpreter: "{sys.executable}"
    checkout_dir: "{repo}"
    update_branch: main
    update_refspec: "+refs/heads/main:refs/remotes/origin/main"
    target_branch: main
    target_commit: "{first}"
  tasks:
    - import_tasks: "{tasks}"
  handlers:
    - name: restart pbgui
      debug: msg=fixture
""")

    def run(success=False):
        """Run only the checkout tasks, never real service handlers."""
        result = subprocess.run([str(executable), "-i", "localhost,", str(play)], cwd=tmp_path,
                                env=env, capture_output=True, text=True, timeout=60)
        assert (result.returncode == 0) == success, result.stdout + result.stderr
        return result.stdout

    code = repo / "code"
    pristine = code.read_bytes()
    # Cluster Sync can materialize these in the checkout on a PB8/PB9-only VPS.
    runtime_files = [repo / "api-keys.json", repo / ".api-keys.json.pbgui-merge.lock"]
    for path in runtime_files:
        path.write_text("fixture")
    if operation == "update":
        # Simulate a deployed version that still lacks both ignore rules.
        assert set(git(repo, "status", "--porcelain").splitlines()) == {"?? " + path.name for path in runtime_files}
        runtime_files[0].unlink()
        runtime_files[0].symlink_to(code)
        assert "PBGui update or branch switch blocked" in run()
        runtime_files[0].unlink()
        runtime_files[0].write_text("fixture")
        git(repo, "add", "api-keys.json")
        assert "PBGui update or branch switch blocked" in run()
        git(repo, "restore", "--staged", "api-keys.json")
    legacy = {"start_streamlit.sh": _LAUNCHER, "streamlit.log": _LOG, "nohup.out": _LOG}
    for filename, content in legacy.items():
        (repo / filename).write_bytes(content)
    if operation == "update":
        script = repo / "start_streamlit.sh"
        script.write_bytes(_LAUNCHER + b"echo custom\n")
        assert "PBGui update or branch switch blocked" in run()
        script.write_bytes(_LAUNCHER)
    for kind in ("untracked", "modified", "staged"):
        path = repo / "test-req.txt" if kind == "untracked" else code
        path.write_text("unsaved")
        if kind == "staged":
            git(repo, "add", "code")
        before = git(repo, "status", "--porcelain")
        assert "PBGui update or branch switch blocked" in run()
        assert path.read_text() == "unsaved"
        assert git(repo, "status", "--porcelain") == before
        assert git(repo, "rev-parse", "HEAD") == original
        if kind == "untracked":
            path.unlink()
        elif kind == "modified":
            code.write_bytes(pristine)
    git(repo, "commit", "-m", "unpublished")
    local = git(repo, "rev-parse", "HEAD")
    run()
    assert git(repo, "rev-parse", "HEAD") == local
    git(repo, "branch", "-m", "preserved")
    git(repo, "checkout", "-b", "main", original)
    run(success=True)
    assert all(path.read_text() == "fixture" for path in runtime_files)
    assert all((repo / filename).read_bytes() == content for filename, content in legacy.items())
    if operation == "update":
        assert set(git(repo, "status", "--porcelain").splitlines()) == {"?? " + name for name in legacy}
        assert git(repo, "check-ignore", "api-keys.json", ".api-keys.json.pbgui-merge.lock",
                   "other/api-keys.json", "other/.api-keys.json.pbgui-merge.lock").splitlines() == [
            path.name for path in runtime_files
        ]
    assert code.read_text() == ("first" if operation == "switch" else "second")
    assert git(repo, "rev-parse", "preserved") == local
