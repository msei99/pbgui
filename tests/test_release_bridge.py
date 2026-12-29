"""Offline checks of the Git handoff used by already-running PBGui updaters."""

import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest
import yaml

from setup.upgrade.prepare_bridge import LEGACY_TARGETS, prepare

ROOT = Path(__file__).resolve().parents[1]


def git(repo, *args):
    """Perform a Git operation only inside the temporary fixture."""
    return subprocess.check_output(
        ["git", "-c", "user.name=Fixture", "-c", "user.email=test@example.invalid", *args],
        cwd=repo, stderr=subprocess.PIPE, text=True,
    ).strip()


@pytest.fixture
def release(tmp_path, monkeypatch):
    """Model the old release, clean stable commit and its forwarding child."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    origin = tmp_path / "origin"
    clone = tmp_path / "pbgui"
    git(tmp_path, "init", "-b", "main", str(origin))
    (origin / ".gitignore").write_text("data/\npbgui.ini\n")
    (origin / "requirements.txt").write_text("# previous requirements\n")
    git(origin, "add", ".")
    git(origin, "commit", "-m", "previous")
    git(tmp_path, "clone", "--depth=1", "--single-branch", origin.as_uri(), str(clone))
    git(origin, "commit", "--allow-empty", "-m", "previous bridge")
    previous_bridge = git(origin, "rev-parse", "HEAD")
    git(origin, "switch", "-c", "stable", "HEAD^")
    (clone / "pbgui.ini").write_text("[main]\nrole=master\n")
    (clone / "data").mkdir()
    (clone / "data/test").write_text("untouched")
    shutil.copytree(ROOT / "setup/upgrade", origin / "setup/upgrade", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy2(ROOT / "setup/pbgui_legacy_streamlit.py", origin / "setup")
    shutil.copy2(ROOT / "setup/update.py", origin / "setup")
    (origin / "backend/core").mkdir(parents=True)
    for name in (*LEGACY_TARGETS, "backend/core/passivbot_runtime.py"):
        (origin / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / name, origin / name)
    (origin / "backend/core/pbgui_purefunc.py").write_text('PBGUI_VERSION = "v2.19.0"\n')
    (origin / "requirements.txt").rename(origin / "setup/requirements.txt")
    (origin / "setup/requirements_vps.txt").write_text("# vps\n")
    (origin / "setup/setup_systemd.sh").write_text('#!/bin/bash\nprintf "setup %s\\n" "$*"\n')
    git(origin, "add", "-A")
    git(origin, "commit", "-m", "stable")
    git(origin, "switch", "-C", "main")
    git(origin, "merge", "--no-ff", "--no-commit", "-s", "ours", previous_bridge)
    prepare(origin, "main", "stable")
    git(origin, "add", "-A")
    git(origin, "commit", "-m", "legacy migration")
    assert git(origin, "rev-parse", "HEAD^2") == previous_bridge
    git(clone, "fetch", "--no-tags", "origin", "+refs/heads/main:refs/remotes/origin/main")
    git(clone, "merge", "--ff-only", "--no-autostash", "--no-overwrite-ignore", "origin/main")
    return origin, clone


def reconcile(clone, *, vps=False):
    """Execute only the bridge and the fake systemd script."""
    args = ["--user", "fixture"] if vps else ["--preserve-state"]
    env = {"PATH": os.environ["PATH"], "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
    if vps:
        env["PBGUI_MIGRATE_BRANCH"] = "1"
    return subprocess.run([sys.executable, "-I", "setup/update.py", "systemd", *args], cwd=clone, env=env,
                          text=True, capture_output=True, timeout=15)


@pytest.mark.parametrize("args", [
    ["--preserve-state"], ["--user", "fixture"], ["--enable", "api", "--no-start"],
])
def test_legacy_play_retains_runtime_paths(release, args):
    """Old combined plays and version switches still need files after both systemd calls."""
    _, clone = release
    for _ in range(2):
        subprocess.run(["bash", "setup/setup_systemd.sh", *args], cwd=clone, check=True,
                       env={"PATH": os.environ["PATH"]}, timeout=15)
    assert git(clone, "branch", "--show-current") == "main"
    for product in ("pb7", "pb8", "pb9"):
        pin = f"{product}_ref.txt"
        assert (clone / pin).read_bytes() == (ROOT / "setup" / pin).read_bytes()
    for name in ("starter", "VPSMonitor", "PBRun", "cluster_ssh_setup", "pb7_guard",
                 "passivbot_install_paths", "master_update_lock", "pb8_live_stop",
                 "pb8_wheels", "pb_wheel_status"):
        script = clone / f"{name}.py"
        assert script.is_symlink() and script.is_file()
        assert script.resolve().is_relative_to(clone / "backend")
    assert "save_ini_section" in (clone / "pbgui_purefunc.py").read_text()
    subprocess.run([sys.executable, "-I", "-B", "pb7_guard.py", "--help"], cwd=clone,
                   check=True, capture_output=True, timeout=15)
    assert not git(clone, "status", "--porcelain")
    assert reconcile(clone).returncode == 0
    assert git(clone, "branch", "--show-current") == "stable"
    assert not any((clone / Path(path).name).is_symlink() for path in LEGACY_TARGETS)


@pytest.mark.parametrize("vps", [False, True])
def test_upgrade_and_next_update(release, vps):
    """A packaged master or VPS controller can safely leave main."""
    origin, clone = release
    assert 'PBGUI_VERSION = "v2.19.0"' in (clone / "pbgui_purefunc.py").read_text()
    result = reconcile(clone, vps=vps)
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("setup ") == 1
    assert git(clone, "branch", "--show-current") == "stable"
    assert git(clone, "rev-parse", "HEAD") == git(origin, "rev-parse", "stable")
    assert not (clone / "requirements.txt").exists()
    assert not git(clone, "status", "--porcelain")
    assert (clone / "pbgui.ini").read_text() == "[main]\nrole=master\n"
    assert (clone / "data/test").read_text() == "untouched"
    assert reconcile(clone, vps=vps).returncode == 0
    git(origin, "switch", "stable")
    git(origin, "commit", "--allow-empty", "-m", "next")
    git(clone, "fetch", "--no-tags", "origin")
    assert git(clone, "rev-parse", "--abbrev-ref", "@{upstream}") == "origin/stable"
    git(clone, "merge", "--ff-only", "origin/stable")
    assert git(clone, "rev-parse", "HEAD") == git(origin, "rev-parse", "stable")


@pytest.mark.parametrize("valid", [True, False])
def test_streamlit_log_checked_on_handoff(release, valid):
    """A genuine untracked log survives the handoff. A namesake blocks it."""
    _, clone = release
    log = clone / "nohup.out"
    content = "You can now view your Streamlit app in your browser.\nURL: http://localhost:8501" if valid else "unrelated"
    log.write_text(content)
    assert (reconcile(clone, vps=True).returncode == 0) is valid
    assert git(clone, "branch", "--show-current") == ("stable" if valid else "main")
    assert log.read_text() == content


@pytest.mark.parametrize("conflict", ["worktree", "staged", "untracked", "branch", "wrong-tip", "tracking"])
def test_migration_preserves_local_work(release, conflict):
    """A late local edit, private commit or conflicting branch cannot be lost."""
    _, clone = release
    if conflict == "branch":
        git(clone, "branch", "stable")
    elif conflict == "tracking":
        git(clone, "config", "branch.stable.remote", "personal")
    elif conflict == "wrong-tip":
        git(clone, "commit", "--allow-empty", "-m", "unpublished")
    else:
        (clone / ("private" if conflict == "untracked" else "pbgui_purefunc.py")).write_text("local edit")
        if conflict == "staged":
            git(clone, "add", "pbgui_purefunc.py")
    status = git(clone, "status", "--porcelain")
    refs = git(clone, "show-ref")
    assert reconcile(clone).returncode != 0
    assert git(clone, "show-ref") == refs
    assert git(clone, "status", "--porcelain") == status


@pytest.mark.parametrize("playbook", ["vps-update-pbgui", "vps-update-pb"])
def test_vps_requests_migration(playbook):
    """The remote controller explicitly opts into the handoff before SSH setup."""
    tasks = yaml.safe_load((ROOT / f"playbooks/{playbook}.yml").read_text())[0]["tasks"]
    task = next(t for t in tasks if t.get("register") == "systemd_reconcile_result")
    assert task["environment"]["PBGUI_MIGRATE_BRANCH"] == "1"
    assert task["notify"] == "restart pbgui"


@pytest.mark.parametrize("mode", ["pool", "run", "guard"])
def test_transient_vast_restart_uses_packaged_command(tmp_path, mode):
    """Only relocate this checkout's exact transient unit, preserving the mode and ID."""
    from setup.upgrade.vast_units import migrate

    root = tmp_path / "pbgui"
    runtime = tmp_path / "runtime"
    identifier = "a" * 32
    suffix = "pool" if mode == "pool" else f"{identifier}-{mode}"
    unit = f"pbgui-vast-{suffix}.service"
    args = "" if mode == "pool" else f" {mode} {identifier}"
    script = "vast_pool.py" if mode == "pool" else "vast_job_runner.py"
    target = root / "backend/vast" / script
    target.parent.mkdir(parents=True)
    target.touch()
    status = (f"Id={unit}\nTransient=yes\nWorkingDirectory={root}\n"
              f"ExecStart={{ path=/venv/python ; argv[]=/venv/python {root}/{script}{args} ; ignore_errors=no ; }}")
    for wrong in (status.replace("yes", "no"), status.replace("WorkingDirectory=", "WorkingDirectory=/else"),
                  status.replace("ignore_errors", "} { ignore_errors"), status.replace(script, "other.py")):
        assert not migrate(root, runtime, wrong)
    assert not runtime.exists()
    assert migrate(root, runtime, status)
    override = runtime / "systemd/user" / (unit + ".d") / "50-pbgui-v219.conf"
    assert override.read_text() == f"[Service]\nExecStart=\nExecStart=/venv/python {target}{args}\n"
    assert not migrate(root, runtime, status.replace(f"{root}/{script}", str(target)))
