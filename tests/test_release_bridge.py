"""Offline checks of the Git handoff used by already-running PBGui updaters."""

import os
from pathlib import Path
import shutil
import subprocess

import pytest
import yaml

from setup.upgrade.prepare_bridge import prepare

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
    (clone / "pbgui.ini").write_text("[main]\nrole=master\n")
    (clone / "data").mkdir()
    (clone / "data/test").write_text("untouched")
    shutil.copytree(ROOT / "setup/upgrade", origin / "setup/upgrade", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy2(ROOT / "setup/pbgui_legacy_streamlit.py", origin / "setup")
    (origin / "backend/core").mkdir(parents=True)
    (origin / "backend/core/pbgui_purefunc.py").write_text('PBGUI_VERSION = "v2.19.0"\n')
    (origin / "requirements.txt").rename(origin / "setup/requirements.txt")
    (origin / "setup/requirements_vps.txt").write_text("# vps\n")
    (origin / "setup/setup_systemd.sh").write_text('#!/bin/bash\nprintf "setup %s\\n" "$*"\n')
    git(origin, "add", "-A")
    git(origin, "commit", "-m", "stable")
    git(origin, "branch", "stable")
    prepare(origin, "main", "stable")
    git(origin, "add", "-A")
    git(origin, "commit", "-m", "legacy migration")
    git(clone, "fetch", "--no-tags", "origin", "+refs/heads/main:refs/remotes/origin/main")
    git(clone, "merge", "--ff-only", "--no-autostash", "--no-overwrite-ignore", "origin/main")
    return origin, clone


def reconcile(clone, *, vps=False):
    """Execute only the bridge and the fake systemd script."""
    args = ["--user", "fixture"] if vps else ["--preserve-state"]
    env = {"PATH": os.environ["PATH"], "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
    if vps:
        env["PBGUI_MIGRATE_BRANCH"] = "1"
    return subprocess.run(["bash", "setup/setup_systemd.sh", *args], cwd=clone, env=env,
                          text=True, capture_output=True, timeout=15)


@pytest.mark.parametrize("vps", [False, True])
def test_upgrade_and_next_update(release, vps):
    """The old master and a new controller on an old VPS both leave main."""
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
        (clone / ("private" if conflict == "untracked" else "starter.py")).write_text("local edit")
        if conflict == "staged":
            git(clone, "add", "starter.py")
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
