"""Exercise the file contracts shared by different PBGui installations."""

from pathlib import Path
import shutil
import subprocess
import sys

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]


def test_checkout_has_only_public_entry_files():
    """No Python launches, playbooks or package manifests belong in the root."""
    assert (ROOT / 'install.sh').is_file()
    assert (ROOT / 'README.md').is_file()
    if (ROOT / ".git").exists():
        tracked = subprocess.check_output(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
            cwd=ROOT, text=True,
        )
        files = {name for name in tracked.split("\0") if name and "/" not in name and (ROOT / name).is_file()}
        assert files <= {"install.sh", "README.md", "LICENSE", ".gitignore", ".gitattributes"}


def test_package_roots_do_not_move_runtime_files():
    """No boot path may silently redirect settings, logs or credentials into backend."""
    from backend.core import logging_helpers
    from backend.vps import vps_manager_core
    from backend.vast import vast_jobs
    from backend.core.pbgui_purefunc import PBGDIR, pbgui_ini_path, pbgui_auth_secrets_path

    assert ROOT == PBGDIR == logging_helpers.PBGDIR == vps_manager_core.PBGDIR == vast_jobs.PROJECT
    assert pbgui_ini_path() == ROOT / "pbgui.ini"
    assert pbgui_auth_secrets_path() == ROOT / "data/auth/secrets.toml"


@pytest.mark.parametrize("relative", [
    "backend/market/tradfi_sync.py", "backend/market/hyperliquid_best_1m.py",
    "backend/market/reprocess_tradfi_splits.py", "backend/services/task_worker.py",
    "backend/vast/vast_pool.py",
])
def test_upgrade_barrier_recognises_only_own_processes(tmp_path, relative):
    """Both source layouts must fence credential migration during version changes."""
    from backend.credentials.credential_process_registry import _service_for_process, RELEVANT_PROCESS_SCRIPTS

    script = tmp_path / relative
    script.parent.mkdir(parents=True)
    script.touch()
    expected = RELEVANT_PROCESS_SCRIPTS[script.name]
    for path in (script, tmp_path / script.name):
        assert _service_for_process(tmp_path, ["python", str(path)]) == expected
        assert not _service_for_process(tmp_path, ["python", str(tmp_path / "other" / path.name)])
    command = ["python", "-m", relative[:-3].replace("/", ".")]
    assert _service_for_process(tmp_path, command, cwd=tmp_path) == expected
    assert not _service_for_process(tmp_path, command, cwd=tmp_path / "other")


def test_cloud_optimizer_uses_only_staged_files(tmp_path):
    """The worker image does not contain a checkout or any backend package."""
    from setup.vast_gpu_benchmark.build_worker_context import prepare

    context = prepare("pb9", tmp_path / "worker")
    subprocess.run([sys.executable, "-I", "-S", "-c", """
import sys
sys.path.insert(0, sys.argv[1])
from optimize_cli import optimizer_argv
assert optimizer_argv('cli', 'config', {'scenarios': ['train']}, runtime='v9') == [
    'cli', 'config', '--scenarios', 'train']
""", str(context)], cwd=tmp_path, check=True, timeout=15)


def test_staged_upgrade_validator_has_flat_dependencies(tmp_path):
    """The playbook copies individually named sources into a single staging directory."""
    tasks = yaml.safe_load((ROOT / "playbooks/tasks/pb8_live_wheels_prepare.yml").read_text())
    stage = next(task for task in tasks if task.get("name") == "Stage isolated PB9 upgrade validator")
    for relative in stage["loop"]:
        target = tmp_path / Path(relative).name
        assert not target.exists()
        shutil.copy2(ROOT / relative, target)
    subprocess.run([sys.executable, "-I", "-c", """
import sys
sys.path.insert(0, sys.argv[1])
import pb9_upgrade_guard, pb9_config_helper
from native_live_process import config_is_referenced
from master_update_lock import safe_pb9_mode_change
from file_lock import advisory_file_lock
from pb8_wheels import unpack_source, verify_bundle
""", str(tmp_path)], cwd=tmp_path, check=True, timeout=15)


def test_local_web_installer_delegates_without_changing_arguments(tmp_path):
    """The local shortcut locates the canonical installer even from a different cwd."""
    checkout = tmp_path / "example checkout"
    (checkout / "setup").mkdir(parents=True)
    shutil.copy2(ROOT / "install.sh", checkout)
    (checkout / "setup/master_installer.sh").write_text('printf "%s\\n" "$@"\n')
    result = subprocess.run([checkout / "install.sh", "--cli", "one argument"], cwd=tmp_path,
                            capture_output=True, text=True, check=True, timeout=5)
    assert result.stdout.splitlines() == ["--cli", "one argument"]


def test_recovery_cli_uses_checkout_root(monkeypatch, tmp_path):
    """Exercise recovery on a temporary tree, never on the working checkout."""
    from backend.database import db_maintenance

    calls = []
    monkeypatch.setattr(db_maintenance, "__file__", str(tmp_path / "backend/database/db_maintenance.py"))
    monkeypatch.setattr(sys, "argv", ["db_maintenance.py", "recover"])
    monkeypatch.setattr(db_maintenance, "recover", lambda root: calls.append(root) or {"recovered": False})
    assert db_maintenance.main() == 0
    assert calls == [tmp_path]


def test_legacy_pb9_version_command_still_emits_json(tmp_path):
    """A controller started before checkout can still resolve the recommended pin."""
    import json

    pin = "a" * 40
    response = subprocess.run(
        [sys.executable, "-I", "-B", ROOT / "backend/pb9/pb9_versions.py", "select", "--root", tmp_path, "--pin", pin],
        cwd=tmp_path, check=True, timeout=10, text=True, capture_output=True,
    )
    assert json.loads(response.stdout)["commit"] == pin
