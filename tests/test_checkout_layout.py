"""Exercise the file contracts shared by different PBGui installations."""

from pathlib import Path
import shutil
import subprocess
import sys

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]


def test_old_controller_queries_use_packaged_implementations():
    """Pre-2.19 SSH snippets must work from the checkout with one copy of each class."""
    import credential_store
    import database_lock
    import db_maintenance
    import pb9_versions
    import pbcoindata_controller
    import pbcoindata_lifecycle
    from backend.credentials import credential_store as store
    from backend.database import database_lock as lock, db_maintenance as maintenance
    from backend.pb9 import pb9_versions as versions
    from backend.services import pbcoindata_controller as controller, pbcoindata_lifecycle as lifecycle

    assert credential_store.CredentialStore is store.CredentialStore
    assert pb9_versions.stored_selection is versions.stored_selection
    assert pbcoindata_controller.controller_metadata is controller.controller_metadata
    assert pbcoindata_lifecycle.lifecycle_decision is lifecycle.lifecycle_decision
    for name in ("acquire_database_lock", "recovery_record"):
        assert getattr(database_lock, name) is getattr(lock, name)
    for name in ("check_remote_capability", "remote_main", "probe", "OnlineCleanup", "request_cancel", "clear_cancel"):
        assert getattr(db_maintenance, name) is getattr(maintenance, name)


def test_package_roots_do_not_move_runtime_files():
    """No boot path may silently redirect settings, logs or credentials into backend."""
    from backend.core import logging_helpers
    from backend.vps import vps_manager_core
    from backend.vast import vast_jobs
    from pbgui_purefunc import PBGDIR, pbgui_ini_path, pbgui_auth_secrets_path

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


def test_recovery_compatibility_command_dispatches_without_touching_data(monkeypatch):
    """The documented CLI must run the actual recovery action and preserve exit status."""
    import runpy
    from backend.database import db_maintenance

    calls = []
    monkeypatch.setattr(sys, "argv", ["db_maintenance.py", "recover"])
    monkeypatch.setattr(db_maintenance, "main", lambda: calls.append(sys.argv[1]) or 7)
    with pytest.raises(SystemExit) as result:
        runpy.run_path(str(ROOT / "db_maintenance.py"), run_name="__main__")
    assert (result.value.code, calls) == (7, ["recover"])


def test_legacy_pb9_version_command_still_emits_json(tmp_path):
    """A controller started before checkout can still resolve the recommended pin."""
    import json

    pin = "a" * 40
    response = subprocess.run(
        [sys.executable, "-I", "-B", ROOT / "pb9_versions.py", "select", "--root", tmp_path, "--pin", pin],
        cwd=tmp_path, check=True, timeout=10, text=True, capture_output=True,
    )
    assert json.loads(response.stdout)["commit"] == pin


def test_previous_supervisor_can_finish_after_checkout():
    """Long-lived guard processes resolve these callbacks only when a rental ends."""
    from vast_calibration import finalize_calibration_result
    from vast_queue import CloudQueue, worker_step
    from vast_worker_capabilities import multi_day_guard
    from backend.vast import vast_calibration, vast_queue, vast_worker_capabilities

    assert finalize_calibration_result is vast_calibration.finalize_calibration_result
    assert CloudQueue is vast_queue.CloudQueue
    assert worker_step is vast_queue.worker_step
    assert multi_day_guard is vast_worker_capabilities.multi_day_guard
