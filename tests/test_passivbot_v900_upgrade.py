"""Release-target, native-upgrade and explicit migration boundaries with isolated data."""
from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from backend.core import passivbot_runtime
from backend.pb9 import pb9_config_helper as helper
from backend.pb9 import pb9_upgrade_guard as guard
from backend.core.master_update_lock import MasterUpdateBusyError, require_runtime_update_idle
from backend.vps.vps_manager_core import _runtime_profile_after_update
from backend.vps.vps_manager_service import VPSManagerService


@pytest.mark.parametrize('product,commit', [
    ('pb8', 'b3e2d0dca4147ae37dc38ffa28d271adf0707097'),
])
def test_final_v8_release_is_pinned(product, commit):
    """The v9 master can never become a normal v8 update target."""
    assert passivbot_runtime.release_commit(product) == commit


def test_update_status_uses_reviewed_pins_even_offline():
    """Wrong or unavailable upstream branch heads cannot advertise an un-installable target."""
    service = object.__new__(VPSManagerService)
    service._get_upstream_repository = lambda *_: pytest.fail('Pinned status read upstream heads')
    for product in ('pb8', 'pb9'):
        pin = passivbot_runtime.release_commit(product)
        assert service._build_cached_github_status(product, pin, current_branch='HEAD') == '✅'
        assert service._build_cached_github_status(product, 'a' * 40) == '❌ ' + pin[:7]


def test_bad_pin_does_not_break_unrelated_overview_cards(monkeypatch):
    """Missing packaging metadata produces a local warning instead of losing the host overview."""
    from backend.vps import vps_manager_service
    service = object.__new__(VPSManagerService)

    def missing(_product):
        """Simulate an incomplete deployment without reading actual runtime paths."""
        raise ValueError('invalid pin')

    monkeypatch.setattr(vps_manager_service, 'release_commit', missing)
    assert service._build_cached_github_status('pb9', 'a' * 40) == '⚠️ release target unavailable'


@pytest.mark.parametrize('modes,policy_change,allowed', [
    ({'long': 'panic', 'short': 'panic'}, False, True),
    ({'long': 'normal', 'short': 'normal'}, False, False),
    ({'long': 'tp_only', 'short': 'tp_only'}, True, False),
    ({'long': [], 'short': 'panic'}, False, False),
])
def test_upgrade_exception_cannot_change_policy_or_clear_protection(modes, policy_change, allowed):
    """The narrow emergency path cannot become a general write bypass."""
    from backend.core.master_update_lock import safe_pb9_mode_change
    before = {'live': {'modes': {'long': None, 'short': None}}, 'bot': {'global': {'value': 1}}}
    after = deepcopy(before)
    after['live']['modes'] = modes
    if policy_change:
        after['bot']['global']['value'] = 2
    assert safe_pb9_mode_change(before, after) is allowed


def test_snapshot_does_not_follow_live_config_symlinks(tmp_path):
    """Upgrade preflight cannot read a private file through a managed-config link."""
    root = tmp_path / 'pbgui'
    instance = root / 'data/run_v9/account'
    instance.mkdir(parents=True)
    outside = tmp_path / 'private.json'
    outside.write_text('private value')
    (instance / 'config.json').symlink_to(outside)
    with pytest.raises(OSError):
        guard.snapshot_configs(root)
    assert outside.read_text() == 'private value'


@pytest.mark.parametrize('name', ['@account', '+main', 'Konto_ä', 'บัญชี'])
def test_snapshot_accepts_the_store_name_contract(tmp_path, name):
    """Valid existing account names must not make every runtime update impossible."""
    root = tmp_path / 'pbgui'
    instance = root / 'data/run_v9' / name
    instance.mkdir(parents=True)
    (instance / 'config.json').write_bytes(b'{}')
    assert guard.snapshot_configs(root) == {name: b'{}'}


def test_pb8_update_owner_does_not_block_pb9_controls(tmp_path):
    """PB8 binary build ownership is separate from PB9 live-policy admission."""
    root = tmp_path / 'pbgui'
    root.mkdir()
    (tmp_path / '.pbgui-pb8-update-active').mkdir()
    require_runtime_update_idle(root)


def test_orphan_marker_without_owner_does_not_block_edits(tmp_path):
    """A dead handler's standalone marker cannot lock the Run page indefinitely."""
    from backend.core.master_update_lock import pb9_update_active
    root = tmp_path / 'pbgui'
    marker = root / 'data/locks/pb9-live-upgrade-active'
    marker.parent.mkdir(parents=True)
    marker.touch()
    assert pb9_update_active(root) is False


def test_expired_orphan_releases_admission_and_wakes_cluster(tmp_path, monkeypatch):
    """Recovery verifies the conservative lease/process check and wakes pending reconciliation."""
    import os
    import time
    from backend.core import master_update_lock as locks
    root = tmp_path / 'pbgui'
    marker = root / 'data/locks/pb9-live-upgrade-active'
    marker.parent.mkdir(parents=True)
    owner = tmp_path / '.pbgui-pb8-update-active'
    owner.mkdir()
    marker.touch()
    cluster = root / 'data/cluster'
    cluster.mkdir()
    monkeypatch.setattr(locks, '_pb8_update_process_active', lambda _root: False)
    assert locks.pb9_update_active(root) is True
    os.utime(owner, (time.time() - 15_000,) * 2)
    assert locks.pb9_update_active(root) is False
    assert not marker.exists() and not owner.exists()
    assert (cluster / 'sync_request').is_file()


def test_validator_timeout_reaps_child_and_closes_pipes(monkeypatch):
    """A timed-out validator cannot retain its process or pipe descriptors."""
    import subprocess
    import sys
    original = guard.subprocess.Popen
    children = []

    def spawn(*args, **kwargs):
        """Retain only this test's owned child for post-timeout assertions."""
        process = original(*args, **kwargs)
        children.append(process)
        return process

    monkeypatch.setattr(guard.subprocess, 'Popen', spawn)
    with pytest.raises(subprocess.TimeoutExpired):
        guard._run([sys.executable, '-c', 'import time; time.sleep(60)'], timeout=.1)
    assert children[0].poll() is not None
    assert children[0].stdin.closed and children[0].stdout.closed


def test_upgrade_rejection_preserves_live_source(tmp_path, monkeypatch):
    """A target-native rejection happens in staging and never changes the live bundle."""
    from backend.pb8 import pb8_wheels
    root = tmp_path / 'pbgui'
    instance = root / 'data/run_v9/account'
    instance.mkdir(parents=True)
    original = b'{"config_version":"v9.0.0","bot":{}}'
    (instance / 'config.json').write_bytes(original)
    bundle = tmp_path / 'bundle'
    bundle.mkdir()
    monkeypatch.setattr(pb8_wheels, 'verify_bundle', lambda *_a, **_kw: {'python_wheel': 'native.whl', 'source_fingerprint': 'a' * 64})
    monkeypatch.setattr(pb8_wheels, 'unpack_source', lambda *_: None)
    calls = []

    def run(argv, **kwargs):
        """Record isolated child ownership and reject this fixture's config."""
        calls.append((argv, kwargs))
        return json.dumps({'incompatible': ['account']}).encode() if '--validate' in argv else b''

    monkeypatch.setattr(guard, '_run', run)
    with pytest.raises(RuntimeError, match='account.*No bots were stopped'):
        guard.validate_target(root, bundle, tmp_path / 'source.tar', 'b' * 40, Path(helper.__file__))
    assert (instance / 'config.json').read_bytes() == original
    assert not (root / 'data/locks/pb9-runtime-invalid').exists()
    argv, kwargs = calls[-1]
    assert '-I' in argv and 'account' not in ' '.join(argv)
    assert json.loads(kwargs['payload'])['configs']['account']['config_version'] == 'v9.0.0'


@pytest.mark.parametrize('raw', [
    {'memory_span_minutes': True}, {'memory_span_minutes': 0},
    {'memory_span_minutes': float('inf')}, {'memory_span_minutes': 10**1000},
    {'acknowledge_realized_loss_gate_memory_change': 'true'},
    {'acknowledge_realized_loss_gate_memory_change': True}, {'unreviewed': 1},
])
def test_migration_choices_never_infer_or_coerce_acknowledgement(raw):
    """Risk decisions require typed explicit input before invoking native code."""
    with pytest.raises(helper._HelperError, match='invalid_request'):
        helper.migration_options(raw)


@pytest.mark.parametrize('version', ['v8.6.0', 'v9.0.0'])
def test_converter_receives_reviewed_memory_choice_and_retains_original(tmp_path, monkeypatch, version):
    """The same official preview supports v8 and pre-additive PB9 without persistence."""
    config = {'config_version': version, 'bot': {}}
    choices = {'memory_span_minutes': 43200, 'acknowledge_realized_loss_gate_memory_change': True}
    envelope = {'config': config, 'files': {}, 'migration_options': choices}
    before = deepcopy(envelope)
    seen = {}

    def migrate(source, **kwargs):
        """Capture the exact native policy decision, returning a canonical fixture."""
        seen.update(kwargs)
        return SimpleNamespace(config={'config_version': 'v9.0.0', 'bot': {}}, changes=[], warnings=[])

    monkeypatch.setattr(helper.importlib, 'import_module', lambda *_: SimpleNamespace(migrate=migrate))
    monkeypatch.setattr(helper, '_module_path', lambda *_: 'converter.py')
    result, _ = helper._migrate_v8(envelope, tmp_path, 'v9.0.0')
    assert result['status'] == 'ready'
    assert all(seen[key] == value for key, value in choices.items())
    assert result['report']['decisions'] == choices
    assert result['report']['requires_rebacktest'] and result['report']['requires_fresh_optimization']
    assert envelope == before


def test_upgrade_owner_blocks_writes_until_cleanup(tmp_path):
    """The updater's existing owner prevents a new bundle replacing the validated snapshot."""
    root = tmp_path / 'pbgui'
    root.mkdir()
    owner = root / 'data/locks/pb9-live-upgrade-active'
    owner.parent.mkdir(parents=True)
    owner.touch()
    (tmp_path / '.pbgui-pb8-update-active').mkdir()
    owner.touch()
    with pytest.raises(MasterUpdateBusyError):
        require_runtime_update_idle(root)
    owner.unlink()
    require_runtime_update_idle(root)


@pytest.mark.parametrize('profile,command,expected', [
    ('pb9', 'vps-update-pb8', 'pb8_pb9'),
    ('pb7_pb9', 'vps-update-pb8', 'pb7_pb8_pb9'),
    ('pb7_pb8', 'vps-update-pb9', 'pb7_pb8_pb9'),
])
def test_explicit_runtime_install_preserves_other_generations(profile, command, expected):
    """A successful installation must not discard a persisted PB9 selection."""
    assert _runtime_profile_after_update(profile, command) == expected


def test_pb9_validation_precedes_runtime_invalidation():
    """Both official and selected-branch updates must pass staged validation first."""
    root = Path(__file__).resolve().parents[1]
    prepared = yaml.safe_load((root / "playbooks" / 'tasks/pb8_live_wheels_prepare.yml').read_text())
    assert any(task.get('name') == 'Validate active PB9 live configs and preserve disabled instances' for task in prepared)
    staged = next(task for task in prepared if task.get('name') == 'Stage isolated PB9 upgrade validator')
    assert 'backend/services/native_live_process.py' in staged['loop']
    assert 'item | basename' in staged['copy']['dest']
    assert all((root / relative).is_file() for relative in staged['loop'])
    report = next(task for task in prepared if task.get('name') == 'Report preserved disabled PB9 instances')
    assert 'preserved_disabled_instances' in report['debug']['msg']
    for scope in ('master', 'vps'):
        tasks = yaml.safe_load((root / "playbooks" / f'{scope}-update-pb8.yml').read_text())[0]['tasks']
        prepared_index = next(i for i, item in enumerate(tasks) if item.get('include_tasks') == 'tasks/pb8_live_wheels_prepare.yml')
        mutations = [i for i, item in enumerate(tasks) if item.get('name', '').startswith('Mark ') and 'runtime unavailable' in item['name']]
        assert mutations and all(prepared_index < index for index in mutations)


@pytest.mark.parametrize('profile', sorted(passivbot_runtime.RUNTIME_PROFILES))
def test_setup_profile_selects_only_requested_generations(profile):
    """PB9-only first setup enables its runner without implicitly installing PB7/PB8."""
    from jinja2 import Environment, StrictUndefined
    root = Path(__file__).resolve().parents[1]
    variables = yaml.safe_load((root / "playbooks" / 'vps-setup.yml').read_text())[0]['vars']
    render = Environment(undefined=StrictUndefined)
    for product in ('pb7', 'pb8', 'pb9'):
        selected = render.from_string(variables['install_' + product]).render(runtime_profile=profile)
        assert (selected == 'True') is (product in profile.split('_'))


def test_saved_pre_additive_pb9_source_is_read_without_normalizing(tmp_path, monkeypatch):
    """Native source recovery snapshots bytes, keeping old values available to the converter."""
    from api import backtest_v9, pb9_migration
    monkeypatch.setattr(backtest_v9, 'PBGDIR', tmp_path)
    root = tmp_path / 'data/bt_v9'
    root.mkdir(parents=True)
    path = root / 'old.json'
    original = b'{"config_version":"v9.0.0","bot":{"global":{"strategy":{"trailing_martingale":{"entry":{"threshold_base_fraction":0.01}}}}}}'
    path.write_bytes(original)
    selection = {'source_type': 'config', 'source': 'old', 'source_generation': 'pb9',
                 'migration_options': {'memory_span_minutes': 10080}}
    bundle, fingerprint, name = pb9_migration.source_snapshot(selection)
    assert bundle['config']['bot']['global']['strategy']['trailing_martingale']['entry']['threshold_base_fraction'] == .01
    assert bundle['migration_options'] == selection['migration_options']
    assert fingerprint and name == 'old_v9'
    assert path.read_bytes() == original


def test_api_policy_writes_reject_an_active_upgrade_owner(tmp_path, monkeypatch):
    """Ordinary API edits stop before changing a validated live snapshot."""
    from api import v9_instances
    from fastapi import HTTPException

    pbgdir = tmp_path / 'pbgui'
    run = pbgdir / 'data/run_v9'
    run.mkdir(parents=True)
    marker = pbgdir / 'data/locks/pb9-live-upgrade-active'
    marker.parent.mkdir(parents=True)
    marker.touch()
    (tmp_path / '.pbgui-pb8-update-active').mkdir()
    marker.touch()
    monkeypatch.setattr(v9_instances, 'PBGDIR', pbgdir)
    with pytest.raises(HTTPException) as error:
        with v9_instances._run_lock():
            pytest.fail('API admitted a live write during upgrade')
    assert error.value.status_code == 409
