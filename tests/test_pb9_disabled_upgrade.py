"""Runtime upgrades retain disabled incompatible instances without admitting them to execution."""
import json
from pathlib import Path

import psutil
import pytest

from backend.services import native_live_process
from backend.pb8 import pb8_wheels
from backend.pb9 import pb9_upgrade_guard as guard
from backend.pb9.pb9_config_helper import incompatible_pb9_layout


@pytest.fixture
def upgrade(tmp_path, monkeypatch):
    """Use only isolated instance bytes and mocked target binaries/process inspection."""
    root = tmp_path / 'pbgui'
    instance = root / 'data/run_v9/account'
    instance.mkdir(parents=True)
    (instance / 'config.json').write_text(json.dumps({
        'config_version': 'v9.0.0', 'bot': {'global': {'hsl': {'enabled': True}}}}))
    (instance / 'pbgui.json').write_text(json.dumps({'runtime': 'pb9', 'enabled_on': 'disabled', 'version': 11}))
    (instance / 'passivbot_err.log').write_text('retained fixture diagnostic\n')
    (instance / 'running_version.txt').write_text('8')
    monkeypatch.setattr(pb8_wheels, 'verify_bundle', lambda *a, **kw: {
        'python_wheel': 'native.whl', 'source_fingerprint': 'a' * 64})
    monkeypatch.setattr(pb8_wheels, 'unpack_source', lambda *a: None)
    monkeypatch.setattr(native_live_process, 'config_is_referenced', lambda path: False)
    calls = []

    def run(argv, **kwargs):
        """Reject any active legacy fixture, without executing pip, a bot or a validator."""
        calls.append((argv, kwargs))
        if '--validate' in argv:
            configs = json.loads(kwargs['payload'])['configs']
            return json.dumps({'incompatible': [name for name, value in configs.items()
                                                if incompatible_pb9_layout(value)]}).encode()
        return b''

    monkeypatch.setattr(guard, '_run', run)
    return root, instance, calls


def validate(root, preserved):
    """Invoke the production guard with synthetic paths and explicitly owned report storage."""
    return guard.validate_target(root, root / 'bundle', root / 'source.tar', 'a' * 40,
                                 Path(guard.__file__), preserved_disabled=preserved)


@pytest.mark.parametrize('raw', [None, b'not JSON', b'{"config_version":"older"}'])
def test_disabled_stopped_instance_never_blocks_or_changes(upgrade, raw):
    """Inactive sources, including unsupported JSON, survive byte-for-byte and do not need old helpers."""
    root, instance, calls = upgrade
    if raw is not None:
        (instance / 'config.json').write_bytes(raw)
    before = {p.name: p.read_bytes() for p in instance.iterdir()}
    preserved = []
    assert validate(root, preserved) == 0
    assert preserved == ['account']
    assert calls == []
    assert {p.name: p.read_bytes() for p in instance.iterdir()} == before


@pytest.mark.parametrize('sidecar', [None, b'not JSON', b'{}',
    b'{"runtime":"pb9","enabled_on":"disabled","version":true}',
    b'{"runtime":"pb8","enabled_on":"disabled","version":1}',
    b'{"runtime":"pb9","enabled_on":"host","version":1}',
    b'{"runtime":"pb9","enabled_on":"other-host","version":1}'])
def test_unknown_or_enabled_assignments_keep_native_validation(upgrade, sidecar):
    """Only a trustworthy explicitly disabled sidecar can exempt an old config."""
    root, instance, calls = upgrade
    path = instance / 'pbgui.json'
    if sidecar is None:
        path.unlink()
    else:
        path.write_bytes(sidecar)
    preserved = []
    with pytest.raises(RuntimeError, match='account.*Their saved configs are kept.*No bots were stopped'):
        validate(root, preserved)
    assert preserved == []
    assert any('--validate' in argv for argv, _ in calls)
    assert (instance / 'config.json').exists()


def test_disabled_but_running_instance_stays_protected(upgrade, monkeypatch):
    """A stale disabled assignment cannot bypass compatibility for a still-running process."""
    root, instance, _ = upgrade
    monkeypatch.setattr(native_live_process, 'config_is_referenced', lambda path: True)
    with pytest.raises(RuntimeError, match='active or unverified incompatible live configs: account'):
        validate(root, [])
    assert (instance / 'config.json').exists()


@pytest.mark.parametrize('compatible', [False, True])
@pytest.mark.parametrize('failure', [psutil.AccessDenied(123), RuntimeError('PRIVATE path in symlink loop')])
def test_unreadable_process_metadata_does_not_certify_stopped(upgrade, monkeypatch, compatible, failure):
    """Uncertainty requires native acceptance, without regressing previously compatible updates."""
    root, instance, calls = upgrade
    if compatible:
        (instance / 'config.json').write_text('{"config_version":"v9.0.0","bot":{}}')

    def denied(path):
        """Model inaccessible process ownership without inspecting the real machine."""
        raise failure

    monkeypatch.setattr(native_live_process, 'config_is_referenced', denied)
    preserved = []
    if compatible:
        assert validate(root, preserved) == 1
    else:
        with pytest.raises(RuntimeError, match='unverified incompatible live configs: account') as caught:
            validate(root, preserved)
        assert 'PRIVATE' not in str(caught.value)
    assert preserved == []
    assert any('--validate' in argv for argv, _ in calls)


@pytest.mark.parametrize('change', ['enable', 'new_process', 'config'])
def test_exemptions_are_rechecked_before_update_admission(upgrade, monkeypatch, change):
    """A later enable, launch or source edit cannot cross the disabled-instance exemption."""
    root, instance, calls = upgrade
    original = guard.snapshot_configs
    snapshots = []

    def snapshot(*args, **kwargs):
        """Change the fixture between initial classification and final source verification."""
        if snapshots:
            if change == 'enable':
                (instance / 'pbgui.json').write_text(json.dumps({'runtime': 'pb9', 'enabled_on': 'host', 'version': 12}))
            elif change == 'new_process':
                monkeypatch.setattr(native_live_process, 'config_is_referenced', lambda path: True)
            else:
                (instance / 'config.json').write_text('{"changed":true}')
        snapshots.append(True)
        return original(*args, **kwargs)

    monkeypatch.setattr(guard, 'snapshot_configs', snapshot)
    preserved = []
    with pytest.raises(RuntimeError, match='changed during validation'):
        validate(root, preserved)
    assert preserved == [] and calls == []


def test_mixed_assignments_validate_only_active_configs(upgrade):
    """A retained old disabled config does not contaminate a compatible active instance's validation."""
    root, instance, calls = upgrade
    active = instance.parent / 'current'
    active.mkdir()
    (active / 'config.json').write_text('{"config_version":"v9.0.0","bot":{}}')
    (active / 'pbgui.json').write_text('{"runtime":"pb9","enabled_on":"host","version":1}')
    before = (instance / 'config.json').read_bytes()
    preserved = []
    assert validate(root, preserved) == 1
    assert preserved == ['account']
    payload = next(options['payload'] for argv, options in calls if '--validate' in argv)
    assert set(json.loads(payload)['configs']) == {'current'}
    assert (instance / 'config.json').read_bytes() == before


def test_assignment_symlink_is_never_used_for_exemption(upgrade, tmp_path):
    """Private sidecars outside the approved instance cannot grant an update bypass."""
    root, instance, calls = upgrade
    sidecar = instance / 'pbgui.json'
    outside = tmp_path / 'outside.json'
    sidecar.rename(outside)
    sidecar.symlink_to(outside)
    with pytest.raises(RuntimeError, match='incompatible live configs: account'):
        validate(root, [])
    assert any('--validate' in argv for argv, _ in calls)
    assert outside.is_file()


@pytest.mark.parametrize('change', ['enable', 'new_process', 'config'])
def test_mixed_staging_window_rechecks_disabled_instances(upgrade, monkeypatch, change):
    """An assignment/process edit while active configs are validated cannot bypass the final check."""
    root, instance, calls = upgrade
    active = instance.parent / 'current'
    active.mkdir()
    (active / 'config.json').write_text('{"config_version":"v9.0.0","bot":{}}')
    original = guard._run

    def run(argv, **kwargs):
        """Inject the race at the actual isolated native-validation boundary."""
        output = original(argv, **kwargs)
        if '--validate' in argv:
            if change == 'enable':
                (instance / 'pbgui.json').write_text('{"runtime":"pb9","enabled_on":"host","version":12}')
            elif change == 'new_process':
                monkeypatch.setattr(native_live_process, 'config_is_referenced', lambda path: True)
            else:
                (instance / 'config.json').write_text('{"changed":true}')
        return output

    monkeypatch.setattr(guard, '_run', run)
    preserved = []
    with pytest.raises(RuntimeError, match='changed during validation'):
        validate(root, preserved)
    assert preserved == []
    assert any('--validate' in argv for argv, _ in calls)
