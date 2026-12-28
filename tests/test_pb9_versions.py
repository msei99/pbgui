"""Official selectors, durable host preferences and guarded version dispatch."""
from pathlib import Path
import json
import subprocess
import sys
from types import SimpleNamespace

import pytest
import yaml
from jinja2 import Environment, StrictUndefined

from backend.pb9 import pb9_versions as versions
from backend.vps import vps_manager_service as service_mod

COMMIT = 'a' * 40
PIN = 'b' * 40
ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize('value', [
    {}, {'kind': 'branch', 'ref': 'other'}, {'kind': 'tag', 'ref': 'v8.2.1'},
    {'kind': 'tag', 'ref': 'v9.0.0/../../x'}, {'kind': 'commit', 'ref': 'abcd'},
    {'kind': 'recommended', 'ref': 'master'}, {'kind': 'commit', 'ref': COMMIT, 'commit': PIN},
    {'kind': 'branch', 'ref': 'master', 'url': 'https://other.test'},
])
def test_invalid_selection_never_runs_git(monkeypatch, value):
    """Untrusted refs and arbitrary playbook/source variables fail at the boundary."""
    monkeypatch.setattr(versions, '_git', lambda *_a, **_kw: pytest.fail('Git called'))
    with pytest.raises(ValueError):
        versions.validate_selection(value)


@pytest.mark.parametrize('kind,ref,output', [
    ('branch', 'master', COMMIT + '\trefs/heads/master'),
    ('tag', 'v9.0.0', PIN + '\trefs/tags/v9.0.0\n' + COMMIT + '\trefs/tags/v9.0.0^{}'),
])
def test_official_refs_resolve_to_immutable_peeled_commit(monkeypatch, kind, ref, output):
    """Annotated release tags resolve to their commit, never the tag object."""
    calls = []
    monkeypatch.setattr(versions, '_git', lambda *a, **_k: calls.append(a) or output)
    assert versions.resolve_selection({'kind': kind, 'ref': ref}, PIN) == {
        'kind': kind, 'ref': ref, 'commit': COMMIT}
    assert versions.UPSTREAM in calls[0]


def test_recommended_resolution_is_offline(monkeypatch):
    """The reviewed pin remains usable if upstream is unavailable."""
    monkeypatch.setattr(versions, '_git', lambda *_a, **_kw: pytest.fail('Git called'))
    assert versions.resolve_selection({'kind': 'recommended'}, PIN)['commit'] == PIN


def test_host_preference_changes_only_after_matching_wheel(tmp_path):
    """A failed update preserves the previous selector; successful writes are private."""
    root = tmp_path / 'pbgui'
    root.mkdir()
    assert versions.stored_selection(root, PIN)['kind'] == 'recommended'
    value = {'kind': 'commit', 'ref': COMMIT, 'commit': COMMIT}
    with pytest.raises(ValueError, match='receipt'):
        versions.save_selection(root, value)
    state = root / 'data/state'
    (state / 'pb9-wheel.json').write_text(json.dumps({'product': 'pb9', 'commit': COMMIT}))
    versions.save_selection(root, value)
    assert versions.stored_selection(root, PIN) == value
    assert (state / 'pb9-target.json').stat().st_mode & 0o777 == 0o600
    (state / 'pb9-wheel.json').write_text(json.dumps({'product': 'pb9', 'commit': PIN}))
    with pytest.raises(ValueError, match='receipt'):
        versions.save_selection(root, {'kind': 'recommended', 'ref': '', 'commit': COMMIT})
    assert versions.stored_selection(root, PIN) == value


@pytest.mark.parametrize('redirect', ['data', 'state', 'file'])
def test_symlink_state_is_rejected(tmp_path, redirect):
    """Preferences never follow file or directory redirects."""
    root = tmp_path / 'pbgui'
    root.mkdir()
    outside = tmp_path / 'outside'
    outside.mkdir()
    if redirect == 'data':
        (root / 'data').symlink_to(outside, target_is_directory=True)
    else:
        (root / 'data').mkdir()
        if redirect == 'state':
            (root / 'data/state').symlink_to(outside, target_is_directory=True)
        else:
            (root / 'data/state').mkdir()
            (outside / 'value').write_text('{}')
            (root / 'data/state/pb9-target.json').symlink_to(outside / 'value')
    with pytest.raises((OSError, ValueError)):
        versions.stored_selection(root, PIN)


def test_corrupt_state_does_not_silently_reset_to_recommended(tmp_path):
    """An unreadable saved preference blocks an update instead of changing its intent."""
    state = tmp_path / 'data/state'
    state.mkdir(parents=True)
    (state / 'pb9-target.json').write_text('{invalid')
    with pytest.raises(ValueError):
        versions.stored_selection(tmp_path, PIN)


@pytest.mark.parametrize('kind,expected', [('recommended', PIN), ('commit', COMMIT)])
def test_target_cli_updates_recommended_pin_but_keeps_custom_commit(tmp_path, kind, expected):
    """A normal update reads host state and only Recommended advances with PBGui."""
    state = tmp_path / 'data/state'
    state.mkdir(parents=True)
    (state / 'pb9-target.json').write_text(json.dumps({
        'kind': kind, 'ref': COMMIT if kind == 'commit' else '', 'commit': COMMIT}))
    result = subprocess.run([sys.executable, str(ROOT / 'backend/pb9/pb9_versions.py'), 'select',
                             '--root', str(tmp_path), '--pin', PIN],
                            text=True, capture_output=True, timeout=10, check=True)
    assert json.loads(result.stdout)['commit'] == expected
    assert json.loads((state / 'pb9-target.json').read_text())['commit'] == COMMIT


@pytest.mark.parametrize('kind,explicit,expected', [
    ('recommended', False, PIN), ('commit', False, COMMIT),
    ('branch', False, ''), ('branch', True, COMMIT), ('tag', False, COMMIT),
])
def test_shared_plan_respects_host_preference_and_reviewed_sha(kind, explicit, expected):
    """Normal master updates follow master; an explicit preview installs its reviewed SHA."""
    selection = {'kind': kind, 'ref': {'recommended': '', 'commit': COMMIT, 'branch': 'master', 'tag': 'v9.0.0'}[kind],
                 'commit': PIN if kind == 'recommended' else COMMIT}
    task = yaml.safe_load((ROOT / "playbooks" / 'tasks/pb9_version_select.yml').read_text())[1]
    env = Environment(undefined=StrictUndefined)
    env.filters['from_json'] = json.loads
    context = {'pb9_version_probe': {'stdout': json.dumps(selection)}}
    if explicit:
        context['pb9_selection'] = selection
    result = env.from_string(task['set_fact']['pb8_target_commit']).render(context)
    assert result == expected


@pytest.mark.parametrize('filename', ['master-update-pb8.yml', 'vps-update-pb8.yml'])
def test_selection_is_read_under_writer_lock_and_saved_after_runtime_validation(filename):
    """Both host roles share preference and binary/config guards in the correct order."""
    tasks = yaml.safe_load((ROOT / "playbooks" / filename).read_text())[0]['tasks']
    names = [str(task.get('name')) for task in tasks]
    read = next(i for i, task in enumerate(tasks) if task.get('include_tasks') == 'tasks/pb9_version_select.yml')
    save = next(i for i, task in enumerate(tasks) if task.get('include_tasks') == 'tasks/pb9_version_save.yml')
    assert next(i for i, name in enumerate(names) if 'update writer ownership' in name) < read
    assert read < next(i for i, name in enumerate(names) if 'Fetch and verify selected official' in name)
    assert next(i for i, name in enumerate(names) if 'Validate centrally built' in name) < save
    assert next(i for i, name in enumerate(names) if 'Validate {{ passivbot_label }} CLI' in name) < save


def test_master_dispatch_rechecks_official_preview_before_launch(monkeypatch):
    """A moved reference cannot install a different commit than the displayed preview."""
    service = object.__new__(service_mod.VPSManagerService)
    calls = []
    service.vpsmanager = SimpleNamespace(update_master=lambda **kw: calls.append(kw))
    monkeypatch.setattr(service_mod, 'load_ini', lambda *_: 'master')
    selection = {'kind': 'branch', 'ref': 'master', 'commit': COMMIT}
    monkeypatch.setattr(service_mod, 'resolve_selection', lambda *_: selection.copy())
    extra = {'pb9_selection': selection}
    service.run_master_command(command='master-update-pb9', command_text='ignored', extra_vars=extra)
    assert calls[0]['extra_vars'] == extra
    calls.clear()
    monkeypatch.setattr(service_mod, 'resolve_selection', lambda *_: {**selection, 'commit': PIN})
    with pytest.raises(ValueError, match='changed'):
        service.run_master_command(command='master-update-pb9', command_text='ignored', extra_vars=extra)
    assert not calls


def test_custom_status_compares_selected_target_not_recommended(monkeypatch):
    """A custom pinned install must not show a rollback to Recommended as an update."""
    service = object.__new__(service_mod.VPSManagerService)
    monkeypatch.setattr(service_mod, 'release_commit', lambda _: PIN)
    meta = {'pb9c': COMMIT, 'pb9b': 'HEAD', 'pb9installed': True,
            'pb9_target': {'kind': 'commit', 'ref': COMMIT, 'commit': COMMIT}}
    result = service._build_pb9_overview_fields(meta)
    assert result['pb9_github'] == '✅'
    assert result['pb9_branch'].startswith('custom ')


@pytest.mark.parametrize('corrupt', [False, True])
def test_local_preference_is_current_before_next_agent_snapshot(tmp_path, monkeypatch, corrupt):
    """Local status reads new preferences without Git or altering an old snapshot."""
    state = tmp_path / 'data/state'
    state.mkdir(parents=True)
    selected = {'kind': 'commit', 'ref': COMMIT, 'commit': COMMIT}
    (state / 'pb9-target.json').write_text('{bad' if corrupt else json.dumps(selected))
    cached = {'pb9c': COMMIT, 'pb9_target': {'kind': 'recommended', 'ref': '', 'commit': PIN}}
    service = object.__new__(service_mod.VPSManagerService)
    service._read_local_agent_json = lambda _: (cached, '')
    monkeypatch.setattr(service_mod, 'PBGDIR', tmp_path)
    monkeypatch.setattr(service_mod, '_validate_monitor_agent_payload', lambda *_a, **_k: None)
    result = service._get_local_host_meta()
    if corrupt:
        assert result.get('pb9_target_error') and 'pb9_target' not in result
    else:
        assert result['pb9_target'] == selected
    assert cached['pb9_target']['kind'] == 'recommended'
