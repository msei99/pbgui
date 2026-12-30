"""Isolated first-install runtime selection across local and remote masters."""
from __future__ import annotations

import configparser
import json
from pathlib import Path
import shlex
import subprocess
import sys

import pytest

from backend.core.passivbot_runtime import RUNTIME_PROFILES
from setup.installer import cli, core


@pytest.mark.parametrize('config_type, kwargs', [
    (core.LocalMasterConfig, {}),
    (core.RemoteMasterConfig, {'remote_host': 'fixture.invalid'}),
])
def test_fresh_master_defaults_to_pb9_only(config_type, kwargs):
    """Both entry points default to PB9 and respect an explicit older profile."""
    assert config_type(**kwargs).runtime_profile == 'pb9'
    assert config_type.from_mapping(kwargs).runtime_profile == 'pb9'
    assert config_type.from_mapping({**kwargs, 'runtime_profile': 'pb7_pb8'}).runtime_profile == 'pb7_pb8'


def test_remote_bootstrap_defaults_to_pb9_only():
    """Run only the shell profile assignment, without invoking any setup commands."""
    script = Path('setup/installer/scripts/remote_master_bootstrap.sh').read_text()
    assignment = next(line for line in script.splitlines() if line.startswith('RUNTIME_PROFILE='))
    result = subprocess.run(['bash', '-c', assignment + '\necho "$RUNTIME_PROFILE"'],
                            env={}, capture_output=True, text=True, check=True)
    assert result.stdout.strip() == 'pb9'


@pytest.mark.parametrize('profile', sorted(RUNTIME_PROFILES))
def test_local_master_installs_only_selected_products(tmp_path, monkeypatch, profile):
    """Selection drives source pins, native installs, venvs, persisted paths and results."""
    root = tmp_path / 'software'
    pbgui = root / 'pbgui'
    pbgui.mkdir(parents=True)
    calls = {'clones': [], 'checkouts': [], 'wheels': [], 'commands': []}
    monkeypatch.setattr(core, '_install_local_prerequisites', lambda *args: None)
    monkeypatch.setattr(core, '_require_command', lambda *args: '/fixture/python3.12')
    monkeypatch.setattr(core, '_installer_root', lambda: tmp_path / 'source')
    monkeypatch.setattr(core, '_clone_installer_wheel_source', lambda product, *args: calls['clones'].append(product))
    monkeypatch.setattr(core, '_ensure_git_checkout', lambda url, target, *args, **kwargs: calls['checkouts'].append((target, kwargs)))
    monkeypatch.setattr(core, 'verify_passivbot_major', lambda repo, major, **kwargs: f'{major}.0.0')
    monkeypatch.setattr(core, '_run_command', lambda command, *args, **kwargs: calls['commands'].append(list(map(str, command))))
    monkeypatch.setattr(core, 'wait_for_master_update_barrier', lambda *args: None)
    monkeypatch.setattr(core.pb8_wheels, 'probe', lambda: {})
    monkeypatch.setattr(core.pb8_wheels, 'require_target', lambda *args: None)
    monkeypatch.setattr(core, '_prepare_master_wheel', lambda repo, product, *args: ('a'*40, tmp_path / product, {}))
    monkeypatch.setattr(core, '_install_master_wheel', lambda product, *args: calls['wheels'].append(product))
    monkeypatch.setattr(core, '_validate_pb8_install', lambda *args: None)
    # The mocked venv installation has no interpreter to run the password helper.
    monkeypatch.setattr(core, '_write_auth_secret', lambda config, directory: calls.update(auth_dir=directory))
    cfg = core.LocalMasterConfig(install_dir=str(root), runtime_profile=profile, start_services=False)
    result = core.run_local_master_install(cfg, lambda _: None)
    assert calls['auth_dir'] == pbgui
    selected = profile.split('_')
    assert calls['clones'] == calls['wheels'] == selected
    assert not (root / '.pbgui-pb8-update-active').exists()
    checkouts = {target.name: opts for target, opts in calls['checkouts'] if target.name != 'pbgui'}
    assert set(checkouts) == set(selected)
    for product in selected:
        assert checkouts[product]['revision'] == (core.PB7_PINNED_COMMIT if product == 'pb7' else core.release_commit(product))
        assert checkouts[product]['expected_major'] == int(product[-1])
    parser = configparser.ConfigParser()
    parser.read(pbgui / 'pbgui.ini')
    for product in ('pb7', 'pb8', 'pb9'):
        assert parser.has_option('main', product + 'dir') == (product in selected)
        assert (product + '_dir' in result) == (product in selected)
        venv_command = ['/fixture/python3.12', '-m', 'venv', str(root / f'venv_{product}')]
        assert (venv_command in calls['commands']) == (product in selected)
        assert not (pbgui / 'data/locks' / f'{product}-runtime-invalid').exists()
    assert result['runtime_profile'] == profile


@pytest.mark.parametrize('config_type', [core.LocalMasterConfig, core.RemoteMasterConfig])
@pytest.mark.parametrize('profile', ['', 'pb9_pb8', 'pb10', '../pb9'])
def test_invalid_runtime_profiles_fail_closed(config_type, profile):
    """Unknown and malformed selections never fall back to a broader install."""
    data = {'runtime_profile': profile, 'remote_host': 'fixture.invalid'}
    with pytest.raises(ValueError, match='runtime profile'):
        config_type.from_mapping(data).validate()


@pytest.mark.parametrize('existing', ['pb9', 'venv_pb9'])
def test_existing_pb9_uses_guarded_maintenance(tmp_path, monkeypatch, existing):
    """Fresh setup cannot replace an existing PB9 through the unguarded path."""
    (tmp_path / existing).mkdir()
    monkeypatch.setattr(core, '_install_local_prerequisites', lambda *args: None)
    monkeypatch.setattr(core, '_require_command', lambda *args: '/fixture/python3.12')
    with pytest.raises(RuntimeError, match='Use Install/Update PB9'):
        core.run_local_master_install(core.LocalMasterConfig(install_dir=str(tmp_path), runtime_profile='pb9'), lambda _: None)
    assert not (tmp_path / '.pbgui-pb8-update-active').exists()


@pytest.mark.parametrize('profile', sorted(RUNTIME_PROFILES))
def test_remote_master_prepares_only_selected_bundles(tmp_path, monkeypatch, profile):
    """Remote payloads carry exactly the selected source pins and verified bundles."""
    payloads = []
    products = []
    class Connection:
        """No-network SSH fixture capturing only installer inputs."""
        def __init__(self, **kwargs):
            """Accept isolated SSH fixture settings without connecting."""
            pass
        def __enter__(self):
            """Return the no-network fixture connection."""
            return self
        def __exit__(self, *args):
            """Release the context without external actions."""
            pass
        def run_stream(self, command, **kwargs):
            """Acknowledge a captured remote command without executing it."""
            return 0
        def put_file(self, *args, **kwargs):
            """Accept a fixture transfer without writing remote files."""
            pass
        def put_text(self, path, value, **kwargs):
            """Capture only the temporary installer payload."""
            payloads.append(json.loads(value))
        def read_text(self, path):
            """Return a synthetic empty install result."""
            return '{}'
        def get_file(self, *args):
            """Represent unavailable synthetic VPN artifacts."""
            raise OSError('No fixture VPN artifacts')
    def prepare(repo, product, target, stage, *args):
        """Make isolated empty bundle directories; wheel building is tested separately."""
        products.append(product)
        bundle = stage / product
        bundle.mkdir()
        return (core.PB7_PINNED_COMMIT if product == 'pb7' else core.release_commit(product)), bundle, {}
    monkeypatch.setattr(core, 'SSHConnection', Connection)
    monkeypatch.setattr(core, 'ensure_local_public_key', lambda _: 'fixture-public-key')
    monkeypatch.setattr(core, '_remote_installer_wheel_target', lambda _: {})
    monkeypatch.setattr(core, '_require_command', lambda *args: '/fixture/python3.12')
    monkeypatch.setattr(core, '_clone_installer_wheel_source', lambda product, stage, log: stage / f'source-{product}')
    monkeypatch.setattr(core, '_prepare_master_wheel', prepare)
    cfg = core.RemoteMasterConfig.from_mapping({'remote_host': 'fixture.invalid', 'ssh_password': 'fixture',
        'target_password': 'fixture', 'ssh_allowed_ips': ['192.0.2.1'], 'confirm_fresh_host': True, 'runtime_profile': profile})
    core.run_remote_master_install(cfg, lambda _: None, tmp_path / 'artifacts')
    assert products == profile.split('_')
    assert payloads[0]['runtime_profile'] == profile
    for product in ('pb7', 'pb8', 'pb9'):
        assert (f'{product}_bundle_path' in payloads[0]) == (product in products)
        assert (f'{product}_ref' in payloads[0]) == (product in products)
        if product in products:
            assert payloads[0][f'{product}_ref'] == (core.PB7_PINNED_COMMIT if product == 'pb7' else core.release_commit(product))


@pytest.mark.parametrize('profile', sorted(RUNTIME_PROFILES))
def test_remote_bootstrap_selected_commands_and_config(tmp_path, profile):
    """Execute shell selection loops with a logging transport and temp-only INI writer."""
    source = Path('setup/installer/scripts/remote_master_bootstrap.sh').read_text()
    # Run only the bot preparation block; every SSH/system action is replaced by logging.
    block = source.split('info "Verifying selected source-bound runtime wheels..."', 1)[1].split('if [[ -n "$UPLOADED_SETUP_SYSTEMD_PATH"', 1)[0]
    install_dir = tmp_path / 'software'
    install_dir.mkdir()
    assignments = f'INSTALL_DIR={shlex.quote(str(install_dir))}\nWHEEL_STAGE_ROOT={shlex.quote(str(tmp_path / "stage"))}\n'
    for product in profile.split('_'):
        assignments += f'{product.upper()}_REF={"a"*40}\n{product.upper()}_BUNDLE_PATH=/fixture/{product}\n'
    script = 'set -euo pipefail\n' + assignments + f'RUNTIME_PROFILE={shlex.quote(profile)}\nIFS=_ read -r -a RUNTIME_PRODUCTS <<< {shlex.quote(profile)}\n'
    admission_function = 'validate_fresh_master_targets() {' + source.split('validate_fresh_master_targets() {', 1)[1].split('\n}\nvalidate_fresh_master_targets', 1)[0] + '\n}\n'
    script += admission_function + 'info() { :; }; err() { echo "$*" >&2; }; run_as_user() { printf "%s\\n" "$1"; };\n' + block
    result = subprocess.run(['bash', '-c', script], check=True, capture_output=True, text=True)
    for product in ('pb7', 'pb8', 'pb9'):
        assert (f"--product '{product}'" in result.stdout) == (product in profile.split('_'))
        assert (f"git clone --no-checkout https://github.com/enarjord/passivbot.git '{install_dir}/{product}'" in result.stdout) == (product in profile.split('_'))
    writer = source.split('info "Writing PBGui configuration..."', 1)[1].split('<<\'PY\'\n', 1)[1].split('\nPY', 1)[0]
    path = tmp_path / 'pbgui.ini'
    subprocess.run([sys.executable, '-c', writer,
                    str(path), 'fixture', 'fixture', str(install_dir), '127.0.0.1', '8000', profile], check=True)
    parser = configparser.ConfigParser()
    parser.read(path)
    for product in ('pb7', 'pb8', 'pb9'):
        assert parser.has_option('main', product + 'dir') == (product in profile.split('_'))


def test_cli_enter_and_preview_default_to_pb9_only(monkeypatch, capsys):
    """An empty response and the default preview agree on a single PB9 runtime."""
    monkeypatch.setattr('builtins.input', lambda prompt: '')
    assert cli._ask_runtime_profile() == 'pb9'
    cli._print_install_preview('/fixture')
    output = capsys.readouterr().out
    assert '/fixture/pb9' in output and '/fixture/venv_pb9' in output
    assert 'pb7' not in output and 'pb8' not in output


def test_cli_reprompts_and_previews_pb9_only(monkeypatch, capsys):
    """CLI accepts explicit PB9, rejects typos and previews its separate environment."""
    answers = iter(['pb10', 'pb9'])
    monkeypatch.setattr(cli, '_ask', lambda *args: next(answers))
    profile = cli._ask_runtime_profile()
    cli._print_install_preview('/fixture', profile)
    output = capsys.readouterr().out
    assert profile == 'pb9'
    assert '/fixture/pb9' in output and '/fixture/venv_pb9' in output
    assert '/fixture/pb7' not in output and '/fixture/pb8' not in output


@pytest.mark.parametrize('mode', ['local', 'remote'])
def test_cli_fresh_install_passes_pb9_selection(tmp_path, monkeypatch, mode):
    """CLI prompts deliver PB9-only to the orchestrator without any host actions."""
    captured = []
    def ask(prompt, default=''):
        """Answer the explicit profile prompt and required remote safeguards."""
        if prompt.startswith('Bot runtimes'):
            return 'pb9'
        return {'VPS IP or hostname': '192.0.2.2',
                'Type FRESH_VPS to confirm this target is disposable/fresh': 'FRESH_VPS',
                'Select SSH mode': '2', 'Install parent directory': str(tmp_path)}.get(prompt, default)
    def install(config, *args):
        """Validate/capture the request and substitute a successful isolated result."""
        config.validate()
        captured.append(config)
        return {'ok': True, 'runtime_profile': config.runtime_profile}
    monkeypatch.setattr(cli, '_ask', ask)
    monkeypatch.setattr(cli, '_ask_password', lambda *args: 'fixture')
    monkeypatch.setattr(cli, 'local_prerequisite_status', lambda: {'missing': []})
    monkeypatch.setattr(cli, 'probe_ssh_host_key', lambda *args: {'known': True})
    monkeypatch.setattr(cli.tempfile, 'mkdtemp', lambda **kwargs: str(tmp_path / 'artifacts'))
    monkeypatch.setattr(cli, 'run_local_master_install', install)
    monkeypatch.setattr(cli, 'run_remote_master_install', install)
    assert (cli._run_local_cli() if mode == 'local' else cli._run_remote_cli()) == 0
    assert captured[0].runtime_profile == 'pb9'


@pytest.mark.parametrize(('product', 'profile', 'blocked'), [
    ('pb7', 'pb9', True), ('pb8', 'pb9', True), ('pb7', 'pb7_pb9', False),
    ('pb8', 'pb8_pb9', False), ('pb9', 'pb7_pb8', True), ('pb9', 'pb9', True),
])
@pytest.mark.parametrize('presence', ['checkout', 'venv', 'custom_config'])
def test_fresh_install_admission_preserves_existing_runtime_ownership(tmp_path, product, profile, blocked, presence):
    """Both bootstrap paths reject lost runtimes, including configured external PB9."""
    if presence == 'custom_config':
        pbgui = tmp_path / 'pbgui'
        pbgui.mkdir()
        (pbgui / 'pbgui.ini').write_text(f'[main]\n{product}dir = /external/fixture/{product}\n')
    else:
        (tmp_path / (product if presence == 'checkout' else f'venv_{product}')).mkdir()
    blocked = blocked or presence == 'custom_config'
    if blocked:
        with pytest.raises(RuntimeError, match='already exists|custom install paths'):
            core._validate_fresh_master_targets(tmp_path, profile)
    else:
        core._validate_fresh_master_targets(tmp_path, profile)
    source = Path('setup/installer/scripts/remote_master_bootstrap.sh').read_text()
    preflight = source.split('python3 - "$INSTALL_DIR" "$RUNTIME_PROFILE" <<\'PY\'\n', 1)[1].split('\nPY', 1)[0]
    result = subprocess.run([sys.executable, '-c', preflight, str(tmp_path), profile], capture_output=True, text=True)
    assert (result.returncode != 0) == blocked
    assert source.index('python3 - "$INSTALL_DIR" "$RUNTIME_PROFILE"') < source.index('hostnamectl set-hostname')


def test_bad_existing_config_fails_without_disclosing_contents(tmp_path):
    """Malformed secret-bearing config cannot leak through a parser exception."""
    pbgui = tmp_path / 'pbgui'
    pbgui.mkdir()
    (pbgui / 'pbgui.ini').write_text('fixture-private-invalid-config\n')
    with pytest.raises(RuntimeError, match='cannot be read safely') as caught:
        core._validate_fresh_master_targets(tmp_path, 'pb9')
    assert 'fixture-private' not in str(caught.value)


def test_existing_runtime_admission_precedes_local_prerequisites(tmp_path, monkeypatch):
    """Rejected selections cannot trigger even prerequisite installation."""
    (tmp_path / 'pb8').mkdir()
    monkeypatch.setattr(core, '_install_local_prerequisites', lambda *args: pytest.fail('prerequisites ran'))
    with pytest.raises(RuntimeError, match='PB8 already exists'):
        core.run_local_master_install(core.LocalMasterConfig(install_dir=str(tmp_path), runtime_profile='pb9'), lambda _: None)


def test_pb9_only_master_inspection_and_update_all_preserve_profile(tmp_path, monkeypatch):
    """A PB9-only first install can later update without adding PB7 or PB8."""
    from contextlib import nullcontext
    import shutil
    from test_master_installer_maintenance import _existing_master, _init_checkout
    root = _existing_master(tmp_path, monkeypatch)
    shutil.rmtree(root / 'pb7')
    shutil.rmtree(root / 'venv_pb7')
    gui = root / 'pbgui'
    _init_checkout(root / 'pb9')
    python = root / 'venv_pb9/bin/python'
    python.parent.mkdir(parents=True)
    python.symlink_to(sys.executable)
    (python.parent / 'passivbot').write_text('fixture')
    (gui / 'pbgui.ini').write_text(f'[main]\nrole = master\npb9dir = {root / "pb9"}\npb9venv = {python}\n')
    status = core.inspect_local_master_install(str(root))
    assert status['can_update_all'], status['update_all_errors']
    assert not status['pb7_configured'] and not status['pb8_configured']
    assert status['pb9_configured'] and status['pb9_installed']
    (gui / 'master-update-pb9.yml').write_text('---\n')
    calls = []
    monkeypatch.setattr(core, 'acquire_master_update_lock', lambda _: nullcontext())
    monkeypatch.setattr(core, '_run_streaming_command', lambda argv, *args, **kwargs: calls.append(Path(argv[-1]).name))
    core.run_local_master_maintenance(core.LocalMasterMaintenanceConfig(str(root), 'local-update-all'),
                                      lambda _: None, tmp_path / 'artifacts')
    assert calls == ['master-update-pbgui.yml', 'master-update-pb9.yml']


@pytest.mark.parametrize('product', ['pb7', 'pb8'])
def test_selected_default_config_paths_remain_reinstallable(tmp_path, product):
    """Default selected paths remain valid while custom paths require maintenance."""
    gui = tmp_path / 'pbgui'
    gui.mkdir()
    (gui / 'pbgui.ini').write_text(f'[main]\n{product}dir = {tmp_path / product}\n'
                                  f'{product}venv = {tmp_path / ("venv_" + product) / "bin/python"}\n')
    core._validate_fresh_master_targets(tmp_path, product)


def test_remote_admission_rechecks_after_writer_acquisition(tmp_path):
    """A concurrent runtime appearing after early preflight blocks checkout changes."""
    source = Path('setup/installer/scripts/remote_master_bootstrap.sh').read_text()
    function = 'validate_fresh_master_targets() {' + source.split('validate_fresh_master_targets() {', 1)[1].split('\n}\nvalidate_fresh_master_targets', 1)[0] + '\n}\n'
    block = source.split('info "Verifying selected source-bound runtime wheels..."', 1)[1].split('if [[ -n "$UPLOADED_SETUP_SYSTEMD_PATH"', 1)[0]
    assignments = f'INSTALL_DIR={shlex.quote(str(tmp_path))}\nRUNTIME_PROFILE=pb9\nRUNTIME_PRODUCTS=(pb9)\n'
    assignments += f'PB9_REF={"a"*40}\nPB9_BUNDLE_PATH=/fixture/pb9\nWHEEL_STAGE_ROOT={shlex.quote(str(tmp_path / "stage"))}\n'
    transport = '''info() { :; }; err() { echo "$*" >&2; }
run_as_user() {
  printf '%s\\n' "$1"
  if [[ "$1" == *--acquire-writer* ]]; then mkdir "$INSTALL_DIR/pb9"; fi
}
'''
    script = 'set -euo pipefail\n' + assignments + function + transport + 'validate_fresh_master_targets\n' + block
    result = subprocess.run(['bash', '-c', script], capture_output=True, text=True)
    assert result.returncode != 0
    assert 'Use Install/Update PB9' in result.stderr
    assert '--acquire-writer' in result.stdout
    assert 'git clone' not in result.stdout and '--checkout' not in result.stdout
