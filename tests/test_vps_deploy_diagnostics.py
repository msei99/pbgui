"""Isolated deployment evidence and APT mirror recovery regression checks."""

import asyncio
import importlib.util
import json
from pathlib import Path
import subprocess

import pytest
import yaml

from backend.ai import ai_capabilities
from backend.ai.ai_vps_deploy import query

SPEC = importlib.util.spec_from_file_location("ubuntu_retry", "setup/ubuntu_security_retry.py")
retry = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(retry)
MISS = "E: Failed to fetch http://security.ubuntu.com/ubuntu/pool/main/p/python/python_1.deb  404  Not Found"


@pytest.fixture
def history(tmp_path):
    """Put a failed host beyond the eight page-context slots."""
    path = tmp_path / "data/vpsmanager/vps_logging_deploy_history.json"
    path.parent.mkdir(parents=True)
    meta = dict(command="vps-update", run_id="run-77", filename="vps-update--run-77.log")
    path.write_text(json.dumps([dict(id="vps-deploy-12", hostnames=[f"host{i}" for i in range(11)],
                                     host_logs={"host9": meta})]))
    log = tmp_path / "data/logs/vps-manager/hosts/host9" / meta["filename"]
    log.parent.mkdir(parents=True)
    log.write_text("x" * 600000 + "\n" + MISS + "\nsecret=private\nhost9 : ok=0 changed=0 unreachable=0 failed=1\n")
    return log


def test_dispatch(tmp_path, history, monkeypatch):
    """A named host is available even outside the visible selection in analysis mode."""
    monkeypatch.setattr(ai_capabilities, "PBGDIR", tmp_path)

    async def scenario():
        """Use the regular dispatch and shutdown path."""
        service = ai_capabilities.AICapabilityService(tmp_path / "caps")
        service.analysis_only = lambda *_: True
        try:
            return await service.dispatch("owner", "chat", "get_vps_deploy_diagnostics", {"hostname": "host9"})
        finally:
            await service.shutdown()

    result = asyncio.run(scenario())
    row = result["hosts"][0]
    assert row["status"] == "failed" and row["http_status"] == 404 and row["tail_only"]
    assert "private" not in str(result)
    assert query(tmp_path, {})["hosts"][9] == row
    assert query(tmp_path, {"deploy_id": "vps-deploy-10"})["status"] == "no_matching_deploy"


def test_recovered_and_missing(tmp_path, history):
    """The recap wins over a rescued failure and symlinks never supply evidence."""
    history.write_text(MISS + "\nTASK [Retry Ubuntu security downloads and upgrade once]\nhost9 : ok=4 changed=1 unreachable=0 failed=0 rescued=1")
    row = query(tmp_path, {"hostname": "host9"})["hosts"][0]
    assert row["status"] == "successful" and row["fallback_attempted"]
    dest = history.rename(history.with_suffix(".other"))
    history.symlink_to(dest)
    assert query(tmp_path, {"hostname": "host9"})["hosts"][0]["status"] == "unavailable"
    with pytest.raises(ai_capabilities.AICapabilityError):
        query(tmp_path, {"hostname": "../host9"})


@pytest.mark.parametrize("failure", [0, 1, 2])
def test_retry_isolated_sources(tmp_path, monkeypatch, failure):
    """Exercise both source formats and cleanup without invoking APT."""
    etc = tmp_path / "etc"
    parts = etc / "sources.list.d"
    parts.mkdir(parents=True)
    main = etc / "sources.list"
    main.write_text("deb http://security.ubuntu.com/ubuntu noble-security main\n")
    extra = parts / "ubuntu.sources"
    extra.write_text("Types: deb\nURIs: https://security.ubuntu.com/ubuntu/\nSigned-By: /key\n")
    calls = []
    prepare = retry.prepare_sources
    monkeypatch.setattr(retry, "prepare_sources", lambda _, work: prepare(etc, work))

    def fake_run(argv, **kwargs):
        """Check all options before the temporary directory is removed."""
        calls.append(argv)
        source = Path(argv[1].split("=", 1)[1])
        assert "https://archive.ubuntu.com/ubuntu noble-security" in source.read_text()
        assert "https://archive.ubuntu.com/ubuntu/\nSigned-By: /key" in (source.parent / "sources.list.d/ubuntu.sources").read_text()
        assert kwargs["check"] and "--allow-unauthenticated" not in argv
        if len(calls) == failure:
            raise subprocess.CalledProcessError(100, argv)

    monkeypatch.setattr(retry.subprocess, "run", fake_run)
    if failure:
        with pytest.raises(subprocess.CalledProcessError):
            retry.retry(tmp_path)
    else:
        retry.retry(tmp_path)
    assert [call[-1] for call in calls] == ["update", "dist-upgrade"][:failure or 2]
    assert not Path(calls[0][1].split("=", 1)[1]).parent.exists()
    assert "security.ubuntu.com" in main.read_text() and "security.ubuntu.com" in extra.read_text()


@pytest.mark.parametrize("file", ["vps-update.yml", "master-update-linux.yml"])
def test_rescue_wiring(file):
    """Only failed upgrades enter recovery, before status refresh or reboot."""
    tasks = yaml.safe_load(Path("playbooks", file).read_text())[0]["tasks"]
    block = next(t for t in tasks if t.get("block") and t["block"][0].get("apt"))
    assert block["rescue"] == [{"ansible.builtin.import_tasks": "tasks/ubuntu_security_retry.yml"}]


@pytest.mark.parametrize("message,changed,check_mode,allowed", [
    ("dist-upgrade --auto-remove failed: " + MISS + "\n" + MISS + "\nE: Unable to fetch some archives", False, False, True),
    ("dist-upgrade " + MISS.replace("404", "403"), False, False, False),
    ("dist-upgrade " + MISS.replace("security.ubuntu.com", "other.invalid"), False, False, False),
    ("dist-upgrade " + MISS + "\nE: Signature verification failed", False, False, False),
    ("dist-upgrade " + MISS, True, False, False),
    ("dist-upgrade " + MISS, False, True, False),
    ("update " + MISS, False, False, False),
])
def test_retry_gate(message, changed, check_mode, allowed):
    """Evaluate the actual rescue conditions offline without invoking the script."""
    import re
    from jinja2 import Environment

    task = yaml.safe_load(Path("playbooks", "tasks/ubuntu_security_retry.yml").read_text())[0]
    env = Environment()
    env.tests["search"] = lambda text, pattern: bool(re.search(pattern, text))
    env.filters["regex_replace"] = lambda text, pattern, replacement: re.sub(pattern, replacement, text)
    env.filters["bool"] = bool
    context = dict(ansible_failed_result=dict(changed=changed, msg=message), ansible_check_mode=check_mode,
                   package_miss=task["vars"]["package_miss"])
    context["apt_message"] = env.from_string(task["vars"]["apt_message"]).render(**context)
    assert all(env.compile_expression(expr)(**context) for expr in task["ansible.builtin.assert"]["that"]) is allowed


@pytest.mark.parametrize("changes,remaining", [((0, 0, 0), 0), ((12, 0, 0), 12), ((0, 1, 2), 3)])
def test_linux_update_verification(tmp_path, changes, remaining):
    """Deferred packages alone do not trigger another upgrade or fail verification."""
    import os
    import sys

    fake = tmp_path / "apt-get"
    fake.write_text(
        "#!/bin/sh\n"
        'case "$*" in\n'
        '  *Error-Mode=any*update) exit 0 ;;\n'
        '  *dist-upgrade*-s) echo "%d upgraded, %d newly installed, %d to remove and 4 not upgraded." ;;\n'
        '  *) exit 1 ;;\nesac\n' % changes
    )
    fake.chmod(0o700)
    for flag in ("--summary", "--verify"):
        result = subprocess.run(
            [sys.executable, "setup/refresh_package_status.py", "--pbgdir", str(tmp_path), flag],
            env=dict(os.environ, PATH=str(tmp_path)), text=True, capture_output=True, check=False)
        assert result.returncode == int(flag == "--verify" and remaining > 0), result.stderr
        counts = json.loads(result.stdout)
        assert counts["remaining"] == remaining and counts["deferred_updates"] == 4
        assert json.loads((tmp_path / "data/monitor_agent/package_status.json").read_text())["installable_updates"] == changes[0]


@pytest.mark.parametrize("alternate", [True, False])
def test_reconcile_keeps_custom_sources(tmp_path, alternate):
    """Fresh root-owned indexes also work without a standard Ubuntu security URI."""
    etc = tmp_path / "etc"
    etc.mkdir()
    original = "deb https://mirror.example.org/debian stable main\n"
    (etc / "sources.list").write_text(original)
    work = tmp_path / "work"
    work.mkdir()
    retry.prepare_sources(etc, work, reconcile=True, alternate=alternate)
    assert (work / "sources.list").read_text() == original


@pytest.mark.parametrize("remaining,check_mode,expected", [(12, False, True), (0, False, False), (12, True, False)])
def test_linux_second_pass_gate(remaining, check_mode, expected):
    """Both playbooks share the same one-shot decision and final verification."""
    from jinja2 import Environment

    task = yaml.safe_load(Path("playbooks", "tasks/linux_update_verify.yml").read_text())[0]
    env = Environment()
    env.filters["from_json"] = json.loads
    probe = {"stdout_lines": ["warning", json.dumps({"remaining": remaining, "deferred_updates": 4})]}
    counts = env.compile_expression(task["vars"]["package_counts"][2:-2].strip())(package_probe=probe)
    assert all(env.compile_expression(expr)(package_counts=counts, ansible_check_mode=check_mode)
               for expr in task["when"]) is expected
    install, verify = task["block"]
    assert "--reconcile" in install["ansible.builtin.script"]["cmd"]
    assert "--verify" in verify["ansible.builtin.script"]["cmd"]
    for play in ("master-update-linux.yml", "vps-update.yml"):
        tasks = yaml.safe_load(Path("playbooks", play).read_text())[0]["tasks"]
        index, = [i for i, item in enumerate(tasks) if item.get("ansible.builtin.import_tasks") == "tasks/linux_update_verify.yml"]
        assert tasks[index - 1]["register"] == "package_probe"


@pytest.mark.parametrize("plan,archive", [("Inst vim [old] (new Ubuntu)", False),
                                          ("0 upgraded, 0 newly installed", True)])
def test_security_reconcile_checks_https_before_archive(tmp_path, monkeypatch, plan, archive):
    """A stale mirror must not hide the newer security index or trigger two installs."""
    etc = tmp_path / "etc"
    etc.mkdir()
    main = etc / "sources.list"
    original = "deb http://security.ubuntu.com/ubuntu noble-security main\n"
    main.write_text(original)
    prepare = retry.prepare_sources
    monkeypatch.setattr(retry, "prepare_sources", lambda _, work, **kw: prepare(etc, work, **kw))
    calls = []

    def fake_run(argv, **kwargs):
        """Inspect isolated source files while they exist."""
        source = Path(argv[1].split("=", 1)[1]).read_text()
        assert kwargs["check"] and "-oAcquire::https::No-Cache=true" in argv
        calls.append((source.split()[1], argv[-1], "-y" in argv))
        return subprocess.CompletedProcess(argv, 0, stdout=plan)

    monkeypatch.setattr(retry.subprocess, "run", fake_run)
    retry.retry(tmp_path, reconcile=True, alternate=True)
    security = "https://security.ubuntu.com/ubuntu"
    mirror = "https://archive.ubuntu.com/ubuntu"
    expected = [(security, "update", False), (security, "dist-upgrade", False)]
    if archive:
        expected.append((mirror, "update", False))
    assert calls == expected + [(mirror if archive else security, "dist-upgrade", True)]
    assert main.read_text() == original


@pytest.mark.parametrize("error,allowed", [
    ("File has unexpected size (259860 != 260248). Mirror sync in progress?", True),
    ("Hash Sum mismatch", True),
    ("403 Forbidden", False),
    ("Hash Sum mismatch\nE: Signature verification failed", False),
    ("Hash Sum mismatch\nE: Failed to fetch https://other.invalid/Packages.xz", False),
])
def test_security_index_sync_retry(tmp_path, monkeypatch, error, allowed):
    """Never install from an inconsistent index or mask unrelated refresh failures."""
    etc = tmp_path / "etc"
    etc.mkdir()
    (etc / "sources.list").write_text("deb http://security.ubuntu.com/ubuntu noble-security main\n")
    prepare = retry.prepare_sources
    monkeypatch.setattr(retry, "prepare_sources", lambda _, work, **kw: prepare(etc, work, **kw))
    calls = []

    def fake_run(argv, **kwargs):
        """Reproduce a failed security index fetch followed by a fresh archive."""
        source = Path(argv[1].split("=", 1)[1]).read_text()
        calls.append((source.split()[1], argv[-1]))
        assert "-oAcquire::Languages=none" in argv
        if len(calls) == 1:
            msg = ("E: Failed to fetch https://security.ubuntu.com/ubuntu/dists/noble-security/main/Packages.xz  "
                   + error + "\nE: Failed to fetch https://security.ubuntu.com/ubuntu/dists/noble-security/universe/Packages.xz"
                   + "\nE: Some index files failed to download. They have been ignored, or old ones used instead.")
            raise subprocess.CalledProcessError(100, argv, stderr=msg)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(retry.subprocess, "run", fake_run)
    if allowed:
        retry.retry(tmp_path, reconcile=True)
    else:
        with pytest.raises(subprocess.CalledProcessError):
            retry.retry(tmp_path, reconcile=True)
    archive = "https://archive.ubuntu.com/ubuntu"
    assert calls == [("https://security.ubuntu.com/ubuntu", "update")] + (
        [(archive, "update"), (archive, "dist-upgrade")] if allowed else [])


def test_vps_manager_host_context_limit_is_page_specific():
    from backend.ai.ai_chat import AIChatError, AIChatService

    hosts = [{"kind": "vps_host", "name": f"host{i}"} for i in range(256)]
    context = {"page_key": "system_vps_manager_fastapi", "entities": hosts}
    validated = AIChatService._validate_page_context(context)
    assert validated["entities"][-1]["name"] == "host255"
    assert "selected_optimizer_run_count" not in validated
    with pytest.raises(AIChatError):
        AIChatService._validate_page_context({**context, "entities": hosts + hosts[:1]})
    with pytest.raises(AIChatError):
        AIChatService._validate_page_context({**context, "page_key": "other"})


def test_vps_status_only_accepts_bounded_task_metadata():
    from backend.ai.ai_chat import AIChatError, AIChatService

    task = dict(host='node', command='vps-update', run='run-123', status='running', percent=42)
    context = dict(page_key='system_vps_manager_fastapi', vps_status=[task])
    assert AIChatService._validate_page_context(context)['vps_status'] == [task]
    for invalid in [dict(log='hidden'), dict(percent=True), dict(percent=101), dict(host='x' * 129)]:
        with pytest.raises(AIChatError):
            AIChatService._validate_page_context(dict(context, vps_status=[{**task, **invalid}]))
    with pytest.raises(AIChatError):
        AIChatService._validate_page_context(dict(context, page_key='other'))


def test_individual_task_diagnostics_are_bounded_and_scoped(tmp_path, history):
    remote = dict(hostname='host9', command='vps-update', run_id='run-77')
    assert query(tmp_path, remote)['hosts'][0]['http_status'] == 404
    assert query(tmp_path, dict(remote, run_id='run-78'))['hosts'][0]['status'] == 'unavailable'
    master = tmp_path / 'data/logs/vps-manager/master/master-update-pbgui.log'
    master.parent.mkdir()
    master.write_text('private content\nNo space left on device\nlocalhost : ok=1 unreachable=0 failed=1\n')
    result = query(tmp_path, {'command': 'master-update-pbgui'})
    assert result['scope'] == 'latest_local_command_log'
    assert result['hosts'][0]['signals'] == ['disk_full']
    assert result['hosts'][0]['status'] == 'failed'
    assert 'private' not in str(result)
    for bad in [dict(command='../master-update-pbgui'), dict(command='master-update-pbgui'),
                dict(run_id='../run-77'), dict(deploy_id='vps-deploy-12')]:
        with pytest.raises(ai_capabilities.AICapabilityError):
            query(tmp_path, {**remote, **bad})


def test_vps_refresh_returns_current_task_receipt(tmp_path):
    """UI acknowledgement must pass the new status back to the provider."""
    from backend.ai.ai_chat import AIChatService

    async def scenario():
        service = AIChatService(tmp_path / 'ai')
        owner = 'a' * 32
        try:
            chat = await service._conversation(owner, 'opencode-go', 'model', None)
            page = 'system_vps_manager_fastapi'
            result = ai_capabilities.AICapabilityService._perform_page_action({
                'page_key': page, 'action': 'vps_refresh', 'entity_kind': 'vps_manager', 'entity_name': 'status',
            })
            pending = asyncio.create_task(service._capture_ui_action(owner, chat.id, result, wait_for_browser=True))
            async with asyncio.timeout(5):
                while not chat.ui_actions and not pending.done():
                    await asyncio.sleep(0)
                task = dict(host='node', command='vps-update', status='running', run='run-8', percent=30)
                await service.acknowledge_ui_action(owner, chat.id, chat.ui_actions[0]['action_id'],
                                                    context={'page_key': page, 'vps_status': [task]})
                await pending
            assert result['status'] == 'browser_acknowledged'
            assert result['page_context']['vps_status'] == [task]
            assert not chat.ui_actions
        finally:
            await service.shutdown()

    asyncio.run(scenario())
