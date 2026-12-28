"""Offline supervisor discovery and explicit restart scheduling regressions."""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.vast import vast_supervisor_restart as restart


@pytest.mark.parametrize('record,expected', [({}, True),
    ({'pid': 42, 'created_at': 12.0, 'code_serial': '6'}, True),
    ({'pid': 42, 'created_at': 12.0, 'code_serial': '7'}, False),
    ({'pid': 42, 'created_at': 11.0, 'code_serial': '7'}, True)])
@pytest.mark.parametrize("runner", ["vast_job_runner.py", "backend/vast/vast_job_runner.py"])
def test_discovery_checks_startup_serial_and_exact_process(runner, tmp_path, monkeypatch, record, expected):
    """Legacy, outdated and recycled process identities require a new supervisor."""
    identifier = 'a' * 32
    unit = f'pbgui-vast-{identifier}-run.service'
    state = tmp_path / 'data/vast/jobs' / identifier / 'state.json'
    state.parent.mkdir(parents=True)
    state.write_text(json.dumps({'supervisor_run': record}))
    process = SimpleNamespace(pid=42, info={'pid':42, 'create_time':12.0,
        'cmdline':['python',str(tmp_path / runner),'run',identifier]})
    monkeypatch.setattr(restart.psutil, 'process_iter', lambda *_: [process])
    read = Path.read_text
    monkeypatch.setattr(Path, 'read_text', lambda p,*a,**k: '0::/user.slice/'+unit if str(p)=='/proc/42/cgroup' else read(p,*a,**k))
    rows = restart.stale_supervisors(tmp_path, '7')
    assert bool(rows) is expected
    if rows:
        assert rows[0]['unit'] == unit
    monkeypatch.setattr(Path, 'read_text', lambda p,*a,**k: '0::/unrelated.service' if str(p)=='/proc/42/cgroup' else read(p,*a,**k))
    assert restart.stale_supervisors(tmp_path, '7') == []


def test_restart_button_lists_legacy_supervisor_and_schedules_before_api(monkeypatch):
    """Confirmed restart includes verified cloud units and never sends rental commands."""
    from backend.services import PBApiServer as api

    unit = 'pbgui-vast-' + 'a'*32 + '-run.service'
    row = {'unit':unit,'label':'Vast run supervisor aaaaaaaa','service':'VastSupervisor'}
    monkeypatch.setattr(api, '_vast_supervisor_restart_state', lambda: [row])
    monkeypatch.setattr(api, '_runtime_service_restart_state', lambda: {})
    monkeypatch.setattr(api, '_vast_restart_activity', lambda: {'state': 'idle', 'active_rentals': 0, 'queued_jobs': 0})
    monkeypatch.setattr(api, '_read_serial', lambda: 7)
    monkeypatch.setattr(api, '_startup_serial', 7)
    monkeypatch.setattr(api, '_runtime_restart_reasons', [])
    payload = api._restart_status_payload()
    assert payload['needs_restart'] and payload['service_restart_required']
    assert payload['restart_services'] == [row]
    assert payload['vast_activity'] == {'state': 'idle', 'active_rentals': 0, 'queued_jobs': 0}
    commands = []
    def run(args, **kwargs):
        """Capture transient unit creation without invoking systemd."""
        commands.append(args)
        return SimpleNamespace(returncode=0,stdout='',stderr='')
    monkeypatch.setattr(api.subprocess, 'run', run)
    ok, _ = api._queue_current_api_systemd_restart([unit])
    assert ok
    script = commands[-1][-1]
    assert script.index(unit) < script.index('systemctl --user restart ' + api._API_SYSTEMD_UNIT)
    assert 'ssh ' not in script and 'cleanup' not in script
    assert not api._queue_current_api_systemd_restart(['pbgui-vast-'+'b'*32+'-run.service'])[0]


@pytest.mark.parametrize('rows,expected', [
    ([], {'state': 'idle', 'active_rentals': 0, 'queued_jobs': 0}),
    ([{'kind': 'optimize', 'status': 'ready'}], {'state': 'queued', 'active_rentals': 0, 'queued_jobs': 1}),
    ([{'kind': 'worker', 'rental_state': 'active'}], {'state': 'active', 'active_rentals': 1, 'queued_jobs': 0}),
    ([{'kind': 'worker', 'rental_state': 'deletion_verified'}], {'state': 'idle', 'active_rentals': 0, 'queued_jobs': 0}),
])
def test_vast_restart_activity_reads_only_local_job_state(monkeypatch, rows, expected):
    """Restart context distinguishes idle, queued, active and closed rentals."""
    from backend.services import PBApiServer as api
    from backend.vast import vast_queue

    monkeypatch.setattr(vast_queue, 'CloudQueue', lambda: SimpleNamespace(store=SimpleNamespace(list=lambda: rows)))
    assert api._vast_restart_activity() == expected


@pytest.mark.parametrize('shared', [False, True])
def test_protect_upload_during_restart(tmp_path, shared):
    """API maintenance defers direct and pooled transfers until input is installed."""
    child = {'status': 'uploading', 'uploaded': False}
    state = child
    if shared:
        state = {'active_job': 'a'*32}
        folder = tmp_path/'data/vast/jobs'/state['active_job']
        folder.mkdir(parents=True)
        (folder/'state.json').write_text(json.dumps(child))
    assert restart._upload_in_progress(tmp_path, state)
    child.update(uploaded=True)
    if shared:
        (folder/'state.json').write_text(json.dumps(child))
    assert not restart._upload_in_progress(tmp_path, state)


def test_provisioning_without_transfer_can_receive_transport_fix(tmp_path):
    """A failed health probe has no in-flight upload to interrupt."""
    assert not restart._upload_in_progress(tmp_path, {'status':'provisioning'})
    assert restart._upload_in_progress(tmp_path, {'status':'provisioning', 'worker_ready':True})
