"""Bounded worker shutdown preserves native checkpoints and PB8 behavior."""

import signal
import subprocess
import threading
from types import SimpleNamespace

import pytest

from setup.vast_gpu_benchmark import cloud_worker


@pytest.mark.parametrize('runtime,expected', [
    ('pb8', 10), ('pb9', 60), ('unknown', 10), ('pb9-test', 10), ('PB9', 10), ('', 10),
])
def test_runtime_specific_interrupt_grace(monkeypatch, tmp_path, runtime, expected):
    """PB9 can finish its measured 23-second drain without premature SIGTERM."""
    monkeypatch.setenv('PBGUI_WORKER_RUNTIME', runtime)
    signals, waits = [], []
    elapsed = [0]
    checkpoint = tmp_path/'checkpoint'
    monkeypatch.setattr(cloud_worker.os, 'killpg', lambda pid, sig: signals.append((pid, sig)))
    monkeypatch.setattr(cloud_worker.time, 'sleep', lambda _: pytest.fail('Shutdown must wait on the child, not sleep'))

    def wait(timeout=None):
        """Model a native checkpoint drain without waiting in the test."""
        waits.append(timeout)
        if timeout is not None and timeout < 23 and len(waits) == 1:
            elapsed[0] += timeout
            raise subprocess.TimeoutExpired('owned optimizer', timeout)
        if len(waits) == 1:
            elapsed[0] += 23
            checkpoint.write_text('saved during drain')
        process.returncode = 130
        return 130

    process = SimpleNamespace(pid=123, poll=lambda: None, wait=wait)
    cloud_worker.stop_process(process)
    assert waits[0] == expected
    assert signals == ([(123, signal.SIGINT)] if runtime == 'pb9'
                       else [(123, signal.SIGINT), (123, signal.SIGTERM)])
    assert waits[-1] is None
    assert process.returncode == 130
    if runtime == 'pb9':
        assert elapsed[0] == 23 and checkpoint.read_text() == 'saved during drain'


def test_native_hang_still_escalates_and_reaps(monkeypatch):
    """An unresponsive optimizer cannot bypass bounded termination stages."""
    monkeypatch.setenv('PBGUI_WORKER_RUNTIME', 'pb9')
    signals, waits = [], []
    elapsed = [0]
    monkeypatch.setattr(cloud_worker.os, 'killpg', lambda pid, sig: signals.append((elapsed[0], sig)))

    def wait(timeout=None):
        """Expire every bounded stage, then acknowledge the final reap."""
        waits.append(timeout)
        if timeout is not None:
            elapsed[0] += timeout
            raise subprocess.TimeoutExpired('owned optimizer', timeout)
        return -9

    cloud_worker.stop_process(SimpleNamespace(pid=123, poll=lambda: None, wait=wait))
    assert signals == [(0, signal.SIGINT), (60, signal.SIGTERM), (70, signal.SIGKILL)]
    assert waits == [60, 10, 10, None]


def test_already_finished_optimizer_is_only_reaped(monkeypatch):
    """A completed child receives no signal and no additional grace delay."""
    signals, waits = [], []
    monkeypatch.setattr(cloud_worker.os, 'killpg', lambda *args: signals.append(args))
    cloud_worker.stop_process(SimpleNamespace(pid=123, poll=lambda: 0,
                                             wait=lambda **kwargs: waits.append(kwargs)))
    assert not signals and waits == [{}]


def test_stop_rpc_remains_independent_of_a_draining_child(monkeypatch, tmp_path, capsys):
    """Repeated RPCs acknowledge immediately while the owner awaits its child."""
    entered, release = threading.Event(), threading.Event()
    signals, failures = [], []
    monkeypatch.setenv('PBGUI_WORKER_RUNTIME', 'pb9')
    monkeypatch.setattr(cloud_worker, 'ROOT', tmp_path)
    monkeypatch.setattr(cloud_worker.sys, 'argv', ['worker', 'stop'])
    monkeypatch.setattr(cloud_worker.os, 'umask', lambda _: None)
    monkeypatch.setattr(cloud_worker.os, 'killpg', lambda *args: signals.append(args))

    def wait(timeout=None):
        """Hold the owner's long wait until the independent RPCs finish."""
        if timeout is not None:
            entered.set()
            assert release.wait(2)
        return 130

    def owner():
        """Collect thread failures instead of losing assertions in a thread."""
        try:
            cloud_worker.stop_process(SimpleNamespace(pid=123, poll=lambda: None, wait=wait))
        except BaseException as exc:
            failures.append(exc)

    thread = threading.Thread(target=owner)
    thread.start()
    try:
        assert entered.wait(1)
        cloud_worker.main()
        cloud_worker.main()
        assert not release.is_set() and thread.is_alive()
        assert (tmp_path/'stop').is_file()
        assert capsys.readouterr().out.count('"stop_requested":true') == 2
        assert signals == [(123, signal.SIGINT)]
    finally:
        release.set()
        thread.join(2)
    assert not thread.is_alive() and not failures
