"""Tests for the detached PB8 backtest status runner."""

from __future__ import annotations

import json
import os
import sys
from types import SimpleNamespace

import pytest

import pb8_backtest_runner


def test_runner_persists_pb8_cli_exit_status(tmp_path, monkeypatch) -> None:
    """The runner should publish the exact CLI return code for queue recovery."""
    state = tmp_path / "state" / "job.json"
    ownership = tmp_path / "job.pid"
    ready = tmp_path / "state" / "job.ready"
    captured = {}

    async def fake_main():
        captured["argv"] = list(sys.argv)
        return 7

    class Lease:
        def release(self):
            captured["released"] = True

    monkeypatch.setattr(pb8_backtest_runner.importlib, "import_module", lambda name: SimpleNamespace(main=fake_main) if name == "backtest" else None)
    monkeypatch.setattr(pb8_backtest_runner, "acquire_master_runtime_lock", lambda _path: Lease())
    monkeypatch.setattr(
        pb8_backtest_runner.psutil,
        "Process",
        lambda _pid: SimpleNamespace(create_time=lambda: 123.0),
    )

    returncode = pb8_backtest_runner.main(
        [
            "backtest",
            str(state),
            str(ownership),
            str(ready),
            "/venv_pb8/bin/passivbot",
            "/pb8",
            "/queue/backtest.json",
        ]
    )

    payload = json.loads(state.read_text(encoding="utf-8"))
    assert returncode == 7
    assert payload["returncode"] == 7
    assert captured == {
        "argv": ["/venv_pb8/bin/passivbot", "/queue/backtest.json"],
        "released": True,
    }
    assert ready.read_text(encoding="utf-8") == f"{os.getpid()}\n"
    from linux_process_identity import capture_identity_fields
    assert json.loads(ownership.read_text(encoding="utf-8")) == {"pid": os.getpid(), "create_time": 123.0, **capture_identity_fields(os.getpid())}


def test_runner_persists_system_exit_status(tmp_path, monkeypatch) -> None:
    """PB8 SystemExit paths still publish durable completion state."""
    state = tmp_path / "state.json"
    ownership = tmp_path / "job.pid"
    ready = tmp_path / "ready"

    async def exit_main():
        raise SystemExit(3)

    monkeypatch.setattr(pb8_backtest_runner.importlib, "import_module", lambda _name: SimpleNamespace(main=exit_main))
    monkeypatch.setattr(pb8_backtest_runner, "acquire_master_runtime_lock", lambda _path: SimpleNamespace(release=lambda: None))
    monkeypatch.setattr(pb8_backtest_runner.psutil, "Process", lambda _pid: SimpleNamespace(create_time=lambda: 123.0))

    returncode = pb8_backtest_runner.main([
        "backtest", str(state), str(ownership), str(ready), "/cli", "/pb8", "/config.json"
    ])

    assert returncode == 3
    assert json.loads(state.read_text(encoding="utf-8"))["returncode"] == 3


def test_runner_logs_exception_and_persists_error(tmp_path, monkeypatch, capsys):
    """A failed suite produces visible stderr as well as durable error details."""
    state = tmp_path / 'state.json'
    messages = []

    async def fail_main():
        raise ValueError('suite mode does not support asymmetric live.approved_coins')

    monkeypatch.setattr(pb8_backtest_runner.importlib, 'import_module', lambda _: SimpleNamespace(main=fail_main))
    monkeypatch.setattr(pb8_backtest_runner, 'acquire_master_runtime_lock', lambda _: SimpleNamespace(release=lambda: None))
    monkeypatch.setattr(pb8_backtest_runner.psutil, 'Process', lambda _: SimpleNamespace(create_time=lambda: 123.0))
    monkeypatch.setattr(pb8_backtest_runner, '_log', lambda *args, **kwargs: messages.append((args, kwargs)))
    original_argv = sys.argv[:]
    code = pb8_backtest_runner.main(['backtest', str(state), str(tmp_path / 'pid'), str(tmp_path / 'ready'), '/cli', '/pb8', '/config'])
    assert code == 1
    assert sys.argv == original_argv
    assert 'ValueError: suite mode does not support asymmetric' in capsys.readouterr().err
    assert json.loads(state.read_text())['error'].startswith('ValueError:')
    assert 'Traceback' in messages[0][1]['meta']['traceback']


@pytest.mark.parametrize('conflicts', [1, 4])
def test_pb9_runner_retries_preparation_and_publishes_only_verified_success(tmp_path, monkeypatch, conflicts):
    """The real runner retains one job/PID and publishes the final outcome after bounded retries."""
    import pb9_backtest_retry
    import pb9_backtest_runtime

    class SourceChanged(RuntimeError):
        """Native preparation conflict, isolated from installed bot modules."""

    attempts = []
    publications = []

    async def prepare(config, exchange):
        attempts.append(exchange)
        if len(attempts) <= conflicts:
            raise SourceChanged('data changed')
        return 'verified'

    async def main():
        assert await module.prepare_hlcvs_mss({}, 'combined') == 'verified'
        return 0

    async def sleep(delay):
        return None

    module = SimpleNamespace(main=main, prepare_hlcvs_mss=prepare, ExternalSourceChangedError=SourceChanged)
    monkeypatch.setattr(pb8_backtest_runner.importlib, 'import_module', lambda _: module)
    monkeypatch.setattr(pb8_backtest_runner, 'acquire_master_runtime_lock', lambda _: SimpleNamespace(release=lambda: None))
    monkeypatch.setattr(pb9_backtest_runtime, 'prepare_native_import', lambda *args: None)
    monkeypatch.setattr(pb9_backtest_runtime, 'publish_result_source', publications.append)
    monkeypatch.setattr(pb8_backtest_runner, '_log', lambda *args, **kwargs: None)
    monkeypatch.setattr(pb9_backtest_retry, '_log', lambda *args, **kwargs: None)
    monkeypatch.setattr(pb9_backtest_retry.asyncio, 'sleep', sleep)
    state = tmp_path / 'state.json'
    code = pb8_backtest_runner.main(['backtest', str(state), str(tmp_path / 'pid'),
                                    str(tmp_path / 'ready'), '/cli', '/pb9', '/config'], runtime='v9')
    payload = json.loads(state.read_text())
    assert code == payload['returncode'] == (0 if conflicts == 1 else 1)
    assert len(attempts) == (2 if conflicts == 1 else 4)
    assert len(publications) == (1 if conflicts == 1 else 0)
    assert ('error' in payload) is (conflicts == 4)
    assert module.prepare_hlcvs_mss is prepare
