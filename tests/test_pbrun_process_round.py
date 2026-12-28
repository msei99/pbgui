"""Offline regressions for bounded PB8/PB9 process observation and fresh actions."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import threading
from types import SimpleNamespace

import psutil
import pytest

from backend.services import PBRun as pbrun


def _runner(tmp_path, generation=8):
    """Build a process-only runner without reading credentials or real runtime data."""
    cls = pbrun.RunV8 if generation == 8 else pbrun.RunV9
    runner = cls()
    runner.pbgdir, runner.name, runner.user = tmp_path, "node", "fixture"
    runner.path = str(tmp_path / f"data/run_v{generation}/fixture")
    runner.bind_runtime(str(tmp_path / f"source{generation}"), str(tmp_path / f"venv{generation}/bin/python"))
    return runner


def _process(runner):
    """Model mutable kernel identity and command evidence without any real process."""
    state = {"argv": runner.command, "cwd": runner.source_dir, "created": 100.0, "alive": True}
    process = SimpleNamespace(
        pid=99123,
        cmdline=lambda: state["argv"],
        cwd=lambda: state["cwd"],
        create_time=lambda: state["created"],
        is_running=lambda: state["alive"],
        memory_full_info=lambda: SimpleNamespace(rss=1024, uss=512),
        cpu_percent=lambda: 0,
    )
    return process, state


def test_eleven_idle_configs_share_one_system_scan_per_round(tmp_path, monkeypatch):
    """PB8/PB9 supervision reads each unrelated command once, not once per stored config."""
    reads, scans = [], []

    class Unrelated:
        """Represent one of the many non-bot system processes."""

        def cmdline(self):
            """Count kernel command-line reads."""
            reads.append(1)
            return ["unrelated"]

    def process_iter():
        """Count full process-table enumerations."""
        scans.append(1)
        return iter(Unrelated() for _ in range(480))

    run = pbrun.PBRun.__new__(pbrun.PBRun)
    run.pbgdir, run.name = tmp_path, "node"
    for generation, count in ((8, 10), (9, 1)):
        root = tmp_path / f"data/run_v{generation}"
        for index in range(count):
            directory = root / f"fixture-{index}"
            directory.mkdir(parents=True)
            (directory / "config.json").write_text("{}")
        setattr(run, f"v{generation}_path", str(root))
        setattr(run, f"pb{generation}_ready", True)
        setattr(run, f"pb{generation}dir", str(tmp_path / f"source{generation}"))
        setattr(run, f"pb{generation}venv", str(tmp_path / f"venv{generation}/bin/python"))
        setattr(run, f"run_v{generation}", [])
    monkeypatch.setattr(pbrun.psutil, "process_iter", process_iter)
    monkeypatch.setattr(pbrun.RunV8, "load", lambda self: False)
    monkeypatch.setattr(pbrun.RunV9, "load", lambda self: False)

    for expected in (1, 2):
        with pbrun._native_process_round():
            run.watch_v8()
            run.watch_v9()
        assert len(scans) == expected
        assert len(reads) == 480 * expected
    assert len(run.run_v8) == 10
    assert len(run.run_v9) == 1
    assert pbrun._NATIVE_PROCESS_ROUND.get() is None


@pytest.mark.parametrize("generation", [8, 9])
def test_explicit_absence_does_not_trigger_a_second_lookup(tmp_path, monkeypatch, generation):
    """An invalid or disabled instance with no observed process requires no stop search."""
    runner = _runner(tmp_path, generation)
    scans = []
    monkeypatch.setattr(pbrun.psutil, "process_iter", lambda: scans.append(1) or iter(()))
    monkeypatch.setattr(runner, "load", lambda: False)
    runner.watch()
    assert len(scans) == 1
    monkeypatch.setattr(runner, "pid", lambda: pytest.fail("Explicit absence must not search again"))
    runner.stop(None)


@pytest.mark.parametrize("generation", [8, 9])
def test_new_process_is_visible_to_fresh_lookup_inside_same_round(tmp_path, monkeypatch, generation):
    """Start confirmation and manual operations bypass an earlier empty observation."""
    runner = _runner(tmp_path, generation)
    process, _ = _process(runner)
    visible = []
    monkeypatch.setattr(pbrun.psutil, "process_iter", lambda: iter(visible))
    with pbrun._native_process_round():
        assert runner.pid(use_inventory=True) is None
        visible.append(process)
        assert runner.pid() is process
        assert runner.is_running() is True
        assert runner.pid(use_inventory=True) is None
    with pbrun._native_process_round():
        assert runner.pid(use_inventory=True) is process


@pytest.mark.parametrize("generation", [8, 9])
@pytest.mark.parametrize("changed", ["argv", "cwd", "created", "cached_creation_reused_pid"])
def test_changed_process_identity_cannot_authorize_stop(tmp_path, monkeypatch, generation, changed):
    """Round candidates never bypass command, cwd, birth-time or reused-PID checks."""
    runner = _runner(tmp_path, generation)
    process, state = _process(runner)
    monkeypatch.setattr(pbrun.psutil, "process_iter", lambda: iter((process,)))
    monkeypatch.setattr(pbrun.os, "killpg", lambda *args: pytest.fail("Changed process must not be signalled"))
    monkeypatch.setattr(process, "send_signal", lambda *args: pytest.fail("Changed process must not be signalled"), raising=False)
    with pbrun._native_process_round():
        observed = runner.pid(use_inventory=True)
        assert observed is process
        if changed == "argv":
            state["argv"] = ["unrelated"]
        elif changed == "cwd":
            state["cwd"] = str(tmp_path / "other")
        elif changed == "created":
            # Simulate identity changing between observation and the signal guard.
            created = iter((100.0, 101.0))
            monkeypatch.setattr(process, "create_time", lambda: next(created, 101.0))
        else:
            # Real psutil caches create_time; is_running detects PID reuse anyway.
            state["alive"] = False
        runner.stop(observed)


def test_command_changes_and_disappeared_candidates_are_rechecked(tmp_path, monkeypatch):
    """A retained candidate must match fresh command evidence on every observation."""
    runner = _runner(tmp_path)
    process, state = _process(runner)
    monkeypatch.setattr(pbrun.psutil, "process_iter", lambda: iter((process,)))
    with pbrun._native_process_round():
        assert runner.pid(use_inventory=True) is process
        state["argv"] = ["unrelated"]
        assert runner.pid(use_inventory=True) is None

        def disappeared():
            """Represent a process exiting after inventory collection."""
            raise psutil.NoSuchProcess(process.pid)

        monkeypatch.setattr(process, "cmdline", disappeared)
        assert runner.pid(use_inventory=True) is None


def test_failed_scan_releases_round_and_retries_next_round(monkeypatch):
    """An interrupted enumeration retains neither partial inventory nor a live owner."""
    def fail():
        """Simulate an enumeration failure."""
        raise OSError("isolated failure")

    monkeypatch.setattr(pbrun.psutil, "process_iter", fail)
    with pytest.raises(OSError):
        with pbrun._native_process_round():
            pbrun._native_process_candidates()
    assert pbrun._NATIVE_PROCESS_ROUND.get() is None
    monkeypatch.setattr(pbrun.psutil, "process_iter", lambda: iter(()))
    with pbrun._native_process_round():
        assert pbrun._native_process_candidates() == ()


def test_concurrent_rounds_have_independent_ownership(monkeypatch):
    """Separate supervisor/API threads cannot inherit each other's negative inventory."""
    barrier = threading.Barrier(2)
    scans = []
    monkeypatch.setattr(pbrun.psutil, "process_iter", lambda: scans.append(threading.get_ident()) or iter(()))

    def round_work():
        """Keep two rounds active together while reading each inventory twice."""
        with pbrun._native_process_round():
            barrier.wait(timeout=5)
            assert pbrun._native_process_candidates() == ()
            assert pbrun._native_process_candidates() == ()

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(round_work) for _ in range(2)]
        for future in futures:
            future.result(timeout=5)
    assert len(scans) == len(set(scans)) == 2
    assert pbrun._NATIVE_PROCESS_ROUND.get() is None
