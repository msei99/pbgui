"""
Comprehensive unit tests for PBRun.py runtime filtering behavior.

These tests focus on the most critical migration path:
- DynamicIgnore.watch() must use mapping-based CoinData.filter_mapping()

All tests are isolated and avoid live exchange/API dependencies.
"""

import sys
import importlib.util
import json
import io
import subprocess
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest


# Ensure project root is on path
ROOT_DIR = Path(__file__).parent.parent.resolve()
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from master.cluster_state import build_config_manifest, compute_config_manifest_hash, default_cluster_root, ensure_local_identity


# Load real PBCoinData module first, then inject into sys.modules so PBRun
# resolves the real CoinData class (tests/conftest may preload a lightweight mock).
pbcoindata_path = ROOT_DIR / "backend/services/PBCoinData.py"
pbcoindata_spec = importlib.util.spec_from_file_location("PBCoinData", pbcoindata_path)
PBCoinData_mod = importlib.util.module_from_spec(pbcoindata_spec)
pbcoindata_spec.loader.exec_module(PBCoinData_mod)
sys.modules["backend.services.PBCoinData"] = PBCoinData_mod

# Import PBRun from real module path
pbrun_path = ROOT_DIR / "backend/services/PBRun.py"
pbrun_spec = importlib.util.spec_from_file_location("PBRun_real", pbrun_path)
PBRun_mod = importlib.util.module_from_spec(pbrun_spec)
pbrun_spec.loader.exec_module(PBRun_mod)

DynamicIgnore = PBRun_mod.DynamicIgnore



@pytest.mark.parametrize("binary", [False, True])
def test_stderr_reader_preserves_timestamp_filter_and_decoding(tmp_path, binary):
    """Raw diagnostics retain UTC prefixes, replacement decoding and filtering."""
    lines = ["  raw message  \n", " \n", "2026-10-31T12:34:56Z existing log\n"]
    pipe = io.BytesIO(b"".join(line.encode() for line in lines) + b"bad \xff\n") if binary else io.StringIO("".join(lines))
    logfile = tmp_path / "diagnostic.log"

    PBRun_mod._ts_wrap_stderr(pipe, str(logfile))

    written = logfile.read_text().splitlines()
    assert len(written) == (2 if binary else 1)
    for line in written:
        assert line[4] == "-" and line[7] == "-" and line[10] == "T" and line[19:21] == "Z "
    assert written[0][21:] == "raw message"
    if binary:
        assert written[1][21:] == "bad \ufffd"
    assert pipe.closed


def test_stderr_reader_skips_empty_and_filtered_output_without_opening_log(tmp_path, monkeypatch):
    """Lazy opening needs no empty file and supports iterators without close()."""
    def unexpected_open(*_args, **_kwargs):
        """Fail if filtered output triggers diagnostic file access."""
        pytest.fail("Filtered output must not open a diagnostic log")

    monkeypatch.setattr(PBRun_mod, "open", unexpected_open, raising=False)
    PBRun_mod._ts_wrap_stderr(iter(("\n", "2026-10-31T12:34:56Z existing\n")), str(tmp_path / "absent.log"))
    assert not (tmp_path / "absent.log").exists()


@pytest.mark.parametrize("stage", ["open", "write", "short_write", "encode", "format"])
@pytest.mark.parametrize("error_type", [OSError, ValueError])
def test_stderr_reader_recovers_log_without_pausing_drain(tmp_path, monkeypatch, stage, error_type):
    """Sink failures drop lines, throttle by monotonic time and recover later."""
    now = [100.0]
    opened_at = []
    consumed = []
    failed_closes = []
    logfile = tmp_path / "recovered.log"
    real_open = open
    real_datetime = PBRun_mod.datetime

    class FailedLog:
        """Model a failed unbuffered sink, including a failing close."""
        def write(self, _payload):
            """Raise a write failure or return a partial write."""
            if stage == "short_write":
                return 1
            raise error_type("diagnostic write failure")

        def close(self):
            """Record and fail cleanup without stopping pipe consumption."""
            failed_closes.append(True)
            raise error_type("diagnostic close failure")

    class Clock:
        """Fail timestamp formatting once, then use the real UTC clock."""
        calls = 0

        @classmethod
        def utcnow(cls):
            """Exercise timestamp failure inside the sink error boundary."""
            cls.calls += 1
            if cls.calls == 1:
                raise error_type("diagnostic timestamp failure")
            return real_datetime.utcnow()

    def diagnostic_open(path, mode, *, buffering):
        """Fail the first open/sink, then open a real isolated log."""
        assert (path, mode, buffering) == (str(logfile), "ab", 0)
        opened_at.append(now[0])
        if len(opened_at) == 1:
            if stage == "open":
                raise error_type("diagnostic open failure")
            return FailedLog()
        return real_open(path, mode, buffering=buffering)

    def output():
        """Advance a fake monotonic clock while recording every consumed line."""
        for timestamp, line in [(100.0, "\ud800\n" if stage == "encode" else "lost first\n"),
                                (129.0, "lost during cooldown\n"), (130.0, "recovered\n")]:
            now[0] = timestamp
            consumed.append(line)
            yield line

    monkeypatch.setattr(PBRun_mod, "monotonic", lambda: now[0])
    monkeypatch.setattr(PBRun_mod, "open", diagnostic_open, raising=False)
    if stage == "format":
        monkeypatch.setattr(PBRun_mod, "datetime", Clock)

    PBRun_mod._ts_wrap_stderr(output(), str(logfile))

    assert len(consumed) == 3
    assert opened_at == [100.0, 130.0]
    assert logfile.read_text().splitlines()[0][21:] == "recovered"
    assert len(logfile.read_text().splitlines()) == 1
    assert failed_closes == ([] if stage == "open" else [True])


@pytest.mark.parametrize("read_error", [None, OSError("pipe read failure"), ValueError("closed pipe"),
                                        UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid")])
@pytest.mark.parametrize("close_error", [OSError, ValueError])
def test_stderr_reader_closes_owned_handles_on_eof_and_read_errors(monkeypatch, read_error, close_error):
    """EOF and terminal read/decode errors quietly release both owned handles."""
    closed = []

    class Log:
        """Track log cleanup independently of pipe cleanup."""
        def write(self, payload):
            """Accept the first diagnostic before a terminal read failure."""
            return len(payload)

        def close(self):
            """A failed log close must not prevent pipe close."""
            closed.append("log")
            raise close_error("log close failure")

    class Pipe:
        """Yield one line and then EOF or a terminal read failure."""
        def __iter__(self):
            """Exercise a failure originating in iteration, not in the sink."""
            yield "raw diagnostic\n"
            if read_error is not None:
                raise read_error

        def close(self):
            """Record a pipe close even when closing itself fails."""
            closed.append("pipe")
            raise close_error("pipe close failure")

    monkeypatch.setattr(PBRun_mod, "open", lambda *_args, **_kwargs: Log(), raising=False)
    PBRun_mod._ts_wrap_stderr(Pipe(), "unused.log")
    assert closed == ["log", "pipe"]


@pytest.mark.parametrize("merged", [False, True], ids=["pb7_stderr", "pb8_merged"])
@pytest.mark.parametrize("failure", ["open", "write_enospc"])
def test_stderr_reader_drains_real_child_beyond_pipe_capacity(tmp_path, monkeypatch, merged, failure):
    """A synthetic child finishes large output despite a failed diagnostic sink."""
    line_count = 16384
    line_size = 1024
    child_code = (
        "import os, sys\n"
        "merged = sys.argv[1] == '1'\n"
        "for i in range(16384):\n"
        "    fd = 1 if merged and i % 2 == 0 else 2\n"
        "    line = (b'out' if fd == 1 else b'err') + b'x' * 1020 + b'\\n'\n"
        "    os.write(fd, line)\n"
    )
    errors = []
    opened = []
    closed = []
    counts = {"lines": 0, "chars": 0, "out": 0, "err": 0}

    class FailedLog:
        """Surface ENOSPC immediately and exercise failing close isolation."""
        def write(self, _payload):
            """A full diagnostic filesystem must not stop draining."""
            raise OSError(28, "No space left on device")

        def close(self):
            """A second sink failure must not stop draining either."""
            closed.append("log")
            raise OSError(28, "No space left on device")

    def diagnostic_open(*_args, **_kwargs):
        """Touch no filesystem while injecting a persistent sink failure."""
        opened.append(True)
        if failure == "open":
            raise OSError(28, "No space left on device")
        return FailedLog()

    proc = subprocess.Popen(
        [sys.executable, "-c", child_code, "1" if merged else "0"],
        cwd=tmp_path, stdout=subprocess.PIPE if merged else subprocess.DEVNULL,
        stderr=subprocess.STDOUT if merged else subprocess.PIPE, text=True,
    )
    pipe = proc.stdout if merged else proc.stderr
    assert pipe is not None

    class CountingPipe:
        """Count the complete child output without retaining its contents."""
        def __iter__(self):
            """Count all output, including both merged PB8 channels."""
            for line in pipe:
                counts["lines"] += 1
                counts["chars"] += len(line)
                counts[line[:3]] += 1
                yield line

        def close(self):
            """The reader owns and releases its pipe at EOF."""
            closed.append("pipe")
            pipe.close()

    def read_output():
        """Record reader exceptions for assertions in the owning test thread."""
        try:
            PBRun_mod._ts_wrap_stderr(CountingPipe(), str(tmp_path / "unused.log"))
        except Exception as exc:
            errors.append(exc)

    reader = threading.Thread(target=read_output, daemon=True)
    try:
        try:
            import fcntl
        except ImportError:
            pass
        else:
            capacity = fcntl.fcntl(pipe.fileno(), fcntl.F_GETPIPE_SZ)
            assert line_count * line_size >= capacity * 16
        monkeypatch.setattr(PBRun_mod, "monotonic", lambda: 100.0)
        monkeypatch.setattr(PBRun_mod, "open", diagnostic_open, raising=False)
        reader.start()
        assert proc.wait(timeout=10) == 0
        reader.join(timeout=5)
        assert not reader.is_alive(), "Reader did not finish after child EOF"
        assert not errors
        assert counts == {"lines": line_count, "chars": line_count * line_size,
                          "out": line_count // 2 if merged else 0,
                          "err": line_count // 2 if merged else line_count}
        assert opened == [True]
        assert closed == (["pipe"] if failure == "open" else ["log", "pipe"])
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)
        if reader.ident is not None:
            reader.join(timeout=5)
        # Never close a TextIO pipe from another thread while it is reading.
        if not reader.is_alive():
            pipe.close()
        assert not reader.is_alive(), "Synthetic reader could not be cleaned up"


def test_pbrun_startup_uses_one_canonical_ini_snapshot(tmp_path, monkeypatch) -> None:
    """PBRun startup reads all restart-required values from one canonical generation."""
    ini_path = tmp_path / "config" / "pbgui.ini"
    ini_path.parent.mkdir()
    ini_path.write_text(
        "[main]\npbname = snapshot-node\npb7dir = /srv/pb7\npb7venv = /srv/venv/bin/python\n",
        encoding="utf-8",
    )
    workdir = tmp_path / "workdir"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    monkeypatch.setattr(PBRun_mod.pbgui_purefunc, "pbgui_ini_path", lambda: ini_path)
    monkeypatch.setattr(PBRun_mod, "CoinData", lambda: SimpleNamespace())
    calls = []
    real_loader = PBRun_mod.pbgui_purefunc.load_ini_snapshot

    def capture_snapshot():
        calls.append(True)
        return real_loader()

    monkeypatch.setattr(PBRun_mod.pbgui_purefunc, "load_ini_snapshot", capture_snapshot)

    run = PBRun_mod.PBRun()

    assert (run.name, run.pb7dir, run.pb7venv) == (
        "snapshot-node",
        "/srv/pb7",
        "/srv/venv/bin/python",
    )
    assert calls == [True]


def test_find_high_memory_bot_uses_run_v7_process_memory() -> None:
    """PBRun must rank bots by stats attached to RunV7, not monitor payloads."""
    run = PBRun_mod.PBRun.__new__(PBRun_mod.PBRun)
    actual_low = SimpleNamespace(
        memory=SimpleNamespace(rss=10, uss=5),
        monitor=SimpleNamespace(memory=SimpleNamespace(rss=1000, uss=1000)),
    )
    actual_high = SimpleNamespace(
        memory=SimpleNamespace(rss=100, uss=50),
        monitor=SimpleNamespace(memory=SimpleNamespace(rss=1, uss=1)),
    )
    run.run_v7 = [actual_low, actual_high]

    assert run.find_high_memory_bot() is actual_high


def _write_v7_config(instance_dir: Path, *, enabled_on: str = "test-vps", version: int = 3) -> None:
    """Write a minimal PB7 config with PBGui metadata."""

    instance_dir.mkdir(parents=True, exist_ok=True)
    payload = {"pbgui": {"enabled_on": enabled_on, "version": version}, "live": {}}
    (instance_dir / "config.json").write_text(json.dumps(payload), encoding="utf-8")


def _write_cluster_desired(
    pbgdir: Path,
    instance_dir: Path,
    *,
    desired_state: str = "running",
    assigned_node_id: str | None = None,
    assigned_host: str | None = None,
    manifest_hash: str | None = None,
    version: str = "3",
) -> dict:
    """Create local Cluster Sync identity and desired state for one instance."""

    cluster_root = pbgdir / "data" / "cluster"
    identity = ensure_local_identity(cluster_root, pbname="test-vps", node_id=assigned_node_id)
    active_manifest_hash = manifest_hash or compute_config_manifest_hash(build_config_manifest(instance_dir))
    desired = {
        "schema_version": 1,
        "cluster_id": identity["cluster_id"],
        "generated_at": 1,
        "instances": {
            instance_dir.name: {
                "version": version,
                "desired_state": desired_state,
                "assigned_host": assigned_host or identity["node_id"],
                "config_manifest_hash": active_manifest_hash,
                "updated_by": identity["node_id"],
                "updated_at": 1,
                "conflicted": False,
            }
        },
        "tombstones": {},
    }
    (cluster_root / "desired_state.json").write_text(json.dumps(desired, indent=4), encoding="utf-8")
    return identity


def _make_cluster_runv7(pbgdir: Path, instance_name: str = "bot-a") -> PBRun_mod.RunV7:
    """Build a loaded RunV7 instance for Cluster Sync gate tests."""

    instance_dir = pbgdir / "data" / "run_v7" / instance_name
    _write_v7_config(instance_dir)
    rv7 = PBRun_mod.RunV7()
    rv7.path = str(instance_dir)
    rv7.user = instance_name
    rv7.name = "test-vps"
    rv7.pb7dir = str(pbgdir / "pb7")
    rv7.pb7venv = "/usr/bin/python3"
    rv7.pbgdir = str(pbgdir)
    assert rv7.load() is True
    return rv7


class _LegacyAccessError(RuntimeError):
    """Raised when legacy CoinData list attributes are accessed."""


class FakeCoinData:
    """Minimal CoinData double used to validate filter_mapping-based runtime behavior."""

    def __init__(self):
        self.exchange = "binance"
        self.market_cap = 50
        self.vol_mcap = 7.5
        self.only_cpt = True
        self.notices_ignore = True
        self.tags = []
        self.calls = []

    @property
    def approved_coins(self):
        raise _LegacyAccessError("Legacy approved_coins must not be used in DynamicIgnore.watch")

    @property
    def ignored_coins(self):
        raise _LegacyAccessError("Legacy ignored_coins must not be used in DynamicIgnore.watch")

    def list_symbols(self):
        raise _LegacyAccessError("Legacy list_symbols must not be used in DynamicIgnore.watch")

    def filter_mapping(
        self,
        exchange,
        market_cap_min_m,
        vol_mcap_max,
        only_cpt,
        notices_ignore,
        tags,
        active_only,
        quote_filter,
        use_cache,
    ):
        self.calls.append(
            {
                "exchange": exchange,
                "market_cap_min_m": market_cap_min_m,
                "vol_mcap_max": vol_mcap_max,
                "only_cpt": only_cpt,
                "notices_ignore": notices_ignore,
                "tags": tags,
                "active_only": active_only,
                "quote_filter": quote_filter,
                "use_cache": use_cache,
            }
        )

        # First call: availability set
        if market_cap_min_m == 0 and vol_mcap_max == float("inf"):
            return ["BTC", "ETH", "SOL"], []

        # Second call: actual filtered result
        return ["BTC", "SOL"], ["ETH"]


class FakeCoinDataIgnoredOnlyChange(FakeCoinData):
    """CoinData double where only ignored set changes across watch cycles."""

    def __init__(self):
        super().__init__()
        self._cycle = 0

    def filter_mapping(
        self,
        exchange,
        market_cap_min_m,
        vol_mcap_max,
        only_cpt,
        notices_ignore,
        tags,
        active_only,
        quote_filter,
        use_cache,
    ):
        self.calls.append(
            {
                "exchange": exchange,
                "market_cap_min_m": market_cap_min_m,
                "vol_mcap_max": vol_mcap_max,
                "only_cpt": only_cpt,
                "notices_ignore": notices_ignore,
                "tags": tags,
                "active_only": active_only,
                "quote_filter": quote_filter,
                "use_cache": use_cache,
            }
        )

        if market_cap_min_m == 0 and vol_mcap_max == float("inf"):
            # availability shrinks on second cycle, while filtered approved stays constant
            self._cycle += 1
            if self._cycle == 1:
                return ["BTC", "ETH", "SOL"], []
            return ["BTC", "ETH"], []

        # runtime filtered sets keep approved stable; ignored changes only due availability delta
        return ["BTC"], ["ETH"]


class TestDynamicIgnoreRuntime:
    """Tests for mapping-based dynamic ignore behavior in PBRun runtime."""

    def test_hip3_dexes_through_real_coindata_filter(self, tmp_path, monkeypatch):
        """Dynamic Ignore preserves all active DEXes and reacts to mapping changes."""
        monkeypatch.chdir(tmp_path)
        coindata = object.__new__(PBCoinData_mod.CoinData)
        coindata._exchange = "hyperliquid"
        coindata._market_cap = 0
        coindata._vol_mcap = float("inf")
        coindata._only_cpt = False
        coindata._notices_ignore = False
        coindata._tags = []
        rows = [{"coin": f"{dex.upper()}-FOOUSD", "quote": "USDC", "active": True, "swap": True,
                 "linear": True, "open_interest": 100, "is_hip3": True, "dex": dex}
                for dex in ["xyz", "para", "mkts", "flx", "newdex"]]
        monkeypatch.setattr(coindata, "load_mapping", lambda **_: rows)
        monkeypatch.setattr(PBRun_mod, "CoinData", lambda: coindata)
        di = DynamicIgnore()
        di.path = str(tmp_path)
        saves = []
        monkeypatch.setattr(di, "save", lambda: saves.append(True))
        di.ignored_coins_long = ["PARA-FOOUSD"]
        assert di.watch() is True
        assert di.approved_coins == ["FLX-FOOUSD", "MKTS-FOOUSD", "NEWDEX-FOOUSD", "XYZ-FOOUSD"]
        assert di.ignored_coins == ["PARA-FOOUSD"]
        assert di.watch() is False
        rows[2]["active"] = False
        assert di.watch() is True
        assert "MKTS-FOOUSD" not in di.approved_coins
        assert di.ignored_coins == ["PARA-FOOUSD"]
        assert len(saves) == 2

    def test_watch_uses_mapping_filters_and_updates_lists(self, monkeypatch):
        """watch() computes approved/ignored via filter_mapping and saves on approved changes.

        Manual _long/_short lists are preserved regardless of listing status
        (to avoid endless remove/re-add loops for delisted coins).
        """
        di = DynamicIgnore()
        di.coindata = FakeCoinData()
        di.path = "dummy"
        di.ignored_coins_long = ["SOL"]
        di.ignored_coins_short = ["DOGE"]  # not in available set but preserved as manual
        di.approved_coins_long = ["ETH"]
        di.approved_coins_short = ["XRP"]  # not in available set but preserved as manual

        save_calls = {"count": 0}

        def _save_stub():
            save_calls["count"] += 1

        monkeypatch.setattr(di, "save", _save_stub)

        changed = di.watch()

        assert changed is True, "First run should detect changes and persist dynamic lists"
        assert save_calls["count"] == 1, "save() should be called when approved list changes"
        # XRP preserved from manual approved but not in ignored → stays in approved
        assert di.approved_coins == ["BTC", "XRP"], \
            "Manual approved symbols preserved even outside available set; ignored-priority removes overlapping"
        # DOGE preserved from manual ignored even outside available set
        assert di.ignored_coins == ["DOGE", "ETH", "SOL"], \
            "Manual ignored symbols preserved regardless of listing status"
        assert len(di.coindata.calls) == 2, "watch() should call filter_mapping twice"

        availability_call = di.coindata.calls[0]
        runtime_call = di.coindata.calls[1]

        assert availability_call["active_only"] is True
        assert availability_call["market_cap_min_m"] == 0
        assert availability_call["vol_mcap_max"] == float("inf")

        assert runtime_call["active_only"] is True
        assert runtime_call["market_cap_min_m"] == 50
        assert runtime_call["vol_mcap_max"] == 7.5
        assert runtime_call["only_cpt"] is True
        assert runtime_call["notices_ignore"] is True

    def test_watch_no_change_returns_false(self, monkeypatch):
        """watch() returns False and does not save when lists are unchanged."""
        di = DynamicIgnore()
        di.coindata = FakeCoinData()
        di.path = "dummy"

        save_calls = {"count": 0}

        def _save_stub():
            save_calls["count"] += 1

        monkeypatch.setattr(di, "save", _save_stub)

        assert di.watch() is True, "Initial run should build lists"
        assert di.watch() is False, "Second run with identical data should be stable"
        assert save_calls["count"] == 1, "No additional save expected on unchanged state"

    def test_watch_ignored_only_change_triggers_save(self, monkeypatch):
        """If only ignored list changes, watch() must still save and return True."""
        di = DynamicIgnore()
        di.coindata = FakeCoinDataIgnoredOnlyChange()
        di.path = "dummy"

        save_calls = {"count": 0}

        def _save_stub():
            save_calls["count"] += 1

        monkeypatch.setattr(di, "save", _save_stub)

        assert di.watch() is True, "Initial run should save"
        assert di.approved_coins == ["BTC"]
        assert di.ignored_coins == ["ETH", "SOL"]

        assert di.watch() is True, "Ignored-only delta must still trigger save"
        assert di.approved_coins == ["BTC"], "Approved should remain unchanged"
        assert di.ignored_coins == ["ETH"], "Ignored should reflect latest filtered set"
        assert save_calls["count"] == 2

    def test_static_ignored_has_priority_over_dynamic_approved(self, tmp_path):
        """Coins in static ignored lists must remain ignored even if dynamically approved."""
        di = DynamicIgnore()
        di.path = str(tmp_path)

        # Dynamic runtime result (from filter_mapping/watch)
        di.approved_coins = ["BTC", "ETH"]
        di.ignored_coins = ["SOL"]

        # Static overrides from multi config
        di.ignored_coins_long = ["ETH"]
        di.ignored_coins_short = []
        di.approved_coins_long = []
        di.approved_coins_short = []

        di.save()

        ignored_file = tmp_path / "ignored_coins.json"
        approved_file = tmp_path / "approved_coins.json"

        ignored_saved = set(__import__("json").loads(ignored_file.read_text(encoding="utf-8")))
        approved_saved = set(__import__("json").loads(approved_file.read_text(encoding="utf-8")))

        assert "ETH" in ignored_saved, "Static ignored coin must be written to ignored_coins.json"
        assert "ETH" not in approved_saved, "Static ignored coin must not remain in approved_coins.json"

    def test_coin_in_static_approved_and_ignored_ignored_wins(self, tmp_path):
        """If a coin is configured in both static approved and static ignored, ignored must win."""
        di = DynamicIgnore()
        di.path = str(tmp_path)

        di.approved_coins = []
        di.ignored_coins = []
        di.approved_coins_long = ["BTC"]
        di.approved_coins_short = []
        di.ignored_coins_long = ["BTC"]
        di.ignored_coins_short = []

        di.save()

        ignored_file = tmp_path / "ignored_coins.json"
        approved_file = tmp_path / "approved_coins.json"

        ignored_saved = set(__import__("json").loads(ignored_file.read_text(encoding="utf-8")))
        approved_saved = set(__import__("json").loads(approved_file.read_text(encoding="utf-8")))

        assert "BTC" in ignored_saved, "Coin must stay in ignored list on conflict"
        assert "BTC" not in approved_saved, "Coin must be removed from approved list on conflict"

    def test_watch_conflict_static_approved_vs_dynamic_ignored_ignored_wins(self, monkeypatch):
        """During watch(), a coin marked ignored by filters must be removed from static approved result."""
        di = DynamicIgnore()
        di.coindata = FakeCoinData()
        di.path = "dummy"
        di.approved_coins_long = ["ETH"]

        save_calls = {"count": 0}

        def _save_stub():
            save_calls["count"] += 1

        monkeypatch.setattr(di, "save", _save_stub)

        assert di.watch() is True
        assert "ETH" in di.ignored_coins, "Dynamic ignored classification must be preserved"
        assert "ETH" not in di.approved_coins, "Ignored must have priority over static approved"
        assert save_calls["count"] == 1

    def test_watch_partition_invariant_all_available_are_classified(self, monkeypatch):
        """After watch(), approved and ignored must be disjoint and cover all available symbols."""

        class FakeCoinDataPartition(FakeCoinData):
            def filter_mapping(
                self,
                exchange,
                market_cap_min_m,
                vol_mcap_max,
                only_cpt,
                notices_ignore,
                tags,
                active_only,
                quote_filter,
                use_cache,
            ):
                if market_cap_min_m == 0 and vol_mcap_max == float("inf"):
                    return ["BTC", "ETH", "SOL", "XRP"], []
                # Missing ETH/SOL/XRP from filtered sets on purpose; safety net should put them into ignored.
                return ["BTC"], []

        di = DynamicIgnore()
        di.coindata = FakeCoinDataPartition()
        di.path = "dummy"

        save_calls = {"count": 0}

        def _save_stub():
            save_calls["count"] += 1

        monkeypatch.setattr(di, "save", _save_stub)

        assert di.watch() is True

        approved_set = set(di.approved_coins)
        ignored_set = set(di.ignored_coins)
        available_set = {"BTC", "ETH", "SOL", "XRP"}

        assert approved_set.isdisjoint(ignored_set), "approved and ignored must never overlap"
        assert approved_set | ignored_set == available_set, "every available symbol must be classified"
        assert save_calls["count"] == 1

    def test_watch_default_ratio_keeps_unknown_cmc_coin_approved(self, monkeypatch):
        """The default ratio view does not classify unavailable CMC metrics as ignored."""

        class FakeCoinDataUnknown(FakeCoinData):
            def filter_mapping(
                self,
                exchange,
                market_cap_min_m,
                vol_mcap_max,
                only_cpt,
                notices_ignore,
                tags,
                active_only,
                quote_filter,
                use_cache,
            ):
                if market_cap_min_m == 0 and (
                    vol_mcap_max == float("inf") or vol_mcap_max >= 10
                ):
                    return ["KNOWN", "UNKNOWN"], []
                return ["KNOWN"], ["UNKNOWN"]

        di = DynamicIgnore()
        di.coindata = FakeCoinDataUnknown()
        di.coindata.market_cap = 0
        di.coindata.vol_mcap = 10
        di.path = "dummy"
        monkeypatch.setattr(di, "save", lambda: None)

        assert di.watch() is True
        assert di.approved_coins == ["KNOWN", "UNKNOWN"]
        assert di.ignored_coins == []

    def test_watch_manual_symbols_outside_available_are_preserved(self, monkeypatch):
        """Manual _long/_short symbols outside available mapping universe are preserved.

        This prevents an endless remove/re-add loop when a coin is delisted but
        still referenced in the user's static ignored/approved lists.
        """

        class FakeCoinDataAvailableSubset(FakeCoinData):
            def filter_mapping(
                self,
                exchange,
                market_cap_min_m,
                vol_mcap_max,
                only_cpt,
                notices_ignore,
                tags,
                active_only,
                quote_filter,
                use_cache,
            ):
                if market_cap_min_m == 0 and vol_mcap_max == float("inf"):
                    return ["BTC", "ETH"], []
                return ["BTC"], ["ETH"]

        di = DynamicIgnore()
        di.coindata = FakeCoinDataAvailableSubset()
        di.path = "dummy"
        di.approved_coins_long = ["DOGE"]   # not in available but manual → preserved
        di.ignored_coins_short = ["XRP"]    # not in available but manual → preserved

        save_calls = {"count": 0}

        def _save_stub():
            save_calls["count"] += 1

        monkeypatch.setattr(di, "save", _save_stub)

        assert di.watch() is True
        assert "DOGE" in di.approved_coins, "Manual approved symbol preserved even outside available set"
        assert "XRP" in di.ignored_coins, "Manual ignored symbol preserved even outside available set"
        assert set(di.approved_coins) == {"BTC", "DOGE"}
        assert set(di.ignored_coins) == {"ETH", "XRP"}
        assert save_calls["count"] == 1

    def test_watch_filter_mapping_error_returns_false_and_keeps_state(self, monkeypatch):
        """watch() must fail safe on CoinData/filter errors (no state change, no save)."""

        class FakeCoinDataError(FakeCoinData):
            def filter_mapping(
                self,
                exchange,
                market_cap_min_m,
                vol_mcap_max,
                only_cpt,
                notices_ignore,
                tags,
                active_only,
                quote_filter,
                use_cache,
            ):
                raise RuntimeError("simulated filter failure")

        di = DynamicIgnore()
        di.coindata = FakeCoinDataError()
        di.path = "dummy"
        di.approved_coins = ["BTC"]
        di.ignored_coins = ["ETH"]

        save_calls = {"count": 0}

        def _save_stub():
            save_calls["count"] += 1

        monkeypatch.setattr(di, "save", _save_stub)

        assert di.watch() is False
        assert di.approved_coins == ["BTC"], "State must remain unchanged on error"
        assert di.ignored_coins == ["ETH"], "State must remain unchanged on error"
        assert save_calls["count"] == 0, "No save expected on error"




class TestDynamicIgnoreHardening:
    """Additional robustness tests for DynamicIgnore IO and input handling."""

    def test_atomic_write_json_cleans_temp_file_on_error(self, tmp_path, monkeypatch):
        """_atomic_write_json() should remove temp file if writing fails."""
        di = DynamicIgnore()
        target = tmp_path / "approved_coins.json"
        tmp_target = target.with_suffix(target.suffix + ".tmp")

        class _BrokenFile:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

            def write(self, *_args, **_kwargs):
                raise OSError("disk full")

        class _BrokenTmpPath:
            def __init__(self, real_path):
                self._real_path = real_path

            def open(self, *args, **kwargs):
                return _BrokenFile()

            def replace(self, *_args, **_kwargs):
                raise AssertionError("replace should not be called after write failure")

            def exists(self):
                return self._real_path.exists()

            def unlink(self, missing_ok=False):
                return self._real_path.unlink(missing_ok=missing_ok)

        original_with_suffix = Path.with_suffix

        def _with_suffix_stub(self, _suffix):
            if self == target:
                tmp_target.parent.mkdir(parents=True, exist_ok=True)
                tmp_target.write_text("partial", encoding="utf-8")
                return _BrokenTmpPath(tmp_target)
            return original_with_suffix(self, _suffix)

        monkeypatch.setattr(Path, "with_suffix", _with_suffix_stub)

        with pytest.raises(OSError, match="disk full"):
            di._atomic_write_json(target, ["BTC"])

        assert not tmp_target.exists(), "Temporary file must be cleaned up on write failure"

    def test_watch_normalizes_mixed_type_inputs(self, monkeypatch):
        """watch() should normalize mixed-type symbol inputs without crashing.

        Non-string values (int, None) are cast to strings via _normalize_symbol_list.
        Manual lists are preserved regardless of available set.
        """

        class FakeCoinDataMixedTypes(FakeCoinData):
            def filter_mapping(
                self,
                exchange,
                market_cap_min_m,
                vol_mcap_max,
                only_cpt,
                notices_ignore,
                tags,
                active_only,
                quote_filter,
                use_cache,
            ):
                if market_cap_min_m == 0 and vol_mcap_max == float("inf"):
                    return ["btc", " ETH ", None, 123], []
                return ["btc", "eth", ""], [None, "eth"]

        di = DynamicIgnore()
        di.coindata = FakeCoinDataMixedTypes()
        di.path = "dummy"
        di.approved_coins_long = ["  btc  ", None, 7]
        di.ignored_coins_short = ["eth", " ", None]

        save_calls = {"count": 0}

        def _save_stub():
            save_calls["count"] += 1

        monkeypatch.setattr(di, "save", _save_stub)

        assert di.watch() is True
        # "7" preserved from manual approved (cast from int); not in ignored → stays
        assert di.approved_coins == ["7", "BTC"], \
            "Manual approved preserved even when cast from non-string types"
        # "123" from available but uncovered → goes to ignored
        assert di.ignored_coins == ["123", "ETH"], \
            "Uncovered available symbols classified as ignored"
        assert save_calls["count"] == 1


class TestV7RuntimeSignature:
    """Tests for direct Cluster/run_v7 polling without status_v7.json."""

    @staticmethod
    def _make_pbrun_stub(tmp_path: Path):
        run = PBRun_mod.PBRun.__new__(PBRun_mod.PBRun)
        run.pbgdir = tmp_path
        run.v7_path = str(tmp_path / "data" / "run_v7")
        run.run_v7 = []
        run._v7_runtime_signature = None
        return run

    def test_cluster_desired_state_change_triggers_rescan(self, tmp_path):
        """PBRun should rescan when Cluster desired_state.json changes."""

        run = self._make_pbrun_stub(tmp_path)
        calls = []
        run.watch_v7 = lambda: calls.append("watch")

        assert run.has_v7_runtime_changed() is False
        cluster_root = default_cluster_root(tmp_path)
        ensure_local_identity(cluster_root, pbname="runner-a")
        (cluster_root / "desired_state.json").write_text(json.dumps({"instances": {}}), encoding="utf-8")

        assert run.has_v7_runtime_changed() is True
        assert calls == ["watch"]

    def test_cluster_desired_state_timestamp_only_change_does_not_rescan(self, tmp_path):
        """PBRun should ignore Cluster desired_state rebuild timestamps."""

        run = self._make_pbrun_stub(tmp_path)
        calls = []
        run.watch_v7 = lambda: calls.append("watch")
        cluster_root = default_cluster_root(tmp_path)
        identity = ensure_local_identity(cluster_root, pbname="runner-a")
        desired_path = cluster_root / "desired_state.json"
        desired = {
            "cluster_id": identity["cluster_id"],
            "generated_at": 1,
            "instances": {
                "bot-a": {
                    "assigned_host": identity["node_id"],
                    "config_manifest_hash": "sha256:a",
                    "conflicted": False,
                    "desired_state": "running",
                    "version": "1",
                }
            },
            "tombstones": {},
        }
        desired_path.write_text(json.dumps(desired), encoding="utf-8")

        assert run.has_v7_runtime_changed() is False
        desired["generated_at"] = 2
        desired_path.write_text(json.dumps(desired), encoding="utf-8")

        assert run.has_v7_runtime_changed() is False
        assert calls == []

    def test_cluster_desired_state_instance_change_still_triggers_rescan(self, tmp_path):
        """PBRun should rescan when desired instance state changes."""

        run = self._make_pbrun_stub(tmp_path)
        calls = []
        run.watch_v7 = lambda: calls.append("watch")
        cluster_root = default_cluster_root(tmp_path)
        identity = ensure_local_identity(cluster_root, pbname="runner-a")
        desired_path = cluster_root / "desired_state.json"
        desired = {
            "cluster_id": identity["cluster_id"],
            "generated_at": 1,
            "instances": {
                "bot-a": {
                    "assigned_host": identity["node_id"],
                    "config_manifest_hash": "sha256:a",
                    "conflicted": False,
                    "desired_state": "stopped",
                    "version": "1",
                }
            },
            "tombstones": {},
        }
        desired_path.write_text(json.dumps(desired), encoding="utf-8")

        assert run.has_v7_runtime_changed() is False
        desired["generated_at"] = 2
        desired["instances"]["bot-a"]["desired_state"] = "running"
        desired_path.write_text(json.dumps(desired), encoding="utf-8")

        assert run.has_v7_runtime_changed() is True
        assert calls == ["watch"]

    def test_run_v7_config_change_triggers_rescan(self, tmp_path):
        """PBRun should rescan when local materialized V7 configs change."""

        run = self._make_pbrun_stub(tmp_path)
        calls = []
        run.watch_v7 = lambda: calls.append("watch")

        assert run.has_v7_runtime_changed() is False
        _write_v7_config(tmp_path / "data" / "run_v7" / "bot-a")

        assert run.has_v7_runtime_changed() is True
        assert calls == ["watch"]

    def test_watch_v7_removes_deleted_local_instance(self, tmp_path):
        """Full scans should stop and forget runtime entries whose config dir vanished."""

        run = self._make_pbrun_stub(tmp_path)
        stopped = []
        existing = SimpleNamespace(path=str(tmp_path / "data" / "run_v7" / "deleted"), stop=lambda: stopped.append("deleted"))
        run.run_v7 = [existing]

        run.watch_v7()

        assert stopped == ["deleted"]
        assert run.run_v7 == []


class TestGitHardening:
    """Tests for git/subprocess hardened paths in PBRun."""

    @staticmethod
    def _completed(stdout: str = "", returncode: int = 0):
        return SimpleNamespace(stdout=stdout, returncode=returncode)

    @staticmethod
    def _make_pbrun_stub(tmp_path):
        run = PBRun_mod.PBRun.__new__(PBRun_mod.PBRun)

        pbgui_root = tmp_path / "pbgui"
        pb7_root = tmp_path / "pb7"

        (pbgui_root / ".git").mkdir(parents=True, exist_ok=True)
        (pb7_root / ".git").mkdir(parents=True, exist_ok=True)

        run.pbgdir = pbgui_root
        run.pb7dir = str(pb7_root)

        run.pbgui_branch = "main"
        run.pb7_branch = "master"
        run.pbgui_branches_data = {}
        run.pb7_branches_data = {}

        run.pbgui_commit = "N/A"
        run.pb7_commit = "N/A"
        run.pbgui_commit_origin = "N/A"
        run.pb7_commit_origin = "N/A"

        return run

    def test_parse_git_log_output_handles_multiline_commit_messages(self):
        """_parse_git_log_output() should keep multiline messages and first timestamp."""
        raw = (
            "a1|aaaa|alice|1 day ago|200|title line\nbody line\x00"
            "b2|bbbb|bob|2 days ago|150|single line\x00"
        )

        commits, latest_ts = PBRun_mod._parse_git_log_output(raw, "unit-test")

        assert len(commits) == 2
        assert latest_ts == 200
        assert commits[0]["message"] == "title line\nbody line"
        assert commits[1]["message"] == "single line"

    def test_load_git_branches_history_prefers_remote_and_sorts_by_latest_timestamp(self, tmp_path, monkeypatch):
        """load_git_branches_history() should skip duplicate local branches and sort newest first."""
        run = self._make_pbrun_stub(tmp_path)

        branch_output = "\n".join(
            [
                "* main",
                "  feature/local-only",
                "  remotes/origin/main",
                "  remotes/origin/feature/new",
            ]
        )

        log_outputs = {
            "remotes/origin/main": "m1|m111|alice|1 day ago|200|main msg\\x00",
            "remotes/origin/feature/new": "n1|n111|bob|1 hour ago|300|new msg\\x00",
            "feature/local-only": "l1|l111|eve|2 days ago|150|local msg\\x00",
        }

        calls = []

        def _run_subprocess_stub(cmd, **_kwargs):
            calls.append(cmd)
            if "branch" in cmd:
                return self._completed(branch_output)
            if "log" in cmd:
                branch_ref = cmd[4]
                return self._completed(log_outputs.get(branch_ref, ""))
            return self._completed("")

        monkeypatch.setattr(PBRun_mod, "_run_subprocess", _run_subprocess_stub)

        run.load_git_branches_history()

        assert list(run.pbgui_branches_data.keys()) == [
            "feature/new",
            "main",
            "feature/local-only",
        ], "Expected sort by latest timestamp desc with remote-preferred branch names"
        assert "main" in run.pbgui_branches_data
        assert run.pbgui_branches_data["main"][0]["short"] == "m1"
        assert any("fetch" in c for c in calls), "Expected fetch call before branch history load"

    def test_load_more_commits_uses_remote_ref_for_non_current_branch(self, tmp_path, monkeypatch):
        """load_more_commits() should query remotes/origin/<branch> when branch is not current."""
        run = self._make_pbrun_stub(tmp_path)
        run.pbgui_branch = "main"
        run.pbgui_branches_data = {"feature/x": []}

        seen_log_refs = []

        def _run_subprocess_stub(cmd, **_kwargs):
            if "log" in cmd:
                seen_log_refs.append(cmd[4])
                return self._completed("c1|cccc|dev|now|123|commit\x00")
            return self._completed("")

        monkeypatch.setattr(PBRun_mod, "_run_subprocess", _run_subprocess_stub)

        run.load_more_commits("feature/x", limit=5)

        assert seen_log_refs == ["remotes/origin/feature/x"]
        assert run.pbgui_branches_data["feature/x"][0]["short"] == "c1"

    def test_get_current_status_returns_fallbacks_when_subprocess_fails(self, tmp_path, monkeypatch):
        """get_current_*_status() should return safe fallback values on command failures."""
        run = self._make_pbrun_stub(tmp_path)

        monkeypatch.setattr(PBRun_mod, "_run_subprocess", lambda *_args, **_kwargs: None)

        pbgui_branch, pbgui_commit = run.get_current_pbgui_status()
        pb7_branch, pb7_commit = run.get_current_pb7_status()

        assert pbgui_branch == "unknown"
        assert pbgui_commit == ""
        assert pb7_branch == "unknown"
        assert pb7_commit == ""

    def test_load_git_commits_keeps_defaults_when_git_commands_fail(self, tmp_path, monkeypatch):
        """load_git_commits() should not overwrite fields on non-zero git command results."""
        run = self._make_pbrun_stub(tmp_path)

        def _run_subprocess_stub(_cmd, **_kwargs):
            return self._completed("", returncode=1)

        monkeypatch.setattr(PBRun_mod, "_run_subprocess", _run_subprocess_stub)

        run.load_git_commits()

        assert run.pbgui_commit == "N/A"
        assert run.pb7_commit == "N/A"


class TestGitVersionLoading:
    """Tests for git-based version extraction in PBRun."""

    @staticmethod
    def _completed(stdout: str = "", returncode: int = 0):
        return SimpleNamespace(stdout=stdout, returncode=returncode)

    @staticmethod
    def _make_pbrun_stub(tmp_path):
        run = PBRun_mod.PBRun.__new__(PBRun_mod.PBRun)

        pbgui_root = tmp_path / "pbgui"
        pb7_root = tmp_path / "pb7"

        (pbgui_root / ".git").mkdir(parents=True, exist_ok=True)
        (pb7_root / ".git").mkdir(parents=True, exist_ok=True)

        run.pbgdir = pbgui_root
        run.pb7dir = str(pb7_root)

        run.pbgui_version_origin = "N/A"
        run.pb7_version_origin = "N/A"

        return run

    def test_load_versions_origin_extracts_first_version_from_each_repo(self, tmp_path, monkeypatch):
        """load_versions_origin() should read the stable version constant and first PB7 README version."""
        run = self._make_pbrun_stub(tmp_path)

        outputs = {
            "origin/stable:backend/core/pbgui_purefunc.py": 'PBGUI_VERSION = "v9.99"\n',
            "origin/master:README.md": "something\n# v7.77\nnext v7.76\n",
        }

        def _run_subprocess_stub(cmd, **_kwargs):
            key = cmd[-1]
            return self._completed(outputs.get(key, ""), returncode=0)

        monkeypatch.setattr(PBRun_mod, "_run_subprocess", _run_subprocess_stub)

        run.load_versions_origin()

        assert run.pbgui_version_origin == "v9.99"
        assert run.pb7_version_origin == "v7.77"

    def test_load_versions_origin_keeps_defaults_on_show_failures(self, tmp_path, monkeypatch):
        """load_versions_origin() should preserve existing values when git show fails."""
        run = self._make_pbrun_stub(tmp_path)

        def _run_subprocess_stub(_cmd, **_kwargs):
            return self._completed("", returncode=1)

        monkeypatch.setattr(PBRun_mod, "_run_subprocess", _run_subprocess_stub)

        run.load_versions_origin()

        assert run.pbgui_version_origin == "N/A"
        assert run.pb7_version_origin == "N/A"


class TestLocalVersionLoading:
    """Tests for local README-based version extraction in PBRun."""

    @staticmethod
    def _make_pbrun_stub(tmp_path):
        run = PBRun_mod.PBRun.__new__(PBRun_mod.PBRun)

        pbgui_root = tmp_path / "pbgui"
        pb7_root = tmp_path / "pb7"

        pbgui_root.mkdir(parents=True, exist_ok=True)
        pb7_root.mkdir(parents=True, exist_ok=True)

        run.pbgdir = pbgui_root
        run.pb7dir = str(pb7_root)

        run.pbgui_version = "N/A"
        run.pb7_version = "N/A"

        return run

    def test_load_versions_extracts_first_match_within_first_20_lines(self, tmp_path):
        """load_versions() should ignore PBGui README examples and parse the PB7 README."""
        run = self._make_pbrun_stub(tmp_path)

        (Path(run.pbgdir) / "README.md").write_text(
            "\n".join(["line"] * 5 + ["# v1.23", "v1.22"]),
            encoding="utf-8",
        )
        (Path(run.pb7dir) / "README.md").write_text(
            "intro\n# v7.89\nnext v7.88\n",
            encoding="utf-8",
        )

        run.load_versions()

        assert run.pbgui_version == PBRun_mod.pbgui_purefunc.PBGUI_VERSION
        assert run.pb7_version == "v7.89"

    def test_load_versions_ignores_matches_after_line_20(self, tmp_path):
        """load_versions() should only inspect the first 20 lines of the PB7 README."""
        run = self._make_pbrun_stub(tmp_path)

        pbgui_lines = ["line" for _ in range(20)] + ["v9.99"]
        (Path(run.pbgdir) / "README.md").write_text("\n".join(pbgui_lines), encoding="utf-8")

        pb7_lines = ["line" for _ in range(25)]
        pb7_lines[21] = "v7.99"
        (Path(run.pb7dir) / "README.md").write_text("\n".join(pb7_lines), encoding="utf-8")

        run.load_versions()

        assert run.pbgui_version == PBRun_mod.pbgui_purefunc.PBGUI_VERSION
        assert run.pb7_version == "N/A"


class TestDynamicIgnoreStartupGate:
    """Tests ensuring startup is delayed until dynamic ignore lists are ready."""

    def test_bootstrap_without_daemon_or_existing_mapping(self, tmp_path, monkeypatch):
        """The first consumer can prepare its lists before an unloaded daemon sees a bot."""
        calls = []
        mapping = tmp_path / "mapping.json"
        coindata = SimpleNamespace(
            exchange="bybit", cmc_pool_ready=lambda: True,
            load_config=lambda: calls.append("config"),
            load_data=lambda: calls.append("data"), load_metadata=lambda: calls.append("metadata"),
            _source_is_newer_than_mapping=lambda exchange: (not mapping.exists(), "missing mapping.json"),
        )

        def refresh(exchange):
            """Write only a synthetic bootstrap marker instead of fetching markets."""
            calls.append(exchange)
            mapping.write_text("{}")
            return {"ok": True}

        coindata.refresh_exchange_mapping = refresh
        rv7 = PBRun_mod.RunV7()
        rv7.path = str(tmp_path)
        rv7.dynamic_ignore = SimpleNamespace(coindata=coindata, watch=lambda: calls.append("watch"), lists_ready=mapping.exists)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *a, **k: None)
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", lambda *a, **k: pytest.fail("No real process"))
        assert rv7._bootstrap_dynamic_ignore_data() is True
        assert calls == ["config", "watch", "data", "metadata", "bybit", "watch"]

    def test_main_owns_controller_only_in_five_second_maintenance(self, tmp_path, monkeypatch):
        """PBRun initializes before election and reconciles once per existing maintenance tick."""
        from backend.credentials import credential_process_registry
        from backend.services import pbcoindata_controller
        import signal
        calls = []
        clock = [0]

        class Stop:
            """Advance synthetic seconds without a real sleep or real signals."""
            def is_set(self):
                """Stop after seven loop iterations."""
                return clock[0] >= 7
            def wait(self, timeout):
                """Advance the existing one-second outer loop."""
                clock[0] += 1
            def set(self):
                """Support the registered shutdown handler."""
                clock[0] = 7

        class Controller:
            """Record election lifecycle without any bot or daemon operations."""
            def __init__(self, root):
                calls.append("controller-init")
            def reconcile(self, ready):
                """Record each authorized maintenance scan."""
                assert ready() is True
                calls.append(("reconcile", clock[0]))
            def close(self):
                """Record deterministic release."""
                calls.append("controller-close")

        run = SimpleNamespace(pbgdir=tmp_path, pidfile=tmp_path / "pbrun.pid", pb7_ready=True, pb8_ready=False,
                              run_v7=[], coindata=SimpleNamespace(cmc_pool_ready=lambda: True),
                              is_running=lambda: False, save_pid=lambda: None,
                              watch_v7=lambda: calls.append("bootstrap-and-watch"), watch_memory=lambda: None,
                              refresh_runtime_config=lambda: (False, False), has_v7_runtime_changed=lambda: None)
        monkeypatch.setattr(PBRun_mod, "PBRun", lambda: run)
        monkeypatch.setattr(PBRun_mod, "_wait_for_cluster_boot_sync", lambda *a, **k: None)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *a, **k: None)
        monkeypatch.setattr(PBRun_mod, "time", lambda: clock[0])
        monkeypatch.setattr(PBRun_mod.threading, "Event", Stop)
        monkeypatch.setattr(signal, "signal", lambda *a: None)
        monkeypatch.setattr(pbcoindata_controller, "LegacyController", Controller)
        monkeypatch.setattr(credential_process_registry, "ProcessCapabilityHeartbeat", lambda *a: SimpleNamespace(__enter__=lambda: None, __exit__=lambda *a: None))
        PBRun_mod.main()
        assert calls == ["bootstrap-and-watch", "controller-init", ("reconcile", 0), ("reconcile", 5), "controller-close"]

    def test_runv7_start_delays_when_dynamic_lists_not_ready(self, tmp_path, monkeypatch):
        """RunV7.start() must not spawn process while dynamic ignore lists are unavailable."""

        class DynamicIgnoreNotReady:
            def __init__(self):
                self.watch_calls = 0

            def lists_ready(self):
                return False

            def watch(self):
                self.watch_calls += 1
                return False

        rv7 = PBRun_mod.RunV7()
        rv7.path = str(tmp_path)
        rv7.pb7dir = str(tmp_path)
        rv7.pb7venv = "/usr/bin/python3"
        rv7.pbgdir = str(tmp_path)
        rv7.dynamic_ignore = DynamicIgnoreNotReady()

        monkeypatch.setattr(rv7, "is_running", lambda: False)
        monkeypatch.setattr(PBRun_mod, "sleep", lambda *_args, **_kwargs: None)

        popen_calls = []

        def _popen_stub(*_args, **_kwargs):
            popen_calls.append(1)
            return SimpleNamespace()

        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", _popen_stub)

        rv7.start()

        assert rv7.dynamic_ignore.watch_calls == 1
        assert popen_calls == [], "V7 process must not start before dynamic ignore lists are ready"

    def test_runv7_start_delays_dynamic_ignore_without_cmc_key(self, tmp_path, monkeypatch):
        """RunV7.start() must not spawn or bootstrap without an active CMC pool."""

        class CoinDataInactivePool:
            """CoinData double with no active materialized CMC credentials."""

            def __init__(self):
                self.pool_ready_calls = 0

            def cmc_pool_ready(self):
                self.pool_ready_calls += 1
                return False

        class DynamicIgnoreNotReady:
            """DynamicIgnore double whose lists are unavailable."""

            def __init__(self):
                self.coindata = CoinDataInactivePool()
                self.watch_calls = 0

            def list_files_exist(self):
                return False

            def lists_ready(self):
                return False

            def watch(self):
                self.watch_calls += 1
                return False

        rv7 = PBRun_mod.RunV7()
        rv7.path = str(tmp_path)
        rv7.pb7dir = str(tmp_path)
        rv7.pb7venv = "/usr/bin/python3"
        rv7.pbgdir = str(tmp_path)
        rv7.dynamic_ignore = DynamicIgnoreNotReady()

        monkeypatch.setattr(rv7, "is_running", lambda: False)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", lambda *_args, **_kwargs: pytest.fail("Popen must not run"))
        monkeypatch.setattr(rv7, "_bootstrap_dynamic_ignore_data", lambda: pytest.fail("CMC bootstrap must not run"))

        rv7.start()

        assert rv7.dynamic_ignore.watch_calls == 1
        assert rv7.dynamic_ignore.coindata.pool_ready_calls == 1
        assert (tmp_path / "running_version.txt").read_text(encoding="utf-8") == "0"

    def test_dynamic_ignore_accepts_active_pool_without_lease_provider(self):
        """An active materialized pool is sufficient when optional leases are absent."""

        class CoinDataActivePool:
            """Pool-only CoinData double with no legacy key or lease attributes."""

            @staticmethod
            def cmc_pool_ready():
                return True

        rv7 = PBRun_mod.RunV7()
        rv7.dynamic_ignore = SimpleNamespace(coindata=CoinDataActivePool())

        assert rv7._dynamic_ignore_api_key_configured() is True

    def test_pbrun_dynamic_ignore_gate_has_no_legacy_key_property_probe(self):
        """PBRun source must gate on pool readiness rather than CoinData.api_key."""

        source = Path(PBRun_mod.__file__).read_text(encoding="utf-8")

        assert 'getattr(self.dynamic_ignore.coindata, "api_key"' not in source
        assert "getattr(coindata, \"api_key\"" not in source
        assert "cmc_pool_ready" in source

    def test_fetch_cmc_credits_refreshes_provider_and_pool_status(self):
        """PBRun refreshes aggregate provider and pool state without selecting one key."""

        coindata = SimpleNamespace(
            fetch_api_status=lambda: True,
            cmc_pool_status=lambda: {"active_credentials": 2, "keys": []},
        )
        run = PBRun_mod.PBRun.__new__(PBRun_mod.PBRun)
        run.coindata = coindata

        assert run.fetch_cmc_credits() == {
            "provider_refreshed": True,
            "pool": {"active_credentials": 2, "keys": []},
        }

    def test_watch_v7_keeps_status_not_running_when_start_skips(self, tmp_path, monkeypatch):
        """watch_v7() must not report a bot as running when RunV7.start() skips startup."""

        instance_dir = tmp_path / "data" / "run_v7" / "bot-a"
        instance_dir.mkdir(parents=True)
        (instance_dir / "config.json").write_text("{}", encoding="utf-8")

        class FakeRunV7:
            """RunV7 double that accepts load() but never becomes running."""

            def __init__(self):
                self.path = None
                self.user = None
                self.name = None
                self.pb7dir = None
                self.pb7venv = None
                self.pbgdir = None
                self.version = 3
                self.start_calls = 0
                self.start_reload_config = []

            def load(self):
                return True

            def is_running(self):
                return False

            def start(self, *, reload_config=True):
                self.start_calls += 1
                self.start_reload_config.append(reload_config)

            def stop(self):
                pass

        run = PBRun_mod.PBRun.__new__(PBRun_mod.PBRun)
        run.run_v7 = []
        run.v7_path = str(tmp_path / "data" / "run_v7")
        run.pbgdir = str(tmp_path)
        run.pb7dir = str(tmp_path / "pb7")
        run.pb7venv = "/usr/bin/python3"
        run.name = "test-vps"
        run._v7_runtime_signature = None

        monkeypatch.setattr(PBRun_mod, "RunV7", FakeRunV7)

        run.watch_v7([str(instance_dir)])

        assert len(run.run_v7) == 1
        assert run.run_v7[0].start_calls == 1
        assert run.run_v7[0].start_reload_config == [False]

    def test_load_versions_keeps_defaults_when_files_missing_or_no_match(self, tmp_path):
        """load_versions() should use the PBGui version even when neither README contains a version token."""
        run = TestLocalVersionLoading._make_pbrun_stub(tmp_path)

        (Path(run.pbgdir) / "README.md").write_text("no semantic version here\n", encoding="utf-8")
        (Path(run.pb7dir) / "README.md").write_text("another text block\n", encoding="utf-8")

        run.load_versions()

        assert run.pbgui_version == PBRun_mod.pbgui_purefunc.PBGUI_VERSION
        assert run.pb7_version == "N/A"


class TestClusterDesiredStateGate:
    """Tests for the PBRun Cluster Sync desired-state gate."""

    def test_runv7_start_allows_classic_non_cluster_install(self, tmp_path, monkeypatch):
        """RunV7.start() should preserve classic behavior before Cluster Sync is initialized."""

        rv7 = _make_cluster_runv7(tmp_path)
        monkeypatch.setattr(PBRun_mod, "sleep", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)

        state = {"calls": 0}

        def _is_running() -> bool:
            state["calls"] += 1
            return state["calls"] > 1

        popen_calls = []
        thread_calls = []
        stderr_pipe = iter(())

        def _popen_stub(*args, **kwargs):
            popen_calls.append((args, kwargs))
            return SimpleNamespace(stderr=stderr_pipe)

        monkeypatch.setattr(rv7, "is_running", _is_running)
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", _popen_stub)
        monkeypatch.setattr(
            PBRun_mod.threading, "Thread",
            lambda **kwargs: thread_calls.append(kwargs) or SimpleNamespace(start=lambda: None),
        )

        rv7.start()

        assert len(popen_calls) == 1
        assert popen_calls[0][1]["stdout"] is subprocess.DEVNULL
        assert popen_calls[0][1]["stderr"] is subprocess.PIPE
        assert thread_calls == [{
            "target": PBRun_mod._ts_wrap_stderr,
            "args": (stderr_pipe, str(Path(rv7.path) / "passivbot_err.log")),
            "daemon": True,
        }]
        assert rv7.cluster_blocked is False
        assert rv7.cluster_gate == "not_configured"

    def test_runv7_start_blocks_when_cluster_desired_state_missing(self, tmp_path, monkeypatch):
        """Initialized Cluster Sync without desired_state.json must block PBRun starts."""

        rv7 = _make_cluster_runv7(tmp_path)
        ensure_local_identity(tmp_path / "data" / "cluster", pbname="test-vps")
        monkeypatch.setattr(rv7, "is_running", lambda: False)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", lambda *_args, **_kwargs: pytest.fail("Popen must not run"))

        rv7.start()

        assert rv7.cluster_blocked is True
        assert rv7.cluster_gate == "missing_desired_state"
        assert "desired_state.json is missing" in rv7.cluster_blocked_reason
        assert (Path(rv7.path) / "running_version.txt").read_text(encoding="utf-8") == "0"

    def test_runv7_start_allows_matching_cluster_desired_state(self, tmp_path, monkeypatch):
        """Matching desired state, assignment, version and manifest should allow startup."""

        rv7 = _make_cluster_runv7(tmp_path)
        _write_cluster_desired(tmp_path, Path(rv7.path))
        monkeypatch.setattr(PBRun_mod, "sleep", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)

        state = {"calls": 0}

        def _is_running() -> bool:
            state["calls"] += 1
            return state["calls"] > 1

        popen_calls = []

        def _popen_stub(*args, **kwargs):
            popen_calls.append((args, kwargs))
            return SimpleNamespace(stderr=iter(()))

        monkeypatch.setattr(rv7, "is_running", _is_running)
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", _popen_stub)

        rv7.start()

        assert len(popen_calls) == 1
        assert rv7.cluster_blocked is False
        assert rv7.cluster_gate == "allowed"

    def test_runv7_start_reloads_materialized_cluster_config(self, tmp_path, monkeypatch):
        """RunV7.start() must reload materialized config before Cluster gate checks."""

        rv7 = _make_cluster_runv7(tmp_path)
        instance_dir = Path(rv7.path)
        _write_v7_config(instance_dir, version=4)
        _write_cluster_desired(tmp_path, instance_dir, version="4")
        assert rv7.version == 3
        assert json.loads((instance_dir / "config_run.json").read_text(encoding="utf-8"))["pbgui"]["version"] == 3
        monkeypatch.setattr(PBRun_mod, "sleep", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)

        state = {"calls": 0}

        def _is_running() -> bool:
            state["calls"] += 1
            return state["calls"] > 1

        popen_calls = []

        def _popen_stub(*args, **kwargs):
            popen_calls.append((args, kwargs))
            return SimpleNamespace(stderr=iter(()))

        monkeypatch.setattr(rv7, "is_running", _is_running)
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", _popen_stub)

        rv7.start()

        assert len(popen_calls) == 1
        assert rv7.version == 4
        assert json.loads((instance_dir / "config_run.json").read_text(encoding="utf-8"))["pbgui"]["version"] == 4
        assert rv7.cluster_blocked is False
        assert rv7.cluster_gate == "allowed"

    def test_runv7_start_blocks_stopped_cluster_desired_state(self, tmp_path, monkeypatch):
        """Cluster desired_state=stopped must prevent spawning a local bot."""

        rv7 = _make_cluster_runv7(tmp_path)
        _write_cluster_desired(tmp_path, Path(rv7.path), desired_state="stopped")
        monkeypatch.setattr(rv7, "is_running", lambda: False)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", lambda *_args, **_kwargs: pytest.fail("Popen must not run"))

        rv7.start()

        assert rv7.cluster_blocked is True
        assert rv7.cluster_gate == "desired_stopped"
        assert (Path(rv7.path) / "running_version.txt").read_text(encoding="utf-8") == "0"

    def test_runv7_start_skips_config_load_when_cluster_desired_stopped(self, tmp_path, monkeypatch):
        """Stopped Cluster state must not reload dynamic_ignore files every PBRun cycle."""

        rv7 = _make_cluster_runv7(tmp_path)
        _write_cluster_desired(tmp_path, Path(rv7.path), desired_state="stopped")
        monkeypatch.setattr(rv7, "is_running", lambda: False)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(rv7, "load", lambda: pytest.fail("load must not run while Cluster desired state is stopped"))
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", lambda *_args, **_kwargs: pytest.fail("Popen must not run"))

        rv7.start()

        assert rv7.cluster_blocked is True
        assert rv7.cluster_gate == "desired_stopped"

    def test_watch_v7_skips_config_load_when_cluster_desired_stopped(self, tmp_path, monkeypatch):
        """Rescans must not rebuild dynamic_ignore files for stopped Cluster instances."""

        instance_dir = tmp_path / "data" / "run_v7" / "bot-a"
        _write_v7_config(instance_dir)
        _write_cluster_desired(tmp_path, instance_dir, desired_state="stopped")
        run = PBRun_mod.PBRun.__new__(PBRun_mod.PBRun)
        run.name = "test-vps"
        run.pb7dir = str(tmp_path / "pb7")
        run.pb7venv = "/usr/bin/python3"
        run.pbgdir = str(tmp_path)
        run.v7_path = str(tmp_path / "data" / "run_v7")
        run.run_v7 = []
        run._v7_runtime_signature = None
        logs = []

        monkeypatch.setattr(PBRun_mod, "_log", lambda *args, **kwargs: logs.append((args, kwargs)))
        monkeypatch.setattr(PBRun_mod.RunV7, "is_running", lambda _self: False)
        monkeypatch.setattr(PBRun_mod.RunV7, "load", lambda _self: pytest.fail("load must not run while Cluster desired state is stopped"))

        run.watch_v7([str(instance_dir)])

        assert logs == []
        assert len(run.run_v7) == 1
        assert run.run_v7[0].cluster_gate == "desired_stopped"
        assert not (instance_dir / "approved_coins.json").exists()
        assert not (instance_dir / "ignored_coins.json").exists()
        assert not (instance_dir / "config_run.json").exists()

    def test_runv7_start_does_not_log_expected_cluster_stop_blocks(self, tmp_path, monkeypatch):
        """Expected Cluster stop blocks must stay out of PBRun's effective-operation log."""

        rv7 = _make_cluster_runv7(tmp_path)
        _write_cluster_desired(tmp_path, Path(rv7.path), desired_state="stopped")
        logs = []

        monkeypatch.setattr(rv7, "is_running", lambda: False)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *args, **kwargs: logs.append((args, kwargs)))
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", lambda *_args, **_kwargs: pytest.fail("Popen must not run"))

        rv7.start()
        rv7.start()

        gate_logs = [item for item in logs if "Cluster gate blocked passivbot_v7" in item[0][1]]
        assert gate_logs == []

    def test_runv7_watch_skips_quiet_cluster_block_without_process_scan(self, tmp_path, monkeypatch):
        """Maintenance watch() must not rescan processes for already-blocked quiet Cluster states."""

        rv7 = _make_cluster_runv7(tmp_path)
        rv7.cluster_blocked = True
        rv7.cluster_gate = "desired_stopped"

        monkeypatch.setattr(rv7, "is_running", lambda: pytest.fail("is_running must not be called for quiet blocks"))
        monkeypatch.setattr(rv7, "start", lambda **_kwargs: pytest.fail("start must not run for quiet blocks"))

        rv7.watch()

    @pytest.mark.parametrize(
        ("desired_kwargs", "expected_gate"),
        [
            ({"assigned_host": "pbgui-node-other"}, "wrong_host"),
            ({"manifest_hash": "sha256:mismatch"}, "manifest_mismatch"),
            ({"version": "4"}, "version_mismatch"),
        ],
    )
    def test_runv7_start_blocks_cluster_desired_state_mismatches(
        self,
        tmp_path,
        monkeypatch,
        desired_kwargs,
        expected_gate,
    ):
        """Wrong assignment, manifest or version must prevent startup."""

        rv7 = _make_cluster_runv7(tmp_path)
        _write_cluster_desired(tmp_path, Path(rv7.path), **desired_kwargs)
        monkeypatch.setattr(rv7, "is_running", lambda: False)
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(PBRun_mod.subprocess, "Popen", lambda *_args, **_kwargs: pytest.fail("Popen must not run"))

        rv7.start()

        assert rv7.cluster_blocked is True
        assert rv7.cluster_gate == expected_gate
        assert (Path(rv7.path) / "running_version.txt").read_text(encoding="utf-8") == "0"

    def test_runv7_watch_stops_running_bot_when_cluster_gate_blocks(self, tmp_path, monkeypatch):
        """RunV7.watch() must stop a running bot if desired state no longer permits it."""

        rv7 = _make_cluster_runv7(tmp_path)
        _write_cluster_desired(tmp_path, Path(rv7.path), desired_state="stopped")
        fake_process = object()
        killed = []

        monkeypatch.setattr(rv7, "pid", lambda: fake_process)
        monkeypatch.setattr(PBRun_mod, "_kill_process", lambda proc, context: killed.append((proc, context)))
        monkeypatch.setattr(PBRun_mod, "_log", lambda *_args, **_kwargs: None)

        rv7.watch()

        assert killed == [(fake_process, f"v7 {rv7.path}")]
        assert rv7.cluster_blocked is True
        assert rv7.cluster_gate == "desired_stopped"
        assert (Path(rv7.path) / "running_version.txt").read_text(encoding="utf-8") == "0"

class TestClusterBootSyncWait:
    """Tests for PBRun's non-fatal PBCluster boot sync wait."""

    def test_wait_for_cluster_boot_sync_skips_non_cluster_install(self, tmp_path):
        """PBRun should not wait when Cluster Sync is not initialized."""

        result = PBRun_mod._wait_for_cluster_boot_sync(tmp_path, timeout=0)

        assert result["status"] == "not_configured"

    def test_wait_for_cluster_boot_sync_accepts_fresh_status(self, tmp_path, monkeypatch):
        """A fresh PBCluster sync_status should let PBRun continue immediately."""

        cluster_root = default_cluster_root(tmp_path)
        ensure_local_identity(cluster_root, pbname="runner-a")
        (cluster_root / "sync_status.json").write_text(
            json.dumps({"status": "local_reconciled", "finished_at": int(PBRun_mod.time())}),
            encoding="utf-8",
        )
        monkeypatch.setattr(PBRun_mod, "sleep", lambda *_args, **_kwargs: pytest.fail("sleep should not be needed"))

        result = PBRun_mod._wait_for_cluster_boot_sync(tmp_path, timeout=0)

        assert result["status"] == "local_reconciled"

    def test_wait_for_cluster_boot_sync_timeout_is_warning_only(self, tmp_path, monkeypatch):
        """Missing PBCluster status should warn but not block PBRun startup."""

        cluster_root = default_cluster_root(tmp_path)
        ensure_local_identity(cluster_root, pbname="runner-a")
        logs = []
        monkeypatch.setattr(PBRun_mod, "_log", lambda service, message, **kwargs: logs.append((service, message, kwargs)))

        result = PBRun_mod._wait_for_cluster_boot_sync(tmp_path, timeout=0)

        assert result["status"] == "timeout"
        assert logs
        assert "continuing with local desired state" in logs[0][1]
