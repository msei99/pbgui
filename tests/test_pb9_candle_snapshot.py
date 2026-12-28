"""Isolated immutable-source tests without real candles or PB9 installations."""
import asyncio
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from backend.pb9 import pb9_candle_snapshot as snap

pytestmark = pytest.mark.skipif(os.name != 'posix', reason='Linux directory leases')
COIN = Path('binance/1m/BTC_USDT:USDT')
DAY = '2026-12-20.npz'


@pytest.fixture
def candles(tmp_path):
    """Simulate two daily files with an exchange alias."""
    folder = tmp_path / 'ohlcv/binanceusdm/1m' / COIN.name
    folder.mkdir(parents=True)
    (tmp_path / 'ohlcv/binance').symlink_to('binanceusdm')
    (folder / DAY).write_bytes(b'first')
    (folder / '2026-12-19.npy').write_bytes(b'older')
    return tmp_path


def test_readers_survive_update_and_restart(candles):
    """No mutation, including ctime, until the last reader releases a view."""
    source = candles / 'ohlcv' / COIN / DAY
    old_source = source.stat()
    with snap.snapshot(candles, [COIN], RuntimeError) as first:
        old = first / COIN / DAY
        original = old.stat()
        historical = first / COIN / '2026-12-19.npy'
        original_ctime = historical.stat().st_ctime_ns
        assert old_source.st_ino != original.st_ino
        assert source.stat().st_ctime_ns == old_source.st_ctime_ns
        with snap.snapshot(candles, [COIN], RuntimeError) as other:
            assert other == first
            source.write_bytes(b'newer')
            with snap.snapshot(candles, [COIN], RuntimeError) as second:
                assert (second / COIN / DAY).read_bytes() == b'newer'
                assert (second / COIN / '2026-12-19.npy').samefile(first / COIN / '2026-12-19.npy')
                assert historical.stat().st_ctime_ns == original_ctime
                snap.cleanup(candles)
                assert old.read_bytes() == b'first'
                assert old.stat().st_ctime_ns == original.st_ctime_ns
                new = (second / COIN / DAY).resolve()
                stale = old.resolve()
        assert old.read_bytes() == b'first'
    assert not stale.exists() and new.exists() and not first.exists()
    assert source.read_bytes() == b'newer'
    with snap.snapshot(candles, [COIN], RuntimeError) as warm:
        assert (warm / COIN / DAY).samefile(new)
        assert (warm / COIN / '2026-12-19.npy').stat().st_ctime_ns == original_ctime


def test_aborted_publish_and_recovery(candles, monkeypatch):
    """Interrupted copy and crashed view creation leave no unowned readers."""
    def reject(*args):
        """Simulate failed copy."""
        raise OSError('full')
    with monkeypatch.context() as scoped:
        scoped.setattr(snap, '_copy', reject)
        with pytest.raises(OSError), snap.snapshot(candles, [COIN], RuntimeError):
            pytest.fail('partial snapshot')
    with pytest.raises(RuntimeError), snap.snapshot(candles, [COIN], RuntimeError) as view:
        raise RuntimeError('cancel')
    assert not view.exists()
    view.mkdir()
    snap.cleanup(candles)
    assert not view.exists()


def test_escape(candles):
    """Untrusted paths cannot redirect reads or cleanup."""
    with pytest.raises(ValueError), snap.snapshot(candles, [Path('../1m/x')], RuntimeError):
        pytest.fail('traversal')
    path = candles / 'ohlcv' / COIN / DAY
    path.unlink()
    path.symlink_to('/dev/null')
    with pytest.raises(ValueError), snap.snapshot(candles, [COIN], RuntimeError):
        pytest.fail('symlink')


def test_optimizer_pins_both_imports(candles, monkeypatch):
    """Native optimizer and suite calls read one immutable view and restore paths."""
    monkeypatch.setattr(snap, 'DATA', candles)
    monkeypatch.setattr(snap, '_directories', lambda *args: {COIN})
    monkeypatch.setattr(snap, 'human_log', lambda *args, **kwargs: None)
    original = str(candles / 'ohlcv')
    config = {'backtest': {'ohlcv_source_dir': original}}

    async def prepare(config, exchange):
        """Change live candles during native preparation."""
        view = Path(config['backtest']['ohlcv_source_dir'])
        (candles / 'ohlcv' / COIN / DAY).write_bytes(b'changed')
        assert (view / COIN / DAY).read_bytes() == b'first'
        config['ok'] = True

    async def main():
        """Exercise alias binding and native mutations."""
        assert optimizer.prepare_hlcvs_mss is native.prepare_hlcvs_mss
        await native.prepare_hlcvs_mss(config, 'binance')

    native = SimpleNamespace(prepare_hlcvs_mss=prepare, ExternalSourceChangedError=RuntimeError,
                             _cache_market_identities=True)
    optimizer = SimpleNamespace(main=main, prepare_hlcvs_mss=prepare)
    monkeypatch.setitem(sys.modules, 'backtest', native)
    asyncio.run(snap.run_optimizer(optimizer))
    assert config['ok'] and config['backtest']['ohlcv_source_dir'] == original
    assert native.prepare_hlcvs_mss is optimizer.prepare_hlcvs_mss is prepare


def test_idle_refresh_only_copies_new_dates(candles):
    """Rebuild changed links only, retaining the same historical file inode."""
    folder = candles / 'ohlcv' / COIN
    with snap.snapshot(candles, [COIN], RuntimeError) as view:
        old = (view / COIN / DAY).resolve()
        retained = (view / COIN / '2026-12-19.npy').resolve()
    (folder / DAY).write_bytes(b'updated')
    with snap.snapshot(candles, [COIN], RuntimeError) as view:
        assert (view / COIN / DAY).read_bytes() == b'updated'
        assert (view / COIN / '2026-12-19.npy').samefile(retained)
    assert not old.exists()
    (folder / DAY).unlink()
    with snap.snapshot(candles, [COIN], RuntimeError) as view:
        assert not (view / COIN / DAY).exists()


def test_abrupt_process_exit(candles):
    """Recover a dead process without disrupting a different active lease."""
    import subprocess
    with snap.snapshot(candles, [COIN], RuntimeError) as first:
        (candles / 'ohlcv' / COIN / DAY).write_bytes(b'new')
        code = (
            'from pathlib import Path; import os, sys; from backend.pb9.pb9_candle_snapshot import snapshot; '
            'ctx = snapshot(Path(sys.argv[1]), [Path(sys.argv[2])], RuntimeError); '
            'print(ctx.__enter__(), flush=True); os._exit(0)'
        )
        result = subprocess.run([sys.executable, '-B', '-c', code, str(candles), str(COIN)],
                                capture_output=True, text=True, check=True, timeout=20)
        abandoned = Path(result.stdout.strip().splitlines()[-1])
        assert abandoned.exists()
        snap.cleanup(candles)
        assert not abandoned.exists()
        assert (first / COIN / DAY).read_bytes() == b'first'


def test_backtest_cancellation(candles, monkeypatch):
    """Cancel preparation without committing temporary paths or leaking a reader."""
    from backend.pb9.pb9_backtest_retry import run_backtest
    monkeypatch.setattr(snap, 'DATA', candles)
    monkeypatch.setattr(snap, '_directories', lambda *args: {COIN})
    monkeypatch.setattr(snap, 'human_log', lambda *args, **kwargs: None)
    config = {'backtest': {'ohlcv_source_dir': str(candles / 'ohlcv')}}

    async def prepare(working, exchange):
        """Abort while pinned."""
        assert working != config
        raise asyncio.CancelledError

    async def main():
        """Enter the detached runner's normal preparation path."""
        await native.prepare_hlcvs_mss(config, 'binance')

    native = SimpleNamespace(prepare_hlcvs_mss=prepare, ExternalSourceChangedError=RuntimeError,
                             _cache_market_identities=True, main=main)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(run_backtest(native))
    assert not list((candles / 'pb9_candle_views/views').iterdir())
    assert native.prepare_hlcvs_mss is prepare
