"""Completed futures downloads replace a previously cached partial inventory immediately."""

from contextlib import nullcontext
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize('dataset', ['1m', '1m_api'])
def test_hyperliquid_base_coin_refreshes_actual_storage_folder(tmp_path, monkeypatch, dataset):
    """Both HL datasets update the existing symbol row immediately after a base-coin write."""
    from backend.services import inventory_cache as cache
    from backend.market import market_data as md
    folder = tmp_path / 'hyperliquid' / dataset / 'HYPE_USDC:USDC'
    folder.mkdir(parents=True)
    (folder / '2026-12-30.npz').touch()
    monkeypatch.setattr(cache, '_db_path', lambda: tmp_path / 'inventory.db')
    monkeypatch.setattr(cache, 'get_exchange_raw_root_dir', lambda ex: tmp_path / ex)
    monkeypatch.setattr(cache, '_src_mtime', lambda *a: 0)
    monkeypatch.setattr(md, 'get_hyperliquid_hip3_alias', lambda *a: None)
    monkeypatch.setattr(md, 'get_symbol_for_coin', lambda *a: 'HYPE/USDC:USDC')
    def compute(ex, ds, cn, path, *a, **kw):
        return dict(cache._scan_npz_coin_dir(path), expected_hours=0, coverage_pct=100,
                    missing_days_count=0, missing_days_sample='', hl_minutes=0,
                    other_minutes=0, missing_minutes=0)
    monkeypatch.setattr(cache, '_compute_coin', compute)
    assert cache.get_inventory('hyperliquid', dataset)[0]['n_files'] == 1
    (folder / '2026-12-31.npz').touch()
    cache.refresh_coin('hyperliquid', dataset, 'HYPE')
    rows = cache.get_inventory('hyperliquid', dataset)
    assert len(rows) == 1
    assert rows[0]['coin'] == 'HYPE_USDC:USDC'
    assert rows[0]['n_files'] == 2 and rows[0]['newest_day'] == '20261231'


@pytest.mark.parametrize('exchange', ['bybit', 'binanceusdm'])
@pytest.mark.parametrize('coin,symbol', [('HYPE', 'HYPEUSDT'), ('BONK', '1000BONKUSDT')])
@pytest.mark.parametrize('runner', ['worker', 'coin_refresh'])
def test_completed_download_refreshes_actual_storage_key(tmp_path, monkeypatch, exchange, coin, symbol, runner):
    """Job workers and real refresh loops update cached rows without a sweep or reload."""
    from backend.services import inventory_cache as cache, task_worker as worker
    from backend.market import bybit_best_1m as bybit, binance_best_1m as binance
    folder = tmp_path / exchange / '1m' / (symbol[:-4] + '_USDT:USDT')
    folder.mkdir(parents=True)
    (folder / '2026-07-01.npz').touch()
    monkeypatch.setattr(cache, '_db_path', lambda: tmp_path / 'inventory.db')
    monkeypatch.setattr(cache, 'get_exchange_raw_root_dir', lambda ex: tmp_path / ex)
    monkeypatch.setattr(cache, '_src_mtime', lambda *a: 0.0)
    monkeypatch.setattr(cache, 'get_missing_lag_minutes', lambda ex: 60)
    computed_lags = []

    def compute(ex, ds, cn, path, lag_minutes, *a, **kw):
        """Keep real directory scanning and persistence; omit expensive source-index metrics."""
        computed_lags.append(lag_minutes)
        row = cache._scan_npz_coin_dir(path)
        return dict(row, expected_hours=0, coverage_pct=0, missing_days_count=0,
                    missing_days_sample='', hl_minutes=0, other_minutes=0, missing_minutes=0)

    monkeypatch.setattr(cache, '_compute_coin', compute)
    assert cache.get_inventory(exchange, '1m')[0]['oldest_day'] == '20260701'
    monkeypatch.setattr(bybit, '_get_bybit_usdt_symbol', lambda c: symbol)
    monkeypatch.setattr(binance, '_get_binance_symbol', lambda c, ex: symbol)

    def download(**kwargs):
        """Simulate a genuine downloader completing new files on disk."""
        assert kwargs['coin'] == coin
        (folder / '2024-12-05.npz').touch()
        (folder / '2026-12-30.npz').touch()
        result = dict(result='ok', days_checked=3, minutes_written=4320)
        return result if runner == 'coin_refresh' else SimpleNamespace(to_dict=lambda: result)

    monkeypatch.setattr(worker, '_STOP', False)
    monkeypatch.setattr(worker, 'integrity_job_lock', lambda: nullcontext())
    monkeypatch.setattr(worker, '_is_cancel_requested', lambda *a: False)
    for name in ('_init_job_log', '_append_to_job_log', 'append_exchange_download_log', 'update_job_file'):
        monkeypatch.setattr(worker, name, lambda *a, **kw: None)
    if runner == 'coin_refresh':
        from backend.services import PBData as module

        owner = module.PBData.__new__(module.PBData)
        owner._market_data_status = {}
        prefix = 'binance' if exchange == 'binanceusdm' else exchange
        for name, value in dict(enabled=True, interval_seconds=3600, coin_pause_seconds=0,
                                api_timeout_seconds=30, min_lookback_days=2, max_lookback_days=7).items():
            setattr(owner, f'_{prefix}_latest_1m_{name}', value)
        statuses = []

        async def publish(section, status):
            """Collect the actual loop result without publishing to the host API."""
            statuses.append(status)

        async def startup_sleep(delay):
            """Skip the loop's startup offset in the isolated test."""

        async def run_sync(function, *args, **kwargs):
            """Execute mocked download and close operations without an executor."""
            return function(*args, **kwargs)

        async def stop_after_cycle(*args):
            """End the infinite background loop after its first completed cycle."""
            raise asyncio.CancelledError

        owner._update_market_data_status = publish
        monkeypatch.setattr(module, 'PBGDIR', tmp_path)
        monkeypatch.setattr(module, 'PublicCandleClients', lambda: SimpleNamespace(close=lambda: None))
        monkeypatch.setattr(module, 'load_market_data_config', lambda: {})
        monkeypatch.setattr(module, 'get_effective_enabled_coins', lambda *a, **kw: ([coin], [], False))
        monkeypatch.setattr(module, '_queue_daily_checksum_jobs', lambda **kw: None)
        monkeypatch.setattr('backend.market.market_data_integrity.initial_scan_required', lambda ex: False)
        monkeypatch.setattr(module, '_wait_for_flag', stop_after_cycle)
        monkeypatch.setattr(module.asyncio, 'sleep', startup_sleep)
        monkeypatch.setattr(module.asyncio, 'to_thread', run_sync)
        monkeypatch.setattr(binance, 'get_newest_day', lambda coin: '20260701')
        monkeypatch.setattr(module, 'update_latest_binance_1m_for_coin', download)
        monkeypatch.setattr(bybit, 'update_current_bybit_1m_for_coin', download)
        now = datetime(2027, 1, 2, 0, 5, tzinfo=timezone.utc)
        monkeypatch.setattr(module, '_bybit_cycle_window', lambda: (now, now.date(), now.date() - timedelta(days=1), False))
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(getattr(owner, f'_{prefix}_latest_1m_loop')())
        assert statuses[-1]['coins'][coin]['result'] == 'ok'
    elif exchange == 'bybit':
        monkeypatch.setattr(worker, 'improve_best_bybit_1m_for_coin', download)
        worker._run_bybit_best_1m(tmp_path / 'job.json', dict(coins=[coin], end_day='20261230'))
    else:
        monkeypatch.setattr(worker, 'improve_best_binance_1m_for_coin', download)
        worker._run_binance_best_1m(tmp_path / 'job.json', dict(coins=[coin], end_day='20261230'))
    row, = cache.get_inventory(exchange, '1m')
    assert (row['oldest_day'], row['newest_day'], row['n_files']) == ('20241205', '20261230', 3)
    assert row['coin'] == folder.name
    assert computed_lags[-1] == 60
