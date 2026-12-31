"""Completed futures downloads replace a previously cached partial inventory immediately."""

from contextlib import nullcontext
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize('exchange', ['bybit', 'binanceusdm'])
@pytest.mark.parametrize('coin,symbol', [('HYPE', 'HYPEUSDT'), ('BONK', '1000BONKUSDT')])
def test_completed_worker_refreshes_actual_storage_key(tmp_path, monkeypatch, exchange, coin, symbol):
    """Use the real worker/cache write-read path; no sweep, network or host task files."""
    from backend.services import inventory_cache as cache, task_worker as worker
    from backend.market import bybit_best_1m as bybit, binance_best_1m as binance
    folder = tmp_path / exchange / '1m' / (symbol[:-4] + '_USDT:USDT')
    folder.mkdir(parents=True)
    (folder / '2026-07-01.npz').touch()
    monkeypatch.setattr(cache, '_db_path', lambda: tmp_path / 'inventory.db')
    monkeypatch.setattr(cache, 'get_exchange_raw_root_dir', lambda ex: tmp_path / ex)
    monkeypatch.setattr(cache, '_src_mtime', lambda *a: 0.0)

    def compute(ex, ds, cn, path, *a, **kw):
        """Keep real directory scanning and persistence; omit expensive source-index metrics."""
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
        return SimpleNamespace(to_dict=lambda: dict(days_checked=3, minutes_written=4320))

    monkeypatch.setattr(worker, '_STOP', False)
    monkeypatch.setattr(worker, 'integrity_job_lock', lambda: nullcontext())
    monkeypatch.setattr(worker, '_is_cancel_requested', lambda *a: False)
    for name in ('_init_job_log', '_append_to_job_log', 'append_exchange_download_log', 'update_job_file'):
        monkeypatch.setattr(worker, name, lambda *a, **kw: None)
    if exchange == 'bybit':
        monkeypatch.setattr(worker, 'improve_best_bybit_1m_for_coin', download)
        worker._run_bybit_best_1m(tmp_path / 'job.json', dict(coins=[coin], end_day='20261230'))
    else:
        monkeypatch.setattr(worker, 'improve_best_binance_1m_for_coin', download)
        worker._run_binance_best_1m(tmp_path / 'job.json', dict(coins=[coin], end_day='20261230'))
    row, = cache.get_inventory(exchange, '1m')
    assert (row['oldest_day'], row['newest_day'], row['n_files']) == ('20241205', '20261230', 3)
    assert row['coin'] == folder.name
