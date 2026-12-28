"""Native USD display limits apply to loaded columns, not unused NPZ storage."""
import zipfile

import numpy as np
import pytest
from fastapi import HTTPException

from backend.pb9 import pb9_result_helpers as helpers


@pytest.fixture
def full_native_equity(tmp_path):
    """Keep all native rows/columns aligned, with unavailable BTC represented as NaN."""
    path = tmp_path / 'balance_and_equity.npz'
    times = 1451606400000 + np.arange(100, dtype=np.int64) * 60000
    values = np.linspace(1000., 1100., len(times))
    np.savez_compressed(path, schema_version=np.int64(1), timestamp_ms=times,
                        usd_total_balance=values, usd_total_equity=values + 1.,
                        btc_total_equity=np.full(len(times), np.nan),
                        strategy_equity=values, usd_cash_wallet=values,
                        btc_cash_wallet=np.zeros(len(times)),
                        btc_total_balance=np.full(len(times), np.nan))
    return path, times, values


def test_optional_columns_do_not_consume_usd_display_budget(full_native_equity, monkeypatch):
    """A valid long USD-only run remains readable when unused columns exceed the budget."""
    path, times, values = full_native_equity
    with zipfile.ZipFile(path) as archive:
        required = sum(archive.getinfo(name + '.npy').file_size for name in
                       ('schema_version', 'timestamp_ms', 'usd_total_balance', 'usd_total_equity'))
        assert sum(member.file_size for member in archive.infolist()) > required
    monkeypatch.setattr(helpers, '_MAX_EQUITY_DISPLAY_BYTES', required)
    original = np.lib.npyio.NpzFile.__getitem__
    loaded = []

    def read_column(self, name):
        """Fail if any excluded native column is decompressed by the display reader."""
        assert name in {'schema_version', 'timestamp_ms', 'usd_total_balance', 'usd_total_equity'}
        loaded.append(name)
        return original(self, name)

    monkeypatch.setattr(np.lib.npyio.NpzFile, '__getitem__', read_column)
    actual = helpers.load_equity_arrays(path)
    for result, expected in zip(actual, (times, values, values + 1.)):
        np.testing.assert_array_equal(result, expected)
    assert set(loaded) == {'schema_version', 'timestamp_ms', 'usd_total_balance', 'usd_total_equity'}


def test_loaded_columns_still_enforce_budget_before_numpy(full_native_equity, monkeypatch):
    """Large requested arrays still fail before any NumPy allocation/decompression."""
    path, _, _ = full_native_equity
    monkeypatch.setattr(helpers, '_MAX_EQUITY_DISPLAY_BYTES', 1)
    monkeypatch.setattr(np, 'load', lambda *_a, **_k: pytest.fail('Allocated oversized data'))
    with pytest.raises(HTTPException) as error:
        helpers.load_equity_arrays(path)
    assert error.value.status_code == 413
