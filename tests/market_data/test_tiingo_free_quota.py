"""Starter bandwidth accounting follows the public Tiingo allowance."""

from datetime import datetime, timezone
import json


def test_starter_monthly_bandwidth_is_exhausted_at_one_decimal_gb(tmp_path, monkeypatch):
    from backend.market import hyperliquid_best_1m as tiingo
    path = tmp_path / 'usage.json'
    now = datetime.now(timezone.utc)
    path.write_text(json.dumps({'entries': {'fixture': dict(
        month_key=now.strftime('%Y%m'), month_bytes=1_000_000_001)}}))
    monkeypatch.setattr(tiingo, '_tiingo_usage_state_path', lambda: path)
    before = path.read_bytes()
    snapshot = tiingo.read_tiingo_usage_snapshot(usage_id='fixture')
    assert snapshot['month_bytes_remaining'] == 0
    assert snapshot['month_bytes_limit'] == 1_000_000_000
    assert path.read_bytes() == before
