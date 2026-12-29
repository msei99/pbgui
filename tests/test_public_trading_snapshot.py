"""Offline checks for public snapshot validation, ordering and failure recovery."""
from datetime import datetime, timezone
import json
from pathlib import Path

import pytest

from tools.update_public_trading import account_url, build_snapshot, load_manifest, write_snapshot

NOW = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)


def accounts():
    """Return public fixture identities without reading live runtime data."""
    return [
        {"name": "First", "provider": "bybit", "identifier": "EOoAZdiSUT1TNjg4m6wZeA=="},
        {"name": "Second", "provider": "bybit", "identifier": "rTDYjGCX3dovHsb1Z29zxw=="},
    ]


def verified(roi):
    """Construct a validated fixture response in public display units."""
    return {"state": "verified", "metrics_verified": True,
            "metrics": {"roi_pct": roi, "drawdown_pct": 2.0, "sharpe": 1.0}}


def test_failed_account_keeps_original_metrics_and_timestamp(tmp_path):
    """Retain old values without turning a failed response into a new zero ROI."""
    rows = accounts()
    previous = build_snapshot(rows, {}, fetcher=lambda row: verified(9), now=NOW)
    previous["accounts"][0]["verified_at"] = '2026-12-28T12:00:00+00:00'

    def fetch(row):
        """Fail the first account while preserving another account's negative ROI."""
        return {"state": "api_error"} if row["name"] == "First" else verified(-3)

    snapshot = build_snapshot(rows, previous, fetcher=fetch, now=NOW)
    assert [row["name"] for row in snapshot["accounts"]] == ["Second", "First"]
    old = snapshot["accounts"][1]
    assert old["verified_at"] == '2026-12-28T12:00:00+00:00'
    assert old["metrics"]["roi_pct"] == 9
    assert old["source_status"] == "api_error"
    output = tmp_path / 'public.json'
    write_snapshot(output, snapshot)
    assert json.loads(output.read_text()) == snapshot


def test_missing_data_is_not_a_zero_and_fresh_rows_are_sorted():
    """New failures remain unknown while fresh rows use numerical ROI order."""
    rows = accounts()
    snapshot = build_snapshot(rows, {}, fetcher=lambda row: {"state": "http_error"}, now=NOW)
    assert all(row["metrics"] is None and row["verified_at"] is None for row in snapshot["accounts"])
    snapshot = build_snapshot(rows, {}, fetcher=lambda row: verified(4 if row["name"] == 'First' else 20), now=NOW)
    assert [row["name"] for row in snapshot["accounts"]] == ['Second', 'First']


@pytest.mark.parametrize('change', [
    {"identifier": '../secret'}, {"provider": 'other'}, {"identifier": 'x\nheader'},
])
def test_identifiers_cannot_select_paths_or_hosts(change):
    """Reject malformed manifest identities before making a request."""
    with pytest.raises(ValueError):
        account_url({**accounts()[0], **change}, api=True)


def test_future_or_invalid_previous_metrics_are_not_republished():
    """Do not launder malformed cache values into a valid public snapshot."""
    for patch in ({"verified_at": '2027-01-01T00:00:00+00:00'},
                  {"metrics": {"roi_pct": float('nan'), "drawdown_pct": 1, "sharpe": 1}}):
        old = {**accounts()[0], "verified_at": NOW.isoformat(), "metrics": verified(5)["metrics"], **patch}
        snapshot = build_snapshot(accounts()[:1], {"accounts": [old]}, fetcher=lambda row: {"state": "api_error"}, now=NOW)
        assert snapshot['accounts'][0]['metrics'] is None


def test_public_manifest_is_unique_and_preserves_encoded_leader_marks():
    """Include exactly the approved offers and URL-encode base64 plus characters."""
    manifest = load_manifest(Path(__file__).resolve().parents[1] / 'site/data/trading-accounts.json')
    assert len(manifest) == 18
    assert sum(row['provider'] == 'bybit' for row in manifest) == 16
    row = next(row for row in manifest if row['name'] == 'manicptlowrisk')
    assert '%2B' in account_url(row)
    assert '+' not in account_url(row)
