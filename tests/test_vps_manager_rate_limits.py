"""Offline coverage for VPS Manager Hyperliquid account-limit history."""

from __future__ import annotations

import json
import asyncio
import time
from types import SimpleNamespace
from pathlib import Path

import pytest
from fastapi import HTTPException

from api import vps_manager


WALLET = "0x33211c68b5e71794507163d6fdd3adabc4eb10c3"


@pytest.mark.parametrize('version', ['7', '8', '9'])
def test_cached_account_samples_keep_each_runtime_identity(monkeypatch, version, tmp_path):
    """All runtime generations import cached samples without querying Hyperliquid."""
    from api import vps
    now = int(time.time())
    snapshot = {f'v{version}_instances': {'host-a': [
        {'name': 'fixture', 'user': 'account', 'running': True,
         'hl_rate_limit': {'used': 12, 'cap': 100, 'sampled_at': now}},
    ]}}
    monkeypatch.setattr(vps_manager, '_hl_rate_limit_accounts', {})
    monkeypatch.setattr(vps_manager, '_configured_hl_wallets', lambda: {WALLET: ['account']})
    monkeypatch.setattr(vps, 'get_monitor_state_snapshot', lambda: snapshot)
    _history_in_tmp(monkeypatch, tmp_path)
    vps_manager._append_hl_rate_limit_sample(WALLET, now-300, 7, 100)

    async def run_one_sample():
        """Join the real collector even when a missing generation times out."""
        task = asyncio.create_task(vps_manager._poll_hl_rate_limits())
        try:
            async def ready():
                """Wait for the real cache importer to publish the synthetic sample."""
                while vps_manager._hl_rate_limit_accounts.get(WALLET, {}).get('state') != 'ok':
                    await asyncio.sleep(0.01)
            await asyncio.wait_for(ready(), timeout=2)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    asyncio.run(run_one_sample())
    account = vps_manager._hl_rate_limit_accounts[WALLET]
    assert account['used'] == 12 and account['cap'] == 100
    assert account['remaining_changes']['5m'] == {'delta': -5, 'since': now-300}
    assert account['bots'] == [{'name': 'fixture', 'host': 'host-a', 'pb_version': version}]


def _history_in_tmp(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Redirect all history access to the test's temporary directory."""
    root = tmp_path / "hl_history"
    monkeypatch.setattr(vps_manager, "_HL_RATE_LIMIT_HISTORY_DIR", root)
    monkeypatch.setattr(vps_manager, "_HL_RATE_LIMIT_HISTORY_FILE", root / "samples.json")


def test_history_persists_deduplicates_and_prunes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Counter samples survive a read, replace duplicate times, and expire after thirty days."""
    _history_in_tmp(monkeypatch, tmp_path)
    now = int(time.time())
    vps_manager._append_hl_rate_limit_sample(WALLET, now - 86401, 1, 10)
    vps_manager._append_hl_rate_limit_sample(WALLET, now, 2, 10)
    vps_manager._append_hl_rate_limit_sample(WALLET, now, 3, 11)

    assert vps_manager._get_hl_rate_limit_history(WALLET) == [
        {"sampled_at": now, "used": 3, "cap": 11}
    ]
    assert len(vps_manager._get_hl_rate_limit_history(WALLET, 3)) == 2
    stored = json.loads(vps_manager._hl_history_path(WALLET).read_text())
    assert stored == [[now - 86401, 1, 10], [now, 3, 11]]


def test_legacy_history_seeds_per_wallet_and_rolls_off(monkeypatch, tmp_path):
    """Preserve shared-file samples and isolate wallets across migration and expiry."""
    _history_in_tmp(monkeypatch, tmp_path)
    now = int(time.time())
    monkeypatch.setattr(vps_manager.time, 'time', lambda: now)
    other = '0x' + '9' * 40
    old = vps_manager._HL_RATE_LIMIT_HISTORY_FILE
    old.parent.mkdir()
    old.write_text(json.dumps({WALLET: [[now-300, 12, 20]], other: [[now-300, 9, 10]]}))
    assert vps_manager._get_hl_rate_limit_history(WALLET)[0]['used'] == 12
    vps_manager._append_hl_rate_limit_sample(WALLET, now, 13, 20)
    assert vps_manager._get_hl_rate_limit_history(other)[0]['used'] == 9
    now += 30*86400
    vps_manager._append_hl_rate_limit_sample(WALLET, now, 18, 21)
    assert [p['used'] for p in vps_manager._get_hl_rate_limit_history(WALLET, 30)] == [13,18]
    assert len(json.loads(vps_manager._hl_history_path(WALLET).read_text())) == 2


def test_history_endpoint_exposes_only_named_account(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The authenticated handler resolves an account without returning its wallet."""
    _history_in_tmp(monkeypatch, tmp_path)
    now = int(time.time())
    vps_manager._append_hl_rate_limit_sample(WALLET, now, 7, 100)
    monkeypatch.setattr(vps_manager, "_configured_hl_wallets", lambda: {WALLET: ["hl_mani11"]})
    from backend.credentials import User

    account = SimpleNamespace(is_vault=False)
    monkeypatch.setattr(User, "Users", lambda: SimpleNamespace(find_user=lambda name: account))

    response = vps_manager.get_hl_user_rate_limit_history("hl_mani11", session=object())
    payload = json.loads(response.body)
    assert payload["account"] == "hl_mani11"
    assert payload["window_seconds"] == 86400
    for days in (3,7,14,30):
        result = vps_manager.get_hl_user_rate_limit_history("hl_mani11", session=object(), days=days)
        assert json.loads(result.body)["window_seconds"] == days * 86400
    with pytest.raises(HTTPException) as invalid_range:
        vps_manager.get_hl_user_rate_limit_history("hl_mani11", session=object(), days=31)
    assert invalid_range.value.status_code == 400
    assert payload["samples"] == [{"sampled_at": now, "used": 7, "cap": 100}]
    assert payload["is_vault"] is False
    assert WALLET not in response.body.decode()

    account.is_vault = True
    vault_response = vps_manager.get_hl_user_rate_limit_history("hl_mani11", session=object())
    assert json.loads(vault_response.body)["is_vault"] is True

    with pytest.raises(HTTPException) as invalid:
        vps_manager.get_hl_user_rate_limit_history("..", session=object())
    assert invalid.value.status_code == 400
    with pytest.raises(HTTPException) as missing:
        vps_manager.get_hl_user_rate_limit_history("unknown", session=object())
    assert missing.value.status_code == 404


@pytest.mark.parametrize('used,cap,expected', [(9,100,1),(12,110,8),(10,100,0),(200,100,-90)])
def test_remaining_change_uses_prior_distinct_timestamp(monkeypatch, tmp_path, used, cap, expected):
    """Compare actual remaining requests even with cap changes and duplicate samples."""
    _history_in_tmp(monkeypatch, tmp_path)
    now = int(time.time())
    append = vps_manager._append_hl_rate_limit_sample
    assert append(WALLET, now-300, 10, 100) == {}
    append(WALLET, now, 15, 100)
    assert append(WALLET, now, used, cap) == {'5m': {'since': now-300, 'delta': expected}}


def test_remaining_windows_and_live_key_read(monkeypatch, tmp_path):
    """A live read updates all three deltas without changing stored bot samples."""
    _history_in_tmp(monkeypatch, tmp_path)
    now = int(time.time())
    monkeypatch.setattr(vps_manager.time, 'time', lambda: now)
    monkeypatch.setattr(vps_manager, '_configured_hl_wallets', lambda: {WALLET: ['active']})
    monkeypatch.setattr(vps_manager, '_hl_rate_limit_accounts', {})
    monkeypatch.setattr(vps_manager, '_read_hl_rate_limit_now', lambda address: (20, 100))
    for age, used, cap in [(86400+24, 20, 90), (3600-45, 20, 100), (310, 15, 100),
                           (302, 17, 100), (20, 19, 100)]:
        vps_manager._append_hl_rate_limit_sample(WALLET, now-age, used, cap)
    original = vps_manager._hl_history_path(WALLET).read_bytes()
    vps_manager.get_hl_user_rate_limit_live('active', session=object())
    response = json.loads(vps_manager.get_hl_user_rate_limits(session=object()).body)
    account = response['accounts'][0]
    assert account['remaining_changes'] == {
        '5m': {'since': now-302, 'delta': -3},
        '1h': {'since': now-3555, 'delta': 0},
        '24h': {'since': now-86424, 'delta': 10},
    }
    assert account['remaining_change'] == account['remaining_changes']['5m']
    assert vps_manager._hl_history_path(WALLET).read_bytes() == original


def test_remaining_missing_and_tied_samples():
    """Prefer older ties and leave a gap outside half the five-minute interval."""
    now = 100000
    points = {now-age: [now-age, 10, 90] for age in (0, 149, 3450, 3750, 86551)}
    assert vps_manager._hl_remaining_changes(points, now, 20, 100) == {
        '1h': {'since': now-3750, 'delta': 0}}
