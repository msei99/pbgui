"""Wallet observations must originate at the exchange polling database."""
import sqlite3
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from backend.database import Database as database_module


@pytest.fixture
def wallet_db(tmp_path, monkeypatch):
    monkeypatch.setattr(database_module, "PBGDIR", tmp_path)
    conn = sqlite3.connect(":memory:")
    db = object.__new__(database_module.Database)
    db._write_lock = threading.Lock()
    db._connect = lambda: conn
    yield db, conn
    conn.close()


def test_startup_migrates_and_seeds_existing_wallets(wallet_db):
    db, conn = wallet_db
    conn.execute("CREATE TABLE balances (id INTEGER PRIMARY KEY, timestamp INTEGER, balance REAL, user TEXT UNIQUE)")
    conn.executemany("INSERT INTO balances(timestamp,balance,user) VALUES (?,?,?)",
                     [(3599999, 50, "alice"), (3600001, 80, "bob")])
    conn.commit()
    db.create_tables()
    db.create_tables()
    assert conn.execute("SELECT user,hour,timestamp,balance FROM balance_snapshots ORDER BY user").fetchall() == [
        ("alice", 0, 3599999, 50), ("bob", 1, 3600001, 80)]


def test_direct_balance_updates_keep_latest_observation_per_source_hour(wallet_db):
    db, conn = wallet_db
    db.create_tables()
    for stamp, balance in [(3599999, 50), (3600001, 80), (3600002, 90), (7200001, 100)]:
        db.update_balance(conn, [stamp, balance, "alice"])
    assert conn.execute("SELECT hour,timestamp,balance FROM balance_snapshots ORDER BY hour").fetchall() == [
        (0, 3599999, 50), (1, 3600002, 90), (2, 7200001, 100)]
    assert conn.execute("SELECT id,timestamp,balance FROM balances").fetchall() == [(1, 7200001, 100)]


def test_update_preserves_previous_wallet_before_overwriting(wallet_db):
    db, conn = wallet_db
    db.create_tables()
    conn.execute("INSERT INTO balances(timestamp,balance,user) VALUES(3599999,50,'alice')")
    conn.commit()
    db.update_balance(conn, [3600001, 80, "alice"])
    assert conn.execute("SELECT hour,balance FROM balance_snapshots ORDER BY hour").fetchall() == [(0, 50), (1, 80)]


def test_pbdata_exchange_poll_records_wallet_snapshot(wallet_db):
    db, conn = wallet_db
    db.create_tables()
    exchange = SimpleNamespace(fetch_balance=Mock(return_value=123.5))
    db.update_balances(SimpleNamespace(name="alice", exchange="binance"), _exchange=exchange)
    exchange.fetch_balance.assert_called_once_with("swap")
    wallet = conn.execute("SELECT timestamp,balance FROM balances WHERE user='alice'").fetchone()
    assert conn.execute("SELECT hour,timestamp,balance FROM balance_snapshots WHERE user='alice'").fetchall() == [
        (wallet[0] // 3600000, wallet[0], 123.5)]


def test_snapshot_failure_rolls_back_wallet_update(wallet_db):
    db, conn = wallet_db
    db.create_tables()
    db.update_balance(conn, [3599999, 50, "alice"])
    conn.execute("""CREATE TRIGGER fail_snapshot BEFORE INSERT ON balance_snapshots
                    WHEN NEW.timestamp >= 3600000
                    BEGIN SELECT RAISE(ABORT, 'snapshot write failed'); END""")
    conn.commit()
    db.update_balance(conn, [3600001, 80, "alice"])
    assert conn.execute("SELECT timestamp,balance FROM balances").fetchall() == [(3599999, 50)]
    assert conn.execute("SELECT timestamp,balance FROM balance_snapshots").fetchall() == [(3599999, 50)]
