"""Shared SQLite statements for observed hourly balances, always in source time."""

SERVICE = "BalanceSnapshots"

SCHEMA = """CREATE TABLE IF NOT EXISTS balance_snapshots (
    user TEXT NOT NULL, hour INTEGER NOT NULL,
    timestamp INTEGER NOT NULL, balance REAL NOT NULL,
    PRIMARY KEY(user, hour)
) WITHOUT ROWID"""

# Capture existing rows too, including accounts updated outside the PBData poller.
# The source timestamp, never the local sync clock, determines the UTC bucket.
CAPTURE = """INSERT INTO balance_snapshots(user, hour, timestamp, balance)
    SELECT user, CAST(timestamp / 3600000 AS INTEGER), timestamp, balance
    FROM balances WHERE typeof(balance) IN ('integer','real')
    AND typeof(timestamp)='integer' AND timestamp>=0
    AND user=?
    ON CONFLICT(user, hour) DO UPDATE SET timestamp=excluded.timestamp,
        balance=excluded.balance WHERE excluded.timestamp > balance_snapshots.timestamp"""
