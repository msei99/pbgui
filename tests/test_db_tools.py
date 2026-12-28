"""Tests for DB tools SQLite cleanup and copy helpers."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
import sys
import threading
from contextlib import ExitStack, closing
from types import SimpleNamespace
from pathlib import Path

import pytest

from backend.database import Database as database_mod
from backend.services.PBData import PBData
from api import db_tools
from master import async_pool as async_pool_mod
from backend.services import task_worker
from test_sqlite_security import QUOTED_SCHEMA_CHANGES


@pytest.fixture(autouse=True)
def isolate_db_tools_runtime(tmp_path, monkeypatch):
    """Keep default INI reads, runtime paths and temporary staging inside the test."""
    monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(database_mod, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(db_tools.pbgui_purefunc, "pbgui_ini_path", lambda: tmp_path / "pbgui.ini")
    monkeypatch.setattr(db_tools.tempfile, "tempdir", str(tmp_path))


@pytest.mark.parametrize("old,new", QUOTED_SCHEMA_CHANGES)
def test_restore_route_runner_rejects_quoted_schema_before_install(tmp_path, monkeypatch, old, new):
    """The real restore runner's staging helper raises HTTP 400 without installing."""
    from fastapi import HTTPException
    from unittest.mock import AsyncMock, Mock
    from test_sqlite_backup_restore import _main_schema

    backup_dir = db_tools._backup_dir()
    backup_dir.mkdir(parents=True)
    source = backup_dir / "quoted-pbgui.db"
    _main_schema(source, change=("history", old, new))
    live = db_tools._local_db_path(db_tools.MAIN_DB_NAME)
    _main_schema(live)
    before, source_before = live.read_bytes(), source.read_bytes()
    runners = []
    operation = db_tools.OperationProgress(id="quoted-schema", kind="restore-backups", total=10)

    def start(kind, total, runner):
        """Capture only scheduling; execute the actual route runner below."""
        runners.append(runner)
        return operation

    install = AsyncMock(side_effect=AssertionError("Invalid schema must never install"))
    validate = Mock(wraps=db_tools._assert_sqlite_integrity)
    monkeypatch.setattr(db_tools, "_start_operation", start)
    monkeypatch.setattr(db_tools, "_install_db_bundle", install)
    monkeypatch.setattr(db_tools, "_assert_sqlite_integrity", validate)

    async def exercise():
        """Keep the asynchronous operation response contract, inspecting its runner."""
        await db_tools.restore_backups_run(db_tools.BackupActionRequest(backups=[source.name]), session=None)
        assert len(runners) == 1
        with pytest.raises(HTTPException) as error:
            await runners[0](operation)
        assert error.value.status_code == 400

    asyncio.run(exercise())
    validate.assert_called_once()
    install.assert_not_called()
    assert live.read_bytes() == before
    assert source.read_bytes() == source_before
    assert not list(tmp_path.glob("pbgui-db-tools-restore-*"))


def _bundle(tmp_path: Path, name: str) -> dict[str, Path]:
    """Create an empty DB tools bundle with the production schemas."""

    paths = {
        db_tools.MAIN_DB_NAME: tmp_path / f"{name}-pbgui.db",
        db_tools.TRADES_DB_NAME: tmp_path / f"{name}-pbgui_trades.db",
    }
    for db_name, path in paths.items():
        db_tools._ensure_schema(path, db_name)
    return paths


def _insert_sample(paths: dict[str, Path], user: str, prefix: str, ts: int) -> None:
    """Insert one row in each user-owned table for a user."""

    with sqlite3.connect(paths[db_tools.MAIN_DB_NAME]) as conn:
        conn.execute(
            "INSERT INTO history(symbol,timestamp,income,uniqueid,user) VALUES(?,?,?,?,?)",
            ("BTCUSDT", ts, 1.0, f"hist-{prefix}", user),
        )
        conn.execute(
            "INSERT INTO position(symbol,timestamp,psize,upnl,entry,user,side) VALUES(?,?,?,?,?,?,?)",
            ("BTCUSDT", ts, 0.1, 2.0, 100.0, user, "long"),
        )
        conn.execute(
            "INSERT INTO orders(symbol,timestamp,amount,price,side,uniqueid,user) VALUES(?,?,?,?,?,?,?)",
            ("BTCUSDT", ts, 0.1, 100.0, "buy", f"order-{prefix}", user),
        )
        conn.execute(
            "INSERT INTO prices(symbol,timestamp,price,user) VALUES(?,?,?,?)",
            ("BTCUSDT", ts, 100.0, user),
        )
        conn.execute(
            "INSERT OR REPLACE INTO balances(timestamp,balance,user) VALUES(?,?,?)",
            (ts, 1000.0, user),
        )
        conn.execute(
            "INSERT OR REPLACE INTO history_scan_meta(user,exchange,last_scan_ts) VALUES(?,?,?)",
            (user, "binance", ts),
        )
        conn.commit()
    with sqlite3.connect(paths[db_tools.TRADES_DB_NAME]) as conn:
        conn.execute(
            "INSERT INTO executions(exchange,symbol,timestamp,side,price,qty,fee,realized_pnl,order_id,trade_id,user,raw_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            ("binance", "BTCUSDT", ts, "buy", 100.0, 0.1, 0.01, 1.0, f"oid-{prefix}", f"trade-{prefix}", user, "{}"),
        )
        conn.commit()


@pytest.fixture
def listing_paths(tmp_path):
    """Create nullable user tables for listing-only edge cases without runtime data."""
    paths = {name: tmp_path / name for name in db_tools.DB_FILE_NAMES}
    for spec in db_tools.TABLE_SPECS:
        with closing(sqlite3.connect(paths[spec.db_name])) as conn:
            conn.execute(f'CREATE TABLE "{spec.table}" (user TEXT)')
            conn.commit()
    return paths


@pytest.fixture
def track_listing_connections(monkeypatch):
    """Instrument real SQLite connections, SQL and bundle ownership on demand."""
    original_connect = sqlite3.connect
    original_bundle = db_tools._connect_bundle

    def start(*, dqs=None):
        """Install counters after isolated test data has been prepared."""
        records = SimpleNamespace(bundles=0, connections=[], closed=[], statements=[])

        class TrackedConnection(sqlite3.Connection):
            """Record deterministic cleanup while exercising real SQLite."""

            def close(self):
                """Count each close, including accidental double closes."""
                records.closed.append(self)
                super().close()

        def connect(*args, **kwargs):
            """Create a tracked connection with optional strict identifier parsing."""
            conn = original_connect(*args, factory=TrackedConnection, **kwargs)
            records.connections.append(conn)
            if dqs is not None:
                conn.setconfig(sqlite3.SQLITE_DBCONFIG_DQS_DML, dqs)
            conn.set_trace_callback(records.statements.append)
            return conn

        def bundle(paths):
            """Count calls independently of underlying connection creation."""
            records.bundles += 1
            return original_bundle(paths)

        monkeypatch.setattr(db_tools.sqlite3, "connect", connect)
        monkeypatch.setattr(db_tools, "_connect_bundle", bundle)
        return records

    return start


def _assert_listing_connections_closed(records):
    """Require exactly one bundle, two connections, and one close per connection."""
    assert records.bundles == 1
    assert len(records.connections) == 2
    assert records.closed == records.connections
    for conn in records.connections:
        with pytest.raises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1")


@pytest.mark.parametrize("user_count", [2, 50])
def test_list_users_grouped_query_budget(tmp_path, track_listing_connections, user_count):
    """Production schemas need one bundle and seven data queries at either scale."""
    paths = _bundle(tmp_path, "listing")
    names = [f"user-{index:03}" for index in range(user_count)]
    for name in names:
        _insert_sample(paths, name, name, 1000)
    records = track_listing_connections()

    rows = db_tools.list_users_with_counts(paths)

    keys = [f"{spec.db_name}:{spec.table}" for spec in db_tools.TABLE_SPECS]
    assert rows == [{"user": name, "total": 7, "tables": dict.fromkeys(keys, 1)} for name in names]
    _assert_listing_connections_closed(records)
    selects = [sql for sql in records.statements if sql.startswith("SELECT")]
    metadata = [sql for sql in selects if "sqlite_master" in sql]
    data_queries = [sql for sql in selects if "sqlite_master" not in sql]
    assert len(metadata) == len(db_tools.TABLE_SPECS)
    assert len(data_queries) == len(db_tools.TABLE_SPECS)
    assert all("GROUP BY" in sql and "DISTINCT" not in sql for sql in data_queries)
    for row in rows:
        assert list(row["tables"]) == keys
        assert db_tools.count_user_rows(paths, [row["user"]]) == {
            "total": row["total"], "tables": row["tables"],
        }


def test_list_users_preserves_names_counts_and_union(listing_paths):
    """Raw display names retain trimmed selection counts, including empty selections."""
    data = {
        "history": ["alice", "alice", "bob", " bob", " bob", "   ", None, ""],
        "position": ["alice"],
        "history_scan_meta": ["Zed"],
        "executions": ["bob", "bob", "trade-only"],
    }
    for spec in db_tools.TABLE_SPECS:
        with closing(sqlite3.connect(listing_paths[spec.db_name])) as conn:
            conn.executemany(f'INSERT INTO "{spec.table}" VALUES (?)', [(name,) for name in data.get(spec.table, [])])
            conn.commit()

    rows = db_tools.list_users_with_counts(listing_paths)

    assert [row["user"] for row in rows] == ["   ", " bob", "alice", "bob", "trade-only", "Zed"]
    assert rows[0] == {"user": "   ", "total": 0, "tables": {}}
    expected = {
        " bob": {"history": 1, "executions": 2},
        "alice": {"history": 2, "position": 1},
        "bob": {"history": 1, "executions": 2},
        "trade-only": {"executions": 1},
        "Zed": {"history_scan_meta": 1},
    }
    for row in rows[1:]:
        tables = {f"{spec.db_name}:{spec.table}": expected[row["user"]].get(spec.table, 0) for spec in db_tools.TABLE_SPECS}
        assert row == {"user": row["user"], "total": sum(tables.values()), "tables": tables}
        assert list(row["tables"]) == list(tables)
        assert db_tools.count_user_rows(listing_paths, [row["user"]]) == {"total": row["total"], "tables": tables}


@pytest.mark.parametrize("drop_tables", [False, True])
def test_list_users_empty_bundle(listing_paths, track_listing_connections, drop_tables):
    """Empty or absent handled tables return no users and release both connections."""
    if drop_tables:
        for spec in db_tools.TABLE_SPECS:
            with closing(sqlite3.connect(listing_paths[spec.db_name])) as conn:
                conn.execute(f'DROP TABLE "{spec.table}"')
                conn.commit()
    records = track_listing_connections()
    assert db_tools.list_users_with_counts(listing_paths) == []
    _assert_listing_connections_closed(records)


def test_list_users_missing_table_counts_zero(listing_paths):
    """Absent tables retain their zero-valued keys in the response."""
    with closing(sqlite3.connect(listing_paths[db_tools.MAIN_DB_NAME])) as conn:
        conn.execute("DROP TABLE history")
        conn.execute("INSERT INTO position VALUES ('alice')")
        conn.commit()
    tables = {f"{spec.db_name}:{spec.table}": int(spec.table == "position") for spec in db_tools.TABLE_SPECS}
    assert db_tools.list_users_with_counts(listing_paths) == [{"user": "alice", "total": 1, "tables": tables}]
    assert db_tools.count_user_rows(listing_paths, ["alice"]) == {"total": 1, "tables": tables}


@pytest.mark.parametrize("name", ["..", ".", "a/b", "a\\b", "a\x00b"])
def test_list_users_invalid_name_closes_bundle(listing_paths, track_listing_connections, name):
    """Persisted invalid names still raise HTTP 400 and close the full bundle."""
    from fastapi import HTTPException

    with closing(sqlite3.connect(listing_paths[db_tools.MAIN_DB_NAME])) as conn:
        conn.execute("INSERT INTO history VALUES (?)", (name,))
        conn.commit()
    records = track_listing_connections()
    with pytest.raises(HTTPException) as error:
        db_tools.list_users_with_counts(listing_paths)
    assert error.value.status_code == 400
    _assert_listing_connections_closed(records)


@pytest.mark.parametrize("dqs", [True, False])
def test_list_users_missing_column_preserves_sqlite_behavior(listing_paths, track_listing_connections, dqs):
    """Missing columns keep SQLite's literal fallback or strict SQL error behavior."""
    if not hasattr(sqlite3.Connection, "setconfig"):
        pytest.skip("Explicit SQLite DQS configuration requires Python 3.12+")
    with closing(sqlite3.connect(listing_paths[db_tools.MAIN_DB_NAME])) as conn:
        conn.execute("DROP TABLE history")
        conn.execute("CREATE TABLE history (other TEXT)")
        conn.execute("INSERT INTO history VALUES ('sample')")
        conn.commit()
    records = track_listing_connections(dqs=dqs)
    if dqs:
        tables = {f"{spec.db_name}:{spec.table}": int(spec.table == "history") for spec in db_tools.TABLE_SPECS}
        assert db_tools.list_users_with_counts(listing_paths) == [{"user": "user", "total": 1, "tables": tables}]
    else:
        with pytest.raises(sqlite3.OperationalError):
            db_tools.list_users_with_counts(listing_paths)
    _assert_listing_connections_closed(records)
    if dqs:
        assert db_tools.count_user_rows(listing_paths, ["user"]) == {"total": 1, "tables": tables}
    else:
        with pytest.raises(sqlite3.OperationalError):
            db_tools.count_user_rows(listing_paths, ["user"])


def test_delete_user_rows_removes_all_user_tables(tmp_path: Path) -> None:
    """Deleting a user removes rows from every handled table only for that user."""

    paths = _bundle(tmp_path, "delete-all")
    _insert_sample(paths, "alice", "alice", 1000)
    _insert_sample(paths, "bob", "bob", 1000)

    result = db_tools.delete_user_rows(paths, ["alice"])

    assert result["total"] == 7
    assert db_tools.count_user_rows(paths, ["alice"])["total"] == 0
    assert db_tools.count_user_rows(paths, ["bob"])["total"] == 7


def test_delete_user_rows_older_than_uses_timestamp_columns(tmp_path: Path) -> None:
    """Older-than cleanup keeps newer rows for the selected user."""

    paths = _bundle(tmp_path, "delete-older")
    _insert_sample(paths, "alice", "old", 1000)
    _insert_sample(paths, "alice", "new", 3000)

    result = db_tools.delete_user_rows(paths, ["alice"], cutoff_ms=1500)

    assert result["total"] == 5
    assert db_tools.count_user_rows(paths, ["alice"])["total"] == 7


def test_copy_user_rows_add_missing_keeps_existing_target_rows(tmp_path: Path) -> None:
    """Add-missing mode imports absent rows without duplicating existing keys."""

    source = _bundle(tmp_path, "source-add")
    target = _bundle(tmp_path, "target-add")
    _insert_sample(source, "alice", "same", 1000)
    _insert_sample(source, "alice", "new", 2000)
    _insert_sample(target, "alice", "same", 1000)

    result = db_tools.copy_user_rows(source, target, ["alice"], "add_missing")

    counts = db_tools.count_user_rows(target, ["alice"])

    assert result["inserted"] == 4
    assert result["skipped"] == 8
    assert counts["tables"]["pbgui.db:history"] == 2
    assert counts["tables"]["pbgui.db:balances"] == 1
    assert counts["tables"]["pbgui_trades.db:executions"] == 2


def test_copy_user_rows_replace_replaces_target_user_data(tmp_path: Path) -> None:
    """Replace mode deletes the target user first, then imports source rows."""

    source = _bundle(tmp_path, "source-replace")
    target = _bundle(tmp_path, "target-replace")
    _insert_sample(source, "alice", "source", 2000)
    _insert_sample(target, "alice", "target", 1000)
    _insert_sample(target, "bob", "bob", 1000)

    result = db_tools.copy_user_rows(source, target, ["alice"], "replace")

    alice_counts = db_tools.count_user_rows(target, ["alice"])
    bob_counts = db_tools.count_user_rows(target, ["bob"])

    assert result["inserted"] == 7
    assert result["skipped"] == 0
    assert alice_counts["total"] == 7
    assert bob_counts["total"] == 7


def test_incremental_sync_helpers_copy_append_rows_and_replace_state(tmp_path: Path) -> None:
    """Sync helpers copy append rows with overlap and replace small state tables."""

    source = _bundle(tmp_path, "sync-source")
    target = _bundle(tmp_path, "sync-target")
    _insert_sample(source, "alice", "same", 1000)
    _insert_sample(source, "alice", "new", 2000)
    _insert_sample(target, "alice", "same", 1000)

    history_spec = next(spec for spec in db_tools.TABLE_SPECS if spec.table == "history")
    execution_spec = next(spec for spec in db_tools.TABLE_SPECS if spec.table == "executions")
    balance_spec = next(spec for spec in db_tools.TABLE_SPECS if spec.table == "balances")

    history_payload = db_tools._fetch_sync_rows_from_paths(source, history_spec, ["alice"], "append", {"alice": 0})
    history_stats = db_tools._apply_sync_rows_to_paths(target, history_spec, ["alice"], "append", history_payload)
    repeated_history_stats = db_tools._apply_sync_rows_to_paths(target, history_spec, ["alice"], "append", history_payload)
    execution_payload = db_tools._fetch_sync_rows_from_paths(source, execution_spec, ["alice"], "append", {"alice": 0})
    execution_stats = db_tools._apply_sync_rows_to_paths(target, execution_spec, ["alice"], "append", execution_payload)
    balance_payload = db_tools._fetch_sync_rows_from_paths(source, balance_spec, ["alice"], "state")
    balance_stats = db_tools._apply_sync_rows_to_paths(target, balance_spec, ["alice"], "state", balance_payload)

    assert history_stats == {"fetched": 2, "inserted": 1, "skipped": 1, "deleted": 0, "inserted_users": ["alice"]}
    assert repeated_history_stats == {"fetched": 2, "inserted": 0, "skipped": 2, "deleted": 0, "inserted_users": []}
    assert execution_stats == {"fetched": 2, "inserted": 1, "skipped": 1, "deleted": 0, "inserted_users": ["alice"]}
    assert balance_stats == {"fetched": 1, "inserted": 1, "skipped": 0, "deleted": 0, "inserted_users": ["alice"]}
    with sqlite3.connect(target[db_tools.MAIN_DB_NAME]) as conn:
        assert conn.execute("SELECT COUNT(*) FROM history WHERE user='alice'").fetchone()[0] == 2
        assert conn.execute("SELECT id, timestamp, balance FROM balances WHERE user='alice'").fetchone() == (1, 2000, 1000.0)
    with sqlite3.connect(target[db_tools.TRADES_DB_NAME]) as conn:
        assert conn.execute("SELECT COUNT(*) FROM executions WHERE user='alice'").fetchone()[0] == 2


def test_balance_sync_preserves_local_ids_and_removes_only_missing_selected_users(tmp_path: Path) -> None:
    """Remote rowid collisions must not erase a selected local balance."""
    source = _bundle(tmp_path, "source-balances")
    target = _bundle(tmp_path, "target-balances")
    with sqlite3.connect(source[db_tools.MAIN_DB_NAME]) as conn:
        conn.execute("INSERT INTO balances(id,timestamp,balance,user) VALUES(1,200,20,'alice')")
    with sqlite3.connect(target[db_tools.MAIN_DB_NAME]) as conn:
        conn.executemany(
            "INSERT INTO balances(id,timestamp,balance,user) VALUES(?,?,?,?)",
            [(1, 100, 10, "bob"), (2, 100, 10, "alice"), (3, 100, 10, "charlie")],
        )
    spec = next(spec for spec in db_tools.TABLE_SPECS if spec.table == "balances")
    payload = db_tools._fetch_sync_rows_from_paths(source, spec, ["alice", "charlie"], "state")
    result = db_tools._apply_sync_rows_to_paths(target, spec, ["alice", "charlie"], "state", payload)
    assert result == {"fetched": 1, "inserted": 1, "skipped": 0, "deleted": 1, "inserted_users": ["alice"]}
    with sqlite3.connect(target[db_tools.MAIN_DB_NAME]) as conn:
        assert conn.execute("SELECT id,timestamp,balance,user FROM balances ORDER BY id").fetchall() == [
            (1, 100, 10.0, "bob"), (2, 200, 20.0, "alice"),
        ]


def test_sync_verification_allows_extra_append_history_but_requires_current_state(monkeypatch) -> None:
    """Extra local history survives append sync without masking stale state."""
    history = db_tools.MAIN_TABLES[0]
    balances = db_tools.MAIN_TABLES[4]
    monkeypatch.setattr(db_tools, "TABLE_SPECS", (history, balances))
    history_key = db_tools._sync_table_key(history)
    balance_key = db_tools._sync_table_key(balances)
    source = {"tables": {
        history_key: {"count": 2, "max_timestamp": 200},
        balance_key: {"count": 1, "max_timestamp": 300},
    }}
    target = {"tables": {
        history_key: {"count": 3, "max_timestamp": 200},
        balance_key: {"count": 1, "max_timestamp": 300},
    }}

    async def stats_for_target(name, users):
        return source if name == "source" else target

    monkeypatch.setattr(db_tools, "_sync_table_stats_for_target", stats_for_target)
    verified = asyncio.run(db_tools._verify_sync_target("source", "target", ["alice"]))
    assert verified["ok"] is True
    assert verified["tables"][history_key]["ok"] is True

    target["tables"][balance_key]["max_timestamp"] = 299
    verified = asyncio.run(db_tools._verify_sync_target("source", "target", ["alice"]))
    assert verified["ok"] is False
    assert verified["tables"][balance_key]["ok"] is False

    target["tables"][balance_key]["max_timestamp"] = 300
    target["tables"][history_key]["max_timestamp"] = 199
    verified = asyncio.run(db_tools._verify_sync_target("source", "target", ["alice"]))
    assert verified["ok"] is False
    assert verified["tables"][history_key]["ok"] is False


def test_write_json_item_honors_add_missing_and_replace_modes(tmp_path: Path, monkeypatch) -> None:
    """Dashboard/template writes skip existing files unless overwrite is requested."""

    monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))

    created = asyncio.run(db_tools._write_json_item("local", "main", False, b'{"rows":1}', False, "test"))
    skipped = asyncio.run(db_tools._write_json_item("local", "main", False, b'{"rows":2}', False, "test"))
    replaced = asyncio.run(db_tools._write_json_item("local", "main", False, b'{"rows":3}', True, "test"))
    template_created = asyncio.run(db_tools._write_json_item("local", "tpl", True, b'{"cols":1}', False, "test"))

    dashboard_path = tmp_path / "data" / "dashboards" / "main.json"
    template_path = tmp_path / "data" / "dashboards" / "templates" / "tpl.json"
    assert created == "created"
    assert skipped == "skipped"
    assert replaced == "replaced"
    assert template_created == "created"
    assert dashboard_path.read_text(encoding="utf-8") == '{"rows":3}'
    assert template_path.read_text(encoding="utf-8") == '{"cols":1}'


def test_sqlite_backup_file_captures_wal_content(tmp_path: Path) -> None:
    """SQLite backup copies a WAL-mode database consistently."""

    src = tmp_path / "source.db"
    dst = tmp_path / "copy.db"
    with sqlite3.connect(src) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO items(name) VALUES('wal-row')")
        conn.commit()
        assert Path(str(src) + "-wal").exists()
        db_tools._sqlite_backup_file(src, dst)

    with sqlite3.connect(dst) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("SELECT COUNT(*) FROM items").fetchone()[0] == 1


@pytest.mark.parametrize("db_name", db_tools.DB_FILE_NAMES)
def test_local_sqlite_backups_in_same_second_are_distinct(tmp_path, monkeypatch, db_name):
    """Repeated local backups preserve earlier snapshots instead of colliding."""
    source = tmp_path / db_name
    db_tools._ensure_schema(source, db_name)
    monkeypatch.setattr(db_tools, "_timestamp", lambda: "20260905-120000")
    assert not db_tools._backup_dir().exists()
    first = Path(db_tools._backup_local_file(source, "cleanup"))
    before = first.read_bytes()
    second = Path(db_tools._backup_local_file(source, "cleanup"))
    assert first != second and second.is_file()
    assert first.read_bytes() == before
    for path in (first, second):
        assert path.parent == db_tools._backup_dir()
        assert db_tools._validate_backup_name(path.name) == path.name
        assert db_tools._backup_db_name(path.name) == db_name
    assert {item["name"] for item in asyncio.run(db_tools._list_backup_files("local"))} == {first.name, second.name}


@pytest.mark.parametrize("trades_exists", [False, True])
def test_stage_actual_database_bundle_and_restore(tmp_path, trades_exists):
    """Stage and restore real Database DDL, including ALTER side and an absent trades DB."""
    from backend.core.sqlite_backup import restore_sqlite_backup

    main_path = db_tools._local_db_path(db_tools.MAIN_DB_NAME)
    trades_path = db_tools._local_db_path(db_tools.TRADES_DB_NAME)
    main_path.parent.mkdir()
    database = database_mod.Database.__new__(database_mod.Database)
    with ExitStack() as resources:
        database._connect = lambda: resources.enter_context(closing(sqlite3.connect(main_path)))
        database._connect_trades = lambda: resources.enter_context(closing(sqlite3.connect(trades_path)))
        database.create_tables()
        if trades_exists:
            database.create_trades_tables()
    with closing(sqlite3.connect(main_path)) as conn:
        conn.execute("INSERT INTO history(symbol,timestamp,income,uniqueid,user) VALUES('BTCUSDT',1,2.5,'id','alice')")
        conn.commit()
        ddl = conn.execute("SELECT sql FROM sqlite_schema WHERE name='position'").fetchone()[0]
        assert "side TEXT" in ddl
        # SQLite normalizes away IF NOT EXISTS when persisting Database's DDL.
        assert "IF NOT EXISTS" not in ddl.upper()
    stage = tmp_path / "stage"
    stage.mkdir()
    staged = asyncio.run(db_tools._stage_db_bundle("local", stage, "source"))
    target = tmp_path / "target"
    target.mkdir()
    for db_name, snapshot in staged.items():
        destination = target / db_name
        db_tools._ensure_schema(destination, db_name)
        restore_sqlite_backup(snapshot, destination, stage)
        with closing(sqlite3.connect(destination)) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            if db_name == db_tools.MAIN_DB_NAME:
                assert conn.execute("SELECT income FROM history").fetchone() == (2.5,)
                assert conn.execute("SELECT name FROM pragma_table_info('position') WHERE name='side'").fetchone() == ("side",)
                assert conn.execute("SELECT count(*) FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL").fetchone() == (5,)
            else:
                assert conn.execute("SELECT count(*) FROM executions").fetchone() == (0,)
                assert conn.execute("SELECT count(*) FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL").fetchone() == (3 if trades_exists else 0,)


def test_remove_sqlite_sidecars_removes_wal_and_shm(tmp_path: Path) -> None:
    """Replacing a DB removes stale WAL/SHM sidecar files."""

    db_path = tmp_path / "pbgui.db"
    Path(str(db_path) + "-wal").write_text("wal", encoding="utf-8")
    Path(str(db_path) + "-shm").write_text("shm", encoding="utf-8")

    db_tools._remove_sqlite_sidecars(db_path)

    assert not Path(str(db_path) + "-wal").exists()
    assert not Path(str(db_path) + "-shm").exists()


def test_list_backup_files_returns_local_db_backups(tmp_path: Path, monkeypatch) -> None:
    """Local backup listing returns only direct DB backup files."""

    monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))
    backup_dir = tmp_path / "data" / "backup" / "db-tools"
    backup_dir.mkdir(parents=True)
    main_backup = backup_dir / "db-tools-20260612-120000-cleanup-pbgui.db"
    trades_backup = backup_dir / "db-tools-20260612-120000-cleanup-pbgui_trades.db"
    ignored = backup_dir / "notes.txt"
    main_backup.write_bytes(b"main")
    trades_backup.write_bytes(b"trades")
    ignored.write_text("ignore", encoding="utf-8")

    backups = asyncio.run(db_tools._list_backup_files("local"))

    assert {item["name"] for item in backups} == {main_backup.name, trades_backup.name}
    assert {item["db_name"] for item in backups} == {db_tools.MAIN_DB_NAME, db_tools.TRADES_DB_NAME}


def test_delete_backup_files_deletes_only_selected_local_backups(tmp_path: Path, monkeypatch) -> None:
    """Deleting backups removes selected files from the local DB tools backup folder."""

    monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))
    backup_dir = tmp_path / "data" / "backup" / "db-tools"
    backup_dir.mkdir(parents=True)
    selected = backup_dir / "db-tools-20260612-120000-cleanup-pbgui.db"
    kept = backup_dir / "db-tools-20260612-120000-cleanup-pbgui_trades.db"
    selected.write_bytes(b"main")
    kept.write_bytes(b"trades")

    deleted = asyncio.run(db_tools._delete_backup_files("local", [selected.name]))

    assert deleted == [selected.name]
    assert not selected.exists()
    assert kept.exists()


def test_stage_backup_files_rejects_duplicate_db_restore(tmp_path: Path, monkeypatch) -> None:
    """Restore staging allows only one backup per destination DB file."""

    monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))
    backup_dir = tmp_path / "data" / "backup" / "db-tools"
    backup_dir.mkdir(parents=True)
    first = backup_dir / "db-tools-20260612-120000-cleanup-pbgui.db"
    second = backup_dir / "db-tools-20260612-120100-copy-users-pbgui.db"
    _bundle(backup_dir, "first")[db_tools.MAIN_DB_NAME].replace(first)
    _bundle(backup_dir, "second")[db_tools.MAIN_DB_NAME].replace(second)
    stage_dir = tmp_path / "stage"
    stage_dir.mkdir()

    try:
        asyncio.run(db_tools._stage_backup_files("local", [first.name, second.name], stage_dir))
    except Exception as exc:
        assert "Only one backup" in str(exc)
    else:
        raise AssertionError("duplicate DB restore was not rejected")


def test_validate_sync_job_payload_normalizes_and_rejects_source_target() -> None:
    """Sync job payload validation deduplicates lists and rejects source-as-target."""

    payload = db_tools.SyncJobRequest(
        name="",
        source="local",
        targets=["remote-a", "remote-a"],
        users=["alice", "alice"],
        interval_seconds=10,
        enabled=True,
    )

    job = db_tools._validate_sync_job_payload(payload)

    assert job["name"] == "local sync"
    assert job["targets"] == ["remote-a"]
    assert job["users"] == ["alice"]
    assert job["interval_seconds"] == 30

    try:
        db_tools._validate_sync_job_payload(db_tools.SyncJobRequest(source="local", targets=["local"], users=["alice"]))
    except Exception as exc:
        assert "Source cannot also be" in str(exc)
    else:
        raise AssertionError("source-as-target sync job was not rejected")


def test_sync_jobs_persist_atomically(tmp_path: Path, monkeypatch) -> None:
    """Sync jobs are saved to and loaded from the configured data directory."""

    monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))
    original = dict(db_tools._sync_jobs)
    try:
        db_tools._sync_jobs.clear()
        db_tools._sync_jobs["job1"] = {"id": "job1", "name": "Test Job"}

        db_tools._save_sync_jobs()
        db_tools._sync_jobs.clear()
        db_tools._load_sync_jobs()

        assert db_tools._sync_jobs == {"job1": {"id": "job1", "name": "Test Job"}}
        assert (tmp_path / "data" / "db_sync" / "jobs.json").exists()
    finally:
        db_tools._sync_jobs.clear()
        db_tools._sync_jobs.update(original)


def test_sync_job_events_use_standard_job_log_path(tmp_path: Path, monkeypatch) -> None:
    """Sync job events are written through standard logging to a data/logs job file."""

    calls: list[tuple[str, str, str, str]] = []

    def fake_log(service: str, message: str, level: str = "INFO", **kwargs) -> None:
        calls.append((service, message, level, str(kwargs.get("logfile") or "")))

    monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))
    monkeypatch.setattr(db_tools, "_log", fake_log)
    monkeypatch.setitem(db_tools._sync_jobs, "job1", {"name": "manibot01_local"})

    db_tools._log_sync_job("job1", "run_start", source="local", targets=["remote-a"])
    db_tools._log_sync_job("job1", "run_error", error="failed")

    expected_log = str(tmp_path / "data" / "logs" / "jobs" / "db-tools-sync-manibot01_local.log")
    assert calls[0] == (
        "DbTools",
        'Sync job "manibot01_local" started (scheduled): source local -> remote-a; users none.',
        "INFO",
        expected_log,
    )
    assert calls[1] == (
        "DbTools",
        'Sync job "manibot01_local" failed: failed.',
        "WARNING",
        expected_log,
    )
    assert (tmp_path / "data" / "logs" / "jobs").exists()


def test_validate_sync_job_safety_blocks_active_pbdata_target(monkeypatch) -> None:
    """Sync safety blocks targets where PBData is actively writing the selected user."""

    async def fake_assert_known(target: str) -> None:
        return None

    async def fake_active_users(target: str) -> dict[str, object]:
        return {"running": True, "active_users": ["alice"]}

    monkeypatch.setattr(db_tools, "_assert_known_target", fake_assert_known)
    monkeypatch.setattr(db_tools, "_pbdata_active_users", fake_active_users)
    job = {"id": "job1", "source": "source", "targets": ["target"], "users": ["alice"], "enabled": True}

    try:
        asyncio.run(db_tools._validate_sync_job_safety(job))
    except Exception as exc:
        assert "PBData is active" in str(exc)
    else:
        raise AssertionError("active PBData target user was not blocked")


def test_validate_sync_job_safety_allows_same_source_for_enabled_user(monkeypatch) -> None:
    """Enabled jobs may share users only when they use the same source master."""

    async def fake_assert_known(target: str) -> None:
        return None

    async def fake_active_users(target: str) -> dict[str, object]:
        return {"running": False, "active_users": []}

    monkeypatch.setattr(db_tools, "_assert_known_target", fake_assert_known)
    monkeypatch.setattr(db_tools, "_pbdata_active_users", fake_active_users)
    original = dict(db_tools._sync_jobs)
    try:
        db_tools._sync_jobs.clear()
        db_tools._sync_jobs["job1"] = {"id": "job1", "source": "source", "users": ["alice"], "enabled": True}
        asyncio.run(db_tools._validate_sync_job_safety({"id": "job2", "source": "source", "targets": ["target"], "users": ["alice"], "enabled": True}))
        try:
            asyncio.run(db_tools._validate_sync_job_safety({"id": "job3", "source": "other", "targets": ["target"], "users": ["alice"], "enabled": True}))
        except Exception as exc:
            assert "another sync source" in str(exc)
        else:
            raise AssertionError("conflicting sync source was not rejected")
    finally:
        db_tools._sync_jobs.clear()
        db_tools._sync_jobs.update(original)


def test_run_sync_job_does_not_create_backups(tmp_path: Path, monkeypatch) -> None:
    """Sync jobs use SQL sync directly and never call the DB backup helper."""

    async def fake_validate(job: dict[str, object]) -> None:
        return None

    notified: list[str] = []

    async def fake_sync(source: str, target: str, users: list[str], temp_dir: Path, operation=None) -> dict[str, object]:
        assert source == "remote-a"
        assert target == "local"
        assert users == ["alice"]
        assert temp_dir.exists()
        return {
            "source_total": 1,
            "fetched": 1,
            "inserted": 1,
            "skipped": 0,
            "deleted": 0,
            "tables": {},
            "verify": {"ok": True, "tables": {}},
            "changed_history_users": ["alice"],
        }

    async def fake_notify(users: list[str]) -> None:
        notified.extend(users)

    async def fail_backup(*args, **kwargs):
        raise AssertionError("sync must not create backups")

    original = dict(db_tools._sync_jobs)
    try:
        db_tools._sync_jobs.clear()
        db_tools._sync_jobs["job1"] = {
            "id": "job1",
            "name": "remote_local",
            "source": "remote-a",
            "targets": ["local"],
            "users": ["alice"],
            "interval_seconds": 60,
        }
        monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))
        monkeypatch.setattr(db_tools, "_save_sync_jobs", lambda: None)
        monkeypatch.setattr(db_tools, "_validate_sync_job_safety", fake_validate)
        monkeypatch.setattr(db_tools, "sync_user_rows_incremental", fake_sync)
        monkeypatch.setattr(db_tools, "_notify_local_income_users", fake_notify)
        monkeypatch.setattr(db_tools, "_backup_target_dbs", fail_backup)
        monkeypatch.setattr(db_tools, "_log_sync_job", lambda *args, **kwargs: None)
        monkeypatch.setattr(db_tools, "_log", lambda *args, **kwargs: None)

        result = asyncio.run(db_tools._run_sync_job("job1", manual=True))

        assert result["ok"] is True
        assert "backups" not in result
        assert result["results"]["local"]["verify"]["ok"] is True
        assert notified == ["alice"]
    finally:
        db_tools._sync_jobs.clear()
        db_tools._sync_jobs.update(original)
        db_tools._sync_job_locks.discard("job1")


def test_sync_scheduler_tick_serializes_concurrent_dispatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Concurrent scheduler ticks must dispatch one due DB Sync job only once."""
    job = {"id": "job1", "enabled": True, "running": False, "next_run": "", "targets": ["local"]}
    entered = threading.Event()
    release = threading.Event()
    start = threading.Barrier(3)
    dispatches: list[str] = []

    def dispatch(current: dict, *, manual: bool) -> dict:
        assert manual is False
        dispatches.append(str(current["id"]))
        entered.set()
        assert release.wait(timeout=2)
        current["running"] = True
        return {}

    def run_tick() -> None:
        start.wait(timeout=2)
        db_tools._run_sync_scheduler_tick()

    monkeypatch.setattr(db_tools, "_sync_jobs", {"job1": job})
    monkeypatch.setattr(db_tools, "_sync_job_locks", set())
    monkeypatch.setattr(db_tools, "_reconcile_sync_worker_jobs", lambda: None)
    monkeypatch.setattr(db_tools, "_task_jobs_by_id", lambda: {})
    monkeypatch.setattr(db_tools, "_dispatch_sync_job", dispatch)

    threads = [threading.Thread(target=run_tick) for _index in range(2)]
    for thread in threads:
        thread.start()
    start.wait(timeout=2)
    assert entered.wait(timeout=2)
    release.set()
    for thread in threads:
        thread.join(timeout=2)

    assert all(not thread.is_alive() for thread in threads)
    assert dispatches == ["job1"]


def test_local_pbdata_stop_start_prefers_systemd(monkeypatch) -> None:
    """Local PBData restart helpers use systemd when the PBData user service is active."""

    calls: list[tuple[str, ...]] = []

    def fake_run(args, **kwargs):
        del kwargs
        calls.append(tuple(args))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(db_tools.subprocess, "run", fake_run)

    marker = db_tools._pbdata_stop_local()
    db_tools._pbdata_start_local(marker)

    assert marker == "systemd"
    assert calls == [
        ("systemctl", "--user", "is-active", "--quiet", "pbgui-pbdata.service"),
        ("systemctl", "--user", "stop", "pbgui-pbdata.service"),
        ("systemctl", "--user", "start", "pbgui-pbdata.service"),
    ]


def test_start_target_pbdata_preserves_local_marker(monkeypatch) -> None:
    """Target PBData restart passes the original local stop marker through."""

    markers: list[str] = []
    operation = SimpleNamespace(set_current=lambda label: None, advance=lambda label, detail: None)

    monkeypatch.setattr(db_tools, "_pbdata_start_local", lambda marker: markers.append(marker))

    asyncio.run(db_tools._start_target_pbdata("local", "systemd", operation))

    assert markers == ["systemd"]


def test_remote_list_users_script_returns_counts(tmp_path: Path) -> None:
    """Remote user listing helper returns compact JSON counts without copying DB files."""

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    paths = {
        db_tools.MAIN_DB_NAME: data_dir / db_tools.MAIN_DB_NAME,
        db_tools.TRADES_DB_NAME: data_dir / db_tools.TRADES_DB_NAME,
    }
    for db_name, path in paths.items():
        db_tools._ensure_schema(path, db_name)
    _insert_sample(paths, "alice", "alice", 1000)
    _insert_sample(paths, "bob", "bob", 1000)

    result = subprocess.run(
        [sys.executable, "-c", db_tools._REMOTE_LIST_USERS_SCRIPT, db_tools._table_specs_json()],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        check=True,
    )
    payload = json.loads(result.stdout.strip().splitlines()[-1])

    assert {item["user"] for item in payload["users"]} == {"alice", "bob"}
    assert {item["total"] for item in payload["users"]} == {7}


def test_remote_count_users_script_honors_cutoff(tmp_path: Path) -> None:
    """Remote count helper applies selected users and timestamp cutoff locally."""

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    paths = {
        db_tools.MAIN_DB_NAME: data_dir / db_tools.MAIN_DB_NAME,
        db_tools.TRADES_DB_NAME: data_dir / db_tools.TRADES_DB_NAME,
    }
    for db_name, path in paths.items():
        db_tools._ensure_schema(path, db_name)
    _insert_sample(paths, "alice", "old", 1000)
    _insert_sample(paths, "alice", "new", 3000)
    _insert_sample(paths, "bob", "bob", 1000)

    result = subprocess.run(
        [sys.executable, "-c", db_tools._REMOTE_COUNT_USERS_SCRIPT, db_tools._table_specs_json(), json.dumps(["alice"]), "1500"],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        check=True,
    )
    payload = json.loads(result.stdout.strip().splitlines()[-1])

    assert payload["total"] == 5
    assert payload["tables"]["pbgui.db:history"] == 1
    assert payload["tables"]["pbgui.db:history_scan_meta"] == 0
    assert payload["tables"]["pbgui_trades.db:executions"] == 1


def test_remote_sync_scripts_fetch_apply_and_verify(tmp_path: Path) -> None:
    """Remote sync scripts fetch incremental rows, apply them, and report stats."""

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    paths = {
        db_tools.MAIN_DB_NAME: data_dir / db_tools.MAIN_DB_NAME,
        db_tools.TRADES_DB_NAME: data_dir / db_tools.TRADES_DB_NAME,
    }
    for db_name, path in paths.items():
        db_tools._ensure_schema(path, db_name)
    _insert_sample(paths, "alice", "old", 1000)
    _insert_sample(paths, "alice", "new", 3000)

    fetch_result = subprocess.run(
        [
            sys.executable,
            "-c",
            db_tools._REMOTE_SYNC_FETCH_SCRIPT,
            db_tools.MAIN_DB_NAME,
            "history",
            "user",
            "timestamp",
            "append",
            json.dumps(["alice"]),
            json.dumps({"alice": 2000}),
        ],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        check=True,
    )
    payload = json.loads(fetch_result.stdout.strip().splitlines()[-1])
    assert payload["columns"] == ["symbol", "timestamp", "income", "uniqueid", "user"]
    assert [row[3] for row in payload["rows"]] == ["hist-new"]

    target_dir = tmp_path / "target"
    target_data_dir = target_dir / "data"
    target_data_dir.mkdir(parents=True)
    target_paths = {
        db_tools.MAIN_DB_NAME: target_data_dir / db_tools.MAIN_DB_NAME,
        db_tools.TRADES_DB_NAME: target_data_dir / db_tools.TRADES_DB_NAME,
    }
    for db_name, path in target_paths.items():
        db_tools._ensure_schema(path, db_name)
    _insert_sample(target_paths, "alice", "old", 1000)
    payload_file = target_dir / "payload.json"
    payload_file.write_text(json.dumps(payload), encoding="utf-8")

    apply_result = subprocess.run(
        [
            sys.executable,
            "-c",
            db_tools._REMOTE_SYNC_APPLY_SCRIPT,
            db_tools.MAIN_DB_NAME,
            "history",
            "user",
            "append",
            json.dumps(["alice"]),
            str(payload_file),
        ],
        cwd=target_dir,
        text=True,
        capture_output=True,
        check=True,
    )
    apply_payload = json.loads(apply_result.stdout.strip().splitlines()[-1])
    assert apply_payload == {"fetched": 1, "inserted": 1, "skipped": 0, "deleted": 0}

    stats_result = subprocess.run(
        [sys.executable, "-c", db_tools._REMOTE_SYNC_STATS_SCRIPT, db_tools._table_specs_json(), json.dumps(["alice"])],
        cwd=target_dir,
        text=True,
        capture_output=True,
        check=True,
    )
    stats_payload = json.loads(stats_result.stdout.strip().splitlines()[-1])
    assert stats_payload["tables"]["pbgui.db:history"]["count"] == 2
    assert stats_payload["tables"]["pbgui.db:history"]["max_timestamp"] == 3000


def test_remote_read_helpers_use_remote_python(monkeypatch) -> None:
    """Remote read helpers invoke the remote SQL scripts and normalize their JSON output."""

    async def fake_assert_known(target: str) -> None:
        assert target == "remote-a"

    async def fake_run_remote_python(target: str, script: str, args: list[str], timeout: int = 60) -> dict[str, object]:
        assert target == "remote-a"
        assert timeout == 90
        if script == db_tools._REMOTE_LIST_USERS_SCRIPT:
            return {"users": [{"user": "alice", "total": 7, "tables": {}}]}
        assert script == db_tools._REMOTE_COUNT_USERS_SCRIPT
        return {"total": 7, "tables": {"pbgui.db:history": 1}}

    monkeypatch.setattr(db_tools, "_assert_known_target", fake_assert_known)
    monkeypatch.setattr(db_tools, "_run_remote_python", fake_run_remote_python)

    users = asyncio.run(db_tools.list_users_for_target("remote-a"))
    counts = asyncio.run(db_tools.count_user_rows_for_target("remote-a", ["alice"]))

    assert users == [{"user": "alice", "total": 7, "tables": {}}]
    assert counts == {"total": 7, "tables": {"pbgui.db:history": 1}}


def test_known_targets_uses_monitor_state_without_remote_probe(monkeypatch) -> None:
    """Target listing uses existing monitor metadata instead of probing remotes."""

    class FakePool:
        """Small fake SSH pool with one master and one slave."""

        def hostnames(self) -> list[str]:
            return ["master-a", "slave-a"]

        def connected_hosts(self) -> list[str]:
            return ["master-a"]

        def get_connection(self, hostname: str):
            return SimpleNamespace(
                config=SimpleNamespace(remote_pbgui_dir="pbgui"),
                data={"remote_pbgui_dir": "pbgui"},
            )

    async def fail_probe(hostname: str) -> None:
        raise AssertionError("remote probe should not run")

    original_monitor = db_tools._monitor
    monkeypatch.setattr(db_tools, "_probe_remote_master", fail_probe)
    monkeypatch.setattr(
        db_tools,
        "_monitor",
        SimpleNamespace(
            pool=FakePool(),
            store=SimpleNamespace(host_meta={"master-a": {"role": "master", "pbname": "Master A"}, "slave-a": {"role": "slave"}}),
        ),
    )
    try:
        targets = asyncio.run(db_tools._known_targets())
    finally:
        monkeypatch.setattr(db_tools, "_monitor", original_monitor)

    remote_targets = [target for target in targets if target["kind"] == "remote"]
    assert remote_targets == [
        {
            "id": "master-a",
            "label": "Master A",
            "kind": "remote",
            "role": "master",
            "connected": True,
            "remote_pbgui_dir": "pbgui",
        }
    ]


def test_assert_known_target_uses_monitor_state(monkeypatch) -> None:
    """Target validation checks known connected masters from monitor state only."""

    class FakePool:
        """Small fake SSH pool for target validation."""

        def connected_hosts(self) -> list[str]:
            return ["master-a"]

        def get_connection(self, hostname: str):
            if hostname in {"master-a", "slave-a"}:
                return SimpleNamespace(config=SimpleNamespace(remote_pbgui_dir="pbgui"), data={})
            return None

    original_monitor = db_tools._monitor
    monkeypatch.setattr(
        db_tools,
        "_monitor",
        SimpleNamespace(pool=FakePool(), store=SimpleNamespace(host_meta={"master-a": {"role": "master"}, "slave-a": {"role": "slave"}})),
    )
    try:
        asyncio.run(db_tools._assert_known_target("master-a"))
        try:
            asyncio.run(db_tools._assert_known_target("slave-a"))
        except Exception as exc:
            assert "not a known master" in str(exc)
        else:
            raise AssertionError("slave target was not rejected")
        try:
            asyncio.run(db_tools._assert_known_target("missing-a"))
        except Exception as exc:
            assert "not a known VPS host" in str(exc)
        else:
            raise AssertionError("unknown target was not rejected")
    finally:
        monkeypatch.setattr(db_tools, "_monitor", original_monitor)


def test_connected_master_without_monitor_role_is_verified_read_only(monkeypatch) -> None:
    """A connected master remains usable while monitor role metadata is temporarily absent."""
    from fastapi import HTTPException

    class FakePool:
        """Expose one configured and connected remote host."""

        def get_connection(self, hostname: str):
            return object() if hostname == "manibot02" else None

        def connected_hosts(self) -> list[str]:
            return ["manibot02"]

    calls = []

    async def probe(hostname: str):
        """Return a read-only confirmation of the remote role."""
        calls.append(hostname)
        return {"id": hostname, "role": "master"}

    monkeypatch.setattr(db_tools, "_monitor", SimpleNamespace(pool=FakePool(), store=SimpleNamespace(host_meta={})))
    monkeypatch.setattr(db_tools, "_monitor_host_meta", lambda: {})
    monkeypatch.setattr(db_tools, "_probe_remote_master", probe)
    asyncio.run(db_tools._assert_known_target("manibot02"))
    assert calls == ["manibot02"]

    async def unverified(hostname: str):
        """Simulate an unavailable or non-master role probe."""
        calls.append(hostname)
        return None

    monkeypatch.setattr(db_tools, "_probe_remote_master", unverified)
    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(db_tools._assert_known_target("manibot02"))
    assert exc_info.value.status_code == 503
    assert "could not be verified" in exc_info.value.detail


def test_known_targets_falls_back_to_monitor_snapshot(tmp_path: Path, monkeypatch) -> None:
    """Target listing uses the persisted monitor snapshot when live host metadata is empty."""

    class FakePool:
        """Fake SSH pool whose live store has not populated metadata yet."""

        def hostnames(self) -> list[str]:
            return ["manibot01"]

        def connected_hosts(self) -> list[str]:
            return ["manibot01"]

        def get_connection(self, hostname: str):
            return SimpleNamespace(config=SimpleNamespace(remote_pbgui_dir="pbgui"), data={"remote_pbgui_dir": "pbgui"})

    monkeypatch.setattr(db_tools, "PBGDIR", str(tmp_path))
    snapshot_dir = tmp_path / "data" / "state" / "vps_monitor"
    snapshot_dir.mkdir(parents=True)
    (snapshot_dir / "snapshot.json").write_text(
        json.dumps({"host_meta": {"manibot01": {"role": "master", "pbname": "manibot01"}}}),
        encoding="utf-8",
    )
    original_monitor = db_tools._monitor
    monkeypatch.setattr(db_tools, "_monitor", SimpleNamespace(pool=FakePool(), store=SimpleNamespace(host_meta={})))
    try:
        targets = asyncio.run(db_tools._known_targets())
    finally:
        monkeypatch.setattr(db_tools, "_monitor", original_monitor)

    assert any(target["id"] == "manibot01" and target["role"] == "master" for target in targets)


class _FailingPriceDatabase:
    """Database stub that exposes and then fails a batch write."""

    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()

    def batch_upsert_prices(self, rows: list) -> None:
        """Block until released, then simulate a database failure."""
        self.started.set()
        self.release.wait(timeout=2)
        raise RuntimeError("database unavailable")


def _pbdata_with_failing_price_database() -> PBData:
    """Build the price-buffer state without initializing runtime services."""
    pbdata = PBData.__new__(PBData)
    pbdata.db = _FailingPriceDatabase()
    pbdata.users = SimpleNamespace(find_user=lambda _name: None)
    pbdata._price_buffer = {}
    pbdata._price_buffer_lock = asyncio.Lock()
    return pbdata


def test_batch_upsert_prices_propagates_database_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """The batch writer reports a failed transaction to its caller."""
    database = database_mod.Database.__new__(database_mod.Database)
    database._write_lock = threading.Lock()
    database._connect = lambda: sqlite3.connect(":memory:")
    monkeypatch.setattr(database_mod, "_human_log", lambda *_args, **_kwargs: None)

    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        database.batch_upsert_prices([("alice", "BTCUSDT", 1000, 50_000.0)])


def test_failed_price_flush_restores_buffered_prices() -> None:
    """A failed database write puts the detached price snapshot back."""

    async def exercise() -> None:
        pbdata = _pbdata_with_failing_price_database()
        pbdata._price_buffer[("alice", "BTCUSDT")] = (1000, 50_000.0)
        pbdata.db.release.set()

        with pytest.raises(RuntimeError, match="database unavailable"):
            await pbdata._flush_price_buffer()

        assert pbdata._price_buffer == {("alice", "BTCUSDT"): (1000, 50_000.0)}

    asyncio.run(exercise())


def test_failed_price_flush_keeps_tick_buffered_during_write() -> None:
    """A newer tick buffered during a failed write wins over the snapshot."""

    async def exercise() -> None:
        pbdata = _pbdata_with_failing_price_database()
        pbdata._price_buffer[("alice", "BTCUSDT")] = (1000, 50_000.0)

        flush_task = asyncio.create_task(pbdata._flush_price_buffer())
        assert await asyncio.to_thread(pbdata.db.started.wait, 1)
        await pbdata.buffer_price(SimpleNamespace(name="alice"), "BTCUSDT", 1001, 50_100.0)
        pbdata.db.release.set()

        with pytest.raises(RuntimeError, match="database unavailable"):
            await flush_task

        assert pbdata._price_buffer == {("alice", "BTCUSDT"): (1001, 50_100.0)}

    asyncio.run(exercise())


def test_db_tools_shutdown_cancels_and_awaits_owned_tasks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Shutdown stops the scheduler and marks an interrupted operation terminal."""
    monkeypatch.setattr(db_tools, "_operations", {})
    monkeypatch.setattr(db_tools, "_background_tasks", set())
    monkeypatch.setattr(db_tools, "_sync_scheduler_task", None)
    monkeypatch.setattr(db_tools, "_sync_job_locks", {"job-a"})
    monkeypatch.setattr(db_tools, "_log", lambda *_args, **_kwargs: None)

    async def exercise() -> tuple[db_tools.OperationProgress, asyncio.Task]:
        blocker = asyncio.Event()

        async def runner(_operation: db_tools.OperationProgress) -> dict:
            await blocker.wait()
            return {"ok": True}

        operation = db_tools._start_operation("test", 1, runner)
        scheduler = asyncio.create_task(blocker.wait(), name="test-db-tools-scheduler")
        db_tools._sync_scheduler_task = scheduler
        await asyncio.sleep(0)
        assert "DB Tools operation" in db_tools.restart_block_reason()

        await db_tools.shutdown()
        return operation, scheduler

    operation, scheduler = asyncio.run(exercise())

    assert scheduler.cancelled()
    assert operation.status == "error"
    assert operation.error == "Interrupted by API shutdown"
    assert db_tools._background_tasks == set()
    assert db_tools._sync_scheduler_task is None
    assert db_tools._sync_job_locks == set()
    assert db_tools.restart_block_reason() == ""


def test_api_lifespan_awaits_db_tools_and_cluster_shutdown() -> None:
    """FastAPI shutdown invokes both newly tracked module lifecycles."""
    source = Path("backend/services/PBApiServer.py").read_text(encoding="utf-8")

    assert '("cluster", cluster_shutdown)' in source
    assert '("db-tools", db_tools_shutdown)' in source
    assert "await shutdown_step()" in source
    assert "db_tools_restart_block_reason()" in source
    assert "cluster_restart_block_reason()" in source
    assert source.index('("cluster", cluster_shutdown)') < source.index("await _vps_monitor.stop()")
    assert source.index('("db-tools", db_tools_shutdown)') < source.index("await _vps_monitor.stop()")


def test_dispatch_sync_job_uses_persistent_task_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    """Manual and scheduled DB Sync runs persist work outside the API process."""
    job = {
        "id": "sync-a",
        "name": "Sync A",
        "source": "local",
        "targets": ["master-b"],
        "users": ["alice"],
        "interval_seconds": 60,
        "enabled": True,
        "running": False,
    }
    queued_item = {
        "id": "task-a",
        "type": "db_sync",
        "status": "pending",
        "progress": {"total": 10},
    }
    queued = {"created": False}

    def fake_enqueue(**_kwargs):
        queued["created"] = True
        return SimpleNamespace(job_id="task-a", path="/tmp/task-a.json")

    monkeypatch.setattr(db_tools, "enqueue_running_job", fake_enqueue)
    monkeypatch.setattr(db_tools, "_start_db_sync_worker", lambda _path: None)
    monkeypatch.setattr(db_tools, "_task_jobs_by_id", lambda: {"task-a": queued_item} if queued["created"] else {})
    monkeypatch.setattr(db_tools, "_save_sync_jobs", lambda: None)

    operation = db_tools._dispatch_sync_job(job, manual=True)

    assert operation["id"] == "task-a"
    assert operation["status"] == "running"
    assert job["worker_job_id"] == "task-a"
    assert job["running"] is True
    assert job["next_run"] == ""


def test_reconcile_completed_worker_job_schedules_next_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """The API imports persistent worker completion after any intervening restart."""
    job = {
        "id": "sync-a",
        "enabled": True,
        "interval_seconds": 60,
        "running": True,
        "worker_job_id": "task-a",
    }
    monkeypatch.setattr(db_tools, "_sync_jobs", {"sync-a": job})
    monkeypatch.setattr(
        db_tools,
        "_task_jobs_by_id",
        lambda: {"task-a": {"id": "task-a", "type": "db_sync", "status": "done", "result": {"ok": True}}},
    )
    saved = []
    monkeypatch.setattr(db_tools, "_save_sync_jobs", lambda: saved.append(True))

    db_tools._reconcile_sync_worker_jobs()

    assert job["running"] is False
    assert job["worker_job_id"] == ""
    assert job["last_result"] == {"ok": True}
    assert job["last_error"] == ""
    assert job["next_run"]
    assert saved == [True]


def test_task_jobs_only_scans_active_queue_and_known_completed_jobs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """DB Sync reconciliation never decodes the unrelated completed-job archive."""
    done_dir = tmp_path / "done"
    done_dir.mkdir()
    completed = {"id": "task-a", "type": "db_sync", "status": "done"}
    (done_dir / "task-a.json").write_text(json.dumps(completed), encoding="utf-8")
    monkeypatch.setattr(db_tools, "_sync_jobs", {"sync-a": {"worker_job_id": "task-a"}})

    def active_jobs(*, states, limit):
        assert states == ["pending", "running"]
        assert limit == 0
        return [{"id": "task-b", "type": "db_sync", "status": "running"}]

    monkeypatch.setattr(db_tools, "list_jobs", active_jobs)
    monkeypatch.setattr(db_tools, "get_task_state_dir", lambda state: tmp_path / state)

    assert db_tools._task_jobs_by_id() == {
        "task-a": {**completed, "_path": str(done_dir / "task-a.json")},
        "task-b": {"id": "task-b", "type": "db_sync", "status": "running"},
    }


def test_db_sync_worker_uses_own_ssh_pool_and_persists_result(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A task_worker DB Sync executes independently from FastAPI's monitor pool."""
    task_obj = {"id": "task-a", "status": "running", "progress": {}}
    disconnected = []

    def fake_update(_path: Path, mutate) -> None:
        mutate(task_obj)

    class FakePool:
        def load_vps_configs(self) -> list[str]:
            return []

        async def connect(self, _hostname: str) -> bool:
            return True

        async def disconnect_all(self) -> None:
            disconnected.append(True)

    async def fake_run(job: dict, operation) -> dict:
        assert job["id"] == "sync-a"
        operation.advance("Synced", {"rows": 2})
        return {"ok": True, "rows": 2}

    monkeypatch.setattr(task_worker, "update_job_file", fake_update)
    monkeypatch.setattr(task_worker, "_is_cancel_requested", lambda _path: False)
    monkeypatch.setattr(async_pool_mod, "AsyncSSHPool", FakePool)
    monkeypatch.setattr(db_tools, "run_sync_job_snapshot", fake_run)

    task_worker._run_db_sync(
        tmp_path / "task-a.json",
        {"job": {"id": "sync-a", "source": "local", "targets": [], "users": ["alice"]}, "total": 2},
    )

    assert task_obj["result"] == {"ok": True, "rows": 2}
    assert task_obj["progress"]["completed"] == 2
    assert task_obj["progress"]["current"] == "Completed"
    assert disconnected == [True]


@pytest.mark.parametrize("remote", [False, True])
def test_sync_captures_source_hour_and_rejects_older_balances(tmp_path, remote):
    """Exercise both writers against temporary SQLite files, without a network connection."""
    (tmp_path / "data").mkdir()
    target = {db_tools.MAIN_DB_NAME: tmp_path / "data" / db_tools.MAIN_DB_NAME}
    db_tools._ensure_schema(target[db_tools.MAIN_DB_NAME], db_tools.MAIN_DB_NAME)
    spec = next(spec for spec in db_tools.MAIN_TABLES if spec.table == "balances")
    path = target[db_tools.MAIN_DB_NAME]
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("DROP TABLE balance_snapshots")
        conn.execute("INSERT INTO balances(timestamp,balance,user) VALUES(3599999,50,'alice')")
        conn.commit()
    payload = dict(columns=['user','timestamp','balance'],
                   rows=[['alice',3600001,80],['alice',3600002,90],['alice',3600002,55],
                         ['alice',3600000,45],['bob',3600005,200]])
    if remote:
        file = tmp_path / 'payload.json'
        file.write_text(json.dumps(payload))
        result = subprocess.run([sys.executable, '-c', db_tools._REMOTE_SYNC_APPLY_SCRIPT,
                                 db_tools.MAIN_DB_NAME,'balances','user','state','["alice"]',str(file)],
                                cwd=tmp_path, text=True, capture_output=True, check=True)
        stats = json.loads(result.stdout)
    else:
        stats = db_tools._apply_sync_rows_to_paths(target,spec,['alice'],'state',payload)
    assert (stats['inserted'], stats['skipped']) == (2,3)
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute('SELECT user,timestamp,balance FROM balances').fetchall() == [('alice',3600002,90)]
        assert conn.execute('SELECT hour,timestamp,balance FROM balance_snapshots ORDER BY hour').fetchall() == [
            (0,3599999,50),(1,3600002,90)]
