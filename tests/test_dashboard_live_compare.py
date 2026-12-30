"""Offline checks of historical realization and exact account isolation."""
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from backend.dashboard import dashboard_live_compare as live
from api import dashboard
from backend.ai.ai_capabilities import AICapabilityService, AICapabilityError


@pytest.fixture
def ledger(tmp_path, monkeypatch):
    """Create a private UTC ledger with a partial current day and a gap."""
    monkeypatch.setattr(live, 'PBGDIR', tmp_path)
    monkeypatch.setattr(dashboard, '_get_users', lambda: SimpleNamespace(
        find_exchange=lambda user: 'bybit' if user == 'bot' else None))
    (tmp_path / 'data').mkdir()
    with closing(sqlite3.connect(tmp_path / 'data/pbgui.db')) as db:
        db.executescript('''
            CREATE TABLE balances(user, timestamp, balance);
            CREATE TABLE history(user, timestamp, income);
            INSERT INTO balances VALUES('bot', 345600500, 135);
            INSERT INTO history VALUES('bot',100,10),('other',101,999),
                ('bot',172800100,-10),('bot',259200100,30),('bot',345600100,5),('bot',345600600,999);
        ''')


def test_historical_balance(ledger):
    """Subtract later income up to the snapshot, never beyond it or from other users."""
    request = dashboard.LiveCompareRequest(user='bot', start='1969-12-01', end='1970-01-03')
    result = dashboard.compare_live(request, session=object())
    assert [d['balance'] for d in result['days']] == [110,110,100]
    assert result['days'][0]['return_pct'] == pytest.approx(10)
    assert result['days'][1]['income'] == 0
    assert result['exchange'] == 'bybit'
    assert len(live.live_daily('bot','1970-01-01','1970-01-06')['days']) == 4


@pytest.mark.parametrize('user', ['ALL','../bot','unknown',''])
def test_reject_invalid_accounts(ledger, user):
    """No wildcard, path or unknown account is accepted."""
    with pytest.raises(ValueError):
        live.live_daily(user,'1970-01-01','1970-01-03')


def test_ai_history_and_overlay(ledger,tmp_path):
    """The AI reads one bounded window or overlays the current mixed selection."""
    service = AICapabilityService(tmp_path / 'ai')
    args = dict(user='bot',start='1970-01-01',end='1970-01-03')
    assert service._get_live_daily_income(args)['days'][-1]['balance'] == 100
    with pytest.raises(AICapabilityError):
        service._get_live_daily_income(dict(args,end='1971-02-01'))
    action = service._select_backtest_results(dict(version='v9', mode='add', live_users=['bot']))['ui_action']
    assert action['payload'] == dict(selectors=[],mode='add',live_users=['bot'],normalize=True)


def test_transfers_and_historical_window(ledger,tmp_path):
    """A deposit, withdrawal and later cash movement must not earn investment returns."""
    with closing(sqlite3.connect(tmp_path / 'data/pbgui.db')) as db:
        db.execute('CREATE TABLE balance_snapshots(user, hour, timestamp, balance)')
        db.executemany("INSERT INTO balance_snapshots VALUES ('bot',?,?,?)",
                       [(23,live.DAY-1,110),(24,live.DAY+200,210),
                        (47,2*live.DAY-1,210),(48,2*live.DAY+200,200),
                        (49,2*live.DAY+live.HOUR+100,150),(72,3*live.DAY+200,500)])
        db.commit()
    days = live.live_daily('bot','1970-01-01','1970-01-03')['days']
    assert [d['balance'] for d in days] == [110,210,150]
    assert [d['unexplained_change'] for d in days] == [None,100,-50]
    assert days[1]['return_pct'] == 0
    assert days[2]['return_pct'] == pytest.approx(-1000/210)
    assert live.live_daily('bot','1970-01-03','1970-01-03')['days'] == days[-1:]


@pytest.mark.parametrize("page", ["v7", "v8", "v9"])
def test_cross_version_overlay(tmp_path, monkeypatch, page):
    """Keep the active page while resolving each result through its owning version."""
    service = AICapabilityService(tmp_path / "ai")
    monkeypatch.setattr(service, "_resolve_listed_resource", lambda kind, version, uri:
                        dict(config_name="same", result_name="same", exchange_dir=version))
    versions = ("v7", "v8", "v9")
    uris = [f"pbgui://backtest/{v}/" + "a" * 32 for v in versions]
    action = service._select_backtest_results(dict(version=page, resources=uris, live_users=["bot"]))["ui_action"]
    assert action["target"] == {"page_key": f"{page}_backtest", "version": page}
    assert [(s["backtest_version"], s["exchange_dir"]) for s in action["payload"]["selectors"]] == [
        (v, v) for v in versions
    ]
    with pytest.raises(AICapabilityError):
        service._select_backtest_results(dict(version=page, resources=[uris[0], "pbgui://backtest/v9/invalid"]))
