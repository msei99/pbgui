"""Read-only UTC daily estimates from Dashboard's realized income ledger."""
import math
import sqlite3
from contextlib import closing
from datetime import date, timedelta

from backend.core.pbgui_purefunc import PBGDIR

SERVICE = "DashboardLiveCompare"
DAY = 86_400_000
EPOCH = date(1970, 1, 1)
HOUR = 3_600_000
WARNING = ("Realized returns use income between balance observations. Unexplained changes "
           "can include transfers or missing records. Missing income counts as zero. "
           "Unrealized losses are excluded.")


def _observations(db, user, lo, hi, stamp, balance):
    """Read at most one anchor before the window, hourly samples and one later anchor."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='balance_snapshots'").fetchone():
        return [(stamp, balance)]
    query = "SELECT timestamp, balance FROM balance_snapshots WHERE user=? AND timestamp<=? AND hour "
    lower, upper = lo*24, (hi+1)*24
    params = (user, stamp)
    prior = db.execute(query + "<? ORDER BY hour DESC LIMIT 1", (*params, lower)).fetchall()
    within = db.execute(query + ">=? AND hour<? ORDER BY hour", (*params, lower, upper)).fetchall()
    if prior or within:
        return prior + within
    return db.execute(query + ">=? ORDER BY hour LIMIT 1", (*params, upper)).fetchall() or [(stamp, balance)]


def _daily_rows(db, user, lo, hi, samples):
    """Chain realized interval returns. A balance jump itself never earns a return."""
    first, opening = samples[0]
    if first >= lo*DAY:
        opening -= db.execute("SELECT COALESCE(SUM(income),0) FROM history WHERE user=? "
                              "AND timestamp BETWEEN ? AND ?", (user, lo*DAY, first)).fetchone()[0]
    else:
        opening += db.execute("SELECT COALESCE(SUM(income),0) FROM history WHERE user=? "
                              "AND timestamp>? AND timestamp<?", (user, first, lo*DAY)).fetchone()[0]
    events = iter(db.execute("SELECT timestamp, income FROM history WHERE user=? "
                             "AND timestamp>=? AND timestamp<? ORDER BY timestamp",
                             (user, lo*DAY, (hi+1)*DAY)))
    event = next(events, None)
    anchors = iter((ts, value) for ts, value in samples if ts >= lo*DAY)
    anchor = next(anchors, None)
    previous = first if first < lo*DAY else None
    days = []
    for day in range(lo, hi+1):
        close = (day+1)*DAY-1
        pnl = change = 0.0
        measured = False
        factor = 1.0
        estimated = previous is None or day*DAY - previous > 2*HOUR
        while True:
            observed = anchor is not None and anchor[0] <= close
            until = anchor[0] if observed else close
            income = 0.0
            while event and event[0] <= until:
                income += event[1]
                event = next(events, None)
            pnl += income
            if opening > 0 and factor is not None:
                factor *= (opening + income) / opening
            else:
                factor = None
            opening += income
            if previous is None or until - previous > 2*HOUR:
                estimated = True
            if not observed:
                break
            if previous is not None:
                measured = True
                change += anchor[1] - opening
            opening = anchor[1]
            previous = until
            anchor = next(anchors, None)
            if until == close:
                break
        if not all(math.isfinite(v) for v in (opening, pnl, change, factor or 0)):
            raise ValueError("Invalid dashboard balance")
        days.append({"date": (EPOCH + timedelta(days=day)).isoformat(), "income": pnl,
                     "balance": opening, "unexplained_change": round(change, 10) if measured else None,
                     "estimated": estimated, "return_pct": 100*(factor-1) if factor is not None else None})
    return days


def live_daily(user, start, end, *, maximum=366):
    """Return complete UTC days only, anchored even for historical subranges."""
    from api.dashboard import _get_users

    if (not isinstance(user, str) or not 1 <= len(user) <= 128 or user in {"ALL", ".", ".."}
            or any(c in "/\\" or ord(c) < 32 for c in user)):
        raise ValueError("Invalid dashboard account")
    try:
        first, last = date.fromisoformat(start), date.fromisoformat(end)
    except (ValueError, TypeError):
        raise ValueError("Expected YYYY-MM-DD dates") from None
    if first.isoformat() != start or last.isoformat() != end or not 0 <= (last-first).days < maximum:
        raise ValueError(f"Choose an inclusive range of 1 to {maximum} days")
    exchange = _get_users().find_exchange(user)
    if not exchange:
        raise ValueError("Dashboard account unavailable")
    path = PBGDIR / "data" / "pbgui.db"
    if not path.is_file():
        raise ValueError("Dashboard database unavailable")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        snapshot = db.execute("SELECT timestamp, balance FROM balances WHERE user=? "
                              "ORDER BY timestamp DESC LIMIT 1", (user,)).fetchone()
        earliest = db.execute("SELECT MIN(timestamp) FROM history WHERE user=?", (user,)).fetchone()[0]
        if not snapshot or earliest is None or snapshot[1] is None:
            raise ValueError("No dashboard balance or income history")
        stamp, balance = int(snapshot[0]), float(snapshot[1])
        lo = max((first-EPOCH).days, int(earliest)//DAY)
        hi = min((last-EPOCH).days, stamp//DAY-1)
        if hi < lo:
            raise ValueError("No complete live days in this period")
        samples = _observations(db, user, lo, hi, stamp, balance)
        days = _daily_rows(db, user, lo, hi, samples)
    estimated = sum(d["estimated"] for d in days)
    warning = WARNING
    if estimated:
        warning += (f" {estimated} days lack complete snapshot coverage. Deposits or withdrawals "
                    "can distort estimates for those days.")
    return {"user": user, "exchange": exchange, "snapshot_ms": stamp,
            "days": days, "warning": warning}
