import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from api import dashboard
from backend.dashboard import ema_anchor as anchor


def test_hourly_warmup_fetches_exchange_and_survives_api_restart(tmp_path, monkeypatch):
    hour = 3600000
    start, end = 100 * hour, 110 * hour
    calls = []
    monkeypatch.setattr(dashboard, "PBGDIR", tmp_path)
    monkeypatch.setattr(dashboard, "_anchor_coarse", {})

    def fetch(symbol, market, timeframe, since, limit):
        calls.append((timeframe, since, limit))
        # Include a forming hour: it must never enter the cache or the replay.
        return [[t, 100, 102, 98, 101] for t in range(since, end + hour, hour)]

    exchange = SimpleNamespace(id="binance", fetch_ohlcv=fetch)
    expected = [[t, 100., 102., 98., 101.] for t in range(start, end, hour)]
    assert dashboard._anchor_hourly_candles(exchange, "HYPE/USDT:USDT", start, end) == expected
    assert calls == [("1h", start, 10)]
    monkeypatch.setattr(dashboard, "_anchor_coarse", {})
    calls.clear()
    assert dashboard._anchor_hourly_candles(exchange, "HYPE/USDT:USDT", start, end) == expected
    assert not calls
    cached = json.loads(next((tmp_path / "data/caches/strategy_chart").glob("*.json")).read_text())
    assert cached == expected


def test_hourly_window_only_requests_missing_warmup():
    hour = 3600000
    params = dict(zip(anchor.PB8, [112, 132, .0093, 623, 8.5, 342, 30.7, .03]))
    candles = [[t, 100, 101, 99, 100] for t in range(2000 * hour, 2000 * hour + 5000 * 60000, 60000)]
    assert anchor.hourly_window(8, params, candles, None, "1m") == (290 * hour, 2001 * hour)
    params["offset_volatility_1h_weight"] = 0
    assert anchor.hourly_window(8, params, candles, None, "1m") is None
    params["offset_volatility_1h_weight"] = 30.7
    full = [[t * 60000, 100, 101, 99, 100] for t in range(1710 * 60)]
    assert anchor.hourly_window(8, params, full, None, "1m") is None


@pytest.mark.parametrize("offline", [False, True])
def test_chart_passes_hourly_seed_to_worker_and_tolerates_fetch_failure(tmp_path, monkeypatch, offline):
    import subprocess

    params = dict(zip(anchor.PB8, [112, 132, .0093, 623, 8.5, 342, 30.7, .03]))
    minutes = [[i * 60000, 100, 101, 99, 100] for i in range(2000 * 60, 2000 * 60 + 5000)]
    hours = [[1999 * 3600000, 100, 102, 98, 100]]
    python = tmp_path / "python"
    python.touch()
    market = dict(symbol="HYPE/USDT:USDT", base="HYPE", swap=True, precision={"price": .001})
    exchange = SimpleNamespace(id="binance", instance=SimpleNamespace(load_markets=lambda: None, market=lambda _: market))
    monkeypatch.setattr(dashboard, "_anchor_instance", lambda *a: (SimpleNamespace(exchange="binance"), {}))
    monkeypatch.setattr(dashboard, "_get_exchange", lambda *a: exchange)
    monkeypatch.setattr(dashboard, "_anchor_candles", lambda *a: minutes)
    monkeypatch.setattr(dashboard, "_anchor_page_inventory", lambda *a: None)
    monkeypatch.setattr(dashboard, "_anchor_backfill", lambda *a: None)
    monkeypatch.setattr("backend.core.pbgui_purefunc.load_ini", lambda *a: str(python))
    monkeypatch.setattr(anchor, "strategy_kind", lambda *a: "ema_anchor")
    monkeypatch.setattr(anchor, "parameters", lambda *a: params)
    calls = []

    def fetch(exchange_arg, symbol, start, end):
        calls.append((symbol, start, end))
        if offline:
            raise ConnectionError("Exchange offline")
        return hours

    monkeypatch.setattr(dashboard, "_anchor_hourly_candles", fetch)

    def run(*args, **kwargs):
        payload = json.loads(kwargs["input"])
        assert payload["hourly_candles"] == (None if offline else hours)
        return SimpleNamespace(stdout=json.dumps(dict(points=[dict(time=minutes[-1][0] // 1000)],
                                                      has_more=False, warming=offline)))

    monkeypatch.setattr(subprocess, "run", run)
    result = dashboard.ema_anchor(user="fixture", version=8, symbol="HYPE", session=object())
    assert calls == [("HYPE/USDT:USDT", 290 * 3600000, 2001 * 3600000)]
    assert result["warming"] == offline


@pytest.mark.parametrize("version", [8, 9])
@pytest.mark.parametrize("side", ["long", "short"])
def test_hourly_seed_matches_full_minute_rust_replay(version, side):
    """Use the installed Rust runtime as the independent quote reference."""
    import subprocess
    from pathlib import Path

    python = Path(f"/home/mani/software/venv_pb{version}/bin/python")
    if not python.is_file():
        pytest.skip(f"PB{version} runtime unavailable")
    script = r'''
import json, math
from backend.dashboard import ema_anchor as anchor
n = 18000
rows = []
for i in range(n):
    close = 100 + 2 * math.sin(i / 500)
    spread = .3 + .4 * (1 + math.sin(i / 3000))
    rows.append([i * 60000, close, close + spread, close - spread, close])
hours = [[rows[i][0], rows[i][1], max(r[2] for r in rows[i:i+60]),
          min(r[3] for r in rows[i:i+60]), rows[i+59][4]] for i in range(0,n,60)]
version, side = ARGS
params = dict(zip(anchor.PB8 if version == 8 else anchor.PB9,
                  [112, 132, .0093, 623, 8.5 if version == 8 else .07905,
                   40, 30.7 if version == 8 else .28551, .03]))
history = dict(size=26.44 if side == 'long' else -26.44, events=[], override=812.,
               limit=8., since=-1)
full = anchor.calculate(version,params,side,.001,rows,inventory=history)
seeded = anchor.calculate(version,params,side,.001,rows[-5000:],inventory=history,hourly_candles=hours)
short = anchor.calculate(version,params,side,.001,rows[-5000:],inventory=history)
assert seeded['hourly_warmup'] == 200
assert not seeded['warming'] and short['warming']
for left,right in zip(full['points'][-120:],seeded['points'][-120:]):
    for key in ('buy','sell','inventory_buy','inventory_sell'):
        assert abs(left[key]-right[key]) <= .001001, (key,left[key],right[key])
if version == 8:
    assert abs(short['points'][-1]['sell'] - full['points'][-1]['sell']) > .001
# Neither the overlapping hour nor future hours may leak into the first minute.
first_hour = rows[-5000][0] // 3600000 * 3600000
changed = [r if r[0] < first_hour else [r[0],100,10000,1,100] for r in hours]
probe = anchor.calculate(version,params,side,.001,rows[-5000:-4999],inventory=history,hourly_candles=hours)
other = anchor.calculate(version,params,side,.001,rows[-5000:-4999],inventory=history,hourly_candles=changed)
assert probe['points'][0]['sell'] == other['points'][0]['sell']
gapped = [r for r in hours if r[0] != first_hour - 2 * 3600000]
incomplete = anchor.calculate(version,params,side,.001,rows[-5000:],inventory=history,hourly_candles=gapped)
assert incomplete['hourly_warmup'] == 1 and incomplete['warming']
print('ok')
'''
    # The worker imports the repository but never changes the PB8/PB9 sources.
    result = subprocess.run([str(python), "-B", "-c", f"ARGS = {version, side!r}\n" + script],
                            cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr


def test_approximation_settings_do_not_expose_position_levels():
    params = dict(spans=[100., 400., 20., 30.], gate="initial", distance=.02)
    assert anchor.approximation_settings(params, "trailing_grid_v7", "short") == dict(
        spans=[100., 400.], side="short", initial_distance=.02)
    params["gate"] = "reentry"
    assert "initial_distance" not in anchor.approximation_settings(params, "trailing_martingale", "long")
    assert anchor.approximation_settings(dict(ema_span_0_minutes=100, ema_span_1_minutes=200),
                                         "ema_anchor", "long") == dict(spans=[100, 200], side="long")
    assert anchor.approximation_settings({}, "ema_anchor", "long") is None


@pytest.mark.parametrize("version", [8, 9])
def test_anchor_instance_parameters(tmp_path, version):
    fields = anchor.PB8 if version == 8 else anchor.PB9
    params = dict.fromkeys(fields, 1)
    strategy = {"strategy": {"ema_anchor": params}}
    kind = {"strategy_kind": "ema_anchor"}
    if version == 8:
        config = {"live": {**kind, "user": "fixture"}, "bot": {"long": strategy}}
    else:
        config = {"live": {"account": {"user": "fixture"}},
                  "bot": {"portfolio": kind, "global": strategy, "long": {}}}
    path = tmp_path / f"run_v{version}" / "fixture"
    path.mkdir(parents=True)
    (path / "config.json").write_text(json.dumps(config))
    assert list(anchor.instances(tmp_path)) == [(version, "fixture", config)]
    assert anchor.parameters(config, version, "long", "BTC") == params
    config["coin_overrides"] = {"BTC": {}}
    with pytest.raises(ValueError):
        anchor.parameters(config, version, "long", "BTC")


def test_anchor_closed_minutes_and_refresh(monkeypatch):
    calls = []
    now = 10000 * 60000
    monkeypatch.setattr(dashboard, "_anchor_history", {})
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda: now / 1000))

    def fetch(symbol, market, timeframe, since, limit):
        calls.append(since)
        return [[t, 10, 11, 9, 10, 2] for t in range(since, min(now+1, since+limit*60000), 60000)]

    exchange = SimpleNamespace(id="mock", fetch_ohlcv=fetch)
    rows = dashboard._anchor_candles(exchange, "BTC")
    assert len(rows) == 5000 and rows[-1][0] == now - 60000
    calls.clear()
    now += 60000
    assert dashboard._anchor_candles(exchange, "BTC")[-1][0] == now - 60000
    assert calls == [now - 60000]
    exchange.fetch_ohlcv = lambda *a, **kw: [[now-180000, 1, 1, 1, 1], [now-60000, 1, 1, 1, 1]]
    with pytest.raises(HTTPException, match="Gap"):
        dashboard._anchor_candles(exchange, "ETH")


@pytest.mark.parametrize("source", ["empty", "archive", "memory"])
def test_anchor_bitget_exclusive_since(monkeypatch, source):
    now = 10000 * 60000
    seed = [[now - 1001 * 60000, 10, 11, 9, 10]]
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda: now / 1000))
    monkeypatch.setattr(dashboard, "_anchor_history",
                        {("bitget", "DOGE"): seed} if source == "memory" else {})
    monkeypatch.setattr(anchor, "local_tail", lambda *args: seed if source == "archive" else [])
    calls = []

    def fetch(symbol, market, timeframe, since, limit):
        calls.append((since, limit))
        return [[t, 10, 11, 9, 10, 2]
                for t in range(since + 60000, min(now + 1, since + (limit + 1) * 60000), 60000)]

    exchange = SimpleNamespace(id="bitget", fetch_ohlcv=fetch)
    rows = dashboard._anchor_candles(exchange, "DOGE", "archive")
    start = now - (5000 if source == "empty" else 1001) * 60000
    assert [r[0] for r in rows] == list(range(start, now, 60000))
    assert len(calls) == (10 if source == "empty" else 2)
    calls.clear()
    now += 60000
    rows = dashboard._anchor_candles(exchange, "DOGE", "archive")
    assert rows[-1][0] == now - 60000
    assert calls == [(now - 120000, 1)]


def test_anchor_small_exchange_pages(monkeypatch):
    now = 10000 * 60000
    monkeypatch.setattr(dashboard, "_anchor_history", {})
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda: now / 1000))

    def fetch(symbol, market, timeframe, since, limit):
        return [[since + i * 60000, 10, 11, 9, 10] for i in range(200)]

    rows = dashboard._anchor_candles(SimpleNamespace(id="mock", fetch_ohlcv=fetch), "BTC")
    assert len(rows) == 2000
    assert rows[-1][0] == now - 60000


@pytest.mark.parametrize("version", [8, 9])
def test_coin_priority_and_side(monkeypatch, version):
    universe = dict(approved_coins=["SOL", "HYPE", "ADA", "DOGE"], ignored_coins=["DOGE"])
    config = dict(live={key: {"long": values} for key, values in universe.items()},
                  bot={"global": {"universe": universe}, "long": {}, "short": {"universe": {"approved_coins": ["ETH"]}}})
    monkeypatch.setattr(dashboard, "_anchor_instance", lambda *args: (object(), config))
    db = SimpleNamespace(
        fetch_positions=lambda _: [(1, "HYPE/USDC:USDC", 0, 1, 0, 0, "", "long"),
                                   (2, "SOLUSDC", 0, 1, 0, 0, "", "short")],
        fetch_orders=lambda _: [(1, symbol, 0, 1, 1, "buy") for symbol in ("SOLUSDC", "ADAUSDC", "DOGEUSDC")])
    monkeypatch.setattr(dashboard, "_get_db", lambda: db)
    assert dashboard.ema_anchor_coins("fixture", version, "long") == [
        {"coin": "HYPE", "symbol": "HYPEUSDC", "source": "Position"},
        {"coin": "ADA", "symbol": "ADAUSDC", "source": "Order"},
        {"coin": "SOL", "symbol": "SOL", "source": "Approved"},
    ]
    short = dashboard.ema_anchor_coins("fixture", version, "short")
    assert [item["coin"] for item in short] == (["SOL"] if version == 8 else ["SOL", "ETH"])


def test_side_activation():
    bot = {"long": {"enabled": False, "risk": {"n_positions": 2, "total_wallet_exposure_limit": 5}},
           "short": {"enabled": True, "risk": {"n_positions": 1, "total_wallet_exposure_limit": 0}}}
    assert anchor.enabled_sides({"bot": bot}, 8) == ["long"]
    assert anchor.enabled_sides({"bot": bot}, 9) == ["short"]
    bot["long"]["enabled"] = True
    assert anchor.enabled_sides({"bot": bot}, 9) == ["long", "short"]


@pytest.mark.parametrize("tf, count", [("1m", 120), ("1h", 2), ("1w", 1)])
def test_utc_timeframes(monkeypatch, tf, count):
    import numpy as np
    import sys
    monday = 4 * 86400000
    candles = [[monday + i*60000, 100, 101+i, 99, 100+i] for i in range(120)]
    monkeypatch.setitem(sys.modules, "passivbot_rust", SimpleNamespace(
        calc_ema_anchor_quote_series_py=lambda *args, **kw: (np.arange(120), np.arange(120)+2)))
    result = anchor.calculate(9, dict.fromkeys(anchor.PB9, 1), "long", .01, candles, tf)
    assert len(result["points"]) == count
    assert result["points"][0]["time"] == monday // 1000
    assert result["points"][-1]["buy"] == 119
    assert result["points"][-1]["high"] == 220


@pytest.mark.parametrize("side, sign", [("long", 1), ("short", -1)])
def test_inventory_rewinds_partial_and_closed_positions(side, sign):
    import numpy as np
    from backend.dashboard.anchor_inventory import fill_events

    market = dict(symbol="SOL/USDT:USDT", contractSize=.1)
    fills = [dict(symbol=market["symbol"], side=direction, timestamp=ts, amount=qty,
                  info={"positionSide": side.upper()})
             for ts, direction, qty in [(60000, "buy" if sign == 1 else "sell", 30),
                                        (120000, "sell" if sign == 1 else "buy", 10),
                                        (210000, "sell" if sign == 1 else "buy", 20)]]
    size, events = fill_events(fills, market, side, {"long": 0., "short": 0.})
    history = dict(size=size, events=events, since=60000, override=100, limit=2)
    balances, sizes, valid = anchor.minute_state(np.arange(4) * 60000, side, history)
    assert sizes.tolist() == [0, 3 * sign, 2 * sign, 0]
    assert valid.tolist() == [False, True, True, True]
    assert balances.tolist() == [1, 200, 200, 200]


def test_inventory_estimated_wallet_and_configured_budget():
    import numpy as np
    from backend.dashboard.anchor_inventory import budget

    risk = dict(total_wallet_exposure_limit=8, n_positions=4)
    assert budget({"bot": {"long": {"risk": risk}}, "live": {}}, 8, "long") == (2, 0)
    risk = dict(total_wallet_exposure_limit_ratio=4, max_positions=2)
    assert budget({"bot": {"global":{"risk":risk}, "short":{}},
                   "live":{"account":{"balance_override":100}}}, 9, "short") == (2, 100)
    history = dict(size=0, events=[(1000, 2, -1), (90000, -2, 5)], since=1000,
                   override=0, limit=2, samples=[(150000, 104)])
    balances, sizes, valid = anchor.minute_state(np.arange(3) * 60000, "long", history)
    assert sizes.tolist() == [2, 0, 0]
    assert balances.tolist() == [198, 208, 208]
    assert valid.all()


def test_execution_markers_reversal_and_closed_candles():
    from backend.dashboard.anchor_inventory import execution_markers

    # Open long, sell through zero, cover short in the still-open minute.
    history = dict(size=0, events=[(60000, 3, 0, 100), (90000, -5, 0, 102), (120000, 2, 0, 99)])
    long = execution_markers(history, "long", 0, 120000, 60000, 0)
    short = execution_markers(history, "short", 0, 120000, 60000, 0)
    assert [(f["time"], f["side"], f["qty"], f["price"]) for f in long] == [
        (60, "buy", 3, 100), (60, "sell", 3, 102)]
    assert [(f["time"], f["side"], f["qty"]) for f in short] == [(60, "sell", 2)]
    weekly = execution_markers(history, "short", 0, 180000, 604800000, 0)
    assert [f["time"] for f in weekly] == [0, 0]
    assert execution_markers(None, "long", 0, 180000, 60000, 0) == []


def test_intrabar_path_and_pre_fill_target(monkeypatch):
    import numpy as np
    import sys

    def quotes(side, ts, high, low, close, balances, sizes, **params):
        return close - 1 - sizes, close + 1 - sizes

    monkeypatch.setitem(sys.modules, "passivbot_rust", SimpleNamespace(calc_ema_anchor_quote_series_py=quotes))
    candles = [[i*60000, 100, 105, 99, 100+i] for i in range(5)]
    inventory = dict(size=2., events=[(125000, 2., 0., 100., 0)], since=0, override=100, limit=1)
    result = anchor.calculate(9, dict.fromkeys(anchor.PB9, 1), "long", .01, candles, "5m", inventory=inventory)
    assert len(result["points"]) == 1
    path = result["points"][0]["path"]
    assert [p[0] for p in path] == list(range(5))
    assert result["targets"][2] == [100, 102, 100, 102]
    assert path[2][5] == 99


def test_candle_pages_join_without_overlap(tmp_path, monkeypatch):
    import sys
    import numpy as np

    def quotes(side, ts, high, low, close, balances, sizes, **params):
        return close - 1, close + 1

    monkeypatch.setitem(sys.modules, "passivbot_rust", SimpleNamespace(calc_ema_anchor_quote_series_py=quotes))
    for day in range(3):
        rows = np.zeros(1440, dtype=[("ts","i8"),("o","f8"),("h","f8"),("l","f8"),("c","f8")])
        rows["ts"] = (day * 1440 + np.arange(1440)) * 60000
        rows["o"], rows["h"], rows["l"], rows["c"] = 10, 11, 9, 10
        np.savez(tmp_path / f"1970-01-0{day+1}.npz", candles=rows)
    before = 3 * 86400000
    times = []
    for i in range(3):
        result = anchor.calculate(8, dict.fromkeys(anchor.PB8, 1), "long", .01, [], directory=tmp_path, before=before)
        assert result["has_more"] is (i < 2)
        times = [p["time"] for p in result["points"]] + times
        before = times[0] * 1000
    assert times == list(range(0, 3 * 86400, 60))


def test_binance_history_uses_non_overlapping_windows(monkeypatch):
    monkeypatch.setattr(dashboard, "_anchor_snapshots", {})
    now = 1700000000000
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda: now / 1000))
    monkeypatch.setattr(dashboard, "_anchor_inventory", lambda *a: dict(
        events=[(now - 60000, 1, 0, 102, 0)], since=now - 60000))
    calls = []

    def trades(symbol, since, limit, params):
        calls.append((since, params["endTime"]))
        return [dict(symbol=symbol, timestamp=since, price=101, amount=1, side="buy", order="abc", info={"positionSide": "LONG"})]

    exchange = SimpleNamespace(id="binance", instance=SimpleNamespace(fetch_my_trades=trades))
    args = (exchange, SimpleNamespace(name="example"), dict(symbol="HYPE/USDT:USDT"), {}, 8, "long")
    history = dashboard._anchor_page_inventory(*args, None, 1)
    assert calls[0][1] == now - 60001
    assert len(history["events"]) == 2
    assert history["events"][0][-1] != history["events"][1][-1]
    assert dashboard._anchor_page_inventory(*args, now - 90000000, 1) == history
    assert dashboard._anchor_page_inventory(*args, None, 1) == history
    assert len(calls) == 1


@pytest.mark.parametrize("version", [8, 9])
def test_strategy_instances_include_trailing_martingale(tmp_path, version):
    kind = {"strategy_kind": "trailing_martingale"}
    account = {"user": "fixture"}
    config = ({"live": {**account, **kind}} if version == 8 else
              {"live": {"account": account}, "bot": {"portfolio": kind}})
    path = tmp_path / f"run_v{version}" / "fixture"
    path.mkdir(parents=True)
    (path / "config.json").write_text(json.dumps(config))
    assert list(anchor.instances(tmp_path)) == [(version, "fixture", config)]


@pytest.mark.parametrize("version,leg", [
    (8, {"threshold_base_pct": .02, "threshold_we_weight": 2}),
    (9, {"threshold_base_fraction": .02, "threshold_exposure_ratio_coefficient": 2}),
    (9, {"threshold_base": .02, "threshold_exposure_ratio_slope": .04}),
])
def test_trailing_distances(version, leg):
    from backend.dashboard import trailing_martingale as tm

    terms = tm.distance_terms(leg, "threshold", version, False)
    signed = (-.01, 0, 0, .02)
    assert tm.distances([terms, terms, signed], version, 0, 0, .25) == pytest.approx([.03, .03, -.005])


@pytest.mark.parametrize("side,sign", [("long", 1), ("short", -1)])
def test_trailing_inventory_resets(side, sign):
    from backend.dashboard import trailing_martingale as tm

    history = dict(size=sign, events=[
        (1, sign, 0, 100), (2, 2*sign, 0, 97), (3, -sign, 0, 99),
        (4, -2*sign, 0, 101), (5, sign, 0, 105)])
    assert tm.position_changes(history, side) == [(1, 100), (2, 98), (3, 98), (4, None), (5, 105)]


@pytest.mark.parametrize("side,sign", [("long", 1), ("short", -1)])
@pytest.mark.parametrize("since", [0, 61000])
def test_trailing_trigger_and_reset(side, sign, since):
    import numpy as np
    from backend.dashboard import trailing_martingale as tm

    ts = np.arange(4) * 60000
    history = dict(size=2*sign, events=[(61000, sign, 0, 100), (181000, sign, 0, 100)],
                   since=since, limit=1, override=1000)
    state = anchor.minute_state(ts, side, history)
    no_order = lambda *args: (0, 0, "")
    rust = SimpleNamespace(**{f"calc_next_{leg}_{side}_py": no_order for leg in ("entry", "close")},
                           update_trailing_bundle_py=lambda h, l, c, prev: (min(l), 100, max(h), 100),
                           trailing_bundle_default_py=lambda: (0, 0, 0, 0))
    params = dict(qty_step=.01, min_qty=.01, min_cost=1, total=1, allowance=0,
                  distance=.01, gate="initial", factor=1, initial=.01, qty=.5,
                  terms=[(.01, 0, 0, 0)] * 4)
    replay = tm.Replay(rust, 9, params, .01, side, history, state,
                       (ts, np.full(4, 102.), np.full(4, 98.), np.full(4, 100.)))
    first = replay.at(0, 100, 100, 0, 0)
    if since:
        assert first["entry_status"] == "Unknown"
    else:
        assert first["entry_order"] == 100 - sign
    assert replay.at(1, 100, 100, 0, 0)["entry_status"] == "Waiting"
    active = replay.at(2, 100, 100, 0, 0)
    assert active["entry_trigger"] == pytest.approx((100 - sign*2) * (1 + sign*.01))
    assert active["close_trigger"] == pytest.approx((100 + sign*2) * (1 - sign*.01))
    assert replay.at(3, 100, 100, 0, 0)["close_status"] == "Waiting"


@pytest.mark.parametrize("version", [7, 8])
def test_grid_discovery_and_legacy_parameters(tmp_path, version):
    from backend.dashboard.anchor_inventory import budget
    risk = dict(total_wallet_exposure_limit=2., n_positions=1)
    grid = dict(ema_span_0=10, ema_span_1=20, entry=dict(initial_ema_dist=.01, volatility_ema_span_hours=3),
                close={})
    if version == 7:
        leg = dict(**risk, ema_span_0=10, ema_span_1=20, entry_grid_double_down_factor=1,
                   entry_initial_ema_dist=.01, entry_grid_spacing_log_span_hours=3,
                   close_grid_min_markup=.01, close_grid_markup_range=.02)
    else:
        leg = dict(risk=risk, strategy=dict(trailing_grid_v7=grid))
    config = dict(live=dict(user="fixture"), bot=dict(long=leg))
    if version == 8:
        config["live"]["strategy_kind"] = "trailing_grid_v7"
    folder = tmp_path / f"run_v{version}" / "fixture"
    folder.mkdir(parents=True)
    (folder / "config.json").write_text(json.dumps(config))
    assert list(anchor.instances(tmp_path)) == [(version, "fixture", config)]
    assert anchor.enabled_sides(config, version) == ["long"]
    assert budget(config, version, "long") == (2, 0)
    params = anchor.parameters(config, version, "long", "SOL", dict(precision=dict(amount=.01)))
    assert params["spans"] == [10, 20, 0, 3]
    if version == 7:
        assert params["grid"]["close"]["grid_markup_start"] == pytest.approx(.03)


@pytest.mark.parametrize("ratio,expected", [(0, [False, False]), (1, [True, True]), (-1, [True, True]),
                                            (.4, [True, False]), (-.6, [False, True])])
def test_grid_phase(ratio, expected):
    from backend.dashboard.trailing_grid import uses_trailing
    assert [uses_trailing(ratio, value) for value in (.2, .6)] == expected


@pytest.mark.parametrize("side,sign", [("long", 1), ("short", -1)])
def test_anchor_preview_position_cycle_and_side_cap(side, sign):
    from backend.dashboard.anchor_inventory import anchor_preview, cycle_entries
    history = dict(size=sign*2, entry=100, side_cost=700, override=1000, limit=1,
                   events=[(i, sign*q, 0, 100, group) for i,(q,group) in enumerate(
                       [(1, 0), (-1, 1), (.5, 2), (.5, 2), (2, 3), (-1, 4)])])
    leg = dict(risk=dict(total_wallet_exposure_limit=1),
               strategy=dict(ema_anchor=dict(base_qty_pct=.1, entry_double_down_factor=1)))
    result = anchor_preview(history, dict(bot={side:leg}), 8, side,
                            dict(base="SOL", precision=dict(amount=.01)),
                            dict(inventory_buy=100, inventory_sell=100, close=100))
    assert result["entries"] == 2
    assert result["twe"] == .7
    assert result["remaining"] == 3
    assert result["close"] == 1
    assert [row["qty"] for row in result["upcoming"]] == pytest.approx([1.2, 1.32, .48])
    assert result["upcoming"][-1]["twe"] == 1
    history["events"] = history["events"][-2:]
    assert cycle_entries(history, sign) is None


def test_grid_incomplete_history_keeps_grid_orders(monkeypatch):
    from backend.dashboard import trailing_grid
    replay = SimpleNamespace(version=7, average=100, sign=1, allowed=1)
    monkeypatch.setattr(trailing_grid, "pb7_orders", lambda *args: [
        ("entry", False, 0, 0, (1, 94, "entry_grid_long")),
        ("close", True, .02, .01, (0, 0, ""))])
    result = trailing_grid.levels(replay, 1000, 1, 100, 99, 101, (0, 0, 0, 0), 0, incomplete=True)
    assert result["entry_status"] == "Grid"
    assert result["entry_order"] == 94
    assert result["close_status"] == "Incomplete"
    assert "close_trigger" not in result


@pytest.mark.parametrize("version,grid", [(7, True), (8, True), (8, False), (9, False)])
@pytest.mark.parametrize("sign", [1, -1])
def test_conditional_order_projection(version, grid, sign):
    from backend.dashboard.strategy_preview import project
    calls = []

    def order(size, average):
        calls.append((size, average))
        return sign * 2, 100 - sign * 10, "entry_grid"

    def grid_orders(r, wallet, size, *args):
        yield "entry", False, 0, 0, order(size, r.average)

    params = dict(total=3, gate="initial")
    if grid:
        params["grid"] = {}
    r = SimpleNamespace(sign=sign, version=version, average=100, allowed=2,
                        p=params, market=(.1, .01, .1, 5, 1),
                        grid=SimpleNamespace(pb7_orders=grid_orders, pb8_orders=grid_orders),
                        orders=lambda balance, size, *args: (order(size, 100), None, None))
    history = dict(size=sign, entry=100, override=1000, side_cost=2500)
    point = dict(close=100, lower=99, upper=101, close_order=105, close_qty=.5)
    result = project(r, history, point, 0, 0)
    assert result["remaining"] == 3
    assert result["close"] == .5
    assert [q["qty"] for q in result["upcoming"]] == pytest.approx([2, 2, 1.5 if sign == 1 else .5])
    assert result["upcoming"][-1]["twe"] <= result["limit"]
    assert calls[1][0] == 3 * sign
    if grid:
        assert calls[1][1] == pytest.approx((100 + 2 * (100 - sign * 10)) / 3)
    assert r.average == 100


def test_projection_distinguishes_full_from_unknown():
    from backend.dashboard.strategy_preview import project
    r = SimpleNamespace(sign=1, p=dict(total=2, gate="initial"), market=(.1, .01, .1, 5, 1),
                        allowed=.5, orders=lambda *args: ((0, 0, ""), None, None))
    point = dict(close=100, lower=99, upper=101)
    history = dict(size=5, entry=100, override=1000, side_cost=500)
    assert project(r, history, point, 0, 0)["remaining"] == 0
    history.update(size=0, entry=None)
    assert "remaining" not in project(r, history, point, 0, 0)


@pytest.mark.parametrize("key,coin", [("BTCUSDT", "BTC"), ("BTC/USDT:USDT", "BTC"),
                                      ("PEPE", "1000PEPE"), ("kPEPE", "PEPE"), ("btc_usdc", "BTC")])
def test_normalized_override_is_rejected(key, coin):
    with pytest.raises(ValueError, match="Coin overrides"):
        anchor.parameters({"coin_overrides": {key: {}}}, 8, "long", coin)


def chart_fill(stamp, **info):
    return dict(timestamp=stamp, symbol="SOL/USDT:USDT", price=100, amount=1,
                side="buy", order="private-order", info=info)


@pytest.mark.parametrize("info", [{"execType": "Funding"}, {"type": "funding_fee"},
                                  {"incomeType": "FUNDING_FEE"}, {"fundingRate": "0.002"},
                                  {"execType": "Settlement"}])
def test_funding_never_becomes_an_execution(info):
    from backend.dashboard.anchor_inventory import fill_events, cycle_entries
    real = chart_fill(10, positionSide="LONG")
    accounting = chart_fill(20, positionSide="LONG", **info)
    accounting.update(order="funding", side="sell")
    size, events = fill_events([real, accounting, {"symbol":real["symbol"], "type":"funding"}],
                               {"symbol":real["symbol"]}, "long", {"long":1, "short":0})
    assert len(events) == 1
    assert events[0][0] == 10
    assert cycle_entries(dict(size=size, events=events), 1) == 1


def test_bybit_hedge_closed_size_and_unknown_side():
    from backend.dashboard.anchor_inventory import fill_events, cycle_entries
    trades = [chart_fill(1, closedSize="0"), dict(chart_fill(2, closedSize="0"), side="sell", order="s"),
              dict(chart_fill(3, closedSize="1"), order="c")]
    args = ({"symbol":trades[0]["symbol"]}, "long", {"long":1, "short":0})
    size, events = fill_events(trades, *args)
    assert [e[1] for e in events] == [1, 0, 0]
    assert cycle_entries(dict(size=size, events=events), 1) == 1
    with pytest.raises(ValueError, match="Unidentified"):
        fill_events([chart_fill(3)], *args)
    assert fill_events([chart_fill(3, positionSide="BOTH")], *args)[1][0][1] == 1


def test_dense_windows_keep_entire_boundary_and_group_order(monkeypatch):
    from backend.dashboard.anchor_inventory import cycle_entries
    monkeypatch.setattr(dashboard, "_anchor_snapshots", {})
    now = 1700000000000
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda:now / 1000))
    monkeypatch.setattr(dashboard, "_get_db", lambda:None)
    monkeypatch.setattr(dashboard, "_live_positions_for_user",
                        lambda *a, **k:[dict(symbol="SOLUSDT", side="long", size=105, entry=100)])
    stamp = now - 60000
    rows = [chart_fill(stamp, positionIdx=1) for _ in range(6)]
    rows += [chart_fill(stamp + i + 1, positionIdx=1) for i in range(99)]
    calls = []

    def fetch(symbol, since, cap, params):
        end = params.get("endTime", now)
        calls.append((since, end))
        if end == stamp and end - since > 3 * 86400000:
            return [chart_fill(since, positionIdx=1)] * cap
        return [row for row in rows if since <= row["timestamp"] <= end][-cap:]

    exchange = SimpleNamespace(id="bybit", instance=SimpleNamespace(fetch_my_trades=fetch))
    config = dict(live=dict(strategy_kind="ema_anchor", balance_override=1000),
                  bot=dict(long=dict(risk=dict(n_positions=1,total_wallet_exposure_limit=2))))
    args = (exchange, SimpleNamespace(name="test"), dict(symbol=rows[0]["symbol"]), config, 8, "long", None, 1)
    history = dashboard._anchor_page_inventory(*args)
    assert len(calls) == 3
    assert [row[0] for row in history["events"]] == [row["timestamp"] for row in rows]
    assert cycle_entries(history, 1) == 1
    assert "private-order" not in str(history["events"])
    assert dashboard._anchor_page_inventory(*args)["events"] == history["events"]


def test_bybit_same_millisecond_cursor_deduplicates_execution_ids(monkeypatch):
    monkeypatch.setattr(dashboard, "_anchor_snapshots", {})
    now = 1700000000000
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda:now / 1000))
    stamp = now - 60000
    monkeypatch.setattr(dashboard, "_anchor_inventory", lambda *a:dict(size=101, events=[], since=stamp+1))
    rows = [dict(chart_fill(stamp, positionIdx=1), id=str(i)) for i in range(101)]

    def fetch(symbol, since, cap, params):
        if params["endTime"] < stamp:
            return []
        if "cursor" in params:
            assert since == stamp
            return rows[99:]
        return [dict(rows[0], info=dict(positionIdx=1, nextPageCursor="next")), *rows[1:100]]

    exchange = SimpleNamespace(id="bybit", instance=SimpleNamespace(fetch_my_trades=fetch))
    history = dashboard._anchor_page_inventory(exchange, SimpleNamespace(name="test"),
                                               dict(symbol=rows[0]["symbol"]), {}, 8, "long", None, 1)
    assert len(history["events"]) == 101
    assert "history_warning" not in history


@pytest.mark.parametrize("missing", [0, 1, 14])
def test_anchor_local_minutes_only_fetch_missing_tail(tmp_path, monkeypatch, missing):
    import numpy as np
    monkeypatch.setattr(dashboard, "_anchor_history", {})
    end = 1500 * 60000
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda:end / 1000))
    for day, count in [(1, 1440), (2, 60 - missing)]:
        rows = np.zeros(count, dtype=[("ts","i8"),("o","f8"),("h","f8"),("l","f8"),("c","f8")])
        rows["ts"] = ((day - 1)*1440 + np.arange(count))*60000
        rows["o"], rows["h"], rows["l"], rows["c"] = 100, 101, 99, 100
        np.savez(tmp_path / f"1970-01-0{day}.npz", candles=rows)
    calls = []

    def fetch(symbol, market, timeframe, since, limit):
        calls.append((since, limit))
        return [[ts, 100, 101, 99, 100] for ts in range(since, end, 60000)]

    exchange = SimpleNamespace(id="hyperliquid", fetch_ohlcv=fetch)
    tail = dashboard._anchor_candles(exchange, "HYPE", tmp_path)
    assert calls == ([(end - missing*60000, missing)] if missing else [])
    assert dashboard._anchor_candles(exchange, "HYPE", tmp_path) == tail
    assert len(calls) == int(bool(missing))
    assert anchor.extend_minutes(tail, tmp_path, 1500)[:,0].tolist() == list(range(0, end, 60000))


def test_local_seed_skips_open_minute_and_rolls_back_at_midnight(tmp_path):
    import numpy as np
    rows = np.array([(86340000, 10, 11, 9, 10), (86400000, 10, 11, 9, 10)],
                    dtype=[("ts","i8"),("o","f8"),("h","f8"),("l","f8"),("c","f8")])
    np.savez(tmp_path / "1970-01-01.npz", candles=rows[:1])
    np.savez(tmp_path / "1970-01-02.npz", candles=rows[1:])
    assert anchor.local_tail(tmp_path, 86400000) == [[86340000, 10, 11, 9, 10]]


@pytest.mark.parametrize("source", ["archive", "memory"])
def test_anchor_stale_seed_respects_exchange_page_cap(monkeypatch, source):
    end = 10000 * 60000
    seed = [[end - 3000*60000, 10, 11, 9, 10]]
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda:end/1000))
    monkeypatch.setattr(dashboard, "_anchor_history", {("mock", "BTC"):seed} if source == "memory" else {})
    monkeypatch.setattr(anchor, "local_tail", lambda *args:seed if source == "archive" else [])
    calls = []

    def fetch(symbol, market, timeframe, since, limit):
        calls.append(since)
        return [[since+i*60000, 10, 11, 9, 10] for i in range(min(200,limit))]

    rows = dashboard._anchor_candles(SimpleNamespace(id="mock", fetch_ohlcv=fetch), "BTC", "archive")
    assert len(calls) <= 12
    assert rows[-1][0] == end-60000
    assert len(rows) == 2000


@pytest.mark.parametrize("changing", [False, True])
def test_anchor_consistent_inventory_on_fill_during_fetch(monkeypatch, changing):
    monkeypatch.setattr(dashboard, "_get_db", lambda:None)
    positions = iter([1, 2, 3 if changing else 2])
    monkeypatch.setattr(dashboard, "_live_positions_for_user", lambda *a, **kw:[
        dict(symbol="SOLUSDT", side="long", size=next(positions), entry=100)])
    fills = [chart_fill(1, positionSide="LONG"), dict(chart_fill(2, positionSide="LONG"), order="second")]
    exchange = SimpleNamespace(id="binance", instance=SimpleNamespace(fetch_my_trades=lambda *args:fills))
    config = dict(live=dict(balance_override=1000), bot=dict(long=dict(risk=dict(
        n_positions=1,total_wallet_exposure_limit=2))))
    args = exchange, SimpleNamespace(name="test"), {"symbol":fills[0]["symbol"]}, config, 8, "long"
    if changing:
        with pytest.raises(ValueError, match="Position changed"):
            dashboard._anchor_inventory(*args)
    else:
        from backend.dashboard.anchor_inventory import cycle_summary
        history = dashboard._anchor_inventory(*args)
        assert history["size"] == 2
        assert cycle_summary(history, 1) == (2, 1)


@pytest.mark.parametrize("snapshots", ["missing", "empty"])
def test_anchor_inventory_without_balance_snapshots(monkeypatch, snapshots):
    import sqlite3
    import numpy as np

    db = sqlite3.connect(":memory:")
    if snapshots == "empty":
        db.execute("CREATE TABLE balance_snapshots (user TEXT, timestamp INTEGER, balance REAL)")
    now = 20 * 86400000
    inventory = dict(events=[(now - 120000, 13., 0., 1.432, "entry")],
                     size=13., entry=1.432, limit=1, samples=[(now, 1000)],
                     override=0, since=now - 2 * 86400000)
    monkeypatch.setattr(dashboard, "_get_db", lambda: SimpleNamespace(_connect=lambda: db))
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda: now / 1000))
    monkeypatch.setattr(dashboard, "_anchor_snapshots", {})
    monkeypatch.setattr(dashboard, "_anchor_inventory", lambda *args: inventory)
    exchange = SimpleNamespace(id="binance")
    history = dashboard._anchor_page_inventory(exchange, SimpleNamespace(name="test"),
                                               dict(symbol="ICP/USDT:USDT"), {}, 7, "long", None, 1)
    assert history == inventory
    balances, sizes, valid = anchor.minute_state(np.array([now - 60000]), "long", history)
    assert balances.tolist() == [1000]
    assert sizes.tolist() == [13]
    assert valid.tolist() == [True]
    db.close()


def test_balance_history_follows_cached_and_older_fills(monkeypatch):
    import sqlite3
    import numpy as np
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE balance_snapshots (user TEXT, timestamp INTEGER, balance REAL)")
    now = 20 * 86400000
    start = now - 6 * 86400000 - 60000
    db.executemany("INSERT INTO balance_snapshots VALUES(?,?,?)",
                   [("test",start-1,500), ("other",start,700), ("test",now-120000,1000)])
    monkeypatch.setattr(dashboard, "_get_db", lambda:SimpleNamespace(_connect=lambda:db))
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda:now / 1000))
    monkeypatch.setattr(dashboard, "_anchor_snapshots", {})
    monkeypatch.setattr(dashboard, "_anchor_inventory", lambda *args:dict(
        events=[], size=0, limit=1, samples=[(now,1000)], override=0, since=now-60000))
    exchange = SimpleNamespace(id="binance", instance=SimpleNamespace(fetch_my_trades=lambda *args:[]))
    for _ in range(2):
        history = dashboard._anchor_page_inventory(exchange, SimpleNamespace(name="test"),
                                                   dict(symbol="SOL"), {}, 8, "long", None, 1)
        assert history["since"] == start
        assert anchor.minute_state(np.array([start,now-60000]), "long",history)[0].tolist() == [500,1000]
    db.close()


def coarse_exchange(monkeypatch, now, venue="bybit", listing=0, page=1000, missing=()):
    """A venue that serves deterministic candles and records each request."""
    minutes = dict(anchor.TIMEFRAMES)
    if venue == "hyperliquid":
        minutes.pop("6h")
    calls = []

    def fetch(symbol, market, timeframe, since, limit):
        width = minutes[timeframe] * 60000
        calls.append((timeframe, since, limit))
        first = max(since + (width if venue == "bitget" else 0), -(-listing // width) * width)
        stamps = [t for t in range(first, now + 1, width) if t not in missing][:min(limit, page)]
        return [[t, t / 1e6 + 10, t / 1e6 + 12, t / 1e6 + 9, t / 1e6 + 11, 1] for t in stamps]

    monkeypatch.setattr(dashboard, "_anchor_coarse", {})
    monkeypatch.setattr(dashboard, "_time", SimpleNamespace(time=lambda: now / 1000))
    return SimpleNamespace(id=venue, fetch_ohlcv=fetch, instance=SimpleNamespace(timeframes=minutes)), calls


def replayed(timeframe, now, available=5000):
    """The worker result for a host whose 1m candles start `available` minutes ago."""
    width = anchor.TIMEFRAMES[timeframe] * 60
    origin = 4 * 86400 if timeframe == "1w" else 0
    first = now // 1000 - available * 60
    start = (first - origin) // width * width + origin
    return dict(has_more=False, first_minute=first, points=[
        dict(time=t, open=t / 1000 + 10.5, high=t / 1000 + 10.5, low=t / 1000 + 10.5, close=5., lower=1, upper=2)
        for t in range(start, now // 1000, width)])


NOW = 1798818480000  # Friday 2027-01-01 15:48 UTC


@pytest.mark.parametrize("venue, page", [("bybit", 1000), ("bitget", 90), ("hyperliquid", 1000), ("kucoin", 150)])
@pytest.mark.parametrize("timeframe, count", [
    ("5m", 1001), ("1h", 500), ("6h", 500), ("12h", 500), ("1d", 365), ("1w", 52)])
def test_exchange_candles_replace_missing_archive(monkeypatch, venue, page, timeframe, count):
    exchange, calls = coarse_exchange(monkeypatch, NOW, venue, page=page)
    data = replayed(timeframe, NOW)
    replay = len(data["points"])
    dashboard._anchor_backfill(exchange, "SOL", timeframe, data)
    times = [p["time"] for p in data["points"]]
    width = anchor.TIMEFRAMES[timeframe] * 60
    assert len(times) == max(count, replay)
    assert {b - a for a, b in zip(times, times[1:])} == {width}
    assert data["has_more"] is True
    assert sum("lower" in p for p in data["points"]) == replay
    # The oldest replayed candle gets its true open, and keeps the 1m close.
    cut = data["points"][-replay]
    if data["first_minute"] > cut["time"]:
        assert cut["open"] == cut["time"] / 1000 + 10
        assert cut["low"] == cut["time"] / 1000 + 9
        assert cut["close"] == 5
    if timeframe == "1w":
        assert all((t // 86400 + 3) % 7 == 0 for t in times)
        assert {tf for tf, *_ in calls} == {"1d", "1h"}
    assert len(calls) <= 10
    calls.clear()
    dashboard._anchor_backfill(exchange, "SOL", timeframe, replayed(timeframe, NOW))
    assert calls == []


def test_exchange_candles_scroll_to_listing(monkeypatch):
    width = 43200000
    listing = NOW // width * width - 700 * width
    exchange, calls = coarse_exchange(monkeypatch, NOW, listing=listing)
    data = replayed("12h", NOW)
    dashboard._anchor_backfill(exchange, "SOL", "12h", data)
    times = [p["time"] for p in data["points"]]
    older = dict(points=[], has_more=False)
    dashboard._anchor_backfill(exchange, "SOL", "12h", older, times[0] * 1000)
    times = [p["time"] for p in older["points"]] + times
    assert times == list(range(listing // 1000, NOW // 1000, 43200))
    assert older["has_more"] is False
    empty = dict(points=[], has_more=False)
    dashboard._anchor_backfill(exchange, "SOL", "12h", empty, listing)
    assert empty == dict(points=[], has_more=False)


def test_exchange_candles_stop_at_gap(monkeypatch):
    gap = NOW // 3600000 * 3600000 - 200 * 3600000
    exchange, calls = coarse_exchange(monkeypatch, NOW, missing={gap})
    data = replayed("1h", NOW)
    dashboard._anchor_backfill(exchange, "SOL", "1h", data)
    assert data["points"][0]["time"] == gap // 1000 + 3600
    assert data["has_more"] is False
    assert len(calls) <= 3


def test_local_archive_needs_no_exchange_candles(monkeypatch):
    exchange, calls = coarse_exchange(monkeypatch, NOW)
    data = {**replayed("12h", NOW), "has_more": True}
    points = list(data["points"])
    dashboard._anchor_backfill(exchange, "SOL", "12h", data)
    assert data["points"] == points and not calls


@pytest.mark.parametrize("before", [None, 1767225600])
@pytest.mark.parametrize("offline", [False, True])
def test_chart_without_archive(tmp_path, monkeypatch, before, offline):
    import subprocess
    exchange, _ = coarse_exchange(monkeypatch, NOW)
    exchange.instance.load_markets = lambda: None
    exchange.instance.market = lambda name: dict(symbol="SOL/USDT:USDT", base="SOL", swap=True, precision={"price": .01})
    if offline:
        def fail(*args, **kwargs):
            raise ConnectionError
        exchange.fetch_ohlcv = fail
    python = tmp_path / "python"
    python.touch()
    data = replayed("12h", NOW)
    result = dict(points=[], has_more=False) if before else dict(
        data, strategy="ema_anchor", targets={}, last_minute=NOW // 1000 - 60)
    fill = NOW - 30 * 86400000 if not before else before * 1000 - 86400000
    inventory = dict(size=1., events=[(fill, 1., 0., 100.)], since=0)
    monkeypatch.setattr(dashboard, "_anchor_instance", lambda *a: (SimpleNamespace(exchange="bybit"), {}))
    monkeypatch.setattr(dashboard, "_get_exchange", lambda account: exchange)
    monkeypatch.setattr(dashboard, "_anchor_candles", lambda *a: [])
    monkeypatch.setattr(dashboard, "_anchor_page_inventory", lambda *a: inventory)
    monkeypatch.setattr("backend.core.pbgui_purefunc.load_ini", lambda *a: str(python))
    monkeypatch.setattr(anchor, "strategy_kind", lambda *a: "ema_anchor")
    monkeypatch.setattr(anchor, "parameters", lambda *a: {})
    monkeypatch.setattr("backend.dashboard.anchor_inventory.anchor_preview", lambda *a: {})
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: SimpleNamespace(stdout=json.dumps(result)))
    args = dict(user="fixture", version=8, symbol="SOL", timeframe="12h", before=before, session=object())
    if offline and before:
        with pytest.raises(HTTPException, match="Earlier candles unavailable"):
            dashboard.ema_anchor(**args)
        return
    chart = dashboard.ema_anchor(**args)
    assert chart["strategy"] == "ema_anchor" and chart["has_more"] is True
    if offline:
        assert len(chart["points"]) == len(data["points"])
        assert chart["history_warning"] == "Earlier candles unavailable"
    else:
        assert len(chart["points"]) == 500
        assert [f["timestamp"] for f in chart["fills"]] == [fill]
        assert chart["fills"][0]["time"] in {p["time"] for p in chart["points"]}
        assert "history_warning" not in chart
