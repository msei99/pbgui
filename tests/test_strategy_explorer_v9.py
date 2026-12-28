"""Offline PB9 Strategy Explorer routing, session boundaries and native policy."""
import copy
import time
from types import SimpleNamespace

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from api import backtest_v9, strategy_explorer_v8 as api
from api.auth import SessionToken, require_auth
from backend.pb8 import pb8_strategy_explorer as client
from backend.pb8 import pb8_strategy_explorer_helper as shared
from backend.pb9 import pb9_strategy_explorer_helper as native


@pytest.fixture
def config():
    """Keep active sides sparse with a shared universe and one explicit exclusion."""
    return {"config_version": "v9.0.0", "backtest": {"exchanges": ["bybit"]},
            "bot": {"global": {"universe": {"approved_coins": ["ETH", "BTC"]}},
                    "long": {"enabled": True}, "short": {"universe": {"approved_coins": []}}},
            "coin_overrides": {"BTC": {"bot": {"long": {"wallet_exposure_limit_ratio": 0.2}}}}}


@pytest.fixture
def explorer(monkeypatch, config, tmp_path):
    """Mount both production routers with synthetic credentials, results and isolated calculations."""
    app = FastAPI()
    app.include_router(api.router, prefix="/api/strategy-explorer-v8")
    app.include_router(api.router, prefix="/api/strategy-explorer-v9", dependencies=[Depends(api.use_pb9)])
    state = SimpleNamespace(calls=[], owner="one", root=tmp_path)
    monkeypatch.setattr(api, "_draft_store", {})
    monkeypatch.setattr(api, "_progress_store", {})
    monkeypatch.setattr(api, "_log", lambda *a, **kw: None)
    monkeypatch.setattr(backtest_v9, "_paths", lambda: {"pb9dir": str(tmp_path)})
    monkeypatch.setattr(backtest_v9, "_root", lambda kind: tmp_path / kind)
    monkeypatch.setattr(backtest_v9, "_archive_data_paths", lambda doc: doc)

    def helper(operation, payload, **kwargs):
        """Fail on generation fallback and record the exact helper input."""
        assert client.native9.get()
        state.calls.append((operation, payload))
        doc = payload.get("config", config)
        if operation == "capabilities":
            return {"canonical_config": doc, "strategy": {}, "simulation_modes": [{"key":"pb9_engine"}]}
        if operation == "snapshot":
            return {"config": doc, "ok": True, "messages": []}
        return {"ok": True}

    def session():
        """Give each simulated login a different session token."""
        return SessionToken(token=state.owner, user_id="user", created_at=1, expires_at=time.time()+600)

    monkeypatch.setattr(client, "_call_helper", helper)
    app.dependency_overrides[require_auth] = session
    with TestClient(app, root_path="/team") as http:
        state.http = http
        state.base = "/team/api/strategy-explorer-v9"
        yield state


def test_native_route_and_handoff_isolation(explorer, config):
    """Use PB9 for every native action, isolating credentials, baselines and progress."""
    http, base = explorer.http, explorer.base
    page = http.get(base + "/main_page")
    assert page.status_code == 200 and "/team/api/strategy-explorer-v9" in page.text
    assert "/team/app/" in page.text and "%%API_BASE%%" not in page.text
    assert http.get(base + "/session").json()["page"]["strategy_label"] == "PB9"
    baseline = copy.deepcopy(config)
    baseline["bot"]["long"]["enabled"] = False
    draft = http.post(base+"/draft", json={"config":config, "compare_config":baseline}).json()["draft_id"]
    assert http.get(base.replace("-v9", "-v8")+"/draft/"+draft).status_code == 404
    session = http.get(base + "/session", params={"draft_id":draft})
    assert session.headers["cache-control"] == "no-store"
    assert session.json()["handoff"] == {"compare_available":True, "provenance_available":False}
    for path, operation in (("markets","markets"), ("snapshot","snapshot"), ("simulate","replay"),
                            ("movie/frames","movie"), ("compare","compare")):
        response = http.post(base+"/"+path, json={"draft_id":draft, "progress_id":operation})
        assert response.status_code == 200, response.text
        assert explorer.calls[-1][0] == operation
        assert explorer.calls[-1][1]["config"] == config
    assert explorer.calls[-1][1]["compare_config"] == baseline
    assert http.get(base+"/compare/progress/compare").json()["done"] is True
    explorer.owner = "two"
    assert http.get(base+"/draft/"+draft).status_code == 404
    assert http.get(base+"/compare/progress/compare").json()["ok"] is False
    assert not client.native9.get()


def test_pb9_stored_result_provenance(explorer, config):
    """Use managed PB9 roots, UTC fills and opaque result references only."""
    http, base = explorer.http, explorer.base
    result = explorer.root / "results" / "fixture"
    result.mkdir(parents=True)
    (result/"dataset.json").write_text('{"exchange":"bybit","coins":["BTC","ETH"]}')
    (result/"fills.csv").write_text("coin,timestamp\nETH,2026-02-03T02:12:00Z\n")
    draft = http.post(base+"/draft", json={"config":config,"result_path":"fixture"}).json()["draft_id"]
    response = http.get(base+"/session", params={"draft_id":draft})
    assert response.json()["handoff"]["provenance_available"]
    assert str(result) not in response.text
    assert explorer.calls[-1][1]["options"] == dict(coin="ETH",exchange="bybit",start_date="2026-02-03",start_time="02:12")
    assert http.post(base+"/compare", json={"draft_id":draft}).status_code == 200
    assert explorer.calls[-1][1]["result_path"] == str(result)
    assert http.post(base+"/compare", json={"config":config, "result_path":str(result)}).status_code == 400
    assert http.post(base+"/draft", json={"config":config, "result_path":"../outside"}).status_code in (404,422)
    assert http.post(base+"/draft", json={"config":config, "override_configs":{"BTC.json":{}}}).status_code == 422


def test_native_sparse_selection_and_inline_overrides(config):
    """Compile only a private single-market projection, preserving the authored document."""
    modules = dict(native9=native, schema="v9.0.0", prepare_config=lambda doc, **kwargs: doc)
    original = copy.deepcopy(config)
    assert native.markets(config, modules)["coins_by_exchange"] == {"bybit":["ETH","BTC"]}
    restricted, exchange, coin, count = shared._restrict_config(config, {"coin":"BTC","sim_max_candles":999999}, modules)
    assert (exchange, coin, count) == ("bybit","BTC",20000)
    assert restricted["bot"]["long"]["universe"]["approved_coins"] == ["BTC"]
    assert restricted["bot"]["short"]["universe"]["approved_coins"] == []
    assert restricted["coin_overrides"] == original["coin_overrides"]
    assert config == original
    with pytest.raises(native.ExplorerInputError):
        native.market_choice(config, {"coin":"SOL"}, modules)
    config["bot"]["global"]["universe"] = {"approved_coins":"all","ignored_coins":["ETH"]}
    assert native.markets(config, {"catalog":{"bybit":["BTC","ETH"]}})["coins_by_exchange"]["bybit"] == ["BTC"]


@pytest.mark.parametrize("invalid", [{"config_version":"v8.0.0"}, {"live":{"base_config_path":"private.json"}},
                                     {"coin_overrides":{"BTC":{"override_config_path":"BTC.json"}}}])
def test_native_rejects_wrong_generation_and_file_references(config, invalid):
    """No PB8 fallback or external config hydration may bypass the PB9 guard."""
    with pytest.raises(native.ExplorerInputError):
        native.authored({**config, **invalid}, {"schema":"v9.0.0"})


def test_native_ema_and_order_contract():
    """Match both geometric EMA bands and PB9's effective exposure and HSL fields."""
    bot = {side: {"enabled": True, "wallet_exposure_limit_ratio": -1.0, "n_positions": 4,
                  "total_wallet_exposure_limit_ratio": 1.2,
                  "unstuck_ema_span_0_minutes": 20, "unstuck_ema_span_1_minutes": 80}
           for side in shared.SIDES}
    config = {"bot": {side: {"risk": {"hsl": {"enabled": True, "panic_close_order_type": "limit"}}}
                      for side in shared.SIDES}}
    params = native.order_params(bot, config, "BTC")
    assert params["long"]["wallet_exposure_limit_ratio"] == pytest.approx(0.3)
    assert params["long"]["hsl_enabled"] and "enabled" not in params["long"]
    strategy = {"long":{"entry":{"ema_span_0_minutes": 100, "ema_span_1_minutes": 400}}}
    import numpy as np
    data = {"hlcvs": np.array([[[101., 99., 100., 5.]]] * 30)}
    spans = [span for span, _ in shared._ema_bundle(data, params, strategy)["m1"]["close"]]
    assert {20, 40, 80, 100, 200, 400}.issubset(spans)


def test_exact_market_id_is_not_uppercased_or_sent_to_another_venue(config):
    """A qualified PB9 market retains its venue, case and complete symbol."""
    config["backtest"]["exchanges"] = ["binance", "bybit"]
    config["bot"]["global"]["universe"]["approved_coins"] = ["bybit::BTC/USDT:USDT"]
    assert native.market_choice(config, {}, {}) == ("bybit", "bybit::BTC/USDT:USDT")
    with pytest.raises(native.ExplorerInputError):
        native.market_choice(config, {"exchange":"binance"}, {})


def test_native_defaults_and_equivalent_policy(config):
    """Use effective backtest defaults without materializing them in the authored document."""
    config["backtest"] = {}
    defaults = {"exchanges": ["bybit"], "starting_balance": 100000, "start_date": "2021-04-01"}

    def prepare(document, **kwargs):
        """Emulate native inheritance plus private transformation metadata."""
        document["_raw"] = copy.deepcopy(document)
        document["backtest"] = {**defaults, **document["backtest"]}
        document["bot"]["long"].setdefault("risk", {}).setdefault("max_positions", 10)
        return document

    modules = dict(native9=native, label="PB9", schema="v9.0.0", prepare_config=prepare)
    assert shared._markets({"config": config}, modules)["effective_backtest"] == defaults
    restricted, exchange, coin, _ = shared._restrict_config(config, {}, modules)
    assert (exchange, coin) == ("bybit", "ETH")
    assert restricted["backtest"]["start_date"] == defaults["start_date"]
    assert restricted["backtest"]["starting_balance"] == 100000
    assert config["backtest"] == {} and "risk" not in config["bot"]["long"]
    explicit = copy.deepcopy(config)
    explicit["bot"]["long"]["risk"] = {"max_positions": 10}
    with pytest.raises(ValueError, match="runtime-distinct PB9"):
        shared._compare({"config": config, "compare_config": explicit}, modules)
    explicit["bot"]["long"]["risk"]["max_positions"] = 5
    assert shared._comparison_signature(config, modules) != shared._comparison_signature(explicit, modules)


def test_native_null_ignored_clears_only_one_side(config):
    """Omission inherits, approved null inherits and ignored null clears the shared list."""
    config["bot"]["global"]["universe"]["ignored_coins"] = ["BTC"]
    config["bot"]["long"]["universe"] = {"approved_coins": None, "ignored_coins": None}
    config["bot"]["short"]["universe"] = {}
    assert native.approved_by_side(config) == {"long": ["ETH", "BTC"], "short": ["ETH"]}
    config["bot"]["global"]["universe"] = {"approved_coins": "all", "ignored_coins": ["bybit::BTCUSDT"]}
    modules = {"catalog": {"bybit": ["BTC", "ETH"]}, "market_ids": {"bybit": {"bybit::BTCUSDT": "BTC"}}}
    assert native.approved_by_side(config, "bybit", modules) == {"long": ["BTC", "ETH"], "short": ["ETH"]}


@pytest.mark.parametrize("ratio", [0, 1, 1.0, 1.25, 2])
def test_native_decimal_controls_do_not_inherit_integer_steps(config, ratio):
    """The numeric representation of Long cannot force integral steps for Short."""
    config["bot"]["long"]["risk"] = {"max_positions": 10, "total_wallet_exposure_limit_ratio": ratio,
                                    "unstuck": {"ema_distance_fraction": 0}}
    _, fields = native.side_fields(config)
    assert fields["risk.max_positions"]["step"] == 1
    assert "step" not in fields["risk.total_wallet_exposure_limit_ratio"]
    assert "step" not in fields["risk.unstuck.ema_distance_fraction"]


@pytest.mark.parametrize("suffix,quantity", [("_pct", "qty_pct"), ("", "qty_fraction")])
def test_native_trailing_overlays_use_fractional_values(suffix, quantity):
    """Both PB8 and PB9 map their native field names without a percent conversion."""
    visual = {}
    strategy = {side: {"threshold_base" + suffix: 0.025, "retracement_base" + suffix: 0.015}
                for side in ("entry", "close")}
    strategy["close"][quantity] = 0.75
    shared._visual_strategy(visual, strategy)
    for side in ("entry", "close"):
        assert visual[side + "_trailing_threshold_pct"] == 0.025
        assert visual[side + "_trailing_retracement_pct"] == 0.015
    assert visual["close_trailing_qty_pct"] == 0.75


@pytest.mark.parametrize("coin,expected", [("all", ""), ("bybit::BTC/USDT:USDT", "bybit::BTC/USDT:USDT")])
def test_native_editable_recovery(explorer, monkeypatch, config, coin, expected):
    """Keep inherited controls after a recoverable snapshot error without inventing a market."""
    def unavailable(*args, **kwargs):
        """Simulate a calculation failure after successful schema validation."""
        raise client.PB8StrategyExplorerError("No candles")

    config["bot"]["global"]["universe"]["approved_coins"] = [coin]
    if expected:
        config["backtest"]["exchanges"] = ["binance", "bybit"]
    monkeypatch.setattr(client, "snapshot", unavailable)
    strategy = {"effective_backtest": {"starting_balance": 100000}, "param_groups": [{"key": "risk"}]}
    monkeypatch.setattr(client, "capabilities", lambda doc: {"strategy": strategy})
    endpoint = explorer.base + "/snapshot"
    assert explorer.http.post(endpoint, json={"config": config}).status_code == 422
    body = explorer.http.post(endpoint, json={"config": config, "editable_fallback": True}).json()
    assert not body["ok"] and body["market"]["coin"] == expected
    assert body["market"]["exchange"] == "bybit"
    assert body["effective_backtest"]["starting_balance"] == 100000
    assert body["param_groups"] == strategy["param_groups"] and "No candles" in body["messages"][0]["text"]


def test_native_errors_preserve_safe_limits_only():
    """Show bounded diagnostics without echoing invalid user input."""
    msg = "stored fills file exceeds the 64 MiB Strategy Explorer limit"
    assert native.safe_detail(ValueError(msg)) == msg
    assert "YYYY-MM-DD" in native.safe_detail(ValueError("invalid date 'private'; expected YYYY-MM-DD"))
    for message in ["invalid date 'private'", "Compare requires private", "private"]:
        assert "private" not in native.safe_detail(ValueError(message))


def test_catalog_for_inherited_venues_uses_local_mapping(monkeypatch, tmp_path, config):
    """Resolve an 'all' universe without a declared venue, network access or real runtime files."""
    from api import editor_market_data, v9_instances
    from backend.pb9 import pb9_backtest_runtime
    from backend.pb9 import pb9_runtime

    config["backtest"] = {}
    config["bot"]["global"]["universe"] = {"approved_coins": "all", "ignored_coins": ["bybit::ETHUSDT"]}
    paths = {"pb9dir": str(tmp_path), "pb9venv": str(tmp_path / "python")}
    monkeypatch.setattr(client, "PBGDIR", tmp_path)
    monkeypatch.setattr(v9_instances, "_paths", lambda: paths)
    monkeypatch.setattr(pb9_runtime, "inspect_pb9_runtime", lambda *args: {
        **paths, "detected": True, "config_schema": "v9.0.0", "package_version": "fixture"})
    monkeypatch.setattr(pb9_backtest_runtime, "require_runtime_available", lambda root: None)
    monkeypatch.setattr(pb9_backtest_runtime, "launch_environment", lambda python: {})
    monkeypatch.setattr(client, "capabilities", lambda doc: {
        "strategy": {"effective_backtest": {"exchanges": ["bybit"]}}})
    monkeypatch.setattr(client, "acquire_master_runtime_lock", lambda root: SimpleNamespace(release=lambda: None))

    def catalog(root, exchanges):
        """Expose only mappings for the effective venue."""
        assert root == tmp_path and exchanges == ["bybit"]
        return {"catalog": [{"coin": coin, "config_id": "bybit::" + coin + "USDT"} for coin in ["BTC", "ETH"]]}

    def stop_before_process(request):
        """Inspect the fully constructed request without starting a helper."""
        command, cwd, _ = build_command(request)
        assert command[0] == paths["pb9venv"] and cwd == str(tmp_path)
        assert native.approved_by_side(config, "bybit", request)["long"] == ["BTC"]
        raise client.PB8StrategyExplorerError("checked request")

    build_command = client._native9_command
    monkeypatch.setattr(editor_market_data, "exact_market_catalog", catalog)
    monkeypatch.setattr(client, "_native9_command", stop_before_process)
    monkeypatch.setattr(client, "_SHUTTING_DOWN", False)
    token = client.native9.set(True)
    try:
        with pytest.raises(client.PB8StrategyExplorerError, match="checked request"):
            client.markets(config)
    finally:
        client.native9.reset(token)
    assert config["backtest"] == {}
