"""Offline coverage for archived balance calculations and preset refinement."""

import copy
import json
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from browser_driver import expect, sync_browser

from tests.ui.test_archive_result_optimize_browser import _open_archive, backtest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("version", ["v7", "v8", "v9"])
@pytest.mark.parametrize("own", [True, False])
def test_archive_calc_balance_uses_source_config_without_saving(backtest, version, own):
    """Archive reads use their generation; PB9 inheritance is projected for analysis only."""
    page = _open_archive(backtest, version, own)
    config = copy.deepcopy(backtest.config)
    config["config_version"] = version + ".0.0"
    config["bot"]["global"]["risk"] = {"max_positions": 3, "total_wallet_exposure_limit_ratio": 2}
    config["bot"]["global"]["universe"]["approved_coins"] = ["HYPE"]
    original = copy.deepcopy(config)
    reads = []

    def read(route):
        """Return only the selected source config through the expected generation."""
        reads.append(parse_qs(urlparse(route.request.url).query))
        route.fulfill(json=config)

    page.route(f"**/api/backtest-{version}/results/config?*", read)
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-calc-balance").click()
    expect(page.locator("#bcalc-res")).to_contain_text("123.00")
    expect(page.locator("#bcalc-exch")).to_have_value("bybit")
    assert reads == [{"path": [backtest.archive_results[0]["path"]]}]
    payload = backtest.balance_requests[-1]
    assert payload["exchange"] == "bybit"
    if version == "v9":
        assert payload["config"]["bot"]["long"]["risk"] == {"n_positions": 3, "total_wallet_exposure_limit": 2}
        assert payload["config"]["live"]["approved_coins"]["long"] == ["HYPE"]
        assert "config_version" not in payload["config"]
    else:
        assert payload["config"] == config
    assert config == original
    page.locator("#modal-btn-0").click()
    expect(page.locator("#archive-results-table tbody tr.selected")).to_have_count(1)
    assert backtest.saved == backtest.queued == backtest.archived == []
    assert backtest.errors == backtest.unexpected == []


def _preset_routes(backtest, version):
    """Mock native preview/save/queue/draft boundaries without touching real archives."""
    config = copy.deepcopy(backtest.config)
    config["config_version"] = version + ".0.0"
    builds, saved, queued, drafts = [], [], [], []

    def preview(route):
        """Keep result identity and preview parameters visible to the assertions."""
        body = route.request.post_data_json
        builds.append(body)
        route.fulfill(json={"ok": True, "preset_name": body["preset"]["preset_name"],
                            "preset_config": config, "scoring": [], "limits": [], "bounds_preview_rows": []})

    def save(route):
        """Support the existing create-and-read flow using fixture memory only."""
        if route.request.method == "PUT":
            if version == "v9":
                assert parse_qs(urlparse(route.request.url).query) == {"create_only": ["true"]}
            saved.append(route.request.post_data_json)
            route.fulfill(json={"ok": True})
        else:
            route.fulfill(json={"config": saved[-1]})

    page = backtest.page
    page.route(f"**/api/backtest-{version}/results/optimize-preset/build", preview)
    page.route(f"**/api/optimize-{version}/configs/**", save)
    page.route(f"**/api/optimize-{version}/queue", lambda route: (
        queued.append(route.request.post_data_json), route.fulfill(json={"filename": "fixture"})))
    page.route(f"**/api/backtest-{version}/optimize-draft", lambda route: (
        drafts.append(route.request.post_data_json), route.fulfill(json={"draft_id": "archive-refined"})))
    page.route(f"**/api/optimize-{version}/main_page?*", lambda route: route.fulfill(
        content_type="text/html", body="<title>Refined Optimize</title>"))
    return builds, saved, queued, drafts


@pytest.mark.parametrize("version", ["v7", "v8", "v9"])
@pytest.mark.parametrize("follow_up", ["create", "queue"])
def test_archive_refine_routes_preview_save_and_follow_up_to_source_version(backtest, version, follow_up):
    """Foreign result refinement creates local presets in the source generation only."""
    page = _open_archive(backtest, version, own=False)
    builds, saved, queued, drafts = _preset_routes(backtest, version)
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-optimize-preset").click()
    expect(page.locator(".opb-title")).to_have_text(f"Create PB{version[1:]} Optimize Preset")
    page.locator('[data-opb="name"]').fill("archive_refined")
    page.locator('[data-opb="only-near"]').uncheck()
    page.locator(f'[data-opb="{follow_up}"]').click()
    if follow_up == "create":
        page.wait_for_url(f"**/api/optimize-{version}/main_page?*")
        assert parse_qs(urlparse(page.url).query)["opt_draft_id"] == ["archive-refined"]
        assert drafts[0]["config"] == saved[0]
        assert queued == []
    else:
        expect(page.locator('[data-opb="status"]')).to_contain_text("Optimize preset queued")
        assert queued == [{"name": "archive_refined"}]
        assert drafts == []
        page.locator('[data-opb="close"]').click()
        expect(page.locator("#archive-results-table tbody tr.selected")).to_have_count(1)
        assert page.evaluate("selectedArchiveName") == "foreign"
    assert len(saved) == 1
    assert builds and all(body["result_path"] == backtest.archive_results[0]["path"] for body in builds)
    assert backtest.archived == backtest.archive_queued == []
    assert backtest.errors == backtest.unexpected == []


def test_archive_refine_restores_source_parameters_and_returns_to_filtered_archive(backtest):
    """Reload and both close controls preserve the source archive, filters and selection."""
    page = _open_archive(backtest)
    _preset_routes(backtest, "v9")
    page.locator("#arc-results-filter").fill("archived")
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-optimize-preset").click()
    page.locator('[data-opb="name"]').fill("restored_archive_refine")
    page.locator('[data-opb="bounds-window"]').fill("25")
    page.locator('[data-opb="only-near"]').uncheck()
    page.reload()
    expect(page.locator('[data-opb="name"]')).to_have_value("restored_archive_refine")
    expect(page.locator('[data-opb="bounds-window"]')).to_have_value("25")
    assert not page.locator('[data-opb="only-near"]').is_checked()
    assert page.evaluate("document.querySelector('#sidebar [data-panel=archive]').classList.contains('active')")
    expect(page.locator("#btn-close-optimize-preset")).to_have_text("Back to Archive")
    page.locator("#btn-close-optimize-preset").click()
    expect(page.locator("#arc-results-filter")).to_have_value("archived")
    expect(page.locator("#archive-results-table tbody tr.selected")).to_have_count(1)
    assert page.evaluate("currentPanel") == "archive"
    assert backtest.errors == backtest.unexpected == []


@pytest.mark.parametrize("action", ["calc-balance", "optimize-preset"])
def test_archive_tools_require_exactly_one_result_and_hide_in_settings(backtest, action):
    """Selection guards and content tabs prevent accidental operations on another context."""
    page = _open_archive(backtest, count=2)
    button = page.locator("#archive-btn-" + action)
    button.click()
    expect(page.locator("#toast")).to_contain_text("Select exactly 1 result")
    page.locator("#arc-btn-select-all").click()
    button.click()
    expect(page.locator("#archive-results-table tbody tr.selected")).to_have_count(2)
    assert page.evaluate("currentPanel") == "archive"
    assert backtest.balance_requests == []
    page.locator("#arc-tab-optimize").click()
    expect(button).not_to_be_visible()
    assert backtest.errors == backtest.unexpected == []


@pytest.mark.parametrize("action", ["calc-balance", "optimize-preset"])
def test_archive_tools_keep_errors_visible_without_saving(backtest, action):
    """Denied source reads/previews leave the source archive untouched and recoverable."""
    page = _open_archive(backtest)
    endpoint = "config?*" if action == "calc-balance" else "optimize-preset/build"
    page.route("**/api/backtest-v9/results/" + endpoint, lambda route: route.fulfill(
        status=403, json={"detail": "Source denied"}))
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-" + action).click()
    target = "#toast" if action == "calc-balance" else '[data-opb="status"]'
    expect(page.locator(target)).to_contain_text("Source denied")
    if action == "optimize-preset":
        page.locator('[data-opb="close"]').click()
    expect(page.locator("#archive-results-table tbody tr.selected")).to_have_count(1)
    assert backtest.saved == backtest.queued == backtest.archived == []
    assert backtest.errors == backtest.unexpected == []


def test_native_balance_projection_on_pb8_page_reads_pb9_metadata_only():
    """The native balance helper never requests PB8 metadata for an archived PB9 config."""
    metadata = json.loads((ROOT / "tests/fixtures/pb9_run_metadata.json").read_text())
    config = copy.deepcopy(metadata["template"])
    config["bot"]["long"] = {"enabled": True}
    config["bot"]["global"]["risk"] = {"max_positions": 3, "total_wallet_exposure_limit_ratio": 2}
    calls = []
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page()
        page.route("http://balance.test/start", lambda route: route.fulfill(
            content_type="text/html", body="<title>Isolated balance helper</title>"))
        page.route("**/mount/api/backtest-v9/editor/metadata", lambda route: (
            calls.append(route.request.url), route.fulfill(json=metadata)))
        page.goto("http://balance.test/start")
        page.add_script_tag(path=ROOT / "frontend/js/editor_shared.js")
        page.evaluate("""() => {
            window.API_BASE = '/mount/api/backtest-v8';
            window.backtestApiBase = version => '/mount/api/backtest-' + version;
            window.apiFetchFrom = (base, path) => fetch(base + path).then(response => response.json());
            window.apiFetch = () => { throw new Error('Wrong-generation metadata requested'); };
        }""")
        page.add_script_tag(path=ROOT / "frontend/js/backtest_v9_editor.js")
        projected = page.evaluate("config => PBGuiBacktestV9.balanceConfig(config)", config)
        assert projected["bot"]["long"]["risk"] == {"n_positions": 3, "total_wallet_exposure_limit": 2}
        assert calls == ["http://balance.test/mount/api/backtest-v9/editor/metadata"]
        browser.close()
