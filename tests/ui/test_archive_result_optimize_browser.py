"""Offline archive-result handoffs through the productive shared Backtest UI."""

import copy
from urllib.parse import parse_qs, urlparse

import pytest
from browser_driver import expect

from tests.ui.test_backtest_v9_browser import backtest


def _open_archive(backtest, version="v9", own=True, count=1):
    """Select real archive rows while all runtime and exchange requests stay mocked."""
    name = "own" if own else "foreign"
    backtest.archives = [{"name": name, "is_own": own, "results": count}]
    backtest.archive_results = [
        {
            "path": f"/archive-fixture/{name}/backtests/archived/combined/result {index}",
            "backtest_version": version,
            "config_name": "archived",
            "result_name": f"result {index}",
            "exchanges": ["bybit"],
            "coins": ["HYPE"],
        }
        for index in range(count)
    ]
    page = backtest.page
    expect(page.locator("#cfg-name")).to_have_value("fixture")
    page.locator('#sidebar-editor button[onclick="closeEditor()"]').click()
    page.locator('#sidebar [data-panel="archive"]').click()
    # Wait for the named row and target its text cell after the panel switch.
    archive = page.locator('#archive-list-container tbody tr[data-name] td:first-child')
    expect(archive).to_have_text(name)
    archive.dblclick()
    expect(page.locator("#archive-results-table tbody tr[data-path]")).to_have_count(count)
    return page


@pytest.mark.parametrize("version", ["v7", "v8", "v9"])
@pytest.mark.parametrize("own", [True, False])
def test_archive_result_optimize_uses_source_generation_and_read_only_archive(backtest, version, own):
    """Mixed archives route untouched configs to their own optimizer, even from PB9."""
    page = _open_archive(backtest, version, own)
    config = copy.deepcopy(backtest.config)
    config["config_version"] = version + ".0.0"
    config["backtest"]["base_dir"] = "backtests/original-config"
    reads, drafts = [], []
    prefix = "/mounted" if version == "v8" and not own else ""
    if prefix:
        page.evaluate("BASE_PREFIX = '/mounted'; API_BASE = '/mounted/api/backtest-v9'")

    def read_config(route):
        """Check the source generation and the encoded selected archive path."""
        query = parse_qs(urlparse(route.request.url).query)
        reads.append(query)
        route.fulfill(json=config)

    def create_draft(route):
        """Record a draft without saving configs, queueing work or altering the archive."""
        drafts.append(route.request.post_data_json)
        route.fulfill(json={"draft_id": "archive-draft"})

    page.route(f"**{prefix}/api/backtest-{version}/results/config?*", read_config)
    page.route(f"**{prefix}/api/backtest-{version}/optimize-draft", create_draft)
    page.route(f"**{prefix}/api/optimize-{version}/main_page?*", lambda route: route.fulfill(
        body="<title>Optimize draft</title>", content_type="text/html"))
    page.locator("#archive-results-table tbody tr[data-path]").click()
    button = page.locator("#archive-btn-optimize-result")
    expect(button).to_be_visible()

    if version == "v9" and own:
        page.locator("#arc-results-filter").fill("archived")
        page.reload()
        expect(page.locator("#archive-results-table tbody tr.selected")).to_have_count(1)
        expect(page.locator("#arc-results-filter")).to_have_value("archived")
        destination = page.url
        page.locator("#pbgui-guide-btn").click()
        expect(page.locator("#pbgui-shared-help-box")).to_be_visible()
        assert page.url == destination
        page.locator("#pbgui-shared-help-close").click()
        for key in ("Home", "End"):
            page.locator("#sidebar-resize").focus()
            page.keyboard.press(key)
            assert page.evaluate("document.getElementById('sidebar').scrollWidth <= document.getElementById('sidebar').clientWidth")
        for width in (600, 1440):
            page.set_viewport_size({"width": width, "height": 1000})
            assert page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")

    button.click()
    page.wait_for_url(f"**/api/optimize-{version}/main_page?*")
    query = parse_qs(urlparse(page.url).query)
    assert urlparse(page.url).path == prefix + f"/api/optimize-{version}/main_page"
    assert query["opt_draft_id"] == ["archive-draft"]
    assert query["draft_name"] == ["original-config" if version == "v7" else "result 0"]
    assert reads == [{"path": [backtest.archive_results[0]["path"]]}]
    assert drafts == [{"config": config}]
    assert backtest.saved == backtest.queued == backtest.archived == backtest.archive_queued == []
    assert backtest.errors == backtest.unexpected == []


def test_archive_result_optimize_requires_one_selection_and_hides_on_settings(backtest):
    """Empty/multiple selections never create a draft; Optimize Settings retains its own action."""
    page = _open_archive(backtest, count=2)
    calls = []
    page.route("**/api/backtest-v9/optimize-draft", lambda route: (
        calls.append(route.request.post_data_json), route.fulfill(json={"draft_id": "unexpected"})))
    button = page.locator("#archive-btn-optimize-result")
    button.click()
    expect(page.locator("#toast")).to_contain_text("Select exactly 1 result")
    page.locator("#arc-btn-select-all").click()
    expect(page.locator("#archive-results-table tbody tr.selected")).to_have_count(2)
    button.click()
    expect(page.locator("#toast")).to_contain_text("Select exactly 1 result")
    page.locator("#arc-tab-optimize").click()
    expect(button).not_to_be_visible()
    assert calls == []
    assert backtest.errors == backtest.unexpected == []


@pytest.mark.parametrize("failure", ["config", "draft", "missing_id"])
def test_archive_result_optimize_reports_failure_without_navigation(backtest, failure):
    """Read/draft failures and malformed receipts leave the selected archive intact."""
    page = _open_archive(backtest)
    destination = page.url
    calls = []
    page.route("**/api/backtest-v9/results/config?*", lambda route: route.fulfill(
        status=403 if failure == "config" else 200,
        json={"detail": "Read denied"} if failure == "config" else backtest.config))

    def draft(route):
        """Make the backend outcome explicit without invoking a real API."""
        calls.append(route.request.post_data_json)
        route.fulfill(status=422 if failure == "draft" else 200,
                      json={"detail": "Draft rejected"} if failure == "draft" else {})

    page.route("**/api/backtest-v9/optimize-draft", draft)
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-optimize-result").click()
    expected = {"config": "Read denied", "draft": "Draft rejected", "missing_id": "no draft ID"}[failure]
    expect(page.locator("#toast")).to_contain_text(expected)
    assert page.url == destination
    assert len(calls) == (0 if failure == "config" else 1)
    expect(page.locator("#archive-results-table tbody tr.selected")).to_have_count(1)
    assert backtest.errors == backtest.unexpected == []
