"""Offline PB9 preset collisions retain create-only writes and exact handoff names."""

import copy
from urllib.parse import parse_qs, unquote, urlparse

import pytest
from browser_driver import expect

from tests.ui.test_archive_result_optimize_browser import _open_archive, backtest
from tests.ui.test_archive_result_tools_browser import _preset_routes


@pytest.mark.parametrize("follow_up", ["create", "queue"])
@pytest.mark.parametrize("name,existing_count", [("refined", 1), ("p" * 64, 2)])
def test_preset_collision_creates_numbered_copy_and_uses_saved_name(backtest, follow_up, name, existing_count):
    """Real archive actions preserve existing bundles and use a suffix within 64 characters."""
    page = _open_archive(backtest)
    _, _, queued, drafts = _preset_routes(backtest, "v9")
    second = name[:62] + "_2"
    existing = {name: {"existing": "original"}}
    if existing_count == 2:
        existing[second] = {"existing": "second"}
    original = copy.deepcopy(existing)
    store = copy.deepcopy(existing)
    writes, reads = [], []

    def save(route):
        """Model exclusive creation; any overwrite or wrong lookup fails the test."""
        url = urlparse(route.request.url)
        candidate = unquote(url.path.rsplit("/", 1)[1])
        if route.request.method == "PUT":
            assert parse_qs(url.query) == {"create_only": ["true"]}
            writes.append(candidate)
            if candidate in store:
                route.fulfill(status=409, json={"detail": f"Config '{candidate}' already exists"})
            else:
                store[candidate] = route.request.post_data_json
                route.fulfill(json={"ok": True})
        else:
            reads.append(candidate)
            route.fulfill(json={"config": store[candidate]})

    page.route("**/api/optimize-v9/configs/**", save)
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-optimize-preset").click()
    page.locator('[data-opb="name"]').fill(name)
    page.locator(f'[data-opb="{follow_up}"]').click()
    actual = name[:62] + ("_3" if existing_count == 2 else "_2")
    if follow_up == "create":
        page.wait_for_url("**/api/optimize-v9/main_page?*")
        assert parse_qs(urlparse(page.url).query)["draft_name"] == [actual]
        assert drafts[0]["config"] == store[actual]
        assert queued == []
    else:
        expect(page.locator('[data-opb="status"]')).to_contain_text("Optimize preset queued: " + actual)
        expect(page.locator('[data-opb="name"]')).to_have_value(actual)
        expect(page.locator('[data-opb="summary"] tr:first-child td')).to_have_text(actual)
        assert page.evaluate("_backtestPresetState.params.preset_name") == actual
        assert queued == [{"name": actual}]
        assert drafts == []
        page.reload()
        expect(page.locator('[data-opb="name"]')).to_have_value(actual)
        assert queued == [{"name": actual}]
    assert writes == ([name, second, actual] if existing_count == 2 else [name, actual])
    assert all(len(candidate) <= 64 for candidate in writes)
    assert reads == [actual]
    assert {key: store[key] for key in original} == original
    assert len(store) == len(original) + 1
    assert backtest.errors == backtest.unexpected == []


@pytest.mark.parametrize("status,detail", [(409, "Runtime policy changed"), (403, "Save denied"), (500, "Storage unavailable")])
def test_preset_collision_retry_does_not_replay_unrelated_save_errors(backtest, status, detail):
    """Only an explicit name-exists rejection permits another create request."""
    page = _open_archive(backtest)
    _, _, queued, drafts = _preset_routes(backtest, "v9")
    writes = []
    page.route("**/api/optimize-v9/configs/**", lambda route: (
        writes.append(route.request.url), route.fulfill(status=status, json={"detail": detail})))
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-optimize-preset").click()
    page.locator('[data-opb="name"]').fill("explicit_name")
    page.locator('[data-opb="queue"]').click()
    expect(page.locator('[data-opb="status"]')).to_contain_text("Create preset failed: " + detail)
    expect(page.locator('[data-opb="queue"]')).to_be_enabled()
    expect(page.locator('[data-opb="name"]')).to_have_value("explicit_name")
    assert len(writes) == 1
    assert queued == drafts == []
    assert backtest.errors == backtest.unexpected == []


def test_preset_collision_search_is_bounded(backtest):
    """Repeated occupied names stop visibly without unbounded writes or queue attempts."""
    page = _open_archive(backtest)
    _, _, queued, drafts = _preset_routes(backtest, "v9")
    attempts = []

    def occupied(route):
        """Reject every exclusive create with the exact attempted name."""
        url = urlparse(route.request.url)
        assert route.request.method == "PUT"
        assert parse_qs(url.query) == {"create_only": ["true"]}
        candidate = unquote(url.path.rsplit("/", 1)[1])
        attempts.append(candidate)
        route.fulfill(status=409, json={"detail": f"Config '{candidate}' already exists"})

    page.route("**/api/optimize-v9/configs/**", occupied)
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-optimize-preset").click()
    page.locator('[data-opb="name"]').fill("occupied")
    page.locator('[data-opb="queue"]').click()
    expect(page.locator('[data-opb="status"]')).to_contain_text("Could not find a free preset name")
    assert len(attempts) == len(set(attempts)) == 20
    assert attempts[0] == "occupied" and attempts[-1] == "occupied_20"
    assert queued == drafts == []
    assert backtest.errors == backtest.unexpected == []


def test_closed_preset_does_not_start_a_copy_after_delayed_collision(backtest):
    """Closing while a create is pending cancels subsequent name attempts and handoffs."""
    page = _open_archive(backtest)
    _, _, queued, drafts = _preset_routes(backtest, "v9")
    pending = []
    page.route("**/api/optimize-v9/configs/**", lambda route: pending.append(route))
    page.locator("#archive-results-table tbody tr[data-path]").click()
    page.locator("#archive-btn-optimize-preset").click()
    page.locator('[data-opb="name"]').fill("closing")
    page.locator('[data-opb="queue"]').click()
    expect(page.locator('[data-opb="status"]')).to_have_text("Saving optimize preset...")
    page.locator('[data-opb="close"]').click()
    assert len(pending) == 1
    pending[0].fulfill(status=409, json={"detail": "Config 'closing' already exists"})
    page.evaluate("() => new Promise(resolve => setTimeout(resolve, 100))")
    assert page.evaluate("currentPanel") == "archive"
    assert len(pending) == 1
    assert queued == drafts == []
    assert backtest.errors == backtest.unexpected == []
