"""PB8 Optimize -> PB9 migration uses the shared review dialog and opens a PB9 Optimize draft."""

from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from browser_driver import sync_browser

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize('kind,attribute,source', [
    ('config', 'data-config-name="saved_opt"', 'saved_opt'),
    ('pareto', 'data-path="/pb8/optimize_results/run/pareto/a.json"', '/pb8/optimize_results/run/pareto/a.json'),
])
def test_optimize_migration_reviews_and_opens_pb9_optimize_draft(kind, attribute, source):
    """The reviewed proposal is accepted only after confirmation and opens PB9 Optimize."""
    html = ('<!doctype html><button data-migrate-pb9-optimize="' + kind + '" ' + attribute + '>V9</button>'
            '<script>window.toasts=[];window.toast=(m,t)=>window.toasts.push([m,t]);'
            'window.dialogs=[];window.PBGuiDialogs={confirm:async o=>{window.dialogs.push(o);return true;}};</script>'
            '<script src="/app/js/backtest_v9_migration.js"></script>')
    posts = []

    def serve(route):
        """Serve the production script and isolated migration responses."""
        path = urlsplit(route.request.url).path
        if path.startswith('/app/js/'):
            route.fulfill(body=(ROOT / 'frontend/js' / Path(path).name).read_text(), content_type='text/javascript')
        elif path == '/api/optimize-v9/migrate-v8/preview':
            posts.append(('preview', route.request.post_data_json))
            route.fulfill(json={'status': 'ready', 'review_id': 'r1', 'suggested_name': 'saved_opt_v9',
                                'report': {'changes': [], 'warnings': ['run settings']}})
        elif path == '/api/optimize-v9/migrate-v8/accept':
            posts.append(('accept', route.request.post_data_json))
            route.fulfill(json={'draft_id': 'd1', 'suggested_name': 'saved_opt_v9'})
        elif path == '/api/optimize-v9/main_page':
            route.fulfill(body='<title>PB9 Optimize</title>', content_type='text/html')
        else:
            route.fulfill(body=html, content_type='text/html')

    with sync_browser() as runner:
        browser = runner.chromium.launch(headless=True)
        try:
            page = browser.new_page()
            page.route('**/*', serve)
            page.goto('http://pb8.test/api/optimize-v8/main_page')
            page.locator('[data-migrate-pb9-optimize]').click()
            page.wait_for_url('**/api/optimize-v9/main_page?**')
            assert posts == [('preview', {'source_type': kind, 'source': source}), ('accept', {'review_id': 'r1'})]
            query = parse_qs(urlsplit(page.url).query)
            assert query == {'opt_draft_id': ['d1'], 'draft_name': ['saved_opt_v9']}
            assert urlsplit(page.url).fragment == 'configs'
        finally:
            browser.close()


def test_pb8_optimize_page_offers_v9_migration_only_for_pb8():
    """Only the PB8 page renders the V9 actions; PB7 keeps its V8 conversion."""
    source = (ROOT / 'frontend/v7_optimize.html').read_text()
    assert source.count("optimizeEditorAdapter.isV8 && !optimizeEditorAdapter.isV9 ? '<button class=\"icon-btn\" data-migrate-pb9-optimize=") == 2
    assert '/app/js/backtest_v9_migration.js?v=4' in source


@pytest.mark.parametrize('accept_memory', [False, True])
@pytest.mark.parametrize('restore', [False, True])
def test_realized_loss_memory_uses_explicit_shared_dialogs(accept_memory, restore):
    """No acknowledgement is sent before the user's typed span and explicit decision."""
    html = ('<!doctype html><button data-migrate-pb9-optimize="config" data-config-name="saved">V9</button>'
            '<script>window.toast=()=>{};</script><script src="/app/js/pbgui_dialogs.js"></script>'
            '<script src="/app/js/backtest_v9_migration.js"></script>')
    posts = []

    def serve(route):
        """Serve real shared dialogs, production migration and synthetic API responses."""
        path = urlsplit(route.request.url).path
        if path.startswith('/app/js/'):
            route.fulfill(body=(ROOT / 'frontend/js' / Path(path).name).read_text(), content_type='text/javascript')
        elif path == '/api/optimize-v9/migrate-v8/preview':
            body = route.request.post_data_json
            posts.append(('preview', body))
            if 'migration_options' not in body:
                route.fulfill(json={'status': 'blocked', 'message': 'Choose memory', 'required_decisions': ['realized_loss_memory']})
            else:
                route.fulfill(json={'status': 'ready', 'review_id': 'reviewed', 'report': {'decisions': body['migration_options']}})
        elif path == '/api/optimize-v9/migrate-v8/accept':
            posts.append(('accept', route.request.post_data_json))
            route.fulfill(json={'draft_id': 'draft', 'suggested_name': 'saved_v9'})
        elif path == '/api/optimize-v9/main_page':
            route.fulfill(body='<title>PB9 Optimize</title>', content_type='text/html')
        elif path == '/api/notify_log':
            route.fulfill(json={})
        else:
            route.fulfill(body=html, content_type='text/html')

    with sync_browser() as runner:
        browser = runner.chromium.launch(headless=True)
        try:
            page = browser.new_page()
            page.route('**/*', serve)
            page.goto('http://fixture.test/optimize')
            page.locator('[data-migrate-pb9-optimize]').click()
            page.locator('#pbgui-dialog-input').fill('43200')
            assert len(posts) == 1
            if restore:
                page.reload()
                page.wait_for_function("document.getElementById('pbgui-dialog-input')?.value === '43200'")
            initial_previews = 2 if restore else 1
            assert len(posts) == initial_previews
            page.locator('#pbgui-dialog-accept').click()
            page.wait_for_function("document.getElementById('pbgui-dialog-title').textContent.includes('policy change')")
            assert len(posts) == initial_previews
            if not accept_memory:
                page.locator('#pbgui-dialog-cancel').click()
                page.wait_for_function("!document.getElementById('pbgui-dialog-ovl').classList.contains('visible')")
                assert len(posts) == initial_previews
                page.reload()
                assert len(posts) == initial_previews
                return
            page.locator('#pbgui-dialog-accept').click()
            page.wait_for_function("document.getElementById('pbgui-dialog-title').textContent.includes('migration')")
            assert posts[-1][1]['migration_options'] == {'memory_span_minutes': 43200, 'acknowledge_realized_loss_gate_memory_change': True}
            assert all(kind != 'accept' for kind, _ in posts)
            page.locator('#pbgui-dialog-accept').click()
            page.wait_for_url('**/api/optimize-v9/main_page?**')
            assert posts[-1] == ('accept', {'review_id': 'reviewed'})
        finally:
            browser.close()
