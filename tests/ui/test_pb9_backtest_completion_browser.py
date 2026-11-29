"""Offline browser coverage for native presets, archive settings and handoff guards."""
import copy
import json
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from browser_driver import sync_browser, expect

from tests.ui.test_backtest_v9_browser import backtest, _comparison_fixture
from tests.ui.test_backtest_v8_frontend_logic import _extract_function

ROOT = Path(__file__).resolve().parents[2]


def test_native_backtest_entry_uses_real_top_menu(backtest):
    """The productive PBv9 menu opens the shared native Backtest destination."""
    page = backtest.page
    expect(page.locator('#cfg-name')).to_have_value('fixture')
    page.goto('http://backtest9.test/api/v9/main_page')
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_backtest"]').click()
    page.wait_for_url('**/api/backtest-v9/main_page*')
    assert urlparse(page.url).path == '/api/backtest-v9/main_page'
    assert page.evaluate('PBGUI_NAV_CONFIG.current') == 'v9_backtest'
    assert backtest.errors == backtest.unexpected == []


def test_native_result_preset_restores_inputs_and_opens_native_optimizer(backtest):
    """The productive result action survives reload and saves only a native seed draft."""
    page, _, _, result = _comparison_fixture(backtest, linked=False)
    requests, saved = [], []
    config = copy.deepcopy(backtest.config)
    config.update(logging={'level': 1}, monitor={'enabled': False})

    def preview(route):
        """Return deterministic native previews without native jobs or filesystem writes."""
        body = route.request.post_data_json
        requests.append(body)
        route.fulfill(json={'ok': True, 'preset_name': body['preset']['preset_name'],
                            'preset_config': config, 'scoring': [], 'limits': [], 'bounds_preview_rows': []})

    def optimize(route):
        """Record the owned create-only save and its subsequent read."""
        if route.request.method == 'PUT':
            assert parse_qs(urlparse(route.request.url).query) == {'create_only': ['true']}
            saved.append(route.request.post_data_json)
            route.fulfill(json={'ok': True})
        else:
            route.fulfill(json={'config': saved[-1]})

    drafts = []
    page.route('**/api/backtest-v9/results/optimize-preset/build', preview)
    page.route('**/api/optimize-v9/configs/**', optimize)
    page.route('**/api/backtest-v9/optimize-draft', lambda route: (
        drafts.append(route.request.post_data_json), route.fulfill(json={'draft_id': 'native-preset'})))
    page.route('**/api/optimize-v9/main_page?*', lambda route: route.fulfill(body='<title>PB9 Optimize</title>', content_type='text/html'))
    page.locator('#results-list tr[data-path="' + result['path'] + '"]').click()
    action = page.locator('#ctx-results button[onclick="optimizePresetFromResult()"]')
    expect(action).to_be_visible()
    action.click()
    expect(page.locator('.opb-title')).to_have_text('Create PB9 Optimize Preset')
    page.locator('[data-opb="name"]').fill('native_refinement')
    page.locator('[data-opb="direction"]').select_option('Safer (lower drawdowns)')
    page.locator('[data-opb="only-near"]').uncheck()
    page.locator('[data-opb="bounds-window"]').fill('25')
    page.reload()
    expect(page.locator('[data-opb="name"]')).to_have_value('native_refinement')
    expect(page.locator('[data-opb="direction"]')).to_have_value('Safer (lower drawdowns)')
    expect(page.locator('[data-opb="bounds-window"]')).to_have_value('25')
    assert not page.locator('[data-opb="only-near"]').is_checked()
    destination = page.url
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-box')).to_be_visible()
    assert page.url == destination
    page.locator('#pbgui-shared-help-close').click()
    for key in ('Home', 'End'):
        page.locator('#sidebar-resize').focus()
        page.keyboard.press(key)
        assert page.evaluate('document.documentElement.scrollWidth <= document.documentElement.clientWidth')
    page.locator('[data-opb="create"]').click()
    page.wait_for_url('**/api/optimize-v9/main_page?*')
    assert len(saved) == len(drafts) == 1
    assert saved[0]['config_version'] == drafts[0]['config']['config_version'] == 'v9.0.0'
    assert drafts[0]['config']['logging'] == config['logging']
    assert drafts[0]['config']['monitor'] == config['monitor']
    assert requests[-1]['result_path'] == result['path']
    assert not backtest.queued
    assert backtest.errors == backtest.unexpected == []


def test_native_archive_optimize_settings_preserve_selection_and_open_v9(backtest):
    """Archive Settings uses native filtering, shared view/import and restored navigation."""
    page = backtest.page
    backtest.archives = [{'name': 'own', 'is_own': True, 'results': 0}]
    item = {'path': '/archive/optimize/v9/native.json', 'name': 'native', 'optimize_version': 'v9',
            'config_version': 'v9.0.0', 'modified': '2026-11-29T00:00:00Z'}
    imports, reads = [], []

    def settings(route):
        """Honor the endpoint's native generation filter and record reads."""
        assert parse_qs(urlparse(route.request.url).query) == {'version': ['v9']}
        reads.append(route.request.url)
        route.fulfill(json={'configs': [item]})

    page.route('**/archives/own/optimize-configs?*', settings)
    page.route('**/archives/own/optimize-configs/config?*', lambda route: route.fulfill(json=backtest.config))
    page.route('**/archives/own/optimize-configs/import', lambda route: (
        imports.append(route.request.post_data_json), route.fulfill(json={'name': 'native_copy', 'optimize_version': 'v9'})))
    page.route('**/api/optimize-v9/main_page?*', lambda route: route.fulfill(body='<title>Native Optimize</title>', content_type='text/html'))
    expect(page.locator('#cfg-name')).to_have_value('fixture')
    page.locator('#sidebar-editor button[onclick="closeEditor()"]').click()
    page.locator('#sidebar [data-panel="archive"]').click()
    page.locator('#archive-list-container tbody tr').dblclick()
    page.locator('#arc-tab-optimize').click()
    row = page.locator('#archive-results-table tbody tr')
    expect(row).to_have_count(1)
    row.click()
    page.locator('#arc-results-filter').fill('native')
    expect(page.locator('#archive-results-table tbody tr.selected')).to_have_count(1)
    page.evaluate('viewArchive(selectedArchiveName)')
    expect(page.locator('#archive-results-table tbody tr.selected')).to_have_count(1)
    page.reload()
    expect(page.locator('#arc-results-filter')).to_have_value('native')
    expect(page.locator('#archive-results-table tbody tr.selected')).to_have_count(1)
    assert page.evaluate('archiveResultsMode') == 'optimize'
    page.locator('#archive-btn-opt-view').click()
    expect(page.locator('#archive-opt-json')).to_contain_text('v9.0.0')
    page.locator('#modal-btn-0').click()
    page.locator('#archive-btn-opt-open').click()
    page.wait_for_url('**/api/optimize-v9/main_page?open_config=native_copy')
    assert imports == [{'path': item['path'], 'name': 'native', 'collision': 'error', 'optimize_version': 'v9'}]
    assert len(reads) >= 3
    assert backtest.errors == backtest.unexpected == []


def test_native_archive_rejects_late_response_from_previous_archive(backtest):
    """An older archive request cannot overwrite the user's newer archive or selection."""
    page, pending = backtest.page, []

    def respond(route):
        """Hold one old result response while the newer archive completes."""
        if '/old/results' in route.request.url:
            pending.append(route)
        elif '/results' in route.request.url:
            route.fulfill(json={'results': [{'path': '/new/result', 'config_name': 'new', 'backtest_version': 'v9'}]})
        elif '/optimize-configs' in route.request.url:
            route.fulfill(json={'configs': []})
        else:
            route.fulfill(json={'schedules': []})

    page.route('**/archives/old/**', respond)
    page.route('**/archives/new/**', respond)
    expect(page.locator('#cfg-name')).to_have_value('fixture')
    page.evaluate("void viewArchive('old')")
    page.wait_for_function('selectedArchiveName === "old"')
    page.evaluate("viewArchive('new')")
    assert len(pending) == 1
    pending[0].fulfill(json={'results': [{'path': '/old/result', 'config_name': 'old'}]})
    page.wait_for_function('archiveResults.length === 1 && archiveResults[0].config_name === "new"')
    assert page.evaluate('selectedArchiveName') == 'new'
    assert backtest.errors == backtest.unexpected == []


def test_native_archive_reports_removed_selection_and_removed_archive(backtest):
    """Missing destinations are explained while returning to the nearest valid archive context."""
    page = backtest.page
    backtest.archives = [{'name': 'own', 'is_own': True, 'results': 0}]
    rows = [{'path': '/archive/optimize/native.json', 'name': 'native', 'optimize_version': 'v9'}]

    def settings(route):
        """Publish a changing synthetic archive inventory."""
        route.fulfill(json={'configs': rows})

    page.route('**/archives/own/optimize-configs?*', settings)
    expect(page.locator('#cfg-name')).to_have_value('fixture')
    page.locator('#sidebar-editor button[onclick="closeEditor()"]').click()
    page.locator('#sidebar [data-panel="archive"]').click()
    page.locator('#archive-list-container tbody tr').dblclick()
    page.locator('#arc-tab-optimize').click()
    page.locator('#archive-results-table tbody tr').click()
    rows.clear()
    page.evaluate('viewArchive(selectedArchiveName)')
    assert page.evaluate('_archiveFilterState.optimizeSelected') == []
    expect(page.locator('body')).to_contain_text('A selected Optimize config is no longer available')
    page.route('**/archives/own/results?*', lambda route: route.fulfill(status=404, json={'detail': 'Archive removed'}))
    page.evaluate('viewArchive(selectedArchiveName)')
    assert page.evaluate('selectedArchiveName') == ''
    assert page.evaluate('currentPanel') == 'archive'
    expect(page.locator('#archive-list-view')).to_be_visible()
    expect(page.locator('body')).to_contain_text('This archive is no longer available.')
    assert backtest.errors == backtest.unexpected == []


def test_programmatic_pb9_strategy_handoff_is_rejected_before_any_fetch():
    """Both the dormant handler and URL helper reject native configs even without UI gates."""
    source = (ROOT / 'frontend/v7_pareto_explorer.html').read_text()
    code = '\n'.join(_extract_function(source, name) for name in
                     ('optimizeVersion', 'strategyExplorerApiBase', 'openSelectedStrategyExplorer'))
    html = '<script>var state={optimizeVersion:"v9"};var calls=[],messages=[];' \
           'function normalizeExplorerVersion(v){return v;}function pushMessage(t,m){messages.push(m);}' \
           'function fetch(){calls.push(arguments);throw Error("must not fetch");}' + code + \
           'openSelectedStrategyExplorer();var rejected=false;try{strategyExplorerApiBase();}catch(e){rejected=true;}</script>'
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page()
            page.set_content(html)
            assert page.evaluate('calls.length') == 0
            assert page.evaluate('rejected') is True
            assert page.evaluate('messages') == ['Strategy Explorer is not available for PB9.']
        finally:
            browser.close()


def test_programmatic_backtest_strategy_handoff_rejects_pb9(backtest):
    """Native Backtest selections cannot bypass the unavailable Explorer action either."""
    page, _, _, result = _comparison_fixture(backtest, linked=False)
    requests = []
    page.on('request', lambda request: requests.append(request.url))
    page.locator('#results-list tr[data-path="' + result['path'] + '"]').click()
    page.evaluate('strategyExplorerFromResult()')
    assert page.evaluate('''() => {try {strategyExplorerApiBase('v9');return false;}
        catch(error){return error.message === 'Strategy Explorer is not available for PB9.';}}''')
    assert not any('/api/strategy-explorer' in url for url in requests)
    assert backtest.errors == backtest.unexpected == []


@pytest.mark.parametrize('version', ['v7', 'v8', 'v9'])
def test_shared_preset_actions_keep_generation_and_mount_prefix(version):
    """Save, Queue and native draft handoffs use the requested generation on every mount."""
    source = (ROOT / 'frontend/js/optimize_preset_builder.js').read_text()
    requests = []
    config = {'config_version': version + '.0.0', 'bot': {}, 'backtest': {},
              'logging': {'level': 1}, 'monitor': {'enabled': False}}

    def respond(route):
        """Serve the local module and record synthetic persistence/queue/draft requests."""
        path = urlparse(route.request.url).path
        if path.endswith('/start'):
            route.fulfill(body='<script>window.PBGUI_BASE_PREFIX="/mount";</script><script>' + source + '</script>', content_type='text/html')
        else:
            requests.append((route.request.method, route.request.url, route.request.post_data_json if route.request.method != 'GET' else None))
            route.fulfill(json={'config': config, 'draft_id': 'seed', 'filename': 'fixture'})

    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page()
            page.route('**/*', respond)
            page.goto('http://preset.test/start')
            page.evaluate('''async ({version, config}) => {
                var builder=window.PBGuiOptimizePresetBuilder;
                await builder.saveOptimizePresetConfig('fixture', config, version);
                await builder.queueOptimizePreset('fixture', version);
                await builder.openOptimizeSeedDraft(config, 'fixture', version);
            }''', {'version': version, 'config': config})
            page.wait_for_url('**/mount/api/optimize-' + version + '/main_page?*')
            posts = [item for item in requests if item[0] in {'POST', 'PUT'}]
            assert len(posts) == 3
            assert all('/mount/api/' in url and ('-' + version + '/') in url for _, url, _ in posts)
            assert parse_qs(urlparse(posts[0][1]).query) == ({'create_only': ['true']} if version == 'v9' else {})
            assert posts[-1][2]['config']['config_version'] == config['config_version']
            assert posts[-1][2]['config']['logging'] == config['logging']
            assert posts[-1][2]['config']['monitor'] == config['monitor']
        finally:
            browser.close()


def test_closed_or_changed_preset_ignores_old_preview_and_cannot_save_twice():
    """Typing invalidates old previews, and closing before construction finishes prevents saves."""
    source = (ROOT / 'frontend/js/optimize_preset_builder.js').read_text()
    html = '<div id="preset"></div><script>' + source + '''
      window.pending=[];window.saved=0;window.messages=[];
      window.PBGuiOptimizePresetBuilder.open({mount:'preset',version:'v9',defaultName:'original',
        buildPreset:body=>new Promise(resolve=>pending.push({body,resolve})),
        saveConfig:()=>{saved++;return Promise.resolve({});},notify:message=>messages.push(message)});
      </script>'''
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page()
            page.set_content(html)
            page.wait_for_function('pending.length === 1')
            page.locator('[data-opb="name"]').fill('newer')
            page.evaluate("pending[0].resolve({ok:true,preset_name:'original',scoring:[],limits:[],bounds_preview_rows:[]})")
            expect(page.locator('[data-opb="name"]')).to_have_value('newer')
            page.evaluate('''() => {
              var button=document.querySelector('[data-opb="create"]');
              button.dispatchEvent(new MouseEvent('click'));button.dispatchEvent(new MouseEvent('click'));
            }''')
            page.wait_for_function('pending.some(item=>item.body.include_config)')
            assert page.evaluate('pending.filter(item=>item.body.include_config).length') == 1
            page.locator('[data-opb="close"]').click()
            page.evaluate("pending.forEach(item=>item.resolve({ok:true,preset_name:'newer',preset_config:{},scoring:[],limits:[],bounds_preview_rows:[]}))")
            assert page.evaluate('saved') == 0
            assert page.evaluate('messages') == []
            expect(page.locator('#opb-inline-root')).to_have_count(0)
        finally:
            browser.close()


def test_native_preview_automatically_recovers_from_busy_helper_capacity():
    """Transient native admission failures retry the current preview without user refresh."""
    source = (ROOT / 'frontend/js/optimize_preset_builder.js').read_text()
    html = '<div id="preset"></div><script>' + source + '''
      window.calls=0;
      window.PBGuiOptimizePresetBuilder.open({mount:'preset',version:'v9',defaultName:'capacity',
        buildPreset:()=>{calls++;if(calls<3){var error=Error('Native helpers busy');error.status=503;error.code='pb9_busy';
          return Promise.reject(error);}return Promise.resolve({ok:true,preset_name:'capacity',
          scoring:[],limits:[],bounds_preview_rows:[]});}});
      </script>'''
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page()
            page.set_content(html)
            page.wait_for_function('calls === 3', timeout=7000)
            expect(page.locator('[data-opb="status"]')).to_have_text('')
            expect(page.locator('[data-opb="name"]')).to_have_value('capacity')
        finally:
            browser.close()
