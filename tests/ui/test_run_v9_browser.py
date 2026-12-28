"""PB9 Run uses the production shared editor with isolated browser responses."""
import copy
import json
import mimetypes
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse, parse_qs

import pytest
from browser_driver import sync_browser, expect

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def editor():
    """Intercept every request; never contact PBGui, an exchange or real accounts."""
    metadata = json.loads((ROOT / 'tests/fixtures/pb9_run_metadata.json').read_text())
    config = copy.deepcopy(metadata['template'])
    config['live']['account']['user'] = 'fixture'
    config['pbgui'] = {'runtime': 'pb9', 'version': 0, 'enabled_on': 'disabled', 'note': ''}
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page(viewport={'width': 1440, 'height': 1000})
        page.set_default_timeout(5000)
        state = SimpleNamespace(page=page, config=config, saved=[], errors=[], unexpected=[], metadata=metadata,
                                hold_save=False, pending=[], drafts={})
        page.on('pageerror', lambda error: state.errors.append(str(error)))

        def respond(route):
            """Serve real shared pages/assets and explicit synthetic API responses."""
            url = urlparse(route.request.url)
            path = url.path
            if url.hostname != 'run9.test':
                state.unexpected.append(route.request.url)
                route.abort()
            elif path in ('/api/v9/main_page', '/api/v9/edit_page'):
                filename = 'v7_edit.html' if 'edit' in path else 'v7_run.html'
                source = (ROOT / 'frontend' / filename).read_text()
                for key, value in {'API_BASE': '/api/v9', 'WS_BASE': 'ws://run9.test',
                                    'RUN_VERSION': 'v9', 'VERSION': 'fixture', 'SERIAL': '1',
                                    'MASTER_NAME': 'fixture-host', 'NAV_HASH': 'test', 'BASE_PREFIX': '',
                                    'INSTANCE': parse_qs(url.query).get('name', [''])[0],
                                    'IS_NEW': 'true' if 'new=1' in url.query else 'false',
                                    'DRAFT_ID': parse_qs(url.query).get('draft_id', [''])[0]}.items():
                    source = source.replace('"%%' + key + '%%"', json.dumps(value)).replace('%%' + key + '%%', value)
                source = source.replace('%%RUN_LABEL%%', 'PBv9')
                route.fulfill(content_type='text/html', body=source)
            elif path.startswith('/app/'):
                asset = ROOT / 'frontend' / path.removeprefix('/app/')
                route.fulfill(body=asset.read_bytes() if asset.is_file() else b'',
                              content_type=mimetypes.guess_type(asset)[0] or 'text/plain')
            elif path == '/api/help/index':
                route.fulfill(json=[{'file': '53_pbv9_run', 'title': 'PBv9 Run'}])
            elif path == '/api/help/content':
                language = parse_qs(url.query).get('lang', ['en'])[0].lower()
                directory = 'help_de' if language == 'de' else 'help'
                route.fulfill(json={'content': (ROOT / 'docs' / directory / '53_pbv9_run.md').read_text()})
            elif path == '/api/v9/editor/metadata':
                if getattr(state, 'metadata_error', None):
                    route.fulfill(status=503, json={'detail': state.metadata_error},
                                  headers={'X-PBGUI-Error-Codes': 'runtime_upgrade_required'})
                else:
                    route.fulfill(json={**metadata, 'runtime': {'detected': True}})
            elif path == '/api/v9/instances/new-config':
                route.fulfill(json={'config': copy.deepcopy(state.config), 'param_status': {}, 'override_configs': {}})
            elif path == '/api/v9/draft':
                state.drafts['imported'] = copy.deepcopy(route.request.post_data_json['config'])
                route.fulfill(json={'draft_id': 'imported'})
            elif path.startswith('/api/v9/draft/'):
                route.fulfill(json={'config': copy.deepcopy(state.drafts[path.rsplit('/', 1)[1]]),
                                    'param_status': {}, 'override_configs': {}})
            elif path == '/api/v9/users':
                route.fulfill(json={'users': [{'name': 'fixture', 'exchange': 'bybit'}]})
            elif path == '/api/v9/hosts':
                route.fulfill(json={**getattr(state, 'hosts_payload', {'hosts': ['disabled', 'fixture-host'], 'host_capabilities': {'fixture-host': {'pb9_capable': True, 'target_eligible': True}}}), 'request_id': parse_qs(url.query).get('request_id', [''])[0]})
            elif path.endswith('/log-smart'):
                host = state.config['pbgui']['enabled_on']
                route.fulfill(json={'host': host if host != 'disabled' else 'fixture-host',
                                    'master': 'fixture-host', 'version': str(state.config['pbgui']['version']),
                                    'log': '', 'source': 'current'})
            elif path.endswith('/next-version'):
                route.fulfill(json={'next_version': 1, 'version': 1})
            elif path.endswith('/config') and route.request.method == 'PUT':
                payload = route.request.post_data_json
                state.saved.append(copy.deepcopy(payload))
                if getattr(state, 'reject_move', False):
                    state.reject_move = False
                    state.config['pbgui'].update(enabled_on='disabled', version=2)
                    route.fulfill(status=409, json={'detail': 'PB9 move is waiting for the confirmed stop. The instance is disabled; retry Save.'},
                                  headers={'X-PB9-Saved-Version': '2'})
                    return
                previous_host = state.config['pbgui']['enabled_on']
                previous_version = state.config['pbgui']['version']
                state.config = copy.deepcopy(payload['config'])
                moved = getattr(state, 'simulate_move', False) and previous_host not in ('disabled', state.config['pbgui']['enabled_on'])
                state.config['pbgui']['version'] = previous_version + (2 if moved else 1)
                result = {'ok': True, 'name': 'fixture', 'version': state.config['pbgui']['version'], 'config': state.config}
                if state.hold_save:
                    state.pending.append((route, copy.deepcopy(result)))
                else:
                    route.fulfill(json=result)
            elif path.endswith('/config'):
                if state.saved:
                    route.fulfill(json={'config': state.config, 'param_status': {}, 'override_configs': {}})
                else:
                    route.fulfill(status=404, json={'detail': 'Not found'})
            elif path == '/api/v9/editor/prepare':
                route.fulfill(json={'config': route.request.post_data_json['config'], 'valid': True, 'param_status': {}})
            elif path == '/api/v9/instances':
                route.fulfill(json={'instances': [{'name': 'fixture', 'status': 'disabled', 'version': 1, 'enabled_on': 'disabled', 'note': 'test'}] if state.saved else []})
            elif path.endswith('/symbols') or path.endswith('/coins/status'):
                route.fulfill(json={'symbols': [], 'catalog': [], 'statuses': {}})
            elif path.endswith('/tags'):
                route.fulfill(json={'tags': []})
            elif path.endswith('/stream'):
                route.fulfill(status=204, body='')
            else:
                route.fulfill(json={})

        page.route('**/*', respond)
        page.route_web_socket('**/ws/v9', lambda socket: None)
        page.route_web_socket('**/ws/vps', lambda socket: None)
        page.goto('http://run9.test/api/v9/edit_page?new=1')
        try:
            yield state
        finally:
            browser.close()


def test_native_form_preserves_sparse_sides_on_note_save(editor):
    """A routine GUI edit does not materialize inherited side risk or V8 fields."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    expect(page.locator('[data-config-path="bot.global.risk.max_positions"]')).to_have_count(1)
    page.locator('#f-note').fill('v9 shared editor')
    page.locator('#btn-save').click()
    page.wait_for_function('document.getElementById("f-version").value === "1"')
    assert editor.saved
    config = editor.saved[0]['config']
    assert config['config_version'] == 'v9.0.0'
    assert config['live']['account']['user'] == 'fixture'
    assert config['bot']['long'] == editor.metadata['template']['bot']['long']
    assert 'user' not in config['live']
    assert editor.errors == []
    assert editor.unexpected == []


@pytest.mark.parametrize('detail,expected', [
    ('Update the separate PB9 runtime: PBGui requires the current post-PR #2318 risk layout.',
     'Update the separate PB9 runtime'),
    ('<img src=x onerror=alert(1)> Update PB9', '<img src=x onerror=alert(1)> Update PB9'),
    ({'unexpected': 'object'}, 'PB9 editor metadata: HTTP 503'),
])
def test_metadata_error_displays_actionable_detail_as_plain_text(editor, detail, expected):
    """The shared Run page preserves the API explanation without interpreting HTML."""
    editor.metadata_error = detail
    page = editor.page
    page.reload()
    expect(page.locator('#toast')).to_contain_text(expected)
    assert page.locator('#toast img').count() == 0
    assert editor.saved == []
    assert editor.errors == []
    editor.metadata_error = None
    page.reload()
    expect(page.locator('#f-user')).to_have_value('fixture')


def test_additional_parameters_discover_unregistered_native_fields(editor):
    """New native fields stay editable before PBGui adds a dedicated control."""
    editor.metadata['prototype']['live']['future_default'] = 7.5
    editor.config['live']['future_source'] = {'threshold': 2}
    page = editor.page; page.reload()
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.locator('#exp-v9-advanced > .expander-header').click()
    page.locator('#run-meta-section-additional > .expander-header').click()
    assert page.locator('#run-meta-settings .meta-explicit').count() == 0
    expect(page.locator('[data-config-path="live.future_default"]')).to_have_value('7.5')
    page.locator('[data-config-path="live.future_source.threshold"]').fill('3.25')
    page.locator('#btn-save').click()
    page.wait_for_function('document.getElementById("f-version").value === "1"')
    assert editor.saved[-1]['config']['live']['future_source'] == {'threshold': 3.25}
    assert 'future_default' not in editor.saved[-1]['config']['live']
    assert editor.errors == editor.unexpected == []


def test_current_loss_gate_controls_save_without_legacy_fields(editor):
    """An optional cap stays absent until authored; gate and shared memory roundtrip."""
    page = editor.page
    page.locator('#run-meta-section-portfolio > .expander-header').click()
    gate = page.locator('[data-config-path="bot.portfolio.risk.loss_realization.loss_gate.enabled"]')
    cap = page.locator('[data-config-path="bot.portfolio.risk.loss_realization.loss_gate.max_realized_drawdown_fraction"]')
    memory = page.locator('[data-config-path="bot.portfolio.risk.loss_realization.memory_ema_span_minutes"]')
    assert page.locator('#run-meta-bot .meta-explicit').count() == 1
    expect(page.locator('[data-meta-path="bot.portfolio.risk.loss_realization.loss_gate.max_realized_drawdown_fraction"] .meta-explicit')).to_be_visible()
    gate.check()
    cap.fill('0.15')
    memory.fill('14400')
    page.locator('#btn-save').click()
    page.wait_for_function('document.getElementById("f-version").value === "1"')
    portfolio = editor.saved[-1]['config']['bot']['portfolio']
    assert portfolio['risk']['loss_realization'] == {
        'memory_ema_span_minutes': 14400,
        'loss_gate': {'enabled': True, 'max_realized_drawdown_fraction': .15}}
    assert 'loss_gate' not in portfolio
    assert editor.errors == editor.unexpected == []


def test_v9_run_menu_uses_shared_list_and_add_editor(editor):
    """The actual PBv9 menu opens Run and its Add action returns to the form."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_run"]').click()
    expect(page).to_have_url('http://run9.test/api/v9/main_page')
    page.locator('#add-instance-btn').click()
    expect(page).to_have_url('http://run9.test/api/v9/edit_page?new=1')
    expect(page.locator('[data-config-path="bot.long.enabled"]')).to_have_count(1)
    assert editor.errors == []


def test_newer_typing_survives_delayed_save(editor):
    """A successful response acknowledges its version without replacing later edits."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    editor.hold_save = True
    page.locator('#f-note').fill('saved')
    page.locator('#btn-save').click()
    deadline = time.monotonic() + 5
    while not editor.pending:
        assert time.monotonic() < deadline
        page.wait_for_timeout(20)
    page.locator('#f-note').fill('newer unsaved text')
    route, result = editor.pending.pop()
    route.fulfill(json=result)
    expect(page.locator('#f-version')).to_have_value('1')
    expect(page.locator('#f-note')).to_have_value('newer unsaved text')
    assert editor.saved[0]['config']['pbgui']['note'] == 'saved'
    assert page.evaluate('dirty') is True
    assert '?name=fixture' in page.url
    assert editor.errors == []


def test_automatic_return_update_preserves_edits_and_reload_context(editor):
    """Returning updates a clean form; dirty text and open sections survive checks."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    editor.config['pbgui']['note'] = 'external note'
    editor.config['pbgui']['version'] = 2
    page.evaluate('document.dispatchEvent(new Event("visibilitychange"))')
    expect(page.locator('#f-note')).to_have_value('external note')
    page.locator('#f-note').fill('local draft')
    editor.config['pbgui']['note'] = 'new remote note'
    page.evaluate('document.dispatchEvent(new Event("visibilitychange"))')
    expect(page.locator('#f-note')).to_have_value('local draft')
    section = page.locator('#run-meta-bot .expander').first
    section.locator('.expander-header').click()
    section_id = section.get_attribute('id')
    expected = section.get_attribute('class')
    page.reload()
    expect(page.locator('#f-note')).to_have_value('new remote note')
    expect(page.locator('#' + section_id)).to_have_class(expected)
    assert 'name=fixture' in page.url
    assert editor.errors == []


def test_backup_draft_save_clears_draft_navigation_before_reload(editor):
    """Reload after applying a backup opens the new saved version, not its old draft."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    draft = copy.deepcopy(editor.config)
    draft['pbgui']['note'] = 'backup draft'
    editor.drafts['fixtureDraft'] = draft
    page.goto('http://run9.test/api/v9/edit_page?name=fixture&draft_id=fixtureDraft')
    expect(page.locator('#f-note')).to_have_value('backup draft')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('2')
    assert 'draft_id' not in page.url
    page.reload()
    expect(page.locator('#f-version')).to_have_value('2')
    expect(page.locator('#f-note')).to_have_value('backup draft')
    assert editor.errors == []


def test_primary_fields_and_side_json_are_visible_without_expanding(editor):
    """Add PB9 exposes familiar basics while advanced fields remain grouped."""
    page = editor.page
    expect(page.locator('#f-leverage')).to_have_value('10')
    for field in ('f-leverage', 'f-margin-mode', 'f-logging-level', 'f-min-coin-age',
                  'f-v9-risk-lookback', 'f-warmup-ratio',
                  'f-price-dist', 'f-exec-delay', 'f-market-order-threshold',
                  'f-filter-min-cost', 'f-market-orders', 'f-hedge-mode', 'f-auto-gs',
                  'f-long-json', 'f-short-json'):
        assert page.locator('#' + field).is_visible(), field
    assert not page.locator('#f-pnls-lookback').is_visible()
    assert not page.locator('#f-max-loss-pct').is_visible()
    assert page.locator('#exp-v9-advanced').get_attribute('class') == 'expander'
    for side in ('long', 'short'):
        control = page.locator('[data-config-path="bot.' + side + '.enabled"]')
        assert control.is_visible()
        assert control.evaluate('(el) => el.closest(".form-group").querySelectorAll("input[type=checkbox]").length') == 1
    page.locator('#f-leverage').fill('7')
    page.locator('#f-auto-gs').uncheck()
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    config = editor.saved[-1]['config']
    assert config['live']['account']['leverage'] == 7
    assert config['live']['modes']['disapproved_position'] == 'manual'
    assert 'leverage' not in config['live']
    assert config['bot']['long'] == editor.metadata['template']['bot']['long']
    assert editor.errors == []


def test_inherited_side_json_authors_only_changed_values(editor):
    """Editing one resolved leaf keeps other defaults sparse and existing pins intact."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    projection = json.loads(page.locator('#f-long-json').input_value())
    assert len(projection) > 2
    projection['risk']['max_positions'] = 4
    page.locator('#f-long-json').fill(json.dumps(projection))
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    assert editor.saved[-1]['config']['bot']['long'] == {**editor.metadata['template']['bot']['long'], 'risk': {'max_positions': 4}}
    expect(page.locator('#f-long-npos')).to_have_value('4')
    projection = json.loads(page.locator('#f-long-json').input_value())
    projection['enabled'] = True
    page.locator('#f-long-json').fill(json.dumps(projection))
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('2')
    assert editor.saved[-1]['config']['bot']['long'] == {'risk': {'max_positions': 4}, 'enabled': True}
    assert editor.errors == []


def test_overrides_json_can_remove_a_pin_and_restore_inheritance(editor):
    """The sparse JSON view provides the same override-removal semantics as fields."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.locator('#f-long-json-view').select_option('overrides')
    assert json.loads(page.locator('#f-long-json').input_value()) == editor.metadata['template']['bot']['long']
    page.locator('#f-long-json').fill('{"risk":{"max_positions":3}}')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    assert editor.saved[-1]['config']['bot']['long'] == {'risk': {'max_positions': 3}}
    page.locator('#f-long-json').fill('{}')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('2')
    assert editor.saved[-1]['config']['bot']['long'] == {}
    page.reload()
    expect(page.locator('#f-user')).to_have_value('fixture')
    expect(page.locator('#f-long-json-view')).to_have_value('overrides')
    expect(page.locator('#f-long-json')).to_have_value('{}')
    assert editor.errors == []


@pytest.mark.parametrize('raw', ['{', '{"constructor":{"polluted":true}}'])
def test_invalid_side_json_survives_blur_and_blocks_save(editor, raw):
    """Incomplete or unsafe JSON is never overwritten by automatic synchronization."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.locator('#f-long-json').fill(raw)
    page.locator('#f-note').fill('preserve invalid JSON')
    page.wait_for_timeout(250)
    expect(page.locator('#f-long-json')).to_have_value(raw)
    page.locator('#btn-save').click()
    page.wait_for_timeout(250)
    assert editor.saved == []
    expect(page.locator('#f-long-json')).to_have_value(raw)
    assert editor.errors == []


def test_global_edit_updates_side_projection_without_authored_overrides(editor):
    """Structured global changes update both JSON projections and keep sides sparse."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    field = page.locator('[data-config-path="bot.global.risk.max_positions"]')
    expect(field).to_have_count(1)
    field.evaluate('(el) => el.closest(".expander").classList.add("open")')
    field.fill('6')
    page.locator('#f-note').fill('inherit six')
    page.wait_for_function('JSON.parse(document.getElementById("f-long-json").value).risk.max_positions === 6')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    config = editor.saved[-1]['config']
    assert config['bot']['global']['risk']['max_positions'] == 6
    assert config['bot']['long'] == editor.metadata['template']['bot']['long']
    assert config['bot']['short'] == editor.metadata['template']['bot']['short']
    assert editor.errors == []


def test_side_json_view_is_navigation_and_invalid_view_change_is_rejected(editor):
    """Changing views keeps a clean document clean and cannot hide invalid edits."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    assert page.evaluate('dirty') is False
    page.locator('#f-long-json-view').select_option('overrides')
    assert page.evaluate('dirty') is False
    page.locator('#f-long-json').fill('{')
    page.locator('#f-long-json-view').select_option('inherited')
    expect(page.locator('#f-long-json-view')).to_have_value('overrides')
    expect(page.locator('#f-long-json')).to_have_value('{')
    assert editor.errors == []


def test_side_json_and_fixed_controls_remain_consistent_across_strategy_change(editor):
    """The shared strategy selector updates both JSON views without stale side writes."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.locator('#f-strategy-kind').select_option('ema_anchor')
    page.wait_for_function('!!JSON.parse(document.getElementById("f-long-json").value).strategy.ema_anchor')
    projection = json.loads(page.locator('#f-long-json').input_value())
    assert 'trailing_martingale' not in projection['strategy']
    page.locator('#f-long-npos').fill('2')
    page.locator('#f-note').fill('two positions')
    page.wait_for_function('JSON.parse(document.getElementById("f-long-json").value).risk.max_positions === 2')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    assert editor.saved[-1]['config']['bot']['long']['risk']['max_positions'] == 2
    assert editor.saved[-1]['config']['bot']['portfolio']['strategy_kind'] == 'ema_anchor'
    assert editor.errors == []


@pytest.mark.parametrize('replacement', ['import', 'raw', 'none', 'raw_note'])
def test_strategy_cache_belongs_to_one_document(editor, replacement):
    """Replace a document without resurrecting an inactive strategy from its predecessor."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.evaluate("cfg.bot.global.strategy.trailing_martingale.entry.initial_qty_fraction=0.12345; populateForm()")
    page.locator('#f-strategy-kind').select_option('ema_anchor')
    page.wait_for_function("cfg.bot.portfolio.strategy_kind === 'ema_anchor'")
    if replacement == 'raw_note':
        page.evaluate("const raw=document.getElementById('cfg-raw-json');const next=JSON.parse(raw.value);next.pbgui.note='Raw note';raw.value=JSON.stringify(next);raw.dispatchEvent(new Event('input',{bubbles:true}));")
        page.evaluate('applyRawJsonEditorSync()')
    elif replacement != 'none':
        config = page.evaluate("JSON.parse(JSON.stringify(cfg))")
        for scope in ('global', 'long', 'short'):
            config['bot'][scope]['strategy'] = {'ema_anchor': {}}
        if replacement == 'raw':
            page.evaluate("config => { const raw=document.getElementById('cfg-raw-json');raw.value=JSON.stringify(config);raw.dispatchEvent(new Event('input',{bubbles:true})); }", config)
            page.wait_for_function("JSON.parse(document.getElementById('cfg-raw-json').value).bot.global.strategy.ema_anchor !== undefined")
            page.evaluate("applyRawJsonEditorSync()")
        else:
            page.evaluate('openImportModal()')
            page.locator('#import-user').fill('fixture')
            page.locator('#import-json').fill(json.dumps(config))
            page.evaluate('void doImport()')
            page.get_by_role('button', name='Replace and Import', exact=True).click()
            page.wait_for_function("!document.getElementById('import-modal').classList.contains('open')")
    page.locator('#f-strategy-kind').select_option('trailing_martingale')
    value = page.evaluate("cfg.bot.global.strategy && cfg.bot.global.strategy.trailing_martingale && cfg.bot.global.strategy.trailing_martingale.entry && cfg.bot.global.strategy.trailing_martingale.entry.initial_qty_fraction")
    assert (value == 0.12345) is (replacement in ('none', 'raw_note'))
    assert editor.errors == []


def test_pb9_editor_guide_sidebar_and_responsive_layout(editor):
    """Real navigation, Guide and shared sidebar work with the expanded native form."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    destination = page.url
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-box')).to_be_visible()
    expect(page.locator('#pbgui-shared-help-box')).to_contain_text('PB9 Run')
    assert page.url == destination
    page.locator('#pbgui-shared-help-close').click()
    for key, width in [('Home', 160), ('End', 420)]:
        page.locator('#sidebar-resize').focus()
        page.keyboard.press(key)
        assert round(page.locator('#sidebar').bounding_box()['width']) == width
        page.reload()
        expect(page.locator('#f-user')).to_have_value('fixture')
        assert round(page.locator('#sidebar').bounding_box()['width']) == width
    for viewport in [700, 800, 1440]:
        page.set_viewport_size({'width': viewport, 'height': 1000})
        assert page.locator('#sidebar-toolbar').evaluate('(el) => el.scrollWidth <= el.clientWidth')
        assert page.evaluate('document.documentElement.scrollWidth <= document.documentElement.clientWidth')
        assert page.locator('#main-content').evaluate('(el) => el.scrollWidth <= el.clientWidth')
    assert editor.errors == []


def test_joined_remote_target_uses_existing_host_control_and_save(editor):
    """A confirmed PB9 remote host is selected and saved through the shared PB8 form."""
    page = editor.page
    editor.hosts_payload = {
        'hosts': ['disabled', 'fixture-host', 'remote'],
        'host_capabilities': {'remote': {'pb9_capable': True, 'confirmed': True, 'target_eligible': True,
                                       'schema_compatible': True, 'config_schema': 'v9.0.0'}},
    }
    page.reload()
    expect(page.locator('#f-enabled-on option[value="remote"]')).to_have_count(1)
    page.locator('#f-enabled-on').select_option('remote')
    page.locator('#btn-save').click()
    page.wait_for_function('document.querySelector("#f-enabled-on").value === "remote"')
    deadline = time.monotonic() + 3
    while not editor.saved and time.monotonic() < deadline:
        page.wait_for_timeout(25)
    assert editor.saved and editor.saved[-1]['config']['pbgui']['enabled_on'] == 'remote'
    assert not editor.errors and not editor.unexpected


def test_target_readiness_updates_without_replacing_dirty_assignment(editor):
    """The real PB9 page keeps a selected host through failure and recovery."""
    page = editor.page
    editor.hosts_payload = {
        'hosts': ['disabled', 'remote'],
        'host_capabilities': {'remote': {'pb9_capable': True, 'target_eligible': True,
                                       'schema_compatible': True}},
    }
    page.reload()
    expect(page.locator('#f-enabled-on option[value="remote"]')).to_have_count(1)
    page.locator('#f-enabled-on').select_option('remote')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    assert editor.saved[-1]['config']['pbgui']['enabled_on'] == 'remote'
    expect(page.locator('#f-enabled-on')).to_have_value('remote')
    page.locator('#f-note').fill('unsaved note')
    editor.hosts_payload['hosts'] = ['disabled']
    capability = editor.hosts_payload['host_capabilities']['remote']
    capability.update(target_eligible=False, reason='Cluster check pending')
    page.evaluate('document.dispatchEvent(new Event("visibilitychange"))')
    expect(page.locator('#f-enabled-on option[value="remote"]')).to_be_disabled()
    expect(page.locator('#f-enabled-on')).to_have_value('remote')
    expect(page.locator('#f-note')).to_have_value('unsaved note')
    assert 'Cluster check pending' in page.locator('#f-enabled-on option[value="remote"]').text_content()
    capability.update(target_eligible=True)
    page.evaluate('document.dispatchEvent(new Event("visibilitychange"))')
    expect(page.locator('#f-enabled-on option[value="remote"]')).to_be_enabled()
    expect(page.locator('#f-note')).to_have_value('unsaved note')
    assert len(editor.saved) == 1
    assert not editor.errors and not editor.unexpected


def test_local_log_home_move_save_and_remote_log(editor):
    """Reproduce the reported navigation sequence using the actual shared viewer."""
    page = editor.page
    editor.simulate_move = True
    editor.hosts_payload = {
        'hosts': ['disabled', 'fixture-host', 'remote'],
        'host_capabilities': {host: {'pb9_capable': True, 'target_eligible': True,
                                    'schema_compatible': True} for host in ['fixture-host', 'remote']},
    }
    page.reload()
    expect(page.locator('#f-enabled-on option[value="fixture-host"]')).to_have_count(1)
    page.locator('#f-enabled-on').select_option('fixture-host')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    page.locator('#btn-log').click()
    expect(page.locator('#log-panel-host')).to_have_text('fixture-host (v1)')
    expect(page.locator('#log-viewer-target .lvp-host-sel')).to_have_value('local')
    page.get_by_role('button', name='🏠 Home', exact=True).click()
    expect(page).to_have_url('http://run9.test/api/v9/main_page')
    page.locator('[data-edit="fixture"]').click()
    expect(page.locator('#f-enabled-on')).to_have_value('fixture-host')
    page.locator('#f-enabled-on').select_option('remote')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('3')
    assert editor.saved[-1]['config']['pbgui']['enabled_on'] == 'remote'
    page.locator('#btn-log').click()
    expect(page.locator('#log-panel-host')).to_have_text('remote (v3)')
    expect(page.locator('#log-viewer-target .lvp-host-sel')).to_have_value('remote')
    # Repeat the change with the panel already open: the old viewer must be replaced.
    page.locator('#f-enabled-on').select_option('fixture-host')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('5')
    expect(page.locator('#log-panel-host')).to_have_text('fixture-host (v5)')
    expect(page.locator('#log-viewer-target .lvp-host-sel')).to_have_value('local')
    assert not editor.errors and not editor.unexpected


def test_incomplete_move_keeps_draft_and_retry_version(editor):
    """A visible stop-pending error acknowledges only the disabled generation."""
    page = editor.page
    editor.hosts_payload = {
        'hosts': ['disabled', 'fixture-host', 'remote'],
        'host_capabilities': {host: {'pb9_capable': True, 'target_eligible': True,
                                    'schema_compatible': True} for host in ['fixture-host', 'remote']},
    }
    page.reload()
    expect(page.locator('#f-enabled-on option[value="fixture-host"]')).to_have_count(1)
    page.locator('#f-enabled-on').select_option('fixture-host')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('1')
    editor.reject_move = True
    page.locator('#f-enabled-on').select_option('remote')
    page.locator('#f-note').fill('keep this draft')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('2')
    expect(page.locator('#f-enabled-on')).to_have_value('remote')
    expect(page.locator('#f-note')).to_have_value('keep this draft')
    page.get_by_role('button', name='OK', exact=True).click()
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('3')
    assert editor.saved[-1]['expected_version'] == 2
    assert editor.saved[-1]['config']['pbgui']['enabled_on'] == 'remote'
    assert not editor.errors and not editor.unexpected


def test_apply_filters_coin_age(editor):
    """Run uses the unsaved age without a historical cutoff."""
    page = editor.page
    page.locator('#f-min-coin-age').fill('1000')
    with page.expect_request('**/coins/filter?*') as sent:
        page.locator('#btn-apply-filters').click()
    assert 'minimum_coin_age_days=1000' in sent.value.url
    assert 'end_date=' not in sent.value.url
    assert not editor.errors


def test_pb9_coin_override_wallet_limits(editor):
    """Registry-only limits are selectable and remain numeric through a Run save."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    page.evaluate("""() => {
        coinOvLoad({coin_overrides:{BTC:{bot:{long:{wallet_exposure_limit_ratio:0.25}}}}});
        coinOvEdit('BTC');
    }""")
    expect(page.locator('#coin-overrides-container')).not_to_contain_text('Unsupported inline')
    assert page.evaluate("_covState.allowedParams.bot.short.wallet_exposure_limit_ratio.type") == 'number'
    page.evaluate("""() => {
        document.getElementById('cov-bot-long-wallet_exposure_limit_ratio').value='0.35';
        document.getElementById('cov-ps-bot-short-input').value='wallet_exposure_limit_ratio';
        document.getElementById('cov-pv-bot-short').value='0';
        covAddCurrentParam('bot.short');
    }""")
    page.locator('#btn-save').click()
    page.wait_for_function('document.getElementById("f-version").value === "1"')
    assert editor.saved[-1]['config']['coin_overrides']['BTC']['bot'] == {
        'long': {'wallet_exposure_limit_ratio': 0.35}, 'short': {'wallet_exposure_limit_ratio': 0}}
    assert not editor.errors


def test_run_editor_opens_native_strategy_explorer(editor):
    """Use the real Run sidebar and keep edits out of live storage."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    requests = []
    page.route('**/api/strategy-explorer-v9/draft', lambda route: (
        requests.append(route.request.post_data_json), route.fulfill(json={'draft_id':'native'})))
    page.route('**/api/strategy-explorer-v9/main_page?*', lambda route: route.fulfill(body='Explorer'))
    page.locator('#f-note').fill('Unsaved Explorer')
    page.locator('button[onclick="goStrategyExplorer()"]').click()
    page.wait_for_url('**/api/strategy-explorer-v9/main_page?draft_id=native')
    assert requests[0]['config']['config_version'] == 'v9.0.0'
    assert requests[0]['config']['pbgui']['note'] == 'Unsaved Explorer'
    assert requests[0]['config']['bot']['long'] == editor.metadata['template']['bot']['long']
    assert not editor.saved and not editor.errors and not editor.unexpected


def test_pb9_explorer_rejected_draft_keeps_run_edits(editor):
    """Report the native diagnostic without navigating away from an unsaved Run edit."""
    page = editor.page
    expect(page.locator('#f-user')).to_have_value('fixture')
    detail = 'Archived data path must be below PBGui Market Data'
    page.route('**/api/strategy-explorer-v9/draft', lambda route: route.fulfill(status=422, json={'detail': detail}))
    page.locator('#f-note').fill('Keep this unsaved edit')
    page.locator('button[onclick="goStrategyExplorer()"]').click()
    expect(page.locator('#toast')).to_contain_text(detail)
    expect(page.locator('#f-note')).to_have_value('Keep this unsaved edit')
    assert not editor.saved and not editor.errors and not editor.unexpected
