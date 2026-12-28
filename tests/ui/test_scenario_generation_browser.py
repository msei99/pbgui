"""Offline browser regressions for versioned, explicitly overlapping Suite previews."""

import copy
from pathlib import Path

import pytest
from browser_driver import sync_browser

from backend.optimize.scenario_templates import generate_scenario_template
from tests.ui.test_optimize_v9_browser import native_page

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(params=['v8', 'v9'])
def scenario_page(request):
    """Mount production components with only synthetic scenarios and local API doubles."""
    requests, errors = [], []
    original = {'backtest': {'suite_enabled': False, 'scenarios': [
        {'label': 'base'}, {'label': 'subset', 'coins': ['HYPE']},
        {'label': 'bear_2022', 'start_date': '2022-01-01', 'end_date': '2023-06-01'},
    ], 'aggregate': {'default': 'median'}}, 'pbgui': {'scenario_generator': {
        'template': 'rolling_windows', 'window_days': 90, 'stride_days': 30,
        'training_windows': 4, 'holdout_windows': 1,
    }}}

    def serve(route):
        """Generate real previews without reading user data or accessing an exchange."""
        if route.request.url.endswith('/preview'):
            payload = route.request.post_data_json
            requests.append(copy.deepcopy(payload))
            route.fulfill(json=generate_scenario_template(payload))
        elif '/sources?' in route.request.url:
            route.fulfill(json={'sources': []})
        else:
            route.fulfill(body='<div id="suite"></div>', content_type='text/html')

    with sync_browser() as runner:
        browser = runner.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': 1440, 'height': 1100})
            page.set_default_timeout(10000)
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.route('**/*', serve)
            page.goto('http://scenario.test/')
            page.add_style_tag(path=str(ROOT/'frontend/css/scenario_visual_editor.css'))
            page.add_script_tag(path=str(ROOT/'frontend/js/scenario_visual_editor.js'))
            page.add_script_tag(path=str(ROOT/'frontend/js/suite_editor.js'))
            page.evaluate("""args => {
                window.esc = value => String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
                window.toasts = []; window.toast = text => toasts.push(text);
                window.scheduleStructuredEditorSync = () => {};
                window.apiFetch = (path,opts) => path === '/bot-params'
                    ? Promise.resolve({params:[]}) : fetch('/api'+path,opts).then(r=>r.json());
                suiteInit('suite',{version:args.version,scenarioGenerator:true,
                    getScenarioContext:()=>({start_date:'2025-01-16',end_date:'2026-12-16',
                        exchanges:['bybit','hyperliquid'],starting_balance:1000})});
                suiteLoad(args.config);
            }""", {'version': request.param, 'config': original})
            yield page, requests, errors, original, request.param
        finally:
            browser.close()


def test_inactive_archive_scenarios_are_preserved_without_drawing_windows(scenario_page):
    """Opening an inactive archive Suite cannot depict its sample scenarios as active."""
    page, requests, errors, original, version = scenario_page
    assert page.get_by_text(version.upper().replace('V', 'PB')+' Scenario Editor', exact=True).is_visible()
    assert page.get_by_text('PB8 Scenario Editor', exact=True).count() == (version == 'v8')
    assert page.locator('.scenario-canvas [data-part=move]').count() == 0
    assert 'Stored scenarios are inactive.' in page.locator('#suite').inner_text()
    assert page.evaluate('_suiteState.scenarios') == original['backtest']['scenarios']
    assert page.evaluate('suiteCollect().suite_enabled') is False
    assert page.evaluate('_suiteVisualWindows()') == []
    assert page.get_by_role('button', name='Check & Apply windows', exact=True).is_disabled()
    assert 'invalid dates' not in page.locator('#suite').inner_text()
    assert requests == errors == []


@pytest.mark.parametrize('template,holdouts', [('rolling_windows', 0), ('walk_forward', 1), ('sweep_cycles', 1)])
def test_generate_windows_defaults_to_non_overlapping_training_and_holdouts(scenario_page, template, holdouts):
    """Old 90/30 generator drafts require opt-in before producing overlapping windows."""
    page, requests, errors, original, _ = scenario_page
    page.locator('#suite-generator-template').select_option(template)
    if holdouts:
        page.locator('#suite-generator-holdout').fill(str(holdouts))
    page.get_by_role('button', name='Generate windows', exact=True).click()
    page.wait_for_function('_suiteState.scenarioPreview !== null')
    assert requests[0]['stride_days'] == 90
    assert requests[0]['allow_overlapping_windows'] is False
    assert page.evaluate('_suiteState.enabled') is False
    assert page.evaluate('_suiteState.scenarios') == original['backtest']['scenarios']
    windows = page.evaluate('_suiteVisualWindows()')
    ordered = sorted(windows, key=lambda window: window['start_date'])
    assert all(a['end_date'] < b['start_date'] for a, b in zip(ordered, ordered[1:]))
    assert sum(window['role'] == 'holdout' for window in windows) == holdouts
    page.get_by_role('button', name='Check & Apply windows', exact=True).click()
    page.wait_for_function('_suiteState.enabled && _suiteState.scenarioTemplate?.contract_version === 2')
    assert page.evaluate('_suiteState.scenarios.length') == requests[0]['training_windows']
    assert page.evaluate('_suiteState.scenarios.every(s => !s.label.startsWith("holdout"))')
    assert not errors


def test_rolling_overlap_requires_explicit_opt_in_and_survives_reload(scenario_page):
    """Rolling comparisons retain intentional overlap, while switching to holdouts removes it."""
    page, requests, errors, _, _ = scenario_page
    page.locator('#suite-generator-overlap').click()
    page.locator('#suite-generator-stride').fill('30')
    page.locator('#suite-generator-stride').dispatch_event('change')
    assert 'share 60 days' in page.locator('#suite-generator-spacing').inner_text()
    page.get_by_role('button', name='Generate windows', exact=True).click()
    page.wait_for_function('_suiteState.scenarioPreview !== null')
    assert requests[0]['stride_days'] == 30
    windows = page.evaluate('_suiteVisualWindows()')
    assert windows[0]['end_date'] >= windows[1]['start_date']
    page.evaluate("""() => {
        const settings = suiteCollect().scenario_generator;
        suiteLoad({backtest:{suite_enabled:false},pbgui:{scenario_generator:settings}});
    }""")
    assert page.locator('#suite-generator-overlap').is_checked()
    assert page.locator('#suite-generator-stride').input_value() == '30'
    page.locator('#suite-generator-template').select_option('walk_forward')
    assert page.locator('#suite-generator-overlap').is_disabled()
    assert page.locator('#suite-generator-stride').input_value() == '90'
    assert not errors


def test_native_pb9_optimize_shows_its_own_editor_and_preserves_disabled_suite(native_page):
    """The real PB9 menu path keeps inactive native sample scenarios out of the graph."""
    page, source, errors, _, saved = native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value === '1000'")
    assert page.get_by_text('PB9 Scenario Editor', exact=True).count() == 1
    assert page.get_by_text('PB8 Scenario Editor', exact=True).count() == 0
    assert page.locator('.scenario-canvas [data-part=move]').count() == 0
    result = page.evaluate('collectEditorConfig().config.backtest')
    assert result['suite_enabled'] is False
    assert result['scenarios'] == source['backtest']['scenarios']
    assert saved == errors == []


@pytest.mark.parametrize('distribution', ['evenly_spaced', 'full_range'])
@pytest.mark.parametrize('exchange_mode', ['inherit', 'per_exchange'])
@pytest.mark.parametrize('placement', [None, 'distributed'])
def test_distributed_windows_apply_and_restore_without_losing_holdouts(scenario_page, distribution, exchange_mode, placement):
    """The real controls distribute windows, then retain their plan after Apply and reload."""
    page, requests, errors, original, _ = scenario_page
    page.locator('#suite-generator-template').select_option('walk_forward')
    page.locator('#suite-generator-distribution').select_option(distribution)
    assert page.locator('#suite-generator-placement').input_value() == 'end'
    if placement:
        page.locator('#suite-generator-placement').select_option(placement)
    page.locator('#suite-generator-exchange-mode').select_option(exchange_mode)
    assert page.locator('#suite-generator-overlap').is_disabled()
    assert page.locator('#suite-generator-stride').get_attribute('readonly') is not None
    if distribution == 'full_range':
        assert page.locator('#suite-generator-window').input_value() == '140'
    page.get_by_role('button', name='Generate windows', exact=True).click()
    page.wait_for_function('_suiteState.scenarioPreview !== null')
    assert requests[0]['distribution'] == distribution
    assert requests[0]['holdout_placement'] == (placement or 'end')
    assert page.evaluate('_suiteState.scenarios') == original['backtest']['scenarios']
    windows = page.evaluate('_suiteVisualWindows()')
    group = sorted((w for w in windows if w['scenario'].get('exchanges', ['bybit']) == ['bybit']),
                   key=lambda window: window['start_date'])
    assert group[0]['start_date'] == '2025-01-16'
    assert group[-1]['end_date'] == '2026-12-16'
    assert [w['role'] for w in group] == (['training', 'training', 'holdout', 'training', 'training']
                                         if placement == 'distributed' else ['training']*4+['holdout'])
    assert all(a['end_date'] < b['start_date'] for a, b in zip(group, group[1:]))
    page.get_by_role('button', name='Check & Apply windows', exact=True).click()
    page.wait_for_function('_suiteState.enabled && _suiteState.scenarioTemplate?.contract_version === 2')
    before = page.evaluate('suiteCollect()')
    page.evaluate("""suite => suiteLoad({backtest:{suite_enabled:suite.suite_enabled,
        scenarios:suite.scenarios,aggregate:suite.aggregate},pbgui:{
        scenario_generator:suite.scenario_generator,scenario_template:suite.scenario_template}})""", before)
    after = page.evaluate('suiteCollect()')
    assert after == before
    assert after['scenario_template']['parameters']['distribution'] == distribution
    assert after['scenario_generator']['distribution'] == distribution
    assert after['scenario_generator']['holdout_placement'] == (placement or 'end')
    assert after['scenario_template']['parameters']['holdout_placement'] == (placement or 'end')
    assert len(after['scenario_template']['holdout_scenarios']) == (2 if exchange_mode == 'per_exchange' else 1)
    assert all(not scenario['label'].startswith('holdout_') for scenario in after['scenarios'])
    assert not errors


@pytest.mark.parametrize('width', [920, 1800])
def test_overlap_checkbox_uses_compact_shared_layout_on_native_page(native_page, width):
    """Production form CSS cannot turn the checkbox into a detached full-width square."""
    page, _, errors, _, _ = native_page
    page.set_viewport_size({'width': width, 'height': 1100})
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value === '1000'")
    page.locator('#exp-suite > .expander-header').click()
    checkbox = page.locator('#suite-generator-overlap')
    checkbox.scroll_into_view_if_needed()
    box = checkbox.bounding_box()
    label = page.locator('label[for="suite-generator-overlap"]').bounding_box()
    assert 12 <= box['width'] <= 20
    assert 12 <= box['height'] <= 20
    assert 0 <= label['x']-(box['x']+box['width']) <= 12
    assert abs((box['y']+box['height']/2)-(label['y']+label['height']/2)) <= 5
    assert not errors


def test_sweep_selection_keeps_sequential_distribution(scenario_page):
    """Switching from a full-range plan visibly restores Sweep's sequential layout."""
    page, requests, errors, _, _ = scenario_page
    page.locator('#suite-generator-distribution').select_option('full_range')
    page.locator('#suite-generator-template').select_option('sweep_cycles')
    distribution = page.locator('#suite-generator-distribution')
    assert distribution.input_value() == 'end_aligned'
    assert distribution.is_disabled()
    page.get_by_role('button', name='Generate windows', exact=True).click()
    page.wait_for_function('_suiteState.scenarioPreview !== null')
    assert requests[0]['distribution'] == 'end_aligned'
    windows = sorted(page.evaluate('_suiteVisualWindows()'), key=lambda window: window['start_date'])
    assert windows[-1]['role'] == 'holdout'
    assert not errors


def test_old_api_cannot_silently_return_a_different_distribution(scenario_page):
    """An API process predating the layout option cannot pass off end alignment as even spacing."""
    page, _, errors, original, _ = scenario_page

    def legacy(route):
        """Model the old API ignoring the new distribution field."""
        payload = dict(route.request.post_data_json, distribution='end_aligned')
        route.fulfill(json=generate_scenario_template(payload))

    page.route('**/preview', legacy)
    page.locator('#suite-generator-distribution').select_option('full_range')
    page.get_by_role('button', name='Generate windows', exact=True).click()
    page.wait_for_function('toasts.some(text => text.includes("Restart the API"))')
    assert page.evaluate('_suiteState.scenarioPreview') is None
    assert page.evaluate('_suiteState.scenarios') == original['backtest']['scenarios']
    assert page.get_by_role('button', name='Generate windows', exact=True).is_enabled()
    assert not errors


def test_old_middle_holdout_api_cannot_ignore_end_placement(scenario_page):
    """An older API cannot silently assign the requested final Holdout to the middle."""
    page, _, errors, original, _ = scenario_page

    def legacy(route):
        """Model the old implicit-middle layout without explicit-placement metadata."""
        preview = generate_scenario_template(dict(route.request.post_data_json, holdout_placement='distributed'))
        preview['parameters'].pop('holdout_placement')
        route.fulfill(json=preview)

    page.route('**/preview', legacy)
    page.locator('#suite-generator-template').select_option('walk_forward')
    page.locator('#suite-generator-distribution').select_option('full_range')
    page.get_by_role('button', name='Generate windows', exact=True).click()
    page.wait_for_function('toasts.some(text => text.includes("Holdout placement") && text.includes("Restart the API"))')
    assert page.evaluate('_suiteState.scenarioPreview') is None
    assert page.evaluate('_suiteState.scenarios') == original['backtest']['scenarios']
    assert page.get_by_role('button', name='Generate windows', exact=True).is_enabled()
    assert not errors


def test_pending_generation_cannot_overwrite_newer_layout_settings(scenario_page):
    """A delayed full-range response cannot restore settings superseded by even spacing."""
    page, _, errors, original, _ = scenario_page
    pending = []
    page.route('**/preview', lambda route: pending.append(route))
    page.locator('#suite-generator-distribution').select_option('full_range')
    page.get_by_role('button', name='Generate windows', exact=True).click()
    page.wait_for_function('document.getElementById("suite-generator-preview-btn").disabled')
    assert len(pending) == 1
    page.locator('#suite-generator-distribution').select_option('evenly_spaced')
    pending[0].fulfill(json=generate_scenario_template(pending[0].request.post_data_json))
    page.wait_for_function('toasts.some(text => text.includes("settings changed"))')
    assert page.evaluate('_suiteState.scenarioPreview') is None
    assert page.locator('#suite-generator-distribution').input_value() == 'evenly_spaced'
    assert page.evaluate('_suiteState.scenarios') == original['backtest']['scenarios']
    assert page.get_by_role('button', name='Generate windows', exact=True).is_enabled()
    assert not errors
