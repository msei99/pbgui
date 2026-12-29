"""Offline metric/time filtering and real PB9 Results selection workflows."""
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from browser_driver import expect
from javascript_checks import run_javascript
from tests.ui.test_backtest_v9_browser import backtest

ROOT = Path(__file__).resolve().parents[2]


def test_numeric_filters_use_raw_values_missing_values_and_inclusive_dates():
    """AND thresholds and calendar bounds cannot coerce unknown metrics to zero."""
    source = (ROOT / 'frontend/js/backtest_result_filters.js').read_text()
    run_javascript(['-e', source + """
    const assert = browserAssert, api = window.PBGuiResultFilters;
    const rows = [
      {gain:5,drawdown_worst:.2,modified:'2026-01-02T00:00:00'},
      {gain:6,drawdown_worst:.25,modified:'2026-01-02T23:59:59'},
      {gain:7,drawdown_worst:.3,modified:'2026-01-02T12:00:00'},
      {gain:null,drawdown_worst:.1,modified:'2026-01-02T12:00:00'},
      {gain:9,drawdown_worst:null,modified:'2026-01-02T12:00:00'},
      {gain:9,drawdown_worst:0,modified:'2026-01-03T00:00:00'}
    ];
    const state={metrics:[{metric:'gain',op:'>',value:'5'},
      {metric:'drawdown_worst',op:'<=',value:'.25'}],period:'custom',from:'2026-01-02',to:'2026-01-02'};
    assert.deepEqual(api.filter(rows,state).rows,[rows[1]]);
    assert.deepEqual(api.filter(rows,{metrics:[{metric:'drawdown_worst',op:'>=',value:'0'}]}).rows,
      rows.filter(row=>row.drawdown_worst!==null));
    assert.equal(api.filter(rows,{metrics:[{metric:'gain',op:'>',value:''}]}).rows.length,6);
    assert.equal(api.filter(rows,{...state,from:'2026-01-04'}).rows.length,0);
    assert.ok(api.filter(rows,{...state,from:'2026-01-04'}).error);
    const now=Date.parse('2026-01-03T00:00:00');
    assert.equal(api.filter(rows,{period:'24h'},now).rows.length,6);
    assert.equal(api.filter([{modified:'2026-01-04'}],{period:'24h'},now).rows.length,0);
    assert.equal(api.scope({path:'/suite_runs/run/train_01/combined/result'}),'training');
    assert.equal(api.scope({config_name:'example_full_timerange',exchange_dir:'combined'}),'full');
    assert.equal(api.scope({path:'/holdout_01/combined/result'}),'holdout');
    """], check=True)


@pytest.fixture
def result_page(backtest):
    """Return a real page with synthetic results and locally fulfilled equity data."""
    page = backtest.page
    now = datetime.now(timezone.utc)
    rows = []
    specs = [('full_a', 8, .2, 1, 'combined'), ('full_b', 6, .24, 2, 'combined'),
             ('low', 4, .1, 1, 'combined'), ('risk', 10, .4, 1, 'combined'),
             ('old', 20, .1, 96, 'combined'), ('holdout_01', 7, .2, 1, 'holdout'),
             ('train_01', 9, .2, 1, 'training'), ('unknown', None, None, 1, 'combined')]
    for name, gain, dd, age, kind in specs:
        path = '/fixture/' + ('suite_runs/run/train_01/bybit' if kind == 'training' else kind) + '/' + name
        rows.append({'path':path, 'config_name':'study', 'result_name':name, 'backtest_version':'v9',
                     'exchange_dir':'combined' if kind == 'combined' else 'bybit',
                     'modified':(now-timedelta(hours=age)).isoformat(), 'gain':gain,
                     'drawdown_worst':dd, 'sharpe_ratio':1.5, 'adg':.005,
                     'start_date':'2025-01-01', 'end_date':'2025-01-02', 'coins':['HYPE']})

    def respond(route):
        """Keep result reads and comparisons entirely synthetic."""
        if route.request.url.split('?')[0].endswith('/equity'):
            route.fulfill(content_type='text/csv', body='timestamp,usd_total_balance,usd_total_equity\n2025-01-01T00:00:00Z,1000,1000\n2025-01-02T00:00:00Z,1200,1300\n')
        else:
            route.fulfill(json={'results':rows, 'pagination':{'has_more':False,'total':len(rows)}})

    page.route('**/api/backtest-v9/results**', respond)
    try:
        expect(page.locator('#cfg-name')).to_have_value('fixture')
    except AssertionError as exc:
        raise AssertionError(str(backtest.errors) + ' requests=' + str(backtest.unexpected)) from exc
    page.locator('#sidebar-editor button[onclick="closeEditor()"]').click()
    # Exercise the real navigation destination, then its Results view.
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_run"]').click()
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_backtest"]').click()
    page.locator('#sidebar [data-panel="results"]').click()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(8)
    return backtest, rows


def test_rolling_filter_updates_have_one_owned_timer_and_stop_when_unused():
    """Rolling windows update on return; ordinary filters create no idle timer."""
    source = (ROOT / 'frontend/js/editor_shared.js').read_text() + (ROOT / 'frontend/js/backtest_result_filters.js').read_text()
    run_javascript(['-e', source + """
    const assert=browserAssert, timers=[], cleared=[];
    const originalSet=window.setInterval, originalClear=window.clearInterval;
    let changes=0;
    window.setInterval=(callback,delay)=>{assert.equal(delay,60000);timers.push(callback);return timers.length;};
    window.clearInterval=id=>{if(id!==null)cleared.push(id);};
    const host=document.createElement('div');document.body.append(host);
    const instance=window.PBGuiResultFilters.create(host,{key:'isolated-filter-test',
      metrics:()=>[{key:'gain',label:'Gain',visible:true}],active:()=>true,
      changed:()=>changes++,reset:()=>{}});
    try {
      assert.equal(timers.length,0);
      const period=host.querySelector('#results-time-filter');
      period.value='2d';period.dispatchEvent(new Event('change'));
      assert.equal(timers.length,1);
      timers[0]();assert.equal(changes,2);
      window.dispatchEvent(new Event('pagehide'));assert.deepEqual(cleared,[1]);
      window.dispatchEvent(new Event('pageshow'));assert.equal(timers.length,2);
      instance.reset(false);assert.deepEqual(cleared,[1,2]);
      instance.destroy();
      assert.equal(host.children.length,0);
      window.dispatchEvent(new Event('pageshow'));assert.equal(timers.length,2);
    } finally {
      instance.destroy();host.remove();window.setInterval=originalSet;window.clearInterval=originalClear;
    }
    """],check=True)


def _threshold(page, index, metric, operator, value):
    """Use actual filter controls and their input/change handlers."""
    if index == 1:
        page.locator('#results-filters-toggle').click()
    page.locator('#results-add-metric-filter').click()
    page.locator(f'[aria-label="Metric {index}"]').select_option(metric)
    page.locator(f'[aria-label="Operator {index}"]').select_option(operator)
    page.locator(f'[aria-label="Threshold {index}"]').fill(value)


def test_filters_restore_and_select_all_compare_only_visible_results(result_page):
    """Combined filters survive reload and do not add hidden rows to comparison."""
    context, rows = result_page
    page = context.page
    _threshold(page, 1, 'gain', '>', '5')
    _threshold(page, 2, 'drawdown_worst', '<=', '0.25')
    page.locator('#results-time-filter').select_option('2d')
    page.locator('#results-scope-filter').select_option('full')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(2)
    expect(page.locator('#results-count-label')).to_contain_text('2 of 8')
    page.locator('#results-columns-summary').click()
    page.locator('#results-columns-options label').filter(has_text='Gain').locator('input').uncheck()
    page.locator('#results-columns-done').click()
    expect(page.locator('[aria-label="Metric 1"]')).to_have_value('gain')
    expect(page.locator('[aria-label="Metric 1"] option:checked')).to_contain_text('hidden')
    page.reload()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(2)
    expect(page.locator('#results-filters-panel')).to_be_visible()
    expect(page.locator('#results-time-filter')).to_have_value('2d')
    expect(page.locator('[aria-label="Threshold 2"]')).to_have_value('0.25')
    page.locator('#results-toolbar button[data-bt-action="selectAllResults"]').click()
    assert set(page.evaluate('getSelectedResults()')) == {rows[0]['path'], rows[1]['path']}
    page.locator('#sidebar button[onclick="compareSelected()"]').click()
    expect(page.locator('#compare-chart-div .legendtext')).to_have_count(4)
    page.locator('#btn-result-add-archive').click()
    page.wait_for_function("document.getElementById('btn-result-add-archive').getAttribute('aria-busy') === null")
    assert len(context.archived) == 1
    assert {row['source_path'] for row in context.archived[0]['results']} == {rows[0]['path'], rows[1]['path']}
    assert context.errors == [] and context.unexpected == []


def test_reset_from_empty_named_config_persists_after_reload(result_page):
    """Reset must clear server config scope and search even when there are no visible rows."""
    context, _ = result_page
    page = context.page
    page.locator('#results-config-filter').select_option('study')
    page.locator('#results-filter').fill('no matching result')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(0)
    page.locator('#results-reset-filters').click()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(8)
    page.reload()
    expect(page.locator('#results-filter')).to_have_value('')
    expect(page.locator('#results-config-filter')).to_have_value('')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(8)
    assert context.errors == [] and context.unexpected == []


@pytest.mark.parametrize('viewport,sidebar', [(1440,160), (700,420)])
def test_custom_dates_reset_and_filter_controls_fit(result_page, viewport, sidebar):
    """Date-range errors remain visible; reset and background renders retain usable controls."""
    context, rows = result_page
    page = context.page
    page.set_viewport_size({'width':viewport, 'height':1000})
    page.evaluate('(width)=>document.getElementById("sidebar").style.width=width+"px"', sidebar)
    if viewport == 700:
        actions = page.locator('#results-actions-toggle')
        actions.click()
        expect(page.locator('#results-actions')).to_be_visible()
        page.locator('#results-actions [data-bt-action="selectAllResults"]').click()
        assert len(page.evaluate('getSelectedResults()')) == len(rows)
        page.keyboard.press('Escape')
        expect(page.locator('#results-actions')).to_be_hidden()
        expect(actions).to_be_focused()
    _threshold(page, 1, 'gain', '>=', '6')
    coin_input = page.locator('#results-coins-filter .ms-input')
    coin_input.click()
    expect(page.locator('#results-coins-filter .ms-option[data-val="HYPE"]')).to_be_visible()
    assert page.locator('#results-filters-panel').evaluate('(node) => node.scrollWidth <= node.clientWidth')
    page.locator('#results-coins-filter .ms-option[data-val="HYPE"]').click()
    page.locator('#results-time-filter').select_option('custom')
    today = datetime.now(timezone.utc).date().isoformat()
    page.locator('#results-date-from').fill(today)
    page.locator('#results-date-to').fill('2020-01-01')
    page.evaluate('document.getElementById("results-date-to").dispatchEvent(new Event("change"))')
    expect(page.locator('#results-advanced-filters [role="status"]')).to_contain_text('From date')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(0)
    page.locator('#results-date-to').fill(today)
    page.evaluate('document.getElementById("results-date-to").dispatchEvent(new Event("change"))')
    page.evaluate('document.querySelector(\'[aria-label="Threshold 1"]\').focus(); renderResults()')
    expect(page.locator('[aria-label="Threshold 1"]')).to_have_value('6')
    assert page.evaluate('document.activeElement.getAttribute("aria-label")') == 'Threshold 1'
    for container in ['#results-toolbar', '#results-filters-panel']:
        assert page.locator(container).evaluate('(node) => node.scrollWidth <= node.clientWidth')
    page.locator('#results-reset-filters').click()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(8)
    page.reload()
    expect(page.locator('#results-time-filter')).to_have_value('all')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(8)
    assert context.errors == [] and context.unexpected == []


def test_ai_semantic_filters_apply_atomically_and_report_state(result_page):
    """The advertised browser action sets dynamic filters without DOM discovery."""
    app, rows = result_page
    page = app.page
    script = """(patch) => {
      const action={type:'page.perform_action', target:{page_key:'v9_backtest'},
        payload:{action:'set_result_filters',entity:{kind:'backtest_results',name:'results'},value:JSON.stringify(patch)}};
      const event=new CustomEvent('pbgui:ai-ui-action',{cancelable:true,detail:action});
      window.dispatchEvent(event);
      return {accepted:event.defaultPrevented,error:action.browser_error && action.browser_error.message,
        receipt:window.PBGuiAI.collectContext({include_controls:false}).result_filters};
    }"""
    # Eight selected result references must not be displaced by the whole-table
    # action target; the semantic action remains exposed through view state.
    page.evaluate("results.forEach((row,index)=>{row.resource='pbgui://backtest/v9/'+String(index).padStart(32,'0');})")
    page.locator('#results-toolbar button[data-bt-action="selectAllResults"]').click()
    assert len(page.evaluate("window.PBGuiAI.collectContext({include_controls:false}).entities.filter(e=>e.kind==='backtest_result')")) == 8
    applied = page.evaluate(script, {'period':'2d', 'scope':'full', 'metrics':[
        {'metric':'gain','op':'>','value':'5'}, {'metric':'drawdown_worst','op':'<=','value':'.25'}]})
    assert applied['accepted'] and not applied.get('error')
    expect(page.locator('#results-filters-toggle')).to_have_text('Filters (4)')
    expect(page.locator('#results-filters-panel')).to_be_hidden()
    expect(page.locator('.result-filter-chips')).to_contain_text('Worst DD Strategy ≤ 25%')
    assert applied['receipt']['matched'] == 2
    assert applied['receipt']['loaded'] == 8
    assert applied['receipt']['loading'] is False
    assert applied['receipt']['state']['period'] == '2d'
    from backend.ai.ai_chat import AIChatService
    context = page.evaluate("window.PBGuiAI.collectContext({include_controls:false})")
    assert AIChatService._validate_page_context(context)['result_filters'] == applied['receipt']
    expect(page.locator('#results-list tr[data-path]')).to_have_count(2)
    # Keep the numeric rules while changing time, then reject an invalid patch
    # before any control, state, selection or stored draft is touched.
    changed = page.evaluate(script, {'period':'7d'})
    assert changed['receipt']['state']['metrics'] == applied['receipt']['state']['metrics']
    invalid = page.evaluate(script, {'period':'all','metrics':[{'metric':'gain','op':'>','value':'Infinity'}]})
    assert not invalid['accepted'] and invalid['error']
    assert invalid['receipt'] == changed['receipt']
    page.reload()
    expect(page.locator('#results-time-filter')).to_have_value('7d')
    expect(page.locator('[aria-label="Threshold 1"]')).to_have_value('5')
    assert not app.errors
    assert not app.unexpected


def test_inline_chips_keyboard_overflow_and_selection(result_page):
    """Only fitting conditions occupy the toolbar. Disclosure never alters selection."""
    app, _ = result_page
    page = app.page
    toggle = page.locator('#results-filters-toggle')
    panel = page.locator('#results-filters-panel')
    more = page.locator('.result-filter-more')
    expect(panel).to_be_hidden()
    expect(page.locator('#results-reset-filters')).to_be_hidden()
    page.set_viewport_size({'width': 3000, 'height': 900})
    toggle.focus()
    page.keyboard.press('Enter')
    expect(page.locator('#results-time-filter')).to_be_focused()
    page.locator('#results-filter').click()
    expect(panel).to_be_visible()
    page.locator('#results-filters-close').click()
    expect(toggle).to_be_focused()
    page.evaluate("""window.backtestResultFilters.setState({period:'2d', scope:'full',
        metrics:Array.from({length:8}, (_,i)=>({metric:'gain', op:'>', value:String(i)}))})""")
    expect(toggle).to_have_text('Filters (10)')
    expect(more).to_be_hidden()
    expect(page.locator('.result-filter-chip:not([hidden])')).to_have_count(10)
    page.locator('[aria-label="Remove Gain > 7×"]').click()
    expect(toggle).to_have_text('Filters (9)')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(2)
    page.locator('#results-toolbar button[data-bt-action="selectAllResults"]').click()
    before = page.evaluate('getSelectedResults()')
    assert len(before) == 2
    for width in [3000, 1440, 1280]:
        page.set_viewport_size({'width':width, 'height':900})
        if width < 3000:
            expect(more).to_be_visible()
        # The overflow button may still be visible from the previous width.
        # Allow ResizeObserver to fit the chips before measuring the next layout.
        page.evaluate('() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(() => done())))')
        layout = page.evaluate("""() => {
          const bar = document.querySelector('#results-toolbar');
          const strip = bar.querySelector('.result-filter-chips');
          const top = bar.querySelector('#results-filter').getBoundingClientRect().top;
          const bottom = bar.querySelector('#results-pin-btn').getBoundingClientRect().bottom;
          return [bottom - top, strip.scrollWidth, strip.clientWidth, bar.scrollWidth, bar.clientWidth,
            Array.from(bar.querySelectorAll(':scope > *, #results-advanced-filters > *'), el=>el.offsetWidth)];
        }""")
        assert layout[0] <= 36 and layout[1] <= layout[2] and layout[3] <= layout[4], (width, layout)
    more.click()
    expect(panel).to_be_visible()
    page.keyboard.press('Escape')
    expect(panel).to_be_hidden()
    expect(toggle).to_be_focused()
    assert page.evaluate('getSelectedResults()') == before
    page.set_viewport_size({'width':3000, 'height':900})
    expect(more).to_be_hidden()
    # Wait for the resized toolbar, then verify the first removal before
    # clicking the replacement chips rendered by drawChips().
    expect(page.locator('.result-filter-chip:not([hidden])')).to_have_count(9)
    page.evaluate('() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(() => done())))')
    page.locator('[aria-label="Remove Last 2 days"]').click()
    expect(toggle).to_have_text('Filters (8)')
    expect(page.locator('[aria-label="Remove Last 2 days"]')).to_have_count(0)
    expect(page.locator('.result-filter-chip:not([hidden])')).to_have_count(8)
    page.locator('[aria-label="Remove Combined / full range"]').click()
    expect(toggle).to_have_text('Filters (7)')
    page.reload()
    expect(panel).to_be_hidden()
    expect(toggle).to_have_text('Filters (7)')
    assert page.evaluate('window.backtestResultFilters.getState().period') == 'all'
    assert page.evaluate('window.backtestResultFilters.getState().scope') == 'all'
    assert not app.errors and not app.unexpected


def test_ai_selects_liquidated_results_across_filtered_table(result_page):
    """One page action replaces selection across all matching rows without opening Compare."""
    from backend.ai.ai_capabilities import AICapabilityService
    from backend.ai.ai_chat import AIChatService

    app, rows = result_page
    page = app.page
    page.wait_for_function('!_resultsReadController')
    data = [dict(rows[0], result_name=f'run-{i}', path=f'/fixture/{i}',
                 liquidated=i % 3 == 0, gain=0 if i % 3 else 2) for i in range(1200)]
    data[1]['liquidated'] = 'false'
    data[2].pop('liquidated')
    data[0]['result_name'] = 'other'
    page.route('**/api/backtest-v9/results[?]*', lambda route: route.fulfill(json={'results': data}))
    page.evaluate("loadResults('').then(() => true)")
    page.locator('#results-filter').fill('run-')
    page.locator('#results-toolbar button[data-bt-action="selectAllResults"]').click()
    action = AICapabilityService._perform_page_action(dict(page_key='v9_backtest',
        action='select_liquidated_results', entity_kind='backtest_results', entity_name='results'))['ui_action']
    dispatch = """async action => {
      const event = new CustomEvent('pbgui:ai-ui-action', {cancelable:true,detail:action});
      window.dispatchEvent(event);
      if (!event.defaultPrevented) throw action.browser_error || Error('Action not advertised');
      await action.browser_completion;
      return window.PBGuiAI.collectContext({include_controls:false});
    }"""
    context = AIChatService._validate_page_context(page.evaluate(dispatch, action))
    receipt = context['result_filters']
    assert receipt['selected'] == receipt['selected_liquidated'] == receipt['liquidated'] == 399
    assert receipt['matched'] == 1199 and receipt['name'] == 'run-'
    expected = {row['path'] for row in data[1:] if row.get('liquidated') is True}
    assert set(page.evaluate('getSelectedResults()')) == expected
    assert page.locator('#results-list tr.selected button').count() < 399
    assert page.locator('#compare-chart-area').is_hidden()
    page.reload()
    page.wait_for_function('!_resultsReadController && results.length === 1200')
    assert set(page.evaluate('getSelectedResults()')) == expected
    page.locator('#results-filter').fill('run-1199')
    empty = page.evaluate(dispatch, action)['result_filters']
    assert empty['selected'] == empty['liquidated'] == 0
    page.locator('#results-filter').fill('')
    assert page.evaluate('getSelectedResults()') == []
    assert not app.unexpected and not app.errors


def test_pending_liquidation_selection_respects_manual_changes(result_page):
    """A delayed result page must neither select a partial list nor replace a newer selection."""
    app, rows = result_page
    page = app.page
    page.wait_for_function('!_resultsReadController')
    pending = []
    page.route('**/api/backtest-v9/results[?]*', pending.append)
    page.evaluate("""() => {
      loadResults('', {keepVisible:true,queueUpdate:true});
      const action = {type:'page.perform_action', target:{page_key:'v9_backtest'},
        payload:{action:'select_liquidated_results',entity:{kind:'backtest_results',name:'results'}}};
      const event = new CustomEvent('pbgui:ai-ui-action',{cancelable:true,detail:action});
      window.dispatchEvent(event);
      if (!event.defaultPrevented || !action.browser_completion) throw Error('Missing pending selection');
      window.selectionDone = action.browser_completion;
    }""")
    page.locator('#results-list tr[data-path] td').first.click()
    selected = page.evaluate('getSelectedResults()')
    assert len(selected) == 1
    pending.pop().fulfill(json={'results': [dict(row, liquidated=True) for row in rows]})
    page.evaluate('window.selectionDone.then(() => true)')
    assert page.evaluate('getSelectedResults()') == selected
    assert not app.errors


def test_exact_selected_and_liquidated_views(result_page):
    """Show 34 selected rows among 49 high-drawdown rows without inferring liquidation."""
    from backend.ai.ai_capabilities import AICapabilityService
    from backend.ai.ai_chat import AIChatService

    app, rows = result_page
    page = app.page
    page.wait_for_function('!_resultsReadController')
    data = [dict(rows[0], result_name=f'run-{i}', path=f'/fixture/{i}',
                 liquidated=i < 34, drawdown_worst=.99 if i < 49 else .1) for i in range(6392)]
    page.route('**/api/backtest-v9/results[?]*', lambda route: route.fulfill(json={'results': data}))
    page.evaluate("loadResults('').then(() => true)")

    def perform(action, value=None):
        """Send the same typed semantic action used by the AI drawer and validate the receipt."""
        payload = AICapabilityService._perform_page_action(dict(page_key='v9_backtest',
            action=action, entity_kind='backtest_results', entity_name='results', value=value))['ui_action']
        context = page.evaluate("""async action => {
          const event = new CustomEvent('pbgui:ai-ui-action', {cancelable:true, detail:action});
          window.dispatchEvent(event);
          if (!event.defaultPrevented) throw action.browser_error || Error('Missing page action');
          await action.browser_completion;
          return window.PBGuiAI.collectContext({include_controls:false});
        }""", payload)
        return AIChatService._validate_page_context(context)['result_filters']

    assert perform('select_liquidated_results')['selected'] == 34
    assert perform('set_result_filters', '{"metrics":[{"metric":"drawdown_worst","op":">=","value":0.95}]}')['matched'] == 49
    receipt = perform('set_result_filters', '{"show":"selected"}')
    assert receipt['state']['show'] == 'selected' and len(receipt['state']['metrics']) == 1
    assert receipt['loaded'] == 6392 and receipt['matched'] == receipt['selected'] == 34
    assert page.locator('#results-list tr[data-path]:not(.selected)').count() == 0
    expect(page.locator('#results-filters-toggle')).to_have_text('Filters (2)')
    page.reload()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(34)
    page.locator('#results-filters-toggle').click()
    show = page.locator('#results-show-filter')
    expect(show).to_have_value('selected')
    page.locator('#results-list tr[data-path] td').first.click()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(33)
    show.select_option('liquidated')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(34)
    assert page.locator('#results-list tr[data-path]:not(.selected)').count() == 1
    assert perform('read_result_filters')['state']['show'] == 'liquidated'
    page.locator('#results-reset-filters').click()
    expect(show).to_have_value('all')
    assert page.evaluate('getSelectedResults().length') == 33
    assert page.locator('#results-list tr[data-path]').count() == 6392
    show.select_option('selected')
    page.evaluate('deselectAllResults()')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(0)
    assert perform('set_result_filters', '{"show":"all"}')['matched'] == 6392
    assert not app.errors and not app.unexpected


def test_selected_only_restores_local_paths_without_exposing_them_to_ai():
    """PB7/8 filter storage restores exact identities without adding paths to getState."""
    source = (ROOT / 'frontend/js/editor_shared.js').read_text() + (ROOT / 'frontend/js/backtest_result_filters.js').read_text()
    run_javascript(['-e', source + """
    const assert = browserAssert, host = document.createElement('div');
    document.body.append(host);
    let paths = new Set(['/one']);
    const options = {key:'view-test', metrics:()=>[], active:()=>true, changed:()=>{},
      reset:()=>{}, selection:()=>paths, persistSelection:true};
    const rows = [{path:'/one', liquidated:false}, {path:'/two', liquidated:true}];
    let controller = window.PBGuiResultFilters.create(host, options);
    controller.setState({show:'selected'});
    controller.destroy();
    paths = new Set();
    controller = window.PBGuiResultFilters.create(host, options);
    assert.deepEqual(controller.apply(rows, false), [rows[0]]);
    assert.equal('selectedPaths' in controller.getState(), false);
    controller.setState({show:'liquidated'});
    assert.deepEqual(controller.apply(rows, false), [rows[1]]);
    assert.deepEqual([...paths], ['/one']);
    host.querySelector('[aria-label="Remove Liquidated only"]').click();
    assert.deepEqual(controller.apply(rows, false), rows);
    controller.destroy();
    """], check=True)


@pytest.mark.parametrize('cached,version,show', [(True, 'both', 'selected'), (False, 'v8', 'liquidated')])
def test_queue_view_results_reveals_requested_config(result_page, cached, version, show):
    """A direct Queue jump must show its result even after a restrictive Results view."""
    app, rows = result_page
    page = app.page
    target = dict(rows[0], config_name='binance_UNIV7', path='/fixture/new', liquidated=False)
    page.route('**/api/backtest-v9/results[?]*', lambda route: route.fulfill(json={'results': [target]}))
    for other in ('v7', 'v8'):
        page.route(f'**/api/backtest-{other}/results[?]*', lambda route: route.fulfill(json={'results': []}))
    page.wait_for_function('!_resultsReadController')
    page.locator('#results-list tr[data-path] td').first.click()
    previous = page.evaluate('getSelectedResults()')
    assert len(previous) == 1
    page.evaluate("""([target, version, show]) => {
        document.getElementById('results-version-filter').value = version;
        _applyResultsData([...results, target], '');
        window.backtestResultFilters.setState({show, coins:['OTHER'], scope:'holdout', period:'custom',
            from:'2099-01-01', metrics:[{metric:'gain',op:'>',value:'1000'}]});
    }""", [target, version, show])
    page.locator('#results-filter').fill('unrelated')
    page.locator('#sidebar [data-panel="queue"]').click()
    page.evaluate("""cached => {
        if (!cached) results = [];
        queueItems = [{name:'binance_UNIV7',filename:'finished',status:'complete',exchange:'binance'}];
        renderQueue();
    }""", cached)
    page.locator('#queue-list button[title="View Results"]').click()
    for reload in (False, True):
        if reload:
            page.reload()
        expect(page.locator('#results-list tr[data-path="/fixture/new"]')).to_be_visible()
        page.wait_for_function('!_resultsReadController')
        expect(page.locator('#results-list tr[data-path]')).to_have_count(1)
        expect(page.locator('#results-config-filter')).to_have_value('binance_UNIV7')
        expect(page.locator('#results-version-filter')).to_have_value('both' if version == 'both' else 'v9')
        expect(page.locator('#results-filter')).to_have_value('')
        expect(page.locator('#results-filters-toggle')).to_have_text('Filters')
        assert page.evaluate('getSelectedResults()') == []
        assert page.evaluate('Array.from(_selectedResultPaths)') == previous
    assert not app.errors and not app.unexpected


def test_coin_picker_exact_match_chips_and_reload(result_page):
    """A real multi-coin entry is discoverable independently of its config or result name."""
    app, rows = result_page
    page = app.page
    for row, coins in zip(rows, [['BTC', 'hype'], ['HYPE2'], ['HYPE'], ['ETH'], [], ['1000HYPE'], ['SOL'], None]):
        row.update(coins=coins, config_name='c10003_special')
    rows[1]['result_name'] = 'HYPE_in_name_only'
    page.evaluate("loadResults('').then(() => true)")
    page.locator('#results-filters-toggle').click()
    search = page.locator('#results-coins-filter .ms-input')
    search.click()
    search.fill('1000HY')
    page.keyboard.press('Enter')
    assert page.evaluate('backtestResultFilters.getState().coins') == []
    search.fill('HyPe')
    page.keyboard.press('Enter')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(2)
    assert page.evaluate('backtestResultFilters.getState().coins') == ['HYPE']
    expect(page.locator('#results-filter')).to_have_value('')
    search.fill('eth')
    page.locator('#results-coins-filter .ms-option[data-val="ETH"]').click()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(3)
    page.locator('#results-filters-close').click()
    page.reload()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(3)
    expect(page.locator('#results-filters-toggle')).to_have_text('Filters (2)')
    page.locator('[aria-label="Remove Coin ETH"]').click()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(2)
    page.locator('#results-filter').fill('full_a')
    expect(page.locator('#results-list tr[data-path]')).to_have_count(1)
    page.locator('#results-reset-filters').click()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(8)
    assert page.evaluate('backtestResultFilters.getState().coins') == []
    assert not app.errors and not app.unexpected


def test_coin_filter_mixed_versions_and_ai_receipt(result_page):
    """Apply exact coin membership to every generation, including hashed validation groups."""
    from backend.ai.ai_chat import AIChatService

    app, rows = result_page
    page = app.page
    page.wait_for_function('!_resultsReadController')
    mixed = [dict(rows[i], backtest_version=version, config_name='adf89210', coins=['BTC', 'HyPe'])
             for i, version in enumerate(('v7', 'v8', 'v9'))]
    page.evaluate("""data => {
        document.getElementById('results-version-filter').value='both';
        _applyResultsData(data, '');
    }""", mixed + [dict(rows[4], coins=['HYPEUSDT']), dict(rows[5], coins=['xyz::HYPE'])])
    script = """patch => {
      const payload={action:patch ? 'set_result_filters' : 'read_result_filters',
        entity:{kind:'backtest_results',name:'results'}};
      if (patch) payload.value=JSON.stringify(patch);
      const action={type:'page.perform_action', target:{page_key:'v9_backtest'}, payload};
      const event=new CustomEvent('pbgui:ai-ui-action',{cancelable:true,detail:action});
      window.dispatchEvent(event);
      return {accepted:event.defaultPrevented, context:PBGuiAI.collectContext({include_controls:false})};
    }"""
    applied = page.evaluate(script, {'coins': ['hype', 'HYPE']})
    assert applied['accepted']
    receipt = AIChatService._validate_page_context(applied['context'])['result_filters']
    assert receipt['state']['coins'] == ['HYPE']
    assert receipt['matched'] == 3 and receipt['loaded'] == 5
    assert page.evaluate(script, None)['context']['result_filters'] == receipt
    invalid = page.evaluate(script, {'coins': ['../bad'], 'show': 'selected'})
    assert not invalid['accepted'] and invalid['context']['result_filters'] == receipt
    assert page.evaluate(script, {'scope': 'full'})['context']['result_filters']['state']['coins'] == ['HYPE']
    assert page.evaluate(script, {'coins': [], 'scope': 'all'})['context']['result_filters']['matched'] == 5
    assert not app.errors and not app.unexpected


def test_coin_choices_follow_progressive_results_without_losing_input(result_page):
    """Large batches update suggestions in place without resetting the active search."""
    app, _ = result_page
    page = app.page
    page.wait_for_function('!_resultsReadController')
    page.locator('#results-filters-toggle').click()
    search = page.locator('#results-coins-filter .ms-input')
    search.click()
    search.fill('HYP')
    page.evaluate("""() => {
      const base = results[0];
      const coins = Array.from({length: 40}, (_, idx) => 'COIN' + idx);
      const batch = Array.from({length: 6392}, (_, idx) => ({...base,
        path:'/fixture/coin/' + idx, result_name:'hash' + idx,
        coins:idx === 6391 ? ['BTC', 'HYPER'] : coins}));
      _applyResultsData(batch, '');
    }""")
    expect(search).to_be_focused()
    expect(search).to_have_value('HYP')
    expect(page.locator('#results-coins-filter .ms-option')).to_have_count(1)
    expect(page.locator('#results-coins-filter .ms-option')).to_have_text('HYPER')
    page.evaluate("""() => {
      const option = document.querySelector('#results-coins-filter .ms-option');
      let start;
      option.addEventListener('mousedown', () => {start = performance.now();}, {capture:true});
      option.addEventListener('mousedown', () => {window.coinMs = performance.now() - start;});
    }""")
    page.locator('#results-coins-filter .ms-option').click()
    expect(page.locator('#results-list tr[data-path]')).to_have_count(1)
    assert page.locator('#results-list tr[data-path]').get_attribute('data-path') == '/fixture/coin/6391'
    elapsed = page.evaluate('window.coinMs')
    print(f'Coin selection with 6392 results took {elapsed:.1f} ms')
    assert elapsed < 100
    assert not app.errors and not app.unexpected
