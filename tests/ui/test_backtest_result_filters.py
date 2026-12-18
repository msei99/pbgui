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
    source = (ROOT / 'frontend/js/backtest_result_filters.js').read_text()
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
    from ai_chat import AIChatService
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
    page.locator('[aria-label="Remove Last 2 days"]').click()
    page.locator('[aria-label="Remove Combined / full range"]').click()
    expect(toggle).to_have_text('Filters (7)')
    page.reload()
    expect(panel).to_be_hidden()
    expect(toggle).to_have_text('Filters (7)')
    assert page.evaluate('window.backtestResultFilters.getState().period') == 'all'
    assert page.evaluate('window.backtestResultFilters.getState().scope') == 'all'
    assert not app.errors and not app.unexpected
