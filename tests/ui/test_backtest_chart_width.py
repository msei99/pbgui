"""Real Plotly sizing regressions on the offline shared Backtest page."""

from urllib.parse import urlparse

import pytest

from browser_driver import expect
from tests.ui.test_backtest_v9_browser import backtest


@pytest.mark.parametrize('viewport_width', [1440, 3840])
def test_hidden_result_chart_fills_available_width_without_resetting_view(backtest, viewport_width):
    """Late hidden plots recover on return and follow sidebar widths without losing zoom."""
    page = backtest.page
    page.set_viewport_size({'width': viewport_width, 'height': 1000})
    result = dict(path='width/combined/result', config_name='width', result_name='result',
                  backtest_version='v9', coins=['HYPE'], exchange_dir='bybit',
                  start_date='2025-01-01', end_date='2025-01-02')

    def respond(route):
        """Serve synthetic result data without accessing runtime files."""
        path = urlparse(route.request.url).path
        if path.endswith('/results'):
            route.fulfill(json={'results': [result], 'pagination': {'has_more': False, 'total': 1}})
        elif path.endswith('/equity'):
            route.fulfill(content_type='text/csv', body='timestamp,usd_total_balance,usd_total_equity\n'
                          '2025-01-01T00:00:00Z,1000,1000\n2025-01-02T00:00:00Z,1050,1100\n')
        elif path.endswith('/fills'):
            route.fulfill(content_type='text/csv', body='timestamp,symbol,pnl,fee_paid,balance,psize,pprice,type\n'
                          '2025-01-01T00:00:00Z,HYPE,0,0,1000,1,10,entry_long\n'
                          '2025-01-02T00:00:00Z,HYPE,10,0,1010,0,0,close_long\n')
        elif path.endswith('/price'):
            route.fulfill(json={'available': True, 'exchange': 'bybit', 'coin': 'HYPE',
                                'time': ['2025-01-01', '2025-01-02'], 'close': [10, 11]})
        else:
            route.fulfill(json={})

    page.route('**/api/backtest-v9/results**', respond)
    expect(page.locator('#cfg-name')).to_have_value('fixture')
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_run"]').click()
    page.locator('.nav-group-btn[data-group="pbv9"]').click()
    page.locator('.nav-item[data-page="v9_backtest"]').click()
    assert urlparse(page.url).path == '/api/backtest-v9/main_page'
    page.locator('#sidebar [data-panel="results"]').click()
    page.evaluate("""window.widthTestRender=renderBEChart;window.widthTestPending=[];
      renderBEChart=function(...args){window.widthTestPending.push(args);};""")
    page.locator('#results-list .icon-btn[data-action="view"]').click()
    page.wait_for_function('window.widthTestPending.length >= 2 && backtestReads.size === 0')
    page.locator('#sidebar [data-panel="configs"]').click()
    page.evaluate("""renderBEChart=window.widthTestRender;
      window.widthTestPending.forEach(args=>renderBEChart(...args));""")
    page.wait_for_function("document.getElementById('be-chart-0')._fullLayout !== undefined")
    page.locator('#sidebar [data-panel="results"]').click()

    fits = """Array.from(document.querySelectorAll('#results-charts .js-plotly-plot')).length === 4 &&
      Array.from(document.querySelectorAll('#results-charts .js-plotly-plot')).every(chart =>
        chart._fullLayout && Math.abs(chart._fullLayout.width-chart.clientWidth) <= 1 &&
        Math.abs(chart.querySelector('.svg-container').getBoundingClientRect().width-chart.clientWidth) <= 1)"""
    page.wait_for_function(fits)
    page.evaluate("""async () => {
      const chart=document.getElementById('be-chart-0');window.widthTestChart=chart;
      chart.style.height='460px';
      await Plotly.relayout(chart, {height:460,'yaxis.type':'log',
        'xaxis.range':['2025-01-01T06:00:00Z','2025-01-01T18:00:00Z']});
    }""")
    for key in ['Home', 'End']:
        page.locator('#sidebar-resize').focus()
        page.keyboard.press(key)
        page.wait_for_function(fits)
    for width in [720, 800, viewport_width]:
        page.set_viewport_size({'width': width, 'height': 1000})
        page.wait_for_function(fits)
    assert page.evaluate("""const chart=document.getElementById('be-chart-0');
      chart===window.widthTestChart && chart.layout.height===460 && chart.layout.yaxis.type==='log' &&
      chart.layout.xaxis.range[0]==='2025-01-01T06:00:00Z'""")
    page.evaluate("window.dispatchEvent(new Event('pagehide'))")
    assert page.evaluate('_resultChartSizeTargets.size') == 0
    page.evaluate("window.dispatchEvent(new Event('pageshow'))")
    page.wait_for_function('_resultChartSizeTargets.size === 4')
    page.locator('#sidebar-resize').focus()
    page.keyboard.press('Home')
    page.wait_for_function(fits)
    page.locator('#results-charts .chart-close-btn').first.click()
    page.wait_for_function('_resultChartSizeTargets.size === 0 && _resultChartSizeObserver === null && _resultChartRemovalObserver === null')
    assert backtest.errors == backtest.unexpected == []
