"""Real shared PB8/PB9 Loop report navigation using only intercepted synthetic data."""
import json
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize('runtime,width,locale', [('v8', 1200, 'en-US'), ('v9', 1200, 'de-DE'), ('v9', 740, 'de-CH')])
def test_loop_run_changes_backtests_native_metrics_and_draft(runtime, width, locale):
    """Expose run tabs, preserve adjacent-round diffs on reload and open the right backtest editor."""
    browser_api = __import__('browser_driver')
    source = (ROOT / 'frontend/v7_optimize.html').read_text()
    backtest = (ROOT / 'frontend/v7_backtest.html').read_text()
    for key, value in {'API_BASE': '/api/optimize-' + runtime, 'OPTIMIZE_VERSION': runtime,
                       'BACKTEST_VERSION': runtime, 'VERSION': 'test', 'SERIAL': '1',
                       'NAV_HASH': 'test', 'BASE_PREFIX': '', 'LIMITS_META': '{}',
                       'OPTIMIZE_NAV_TITLE': 'PB' + runtime[1:] + ' Optimize',
                       'OPTIMIZE_NAV_CURRENT': runtime + '_optimize'}.items():
        source = source.replace('%%' + key + '%%', value)
        backtest = backtest.replace('%%' + key + '%%', '/api/backtest-' + runtime if key == 'API_BASE' else value)
    backtest = backtest.replace('%%BACKTEST_LABEL%%', 'PB' + runtime[1:])
    identity = 'a' * 32
    goals = [{'goal': 'custom', 'metric': 'cagr_fraction_strategy_equity',
              'metrics': ['cagr_fraction_strategy_equity'], 'value': .4, 'direction': 'max'}]
    run = dict(id=identity, name='Synthetic Loop', status='running', phase='optimize', round=1,
               settings={'config_name': 'fixture', 'execution': 'cpu', 'goals': {}},
               created_at=1000, started_at=1000, deadline=2000000000, ended=False,
               view_revision='initial', updated_at=1000, observer_enabled=True, jobs=[], observer_jobs=[], history=[], cycles=[])
    for number in range(2):
        run['cycles'].append(dict(round=number, status='validated', ai_evaluated=True,
                                  duration_seconds=60, backtests=1, completed_backtests=1,
                                  goals=goals, observations=[], reason='Measured decision'))
        run['jobs'].append(dict(operation=str(number + 1) * 32, round=number, kind='optimizer',
                                name='Optimizer ' + str(number + 1), status='completed',
                                reason='Changed TWE search range', log_available=False))
        run['jobs'].append(dict(operation=str(number + 3) * 32, round=number, kind='validation',
                                name='Comparison ' + str(number + 1), status='complete', log_available=True,
                                run_started_at=[1738454400, 1738281600][number],
                                ended_at=[1738454460, 1738281660][number]))
        metric = 'cagr_fraction_strategy_equity' if runtime == 'v9' else 'adg_usd'
        run['cycles'][-1]['observations'] = [{
            'operation': str(number + 3) * 32,
            'assessment': {'score': [10, 20][number], 'goals': [
                {'metric': metric, 'value': [644.311234567, 644.311234569][number]},
                {'metric': 'drawdown_max_fraction_strategy_equity', 'value': [.1, .2][number]}]}}]
        for offset, kind in enumerate(('observer_holdout', 'observer_full_range')):
            run['observer_jobs'].append(dict(operation=str(number + 5 + offset * 2) * 32,
                name='evaluation_' + str(number + 5 + offset * 2),
                round=number, kind=kind, candidate_id='candidate_' + str(number), status='complete',
                simulation_complete=True, report_done=True, log_available=True, ai_selected=True,
                metrics={'cagr': .4, 'gain': [1.4, 2.5][number], 'drawdown': .2}, windows=[]))
    run['jobs'].append(dict(operation='9'*32, round=10, kind='validation', name='Missing metrics',
                            status='complete', run_started_at=0, ended_at=0, log_available=False))
    calls, errors, result_reads, equity_reads = [], [], [], []
    bundle = {'config': {'config_version': runtime + '.0.0', 'backtest': {'start_date': '2026-01-01'}},
              'override_configs': {'HYPE': {'fixture': True}}, 'name': 'selected_backtest'}
    with browser_api.sync_browser() as driver:
        browser = driver.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': width, 'height': 900}, locale=locale)
            page.set_default_timeout(9000)
            page.on('pageerror', lambda error: errors.append(str(error)))

            def serve(route):
                """Fulfil every request locally; record handoffs instead of starting work."""
                parsed = urlparse(route.request.url)
                path = parsed.path
                if path == '/api/optimize-' + runtime + '/main_page' and 'opt_draft_id' in parse_qs(parsed.query):
                    route.fulfill(body='<title>Optimizer draft fixture</title>', content_type='text/html')
                elif path == '/audit' or path == '/api/optimize-' + runtime + '/main_page':
                    body = source.replace('navCurrent: "' + runtime + '_optimize"', 'navCurrent: "dashboards"') if path == '/audit' else source
                    route.fulfill(body=body, content_type='text/html')
                elif path == '/api/backtest-' + runtime + '/main_page':
                    route.fulfill(body='<title>Backtest editor fixture</title>' if 'opt_draft_id' in parse_qs(parsed.query) else backtest, content_type='text/html')
                elif path == '/api/backtest-' + runtime + '/results':
                    name = parse_qs(parsed.query).get('name', [''])[0]
                    result_reads.append(name)
                    assert name.startswith('evaluation_'), 'Loop comparison must not scan all results'
                    route.fulfill(json={'results': [{'path': name + '/result', 'config_name': name,
                        'exchange': 'bybit', 'analysis': {}}]})
                elif path == '/api/backtest-' + runtime + '/results/equity':
                    equity_reads.append(parse_qs(parsed.query)['path'][0])
                    route.fulfill(body='datetime,usd_total_balance,usd_total_equity\n2020-01-01,1000,1000\n2020-01-02,1100,1090\n', content_type='text/csv')
                elif path.startswith('/app/'):
                    asset = (ROOT / 'frontend' / path.removeprefix('/app/')).resolve()
                    assert asset.is_relative_to(ROOT / 'frontend')
                    route.fulfill(body=asset.read_bytes() if asset.is_file() else b'',
                                  content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
                elif path.endswith('/loops'):
                    summary = {key: value for key, value in run.items() if key not in {'jobs', 'observer_jobs', 'cycles', 'history'}}
                    route.fulfill(json={'loops': [{**summary, 'summary_only': True,
                        'jobs': [], 'observer_jobs': [], 'cycles': [], 'history': [], 'best': None}]})
                elif path.endswith('/loops/configs'):
                    route.fulfill(json={'configs': []})
                elif path.endswith('/loops/options'):
                    route.fulfill(json={'configs': ['fixture'], 'profiles': [], 'providers': {}, 'presets': []})
                elif path.endswith('/diff'):
                    calls.append(('diff', parse_qs(parsed.query)))
                    route.fulfill(json={'fields': [{'path': 'optimize.bounds.global.risk.total_wallet_exposure_limit_ratio',
                                                   'before': [.5, 4], 'after': [.5, 8]}], 'truncated': False})
                elif path.endswith('/training-gains'):
                    operations = route.request.post_data_json['operations']
                    assert runtime == 'v9' and len(operations) <= 4
                    calls.append(('gains', operations))
                    route.fulfill(json={'gains': {operation: {'3' * 32: 2.5, '4' * 32: 1.4}.get(operation)
                                                   for operation in operations}})
                elif path.endswith('/backtest-config'):
                    calls.append(('bundle', route.request.post_data_json))
                    route.fulfill(json=bundle)
                elif path.endswith('/deep-search-config'):
                    calls.append(('optimizer', route.request.post_data_json))
                    route.fulfill(json={**bundle, 'name': 'selected_optimizer',
                                        **({'draft_id': 'owned-draft'} if runtime == 'v9' else {})})
                elif path.endswith('/optimize-draft'):
                    calls.append(('draft', route.request.post_data_json))
                    route.fulfill(json={'draft_id': 'owned-draft'})
                elif path.startswith('/api/optimize-' + runtime + '/loops/' + identity):
                    route.fulfill(json=run)
                else:
                    route.fulfill(json={})

            page.route('**/*', serve)
            page.route_web_socket('**/*', lambda socket: socket.on_message(lambda message: None))
            page.goto('http://pbgui.test/audit')
            page.locator('.nav-group-btn[data-group="pb' + runtime + '"]').click()
            page.locator('.nav-item[data-page="' + runtime + '_optimize"]').click()
            page.wait_for_url('**/api/optimize-' + runtime + '/main_page')
            page.goto('http://pbgui.test/api/optimize-' + runtime + '/main_page?loop_id=' + identity + '&loop_view=run&loop_tab=changes&loop_cycle=1#loops-queue')
            try:
                page.locator('#loop-diff-round').wait_for(state='visible')
            except browser_api.TimeoutError:
                pytest.fail(str({'errors': errors, 'state': page.evaluate("({api:typeof API_BASE,adapter:typeof optimizeEditorAdapter,state:typeof state, scripts:Array.from(document.scripts).filter(s=>s.textContent.includes('var API_BASE')).map(s=>s.textContent.slice(0,1600))})"), 'body': page.locator('body').inner_text()[-2000:]}))
            page.wait_for_function("document.querySelector('#loop-report-body').textContent.includes('total_wallet_exposure')")
            assert calls[-1] == ('diff', {'operation': ['2' * 32], 'baseline': ['1' * 32]})
            assert page.locator('#loop-diff-round').input_value() == '1'
            page.locator('#loop-diff-round').select_option('0')
            page.wait_for_function("new URL(location.href).searchParams.get('loop_cycle')==='0'")
            page.wait_for_function("document.querySelector('#loop-report-body').textContent.includes('total_wallet_exposure')")
            assert calls[-1] == ('diff', {'operation': ['1' * 32], 'baseline': ['initial']})
            page.locator('#loop-diff-round').select_option('1')
            page.wait_for_function("new URL(location.href).searchParams.get('loop_cycle')==='1'")
            page.reload()
            page.locator('#loop-diff-round').wait_for(state='visible')
            assert page.locator('#loop-diff-round').input_value() == '1'
            page.locator('#loop-report-tab-backtests').click()
            assert page.locator('#loop-report-body').get_by_role('button', name='Open as backtest', exact=True).count() == 3
            training = page.locator('#loop-report-body table').nth(1)
            formatted_growth = {'en-US': '64,431.1 %', 'de-DE': '64.431,1 %', 'de-CH': '64’431.1 %'}
            if runtime == 'v9':
                page.wait_for_function("document.querySelector('#loop-report-body').textContent.includes('2,5 ×')||document.querySelector('#loop-report-body').textContent.includes('2.5 ×')")
                training.get_by_role('button', name='Gain', exact=True).click()
                assert training.locator('tbody tr').first.get_attribute('data-report-index') == '1'
                training.get_by_role('button', name='Gain ↑', exact=True).click()
                assert training.locator('tbody tr').first.get_attribute('data-report-index') == '0'
                assert training.locator('tbody tr').last.get_attribute('data-report-index') == '2'
                assert any(call[0] == 'gains' for call in calls)
            else:
                assert not any(call[0] == 'gains' for call in calls)
            displayed_growth = training.locator('tbody tr').first.locator('td').nth(7 if runtime == 'v9' else 6).inner_text()
            # Chromium/ICU versions use either apostrophe glyph for Swiss grouping.
            assert displayed_growth.replace("'", '’') == formatted_growth[locale]
            growth = 'CAGR' if runtime == 'v9' else 'ADG'
            training.get_by_role('button', name=growth, exact=True).click()
            assert training.locator('tbody tr').first.get_attribute('data-report-index') == '0'
            training.get_by_role('button', name=growth + ' ↑', exact=True).click()
            # These values have the same formatted percentage; sort full precision.
            assert training.locator('tbody tr').first.get_attribute('data-report-index') == '1'
            assert training.locator('tbody tr').last.get_attribute('data-report-index') == '2'
            training.get_by_role('button', name='Started', exact=True).click()
            # 31 January precedes 2 February regardless of displayed date format.
            assert training.locator('tbody tr').first.get_attribute('data-report-index') == '1'
            assert training.locator('tbody tr').last.get_attribute('data-report-index') == '2'
            training.get_by_role('button', name='Finished', exact=True).click()
            assert training.locator('tbody tr').first.get_attribute('data-report-index') == '1'
            assert training.locator('tbody tr').last.get_attribute('data-report-index') == '2'
            training.get_by_role('button', name='Score', exact=True).click()
            assert training.locator('tbody tr').first.get_attribute('data-report-index') == '0'
            training.get_by_role('button', name='Drawdown', exact=True).click()
            assert training.locator('tbody tr').first.get_attribute('data-report-index') == '0'
            training.get_by_role('button', name='Drawdown ↑', exact=True).click()
            assert training.locator('tbody tr').first.get_attribute('data-report-index') == '1'
            assert training.locator('tbody tr').last.get_attribute('data-report-index') == '2'
            page.reload()
            training = page.locator('#loop-report-body table').nth(1)
            training.get_by_role('button', name='Drawdown ↓', exact=True).wait_for(state='visible')
            assert training.locator('tbody tr').first.get_attribute('data-report-index') == '1'
            page.locator('#loop-report-body').get_by_role('button', name='Holdout and Full Time Range results').click()
            assert '40 %' in page.locator('#loop-report-body').inner_text() if runtime == 'v9' else '1.4 ×' in page.locator('#loop-report-body').inner_text()
            table = page.locator('#loop-report-body table').first
            # A background report update must reach an already open PB9/PB8 dialog.
            for job in run['observer_jobs']:
                job['metrics']['gain'] = 3.5
            run.update(view_revision='gain-updated', updated_at=1001)
            page.wait_for_function("Array.from(document.querySelectorAll('#loop-report-body tbody tr')).some(row => /3[.,]5 ×/.test(row.textContent))")
            for job in run['observer_jobs']:
                job['metrics']['gain'] = 1.4 if job['round'] == 0 else 2.5
            run.update(view_revision='gain-restored', updated_at=1002)
            page.wait_for_function("Array.from(document.querySelectorAll('#loop-report-body tbody tr')).some(row => /2[.,]5 ×/.test(row.textContent))")
            table.get_by_role('button', name='Gain', exact=True).click()
            assert '1.4 ×' in table.locator('tbody tr').first.inner_text().replace(',', '.')
            table.get_by_role('button', name='Gain ↑', exact=True).click()
            assert '2.5 ×' in table.locator('tbody tr').first.inner_text().replace(',', '.')
            for kind in ('observer_holdout', 'observer_full_range'):
                assert page.locator('#loop-evaluation-compare-' + kind).is_disabled()
            assert page.locator('#loop-report-body').get_by_role('button', name='Compare all Full Time Ranges', exact=True).count() == 0
            table.locator('tbody tr').nth(0).click()
            table.locator('tbody tr').nth(1).click(modifiers=['Control'])
            assert not page.locator('#loop-evaluation-compare-selected').is_disabled()
            # The two top rows have different report kinds: neither typed action
            # may silently compare the unselected reports of its kind.
            for kind in ('observer_holdout', 'observer_full_range'):
                control = page.locator('#loop-evaluation-compare-' + kind)
                assert control.is_disabled() and control.inner_text().endswith('(1)')
            page.locator('#loop-evaluation-compare-selected').click()
            page.wait_for_url('**/api/backtest-' + runtime + '/main_page?**')
            comparison = parse_qs(urlparse(page.url).query)
            assert comparison['result_loop'] == [identity]
            assert comparison['result_compare'] == ['1']
            assert comparison['result_evaluation'] == ['selected']
            assert len(comparison['result_selection'][0]) == 32
            page.wait_for_function("results.length===2 && document.querySelector('#compare-chart-div')?.data?.length===4")
            assert set(result_reads) == {job['name'] for job in run['observer_jobs'] if job['round'] == 1}
            assert page.evaluate('results.every(item=>item.backtest_version===' + repr(runtime) + ')')
            # Real pointer hovering must identify one curve, including its full name.
            chart = page.locator('#compare-chart-div')
            # Scroll to a rendered data point, since the chart can exceed the viewport.
            marker = chart.locator('.scatterlayer .trace').first.locator('.point').nth(1)
            marker.scroll_into_view_if_needed()
            point = marker.bounding_box()
            page.mouse.move(point['x'] + point['width'] / 2, point['y'] + point['height'] / 2)
            page.wait_for_function("document.querySelector('#compare-chart-div')._hoverdata?.length===1")
            assert chart.locator('.hoverlayer g.hovertext').count() == 1
            hovered_name = chart.evaluate('node=>node._hoverdata[0].data.name')
            assert hovered_name in chart.locator('.hoverlayer').text_content()
            page.goto('http://pbgui.test' + comparison['loop_return'][0])
            page.locator('#loop-evaluation-compare-selected').wait_for(state='visible')
            table = page.locator('#loop-report-body table').first
            while table.locator('tbody tr:not(.selected)').count():
                table.locator('tbody tr:not(.selected)').first.click()
            for kind in ('observer_holdout', 'observer_full_range'):
                control = page.locator('#loop-evaluation-compare-' + kind)
                assert control.is_enabled() and control.inner_text().endswith('(2)')
                control.click()
                page.wait_for_url('**/api/backtest-' + runtime + '/main_page?**')
                typed = parse_qs(urlparse(page.url).query)
                assert typed['result_evaluation'] == ['selected']
                targets = page.evaluate("key => JSON.parse(sessionStorage.getItem('pbgui.loopEvaluationTargets'))[key].operations", arg=typed['result_selection'][0])
                assert set(targets) == {job['operation'] for job in run['observer_jobs'] if job['kind'] == kind}
                page.wait_for_function("results.length===2 && document.querySelector('#compare-chart-div')?.data?.length===4")
                assert set(page.evaluate('results.map(item=>item.config_name)')) == {job['name'] for job in run['observer_jobs'] if job['kind'] == kind}
                page.reload()
                page.wait_for_function("results.length===2 && document.querySelector('#compare-chart-div')?.data?.length===4")
                page.goto('http://pbgui.test' + typed['loop_return'][0])
                page.locator('#loop-evaluation-compare-' + kind).wait_for(state='visible')
                page.reload()
                page.wait_for_function("document.querySelector('#loop-evaluation-compare-selected').textContent==='Compare selected (4)'")
            # Clear the selection for the existing single-candidate handoffs.
            table = page.locator('#loop-report-body table').first
            while table.locator('tbody tr.selected').count():
                table.locator('tbody tr.selected').first.click()
            page.locator('#loop-report-body').get_by_role('button', name='Open as backtest', exact=True).first.click()
            page.wait_for_url('**/api/backtest-' + runtime + '/main_page?**')
            assert 'opt_draft_id=owned-draft' in page.url
            assert ('draft', {'config': bundle['config'], 'override_configs': bundle['override_configs']}) in calls
            page.goto('http://pbgui.test' + comparison['loop_return'][0])
            direct = page.get_by_role('button', name='Optimize until stagnation', exact=True)
            direct.wait_for(state='visible')
            table = page.locator('#loop-report-body table').first
            table.locator('tbody tr').first.click()
            assert not direct.is_disabled()
            direct.click()
            page.wait_for_url('**/api/optimize-' + runtime + '/main_page?opt_draft_id=owned-draft&**')
            assert parse_qs(urlparse(page.url).query)['draft_name'] == ['selected_optimizer']
            assert any(kind == 'optimizer' and payload['operation'] in
                       {job['operation'] for job in run['observer_jobs']} for kind, payload in calls)
            assert not errors, errors
        finally:
            browser.close()
