"""Offline browser exercise of the mounted Optimize page and performance exports."""
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import Request
from browser_driver import sync_browser


def test_vast_report_navigation():
    """Exercise menu, mounted API, selection and downloads with no provider access."""
    from api.optimize_v9 import engine
    frontend = Path(__file__).resolve().parents[1] / 'frontend'
    html = engine.main_page(Request({'type':'http','root_path':'/mounted'})).body.decode()
    calls = []
    row = dict(id='a'*32, fingerprint='f'*64, config_name='Offline experiment',
               hardware={'gpu_name':'RTX 4080'}, workload={'runtime':'pb9'}, status='completed')
    with sync_browser() as runner:
        browser = runner.chromium.launch()
        page = browser.new_page()

        def route(item):
            """Serve only the real local assets, rendered page and synthetic API data."""
            path = urlsplit(item.request.url).path
            calls.append(path)
            if path == '/mounted/start':
                item.fulfill(content_type='text/html', body="""<nav id="topnav"></nav>
                <script>window.PBGUI_NAV_CONFIG={current:'v9_run',basePrefix:'/mounted',apiBase:'/mounted/api/run-v9'};</script>
                <script src="/mounted/app/pbgui_nav.js"></script>""")
            elif path == '/mounted/api/optimize-v9/main_page':
                item.fulfill(content_type='text/html', body=html)
            elif path.startswith('/mounted/app/'):
                file = (frontend / path.split('/app/')[1]).resolve()
                if file.is_relative_to(frontend) and file.is_file():
                    item.fulfill(path=str(file))
                else:
                    item.fulfill(status=404, body='')
            elif path == '/mounted/api/vast-v9/fragment':
                item.fulfill(content_type='text/html',body=(frontend/'vast.html').read_text())
            elif path == '/mounted/api/vast-v9/performance':
                item.fulfill(json={'runs':[row], 'total':1})
            elif path == '/mounted/api/vast-v9/performance/export':
                item.fulfill(json={'content':'Sample'})
            else:
                item.fulfill(json={})

        page.route('**/*', route)
        page.goto('http://offline.test/mounted/start')
        page.wait_for_function("() => !!document.querySelector('[data-page=v9_optimize]')", timeout=5000)
        page.locator('[data-group=pbv9]').first.click(timeout=3000)
        page.locator('[data-page=v9_optimize]').first.click(timeout=3000)
        page.wait_for_function("() => !document.getElementById('nav-vast')?.hidden && !!document.querySelector('[data-vast-view=performance]')", timeout=5000)
        page.locator('#nav-vast').click(timeout=3000)
        page.locator('[data-vast-view=performance]').click(timeout=3000)
        page.locator('#performance-rows tr[data-run]').click(timeout=3000)
        for key in ('html','csv','report'):
            page.locator('#performance-'+key).click(timeout=3000)
            page.wait_for_function("() => document.querySelector('#performance-status').textContent.includes('exported')", timeout=3000)
        assert calls.count('/mounted/api/vast-v9/performance/export') == 3
        assert '/mounted/api/optimize-v9/main_page' in calls
        page.locator('#performance-filter').fill('Offline')
        page.reload()
        page.wait_for_function("() => !!document.querySelector('#performance-rows tr.selected')", timeout=5000)
        assert page.locator('#performance-filter').input_value() == 'Offline'
        assert page.evaluate("() => location.hash") == '#vast-performance'
        page.locator('#pbgui-guide-btn').click(timeout=3000)
        page.wait_for_function("() => !!document.querySelector('#pbgui-shared-help-ovl.visible')", timeout=3000)
        assert page.evaluate("() => location.hash") == '#vast-performance'
        page.locator('#pbgui-shared-help-close').click(timeout=3000)
        for width, sidebar in ((1440,160),(1440,420),(740,160)):
            page.set_viewport_size({'width':width,'height':850})
            page.evaluate('''width => document.querySelector('#sidebar').style.setProperty(
                'width',width+'px','important')''', sidebar)
            assert page.evaluate('''() => [...document.querySelectorAll('#vast-settings-nav button, #vast-performance-actions button')]
                .every(b => b.scrollWidth <= b.clientWidth + 1)''')
        browser.close()


def test_compact_tuning_event_survives_updates():
    """Render the most recent event without an expandable cell for legacy data."""
    with sync_browser() as runner:
        browser = runner.chromium.launch()
        page = browser.new_page()
        page.set_content('<div id="pool"></div>')
        page.add_script_tag(path=str(Path('frontend/js/vast_gpu_compare.js').resolve()))
        for action in ('trial', 'accepted'):
            page.evaluate("""action => {
              const comparison = {tuning:action,target:5120,scenarios:[{scenario:1}]};
              PBGuiGpuCompare.render(document.querySelector('#pool'),
                ['a','b'].map(id=>({job:{id,throughput:{comparison}}})));
            }""", action)
            assert page.locator('#pool td details').count() == 0
            assert action.title() in page.locator('#pool').inner_text()
        browser.close()
