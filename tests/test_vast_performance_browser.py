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


def test_gpu_replays_before_tuning_keep_columns_aligned():
    """Keep three workloads aligned as replays, batch sizes and history change."""
    with sync_browser() as runner:
        browser = runner.chromium.launch()
        page = browser.new_page()
        page.set_content('<div id="pool"></div>')
        page.add_style_tag(path=str(Path('frontend/css/vast.css').resolve()))
        page.add_script_tag(path=str(Path('frontend/js/vast_gpu_compare.js').resolve()))
        render = """tuning => PBGuiGpuCompare.render(document.querySelector('#pool'),
          ['RTX 5080','RTX 5060 Ti','RTX 4070S Ti'].map((gpu_name,i)=>({job:{
            id:String(i),config_name:'sample_strategy',hardware:{gpu_name,machine_id:12345+i},
            valid_results:[{valid:0,checked:85},{valid:23,checked:999},{valid:1057,checked:1056}][i],
            throughput:{replay:{id:i+9,percent:i*25,sampled_at:10},comparison:{
              workload:String(i),batch:[85,1024,1056][i],completed:1024,
              tuning:i===1?tuning:null,target:2048,
              blocks:Array.from({length:i*10},(_,generation)=>({
                generation,size:1024,rate:95,seconds:600,at:i===2?11:9}))
            }}}})))"""
        page.set_viewport_size(dict(width=2600, height=900))
        page.evaluate(render, None)
        panel = page.locator('#pool')
        assert 'Replay 9 · 0%' in panel.inner_text()
        assert 'Replay 10 · 25%' in panel.inner_text()
        assert 'Gen 19 complete' in panel.inner_text()
        assert '0 / 85' in panel.inner_text() and '23 / 999' in panel.inner_text()
        assert '1057 /' not in panel.inner_text().replace(',', '')
        assert panel.evaluate("""node => new Set([...node.querySelectorAll('tr')].map(row=>
            JSON.stringify([...row.cells].map(c=>c.getBoundingClientRect().right)))).size === 1""")
        page.set_viewport_size(dict(width=650, height=800))
        panel.locator('.gc-scroll').evaluate('node=>node.scrollLeft=130')
        page.evaluate(render, 'trial')
        assert 'Trial' in panel.inner_text() and 'Replay 10' not in panel.inner_text()
        assert panel.locator('.gc-scroll').evaluate('node=>node.scrollLeft') == 130
        browser.close()
