"""Exercise the real shared installer page without executing any install job."""
from urllib.parse import urlsplit

import pytest
from browser_driver import sync_browser
from setup.installer import web


def test_existing_master_defaults_to_detected_updates(tmp_path, monkeypatch):
    """Check versions, paths and update scope before submitting a simulated update."""
    status = {
        'installed': True, 'pb7_installed': True, 'pb8_installed': True, 'pb9_installed': True,
        'versions': {'pbgui': 'v2.18.2', 'pb7': 'befaa9b71', 'pb8': 'v8.2.1', 'pb9': 'v9.0.0-177-g6cbb0431a'},
    }
    monkeypatch.setattr(web, 'local_prerequisite_status', lambda: {'missing': []})
    monkeypatch.setattr(web, 'inspect_local_master_install', lambda _: dict(status))
    monkeypatch.setattr(web, 'default_local_install_dir', lambda: str(tmp_path))
    monkeypatch.setattr(web, 'default_local_master_name', lambda: 'fixture')
    html = web._html()
    submitted = []

    def serve(route):
        """Keep all installer actions and path checks inside the browser fixture."""
        path = urlsplit(route.request.url).path
        if path == '/':
            route.fulfill(content_type='text/html', body=html)
        elif path == '/api/local-master-status':
            route.fulfill(json=status)
        elif path == '/api/install':
            submitted.append(route.request.post_data_json)
            route.fulfill(json={'job_id': 'fixture'})
        elif path == '/api/status':
            route.fulfill(json={'id': 'fixture', 'status': 'running', 'logs': []})
        else:
            route.fulfill(status=404, body='')

    with sync_browser() as runner:
        browser = runner.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': 1280, 'height': 900})
            page.route('**/*', serve)
            page.goto('http://installer.test/')
            mode = page.locator('#install-mode')
            button = page.locator('#start-btn')
            info = page.locator('#local-master-status')
            assert mode.input_value() == 'local-update-all'
            assert button.inner_text() == page.locator('#mode-title').inner_text() == 'Update PBGui and installed bots'
            for label in ('PBGui: v2.18.2', 'PB7: Commit befaa9b71', 'PB8: v8.2.1', 'PB9: v9.0.0 + 177 commits (6cbb0431a)'):
                assert label in info.inner_text()
            mode.select_option('local-pb8')
            page.reload()
            assert mode.input_value() == 'local-pb8'
            assert button.inner_text() == 'Update PB8'
            mode.select_option('local-update-all')
            page.set_viewport_size({'width': 390, 'height': 844})
            status.clear()
            status.update(installed=True, pb9_installed=True, versions={'pb9': 'v9.1.0'})
            page.locator('#install-dir').fill('/test/master')
            assert button.is_disabled()
            page.wait_for_function("document.querySelector('#local-master-status').textContent.includes('v9.1.0')")
            assert 'version unavailable' in info.inner_text()
            assert 'PB8' not in info.inner_text()
            preview = page.locator('#install-preview').inner_text()
            assert '/test/master/pb9' in preview and '/pb8' not in preview and '/pb7' not in preview
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            assert not submitted
            button.click()
            page.wait_for_function("document.querySelector('#start-btn').disabled")
            assert [item['install_mode'] for item in submitted] == ['local-update-all']
        finally:
            browser.close()


@pytest.mark.parametrize('installed', [False, True])
def test_pb9_installer_mode_uses_separate_status_and_payload(tmp_path, monkeypatch, installed):
    """PB9 remains actionable with a dirty PB8 slot and submits only its mode."""
    status={'installed':True,'pb8_installed':True,'pb9_installed':installed,
        'pbgui_dir':str(tmp_path/'pbgui'),'maintenance_errors':['PB8 fixture has local changes'],
        'pb9_maintenance_errors':[],'update_all_errors':['PB8 fixture has local changes']}
    monkeypatch.setattr(web,'local_prerequisite_status',lambda:{'missing':[]})
    monkeypatch.setattr(web,'inspect_local_master_install',lambda _:dict(status))
    monkeypatch.setattr(web,'default_local_install_dir',lambda:str(tmp_path))
    monkeypatch.setattr(web,'default_local_master_name',lambda:'fixture')
    html=web._html()
    submitted=[];errors=[]
    def serve(route):
        """Fulfil only deterministic local fixture responses."""
        path=urlsplit(route.request.url).path
        if path=='/':route.fulfill(content_type='text/html',body=html)
        elif path=='/api/local-master-status':route.fulfill(json=status)
        elif path=='/api/install':
            submitted.append(route.request.post_data_json)
            route.fulfill(json={'job_id':'fixture'})
        elif path=='/api/status':route.fulfill(json={'id':'fixture','status':'running','logs':[]})
        elif path=='/api/public-ip':route.fulfill(json={'ip':'192.0.2.1'})
        else:route.fulfill(status=404,body='')
    with sync_browser() as runner:
        browser=runner.chromium.launch(headless=True)
        try:
            page=browser.new_page(viewport={'width':1280,'height':900})
            page.route('**/*',serve)
            page.on('pageerror',lambda error:errors.append(str(error)))
            page.goto('http://installer.test/')
            assert page.locator('#install-mode').input_value() == 'local-update-all'
            assert page.locator('#start-btn').is_disabled()
            page.locator('#install-mode').select_option('local-pb9')
            button=page.get_by_role('button',name='Update PB9' if installed else 'Install PB9',exact=True)
            assert button.is_enabled()
            button.click()
            page.wait_for_function("document.getElementById('install-mode').value==='local-pb9'")
            assert len(submitted)==1
            assert submitted[0]['install_mode']=='local-pb9'
            assert submitted[0]['install_dir']==str(tmp_path)
            assert not errors
        finally:
            browser.close()


@pytest.mark.parametrize('mode', ['local', 'remote'])
@pytest.mark.parametrize('profile', [None, 'pb9', 'pb7_pb8', 'pb8_pb9', 'pb7_pb8_pb9'])
def test_fresh_master_runtime_selection_survives_reload_and_submits(tmp_path, monkeypatch, mode, profile):
    """Preview and submit the PB9 default or a remembered choice without starting a job."""
    expected = profile or 'pb9'
    status = {'installed': False}
    monkeypatch.setattr(web, 'local_prerequisite_status', lambda: {'missing': []})
    monkeypatch.setattr(web, 'inspect_local_master_install', lambda _: dict(status))
    monkeypatch.setattr(web, 'default_local_install_dir', lambda: str(tmp_path))
    monkeypatch.setattr(web, 'default_local_master_name', lambda: 'fixture')
    html = web._html()
    submitted = []
    errors = []
    def serve(route):
        """Intercept all network requests, including install and host-key preflight."""
        path = urlsplit(route.request.url).path
        if path == '/':
            route.fulfill(content_type='text/html', body=html)
        elif path == '/api/local-master-status':
            route.fulfill(json=status)
        elif path == '/api/install':
            submitted.append(route.request.post_data_json)
            route.fulfill(json={'job_id': 'fixture'})
        elif path == '/api/status':
            route.fulfill(json={'id': 'fixture', 'status': 'running', 'logs': []})
        elif path == '/api/public-ip':
            route.fulfill(json={'ip': '192.0.2.1'})
        elif path == '/api/ssh-host-key':
            route.fulfill(json={'known': True, 'mismatch': False})
        else:
            route.fulfill(status=404, body='')
    with sync_browser() as runner:
        browser = runner.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': 1280, 'height': 900})
            page.route('**/*', serve)
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.goto('http://installer.test/')
            assert page.locator('#install-mode').input_value() == 'local'
            page.locator('#install-mode').select_option(mode)
            assert page.locator('#runtime-profile').input_value() == 'pb9'
            if profile is not None:
                page.locator('#runtime-profile').select_option(profile)
            page.goto('http://installer.test/')
            assert page.locator('#runtime-profile').input_value() == expected
            assert page.locator('#install-mode').input_value() == mode
            preview = page.locator('#install-preview').inner_text()
            for product in ('pb7', 'pb8', 'pb9'):
                assert (f'/{product}' in preview) == (product in expected)
                assert (f'/venv_{product}' in preview) == (product in expected)
            if mode == 'remote':
                page.locator('#remote-host').fill('192.0.2.2')
                page.locator('#ssh-password').fill('fixture')
                page.locator('#target-password').fill('fixture')
                page.locator('#ssh-allowed-ips').fill('192.0.2.1')
                page.locator('#confirm-fresh-host').check()
            page.get_by_role('button', name='Install Remote Master' if mode == 'remote' else 'Fresh/Reinstall Local Master', exact=True).click()
            page.wait_for_function("currentJobId === 'fixture'")
            assert len(submitted) == 1
            assert submitted[0]['runtime_profile'] == expected
            assert submitted[0]['install_mode'] == mode
            assert not errors
        finally:
            browser.close()
