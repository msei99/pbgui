"""Isolated real-page regressions for VPS overview controls and Linux update dialogs."""
import re
from pathlib import Path
from urllib.parse import urlparse

import pytest
from browser_driver import expect, sync_browser

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(params=['', '/mounted'])
def detail_manager(request):
    """Open the real menu at root/mount with fully intercepted traffic and fake hosts."""
    prefix = request.param
    html = (ROOT / 'frontend/vps_manager.html').read_text()
    for key, value in {'API_BASE': prefix + '/api/vps-manager',
                       'WS_BASE': 'ws://manager.test' + prefix,
                       'VERSION': 'test', 'SERIAL': '1', 'NAV_HASH': 'test'}.items():
        html = html.replace('%%' + key + '%%', value)
    html = html.replace('/app/', prefix + '/app/')
    fixture = {'prefix': prefix, 'mode': 'success', 'pending': [], 'posts': [], 'gets': []}
    with sync_browser() as driver:
        browser = driver.chromium.launch(headless=True)
        context = browser.new_context(viewport={'width': 1450, 'height': 1000})
        page = context.new_page()
        page.set_default_timeout(5000)
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.add_init_script('''window.WebSocket=class {
          static OPEN=1; static CONNECTING=0;
          constructor(url) {this.url=url; this.readyState=1; setTimeout(()=>this.onopen?.(),0);}
          send(raw) {(window.sent ||= []).push([this.url, JSON.parse(raw)]);} close() {}
        };''')

        def respond(route):
            """No request reaches real services; detail replies can be released after a prompt opens."""
            path = urlparse(route.request.url).path
            if path == prefix + '/app/start.html':
                route.fulfill(content_type='text/html', body=f'''<nav id="topnav"></nav><script>
                window.PBGUI_NAV_CONFIG={{current:'welcome',authenticated:true,apiBase:'{prefix}/api'}};
                </script><script src="{prefix}/app/pbgui_nav.js?v=test"></script>''')
            elif path == prefix + '/api/vps-manager/main_page':
                route.fulfill(content_type='text/html', body=html)
            elif path.startswith(prefix + '/app/'):
                asset = ROOT / 'frontend' / path.removeprefix(prefix + '/app/')
                route.fulfill(status=200 if asset.is_file() else 404,
                              body=asset.read_bytes() if asset.is_file() else b'',
                              content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
            elif path == prefix + '/api/vps-manager/detail-master' and 'master' in fixture:
                route.fulfill(json=fixture['master'])
            elif path.startswith(prefix + '/api/vps-manager/detail/'):
                fixture['gets'].append(path)
                if fixture['mode'] == 'hold':
                    fixture['pending'].append(route)
                elif fixture['mode'] == 'missing':
                    route.fulfill(status=404, json={})
                else:
                    route.fulfill(json=fixture['detail'])
            elif path.endswith('/notify_log'):
                fixture['posts'].append((path, route.request.method, route.request.post_data_json))
                route.fulfill(json={})
            elif path == prefix + '/api/help/index':
                route.fulfill(json=[{'file': '32_vps_manager', 'title': 'VPS Manager'}])
            elif path == prefix + '/api/help/content':
                route.fulfill(json={'content': '# VPS Manager\n\nSynthetic guide.'})
            elif path.endswith('/stream'):
                route.fulfill(status=204, body='')
            else:
                route.fulfill(json={})

        page.route('**/*', respond)
        page.goto('http://manager.test' + prefix + '/app/start.html')
        page.locator('.nav-group-btn', has_text='System').click()
        page.locator('.nav-item[data-page="system_vps_manager_fastapi"]').click()
        expect(page.locator('#sidebar')).to_be_visible()
        assert page.url == 'http://manager.test' + prefix + '/api/vps-manager/main_page'
        publish_state(page)
        fixture['detail'] = page.evaluate("buildProvisionalVpsDetail('test-host')")
        fixture['detail'].pop('provisional')
        fixture['detail']['status']['pb8_installed'] = True
        fixture['detail']['branches']['pbgui']['source_options'] = [
            {'name': 'origin', 'url': 'https://github.com/msei99/pbgui.git', 'label': 'PBGui (origin)'}
        ]
        try:
            yield page, fixture
            assert not errors
        finally:
            context.close()
            browser.close()


def test_vps_detail_delayed_failure_preserves_real_dialog(detail_manager):
    """A delayed detail error stays above a real prompt without replacing input or its callback."""
    __tracebackhide__ = True
    page, fixture = detail_manager
    fixture['mode'] = 'hold'
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    # Wait for the actual scheduled entry request, without directly invoking the fetch helper.
    page.wait_for_timeout(3200)
    assert len(fixture['pending']) == 1
    page.evaluate('''() => {
      window.confirmed=0;
      openMasterPasswordPrompt(()=>{window.confirmed++;},'Synthetic no-op');
      window.promptInput=document.getElementById('master-pw-prompt-input');
      window.promptBody=document.getElementById('alertModalBody');
      window.promptConfirm=document.getElementById('master-pw-prompt-confirm');
      window.promptButtons=document.getElementById('alertModalBtnRow').innerHTML;
      window.cachedDetail=store.detail; window.cachedVpsUi=store.vps['test-host'];
    }''')
    input_box = page.locator('#master-pw-prompt-input')
    expect(input_box).to_be_focused()
    input_box.fill('nonsecret-fixture')
    fixture['pending'].pop().fulfill(status=500, body='Sensitive fixture body must not appear')
    notice = page.locator('#dialogToastContainer .toast.error')
    expect(notice).to_have_text('Failed to load VPS details. Please try again.')
    expect(input_box).to_have_value('nonsecret-fixture')
    expect(input_box).to_be_focused()
    expect(page.locator('#alertModalTitle')).to_have_text('Master sudo password required')
    assert page.evaluate('''() => promptInput===document.getElementById('master-pw-prompt-input')
      && promptBody===document.getElementById('alertModalBody')
      && promptConfirm===document.getElementById('master-pw-prompt-confirm')
      && promptButtons===document.getElementById('alertModalBtnRow').innerHTML
      && cachedDetail===store.detail && cachedVpsUi===store.vps['test-host'] && confirmed===0''')
    assert page.evaluate('''() => Number(getComputedStyle(document.getElementById('dialogToastContainer')).zIndex)
      > Number(getComputedStyle(document.getElementById('alertModalOverlay')).zIndex)''')
    page.wait_for_timeout(50)
    # Shared navigation also records console.error with level "err".
    toast_posts = [post for post in fixture['posts'] if post[2].get('level') == 'error']
    assert toast_posts == [(fixture['prefix'] + '/api/notify_log', 'POST',
                           {'msg': 'Failed to load VPS details. Please try again.', 'level': 'error'})]
    assert all(post[0] == fixture['prefix'] + '/api/notify_log' for post in fixture['posts'])
    assert all('nonsecret-fixture' not in str(post) for post in fixture['posts'])
    input_box.press('Enter')
    assert page.evaluate('confirmed') == 1
    expect(page.locator('#alertModalOverlay')).not_to_have_class('visible')


def test_vps_detail_error_and_404_reload(detail_manager):
    """Network failure keeps its normal modal; a missing host explains and persists Overview."""
    __tracebackhide__ = True
    page, fixture = detail_manager
    fixture['mode'] = 'hold'
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.wait_for_timeout(3200)
    assert len(fixture['pending']) == 1
    fixture['pending'].pop().abort('failed')
    expect(page.locator('#alertModalTitle')).to_have_text('Error')
    expect(page.locator('#alertModalBody')).to_have_text('Failed to load VPS details. Please try again.')
    page.locator('#alertModalClose').click()
    fixture['mode'] = 'missing'
    # Returning to a view uses the existing automatic context request.
    page.locator('#sidebar-actions').get_by_role('button', name='Overview', exact=True).click()
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    expect(page.locator('#alertModalBody')).to_have_text('This VPS is no longer available. Returning to Overview.')
    assert page.evaluate('store.view') == 'overview'
    assert page.evaluate('[store.view,store.hostname]') == ['overview', '']
    page.reload()
    publish_state(page)
    expect(page.locator(OVERVIEW)).to_be_visible()
    assert page.evaluate('store.view') == 'overview'
    assert page.evaluate('[store.view,store.hostname]') == ['overview', '']


def test_vps_detail_automatic_updates_navigation_and_controls(detail_manager):
    """Real renderers retain drafts and branch actions through updates, return and reload."""
    __tracebackhide__ = True
    page, fixture = detail_manager
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.locator('#sidebar-actions').get_by_role('button', name='PBGui Versions', exact=True).click()
    expect(page.locator('#viewRoot')).to_contain_text('PBGui versions')
    page.wait_for_timeout(3200)
    assert len(fixture['gets']) >= 1
    for repo in ['PBGui', 'PB7', 'PB8']:
        page.locator('#sidebar-actions').get_by_role('button', name=repo + (' Branch' if repo == 'PB7' else ' Versions'), exact=True).click()
        if repo == 'PBGui':
            expect(page.locator('#viewRoot')).to_contain_text('PBGui versions')
            expect(page.locator('#viewRoot').get_by_role('button', name='Install PBGui')).to_be_disabled()
            search = page.locator('#pbgui-version-search')
            search.fill('feature')
            page.evaluate('''() => {
              const ui=ensureVpsUi('test-host',store.detail);
              handleMessage({type:'remote_branches',request_id:ui.pbguiRemoteBranchesRequest,
                remote_url:ui.pbguiRemoteUrl,branches:['main','feature-branch'],
                versions:[{name:'main',updated_at:100},{name:'feature-branch',updated_at:200}]});
            }''')
            expect(page.locator('#pbgui-version-rows tr[data-branch]')).to_have_count(1)
            page.locator('#pbgui-version-rows tr[data-branch]').click()
            expect(page.locator('#pbgui-version-selected')).to_have_text('Selected: feature-branch @ latest')
            expect(page.locator('#viewRoot').get_by_role('button', name='Install PBGui')).to_be_enabled()
        else:
            if repo == 'PB8':
                expect(page.locator('#viewRoot')).to_contain_text('PB8 versions')
                expect(page.locator('#viewRoot').get_by_role('button', name='Install PB8')).to_be_disabled()
                assert page.evaluate("ensureVpsUi('test-host', store.detail).pb8RemoteBranchesKey") == 'origin|https://github.com/enarjord/passivbot.git'
                search = page.locator('#pb8-version-search')
                search.fill('feature')
                expect(search).to_be_focused()
                page.evaluate('''() => {
                  const ui=ensureVpsUi('test-host',store.detail);
                  handleMessage({type:'remote_branches',request_id:ui.pb8RemoteBranchesRequest,
                    remote_url:ui.pb8RemoteUrl,branches:['master','v8-feature'],
                    versions:[{name:'master',updated_at:100},{name:'v8-feature',updated_at:200}]});
                }''')
                expect(page.locator('#pb8-version-rows tr[data-branch]')).to_have_count(1)
                expect(page.locator('#pb8-version-count')).to_have_text('1 of 2 versions')
                page.locator('#pb8-version-rows tr[data-branch]').click()
                expect(page.locator('#pb8-version-selected')).to_have_text('Selected: v8-feature @ latest')
                expect(page.locator('#viewRoot').get_by_role('button', name='Install PB8')).to_be_enabled()
                page.evaluate("window.selectedPb8Input = document.getElementById('pb8-version-search')")
                publish_state(page)
                page.evaluate('''() => handleMessage({type:'detail',data:store.detail,
                  context_generation:store.contextGeneration})''')
                assert page.evaluate("document.getElementById('pb8-version-search') === window.selectedPb8Input")
                search.fill('FEATURE')
                expect(page.locator('#pb8-version-count')).to_have_text('1 of 2 versions')
                expect(page.locator('#pb8-version-rows tr[data-branch]')).to_have_count(1)
                page.evaluate('renderUi()')
                expect(search).to_be_focused()
                expect(search).to_have_value('FEATURE')
                search.fill('missing')
                expect(page.locator('#pb8-version-rows')).to_contain_text('No matching versions')
                search.fill('')
                expect(page.locator('#pb8-version-rows tr[data-branch]')).to_have_count(2)
                page.evaluate("document.getElementById('pb8-version-search').blur()")
                page.evaluate('''() => {
                  store.detail.branches.pb8.source_options=[
                    {name:'origin',url:'https://github.com/enarjord/passivbot.git',label:'Passivbot (official)'},
                    {name:'pbgui-fork',url:'https://github.com/example/passivbot.git',label:'Fork'}];
                  syncBranchViewPanel();
                }''')
                source_select = page.locator('#viewRoot .field', has_text='Repository').locator('select')
                source_select.select_option('https://github.com/example/passivbot.git')
                assert page.evaluate("ensureVpsUi('test-host', store.detail).pb8RemoteBranchesKey") == 'pbgui-fork|https://github.com/example/passivbot.git'
                expect(page.locator('#viewRoot').get_by_role('button', name='Install PB8')).to_be_disabled()
            else:
                expect(page.locator('#viewRoot')).to_contain_text('VPS PB7 Branch Management')
                expect(page.locator('#viewRoot label', has_text='Selected Remote URL')).to_be_visible()
            assert page.evaluate('''repo => {
              const detail=JSON.parse(JSON.stringify(store.detail));
              return renderPb7BranchPanel('test-host',detail.branches[repo]||{},repo).includes('Use Refresh');
            }''', repo.lower()) is False
        expect(page.locator('#viewRoot')).not_to_contain_text('Use Refresh')
        expect(page.get_by_role('button', name='Reload', exact=True)).to_have_count(0)
    page.evaluate("store.state.config={swap_options:['0','1G']}")
    page.locator('#sidebar-actions').get_by_role('button', name='Change VPS', exact=True).click()
    expect(page.locator('#viewRoot [data-vps-field="install_dir"]')).to_be_visible()
    page.evaluate('''() => {
      const input=document.querySelector('#viewRoot [data-vps-field="install_dir"]');
      window.editInput=input; input.focus(); input.value='synthetic-unsaved';
      input.dispatchEvent(new Event('input',{bubbles:true}));
      window.editValue=input.value;
      window.fixtureUpdated=JSON.parse(JSON.stringify(store.detail));
      fixtureUpdated.status.online=true;
      handleMessage({type:'detail',context_generation:store.contextGeneration,data:fixtureUpdated});
    }''')
    assert page.evaluate('''() => editInput===document.activeElement && editInput.isConnected
      && editInput.value===editValue && store.view==='vps-setup' && store.hostname==='test-host' ''')
    page.locator('#sidebar-actions').get_by_role('button', name='PBGui Versions', exact=True).click()
    destination = page.url
    for width in [759, 761, 1450]:
        page.set_viewport_size({'width': width, 'height': 1000})
        for key, sidebar_width in [('Home', 160), ('End', 420)]:
            if width >= 760:
                page.locator('#sidebar-resize').focus()
                page.keyboard.press(key)
                assert page.locator('#sidebar').bounding_box()['width'] == sidebar_width
            else:
                # Shared narrow layout stacks the sidebar at the full viewport width.
                assert page.locator('#sidebar').bounding_box()['width'] == width
            for selector in ['#sidebar-actions', '#sidebar-sticky', '#sidebar-header']:
                assert page.locator(selector).evaluate('(e)=>e.scrollWidth<=e.clientWidth')
        page.locator('#pbgui-guide-btn').click()
        expect(page.locator('#pbgui-shared-help-ovl')).to_have_class('visible')
        for label in ['en', 'de']:
            expect(page.locator('#pbgui-shared-help-lang-' + label)).to_be_visible()
        assert page.locator('#pbgui-shared-help-box .lang-pill').evaluate('(e)=>e.scrollWidth<=e.clientWidth')
        assert page.url == destination
        page.locator('#pbgui-shared-help-close').click()
    expect(page.locator('#viewRoot').get_by_role('button', name='Install PBGui', exact=True)).to_be_visible()
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-ovl')).to_have_class('visible')
    assert page.url == destination
    page.reload()
    publish_state(page)
    assert page.url == destination
    expect(page.locator('#viewRoot')).to_contain_text('PBGui versions')
    assert page.locator('#sidebar').bounding_box()['width'] == 420
    page.locator('#sidebar-actions').get_by_role('button', name='Overview', exact=True).click()
    expect(page.get_by_role('button', name='Refresh', exact=True)).to_have_count(0)
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.locator('#sidebar-actions').get_by_role('button', name='PBGui Versions', exact=True).click()
    count = len(fixture['gets'])
    page.wait_for_timeout(3200)
    assert len(fixture['gets']) > count
    assert page.url == destination
    count = len(fixture['gets'])
    page.evaluate('''() => {
      window.previousSocket=store.ws;
      store.ws.readyState=3; store.ws.onclose({code:1006});
    }''')
    page.wait_for_function('store.ws!==previousSocket && store.connected')
    page.wait_for_timeout(3200)
    assert len(fixture['gets']) > count
    assert page.url == destination
    assert page.evaluate('[store.hostname,store.view]') == ['test-host', 'vps-pbgui-branch']


def test_pb8_version_selection_survives_browser_reload(detail_manager):
    """The chosen controller fork and branch return after refreshing the same VPS view."""
    page, fixture = detail_manager
    fixture['detail']['branches']['pb8']['source_options'] = [
        {'name': 'origin', 'url': 'https://github.com/enarjord/passivbot.git', 'label': 'Passivbot (official)'},
        {'name': 'pbgui-fork', 'url': 'https://github.com/example/passivbot.git', 'label': 'Fork'},
    ]
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.locator('#sidebar-actions').get_by_role('button', name='PB8 Versions').click()
    page.wait_for_function('store.detail?.branches?.pb8?.source_options?.length===2')
    page.locator('#viewRoot .field', has_text='Repository').locator('select').select_option('https://github.com/example/passivbot.git')
    page.evaluate('''() => {
      const ui=ensureVpsUi('test-host',store.detail);
      handleMessage({type:'remote_branches',request_id:ui.pb8RemoteBranchesRequest,
        remote_url:ui.pb8RemoteUrl,branches:['master','v8-feature']});
    }''')
    page.locator('#pb8-version-search').fill('FEATURE')
    page.locator('#pb8-version-rows tr[data-branch]').click()
    older_commit = 'c' * 40
    page.evaluate('''() => {
      const ui=ensureVpsUi('test-host',store.detail);
      const commits=Array.from({length:50},(_,index)=>({
        full:index===49?'c'.repeat(40):index.toString(16).padStart(40,'0'),
        short:index.toString(16).padStart(7,'0'),message:'PB8 commit '+index,date:'yesterday'}));
      handleMessage({type:'remote_branch_commits',request_id:ui.pb8RemoteCommitsRequest,
        remote_url:ui.pb8RemoteUrl,branch:'v8-feature',commits:commits});
    }''')
    page.locator('#pb8-version-commit').select_option(older_commit)
    page.locator('#pb8-version-more-commits').click()
    assert page.evaluate('ensureVpsUi("test-host",store.detail).pb8RemoteCommitLimit') == 100
    page.evaluate('''() => {
      window.pb8InstallCalls=[];
      window.runVpsWithLog=(...args)=>pb8InstallCalls.push(args);
      installPb8Version('test-host');
    }''')
    assert page.evaluate('pb8InstallCalls[0][3].pb8_commit') == older_commit
    page.reload()
    publish_state(page)
    page.wait_for_function('store.detail && !store.detail.provisional && store.detail.branches?.pb8?.source_options?.length===2')
    expect(page.locator('#viewRoot')).to_contain_text('PB8 versions')
    expect(page.locator('#pb8-version-selected')).to_have_text('Selected: v8-feature @ ccccccc')
    assert page.evaluate('[store.view,ensureVpsUi("test-host",store.detail).pb8RemoteUrl,ensureVpsUi("test-host",store.detail).pb8Branch]') == [
        'vps-pb8-branch', 'https://github.com/example/passivbot.git', 'v8-feature'
    ]
    assert page.evaluate('ensureVpsUi("test-host",store.detail).pb8VersionFilter') == 'FEATURE'
    assert page.evaluate('ensureVpsUi("test-host",store.detail).pb8Commit') == older_commit
    assert page.evaluate('ensureVpsUi("test-host",store.detail).pb8RemoteCommitLimit') == 100
    page.wait_for_function("Boolean(ensureVpsUi('test-host',store.detail).pb8RemoteBranchesRequest)")
    page.evaluate('''() => {
      const ui=ensureVpsUi('test-host',store.detail);
      handleMessage({type:'remote_branches',request_id:ui.pb8RemoteBranchesRequest,
        remote_url:ui.pb8RemoteUrl,branches:['master','v8-feature']});
    }''')
    expect(page.locator('#pb8-version-count')).to_have_text('1 of 2 versions')


def test_pbgui_versions_choose_fork_and_restore_selection(detail_manager):
    """PBGui versions sort by update, select a fork, and retain the choice on reload."""
    page, fixture = detail_manager
    fork_url = 'https://github.com/example/pbgui.git'
    fixture['detail']['branches']['pbgui']['source_options'].append(
        {'name': 'fork', 'url': fork_url, 'label': 'PBGui fork'}
    )
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.locator('#sidebar-actions').get_by_role('button', name='PBGui Versions').click()
    page.wait_for_function('store.detail?.branches?.pbgui?.source_options?.length===2')
    page.locator('#viewRoot .field', has_text='Repository').locator('select').select_option(fork_url)
    page.evaluate('''() => {
      const ui=ensureVpsUi('test-host',store.detail);
      handleMessage({type:'remote_branches',request_id:ui.pbguiRemoteBranchesRequest,
        remote_url:ui.pbguiRemoteUrl,branches:['old-branch','new-branch'],
        versions:[{name:'old-branch',updated_at:100},{name:'new-branch',updated_at:200}]});
    }''')
    expect(page.locator('#pbgui-version-rows tr[data-branch]')).to_have_count(2)
    assert page.locator('#pbgui-version-rows tr[data-branch]').first.get_attribute('data-branch') == 'new-branch'
    page.locator('#pbgui-version-search').fill('new')
    page.locator('#pbgui-version-rows tr[data-branch]').click()
    older_commit = 'a' * 40
    page.evaluate('''() => {
      const ui=ensureVpsUi('test-host',store.detail);
      const commits=Array.from({length:50},(_,index)=>({
        full:index===49?'a'.repeat(40):index.toString(16).padStart(40,'0'),
        short:index.toString(16).padStart(7,'0'),message:'Synthetic commit '+index,date:'yesterday'}));
      handleMessage({type:'remote_branch_commits',request_id:ui.pbguiRemoteCommitsRequest,
        remote_url:ui.pbguiRemoteUrl,branch:'new-branch',commits:commits});
    }''')
    page.locator('#pbgui-version-commit').select_option(older_commit)
    expect(page.locator('#pbgui-version-selected')).to_have_text('Selected: new-branch @ aaaaaaa')
    page.locator('#pbgui-version-more-commits').click()
    assert page.evaluate("ensureVpsUi('test-host',store.detail).pbguiRemoteCommitLimit") == 100
    page.evaluate('''() => {
      window.installCalls=[];
      window.runVpsWithLog=(...args)=>installCalls.push(args);
      installPbguiVersion('test-host');
    }''')
    assert page.evaluate('installCalls[0][3]') == {
        'branch': 'new-branch', 'source_url': fork_url, 'commit': older_commit,
    }
    manual_commit = 'f' * 40
    page.locator('#pbgui-version-commit-sha').fill(manual_commit)
    expect(page.locator('#viewRoot').get_by_role('button', name='Install PBGui')).to_be_enabled()
    page.evaluate("installPbguiVersion('test-host')")
    assert page.evaluate('installCalls[1][3].commit') == manual_commit
    page.locator('#pbgui-version-commit').select_option(older_commit)
    page.reload()
    publish_state(page)
    page.wait_for_function('store.detail?.branches?.pbgui?.source_options?.length===2')
    expect(page.locator('#viewRoot')).to_contain_text('PBGui versions')
    assert page.evaluate('[store.view,ensureVpsUi("test-host",store.detail).pbguiRemoteUrl,ensureVpsUi("test-host",store.detail).pbguiBranch]') == [
        'vps-pbgui-branch', fork_url, 'new-branch'
    ]
    assert page.evaluate('ensureVpsUi("test-host",store.detail).pbguiVersionFilter') == 'new'
    assert page.evaluate('ensureVpsUi("test-host",store.detail).pbguiCommit') == older_commit
    assert page.evaluate('ensureVpsUi("test-host",store.detail).pbguiRemoteCommitLimit') == 100


@pytest.fixture
def manager(request):
    """Serve actual navigation/assets with synthetic state and no remote connections."""
    html = (ROOT / 'frontend/vps_manager.html').read_text()
    for key, value in {'API_BASE': '/prefix/api/vps-manager', 'WS_BASE': 'ws://manager.test/prefix',
                       'VERSION': 'test', 'SERIAL': '1', 'NAV_HASH': 'test'}.items():
        html = html.replace('%%' + key + '%%', value)
    html = html.replace('/app/', '/prefix/app/')
    with sync_browser() as driver:
        browser = driver.chromium.launch(headless=True)
        context = browser.new_context(viewport={'width': 1450, 'height': 1000})
        page = context.new_page()
        page.set_default_timeout(5000)
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.add_init_script('''window.WebSocket = class {
          static OPEN=1; static CONNECTING=0;
          constructor() { this.readyState=1; } send() {} close() {}
        };''')
        if getattr(request, 'param', None) == 'reverse':
            page.add_init_script('''window.testKeyListeners = [];
              const add = EventTarget.prototype.addEventListener;
              window.testOriginalAddListener = add;
              EventTarget.prototype.addEventListener = function(type, listener, options) {
                if (type === 'keydown' && (this === window || this === document))
                  window.testKeyListeners.push({target:this,listener,options});
                return add.call(this,type,listener,options);
              };''')

        def respond(route):
            """Intercept all HTTP traffic; no VPS or production API can be contacted."""
            path = urlparse(route.request.url).path
            if path == '/prefix/app/start.html':
                route.fulfill(content_type='text/html', body='''<nav id="topnav"></nav><script>
                window.PBGUI_NAV_CONFIG={current:'welcome',authenticated:true,apiBase:'/prefix/api'};
                </script><script src="/prefix/app/pbgui_nav.js?v=test"></script>''')
            elif path == '/prefix/api/vps-manager/main_page':
                route.fulfill(content_type='text/html', body=html)
            elif path.startswith('/prefix/app/'):
                asset = ROOT / 'frontend' / path.removeprefix('/prefix/app/')
                if asset.is_file():
                    route.fulfill(body=asset.read_bytes(), content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
                else:
                    route.fulfill(status=404, body='')
            elif path == '/prefix/api/help/index':
                route.fulfill(json=[{'file': '32_vps_manager', 'title': 'VPS Manager'}])
            elif path == '/prefix/api/help/content':
                route.fulfill(json={'content': '# VPS Manager\n\nLinux updates.'})
            elif path.endswith('/stream'):
                route.fulfill(status=204, body='')
            else:
                route.fulfill(json={})

        page.route('**/*', respond)
        page.goto('http://manager.test/prefix/app/start.html')
        page.locator('.nav-group-btn', has_text='System').click()
        page.locator('.nav-item[data-page="system_vps_manager_fastapi"]').click()
        expect(page.locator('#sidebar')).to_be_visible()
        try:
            yield page
            assert not errors
        finally:
            context.close()
            browser.close()


def publish_state(page, **changes):
    """Feed a real state-message handler with a complete synthetic package snapshot."""
    status = dict(state='ok', available=True, upgrades=5, installable_updates=5,
                  classification_complete=True, details_complete=True, security_updates=3,
                  kernel_updates=0, routine_updates=2, new_installs=0, removals=0, deferred_updates=0,
                  urgency='security', packages=[dict(name=f'package-{i}', installed_version='1',
                    candidate_version='2', security=i < 3, source='Ubuntu', removed=False) for i in range(5)])
    status.update(changes)
    page.evaluate('''status => handleMessage({type:'state',data:{overview:{rows:[{
      name:'test-host',hostname:'test-host',nav:'vps',role:'slave',online:true,
      package_status:status}]},vps:[],deploys:{}}})''', status)


OVERVIEW = '#overview-table-live'
OVERVIEW_PREFS = 'pbgui_vps_manager_overview_prefs_v1'


@pytest.mark.parametrize('viewport', [1450, 375])
@pytest.mark.parametrize('command,label', [
    ('vps-update-runtime', 'Update Passivbot (PB7/PB8/PB9)'),
    ('vps-update-pbgui-runtime', 'Update PBGui + Passivbot (PB7/PB8/PB9)'),
])
def test_overview_bulk_pb9_action_uses_shared_selection_and_layout(manager, viewport, command, label):
    """Real menu, row selection and action dispatch work without contacting a VPS."""
    page = manager
    page.set_viewport_size({'width': viewport, 'height': 1000})
    publish_state(page)
    button = page.get_by_role('button', name=label, exact=True)
    expect(button).to_be_disabled()
    for width in (160, 420):
        if viewport > 760:
            page.locator('#sidebar-resize').focus()
            page.keyboard.press('Home' if width == 160 else 'End')
        assert button.evaluate('(e) => e.scrollWidth <= e.clientWidth+1')
        assert page.locator('#sidebar-actions').evaluate('(e) => e.scrollWidth <= e.clientWidth+1')
    page.locator("tr[data-overview-host='test-host'] td").nth(1).click()
    expect(button).to_be_enabled()
    page.evaluate('window.testBulkCommands=[]; send=(payload)=>{window.testBulkCommands.push(payload);return true;}')
    button.click()
    sent = page.evaluate("window.testBulkCommands.filter(p=>p.cmd==='run_vps_deploy')")
    assert len(sent) == 1
    assert sent[0]['command'] == command
    assert sent[0]['hostnames'] == ['test-host']
    assert sent[0]['extra_vars'] is None  # Runtime flags belong to the server.
    assert page.url.startswith('http://manager.test/prefix/api/vps-manager/main_page')
    if viewport > 760:
        before = page.url
        page.locator('#pbgui-guide-btn').click()
        expect(page.locator('#pbgui-shared-help-ovl')).to_have_class('visible')
        assert page.url == before


def publish_overview(page, revision=0):
    """Send two isolated hosts through the real live handler so sorting is observable."""
    page.evaluate('''revision => handleMessage({type:'state',data:{overview:{rows:[
      {name:'test-alpha',hostname:'test-alpha',nav:'vps',role:'slave',online:true,
       running_bots:revision,pbgui:'1.0',pb7:'7.0',pb8:'8.0'},
      {name:'test-zulu',hostname:'test-zulu',nav:'vps',role:'slave',online:true,
       running_bots:revision+1,pbgui:'1.0',pb7:'7.0',pb8:'8.0'}
    ]},vps:[],deploys:{}}})''', revision)
    expect(page.locator(OVERVIEW + ' tbody tr')).to_have_count(2)


def overview_preferences(page):
    """Read only the non-secret view preferences belonging to this isolated origin."""
    return page.evaluate('(key) => JSON.parse(localStorage.getItem(key))', OVERVIEW_PREFS)


def test_pb9_overview_columns_use_shared_cells_and_keep_preferences(manager):
    """The actual table shows PB9 state and adds new columns to saved layouts."""
    page = manager
    page.evaluate('''key => localStorage.setItem(key, JSON.stringify({
      sort:{field:'name',dir:'asc'},visible_columns:{pb7:false}
    }))''', OVERVIEW_PREFS)
    page.reload()
    page.evaluate('''() => handleMessage({type:'state',data:{overview:{rows:[
      {name:'pb9-host',hostname:'pb9-host',nav:'vps',role:'slave',online:true,
       pb9:'v9.0.0.dev0 /3.12',pb9_branch:'v9 (1234567)',pb9_github:'✅',
       pb9_installed:true,pb9_wheel_required:true},
      {name:'no-pb9',hostname:'no-pb9',nav:'vps',role:'slave',online:true,pb9_installed:false}
    ]},vps:[],deploys:{}}})''')
    expect(page.locator(OVERVIEW + ' tbody tr')).to_have_count(2)
    for label in ['PB9', 'PB9 Branch', 'PB9 GitHub']:
        expect(page.get_by_role('button', name='Hide column ' + label, exact=True)).to_have_count(1)
    expect(page.get_by_role('button', name='Hide column PB7', exact=True)).to_have_count(0)
    row = page.locator(OVERVIEW + ' tr[data-overview-host="pb9-host"]')
    assert 'v9.0.0.dev0' in row.text_content()
    assert 'v9 (1234567)' in row.text_content()
    assert 'Wheel update' in row.text_content()
    # PB9 fields are the last three data columns before the shared Reset column.
    absent = page.locator(OVERVIEW + ' tr[data-overview-host="no-pb9"] td').all_text_contents()
    assert absent[-4:-1] == ['-', '-', '-']
    page.evaluate('''() => {const row=store.state.overview.rows[0];
      row.pb9_runtime_blocked=true;row.pb9_runtime_reason='PB9 repair required';
      handleMessage({type:'state',data:store.state});}''')
    row = page.locator(OVERVIEW + ' tr[data-overview-host="pb9-host"]')
    assert row.evaluate("el => Array.from(el.querySelectorAll('[title]')).some(item => item.title.includes('PB9 repair required'))")
    assert page.evaluate('document.documentElement.scrollWidth <= document.documentElement.clientWidth')


def overview_button_point(button, offset=0):
    """Check actual hit testing after scrolling the real control into its container."""
    button.scroll_into_view_if_needed()
    return button.evaluate('''(button, offset) => {
      const rect = button.getBoundingClientRect();
      const x = rect.x + rect.width / 2 + offset, y = rect.y + rect.height / 2;
      if (document.elementFromPoint(x, y)?.closest('button') !== button)
        throw new Error('Overview button target is clipped or covered');
      return {x, y};
    }''', offset)


def click_overview_button(page, button, offset=0):
    """Use a real pointer click at the verified center or near-center coordinate."""
    point = overview_button_point(button, offset)
    page.mouse.click(point['x'], point['y'])


def assert_overview_targets(page):
    """Check every rendered target, glyph centering, edges and adjacent sort labels."""
    buttons = page.locator(OVERVIEW + ' .th-icon-btn')
    for index in range(buttons.count()):
        button = buttons.nth(index)
        button.scroll_into_view_if_needed()
        metrics = button.evaluate('''button => {
          const rect = button.getBoundingClientRect();
          const range = document.createRange(); range.selectNodeContents(button);
          const glyph = range.getBoundingClientRect();
          const points = [[0,0],[-7,0],[7,0],[-rect.width/2+.5,0],
            [rect.width/2-.5,0],[0,-rect.height/2+.5],[0,rect.height/2-.5]];
          return {width:rect.width,height:rect.height,
            dx:Math.abs((glyph.left+glyph.right-rect.left-rect.right)/2),
            dy:Math.abs((glyph.top+glyph.bottom-rect.top-rect.bottom)/2),
            reachable:points.every(([x,y]) => document.elementFromPoint(
              rect.x+rect.width/2+x,rect.y+rect.height/2+y)?.closest('button') === button)};
        }''')
        assert metrics['width'] >= 24, metrics
        assert metrics['height'] >= 24, metrics
        assert metrics['dx'] <= 1 and metrics['dy'] <= 1, metrics
        assert metrics['reachable'], metrics
    labels = page.locator(OVERVIEW + ' th.sortable .th-sort-main')
    for index in range(labels.count()):
        label = labels.nth(index)
        label.scroll_into_view_if_needed()
        assert label.evaluate('''label => {
          const r = label.getBoundingClientRect();
          return [r.left+1,(r.left+r.right)/2,r.right-1].every(x => {
            const hit = document.elementFromPoint(x,(r.top+r.bottom)/2);
            return hit?.closest('th') === label.closest('th') && !hit.closest('button');
          });
        }'''), 'Enlarged buttons must not cover adjacent sort labels'


@pytest.mark.parametrize('offset', [0, -7, 7])
def test_overview_hide_targets_do_not_sort(manager, offset):
    """All 16 hide controls and reset accept center/±7px clicks without stray sorting."""
    page = manager
    publish_overview(page)
    names = page.locator(OVERVIEW + ' button[title="Hide column"]').evaluate_all(
        '(buttons) => buttons.map(button => button.getAttribute("aria-label"))')
    assert len(names) == 19
    for name in names:
        # Deliberately sort via the label outside the enlarged button target.
        page.locator(OVERVIEW + ' .th-sort-main').first.click(position={'x': 2, 'y': 2})
        assert overview_preferences(page)['sort'] == {'field': 'name', 'dir': 'desc'}
        assert page.locator(OVERVIEW + ' tbody tr').first.get_attribute('data-overview-host') == 'test-zulu'
        button = page.get_by_role('button', name=name, exact=True)
        click_overview_button(page, button, offset)
        expect(button).to_have_count(0)
        preferences = overview_preferences(page)
        assert preferences['sort'] == {'field': 'name', 'dir': 'desc'}
        assert sum(value is False for value in preferences['visible_columns'].values()) == 1
        click_overview_button(page, page.get_by_role('button', name='Reset view', exact=True), offset)
        assert page.locator('#toastContainer .toast.success').count() == 1
        expect(page.locator(OVERVIEW + ' button[title="Hide column"]')).to_have_count(19)
        assert overview_preferences(page)['sort'] == {'field': 'name', 'dir': 'asc'}
        assert all(overview_preferences(page)['visible_columns'].values())
        assert page.locator(OVERVIEW + ' tbody tr').first.get_attribute('data-overview-host') == 'test-alpha'


@pytest.mark.parametrize('viewport', [1600, 759, 761])
def test_overview_target_layout_preserves_table_width(manager, viewport):
    """Targets remain reachable without widening the table at desktop/mobile sidebar limits."""
    page = manager
    page.set_viewport_size({'width': viewport, 'height': 1000})
    publish_overview(page)
    for width in (160, 240, 420):
        # Use the shared width preference, including on mobile where the handle is hidden.
        page.evaluate('(width) => localStorage.setItem("pbgui.sidebar.width", String(width))', width)
        page.reload()
        publish_overview(page)
        if viewport > 760:
            assert page.locator('#sidebar').bounding_box()['width'] == width
        table = page.locator(OVERVIEW + ' table')
        fixed_width = table.bounding_box()['width']
        old_css = page.add_style_tag(content='''.th-icon-btn {
          display:inline-block; align-items:normal; justify-content:normal; flex-shrink:1;
          min-width:0; min-height:0; padding:0; margin:0;
        }''')
        old_width = table.bounding_box()['width']
        old_css.evaluate('(element) => element.remove()')
        assert abs(fixed_width - old_width) <= .1
        assert page.evaluate('document.documentElement.scrollWidth <= document.documentElement.clientWidth')
        assert page.locator('#sidebar-actions').evaluate('(e) => e.scrollWidth <= e.clientWidth')
        assert_overview_targets(page)
        # Remove every column but Name via real buttons, including the final hide control.
        while page.locator(OVERVIEW + ' button[title="Hide column"]').count():
            click_overview_button(page, page.locator(OVERVIEW + ' button[title="Hide column"]').last)
        expect(page.locator(OVERVIEW + ' th.sortable')).to_have_count(1)
        expect(page.locator(OVERVIEW + ' .th-sort-main')).to_contain_text(['Name'])
        assert_overview_targets(page)
        publish_overview(page, revision=2)
        expect(page.locator(OVERVIEW + ' th.sortable')).to_have_count(1)
        assert_overview_targets(page)
        click_overview_button(page, page.get_by_role('button', name='Reset view', exact=True))


def test_overview_keyboard_reload_live_state_and_guide(manager):
    """Native keyboard activation and reload/live updates preserve the chosen overview state."""
    page = manager
    assert page.url == 'http://manager.test/prefix/api/vps-manager/main_page'
    publish_overview(page)
    assert_overview_targets(page)
    page.locator(OVERVIEW + ' .th-sort-main').first.click(position={'x': 2, 'y': 2})
    for label, key in [('Hide column Name', 'Enter'), ('Hide column PB8 GitHub', 'Space')]:
        button = page.get_by_role('button', name=label, exact=True)
        button.scroll_into_view_if_needed()
        button.focus()
        # A keyboard event enables :focus-visible even after the preceding pointer action.
        page.keyboard.press('Shift')
        assert button.evaluate('''e => {
          const style = getComputedStyle(e);
          return e.matches(':focus-visible') && style.outlineStyle !== 'none'
            && parseFloat(style.outlineWidth) > 0 && style.outlineColor !== 'rgba(0, 0, 0, 0)';
        }''')
        page.keyboard.press(key)
        expect(button).to_have_count(0)
    preferences = overview_preferences(page)
    assert preferences['sort'] == {'field': 'name', 'dir': 'desc'}
    publish_overview(page, revision=9)
    expect(page.locator(OVERVIEW + ' tbody tr').first).to_contain_text('10')
    assert overview_preferences(page) == preferences
    expect(page.get_by_role('button', name='Hide column Name', exact=True)).to_have_count(0)
    expect(page.get_by_role('button', name='Hide column PB8 GitHub', exact=True)).to_have_count(0)
    assert_overview_targets(page)
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-ovl')).to_have_class('visible')
    assert page.url == 'http://manager.test/prefix/api/vps-manager/main_page'
    assert overview_preferences(page) == preferences
    page.reload()
    publish_overview(page, revision=9)
    assert page.url == 'http://manager.test/prefix/api/vps-manager/main_page'
    assert overview_preferences(page) == preferences
    expect(page.get_by_role('button', name='Hide column Name', exact=True)).to_have_count(0)
    expect(page.get_by_role('button', name='Hide column PB8 GitHub', exact=True)).to_have_count(0)
    assert page.locator(OVERVIEW + ' tbody tr').first.get_attribute('data-overview-host') == 'test-zulu'
    assert_overview_targets(page)
    reset = page.get_by_role('button', name='Reset view', exact=True)
    reset.focus()
    page.keyboard.press('Enter')
    expect(page.locator(OVERVIEW + ' button[title="Hide column"]')).to_have_count(19)
    assert overview_preferences(page)['sort'] == {'field': 'name', 'dir': 'asc'}


def test_missing_pb7_is_neutral_and_live_updates_restore_diagnostics(manager):
    """Absent PB7 has no warnings; installed and unknown states retain diagnostics."""
    page = manager
    for installed in (False, True, None, False):
        row = dict(name='test-host', hostname='test-host', nav='vps', online=True,
                   pb7='N/A', pb7_branch='unknown ()', pb7_github='⚠ unknown')
        if installed is not None:
            row['pb7_installed'] = installed
        page.evaluate("""row => handleMessage({type:'state',data:{
          overview:{rows:[row]},vps:[],deploys:{}}})""", row)
        cells = page.locator('#overview-table-live tbody tr td')
        headers = page.locator('#overview-table-live .th-sort-main').all_text_contents()
        for label, diagnostic in [('PB7', 'N/A ⚠'), ('PB7 Branch', 'unknown ()'),
                                  ('PB7 GitHub', '⚠ unknown')]:
            index = next(i for i, text in enumerate(headers)
                         if re.sub(r'[▲▼↕]', '', text).strip() == label)
            expect(cells.nth(index)).to_have_text('-' if installed is False else diagnostic)
            if installed is False:
                expect(cells.nth(index).locator('.tag')).to_have_count(0)


def test_linux_update_from_detail_uses_host_password_and_reboot_choice(detail_manager):
    """Start the normal remote task for just the displayed host after password entry."""
    page, fixture = detail_manager
    fixture['detail']['status']['package_status'] = dict(
        state='ok', available=True, upgrades=2, installable_updates=2, packages=[])
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.wait_for_function('store.detail && !store.detail.provisional')
    page.locator('[data-update-reboot-toggle="test-host"]').uncheck()
    card = page.locator('[data-role="updates-card"]')
    card.click()
    expect(page.locator('#alertModalTitle')).to_have_text('Linux Updates — test-host')
    expect(page.locator('#package-update-reboot')).not_to_be_checked()
    page.keyboard.press('Escape')
    expect(page.locator('#alertModalOverlay')).not_to_have_class('visible')
    assert card.evaluate('node => node === document.activeElement')
    card.click()
    page.locator('#package-update-reboot').check()
    page.locator('#package-update-start').click()
    expect(page.locator('#pw-prompt-input')).to_be_visible()
    commands = "window.sent.map(pair => pair[1]).filter(m => m.cmd === 'run_vps_command')"
    assert page.evaluate(commands) == []
    page.locator('#pw-prompt-input').fill('fixture')
    page.locator('#pw-prompt-confirm').click()
    assert page.evaluate(commands + '.map(m => [m.hostname, m.command, m.extra_vars])') == [
        ['test-host', 'vps-update', {'reboot': True, 'reboot_requested': True}]]
    assert page.evaluate('store.view') == 'vps-task-log'


def test_linux_update_from_overview_ignores_bulk_selection(manager):
    """A remote master still uses the VPS flow, even with another selected host."""
    page = manager
    publish_state(page)
    page.evaluate("""() => {
        const row = getOverviewRows()[0];
        row.role = 'master';
        store.state.overview.rows.push({...row, name:'other', hostname:'other'});
        store.state.config = {vps_deploy:{selected_hosts:['other'], reboot_requested:true}};
        setSelectedOverviewHosts(['other']);
    }""")
    assert page.evaluate('getSelectedOverviewHosts()') == ['other']
    page.locator('[data-vps-action="package-updates"][data-host="test-host"]').click()
    page.locator('#package-update-reboot').uncheck()
    page.locator('#package-update-start').click()
    expect(page.locator('#pw-prompt-input')).to_be_visible()
    assert page.evaluate('store.pendingOverviewDeploy.hostnames') == ['test-host']
    assert page.evaluate('store.pendingOverviewDeploy.extra_vars') == {'reboot': False, 'reboot_requested': False}
    assert page.evaluate('getSelectedOverviewHosts()') == ['other']


def test_linux_update_local_master_respects_sudo_and_live_status(manager):
    """The local target uses the sudo flow and never triggers a remote deployment."""
    page = manager
    publish_state(page)
    page.evaluate("""() => {
        const row = getOverviewRows()[0];
        Object.assign(row, {nav:'master', linux_update_supported:false});
        renderUi({forceView:true});
    }""")
    page.locator('[data-vps-action="package-updates"]').click()
    start = page.locator('#package-update-start')
    expect(start).to_be_disabled()
    page.evaluate("() => { getOverviewRows()[0].linux_update_supported = true; renderUi(); }")
    page.locator('#package-update-reboot').uncheck()
    start.click()
    expect(page.locator('#master-pw-prompt-input')).to_be_visible()
    assert page.evaluate('store.pendingLocalSudoAction.command') == 'master-update-linux'
    assert page.evaluate('store.pendingLocalSudoAction.extraVars') == {'reboot': False, 'reboot_requested': False}
    assert not page.evaluate('store.pendingOverviewDeploy')


def test_linux_update_dialog_geometry_and_target_loss(manager):
    """Keep controls reachable and retain edits while live package data changes."""
    page = manager
    publish_state(page)
    counter = page.locator('[data-vps-action="package-updates"]')
    counter.click()
    modal = page.locator('#alertModalBox')
    rect = modal.bounding_box()
    assert abs(rect['x'] * 2 + rect['width'] - 1450) <= 2
    assert abs(rect['y'] * 2 + rect['height'] - 1000) <= 2
    for selector, offset in [('#alertModalHead', 25), ('#alertModalResizeHandle', -50)]:
        handle = page.locator(selector).bounding_box()
        x, y = (handle[k] + handle[size] / 2 for k, size in [('x', 'width'), ('y', 'height')])
        page.mouse.move(x, y)
        page.mouse.down()
        page.mouse.move(x + offset, y + offset, steps=3)
        page.mouse.up()
    moved = modal.bounding_box()
    assert moved['x'] > rect['x'] and moved['width'] < rect['width']
    reboot = page.locator('#package-update-reboot')
    reboot.check()
    body = page.locator('#alertModalBody')
    body.evaluate('node => node.scrollTop = 90')
    scroll = body.evaluate('node => node.scrollTop')
    publish_state(page, security_updates=4)
    assert modal.bounding_box() == moved
    assert body.evaluate('node => node.scrollTop') == scroll
    expect(reboot).to_be_checked()
    page.locator('#alertModalClose').click()
    page.set_viewport_size({'width': 390, 'height': 460})
    counter.click()
    assert page.locator('#alertModalBtnRow').evaluate('row => row.scrollWidth <= row.clientWidth')
    start = page.locator('#package-update-start')
    assert start.evaluate('node => node.getBoundingClientRect().bottom <= innerHeight')
    page.evaluate("handleMessage({type:'state',data:{overview:{rows:[]},vps:[],deploys:{}}})")
    expect(start).to_be_disabled()
    expect(page.locator('#alertModalClose')).to_be_enabled()


def test_linux_update_x_recovers_after_busy_password_prompt(manager):
    """The reused X button is re-enabled for package details and closes by pointer/keyboard."""
    page = manager
    publish_state(page)
    page.evaluate("setPasswordPromptBusy(true, 'Validating...')")
    expect(page.locator('#alertModalClose')).to_be_disabled()
    page.locator('[data-vps-action="package-updates"]').click()
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    expect(page.locator('#alertModalClose')).to_be_enabled()
    page.locator('#alertModalOverlay').click(position={'x': 2, 'y': 2}, force=True)
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    page.locator('#alertModalClose').click()
    expect(page.locator('#alertModalOverlay')).not_to_have_class('visible')
    page.locator('[data-vps-action="package-updates"]').click()
    page.locator('#alertModalClose').focus()
    page.keyboard.press('Enter')
    expect(page.locator('#alertModalOverlay')).not_to_have_class('visible')


def open_test_password_prompt(page):
    """Open the real prompt with an inert callback and synthetic password state."""
    page.evaluate('''() => {
      window.testConfirmations = 0; window.testCommands = [];
      send = message => window.testCommands.push(message.cmd);
      openPasswordPrompt('test-host', () => {window.testConfirmations++; return false;},
        {persistToForm:false});
    }''')


@pytest.mark.parametrize('action', ['Escape', 'Cancel', '×'])
def test_password_prompt_cancel_and_reopen(manager, action):
    """Every close path cancels without confirmation or commands across repeated openings."""
    page = manager
    trigger = page.locator('#pbgui-guide-btn')
    for _ in range(3):
        trigger.focus()
        open_test_password_prompt(page)
        expect(page.locator('#pw-prompt-input')).to_be_focused()
        page.locator('#pw-prompt-input').fill('synthetic-password')
        if action == 'Escape':
            page.keyboard.press('Escape')
        else:
            page.locator('#pw-prompt-cancel' if action == 'Cancel' else '#alertModalClose').click()
        expect(page.locator('#alertModalOverlay')).not_to_have_class('visible')
        expect(trigger).to_be_focused()
        assert page.evaluate('[window.testConfirmations, window.testCommands]') == [0, []]


def test_password_prompt_clicks_and_other_alert_users(manager):
    """Backdrop/content clicks do not dismiss; Escape leaves unrelated alert users unchanged."""
    page = manager
    open_test_password_prompt(page)
    page.locator('#alertModalOverlay').click(position={'x': 2, 'y': 2}, force=True)
    page.locator('#alertModalTitle').click()
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    assert page.evaluate('window.testConfirmations') == 0
    page.keyboard.press('Escape')
    for script in ("openAlertModal('Test notice', 'Synthetic content')",
                   "openMasterPasswordPrompt(() => window.testConfirmations++, 'test command')",
                   "openConfirmModal('Test confirmation', 'Synthetic content', () => window.testConfirmations++)"):
        page.evaluate(script)
        page.keyboard.press('Escape')
        expect(page.locator('#alertModalOverlay')).to_have_class('visible')
        page.locator('#alertModalClose').click()
    assert page.evaluate('[window.testConfirmations, window.testCommands]') == [0, []]


def test_password_prompt_validation_error_allows_escape(manager):
    """Escape obeys the real validation lock and cancels safely after a synthetic failure."""
    page = manager
    page.evaluate('''() => {
      window.testCommands = [];
      send = message => window.testCommands.push(message.cmd);
      startOverviewDeployPasswordFlow(['test-host'], 'vps-update', 'Update Linux', 'parallel', false, null);
    }''')
    page.locator('#pw-prompt-input').fill('synthetic-invalid-password')
    page.locator('#pw-prompt-confirm').click()
    assert page.evaluate('store.pendingOverviewDeploy.validating') is True
    page.keyboard.press('Escape')
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    expect(page.locator('#pw-prompt-error')).to_have_text('Wait until password validation finishes for test-host.')
    expect(page.locator('#pw-prompt-cancel')).to_be_disabled()
    expect(page.locator('#alertModalClose')).to_be_disabled()
    page.evaluate("handleMessage({type:'error',cmd:'validate_and_stage_vps_deploy_host',error:'Synthetic validation failure'})")
    expect(page.locator('#pw-prompt-error')).to_have_text('Synthetic validation failure')
    expect(page.locator('#pw-prompt-cancel')).to_be_enabled()
    expect(page.locator('#alertModalClose')).to_be_enabled()
    commands = page.evaluate('window.testCommands.slice()')
    assert commands.count('validate_and_stage_vps_deploy_host') == 1
    page.keyboard.press('Escape')
    expect(page.locator('#alertModalOverlay')).not_to_have_class('visible')
    assert page.evaluate('store.pendingOverviewDeploy') is None
    assert page.evaluate('window.testCommands') == commands


@pytest.mark.parametrize('manager', ['normal', 'reverse'], indirect=True)
@pytest.mark.parametrize('upper', ['guide', 'legacy-help', 'confirm', 'alert', 'about', 'shared'])
def test_password_prompt_escape_overlay_priority(manager, upper):
    """Real Guide/navigation/shared handlers close only their layer in either listener order."""
    page = manager
    open_test_password_prompt(page)
    scripts = {
        'guide': "document.getElementById('pbgui-guide-btn').click()",
        'legacy-help': "document.getElementById('help-ovl').classList.add('visible')",
        'confirm': "window.PBGuiConfirm({title:'Synthetic confirmation',message:'Test only'})",
        'alert': "document.getElementById('pbgui-alert-ovl').classList.add('visible')",
        'about': "document.getElementById('pbgui-about-ovl').classList.add('visible')",
        'shared': "window.PBGuiDialogs.confirm({title:'Synthetic confirmation',message:'Test only'})",
    }
    ids = {'guide': 'pbgui-shared-help-ovl', 'legacy-help': 'help-ovl',
           'confirm': 'pbgui-confirm-ovl', 'alert': 'pbgui-alert-ovl',
           'about': 'pbgui-about-ovl', 'shared': 'pbgui-dialog-ovl'}
    # Do not return an unresolved dialog Promise from evaluate.
    page.evaluate('() => {' + scripts[upper] + ';}')
    expect(page.locator('#' + ids[upper])).to_have_class('visible')
    page.evaluate('''() => {
      if (!window.testKeyListeners) return;
      const listeners = window.testKeyListeners.slice();
      for (const {target,listener,options} of listeners) target.removeEventListener('keydown',listener,options);
      for (const {target,listener,options} of listeners.reverse())
        window.testOriginalAddListener.call(target,'keydown',listener,options);
    }''')
    page.keyboard.press('Escape')
    expect(page.locator('#' + ids[upper])).not_to_have_class('visible')
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    page.keyboard.press('Escape')
    expect(page.locator('#alertModalOverlay')).not_to_have_class('visible')
    assert page.evaluate('[window.testConfirmations, window.testCommands]') == [0, []]


def test_password_prompt_consumed_escape_and_cluster_priority(manager):
    """Already consumed Escape and Cluster onboarding cannot cancel a VPS password flow."""
    page = manager
    open_test_password_prompt(page)
    page.evaluate('''() => {
      const event = new KeyboardEvent('keydown',{key:'Escape',bubbles:true,cancelable:true});
      event.preventDefault(); document.dispatchEvent(event);
    }''')
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    page.evaluate("document.getElementById('alertModalTitle').textContent = 'Add to Cluster'")
    page.keyboard.press('Escape')
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    assert page.evaluate('window.testConfirmations') == 0


def test_password_prompt_focus_timer_and_single_enter(manager):
    """Closed/replaced prompt timers cannot steal focus or duplicate Enter callbacks."""
    page = manager
    # Count focus attempts on removed inputs too; waiting is bounded to the 100-ms timer.
    page.evaluate('''() => {
      window.testFocusAttempts = []; window.testConfirmations = 0;
      const focus = HTMLElement.prototype.focus;
      HTMLElement.prototype.focus = function(...args) {
        if (this.id === 'pw-prompt-input') window.testFocusAttempts.push(this.dataset.opening);
        return focus.apply(this,args);
      };
      openPasswordPrompt('test-host', () => false, {persistToForm:false});
      document.getElementById('pw-prompt-input').dataset.opening = 'closed';
      closeAlertModal();
      openPasswordPrompt('test-host', () => false, {persistToForm:false});
      document.getElementById('pw-prompt-input').dataset.opening = 'replaced';
      openPasswordPrompt('test-host', () => {window.testConfirmations++; return false;}, {persistToForm:false});
      document.getElementById('pw-prompt-input').dataset.opening = 'current';
    }''')
    expect(page.locator('#pw-prompt-input')).to_be_focused()
    page.wait_for_timeout(150)
    assert page.evaluate('window.testFocusAttempts') == ['current']
    page.locator('#pw-prompt-input').fill('synthetic-password')
    page.keyboard.press('Enter')
    assert page.evaluate('window.testConfirmations') == 1
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    page.keyboard.press('Escape')
    page.evaluate('''() => {
      openPasswordPrompt('test-host', () => false, {persistToForm:false});
      document.getElementById('pbgui-guide-btn').click();
    }''')
    page.wait_for_timeout(150)
    assert page.evaluate('window.testFocusAttempts') == ['current']
    assert not page.locator('#pw-prompt-input').evaluate('(e) => e === document.activeElement')


def test_password_prompt_close_preserves_newer_focus(manager):
    """Closing a password prompt does not override a newer page input or shared dialog."""
    page = manager
    for upper in (False, True):
        page.locator('#pbgui-guide-btn').focus()
        open_test_password_prompt(page)
        expect(page.locator('#pw-prompt-input')).to_be_focused()
        if upper:
            page.evaluate("() => {PBGuiDialogs.prompt({title:'Synthetic prompt',label:'Test value'});}")
            expect(page.locator('#pbgui-dialog-input')).to_be_focused()
        else:
            page.locator('#pbgui-guide-btn').focus()
        page.evaluate('closeAlertModal()')
        expect(page.locator('#pbgui-dialog-input' if upper else '#pbgui-guide-btn')).to_be_focused()


def test_security_normal_counts_colors_and_live_updates(manager):
    """Overview shows mutually exclusive counts and preserves context on live changes."""
    page = manager
    publish_state(page)
    counter = page.locator('[data-vps-action="package-updates"]')
    expect(counter).to_have_text('3 / 2')
    security = counter.locator('[data-update-kind="security"]')
    normal = counter.locator('[data-update-kind="normal"]')
    for node, variable in ((security, '--danger'), (normal, '--accent')):
        expected = page.evaluate("""variable => {
          const probe = document.createElement('span'); probe.style.color = 'var(' + variable + ')';
          document.body.append(probe); const color = getComputedStyle(probe).color; probe.remove(); return color;
        }""", variable)
        assert node.evaluate('(e) => getComputedStyle(e).color') == expected
    counter.click()
    expect(page.locator('#alertModalTitle')).to_have_text('Linux Updates — test-host')
    page.locator('#alertModalClose').click()
    publish_state(page, security_updates=4)
    expect(counter).to_have_text('4 / 1')
    for key, width in [('Home', 160), ('End', 420)]:
        page.locator('#sidebar-resize').focus(); page.keyboard.press(key)
        assert page.locator('#sidebar').bounding_box()['width'] == width
        assert page.locator('#sidebar-actions').evaluate('(e)=>e.scrollWidth<=e.clientWidth')
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-ovl')).to_have_class('visible')
    assert '/prefix/api/vps-manager/main_page' in page.url
    page.reload()
    assert page.locator('#sidebar').bounding_box()['width'] == 420


@pytest.mark.parametrize('changes,expected', [
    ({'upgrades': 0, 'security_updates': None, 'classification_complete': False, 'packages': []}, '0 / 0'),
    ({'classification_complete': False, 'deferred_updates': 1}, '? / ?'),
    ({'available': False, 'state': 'missing'}, 'N/A'),
    ({'state': 'stale'}, '3 / 2'),
    ({'security_updates': 0}, '0 / 5'),
    ({'security_updates': 5}, '5 / 0'),
    ({'security_updates': 9}, '? / ?'),
    ({'upgrades': 2, 'installable_updates': 2, 'security_updates': 2, 'new_installs': 1, 'removals': 1,
      'packages': [
          {'name': 'security-upgrade', 'installed_version': '1', 'candidate_version': '2', 'security': True},
          {'name': 'normal-upgrade', 'installed_version': '1', 'candidate_version': '2', 'security': False, 'kernel': True},
          {'name': 'new-package', 'installed_version': '', 'candidate_version': '2', 'security': True},
          {'name': 'removed-package', 'installed_version': '1', 'candidate_version': '1', 'removed': True},
      ]}, '1 / 1'),
])
def test_unknown_zero_and_stale_package_states(manager, changes, expected):
    """Missing or incomplete classification never masquerades as no security updates."""
    page = manager
    publish_state(page, **changes)
    rows = page.locator('tr[data-overview-host="test-host"]')
    expect(rows).to_contain_text(expected)


def test_update_counts_align_with_zero_counts_and_header(manager):
    """Clickable counts retain the same text position as zero counts and the header."""
    page = manager
    publish_state(page)
    counter = page.locator('[data-update-kind="security"]')
    metrics = counter.evaluate('''e => {
      const cell = e.closest('td'); const row = cell.parentElement;
      const header = cell.closest('table').querySelectorAll('th')[cell.cellIndex];
      const range = document.createRange(); range.selectNodeContents(e);
      const rect = range.getBoundingClientRect();
      return {x: rect.x - cell.getBoundingClientRect().x,
        y: rect.y - row.getBoundingClientRect().y,
        header: header.querySelector('.th-sort-main').getBoundingClientRect().x - header.getBoundingClientRect().x};
    }''')
    assert abs(metrics['x'] - metrics['header']) <= 1
    publish_state(page, upgrades=0, security_updates=0, packages=[])
    zero = counter.evaluate('''e => {
      const range = document.createRange(); range.selectNodeContents(e);
      const rect = range.getBoundingClientRect();
      return {x: rect.x - e.closest('td').getBoundingClientRect().x,
        y: rect.y - e.closest('tr').getBoundingClientRect().y};
    }''')
    assert abs(metrics['x'] - zero['x']) <= 1
    assert abs(metrics['y'] - zero['y']) <= 1


def test_deferred_updates_preserve_known_counts(manager):
    """One deferred package must not hide the twenty already classified upgrades."""
    page = manager
    publish_state(page, upgrades=21, installable_updates=20, deferred_updates=1,
                  details_complete=False, classification_complete=False, security_updates=7,
                  packages=[dict(name=f'package-{i}', installed_version='1', security=i < 7)
                            for i in range(20)])
    expect(page.locator('[data-vps-action="package-updates"]')).to_have_text('7 / 13')
    expect(page.locator('[data-vps-action="package-updates"]')).to_have_attribute('title', re.compile('1 deferred update unclassified'))
    expect(page.locator('tr[data-overview-host="test-host"]')).not_to_contain_text('deferred')
    # Missing details must still be shown as unknown, never guessed to be normal.
    publish_state(page, upgrades=21, deferred_updates=1, classification_complete=False, packages=[])
    expect(page.locator('[data-vps-action="package-updates"]')).to_have_text('? / ?')


@pytest.mark.parametrize('deferred', [1, 4])
def test_all_deferred_updates_show_zero_counts_with_hover_details(manager, deferred):
    """Fully deferred batches show no installable updates and retain clickable details."""
    page = manager
    publish_state(page, upgrades=deferred, installable_updates=0, deferred_updates=deferred,
                  details_complete=False, classification_complete=False, packages=[])
    counts = page.locator('[data-vps-action="package-updates"]')
    expect(counts).to_have_text('0 / 0')
    expect(counts).to_have_attribute('title', re.compile(rf'{deferred} deferred update'))
    expect(page.locator('tr[data-overview-host="test-host"]')).not_to_contain_text('deferred')
    counts.click()
    expect(page.locator('#alertModalOverlay')).to_have_class('visible')
    expect(page.locator('#package-update-start')).to_be_disabled()
    # Automatic incoming state restores real counts without a page reload.
    publish_state(page, upgrades=5, deferred_updates=0, classification_complete=True, security_updates=3)
    expect(page.locator('#package-update-start')).to_be_enabled()
    expect(page.locator('#alertModalBody')).to_contain_text('package-0')
    page.locator('#alertModalClose').click()
    expect(page.locator('[data-vps-action="package-updates"]')).to_have_text('3 / 2')


def test_systemd_installed_disabled_services_are_complete_in_live_ui(detail_manager):
    """Real menu, automatic status updates and preview agree that disabled units are migrated."""
    page, fixture = detail_manager
    migration = {'state': 'needed', 'migration_needed': True, 'migration_complete': False,
                 'required_units': [{'unit': 'pbgui-pbdata.service', 'exists': 'no', 'enabled': 'disabled', 'active': 'inactive'}]}
    fixture['detail']['status']['systemd_migration'] = migration
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    expect(page.locator('#sidebar-actions').get_by_role('button', name='Preview systemd migration', exact=True)).to_be_visible()
    page.wait_for_function("store.detail && !store.detail.provisional")
    migration.update(state='complete', migration_needed=False, migration_complete=True)
    migration['required_units'][0]['exists'] = 'yes'
    migration['units'] = migration['required_units']
    page.evaluate('detail => handleMessage({type:"detail",context_generation:store.contextGeneration,data:detail})', fixture['detail'])
    expect(page.locator('#sidebar-actions').get_by_role('button', name='Systemd migration complete', exact=True)).to_be_visible()
    expect(page.locator('#vps-remote-services-panel')).to_contain_text('Systemd migration complete')
    assert page.evaluate('location.hash') == '#vps/test-host'
    preview = {'hostname': 'test-host', 'migration_complete': True, 'migration_needed': False,
               'can_migrate': False, 'units': migration['units'],
               'actions': [{'label': 'Install/enable/start required systemd units', 'needed': False, 'detail': 'pbgui-pbdata.service'}]}
    page.evaluate('data => handleMessage({type:"vps_systemd_migration_preview",data})', preview)
    expect(page.locator('#alertModalBody')).to_contain_text('Systemd migration is complete.')
    expect(page.locator('#alertModalBody')).to_contain_text('disabled')
    expect(page.locator('#alertModalBody')).not_to_contain_text('Will change')
    expect(page.locator('#systemd-migrate-confirm')).to_have_count(0)
    page.locator('#alertModalBtnRow').get_by_role('button', name='Close', exact=True).click()


@pytest.mark.parametrize('changes,count,tone,warning', [
    ({'upgrades': 3, 'installable_updates': 0, 'deferred_updates': 3}, '0', 'ok', False),
    ({'upgrades': 5, 'installable_updates': 2, 'deferred_updates': 3}, '2', 'error', True),
    ({'upgrades': 3, 'installable_updates': None, 'deferred_updates': 3}, '0', 'ok', False),
    ({'upgrades': 3, 'installable_updates': 0, 'deferred_updates': 3, 'state': 'stale'}, '0', 'warning', False),
    ({'upgrades': 0, 'installable_updates': 0, 'new_installs': 1}, '0', 'error', True),
    ({'upgrades': 0, 'installable_updates': 0, 'removals': 1}, '0', 'error', True),
    ({'available': False}, 'N/A', 'warning', True),
])
def test_detail_linux_update_indicators_follow_installable_changes(detail_manager, changes, count, tone, warning):
    """Detail indicators follow actionable changes and update in place, retaining deferred details."""
    page, fixture = detail_manager
    status = fixture['detail']['status']
    status['pending_updates'] = 3
    status['package_status'] = dict(state='ok', available=True, upgrades=5,
                                  installable_updates=5, deferred_updates=0,
                                  new_installs=0, removals=0, packages=[])
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.wait_for_function('store.detail && !store.detail.provisional')
    status['package_status'].update(changes)
    page.evaluate('detail => handleMessage({type:"detail",context_generation:store.contextGeneration,data:detail})', fixture['detail'])
    expect(page.locator('[data-role="updates-count"]')).to_have_text(count)
    expect(page.locator('[data-role="updates-dot"]')).to_have_class('dot ' + tone)
    button = page.locator('#sidebar-actions').get_by_role('button', name='Update Linux', exact=True)
    expect(button).to_have_class('sb-btn warning' if warning else 'sb-btn ok')
    # Both local-master and remote-host actions share the same actionable-count rule.
    assert page.evaluate('status => hasActionableLinuxUpdates(status)', status) is warning
    if changes.get('deferred_updates'):
        expect(page.locator('[data-role="updates-sub"]')).to_contain_text('3 deferred by apt')
    # The same open detail must recover automatically when installable updates arrive.
    status['package_status'].update(available=True, state='ok', upgrades=4,
                                    installable_updates=1, deferred_updates=3)
    page.evaluate('detail => handleMessage({type:"detail",context_generation:store.contextGeneration,data:detail})', fixture['detail'])
    expect(page.locator('[data-role="updates-count"]')).to_have_text('1')
    expect(button).to_have_class('sb-btn warning')


def test_completed_recap_removes_stale_overview_running_badge(manager):
    """An automatic terminal recap clears a stale badge without navigation or reload."""
    page = manager
    row = dict(name='test-host', hostname='test-host', nav='vps', role='slave', online=True,
               task_status='starting', task_command='vps-update-pb', task_command_text='Update PBGui and PB7',
               task_step='Restart remote master PBApiServer', task_current_index=44, task_total_steps=44)
    page.evaluate('row => handleMessage({type:"state",data:{overview:{rows:[row]},vps:[],deploys:{}}})', row)
    expect(page.locator('tr[data-overview-host="test-host"]')).to_contain_text('Task Running')
    for failed in (0, 1):
        row['task_recap'] = dict(ok=21, changed=6, failed=failed, unreachable=0)
        page.evaluate('row => handleMessage({type:"state",data:{overview:{rows:[row]},vps:[],deploys:{}}})', row)
        expect(page.locator('tr[data-overview-host="test-host"]')).not_to_contain_text('Task Running')
    assert page.evaluate('store.view') == 'overview'


def test_runtime_deploy_bar_updates_from_imported_task_progress(manager):
    """The real deployment view renders backend-derived intermediate state automatically."""
    from backend.vps import vps_manager_service as service

    page = manager
    instance = object.__new__(service.VPSManagerService)
    command = 'vps-update-runtime'
    tasks = service._playbook_task_names(command)
    assert len(tasks) > 100
    history = [{'id': 'fixture-run', 'command': command,
                'command_text': 'Update Passivbot (PB7/PB8/PB9)', 'hostnames': ['fixture-host']}]
    page.evaluate("selectView('deploys-vps-logging')")
    previous = -1
    for count in (1, len(tasks)//4, len(tasks)//2, len(tasks)-1, len(tasks)):
        log = '\n'.join(f'TASK [{name}]' for name in tasks[:count])
        finished = count == len(tasks)
        if finished:
            log += '\nPLAY RECAP\nfixture-host : ok=152 changed=37 unreachable=0 failed=0 skipped=0 rescued=0 ignored=0\n'
        parsed = service._parse_ansible_task_progress('fixture-host', log, command=command)
        status = 'successful' if finished else 'running'
        progress = instance._progress_payload(status, parsed['current_index'], parsed['total_steps'])
        row = {'hostname': 'fixture-host', 'task_command': command, 'task_status': status,
               'task_step': parsed['step'], 'task_step_kind': parsed['step_kind'],
               'task_current_index': parsed['current_index'], 'task_total_steps': parsed['total_steps'],
               'task_progress': progress, 'task_recap': parsed['recap']}
        page.evaluate('''data => handleMessage({type:'state',data:{overview:{rows:[]},vps:[],
                        deploys:{history:data.history,progress_rows:[data.row]}}})''',
                      {'row': row, 'history': history})
        bar = page.locator('#deploys-progress-live .deploy-progress-fill')
        percent = bar.evaluate('(e) => parseFloat(e.style.width)')
        assert percent > previous
        assert percent == pytest.approx(progress['percent'], abs=.001)
        assert (percent == 100) is finished
        assert page.evaluate('store.view') == 'deploys-vps-logging'
        previous = percent


def test_pb9_header_card_and_update_action_follow_live_compatibility(manager):
    """The real local-master detail shows PB9, updates in place and survives reload."""
    page = manager
    row = dict(name='local-fixture', hostname='local-fixture', nav='master', role='master', online=True,
               pbgui='v2.12', pb7='v7.12', pb8='v8.6', pb9='v9.0.0.dev0 /3.12',
               pb9_branch='v9 (1234567)', pb9_github='✅', pb9_installed=True,
               pb9_config_layout='legacy', pb9_runtime_ready=False, pb9_runtime_blocked=True,
               pb9_runtime_reason='Update PB9: pre-PR #2318 risk layout.')
    page.evaluate("row => handleMessage({type:'state',data:{overview:{rows:[row]},vps:[],deploys:{}}})", row)
    detail = page.evaluate("buildProvisionalVpsDetail('local-fixture')")
    detail['kind'] = 'master'
    detail['status'].update(name='local-fixture', online=True, pb9_installed=True, pb9_action_allowed=True,
                            pb9_runtime_ready=False, pb9_runtime_blocked=True, pb9_config_layout='legacy',
                            pb9_runtime_reason=row['pb9_runtime_reason'], summary_row=row)
    page.route('**/api/vps-manager/detail-master', lambda route: route.fulfill(json=detail))
    page.get_by_role('button', name='local-fixture', exact=True).click()
    card = page.locator('[data-role="pb9-card"]')
    expect(card).to_contain_text('v9.0.0.dev0 /3.12')
    expect(card).to_contain_text('Update PB9')
    assert 'error' in card.locator('[data-role="pb9-dot"]').get_attribute('class')
    update = page.locator('#sidebar-actions').get_by_role('button', name='Update PB9', exact=True)
    assert 'warning' in update.get_attribute('class')
    page.evaluate("window.originalPb9Card = document.querySelector('[data-role=pb9-card]')")
    detail['status'].update(pb9_runtime_ready=True, pb9_runtime_blocked=False, pb9_config_layout='current', pb9_runtime_reason='')
    row.update(pb9_runtime_ready=True, pb9_runtime_blocked=False, pb9_config_layout='current', pb9_runtime_reason='')
    page.evaluate("detail => handleMessage({type:'detail',data:detail,context_generation:store.contextGeneration})", detail)
    expect(card.locator('[data-role="pb9-dot"]')).to_have_class('dot ok')
    assert page.evaluate("window.originalPb9Card === document.querySelector('[data-role=pb9-card]')")
    assert 'ok' in update.get_attribute('class')
    for width in [1440, 800, 375]:
        page.set_viewport_size({'width': width, 'height': 1000})
        assert card.is_visible()
        assert page.locator('.system-header').evaluate('el => el.scrollWidth <= el.clientWidth')
    page.reload()
    expect(page.locator('[data-role="pb9-card"]')).to_contain_text('v9.0.0.dev0 /3.12')
    assert page.url.endswith('#master')


@pytest.mark.parametrize('is_master', [True, False], ids=['local-master', 'remote-host'])
def test_pb9_update_button_uses_source_and_wheel_status(manager, is_master):
    """Real host controls track wheel/source changes even with identical dev versions."""
    page = manager
    host = 'local-fixture' if is_master else 'remote-fixture'
    row = dict(name=host, hostname=host, nav='master' if is_master else 'vps',
               role='master' if is_master else 'slave', online=True,
               pbgui='v2.12', pb7='v7.12', pb8='v8.6', pb9='v9.0.0.dev0 /3.12',
               pb9_branch='v9 (284f25d)', pb9_github='✅', pb9_installed=True,
               pb9_config_layout='current', pb9_runtime_ready=True,
               pb9_runtime_blocked=False, pb9_wheel_required=False)
    page.evaluate("row => handleMessage({type:'state',data:{overview:{rows:[row]},vps:[],deploys:{}}})", row)
    detail = page.evaluate('(host) => buildProvisionalVpsDetail(host)', host)
    detail['kind'] = 'master' if is_master else 'vps'
    detail['provisional'] = False
    detail['status'].update(name=host, online=True, ssh_online=True, setup_ok=True,
                            pb9_action_allowed=True, summary_row=row)
    path = 'detail-master' if is_master else 'detail/' + host
    page.route('**/api/vps-manager/' + path, lambda route: route.fulfill(json=detail))
    page.get_by_role('button', name=host, exact=True).click()
    card = page.locator('[data-role="pb9-card"]')
    expect(page.locator('#sidebar-actions').get_by_role('button', name='Update PB9', exact=True)).to_have_class('sb-btn ok')
    page.evaluate("window.originalPb9Card = document.querySelector('[data-role=pb9-card]')")
    cases = [
        ({'pb9_wheel_required': True}, 'warning', 'warning', 'Wheel update required'),
        ({'pb9_wheel_required': False, 'pb9_github': '❌ 4c278756'}, 'warning', 'error', '4c278756'),
        ({'pb9_github': 'upstream unavailable'}, '', 'warning', 'v9 (284f25d)'),
        ({'pb9_github': '✅'}, 'ok', 'ok', 'v9 (284f25d)'),
        ({'pb9_runtime_ready': False}, 'warning', 'warning', 'PB9 runtime unavailable'),
        ({'pb9_runtime_ready': True, 'pb9_config_layout': 'legacy'}, 'warning', 'error', 'pre-PR #2318'),
        ({'pb9_config_layout': 'current'}, 'ok', 'ok', 'v9 (284f25d)'),
    ]
    for changes, button_tone, card_tone, text in cases:
        row.update(changes)
        detail['status'].update({key: value for key, value in row.items() if key.startswith('pb9_')})
        page.evaluate("detail => handleMessage({type:'detail',data:detail,context_generation:store.contextGeneration})", detail)
        button = page.locator('#sidebar-actions').get_by_role('button', name='Update PB9', exact=True)
        expect(button).to_have_class('sb-btn' + (' ' + button_tone if button_tone else ''))
        assert card.locator('[data-role="pb9-dot"]').get_attribute('class') == 'dot ' + card_tone, (
            changes, page.evaluate('({model:getPb9VersionModel(store.detail.status,store.detail.status.summary_row),view:store.view})'))
        expect(card).to_contain_text(text)
    page.reload()
    expect(page.locator('#sidebar-actions').get_by_role('button', name='Update PB9', exact=True)).to_have_class('sb-btn ok')
    assert ('#master' if is_master else '#vps') in page.url


@pytest.mark.parametrize('delivery', ['fetch', 'websocket'])
def test_local_master_loading_does_not_claim_missing_installations(manager, delivery):
    """Delayed local details never render actionable guesses, including after reload."""
    page = manager
    pending = []
    page.route('**/api/vps-manager/detail-master', lambda route: pending.append(route))
    row = dict(name='local-fixture', hostname='local-fixture', nav='master', role='master',
               online=True, pb7='v7.12.0', pb8='v8.2.0.dev0', pb9='v9.0.0.dev0')
    page.evaluate("row => handleMessage({type:'state',data:{overview:{rows:[row]},vps:[],deploys:{}}})", row)
    detail = page.evaluate("buildProvisionalVpsDetail('local-fixture')")
    detail.update(kind='master', provisional=False)
    detail['status'].update(name='local-fixture', online=True, pb7_installed=True,
                            pb8_installed=True, pb8_action_allowed=True, pb9_installed=True,
                            pb9_action_allowed=True, pb9_runtime_ready=True,
                            pb9_config_layout='current')
    page.get_by_role('button', name='local-fixture', exact=True).click()
    sidebar = page.locator('#sidebar-actions')
    for attempt in range(2):
        expect(sidebar.get_by_role('status')).to_have_text('Loading local status...')
        expect(sidebar).not_to_contain_text('Install PB7')
        expect(sidebar).not_to_contain_text('Agent cache: Missing')
        assert sidebar.get_by_role('button', name='Update PBGui', exact=True).count() == 0
        assert sidebar.get_by_role('button', name='Reboot Master', exact=True).count() == 0
        expect(sidebar.get_by_role('button', name='Overview', exact=True)).to_be_visible()
        assert page.url.endswith('#master')
        if delivery == 'fetch':
            page.wait_for_function('store.detailAbortController !== null')
            assert pending
            pending[-1].fulfill(json=detail)
        else:
            page.evaluate("detail => handleMessage({type:'detail',data:detail,context_generation:store.contextGeneration})", detail)
        expect(sidebar.get_by_role('button', name='Update PB7', exact=True)).to_be_visible()
        expect(sidebar.get_by_role('button', name='Update PB9', exact=True)).to_be_visible()
        assert sidebar.get_by_role('status').count() == 0
        assert page.url.endswith('#master')
        if attempt == 0:
            page.reload()


def test_ssh_exposure_warning_on_add_and_change(detail_manager):
    """Warn immediately on both forms without submitting or replacing the edited input."""
    page, fixture = detail_manager
    page.locator('[aria-label="Add VPS"]').first.click()
    warning = page.locator('#ssh-exposure-warning')
    expect(warning).to_contain_text('UFW is off')
    page.get_by_role('checkbox', name='Enable UFW').click()
    expect(warning).to_contain_text('any IPv4')
    sources = page.locator('#add-firewall-ssh-ips')
    sources.fill('10.8.0.0/24')
    expect(warning).not_to_be_visible()
    sources.fill('10.8.0.0/24, 0.0.0.0/0')
    expect(warning).to_contain_text('any IPv4')
    for width in (720, 1280):
        page.set_viewport_size({'width': width, 'height': 900})
        assert warning.evaluate('(e) => e.scrollWidth <= e.clientWidth')
    page.evaluate("store.state.config={swap_options:['0','1G']}")
    page.locator("#sidebar-actions").get_by_role("button", name="Overview", exact=True).click()
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').first.click()
    page.locator('#sidebar-actions').get_by_role('button', name='Change VPS', exact=True).click()
    checkbox = page.locator('[data-vps-field="firewall"]')
    expect(checkbox).to_be_visible()
    if not checkbox.evaluate('(e) => e.checked'):
        checkbox.click()
    sources = page.locator('[data-vps-field="firewall_ssh_ips"]')
    sources.fill('203.0.113.7')
    expect(warning).not_to_be_visible()
    checkbox.click()
    expect(warning).to_contain_text('UFW is off')
    assert sources.evaluate('(e) => e.value') == '203.0.113.7'
    checkbox.click()
    sources.fill('')
    expect(warning).to_contain_text('any IPv4')
    assert not fixture['posts']


def test_master_update_log_reconnect_and_reload(detail_manager):
    """Keep the task visible through an outage and restore only its subscription on reload."""
    page, fixture = detail_manager
    page.evaluate("openMasterTaskLog('master-update-pbgui', 'Update PBGui')")
    assert page.url.endswith('#master/update-pbgui')
    for reload in (False, True):
        if reload:
            page.reload()
        page.wait_for_function("() => window.sent?.some(([,m]) => m.cmd === 'subscribe_local_logs')")
        requests = page.evaluate("sent.filter(([url]) => url.includes('/ws/vps'))")
        assert all(url.endswith('/ws/vps?state=0') for url, _ in requests)
        assert not any(msg['cmd'] == 'list_local_logs' for _, msg in requests)
        subscription = next(msg for _, msg in requests if msg['cmd'] == 'subscribe_local_logs')
        assert subscription['file'] == 'MasterAction:master-update-pbgui'
        assert subscription['start_at_end'] is not reload
        assert not page.evaluate("sent.some(([,m]) => m.cmd === 'run_master_command')")
        expect(page.locator('.lvp-sidebar')).to_be_hidden()
        expect(page.locator('.lvp-terminal')).to_be_visible()
    page.evaluate("""() => {
        window.originalTerminal = document.querySelector('.lvp-terminal');
        window.previousLogSocket = taskLogViewer._ws;
        previousLogSocket.onmessage({data: JSON.stringify({type:'local_logs', lines:['PLAY RECAP'], streaming:true})});
        previousLogSocket.onclose({code:1006});
        store.ws.onclose({code:1006});
    }""")
    expect(page.locator('#summaryBar')).to_be_visible()
    page.wait_for_function("() => store.connected && taskLogViewer._ws && taskLogViewer._ws !== previousLogSocket && sent.filter(([,m]) => m.cmd === 'subscribe_local_logs').length === 2")
    assert page.evaluate("originalTerminal.isConnected && originalTerminal.textContent.includes('PLAY RECAP')")
    page.evaluate("openMasterTaskLogs()")
    page.wait_for_function("() => sent.some(([,m]) => m.cmd === 'list_local_logs')")
    expect(page.locator('.lvp-sidebar')).to_be_visible()


def test_overview_double_click_fits_name(manager):
    """Fit the longest host button, retaining neighboring widths, order and storage."""
    page = manager

    def hosts():
        """Publish a longer name on the second row through the VPS renderer."""
        page.evaluate("""() => handleMessage({type:'state',data:{overview:{rows:[
          {name:'alpha',hostname:'alpha',nav:'vps',role:'slave',online:true},
          {name:'localmaster (local)',hostname:'localmaster',nav:'master',role_icon:'🧠',role:'master',online:true}
        ]},vps:[],deploys:{}}})""")

    hosts()
    name = page.locator(OVERVIEW + ' thead th').nth(0)
    role = page.locator(OVERVIEW + ' thead th').nth(1)
    grip = name.locator('.pbg-column-grip')
    grip.wait_for(state='visible')
    assert page.locator(OVERVIEW + ' tbody tr').nth(0).evaluate("""row => {
        const text = document.createRange();
        text.selectNodeContents(row.cells[1]);
        const name = document.createRange();
        name.selectNodeContents(row.cells[0].querySelector('button'));
        return text.toString() === '🧠 master' && Array.from(text.getClientRects()).every(r => Math.abs(r.top - text.getBoundingClientRect().top) < 5) &&
          name.getClientRects().length === 1 && document.documentElement.scrollWidth <= innerWidth;
    }""")
    for _ in range(10):
        grip.press('ArrowLeft')
    role_width = role.bounding_box()['width']
    narrow = name.bounding_box()['width']
    grip.dblclick()
    fitted = name.bounding_box()['width']
    assert fitted > narrow + 20
    assert role.bounding_box()['width'] == pytest.approx(role_width, abs=1)
    assert page.locator(OVERVIEW + ' tbody tr').nth(0).locator('td').nth(0).evaluate("""cell => {
        const button = cell.querySelector('button');
        const range = document.createRange();
        range.selectNodeContents(button);
        const style = getComputedStyle(cell);
        const padding = parseFloat(style.paddingLeft) + parseFloat(style.paddingRight);
        return button.textContent === 'localmaster (local)' && range.getClientRects().length === 1 &&
          Math.abs(cell.offsetWidth - button.offsetWidth - padding) <= 2;
    }""")
    page.reload()
    hosts()
    grip.wait_for(state='visible')
    assert name.bounding_box()['width'] == pytest.approx(fitted, abs=1)
    grip.press('ArrowRight')
    grip.press('Enter')
    assert name.bounding_box()['width'] == pytest.approx(fitted, abs=1)
    grip.press('Home')
    assert name.evaluate("el => !el.closest('table').classList.contains('pbg-sized')")


def test_overview_last_column_scroll_and_live_updates(manager):
    """Reach PB9 GitHub and Reset on a narrow screen after live table replacement."""
    page = manager
    page.set_viewport_size({'width': 1100, 'height': 900})
    label = 'custom ' + '0090fe9' + 'a' * 33 + ' (0090fe9)'

    def update(count):
        """Use the real live route with a custom build and a changing bot count."""
        page.evaluate("""([branch,count]) => handleMessage({type:'state',data:{overview:{rows:[
          {name:'host',hostname:'host',nav:'vps',role:'slave',online:true,running_bots:count,
           pb9_installed:true,pb9:'v9.0.0',pb9_branch:branch,pb9_github:'✅'}
        ]},vps:[],deploys:{}}})""", [label, count])

    update(1)
    wrapper = page.locator(OVERVIEW)
    assert wrapper.locator('tbody span[title^="custom "]').get_attribute('title') == label
    expect(wrapper.locator('tbody')).to_contain_text('custom (0090fe9)')
    assert wrapper.evaluate("""node => {
        node.scrollLeft = node.scrollWidth;
        return node.scrollLeft > 0 && node.getBoundingClientRect().right <=
          node.closest('.panel').getBoundingClientRect().right;
    }""")
    for count in (1, 2):
        if count == 2:
            update(count)
        assert wrapper.evaluate("""node => {
            const reset = node.querySelector('th.reset-col button');
            const github = reset.closest('th').previousElementSibling;
            const rect = reset.getBoundingClientRect();
            return github.textContent.includes('PB9 GitHub') &&
              github.getBoundingClientRect().left >= node.getBoundingClientRect().left &&
              rect.right <= node.getBoundingClientRect().right &&
              document.elementFromPoint(rect.x+rect.width/2,rect.y+rect.height/2) === reset &&
              document.documentElement.scrollWidth <= innerWidth;
        }""")


def test_ai_manager_actions(detail_manager):
    """Drive the actual navigation bridge, sidebar and intercepted command socket."""
    page, fixture = detail_manager
    fixture['detail']['branches']['pb8']['source_options'] = [
        {'name': 'origin', 'url': 'https://github.com/enarjord/passivbot.git', 'label': 'Official'},
        {'name': 'fork', 'url': 'https://github.com/example/passivbot.git', 'label': 'Fork'},
    ]
    fixture['detail']['status'].update(pb9_action_allowed=True, pb8_action_allowed=True,
                                     pb7_installed=True, pb7_action_allowed=True)
    page.evaluate("""() => {
      store.state.config = {vps_deploy:{mode:'parallel'},swap_options:['0','1']};
      store.state.overview.rows.push({nav:'master',hostname:'local',name:'local (local)',role:'master'},
        {nav:'vps',hostname:'other',name:'other',role:'master',task_status:'failed',
         task_command:'vps-update',task_progress:{percent:75},task_run_id:'run-123'});
      renderUi({forceView:true,forceSidebarActions:true});
      window.ai = async (action,kind,name,value) => {
        const detail = {type:'page.perform_action',target:{page_key:'system_vps_manager_fastapi'},
          payload:{action,entity:{kind,name},value}};
        const event = new CustomEvent('pbgui:ai-ui-action',{cancelable:true,detail});
        window.dispatchEvent(event);
        await detail.browser_completion;
        return event.defaultPrevented;
      };
      window.aiContext = () => window.PBGuiAI.collectContext();
    }""")
    context = page.evaluate("aiContext()")
    assert len(context['actions']) == 15
    assert context['vps_status'] == [dict(host='other', command='vps-update', status='failed', run='run-123', percent=75)]
    assert 'selected_optimizer_run_count' not in context
    assert not page.evaluate("""ai('vps_rollout','vps_rollout','pbgui',
      JSON.stringify({hosts:['local','other'],mode:'parallel'}))""")
    assert not page.evaluate("""ai('vps_rollout','vps_rollout','linux',
      JSON.stringify({hosts:['other'],mode:'parallel'}))""")
    assert page.evaluate("ai('open_vps_host','vps_host','test-host')")
    names = page.evaluate("aiContext().entities.map(e=>e.name)")
    for key in ['update_pb7', 'update_pb8', 'review-host-key', 'vps-reboot', 'open_vps-setup',
                'open_vps-pb9-versions', 'open_vps-pbgui-branch', 'open_vps-pb8-branch']:
        assert 'test-host/vps/' + key in names
    assert page.evaluate("ai('vps_set','vps_field','test-host/vps/updateReboot','false')")
    assert not page.evaluate("document.querySelector('[data-update-reboot-toggle]').checked")
    assert not page.evaluate("ai('vps_execute','vps_operation','other/vps/update_pb7')")
    assert page.evaluate("ai('vps_execute','vps_operation','test-host/vps/open_vps-pb8-branch')")
    assert page.evaluate("""ai('vps_set','vps_field','test-host/vps-pb8-branch/repository',
                                'https://github.com/example/passivbot.git')""")
    page.evaluate("""() => {
      const ui=ensureVpsUi('test-host',store.detail);
      handleMessage({type:'remote_branches',request_id:ui.pb8RemoteBranchesRequest,
        remote_url:ui.pb8RemoteUrl,branches:['master','v8-feature']});
    }""")
    assert page.evaluate("ai('vps_execute','vps_operation','test-host/vps-pb8-branch/choose_branch/v8-feature')")
    install = 'test-host/vps-pb8-branch/pb8-version-install/v8-feature/HEAD'
    assert install in page.evaluate("aiContext().entities.map(e=>e.name)")
    assert page.evaluate("ai('vps_execute','vps_operation','test-host/vps-pb8-branch/choose_branch/master')")
    assert not page.evaluate("name=>ai('vps_execute','vps_operation',name)", install)
    assert page.evaluate("ai('vps_execute','vps_operation','test-host/vps-pb8-branch/open_vps-setup')")
    assert page.evaluate("ai('vps_set','vps_field','test-host/vps-setup/swap','1')")
    assert page.evaluate("ai('vps_execute','vps_operation','test-host/vps-setup/open_overview')")
    fixture['detail']['status']['summary_row']['role'] = 'master'
    page.evaluate("store.state.overview.rows[0].role='master'")
    assert page.evaluate("ai('open_vps_host','vps_remote_master','test-host')")
    assert page.evaluate("ai('vps_execute','vps_operation','test-host/vps/open_vps-ufw')")
    assert page.evaluate("ai('vps_set','vps_field','test-host/vps-ufw/port','8000')")
    assert page.evaluate("store.ufw.form.port") == '8000'
    assert page.evaluate("ai('vps_execute','vps_operation','test-host/vps-ufw/open_overview')")
    assert page.evaluate("ai('vps_execute','vps_operation','overview/import_existing')")
    assert page.evaluate("ai('vps_set','vps_field','overview/import/hostname','new-node')")
    assert not page.evaluate("ai('vps_set','vps_field','overview/import/user-pw','never')")
    page.evaluate("closeAlertModal()")
    assert page.evaluate("ai('vps_execute','vps_operation','overview/open_add')")
    assert page.evaluate("ai('vps_set','vps_field','add/hostname','demo-host')")
    assert page.evaluate("store.addForm.hostname") == 'demo-host'
    assert not page.evaluate("ai('vps_set','vps_field','add/user_pw','never')")
    assert page.evaluate("ai('vps_execute','vps_operation','add/open_overview')")
    page.evaluate("setSelectedOverviewHosts(['other']); openConfirmModal('Test','Test',()=>{})")
    assert not page.evaluate("ai('open_vps_host','vps_host','test-host')")
    assert not page.evaluate("aiContext().controls.some(c=>c.label==='Confirm')")
    page.evaluate("closeAlertModal()")
    assert page.evaluate("""ai('vps_rollout','vps_rollout','pbgui',
        JSON.stringify({hosts:['test-host','other'],mode:'sequential'}))""")
    commands = page.evaluate("sent.map(x=>x[1]).filter(x=>x.cmd==='run_vps_deploy')")
    assert len(commands) == 1
    assert commands[0]['hostnames'] == ['test-host','other']
    assert commands[0]['mode'] == 'sequential'
    assert commands[0]['command'] == 'vps-update-pbgui'
    assert page.evaluate("store.view") == 'deploys-vps-logging'

    fixture['master'] = dict(kind='master', status={'summary_row': {'role': 'master'}},
                             progress={'command': 'master-update-pbgui', 'status': 'successful',
                                       'last_update': 'old', 'log': 'must never be forwarded'})
    assert page.evaluate("ai('open_vps_host','vps_local_master','local')")
    assert page.evaluate("aiContext().vps_status[0].run") == 'old'
    assert 'must never be forwarded' not in str(page.evaluate("aiContext()"))
    assert not page.evaluate("ai('update_pbgui','remote_update_target','other')")
    assert page.evaluate("ai('update_pbgui','local_update_target','local')")
    assert not page.evaluate("ai('update_pbgui','local_update_target','local')")
    commands = page.evaluate("sent.map(x=>x[1]).filter(x=>x.cmd==='run_master_command')")
    assert [c['command'] for c in commands] == ['master-update-pbgui']
    assert page.evaluate('''() => {
      setTimeout(() => {
        handleMessage({type:'state', data:{...store.state}});
        handleMessage({type:'detail', data:{...store.detail,progress:{
          command:'master-update-pbgui',status:'running',last_update:'new'}}});
      }, 50);
      return ai('vps_refresh','vps_manager','status');
    }''')
    assert page.evaluate("aiContext().vps_status[0].status") == 'running'
    assert page.evaluate("ai('open_vps_host','vps_remote_master','test-host')")
    assert page.evaluate("ai('vps_execute','vps_operation','test-host/vps/update_pb7')")
    commands = page.evaluate("sent.map(x=>x[1]).filter(x=>x.cmd==='run_vps_command')")
    assert [(c['hostname'], c['command']) for c in commands] == [('test-host','vps-update-pb7')]
