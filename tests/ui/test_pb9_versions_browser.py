"""Real VPS Manager PB9 version navigation, live state and reviewed dispatch."""
from urllib.parse import urlparse

import pytest
from browser_driver import expect
from test_vps_linux_updates_browser import detail_manager, publish_state

COMMIT = 'a' * 40
PIN = 'b' * 40


def test_pb9_versions_preserve_host_draft_reload_and_dispatch(detail_manager):
    """The actual menu, sidebar and shared command path retain a custom choice."""
    page, fixture = detail_manager
    fixture['detail']['branches']['pb9'] = {'current_commit': PIN, 'recommended_commit': PIN,
        'selection': {'kind': 'recommended', 'ref': '', 'commit': PIN}}
    fixture['detail']['status']['pb9_action_allowed'] = True
    requests = []

    def versions_reply(route):
        """Resolve fixture refs only; no Git, installer or provider access occurs."""
        path = urlparse(route.request.url).path
        if path.endswith('/resolve'):
            body = route.request.post_data_json
            requests.append(body)
            route.fulfill(json={**body, 'commit': PIN if body['kind'] == 'recommended' else COMMIT})
        else:
            route.fulfill(json={'tags': ['v9.0.0'], 'recommended_commit': PIN})

    page.route('**/pb9/versions*', versions_reply)
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.locator('#sidebar-actions').get_by_role('button', name='PB9 Versions', exact=True).click()
    page.wait_for_function('store.detail?.branches?.pb9?.recommended_commit')
    page.locator('#pb9-version-kind').select_option('commit')
    page.locator('#pb9-version-ref').fill(COMMIT)
    expect(page.locator('[data-role="preview"]')).to_contain_text(COMMIT)
    assert page.url.endswith('#vps/test-host/pb9-versions')
    # A live state update cannot reset the form or its focused field.
    page.locator('#pb9-version-ref').focus()
    publish_state(page)
    expect(page.locator('#pb9-version-ref')).to_have_value(COMMIT)
    expect(page.locator('#pb9-version-ref')).to_be_focused()
    for key, width in [('Home', 160), ('End', 420)]:
        page.locator('#sidebar-resize').focus()
        page.keyboard.press(key)
        assert page.locator('#sidebar').bounding_box()['width'] == width
        assert page.locator('#sidebar-actions').evaluate('(e)=>e.scrollWidth<=e.clientWidth+1')
    destination = page.url
    page.reload()
    expect(page.locator('#pb9-version-kind')).to_have_value('commit')
    expect(page.locator('#pb9-version-ref')).to_have_value(COMMIT)
    assert page.url == destination
    page.wait_for_function('store.detail?.branches?.pb9?.recommended_commit')
    expect(page.locator('[data-role="install"]')).to_be_enabled()
    page.evaluate('window.versionInstalls=[]; runVpsWithLog=(...args)=>versionInstalls.push(args)')
    page.locator('[data-role="install"]').click()
    installed = page.evaluate('versionInstalls')
    assert installed[0][0:2] == ['test-host', 'vps-update-pb9']
    assert installed[0][3] == {'pb9_selection': {'kind': 'commit', 'ref': COMMIT, 'commit': COMMIT}}
    assert requests[-1] == {'kind': 'commit', 'ref': COMMIT}


def test_pb9_selection_resolution_rejects_obsolete_response(detail_manager):
    """An old branch response cannot enable installation after choosing a commit."""
    page, fixture = detail_manager
    fixture['detail']['branches']['pb9'] = {'current_commit': PIN, 'recommended_commit': PIN}
    fixture['detail']['status']['pb9_action_allowed'] = True
    held = []

    def reply(route):
        """Hold one request while the form changes again."""
        if urlparse(route.request.url).path.endswith('/resolve'):
            value = route.request.post_data_json
            if value['kind'] == 'branch':
                held.append(route)
            else:
                route.fulfill(json={**value, 'commit': PIN if value['kind'] == 'recommended' else COMMIT})
        else:
            route.fulfill(json={'tags': ['v9.0.0'], 'recommended_commit': PIN})

    page.route('**/pb9/versions*', reply)
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    page.locator('#sidebar-actions').get_by_role('button', name='PB9 Versions', exact=True).click()
    page.wait_for_function('store.detail?.branches?.pb9?.recommended_commit')
    page.locator('#pb9-version-kind').select_option('branch')
    page.wait_for_timeout(500)
    assert held
    page.locator('#pb9-version-kind').select_option('commit')
    page.locator('#pb9-version-ref').fill(COMMIT)
    expect(page.locator('[data-role="preview"]')).to_contain_text(COMMIT)
    held[0].fulfill(json={'kind': 'branch', 'ref': 'master', 'commit': PIN})
    page.wait_for_timeout(100)
    expect(page.locator('[data-role="preview"]')).to_contain_text(COMMIT)
    expect(page.locator('#pb9-version-kind')).to_have_value('commit')


def test_local_master_versions_use_reviewed_tag_and_keep_guide_separate(detail_manager):
    """Real local navigation supports tags/master, shared Guide and host isolation."""
    page, fixture = detail_manager
    detail = {'kind': 'master', 'status': {'name': 'Local fixture', 'pb9_action_allowed': True},
              'branches': {'pbgui': {}, 'pb7': {}, 'pb8': {}, 'pb9': {'current_commit': PIN, 'recommended_commit': PIN}},
              'monitor': {}, 'progress': {}}
    page.route('**/detail-master', lambda route: route.fulfill(json=detail))

    def reply(route):
        """Resolve only synthetic official refs."""
        if urlparse(route.request.url).path.endswith('/resolve'):
            value = route.request.post_data_json
            route.fulfill(json={**value, 'commit': PIN if value['kind'] == 'recommended' else COMMIT})
        else:
            route.fulfill(json={'tags': ['v9.0.0'], 'recommended_commit': PIN})

    page.route('**/pb9/versions*', reply)
    page.evaluate('''() => handleMessage({type:'state',data:{overview:{rows:[{
      name:'Local fixture',hostname:'local',nav:'master',role:'master',online:true}]},vps:[],deploys:{}}})''')
    page.locator('#overview-table-live .table-button', has_text='Local fixture').click()
    page.locator('#sidebar-actions').get_by_role('button', name='PB9 Versions', exact=True).click()
    page.wait_for_function('store.detail?.branches?.pb9?.recommended_commit')
    page.locator('#pb9-version-kind').select_option('tag')
    page.locator('#pb9-version-ref').fill('v9.0.0')
    expect(page.locator('[data-role="install"]')).to_be_enabled()
    destination = page.url
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-ovl')).to_have_class('visible')
    assert page.url == destination
    page.locator('#pbgui-shared-help-close').click()
    expect(page.locator('#pb9-version-ref')).to_have_value('v9.0.0')
    for width in [375, 761, 1450]:
        page.set_viewport_size({'width': width, 'height': 1000})
        for key in ['Home', 'End']:
            if width >= 760:
                page.locator('#sidebar-resize').focus()
                page.keyboard.press(key)
            for selector in ['#pb9-versions-panel', '#sidebar-actions']:
                assert page.locator(selector).evaluate('(e)=>e.scrollWidth<=e.clientWidth+1')
    page.evaluate('window.masterInstalls=[]; runMasterWithLog=(...args)=>masterInstalls.push(args)')
    page.locator('[data-role="install"]').click()
    assert page.evaluate('masterInstalls[0][2]') == {
        'pb9_selection': {'kind': 'tag', 'ref': 'v9.0.0', 'commit': COMMIT}}
    assert page.url.endswith('#master/pb9-versions')
    page.locator('#pb9-version-kind').select_option('branch')
    expect(page.locator('[data-role="preview"]')).to_contain_text(COMMIT)
    page.reload()
    page.wait_for_function('store.detail?.branches?.pb9?.recommended_commit')
    expect(page.locator('#pb9-version-kind')).to_have_value('branch')
    expect(page.locator('#pb9-version-ref')).to_have_value('master')
    assert page.url == destination
