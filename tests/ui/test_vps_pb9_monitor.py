"""Real-menu PB9 monitor identity, automatic updates and native log navigation."""

from browser_driver import expect
from tests.ui.test_vps_linux_updates_browser import detail_manager


def test_pb9_fallback_becomes_live_row_and_opens_native_log(detail_manager):
    """PB9 stays distinct from same-name PB7/PB8 rows through updates and reload."""
    page, fixture = detail_manager
    detail = fixture['detail']
    detail['monitor'] = {
        'server': {},
        'v7': [{'name': 'same', 'server': 'test-host', 'pb_version': '7'}],
        'v8': [{'name': 'same', 'server': 'test-host', 'pb_version': '8'}],
        'v9': [], 'v9_running': [{'name': 'same', 'version': 2, 'enabled_on': 'test-host'}],
    }
    page.locator('[data-vps-action="select-vps"][data-host="test-host"]').click()
    expect(page.locator('#vps-monitor-live')).to_contain_text('PB9')
    expect(page.locator('#vps-monitor-live .branch-summary')).to_have_count(1)
    detail['monitor']['v9'] = [{'name': 'same', 'server': 'test-host', 'pb_version': '9', 'cpu': 2}]
    detail['monitor']['v9_running'] = []
    page.evaluate("detail => handleMessage({type:'detail',data:detail})", detail)
    expect(page.locator('#vps-monitor-live tr[data-bot-key]')).to_have_count(3)
    row = page.locator('#vps-monitor-live tr[data-bot-key="9:same"]')
    expect(row).to_contain_text('PB9')
    expect(page.locator('#vps-monitor-live .branch-summary')).to_have_count(0)

    account = {'users': ['same'], 'hosts': ['test-host'], 'state': 'ok',
               'used': 12, 'cap': 100, 'sampled_at': 0,
               'bots': [{'name': 'same', 'host': 'test-host', 'pb_version': '9'}]}
    page.route('**/user-rate-limits', lambda route: route.fulfill(json={'accounts': [account]}))
    account['sampled_at'] = page.evaluate('Math.floor(Date.now()/1000)')
    page.evaluate('fetchHlAccountLimits()')
    expect(row.locator('[data-col="hl_limit"]')).to_contain_text('12 / 100')
    name = row.locator('[data-vps-action="open-bot-log"]')
    name.focus()
    page.evaluate("window.retainedPb9Row=document.querySelector('[data-bot-key=\"9:same\"]')")
    detail['monitor']['v9'][0]['cpu'] = 7
    page.evaluate("detail => handleMessage({type:'detail',data:detail})", detail)
    expect(row.locator('[data-col="cpu"]')).to_contain_text('7%')
    expect(name).to_be_focused()
    assert page.evaluate("retainedPb9Row===document.querySelector('[data-bot-key=\"9:same\"]')")

    for key in ['Home', 'End']:
        page.locator('#sidebar-resize').focus()
        page.keyboard.press(key)
        assert page.locator('#sidebar').evaluate('element => element.scrollWidth<=element.clientWidth')
    for width in [700, 800, 1450]:
        page.set_viewport_size({'width': width, 'height': 1000})
        assert page.evaluate('document.documentElement.scrollWidth<=document.documentElement.clientWidth')
    destination = page.url
    page.locator('#pbgui-guide-btn').click()
    expect(page.locator('#pbgui-shared-help-box')).to_be_visible()
    assert page.url == destination
    page.locator('#pbgui-shared-help-close').click()
    expect(page.locator('#pbgui-shared-help-box')).not_to_be_visible()

    name.click()
    page.wait_for_function("store.view === 'vps-host-logs'")
    assert page.evaluate("store.vps['test-host'].log.filename") == 'software/pb9/logs/same.log'
    assert page.evaluate("normalizeVpsLogViewerTarget(store.vps['test-host'].log.filename)") == 'Bot:same:9'
    page.reload()
    page.wait_for_function("store.view === 'vps-host-logs'")
    assert page.evaluate("normalizeVpsLogViewerTarget(store.vps['test-host'].log.filename)") == 'Bot:same:9'
