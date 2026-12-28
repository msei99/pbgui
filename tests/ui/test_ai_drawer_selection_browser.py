"""Shared drawer selections persist across pages despite an older conversation."""
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from browser_driver import expect, sync_browser

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize('prefix', ['', '/mounted'])
def test_openrouter_drawer_updates_claude_inventory_without_losing_state(prefix):
    """OpenRouter notices Claude connection changes without losing the conversation or draft."""
    connected = {'claude': False, 'hold': False}
    held, requests, errors = [], [], []
    conversation_id = 'a' * 32
    model = 'typesafe/jev-1.13'
    selection = {'provider': 'openrouter', 'model': model, 'profile': 'default',
                 'effort': '', 'service_tier': ''}
    preferences = {'selection': selection}
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(7000)
        page.clock.install()
        page.on('pageerror', lambda error: errors.append(str(error)))

        def respond(route):
            """Serve real assets with synthetic provider state and no model requests."""
            url = urlparse(route.request.url)
            path = url.path.removeprefix(prefix)
            requests.append((route.request.method, path))
            if path == '/app/fixture.html':
                route.fulfill(content_type='text/html', body='<nav id="topnav"></nav><script>'
                    'window.PBGUI_BASE_PREFIX=' + repr(prefix) + ';'
                    'window.PBGUI_NAV_CONFIG={current:"welcome",authenticated:true};'
                    '</script><script src="' + prefix + '/app/pbgui_nav.js"></script>')
            elif path.startswith('/app/'):
                asset = ROOT / 'frontend' / path.removeprefix('/app/')
                route.fulfill(body=asset.read_bytes() if asset.is_file() else b'',
                              content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
            elif path == '/api/ai/preferences':
                if route.request.method == 'PUT':
                    preferences.update(route.request.post_data_json)
                route.fulfill(json=preferences)
            elif path == '/api/ai/status':
                page.evaluate('window.fixtureStatusCalls=(window.fixtureStatusCalls || 0)+1')
                data = {'providers': {'openrouter': {'connected': True}, 'claude-code': {
                    'available': False, 'connected': False, 'error': 'Subscription sign-in unavailable',
                    'catalog': [], 'fixture_external_change': connected['claude']}}}
                if connected['hold']:
                    data['providers']['claude-code'].update(available=True, connected=True, catalog=['claude-fixture'])
                    held.append((route, data))
                    page.evaluate('window.fixtureStatusHeld=true')
                else:
                    route.fulfill(json=data)
            elif path == '/api/ai/models':
                route.fulfill(json={'models': [{'id': model, 'name': 'Fixture Jev', 'decision': True}]})
            elif path == '/api/ai/conversations':
                route.fulfill(json={'conversations': [{'conversation_id': conversation_id,
                    'title': 'Fixture OpenRouter chat', 'model': model}]})
            elif path == '/api/ai/conversations/' + conversation_id:
                route.fulfill(json={'conversation_id': conversation_id, 'provider': 'openrouter',
                    'model': model, 'busy': False,
                    'messages': [{'role': 'assistant', 'content': 'Previous synthetic answer'}]})
            elif path.endswith('/stream'):
                route.fulfill(status=204, body='')
            else:
                route.fulfill(json={})

        page.route('**/*', respond)
        page.goto('http://inventory.test' + prefix + '/app/fixture.html')
        page.locator('#pbgui-ai-btn').click()
        expect(page.locator('#pai-model')).to_have_value(model)
        expect(page.locator('.pai-messages')).to_contain_text('Previous synthetic answer')
        page.locator('.pai-compose textarea').fill('Unsent synthetic draft')
        claude = page.locator('#pai-provider option[value="claude-code"]')
        expect(claude).to_have_count(0)

        for available in (True, False):
            before = page.evaluate('window.fixtureStatusCalls || 0')
            connected['claude'] = available
            page.clock.fast_forward(31000)
            page.wait_for_function('(before)=>window.fixtureStatusCalls>before', arg=before)
            expect(claude).to_have_count(0)
            assert any(path == '/api/ai/status' for _method, path in requests)
            expect(page.locator('#pai-provider')).to_have_value('openrouter')
            expect(page.locator('#pai-model')).to_have_value(model)
            expect(page.locator('.pai-compose textarea')).to_have_value('Unsent synthetic draft')
            expect(page.locator('.pai-messages')).to_contain_text('Previous synthetic answer')

        connected.update(claude=True, hold=True)
        page.clock.fast_forward(31000)
        page.wait_for_function('window.fixtureStatusHeld===true')
        connected.update(claude=False, hold=False)
        before = page.evaluate('window.fixtureStatusCalls')
        page.clock.fast_forward(31000)
        page.wait_for_function('(before)=>window.fixtureStatusCalls>before', arg=before)
        for route, data in held:
            route.fulfill(json=data)
        expect(claude).to_have_count(0)
        expect(page.locator('#pai-provider')).to_have_value('openrouter')
        expect(page.locator('.pai-compose textarea')).to_have_value('Unsent synthetic draft')
        assert preferences['selection'] == selection
        assert not any(method == 'POST' and path.startswith('/api/ai/') for method, path in requests)
        assert not errors
        browser.close()


@pytest.mark.parametrize('unavailable', [False, True])
@pytest.mark.parametrize('chosen_provider',['chatgpt'])
def test_gpt_selection_survives_navigation_reload_and_old_deepseek_chat(unavailable,chosen_provider):
    """Real navigation/drawer code uses durable preferences, never a silent fallback."""
    preferences = {}
    writes, errors = [], []
    profile = 'b' * 32
    conversation_id = 'a' * 32
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(7000)
        page.on('pageerror', lambda error: errors.append(str(error)))

        def respond(route):
            """Serve real shared assets and owner preference round trips without AI calls."""
            url = urlparse(route.request.url)
            path = url.path
            if path in ('/app/first.html', '/app/second.html'):
                route.fulfill(content_type='text/html', body='''<nav id="topnav"></nav><script>
                window.PBGUI_NAV_CONFIG={current:'welcome',authenticated:true};
                </script><script src="/app/pbgui_nav.js?v=test"></script>''')
            elif path.startswith('/app/'):
                asset = ROOT / 'frontend' / path.removeprefix('/app/')
                route.fulfill(body=asset.read_bytes() if asset.is_file() else b'',
                              content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
            elif path == '/api/ai/preferences':
                if route.request.method == 'PUT':
                    body = route.request.post_data_json
                    preferences.update(body)
                    if 'selection' in body:
                        writes.append(body['selection'])
                route.fulfill(json=preferences)
            elif path == '/api/ai/status':
                route.fulfill(json={'providers': {'chatgpt': {'connected': True, 'profiles': [
                    {'id': profile, 'name': 'Work'}]}, 'opencode-go': {'connected': True}, 'claude-code': {'connected':True}}})
            elif path == '/api/ai/models':
                provider = parse_qs(url.query)['provider'][0]
                model = 'deepseek' if provider == 'opencode-go' else 'claude-fixture' if provider=='claude-code' else 'gpt-6.1-sol'
                model_list = [{'id': model, 'name': model, 'default': True,
                               'reasoning_variants': [{'id': 'high', 'label': 'High'}],
                               'service_tiers': [{'id': 'fast', 'label': 'Fast'}]}]
                if unavailable and writes and provider == chosen_provider:
                    model_list = [{'id': 'another-model', 'name': 'Another model', 'default': True}]
                route.fulfill(json={'models': model_list})
            elif path == '/api/ai/conversations':
                route.fulfill(json={'conversations': [{'conversation_id': conversation_id,
                    'title': 'Old DeepSeek chat', 'model': 'deepseek'}]})
            elif path == '/api/ai/conversations/' + conversation_id:
                chart = {'source':'v7','target':'v9','name':'alice_v9_AI_test',
                        'points':[[100,100],[110,115]],'first':'2025-01-01','last':'2025-01-02',
                        'completed':1,'status':'complete','original':'alice_reference',
                        'gain':[1.1,1.15], 'final':[1100,1150], 'drawdown':[0.2,0.1],
                        'hsl':[None,0], 'windows':{'90':{'reference':-0.02,'candidate':0.03}}}
                if unavailable:
                    chart = dict(name='alice_v9_AI_test', score=0.12,
                                 markets=[dict(chart, exchange=m) for m in ('bybit','binance')])
                route.fulfill(json={'conversation_id': conversation_id, 'provider': 'opencode-go',
                    'migration_chart': dict(chart, message_index=0,run_offer=dict(proposal_id='a'*32,
                        account='alice',version='v9',winner='alice_v9_AI_test')), 'model': 'deepseek', 'busy': False, 'messages': [
                        {'role': 'assistant', 'content': 'Previous DeepSeek answer'},
                        {'role': 'user', 'content': 'Follow-up question'},
                        {'role': 'assistant', 'content': 'Follow-up answer'}]})
            elif path.endswith('/stream'):
                route.fulfill(status=204, body='')
            else:
                route.fulfill(json={})

        page.route('**/*', respond)
        page.goto('http://selection.test/app/first.html')
        page.locator('#pbgui-ai-btn').click()
        expect(page.locator('#pai-model')).to_have_value('deepseek')
        expect(page.locator('.pai-messages')).to_contain_text('alice_v9_AI_test')
        if unavailable:
            expect(page.locator('.pai-messages')).to_contain_text('mean score 0.1200')
            expect(page.locator('.pai-messages')).to_contain_text('binance')
        assert page.locator('.pai-migration-chart polyline').count() == (4 if unavailable else 2)
        expect(page.locator('.pai-messages')).to_contain_text('alice_reference')
        expect(page.get_by_role('button', name='Create disabled PB9 Run', exact=True)).to_have_count(1)
        page.evaluate('window.PBGuiDialogs={confirm:async options=>{window.runQuestion=options.message;return false;}}')
        page.get_by_role('button', name='Create disabled PB9 Run', exact=True).click()
        assert 'alice_v9_AI_test' in page.evaluate('window.runQuestion')
        expect(page.locator('.pai-migration-chart + .pai-message.user')).to_contain_text('Follow-up question')
        assert page.locator('.pai-messages > .pai-migration-chart:last-child').count() == 0
        assert page.locator('.pai-migration-chart tbody tr').all_text_contents() == [
            'Final equity1100.001150.00', 'Return (shared days)10.00%15.00%',
            'Max drawdown20.00%10.00%', 'HSL triggers—0', '90d return-2.00%3.00%'] * (2 if unavailable else 1)
        provider_value = 'chatgpt:'+profile if chosen_provider=='chatgpt' else chosen_provider
        chosen_model = 'gpt-6.1-sol' if chosen_provider=='chatgpt' else 'claude-fixture'
        page.locator('#pai-provider').select_option(provider_value)
        expect(page.locator('#pai-model')).to_have_value(chosen_model)
        if chosen_provider=='chatgpt':page.locator('#pai-effort').select_option('high')
        if chosen_provider=='chatgpt':page.locator('#pai-speed').select_option('fast')
        selection = page.evaluate('window.PBGuiAI.getSelection()')
        assert selection['provider'] == chosen_provider
        assert selection['model'] == chosen_model
        assert selection['effort'] == ('high' if chosen_provider=='chatgpt' else '')
        assert selection['service_tier'] == ('fast' if chosen_provider=='chatgpt' else '')
        assert preferences['selection'] == selection
        for action in ('navigate', 'reload'):
            if action == 'navigate':
                page.goto('http://selection.test/app/second.html')
            else:
                page.reload()
            expect(page.locator('#pai-provider')).to_have_value(provider_value)
            expect(page.locator('#pai-model')).to_have_value(chosen_model)
            expect(page.locator('.pai-messages')).to_contain_text('Previous DeepSeek answer')
            if unavailable:
                assert 'Unavailable model' in page.locator('#pai-model').inner_text()
                result = page.evaluate('window.PBGuiAI.getSelection().then(() => "wrong", e => e.message)')
                assert 'Select a connected model' in result
            else:
                expect(page.locator('#pai-effort')).to_have_value('high' if chosen_provider=='chatgpt' else '')
                assert page.evaluate('window.PBGuiAI.getSelection()') == selection
        assert writes[-1] == selection
        assert not errors
        browser.close()


@pytest.mark.parametrize(("catalog", "expected"), [
    (["claude-sonnet-5-6", "claude-opus-5-6"], "claude-opus-5-6"),
    (["claude-opus-5-10", "claude-opus-5-9"], "claude-opus-5-10"),
    (["claude-opus-5-6", "claude-opus-5-5"], "claude-opus-5-5"),
    (["claude-fable-5-6", "claude-opus-5-4"], "claude-opus-5-5"),
])
def test_saved_claude_upgrade(catalog, expected):
    """Only upgrade a missing preference within its family, once across reloads."""
    original = "claude-opus-5-5"
    preferences = {"selection": {"provider": "claude-code", "model": original,
                                  "profile": "default", "effort": "high", "service_tier": ""}}
    writes = []
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(7000)

        def respond(route):
            """Serve a synthetic subscription and only local assets."""
            path = urlparse(route.request.url).path
            if path == "/app/fixture.html":
                route.fulfill(content_type="text/html", body='<nav id="topnav"></nav><script>'
                    'window.PBGUI_NAV_CONFIG={current:"welcome",authenticated:true};'
                    '</script><script src="/app/pbgui_nav.js"></script>')
            elif path.startswith("/app/"):
                asset = ROOT / "frontend" / path.removeprefix("/app/")
                route.fulfill(body=asset.read_bytes() if asset.is_file() else b"",
                              content_type="text/css" if asset.suffix == ".css" else "text/javascript")
            elif path == "/api/ai/preferences":
                if route.request.method == "PUT":
                    body = route.request.post_data_json
                    preferences.update(body)
                    if "selection" in body:
                        writes.append(body["selection"])
                route.fulfill(json=preferences)
            elif path == "/api/ai/status":
                route.fulfill(json={"providers": {"claude-code": {"connected": True}}})
            elif path == "/api/ai/models":
                route.fulfill(json={"models": [{"id": name, "name": name, "default": i == 0,
                    "reasoning_variants": [{"id": "high", "label": "High"}]} for i, name in enumerate(catalog)]})
            elif path == "/api/ai/conversations":
                route.fulfill(json={"conversations": []})
            else:
                route.fulfill(json={})

        page.route("**/*", respond)
        page.goto("http://selection.test/app/fixture.html")
        page.locator("#pbgui-ai-btn").click()
        expect(page.locator("#pai-model")).to_have_value(expected)
        if expected != original:
            expect(page.locator("#pai-model-notice")).to_contain_text(expected)
            assert page.evaluate("window.PBGuiAI.getSelection()")["effort"] == "high"
            assert preferences["selection"]["model"] == expected
            page.reload()
            expect(page.locator("#pai-model")).to_have_value(expected)
            expect(page.locator("#pai-model-notice")).to_have_count(0)
        elif original not in catalog:
            assert "Unavailable model" in page.locator("#pai-model").inner_text()
        assert len(writes) == int(expected != original)
        browser.close()


@pytest.mark.parametrize('autonomous', [False, True])
def test_quoted_pb9_next_step_sends_only_one_chat_turn(autonomous):
    """Restore a text-only Claude answer and click either option without any approval."""
    cid, model = 'a' * 32, 'claude-fixture'
    snapshot = dict(conversation_id=cid, provider='claude-code', model=model, busy=False,
                    analysis_only=False, context={'page_key': 'v9_backtest'},
                    messages=[{'role': 'assistant', 'content': 'Zuerst auf Hyperliquid, danach dieselben Varianten. '
                               'Wenn du möchtest, schreib **„4a8 testen“**, dann bereite ich den ersten Test vor.'}])
    posts, errors = [], []
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(6000)
        page.on('pageerror', lambda exc: errors.append(str(exc)))

        def respond(route):
            """No model, queue or real account is reachable."""
            path = urlparse(route.request.url).path
            if path == '/app/fixture.html':
                route.fulfill(content_type='text/html', body='<meta charset="utf-8"><nav id="topnav"></nav><script>'
                              'window.PBGUI_NAV_CONFIG={current:"v9_backtest",authenticated:true};'
                              '</script><script src="/app/pbgui_nav.js"></script>')
            elif path.startswith('/app/'):
                asset = ROOT / 'frontend' / path.removeprefix('/app/')
                route.fulfill(body=asset.read_bytes() if asset.is_file() else b'',
                              content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
            elif path.startswith('/api/ai/') and route.request.method == 'POST':
                posts.append((path, route.request.post_data_json))
                snapshot['busy'] = True
                route.fulfill(json={})
            elif path == '/api/ai/status':
                route.fulfill(json={'providers': {'claude-code': {'connected': True}}})
            elif path == '/api/ai/models':
                route.fulfill(json={'models': [{'id': model, 'name': model, 'default': True}]})
            elif path == '/api/ai/conversations':
                route.fulfill(json={'conversations': [{'conversation_id': cid, 'title': 'Study', 'model': model}]})
            elif path == '/api/ai/conversations/' + cid:
                route.fulfill(json=snapshot)
            elif path == '/api/ai/proposals':
                route.fulfill(json={'proposals': []})
            else:
                route.fulfill(json={})

        page.route('**/*', respond)
        page.goto('http://fixture.test/app/fixture.html')
        page.locator('#pbgui-ai-btn').click()
        buttons = page.locator('.pai-quick-options button')
        expect(buttons).to_have_count(3)
        assert not posts
        page.locator('.pai-compose textarea').fill('draft')
        buttons.nth(int(autonomous)).click()
        expect(buttons).to_have_count(0)
        assert len(posts) == 1 and posts[0][0] == f'/api/ai/conversations/{cid}/turns'
        message = posts[0][1]['message']
        if autonomous:
            assert '12 lokale Backtests' in message and 'Freigabe' in message
        else:
            assert message == '4a8 testen'
        expect(page.locator('.pai-compose textarea')).to_have_value('draft')
        assert not errors
        browser.close()
