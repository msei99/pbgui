"""Offline browser coverage for profile routing in the compact AI drawer."""
from pathlib import Path
from urllib.parse import urlparse, parse_qs
from browser_driver import sync_browser


def test_drawer_profile_selection_routes_models_and_chats():
    """Both profiles are selectable and requests use the selected subscription."""
    source = (Path(__file__).resolve().parents[2] / 'frontend/js/ai_drawer.js').read_text()
    created = []
    models = []
    errors = []
    work = 'b' * 32
    with sync_browser() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page()
        page.on('pageerror', lambda error: errors.append(str(error)))

        def route_request(route):
            """Mock all requests without contacting any provider."""
            url = urlparse(route.request.url)
            path = url.path
            if path == '/':
                route.fulfill(content_type='text/html', body='<html><body></body></html>')
            elif path.endswith('/status'):
                route.fulfill(json={'providers': {'chatgpt': {'connected': True, 'profiles': [
                    {'id': 'default', 'name': 'Personal'}, {'id': work, 'name': 'Work'}]}}})
            elif path.endswith('/usage'):
                profile = parse_qs(url.query).get('profile', ['default'])[0]
                route.fulfill(json={'email': profile + '@example.test', 'limits': [{'usedPercent': 3.8, 'windowDurationMins': 43200}]})
            elif path.endswith('/models'):
                profile = parse_qs(url.query)['profile'][0]
                models.append(profile)
                route.fulfill(json={'models': [{'id': 'model-' + profile, 'name': 'Test model'}]})
            elif path.endswith('/conversations') and route.request.method == 'POST':
                created.append(route.request.post_data_json)
                route.fulfill(status=400, json={'detail': 'Fixture stops before creating a real chat'})
            elif path.endswith('/conversations'):
                route.fulfill(json={'conversations': []})
            else:
                route.fulfill(json={})

        page.route('**/*', route_request)
        page.goto('http://pbgui.test/')
        page.add_script_tag(content=(Path(__file__).resolve().parents[2] / 'frontend/js/ai_usage.js').read_text())
        page.add_script_tag(content=source)
        page.evaluate('window.PBGuiAI.open()')
        page.wait_for_function("document.querySelector('#pai-model').value === 'model-default'")
        assert page.locator('#pai-provider option').all_text_contents() == ['ChatGPT · Personal', 'ChatGPT · Work']
        page.locator('#pai-provider').select_option('chatgpt:' + work)
        page.wait_for_function("document.querySelector('#pai-model').value === 'model-' + 'b'.repeat(32)")
        page.get_by_role('button', name='New', exact=True).click()
        page.wait_for_function("document.body.textContent.includes('Fixture stops')")
        page.wait_for_function("document.querySelector('#pai-usage').textContent.includes('96.2% remaining')")
        assert work + '@example.test' in page.locator('#pai-usage').inner_text()
        assert created[0]['provider'] == 'chatgpt'
        assert created[0]['profile'] == work
        assert models[-1] == work
        assert not errors
        browser.close()


def test_drawer_microphone_drafts_and_explicit_voice_send():
    """Drive the shared drawer with synthetic PCM and no real microphone or chat service."""
    root = Path(__file__).resolve().parents[2] / 'frontend'
    created = []
    errors = []
    phrases = iter(['Status prüfen.', 'Nachricht senden.', 'Update PBGui auf manibot62.', 'Nachricht senden.', 'Null zwei.', 'Nachricht senden.'])
    with sync_browser() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(5000)
        page.on('pageerror', lambda error: errors.append(str(error)))

        def route_request(route):
            url = urlparse(route.request.url)
            if url.path == '/':
                route.fulfill(content_type='text/html', body='<html><body></body></html>')
            elif url.path.endswith('/status'):
                route.fulfill(json={'providers': {'chatgpt': {'connected': True}}})
            elif url.path.endswith('/models'):
                route.fulfill(json={'models': [{'id': 'test', 'name': 'Test model'}]})
            elif url.path.endswith('/voice'):
                route.fulfill(json=dict(engine='openai', language='de', model='small', device='cpu', share_hosts=False))
            elif url.path.endswith('/dictation'):
                assert url.path == '/mounted/api/ai/dictation' and url.query == 'language=de&engine=openai&model=small&device=cpu&share_hosts=false'
                assert {k.lower(): v for k, v in route.request.headers.items()}['content-type'] == 'application/octet-stream'
                phrase = next(phrases)
                route.fulfill(json={'text': phrase, 'host_choices': ['manibot62','manibot02'] if 'manibot' in phrase else []})
            elif url.path.endswith('/conversations') and route.request.method == 'POST':
                created.append(route.request.post_data_json)
                route.fulfill(status=400, json={'detail': 'Test send reached the chat endpoint'})
            elif url.path.endswith('/conversations'):
                route.fulfill(json={'conversations': []})
            else:
                route.fulfill(json={})

        page.route('**/*', route_request)
        page.goto('https://pbgui.test/')
        page.evaluate("""() => {
          window.PBGUI_BASE_PREFIX='/mounted';
          window.stopped=0;
          window.AudioWorkletProcessor=class {constructor(){this.port={postMessage: data=>window.port.onmessage({data:data.slice()})}}};
          window.registerProcessor=(name, cls)=>window.processor=new cls();
          window.AudioWorkletNode=class {
            constructor(){this.port=window.port={};} connect(){} disconnect(){}
          };
          window.AudioContext=class {
            constructor(){this.sampleRate=16000;this.audioWorklet={addModule: async url=>window.moduleURL=String(url)};}
            async close(){} async resume(){}
            createMediaStreamSource(){return {connect:node=>node}}
          };
          navigator.mediaDevices.enumerateDevices=async()=>['headset','laptop'].map(deviceId=>({
            deviceId,kind:'audioinput',label:deviceId
          }));
          navigator.mediaDevices.getUserMedia=async({audio})=>{
            window.deviceId=audio.deviceId?.exact || 'laptop';
            const track={stop(){window.stopped++},getSettings:()=>({deviceId:window.deviceId})};
            return {getTracks:()=>[track],getAudioTracks:()=>[track]};
          };
          window.speak=()=>{
            processor.process([[new Float32Array(4800).fill(0.1)]]);
            processor.process([[new Float32Array(16000)]]);
          };
        }""")
        for filename in ('ai_voice_worklet.js', 'ai_usage.js', 'ai_drawer.js'):
            page.add_script_tag(content=(root / 'js' / filename).read_text())
        page.evaluate('window.PBGuiAI.open()')
        page.wait_for_function("document.querySelector('.pai-empty') && !document.querySelector('.pai-compose .primary').disabled")
        mic = page.locator('.pai-mic')
        prompt = page.locator('.pai-compose textarea')
        prompt.fill('Entwurf')
        mic.click()
        page.locator('[aria-label="Dictation language"]').select_option('de')
        page.wait_for_function("window.port?.onmessage != null")
        assert page.evaluate('moduleURL') == 'https://pbgui.test/mounted/app/js/ai_voice_worklet.js?v=1'
        page.wait_for_function("document.querySelector('.pai-voice-device').value==='laptop'")
        page.locator('.pai-voice-device').select_option('headset')
        page.wait_for_function("window.deviceId==='headset' && window.port?.onmessage != null")
        page.evaluate("processor.process([[new Float32Array(1600).fill(0.1)]])")
        assert page.evaluate("document.querySelector('.pai-voice-level').value") > -25
        page.evaluate("speak()")
        page.wait_for_function("document.querySelector('.pai-compose textarea').value === 'Entwurf Status prüfen.'")
        page.evaluate("speak()")
        page.wait_for_function("document.querySelector('.pai-compose textarea').value.endsWith('Nachricht senden.')")
        assert not created
        mic.click()
        assert page.evaluate('stopped') == 2
        prompt.fill('')
        mic.click()
        page.wait_for_function("document.querySelector('.pai-voice-status').textContent.includes('Listening… OpenAI')")
        page.locator('.pai-voice-options input').click()
        page.evaluate("speak()")
        page.wait_for_function("document.querySelector('.pai-compose textarea').value === 'Update PBGui auf manibot62.'")
        assert not created
        page.evaluate("speak()")
        page.wait_for_function("document.querySelector('.pai-voice-status').textContent.includes('Ziffern')")
        assert not created
        page.evaluate("speak()")
        page.wait_for_function("document.querySelector('.pai-compose textarea').value === 'Update PBGui auf manibot02.'")
        assert not created
        page.evaluate("speak()")
        page.wait_for_function("document.body.textContent.includes('Test send reached')")
        assert len(created) == 1
        assert page.evaluate("document.querySelector('.pai-compose textarea').value") == 'Update PBGui auf manibot02.'
        assert page.evaluate('stopped') == 3
        mic.click()
        page.wait_for_function("document.querySelector('.pai-voice-status').textContent.includes('Listening')")
        page.evaluate('PBGuiAI.close()')
        assert page.evaluate('stopped') == 4
        page.evaluate('''() => {
          navigator.mediaDevices.getUserMedia = async () => {throw new DOMException('Denied', 'NotAllowedError')};
          PBGuiAI.open();
        }''')
        mic.click()
        page.wait_for_function("document.querySelector('.pai-status').textContent.includes('Allow microphone')")
        assert mic.get_attribute('aria-pressed') == 'false'
        assert page.evaluate("document.querySelector('.pai-compose textarea').value") == 'Update PBGui auf manibot02.'
        assert len(created) == 1
        assert not errors
        browser.close()
