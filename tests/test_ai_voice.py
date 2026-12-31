"""Offline checks for the authenticated, bounded speech endpoint."""
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from api import ai, auth
from backend.ai import ai_voice


def test_dictation_endpoint(monkeypatch):
    app = FastAPI()
    app.include_router(ai.router, prefix='/api/ai')
    app.add_middleware(auth.BrowserOriginMiddleware)
    app.dependency_overrides[auth.require_auth] = lambda: object()
    route = '/api/ai/dictation?language=de'
    headers = {'Origin': 'http://testserver', 'Content-Type': 'application/octet-stream'}
    calls = []

    def transcribe(audio, **options):
        calls.append((len(audio), options))
        return iter([SimpleNamespace(text=' Hallo Welt!', avg_logprob=-0.2, no_speech_prob=0.02, compression_ratio=1.2)]), None

    monkeypatch.setattr(ai_voice, '_model', lambda *_: SimpleNamespace(transcribe=transcribe))
    with TestClient(app) as client:
        assert client.post(route, content=b'x'*4000).status_code == 415
        assert client.post(route, headers={**headers,'Origin':'https://foreign.test'}, content=b'x'*4000).status_code == 403
        for size, status in [(300,422), (4001,422), (ai_voice.MAX_BYTES + 2,413)]:
            assert client.post(route, headers=headers, content=bytes(size)).status_code == status
        assert not calls
        response = client.post(route, headers=headers, content=bytes(32000))
        assert response.json() == {'text': 'Hallo Welt!'}
        assert response.headers['cache-control'] == 'no-store'
        assert calls[0][0] == 16000 and calls[0][1]['language'] == 'de'
        app.dependency_overrides.clear()
        assert client.post(route, headers=headers, content=bytes(32000)).status_code == 401


def test_missing_model_never_returns_internal_paths(monkeypatch):
    def missing(*_):
        raise FileNotFoundError('/private/model')
    monkeypatch.setattr(ai_voice, '_model', missing)
    with pytest.raises(ai_voice.VoiceUnavailable):
        ai_voice.transcribe(bytes(32000), 'de')


def test_local_vocabulary_and_confidence_gate(tmp_path, monkeypatch):
    """Keep the precise hostname including leading zeroes and reject unreliable recognition."""
    monkeypatch.setattr(ai_voice, 'PBGDIR', tmp_path)
    monkeypatch.setattr(ai_voice, 'load_ini', lambda *_: 'controller')
    root = tmp_path / 'data/vpsmanager/hosts'
    for host in ('manibot01', 'manibot02', 'manibot51', 'not a host', '192.0.2.1'):
        (root / host).mkdir(parents=True)
    (root / 'manibot02' / 'config.json').write_text('secret')
    (root / 'alias').symlink_to(root / 'manibot02', target_is_directory=True)
    result = SimpleNamespace(text='Update PBGui auf manibot02', avg_logprob=-0.28,
                             no_speech_prob=0.02, compression_ratio=1.1)

    def transcribe(audio, **options):
        hints = options['hotwords'].split(', ')
        assert {'PBGui', 'controller', 'manibot01', 'manibot02', 'manibot51'} <= set(hints)
        assert not {'alias', 'secret', '192.0.2.1', 'not a host'} & set(hints)
        assert options['beam_size'] > 1
        return iter([result]), None

    monkeypatch.setattr(ai_voice, '_model', lambda *_: SimpleNamespace(transcribe=transcribe))
    assert ai_voice.transcribe(bytes(32000), 'de') == 'Update PBGui auf manibot02'
    result.text = 'Update PBGui auf manibot09'
    assert ai_voice.transcribe(bytes(32000), 'de') == result.text
    for field, bad in [('avg_logprob', -0.95), ('no_speech_prob', 0.9), ('compression_ratio', 3.0)]:
        with monkeypatch.context() as patch:
            patch.setattr(result, field, bad)
            with pytest.raises(ai_voice.VoiceUnclear):
                ai_voice.transcribe(bytes(32000), 'de')


def test_voice_settings_and_openai_test(tmp_path, monkeypatch):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock
    from backend.ai.ai_chat import AICredentialStore
    import io
    import wave

    owner = SimpleNamespace(user_id='one')
    key = 'sk-proj-' + 'a' * 32
    calls = []
    response = SimpleNamespace(status=200)

    @asynccontextmanager
    async def post(url, **kwargs):
        assert url == 'https://api.openai.com/v1/audio/transcriptions'
        assert kwargs['headers']['Authorization'] == 'Bearer ' + key
        assert not kwargs['allow_redirects']
        fields = [(params['name'], value) for params, _, value in kwargs['data']._fields]
        assert ('model', 'gpt-transcribe') in fields
        with wave.open(io.BytesIO(dict(fields)['file'])) as audio:
            assert (audio.getframerate(), audio.getnchannels(), audio.getsampwidth()) == (16000, 1, 2)
            assert audio.readframes(2000) == bytes(4000)
        calls.append(fields)
        yield response

    service = SimpleNamespace(credentials=AICredentialStore(tmp_path),
                              _http_session=AsyncMock(return_value=SimpleNamespace(post=post)),
                              _read_json_response=AsyncMock(return_value={'text': 'Update PBGui auf manibot02.'}))
    monkeypatch.setattr(ai, 'get_ai_chat_service', lambda: service)
    monkeypatch.setattr(ai_voice, '_vocabulary', lambda: ai_voice.TERMS + ', manibot62, manibot02')
    app = FastAPI()
    app.include_router(ai.router)
    app.dependency_overrides[auth.require_auth] = lambda: owner
    cloud = '/dictation?engine=openai&language=de'
    audio = dict(content=bytes(4000), headers={'Content-Type': 'application/octet-stream'})
    with TestClient(app) as client:
        assert client.put('/voice', json={'engine':'openai'}).status_code == 400
        assert client.put('/voice/key', json={'api_key':key}).json()['has_key']
        assert key not in client.get('/voice').text
        assert next(tmp_path.glob('*.voice.json')).stat().st_mode & 0o777 == 0o600
        owner.user_id = 'two'
        assert not client.get('/voice').json()['has_key']
        assert client.post(cloud+'&test=true', **audio).status_code == 400
        owner.user_id = 'one'
        assert client.post(cloud, **audio).status_code == 400
        assert not calls
        result = client.post(cloud+'&test=true', **audio).json()
        assert result['host_choices'] == ['manibot02','manibot62']
        assert ('languages[]', 'de') in calls[0] and ('keywords[]','manibot62') not in calls[0]
        assert client.get('/voice').json()['engine'] == 'local'
        assert client.put('/voice', json={'engine':'openai','share_hosts':True}).status_code == 200
        assert client.post('/dictation?engine=openai&language=auto&share_hosts=true', **audio).status_code == 200
        assert ('keywords[]','manibot62') in calls[1] and 'languages[]' not in dict(calls[1])
        response.status = 401
        error = client.post(cloud+'&share_hosts=true', **audio)
        assert '401' in error.text and key not in error.text
        assert client.delete('/voice/key').json()['engine'] == 'local'
        assert key not in next(tmp_path.glob('*.voice.json')).read_text()
        app.dependency_overrides.clear()
        assert client.get('/voice').status_code == 401


def test_voice_model_selection(monkeypatch):
    app = FastAPI()
    app.include_router(ai.router)
    app.dependency_overrides[auth.require_auth] = lambda: object()
    models = []
    monkeypatch.setattr(ai_voice, 'download', models.append)
    def transcribe(pcm, language, model, device):
        assert (language, model, device) == ('auto', 'large-v3-turbo', 'cuda')
        return 'ok'
    monkeypatch.setattr(ai_voice, 'transcribe', transcribe)
    with TestClient(app) as client:
        assert client.post('/voice/models/arbitrary').status_code == 400
        assert client.post('/voice/models/medium').status_code == 200 and models == ['medium']
        result = client.post('/dictation?language=auto&model=large-v3-turbo&device=cuda',
                             content=bytes(4000), headers={'Content-Type':'application/octet-stream'})
        assert result.json() == {'text':'ok'}


def test_voice_target_boundaries(monkeypatch):
    monkeypatch.setattr(ai_voice, '_vocabulary', lambda: ai_voice.TERMS + ', manibot02, manibot62, other01')
    assert ai_voice.host_choices('manibot02 und other01') == {'multiple_hosts': True}
    assert ai_voice.host_choices('manibot02 manibot62') == {'multiple_hosts': True}
    assert ai_voice.host_choices('MANIBOT62.') == {'host_choices':['manibot62','manibot02']}
    assert not ai_voice.host_choices('other-manibot02.example')


def test_local_model_manager(tmp_path, monkeypatch):
    from backend.ai.ai_chat import AICredentialStore
    from backend.ai import ai_voice_models as catalog
    from backend.ai import ai_voice_setup as voice

    root = tmp_path / "cache"
    monkeypatch.setattr(catalog, "cache_root", lambda: root)
    monkeypatch.setattr(catalog, "hardware", lambda: dict(cpu="test", gpu="none", cuda=False))
    service = SimpleNamespace(credentials=AICredentialStore(tmp_path / "credentials"))
    monkeypatch.setattr(ai, 'get_ai_chat_service', lambda: service)
    repo = catalog.repository(root, "base")
    snap = repo / "snapshots" / ("a" * 40)
    snap.mkdir(parents=True)
    (repo / "refs").mkdir()
    (repo / "refs/main").write_text("a" * 40)
    shared = root / "blobs" / "test"
    shared.parent.mkdir()
    shared.write_bytes(bytes(1000))
    (snap / "model.bin").symlink_to(shared)
    for filename in ["config.json", "vocabulary.txt", "tokenizer.json"]:
        (snap / filename).write_bytes(b'{}')
    sibling = catalog.repository(root, "medium")
    sibling.mkdir()
    (sibling / 'file.incomplete').write_bytes(bytes(113))
    catalog.repository(root, "large-v3").symlink_to(sibling, target_is_directory=True)

    app = FastAPI()
    app.include_router(ai.router)
    app.add_middleware(auth.BrowserOriginMiddleware)
    app.dependency_overrides[auth.require_auth] = lambda: SimpleNamespace(user_id="tester")
    url = "/voice/models"
    with TestClient(app, headers={'Origin':'http://testserver'}) as client:
        result = client.get(url).json()
        models = {row["name"]: row for row in result['models']}
        assert result['free'] > 0 and not result['cuda']
        assert models['base']['installed'] and models['base']['size'] == 1046
        assert models['base']['shared'] == 1000 and models['base']['reclaimable'] == 46
        assert not models['medium']['installed'] and models['medium']['size'] == 113
        assert not models['small']['present']
        assert models['large-v3']['unsafe']
        assert client.delete(url+'/large-v3').status_code == 409 and sibling.exists()
        assert client.delete(url+'/unknown').status_code == 400
        assert client.delete(url+'/base', headers={'Origin':'https://foreign.test'}).status_code == 403
        assert client.delete(url+'/small').status_code == 409
        assert client.put('/voice',json={'model':'base','language':'fr'}).status_code == 200
        assert client.get('/voice').json()['language'] == 'fr'
        assert 'it' in client.get('/voice').json()['languages']
        assert client.put('/voice',json={'language':'bogus'}).status_code == 422
        assert client.delete(url+'/base').status_code == 409
        assert client.put('/voice',json={'model':'small','language':'it'}).status_code == 200
        other = ai.owner_key('other')
        voice.preferences(service.credentials, other, voice.VoiceSettings(model='base'))
        assert client.delete(url+'/base').status_code == 409
        voice.preferences(service.credentials, other, voice.VoiceSettings())
        with ai_voice._inference:
            assert client.delete(url+'/base').status_code == 409
        assert client.delete(url+'/base').status_code == 200
        assert shared.exists() and not repo.exists() and sibling.exists()
        app.dependency_overrides.clear()
        assert client.delete(url+'/medium').status_code == 401 and sibling.exists()


def test_voice_transfer_before_cache_write(monkeypatch, capsys):
    from backend.ai import ai_voice_download as worker

    hub = SimpleNamespace(_get_progress_bar_context=lambda **kw: 'original')
    worker.install_progress(hub)
    assert hub._get_progress_bar_context(total=1200) == 'original'
    clock = iter([0, 1, 2])
    monkeypatch.setattr(worker, 'monotonic', lambda: next(clock))
    with hub._get_progress_bar_context(total=1600000000) as bar:
        bar.update(400000000)
        bar.update(1200000000)
    lines = capsys.readouterr().out.splitlines()
    assert lines == ['bytes 0 1600000000','bytes 400000000 1600000000','bytes 1600000000 1600000000']

    class Worker:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        @property
        def stdout(self):
            yield lines[0]
            yield lines[1]
            state = ai_voice.download_status()
            assert state['downloading'] == 'large-v3-turbo'
            assert state['transfer']['done'] == 400000000
            yield lines[2]

        def wait(self):
            return 0

    monkeypatch.setattr(ai_voice.subprocess, 'Popen', lambda *args, **kwargs: Worker())
    monkeypatch.setattr(ai_voice.catalog, 'cache_root', lambda: None)
    monkeypatch.setattr(ai_voice.catalog, 'inspect_model', lambda *args: {'installed':True})
    ai_voice.download('large-v3-turbo')
    assert ai_voice.download_status() == {'downloading':None}
