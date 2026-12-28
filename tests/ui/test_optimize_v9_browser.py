"""Native PB9 Optimize uses the production shared page with isolated browser APIs."""
import copy
import hashlib
import json
import mimetypes
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from browser_driver import sync_browser

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def native_page(tmp_path, request):
    """Serve only public assets and fixture metadata, never production configs/jobs."""
    metadata = json.loads((ROOT/'tests/fixtures/pb9_optimize_metadata.json').read_text())
    from backend.pb9.pb9_parameter_help import populate_pb9_field_help
    docs = tmp_path/'docs'
    docs.mkdir()
    (docs/'configuration.md').write_text('## Shared Bot Policy\n\n- **bot.portfolio.hedge_mode**: Original hedge policy.\n'
        '## Bot Settings\n\nLocal HSL settings inherit from `bot.global.risk.hsl`, with optional directional pins.\n')
    populate_pb9_field_help(tmp_path, metadata['fields'])
    config = copy.deepcopy(metadata['template'])
    config['bot']['global']['universe']['approved_coins'] = ['HYPE']
    config['backtest'].update(starting_balance=1000, start_date='2025-01-01', end_date='2025-02-01')
    config['pbgui'] = {'custom_fixture': {'preserve': True}}
    template = (ROOT/'frontend/v7_optimize.html').read_text()
    for key,value in {'API_BASE':'/api/optimize-v9','BASE_PREFIX':'','WS_BASE':'ws://native.test/api/optimize-v9',
        'LIMITS_META':'{}','VERSION':'test','SERIAL':'test','OPTIMIZE_VERSION':'v9',
        'OPTIMIZE_LABEL':'V9','BACKTEST_VERSION':'v9','OPTIMIZE_NAV_TITLE':'PBv9 OPTIMIZE',
        'OPTIMIZE_NAV_CURRENT':'v9_optimize','NAV_HASH':'test'}.items():
        template=template.replace('%%'+key+'%%',value)
    errors, calls, saved = [], [], []
    controls = getattr(request, 'param', {})
    def serve(route):
        """Fulfil every request without outbound network or runtime-data access."""
        path=urlsplit(route.request.url).path
        calls.append(path)
        if path=='/api/optimize-v9/main_page':
            route.fulfill(content_type='text/html',body=template)
        elif path.startswith('/app/'):
            asset=(ROOT/'frontend'/path.removeprefix('/app/')).resolve()
            assert asset.is_relative_to(ROOT/'frontend')
            route.fulfill(status=200 if asset.is_file() else 404,body=asset.read_bytes() if asset.is_file() else b'',
                content_type=mimetypes.guess_type(asset.name)[0] or 'application/octet-stream')
        elif path.endswith('/metadata'):
            if controls.get('hold_metadata'):
                controls['metadata_route'] = route
                controls['metadata'] = metadata
            else:
                route.fulfill(json=metadata)
        elif path == '/api/optimize-v9/configs' and controls.get('hold_configs'):
            controls['configs_route'] = route
        elif path=='/api/optimize-v9/settings':
            route.fulfill(json={'exchange_options':metadata['exchange_options']['optimize'],
                'cpu':1,'cpu_max':4,'host_cpu_count':4,'autostart':False,'cpu_override':True,
                'use_pbgui_market_data':True})
        elif path.endswith('/configs/new-config'):
            route.fulfill(json={'config':config})
        elif path == '/api/optimize-v9/preparation-manifests':
            body = route.request.post_data_json
            digest = hashlib.sha256(body['text'].encode()).hexdigest()
            route.fulfill(json={'manifest':{'name':body['name'],'sha256':digest,'artifact':digest}})
        elif path.endswith('/coins/status'):
            route.fulfill(json={'symbols':['BTC','HYPE'],'catalog':[
                {'config_id':coin,'coin':coin,'display':coin,
                 'resolutions':[{'exchange':'bybit','symbol':coin+'/USDT:USDT'}]}
                for coin in ('BTC','HYPE')],'statuses':{}})
        elif path.endswith('/configs/parity') and route.request.method=='PUT':
            saved.append(route.request.post_data_json)
            route.fulfill(json={'ok':True})
        elif path=='/api/vast-v9/fragment':
            route.fulfill(content_type='text/html',body=(ROOT/'frontend/vast.html').read_text())
        elif path=='/api/vast-v9/jobs':
            route.fulfill(json={'jobs':[],'workers':[],'worker':None,'queue':{},
                'profile':{'runtime':'pb9','published':False,'reason':'Native PB9 worker image has not been published.'}})
        else:
            route.fulfill(json={})
    with sync_browser() as runner:
        browser=runner.chromium.launch(headless=True)
        try:
            page=browser.new_page(viewport={'width':1440,'height':1000})
            page.set_default_timeout(10000)
            page.on('pageerror',lambda error: errors.append(str(error)))
            page.route('**/*',serve)
            page.route_web_socket('**/*',lambda socket:socket.on_message(lambda message:None))
            page.goto('http://native.test/api/optimize-v9/main_page')
            if controls.get('hold_configs'):
                page.wait_for_function("document.getElementById('configs-tbody').getAttribute('aria-busy')==='true'")
            else:
                page.wait_for_function('!state.initialLoadPending')
            yield page,config,errors,calls,saved
        finally:
            browser.close()


@pytest.mark.parametrize('native_page', [{'hold_configs': True, 'hold_metadata': True}], indirect=True)
def test_native_config_rows_render_within_one_second_before_native_work(native_page, request):
    """Render authoritative rows first while native metadata remains unresolved."""
    page, _, errors, calls, _ = native_page
    controls = request.node.callspec.params['native_page']
    page.wait_for_function("document.getElementById('config-count-chip').textContent==='Loading configs…'")
    assert '0 configs' not in page.locator('#configs-toolbar').inner_text()
    assert 'No optimize configs found.' not in page.locator('#configs-tbody').inner_text()
    assert '/api/optimize-v9/metadata' not in calls
    assert '/api/optimize-v9/queue' not in calls
    page.evaluate("""() => {
        window.configListStarted = performance.now();
        new MutationObserver((_, observer) => {
            if (document.querySelector('#configs-tbody tr[data-name]')) {
                window.configListRendered = performance.now(); observer.disconnect();
            }
        }).observe(document.getElementById('configs-tbody'), {childList:true});
    }""")
    controls['configs_route'].fulfill(json={'configs': [{
        'name': 'fixture-hype', 'exchange': ['bybit', 'hyperliquid'],
        'strategy': 'trailing_martingale', 'start_date': '2025-01-16',
        'end_date': 'now', 'modified': '2026-01-01T12:00:00',
        'backtest_count': None, 'backtest_count_status': 'pending',
    }]})
    page.wait_for_function('window.configListRendered !== undefined')
    assert page.evaluate('window.configListRendered-window.configListStarted') < 1000
    assert page.locator('#configs-tbody tr[data-name="fixture-hype"]').is_visible()
    assert page.locator('#config-count-chip').text_content() == '1 configs'
    assert page.locator('#configs-tbody').get_attribute('aria-busy') == 'false'
    assert page.evaluate('state.initialLoadPending')  # Native metadata has not completed.
    assert calls.count('/api/optimize-v9/configs') == 1
    controls['metadata_route'].fulfill(json=controls['metadata'])
    page.wait_for_function('!state.initialLoadPending')
    assert not errors


@pytest.mark.parametrize('native_page', [{'hold_configs': True}], indirect=True)
@pytest.mark.parametrize('failed', [False, True])
def test_native_initial_config_loading_distinguishes_empty_and_failed(native_page, request, failed):
    """An unanswered or failed request never claims that saved configs are absent."""
    page, _, errors, _, _ = native_page
    controls = request.node.callspec.params['native_page']
    assert page.locator('#config-count-chip').text_content() == 'Loading configs…'
    controls['configs_route'].fulfill(status=503 if failed else 200,
        json={'detail': 'Fixture unavailable'} if failed else {'configs': []})
    page.wait_for_function('!state.initialLoadPending')
    assert page.locator('#config-count-chip').text_content() == ('Config load failed' if failed else '0 configs')
    assert ('Could not load optimize configs.' if failed else 'No optimize configs found.') in page.locator('#configs-tbody').inner_text()
    assert page.locator('#configs-tbody').get_attribute('aria-busy') == 'false'
    assert not errors


@pytest.mark.parametrize('action', ['row', 'selected'])
def test_saved_cloud_config_queue_is_visible_before_inventory_poll(native_page, action):
    """Both saved-config actions publish accepted preparations before slow inventories."""
    page, _, errors, calls, _ = native_page
    page.wait_for_function('!!window.PBGuiVast')
    job = {'id': 'e' * 32, 'config_name': 'visible-now', 'runtime': 'pb9',
           'status': 'preparing', 'created_at': 1, 'input_progress': {}}
    held, posts, local_reads = [], [], []

    def inventory(route):
        """Keep inventory replies pending until the confirmed row has rendered."""
        held.append(route)

    def queue(route):
        """Acknowledge only the isolated fixture job, without starting anything."""
        if route.request.method == 'POST':
            posts.append(route.request.post_data_json)
            route.fulfill(json={'ok': True, 'execution': 'vast', 'job': job})
        else:
            local_reads.append(route)

    page.route('**/api/vast-v9/jobs', inventory)
    page.route('**/api/optimize-v9/queue', queue)
    page.evaluate("""() => {
        state.configs = [{name:'visible-now', exchange:['bybit']}];
        renderConfigs();
        // Begin an older inventory read that must not erase a new confirmation.
        PBGuiVast.acceptQueuedJob({id:'f'.repeat(32), config_name:'earlier', status:'complete'});
    }""")
    page.wait_for_function("PBGuiVast.queueItems().length === 1")
    if action == 'row':
        page.locator('#configs-tbody .cfg-queue').click()
        page.evaluate("setPanel('queue')")
    else:
        page.locator('#configs-tbody tr[data-name="visible-now"]').click()
        page.locator('#btn-queue-selected').click()
    page.locator('#queue-tbody tr[data-filename="vast:' + job['id'] + '"]').wait_for(timeout=1000)
    assert posts == [{'name': 'visible-now'}]
    assert not local_reads
    assert held
    # Even the older, empty inventory response cannot remove the accepted row.
    held[0].fulfill(json={'jobs': [], 'workers': [], 'queue': {}})
    page.wait_for_timeout(100)
    assert page.locator('#queue-tbody tr[data-filename="vast:' + job['id'] + '"]').is_visible()
    assert not errors


@pytest.mark.parametrize('action', ['row', 'selected'])
def test_saved_local_config_queue_still_loads_local_inventory(native_page, action):
    """Shared enqueueing retains the authoritative local queue read for CPU jobs."""
    page, _, errors, _, _ = native_page
    reads, posts = [], []

    def queue(route):
        """Return an isolated local queue entry after acknowledgement."""
        if route.request.method == 'POST':
            posts.append(route.request.post_data_json)
            route.fulfill(json={'ok': True, 'filename': 'local-fixture', 'execution': 'local'})
        else:
            reads.append(True)
            route.fulfill(json={'items': [{'filename': 'local-fixture', 'name': 'local-now',
                                          'status': 'queued', 'exchange': 'bybit'}]})

    page.route('**/api/optimize-v9/queue', queue)
    page.evaluate("""() => {
        state.configs = [{name:'local-now', exchange:['bybit']}]; renderConfigs();
    }""")
    if action == 'row':
        page.locator('#configs-tbody .cfg-queue').click()
        page.wait_for_function("state.queue.some(item => item.filename === 'local-fixture')")
        page.evaluate("setPanel('queue')")
    else:
        page.locator('#configs-tbody tr[data-name="local-now"]').click()
        page.locator('#btn-queue-selected').click()
    page.locator('#queue-tbody tr[data-filename="local-fixture"]').wait_for()
    assert posts == [{'name': 'local-now'}]
    assert reads
    assert not errors


@pytest.mark.parametrize('handoff', ['loop', 'refine'])
def test_loop_optimizer_draft_keeps_vast_stagnation_and_training_holdout(native_page, monkeypatch, handoff):
    """Read owned Loop/Refine drafts into the real editor before isolated Vast dispatch."""
    from backend.optimize.scenario_windows import preview_windows
    from types import SimpleNamespace
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from api import loop_optimizer_v9 as loops, backtest_v9 as backtest
    from api.auth import require_auth
    from api.pb9 import PB9RequestOwner
    page, source, errors, calls, saved = native_page
    windows = [{'id': f'w{i}', 'label': f'train_{i}', 'role': 'training',
                'start_date': f'2025-0{i}-01', 'end_date': f'2025-0{i}-28', 'scenario': {}}
               for i in range(1, 5)]
    windows.append({'id': 'h', 'label': 'holdout', 'role': 'holdout',
                    'start_date': '2025-05-01', 'end_date': '2025-05-28', 'scenario': {}})
    plan = preview_windows({'start_date': '2025-01-01', 'end_date': '2025-05-28', 'windows': windows})
    frozen = copy.deepcopy(source)
    frozen['backtest'].update(start_date='2025-01-01', end_date='2025-05-28', suite_enabled=True,
                             scenarios=copy.deepcopy(plan['training_scenarios']), reducer={'default': 'mean'})
    frozen['optimize'].update(backend='gpu', iters=20_000_000, write_all_results=True)
    frozen['pbgui'].update(execution='vast', scenario_template=copy.deepcopy(plan['provenance']),
        optimize_seed_mode='self', starting_config=True, optimize_runtime={
            'mode': 'pareto_seed', 'source': '__self__', 'convergence_config': {
                'convergence_enabled': True, 'convergence_min_exact': 32768,
                'convergence_patience': 32768, 'convergence_tolerance_pct': .2}})
    overrides = {'HYPE': {'risk': {'max_positions': 1}}}
    session = SimpleNamespace(user_id='browser-draft-user')
    owner = loops._owner(session)
    row = {'initial_config': frozen, 'settings': {'config_name': 'parity', 'execution': 'vast'},
           'comparison': frozen['backtest'], 'observer_holdouts': plan['holdout_scenarios'],
           'jobs': [{'operation': 'search', 'kind': 'optimizer', 'config': frozen},
                    {'round': 1, 'kind': 'validation',
                     'candidate': {'id': 'selected', 'optimizer_job': 'search'}}],
           'observer_jobs': [{'operation': 'a' * 32, 'kind': 'observer_full_range', 'round': 1,
                              'candidate_id': 'selected', 'config': frozen, 'overrides': overrides,
                              'status': 'complete', 'simulation_complete': True, 'report_done': True}]}
    monkeypatch.setattr(loops, '_controller', SimpleNamespace(store=SimpleNamespace(
        read_runtime=lambda requested_owner, identifier: copy.deepcopy(row) if requested_owner == owner else None)))
    monkeypatch.setattr(backtest, '_drafts', {})
    app = FastAPI()
    app.include_router(loops.router, prefix='/loops')
    app.include_router(backtest.router, prefix='/api/backtest-v9')
    app.dependency_overrides[require_auth] = lambda: session
    app.state.pb9_requests = PB9RequestOwner()
    # Cross the actual authenticated creation/read routes. A canned draft
    # response would hide mismatched session and Loop storage owner IDs.
    with TestClient(app) as client:
        if handoff == 'refine':
            from backend.pb9 import pb9_config
            from backend.optimize.pareto_preset_generator import build_optimize_preset
            def validate(config, *args, **kwargs):
                """Stub only the subprocess; require the actual Optimize validation contract."""
                assert kwargs['validation_target'] == 'optimize'
                candidate = copy.deepcopy(config)
                return {'config': candidate, 'pbgui': candidate.pop('pbgui')}
            monkeypatch.setattr(pb9_config, 'validate_pb9_document', validate)
            monkeypatch.setattr(backtest, '_runtime', lambda cancel: ({}, {'pb9dir': '/fixture/pb9', 'pb9venv': '/fixture/python'}))
            refined = build_optimize_preset(config_context={'optimize_version': 'v9',
                'bot_params': {}, 'suite_metrics': {}, 'scoring_goals': {}},
                full_config_data=frozen, params={'bounds_window_pct': 20, 'risk_adjust': 0})['preset_config']
            response = client.post('/api/backtest-v9/optimize-draft',
                json={'config': refined, 'validation_target': 'optimize'})
            # Backtest drafts have no override bundle in this path.
            overrides = {}
        else:
            response = client.post('/loops/' + 'b' * 32 + '/deep-search-config', json={'operation': 'a' * 32})
        assert response.status_code == 200, response.text
        draft_id = response.json()['draft_id']
        def read_draft(route):
            """Let the real registered PB9 worker read the browser's owned draft."""
            response = client.get(urlsplit(route.request.url).path)
            route.fulfill(status=response.status_code, json=response.json())
        page.route('**/api/backtest-v9/optimize-draft/' + draft_id, read_draft)
        _check_loop_draft_editor(page, frozen, plan, overrides, errors, saved, draft_id)
    assert app.state.pb9_requests.active == 0


def _check_loop_draft_editor(page, frozen, plan, overrides, errors, saved, draft_id):
    """Open, reload and queue the native handoff only into isolated Vast captures."""
    from backend.optimize.scenario_windows import build_validation_plan
    cloud, local = [], []
    page.route('**/api/optimize-v9/configs/prepare', lambda route: route.fulfill(
        json={'config': route.request.post_data_json['config'], 'param_status': {}}))
    page.route('**/api/optimize-v9/configs/parity', lambda route: (
        saved.append(route.request.post_data_json), route.fulfill(json={'ok': True})))
    page.route('**/api/vast-v9/validate-config', lambda route: route.fulfill(json={'valid': True, 'errors': [],
        'metrics': ['cagr_fraction_strategy_equity_ew', 'ulcer_index_fraction_strategy_equity',
                    'peak_recovery_max_days_strategy_equity']}))
    def prepare_cloud(route):
        """Capture the intended dispatch, without creating any paid resources."""
        cloud.append(route.request.post_data_json)
        route.fulfill(json={'queued': True, 'job_id': 'a' * 32, 'status': 'queued'})
    def prepare_local(route):
        """Observe the shared atomic save/queue dispatch without starting an optimizer."""
        payload = route.request.post_data_json
        if route.request.method == 'POST' and payload.get('config', {}).get('pbgui', {}).get('execution') == 'vast':
            cloud.append(payload)
            saved.append(payload)
            job = {'id': 'a' * 32, 'runtime': 'pb9', 'config_name': 'parity',
                   'status': 'preparing', 'kind': 'optimize'}
            route.fulfill(json={'ok': True, 'execution': 'vast', 'filename': job['id'], 'job': job})
        else:
            if route.request.method == 'POST':
                local.append(payload)
            route.fulfill(json={'ok': True, 'items': []})
    page.route('**/api/vast-v9/jobs/prepare', prepare_cloud)
    page.route('**/api/optimize-v9/queue', prepare_local)
    page.goto('http://native.test/api/optimize-v9/main_page?opt_draft_id=' + draft_id + '&draft_name=parity')
    page.wait_for_function("document.getElementById('opted-execution')?.value==='vast'")
    assert page.locator('#opted-convergence-enabled').input_value() == 'true'
    assert page.locator('#opted-opt-backend').input_value() == 'gpu'
    assert page.locator('#opted-iters').input_value() == '20000000'
    page.reload()
    page.wait_for_function("document.getElementById('opted-execution')?.value==='vast'")
    page.locator('#btn-cloud-save-queue').click()
    page.wait_for_function("state.panel==='queue' && !state.editorSaving")
    assert len(cloud) == 1 and not local
    assert cloud[0]['config']['optimize']['iters'] == 20_000_000
    config = saved[0]['config']
    assert config['pbgui']['execution'] == 'vast'
    assert config['pbgui']['optimize_runtime']['convergence_config'] == frozen['pbgui']['optimize_runtime']['convergence_config']
    assert build_validation_plan(config)['holdout_scenarios'] == plan['holdout_scenarios']
    assert len(config['backtest']['scenarios']) == 4
    assert saved[0]['override_configs'] == overrides
    assert not errors, errors


def test_native_editor_roundtrip_and_latest_edits(native_page):
    """Viewing native inherited policy does not create retired keys or pin defaults."""
    page,source,errors,calls,saved=native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    initial=page.evaluate('collectEditorConfig().config')
    # PBGui may manage output paths and preferences, never backfill every inherited bot field.
    assert initial['config_version']==source['config_version']
    assert initial['bot']==source['bot']
    assert initial['optimize']==source['optimize'], _differences(source['optimize'],initial['optimize'])
    assert 'strategy_kind' not in initial['live']
    assert 'approved_coins' not in initial['live']
    page.locator('#opted-starting-balance').fill('2345')
    page.locator('#opted-starting-balance').press('Tab')
    assert page.evaluate('collectEditorConfig().config.backtest.starting_balance')==2345
    assert page.evaluate("JSON.parse(document.getElementById('opted-raw-json').value).backtest.starting_balance")==2345
    assert not page.evaluate('document.documentElement.scrollWidth>innerWidth')
    assert not errors


def test_native_template_saves_without_suite_and_preserves_null_scenarios(native_page):
    """Save the official non-Suite scoring defaults through the real button path."""
    page,source,errors,calls,saved=native_page
    assert source['backtest']['suite_enabled'] is False
    assert any('scenario' in item and item['scenario'] is None for item in source['optimize']['scoring'])
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    page.locator('#opted-name').fill('parity')
    page.locator('#btn-cloud-save').click()
    page.wait_for_function("document.getElementById('btn-cloud-save')?.disabled===false")
    assert len(saved)==1, page.locator('#opted-ohlcv-start-status').text_content()
    assert saved[0]['config']['optimize']['scoring']==source['optimize']['scoring']
    assert saved[0]['config']['optimize']['limits']==source['optimize']['limits']
    assert saved[0]['config']['backtest'].get('suite_enabled',False) is False
    assert not errors


@pytest.mark.parametrize('migration', [False, True])
def test_native_local_save_and_queue_uses_one_request_and_blocks_double_click(native_page, migration):
    """The local native save/queue endpoint receives current edits without a prior PUT."""
    page, source, errors, calls, saved = native_page
    source['pbgui']['execution'] = 'local'
    queued = []
    pending = []
    def queue(route):
        """Hold the actual queue request while testing duplicate button presses."""
        if route.request.method == 'POST':
            queued.append(route.request.post_data_json)
            pending.append(route)
        else:
            route.fulfill(json={})
    page.route('**/api/optimize-v9/queue', queue)
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    if migration:
        page.evaluate("state.editorMigrationReport={status:'fixture migration'}")
    page.locator('#opted-name').fill('parity')
    page.locator('#btn-cloud-save-queue').click()
    page.wait_for_function("document.getElementById('btn-cloud-save-queue').disabled")
    page.evaluate('saveAndQueue()')
    assert len(queued) == 1
    assert len(saved) == int(migration)
    assert queued[0]['name'] == 'parity'
    document=saved[0] if migration else queued[0]
    assert document['config']['backtest']['starting_balance'] == 1000
    assert document['config']['pbgui']['custom_fixture'] == {'preserve': True}
    if migration:
        assert saved[0]['migration_report'] == {'status':'fixture migration'}
    pending[0].fulfill(json={'ok': True, 'filename': 'fixture-queue'})
    page.wait_for_function("state.panel==='queue' && !state.editorSaving")
    assert not errors


@pytest.mark.parametrize('target', ['vast', 'local'])
def test_cloud_queue_edit_preserves_vast_after_reload_and_can_explicitly_switch_local(native_page, target):
    """Edit the actual cloud row, change TWE and route Save & Queue by the visible target."""
    page, source, errors, calls, saved = native_page
    frozen = copy.deepcopy(source)
    frozen['optimize']['iters'] = 20_000_000
    frozen['pbgui'].update(execution='vast', optimize_runtime={'convergence_config': {
        'convergence_enabled':True, 'convergence_min_exact':32768,
        'convergence_patience':32768, 'convergence_tolerance_pct':0.2}})
    frozen['optimize']['backend'] = 'gpu'
    source['pbgui']['execution'] = 'local'
    source['optimize']['backend'] = 'pymoo'
    source['optimize']['iters'] = 2048
    source['pbgui']['optimize_runtime'] = {'convergence_config': {
        'convergence_enabled':False, 'convergence_min_exact':512,
        'convergence_patience':512, 'convergence_tolerance_pct':0.25}}
    jobs=[{'id':'a'*32,'runtime':'pb9','config_name':'parity','status':'completed','kind':'optimize','can_delete':True}]
    cloud, local = [], []
    def configs(route):
        """Keep the named fixture local until the user explicitly saves the edited copy."""
        if route.request.method == 'GET':
            route.fulfill(json={'config':copy.deepcopy(source)})
        else:
            saved.append(route.request.post_data_json)
            route.fulfill(json={'ok':True})
    def cloud_jobs(route):
        """Expose cloud rows without a provider, rented worker or paid action."""
        route.fulfill(json={'jobs':jobs,'workers':[],'worker':None,'queue':{},
            'profile':{'runtime':'pb9','published':True,'revision':'a'*40}})
    def prepare(route):
        """Record only the cloud preparation request; no actual job is created."""
        cloud.append(route.request.post_data_json)
        job={'id':'b'*32,'runtime':'pb9','config_name':'parity','status':'ready','kind':'optimize'}
        jobs.append(job)
        route.fulfill(json=job)
    def local_queue(route):
        """Serve the combined native save/queue, preserving its explicit execution target."""
        if route.request.method == 'POST':
            payload = route.request.post_data_json
            if payload.get('config', {}).get('pbgui', {}).get('execution') == 'vast':
                saved.append(payload)
                cloud.append({'iterations': payload['config']['optimize']['iters']})
                job={'id':'b'*32,'runtime':'pb9','config_name':'parity','status':'preparing','kind':'optimize'}
                jobs.append(job)
                route.fulfill(json={'ok':True,'execution':'vast','filename':job['id'],'job':job})
                return
            local.append(payload)
        route.fulfill(json={'ok':True,'filename':'fixture-local'})
    page.route('**/api/optimize-v9/configs/parity', configs)
    page.route('**/api/vast-v9/jobs', cloud_jobs)
    page.route('**/api/vast-v9/jobs/' + 'a'*32 + '/config', lambda route:
        route.fulfill(json={'name':'parity','config':copy.deepcopy(frozen)}))
    page.route('**/api/vast-v9/jobs/prepare', prepare)
    page.route('**/api/optimize-v9/queue', local_queue)
    page.route('**/api/vast-v9/validate-config', lambda route:route.fulfill(json={'valid':True,'errors':[],
        'metrics':['cagr_fraction_strategy_equity_ew','ulcer_index_fraction_strategy_equity','peak_recovery_max_days_strategy_equity']}))
    page.locator('.sb-section[data-panel="queue"]').click()
    page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function("window.PBGuiVast?.queueItems().length===1")
    page.locator('#queue-tbody [title="Edit config"]').click()
    page.wait_for_function("document.getElementById('opted-execution')?.value==='vast'")
    assert page.locator('#opted-opt-backend').input_value() == 'gpu'
    assert page.locator('#opted-iters').input_value() == '20000000'
    assert source['pbgui']['execution'] == 'local' and source['optimize']['backend'] == 'pymoo'
    assert not saved
    page.locator('[data-native-bound-section="global"] > summary').click()
    row=page.locator('[id="opt-bound-global.risk.total_wallet_exposure_limit_ratio"]')
    row.locator('.js-bound-high-chip').click()
    row.locator('.optimize-bound-chip-input').fill('8')
    row.locator('.optimize-bound-chip-input').press('Enter')
    page.reload()
    page.wait_for_function("document.getElementById('opted-execution')?.value==='vast'")
    assert page.evaluate('state.editorReturnPanel') == 'queue'
    assert page.evaluate('collectEditorConfig().config.optimize.bounds.global.risk.total_wallet_exposure_limit_ratio[1]') == 8
    if target == 'local':
        page.locator('#opted-execution').select_option('local')
    page.locator('#btn-cloud-save-queue').click()
    page.wait_for_function("state.panel==='queue' && !state.editorSaving")
    assert len(cloud) == int(target == 'vast')
    assert len(local) == int(target == 'local')
    if target == 'vast':
        assert cloud[0]['iterations'] == 20_000_000
        assert '/api/vast-v9/jobs/prepare' not in calls
    document=saved[0] if target == 'vast' else local[0]
    assert document['config']['pbgui']['execution'] == target
    assert document['config']['optimize']['bounds']['global']['risk']['total_wallet_exposure_limit_ratio'][1] == 8
    assert document['config']['optimize']['iters'] == 20_000_000
    assert document['config']['pbgui']['optimize_runtime']['convergence_config'] == frozen['pbgui']['optimize_runtime']['convergence_config']
    for key in ('scoring','limits','gpu','population_size'):
        assert document['config']['optimize'].get(key) == frozen['optimize'].get(key)
    assert document['config']['backtest']['scenarios'] == frozen['backtest']['scenarios']
    assert not errors


def test_queue_show_results_matches_native_config_name_and_survives_reload(native_page):
    """The real completed-row action finds an envelope-derived name in Results."""
    page, _, errors, _, _ = native_page
    name = 'HYPE_ema_anchor_long_bybit_hl_4t1h_nohsl_full'
    directory = '2026-11-30T12_30_57Z_HYPE_combined_579days_run-fixture'
    page.route('**/api/optimize-v9/queue', lambda route: route.fulfill(json={'items': [
        {'filename':'fixture-local','name':name,'status':'complete','exchange':['bybit','hyperliquid']}]}))
    page.route('**/api/optimize-v9/results', lambda route: route.fulfill(json={'results': [
        {'path':'/fixture/results/'+directory,'result':directory,'name':name,
         'pareto_count':3,'has_pareto':True,'mode':'suite','scenario_count':4,'strategy':'ema_anchor'}]}))
    page.reload()
    page.wait_for_function('!state.initialLoadPending')
    page.locator('.sb-section[data-panel="queue"]').click()
    page.locator('#queue-tbody [title="Show results"]').click()
    page.wait_for_function("state.panel==='results' && !state.resultsLoading")
    assert page.locator('#result-search').input_value() == name
    assert directory in page.locator('#results-tbody').inner_text()
    assert page.locator('#results-tbody tr[data-path]').count() == 1
    page.reload()
    page.wait_for_function("!state.initialLoadPending && state.panel==='results' && !state.resultsLoading")
    assert page.locator('#result-search').input_value() == name
    assert directory in page.locator('#results-tbody').inner_text()
    assert not errors


def test_native_launch_controls_import_and_save_without_raw_json(native_page):
    """All new CLI options are editable on the shared page, with exact report bytes."""
    page, source, errors, calls, saved = native_page
    source['backtest'].update(suite_enabled=True, scenarios=[{'label':'train','start_date':'2025-01-01','end_date':'2025-01-15'},
        {'label':'holdout','start_date':'2025-01-16','end_date':'2025-02-01'}])
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    page.locator('#opted-name').fill('parity')
    page.locator('[data-run-scenario="train"]').check()
    page.locator('#opt9-filter-starting-configs').check()
    page.locator('#opt9-compress-starting-configs').fill('8')
    report = json.dumps({'schema_version':1, 'kind':'prepared-inputs', 'consumer':'optimize',
        'suite':{}, 'datasets':[{'manifest_present':True,'manifest_sha256':'a'*64}], 'cases':[{}]})
    page.locator('#opt9-preparation-manifest').set_input_files({'name':'prepared.json','mimeType':'application/json','buffer':report.encode()})
    page.wait_for_function("collectEditorConfig().config.pbgui.optimize_runtime.preparation_manifest?.artifact")
    options = page.evaluate('collectEditorConfig().config.pbgui.optimize_runtime')
    assert options['scenarios'] == ['train']
    assert options['filter_starting_configs'] is True
    assert options['compress_starting_configs'] == 8
    digest = hashlib.sha256(report.encode()).hexdigest()
    assert options['preparation_manifest'] == {'name':'prepared.json', 'sha256':digest, 'artifact':digest}
    assert report not in json.dumps(page.evaluate('collectEditorConfig().config'))
    # A report is never a path into the server filesystem, and removal is explicit.
    page.locator('#opt9-remove-preparation-manifest').click()
    assert page.evaluate('collectEditorConfig().config.pbgui.optimize_runtime.preparation_manifest') is None
    assert not page.evaluate('document.documentElement.scrollWidth>innerWidth')
    assert not errors


@pytest.mark.parametrize('entries,limits,objective,message',[
    ([{'scenario':None}],[],None,None),
    ([{'scenario':None,'reducer':'median'}],[{'scenario':None}],None,None),
    ([{'reducer':'mean'}],[],None,None),
    ([{'scenario':'bull'}],[],None,'Scoring Scenario'),
    ([],[{'scenario':'bull'}],None,'Limit Scenario'),
    ([],[],'bull','Objective Scenario'),
    ([{'scenario':''}],[],None,'cannot be empty'),
])
def test_native_non_suite_scenario_validation(native_page,entries,limits,objective,message):
    """Null/default bases are valid; named scenarios still require Suite mode."""
    page,*_=native_page
    result=page.evaluate("""(args)=>{try {
        validatePb8ScenarioBases(args.entries,args.limits,args.objective,false,[]);
        return null;
    } catch(error) { return error.message; }}""",dict(entries=entries,limits=limits,objective=objective))
    if message is None:assert result is None
    else:assert message in result


@pytest.mark.parametrize('mode,edit_during_lookup',[
    ('earliest',False),('all_markets',False),('earliest',True),('all_markets',True)])
def test_unsaved_hype_lookup_uses_latest_form_without_false_stale_result(native_page,mode,edit_during_lookup):
    """Lookup a named unsaved draft after editing exchanges and clearing Short coins."""
    page,source,errors,calls,saved=native_page
    submitted=[]
    release={'result':not edit_during_lookup}
    def lookup(route):
        """Return a deterministic helper result while using the production UI lifecycle."""
        if route.request.method=='POST':
            submitted.append(route.request.post_data_json['config'])
            route.fulfill(json={'job_id':'draft-lookup','status':'queued'})
        elif not release['result']:
            route.fulfill(json={'job_id':'draft-lookup','status':'running'})
        else:
            option={'available':True,'start_date':'2025-01-16'}
            route.fulfill(json={'job_id':'draft-lookup','status':'completed','result':{
                'start_date_options':{'earliest':option,'all_markets':option,'known_pair_count':2,'pair_count':2}}})
    page.route('**/api/optimize-v9/ohlcv-start-dates**',lookup)
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    page.locator('#opted-name').fill('HYPE_PB9')
    page.locator('#ms-opt-exchanges .ms-x[data-val="binance"]').click()
    page.locator('#ms-opt-exchanges-input').fill('hyperliquid')
    page.locator('#ms-opt-exchanges-dd .ms-option[data-val="hyperliquid"]').click()
    page.locator('#ms-opt-app-short .ms-x[data-val="HYPE"]').click()
    page.locator('#opted-ohlcv-source-dir').fill('/fixture/ohlcv')
    page.locator('#opted-ohlcv-source-dir').press('Tab')
    name='Set earliest OHLCV start date' if mode=='earliest' else 'Set common OHLCV start date'
    page.get_by_role('button',name=name,exact=True).click()
    if edit_during_lookup:
        page.wait_for_function("!!_optOhlcvStartDateRun?.jobId")
        page.locator('#opted-starting-balance').fill('2345')
        page.locator('#opted-starting-balance').press('Tab')
        release['result']=True
    page.wait_for_function('_optOhlcvStartDateRun===null')
    assert page.locator('#opted-start-date').input_value()==('2025-01-01' if edit_during_lookup else '2025-01-16'), {
        'status':page.locator('#opted-ohlcv-start-status').text_content(),
        'drift':_differences(submitted[0],page.evaluate('collectEditorConfig().config'),'config') if submitted else []}
    assert submitted[0]['backtest']['exchanges']==['bybit','hyperliquid']
    if edit_during_lookup:
        assert 'editor inputs changed' in page.locator('#opted-ohlcv-start-status').text_content()
        assert page.locator('#opted-starting-balance').input_value()=='2345'
    assert submitted[0]['bot']['global']['universe']['approved_coins']==['HYPE']
    assert 'universe' not in submitted[0]['bot']['long']
    assert submitted[0]['bot']['short']['universe']['approved_coins']==[]
    assert not saved
    assert not errors


def test_side_json_coin_edit_converges_with_picker_without_save(native_page):
    """Editing the duplicate JSON view updates the picker and stays stable on collection."""
    page,source,errors,calls,saved=native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    node=page.locator('#opted-bot-short')
    changed=json.loads(node.input_value())
    changed['universe']['approved_coins']=[]
    node.fill(json.dumps(changed));node.press('Tab')
    page.wait_for_function("optGetMs('ms-opt-app-short').length===0")
    for _ in range(3):
        result=page.evaluate('collectEditorConfig().config')
        assert result['bot']['short']['universe']['approved_coins']==[]
        assert result['bot']['long']==source['bot']['long']
    assert not saved
    assert not errors


def test_native_editor_navigation_restore_and_bounds(native_page):
    """The shared sections, canonical bounds and latest draft survive browser reload."""
    page,source,errors,calls,saved=native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    shared = page.locator('[data-native-bound-section="global"]')
    portfolio = page.locator('[data-native-bound-section="portfolio"]')
    assert 'Global bounds (48)' in shared.locator('summary').inner_text()
    assert 'Portfolio bounds (1)' in portfolio.locator('summary').inner_text()
    assert page.get_by_text('Long bound overrides (0)',exact=True).is_visible()
    assert page.get_by_text('Short bound overrides (0)',exact=True).is_visible()
    assert not shared.locator('.optimize-bound-row').first.is_visible()
    assert not page.locator('#opt9-policy-portfolio').is_visible()
    assert page.locator('[data-remove-bound-override^="long."], [data-remove-bound-override^="short."]').count()==0
    shared.locator('summary').press('Enter')
    search = page.get_by_role('searchbox', name='Search global bounds')
    search.fill('min_duration_minutes')
    assert shared.locator('.optimize-bound-row:not([hidden])').count()==1
    assert shared.locator('.optimize-bound-row:not([hidden])').is_visible()
    search.fill('no visible match')
    assert shared.get_by_text('No matching bounds.').is_visible()
    search.fill('min_duration_minutes')
    assert page.evaluate('collectEditorConfig().config.optimize.bounds')==source['optimize']['bounds']
    page.locator('#pbgui-guide-btn').click()
    guide = page.locator('#pbgui-shared-help-ovl')
    guide.wait_for(state='visible')
    page.keyboard.press('Escape')
    assert not guide.is_visible()
    assert search.is_visible() and search.input_value()=='min_duration_minutes'
    page.locator('#opted-starting-balance').fill('3456')
    page.locator('#opted-starting-balance').press('Tab')
    page.wait_for_timeout(450)
    location=page.url
    page.reload()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='3456'")
    assert page.url==location
    assert search.is_visible() and search.input_value()=='min_duration_minutes'
    assert shared.locator('.optimize-bound-row:not([hidden])').count()==1
    assert page.evaluate('collectEditorConfig().config.bot')==source['bot']
    assert page.evaluate('collectEditorConfig().config.optimize.bounds')==source['optimize']['bounds']
    assert not errors


def _differences(a,b,path='optimize'):
    """Report only changed fixture paths, keeping failures small and actionable."""
    if a==b:return []
    if isinstance(a,dict) and isinstance(b,dict):
        return [diff for key in a.keys()|b.keys() for diff in _differences(a.get(key),b.get(key),path+'.'+key)]
    return [(path,a,b)]


def _open_native_policy(page):
    """Reveal policy controls through the real disclosure if it is closed."""
    section = page.locator('#opt9-policy-disclosure')
    if not section.evaluate('node=>node.open'):
        section.locator('summary').click()


def test_native_policy_numbers_reuse_pb8_input_styles_and_steppers(native_page):
    """Policy number fields retain shared dark form styling and working step buttons."""
    page, source, errors, calls, saved = native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opt9-policy-bot__portfolio__hedge_mode')")
    page.locator('#opted-bounds-panel').evaluate("node => {const details=node.closest('details'); if(details)details.open=true; node.closest('.expander')?.classList.add('open')}")
    _open_native_policy(page)
    for width in (1440, 1000):
        page.set_viewport_size({'width': width, 'height': 1000})
        styles = page.evaluate('''() => {
          const reference=document.getElementById('opted-starting-balance');
          const style=getComputedStyle(reference);
          return Array.from(document.querySelectorAll('#opted-runtime-overrides-panel input[data-meta-control="number"]')).map(input=>{
            const actual=getComputedStyle(input), row=input.closest('.num-stepper');
            return {background:actual.backgroundColor, referenceBackground:style.backgroundColor,
              height:input.getBoundingClientRect().height, referenceHeight:reference.getBoundingClientRect().height,
              buttonHeights:Array.from(row.querySelectorAll('button')).map(button=>button.getBoundingClientRect().height),
              fits:input.getBoundingClientRect().right<=row.getBoundingClientRect().right,
              formGroup:!!input.closest('.form-group')};
          });
        }''')
        assert styles
        for actual in styles:
            assert actual['background'] == actual['referenceBackground'], actual
            assert actual['height'] == actual['referenceHeight'], actual
            assert actual['buttonHeights'] == [actual['height'], actual['height']], actual
            assert actual['fits'] and actual['formGroup'], actual
    field=page.locator('#opt9-policy-bot__global__forager__score_hysteresis_margin')
    original=float(field.input_value())
    step=float(field.get_attribute('step'))
    field.locator('..').locator('button').nth(1).click()
    assert float(field.input_value()) == pytest.approx(original+step)
    assert page.evaluate('collectEditorConfig().config.bot.global.forager.score_hysteresis_margin') == pytest.approx(original+step)
    field.locator('..').locator('button').nth(0).click()
    assert float(field.input_value()) == pytest.approx(original)
    assert not errors


def test_native_policy_matches_pb8_checkbox_layout_and_label_help(native_page):
    """Compare real shared PB8 markup and native policy geometry at two widths."""
    page, source, errors, calls, saved = native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opt9-policy-bot__portfolio__hedge_mode')")
    page.locator('#opted-bounds-panel').evaluate("node => {const details=node.closest('details'); if(details)details.open=true; node.closest('.expander')?.classList.add('open')}")
    _open_native_policy(page)
    for width in (1440, 1000):
        page.set_viewport_size({'width': width, 'height': 1000})
        geometry = page.evaluate('''() => {
            const control=document.getElementById('opt9-policy-bot__portfolio__hedge_mode');
            const native=control.closest('.meta-field');
            const label=native.querySelector('label');
            const text=label.querySelector('[data-tip]');
            const reference=document.createElement('div');
            reference.style.width=native.getBoundingClientRect().width+'px';
            reference.innerHTML=fieldCheckboxInline('pb8-reference',text.textContent,false,'Original hedge policy.');
            document.body.appendChild(reference);
            const field=reference.firstElementChild, check=field.querySelector('input'), help=field.querySelector('[data-tip]');
            const rect=node=>node.getBoundingClientRect();
            const result={nativeGap:rect(control).top-rect(text).bottom,
                pb8Gap:rect(check).top-rect(help).bottom,
                nativeHeight:rect(control).height,pb8Height:rect(check).height,
                leftGap:rect(control).left-rect(text).left,
                underline:getComputedStyle(text).textDecorationStyle,
                focusable:text.tabIndex,tip:text.dataset.tip};
            reference.remove(); return result;
        }''')
        assert abs(geometry['nativeGap'] - geometry['pb8Gap']) <= 1, geometry
        assert geometry['nativeHeight'] == geometry['pb8Height'] == 16
        assert abs(geometry['leftGap']) <= 1
        assert geometry['underline'] == 'dotted'
        assert geometry['focusable'] == 0
        assert 'Original hedge policy' in geometry['tip'] and 'docs/configuration.md' in geometry['tip']
        policy = page.evaluate('''() => {
          const rect = scope => document.getElementById('opt9-policy-' + scope)
            .closest('.bounds-side-card').getBoundingClientRect();
          const [portfolio, shared, long, short] = ['portfolio','global','long','short'].map(rect);
          return {sharedBelow: shared.top >= portfolio.bottom, sameWidth: shared.width === portfolio.width,
                  directionalBelow: long.top >= shared.bottom && short.top >= shared.bottom,
                  paired: long.top === short.top && long.left < short.left};
        }''')
        assert policy == {'sharedBelow': True, 'sameWidth': True, 'directionalBelow': True, 'paired': width == 1440}
    label = page.locator('[data-meta-path="bot.portfolio.hedge_mode"] label span')
    label.scroll_into_view_if_needed()
    label.focus()
    page.evaluate("document.dispatchEvent(new Event('scroll'))")
    page.wait_for_function("!document.getElementById('data-tip-tooltip').hidden && document.getElementById('data-tip-tooltip').textContent.includes('Original hedge policy')")
    assert 'docs/configuration.md' in page.locator('#data-tip-tooltip').inner_text()
    page.keyboard.press('Escape')
    assert page.locator('#data-tip-tooltip').get_attribute('hidden') is not None
    assert page.evaluate('collectEditorConfig().config.bot') == source['bot']
    assert not errors


def test_native_policy_and_gpu_fields_update_the_authoritative_json(native_page):
    """Native dynamic controls participate in the same immediate form/raw synchronization."""
    page,source,errors,calls,saved=native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    _open_native_policy(page)
    page.locator('#opt9-policy-bot__global__risk__hsl__enabled').check()
    assert page.evaluate('collectEditorConfig().config.bot.global.risk.hsl.enabled') is True
    assert page.evaluate("JSON.parse(document.getElementById('opted-raw-json').value).bot.global.risk.hsl.enabled") is True
    assert page.evaluate('collectEditorConfig().config.bot.short')==source['bot']['short']
    page.locator('#opted-opt-backend').select_option('gpu')
    field=page.locator('#opt9-field-optimize__gpu__checkpoint_interval_seconds')
    field.fill('12');field.press('Tab')
    assert page.evaluate('collectEditorConfig().config.optimize.gpu.checkpoint_interval_seconds')==12
    assert not errors


def test_native_strategy_change_and_scenario_recipe_keep_native_metric_names(native_page):
    """Shared strategy/scenario actions cannot inject retired PB8 paths or scoring names."""
    page,source,errors,calls,saved=native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    _open_native_policy(page)
    page.locator('#opt9-policy-bot__global__risk__hsl__enabled').check()
    page.locator('#opted-strategy-kind').select_option('ema_anchor')
    assert page.locator('#opt9-policy-bot__global__risk__hsl__enabled').is_checked()
    assert page.locator('#opted-runtime-overrides-panel .bounds-side-card').count()==4
    page.evaluate("applyOptimizeSweepPreset({template:'all',contract_version:1})")
    config=page.evaluate('collectEditorConfig().config')
    assert config['bot']['portfolio']['strategy_kind']=='ema_anchor'
    assert 'strategy_kind' not in config['live']
    assert set(config['optimize']['bounds'])=={'global','portfolio'}
    assert config['optimize']['bounds']['global']['strategy']['ema_anchor']
    assert page.locator('[data-remove-bound-override^="long."], [data-remove-bound-override^="short."]').count()==0
    assert all('strategy_eq' not in item['metric'] or 'strategy_equity' in item['metric'] for item in config['optimize']['scoring'])
    assert {item['metric'] for item in config['optimize']['limits']}=={'drawdown_max_fraction_strategy_equity','backtest_completion_fraction'}
    assert not errors


def test_native_explicit_side_bounds_remain_independent_when_switching_strategies(native_page):
    """Show the authored Long override without inventing a matching Short range."""
    page,source,errors,calls,saved=native_page
    source['optimize']['bounds']['long']={'entry_cooldown': {'min_duration_minutes': [2, 6]}}
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    strategy=page.locator('#opted-strategy-kind')
    strategy.select_option('ema_anchor')
    assert page.locator('[data-remove-bound-override^="long."]').count()==1
    assert page.locator('[data-remove-bound-override^="short."]').count()==0
    strategy.select_option('trailing_martingale')
    bounds=page.evaluate('collectEditorConfig().config.optimize.bounds')
    assert bounds['long']==source['optimize']['bounds']['long']
    assert 'short' not in bounds
    assert bounds['global']['strategy']['trailing_martingale']==source['optimize']['bounds']['global']['strategy']['trailing_martingale']
    assert not errors


def test_native_can_add_and_remove_short_overrides_for_shared_ranges(native_page):
    """A range with no native Short recommendation can still be added, edited and removed."""
    page, source, errors, calls, saved = native_page
    source['bot']['short']['entry_cooldown'] = {'min_duration_minutes': 2}
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    summary = page.locator('#opted-bounds-summary')
    if not page.locator('[data-bound-override-source="short"]').is_visible():
        summary.click()
    key = 'entry_cooldown.min_duration_minutes'
    global_range = source['optimize']['bounds']['global']['entry_cooldown']['min_duration_minutes']
    short_picker = page.locator('[data-bound-override-source="short"]')
    assert short_picker.locator('optgroup[label="Pinned side values"] option[value="short.' + key + '"]').count()==1
    assert page.locator('[data-bound-override-source="long"] optgroup[label="Inherited global ranges"] option[value="long.' + key + '"]').count()==1
    short_picker.select_option('short.' + key)
    assert 'short' not in page.evaluate('collectEditorConfig().config.optimize.bounds')
    page.get_by_role('button', name='Add Short bound override').click()
    row = page.locator('#opt-bound-short\\.' + key.replace('.', '\\.'))
    row.locator('.optimize-bound-step-input').fill('1')
    row.locator('.optimize-bound-step-input').press('Tab')
    row.locator('.optimize-bound-fixed input').check()
    current = page.evaluate('collectEditorConfig().config.optimize')
    assert current['bounds']['short'] == {'entry_cooldown': {'min_duration_minutes': global_range[:2] + [1]}}
    assert current['bounds']['global'] == source['optimize']['bounds']['global']
    assert 'long' not in current['bounds']
    assert 'bot.short.' + key in current['fixed_params']
    page.wait_for_function("JSON.parse(document.getElementById('opted-raw-json').value).optimize.bounds.short?.entry_cooldown?.min_duration_minutes?.length === 3")
    page.reload()
    page.locator('[data-remove-bound-override="short.' + key + '"]').wait_for(state='visible')
    page.locator('[data-remove-bound-override="short.' + key + '"]').click()
    current = page.evaluate('collectEditorConfig().config.optimize')
    assert 'short' not in current['bounds']
    assert 'bot.short.' + key not in current['fixed_params']
    assert page.get_by_text('No Short bound overrides.', exact=True).is_visible()
    assert not saved
    assert not errors


@pytest.mark.parametrize('scope', ['global', 'long', 'short'])
def test_native_twe_mouse_drag_grows_past_current_range_and_saves(native_page, scope):
    """Actual pointer dragging expands TWE above 2.0 without typing an endpoint."""
    page, source, errors, calls, saved = native_page
    source['optimize']['bounds']['global']['risk']['total_wallet_exposure_limit_ratio'] = [0.5, 2.0, 0.01]
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    key=f'{scope}.risk.total_wallet_exposure_limit_ratio'
    if scope != 'global':
        page.get_by_role('combobox', name=f'{scope.title()} bound parameter').select_option(key)
        page.get_by_role('button', name=f'Add {scope.title()} bound override').click()
    else:
        page.locator('[data-native-bound-section="global"] > summary').click()
    row=page.locator('[id="opt-bound-' + key + '"]')
    previous=2.0
    for _ in range(2):
        row.scroll_into_view_if_needed()
        geometry=row.locator('.js-bound-range-high').evaluate('''input=>{
          const rect=input.getBoundingClientRect();
          return {start:rect.left+8+(Number(input.value)-Number(input.min))/(Number(input.max)-Number(input.min))*(rect.width-16),
            end:rect.left+rect.width*0.98, y:rect.top+rect.height/2, max:Number(input.max)};
        }''')
        page.mouse.move(geometry['start'],geometry['y'])
        page.mouse.down()
        page.mouse.move(geometry['end'],geometry['y'],steps=8)
        assert float(row.locator('.js-bound-range-high').get_attribute('max')) == geometry['max']
        page.mouse.up()
        current=page.evaluate(f"collectEditorConfig().config.optimize.bounds.{scope}.risk.total_wallet_exposure_limit_ratio")
        assert current[0] == 0.5
        assert current[1] > previous
        previous=current[1]
        assert float(row.locator('.js-bound-range-high').get_attribute('max')) > previous
    page.wait_for_timeout(450)
    page.reload()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    assert page.evaluate(f"collectEditorConfig().config.optimize.bounds.{scope}.risk.total_wallet_exposure_limit_ratio") == current
    assert page.evaluate('optimizeBoundRangeIntentDrag') is None
    page.locator('#opted-name').fill('parity')
    page.locator('#btn-cloud-save').click()
    page.wait_for_function("document.getElementById('btn-cloud-save')?.disabled===false")
    assert len(saved) == 1
    assert saved[0]['config']['optimize']['bounds'][scope]['risk']['total_wallet_exposure_limit_ratio'] == current
    assert not errors


@pytest.mark.parametrize('scope', ['global', 'long', 'short'])
@pytest.mark.parametrize('step', [0, 0.01])
def test_native_twe_typed_endpoints_expand_save_and_restore(native_page, scope, step):
    """Real TWE chip edits exceed 1.5 on every scope and retain the saved range."""
    page, source, errors, calls, saved = native_page
    source['optimize']['bounds']['global']['risk']['total_wallet_exposure_limit_ratio'] = [1.5, 1.5, step]
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    key = f'{scope}.risk.total_wallet_exposure_limit_ratio'
    if scope != 'global':
        label = scope.title()
        page.get_by_role('combobox', name=f'{label} bound parameter').select_option(key)
        page.get_by_role('button', name=f'Add {label} bound override').click()
    else:
        page.locator('[data-native-bound-section="global"] > summary').click()
    row = page.locator('[id="opt-bound-' + key + '"]')
    row.locator('.js-bound-high-chip').click()
    row.locator('.optimize-bound-chip-input').fill('3.25')
    row.locator('.optimize-bound-chip-input').press('Enter')
    assert row.locator('.js-bound-high-chip').text_content() == '3.25'
    # No invented PB8-style cap of 100 is imposed either.
    row.locator('.js-bound-high-chip').click()
    row.locator('.optimize-bound-chip-input').fill('250.5')
    row.locator('.optimize-bound-chip-input').press('Tab')
    row.locator('.js-bound-low-chip').click()
    row.locator('.optimize-bound-chip-input').fill('0.5')
    row.locator('.optimize-bound-chip-input').press('Enter')
    row.locator('.js-bound-low-chip').click()
    row.locator('.optimize-bound-chip-input').fill('-1')
    row.locator('.optimize-bound-chip-input').press('Enter')
    assert row.locator('.js-bound-low-chip').text_content() == '0.5'
    expected = [0.5, 250.5] + ([step] if step else [])
    page.wait_for_timeout(450)
    page.reload()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    assert page.evaluate(f"collectEditorConfig().config.optimize.bounds.{scope}.risk.total_wallet_exposure_limit_ratio") == expected
    page.locator('#opted-name').fill('parity')
    page.locator('#btn-cloud-save').click()
    page.wait_for_function("document.getElementById('btn-cloud-save')?.disabled===false")
    assert len(saved) == 1
    assert saved[0]['config']['optimize']['bounds'][scope]['risk']['total_wallet_exposure_limit_ratio'] == expected
    assert not errors


def test_all_native_bound_pickers_use_shared_dark_control_styles(native_page):
    """All four bound pickers match shared input colors, height and available width."""
    page, source, errors, calls, saved = native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    page.locator('#opted-bounds-panel').evaluate("node => {const details=node.closest('details'); if(details)details.open=true; node.closest('.expander')?.classList.add('open'); node.querySelectorAll('details').forEach(item=>item.open=true);}")
    for width in (1440, 1000):
        page.set_viewport_size({'width': width, 'height': 1000})
        styles=page.evaluate('''() => {
          const reference=document.getElementById('opted-starting-balance');
          const style=getComputedStyle(reference);
          return Array.from(document.querySelectorAll('select[data-bound-override-source]')).map(select=>{
            const actual=getComputedStyle(select), row=select.closest('.bounds-override-controls');
            const button=row.querySelector('button'), rect=select.getBoundingClientRect();
            return {scope:select.dataset.boundOverrideSource, background:actual.backgroundColor,
              referenceBackground:style.backgroundColor, color:actual.color, referenceColor:style.color,
              height:rect.height, referenceHeight:reference.getBoundingClientRect().height,
              buttonHeight:button.getBoundingClientRect().height,
              fits:rect.right<=button.getBoundingClientRect().left && button.getBoundingClientRect().right<=row.getBoundingClientRect().right+1};
          });
        }''')
        assert {item['scope'] for item in styles} == {'global', 'portfolio', 'long', 'short'}
        for actual in styles:
            assert actual['background'] == actual['referenceBackground'], actual
            assert actual['color'] == actual['referenceColor'], actual
            assert actual['height'] == actual['referenceHeight'] == actual['buttonHeight'], actual
            assert actual['fits'], actual
    assert not errors


def test_native_can_add_portfolio_and_unseeded_side_bounds(native_page):
    """Offer the native range catalog beyond the fields seeded in the template."""
    page, source, errors, calls, saved = native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    if not page.get_by_text('Short bound overrides (0)', exact=True).is_visible():
        page.locator('#opted-bounds-summary').click()
    portfolio = page.locator('[data-native-bound-section="portfolio"]')
    portfolio.locator('summary').click()
    portfolio.get_by_role('combobox', name='Portfolio bound parameter').select_option(
        'portfolio.risk.loss_realization.loss_gate.max_realized_drawdown_fraction'
    )
    portfolio.get_by_role('button', name='Add Portfolio bound').click()
    portfolio.get_by_role('button', name='Remove portfolio.risk.loss_realization.loss_gate.max_realized_drawdown_fraction').wait_for()
    assert page.evaluate('collectEditorConfig().config.optimize.bounds.portfolio.risk.loss_realization.loss_gate.max_realized_drawdown_fraction')
    assert page.evaluate('collectEditorConfig().config.optimize.bounds.portfolio.risk.loss_realization.memory_ema_span_minutes') == source['optimize']['bounds']['portfolio']['risk']['loss_realization']['memory_ema_span_minutes']
    side_picker = page.get_by_role('combobox', name='Short bound parameter')
    side_picker.select_option('short.entry_cooldown.max_duration_minutes')
    page.get_by_role('button', name='Add Short bound override').click()
    assert page.evaluate('collectEditorConfig().config.optimize.bounds.short.entry_cooldown.max_duration_minutes') == [360, 360]
    assert portfolio.locator('option[value^="portfolio.risk.hsl."]').count() == 0
    page.locator('#opted-hsl-signal-mode').select_option('portfolio')
    assert portfolio.locator('option[value^="portfolio.risk.hsl."]').count() == 4
    assert not errors


def test_native_additional_parameters_reuse_pb8_fields_and_save(native_page):
    """List only unmapped authored optimize keys and preserve their types on save."""
    page, source, errors, calls, saved = native_page
    source['optimize'].update(future_number=3, future_switch=False, future_object={'original': 1})
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    extras = page.locator('#exp-opt-extra')
    extras.locator('.expander-header').click()
    assert extras.locator('input[type="search"], select').count() == 0
    assert set(extras.locator('[data-extra-param-key]').evaluate_all(
        '(nodes) => nodes.map(node => node.dataset.extraParamKey)'
    )) == {'future_number', 'future_switch', 'future_object'}
    assert extras.locator('[data-extra-param-key="prefilter"]').count() == 0

    extras.locator('[data-extra-param-key="future_number"]').fill('7.25')
    extras.locator('[data-extra-param-key="future_switch"]').check()
    object_field = extras.locator('[data-extra-param-key="future_object"]')
    object_field.fill('{')
    page.locator('#opted-name').fill('parity')
    page.locator('#btn-cloud-save').click()
    assert not saved
    assert 'invalid' in page.locator('#cfg-editor-status').text_content().lower()
    object_field.fill('{"new_child": [1, false]}')
    page.locator('#btn-cloud-save').click()
    page.wait_for_function("document.getElementById('btn-cloud-save')?.disabled===false")
    assert saved, page.locator('#cfg-editor-status').text_content()
    result = saved[0]['config']['optimize']
    assert result['future_number'] == 7.25
    assert result['future_switch'] is True
    assert result['future_object'] == {'new_child': [1, False]}
    assert result['prefilter'] == source['optimize']['prefilter']
    assert not errors


def test_native_additional_parameters_do_not_materialize_missing_defaults(native_page):
    """The expanded runtime prototype does not add an extra to a sparse draft."""
    page, source, errors, calls, saved = native_page
    del source['optimize']['prefilter']
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    extras = page.locator('#exp-opt-extra')
    extras.locator('.expander-header').click()
    assert extras.get_by_text('No additional optimize parameters detected for this config.').is_visible()
    assert extras.locator('[data-extra-param-key]').count() == 0
    assert not page.evaluate("Object.hasOwn(collectEditorConfig().config.optimize, 'prefilter')")
    assert not errors


def test_native_prefilter_checks_save_without_json_and_can_be_removed(native_page):
    """Author a native check with typed controls and remove a synchronized rule."""
    page, source, errors, calls, saved = native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    form = page.locator('#opt9-prefilter')
    assert form.locator('textarea').count() == 0
    assert page.evaluate('collectEditorConfig().config.optimize.prefilter') == source['optimize']['prefilter']
    form.get_by_role('button', name='Add check', exact=True).click()
    check = form.locator('[data-prefilter-check]').first
    check.locator('[data-config-path="check.metric"]').select_option(label='grid_span_fraction')
    check.locator('[data-config-path="check.min"]').fill('0.1')
    check.locator('[data-config-path="check.max"]').fill('0.35')
    check.locator('[data-config-path="check.enabled"]').check()
    check.get_by_role('checkbox', name='Short', exact=True).uncheck()
    page.wait_for_function("state.editorLastConfig.optimize.prefilter.checks?.[0]?.enabled === true")
    page.locator('#opted-name').fill('parity')
    page.locator('#btn-cloud-save').click()
    page.wait_for_function("document.getElementById('btn-cloud-save')?.disabled===false")
    assert saved, page.locator('#cfg-editor-status').text_content()
    result = saved[0]['config']['optimize']['prefilter']
    assert result['checks'] == [{'metric':'grid_span_fraction', 'enabled':True, 'min':0.1, 'max':0.35, 'sides':['long']}]
    assert result['exposure_probe_fractions'] == source['optimize']['prefilter']['exposure_probe_fractions']
    assert not errors


def test_native_prefilter_rejects_invalid_checks_and_preserves_sparse_values(native_page):
    """Require real limits for enabled checks and preserve omitted defaults."""
    page, source, errors, calls, saved = native_page
    del source['optimize']['prefilter']
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    form = page.locator('#opt9-prefilter')
    assert not page.evaluate("Object.hasOwn(collectEditorConfig().config.optimize, 'prefilter')")
    form.get_by_role('button', name='Add check', exact=True).click()
    check = form.locator('[data-prefilter-check]').first
    check.locator('[data-config-path="check.enabled"]').check()
    page.locator('#opted-name').fill('parity')
    page.locator('#btn-cloud-save').click()
    page.wait_for_function("document.getElementById('btn-cloud-save')?.disabled===false")
    assert not saved
    assert 'minimum or maximum' in form.text_content()
    check.locator('[data-config-path="check.max"]').fill('0.4')
    page.wait_for_function("state.editorLastConfig.optimize.prefilter?.checks?.length === 1")
    check.get_by_role('button', name='Remove check').click()
    page.wait_for_function("state.editorLastConfig.optimize.prefilter?.checks?.length === 0")
    assert not errors


def test_native_overrides_and_gpu_scenarios_use_structured_controls(native_page):
    """Expose every installed override and edit scenario labels without a JSON textarea."""
    page, source, errors, calls, saved = native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    _open_native_policy(page)
    for key in ('mirror_short_from_long', 'couple_unstuck_ema_spans', 'lossless_close_trailing'):
        page.locator('[data-pb8-enable-override="' + key + '"]').check()
    assert set(page.evaluate('collectEditorConfig().config.optimize.enable_overrides')) == {
        'mirror_short_from_long', 'couple_unstuck_ema_spans', 'lossless_close_trailing'
    }
    page.locator('#opted-opt-backend').select_option('gpu')
    assert 'Enable Suite mode' in page.locator('#opt9-gpu-screening-scenarios').inner_text()
    assert page.locator('#opt9-gpu-fields textarea').count() == 0
    assert not errors


def test_native_gpu_screening_scenarios_select_suite_labels(native_page):
    """Screening scenarios are chosen from Suite labels; stale labels block saving."""
    page, source, errors, calls, saved = native_page
    source['backtest']['suite_enabled'] = True
    source['optimize'].setdefault('gpu', {}).setdefault('screening', {})['scenarios'] = ['gone']
    _open_new_native_draft(page)
    page.locator('#opted-opt-backend').select_option('gpu')
    scenarios = page.locator('#opt9-gpu-screening-scenarios')
    labels = [item['label'] for item in source['backtest']['scenarios']]
    assert scenarios.locator('input[type=checkbox]').count() == len(labels) + 1
    assert 'gone (not in Suite)' in scenarios.inner_text()
    assert 'must be Suite labels: gone' in page.locator('#opt9-gpu-fields').inner_text()
    scenarios.locator('[data-screening-label="gone"]').uncheck()
    scenarios.locator('[data-screening-label="subset_2"]').check()
    scenarios.locator('[data-screening-label="base"]').check()
    assert page.evaluate('collectEditorConfig().config.optimize.gpu.screening.scenarios') == ['base', 'subset_2']
    assert 'must be Suite labels' not in page.locator('#opt9-gpu-fields').inner_text()
    scenarios.locator('[data-screening-label="base"]').uncheck()
    scenarios.locator('[data-screening-label="subset_2"]').uncheck()
    assert page.evaluate('collectEditorConfig().config.optimize.gpu.screening.scenarios') == []
    assert not errors


def test_native_vast_reuses_every_shared_settings_view(native_page):
    """Native cloud UI uses the common five views and never requests the legacy runtime API."""
    page,source,errors,calls,saved=native_page
    page.locator('#nav-vast').click()
    assert page.locator('#vast-settings-nav').is_visible()
    assert page.locator('#vast-settings-nav [data-vast-view]').evaluate_all(
        '(buttons)=>buttons.map(button=>button.dataset.vastView).sort()')==['account','hosts','offers','performance','rental']
    for view,target in [('rental','vast-rental'),('hosts','vast-hosts-filter'),
            ('performance','vast-performance'),('account','vast-setup')]:
        page.locator('[data-vast-view='+view+']').click()
        assert page.locator('#'+target).is_visible()
    assert any(path.startswith('/api/vast-v9/') for path in calls)
    assert not any(path.startswith('/api/vast/') for path in calls)
    assert page.locator('#performance-refresh').count()==0
    assert not errors


def test_native_exchange_picker_offers_unselected_supported_venues(native_page):
    """Template defaults select two venues without restricting the historical capability list."""
    page,source,errors,calls,saved=native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    choices=json.loads((ROOT/'tests/fixtures/pb9_optimize_metadata.json').read_text())['exchange_options']['optimize']
    for exchange in choices:
        if exchange in source['backtest']['exchanges']:continue
        field=page.locator('#ms-opt-exchanges-input');field.fill(exchange)
        page.locator('#ms-opt-exchanges-dd .ms-option[data-val="'+exchange+'"]').click()
    assert set(page.evaluate('collectEditorConfig().config.backtest.exchanges'))==set(choices)
    assert source['backtest']['exchanges']==['binance','bybit']
    assert not errors


def test_native_coin_picker_uses_one_normal_name_per_coin(native_page):
    """The shared picker displays canonical native IDs without duplicate venue entries."""
    page,source,errors,calls,saved=native_page
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    page.locator('#ms-opt-app-long-input').fill('BTC')
    option=page.locator('#ms-opt-app-long-dd .ms-option[data-val="BTC"]')
    assert option.count()==1
    assert option.text_content().strip()=='BTC'
    assert page.locator('#ms-opt-app-long-dd .ms-option[data-val*="::"]').count()==0
    option.click()
    assert page.evaluate("collectEditorConfig().config.bot.long.universe.approved_coins")==['HYPE','BTC']
    assert not saved
    assert not errors


@pytest.mark.parametrize('query,expected',[
    ('hype',['HYPE','HYPER']),('stx',['hyperliquid::19']),
    ('19',['hyperliquid::19']),('hyperliquid::19',['hyperliquid::19']),
    ('hyperliquid',[]),
])
def test_coin_search_matches_coin_name_not_exchange_prefix(native_page,query,expected):
    """HYPE search cannot surface STX merely because its native venue is Hyperliquid."""
    page,source,errors,calls,saved=native_page
    def catalog(route):
        """Supply a genuine-style collision ID through the production catalog route."""
        route.fulfill(json={'symbols':['HYPE','HYPER','hyperliquid::19'],
            'catalog':[{'config_id':value,'coin':coin,'display':display,
                        'resolutions':[{'exchange':'hyperliquid','symbol':coin+'/USDC:USDC'}]}
                       for value,coin,display in [('HYPE','HYPE','HYPE'),('HYPER','HYPER','HYPER'),
                                                  ('hyperliquid::19','STX','STX (hyperliquid: 19)')]],
            'statuses':{}})
    page.route('**/coins/status',catalog)
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    page.wait_for_function("_optMarketLabels['hyperliquid::19']?.startsWith('STX')")
    page.locator('#ms-opt-app-short-input').fill(query)
    assert page.locator('#ms-opt-app-short-dd .ms-option').evaluate_all(
        '(options)=>options.map(option=>option.dataset.val)')==expected
    if query=='stx':
        page.locator('#ms-opt-app-short-dd .ms-option[data-val="hyperliquid::19"]').click()
        assert page.evaluate('collectEditorConfig().config.bot.short.universe.approved_coins')==['HYPE','hyperliquid::19']
    page.locator('#ms-opt-exchanges-input').fill('hype')
    assert page.locator('#ms-opt-exchanges-dd .ms-option[data-val="hyperliquid"]').is_visible()
    assert not saved
    assert not errors


@pytest.mark.parametrize('action,count', [('backtest', 1), ('backtest', 2), ('validation', 1)])
def test_native_result_to_backtest_uses_pb9_queue_and_open_queue(native_page, action, count):
    """Actual result and Pareto controls submit native snapshots and open only PB9."""
    page, source, errors, calls, _saved = native_page
    posted, queue_calls = [], []
    result_path = '/fixture/native-result'
    paretos = [{'name': 'candidate-' + str(index),
                'path': result_path + '/pareto/candidate-' + str(index) + '.json',
                'summary': {'cagr': 0.2}, 'modified': '2026-01-01T12:00:00'}
               for index in range(count)]

    def results(route):
        """Supply one result through the real result-list loading path."""
        route.fulfill(json={'results': [{'name': 'Native result', 'result': 'native-result',
            'path': result_path, 'pareto_count': count, 'has_pareto': True,
            'has_config': True, 'modified': '2026-01-01T12:00:00'}]})

    def candidate_list(route):
        """Advertise native candidates without touching real optimizer results."""
        route.fulfill(json={'paretos': paretos, 'meta': {'mode': 'single',
            'available_metrics': ['cagr'], 'default_metrics': ['cagr'],
            'available_statistics': ['mean'], 'objectives': []}})

    def queue(route):
        """Capture queue requests and prevent every real enqueue or process start."""
        path = urlsplit(route.request.url).path
        queue_calls.append(path)
        assert path.startswith('/api/backtest-v9/'), path
        if route.request.method == 'POST':
            assert path == '/api/backtest-v9/queue'
            posted.append(route.request.post_data_json)
            route.fulfill(json={'ok': True, 'filename': 'fixture-' + str(len(posted))})
        elif path.endswith('/settings'):
            route.fulfill(json={'autostart': False})
        elif path.endswith('/main_page'):
            route.fulfill(content_type='text/html', body='<title>PB9 fixture queue</title>')
        else:
            route.fulfill(json={'items': [{'status': 'queued'} for _ in posted]})

    page.route('**/api/backtest-*', queue)
    page.route('**/api/optimize-v9/results', results)
    page.route('**/api/optimize-v9/paretos?*', candidate_list)
    page.route('**/api/optimize-v9/paretos/file?*', lambda route: route.fulfill(
        json={'config': source, 'override_configs': {}}))
    if action == 'backtest' and count == 1:
        page.route('**/queue-menu-fixture', lambda route: route.fulfill(
            content_type='text/html', body='''<!doctype html><nav id="topnav"></nav>
            <script>window.API_BASE='/api/dashboard';window.PBGUI_NAV_CONFIG={
            current:'dashboard',subtitle:'Queue navigation test',apiBase:'/api/dashboard'};</script>
            <script src="/app/pbgui_nav.js"></script>'''))
        page.goto('http://native.test/queue-menu-fixture')
        page.locator('.nav-group-btn[data-group="pbv9"]').click()
        page.locator('.nav-item[data-page="v9_optimize"]').click()
        assert urlsplit(page.url).path == '/api/optimize-v9/main_page'
    else:
        page.reload()
    page.wait_for_function('!state.initialLoadPending')
    assert page.locator('script[src*="backtest_queue_actions.js"]').get_attribute('src').endswith('?v=5')
    page.locator('.sb-section[data-panel="results"]').click()
    page.locator('#results-tbody .result-paretos').click()
    for candidate in paretos:
        page.locator('#paretos-tbody tr[data-path="' + candidate['path'] + '"]').click()
    if action == 'validation':
        page.locator('#holdout-validation-mode').select_option('full_timerange')
        page.locator('#btn-holdout-selected-paretos').click()
    else:
        page.locator('#btn-backtest-selected-paretos').click()
    page.wait_for_function("document.querySelector('[data-backtest-queue-status]').textContent.includes('jobs added')")
    assert len(posted) == count
    for candidate in posted:
        assert candidate['config']['config_version'] == 'v9.0.0'
        assert candidate['config']['backtest']['exchanges'] == source['backtest']['exchanges']
        assert candidate['config']['backtest']['start_date'] == source['backtest']['start_date']
        assert candidate['config']['backtest']['end_date'] == source['backtest']['end_date']
    assert page.evaluate('state.selectedParetos.size') == count
    assert urlsplit(page.url).fragment == 'paretos'
    assert not any('/backtest-v7/' in path or '/backtest-v8/' in path for path in calls + queue_calls)
    page.locator('[data-backtest-open-queue]').click()
    page.wait_for_function("location.pathname==='/api/backtest-v9/main_page' && location.search==='?panel=queue'")
    assert '/api/backtest-v9/main_page' in queue_calls
    assert not errors


def _open_new_native_draft(page):
    """Open the fixture template through the real New button."""
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")


def _edit_side_json(page, side, change):
    """Edit one effective Side JSON view through its real textarea."""
    node = page.locator('#opted-bot-' + side)
    value = json.loads(node.input_value())
    change(value)
    node.fill(json.dumps(value))
    node.press('Tab')


def test_side_json_policy_boolean_edit_is_not_reverted_by_policy_panel(native_page):
    """A Side JSON boolean edit survives repeated collection and reaches the panel."""
    page, source, errors, calls, saved = native_page
    _open_new_native_draft(page)
    _edit_side_json(page, 'long', lambda value: value['risk']['hsl'].update(enabled=True))
    page.wait_for_function("document.getElementById('opt9-policy-bot__long__risk__hsl__enabled')?.checked===true")
    for _ in range(3):
        result = page.evaluate('collectEditorConfig().config')
        assert result['bot']['long']['risk']['hsl']['enabled'] is True
        assert result['bot']['global']['risk']['hsl']['enabled'] is False
    assert page.evaluate("JSON.parse(document.getElementById('opted-raw-json').value).bot.long.risk.hsl.enabled") is True
    assert not errors


def test_policy_panel_edit_updates_side_json_and_later_side_edit_wins(native_page):
    """Panel and Side JSON edits of the same path converge without losing the newer one."""
    page, source, errors, calls, saved = native_page
    _open_new_native_draft(page)
    _open_native_policy(page)
    page.locator('#opt9-policy-bot__global__risk__hsl__enabled').check()
    page.wait_for_function("JSON.parse(document.getElementById('opted-bot-long').value).risk.hsl.enabled===true")
    _edit_side_json(page, 'long', lambda value: value['risk']['hsl'].update(enabled=False))
    page.wait_for_function("document.getElementById('opt9-policy-bot__long__risk__hsl__enabled')?.checked===false")
    result = page.evaluate('collectEditorConfig().config')
    assert result['bot']['global']['risk']['hsl']['enabled'] is True
    assert result['bot']['long']['risk']['hsl']['enabled'] is False
    assert page.locator('#opt9-policy-bot__global__risk__hsl__enabled').is_checked()
    assert not errors


def test_hsl_mode_change_keeps_native_policy_fields(native_page):
    """Changing HSL scope and bounds data keeps the native policy panel intact."""
    page, source, errors, calls, saved = native_page
    _open_new_native_draft(page)
    _open_native_policy(page)
    page.locator('#opted-hsl-signal-mode').select_option('portfolio')
    assert page.locator('#opt9-policy-bot__portfolio__hedge_mode').count() == 1
    assert 'No runtime overrides' not in page.locator('#opted-runtime-overrides-panel').inner_text()
    page.locator('#opt9-policy-bot__global__risk__hsl__enabled').check()
    assert page.evaluate('collectEditorConfig().config.bot.portfolio.risk.hsl.scope') == 'portfolio'
    assert page.evaluate('collectEditorConfig().config.bot.global.risk.hsl.enabled') is True
    page.evaluate("setOptimizeBoundsData(state.optimizeBounds.map(entry=>[entry.key,[entry.low,entry.high]]).reduce((a,[k,v])=>(a[k]=v,a),{}), state.optimizeFixedParams, {})")
    assert page.locator('#opt9-policy-bot__portfolio__hedge_mode').count() == 1
    assert not errors


SCENARIO_COIN_FORMS = [
    {'label': 'file', 'coins': 'configs/approved_coins.json', 'ignored_coins': ['BTC']},
    {'label': 'sides', 'coins': {'long': ['HYPE'], 'short': 'configs/short.json'},
     'ignored_coins': {'long': None, 'short': ['BTC']}},
    {'label': 'list', 'coins': ['HYPE', 'BTC']},
]


@pytest.mark.parametrize('index', range(len(SCENARIO_COIN_FORMS)))
def test_suite_scenario_coin_forms_survive_open_and_save(native_page, index):
    """String, list and {long, short} coin values keep their authored form."""
    page, source, errors, calls, saved = native_page
    source['backtest']['suite_enabled'] = True
    source['backtest']['scenarios'] = copy.deepcopy(SCENARIO_COIN_FORMS)
    _open_new_native_draft(page)
    page.locator('#suite-container').evaluate("node=>node.closest('details')?.setAttribute('open','')")
    page.evaluate("document.getElementById('exp-suite')?.classList.add('open')")
    page.locator('#suite-container button[title="Edit"]').nth(index).click()
    page.wait_for_function("document.getElementById('suite-sc-label')?.value===%s" % json.dumps(SCENARIO_COIN_FORMS[index]['label']))
    for _ in range(2):
        scenarios = page.evaluate('collectEditorConfig().config.backtest.scenarios')
        assert scenarios == SCENARIO_COIN_FORMS
    assert not errors


def test_suite_scenario_coin_form_switch_writes_selected_form(native_page):
    """Switching a list to Long/Short and a text value back to a list uses real controls."""
    page, source, errors, calls, saved = native_page
    source['backtest']['suite_enabled'] = True
    source['backtest']['scenarios'] = copy.deepcopy(SCENARIO_COIN_FORMS)
    _open_new_native_draft(page)
    page.evaluate("document.getElementById('exp-suite')?.classList.add('open')")
    page.locator('#suite-container button[title="Edit"]').nth(2).click()
    page.locator('#suite-sc-coins-form').select_option('sides')
    page.wait_for_selector('#suite-sc-coins-short-ms')
    page.locator('#suite-sc-coins-short-ms .ms-x[data-val="BTC"]').click()
    scenario = page.evaluate('collectEditorConfig().config.backtest.scenarios[2]')
    assert scenario['coins'] == {'long': ['HYPE', 'BTC'], 'short': ['HYPE']}
    page.locator('#suite-container button[title="Edit"]').nth(0).click()
    page.locator('#suite-sc-coins-text').fill('configs/other.json')
    page.locator('#suite-sc-coins-text').press('Tab')
    assert page.evaluate('collectEditorConfig().config.backtest.scenarios[0].coins') == 'configs/other.json'
    assert not errors


EMPTY_COIN_FORMS = [
    {'label': 'empty_list', 'start_date': '2024-01-01', 'coins': [], 'ignored_coins': []},
    {'label': 'empty_sides', 'start_date': '2024-01-01', 'coins': {'long': [], 'short': ['HYPE']},
     'ignored_coins': {'long': '', 'short': []}},
    {'label': 'empty_object', 'start_date': '2024-01-01', 'coins': {}, 'ignored_coins': ''},
]


def _open_suite_scenario(page, source, scenarios, index):
    """Open one authored Suite scenario through its real Edit button."""
    source['backtest']['suite_enabled'] = True
    source['backtest']['scenarios'] = copy.deepcopy(scenarios)
    _open_new_native_draft(page)
    page.evaluate("document.getElementById('exp-suite')?.classList.add('open')")
    page.locator('#suite-container button[title="Edit"]').nth(index).click()
    page.wait_for_function("document.getElementById('suite-sc-label')?.value===%s" % json.dumps(scenarios[index]['label']))


@pytest.mark.parametrize('index', range(len(EMPTY_COIN_FORMS)))
def test_suite_explicit_empty_coin_values_survive_open_other_edits_and_save(native_page, index):
    """[] / '' / {} and empty sides are explicit overrides, not inheritance."""
    page, source, errors, calls, saved = native_page
    _open_suite_scenario(page, source, EMPTY_COIN_FORMS, index)
    assert page.evaluate('collectEditorConfig().config.backtest.scenarios') == EMPTY_COIN_FORMS
    page.locator('#suite-sc-start').fill('2024-02-01')
    page.locator('#suite-sc-start').press('Tab')
    page.locator('#suite-sc-label').fill('renamed')
    page.locator('#suite-sc-label').press('Tab')
    expected = copy.deepcopy(EMPTY_COIN_FORMS)
    expected[index].update(label='renamed', start_date='2024-02-01')
    assert page.evaluate('collectEditorConfig().config.backtest.scenarios') == expected
    page.locator('#opted-name').fill('parity')
    page.locator('#btn-cloud-save').click()
    page.wait_for_function("document.getElementById('btn-cloud-save')?.disabled===false")
    assert len(saved) == 1
    assert saved[0]['config']['backtest']['scenarios'] == expected
    assert not errors


def test_suite_coin_inheritance_and_side_removal_are_explicit_controls(native_page):
    """Inherit removes the override, Not set removes one side, and clearing keeps an empty list."""
    page, source, errors, calls, saved = native_page
    _open_suite_scenario(page, source, SCENARIO_COIN_FORMS, 2)
    page.locator('label:has(+ #suite-sc-coins-ms) .ms-clear-btn').click()
    assert page.evaluate('collectEditorConfig().config.backtest.scenarios[2].coins') == []
    page.locator('#suite-sc-coins-form').select_option('inherit')
    scenario = page.evaluate('collectEditorConfig().config.backtest.scenarios[2]')
    assert 'coins' not in scenario
    assert page.locator('#suite-sc-coins-ms').count() == 0
    page.locator('#suite-container button[title="Edit"]').nth(1).click()
    page.wait_for_function("document.getElementById('suite-sc-label')?.value==='sides'")
    page.locator('#suite-sc-coins-short-mode').select_option('absent')
    page.locator('#suite-sc-ign-long-mode').select_option('list')
    scenario = page.evaluate('collectEditorConfig().config.backtest.scenarios[1]')
    assert scenario['coins'] == {'long': ['HYPE']}
    assert scenario['ignored_coins'] == {'long': [], 'short': ['BTC']}
    page.locator('#suite-sc-coins-form').select_option('inherit')
    page.locator('#suite-sc-ign-form').select_option('list')
    scenario = page.evaluate('collectEditorConfig().config.backtest.scenarios[1]')
    assert 'coins' not in scenario
    assert scenario['ignored_coins'] == ['BTC']
    assert not errors


def test_native_gpu_backend_keeps_population_and_pymoo_settings(native_page):
    """PB9 GPU uses optimize.population_size and optimize.pymoo like CPU orchestration."""
    page, source, errors, calls, saved = native_page
    _open_new_native_draft(page)
    page.locator('#opted-opt-backend').select_option('gpu')
    assert page.locator('#optimize-pymoo-section').is_visible()
    assert page.locator('#opted-pymoo-algorithm').is_visible()
    result = page.evaluate('collectEditorConfig().config.optimize')
    assert result['backend'] == 'gpu'
    assert result['population_size'] == source['optimize']['population_size']
    assert result['pymoo'] == source['optimize']['pymoo']
    page.locator('#opted-pymoo-population-mode').select_option('value')
    page.locator('#opted-pymoo-population-size').fill('96')
    page.locator('#opted-pymoo-population-size').press('Tab')
    page.locator('#opted-pymoo-crossover-eta').fill('25')
    page.locator('#opted-pymoo-crossover-eta').press('Tab')
    result = page.evaluate('collectEditorConfig().config.optimize')
    assert result['population_size'] == 96
    assert result['pymoo']['shared']['crossover_distribution_index'] == 25
    assert 'population_size' not in result['gpu']
    assert not errors


@pytest.mark.parametrize('objective_count', [1,2,3])
def test_native_cloud_population_auto_roundtrips_without_pinning_template_default(native_page, objective_count):
    """Auto and explicit values survive the real GPU editor's change events."""
    page, source, errors, calls, saved = native_page
    source['optimize']['scoring'] = source['optimize']['scoring'][:objective_count]
    _open_new_native_draft(page)
    page.locator('#opted-opt-backend').select_option('gpu')
    page.locator('#opted-execution').select_option('vast')
    assert not page.locator('#opted-pymoo-population-mode option[value="auto"]').is_disabled()
    page.locator('#opted-pymoo-population-mode').select_option('auto')
    assert 'after GPU rental' in page.locator('#opted-pymoo-population-size-auto').input_value()
    assert page.evaluate('collectEditorConfig().config.optimize.population_size') is None
    page.locator('#opted-pymoo-population-mode').select_option('value')
    page.locator('#opted-pymoo-population-size').fill('128')
    page.locator('#opted-pymoo-population-size').press('Tab')
    assert page.evaluate('collectEditorConfig().config.optimize.population_size') == 128
    page.locator('#opted-pymoo-population-mode').select_option('auto')
    assert page.evaluate('collectEditorConfig().config.optimize.population_size') is None
    assert not errors


def test_native_result_opens_pb9_pareto_explorer(native_page):
    """The PB9 Results action navigates to the Explorer with the PB9 generation."""
    page, source, errors, calls, saved = native_page
    page.evaluate("openFastApiParetoExplorer('/pb9/optimize_results/run')")
    page.wait_for_url('**/api/pareto-explorer/main_page?**')
    query = parse_qs(urlsplit(page.url).query)
    assert query == {'result_path': ['/pb9/optimize_results/run'], 'optimize_version': ['v9']}
    assert not errors


def test_native_sweep_preset_uses_cagr_and_pb9_position_bounds(native_page):
    """PB9 Sweep keeps native CAGR for window gains and sizes PB9 position bounds."""
    page, source, errors, calls, saved = native_page
    _open_new_native_draft(page)
    page.evaluate("applyOptimizeSweepPreset({template:'sweep_cycles',contract_version:1,parameters:{sweep_policy:{starting_balance:1000}}})")
    config = page.evaluate('collectEditorConfig().config')
    assert config['optimize']['scoring'][0]['metric'] == 'cagr_fraction_strategy_equity'
    risk = config['optimize']['bounds']['global']['risk']
    assert risk['max_positions'][:2] == [1, 1]
    assert risk['total_wallet_exposure_limit_ratio'][:2] == [6, 10]
    assert 'bot.global.risk.max_positions' in config['optimize']['fixed_params']
    assert 'bot.global.forager.score_weights.volume' in config['optimize']['fixed_params']
    assert not any(key.endswith(('n_positions', 'total_wallet_exposure_limit')) for key in config['optimize']['fixed_params'])
    assert not errors


def test_fixed_bound_shows_the_effective_value_it_freezes(native_page):
    """Fixed shared bounds show the inherited config value Passivbot will keep."""
    page, source, errors, calls, saved = native_page
    _open_new_native_draft(page)
    page.locator('#opted-bounds-panel').evaluate("node => {const details=node.closest('details'); if(details)details.open=true; node.closest('.expander')?.classList.add('open')}")
    shared = page.locator('[data-native-bound-section="global"]')
    shared.locator('summary').click()
    page.get_by_role('searchbox', name='Search global bounds').fill('base_duration_minutes')
    row = shared.locator('.optimize-bound-row:not([hidden])')
    value = row.locator('[data-fixed-value-for]')
    assert value.get_attribute('hidden') is not None
    row.locator('.optimize-bound-fixed input').check()
    expected = source['bot']['global']['entry_cooldown']['base_duration_minutes']
    assert value.is_visible() and value.inner_text() == 'uses: ' + json.dumps(expected)
    row.locator('.optimize-bound-fixed input').uncheck()
    assert value.get_attribute('hidden') is not None
    assert not errors


def test_side_override_can_be_reset_to_inherited_value(native_page):
    """A pinned Long value is listed and its Reset restores inheritance from Shared defaults."""
    page, source, errors, calls, saved = native_page
    source['bot']['long']['risk'] = {'max_positions': 3}
    _open_new_native_draft(page)
    _open_native_policy(page)
    overrides = page.locator('#opt9-side-overrides-long')
    assert 'Long overrides (2)' in overrides.inner_text()
    overrides.locator('[data-reset-side-override="long.risk.max_positions"]').click()
    page.wait_for_function("!document.querySelector('[data-reset-side-override=\"long.risk.max_positions\"]')")
    config = page.evaluate('collectEditorConfig().config')
    assert 'risk' not in config['bot']['long']
    assert config['bot']['global']['risk']['max_positions'] == source['bot']['global']['risk']['max_positions']
    assert json.loads(page.locator('#opted-bot-long').input_value())['risk']['max_positions'] == source['bot']['global']['risk']['max_positions']
    assert 'Long overrides (1)' in page.locator('#opt9-side-overrides-long').inner_text()
    assert 'Short overrides (1)' in page.locator('#opt9-side-overrides-short').inner_text()
    assert not errors


def test_score_hysteresis_margin_is_a_regular_policy_field(native_page):
    """Non-optimizable numeric policy values are edited as normal fields."""
    page, source, errors, calls, saved = native_page
    _open_new_native_draft(page)
    _open_native_policy(page)
    field = page.locator('#opt9-policy-bot__global__forager__score_hysteresis_margin')
    field.fill('0.05')
    field.press('Tab')
    assert page.evaluate('collectEditorConfig().config.bot.global.forager.score_hysteresis_margin') == 0.05
    assert page.locator('#opt9-policy-bot__portfolio__warmup__max_minutes').count() == 1
    assert page.locator('#opt9-policy-bot__global__risk__max_positions').count() == 0
    assert not errors


def test_runtime_update_link_targets_local_master_and_preserves_mount(native_page):
    """The runtime warning opens the existing local Update PB9 controls, never Run."""
    page, source, errors, calls, saved = native_page
    link = page.locator('#pb8-runtime-warning a')
    assert link.text_content() == 'Update PB9'
    assert link.get_attribute('href') == '/api/vps-manager/main_page#master'
    page.evaluate("BASE_PREFIX='/mounted'; optimizeEditorAdapter.configureUi();")
    assert link.get_attribute('href') == '/mounted/api/vps-manager/main_page#master'
    assert not saved
    assert not errors


def test_native_loop_ready_cloud_log_opens_before_rental(native_page):
    """An owned prepared Loop job opens the shared log window before worker log creation."""
    page, source, errors, calls, saved = native_page
    loop_id, operation, cloud_id = 'a' * 32, 'b' * 32, 'c' * 32
    job = dict(kind='optimizer', operation=operation, name='Prepared native job', round=0,
               status='queued', log_available=True, execution='vast', created_at=1700000000)
    run = dict(id=loop_id, name='Prepared Loop', status='running', phase='optimize', round=0,
               ended=False, created_at=1700000000, started_at=1700000000, deadline=2000000000,
               settings={'config_name':'fixture','execution':'vast','goals':{}},
               jobs=[job], observer_jobs=[], history=[], cycles=[], observer_enabled=True)
    def loop_route(route):
        """Return only synthetic owner-bound Loop and cloud state."""
        path = urlsplit(route.request.url).path
        if path.endswith('/log-target'):
            route.fulfill(json={'id':cloud_id,'cloud':True,'name':job['name'],'kind':'optimizer'})
        elif path.endswith('/rental'):
            route.fulfill(json={'rental':None})
        elif path.endswith('/' + loop_id):
            route.fulfill(json=run)
        elif path.endswith('/loops'):
            route.fulfill(json={'loops':[run]})
        elif path.endswith('/configs'):
            route.fulfill(json={'configs':[]})
        elif path.endswith('/options'):
            route.fulfill(json={'configs':['fixture'],'profiles':[],'providers':{},'presets':[]})
        else:
            route.fulfill(json={})
    page.route('**/api/optimize-v9/loops**', loop_route)
    page.route('**/api/vast-v9/jobs', lambda route: route.fulfill(json={
        'jobs':[dict(id=cloud_id,config_name=job['name'],runtime='pb9',status='ready',
                     loop_id=loop_id,has_log=False,has_provider_log=False,exact_completed=0)],
        'workers':[], 'worker':None, 'queue':{}, 'supervision_available':True,
        'profile':{'runtime':'pb9','published':True,'revision':'1'*40}}))
    page.goto('http://native.test/api/optimize-v9/main_page?loop_id=' + loop_id + '#loops-queue')
    action = page.locator('#loops-queue-table tr[data-key="' + loop_id + '"]').get_by_role('button',name='Log',exact=True)
    action.click()
    page.wait_for_function("document.querySelector('#log-panel').classList.contains('visible')")
    assert page.locator('#log-panel').is_visible()
    assert 'Prepared native job' in page.locator('#log-panel-title').inner_text()
    assert not errors


def test_apply_filters_coin_age(native_page):
    """Submit the current shared age and the explicit Short override with the end date."""
    page, source, errors, calls, saved = native_page
    source['bot'].setdefault('short', {}).setdefault('universe', {})['minimum_coin_age_days'] = 0
    page.locator('#btn-new-config').click()
    page.wait_for_function("document.getElementById('opted-starting-balance')?.value==='1000'")
    page.locator('#opted-min-coin-age').fill('1000')
    with page.expect_request('**/coins/filter?*') as sent:
        page.locator('#opted-sidebar-apply-filters-btn').click()
    assert 'minimum_coin_age_days=1000' in sent.value.url
    assert 'short_age_days=0' in sent.value.url
    assert 'end_date=2025-02-01' in sent.value.url
    assert not errors


def test_bulk_pareto_selection_keeps_rendered_rows(native_page):
    """Bulk selection must avoid sorting, formatting and rebuilding all table cells."""
    page, _, errors, _, _ = native_page
    page.evaluate("""() => {
      setPanel('paretos');
      state.selectedResultPath = 'fixture';
      state.paretos = Array.from({length: 816}, (_, i) => ({
        path:'fixture/' + i, name:String(i), summary:{cagr:0.2, drawdown:0.1}
      }));
      renderParetos();
      window.firstPareto = document.querySelector('#paretos-tbody tr');
    }""")
    for action, count in [('selectAllParetos', 816), ('deselectAllParetos', 0)]:
        result = page.evaluate("""action => {
          const start = performance.now();
          document.querySelector('button[onclick="' + action + '()"]').click();
          return [performance.now()-start, firstPareto.isConnected, state.selectedParetos.size,
                  document.querySelectorAll('#paretos-tbody tr.selected').length];
        }""", action)
        print(f"{action} handler with 816 rows {result[0]:.1f} ms")
        assert result[1:] == [True, count, count]
        assert result[0] < 100
    assert not errors, errors


def test_late_result_draft_cannot_replace_new_editor(native_page):
    """A superseded editor request must not win even if its response ignores abort."""
    page, _, errors, _, _ = native_page
    page.evaluate("""() => {
      const fetchOriginal = apiFetch;
      window.opened = [];
      window.replies = [];
      window.signals = [];
      apiFetch = (path, opts, base) => {
        if (!opts?.signal) return fetchOriginal(path, opts, base);
        signals.push(opts.signal);
        return new Promise(resolve => replies.push(resolve));
      };
      openEditorWithConfig = (_, name) => opened.push(name);
      window.oldOpen = openResultConfig('fixture', 'old');
      window.newOpen = openConfigEditor('new');
    }""")
    assert page.locator("#pbgui-pending").is_visible()
    page.evaluate("""async () => {
      replies[1]({config:{}});
      await newOpen;
      replies[0]({config:{}});
      await oldOpen;
    }""")
    assert page.evaluate("signals[0].aborted && !signals[1].aborted")
    assert page.evaluate("opened") == ['new']
    assert not page.locator("#pbgui-pending").is_visible()
    assert not errors, errors
