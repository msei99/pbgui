"""Offline browser regressions for Vast issues 326–340, using real component assets."""
import json
from pathlib import Path
from urllib.parse import urlsplit

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize('maximum', [24, None])
def test_rental_form_uses_server_duration_limit(cloud_page, maximum):
    """Native validity follows published worker capability without discarding edits."""
    page, _, calls, overrides, _ = cloud_page
    overrides['/api/vast/settings'] = (200, json.dumps(dict(
        configured=True, maximum_rental_hours=maximum)), {})
    page.reload()
    page.locator('[data-vast-view=rental]').click()
    page.wait_for_function("document.getElementById('key-status').textContent === 'API key saved locally.'")
    hours = page.locator('#job-hours')
    assert hours.get_attribute('max') == ('24' if maximum else None)
    hours.fill('120')
    assert hours.evaluate('e => e.checkValidity()') is (maximum is None)
    poll_cloud(page)
    assert hours.input_value() == '120'
    if maximum:
        before = len([1 for method, url in calls if method == 'PATCH' and url.endswith('/gpu-preferences')])
        page.locator('#save-rental-preferences').click()
        assert len([1 for method, url in calls if method == 'PATCH' and url.endswith('/gpu-preferences')]) == before


@pytest.mark.parametrize('cloud_page', ['v8', 'v9'], indirect=True)
def test_cloud_queue_edit_passes_cloud_destination_and_queue_context(cloud_page):
    """Both runtimes hand the actual cloud Edit action to the shared editor."""
    page, data, _, _, _ = cloud_page
    page.evaluate("""() => {
        window.openConfigEditor = async (name, options) => {window.editCall = {name, options};};
        renderQueueMaybeDeferred();
    }""")
    page.locator('#rows [title="Edit config"]').click()
    assert page.evaluate('window.editCall') == {
        'name': data['jobs'][0]['config_name'],
        'options': {'cloudJobId': data['jobs'][0]['id'], 'execution': 'vast', 'returnPanel': 'queue'},
    }


def poll_cloud(page):
    """Trigger the production return-to-view GET, without a manual refresh control."""
    endpoint = '/api/vast-v9/jobs' if page.evaluate('window.OPTIMIZE_VERSION') == 'v9' else '/api/vast/jobs'
    with page.expect_request('**' + endpoint):
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")


@pytest.mark.parametrize('cloud_page', ['v8', 'v9'], indirect=True)
def test_approved_queue_status_updates_preserve_selection_and_disable_duplicate_start(cloud_page):
    """Real Queue badges distinguish waiting/setup/computing through automatic polling."""
    page, data, calls, _, _ = cloud_page
    job = data['jobs'][0]
    job.update(status='ready', lease_id=None, rental_state='none', execution_phase='waiting_capacity',
               approved_start={'id': 'b' * 32}, start_error=None)
    data['worker'] = None
    data['queue']['paused'] = True
    page.reload()
    row = page.locator('tr[data-cloud-id="' + job['id'] + '"]')
    page.wait_for_function("document.querySelector('#rows .badge')?.textContent === 'Waiting for GPU slot'")
    assert row.locator('[title="Start"]').count() == 0
    assert row.locator('[title="Stop"]').is_enabled()
    row.locator('[title="Open log"]').click()
    assert page.locator('#start-job').is_hidden()
    for phase, expected in [('approval_required', 'Start approval required'),
                            ('waiting_handover', 'Preparing same-GPU handover'),
                            ('waiting_offer', 'Waiting for GPU offer'),
                            ('provisioning', 'Setting up GPU rental'),
                            ('optimizing', 'Optimizer running'), ('blocked', 'Start blocked')]:
        job.update(execution_phase=phase, status='running' if phase == 'optimizing' else 'ready')
        poll_cloud(page)
        page.wait_for_function('(label)=>document.querySelector("#rows .badge")?.textContent === label', expected)
        assert page.evaluate('state.cloudLogId') == job['id']
    assert not any(method == 'POST' and url.endswith('/start') for method, url in calls)


@pytest.mark.parametrize('entry', ['row', 'detail'])
@pytest.mark.parametrize('accept', [False, True])
def test_manual_single_job_start_reviews_costs_and_keeps_other_jobs_paused(cloud_page, entry, accept):
    """Real buttons and the shared cost dialog use only the selected native job."""
    page, data, calls, overrides, held = cloud_page
    target = data['jobs'][0]
    target.update(status='ready', rental_state='none', lease_id=None,
                  rental_authorization_id='c' * 32, iterations=20000000)
    data['worker'] = None
    data['queue']['paused'] = True
    other = dict(target, id='b' * 32, config_name='Leave this optimizer paused')
    data['jobs'].append(other)
    preview_path = '/api/vast/jobs/' + target['id'] + '/start-preview'
    start_path = '/api/vast/jobs/' + target['id'] + '/start'
    preview = dict(review_id='e' * 32, payload_digest='f' * 64, name='HYPE manual 20M',
                   iterations=20000000, exchanges=['bybit', 'hyperliquid'], start_date='2024-12-05',
                   end_date='2026-10-30', gpu_name='RTX 3060', max_price_per_hour=.3, budget=5, hours=24,
                   convergence=dict(convergence_enabled=True, convergence_min_exact=512,
                                    convergence_patience=512, convergence_tolerance_pct=.2))
    overrides[preview_path] = (200, json.dumps(preview), {})
    overrides[start_path] = 'hold'
    page.reload()
    page.wait_for_function('PBGuiVast.queueItems().length === 2')
    # Load the actual shared modal implementation, rather than the fixture stub.
    page.add_script_tag(content=(ROOT / 'frontend/js/pbgui_dialogs.js').read_text())
    row = page.locator('tr[data-cloud-id="' + target['id'] + '"]')
    if entry == 'detail':
        row.locator('[title="Open log"]').click()
        page.locator('#start-job').click()
    else:
        row.locator('[title="Start"]').click()
    dialog = page.locator('#pbgui-dialog-ovl')
    page.wait_for_function("document.getElementById('pbgui-dialog-ovl')?.style.display !== 'none'")
    assert dialog.is_visible()
    text = dialog.inner_text()
    for value in ('HYPE manual 20M', '20000000 iterations', 'RTX 3060', '$0.30/hour',
                  '$5.00', '24 hours', '512 exact evaluations', 'Other queued jobs and Auto rent stay unchanged'):
        assert value in text
    assert not any(method == 'POST' and url.endswith('/start') for method, url in calls)
    if not accept:
        dialog.get_by_role('button', name='Cancel', exact=True).click()
        page.wait_for_function("!document.querySelector('[title=Start]').disabled")
        assert not held
    else:
        dialog.get_by_role('button', name='Start job', exact=True).click()
        page.wait_for_function("document.getElementById('message').textContent === 'Starting this optimizer…'")
        assert len(held) == 1
        payload = held[0].request.post_data_json
        assert payload == dict(review_id='e' * 32, payload_digest='f' * 64, accept_rental_and_cleanup=True)
        row.locator('[title="Start"]').evaluate("node=>node.dispatchEvent(new MouseEvent('click'))")
        assert len(held) == 1
        held.pop().fulfill(json={'id': 'd' * 32, 'rental_state': 'creation_pending'})
        page.wait_for_function("document.getElementById('message').textContent.includes('rental authorized')")
    assert data['queue']['paused'] is True
    assert other['status'] == 'ready'
    assert not any(method == 'POST' and '/api/ai/' in url for method, url in calls)
    assert not any(method == 'POST' and '/queue/start' in url for method, url in calls)


@pytest.mark.parametrize('entry', ['detail', 'queue'])
def test_job_stop_confirmation_lock_and_cancel(cloud_page, entry):
    """Both Stop entrances lock before confirmation, survive polling and release on Cancel."""
    page, data, calls, overrides, held = cloud_page
    page.set_default_timeout(5000)
    identifier = data['jobs'][0]['id']
    data['jobs'][0].update(status='running', final_collected=True, result_partial=True)
    page.reload()
    page.locator('[title="Open log"]').click()
    page.evaluate('''window.confirmations=0;
      PBGuiDialogs.confirm=()=>{confirmations++;return new Promise(resolve=>window.confirmStop=resolve)}; void 0;''')
    trigger = page.locator('#stop-job' if entry == 'detail' else '[title="Stop"]')
    trigger.click()
    assert page.evaluate('confirmations') == 1
    assert page.locator('#stop-job').is_disabled()
    assert page.locator('#recover-job').is_disabled()
    assert page.locator('[title="Stop"]').is_disabled()
    poll_cloud(page)
    page.locator('#stop-job').evaluate("node=>node.dispatchEvent(new MouseEvent('click'))")
    page.locator('[title="Stop"]').evaluate("node=>node.dispatchEvent(new MouseEvent('click'))")
    assert page.evaluate('confirmations') == 1
    page.evaluate('confirmStop(false)')
    page.wait_for_function("!document.getElementById('stop-job').disabled")
    assert not any(method == 'POST' and url.endswith('/stop') for method, url in calls)
    overrides['/api/vast/jobs/' + identifier + '/stop'] = 'hold'
    trigger.click()
    page.evaluate('confirmStop(true)')
    page.wait_for_function("document.getElementById('stop-job').textContent === 'Stopping…'")
    poll_cloud(page)
    page.locator('#recover-job').evaluate("node=>node.dispatchEvent(new MouseEvent('click'))")
    assert sum(method == 'POST' and url.endswith('/stop') for method, url in calls) == 1
    assert not any(method == 'POST' and url.endswith('/recover') for method, url in calls)
    held.pop().fulfill(status=503, json={'detail': 'Isolated stop error'})
    page.wait_for_function("!document.getElementById('stop-job').disabled")
    assert page.locator('#queue-message').inner_text() == 'Isolated stop error'
    assert page.locator('#recover-job').is_enabled()


@pytest.mark.parametrize('change', ['ineligible', 'selection', 'roundtrip', 'pagehide'])
def test_stop_rechecks_confirmation_context(cloud_page, change):
    """A late confirmation cannot stop an ineligible job or revive an abandoned context."""
    page, data, calls, _, _ = cloud_page
    data['jobs'][0]['status'] = 'running'
    data['jobs'].append(dict(data['jobs'][0], id='b'*32, config_name='other-test'))
    page.reload()
    page.locator('[title="Open log"]').first.click()
    page.evaluate('PBGuiDialogs.confirm=()=>new Promise(resolve=>window.confirmStop=resolve); void 0')
    page.locator('#stop-job').click()
    if change == 'ineligible':
        data['jobs'][0]['status'] = 'completed'
        poll_cloud(page)
        page.wait_for_function("PBGuiVast.queueItems()[0].cloudJob.status==='completed'")
    elif change in {'selection', 'roundtrip'}:
        page.locator('[title="Open log"]').nth(1).click()
        if change == 'roundtrip':
            page.locator('[title="Open log"]').first.click()
    else:
        page.evaluate("window.dispatchEvent(new PageTransitionEvent('pagehide',{persisted:true})); window.dispatchEvent(new PageTransitionEvent('pageshow',{persisted:true}))")
    page.evaluate('confirmStop(true)')
    page.wait_for_timeout(50)
    assert not any(method == 'POST' and url.endswith('/stop') for method, url in calls)


@pytest.mark.parametrize('status,path,partial,error,eligible', [
    ('failed', None, False, 'Raw results saved locally; result import needs retry', True),
    ('failed', '/test/final', False, 'Raw results saved locally; result import needs retry', True),
    ('completed', '/test/final', False, None, False),
    ('failed', '/test/final', False, 'PB8 optimizer exited with code 1; see collected optimizer.log', False),
    ('collecting', '/test/partial', True, None, True),
    ('collecting', '/test/final', False, None, True),
    ('running', '/test/final', False, None, True),
])
def test_recover_eligibility_and_inflight_lock(cloud_page, status, path, partial, error, eligible):
    """Only unfinished publication or the exact technical retry state permits final import."""
    page, data, calls, overrides, held = cloud_page
    data['jobs'][0].update(status=status, final_collected=True, result_path=path, result_partial=partial, error=error)
    page.reload()
    page.locator('[title="Open log"]').click()
    assert page.locator('#recover-job').is_enabled() is eligible
    endpoint = '/api/vast/jobs/' + data['jobs'][0]['id'] + '/recover'
    overrides[endpoint] = 'hold'
    if not eligible:
        page.locator('#recover-job').evaluate("node=>node.dispatchEvent(new MouseEvent('click'))")
        assert not any(method == 'POST' and url.endswith('/recover') for method, url in calls)
        return
    page.locator('#recover-job').click()
    assert page.locator('#recover-job').inner_text() == 'Importing results…'
    poll_cloud(page)
    page.locator('#recover-job').evaluate("node=>{node.dispatchEvent(new MouseEvent('click'));node.dispatchEvent(new MouseEvent('click'))}")
    assert sum(method == 'POST' and url.endswith('/recover') for method, url in calls) == 1
    data['jobs'][0].update(status='completed', result_path='/test/final', result_partial=False, error=None)
    held.pop().fulfill(json={})
    page.wait_for_function("document.getElementById('recover-job').textContent==='Retry result import'")
    assert page.locator('#recover-job').is_disabled()
    assert page.locator('#phase').inner_text() == 'completed'


@pytest.mark.parametrize('status', ['completed', 'cancelled', 'failed'])
def test_verified_stop_publication_error_recovers_without_relabeling_execution(cloud_page, status):
    """A technical Stop publication error stays visible and retryable beside the real outcome."""
    page, data, calls, overrides, held = cloud_page
    error = 'PB8 optimizer exited with code 1; see collected optimizer.log' if status == 'failed' else None
    job = data['jobs'][0]
    job.update(status=status, final_collected=True, result_path='/test/final', result_partial=False,
        error=error, collection_incomplete=True, collection_error='Isolated publication timeout')
    page.reload()
    page.locator('[title="Open log"]').click()
    assert page.locator('#recover-job').is_enabled()
    assert page.locator('#phase').inner_text() == status
    assert 'Isolated publication timeout' in page.locator('#log-panel').inner_text()
    if error:
        assert error in page.locator('#log-panel').inner_text()
    endpoint = '/api/vast/jobs/' + job['id'] + '/recover'
    overrides[endpoint] = 'hold'
    page.locator('#recover-job').click()
    assert page.locator('#recover-job').is_disabled()
    job.update(collection_incomplete=False, collection_error=None)
    held.pop().fulfill(json={})
    page.wait_for_function("document.getElementById('recover-job').textContent==='Retry result import'")
    assert page.locator('#recover-job').is_disabled()
    assert page.locator('#phase').inner_text() == status
    assert sum(method == 'POST' and url.endswith('/recover') for method, url in calls) == 1


@pytest.mark.parametrize('response_status', [200, 500])
def test_independent_job_actions_preserve_new_selection(cloud_page, response_status):
    """A held request cannot disable a different job or restore the initiating job's dashboard."""
    page, data, calls, overrides, held = cloud_page
    data['jobs'][0].update(status='failed', final_collected=True)
    data['jobs'].append(dict(data['jobs'][0], id='b'*32, config_name='other-test', status='running', final_collected=False))
    page.reload()
    page.locator('[title="Open log"]').first.click()
    overrides['/api/vast/jobs/' + 'a'*32 + '/recover'] = 'hold'
    page.locator('#recover-job').click()
    page.locator('[title="Open log"]').nth(1).click()
    assert page.locator('#stop-job').is_enabled()
    overrides['/api/vast/jobs/' + 'b'*32 + '/stop'] = 'hold'
    page.locator('#stop-job').click()
    page.wait_for_function("document.getElementById('stop-job').textContent==='Stopping…'")
    page.wait_for_timeout(50)
    recover = next(route for route in held if route.request.url.endswith('/recover'))
    recover.fulfill(status=response_status, json={'detail':'Old job error'} if response_status == 500 else {})
    page.wait_for_timeout(50)
    assert page.evaluate('state.cloudLogId') == 'b'*32
    assert page.locator('#phase').inner_text() == 'Stopping…'
    assert page.locator('#queue-message').inner_text() != 'Old job error'
    next(route for route in held if route.request.url.endswith('/stop')).fulfill(json={})
    page.wait_for_function("document.getElementById('stop-job').textContent==='Stop requested'")
    assert page.evaluate('state.cloudLogId') == 'b'*32


@pytest.mark.parametrize('action', ['stop', 'recover', 'collect'])
def test_action_timeout_differs_from_lifecycle_abort(cloud_page, action):
    """A browser timeout retains a possible stop and never retries a mutation automatically."""
    page, data, calls, overrides, held = cloud_page
    data['jobs'][0].update(status='running', final_collected=True, result_partial=True, collect_available=True)
    page.reload()
    page.locator('[title="Open log"]').click()
    page.clock.install()
    overrides['/api/vast/jobs/' + 'a'*32 + '/' + action] = 'hold'
    page.locator('#' + action + '-job').click()
    page.wait_for_timeout(50)
    page.clock.fast_forward(120001 if action == 'collect' else 30001)
    page.wait_for_function("document.getElementById('queue-message').textContent.includes('server-side work may continue')")
    assert sum(method == 'POST' and url.endswith('/' + action) for method, url in calls) == 1
    if action == 'stop':
        assert page.locator('#stop-job').is_disabled()
        assert 'Stopping' in page.locator('#stop-job').inner_text()
    else:
        assert page.locator('#' + action + '-job').is_enabled()
    page.evaluate("window.dispatchEvent(new PageTransitionEvent('pagehide',{persisted:true})); window.dispatchEvent(new PageTransitionEvent('pageshow',{persisted:true}))")
    page.wait_for_timeout(50)
    assert page.evaluate('state.cloudLogId') == 'a'*32


@pytest.mark.parametrize('interruption', ['timeout', 'bfcache'])
@pytest.mark.parametrize('result_status', [200, 503])
def test_unconfirmed_stop_allows_only_explicit_retry_after_fresh_get(cloud_page, interruption, result_status):
    """An interrupted Stop remains uncertain until a new negative GET permits a manual retry."""
    page, data, calls, overrides, held = cloud_page
    data['jobs'][0].update(status='running', final_collected=False, stop_requested=False)
    page.reload()
    page.locator('[title="Open log"]').click()
    page.clock.install()
    path = '/api/vast/jobs/' + 'a'*32 + '/stop'
    overrides[path] = 'hold'
    overrides['/api/vast/jobs'] = 'hold'
    page.locator('#stop-job').click()
    page.wait_for_timeout(50)
    if interruption == 'timeout':
        page.clock.fast_forward(30001)
        page.wait_for_function("document.getElementById('queue-message').textContent.includes('server-side work may continue')")
    else:
        page.evaluate("window.dispatchEvent(new PageTransitionEvent('pagehide',{persisted:true})); window.dispatchEvent(new PageTransitionEvent('pageshow',{persisted:true}))")
    assert page.locator('#stop-job').is_disabled()
    # A GET begun before the timeout must not authorize retry. Start another
    # return-to-view poll and explicitly answer this newest request.
    poll_cloud(page)
    page.wait_for_timeout(30)
    snapshot = [route for route in held if route.request.url.endswith('/jobs')][-1]
    held.remove(snapshot)
    snapshot.fulfill(json=data)
    page.wait_for_function("document.getElementById('stop-job').textContent==='Retry stop & collect'")
    assert page.locator('#stop-job').is_enabled()
    assert page.locator('[title="Stop"]').is_enabled()
    assert page.locator('#phase').inner_text() == 'Stop status unconfirmed'
    assert sum(method == 'POST' and url.endswith('/stop') for method, url in calls) == 1
    page.evaluate('PBGuiDialogs.confirm=async()=>false; void 0')
    page.locator('#stop-job').click()
    page.wait_for_function("!document.getElementById('stop-job').disabled")
    assert page.locator('#stop-job').inner_text() == 'Retry stop & collect'
    assert sum(method == 'POST' and url.endswith('/stop') for method, url in calls) == 1
    page.evaluate('PBGuiDialogs.confirm=async()=>true; void 0')
    page.locator('#stop-job').click()
    page.wait_for_timeout(30)
    assert page.locator('#stop-job').is_disabled()
    page.locator('[title="Stop"]').evaluate("node=>node.dispatchEvent(new MouseEvent('click'))")
    assert sum(method == 'POST' and url.endswith('/stop') for method, url in calls) == 2
    data['jobs'][0]['stop_requested'] = result_status == 200
    overrides['/api/vast/jobs'] = (200, json.dumps(data), {'Content-Type':'application/json'})
    posts = [route for route in held if route.request.url.endswith('/stop')]
    posts[-1].fulfill(status=result_status, json={} if result_status == 200 else {'detail':'Isolated retry rejected'})
    held.remove(posts[-1])
    if result_status == 200:
        page.wait_for_function("document.getElementById('stop-job').textContent==='Stop requested'")
        assert page.locator('#stop-job').is_disabled()
    else:
        page.wait_for_function("document.getElementById('queue-message').textContent==='Isolated retry rejected'")
        assert page.locator('#stop-job').is_disabled()
        poll_cloud(page)
        page.wait_for_function("document.getElementById('stop-job').textContent==='Retry stop & collect'")
        assert page.locator('#stop-job').is_enabled()
    assert sum(method == 'POST' and url.endswith('/stop') for method, url in calls) == 2
    assert page.evaluate('state.cloudLogId') == 'a'*32
    for route in held[:]:
        route.fulfill(json=data if route.request.method == 'GET' else {})
        held.remove(route)


def test_stop_retry_ignores_snapshot_started_before_timeout(cloud_page):
    """A late negative response cannot masquerade as a post-abort state observation."""
    page, data, _, overrides, held = cloud_page
    data['jobs'][0].update(status='running', final_collected=False, stop_requested=False)
    page.reload()
    page.locator('[title="Open log"]').click()
    page.clock.install()
    overrides['/api/vast/jobs/' + 'a'*32 + '/stop'] = 'hold'
    page.locator('#stop-job').click()
    page.clock.fast_forward(1000)
    overrides['/api/vast/jobs'] = 'hold'
    poll_cloud(page)
    page.clock.fast_forward(29001)
    page.wait_for_function("document.getElementById('queue-message').textContent.includes('server-side work may continue')")
    snapshot = next(route for route in held if route.request.url.endswith('/jobs'))
    held.remove(snapshot)
    snapshot.fulfill(json=data)
    page.wait_for_timeout(30)
    assert page.locator('#stop-job').is_disabled()
    assert page.locator('#stop-job').inner_text() == 'Stopping…'
    overrides['/api/vast/jobs'] = (200, json.dumps(data), {'Content-Type':'application/json'})
    poll_cloud(page)
    page.wait_for_function("document.getElementById('stop-job').textContent==='Retry stop & collect'")
    for route in held:
        route.fulfill(json={})


@pytest.mark.parametrize('observed', ['requested', 'collecting', 'terminal', 'missing_flag'])
def test_stop_timeout_reconciles_late_acceptance_without_duplicate_post(cloud_page, observed):
    """Late acceptance/collection and incomplete snapshots never offer an inappropriate retry."""
    page, data, calls, overrides, held = cloud_page
    data['jobs'][0].update(status='running', final_collected=False, stop_requested=False)
    page.reload()
    page.locator('[title="Open log"]').click()
    page.clock.install()
    overrides['/api/vast/jobs/' + 'a'*32 + '/stop'] = 'hold'
    page.locator('#stop-job').click()
    page.clock.fast_forward(30001)
    page.wait_for_function("document.getElementById('queue-message').textContent.includes('server-side work may continue')")
    poll_cloud(page)
    page.wait_for_function("document.getElementById('stop-job').textContent==='Retry stop & collect'")
    if observed == 'requested':
        data['jobs'][0]['stop_requested'] = True
        expected = 'Stop requested'
    elif observed == 'collecting':
        data['jobs'][0]['status'] = 'collecting'
        expected = 'Collecting results…'
    elif observed == 'terminal':
        data['jobs'][0]['status'] = 'cancelled'
        expected = 'Stop & collect'
    else:
        data['jobs'][0].pop('stop_requested')
        expected = 'Stop status unconfirmed'
    poll_cloud(page)
    page.wait_for_function("document.getElementById('stop-job').disabled")
    assert page.locator('#stop-job').inner_text() == expected
    assert sum(method == 'POST' and url.endswith('/stop') for method, url in calls) == 1
    for route in held:
        route.fulfill(json={})


@pytest.mark.parametrize('old_status', [200, 401])
@pytest.mark.parametrize('action', ['stop', 'recover'])
def test_lifecycle_old_finally_cannot_unlock_new_action(cloud_page, old_status, action):
    """BFCache return obtains new action ownership; old callbacks cannot clear it."""
    page, data, calls, overrides, held = cloud_page
    data['jobs'][0].update(final_collected=True)
    if action == 'stop':
        data['jobs'][0].update(status='running', stop_requested=False)
    page.reload()
    page.locator('[title="Open log"]').click()
    path = '/api/vast/jobs/' + 'a'*32 + '/' + action
    overrides[path] = 'hold'
    page.evaluate('''action=>{window.nativeFetch=window.fetch;
      window.delayedResult=new Promise(resolve=>window.finishOld=resolve);
      window.fetch=(url,options)=>String(url).endsWith('/'+action) ? delayedResult : nativeFetch(url,options);}''', action)
    page.locator('#' + action + '-job').click()
    page.evaluate("window.dispatchEvent(new PageTransitionEvent('pagehide',{persisted:true})); window.fetch=nativeFetch; window.dispatchEvent(new PageTransitionEvent('pageshow',{persisted:true}))")
    page.wait_for_function("action=>!document.getElementById(action+'-job').disabled", arg=action)
    page.locator('#' + action + '-job').click()
    page.evaluate("status=>finishOld(new Response('{}',{status,headers:{'Content-Type':'application/json'}}))", old_status)
    page.wait_for_timeout(50)
    assert page.locator('#' + action + '-job').is_disabled()
    assert page.locator('#' + action + '-job').inner_text() == ('Stopping…' if action == 'stop' else 'Importing results…')
    assert page.evaluate('state.cloudLogId') == 'a'*32
    held.pop().fulfill(json={})
    if action == 'stop':
        page.wait_for_function("document.getElementById('stop-job').textContent==='Stop requested'")
    else:
        page.wait_for_function("!document.getElementById('recover-job').disabled")


def test_removed_displayed_job_explains_fallback(cloud_page):
    """An automatic update replaces a disappeared log destination with a current valid job."""
    page, data, _, _, _ = cloud_page
    data['jobs'].append(dict(data['jobs'][0], id='b'*32, config_name='retained-test', status='completed'))
    page.reload()
    page.locator('[title="Open log"]').first.click()
    data['jobs'].pop(0)
    poll_cloud(page)
    page.wait_for_function("state.cloudLogId==='b'.repeat(32)")
    assert 'no longer available' in page.locator('#queue-message').inner_text()
    assert page.locator('#phase').inner_text() == 'completed'


def test_job_action_encodes_identifier_without_relaxing_api_validation(cloud_page):
    """Encode an adversarial synthetic ID as one path segment; server validation is unchanged."""
    page, data, calls, _, _ = cloud_page
    data['jobs'][0].update(id='synthetic/invalid?name', final_collected=True)
    page.reload()
    page.locator('[title="Open log"]').click()
    page.locator('#recover-job').click()
    page.wait_for_timeout(50)
    assert any(method == 'POST' and '/jobs/synthetic%2Finvalid%3Fname/recover' in url for method, url in calls)


@pytest.mark.parametrize('action', ['stop', 'recover'])
def test_job_action_auth_expiry_disposes_pending_context(cloud_page, action):
    """PBGui authentication loss aborts the lifecycle without reporting a browser timeout."""
    page, data, calls, overrides, _ = cloud_page
    data['jobs'][0].update(status='running', final_collected=True, result_partial=True)
    page.reload()
    page.locator('[title="Open log"]').click()
    overrides['/api/vast/jobs/' + 'a'*32 + '/' + action] = (
        401, json.dumps({'detail':'Expired session'}), {'Content-Type':'application/json'})
    page.locator('#' + action + '-job').click()
    page.wait_for_function("document.getElementById('queue-message').textContent.startsWith('PBGui session expired')")
    assert page.evaluate('state.cloudLogId') is None
    assert 'timed out' not in page.locator('#queue-message').inner_text()
    assert sum(method == 'POST' and url.endswith('/' + action) for method, url in calls) == 1


def test_save_and_queue_navigates_before_slow_jobs_refresh(cloud_page):
    """A confirmed preparation job is visible without awaiting a held queue poll."""
    page, data, calls, overrides, held = cloud_page
    job = dict(id='d' * 32, config_name='test', status='preparing', workers=4,
               rental_state='none', created_at=1, input_progress={})
    overrides['/api/vast/jobs/prepare'] = (200, json.dumps(job), {'Content-Type': 'application/json'})
    overrides['/api/vast/jobs'] = 'hold'
    source = (ROOT / 'frontend/v7_optimize.html').read_text()
    save = source[source.index('function setOptimizeEditorSaving('):source.index('\nfunction openJsonModal')]
    page.add_script_tag(content='''
      window.optimizeEditorAdapter = {isV8:true};
      window.el = id => document.getElementById(id);
      window.editorVisible = () => true;
      window.ensureRawJsonValidForSave = () => true;
      window.ensureStructuredJsonFieldsValidForSave = () => true;
      window.cancelOptimizeEditorSync = () => {};
      window.reconcileOptimizeEditorSync = async () => {};
      window.collectEditorConfig = () => ({name:'test', config:{pbgui:{execution:'vast'}, optimize:{backend:'gpu',iters:100,n_cpus:4,gpu:{population_size:4096,batch_size:4096,max_dispatch_candidate_bars:1000000000}}}});
      window.setPageEditorStatus = text => {window.saveStatus=text;};
      window.apiFetch = () => new Promise(resolve => {window.finishSave=resolve;});
      window.refreshOpenedQueueSnapshot = async () => {};
      window.closeEditor = () => {window.editorClosed=true;};
      window.toast = () => {};
      window.setPanel = panel => {window.selectedPanel=panel;};
      window.loadConfigs = window.loadQueue = async () => {};
      window.handleError = error => {window.saveError=error.message;};
    ''' + save + '''
      document.getElementById('btn-cloud-save-queue').onclick = saveAndQueue;
    ''')
    page.locator('#btn-cloud-save-queue').click()
    page.wait_for_function('typeof window.finishSave === "function"')
    assert page.locator('#btn-cloud-save-queue').is_disabled()
    assert page.locator('#btn-cloud-save-queue').inner_text() == 'Saving & queueing…'
    page.evaluate('PBGuiVast.closeEditor()')
    assert page.locator('#btn-cloud-save-queue').is_disabled()
    page.evaluate('window.finishSave({})')
    page.wait_for_function("window.selectedPanel === 'queue'")
    assert page.evaluate('window.editorClosed && !window.saveError')
    assert page.evaluate("PBGuiVast.queueItems().some(item => item.cloudJob.id === '" + job['id'] + "' && item.status === 'preparing')")
    assert any('/jobs/prepare' in url for method, url in calls if method == 'POST')
    assert held
    assert page.locator('#btn-cloud-save-queue').is_enabled()
    assert page.locator('#btn-cloud-save-queue').inner_text() == 'Queue'
    data['jobs'].insert(0, job)
    for route in held:
        route.fulfill(json=data)


def test_missing_settings_end_button_keeps_queue_controls_working(cloud_page):
    """Issue 345: an absent optional Settings button must not stop initialization."""
    page, data, calls, overrides, _ = cloud_page
    fragment = (ROOT/'frontend/vast.html').read_text().replace(
        '<button id="settings-end-rental" type="button" hidden>End rental</button>', '')
    overrides['/api/vast/fragment'] = (200, fragment, {'Content-Type': 'text/html'})
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    page.locator('#end-worker').click()
    page.wait_for_timeout(100)
    assert any(method == 'POST' and url.endswith('/queue/end') for method, url in calls)
    assert not errors


def test_manual_rent_uses_selected_specs_after_filter_edits(cloud_page):
    """Issue 350: stale search inputs cannot invalidate an explicitly chosen offer."""
    page, data, calls, overrides, held = cloud_page
    data['worker'] = None
    offer = dict(id=7, machine_id=77, gpu_name='RTX 5090', price_hour_usd=.35, vram_gb=32, ram_gb=64,
                 cpu_cores=16, tflops=100, disk_gb=80, verified=False, cuda_max_good=13, compute_cap=860,
                 duration_seconds=86400, location='Test')
    overrides['/api/vast/offers'] = (200, json.dumps({'offers': [offer]}), {'Content-Type': 'application/json'})
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('#find-offers').click()
    page.locator('tr[data-offer="7"]').click()
    page.locator('#gpu-model').fill('3080')
    page.locator('#min-vram').fill('64')
    page.locator('#disk').fill('100')
    page.locator('#max-price').fill('0.10')
    overrides['/api/vast/queue/start'] = 'hold'
    with page.expect_request('**/queue/start') as pending:
        page.locator('#rent-offer').click()
    request = pending.value.post_data_json
    assert request['offer_id'] == 7 and request['rent_only']
    assert request['preferences'] == dict(gpu_name='RTX 5090', max_price=.35, min_vram=32,
        min_ram=64, min_cpu=16, min_tflops=100, disk_gb=80, verified_only=False)
    held.pop().fulfill(json={})


def test_upload_retry_status_shows_wait_and_retained_data(cloud_page):
    """Transient upload failures are visibly waiting for retry, not completed errors."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0].update(status='uploading', upload_retry_at=4000000000,
        upload_progress={'stage':'reconnecting', 'total':1024, 'transferred_bytes':512},
        error='Upload connection interrupted; retrying in 60s')
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.locator('#phase').inner_text() == 'Waiting to retry upload'
    assert 'Upload retry in' in page.locator('#optlog-progress-label').inner_text()
    assert 'partial data retained' in page.locator('#optlog-progress-label').inner_text()


def test_known_host_badges_and_preference_reorder_offers(cloud_page):
    """Mark a proven host preferred and preserve its status across reloads."""
    page, data, calls, overrides, _ = cloud_page
    known = dict(machine_id=7, used=True, working=True, working_detected=True,
                 rentals=2, opt_runs=1, gpu_names=['RTX 5090'],
                 gpu_history=[dict(gpu_name='RTX 5090', rentals=2, opt_runs=1)], preferred=False)
    offers = [dict(id=i, machine_id=machine, gpu_name='RTX 5090', price_hour_usd=price,
                   cuda_max_good=13, compute_cap=860, duration_seconds=86400, location='Test')
              for i, machine, price in [(1, 8, .1), (2, 7, .3)]]
    offers.append(dict(offers[1], id=3, gpu_name='RTX 3060', price_hour_usd=.4))
    overrides['/api/vast/offers'] = (200, json.dumps(dict(offers=offers, hosts=[known])), {'Content-Type': 'application/json'})
    page.locator('#find-offers').click()
    row = page.locator('#offers-body tr[data-offer="2"]')
    row.wait_for()
    assert 'Rented 2× · 1 real opt run' in row.inner_text()
    assert row.locator('.offer-history-badge.rented').inner_text() == '✓ Rented before'
    assert row.locator('.offer-history-badge.opt-run').inner_text() == '✓ Real opt run'
    assert page.locator('#offers-body tr[data-offer="3"] .offer-history-badge').count() == 0
    assert page.locator('#offer-rental-history').count() == 0
    row.get_by_role('button', name='Details', exact=True).click()
    preferred = dict(known, preferred=True)
    overrides['/api/vast/host-preferences'] = (200, json.dumps(dict(hosts=[preferred])), {'Content-Type': 'application/json'})
    overrides['/api/vast/hosts'] = overrides['/api/vast/host-preferences']
    with page.expect_request('**/host-preferences') as pending:
        page.locator('#offers-body .offer-details').get_by_role('button', name='Prefer host', exact=True).click()
    assert pending.value.post_data_json == {'machine_id': 7, 'preferred': True}
    page.wait_for_function("document.querySelector('#offers-body tr[data-offer]')?.dataset.offer === '2'")
    assert 'Preferred' in page.locator('#offers-body tr[data-offer="2"]').inner_text()
    assert not any('/queue/start' in url for _, url in calls)
    page.reload()
    page.locator('[data-vast-view=hosts]').click()
    page.locator('#known-hosts-list').get_by_role('button', name='Remove preference').wait_for()
    assert 'Previously used · Working · Preferred' in page.locator('#known-hosts-list').inner_text()


def test_manual_working_mark_does_not_invent_usage(cloud_page):
    """A manual mark is visible independently of historical optimization evidence."""
    page, data, calls, overrides, _ = cloud_page
    profile = dict(machine_id=7, used=False, working=True, working_marked=True, working_detected=False, preferred=False, rentals=0)
    overrides['/api/vast/host-preferences'] = (200, json.dumps(dict(hosts=[profile])), {'Content-Type': 'application/json'})
    page.locator('[data-vast-view=hosts]').click()
    page.locator('#mark-machine-id').fill('7')
    with page.expect_request('**/host-preferences') as pending:
        page.locator('#mark-machine-form').get_by_role('button', name='Mark working', exact=True).click()
    assert pending.value.post_data_json == {'machine_id': 7, 'working': True}
    page.locator('#known-hosts-list').get_by_role('button', name='Clear working mark').wait_for()
    assert 'No recorded use · Working' in page.locator('#known-hosts-list').inner_text()
    overrides['/api/vast/offers'] = (200, json.dumps(dict(
        hosts=[profile], offers=[dict(id=2, machine_id=7, gpu_name='RTX 3060',
                                     price_hour_usd=.2, cuda_max_good=13, compute_cap=860, location='Test')])),
        {'Content-Type': 'application/json'})
    page.locator('[data-vast-view=offers]').click()
    page.locator('#find-offers').click()
    assert 'Manually marked working' in page.locator('#offers-body tr[data-offer="2"]').inner_text()
    assert page.locator('#offers-body tr[data-offer="2"] .offer-history-badge').count() == 0
    page.locator('[data-vast-view=hosts]').click()
    overrides['/api/vast/host-preferences'] = (200, json.dumps(dict(hosts=[])), {'Content-Type': 'application/json'})
    page.locator('#known-hosts-list').get_by_role('button', name='Clear working mark').click()
    page.wait_for_function("document.getElementById('known-hosts-list').textContent.includes('No identified')")


def test_late_host_history_does_not_erase_new_preference(cloud_page):
    """An earlier host-history request cannot replace a saved preference."""
    page, _, _, overrides, held = cloud_page
    overrides['/api/vast/hosts'] = 'hold'
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    profile = dict(machine_id=7, preferred=True)
    overrides['/api/vast/host-preferences'] = (200, json.dumps(dict(hosts=[profile])), {'Content-Type': 'application/json'})
    page.locator('[data-vast-view=hosts]').click()
    page.locator('#mark-machine-id').fill('7')
    page.locator('#mark-machine-form').get_by_role('button', name='Prefer host', exact=True).click()
    page.locator('#known-hosts-list').get_by_role('button', name='Remove preference').wait_for()
    assert held
    held.pop().fulfill(json={'hosts': []})
    page.wait_for_timeout(100)
    assert page.locator('#known-hosts-list').get_by_role('button', name='Remove preference').is_visible()


def test_block_rental_host_and_unblock_in_settings(cloud_page):
    """The log action persists a block without ending the active rental."""
    page, data, calls, overrides, _ = cloud_page
    identifier = 'b' * 32
    data['worker'].update(id=identifier)
    data['jobs'][0]['rental'].update(id=identifier, offer=dict(machine_id=7, location='Test'))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    data['queue']['blocked_machine_ids'] = [7]
    overrides['/api/vast/jobs/' + identifier + '/host-block'] = (
        200, json.dumps(dict(machine_id=7, blocked_machine_ids=[7])), {'Content-Type': 'application/json'})
    with page.expect_request('**/jobs/' + identifier + '/host-block') as pending:
        page.locator('#optlog-rental').get_by_role('button', name='Block host', exact=True).click()
    assert pending.value.post_data_json == {'blocked': True}
    page.locator('#optlog-rental').get_by_role('button', name='Unblock host', exact=True).wait_for()
    assert not any('/queue/end' in url or '/cleanup' in url for _, url in calls)
    page.locator('[data-vast-view=hosts]').click()
    data['queue']['blocked_machine_ids'] = []
    overrides['/api/vast/blocked-hosts'] = (200, json.dumps(dict(blocked_machine_ids=[])), {'Content-Type': 'application/json'})
    with page.expect_request('**/blocked-hosts') as pending:
        page.locator('#blocked-hosts-list').get_by_role('button', name='Unblock host').click()
    assert pending.value.post_data_json == {'machine_id': 7, 'blocked': False}
    page.wait_for_function("document.getElementById('blocked-hosts-list').textContent === 'No blocked hosts.'")


def test_host_toggle_semantic_context_and_generic_actions_are_safe(cloud_page):
    """Real host controls expose state while every generic/local activation refuses them."""
    page, data, calls, overrides, _ = cloud_page
    page.add_init_script('''
      window.cloudContexts={};
      window.PBGuiAI={registerPageContext: item => {cloudContexts[item.id]=item.getContext;}};
    ''')
    identifier = 'b' * 32
    data['jobs'][0]['lease_id'] = identifier
    data['jobs'][0]['rental'].update(id=identifier, offer=dict(machine_id=7))
    data['worker'].update(id=identifier, kind='worker', host_machine_id=7)
    data['queue'].update(blocked_machine_ids=[], host_block_revision=0)
    page.reload()
    page.wait_for_function('window.cloudContexts["vast-open-log"] && PBGuiVast.queueItems().length === 1')
    nav_source = (ROOT/'frontend/pbgui_nav.js').read_text().replace(
        'window.PBGuiAI.collectContext = collectAIContext;',
        'window.testLocalAction=executeLocalPageAction;window.testResolveControl=resolveAIControl;window.testResolveName=resolveAIControlByName;window.PBGuiAI.collectContext = collectAIContext;')
    page.add_script_tag(content=nav_source)
    page.evaluate('''() => {
      PBGuiAI.registerPageContext({id:'cloud',getContext:cloudContexts['vast-open-log']});
      PBGuiAI.registerPageContext({id:'budget',getContext:()=>({entities:Array.from({length:8},(_,i)=>({kind:'optimizer_config',name:'config'+i,version:'v8'}))})});
    }''')
    page.locator('[title="Open log"]').click()
    context = page.evaluate('PBGuiAI.collectContext()')
    assert context['current_cloud_job'] == dict(job_id='a'*32, lease_id=identifier, machine_id=7, blocked=False, host_block_revision=0)
    assert len(context['entities']) == 8
    control = next(item for item in context['controls'] if item.get('visible_text') == 'Block host')
    assert control['tooltip'] == 'Block host' and control['operations'] == [] and control['requires_proposal']
    assert page.evaluate("PBGuiAI.tryLocalCommand('klick block host').handled") is False
    for action, kind, name in [('activate', 'ui_control', control['id']), ('activate_by_label', 'ui_control_label', control['name'])]:
        result = page.evaluate('''args => {
          try {
            (args.kind==='ui_control' ? testResolveControl : testResolveName)(args.name,'activate').click();
            return false;
          } catch (_) {return true;}
        }''', dict(action=action, kind=kind, name=name))
        assert result
        assert page.evaluate('''args => {
          try {testLocalAction(args.action,{kind:args.kind,name:args.name});return false;}
          catch (_) {return true;}
        }''', dict(action=action, kind=kind, name=name))
    assert not any(method == 'POST' and '/host-block' in url for method, url in calls)
    # A human click still persists a single explicit decision.
    data['queue'].update(blocked_machine_ids=[7], host_block_revision=1)
    overrides['/api/vast/jobs/' + identifier + '/host-block'] = (200, json.dumps(dict(machine_id=7, blocked=True, blocked_machine_ids=[7], host_block_revision=1)), {'Content-Type':'application/json'})
    page.locator('#optlog-rental').get_by_role('button', name='Block host', exact=True).click()
    page.locator('#optlog-rental').get_by_role('button', name='Unblock host', exact=True).wait_for()
    changed = page.evaluate('PBGuiAI.collectContext()')
    assert changed['current_cloud_job']['blocked'] is True
    assert control['id'] not in [item['id'] for item in changed['controls']]
    saturated = page.evaluate('''() => {
      const shell=document.createElement('div');shell.id='test-control-budget';
      for(let i=0;i<2100;i++) {const b=document.createElement('button');b.title='A'.repeat(150)+i;b.textContent='Visible '+i;shell.append(b);}
      document.body.append(shell);
      for(let i=0;i<16;i++) PBGuiAI.registerPageAction({id:'test_'+i,entity_kind:'test',run(){}});
      const context=PBGuiAI.collectContext();shell.remove();return context;
    }''')
    assert saturated['current_cloud_job']['job_id'] == 'a'*32
    assert len(saturated['entities']) == 8 and len(saturated['actions']) == 16
    assert len(saturated['controls']) < 2048
    assert next(item for item in saturated['controls'] if item.get('visible_text') == 'Visible 0')['label'].startswith('A')
    page.evaluate('state.cloudLogId="' + identifier + '"')
    assert page.evaluate('PBGuiAI.collectContext().current_cloud_job.job_id') == identifier
    page.evaluate('PBGuiVast.closeLog()')
    assert 'current_cloud_job' not in page.evaluate('PBGuiAI.collectContext()')
    page.evaluate('state.cloudLogId="' + identifier + '"')
    overrides['/api/vast/jobs'] = (401, json.dumps({'detail':'Authentication required'}), {'Content-Type':'application/json'})
    page.evaluate("window.dispatchEvent(new CustomEvent('pbgui:ai-action-completed',{detail:{action:'vast_host_block'}}))")
    page.wait_for_function('!state.cloudLogId')
    assert 'current_cloud_job' not in page.evaluate('PBGuiAI.collectContext()')


def test_assistant_host_change_updates_open_log_and_preserves_draft(cloud_page):
    """An assistant result triggers an automatic local poll without resetting edits or log."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0]['rental'].update(id='b'*32, offer=dict(machine_id=7))
    page.reload()
    page.wait_for_function('PBGuiVast.queueItems().length === 1')
    page.locator('[data-vast-view=hosts]').click()
    page.locator('#block-machine-id').fill('12345')
    page.locator('[title="Open log"]').click()
    data['queue'].update(blocked_machine_ids=[7], host_block_revision=1)
    page.evaluate("window.dispatchEvent(new CustomEvent('pbgui:ai-action-completed',{detail:{action:'vast_host_block'}}))")
    page.locator('#optlog-rental').get_by_role('button', name='Unblock host', exact=True).wait_for()
    assert page.locator('#block-machine-id').input_value() == '12345'
    assert page.evaluate("state.cloudLogId === '"+'a'*32+"'")


def test_failed_host_write_is_visible_and_does_not_toggle_ui(cloud_page):
    """An API failure leaves the old Boolean and reports the error without retrying."""
    page, data, calls, overrides, _ = cloud_page
    identifier = 'b' * 32
    data['jobs'][0]['rental'].update(id=identifier, offer=dict(machine_id=7))
    page.reload()
    page.wait_for_function('PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    overrides['/api/vast/jobs/' + identifier + '/host-block'] = (409, json.dumps({'detail':'Host target changed'}), {'Content-Type':'application/json'})
    page.locator('#optlog-rental').get_by_role('button', name='Block host', exact=True).click()
    page.wait_for_function("document.getElementById('message').textContent === 'Host target changed'")
    assert page.locator('#optlog-rental').get_by_role('button', name='Block host', exact=True).is_enabled()
    assert len([url for method, url in calls if method == 'POST' and url.endswith('/host-block')]) == 1


def test_host_write_stays_successful_when_followup_display_fails(cloud_page):
    """A confirmed policy commit is retained and the later display failure is distinct."""
    page, data, _, overrides, _ = cloud_page
    identifier = 'b' * 32
    data['jobs'][0]['rental'].update(id=identifier, offer=dict(machine_id=7))
    page.reload()
    page.wait_for_function('PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    overrides['/api/vast/jobs/' + identifier + '/host-block'] = (200, json.dumps(dict(machine_id=7, blocked=True, blocked_machine_ids=[7], host_block_revision=1)), {'Content-Type':'application/json'})
    overrides['/api/vast/jobs'] = (503, json.dumps({'detail':'Display test unavailable'}), {'Content-Type':'application/json'})
    page.locator('#optlog-rental').get_by_role('button', name='Block host', exact=True).click()
    page.wait_for_function("document.getElementById('message').textContent.startsWith('Host policy saved. Display update unavailable:')")
    assert page.locator('#optlog-rental').get_by_role('button', name='Unblock host', exact=True).is_enabled()


def test_block_offer_removes_same_machine_offers(cloud_page):
    """One block excludes every displayed offer from that machine."""
    page, data, calls, overrides, _ = cloud_page
    offers = [dict(id=i, machine_id=machine, gpu_name='RTX 5090', price_hour_usd=.2,
                   duration_seconds=86400, cuda_max_good=13, compute_cap=860, location='Test')
              for i, machine in [(1, 7), (2, 7), (3, 8)]]
    overrides['/api/vast/offers'] = (200, json.dumps(dict(offers=offers)), {'Content-Type': 'application/json'})
    page.locator('#find-offers').click()
    page.locator('#offers-body tr[data-offer="3"]').wait_for()
    data['queue']['blocked_machine_ids'] = [7]
    overrides['/api/vast/blocked-hosts'] = (200, json.dumps(dict(blocked_machine_ids=[7])), {'Content-Type': 'application/json'})
    page.locator('#offers-body tr[data-offer="1"]').get_by_role('button', name='Block host').click()
    page.wait_for_function("document.querySelectorAll('#offers-body tr[data-offer]').length === 1")
    assert page.locator('#offers-body tr[data-offer="3"]').is_visible()
    page.wait_for_function("!document.querySelector('#offers-body [data-host-block]').disabled")
    page.reload()
    page.wait_for_function("document.getElementById('blocked-hosts-list')?.textContent.includes('Machine 7')")


def test_pending_offer_response_cannot_restore_blocked_host(cloud_page):
    """A preview started before blocking cannot overwrite the newer state."""
    page, data, _, overrides, held = cloud_page
    overrides['/api/vast/offers'] = 'hold'
    page.locator('#find-offers').click()
    page.wait_for_timeout(100)
    assert held
    data['queue']['blocked_machine_ids'] = [7]
    overrides['/api/vast/blocked-hosts'] = (200, json.dumps(dict(blocked_machine_ids=[7])), {'Content-Type': 'application/json'})
    page.locator('[data-vast-view=hosts]').click()
    page.locator('#block-machine-id').fill('7')
    page.locator('#block-machine-submit').click()
    page.wait_for_function("document.getElementById('blocked-hosts-list').textContent.includes('Machine 7')")
    held.pop().fulfill(json={'offers': [dict(id=1, machine_id=7, gpu_name='RTX 5090', price_hour_usd=.2,
                                           cuda_max_good=13, compute_cap=860, location='Test')]})
    page.wait_for_timeout(100)
    assert page.locator('#offers-body tr[data-offer]').count() == 0


@pytest.mark.parametrize('trigger', ['assistant', 'return'])
@pytest.mark.parametrize('selected', [1, 3])
def test_persisted_host_change_prunes_offers_and_preserves_valid_selection(cloud_page, trigger, selected):
    """Assistant/background policy changes remove all host offers without resetting valid edits."""
    page, data, _, overrides, _ = cloud_page
    offers = [dict(id=i, machine_id=machine, gpu_name='RTX 5090', price_hour_usd=.2,
                   duration_seconds=86400, cuda_max_good=13, compute_cap=860, location='Test')
              for i, machine in [(1, 7), (2, 7), (3, 8)]]
    overrides['/api/vast/offers'] = (200, json.dumps(dict(offers=offers)), {'Content-Type': 'application/json'})
    page.locator('#find-offers').click()
    page.locator(f'#offers-body tr[data-offer="{selected}"]').click()
    page.locator('#gpu-model').fill('test draft')
    page.evaluate("window.retainedOfferRow = document.querySelector('#offers-body tr[data-offer=\"3\"]')")
    data['queue'].update(blocked_machine_ids=[7], host_block_revision=1)
    if trigger == 'assistant':
        page.evaluate("window.dispatchEvent(new CustomEvent('pbgui:ai-action-completed',{detail:{action:'vast_host_block'}}))")
    else:
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function("document.querySelectorAll('#offers-body tr[data-offer]').length === 1")
    assert page.evaluate("retainedOfferRow === document.querySelector('#offers-body tr[data-offer=\"3\"]')")
    assert page.locator('#gpu-model').input_value() == 'test draft'
    if selected == 3:
        assert page.locator('#offers-body tr[data-offer="3"]').get_attribute('aria-selected') == 'true'
        assert 'RTX 5090' in page.locator('#selection').inner_text()
    else:
        assert 'selected machine is excluded' in page.locator('#selection').inner_text()
        assert page.locator('#rent-offer').is_disabled()
    # A newly returned offer ID from the excluded machine is filtered as well.
    page.locator('#find-offers').click()
    page.wait_for_function("!document.getElementById('find-offers').disabled")
    assert page.locator('#offers-body tr[data-offer]').count() == 1


@pytest.mark.parametrize('blocked', [True, False])
def test_assistant_block_invalidates_inflight_offer_response(cloud_page, blocked):
    """Invalidate previews only for changed policy; legacy defaults are equivalent."""
    page, data, _, overrides, held = cloud_page
    overrides['/api/vast/offers'] = 'hold'
    page.locator('#find-offers').click()
    page.wait_for_timeout(100)
    assert held
    data['queue'].update(blocked_machine_ids=[7] if blocked else [], host_block_revision=1 if blocked else 0)
    page.evaluate("window.dispatchEvent(new CustomEvent('pbgui:ai-action-completed',{detail:{action:'vast_host_block'}}))")
    if blocked:
        page.wait_for_function("document.getElementById('blocked-hosts-list').textContent.includes('Machine 7')")
    else:
        page.wait_for_timeout(100)
    held.pop().fulfill(json={'offers':[dict(id=99, machine_id=7, gpu_name='RTX 5090', price_hour_usd=.2,
                                         duration_seconds=86400, cuda_max_good=13, compute_cap=860, location='Test')]})
    page.wait_for_timeout(100)
    assert page.locator('#offers-body tr[data-offer]').count() == (0 if blocked else 1)
    assert page.locator('#find-offers').is_enabled()


@pytest.mark.parametrize('protocol', [2, 3])
def test_rental_edits_survive_poll_and_submit_entered_values(cloud_page, protocol):
    """Polling preserves unsaved amounts, minute steps and keyboard focus."""
    page, data, _, overrides, held = cloud_page
    lease = 'c'*32
    data['worker'].update(id=lease, deadline_protocol=protocol)
    data['jobs'][0].update(lease_id=lease)
    data['jobs'][0]['rental'].update(id=lease, deadline_protocol=protocol, deadline=2000000000, transfer_reserve_usd=.1)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    budget = page.get_by_role('spinbutton', name='Budget target in USD', exact=True)
    minutes = page.get_by_role('spinbutton', name='Deadline adjustment in minutes', exact=True)
    reserve = page.get_by_role('spinbutton', name='Transfer reserve in USD', exact=True)
    budget.fill('2')
    reserve.fill('0.2000')
    minutes.fill('1')
    page.clock.install()
    page.clock.run_for(10001)
    page.wait_for_timeout(200)
    assert budget.input_value() == '2'
    assert reserve.input_value() == '0.2000'
    assert minutes.input_value() == '1'
    assert minutes.evaluate('e => e === document.activeElement')
    overrides['/api/vast/queue/budget'] = 'hold'
    page.get_by_role('button', name='Save budget', exact=True).click()
    page.wait_for_timeout(100)
    assert json.loads(held[0].request.post_data)['budget_usd'] == 2
    held.pop().fulfill(json={'pending':True})
    page.wait_for_timeout(100)
    overrides['/api/vast/queue/deadline'] = 'hold'
    page.get_by_role('button', name='Extend deadline by entered minutes', exact=True).click()
    page.wait_for_timeout(100)
    assert json.loads(held[0].request.post_data)['minutes'] == 1
    held.pop().fulfill(json={'pending':True})
    page.wait_for_timeout(100)
    overrides['/api/vast/queue/transfer-reserve'] = 'hold'
    page.get_by_role('button', name='Save reserve', exact=True).click()
    page.wait_for_timeout(100)
    assert json.loads(held[0].request.post_data)['reserve_usd'] == .2
    held.pop().fulfill(json={'pending':True})


def test_manifest_bytes_control_image_progress_bar(cloud_page):
    """Image byte availability drives the bar independently of extraction readiness."""
    page, data, *_ = cloud_page
    data['jobs'][0].update(status='provisioning', image_progress={
        'total':27, 'downloaded':2, 'ready':1, 'total_bytes':4000000000,
        'completed_bytes':1000000000, 'download_percent':25})
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert '1.00 / 4.00 GB available (25.0%)' in page.locator('#optlog-progress-label').inner_text()
    assert page.locator('#optlog-progress-fill').evaluate('e => e.style.width') == '25%'
    assert not page.locator('#optlog-progress-fill').evaluate("e => e.classList.contains('is-indeterminate')")


@pytest.mark.parametrize('width', [700, 1200])
def test_rental_amounts_and_deadline_fit_separate_cards(cloud_page, width):
    """Real rental CSS keeps amount fields and deadline buttons inside their cards."""
    import re
    page, data, *_ = cloud_page
    data['jobs'][0]['rental'].update(deadline=2000000000, deadline_protocol=2,
                                   transfer_reserve_usd=.06530208333333)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    css = re.search(r'<style>(.*?)</style>', (ROOT/'frontend/v7_optimize.html').read_text(), re.S)[1]
    page.add_style_tag(content=css)
    page.set_viewport_size({'width': width, 'height': 900})
    page.locator('[title="Open log"]').click()
    page.locator('#optlog-rental').evaluate("e => {e.className='optlog-summary-grid'; e.style.width='100%';}")
    page.locator('#log-panel').evaluate("e => {e.style.cssText='display:block;position:static;width:100%;height:auto';}")
    assert page.locator('#optlog-rental .optlog-label').all_text_contents().count('Budget') == 1
    assert page.locator('#optlog-rental .optlog-label').all_text_contents().count('Deadline') == 1
    reserve = page.get_by_role('spinbutton', name='Transfer reserve in USD')
    assert reserve.input_value() == '0.0654'
    assert page.locator('#optlog-rental .optlog-rental-controls').evaluate_all('''elements => elements.every(e => {
      const card=e.closest('.optlog-card').getBoundingClientRect();
      return [...e.children].every(c => {const r=c.getBoundingClientRect(); return r.left>=card.left && r.right<=card.right;});
    })''')


@pytest.fixture
def cloud_page(request):
    """Run the production component with intercepted HTTP and no provider access."""
    browser_api = __import__('browser_driver')
    preferences = dict(gpu_name=None, max_price=.5, min_vram=12, min_ram=16,
                       min_cpu=4, min_power_watts=0, min_reliability_pct=0,
                       disk_gb=40, verified_only=True, hours=1, budget=1,
                       idle_seconds=300)
    job = dict(id='a'*32, config_name='test-run', status='failed', can_delete=True,
               runtime='pb9' if getattr(request, 'param', 'v8') == 'v9' else 'pb8',
               has_log=True, iterations=1000, exact_completed=120, workers=4,
               lease_id='lease-a', rental=dict(offer=dict(gpu_name='RTX 3090'), budget_usd=1))
    data = dict(jobs=[job], worker=dict(rental_state='active', gpu_name='RTX 3090',
                instance_id=123, status='running', price_hour_usd=.15, deadline=2000000000),
                queue=dict(paused=False), supervision_available=True)
    calls, overrides, held = [], {}, []
    html = '''<!doctype html><html><head><meta charset="utf-8"></head><body>
    <div id="vast-queue-host"></div><table><tbody id="rows"></tbody></table>
    <div id="log-panel" hidden><div id="vast-jobs-host"></div><div id="optlog-rental"></div>
    <div id="phase"></div><div id="activity"></div><div id="last-error"></div><div id="progress"></div>
    <div id="optlog-elapsed"></div><div id="optlog-pareto"></div><div id="optlog-cpu"></div>
    <button id="optlog-open-results"></button><button id="optlog-open-pareto-explorer"></button>
    <div id="optlog-progress-fill"></div><div id="optlog-progress-label"></div><div id="optlog-activity"></div>
    <div id="log-waiting"></div><div id="log-viewer-target"></div></div>
    <select id="opted-execution"><option value="local">Local</option><option value="vast">Vast</option></select>
    <div id="opted-vast-worker"></div><div id="opted-vast-validation" hidden></div>
    <button id="btn-cloud-save-queue">Queue</button><button id="btn-editor-save-queue">Save and queue</button>
    <button id="btn-editor-save">Save</button>
    <script>
    window.API_BASE='/api/optimize-v8'; window.WS_BASE=''; window.OPTIMIZE_VERSION='v8';
    window.state={editorLastConfig:{}};
    window.renderQueueMaybeDeferred=()=>{document.getElementById('rows').replaceChildren(...PBGuiVast.queueItems().map(PBGuiVast.queueRow));};
    window.openLogPanel=(id)=>{PBGuiVast.closeLog();state.cloudLogId=id;state.logFile=null;document.getElementById('log-panel').hidden=false;};
    window.renderOptimizeLogDashboard=(d)=>{
      window.lastCloudDashboard=d;
      document.getElementById('phase').textContent=d.phase;
      document.getElementById('activity').textContent=d.log.last_line;
      document.getElementById('last-error').textContent=d.log.last_error;
      document.getElementById('progress').textContent=d.progress.exact_evaluations+'/'+d.progress.target_exact_evaluations;
    };
    window.ensureLogViewer=()=>({open(){},setHost(){},setFile(file){document.getElementById('log-viewer-target').textContent=file;}});
    window.PBGuiDialogs={confirm:async()=>true};
    </script><script src="/app/js/optimize_editor_adapter.js"></script>
    <script src="/app/js/vast.js"></script></body></html>'''

    html = html.replace("'/api/optimize-v8'", "'/api/optimize-" + getattr(request, 'param', 'v8') + "'")
    html = html.replace("OPTIMIZE_VERSION='v8'", "OPTIMIZE_VERSION='" + getattr(request, 'param', 'v8') + "'")

    def route_request(route):
        """Supply mock state or hold individual responses for race tests."""
        request = route.request
        path = urlsplit(request.url).path
        calls.append((request.method, request.url))
        path = path.replace('/api/vast-v9/', '/api/vast/')
        if path in overrides:
            override = overrides[path]
            if override == 'hold':
                held.append(route)
                return
            status, body, headers = override
            route.fulfill(status=status, body=body, headers=headers)
            return
        if path == '/':
            route.fulfill(body=html, content_type='text/html')
            return
        if path in ['/app/js/vast.js', '/app/js/optimize_editor_adapter.js', '/api/vast/fragment']:
            filename = 'frontend/js/' + path.rsplit('/', 1)[1] if path.endswith('.js') else 'frontend/vast.html'
            route.fulfill(body=(ROOT/filename).read_text(), content_type='text/javascript' if path.endswith('.js') else 'text/html')
            return
        if path == '/api/vast/jobs' and request.method == 'GET':
            payload = data
        elif path == '/api/vast/gpu-preferences':
            if request.method == 'PATCH':
                preferences.update(request.post_data_json)
            payload = preferences
        elif path == '/api/vast/settings':
            payload = dict(configured=False)
        elif path == '/api/vast/validate-config':
            payload = dict(valid=True, errors=[], metrics=[], revision='test1234')
        elif path == '/api/vast/account':
            payload = dict(balance_usd=3, account_id=1)
        elif path.endswith('/charges'):
            payload = dict(billing=dict(amount_usd=.12))
        elif path == '/api/vast/calibration/status':
            payload = dict(rental_profile=dict(population_size=8192, batch_size=8192,
                max_dispatch_candidate_bars=1_000_000_000),
                queued_gpu_previews=dict(jobs=[], total_jobs=0, truncated=False),
                calibration_worker=False)
        elif path == '/api/vast/offers':
            payload = dict(offers=[dict(id=1, machine_id=7, gpu_name='RTX 3090', price_hour_usd=.15,
                 duration_seconds=86400, cuda_max_good=13, compute_cap=860, location='test', tflops=35.58)])
        else:
            payload = {}
        route.fulfill(json=payload)

    with browser_api.sync_browser() as p:
        browser = p.chromium.launch()
        context = browser.new_context()
        page = context.new_page()
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.route('**/*', route_request)
        page.goto('http://vast.test/')
        try:
            page.wait_for_function("window.PBGuiVast && PBGuiVast.queueItems().length === 1")
        except Exception as exc:
            raise AssertionError('Cloud component initialization failed: ' + repr(errors)) from exc
        yield page, data, calls, overrides, held
        context.close()
        browser.close()


@pytest.mark.parametrize('rental_state,stop,expected', [
    ('active', True, 'Ending rental'),
    ('destroy_pending', False, 'Deletion pending'),
])
def test_rental_termination_overrides_stale_reserved_status(cloud_page, rental_state, stop, expected):
    """Reload keeps pending termination and provider errors visible until verified deletion."""
    page, data, _, _, _ = cloud_page
    page.add_init_script("""document.addEventListener('DOMContentLoaded',()=>{
      const box=document.createElement('div');box.id='queue-rental';
      box.innerHTML='<span id="queue-rental-status"></span><div id="queue-worker-cards"></div>';
      document.body.prepend(box);
    });""")
    worker = dict(id='b' * 32, rental_state=rental_state, status='reserved',
                  gpu_name='RTX 3060', instance_id=123, stop_requested=stop,
                  cleanup_requested=False, awaiting_queue_start=True,
                  cleanup_error='Vast API rate limit; automatic retry is waiting')
    data.update(workers=[worker], worker=worker)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    card = page.locator('.queue-gpu-card')
    assert card.locator('.queue-gpu-phase').inner_text() == expected
    assert 'Waiting for a queued job' not in card.inner_text()
    assert 'No active optimizer' not in card.inner_text()
    assert 'Vast API rate limit' in card.inner_text()
    assert card.get_by_role('button', name='Start queue', exact=True).count() == 0
    assert card.get_by_role('button', name='Retry cleanup', exact=True).is_enabled()
    worker['rental_state'] = 'deletion_verified'
    data['workers'] = []
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    assert page.locator('.queue-gpu-card').count() == 0


def test_worker_action_lock_survives_rerender_and_failure(cloud_page):
    """Worker actions stay mutually exclusive across polling and recover after failure."""
    page, data, calls, overrides, held = cloud_page
    page.locator('[title="Open log"]').click()
    overrides['/api/vast/queue/end'] = 'hold'
    page.locator('#end-worker').click()
    page.wait_for_function("document.getElementById('end-worker').textContent === 'Ending rental…'")
    page.evaluate("document.getElementById('end-worker').click(); document.getElementById('pause-worker').click(); PBGuiVast.openEditor({})")
    assert page.locator('#end-worker').is_disabled()
    assert page.locator('#recover-worker').is_disabled()
    assert len([x for x in calls if '/queue/end' in x[1]]) == 1
    assert not any('/queue/pause' in x[1] for x in calls)
    held.pop().fulfill(status=503, body='<html>upstream failure</html>')
    page.wait_for_function("!document.getElementById('end-worker').disabled")
    assert 'HTTP 503' in page.locator('#queue-message').inner_text()
    assert page.locator('#end-worker').inner_text() == 'End rental'


def test_validation_retry_preserves_save_and_keeps_queue_action_responsive(cloud_page):
    """Retry validates the current draft while queue clicks remain responsive and revalidate."""
    page, _, _, overrides, held = cloud_page
    overrides['/api/vast/validate-config'] = (502, '<html>bad gateway</html>', {})
    page.select_option('#opted-execution', 'vast')
    page.evaluate('PBGuiVast.updateEditor()')
    retry = page.get_by_role('button', name='Retry validation')
    retry.wait_for()
    assert page.locator('#btn-editor-save').is_enabled()
    assert page.locator('#btn-editor-save-queue').is_enabled()
    assert 'HTTP 502' in page.locator('#opted-vast-validation').inner_text()
    overrides['/api/vast/validate-config'] = 'hold'
    retry.click()
    page.wait_for_function("document.getElementById('opted-vast-validation').getAttribute('aria-busy') === 'true'")
    page.wait_for_timeout(400)
    page.select_option('#opted-execution', 'local')
    page.evaluate('PBGuiVast.updateEditor()')
    held.pop().fulfill(status=503, json={'detail':'old failure'})
    assert page.locator('#btn-editor-save-queue').is_enabled()
    assert page.locator('#opted-vast-validation').is_hidden()
    del overrides['/api/vast/validate-config']
    page.select_option('#opted-execution', 'vast')
    page.evaluate('PBGuiVast.updateEditor()')
    page.wait_for_function("!document.getElementById('btn-editor-save-queue').disabled")


@pytest.mark.parametrize('status', [401, 403])
def test_provider_auth_failure_does_not_dispose_pb_gui(cloud_page, status):
    """A rejected provider credential is recoverable; expired PBGui sessions fail closed."""
    page, _, calls, overrides, _ = cloud_page
    overrides['/api/vast/account'] = (status, json.dumps({'detail':'Vast key rejected'}), {'X-PBGui-Error-Source':'vast'})
    page.locator('[data-vast-view=account]').click()
    page.locator('#refresh-balance').click()
    page.wait_for_function("document.getElementById('message').textContent.includes('Vast key rejected')")
    assert page.locator('#refresh-balance').is_enabled()
    del overrides['/api/vast/account']
    page.locator('[data-vast-view=account]').click()
    page.locator('#refresh-balance').click()
    page.wait_for_function("document.getElementById('balance').textContent === '$3.00'")
    overrides['/api/vast/account'] = (status, json.dumps({'detail':'Authentication required'}), {})
    page.locator('#api-key').fill('unsaved-test-key')
    page.locator('[data-vast-view=account]').click()
    page.locator('#refresh-balance').click()
    page.wait_for_function("document.getElementById('message').textContent.includes('PBGui session expired')")
    assert page.locator('#api-key').input_value() == ''
    assert page.locator('#refresh-balance').is_disabled()


def test_offer_feedback_null_model_and_filter_refresh(cloud_page):
    """Empty model stays empty; selecting and changing the filter have visible effects."""
    page, _, calls, _, _ = cloud_page
    assert page.locator('#gpu-model').input_value() == ''
    page.locator('#show-incompatible').check()
    page.locator('#offers-body tr[data-offer]').wait_for()
    assert any('include_incompatible=true' in x[1] for x in calls)
    assert not any('gpu_name=null' in x[1] for x in calls)
    page.locator('#offers-body tr[data-offer]').click()
    assert page.locator('#selection').is_visible()
    assert 'not reserved' in page.locator('#selection').inner_text()


def test_delete_and_requeue_locks_survive_row_replacement(cloud_page):
    """Only one confirmation or mutation may run for a row, even after redraw."""
    page, data, calls, overrides, held = cloud_page
    path = '/api/vast/jobs/' + 'a'*32
    page.evaluate('window.confirmations=0; PBGuiDialogs.confirm=()=>{confirmations++;return new Promise(resolve=>window.confirmDelete=resolve)}; void 0')
    page.locator('[title="Delete queue item"]').click()
    page.evaluate('renderQueueMaybeDeferred()')
    assert page.locator('[title="Delete queue item"]').is_disabled()
    assert page.locator('[title="Requeue"]').is_disabled()
    assert page.evaluate('confirmations') == 1
    assert not any(method == 'POST' and url.endswith('/jobs/delete') for method, url in calls)
    page.evaluate('confirmDelete(false)')
    page.wait_for_function("!document.querySelector('[title=\"Requeue\"]').disabled")
    overrides[path + '/requeue'] = 'hold'
    page.locator('[title="Requeue"]').click()
    page.evaluate('renderQueueMaybeDeferred()')
    assert page.locator('#rows .badge').inner_text() == 'Preparing…'
    assert page.locator('[title="Requeue"]').is_disabled()
    assert page.locator('[title="Delete queue item"]').is_disabled()
    held.pop().fulfill(status=500, json={'detail':'Prepare failed'})
    page.wait_for_function("!document.querySelector('[title=\"Requeue\"]').disabled")
    overrides['/api/vast/jobs/delete'] = 'hold'
    page.locator('[title="Delete queue item"]').click()
    page.evaluate('confirmDelete(true)')
    page.wait_for_timeout(50)
    page.evaluate('renderQueueMaybeDeferred()')
    assert page.locator('[title="Delete queue item"]').is_disabled()
    assert len([x for x in calls if x[0] == 'POST' and x[1].endswith('/jobs/delete')]) == 1
    data['jobs'].clear()
    held.pop().fulfill(json={'deleted':True})
    page.wait_for_function('PBGuiVast.queueItems().length === 0')


def test_integrated_dashboard_job_switch_and_billing_failure(cloud_page):
    """Terminal job details retain their own state and last successful billing sample."""
    page, data, _, overrides, held = cloud_page
    job = data['jobs'][0]
    job['error'] = 'Example worker error'
    # Refresh via the real poll loop.
    page.clock.install()
    page.clock.run_for(10001)
    page.wait_for_function("PBGuiVast.queueItems()[0].cloudJob.error === 'Example worker error'")
    page.locator('[title="Open log"]').click()
    assert page.locator('#cloud-job-details').is_visible()
    assert page.locator('#activity').inner_text() == 'Job failed'
    assert page.locator('#progress').inner_text() == '120/1000'
    assert page.locator('#last-error').inner_text() == 'Example worker error'
    assert 'vast_' + job['id'] + '.log' in page.locator('#log-viewer-target').inner_text()
    page.wait_for_function("document.getElementById('optlog-rental').textContent.includes('$0.1200')")
    path = '/api/vast/jobs/' + job['id'] + '/charges'
    overrides[path] = (503, 'gateway unavailable', {})
    page.evaluate('window.oldNow=Date.now; Date.now=()=>oldNow()+310000')
    page.locator('[title="Open log"]').click()
    page.wait_for_function("document.getElementById('optlog-rental').textContent.includes('(last retrieved)')")
    assert '$0.1200' in page.locator('#optlog-rental').inner_text()
    job2 = dict(job, id='b'*32, lease_id='lease-b', exact_completed=50, has_log=False, has_provider_log=True)
    data['jobs'].append(job2)
    overrides['/api/vast/jobs/' + job2['id'] + '/charges'] = (403, json.dumps({'detail':'Billing permission missing'}), {'X-PBGui-Error-Source':'vast'})
    page.clock.run_for(10001)
    page.locator('#rows tr').nth(1).locator('[title="Open log"]').click()
    page.wait_for_function("document.getElementById('optlog-rental').textContent.includes('Unavailable')")
    assert '$0.1200' not in page.locator('#optlog-rental').inner_text()
    assert page.locator('#progress').inner_text() == '50/1000'
    assert job2['id'] + '_provider.log' in page.locator('#log-viewer-target').inner_text()
    assert page.locator('#cloud-job-details').is_visible()
    for legacy_id in ['job-select', 'job-state', 'worker-state', 'job-log', 'close-job-log', 'vast-log']:
        assert page.locator('#' + legacy_id).count() == 0
    page.evaluate('PBGuiVast.closeLog(); PBGuiVast.openEditor({})')
    assert page.locator('#cloud-job-details').is_hidden()
    data['supervision_available'] = False
    data['jobs'][0]['status'] = 'ready'
    page.clock.run_for(10001)
    page.locator('#settings-supervision-status').wait_for(state='visible')
    assert page.locator('#settings-supervision-status').is_visible()
    assert 'systemd' in page.locator('#settings-supervision-status').inner_text()
    assert page.locator('[title="Start"]').is_disabled()


def test_malformed_success_response_remains_retryable(cloud_page):
    """A 200 HTML response is not treated as successful account data or a logout."""
    page, _, _, overrides, _ = cloud_page
    overrides['/api/vast/account'] = (200, '<html>unexpected login page</html>', {})
    page.locator('[data-vast-view=account]').click()
    page.locator('#refresh-balance').click()
    page.wait_for_function("document.getElementById('message').textContent.includes('Invalid response from PBGui')")
    assert page.locator('#refresh-balance').is_enabled()
    assert '<html>' not in page.locator('#message').inner_text()
    del overrides['/api/vast/account']
    page.locator('[data-vast-view=account]').click()
    page.locator('#refresh-balance').click()
    page.wait_for_function("document.getElementById('balance').textContent === '$3.00'")


def test_rent_now_and_queue_release_use_selected_offer(cloud_page):
    """Rent immediately posts the exact offer, then Queue shows and releases the lease."""
    page, data, calls, overrides, held = cloud_page
    page.add_init_script("""document.addEventListener('DOMContentLoaded',()=>{
      const box=document.createElement('div');box.id='queue-rental';
      box.innerHTML='<span id="queue-rental-status"></span><div id="queue-worker-cards"></div>';
      document.body.prepend(box);
    });""")
    data['worker'] = None
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('#find-offers').click()
    page.locator('tr[data-offer="1"]').click()
    overrides['/api/vast/queue/start'] = 'hold'
    page.locator('#rent-offer').click()
    page.wait_for_function("document.querySelector('#rent-offer').textContent==='Renting…'")
    page.wait_for_timeout(50)
    assert len(held) == 1
    payload = held[0].request.post_data_json
    assert payload['rent_only'] is True
    assert payload['offer_id'] == 1
    assert payload['preferences']['max_price'] == .15
    assert page.locator('#rent-offer').is_disabled()
    lease_id = 'd' * 32
    data['worker'] = dict(id=lease_id, rental_state='active', gpu_name='RTX 3090', instance_id=123,
                          status='reserved', price_hour_usd=.15, deadline=2000000000, awaiting_queue_start=True)
    data['queue']['paused'] = True
    held.pop().fulfill(json=data['worker'])
    page.wait_for_function("document.querySelector('#queue-rental-status').textContent.includes('1 / 1 rentals')")
    assert page.locator('#rent-offer').is_disabled()
    assert 'instance 123' in page.locator('#queue-worker-cards').inner_text()
    page.get_by_role('button', name='End rental').click()
    page.wait_for_timeout(100)
    assert any(method == 'POST' and url.endswith('/queue/workers/' + lease_id + '/end') for method, url in calls)


def test_rent_failure_is_visible_beside_button(cloud_page):
    """A rejected rental stays visible in Settings and permits another selection."""
    page, data, calls, overrides, held = cloud_page
    data['worker'] = None
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('#find-offers').click()
    page.locator('tr[data-offer="1"]').click()
    reason = 'The selected GPU is no longer available.'
    overrides['/api/vast/queue/start'] = (409, json.dumps({'detail': reason}), {})
    page.locator('#rent-offer').click()
    page.wait_for_function("document.querySelector('#rent-message').textContent.includes('no longer available')")
    assert page.locator('#rent-message').is_visible()
    assert page.locator('#rent-message').inner_text() == reason
    assert not page.locator('#rent-offer').is_disabled()


def test_offer_tflops_in_list_and_details(cloud_page):
    """Provider compute capacity is readable in the GPU row and expanded details."""
    page, *_ = cloud_page
    page.locator('#find-offers').click()
    row = page.locator('tr[data-offer="1"]')
    assert '35.6 TFLOPS' in row.inner_text()
    row.get_by_role('button', name='Details').click()
    assert '35.58 TFLOPS' in page.locator('.offer-details').inner_text()


def test_preparing_queue_row_shows_input_progress(cloud_page):
    """Local cloud snapshot progress is visible before a rental can start."""
    page, data, _, _, _ = cloud_page
    job = data['jobs'][0]
    job.update(status='preparing', input_progress=dict(
        stage='copying', bytes_completed=25_000_000, bytes_total=100_000_000,
        files_completed=12, files_total=48))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    row = page.locator('tr[data-cloud-id="' + job['id'] + '"]')
    progress = row.get_by_role('progressbar', name='Preparing cloud input data', exact=True)
    assert progress.get_attribute('aria-valuenow') == '25'
    assert '25.0 / 100.0 MB · 25% · 12 / 48 files' in row.inner_text()


def test_preparing_queue_row_shows_compression_rate_and_eta(cloud_page):
    """Archive compression reports useful progress instead of a static completed file count."""
    page, data, _, _, _ = cloud_page
    job = data['jobs'][0]
    job.update(status='preparing', input_progress=dict(
        stage='compressing', bytes_completed=40_000_000, bytes_total=100_000_000,
        bytes_per_second=2_000_000, eta_seconds=30,
        files_completed=20, files_total=50))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    row = page.locator('tr[data-cloud-id="' + job['id'] + '"]')
    assert row.get_by_role('progressbar', name='Preparing cloud input data', exact=True).get_attribute('aria-valuenow') == '40'
    assert 'Compressing input archive · 40.0 / 100.0 MB · 40% · 2.0 MB/s · ~30s remaining · 20 / 50 files' in row.inner_text()


@pytest.mark.parametrize('phase', ['preparing', 'ready', 'provisioning', 'uploading', 'running', 'collecting', 'completed', 'failed'])
def test_cloud_log_reopen_and_reload_phase_matrix(cloud_page, phase):
    """Opening/reopening after reload keeps log source and durable progress for every phase."""
    page, data, _, _, _ = cloud_page
    job = data['jobs'][0]
    job.update(status=phase, has_log=phase in {'running', 'collecting', 'completed', 'failed'},
               has_provider_log=phase in {'provisioning', 'uploading'}, lease_id='c'*32,
               upload_progress=dict(stage='sending', bytes=50_000_000, total=100_000_000))
    data['worker'].update(id='c'*32, has_provider_log=True)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    for _ in range(2):
        page.locator('[title="Open log"]').click()
        expected = ('vast_' + job['id'] + '.log' if job['has_log'] else
                    'vast_' + (job['id'] if job['has_provider_log'] else 'c'*32) + '_provider.log')
        assert expected in page.locator('#log-viewer-target').inner_text()
        if phase == 'uploading':
            assert '50.0 / 100.0 MB verified (50.0%)' in page.locator('#optlog-progress-label').inner_text()
        page.evaluate('PBGuiVast.closeLog()')


def test_cloud_provider_log_switches_to_optimizer_without_reopening(cloud_page):
    """Polling replaces the startup log once the optimizer log becomes available."""
    page, data, _, _, _ = cloud_page
    job = data['jobs'][0]
    job.update(status='uploading', has_log=False, has_provider_log=True,
               upload_progress=dict(stage='checking_cache'))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert '_provider.log' in page.locator('#log-viewer-target').inner_text()
    assert page.locator('#optlog-progress-label').inner_text() == 'Checking cached input data'
    job.update(status='running', has_log=True)
    page.clock.install()
    page.clock.run_for(10001)
    page.wait_for_function("state.logFile === 'optimizes_v8/vast_' + 'a'.repeat(32) + '.log'")


def test_old_job_does_not_borrow_unrelated_rental_log(cloud_page):
    """A terminal job without logs must not display the currently rented GPU's log."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0].update(status='failed', has_log=False, has_provider_log=False, lease_id='old-lease')
    data['worker'].update(id='c'*32, has_provider_log=True)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.locator('#log-viewer-target').inner_text() == ''
    assert 'See Last error' in page.locator('#log-waiting').inner_text()


@pytest.mark.parametrize('stage,speed,expected', [
    ('sending', 1_000_000, 'Measured remaining: ~50 s'),
    ('sending', 0, 'Host-rate remaining (theoretical): ~2 s'),
    ('reconnecting', 1_000_000, None),
    ('verifying', 1_000_000, None),
    ('packing', 1_000_000, None),
])
def test_upload_remaining_time(cloud_page, stage, speed, expected):
    """Estimate actual transfer from throughput and label network fallback honestly."""
    page, data, _, _, _ = cloud_page
    job = data['jobs'][0]
    job.update(status='uploading', upload_progress=dict(stage=stage, bytes=50_000_000,
               total=100_000_000, bytes_per_second=speed))
    job['rental']['offer']['inet_down_mbps'] = 275
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    text = page.locator('#optlog-progress-label').inner_text()
    if expected:
        assert expected in text
        assert 'Host: 275 Mbps' in text
        assert 'Host-rate remaining (theoretical): ~2 s' in text
        if speed:
            assert 'Upload: 8.0 Mbps' in text
            assert '2.9% reached' in text
        assert 'MB/s' not in text
    else:
        assert 'Measured remaining' not in text
        assert 'Host-rate remaining' not in text


@pytest.mark.parametrize('protocol', [2, 3])
def test_deadline_controls_wait_for_worker_confirmation(cloud_page, protocol):
    """Deadline buttons stay locked until the durable worker acknowledgement arrives."""
    page, data, calls, overrides, held = cloud_page
    lease = 'c'*32
    data['worker'].update(id=lease, deadline_protocol=protocol)
    data['jobs'][0].update(lease_id=lease)
    data['jobs'][0]['rental'].update(id=lease, deadline_protocol=protocol, deadline=2_000_000_000)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    minutes = page.get_by_role('spinbutton', name='Deadline adjustment in minutes', exact=True)
    assert minutes.input_value() == '60'
    step = 2880 if protocol == 3 else 75
    minutes.fill(str(step))
    assert minutes.evaluate('e => e.checkValidity()')
    button = page.get_by_role('button', name='Extend deadline by entered minutes', exact=True)
    assert button.is_enabled()
    overrides['/api/vast/queue/deadline'] = 'hold'
    button.click()
    assert button.is_disabled()
    page.wait_for_timeout(50)
    assert sum('/queue/deadline' in url for _, url in calls) == 1
    assert json.loads(held[0].request.post_data)['minutes'] == step
    data['jobs'][0]['rental']['deadline_pending'] = True
    held.pop().fulfill(json={'pending':True})
    page.wait_for_timeout(100)
    assert button.is_disabled()
    assert 'Awaiting worker confirmation' in page.locator('#optlog-rental').inner_text()
    data['jobs'][0]['rental'].update(deadline_pending=False, deadline=2_000_001_800)
    page.clock.install()
    page.clock.run_for(10001)
    page.wait_for_function("!document.querySelector('[title=\"Extend deadline by entered minutes\"]').disabled")


def test_unavailable_deadline_explained_only_on_click(cloud_page):
    """Unavailable controls explain a click without submitting an ineffective change."""
    page, data, calls, _, _ = cloud_page
    data['worker'].update(id='c'*32)
    data['jobs'][0]['rental'].update(id='c'*32, deadline_protocol=0)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    controls = page.get_by_role('button', name='Requires an updated worker deadline guard', exact=True)
    assert controls.count() == 2
    assert 'Worker is not ready' not in page.locator('#optlog-rental').inner_text()
    controls.nth(1).click()
    assert 'Worker is not ready' in page.locator('#queue-message').inner_text()
    assert not any('/queue/deadline' in url for _, url in calls)


def test_cache_check_counter_survives_log_reopen(cloud_page):
    """File progress is separate from transfer bytes and restored on reopening."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0].update(status='uploading', upload_progress=dict(
        stage='checking_cache', files_checked=1024, files_total=2048,
        bytes=90, total=100))
    for _ in range(2):
        page.reload()
        page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
        page.locator('[title="Open log"]').click()
        label = page.locator('#optlog-progress-label').inner_text()
        assert '1,024 / 2,048 files checked (50.0%)' in label
        assert 'MB' not in label and 'remaining' not in label
        assert page.locator('#optlog-progress-fill').evaluate('(el) => el.style.width') == '50%'


def test_rsync_progress_survives_log_reopen(cloud_page):
    """Rsync bytes remain visible without being mislabeled as checksum verified."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0].update(status='uploading', upload_progress=dict(
        transport='rsync', stage='sending', bytes=0, transferred_bytes=50_000_000,
        total=100_000_000, bytes_per_second=1_000_000))
    for _ in range(2):
        page.reload()
        page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
        page.locator('[title="Open log"]').click()
        label = page.locator('#optlog-progress-label').inner_text()
        assert '50.0 / 100.0 MB transferred (50.0%)' in label
        assert 'verified' not in label
        assert 'Upload: 8.0 Mbps' in label
        assert page.locator('#optlog-progress-fill').evaluate('(el) => el.style.width') == '50%'


def test_image_preparation_shows_source_and_fetch_age(cloud_page):
    """A zero-layer snapshot is a timed preparation phase, not a false byte percentage."""
    page, data, _, _, _ = cloud_page
    now = page.evaluate('Date.now() / 1000')
    data['jobs'][0].update(status='provisioning', has_provider_log=True,
        dispatch_at=now-180, provider_log_fetched_at=now-20,
        image_progress=dict(total=27, ready=0, downloaded=0, percent=0))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    text = page.locator('#optlog-progress-label').inner_text()
    assert 'Downloading worker image · 3m ' in text
    assert 'Host log (Extra Debug Logs)' in text
    assert 'Fetched 0m ' in text and '%' not in text
    assert page.locator('#optlog-progress-fill').evaluate('(el) => el.classList.contains("is-indeterminate")')
    page.evaluate('PBGuiVast.closeLog()')
    assert not page.locator('#optlog-progress-fill').evaluate('(el) => el.classList.contains("is-indeterminate")')


def test_requeue_acknowledges_click_before_poll_or_redraw(cloud_page):
    """Immediate feedback must not depend on the table's deferred polling render."""
    page, data, calls, overrides, held = cloud_page
    path = '/api/vast/jobs/' + 'a'*32 + '/requeue'
    overrides[path] = 'hold'
    page.evaluate('window.renderQueueMaybeDeferred=()=>{}')
    page.locator('[title="Requeue"]').click()
    assert page.locator('#rows .badge').inner_text() == 'Preparing…'
    assert page.locator('[title="Requeue"]').is_disabled()
    assert page.locator('[title="Delete queue item"]').is_disabled()
    page.locator('[title="Requeue"]').evaluate('(el)=>{el.click();el.click()}')
    assert sum(url.endswith('/requeue') for method, url in calls) == 1
    page.wait_for_timeout(50)
    held.pop().fulfill(status=500, json={'detail':'Preparation failed'})
    page.wait_for_function("!document.querySelector('[title=\"Requeue\"]').disabled")
    assert page.locator('#rows .badge').inner_text() != 'Preparing…'


def test_direct_file_sync_progress_survives_reopen(cloud_page):
    """Direct synchronization identifies cache comparison without claiming network bytes."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0].update(status='uploading', upload_progress=dict(
        transport='rsync', mode='files', stage='sending', bytes=0,
        transferred_bytes=50_000_000, total=100_000_000, bytes_per_second=1_000_000))
    for _ in range(2):
        page.reload()
        page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
        page.locator('[title="Open log"]').click()
        label = page.locator('#optlog-progress-label').inner_text()
        assert 'Checking and synchronizing GPU input cache' in label
        assert '50.0 / 100.0 MB compared' in label
        assert 'Rsync:' not in label
        assert 'files checked' not in label and 'verified' not in label
        assert 'logical data compared, not network traffic' in page.locator('#optlog-progress-label').get_attribute('data-tip')


def test_direct_sync_completion_reports_reuse_and_actual_network_bytes(cloud_page):
    """A warm GPU cache reports reused data separately from bytes actually sent."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0].update(status='uploading', upload_progress=dict(
        transport='rsync', mode='files', stage='synchronized', bytes=0,
        transferred_bytes=2_446_300_000, total=2_446_300_000,
        network_bytes=3_200_000, reused_bytes=2_446_300_000))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.locator('#phase').inner_text() == 'Cached input ready'
    assert page.locator('#optlog-progress-label').inner_text() == (
        'Cached input ready · 2446.3 MB reused · 3.2 MB sent')


def test_host_management_uses_existing_optimizer_sidebar(cloud_page):
    """Five cloud areas share the sidebar; rental controls stay with their content."""
    page, _, _, _, _ = cloud_page
    source = (ROOT/'frontend/v7_optimize.html').read_text()
    sidebar = source[source.index('  <div id="sidebar">'):source.index('  <div id="main-content">')]
    page.add_init_script("document.addEventListener('DOMContentLoaded', () => {"
        "const template = document.createElement('template'); template.innerHTML = " + json.dumps(sidebar) + ";"
        "document.body.prepend(template.content);"
        "document.getElementById('ctx-settings').style.display = '';"
        "});")
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.add_style_tag(content=(ROOT/'frontend/css/sidebar.css').read_text())
    page.add_style_tag(content=(ROOT/'frontend/css/vast.css').read_text())
    page.add_script_tag(content=(ROOT/'frontend/js/sidebar_resize.js').read_text())
    page.evaluate('PBGuiSidebarResize.init()')
    nav = page.locator('#sidebar #vast-settings-nav')
    assert nav.locator('[data-vast-view]').count() == 5
    assert page.locator('#sidebar #rent-offer').count() == 0
    assert page.locator('#settings-end-rental').count() == 0
    nav.get_by_role('button', name='Hosts', exact=True).click()
    assert page.locator('#vast-known-hosts').is_visible()
    assert page.locator('#vast-blocked-hosts').is_visible()
    assert page.locator('#vast-offers').is_hidden()
    assert page.locator('#vast-setup').is_hidden()
    page.locator('#host-status-filter').select_option('blocked')
    assert page.locator('#vast-blocked-hosts').is_visible()
    assert page.locator('#vast-known-hosts').is_hidden()
    nav.get_by_role('button', name='GPU & Offers', exact=True).click()
    assert page.locator('#vast-offers').is_visible()
    assert page.locator('#vast-blocked-hosts').is_hidden()
    assert page.locator('#sidebar-resize').get_attribute('data-sidebar-resize-bound') == 'true'


@pytest.mark.parametrize('status,age,available', [('running', 15, True), ('running', 18000, False), ('completed', 120, True)])
def test_optimizer_statistics_rates_cost_and_sample_age(cloud_page, status, age, available):
    """Keep the last valid interval visible with its age, including on running jobs."""
    import time
    from datetime import datetime, timezone
    from backend.vast.vast_throughput import parse_throughput
    page, data, _, _, _ = cloud_page
    sampled_at=time.time()-age
    lines=[]
    for offset,proxy,exact in [(-60,6000,60),(0,12000,120)]:
        stamp=datetime.fromtimestamp(sampled_at+offset,timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        lines.append(f'{stamp} INFO GPU optimizer progress | gen=2 phase=generation_complete | evolution_proxy_completed_run={proxy} seed_proxy=0 seed_exact=0 evolution_exact={exact}/10000000 evolution_pending=64\n')
    data['jobs'][0].update(status=status, throughput=parse_throughput(''.join(lines).encode()))
    data['jobs'][0]['rental']['offer']['price_hour_usd'] = .5
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.locator('#cloud-proxy-rate').inner_text() == '6,000'
    assert page.locator('#cloud-exact-rate').inner_text() == '60'
    assert page.locator('#cloud-cost-efficiency').inner_text() == '7,200'
    assert page.locator('#cloud-proxy-exact').inner_text() == '100'
    assert '12,000' in page.locator('#cloud-proxy-total').inner_text()
    note = page.locator('#cloud-throughput-sample').inner_text()
    assert '60s' in note
    assert ('Last recorded interval' if status == 'completed' else 'Latest measured interval' if available else 'Last measured interval') in note


def test_missing_statistics_never_uses_estimated_gpu_population(cloud_page):
    """A legacy population-based progress estimate must not create measured throughput."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0].update(status='running', gpu_candidates=999999, exact_completed=100)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.locator('#cloud-proxy-rate').inner_text() == '—'
    assert page.locator('#cloud-exact-rate').inner_text() == '—'
    assert page.locator('#cloud-cost-efficiency').inner_text() == '—'
    assert 'Waiting' in page.locator('#cloud-throughput-sample').inner_text()


@pytest.mark.parametrize('cloud_page', ['v9'], indirect=True)
def test_native_initial_preparation_shows_pending_work(cloud_page):
    """A large native seed cohort shows preparation work before verified results exist."""
    import time
    from datetime import datetime, timezone
    from backend.vast.vast_throughput import parse_throughput
    page, data, _, _, _ = cloud_page
    stamp = datetime.fromtimestamp(time.time(), timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    data['jobs'][0].update(status='running', runtime='pb9', exact_completed=0,
        throughput=parse_throughput((stamp + ' INFO GPU optimizer progress | gen=0 phase=seeds | completed=0 screened=0 pending=620\n').encode()))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.evaluate('window.lastCloudDashboard.phase') == 'Preparing initial candidates'
    assert page.evaluate('window.lastCloudDashboard.progress.pending_candidates') == 620
    assert page.evaluate('window.lastCloudDashboard.progress.exact_evaluations') == 0
    data['jobs'][0].update(exact_completed=7000,
        throughput=parse_throughput((stamp + ' INFO GPU optimizer progress | gen=0 phase=seeds | completed=7000 screened=0 pending=1192\n').encode()),
        convergence_config={'convergence_enabled': True, 'convergence_min_exact': 512, 'convergence_patience': 512},
        convergence={'phase': 'initializing', 'checked_exact': 7000,
            'reason': 'Waiting for the initial candidate cohort to finish'})
    poll_cloud(page)
    page.wait_for_function('window.lastCloudDashboard.progress.exact_evaluations === 7000')
    assert page.evaluate('window.lastCloudDashboard.phase') == 'Preparing initial candidates'
    assert page.evaluate('window.lastCloudDashboard.progress.pending_candidates') == 1192
    assert page.locator('#convergence-progress').inner_text() == 'Waiting for initial cohort'
    assert page.locator('#job-results').text_content() == 'Open optimizer results'
    data['jobs'][0].update(exact_completed=8192,
        throughput=parse_throughput((stamp + ' INFO GPU optimizer progress | gen=2 phase=generation | completed=8192 screened=0 pending=0\n').encode()),
        convergence={'phase': 'tracking', 'checked_exact': 8192,
            'last_improvement_exact': 8192, 'stalled_exact': 0})
    poll_cloud(page)
    page.wait_for_function('window.lastCloudDashboard.progress.exact_evaluations === 8192')
    assert page.evaluate('window.lastCloudDashboard.phase') == 'running'
    assert page.locator('#convergence-progress').inner_text() == '0 / 512 completed candidates'


@pytest.mark.parametrize('cloud_page', ['v9'], indirect=True)
def test_native_sizing_summary_shows_resolved_values_over_authored_auto(cloud_page):
    """The real rental card distinguishes fallback from measured or manual policy."""
    page, data, _, _, _ = cloud_page
    page.add_init_script("""document.addEventListener('DOMContentLoaded',()=>{
      const box=document.createElement('div');box.id='queue-rental';
      box.innerHTML='<span id="queue-rental-status"></span><div id="queue-worker-cards"></div>';
      document.body.prepend(box);
    });""")
    worker=dict(id='b'*32,rental_state='active',status='running',gpu_name='RTX 3060',instance_id=123,
                active_job='a'*32)
    data.update(workers=[worker],worker=worker)
    data['jobs'][0].update(runtime='pb9',status='running',lease_id='b'*32,gpu_tuning={
        'runtime':'pb9','applied_by':'native_auto','population_size':256,'cpu_workers':21,
        'automatic':{'population_size':256},'preserved':{'batch_size':None,'tuning_mode':'conservative'},
        'sizing_reason':'Bounded fallback; native Auto batch.'})
    page.reload()
    page.wait_for_function("document.querySelector('.queue-gpu-tuning')?.textContent.includes('population 256')")
    text=page.locator('.queue-gpu-tuning').inner_text()
    assert 'Auto sizing (fallback)' in text
    assert 'batch Auto (native)' in text
    assert '21 CPU workers' in text
    assert 'exact workers' not in text
    assert page.locator('.queue-gpu-tuning').get_attribute('title') == 'Bounded fallback; native Auto batch.'


@pytest.mark.parametrize('cloud_page', ['v9'], indirect=True)
def test_native_pb9_statistics_show_real_candidate_units(cloud_page):
    """Actual Vast log controls render native rates without PB8 proxy/CPU labels."""
    import time
    from datetime import datetime, timezone
    from backend.vast.vast_throughput import parse_throughput
    page, data, _, _, _ = cloud_page
    lines = []
    for seconds, completed, screened in [(-60, 128, 10), (0, 256, 30)]:
        stamp = datetime.fromtimestamp(time.time() + seconds, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        lines.append(f'{stamp} INFO GPU optimizer progress | gen=4 phase=generation | completed={completed} screened={screened} pending=999\n')
    data['jobs'][0].update(status='running', runtime='pb9', exact_completed=256, gpu_candidates=256,
        throughput=parse_throughput(''.join(lines).encode()),
        convergence_config={'convergence_enabled': True, 'convergence_min_exact': 512,
                            'convergence_patience':512, 'convergence_tolerance_pct':.2},
        convergence={'phase':'tracking', 'checked_exact':256, 'last_improvement_exact':128, 'stalled_exact':128})
    data['jobs'][0]['rental']['offer']['price_hour_usd'] = .5
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.locator('#cloud-exact-label').inner_text() == 'Completed / min'
    assert page.locator('#cloud-proxy-label').inner_text() == 'Screened / min'
    assert page.locator('#cloud-exact-rate').inner_text() == '128'
    assert page.locator('#cloud-proxy-rate').inner_text() == '20'
    assert page.locator('#cloud-exact-total').inner_text() == '256 completed candidates'
    assert page.locator('#cloud-cost-efficiency').inner_text() == '15,360'
    assert 'prefilter' in page.locator('#cloud-exact-label').get_attribute('data-tip')
    progress = page.evaluate('window.lastCloudDashboard.progress')
    assert progress['exact_evaluations'] == 256
    assert progress['counter_kind'] == 'pb9_candidates'
    assert page.locator('#cloud-exact-queue').is_hidden()
    assert '128 completed candidates' in page.locator('#convergence-since').inner_text()
    # Automatic observations must update the open view without resetting it.
    data['jobs'][0]['throughput']['exact_per_minute'] = 64
    page.wait_for_function("document.getElementById('cloud-exact-rate').textContent === '64'")


def performance_rows():
    """Build two comparable synthetic runs, containing an untrusted display string."""
    rows = []
    for index, character in enumerate('ab'):
        rows.append(dict(id=character*32, config_name='<img src=x onerror=alert(1)>', status='completed',
            fingerprint='f'*64, created_at=1000, workers=4, cpu_allocation_resolved=True,
            workload=dict(fingerprint='f'*64, coin_count=2, coins=['BTC','ETH'], exchanges=['bybit'],
                scenario_count=3, exported_candles=123456, revision='test', parameter_count=8),
            hardware=dict(gpu_name='GPU '+character, machine_id=index+1, price_hour_usd=.5),
            summary=dict(proxy_per_minute=600*(index+1), exact_per_minute=60, covered_seconds=60, samples=2),
            series=dict(counter=[dict(sampled_at=1000, proxy_total=100, exact_total=10),
                                 dict(sampled_at=1060, proxy_total=700, exact_total=70)], telemetry=[])))
    return rows


@pytest.mark.parametrize('cloud_page', ['v8', 'v9'], indirect=True)
def test_performance_sidebar_selection_and_comparison(cloud_page):
    """Use the real history script, compare safe table selections and render local SVG charts."""
    page, _, calls, overrides, _ = cloud_page
    page.add_init_script(script=(ROOT/'frontend/js/vast_performance.js').read_text())
    rows = performance_rows()
    native = page.evaluate('window.OPTIMIZE_VERSION') == 'v9'
    for row in rows:
        row['workload']['runtime'] = 'pb9' if native else 'pb8'
    overrides['/api/vast/performance'] = (200, json.dumps(dict(runs=rows,total=2)), {'Content-Type':'application/json'})
    overrides['/api/vast/performance/compare'] = (200, json.dumps(dict(runs=rows)), {'Content-Type':'application/json'})
    errors = []; page.on('pageerror', lambda error: errors.append(str(error)))
    page.reload()
    page.get_by_role('button', name='Performance History', exact=True).click()
    page.locator('#performance-rows tr[data-run]').first.wait_for()
    assert page.locator('#vast-offers').is_hidden()
    assert page.locator('#performance-rows img').count() == 0
    page.locator('#performance-rows tr[data-run]').nth(0).click()
    page.locator('#performance-rows tr[data-run]').nth(1).focus()
    page.keyboard.press('Space')
    assert page.locator('#performance-rows tr.selected').count() == 2
    with page.expect_request('**/performance/compare') as pending:
        page.locator('#performance-compare').click()
    assert pending.value.post_data_json == {'ids':['a'*32,'b'*32], 'mode':'hardware'}
    page.locator('#performance-proxy-chart svg').wait_for()
    assert page.locator('#performance-exact-chart svg').is_visible()
    assert ('Completed candidates / minute' if native else 'Exact evaluations / minute') in page.locator('#performance-exact-chart').inner_text()
    legend = page.locator('#performance-proxy-chart .performance-legend button').first
    legend.click()
    assert legend.get_attribute('aria-pressed') == 'false'
    legend.click()
    assert legend.get_attribute('aria-pressed') == 'true'
    assert page.locator('#performance-details img').count() == 0
    assert not any('/queue/start' in path for _, path in calls)
    page.locator('#performance-back').click()
    assert page.locator('#performance-browser').is_visible()
    page.evaluate('PBGuiVast.hideSettings(); PBGuiVast.showSettings()')
    page.locator('#performance-rows tr[data-run]').first.wait_for()
    assert not errors


def test_performance_mismatched_workloads_disable_comparison(cloud_page):
    """The UI explains incompatible selections before contacting the comparison endpoint."""
    page, _, _, overrides, _ = cloud_page
    page.add_init_script(script=(ROOT/'frontend/js/vast_performance.js').read_text())
    rows = performance_rows(); rows[1]['fingerprint'] = '0'*64
    overrides['/api/vast/performance'] = (200, json.dumps(dict(runs=rows,total=2)), {'Content-Type':'application/json'})
    page.reload(); page.get_by_role('button', name='Performance History', exact=True).click()
    page.locator('#performance-rows tr[data-run]').nth(0).click()
    page.locator('#performance-rows tr[data-run]').nth(1).click()
    assert page.locator('#performance-compare').is_disabled()
    assert 'identical' in page.locator('#performance-selection').inner_text()
    page.locator('#performance-clear').click()
    page.wait_for_function("document.querySelectorAll('#performance-rows tr.selected').length === 0")
    assert page.locator('#performance-rows tr.selected').count() == 0


def test_late_performance_response_cannot_revive_hidden_view(cloud_page):
    """A navigation generation protects against stale history responses."""
    page, _, _, overrides, held = cloud_page
    page.add_init_script(script=(ROOT/'frontend/js/vast_performance.js').read_text())
    overrides['/api/vast/performance'] = 'hold'
    page.reload(); page.get_by_role('button', name='Performance History', exact=True).click()
    page.wait_for_timeout(50)
    page.locator('[data-vast-view=hosts]').click()
    assert held
    held.pop().fulfill(json={'runs':performance_rows(),'total':2})
    page.wait_for_timeout(50)
    assert page.locator('#vast-performance').is_hidden()
    assert page.locator('#performance-rows tr[data-run]').count() == 0


def test_cloud_validation_names_scenarios_and_displays_field_paths_safely(cloud_page):
    """Show actionable validation text without interpreting untrusted scenario labels."""
    page, _, _, overrides, _ = cloud_page
    label = '<img src=x onerror=alert(1)>'
    message = f'Scenario 2 {label!r}: unknown fields: custom_data_path. Use the supported scenario fields.'
    overrides['/api/vast/validate-config'] = (200, json.dumps(dict(valid=False, revision='test1234', metrics=[],
        errors=[dict(path='backtest.scenarios.1', message=message, suggestions=[])])), {'Content-Type': 'application/json'})
    page.select_option('#opted-execution', 'vast')
    page.evaluate('PBGuiVast.updateEditor()')
    page.get_by_text('Field: backtest.scenarios.1', exact=True).wait_for()
    box = page.locator('#opted-vast-validation')
    assert message in box.inner_text()
    assert 'Cloud configuration needs attention (1)' in box.inner_text()
    assert box.locator('img').count() == 0
    assert page.locator('#btn-editor-save-queue').is_enabled()
    assert page.locator('#btn-editor-save').is_enabled()


def test_auto_gpu_sizing_never_prompts_for_missing_fields(cloud_page):
    """Empty automatic fields remain valid during editing and queueing."""
    page, _, _, _, _ = cloud_page
    page.evaluate("""() => {
        const box = document.getElementById('opted-vast-validation');
        for (const id of ['opted-gpu-population-size', 'opted-gpu-batch-size',
                          'opted-gpu-max-dispatch-bars']) {
            const input = document.createElement('input');
            input.id = id;
            box.before(input);
        }
    }""")
    config = {'pbgui': {'execution': 'vast'}, 'optimize': {'backend': 'gpu', 'gpu': {
        'auto_lean_parallelism': True, 'population_size': None,
        'batch_size': None, 'max_dispatch_candidate_bars': None}}}
    box = page.locator('#opted-vast-validation')
    assert page.evaluate('async config => PBGuiVast.validateConfig(config)', config) is True
    assert box.is_hidden()
    assert page.evaluate('async config => PBGuiVast.validateConfig(config, {forQueue: true})', config) is True
    assert box.is_hidden()
    assert page.locator('.cloud-invalid').count() == 0
    assert page.locator('.cloud-required').count() == 0


@pytest.mark.parametrize('minutes', [1, 7, 60])
def test_legacy_rental_submits_arbitrary_deadline_steps(cloud_page, minutes):
    """Legacy guards use the same minute input and explicit adjustment endpoint."""
    page, data, _, overrides, held = cloud_page
    lease = 'c'*32
    data['worker'].update(id=lease, deadline_protocol=1)
    data['jobs'][0].update(lease_id=lease)
    data['jobs'][0]['rental'].update(id=lease, deadline_protocol=1, deadline=2000000000)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    field = page.get_by_role('spinbutton', name='Deadline adjustment in minutes', exact=True)
    assert field.input_value() == '60'
    field.fill(str(minutes))
    overrides['/api/vast/queue/deadline'] = 'hold'
    page.get_by_role('button', name='Extend deadline by entered minutes', exact=True).click()
    page.wait_for_timeout(100)
    assert json.loads(held[0].request.post_data)['minutes'] == minutes
    held.pop().fulfill(json={'pending': True})


def test_metadata_submission_progress_is_not_reported_as_received(cloud_page):
    """Show local SSH submission separately from receiver-confirmed candle data."""
    page, data, _, _, _ = cloud_page
    data['jobs'][0].update(status='uploading', upload_progress=dict(
        transport='rsync', mode='files', stage='preparing_worker',
        metadata_submitted=500_000, metadata_total=1_000_000))
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    label = page.locator('#optlog-progress-label').inner_text()
    assert '0.50 / 1.00 MB submitted to SSH' in label
    assert 'waiting for worker acknowledgement' in label
    assert page.locator('#optlog-progress-fill').evaluate('(el) => el.style.width') == '50%'
    assert 'not confirmation of remote receipt' in page.locator('#optlog-progress-label').get_attribute('data-tip')

    # A reconnect can resend metadata while the worker already has input files.
    data['jobs'][0]['upload_progress'].update(transferred_bytes=75_000_000, total=100_000_000)
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert 'Input progress 75.0 / 100.0 MB' in page.locator('#optlog-progress-label').inner_text()
    assert page.locator('#optlog-progress-fill').evaluate('(el) => el.style.width') == '75%'



def test_collect_keeps_stop_available_and_recovers_after_failure(cloud_page):
    """Collect has its own lock while Stop retains its normal confirmation flow."""
    page, data, calls, overrides, held = cloud_page
    job = data['jobs'][0]
    job.update(status='running', uploaded=True, collect_available=True)
    page.reload()
    page.locator('[title="Open log"]').click()
    endpoint = '/api/vast/jobs/' + job['id'] + '/collect'
    overrides[endpoint] = 'hold'
    page.locator('#collect-job').click()
    page.wait_for_function("document.getElementById('collect-job').textContent==='Collecting Pareto…'")
    assert page.locator('#collect-job').is_disabled()
    assert page.locator('#stop-job').is_enabled()
    assert page.locator('[title="Stop"]').is_enabled()
    page.locator('#collect-job').evaluate("node=>node.dispatchEvent(new MouseEvent('click'))")
    assert sum(method == 'POST' and url.endswith('/collect') for method, url in calls) == 1
    held.pop().fulfill(status=409, json={'detail': 'No Pareto results are ready yet'})
    page.wait_for_function("!document.getElementById('collect-job').disabled")
    assert page.locator('#queue-message').inner_text() == 'No Pareto results are ready yet'
    assert not any(method == 'POST' and url.endswith('/stop') for method, url in calls)


def test_collect_updates_results_without_reselecting_abandoned_context(cloud_page):
    """A response updates inventory but cannot put success text into another log."""
    page, data, calls, overrides, held = cloud_page
    job = data['jobs'][0]
    job.update(status='running', uploaded=True, collect_available=True)
    data['jobs'].append(dict(job, id='b'*32, config_name='second-test'))
    page.reload()
    page.locator('[title="Open log"]').first.click()
    endpoint = '/api/vast/jobs/' + job['id'] + '/collect'
    overrides[endpoint] = 'hold'
    page.locator('#collect-job').click()
    page.locator('[title="Open log"]').nth(1).click()
    page.evaluate('window.resultsUpdates=0;window.refreshLiveResultsDuringRun=async()=>{resultsUpdates++}')
    job.update(result_path='/test/result', result_partial=True, last_backup_at=123)
    held.pop().fulfill(json={})
    page.wait_for_function('window.resultsUpdates===2')
    assert page.evaluate('state.cloudLogId') == 'b'*32
    assert 'Pareto results collected' not in page.locator('#queue-message').inner_text()


@pytest.mark.parametrize('panel', ['results', 'paretos'])
def test_collect_forces_publication_refresh_after_early_backup_poll(cloud_page, panel):
    """A poll before import cannot consume the only refresh of the published front."""
    page, data, calls, overrides, held = cloud_page
    job = data['jobs'][0]
    job.update(status='running', uploaded=True, collect_available=True,
               result_path='/test/existing-result', result_partial=True, last_backup_at=1)
    page.reload()
    page.locator('[title="Open log"]').click()
    source = (ROOT / 'frontend/v7_optimize.html').read_text()
    updater = source[source.index('async function refreshLiveResultsDuringRun(force)'):source.index('function scheduleOptimizeLiveResults()')]
    page.evaluate('''window.publishedFront='old candidate';window.reads=0;
      state.queue=[];state.panel=''' + json.dumps(panel) + ''';
      window.hasActiveOptimizeRuns=()=>false;window.handleError=e=>{throw e};
      const output=document.createElement('div');output.id='test-front';document.body.append(output);
      const selection=document.createElement('input');selection.id='test-selection';selection.value='candidate-a';document.body.append(selection);
      window.refreshCurrentPanel=async()=>{reads++;document.getElementById('test-front').textContent=publishedFront};''')
    page.evaluate('(() => {' + updater + ';window.refreshLiveResultsDuringRun=refreshLiveResultsDuringRun;})()')
    overrides['/api/vast/jobs/' + job['id'] + '/collect'] = 'hold'
    page.locator('#collect-job').click()
    job['last_backup_at'] = 2
    poll_cloud(page)
    page.wait_for_function("reads===1 && document.getElementById('test-front').textContent==='old candidate'")
    assert page.locator('#stop-job').is_enabled()
    page.evaluate("publishedFront='new published candidate'")
    held.pop().fulfill(json={})
    page.wait_for_function("reads===2 && document.getElementById('test-front').textContent==='new published candidate'")
    assert page.evaluate('state.panel') == panel
    assert page.evaluate('state.cloudLogId') == job['id']
    assert page.locator('#test-selection').input_value() == 'candidate-a'
    assert page.locator('#stop-job').is_enabled()
    assert not any(method == 'POST' and url.endswith('/stop') for method, url in calls)


@pytest.mark.parametrize('panel', ['results', 'paretos'])
def test_collect_hidden_completion_refreshes_selected_panel_on_return(cloud_page, panel):
    """Real Collect and page return callbacks reload a retained selection without active local runs."""
    page, data, calls, overrides, held = cloud_page
    job = data['jobs'][0]
    job.update(status='running', uploaded=True, collect_available=True,
               result_path='/test/existing-result', result_partial=True, last_backup_at=1)
    page.reload()
    page.locator('[title="Open log"]').click()
    source = (ROOT / 'frontend/v7_optimize.html').read_text()
    functions = '\n'.join([
        source[source.index('async function loadResults()'):source.index('function selectedOptimizeResultStorageKey()')],
        source[source.index('function restoreSelectedOptimizeResultWhenReady()'):source.index('function removeResultsFromState(')],
        source[source.index('async function refreshOptimizePageData()'):source.index('async function loadParetos(')],
        source[source.index('async function loadParetos('):source.index('async function deleteConfig(')],
        source[source.index('async function refreshCurrentPanel()'):source.index('function attachEventHandlers()')],
        source[source.index('function attachEventHandlers()'):source.index("  el('btn-new-config').addEventListener")] + '}'])
    page.evaluate('''window.testVisibility='visible';
      Object.defineProperty(document,'visibilityState',{configurable:true,get:()=>testVisibility});
      Object.defineProperty(document,'hidden',{configurable:true,get:()=>testVisibility!=='visible'});
      Object.assign(state,{panel:''' + json.dumps(panel) + ''',queue:[],initialLoadPending:false,
        selectedResultPath:'/test/existing-result',selectedResultName:'retained selection',
        selectedParetos:new Set(['candidate-a']),paretoLoadSeq:0,resultsLoadSeq:0,
        paretoMetricColumnsLoaded:true,paretoMetricColumns:[],paretoStatistic:'mean',
        paretoScenario:'Aggregated',paretos:[{name:'old candidate'}]});
      window.resultReads=0;window.paretoReads=0;window.publishedFront='old candidate';window.returnErrors=[];
      window.handleError=e=>returnErrors.push(String(e));
      window.el=id=>document.getElementById(id);
      window.loadSettings=window.loadConfigs=window.loadQueue=async()=>{};
      window.renderResults=()=>{};window.restoreParetoSelection=()=>{};window.applyParetoMeta=()=>{};
      window.normalizeParetoStatistic=value=>value;window.scheduleOptimizeConfigs=()=>{};
      window.optimizeEditorAdapter={resultsPath:'/test/results',paretosPath:()=>'/test/paretos'};
      window.apiFetch=async path=>{if(path==='/test/results'){resultReads++;return {results:[{path:state.selectedResultPath,name:publishedFront}]};}
        if(path==='/test/paretos'){paretoReads++;return {paretos:[{name:publishedFront}],meta:{}};}
        throw Error('Unexpected test request '+path);};
      const output=document.createElement('div');output.id='test-front';document.body.append(output);
      const draft=document.createElement('input');draft.id='test-draft';draft.value='unsaved draft';document.body.append(draft);
      const filter=document.createElement('input');filter.id='test-filter';filter.value='candidate';document.body.append(filter);
      const scroll=document.createElement('div');scroll.id='test-scroll';scroll.style.cssText='height:20px;overflow:auto';
      const content=document.createElement('div');content.style.height='500px';scroll.append(content);document.body.append(scroll);scroll.scrollTop=77;
      window.renderParetos=()=>{document.getElementById('test-front').textContent=state.paretos[0]?.name||'';};''')
    page.evaluate('(() => {' + functions + ';window.refreshLiveResultsDuringRun=refreshLiveResultsDuringRun;attachEventHandlers();})()')
    endpoint = '/api/vast/jobs/' + job['id'] + '/collect'
    overrides[endpoint] = 'hold'
    page.locator('#collect-job').click()
    page.wait_for_function("document.getElementById('collect-job').textContent==='Collecting Pareto…'")
    assert page.locator('#stop-job').is_enabled()
    page.evaluate("testVisibility='hidden';document.dispatchEvent(new Event('visibilitychange'))")
    page.evaluate("publishedFront='new published candidate'")
    job['last_backup_at'] = 2
    held.pop().fulfill(json={})
    page.wait_for_function("document.getElementById('collect-job').textContent==='Collect Pareto'")
    assert page.evaluate('resultReads===0 && paretoReads===0')
    assert page.evaluate('state.livePanelRefreshPending === true')
    page.evaluate("testVisibility='visible';document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function("!state.returnRefreshInFlight && !state.livePanelRefreshInFlight && (state.panel==='paretos' ? paretoReads>0 : resultReads>0)")
    assert page.evaluate("state.panel") == panel
    assert page.evaluate("state.selectedResultPath") == '/test/existing-result'
    assert page.evaluate("state.selectedResultName") == 'retained selection'
    assert page.evaluate("state.selectedParetos.has('candidate-a')")
    assert page.evaluate('state.queue.length') == 0
    if panel == 'paretos':
        assert page.locator('#test-front').inner_text() == 'new published candidate'
    else:
        assert page.evaluate('state.results[0].name') == 'new published candidate'
    assert page.locator('#test-draft').input_value() == 'unsaved draft'
    assert page.locator('#test-filter').input_value() == 'candidate'
    assert page.locator('#test-scroll').evaluate('node=>node.scrollTop') == 77
    assert page.evaluate('state.cloudLogId') == job['id']
    assert page.locator('#stop-job').is_enabled()
    assert page.evaluate('returnErrors') == []
    assert sum(method == 'POST' and url.endswith('/collect') for method, url in calls) == 1
    assert not any(method == 'POST' and url.endswith('/stop') for method, url in calls)


def test_collect_unavailable_reason_is_visible_in_log_context(cloud_page):
    """Old supervisors explain their disabled Collect action without an attempted POST."""
    page, data, calls, _, _ = cloud_page
    reason = 'Restart the Vast run supervisor to enable safe Pareto collection'
    job = data['jobs'][0]
    job.update(status='running', uploaded=True, collect_available=False, collect_unavailable_reason=reason)
    data['jobs'].append(dict(job, id='b'*32, collect_available=True, collect_unavailable_reason=''))
    page.reload()
    page.locator('[title="Open log"]').first.click()
    assert page.locator('#collect-job').is_disabled()
    assert page.locator('#collect-unavailable-reason').is_visible()
    assert page.locator('#collect-unavailable-reason').inner_text() == reason
    assert page.locator('#collect-job').get_attribute('aria-describedby') == 'collect-unavailable-reason'
    page.locator('[title="Open log"]').nth(1).click()
    assert page.locator('#collect-job').is_enabled()
    assert not page.locator('#collect-unavailable-reason').is_visible()
    assert not any(method == 'POST' for method, _ in calls)



@pytest.mark.parametrize('completion_visibility', ['visible', 'hidden'])
def test_forced_result_refresh_is_replayed_after_inflight_request(completion_visibility):
    """The production inline updater remembers publication arriving during a read."""
    browser_api = __import__('browser_driver')
    source = (ROOT / 'frontend/v7_optimize.html').read_text()
    function = source[source.index('async function refreshLiveResultsDuringRun(force)'):source.index('function scheduleOptimizeLiveResults()')]
    with browser_api.sync_browser() as runner:
        browser = runner.chromium.launch()
        page = browser.new_page()
        page.goto('about:blank')
        page.evaluate("""window.state={panel:'results'};window.reads=0;
          window.testVisibility='visible';
          Object.defineProperty(document,'visibilityState',{get:()=>testVisibility});
          window.hasActiveOptimizeRuns=()=>false;window.handleError=e=>{throw e};
          window.refreshCurrentPanel=()=>{reads++;return reads===1?new Promise(resolve=>window.finishRead=resolve):Promise.resolve()};""")
        page.evaluate('(() => {' + function + ';window.refreshLiveResultsDuringRun=refreshLiveResultsDuringRun;})()')
        page.evaluate('refreshLiveResultsDuringRun(true); refreshLiveResultsDuringRun(true);')
        assert page.evaluate('reads') == 1
        page.evaluate('testVisibility=' + json.dumps(completion_visibility))
        page.evaluate('finishRead()')
        if completion_visibility == 'hidden':
            page.wait_for_function('!state.livePanelRefreshInFlight')
            assert page.evaluate('reads===1 && state.livePanelRefreshPending')
            page.evaluate("testVisibility='visible';refreshLiveResultsDuringRun();")
        page.wait_for_function('reads===2 && !state.livePanelRefreshInFlight')
        browser.close()


@pytest.mark.parametrize('cloud_page', ['v8', 'v9'], indirect=True)
@pytest.mark.parametrize('edited,first_fails', [(False, False), (True, False), (True, True)])
def test_editor_validation_coalesces_drafts_and_queue_uses_current_payload(cloud_page, edited, first_fails):
    """A delayed background check cannot flood helpers or reject the latest queue click."""
    page, _, calls, overrides, held = cloud_page
    page.wait_for_function("document.getElementById('opted-vast-validation').getAttribute('aria-busy') === 'false'")
    baseline = len([url for method, url in calls if method == 'POST' and '/validate-config' in url])
    overrides['/api/vast/validate-config'] = 'hold'
    overrides['/api/vast/jobs/prepare'] = (200, json.dumps(dict(
        id='c'*32, config_name='edited-cloud', status='queued')), {})
    with page.expect_request('**/validate-config'):
        page.evaluate("""() => {
        window.validationConfig={optimize:{backend:'gpu',iters:20000000},pbgui:{execution:'vast'},twe:2};
        window.validationChecks=[PBGuiVast.validateConfig(validationConfig)];
        document.getElementById('btn-editor-save-queue').onclick=async()=>{
            try {
                if(await PBGuiVast.validateConfig(validationConfig,{forQueue:true})){
                    await PBGuiVast.queue('edited-cloud',validationConfig);
                    window.queueResult='queued';
                } else window.queueResult='invalid';
            } catch(error){window.queueResult=error.message;}
        };
    }""")
    assert len(held) == 1
    if edited:
        page.evaluate("""() => {
            for(let twe=3;twe<=8;twe++){
                validationConfig={...validationConfig,twe};
                validationChecks.push(PBGuiVast.validateConfig(validationConfig));
            }
        }""")
    page.locator('#btn-editor-save-queue').click()
    assert len(held) == 1
    assert not any(method == 'POST' and '/jobs/prepare' in url for method, url in calls)
    def finish_first():
        """Release the held response; the real component selects the next draft."""
        held[0].fulfill(status=503 if first_fails else 200, json=(
            dict(detail='PB9 inspection capacity is busy') if first_fails else dict(valid=True,errors=[],metrics=[])))

    if edited:
        with page.expect_request('**/validate-config'):
            finish_first()
        assert len(held) == 2
        assert held[1].request.post_data_json['config']['twe'] == 8
        held[1].fulfill(json=dict(valid=True,errors=[],metrics=[]))
    else:
        finish_first()
    page.wait_for_function("window.queueResult === 'queued'")
    assert page.evaluate('Promise.all(validationChecks).then(values=>values.length)') == (7 if edited else 1)
    validation_calls = [url for method, url in calls if method == 'POST' and '/validate-config' in url]
    assert len(validation_calls) == (2 if edited else 1) + baseline
    assert len([url for method, url in calls if method == 'POST' and '/jobs/prepare' in url]) == 1


@pytest.mark.parametrize('cloud_page', ['v9'], indirect=True)
def test_pb9_run_average_and_replay(cloud_page):
    """Render native averages, rental efficiency and a separate, live replay."""
    from datetime import datetime, timezone
    from backend.vast.vast_throughput import parse_throughput
    page, data, _, _, _ = cloud_page
    stamp = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    raw = (f'{stamp} INFO GPU optimizer progress | gen=3 phase=generation | completed=2048 screened=0 '
           f'pending=1024 completed/s=0.5246 screened/s=0.0000 run_elapsed=1h05m04s\n'
           f'{stamp} INFO GPU replay progress | phase=gpu_backtest group=1/1 replay=14 | progress=28.0% eta_batch=2m36s\n')
    job = data['jobs'][0]
    job.update(status='running', runtime='pb9', exact_completed=2048, gpu_candidates=2048,
               throughput=parse_throughput(raw.encode()))
    job['rental']['offer']['price_hour_usd'] = .5
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.locator('#cloud-exact-rate').inner_text() == '31.5'
    assert page.locator('#cloud-cost-efficiency').inner_text() == '3,777.1'
    summary = page.locator('#cloud-throughput-sample')
    assert 'Average since optimizer start' in summary.inner_text()
    assert 'GPU replay #14' in summary.inner_text() and 'Replay ETA 2m' in summary.inner_text()
    assert summary.locator('progress').get_attribute('value') == '28'
    job['throughput']['replay']['complete'] = True
    page.wait_for_function("!document.querySelector('#cloud-throughput-sample progress')")


@pytest.mark.parametrize('cloud_page', ['v9'], indirect=True)
def test_pb9_finished_blocks_hold_rates_between_replays(cloud_page):
    """A live replay changes progress independently of completed throughput and cost."""
    import time
    from backend.vast.vast_throughput import with_block_rates
    page, data, _, _, _ = cloud_page
    job = data['jobs'][0]
    sample = dict(sampled_at=time.time(), counter_kind='pb9_candidates', exact_total=0, proxy_total=0)
    job.update(status='running', runtime='pb9', throughput=with_block_rates(sample, {}))
    job['rental']['offer']['price_hour_usd'] = .5
    page.reload()
    page.wait_for_function('window.PBGuiVast && PBGuiVast.queueItems().length === 1')
    page.locator('[title="Open log"]').click()
    assert page.locator('#cloud-exact-rate').inner_text() == '—'
    assert page.locator('#cloud-cost-efficiency').inner_text() == '—'
    stats = dict(measured_count=2, measured_seconds=2400, completed=1536, screened=0)
    job['throughput'] = with_block_rates(dict(sample, exact_total=1536), stats)
    page.wait_for_function("document.getElementById('cloud-exact-rate').textContent === '38.4'")
    assert '2 finished blocks' in page.locator('#cloud-throughput-sample').inner_text()
    job['throughput'].update(exact_total=1700, run_seconds=4400,
                             replay=dict(id=8, percent=43, sampled_at=time.time()))
    page.wait_for_function("document.querySelector('#cloud-throughput-sample progress')?.value === 43")
    assert page.locator('#cloud-exact-rate').inner_text() == '38.4'
    assert page.locator('#cloud-cost-efficiency').inner_text() == '4,608'


@pytest.mark.parametrize('cloud_page', ['v9'], indirect=True)
def test_gpu_comparison_history_is_retained_filtered_and_escaped(cloud_page):
    """Display retained block metrics without live leases and preserve scoped filtering."""
    page, _, _, overrides, _ = cloud_page
    for asset in ('vast_gpu_compare.js', 'vast_performance.js'):
        page.add_init_script(script=(ROOT/'frontend/js'/asset).read_text())
    rows = performance_rows()
    rows[0]['valid_results'] = dict(valid=42, checked=3072)
    for row in rows:
        row.update(throughput=dict(finished_blocks=3, exact_per_minute=96,
                   comparison=dict(workload='b'*64, completed=3072, batch=1024,
                                   stability='Stable', blocks=[dict(size=1024, rate=99, seconds=620, generation=2)])))
    overrides['/api/vast/performance'] = (200, json.dumps(dict(runs=rows, total=2)), {'Content-Type':'application/json'})
    page.evaluate('''() => localStorage.setItem("pbgui.pb9.gpu-compare.history",
        JSON.stringify({columns:["gpu","cost","status","tune"],sort:"status"}))''')
    page.reload()
    page.get_by_role('button', name='Performance History', exact=True).click()
    panel = page.locator('#history-gpu-compare')
    panel.locator('.gc-panel > summary').click()
    assert panel.locator('tbody tr').count() == 2
    assert panel.locator('img').count() == 0
    assert 'Stable' not in panel.inner_text() and 'Stability' not in panel.inner_text()
    assert panel.locator('th').filter(has_text='Last PB9 event').count() == 1
    assert 'Variation %' in panel.inner_text()
    assert 'Gen 2 complete' in panel.locator('tbody tr').first.inner_text()
    assert '42 / 3072' in panel.locator('tbody tr').first.inner_text().replace(',', '')
    assert panel.locator('tbody tr').first.inner_text().count('—') == 1
    assert '$0.0868' in panel.inner_text()
    page.locator('#performance-filter').fill('GPU a')
    assert panel.locator('tbody tr').count() == 1
    assert 'GPU b' not in panel.inner_text()
