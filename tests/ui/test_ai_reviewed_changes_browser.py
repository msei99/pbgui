"""Browser approval tests with real PBGui assets and no live accounts or filesystem mutations."""
from pathlib import Path
from urllib.parse import urlparse

import pytest
from browser_driver import sync_browser, expect

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def review_page(request):
    """Serve inert owner-bound proposals and intercept every HTTP request."""
    cid, pid = 'a' * 32, 'b' * 32
    conversation = {'conversation_id': cid, 'title': 'Research analysis', 'provider': 'opencode-go',
                    'model': 'selected-model', 'analysis_only': True, 'busy': False,
                    'messages': [{'role': 'assistant', 'content': 'Review the proposed coin-list change.'}]}
    proposal = {'proposal_id': pid, 'conversation_id': cid, 'status': 'awaiting_approval',
        'payload_digest': 'sha256:' + 'd' * 64,
        'preview': {'action': 'reviewed_config_change', 'name': 'test', 'version': 'v8', 'kind': 'backtest',
            'mode': 'save', 'effect': 'Save config only', 'changed_count': 1,
            'changes': [{'path': 'live.approved_coins.long', 'kind': 'removed', 'before': 'ETH'}]}}
    if getattr(request, 'param', '') == 'coin_refresh':
        conversation['analysis_only'] = False
        proposal['preview'] = dict(action='configure_coin_refresh', name='Coin Refresh: binance',
            exchange='binance', changed_count=2,
            effect='Save Coin Refresh for all current and future mapped coins. Requests an update when PBData is running; no full historical download or service start.',
            changes=[dict(path='coin_refresh.auto_enable_new_coins', kind='changed', before=False, after=True),
                     dict(path='coin_refresh.enabled_coins', kind='changed', before=['BTC'], after=['BTC', 'HYPE', 'SOL'])])
    if getattr(request, 'param', '') in {'loop', 'loop_run'}:
        proposal['preview'] = {'action': 'save_ai_loop_config', 'name': 'HYPE_loop',
            'effect': 'Save an owned AI Loop definition only. No jobs or rentals are started.',
            'changed_count': 3, 'changes': [
                {'path': 'max_runs', 'kind': 'added', 'after': 25},
                {'path': 'run_proxy', 'kind': 'added', 'after': 100000},
                {'path': 'goals', 'kind': 'added', 'after': {'text': 'Keep exact_gain and HSL unchanged. ' * 40}}]}
        if request.param == 'loop_run':
            proposal['preview'].update(action='run_ai_loop', effect='Start the saved Loop within the reviewed limits.')
    if getattr(request, 'param', '') in {'market_download', 'backtest_start'}:
        conversation['analysis_only'] = False
        proposal['preview'] = dict(action='download_market_data', name='Public 1m candles', exchange='binance',
            coins=['HYPE'], start_date=None, end_date='2026-06-30', changed_count=1,
            effect='Download public futures candles to this PBGui installation.',
            changes=[dict(path='market_data.download', kind='added', after={'coins': ['HYPE']})])
        if request.param == 'backtest_start':
            proposal['preview'].update(action='start_backtest_queue', name='11111111-1111-4111-8111-111111111111',
                effect='Start this exact local PB9 backtest; shared CPU slot limits still apply.')
    if getattr(request, 'param', '') == 'rebacktest':
        conversation['analysis_only'] = False
        proposal['preview'] = {
            'action': 'queue_backtests', 'name': 'rebacktest_fixture',
            'source_resource': 'pbgui://backtest/v8/' + 'c' * 32,
            'source_name': 'loop_original_holdout', 'start_date': '2024-12-05', 'end_date': '2026-10-30',
            'exchanges': ['bybit', 'hyperliquid'], 'job_count': 2, 'may_start_immediately': True,
            'changes': [{'path': 'backtests', 'kind': 'added', 'after': {
                'source_name': 'loop_original_holdout', 'start_date': '2024-12-05', 'end_date': '2026-10-30',
                'exchanges': ['bybit', 'hyperliquid'], 'jobs': 2,
                'strategy_parameters': 'Unchanged from source result', 'coin_override_files': ['HYPE.json']}}]}
    if getattr(request, 'param', '') in {'vast_optimizer', 'vast_optimizer_v9'}:
        conversation['analysis_only'] = False
        proposal['preview'] = {
            'action': 'run_vast_optimizer', 'name': 'hype_vast_20M', 'execution': 'vast',
            'version': 'v9' if request.param == 'vast_optimizer_v9' else 'v8',
            'iterations': 20000000, 'gpu_name': 'RTX 3060', 'max_price_per_hour': .3,
            'budget': 5, 'hours': 24, 'job_count': 1, 'convergence': {'convergence_enabled': True},
            'effect': 'Run one normal optimizer on Vast.ai. Approval authorizes one paid rental within these limits and automatic cleanup after this job. No AI Loop; global Auto rent and shared preferences stay unchanged.',
            'changes': [{'path': 'stopping_rule', 'kind': 'added', 'after':
                         'Stop on stagnation; 20,000,000 iterations is a safety ceiling. Budget and time limits still apply.'},
                        {'path': 'convergence', 'kind': 'added', 'after': {
                'convergence_enabled': True, 'convergence_min_exact': 512,
                'convergence_patience': 512, 'convergence_tolerance_pct': .2}}]}
    if getattr(request, 'param', '') in {'pb9_windows', 'pb9_restricted'}:
        conversation['analysis_only'] = request.param == 'pb9_restricted'
        proposal['preview'].update(version='v9', kind='optimizer', name='Native fixture',
            validation={'valid': True, 'runtime': 'v9'}, effect='Save config only',
            generated_scenario_template={'parameters': {'windows': [{'role': 'training'}] * 4},
                                         'holdout_scenarios': [{'label': 'holdout'}]})
    pending = [proposal]
    if getattr(request, 'param', '') == 'pb9_variants':
        conversation['analysis_only'] = False
        proposal['preview'] = dict(action='queue_backtests', version='v9', name='PB9_variants',
            source_name='HYPE', job_count=2, may_start_immediately=False, changed_count=3,
            variants=[dict(changes=[
                dict(path='backtest.start_date', before='2026-01-01', after='2025-01-05'),
                dict(path='backtest.end_date', before='2026-06-30', after='2026-12-31')],
                backtest=dict(exchanges=['bybit'], start_date='2025-01-05', end_date='2026-12-31', starting_balance=10000)),
                dict(path='backtest.balance_sample_divider', before=60, after=1,
                     backtest=dict(exchanges=['bybit'], start_date='2026-01-01', end_date='2026-06-30', starting_balance=10000))])
    calls, errors = [], []
    preferences = {"approval_mode":"ask"}
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page(viewport={'width': 1450, 'height': 1000})
        page.set_default_timeout(5000)
        page.on('pageerror', lambda error: errors.append(str(error)))
        def route_handler(route):
            """Provide real UI code and synthetic API contracts; external network is impossible."""
            path = urlparse(route.request.url).path
            if path == '/app/start.html':
                route.fulfill(content_type='text/html', body='<nav id="topnav"></nav><script>window.PBGUI_NAV_CONFIG={current:"welcome",authenticated:true,apiBase:"/api/start"};</script><script src="/app/pbgui_nav.js"></script>')
            elif path == '/api/ai/main_page':
                html = (ROOT / 'frontend/ai_chat.html').read_text()
                for key, value in {'API_BASE': '/api/ai', 'BASE_PREFIX':'', 'VERSION': 'test', 'SERIAL': '1', 'NAV_HASH': 'test'}.items():
                    html = html.replace('%%' + key + '%%', value)
                route.fulfill(content_type='text/html', body=html)
            elif path.startswith('/app/'):
                asset = ROOT / 'frontend' / path.removeprefix('/app/')
                route.fulfill(body=asset.read_bytes() if asset.is_file() else b'', content_type='text/css' if asset.suffix == '.css' else 'text/javascript')
            elif path.endswith('/ai/status'):
                route.fulfill(json={'providers': {'opencode-go': {'connected': True, 'available': True}}})
            elif path.endswith('/preferences'):
                if route.request.method == 'PUT':
                    headers = {k.lower():v for k,v in route.request.headers.items()}
                    if not headers.get('content-type', '').startswith('application/json'):
                        route.fulfill(status=422, json={'detail':[{'msg':'JSON request body required'}]})
                        return
                    body = route.request.post_data_json
                    preferences.update(body)
                    if 'approval_mode' in body:
                        calls.append(('approval_mode', body['approval_mode']))
                route.fulfill(json=preferences)
            elif path.endswith('/models'):
                route.fulfill(json={'models': [{'id': 'selected-model', 'name': 'Selected model', 'tools': True}]})
            elif path.endswith('/conversations'):
                route.fulfill(json={'conversations': [conversation]})
            elif path.endswith('/conversations/' + cid):
                route.fulfill(json=conversation)
            elif path.endswith('/proposals'):
                route.fulfill(json={'proposals': pending})
            elif path.endswith('/review'):
                calls.append(('review', route.request.post_data_json))
                route.fulfill(json={'proposal': proposal, 'review_token': 'e' * 64, 'expires_in': 120})
            elif path.endswith('/approve'):
                body = route.request.post_data_json
                calls.append(('approve', body))
                assert body['review_token'] == 'e' * 64
                pending.clear()
                result = {'proposal_id': pid, 'status': 'executed', 'action': 'reviewed_config_change',
                          'mode': 'save', 'kind': 'backtest', 'version': 'v8', 'name': 'test'}
                if getattr(request, 'param', '') == 'pb9_windows':
                    conversation['busy'] = True
                    result.update(kind='optimizer', version='v9', name='Native fixture',
                                  continuation={'status': 'queued', 'conversation_id': cid})
                elif getattr(request, 'param', '') == 'pb9_restricted':
                    result.update(kind='optimizer', version='v9', name='Native fixture',
                                  continuation={'status': 'blocked', 'code': 'analysis_only',
                                      'message': 'Config saved. This chat is analysis-only; jobs and rentals are disabled. Use New to continue with the saved config.'})
                route.fulfill(json=result)
            elif path.endswith('/turns'):
                calls.append(('turn', route.request.post_data_json))
                route.fulfill(json={})
            elif path.endswith('/stream'):
                route.fulfill(status=204, body='')
            else:
                route.fulfill(json={})
        page.route('**/*', route_handler)
        page.goto('http://review.test/app/start.html')
        yield page, calls
        assert not errors
        browser.close()


@pytest.mark.parametrize('review_page', ['coin_refresh'], indirect=True)
@pytest.mark.parametrize('surface', ['drawer', 'page'])
def test_coin_refresh_review_shows_actual_scope_before_saving(review_page, surface):
    """The real review and confirmation show all-coins scope without applying anything."""
    page, calls = review_page
    if surface == 'page':
        page.locator('.nav-group-btn', has_text='Information').click()
        page.locator('.nav-item[data-page="info_ai_chat"]').click()
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    dialog = page.locator('.pai-review-dialog')
    for text in ('Configure Coin Refresh', 'binance', 'all current and future mapped coins',
                 'PBData', 'no full historical download', 'BTC', 'HYPE', 'SOL', 'Before', 'After'):
        expect(dialog).to_contain_text(text)
    assert not calls
    dialog.get_by_role('button', name='Approve', exact=True).click()
    confirm = page.locator('#pbgui-dialog-ovl')
    expect(confirm).to_be_visible()
    expect(confirm).to_contain_text('all current and future mapped coins')
    expect(confirm).to_contain_text('no full historical download or service start')
    assert not calls


@pytest.mark.parametrize('review_page', ['market_download', 'backtest_start'], indirect=True)
@pytest.mark.parametrize('surface', ['drawer', 'page'])
def test_public_download_and_exact_start_reviews(review_page, surface):
    """Both chat surfaces show real scope without starting any work merely on review."""
    page, calls = review_page
    if surface == 'page':
        page.locator('.nav-group-btn', has_text='Information').click()
        page.locator('.nav-item[data-page="info_ai_chat"]').click()
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    dialog = page.locator('.pai-review-dialog')
    if 'Download public market data' in dialog.inner_text():
        for text in ('binance', 'HYPE', 'All supported history', '2026-06-30', 'Existing data retained'):
            expect(dialog).to_contain_text(text)
    else:
        expect(dialog).to_contain_text('Start local PB9 backtest')
        expect(dialog).to_contain_text('shared CPU slot limits still apply')
        expect(dialog).to_contain_text('11111111-1111-4111-8111-111111111111')
    assert calls == []


@pytest.mark.parametrize('review_page', ['rebacktest'], indirect=True)
@pytest.mark.parametrize('surface', ['drawer', 'page'])
def test_result_rerun_review_shows_source_dates_and_separate_exchange_jobs(review_page, surface):
    """Both production chat surfaces explain the complete batch before any approval."""
    page, calls = review_page
    if surface == 'page':
        page.locator('.nav-group-btn', has_text='Information').click()
        page.locator('.nav-item[data-page="info_ai_chat"]').click()
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    dialog = page.locator('.pai-review-dialog')
    for text in ('Queue PB8 backtests', 'loop_original_holdout', '2024-12-05', '2026-10-30',
                 '2 separate jobs', 'bybit', 'hyperliquid', 'may start immediately',
                 'Unchanged from source result', 'HYPE.json'):
        expect(dialog).to_contain_text(text)
    assert calls == [], 'Opening review must not queue or approve anything'


@pytest.mark.parametrize('review_page', ['pb9_variants'], indirect=True)
@pytest.mark.parametrize('surface', ['drawer', 'page'])
def test_native_variant_review_groups_actual_changes_before_any_approval(review_page, surface):
    """Persisted multi-field and legacy single-field variants remain independently reviewable."""
    page, calls = review_page
    if surface == 'page':
        page.locator('.nav-group-btn', has_text='Information').click()
        page.locator('.nav-item[data-page="info_ai_chat"]').click()
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    diff = page.locator('.pai-review-dialog .pai-diff').first
    for text in ('Variant 1', 'Variant 2', 'Start date', 'End date', '2026-01-01',
                 '2025-01-05', '2026-06-30', '2026-12-31', 'Balance sample divider',
                 'Before', 'After', 'bybit', '10000'):
        expect(diff).to_contain_text(text)
    expect(diff).not_to_contain_text('No field-level differences were returned.')
    groups = diff.locator(':scope > .pai-change-group')
    expect(groups).to_have_count(2)
    expect(groups.nth(0)).to_contain_text('2025-01-05')
    expect(groups.nth(0)).not_to_contain_text('Balance sample divider')
    expect(groups.nth(1)).to_contain_text('Balance sample divider')
    expect(groups.nth(1)).not_to_contain_text('2025-01-05')
    assert calls == [], 'Reviewing an existing proposal must not modify, queue or approve it'


@pytest.mark.parametrize('surface', ['drawer', 'page'])
def test_only_trusted_review_and_explicit_apply_can_cross_bridge(review_page, surface):
    """Synthetic clicks cannot obtain tickets or approve; real clicks show exact changes first."""
    page, calls = review_page
    if surface == 'drawer':
        page.locator('#pbgui-ai-btn').click()
        review = page.get_by_role('button', name='Review changes', exact=True)
    else:
        page.locator('.nav-group-btn', has_text='Information').click()
        page.locator('.nav-item[data-page="info_ai_chat"]').click()
        page.locator('#pbgui-ai-btn').click()
        review = page.get_by_role('button', name='Review changes', exact=True)
    expect(review).to_be_visible()
    review.evaluate('(button) => button.click()')
    assert calls == []
    review.click()
    dialog = page.locator('.pai-review-dialog')
    expect(dialog).to_contain_text('ETH')
    expect(dialog).to_contain_text('Save config only')
    approve = dialog.get_by_role('button', name='Approve', exact=True)
    assert [kind for kind, _ in calls] == ['review']
    approve.evaluate('(button) => button.click()')
    assert [kind for kind, _ in calls] == ['review']
    approve.click()
    expect(page.locator('#pbgui-dialog-ovl')).to_be_visible()
    assert [kind for kind, _ in calls] == ['review']
    page.locator('#pbgui-dialog-ovl').get_by_role('button', name='Approve', exact=True).click()
    expect(page.locator('#pbgui-dialog-ovl')).not_to_be_visible()
    expect(review).to_have_count(0)
    assert [kind for kind, _ in calls] == ['review', 'approve']
    assert 'e' * 64 not in page.evaluate('JSON.stringify(sessionStorage) + JSON.stringify(localStorage)')


@pytest.mark.parametrize('review_page', ['loop'], indirect=True)
@pytest.mark.parametrize('surface', ['drawer', 'page'])
def test_loop_review_names_settings_and_save_effect(review_page, surface):
    """Both real UI surfaces explain a save without authorizing jobs or rentals."""
    page, calls = review_page
    if surface == 'page':
        page.locator('.nav-group-btn', has_text='Information').click()
        page.locator('.nav-item[data-page="info_ai_chat"]').click()
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    dialog = page.locator('.pai-review-dialog')
    expect(dialog).to_contain_text('Save AI Loop definition')
    expect(dialog).to_contain_text('No jobs or rentals are started.')
    expect(dialog).to_contain_text('Max runs')
    expect(dialog).to_contain_text('Run proxy')
    expect(dialog.get_by_role('button', name='Save definition', exact=True)).to_be_visible()
    expect(dialog.get_by_text('Keep exact_gain and HSL unchanged. ', exact=False).first).not_to_be_visible()
    dialog.get_by_text('Show full text', exact=True).click()
    expect(dialog.locator('.pai-change-value').filter(has_text='Keep exact_gain').last).to_be_visible()
    assert calls == []


@pytest.mark.parametrize('review_page', ['loop_run'], indirect=True)
@pytest.mark.parametrize('surface', ['drawer', 'page'])
@pytest.mark.parametrize('outcome', ['executed', 'failed'])
def test_confirmed_review_hides_while_approval_response_is_pending(review_page, surface, outcome):
    """Real CSS must hide confirmed cards before a delayed native response, and recover failures."""
    page, calls = review_page
    pending_requests = []
    page.route('**/api/ai/proposals/*/approve', lambda route: pending_requests.append(route))
    if surface == 'page':
        page.locator('.nav-group-btn', has_text='Information').click()
        page.locator('.nav-item[data-page="info_ai_chat"]').click()
    page.locator('#pbgui-ai-btn').click()
    page.locator('.pai-compose textarea').fill('Keep this draft')
    page.get_by_role('button', name='Review changes', exact=True).click()
    page.locator('.pai-review-dialog').get_by_role('button', name='Approve', exact=True).click()
    confirm = page.locator('#pbgui-dialog-ovl')
    expect(confirm).to_be_visible()
    confirm.get_by_role('button', name='Approve', exact=True).click()
    expect(confirm).not_to_be_visible()
    expect(page.locator('.pai-status')).to_have_text('Applying approved action...')
    assert len(pending_requests) == 1
    # This check runs while the POST is deliberately held, not after its reply.
    expect(page.get_by_role('button', name='Review changes', exact=True)).not_to_be_visible()
    expect(page.locator('.pai-proposal')).not_to_be_visible()
    expect(page.locator('.pai-compose textarea')).to_have_value('Keep this draft')
    assert page.locator('link[href$="/app/css/ai_drawer.css?v=37"]').count() == 1
    if outcome == 'executed':
        page.route('**/api/ai/proposals?**', lambda route: route.fulfill(json={'proposals': []}))
        pending_requests[0].fulfill(json={'status': 'executed', 'action': 'run_ai_loop'})
        expect(page.locator('.pai-status')).to_have_text('Approved action completed.')
        expect(page.get_by_role('button', name='Review changes', exact=True)).to_have_count(0)
    else:
        pending_requests[0].fulfill(status=409, json={'detail': 'Loop definition changed since review'})
        expect(page.locator('.pai-status')).to_contain_text('Loop definition changed since review')
        expect(page.get_by_role('button', name='Review changes', exact=True)).to_be_visible()
        expect(page.get_by_role('button', name='Review changes', exact=True)).to_be_enabled()
    assert len(pending_requests) == 1 and calls == []


@pytest.mark.parametrize('review_page', ['loop_run'], indirect=True)
def test_cancelled_confirmation_restores_the_pending_review(review_page):
    """Cancelling the confirmation restores its card without any approval request."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    page.locator('.pai-review-dialog').get_by_role('button', name='Approve', exact=True).click()
    page.locator('#pbgui-dialog-ovl').get_by_role('button', name='Cancel', exact=True).click()
    expect(page.get_by_role('button', name='Review changes', exact=True)).to_be_visible()
    expect(page.get_by_role('button', name='Review changes', exact=True)).to_be_enabled()
    assert calls == []


@pytest.mark.parametrize('review_page', ['vast_optimizer', 'vast_optimizer_v9'], indirect=True)
@pytest.mark.parametrize('surface', ['drawer', 'page'])
def test_normal_vast_review_shows_paid_single_job_limits(review_page, surface):
    """The actual shared review clearly distinguishes cloud execution and costs."""
    page, calls = review_page
    if surface == 'page':
        page.locator('.nav-group-btn', has_text='Information').click()
        page.locator('.nav-item[data-page="info_ai_chat"]').click()
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    dialog = page.locator('.pai-review-dialog')
    for value in ('Run normal Vast.ai optimizer', '20000000 iterations', 'RTX 3060',
                  'USD 0.3/h', 'USD 5 budget', '24 hours maximum', 'stop when no improvement',
                  'paid rental and automatic cleanup; no AI Loop', 'convergence_min_exact',
                  '20,000,000 iterations is a safety ceiling', 'Budget and time limits still apply'):
        expect(dialog).to_contain_text(value)
    assert calls == []
    dialog.get_by_role('button', name='Approve', exact=True).click()
    confirm = page.locator('#pbgui-dialog-ovl')
    expect(confirm).to_contain_text('Approval authorizes one paid rental')
    expect(confirm).to_contain_text('global Auto rent and shared preferences stay unchanged')
    assert calls == []
    confirm.get_by_role('button', name='Cancel', exact=True).click()
    expect(page.get_by_role('button', name='Review changes', exact=True)).to_be_visible()


@pytest.mark.parametrize('review_page', ['pb9_windows'], indirect=True)
def test_native_review_shows_validated_training_and_excluded_holdout(review_page):
    """The real shared review displays validation and saved 4+1 windows without starting work."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    dialog = page.locator('.pai-review-dialog')
    for text in ('PB9 validation passed', '4 training windows', '1 holdout windows (excluded from training)', 'Save config only'):
        expect(dialog).to_contain_text(text)
    assert [kind for kind, _ in calls] == ['review']


@pytest.mark.parametrize('review_page', ['pb9_windows'], indirect=True)
def test_native_save_shows_automatic_continuation_without_submitting_a_second_turn(review_page):
    """A server-owned continuation is visible after save, without client replay or a paid action."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    page.locator('.pai-review-dialog').get_by_role('button', name='Approve', exact=True).click()
    confirm = page.locator('#pbgui-dialog-ovl')
    expect(confirm).to_contain_text('does not authorize jobs or rentals')
    confirm.get_by_role('button', name='Approve', exact=True).click()
    expect(page.locator('.pai-compose textarea')).to_be_disabled()
    expect(page.get_by_role('button', name='Stop', exact=True)).to_be_visible()
    assert [kind for kind, _ in calls] == ['review', 'approve']


@pytest.mark.parametrize('review_page', ['pb9_restricted'], indirect=True)
def test_native_saved_config_shows_actual_analysis_only_blocker(review_page):
    """An existing restriction is explicit after save, without a false continuation or new turn."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    page.get_by_role('button', name='Review changes', exact=True).click()
    page.locator('.pai-review-dialog').get_by_role('button', name='Approve', exact=True).click()
    page.locator('#pbgui-dialog-ovl').get_by_role('button', name='Approve', exact=True).click()
    expect(page.locator('.pai-status')).to_contain_text('Config saved. This chat is analysis-only')
    expect(page.locator('.pai-status')).to_contain_text('Use New')
    assert [kind for kind, _ in calls] == ['review', 'approve']


def test_approval_mode_persists_without_approving_pending_proposals(review_page):
    """The real drawer opts in, reloads and revokes; existing cards are never clicked."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    control = page.get_by_role('button', name='Approve for me', exact=True)
    expect(control).to_be_enabled()
    expect(control).to_have_attribute('aria-pressed', 'false')
    expect(control).to_have_text('Auto: OFF')
    control.click()
    expect(control).to_be_enabled()
    expect(control).to_have_attribute('aria-pressed', 'true')
    expect(control).to_have_text('✓ Auto: ON')
    expect(control).to_have_attribute('title', 'Approve for me')
    page.reload()
    page.locator('#pbgui-ai-btn').click()
    expect(page.locator('.pai-approval-toggle')).to_be_enabled()
    if page.locator('#pbgui-ai-drawer').get_attribute('aria-hidden') == 'true':
        page.locator('#pbgui-ai-btn').click()
    expect(page.get_by_role('button', name='Approve for me', exact=True)).to_have_attribute('aria-pressed', 'true')
    page.get_by_role('button', name='Approve for me', exact=True).click()
    expect(page.get_by_role('button', name='Approve for me', exact=True)).to_be_enabled()
    expect(page.get_by_role('button', name='Approve for me', exact=True)).to_have_attribute('aria-pressed', 'false')
    assert [item for item in calls if item[0] == 'approval_mode'] == [('approval_mode','auto'),('approval_mode','ask')]
    assert not any(item[0] in ('approve','review') for item in calls)


def test_chat_settings_fold_preserves_draft_and_keeps_approval_below_send(review_page):
    """Real layout gains chat space while the permission control never folds away."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    settings = page.get_by_role('button', name='Chat settings', exact=True)
    panel = page.locator('#pai-settings-panel')
    expect(panel).not_to_be_visible()
    expect(page.get_by_role('button', name='Approve for me', exact=True)).to_be_visible()
    page.locator('.pai-compose textarea').fill('Preserve this draft')
    collapsed = page.locator('.pai-messages').bounding_box()['height']
    settings.click()
    expect(panel).to_be_visible()
    expanded = page.locator('.pai-messages').bounding_box()['height']
    assert collapsed > expanded + 60
    expect(page.locator('#pai-provider')).to_be_visible()
    expect(page.locator('#pai-context-toggle')).to_be_visible()
    expect(page.get_by_role('button', name='Approve for me', exact=True)).to_be_visible()
    page.locator('#pai-model').select_option('selected-model')
    expect(panel).not_to_be_visible()
    expect(page.locator('.pai-settings-summary')).to_contain_text('Selected model')
    expect(page.locator('.pai-compose textarea')).to_have_value('Preserve this draft')
    approval = page.get_by_role('button', name='Approve for me', exact=True).bounding_box()
    mic = page.locator('.pai-mic').bounding_box()
    send = page.locator('.pai-compose').get_by_role('button', name='Send', exact=True).bounding_box()
    assert approval['y'] >= max(mic['y'] + mic['height'], send['y'] + send['height'])
    field = page.locator('.pai-compose textarea').bounding_box()
    assert approval['y'] + approval['height'] <= field['y'] + field['height'] + 1
    page.get_by_role('button', name='Approve for me', exact=True).click()
    expect(page.locator('.pai-approval-mode')).to_have_class('pai-approval-mode is-auto')
    settings.click()
    expect(panel).to_be_visible()
    page.reload()
    page.locator('#pbgui-ai-btn').click()
    expect(page.locator('.pai-approval-toggle')).to_be_enabled()
    if page.locator('#pbgui-ai-drawer').get_attribute('aria-hidden') == 'true':
        page.locator('#pbgui-ai-btn').click()
    expect(page.locator('#pai-settings-panel')).to_be_visible()
    expect(page.get_by_role('button', name='Approve for me', exact=True)).to_have_attribute('aria-pressed', 'true')
    assert not any(item[0] in ('review', 'approve') for item in calls)


@pytest.mark.parametrize('width', [180, 460, 1000])
def test_compact_settings_and_footer_fit_drawer_width(review_page, width):
    """The new controls stay inside both narrow and wide drawers without screenshots."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    page.evaluate("document.querySelector('#pbgui-ai-drawer').style.width = '" + str(width) + "px'")
    dimensions = page.evaluate("""(() => {
      const drawer = document.querySelector('#pbgui-ai-drawer').getBoundingClientRect();
      return ['.pai-settings-bar', '.pai-settings-toggle', '.pai-new', '.pai-approval-mode'].map(selector => {
        const element = document.querySelector('#pbgui-ai-drawer ' + selector);
        const r = element.getBoundingClientRect();
        return {selector, left:r.left-drawer.left, right:r.right-drawer.left, width:drawer.width,
                overflow:element.scrollWidth-element.clientWidth};
      });
    })()""")
    for item in dimensions:
        assert item['left'] >= -1 and item['right'] <= item['width'] + 1, item
        if item['selector'] in ('.pai-settings-bar', '.pai-approval-mode'):
            assert item['overflow'] <= 1, item
    toggle = page.get_by_role('button', name='Chat settings', exact=True)
    toggle.press('Enter')
    expect(page.locator('#pai-settings-panel')).to_be_visible()
    toggle.press('Enter')
    expect(page.locator('#pai-settings-panel')).not_to_be_visible()
    expect(page.get_by_role('button', name='Approve for me', exact=True)).to_be_visible()


def test_approval_toggle_failure_stays_off_and_displays_structured_error(review_page):
    """A rejected setting never latches; validation input/secrets are not displayed."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    button = page.get_by_role('button', name='Approve for me', exact=True)
    expect(button).to_be_enabled()
    page.route('**/api/ai/preferences', lambda route: route.fulfill(status=422,
        json={'detail':[{'msg':'Approval mode could not be saved', 'input':'PRIVATE_INPUT'}]}))
    button.click()
    expect(button).to_be_enabled()
    expect(button).to_have_attribute('aria-pressed', 'false')
    expect(page.locator('.pai-status')).to_have_text('Approval mode could not be saved')
    assert '[object Object]' not in page.locator('.pai-status').inner_text()
    assert 'PRIVATE_INPUT' not in page.locator('.pai-status').inner_text()
    assert not any(item[0] in ('review','approve') for item in calls)


def test_approval_toggle_waits_for_save_confirmation(review_page):
    """The permission button cannot show enabled automation before the write succeeds."""
    page, calls = review_page
    page.locator('#pbgui-ai-btn').click()
    button = page.get_by_role('button', name='Approve for me', exact=True)
    expect(button).to_be_enabled()
    waiting = []

    def save(route):
        """Hold only the permission write and validate its real HTTP contract."""
        if route.request.method == 'PUT' and 'approval_mode' in route.request.post_data_json:
            assert route.request.post_data_json == {'approval_mode':'auto'}
            assert {k.lower():v for k,v in route.request.headers.items()}['content-type'] == 'application/json'
            waiting.append(route)
        else:
            route.fulfill(json={'approval_mode':'ask'})

    page.route('**/api/ai/preferences', save)
    button.click()
    expect(button).to_be_disabled()
    expect(button).to_have_attribute('aria-pressed', 'false')
    assert len(waiting) == 1
    waiting[0].fulfill(json={'approval_mode':'auto'})
    expect(button).to_be_enabled()
    expect(button).to_have_attribute('aria-pressed', 'true')
    expect(page.locator('.pai-approval-mode')).to_have_class('pai-approval-mode is-auto')
