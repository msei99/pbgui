"""Issue #531: real native Run controls preserve inherited and explicit-zero risk."""
import copy

import pytest
from browser_driver import expect
from test_run_v9_browser import editor
from test_backtest_v9_browser import backtest, _comparison_fixture


@pytest.mark.parametrize('entry', ['new', 'draft', 'saved'])
@pytest.mark.parametrize('explicit_zero', [False, True])
def test_sparse_risk_survives_import_load_save_and_reload(editor, entry, explicit_zero):
    """All Run entry paths retain the authored side while displaying effective TWEL."""
    source = copy.deepcopy(editor.config)
    source['bot'].setdefault('global', {}).setdefault('risk', {}).update(
        total_wallet_exposure_limit_ratio=2., max_positions=4)
    source['bot']['long'].update(enabled=True, risk={'max_positions':1})
    source['bot']['short']['enabled'] = False
    if explicit_zero:
        source['bot']['long']['risk']['total_wallet_exposure_limit_ratio'] = 0.
    original = copy.deepcopy(source['bot'])
    editor.config = source
    if entry == 'draft':
        # Exercise the Run draft-load entry point independently of its producers.
        editor.drafts['inherited'] = copy.deepcopy(source)
        url = 'http://run9.test/api/v9/edit_page?new=1&draft_id=inherited'
    elif entry == 'saved':
        editor.config['pbgui']['version'] = 3
        editor.saved.append({'config':copy.deepcopy(source)})
        url = 'http://run9.test/api/v9/edit_page?name=fixture'
    else:
        url = 'http://run9.test/api/v9/edit_page?new=1'
    page = editor.page
    page.goto(url)
    expect(page.locator('#f-user')).to_have_value('fixture')
    expect(page.locator('#f-long-twe')).to_have_value('0' if explicit_zero else '2')
    expect(page.locator('#f-long-npos')).to_have_value('1')
    page.locator('#f-note').fill('inheritance regression')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('4' if entry == 'saved' else '1')
    assert editor.saved[-1]['config']['bot'] == original
    page.reload()
    expect(page.locator('#f-long-twe')).to_have_value('0' if explicit_zero else '2')
    page.locator('#btn-save').click()
    expect(page.locator('#f-version')).to_have_value('5' if entry == 'saved' else '2')
    assert editor.saved[-1]['config']['bot'] == original
    assert editor.errors == editor.unexpected == []


@pytest.mark.parametrize('entry', ['editor', 'result'])
@pytest.mark.parametrize('explicit_zero', [False, True])
def test_real_backtest_add_to_run_keeps_sparse_risk(backtest, entry, explicit_zero):
    """The real Add to Run producers preserve inheritance before the draft reaches Run."""
    source = copy.deepcopy(backtest.config)
    source['bot'].setdefault('global', {}).setdefault('risk', {})['total_wallet_exposure_limit_ratio'] = 2.
    source['bot']['long'] = {'enabled':True, 'risk':{'max_positions':1}}
    if explicit_zero:
        source['bot']['long']['risk']['total_wallet_exposure_limit_ratio'] = 0.
    backtest.config.clear()
    backtest.config.update(source)
    page = backtest.page
    page.route('**/api/v9/edit_page?*', lambda route: route.fulfill(content_type='text/html', body='<p>Run draft</p>'))
    if entry == 'editor':
        page.goto('http://backtest9.test/api/backtest-v9/main_page?config=fixture#configs')
        expect(page.locator('#cfg-starting-balance')).to_have_value(str(source['backtest']['starting_balance']))
        page.locator('#sb-btn-add-to-run').click()
    else:
        _, _, _, result = _comparison_fixture(backtest, linked=False)
        page.route('**/api/backtest-v9/results/config?*', lambda route: route.fulfill(json=source))
        page.locator('#results-version-filter').select_option('both')
        expect(page.locator('#results-list tr[data-path]')).to_have_count(2)
        page.locator('#results-list tr[data-path="'+result['path']+'"]').click()
        page.locator('#ctx-results button[onclick="addToRun()"]' ).click()
    page.wait_for_url('**/api/v9/edit_page?new=1&draft_id=native-run-draft')
    assert backtest.run_drafts[-1]['config']['bot']['long']['risk'] == source['bot']['long']['risk']
    assert backtest.run_drafts[-1]['config']['bot']['global']['risk']['total_wallet_exposure_limit_ratio'] == 2.
    assert backtest.saved == backtest.queued == []
    assert backtest.errors == backtest.unexpected == []
