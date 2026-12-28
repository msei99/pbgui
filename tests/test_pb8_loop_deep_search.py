"""Offline selected-config deep-search handoff and ownership regressions."""
import asyncio
import copy
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from api import loop_optimizer_v8 as api


def _row():
    """Build a training optimizer and a deliberately different user-only report window."""
    initial = {'bot': {'long': {'value': 1}}, 'live': {'strategy_kind': 'ema_anchor'},
               'optimize': {'bounds': {'x': [0, 2]}, 'limits': [{'metric':'drawdown','value':.5}],
                            'scoring': [{'metric':'adg'}], 'gpu': {'population_size': 2048}, 'seed': 999}}
    search = copy.deepcopy(initial)
    search['optimize']['bounds'] = {'x': [1, 5]}
    report = copy.deepcopy(initial)
    report['bot']['long']['value'] = 4
    report['backtest'] = {'start_date':'holdout-date'}
    return {'initial_config': initial, 'settings': {'config_name':'fixture','execution':'vast'},
            'comparison': {'start_date':'training-date','scenarios':[{'label':'train_01'}]},
            'jobs':[{'operation':'o','kind':'optimizer','config':search},
                    {'kind':'validation','round':12,'candidate':{'id':'selected','optimizer_job':'o'}}],
            'observer_jobs':[{'operation':'a'*32,'kind':'observer_full_range','round':12,
                              'candidate_id':'selected','config':report,'overrides':{'ADA':{'x':1}},
                              'status':'complete','simulation_complete':True,'report_done':True}]}


def test_selected_bot_uses_its_search_domain_and_training_windows():
    """Human selection preserves the bot, bounds, safety, workers and training provenance."""
    row = _row();before = copy.deepcopy(row)
    bundle = api._deep_search_bundle(row,'a'*32)
    config = bundle['config']
    assert config['bot']['long']['value'] == 4
    assert config['optimize']['bounds'] == {'x':[1,5]}
    assert config['optimize']['limits'] == row['initial_config']['optimize']['limits']
    assert config['optimize']['gpu'] == {'population_size':2048}
    assert config['backtest'] == row['comparison']
    assert config['optimize']['seed'] is None
    assert config['pbgui']['optimize_runtime']['convergence_config']['convergence_enabled']
    assert config['pbgui']['optimize_seed_mode'] == 'self'
    assert bundle['override_configs'] == {'ADA':{'x':1}}
    assert row == before


@pytest.mark.parametrize('change',[{'status':'running'},{'simulation_complete':False},{'report_done':False},
                                  {'candidate_id':'missing'},{'kind':'validation'}])
def test_incomplete_or_unresolvable_selection_is_rejected(change):
    """Missing history never silently substitutes another search configuration."""
    row = _row();row['observer_jobs'][0].update(change)
    with pytest.raises(HTTPException) as error:
        api._deep_search_bundle(row,'a'*32)
    assert error.value.status_code == 409


def test_baseline_selection_uses_initial_search_settings():
    """The unchanged start also supports an explicit user-selected deep search."""
    row = _row();row['observer_jobs'][0]['candidate_id'] = 'starting_config'
    assert api._deep_search_bundle(row,'a'*32)['config']['optimize']['bounds'] == {'x':[0,2]}


def test_handoff_reads_only_authenticated_owner(monkeypatch):
    """The route cannot read another owner or create queue/rental state."""
    calls = []
    class Store:
        """Expose only the owner-scoped read needed by this read-only handoff."""
        def read_runtime(self, owner, identifier):
            """Return an isolated synthetic loop."""
            calls.append((owner,identifier));return _row()
    monkeypatch.setattr(api,'_controller',SimpleNamespace(store=Store()))
    monkeypatch.setattr(api,'_owner',lambda session:'owner')
    result = asyncio.run(api.deep_search_config('b'*32,api.LoopDeepSearch(operation='a'*32),object()))
    assert result.status_code == 200
    assert calls == [('owner','b'*32)]


def _native_row():
    """Keep four immutable training windows and a separate protected Holdout."""
    from backend.optimize.scenario_windows import preview_windows
    row = _row()
    windows = [{'id': 'w' + str(i), 'label': 'train_' + str(i), 'role': 'training',
                'start_date': f'2025-0{i}-01', 'end_date': f'2025-0{i}-28', 'scenario': {}}
               for i in range(1, 5)]
    windows.append({'id': 'h', 'label': 'holdout', 'role': 'holdout',
                    'start_date': '2025-05-01', 'end_date': '2025-05-28', 'scenario': {}})
    plan = preview_windows({'start_date': '2025-01-01', 'end_date': '2025-05-28', 'windows': windows})
    for config in [row['initial_config'], row['jobs'][0]['config']]:
        config['config_version'] = 'v9.0.0'
        config['backtest'] = {'start_date': '2025-01-01', 'end_date': '2025-05-28',
                              'suite_enabled': True, 'scenarios': copy.deepcopy(plan['training_scenarios']),
                              'reducer': {'default': 'mean'}, 'ohlcv_source_dir': '/local/candles'}
        config['pbgui'] = {'scenario_template': copy.deepcopy(plan['provenance']),
                           'optimize_runtime': {'mode': 'checkpoint_resume', 'source': '/old/checkpoint'},
                           'optimize_seed_path': '/old/seeds'}
        config['optimize'].update(iters=16384, write_all_results=True, checkpoint='/old/checkpoint')
    row['comparison'] = copy.deepcopy(row['initial_config']['backtest'])
    row['observer_holdouts'] = copy.deepcopy(plan['holdout_scenarios'])
    row['observer_jobs'][0]['config']['bot']['portfolio'] = {'risk': {'value': 7}}
    return row


@pytest.mark.parametrize('kind', ['observer_full_range', 'observer_holdout'])
@pytest.mark.parametrize('baseline', [False, True])
def test_native_normal_optimizer_preserves_training_holdout_and_candidate(kind, baseline):
    """A human-selected result seeds an ordinary search without training on its report period."""
    from api import loop_optimizer_v9 as native
    from backend.optimize.optimize_convergence import PB9_DEFAULTS
    from backend.optimize.scenario_windows import build_validation_plan
    row = _native_row()
    row['observer_jobs'][0]['kind'] = kind
    if baseline:
        row['observer_jobs'][0]['candidate_id'] = 'starting_config'
    before = copy.deepcopy(row)
    config = native._deep_search_bundle(row, 'a' * 32)['config']
    source = row['initial_config'] if baseline else row['jobs'][0]['config']
    assert config['backtest'] == source['backtest']
    assert len(config['backtest']['scenarios']) == 4
    assert build_validation_plan(config)['holdout_scenarios'] == row['observer_holdouts']
    assert config['bot'] == row['observer_jobs'][0]['config']['bot']
    assert config['optimize']['bounds'] == source['optimize']['bounds']
    assert config['optimize']['scoring'] == source['optimize']['scoring']
    assert config['optimize']['limits'] == source['optimize']['limits']
    assert config['optimize']['gpu'] == source['optimize']['gpu']
    assert config['optimize']['iters'] == 20_000_000
    assert config['optimize']['seed'] is None
    assert 'checkpoint' not in config['optimize']
    assert config['pbgui']['execution'] == 'vast'
    assert config['pbgui']['optimize_seed_mode'] == 'self'
    assert 'optimize_seed_path' not in config['pbgui']
    runtime = config['pbgui']['optimize_runtime']
    assert runtime == {'mode': 'pareto_seed', 'source': '__self__',
                       'convergence_config': {**PB9_DEFAULTS, 'convergence_enabled': True}}
    assert row == before


@pytest.mark.parametrize('broken', ['missing', 'mismatch'])
def test_native_normal_optimizer_rejects_unverifiable_windows(broken):
    """Never lose protected Holdout metadata or silently train on another period."""
    from api import loop_optimizer_v9 as native
    row = _native_row()
    if broken == 'missing':
        for config in [row['initial_config'], row['jobs'][0]['config']]:
            config['pbgui'].pop('scenario_template')
    else:
        row['jobs'][0]['config']['backtest']['scenarios'][0]['end_date'] = '2025-05-28'
    with pytest.raises(HTTPException) as error:
        native._deep_search_bundle(row, 'a' * 32)
    assert error.value.status_code == 409


def test_native_handoff_draft_preserves_vast_convergence_windows_and_overrides(monkeypatch):
    """Cross real authenticated routes with distinct session and Loop storage identities."""
    from api import loop_optimizer_v9 as native
    from api import backtest_v9 as backtest
    from api.pb9 import PB9RequestOwner
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from api.auth import require_auth
    from backend.optimize.scenario_windows import build_validation_plan
    row = _native_row()
    session = SimpleNamespace(user_id='authenticated-draft-user')
    owner = native._owner(session)
    assert owner != session.user_id
    monkeypatch.setattr(native, '_controller', SimpleNamespace(store=SimpleNamespace(
        read_runtime=lambda requested_owner, identifier: copy.deepcopy(row) if requested_owner == owner else None)))
    monkeypatch.setattr(backtest, '_drafts', {})
    def forbidden(*args, **kwargs):
        """Optimizer handoff must never run the backtest-only validator."""
        raise AssertionError('Wrong validation target')
    monkeypatch.setattr(backtest, '_native', forbidden)
    app = FastAPI()
    app.include_router(native.router, prefix='/loops')
    app.include_router(backtest.router, prefix='/backtests')
    app.dependency_overrides[require_auth] = lambda: session
    app.state.pb9_requests = PB9RequestOwner()
    with TestClient(app) as client:
        response = client.post('/loops/' + 'b' * 32 + '/deep-search-config', json={'operation': 'a' * 32})
        assert response.status_code == 200, response.text
        bundle = response.json()
        draft_url = '/backtests/optimize-draft/' + bundle['draft_id']
        response = client.get(draft_url)
        assert response.status_code == 200, response.text
        draft = response.json()
        app.dependency_overrides[require_auth] = lambda: SimpleNamespace(user_id='another-user')
        assert client.get(draft_url).status_code == 404
        app.dependency_overrides[require_auth] = lambda: session
        again = client.get(draft_url).json()
        assert app.state.pb9_requests.active == 0
    config = draft['config']
    assert config == bundle['config']
    assert config['pbgui']['execution'] == 'vast'
    assert config['pbgui']['optimize_runtime']['convergence_config']['convergence_enabled']
    assert config['optimize']['iters'] == 20_000_000
    assert draft['override_configs'] == bundle['override_configs'] == row['observer_jobs'][0]['overrides']
    assert len(config['backtest']['scenarios']) == 4
    assert build_validation_plan(config)['holdout_scenarios'] == row['observer_holdouts']
    config['pbgui']['execution'] = 'local'
    assert again['config']['pbgui']['execution'] == 'vast'


@pytest.mark.parametrize('runtime', ['v8', 'v9'])
def test_deep_search_toolbar_single_selection_and_native_editor_handoff(runtime):
    """Real browser DOM controls retain selection and forward the exact bundle with overrides."""
    from pathlib import Path
    from javascript_checks import run_javascript
    root = Path(__file__).resolve().parents[1]
    source = (root/'frontend/js/pb8_loop_optimizer.js').read_text()
    start = source.index('    var compareActions=', source.index('  function userEvaluation('))
    toolbar = source[start:source.index('    if(saved.hide_duplicates)',start)]
    script = r'''
const assert=browserAssert;
function harness(selection,fail){
 const parent=document.createElement('div'),run={id:'loop'},round=null,state={navigationSeq:1},selected='loop';
 run.observer_jobs=[{operation:'a',kind:'observer_holdout',round:1},{operation:'b',kind:'observer_holdout',round:2}];
 const workflow={evaluation_views:{'loop:all':{selected:selection}}};
 const calls=[],errors=[];let location={href:'http://pbgui.test/nested/api/optimize-v8/main_page?loop_id=loop'};
 const API_BASE='/nested/api/optimize-v8';
 function persistWorkflow(){}
 function evaluationComparable(){return true;}
 function element(tag,text,cls){const el=document.createElement(tag);if(text)el.textContent=text;if(cls)el.className=cls;return el;}
 function button(parent,text,fn){const b=element('button',text);b.addEventListener('click',fn);parent.appendChild(b);return b;}
 function openEvaluationComparison(){}
 function updateReport(){}
 function toast(message){errors.push(message);}
 async function request(path,body){calls.push({path,body});if(fail)throw new Error('unavailable');return {draft_id:API_BASE.endsWith('v9')?'draft':undefined,config:{optimize:{bounds:{x:[1,5]}}},override_configs:{ADA:{x:1}},name:'selected_deep_search'};}
 async function fetch(path,options){calls.push({path,body:JSON.parse(options.body)});return {ok:true,json:async()=>({draft_id:'draft'})};}
'''.replace('optimize-v8', 'optimize-' + runtime) + toolbar + r'''
 return {parent,calls,errors,location};
}
const empty=harness([]);assert.ok(empty.parent.querySelector('#loop-evaluation-deep-search').disabled);
const multiple=harness(['a','b']);assert.ok(multiple.parent.querySelector('#loop-evaluation-deep-search').disabled);
const single=harness(['a']);assert.ok(!single.parent.querySelector('#loop-evaluation-deep-search').disabled);
assert.equal(single.parent.querySelector('#loop-evaluation-deep-search').textContent,'Optimize until stagnation');
single.parent.querySelector('#loop-evaluation-deep-search').click();
await new Promise(resolve=>setTimeout(resolve,0));
assert.equal(single.calls[0].path,'/loop/deep-search-config');assert.deepEqual(single.calls[0].body,{operation:'a'});
if(single.location.href.includes('/optimize-v9/')){assert.equal(single.calls.length,1);}else{
 assert.equal(single.calls[1].path,'/nested/api/backtest-v8/optimize-draft');
 assert.deepEqual(single.calls[1].body.override_configs,{ADA:{x:1}});
}
const target=new URL(single.location.href);assert.equal(target.searchParams.get('opt_draft_id'),'draft');assert.equal(target.searchParams.get('draft_name'),'selected_deep_search');
const failed=harness(['a'],true);failed.parent.querySelector('#loop-evaluation-deep-search').click();await new Promise(resolve=>setTimeout(resolve,0));
assert.ok(!failed.parent.querySelector('#loop-evaluation-deep-search').disabled);assert.deepEqual(failed.errors,['unavailable']);
'''.replace('backtest-v8', 'backtest-' + runtime)
    result=run_javascript(['-e','(async function(){'+script+'})()'],cwd=root,capture_output=True,text=True,timeout=15)
    assert result.returncode==0,result.stdout+result.stderr
