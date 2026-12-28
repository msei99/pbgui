"""Executable validation-draft contracts without runtime data or network access."""

from javascript_checks import run_javascript
from pathlib import Path


def test_validation_periods_overrides_and_source_immutability():
    """All modes preserve overrides and dates while producing standalone grouped jobs."""
    source = Path('frontend/js/pareto_validation.js').read_text()
    script = "const window={};\n" + source + r'''
const assert=browserAssert;
const config={backtest:{start_date:'2020-01-01',end_date:'2025-01-01',exchanges:['bybit'],suite_enabled:true,scenarios:[{label:'train',start_date:'2020-01-01',end_date:'2021-01-01'}]},bot:{long:{}},pbgui:{scenario_template:{template:'sweep_cycles'}}};
const detail={full_config:config,validation_holdouts:[{label:'holdout',start_date:'2024-01-01',end_date:'2025-01-01'}],override_configs:{'ETH.json':{bot:{long:{x:1}}}}};
const before=JSON.stringify(detail);
for(const [mode,count] of [['holdout_only',1],['full_timerange',1],['holdout_and_full_timerange',2],['all_timeranges',3]]) {
 const items=window.PBGuiParetoValidation.buildItems(detail,mode,'candidate','group');
 assert.equal(items.length,count);
 for(const item of items){
  assert.equal(item.preserve_timerange,true);
  assert.equal(item.preserve_exchanges,true);
  assert.deepEqual(item.override_configs,detail.override_configs);
  assert.equal(item.config.backtest.scenarios,undefined);
  assert.equal(item.config.pbgui.scenario_template,undefined);
  assert.equal(item.config.pbgui.backtest_result_group.id,'group');
 }
}
assert.equal(JSON.stringify(detail),before);
const items=window.PBGuiParetoValidation.buildItems(detail,'all_timeranges','c','g');
assert.equal(items[0].config.backtest.end_date,'2021-01-01');
assert.equal(items[1].config.backtest.start_date,'2024-01-01');
assert.equal(items[2].config.backtest.start_date,'2020-01-01');
const combined = {...config,config_version:'v9.1.0',backtest:{...config.backtest,exchanges:['bybit','hyperliquid'],starting_balance:100000}};
const win = detail.validation_holdouts[0];
const windows = [{...win, label:'first',exchanges:['bybit'],coins:['HYPE'],ignored_coins:['ETH'],
  coin_sources:{HYPE:'bybit'},overrides:{'backtest.starting_balance':50000}},
  {...win, label:'second',exchanges:['hyperliquid']},{...win,label:'holdout_bybit'}];
const batch=window.PBGuiParetoValidation.buildItems({full_config:combined,validation_holdouts:windows},'holdout_and_full_timerange','c','g');
assert.deepEqual(batch.map(x=>x.config.backtest.exchanges),[['bybit'],['hyperliquid'],['bybit','hyperliquid'],['bybit','hyperliquid']]);
assert.deepEqual(batch[0].config.bot.short.universe.approved_coins,['HYPE']);
assert.deepEqual(batch[0].config.bot.long.universe.ignored_coins,['ETH']);
assert.equal(batch[0].config.backtest.starting_balance,50000);
assert.equal(batch[3].config.backtest.starting_balance,100000);
assert.equal(batch[0].config.backtest.coin_sources.HYPE,'bybit');
assert.equal(combined.bot.long.universe,undefined);
assert.throws(()=>window.PBGuiParetoValidation.applyWindow(combined,{exchanges:[]}),/exchanges/);
assert.throws(()=>window.PBGuiParetoValidation.applyWindow(combined,{overrides:{'backtest.exchanges':['bybit']}}),/override/);
assert.throws(()=>window.PBGuiParetoValidation.buildItems({...detail,validation_holdouts:[]},'holdout_only','c','g'),/Holdout/);
assert.throws(()=>window.PBGuiParetoValidation.buildItems({...detail,override_error:'missing'},'full_timerange','c','g'),/Override/);
assert.throws(()=>window.PBGuiParetoValidation.buildItems(detail,'invalid','c','g'),/mode/);
'''
    run_javascript(['-e',script],check=True,capture_output=True,text=True)


def test_explorer_help_belongs_to_labels():
    """Action clicks remain free of help while validation guidance stays available."""
    import re

    html = Path('frontend/v7_pareto_explorer.html').read_text()
    assert not re.search(r'<button\b[^>]*\bdata-tip=', html)
    assert re.search(r'<label for="explorer-validation-mode"><span[^>]*data-tip=', html)
