"""Configured native source bounds must distinguish early warmup from absent data."""
import asyncio
import copy
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from backend.ai import ai_market_data_tools as tools, ai_pb9_backtests
from backend.ai.ai_capabilities import AICapabilityService
from api import pb9_ohlcv_tools, pb8_ohlcv_runtime_helper as shared


def stamp(value):
    """Use exact UTC milliseconds for synthetic source boundaries."""
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp() * 1000)


@pytest.mark.parametrize('gap', [False, True])
def test_earliest_source_date_is_native_verified_and_preserves_requested_period(tmp_path, monkeypatch, gap):
    """A boundary-derived date is published as ready only after native coverage passes."""
    service = AICapabilityService(tmp_path / 'review')
    source = {'backtest': {'exchanges':['bybit'], 'start_date':'2025-01-04','end_date':'2026-12-31'}, 'bot':{}}
    before = copy.deepcopy(source)
    monkeypatch.setattr(ai_pb9_backtests, '_source', lambda svc,args: (args['resource'],{},copy.deepcopy(source)))
    monkeypatch.setattr(service, '_optimizer_api', lambda _: SimpleNamespace(native=SimpleNamespace(
        exchanges=lambda: {'backtest':['bybit']})))
    seen=[]
    def preflight(config, cancel):
        """Keep the exact native warmup and all-pair coverage authoritative."""
        seen.append(copy.deepcopy(config)); ready=config['backtest']['start_date']=='2025-01-05' and not gap
        return {'summary':{'overall_status':'legacy' if ready else 'blocked'},
                'request':{'warmup_minutes':43599},
                'configured_source_coverage':{'pair_count':2,'truncated':False,'pairs':[
                    {'coin':'HYPE','exchange':'bybit','first_timestamp_ms':stamp('2024-12-05'),'last_timestamp_ms':stamp('2027-01-01')},
                    {'coin':'BTC','exchange':'bybit','first_timestamp_ms':stamp('2019-01-01'),'last_timestamp_ms':stamp('2027-01-01')} ]}}
    monkeypatch.setattr(pb9_ohlcv_tools,'preflight',preflight)
    result=tools.backtest_readiness(service,{'resource':'pbgui://backtest/v9/'+'f'*32,'exchanges':['bybit']})['report']
    assert result['earliest_ready_start_date'] == (None if gap else '2025-01-05')
    assert result['start_date_candidate']['native_checked'] is True
    assert result['start_date_candidate']['start_date']=='2025-01-05'
    assert result['summary']['overall_status']=='blocked'
    assert source==before and len(seen)==2 and seen[1]['backtest']['start_date']=='2025-01-05'
    assert seen[1]['backtest']['end_date']=='2026-12-31'
    assert not service.proposals


def test_shared_preflight_exposes_complete_configured_source_bounds_without_download(tmp_path):
    """PB9's optional hook distinguishes an existing late source, including BTC."""
    source=tmp_path/'source';source.mkdir()
    config={'backtest':{'exchanges':['bybit'],'start_date':'2025-01-04','end_date':'2026-12-31',
                       'ohlcv_source_dir':str(source),'gap_tolerance_ohlcvs_minutes':0}}
    calls=[]
    class Manager:
        """Never expose network or data repair methods to the read-only fixture."""
        cc=None; markets={}
        def __init__(self,*args,**kwargs):pass
        async def load_markets(self):pass
        def has_coin(self,coin):return True
        def get_symbol(self,coin):return coin+'/USDT:USDT'
        def load_first_timestamp(self,coin):return 0
        async def aclose(self):pass
    def require(cfg,path):
        """Read an explicit fixture value."""
        for part in path.split('.'):cfg=cfg[part]
        return cfg
    async def format_coins(*args):pass
    def bounds(root,exchange,coin,symbol):
        """Return actual boundary times without altering any source file."""
        assert root==source and exchange=='bybit';calls.append(coin)
        return (stamp('2024-12-05' if coin=='HYPE' else '2019-01-01'),stamp('2027-01-01'))
    modules={'prepare_config':lambda c,**k:c,'require_config_value':require,'require_live_value':lambda *a:None,
        'format_end_date':lambda v:v,'date_to_ts':stamp,'ts_to_date':lambda t:datetime.fromtimestamp(t/1000,timezone.utc).isoformat(),
        'compute_backtest_warmup_minutes':lambda c:43599,'minimum_coin_age_days':lambda c:0,
        'approved_sources':lambda c:{'long':['HYPE']},'format_approved_ignored_coins':format_coins,
        'to_ccxt_exchange_id':lambda v:v,'to_standard_exchange_name':lambda v:v,'HLCVManager':Manager,
        'inspect_legacy_range':lambda **k:SimpleNamespace(all_days_present=False),
        'reference_coins':['BTC'],'source_coverage_bounds':bounds}
    result=asyncio.run(shared._build({'pb8_dir':str(tmp_path),'config':config},modules=modules))
    coverage=result['configured_source_coverage']
    assert coverage['pair_count']==2 and coverage['truncated'] is False
    assert sorted(calls)==['BTC','HYPE']
    hype=next(row for row in coverage['pairs'] if row['coin']=='HYPE')
    assert hype['first_timestamp_ms']==stamp('2024-12-05')
    assert 'source_starts_after_required_warmup' in hype['availability_issues']
    assert result['summary']['overall_status']=='blocked'


@pytest.mark.parametrize('problem', ['truncated','unknown_btc','pair_mismatch','end_before_start'])
def test_source_date_never_claims_ready_from_incomplete_bounds(tmp_path,monkeypatch,problem):
    """Incomplete or out-of-window source evidence cannot become an approved date."""
    service=AICapabilityService(tmp_path/'review')
    config={'backtest':{'exchanges':['bybit'],'start_date':'2025-01-04','end_date':'2026-12-31'},'bot':{}}
    pairs=[{'coin':'HYPE','first_timestamp_ms':stamp('2024-12-05'),'last_timestamp_ms':stamp('2027-01-01')},
           {'coin':'BTC','first_timestamp_ms':stamp('2019-01-01'),'last_timestamp_ms':stamp('2027-01-01')}]
    coverage={'pairs':pairs,'pair_count':2,'truncated':False}
    if problem=='truncated':coverage['truncated']=True
    if problem=='unknown_btc':pairs[1]['first_timestamp_ms']=None
    if problem=='pair_mismatch':coverage['pair_count']=3
    if problem=='end_before_start':config['backtest']['end_date']='2024-12-31'
    calls=[]
    def preflight(cfg,cancel):
        """No second native query may guess its way around unknown source evidence."""
        calls.append(cfg)
        return {'summary':{'overall_status':'blocked'},'request':{'warmup_minutes':43599},
                'configured_source_coverage':coverage}
    monkeypatch.setattr(pb9_ohlcv_tools,'preflight',preflight)
    report=tools._readiness_with_source_dates(config,SimpleNamespace())
    assert report['earliest_ready_start_date'] is None
    assert report['start_date_candidate']['native_checked'] is False
    assert len(calls)==1


def test_hype_source_bounds_use_native_coin_aliases_and_only_edge_days(tmp_path):
    """The shared boundary reader must retain HYPE aliases rather than BTC-only paths."""
    from backend.pb9.pb9_ohlcv_probe import _source_coin_bounds
    directory=tmp_path/'bybit/1m/HYPE';directory.mkdir(parents=True)
    for name in ['2024-12-05.npy','2024-12-05.npz','2025-01-01.npy','2027-01-01.npy']:
        (directory/name).write_bytes(b'unchanged')
    seen=[]
    class Frame(dict):
        """Supply a numeric boundary clock without a native runtime dependency."""
        empty=False
    def candidates(coin,symbol):
        """Native symbol identity and alias policy are the source of directory names."""
        assert coin=='HYPE' and symbol=='HYPE/USDT:USDT';return ['HYPE']
    def load(path,repair_duplicates_on_disk):
        """Never repair inputs or read an interior day to infer a boundary."""
        assert repair_duplicates_on_disk is False
        path=__import__('pathlib').Path(path);seen.append(path.name)
        value=stamp(path.stem)
        return Frame(timestamp=SimpleNamespace(min=lambda:value,max=lambda:value))
    modules={'to_standard_exchange_name':lambda x:x,'source_directory_candidates':candidates,'load_ohlcv_data':load}
    assert _source_coin_bounds(tmp_path,'bybit','HYPE','HYPE/USDT:USDT',modules)==(stamp('2024-12-05'),stamp('2027-01-01'))
    assert seen==['2024-12-05.npz','2027-01-01.npy']
