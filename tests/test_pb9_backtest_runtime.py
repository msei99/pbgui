"""PB9 source provenance and environment rules for the shared independent runner."""
import hashlib
import json
import os
from pathlib import Path
import subprocess

import pytest

from backend.pb9.pb9_backtest_runtime import launch_environment, publish_result_source, source_identity


@pytest.fixture
def source(tmp_path):
    """Create a hermetic native source identity without importing fixture modules."""
    root=tmp_path/'source';(root/'src/config').mkdir(parents=True)
    (root/'src/config/schema.py').write_text('CONFIG_SCHEMA_VERSION = "v9.0.0"\n')
    (root/'src/passivbot_version.py').write_text('__version__ = "8.2.0.dev0"\n')
    (root/'src/other.py').write_text('value = 1\n')
    env={key:value for key,value in os.environ.items() if not key.startswith('GIT_')}
    env.update(GIT_CONFIG_GLOBAL=os.devnull,GIT_CONFIG_NOSYSTEM='1')
    def git(*args):
        """Never use a user's signing or repository overrides in this fixture."""
        return subprocess.run(['git','-C',str(root),'-c','user.name=Test','-c','user.email=test@example.invalid',
                               '-c','commit.gpgsign=false',*args],env=env,check=True,capture_output=True)
    git('init');git('add','.');git('commit','-m','fixture')
    return root


def test_full_source_changes_cannot_keep_a_clean_commit_identity(source):
    """A modified non-metadata file invalidates exact backtest source provenance."""
    assert source_identity(source)['generation']=='pb9'
    (source/'.api-keys.json.pbgui-merge.lock').write_text('')
    assert source_identity(source)['commit']
    (source/'src/other.py').write_text('value = 2\n')
    with pytest.raises(RuntimeError,match='local changes'):
        source_identity(source)


def test_launch_environment_drops_credentials_and_python_injection(monkeypatch):
    """Native backtests receive only explicitly allowed locale/runtime variables."""
    for key in ('PYTHONPATH','PYTHONHOME','PYTHONUSERBASE','ANTHROPIC_API_KEY','EXCHANGE_API_SECRET'):
        monkeypatch.setenv(key,'must-not-propagate')
    env=launch_environment('/separate/venv/bin/python')
    assert all(key not in env for key in ('PYTHONPATH','PYTHONHOME','PYTHONUSERBASE','ANTHROPIC_API_KEY','EXCHANGE_API_SECRET'))
    assert env['PATH'].startswith('/separate/venv/bin'+os.pathsep)


def test_result_source_publication_preserves_exact_authored_snapshot(tmp_path):
    """Result-owned source remains available after the queue records are cleared."""
    queue=tmp_path/'data/bt_v9_queue';queue.mkdir(parents=True)
    result=tmp_path/'data/bt_v9_results/sample/job/binance/result';result.mkdir(parents=True)
    (result/'analysis.json').write_text('{}')
    config={'config_version':'v9.0.0','bot':{'long':{'enabled':True},'short':{}},
            'backtest':{'base_dir':str(tmp_path/'data/bt_v9_results/sample/job')}}
    raw=(json.dumps(config,indent=4)+'\n').encode()
    snapshot=queue/'job.config.json';snapshot.write_bytes(raw)
    record={'runtime':'pb9','schema':'v9.0.0','commit':'a'*40,'package_version':'8.2.0.dev0',
            'snapshot_sha256':hashlib.sha256(raw).hexdigest(),'filename':'job'}
    (queue/'job.json').write_text(json.dumps(record))
    publish_result_source(snapshot)
    snapshot.unlink();(queue/'job.json').unlink()
    assert (result/'pbgui.source.json').read_bytes()==raw
    assert json.loads((result/'pbgui.provenance.json').read_text())==record
    assert (result/'pbgui.source.json').stat().st_mode&0o777==0o600


def test_changed_snapshot_cannot_publish_false_result_provenance(tmp_path):
    """Publication must recheck the hash after native execution, not only before it."""
    queue=tmp_path/'data/bt_v9_queue';queue.mkdir(parents=True)
    snapshot=queue/'job.config.json';snapshot.write_text('{}')
    (queue/'job.json').write_text(json.dumps({'snapshot_sha256':'a'*64}))
    with pytest.raises(RuntimeError,match='snapshot changed'):
        publish_result_source(snapshot)


def test_offline_market_metadata_references_shared_files_without_copy(tmp_path):
    """PBGui public metadata is read through a link; source bytes/inodes stay unchanged."""
    from backend.pb9.pb9_backtest_runtime import prepare_market_metadata
    data=tmp_path/'coindata';(data/'bybit').mkdir(parents=True)
    path=data/'bybit/ccxt_markets.json';path.write_text(json.dumps({'HYPE':{'symbol':'HYPE/USDT:USDT'}}))
    before=path.read_bytes();inode=path.stat().st_ino
    work=tmp_path/'work';work.mkdir()
    prepare_market_metadata(work,{'backtest':{'offline':True,'exchanges':['bybit'],'ohlcv_source_dir':'/shared/ohlcv'}},data,tmp_path/'no-bot')
    linked=work/'caches/bybit/markets.json'
    assert linked.is_symlink() and linked.samefile(path)
    assert path.read_bytes()==before and path.stat().st_ino==inode
    assert not (tmp_path/'no-bot').exists()


def test_offline_listing_metadata_uses_one_existing_versioned_bundle(tmp_path):
    """Native listing proof files are referenced together, not fabricated from local candle dates."""
    from backend.pb9.pb9_backtest_runtime import prepare_market_metadata
    native=tmp_path/'native';cache=native/'caches';(cache/'bybit').mkdir(parents=True)
    (cache/'bybit/markets.json').write_text(json.dumps({'HYPE':{'symbol':'HYPE/USDT:USDT'}}))
    names=['first_ohlcv_timestamps_unified.version','first_ohlcv_timestamps_unified.json',
           'first_ohlcv_timestamps_unified_exchange_specific.json','first_ohlcv_timestamps_unified_exchange_specific_symbols.json']
    for name in names:(cache/name).write_text('2' if name.endswith('.version') else '{}')
    work=tmp_path/'work';work.mkdir()
    prepare_market_metadata(work,{'backtest':{'offline':True,'exchanges':['bybit']}},tmp_path/'no-coindata',native)
    for name in names:assert (work/'caches'/name).samefile(cache/name)


@pytest.mark.parametrize('online', [False,True])
def test_metadata_links_are_never_given_to_online_writers(tmp_path,online):
    """Online jobs obtain their own cache; unavailable offline metadata fails before launch."""
    from backend.pb9.pb9_backtest_runtime import prepare_market_metadata
    work=tmp_path/'work';work.mkdir()
    config={'backtest':{'offline':not online,'exchanges':['bybit']}}
    if online:prepare_market_metadata(work,config,tmp_path/'missing',tmp_path/'native')
    else:
        with pytest.raises(ValueError,match='Offline market metadata missing for bybit'):
            prepare_market_metadata(work,config,tmp_path/'missing',tmp_path/'native')
    assert not (work/'caches').exists()


def test_shared_metadata_links_and_traversal_are_rejected(tmp_path):
    """Only server-selected regular cache files and canonical exchange names are accepted."""
    from backend.pb9.pb9_backtest_runtime import prepare_market_metadata
    source=tmp_path/'coindata';(source/'bybit').mkdir(parents=True)
    outside=tmp_path/'outside.json';outside.write_text(json.dumps({'HYPE':{'symbol':'HYPE/USDT:USDT'}}))
    (source/'bybit/ccxt_markets.json').symlink_to(outside)
    work=tmp_path/'work';work.mkdir()
    for exchange in ['../bybit','bybit']:
        with pytest.raises(ValueError):prepare_market_metadata(work,{'backtest':{'offline':True,'exchanges':[exchange]}},source,tmp_path/'native')


@pytest.mark.parametrize('offline,has_native', [(False,False),(True,False),(True,True)])
def test_execution_offline_metadata_uses_only_persistent_native_cache(tmp_path,offline,has_native):
    """Offline execution reads its own inputs and never creates shared metadata links."""
    from backend.pb9.pb9_backtest_runtime import require_cached_market_metadata
    repo=tmp_path/'pb9';repo.mkdir()
    config={'backtest':{'offline':offline,'exchanges':['bybit']}}
    if has_native:
        target=repo/'caches/bybit/markets.json';target.parent.mkdir(parents=True)
        target.write_text(json.dumps({'HYPE/USDT:USDT':{'symbol':'HYPE/USDT:USDT'}}))
    before={str(p.relative_to(repo)):p.read_bytes() for p in repo.rglob('*') if p.is_file()}
    if offline and not has_native:
        with pytest.raises(ValueError,match='PB9 cache'):require_cached_market_metadata(repo,config)
    else:require_cached_market_metadata(repo,config)
    assert {str(p.relative_to(repo)):p.read_bytes() for p in repo.rglob('*') if p.is_file()}==before


def test_offline_seed_is_atomic_and_native_cache_wins(tmp_path):
    """Concurrent launches may only create one native file and never replace it."""
    from concurrent.futures import ThreadPoolExecutor
    from backend.pb9.pb9_backtest_runtime import require_cached_market_metadata
    repo = tmp_path / 'pb9'
    repo.mkdir()
    source = tmp_path / 'coins/binance/ccxt_markets.json'
    source.parent.mkdir(parents=True)
    source.write_text('{"BTC": {"symbol":"BTC/USDT:USDT"}}')
    config = {'backtest': {'offline': True, 'exchanges': ['binance']}}
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda _: require_cached_market_metadata(repo, config, tmp_path / 'coins'), range(8)))
    target = repo / 'caches/binance/markets.json'
    assert not target.is_symlink() and target.read_bytes() == source.read_bytes()
    assert target.stat().st_mode & 0o777 == 0o600
    source.write_text('{"ETH":{"symbol":"ETH/USDT:USDT"}}')
    require_cached_market_metadata(repo, config, tmp_path / 'coins')
    assert 'BTC' in target.read_text()


@pytest.mark.parametrize('bad', ['source_link', 'bad_json', 'bad_symbol', 'target_link', 'parent_link', 'existing'])
def test_offline_seed_rejects_unsafe_or_invalid_inputs(tmp_path, bad):
    """Links and existing invalid files must fail closed without writes outside the cache."""
    from backend.pb9.pb9_backtest_runtime import require_cached_market_metadata
    repo = tmp_path / 'pb9'
    repo.mkdir()
    source = tmp_path / 'coins/binance/ccxt_markets.json'
    source.parent.mkdir(parents=True)
    public = tmp_path / 'public'
    public.write_text('{"BTC":{"symbol":"BTC/USDT:USDT"}}')
    target = repo / 'caches/binance/markets.json'
    if bad == 'source_link':
        source.symlink_to(public)
    else:
        source.write_text({'bad_json': '{', 'bad_symbol': '{"BTC":{"symbol":1}}'}.get(bad, public.read_text()))
    if bad == 'parent_link':
        (repo / 'caches').symlink_to(tmp_path)
    elif bad in ('target_link', 'existing'):
        target.parent.mkdir(parents=True)
        if bad == 'target_link':
            target.symlink_to(public)
        else:
            target.write_text('invalid')
    with pytest.raises(ValueError, match='PB9 cache'):
        require_cached_market_metadata(repo, {'backtest': {'offline': True, 'exchanges': ['binance']}}, tmp_path / 'coins')
    assert not (tmp_path / 'binance').exists()
    if bad == 'target_link':
        assert target.is_symlink()
    elif bad == 'existing':
        assert target.read_text() == 'invalid'
    else:
        assert not target.exists()
