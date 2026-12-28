"""Offline regression coverage for the cloud worker's missing-inception failure."""

import gzip
import hashlib
import json
from pathlib import Path
import shlex
import sys
from types import SimpleNamespace

import pytest

from backend.vast import vast_inception as inception
from setup.vast_gpu_benchmark import inception_cache as receiver
from setup.vast_gpu_benchmark.cloud_worker import safe_path
from backend.vast.vast_provider import VastError
from backend.vast.vast_transfer import WorkerConnection


def snapshot():
    """Return a complete PB8 resolver-v2 snapshot for both selected venues."""
    return {'version': 2, 'files': dict(zip(inception.CACHE_FILES, (
        {'SOL': 1600041600000},
        {'SOL': {'binanceusdm': 1600041600000, 'bybit': 1634256000000}},
        {'SOL': {'binanceusdm': 'SOL/USDT:USDT', 'bybit': 'SOL/USDT:USDT'}},
    )))}


def test_required_markets_uses_only_exported_mapped_perpetuals(tmp_path):
    """Export paths select the existing mapping, never ad-hoc symbol guessing."""
    folder = tmp_path / 'binance'
    folder.mkdir()
    (folder / 'mapping.json').write_text(json.dumps([
        {'coin': 'SOL', 'ccxt_symbol': 'SOL/USDT:USDT', 'quote': 'USDT', 'swap': True, 'linear': True},
        {'coin': 'SOL', 'ccxt_symbol': 'SOL/USDT', 'quote': 'USDT', 'swap': False, 'linear': False}]))
    manifest = {'files': [{'path': 'ohlcv/binance/1m/SOL_USDT:USDT/2024-01-01.npy'},
                          {'path': 'ohlcv/binance/1m/SOL_USDT:USDT/2024-01-02.npy'}]}
    assert inception.required_markets(manifest, tmp_path) == {'binance': {'SOL': 'SOL/USDT:USDT'}}
    (folder / 'mapping.json').write_text('[]')
    with pytest.raises(VastError, match='Missing or ambiguous'):
        inception.required_markets(manifest, tmp_path)


def test_receiver_installs_all_cache_files_and_version(tmp_path):
    """The unified cache alone is insufficient; exchange and symbol caches accompany it."""
    source = tmp_path / 'utils.py'
    source.write_text('FIRST_OHLCV_TIMESTAMPS_CACHE_VERSION = 2\n')
    data = snapshot()
    raw = json.dumps(data).encode()
    receiver.install(tmp_path, raw, hashlib.sha256(raw).hexdigest(), safe_path, source)
    cache = tmp_path / 'output/caches'
    for name, content in data['files'].items():
        assert json.loads((cache / name).read_text()) == content
        assert (cache / name).stat().st_mode & 0o777 == 0o600
    assert (cache / 'first_ohlcv_timestamps_unified.version').read_text() == '2'
    assert json.loads((cache / 'binance/first_timestamps.json').read_text()) == {'SOL': 1600041600000}
    assert json.loads((cache / 'bybit/first_timestamps.json').read_text()) == {'SOL': 1634256000000}
    assert (cache / 'bybit/first_timestamps.json').stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize('failure', ['version', 'checksum', 'symbols', 'timestamp'])
def test_invalid_snapshot_is_rejected_before_writing(tmp_path, failure):
    """Incomplete or incompatible metadata must not publish a usable cache version."""
    source = tmp_path / 'utils.py'
    source.write_text('FIRST_OHLCV_TIMESTAMPS_CACHE_VERSION = 2\n')
    data = snapshot()
    if failure == 'version':
        data['version'] = 1
    if failure == 'symbols':
        data['files'][inception.CACHE_FILES[2]]['SOL'].pop('bybit')
    if failure == 'timestamp':
        data['files'][inception.CACHE_FILES[1]]['SOL']['bybit'] = 0
    raw = json.dumps(data).encode()
    with pytest.raises(ValueError):
        receiver.install(tmp_path, raw, 'bad' if failure == 'checksum' else hashlib.sha256(raw).hexdigest(), safe_path, source)
    assert not (tmp_path / 'output').exists()


def test_local_inception_requires_matching_cached_symbols(tmp_path, monkeypatch):
    """Use only matching local PB8 entries and reject stale symbol identities."""
    cache = tmp_path / 'caches'
    cache.mkdir()
    data = snapshot()
    (cache / 'first_ohlcv_timestamps_unified.version').write_text('2')
    for name, value in data['files'].items():
        (cache / name).write_text(json.dumps(value))
    monkeypatch.setattr(inception, 'pb8dir', lambda: str(tmp_path))
    markets = {'bybit': {'SOL': 'SOL/USDT:USDT'}}
    result = inception.load_local_inception(markets)
    assert result['files'][inception.CACHE_FILES[0]] == {'SOL': 1634256000000}
    assert result['files'][inception.CACHE_FILES[1]] == {'SOL': {'bybit': 1634256000000}}
    with pytest.raises(VastError, match='missing or outdated for bybit/SOL'):
        inception.load_local_inception({'bybit': {'SOL': 'OTHER/USDT:USDT'}})


def test_stage_transfers_verified_snapshot_without_changing_input(tmp_path, monkeypatch):
    """Old queued jobs receive a separate runtime cache rather than a rewritten bundle."""
    monkeypatch.setattr(inception, 'required_markets', lambda *args: {'bybit': {'SOL': 'SOL/USDT:USDT'}})
    monkeypatch.setattr(inception, 'load_local_inception', lambda markets: snapshot())
    source = tmp_path / 'utils.py'
    source.write_text('FIRST_OHLCV_TIMESTAMPS_CACHE_VERSION = 2\n')
    def command(value, stdin, **kwargs):
        """Validate the transmitted bytes with the real receiver function."""
        raw = gzip.decompress(stdin.read())
        receiver.install(tmp_path, raw, shlex.split(value)[-1], safe_path, source)
    connection = SimpleNamespace(identifier='a'*32, remote_root='/work/pbgui/jobs/' + 'a'*32,
        store=SimpleNamespace(read=lambda *args: {'files': []}), command=command)
    inception.stage_inception(connection)
    assert (tmp_path / 'output/caches/first_ohlcv_timestamps_unified.version').exists()
    assert not (tmp_path / 'input').exists()


@pytest.mark.parametrize('failure', [False, True])
def test_start_requires_inception_before_remote_launch(monkeypatch, failure):
    """A missing inception snapshot prevents the optimizer command from being sent."""
    connection = object.__new__(WorkerConnection)
    connection.identifier = 'a'*32
    connection.remote_root = '/work/pbgui/jobs/' + 'a'*32
    connection.store = SimpleNamespace(read=lambda *args: {})
    calls = []
    monkeypatch.setattr('backend.vast.vast_market_cache.stage_public_markets', lambda conn: calls.append('markets'))
    def prepare(conn):
        """Record inception staging and optionally fail before any remote optimizer starts."""
        calls.append('inception')
        if failure:
            raise VastError('Missing first candle', 422)
    monkeypatch.setattr(inception, 'stage_inception', prepare)
    connection.command = lambda *args, **kwargs: calls.append('run')
    if failure:
        with pytest.raises(VastError, match='Missing first candle'):
            connection.start()
        assert calls == ['markets', 'inception']
    else:
        connection.start()
        assert calls == ['markets', 'inception', 'run']


def test_preflight_resolves_every_missing_exported_coin_locally(tmp_path, monkeypatch):
    """A prepared job repairs arbitrary missing pairs before a rental, not a fixed coin list."""
    cache = tmp_path / 'caches'
    cache.mkdir()
    (cache / 'first_ohlcv_timestamps_unified.version').write_text('2')
    (cache / inception.CACHE_FILES[1]).write_text(json.dumps({
        'BTC': {'hyperliquid': 1609977600000},
        'SHIB': {'hyperliquid': 1640995200000},
    }))
    (cache / inception.CACHE_FILES[2]).write_text(json.dumps({
        'BTC': {'hyperliquid': 'BTC/USDC:USDC'},
        'SHIB': {'hyperliquid': 'OLD/USDC:USDC'},
    }))
    monkeypatch.setattr(inception, 'pb8dir', lambda: str(tmp_path))
    interpreter = tmp_path / 'pb8-python'
    interpreter.symlink_to(sys.executable)
    monkeypatch.setattr(inception, 'pb8venv', lambda: str(interpreter))
    requests = []

    def resolver(argv, **kwargs):
        """Return local PB8 results for exactly the missing pairs."""
        assert argv[0] == str(interpreter)
        assert argv[1] == '-I'
        assert kwargs['cwd'] == str(tmp_path)
        requests.append(json.loads(kwargs['input'])['markets'])
        return SimpleNamespace(returncode=0, stdout=json.dumps({'hyperliquid': {
            'DOGE': {'timestamp': 1640995200000, 'symbol': 'DOGE/USDC:USDC'},
            'SHIB': {'timestamp': 1640995200000, 'symbol': 'SHIB/USDC:USDC'},
        }}))

    monkeypatch.setattr(inception.subprocess, 'run', resolver)
    markets = {'hyperliquid': {
        'BTC': 'BTC/USDC:USDC', 'DOGE': 'DOGE/USDC:USDC', 'SHIB': 'SHIB/USDC:USDC',
    }}
    result = inception.ensure_local_inception(markets)
    assert requests == [{'hyperliquid': {'DOGE': 'DOGE/USDC:USDC', 'SHIB': 'SHIB/USDC:USDC'}}]
    assert set(result['files'][inception.CACHE_FILES[1]]) == {'BTC', 'DOGE', 'SHIB'}
    inception.ensure_local_inception(markets)
    assert len(requests) == 1


def test_preflight_rejects_mismatched_local_result_without_cache_write(tmp_path, monkeypatch):
    """A resolver symbol mismatch cannot publish metadata or permit rental."""
    cache = tmp_path / 'caches'
    cache.mkdir()
    (cache / 'first_ohlcv_timestamps_unified.version').write_text('2')
    for name in inception.CACHE_FILES[1:]:
        (cache / name).write_text('{}')
    monkeypatch.setattr(inception, 'pb8dir', lambda: str(tmp_path))
    monkeypatch.setattr(inception, 'pb8venv', lambda: '/usr/bin/python3')
    monkeypatch.setattr(inception.subprocess, 'run', lambda *args, **kwargs: SimpleNamespace(
        returncode=0, stdout=json.dumps({'hyperliquid': {
            'DOGE': {'timestamp': 1640995200000, 'symbol': 'OTHER/USDC:USDC'},
        }})))
    with pytest.raises(VastError, match='matching first candle for hyperliquid/DOGE'):
        inception.ensure_local_inception({'hyperliquid': {'DOGE': 'DOGE/USDC:USDC'}})
    for name in inception.CACHE_FILES[1:]:
        assert (cache / name).read_text() == '{}'


@pytest.mark.parametrize('runtime', ['pb8', 'pb9'])
def test_local_helper_uses_temporary_cache_and_machine_readable_output(tmp_path, runtime):
    """The PB8 subprocess writes only under a temporary directory before PBGui validates it."""
    import subprocess
    import sys

    pb8 = tmp_path / runtime
    source = pb8 / 'src'
    source.mkdir(parents=True)
    (source / 'procedures.py').write_text('''
import json
from pathlib import Path
async def get_first_timestamps_unified(coins, exchange=None):
    print('PB8 progress')
    root = Path('caches')
    root.mkdir(exist_ok=True)
    (root / 'first_ohlcv_timestamps_unified.version').write_text('2')
    (root / 'first_ohlcv_timestamps_unified_exchange_specific.json').write_text(
        json.dumps({coin: {exchange: 1640995200000} for coin in coins}))
    (root / 'first_ohlcv_timestamps_unified_exchange_specific_symbols.json').write_text(
        json.dumps({coin: {exchange: f'{coin}/USDC:USDC'} for coin in coins}))
''')
    helper = Path(__file__).resolve().parents[1] / 'setup/vast_gpu_benchmark/resolve_local_inception.py'
    completed = subprocess.run(
        [sys.executable, '-I', str(helper)], cwd=pb8,
        input=json.dumps({'repo_dir': str(pb8), 'runtime': runtime, 'markets': {'hyperliquid': {'DOGE': 'DOGE/USDC:USDC'}}}),
        text=True, capture_output=True, timeout=10, check=True,
    )
    assert json.loads(completed.stdout) == {'hyperliquid': {
        'DOGE': {'timestamp': 1640995200000, 'symbol': 'DOGE/USDC:USDC'},
    }}
    assert not (pb8 / 'caches').exists()


def _fresh_runtime(tmp_path, monkeypatch, runtime='pb8'):
    """Bind both runtime slots to distinct disposable sources and interpreter paths."""
    from configparser import ConfigParser
    pb8 = tmp_path / 'pb8'
    pb9 = tmp_path / 'pb9'
    pb8.mkdir(exist_ok=True)
    pb9.mkdir(exist_ok=True)
    settings = ConfigParser()
    settings.read_dict({'main': {'pb9dir': str(pb9), 'pb9venv': str(pb9 / 'bin/python')}})
    monkeypatch.setattr(inception, 'pb8dir', lambda: str(pb8))
    monkeypatch.setattr(inception, 'pb8venv', lambda: str(pb8 / 'bin/python'))
    monkeypatch.setattr(inception, 'load_ini_snapshot', lambda: settings)
    return pb9 if runtime == 'pb9' else pb8


def _resolved(markets):
    """Return exact mapping-bound results without contacting an exchange."""
    return SimpleNamespace(returncode=0, stdout=json.dumps({
        exchange: {coin: {'timestamp': 1640995200000, 'symbol': symbol}
                   for coin, symbol in coins.items()} for exchange, coins in markets.items()}))


@pytest.mark.parametrize('runtime', ['pb8', 'pb9'])
@pytest.mark.parametrize('partial', ['absent', 'json_without_version', 'version_without_symbols'])
def test_first_build_resolves_before_publishing_metadata(tmp_path, monkeypatch, runtime, partial):
    """Fresh and interrupted builds use the selected resolver, never empty proof files."""
    source = _fresh_runtime(tmp_path, monkeypatch, runtime)
    cache = source / 'caches'
    if partial != 'absent':
        cache.mkdir()
        (cache / inception.CACHE_FILES[1]).write_text('{"UNVERIFIED":{"bybit":1640995200000}}')
        if partial == 'version_without_symbols':
            (cache / 'first_ohlcv_timestamps_unified.version').write_text('2')
    calls, writes = [], []
    write = inception.atomic_write_private_text
    def record_write(path, content):
        """Record the cache commit order while retaining real atomic writes."""
        writes.append(path.name)
        write(path, content)
    monkeypatch.setattr(inception, 'atomic_write_private_text', record_write)
    def resolve(argv, **kwargs):
        """Check source, interpreter and isolation before returning real-shaped metadata."""
        request = json.loads(kwargs['input'])
        assert argv[:2] == [str(source / 'bin/python'), '-I']
        assert kwargs['cwd'] == request['repo_dir'] == str(source)
        assert request['runtime'] == runtime
        assert not (cache / inception.CACHE_FILES[2]).exists()
        calls.append(request)
        return _resolved(request['markets'])
    monkeypatch.setattr(inception.subprocess, 'run', resolve)
    markets = {'bybit': {'SOL': 'SOL/USDT:USDT'}}
    result = inception.ensure_local_inception(markets, runtime=runtime)
    assert result['files'][inception.CACHE_FILES[0]] == {'SOL': 1640995200000}
    assert (cache / 'first_ohlcv_timestamps_unified.version').read_text() == '2'
    for name in inception.CACHE_FILES:
        assert 'UNVERIFIED' not in json.loads((cache / name).read_text())
        assert (cache / name).stat().st_mode & 0o777 == 0o600
    assert inception.load_local_inception(markets, runtime=runtime) == result
    assert inception.ensure_local_inception(markets, runtime=runtime) == result
    assert len(calls) == 1
    assert writes == [*inception.CACHE_FILES, 'first_ohlcv_timestamps_unified.version']
    other = tmp_path / ('pb8' if runtime == 'pb9' else 'pb9')
    assert not (other / 'caches').exists()


@pytest.mark.parametrize('fault', ['wrong_version', 'bad_json', 'bad_shape', 'null', 'symlink'])
def test_corrupt_cache_stays_an_error_without_resolver(tmp_path, monkeypatch, fault):
    """Incomplete metadata is recoverable; corrupt or incompatible metadata is not."""
    cache = _fresh_runtime(tmp_path, monkeypatch) / 'caches'
    cache.mkdir()
    version = cache / 'first_ohlcv_timestamps_unified.version'
    version.write_text('1' if fault == 'wrong_version' else '2')
    specific = cache / inception.CACHE_FILES[1]
    specific.write_text({'bad_json': '{', 'bad_shape': '{"SOL":[]}', 'null': 'null'}.get(fault, '{}'))
    (cache / inception.CACHE_FILES[2]).write_text('{}')
    if fault == 'symlink':
        specific.unlink()
        target = tmp_path / 'outside.json'
        target.write_text('{}')
        specific.symlink_to(target)
    monkeypatch.setattr(inception.subprocess, 'run', lambda *a, **kw: pytest.fail('Corrupt metadata reached resolver'))
    with pytest.raises(VastError, match='invalid or incompatible'):
        inception.ensure_local_inception({'bybit': {'SOL': 'SOL/USDT:USDT'}})
    assert version.read_text() == ('1' if fault == 'wrong_version' else '2')


@pytest.mark.parametrize('failure', ['process', 'symbol', 'timestamp'])
def test_failed_first_resolution_never_publishes_proof(tmp_path, monkeypatch, failure):
    """A failed or mismatched resolver cannot authorize rental on a fresh installation."""
    cache = _fresh_runtime(tmp_path, monkeypatch) / 'caches'
    def resolve(*args, **kwargs):
        """Return one bounded failure from the isolated native resolver."""
        if failure == 'process':
            return SimpleNamespace(returncode=1, stdout='')
        item = {'timestamp': 1640995200000, 'symbol': 'SOL/USDT:USDT'}
        item['symbol' if failure == 'symbol' else 'timestamp'] = 'WRONG' if failure == 'symbol' else 0
        return SimpleNamespace(returncode=0, stdout=json.dumps({'bybit': {'SOL': item}}))
    monkeypatch.setattr(inception.subprocess, 'run', resolve)
    with pytest.raises(VastError, match='no Vast rental started'):
        inception.ensure_local_inception({'bybit': {'SOL': 'SOL/USDT:USDT'}})
    assert not (cache / 'first_ohlcv_timestamps_unified.version').exists()
    assert not any((cache / name).exists() for name in inception.CACHE_FILES)


def test_concurrent_first_resolutions_merge_disjoint_markets(tmp_path, monkeypatch):
    """Both callers resolve outside the lock, then retain each other's verified additions."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    cache = _fresh_runtime(tmp_path, monkeypatch) / 'caches'
    barrier = Barrier(2)
    def resolve(*args, **kwargs):
        """Require both independent resolvers to overlap before either publishes."""
        request = json.loads(kwargs['input'])
        barrier.wait(timeout=5)
        return _resolved(request['markets'])
    monkeypatch.setattr(inception.subprocess, 'run', resolve)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(inception.ensure_local_inception, {'bybit': {coin: coin + '/USDT:USDT'}})
                   for coin in ('SOL', 'BTC')]
        results = [future.result(timeout=10) for future in futures]
    assert len(results) == 2
    for name in inception.CACHE_FILES:
        assert set(json.loads((cache / name).read_text())) == {'SOL', 'BTC'}


def test_reader_waits_for_first_publisher_transaction(tmp_path, monkeypatch):
    """A second preparer waits through JSON-before-version publication and reuses it."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    _fresh_runtime(tmp_path, monkeypatch)
    writing, release, entered = Event(), Event(), Event()
    write = inception.atomic_write_private_text
    calls = []
    def resolve(*args, **kwargs):
        """Only one resolver should be needed for the same market."""
        calls.append(1)
        return _resolved(json.loads(kwargs['input'])['markets'])
    def paused(path, content):
        """Pause at the exact partial-publication state from PR 529's race."""
        write(path, content)
        if path.name == inception.CACHE_FILES[1]:
            writing.set()
            assert release.wait(5)
    def second():
        """Signal scheduling before attempting to inspect the locked metadata."""
        entered.set()
        return inception.ensure_local_inception({'bybit': {'SOL': 'SOL/USDT:USDT'}})
    monkeypatch.setattr(inception.subprocess, 'run', resolve)
    monkeypatch.setattr(inception, 'atomic_write_private_text', paused)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(inception.ensure_local_inception, {'bybit': {'SOL': 'SOL/USDT:USDT'}})
        try:
            assert writing.wait(5)
            following = pool.submit(second)
            assert entered.wait(5)
            assert not following.done()
        finally:
            release.set()
        assert first.result(timeout=10) == following.result(timeout=10)
    assert calls == [1]


@pytest.mark.parametrize('resolve_missing', [True, False])
def test_mixed_queue_preflight_keeps_runtime_ownership(tmp_path, monkeypatch, resolve_missing):
    """Rental preflight cannot silently consult PB8 metadata for a PB9 job."""
    from backend.vast import vast_queue
    markets = {'bybit': {'SOL': 'SOL/USDT:USDT'}}
    monkeypatch.setattr(inception, 'required_markets', lambda *a: markets)
    monkeypatch.setattr('backend.vast.vast_market_cache._load_local_markets', lambda *a: {
        'bybit': {'markets': {'SOL/USDT:USDT': {}}}})
    calls = []
    def check(required, *, runtime='pb8'):
        """Observe the generation passed to either read-only or resolving preflight."""
        assert required == markets
        calls.append(runtime)
    monkeypatch.setattr(inception, 'ensure_local_inception' if resolve_missing else 'load_local_inception', check)
    store = SimpleNamespace(read=lambda *a: {'files': []})
    rows = [{'id': str(index), 'exchanges': ['bybit'], 'runtime': runtime}
            for index, runtime in enumerate(('pb8', 'pb9'))]
    vast_queue.preflight_local_metadata(store, rows, resolve_missing=resolve_missing)
    assert calls == ['pb8', 'pb9']


def test_missing_pb9_runtime_never_falls_back_to_pb8(tmp_path, monkeypatch):
    """PB9 configuration failures remain explicit even when the PB8 slot exists."""
    from configparser import ConfigParser
    _fresh_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(inception, 'load_ini_snapshot', ConfigParser)
    monkeypatch.setattr(inception.subprocess, 'run', lambda *a, **kw: pytest.fail('Unexpected fallback'))
    with pytest.raises(VastError, match='Local PB9 runtime is unavailable'):
        inception.ensure_local_inception({'bybit': {'SOL': 'SOL/USDT:USDT'}}, runtime='pb9')


def test_complete_unversioned_entries_are_not_promoted(tmp_path, monkeypatch):
    """Even matching unversioned symbols and timestamps must be resolved again."""
    cache = _fresh_runtime(tmp_path, monkeypatch) / 'caches'
    cache.mkdir()
    (cache / inception.CACHE_FILES[1]).write_text('{"SOL":{"bybit":1600041600000}}')
    (cache / inception.CACHE_FILES[2]).write_text('{"SOL":{"bybit":"SOL/USDT:USDT"}}')
    calls = []
    def resolve(*args, **kwargs):
        """Replace untrusted but plausible dates with validated resolver output."""
        markets = json.loads(kwargs['input'])['markets']
        calls.append(markets)
        return _resolved(markets)
    monkeypatch.setattr(inception.subprocess, 'run', resolve)
    result = inception.ensure_local_inception({'bybit': {'SOL': 'SOL/USDT:USDT'}})
    assert calls == [{'bybit': {'SOL': 'SOL/USDT:USDT'}}]
    assert result['files'][inception.CACHE_FILES[0]] == {'SOL': 1640995200000}


def test_interrupted_update_invalidates_previous_version_marker(tmp_path, monkeypatch):
    """An old v2 marker cannot authenticate a partially replaced multi-file cache."""
    source = _fresh_runtime(tmp_path, monkeypatch)
    cache = source / 'caches'
    cache.mkdir()
    (cache / 'first_ohlcv_timestamps_unified.version').write_text('2')
    for name in inception.CACHE_FILES:
        (cache / name).write_text('{}')
    write = inception.atomic_write_private_text
    def fail(path, content):
        """Interrupt publication after a complete JSON replacement."""
        if path.name == inception.CACHE_FILES[2]:
            raise OSError('synthetic write failure')
        write(path, content)
    monkeypatch.setattr(inception.subprocess, 'run', lambda *a, **kw: _resolved(json.loads(kw['input'])['markets']))
    monkeypatch.setattr(inception, 'atomic_write_private_text', fail)
    markets = {'bybit': {'SOL': 'SOL/USDT:USDT'}}
    with pytest.raises(VastError, match='could not be published'):
        inception.ensure_local_inception(markets)
    assert not (cache / 'first_ohlcv_timestamps_unified.version').exists()
    with pytest.raises(VastError, match='missing, invalid or incompatible'):
        inception.load_local_inception(markets)
    monkeypatch.setattr(inception, 'atomic_write_private_text', write)
    assert inception.ensure_local_inception(markets)['version'] == 2


def test_legacy_pb9_staging_uses_pb9_metadata(monkeypatch):
    """A legacy PB9 bundle without a frozen snapshot never reads the PB8 slot."""
    monkeypatch.setattr(inception, 'required_markets', lambda *a: {'bybit': {'SOL': 'SOL/USDT:USDT'}})
    seen = []
    def read(markets, *, runtime='pb8'):
        """Return an isolated metadata snapshot for the requested generation."""
        seen.append(runtime)
        return snapshot()
    monkeypatch.setattr(inception, 'load_local_inception', read)
    connection = SimpleNamespace(identifier='a'*32, remote_root='/work/pbgui/jobs/' + 'a'*32,
        store=SimpleNamespace(read=lambda identifier, *path: {'files': []} if path else {'runtime': 'pb9'}),
        command=lambda *a, **kw: None)
    inception.stage_inception(connection)
    assert seen == ['pb9']
