"""Offline regressions for the November PB9 issue batch, with isolated fixtures."""

import ast
import copy
import hashlib
import json
import os
import shlex
from datetime import datetime, timezone

import pytest
from fastapi import HTTPException

from api import backtest_v7, backtest_v8, backtest_v9, cluster as cluster_api
from backend.pb9.pb9_config import PB9ConfigError
from backend.pb9.pb9_config_helper import _HelperError, check_inline_config
from tests.test_api_pb9_files import library, endpoint, _post
from tests.test_backtest_v9_api import native
from tests.test_optimize_v9_api import native_optimizer
from tests.test_v9_instances import run_api, remote_run, _save
from tests.test_pb9_run_cluster import cluster, _upsert, NODE_A
from tests.test_cluster_api import snapshot_reads


@pytest.mark.parametrize('coin', ['ETH\n', '\tETH\r\n', 'BTC, ETH\n'])
def test_coin_list_surrounding_whitespace_is_valid(coin):
    """Pasted formatting is accepted without accepting embedded controls or files."""
    check_inline_config({'config_version': 'v9.0.0', 'approved_coins': [coin]})


@pytest.mark.parametrize('coin', ['BT\x01C', 'BTC\x1f', 'BTC\x7f', 'coins.json\n', '../BTC\n'])
def test_coin_list_controls_and_references_stay_rejected(coin):
    """Whitespace tolerance cannot weaken the native no-file boundary."""
    with pytest.raises(_HelperError):
        check_inline_config({'config_version': 'v9.0.0', 'approved_coins': [coin]})


def test_delete_corrupt_library_file_checks_exact_revision_without_native(library, monkeypatch):
    """An unreadable config is deletable, while stale bytes and traversal are rejected."""
    library.root.mkdir(parents=True, mode=0o700)
    from api import pb9
    monkeypatch.setattr(pb9, '_read_paths', lambda: {key: '' for key in pb9._PATH_KEYS})
    path = library.root / 'retired.json'
    path.write_bytes(b'{invalid development config')
    path.chmod(0o600)
    revision = hashlib.sha256(path.read_bytes()).hexdigest()
    assert _post(library, 'delete', {'name': 'retired.json', 'revision': '0' * 64}).status_code == 409
    assert path.exists()
    assert _post(library, 'delete', {'name': '../retired.json', 'revision': revision}).status_code == 422
    assert _post(library, 'delete', {'name': 'retired.json', 'revision': revision}).status_code == 200
    assert not path.exists() and not library.native


def test_delete_library_symlink_never_removes_external_target(library):
    """The delete route uses the same no-follow boundary even for unreadable files."""
    library.root.mkdir(parents=True, mode=0o700)
    target = library.root.parent / 'outside.json'
    target.write_text('synthetic protected file')
    link = library.root / 'link.json'
    link.symlink_to(target)
    revision = hashlib.sha256(target.read_bytes()).hexdigest()
    response = _post(library, 'delete', {'name': 'link.json', 'revision': revision})
    assert response.status_code == 503
    assert link.is_symlink() and target.read_text() == 'synthetic protected file'


@pytest.mark.parametrize('kind', ['pb9_instances', 'pb9_tombstones'])
def test_next_version_includes_cluster_history(remote_run, monkeypatch, kind):
    """The save preview includes instance and tombstone versions even without backups."""
    from master import cluster_state
    s = remote_run
    monkeypatch.setattr(cluster_state, 'read_materialized_state', lambda root: {'desired_state': {kind: {'fixture': {'version': '10'}}}})
    result = s.client.get('/api/v9/instances/fixture/next-version')
    assert result.status_code == 200, result.text
    assert result.json()['next_version'] == 11


def test_version_preview_does_not_guess_when_cluster_state_is_unreadable(remote_run, monkeypatch):
    """A failed history read stays actionable instead of suggesting a stale version."""
    from master import cluster_state
    def unavailable(root):
        """Model invalid persisted state without reading any production files."""
        raise ValueError('synthetic invalid state')
    monkeypatch.setattr(cluster_state, 'read_materialized_state', unavailable)
    response = remote_run.client.get('/api/v9/instances/fixture/next-version')
    assert response.status_code == 409 and 'reconciliation' in response.json()['detail']


def test_unadopted_delete_does_not_publish_for_unrelated_cluster(run_api, monkeypatch):
    """Deleting a local prototype never asks Cluster to remove a same-named peer."""
    from api import v9_instances
    s = run_api
    assert _save(s).status_code == 200
    from master import cluster_state
    root = s.root / 'data/cluster'
    root.mkdir(parents=True)
    (root / 'node_id').write_text('synthetic-node')
    (root / 'cluster_id').write_text('synthetic-cluster')
    monkeypatch.setattr(cluster_state, 'read_materialized_state', lambda root: {
        'desired_state': {'pb9_instances': {'unrelated': {'version': '10'}}}})
    monkeypatch.setattr(v9_instances, '_cluster_context', lambda *args: pytest.fail('Local delete entered Cluster publication'))
    assert s.client.delete('/api/v9/instances/fixture').status_code == 200


def test_forced_mode_uses_fast_activation_and_requests_fallback_sync(remote_run):
    """Emergency mode changes do not wait solely for the periodic sync timer."""
    s = remote_run
    assert _save(s).status_code == 200
    s.activations.clear()
    response = s.client.post('/api/v9/instances/fixture/forced-mode', json={'mode': 'panic'})
    assert response.status_code == 200, response.text
    assert len(s.activations) == 1
    assert (s.root / 'data/cluster/sync_request').exists()


def test_managed_delete_requests_immediate_cluster_sync(remote_run, monkeypatch):
    """A signed tombstone triggers sync rather than waiting for the polling interval."""
    from api import v9_instances
    from master.cluster_state import load_operations
    s = remote_run
    assert _save(s).status_code == 200
    config = s.client.get('/api/v9/instances/fixture/config').json()['config']
    config['pbgui']['enabled_on'] = 'disabled'
    assert _save(s, config).status_code == 200
    marker = s.root / 'data/cluster/sync_request'
    marker.unlink(missing_ok=True)
    monkeypatch.setattr(v9_instances, '_assert_stopped', lambda *args: None)
    assert s.client.delete('/api/v9/instances/fixture').status_code == 200
    assert marker.exists()
    assert load_operations(s.root / 'data/cluster')[-1]['op'] == 'DELETE_PB9_INSTANCE'


@pytest.mark.parametrize('bad', [{'result_version': 99, 'config': {}}, {'result_version': 1, 'config': []}])
def test_archived_bad_envelope_returns_422(native, monkeypatch, bad):
    """Archive version and result resolution both reject invalid records as client errors."""
    root = native[2] / 'archives'
    result = root / 'fixture'
    result.mkdir(parents=True)
    (result / 'config.json').write_text(json.dumps(bad))
    (result / 'analysis.json').write_text('{}')
    monkeypatch.setattr(backtest_v7, '_archives_dir', lambda: root)
    monkeypatch.setattr(backtest_v8, '_data_dir', lambda: native[2])
    monkeypatch.setattr(backtest_v8, '_results_root', lambda: native[2] / 'local-v8')
    for read in (lambda: backtest_v7._archived_backtest_version(result, root),
                 lambda: backtest_v7._resolve_result_dir(result, allow_pbgui=False, allow_legacy=False),
                 lambda: backtest_v8._resolve_result_dir(str(result), allow_legacy=False)):
        with pytest.raises(HTTPException) as error:
            read()
        assert error.value.status_code == 422


def test_result_listing_skips_one_invalid_envelope(native):
    """A corrupt row cannot hide an adjacent readable native result."""
    source, _, _ = native
    root = backtest_v9._root('results')
    paths = []
    for name, config in [('good', source), ('bad', {'result_version': 99, 'config': {}})]:
        directory = root / name / 'combined/run'
        directory.mkdir(parents=True)
        backtest_v9._write(directory / 'config.json', config)
        backtest_v9._write(directory / 'analysis.json', {})
        paths.append(directory / 'analysis.json')
    rows = backtest_v9._summaries(paths)
    assert len(rows) == 1 and rows[0]['config_name'] == 'good'


def test_managed_bad_result_envelope_returns_422(native):
    """Managed result resolution has the same client-error boundary as archives."""
    directory = backtest_v9._root('results') / 'broken/combined/run'
    directory.mkdir(parents=True)
    backtest_v9._write(directory / 'config.json', {'result_version': 99, 'config': {}})
    with pytest.raises(HTTPException) as error:
        backtest_v7._resolve_managed_backtest_result(str(directory), 'v9')
    assert error.value.status_code == 422


@pytest.mark.parametrize('enabled', [True, False])
@pytest.mark.parametrize('config_file', [True, False])
def test_checkpoint_recovers_real_native_result_artifacts(native_optimizer, enabled, config_file):
    """PB9 result-v1 envelopes work from config.json or the native MessagePack stream."""
    engine, metadata, _ = native_optimizer
    directory = engine._results_root() / 'checkpoint-fixture'
    directory.mkdir(parents=True)
    config = copy.deepcopy(metadata['template'])
    config['optimize']['write_all_results'] = enabled
    record = {'result_version': 1, 'config': config, 'provenance': {}}
    (directory / 'checkpoint.pkl').write_bytes(b'fixture; never unpickled')
    (directory / 'all_results.bin').write_bytes(engine.msgpack.packb(record, use_bin_type=True))
    if config_file:
        (directory / 'config.json').write_text(json.dumps(record))
    result = engine._checkpoint_resume_readiness(directory)
    assert result['ready'] is enabled, result
    assert result['config']['config_version'] == 'v9.0.0'
    if not enabled:
        assert any('write_all_results' in reason for reason in result['reasons'])


@pytest.mark.parametrize('backend', ['gpu', 'pymoo'])
@pytest.mark.parametrize('execution', ['local', 'vast'])
def test_native_queue_blocks_known_inception_before_any_launch(native_optimizer, monkeypatch, backend, execution):
    """Both CPU and GPU jobs fail before dispatch with an actionable safe date."""
    from api import pb9_ohlcv_tools
    engine, metadata, _ = native_optimizer
    config = copy.deepcopy(metadata['template'])
    config['backtest']['offline'] = True
    config['optimize']['backend'] = backend
    config.setdefault('pbgui', {})['execution'] = execution
    monkeypatch.setattr(engine, 'load_ini_section', lambda section: {'use_pbgui_market_data': 'False'})
    monkeypatch.setattr(pb9_ohlcv_tools, 'preflight', lambda *args: {
        'start_date_validation': {'valid': False, 'required_start_date': '2025-01-17'}})
    with pytest.raises(HTTPException) as error:
        engine.add_to_queue({'name': 'too-early', 'config': config}, session=None)
    assert error.value.status_code == 422 and '2025-01-17' in error.value.detail
    assert not list(engine._queue_dir().glob('*.json'))


@pytest.mark.parametrize('use_pbgui', [True, False])
def test_online_queue_admission_does_not_probe_exchanges(native_optimizer, monkeypatch, use_pbgui):
    """Online acquisition is deferred to launch; queue admission does no OHLCV work."""
    from api import pb9_ohlcv_tools
    engine, metadata, _ = native_optimizer
    config = copy.deepcopy(metadata['template'])
    config['backtest']['offline'] = False
    original = copy.deepcopy(config)
    monkeypatch.setattr(engine, 'load_ini_section', lambda section: {'use_pbgui_market_data': str(use_pbgui)})
    monkeypatch.setattr(pb9_ohlcv_tools, 'preflight', lambda *a: pytest.fail('Online queue admission started an exchange probe'))
    engine._validate_queue_config(config)
    assert config == original
    engine.native.cancel.set()
    with pytest.raises(PB9ConfigError, match='helper_cancelled'):
        engine.native.validate_start_date(config)


@pytest.mark.parametrize('use_pbgui', [True, False])
def test_queue_preflight_projects_actual_source_without_changing_snapshot(native_optimizer, monkeypatch, use_pbgui):
    """The date check uses the source the local launcher would inject."""
    engine, metadata, _ = native_optimizer
    config = copy.deepcopy(metadata['template'])
    config['backtest'].pop('ohlcv_source_dir', None)
    original = copy.deepcopy(config)
    seen = []
    monkeypatch.setattr(engine, 'load_ini_section', lambda section: {'use_pbgui_market_data': str(use_pbgui)})
    monkeypatch.setattr(engine.native, 'validate_start_date', lambda value: seen.append(value))
    engine._validate_queue_config(config)
    assert config == original
    assert seen[0]['backtest'].get('ohlcv_source_dir') == (str(engine.PBGDIR / 'candles') if use_pbgui else None)


@pytest.mark.parametrize('error', [PB9ConfigError('helper_timeout'), PB9ConfigError('ohlcv_metadata_missing'), HTTPException(503, 'fixture busy')])
def test_inconclusive_inception_probe_does_not_reject_queue(native_optimizer, monkeypatch, error):
    """Unknown metadata cannot establish a deterministic warmup failure."""
    from api import pb9_ohlcv_tools
    def unavailable(*args):
        """Model an advisory probe failure after normal native config validation."""
        raise error
    monkeypatch.setattr(pb9_ohlcv_tools, 'preflight', unavailable)
    engine, metadata, _ = native_optimizer
    metadata['template']['backtest']['offline'] = True
    assert engine.native.validate_start_date(metadata['template'])['start_date_validation']['valid'] is None


@pytest.mark.parametrize('error', [PB9ConfigError('helper_cancelled'), HTTPException(422, 'invalid source')])
def test_inception_probe_preserves_cancellation_and_source_rejection(native_optimizer, monkeypatch, error):
    """Advisory metadata handling never bypasses Stop or the path boundary."""
    from api import pb9_ohlcv_tools
    def rejected(*args):
        """Keep this test independent of native subprocesses and real sources."""
        raise error
    monkeypatch.setattr(pb9_ohlcv_tools, 'preflight', rejected)
    engine, metadata, _ = native_optimizer
    metadata['template']['backtest']['offline'] = True
    with pytest.raises(type(error)):
        engine.native.validate_start_date(metadata['template'])


@pytest.mark.parametrize('other_timestamp,purpose,other_exchange,btc_traded,expected', [
    (0, '', 'bybit', True, None),
    (1, '', 'bybit', True, True),
    (1733403300000, '', 'bybit', True, False),
    (1, 'BTC reference', 'bybit', False, False),
    (1, 'BTC reference', 'bybit', True, True),
    (1, '', 'hyperliquid', True, True),
])
def test_native_warmup_partial_unknown_and_reference_admission(other_timestamp, purpose, other_exchange, btc_traded, expected):
    """A usable or unknown trading pair rescues its dataset; reference rows do not."""
    from api.pb8_ohlcv_runtime_helper import _inception_warmup_validation
    first = int(datetime(2024, 12, 5, 12, 55, tzinfo=timezone.utc).timestamp() * 1000)
    effective = int(datetime(2024, 12, 5, 7, 59, tzinfo=timezone.utc).timestamp() * 1000)
    rows = {'HYPE': [{'coin': 'HYPE', 'requested_exchange': 'bybit', '_available_start_ts': first}],
            'BTC': [{'coin': 'BTC', 'requested_exchange': other_exchange, '_available_start_ts': other_timestamp, 'purpose': purpose}]}
    report = _inception_warmup_validation(rows, effective, 60001,
        lambda value: datetime.fromtimestamp(value / 1000, timezone.utc).isoformat(),
        trading_coins={'HYPE', 'BTC'} if btc_traded else {'HYPE'})
    assert report['valid'] is expected
    assert report['required_start_date'] == ('2025-01-17' if expected is False else None)


def test_native_warmup_suite_uses_only_each_datasets_trading_universe():
    """A covered coin outside a Suite dataset cannot conceal its failed warmup."""
    from api.pb8_ohlcv_runtime_helper import _inception_warmup_validation
    rows = {'HYPE': [{'coin': 'HYPE', 'requested_exchange': 'bybit', '_available_start_ts': 200}],
            'BTC': [{'coin': 'BTC', 'requested_exchange': 'bybit', '_available_start_ts': 1}]}
    report = _inception_warmup_validation(rows, 100, 0, lambda value: '2025-01-17',
        trading_coins={'BTC', 'HYPE'}, dataset_requirements={'bybit': {'coins': ['HYPE']}})
    assert report['valid'] is False and report['blocked_datasets'] == ['bybit']


def test_explicit_source_does_not_run_advisory_inception_probe(native_optimizer, monkeypatch):
    """Default local queues keep their established native source admission without a redundant helper."""
    from api import pb9_ohlcv_tools
    engine, metadata, _ = native_optimizer
    config = copy.deepcopy(metadata['template'])
    config['backtest']['ohlcv_source_dir'] = str(engine.PBGDIR / 'candles')
    monkeypatch.setattr(pb9_ohlcv_tools, 'preflight', lambda *args: pytest.fail('Explicit source ran download inception probe'))
    assert engine.native.validate_start_date(config)['start_date_validation']['valid'] is None


def test_cluster_node_with_pb9_assignment_cannot_be_removed(monkeypatch):
    """Even stopped native assignments must be reassigned before removing their host."""
    snapshot = {'identity': {'node_id': 'local'}, 'cluster_nodes': {'nodes': {
        'remote': {'node_id': 'remote', 'sync_mode': 'disabled', 'sync_enabled': False}}},
        'desired_state': {'pb9_instances': {'native': {'assigned_host': 'remote'}}}}
    monkeypatch.setattr(cluster_api, '_load_cluster_snapshot', lambda: snapshot)
    monkeypatch.setattr(cluster_api, 'append_operation', lambda *args: pytest.fail('Removed an assigned node'))
    with pytest.raises(HTTPException) as error:
        cluster_api.remove_cluster_node('remote', session=None)
    assert error.value.status_code == 400 and 'PB9' in error.value.detail


def test_cluster_status_counts_and_desired_rows_include_pb9(snapshot_reads, monkeypatch):
    """PB9 conflicts and tombstones remain visible in the public Cluster summaries."""
    original = cluster_api._load_cluster_snapshot
    def snapshot():
        """Add native fixture maps to the otherwise real temporary snapshot."""
        value = original()
        value['desired_state']['pb9_instances'] = {'fixture': {'conflicted': True}}
        value['desired_state']['pb9_tombstones'] = {'old': {'version': '3'}}
        return value
    monkeypatch.setattr(cluster_api, '_load_cluster_snapshot', snapshot)
    counts = cluster_api.get_status(session=None)['counts']
    assert counts['pb9_instances'] == counts['pb9_tombstones'] == counts['conflicts'] == 1
    rows = cluster_api.get_desired_state(session=None)
    assert rows['pb9_instances'][0]['instance'] == 'fixture'
    assert rows['pb9_tombstones'][0]['instance'] == 'old'


@pytest.mark.parametrize('managed,loaded,pb9,expected', [
    (True, False, False, 'missing_desired_state'),
    (True, True, False, 'missing_instance'),
    (False, True, True, 'not_configured'),
])
def test_monitor_gate_respects_local_adoption(tmp_path, managed, loaded, pb9, expected):
    """The exact embedded collector mirrors PBRun for missing and local-only instances."""
    from master.async_monitor import INSTANCE_COLLECT_SCRIPT
    tree = ast.parse(INSTANCE_COLLECT_SCRIPT[len('python3 -u -c "\n'):-2])
    gate = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == '_cluster_gate_status')
    namespace = {'os': os, 'json': json}
    exec(compile(ast.Module(body=[gate], type_ignores=[]), '<isolated-pb9-gate>', 'exec'), namespace)
    (tmp_path / 'pbgui.json').write_text(json.dumps({'cluster_managed': managed}))
    state = {'configured': True, 'desired_loaded': loaded, 'pb9_configured': pb9,
             'cluster_id': 'fixture', 'desired_cluster_id': 'fixture', 'pb9_instances': {}, 'pb9_tombstones': {}}
    result = namespace['_cluster_gate_status']('fixture', str(tmp_path), 1, state, 'pb9_instances', 'pb9_tombstones')
    assert result['cluster_gate'] == expected
    assert result['blocked'] is managed


def test_embedded_monitor_survives_real_shell_argument_quoting():
    """Both consumers pass one complete collector script to python3 through a shell."""
    from master.async_monitor import INSTANCE_COLLECT_SCRIPT
    script = INSTANCE_COLLECT_SCRIPT[len('python3 -u -c "\n'):-2]
    assert '"' not in script
    command = shlex.split(INSTANCE_COLLECT_SCRIPT)
    assert command[:3] == ['python3', '-u', '-c'] and len(command) == 4
    ast.parse(command[3])
    assert command[3].strip() == script.strip()


def test_running_bundle_update_preserves_open_log_inode(cluster, monkeypatch):
    """A remote config update remains possible while PBRun owns the running process."""
    from backend.cluster import cluster_sync_command as sync
    _upsert(cluster)
    sync.run_command(cluster, NODE_A, 'materialize-v9')
    target = cluster.parent / 'run_v9/fixture'
    log = target / 'passivbot.log'
    log.write_text('before\n')
    with log.open('a') as handle:
        inode = os.fstat(handle.fileno()).st_ino
        _upsert(cluster, version=2, parent=1, enabled='disabled')
        monkeypatch.setattr(sync, '_pb9_process_references', lambda path: True)
        result = sync.run_command(cluster, NODE_A, 'materialize-v9')
        assert result['ok'] and result['counts']['written_files'] == 2
        handle.write('after\n'); handle.flush()
        assert log.stat().st_ino == inode
        assert log.read_text() == 'before\nafter\n'
    from master.cluster_state import append_operation
    append_operation(cluster, 'DELETE_PB9_INSTANCE', {'instance': 'fixture', 'version': '3'})
    from tests.test_pb8_cluster_sync import _write_manifest
    native = {'config_version': 'v9.0.0', 'live': {'account': {'user': 'another'}}}
    gui = {'runtime': 'pb9', 'cluster_managed': True, 'version': 1, 'enabled_on': 'node-a'}
    digest = _write_manifest(cluster, {'config.json': json.dumps(native).encode(), 'pbgui.json': json.dumps(gui).encode()})
    append_operation(cluster, 'UPSERT_PB9_CONFIG', {'instance': 'another', 'version': '1', 'parent_version': '0',
        'assigned_host': NODE_A, 'desired_state': 'running', 'config_manifest_hash': digest})
    result = sync.run_command(cluster, NODE_A, 'materialize-v9')
    assert result['ok'] and result['deferred'][0]['instance'] == 'fixture' and target.exists()
    assert result['materialization_pending'] is True
    assert (target.parent / 'another/config.json').is_file()
