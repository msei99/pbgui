"""Native inheritance, Cluster identity/generation and PB8 rejection regressions."""
import io
import copy
import json
import queue
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from api import v8_instances as v8, v9_instances as v9
from backend.pb8 import pb8_config
from master.cluster_state import ClusterStateError, append_operation, ensure_local_identity, load_operations, rebuild_materialized_state
from test_cluster_state import _init_cluster, NODE_A, NODE_B, HASH_A, HASH_B
from test_pbrun_pb8 import _write_pb8_instance, _runner, pbrun
from test_v9_instances import run_api, _save


@pytest.mark.parametrize('explicit_add', [False, True])
def test_bootstrap_membership_has_local_names(tmp_path, explicit_add):
    """The first signed PB9 operation publishes usable local host metadata."""
    root = _init_cluster(tmp_path)
    if explicit_add:
        append_operation(root, 'ADD_NODE', {'node_id':NODE_A, 'role':'master'})
    append_operation(root, 'UPSERT_PB9_CONFIG', {'instance':'fixture', 'version':'1',
        'parent_version':'0', 'assigned_host':NODE_A, 'desired_state':'stopped',
        'config_manifest_hash':HASH_A})
    node = rebuild_materialized_state(root)['cluster_nodes']['nodes'][NODE_A]
    assert node['pbname'] == node['hostname'] == 'magicnuc1'


@pytest.mark.parametrize('explicit_zero', [False, True])
def test_native_import_and_result_draft_transport_preserves_sparse_risk(run_api, explicit_zero):
    """Prepare, shared Run handoff, Save and Load never materialize inherited risk overrides."""
    state = run_api
    source = copy.deepcopy(state.config)
    source['bot']['global']['risk'] = {'total_wallet_exposure_limit_ratio':2.}
    source['bot']['long'] = {'enabled':True, 'risk':{'max_positions':1}}
    if explicit_zero:
        source['bot']['long']['risk']['total_wallet_exposure_limit_ratio'] = 0.
    prepared = state.client.post('/api/v9/editor/prepare', json={'config':source})
    assert prepared.status_code == 200, prepared.text
    assert prepared.json()['config']['bot'] == source['bot']
    created = state.client.post('/api/v9/draft', json={'config':prepared.json()['config']})
    assert created.status_code == 200, created.text
    loaded = state.client.get('/api/v9/draft/' + created.json()['draft_id'])
    assert loaded.status_code == 200, loaded.text
    assert loaded.json()['config']['bot'] == source['bot']
    saved = _save(state, loaded.json()['config'])
    assert saved.status_code == 200, saved.text
    assert state.client.get('/api/v9/instances/fixture/config').json()['config']['bot'] == source['bot']
    assert _save(state, saved.json()['config'], expected_version=1).status_code == 200
    backup = state.client.post('/api/v9/backups/fixture/1/draft')
    assert backup.status_code == 200, backup.text
    backup_draft = state.client.get('/api/v9/draft/' + backup.json()['draft_id'])
    assert backup_draft.json()['config']['bot'] == source['bot']


def test_signed_state_repairs_old_nameless_membership_without_changing_capabilities(tmp_path):
    """Metadata healing cannot grant credential capability or change sync policy."""
    root = _init_cluster(tmp_path)
    append_operation(root, 'ADD_NODE', {'node_id':NODE_A, 'role':'master',
        'state_replica':True, 'credential_capable':False, 'sync_mode':'outbound_only'})
    append_operation(root, 'UPDATE_NODE', {'node_id':NODE_A, 'pbname':'', 'hostname':''})
    config = {'instance':'fixture', 'version':'1', 'parent_version':'0', 'assigned_host':NODE_A,
              'desired_state':'stopped', 'config_manifest_hash':HASH_A}
    append_operation(root, 'UPSERT_PB9_CONFIG', config)
    node = rebuild_materialized_state(root)['cluster_nodes']['nodes'][NODE_A]
    assert node['pbname'] == node['hostname'] == 'magicnuc1'
    assert node['credential_capable'] is False
    assert node['sync_mode'] == 'outbound_only'
    assert node['role'] == 'master' and node['state_replica'] is True
    repairs = [op for op in load_operations(root) if op['op'] == 'UPDATE_NODE' and op.get('pbname')]
    assert len(repairs) == 1
    assert not {'role', 'state_replica', 'credential_capable', 'credential_protocol_version'} & repairs[0].keys()
    append_operation(root, 'UPSERT_PB9_CONFIG', {**config, 'version':'2', 'parent_version':'1'})
    assert len([op for op in load_operations(root) if op['op'] == 'UPDATE_NODE' and op.get('pbname')]) == 1


def test_backfill_local_names_preserves_membership_and_is_idempotent(tmp_path):
    """An old local record gets one signed metadata update without widening trust."""
    root = tmp_path / 'cluster'
    identity = ensure_local_identity(root, pbname='', node_id=NODE_A)
    append_operation(root, 'UPDATE_NODE', {'node_id':NODE_A, 'sync_mode':'outbound_only', 'enabled':True})
    rebuild_materialized_state(root)
    v8._ensure_node_record(NODE_A, 'local-master', 'master', identity, cluster_root=root)
    nodes = rebuild_materialized_state(root)['cluster_nodes']['nodes']
    assert nodes[NODE_A]['pbname'] == nodes[NODE_A]['hostname'] == 'local-master'
    assert nodes[NODE_A]['sync_mode'] == 'outbound_only'
    assert nodes[NODE_A]['enabled'] is True
    count = len(load_operations(root))
    v8._ensure_node_record(NODE_A, 'local-master', 'master', identity, cluster_root=root)
    assert len(load_operations(root)) == count


@pytest.mark.parametrize('explicit_add', [False, True])
def test_current_local_label_wins_over_birth_name_on_bootstrap(tmp_path, explicit_add):
    """A caller supplying the verified current hostname cannot bootstrap an obsolete alias."""
    root = _init_cluster(tmp_path)
    if explicit_add:
        append_operation(root, 'ADD_NODE', {'node_id':NODE_A, 'role':'master'}, local_pbname='renamed')
    append_operation(root, 'UPSERT_PB9_CONFIG', {'instance':'fixture', 'version':'1',
        'parent_version':'0', 'assigned_host':NODE_A, 'desired_state':'stopped',
        'config_manifest_hash':HASH_A}, local_pbname='renamed')
    node = rebuild_materialized_state(root)['cluster_nodes']['nodes'][NODE_A]
    assert node['pbname'] == node['hostname'] == 'renamed'


def test_renamed_local_node_is_not_offered_as_a_remote_target(run_api):
    """Stable local identity takes precedence over an obsolete membership label in host options."""
    state = run_api
    root = state.root / 'data/cluster'
    ensure_local_identity(root, pbname='old-node', node_id=NODE_A)
    append_operation(root, 'ADD_NODE', {'node_id':NODE_A, 'role':'master', 'pbname':'old-node'})
    state.monkeypatch.setattr(v9, '_local_capability', lambda *_: {'pb9_capable':True, 'config_schema':'v9.0.0'})
    result = v9._op_hosts({}, None, None)
    assert result['hosts'] == ['disabled', 'node']
    assert set(result['host_capabilities']) == {'node'}


@pytest.mark.parametrize('restriction', [{'enabled':False}, {'state_replica':False}])
def test_nameless_inactive_membership_cannot_repair_itself_or_publish(tmp_path, restriction):
    """Name recovery never reactivates a replica or permits rejected credential operations."""
    root = _init_cluster(tmp_path)
    append_operation(root, 'ADD_NODE', {'node_id':NODE_A, 'role':'master'})
    append_operation(root, 'UPDATE_NODE', {'node_id':NODE_A, 'pbname':'', 'hostname':'', **restriction})
    before = load_operations(root)
    with pytest.raises(ClusterStateError):
        append_operation(root, 'WRITER_FREEZE_ACK', {'freeze_generation':1, 'node_id':NODE_A, 'frozen':True})
    assert load_operations(root) == before


@pytest.mark.parametrize('restriction', [{'enabled':False}, {'state_replica':False}])
def test_api_node_repair_skips_inactive_nameless_membership(tmp_path, restriction):
    """PB8's optional label backfill preserves its old no-op on inactive membership."""
    root = _init_cluster(tmp_path)
    identity = ensure_local_identity(root)
    append_operation(root, 'ADD_NODE', {'node_id':NODE_A, 'role':'master'})
    append_operation(root, 'UPDATE_NODE', {'node_id':NODE_A, 'pbname':'', 'hostname':'', **restriction})
    rebuild_materialized_state(root)
    before = load_operations(root)
    v8._ensure_node_record(NODE_A, 'renamed', 'master', identity, cluster_root=root)
    assert load_operations(root) == before


@pytest.mark.parametrize('action', ['enable', 'delete'])
@pytest.mark.parametrize('stale_name', ['', 'old-node'])
def test_nameless_local_membership_allows_verified_stopped_http_actions(run_api, action, stale_name):
    """Real Run HTTP saves/deletes recover old local metadata without bypassing stop checks."""
    state = run_api
    root = state.root / 'data/cluster'
    ensure_local_identity(root, pbname='old-node', node_id=NODE_A)
    state.monkeypatch.setattr(v8, '_ensure_pb8_cluster_rollout_ready', lambda *a, **k: None)
    state.monkeypatch.setattr(v9, '_remote_rows', lambda *_: {})
    state.monkeypatch.setattr(v9, '_last_active_host', lambda *_: {})
    assert _save(state).status_code == 200
    append_operation(root, 'UPDATE_NODE', {'node_id':NODE_A, 'pbname':stale_name, 'hostname':stale_name})
    assert rebuild_materialized_state(root)['cluster_nodes']['nodes'][NODE_A]['pbname'] == stale_name
    if action == 'enable':
        config = copy.deepcopy(state.config)
        config['pbgui']['enabled_on'] = 'node'
        response = _save(state, config, expected_version=1)
    else:
        response = state.client.delete('/api/v9/instances/fixture')
    assert response.status_code == 200, response.text
    materialized = rebuild_materialized_state(root)
    node = materialized['cluster_nodes']['nodes'][NODE_A]
    assert node['pbname'] == node['hostname'] == (stale_name or 'node')
    if action == 'delete':
        assert not (state.root / 'data/run_v9/fixture').exists()
        assert 'fixture' in materialized['desired_state']['pb9_tombstones']
    else:
        assert materialized['desired_state']['pb9_instances']['fixture']['desired_state'] == 'running'


@pytest.mark.parametrize('assigned,known,referenced,allowed', [
    (NODE_A, True, False, True), (NODE_B, True, False, False),
    (NODE_A, False, False, False), (NODE_A, True, True, False),
])
def test_stopped_identity_fallback_is_verified_local_only(tmp_path, monkeypatch, assigned, known, referenced, allowed):
    """Missing labels cannot reinterpret a remote/unknown node or bypass process checks."""
    root = _init_cluster(tmp_path)
    (root / 'desired_state.json').write_text('{}')
    monkeypatch.setattr(v9, '_cluster_root', lambda: root)
    monkeypatch.setattr(v9, '_runner', lambda *_: None)
    monkeypatch.setattr(v9, '_config_referenced', lambda *_: referenced)
    monkeypatch.setattr(v9, '_remote_rows', lambda *_: {})
    monkeypatch.setattr(v9, '_last_active_host', lambda *_: {})
    monkeypatch.setattr(v9, '_master_hostname', lambda: 'local-master')
    monkeypatch.setattr(v9, '_read_bundle', lambda *_: ({}, {'cluster_managed':True, 'enabled_on':'disabled', 'version':1}))
    monkeypatch.setattr(v8, '_cluster_nodes', lambda *_: {assigned:{'role':'master'}} if known else {})
    import master.cluster_state as state
    monkeypatch.setattr(state, 'read_materialized_state', lambda *_: {'desired_state':{'pb9_instances':{
        'fixture':{'desired_state':'stopped', 'assigned_host':assigned, 'version':'1'}}}})
    if allowed:
        v9._assert_stopped('fixture', tmp_path / 'instance')
    else:
        with pytest.raises(HTTPException) as error:
            v9._assert_stopped('fixture', tmp_path / 'instance')
        assert error.value.status_code == 409


@pytest.mark.parametrize('generation', ['PB8', 'PB9'])
def test_explicit_recreation_starts_a_new_conflict_epoch(tmp_path, generation):
    """Recreating a deleted name is linear; new sibling restores still conflict."""
    root = _init_cluster(tmp_path)
    base = {'instance':'fixture', 'parent_version':'0', 'version':'1', 'assigned_host':NODE_A,
            'desired_state':'stopped', 'config_manifest_hash':HASH_A}
    append_operation(root, 'UPSERT_'+generation+'_CONFIG', base)
    append_operation(root, 'DELETE_'+generation+'_INSTANCE', {'instance':'fixture', 'version':'1'})
    restore = {**base, 'version':'2', 'desired_state':'running', 'allow_tombstone_recreate':True}
    append_operation(root, 'UPSERT_'+generation+'_CONFIG', restore)
    desired = rebuild_materialized_state(root)['desired_state']
    assert desired[generation.lower()+'_instances']['fixture']['conflicted'] is False
    assert 'fixture' not in desired[generation.lower()+'_tombstones']
    append_operation(root, 'UPSERT_'+generation+'_CONFIG', {**restore, 'version':'3', 'config_manifest_hash':HASH_B})
    current = rebuild_materialized_state(root)['desired_state'][generation.lower()+'_instances']['fixture']
    assert current['conflicted'] is True
    assert {change['version'] for change in current['conflicts']} == {'2', '3'}


@pytest.mark.parametrize('generation', ['PB8', 'PB9'])
def test_pre_fix_cached_conflict_is_rebuilt_once_from_retained_history(tmp_path, monkeypatch, generation):
    """An old valid publication is stale after reducer changes, even without a new operation."""
    from master import cluster_state as state
    root = _init_cluster(tmp_path)
    base = {'instance':'fixture', 'parent_version':'0', 'version':'1', 'assigned_host':NODE_A,
            'desired_state':'stopped', 'config_manifest_hash':HASH_A}
    append_operation(root, 'UPSERT_'+generation+'_CONFIG', base)
    append_operation(root, 'DELETE_'+generation+'_INSTANCE', {'instance':'fixture', 'version':'1'})
    append_operation(root, 'UPSERT_'+generation+'_CONFIG', {**base, 'version':'2', 'allow_tombstone_recreate':True})
    materialized = rebuild_materialized_state(root)
    # Model the previous writer's internally coherent, but semantically wrong,
    # cached result. The history and all publication integrity hashes stay valid.
    record = materialized['desired_state'][generation.lower()+'_instances']['fixture']
    record['conflicted'] = True
    record['conflicts'] = [{'version':'1', 'parent_version':'0'}, {'version':'2', 'parent_version':'0'}]
    (root / 'desired_state.json').write_text(json.dumps(materialized['desired_state']))
    marker = root / 'snapshot_commit.json'
    commit = json.loads(marker.read_text())
    commit.pop('reducer_revision')
    commit['snapshot_hash'] = state._materialized_snapshot_hash(materialized)
    marker.write_text(json.dumps(commit))
    rebuilds = []
    original = state.rebuild_materialized_state
    def counted(*args, **kwargs):
        """Record actual automatic cache recovery, preserving the real locked replay."""
        rebuilds.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr(state, 'rebuild_materialized_state', counted)
    for _ in range(2):
        current = state.read_materialized_state(root)
        assert current['desired_state'][generation.lower()+'_instances']['fixture']['conflicted'] is False
    assert len(rebuilds) == 1


@pytest.mark.parametrize('generation', ['PB8', 'PB9'])
def test_checkpoint_tail_recreation_discards_old_conflicts(tmp_path, monkeypatch, generation):
    """A delete/restore after a checkpoint cannot carry an earlier sibling conflict forward."""
    from master import cluster_checkpoint as checkpoint
    from test_cluster_checkpoint import _cluster, NOW
    root = _cluster(tmp_path)
    monkeypatch.setattr(checkpoint, 'build_migration_seal', lambda materialized: {
        'schema_version':1, 'status':'sealed',
        'cluster_id':materialized['cluster_nodes']['cluster_id'], 'active_node_ids':[NODE_A], 'blockers':[]})
    base = {'instance':'fixture', 'parent_version':'0', 'version':'1', 'assigned_host':NODE_A,
            'desired_state':'stopped', 'config_manifest_hash':HASH_A}
    append_operation(root, 'UPSERT_'+generation+'_CONFIG', base, created_at=NOW+1)
    append_operation(root, 'UPSERT_'+generation+'_CONFIG', {**base, 'version':'2', 'config_manifest_hash':HASH_B}, created_at=NOW+2)
    frozen = checkpoint.build_shadow_checkpoint(root, created_at=NOW+3)
    baseline = frozen['baseline_vector']
    proposal = checkpoint.create_checkpoint_proposal(root, frozen, created_at=NOW+3, expires_at=NOW+60)
    ack = checkpoint.create_checkpoint_ack(root, frozen, proposal, created_at=NOW+4)
    proof = checkpoint.create_checkpoint_commit_proof(root, frozen, proposal, [ack], created_at=NOW+5)
    checkpoint.activate_checkpoint(root, frozen, commit_proof=proof, activated_at=NOW+5)
    append_operation(root, 'DELETE_'+generation+'_INSTANCE', {'instance':'fixture', 'version':'2'}, created_at=NOW+6)
    append_operation(root, 'UPSERT_'+generation+'_CONFIG', {
        **base, 'version':'3', 'desired_state':'running', 'allow_tombstone_recreate':True}, created_at=NOW+7)
    tail = [op for op in load_operations(root) if op['seq'] > baseline.get(op['actor'], 0)]
    projected = checkpoint.materialize_checkpoint_tail(frozen, tail)
    assert projected['desired_state'][generation.lower()+'_instances']['fixture']['conflicted'] is False


@pytest.mark.parametrize('assignment,warning', [('disabled',False), ('other-host',False), ('node-a',True)])
def test_expected_pb8_assignment_is_quiet_but_invalid_assigned_config_warns(tmp_path, monkeypatch, assignment, warning):
    """Suppress only not-assigned diagnostics, preserving real validation warnings."""
    instance = _write_pb8_instance(tmp_path, enabled_on=assignment, version=0)
    runner = _runner(tmp_path, instance)
    calls, clock = [], [1.]
    monkeypatch.setattr(pbrun, '_log', lambda *a, **kw: calls.append((a,kw)))
    monkeypatch.setattr(pbrun, 'time', lambda: clock[0])
    assert runner.load() is False
    clock[0] = 62.
    assert runner.load() is False
    assert len([call for call in calls if call[1].get('level') == 'WARNING']) == (2 if warning else 0)


@pytest.mark.parametrize('message,expected', [
    ('pre-v8.6 HSL configuration requires explicit migration', True),
    ('legacy HSL has been removed; migrate this config with passivbot tool migrate-hsl and re-backtest before use', True),
    ('unrecognized option migrate-hsl', False), ('invalid configuration', False),
    ('invalid option; legacy HSL has been removed; migrate this config with passivbot tool migrate-hsl and re-backtest before use', False),
])
def test_hsl_list_errors_are_cached_and_only_expected_rejections_are_quiet(tmp_path, monkeypatch, message, expected):
    """Expected migration does not retry/log on every list poll or become launch-ready."""
    path = tmp_path / 'config.json'
    original = json.dumps({'pbgui':{'enabled_on':'disabled'}, 'bot':{'long':{}, 'short':{}}})
    path.write_text(original)
    loads, logs = [], []
    def reject(*args, **kwargs):
        """Return the native helper's exact controlled validation failure."""
        loads.append(1)
        raise pb8_config.PB8ConfigurationError(message)
    monkeypatch.setattr(v8, '_list_configs', {})
    monkeypatch.setattr(v8, 'load_pb8_config', reject)
    monkeypatch.setattr(v8, '_log', lambda *a, **kw: logs.append((a,kw)))
    _, error = v8._list_config(path, (), v8._list_generation)
    v8._list_config(path, (), v8._list_generation)
    assert len(loads) == 1
    assert error == ('' if expected else message)
    assert bool(logs) is not expected
    assert path.read_text() == original


@pytest.mark.parametrize('expected', [False, True])
def test_persistent_helper_retains_rejection_without_expected_error_log(tmp_path, monkeypatch, expected):
    """The lower helper layer must also avoid ERROR spam for migration-required inputs."""
    message = ('legacy HSL has been removed; migrate this config with passivbot tool migrate-hsl and re-backtest before use'
               if expected else 'unexpected native validation failure')
    responses = queue.Queue()
    responses.put(json.dumps({'ok':False, 'detail':message}))
    logs = []
    monkeypatch.setattr(pb8_config, 'PBGDIR', tmp_path)
    monkeypatch.setattr(pb8_config, 'acquire_master_runtime_lock', lambda *_: SimpleNamespace(release=lambda: None))
    monkeypatch.setattr(pb8_config, '_runtime', lambda: {'pb8dir':str(tmp_path), 'pb8venv':'fixture'})
    monkeypatch.setattr(pb8_config, '_ensure_migration_helper_locked', lambda *_: None)
    monkeypatch.setattr(pb8_config, '_migration_helper_process', SimpleNamespace(stdin=io.StringIO(), poll=lambda: None))
    monkeypatch.setattr(pb8_config, '_migration_helper_responses', responses)
    monkeypatch.setattr(pb8_config, '_log', lambda *a, **kw: logs.append((a,kw)))
    with pytest.raises(pb8_config.PB8ConfigurationError, match=message):
        pb8_config._call_migration_helper('load', path='fixture')
    assert bool(logs) is not expected
