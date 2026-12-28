"""Offline PB9 optimizer evidence, worker isolation and provider tool contracts."""
import asyncio
import json
from types import SimpleNamespace

import msgpack
import pytest

from backend.ai.ai_capabilities import AICapabilityError, AICapabilityService
from backend.ai import ai_optimizer_diagnostics as diagnostics
from backend.ai import ai_vast_optimizer
from backend.vast.vast_provider import VastError

CAGR = 'cagr_fraction_strategy_equity'
DD = 'drawdown_max_fraction_strategy_equity'
REC = 'peak_recovery_max_days_strategy_equity'
GAP = 'fills_gap_max_days'
JOB = 'a' * 32
LEASE = 'b' * 32


def record():
    """Construct a native suite with aggregate averages that conceal a zero-return window."""
    def metric(a, b):
        """Keep the scenario values separate from the misleading mean."""
        return {'scenarios': {'one': a, 'two': b}, 'stats': {'mean': (a+b)/2}}
    return {
        'result_version': 1,
        'config': {'optimize': {'limits': [
            {'metric': DD, 'reducer': 'max', 'value': .3, 'penalize_if': 'greater_than'},
            {'metric': GAP, 'reducer': 'max', 'value': 30, 'penalize_if': 'greater_than'}]},
            'backtest': {'suite_enabled': True, 'scenarios': [{'label': 'one'}, {'label': 'two'}],
                         'base_dir': '/private/path'}},
        'metrics': {'constraint_violation': 1e-5, 'liquidated': False, 'analysis_metadata': {
            'two': {'bybit': {'metric_metadata': {'fill_count': 0}}},
            'one': {'bybit': {'metric_metadata': {'fill_count': 3}}}}},
        'suite_metrics': {'scenario_labels': ['one', 'two'], 'metrics': {
            CAGR: metric(.7, 0), DD: metric(.3, 0), REC: metric(12, 0), GAP: metric(8, 50),
            'backtest_completion_fraction': metric(1, 1)}}}


def test_native_deltas_deletions_reset_and_partial_tail(tmp_path):
    """Count whole records only and never reuse stale deleted scenario values."""
    def change(key, value):
        """Patch a single scenario as native incremental records do."""
        return {'suite_metrics': {'metrics': {key: {'scenarios': {'two': value}}}}}
    path = tmp_path / 'all_results.bin'
    records = [record(), {**change(CAGR, .35), 'metrics': {'constraint_violation': 0}},
               change(REC, 50), change(DD, .31), change(DD, {'__passivbot_diff_delete__': True}),
               record(), {'metrics': {'liquidated': True}}]
    path.write_bytes(b''.join(msgpack.packb(r) for r in records) + msgpack.packb(record())[:30])
    data = diagnostics._scan_binary(path, .3, [30, 60])
    assert data['checked'] == 7 and data['truncated']
    assert data['liquidated'] == 1 and data['missing_suite_metrics'] == 1
    assert data['any_zero_cagr'] == data['zero_min_cagr_tiny_violation'] == 2
    assert data['positive_all'] == 3 and data['positive_and_dd_ok'] == 2
    assert data['recovery_sweep']['30'] == {'count': 1, 'best_min_cagr': .35}
    assert data['recovery_sweep']['60']['count'] == 2
    assert data['best_min_cagr_before_dd_and_recovery'] == .35
    assert data['minimum_recovery_days'] == 12
    assert data['max_fill_gap_days'] == 50
    assert diagnostics._checked_report(json.dumps(data), .3, [30, 60]) == data


def test_highest_cagr_outside_recovery_window_cannot_support_a_floor():
    """The joint maximum must exclude both excessive drawdown and slow recovery."""
    def candidate(cagr, drawdown, recovery):
        """Apply each candidate's worst window to the same two-scenario fixture."""
        item = record()
        metrics = item['suite_metrics']['metrics']
        for key, value in ((CAGR, cagr), (DD, drawdown), (REC, recovery)):
            metrics[key]['scenarios']['two'] = value
        return item['metrics'], item['suite_metrics']

    report = diagnostics._summarize([candidate(.36, .31, 55), candidate(.15, .28, 85),
                                     candidate(.09, .28, 50)], .30, [30, 60, 90])
    assert report['best_min_cagr_before_dd_and_recovery'] == .36
    assert report['recovery_sweep'] == {
        '30': {'count': 0, 'best_min_cagr': None},
        '60': {'count': 1, 'best_min_cagr': .09},
        '90': {'count': 2, 'best_min_cagr': .15},
    }


def test_saved_run_uses_entire_front_and_separate_population(tmp_path, monkeypatch):
    """A one-row preview must not cap diagnostics or leak internal config paths."""
    service = AICapabilityService(tmp_path / 'ai')
    root = tmp_path / 'run'
    folder = root / 'pareto'
    folder.mkdir(parents=True)
    first = record()
    second = record()
    second['suite_metrics']['metrics'][CAGR]['scenarios']['two'] = .55
    second['metrics']['constraint_violation'] = 0
    for i, item in enumerate((first, second)):
        (folder / f'{i}.json').write_text(json.dumps(item))
    (root / 'all_results.bin').write_bytes(msgpack.packb(first)*3)
    (root / '.pbgui_vast.json').write_text(json.dumps({'evaluations': 123, 'partial': False}))
    engine = SimpleNamespace(_resolve_result_path=lambda p: root,
                             _pareto_files_for_listing=lambda p: (folder, sorted(folder.glob('*.json'))))
    monkeypatch.setattr(service, '_optimizer_api', lambda v: engine)
    monkeypatch.setattr(service, '_resolve_listed_resource', lambda *_: {'path': str(root)})
    uri = service._virtual_uri('optimizer-run', 'v9', str(root))
    result = asyncio.run(service.dispatch('owner', 'chat', 'get_optimizer_run_analysis',
                         {'version': 'v9', 'resource': uri, 'diagnose': True, 'limit': 1}))
    assert '/private' not in str(result) and str(root) not in str(result)
    report = result['diagnostics']
    assert 'next_run' not in report  # A partial history must not override a feasible front.
    assert report['settings']['limits'][1]['metric'] == GAP
    assert report['settings']['scenario_count'] == 2
    assert report['pareto']['checked'] == 2 and report['pareto']['feasible'] == 1
    assert report['pareto']['scenarios_without_fills'] == 2
    assert report['pareto']['scenarios_with_fill_counts'] == 4
    assert report['pareto']['by_scenario'][1] == dict(scenario_index=1, measured=2, positive=1,
                                                      zero=1, fill_counts_available=2, without_fills=2)
    assert report['all_results']['checked'] == 3 and report['all_results']['truncated']
    assert report['all_results']['reported_total'] == 123
    assert 'Partial' in report['all_results']['coverage']
    assert report['all_results']['feasible'] == 0
    (folder / '1.json').unlink()
    (root / '.pbgui_vast.json').write_text(json.dumps({'job_id': JOB, 'evaluations': 123}))
    followup = diagnostics.saved_run(engine, root, {})['next_run']
    assert followup['verify_job_id_against_run_resource'] == JOB
    assert followup['tool'] == 'propose_pb9_optimizer_config'


@pytest.mark.parametrize('days', [[], [True], [0], [30.5], ['90'], [1]*13, [3651]])
def test_invalid_thresholds_rejected_before_worker_io(days):
    """The AI may select only a small numeric grid."""
    with pytest.raises(AICapabilityError):
        diagnostics._diagnose({}, {'recovery_days': days}, scan=lambda *_: pytest.fail('worker accessed'))


def test_untrusted_worker_response_and_symlink_rejected(tmp_path):
    """Never forward worker text or arbitrary fields and never follow a result link."""
    data = diagnostics._summarize([], .3, [30])
    data['truncated'] = False
    for patch in ({'other': 'text'}, {'checked': 'text'}, {'feasible': 1}, {'best_min_cagr': 'text'}):
        with pytest.raises(ValueError):
            diagnostics._checked_report(json.dumps({**data, **patch}), .3, [30])
    path = tmp_path / 'all_results.bin'
    path.symlink_to(tmp_path / 'elsewhere')
    with pytest.raises(OSError):
        diagnostics._scan_binary(path, .3, [30])


def test_cloud_status_and_explicit_diagnostic_are_separate(tmp_path, monkeypatch):
    """Status remains local. Explicit diagnosis reads the active owner and tolerates outages."""
    from backend.vast import vast_single_job
    service = AICapabilityService(tmp_path / 'ai')
    row = dict(id=JOB, lease_id=LEASE, status='running', runtime='pb9',
               valid_results={'checked': 100, 'valid': 0}, convergence={'phase': 'waiting'},
               result_path='/private/location', pareto_count=3)
    store = SimpleNamespace(read=lambda i, *a: record()['config'] if a else row)
    monkeypatch.setattr(ai_vast_optimizer, 'CloudQueue', lambda: SimpleNamespace(store=store))
    monkeypatch.setattr(vast_single_job, 'execution_status', lambda *_: dict(
        execution_phase='optimizing', worker_rental_state='active'))
    monkeypatch.setattr(ai_vast_optimizer, '_approval_status', lambda *_: {'reason': ''})
    calls = []

    def unavailable(_store, identifier, lease, dd, days):
        """Simulate the rental disappearing without exposing any transport diagnostic."""
        calls.append((identifier, lease, dd, days))
        raise VastError('private diagnostic')

    monkeypatch.setattr(diagnostics, '_live_scan', unavailable)
    args = {'version': 'v9', 'job_id': JOB}
    status = ai_vast_optimizer.read_job(service, args)
    assert not calls and status['valid_results']['checked'] == 100 and status['pareto_count'] == 3
    assert status['convergence']['phase'] == 'waiting' and '/private' not in str(status)
    result = ai_vast_optimizer.read_job(service, dict(args, diagnose=True, recovery_days=[60, 30]))
    assert calls == [(JOB, LEASE, .3, [30, 60])]
    assert result['diagnostics']['all_results_unavailable'] and 'private diagnostic' not in str(result)
    row['loop_id'] = 'loop'
    with pytest.raises(AICapabilityError):
        ai_vast_optimizer.read_job(service, dict(args, diagnose=True))
    assert len(calls) == 1


def test_agent_and_tools_offer_diagnosis(tmp_path):
    """The shared instructions and Anthropic tool schema expose the same operations."""
    from backend.ai.ai_chat import _agent_rules
    rules = _agent_rules()
    assert 'diagnose=true' in rules and 'fills_gap_max_days' in rules
    assert 'recovery_sweep' in rules and 'reported_total' in rules
    assert 'save-only review in the SAME answer' in rules
    tools = {item['name']: item['input_schema'] for item in AICapabilityService(tmp_path).messages_tools()}
    proposal = tools['propose_pb9_optimizer_config']
    assert proposal['required'] == ['name']
    assert {'config', 'source_job_id', 'limit_updates'} <= proposal['properties'].keys()
    for tool in ('get_vast_optimizer_job', 'get_optimizer_run_analysis'):
        props = tools[tool]['properties']
        assert props['diagnose']['type'] == 'boolean' and props['recovery_days']['maxItems'] == 12


@pytest.mark.parametrize('mode', ['valid', 'wrong_instance', 'handover', 'stale_after_scan'])
def test_live_diagnosis_requires_stable_lease_and_pinned_identity(tmp_path, monkeypatch, mode):
    """A diagnostic cannot read a different rental or publish a stale result."""
    from backend.vast import vast_collect
    from backend.vast import vast_credentials
    from backend.vast import vast_job_runner
    from backend.vast import vast_provider
    from backend.vast import vast_transfer
    from backend.vast.vast_jobs import JobStore
    store = JobStore(tmp_path)
    identity = tmp_path / 'jobs' / LEASE
    identity.mkdir(parents=True)
    for name in ('known_hosts', 'ssh-key', 'ssh-attached.json'):
        (identity / name).touch()
    job = dict(status='running', lease_id=LEASE, runtime='pb9')
    rental = dict(instance_id=42, active_job='c'*32 if mode == 'handover' else JOB, rental_state='active')
    monkeypatch.setattr(store, 'read', lambda key, *_: job if key == JOB else rental)
    monkeypatch.setattr(vast_collect, '_STOPPING', False)
    monkeypatch.setattr(vast_job_runner, 'validate_intent', lambda *_: {})
    monkeypatch.setattr(vast_credentials.VastCredentialStore, 'secrets', lambda self: {'api_key': 'fixture'})
    monkeypatch.setattr(vast_provider, 'VastClient', lambda key: object())
    monkeypatch.setattr(vast_job_runner, 'owned_instance', lambda *a, **k: dict(
        actual_status='running', id=43 if mode == 'wrong_instance' else 42))
    calls = []

    def command(text, **options):
        """Check the fixed command and response projection without initiating SSH."""
        calls.append(text)
        assert text == '/usr/local/bin/python -IB -'
        assert options['record_transport_failure'] is False
        source = options['stdin'].read().decode()
        assert 'all_results.bin' in source and 'fixture' not in source
        compile(source, '<diagnostic>', 'exec')
        if mode == 'stale_after_scan':
            rental['active_job'] = 'd' * 32
        return json.dumps(dict(diagnostics._summarize([], .3, [30]), truncated=False))

    monkeypatch.setattr(vast_transfer, 'WorkerConnection', lambda *_a, **_kw: SimpleNamespace(
        remote_root='/work/pbgui/jobs/' + JOB, command=command))
    if mode == 'valid':
        assert diagnostics._live_scan(store, JOB, LEASE, .3, [30])['checked'] == 0
    else:
        with pytest.raises(VastError):
            diagnostics._live_scan(store, JOB, LEASE, .3, [30])
    assert len(calls) == int(mode in ('valid', 'stale_after_scan'))


@pytest.fixture
def followup_job(tmp_path, monkeypatch):
    """Verify the immutable editor digest through a real isolated Vast job store."""
    import copy
    import hashlib
    from contextlib import nullcontext
    from backend.vast.vast_jobs import JobStore, write_json

    store = JobStore(tmp_path / 'vast')
    folder = store.root / 'jobs' / JOB
    (folder / 'input').mkdir(parents=True)
    source = record()['config']
    source['config_version'] = 'v9.0.0'
    source['pbgui'] = {'note': 'retained'}
    source['optimize']['limits'].append(dict(metric=REC, reducer='max', penalize_if='greater_than', value=14, enabled=True))
    write_json(folder / 'editor.json', {'config': source})
    digest = hashlib.sha256((folder / 'editor.json').read_bytes()).hexdigest()
    write_json(folder / 'intent.json', {'editor_sha256': digest})
    write_json(folder / 'state.json', dict(id=JOB, config_name='original', iterations=1000, runtime='pb9'))
    monkeypatch.setattr('backend.vast.vast_jobs.JobStore', lambda: store)
    service = AICapabilityService(tmp_path / 'ai')
    configs = tmp_path / 'configs'
    configs.mkdir()
    writes = []

    def prepare(version, name, config):
        """Stand in for the external PB9 runtime, including its output namespace."""
        assert version == 'v9'
        changed = copy.deepcopy(config)
        changed['backtest']['base_dir'] = f'backtests/pbgui/{name}'
        return changed

    def save(name, candidate, *, create_only, expected_config):
        """Only a new local config may ever be written."""
        assert create_only and candidate == expected_config and name == 'next'
        target = configs / name / 'optimize.json'
        target.parent.mkdir()
        write_json(target, candidate)
        writes.append(candidate)

    api = SimpleNamespace(_config_lock=nullcontext, _configs_dir=lambda: configs,
                          _config_file=lambda name: configs / name / 'optimize.json',
                          prepare_pb8_config=copy.deepcopy, _save_config_bundle=save)
    monkeypatch.setattr(service, '_optimizer_api', lambda _: api)
    monkeypatch.setattr(service.reviewed_changes, '_lock', lambda *_: nullcontext())
    monkeypatch.setattr(service, '_validate_optimizer_config', prepare)
    args = dict(name='next', source_job_id=JOB, limit_updates=[
        dict(metric=REC, reducer='max', penalize_if='greater_than', value=60),
        dict(metric=CAGR, reducer='min', penalize_if='less_than', value=.05)])
    return SimpleNamespace(service=service, source=source, configs=configs, folder=folder, args=args, writes=writes)


def test_next_run_offer_is_a_real_review_and_create_only(followup_job):
    """Reproduce the original run without copying a changed namesake or launching a job."""
    env = followup_job
    owner, cid = 'c' * 32, 'd' * 32

    async def scenario():
        """Only the human review ticket can save the verified copy."""
        receipt = await env.service.dispatch(owner, cid, 'propose_pb9_optimizer_config', env.args)
        item, = await env.service.list_proposals(owner, cid)
        assert item['proposal_id'] == receipt['proposal_id']
        preview = item['preview']
        assert preview['source_job_id'] == JOB and not preview['may_start_immediately']
        assert 'original' in preview['effect'] and '/private' not in str(preview)
        assert any(row.get('before') == 14 and row.get('after') == 60 for row in preview['changes'])
        assert not env.writes and not list(env.configs.iterdir())
        pid, digest = item['proposal_id'], item['payload_digest']
        with pytest.raises(AICapabilityError, match='review'):
            await env.service.approve(owner, pid, digest, cid)
        review = await env.service.reviewed_changes.review(owner, pid, cid, digest)
        assert not env.writes
        await env.service.approve(owner, pid, digest, cid, review_token=review['review_token'])
        saved, = env.writes
        assert saved['backtest']['scenarios'] == env.source['backtest']['scenarios']
        assert saved['pbgui']['note'] == 'retained'
        assert saved['optimize']['limits'][:2] == env.source['optimize']['limits'][:2]
        assert saved['optimize']['limits'][-1]['value'] == .05
        assert env.source['optimize']['limits'][2]['value'] == 14
    asyncio.run(scenario())


@pytest.mark.parametrize('case', ['existing', 'original', 'changed', 'loop', 'wrong_version', 'duplicate',
                                  'path', 'reverse', 'extra', 'mixed', 'unchanged'])
def test_next_run_fails_closed(followup_job, case):
    """No overwrites, forged inputs or ambiguous threshold updates."""
    from backend.vast.vast_jobs import write_json
    env = followup_job
    args = env.args
    if case == 'existing':
        (env.configs / 'next').mkdir()
    elif case == 'original':
        args['name'] = 'Original'
    elif case == 'changed':
        write_json(env.folder / 'editor.json', {})
    elif case in ('loop', 'wrong_version'):
        write_json(env.folder / 'state.json', {'loop_id': 'loop'} if case == 'loop' else {'runtime': 'pb8'})
    elif case == 'duplicate':
        args['limit_updates'] *= 2
    elif case == 'path':
        args['source_job_id'] = '../invalid'
    elif case == 'reverse':
        args['limit_updates'][0]['penalize_if'] = 'less_than'
    elif case == 'extra':
        args['limit_updates'][0]['execution'] = 'vast'
    elif case == 'mixed':
        args['config'] = env.source
    else:
        args['limit_updates'] = [dict(args['limit_updates'][0], value=14)]
    with pytest.raises(AICapabilityError):
        env.service.reviewed_changes._prepare_optimizer_group(args)
    assert not env.writes


@pytest.mark.parametrize('response', ['text', 'proposal', 'choices', 'healthy'])
def test_claude_optimizer_offer_survives_reload(followup_job, tmp_path, monkeypatch, response):
    """A plain Claude diagnosis gets a clickable fallback without replacing an actual review."""
    from unittest.mock import AsyncMock
    from backend.ai.ai_chat import AIChatService

    async def scenario():
        """Exercise native capability dispatch and detached chat persistence without a provider."""
        caps = followup_job.service
        monkeypatch.setattr('backend.ai.ai_chat.get_ai_capability_service', lambda: caps)
        service = AIChatService(tmp_path / 'chat')
        owner = 'c' * 32
        monkeypatch.setattr(service.claude, 'models', AsyncMock(return_value=[{'id': 'fixture', 'tools': True}]))
        diagnostics_result = {} if response == 'healthy' else {'next_run': {'tool': 'propose_pb9_optimizer_config'}}
        monkeypatch.setattr(caps, '_get_optimizer_run_analysis',
                            lambda args: {'version': 'v9', 'diagnostics': diagnostics_result})

        async def reply(*args, handler, **kwargs):
            """Reproduce both a text-only closing question and normal model actions."""
            result = await handler('get_optimizer_run_analysis', {'version': 'v9', 'diagnose': True})
            assert result['success']
            if response == 'proposal':
                assert (await handler('propose_pb9_optimizer_config', followup_job.args))['success']
            elif response == 'choices':
                assert (await handler('present_user_choices', {
                    'question': 'Which recovery limit?',
                    'choices': [{'label': day, 'value': day} for day in ('60', '90')]}))['success']
            return 'Soll ich das vorbereiten?'

        monkeypatch.setattr(service.claude, 'reply', reply)
        try:
            cid = await service.create_conversation(owner, 'claude-code', 'fixture')
            await service.start_turn(owner, cid, 'Warum gab es keine Treffer?')
            await service.active_tasks[cid]
            service.conversations.clear()
            service.loaded_owners.clear()
            restored = await service.get_conversation(owner, cid)
            assert restored['messages'][-1]['content'] == 'Soll ich das vorbereiten?'
            assert len(await caps.list_proposals(owner, cid)) == int(response == 'proposal')
            assert not followup_job.writes
            if response in ('text', 'choices'):
                action, = restored['ui_actions']
                assert action['type'] == 'chat.quick_replies'
                expected = 'Prepare config for review' if response == 'text' else '60'
                assert action['payload']['choices'][0]['label'] == expected
            else:
                assert not restored['ui_actions']
        finally:
            await service.shutdown()
            await caps.shutdown()
    asyncio.run(scenario())
