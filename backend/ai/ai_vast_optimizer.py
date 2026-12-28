"""Approval-bound normal Vast optimizers using PBGui's native shared worker path."""
from __future__ import annotations

from pathlib import Path

from backend.core.file_lock import advisory_file_lock
from backend.optimize.optimize_convergence import DEFAULTS, validate_config
from backend.vast.vast_credentials import VastCredentialStore
from backend.vast.vast_config_validation import MAX_ITERATIONS
from backend.vast.vast_jobs import native_job_config
from backend.vast.vast_provider import VastError
from backend.vast.vast_queue import CloudQueue, JOB_RENTAL_LIMITS, job_rental_settings, queue_pause_generation, single_job_worker_id

SERVICE = 'AIChat'


def tool_specs() -> list[dict]:
    """Expose the same explicit cloud action to every AI provider."""
    return [{
        'name': 'propose_vast_optimizer_run',
        'description': 'Propose a normal PB8/PB9 run or a PB9 holdout_folds experiment on Vast.ai, without an AI Loop. Set version to the current Optimize page generation and use its saved config. Native schema, worker, strategy and dates are preserved. Explicitly choose stop_when_no_improvement: true means optimize until stagnation, using a 20,000,000-iteration safety ceiling instead of the saved iteration count; false retains the saved iteration limit. Optional convergence_min_exact, convergence_patience and convergence_tolerance_pct apply only to this reviewed job; omitted values inherit saved PB9 config convergence controls before shared preferences. Use hours, budget and max_price on this proposal for job-only rental limits. Omit unspecified limits to inherit saved defaults. Never change shared settings for a single job. The review shows the actual run limit and convergence values. Each approved job queues durably. At max_rentals it waits automatically for verified cleanup before renting one GPU; it never rents an extra GPU beyond that limit. Waiting spends no rental time or budget. Later Pause/End/account/settings changes block waiting consent. Use get_vast_optimizer_job to distinguish waiting, rental setup and actual optimization. Does not modify the saved config, enable global Auto rent, change shared preferences or start local optimizers.',
        'schema': {'type': 'object', 'properties': {
            'name': {'type': 'string', 'maxLength': 128},
            'version': {'type': 'string', 'enum': ['v8', 'v9']},
            'holdout_folds': {'type': 'integer', 'minimum': 2, 'maximum': 10,
                              'description': 'PB9 only. One approval for N fresh Vast runs rotating equal time blocks across all exchanges, then automatic local holdout checks of up to three training winners per run and a comparison. Use 5 by default for rotating holdouts. No existing_job_id.'},
            'total_budget': {'type': 'number', 'minimum': 0.2, 'maximum': 1000,
                             'description': 'Only with holdout_folds. Total USD divided across all runs, rounded down to cents per run. Mutually exclusive with per-run budget. Hours and max_price always apply per job.'},
            'existing_job_id': {'type': 'string', 'pattern': '^[0-9a-f]{32}$',
                                'description': 'Reuse this exact ready, unpaid prepared job after a failed/unaccepted start. Find its full ID with list_vast_optimizer_jobs. No duplicate queue item is created; a new paid-start approval is still required.'},
            'stop_when_no_improvement': {'type': 'boolean'},
            'hours': {'type': 'number', 'minimum': 0.25,
                      'description': 'Maximum rental hours for this job only, including setup from acceptance or GPU handover.'},
            'budget': {'type': 'number', 'minimum': 0.1, 'maximum': 100,
                       'description': 'Maximum total USD budget for this job only, including transfer reserve.'},
            'max_price': {'type': 'number', 'exclusiveMinimum': 0, 'maximum': 100,
                          'description': 'Maximum USD per GPU hour for this job only.'},
            'convergence_min_exact': {'type': 'integer', 'minimum': 256, 'maximum': 10_000_000,
                                      'description': 'Job-only minimum completed exact evaluations before testing stagnation.'},
            'convergence_patience': {'type': 'integer', 'minimum': 128, 'maximum': 10_000_000,
                                    'description': 'Job-only completed exact evaluations without sufficient Pareto improvement.'},
            'convergence_tolerance_pct': {'type': 'number', 'exclusiveMinimum': 0, 'maximum': 10,
                                         'description': 'Job-only Pareto improvement threshold, in percent (0.2 means 0.2%).'},
        }, 'required': ['name', 'version', 'stop_when_no_improvement'], 'additionalProperties': False},
        'effect': 'execute', 'versions': ['v8', 'v9'],
    }]


def _snapshot(service, name: str, version: str) -> dict:
    """Bind reviewed input, public rental limits and credential generation without secrets."""
    from backend.ai.ai_capabilities import AICapabilityError
    from api.vast import rental_preferences_for
    source, overrides, fingerprint = service._current_optimizer_bundle(version, name)
    if source is None:
        raise AICapabilityError('Save the ' + version.upper().replace('V', 'PB') + ' optimizer config before proposing a Vast run')
    if overrides:
        raise AICapabilityError('Vast optimizer input does not support sparse override files')
    if str(source.get('config_version', '')).startswith('v9.') != (version == 'v9'):
        raise AICapabilityError('Optimizer config generation does not match the requested runtime')
    source_convergence = None
    if version == 'v9':
        from backend.pb9.pb9_gui_preferences import optimizer_preferences
        try:
            preferences = optimizer_preferences(source.get('pbgui') or {})
            source_convergence = preferences.get('optimize_runtime', {}).get('convergence_config')
        except ValueError as exc:
            raise AICapabilityError(str(exc)) from None
    prepared = service._validate_optimizer_config(version, name, source)
    opt = prepared.get('optimize') or {}
    workers = (opt.get('gpu') or {}).get('exact_workers') or opt.get('n_cpus') or 4
    # This validates the pinned cloud profile without probing local CUDA/Torch.
    if version == 'v9':
        from backend.vast.vast_pb9 import validate
        errors = validate(prepared, opt.get('iters', 512), workers)
        if errors:
            raise AICapabilityError('PB9 cloud input rejected: ' + '; '.join(item['message'] for item in errors[:8]))
    else:
        native_job_config(prepared, opt.get('iters', 512), workers, False)
    queue = CloudQueue()
    queue_state = queue.read()
    stored = rental_preferences_for('pb9' if version == 'v9' else 'pb8').stored(queue_state)
    if not stored:
        raise AICapabilityError('Save GPU requirements and rental limits in Vast.ai Settings first')
    try:
        from backend.optimize.optimize_convergence import cloud_preferences
        settings = rental_preferences_for('pb9' if version == 'v9' else 'pb8').model_validate({**stored, **cloud_preferences(queue_state, 'pb9' if version == 'v9' else 'pb8')}).model_dump()
    except ValueError:
        raise AICapabilityError('Saved Vast rental limits are invalid') from None
    credentials = VastCredentialStore(queue.root).metadata()
    if not credentials['configured']:
        raise AICapabilityError('Connect Vast.ai before proposing a cloud optimizer')
    return {'source': prepared, 'source_convergence': source_convergence, 'source_digest': fingerprint, 'version': version, 'settings': settings,
            'credential_generation': credentials['generation'],
            'queue_pause_generation': queue_pause_generation(queue_state)}


async def propose(service, owner: str, conversation_id: str, args: dict) -> dict:
    """Create a review only; do not prepare jobs, change preferences or rent."""
    from backend.ai.ai_capabilities import AICapabilityError
    name = service._name(args.get('name'))
    version = service._optimizer_version(args)
    if version not in {'v8', 'v9'}:
        raise AICapabilityError('Vast optimizers require PB8 or PB9')
    stop = args.get('stop_when_no_improvement')
    if type(stop) is not bool:
        raise AICapabilityError('Choose stop_when_no_improvement explicitly')
    if set(args) - tool_specs()[0]['schema']['properties'].keys():
        raise AICapabilityError('Unsupported Vast optimizer option. Use hours, budget or max_price for single-job rental limits.')
    overrides = {key: args[key] for key in DEFAULTS if key != 'convergence_enabled' and key in args}
    try:
        validate_config(overrides, runtime='pb9' if version == 'v9' else 'pb8')
    except ValueError as exc:
        raise AICapabilityError(str(exc)) from None
    payload = await service._to_thread_uncancellable(checked, _snapshot, service, name, version)
    limits = {key: args[key] for key in JOB_RENTAL_LIMITS if key in args}
    from backend.ai import ai_pb9_holdouts
    ai_pb9_holdouts.limits(args, limits)
    settings = payload['settings']
    if limits:
        settings = checked(job_rental_settings, 'pb9' if version == 'v9' else 'pb8', settings, limits)
        payload['rental_overrides'] = {key: settings[key] for key in limits}
    convergence = {key: settings[key] for key in DEFAULTS}
    convergence.update(payload.get('source_convergence') or {})
    convergence.update(overrides)
    convergence['convergence_enabled'] = stop
    payload['convergence'] = convergence
    # Freeze the actual launch ceiling separately from the saved source, which
    # remains the immutable baseline for revalidation at both rental gates.
    payload['iterations'] = MAX_ITERATIONS if stop else payload['source'].get('optimize', {}).get('iters', 512)
    if args.get('existing_job_id') is not None:
        from backend.vast.vast_jobs import job_id
        identifier = checked(job_id, args['existing_job_id'])
        payload['prepared_job_id'] = identifier
        payload['prepared_review'] = checked(_prepared_review, CloudQueue(), identifier, name, payload)
    preview = {
        'action': 'run_vast_optimizer', 'name': name, 'execution': 'vast', 'job_count': 1,
        'version': version,
        'iterations': payload['iterations'],
        'stopping_rule': ('Stop on stagnation; 20,000,000 iterations is a safety ceiling. Budget and time limits still apply.'
                          if stop else 'Stop at the saved iteration limit, or earlier at the budget/time limit.'),
        'gpu_name': settings['gpu_name'], 'max_price_per_hour': settings['max_price'],
        'budget': settings['budget'], 'hours': settings['hours'], 'convergence': convergence,
        'start_policy': 'Persist approval and start automatically. Reuse a compatible GPU after its prior job finishes and its independent guard confirms this job’s fresh full time/budget allowance; otherwise wait for a free rental slot. Waiting uses no rental time or budget. Limits begin at rental acceptance or confirmed GPU handover.',
        'max_rentals': settings['max_rentals'],
        'effect': 'Queue one normal optimizer on Vast.ai. Approval authorizes one paid rental within these limits and cleanup when no compatible approved follow-up can reuse this GPU, even if the shared queue is paused. A later Pause or End cancels waiting approval. Other queued jobs stay paused. No AI Loop; global Auto rent and shared preferences stay unchanged.',
    }
    from backend.vast.vast_pool import rental_limit, rental_reservations
    queue = CloudQueue()
    preview['rental_capacity'] = {'active_or_pending_rentals': len(rental_reservations(queue.store)),
                                  'max_rentals': rental_limit(queue.read(), {'settings': settings})}
    preview['may_start_immediately'] = (preview['rental_capacity']['active_or_pending_rentals']
                                        < preview['rental_capacity']['max_rentals'])
    preview['capacity_is_snapshot'] = True
    if payload.get('prepared_job_id'):
        preview.update(job_id=payload['prepared_job_id'], reuses_prepared_job=True, creates_new_job=False)
    if limits:
        preview['rental_overrides'] = payload['rental_overrides'].copy()
        preview['effect'] = (f"This job only · up to {settings['hours']:g} hours including setup · "
                             f"USD {settings['budget']:g} total · USD {settings['max_price']:g}/h maximum. "
                             + preview['effect'])
    if 'holdout_folds' in args:
        await service._to_thread_uncancellable(checked, ai_pb9_holdouts.plan, service, payload, preview, args['holdout_folds'])
    preview['changes'] = [{'path': key, 'kind': 'added', 'after': value}
                          for key, value in preview.items() if key not in {'action', 'name', 'effect'}]
    preview['changed_count'] = len(preview['changes'])
    return await service._create_custom_proposal(owner, conversation_id, 'run_vast_optimizer', name,
                                                 payload, preview, expected_digest=payload['source_digest'])


def _prepared_review(queue, identifier: str, name: str, payload: dict) -> dict:
    """Bind existing frozen input and its previous unpaid authorization without writes."""
    from backend.vast.vast_single_job import _snapshot as prepared_snapshot
    from backend.vast.vast_jobs import job_id
    identifier = job_id(identifier)
    row = queue.store.read(identifier)
    if row.get('approved_start'):
        raise VastError('This job already has durable start consent; inspect it instead of creating another approval', 409)
    snapshot, authorization = prepared_snapshot(queue, identifier)
    intent = queue.store.read(identifier, 'intent.json')
    if (row.get('runtime', 'pb8') != ('pb9' if payload['version'] == 'v9' else 'pb8')
            or snapshot['name'] != name or snapshot['iterations'] != payload['iterations']
            or intent.get('source_config_sha256') != payload['source_digest']):
        raise VastError('Prepared job does not match the reviewed saved config, runtime or iteration limit', 409)
    return {'input_digest': snapshot['input_digest'], 'previous_authorization': authorization}


def _authorization(payload, authorization_id, identifier):
    """Apply identical native rental gates to single jobs and experiment members."""
    version = payload['version']
    settings = payload['settings']
    limits = payload.get('rental_overrides', {})
    if limits:
        settings = job_rental_settings('pb9' if version == 'v9' else 'pb8', settings, limits)
    scope = {'id': authorization_id, 'job_id': identifier, 'hours': settings['hours'],
             'budget': settings['budget'], 'convergence': payload['convergence'],
             'settings': settings, 'credential_generation': payload['credential_generation'],
             'queue_pause_generation': payload['queue_pause_generation']}
    if limits:
        scope['rental_defaults'] = {key: payload['settings'][key] for key in limits}
    return scope


def execute(service, proposal) -> dict:
    """Execute a single reviewed input once, retaining native rental lifecycle safeguards."""
    from backend.ai.ai_capabilities import AICapabilityError
    from backend.vast.vast_single_job import submit_authorized
    payload = proposal.config or {}
    version = payload.get('version')
    if version not in {'v8', 'v9'}:
        raise AICapabilityError('Optimizer generation is missing; create a new reviewed proposal')
    optimize_api = service._optimizer_api(version)
    if payload.get('kind') == 'holdout_experiment':
        from backend.ai.ai_pb9_holdouts import execute as execute_rotation
        return execute_rotation(service, proposal)
    queue = CloudQueue()
    store = queue.store
    # Approval execution already owns the durable journal/restart blocker. This
    # additional cross-process lock covers native preparation and reservation.
    with advisory_file_lock(queue.root / ('.ai-optimizer-' + proposal.id)):
        worker_id = single_job_worker_id(proposal.id)
        if (store.root / 'jobs' / worker_id).exists():
            worker = store.read(worker_id)
            if worker.get('runtime', 'pb8') != ('pb9' if version == 'v9' else 'pb8'):
                raise AICapabilityError('Cloud worker generation differs from the reviewed optimizer')
            if worker['rental_state'] != 'none':
                scope = store.read(worker_id, 'intent.json').get('job_authorization') or {}
                if scope.get('id') != proposal.id:
                    raise AICapabilityError('Cloud worker belongs to another approval')
                return _receipt(proposal, scope['job_id'], worker)
        # A durable queued approval is already accepted. API/journal replay uses
        # its frozen prepared input and never creates another job or approval.
        import uuid
        from backend.vast.vast_jobs import job_id
        prepared_id = job_id(payload['prepared_job_id']) if payload.get('prepared_job_id') else uuid.uuid5(uuid.NAMESPACE_URL, 'pbgui-vast-input:' + proposal.id).hex
        if (store.root / 'jobs' / prepared_id).exists():
            prepared = store.read(prepared_id)
            if prepared.get('approved_start'):
                scope = prepared['approved_start']
                if scope.get('id') != proposal.id or scope.get('job_id') != prepared_id:
                    raise AICapabilityError('Queued optimizer belongs to another approval')
                worker = submit_authorized(queue, scope)
                return _receipt(proposal, prepared_id, worker)
        fresh = _snapshot(service, proposal.name, version)
        bound_keys = ('source_digest', 'source_convergence', 'source', 'settings', 'credential_generation', 'queue_pause_generation')
        if any(fresh[key] != payload.get(key) for key in bound_keys):
            raise AICapabilityError('Optimizer config, Vast settings, account or queue pause changed after review; create a new proposal')
        source = payload['source']
        opt = source.get('optimize') or {}
        # Older approvals retain exactly the limit that was reviewed; never
        # retroactively widen a paid job when loading it after an API update.
        iterations = payload.get('iterations', opt.get('iters', 512))
        workers = (opt.get('gpu') or {}).get('exact_workers') or opt.get('n_cpus') or 4
        if payload.get('prepared_job_id'):
            if _prepared_review(queue, prepared_id, proposal.name, payload) != payload['prepared_review']:
                raise AICapabilityError('Prepared job changed after review; no new rental authorized')
            job = store.read(prepared_id)
        else:
            job = store.create_preparation(proposal.name, iterations, workers, False,
                                           operation_id=proposal.id, **({'runtime': 'pb9'} if version == 'v9' else {}))
        scope = _authorization(payload, proposal.id, job['id'])
        if job['status'] == 'preparing':
            root = Path(optimize_api.PBGDIR)
            job = store.prepare(proposal.name, source, payload['source_digest'], root / 'data/ohlcv',
                                root / 'data/coindata', optimize_api._results_root(), iterations,
                                workers, False, identifier=job['id'])
        if job['status'] != 'ready':
            raise AICapabilityError('Approved cloud input is no longer ready; inspect the job before a new proposal')
        # Fail closed on simultaneous saved-input/account changes before renting.
        with optimize_api._config_lock():
            fresh = _snapshot(service, proposal.name, version)
            if any(fresh[key] != payload.get(key) for key in bound_keys):
                raise AICapabilityError('Optimizer config, Vast settings, account or queue pause changed during preparation; no rental started')
            with advisory_file_lock(queue.root / '.queue-lock'):
                if payload.get('prepared_job_id'):
                    if _prepared_review(queue, prepared_id, proposal.name, payload) != payload['prepared_review']:
                        raise AICapabilityError('Prepared job changed during approval; no new rental authorized')
                    store.update(prepared_id, rental_authorization_id=proposal.id)
            worker = submit_authorized(queue, scope)
        return _receipt(proposal, job['id'], worker)


def _receipt(proposal, job_id: str, worker: dict) -> dict:
    """Distinguish rental authorization from proof that optimization is running."""
    from backend.vast.vast_single_job import execution_status
    queue = CloudQueue()
    status = execution_status(queue, queue.store.read(job_id))
    return {'proposal_id': proposal.id, 'status': 'executed', 'action': 'run_vast_optimizer',
            'version': (proposal.config or {})['version'],
            'execution': 'vast', 'name': proposal.name, 'job_id': job_id,
            'rental_state': worker['rental_state'], **status,
            'automatic_start': status['execution_phase'] in {'waiting_capacity', 'waiting_offer', 'waiting_handover'}, 'ai_loop': False}


def checked(function, *args):
    """Preserve native path-free cloud error messages at the capability boundary."""
    from backend.ai.ai_capabilities import AICapabilityError
    try:
        return function(*args)
    except VastError as exc:
        raise AICapabilityError(str(exc)) from exc


def _approval_status(service, queue, row: dict, result: dict, owner: str | None) -> dict:
    """Project paid-start authority without revealing another owner's review journal."""
    paid = result['worker_rental_state'] not in ('none', 'deletion_verified') and result['execution_phase'] != 'waiting_handover'
    control = queue.store.read(row['id'], 'control.json')
    reusable = (row.get('status') == 'ready' and not row.get('lease_id') and not paid
                and row.get('rental_state') == 'none' and not row.get('approved_start')
                and not row.get('deleted_at') and not control.get('stop') and not control.get('cleanup'))
    state, automatic, reason = 'not_authorized', False, None
    if paid:
        state = 'rental_accepted'
    elif row.get('approved_start'):
        from backend.vast.vast_queue import check_job_rental_settings, validated_job_authorization
        state = 'blocked' if row.get('start_dispatch') == 'blocked' else 'authorized'
        automatic = state == 'authorized' and row.get('start_dispatch') in {'waiting_capacity', 'waiting_offer', 'waiting_handover', 'starting'}
        if automatic:
            try:
                check_job_rental_settings(queue, validated_job_authorization(row['approved_start']))
                if control.get('stop') or control.get('cleanup') or row.get('status') != 'ready':
                    raise VastError('Approved job was stopped or is no longer ready', 409)
            except VastError as exc:
                state, automatic, reason = 'blocked', False, str(exc)
    elif row.get('rental_authorization_id'):
        from backend.vast.vast_jobs import job_id
        authorization = job_id(row['rental_authorization_id'])
        state = 'previous_start_unconfirmed'
        reason = 'No durable automatic-start consent exists. This prepared job will not start automatically; review the existing job before a paid start.'
        journal = service._load_journal(authorization) if owner else {}
        if (journal.get('owner') == owner and journal.get('action') == 'run_vast_optimizer'
                and journal.get('name') == row.get('config_name') and journal.get('phase') == 'completed'):
            receipt = journal.get('result') or {}
            if receipt.get('status') == 'failed' and receipt.get('not_started') is True:
                state = 'failed'
                reason = service._path_free_error(receipt.get('error') or 'Previous approval failed before rental acceptance')
    return {'state': state, 'automatic_start': automatic, 'can_reuse_prepared_job': reusable,
            'new_approval_required': reusable or state == 'blocked', 'reason': reason}


def list_jobs(service, args, *, owner: str | None = None):
    """Discover full cloud IDs and authority using only bounded local status reads."""
    from backend.ai.ai_capabilities import AICapabilityError
    from backend.vast.vast_pool import rental_limit, rental_reservations
    version = service._optimizer_version(args)
    if version not in {'v8', 'v9'}:
        raise AICapabilityError('Select PB8 or PB9 cloud optimizer')
    limit = service._limit(args, maximum=100)
    offset = args.get('offset', 0)
    if type(offset) is not int or offset < 0 or offset > 100000:
        raise AICapabilityError('Choose a valid cloud job offset')
    name = service._name(args['name']) if args.get('name') is not None else None
    queue = CloudQueue()
    rows = [row for row in checked(queue.store.list) if row.get('kind') not in {'worker', 'calibration'}
            and not row.get('loop_id') and not row.get('deleted_at')
            and row.get('runtime', 'pb8') == ('pb9' if version == 'v9' else 'pb8')
            and (name is None or row.get('config_name') == name)]
    return {'version': version, 'execution': 'vast', 'total': len(rows), 'offset': offset,
            'has_more': offset + limit < len(rows),
            'rental_capacity': {'active_or_pending_rentals': len(checked(rental_reservations, queue.store)),
                                'max_rentals': checked(rental_limit, queue.read())},
            'items': [read_job(service, {'version': version, 'job_id': row['id']}, owner=owner)
                      for row in rows[offset:offset + limit]]}


def read_job(service, args, *, owner: str | None = None):
    """Read one generation-bound cloud job and optionally open its existing GUI log."""
    from backend.ai.ai_capabilities import AICapabilityError
    from backend.vast.vast_jobs import job_id
    version = service._optimizer_version(args)
    if version not in {'v8', 'v9'}:
        raise AICapabilityError('Select PB8 or PB9 cloud optimizer')
    identifier = checked(job_id, args.get('job_id'))
    queue = CloudQueue()
    row = checked(queue.store.read, identifier)
    if row.get('runtime', 'pb8') != ('pb9' if version == 'v9' else 'pb8') or row.get('kind') == 'worker' or row.get('loop_id'):
        raise AICapabilityError('Cloud optimizer job does not belong to the selected generation')
    result = {key: row.get(key) for key in ('id', 'config_name', 'status', 'rental_state', 'lease_id', 'created_at', 'iterations', 'workers')}
    result.update(version=version, execution='vast')
    from backend.vast.vast_single_job import execution_status
    result.update(checked(execution_status, queue, row))
    result['job_status'] = row.get('status')
    result['rental_state'] = result['worker_rental_state']
    result['status'] = result['execution_phase']
    if version == 'v9':
        result['valid_results'] = {k: v for k, v in (row.get('valid_results') or {}).items()
                                   if k in ('valid', 'checked') and type(v) is int}
        result['pareto_count'] = row.get('pareto_count')
        result['convergence'] = {k: v for k, v in (row.get('convergence') or {}).items()
                                 if k in ('phase', 'reason', 'checked_exact', 'last_improvement_exact', 'remaining')}
        if row.get('result_path'):
            result['run_resource'] = service._virtual_uri('optimizer-run', version, row['result_path'])
    if args.get('diagnose') is True:
        if version != 'v9' or row.get('deleted_at') or row.get('kind') == 'calibration':
            raise AICapabilityError('Select an available PB9 optimizer job for diagnostics')
        from backend.ai.ai_optimizer_diagnostics import cloud_job
        result['diagnostics'] = checked(cloud_job, queue.store, identifier, row, args)
    result['approval'] = checked(_approval_status, service, queue, row, result, owner)
    if result['approval']['reason'] and not result['start_error']:
        result['start_error'] = result['approval']['reason']
    scope = row.get('approved_start')
    if scope:
        result['approved_limits'] = {'hours': scope['hours'], 'budget': scope['budget'],
                                     'max_price': scope['settings']['max_price'],
                                     'max_rentals': scope['settings']['max_rentals'],
                                     'runtime_starts_at': 'rental_acceptance_or_gpu_handover'}
    if row.get('convergence_config') is not None:
        try:
            result['convergence_config'] = validate_config(row['convergence_config'], runtime=row.get('runtime', 'pb8'))
        except ValueError as exc:
            raise AICapabilityError(str(exc)) from None
    if args.get('open_log') is True:
        result['ui_action'] = {'type': 'page.perform_action', 'target': {'page_key': version + '_optimize', 'version': version},
            'payload': {'action': 'show_log', 'entity': {'kind': 'optimizer_queue_item', 'name': 'vast:' + identifier}}}
    return result
