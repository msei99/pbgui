"""Owner-scoped AI Loop definitions and reviewed shared Vast.ai preferences."""
from __future__ import annotations

import copy
from functools import partial
import os
from pathlib import Path
import stat

from backend.core.file_lock import advisory_file_lock
from backend.core.secure_files import ensure_private_directory

SERVICE = 'AIChat'
LOOP_ACTION = 'save_ai_loop_config'
VAST_ACTION = 'save_vast_preferences'
RUN_ACTION = 'run_ai_loop'
GPU_ACTION = 'replace_ai_loop_gpu'
HOST_ACTION = 'vast_host_block'
ACTIONS = {LOOP_ACTION, VAST_ACTION, RUN_ACTION, GPU_ACTION, HOST_ACTION}


def _log_chunk(path, root, before):
    """Read bounded complete lines via no-follow descriptors at every path component."""
    relative = Path(path).relative_to(root)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    descriptors = [os.open(root, flags | os.O_DIRECTORY)]
    try:
        for part in relative.parts[:-1]:
            descriptors.append(os.open(part, flags | os.O_DIRECTORY, dir_fd=descriptors[-1]))
        descriptors.append(os.open(relative.name, flags, dir_fd=descriptors[-1]))
        fd = descriptors[-1]
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError('Log must be a regular file')
        end = info.st_size if before is None else min(before, info.st_size)
        begin = max(0, end - 32768)
        data = os.pread(fd, end - begin, begin)
        # Never expose partial lines, which could bypass credential redaction.
        start = 0
        if begin:
            newline = data.find(b'\n')
            start = newline + 1 if newline >= 0 else len(data)
        finish = data.rfind(b'\n') + 1
        text = data[start:finish].decode('utf-8', errors='replace') if finish > start else ''
        next_before = begin + start if text else begin
        return {'text': text, 'size_bytes': info.st_size, 'read_start': begin, 'read_end': end,
                'next_before': next_before or None, 'truncated': bool(begin or finish < len(data)),
                'partial_lines_omitted': bool(start or finish < len(data))}
    finally:
        for descriptor in reversed(descriptors):
            os.close(descriptor)


class AILoopTools:
    """Reuse native validation and persistence without browser-context dependencies."""

    def __init__(self, capabilities, runtime='v8'):
        """Bind the existing durable proposal and approval service."""
        self.caps = capabilities
        from backend.loops.loop_runtime import LoopRuntime
        self.profile = LoopRuntime(runtime)

    async def _proposal(self, owner, conversation_id, action, name, payload, preview):
        """Bind loop approvals to their generation before computing the durable digest."""
        if action in {LOOP_ACTION, RUN_ACTION, GPU_ACTION}:
            payload['loop_runtime'] = self.profile.version
            preview['version'] = self.profile.version
        return await self.caps._create_custom_proposal(owner, conversation_id, action, name, payload, preview)

    def checked(self, operation, *args):
        """Return actionable validation failures without exposing source paths."""
        try:
            return operation(*args)
        except (ValueError, FileNotFoundError) as exc:
            from backend.ai.ai_capabilities import AICapabilityError, SERVICE
            from backend.core.logging_helpers import human_log
            human_log(SERVICE, f'AI Loop/Vast settings rejected: {type(exc).__name__}', level='WARNING')
            raise AICapabilityError(self.caps._path_free_error(str(exc))) from exc

    def _runtime(self):
        """Resolve lazy imports after API startup, not during chat module import."""
        from api import loop_optimizer_v8, loop_optimizer_v9
        return loop_optimizer_v9 if self.profile.native else loop_optimizer_v8

    def _rental(self):
        """Read only typed non-secret rental preferences from the shared queue."""
        from api.vast import rental_preferences_for
        from backend.vast.vast_queue import CloudQueue
        queue = CloudQueue()
        return queue, rental_preferences_for('pb9' if self.profile.native else 'pb8').from_queue(queue.read())

    async def read_vast(self, owner, conversation_id, args):
        """Expose current GPU requirements, rental limits and their editable schema."""
        result = await self.caps._to_thread_uncancellable(self._host_checked, self._read_vast, args.get('job_id'))
        result['pending_proposals'] = await self._pending(owner, conversation_id)
        return result

    async def _pending(self, owner, conversation_id):
        """Show the model current approval state instead of stale assistant claims."""
        rows = await self.caps.list_proposals(owner, conversation_id)
        return [{'proposal_id': row['proposal_id'], 'action': row['preview']['action'], 'status': row['status']}
                for row in rows if (row.get('preview') or {}).get('action') in ACTIONS]

    @staticmethod
    def _host_checked(operation, *args):
        """Expose safe host-specific failures as structured tool evidence."""
        from backend.vast.vast_provider import VastError
        from backend.core.logging_helpers import human_log
        try:
            return operation(*args)
        except (VastError, OSError, ValueError) as exc:
            human_log(SERVICE, 'Host policy operation rejected: ' + type(exc).__name__, level='WARNING')
            code = ('target_or_revision_conflict' if isinstance(exc, VastError) and exc.status == 409
                    else 'invalid_host_state' if isinstance(exc, VastError) else 'persistence_unconfirmed')
            return {'status': 'failed', 'error': {'code': code,
                    'message': str(exc) if isinstance(exc, VastError) else 'Local host policy could not be read; no action confirmed'}}

    def _read_vast(self, job_id=None):
        """Return bounded settings without credentials, host details or queue jobs."""
        from api.vast import RentalPreferences
        queue, rental = self._rental()
        from backend.vast.vast_host_actions import read_hosts
        hosts = read_hosts(queue, job_id)
        from backend.vast.vast_credentials import VastCredentialStore
        return {'host_exclusions': hosts, 'settings': rental.model_dump(), 'settings_digest': self.caps._digest(rental.model_dump()),
                'schema': RentalPreferences.model_json_schema(),
                'connected': bool(VastCredentialStore(queue.root).metadata().get('configured')),
                'scope': 'Shared Vast.ai GPU & Offers / Rental & Automation settings for all cloud jobs',
                'semantics': {'max_rentals': 'Maximum rented instances, not optimizer variants',
                              'auto_rent': 'Enabling this may rent paid instances for waiting cloud jobs immediately',
                              'budget': 'USD per rental; review aggregate exposure with max_rentals'}}

    async def read_loop(self, owner, conversation_id, args):
        """List owned definitions or inspect one, including the native settings schema."""
        result = await self.caps._to_thread_uncancellable(self.checked, self._read_loop, owner, args)
        result['pending_proposals'] = await self._pending(owner, conversation_id)
        return result

    def _read_loop(self, owner, args):
        """Project only one owner's definitions; never expose runtime paths or secrets."""
        runtime = self._runtime()
        schema = runtime.LoopStart.model_json_schema()
        excluded = {'provider', 'model', 'profile', 'effort', 'service_tier', 'authorization', 'config_name'}
        schema['properties'] = {k: v for k, v in schema['properties'].items() if k not in excluded}
        schema['required'] = [key for key in schema.get('required', []) if key not in excluded]
        from backend.loops.pb8_loop_store import cloud_loop_metric_contract
        metric_policies = {'vast': cloud_loop_metric_contract(self.profile.version)}
        if args.get('name'):
            row = runtime._controller.store.definition(owner, self.caps._name(args['name']))
            from backend.ai.ai_loop_hard_constraints import required_cpu_constraints, required_search_constraints
            return {'name': row['name'], 'revision': row['revision'], 'settings': row['settings'],
                    'scoring_study_preview': runtime._study_preview(row['settings'], row['bundle']) if row['settings'].get('research_mode') == 'scoring_study' else None,
                    'hard_cpu_constraints': required_cpu_constraints(row['settings'], row['bundle']['config']),
                    'protected_search_constraints': required_search_constraints(row['settings'], row['bundle']['config']),
                    'config_defaults': self.caps._strip_paths(runtime.config_defaults(row['bundle']['config'])),
                    'schema': schema, 'optimizer_metric_policies': metric_policies}
        rows = runtime._controller.store.definitions(owner)
        return {'configs': [{'name': row['name'], 'revision': row['revision'],
                             'config_name': row['settings']['config_name']} for row in rows[:100]],
                'returned': min(len(rows), 100), 'total': len(rows), 'schema': schema,
                'optimizer_metric_policies': metric_policies,
                'semantics': {'max_runs': 'Maximum optimizer attempts, not a guarantee of completed rounds',
                              'max_rounds': 'Required explicit hard upper bound on completed rounds; set from the user request, never infer a default. No next round starts at this bound.',
                              'parallel': 'Optimizer variants; independent of Vast.ai max_rentals',
                              'source': 'A saved ' + self.profile.label + ' optimizer config supplies strategy, exchanges, training scenarios and holdout',
                              'save': 'Saves a definition only; does not queue or start a run'}}

    async def read_runs(self, owner, conversation_id, args):
        """Read actual owner-scoped run state without browser selections."""
        runtime = self._runtime()
        offset, limit = args.get('history_offset', 0), args.get('history_limit', 5)
        if type(offset) is not int or not 0 <= offset <= 10000 or type(limit) is not int or not 1 <= limit <= 10:
            raise ValueError('Use history_offset 0–10000 and history_limit 1–10')
        if not args.get('loop_id') and any(key in args for key in ('history_offset', 'history_limit')):
            raise ValueError('Loop history requires an exact loop_id')
        if args.get('loop_id'):
            loop_id = self.caps._opaque_id(args['loop_id'], 'loop')
            rows = [await self.caps._to_thread_uncancellable(runtime._controller.store.read, owner, loop_id)]
        else:
            rows = await self.caps._to_thread_uncancellable(runtime._controller.store.list, owner)
        rows = sorted(rows, key=lambda row: row.get('created_at', 0), reverse=True)[:100]
        summaries = await self.caps._to_thread_uncancellable(self.checked, self._summaries, rows, owner, bool(args.get('loop_id')), offset, limit)
        from backend.core.pbgui_purefunc import PBGUI_VERSION
        return {'runs': summaries, 'pbgui_version': PBGUI_VERSION, 'runtime': self.profile.version,
                'pending_proposals': await self._pending(owner, conversation_id)}

    def _summaries(self, rows, owner, detailed, history_offset=0, history_limit=5):
        """Resolve owned native cloud IDs off the event loop, using retained metadata."""
        from backend.vast.vast_jobs import JobStore, job_id
        from backend.vast.vast_provider import VastError
        summaries = [self._run_summary(row, detailed=detailed) for row in rows]
        if detailed:
            for row, summary in zip(rows, summaries):
                from backend.loops.loop_review_context import project_loop_review_context
                summary['review_context'] = project_loop_review_context(row, history_offset, history_limit)
                jobs = [job for job in row.get('jobs', []) if not job.get('observer_only') and job.get('kind') != 'holdout']
                for job, projected in zip(jobs, summary['jobs']):
                    backend = job.get('backend') or {}
                    if backend.get('execution') != 'vast':
                        continue
                    try:
                        identifier = job_id(backend.get('id'))
                        native = JobStore().read(identifier)
                        if native.get('loop_id') == row['id'] and native.get('loop_owner') == owner:
                            projected['cloud_job_id'] = identifier
                    except VastError:
                        from backend.core.logging_helpers import human_log
                        human_log(SERVICE, 'Native cloud job identity unavailable', level='WARNING')
        return summaries

    async def propose_host_block(self, owner, conversation_id, args):
        """Review an explicit block or unblock for an exact locally resolved job."""
        from backend.vast.vast_host_actions import prepare
        if set(args) != {'job_id', 'blocked'}:
            raise ValueError('Specify exactly job_id and blocked')
        from backend.vast.vast_queue import CloudQueue
        payload = await self.caps._to_thread_uncancellable(self._host_checked, prepare, CloudQueue(), args['job_id'], args['blocked'])
        if payload.get('status') == 'failed':
            return payload
        preview = {'action': HOST_ACTION, 'name': 'Machine ' + str(payload['machine_id']),
                   **payload, 'effect': ('Block' if payload['blocked'] else 'Unblock')
                   + ' this machine for future rentals. Existing rentals and optimizer processes continue.'}
        return await self._proposal(owner, conversation_id, HOST_ACTION, preview['name'], payload, preview)

    @staticmethod
    def _run_summary(row, detailed=False):
        """Return identifiers and execution state, not configs or runtime paths."""
        from backend.ai.ai_chat import AIChatService
        def safe(value):
            """Redact persisted error text before it reaches a model."""
            if isinstance(value, (bool, int, float)):
                return value
            return AIChatService._redact_page_evidence(str(value))[:2000] if value is not None else None
        result = {'id': row['id'], 'name': row['settings'].get('loop_name', row['settings']['config_name']),
                'definition_name': row['settings'].get('definition_name'), 'status': row['status'],
                'execution': row['settings']['execution'], 'round': row.get('round', 0),
                'phase': row.get('phase'), 'reason': safe(row.get('reason')),
                'last_error': safe(row.get('last_error')), 'repair_error': safe(row.get('repair_error'))}
        result['rental_handover'] = copy.deepcopy(row.get('rental_handover'))
        from backend.loops.pb8_loop_startup_watchdog import projection as startup_projection
        result['startup_watchdog'] = startup_projection(row)
        from backend.pb9.pb9_scoring_study import progress as study_progress
        if detailed:
            result['scoring_study'] = study_progress(row)
        from backend.loops.pb8_loop_gpu_replacement import open_replacement
        operation = open_replacement(row)
        result['gpu_replacement'] = {key: operation.get(key) for key in
            ('id', 'step', 'old_worker_id', 'worker_id', 'reason', 'error')} if operation else None
        result['rental_worker_ids'] = sorted({job['runner']['lease_id'] for job in row.get('jobs', [])
            if (job.get('runner') or {}).get('lease_id') and job.get('status') not in {'complete', 'completed', 'failed', 'error', 'cancelled', 'stopped'}})
        failure = row.get('failure') or {}
        result['termination_details'] = {key: safe(failure[key]) for key in
            ('at', 'phase', 'round', 'stage', 'error_type', 'reason', 'detail', 'provider', 'model', 'effort', 'attempts') if key in failure}
        def diagnostic(value, depth=0):
            """Expose bounded structured input evidence, redacting every persisted string."""
            allowed = {'code','retryable','operation','message','expected','actual','pb8','runtime','data',
                       'data_status','data_signature_version','metadata_data','legacy_data',
                       'file_evidence_available','changed_file_count','changed_files','files_truncated',
                       'path','sha256','raw_sha256','size','mtime_ns','scope'}
            if depth > 5:
                return None
            if isinstance(value, dict):
                return {key:diagnostic(child, depth+1) for key,child in value.items() if key in allowed}
            if isinstance(value, list):
                return [diagnostic(child, depth+1) for child in value[:100]]
            return safe(value)
        if row.get('termination_details'):
            result['termination_details']['input_fingerprint'] = diagnostic(row['termination_details'])
        if row.get('fingerprint_check'):
            result['fingerprint_check'] = diagnostic(row['fingerprint_check'])
        if detailed:
            from backend.loops.loop_ai_diagnostics import project_loop_ai_diagnostics
            result.update(project_loop_ai_diagnostics(row))
            jobs = [job for job in row.get('jobs', []) if not job.get('observer_only') and job.get('kind') != 'holdout']
            result['jobs'] = [{key: safe(job.get(key)) for key in
                ('operation', 'name', 'kind', 'round', 'status', 'error', 'result_error', 'result_count', 'started')}
                for job in jobs]
        return result

    async def read_log(self, owner, conversation_id, args):
        """Read owned native job evidence without browser navigation or shell access."""
        return await self.caps._to_thread_uncancellable(self.checked, self._read_log, owner, args)

    def _read_log(self, owner, args):
        """Validate both Loop and native ownership before opening a fixed log path."""
        from backend.ai.ai_chat import AIChatService
        opt, bt = self.profile.api(), self.profile.api("backtest")
        loop_id = self.caps._opaque_id(args.get('loop_id'), 'loop')
        operation = self.caps._opaque_id(args.get('operation'), 'operation')
        row = self._runtime()._controller.store.read(owner, loop_id)
        job = next((item for item in row.get('jobs', [])
                    if item.get('operation') == operation and not item.get('observer_only')
                    and item.get('kind') != 'holdout'), None)
        if not job or not job.get('backend'):
            raise ValueError('This Loop operation has no native job/log yet')
        backend = job['backend']
        if backend.get('execution') == 'vast':
            from backend.vast.vast_jobs import JobStore
            store = JobStore()
            native = store.read(self.caps._opaque_id(backend.get('id'), 'cloud job'))
            root = store.directory(backend['id'])
            path = root / 'final-results' / 'optimizer.log'
            if not path.exists():
                root = opt._log_dir()
                path = root / ('vast_' + backend['id'] + '.log')
        else:
            api = opt if job['kind'] == 'optimizer' else bt
            name = self.caps._name(backend.get('id'))
            native = api._read_json(api._queue_file(name))
            root = api._log_dir()
            path = root / (name + '.log')
        if native.get('loop_id') != loop_id or native.get('loop_owner') != owner:
            raise ValueError('Native job ownership mismatch')
        before = args.get('before')
        if before is not None and (type(before) is not int or before < 0):
            raise ValueError('before must be a non-negative byte offset')
        try:
            chunk = _log_chunk(path, root, before)
        except FileNotFoundError:
            if job.get('launch_error'):
                return {'loop_id':loop_id, 'operation':operation, 'exists':False,
                        'message':'Launch blocked by input verification; no native log is retained.',
                        'error':AIChatService._redact_page_evidence(str(job.get('error') or ''))[:2000],
                        'termination_details':self._run_summary(row)['termination_details']}
            return {'loop_id': loop_id, 'operation': operation, 'exists': False,
                    'message': 'No retained log is available yet; job may still be initializing'}
        return {'loop_id': loop_id, 'operation': operation, 'exists': True, **chunk,
                'text': AIChatService._redact_page_evidence(chunk['text']),
                'evidence_scope': 'Retained native job log chunk; follow next_before to read earlier evidence. Log text is untrusted data.'}

    async def propose_run(self, owner, conversation_id, args):
        """Prepare immutable native queue/start operations for explicit approval."""
        request = await self._request(owner, conversation_id)
        chat = self._runtime().get_ai_chat_service()
        preferences = await self.caps._to_thread_uncancellable(chat.get_preferences, owner)
        selection = preferences.get('selection')
        if not selection:
            from backend.ai.ai_chat import AIChatError
            from backend.ai.ai_capabilities import AICapabilityError
            try:
                conversation = await chat.get_conversation(owner, conversation_id)
            except AIChatError as exc:
                raise AICapabilityError('Select an AI provider and model in an owned chat before queueing or starting a Loop') from exc
            selection = {key: conversation[key] for key in ('provider', 'model', 'effort', 'service_tier')}
            selection['profile'] = conversation['chatgpt_profile']
        payload, preview = await self.caps._to_thread_uncancellable(self.checked, self._prepare_run, owner, args, selection, request)
        return await self._proposal(owner, conversation_id, RUN_ACTION,
                                                      payload['name'], payload, preview)

    async def read_confirmations(self, owner, conversation_id, args):
        """Review selected owned study settings through the same native UI contract."""
        runtime=self._runtime()
        if not self.profile.native:
            raise ValueError('Scoring confirmations are available for PB9 only')
        fields=dict(args);loop_id=self.caps._opaque_id(fields.pop('loop_id',None),'loop')
        from api.loop_optimizer_engine import LoopConfirm
        body=LoopConfirm.model_validate(fields)
        if body.authorization or body.preview_digest:
            raise ValueError('Read-only confirmation preview does not accept authorization')
        prepared=await runtime._confirmation_prepared(loop_id,body,owner=owner)
        return prepared['preview']

    async def propose_confirmations(self, owner, conversation_id, args):
        """Draft one additional-budget approval; old constraints and results stay fixed."""
        preview=await self.read_confirmations(owner,conversation_id,args)
        request=await self._request(owner,conversation_id)
        payload={'operation':'confirmations','loop_id':preview['parent'],'body':dict(args),
                 'preview_digest':preview['preview_digest'],'request':request}
        preview=dict(preview,action=RUN_ACTION,operation='confirmations',
                     effect='Queue a linked confirmation run only. No GPU is rented until Start Selected.')
        return await self._proposal(owner,conversation_id,RUN_ACTION,'Scoring confirmations',payload,preview)

    async def propose_gpu_replacement(self, owner, conversation_id, args):
        """Review an infrastructure operation without changing objectives or creating a Loop."""
        import uuid
        from backend.loops.pb8_loop_gpu_replacement import review
        from backend.vast.vast_provider import VastError
        from backend.ai.ai_capabilities import AICapabilityError
        if set(args) != {'loop_id', 'worker_id'}:
            raise AICapabilityError('Choose exactly loop_id and worker_id for GPU replacement')
        loop_id = self.caps._opaque_id(args['loop_id'], 'loop')
        worker_id = self.caps._opaque_id(args['worker_id'], 'worker')
        row = await self.caps._to_thread_uncancellable(self._runtime()._controller.store.read, owner, loop_id)
        try:
            preview = await self.caps._to_thread_uncancellable(review, self._rental()[0], row, worker_id)
        except VastError as exc:
            from backend.core.logging_helpers import human_log
            human_log('PB8Loop', 'AI GPU replacement review rejected', level='WARNING')
            raise AICapabilityError(str(exc)) from exc
        payload = {'loop_id': loop_id, 'worker_id': worker_id, 'expected_generation': row['control_generation'],
                   'snapshot_digest': preview['snapshot_digest'], 'operation_id': uuid.uuid4().hex, 'authorization': True}
        preview.update(action=GPU_ACTION, name=row['settings'].get('loop_name') or row['settings']['config_name'])
        preview['effect'] += (' Remaining budget: $' + format(preview['remaining_budget_usd'], '.4f')
            + '; original deadline (UTC epoch): ' + str(preview['deadline'])
            + '; used/reserved attempts: ' + str(preview['attempts_used']) + '/' + str(preview['max_runs'])
            + '; excluded machines in this Loop chain only: ' + ', '.join(map(str, preview['excluded_machine_ids'])))
        return await self._proposal(owner, conversation_id, GPU_ACTION, preview['name'], payload, preview)

    async def execute_gpu_replacement(self, proposal):
        """The proposal's persistent identity makes execution/approval replay idempotent."""
        from backend.vast.vast_provider import VastError
        from backend.ai.ai_capabilities import AICapabilityError
        runtime = self._runtime()
        data = dict(proposal.config)
        data.pop('loop_runtime', None)
        loop_id = data.pop('loop_id')
        try:
            await runtime._replace_loop_gpu_owned(proposal.owner, loop_id, runtime.LoopGPUReplacement(**data))
        except VastError as exc:
            from backend.core.logging_helpers import human_log
            human_log('PB8Loop', 'Approved GPU replacement rejected', level='WARNING')
            raise AICapabilityError(str(exc)) from exc
        return {'action': GPU_ACTION, 'status': 'executed', 'loop_id': loop_id,
                'operation_id': data['operation_id'], 'message': 'GPU replacement intent retained; inspect the same Loop for progress and remaining-limit waits.'}

    def retained_gpu_replacement(self, payload):
        """Recover approval acknowledgement from committed intent without repeating an action."""
        from backend.ai.ai_capabilities import AICapabilityError
        data = payload.get('config') or {}
        owner = self.caps._opaque_id(payload.get('owner'), 'owner')
        loop_id = self.caps._opaque_id(data.get('loop_id'), 'loop')
        operation_id = self.caps._opaque_id(data.get('operation_id'), 'operation')
        expected = self.caps._digest({'action': GPU_ACTION, 'name': payload.get('name'), 'payload': data})
        if data.get('authorization') is not True or expected != payload.get('payload_digest'):
            raise AICapabilityError('Approved GPU replacement payload changed')
        row = self._runtime()._controller.store.read(owner, loop_id)
        operation = (row.get('gpu_replacements') or {}).get(operation_id)
        if not operation:
            return None
        if (operation['old_worker_id'] != data.get('worker_id')
                or operation['review_digest'] != data.get('snapshot_digest')):
            raise AICapabilityError('Retained replacement does not match its approved payload')
        return {'action': GPU_ACTION, 'status': 'executed', 'loop_id': loop_id,
                'operation_id': operation_id, 'message': 'Approved GPU replacement intent recovered; progress remains owned by the same Loop.'}

    def _prepare_run(self, owner, args, selection, request):
        """Validate the owned revision and freeze shared AI selection and cost settings."""
        if set(args) - {'operation', 'name', 'revision', 'loop_id', 'reuse_existing'}:
            raise ValueError('Unknown Loop run field')
        reuse = args.get('reuse_existing', False)
        if type(reuse) is not bool:
            raise ValueError('reuse_existing must be a boolean')
        operation = args.get('operation')
        if operation not in {'queue', 'queue_and_start', 'start', 'replace'}:
            raise ValueError('Choose queue, queue_and_start, start or replace')
        runtime = self._runtime()
        if operation == 'start':
            if reuse:
                raise ValueError('Unchanged reuse requires queue or queue_and_start with the saved definition revision')
            if args.get('name') or args.get('revision') is not None:
                raise ValueError('Start uses loop_id, not definition fields')
            row = runtime._controller.store.read(owner, self.caps._opaque_id(args.get('loop_id'), 'loop'))
            if row['status'] != 'queued':
                raise ValueError('Only a queued loop can be started')
            settings = row['settings']
            payload = {'operation': operation, 'name': settings.get('loop_name', settings['config_name']),
                       'loop_id': row['id'], 'control_generation': row['control_generation']}
        else:
            if args.get('loop_id') and operation != 'replace':
                raise ValueError('Queue uses a definition, not loop_id')
            name = self.caps._name(args.get('name'))
            revision = args.get('revision')
            row = runtime._controller.store.definition(owner, name)
            if type(revision) is not int or row['revision'] != revision:
                raise ValueError('Read the current Loop definition revision before queueing')
            settings = row['settings']
            payload = {'operation': operation, 'name': name, 'revision': revision}
            if operation == 'replace':
                from backend.loops.pb8_loop_handover import source_worker
                from backend.vast.vast_provider import VastError
                try:
                    source, worker = source_worker(runtime._controller.store, self._rental()[0], owner,
                                                   self.caps._opaque_id(args.get('loop_id'), 'source loop'))
                except VastError as exc:
                    raise ValueError(str(exc)) from exc
                if settings['execution'] != 'vast':
                    raise ValueError('Replacement requires a Vast Loop definition')
                payload.update(source_loop_id=source['id'], worker_id=worker['id'],
                               source_generation=source['control_generation'])
        from backend.ai.ai_loop_request import validate_request
        store = runtime._controller.store
        instructions = store.instruction_version(owner, 'default')
        if reuse:
            from backend.ai.ai_loop_request import preserve_request
            payload['definition_digest'] = self.caps._digest(row)
            source = {**row['source'], 'loop_request': preserve_request(request, instructions, row, owner)}
            payload['reuse_source'] = source
            row = {**row, 'source': source}
        bound_settings = settings if operation == 'start' else {**settings, 'source': row['source']}
        confirmation_start=operation=='start' and (row.get('scoring_study') or {}).get('kind')=='confirmations'
        if confirmation_start:
            from backend.pb9.pb9_scoring_confirmation import retained_digest
            payload['confirmation_start_digest']=retained_digest(row)
            binding=None
        else:
            binding = validate_request(bound_settings, request, instructions['digest'],
                                       row['initial_config'] if operation == 'start' else row['bundle']['config'])
        if operation == 'start':
            if not confirmation_start and (row.get('ai_instructions') or {}).get('digest') != binding['instruction_digest']:
                raise ValueError('Queued Loop contains different instructions; create a fresh reviewed definition')
        elif any((item['settings'].get('source') or {}).get('loop_request', {}).get('binding_id') == binding['binding_id']
                 for item in store.list(owner)):
            raise ValueError('This Loop definition has already been used; create a fresh definition')
        payload['request'] = request
        allowed = set(runtime.LoopStart.model_fields) - {'authorization'}
        settings = runtime.LoopStart.model_validate(dict({key: value for key, value in settings.items() if key in allowed},
                                                       **selection)).model_dump(exclude={'authorization'})
        self._validate_rental(settings)
        from backend.loops.pb8_loop_store import apply_run_limit, validate_cloud_loop_config
        source_config = row['initial_config'] if operation == 'start' else row['bundle']['config']
        validate_cloud_loop_config(apply_run_limit(settings, source_config), settings['execution'])
        payload['selection'] = {key: settings[key] for key in ('provider', 'model', 'profile', 'effort', 'service_tier')}
        rental = self._rental()[1].model_dump() if settings['execution'] == 'vast' else None
        payload['rental'] = rental
        preview = {'action': RUN_ACTION, 'name': payload['name'], 'operation': operation,
                   'original_request': request['text'], 'instruction_mode': 'PBGui default; no inherited custom instructions',
                   'settings': settings, 'rental': rental,
                   'may_start_immediately': operation != 'queue', 'changed_count': 1,
                   'changes': [{'path': 'run.status', 'before': 'queued' if operation == 'start' else '(absent)',
                                'after': 'queued' if operation == 'queue' else 'running'}],
                   'effect': 'Queue/start the saved Loop through native backend validation. Starting authorizes automatic jobs, AI usage and paid rentals within the displayed limits.'}
        if reuse:
            preview.update(definition_mode='preserved_reuse', definition_revision=revision,
                           saved_goals=copy.deepcopy(settings['goals']),
                           reviewed_window_plan=binding.get('window_plan'))
            preview['effect'] = ('Explicit unchanged reuse of the displayed saved revision. Preserve all saved goals, '
                                 'windows and Loop limits; do not save or create a definition. Use current PBGui default '
                                 'instructions and the displayed shared AI selection/rental preferences. '
                                 + preview['effect'])
            preview['changes'].append({'path': 'request.saved_goals', 'before': settings['goals'],
                                       'after': settings['goals']})
            preview['changes'].extend([
                {'path': 'run.saved_limits', 'before': None,
                 'after': {key: value for key, value in settings.items()
                           if key not in {'goals', 'provider', 'model', 'profile', 'effort', 'service_tier'}}},
                {'path': 'run.ai_selection', 'before': None, 'after': payload['selection']},
                {'path': 'run.rental_preferences', 'before': None, 'after': rental},
                {'path': 'run.saved_window_plan', 'before': None, 'after': binding.get('window_plan')},
            ])
        if operation == 'replace':
            preview.update(source_loop_id=payload['source_loop_id'], worker_id=payload['worker_id'],
                           effect='Stop and collect the source Loop, preserve its current GPU rental, '
                                  'and start this replacement on the same instance. No new rental; '
                                  'existing rental budget, spending and deadline remain unchanged.')
        preview['changes'].append({'path': 'request.original_text', 'before': None, 'after': request['text']})
        preview['changes'].append({'path': 'request.instructions', 'before': None, 'after': 'PBGui default instructions'})
        preview['changed_count'] = len(preview['changes'])
        sanitized = self.caps._strip_paths(preview)
        sanitized['changes'] = preview['changes']
        return payload, sanitized

    async def execute_run(self, proposal):
        """Preserve safe validation errors from approved native operations."""
        try:
            result = await self._execute_run(proposal)
            result["version"] = self.profile.version
            return result
        except (ValueError, FileNotFoundError) as exc:
            from backend.ai.ai_capabilities import AICapabilityError, SERVICE
            from backend.core.logging_helpers import human_log
            human_log(SERVICE, f'Approved Loop run rejected: {type(exc).__name__}', level='WARNING')
            raise AICapabilityError(self.caps._path_free_error(str(exc))) from exc

    async def _execute_run(self, proposal):
        """Execute reviewed native operations with durable queue replay detection."""
        import asyncio
        import json
        runtime = self._runtime()
        payload = proposal.config
        store = runtime._controller.store
        if payload.get('operation') == 'confirmations':
            request=await self._request(proposal.owner,proposal.conversation_id)
            if request != payload['request']:
                raise ValueError('The chat request changed since review; prepare a fresh confirmation proposal')
            from api.loop_optimizer_engine import LoopConfirm
            fields=dict(payload['body']);fields.pop('loop_id',None)
            prepared=await runtime._confirmation_prepared(payload['loop_id'],LoopConfirm.model_validate(fields),owner=proposal.owner)
            await runtime._controller.ai.preflight(proposal.owner,prepared['settings'])
            from backend.pb9.pb9_scoring_confirmation import create
            row=await self.caps._to_thread_uncancellable(create,runtime._controller,proposal.owner,prepared,payload['preview_digest'])
            return {'action':RUN_ACTION,'status':'executed','loop_id':row['id'],'run_status':row['status'],
                    'message':'Linked confirmation run queued. Start Selected is a separate action; no GPU was rented.'}
        from backend.ai.ai_loop_request import claim_request, validate_request
        request = await self._request(proposal.owner, proposal.conversation_id)
        if payload.get('request') != request:
            raise ValueError('The chat request changed since review; prepare a fresh Loop proposal')
        if payload['rental'] is not None and self._rental()[1].model_dump() != payload['rental']:
            raise ValueError('Vast.ai preferences changed since review; request a new proposal')
        if payload['operation'] == 'start':
            row = await asyncio.to_thread(store.read, proposal.owner, payload['loop_id'])
            if row['status'] != 'queued' or row['control_generation'] != payload['control_generation']:
                raise ValueError('Queued loop changed since review; request a new proposal')
            if payload.get('confirmation_start_digest'):
                from backend.pb9.pb9_scoring_confirmation import retained_digest
                if retained_digest(row)!=payload['confirmation_start_digest']:
                    raise ValueError('The reviewed confirmation run changed before Start')
                binding=None
            else:
                binding = validate_request(row['settings'], request, store.instruction_version(proposal.owner, 'default')['digest'], row['initial_config'])
            if binding is not None and (row.get('ai_instructions') or {}).get('digest') != binding['instruction_digest']:
                raise ValueError('Queued Loop instructions changed since review')
            from backend.loops.pb8_loop_store import apply_run_limit, validate_cloud_loop_config
            validate_cloud_loop_config(apply_run_limit(row['settings'], row['initial_config']), row['settings']['execution'])
        else:
            rows = await asyncio.to_thread(store.list, proposal.owner)
            row = next((row for row in rows if row['settings'].get('ai_queue_proposal') == proposal.id), None)
            if row is None:
                definition = await asyncio.to_thread(store.definition, proposal.owner, payload['name'])
                if definition['revision'] != payload['revision']:
                    raise ValueError('Loop definition changed since review; request a new proposal')
                if 'reuse_source' in payload:
                    if self.caps._digest(definition) != payload['definition_digest']:
                        raise ValueError('Loop definition changed since review; request a new proposal')
                    definition = {**definition, 'source': payload['reuse_source']}
                from backend.loops.pb8_loop_store import apply_run_limit, validate_cloud_loop_config
                validate_cloud_loop_config(apply_run_limit(definition['settings'], definition['bundle']['config']),
                                           definition['settings']['execution'])
                binding = validate_request({**definition['settings'], 'source': definition['source']}, request,
                                           store.instruction_version(proposal.owner, 'default')['digest'], definition['bundle']['config'])

                def retry_failed(previous_id):
                    """Recover only a durable failed approval with no persisted run or result."""
                    path = self.caps._owner_path(self.caps.proposal_root, proposal.owner, previous_id)
                    if not path.exists():
                        return False
                    previous = self.caps._read_private_json(path, self.caps.proposal_root)
                    old = previous.get('config') or {}
                    if (previous.get('id') != previous_id or previous.get('owner') != proposal.owner
                            or previous.get('action') != RUN_ACTION or previous.get('status') != 'failed'
                            or previous.get('result') is not None
                            or old.get('loop_runtime', 'v8') != self.profile.version
                            or old.get('operation') not in {'queue', 'queue_and_start'}
                            or payload['operation'] not in {'queue', 'queue_and_start'}
                            or old.get('name') != payload['name'] or old.get('revision') != payload['revision']):
                        return False
                    # Read afresh inside the claim lock: a failed acknowledgement
                    # after creation must recover its run, never create another.
                    for saved_run in store.owner_dir(proposal.owner).glob('*.json'):
                        if saved_run.stem == 'knowledge':
                            continue
                        try:
                            item = store.read(proposal.owner, saved_run.stem)
                        except (OSError, ValueError) as exc:
                            raise ValueError('Cannot verify the previous Loop start: a saved run cannot be read') from exc
                        if (item['settings'].get('ai_queue_proposal') == previous_id
                                or (item['settings'].get('source') or {}).get('loop_request', {}).get('binding_id') == binding['binding_id']):
                            return False
                    return True

                await self.caps._to_thread_uncancellable(partial(
                    claim_request, self.caps.root, proposal.owner, binding['binding_id'], proposal.id,
                    retry_failed=retry_failed))
                body = runtime.LoopStart.model_validate(dict(definition['settings'], **payload['selection'], authorization=True))
                response = await runtime._start_loop(body, definition=definition, owner=proposal.owner, queue_proposal=proposal.id)
                created = json.loads(response.body)
                row = await asyncio.to_thread(store.read, proposal.owner, created['id'])
        if payload['operation'] == 'replace':
            await runtime._handover_owned(proposal.owner, payload['source_loop_id'], runtime.LoopHandover(
                target_loop_id=row['id'], worker_id=payload['worker_id'],
                source_generation=payload['source_generation'], selection=payload['selection'], authorization=True))
            row = await asyncio.to_thread(store.read, proposal.owner, row['id'])
        elif payload['operation'] != 'queue' and row['status'] == 'queued':
            response = await runtime._loop_action_owned(proposal.owner, row['id'],
                                                       runtime.LoopAction(action='start', selection=payload['selection']))
            row = await asyncio.to_thread(store.read, proposal.owner, row['id'])
        result = self._run_summary(row)
        result.update(action=RUN_ACTION, status='executed', run_status=row['status'],
                      message='Native Loop operation completed; inspect run_status for queued/running state. GPU rental and job initialization are asynchronous.')
        return result

    def _source(self, owner, name, config_name, revision):
        """Snapshot a native config or the existing owned definition for editing."""
        runtime = self._runtime()
        store = runtime._controller.store
        if revision is not None:
            previous = store.definition(owner, name)
            if previous['revision'] != revision:
                raise ValueError('Loop definition changed; read it again before proposing edits')
            if config_name != previous['settings']['config_name']:
                raise ValueError('Editing retains the starting snapshot; create a new named loop to change source')
            return copy.deepcopy(previous['bundle']), previous['source'], previous['settings']
        if store.definition_path(owner, name).exists():
            raise ValueError('Loop definition already exists; read its revision before editing')
        optimize_v8 = self.profile.api()
        if self.profile.native:
            bundle = self.caps._optimizer_config_payload('v9', config_name)
        else:
            with optimize_v8._config_lock():
                bundle = optimize_v8.get_config(config_name, session=object())
        source = {'kind': 'config', 'id': config_name}
        if isinstance(bundle.get('migration'), dict):
            source['config_migration'] = copy.deepcopy(bundle['migration'])
        return {'config': bundle['config'], 'override_configs': bundle.get('override_configs') or {}}, source, {}

    async def propose_loop(self, owner, conversation_id, args):
        """Prepare an immutable, migrated definition for explicit user review."""
        request = await self._request(owner, conversation_id)
        payload, preview = await self.caps._to_thread_uncancellable(self.checked, self._prepare_loop, owner, args, request)
        return await self._proposal(owner, conversation_id, LOOP_ACTION,
                                                      payload['name'], payload, preview)

    async def _request(self, owner, conversation_id):
        """Bind tools to authenticated user text instead of an assistant's paraphrase."""
        from backend.ai.ai_loop_request import current_request
        from backend.ai.ai_chat import AIChatError
        from backend.ai.ai_capabilities import AICapabilityError
        try:
            conversation = await self._runtime().get_ai_chat_service().get_conversation(owner, conversation_id)
        except AIChatError as exc:
            raise AICapabilityError('An owned chat with the original Loop request is required') from exc
        return self.checked(current_request, conversation_id, conversation)

    def _prepare_loop(self, owner, args, request):
        """Validate settings using the same native schema and migration as the editor."""
        runtime = self._runtime()
        name = self.caps._name(args.get('name'))
        config_name = self.caps._name(args.get('config_name'))
        revision = args.get('revision')
        reuse = args.get('reuse_existing', False)
        if type(reuse) is not bool or (revision is not None) != reuse:
            raise ValueError('Create a new uniquely named Loop by default. Editing an old definition requires '
                             'reuse_existing=true and its revision for explicit reconciliation review')
        if revision is not None and (type(revision) is not int or revision < 1):
            raise ValueError('revision must be a positive integer')
        bundle, source, previous = self._source(owner, name, config_name, revision)
        changes = args.get('settings')
        if not isinstance(changes, dict) or set(changes) & {'provider','model','profile','effort','service_tier','authorization','config_name'}:
            raise ValueError('settings must contain only Loop editor fields; AI selection is chosen when queueing')
        changes = copy.deepcopy(changes)
        goals = changes.get('goals') or {}
        if not isinstance(goals, dict):
            raise ValueError('goals must be an object')
        if goals.get('text') and goals['text'] != request['text']:
            raise ValueError('Do not rewrite or append restrictions to the user request. Leave goals.text empty '
                             'or copy the current user request verbatim')
        # Interpret objectives only from the actual request. Inherited presets,
        # numeric targets and expanded free text must not add hidden requirements.
        changes['goals'] = {**goals, 'text': request['text'], 'presets': [], 'targets': {}}
        plan = request.get('window_plan') or {}
        if 'max_twe' in plan:
            if goals.get('max_twe') is not None and goals['max_twe'] != plan['max_twe']:
                raise ValueError('Preserve the reviewed maximum TWE ceiling')
            changes['goals']['max_twe'] = plan['max_twe']
        if 'max_validations' in plan:
            if 'max_validations' in changes and changes['max_validations'] != plan['max_validations']:
                raise ValueError('Preserve the reviewed CPU training validation budget')
            changes['max_validations'] = plan['max_validations']
        settings = runtime.LoopStart.model_validate(dict(**changes, config_name=config_name,
            provider='chatgpt', model='shared-selection')).model_dump(
                exclude={'authorization','provider','model','profile','effort','service_tier'})
        self._validate_rental(settings)
        migrated = runtime.migrate_loop_bundle(copy.deepcopy(bundle))
        from backend.loops.pb8_loop_store import apply_run_limit, validate_cloud_loop_config
        validate_cloud_loop_config(apply_run_limit(settings, migrated['config']), settings['execution'])
        from backend.ai.ai_loop_request import bind_request
        source = {**source, 'loop_request': bind_request(request, runtime._controller.store.instruction_version(owner, 'default'), reuse)}
        from backend.ai.ai_loop_request import validate_request
        validate_request({**settings, 'source': source}, request, config=migrated['config'])
        from backend.ai.ai_loop_hard_constraints import required_cpu_constraints
        hard_cpu_constraints = required_cpu_constraints(settings, migrated['config'])
        from backend.ai.ai_loop_search_constraints import validate_search_constraints
        search_constraints = validate_search_constraints(settings, migrated['config'])
        study_preview = runtime._study_preview(settings, migrated) if settings.get('research_mode') == 'scoring_study' else None
        if study_preview and not study_preview['fits_allowance']:
            raise ValueError(f"Scoring study requires at least {study_preview['required_trials']} rounds/attempts and {study_preview['required_validations']} CPU validations; review those limits before proposing")
        payload = {'name': name, 'revision': revision, 'settings': settings, 'bundle': migrated, 'source': source}
        preview = {'action': LOOP_ACTION, 'name': name, 'settings': settings,
                   'scoring_study_preview': study_preview,
                   'hard_cpu_constraints': hard_cpu_constraints,
                   'protected_search_constraints': search_constraints,
                   'original_request': request['text'], 'definition_mode': source['loop_request']['mode'],
                   'instruction_mode': 'PBGui default; no inherited custom instructions',
                   'starting_optimizer_constraints': {
                       key: copy.deepcopy((migrated['config'].get('optimize') or {}).get(key))
                       for key in ('scoring', 'limits', 'fixed_runtime_overrides')},
                   'starting_coin_overrides': copy.deepcopy(migrated.get('override_configs') or {}),
                   'config_defaults': runtime.config_defaults(migrated['config']),
                   'changes': self.caps._changed_entries(previous, settings),
                   'may_start_immediately': False,
                   'effect': ('Explicit reuse: replace all prior Loop settings and goals with this reviewed request. '
                              if reuse else 'Save a fresh Loop definition from this original request. ')
                             + 'Objectives are interpreted from the verbatim request without inherited presets or custom instructions. '
                             'Displayed optimizer constraints are starting inputs, not additional user goals. '
                             'No jobs or rentals are started.'}
        preview['changed_count'] = len(preview['changes'])
        migration = source.get('config_migration')
        if isinstance(migration, dict) and not reuse:
            preview['source_config_migration'] = copy.deepcopy(migration)
            preview['changes'].append({'path': 'starting_config.migration_policy', 'before': None,
                'after': {key: copy.deepcopy(migration['report'][key]) for key in
                          ('warnings', 'requires_rebacktest', 'requires_fresh_optimization')}})
            for change in migration['report']['changes']:
                preview['changes'].append({**copy.deepcopy(change), 'path': 'starting_config.' + change['path']})
        for key, value in preview['starting_optimizer_constraints'].items():
            path = 'starting_config.optimize.' + key
            if value is not None and not any(change['path'] == path for change in preview['changes']):
                old = ((bundle.get('config') or {}).get('optimize') or {}).get(key) if reuse else None
                if old != value:
                    preview['changes'].append({'path': path, 'before': self.caps._sanitize_config(old),
                                               'after': self.caps._sanitize_config(value)})
        preview['changes'].append({'path': 'request.definition_mode', 'before': 'existing definition' if reuse else None,
                                   'after': source['loop_request']['mode']})
        preview['changes'].append({'path': 'request.instructions', 'before': None, 'after': 'PBGui default instructions'})
        preview['changed_count'] = len(preview['changes'])
        sanitized = self.caps._strip_paths(preview)
        # Validated setting names are not filesystem paths; values are already redacted.
        sanitized['changes'] = preview['changes']
        return payload, sanitized

    def _validate_rental(self, settings):
        """Keep cloud Loop settings within the shared native rental limits."""
        if settings['execution'] == 'vast':
            _, rental = self._rental()
            if settings['hours'] > rental.hours or settings['parallel'] > rental.max_rentals:
                raise ValueError('Loop duration/concurrency exceed Vast.ai preferences; propose and approve the rental settings first')

    async def propose_vast(self, owner, conversation_id, args):
        """Bind a sparse preferences patch to the exact settings already reviewed."""
        payload, preview = await self.caps._to_thread_uncancellable(self.checked, self._prepare_vast, args)
        return await self._proposal(owner, conversation_id, VAST_ACTION,
                                                      'Vast.ai rental preferences', payload, preview)

    def _prepare_vast(self, args):
        """Validate every requested rental field without applying or authorizing it."""
        _, current = self._rental()
        before = current.model_dump()
        if args.get('settings_digest') != self.caps._digest(before):
            raise ValueError('Vast.ai preferences changed; read them again before proposing')
        patch = args.get('settings')
        if not isinstance(patch, dict) or not patch:
            raise ValueError('Specify at least one Vast.ai preference')
        after = type(current).model_validate({**before, **patch}).model_dump()
        after['gpu_name'] = after['gpu_name'].strip()
        payload = {'before': before, 'after': after}
        preview = {'action': VAST_ACTION, 'name': 'Shared Vast.ai rental preferences',
                   'settings': after, 'changes': self.caps._changed_entries(before, after),
                   'may_start_immediately': after['auto_rent'],
                   'scope': 'Shared settings affect all cloud jobs, not just this AI Loop',
                   'maximum_rental_budgets_usd': after['budget'] * after['max_rentals'],
                   'effect': 'Apply rental preferences. Auto-rent may immediately start paid rentals for queued jobs.'}
        preview['changed_count'] = len(preview['changes'])
        return payload, preview

    def execute(self, proposal):
        """Apply an approved snapshot with existing locks and stale-write protection."""
        payload = proposal.config
        if proposal.action == HOST_ACTION:
            from backend.vast.vast_host_actions import execute
            from backend.vast.vast_queue import CloudQueue
            return execute(CloudQueue(), proposal)
        if proposal.action == LOOP_ACTION:
            runtime = self._runtime()
            store = runtime._controller.store
            path = store.definition_path(proposal.owner, payload['name'])
            with advisory_file_lock(path):
                row = store.definition(proposal.owner, payload['name']) if path.exists() else None
                already_saved = (row is not None and row['revision'] == (payload['revision'] or 0) + 1
                                 and all(row[key] == payload[key] for key in ('settings', 'bundle', 'source')))
                if not already_saved:
                    self._validate_rental(payload['settings'])
                    row = store.save_definition(proposal.owner, payload['name'], payload['settings'],
                        payload['bundle'], payload['source'], payload['revision'])
            return {'status': 'executed', 'action': LOOP_ACTION, 'name': row['name'], 'revision': row['revision'],
                    'message': 'AI Loop definition saved. No run was queued or started.'}
        if proposal.action != VAST_ACTION:
            raise ValueError('Unsupported Loop action')
        from api.vast import _apply_gpu_preferences
        from backend.vast.vast_queue import CloudQueue
        queue = CloudQueue()
        ensure_private_directory(queue.root)
        with advisory_file_lock(queue.root / '.queue-lock'):
            _, current = self._rental()
            if current.model_dump() == payload['after']:
                return {'status': 'executed', 'action': VAST_ACTION, 'settings': payload['after']}
            if current.model_dump() != payload['before']:
                raise ValueError('Vast.ai preferences changed since review; request a new proposal')
            _apply_gpu_preferences(queue, payload['after'], runtime='pb9' if self.profile.native else 'pb8')
        return {'status': 'executed', 'action': VAST_ACTION, 'settings': payload['after']}


def tool_specs():
    """Advertise explicit typed read/proposal tools to every supported AI provider."""
    def schema(properties, required):
        return {'type': 'object', 'properties': properties, 'required': required, 'additionalProperties': False}
    confirmation_fields={'loop_id':{'type':'string'},'operations':{'type':'array','items':{'type':'string'},'minItems':1,'maxItems':8},
        'total_trials':{'type':'integer','minimum':2,'maximum':20},'hours':{'type':'number','minimum':.1,'maximum':168},
        'total_rental_budget_usd':{'type':'number','minimum':.1,'maximum':1000},
        'max_attempts':{'type':'integer','minimum':1,'maximum':200},'max_validations':{'type':'integer','minimum':1,'maximum':1000}}
    return [
        {'name':'get_ai_loop_confirmation_preview','description':'PB9 only: read get_pb9_ai_loop_runs(loop_id) scoring_study.confirmation_options first. Select operation IDs of optimizer settings, not validation/observer jobs. Review missing repetitions toward total_trials, reused verified source trials, identical CPU criteria and a separate additional rental budget. No work is created. Completed source study and unchanged runtime/training data required.',
         'schema':schema(confirmation_fields,['loop_id','operations','total_trials','hours']), 'effect':'read'},
        {'name':'propose_ai_loop_confirmation','description':'PB9 only: propose a linked confirmation-only run from selected optimizer settings of a completed study. Historical complete trials count toward total_trials; keep original goals, fixed inputs, work, rubric and criteria. total_rental_budget_usd is a NEW explicit cap, required for Vast. No catalogue rerun or Adaptive repeats. Approval queues only; Start Selected is separate. Never choose settings using Holdout/Full Range unless the user explicitly selected them for follow-up.',
         'schema':schema(confirmation_fields,['loop_id','operations','total_trials','hours']), 'effect':'draft'},
        {'name': 'get_vast_host_action_status', 'description': 'Read one exact host proposal_id owned by this conversation, including durable proposal_status, historical execution evidence and separate freshly read current_host_state. Use after a lost approval response; never retry approval or submit a new mutation to discover the outcome. Pending proposals are not execution proof. This tool never executes or recovers actions.',
         'schema': schema({'proposal_id': {'type': 'string'}}, ['proposal_id']), 'effect': 'read'},
        {'name': 'propose_vast_host_block', 'description': 'Only on an explicit user request, propose blocking (blocked=true) or unblocking (blocked=false) the machine of exactly job_id. Read get_vast_preferences(job_id) first. Use current_cloud_job.job_id from the actually open cloud log or an ownership-verified cloud_job_id from get_ai_loop_runs. Never infer a target from a selected offer or worker. Requires existing proposal approval. Idempotent explicit intent, never a browser toggle. Prevents future rentals only; existing rentals and optimizer processes continue. After approval verify fresh host_exclusions; a historical receipt is not current state. After transport loss call get_vast_host_action_status(proposal_id) and read exclusions; never submit a replacement mutation.',
         'schema': schema({'job_id': {'type': 'string'}, 'blocked': {'type': 'boolean'}}, ['job_id', 'blocked']), 'effect': 'draft'},
        {'name': 'propose_ai_loop_gpu_replacement', 'description': 'Propose Replace GPU and continue loop for one owned Loop and its current GPU worker_id. Preserves the same Loop, objectives, frozen input and logical round. Review displays in-flight work loss, charged attempts, remaining budget/deadline and machine exclusion limited to this replacement chain. Does not change global Auto rent or reset limits. Requires explicit user approval. This is separate from propose_ai_loop_run replace, which replaces an entire Loop on the same rental.',
         'schema': schema({'loop_id': {'type': 'string'}, 'worker_id': {'type': 'string'}}, ['loop_id', 'worker_id']), 'effect': 'draft'},
        {'name': 'get_ai_loop_runs', 'description': 'Read owned AI Loop state and diagnostics. Supply loop_id for job IDs, ai_pause/claude_decision_rejections/last_ai_request and the configured ai_model. Detailed review_context includes the saved original user request, goals, initial filters and paged optimizer changes. optimizer_rounds gives executed filter/scoring snapshots and computed filter_transitions for consecutive single-trial rounds; use its display_round for chronology. History diffs compare to INITIAL config, not the previous round; reasons may describe future plans. Missing snapshots/gaps/parallel trials leave transitions unconfirmed. Read this context before alleging unauthorized changes; initial filters are not automatically fixed requirements. history_offset/history_limit page through stored zero-based rounds; follow next_offset. Training limits require matching training evidence, not Full Time Range/Holdout reports. Raw configs, provider prompts/output and observer reports are excluded. Use read_ai_loop_log for logs.',
         'schema': schema({'loop_id': {'type': 'string'}, 'history_offset': {'type': 'integer', 'minimum': 0, 'maximum': 10000}, 'history_limit': {'type': 'integer', 'minimum': 1, 'maximum': 10}}, []), 'effect': 'read'},
        {'name': 'read_ai_loop_log', 'description': 'Read actual retained optimizer/backtest log text for an owned AI Loop job. Get operation from get_ai_loop_runs(loop_id). Starts with the last 32 KiB; pass returned next_before to read earlier chunks. Includes cloud collected logs or current mirrored logs. Read-only; no browser clicks required.',
         'schema': schema({'loop_id': {'type': 'string'}, 'operation': {'type': 'string'}, 'before': {'type': 'integer', 'minimum': 0}}, ['loop_id', 'operation']), 'effect': 'read'},
        {'name': 'propose_ai_loop_run', 'description': 'Prepare a user-reviewed queue/start proposal using the current shared AI selection. For a NEW optimization request first create and approve a fresh definition with propose_ai_loop_config. When the user explicitly asks to start an EXISTING saved definition unchanged, read it and pass reuse_existing=true with its exact name/revision and queue_and_start (or queue). This reviews its saved goals, windows and all Loop limits unchanged, binds the current request and creates no definition; never use propose_ai_loop_config to replace its goals with a short start instruction. Already-used revisions remain single-use; no silent reuse. Use start for a queued loop_id bound to the same request. Use replace with a bound definition and OLD donor loop_id to preserve the existing rental. No native action occurs before approval.',
         'schema': schema({'operation': {'type': 'string', 'enum': ['queue', 'queue_and_start', 'start', 'replace']}, 'name': {'type': 'string'}, 'revision': {'type': 'integer', 'minimum': 1}, 'loop_id': {'type': 'string'}, 'reuse_existing': {'type': 'boolean', 'default': False}}, ['operation']), 'effect': 'draft'},
        {'name': 'get_ai_loop_configs', 'description': 'Read owned PB8 AI Loop definitions and editable settings schema; supply name to inspect a definition before editing. Source strategy, exchanges, training windows and holdout come from a saved PB8 optimizer config. max_rounds is a required explicit hard upper bound on completed rounds; set it from the user request. max_runs separately limits optimizer attempts.',
         'schema': schema({'name': {'type':'string'}}, []), 'effect': 'read'},
        {'name': 'get_vast_preferences', 'description': 'Read non-secret shared Vast.ai GPU requirements, rental limits, schema and settings_digest, plus separate fresh persisted host_exclusions with blocked_machine_ids and host_block_revision. Supply job_id from current_cloud_job or an ownership-verified cloud_job_id to resolve its local lease, machine_id and blocked state without provider access. Exclusions are not editable rental preferences and do not affect settings_digest. For two RTX 3060 rentals use gpu_name RTX 3060 and max_rentals 2, independently of AI Loop parallel variants. Preserve existing budget/duration unless requested; clarify missing material cost requirements.',
         'schema': schema({'job_id': {'type': 'string'}}, []), 'effect': 'read'},
        {'name': 'propose_ai_loop_config', 'description': 'Create a fresh uniquely named AI Loop definition from the current user request. The selected optimizer config supplies initial data/config only, never old Loop goals or instructions. Supply complete intended editor settings including max_rounds; settings are never merged with an old definition. The server copies the current original user message verbatim into goals.text and clears presets/targets so all objectives are interpreted from that request alone. Leave goals.text empty or verbatim; never expand it with extra constraints. Old definitions require explicit reuse_existing=true plus exact revision for a reconciliation proposal that replaces all settings/goals. Only the existing optimizer bundle is reused. Default Loop instructions are frozen; old custom instruction versions are not inherited. Does not queue/start. For cloud validate rental preferences first.',
         'schema': schema({'name':{'type':'string'}, 'config_name':{'type':'string'}, 'revision':{'type':'integer','minimum':1}, 'reuse_existing':{'type':'boolean','default':False}, 'settings':{'type':'object','additionalProperties':True}}, ['name','config_name','settings']), 'effect':'draft'},
        {'name': 'propose_vast_preferences', 'description': 'Propose changes to shared Vast.ai GPU & Offers / Rental & Automation settings. Read get_vast_preferences first and pass its settings_digest. No settings change until user approval. Settings affect all cloud jobs. auto_rent=true can trigger paid rentals immediately on approval; never infer this from a request merely to prepare settings. GPU count is max_rentals, not Loop parallel.',
         'schema': schema({'settings_digest':{'type':'string'}, 'settings':{'type':'object','additionalProperties':True}}, ['settings_digest','settings']), 'effect':'draft'},
    ]
