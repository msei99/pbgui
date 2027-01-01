"""User-reviewed config changes: typed proposals, one-use review tickets, no agent powers."""
from __future__ import annotations

import copy
import hashlib
import hmac
import math
import re
import secrets
import time
from contextlib import nullcontext
from uuid import uuid4

from backend.core.file_lock import advisory_file_lock
from backend.core.secure_files import read_regular_file_nofollow, secure_private_file

ACTION = 'reviewed_config_change'
PROPOSAL_TTL = 600
REVIEW_TTL = 120


class ReviewedConfigChanges:
    """Keep the explicit user execution bridge separate from ordinary AI capabilities."""

    def __init__(self, capabilities):
        """Own bounded, ephemeral review tickets; restarting invalidates all tickets."""
        self.caps = capabilities
        self.tickets = {}

    @staticmethod
    def _error(message):
        """Avoid a module import cycle while retaining the public safe error contract."""
        from backend.ai.ai_capabilities import AICapabilityError
        return AICapabilityError(message)

    def _target(self, kind, version, name):
        """Resolve only existing managed resources, never a path supplied by the model."""
        name = self.caps._name(name)
        version = self.caps._optimizer_version({'version': version}) if kind == 'optimizer' else self.caps._version({'version': version})
        if kind not in {'run', 'backtest', 'optimizer'} or (kind == 'optimizer' and version not in {'v8', 'v9'}):
            raise self._error('Supported sources are PB7/PB8 Run/Backtest and PB8 Optimizer configs')
        if kind == 'optimizer':
            optimize_v8 = self.caps._optimizer_api(version)
            path = optimize_v8._config_file(name)
            root = optimize_v8._configs_dir()
        else:
            path = self.caps._managed_config_location(kind, version, name)
            root = path.parent.parent
        if any(item.is_symlink() for item in (root.parent, root, path.parent, path)) or not path.is_file():
            raise self._error('Config source is unavailable or unsafe')
        path.resolve().relative_to(root.resolve())
        return path

    @staticmethod
    def _lock(kind, version):
        """Share the exact writer lock for every supported in-place save."""
        if version in {'v8', 'v9'} and kind in {'optimizer', 'backtest'}:
            if kind == 'optimizer':
                from backend.loops.loop_runtime import LoopRuntime
                module = LoopRuntime(version).api()
            else:
                from api import backtest_v8 as module
            return module._config_lock()
        # These sources are never overwritten: approval creates a private draft.
        return nullcontext()

    def _snapshot(self, kind, version, name):
        """Read a canonical config and bind the whole bounded JSON bundle by content."""
        path = self._target(kind, version, name)
        paths = sorted(path.parent.glob('*.json'))
        if len(paths) > 200:
            raise self._error('Config bundle is too large for a reviewed change')
        def fingerprint():
            entries = []
            for source in paths:
                raw = read_regular_file_nofollow(source, path.parent)
                if len(raw) > 1024 * 1024:
                    raise self._error('Config bundle member is too large')
                entries.append((source.name, hashlib.sha256(raw).hexdigest()))
            return self.caps._digest(entries)
        before = fingerprint()
        if version == 'v9':
            from backend.pb9.pb9_config import PB9ConfigError
            from backend.pb9.pb9_config_storage import inspect_pb9_config_revision, inspect_pb9_frozen_metadata

            native = self.caps._optimizer_api(version).native
            try:
                config = native.load(path)
            except PB9ConfigError as exc:
                if exc.error_codes != ('native_config_rejected',):
                    raise
                # The rejected original is comparison evidence, never executable
                # input. Keep its authored values visible in the review; the new
                # candidate still passes native validation before proposal/save.
                context = native.context(path)
                revision = inspect_pb9_config_revision(path.name, context)['revision']
                config = inspect_pb9_frozen_metadata(
                    path.name, context, expected_revision=revision)['metadata']
        elif version == 'v8':
            from backend.pb8.pb8_config import load_pb8_config
            config = load_pb8_config(path)
        else:
            from backend.pb7.pb7_config import load_pb7_config
            config = load_pb7_config(path)
        if before != fingerprint() or paths != sorted(path.parent.glob('*.json')):
            raise self._error('Config changed while reading; request a new proposal')
        return config, before

    def _snapshot_locked(self, kind, version, name):
        """Use the same writer lock while checking the source at review time."""
        with self._lock(kind, version):
            return self._snapshot(kind, version, name)

    def _reject_credentials(self, value):
        """Never persist inherited credentials inside an AI proposal or draft."""
        if isinstance(value, dict):
            for key, item in value.items():
                if str(key) == 'override_config_path' and item:
                    raise self._error('File-based coin overrides require the regular config editor; no reviewed overwrite is offered')
                normalized = re.sub(r'[^a-z0-9]', '', str(key).lower())
                if any(part in normalized for part in ('apikey', 'password', 'privatekey', 'secret', 'token', 'credential', 'authorization', 'cookie', 'sshkey')):
                    raise self._error('Credential-bearing configs cannot enter reviewed AI changes')
                self._reject_credentials(item)
        elif isinstance(value, list):
            for item in value:
                self._reject_credentials(item)

    def _validate_value(self, path, value, current):
        """Coin lists cannot become filenames; bot parameters must remain finite scalars."""
        if path.startswith('/live/'):
            lists = list(value.values()) if isinstance(value, dict) and set(value) <= {'long', 'short'} else [value]
            if isinstance(value, dict) and not value:
                raise self._error('Coin-list object is empty')
            if any(not isinstance(items, list) or len(items) > 1000 or any(not isinstance(coin, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:/-]{0,79}', coin) or '..' in coin for coin in items) for items in lists):
                raise self._error('Coin lists must contain explicit public symbols, never file paths or commands')
        else:
            previous = current
            for part in path.strip('/').split('/'):
                if not isinstance(previous, dict) or part not in previous:
                    raise self._error('Bot parameter does not exist')
                previous = previous[part]
            if isinstance(previous, bool):
                valid = isinstance(value, bool)
            else:
                valid = isinstance(previous, (int, float)) and not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)
            if not valid:
                raise self._error('Bot changes must preserve numeric or boolean parameter types')

    def _validate_native_value(self, path, value, current):
        """Permit only existing native trading leaves, with explicit symbols and finite types."""
        previous = current
        for part in path.strip('/').split('/'):
            if not isinstance(previous, dict) or part not in previous:
                raise self._error('Native parameter does not exist; use the regular editor')
            previous = previous[part]
        self._reject_credentials({path: value})
        if path.endswith(('/approved_coins', '/ignored_coins', '/always_include')):
            self._validate_value('/live/approved_coins', value, current)
        elif isinstance(previous, bool):
            if type(value) is not bool:
                raise self._error('Preserve the native boolean type')
        elif type(previous) in (int, float):
            if type(value) not in (int, float) or not math.isfinite(value):
                raise self._error('Native numeric values must be finite')
        elif isinstance(previous, str):
            if not isinstance(value, str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', value):
                raise self._error('Native enum changes require a bounded policy identifier')
        else:
            raise self._error('Replace individual native trading leaves, not whole policy objects')

    def _prepare(self, owner, args):
        """Validate proposed trading fields without saving, queueing, deploying or restarting."""
        if set(args) != {'kind', 'version', 'name', 'operations'}:
            raise self._error('Provide only kind, version, name and operations')
        kind = args['kind']
        version = self.caps._optimizer_version(args) if kind == 'optimizer' else self.caps._version(args)
        name = self.caps._name(args['name'])
        operations = args['operations']
        if not isinstance(operations, list) or not 1 <= len(operations) <= 64:
            raise self._error('Provide 1 to 64 explicit trading-field changes')
        with self._lock(kind, version):
            current, baseline = self._snapshot(kind, version, name)
            self._reject_credentials(current)
            candidate = copy.deepcopy(current)
            for operation in operations:
                path = operation.get('path', '') if isinstance(operation, dict) else ''
                if version == 'v9':
                    if (not isinstance(operation, dict) or set(operation) != {'op', 'path', 'value'}
                            or operation['op'] != 'replace'):
                        raise self._error('Reviewed changes must replace explicit config parameters')
                    from backend.ai.ai_config_parameters import replace_parameter
                    from fastapi import HTTPException
                    try:
                        candidate, _ = replace_parameter(candidate, path, operation['value'],
                            template=lambda: self.caps._optimizer_api('v9').native.metadata())
                    except HTTPException as exc:
                        raise self._error(str(exc.detail)) from exc
                    continue
                if not isinstance(path, str) or not re.fullmatch(r'/(?:bot/(?:long|short)/[A-Za-z0-9_]+|live/(?:approved_coins|ignored_coins)(?:/(?:long|short))?)', path):
                    raise self._error('Only bot long/short parameters and approved/ignored coin lists can be proposed')
                if operation.get('op') != 'replace':
                    raise self._error('Reviewed changes must replace existing fields')
                self._validate_value(path, operation.get('value'), current)
                self.caps._apply_json_patch_operation(candidate, operation)
            mode = 'save' if version in {'v8', 'v9'} and kind in {'optimizer', 'backtest'} else 'draft'
            draft = None
            if mode == 'draft':
                candidate = self.caps._sanitize_config(candidate)
                self.caps._require_safe_draft(candidate)
                draft = self.caps._validated_draft_payload(owner, uuid4().hex, version, candidate, revision=1)
                if not draft['validation']['valid']:
                    raise self._error('Config validation failed: ' + '; '.join(draft['validation']['errors']))
                candidate = draft['config']
                current = self.caps._sanitize_config(current)
            elif kind == 'optimizer':
                candidate = self.caps._validate_optimizer_config(version, name, candidate)
                self.caps._preserve_protected_config_fields(current, candidate)
            else:
                from backend.pb8.pb8_config import prepare_pb8_config
                candidate = prepare_pb8_config(candidate, base_config_path=str(self._target(kind, version, name)))
                self.caps._preserve_protected_config_fields(current, candidate)
            self.caps._require_bounded_config(candidate)
            changes = self.caps._changed_entries(current, candidate)
            if not changes or len(changes) > 200:
                raise self._error('The proposal must have 1 to 200 reviewable field changes')
            # Normalization must not smuggle a change outside the reviewed trading fields.
            changed = self.caps._changed_paths(current, candidate)
            if mode == 'save' and version != 'v9' and any(not (p.startswith('bot.long.') or p.startswith('bot.short.') or p.startswith('live.approved_coins') or p.startswith('live.ignored_coins')) for p in changed):
                raise self._error('Runtime normalization changes other fields; normalize this config in its editor first')
            payload = {'kind': kind, 'version': version, 'name': name, 'mode': mode,
                       'baseline': baseline, 'config': candidate, 'draft': draft}
            preview = {'action': ACTION, 'name': name, 'version': version, 'kind': kind, 'mode': mode,
                       'baseline': baseline, 'changed_count': len(changes), 'changes': changes,
                       'changes_truncated': False, 'may_start_immediately': False,
                       'effect': 'Save config only' if mode == 'save' else 'Create private config draft; live config unchanged'}
            payload["review"] = copy.deepcopy(preview)
            return payload, preview

    def _snapshot_for_payload(self, payload):
        """Recheck a reviewed create-only target without treating absence as an existing file."""
        if 'items' in payload:
            api = self.caps._optimizer_api('v9')
            for item in payload['items']:
                self._snapshot_for_payload(item)
                if api._config_file(item['name']).parent.exists():
                    raise self._error('Optimizer create target changed; request a new proposal')
            return None, 'absent'
        if not payload.get('create_only'):
            return self._snapshot(payload['kind'], payload['version'], payload['name'])
        api = self.caps._optimizer_api(payload['version'])
        path = api._config_file(self.caps._name(payload['name']))
        root = api._configs_dir()
        path.resolve().relative_to(root.resolve())
        if any(part.is_symlink() for part in (root.parent, root, path.parent, path)) or path.exists():
            raise self._error('Optimizer create target changed; request a new proposal')
        return None, 'absent'

    def _next_optimizer(self, args):
        """Apply only explicit numerical limit edits to the verified PB9 job snapshot."""
        from backend.vast.vast_jobs import JobStore, job_id
        from backend.vast.vast_provider import VastError

        if set(args) != {'name', 'source_job_id', 'limit_updates'}:
            raise self._error('Use only name, source_job_id and limit_updates for a follow-up')
        name = self.caps._name(args['name'])
        updates = args['limit_updates']
        if not isinstance(updates, list) or not 1 <= len(updates) <= 16:
            raise self._error('Provide 1 to 16 limit updates')
        try:
            identifier = job_id(args['source_job_id'])
            store = JobStore()
            if store.read(identifier).get('loop_id'):
                raise self._error('Choose a standalone PB9 Vast job')
            snapshot = store.editor_config(identifier, expected_runtime='pb9')
        except (VastError, OSError, ValueError, KeyError, TypeError) as exc:
            raise self._error('Cannot verify the original PB9 Vast job settings') from exc
        if snapshot['legacy_snapshot']:
            raise self._error('The original editor snapshot is unavailable for this older job')
        original = self.caps._name(snapshot['name'])
        if name.casefold() == original.casefold():
            raise self._error('Use a new optimizer name for the next run')
        source = snapshot['config']
        candidate = copy.deepcopy(source)
        limits = candidate['optimize'].setdefault('limits', [])
        if not isinstance(limits, list) or not all(isinstance(item, dict) for item in limits):
            raise self._error('The original optimizer limits are unavailable')
        seen = set()
        for update in updates:
            if not isinstance(update, dict) or set(update) != {'metric', 'reducer', 'penalize_if', 'value'}:
                raise self._error('Supply metric, reducer, penalize_if and value for each limit')
            metric, reducer, op, value = (update[k] for k in ('metric', 'reducer', 'penalize_if', 'value'))
            if (not isinstance(metric, str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,127}', metric)
                    or reducer not in ('min', 'max', 'mean', 'median', 'std')
                    or op not in ('less_than', 'less_than_or_equal', 'greater_than', 'greater_than_or_equal')
                    or type(value) not in (int, float) or not math.isfinite(value)):
                raise self._error('Use a native PB9 metric, reducer, numeric threshold and comparison')
            key = (metric, reducer)
            matches = [item for item in limits if (item.get('metric'), item.get('reducer')) == key]
            if key in seen or len(matches) > 1:
                raise self._error('Ambiguous or duplicate optimizer limit')
            seen.add(key)
            if matches:
                direction = op.removesuffix('_or_equal')
                if matches[0].get('penalize_if') not in (direction, direction + '_or_equal'):
                    raise self._error('Cannot reverse or replace a different limit comparison')
                matches[0].update(update)
                if not matches[0].get('enabled', True):
                    matches[0]['enabled'] = True
            else:
                limits.append(dict(update, enabled=True))
        if limits == source['optimize'].get('limits'):
            raise self._error('The proposed limits are unchanged')
        return self._prepare_optimizer({'name': name, 'config': candidate},
                                       origin=(original, identifier, source))

    def _prepare_optimizer(self, args, *, origin=None):
        """Review complete native configs, retaining native schema and typed execution boundaries."""
        if not {'name', 'config'} <= set(args) or set(args) - {'name', 'config', 'scenario_template'}:
            raise self._error('Provide name and a complete native PB9 optimizer config')
        name = self.caps._name(args['name'])
        api = self.caps._optimizer_api('v9')
        self._reject_credentials(args['config'])
        if origin is None:
            self.caps._require_safe_draft(args['config'])
        candidate = copy.deepcopy(args['config'])
        self.caps._require_bounded_config(candidate)
        with api._config_lock():
            exists = api._config_file(name).exists()
            if origin and (exists or api._config_file(name).parent.exists()):
                raise self._error('Follow-up proposals require a new optimizer name')
            payload = {'kind': 'optimizer', 'version': 'v9', 'name': name, 'mode': 'save',
                       'config': candidate, 'draft': None, 'create_only': not exists}
            if exists:
                current, baseline = self._snapshot('optimizer', 'v9', name)
                self._reject_credentials(current)
                # Paths/identity may only be inherited from the reviewed source.
                self.caps._preserve_protected_config_fields(current, candidate)
            else:
                current, baseline = self._snapshot_for_payload(payload)
            if 'scenario_template' in args:
                candidate, _ = self.caps._apply_optimizer_scenario_template(candidate, args['scenario_template'])
            candidate = self.caps._validate_optimizer_config('v9', name, candidate)
            payload['config'] = candidate
            if origin:
                original, identifier, current = origin
                # PB9 assigns the new config its own output directory. All other
                # fields must match the reviewed copy, including GUI provenance.
                expected = copy.deepcopy(args['config'])
                current = copy.deepcopy(current)
                for config in (expected, current):
                    config.setdefault('backtest', {})['base_dir'] = f'backtests/pbgui/{name}'
                if candidate != expected:
                    raise self._error('Native validation changed the proposed optimizer settings')
            if 'scenario_template' in args or (origin and current.get('pbgui', {}).get('scenario_template')):
                from backend.optimize.scenario_windows import build_validation_plan
                plan = build_validation_plan(candidate)
                if plan is None:
                    raise self._error('PB9 normalization removed the reviewed window plan')
                payload['window_plan'] = copy.deepcopy(plan)
            changes = self.caps._changed_entries(current or {}, candidate)
            if not changes or len(changes) > 200:
                raise self._error('The proposal requires 1 to 200 reviewable changes')
            payload['baseline'] = baseline
            preview = {'action': ACTION, 'name': name, 'version': 'v9', 'kind': 'optimizer',
                       'mode': 'save', 'baseline': baseline, 'changed_count': len(changes),
                       'changes': changes, 'changes_truncated': False,
                       'may_start_immediately': False, 'effect': 'Save native PB9 optimizer config only'}
            preview['validation'] = {'valid': True, 'runtime': 'v9'}
            if origin:
                preview['effect'] = f'Save a new PB9 optimizer config based on {original} (Vast {identifier[:8]}). No launch or rental.'
                preview['source_job_id'] = identifier
            if payload.get('window_plan'):
                preview['generated_scenario_template'] = copy.deepcopy(payload['window_plan'])
            payload['review'] = copy.deepcopy(preview)
            return payload, preview

    def _prepare_optimizer_group(self, args):
        """Bind up to ten new native configs to one complete save-only review."""
        if 'source_job_id' in args or 'limit_updates' in args:
            return self._next_optimizer(args)
        if 'additional_configs' not in args:
            return self._prepare_optimizer(args)
        base = dict(args)
        extras = base.pop('additional_configs')
        if not isinstance(extras, list) or not 1 <= len(extras) <= 9:
            raise self._error('Provide 1 to 9 additional configs')
        first, preview = self._prepare_optimizer(base)
        if not first['create_only']:
            raise self._error('Batch saves require new config names')
        items = [first]
        for extra in extras:
            if not isinstance(extra, dict) or set(extra) not in (
                    {'name', 'config'}, {'name', 'optimize_changes'}):
                raise self._error('Give each additional name either config or optimize_changes')
            name = self.caps._name(extra['name'])
            if any(name.casefold() == item['name'].casefold() for item in items):
                raise self._error('Duplicate optimizer config name')
            if 'optimize_changes' in extra:
                changes = extra['optimize_changes']
                candidate = copy.deepcopy(base['config'])
                if not isinstance(changes, dict) or not changes or not isinstance(candidate.get('optimize'), dict):
                    raise self._error('Provide non-empty optimize field replacements')
                candidate['optimize'].update(copy.deepcopy(changes))
            else:
                candidate = extra['config']
            item, _ = self._prepare_optimizer({**base, 'name': name, 'config': candidate})
            if not item['create_only']:
                raise self._error('Batch saves require new config names')
            items.append(item)
        names = [item['name'] for item in items]
        changes = []
        for item in items:
            prefix = item['name'] + '.'
            changes.append({'path': prefix + 'config_name', 'kind': 'added', 'after': item['name']})
            entries = (first['review']['changes'] if item is first else
                       self.caps._changed_entries(first['config'], item['config']))
            changes.extend({**entry, 'path': prefix + entry['path']} for entry in entries)
        if len(changes) > 200:
            raise self._error('Split the batch into smaller reviews of at most 200 changes')
        label = f'PB9_{len(items)}_configs'
        preview = {**preview, 'name': label, 'names': names, 'changes': changes,
                   'changed_count': len(changes), 'effect': f'Save {len(items)} new PB9 optimizer configs only. Differences relative to {names[0]}'}
        payload = {key: value for key, value in first.items() if key not in ('config', 'review')}
        payload.update(name=label, review=copy.deepcopy(preview), items=[
            {key: item[key] for key in ('name', 'config', 'version', 'create_only')} for item in items])
        return payload, preview

    def _save_optimizer_group(self, payload):
        """Preflight under the optimizer lock and roll back newly published bundles on errors."""
        api = self.caps._optimizer_api('v9')
        for item in payload['items']:
            if api.prepare_pb8_config(copy.deepcopy(item['config'])) != item['config']:
                raise self._error('PB9 normalization changed after review; request a new proposal')
        from fastapi import HTTPException
        attempted = []
        try:
            for item in payload['items']:
                target = api._config_file(item['name'])
                attempted.append((target, item['config']))
                try:
                    api._save_config_bundle(item['name'], copy.deepcopy(item['config']),
                                            create_only=True, expected_config=item['config'])
                except HTTPException as exc:
                    if exc.status_code == 409:
                        # The create-only writer rejected this target before publication.
                        attempted.pop()
                    raise
                secure_private_file(target)
        except Exception:
            from backend.core.logging_helpers import human_log
            incomplete = False
            for target, expected in reversed(attempted):
                try:
                    if target.is_symlink() or target.parent.is_symlink():
                        raise ValueError('Unexpected symlink')
                    if target.exists():
                        if api.native.load(target) != expected:
                            raise ValueError('Unexpected config contents')
                        target.unlink()
                        target.parent.rmdir()
                except Exception as exc:
                    incomplete = True
                    human_log('PBGui', f'Optimizer batch rollback failed for {target.parent.name}: {type(exc).__name__}', level='ERROR')
            if incomplete:
                raise self._error('Batch rollback incomplete. Check saved optimizer configs before retrying.')
            raise
        return {'names': [item['name'] for item in payload['items']]}

    async def propose_optimizer(self, owner, conversation_id, args):
        """Publish an inert native optimizer proposal through the existing explicit review bridge."""
        payload, preview = await self.caps._to_thread_uncancellable(self._prepare_optimizer_group, args)
        parameters = args.get('scenario_template') or {}
        if parameters.get('template') == 'ai_loop_windows':
            from backend.ai.ai_loop_windows import stored_plan, verify_config
            plan = stored_plan(self.caps.root.parent, owner, conversation_id)
            if plan is None:
                raise self._error('A reviewed AI Loop Template window plan is required')
            try:
                for item in payload.get('items', [payload]):
                    verify_config(plan, item['config'])
            except ValueError as exc:
                raise self._error(str(exc)) from exc
        return await self.caps._create_custom_proposal(owner, conversation_id, ACTION, payload['name'],
            payload, preview, expected_digest=payload['baseline'], create_only=payload['create_only'])

    async def propose(self, owner, conversation_id, args):
        """The only model-facing entry creates an inert proposal and keeps the chat restricted."""
        payload, preview = await self.caps._to_thread_uncancellable(self._prepare, owner, args)
        self.caps.restrict_to_analysis(owner, conversation_id)
        return await self.caps._create_custom_proposal(owner, conversation_id, ACTION, payload['name'], payload, preview,
                                                       expected_digest=payload['baseline'], create_only=False)

    def _verify(self, proposal):
        """Reject expired, rebound or modified persisted payloads before review or execution."""
        if proposal.action != ACTION or not isinstance(proposal.config, dict):
            raise self._error('Not a reviewed config change')
        if time.time() - proposal.created_at > PROPOSAL_TTL:
            raise self._error('Change proposal expired; request a new proposal')
        digest = self.caps._digest({'action': ACTION, 'name': proposal.name, 'payload': proposal.config})
        if not hmac.compare_digest(digest, proposal.payload_digest):
            raise self._error('Change proposal integrity check failed')
        payload = proposal.config
        if payload.get('review') != proposal.preview:
            raise self._error('Displayed review does not match the bound payload')
        if payload.get('name') != proposal.name or payload.get('baseline') != proposal.expected_digest:
            raise self._error('Change proposal target binding failed')
        expected_mode = 'save' if payload.get('version') in {'v8', 'v9'} and payload.get('kind') in {'optimizer', 'backtest'} else 'draft'
        if payload.get('mode') != expected_mode:
            raise self._error('Unsupported change execution mode')
        return payload

    def _review_snapshot(self, payload):
        """Use the generation's writer lock for every optimistic-concurrency check."""
        with self._lock(payload['kind'], payload['version']):
            return self._snapshot_for_payload(payload)

    async def review(self, owner, proposal_id, conversation_id, digest):
        """Issue a short-lived capability only to the authenticated, non-tool review endpoint."""
        proposal = await self.caps._owned_proposal(owner, proposal_id)
        async with proposal.lock:
            self._verify(proposal)
            if proposal.conversation_id != conversation_id or proposal.payload_digest != digest or proposal.status != 'awaiting_approval':
                raise self._error('Review does not match a pending proposal')
            payload = proposal.config
            _, baseline = await self.caps._to_thread_uncancellable(self._review_snapshot, payload)
            if baseline != payload['baseline']:
                raise self._error('Config changed since proposal; request a new comparison')
            now = time.monotonic()
            self.tickets = {key: value for key, value in self.tickets.items() if value['expires'] > now}
            if len(self.tickets) >= 64 and proposal_id not in self.tickets:
                raise self._error('Review capacity reached')
            token = secrets.token_hex(32)
            self.tickets[proposal_id] = {'hash': hashlib.sha256(token.encode()).hexdigest(), 'owner': owner,
                'conversation_id': conversation_id, 'digest': digest, 'expires': now + REVIEW_TTL}
            return {'proposal': self.caps._proposal_projection(proposal), 'review_token': token, 'expires_in': REVIEW_TTL}

    def consume(self, proposal, owner, conversation_id, digest, token):
        """One use, exact owner/conversation/payload, no durable recovery authorization."""
        self._verify(proposal)
        ticket = self.tickets.get(proposal.id)
        if not isinstance(token, str) or not ticket or ticket['expires'] <= time.monotonic() or ticket['owner'] != owner or ticket['conversation_id'] != conversation_id or ticket['digest'] != digest or not hmac.compare_digest(ticket['hash'], hashlib.sha256(token.encode()).hexdigest()):
            raise self._error('Explicit review is required or has expired')
        del self.tickets[proposal.id]

    def execute(self, proposal):
        """Execute the reviewed local effect once, without any queue or live-save API."""
        if proposal.status != "executing":
            raise self._error("Execution requires a consumed explicit approval")
        payload = self._verify(proposal)
        kind, version, name = payload['kind'], payload['version'], payload['name']
        with self._lock(kind, version):
            _, baseline = self._snapshot_for_payload(payload)
            if baseline != payload['baseline']:
                raise self._error('Config changed after review; nothing was applied')
            if 'items' in payload:
                result = self._save_optimizer_group(payload)
            elif payload['mode'] == 'draft':
                draft = payload['draft']
                if not isinstance(draft, dict) or draft.get('owner') != proposal.owner or draft.get('config') != payload['config']:
                    raise self._error('Draft binding failed')
                with advisory_file_lock(self.caps.lock_target):
                    from backend.ai.ai_capabilities import _MAX_DRAFTS_PER_OWNER, _MAX_DRAFTS_GLOBAL
                    if len(self.caps._owner_files(self.caps.draft_root, proposal.owner)) >= _MAX_DRAFTS_PER_OWNER or self.caps._count_private_files(self.caps.draft_root) >= _MAX_DRAFTS_GLOBAL:
                        raise self._error('Draft capacity reached')
                    target = self.caps._owner_path(self.caps.draft_root, proposal.owner, draft['id'])
                    if target.exists():
                        raise self._error('Reviewed draft already exists')
                    self.caps._write_private_json(target, draft)
                result = {'draft_id': draft['id'], 'resource': f"pbgui://draft/{version}/{draft['id']}"}
            else:
                from backend.pb8.pb8_config import save_prepared_pb8_config
                target = self.caps._optimizer_api(version)._config_file(name) if version == 'v9' else self._target(kind, version, name)
                if version == 'v9':
                    api = self.caps._optimizer_api(version)
                    candidate = api.prepare_pb8_config(copy.deepcopy(payload['config']))
                    if candidate != payload['config']:
                        raise self._error('PB9 normalization changed after review; request a new proposal')
                    api._save_config_bundle(name, candidate,
                        create_only=bool(payload.get('create_only')), expected_config=payload['config'])
                else:
                    save_prepared_pb8_config(copy.deepcopy(payload['config']), target)
                secure_private_file(target)
                result = {}
        return {'proposal_id': proposal.id, 'status': 'executed', 'action': ACTION, 'name': name,
                'mode': payload['mode'], 'kind': kind, 'version': version, **result}
