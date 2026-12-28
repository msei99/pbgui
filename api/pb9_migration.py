"""Read-only PB8 bundle snapshots and short-lived reviewed PB9 conversion proposals."""
from __future__ import annotations

import copy
from contextlib import nullcontext
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import threading
import time
import uuid

from fastapi import HTTPException
from backend.core.file_lock import advisory_file_lock
from backend.pb9.pb9_config import migrate_pb8_config_to_pb9
from backend.pb9.pb9_config_helper import (_HelperError, check_migration_input, incompatible_pb9_layout,
                               migration_file_references)

SERVICE = 'PB9Config'  # Shared Tier-3 config log owner.
_LIMIT = 1024 * 1024 - 8192
_LOCK = threading.RLock()
_reviews = {}
_METADATA = {'pbgui', '_raw', '_raw_effective', '_transform_log', '_coins_sources', '_original_backtest_config'}
# Authored sections of a PB8 Pareto record; metrics and evaluation contracts are results.
_AUTHORED_SECTIONS = ('config_version', 'backtest', 'bot', 'live', 'logging', 'monitor', 'optimize', 'coin_overrides')
_TARGETS = ('backtest', 'optimize')
_OPTIMIZE_NOTE = ('PBGui optimize run settings (starting configs, fine-tune, polish and execution) '
                  'are not migrated; set them in the PB9 Optimize editor.')


def _read(path, root, *, decode=True, limit=_LIMIT):
    """Read bounded JSON through no-follow descriptors for every path component."""
    descriptors = []
    try:
        root = root.resolve()
        relative = path.absolute().relative_to(root)
        descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        descriptors.append(descriptor)
        for part in relative.parts[:-1]:
            descriptor = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=descriptor)
            descriptors.append(descriptor)
        descriptor = os.open(relative.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
        descriptors.append(descriptor)
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise ValueError('not regular')
        raw = bytearray()
        while len(raw) <= limit:
            chunk = os.read(descriptor, min(65536, limit + 1 - len(raw)))
            if not chunk:
                break
            raw.extend(chunk)
        if len(raw) > limit:
            raise HTTPException(413, 'Migration file exceeds its size limit')
        if not decode:
            return bytes(raw)
        value = json.loads(raw, parse_constant=lambda _: (_ for _ in ()).throw(ValueError('nonfinite')))
        return value, bytes(raw)
    except HTTPException:
        raise
    except (OSError, ValueError, UnicodeError, RecursionError) as exc:
        raise HTTPException(422, 'Migration source must contain regular JSON files without symbolic links') from exc
    finally:
        for descriptor in reversed(descriptors):
            os.close(descriptor)


def _clean(value, depth=0):
    """Remove GUI/result helper metadata from the disposable migration copy only."""
    if depth > 64:
        raise HTTPException(422, 'Migration source nesting exceeds 64 levels')
    if isinstance(value, dict):
        return {key: _clean(item, depth + 1) for key, item in value.items() if key not in _METADATA and key != 'base_config_path'}
    if isinstance(value, list):
        return [_clean(item, depth + 1) for item in value]
    return value


def _optimize_source(kind, value, generation='pb8'):
    """Resolve one saved PB8 Optimize config or managed PB8 Pareto config."""
    if generation == 'pb9':
        from api.optimize_v9 import engine as pb8_optimize
    else:
        from api.optimize_v8 import engine as pb8_optimize
    if kind == 'config':
        name = pb8_optimize._validate_name(value)
        root = pb8_optimize._configs_dir()
        # Same writer lock as PB8 Optimize config persistence, without its recovery/write path.
        return pb8_optimize._config_file(name), root, name, lambda: advisory_file_lock(root / '.write')
    if kind == 'pareto':
        # PB8 result readers and deletion share this lock outside the bot source tree.
        with pb8_optimize._result_lock():
            path = pb8_optimize._resolve_result_path(value, require_directory=False)
        if not path.is_file() or path.parent.name != 'pareto' or path.suffix != '.json':
            raise HTTPException(422, 'Select a managed PB8 Pareto config')
        return (path, pb8_optimize._results_root(), f'{path.parent.parent.name[:80]}_{path.stem[:24]}',
                pb8_optimize._result_lock)
    raise HTTPException(422, 'Select a saved PB8 Optimize config or PB8 Pareto config')


def source_snapshot(selection, *, with_preferences=False, target='backtest'):
    """Resolve one saved config or managed result through its generation's reader."""
    from api import backtest_v8 as pb8
    if target not in _TARGETS:
        raise HTTPException(422, 'Unknown PB9 migration target')
    if (not isinstance(selection, dict) or not {'source_type', 'source'} <= set(selection)
            or set(selection) - {'source_type', 'source', 'source_generation', 'migration_options'}
            or not isinstance(selection['source'], str)):
        raise HTTPException(422, 'Select a saved config or a supported backtest result')
    kind, value = selection['source_type'], selection['source']
    generation = selection.get('source_generation', 'pb8')
    pb9_result = generation == 'pb9' and target == 'backtest' and kind == 'result'
    if generation not in ('pb8', 'pb9') or (generation == 'pb9' and kind != 'config' and not pb9_result):
        raise HTTPException(422, 'Select a supported saved config or backtest result')
    lock = None
    if target == 'optimize':
        path, root, name, lock = _optimize_source(kind, value, generation)
    elif generation == 'pb9':
        from api import backtest_v9
        if pb9_result:
            directory = backtest_v9._read_result(value)
            path = backtest_v9._result_source_path(directory)
            root = backtest_v9._root('results')
            if directory.is_relative_to(root):
                name = next(iter(directory.relative_to(root).parts), 'backtest')
            else:
                from api.backtest_v7 import _archives_dir
                root = Path(_archives_dir()).absolute()
                name = directory.parent.parent.name
            lock = nullcontext  # Never create a lock file in an archive or result.
        else:
            name = backtest_v9._name(value)
            root = backtest_v9._root('configs')
            path = backtest_v9._cfg_path(name)
            if not path.exists():
                path = backtest_v9._safe(root, name + '.json')
            lock = backtest_v9._storage_lock
    elif kind == 'config':
        name = pb8._validate_name(value)
        path = pb8._config_file(name)
        root = pb8._configs_dir()
    elif kind == 'result':
        directory = pb8._resolve_result_dir(value, allow_archives=False, allow_legacy=False)
        root = pb8._results_root()
        path = next((directory / name for name in ('config.original.json', 'config.json', 'backtest.json')
                     if (directory / name).exists()), directory / 'config.json')
        name = directory.relative_to(root.resolve()).parts[0]
    else:
        raise HTTPException(422, 'Select a saved config or a supported backtest result')
    if not root.is_dir():
        raise HTTPException(404, 'Migration source not found')
    # Use the source writer's lock for saved configs, without its recovery/write path.
    with (lock() if lock is not None else advisory_file_lock(root / '.write')):
        document, raw = _read(path, root)
        if pb9_result:
            document = backtest_v9._result_config_view(document)
        preferences = {}
        if with_preferences:
            from backend.pb9.pb9_gui_preferences import backtest_preferences
            try:
                preferences = backtest_preferences(document)
                preferences.pop('optimizer_origin', None)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from None
        config = _clean(document)
        if not isinstance(config, dict):
            raise HTTPException(422, 'Expected a configuration object')
        if target == 'optimize' and kind == 'pareto':
            config = {key: config[key] for key in _AUTHORED_SECTIONS if key in config}
        files, originals = {}, {path.name: raw}
        try:
            pending = migration_file_references(config)
            if pending and pb9_result:
                raise HTTPException(422, 'PB9 result migration requires inline coin lists and overrides')
            while pending:
                filename = pending.pop()
                if filename in files:
                    continue
                if len(files) >= 32:
                    raise HTTPException(413, 'Too many PB8 migration source files')
                payload, original = _read(path.parent / filename, root)
                originals[filename] = original
                if sum(map(len, originals.values())) > _LIMIT:
                    raise HTTPException(413, 'Migration bundle exceeds 1 MiB')
                files[filename] = _clean(payload)
                pending.update(migration_file_references(files[filename]) - files.keys())
            bundle = {'config': config, 'files': files}
            if 'migration_options' in selection:
                bundle['migration_options'] = selection['migration_options']
            check_migration_input(bundle)
            if config.get('config_version', '').startswith('v9.') != (generation == 'pb9'):
                raise HTTPException(422, 'Migration source generation does not match its managed storage')
        except _HelperError as exc:
            code = str(exc)
            message = ('Supported source schemas: v8.0.0, v8.1.0, v8.6.0 and pre-additive v9.0.0' if code == 'config_version_mismatch' else
                       'Use inline coin lists and local JSON overrides; external paths, legacy coin flags and credentials cannot be migrated here')
            raise HTTPException(422, message) from None
    fingerprint = hashlib.sha256(json.dumps({name: hashlib.sha256(raw).hexdigest() for name, raw in sorted(originals.items())}).encode()).hexdigest()
    name = re.sub(r'[^A-Za-z0-9_. -]', '_', str(name)).strip(' ._') or target
    suffix = '_migrated' if generation == 'pb9' and target == 'backtest' and name.lower().endswith('_v9') else '_v9'
    result = (bundle, fingerprint, name[:min(112, 120 - len(suffix))] + suffix)
    return (*result, preferences) if with_preferences else result


def preview(body, owner, paths, cancel, target='backtest'):
    """Create a bounded owner-bound proposal, never a saved config or queue job."""
    bundle, fingerprint, name, preferences = source_snapshot(body, with_preferences=True, target=target)
    if (target == 'backtest' and body.get('source_generation') == 'pb9'
            and incompatible_pb9_layout(bundle['config'])):
        bundle['review_backtest_risk'] = True
    native = migrate_pb8_config_to_pb9(bundle, paths['pb9dir'], paths['pb9venv'],
              {key: value for key, value in paths.items() if not key.startswith('pb9')}, cancel_event=cancel)
    proposal = native['migration']
    if proposal['status'] != 'ready':
        return proposal
    if preferences:
        proposal['config']['pbgui'] = preferences
    if cancel.is_set():
        from backend.pb9.pb9_config import PB9ConfigError
        raise PB9ConfigError('helper_cancelled')
    reference = None
    if target == 'optimize':
        proposal['report'].setdefault('warnings', []).append(_OPTIMIZE_NOTE)
    elif body.get('source_generation', 'pb8') == 'pb8':
        try:
            reference = make_comparison_reference(body, fingerprint)
        except HTTPException:
            proposal['report'].setdefault('warnings', []).append('The PB8 comparison reference could not be captured; use manual Compare for this migration.')
    token = str(uuid.uuid4())
    with _LOCK:
        for key, item in list(_reviews.items()):
            if time.monotonic() - item['created'] > 600:
                del _reviews[key]
        owned = [key for key, item in _reviews.items() if item['owner'] == owner]
        if owned and (len(owned) >= 3 or len(_reviews) >= 20):
            del _reviews[owned[0]]
        if len(_reviews) >= 20:
            raise HTTPException(429, 'Migration review capacity is busy; try again later')
        _reviews[token] = {'created': time.monotonic(), 'owner': owner, 'target': target, 'selection': copy.deepcopy(body),
                          'fingerprint': fingerprint, 'name': name, 'config': proposal['config'],
                          'report': proposal['report'], 'source': copy.deepcopy(native['source']),
                          'comparison_reference': reference}
    return {'status': 'ready', 'review_id': token, 'suggested_name': name, 'report': proposal['report']}


def reviewed(body, owner, runtime, target='backtest'):
    """Recheck both sources before adopting a proposal; source edits require a new preview."""
    if not isinstance(body, dict) or set(body) != {'review_id'} or not isinstance(body['review_id'], str):
        raise HTTPException(422, 'Invalid PB9 migration review')
    with _LOCK:
        item = copy.deepcopy(_reviews.get(body['review_id']))
    if (not item or item['owner'] != owner or item.get('target', 'backtest') != target
            or time.monotonic() - item['created'] > 600):
        raise HTTPException(404, 'Migration review expired or not owned by this user')
    _, fingerprint, _ = source_snapshot(item['selection'], target=target)
    if fingerprint != item['fingerprint']:
        generation = item['selection'].get('source_generation', 'pb8').upper()
        raise HTTPException(409, f'{generation} source changed; create a new migration preview')
    if any(item['source'].get(key) != runtime.get(key) for key in ('commit', 'config_schema', 'package_version')):
        raise HTTPException(409, 'PB9 converter changed; create a new migration preview')
    if item.get('comparison_reference'):
        resolve_comparison_reference(item['comparison_reference'])
    return item


def shutdown():
    """Release API-owned review memory deterministically."""
    with _LOCK:
        _reviews.clear()


def validate_comparison_reference(value):
    """Validate persisted non-secret navigation metadata before any source lookup."""
    if value is None:
        return None
    keys={'version','path','config_fingerprint','analysis_sha256'}
    if (not isinstance(value,dict) or set(value)!=keys or value.get('version')!='v8'
            or not isinstance(value.get('path'),str) or not 0<len(value['path'])<=4096
            or not Path(value['path']).is_absolute() or '..' in Path(value['path']).parts
            or '\\' in value['path'] or any(ord(char)<32 or ord(char)==127 for char in value['path'])
            or any(not isinstance(value.get(key),str) or not re.fullmatch('[0-9a-f]{64}',value[key])
                   for key in ('config_fingerprint','analysis_sha256'))):
        raise HTTPException(422,'Invalid PB8 comparison reference')
    return copy.deepcopy(value)


def config_comparison_reference(config):
    """Keep comparison metadata out of native Passivbot config validation."""
    gui=config.get('pbgui') if isinstance(config,dict) else None
    return validate_comparison_reference(gui.get('comparison_reference')) if isinstance(gui,dict) else None


def carry_comparison_reference(source, document):
    """Preserve safe editor preferences and the reviewed comparison reference."""
    from backend.pb9.pb9_gui_preferences import backtest_preferences
    try:
        gui = backtest_preferences(document)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    reference=config_comparison_reference(document)
    if reference:
        gui['comparison_reference']=reference
    if gui:
        if 'optimize_runtime' in gui:
            existing = source.setdefault('pbgui', {}).setdefault('optimize_runtime', {})
            existing.update(gui.pop('optimize_runtime'))
        source.setdefault('pbgui', {}).update(gui)
    return source


def make_comparison_reference(selection, fingerprint):
    """Bind a migration to its exact local PB8 result, never to a config name guess."""
    if selection.get('source_type')!='result':
        return None
    from api import backtest_v8 as pb8
    directory=pb8._resolve_result_dir(selection['source'],allow_archives=False,allow_legacy=False)
    raw=_read(directory/'analysis.json',pb8._results_root(),decode=False,limit=8*1024*1024)
    return {'version':'v8','path':str(directory),'config_fingerprint':fingerprint,
            'analysis_sha256':hashlib.sha256(raw).hexdigest()}


def resolve_comparison_reference(value):
    """Reject missing/replaced source results instead of silently matching another run."""
    reference=validate_comparison_reference(value)
    if not reference:
        raise HTTPException(404,'This PB9 result has no PB8 source reference; select results with Compare')
    selection={'source_type':'result','source':reference['path']}
    _,fingerprint,_=source_snapshot(selection)
    current=make_comparison_reference(selection,fingerprint)
    if current!=reference:
        raise HTTPException(409,'The PB8 reference result changed; use manual Compare to select a reference')
    from api import backtest_v8 as pb8
    return pb8._resolve_result_dir(reference['path'],allow_archives=False,allow_legacy=False)
