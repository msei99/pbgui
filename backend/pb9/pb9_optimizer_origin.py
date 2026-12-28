"""Recover native optimizer handoff preferences from exact, bounded result provenance."""
import copy
import json
import re
from pathlib import Path

from backend.pb9.pb9_gui_preferences import optimizer_preferences
from backend.pb9.pb9_result_records import result_config_view
from backend.core.secure_files import read_regular_file_nofollow

SERVICE = 'OptimizeV9'


def _read(path, root, maximum):
    """Read bounded result metadata below its managed root without following links."""
    if path.stat().st_size > maximum:
        raise ValueError('Optimizer provenance exceeds its size limit')
    document = json.loads(read_regular_file_nofollow(path, root))
    if not isinstance(document, dict):
        raise ValueError('Optimizer provenance must be an object')
    return document


def _source_digest(value):
    """Canonicalize cloud SHA-256 notation without relaxing exact digest validation."""
    match = re.fullmatch(r'(?:sha256:)?([0-9a-f]{64})', value) if isinstance(value, str) else None
    if match is None:
        raise ValueError('Invalid optimizer source SHA-256')
    return match[1]


def cloud_preferences(directory, store_root, *, allow_missing_job=False):
    """Use the imported result's job/hash binding and the shared verified editor reader."""
    marker = directory / '.pbgui_vast.json'
    if not marker.exists() and not marker.is_symlink():
        return {}
    provenance = _read(marker, directory, 64 * 1024)
    origin = {key: provenance.get(key) for key in ('job_id', 'source_config_sha256')}
    origin['source_config_sha256'] = _source_digest(origin['source_config_sha256'])
    saved = _cloud_config(origin, store_root, allow_missing_job=allow_missing_job)
    return {**optimizer_preferences(saved.get('pbgui') or {}), 'optimizer_origin': origin}


def _cloud_config(origin, store_root, *, allow_missing_job=False):
    """Resolve only a validated job identity with its matching immutable input hash."""
    from backend.vast.vast_jobs import JobStore, MissingJobDirectory
    from backend.vast.vast_provider import VastError
    origin = optimizer_preferences({'optimizer_origin': origin})['optimizer_origin']
    try:
        store = JobStore(store_root)
        identifier = origin['job_id']
        intent = store.read(identifier, 'intent.json')
        if origin['source_config_sha256'] != _source_digest(intent.get('source_config_sha256')):
            raise ValueError('Optimizer import source identity mismatch')
        return store.editor_config(identifier, expected_runtime='pb9')['config']
    except VastError as exc:
        if allow_missing_job and isinstance(exc, MissingJobDirectory):
            # Keep the job/hash binding for strict Refine without guessing settings.
            return {}
        raise ValueError('Original cloud optimizer settings are unavailable') from exc


def restore_backtest_origin(source, group_name, engine):
    """Recover old metadata-stripped candidate backtests only after exact content matching.

    Current handoffs persist safe execution preferences. Older results have only
    the candidate ID in their generated group name. That name selects candidates;
    matching their authored native sections proves the association. Ambiguity is
    rejected rather than guessing a current saved config or global cloud defaults.
    """
    from api.optimize_engine import OptimizeEngine
    origin = (source.get('pbgui') or {}).get('optimizer_origin')
    if origin is not None:
        original = _cloud_config(origin, Path(engine.PBGDIR) / 'data/vast')
        original = OptimizeEngine._result_record_config(engine, original)
        from backend.optimize.scenario_windows import build_validation_plan
        if (original.get('pbgui') or {}).get('scenario_template'):
            plan = build_validation_plan(original)
            if plan is None:
                raise ValueError('Original optimizer training windows are invalid')
            original['pbgui']['scenario_template'] = plan
        return _merge_original(source, original)
    match = re.fullmatch(r'([0-9a-f]{24,64})_(?:full_timerange|holdout[\w.-]*|train[\w.-]*)', group_name)
    if not match:
        return source
    root = engine._results_root()
    matches = []
    sections = ('config_version', 'bot', 'optimize', 'live', 'coin_overrides', 'logging', 'monitor')
    for index, path in enumerate(root.glob('*/pareto/' + match[1] + '.json')):
        if index >= 128:
            raise ValueError('Too many possible optimizer origins')
        candidate = result_config_view(_read(path, root, 8 * 1024 * 1024))
        if all(candidate.get(key) == source.get(key) for key in sections):
            matches.append((path.parent.parent, candidate))
    if not matches:
        return source
    if len(matches) != 1:
        raise ValueError('Backtest optimizer origin is ambiguous')
    directory, candidate = matches[0]
    # Reuse the existing Training/Holdout validator and portable-data-path reader.
    candidate = engine._restore_result_window_plan(
        directory, OptimizeEngine._result_record_config(engine, candidate))
    return _merge_original(source, candidate)


def _merge_original(source, candidate):
    """Restore execution and training context, retaining the selected candidate's bot and bounds."""
    restored = copy.deepcopy(source)
    restored.setdefault('pbgui', {}).update(optimizer_preferences(candidate.get('pbgui') or {}))
    if (candidate.get('pbgui') or {}).get('scenario_template'):
        restored['backtest'] = copy.deepcopy(candidate['backtest'])
        for key in ('scenario_template', 'scenario_generator'):
            if key in candidate['pbgui']:
                restored['pbgui'][key] = copy.deepcopy(candidate['pbgui'][key])
    return restored
