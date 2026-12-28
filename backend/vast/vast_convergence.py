"""Persisted early stopping from verified exact Pareto snapshots, without bot changes."""

import json
import math

from backend.core.file_lock import advisory_file_lock
from backend.vast.vast_provider import VastError

from backend.core.logging_helpers import human_log as _log

SERVICE = "VastRunner"
from backend.optimize.optimize_convergence import DEFAULTS, advance, hypervolume, validate_config


def _observe_native_initialization(row, previous, exact):
    """Finish the native seed cohort before establishing a patience baseline."""
    progress = row.get('throughput') or {}
    if (row.get('runtime') == 'pb9' and isinstance(progress, dict)
            and not previous.get('stop_requested')
            and progress.get('counter_kind') == 'pb9_candidates'
            and progress.get('native_phase') == 'seeds'):
        return {'phase': 'initializing', 'checked_exact': exact,
                'reason': 'Waiting for the initial candidate cohort to finish'}
    return None


def _advance_snapshot(row, previous, points, exact, config, *, snapshot_basis=None):
    """Start monitoring at the seed boundary even if its counter did not advance."""
    if row.get('runtime') == 'pb9':
        if snapshot_basis != 'native_records_v1':
            raise ValueError('PB9 convergence needs a coherent result prefix')
        if previous.get('snapshot_basis') != snapshot_basis and not previous.get('stop_requested'):
            previous = {}  # Old progress/front pairs cannot seed a new decision.
        previous = dict(previous)
        previous.pop('reason', None)
        if previous.get('phase') == 'waiting':
            # A failed read does not consume a prefix. Recheck that same
            # trusted prefix on recovery, retaining the quality baseline.
            previous.pop('checked_exact', None)
    initial = _observe_native_initialization(row, previous, exact)
    if initial is not None:
        return {**initial, **({'snapshot_basis': snapshot_basis} if snapshot_basis else {})}
    if previous.get('phase') == 'initializing' and not previous.get('stop_requested'):
        # Initialization records displayed progress, not a patience baseline.
        # Its explanatory text must not survive into ordinary monitoring.
        previous = {key: value for key, value in previous.items()
                    if key not in {'checked_exact', 'phase', 'reason'}}
    state = advance(previous, points, exact, config)
    if snapshot_basis:
        state['snapshot_basis'] = snapshot_basis
    return state


def observe(store, identifier, *, final=False):
    """Evaluate the newly verified snapshot and persist a recoverable stop request."""
    with advisory_file_lock(store.directory(identifier) / '.convergence-lock'):
        row = store.read(identifier)
        config = row.get('convergence_config', DEFAULTS)
        native = row.get('runtime') == 'pb9'
        counts_only = not config.get('convergence_enabled')
        if counts_only and not (native and final):
            return False
        points = []
        try:
            source = 'final-results' if final else 'partial-results'
            root = store.directory(identifier) / source / 'optimize_results'
            proof = None
            if native:
                from backend.vast.vast_native_snapshot import native_result_snapshot
                binaries = list(root.glob('*/all_results.bin'))
                if len(binaries) != 1:
                    raise ValueError('PB9 archive has no coherent record counter')
                proof = native_result_snapshot(binaries[0], counts_only=counts_only)
                store.update(identifier, valid_results=dict(valid=proof['valid_count'], checked=proof['exact_completed']))
                if counts_only:
                    return False
                points = proof['points']
            files = [] if native else list(root.glob('*/pareto/*.json'))
            for path in files:
                if path.is_symlink() or path.stat().st_size > 4 * 1024**2:
                    raise ValueError('Invalid Pareto snapshot')
                metrics = json.loads(path.read_text()).get('metrics', {})
                violation = float(metrics['constraint_violation'])
                if not math.isfinite(violation):
                    raise ValueError('Invalid constraint value')
                if violation > 0 or metrics.get('liquidated'):
                    continue
                # PB8 stores these as signed minimization objectives, including suite reducers.
                points.append([float(x) for x in metrics['unpenalized_objectives']])
            previous = dict(row.get('convergence') or {})
            previous.pop('final', None)
            exact = proof['exact_completed'] if proof else int(row.get('evaluations', 0) if final else row.get('exact_completed', 0))
            if final:
                # Inspect the final front even after a stop was already requested.
                # Keep that historical decision separate from this retrospective check.
                previous.pop('stop_requested', None)
                previous.pop('checked_exact', None)
            state = (advance(previous, points, exact, config) if final
                     else _advance_snapshot(row, previous, points, exact, config,
                                            snapshot_basis=proof['basis'] if proof else None))
        except (OSError, ValueError, TypeError, KeyError) as exc:
            if counts_only:
                _log(SERVICE, 'Final PB9 valid result count unavailable', level='WARNING')
                return False
            _log(SERVICE, 'Convergence check unavailable; automatic stop suspended', level='WARNING')
            state = {**(row.get('convergence') or {}), 'phase': 'waiting',
                     'reason': 'Waiting for a valid exact result snapshot'} if row.get('runtime') == 'pb9' else {
                         'phase': 'waiting', 'reason': 'Waiting for a valid exact result snapshot'}
        if final:
            state['threshold_reached'] = bool(state.pop('stop_requested', False))
            if state.get('phase') == 'stopping':
                state['phase'] = 'tracking'
            store.update(identifier, convergence={**(row.get('convergence') or {}), 'final': state})
            return False
        return persist_observation(store, identifier, state)


def observe_points(store, identifier, points, exact, *, snapshot_basis=None, source_id=None):
    """Advance from a bounded live worker snapshot without a full result archive."""
    with advisory_file_lock(store.directory(identifier) / '.convergence-lock'):
        row = store.read(identifier)
        config = row.get('convergence_config', DEFAULTS)
        if not config.get('convergence_enabled'):
            return False
        previous = dict(row.get('convergence') or {})
        if source_id is not None:
            if (not isinstance(source_id, str) or len(source_id) != 32
                    or any(char not in '0123456789abcdef' for char in source_id)):
                raise ValueError('Invalid native result source identity')
            if previous.get('source_id') != source_id:
                previous = {}  # Replaced/truncated sources cannot reuse an old patience clock.
        state = _advance_snapshot(row, previous, points, int(exact), config, snapshot_basis=snapshot_basis)
        if source_id is not None:
            state['source_id'] = source_id
        return persist_observation(store, identifier, state)


def suspend_native_observation(store, identifier, *, scan=None):
    """Preserve the last trusted baseline when a coherent prefix is unavailable."""
    with advisory_file_lock(store.directory(identifier) / '.convergence-lock'):
        row = store.read(identifier)
        previous = row.get('convergence') or {}
        if not previous.get('stop_requested'):
            reason = 'Waiting for a coherent PB9 result-record snapshot'
            if scan is not None:
                reason = ('Catching up PB9 result records: '
                          f"{scan['offset']} / {scan['target_bytes']} bytes checked")
            store.update(identifier, convergence={**previous, 'phase': 'waiting',
                'reason': reason})


def persist_observation(store, identifier, state):
    """Publish one checked state and request the existing graceful stop path."""
    store.update(identifier, convergence=state)
    if state.get('stop_requested'):
        _log(SERVICE, f'{identifier}: no significant exact Pareto improvement; collecting final results', level='INFO')
        store.control(identifier, 'stop')
        return True
    return False


def update_config(store, identifier, config, expected):
    """Change one live native job's stop policy without rebinding frozen optimizer inputs."""
    try:
        config, expected = validate_config(config), validate_config(expected)
    except ValueError as exc:
        raise VastError(str(exc), 422) from exc
    with advisory_file_lock(store.directory(identifier) / '.convergence-lock'):
        row = store.read(identifier)
        control = store.read(identifier, 'control.json')
        if (row.get('loop_id') or row.get('kind') in {'worker', 'calibration'}
                or row.get('status') not in {'running', 'uploading'}
                or row.get('final_collected') or row.get('stop_reason')
                or control.get('stop') or control.get('cleanup')
                or (row.get('convergence') or {}).get('stop_requested')):
            raise VastError('Stagnation settings can only change for an active standalone optimizer before stopping', 409)
        current = validate_config(row.get('convergence_config') or {})
        if config == current:
            return row  # A lost acknowledgement must not reset the observation window.
        if expected != current:
            raise VastError('Stagnation settings changed elsewhere; review the current settings before saving', 409)
        updated = store.update(identifier, convergence_config=config, convergence={})
        _log(SERVICE, f'{identifier}: stagnation settings updated; a new observation window starts with the next verified snapshot', level='INFO')
        return updated
