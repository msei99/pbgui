"""Bounded non-secret editor preferences shared by native PB9 workflows."""
from __future__ import annotations

import math
import re

SERVICE = "PB9Config"


def filter_preferences(raw: dict) -> dict:
    """Validate shared filters; null numeric editor inputs mean no constraint."""
    result = {}
    for key in ("market_cap", "vol_mcap"):
        if key not in raw:
            continue
        value = raw[key]
        # Optimize serializes blank numeric fields as null, including saved Loop inputs.
        if value is None:
            continue
        if type(value) not in (int, float) or not 0 <= value <= 10**12 or not math.isfinite(value):
            raise ValueError("Invalid PB9 editor filter value")
        result[key] = value
    for key in ("only_cpt", "notices_ignore"):
        if key in raw:
            if type(raw[key]) is not bool:
                raise ValueError("Invalid PB9 editor filter flag")
            result[key] = raw[key]
    if "tags" in raw:
        tags = raw["tags"]
        if (not isinstance(tags, list) or len(tags) > 200
                or any(not isinstance(tag, str) or not tag.strip() or len(tag) > 128
                       or any(ord(c) < 32 or ord(c) == 127 for c in tag) for tag in tags)):
            raise ValueError("Invalid PB9 editor filter tags")
        result["tags"] = list(dict.fromkeys(tag.strip() for tag in tags))
    return result


def backtest_preferences(document: dict) -> dict:
    """Keep safe preferences for reuse; native Backtest input never receives these."""
    gui = document.get("pbgui", {})
    if not isinstance(gui, dict):
        raise ValueError("PB9 GUI metadata must be an object")
    result = filter_preferences(gui)
    if "note" in gui:
        note = gui["note"]
        if not isinstance(note, str) or len(note) > 4096 or "\x00" in note:
            raise ValueError("Invalid PB9 editor note")
        result["note"] = note
    result.update(optimizer_preferences(gui))
    return result


def optimizer_preferences(gui: dict) -> dict:
    """Carry only execution choice and validated stopping controls, never credentials/paths."""
    result = {}
    if 'execution' in gui:
        if gui['execution'] not in ('local', 'vast'):
            raise ValueError('Invalid PB9 optimizer execution target')
        result['execution'] = gui['execution']
    runtime = gui.get('optimize_runtime')
    if isinstance(runtime, dict) and 'convergence_config' in runtime:
        from backend.optimize.optimize_convergence import validate_config
        result['optimize_runtime'] = {
            'convergence_config': validate_config(runtime['convergence_config'], runtime='pb9')}
    if 'optimizer_origin' in gui:
        origin = gui['optimizer_origin']
        if (not isinstance(origin, dict) or set(origin) != {'job_id', 'source_config_sha256'}
                or not isinstance(origin.get('job_id'), str)
                or not re.fullmatch('[0-9a-f]{32}', origin['job_id'])
                or not isinstance(origin.get('source_config_sha256'), str)
                or not re.fullmatch('[0-9a-f]{64}', origin['source_config_sha256'])):
            raise ValueError('Invalid PB9 optimizer origin')
        result['optimizer_origin'] = dict(origin)
    return result
