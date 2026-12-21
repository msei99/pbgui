"""Numeric PB9 worker observations, independent of the rotating diagnostic logs."""
from datetime import datetime, timezone
import json
import math
import re

SERVICE = 'VastMeasurements'
_FIELDS = frozenset("""
scenario scenarios dataset datasets accepted trial plateau sm_mhz memory_mhz temp_c used_mib watts gpu_pct reason_mask replay batch history_steps
initial_bars cap_bars min_bars mean_bars max_bars adjustments dispatches mean_ms max_ms
sync_wait_s peak_allocated_mib peak_reserved_mib rows execution_s rows_min backlog
prepare_wall_s prepare_cpu_s poll_wall_s batches execution_seconds accumulation_seconds
preparation_seconds empty_queue_seconds ceiling gen generation attempts prefilter gpu_rows wall_s completed completed_min previous
candidates/s previous_candidates/s gain_pct rolling_candidates/s comparison_samples
attempts/s gpu_rows/s batch_candidates history_bars history_chunk_bars target
""".split())
_EVENT = re.compile(r'GPU (?:auto-tune (trial|accepted|retained|plateau)|'
                    r'(cohort|replay start|replay complete)) \|')
_VALUE = re.compile(r'([a-z_0-9/]+)=(-?\d+(?:\.\d+)?)(?=\s|$)')


_GEOMETRY = frozenset("batch default selected rejected skipped verified ms_4 ms_8 ms_16 ms_32 ms_64".split())


def geometry_values(row):
    """Keep only bounded numeric measurement fields from a block-size probe."""
    return {key: value for key, value in row.items() if key in _GEOMETRY
            and type(value) in (int, float) and 0 <= value <= 10**7}


def observations(lines):
    """Allow only recognized events and numeric values; ignore partial or malformed lines."""
    for raw in lines:
        if len(raw) > 8192:
            continue
        line = raw.decode('utf-8', errors='replace')
        try:
            if 'PBGUI_GPU_V2 ' in line:
                row = json.loads(line.partition('PBGUI_GPU_V2 ')[2])
                if not isinstance(row, dict) or row.get('kind') not in ('hardware','round','replay','batch','scenario','geometry'):
                    continue
                stamp, kind = row.get('ts_ms'), row['kind']
            elif match := _EVENT.search(line):
                stamp = int(datetime.strptime(line[:20], '%Y-%m-%dT%H:%M:%SZ').replace(
                    tzinfo=timezone.utc).timestamp() * 1000)
                kind = (match[1] or match[2]).replace(' ', '_')
                row = {k:float(v) for k,v in _VALUE.findall(line[match.end():]) if k in _FIELDS}
            else:
                continue
            if type(stamp) is not int or not 0 < stamp < 10**14:
                continue
            values = {k:v for k,v in row.items() if k in _FIELDS and type(v) in (int,float)
                      and math.isfinite(v)}
            if kind == 'geometry':
                values = geometry_values(row)
            if values:
                yield kind, stamp, json.dumps(values, sort_keys=True, separators=(',', ':'))
        except (ValueError, OverflowError, RecursionError):
            continue
