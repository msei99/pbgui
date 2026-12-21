"""Standalone English benchmark reports. Only explicitly public fields cross this boundary."""
from __future__ import annotations

import csv
from html import escape
import io
import math
import re

SERVICE = 'VastBenchmarkReport'
_GPU = re.compile(r'(?:NVIDIA )?(?:GeForce )?(?:RTX(?: PRO)?|GTX|Tesla|Quadro|[AHBLT]) ?[A-Z]?\d{1,5}(?:S| Ti| SUPER| Ada| Laptop| GPU| PRO| \d{1,3}GB| Gen\d)*', re.I)
_HEADERS = ('GPU', 'Completed/min', 'USD/1k', 'USD/h', 'Blocks', 'Last batch', 'Plateau batches', 'Last decision',
            'VRAM GB', 'GB/s', 'Clock MHz', 'Power W', 'Temp °C', 'Trials', 'Plateaus', 'Status')


def number(value, precision=0):
    """Do not forward free-form values, special floats or spreadsheet expressions."""
    if type(value) not in (float, int) or not 0 <= value < 1e15 or not math.isfinite(value):
        return ''
    return f'{value:.{precision}f}'


def public_row(run):
    """Use completed PB9 blocks where available, otherwise covered counter intervals."""
    h, t = run.get('hardware') or {}, run.get('throughput') or {}
    c, summary = t.get('comparison') or {}, run.get('summary') or {}
    rate = t.get('exact_per_minute') if c else summary.get('exact_per_minute')
    price = h.get('price_hour_usd')
    cost = price * 1000 / (60 * rate) if number(rate, 8) and number(price, 8) and rate and price else None
    gpu = h.get('gpu_name')
    gpu = gpu if isinstance(gpu, str) and _GPU.fullmatch(gpu) else 'Unknown GPU'
    measurements = run.get('observations') or {}
    avg = run.get('gpu_summary') or {}
    decision = c.get('tuning')
    label = decision.title() + ' ' + number(c.get('target')) if decision in ('accepted','retained','trial') else ''
    status = run.get('status')
    return (gpu, number(rate, 2), number(cost, 5), number(price, 4), number(t.get('finished_blocks')),
            number(c.get('batch')),
            ' / '.join(number(width) for width in measurements.get('plateau_batches', []) if number(width)), label, number(h.get('vram_gb'), 1), number(h.get('gpu_mem_bw_gbps'), 1),
            number(measurements.get('mhz') or avg.get('gpu_clock_mhz')),
            number(measurements.get('watts') or avg.get('gpu_power_watts'), 1),
            number(measurements.get('temp'), 1), number(measurements.get('trials')),
            number(measurements.get('plateaus')),
            status.title() if status in ('completed','cancelled','failed','running','collecting') else 'Snapshot')


def report_rows(runs):
    """Compare one generation and one verified workload at a time."""
    if not runs:
        raise ValueError('No measurements selected')
    key = runs[0].get('fingerprint')
    runtime = (runs[0].get('workload') or {}).get('runtime', 'pb8')
    if len(runs) > 1 and (not re.fullmatch('[0-9a-f]{64}', str(key)) or any(
            r.get('fingerprint') != key or (r.get('workload') or {}).get('runtime','pb8') != runtime for r in runs)):
        raise ValueError('Select a single verified workload')
    return sorted(map(public_row, runs), key=lambda r: (float(r[2] or 'inf'), r[0]))


def csv_report(runs):
    """Create an English, spreadsheet-safe summary."""
    stream = io.StringIO(newline='')
    writer = csv.writer(stream)
    writer.writerow(_HEADERS)
    writer.writerows(report_rows(runs))
    return stream.getvalue()


_STYLE = """
*{box-sizing:border-box}body{margin:0;background:#f3f6fa;color:#12253b;font:15px/1.55 system-ui,sans-serif}
main{max-width:1540px;margin:auto;padding:clamp(16px,4vw,54px)}header{border-top:4px solid #05796b}
small{display:block;color:#08766a;letter-spacing:.13em;font-weight:750;margin-top:20px}
h1{font-size:clamp(29px,4vw,48px);letter-spacing:-.04em;margin:.25em 0}h2{margin:0;font-size:21px}
p{color:#42556a;max-width:94ch;margin:.6em 0}section{margin:30px 0;background:white;border:1px solid #d4dfea;border-radius:12px;padding:18px}
aside{margin:12px 0 16px;color:#224465}b{color:#08766a;margin-right:6px}div{overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap;text-align:right;font-variant-numeric:tabular-nums;font-size:13px}
th,td{padding:11px 9px;border-bottom:1px solid #e2e8ef}th{background:#182e46;color:white;font-weight:600}
td:first-child,th:first-child{text-align:left}td:first-child{font-weight:700}td:nth-child(3){color:#006458;background:#e4f6f0;font-weight:700}
td:nth-child(2){background:linear-gradient(to right,#e1edff var(--bar),transparent var(--bar))}
footer{font-size:14px} @media print{main{padding:0}table{font-size:8px}th,td{padding:3px}div{overflow:visible}th{color:black}}
"""


def html_report(groups):
    """Produce a portable, script-free report without job, account or host identifiers."""
    sections = []
    for index, runs in enumerate(groups, 1):
        rows = report_rows(runs)
        w = runs[0].get('workload') or {}
        runtime = 'PB9' if w.get('runtime') == 'pb9' else 'PB8'
        facts = [f'{len(rows)} run' + ('s' if len(rows) != 1 else '')]
        for field, label in [('coin_count','coins'), ('scenario_count','scenarios'),
                             ('estimated_coin_candles','estimated coin candles per candidate'),
                             ('history_multiplier','history multiplier')]:
            if number(w.get(field)):
                facts.append(f'{int(w[field]):,} ' + label)
        image = str(w.get('worker_image') or w.get('image') or '')
        if match := re.search(r'@sha256:([a-f0-9]{64})$', image):
            facts.append('worker ' + match[1][:12])
        if not runs[0].get('fingerprint'):
            facts.append('unverified workload · standalone observation')
        highlights = ''
        priced = [row for row in rows if row[2]]
        if len(priced) > 1:
            best = priced[0]
            fastest = max(priced, key=lambda row: float(row[1]))
            highlights = (f'<aside><b>Lowest cost</b> {escape(best[0])} · ${best[2]} per 1,000'
                          f' &nbsp; &nbsp; <b>Highest throughput</b> {escape(fastest[0])} · {fastest[1]}/min</aside>')
        peak = max((float(r[1] or 0) for r in rows), default=0) or 1
        body = []
        for row in rows:
            width = 100 * float(row[1] or 0) / peak
            cells = ''.join('<td>' + escape(cell or '—') + '</td>' for cell in row)
            body.append(f'<tr style="--bar:{width:.1f}%">{cells}</tr>')
        heading = ''.join('<th scope="col">' + escape(h) + '</th>' for h in _HEADERS)
        sections.append(f'<section><h2>{runtime} · Workload {index:02}</h2><p>' +
                        escape(' · '.join(facts)) + '</p>' + highlights + '<div><table><thead><tr>' + heading +
                        '</tr></thead><tbody>' + ''.join(body) + '</tbody></table></div></section>')
    return """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>GPU benchmarks · PBGui</title><style>""" + _STYLE + """</style></head>
<body><main><header><small>PBGUI &nbsp; / &nbsp; OPTIMIZER PERFORMANCE</small><h1>GPU benchmark results</h1>
<p>Compare cost per 1,000 completed evaluations within each workload. Rows are ordered by estimated compute cost.
Blue bars show relative throughput within the table. Each row represents one run.</p></header>""" + ''.join(sections) + """
<footer><h2>How to read the results</h2>
<p>PB9 uses completed candidates and elapsed time from finished blocks where available. Otherwise rates use
observed counter intervals. PB8 counts exact evaluations. USD/1k = hourly rental rate × 1,000 ÷ (60 × completions per minute).
This excludes setup, transfers and idle time. Rates are historical, not current offers.</p>
<p>Cancelled runs include measurements before stopping. Running rows are snapshots. Short runs and tuning trials may
be unrepresentative. Last batch is the observed replay width, not necessarily the best batch size. Trials and plateaus
count observed tuner events across scenarios. Plateau batches list distinct sizes reported at these events. Clocks, temperature and power are sampled averages.
VRAM and memory bandwidth are provider specifications. A dash indicates unavailable data.</p>
<p>Host load, CPU allocation and power limits can affect results. Compare rows only within one table.</p>
</footer></main></body></html>"""
