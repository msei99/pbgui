"""PB9 fills reports: owned rendering, bounded cache and actionable failures."""
import gzip
import json
import sys
import time

import numpy as np
import pytest
from fastapi import HTTPException

from api import backtest_v9 as bt
from backend.pb9 import pb9_fills_report as reports
from tests.test_backtest_v9_api import native, operation  # noqa: F401

TOOL = '''
import json, sys, time
from pathlib import Path
def main(argv):
    out = Path(argv[argv.index('--output-dir') + 1])
    mode = Path(argv[0], 'mode')
    mode = mode.read_text() if mode.exists() else ''
    with Path(__file__).with_name('calls').open('a') as stream:
        stream.write(json.dumps(argv) + chr(10))
    if mode == 'fail':
        raise RuntimeError('native failure')
    if mode == 'hang':
        time.sleep(60)
    if mode != 'empty':
        (out / 'fills.html').write_text('<!doctype html><html lang="en"><body>report</body></html>')
    return 0
'''


@pytest.fixture
def report(native, monkeypatch):  # noqa: F811
    """Provide one managed result and a stand-in for the native report tool."""
    _, _, root = native
    source = root / 'source'
    for name in reports._SOURCES:
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(TOOL if name.endswith('backtest_report.py') else 'x')
    cache = source / 'caches/hlcvs_data/set'
    cache.mkdir(parents=True)
    for name, value in {'hlcvs_file': np.zeros((2880, 2, 4)), 'timestamps_file': np.arange(2880)}.items():
        with gzip.open(cache / (name + '.npy.gz'), 'wb') as stream:
            np.save(stream, value)
    result = root / 'data/bt_v9_results/config/job/bybit/run'
    result.mkdir(parents=True)
    (result / 'fills.csv').write_text(',timestamp,coin\n0,2025-01-01 10:00:00,HYPE\n1,2025-06-30 12:00:00,HYPE\n')
    (result / 'dataset.json').write_text(json.dumps(
        {name: str(cache / (name + '.npy.gz')) for name in ('hlcvs_file', 'timestamps_file')}))
    owner = reports.FillsReports()
    monkeypatch.setattr(bt, '_fills_reports', owner)
    monkeypatch.setattr(bt, '_paths', lambda: {'pb9dir': str(source), 'pb9venv': sys.executable})
    yield result, source, owner, root
    owner.close()


def ask(result, **choice):
    """Use the same owned operation as the authenticated POST route."""
    return operation('fills_report', {'path': str(result), **choice})


def wait(key):
    """Follow the public status until the owned render has ended."""
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        status = bt.fills_report_status(key, session=None)
        if status['status'] in {'ready', 'error'}:
            return status
        time.sleep(.02)
    raise AssertionError('render did not finish')


def calls(source):
    """Return the native argument lists of all renders."""
    path = source / 'src/tools/calls'
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def test_report_is_rendered_once_sandboxed_and_leaves_the_result_unchanged(report):
    """The second open uses the cache; result files stay byte-identical."""
    result, source, _, root = report
    before = {path.name: path.read_bytes() for path in result.iterdir()}
    first = ask(result)
    assert first['range'] == 'full' and wait(first['id'])['status'] == 'ready'
    assert ask(result) == {'id': first['id'], 'status': 'ready', 'range': 'full'}
    assert len(calls(source)) == 1 and '--fills-start' not in calls(source)[0]
    assert {path.name: path.read_bytes() for path in result.iterdir()} == before
    view = bt.fills_report_view(first['id'], session=None)
    assert view.headers['content-security-policy'].startswith("sandbox allow-scripts; default-src 'none'")
    stored = root / 'data/bt_v9_reports' / (first['id'] + '.html')
    assert 'data-theme="dark"' in stored.read_text() and stored.stat().st_mode & 0o077 == 0
    assert not list(stored.parent.glob('.render-*'))


def test_cached_report_survives_an_api_restart(report, monkeypatch):
    """Finished files stay valid without the previous process memory."""
    result, source, owner, _ = report
    key = ask(result)['id']
    wait(key)
    owner.close()
    fresh = reports.FillsReports()
    monkeypatch.setattr(bt, '_fills_reports', fresh)
    assert bt.fills_report_status(key, session=None)['status'] == 'ready'
    assert ask(result)['status'] == 'ready' and len(calls(source)) == 1
    fresh.close()


@pytest.mark.parametrize('choice, expected', [
    ({'range': '90d'}, ['2025-04-02', '2025-07-01']),
    ({'range': 'custom', 'start': '2025-02-01', 'end': '2025-02-28'}, ['2025-02-01', '2025-03-01'])])
def test_selected_range_reaches_the_native_tool(report, choice, expected):
    """End days are included and each window has its own report."""
    result, source, _, _ = report
    full, limited = ask(result), ask(result, **choice)
    assert full['id'] != limited['id'] and wait(limited['id'])['status'] == 'ready'
    arguments = calls(source)[-1]
    assert [arguments[arguments.index(name) + 1] for name in ('--fills-start', '--fills-end')] == expected


def test_automatic_range_limits_only_very_large_runs(report, monkeypatch):
    """The size decision uses the candle header, not a guess from the config."""
    monkeypatch.setattr(reports, 'AUTO_FULL_COIN_DAYS', 3)
    assert ask(report[0])['range'] == '90d'


@pytest.mark.parametrize('change, message', [
    ('candles', 'no longer in the PB9 cache'), ('fills', 'has no fills'), ('tool', 'Update PB9'),
    ('dates', 'start date'), ('range', 'Unknown report range')])
def test_unusable_inputs_are_explained_before_rendering(report, change, message):
    """No child process starts when the outcome is already known."""
    result, source, _, _ = report
    choice = {}
    if change == 'candles':
        next(source.glob('caches/*/*/hlcvs_file.npy.gz')).unlink()
    elif change == 'fills':
        (result / 'fills.csv').write_text(',timestamp,coin\n')
    elif change == 'tool':
        (source / 'src/fills_report.py').unlink()
    elif change == 'dates':
        choice = {'range': 'custom', 'start': '2025-03-01', 'end': '2025-02-01'}
    else:
        choice = {'range': 'other'}
    with pytest.raises(HTTPException) as error:
        ask(result, **choice)
    assert error.value.status_code == 409 and message in error.value.detail
    assert calls(source) == []


@pytest.mark.parametrize('mode', ['fail', 'empty'])
def test_native_failure_is_reported_and_can_be_retried(report, mode):
    """A failed render publishes nothing and does not block the next attempt."""
    result, _, _, root = report
    (result / 'mode').write_text(mode)
    key = ask(result)['id']
    status = wait(key)
    assert status['status'] == 'error' and status['detail']
    assert not list((root / 'data/bt_v9_reports').iterdir())
    (result / 'mode').unlink()
    assert ask(result)['status'] == 'queued' and wait(key)['status'] == 'ready'


def test_low_memory_stops_before_the_native_process(report, monkeypatch):
    """Loading all candles must not push running bots out of memory."""
    monkeypatch.setattr(reports.psutil, 'virtual_memory', lambda: type('M', (), {'available': 512 * 1024 ** 2})())
    status = wait(ask(report[0])['id'])
    assert status['status'] == 'error' and 'Not enough free memory' in status['detail']
    assert calls(report[1]) == []


def test_timeout_and_shutdown_stop_the_owned_process(report, monkeypatch):
    """Neither a slow render nor an API stop leaves a child behind."""
    result, source, owner, _ = report
    (result / 'mode').write_text('hang')
    monkeypatch.setattr(reports, 'TIMEOUT_SECONDS', .5)
    assert 'took too long' in wait(ask(result)['id'])['detail']
    monkeypatch.setattr(reports, 'TIMEOUT_SECONDS', 60)
    started = len(calls(source))
    ask(result)
    deadline = time.monotonic() + 20
    while len(calls(source)) == started and time.monotonic() < deadline:
        time.sleep(.02)
    begun = time.monotonic()
    owner.close()
    assert time.monotonic() - begun < 5
    assert not [child for child in reports.psutil.Process().children(recursive=True)
                if 'pb9_fills_report_helper.py' in ' '.join(child.cmdline())]


def test_cache_keeps_only_the_newest_reports(report, monkeypatch):
    """The cache is bounded without touching the report just created."""
    result, _, _, root = report
    monkeypatch.setattr(reports, 'MAX_REPORTS', 2)
    keys = []
    for day in ('2025-02-01', '2025-02-02', '2025-02-03'):
        keys.append(ask(result, range='custom', start=day, end='2025-03-01')['id'])
        wait(keys[-1])
        time.sleep(.02)
    assert {path.stem for path in (root / 'data/bt_v9_reports').glob('*.html')} == set(keys[1:])


def test_foreign_paths_and_identifiers_are_rejected(report, monkeypatch):
    """Requests cannot leave managed results, the report cache or PB9's candle cache."""
    result, source, _, root = report
    outside = root / 'outside'
    outside.mkdir()
    with pytest.raises(HTTPException):
        ask(outside)
    for key in ('../secret', 'a' * 31):
        with pytest.raises(HTTPException) as error:
            bt.fills_report_view(key, session=None)
        assert error.value.status_code == 422
    with pytest.raises(reports.FillsReportError):
        reports._candle_file(result, {'hlcvs_file': str(result / 'fills.csv')}, 'hlcvs_file', source / 'caches')
