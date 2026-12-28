"""Offline native Loop fingerprints ignore container churn without accepting changed training inputs."""
import copy

import numpy as np
import pytest

from backend.loops.pb8_loop_fingerprint import candle_digest, comparable, difference, native_ranges
from tests.test_pb8_loop_fingerprint import OWNER, snapshot


@pytest.fixture
def candles(tmp_path):
    """Three isolated minutes: only the middle minute belongs to training."""
    path = tmp_path / '2026-01-01.npz'
    values = np.zeros(3, dtype=[('ts','<i8'), ('o','<f4'), ('h','<f4'), ('l','<f4'), ('c','<f4'), ('bv','<f4')])
    values['ts'] = [1767225600000 + index*60000 for index in range(3)]
    values['c'] = [1, 2, 3]
    np.savez(path, candles=values)
    return path, values, [(int(values['ts'][1]), int(values['ts'][1]))]


def test_recompression_and_unconsumed_minutes_are_not_training_changes(candles):
    """A changed ZIP container and out-of-window value retain the same semantic signature."""
    path, values, ranges = candles
    before = candle_digest(path, ranges)
    raw = path.read_bytes()
    values['c'][0] = 999
    values['c'][2] = -999
    np.savez_compressed(path, candles=values)
    assert path.read_bytes() != raw
    assert candle_digest(path, ranges) == before
    values['c'][1] = 7
    np.savez(path, candles=values)
    assert candle_digest(path, ranges) != before


def test_candle_fingerprint_rejects_symlinks(candles):
    """Input hashing cannot follow a replaced daily shard into another file."""
    path, _values, ranges = candles
    alias = path.with_name('alias.npz')
    alias.symlink_to(path)
    with pytest.raises(OSError, match='Symlink'):
        candle_digest(alias, ranges)


@pytest.mark.parametrize('field', ['ts','o','h','l','c','bv'])
def test_consumed_timestamp_price_and_volume_changes_remain_bound(candles, field):
    """No training field can be silently dropped from the fingerprint."""
    path, values, ranges = candles
    before = candle_digest(path, ranges)
    values[field][1] += 1
    np.savez(path, candles=values)
    assert candle_digest(path, ranges) != before


def test_range_contract_preserves_base_scenarios_reference_and_warmup():
    """Read-only scope includes base preloads and native scenario dates, not unrelated future days."""
    plan = {'backtest':{'start_date':'2026-01-01', 'end_date':'2026-01-02', 'exchanges':['bybit'],
        'suite_enabled':True, 'gap_tolerance_ohlcvs_minutes':120,
        'scenarios':[{'label':'later','start_date':'2026-01-03','end_date':'2026-01-04'}]},
        'live':{'approved_coins':{'long':['HYPE'],'short':[]}, 'minimum_coin_age_days':0}, 'warmup_minutes':60}
    before = copy.deepcopy(plan)
    ranges = native_ranges(plan)
    assert plan == before
    assert min(item['start_ts'] for item in ranges) == 1767222000000
    assert max(item['end_ts'] for item in ranges) == 1767484800000
    assert all(item['reference_exchanges'] == ['bybit'] for item in ranges)


@pytest.mark.parametrize('version', [1,2,3])
def test_legacy_upgrade_requires_original_proof(version):
    """Semantic equality cannot silently rebase a legacy file/metadata signature."""
    actual = {'pb8':'commit','data':'values','legacy_data':'bytes','metadata_data':'metadata',
              'data_signature_version':3,'data_status':'verified_files'}
    expected = {'pb8':'commit','data':{1:'metadata',2:'bytes',3:'values'}[version],
                'data_signature_version':version,'data_status':'verified_files'}
    assert comparable(actual, expected)
    actual[{1:'metadata_data',2:'legacy_data',3:'data'}[version]] = 'changed'
    assert not comparable(actual, expected)


def test_changed_input_retains_expected_actual_and_file_diagnostics(snapshot):
    """A pre-launch failure has useful evidence even when no native process/log exists."""
    source, backend, store, row = snapshot
    source.write_bytes(b'changed training candles')
    with pytest.raises(ValueError, match='input data changed'):
        backend._start_locked(row, {'operation':'blocked-job'})
    stopped = store.read(OWNER, row['id'])
    details = stopped['termination_details']
    assert details['code'] == 'input_data_changed'
    assert details['expected']['data'] == row['fingerprint']['data']
    assert details['actual']['data'] != details['expected']['data']
    assert details['changed_file_count'] == 1
    assert details['changed_files'][0]['path'] == source.name
    assert details['file_evidence_available']


def test_unready_runtime_waits_without_falsely_terminating_or_launching(snapshot, monkeypatch):
    """A transient readiness failure is retryable and preserves the reviewed fingerprint."""
    from api import optimize_v8
    from fastapi import HTTPException
    _source, backend, store, row = snapshot
    monkeypatch.setattr(optimize_v8, 'pb8_runtime_status', lambda:{'ready':False})
    with pytest.raises(HTTPException) as error:
        backend._start_locked(row, {})
    assert error.value.status_code == 409
    waiting = store.read(OWNER, row['id'])
    assert waiting['status'] == row['status']
    assert waiting['fingerprint'] == row['fingerprint']
    assert waiting['fingerprint_check']['code'] == 'runtime_unavailable'
    assert not waiting.get('termination_details')
    monkeypatch.setattr(optimize_v8, 'pb8_runtime_status', lambda:{'ready':True,'pb8dir':str(backend.root)})
    assert backend._start_locked(waiting, {})['status'] == 'completed'
    assert store.read(OWNER,row['id'])['fingerprint_check'] is None


def test_file_diagnostics_are_bounded_and_runtime_change_is_distinct():
    """Large histories retain a total count and bounded differences without losing source identity."""
    before = {'pb8':'old','data':'old','data_signature_version':3,
              'files':[{'path':str(index),'sha256':'old'} for index in range(101)]}
    after = {'pb8':'new','data':'new','data_signature_version':3,
             'files':[{'path':str(index),'sha256':'new'} for index in range(101)]}
    details = difference(before, after)
    assert details['code'] == 'runtime_changed'
    assert details['changed_file_count'] == 101 and len(details['changed_files']) == 100
    assert details['files_truncated']


def test_legacy_file_differences_are_unavailable_rather_than_invented():
    """A historical aggregate hash cannot identify which old file changed."""
    details = difference({'pb8':'same','data':'old'},
        {'pb8':'same','data':'new','files':[{'path':'candles.npz','sha256':'new'}]})
    assert not details['file_evidence_available']
    assert details['changed_file_count'] is None and details['changed_files'] == []
