"""Offline HIP-3 namespace resolution at the shared Loop/export input boundary."""
import copy
import json

import pytest

from setup.vast_gpu_benchmark.prepare import select_shards


def market(coin='XYZ-BABA', symbol='XYZ-BABA/USDC:USDC', dex='xyz'):
    """Build public mapping metadata, including the numeric Hyperliquid market ID."""
    return {'coin': coin, 'base': coin, 'symbol': '110001', 'ccxt_symbol': symbol,
            'quote': 'USDC', 'swap': True, 'linear': True, 'is_hip3': True, 'dex': dex}


@pytest.fixture
def inputs(tmp_path):
    """Create mapped local candles without touching any runtime or exchange."""
    rows = [market(), market('PARA-BABA', 'PARA-BABA/USDC:USDC', 'para'),
            {'coin': 'BABA', 'ccxt_symbol': 'BABA/USDC:USDC',
             'quote': 'USDC', 'swap': True, 'linear': True}]
    mapping = tmp_path / 'mappings/hyperliquid/mapping.json'
    mapping.parent.mkdir(parents=True)
    source = tmp_path / 'market/hyperliquid/1m/XYZ-BABA_USDC:USDC/2024-01-01.npz'
    source.parent.mkdir(parents=True)
    source.write_bytes(b'isolated shard selection fixture')
    config = {'backtest': {'exchanges': ['hyperliquid'], 'start_date': '2024-01-01',
                          'end_date': '2024-01-01'},
              'live': {'approved_coins': {'long': ['xyz:BABA'], 'short': []}},
              'warmup_minutes': 0}

    def select(values=None, identifier='xyz:BABA'):
        """Keep the submitted native identifier unchanged through real shard selection."""
        mapping.write_text(json.dumps(rows if values is None else values))
        config['live']['approved_coins']['long'] = [identifier]
        before = copy.deepcopy(config)
        try:
            return select_shards(config, tmp_path / 'market', tmp_path / 'mappings',
                                 warmup_minutes=[0], require_btc_reference=False)
        finally:
            assert config == before

    return rows, source, select


@pytest.mark.parametrize('identifier', ['xyz:BABA', 'XYZ:BABA', 'XYZ-BABA'])
def test_native_alias_keeps_the_explicit_dex_namespace(inputs, identifier):
    """A plain BABA or another DEX cannot shadow the requested XYZ perpetual."""
    _rows, source, select = inputs
    result = select(identifier=identifier)
    assert len(result) == 1 and result[0][0] == source.resolve()
    assert result[0][1].as_posix() == 'hyperliquid/1m/XYZ-BABA_USDC:USDC/2024-01-01.npz'


def test_additional_dex_requires_explicit_consistent_mapping(inputs):
    """Additional namespaces use the shared mapping-confirmed HIP-3 normalizer."""
    _rows, source, select = inputs
    target = source.parent.parent / 'NEWDEX-BABA_USDC:USDC' / source.name
    target.parent.mkdir()
    target.write_bytes(source.read_bytes())
    row = market('NEWDEX-BABA', 'NEWDEX-BABA/USDC:USDC', 'newdex')
    assert select([row], 'newdex:BABA')[0][0] == target.resolve()


@pytest.mark.parametrize('kind', ['missing', 'duplicate', 'spot', 'other_quote'])
def test_missing_or_ambiguous_mapping_is_actionable_and_never_guessed(inputs, kind):
    """Existing candle files cannot replace missing or genuinely ambiguous market metadata."""
    rows, _source, select = inputs
    row = copy.deepcopy(rows[0])
    values = [rows[1], rows[2]]
    if kind == 'duplicate':
        values += [row, copy.deepcopy(row)]
    elif kind == 'spot':
        row['swap'] = False
        values.append(row)
    elif kind == 'other_quote':
        row['quote'] = 'USDT'
        values.append(row)
    with pytest.raises(ValueError) as error:
        select(values)
    from backend.loops.pb8_loop_fingerprint import planning_failure
    failure = planning_failure(error.value, 'shard_selection')
    assert failure.diagnostic['issue'] == 'market_unresolved'
    assert 'hyperliquid' in str(failure) and 'xyz:BABA' in str(failure)
    detail = failure.diagnostic['markets'][0]
    assert detail['exchange'] == 'hyperliquid'
    assert detail['requested'] == 'xyz:BABA' and detail['normalized'] == 'XYZ-BABA'
    assert detail['candidate_count'] == (0 if kind == 'missing' else 2 if kind == 'duplicate' else 1)


def test_conflicting_namespace_metadata_is_rejected(inputs):
    """Do not silently prefer a row whose requested coin contradicts its actual symbol."""
    rows, _source, select = inputs
    row = copy.deepcopy(rows[0])
    row['ccxt_symbol'] = 'PARA-BABA/USDC:USDC'
    with pytest.raises(ValueError):
        select([row])


def test_error_context_is_bounded_public_metadata(inputs):
    """Unrelated values and malicious symbol text never enter the guard message or log metadata."""
    rows, _source, select = inputs
    row = copy.deepcopy(rows[0])
    row.update(ccxt_symbol='secret\nhttps://private.example/token', api_key='unrelated-secret')
    with pytest.raises(ValueError) as error:
        select([row])
    from backend.loops.pb8_loop_fingerprint import planning_failure
    failure = planning_failure(error.value, 'shard_selection')
    text = str(failure) + json.dumps(failure.diagnostic)
    assert 'secret' not in text and 'private.example' not in text and 'api_key' not in text
    assert failure.diagnostic['markets'][0]['candidates'][0]['symbol'] == '<invalid>'


def test_large_ambiguous_mapping_keeps_bounded_candidates(inputs):
    """A corrupt duplicate population cannot turn the diagnostic into a mapping dump."""
    rows, _source, select = inputs
    with pytest.raises(ValueError) as error:
        select([copy.deepcopy(rows[0]) for _ in range(50)])
    from backend.loops.pb8_loop_fingerprint import planning_failure
    failure = planning_failure(error.value, 'shard_selection')
    detail = failure.diagnostic['markets'][0]
    assert detail['candidate_count'] == 50 and len(detail['candidates']) == 8
    assert len(str(failure)) < 4000
