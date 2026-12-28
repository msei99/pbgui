"""Isolated native preparation races never replay completed reports or bypass guards."""
import asyncio
from types import SimpleNamespace

import pytest

from backend.pb9 import pb9_backtest_retry as retry


class SourceChanged(RuntimeError):
    """Represent the native typed preparation-only conflict."""


@pytest.fixture
def waits(monkeypatch):
    """Keep tests immediate and record bounded waits without touching real data."""
    recorded = []

    async def sleep(delay):
        recorded.append(delay)

    monkeypatch.setattr(retry.asyncio, 'sleep', sleep)
    monkeypatch.setattr(retry, '_log', lambda *args, **kwargs: None)
    return recorded


def test_conflict_rebuilds_clean_input_without_repeating_completed_scenarios(waits, capsys):
    """Only the failed preparation retries; successful native mutations still reach the caller."""
    calls = []
    completed = []
    config = {'backtest': {'coins': ['HYPE']}}

    async def prepare(working, exchange, *, allow_internal_nan_gaps):
        assert working == {'backtest': {'coins': ['HYPE']}}
        assert exchange == 'combined' and allow_internal_nan_gaps is True
        calls.append(exchange)
        working['backtest']['cache_dir'] = 'verified' if len(calls) == 3 else 'discard'
        if len(calls) < 3:
            raise SourceChanged('source was replaced')
        return ('verified dataset',)

    async def main():
        completed.append('previous scenario')
        result = await module.prepare_hlcvs_mss(config, 'combined', allow_internal_nan_gaps=True)
        assert result == ('verified dataset',)
        completed.append('current scenario')
        return 0

    module = SimpleNamespace(main=main, prepare_hlcvs_mss=prepare, ExternalSourceChangedError=SourceChanged)
    assert asyncio.run(retry.run_backtest(module)) == 0
    assert waits == [1, 2] and len(calls) == 3
    assert completed == ['previous scenario', 'current scenario']
    assert config['backtest']['cache_dir'] == 'verified'
    assert module.prepare_hlcvs_mss is prepare
    assert 'retry 2/3' in capsys.readouterr().err


def test_persistent_conflict_stops_after_three_retries_and_restores_function(waits):
    """Constant writes stay a visible failure; failed mutations cannot pollute the input."""
    config = {'backtest': {'coins': ['HYPE']}}
    attempts = []

    async def prepare(working, exchange):
        attempts.append(1)
        working['backtest']['coins'].append('must not survive')
        raise SourceChanged('still changing')

    async def main():
        return await module.prepare_hlcvs_mss(config, 'combined')

    module = SimpleNamespace(main=main, prepare_hlcvs_mss=prepare, ExternalSourceChangedError=SourceChanged)
    with pytest.raises(SourceChanged, match='still changing'):
        asyncio.run(retry.run_backtest(module))
    assert waits == [1, 2, 4] and len(attempts) == 4
    assert config == {'backtest': {'coins': ['HYPE']}}
    assert module.prepare_hlcvs_mss is prepare


@pytest.mark.parametrize('error', [ValueError('invalid config'), MemoryError('allocation failed'),
                                  RuntimeError('External OHLCV source changed during preparation; retry'),
                                  asyncio.CancelledError()])
def test_other_failures_and_cancellation_never_retry(waits, error):
    """Error text never substitutes for the native type and cancellation is immediate."""
    calls = []

    async def prepare(config, exchange):
        calls.append(1)
        raise error

    async def main():
        return await module.prepare_hlcvs_mss({}, 'combined')

    module = SimpleNamespace(main=main, prepare_hlcvs_mss=prepare, ExternalSourceChangedError=SourceChanged)
    with pytest.raises(type(error)):
        asyncio.run(retry.run_backtest(module))
    assert calls == [1] and waits == []
    assert module.prepare_hlcvs_mss is prepare


def test_cancellation_during_backoff_restores_native_entry_point(monkeypatch, waits):
    """A stop during the wait cannot start a fresh preparation or leave the wrapper installed."""
    calls = []

    async def prepare(config, exchange):
        calls.append(1)
        raise SourceChanged('changing')

    async def sleep(delay):
        raise asyncio.CancelledError()

    async def main():
        return await module.prepare_hlcvs_mss({}, 'combined')

    monkeypatch.setattr(retry.asyncio, 'sleep', sleep)
    module = SimpleNamespace(main=main, prepare_hlcvs_mss=prepare, ExternalSourceChangedError=SourceChanged)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(retry.run_backtest(module))
    assert calls == [1] and module.prepare_hlcvs_mss is prepare


def test_old_native_runtime_without_conflict_contract_remains_compatible(waits):
    """Older recommended or custom versions can still execute without this optional adapter."""
    async def main():
        return 7

    assert asyncio.run(retry.run_backtest(SimpleNamespace(main=main))) == 7
    assert waits == []
