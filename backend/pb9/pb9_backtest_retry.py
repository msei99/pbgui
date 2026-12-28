"""Recover transient native candle-preparation conflicts inside one detached job."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from functools import wraps
import sys

from backend.core.logging_helpers import human_log as _log

SERVICE = 'BacktestsV9'
RETRY_DELAYS = (1, 2, 4)


async def run_backtest(backtest_module):
    """Retry only native preparation; preserve reports, cancellation and final failure."""
    prepare = getattr(backtest_module, 'prepare_hlcvs_mss', None)
    conflict = getattr(backtest_module, 'ExternalSourceChangedError', None)
    if not callable(prepare) or not isinstance(conflict, type) or not issubclass(conflict, Exception):
        # Older native runtimes without this typed contract retain their behavior.
        return await backtest_module.main()

    @wraps(prepare)
    async def stable_prepare(config, *args, **kwargs):
        """Discard failed preparation mutations and commit only a verified result."""
        original = deepcopy(config)
        for attempt in range(len(RETRY_DELAYS) + 1):
            working = deepcopy(original)
            try:
                from backend.pb9.pb9_candle_snapshot import prepared_source
                exchange = args[0] if args else kwargs.get('exchange')
                with prepared_source(backtest_module, working, exchange):
                    result = await prepare(working, *args, **kwargs)
            except conflict:
                if attempt == len(RETRY_DELAYS):
                    raise
                delay = RETRY_DELAYS[attempt]
                message = (f'OHLCV data changed during preparation; retry '
                           f'{attempt + 1}/{len(RETRY_DELAYS)} in {delay}s. '
                           'Completed backtests are preserved.')
                _log(SERVICE, message, level='WARNING')
                sys.stderr.write(f'[{SERVICE}] [WARNING] {message}\n')
                sys.stderr.flush()
                await asyncio.sleep(delay)
                continue
            config.clear()
            config.update(working)
            return result

    # This module lives only in the detached runner process. Suite loaders import
    # this entry point too; the native checker and its resource cleanup stay intact.
    backtest_module.prepare_hlcvs_mss = stable_prepare
    try:
        return await backtest_module.main()
    finally:
        backtest_module.prepare_hlcvs_mss = prepare
