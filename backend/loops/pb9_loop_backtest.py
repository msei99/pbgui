"""Adapt native PB9 backtest ownership to the shared Loop backend interface."""
from __future__ import annotations

import copy
import math
from pathlib import Path
from types import SimpleNamespace

SERVICE = 'PB9Loop'


def _requests_hip3_candles(value):
    """Recognize explicit HIP-3 selectors, including dotted native scenario overrides."""
    from backend.services.PBCoinData import get_hyperliquid_hip3_alias
    if isinstance(value, dict):
        for key, child in value.items():
            if (str(key).rsplit('.', 1)[-1] in {'approved_coins', 'always_include', 'coins'}
                    and isinstance(child, list)
                    and any(isinstance(coin, str) and get_hyperliquid_hip3_alias(coin, []) for coin in child)):
                return True
            if _requests_hip3_candles(child):
                return True
    elif isinstance(value, list):
        return any(_requests_hip3_candles(child) for child in value)
    return False


class NativeBacktestLoopAPI:
    """Use the actual PB9 queue, process proofs and canonical config gateway."""

    @staticmethod
    def module():
        """Import lazily so the API owns background startup and shutdown."""
        from api import backtest_v9
        return backtest_v9

    def _queue_lock(self):
        return self.module()._storage_lock()

    def _queue_file(self, identifier):
        return self.module()._job_path(identifier)

    def _snapshot_file(self, identifier):
        return self.module()._job_path(identifier, '.config.json')

    def _read_json(self, path):
        return self.module()._read(path)

    def atomic_write_json(self, path, value):
        return self.module()._write(path, value)

    def _load_queue(self):
        return self.module()._queue()

    def add_to_queue(self, body, session=None):
        from backend.pb9.pb9_config import PB9CancelSignal
        module = self.module()
        config = body.get('config')
        if not isinstance(config, dict):
            raise ValueError('PB9 Loop backtest requires a native config')
        backtest = config.get('backtest')
        if (isinstance(backtest, dict) and not backtest.get('ohlcv_source_dir')
                and not backtest.get('hlcvs_data_dir')
                and _requests_hip3_candles([config.get('bot'), backtest])):
            # PB9's implicit v2 cache reader declines xyz: markets. Use the
            # same explicit managed source as the editor and Loop fingerprint,
            # solely in this private queue input; retain authored data policies.
            config = copy.deepcopy(config)
            config['backtest']['ohlcv_source_dir'] = module._pbgui_data_path()
            body = {**body, 'config': config}
        if body.get('queue_by_operation'):
            return module._enqueue_loop(body, PB9CancelSignal(), body['loop_identity'])
        return module._enqueue(body, PB9CancelSignal(), loop_identity=body.get('loop_identity'))

    def _queue_status(self, record):
        status, process = self.module()._job_status(record['filename'])
        return status, (process or {}).get('pid')

    def _read_runner_state(self, identifier):
        module = self.module()
        path = module._job_path(identifier, '.state.json')
        return module._read(path) if path.is_file() else {}

    def _terminate_verified(self, identifier):
        return self.module()._stop(identifier)

    def _log_dir(self):
        """Use the native managed backtest log directory."""
        return Path(self.module().PBGDIR) / 'data' / 'logs' / 'backtests_v9'

    def _result_analysis_paths(self, name):
        module = self.module()
        root = module._safe(module._root('results'), module._name(name))
        paths = sorted(root.glob('**/analysis.json'))
        for path in paths:
            path.resolve().relative_to(root.resolve())
            if any(parent.is_symlink() for parent in (path, *path.parents) if parent != root.parent):
                raise ValueError('Native Loop result path must not contain symlinks')
        return [path for path in paths if path.is_file()]

    def observer_metrics(self, paths):
        """Read user-only gain through the existing native Backtest projection/cache."""
        from backend.backtest.backtest_result_index import load_indexed_results
        items = load_indexed_results('v9', paths, self.module()._summaries)
        gains = [item.get('gain') for item in items]
        if not paths or len(items) != len(paths) or any(
                type(value) not in (int, float) or not math.isfinite(value) for value in gains):
            return {'gain': None}
        gain = sum(value / len(gains) for value in gains)
        return {'gain': gain if math.isfinite(gain) else None}

    def _launch(self, identifier, loop_id=None, **_kwargs):
        from backend.loops.pb8_loop_store import authorize_native_job
        module = self.module()
        record = module._read(module._job_path(identifier))
        authorize_native_job(Path(module.PBGDIR), record, loop_id)
        from backend.pb9.pb9_config import PB9CancelSignal
        return module._start(identifier, PB9CancelSignal(), loop_id=loop_id)

    @property
    def _worker(self):
        """Keep launch and stop behind exact Loop authorization and native process checks."""
        return SimpleNamespace(launch=self._launch)
