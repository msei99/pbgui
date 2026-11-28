"""Verify the declared Python-only worker overlay and real native CPU replay."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import subprocess


def verify():
    """Reject hidden changes, stale imports or Rust drift before an image publishes."""
    root = Path('/opt/passivbot')
    manifest = json.loads(Path('/opt/pb8-worker-provenance.json').read_text())
    assert subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip() == manifest['base_revision']
    assert Path('/opt/pb8-revision').read_text().strip() == manifest['base_revision']
    changed = subprocess.check_output(['git', 'diff', '--name-only'], cwd=root, text=True).splitlines()
    assert set(changed) == set(manifest['source_sha256'])
    assert all(name.startswith('src/') and name.endswith('.py') for name in changed)
    assert manifest['rust_unchanged'] is True
    for name, digest in manifest['source_sha256'].items():
        assert hashlib.sha256((root/name).read_bytes()).hexdigest() == digest
    import config.bot_inheritance as inheritance
    import optimization.callback as callback
    assert Path(inheritance.__file__).resolve() == root/'src/config/bot_inheritance.py'
    assert Path(callback.__file__).resolve() == root/'src/optimization/callback.py'
    assert callable(callback._compact_record_plan)
    import passivbot_rust
    from rust_utils import source_fingerprint, verify_loaded_runtime_extension
    proof = verify_loaded_runtime_extension(fingerprint=source_fingerprint(root/'passivbot-rust'))
    assert proof['runtime_compiled_source_stamp'] == proof['expected_source_fingerprint']
    from tools.gpu_parity import build_parser, fixture_inputs, DEFAULT_METRICS
    from backtest import build_backtest_payload, execute_backtest
    for strategy in ('ema_anchor', 'trailing_martingale'):
        args = build_parser().parse_args(['--fixture', strategy, '--sides', 'both', '--coins', '2', '--bars', '512'])
        config, candles, markets, btc, timestamps = fixture_inputs(args)
        payload = build_backtest_payload(candles, markets, deepcopy(config), 'binance', btc, timestamps,
                                         metrics_only=True, metric_requests=list(DEFAULT_METRICS))
        _, _, analysis = execute_backtest(payload, config)
        json.dumps(analysis, allow_nan=False)
    print('Verified native preparation overlay, official Rust identity and both synthetic strategy replays')


if __name__ == '__main__':
    verify()
