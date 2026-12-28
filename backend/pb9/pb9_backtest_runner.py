"""PB9 entry point for the shared independent backtest runner."""
from pathlib import Path
import sys
import os

SERVICE = "BacktestsV9"

# -I excludes the script directory. Select only this trusted PBGui checkout.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from backend.pb8.pb8_backtest_runner import configure_loop_output, main

if __name__ == "__main__":
    os.umask(0o077)
    configure_loop_output()
    from backend.core import logging_helpers
    logging_helpers.LOG_ROOT = Path(sys.argv[2]).parent.parent / "logs"
    raise SystemExit(main(runtime="v9"))
