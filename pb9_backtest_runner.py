"""Stable command path for detached processes across upgrades and rollbacks."""

if __name__ == "__main__":
    import runpy
    import sys
    from pathlib import Path

    # Isolated Python (-I) omits the script directory.
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    runpy.run_module("backend.pb9.pb9_backtest_runner", run_name="__main__")
