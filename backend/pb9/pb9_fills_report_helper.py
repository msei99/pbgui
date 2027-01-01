"""Isolated PB9 process that renders one saved result through the native report tool."""
import os
from pathlib import Path
import sys


def main() -> int:
    """Run only the native offline report CLI from the selected PB9 source."""
    pb9_dir, result, output, *window = sys.argv[1:]
    os.umask(0o077)
    try:
        os.nice(10)
    except OSError:
        pass  # Lower priority is optional.
    sys.path.insert(0, str(Path(pb9_dir).resolve() / 'src'))
    from tools.backtest_report import main as render
    arguments = [result, '--plots', 'fills', '--output-dir', output]
    if window:
        start, end = window
        arguments += ['--fills-start', start, '--fills-end', end]
    return render(arguments)


if __name__ == '__main__':
    raise SystemExit(main())
