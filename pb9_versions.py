"""Compatibility with SSH probes and isolated version queries from pre-2.19 masters."""

if __name__ == "__main__":
    import sys
    from pathlib import Path

    # The previous API starts this script with -I, without the checkout on sys.path.
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from backend.pb9.pb9_versions import main

    main()
else:
    from backend.pb9.pb9_versions import stored_selection

    __all__ = ["stored_selection"]
