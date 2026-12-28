"""Compatibility exports for SSH probes sent by pre-2.19 masters."""

from backend.database.db_maintenance import OnlineCleanup, check_remote_capability, remote_main, probe, request_cancel, clear_cancel

__all__ = ['OnlineCleanup', 'check_remote_capability', 'remote_main', 'probe', 'request_cancel', 'clear_cancel']

if __name__ == "__main__":
    from backend.database.db_maintenance import main

    raise SystemExit(main())
