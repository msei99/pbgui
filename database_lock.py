"""Compatibility exports for SSH probes sent by pre-2.19 masters."""

from backend.database.database_lock import acquire_database_lock, recovery_record

__all__ = ['acquire_database_lock', 'recovery_record']
