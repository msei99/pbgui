"""Compatibility exports for SSH probes sent by pre-2.19 masters."""

from backend.credentials.credential_store import CredentialStore

__all__ = ['CredentialStore']
