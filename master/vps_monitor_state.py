"""Stateless field deltas for the private VPS monitor RPC, with full-state recovery."""

import hashlib
import json
import re

SERVICE = "VPSMonitor"
_TRANSPORT_FIELDS = {"revision", "state_hashes", "state_delta", "base_state_hash"}
_ALWAYS_FIELDS = {"boot_id", "capabilities", "code_serial"}
_LABEL = re.compile(r"(?:state|store)\.[a-z][a-z0-9_]{0,63}\Z")


def _digest(value):
    """Use the same canonical JSON representation at both ends of the local RPC."""
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    return hashlib.sha256(data).hexdigest()


def _sections(state):
    """Partition a snapshot at fixed field boundaries; timestamps remain live headers."""
    result = {"state." + key: value for key, value in state.items()
              if key not in _TRANSPORT_FIELDS and key != "store"}
    store = state.get("store")
    if not isinstance(store, dict):
        raise ValueError("Monitor snapshot store must be an object")
    result.update({"store." + key: value for key, value in store.items() if key != "timestamp"})
    return result


def _checked_hashes(value):
    """Bound conditional state supplied by clients and metadata supplied by the daemon."""
    if (not isinstance(value, dict) or not 1 <= len(value) <= 128
            or any(not isinstance(key, str) or not _LABEL.fullmatch(key)
                   or not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)
                   for key, digest in value.items())):
        raise ValueError("Invalid monitor state hashes")
    return dict(value)


def snapshot_hashes(state):
    """Hash individual current fields once instead of serializing a second full snapshot."""
    return {key: _digest(value) for key, value in _sections(state).items()}


def hashes_digest(hashes):
    """Bind a delta to the exact base advertised by its one serialized client poll."""
    return _digest(hashes)


def state_response(snapshot, params):
    """Return changed fields for a matching base, otherwise a self-contained full snapshot."""
    hashes = snapshot["state_hashes"]
    if not params or "state_hashes" not in params:
        return snapshot
    known = _checked_hashes(params["state_hashes"])
    if params.get("boot_id") != snapshot["boot_id"] or set(known) != set(hashes):
        return snapshot
    result = {key: value for key, value in snapshot.items()
              if key in _TRANSPORT_FIELDS or key in _ALWAYS_FIELDS}
    result.update(state_delta=True, base_state_hash=hashes_digest(known))
    result["store"] = {"timestamp": snapshot["store"].get("timestamp")}
    for label, value in _sections(snapshot).items():
        scope, key = label.split(".", 1)
        # Reapply small UI settings even if an optimistic local edit failed.
        if hashes[label] != known[label] or (scope == "store" and key == "ui_settings"):
            (result["store"] if scope == "store" else result)[key] = value
    return result


def validate_state_response(state, *, boot_id="", known=None):
    """Validate all changed fields before publishing anything; legacy full snapshots remain valid."""
    if not isinstance(state, dict):
        raise ValueError("Monitor state must be an object")
    if "state_hashes" not in state:
        if state.get("state_delta"):
            raise ValueError("Monitor delta has no hashes")
        return {}, False
    hashes = _checked_hashes(state["state_hashes"])
    if (not _ALWAYS_FIELDS <= state.keys() or not isinstance(state.get("boot_id"), str)
            or not state["boot_id"] or type(state.get("revision")) is not int or state["revision"] < 0):
        raise ValueError("Invalid monitor state header")
    delta = state.get("state_delta")
    if type(delta) is not bool:
        raise ValueError("Invalid monitor state mode")
    sections = _sections(state)
    if delta:
        if (not known or state.get("boot_id") != boot_id or set(known) != set(hashes)
                or state.get("base_state_hash") != hashes_digest(known)):
            raise ValueError("Monitor delta base mismatch")
        required = {key for key, value in hashes.items() if value != known[key]}
        if not required <= sections.keys():
            raise ValueError("Monitor delta omits changed fields")
    elif sections.keys() != hashes.keys():
        raise ValueError("Incomplete full monitor state")
    if any(key not in hashes or _digest(value) != hashes[key] for key, value in sections.items()):
        raise ValueError("Monitor state field hash mismatch")
    return hashes, delta
