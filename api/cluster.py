"""FastAPI router for read-only Cluster Sync status."""

from __future__ import annotations

import asyncio
import base64
import binascii
import getpass
import hashlib
import ipaddress
import json
import os
import platform
import shlex
import socket
import subprocess
import time
import uuid
from collections.abc import Callable
from contextvars import ContextVar
from functools import wraps
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Any, Literal

import asyncssh
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, ConfigDict, Field

from api.auth import SessionToken, require_auth
from api.vps import get_monitor, get_monitor_state_snapshot
from backend.core import pbgui_purefunc
from backend.cluster.cluster_credential_publisher import ClusterCredentialPublisher, CredentialPublicationError
from backend.cluster.cluster_credentials import ensure_node_key_material
from backend.cluster.cluster_sync_command import _materialize_credentials, _materialize_v7_configs
from backend.credentials.credential_store import CredentialStore, credential_mutation_lock
from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log
from master.async_pool import known_hosts_files, remote_shell_path
from master.cluster_state import (
    validate_cluster_ssh_target,
    validate_vps_ssh_update,
    append_node_placeholder,
    append_operation,
    build_config_manifest,
    ClusterStateError,
    ClusterPaths,
    cluster_node_was_removed,
    compute_config_manifest_hash,
    credential_lifecycle_status,
    create_join_authorization,
    default_cluster_root,
    ensure_local_identity,
    generate_node_id,
    load_operations,
    normalize_node_sync_mode,
    PB8_OPERATION_CAPABILITY,
    read_local_identity,
    read_materialized_state,
    rebuild_materialized_state,
    stage_membership_operations,
    validate_operation,
    V2_CREDENTIAL_OPS,
    write_operation,
)
from master.cluster_ssh_keys import (
    ensure_cluster_ssh_key,
    ensure_local_cluster_ssh_material,
    install_authorized_cluster_key,
    public_key_fingerprint,
    remove_authorized_cluster_key,
)
from master.cluster_sync_worker import SshClusterPeerClient
from master.cluster_checkpoint import (
    ClusterCheckpointError,
    active_checkpoint_bundle,
    build_shadow_checkpoint,
    checkpoint_status,
    install_rebootstrap_checkpoint,
    read_blob_gc_report,
    read_retention_report,
    retention_cleanup_status,
    retention_policy,
    retention_preview,
    set_retention_policy,
    verify_checkpoint_commit_proof,
)
from backend.pb7.pb7_config import load_pb7_config
from backend.pb8.pb8_config import load_pb8_config
from backend.core.pbgui_purefunc import PBGDIR
from backend.core.operation_store import DurableOperationStore

SERVICE = "Cluster"

router = APIRouter()

_REMOTE_PUSH_JOBS: dict[str, dict[str, Any]] = {}
_SELF_JOIN_JOBS: dict[str, dict[str, Any]] = {}
_REPAIR_ALL_SSH_JOBS: dict[str, dict[str, Any]] = {}
_BACKGROUND_JOBS: dict[asyncio.Task, tuple[str, str]] = {}
_LOCAL_IO_WORKERS: dict[asyncio.Task, str] = {}
_LOCAL_IO_OWNER: ContextVar[str] = ContextVar("cluster_local_io_owner", default="")
_CREDENTIAL_REMOTE_OPERATION_LOCK = asyncio.Lock()
_VPS_ONBOARD_LOCK = asyncio.Lock()
_REMOTE_PUSH_JOB_TTL_SECONDS = 3600
_REMOTE_PUSH_ACTIVE_STATES = frozenset({"queued", "running"})
_SELF_JOIN_ACTIVE_STATES = frozenset({"queued", "running"})
_REPAIR_ALL_SSH_ACTIVE_STATES = frozenset({"queued", "running"})
_CONFIG_BLOB_BATCH_TARGET_BYTES = 12 * 1024 * 1024
_OPERATION_BATCH_SIZE = 20
_OPERATION_BATCH_TIMEOUT_SECONDS = 90
_EDITABLE_NODE_SYNC_MODES = frozenset({"disabled", "outbound_only", "reachable"})


class ClusterRetentionSettingsIn(BaseModel):
    """Validated cluster-wide retention policy update."""

    model_config = ConfigDict(extra="forbid")

    mode: str
    history_days: int = Field(ge=1, le=3650)
    expected_generation: int = Field(ge=0)


class PB8InstanceActionIn(BaseModel):
    """Validated PB8 desired-state action from the Cluster operator UI."""

    model_config = ConfigDict(extra="forbid")

    action: Literal["start", "stop", "move", "delete"]
    expected_generation: int = Field(ge=0)
    target_node_id: str | None = None


class _SelfJoinPasswordSSHRunner:
    """Short-lived SSH runner for self-join password authentication."""

    def __init__(self, *, hostname: str, ssh_host: str, ssh_user: str, ssh_port: int, ssh_password: str) -> None:
        self.hostname = str(hostname or "")
        self.ssh_host = str(ssh_host or self.hostname or "")
        self.ssh_user = str(ssh_user or "")
        self.ssh_port = int(ssh_port or 22)
        self._ssh_password = str(ssh_password or "")
        self._conn: asyncssh.SSHClientConnection | None = None

    def _is_alive(self) -> bool:
        if self._conn is None:
            return False
        transport = getattr(self._conn, "_transport", None)
        return bool(transport is not None and not transport.is_closing())

    async def _connect(self) -> asyncssh.SSHClientConnection:
        if self._is_alive() and self._conn is not None:
            return self._conn
        if not self.ssh_host:
            raise ConnectionError("SSH host is required for self-join password login.")
        if not self.ssh_user:
            raise ConnectionError("SSH user is required for self-join password login.")
        try:
            self._conn = await asyncio.wait_for(
                asyncssh.connect(
                    host=self.ssh_host,
                    port=self.ssh_port,
                    username=self.ssh_user,
                    password=self._ssh_password,
                    known_hosts=known_hosts_files(),
                    keepalive_interval=10,
                ),
                timeout=10,
            )
        except asyncssh.PermissionDenied as exc:
            raise ConnectionError("SSH authentication failed for upstream master.") from exc
        except asyncio.TimeoutError as exc:
            raise ConnectionError("SSH connection to upstream master timed out.") from exc
        except Exception as exc:
            raise ConnectionError(f"SSH connection to upstream master failed: {exc}") from exc
        return self._conn

    async def run(self, hostname: str, command: str, timeout: int | None = 30, check: bool = False) -> Any:
        del hostname
        conn = await self._connect()
        try:
            task = conn.run(command, check=check)
            return await asyncio.wait_for(task, timeout=timeout) if timeout is not None else await task
        except asyncssh.ProcessError:
            raise
        except asyncio.TimeoutError as exc:
            raise TimeoutError("SSH command on upstream master timed out.") from exc

    async def start_process(self, hostname: str, command: str) -> Any:
        del hostname
        conn = await self._connect()
        return await conn.create_process(command)

    async def close(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is None:
            return
        conn.close()
        wait_closed = getattr(conn, "wait_closed", None)
        if callable(wait_closed):
            try:
                await wait_closed()
            except Exception:
                pass


def _cluster_root() -> Path:
    """Return the local cluster state root for this PBGui install."""

    return default_cluster_root(Path(PBGDIR))


def _credential_operation_store() -> DurableOperationStore:
    """Return the durable idempotency journal for Cluster credential mutations."""

    return DurableOperationStore(Path(PBGDIR) / "data" / "credentials")


def _begin_credential_operation(
    operation_id: str,
    action: str,
    target: str = "",
) -> tuple[DurableOperationStore, dict[str, Any] | None]:
    """Start one Cluster mutation or return its exact completed response."""

    operations = _credential_operation_store()
    record = operations.begin(operation_id, action, target)
    if record.get("status") == "complete" and isinstance(record.get("result"), dict):
        return operations, dict(record["result"])
    return operations, None


def _request_pbcluster_sync(root: Path | None = None) -> None:
    """Best-effort notification for PBCluster to run an immediate sync pass."""

    try:
        cluster_root = Path(root) if root else _cluster_root()
        cluster_root.mkdir(parents=True, exist_ok=True)
        (cluster_root / "sync_request").touch()
    except OSError:
        pass


def _revoke_local_cluster_ssh_key(node: dict[str, Any]) -> dict[str, Any]:
    """Remove this peer's exact local forced-command authorization, if known."""

    node_id = str(node.get("node_id") or "")
    public_key = str(node.get("cluster_ssh_public_key") or "").strip()
    if not public_key:
        return {"ok": True, "changed": False, "source_node_id": node_id}
    try:
        return remove_authorized_cluster_key(
            pbgdir=Path(PBGDIR),
            source_node_id=node_id,
            source_public_key=public_key,
        )
    except Exception as exc:
        _log(
            SERVICE,
            f"Failed to revoke local Cluster SSH key for {node_id}: {exc}",
            level="ERROR",
            meta={"operation": "revoke_cluster_ssh_key", "node_id": node_id},
        )
        raise HTTPException(status_code=500, detail="Failed to revoke local Cluster SSH authorization") from exc


def _load_sync_status_summary(root: Path) -> dict[str, Any]:
    """Return the latest PBCluster sync status without failing the status page."""

    path = root / "sync_status.json"
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError, UnicodeDecodeError) as exc:
        return {
            "ok": False,
            "status": "unavailable",
            "reason": f"Failed to read sync_status.json: {exc}",
            "peers": [],
        }
    if not isinstance(payload, dict):
        return {
            "ok": False,
            "status": "unavailable",
            "reason": "sync_status.json is not an object",
            "peers": [],
        }

    def as_int(value: Any) -> int:
        try:
            return int(value or 0)
        except (TypeError, ValueError):
            return 0

    peers = []
    for item in payload.get("peers") if isinstance(payload.get("peers"), list) else []:
        if not isinstance(item, dict):
            continue
        peers.append({
            "node_id": str(item.get("node_id") or ""),
            "pbname": str(item.get("pbname") or ""),
            "ok": bool(item.get("ok", False)),
            "status": str(item.get("status") or ""),
            "reason": str(item.get("reason") or ""),
            "remote_node_id": str(item.get("remote_node_id") or ""),
            "pb8_capability": item.get("pb8_capability") if isinstance(item.get("pb8_capability"), bool) else None,
            "last_seen": as_int(item.get("last_seen")),
            "next_retry": as_int(item.get("next_retry")),
            "retry_delay": as_int(item.get("retry_delay")),
        })

    history_source = payload.get("history_retention")
    history = history_source if isinstance(history_source, dict) else {}
    policy_source = history.get("policy")
    policy = policy_source if isinstance(policy_source, dict) else {}
    policy_mode = str(policy.get("mode") or "")

    def cleanup_summary(value: Any) -> dict[str, Any]:
        source = value if isinstance(value, dict) else {}
        raw_blockers = [str(item)[:200] for item in source.get("blockers") or []][:20]
        blockers = [
            item for item in raw_blockers
            if item not in {"activation_delay", "blob_gc_stability_window"}
        ]
        cleanup_status = str(source.get("status") or "")
        if cleanup_status == "blocked" and raw_blockers and not blockers:
            cleanup_status = "pending"
        return {
            "status": cleanup_status,
            "mode": str(source.get("mode") or ""),
            "evaluated_at": as_int(source.get("evaluated_at")),
            "checkpoint_id": str(source.get("checkpoint_id") or ""),
            "eligible_operations": as_int(source.get("eligible_operations")),
            "eligible_bytes": as_int(source.get("eligible_bytes")),
            "deleted_operations": as_int(source.get("deleted_operations")),
            "deleted_bytes": as_int(source.get("deleted_bytes")),
            "retained_operations": as_int(source.get("retained_operations")),
            "retained_bytes": as_int(source.get("retained_bytes")),
            "eligible_blobs": as_int(source.get("eligible_blobs")),
            "deleted_blobs": as_int(source.get("deleted_blobs")),
            "reachable_blobs": as_int(source.get("reachable_blobs")),
            "reachable_digest": str(source.get("reachable_digest") or ""),
            "blockers": blockers,
            "dry_run": bool(source.get("dry_run", True)),
        }

    oplog_source = history.get("oplog") if isinstance(history.get("oplog"), dict) else None
    blob_source = history.get("blobs") if isinstance(history.get("blobs"), dict) else None
    try:
        persisted_oplog = read_retention_report(root)
        if (
            isinstance(persisted_oplog, dict)
            and (not policy_mode or str(persisted_oplog.get("mode") or "") == policy_mode)
            and as_int(persisted_oplog.get("evaluated_at")) >= as_int((oplog_source or {}).get("evaluated_at"))
        ):
            oplog_source = persisted_oplog
        persisted_blobs = read_blob_gc_report(root)
        if (
            isinstance(persisted_blobs, dict)
            and policy_mode != "report_only"
            and as_int(persisted_blobs.get("evaluated_at")) >= as_int((blob_source or {}).get("evaluated_at"))
        ):
            blob_source = persisted_blobs
    except (ClusterCheckpointError, OSError, ValueError):
        pass

    checkpoint_source = history.get("checkpoint")
    history_checkpoint = checkpoint_source if isinstance(checkpoint_source, dict) else {}
    commit_source = history.get("checkpoint_commit")
    checkpoint_commit = commit_source if isinstance(commit_source, dict) else {}
    if not as_int(checkpoint_commit.get("acknowledgements")) and history_checkpoint.get("active") is True:
        try:
            active_bundle = active_checkpoint_bundle(root) or {}
            active_proof = active_bundle.get("commit_proof") or {}
            acknowledgements = active_proof.get("acknowledgements") or []
            if isinstance(acknowledgements, list):
                checkpoint_commit = {
                    "status": "committed",
                    "checkpoint_id": str((active_bundle.get("checkpoint") or {}).get("checkpoint_id") or ""),
                    "epoch": as_int(active_bundle.get("epoch")),
                    "acknowledgements": len(acknowledgements),
                    "blockers": [],
                }
        except (ClusterCheckpointError, OSError, ValueError):
            pass
    history_summary = {
        "status": str(history.get("status") or ""),
        "error": str(history.get("error") or ""),
        "detail": str(history.get("detail") or "")[:240],
        "report_due": bool(history.get("report_due", False)),
        "policy": {
            "generation": as_int(policy.get("generation")),
            "mode": policy_mode,
            "history_days": as_int(policy.get("history_days")),
            "conflicted": bool(policy.get("conflicted", False)),
            "updated_at": as_int(policy.get("updated_at")),
        },
        "checkpoint": {
            "active": bool(history_checkpoint.get("active", False)),
            "checkpoint_id": str(history_checkpoint.get("checkpoint_id") or ""),
            "checkpoint_epoch": as_int(history_checkpoint.get("checkpoint_epoch")),
            "activated_at": as_int(history_checkpoint.get("activated_at")),
        },
        "checkpoint_commit": {
            "status": str(checkpoint_commit.get("status") or ""),
            "checkpoint_id": str(checkpoint_commit.get("checkpoint_id") or ""),
            "epoch": as_int(checkpoint_commit.get("epoch")),
            "acknowledgements": as_int(checkpoint_commit.get("acknowledgements")),
            "blockers": [str(item)[:200] for item in checkpoint_commit.get("blockers") or []][:20],
        },
        "oplog": cleanup_summary(oplog_source),
        "blobs": cleanup_summary(blob_source),
    }
    cluster_retention_source = payload.get("cluster_retention")
    cluster_retention_raw = cluster_retention_source if isinstance(cluster_retention_source, dict) else {}
    cluster_retention_nodes = []
    for item in cluster_retention_raw.get("nodes") if isinstance(cluster_retention_raw.get("nodes"), list) else []:
        if not isinstance(item, dict):
            continue
        cleanup = item.get("cleanup") if isinstance(item.get("cleanup"), dict) else {}
        cluster_retention_nodes.append({
            "node_id": str(item.get("node_id") or ""),
            "pbname": str(item.get("pbname") or ""),
            "status": str(item.get("status") or "pending"),
            "reachable": bool(item.get("reachable", False)),
            "reported": bool(item.get("reported", False)),
            "checkpoint_aligned": bool(item.get("checkpoint_aligned", False)),
            "last_seen": as_int(item.get("last_seen")),
            "blockers": [str(value)[:200] for value in item.get("blockers") or []][:20],
            "cleanup": {
                "oplog": cleanup_summary(cleanup.get("oplog")),
                "blobs": cleanup_summary(cleanup.get("blobs")),
            },
        })
    cluster_retention = {
        "status": str(cluster_retention_raw.get("status") or "pending"),
        "evaluated_at": as_int(cluster_retention_raw.get("evaluated_at")),
        "checkpoint_id": str(cluster_retention_raw.get("checkpoint_id") or ""),
        "nodes_total": as_int(cluster_retention_raw.get("nodes_total")),
        "nodes_reported": as_int(cluster_retention_raw.get("nodes_reported")),
        "nodes_checkpoint_aligned": as_int(cluster_retention_raw.get("nodes_checkpoint_aligned")),
        "nodes_healthy": as_int(cluster_retention_raw.get("nodes_healthy")),
        "nodes": cluster_retention_nodes,
    }
    return {
        "ok": bool(payload.get("ok", False)),
        "status": str(payload.get("status") or ""),
        "reason": str(payload.get("reason") or ""),
        "finished_at": as_int(payload.get("finished_at")),
        "peers_ok": as_int(payload.get("peers_ok")),
        "peers_total": as_int(payload.get("peers_total")) or len(peers),
        "peers": peers,
        "history_retention": history_summary,
        "cluster_retention": cluster_retention,
    }


def _node_pb8_capability(
    node: dict[str, Any],
    local_node_id: str,
    sync_status: dict[str, Any],
) -> bool | None:
    """Return PB8 Cluster support from the local runtime or latest peer handshake."""

    node_id = str(node.get("node_id") or "")
    if node_id and node_id == str(local_node_id or ""):
        return True
    for peer in sync_status.get("peers") if isinstance(sync_status.get("peers"), list) else []:
        if isinstance(peer, dict) and str(peer.get("node_id") or "") == node_id:
            capability = peer.get("pb8_capability")
            if isinstance(capability, bool):
                return capability
    capabilities = node.get("capabilities")
    if isinstance(capabilities, list):
        return PB8_OPERATION_CAPABILITY in {str(item) for item in capabilities}
    return None


def _local_pbgui_dir_value() -> str:
    """Return the local PBGui checkout path in the form used for Cluster SSH."""

    try:
        pbgui_dir = Path(PBGDIR).expanduser().resolve(strict=False)
    except OSError:
        pbgui_dir = Path(PBGDIR).expanduser().absolute()
    try:
        home_dir = Path.home().resolve(strict=False)
        relative = pbgui_dir.relative_to(home_dir)
    except (OSError, ValueError):
        return str(pbgui_dir)
    return relative.as_posix() if relative.parts else str(pbgui_dir)


def _local_ssh_user_value() -> str:
    """Return the current local login user for Cluster SSH metadata."""

    try:
        return getpass.getuser().strip()
    except Exception:
        return str(os.environ.get("USER") or os.environ.get("LOGNAME") or "").strip()


def _append_ip_candidate(candidates: list[str], value: Any) -> None:
    """Append one usable IPv4 address candidate if it is not already present."""

    text = str(value or "").strip()
    if not text:
        return
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return
    if address.version != 4 or address.is_loopback or address.is_link_local or address.is_multicast or address.is_unspecified:
        return
    normalized = str(address)
    if normalized not in candidates:
        candidates.append(normalized)


def _source_ip_for_destination(destination_host: str, destination_port: int) -> str:
    """Return the local source IP the OS would use to reach one peer."""

    host = str(destination_host or "").strip()
    if not host:
        return ""
    try:
        port = int(destination_port or 22)
    except (TypeError, ValueError):
        port = 22
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect((host, port))
            return str(sock.getsockname()[0] or "")
    except OSError:
        return ""


def _local_ssh_host_value(destination_host: str | None = None, destination_port: int = 22) -> str:
    """Return the best detected local IPv4 address for Cluster SSH metadata."""

    candidates: list[str] = []
    _append_ip_candidate(candidates, _source_ip_for_destination(str(destination_host or ""), destination_port))
    try:
        result = subprocess.run(["hostname", "-I"], capture_output=True, check=False, text=True, timeout=2)
        for item in str(result.stdout or "").split():
            _append_ip_candidate(candidates, item)
    except Exception:
        pass
    try:
        _append_ip_candidate(candidates, _source_ip_for_destination("1.1.1.1", 53))
    except Exception:
        pass
    try:
        for item in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET, socket.SOCK_DGRAM):
            sockaddr = item[4]
            if sockaddr:
                _append_ip_candidate(candidates, sockaddr[0])
    except OSError:
        pass
    return candidates[0] if candidates else ""


def _node_with_local_defaults(node: dict[str, Any], local_node_id: str) -> dict[str, Any]:
    """Overlay local-only defaults onto a materialized node for API/UI use."""

    item = dict(node)
    if str(item.get("node_id") or "") != str(local_node_id or ""):
        return item
    if not str(item.get("remote_pbgui_dir") or "").strip():
        item["remote_pbgui_dir"] = _local_pbgui_dir_value()
    if not str(item.get("ssh_host") or "").strip():
        ssh_host = _local_ssh_host_value()
        if ssh_host:
            item["ssh_host"] = ssh_host
    if not str(item.get("ssh_user") or "").strip():
        ssh_user = _local_ssh_user_value()
        if ssh_user:
            item["ssh_user"] = ssh_user
    return item


def _nodes_with_local_defaults(nodes: list[dict[str, Any]], local_node_id: str) -> list[dict[str, Any]]:
    """Return node rows with the local PBGui path filled when missing."""

    return [_node_with_local_defaults(node, local_node_id) for node in nodes]


def _prune_remote_push_jobs() -> None:
    """Forget stale remote-push progress records."""

    cutoff = int(time.time()) - _REMOTE_PUSH_JOB_TTL_SECONDS
    for job_id, job in list(_REMOTE_PUSH_JOBS.items()):
        if int(job.get("updated_at") or 0) < cutoff:
            _REMOTE_PUSH_JOBS.pop(job_id, None)


def _public_remote_push_job(job: dict[str, Any]) -> dict[str, Any]:
    """Return a JSON-safe view of one remote-push progress record."""

    return {
        "job_id": str(job.get("job_id") or ""),
        "node_id": str(job.get("node_id") or ""),
        "hostname": str(job.get("hostname") or ""),
        "status": str(job.get("status") or "queued"),
        "phase": str(job.get("phase") or "queued"),
        "done": int(job.get("done") or 0),
        "total": int(job.get("total") or 0),
        "remaining": int(job.get("remaining") or 0),
        "created_at": int(job.get("created_at") or 0),
        "updated_at": int(job.get("updated_at") or 0),
        "error": str(job.get("error") or ""),
        "result": job.get("result") if isinstance(job.get("result"), dict) else None,
    }


def _find_active_remote_push_job(node_id: str) -> dict[str, Any] | None:
    """Return an active remote-push job for one node, if present."""

    _prune_remote_push_jobs()
    for job in _REMOTE_PUSH_JOBS.values():
        if str(job.get("node_id") or "") == node_id and str(job.get("status") or "") in _REMOTE_PUSH_ACTIVE_STATES:
            return job
    return None


def _create_remote_push_job(node: dict[str, Any]) -> dict[str, Any]:
    """Create a new local progress record for one remote-push job."""

    node_id = str(node.get("node_id") or "")
    active = _find_active_remote_push_job(node_id)
    if active:
        raise HTTPException(status_code=409, detail="Remote operation push is already running for this node")
    now = int(time.time())
    job_id = uuid.uuid4().hex
    job = {
        "job_id": job_id,
        "node_id": node_id,
        "hostname": str(node.get("pbname") or node.get("hostname") or ""),
        "status": "queued",
        "phase": "queued",
        "done": 0,
        "total": 0,
        "remaining": 0,
        "created_at": now,
        "updated_at": now,
        "error": "",
        "result": None,
    }
    _REMOTE_PUSH_JOBS[job_id] = job
    return job


def _update_remote_push_job(job_id: str, **updates: Any) -> dict[str, Any]:
    """Update and return one local remote-push progress record."""

    job = _REMOTE_PUSH_JOBS.get(str(job_id or ""))
    if not job:
        return {}
    job.update(updates)
    job["updated_at"] = int(time.time())
    return job


def _prune_self_join_jobs() -> None:
    """Forget stale self-join progress records."""

    cutoff = int(time.time()) - _REMOTE_PUSH_JOB_TTL_SECONDS
    for job_id, job in list(_SELF_JOIN_JOBS.items()):
        if int(job.get("updated_at") or 0) < cutoff:
            _SELF_JOIN_JOBS.pop(job_id, None)


def _public_self_join_job(job: dict[str, Any]) -> dict[str, Any]:
    """Return a JSON-safe view of one self-join progress record."""

    return {
        "job_id": str(job.get("job_id") or ""),
        "hostname": str(job.get("hostname") or ""),
        "status": str(job.get("status") or "queued"),
        "phase": str(job.get("phase") or "queued"),
        "done": int(job.get("done") or 0),
        "total": int(job.get("total") or 0),
        "remaining": int(job.get("remaining") or 0),
        "created_at": int(job.get("created_at") or 0),
        "updated_at": int(job.get("updated_at") or 0),
        "error": str(job.get("error") or ""),
        "result": job.get("result") if isinstance(job.get("result"), dict) else None,
    }


def _find_active_self_join_job() -> dict[str, Any] | None:
    """Return the active self-join job, if present."""

    _prune_self_join_jobs()
    for job in _SELF_JOIN_JOBS.values():
        if str(job.get("status") or "") in _SELF_JOIN_ACTIVE_STATES:
            return job
    return None


def _create_self_join_job(settings: dict[str, Any]) -> dict[str, Any]:
    """Create a new local progress record for one self-join job."""

    active = _find_active_self_join_job()
    if active:
        raise HTTPException(status_code=409, detail="Self-join is already running")
    now = int(time.time())
    job_id = uuid.uuid4().hex
    job = {
        "job_id": job_id,
        "hostname": str(settings.get("hostname") or ""),
        "status": "queued",
        "phase": "queued",
        "done": 0,
        "total": 9,
        "remaining": 9,
        "created_at": now,
        "updated_at": now,
        "error": "",
        "result": None,
    }
    _SELF_JOIN_JOBS[job_id] = job
    return job


def _update_self_join_job(job_id: str, **updates: Any) -> dict[str, Any]:
    """Update and return one local self-join progress record."""

    job = _SELF_JOIN_JOBS.get(str(job_id or ""))
    if not job:
        return {}
    job.update(updates)
    if "done" in job and "total" in job:
        job["remaining"] = max(0, int(job.get("total") or 0) - int(job.get("done") or 0))
    job["updated_at"] = int(time.time())
    return job


def _prune_repair_all_ssh_jobs() -> None:
    """Forget stale Repair All SSH progress records."""

    cutoff = int(time.time()) - _REMOTE_PUSH_JOB_TTL_SECONDS
    for job_id, job in list(_REPAIR_ALL_SSH_JOBS.items()):
        if int(job.get("updated_at") or 0) < cutoff:
            _REPAIR_ALL_SSH_JOBS.pop(job_id, None)


def _public_repair_all_ssh_job(job: dict[str, Any]) -> dict[str, Any]:
    """Return a JSON-safe view of one Repair All SSH progress record."""

    return {
        "job_id": str(job.get("job_id") or ""),
        "status": str(job.get("status") or "queued"),
        "phase": str(job.get("phase") or "queued"),
        "done": int(job.get("done") or 0),
        "total": int(job.get("total") or 0),
        "remaining": int(job.get("remaining") or 0),
        "current_node_id": str(job.get("current_node_id") or ""),
        "current_pbname": str(job.get("current_pbname") or ""),
        "created_at": int(job.get("created_at") or 0),
        "updated_at": int(job.get("updated_at") or 0),
        "error": str(job.get("error") or ""),
        "counts": job.get("counts") if isinstance(job.get("counts"), dict) else {},
        "result": job.get("result") if isinstance(job.get("result"), dict) else None,
    }


def _find_active_repair_all_ssh_job() -> dict[str, Any] | None:
    """Return the active Repair All SSH job, if present."""

    _prune_repair_all_ssh_jobs()
    for job in _REPAIR_ALL_SSH_JOBS.values():
        if str(job.get("status") or "") in _REPAIR_ALL_SSH_ACTIVE_STATES:
            return job
    return None


def _create_repair_all_ssh_job() -> dict[str, Any]:
    """Create a new local progress record for Repair All SSH."""

    active = _find_active_repair_all_ssh_job()
    if active:
        raise HTTPException(status_code=409, detail="Repair All SSH is already running")
    now = int(time.time())
    job_id = uuid.uuid4().hex
    job = {
        "job_id": job_id,
        "status": "queued",
        "phase": "queued",
        "done": 0,
        "total": 0,
        "remaining": 0,
        "current_node_id": "",
        "current_pbname": "",
        "created_at": now,
        "updated_at": now,
        "error": "",
        "counts": {},
        "result": None,
    }
    _REPAIR_ALL_SSH_JOBS[job_id] = job
    return job


def _update_repair_all_ssh_job(job_id: str, **updates: Any) -> dict[str, Any]:
    """Update and return one local Repair All SSH progress record."""

    job = _REPAIR_ALL_SSH_JOBS.get(str(job_id or ""))
    if not job:
        return {}
    job.update(updates)
    if "done" in job and "total" in job:
        job["remaining"] = max(0, int(job.get("total") or 0) - int(job.get("done") or 0))
    job["updated_at"] = int(time.time())
    return job


def _mark_background_job_interrupted(kind: str, job_id: str) -> None:
    """Move a cancelled API-owned Cluster job to a terminal UI state."""
    message = "Interrupted by API shutdown"
    if kind == "remote_push":
        job = _REMOTE_PUSH_JOBS.get(job_id)
        if job and str(job.get("status") or "") in _REMOTE_PUSH_ACTIVE_STATES:
            _update_remote_push_job(job_id, status="error", phase="interrupted", error=message)
    elif kind == "self_join":
        job = _SELF_JOIN_JOBS.get(job_id)
        if job and str(job.get("status") or "") in _SELF_JOIN_ACTIVE_STATES:
            _update_self_join_job(job_id, status="error", phase="interrupted", error=message)
    elif kind == "repair_all_ssh":
        job = _REPAIR_ALL_SSH_JOBS.get(job_id)
        if job and str(job.get("status") or "") in _REPAIR_ALL_SSH_ACTIVE_STATES:
            _update_repair_all_ssh_job(job_id, status="error", phase="interrupted", error=message)


def _track_background_job(kind: str, job_id: str, coroutine: Any) -> asyncio.Task:
    """Create and retain one Cluster job until completion or cancellation."""
    task = asyncio.create_task(coroutine, name=f"cluster-{kind}-{job_id[:8]}")
    _BACKGROUND_JOBS[task] = (kind, job_id)

    def _done(completed: asyncio.Task) -> None:
        metadata = _BACKGROUND_JOBS.pop(completed, None)
        if metadata and completed.cancelled():
            _mark_background_job_interrupted(*metadata)

    task.add_done_callback(_done)
    return task


def _cluster_worker_operation(function: Callable) -> Callable:
    """Limit local I/O offloading in shared helpers to the selected operation."""

    @wraps(function)
    async def run(*args: Any, **kwargs: Any) -> Any:
        token = _LOCAL_IO_OWNER.set(function.__name__)
        try:
            return await function(*args, **kwargs)
        finally:
            _LOCAL_IO_OWNER.reset(token)

    return run


async def _cluster_local_io(function: Callable, *args: Any, force_thread: bool = False, **kwargs: Any) -> Any:
    """Own local workers until actual completion, even after repeated cancellation."""

    owner = _LOCAL_IO_OWNER.get()
    if not owner and not force_thread:
        return function(*args, **kwargs)
    owner = owner or function.__name__
    worker = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs), name=f"cluster-io-{owner}")
    _LOCAL_IO_WORKERS[worker] = owner
    cancellation = None
    try:
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError as exc:
                cancellation = exc
            except Exception:
                break  # Retrieve the worker exception below, including after cancellation.
        try:
            result = worker.result()
        except Exception as exc:
            if cancellation is None:
                raise
            _log(SERVICE, f"Cluster local worker failed during cancellation: {type(exc).__name__}", level="ERROR")
        if cancellation is not None:
            raise cancellation
        return result
    finally:
        _LOCAL_IO_WORKERS.pop(worker, None)


async def shutdown() -> None:
    """Cancel and await API-owned Cluster jobs without touching PBCluster daemons."""
    jobs = list(_BACKGROUND_JOBS.items())
    for task, _metadata in jobs:
        task.cancel()
    if jobs:
        await asyncio.gather(*(task for task, _metadata in jobs), return_exceptions=True)
    for _task, metadata in jobs:
        _mark_background_job_interrupted(*metadata)
    _BACKGROUND_JOBS.clear()
    # Threads cannot be cancelled. Keep restart protection until every owner has
    # observed completion, independently of failures in other workers.
    while _LOCAL_IO_WORKERS:
        workers = list(_LOCAL_IO_WORKERS)
        await asyncio.gather(*(asyncio.shield(worker) for worker in workers), return_exceptions=True)
        await asyncio.sleep(0)
    _log(SERVICE, f"Cluster shutdown completed; stopped {len(jobs)} background job(s)", level="INFO")


def restart_block_reason() -> str:
    """Describe API-owned Cluster jobs that must finish before restart."""
    if not _BACKGROUND_JOBS and not _LOCAL_IO_WORKERS:
        return ""
    kinds = ", ".join(sorted({kind for kind, _job_id in _BACKGROUND_JOBS.values()} | set(_LOCAL_IO_WORKERS.values())))
    return f"Cluster operation(s) still running: {kinds}"


def _get_master_pbname() -> str:
    """Return the configured PBGui master name, falling back to the hostname."""

    try:
        snapshot = pbgui_purefunc.load_ini_snapshot()
        if snapshot.has_option("main", "pbname"):
            pbname = snapshot.get("main", "pbname").strip()
            if pbname:
                return pbname
    except Exception:
        pass
    return platform.node()


def _snapshot_identity(root: Path, *, repair: bool = False) -> dict[str, Any] | None:
    """Read complete identity metadata; repair only while the caller owns the lock."""

    paths = ClusterPaths.from_root(root)
    metadata: dict[str, Any] = {}
    if paths.node_identity.exists():
        try:
            stored = json.loads(paths.node_identity.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            stored = None  # Preserve the existing one-time identity repair.
        if isinstance(stored, dict):
            metadata = stored
    role = metadata.get("role")
    role = role if isinstance(role, str) and role.strip() else "master"
    complete = (
        {"schema_version", "cluster_id", "node_id", "created_at", "created_from_pbname", "role"}
        <= metadata.keys()
        and isinstance(metadata.get("role"), str)
        and bool(metadata["role"].strip())
        and type(metadata.get("created_at")) is int
        and metadata["created_at"] != 0
        and isinstance(metadata.get("created_from_pbname"), str)
    )
    if complete and paths.cluster_id.exists() and paths.node_id.exists():
        return read_local_identity(root)
    if repair:
        return ensure_local_identity(root, role=role, pbname=_get_master_pbname())
    return None


def _load_cluster_snapshot() -> dict[str, Any]:
    """Read coherent cluster state, initializing or repairing identity only as needed."""

    root = _cluster_root()
    try:
        try:
            identity = _snapshot_identity(root)
            if identity is not None:
                materialized = read_materialized_state(root, optimistic=True)
                if (
                    identity == _snapshot_identity(root)
                    and all(materialized[key].get("cluster_id") == identity["cluster_id"]
                            for key in ("cluster_nodes", "desired_state"))
                ):
                    return {"cluster_root": str(root), "identity": identity, **materialized}
        except (OSError, ValueError, TypeError, ClusterStateError):
            pass  # A concurrent identity replacement must be checked under the lock.
        with advisory_file_lock(root / ".append_sequence"):
            identity = _snapshot_identity(root, repair=True)
            materialized = read_materialized_state(root)
    except ClusterStateError as exc:
        _log(SERVICE, f"Failed to load cluster state: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    except Exception as exc:
        _log(SERVICE, f"Unexpected cluster status error: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Failed to load cluster state") from exc

    return {
        "cluster_root": str(root),
        "identity": identity,
        **materialized,
    }


def _node_list(cluster_nodes: dict[str, Any]) -> list[dict[str, Any]]:
    """Return materialized nodes as a stable list."""

    nodes = cluster_nodes.get("nodes") if isinstance(cluster_nodes, dict) else {}
    if not isinstance(nodes, dict):
        return []
    return [dict(nodes[node_id]) for node_id in sorted(nodes)]


def _public_cluster_node(node: dict[str, Any]) -> dict[str, Any]:
    """Remove raw public keys while retaining registration identifiers."""

    return {
        key: value
        for key, value in node.items()
        if key not in {
            "signing_public_key",
            "encryption_public_key",
            "cluster_ssh_public_key",
        }
    }


def _public_cluster_nodes(cluster_nodes: dict[str, Any]) -> dict[str, Any]:
    """Return sanitized materialized membership for API responses."""

    result = {key: value for key, value in cluster_nodes.items() if key != "nodes"}
    nodes = cluster_nodes.get("nodes") if isinstance(cluster_nodes.get("nodes"), dict) else {}
    result["nodes"] = {
        str(node_id): _public_cluster_node(node)
        for node_id, node in nodes.items()
        if isinstance(node, dict)
    }
    return result


def _credential_status(snapshot: dict[str, Any]) -> dict[str, Any]:
    """Return secret-free credential lifecycle status for one snapshot."""

    status = credential_lifecycle_status({
        "cluster_nodes": snapshot.get("cluster_nodes") or {},
        "desired_state": snapshot.get("desired_state") or {},
    })
    desired = snapshot.get("desired_state") if isinstance(snapshot.get("desired_state"), dict) else {}
    pool = desired.get("cmc_pool") if isinstance(desired.get("cmc_pool"), dict) else {}
    authorities = pool.get("authorities") if isinstance(pool.get("authorities"), dict) else {}
    status["authorities"] = [
        {
            "quota_domain_id": str(domain_id),
            "authority_node_id": str(item.get("authority_node_id") or ""),
            "authority_epoch": int(item.get("authority_epoch") or 0),
            "updated_at": item.get("updated_at"),
            "conflicted": bool(item.get("conflicted")),
        }
        for domain_id, item in sorted(authorities.items())
        if isinstance(item, dict)
    ]
    nodes = ((snapshot.get("cluster_nodes") or {}).get("nodes") or {})
    active_node_ids = {
        str(node_id)
        for node_id, node in nodes.items()
        if isinstance(node, dict)
        and node.get("enabled", True) is not False
        and node.get("state_replica", True) is not False
        and str(node.get("role") or "") in {"master", "vps"}
    }
    migration = status.get("migration") if isinstance(status.get("migration"), dict) else {}
    missing = {
        "freeze_acks": sorted(active_node_ids - set(migration.get("freeze_acks") or [])),
        "materialization_acks": sorted(active_node_ids - set(migration.get("materialization_acks") or [])),
        "cleanup_acks": sorted(active_node_ids - set(migration.get("cleanup_acks") or [])),
        "scan_acks": sorted(active_node_ids - set((migration.get("scan_acks") or {}).keys())),
    }
    details = []
    if migration.get("frozen") is True:
        for key in ("freeze_acks", "materialization_acks"):
            if missing[key]:
                details.append({"reason": key, "missing_node_ids": missing[key]})
    if migration.get("cutoff") and missing["cleanup_acks"]:
        details.append({"reason": "cleanup_acks", "missing_node_ids": missing["cleanup_acks"]})
    if migration.get("cutoff") and missing["scan_acks"]:
        details.append({"reason": "scan_acks", "missing_node_ids": missing["scan_acks"]})
    barrier_blockers = status.get("protocol_barrier", {}).get("blockers") or []
    details.extend(barrier_blockers)
    outdated_node_ids = sorted({
        str(item.get("node_id") or "")
        for item in barrier_blockers
        if isinstance(item, dict) and item.get("node_id")
    })
    outdated_services: list[str] = []
    try:
        local_node_id = str(read_local_identity(_cluster_root()).get("node_id") or "")
    except Exception:
        local_node_id = ""
    if local_node_id in active_node_ids:
        from backend.credentials.credential_process_registry import process_barrier_readiness

        local_processes = process_barrier_readiness(Path(PBGDIR))
        outdated_services = list(local_processes["waiting_services"])
    if outdated_services:
        details.append({"reason": "process_protocol", "services": outdated_services})
    migration["missing_node_ids"] = missing
    migration["blocker_details"] = details
    migration["outdated_node_ids"] = outdated_node_ids
    migration["outdated_services"] = outdated_services
    migration["status"] = (
        "complete"
        if migration.get("frozen") is not True and migration.get("cutoff")
        else "migrating"
        if migration.get("frozen") is True
        else "waiting_for_upgrade"
        if outdated_node_ids or outdated_services
        else "ready"
    )
    migration["cutoff_status"] = "active" if migration.get("cutoff") else "not_set"
    migration["unfreeze_status"] = (
        "complete"
        if migration.get("frozen") is not True and migration.get("cutoff")
        else "pending"
        if migration.get("frozen") is True
        else "not_started"
    )
    status["migration"] = migration
    return status


def _credential_publisher() -> ClusterCredentialPublisher:
    """Build the local publisher without reading any secret into the API layer."""

    return ClusterCredentialPublisher(
        _cluster_root(),
        CredentialStore(Path(PBGDIR) / "data" / "credentials"),
    )


def _rewrap_credentials_for_current_membership() -> dict[str, Any]:
    """Rewrap published credentials for exact membership under the mutation lock."""

    store = CredentialStore(Path(PBGDIR) / "data" / "credentials")
    with credential_mutation_lock(store.root):
        rewrap = ClusterCredentialPublisher(_cluster_root(), store).rewrap()
        materialization = _materialize_credentials(_cluster_root(), write=True)
    return {"rewrap": rewrap, "local_materialization": materialization}


def _instance_list(desired_state: dict[str, Any]) -> list[dict[str, Any]]:
    """Return materialized instances as a stable list."""

    instances = desired_state.get("instances") if isinstance(desired_state, dict) else {}
    if not isinstance(instances, dict):
        return []
    result: list[dict[str, Any]] = []
    for name in sorted(instances):
        item = instances.get(name)
        row = dict(item) if isinstance(item, dict) else {}
        row["instance"] = name
        result.append(row)
    return result


def _tombstone_list(desired_state: dict[str, Any]) -> list[dict[str, Any]]:
    """Return materialized tombstones as a stable list."""

    tombstones = desired_state.get("tombstones") if isinstance(desired_state, dict) else {}
    if not isinstance(tombstones, dict):
        return []
    result: list[dict[str, Any]] = []
    for name in sorted(tombstones):
        item = tombstones.get(name)
        row = dict(item) if isinstance(item, dict) else {}
        row["instance"] = name
        result.append(row)
    return result


def _pb8_instance_list(desired_state: dict[str, Any], *, key: str = "pb8_instances") -> list[dict[str, Any]]:
    """Return materialized native instances from the selected generation map."""

    instances = desired_state.get(key) if isinstance(desired_state, dict) else {}
    if not isinstance(instances, dict):
        return []
    result: list[dict[str, Any]] = []
    for name in sorted(instances):
        item = instances.get(name)
        row = dict(item) if isinstance(item, dict) else {}
        row["instance"] = name
        result.append(row)
    return result


def _pb8_tombstone_list(desired_state: dict[str, Any], *, key: str = "pb8_tombstones") -> list[dict[str, Any]]:
    """Return materialized native tombstones from the selected generation map."""

    tombstones = desired_state.get(key) if isinstance(desired_state, dict) else {}
    if not isinstance(tombstones, dict):
        return []
    result: list[dict[str, Any]] = []
    for name in sorted(tombstones):
        item = tombstones.get(name)
        row = dict(item) if isinstance(item, dict) else {}
        row["instance"] = name
        result.append(row)
    return result


def _run_v7_root() -> Path:
    """Return the local V7 instance directory root."""

    return Path(PBGDIR) / "data" / "run_v7"


def _run_v8_root() -> Path:
    """Return the local PB8 instance directory root."""

    return Path(PBGDIR) / "data" / "run_v8"


def _vps_hosts_root() -> Path:
    """Return the VPS Manager host config root."""

    return Path(PBGDIR) / "data" / "vpsmanager" / "hosts"


def _validate_instance_name(name: str) -> None:
    """Reject names that cannot safely map to one run_v7 directory."""

    if not name or "/" in name or "\\" in name or "\x00" in name or name in {".", ".."}:
        raise ClusterStateError("invalid instance name")


def _read_host_node_ids() -> dict[str, dict[str, Any]]:
    """Read the local temporary host→node_id mapping used before remote identity sync."""

    path = _cluster_root() / "host_node_ids.json"
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}
    hosts = data.get("hosts") if isinstance(data, dict) else None
    return hosts if isinstance(hosts, dict) else {}


def _write_host_node_ids(hosts: dict[str, dict[str, Any]]) -> None:
    """Atomically write local temporary host→node_id mappings."""

    path = _cluster_root() / "host_node_ids.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(json.dumps({"schema_version": 1, "hosts": hosts}, indent=4, sort_keys=True), encoding="utf-8")
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def _coerce_ssh_port(value: Any) -> int:
    """Return a usable SSH port, falling back to 22 for partial VPS configs."""

    try:
        port = int(value or 22)
    except (TypeError, ValueError):
        return 22
    return port if 0 < port <= 65535 else 22


def _cluster_role_from_monitor_role(role: Any) -> str:
    """Map VPS Monitor role metadata to Cluster Sync node roles."""

    normalized = str(role or "").strip().lower()
    return "master" if normalized == "master" else "vps"


def _monitor_host_roles() -> dict[str, str]:
    """Return host roles from the same monitor metadata used by VPS Manager."""

    try:
        state = get_monitor_state_snapshot()
    except Exception:
        return {}
    host_meta = state.get("host_meta") if isinstance(state, dict) else None
    if not isinstance(host_meta, dict):
        return {}
    roles: dict[str, str] = {}
    for hostname, meta in host_meta.items():
        if not isinstance(meta, dict) or "role" not in meta:
            continue
        roles[str(hostname)] = _cluster_role_from_monitor_role(meta.get("role"))
    return roles


def _known_vps_configs() -> list[dict[str, Any]]:
    """Return VPS Manager host configs as bootstrap candidates."""

    root = _vps_hosts_root()
    if not root.is_dir():
        return []
    host_roles = _monitor_host_roles()
    result: list[dict[str, Any]] = []
    for host_dir in sorted(path for path in root.iterdir() if path.is_dir()):
        config_path = host_dir / f"{host_dir.name}.json"
        if not config_path.is_file():
            continue
        try:
            data = json.loads(config_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            continue
        if not isinstance(data, dict):
            continue
        hostname = str(data.get("_hostname") or config_path.parent.name).strip()
        if not hostname:
            continue
        result.append({
            "hostname": hostname,
            "role": host_roles.get(hostname),
            "ssh_host": str(data.get("ip") or "").strip(),
            "ssh_user": str(data.get("user") or "").strip(),
            "ssh_port": _coerce_ssh_port(data.get("firewall_ssh_port")),
            "remote_pbgui_dir": str(data.get("remote_pbgui_dir") or "").strip(),
            "config_path": str(config_path),
        })
    return result


def _resolve_bootstrap_assignment(
    identity: dict[str, Any],
    enabled_on: str,
    host_node_ids: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Resolve enabled_on to the current or future cluster node assignment."""

    hostname = str(enabled_on or "").strip()
    master_hostname = _get_master_pbname()
    if not hostname or hostname == "disabled" or hostname == master_hostname:
        return {
            "assigned_host": str(identity["node_id"]),
            "assigned_label": master_hostname,
            "assigned_role": "master",
            "will_create_node_mapping": False,
        }

    entry = host_node_ids.get(hostname)
    node_id = str(entry.get("node_id") or "") if isinstance(entry, dict) else ""
    if cluster_node_was_removed(_cluster_root(), node_id):
        node_id = ""
    return {
        "assigned_host": node_id,
        "assigned_label": hostname,
        "assigned_role": "vps",
        "will_create_node_mapping": not bool(node_id),
    }


def _node_payload_from_vps_config(node_id: str, config: dict[str, Any]) -> dict[str, Any]:
    """Build a cluster node payload from one VPS Manager host config."""

    hostname = str(config.get("hostname") or "").strip()
    role = _cluster_role_from_monitor_role(config.get("role"))
    sync_mode = str(config.get("sync_mode") or "").strip().lower()
    if sync_mode not in _EDITABLE_NODE_SYNC_MODES:
        sync_mode = "disabled" if config.get("sync_enabled", False) is False else ("reachable" if str(config.get("ssh_host") or "").strip() else "outbound_only")
    payload: dict[str, Any] = {
        "node_id": node_id,
        "role": role,
        "pbname": hostname,
        "hostname": hostname,
        "sync_mode": sync_mode,
        "sync_enabled": sync_mode != "disabled",
    }
    for source_key, target_key in (
        ("ssh_host", "ssh_host"),
        ("ssh_user", "ssh_user"),
        ("ssh_port", "ssh_port"),
        ("remote_pbgui_dir", "remote_pbgui_dir"),
    ):
        value = config.get(source_key)
        if value not in {None, ""}:
            payload[target_key] = value
    return payload


def _current_node_for_host(
    cluster_nodes: dict[str, Any],
    hostname: str,
    host_node_ids: dict[str, dict[str, Any]],
) -> tuple[str, dict[str, Any]]:
    """Return the current node id/record for a VPS hostname when known."""

    nodes = cluster_nodes.get("nodes") if isinstance(cluster_nodes, dict) else {}
    nodes = nodes if isinstance(nodes, dict) else {}
    mapping = host_node_ids.get(hostname)
    mapped_node_id = str(mapping.get("node_id") or "") if isinstance(mapping, dict) else ""
    if cluster_node_was_removed(_cluster_root(), mapped_node_id):
        mapped_node_id = ""
    if mapped_node_id and isinstance(nodes.get(mapped_node_id), dict):
        return mapped_node_id, dict(nodes[mapped_node_id])
    for node_id, node in nodes.items():
        if not isinstance(node, dict):
            continue
        if str(node.get("pbname") or node.get("hostname") or "") == hostname:
            return str(node_id), dict(node)
    return mapped_node_id, {}


def _node_metadata_matches(current: dict[str, Any], desired: dict[str, Any]) -> bool:
    """Return True when current node metadata already matches desired payload."""

    if normalize_node_sync_mode(current) != normalize_node_sync_mode(desired):
        return False
    for key, value in desired.items():
        if isinstance(value, bool):
            if (current.get(key) is not False) != value:
                return False
            continue
        if key == "ssh_port":
            try:
                if int(current.get(key) or 0) != int(value or 0):
                    return False
            except (TypeError, ValueError):
                return False
            continue
        if str(current.get(key) or "") != str(value or ""):
            return False
    return True


def _validated_ssh_target(node: dict[str, Any]) -> tuple[str, str, int]:
    """Report invalid SSH settings before starting any connection or write."""
    try:
        return validate_cluster_ssh_target(node)
    except ClusterStateError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def _validate_node_sync_settings(payload: dict[str, Any]) -> dict[str, Any]:
    """Validate editable Cluster node sync settings from the UI."""

    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Request body must be a JSON object")
    sync_mode = str(payload.get("sync_mode") or "").strip().lower()
    if sync_mode not in _EDITABLE_NODE_SYNC_MODES:
        raise HTTPException(status_code=400, detail="sync_mode must be disabled, outbound_only or reachable")
    ssh_host, ssh_user, ssh_port = _validated_ssh_target(payload)
    if sync_mode == "reachable" and not ssh_host:
        raise HTTPException(status_code=400, detail="Reachable nodes require an SSH host")
    remote_pbgui_dir = str(payload.get("remote_pbgui_dir") or "").strip()
    if any(ord(ch) < 32 for ch in remote_pbgui_dir):
        raise HTTPException(status_code=400, detail="remote_pbgui_dir contains invalid control characters")
    sync_peers = _normalize_sync_peers(payload.get("sync_peers", []))
    return {
        "sync_mode": sync_mode,
        "sync_enabled": sync_mode != "disabled",
        "remote_pbgui_dir": remote_pbgui_dir,
        "ssh_host": ssh_host,
        "ssh_user": ssh_user,
        "ssh_port": ssh_port,
        "sync_peers": sync_peers,
    }


def _normalize_sync_peers(value: Any) -> list[str]:
    """Normalize a user-provided sync peer allowlist."""

    if value is None or value == "":
        return []
    if not isinstance(value, list):
        raise HTTPException(status_code=400, detail="sync_peers must be a list")
    peers: list[str] = []
    seen: set[str] = set()
    for item in value:
        node_id = str(item or "").strip()
        if not node_id:
            continue
        try:
            uuid.UUID(node_id.removeprefix("pbgui-node-"))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="sync_peers contains an invalid node id") from exc
        if node_id not in seen:
            peers.append(node_id)
            seen.add(node_id)
    return peers


def _validate_sync_peers_for_node(settings: dict[str, Any], node: dict[str, Any], nodes: list[dict[str, Any]]) -> None:
    """Validate sync_peers references against current cluster nodes."""

    node_id = str(node.get("node_id") or "")
    known = {str(item.get("node_id") or "") for item in nodes if str(item.get("node_id") or "")}
    for peer_id in settings.get("sync_peers") or []:
        if peer_id == node_id:
            raise HTTPException(status_code=400, detail="sync_peers cannot include the node itself")
        if peer_id not in known:
            raise HTTPException(status_code=400, detail=f"sync_peers contains unknown node {peer_id}")


def _cluster_remote_command(remote_pbgui_dir: str | None, local_node_id: str, command_text: str) -> str:
    """Build one remote Cluster Sync wrapper command."""

    base = remote_shell_path(remote_pbgui_dir or "software/pbgui")
    local_node = shlex.quote(str(local_node_id))
    return (
        f"base={base}; "
        "parent=\"${base%/*}\"; "
        "if [ -x \"$parent/venv_pbgui/bin/python\" ]; then py=\"$parent/venv_pbgui/bin/python\"; "
        "elif [ -x \"$parent/venv_pbgui312/bin/python\" ]; then py=\"$parent/venv_pbgui312/bin/python\"; "
        "elif [ -x \"$base/.venv/bin/python\" ]; then py=\"$base/.venv/bin/python\"; "
        "else py=python3; fi; "
        "script=\"$base/backend/cluster/cluster_sync_command.py\"; [ -f \"$script\" ] || script=\"$base/cluster_sync_command.py\"; \"$py\" \"$script\" --cluster-root \"$base/data/cluster\" "
        f"--remote-node {local_node} --allow-join {command_text}"
    )


def _cluster_hello_command(remote_pbgui_dir: str | None, local_node_id: str) -> str:
    """Build the read-only remote Cluster Sync hello command."""

    return _cluster_remote_command(remote_pbgui_dir, local_node_id, "hello")


def _cluster_state_read_command(remote_pbgui_dir: str | None, local_node_id: str, verb: str) -> str:
    """Build one read-only remote Cluster Sync state command."""

    if verb not in {"get-state-vector", "get-desired-state", "retention-preview"}:
        raise ValueError("unsupported read command")
    return _cluster_remote_command(remote_pbgui_dir, local_node_id, verb)


def _cluster_materialize_command(remote_pbgui_dir: str | None, local_node_id: str, verb: str) -> str:
    """Build one remote materialization command."""

    if verb not in {
        "materialize-v7-preview",
        "materialize-v7",
        "materialize-v8-preview",
        "materialize-v8",
        "materialize-api-keys-preview",
        "credential-runtime-status",
        "materialize-api-keys",
        "materialize-credentials-preview",
        "materialize-credentials",
    }:
        raise ValueError("unsupported materialize command")
    return _cluster_remote_command(remote_pbgui_dir, local_node_id, verb)


def _cluster_payload_command(remote_pbgui_dir: str | None, local_node_id: str, command_text: str, payload: str) -> str:
    """Build a remote Cluster Sync command that receives a JSON payload on stdin."""

    command = _cluster_remote_command(remote_pbgui_dir, local_node_id, command_text)
    return f"printf '%s' {shlex.quote(str(payload))} | {{ {command}; }}"


async def _run_cluster_payload_command(
    pool: Any,
    hostname: str,
    remote_pbgui_dir: str | None,
    local_node_id: str,
    command_text: str,
    payload: str,
    *,
    timeout: int = 30,
) -> Any:
    """Run a remote Cluster Sync upload command and stream its payload over stdin."""

    command = _cluster_remote_command(remote_pbgui_dir, local_node_id, command_text)
    start_process = getattr(pool, "start_process", None)
    if not callable(start_process):
        return await pool.run(hostname, _cluster_payload_command(remote_pbgui_dir, local_node_id, command_text, payload), timeout=timeout)
    proc = await start_process(hostname, command)
    if proc is None:
        return None
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(input=str(payload)), timeout=timeout)
    except Exception:
        close = getattr(proc, "close", None)
        if callable(close):
            close()
        raise
    return SimpleNamespace(
        exit_status=int(getattr(proc, "exit_status", 1) or 0),
        stdout=stdout or "",
        stderr=stderr or "",
    )


def _cluster_join_command(
    remote_pbgui_dir: str | None,
    local_node_id: str,
    cluster_id: str,
    node: dict[str, Any],
) -> str:
    """Build the remote Cluster Sync identity join command."""

    raw_node_id = str(node.get("node_id") or "")
    raw_role = _cluster_role_from_monitor_role(node.get("role"))
    node_id = shlex.quote(raw_node_id)
    role = shlex.quote(raw_role)
    pbname = shlex.quote(str(node.get("pbname") or node.get("hostname") or "").strip())
    root = _cluster_root()
    authorization = create_join_authorization(root, raw_node_id, raw_role)
    identity = read_local_identity(root)
    local_node_id_value = str(identity["node_id"])
    authorizer_operation = next(
        (
            operation
            for operation in load_operations(root, expected_cluster_id=str(cluster_id))
            if operation.get("op") == "ADD_NODE"
            and operation.get("actor") == local_node_id_value
            and operation.get("node_id") == local_node_id_value
            and operation.get("signature")
        ),
        None,
    )
    if not isinstance(authorizer_operation, dict):
        raise ClusterStateError("local master bootstrap membership is unavailable")
    bootstrap = base64.urlsafe_b64encode(
        json.dumps(
            {"authorization": authorization, "authorizer_operation": authorizer_operation},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).decode("ascii")
    command_text = (
        f"join {shlex.quote(str(cluster_id))} {node_id} {role} {pbname} "
        f"{shlex.quote(bootstrap)}"
    )
    return _cluster_remote_command(remote_pbgui_dir, local_node_id, command_text)


def _cluster_ssh_setup_command(remote_pbgui_dir: str | None, args: list[str]) -> str:
    """Build a remote Cluster SSH setup helper command."""

    base = remote_shell_path(remote_pbgui_dir or "software/pbgui")
    quoted_args = " ".join(shlex.quote(str(item)) for item in args)
    return (
        f"base={base}; "
        "parent=\"${base%/*}\"; "
        "if [ -x \"$parent/venv_pbgui/bin/python\" ]; then py=\"$parent/venv_pbgui/bin/python\"; "
        "elif [ -x \"$parent/venv_pbgui312/bin/python\" ]; then py=\"$parent/venv_pbgui312/bin/python\"; "
        "elif [ -x \"$base/.venv/bin/python\" ]; then py=\"$base/.venv/bin/python\"; "
        "else py=python3; fi; "
        f"script=\"$base/backend/cluster/cluster_ssh_setup.py\"; [ -f \"$script\" ] || script=\"$base/cluster_ssh_setup.py\"; \"$py\" \"$script\" {quoted_args}"
    )


def _classify_probe_error(text: str) -> str:
    """Return a stable remote probe status for one error message."""

    lowered = str(text or "").lower()
    if "cluster identity is not initialized" in lowered:
        return "not_initialized"
    if "no such file" in lowered or "can't open file" in lowered or "not found" in lowered:
        return "command_unavailable"
    if "foreign cluster_id" in lowered:
        return "foreign_cluster"
    if "permission denied" in lowered or "authentication" in lowered:
        return "auth_failed"
    return "error"


def _probe_error_text(result: Any) -> str:
    """Extract a concise error string from an SSH command result."""

    stderr = str(getattr(result, "stderr", "") or "").strip()
    stdout = str(getattr(result, "stdout", "") or "").strip()
    for raw in (stderr, stdout):
        if not raw:
            continue
        try:
            payload = json.loads(raw.splitlines()[-1])
        except json.JSONDecodeError:
            return raw.splitlines()[-1]
        if isinstance(payload, dict) and payload.get("error"):
            return str(payload.get("error"))
    return "remote hello failed"


def _node_with_probe_capability(node: dict[str, Any], probe: dict[str, Any]) -> dict[str, Any]:
    """Return an in-memory node view with authenticated remote capability metadata."""

    updated = dict(node)
    try:
        protocol_version = int(probe.get("credential_protocol_version") or 0)
    except (TypeError, ValueError):
        protocol_version = 0
    if protocol_version > 0:
        updated["credential_protocol_version"] = protocol_version
    return updated


def _remote_pbrun_service_command(remote_pbgui_dir: str | None, action: str) -> str:
    """Build a remote command that controls PBRun without touching bot processes directly."""

    normalized = str(action or "").strip().lower()
    if normalized not in {"start", "stop"}:
        raise ValueError("unsupported PBRun action")
    starter_flag = "-s" if normalized == "start" else "-k"

    base = remote_shell_path(remote_pbgui_dir or "software/pbgui")
    return (
        f"base={base}; "
        "parent=\"${base%/*}\"; "
        "if [ -x \"$parent/venv_pbgui/bin/python\" ]; then py=\"$parent/venv_pbgui/bin/python\"; "
        "elif [ -x \"$parent/venv_pbgui312/bin/python\" ]; then py=\"$parent/venv_pbgui312/bin/python\"; "
        "elif [ -x \"$base/.venv/bin/python\" ]; then py=\"$base/.venv/bin/python\"; "
        "else py=python3; fi; "
        "if [ -x \"$base/setup/vps_service_control.sh\" ]; then "
        f"PBGUI_DIR=\"$base\" PBGUI_PYTHON=\"$py\" \"$base/setup/vps_service_control.sh\" {normalized} PBRun; "
        "elif command -v systemctl >/dev/null 2>&1 && "
        "XDG_RUNTIME_DIR=\"${XDG_RUNTIME_DIR:-/run/user/$(id -u)}\" systemctl --user show-environment >/dev/null 2>&1 && "
        "[ -f \"$HOME/.config/systemd/user/pbgui-pbrun.service\" ]; then "
        f"XDG_RUNTIME_DIR=\"${{XDG_RUNTIME_DIR:-/run/user/$(id -u)}}\" systemctl --user {normalized} pbgui-pbrun.service; "
        "elif [ -f \"$base/backend/services/starter.py\" ]; then "
        f"cd \"$base\" && \"$py\" \"$base/backend/services/starter.py\" {starter_flag} PBRun; "
        "elif [ -f \"$base/starter.py\" ]; then "
        f"cd \"$base\" && \"$py\" \"$base/starter.py\" {starter_flag} PBRun; "
        "else echo 'PBRun service control helper not found' >&2; exit 1; fi"
    )


def _remote_stop_pbrun_command(remote_pbgui_dir: str | None) -> str:
    """Build a remote command that stops PBRun without touching bot processes."""

    return _remote_pbrun_service_command(remote_pbgui_dir, "stop")


async def _run_remote_pbrun_service(pool: Any, hostname: str, node: dict[str, Any], action: str) -> dict[str, Any]:
    """Start or stop PBRun on a remote node through the existing SSH pool."""

    normalized = str(action or "").strip().lower()
    command = _remote_pbrun_service_command(str(node.get("remote_pbgui_dir") or ""), normalized)
    try:
        result = await pool.run(hostname, command, timeout=20)
    except Exception as exc:
        _log(SERVICE, f"Remote PBRun {normalized} failed for {hostname}: {exc}", level="ERROR")
        raise HTTPException(status_code=502, detail=f"Could not {normalized} remote PBRun: {exc}") from exc
    if result is None:
        raise HTTPException(status_code=502, detail=f"Remote host is unreachable while trying to {normalized} PBRun")
    exit_status = int(getattr(result, "exit_status", 1) or 0)
    if exit_status != 0:
        error = _probe_error_text(result)
        _log(SERVICE, f"Remote PBRun {normalized} failed for {hostname}: {error}", level="WARNING")
        raise HTTPException(status_code=409, detail=f"Could not {normalized} remote PBRun: {error}")
    return {"ok": True, "action": normalized, "stdout": str(getattr(result, "stdout", "") or "").strip()}


async def _stop_remote_pbrun_for_join(pool: Any, hostname: str, node: dict[str, Any]) -> dict[str, Any]:
    """Stop PBRun on a VPS before joining it to avoid transitional gate stops."""

    result = await _run_remote_pbrun_service(pool, hostname, node, "stop")
    result["stopped"] = True
    return result


def _v7_materialization_current(payload: dict[str, Any]) -> bool:
    """Return True when remote V7 materialization preview has no pending writes."""

    counts = payload.get("counts") if isinstance(payload, dict) else {}
    counts = counts if isinstance(counts, dict) else {}
    return bool(payload.get("ok")) and int(counts.get("error") or 0) == 0 and (int(counts.get("add") or 0) + int(counts.get("update") or 0)) == 0


def _v8_materialization_current(payload: dict[str, Any]) -> bool:
    """Return True when remote PB8 exact reconciliation has no pending actions."""
    counts = payload.get("counts") if isinstance(payload, dict) else {}
    counts = counts if isinstance(counts, dict) else {}
    pending = sum(int(counts.get(key) or 0) for key in ("add", "update", "remove", "delete"))
    return bool(payload.get("ok")) and int(counts.get("error") or 0) == 0 and pending == 0


def _api_key_materialization_current(payload: dict[str, Any]) -> bool:
    """Return True when remote API-key materialization preview has no pending writes."""

    counts = payload.get("counts") if isinstance(payload, dict) else {}
    counts = counts if isinstance(counts, dict) else {}
    return bool(payload.get("ok")) and int(counts.get("error") or 0) == 0 and int(counts.get("write") or 0) == 0


async def _maybe_start_remote_pbrun_after_materialization(node: dict[str, Any], identity: dict[str, Any]) -> dict[str, Any]:
    """Start PBRun on a VPS runner once all remote materialization is current."""

    if _cluster_role_from_monitor_role(node.get("role")) != "vps":
        return {"attempted": False, "started": False, "reason": "not_vps_runner"}
    try:
        v7_preview = await _run_remote_materialize_command(node, identity, "materialize-v7-preview")
        v8_preview = await _run_remote_materialize_command(node, identity, "materialize-v8-preview")
        api_preview = await _run_remote_materialize_command(node, identity, "materialize-api-keys-preview")
    except HTTPException as exc:
        return {"attempted": False, "started": False, "reason": "preview_failed", "error": str(exc.detail)}
    if not _v7_materialization_current(v7_preview):
        return {"attempted": False, "started": False, "reason": "v7_materialization_pending"}
    if not _v8_materialization_current(v8_preview):
        return {"attempted": False, "started": False, "reason": "v8_materialization_pending"}
    if not _api_key_materialization_current(api_preview):
        return {"attempted": False, "started": False, "reason": "api_key_materialization_pending"}
    hostname = str(node.get("pbname") or node.get("hostname") or "")
    monitor = get_monitor()
    pool = getattr(monitor, "pool", None) if monitor else None
    if not pool:
        return {"attempted": True, "started": False, "reason": "ssh_pool_unavailable"}
    try:
        result = await _run_remote_pbrun_service(pool, hostname, node, "start")
    except HTTPException as exc:
        return {"attempted": True, "started": False, "reason": "start_failed", "error": str(exc.detail)}
    return {"attempted": True, "started": True, "result": result}


async def _complete_remote_join_sync(
    node: dict[str, Any],
    identity: dict[str, Any],
    *,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Push state, materialize files and restart PBRun after a successful join."""

    def report(phase: str, label: str, percent: int) -> None:
        if progress_callback:
            progress_callback({"phase": phase, "label": label, "percent": percent})

    completion: dict[str, Any] = {"ok": True}
    node_id, hostname, local_node_id = _require_remote_node_ready(node, identity)
    monitor = get_monitor()
    pool = getattr(monitor, "pool", None) if monitor else None
    if not pool:
        raise HTTPException(status_code=503, detail="VPS monitor SSH pool is unavailable")
    try:
        credential_v2 = int(node.get("credential_protocol_version") or 0) >= 2
    except (TypeError, ValueError):
        credential_v2 = False
    report("pulling", "Pulling and validating remote membership delta...", 52)
    pull_result = await _pull_missing_operations_from_host(
        pool,
        hostname,
        str(node.get("remote_pbgui_dir") or ""),
        local_node_id,
        str(identity.get("cluster_id") or ""),
    )
    await _cluster_local_io(rebuild_materialized_state, _cluster_root())
    completion["pull"] = pull_result
    if credential_v2:
        report("rewrapping_credentials", "Updating credential recipients for Cluster membership...", 58)
        try:
            completion["credential_rewrap"] = await _cluster_local_io(
                _rewrap_credentials_for_current_membership,
                force_thread=True,
            )
        except CredentialPublicationError as exc:
            _log(SERVICE, f"Cluster onboarding credential rewrap blocked for {hostname}: {exc}", level="WARNING")
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except Exception as exc:
            _log(SERVICE, f"Cluster onboarding credential rewrap failed for {hostname}: {exc}", level="ERROR")
            raise HTTPException(status_code=500, detail="Cluster credential rewrap failed") from exc
    report("pushing", "Pushing missing local Cluster operations...", 64)
    push_result = await _push_missing_operations_to_remote(
        node,
        identity,
        rebuild=True,
        pool=pool,
        progress_callback=(
            lambda update: report(
                "pushing",
                "Pushing missing local Cluster operations...",
                min(74, 64 + int(10 * int(update.get("done") or 0) / max(1, int(update.get("total") or 1)))),
            )
        ),
    )
    completion["push"] = push_result

    report("materializing_v7", "Checking PB7 configuration materialization...", 76)
    v7_preview = await _run_remote_materialize_command(node, identity, "materialize-v7-preview")
    completion["v7_preview"] = v7_preview
    v7_current = _v7_materialization_current(v7_preview)
    if v7_preview.get("can_apply"):
        completion["v7_materialization"] = await _run_remote_materialize_command(node, identity, "materialize-v7", timeout=120)
        v7_current = True
    else:
        completion["v7_materialization"] = {"skipped": True, "reason": "current_or_not_applicable"}

    report("materializing_v8", "Checking PB8 configuration materialization...", 83)
    v8_preview = await _run_remote_materialize_command(node, identity, "materialize-v8-preview")
    completion["v8_preview"] = v8_preview
    v8_current = _v8_materialization_current(v8_preview)
    if v8_preview.get("can_apply"):
        completion["v8_materialization"] = await _run_remote_materialize_command(node, identity, "materialize-v8", timeout=120)
        v8_current = True
    else:
        completion["v8_materialization"] = {"skipped": True, "reason": "current_or_not_applicable"}

    report("materializing_api_keys", "Checking API-key materialization...", 89)
    api_key_preview = await _run_remote_materialize_command(node, identity, "materialize-api-keys-preview")
    completion["api_key_preview"] = api_key_preview
    api_key_current = _api_key_materialization_current(api_key_preview)
    if api_key_preview.get("can_apply"):
        completion["api_key_materialization"] = await _run_remote_materialize_command(node, identity, "materialize-api-keys", timeout=60)
        api_key_current = True
    else:
        completion["api_key_materialization"] = {"skipped": True, "reason": "current_or_not_applicable"}

    if credential_v2:
        report("materializing_credentials", "Materializing sealed Cluster credentials...", 92)
        completion["credential_preview"] = await _run_remote_materialize_command(
            node,
            identity,
            "materialize-credentials-preview",
            timeout=60,
        )
        completion["credential_materialization"] = await _run_remote_materialize_command(
            node,
            identity,
            "materialize-credentials",
            timeout=120,
        )
        report("pulling_credentials", "Pulling the current credential acknowledgement...", 95)
        completion["credential_pull"] = await _pull_missing_operations_from_host(
            pool,
            hostname,
            str(node.get("remote_pbgui_dir") or ""),
            local_node_id,
            str(identity.get("cluster_id") or ""),
        )
        local_materialized = await _cluster_local_io(rebuild_materialized_state, _cluster_root())
        lifecycle = credential_lifecycle_status(local_materialized)
        lifecycle_node = (lifecycle.get("nodes") or {}).get(node_id)
        lifecycle_node = lifecycle_node if isinstance(lifecycle_node, dict) else {}
        materialization_ack = lifecycle_node.get("materialization_ack")
        if not isinstance(materialization_ack, dict) or materialization_ack.get("current") is not True:
            raise HTTPException(
                status_code=409,
                detail="Remote credential materialization acknowledgement is not current",
            )
    else:
        completion["credential_materialization"] = {"skipped": True, "reason": "credential_protocol_v2_unavailable"}

    if _cluster_role_from_monitor_role(node.get("role")) != "vps":
        completion["pbrun_start"] = {"attempted": False, "started": False, "reason": "not_vps_runner"}
    elif not v7_current:
        completion["pbrun_start"] = {"attempted": False, "started": False, "reason": "v7_materialization_pending"}
    elif not v8_current:
        completion["pbrun_start"] = {"attempted": False, "started": False, "reason": "v8_materialization_pending"}
    elif not api_key_current:
        completion["pbrun_start"] = {"attempted": False, "started": False, "reason": "api_key_materialization_pending"}
    else:
        report("starting_pbrun", "Starting PBRun after successful materialization...", 98)
        hostname = str(node.get("pbname") or node.get("hostname") or "")
        monitor = get_monitor()
        pool = getattr(monitor, "pool", None) if monitor else None
        if not pool:
            completion["pbrun_start"] = {"attempted": True, "started": False, "reason": "ssh_pool_unavailable"}
        else:
            try:
                result = await _run_remote_pbrun_service(pool, hostname, node, "start")
                completion["pbrun_start"] = {"attempted": True, "started": True, "result": result}
            except HTTPException as exc:
                completion["pbrun_start"] = {"attempted": True, "started": False, "reason": "start_failed", "error": str(exc.detail)}
    return completion


async def _push_active_checkpoint_blobs_to_remote(
    node: dict[str, Any],
    identity: dict[str, Any],
    checkpoint: dict[str, Any],
) -> dict[str, int]:
    """Push all direct and manifest child blobs before checkpoint materialization."""

    hostname = str(node.get("pbname") or node.get("hostname") or "")
    monitor = get_monitor()
    pool = getattr(monitor, "pool", None) if monitor else None
    if not pool:
        raise HTTPException(status_code=503, detail="VPS monitor SSH pool is unavailable")
    remote_dir = str(node.get("remote_pbgui_dir") or "")
    local_node_id = str(identity.get("node_id") or "")
    refs = checkpoint.get("blob_refs") if isinstance(checkpoint, dict) else {}
    refs = refs if isinstance(refs, dict) else {}
    cluster_root = _cluster_root()

    def collect_blobs() -> tuple[list, list, list]:
        """Read all checkpoint blobs without blocking the caller's event loop."""
        config_hashes = {str(item) for item in refs.get("config") or []}
        for manifest_hash in list(config_hashes):
            raw = _read_cluster_blob(cluster_root / "config_blobs", manifest_hash)
            config_hashes.update(_manifest_file_hashes(raw))
        config_blobs = [
            {
                "hash": blob_hash,
                "raw": _read_cluster_blob(cluster_root / "config_blobs", blob_hash),
            }
            for blob_hash in sorted(config_hashes)
        ]
        secret_blobs = [
            {
                "hash": str(blob_hash),
                "raw": _read_cluster_blob(cluster_root / "secret_blobs", str(blob_hash)),
            }
            for blob_hash in refs.get("secret") or []
        ]
        sealed_blobs = [
            {
                "hash": str(blob_hash),
                "raw": _read_cluster_blob(cluster_root / "sealed_blobs", str(blob_hash)),
            }
            for blob_hash in refs.get("sealed") or []
        ]
        return config_blobs, secret_blobs, sealed_blobs

    config_blobs, secret_blobs, sealed_blobs = await _cluster_local_io(collect_blobs)
    progress = lambda _update: None
    config_result = await _push_config_blobs_to_remote(
        pool,
        hostname,
        remote_dir,
        local_node_id,
        config_blobs,
        progress,
    )
    secret_result = await _push_secret_blobs_to_remote(
        pool,
        hostname,
        remote_dir,
        local_node_id,
        secret_blobs,
        progress,
    )
    sealed_result = await _push_sealed_blobs_to_remote(
        pool,
        hostname,
        remote_dir,
        local_node_id,
        sealed_blobs,
        progress,
    )
    return {
        "config": int(config_result.get("pushed") or 0),
        "secret": int(secret_result.get("pushed") or 0),
        "sealed": int(sealed_result.get("pushed") or 0),
    }


def _parse_remote_json_result(result: Any, failure_label: str) -> dict[str, Any]:
    """Parse the last JSON line from an SSH command result."""

    stdout = str(getattr(result, "stdout", "") or "").strip()
    try:
        payload = json.loads(stdout.splitlines()[-1])
    except (IndexError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=502, detail=f"{failure_label} returned an invalid response") from exc
    if not isinstance(payload, dict):
        raise HTTPException(status_code=502, detail=f"{failure_label} returned an invalid response")
    return payload


async def _probe_cluster_node(node: dict[str, Any], identity: dict[str, Any]) -> dict[str, Any]:
    """Run a read-only restricted hello probe against one remote node."""

    node_id = str(node.get("node_id") or "")
    hostname = str(node.get("pbname") or node.get("hostname") or "")
    local_node_id = str(identity.get("node_id") or "")
    if not node_id or node_id == local_node_id:
        return {"node_id": node_id, "hostname": hostname, "status": "local", "ok": True}
    sync_mode = normalize_node_sync_mode(node)
    if node.get("enabled") is False or sync_mode == "disabled":
        return {"node_id": node_id, "hostname": hostname, "status": "disabled", "ok": False}
    if sync_mode == "outbound_only":
        return {"node_id": node_id, "hostname": hostname, "status": "outbound_only", "ok": True}
    if not str(node.get("ssh_host") or "").strip():
        return {"node_id": node_id, "hostname": hostname, "status": "config_error", "ok": False, "error": "reachable node has no SSH host"}
    if not hostname:
        return {"node_id": node_id, "hostname": hostname, "status": "missing_hostname", "ok": False}
    monitor = get_monitor()
    pool = getattr(monitor, "pool", None) if monitor else None
    if not pool:
        return {"node_id": node_id, "hostname": hostname, "status": "monitor_unavailable", "ok": False}
    command = _cluster_hello_command(str(node.get("remote_pbgui_dir") or ""), local_node_id)
    try:
        result = await pool.run(hostname, command, timeout=10)
    except Exception as exc:
        return {"node_id": node_id, "hostname": hostname, "status": "error", "ok": False, "error": str(exc)}
    if result is None:
        return {"node_id": node_id, "hostname": hostname, "status": "unreachable", "ok": False}
    exit_status = int(getattr(result, "exit_status", 1) or 0)
    if exit_status != 0:
        error = _probe_error_text(result)
        return {
            "node_id": node_id,
            "hostname": hostname,
            "status": _classify_probe_error(error),
            "ok": False,
            "error": error,
        }
    stdout = str(getattr(result, "stdout", "") or "").strip()
    try:
        payload = json.loads(stdout.splitlines()[-1])
    except (IndexError, json.JSONDecodeError):
        return {"node_id": node_id, "hostname": hostname, "status": "invalid_response", "ok": False}
    remote_cluster_id = str(payload.get("cluster_id") or "") if isinstance(payload, dict) else ""
    remote_node_id = str(payload.get("node_id") or "") if isinstance(payload, dict) else ""
    if remote_cluster_id and remote_cluster_id != str(identity.get("cluster_id") or ""):
        return {
            "node_id": node_id,
            "hostname": hostname,
            "status": "foreign_cluster",
            "ok": False,
            "remote_cluster_id": remote_cluster_id,
            "remote_node_id": remote_node_id,
        }
    if remote_node_id and remote_node_id != node_id:
        return {
            "node_id": node_id,
            "hostname": hostname,
            "status": "node_mismatch",
            "ok": False,
            "remote_cluster_id": remote_cluster_id,
            "remote_node_id": remote_node_id,
        }
    crypto_bundle = payload.get("crypto_public_bundle") if isinstance(payload, dict) else {}
    crypto_bundle = crypto_bundle if isinstance(crypto_bundle, dict) else {}
    capability = payload.get("credential_capability") if isinstance(payload, dict) else {}
    capability = capability if isinstance(capability, dict) else {}
    capabilities = payload.get("capabilities") if isinstance(payload, dict) else []
    capabilities = [str(item) for item in capabilities] if isinstance(capabilities, list) else []
    return {
        "node_id": node_id,
        "hostname": hostname,
        "status": "ok",
        "ok": True,
        "remote_cluster_id": remote_cluster_id,
        "remote_node_id": remote_node_id,
        "protocol_version": payload.get("protocol_version") if isinstance(payload, dict) else None,
        "credential_protocol_version": capability.get("version"),
        "capabilities": capabilities,
        "signing_key_id": str(crypto_bundle.get("signing_key_id") or ""),
        "encryption_key_id": str(crypto_bundle.get("encryption_key_id") or ""),
        "crypto_registered": bool(
            crypto_bundle.get("signing_key_id") and crypto_bundle.get("encryption_key_id")
        ),
        "role": payload.get("role") if isinstance(payload, dict) else "",
        "cluster_ssh_fingerprint": payload.get("cluster_ssh_fingerprint") if isinstance(payload, dict) else "",
        "cluster_ssh_error": payload.get("cluster_ssh_error") if isinstance(payload, dict) else "",
    }


async def _probe_cluster_nodes(nodes: list[dict[str, Any]], identity: dict[str, Any]) -> list[dict[str, Any]]:
    """Probe remote nodes with a small concurrency limit."""

    sem = asyncio.Semaphore(5)

    async def run_one(node: dict[str, Any]) -> dict[str, Any]:
        async with sem:
            return await _probe_cluster_node(node, identity)

    return await asyncio.gather(*(run_one(node) for node in nodes))


def _node_for_id(nodes: list[dict[str, Any]], node_id: str) -> dict[str, Any]:
    """Return one materialized node by id, or an empty dict."""

    for node in nodes:
        if str(node.get("node_id") or "") == node_id:
            return dict(node)
    return {}


def _state_vector_from_operations(operations: list[dict[str, Any]]) -> dict[str, int]:
    """Build a compact state vector from loaded operations."""

    vector: dict[str, int] = {}
    for operation in operations:
        actor = str(operation.get("actor") or "")
        try:
            seq = int(operation.get("seq") or 0)
        except (TypeError, ValueError):
            continue
        if actor and seq > 0:
            vector[actor] = max(vector.get(actor, 0), seq)
    return {key: vector[key] for key in sorted(vector)}


def _atomic_write_text(path: Path, text: str) -> None:
    """Atomically write one small UTF-8 text file."""

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(str(text), encoding="utf-8")
    os.replace(tmp, path)


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    """Atomically write one JSON object."""

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=4)
        f.write("\n")
    os.replace(tmp, path)


def _validate_cluster_identifier(value: Any) -> str:
    """Validate and return a Cluster Sync cluster id."""

    text = str(value or "").strip()
    prefix = "pbgui-cluster-"
    if not text.startswith(prefix):
        raise HTTPException(status_code=409, detail="Remote returned an invalid cluster_id")
    try:
        uuid.UUID(text.removeprefix(prefix))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail="Remote returned an invalid cluster_id") from exc
    return text


def _validate_node_identifier(value: Any, label: str = "node_id") -> str:
    """Validate and return a Cluster Sync node id."""

    text = str(value or "").strip()
    prefix = "pbgui-node-"
    if not text.startswith(prefix):
        raise HTTPException(status_code=409, detail=f"Remote returned an invalid {label}")
    try:
        uuid.UUID(text.removeprefix(prefix))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=f"Remote returned an invalid {label}") from exc
    return text


def _adopt_empty_local_cluster_identity(root: Path, identity: dict[str, Any], cluster_id: str) -> dict[str, Any]:
    """Point an unused local identity at an existing cluster id."""

    current_cluster_id = str(identity.get("cluster_id") or "")
    if current_cluster_id == cluster_id:
        return {"changed": False, "identity": dict(identity)}
    try:
        operations = load_operations(root, expected_cluster_id=current_cluster_id)
    except ClusterStateError as exc:
        raise HTTPException(status_code=409, detail=f"Local cluster state is not safe to adopt: {exc}") from exc
    if operations:
        raise HTTPException(status_code=409, detail="Local cluster already has oplog entries; refusing to adopt another cluster_id")

    node_id = _validate_node_identifier(identity.get("node_id"), "local node_id")
    node_identity_path = root / "node_identity.json"
    node_identity = dict(identity)
    node_identity.update({
        "schema_version": 1,
        "cluster_id": cluster_id,
        "node_id": node_id,
        "role": str(identity.get("role") or "master"),
        "created_from_pbname": str(identity.get("created_from_pbname") or _get_master_pbname()),
    })
    _atomic_write_text(root / "cluster_id", cluster_id)
    _atomic_write_text(root / "node_id", node_id)
    _atomic_write_json(node_identity_path, node_identity)
    return {"changed": True, "identity": node_identity}


def _archive_local_cluster_state_for_join(root: Path, current_cluster_id: str) -> dict[str, Any]:
    """Archive local cluster state files before replacing them with an upstream cluster."""

    stamp = int(time.time())
    suffix = uuid.uuid4().hex[:8]
    archive_dir = root / "archives" / f"self-join-{stamp}-{suffix}"
    archive_dir.mkdir(parents=True, exist_ok=False)
    archived: list[str] = []
    for name in (
        "cluster_id",
        "node_identity.json",
        "cluster_nodes.json",
        "desired_state.json",
        "state_vector.json",
        "sync_status.json",
        "sync_request",
        "oplog",
        "config_blobs",
        "secret_blobs",
    ):
        source = root / name
        if not source.exists():
            continue
        target = archive_dir / name
        target.parent.mkdir(parents=True, exist_ok=True)
        source.rename(target)
        archived.append(name)
    return {
        "changed": bool(archived),
        "path": str(archive_dir),
        "cluster_id": str(current_cluster_id or ""),
        "items": archived,
    }


def _known_vps_config_by_hostname(hostname: str) -> dict[str, Any]:
    """Return one known VPS Manager config by hostname, if present."""

    wanted = str(hostname or "").strip()
    for config in _known_vps_configs():
        if str(config.get("hostname") or "").strip() == wanted:
            return dict(config)
    return {}


def _validate_self_join_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Validate the explicit outbound self-join request."""

    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Request body must be a JSON object")
    hostname = str(payload.get("hostname") or payload.get("upstream_hostname") or "").strip()
    if not hostname:
        raise HTTPException(status_code=400, detail="hostname is required")
    _validate_instance_name(hostname)
    known = _known_vps_config_by_hostname(hostname)
    ssh_host, ssh_user, ssh_port = _validated_ssh_target({
        "ssh_host": payload.get("ssh_host") or known.get("ssh_host") or hostname,
        "ssh_user": payload.get("ssh_user") or known.get("ssh_user") or "",
        "ssh_port": payload.get("ssh_port", known.get("ssh_port", 22)),
    })
    remote_pbgui_dir = str(payload.get("remote_pbgui_dir") or known.get("remote_pbgui_dir") or "software/pbgui").strip() or "software/pbgui"
    ssh_password = str(payload.get("ssh_password") or "")
    return {
        "hostname": hostname,
        "ssh_host": ssh_host,
        "ssh_user": ssh_user,
        "ssh_port": ssh_port,
        "ssh_password": ssh_password,
        "remote_pbgui_dir": remote_pbgui_dir,
        "reset_local_cluster_state": bool(payload.get("reset_local_cluster_state") is True),
    }


def _remote_pbgui_dir_candidates(remote_pbgui_dir: Any) -> list[str]:
    """Return remote PBGui path candidates in the same order VPS Manager probes them."""

    candidates: list[str] = []
    for item in (remote_pbgui_dir, "software/pbgui", "pbgui"):
        value = str(item or "").strip().rstrip("/")
        if value and value not in candidates:
            candidates.append(value)
    return candidates


async def _discover_remote_pbgui_dir_for_self_join(pool: Any, hostname: str, remote_pbgui_dir: str) -> dict[str, Any]:
    """Find the upstream PBGui directory using the VPS Manager path candidate order."""

    candidates = _remote_pbgui_dir_candidates(remote_pbgui_dir)
    for candidate in candidates:
        base = remote_shell_path(candidate)
        command = f"base={base}; [ -f \"$base/pbgui.ini\" ]"
        try:
            result = await pool.run(hostname, command, timeout=8)
        except Exception as exc:
            _log(SERVICE, f"Remote PBGui dir discovery failed for {hostname}: {exc}", level="ERROR")
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        if result is None:
            raise HTTPException(status_code=502, detail="Remote host is unreachable")
        if int(getattr(result, "exit_status", 1) or 0) == 0:
            return {"remote_pbgui_dir": candidate, "candidates": candidates}
    raise HTTPException(status_code=409, detail=f"pbgui.ini not found on upstream master in: {', '.join(candidates)}")


async def _run_cluster_json_command_on_host(
    pool: Any,
    hostname: str,
    remote_pbgui_dir: str,
    local_node_id: str,
    command_text: str,
    *,
    timeout: int = 30,
    failure_label: str = "Remote cluster command",
) -> dict[str, Any]:
    """Run one restricted Cluster Sync command against a named SSH-pool host."""

    command = _cluster_remote_command(remote_pbgui_dir, local_node_id, command_text)
    try:
        result = await pool.run(hostname, command, timeout=timeout)
    except Exception as exc:
        _log(SERVICE, f"{failure_label} failed for {hostname}: {exc}", level="ERROR")
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    if result is None:
        raise HTTPException(status_code=502, detail="Remote host is unreachable")
    if int(getattr(result, "exit_status", 1) or 0) != 0:
        error = _probe_error_text(result)
        _log(SERVICE, f"{failure_label} rejected by {hostname}: {error}", level="WARNING")
        raise HTTPException(status_code=409, detail=error)
    return _parse_remote_json_result(result, failure_label)


async def _run_cluster_ssh_setup_on_host(
    pool: Any,
    hostname: str,
    remote_pbgui_dir: str,
    args: list[str],
    *,
    timeout: int = 15,
) -> dict[str, Any]:
    """Run the Cluster SSH setup helper against a named SSH-pool host."""

    command = _cluster_ssh_setup_command(remote_pbgui_dir, args)
    try:
        result = await pool.run(hostname, command, timeout=timeout)
    except Exception as exc:
        _log(SERVICE, f"Remote Cluster SSH setup failed for {hostname}: {exc}", level="ERROR")
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    if result is None:
        raise HTTPException(status_code=502, detail="Remote host is unreachable")
    if int(getattr(result, "exit_status", 1) or 0) != 0:
        raise HTTPException(status_code=409, detail=_probe_error_text(result))
    payload = _parse_remote_json_result(result, "Remote Cluster SSH setup")
    if payload.get("ok") is False:
        raise HTTPException(status_code=409, detail=str(payload.get("error") or "Remote Cluster SSH setup failed"))
    return payload


def _write_cluster_blob(base_dir: Path, blob_hash: str, raw: bytes, *, secret: bool) -> None:
    """Atomically write and verify one pulled content-addressed blob."""

    text = str(blob_hash or "")
    if not text.startswith("sha256:") or len(text) != len("sha256:") + 64:
        raise HTTPException(status_code=409, detail="Remote returned an invalid blob hash")
    if hashlib.sha256(raw).hexdigest() != text.removeprefix("sha256:"):
        raise HTTPException(status_code=409, detail="Remote blob hash mismatch")
    path = _cluster_blob_path(base_dir, text)
    if secret:
        from backend.core.secure_files import atomic_write_private_bytes, ensure_private_directory_tree

        ensure_private_directory_tree(Path(base_dir), path.parent)
        atomic_write_private_bytes(path, raw)
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_bytes(raw)
        os.chmod(tmp, 0o600 if secret else 0o644)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _manifest_file_hashes(manifest_raw: bytes) -> list[str]:
    """Return file blob hashes referenced by a config manifest blob."""

    try:
        manifest = json.loads(manifest_raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=409, detail="Config manifest blob is not valid JSON") from exc
    files = manifest.get("files") if isinstance(manifest, dict) else {}
    files = files if isinstance(files, dict) else {}
    hashes: list[str] = []
    for meta in files.values():
        sha = str((meta if isinstance(meta, dict) else {}).get("sha256") or "")
        if sha:
            hashes.append(f"sha256:{sha}")
    return hashes


def _missing_config_blob_hash(exc: HTTPException) -> str:
    """Extract a missing config blob hash from a remote wrapper error."""

    if int(getattr(exc, "status_code", 0) or 0) != 409:
        return ""
    detail = str(getattr(exc, "detail", "") or "")
    marker = "missing config blob:"
    if marker not in detail:
        return ""
    start = detail.find("sha256:", detail.find(marker))
    if start < 0:
        return ""
    candidate = detail[start:start + len("sha256:") + 64]
    digest = candidate.removeprefix("sha256:")
    if len(digest) == 64 and all(char in "0123456789abcdefABCDEF" for char in digest):
        return f"sha256:{digest.lower()}"
    return ""


async def _ensure_remote_blob_on_host(
    pool: Any,
    hostname: str,
    remote_pbgui_dir: str,
    local_node_id: str,
    base_dir: Path,
    blob_hash: str,
    *,
    secret: bool,
    sealed: bool = False,
) -> tuple[bytes, bool]:
    """Ensure one local blob exists by pulling it from a reachable upstream host."""

    try:
        return (await _cluster_local_io(_read_cluster_blob, base_dir, blob_hash)), False
    except Exception:
        pass
    verb = "get-sealed-blob" if sealed else "get-secret-blob" if secret else "get-blob"
    payload = await _run_cluster_json_command_on_host(
        pool,
        hostname,
        remote_pbgui_dir,
        local_node_id,
        f"{verb} {shlex.quote(str(blob_hash))}",
        timeout=30,
        failure_label="Remote blob pull",
    )
    remote_hash = str(payload.get("hash") or blob_hash)
    if remote_hash != str(blob_hash):
        raise HTTPException(status_code=409, detail="Remote returned a different blob hash")
    try:
        raw = base64.b64decode(str(payload.get("content_b64") or ""), validate=True)
    except (binascii.Error, ValueError) as exc:
        raise HTTPException(status_code=409, detail="Remote blob payload is not valid base64") from exc
    await _cluster_local_io(_write_cluster_blob, base_dir, remote_hash, raw, secret=secret)
    return raw, True


async def _try_pull_historical_config_blob_on_host(
    pool: Any,
    hostname: str,
    remote_pbgui_dir: str,
    local_node_id: str,
    base_dir: Path,
    blob_hash: str,
) -> tuple[bytes | None, bool, str]:
    """Pull a historical config blob, deferring missing blobs for superseded ops."""

    try:
        raw, fetched = await _ensure_remote_blob_on_host(
            pool,
            hostname,
            remote_pbgui_dir,
            local_node_id,
            base_dir,
            blob_hash,
            secret=False,
        )
        return raw, fetched, ""
    except HTTPException as exc:
        missing_hash = _missing_config_blob_hash(exc)
        if missing_hash:
            return None, False, missing_hash
        raise


async def _pull_blobs_for_operations_from_host(
    pool: Any,
    hostname: str,
    remote_pbgui_dir: str,
    local_node_id: str,
    operations: list[dict[str, Any]],
) -> dict[str, int]:
    """Pull all config/API-key blobs required by received operations."""

    counts = {"config": 0, "secret": 0, "sealed": 0, "missing_config": 0}
    missing_config_hashes: set[str] = set()
    root = _cluster_root()
    config_dir = root / "config_blobs"
    secret_dir = root / "secret_blobs"
    sealed_dir = root / "sealed_blobs"
    for operation in operations:
        refs = _operation_hash_refs(operation)
        for manifest_hash in refs["config"]:
            manifest_raw, fetched, missing_hash = await _try_pull_historical_config_blob_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                config_dir,
                manifest_hash,
            )
            if missing_hash:
                missing_config_hashes.add(missing_hash)
                continue
            if manifest_raw is None:
                continue
            counts["config"] += 1 if fetched else 0
            for file_hash in _manifest_file_hashes(manifest_raw):
                _raw, file_fetched, missing_file_hash = await _try_pull_historical_config_blob_on_host(
                    pool,
                    hostname,
                    remote_pbgui_dir,
                    local_node_id,
                    config_dir,
                    file_hash,
                )
                if missing_file_hash:
                    missing_config_hashes.add(missing_file_hash)
                    continue
                counts["config"] += 1 if file_fetched else 0
        for payload_hash in refs["api_payload"]:
            _raw, fetched = await _ensure_remote_blob_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                config_dir,
                payload_hash,
                secret=False,
            )
            counts["config"] += 1 if fetched else 0
        for secret_hash in refs["secret"]:
            _raw, fetched = await _ensure_remote_blob_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                secret_dir,
                secret_hash,
                secret=True,
            )
            counts["secret"] += 1 if fetched else 0
        for sealed_hash in refs["sealed"]:
            _raw, fetched = await _ensure_remote_blob_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                sealed_dir,
                sealed_hash,
                secret=True,
                sealed=True,
            )
            counts["sealed"] += 1 if fetched else 0
    counts["missing_config"] = len(missing_config_hashes)
    return counts


async def _pull_current_desired_blobs_from_host(
    pool: Any,
    hostname: str,
    remote_pbgui_dir: str,
    local_node_id: str,
    desired_state: dict[str, Any],
) -> dict[str, int]:
    """Pull current desired config/API-key blobs and fail if any are missing."""

    counts = {"config": 0, "secret": 0, "sealed": 0}
    root = _cluster_root()
    config_dir = root / "config_blobs"
    secret_dir = root / "secret_blobs"
    sealed_dir = root / "sealed_blobs"
    instances = desired_state.get("instances") if isinstance(desired_state, dict) else {}
    instances = instances if isinstance(instances, dict) else {}
    for name in sorted(instances):
        item = instances.get(name) if isinstance(instances.get(name), dict) else {}
        manifest_hash = str(item.get("config_manifest_hash") or "")
        if not manifest_hash:
            continue
        manifest_raw, fetched = await _ensure_remote_blob_on_host(
            pool,
            hostname,
            remote_pbgui_dir,
            local_node_id,
            config_dir,
            manifest_hash,
            secret=False,
        )
        counts["config"] += 1 if fetched else 0
        for file_hash in _manifest_file_hashes(manifest_raw):
            _raw, file_fetched = await _ensure_remote_blob_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                config_dir,
                file_hash,
                secret=False,
            )
            counts["config"] += 1 if file_fetched else 0
    api_keys = desired_state.get("api_keys") if isinstance(desired_state, dict) else None
    if isinstance(api_keys, dict):
        payload_hash = str(api_keys.get("payload_hash") or "")
        if payload_hash:
            _raw, fetched = await _ensure_remote_blob_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                config_dir,
                payload_hash,
                secret=False,
            )
            counts["config"] += 1 if fetched else 0
        secret_hash = str(api_keys.get("secret_blob_hash") or "")
        if secret_hash:
            _raw, fetched = await _ensure_remote_blob_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                secret_dir,
                secret_hash,
                secret=True,
            )
            counts["secret"] += 1 if fetched else 0
    secrets = desired_state.get("secrets") if isinstance(desired_state, dict) else {}
    secrets = secrets if isinstance(secrets, dict) else {}
    for secret in secrets.values():
        if not isinstance(secret, dict):
            continue
        sealed_hash = str(secret.get("sealed_blob_hash") or "")
        if not sealed_hash:
            continue
        _raw, fetched = await _ensure_remote_blob_on_host(
            pool,
            hostname,
            remote_pbgui_dir,
            local_node_id,
            sealed_dir,
            sealed_hash,
            secret=True,
            sealed=True,
        )
        counts["sealed"] += 1 if fetched else 0
    return counts


async def _pull_missing_operations_from_host(
    pool: Any,
    hostname: str,
    remote_pbgui_dir: str,
    local_node_id: str,
    cluster_id: str,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    join_authorization: dict[str, Any] | None = None,
    join_hello: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Pull upstream operations and their blobs into the local cluster state."""

    def report_progress(update: dict[str, Any]) -> None:
        if progress_callback:
            progress_callback(dict(update))

    root = _cluster_root()

    def persist_operations(
        operations: list[dict],
        *,
        trust: dict | None = None,
        defer_credentials: bool = False,
    ) -> tuple[int, list[dict]]:
        """Validate and persist a pulled batch before returning to remote work."""
        written = 0
        deferred = []
        for operation in operations:
            if defer_credentials and str(operation.get("op") or "") in V2_CREDENTIAL_OPS:
                deferred.append(operation)
                continue
            validation = {"membership_trust": trust} if trust is not None else {}
            validate_operation(
                operation, expected_cluster_id=cluster_id, cluster_root=root,
                network_input=True, **validation,
            )
            op_path = root / "oplog" / str(operation["actor"]) / f"{int(operation['seq']):08d}.json"
            existed = op_path.exists()
            write_operation(root, operation, network_input=True, **validation)
            if not existed:
                written += 1
        return written, deferred

    join_token = (
        base64.urlsafe_b64encode(
            json.dumps(join_authorization, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).decode("ascii").rstrip("=")
        if isinstance(join_authorization, dict)
        else ""
    )
    report_progress({"phase": "pulling_vector", "done": 0, "total": 0, "remaining": 0})
    join_commands_supported = bool(join_token)
    try:
        vector_payload = await _run_cluster_json_command_on_host(
            pool,
            hostname,
            remote_pbgui_dir,
            local_node_id,
            f"join-state-vector {shlex.quote(join_token)}" if join_token else "get-state-vector",
            timeout=30,
            failure_label="Remote state-vector pull",
        )
    except HTTPException as exc:
        detail = str(exc.detail or "").lower()
        if not join_token or "unsupported" not in detail and "unexpected command" not in detail:
            raise
        join_commands_supported = False
        vector_payload = await _run_cluster_json_command_on_host(
            pool,
            hostname,
            remote_pbgui_dir,
            local_node_id,
            "get-state-vector",
            timeout=30,
            failure_label="Remote legacy state-vector pull",
        )
    remote_cluster_id = str(vector_payload.get("cluster_id") or "")
    if remote_cluster_id != str(cluster_id or ""):
        raise HTTPException(status_code=409, detail="Remote state vector belongs to a different cluster_id")
    remote_vector = _as_state_vector(vector_payload.get("state_vector") or {})
    checkpoint_result: dict[str, Any] = {"status": "not_required"}
    join_registered = False
    if vector_payload.get("active") is True:
        if not isinstance(join_authorization, dict) or not isinstance(join_hello, dict):
            local_checkpoint = await _cluster_local_io(checkpoint_status, root)
            remote_checkpoint_id = str(vector_payload.get("checkpoint_id") or "")
            if (
                local_checkpoint.get("active") is not True
                or not remote_checkpoint_id
                or remote_checkpoint_id != str(local_checkpoint.get("checkpoint_id") or "")
            ):
                raise HTTPException(status_code=409, detail="Remote history requires a checkpoint-aware join authorization")
            checkpoint_result = {
                "status": "existing_checkpoint_peer",
                "checkpoint_id": remote_checkpoint_id,
            }
        else:
            checkpoint_payload = await _run_cluster_json_command_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                f"join-checkpoint-state {shlex.quote(join_token)}",
                timeout=60,
                failure_label="Remote join checkpoint pull",
            )
            bundle = checkpoint_payload.get("bundle") if isinstance(checkpoint_payload, dict) else None
            checkpoint = bundle.get("checkpoint") if isinstance(bundle, dict) else None
            proof = bundle.get("commit_proof") if isinstance(bundle, dict) else None
            if not isinstance(checkpoint, dict) or not isinstance(proof, dict):
                raise HTTPException(status_code=409, detail="Remote checkpoint bundle is incomplete")
            coordinator_id = str(proof.get("coordinator_id") or "")
            if coordinator_id != str(join_hello.get("node_id") or ""):
                raise HTTPException(status_code=409, detail="Checkpoint-aware self-join must connect to the elected coordinator")
            anchor_public_key = str(((join_hello.get("crypto_public_bundle") or {}).get("signing_public_key") or ""))
            if not anchor_public_key:
                raise HTTPException(status_code=409, detail="Checkpoint coordinator did not provide a signing key")
            await _cluster_local_io(verify_checkpoint_commit_proof, checkpoint, proof)

            async def fetch_join_blob(kind: str, blob_hash: str, *, secret: bool) -> bytes:
                payload = await _run_cluster_json_command_on_host(
                    pool,
                    hostname,
                    remote_pbgui_dir,
                    local_node_id,
                    f"join-get-blob {shlex.quote(join_token)} {shlex.quote(kind)} {shlex.quote(blob_hash)}",
                    timeout=30,
                    failure_label="Remote join blob pull",
                )
                raw = base64.b64decode(str(payload.get("content_b64") or ""))
                await _cluster_local_io(_write_cluster_blob, root / f"{kind}_blobs", blob_hash, raw, secret=secret)
                return raw

            refs = checkpoint.get("blob_refs") or {}
            for manifest_hash in refs.get("config") or []:
                manifest_raw = await fetch_join_blob("config", str(manifest_hash), secret=False)
                for child_hash in _manifest_file_hashes(manifest_raw):
                    await fetch_join_blob("config", child_hash, secret=False)
            for blob_hash in refs.get("secret") or []:
                await fetch_join_blob("secret", str(blob_hash), secret=True)
            for blob_hash in refs.get("sealed") or []:
                await fetch_join_blob("sealed", str(blob_hash), secret=True)
            installed = await _cluster_local_io(
                install_rebootstrap_checkpoint,
                root,
                checkpoint,
                proof,
                join_authorization=join_authorization,
                join_anchor_public_key=anchor_public_key,
            )
            local_membership = (await _cluster_local_io(lambda: append_operation(
                root,
                "ADD_NODE",
                {
                    "node_id": local_node_id,
                    "role": str(join_authorization.get("role") or "master"),
                    "pbname": str(read_local_identity(root).get("created_from_pbname") or ""),
                    "membership_authorization": join_authorization,
                },
            )))
            register_result = await _run_cluster_payload_command(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                f"join-register {shlex.quote(join_token)}",
                json.dumps(local_membership, sort_keys=True, separators=(",", ":")),
                timeout=30,
            )
            if register_result is None or int(getattr(register_result, "exit_status", 1) or 0) != 0:
                raise HTTPException(status_code=409, detail=_probe_error_text(register_result))
            checkpoint_result = {
                "status": "installed",
                "checkpoint_id": str(checkpoint["checkpoint_id"]),
                "membership_op_id": str(local_membership["op_id"]),
                "quarantine_path": str(installed.get("quarantine_path") or ""),
            }
            join_registered = True
    local_vector = _as_state_vector(
        ((await _cluster_local_io(rebuild_materialized_state, root, write=False)).get("state_vector") or {})
    )
    total_missing_ops = sum(max(0, int(remote_vector.get(actor) or 0) - int(local_vector.get(actor) or 0)) for actor in remote_vector)
    pulled = 0
    deferred_v2: list[dict[str, Any]] = []
    blob_counts = {"config": 0, "secret": 0, "sealed": 0, "missing_config": 0}
    report_progress({"phase": "pulling_ops", "done": 0, "total": total_missing_ops, "remaining": total_missing_ops})
    for actor in sorted(remote_vector):
        remote_seq = int(remote_vector.get(actor) or 0)
        local_seq = int(local_vector.get(actor) or 0)
        if remote_seq <= local_seq:
            continue
        start = local_seq + 1
        while start <= remote_seq:
            end = min(remote_seq, start + 999)
            operation_command = (
                f"join-get-ops {shlex.quote(join_token)} {shlex.quote(actor)} {start} {end}"
                if join_token and join_commands_supported and not join_registered
                else f"get-ops {shlex.quote(actor)} {start} {end}"
            )
            payload = await _run_cluster_json_command_on_host(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                operation_command,
                timeout=30,
                failure_label="Remote operation pull",
            )
            missing = payload.get("missing") if isinstance(payload, dict) else []
            if missing:
                raise HTTPException(status_code=409, detail=f"Remote is missing operation(s) for {actor}: {missing}")
            operations = payload.get("operations") if isinstance(payload, dict) else []
            operations = operations if isinstance(operations, list) else []
            staged_trust = await _cluster_local_io(
                stage_membership_operations,
                root,
                operations,
                expected_cluster_id=cluster_id,
                authenticated_remote_node=str(vector_payload.get("node_id") or ""),
            )
            report_progress({"phase": "pulling_blobs", "done": pulled, "total": total_missing_ops, "remaining": max(0, total_missing_ops - pulled)})
            pulled_blobs = await _pull_blobs_for_operations_from_host(pool, hostname, remote_pbgui_dir, local_node_id, operations)
            blob_counts["config"] += int(pulled_blobs.get("config") or 0)
            blob_counts["secret"] += int(pulled_blobs.get("secret") or 0)
            blob_counts["sealed"] += int(pulled_blobs.get("sealed") or 0)
            blob_counts["missing_config"] += int(pulled_blobs.get("missing_config") or 0)
            written, deferred = await _cluster_local_io(
                persist_operations, operations, trust=staged_trust, defer_credentials=True,
            )
            pulled += written
            deferred_v2.extend(deferred)
            start = end + 1
            report_progress({"phase": "pulling_ops", "done": pulled, "total": total_missing_ops, "remaining": max(0, total_missing_ops - pulled)})
    written, _deferred = await _cluster_local_io(persist_operations, deferred_v2)
    pulled += written
    if join_token and join_commands_supported and not join_registered:
        local_membership = (await _cluster_local_io(lambda: append_operation(
            root,
            "ADD_NODE",
            {
                "node_id": local_node_id,
                "role": str(join_authorization.get("role") or "master"),
                "pbname": str(read_local_identity(root).get("created_from_pbname") or ""),
                "membership_authorization": join_authorization,
            },
        )))
        if join_commands_supported:
            register_result = await _run_cluster_payload_command(
                pool,
                hostname,
                remote_pbgui_dir,
                local_node_id,
                f"join-register {shlex.quote(join_token)}",
                json.dumps(local_membership, sort_keys=True, separators=(",", ":")),
                timeout=30,
            )
            if register_result is None or int(getattr(register_result, "exit_status", 1) or 0) != 0:
                raise HTTPException(status_code=409, detail=_probe_error_text(register_result))
        join_registered = True
        checkpoint_result = {
            "status": "legacy_history_join",
            "membership_op_id": str(local_membership["op_id"]),
        }
    materialized = await _cluster_local_io(rebuild_materialized_state, root, write=False)
    report_progress({"phase": "pulling_current_blobs", "done": pulled, "total": total_missing_ops, "remaining": 0})
    current_blob_counts = await _pull_current_desired_blobs_from_host(
        pool,
        hostname,
        remote_pbgui_dir,
        local_node_id,
        materialized.get("desired_state") if isinstance(materialized, dict) else {},
    )
    blob_counts["config"] += int(current_blob_counts.get("config") or 0)
    blob_counts["secret"] += int(current_blob_counts.get("secret") or 0)
    blob_counts["sealed"] += int(current_blob_counts.get("sealed") or 0)
    return {
        "remote_vector": remote_vector,
        "local_vector_before": local_vector,
        "pulled_ops": pulled,
        "pulled_config_blobs": blob_counts["config"],
        "pulled_secret_blobs": blob_counts["secret"],
        "pulled_sealed_blobs": blob_counts["sealed"],
        "deferred_missing_config_blobs": blob_counts["missing_config"],
        "checkpoint": checkpoint_result,
    }


def _node_payload_updates(current: dict[str, Any], desired: dict[str, Any]) -> dict[str, Any]:
    """Return desired node fields that differ from current materialized values."""

    updates: dict[str, Any] = {}
    for key, value in desired.items():
        if key == "node_id":
            continue
        current_value = current.get(key)
        if isinstance(value, list):
            current_list = current_value if isinstance(current_value, list) else []
            if [str(item) for item in current_list] != [str(item) for item in value]:
                updates[key] = value
        elif isinstance(value, bool):
            if bool(current_value) != value:
                updates[key] = value
        elif isinstance(value, int):
            try:
                same = int(current_value) == value
            except (TypeError, ValueError):
                same = False
            if not same:
                updates[key] = value
        elif str(current_value or "") != str(value or ""):
            updates[key] = value
    return updates


def _append_node_membership_if_needed(current: dict[str, Any], desired: dict[str, Any]) -> dict[str, Any]:
    """Append ADD_NODE/UPDATE_NODE for a desired node record when needed."""

    node_id = str(desired.get("node_id") or "")
    if not node_id:
        return {"changed": False, "operation": "none"}
    if not current:
        local_node_id = str(read_local_identity(_cluster_root()).get("node_id") or "")
        if node_id == local_node_id:
            append_operation(_cluster_root(), "ADD_NODE", desired)
            return {"changed": True, "operation": "ADD_NODE"}
        append_node_placeholder(_cluster_root(), desired)
        return {"changed": True, "operation": "UPDATE_NODE"}
    updates = _node_payload_updates(current, desired)
    if not updates:
        return {"changed": False, "operation": "none"}
    append_operation(_cluster_root(), "UPDATE_NODE", {"node_id": node_id, **updates})
    return {"changed": True, "operation": "UPDATE_NODE", "updated_fields": sorted(updates)}


def _self_join_transport_node(upstream: dict[str, Any], settings: dict[str, Any]) -> dict[str, Any]:
    """Build a materialized node record usable with the monitor SSH pool."""

    node = dict(upstream)
    node.update({
        "pbname": str(settings.get("hostname") or node.get("pbname") or node.get("hostname") or ""),
        "hostname": str(settings.get("hostname") or node.get("hostname") or node.get("pbname") or ""),
        "sync_mode": "reachable",
        "sync_enabled": True,
        "ssh_host": str(settings.get("ssh_host") or node.get("ssh_host") or ""),
        "ssh_user": str(settings.get("ssh_user") or node.get("ssh_user") or ""),
        "ssh_port": int(settings.get("ssh_port") or node.get("ssh_port") or 22),
        "remote_pbgui_dir": str(settings.get("remote_pbgui_dir") or node.get("remote_pbgui_dir") or "software/pbgui"),
    })
    return node


async def _self_join_existing_cluster(
    settings: dict[str, Any],
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Join this master to an existing cluster through an outbound SSH connection."""

    total_steps = 9

    def report_progress(phase: str, done: int, **extra: Any) -> None:
        if not progress_callback:
            return
        update = {"phase": phase, "done": max(0, min(total_steps, int(done))), "total": total_steps}
        update["remaining"] = max(0, total_steps - int(update["done"]))
        update.update(extra)
        progress_callback(update)

    root = _cluster_root()
    report_progress("starting", 0)
    try:
        identity = ensure_local_identity(root, role="master", pbname=_get_master_pbname())
    except ClusterStateError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    local_node_id = _validate_node_identifier(identity.get("node_id"), "local node_id")
    hostname = str(settings["hostname"])
    password_runner: _SelfJoinPasswordSSHRunner | None = None
    if str(settings.get("ssh_password") or ""):
        password_runner = _SelfJoinPasswordSSHRunner(
            hostname=hostname,
            ssh_host=str(settings.get("ssh_host") or hostname),
            ssh_user=str(settings.get("ssh_user") or ""),
            ssh_port=int(settings.get("ssh_port") or 22),
            ssh_password=str(settings.get("ssh_password") or ""),
        )
        pool = password_runner
    else:
        monitor = get_monitor()
        pool = getattr(monitor, "pool", None) if monitor else None
        if not pool:
            raise HTTPException(status_code=503, detail="VPS monitor SSH pool is unavailable")

    try:
        report_progress("discovering", 0)
        remote_dir_result = await _discover_remote_pbgui_dir_for_self_join(pool, hostname, str(settings["remote_pbgui_dir"]))
        remote_dir = str(remote_dir_result["remote_pbgui_dir"])
        settings["remote_pbgui_dir"] = remote_dir
        report_progress("hello", 1, remote_pbgui_dir=remote_dir)
        hello = await _run_cluster_json_command_on_host(
            pool,
            hostname,
            remote_dir,
            local_node_id,
            f"join-hello {shlex.quote(local_node_id)} master",
            timeout=15,
            failure_label="Upstream cluster hello",
        )
        upstream_cluster_id = _validate_cluster_identifier(hello.get("cluster_id"))
        upstream_node_id = _validate_node_identifier(hello.get("node_id"), "upstream node_id")
        if upstream_node_id == local_node_id:
            raise HTTPException(status_code=409, detail="Upstream node_id matches the local node_id; refusing to self-join the same node")

        report_progress("checking_local_state", 2)
        local_cluster_id = str(identity.get("cluster_id") or "")
        try:
            local_operations = load_operations(root, expected_cluster_id=local_cluster_id)
        except ClusterStateError as exc:
            raise HTTPException(status_code=409, detail=f"Local cluster state is not safe to self-join: {exc}") from exc
        adoption = {"changed": False}
        archive_result: dict[str, Any] = {"changed": False}
        if local_cluster_id != upstream_cluster_id:
            if local_operations:
                if not settings.get("reset_local_cluster_state"):
                    raise HTTPException(
                        status_code=409,
                        detail="Local cluster_id differs and local oplog is not empty; enable recovery to archive local cluster state before joining",
                    )
                archive_result = _archive_local_cluster_state_for_join(root, local_cluster_id)
            adoption = _adopt_empty_local_cluster_identity(root, identity, upstream_cluster_id)
            identity = dict(adoption["identity"])

        report_progress("preparing_keys", 3)
        local_key = ensure_local_cluster_ssh_material(Path(PBGDIR), role="master", pbname=_get_master_pbname())
        report_progress("pulling", 4)
        pull_result = await _pull_missing_operations_from_host(
            pool,
            hostname,
            remote_dir,
            local_node_id,
            upstream_cluster_id,
            progress_callback=lambda update: report_progress(str(update.get("phase") or "pulling"), 4, pull=update),
            join_authorization=(hello.get("join_authorization") if isinstance(hello.get("join_authorization"), dict) else None),
            join_hello=hello,
        )
        materialized = rebuild_materialized_state(root)
        local_materialization = _materialize_v7_configs(root, write=True)
        nodes = _node_list(materialized["cluster_nodes"])
        upstream_node = _node_for_id(nodes, upstream_node_id)
        local_node = _node_for_id(nodes, local_node_id)

        report_progress("reading_upstream_key", 5)
        remote_key = await _run_cluster_ssh_setup_on_host(pool, hostname, remote_dir, ["ensure-local", "--node-id", upstream_node_id])
        remote_public_key = str(remote_key.get("public_key") or hello.get("cluster_ssh_public_key") or "").strip()
        remote_fingerprint = str(remote_key.get("fingerprint") or hello.get("cluster_ssh_fingerprint") or "").strip()
        if not remote_public_key:
            raise HTTPException(status_code=409, detail="Upstream did not return a Cluster SSH public key")
        if not remote_fingerprint:
            try:
                remote_fingerprint = public_key_fingerprint(remote_public_key)
            except Exception as exc:
                raise HTTPException(status_code=409, detail="Upstream returned an invalid Cluster SSH public key") from exc
        install_result = await _run_cluster_ssh_setup_on_host(
            pool,
            hostname,
            remote_dir,
            [
                "install-authorized-key",
                "--source-node",
                local_node_id,
                "--source-public-key",
                str(local_key.get("public_key") or ""),
            ],
        )

        report_progress("registering_nodes", 6)
        upstream_desired = {
            "node_id": upstream_node_id,
            "role": _cluster_role_from_monitor_role(upstream_node.get("role") or hello.get("role") or "master"),
            "pbname": str(upstream_node.get("pbname") or upstream_node.get("hostname") or hostname),
            "hostname": str(upstream_node.get("hostname") or upstream_node.get("pbname") or hostname),
            "sync_mode": "reachable",
            "sync_enabled": True,
            "ssh_host": str(settings.get("ssh_host") or ""),
            "ssh_port": int(settings.get("ssh_port") or 22),
            "remote_pbgui_dir": remote_dir,
            "cluster_ssh_public_key": remote_public_key,
            "cluster_ssh_fingerprint": remote_fingerprint,
            "cluster_ssh_mode": "forced",
        }
        if str(settings.get("ssh_user") or ""):
            upstream_desired["ssh_user"] = str(settings.get("ssh_user") or "")
        local_ssh_host = _local_ssh_host_value(str(settings.get("ssh_host") or hostname), int(settings.get("ssh_port") or 22))
        local_ssh_user = _local_ssh_user_value()

        local_desired = {
            "node_id": local_node_id,
            "role": "master",
            "pbname": _get_master_pbname(),
            "hostname": _get_master_pbname(),
            "sync_mode": "outbound_only",
            "sync_enabled": True,
            "remote_pbgui_dir": _local_pbgui_dir_value(),
            "sync_peers": [upstream_node_id],
            "cluster_ssh_public_key": str(local_key.get("public_key") or ""),
            "cluster_ssh_fingerprint": str(local_key.get("fingerprint") or ""),
            "cluster_ssh_mode": "forced",
        }
        join_authorization = hello.get("join_authorization")
        if not isinstance(join_authorization, dict):
            raise HTTPException(status_code=409, detail="Upstream did not provide signed join authorization")
        local_desired["membership_authorization"] = join_authorization
        if local_ssh_host:
            local_desired["ssh_host"] = local_ssh_host
            local_desired["ssh_port"] = 22
        if local_ssh_user:
            local_desired["ssh_user"] = local_ssh_user
        local_membership = _append_node_membership_if_needed(local_node, local_desired)
        upstream_membership = _append_node_membership_if_needed(upstream_node, upstream_desired)
        materialized = rebuild_materialized_state(root)
        upstream_node = _node_for_id(_node_list(materialized["cluster_nodes"]), upstream_node_id)
        transport_node = _self_join_transport_node(upstream_node, settings)
        report_progress("pushing_registration", 7)
        push_result = await _push_missing_operations_to_remote(
            transport_node,
            identity,
            rebuild=True,
            pool=pool,
            progress_callback=lambda update: report_progress(str(update.get("phase") or "pushing_registration"), 7, push=update),
        )
        report_progress("done", 9)
        return {
            "ok": True,
            "cluster_id": upstream_cluster_id,
            "local_node_id": local_node_id,
            "upstream_node_id": upstream_node_id,
            "upstream_hostname": hostname,
            "remote_pbgui_dir": remote_dir,
            "remote_pbgui_dir_candidates": remote_dir_result.get("candidates") or [],
            "adopted_local_identity": bool(adoption.get("changed")),
            "archived_local_cluster_state": archive_result,
            "pull": pull_result,
            "local_materialization": local_materialization,
            "membership": {
                "upstream": upstream_membership,
                "local": local_membership,
            },
            "cluster_ssh": {
                "upstream_fingerprint": remote_fingerprint,
                "local_fingerprint": str(local_key.get("fingerprint") or ""),
                "authorized_key_changed": bool(install_result.get("changed")),
            },
            "push": push_result,
            "message": "Joined existing cluster through outbound SSH and pushed this master registration upstream.",
        }
    finally:
        if password_runner is not None:
            await password_runner.close()


async def _run_remote_join(
    node: dict[str, Any],
    identity: dict[str, Any],
    *,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Initialize remote cluster identity for one known node."""

    node_id = str(node.get("node_id") or "")
    hostname = str(node.get("pbname") or node.get("hostname") or "")
    local_node_id = str(identity.get("node_id") or "")
    if not node_id or node_id == local_node_id:
        raise HTTPException(status_code=400, detail="Cannot join the local node")
    sync_mode = normalize_node_sync_mode(node)
    if node.get("enabled") is False or sync_mode == "disabled":
        raise HTTPException(status_code=400, detail="Cluster node is disabled")
    if sync_mode == "outbound_only":
        raise HTTPException(status_code=400, detail="Cluster node is outbound-only")
    if not str(node.get("ssh_host") or "").strip():
        raise HTTPException(status_code=400, detail="Reachable cluster node has no SSH host")
    if not hostname:
        raise HTTPException(status_code=400, detail="Cluster node has no hostname")
    monitor = get_monitor()
    pool = getattr(monitor, "pool", None) if monitor else None
    if not pool:
        raise HTTPException(status_code=503, detail="VPS monitor SSH pool is unavailable")

    role = _cluster_role_from_monitor_role(node.get("role"))
    pbrun_stop_result: dict[str, Any] | None = None
    if role == "vps":
        if progress_callback:
            progress_callback({"phase": "stopping_pbrun", "label": "Stopping PBRun for the identity transition...", "percent": 44})
        pbrun_stop_result = await _stop_remote_pbrun_for_join(pool, hostname, node)

    if progress_callback:
        progress_callback({"phase": "joining", "label": "Writing the verified remote Cluster identity...", "percent": 48})
    checkpoint_bundle = await _cluster_local_io(active_checkpoint_bundle, _cluster_root())
    try:
        if checkpoint_bundle is None:
            command = await _cluster_local_io(
                _cluster_join_command,
                str(node.get("remote_pbgui_dir") or ""),
                local_node_id,
                str(identity.get("cluster_id") or ""),
                node,
            )
            result = await pool.run(hostname, command, timeout=15)
        else:
            proof = checkpoint_bundle["commit_proof"]
            if str(proof.get("coordinator_id") or "") != local_node_id:
                raise HTTPException(
                    status_code=409,
                    detail="Checkpoint-based joins must be started from the elected checkpoint coordinator",
                )
            def build_join_payload() -> str:
                """Read local keys and authorize the checkpoint join in one worker."""
                authorization = create_join_authorization(_cluster_root(), node_id, role)
                local_keys = ensure_node_key_material(_cluster_root())
                anchor_public_key = str(
                    local_keys.public_bundle(local_node_id, str(identity.get("role") or "master"))["signing_public_key"]
                )
                join_payload = json.dumps({
                    "cluster_id": str(identity.get("cluster_id") or ""),
                    "node_id": node_id,
                    "role": role,
                    "pbname": str(node.get("pbname") or node.get("hostname") or ""),
                    "authorization": authorization,
                    "anchor_public_key": anchor_public_key,
                    "checkpoint": checkpoint_bundle["checkpoint"],
                    "commit_proof": proof,
                }, sort_keys=True, separators=(",", ":"))
                return join_payload

            join_payload = await _cluster_local_io(build_join_payload)
            result = await _run_cluster_payload_command(
                pool,
                hostname,
                str(node.get("remote_pbgui_dir") or ""),
                local_node_id,
                "join-checkpoint",
                join_payload,
                timeout=60,
            )
    except Exception as exc:
        _log(SERVICE, f"Remote cluster join failed for {hostname}: {exc}", level="ERROR")
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    if result is None:
        raise HTTPException(status_code=502, detail="Remote host is unreachable")
    exit_status = int(getattr(result, "exit_status", 1) or 0)
    if exit_status != 0:
        error = _probe_error_text(result)
        _log(SERVICE, f"Remote cluster join rejected by {hostname}: {error}", level="WARNING")
        raise HTTPException(status_code=409, detail=error)
    stdout = str(getattr(result, "stdout", "") or "").strip()
    try:
        payload = json.loads(stdout.splitlines()[-1])
    except (IndexError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=502, detail="Remote join returned an invalid response") from exc
    remote_cluster_id = str(payload.get("cluster_id") or "") if isinstance(payload, dict) else ""
    remote_node_id = str(payload.get("node_id") or "") if isinstance(payload, dict) else ""
    if remote_cluster_id != str(identity.get("cluster_id") or ""):
        raise HTTPException(status_code=409, detail="Remote joined a different cluster_id")
    if remote_node_id != node_id:
        raise HTTPException(status_code=409, detail="Remote joined a different node_id")
    try:
        post_join_probe = await _probe_cluster_node(node, identity)
        completion_node = _node_with_probe_capability(node, post_join_probe)
        checkpoint_blobs = (
            await _push_active_checkpoint_blobs_to_remote(completion_node, identity, checkpoint_bundle["checkpoint"])
            if checkpoint_bundle is not None
            else {"config": 0, "secret": 0, "sealed": 0}
        )
        completion = await _complete_remote_join_sync(
            completion_node,
            identity,
            progress_callback=progress_callback,
        )
        completion["checkpoint_blobs"] = checkpoint_blobs
        completion["post_join_probe"] = post_join_probe
    except HTTPException as exc:
        completion = {"ok": False, "status_code": exc.status_code, "error": str(exc.detail)}
    except Exception as exc:
        _log(SERVICE, f"Remote post-join sync failed for {hostname}: {exc}", level="ERROR")
        completion = {"ok": False, "error": str(exc)}
    return {
        "ok": True,
        "node_id": node_id,
        "hostname": hostname,
        "remote_cluster_id": remote_cluster_id,
        "remote_node_id": remote_node_id,
        "role": payload.get("role") if isinstance(payload, dict) else node.get("role"),
        "pbrun_stopped": bool(pbrun_stop_result),
        "completion": completion,
    }


def _require_remote_node_ready(node: dict[str, Any], identity: dict[str, Any]) -> tuple[str, str, str]:
    """Validate a materialized node is usable for remote reads."""

    node_id = str(node.get("node_id") or "")
    hostname = str(node.get("pbname") or node.get("hostname") or "")
    local_node_id = str(identity.get("node_id") or "")
    if not node_id or node_id == local_node_id:
        raise HTTPException(status_code=400, detail="Cannot read the local node as a remote")
    sync_mode = normalize_node_sync_mode(node)
    if node.get("enabled") is False or sync_mode == "disabled":
        raise HTTPException(status_code=400, detail="Cluster node is disabled")
    if sync_mode == "outbound_only":
        raise HTTPException(status_code=400, detail="Cluster node is outbound-only")
    if not str(node.get("ssh_host") or "").strip():
        raise HTTPException(status_code=400, detail="Reachable cluster node has no SSH host")
    if not hostname:
        raise HTTPException(status_code=400, detail="Cluster node has no hostname")
    return node_id, hostname, local_node_id


async def _run_remote_read_command(
    node: dict[str, Any],
    identity: dict[str, Any],
    verb: str,
    *,
    pool: Any | None = None,
    isolated: bool = False,
) -> dict[str, Any]:
    """Run one read-only Cluster Sync command against a remote node."""

    node_id, hostname, local_node_id = _require_remote_node_ready(node, identity)
    if isolated:
        client = SshClusterPeerClient(timeout=30, connect_timeout=8, cluster_root=_cluster_root())
        try:
            payload = await asyncio.to_thread(client.run, node, local_node_id, verb)
        except Exception as exc:
            _log(SERVICE, f"Isolated cluster read failed for {hostname}: {exc}", level="ERROR")
            raise HTTPException(status_code=502, detail=str(exc)) from exc
    else:
        if pool is None:
            monitor = get_monitor()
            pool = getattr(monitor, "pool", None) if monitor else None
        if not pool:
            raise HTTPException(status_code=503, detail="VPS monitor SSH pool is unavailable")
        command = _cluster_state_read_command(str(node.get("remote_pbgui_dir") or ""), local_node_id, verb)
        try:
            result = await pool.run(hostname, command, timeout=15)
        except Exception as exc:
            _log(SERVICE, f"Remote cluster read failed for {hostname}: {exc}", level="ERROR")
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        if result is None:
            raise HTTPException(status_code=502, detail="Remote host is unreachable")
        exit_status = int(getattr(result, "exit_status", 1) or 0)
        if exit_status != 0:
            error = _probe_error_text(result)
            _log(SERVICE, f"Remote cluster read rejected by {hostname}: {error}", level="WARNING")
            raise HTTPException(status_code=409, detail=error)
        payload = _parse_remote_json_result(result, "Remote cluster read")
    remote_cluster_id = str(payload.get("cluster_id") or "")
    remote_node_id = str(payload.get("node_id") or "")
    if remote_cluster_id and remote_cluster_id != str(identity.get("cluster_id") or ""):
        raise HTTPException(status_code=409, detail="Remote belongs to a different cluster_id")
    if remote_node_id and remote_node_id != node_id:
        raise HTTPException(status_code=409, detail="Remote reports a different node_id")
    return payload


async def _run_remote_materialize_command(
    node: dict[str, Any],
    identity: dict[str, Any],
    verb: str,
    *,
    timeout: int = 30,
) -> dict[str, Any]:
    """Run one remote V7 config materialization command."""

    node_id, hostname, local_node_id = _require_remote_node_ready(node, identity)
    monitor = get_monitor()
    pool = getattr(monitor, "pool", None) if monitor else None
    if not pool:
        raise HTTPException(status_code=503, detail="VPS monitor SSH pool is unavailable")
    command = _cluster_materialize_command(str(node.get("remote_pbgui_dir") or ""), local_node_id, verb)
    try:
        result = await pool.run(hostname, command, timeout=timeout)
    except Exception as exc:
        _log(SERVICE, f"Remote cluster materialize failed for {hostname}: {exc}", level="ERROR")
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    if result is None:
        raise HTTPException(status_code=502, detail="Remote host is unreachable")
    exit_status = int(getattr(result, "exit_status", 1) or 0)
    if exit_status != 0:
        error = _probe_error_text(result)
        _log(SERVICE, f"Remote cluster materialize rejected by {hostname}: {error}", level="WARNING")
        raise HTTPException(status_code=409, detail=error)
    payload = _parse_remote_json_result(result, "Remote materialize")
    remote_cluster_id = str(payload.get("cluster_id") or "")
    remote_node_id = str(payload.get("node_id") or "")
    if remote_cluster_id and remote_cluster_id != str(identity.get("cluster_id") or ""):
        raise HTTPException(status_code=409, detail="Remote belongs to a different cluster_id")
    if remote_node_id and remote_node_id != node_id:
        raise HTTPException(status_code=409, detail="Remote reports a different node_id")
    return payload


async def _optional_json_payload(request: Request | None) -> dict[str, Any]:
    """Return a JSON request body when present."""

    if request is None:
        return {}
    try:
        payload = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _normalize_ssh_passwords(payload: Any) -> dict[str, str]:
    """Return a sanitized per-node SSH password map from an API payload."""

    if not isinstance(payload, dict):
        return {}
    raw = payload.get("ssh_passwords")
    if not isinstance(raw, dict):
        return {}
    result: dict[str, str] = {}
    for key, value in raw.items():
        node_key = str(key or "").strip()
        password = str(value or "")
        if node_key and password:
            result[node_key] = password
    return result


def _ssh_password_for_node(node: dict[str, Any], passwords: dict[str, str] | None) -> str:
    """Return a temporary SSH password for one node if the caller supplied one."""

    if not passwords:
        return ""
    for key in (node.get("node_id"), node.get("pbname"), node.get("hostname"), node.get("ssh_host")):
        text = str(key or "").strip()
        if text and text in passwords:
            return str(passwords[text] or "")
    return ""


async def _run_direct_cluster_ssh_setup(node: dict[str, Any], command: str, *, timeout: int = 15, ssh_password: str = "") -> Any:
    """Run Cluster SSH setup directly via a node's stored SSH metadata."""

    label = str(node.get("pbname") or node.get("hostname") or node.get("node_id") or "remote node")
    ssh_host, ssh_user, ssh_port = _validated_ssh_target(node)
    if not ssh_host:
        raise HTTPException(status_code=400, detail="Reachable cluster node has no SSH host")
    conn: asyncssh.SSHClientConnection | None = None
    try:
        conn = await asyncio.wait_for(
            asyncssh.connect(
                host=ssh_host,
                port=ssh_port,
                username=ssh_user or None,
                password=str(ssh_password or "") or None,
                known_hosts=known_hosts_files(),
                keepalive_interval=10,
            ),
            timeout=10,
        )
        return await asyncio.wait_for(conn.run(command, check=False), timeout=timeout)
    except asyncssh.PermissionDenied as exc:
        raise HTTPException(status_code=502, detail=f"SSH authentication failed for {label}") from exc
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=502, detail=f"SSH connection to {label} timed out") from exc
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"SSH connection to {label} failed: {exc}") from exc
    finally:
        if conn is not None:
            conn.close()
            wait_closed = getattr(conn, "wait_closed", None)
            if callable(wait_closed):
                try:
                    await wait_closed()
                except Exception:
                    pass


async def _run_remote_cluster_ssh_setup(node: dict[str, Any], identity: dict[str, Any], args: list[str], *, timeout: int = 15, ssh_passwords: dict[str, str] | None = None) -> dict[str, Any]:
    """Run the remote Cluster SSH setup helper through monitor SSH or stored node SSH metadata."""

    node_id, hostname, _local_node_id = _require_remote_node_ready(node, identity)
    monitor = get_monitor()
    pool = getattr(monitor, "pool", None) if monitor else None
    command = _cluster_ssh_setup_command(str(node.get("remote_pbgui_dir") or ""), args)
    result = None
    try:
        result = await pool.run(hostname, command, timeout=timeout) if pool else None
    except Exception as exc:
        _log(SERVICE, f"Remote Cluster SSH setup via monitor pool failed for {hostname}: {exc}; trying direct SSH metadata", level="WARNING")
    if result is None:
        result = await _run_direct_cluster_ssh_setup(node, command, timeout=timeout, ssh_password=_ssh_password_for_node(node, ssh_passwords))
    exit_status = int(getattr(result, "exit_status", 1) or 0)
    if exit_status != 0:
        error = _probe_error_text(result)
        raise HTTPException(status_code=409, detail=error)
    payload = _parse_remote_json_result(result, "Remote Cluster SSH setup")
    if payload.get("ok") is False:
        raise HTTPException(status_code=409, detail=str(payload.get("error") or "Remote Cluster SSH setup failed"))
    payload.setdefault("node_id", node_id)
    payload.setdefault("hostname", hostname)
    return payload


def _append_node_update_if_changed(node_id: str, current: dict[str, Any], updates: dict[str, Any]) -> bool:
    """Append UPDATE_NODE when any requested field differs."""

    clean_updates = {key: value for key, value in updates.items() if value not in {None, ""}}
    if not clean_updates:
        return False
    if all(str(current.get(key) or "") == str(value or "") for key, value in clean_updates.items()):
        return False
    append_operation(_cluster_root(), "UPDATE_NODE", {"node_id": node_id, **clean_updates})
    return True


async def _repair_node_cluster_ssh(node: dict[str, Any], identity: dict[str, Any], nodes: list[dict[str, Any]], *, ssh_passwords: dict[str, str] | None = None) -> dict[str, Any]:
    """Repair Cluster SSH key trust for one node and persist discovered key metadata."""

    node_id = str(node.get("node_id") or "")
    local_node_id = str(identity.get("node_id") or "")
    if not node_id:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    local_key = await _cluster_local_io(lambda: ensure_local_cluster_ssh_material(
        Path(PBGDIR), role=str(identity.get("role") or "master"), pbname=_get_master_pbname(),
    ))
    def persist_metadata(updates: dict[str, Any]) -> tuple[bool, dict]:
        """Persist discovered SSH metadata and finish its local rebuild together."""
        changed = _append_node_update_if_changed(node_id, node, updates)
        materialized = rebuild_materialized_state(_cluster_root()) if changed else _load_cluster_snapshot()
        return changed, materialized

    installed: list[dict[str, Any]] = []
    missing_source_keys: list[dict[str, str]] = []
    updates: dict[str, Any] = {}

    if node_id == local_node_id:
        local_public_key = str(local_key.get("public_key") or "").strip()
        updates = {
            "cluster_ssh_public_key": local_public_key,
            "cluster_ssh_fingerprint": str(local_key.get("fingerprint") or ""),
            "cluster_ssh_mode": "forced",
        }
        changed, materialized = await _cluster_local_io(persist_metadata, updates)
        updated = _node_for_id(_node_list(materialized["cluster_nodes"]), node_id)
        outbound_installed, outbound_install_errors = await _install_node_key_on_sync_peers(updated or node, identity, nodes, local_public_key, ssh_passwords=ssh_passwords)
        return {
            "ok": True,
            "node_id": node_id,
            "local": True,
            "changed": changed,
            "node": updated,
            "installed": [],
            "outbound_installed": outbound_installed,
            "outbound_install_errors": outbound_install_errors,
            "missing_source_keys": [],
        }

    remote_key = await _run_remote_cluster_ssh_setup(node, identity, ["ensure-local", "--node-id", node_id], ssh_passwords=ssh_passwords)
    remote_public_key = str(remote_key.get("public_key") or "").strip()
    if not remote_public_key:
        raise HTTPException(status_code=409, detail="Remote did not return a Cluster SSH public key")
    remote_fingerprint = str(remote_key.get("fingerprint") or "").strip() or public_key_fingerprint(remote_public_key)

    master_install = await _run_remote_cluster_ssh_setup(
        node,
        identity,
        [
            "install-authorized-key",
            "--source-node",
            local_node_id,
            "--source-public-key",
            str(local_key.get("public_key") or ""),
        ],
        ssh_passwords=ssh_passwords,
    )
    installed.append({"source_node_id": local_node_id, "changed": bool(master_install.get("changed")), "role": "master"})

    for source in nodes:
        source_id = str(source.get("node_id") or "")
        if not source_id or source_id in {local_node_id, node_id}:
            continue
        sync_peers = source.get("sync_peers") if isinstance(source.get("sync_peers"), list) else []
        if node_id not in {str(item) for item in sync_peers}:
            continue
        source_public_key = str(source.get("cluster_ssh_public_key") or "").strip()
        if not source_public_key:
            missing_source_keys.append({"node_id": source_id, "reason": "source node has no known Cluster SSH public key"})
            continue
        result = await _run_remote_cluster_ssh_setup(
            node,
            identity,
            ["install-authorized-key", "--source-node", source_id, "--source-public-key", source_public_key],
            ssh_passwords=ssh_passwords,
        )
        installed.append({"source_node_id": source_id, "changed": bool(result.get("changed")), "role": str(source.get("role") or "node")})

    outbound_installed, outbound_install_errors = await _install_node_key_on_sync_peers(node, identity, nodes, remote_public_key, ssh_passwords=ssh_passwords)

    updates = {
        "cluster_ssh_public_key": remote_public_key,
        "cluster_ssh_fingerprint": remote_fingerprint,
        "cluster_ssh_mode": "forced",
    }
    changed, materialized = await _cluster_local_io(persist_metadata, updates)
    updated = _node_for_id(_node_list(materialized["cluster_nodes"]), node_id)
    return {
        "ok": True,
        "node_id": node_id,
        "local": False,
        "changed": changed,
        "node": updated,
        "remote_key": {"fingerprint": remote_fingerprint},
        "installed": installed,
        "outbound_installed": outbound_installed,
        "outbound_install_errors": outbound_install_errors,
        "missing_source_keys": missing_source_keys,
    }


async def _install_node_key_on_sync_peers(source_node: dict[str, Any], identity: dict[str, Any], nodes: list[dict[str, Any]], source_public_key: str, *, ssh_passwords: dict[str, str] | None = None) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Install one node's Cluster SSH key on its configured outbound sync peers."""

    source_id = str(source_node.get("node_id") or "")
    local_node_id = str(identity.get("node_id") or "")
    sync_peer_ids = {str(item) for item in source_node.get("sync_peers") if str(item)} if isinstance(source_node.get("sync_peers"), list) else set()
    outbound_installed: list[dict[str, Any]] = []
    outbound_install_errors: list[dict[str, str]] = []
    for target in nodes:
        target_id = str(target.get("node_id") or "")
        if not target_id or target_id == source_id or target_id not in sync_peer_ids:
            continue
        try:
            if target_id == local_node_id:
                result = await _cluster_local_io(
                    install_authorized_cluster_key,
                    pbgdir=Path(PBGDIR),
                    source_node_id=source_id,
                    source_public_key=source_public_key,
                )
            else:
                result = await _run_remote_cluster_ssh_setup(
                    target,
                    identity,
                    ["install-authorized-key", "--source-node", source_id, "--source-public-key", source_public_key],
                    ssh_passwords=ssh_passwords,
                )
            outbound_installed.append({"target_node_id": target_id, "changed": bool(result.get("changed")), "role": str(target.get("role") or "node")})
        except HTTPException as exc:
            outbound_install_errors.append({"target_node_id": target_id, "reason": str(exc.detail)})
    return outbound_installed, outbound_install_errors


def _as_state_vector(value: Any) -> dict[str, int]:
    """Normalize a state-vector payload into actor sequence integers."""

    if not isinstance(value, dict):
        return {}
    result: dict[str, int] = {}
    for actor, seq in value.items():
        try:
            result[str(actor)] = max(0, int(seq or 0))
        except (TypeError, ValueError):
            result[str(actor)] = 0
    return result


def _compare_state_vectors(local: dict[str, int], remote: dict[str, int]) -> dict[str, Any]:
    """Return a compact read-only diff between local and remote state vectors."""

    rows: list[dict[str, Any]] = []
    counts = {"equal": 0, "local_ahead": 0, "remote_ahead": 0}
    for actor in sorted(set(local) | set(remote)):
        local_seq = int(local.get(actor, 0))
        remote_seq = int(remote.get(actor, 0))
        if local_seq == remote_seq:
            status = "equal"
        elif local_seq > remote_seq:
            status = "local_ahead"
        else:
            status = "remote_ahead"
        counts[status] += 1
        rows.append({
            "actor": actor,
            "local_seq": local_seq,
            "remote_seq": remote_seq,
            "delta": remote_seq - local_seq,
            "status": status,
        })
    return {"counts": counts, "actors": rows}


def _compare_named_records(local: dict[str, Any], remote: dict[str, Any], fields: tuple[str, ...]) -> dict[str, Any]:
    """Compare named desired-state records by a fixed set of top-level fields."""

    local_names = set(local)
    remote_names = set(remote)
    mismatches: list[dict[str, Any]] = []
    for name in sorted(local_names & remote_names):
        local_item = local.get(name) if isinstance(local.get(name), dict) else {}
        remote_item = remote.get(name) if isinstance(remote.get(name), dict) else {}
        diff_fields = [field for field in fields if str(local_item.get(field) or "") != str(remote_item.get(field) or "")]
        if diff_fields:
            mismatches.append({"name": name, "fields": diff_fields})
    return {
        "local_count": len(local_names),
        "remote_count": len(remote_names),
        "missing_on_remote": sorted(local_names - remote_names),
        "missing_locally": sorted(remote_names - local_names),
        "mismatches": mismatches,
    }


def _compare_desired_states(local: dict[str, Any], remote: dict[str, Any]) -> dict[str, Any]:
    """Return a read-only desired-state comparison summary."""

    local_instances = local.get("instances") if isinstance(local, dict) else {}
    remote_instances = remote.get("instances") if isinstance(remote, dict) else {}
    local_tombstones = local.get("tombstones") if isinstance(local, dict) else {}
    remote_tombstones = remote.get("tombstones") if isinstance(remote, dict) else {}
    local_instances = local_instances if isinstance(local_instances, dict) else {}
    remote_instances = remote_instances if isinstance(remote_instances, dict) else {}
    local_tombstones = local_tombstones if isinstance(local_tombstones, dict) else {}
    remote_tombstones = remote_tombstones if isinstance(remote_tombstones, dict) else {}
    instance_diff = _compare_named_records(
        local_instances,
        remote_instances,
        ("version", "desired_state", "assigned_host", "config_manifest_hash", "conflicted"),
    )
    tombstone_diff = _compare_named_records(local_tombstones, remote_tombstones, ("version", "deleted_by", "op_id"))
    api_keys_match = (local.get("api_keys") if isinstance(local, dict) else None) == (remote.get("api_keys") if isinstance(remote, dict) else None)
    credential_fields = (
        "secrets",
        "secret_tombstones",
        "cmc_pool",
        "credential_migration",
        "credential_materialization_acks",
    )
    return {
        "instances": instance_diff,
        "tombstones": tombstone_diff,
        "api_keys_match": api_keys_match,
        "credentials_match": all(
            (local.get(field) if isinstance(local, dict) else None)
            == (remote.get(field) if isinstance(remote, dict) else None)
            for field in credential_fields
        ),
    }


def _operation_target(operation: dict[str, Any]) -> str:
    """Return a compact target label for one operation."""

    if operation.get("instance"):
        return str(operation.get("instance") or "")
    if operation.get("node_id"):
        return str(operation.get("node_id") or "")
    if operation.get("api_serial") is not None:
        return "api-keys"
    return "cluster"


def _operation_hash_refs(operation: dict[str, Any]) -> dict[str, list[str]]:
    """Return hash references that a later write phase may need to ship."""

    refs = {"config": [], "api_payload": [], "secret": [], "sealed": []}
    config_hash = str(operation.get("config_manifest_hash") or "")
    if config_hash:
        refs["config"].append(config_hash)
    payload_hash = str(operation.get("payload_hash") or "")
    if payload_hash:
        refs["api_payload"].append(payload_hash)
    secret_hash = str(operation.get("secret_blob_hash") or "")
    if secret_hash:
        refs["secret"].append(secret_hash)
    sealed_hash = str(operation.get("sealed_blob_hash") or "")
    if sealed_hash and str(operation.get("op") or "") in {
        "UPSERT_SECRET",
        "UPDATE_SECRET_RECIPIENTS",
    }:
        refs["sealed"].append(sealed_hash)
    return refs


def _pushed_operation_summary(operation: dict[str, Any], payload_result: dict[str, Any] | None = None) -> dict[str, Any]:
    """Return the compact API summary for one pushed operation."""

    payload_result = payload_result if isinstance(payload_result, dict) else {}
    return {
        "op_id": str(payload_result.get("op_id") or operation.get("op_id") or ""),
        "actor": str(payload_result.get("actor") or operation.get("actor") or ""),
        "seq": int(payload_result.get("seq") or operation.get("seq") or 0),
        "op": str(operation.get("op") or ""),
        "target": _operation_target(operation),
    }


def _canonical_json_bytes(value: Any) -> bytes:
    """Return canonical JSON bytes used for cluster content-addressed blobs."""

    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _collect_current_config_blobs(desired_state: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Collect current V7 config manifest and file blobs referenced by desired state."""

    instances = desired_state.get("instances") if isinstance(desired_state, dict) else {}
    instances = instances if isinstance(instances, dict) else {}
    blobs_by_hash: dict[str, dict[str, Any]] = {}
    skipped: list[dict[str, str]] = []
    for name in sorted(instances):
        item = instances.get(name) if isinstance(instances.get(name), dict) else {}
        expected_manifest_hash = str(item.get("config_manifest_hash") or "")
        if not expected_manifest_hash:
            continue
        try:
            _validate_instance_name(str(name))
            instance_dir = _run_v7_root() / str(name)
            manifest = build_config_manifest(instance_dir)
            actual_manifest_hash = compute_config_manifest_hash(manifest)
            if actual_manifest_hash != expected_manifest_hash:
                skipped.append({"instance": str(name), "reason": "local config manifest no longer matches desired state"})
                continue
            manifest_raw = _canonical_json_bytes(manifest)
            blobs_by_hash.setdefault(expected_manifest_hash, {
                "hash": expected_manifest_hash,
                "raw": manifest_raw,
                "kind": "manifest",
                "instance": str(name),
                "name": "manifest.json",
            })
            files = manifest.get("files") if isinstance(manifest, dict) else {}
            files = files if isinstance(files, dict) else {}
            for filename in sorted(files):
                meta = files.get(filename) if isinstance(files.get(filename), dict) else {}
                sha = str(meta.get("sha256") or "")
                if not sha:
                    continue
                _validate_instance_name(str(filename))
                path = instance_dir / str(filename)
                raw = path.read_bytes()
                blob_hash = f"sha256:{sha}"
                blobs_by_hash.setdefault(blob_hash, {
                    "hash": blob_hash,
                    "raw": raw,
                    "kind": "file",
                    "instance": str(name),
                    "name": str(filename),
                })
        except Exception as exc:
            skipped.append({"instance": str(name), "reason": str(exc)})
    return list(blobs_by_hash.values()), skipped


def _cluster_blob_path(base_dir: Path, blob_hash: str) -> Path:
    """Return the content-addressed path for one sha256 blob hash."""

    digest = str(blob_hash or "").removeprefix("sha256:")
    return Path(base_dir) / "sha256" / digest[:2] / f"{digest}.json"


def _read_cluster_blob(base_dir: Path, blob_hash: str) -> bytes:
    """Read and verify one local Cluster Sync blob."""

    text = str(blob_hash or "")
    if not text.startswith("sha256:") or len(text) != len("sha256:") + 64:
        raise ValueError("invalid blob hash")
    path = _cluster_blob_path(base_dir, text)
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != text.removeprefix("sha256:"):
        raise ValueError("blob hash mismatch")
    return raw


def _collect_current_api_key_blobs(desired_state: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, str]]]:
    """Collect current API-key payload and secret blobs referenced by desired state."""

    api_keys = desired_state.get("api_keys") if isinstance(desired_state, dict) else None
    if not isinstance(api_keys, dict):
        return [], [], []
    root = _cluster_root()
    payload_blobs: list[dict[str, Any]] = []
    secret_blobs: list[dict[str, Any]] = []
    skipped: list[dict[str, str]] = []
    payload_hash = str(api_keys.get("payload_hash") or "")
    secret_hash = str(api_keys.get("secret_blob_hash") or "")
    if payload_hash:
        try:
            payload_blobs.append({
                "hash": payload_hash,
                "raw": _read_cluster_blob(root / "config_blobs", payload_hash),
                "kind": "api_payload",
                "name": "api-keys-payload.json",
            })
        except Exception as exc:
            skipped.append({"kind": "api_payload", "hash": payload_hash, "reason": str(exc)})
    if secret_hash:
        try:
            secret_blobs.append({
                "hash": secret_hash,
                "raw": _read_cluster_blob(root / "secret_blobs", secret_hash),
                "kind": "api_secret",
                "name": "api-keys.json",
            })
        except Exception as exc:
            skipped.append({"kind": "api_secret", "hash": secret_hash, "reason": str(exc)})
    return payload_blobs, secret_blobs, skipped


def _collect_current_sealed_blobs(
    desired_state: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Collect current opaque sealed envelopes without decoding their contents."""

    secrets = desired_state.get("secrets") if isinstance(desired_state, dict) else {}
    secrets = secrets if isinstance(secrets, dict) else {}
    blobs: dict[str, dict[str, Any]] = {}
    skipped: list[dict[str, str]] = []
    root = _cluster_root() / "sealed_blobs"
    for secret_id, secret in sorted(secrets.items()):
        if not isinstance(secret, dict):
            continue
        blob_hash = str(secret.get("sealed_blob_hash") or "")
        if not blob_hash:
            continue
        try:
            blobs.setdefault(blob_hash, {
                "hash": blob_hash,
                "raw": _read_cluster_blob(root, blob_hash),
                "kind": "sealed_secret",
                "name": str(secret_id),
            })
        except Exception as exc:
            skipped.append({"kind": "sealed_secret", "hash": blob_hash, "reason": str(exc)})
    return list(blobs.values()), skipped


def _blob_batch_payload(blobs: list[dict[str, Any]]) -> str:
    """Build one JSON payload for the remote put-blobs command."""

    return json.dumps({
        "blobs": [
            {"hash": str(blob.get("hash") or ""), "content_b64": base64.b64encode(blob.get("raw") or b"").decode("ascii")}
            for blob in blobs
        ]
    }, sort_keys=True, separators=(",", ":"))


def _chunk_config_blobs(blobs: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Split config blobs into bounded JSON payload chunks."""

    chunks: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    current_size = len('{"blobs":[]}')
    for blob in blobs:
        encoded_size = len(str(blob.get("hash") or "")) + len(base64.b64encode(blob.get("raw") or b"")) + 64
        if current and current_size + encoded_size > _CONFIG_BLOB_BATCH_TARGET_BYTES:
            chunks.append(current)
            current = []
            current_size = len('{"blobs":[]}')
        current.append(blob)
        current_size += encoded_size
    if current:
        chunks.append(current)
    return chunks


def _build_operation_sync_preview(
    local_operations: list[dict[str, Any]],
    remote_vector: dict[str, int],
    *,
    local_vector: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Build a read-only preview of operations missing across the boundary."""

    effective_local_vector = _as_state_vector(local_vector or {})
    local_missing_remote: list[dict[str, Any]] = []
    push_by_op: dict[str, int] = {}
    hashes = {"config": set(), "api_payload": set(), "secret": set(), "sealed": set()}
    for operation in local_operations:
        actor = str(operation.get("actor") or "")
        seq = int(operation.get("seq") or 0)
        if not actor or seq < 1:
            continue
        effective_local_vector[actor] = max(effective_local_vector.get(actor, 0), seq)
        if seq <= int(remote_vector.get(actor, 0)):
            continue
        op_name = str(operation.get("op") or "")
        refs = _operation_hash_refs(operation)
        for key, values in refs.items():
            hashes[key].update(values)
        push_by_op[op_name] = push_by_op.get(op_name, 0) + 1
        local_missing_remote.append({
            "op_id": str(operation.get("op_id") or ""),
            "actor": actor,
            "seq": seq,
            "op": op_name,
            "target": _operation_target(operation),
            "created_at": int(operation.get("created_at") or 0),
            "hash_refs": refs,
        })

    remote_missing_local: list[dict[str, Any]] = []
    for actor in sorted(set(remote_vector) | set(effective_local_vector)):
        remote_seq = int(remote_vector.get(actor, 0))
        local_seq = int(effective_local_vector.get(actor, 0))
        if remote_seq <= local_seq:
            continue
        remote_missing_local.append({
            "actor": actor,
            "local_seq": local_seq,
            "remote_seq": remote_seq,
            "missing_count": remote_seq - local_seq,
        })

    return {
        "read_only": True,
        "local_ops_missing_on_remote": local_missing_remote,
        "remote_ops_missing_locally": remote_missing_local,
        "counts": {
            "local_ops_to_push": len(local_missing_remote),
            "remote_ops_to_pull": sum(item["missing_count"] for item in remote_missing_local),
            "actors_to_push": len({item["actor"] for item in local_missing_remote}),
            "actors_to_pull": len(remote_missing_local),
            "config_hash_refs": len(hashes["config"]),
            "api_payload_hash_refs": len(hashes["api_payload"]),
            "secret_blob_hash_refs": len(hashes["secret"]),
            "sealed_blob_hash_refs": len(hashes["sealed"]),
        },
        "push_by_op": {key: push_by_op[key] for key in sorted(push_by_op)},
    }


def _select_operations_missing_on_remote(local_operations: list[dict[str, Any]], remote_vector: dict[str, int]) -> list[dict[str, Any]]:
    """Return full local operations whose actor/seq is above the remote vector."""

    result: list[dict[str, Any]] = []
    for operation in local_operations:
        actor = str(operation.get("actor") or "")
        try:
            seq = int(operation.get("seq") or 0)
        except (TypeError, ValueError):
            continue
        if actor and seq > int(remote_vector.get(actor, 0)):
            result.append(dict(operation))
    result.sort(key=lambda item: (str(item.get("actor") or ""), int(item.get("seq") or 0), str(item.get("op_id") or "")))
    return result


async def _push_config_blobs_to_remote(
    pool: Any,
    hostname: str,
    remote_dir: str,
    local_node_id: str,
    blobs: list[dict[str, Any]],
    progress_callback: Callable[[dict[str, Any]], None],
) -> dict[str, int]:
    """Push config blobs to a remote node, preferring bulk upload."""

    if not blobs:
        progress_callback({"phase": "blobs", "done": 0, "total": 0, "remaining": 0})
        return {"pushed": 0, "total": 0, "fallback": 0}

    pushed = 0
    fallback = False
    progress_callback({"phase": "blobs", "done": 0, "total": len(blobs), "remaining": len(blobs)})
    for chunk in _chunk_config_blobs(blobs):
        payload = _blob_batch_payload(chunk)
        try:
            result = await _run_cluster_payload_command(pool, hostname, remote_dir, local_node_id, "put-blobs", payload, timeout=60)
        except Exception as exc:
            _log(SERVICE, f"Remote cluster put-blobs failed for {hostname}: {exc}", level="ERROR")
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        if result is None:
            raise HTTPException(status_code=502, detail="Remote host is unreachable")
        if int(getattr(result, "exit_status", 1) or 0) == 0:
            _parse_remote_json_result(result, "Remote put-blobs")
            pushed += len(chunk)
            progress_callback({"phase": "blobs", "done": pushed, "total": len(blobs), "remaining": len(blobs) - pushed, "bulk": True})
            continue
        error = _probe_error_text(result)
        if "unsupported command: put-blobs" not in error.lower():
            _log(SERVICE, f"Remote cluster put-blobs rejected by {hostname}: {error}", level="WARNING")
            raise HTTPException(status_code=409, detail=error)
        fallback = True
        _log(SERVICE, f"Remote cluster put-blobs unavailable on {hostname}; falling back to put-blob", level="WARNING")
        for blob in chunk:
            raw = blob.get("raw") or b""
            try:
                text_payload = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise HTTPException(status_code=409, detail="Config blob is not UTF-8; remote bulk upload is required") from exc
            try:
                single_result = await _run_cluster_payload_command(
                    pool,
                    hostname,
                    remote_dir,
                    local_node_id,
                    f"put-blob {shlex.quote(str(blob.get('hash') or ''))}",
                    text_payload,
                    timeout=30,
                )
            except Exception as exc:
                _log(SERVICE, f"Remote cluster put-blob failed for {hostname}: {exc}", level="ERROR")
                raise HTTPException(status_code=502, detail=str(exc)) from exc
            if single_result is None:
                raise HTTPException(status_code=502, detail="Remote host is unreachable")
            if int(getattr(single_result, "exit_status", 1) or 0) != 0:
                error = _probe_error_text(single_result)
                _log(SERVICE, f"Remote cluster put-blob rejected by {hostname}: {error}", level="WARNING")
                raise HTTPException(status_code=409, detail=error)
            _parse_remote_json_result(single_result, "Remote put-blob")
            pushed += 1
            progress_callback({"phase": "blobs", "done": pushed, "total": len(blobs), "remaining": len(blobs) - pushed, "bulk": False})
    return {"pushed": pushed, "total": len(blobs), "fallback": 1 if fallback else 0}


async def _push_secret_blobs_to_remote(
    pool: Any,
    hostname: str,
    remote_dir: str,
    local_node_id: str,
    blobs: list[dict[str, Any]],
    progress_callback: Callable[[dict[str, Any]], None],
) -> dict[str, int]:
    """Push API-key secret blobs to a remote node."""

    if not blobs:
        progress_callback({"phase": "secrets", "done": 0, "total": 0, "remaining": 0})
        return {"pushed": 0, "total": 0}

    pushed = 0
    progress_callback({"phase": "secrets", "done": 0, "total": len(blobs), "remaining": len(blobs)})
    for blob in blobs:
        raw = blob.get("raw") or b""
        try:
            text_payload = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise HTTPException(status_code=409, detail="Secret blob is not UTF-8 JSON") from exc
        try:
            result = await _run_cluster_payload_command(
                pool,
                hostname,
                remote_dir,
                local_node_id,
                f"put-secret-blob {shlex.quote(str(blob.get('hash') or ''))}",
                text_payload,
                timeout=30,
            )
        except Exception as exc:
            _log(SERVICE, f"Remote cluster put-secret-blob failed for {hostname}: {exc}", level="ERROR")
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        if result is None:
            raise HTTPException(status_code=502, detail="Remote host is unreachable")
        if int(getattr(result, "exit_status", 1) or 0) != 0:
            error = _probe_error_text(result)
            _log(SERVICE, f"Remote cluster put-secret-blob rejected by {hostname}: {error}", level="WARNING")
            raise HTTPException(status_code=409, detail=error)
        _parse_remote_json_result(result, "Remote put-secret-blob")
        pushed += 1
        progress_callback({"phase": "secrets", "done": pushed, "total": len(blobs), "remaining": len(blobs) - pushed})
    return {"pushed": pushed, "total": len(blobs)}


async def _push_sealed_blobs_to_remote(
    pool: Any,
    hostname: str,
    remote_dir: str,
    local_node_id: str,
    blobs: list[dict[str, Any]],
    progress_callback: Callable[[dict[str, Any]], None],
) -> dict[str, int]:
    """Push opaque current sealed envelopes before their signed operations."""

    pushed = 0
    progress_callback({"phase": "sealed", "done": 0, "total": len(blobs), "remaining": len(blobs)})
    for blob in blobs:
        raw = blob.get("raw") or b""
        try:
            payload = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise HTTPException(status_code=409, detail="Sealed credential blob is not UTF-8 JSON") from exc
        result = await _run_cluster_payload_command(
            pool,
            hostname,
            remote_dir,
            local_node_id,
            f"put-sealed-blob {shlex.quote(str(blob.get('hash') or ''))}",
            payload,
            timeout=30,
        )
        if result is None:
            raise HTTPException(status_code=502, detail="Remote host is unreachable")
        if int(getattr(result, "exit_status", 1) or 0) != 0:
            raise HTTPException(status_code=409, detail=_probe_error_text(result))
        _parse_remote_json_result(result, "Remote put-sealed-blob")
        pushed += 1
        progress_callback({
            "phase": "sealed",
            "done": pushed,
            "total": len(blobs),
            "remaining": len(blobs) - pushed,
        })
    return {"pushed": pushed, "total": len(blobs)}


async def _push_missing_operations_to_remote(
    node: dict[str, Any],
    identity: dict[str, Any],
    *,
    limit: int | None = None,
    rebuild: bool = True,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    pool: Any | None = None,
) -> dict[str, Any]:
    """Push missing local oplog entries to a remote node and optionally rebuild its materialized state."""

    def report_progress(update: dict[str, Any]) -> None:
        if progress_callback:
            progress_callback(dict(update))

    node_id, hostname, local_node_id = _require_remote_node_ready(node, identity)
    if pool is None:
        monitor = get_monitor()
        pool = getattr(monitor, "pool", None) if monitor else None
    if not pool:
        raise HTTPException(status_code=503, detail="VPS monitor SSH pool is unavailable")

    root = _cluster_root()
    remote_vector_payload = await _run_remote_read_command(node, identity, "get-state-vector", pool=pool)
    remote_vector = _as_state_vector(remote_vector_payload.get("state_vector") or {})
    local_operations = await _cluster_local_io(load_operations, root, expected_cluster_id=str(identity.get("cluster_id") or ""))
    materialized = await _cluster_local_io(rebuild_materialized_state, root, write=False)
    cutoff = (((materialized.get("desired_state") or {}).get("credential_migration") or {}).get("cutoff"))
    if isinstance(cutoff, dict):
        if int(node.get("credential_protocol_version") or 0) < int(cutoff.get("min_protocol") or 2):
            raise HTTPException(status_code=409, detail="Credential protocol downgrade rejected after cutoff")
        obsolete_hashes = set(cutoff.get("obsolete_secret_blob_hashes") or [])
        local_operations = [
            operation for operation in local_operations
            if not (
                operation.get("op") == "UPSERT_API_KEYS"
                and operation.get("secret_blob_hash") in obsolete_hashes
            )
        ]
    preview = _build_operation_sync_preview(
        local_operations,
        remote_vector,
        local_vector=_as_state_vector(materialized.get("state_vector") or {}),
    )
    counts = preview.get("counts") if isinstance(preview, dict) else {}
    if int((counts or {}).get("remote_ops_to_pull") or 0) > 0:
        raise HTTPException(status_code=409, detail="Remote has operations missing locally; pull or resolve before pushing local ops")
    operations = _select_operations_missing_on_remote(local_operations, remote_vector)
    total_missing = len(operations)
    report_progress({"phase": "pushing", "done": 0, "total": total_missing, "remaining": total_missing})
    if limit is not None and limit > 0:
        operations = operations[:limit]
    remaining_after_batch = max(0, total_missing - len(operations))
    remote_dir = str(node.get("remote_pbgui_dir") or "")

    async def rebuild_remote() -> dict[str, Any]:
        """Rebuild remote materialized state with explicit timeout reporting."""

        rebuild_command = _cluster_remote_command(remote_dir, local_node_id, "rebuild")
        try:
            rebuild_result = await pool.run(hostname, rebuild_command, timeout=120)
        except (asyncio.TimeoutError, TimeoutError) as exc:
            raise HTTPException(status_code=504, detail="Remote Cluster rebuild timed out after 120 seconds") from exc
        except Exception as exc:
            detail = str(exc).strip() or type(exc).__name__
            raise HTTPException(status_code=502, detail=f"Remote Cluster rebuild failed: {detail}") from exc
        if rebuild_result is None:
            raise HTTPException(status_code=502, detail="Remote host became unreachable before rebuild")
        if int(getattr(rebuild_result, "exit_status", 1) or 0) != 0:
            error = _probe_error_text(rebuild_result)
            _log(SERVICE, f"Remote cluster rebuild failed on {hostname}: {error}", level="WARNING")
            raise HTTPException(status_code=409, detail=error)
        return _parse_remote_json_result(rebuild_result, "Remote rebuild")

    if not operations:
        rebuild_payload = await rebuild_remote() if rebuild else None
        result = {
            "ok": True,
            "node_id": node_id,
            "hostname": hostname,
            "pushed": [],
            "counts": {"pushed": 0, "rebuilt": 1 if rebuild else 0, "local_ops_remaining": 0, "total_missing_before": 0},
            "message": "Remote already has all local operations; materialized state was rebuilt." if rebuild else "Remote already has all local operations.",
        }
        if rebuild_payload is not None:
            result["rebuild"] = rebuild_payload
        report_progress({"phase": "done", "done": 0, "total": 0, "remaining": 0})
        return result

    pushed: list[dict[str, Any]] = []
    local_materialized = await _cluster_local_io(rebuild_materialized_state, root, write=False)
    local_desired = local_materialized.get("desired_state") or {}
    config_blobs, config_blob_skips = await _cluster_local_io(_collect_current_config_blobs, local_desired)
    api_payload_blobs, secret_blobs, api_blob_skips = await _cluster_local_io(_collect_current_api_key_blobs, local_desired)
    sealed_blobs, sealed_blob_skips = await _cluster_local_io(_collect_current_sealed_blobs, local_desired)
    blob_counts = await _push_config_blobs_to_remote(
        pool,
        hostname,
        remote_dir,
        local_node_id,
        config_blobs + api_payload_blobs,
        report_progress,
    )
    secret_blob_counts = await _push_secret_blobs_to_remote(pool, hostname, remote_dir, local_node_id, secret_blobs, report_progress)
    sealed_blob_counts = await _push_sealed_blobs_to_remote(
        pool,
        hostname,
        remote_dir,
        local_node_id,
        sealed_blobs,
        report_progress,
    )

    bulk_unsupported = False
    operation_batches = [
        operations[index:index + _OPERATION_BATCH_SIZE]
        for index in range(0, len(operations), _OPERATION_BATCH_SIZE)
    ]
    for batch_index, operation_batch in enumerate(operation_batches, start=1):
        bulk_payload = json.dumps({"operations": operation_batch}, sort_keys=True, separators=(",", ":"))
        try:
            bulk_result = await _run_cluster_payload_command(
                pool,
                hostname,
                remote_dir,
                local_node_id,
                "put-ops",
                bulk_payload,
                timeout=_OPERATION_BATCH_TIMEOUT_SECONDS,
            )
        except (asyncio.TimeoutError, TimeoutError) as exc:
            detail = (
                f"Remote operation batch {batch_index}/{len(operation_batches)} timed out after "
                f"{_OPERATION_BATCH_TIMEOUT_SECONDS} seconds; retry will resume from the remote state vector"
            )
            _log(SERVICE, f"Remote cluster put-ops timed out for {hostname}: {detail}", level="ERROR")
            raise HTTPException(status_code=504, detail=detail) from exc
        except Exception as exc:
            error = str(exc).strip() or type(exc).__name__
            _log(SERVICE, f"Remote cluster put-ops failed for {hostname}: {error}", level="ERROR")
            raise HTTPException(status_code=502, detail=f"Remote operation batch failed: {error}") from exc
        if bulk_result is None:
            raise HTTPException(status_code=502, detail="Remote host is unreachable")
        if int(getattr(bulk_result, "exit_status", 1) or 0) == 0:
            payload_result = _parse_remote_json_result(bulk_result, "Remote put-ops")
            returned = payload_result.get("operations") if isinstance(payload_result, dict) else []
            returned = returned if isinstance(returned, list) else []
            for index, operation in enumerate(operation_batch):
                item_result = returned[index] if index < len(returned) and isinstance(returned[index], dict) else None
                pushed.append(_pushed_operation_summary(operation, item_result))
            report_progress({
                "phase": "pushing",
                "done": len(pushed),
                "total": total_missing,
                "remaining": max(0, total_missing - len(pushed)),
                "bulk": True,
            })
            continue
        error = _probe_error_text(bulk_result)
        bulk_unsupported = "unsupported command: put-ops" in error.lower()
        if not bulk_unsupported:
            _log(SERVICE, f"Remote cluster put-ops rejected by {hostname}: {error}", level="WARNING")
            raise HTTPException(status_code=409, detail=error)
        _log(SERVICE, f"Remote cluster put-ops unavailable on {hostname}; falling back to put-op", level="WARNING")
        break

    if bulk_unsupported:
        for operation in operations[len(pushed):]:
            payload = json.dumps(operation, sort_keys=True, separators=(",", ":"))
            try:
                result = await _run_cluster_payload_command(pool, hostname, remote_dir, local_node_id, "put-op", payload, timeout=30)
            except Exception as exc:
                _log(SERVICE, f"Remote cluster put-op failed for {hostname}: {exc}", level="ERROR")
                raise HTTPException(status_code=502, detail=str(exc)) from exc
            if result is None:
                raise HTTPException(status_code=502, detail="Remote host is unreachable")
            exit_status = int(getattr(result, "exit_status", 1) or 0)
            if exit_status != 0:
                error = _probe_error_text(result)
                _log(SERVICE, f"Remote cluster put-op rejected by {hostname}: {error}", level="WARNING")
                raise HTTPException(status_code=409, detail=error)
            payload_result = _parse_remote_json_result(result, "Remote put-op")
            pushed.append(_pushed_operation_summary(operation, payload_result))
            report_progress({
                "phase": "pushing",
                "done": len(pushed),
                "total": total_missing,
                "remaining": max(0, total_missing - len(pushed)),
                "current": pushed[-1],
                "bulk": False,
            })

    if not rebuild:
        return {
            "ok": True,
            "node_id": node_id,
            "hostname": hostname,
            "pushed": pushed,
            "counts": {
                "pushed": len(pushed),
                "rebuilt": 0,
                "local_ops_remaining": remaining_after_batch,
                "total_missing_before": total_missing,
                "config_blobs_pushed": int(blob_counts.get("pushed") or 0),
                "config_blobs_total": int(blob_counts.get("total") or 0),
                "config_blobs_skipped": len(config_blob_skips),
                "secret_blobs_pushed": int(secret_blob_counts.get("pushed") or 0),
                "secret_blobs_total": int(secret_blob_counts.get("total") or 0),
                "api_blobs_skipped": len(api_blob_skips),
                "config_hash_refs": int((counts or {}).get("config_hash_refs") or 0),
                "api_payload_hash_refs": int((counts or {}).get("api_payload_hash_refs") or 0),
                "secret_blob_hash_refs": int((counts or {}).get("secret_blob_hash_refs") or 0),
                "sealed_blobs_pushed": int(sealed_blob_counts.get("pushed") or 0),
                "sealed_blobs_total": int(sealed_blob_counts.get("total") or 0),
                "sealed_blobs_skipped": len(sealed_blob_skips),
                "sealed_blob_hash_refs": int((counts or {}).get("sealed_blob_hash_refs") or 0),
            },
            "config_blob_skips": config_blob_skips,
            "api_blob_skips": api_blob_skips,
            "sealed_blob_skips": sealed_blob_skips,
            "message": "Config/API blobs and missing local operations were pushed. Remote materialized state was not rebuilt yet.",
        }

    report_progress({
        "phase": "rebuilding",
        "done": len(pushed),
        "total": total_missing,
        "remaining": remaining_after_batch,
    })
    rebuild_payload = await rebuild_remote()
    result = {
        "ok": True,
        "node_id": node_id,
        "hostname": hostname,
        "pushed": pushed,
        "rebuild": rebuild_payload,
        "counts": {
            "pushed": len(pushed),
            "rebuilt": 1,
            "local_ops_remaining": remaining_after_batch,
            "total_missing_before": total_missing,
            "config_blobs_pushed": int(blob_counts.get("pushed") or 0),
            "config_blobs_total": int(blob_counts.get("total") or 0),
            "config_blobs_skipped": len(config_blob_skips),
            "secret_blobs_pushed": int(secret_blob_counts.get("pushed") or 0),
            "secret_blobs_total": int(secret_blob_counts.get("total") or 0),
            "api_blobs_skipped": len(api_blob_skips),
            "config_hash_refs": int((counts or {}).get("config_hash_refs") or 0),
            "api_payload_hash_refs": int((counts or {}).get("api_payload_hash_refs") or 0),
            "secret_blob_hash_refs": int((counts or {}).get("secret_blob_hash_refs") or 0),
            "sealed_blobs_pushed": int(sealed_blob_counts.get("pushed") or 0),
            "sealed_blobs_total": int(sealed_blob_counts.get("total") or 0),
            "sealed_blobs_skipped": len(sealed_blob_skips),
            "sealed_blob_hash_refs": int((counts or {}).get("sealed_blob_hash_refs") or 0),
        },
        "config_blob_skips": config_blob_skips,
        "api_blob_skips": api_blob_skips,
        "sealed_blob_skips": sealed_blob_skips,
        "message": "Config/API blobs and missing local operations were pushed, then remote materialized state was rebuilt. API-key files were not installed in this phase.",
    }
    report_progress({"phase": "done", "done": len(pushed), "total": total_missing, "remaining": remaining_after_batch})
    return result


@_cluster_worker_operation
async def sync_and_materialize_v7_instance(instance_name: str, expected_version: int | str | None = None) -> dict[str, Any]:
    """Push one newly recorded V7 config state directly to its assigned node."""

    try:
        _validate_instance_name(instance_name)
    except ClusterStateError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    snapshot = await _cluster_local_io(_load_cluster_snapshot)
    desired_state = snapshot.get("desired_state") if isinstance(snapshot.get("desired_state"), dict) else {}
    instances = desired_state.get("instances") if isinstance(desired_state.get("instances"), dict) else {}
    instance = instances.get(instance_name) if isinstance(instances.get(instance_name), dict) else None
    if not instance:
        raise HTTPException(status_code=409, detail=f"Cluster desired state has no V7 instance '{instance_name}'")

    version = str(instance.get("version") or "")
    if expected_version is not None and version != str(expected_version):
        raise HTTPException(
            status_code=409,
            detail=f"Cluster desired state for '{instance_name}' is version {version or 'unknown'}, expected {expected_version}",
        )

    assigned_node_id = str(instance.get("assigned_host") or "")
    if not assigned_node_id:
        raise HTTPException(status_code=409, detail=f"V7 instance '{instance_name}' has no assigned Cluster node")

    identity = snapshot["identity"]
    local_node_id = str(identity.get("node_id") or "")
    if assigned_node_id == local_node_id:
        materialization = await _cluster_local_io(_materialize_v7_configs, _cluster_root(), write=True)
        return {
            "ok": True,
            "instance": instance_name,
            "version": version,
            "node_id": local_node_id,
            "hostname": (await _cluster_local_io(_get_master_pbname)),
            "local": True,
            "push": {"ok": True, "counts": {"pushed": 0}},
            "materialization": materialization,
        }

    node = _node_for_id(_node_list(snapshot["cluster_nodes"]), assigned_node_id)
    if not node:
        raise HTTPException(status_code=409, detail=f"Assigned Cluster node for '{instance_name}' is unavailable")

    push = await _push_missing_operations_to_remote(node, identity, rebuild=True)
    materialization = await _run_remote_materialize_command(node, identity, "materialize-v7", timeout=120)
    counts = materialization.get("counts") if isinstance(materialization.get("counts"), dict) else {}
    if not materialization.get("ok") or int(counts.get("error") or 0) > 0:
        raise HTTPException(status_code=409, detail=f"Remote V7 materialization failed for '{instance_name}'")
    return {
        "ok": True,
        "instance": instance_name,
        "version": version,
        "node_id": assigned_node_id,
        "hostname": str(node.get("pbname") or node.get("hostname") or ""),
        "local": False,
        "push": push,
        "materialization": materialization,
    }


async def _run_remote_push_job(job_id: str, node: dict[str, Any], identity: dict[str, Any]) -> None:
    """Run one remote operation push in the background and update local progress."""

    def progress(update: dict[str, Any]) -> None:
        _update_remote_push_job(job_id, status="running", **update)

    _update_remote_push_job(job_id, status="running", phase="starting", done=0, total=0, remaining=0, error="")
    try:
        result = await _push_missing_operations_to_remote(node, identity, progress_callback=progress)
    except HTTPException as exc:
        _update_remote_push_job(
            job_id,
            status="error",
            phase="error",
            error=str(exc.detail),
            result={"status_code": exc.status_code, "detail": exc.detail},
        )
        return
    except Exception as exc:
        _log(SERVICE, f"Remote cluster push job failed: {exc}", level="ERROR")
        _update_remote_push_job(job_id, status="error", phase="error", error=str(exc))
        return

    counts = result.get("counts") if isinstance(result, dict) else {}
    pushed = int((counts or {}).get("pushed") or 0)
    total = int((counts or {}).get("total_missing_before") or pushed)
    _update_remote_push_job(
        job_id,
        status="done",
        phase="done",
        done=pushed,
        total=max(total, pushed),
        remaining=0,
        error="",
        result=result,
    )


async def _run_self_join_job(job_id: str, settings: dict[str, Any]) -> None:
    """Run one self-join in the background and update local progress."""

    def progress(update: dict[str, Any]) -> None:
        _update_self_join_job(job_id, status="running", error="", **update)

    _update_self_join_job(job_id, status="running", phase="starting", done=0, total=9, remaining=9, error="")
    try:
        result = await _self_join_existing_cluster(settings, progress_callback=progress)
    except HTTPException as exc:
        _update_self_join_job(
            job_id,
            status="error",
            phase="error",
            error=str(exc.detail),
            result={"status_code": exc.status_code, "detail": exc.detail},
        )
        return
    except Exception as exc:
        _log(SERVICE, f"Self-join job failed for {settings.get('hostname')}: {exc}", level="ERROR")
        _update_self_join_job(job_id, status="error", phase="error", error="Self-join failed")
        return

    _update_self_join_job(
        job_id,
        status="done",
        phase="done",
        done=9,
        total=9,
        remaining=0,
        error="",
        result=result,
    )


async def _require_remote_state_current(
    node: dict[str, Any],
    identity: dict[str, Any],
    local_materialized: dict[str, Any],
) -> None:
    """Block remote writes unless remote state matches local materialized state."""

    remote_vector_payload = await _run_remote_read_command(node, identity, "get-state-vector")
    local_vector = _as_state_vector(local_materialized.get("state_vector") or {})
    remote_vector = _as_state_vector(remote_vector_payload.get("state_vector") or {})
    if local_vector != remote_vector:
        raise HTTPException(status_code=409, detail="Remote state is not synchronized; push or pull operations before materializing configs")
    remote_desired_payload = await _run_remote_read_command(node, identity, "get-desired-state")
    local_desired = local_materialized.get("desired_state") if isinstance(local_materialized, dict) else {}
    remote_desired = remote_desired_payload.get("desired_state") if isinstance(remote_desired_payload, dict) else {}
    if (local_desired if isinstance(local_desired, dict) else {}) != (remote_desired if isinstance(remote_desired, dict) else {}):
        raise HTTPException(status_code=409, detail="Remote desired state differs; rebuild or resync before materializing configs")


async def _build_remote_preview(node: dict[str, Any], identity: dict[str, Any], local_materialized: dict[str, Any]) -> dict[str, Any]:
    """Read remote state and compare it with the local materialized state."""

    remote_vector_payload = await _run_remote_read_command(node, identity, "get-state-vector")
    remote_desired_payload = await _run_remote_read_command(node, identity, "get-desired-state")
    local_vector = _as_state_vector(local_materialized.get("state_vector") or {})
    remote_vector = _as_state_vector(remote_vector_payload.get("state_vector") or {})
    local_desired = local_materialized.get("desired_state") if isinstance(local_materialized, dict) else {}
    remote_desired = remote_desired_payload.get("desired_state") if isinstance(remote_desired_payload, dict) else {}
    local_desired = local_desired if isinstance(local_desired, dict) else {}
    remote_desired = remote_desired if isinstance(remote_desired, dict) else {}
    node_id = str(node.get("node_id") or "")
    hostname = str(node.get("pbname") or node.get("hostname") or "")
    try:
        materialization = await _run_remote_materialize_command(node, identity, "materialize-v7-preview")
    except HTTPException as exc:
        materialization = {
            "ok": False,
            "read_only": True,
            "can_apply": False,
            "counts": {},
            "items": [],
            "error": str(exc.detail),
        }
    try:
        pb8_materialization = await _run_remote_materialize_command(node, identity, "materialize-v8-preview")
    except HTTPException as exc:
        pb8_materialization = {
            "ok": False,
            "read_only": True,
            "can_apply": False,
            "counts": {},
            "items": [],
            "error": str(exc.detail),
        }
    try:
        api_key_materialization = await _run_remote_materialize_command(node, identity, "materialize-api-keys-preview")
    except HTTPException as exc:
        api_key_materialization = {
            "ok": False,
            "read_only": True,
            "can_apply": False,
            "counts": {},
            "error": str(exc.detail),
        }
    try:
        credential_materialization = await _run_remote_materialize_command(
            node,
            identity,
            "materialize-credentials-preview",
        )
    except HTTPException as exc:
        credential_materialization = {
            "ok": False,
            "read_only": True,
            "can_apply": False,
            "counts": {},
            "error": str(exc.detail),
        }
    return {
        "ok": True,
        "read_only": True,
        "node_id": node_id,
        "hostname": hostname,
        "remote_cluster_id": str(remote_desired.get("cluster_id") or remote_desired_payload.get("cluster_id") or ""),
        "remote_node_id": str(remote_desired_payload.get("node_id") or remote_vector_payload.get("node_id") or node_id),
        "state_vector": _compare_state_vectors(local_vector, remote_vector),
        "desired_state": _compare_desired_states(local_desired, remote_desired),
        "operation_sync": _build_operation_sync_preview(
            load_operations(_cluster_root(), expected_cluster_id=str(identity.get("cluster_id") or "")),
            remote_vector,
            local_vector=local_vector,
        ),
        "materialization": materialization,
        "pb8_materialization": pb8_materialization,
        "api_key_materialization": api_key_materialization,
        "credential_materialization": credential_materialization,
    }


def _current_instance_state(desired_state: dict[str, Any], name: str) -> dict[str, Any]:
    """Return current desired-state entry for *name*, or an empty dict."""

    instances = desired_state.get("instances") if isinstance(desired_state, dict) else None
    if not isinstance(instances, dict):
        return {}
    current = instances.get(name)
    return dict(current) if isinstance(current, dict) else {}


def _is_tombstoned(desired_state: dict[str, Any], name: str) -> bool:
    """Return True when desired_state contains a tombstone for *name*."""

    tombstones = desired_state.get("tombstones") if isinstance(desired_state, dict) else None
    return isinstance(tombstones, dict) and name in tombstones


def _build_bootstrap_plan() -> dict[str, Any]:
    """Preview local cluster bootstrap items that can be written into the oplog."""

    snapshot = _load_cluster_snapshot()
    identity = snapshot["identity"]
    cluster_nodes = snapshot["cluster_nodes"]
    desired_state = snapshot["desired_state"]
    generation = int(cluster_nodes.get("generation") or 0)
    run_root = _run_v7_root()
    run_v8_root = _run_v8_root()
    host_node_ids = _read_host_node_ids()
    items: list[dict[str, Any]] = []
    counts: dict[str, int] = {"add": 0, "update": 0, "skip": 0, "blocked_tombstone": 0, "error": 0}

    for vps_config in _known_vps_configs():
        hostname = str(vps_config.get("hostname") or "").strip()
        item: dict[str, Any] = {"type": "node", "hostname": hostname, "config_path": vps_config.get("config_path")}
        try:
            _validate_instance_name(hostname)
            node_id, current = _current_node_for_host(cluster_nodes, hostname, host_node_ids)
            mapping = host_node_ids.get(hostname)
            mapped_node_id = str(mapping.get("node_id") or "") if isinstance(mapping, dict) else ""
            mapping_matches = bool(node_id) and mapped_node_id == node_id
            monitor_role = str(vps_config.get("role") or "").strip()
            current_role = str(current.get("role") or "").strip() if current else ""
            node_role = _cluster_role_from_monitor_role(monitor_role or current_role or "vps")
            desired_config = dict(vps_config)
            desired_config["role"] = node_role
            desired_config["sync_mode"] = normalize_node_sync_mode(current) if current else "disabled"
            desired_config["sync_enabled"] = desired_config["sync_mode"] != "disabled"
            desired_payload = _node_payload_from_vps_config(node_id or "pending", desired_config)
            item.update({
                "node_id": node_id,
                "pbname": hostname,
                "node_role": node_role,
                "sync_mode": desired_payload.get("sync_mode") or "disabled",
                "sync_enabled": desired_payload.get("sync_enabled") is not False,
                "ssh_host": vps_config.get("ssh_host") or "",
                "ssh_user": vps_config.get("ssh_user") or "",
                "ssh_port": vps_config.get("ssh_port") or 22,
                "remote_pbgui_dir": vps_config.get("remote_pbgui_dir") or "",
                "will_create_node_mapping": not mapping_matches,
            })
            if not current:
                item.update({"action": "add", "reason": "VPS host is not present in cluster nodes"})
            elif not mapping_matches:
                item.update({"action": "update", "reason": "VPS host mapping is missing"})
            elif _node_metadata_matches(current, desired_payload):
                item.update({"action": "skip", "reason": "VPS node already registered"})
            else:
                item.update({"action": "update", "reason": "VPS node metadata differs"})
            counts[item["action"]] = counts.get(item["action"], 0) + 1
        except Exception as exc:
            item.update({"action": "error", "reason": str(exc)})
            counts["error"] += 1
        items.append(item)

    if not run_root.is_dir() and not run_v8_root.is_dir():
        return {
            "generation": generation,
            "run_v7_root": str(run_root),
            "run_v8_root": str(run_v8_root),
            "counts": counts,
            "items": items,
            "can_apply": bool(counts.get("add") or counts.get("update")),
            "message": "No local V7 or PB8 instance directory exists.",
        }

    for instance_dir in sorted(path for path in run_root.iterdir() if path.is_dir()) if run_root.is_dir() else []:
        name = instance_dir.name
        config_path = instance_dir / "config.json"
        item: dict[str, Any] = {"type": "instance", "instance": name, "path": str(instance_dir)}
        try:
            _validate_instance_name(name)
            if not config_path.is_file():
                current = _current_instance_state(desired_state, name)
                if current:
                    item.update({
                        "action": "skip",
                        "reason": "local config.json is missing; desired state already tracks this instance",
                        "current_version": str(current.get("version") or ""),
                        "current_manifest_hash": str(current.get("config_manifest_hash") or ""),
                        "desired_state": str(current.get("desired_state") or ""),
                        "assigned_host": str(current.get("assigned_host") or ""),
                    })
                    counts["skip"] += 1
                else:
                    item.update({"action": "error", "reason": "missing config.json"})
                    counts["error"] += 1
                items.append(item)
                continue
            cfg = load_pb7_config(config_path, neutralize_added=False)
            pbgui = cfg.get("pbgui", {}) if isinstance(cfg, dict) else {}
            pbgui = pbgui if isinstance(pbgui, dict) else {}
            enabled_on = str(pbgui.get("enabled_on") or "disabled").strip() or "disabled"
            version = str(pbgui.get("version", 0))
            desired = "running" if enabled_on != "disabled" else "stopped"
            manifest = build_config_manifest(instance_dir)
            manifest_hash = compute_config_manifest_hash(manifest)
            assignment = _resolve_bootstrap_assignment(identity, enabled_on, host_node_ids)
            current = _current_instance_state(desired_state, name)
            item.update({
                "version": version,
                "enabled_on": enabled_on,
                "desired_state": desired,
                "config_manifest_hash": manifest_hash,
                "assigned_host": assignment["assigned_host"],
                "assigned_label": assignment["assigned_label"],
                "assigned_role": assignment["assigned_role"],
                "will_create_node_mapping": assignment["will_create_node_mapping"],
                "current_version": str(current.get("version") or "") if current else "",
                "current_manifest_hash": str(current.get("config_manifest_hash") or "") if current else "",
            })
            if _is_tombstoned(desired_state, name):
                item.update({"action": "blocked_tombstone", "reason": "instance is tombstoned; restore explicitly instead"})
            elif not current:
                item.update({"action": "add", "reason": "not present in desired state"})
            elif current.get("conflicted") is True:
                item.update({"action": "error", "reason": "desired state is conflicted"})
            else:
                current_assigned = str(current.get("assigned_host") or "")
                assignment_matches = bool(assignment["assigned_host"]) and current_assigned == assignment["assigned_host"]
                same_state = (
                    str(current.get("version") or "") == version
                    and str(current.get("desired_state") or "") == desired
                    and str(current.get("config_manifest_hash") or "") == manifest_hash
                    and assignment_matches
                )
                item.update({
                    "action": "skip" if same_state else "update",
                    "reason": "already matches desired state" if same_state else "local config differs from desired state",
                })
            counts[item["action"]] = counts.get(item["action"], 0) + 1
        except Exception as exc:
            item.update({"action": "error", "reason": str(exc)})
            counts["error"] += 1
        items.append(item)

    pb8_instances = desired_state.get("pb8_instances") if isinstance(desired_state.get("pb8_instances"), dict) else {}
    pb8_tombstones = desired_state.get("pb8_tombstones") if isinstance(desired_state.get("pb8_tombstones"), dict) else {}
    for instance_dir in sorted(path for path in run_v8_root.iterdir() if path.is_dir()) if run_v8_root.is_dir() else []:
        name = instance_dir.name
        config_path = instance_dir / "config.json"
        item = {"type": "pb8_instance", "instance": name, "path": str(instance_dir)}
        try:
            _validate_instance_name(name)
            current = pb8_instances.get(name) if isinstance(pb8_instances.get(name), dict) else {}
            if not config_path.is_file():
                if current:
                    item.update({
                        "action": "skip",
                        "reason": "local PB8 config.json is missing; desired state already tracks this instance",
                        "current_version": str(current.get("version") or ""),
                    })
                    counts["skip"] += 1
                else:
                    item.update({"action": "error", "reason": "missing PB8 config.json"})
                    counts["error"] += 1
                items.append(item)
                continue
            cfg = load_pb8_config(config_path)
            pbgui = cfg.get("pbgui") if isinstance(cfg.get("pbgui"), dict) else {}
            enabled_on = str(pbgui.get("enabled_on") or "disabled").strip() or "disabled"
            version = str(pbgui.get("version", 0))
            desired = "running" if enabled_on != "disabled" else "stopped"
            manifest_hash = compute_config_manifest_hash(build_config_manifest(instance_dir))
            assignment = _resolve_bootstrap_assignment(identity, enabled_on, host_node_ids)
            item.update({
                "version": version,
                "enabled_on": enabled_on,
                "desired_state": desired,
                "config_manifest_hash": manifest_hash,
                "assigned_host": assignment["assigned_host"],
                "assigned_label": assignment["assigned_label"],
                "assigned_role": assignment["assigned_role"],
                "will_create_node_mapping": assignment["will_create_node_mapping"],
                "current_version": str(current.get("version") or "") if current else "",
                "current_manifest_hash": str(current.get("config_manifest_hash") or "") if current else "",
            })
            if name in pb8_tombstones:
                item.update({"action": "blocked_tombstone", "reason": "PB8 instance is tombstoned; restore explicitly instead"})
            elif not current:
                item.update({"action": "add", "reason": "not present in PB8 desired state"})
            elif current.get("conflicted") is True:
                item.update({"action": "error", "reason": "PB8 desired state is conflicted"})
            else:
                same_state = (
                    str(current.get("version") or "") == version
                    and str(current.get("desired_state") or "") == desired
                    and str(current.get("config_manifest_hash") or "") == manifest_hash
                    and bool(assignment["assigned_host"])
                    and str(current.get("assigned_host") or "") == assignment["assigned_host"]
                )
                item.update({
                    "action": "skip" if same_state else "update",
                    "reason": "already matches PB8 desired state" if same_state else "local PB8 config differs from desired state",
                })
            counts[item["action"]] = counts.get(item["action"], 0) + 1
        except Exception as exc:
            item.update({"action": "error", "reason": str(exc)})
            counts["error"] += 1
        items.append(item)

    return {
        "generation": generation,
        "run_v7_root": str(run_root),
        "run_v8_root": str(run_v8_root),
        "counts": counts,
        "items": items,
        "can_apply": bool(counts.get("add") or counts.get("update")),
        "message": "Bootstrap records non-replica VPS inventory plus V7 and PB8 config upserts. It never infers deletes.",
    }


def _apply_bootstrap_plan(plan: dict[str, Any]) -> dict[str, Any]:
    """Apply add/update items from a previously generated bootstrap plan."""

    from api import v7_instances, v8_instances

    applied: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    host_node_ids = _read_host_node_ids()
    for item in plan.get("items", []):
        action = str(item.get("action") or "")
        item_type = str(item.get("type") or "instance")
        name = str(item.get("instance") or item.get("hostname") or "")
        if action not in {"add", "update"}:
            skipped.append({"type": item_type, "name": name, "action": action, "reason": item.get("reason") or ""})
            continue
        try:
            if item_type == "node":
                _validate_instance_name(name)
                requested_node_id = str(item.get("node_id") or "")
                node_id = requested_node_id
                if not node_id or cluster_node_was_removed(_cluster_root(), node_id):
                    node_id = generate_node_id()
                mapping_path = _cluster_root() / "host_node_ids.json"
                with advisory_file_lock(mapping_path):
                    host_node_ids = _read_host_node_ids()
                    entry = host_node_ids.setdefault(name, {})
                    previous_node_id = str(entry.get("node_id") or "")
                    entry.update({
                        "node_id": node_id,
                        "role": _cluster_role_from_monitor_role(item.get("node_role")),
                    })
                    if previous_node_id != node_id:
                        entry["created_at"] = int(time.time())
                    else:
                        entry.setdefault("created_at", int(time.time()))
                    _write_host_node_ids(host_node_ids)
                node_payload = _node_payload_from_vps_config(node_id, {
                    "hostname": name,
                    "role": item.get("node_role") or "vps",
                    "sync_mode": item.get("sync_mode") or "disabled",
                    "ssh_host": item.get("ssh_host") or "",
                    "ssh_user": item.get("ssh_user") or "",
                    "ssh_port": item.get("ssh_port") or 22,
                    "remote_pbgui_dir": item.get("remote_pbgui_dir") or "",
                })
                if action == "add" or node_id != requested_node_id:
                    append_node_placeholder(_cluster_root(), node_payload)
                else:
                    append_operation(_cluster_root(), "UPDATE_NODE", node_payload)
                applied.append({"type": item_type, "name": name, "action": action})
            elif item_type == "pb8_instance":
                _validate_instance_name(name)
                instance_dir = _run_v8_root() / name
                cfg = load_pb8_config(instance_dir / "config.json")
                current_version = item.get("current_version")
                parent_version = int(current_version) if str(current_version or "").isdigit() else 0
                operation = v8_instances._record_upsert(
                    name,
                    instance_dir,
                    cfg,
                    parent_version=parent_version,
                    is_new=not bool(current_version),
                )
                if operation is None:
                    raise ClusterStateError("PB8 cluster config upsert was not recorded")
                applied.append({"type": item_type, "name": name, "action": action})
            else:
                _validate_instance_name(name)
                instance_dir = _run_v7_root() / name
                cfg = load_pb7_config(instance_dir / "config.json", neutralize_added=False)
                parent_version = item.get("current_version") or None
                operation = v7_instances._record_cluster_config_upsert(
                    name,
                    instance_dir,
                    cfg,
                    parent_version=parent_version,
                )
                if operation is None:
                    raise ClusterStateError("cluster config upsert was not recorded")
                applied.append({"type": item_type, "name": name, "action": action})
        except Exception as exc:
            failed.append({"type": item_type, "name": name, "action": action, "reason": str(exc)})
    if applied:
        rebuild_materialized_state(_cluster_root())
    return {
        "applied": applied,
        "skipped": skipped,
        "failed": failed,
        "counts": {
            "applied": len(applied),
            "skipped": len(skipped),
            "failed": len(failed),
        },
    }


@router.get("/status")
def get_status(session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return a compact read-only Cluster Sync status summary."""

    snapshot = _load_cluster_snapshot()
    root = _cluster_root()
    cluster_nodes = snapshot["cluster_nodes"]
    desired_state = snapshot["desired_state"]
    nodes = _node_list(cluster_nodes)
    instances = _instance_list(desired_state)
    tombstones = _tombstone_list(desired_state)
    pb8_instances = _pb8_instance_list(desired_state)
    pb8_tombstones = _pb8_tombstone_list(desired_state)
    pb9_instances = _pb8_instance_list(desired_state, key="pb9_instances")
    pb9_tombstones = _pb8_tombstone_list(desired_state, key="pb9_tombstones")
    credentials = _credential_status(snapshot)
    conflict_count = sum(1 for item in instances + pb8_instances + pb9_instances if item.get("conflicted") is True)
    warnings: list[str] = []
    if not nodes:
        warnings.append("No cluster node membership operation has been recorded yet.")
    if conflict_count:
        warnings.append(f"{conflict_count} bot instance conflict(s) need review.")

    return {
        "read_only": True,
        "cluster_root": snapshot["cluster_root"],
        "identity": snapshot["identity"],
        "local_node": _public_cluster_node(
            (cluster_nodes.get("nodes") or {}).get(snapshot["identity"].get("node_id")) or {}
        ),
        "generation": int(cluster_nodes.get("generation") or 0),
        "generated_at": int(desired_state.get("generated_at") or 0),
        "counts": {
            "nodes": len(nodes),
            "instances": len(instances),
            "pb8_instances": len(pb8_instances),
            "pb9_instances": len(pb9_instances),
            "conflicts": conflict_count,
            "tombstones": len(tombstones),
            "pb8_tombstones": len(pb8_tombstones),
            "pb9_tombstones": len(pb9_tombstones),
            "oplog": int(cluster_nodes.get("generation") or 0),
        },
        "api_keys": desired_state.get("api_keys"),
        "credentials": credentials,
        "retention_policy": retention_policy(snapshot),
        "checkpoint": checkpoint_status(root),
        "sync_status": _load_sync_status_summary(root),
        "warnings": warnings,
    }


@router.post("/retention/settings")
def save_retention_settings(
    payload: ClusterRetentionSettingsIn,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Publish one signed cluster-wide retention policy update."""

    del session
    try:
        return set_retention_policy(
            _cluster_root(),
            mode=payload.mode,
            history_days=payload.history_days,
            expected_generation=payload.expected_generation,
        )
    except ClusterCheckpointError as exc:
        detail = str(exc)
        _log(SERVICE, f"Retention policy update rejected: {detail}", level="WARNING")
        status_code = 409 if "generation changed" in detail or "conflicted" in detail else 400
        raise HTTPException(status_code=status_code, detail=detail) from exc
    except Exception as exc:
        _log(SERVICE, f"Retention policy update failed: {type(exc).__name__}", level="ERROR")
        raise HTTPException(status_code=500, detail="Failed to update retention policy") from exc


@router.get("/retention/report")
@_cluster_worker_operation
async def get_retention_report(
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Return bounded read-only retention reports for local and reachable nodes."""

    del session
    snapshot = await _cluster_local_io(_load_cluster_snapshot)
    identity = snapshot["identity"]
    local_node_id = str(identity.get("node_id") or "")
    try:
        checkpoint = await _cluster_local_io(build_shadow_checkpoint, _cluster_root())
        local_preview = await _cluster_local_io(
            retention_preview,
            _cluster_root(),
            checkpoint,
            item_limit=200,
        )
    except Exception as exc:
        _log(SERVICE, f"Local retention report failed: {type(exc).__name__}: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Failed to build local retention report") from exc
    local_items = list(local_preview.get("items") or [])[:200]
    try:
        local_cleanup = await _cluster_local_io(retention_cleanup_status, _cluster_root())
    except Exception as exc:
        _log(
            SERVICE,
            f"Local retention cleanup status unavailable: {type(exc).__name__}: {exc}",
            level="WARNING",
        )
        unavailable = {
            "status": "error",
            "blockers": ["retention_status_unavailable"],
        }
        local_cleanup = {"oplog": dict(unavailable), "blobs": dict(unavailable)}
    reports: list[dict[str, Any]] = [{
        "node_id": local_node_id,
        "pbname": str(identity.get("created_from_pbname") or "local"),
        **{key: value for key, value in local_preview.items() if key != "items"},
        "items": local_items,
        "items_truncated": int(local_preview.get("eligible_operations") or 0) > len(local_items),
        "migration_seal": checkpoint["migration_seal"],
        "automatic_cleanup": local_cleanup,
    }]
    remote_limit = asyncio.Semaphore(4)

    async def remote_report(node: dict[str, Any]) -> dict[str, Any]:
        node_id = str(node.get("node_id") or "")
        pbname = str(node.get("pbname") or node.get("hostname") or node_id)
        try:
            async with remote_limit:
                payload = await _run_remote_read_command(
                    node,
                    identity,
                    "retention-preview",
                    isolated=True,
                )
            return {"node_id": node_id, "pbname": pbname, **payload}
        except HTTPException as exc:
            return {
                "node_id": node_id,
                "pbname": pbname,
                "status": "unavailable",
                "error": str(exc.detail),
            }

    tasks = [
        remote_report(node)
        for node in _node_list(snapshot["cluster_nodes"])
        if str(node.get("node_id") or "") != local_node_id
        and node.get("enabled", True) is not False
        and node.get("state_replica", True) is not False
    ]
    if tasks:
        reports.extend(await asyncio.gather(*tasks))
    active_checkpoint_id = str((await _cluster_local_io(checkpoint_status, _cluster_root())).get("checkpoint_id") or "")

    def cleanup_verified(item: dict[str, Any]) -> bool:
        automatic = item.get("automatic_cleanup") if isinstance(item.get("automatic_cleanup"), dict) else {}
        oplog = automatic.get("oplog") if isinstance(automatic.get("oplog"), dict) else {}
        blobs = automatic.get("blobs") if isinstance(automatic.get("blobs"), dict) else {}
        return bool(
            item.get("status") != "unavailable"
            and str(item.get("checkpoint_id") or "") == active_checkpoint_id
            and str(oplog.get("checkpoint_id") or "") == active_checkpoint_id
            and str(blobs.get("checkpoint_id") or "") == active_checkpoint_id
            and str(oplog.get("status") or "") in {"ready", "complete"}
            and str(blobs.get("status") or "") in {"ready", "complete"}
            and not (oplog.get("blockers") or [])
            and not (blobs.get("blockers") or [])
        )

    nodes_cleanup_verified = sum(1 for item in reports if cleanup_verified(item))
    checkpoint_aligned = sum(
        1 for item in reports
        if item.get("status") != "unavailable"
        and str(item.get("checkpoint_id") or "") == active_checkpoint_id
    )
    return {
        "read_only": True,
        "policy": retention_policy(snapshot),
        "checkpoint": (await _cluster_local_io(checkpoint_status, _cluster_root())),
        "reports": reports,
        "counts": {
            "nodes_total": len(reports),
            "nodes_reported": sum(1 for item in reports if item.get("status") != "unavailable"),
            "nodes_unavailable": sum(1 for item in reports if item.get("status") == "unavailable"),
            "nodes_checkpoint_aligned": checkpoint_aligned,
            "nodes_cleanup_verified": nodes_cleanup_verified,
            "cluster_cleanup_verified": bool(reports) and nodes_cleanup_verified == len(reports),
            "eligible_operations": sum(int(item.get("eligible_operations") or 0) for item in reports),
            "eligible_bytes": sum(int(item.get("eligible_bytes") or 0) for item in reports),
        },
    }


@router.get("/nodes")
def get_nodes(session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return materialized Cluster Sync node records."""

    snapshot = _load_cluster_snapshot()
    cluster_nodes = snapshot["cluster_nodes"]
    try:
        local_cluster_ssh = ensure_cluster_ssh_key(
            _cluster_root(), node_id=str(snapshot["identity"].get("node_id") or "")
        )
    except Exception as exc:
        _log(SERVICE, f"Failed to load local Cluster SSH key: {exc}", level="ERROR")
        local_cluster_ssh = {"ok": False, "error": str(exc)}
    nodes = _node_list(cluster_nodes)
    local_node_id = str(snapshot["identity"].get("node_id") or "")
    sync_status = _load_sync_status_summary(_cluster_root())
    credential_nodes = _credential_status(snapshot).get("nodes") or {}
    public_nodes = []
    for node in _nodes_with_local_defaults(nodes, local_node_id):
        public = _public_cluster_node(node)
        public.update(credential_nodes.get(str(node.get("node_id") or "")) or {})
        public["pb8_capability"] = _node_pb8_capability(node, local_node_id, sync_status)
        public_nodes.append(public)
    return {
        "cluster_nodes": _public_cluster_nodes(cluster_nodes),
        "nodes": public_nodes,
        "credentials": _credential_status(snapshot),
        "local_cluster_ssh": {
            "ok": local_cluster_ssh.get("ok", True) is not False,
            "fingerprint": str(local_cluster_ssh.get("fingerprint") or ""),
            "public_key_path": str(local_cluster_ssh.get("public_key_path") or ""),
            "error": str(local_cluster_ssh.get("error") or ""),
        },
    }


@router.post("/nodes/{node_id}/sync")
def set_node_sync(
    node_id: str,
    sync_enabled: Annotated[bool, Query()],
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Enable or disable automatic Cluster Sync for one known node."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    local_node_id = str(snapshot["identity"].get("node_id") or "")
    if str(node.get("node_id") or "") == local_node_id and not sync_enabled:
        raise HTTPException(status_code=400, detail="Local cluster node sync cannot be disabled")
    if node.get("enabled") is False and sync_enabled:
        raise HTTPException(status_code=400, detail="Disabled cluster nodes cannot be enabled for sync")
    current = node.get("sync_enabled", True) is not False
    if current == bool(sync_enabled):
        return {"ok": True, "changed": False, "node": node}

    authorization = _revoke_local_cluster_ssh_key(node) if not sync_enabled else {"changed": False}
    append_operation(
        _cluster_root(),
        "UPDATE_NODE",
        {
            "node_id": str(node.get("node_id") or ""),
            "sync_enabled": bool(sync_enabled),
            "sync_mode": "reachable" if sync_enabled and str(node.get("ssh_host") or "").strip() else ("outbound_only" if sync_enabled else "disabled"),
        },
    )
    materialized = rebuild_materialized_state(_cluster_root())
    updated = _node_for_id(_node_list(materialized["cluster_nodes"]), str(node.get("node_id") or ""))
    return {"ok": True, "changed": True, "node": updated, "authorized_key_removed": bool(authorization.get("changed"))}


@router.post("/nodes/{node_id}/settings")
async def update_node_settings(
    node_id: str,
    request: Request,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Update editable Cluster Sync settings for one known node."""

    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Request body must be valid JSON") from exc
    settings = _validate_node_sync_settings(payload)
    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    local_node_id = str(snapshot["identity"].get("node_id") or "")
    if str(node.get("node_id") or "") == local_node_id and settings["sync_mode"] == "disabled":
        raise HTTPException(status_code=400, detail="Local cluster node sync cannot be disabled")
    is_local_node = str(node.get("node_id") or "") == local_node_id
    if is_local_node and node.get("role") != "master":
        try:
            validate_vps_ssh_update(node, settings)
        except ClusterStateError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
    elif is_local_node:
        if not str(settings.get("remote_pbgui_dir") or "").strip():
            settings["remote_pbgui_dir"] = _local_pbgui_dir_value()
        if not str(settings.get("ssh_user") or "").strip():
            settings["ssh_user"] = _local_ssh_user_value()
        if not str(settings.get("ssh_host") or "").strip():
            peer_host = ""
            for peer_id in settings.get("sync_peers") or []:
                peer = _node_for_id(nodes, str(peer_id or ""))
                peer_host = str(peer.get("ssh_host") or peer.get("hostname") or peer.get("pbname") or "").strip()
                if peer_host:
                    break
            settings["ssh_host"] = _local_ssh_host_value(peer_host, int(settings.get("ssh_port") or 22))
    if node.get("enabled") is False and settings["sync_mode"] != "disabled":
        raise HTTPException(status_code=400, detail="Disabled cluster nodes cannot be enabled for sync")
    _validate_sync_peers_for_node(settings, node, nodes)

    current = {
        "sync_mode": normalize_node_sync_mode(node),
        "sync_enabled": normalize_node_sync_mode(node) != "disabled",
        "remote_pbgui_dir": str(node.get("remote_pbgui_dir") or ""),
        "ssh_host": str(node.get("ssh_host") or ""),
        "ssh_user": str(node.get("ssh_user") or ""),
        "ssh_port": int(node.get("ssh_port") or 22),
        "sync_peers": _normalize_sync_peers(node.get("sync_peers") or []),
    }
    if current == settings:
        return {"ok": True, "changed": False, "node": node}

    authorization = (
        _revoke_local_cluster_ssh_key(node)
        if settings["sync_mode"] == "disabled"
        else {"changed": False}
    )
    append_operation(
        _cluster_root(),
        "UPDATE_NODE",
        {
            "node_id": str(node.get("node_id") or ""),
            **settings,
        },
    )
    materialized = rebuild_materialized_state(_cluster_root())
    updated = _node_for_id(_node_list(materialized["cluster_nodes"]), str(node.get("node_id") or ""))
    return {"ok": True, "changed": True, "node": updated, "authorized_key_removed": bool(authorization.get("changed"))}


@router.post("/nodes/{node_id}/remove")
def remove_cluster_node(node_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Remove a disabled Cluster node from materialized membership."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    if str(node.get("node_id") or "") == str(snapshot["identity"].get("node_id") or ""):
        raise HTTPException(status_code=400, detail="Local cluster node cannot be removed")
    if normalize_node_sync_mode(node) != "disabled":
        raise HTTPException(status_code=400, detail="Only disabled cluster nodes can be removed")
    desired_state = snapshot["desired_state"] if isinstance(snapshot.get("desired_state"), dict) else {}
    instances = desired_state.get("instances") if isinstance(desired_state, dict) else {}
    pb8_instances = desired_state.get("pb8_instances") if isinstance(desired_state, dict) else {}
    assigned_instances = [
        str(name)
        for name, item in (instances if isinstance(instances, dict) else {}).items()
        if isinstance(item, dict) and str(item.get("assigned_host") or "") == str(node.get("node_id") or "")
    ]
    if assigned_instances:
        preview = ", ".join(sorted(assigned_instances)[:5])
        raise HTTPException(status_code=400, detail=f"Node still has assigned V7 configs: {preview}")
    assigned_pb8_instances = [
        str(name)
        for name, item in (pb8_instances if isinstance(pb8_instances, dict) else {}).items()
        if isinstance(item, dict) and str(item.get("assigned_host") or "") == str(node.get("node_id") or "")
    ]
    if assigned_pb8_instances:
        preview = ", ".join(sorted(assigned_pb8_instances)[:5])
        raise HTTPException(status_code=400, detail=f"Node still has assigned PB8 configs: {preview}")
    assigned_pb9_instances = [
        row["instance"] for row in _pb8_instance_list(desired_state, key="pb9_instances")
        if str(row.get("assigned_host") or "") == str(node.get("node_id") or "")
    ]
    if assigned_pb9_instances:
        preview = ", ".join(sorted(assigned_pb9_instances)[:5])
        raise HTTPException(status_code=400, detail=f"Node still has assigned PB9 configs: {preview}")
    secrets = desired_state.get("secrets") if isinstance(desired_state.get("secrets"), dict) else {}
    affected_credentials = {"cmc": 0, "tradfi": 0}
    for secret in secrets.values():
        if not isinstance(secret, dict) or str(node.get("node_id") or "") not in set(secret.get("recipient_ids") or []):
            continue
        if str(secret.get("secret_kind") or "") == "cmc_api_key":
            affected_credentials["cmc"] += 1
        elif str(secret.get("secret_kind") or "") == "tradfi_profile":
            affected_credentials["tradfi"] += 1
    affected_credentials["total"] = affected_credentials["cmc"] + affected_credentials["tradfi"]
    authorization = _revoke_local_cluster_ssh_key(node)
    append_operation(_cluster_root(), "REMOVE_NODE", {"node_id": str(node.get("node_id") or "")})
    materialized = rebuild_materialized_state(_cluster_root())
    return {
        "ok": True,
        "changed": True,
        "removed_node_id": str(node.get("node_id") or ""),
        "authorized_key_removed": bool(authorization.get("changed")),
        "rotation_recommended": affected_credentials["total"] > 0,
        "affected_credentials": affected_credentials,
        "node": node,
        "nodes": _node_list(materialized["cluster_nodes"]),
    }


async def _repair_all_cluster_ssh_run(
    ssh_passwords: dict[str, str] | None = None,
    *,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Run Repair All SSH and optionally report per-node progress."""

    def report_progress(update: dict[str, Any]) -> None:
        if progress_callback:
            progress_callback(dict(update))

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    identity = snapshot["identity"]
    local_node_id = str(identity.get("node_id") or "")
    counts = {
        "repaired": 0,
        "failed": 0,
        "skipped": 0,
        "outbound_installed": 0,
        "outbound_errors": 0,
        "missing_source_keys": 0,
    }
    results: list[dict[str, Any]] = []
    total = len(nodes)
    report_progress({"phase": "starting", "done": 0, "total": total, "counts": dict(counts)})

    for index, node in enumerate(nodes, start=1):
        node_id = str(node.get("node_id") or "")
        label = str(node.get("pbname") or node.get("hostname") or node_id)
        mode = normalize_node_sync_mode(node)
        report_progress({
            "phase": "repairing",
            "done": index - 1,
            "total": total,
            "current_node_id": node_id,
            "current_pbname": label,
            "counts": dict(counts),
        })
        if not node_id or node.get("enabled") is False or mode == "disabled":
            counts["skipped"] += 1
            results.append({"node_id": node_id, "pbname": label, "ok": True, "status": "skipped", "reason": "sync is disabled"})
            report_progress({"phase": "repairing", "done": index, "total": total, "counts": dict(counts)})
            continue
        if node_id != local_node_id and mode == "outbound_only":
            counts["skipped"] += 1
            results.append({"node_id": node_id, "pbname": label, "ok": True, "status": "skipped", "reason": "node is outbound-only"})
            report_progress({"phase": "repairing", "done": index, "total": total, "counts": dict(counts)})
            continue
        try:
            result = await _repair_node_cluster_ssh(node, identity, nodes, ssh_passwords=ssh_passwords)
        except HTTPException as exc:
            counts["failed"] += 1
            results.append({"node_id": node_id, "pbname": label, "ok": False, "status": "failed", "reason": str(exc.detail)})
            report_progress({"phase": "repairing", "done": index, "total": total, "counts": dict(counts)})
            continue
        outbound_installed = result.get("outbound_installed") if isinstance(result.get("outbound_installed"), list) else []
        outbound_errors = result.get("outbound_install_errors") if isinstance(result.get("outbound_install_errors"), list) else []
        missing_source_keys = result.get("missing_source_keys") if isinstance(result.get("missing_source_keys"), list) else []
        counts["repaired"] += 1
        counts["outbound_installed"] += len(outbound_installed)
        counts["outbound_errors"] += len(outbound_errors)
        counts["missing_source_keys"] += len(missing_source_keys)
        results.append(
            {
                "node_id": node_id,
                "pbname": label,
                "ok": not outbound_errors and not missing_source_keys,
                "status": "repaired",
                "changed": bool(result.get("changed")),
                "installed": result.get("installed") if isinstance(result.get("installed"), list) else [],
                "outbound_installed": outbound_installed,
                "outbound_install_errors": outbound_errors,
                "missing_source_keys": missing_source_keys,
            }
        )
        report_progress({"phase": "repairing", "done": index, "total": total, "counts": dict(counts)})
    _request_pbcluster_sync(_cluster_root())
    payload = {"ok": counts["failed"] == 0 and counts["outbound_errors"] == 0 and counts["missing_source_keys"] == 0, "counts": counts, "results": results}
    report_progress({"phase": "done", "done": total, "total": total, "counts": dict(counts)})
    return payload


async def _run_repair_all_ssh_job(job_id: str, ssh_passwords: dict[str, str]) -> None:
    """Run Repair All SSH in the background and update local progress."""

    def progress(update: dict[str, Any]) -> None:
        _update_repair_all_ssh_job(
            job_id,
            status="running",
            phase=str(update.get("phase") or "running"),
            done=int(update.get("done") or 0),
            total=int(update.get("total") or 0),
            current_node_id=str(update.get("current_node_id") or ""),
            current_pbname=str(update.get("current_pbname") or ""),
            counts=update.get("counts") if isinstance(update.get("counts"), dict) else {},
        )

    _update_repair_all_ssh_job(job_id, status="running", phase="starting")
    try:
        result = await _repair_all_cluster_ssh_run(ssh_passwords, progress_callback=progress)
    except Exception as exc:
        _log(SERVICE, f"Repair All SSH job failed: {exc}", level="ERROR")
        _update_repair_all_ssh_job(job_id, status="error", phase="error", error=str(exc))
        return
    counts = result.get("counts") if isinstance(result.get("counts"), dict) else {}
    _update_repair_all_ssh_job(
        job_id,
        status="done",
        phase="done",
        done=int(_REPAIR_ALL_SSH_JOBS.get(job_id, {}).get("total") or 0),
        current_node_id="",
        current_pbname="",
        counts=counts,
        result=result,
    )


@router.post("/cluster-ssh/repair-all")
async def repair_all_cluster_ssh(request: Request, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Repair Cluster SSH trust for all active reachable nodes."""

    request_payload = await _optional_json_payload(request)
    ssh_passwords = _normalize_ssh_passwords(request_payload)
    return await _repair_all_cluster_ssh_run(ssh_passwords)


@router.post("/cluster-ssh/repair-all/start")
async def start_repair_all_cluster_ssh(request: Request, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Start a background Repair All SSH job and return its local progress record."""

    request_payload = await _optional_json_payload(request)
    ssh_passwords = _normalize_ssh_passwords(request_payload)
    job = _create_repair_all_ssh_job()
    _track_background_job(
        "repair_all_ssh",
        str(job["job_id"]),
        _run_repair_all_ssh_job(str(job["job_id"]), ssh_passwords),
    )
    return _public_repair_all_ssh_job(job)


@router.get("/cluster-ssh/repair-all-jobs/{job_id}")
def get_repair_all_cluster_ssh_job(job_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return local progress for one Repair All SSH job."""

    _prune_repair_all_ssh_jobs()
    job = _REPAIR_ALL_SSH_JOBS.get(str(job_id or ""))
    if not job:
        raise HTTPException(status_code=404, detail="Repair All SSH job not found")
    return _public_repair_all_ssh_job(job)


@router.post("/nodes/{node_id}/cluster-ssh/repair")
async def repair_node_cluster_ssh(node_id: str, request: Request, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Repair Cluster SSH key trust for one known node."""

    request_payload = await _optional_json_payload(request)
    ssh_passwords = _normalize_ssh_passwords(request_payload)
    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    result = await _repair_node_cluster_ssh(node, snapshot["identity"], nodes, ssh_passwords=ssh_passwords)
    _request_pbcluster_sync(_cluster_root())
    return result


@router.get("/remote-status")
async def get_remote_status(session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Run read-only Cluster Sync hello probes against materialized nodes."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    probes = await _probe_cluster_nodes(nodes, snapshot["identity"])
    credential_nodes = _credential_status(snapshot).get("nodes") or {}
    for probe in probes:
        probe.update(credential_nodes.get(str(probe.get("node_id") or "")) or {})
    return {
        "count": len(probes),
        "probes": probes,
    }


@router.post("/self-join")
async def self_join_existing_cluster(
    request: Request,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Join this master to an existing cluster through an outbound SSH connection."""

    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Request body must be valid JSON") from exc
    settings = _validate_self_join_payload(payload)
    try:
        return await _self_join_existing_cluster(settings)
    except HTTPException:
        raise
    except Exception as exc:
        _log(SERVICE, f"Self-join failed for {settings.get('hostname')}: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Self-join failed") from exc


@router.post("/self-join/start")
async def start_self_join_existing_cluster(
    request: Request,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Start a background self-join job and return its local progress record."""

    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Request body must be valid JSON") from exc
    settings = _validate_self_join_payload(payload)
    job = _create_self_join_job(settings)
    _track_background_job(
        "self_join",
        str(job["job_id"]),
        _run_self_join_job(str(job["job_id"]), settings),
    )
    return _public_self_join_job(job)


@router.get("/self-join-jobs/{job_id}")
def get_self_join_job(job_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return local progress for one background self-join job."""

    _prune_self_join_jobs()
    job = _SELF_JOIN_JOBS.get(str(job_id or ""))
    if not job:
        raise HTTPException(status_code=404, detail="Self-join job not found")
    return _public_self_join_job(job)


@router.post("/remote-join/{node_id}")
async def join_remote_identity(node_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Write a known cluster identity to one uninitialized remote node."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    result = await _run_remote_join(node, snapshot["identity"])
    return result


@router.get("/credential-runtime/{node_id}")
async def get_credential_runtime(node_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Read local or remote per-process credential adoption without triggering writes."""
    snapshot = _load_cluster_snapshot()
    node = _node_for_id(_node_list(snapshot["cluster_nodes"]), str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    if node_id == snapshot["identity"].get("node_id"):
        from backend.cluster.cluster_sync_command import _credential_runtime_status
        return _credential_runtime_status(_cluster_root())
    return await _run_remote_materialize_command(node, snapshot["identity"], "credential-runtime-status")


@router.get("/remote-preview/{node_id}")
async def get_remote_preview(node_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Read remote cluster state and compare it with local state without writing."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    return await _build_remote_preview(node, snapshot["identity"], snapshot)


@router.post("/remote-push-ops/{node_id}/start")
async def start_remote_push_operations(node_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Start a background remote operation push and return its local progress job."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    job = _create_remote_push_job(node)
    _track_background_job(
        "remote_push",
        str(job["job_id"]),
        _run_remote_push_job(str(job["job_id"]), node, dict(snapshot["identity"])),
    )
    return _public_remote_push_job(job)


@router.get("/remote-push-jobs/{job_id}")
def get_remote_push_job(job_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return local progress for one background remote operation push."""

    _prune_remote_push_jobs()
    job = _REMOTE_PUSH_JOBS.get(str(job_id or ""))
    if not job:
        raise HTTPException(status_code=404, detail="Remote push job not found")
    return _public_remote_push_job(job)


@router.post("/remote-push-ops/{node_id}")
async def push_remote_operations(
    node_id: str,
    limit: Annotated[int | None, Query(ge=1, le=100)] = None,
    rebuild: Annotated[bool, Query()] = True,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Push missing local operations to one remote node and rebuild remote state."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    return await _push_missing_operations_to_remote(node, snapshot["identity"], limit=limit, rebuild=rebuild)


@router.post("/remote-materialize-v7/{node_id}")
async def materialize_remote_v7_configs(node_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Materialize assigned V7 config blobs on one synchronized remote node."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    await _require_remote_state_current(node, snapshot["identity"], snapshot)
    result = await _run_remote_materialize_command(node, snapshot["identity"], "materialize-v7", timeout=120)
    pbrun_start = await _maybe_start_remote_pbrun_after_materialization(node, snapshot["identity"])
    return {
        "ok": True,
        "node_id": str(node.get("node_id") or ""),
        "hostname": str(node.get("pbname") or node.get("hostname") or ""),
        "materialization": result,
        "pbrun_start": pbrun_start,
        "message": "Remote V7 configs materialized.",
    }


@router.post("/remote-materialize-v8/{node_id}")
async def materialize_remote_v8_configs(node_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Exactly reconcile assigned PB8 config blobs on one synchronized remote node."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    await _require_remote_state_current(node, snapshot["identity"], snapshot)
    result = await _run_remote_materialize_command(node, snapshot["identity"], "materialize-v8", timeout=120)
    pbrun_start = await _maybe_start_remote_pbrun_after_materialization(node, snapshot["identity"])
    return {
        "ok": True,
        "node_id": str(node.get("node_id") or ""),
        "hostname": str(node.get("pbname") or node.get("hostname") or ""),
        "materialization": result,
        "pbrun_start": pbrun_start,
        "message": "Remote PB8 configs reconciled.",
    }


@router.post("/remote-materialize-api-keys/{node_id}")
async def materialize_remote_api_keys(node_id: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Materialize api-keys.json from the replicated secret blob on one synchronized remote node."""

    snapshot = _load_cluster_snapshot()
    nodes = _node_list(snapshot["cluster_nodes"])
    node = _node_for_id(nodes, str(node_id or ""))
    if not node:
        raise HTTPException(status_code=404, detail="Cluster node not found")
    await _require_remote_state_current(node, snapshot["identity"], snapshot)
    result = await _run_remote_materialize_command(node, snapshot["identity"], "materialize-api-keys", timeout=60)
    pbrun_start = await _maybe_start_remote_pbrun_after_materialization(node, snapshot["identity"])
    return {
        "ok": True,
        "node_id": str(node.get("node_id") or ""),
        "hostname": str(node.get("pbname") or node.get("hostname") or ""),
        "materialization": result,
        "pbrun_start": pbrun_start,
        "message": "Remote api-keys.json materialized.",
    }


@router.post("/remote-materialize-credentials/{node_id}")
async def materialize_remote_credentials(
    node_id: str,
    session: SessionToken = Depends(require_auth),
    operation_id: str | None = None,
    request_id: str | None = None,
) -> dict[str, Any]:
    """Materialize current sealed credentials on one synchronized replica."""

    operation_id = operation_id or request_id or uuid.uuid4().hex
    operations, completed = _begin_credential_operation(
        operation_id,
        "cluster_remote_materialize_credentials",
        node_id,
    )
    if completed is not None:
        return completed
    async with _CREDENTIAL_REMOTE_OPERATION_LOCK:
        snapshot = _load_cluster_snapshot()
        node = _node_for_id(_node_list(snapshot["cluster_nodes"]), str(node_id or ""))
        if not node:
            raise HTTPException(status_code=404, detail="Cluster node not found")
        local_node_id = str(snapshot.get("identity", {}).get("node_id") or "")
        lifecycle = _credential_status(snapshot)
        lifecycle_node = (lifecycle.get("nodes") or {}).get(str(node_id)) or {}
        eligible = (
            str(node_id) != local_node_id
            and node.get("enabled", True) is not False
            and node.get("state_replica", True) is not False
            and normalize_node_sync_mode(node) == "reachable"
            and int(node.get("credential_protocol_version") or 0) == 2
            and node.get("credential_capable") is True
            and bool(node.get("signing_key_id"))
            and bool(node.get("encryption_key_id"))
            and (lifecycle.get("cmc", {}).get("count", 0) or lifecycle.get("tradfi", {}).get("count", 0))
            and (lifecycle_node.get("materialization_ack") or {}).get("current") is not True
        )
        if not eligible:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": "Remote node is not eligible for pending credential materialization",
                    "operation_id": operation_id,
                },
            )
        await _require_remote_state_current(node, snapshot["identity"], snapshot)
        result = await _run_remote_materialize_command(
            node,
            snapshot["identity"],
            "materialize-credentials",
            timeout=120,
        )
    response = {
        "ok": True,
        "operation_id": operation_id,
        "node_id": str(node.get("node_id") or ""),
        "hostname": str(node.get("pbname") or node.get("hostname") or ""),
        "materialization": result,
        "message": "Remote sealed credentials materialized and acknowledged.",
    }
    operations.complete(operation_id, response)
    return response


@router.post("/credentials/rewrap")
@_cluster_worker_operation
async def rewrap_cluster_credentials(
    request: Request,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Rewrap one or all current credentials for exact active recipients."""

    payload = await _optional_json_payload(request)
    return await _cluster_local_io(_rewrap_cluster_credentials_local, payload)


def _rewrap_cluster_credentials_local(payload: dict[str, Any]) -> dict[str, Any]:
    """Run the complete rewrap transaction under one thread-owned mutation lock."""

    operation_id = str(payload.get("operation_id") or payload.get("request_id") or uuid.uuid4().hex)
    credential_id = str(payload.get("credential_id") or "").strip() or None
    if credential_id is not None:
        _validate_instance_name(credential_id)
    try:
        store = CredentialStore(Path(PBGDIR) / "data" / "credentials")
        with credential_mutation_lock(store.root):
            operations, completed = _begin_credential_operation(
                operation_id,
                "cluster_credential_rewrap",
                credential_id or "*",
            )
            if completed is not None:
                return completed
            result = ClusterCredentialPublisher(_cluster_root(), store).rewrap(credential_id)
            materialization = _materialize_credentials(_cluster_root(), write=True)
            snapshot = _load_cluster_snapshot()
            _request_pbcluster_sync(_cluster_root())
            response = {
                "ok": True,
                "operation_id": operation_id,
                "result": result,
                "materialization": materialization,
                "credentials": _credential_status(snapshot),
            }
            operations.complete(operation_id, response)
            return response
    except CredentialPublicationError as exc:
        _log(SERVICE, f"Cluster credential rewrap blocked: {exc}", level="WARNING")
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        _log(SERVICE, f"Cluster credential rewrap failed: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Cluster credential rewrap failed") from exc


@router.post("/credentials/rotate-local-key")
def rotate_local_cluster_credential_key(
    session: SessionToken = Depends(require_auth),
    operation_id: str | None = None,
    request_id: str | None = None,
) -> dict[str, Any]:
    """Rotate this node's owner-only crypto keys and rewrap all current secrets."""

    operation_id = operation_id or request_id or uuid.uuid4().hex
    try:
        store = CredentialStore(Path(PBGDIR) / "data" / "credentials")
        operations, completed = _begin_credential_operation(
            operation_id,
            "cluster_rotate_local_credential_key",
        )
        if completed is not None:
            return completed
        with credential_mutation_lock(store.root):
            result = ClusterCredentialPublisher(_cluster_root(), store).rotate_local_keys(
                operation_id=operation_id,
            )
            materialization = _materialize_credentials(_cluster_root(), write=True)
            snapshot = _load_cluster_snapshot()
            _request_pbcluster_sync(_cluster_root())
        response = {
            "ok": True,
            "operation_id": operation_id,
            "result": result,
            "materialization": materialization,
            "credentials": _credential_status(snapshot),
        }
        operations.complete(operation_id, response)
        return response
    except CredentialPublicationError as exc:
        _log(SERVICE, f"Local cluster key rotation blocked: {exc}", level="WARNING")
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        _log(SERVICE, f"Local cluster key rotation failed: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Local cluster key rotation failed") from exc


@router.get("/credentials/operations/{operation_id}")
def get_cluster_credential_operation(
    operation_id: str,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Return durable secret-free status for one Cluster credential mutation."""

    try:
        record = _credential_operation_store().get(operation_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if record is None:
        raise HTTPException(status_code=404, detail="Cluster credential operation not found")
    return record


@router.post("/credentials/migration-conflicts/{conflict_id}/resolve")
async def resolve_cluster_migration_conflict(
    conflict_id: str,
    request: Request,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Record an authenticated candidate/existing migration conflict decision."""

    from backend.credentials.credential_migration import resolve_migration_conflict

    payload = await _optional_json_payload(request)
    operation_id = str(payload.get("operation_id") or payload.get("request_id") or uuid.uuid4().hex)
    choice = str(payload.get("choice") or "")
    try:
        operations, completed = _begin_credential_operation(
            operation_id,
            "cluster_migration_conflict_resolution",
            conflict_id,
        )
        if completed is not None:
            return completed
        resolution = resolve_migration_conflict(
            PBGDIR,
            conflict_id,
            choice,
            resolution_id=operation_id,
        )
        response = {
            "ok": True,
            "operation_id": operation_id,
            "conflict": resolution,
        }
        operations.complete(operation_id, response)
        _request_pbcluster_sync(_cluster_root())
        return response
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as exc:
        _log(SERVICE, f"Migration conflict resolution failed: {exc}", level="WARNING")
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/desired-state")
def get_desired_state(session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Return materialized V7/PB8/PB9 desired state and tombstones."""

    snapshot = _load_cluster_snapshot()
    desired_state = snapshot["desired_state"]
    return {
        "generation": int(snapshot["cluster_nodes"].get("generation") or 0),
        "desired_state": desired_state,
        "instances": _instance_list(desired_state),
        "tombstones": _tombstone_list(desired_state),
        "pb8_instances": _pb8_instance_list(desired_state),
        "pb8_tombstones": _pb8_tombstone_list(desired_state),
        "pb9_instances": _pb8_instance_list(desired_state, key="pb9_instances"),
        "pb9_tombstones": _pb8_tombstone_list(desired_state, key="pb9_tombstones"),
        "credentials": _credential_status(snapshot),
    }


@router.post("/pb8-instances/{name}/action")
def mutate_pb8_instance_state(
    name: str,
    body: PB8InstanceActionIn,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Apply one explicit PB8 lifecycle action with generation and capability guards."""

    _validate_instance_name(name)
    snapshot = _load_cluster_snapshot()
    generation = int(snapshot["cluster_nodes"].get("generation") or 0)
    if generation != body.expected_generation:
        raise HTTPException(status_code=409, detail="Cluster state changed. Refresh PB8 desired state before retrying.")
    current = snapshot["desired_state"].get("pb8_instances", {}).get(name)
    if not isinstance(current, dict):
        raise HTTPException(status_code=404, detail=f"PB8 instance '{name}' not found")
    if current.get("conflicted") is True:
        raise HTTPException(status_code=409, detail=f"PB8 instance '{name}' is conflicted")
    if body.action == "delete":
        from api import v8_instances

        result = v8_instances.delete_v8_instance(name, session)
        result["action"] = "delete"
        _request_pbcluster_sync(_cluster_root())
        return result

    nodes = snapshot["cluster_nodes"].get("nodes")
    nodes = nodes if isinstance(nodes, dict) else {}
    local_node_id = str(snapshot["identity"].get("node_id") or "")
    sync_status = _load_sync_status_summary(_cluster_root())
    assigned_host = str(current.get("assigned_host") or "")
    operation_name = ""
    operation_payload: dict[str, Any] = {"instance": name}
    if body.action == "start":
        target = nodes.get(assigned_host)
        if not isinstance(target, dict) or _node_pb8_capability(target, local_node_id, sync_status) is not True:
            raise HTTPException(status_code=409, detail="Assigned node does not advertise PB8 Cluster support")
        if current.get("desired_state") == "running":
            return {"ok": True, "changed": False, "action": "start", "instance": name}
        operation_name = "START_PB8_INSTANCE"
    elif body.action == "stop":
        if current.get("desired_state") == "stopped":
            return {"ok": True, "changed": False, "action": "stop", "instance": name}
        operation_name = "STOP_PB8_INSTANCE"
    else:
        target_node_id = str(body.target_node_id or "")
        target = nodes.get(target_node_id)
        if not isinstance(target, dict):
            raise HTTPException(status_code=422, detail="A registered target node is required")
        if _node_pb8_capability(target, local_node_id, sync_status) is not True:
            raise HTTPException(status_code=409, detail="Target node does not advertise PB8 Cluster support")
        if current.get("desired_state") != "stopped":
            raise HTTPException(status_code=409, detail="Stop the PB8 instance before moving it")
        if target_node_id == assigned_host:
            return {"ok": True, "changed": False, "action": "move", "instance": name}
        version = int(current.get("version") or 0)
        operation_name = "MOVE_PB8_INSTANCE"
        operation_payload.update({
            "version": str(version + 1),
            "parent_version": str(version),
            "from": assigned_host,
            "to": target_node_id,
            "desired_state": "stopped",
            "config_manifest_hash": str(current.get("config_manifest_hash") or ""),
        })
    operation = append_operation(_cluster_root(), operation_name, operation_payload)
    rebuild_materialized_state(_cluster_root())
    _request_pbcluster_sync(_cluster_root())
    _log(SERVICE, f"Applied {operation_name} for PB8 instance '{name}'", level="INFO")
    return {
        "ok": True,
        "changed": True,
        "action": body.action,
        "instance": name,
        "op_id": operation["op_id"],
    }


@router.get("/oplog")
def get_oplog(
    limit: int = Query(50, ge=1, le=500),
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Return recent local cluster operations, newest first."""

    try:
        root = _cluster_root()
        paths = ClusterPaths.from_root(root)
        if root.is_symlink():
            raise ClusterStateError("cluster root must not be a symlink")
        try:
            has_state = any(root.iterdir())
        except FileNotFoundError:
            has_state = False
        if not has_state:
            return {"count": 0, "operations": []}
        for path in (root / ".append_sequence", root / ".append_sequence.lock"):
            if path.is_symlink():
                raise ClusterStateError("cluster history lock must not be a symlink")
        # Checkpoint replacement/pruning uses this same history transaction.
        # Residual state without a valid identity is an error, not an empty log.
        with advisory_file_lock(root / ".append_sequence"):
            for path in (paths.cluster_id, paths.node_id, paths.node_identity):
                if path.is_symlink():
                    raise ClusterStateError("cluster identity must not contain symlinks")
            identity = read_local_identity(root)
            operations = load_operations(root, expected_cluster_id=str(identity["cluster_id"]))
    except HTTPException:
        raise
    except Exception as exc:
        _log(SERVICE, f"Failed to load cluster oplog: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Failed to load cluster oplog") from exc
    # Reverse the canonical replay order; seq is numeric and local to its actor.
    operations.sort(
        key=lambda item: (
            int(item["created_at"]),
            str(item["actor"]),
            int(item["seq"]),
            str(item["op_id"]),
        ),
        reverse=True,
    )
    return {
        "count": len(operations),
        "operations": operations[:limit],
    }


@router.get("/bootstrap-preview")
def get_bootstrap_preview(session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Preview local V7 configs that are missing or stale in desired state."""

    try:
        return _build_bootstrap_plan()
    except HTTPException:
        raise
    except Exception as exc:
        _log(SERVICE, f"Failed to build cluster bootstrap preview: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Failed to build bootstrap preview") from exc


@router.post("/bootstrap")
def apply_bootstrap(
    expected_generation: Annotated[int | None, Query(ge=0)] = None,
    session: SessionToken = Depends(require_auth),
) -> dict[str, Any]:
    """Write local V7 configs into the cluster oplog as explicit UPSERT_CONFIG ops."""

    try:
        plan = _build_bootstrap_plan()
        current_generation = int(plan.get("generation") or 0)
        if expected_generation is not None and current_generation != expected_generation:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Cluster generation changed "
                    f"(expected {expected_generation}, current {current_generation}). "
                    "Refresh the bootstrap preview."
                ),
            )
        result = _apply_bootstrap_plan(plan)
        return {
            "ok": result["counts"]["failed"] == 0,
            "before": plan,
            "result": result,
            "after": _build_bootstrap_plan(),
        }
    except HTTPException:
        raise
    except Exception as exc:
        _log(SERVICE, f"Failed to apply cluster bootstrap: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Failed to apply bootstrap") from exc


@router.post("/bootstrap/nodes/{hostname}")
def apply_bootstrap_node(hostname: str, session: SessionToken = Depends(require_auth)) -> dict[str, Any]:
    """Record one known VPS host as non-replica bootstrap inventory."""

    del session
    target = str(hostname or "").strip()
    try:
        _validate_instance_name(target)
        plan = _build_bootstrap_plan()
        item = next(
            (
                item
                for item in plan.get("items", [])
                if str(item.get("type") or "") == "node"
                and str(item.get("hostname") or item.get("pbname") or "").strip() == target
            ),
            None,
        )
        if not item:
            raise HTTPException(status_code=404, detail="VPS host is not known to VPS Manager")

        action = str(item.get("action") or "")
        if action not in {"add", "update"}:
            return {
                "ok": True,
                "changed": False,
                "before": item,
                "result": {
                    "applied": [],
                    "skipped": [{"type": "node", "name": target, "action": action, "reason": item.get("reason") or ""}],
                    "failed": [],
                    "counts": {"applied": 0, "skipped": 1, "failed": 0},
                },
                "after": _build_bootstrap_plan(),
            }

        result = _apply_bootstrap_plan({"items": [item]})
        return {
            "ok": result["counts"]["failed"] == 0,
            "changed": bool(result["counts"].get("applied")),
            "before": item,
            "result": result,
            "after": _build_bootstrap_plan(),
        }
    except HTTPException:
        raise
    except Exception as exc:
        _log(SERVICE, f"Failed to apply cluster bootstrap node for {target}: {exc}", level="ERROR")
        raise HTTPException(status_code=500, detail="Failed to apply bootstrap node") from exc


@_cluster_worker_operation
async def onboard_vps_cluster_node(
    hostname: str,
    *,
    ssh_passwords: dict[str, str] | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Register, connect and fully join one VPS Manager host to this cluster."""

    target = str(hostname or "").strip()
    _validate_instance_name(target)
    async with _VPS_ONBOARD_LOCK:
        if progress_callback:
            progress_callback({"phase": "registering", "label": "Registering the local Cluster node candidate...", "percent": 5})
        def register_node() -> tuple[dict, dict]:
            """Finish registration and snapshot acquisition before releasing ownership."""
            bootstrap = apply_bootstrap_node(target, session=None)
            return bootstrap, _load_cluster_snapshot()

        def update_node(updates: dict[str, Any], *, rebuild: bool = False) -> dict:
            """Persist one local update and read its resulting snapshot together."""
            append_operation(_cluster_root(), "UPDATE_NODE", updates)
            if rebuild:
                rebuild_materialized_state(_cluster_root())
            return _load_cluster_snapshot()

        bootstrap, snapshot = await _cluster_local_io(register_node)
        nodes = _node_list(snapshot["cluster_nodes"])
        node = next(
            (
                item
                for item in nodes
                if str(item.get("pbname") or item.get("hostname") or "").strip() == target
            ),
            None,
        )
        if not node:
            raise HTTPException(status_code=404, detail="Cluster node was not created")

        if normalize_node_sync_mode(node) != "reachable":
            if progress_callback:
                progress_callback({"phase": "configuring_ssh", "label": "Applying stored VPS SSH settings...", "percent": 12})
            settings = _validate_node_sync_settings({
                "sync_mode": "reachable",
                "remote_pbgui_dir": node.get("remote_pbgui_dir"),
                "ssh_host": node.get("ssh_host"),
                "ssh_user": node.get("ssh_user"),
                "ssh_port": node.get("ssh_port", 22),
                "sync_peers": node.get("sync_peers", []),
            })
            _validate_sync_peers_for_node(settings, node, nodes)
            snapshot = await _cluster_local_io(
                update_node, {"node_id": str(node.get("node_id") or ""), **settings}, rebuild=True,
            )
            nodes = _node_list(snapshot["cluster_nodes"])
            node = _node_for_id(nodes, str(node.get("node_id") or ""))
            if not node:
                raise HTTPException(status_code=404, detail="Cluster node disappeared while enabling SSH")

        if progress_callback:
            progress_callback({"phase": "repairing_ssh", "label": "Installing and verifying restricted Cluster SSH keys...", "percent": 22})
        repair = await _repair_node_cluster_ssh(
            node,
            snapshot["identity"],
            nodes,
            ssh_passwords=ssh_passwords,
        )
        snapshot = await _cluster_local_io(_load_cluster_snapshot)
        nodes = _node_list(snapshot["cluster_nodes"])
        node = _node_for_id(nodes, str(node.get("node_id") or ""))
        if not node:
            raise HTTPException(status_code=404, detail="Cluster node disappeared after SSH repair")

        if progress_callback:
            progress_callback({"phase": "probing", "label": "Probing the remote Cluster identity and capabilities...", "percent": 36})
        probe = await _probe_cluster_node(node, snapshot["identity"])
        probe_status = str(probe.get("status") or "")
        if probe_status == "not_initialized":
            join = await _run_remote_join(
                node,
                snapshot["identity"],
                progress_callback=progress_callback,
            )
        elif (
            probe_status == "ok"
            and str(probe.get("remote_cluster_id") or "") == str(snapshot["identity"].get("cluster_id") or "")
            and str(probe.get("remote_node_id") or "") == str(node.get("node_id") or "")
        ):
            if node.get("state_replica", True) is False:
                snapshot = await _cluster_local_io(
                    update_node, {"node_id": str(node.get("node_id") or ""), "state_replica": True},
                )
                node = _node_for_id(_node_list(snapshot["cluster_nodes"]), str(node.get("node_id") or ""))
                if not node:
                    raise HTTPException(status_code=404, detail="Cluster node disappeared while restoring replica membership")
            completion_node = _node_with_probe_capability(node, probe)
            join = {
                "ok": True,
                "already_joined": True,
                "node_id": str(node.get("node_id") or ""),
                "hostname": target,
                "completion": await _complete_remote_join_sync(
                    completion_node,
                    snapshot["identity"],
                    progress_callback=progress_callback,
                ),
            }
        else:
            detail = str(probe.get("error") or probe_status or "Remote Cluster probe failed")
            raise HTTPException(status_code=409, detail=f"Cannot join {target}: {detail}")

        completion = join.get("completion") if isinstance(join, dict) else None
        if isinstance(completion, dict) and completion.get("ok") is False:
            raise HTTPException(
                status_code=int(completion.get("status_code") or 502),
                detail=f"Cluster identity joined, but final sync failed: {completion.get('error') or 'unknown error'}",
            )
        pbrun_start = completion.get("pbrun_start") if isinstance(completion, dict) else None
        if (
            _cluster_role_from_monitor_role(node.get("role")) == "vps"
            and isinstance(pbrun_start, dict)
            and pbrun_start.get("started") is not True
        ):
            reason = str(pbrun_start.get("error") or pbrun_start.get("reason") or "unknown error")
            raise HTTPException(status_code=502, detail=f"Cluster joined, but PBRun was not started: {reason}")
        await _cluster_local_io(_request_pbcluster_sync, _cluster_root())
        if progress_callback:
            progress_callback({"phase": "complete", "label": "VPS joined and synchronized with Cluster.", "percent": 100})
        return {
            "ok": True,
            "hostname": target,
            "node_id": str(node.get("node_id") or ""),
            "bootstrap": bootstrap,
            "repair": repair,
            "probe": probe,
            "join": join,
        }


@router.get("/main_page", response_class=HTMLResponse)
def get_main_page(
    request: Request,
    session: SessionToken = Depends(require_auth),
) -> HTMLResponse:
    """Serve the standalone Cluster Sync status page."""

    del session
    html_path = Path(__file__).parent.parent / "frontend" / "cluster.html"
    html = html_path.read_text(encoding="utf-8")

    from api.page_templates import render_page_urls

    html = render_page_urls(request, html, "/api/cluster")

    from backend.core.pbgui_purefunc import PBGUI_SERIAL, PBGUI_VERSION

    html = html.replace('"%%VERSION%%"', json.dumps(PBGUI_VERSION))
    html = html.replace("%%VERSION%%", PBGUI_VERSION)
    html = html.replace('"%%SERIAL%%"', json.dumps(PBGUI_SERIAL))
    html = html.replace("%%SERIAL%%", PBGUI_SERIAL)

    nav_js = Path(__file__).parent.parent / "frontend" / "pbgui_nav.js"
    nav_hash = str(int(nav_js.stat().st_mtime)) if nav_js.exists() else PBGUI_VERSION
    html = html.replace("%%NAV_HASH%%", nav_hash)

    return HTMLResponse(content=html, headers={"Cache-Control": "no-store"})
