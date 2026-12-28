"""Durable single-rental jobs and immutable local PB8 input snapshots."""

from __future__ import annotations

import copy
from contextlib import ExitStack
import ctypes
import errno
import math
import os
import psutil
import hashlib
import json
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import time
import threading
import uuid
from pathlib import Path

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import human_log as _log
from backend.core.secure_files import atomic_write_private_bytes, atomic_write_private_text, ensure_private_directory, read_regular_file_nofollow
from backend.vast.vast_credentials import VastCredentialStore
from backend.vast.vast_provider import VastClient, VastError, number, positive_id, supports_cuda_worker

from backend.vast.vast_exchanges import SUPPORTED_EXCHANGES
from backend.vast.vast_worker_compatibility import config_for_worker

SERVICE = "Vast"
PROJECT = Path(__file__).resolve().parents[2]
IMAGE = "ghcr.io/msei99/pbgui-pb8-worker@sha256:f5bc5f31c80b0d3e923aba2ca02cacc9d4980e20b63245c9ff24e999d7fb1d4a"
REVISION = "15d6404f33bd5623d46a46e04ea694188ea7acea"
LEGACY_B9_REVISION = "b9d6692ea41266ecb4ab81d40bb5e5baef29b50a"
PREVIOUS_REVISION = "69227b75e808f8ce1f4b8949350b3311916bd377"
ORIGINAL_REVISION = "ee2b7d49fd53ef790a66a28e2c85f2a6c8faebe8"
# Persisted rental intents keep their own immutable image/revision pair.
SUPPORTED_RENTAL_IMAGE_REVISIONS = {
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:ced3a905d4f6ce68e0fab57c47ac65f48b26a0c9a67ef647e714ee99742b2db7': 'ce9c2e4e1d1cd9089f55fbd10f9badf78a50f782',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:edc3d288dd52a6bed79cc3bd0ef11a3da5b669643002a918f23943f396fb9e76': '4c278756e0c85450cee8e12f3a788ad3e3372168',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:f61226848312a7be731a987b2db9ab43be83db2184c9b9f3da36cb9243bb6690': '9004fcd799586a217c65d6d71500b2672694687f',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:1066828d93c7d002194ae6017a0b4be30f978f00476841b61f7f70aab1990961': '9004fcd799586a217c65d6d71500b2672694687f',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:e3459cbbf12b23bfc66854f5f1a03640cf301a2b25272a296bbc39cb0efc54ec': '9004fcd799586a217c65d6d71500b2672694687f',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:2570575aa0cc7c9745b5e86382a2dfdf162279bb42850a981e57eaffb342f258': '7e3f6d4ea37e6ff0713ffb37a73a52a886072706',
    'ghcr.io/msei99/pbgui-pb9-worker@sha256:7ee6a7bf0f6bb0c235e87ab2988efd1d2f0529f4348f1d9c20a13d8384395bcb': 'bf7329b039595e65acdf5c14475078912aeede96',
    IMAGE: REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:3aa5c16b22a62983ec5dc46862c21c2d959856bf2362d4d9b39e3ded61f000cf": LEGACY_B9_REVISION,
    "ghcr.io/msei99/pbgui-pb9-worker@sha256:9a8a4bbb6c5dfb8f927e1652dd52894da83f4bff03b74d0422814d0b3941d99b": "1b5805ed52c9fdf8eab6d21ed938e2c73edda85b",
    "ghcr.io/msei99/pbgui-pb9-worker@sha256:59dfb6f06a33886c9da007a013831c859507f90cfce6ba668cb118b171c9f5c9": "da9f90d6d1c27ec77bb582164bbf7ab78d12a0a2",
    "ghcr.io/msei99/pbgui-pb9-worker@sha256:8093291ccefb61db45da7bdc7812186d2267ca91d2492f8d813fa4499b6d291f": "1b85ea6cc4bb7b917ada43725044b7559763c46e",
    "ghcr.io/msei99/pbgui-pb9-worker@sha256:13868e9b2bdc4a2109cf1fb6981971dac90aa1213d0215294983d80da2cc8712": "1b85ea6cc4bb7b917ada43725044b7559763c46e",
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:1941f03f96af1fca2062bcf8f9fa45939e1528af2d03f3322060945e9fe140b1": LEGACY_B9_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:15698800ffa48634708742425856608c403db26d6aeeb32d6cb5d05b15b0266d": LEGACY_B9_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:d966b601dedbf49641a85feb4b5c13963f855d998c7d465c02af89f73c272abf": LEGACY_B9_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:0e49bae53a7f104b2ead7ab3e9dcb2c5a83aa117291086f4ad87ca0a8fc367aa": LEGACY_B9_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:dc83342c2d4b9d643164bc064a14fa944fdc8f0d0834b25de8379343736365ae": LEGACY_B9_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:47032b1e42076555a29909a9b888cd24efb69dec6ccd80d06ac26b0bc653ac99": "00ce7d0ddf123071ae67db149753d6b3619f52ac",
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:792a11f40098a3fffe9365c46e38f60c7bddaa35179c9bc608d130b5e1449dbe": "061e472e3d400cb3a740583d52f9d46e02eaf781",
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:32d7ee7a00330e01e4a2b8856275289eb8ee4b067542b09cfdce5e81c3b3691c": "061e472e3d400cb3a740583d52f9d46e02eaf781",
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:3fadf2220b4b19ee58aff6df95fa62a5e27e30d5a8058015e326ad4c229f55e0": "7b639e1180fa6bfe02e110429d4f931933c73089",
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:d715bf7596215f9664ab3c439b463f7cc265753775a226f23e308db38ed0676d": "903ed11153ce82d1b6760604eaa3a553309a752a",
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:a1a458b296653e438d2dac5a1cbfd4fa990045ce28cd4a2f70684fc2a404a0bf": "903ed11153ce82d1b6760604eaa3a553309a752a",
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:09cb0f9ba004db44f3ca02a7b3b03ea3211fd9e6c3c9ea33794cd4c6d24dee30": "903ed11153ce82d1b6760604eaa3a553309a752a",
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:8ad62f43decae47fe670f3ac15ba7e4d7c648f0bb030fa511cd4771321ff4327": PREVIOUS_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:70366b9989a12528245d4c263e0e3dc4350271427afd76f9568dcf29cf33878f": PREVIOUS_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:bee2e513d77e2c22f5b0671392063c51bb04bd547c7334e614fe918ada2d49e2": PREVIOUS_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:f078b47466f53e3039b13e41905531d9504ca6caca7b57469499fae20b77ec0e": PREVIOUS_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:8a85444f341a447564fc23e955b34f8a68b1970afc54026334aefa204c6cbc56": PREVIOUS_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:bc330893bef1864065dc21835faac725e551383c3455ad4c5908a6713417268e": PREVIOUS_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:b67111ebcc0d0c55c57c0b27ad8d2017c8577061a47a4b7909936bd4215c0fc4": PREVIOUS_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:b6f61c54b546640f5f00e386c10a27380e0ed8715788bcc8c4b597eedff58dbc": ORIGINAL_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:ea52a9ea51f1945b5c3c5133246fd125ee7793faa288754b21e095b95e138743": ORIGINAL_REVISION,
    "ghcr.io/msei99/pbgui-pb8-worker@sha256:0d827eb097a9d26c9088421097b4a9f0eacf660f08613871c48946ddf71a0a88": ORIGINAL_REVISION,
}
from backend.vast.vast_worker_profiles import PB9 as _PB9_WORKER_PROFILE, PB9_ARCHIVED_RENTALS
SUPPORTED_RENTAL_IMAGE_REVISIONS.update({p.image: p.revision for p in PB9_ARCHIVED_RENTALS})
if _PB9_WORKER_PROFILE.published:
    SUPPORTED_RENTAL_IMAGE_REVISIONS[_PB9_WORKER_PROFILE.image]=_PB9_WORKER_PROFILE.revision
SUPPORTED_RENTAL_IMAGES = tuple(SUPPORTED_RENTAL_IMAGE_REVISIONS)
from backend.vast.vast_config_validation import MAX_ITERATIONS, METRICS, validate_cloud_config

TERMINAL = {"completed", "cancelled", "failed"}
MAX_JOB_RECORD_BYTES = 16 * 1024 * 1024
MAX_INPUT_MANIFEST_BYTES = 1024**3
_SCAN_WARNING_LOCK = threading.Lock()
_SCAN_WARNING_AT = 0.0


class IncompleteJobStore(VastError):
    """Reject decisions which require a complete local rental inventory."""

    def __init__(self, unreadable: list[dict]) -> None:
        """Keep structured diagnostics while exposing a safe conflict message."""
        self.unreadable = unreadable
        super().__init__('Cloud job inventory is incomplete; inspect unreadable records before starting or removing jobs', 409)


def _warn_unreadable(count: int) -> None:
    """Bound repeated scan diagnostics across short-lived store objects."""
    global _SCAN_WARNING_AT
    with _SCAN_WARNING_LOCK:
        now = time.monotonic()
        if now - _SCAN_WARNING_AT < 60:
            return
        _SCAN_WARNING_AT = now
    _log(SERVICE, f'Cloud job inventory contains {count} unreadable record(s)', level='WARNING')


def _rename_job_directory(source: Path, target: Path) -> None:
    """Publish under the caller's namespace lock, preferring atomic no-replace."""
    if sys.platform == 'linux':
        libc = ctypes.CDLL(None, use_errno=True)
        try:
            rename = libc.renameat2
        except AttributeError:
            rename = None
        if rename is not None:
            rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
            rename.restype = ctypes.c_int
            if rename(-100, os.fsencode(source), -100, os.fsencode(target), 1) == 0:  # RENAME_NOREPLACE
                return
            error = ctypes.get_errno()
            if error not in (errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP):
                raise OSError(error, os.strerror(error))
    # Compatibility path: all PBGui publishers hold the same cross-process
    # namespace lock across this check and rename. Never replace an empty target.
    if os.path.lexists(target):
        raise FileExistsError('Cloud job already exists')
    os.rename(source, target)


def job_id(value: str) -> str:
    """Allow only generated IDs in filesystem paths and service names."""
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{32}", value):
        raise VastError("Invalid cloud job ID", 422)
    return value


def config_name(value: str) -> str:
    """Validate a saved optimizer name without permitting path traversal."""
    if not isinstance(value, str) or not value or len(value) > 160 or value in (".", "..") or any(c in value for c in "/\\\x00") or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise VastError("Invalid optimizer config name", 422)
    return value


def digest(path: Path) -> str:
    """Hash a file in bounded chunks."""
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path: Path, value: dict) -> None:
    """Atomically publish a private non-secret state or manifest."""
    atomic_write_private_text(path, json.dumps(value, indent=4, allow_nan=False) + "\n")


class _ProgressReader:
    """Count source bytes consumed by tarfile without buffering whole inputs."""

    def __init__(self, stream, advance) -> None:
        self.stream = stream
        self.advance = advance

    def read(self, size: int = -1) -> bytes:
        """Forward one bounded read and publish its consumed byte count."""
        value = self.stream.read(size)
        if value:
            self.advance(len(value))
        return value


def _write_input_archive(folder: Path, relative_files: list[Path], target: Path, progress, *, extra_files=()) -> None:
    """Write the existing gzip-tar format while reporting actual source consumption."""
    members = [Path('optimize.json'), Path('manifest.json'),
               *extra_files,
               *(Path('ohlcv') / relative for relative in relative_files)]
    sizes = [safe.stat().st_size for relative in members
             for safe in [folder / relative]]
    total = sum(sizes)
    completed = 0
    files_completed = 0
    started = time.monotonic()
    last_report = started

    def report(*, force: bool = False) -> None:
        """Rate-limit persistent progress while retaining a final exact sample."""
        nonlocal last_report
        now = time.monotonic()
        if not force and now - last_report < 0.5:
            return
        elapsed = max(0, now - started)
        rate = completed / elapsed if completed > 0 and elapsed > 0 else 0
        progress({'stage': 'compressing', 'files_completed': files_completed,
                  'files_total': len(members), 'bytes_completed': completed,
                  'bytes_total': total, 'bytes_per_second': rate,
                  'elapsed_seconds': elapsed,
                  'eta_seconds': (total - completed) / rate if rate > 0 else None})
        last_report = now

    def advance(count: int) -> None:
        """Account for bytes only after tarfile has consumed them."""
        nonlocal completed
        completed += count
        report()

    report(force=True)
    with tarfile.open(target, 'w:gz') as archive:
        for relative, size in zip(members, sizes):
            source = folder / relative
            info = archive.gettarinfo(str(source), arcname=str(Path('input') / relative))
            if not info.isfile() or info.size != size:
                raise VastError('Prepared input changed before compression', 409)
            with source.open('rb') as stream:
                archive.addfile(info, _ProgressReader(stream, advance))
            files_completed += 1
            report()
    report(force=True)


def native_job_config(source: dict, iterations: int, workers: int, use_adg: bool) -> dict:
    """Prepare a supported fresh GPU job without local CUDA or source edits."""
    if type(iterations) is not int or not 256 <= iterations <= MAX_ITERATIONS or type(workers) is not int or not 1 <= workers <= 64:
        raise VastError(f"Choose 256–{MAX_ITERATIONS:,} iterations and 1–64 CPU workers", 422)
    errors = validate_cloud_config(source, iterations, workers, use_adg=use_adg, image=IMAGE, revision=REVISION)
    if errors:
        raise VastError("Cloud configuration is invalid: " + "; ".join(
            item['path'] + ": " + item['message'] + " " + " ".join(item.get('suggestions', []))
            for item in errors), 422)
    config = config_for_worker(source, REVISION)
    live, bt, opt = config["live"], config["backtest"], config["optimize"]
    if bt.get("suite_enabled"):
        from backend.vast.vast_scenarios import flatten_overrides
        for scenario in bt.get("scenarios", []):
            if scenario.get("overrides"):
                # PB8's GPU preflight expects dotted paths before suite materialization.
                scenario["overrides"] = flatten_overrides(scenario["overrides"])

    if live.get("strategy_kind") not in ("trailing_martingale", "ema_anchor"):
        raise VastError("This image supports trailing_martingale and ema_anchor", 422)
    if config.get("coin_overrides") or opt.get("enable_overrides") or bt.get("market_settings_sources"):
        raise VastError("Cloud export does not yet support coin or optimizer overrides", 422)
    if bt.get("btc_collateral_cap") or (opt.get("gpu", {}).get("successive_halving") or {}).get("enabled"):
        raise VastError("Cloud jobs currently require no BTC collateral and no successive halving", 422)
    coins = live.get("approved_coins")
    if not isinstance(coins, dict) or any(not isinstance(coins.get(side), list) for side in ("long", "short")):
        raise VastError("Explicit approved coin lists are required", 422)
    if use_adg:
        for objective in opt["scoring"]:
            if objective.get("metric") == "gain_strategy_eq":
                objective["metric"] = "adg_strategy_eq"
    requested = {item.get("metric") for item in opt.get("scoring", []) + opt.get("limits", [])}
    unsupported = requested - METRICS
    if unsupported:
        raise VastError("Unsupported cloud metrics: " + ", ".join(sorted(str(x) for x in unsupported)) + ". For gain_strategy_eq, explicitly select the ADG job-copy option.", 422)
    config.pop("pbgui", None)
    live["user"] = "vast_optimizer"
    # The pinned PB8 runtime enforces offline coverage and rejects missing
    # metadata/candles instead of contacting exchanges. Never inherit online
    # mode from a local source configuration.
    bt.update(offline=True, ohlcv_source_dir="/work/pbgui/input/ohlcv", hlcvs_data_dir=None, base_dir="backtests")
    opt.update(backend="gpu", iters=iterations, n_cpus=workers)
    opt.setdefault("gpu", {}).update(exact_workers=workers)
    return config


def services_available() -> bool:
    """Check local supervision support without starting a service or rental."""
    if not shutil.which("systemd-run") or not shutil.which("ssh") or not shutil.which("ssh-keygen"):
        return False
    try:
        return subprocess.run(["systemctl", "--user", "show-environment"], stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, timeout=5).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


class MissingJobDirectory(VastError):
    """A validated job ID has no remaining directory in the local store."""


class JobStore:
    """Own the local cloud job namespace and cross-process state transitions."""

    def __init__(self, root: Path | None = None) -> None:
        """Avoid filesystem work until an explicit operation is requested."""
        self.root = Path(root) if root is not None else PROJECT / "data/vast"

    def directory(self, identifier: str) -> Path:
        """Resolve only existing owned job directories without following links."""
        path = self.root / "jobs" / job_id(identifier)
        if path.is_symlink() or (self.root / "jobs").is_symlink():
            raise VastError("Cloud job not found", 404)
        if not path.is_dir():
            if not path.exists():
                raise MissingJobDirectory("Cloud job not found", 404)
            raise VastError("Cloud job not found", 404)
        return path

    def read(self, identifier: str, filename: str = "state.json") -> dict:
        """Read a bounded structured job record."""
        if filename not in {"state.json", "intent.json", "control.json", "attempt.json", "editor.json", "input/manifest.json", "input/optimize.json"}:
            raise VastError("Invalid job record", 422)
        path = self.directory(identifier) / filename
        try:
            maximum = MAX_INPUT_MANIFEST_BYTES if filename.startswith('input/') else MAX_JOB_RECORD_BYTES
            if path.stat().st_size > maximum:
                raise ValueError("oversized")
            value = json.loads(read_regular_file_nofollow(path, self.root))
            if not isinstance(value, dict):
                raise ValueError("invalid")
            return value
        except (OSError, ValueError, RuntimeError):
            raise VastError("Cloud job record cannot be read", 500) from None

    def update(self, identifier: str, **changes) -> dict:
        """Serialize each read-modify-write and increment its state generation."""
        directory = self.directory(identifier)
        with advisory_file_lock(directory / ".state-lock"):
            state = self.read(identifier)
            events = []
            for key in ('status', 'rental_state', 'provider_status'):
                value = changes.get(key)
                if value != state.get(key) and value in {
                    'ready','preparing','provisioning','uploading','running','collecting','completed','failed','cancelled',
                    'active','creation_pending','destroy_pending','deletion_verified','offline','loading','starting','stopped','exited','paused'}:
                    events.append(f'{key}: {value}')
            if type(changes.get('instance_id')) is int and changes['instance_id'] != state.get('instance_id'):
                events.append(f"Instance confirmed: {changes['instance_id']}")
            state.update(changes)
            state["updated_at"] = time.time()
            state["generation"] = int(state.get("generation", 0)) + 1
            write_json(directory / "state.json", state)
            if events:
                _log('VastRunner', f"{identifier}: " + ' · '.join(events), level='INFO')
            return state

    def list(self) -> list[dict]:
        """Require complete inventory for capacity, ownership and deletion decisions."""
        rows, unreadable = self.list_with_errors()
        if unreadable:
            raise IncompleteJobStore(unreadable)
        return rows

    def list_with_errors(self) -> tuple[list[dict], list[dict]]:
        """Explicitly expose healthy records and non-secret per-record diagnostics."""
        folder = self.root / "jobs"
        rows = []
        unreadable = []
        try:
            if folder.is_symlink():
                raise VastError('Invalid cloud jobs directory', 500)
            if not folder.exists():
                return [], []
            for path in folder.iterdir():
                if not re.fullmatch(r'[0-9a-f]{32}', path.name) or not path.is_dir():
                    continue
                category = 'record_unreadable'
                try:
                    row = self.read(path.name)
                    category = 'record_invalid'
                    stamp = row.get('created_at', 0)
                    if (row.get('id') != path.name or not isinstance(row.get('status'), str)
                            or type(stamp) not in (int, float) or not math.isfinite(stamp)
                            or ('rental_state' in row and not isinstance(row['rental_state'], str))):
                        raise ValueError('Invalid job state')
                    for key in ('lease_id', 'active_job'):
                        if row.get(key) is not None:
                            job_id(row[key])
                    rows.append(row)
                except (VastError, ValueError, OverflowError):
                    try:
                        path.lstat()
                    except FileNotFoundError:
                        continue
                    unreadable.append({'id': path.name, 'category': category})
        except OSError as exc:
            _log(SERVICE, 'Cloud jobs directory cannot be scanned: ' + type(exc).__name__, level='ERROR')
            raise VastError('Cloud jobs directory cannot be scanned', 500) from None
        if unreadable:
            _warn_unreadable(len(unreadable))
        return sorted(rows, key=lambda row: row.get('created_at', 0), reverse=True), unreadable

    def publish(self, state: dict, *, intent: dict | None = None) -> Path:
        """Make complete initial records visible in one namespace transition."""
        identifier = job_id(state['id'])
        ensure_private_directory(self.root)
        jobs = self.root / 'jobs'
        if jobs.is_symlink():
            raise VastError('Invalid cloud jobs directory', 500)
        ensure_private_directory(jobs)
        staging = jobs / f'.creating-{identifier}-{uuid.uuid4().hex}'
        ensure_private_directory(staging)
        try:
            write_json(staging / 'state.json', state)
            write_json(staging / 'control.json', {'stop': False, 'cleanup': False})
            if intent is not None:
                write_json(staging / 'intent.json', intent)
            with advisory_file_lock(self.root / '.lock'):
                _rename_job_directory(staging, jobs / identifier)
        except BaseException as exc:
            _log(SERVICE, 'Cloud job publication failed: ' + type(exc).__name__, level='ERROR')
            shutil.rmtree(staging)
            raise
        return jobs / identifier

    def exchanges(self, row: dict) -> list[str]:
        """Read frozen exchange metadata, with an export-manifest fallback for older jobs."""
        values = row.get('exchanges')
        if isinstance(values, list):
            return [value for value in values if isinstance(value, str)]
        identifier = job_id(row['id'])
        manifest_path = self.directory(identifier) / 'input/manifest.json'
        if not manifest_path.exists():
            return []
        manifest = self.read(identifier, 'input/manifest.json')
        result = []
        for entry in manifest.get('files', []):
            path = entry.get('path', '') if isinstance(entry, dict) else ''
            parts = Path(path).parts if isinstance(path, str) else ()
            if len(parts) > 1 and parts[0] == 'ohlcv':
                exchange = parts[1]
                if exchange in SUPPORTED_EXCHANGES and exchange not in result:
                    result.append(exchange)
        return result

    def prepared_input_directory(self, identifier: str) -> Path:
        """Resolve an immutable snapshot reference without duplicating its file tree."""
        current = job_id(identifier)
        seen = set()
        for _ in range(8):
            if current in seen:
                raise VastError("Prepared input snapshot reference is cyclic", 422)
            seen.add(current)
            state = self.read(current)
            source = state.get("snapshot_source_id")
            if source is None:
                path = self.directory(current) / "input"
                if not path.is_dir() or path.is_symlink():
                    raise VastError("Prepared input snapshot is unavailable", 409)
                return path
            current = job_id(source)
        raise VastError("Prepared input snapshot reference is too deep", 422)

    def editor_config(self, identifier: str, *, expected_runtime: str | None = None) -> dict:
        """Read the selected job's settings, never a later same-name saved config."""
        from backend.optimize.optimize_convergence import validate_config
        from backend.vast.vast_worker_profiles import config_runtime
        identifier = job_id(identifier)
        with advisory_file_lock(self.directory(identifier) / '.state-lock'):
            state = self.read(identifier)
            if expected_runtime is not None and state.get('runtime', 'pb8') != expected_runtime:
                raise VastError('Cloud optimizer job not found', 404)
            if state.get('kind') in {'worker', 'calibration'} or state.get('deleted_at'):
                raise VastError('Optimizer job not found', 404)
            folder = self.prepared_input_directory(identifier)
            owner = folder.parent.name
            intent = self.read(owner, 'intent.json')
            filename = 'editor.json' if intent.get('editor_sha256') else 'input/optimize.json'
            manifest = {}
            if filename != 'editor.json':
                manifest_path = folder / 'manifest.json'
                if manifest_path.stat().st_size > MAX_INPUT_MANIFEST_BYTES:
                    raise VastError('Cloud input manifest exceeds the size limit', 422)
                manifest_bytes = read_regular_file_nofollow(manifest_path, self.root)
                if hashlib.sha256(manifest_bytes).hexdigest() != intent.get('manifest_sha256'):
                    raise VastError('Cloud input manifest no longer matches the saved job', 409)
                manifest = json.loads(manifest_bytes)
                if not isinstance(manifest, dict):
                    raise VastError('Invalid cloud input manifest', 422)
            path = self.directory(owner) / filename
            if path.stat().st_size > MAX_JOB_RECORD_BYTES:
                raise VastError('Cloud editor settings exceed the size limit', 422)
            content = read_regular_file_nofollow(path, self.root)
            expected = intent.get('editor_sha256') if filename == 'editor.json' else manifest.get('config_sha256')
            if not expected or hashlib.sha256(content).hexdigest() != expected:
                raise VastError('Cloud editor settings no longer match the saved job', 409)
            document = json.loads(content)
            if not isinstance(document, dict):
                raise VastError('Invalid cloud editor settings', 422)
            config = document.get('config') if filename == 'editor.json' else document
            runtime = state.get('runtime', 'pb8')
            if not isinstance(config, dict) or config_runtime(config) != runtime:
                raise VastError('Cloud editor settings have an invalid runtime', 422)
            config = copy.deepcopy(config)
            iterations = state.get('iterations')
            if type(iterations) is not int or iterations < 1:
                raise VastError('Cloud job iteration limit is unavailable', 422)
            config.setdefault('optimize', {}).update(backend='gpu', iters=iterations)
            gui = config.setdefault('pbgui', {})
            if not isinstance(gui, dict):
                raise VastError('Invalid cloud GUI settings', 422)
            gui['execution'] = 'vast'
            options = gui.setdefault('optimize_runtime', {})
            if not isinstance(options, dict):
                raise VastError('Invalid cloud runtime settings', 422)
            launch_path = folder / 'launch_options.json'
            if filename != 'editor.json' and (launch_path.exists() or launch_path.is_symlink()):
                if launch_path.stat().st_size > MAX_JOB_RECORD_BYTES:
                    raise VastError('Cloud launch settings exceed the size limit', 422)
                launch_bytes = read_regular_file_nofollow(launch_path, self.root)
                proof = next((item.get('sha256') for item in manifest.get('files', [])
                              if isinstance(item, dict) and item.get('path') == 'launch_options.json'), None)
                if not proof or hashlib.sha256(launch_bytes).hexdigest() != proof:
                    raise VastError('Cloud launch settings no longer match the saved job', 409)
                launch = json.loads(launch_bytes)
                if not isinstance(launch, dict):
                    raise VastError('Invalid cloud launch settings', 422)
                seed = launch.get('source')
                if seed and seed != '__self__' and not Path(seed).is_absolute():
                    seed_path = (folder / seed).resolve()
                    if not seed_path.is_relative_to(folder.resolve()):
                        raise VastError('Invalid cloud seed path', 422)
                    launch['source'] = str(seed_path)
                options.update(launch)
            options['convergence_config'] = validate_config(
                state.get('convergence_config') or intent.get('convergence_config'), runtime=runtime)
            return {'name': state['config_name'], 'config': config,
                    'validation_plan': manifest.get('validation_plan'),
                    'legacy_snapshot': filename != 'editor.json'}

    def control(self, identifier: str, action: str) -> dict:
        """Request stop or cleanup without directly signalling unrelated processes."""
        if action not in ("stop", "cleanup"):
            raise VastError("Invalid job action", 422)
        directory = self.directory(identifier)
        with advisory_file_lock(directory / ".control-lock"):
            current = self.read(identifier, "control.json")
            current[action] = True
            write_json(directory / "control.json", current)
        state = self.read(identifier)
        if state.get("rental_state") == "none" and not state.get("lease_id"):
            self.update(identifier, status="cancelled")
        return self.read(identifier)

    def reset_unstarted_for_replacement(self, identifier: str, lease_id: str) -> dict:
        """Release an unstarted immutable snapshot after its old lease is gone."""
        identifier = job_id(identifier)
        lease_id = job_id(lease_id)
        directory = self.directory(identifier)
        with advisory_file_lock(directory / ".state-lock"):
            state = self.read(identifier)
            if state.get('lease_id') != lease_id:
                raise VastError('Replacement lease no longer owns this job', 409)
            if (state.get('started_at') or state.get('gpu_candidates') or state.get('final_collected') or state.get('result_path') or
                    int(state.get('exact_completed') or 0) > 0 or int(state.get('downloaded_bytes') or 0) > 0):
                raise VastError('Optimizer results already exist; requeue this job explicitly', 409)
            for key in list(state):
                if key.startswith(('stop_', 'collection_', 'next_stop_')):
                    state.pop(key)
            for key in (
                'lease_id', 'dispatch_at', 'setup_started_at', 'worker_ready', 'hardware',
                'uploaded', 'upload_progress', 'upload_attempts', 'upload_recovery_since',
                'upload_retry_at', 'upload_use_relay', 'upload_retry_failures', 'upload_retry_bytes', 'started_at',
                'stop_reason', 'completion_reason', 'throughput', 'runtime_metrics', 'gpu_summary',
                'exact_queue', 'convergence', 'gpu_tuning', 'finished_at', 'elapsed_seconds', 'exit_code',
                'stop_results_published', 'stop_snapshot_collected', 'collection_incomplete',
                'final_collection_at', 'stop_requested_at', 'stop_deadline',
            ):
                state.pop(key, None)
            state.update(status='ready', rental_state='none', exact_completed=0,
                         gpu_candidates=0, error=None, generation=int(state.get('generation', 0)) + 1,
                         updated_at=time.time())
            write_json(directory / 'state.json', state)
        with advisory_file_lock(directory / '.control-lock'):
            write_json(directory / 'control.json', {'stop': False, 'cleanup': False})
        _log(SERVICE, f"{identifier}: released for replacement GPU after verified rental cleanup", level='INFO')
        return state

    def recover_interrupted_preparation(self, identifier: str) -> dict:
        """Expose retry when the process owning an unfinished snapshot has exited."""
        with advisory_file_lock(self.directory(identifier) / ".state-lock"):
            state = self.read(identifier)
            owner = state.get("preparation_owner")
            if state.get("status") != "preparing" or not isinstance(owner, dict):
                return state
            try:
                process = psutil.Process(owner["pid"])
                if process.create_time() == owner["created_at"] and process.is_running():
                    return state
            except psutil.NoSuchProcess:
                pass
            except (psutil.AccessDenied, KeyError, TypeError, ValueError):
                return state
            _log(SERVICE, "Input preparation interrupted; job can be requeued", level="WARNING")
            return self.update(identifier, status="failed",
                               error="Input preparation interrupted by process shutdown. Requeue to prepare again.")

    def create_preparation(self, name: str, iterations: int, workers: int, use_adg: bool,
                           *, requeue_from: str | None = None, operation_id: str | None = None, runtime: str = "pb8", loop_identity: dict | None = None) -> dict:
        """Persist a pending input snapshot before its slower file work starts."""
        from backend.vast.vast_worker_profiles import worker_profile
        worker_profile(runtime)
        ensure_private_directory(self.root)
        ensure_private_directory(self.root / "jobs")
        identifier = (uuid.uuid5(uuid.NAMESPACE_URL, 'pbgui-vast-input:' + job_id(operation_id)).hex
                      if operation_id is not None else uuid.uuid4().hex)
        state = {"id": identifier, "config_name": config_name(name), "status": "preparing", **({"runtime":"pb9"} if runtime=="pb9" else {}), "rental_state": "none",
                 "iterations": iterations, "workers": workers, "use_adg": use_adg, "auto_cpu_workers": True, "created_at": time.time(), "generation": 0,
                 "preparation_owner": {"pid": os.getpid(), "created_at": psutil.Process().create_time()},
                 "exact_completed": 0, "gpu_candidates": 0, "error": None,
                 "input_progress": {"stage": "selecting", "files_completed": 0, "files_total": 0,
                                    "bytes_completed": 0, "bytes_total": 0}}
        if loop_identity is not None:
            from backend.loops.loop_runtime import queue_identity
            state.update(queue_identity(loop_identity, 'v9' if runtime == 'pb9' else 'v8'))
            state['loop_operation'] = operation_id
        if requeue_from is not None:
            state['requeue_from'] = job_id(requeue_from)
        if operation_id is not None:
            state['operation_id'] = operation_id
            # Loop ownership authorizes its own queue. The operation ID only
            # makes preparation idempotent; it is not a single-job approval.
            if loop_identity is None:
                state['rental_authorization_id'] = operation_id
            with advisory_file_lock(self.root / '.lock'):
                if (self.root / 'jobs' / identifier).exists():
                    existing = self.read(identifier)
                    if any(existing.get(key) != state.get(key) for key in
                           ('operation_id', 'config_name', 'iterations', 'workers', 'use_adg', 'requeue_from', 'runtime', 'loop_id', 'loop_owner', 'loop_runtime')):
                        raise VastError('Cloud preparation belongs to another operation', 409)
                    return existing
                self.publish(state)
            return state
        self.publish(state)
        return state

    def prepare(self, name: str, source: dict, source_sha256: str, market_root: Path,
                mapping_root: Path, results_root: Path, iterations: int, workers: int, use_adg: bool,
                *, requeue_from: str | None = None, identifier: str | None = None) -> dict:
        """Freeze a config/data bundle locally before requesting any paid resource."""
        from backend.pb8.pb8_config import save_prepared_pb8_config
        from setup.vast_gpu_benchmark.prepare import select_shards
        from backend.optimize.sweep_cycles import build_sweep_plan
        from backend.vast.vast_history import integrity_requirements, freeze_relative_dates
        from backend.vast.vast_scenarios import scenario_plan
        from backend.vast.vast_inception import required_markets, ensure_local_inception
        from backend.vast.vast_market_cache import prepare_local_markets as _load_local_markets
        from backend.vast.vast_ohlcv_integrity import validate_export, signature, seal_manifest

        from backend.optimize.optimize_convergence import validate_config as validate_convergence_config
        gui = source.get('pbgui') or {}
        runtime = (gui.get('optimize_runtime') or {}) if isinstance(gui, dict) else None
        if not isinstance(runtime, dict):
            raise VastError('Invalid per-job runtime settings', 422)
        job_convergence = runtime.get('convergence_config')
        if job_convergence is not None:
            try:
                job_convergence = validate_convergence_config(job_convergence)
            except ValueError as exc:
                raise VastError('Invalid per-job convergence settings', 422) from exc
        from backend.vast.vast_worker_profiles import config_runtime, worker_profile
        native = config_runtime(source) == 'pb9'
        if identifier is not None and self.read(job_id(identifier)).get('runtime','pb8')!=('pb9' if native else 'pb8'):
            raise VastError('Prepared job runtime does not match its source config',422)
        profile = worker_profile('pb9' if native else 'pb8')
        warmup_minutes = None
        native_artifacts = {}
        if native:
            from backend.vast.vast_pb9 import prepare as prepare_native, save as save_native
            config,profile,export_config,warmup_minutes = prepare_native(source,iterations,workers,use_adg)
            from backend.vast.vast_pb9 import launch_bundle
            native_artifacts = launch_bundle(source)
        else:
            config = native_job_config(source, iterations, workers, use_adg)
            export_config = config
        try:
            shards = select_shards(export_config, market_root, mapping_root, **({'warmup_minutes':warmup_minutes} if native else {}))
        except (ValueError, OSError) as exc:
            raise VastError("Market data export failed: " + str(exc), 422) from None
        total_bytes = sum(p.stat().st_size for p, _ in shards)
        if total_bytes > 10 * 1024**3:
            raise VastError("This cloud profile supports input bundles up to 10 GB", 422)
        if identifier is None:
            identifier = self.create_preparation(name,iterations,workers,use_adg,requeue_from=requeue_from,**({'runtime':'pb9'} if native else {}))['id']
        else:
            identifier = job_id(identifier)
            if self.read(identifier).get('status') != 'preparing':
                raise VastError('Cloud job is no longer awaiting input preparation', 409)
        config["backtest"]["ohlcv_source_dir"] = "/work/pbgui/jobs/" + identifier + "/input/ohlcv"
        directory = self.directory(identifier)
        self.update(identifier, **({"runtime":"pb9"} if native else {}), exchanges=sorted({relative.parts[0] for _, relative in shards}), input_progress={
            "stage": "copying", "files_completed": 0, "files_total": len(shards),
            "bytes_completed": 0, "bytes_total": total_bytes,
        })
        try:
            freeze_relative_dates(config)
            try:
                requirements = integrity_requirements(export_config, scenario_plan(export_config)[0], **({'warmup_minutes':warmup_minutes} if native else {}))
            except ValueError as exc:
                raise VastError('OHLCV integrity requirements cannot be checked: ' + str(exc), 422) from exc
            market_manifest = {'files': [{'path': str(Path('ohlcv') / relative)} for _, relative in shards]}
            markets = required_markets(market_manifest, mapping_root)
            snapshots = _load_local_markets(sorted(markets))
            for exchange, coins in markets.items():
                for coin, symbol in coins.items():
                    if symbol not in snapshots[exchange]['markets']:
                        raise VastError(f'Local market metadata is missing {exchange}/{coin}; wait for the Market Data update', 422)
            inception = ensure_local_inception(markets, **({'runtime': 'pb9'} if native else {}))
            checked = validate_export(shards, requirements, markets, inception, market_root / 'checksums.sqlite',
                                      **({'runtime': 'pb9'} if native else {}))
            folder = ensure_private_directory(directory / "input")
            # Local editor provenance is excluded from the uploaded worker archive.
            write_json(directory / 'editor.json', {'config': source})
            if native:
                save_native(config,folder/'optimize.json')
            else:
                save_prepared_pb8_config(config, folder / "optimize.json")
            from backend.optimize.scenario_windows import build_validation_plan
            sweep = build_sweep_plan(source)
            validation_plan = build_validation_plan(source)
            manifest = {"schema_version": 1, "pb8_revision": profile.revision, "runtime": profile.runtime, "config_sha256": digest(folder / "optimize.json"),
                        "source_config_sha256": source_sha256, "sweep_plan": sweep, "validation_plan": validation_plan,
                        "ohlcv_requirements": requirements,
                        "metadata_snapshot": {'markets': snapshots, 'inception': inception}, "files": []}
            for relative, content in native_artifacts.items():
                destination = folder / relative
                ensure_private_directory(destination.parent)
                atomic_write_private_bytes(destination, content)
                manifest['files'].append({'path': relative, 'bytes': len(content), 'sha256': digest(destination)})
            copied_bytes = 0
            last_progress_update = time.monotonic()
            for index, (original, relative) in enumerate(shards, start=1):
                destination = folder / "ohlcv" / relative
                ensure_private_directory(destination.parent)
                before = original.stat()
                if list(signature(original)) != checked[str(relative)]['signature']:
                    raise VastError('Market data changed after integrity validation; prepare the job again', 409)
                with original.open("rb") as src, destination.open("xb") as dest:
                    shutil.copyfileobj(src, dest, 1024 * 1024)
                destination.chmod(0o600)
                after = original.stat()
                copied_sha256 = digest(destination)
                if (list(signature(original)) != checked[str(relative)]['signature']
                        or copied_sha256 != checked[str(relative)]['sha256']):
                    raise VastError("Market data changed during preparation; prepare the job again", 409)
                manifest["files"].append({"path": str(Path("ohlcv") / relative), "bytes": after.st_size, "sha256": copied_sha256})
                copied_bytes += after.st_size
                if index == len(shards) or time.monotonic() - last_progress_update >= 0.25:
                    self.update(identifier, input_progress={
                        "stage": "copying", "files_completed": index, "files_total": len(shards),
                        "bytes_completed": copied_bytes, "bytes_total": total_bytes,
                    })
                    last_progress_update = time.monotonic()
            manifest['ohlcv_integrity'] = seal_manifest(manifest)
            write_json(folder / "manifest.json", manifest)
            def compression_progress(value: dict) -> None:
                """Persist bounded archive progress for automatic Queue polling."""
                self.update(identifier, input_progress=value)

            _write_input_archive(folder, [relative for _, relative in shards],
                                 directory / 'input.tar.gz', compression_progress,
                                 **({'extra_files': [Path(name) for name in native_artifacts]} if native else {}))
            (directory / "input.tar.gz").chmod(0o600)
            write_json(directory / "intent.json", {"id": identifier, "image": profile.image, "pb8_revision": profile.revision, "runtime": profile.runtime,
                       "results_root": str(results_root.resolve()), "bundle_sha256": digest(directory / "input.tar.gz"),
                       "bundle_bytes": (directory / "input.tar.gz").stat().st_size,
                       "manifest_sha256": digest(folder / 'manifest.json'), "source_config_sha256": source_sha256,
                       "editor_sha256": digest(directory / 'editor.json'),
                       "convergence_config": job_convergence})
            estimate = {}
            if native:
                from backend.vast.vast_pb9 import _adapter
                estimate['estimated_coin_candles'] = _adapter().estimate_snapshot(folder / 'optimize.json', self.root)
            return self.update(identifier, status="ready", input_bytes=(directory / "input.tar.gz").stat().st_size,
                               **estimate,
                               use_adg=use_adg, sweep_enabled=sweep is not None, input_progress={
                                   "stage": "complete", "files_completed": len(shards), "files_total": len(shards),
                                   "bytes_completed": total_bytes, "bytes_total": total_bytes,
                               })
        except Exception as exc:
            self.update(identifier, status="failed", error=str(exc) if isinstance(exc, VastError) else "Input preparation failed; no instance rented")
            _log(SERVICE, 'Cloud input preparation failed: ' + type(exc).__name__, level='ERROR')
            raise

    def clone_prepared(self, source_id: str, name: str, source_sha256: str, results_root: Path,
                       iterations: int, workers: int, use_adg: bool) -> dict | None:
        """Reference an unchanged failed snapshot without walking its market-data files."""
        from backend.pb8.pb8_config import load_pb8_config

        source_id = job_id(source_id)
        source = self.read(source_id)
        from backend.vast.vast_worker_profiles import worker_profile
        profile=worker_profile(source.get('runtime','pb8')).require_published()
        if profile.runtime=='pb9':
            from backend.vast.vast_pb9 import _adapter
            load_pb8_config=_adapter().load
        try:
            intent = self.read(source_id, "intent.json")
        except VastError:
            return None
        source_directory = self.directory(source_id)
        archive = source_directory / "input.tar.gz"
        optimize_path = source_directory / "input/optimize.json"
        manifest_path = source_directory / "input/manifest.json"
        if (source.get("status") not in {"failed", "cancelled"}
                or (source.get("input_progress") or {}).get("stage") != "complete"
                or intent.get("image") != profile.image or intent.get("pb8_revision") != profile.revision
                or intent.get("source_config_sha256") != source_sha256
                or source.get("iterations") != iterations or bool(source.get("use_adg")) != bool(use_adg)
                or any(not path.is_file() or path.is_symlink() for path in (archive, optimize_path, manifest_path))):
            return None
        try:
            from backend.vast.vast_ohlcv_integrity import require_manifest_proof
            require_manifest_proof(self, source_id)
            prepared = load_pb8_config(optimize_path)
            if not isinstance(prepared, dict) or prepared.get('backtest', {}).get('offline') is not True:
                # Rebuild legacy online archives through native_job_config;
                # never relabel/reuse their immutable worker input.
                return None
            optimize = prepared.get("optimize") if isinstance(prepared, dict) else None
            if not isinstance(optimize, dict) or optimize.get("iters") != iterations or optimize.get("n_cpus") != workers:
                return None
            expected_bytes = int(intent["bundle_bytes"])
            expected_digest = str(intent["bundle_sha256"])
            if expected_bytes <= 0 or not re.fullmatch(r"[0-9a-f]{64}", expected_digest):
                return None
        except (OSError, ValueError, TypeError, KeyError, VastError):
            return None

        identifier = self.create_preparation(name,iterations,workers,use_adg,requeue_from=source_id,**({'runtime':'pb9'} if profile.runtime=='pb9' else {}))["id"]
        target_directory = self.directory(identifier)
        try:
            input_directory = ensure_private_directory(target_directory / "input")
            manifest = self.read(source_id, "input/manifest.json")
            atomic_write_private_bytes(input_directory / "optimize.json", read_regular_file_nofollow(optimize_path, self.root))
            write_json(input_directory / "manifest.json", manifest)

            files = manifest.get("files")
            if not isinstance(files, list):
                raise VastError("Prepared cloud input manifest is invalid", 422)
            source_stat = archive.stat(follow_symlinks=False)
            if not stat.S_ISREG(source_stat.st_mode) or source_stat.st_size != expected_bytes:
                raise VastError("Prepared cloud input snapshot changed; rebuilding is required", 409)
            os.link(archive, target_directory / "input.tar.gz")
            (target_directory / "input.tar.gz").chmod(0o600)
            write_json(target_directory / "intent.json", {
                "id": identifier, "image":profile.image,"pb8_revision":profile.revision,**({"runtime":"pb9"} if profile.runtime=="pb9" else {}),
                "results_root": str(results_root.resolve()), "bundle_sha256": expected_digest,
                "bundle_bytes": expected_bytes, "source_config_sha256": source_sha256,
                "manifest_sha256": digest(input_directory / 'manifest.json'),
            })
            progress = source.get("input_progress") or {}
            return self.update(
                identifier, status="ready", input_bytes=expected_bytes, use_adg=use_adg,
                **({'estimated_coin_candles': source.get('estimated_coin_candles')} if profile.runtime == 'pb9' else {}),
                snapshot_source_id=source.get("snapshot_source_id") or source_id,
                exchanges=list(source.get("exchanges") or []), sweep_enabled=bool(source.get("sweep_enabled")),
                input_progress={
                    "stage": "complete", "files_completed": int(progress.get("files_total", 0)),
                    "files_total": int(progress.get("files_total", 0)),
                    "bytes_completed": int(progress.get("bytes_total", 0)),
                    "bytes_total": int(progress.get("bytes_total", 0)),
                },
            )
        except Exception:
            self.update(identifier, status="failed", error="Prepared input snapshot reuse failed; requeue to rebuild")
            raise

    def create_calibration(self, source_id: str, plan: dict) -> dict:
        """Create a disk-efficient immutable calibration copy of one prepared input."""
        source_id = job_id(source_id)
        source = self.read(source_id)
        from backend.vast.vast_worker_profiles import worker_profile
        profile=worker_profile(source.get('runtime','pb8')).require_published()
        if profile.runtime == 'pb9':
            from backend.vast.vast_calibration import calibration_worker_available, NATIVE_CALIBRATION_UNAVAILABLE
            if not calibration_worker_available(profile.image):
                raise VastError(NATIVE_CALIBRATION_UNAVAILABLE, 409)
            if isinstance(plan, dict) and plan.get('protocol') == 7 and not calibration_worker_available(profile.image, protocol=7):
                raise VastError('Wide PB9 calibration requires a verified protocol-7 worker; no GPU was rented', 409)
        if (source.get('kind') in {'worker', 'calibration'} or source.get('status') != 'ready'
                or source.get('lease_id') or source.get('deleted_at')):
            raise VastError('Choose an inactive prepared PB8 queue item for calibration', 409)
        if not isinstance(plan, dict):
            raise VastError('Invalid GPU calibration plan', 422)
        from backend.vast.vast_calibration import configurable_calibration_plan
        try:
            if profile.runtime == 'pb9':
                from backend.vast.vast_calibration import calibration_plan_for_runtime
                expected = calibration_plan_for_runtime(plan, 'pb9')
            else:
                expected = configurable_calibration_plan(
                    plan.get('populations', [None])[0], plan.get('population_step'),
                    plan.get('max_population'), plan.get('min_scale_gain'),
                    plan.get('sample_seconds'), plan.get('case_timeout_seconds'), protocol=4)
        except (AttributeError, IndexError, TypeError, ValueError) as exc:
            raise VastError('Invalid GPU calibration plan', 422) from exc
        if plan != expected:
            raise VastError('Invalid GPU calibration plan', 422)
        source_directory = self.directory(source_id)
        source_input = self.prepared_input_directory(source_id)
        from backend.vast.vast_queue import preflight_gpu_snapshots
        preflight_gpu_snapshots(self, [source], reject=True)
        source_archive = source_directory / 'input.tar.gz'
        source_intent = self.read(source_id, 'intent.json')
        manifest = self.read(source_id, 'input/manifest.json')
        if (source_intent.get('image') != profile.image
                or source_intent.get('pb8_revision') != profile.revision
                or any(not path.is_file() or path.is_symlink()
                       for path in (source_archive, source_input / 'optimize.json', source_input / 'manifest.json'))
                or digest(source_archive) != source_intent.get('bundle_sha256')):
            raise VastError('Prepared PB8 input is no longer reusable; prepare it again', 409)
        calibration_name = ('GPU calibration · ' + config_name(source.get('config_name', 'PB8')))[:160]
        identifier = self.create_preparation(
            calibration_name,
            source['iterations'], source['workers'], bool(source.get('use_adg')),
            **({'runtime':'pb9'} if profile.runtime=='pb9' else {}),
        )['id']
        target_directory = self.directory(identifier)
        try:
            target_input = ensure_private_directory(target_directory / 'input')
            files = manifest.get('files')
            if not isinstance(files, list):
                raise VastError('Prepared cloud input manifest is invalid', 422)
            relative_paths = [Path('optimize.json'), Path('manifest.json')]
            for entry in files:
                relative = Path(str(entry.get('path') or '')) if isinstance(entry, dict) else Path()
                if (relative.is_absolute() or not relative.parts or '..' in relative.parts
                        or '\\' in str(relative) or any(ord(char) < 32 for char in str(relative))):
                    raise VastError('Prepared cloud input manifest is invalid', 422)
                relative_paths.append(relative)
            for relative in relative_paths:
                source_path = source_input / relative
                target_path = target_input / relative
                source_path.resolve(strict=True).relative_to(source_input.resolve(strict=True))
                if source_path.is_symlink() or not source_path.is_file():
                    raise VastError('Prepared cloud input changed; prepare it again', 409)
                ensure_private_directory(target_path.parent)
                os.link(source_path, target_path)
                target_path.chmod(0o600)
            os.link(source_archive, target_directory / 'input.tar.gz')
            (target_directory / 'input.tar.gz').chmod(0o600)
            write_json(target_directory / 'intent.json', {
                'id': identifier, 'image':profile.image,'pb8_revision':profile.revision,**({'runtime':'pb9'} if profile.runtime=='pb9' else {}),
                'results_root': source_intent.get('results_root'),
                'bundle_sha256': source_intent['bundle_sha256'],
                'bundle_bytes': source_intent['bundle_bytes'],
                'manifest_sha256': digest(target_input / 'manifest.json'),
                'source_config_sha256': source_intent.get('source_config_sha256'),
            })
            progress = source.get('input_progress') or {}
            return self.update(
                identifier, kind='calibration', status='ready', calibration_plan=copy.deepcopy(plan),
                calibration_source_id=source_id, snapshot_source_id=source.get('snapshot_source_id') or source_id,
                input_bytes=source_intent['bundle_bytes'], use_adg=bool(source.get('use_adg')),
                **({'estimated_coin_candles': source.get('estimated_coin_candles')} if profile.runtime == 'pb9' else {}),
                exchanges=list(source.get('exchanges') or []), sweep_enabled=bool(source.get('sweep_enabled')),
                input_progress={
                    'stage': 'complete', 'files_completed': int(progress.get('files_total', 0)),
                    'files_total': int(progress.get('files_total', 0)),
                    'bytes_completed': int(progress.get('bytes_total', 0)),
                    'bytes_total': int(progress.get('bytes_total', 0)),
                },
            )
        except Exception:
            self.update(identifier, status='failed', error='Calibration snapshot creation failed; no instance rented')
            raise

    def start(self, identifier: str, offer: dict, hours: float, budget: float) -> dict:
        """Persist authorization before starting independently supervised processes."""
        if not services_available():
            raise VastError("A working user systemd service manager and OpenSSH are required", 409)
        if number(hours) is None or hours < .25 or number(budget) is None or not .1 <= budget <= 100:
            raise VastError("Choose at least 0.25 hours and a budget of $0.10–$100", 422)
        positive_id(offer.get("id"))
        rate = number(offer.get("price_hour_usd"))
        if rate is None or rate <= 0 or not supports_cuda_worker(offer):
            raise VastError("This worker image needs a known price, CUDA 13 and compute capability 7.5 or higher", 422)
        if offer.get("disk_gb", 0) < 40:
            raise VastError("This image requires at least 40 GB disk", 422)
        directory = self.directory(identifier)
        with advisory_file_lock(self.root / ".lock"):
            state = self.read(identifier)
            if state.get('runtime') == 'pb9' and state.get('kind') == 'calibration':
                from backend.vast.vast_calibration import (calibration_worker_available, NATIVE_CALIBRATION_UNAVAILABLE,
                                              configurable_calibration_plan)
                from backend.vast.vast_worker_profiles import worker_profile
                native_profile = worker_profile('pb9')
                requested_protocol = (state.get('calibration_plan') or {}).get('protocol')
                if requested_protocol not in (6, 7) or not calibration_worker_available(native_profile.image, protocol=requested_protocol):
                    raise VastError(NATIVE_CALIBRATION_UNAVAILABLE, 409)
                intent = self.read(identifier, 'intent.json')
                if (intent.get('image') != native_profile.image
                        or intent.get('pb8_revision') != native_profile.revision
                        or (state.get('calibration_plan') or {}).get('protocol') not in (6, 7)):
                    raise VastError(NATIVE_CALIBRATION_UNAVAILABLE, 409)
                plan = state['calibration_plan']
                try:
                    from backend.vast.vast_native_pipeline import validate_plan
                    expected = validate_plan(plan)
                    if expected != plan:
                        raise ValueError('Noncanonical native calibration plan')
                except (AttributeError, IndexError, TypeError, ValueError) as exc:
                    raise VastError('Invalid native calibration plan; no GPU rented', 422) from exc
            if state["rental_state"] != "none":
                return state  # Start retries never create another rental.
            intent = self.read(identifier, "intent.json")
            if intent.get('accepted_at') is not None:
                # Recover the same accepted contract identity and absolute limits;
                # never select a fresh offer or restart its paid time allowance.
                accepted_offer = intent['offer']
                self.update(identifier, status='provisioning', rental_state='creation_pending',
                            deadline=intent['deadline'], budget_usd=intent['budget_usd'],
                            price_hour_usd=accepted_offer['price_hour_usd'], offer_id=accepted_offer['id'],
                            gpu_name=accepted_offer.get('gpu_name'), started_at=intent['accepted_at'],
                            allocated_cpus=min(64, int(accepted_offer['cpu_cores'])))
                self.launch_service(identifier, 'guard')
                self.launch_service(identifier, 'run')
                return self.read(identifier)
            if (number(offer.get("cpu_cores")) or 0) < state["workers"]:
                raise VastError("Offer CPU allocation is below the requested worker count", 422)
            if state["status"] != "ready" or self.read(identifier, "control.json")["stop"]:
                raise VastError("Prepare a fresh job before starting", 409)
            if state.get('kind') != 'worker':
                from backend.vast.vast_ohlcv_integrity import require_manifest_proof
                require_manifest_proof(self, identifier)
            from backend.vast.vast_pool import rental_reservations, rental_limit, RentalCapacityUnavailable
            active = [row for row in rental_reservations(self) if row['id'] != identifier]
            scope = intent.get('job_authorization')
            if scope and 'rental_defaults' in scope:
                from backend.vast.vast_queue import validated_job_authorization
                validated_job_authorization(scope)
                maximum = number(scope['settings'].get('max_price'))
                if (not maximum or rate > maximum or hours != scope['hours'] or budget != scope['budget']):
                    raise VastError('Offer or rental limits differ from single-job approval', 409)
            if scope and any((row.get('job_handover') or {}).get('id') == scope.get('id')
                             and (row.get('job_handover') or {}).get('status') in {'reserved', 'renewing', 'committed'}
                             for row in active):
                raise RentalCapacityUnavailable('This approved optimizer already has a same-GPU handover reservation', 409)
            from backend.vast.vast_queue import CloudQueue
            from backend.vast.vast_pool import MAX_RENTALS, pool_limit
            queue_state = CloudQueue(self).read()
            intent = self.read(identifier, "intent.json")
            replacement_limits = None
            if intent.get('gpu_replacement'):
                from backend.loops.pb8_loop_store import LoopStore
                from backend.loops.pb8_loop_gpu_replacement import validate_rental_authorization
                from backend.loops.loop_runtime import store_for_job
                loop = store_for_job(PROJECT, state).read(state['loop_owner'], state['loop_id'])
                _, replacement_limits = validate_rental_authorization(CloudQueue(self), loop, intent['gpu_replacement'], offer=offer)
            limit = (MAX_RENTALS if state.get('kind') == 'worker' and state.get('awaiting_queue_start')
                     else pool_limit(queue_state) if queue_state.get('pool_enabled') and state.get('kind') == 'worker'
                     else 1)
            if replacement_limits is not None:
                limit = min(MAX_RENTALS, replacement_limits['max_rentals'])
            if state.get('kind') == 'worker':
                limit = (rental_limit(queue_state, intent['job_authorization'])
                         if intent.get('job_authorization') else min(limit, rental_limit(queue_state)))
            if len(active) >= limit:
                raise RentalCapacityUnavailable("Waiting for a free GPU rental slot and verified cleanup", 409)
            from backend.vast.vast_image import require_public_image
            image = intent.get("image")
            authorized_revision = SUPPORTED_RENTAL_IMAGE_REVISIONS.get(image) if isinstance(image, str) else None
            if not authorized_revision or intent.get("pb8_revision") != authorized_revision:
                raise VastError("Invalid cloud rental image/revision", 422)
            from backend.vast.vast_worker_capabilities import supports
            if hours > 24 and not supports(image, 'multi_day'):
                raise VastError('Multi-day rentals require a verified multi-day worker image; the active image still supports at most 24 hours', 422)
            require_public_image(intent["image"])
            secrets = VastCredentialStore(self.root).secrets()
            if (intent.get('job_authorization') is not None
                    and intent['job_authorization'].get('credential_generation') != secrets['generation']):
                raise VastError('Vast credentials changed after single-job approval; review the account again', 409)
            if (queue_state.get('pool_enabled') and state.get('kind') == 'worker'
                    and not intent.get('job_authorization')
                    and (queue_state.get('pool_authorization') or {}).get('credential_generation') != secrets['generation']):
                raise VastError('Vast credentials changed; start the GPU pool again to authorize this account', 422)
            account = VastClient(secrets["api_key"]).account()
            committed = sum(row.get('budget_usd', 0) for row in active)
            if account["balance_usd"] is None or account["balance_usd"] < budget + committed:
                raise VastError("The account needs at least the selected job budget in rental credit", 409)
            inbound = number(offer.get("download_gb_usd"))
            outbound = number(offer.get("upload_gb_usd"))
            if inbound is None or outbound is None:
                raise VastError("Choose an offer with known transfer prices", 422)
            reserve = max(.05, 2 * intent["bundle_bytes"] / 1e9 * inbound + 3 * outbound * max(1, int(intent.get("job_count", 1))))
            duration = min(hours * 3600, (budget - reserve) / rate * 3600)
            if number(duration) is None or duration < 900:
                raise VastError("Budget must cover at least 15 minutes plus transfer reserve", 422)
            now = time.time()
            intent.update(offer=offer, budget_usd=budget, multi_day_guard=supports(image, 'multi_day'),
                          transfer_reserve_usd=max(reserve, budget - duration / 3600 * rate),
                          deadline=now + duration, accepted_at=now, label="pbgui-vast-" + identifier,
                          credential_generation=secrets["generation"])
            if scope:
                child = self.read(job_id(scope['job_id']))
                if child.get('offline_parent'):
                    from backend.vast.vast_offline import check_successor
                    limit = check_successor(CloudQueue(self), child, scope)
                    if hours != scope['hours'] or budget != scope['budget']:
                        raise VastError('Offline restart rental limits changed', 409)
                    intent['deadline'] = min(intent['deadline'], limit)
            if intent.get('gpu_replacement'):
                intent['deadline'] = min(intent['deadline'], intent['gpu_replacement']['deadline'])
                if intent['deadline'] - now < 900:
                    raise VastError('Remaining replacement time is below the minimum rental duration', 409)
            with ExitStack() as acceptance_locks:
                scope = intent.get('job_authorization')
                if scope is not None:
                    child_id = job_id(scope.get('job_id'))
                    child_directory = self.directory(child_id)
                    acceptance_locks.enter_context(advisory_file_lock(child_directory / '.control-lock'))
                    acceptance_locks.enter_context(advisory_file_lock(child_directory / '.state-lock'))
                    child = self.read(child_id)
                    child_control = self.read(child_id, 'control.json')
                    if (child_control.get('stop') or child_control.get('cleanup')
                            or child.get('status') != 'ready' or child.get('lease_id')
                            or child.get('rental_authorization_id') != scope.get('id')):
                        raise VastError('The approved optimizer changed or was stopped before rental', 409)
                write_json(directory / "intent.json", intent)
                self.update(identifier, status="provisioning", rental_state="creation_pending", deadline=intent["deadline"],
                            budget_usd=budget, price_hour_usd=rate, offer_id=offer["id"], gpu_name=offer.get("gpu_name"),
                            started_at=now, allocated_cpus=min(64, int(offer["cpu_cores"])))
            try:
                self.launch_service(identifier, "run")
                self.launch_service(identifier, "guard")
            except VastError:
                self.control(identifier, "cleanup")
                self.update(identifier, error="Service startup failed; use Retry cleanup to reconcile")
                raise
        return self.read(identifier)

    def launch_service(self, identifier: str, mode: str) -> None:
        """Create one restartable local supervisor; no secrets in argv or output."""
        job_id(identifier)
        if mode not in ("run", "guard"):
            raise VastError("Invalid supervisor mode", 422)
        log_root = ensure_private_directory(PROJECT / "data/logs/vast")
        unit = f"pbgui-vast-{identifier}-{mode}"
        command = ["systemd-run", "--user", "--collect", "--unit", unit,
                   "--property=Restart=on-failure", "--property=RestartSec=10", "--property=UMask=0077",
                   "--property=StandardOutput=append:" + str(log_root / (identifier + "-" + mode + ".log")),
                   "--property=StandardError=inherit", "--working-directory=" + str(PROJECT),
                   sys.executable, str(PROJECT / "backend/vast/vast_job_runner.py"), mode, identifier]
        try:
            active = subprocess.run(["systemctl", "--user", "is-active", "--quiet", unit],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            if active.returncode == 0:
                return
            result = subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        except (OSError, subprocess.TimeoutExpired):
            raise VastError("Local cloud supervisor could not be started", 503) from None
        if result.returncode:
            raise VastError("Local cloud supervisor could not be started", 503)
