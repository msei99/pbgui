"""Shared installer orchestration for browser and CLI frontends."""

from __future__ import annotations

from dataclasses import dataclass, field
import configparser
import getpass
import io
import ipaddress
import json
import os
import platform
import re
from pathlib import Path, PurePosixPath
import secrets
import shlex
import shutil
import subprocess
import tempfile
import time
from typing import Callable
from urllib.request import urlopen

from backend.pb7.pb7_guard import (
    PB7_PINNED_COMMIT,
    fetch_passivbot_ref,
    stop_passivbot_processes,
    verify_passivbot_major,
)
from backend.core.master_update_lock import (
    acquire_master_update_lock,
    acquire_pb8_update_writer,
    release_pb8_update_writer,
    wait_for_master_update_barrier,
)
from backend.core.secure_files import atomic_write_private_text, ensure_private_directory
from backend.pb8.pb8_gpu_install import pb8_gpu_extras
from backend.core.passivbot_runtime import RUNTIME_PROFILES, release_commit
from backend.pb8 import pb8_wheels

from .ssh import SSHConnection

LogCallback = Callable[[str], None]
DEFAULT_RUNTIME_PROFILE = "pb9"
TOTP_QR_BEGIN = "__PBGUI_TOTP_QR_BEGIN__"
TOTP_QR_END = "__PBGUI_TOTP_QR_END__"
SAFE_INSTALL_PATH_RE = re.compile(r"^[A-Za-z0-9._~/-]+$")
SAFE_GIT_BRANCH_RE = re.compile(r"^[A-Za-z0-9._/-]+$")
LOCAL_APT_PACKAGES = [
    "rsync",
    "software-properties-common",
    "ca-certificates",
    "curl",
    "git",
    "python3",
    "python3-pip",
    "python3.12-venv",
    "gcc",
    "build-essential",
    "pkg-config",
]
LOCAL_PREREQUISITE_COMMANDS = {
    "rsync": "rsync",
    "git": "git",
    "curl": "curl",
    "gcc": "gcc/build-essential",
    "pkg-config": "pkg-config",
    "systemctl": "systemd user services",
}
LOCAL_SYSTEMD_UNITS = (
    "pbgui-vps-monitor.service",
    "pbgui-api.service",
    "pbgui-pbcluster.service",
    "pbgui-pbrun.service",
    "pbgui-pbdata.service",
    "pbgui-pbcoindata.service",
    "pbgui-monitor-agent.service",
    "pbgui-pbremote.service",
)
PBGUI_SERVICE_SCRIPTS = {
    "VPSMonitor.py",
    "PBApiServer.py",
    "PBCluster.py",
    "PBRun.py",
    "PBData.py",
    "PBCoinData.py",
    "monitor_agent.py",
}


def generate_pbgui_password() -> str:
    """Generate an individual password suitable for a fresh PBGui install."""
    return secrets.token_urlsafe(18)


class RemoteInstallError(RuntimeError):
    """Remote install failure with optional partial result artifacts."""

    def __init__(self, message: str, *, result: dict | None = None) -> None:
        super().__init__(message)
        self.result = result or {}


def default_target_user() -> str:
    """Return the local logged-in user to use as default remote PBGui user."""
    return (getpass.getuser() or os.environ.get("USER") or "pbgui").strip() or "pbgui"


def default_remote_install_dir(target_user: str) -> str:
    """Return the default remote install parent directory for a target user."""
    user = (target_user or default_target_user()).strip() or "pbgui"
    return f"/home/{user}/software"


def default_local_install_dir() -> str:
    """Return the default local install parent shown to users."""
    return _detected_local_install_dir() or "~/software"


def default_local_master_name() -> str:
    """Return the default local PBGui master name."""
    return (platform.node() or "pbgui-local").strip() or "pbgui-local"


def _current_installer_branch() -> str:
    """Return the source checkout branch when the installer is branch-based."""
    env_branch = str(os.environ.get("PBGUI_INSTALLER_BRANCH") or "").strip()
    if env_branch:
        return normalize_installer_branch(env_branch)
    root = _installer_root()
    if not (root / ".git").exists():
        return ""
    try:
        proc = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--abbrev-ref", "HEAD"],
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except Exception:
        return ""
    branch = str(proc.stdout or "").strip()
    if proc.returncode != 0 or not branch or branch == "HEAD":
        return ""
    try:
        return normalize_installer_branch(branch)
    except ValueError:
        return ""


def normalize_installer_branch(value: str | None) -> str:
    """Validate an optional git branch name for remote shell use."""
    branch = str(value or "").strip()
    if not branch:
        return ""
    if branch.startswith("-") or ".." in branch or not SAFE_GIT_BRANCH_RE.fullmatch(branch):
        raise ValueError("Installer branch contains invalid characters.")
    if any(part in {"", ".", ".."} for part in branch.split("/")):
        raise ValueError("Installer branch contains invalid path segments.")
    return branch


def _validate_safe_install_path_text(raw: str, label: str) -> None:
    """Reject install paths that would break generated shell/systemd files."""
    if any(ch in raw for ch in ("\x00", "\n", "\r")) or "{{" in raw or "}}" in raw:
        raise ValueError(f"{label} contains invalid characters.")
    if not SAFE_INSTALL_PATH_RE.fullmatch(raw):
        raise ValueError(f"{label} may only contain letters, numbers, '/', '.', '_', '-' and '~'.")
    if "." in raw.split("/") or ".." in raw.split("/"):
        raise ValueError(f"{label} cannot contain '.' or '..' path segments.")


def normalize_remote_install_dir(value: str, target_user: str) -> str:
    """Validate and normalize a remote POSIX install parent directory."""
    raw = str(value or "").strip() or default_remote_install_dir(target_user)
    _validate_safe_install_path_text(raw, "Install parent directory")
    path = PurePosixPath(raw)
    if not path.is_absolute():
        raise ValueError("Install parent directory must be an absolute path.")
    if ".." in path.parts:
        raise ValueError("Install parent directory cannot contain '..' path segments.")
    normalized = str(path)
    if normalized == "/":
        raise ValueError("Install parent directory cannot be '/'.")
    _validate_safe_install_path_text(normalized, "Install parent directory")
    return normalized


def normalize_local_install_dir(value: str) -> str:
    """Validate and normalize a local install parent directory."""
    raw = str(value or "").strip() or default_local_install_dir()
    _validate_safe_install_path_text(raw, "Install parent directory")
    raw_path = Path(raw)
    path = raw_path.expanduser()
    if not path.is_absolute():
        raise ValueError("Install parent directory must be an absolute path or start with '~'.")
    normalized = str(path)
    if normalized == "/":
        raise ValueError("Install parent directory cannot be '/'.")
    _validate_safe_install_path_text(normalized, "Install parent directory")
    return normalized


def _runtime_products(profile: str) -> tuple[str, ...]:
    """Validate an explicit install selection and retain stable generation order."""
    if profile not in RUNTIME_PROFILES:
        raise ValueError("Select a valid PB7/PB8/PB9 runtime profile.")
    return tuple(profile.split("_"))


def _validate_fresh_master_targets(install_dir: Path, profile: str) -> None:
    """Refuse a fresh install that would drop or bypass an existing runtime."""
    selected = _runtime_products(profile)
    cfg = configparser.ConfigParser(interpolation=None)
    path = install_dir / "pbgui" / "pbgui.ini"
    try:
        if path.is_symlink():
            raise OSError("Symlink configuration")
        if path.exists():
            with path.open(encoding="utf-8") as handle:
                cfg.read_file(handle)
    except (OSError, UnicodeError, configparser.Error):
        raise RuntimeError("Existing PBGui configuration cannot be read safely. Use master maintenance.") from None
    for product in ("pb7", "pb8", "pb9"):
        configured = any(cfg.get("main", f"{product}{suffix}", fallback="").strip() for suffix in ("dir", "venv"))
        targets = (install_dir / product, install_dir / f"venv_{product}")
        exists = configured or any(target.exists() or target.is_symlink() for target in targets)
        if exists and product == "pb9":
            raise RuntimeError("PB9 already exists. Use Install/Update PB9 for the guarded update path.")
        if exists and product not in selected:
            raise RuntimeError(f"{product.upper()} already exists but is not selected. Include it or use master maintenance.")
        if product in selected:
            expected = {"dir": install_dir / product, "venv": install_dir / f"venv_{product}" / "bin" / "python"}
            custom = any(value and Path(value).expanduser() != target
                         for suffix, target in expected.items()
                         if (value := cfg.get("main", f"{product}{suffix}", fallback="").strip()))
            if custom or any(target.is_symlink() for target in targets):
                raise RuntimeError(f"{product.upper()} uses custom install paths. Use master maintenance to preserve runtime ownership.")


@dataclass
class LocalMasterConfig:
    """Local master installation settings."""

    install_dir: str = field(default_factory=default_local_install_dir)
    local_sudo_password: str = ""
    master_name: str = field(default_factory=default_local_master_name)
    pbgui_password: str = field(default_factory=generate_pbgui_password)
    pbgui_bind_host: str = "127.0.0.1"
    pbgui_port: int = 8000
    start_services: bool = True
    runtime_profile: str = DEFAULT_RUNTIME_PROFILE

    @classmethod
    def from_mapping(cls, data: dict) -> "LocalMasterConfig":
        """Build local config from web/CLI input."""
        return cls(
            install_dir=str(data.get("install_dir") or default_local_install_dir()).strip(),
            runtime_profile=str(data.get("runtime_profile", DEFAULT_RUNTIME_PROFILE)).strip(),
            local_sudo_password=str(data.get("local_sudo_password") or ""),
            master_name=str(data.get("master_name") or data.get("hostname") or default_local_master_name()).strip(),
            pbgui_password=str(data.get("pbgui_password") or generate_pbgui_password()),
            pbgui_bind_host=str(data.get("pbgui_bind_host") or "127.0.0.1").strip(),
            pbgui_port=int(data.get("pbgui_port") or 8000),
            start_services=bool(data.get("start_services", True)),
        )

    def validate(self) -> None:
        """Validate local install settings."""
        _runtime_products(self.runtime_profile)
        self.install_dir = normalize_local_install_dir(self.install_dir)
        if not self.master_name:
            raise ValueError("Master name is required.")
        if not (1024 <= int(self.pbgui_port) <= 65535):
            raise ValueError("PBGui port must be between 1024 and 65535.")


@dataclass
class LocalMasterMaintenanceConfig:
    """Settings for maintaining an existing local PBGui master."""

    install_dir: str = field(default_factory=default_local_install_dir)
    action: str = "local-pb8"

    @classmethod
    def from_mapping(cls, data: dict) -> "LocalMasterMaintenanceConfig":
        """Build maintenance config from web input."""
        return cls(
            install_dir=str(data.get("install_dir") or default_local_install_dir()).strip(),
            action=str(data.get("install_mode") or "local-pb8").strip(),
        )

    def validate(self) -> None:
        """Validate maintenance action and install parent."""
        self.install_dir = normalize_local_install_dir(self.install_dir)
        if self.action not in {"local-pb8", "local-pb9", "local-update-all"}:
            raise ValueError("Unsupported local master maintenance action.")


@dataclass
class LocalUninstallConfig:
    """Local master uninstall settings."""

    install_dir: str = field(default_factory=default_local_install_dir)
    confirm: bool = False

    @classmethod
    def from_mapping(cls, data: dict) -> "LocalUninstallConfig":
        """Build local uninstall config from web/CLI input."""
        confirm_value = data.get("uninstall_confirm")
        return cls(
            install_dir=str(data.get("install_dir") or default_local_install_dir()).strip(),
            confirm=confirm_value in {True, "true", "1", "yes", "on"},
        )

    def validate(self) -> None:
        """Validate local uninstall settings."""
        self.install_dir = normalize_local_install_dir(self.install_dir)
        if not self.confirm:
            raise ValueError("Local uninstall requires confirmation in the safety dialog.")


@dataclass
class RemoteMasterConfig:
    """Remote master installation settings."""

    remote_host: str
    ssh_port: int = 22
    login_mode: str = "root"
    ssh_username: str = "root"
    ssh_password: str = ""
    root_password: str = ""
    target_user: str = field(default_factory=default_target_user)
    target_password: str = ""
    hostname: str = "pbgui-master"
    swap_size: str = "6G"
    pbgui_password: str = field(default_factory=generate_pbgui_password)
    pbgui_bind_host: str = "0.0.0.0"
    pbgui_port: int = 8000
    openvpn_cidr: str = "10.8.0.0/24"
    ssh_mode: str = "specific_ips_vpn"
    ssh_allowed_ips: list[str] = field(default_factory=list)
    install_dir: str = ""
    local_public_key: str = ""
    installer_branch: str = field(default_factory=_current_installer_branch)
    confirm_fresh_host: bool = False
    accept_unknown_host: bool = False
    accepted_host_key_fingerprint: str = ""
    runtime_profile: str = DEFAULT_RUNTIME_PROFILE

    @classmethod
    def from_mapping(cls, data: dict) -> "RemoteMasterConfig":
        """Build config from web/CLI input."""
        allowed_raw = data.get("ssh_allowed_ips") or []
        if isinstance(allowed_raw, str):
            allowed = [item.strip() for item in allowed_raw.replace("\n", ",").split(",") if item.strip()]
        else:
            allowed = [str(item).strip() for item in allowed_raw if str(item).strip()]
        login_mode = str(data.get("login_mode") or "root").strip().lower()
        ssh_username = str(data.get("ssh_username") or ("root" if login_mode == "root" else "")).strip()
        target_user = str(data.get("target_user") or (ssh_username if login_mode == "sudo" else default_target_user())).strip()
        target_password = str(data.get("target_password") or "")
        if login_mode == "sudo" and not target_password:
            target_password = str(data.get("ssh_password") or "")
        install_dir = normalize_remote_install_dir(str(data.get("install_dir") or ""), target_user)
        return cls(
            remote_host=str(data.get("remote_host") or "").strip(),
            runtime_profile=str(data.get("runtime_profile", DEFAULT_RUNTIME_PROFILE)).strip(),
            ssh_port=int(data.get("ssh_port") or 22),
            login_mode=login_mode,
            ssh_username=ssh_username,
            ssh_password=str(data.get("ssh_password") or ""),
            root_password=str(data.get("root_password") or ""),
            target_user=target_user,
            target_password=target_password,
            hostname=str(data.get("hostname") or "pbgui-master").strip(),
            swap_size=str(data.get("swap_size") or "6G").strip(),
            pbgui_password=str(data.get("pbgui_password") or generate_pbgui_password()),
            pbgui_bind_host=str(data.get("pbgui_bind_host") or "0.0.0.0").strip(),
            pbgui_port=int(data.get("pbgui_port") or 8000),
            openvpn_cidr=str(data.get("openvpn_cidr") or "10.8.0.0/24").strip(),
            ssh_mode=str(data.get("ssh_mode") or "specific_ips_vpn").strip(),
            ssh_allowed_ips=allowed,
            install_dir=install_dir,
            installer_branch=normalize_installer_branch(data.get("installer_branch") or _current_installer_branch()),
            confirm_fresh_host=data.get("confirm_fresh_host") in {True, "true", "1", "yes", "on"},
            accept_unknown_host=data.get("accept_unknown_host") in {True, "true", "1", "yes", "on"},
            accepted_host_key_fingerprint=str(data.get("accepted_host_key_fingerprint") or "").strip(),
        )

    def validate(self) -> None:
        """Validate required settings."""
        _runtime_products(self.runtime_profile)
        if not self.remote_host:
            raise ValueError("Remote host is required.")
        if self.login_mode not in {"root", "sudo"}:
            raise ValueError("Login mode must be root or sudo.")
        if not (1 <= int(self.ssh_port) <= 65535):
            raise ValueError("SSH port must be between 1 and 65535.")
        if not self.ssh_username:
            raise ValueError("SSH username is required.")
        if not self.ssh_password:
            raise ValueError("SSH password is required.")
        if not self.target_user:
            raise ValueError("Target user is required.")
        if not self.confirm_fresh_host:
            raise ValueError("Remote master install requires confirmation that the target is a fresh VPS and host-level services may be changed.")
        if self.login_mode == "root" and not self.target_password:
            raise ValueError("Target user password is required for root installs.")
        self.install_dir = normalize_remote_install_dir(self.install_dir, self.target_user)
        self.installer_branch = normalize_installer_branch(self.installer_branch)
        if self.ssh_mode not in {"specific_ips_vpn", "vpn_only", "anywhere"}:
            raise ValueError("Invalid SSH firewall mode.")
        if self.ssh_mode == "specific_ips_vpn" and not self.ssh_allowed_ips:
            raise ValueError("At least one SSH source IP is required for Specific IPs + VPN mode.")
        if not (1024 <= int(self.pbgui_port) <= 65535):
            raise ValueError("PBGui port must be between 1024 and 65535.")
        network = self.openvpn_network()
        if network.version != 4 or not network.is_private:
            raise ValueError("OpenVPN network must be a private IPv4 CIDR, for example 10.8.0.0/24.")
        if network.prefixlen > 30:
            raise ValueError("OpenVPN network must provide at least two usable addresses.")

    def openvpn_network(self) -> ipaddress.IPv4Network:
        """Return the configured OpenVPN IPv4 network."""
        try:
            network = ipaddress.ip_network(self.openvpn_cidr, strict=True)
        except ValueError as exc:
            raise ValueError("OpenVPN network must be a valid CIDR, for example 10.8.0.0/24.") from exc
        if not isinstance(network, ipaddress.IPv4Network):
            raise ValueError("OpenVPN network must be an IPv4 CIDR.")
        return network

    def openvpn_gateway(self) -> str:
        """Return the OpenVPN server gateway IP."""
        hosts = self.openvpn_network().hosts()
        try:
            return str(next(hosts))
        except StopIteration as exc:
            raise ValueError("OpenVPN network must provide a gateway address.") from exc


def _installer_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _run_command(
    args: list[str | Path],
    log: LogCallback,
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    input_data: str | None = None,
    timeout: int | None = None,
) -> str:
    """Run a local command and stream captured output to the installer log."""
    command = [str(arg) for arg in args]
    log("$ " + shlex.join(command))
    proc = subprocess.run(
        command,
        check=False,
        cwd=str(cwd) if cwd else None,
        env=env,
        input=input_data,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    output = ((proc.stdout or "") + (proc.stderr or "")).strip()
    if output:
        for line in output.splitlines():
            log(line)
    if proc.returncode != 0:
        raise RuntimeError(output or f"Command failed: {shlex.join(command)}")
    return output


def _run_streaming_command(
    args: list[str | Path],
    log: LogCallback,
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
) -> str:
    """Run a long command, forwarding output and retaining a bounded tail."""
    command = [str(arg) for arg in args]
    log("$ " + shlex.join(command))
    proc = subprocess.Popen(
        command,
        cwd=str(cwd) if cwd else None,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    output: list[str] = []
    assert proc.stdout is not None
    for raw_line in proc.stdout:
        line = raw_line.rstrip("\r\n")
        output.append(line)
        if len(output) > 300:
            output.pop(0)
        if line:
            log(line)
    returncode = proc.wait()
    if returncode != 0:
        message = "\n".join(output[-30:]).strip()
        raise RuntimeError(message or f"Command failed with exit code {returncode}: {shlex.join(command)}")
    return "\n".join(output)


def _prepare_master_wheel(
    repo: Path, product: str, target: dict, stage: Path, cache: Path,
    python312: str | Path, log: LogCallback,
) -> tuple[str, Path, dict]:
    """Build or reuse a source-bound wheel bundle before changing a bot runtime."""
    commit = _run_command(["git", "-C", repo, "rev-parse", "HEAD"], log).splitlines()[-1]
    archive = stage / f"{product}-source.tar"
    bundle = stage / f"{product}-bundle"
    _run_command(
        [python312, _installer_root() / "backend/pb8/pb8_wheels.py", "source", "--commit", commit,
         "--archive", archive], log,
    )
    log(f"Preparing verified {product.upper()} wheels for {commit[:12]}...")
    output = _run_streaming_command(
        [python312, _installer_root() / "backend/pb8/pb8_wheels.py", "build", "--product", product,
         "--archive", archive, "--commit", commit, "--target", json.dumps(target),
         "--cache", cache, "--bundle", bundle], log,
    )
    manifest = None
    for line in output.splitlines():
        try:
            candidate = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(candidate, dict) and {"python_wheel", "rust_wheel"} <= candidate.keys():
            manifest = candidate
            break
    if manifest is None:
        raise RuntimeError(f"{product.upper()} wheel builder returned no manifest")
    _run_command(
        [python312, _installer_root() / "backend/pb8/pb8_wheels.py", "verify", "--product", product,
         "--bundle", bundle, "--commit", commit], log,
    )
    return commit, bundle, manifest


def _install_master_wheel(
    product: str, repo: Path, venv: Path, pbgui_dir: Path, commit: str,
    bundle: Path, manifest: dict, log: LogCallback,
) -> None:
    """Install binary dependencies and both wheels, then validate the runtime."""
    python = venv / "bin" / "python"
    wheel_tool = _installer_root() / "backend/pb8/pb8_wheels.py"
    receipt = pbgui_dir / "data" / "state" / f"{product}-wheel.json"
    extras = "full" if product == "pb7" else pb8_gpu_extras(repo)
    from backend.core.pb_wheel_status import matching_wheel_installation
    comparison = (matching_wheel_installation(pbgui_dir, product, repo, python, bundle, commit, extras)
                  if python.is_file() else {'wheels_match': False, 'runtime_current': False})
    if comparison['runtime_current']:
        log(f"{product.upper()} wheels are unchanged; skipping installation.")
        return
    _run_command([python, wheel_tool, "receipt", "--receipt", receipt], log)
    requirement = f"{bundle / manifest['python_wheel']}[{extras}]"
    _run_command([python, "-m", "pip", "download", "--only-binary=:all:",
                  "--dest", bundle, "--find-links", bundle, requirement], log, timeout=1800)
    _run_command([python, wheel_tool, "capacity", "--product", product,
                  "--bundle", bundle, "--repo", repo], log)
    _run_command([python, "-I", "-m", "pip", "install", "--no-index", "--only-binary=:all:",
                  "--find-links", bundle, requirement], log, timeout=1800)
    if not comparison['wheels_match']:
        _run_command([python, "-I", "-m", "pip", "install", "--no-index", "--only-binary=:all:",
                      "--no-deps", "--force-reinstall", *dict.fromkeys(
                          [bundle / manifest["python_wheel"], bundle / manifest["rust_wheel"]])], log, timeout=1800)
    shutil.copy2(bundle / "Cargo.lock", repo / "passivbot-rust" / "Cargo.lock")
    _run_command([python, wheel_tool, "runtime", "--product", product, "--bundle", bundle,
                  "--repo", repo, "--commit", commit, "--receipt", receipt], log)
    _run_command([venv / "bin" / "passivbot", "--help"], log)


def install_uploaded_master_runtime(product: str, install_dir: Path, bundle: Path, commit: str,
                                    log: LogCallback) -> None:
    """Install an uploaded, source-bound bundle with the local master's checks."""
    if product not in {"pb7", "pb8", "pb9"}:
        raise ValueError("Invalid runtime product")
    manifest = pb8_wheels.verify_bundle(bundle, commit, product=product)
    _install_master_wheel(product, install_dir / product, install_dir / f"venv_{product}",
                          install_dir / "pbgui", commit, bundle, manifest, log)
    if product == "pb8":
        _validate_pb8_install(install_dir / product, install_dir / f"venv_{product}", log)


def _clone_installer_wheel_source(product: str, stage: Path, log: LogCallback) -> Path:
    """Resolve the exact upstream source that a remote master will install."""
    repo = stage / f"{product}-source"
    if product == "pb7":
        _run_command(["git", "clone", "--filter=blob:none", "--no-checkout",
                      "https://github.com/enarjord/passivbot.git", repo], log, timeout=900)
        _run_command(["git", "-C", repo, "fetch", "origin", PB7_PINNED_COMMIT], log, timeout=900)
        _run_command(["git", "-C", repo, "checkout", "--detach", PB7_PINNED_COMMIT], log)
    else:
        commit = release_commit(product)
        _run_command(["git", "init", repo], log)
        _run_command(["git", "-C", repo, "fetch", "--depth", "1",
                      "https://github.com/enarjord/passivbot.git", commit], log, timeout=900)
        _run_command(["git", "-C", repo, "checkout", "--detach", "FETCH_HEAD"], log)
    verify_passivbot_major(repo, {"pb7": 7, "pb8": 8, "pb9": 9}[product])
    return repo


def _remote_installer_wheel_target(conn: SSHConnection) -> dict:
    """Probe the remote ABI without installing or changing anything."""
    lines: list[str] = []
    if conn.run_stream("uname -m; getconf GNU_LIBC_VERSION", log=lines.append, timeout=30) != 0:
        raise RuntimeError("Could not determine remote wheel compatibility")
    values = [line.strip() for line in lines if line.strip()]
    machine = next((line for line in values if line == "x86_64"), "")
    libc = next((line.split(" ", 1)[1] for line in values if line.startswith("glibc ")), "")
    target = {"system": "Linux", "machine": machine, "python": [3, 12], "libc": ["glibc", libc]}
    pb8_wheels.require_target(target)
    return target


def _require_command(name: str, hint: str = "") -> str:
    """Return a command path or raise a clear install error."""
    path = shutil.which(name)
    if not path:
        message = f"Required command not found: {name}"
        if hint:
            message += f". {hint}"
        raise RuntimeError(message)
    return path


def _python312_venv_available() -> bool:
    """Return True when Python 3.12 can create venvs without apt changes."""
    python312 = shutil.which("python3.12")
    if not python312:
        return False
    try:
        proc = subprocess.run(
            [python312, "-c", "import venv, ensurepip"],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except Exception:
        return False
    return proc.returncode == 0


def local_prerequisite_status() -> dict[str, object]:
    """Return non-mutating local prerequisite status for the installer UI/CLI."""
    missing: list[str] = []
    for command, label in LOCAL_PREREQUISITE_COMMANDS.items():
        if not shutil.which(command):
            missing.append(label)
    if not _python312_venv_available():
        missing.append("python3.12-venv")

    apt_available = bool(shutil.which("apt-get"))
    sudo_available = bool(shutil.which("sudo"))
    sudo_password_useful = bool(missing and os.getuid() != 0 and apt_available and sudo_available)
    return {
        "ok": not missing,
        "missing": missing,
        "apt_available": apt_available,
        "sudo_available": sudo_available,
        "sudo_password_useful": sudo_password_useful,
    }


def _apt_get_command(sudo_password: str = "") -> tuple[list[str], str | None] | None:
    """Return a non-interactive apt-get command for local prerequisite installs."""
    apt_get = shutil.which("apt-get")
    if not apt_get:
        return None
    if os.getuid() == 0:
        return [apt_get], None
    sudo = shutil.which("sudo")
    if not sudo:
        return None
    password = str(sudo_password or "")
    if password:
        return [sudo, "-S", "-p", "", "env", "DEBIAN_FRONTEND=noninteractive", apt_get], password + "\n"
    return [sudo, "-n", "env", "DEBIAN_FRONTEND=noninteractive", apt_get], None


def _install_local_prerequisites(log: LogCallback, sudo_password: str = "") -> None:
    """Install local master prerequisites on apt-based systems when possible."""
    status = local_prerequisite_status()
    missing = [str(item) for item in status.get("missing") or []]
    if not missing:
        log("Local prerequisites already available; skipping apt install.")
        return
    apt = _apt_get_command(sudo_password)
    if not apt:
        return
    apt_cmd, input_data = apt
    log("Installing missing local prerequisites: " + ", ".join(missing))
    try:
        _run_command([*apt_cmd, "update"], log, input_data=input_data, timeout=300)
        _run_command([*apt_cmd, "install", "-y", *LOCAL_APT_PACKAGES], log, input_data=input_data, timeout=900)
    except RuntimeError as exc:
        raise RuntimeError(
            "Could not install local prerequisites automatically. Run "
            "sudo apt-get update && sudo apt-get install -y git curl rsync build-essential pkg-config python3.12-venv "
            "and retry, or enter your local sudo password in the installer."
        ) from exc


def _ensure_git_checkout(
    repo_url: str,
    target: Path,
    log: LogCallback,
    *,
    current_source: Path | None = None,
    branch: str = "",
    revision: str = "",
    expected_major: int | None = None,
) -> None:
    """Clone or fast-forward an existing git checkout."""
    branch = normalize_installer_branch(branch)
    if branch and revision:
        raise ValueError("Git checkout cannot select both a branch and a revision.")
    if current_source and target.exists():
        try:
            if target.resolve() == current_source.resolve():
                log(f"Using current PBGui checkout: {target}")
                return
        except OSError:
            pass
    if (target / ".git").exists():
        log(f"Updating existing checkout: {target}")
        if revision:
            fetch_passivbot_ref(target, repo_url, branch='v8' if expected_major == 8 else 'master', ref=revision)
            if expected_major is not None:
                verify_passivbot_major(target, expected_major, ref=revision)
                # Refuse tracked user changes before an installer can stop services.
                # Wheel-managed Cargo.lock is the only reviewed reset exception.
                dirty = _git_output(target, 'diff', '--name-only', 'HEAD')
                if any(path != 'passivbot-rust/Cargo.lock' for path in dirty.splitlines()):
                    raise RuntimeError('Passivbot has tracked changes; refusing to overwrite them')
                _run_command(['git', 'restore', '--source=HEAD', '--', 'passivbot-rust/Cargo.lock'], log, cwd=target)
            _run_command(["git", "checkout", "--detach", revision], log, cwd=target)
            return
        if branch:
            if expected_major is not None:
                fetched_ref = f"refs/remotes/pbgui-pb7-pin/{branch}"
                fetch_passivbot_ref(target, repo_url, branch=branch)
                verify_passivbot_major(target, expected_major, ref=fetched_ref)
                _run_command(["git", "checkout", "--detach", "--force", fetched_ref], log, cwd=target)
                return
            _run_command(["git", "fetch", "origin", f"{branch}:refs/remotes/origin/{branch}"], log, cwd=target)
            _run_command(["git", "checkout", "-B", branch, f"refs/remotes/origin/{branch}"], log, cwd=target)
            _run_command(["git", "pull", "--ff-only", "origin", branch], log, cwd=target)
            return
        _run_command(["git", "pull", "--ff-only"], log, cwd=target)
        return
    if target.exists() and not target.is_dir():
        raise RuntimeError(f"Target path exists and is not a directory: {target}")
    if target.exists() and any(target.iterdir()):
        raise RuntimeError(f"Target directory exists and is not an empty git checkout: {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    clone_cmd: list[str | Path] = ["git", "clone"]
    if revision or (branch and expected_major is not None):
        clone_cmd.append("--no-checkout")
    if branch and expected_major is None:
        clone_cmd.extend(["--branch", branch, "--single-branch"])
    clone_cmd.extend([repo_url, target])
    _run_command(clone_cmd, log)
    if revision:
        if expected_major is not None:
            verify_passivbot_major(target, expected_major, ref=revision)
        _run_command(["git", "checkout", "--detach", revision], log, cwd=target)
    elif branch and expected_major is not None:
        fetched_ref = f"refs/remotes/pbgui-pb7-pin/{branch}"
        fetch_passivbot_ref(target, repo_url, branch=branch)
        verify_passivbot_major(target, expected_major, ref=fetched_ref)
        _run_command(["git", "checkout", "--detach", "--force", fetched_ref], log, cwd=target)


def _validate_pb8_install(pb8_dir: Path, pb8_venv: Path, log: LogCallback) -> str:
    """Validate the installed PB8 source, CLI, Rust module, and config schema."""
    version = verify_passivbot_major(pb8_dir, 8)
    _run_command([pb8_venv / "bin" / "passivbot", "--help"], log, timeout=60)
    _run_command(
        [
            pb8_venv / "bin" / "python",
            "-c",
            (
                "import passivbot_rust; "
                "from config.schema import CONFIG_SCHEMA_VERSION; "
                "assert str(CONFIG_SCHEMA_VERSION).startswith('v8.'), CONFIG_SCHEMA_VERSION; "
                "print(CONFIG_SCHEMA_VERSION)"
            ),
        ],
        log,
        timeout=60,
    )
    return version


def _write_pbgui_config(config: LocalMasterConfig, install_dir: Path, pbgui_dir: Path) -> None:
    """Write local PBGui pbgui.ini atomically."""
    cfg = configparser.ConfigParser()
    cfg["main"] = {
        "pbname": config.master_name,
        "role": "master",
    }
    for product in _runtime_products(config.runtime_profile):
        cfg["main"][f"{product}dir"] = str(install_dir / product)
        cfg["main"][f"{product}venv"] = str(install_dir / f"venv_{product}" / "bin" / "python")
    cfg["api_server"] = {"host": config.pbgui_bind_host, "port": str(config.pbgui_port)}
    cfg["coinmarketcap"] = {"fetch_limit": "1000", "fetch_interval": "4"}
    path = pbgui_dir / "pbgui.ini"
    buffer = io.StringIO()
    cfg.write(buffer)
    atomic_write_private_text(path, buffer.getvalue())


def _write_auth_secret(config: LocalMasterConfig, pbgui_dir: Path) -> None:
    """Hash in the newly installed PBGui environment, keeping the input off argv."""
    python = pbgui_dir.parent / "venv_pbgui/bin/python"
    subprocess.run(
        [str(python), "-Es", "-c",
         "from pathlib import Path; import sys; from backend.credentials.pbgui_auth_store import install_password; "
         "install_password(Path.cwd(), sys.stdin.buffer.read().decode('utf-8'))"],
        cwd=pbgui_dir, input=config.pbgui_password.encode("utf-8"),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True, timeout=60,
    )


def _local_url(bind_host: str, port: int) -> str:
    """Return a browser-friendly URL for a local PBGui install."""
    host = bind_host if bind_host not in {"0.0.0.0", "::", ""} else "127.0.0.1"
    return f"http://{host}:{port}/"


def _local_install_targets(install_dir: Path) -> dict[str, Path]:
    """Return removable local install targets under an install parent."""
    return {
        "PBGui": install_dir / "pbgui",
        "PB7": install_dir / "pb7",
        "PB8": install_dir / "pb8",
        "PB9": install_dir / "pb9",
        "PBGui venv": install_dir / "venv_pbgui",
        "PB7 venv": install_dir / "venv_pb7",
        "PB8 venv": install_dir / "venv_pb8",
        "PB9 venv": install_dir / "venv_pb9",
    }


def _same_local_path(left: Path, right: Path) -> bool:
    """Compare local paths without requiring either path to exist."""
    try:
        return left.expanduser().resolve(strict=False) == right.expanduser().resolve(strict=False)
    except OSError:
        return str(left.expanduser()) == str(right.expanduser())


def _local_systemd_unit_dir() -> Path:
    """Return the current user's systemd unit directory."""
    return Path.home() / ".config" / "systemd" / "user"


def _local_systemd_unit_paths(unit: str) -> tuple[Path, Path]:
    """Return the unit file and default.target symlink paths for a local unit."""
    unit_dir = _local_systemd_unit_dir()
    return unit_dir / unit, unit_dir / "default.target.wants" / unit


def _pbgui_dir_from_unit_path(value: str) -> Path | None:
    """Return a PBGui checkout directory referenced by a systemd unit value."""
    raw = str(value or "").strip().strip('"')
    if not raw:
        return None
    path = Path(raw)
    if not path.is_absolute():
        return None
    if path.name == "pbgui":
        return path
    if path.name in PBGUI_SERVICE_SCRIPTS and path.parts[-4:-1] == ("pbgui", "backend", "services"):
        return path.parents[2]
    if path.name in PBGUI_SERVICE_SCRIPTS and path.parent.name == "pbgui":
        return path.parent
    return None


def _extract_pbgui_dir_from_unit_text(text: str) -> Path | None:
    """Extract the PBGui checkout path from a generated pbgui systemd unit."""
    for line in str(text or "").splitlines():
        key, sep, value = line.strip().partition("=")
        if not sep:
            continue
        if key == "WorkingDirectory":
            pbgui_dir = _pbgui_dir_from_unit_path(value)
            if pbgui_dir:
                return pbgui_dir
        if key == "ExecStart":
            try:
                tokens = shlex.split(value)
            except ValueError:
                tokens = value.split()
            for token in tokens:
                pbgui_dir = _pbgui_dir_from_unit_path(token)
                if pbgui_dir:
                    return pbgui_dir
    return None


def _local_systemd_unit_pbgui_dir(unit: str) -> Path | None:
    """Return the PBGui checkout path referenced by a local systemd unit."""
    for path in _local_systemd_unit_paths(unit):
        if not path.exists() and not path.is_symlink():
            continue
        try:
            pbgui_dir = _extract_pbgui_dir_from_unit_text(path.read_text(encoding="utf-8"))
        except OSError:
            continue
        if pbgui_dir:
            return pbgui_dir
    return None


def _local_systemd_unit_text(unit: str) -> str:
    """Return the first readable definition for a local systemd unit."""
    for path in _local_systemd_unit_paths(unit):
        if not path.exists() and not path.is_symlink():
            continue
        try:
            return path.read_text(encoding="utf-8")
        except OSError:
            continue
    return ""


def _extract_execstart_python(text: str) -> Path | None:
    """Extract an absolute Python executable from a systemd ExecStart line."""
    for line in str(text or "").splitlines():
        key, sep, value = line.strip().partition("=")
        if key != "ExecStart" or not sep:
            continue
        try:
            tokens = shlex.split(value)
        except ValueError:
            return None
        if tokens:
            candidate = Path(tokens[0])
            if candidate.is_absolute() and candidate.name.startswith("python"):
                return candidate
    return None


def _git_output(checkout: Path, *args: str) -> str:
    """Return stripped Git output for an existing checkout."""
    proc = subprocess.run(
        ["git", "-C", str(checkout), *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )
    if proc.returncode != 0:
        raise RuntimeError((proc.stderr or proc.stdout or "Git inspection failed.").strip())
    return str(proc.stdout or "").strip()


def _checkout_version(checkout: Path) -> str:
    """Describe the local checkout without importing it or fetching remote tags."""
    try:
        return _git_output(checkout, "describe", "--tags", "--match", "v[0-9]*", "--always", "--abbrev=9")
    except (OSError, RuntimeError, subprocess.TimeoutExpired, UnicodeError):
        # A missing tag or unreadable revision must not change maintenance eligibility.
        return ""


def inspect_local_master_install(install_dir_value: str) -> dict[str, object]:
    """Inspect an existing local master without changing runtime state."""
    install_dir = Path(normalize_local_install_dir(install_dir_value))
    pbgui_dir = install_dir / "pbgui"
    ini_path = pbgui_dir / "pbgui.ini"
    status: dict[str, object] = {
        "install_dir": str(install_dir),
        "pbgui_dir": str(pbgui_dir),
        "installed": False,
        "pb8_installed": False,
        "pb9_installed": False,
        "pb9_configured": False,
        "pb9_maintenance_errors": [],
        "maintenance_errors": [],
        "update_all_errors": [],
    }
    common_errors: list[str] = []
    update_all_errors: list[str] = []

    if not (pbgui_dir / ".git").is_dir() or not ini_path.exists():
        return status
    status["installed"] = True
    if ini_path.is_symlink():
        common_errors.append("pbgui.ini must not be a symbolic link.")

    cfg = configparser.ConfigParser(interpolation=None)
    if not ini_path.is_symlink():
        try:
            with ini_path.open("r", encoding="utf-8") as handle:
                cfg.read_file(handle)
        except (OSError, configparser.Error) as exc:
            common_errors.append(f"Could not read pbgui.ini: {exc}")
    role = str(cfg.get("main", "role", fallback="") or "").strip().lower()
    if role != "master":
        common_errors.append("The existing PBGui installation is not configured as role=master.")

    referenced_dirs = {
        str(path.expanduser().resolve(strict=False))
        for unit in LOCAL_SYSTEMD_UNITS
        if (path := _local_systemd_unit_pbgui_dir(unit)) is not None
    }
    selected_dir = str(pbgui_dir.resolve(strict=False))
    if referenced_dirs and referenced_dirs != {selected_dir}:
        common_errors.append("PBGui systemd units reference conflicting installation directories.")
    api_unit_text = _local_systemd_unit_text("pbgui-api.service")
    if _extract_pbgui_dir_from_unit_text(api_unit_text) is None:
        common_errors.append("The pbgui-api.service unit could not be found or validated.")
    elif not _same_local_path(_extract_pbgui_dir_from_unit_text(api_unit_text), pbgui_dir):
        common_errors.append("pbgui-api.service does not belong to the selected installation.")

    pbgui_python = _extract_execstart_python(api_unit_text)
    if pbgui_python is None or not pbgui_python.is_file():
        common_errors.append("The installed PBGui Python executable could not be determined from pbgui-api.service.")
        pbgui_python = None
    ansible_playbook = pbgui_python.parent / "ansible-playbook" if pbgui_python else None
    if ansible_playbook is None or not ansible_playbook.is_file() or not os.access(ansible_playbook, os.X_OK):
        common_errors.append("ansible-playbook is missing from the installed PBGui virtualenv.")

    pb7_dir_text = str(cfg.get("main", "pb7dir", fallback="") or "").strip()
    pb7_python_text = str(cfg.get("main", "pb7venv", fallback="") or "").strip()
    pb7_dir = Path(pb7_dir_text).expanduser() if pb7_dir_text else None
    pb7_python = Path(pb7_python_text).expanduser() if pb7_python_text else None
    pb7_configured = bool(pb7_dir_text or pb7_python_text or (install_dir / "pb7").exists() or (install_dir / "venv_pb7").exists())
    if pb7_configured and (pb7_dir is None or not pb7_dir.is_absolute() or not (pb7_dir / ".git").is_dir()):
        update_all_errors.append("Configured PB7 checkout is missing or invalid.")
    if pb7_python is None or not pb7_python.is_absolute() or pb7_python.parent.name != "bin" or not pb7_python.is_file():
        if pb7_configured:
            update_all_errors.append("Configured PB7 virtualenv Python is missing or invalid.")
        pb7_venv = None
    else:
        pb7_venv = pb7_python.parent.parent

    pb9_errors = list(common_errors)
    pb9_source = cfg.get("main", "pb9dir", fallback="").strip()
    pb9_python = cfg.get("main", "pb9venv", fallback="").strip()
    pb9_dir = Path(pb9_source).expanduser() if pb9_source else install_dir / "pb9"
    pb9_venv = Path(pb9_python).expanduser().parent.parent if pb9_python else install_dir / "venv_pb9"
    if pb9_python and Path(pb9_python).parent.name != "bin":
        pb9_errors.append("Configured PB9 interpreter must be under its own venv/bin directory.")
    pb9_exists = (pb9_dir / ".git").exists()
    status["pb9_installed"] = bool(pb9_exists and (pb9_venv / "bin/passivbot").is_file())
    status["pb9_configured"] = bool(pb9_source or pb9_python or pb9_dir.exists())
    versions = {"pbgui": _checkout_version(pbgui_dir)}
    try:
        from backend.core.passivbot_install_paths import validate_install_paths
        validate_install_paths("pb9", pbgui_dir, pb9_dir, pb9_venv)
        if status["pb9_installed"]:
            versions["pb9"] = _checkout_version(pb9_dir)
        if pb9_dir.exists() and not pb9_exists and any(pb9_dir.iterdir()):
            pb9_errors.append("PB9 target exists but is not a Git checkout.")
        if pb9_exists and _git_output(pb9_dir, "status", "--porcelain", "--untracked-files=no"):
            pb9_errors.append("PB9 has local changes; refusing to overwrite them.")
    except (OSError, ValueError, RuntimeError) as exc:
        pb9_errors.append(f"Could not inspect PB9 install paths: {exc}")

    pb8_dir = install_dir / "pb8"
    pb8_venv = install_dir / "venv_pb8"
    pb8_exists = (pb8_dir / ".git").is_dir()
    status["pb8_installed"] = bool(pb8_exists and (pb8_venv / "bin" / "passivbot").is_file())
    if status["pb8_installed"]:
        versions["pb8"] = _checkout_version(pb8_dir)
    if pb8_dir.exists() and not pb8_exists and any(pb8_dir.iterdir()):
        common_errors.append("PB8 target exists but is not a Git checkout.")

    try:
        if pb8_exists and _git_output(pb8_dir, "status", "--porcelain", "--untracked-files=no"):
            common_errors.append("PB8 has local changes; refusing to overwrite them.")
    except RuntimeError as exc:
        common_errors.append(f"Could not inspect PB8 checkout: {exc}")
    try:
        if _git_output(pbgui_dir, "status", "--porcelain", "--untracked-files=no"):
            update_all_errors.append("PBGui has local changes; Update All would overwrite them.")
        branch = _git_output(pbgui_dir, "rev-parse", "--abbrev-ref", "HEAD")
        if branch == "HEAD":
            update_all_errors.append("PBGui is on a detached HEAD; Update All requires a branch.")
        origin = _git_output(pbgui_dir, "remote", "get-url", "origin")
        if origin != "https://github.com/msei99/pbgui.git":
            update_all_errors.append("PBGui origin is not the supported official HTTPS repository.")
    except RuntimeError as exc:
        update_all_errors.append(f"Could not inspect PBGui checkout: {exc}")
    status["pb7_installed"] = bool(pb7_dir and pb7_dir.is_absolute() and (pb7_dir / ".git").is_dir() and pb7_venv)
    if status["pb7_installed"]:
        versions["pb7"] = _checkout_version(pb7_dir)
    if pb7_dir is not None and (pb7_dir / ".git").is_dir():
        try:
            if _git_output(pb7_dir, "status", "--porcelain", "--untracked-files=no"):
                update_all_errors.append("PB7 has local changes; Update All would overwrite them.")
        except RuntimeError as exc:
            update_all_errors.append(f"Could not inspect PB7 checkout: {exc}")

    status.update(
        {
            "role": role,
            "versions": versions,
            "pbgui_python": str(pbgui_python) if pbgui_python is not None else "",
            "ansible_playbook": str(ansible_playbook) if ansible_playbook is not None else "",
            "pb7_configured": pb7_configured,
            "pb8_configured": bool(cfg.get("main", "pb8dir", fallback="").strip()
                                   or cfg.get("main", "pb8venv", fallback="").strip()
                                   or pb8_dir.exists() or pb8_venv.exists()),
            "pb7_dir": str(pb7_dir) if pb7_dir is not None else "",
            "pb7_venv": str(pb7_venv) if pb7_venv is not None else "",
            "pb8_dir": str(pb8_dir),
            "pb8_venv": str(pb8_venv),
            "pb9_dir": str(pb9_dir),
            "pb9_venv": str(pb9_venv),
            "pb9_maintenance_errors": pb9_errors,
            "can_maintain_pb9": not pb9_errors,
            "maintenance_errors": common_errors,
            "update_all_errors": [*common_errors, *update_all_errors,
                                  *(pb9_errors if status["pb9_configured"] else [])],
            "can_maintain_pb8": not common_errors,
            "can_update_all": not common_errors and not update_all_errors and not (status["pb9_configured"] and pb9_errors),
        }
    )
    return status


def _detected_local_install_dir() -> str:
    """Detect the local install parent from existing PBGui systemd units."""
    for unit in LOCAL_SYSTEMD_UNITS:
        pbgui_dir = _local_systemd_unit_pbgui_dir(unit)
        if pbgui_dir:
            return str(pbgui_dir.parent)
    return ""


def _local_systemd_units_for_install(install_dir: Path, log: LogCallback) -> list[str]:
    """Return only systemd units that are proven to belong to install_dir."""
    selected_pbgui_dir = install_dir / "pbgui"
    matched: list[str] = []
    for unit in LOCAL_SYSTEMD_UNITS:
        paths = _local_systemd_unit_paths(unit)
        if not any(path.exists() or path.is_symlink() for path in paths):
            continue
        unit_pbgui_dir = _local_systemd_unit_pbgui_dir(unit)
        if not unit_pbgui_dir:
            log(f"Skipping systemd unit {unit}: could not verify its PBGui path.")
            continue
        if _same_local_path(unit_pbgui_dir, selected_pbgui_dir):
            matched.append(unit)
            continue
        log(f"Skipping systemd unit {unit}: points to {unit_pbgui_dir}, not selected {selected_pbgui_dir}.")
    return matched


def _run_user_systemctl_best_effort(args: list[str], log: LogCallback) -> None:
    """Run systemctl --user without failing uninstall on missing units/managers."""
    systemctl = shutil.which("systemctl")
    if not systemctl:
        log("systemctl not found; skipping systemd user service cleanup.")
        return
    env = os.environ.copy()
    env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    command = [systemctl, "--user", *args]
    log("$ " + shlex.join(command))
    try:
        proc = subprocess.run(command, check=False, capture_output=True, text=True, timeout=30, env=env)
    except subprocess.TimeoutExpired:
        log(f"Warning: systemctl --user {' '.join(args)} timed out; continuing cleanup.")
        if args[:1] == ["stop"] and len(args) == 2:
            kill_command = [systemctl, "--user", "kill", "--kill-who=all", "--signal=SIGKILL", args[1]]
            log("$ " + shlex.join(kill_command))
            try:
                kill_proc = subprocess.run(kill_command, check=False, capture_output=True, text=True, timeout=10, env=env)
            except subprocess.TimeoutExpired:
                log(f"Warning: systemctl --user kill {args[1]} timed out.")
                return
            kill_output = ((kill_proc.stdout or "") + (kill_proc.stderr or "")).strip()
            if kill_output:
                for line in kill_output.splitlines():
                    log(line)
            if kill_proc.returncode != 0:
                log(f"Warning: systemctl --user kill {args[1]} exited with {kill_proc.returncode}.")
        return
    output = ((proc.stdout or "") + (proc.stderr or "")).strip()
    if output:
        for line in output.splitlines():
            log(line)
    if proc.returncode != 0:
        log(f"Warning: systemctl --user {' '.join(args)} exited with {proc.returncode}.")


def run_local_master_uninstall(config: LocalUninstallConfig, log: LogCallback, artifact_dir: Path | None = None) -> dict:
    """Uninstall a local PBGui master from this machine."""
    config.validate()
    install_dir = Path(config.install_dir)
    root = _installer_root().resolve()
    targets = _local_install_targets(install_dir)
    for label, target in targets.items():
        try:
            if target.exists() and target.resolve() == root:
                raise RuntimeError(f"Refusing to remove current installer checkout for {label}: {target}")
        except OSError:
            pass

    log(f"Uninstalling local PBGui master under: {install_dir}")
    units = _local_systemd_units_for_install(install_dir, log)
    if not units:
        log("No systemd user units matched the selected install parent; skipping unit cleanup.")
    for unit in units:
        _run_user_systemctl_best_effort(["stop", unit], log)
    for unit in units:
        _run_user_systemctl_best_effort(["disable", unit], log)

    removed_units: list[str] = []
    for unit in units:
        for path in _local_systemd_unit_paths(unit):
            try:
                if path.exists() or path.is_symlink():
                    path.unlink()
                    removed_units.append(str(path))
                    log(f"Removed systemd file: {path}")
            except OSError as exc:
                log(f"Warning: could not remove {path}: {exc}")
    _run_user_systemctl_best_effort(["daemon-reload"], log)
    _run_user_systemctl_best_effort(["reset-failed"], log)

    removed_paths: list[str] = []
    for label, target in targets.items():
        if not target.exists() and not target.is_symlink():
            log(f"Skipping missing {label}: {target}")
            continue
        if target.is_symlink() or target.is_file():
            target.unlink()
        else:
            shutil.rmtree(target)
        removed_paths.append(str(target))
        log(f"Removed {label}: {target}")
    try:
        install_dir.rmdir()
        log(f"Removed empty install parent: {install_dir}")
        removed_paths.append(str(install_dir))
    except OSError:
        log(f"Install parent kept because it is not empty: {install_dir}")

    return {
        "ok": True,
        "mode": "local-uninstall",
        "install_dir": str(install_dir),
        "removed_paths": removed_paths,
        "removed_units": removed_units,
        "completed_at": int(time.time()),
    }


def run_local_master_maintenance(
    config: LocalMasterMaintenanceConfig,
    log: LogCallback,
    artifact_dir: Path | None = None,
) -> dict:
    """Install/update PB8 or update all components of an existing local master."""
    config.validate()
    install_dir = Path(config.install_dir)
    pbgui_dir = install_dir / "pbgui"
    status = inspect_local_master_install(config.install_dir)
    errors_key = {"local-update-all": "update_all_errors", "local-pb9": "pb9_maintenance_errors"}.get(config.action, "maintenance_errors")
    errors = [str(item) for item in status.get(errors_key) or []]
    if not status.get("installed"):
        raise RuntimeError("No existing local PBGui master was found under the selected install parent.")
    if errors:
        raise RuntimeError("Maintenance preflight failed: " + " ".join(errors))

    artifact_dir = artifact_dir or Path(tempfile.mkdtemp(prefix="pbgui-master-maintenance-"))
    ensure_private_directory(artifact_dir)
    root = _installer_root()

    def run_playbook(playbook: Path, variables: dict[str, object], stage: str) -> None:
        if not playbook.is_file():
            raise RuntimeError(f"Required update playbook is missing: {playbook}")
        vars_path = artifact_dir / f"{stage}-vars.json"
        atomic_write_private_text(vars_path, json.dumps(variables, indent=4) + "\n")
        env = os.environ.copy()
        ansible_bin = str(Path(str(status["ansible_playbook"])).parent)
        env["PATH"] = ansible_bin + os.pathsep + env.get("PATH", "")
        _run_streaming_command(
            [
                str(status["ansible_playbook"]),
                "-i",
                "localhost,",
                "-c",
                "local",
                "--extra-vars",
                f"@{vars_path}",
                playbook,
            ],
            log,
            cwd=playbook.parent,
            env=env,
        )

    log(f"Existing local PBGui master detected: {pbgui_dir}")
    with acquire_master_update_lock(pbgui_dir):
        locked_status = inspect_local_master_install(config.install_dir)
        locked_errors = [str(item) for item in locked_status.get(errors_key) or []]
        if locked_errors:
            raise RuntimeError("Maintenance preflight changed while acquiring the update lock: " + " ".join(locked_errors))
        status = locked_status
        common_vars = {
            "debug": False,
            "target_hosts": "localhost",
            "pbgdir": str(status["pbgui_dir"]),
            "pbgui_python": str(status["pbgui_python"]),
        }
        if config.action == "local-update-all":
            has_pb7 = status.get("pb7_configured", bool(status.get("pb7_dir")))
            log("Updating PBGui and configured bot runtimes without replacing pbgui.ini or authentication...")
            variables = dict(common_vars)
            if has_pb7:
                variables.update(pb7dir=str(status["pb7_dir"]), pb7venv=str(status["pb7_venv"]))
            run_playbook(root / "playbooks" / ("master-update-pb.yml" if has_pb7 else "master-update-pbgui.yml"),
                         variables, "update-pbgui")
            pb8_guard = pbgui_dir / "backend/pb7/pb7_guard.py"
        else:
            pb8_guard = root / "backend/pb7/pb7_guard.py"

        products = ["pb9"] if config.action == "local-pb9" else ["pb8"]
        if config.action == "local-update-all":
            products = [product for product in ("pb8", "pb9")
                        if status.get(f"{product}_configured", product == "pb8")]
        for product in products:
            log(f"Installing or updating {product.upper()} without stopping other runtimes...")
            checkout = pbgui_dir if config.action == "local-update-all" else root
            directory = checkout / "playbooks"
            # Update All may have selected an older PBGui branch.
            if not directory.exists():
                directory = checkout
            playbook = directory / f"master-update-{product}.yml"
            variables = {**common_vars, "pb8_guard": str(pb8_guard)}
            if product == "pb9":
                variables.update(pb8dir=str(status["pb9_dir"]), pb8venv=str(status["pb9_venv"]))
            run_playbook(playbook, variables, f"update-{product}")

    final_status = inspect_local_master_install(config.install_dir)
    result = {
        "ok": True,
        "mode": config.action,
        "install_dir": str(install_dir),
        "pbgui_dir": str(final_status.get("pbgui_dir") or pbgui_dir),
        "pb7_dir": str(final_status.get("pb7_dir") or ""),
        "pb8_dir": str(final_status.get("pb8_dir") or install_dir / "pb8"),
        "pb9_dir": str(final_status.get("pb9_dir") or install_dir / "pb9"),
        "completed_at": int(time.time()),
    }
    log("Local master maintenance completed successfully.")
    return result


def _run_local_master_install_impl(config: LocalMasterConfig, log: LogCallback, artifact_dir: Path | None = None) -> dict:
    """Install a local PBGui master on this machine."""
    config.validate()
    install_dir = Path(config.install_dir)
    pbgui_dir = install_dir / "pbgui"
    products = _runtime_products(config.runtime_profile)
    repos = {product: install_dir / product for product in products}
    venvs = {product: install_dir / f"venv_{product}" for product in products}
    pbgui_venv = install_dir / "venv_pbgui"
    root = _installer_root()
    _validate_fresh_master_targets(install_dir, config.runtime_profile)
    _install_local_prerequisites(log, config.local_sudo_password)
    _require_command("git", "Install git and retry.")
    _require_command("curl", "Install curl and retry.")
    _require_command("gcc", "Install build-essential/gcc and retry.")
    _require_command("systemctl", "systemd user services are required for the local master install.")
    python312 = _require_command("python3.12", "Install Python 3.12 with venv support and retry.")

    if artifact_dir:
        artifact_dir.mkdir(parents=True, exist_ok=True)
    log(f"Using local install parent directory: {install_dir}")
    log(f"PBGui: {pbgui_dir}")
    pins = {product: PB7_PINNED_COMMIT if product == "pb7" else release_commit(product) for product in products}
    # Validate every selected target before stopping or replacing any runtime.
    with tempfile.TemporaryDirectory(prefix="pbgui-setup-preflight-") as preflight:
        for product, repo in repos.items():
            log(f"{product.upper()}: {repo}")
            if repo.exists() and not (repo / ".git").exists():
                raise RuntimeError(f"{product.upper()} target exists but is not a Git checkout: {repo}")
            if (repo / ".git").exists():
                fetch_passivbot_ref(repo, "https://github.com/enarjord/passivbot.git",
                                    branch="v8" if product == "pb8" else "master", ref=pins[product])
                verify_passivbot_major(repo, int(product[-1]), ref=pins[product])
                if _git_output(repo, 'diff', '--cached', '--name-only'):
                    raise RuntimeError(f'{product.upper()} has staged changes; refusing setup before stopping services')
                if any(path != 'passivbot-rust/Cargo.lock' for path in _git_output(repo, 'diff', '--name-only', 'HEAD').splitlines()):
                    raise RuntimeError(f'{product.upper()} has tracked changes; refusing setup before stopping services')
            else:
                _clone_installer_wheel_source(product, Path(preflight), log)
    if "pb7" in products and ((repos["pb7"] / ".git").exists() or venvs["pb7"].exists()):
        log("Stopping existing PB7 runtime before replacing its checkout or virtualenv...")
        service_control = root / "setup" / "vps_service_control.sh"
        if not service_control.exists():
            raise RuntimeError(f"PBGui service control helper not found: {service_control}")
        service_env = os.environ.copy()
        service_env.update({"PBGUI_DIR": str(pbgui_dir), "PBGUI_PYTHON": str(pbgui_venv / "bin" / "python"),
                            "PBGUI_USER": getpass.getuser()})
        _run_command(["bash", service_control, "stop", "PBRun"], log, env=service_env, timeout=60)
        stopped_pids = stop_passivbot_processes(repos["pb7"], venvs["pb7"])
        if stopped_pids:
            log(f"Stopped {len(stopped_pids)} existing PB7 process(es).")

    _ensure_git_checkout(
        "https://github.com/msei99/pbgui.git",
        pbgui_dir,
        log,
        current_source=root,
        branch=_current_installer_branch(),
    )
    invalid_markers = [pbgui_dir / "data" / "locks" / f"{product}-runtime-invalid"
                       for product in products if product != "pb7"]
    for marker in invalid_markers:
        ensure_private_directory(marker.parent)
        atomic_write_private_text(marker, "Installation or update in progress\n")
    wait_for_master_update_barrier(pbgui_dir)
    for product, repo in repos.items():
        _ensure_git_checkout("https://github.com/enarjord/passivbot.git", repo, log,
                             revision=pins[product], expected_major=int(product[-1]))
        version = verify_passivbot_major(repo, int(product[-1]))
        log(f"Verified pinned Passivbot v{version} ({pins[product][:12]}).")

    setup_systemd_source = root / "setup" / "setup_systemd.sh"
    setup_systemd_target = pbgui_dir / "setup" / "setup_systemd.sh"
    if not setup_systemd_target.exists() and setup_systemd_source.exists():
        setup_systemd_target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(setup_systemd_source, setup_systemd_target)
        setup_systemd_target.chmod(0o755)

    log("Creating Python virtualenvs...")
    for venv in venvs.values():
        _run_command([python312, "-m", "venv", venv], log)
        _run_command([venv / "bin" / "python", "-m", "pip", "install", "--upgrade", "pip"], log)

    pbgui_requirements = pbgui_dir / "setup/requirements.txt"
    if not pbgui_requirements.exists():
        pbgui_requirements = pbgui_dir / "setup/requirements_vps.txt"
    _run_command([python312, "-m", "venv", pbgui_venv], log)
    _run_command([pbgui_venv / "bin" / "python", "-m", "pip", "install", "--upgrade", "pip"], log)
    _run_command([pbgui_venv / "bin" / "python", "-m", "pip", "install", "-r", pbgui_requirements], log)

    log("Preparing master wheel builder...")
    if not shutil.which("rustup"):
        _run_command(["bash", "-lc", "curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal"], log)
    cargo_env = Path.home() / ".cargo" / "env"
    _run_command(["bash", "-lc", f"source {shlex.quote(str(cargo_env))} && rustup toolchain install 1.90.0 && rustup default 1.90.0"], log)
    target = pb8_wheels.probe()
    pb8_wheels.require_target(target)
    with tempfile.TemporaryDirectory(prefix="pbgui-master-wheels-") as temporary:
        stage = Path(temporary)
        prepared = {}
        for product, repo in repos.items():
            prepared[product] = _prepare_master_wheel(
                repo, product, target, stage, pbgui_dir / "data/cache" / f"{product}-wheels", python312, log)
        log("Installing verified selected runtime wheels...")
        for product, (commit, bundle, manifest) in prepared.items():
            _install_master_wheel(product, repos[product], venvs[product], pbgui_dir,
                                  commit, bundle, manifest, log)
        if "pb8" in products:
            _validate_pb8_install(repos["pb8"], venvs["pb8"], log)

    log("Writing PBGui configuration...")
    _write_pbgui_config(config, install_dir, pbgui_dir)
    for marker in invalid_markers:
        marker.unlink(missing_ok=True)
    _write_auth_secret(config, pbgui_dir)

    if config.start_services:
        if not setup_systemd_target.exists():
            raise RuntimeError(f"Systemd setup helper not found: {setup_systemd_target}")
        log("Installing PBGui systemd user services...")
        _run_command(
            [
                "bash",
                setup_systemd_target,
                "--user",
                getpass.getuser(),
                "--pbgui-dir",
                pbgui_dir,
                "--python",
                pbgui_venv / "bin" / "python",
                "--enable",
                "vps-monitor,api,pbrun,pbdata,pbcoindata,monitor-agent",
            ],
            log,
        )

    return {
        "ok": True,
        "mode": "local",
        "install_dir": str(install_dir),
        "pbgui_dir": str(pbgui_dir),
        "runtime_profile": config.runtime_profile,
        **{f"{product}_dir": str(repo) for product, repo in repos.items()},
        "pbgui_python": str(pbgui_venv / "bin" / "python"),
        **{f"{product}_python": str(venv / "bin" / "python") for product, venv in venvs.items()},
        "local_url": _local_url(config.pbgui_bind_host, config.pbgui_port),
        "completed_at": int(time.time()),
    }


def run_local_master_install(config: LocalMasterConfig, log: LogCallback, artifact_dir: Path | None = None) -> dict:
    """Install a local master while excluding every other PB8 update writer."""
    config.validate()
    install_dir = Path(config.install_dir)
    install_dir.mkdir(parents=True, exist_ok=True)
    acquire_pb8_update_writer(install_dir)
    try:
        return _run_local_master_install_impl(config, log, artifact_dir)
    finally:
        release_pb8_update_writer(install_dir)


def ensure_local_public_key(log: LogCallback) -> str:
    """Return a local SSH public key, generating one if necessary."""
    ssh_dir = Path.home() / ".ssh"
    ssh_dir.mkdir(mode=0o700, exist_ok=True)
    candidates = [ssh_dir / "id_ed25519.pub", ssh_dir / "id_rsa.pub"]
    for candidate in candidates:
        if candidate.exists():
            return candidate.read_text(encoding="utf-8").strip()
    key_path = ssh_dir / "id_ed25519"
    if not shutil.which("ssh-keygen"):
        raise RuntimeError("ssh-keygen is required to generate a local SSH key.")
    log("No local SSH key found. Generating ~/.ssh/id_ed25519 ...")
    subprocess.run(["ssh-keygen", "-t", "ed25519", "-f", str(key_path), "-N", "", "-C", "pbgui-installer"], check=True)
    return key_path.with_suffix(".pub").read_text(encoding="utf-8").strip()


def detect_public_ip(timeout: float = 5.0) -> str:
    """Return the current public IPv4/IPv6 address if it can be detected."""
    try:
        with urlopen("https://api.ipify.org", timeout=timeout) as response:  # noqa: S310 - fixed URL
            return response.read().decode("utf-8", errors="replace").strip()
    except Exception:
        return ""


def run_remote_master_install(config: RemoteMasterConfig, log: LogCallback, artifact_dir: Path) -> dict:
    """Install a remote PBGui master over SSH."""
    config.validate()
    artifact_dir.mkdir(parents=True, exist_ok=True)
    config.local_public_key = ensure_local_public_key(log)

    root = _installer_root()
    script_path = root / "setup" / "installer" / "scripts" / "remote_master_bootstrap.sh"
    systemd_setup_path = root / "setup" / "setup_systemd.sh"
    if not script_path.exists():
        raise FileNotFoundError(f"Remote bootstrap script not found: {script_path}")
    if not systemd_setup_path.exists():
        raise FileNotFoundError(f"Systemd setup helper not found: {systemd_setup_path}")

    token = secrets.token_hex(8)
    remote_script = f"/tmp/pbgui_remote_master_bootstrap_{token}.sh"
    remote_systemd_setup = f"/tmp/pbgui_setup_systemd_{token}.sh"
    remote_config = f"/tmp/pbgui_remote_master_config_{token}.json"
    remote_result = f"/tmp/pbgui_remote_master_result_{token}.json"
    remote_wheels = f"/tmp/pbgui_remote_master_wheels_{token}"

    payload = config.__dict__.copy()
    payload.pop("ssh_password", None)  # Used by the transport only.
    payload["result_path"] = remote_result
    payload["uploaded_setup_systemd_path"] = remote_systemd_setup

    log(f"Connecting to {config.ssh_username}@{config.remote_host}:{config.ssh_port} ...")
    with tempfile.TemporaryDirectory(prefix="pbgui-remote-master-wheels-") as stage_name, SSHConnection(
        host=config.remote_host,
        port=config.ssh_port,
        username=config.ssh_username,
        password=config.ssh_password,
        accept_unknown_host=config.accept_unknown_host,
        expected_host_key_fingerprint=config.accepted_host_key_fingerprint,
    ) as conn:
        stage = Path(stage_name)
        target = _remote_installer_wheel_target(conn)
        python312 = _require_command("python3.12", "Wheel preparation needs Python 3.12 on the controlling master.")
        bundles: dict[str, Path] = {}
        commits: dict[str, str] = {}
        for product in _runtime_products(config.runtime_profile):
            repo = _clone_installer_wheel_source(product, stage, log)
            commit, bundle, _manifest = _prepare_master_wheel(
                repo, product, target, stage, root / "data/cache" / f"{product}-wheels", python312, log,
            )
            bundles[product] = bundle
            commits[product] = commit
        for product, commit in commits.items():
            payload[f"{product}_ref"] = commit
            payload[f"{product}_bundle_path"] = f"{remote_wheels}/{product}"
        bundle_dirs = " ".join(f"{remote_wheels}/{product}" for product in bundles)
        if conn.run_stream(f"mkdir -m 700 {remote_wheels} && mkdir -m 700 {bundle_dirs}",
                           log=log, timeout=30) != 0:
            raise RuntimeError("Could not stage remote wheel bundles")
        for product, bundle in bundles.items():
            for file in sorted(bundle.iterdir()):
                if file.is_file():
                    conn.put_file(file, f"{remote_wheels}/{product}/{file.name}")
        log(f"Transferred verified {config.runtime_profile} wheel bundles to remote master.")
        conn.put_file(script_path, remote_script, mode=0o700)
        conn.put_file(systemd_setup_path, remote_systemd_setup, mode=0o700)
        if config.login_mode == "sudo":
            command = f"sudo -S -p '' bash {remote_script} {remote_config}"
            sudo_password = config.ssh_password
        else:
            command = f"bash {remote_script} {remote_config}"
            sudo_password = None
        try:
            conn.put_text(remote_config, json.dumps(payload, indent=2), mode=0o600)
            rc = conn.run_stream(command, log=log, sudo_password=sudo_password, timeout=None)
        finally:
            # Also cover cancellation or an error before the bootstrap can consume the file.
            try:
                if conn.run_stream(f"rm -f -- {remote_config}", log=lambda _msg: None, timeout=15):
                    log("Warning: could not remove the temporary remote installer configuration.")
            except Exception as exc:
                log(f"Warning: remote configuration cleanup unavailable ({type(exc).__name__}).")

        result = {}
        try:
            raw_result = conn.read_text(remote_result)
            result = json.loads(raw_result) if raw_result.strip() else {}
        except Exception as exc:
            log(f"Warning: could not read remote result file: {exc}")

        profile_name = "".join(
            ch if ch.isascii() and (ch.isalnum() or ch in "._-") else "_"
            for ch in config.hostname
        ).strip("_") or "pbgui-master"
        ovpn_remote = result.get("ovpn_path") or f"/home/{config.target_user}/{profile_name}_client/{profile_name}.ovpn"
        qr_remote = result.get("totp_qr_path") or f"/home/{config.target_user}/GA-QR.txt"
        ovpn_local = artifact_dir / (Path(ovpn_remote).name or f"{profile_name}.ovpn")
        qr_local = artifact_dir / "GA-QR.txt"
        try:
            conn.get_file(ovpn_remote, ovpn_local)
            result["ovpn_local"] = str(ovpn_local)
            result["openvpn_cidr"] = config.openvpn_cidr
            log(f"Downloaded OpenVPN profile: {ovpn_local}")
        except Exception as exc:
            log(f"Warning: could not download OpenVPN profile: {exc}")
        try:
            conn.get_file(qr_remote, qr_local)
            result["totp_qr_local"] = str(qr_local)
            log("Received TOTP QR text for inline display.")
        except Exception as exc:
            log(f"Warning: could not download TOTP QR text: {exc}")

        conn.run_stream(f"rm -f {remote_script} {remote_systemd_setup} {remote_config} {remote_result} && rm -rf {remote_wheels}", log=lambda _msg: None, timeout=30)

        if rc != 0:
            raise RemoteInstallError(f"Remote bootstrap failed with exit code {rc}.", result=result)

    result.setdefault("vpn_url", f"http://{config.openvpn_gateway()}:{config.pbgui_port}/")
    result.setdefault("public_url", f"http://{config.remote_host}:{config.pbgui_port}/")
    result.setdefault("openvpn_cidr", config.openvpn_cidr)
    result["completed_at"] = int(time.time())
    return result
