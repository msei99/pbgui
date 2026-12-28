import glob
import ipaddress
import json
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
from datetime import datetime
from pathlib import Path, PurePath, PurePosixPath

import ansible_runner
import getpass
import paramiko

from backend.core.file_lock import advisory_file_lock
from backend.core.logging_helpers import append_managed_transcript_line, human_log as _log, rotate_managed_log_before_open
from backend.core.master_update_lock import acquire_master_update_lock, recover_orphaned_pb8_update_writer
from backend.core.passivbot_runtime import RUNTIME_PROFILES
from master.cluster_ssh_keys import ensure_local_cluster_ssh_material
from backend.core.pbgui_purefunc import load_ini, pb7dir, pb7venv, save_ini
from backend.services.vps_inventory_store import delete_inventory_path, mutate_inventory_json, write_inventory_json, write_versioned_inventory_json

PBGDIR = Path(__file__).resolve().parents[2]
SERVICE = "VPSManager"


MASTER_COMMANDS = frozenset({
    "master-install-rustup", "master-reboot", "master-switch-pb7-branch",
    "master-switch-pbgui-branch", "master-update-linux", "master-update-pb",
    "master-update-pb7", "master-update-pb8", "master-update-pb9",
    "master-update-pbgui", "master-update-pbgui-pb8",
})
VPS_COMMANDS = frozenset({
    "vps-cleanup", "vps-migrate-systemd", "vps-purge-install", "vps-reboot",
    "vps-switch-pb7-branch", "vps-switch-pbgui-branch", "vps-update",
    "vps-update-pb", "vps-update-pb7", "vps-update-pb8", "vps-update-pb9",
    "vps-update-pbgui", "vps-update-pbgui-pb8",
})
# Only internal config, deployment and remote-master routing may add these.
VPS_RUNNER_COMMANDS = VPS_COMMANDS | {
    "vps-apply-config", "vps-deploy-logging", "vps-update-pb7-pb8",
    "vps-update-pbgui-pb7-pb8", "vps-update-runtime", "vps-update-pbgui-runtime",
    "master-update-pb", "master-update-pbgui", "master-update-pbgui-pb8", "master-update-pb9",
}


def _playbook_path(command: str, allowed: frozenset[str]) -> str:
    """Bind the accepted action to one project playbook before changing task state."""
    if not isinstance(command, str) or command not in allowed:
        raise ValueError("Unsupported playbook command.")
    directory = Path(PBGDIR) / "playbooks"
    path = directory / f"{command}.yml"
    if directory.is_symlink() or path.is_symlink():
        raise ValueError("Playbook must not be a symbolic link.")
    return str(path)


def _runtime_profile_after_update(profile: str, command: str) -> str:
    """Preserve all installed generations when an explicit runtime install succeeds."""
    products = set(profile.split('_')) if profile in RUNTIME_PROFILES else {'pb7'}
    product = {'vps-update-pb7': 'pb7', 'vps-update-pb': 'pb7',
               'vps-update-pb8': 'pb8', 'vps-update-pbgui-pb8': 'pb8',
               'vps-update-pb9': 'pb9'}.get(command)
    if product:
        products.add(product)
    return '_'.join(sorted(products))
PB7DIR = pb7dir()
PB7VENV = pb7venv()
TASK_LOG_HISTORY_DEFAULT = 10
VPS_LOG_ROOT = PBGDIR / "data" / "logs" / "vps-manager"
VPS_INVENTORY_DENYLIST = frozenset({
    "coinmarketcap_api_key",
    "user_pw",
    "initial_root_pw",
    "root_pw",
    "user_sudo",
    "user_sudo_pw",
    "private_key_user",
    "private_key_file",
})


def _vps_hosts_root() -> Path:
    """Return the canonical VPS inventory root."""
    return (Path(PBGDIR) / "data" / "vpsmanager" / "hosts").resolve(strict=False)


def _validate_vps_hostname(value) -> str:
    """Return a hostname which maps to exactly one inventory child directory."""
    hostname = str(value or "").strip()
    if (not hostname or len(hostname) > 255 or hostname in {".", ".."}
            or "/" in hostname or "\\" in hostname or "\x00" in hostname
            or any(ord(char) < 32 or ord(char) == 127 for char in hostname)):
        raise ValueError("Hostname contains invalid characters.")
    root = _vps_hosts_root()
    candidate = (root / hostname).resolve(strict=False)
    if candidate.parent != root:
        raise ValueError("Hostname escapes the VPS inventory directory.")
    return hostname


def _vps_host_path(value) -> Path:
    """Return the canonical inventory path for a validated VPS hostname."""
    return (_vps_hosts_root() / _validate_vps_hostname(value)).resolve(strict=False)


def _strict_ssh_client() -> paramiko.SSHClient:
    """Return a Paramiko client which only accepts known SSH host keys."""
    client = paramiko.SSHClient()
    client.load_system_host_keys()
    client.set_missing_host_key_policy(paramiko.RejectPolicy())
    return client


def _ansible_envvars() -> dict[str, str]:
    envvars = dict(os.environ)
    candidate_bins = [
        Path(sys.executable).parent,
        Path(sys.executable).resolve().parent,
        PBGDIR.parent / "venv_pbgui" / "bin",
        PBGDIR.parent / "venv_pbgui312" / "bin",
    ]
    ansible_bin = None
    for candidate in candidate_bins:
        if (candidate / "ansible-playbook").exists():
            ansible_bin = candidate
            break
    if ansible_bin is None:
        resolved = shutil.which("ansible-playbook")
        if not resolved:
            return envvars
        ansible_bin = Path(resolved).parent
    ansible_bin_str = str(ansible_bin)
    current_path = envvars.get("PATH", "")
    path_parts = current_path.split(os.pathsep) if current_path else []
    if ansible_bin_str not in path_parts:
        envvars["PATH"] = ansible_bin_str + (os.pathsep + current_path if current_path else "")
    return envvars


def _cluster_sync_extra_vars() -> dict[str, str]:
    """Return local Cluster Sync key material for remote PBGui update tasks."""

    try:
        material = ensure_local_cluster_ssh_material(PBGDIR, role="master")
    except Exception as exc:
        _log(SERVICE, f"Could not prepare Cluster Sync SSH key for VPS update: {exc}", level="WARNING")
        return {}
    return {
        "cluster_sync_source_node_id": str(material.get("node_id") or ""),
        "cluster_sync_source_public_key": str(material.get("public_key") or ""),
    }


def _register_vps_cluster_node(hostname: str) -> dict:
    """Register one successful VPS setup as a local Cluster node candidate."""

    host = str(hostname or "").strip()
    if not host:
        return {"ok": False, "changed": False, "error": "Hostname is required."}
    try:
        from api import cluster

        result = cluster.apply_bootstrap_node(host, session=None)
    except Exception as exc:
        detail = getattr(exc, "detail", None) or str(exc)
        _log(SERVICE, f"Could not add {host} to Cluster: {detail}", level="WARNING")
        return {"ok": False, "changed": False, "error": str(detail)}
    if result.get("changed"):
        _log(SERVICE, f"Added {host} as Cluster node candidate", level="INFO")
    return result


def _command_updates_pbgui(command: str | None) -> bool:
    """Return True for playbooks that update or install PBGui files."""

    return str(command or "") in {
        "vps-setup",
        "vps-update-pbgui",
        "vps-update-pb",
        "vps-update-pbgui-pb8",
        "vps-update-pbgui-pb7-pb8",
        "vps-update-pbgui-runtime",
        "vps-switch-pbgui-branch",
    }


def strip_ansi(text: str) -> str:
    ansi_escape = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
    return ansi_escape.sub("", text or "")


def _ini_truthy(value) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _task_log_history_limit() -> int:
    raw_value = str(load_ini("vps_manager", "task_log_history") or "").strip()
    if not raw_value:
        return TASK_LOG_HISTORY_DEFAULT
    try:
        return max(int(raw_value), 0)
    except ValueError:
        return TASK_LOG_HISTORY_DEFAULT


def _task_log_stem(task_name: str | None, fallback: str) -> str:
    raw_value = str(task_name or fallback or "").strip().lower()
    normalized = re.sub(r"[^a-z0-9_-]+", "-", raw_value).strip("-")
    return normalized or fallback


def _set_vps_monitor_enabled(hostname: str, *, enabled: bool) -> None:
    hostname = str(hostname or "").strip()
    if not hostname:
        return
    current = str(load_ini("vps_monitor", "enabled_hosts") or "")
    hosts = {item.strip() for item in current.split(",") if item.strip()}
    if enabled:
        hosts.add(hostname)
    else:
        hosts.discard(hostname)
    save_ini("vps_monitor", "enabled_hosts", ",".join(sorted(hosts)))


def _coerce_bool(value) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


SAFE_VPS_INSTALL_PATH_RE = re.compile(r"[A-Za-z0-9._~/-]+")


def _valid_ipv4_or_cidr(value: str) -> bool:
    """Only allow individual IPv4 addresses or numeric IPv4 CIDR prefixes."""
    if not isinstance(value, str) or not re.fullmatch(r"[0-9.]+(?:/[0-9]{1,2})?", value):
        return False
    try:
        ipaddress.IPv4Network(value, strict=False)
    except ValueError:
        return False
    return True


def _validated_firewall(enabled, port, sources) -> tuple[bool, int, str]:
    """Validate the complete rule set before replacing any existing firewall field."""
    if isinstance(enabled, str) and enabled.lower() in {"true", "false", "yes", "no", "on", "off", "1", "0"}:
        enabled = _coerce_bool(enabled)
    if type(enabled) is not bool:
        raise ValueError("Invalid firewall enabled flag.")
    if isinstance(port, str) and re.fullmatch(r"[0-9]{1,5}", port):
        port = int(port)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("Invalid firewall SSH port.")
    if isinstance(sources, str):
        sources = sources.split(",") if sources else []
    if not isinstance(sources, list):
        raise ValueError("Invalid firewall SSH source list.")
    validated = []
    for item in sources:
        if not isinstance(item, str) or not _valid_ipv4_or_cidr(item.strip(" ")):
            raise ValueError("Invalid firewall SSH source. Expected an IPv4 address or CIDR network.")
        validated.append(item.strip(" "))
    return enabled, port, ",".join(validated)


def _normalize_vps_install_dir(value: str | None, vps_user: str | None) -> str:
    """Accept absolute install paths or expand a home-relative path."""
    if value is None or value == "":
        return ""
    if not isinstance(value, str) or any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValueError("Install path contains invalid characters.")
    raw = value.strip().rstrip("/")
    if not raw or raw.startswith("//"):
        raise ValueError("Invalid install path.")
    user = str(vps_user or "").strip()
    home = f"/home/{user}" if user else str(Path.home())
    if raw.startswith("~/"):
        raw = f"{home}/{raw[2:]}"
    elif not raw.startswith("/"):
        raise ValueError("Install path must be absolute or start with '~/'.")
    if not SAFE_VPS_INSTALL_PATH_RE.fullmatch(raw):
        raise ValueError("Install path may only contain letters, numbers, '/', '.', '_', '-' and '~'.")
    if "." in raw.split("/") or ".." in raw.split("/"):
        raise ValueError("Install path cannot contain '.' or '..' path segments.")
    path = PurePosixPath(raw)
    normalized = str(path)
    if normalized == "/":
        raise ValueError("Install path cannot be '/'.")
    return normalized


def _install_dir_from_remote_pbgui_dir(remote_pbgui_dir: str | None, vps_user: str | None = None) -> str:
    """Validate the full remote path before deriving the Ansible install directory."""
    if vps_user and (not isinstance(vps_user, str) or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", vps_user)):
        raise ValueError("Invalid VPS user.")
    if remote_pbgui_dir is None or remote_pbgui_dir == "":
        remote_pbgui_dir = "software/pbgui"
    if not isinstance(remote_pbgui_dir, str):
        raise ValueError("Invalid remote PBGui directory.")
    if not remote_pbgui_dir.startswith(("/", "~/")):
        remote_pbgui_dir = "~/" + remote_pbgui_dir
    directory = _normalize_vps_install_dir(remote_pbgui_dir, vps_user)
    return _normalize_vps_install_dir(str(PurePosixPath(directory).parent), vps_user)


def _reject_ansible_templates(value) -> None:
    """Keep template syntax out of runner input, including nested overrides and keys."""
    if isinstance(value, str):
        if any(marker in value for marker in ("{{", "{%", "{#")):
            raise ValueError("VPS playbook input contains template syntax.")
    elif isinstance(value, dict):
        for key, item in value.items():
            _reject_ansible_templates(key)
            _reject_ansible_templates(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _reject_ansible_templates(item)


def _validated_vps_vars(values: dict) -> dict:
    """Check the final merged variables before creating logs or starting a task."""
    _reject_ansible_templates(values)
    if "firewall_ssh_ips" in values:
        enabled, port, sources = _validated_firewall(
            values["firewall"], values["firewall_ssh_port"], values["firewall_ssh_ips"]
        )
        values.update(firewall=enabled, firewall_ssh_port=port, firewall_ssh_ips=sources.split(",") if sources else [])
    if "install_dir" in values:
        directory = _normalize_vps_install_dir(values["install_dir"], values["user"])
        if not directory:
            raise ValueError("Missing VPS install directory.")
        values["install_dir"] = directory
    return values


def _task_log_path(base_dir: Path, task_name: str | None, fallback: str) -> Path:
    return base_dir / f"{_task_log_stem(task_name, fallback)}.log"


def _task_run_log_path(base_dir: Path, task_name: str | None, run_id: str | None, fallback: str) -> Path:
    stem = _task_log_stem(task_name, fallback)
    clean_run_id = re.sub(r"[^a-z0-9_-]+", "-", str(run_id or "").strip().lower()).strip("-")
    if not clean_run_id:
        return _task_log_path(base_dir, task_name, fallback)
    return base_dir / f"{stem}--{clean_run_id}.log"


def _task_log_header(*, task_name: str | None, fallback: str, target: str) -> str:
    started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    command = _task_log_stem(task_name, fallback)
    return (
        f"=== PLAYBOOK RUN START {started_at} ===\n"
        f"Target: {target}\n"
        f"Task: {command}\n"
        "========================================\n"
    )


def _rotated_task_log_path(path: Path, index: int) -> Path:
    return path.with_name(f"{path.name}.{index}")


def _rotate_task_log(path: Path, history_count: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if history_count <= 0:
        path.unlink(missing_ok=True)
        return
    _rotated_task_log_path(path, history_count).unlink(missing_ok=True)
    for index in range(history_count - 1, 0, -1):
        src = _rotated_task_log_path(path, index)
        dst = _rotated_task_log_path(path, index + 1)
        if src.exists():
            src.replace(dst)
    if path.exists():
        path.replace(_rotated_task_log_path(path, 1))


def _prepare_runner_private_data_dir(base_dir: Path, run_id: str | None = None) -> Path:
    private_dir = base_dir / "tmp"
    if run_id:
        private_dir = private_dir / str(run_id)
    shutil.rmtree(private_dir, ignore_errors=True)
    private_dir.mkdir(parents=True, exist_ok=True)
    return private_dir


def _cleanup_runner_private_data_dir(private_data_dir) -> None:
    if private_data_dir:
        shutil.rmtree(str(private_data_dir), ignore_errors=True)


class VPS:
    def __init__(self):
        self._hostname = None
        self.path = None
        self.privat_data_dir = None
        self.ip = None
        self.root_pw = None
        self.initial_root_pw = None
        self.user = getpass.getuser()
        self.user_pw = None
        self.private_key_user = None
        self.private_key_file = None
        self.user_sudo = None
        self.user_sudo_pw = None
        self.init_methode = "root"
        self.remove_user = False
        self.swap = "2G"
        self.last_init = None
        self.last_setup = None
        self.last_update = None
        self.init_status = None
        self.setup_status = None
        self.update_status = None
        self.command = "unknown"
        self.command_text = "unknown"
        self.command_run_id = None
        self.reboot = False
        self.init_log = ""
        self.setup_log = ""
        self.update_log = ""
        self.firewall = True
        self.firewall_ssh_port = 22
        self.firewall_ssh_ips = ""
        self.logfilename = None
        self.logfile = None
        self.logsize = 50
        self.remote_pbgui_dir = None
        self.runtime_profile = "pb7"
        self._inventory_revision = 0
        self._inventory_snapshot = None

    @property
    def hostname(self):
        return self._hostname

    @hostname.setter
    def hostname(self, new_hostname):
        self._hostname = _validate_vps_hostname(new_hostname)
        self.path = _vps_host_path(self._hostname)

    def _task_log_path(self, task_name: str | None = None, fallback: str = "vps-update") -> Path:
        base_dir = VPS_LOG_ROOT / "hosts" / self.hostname
        return _task_run_log_path(base_dir, task_name or self.command, self.command_run_id, fallback)

    def _task_log_alias_path(self, task_name: str | None = None, fallback: str = "vps-update") -> Path:
        base_dir = VPS_LOG_ROOT / "hosts" / self.hostname
        return _task_log_path(base_dir, task_name or self.command, fallback)

    def _rotate_task_log(self, task_name: str | None = None, fallback: str = "vps-update") -> None:
        rotate_managed_log_before_open(self._task_log_alias_path(task_name, fallback), "vps_manager_runs")

    def _append_task_log(self, dump: str, *, task_name: str | None = None, fallback: str, buffer_attr: str) -> None:
        log = self._task_log_path(task_name, fallback)
        alias_log = self._task_log_alias_path(task_name, fallback)
        append_managed_transcript_line(log, dump, "vps_manager_runs")
        try:
            if log != alias_log:
                with advisory_file_lock(log), advisory_file_lock(alias_log):
                    shutil.copyfile(log, alias_log)
        except Exception as exc:
            _log(SERVICE, f"Could not update task log alias: {exc}", level="WARNING", meta={"operation": "copy_task_log_alias", "host": self.hostname, "task": task_name or self.command})
        setattr(self, buffer_attr, getattr(self, buffer_attr) + dump)

    def _start_task_log(self, task_name: str | None = None, fallback: str = "vps-update") -> None:
        log = self._task_log_path(task_name, fallback)
        alias_log = self._task_log_alias_path(task_name, fallback)
        log.parent.mkdir(parents=True, exist_ok=True)
        header = _task_log_header(task_name=task_name or self.command, fallback=fallback, target=str(self.hostname or "unknown"))
        rotate_managed_log_before_open(log, "vps_manager_runs")
        with advisory_file_lock(log):
            with open(log, "w", encoding="utf-8") as logfile:
                logfile.write(header)
        try:
            if log != alias_log:
                rotate_managed_log_before_open(alias_log, "vps_manager_runs")
                with advisory_file_lock(log), advisory_file_lock(alias_log):
                    shutil.copyfile(log, alias_log)
        except Exception as exc:
            _log(SERVICE, f"Could not initialize task log alias: {exc}", level="WARNING", meta={"operation": "copy_task_log_alias", "host": self.hostname, "task": task_name or self.command})

    def load(self, file_path):
        with open(file_path, "r", encoding="utf-8") as handle:
            config = json.load(handle)
        self.apply_config(config, file_path)

    def apply_config(self, config, file_path):
        """Apply an already parsed host inventory file to this VPS."""
        try:
            self._inventory_revision = max(int(config.get("_revision") or 0), 0)
        except (TypeError, ValueError):
            self._inventory_revision = 0
        self._inventory_snapshot = {
            key: value
            for key, value in config.items()
            if key != "_revision" and key not in VPS_INVENTORY_DENYLIST
        }
        if "_hostname" in config:
            self.hostname = config["_hostname"] or Path(file_path).stem
        if "ip" in config:
            self.ip = config["ip"]
        if "user" in config:
            self.user = config["user"]
        if "swap" in config:
            self.swap = config["swap"]
        if "last_setup" in config:
            self.last_setup = config["last_setup"]
        if "last_init" in config:
            self.last_init = config["last_init"]
        if "last_update" in config:
            self.last_update = config["last_update"]
        if "setup_status" in config:
            self.setup_status = config["setup_status"]
        if "init_status" in config:
            self.init_status = config["init_status"]
        if "update_status" in config:
            self.update_status = config["update_status"]
        if "firewall" in config:
            self.firewall = config["firewall"]
        if "firewall_ssh_port" in config:
            self.firewall_ssh_port = config["firewall_ssh_port"]
        if "firewall_ssh_ips" in config:
            self.firewall_ssh_ips = config["firewall_ssh_ips"]
        if "command" in config:
            self.command = config["command"]
        if "command_text" in config:
            self.command_text = config["command_text"]
        if "command_run_id" in config:
            self.command_run_id = config["command_run_id"]
        if "init_methode" in config:
            self.init_methode = config["init_methode"]
        if "remove_user" in config:
            self.remove_user = config["remove_user"]
        if "private_key_user" in config:
            self.private_key_user = config["private_key_user"]
        if "private_key_file" in config:
            self.private_key_file = config["private_key_file"]
        if "remote_pbgui_dir" in config:
            _install_dir_from_remote_pbgui_dir(config["remote_pbgui_dir"], self.user)
            self.remote_pbgui_dir = config["remote_pbgui_dir"]
        if str(config.get("runtime_profile") or "").strip().lower() in RUNTIME_PROFILES:
            self.runtime_profile = str(config["runtime_profile"]).strip().lower()

    def is_vps_in_hosts(self):
        hosts = Path("/etc/hosts")
        if hosts.exists():
            with open(hosts, "r", encoding="utf-8") as handle:
                for line in handle:
                    found = re.search(f"^{self.ip}[ \t]+{self.hostname}$", line)
                    if found:
                        return True
        return False

    def fetch_vps_ip_from_hosts(self):
        hosts = Path("/etc/hosts")
        if hosts.exists():
            with open(hosts, "r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    found = re.search(rf"^(\S+)[ \t]+{re.escape(self.hostname)}$", line)
                    if found:
                        return found.group(1)
        return None

    def install_ssh_key(self):
        ssh_dir = Path.home() / ".ssh"
        pubkey_path = ssh_dir / "id_ed25519.pub"
        privkey_path = ssh_dir / "id_ed25519"
        ssh_dir.mkdir(mode=0o700, exist_ok=True)

        if not pubkey_path.exists() or not privkey_path.exists():
            _log(SERVICE, "No SSH key found - generating a new ed25519 key pair...", level="INFO")
            try:
                subprocess.run(
                    [
                        "ssh-keygen",
                        "-t",
                        "ed25519",
                        "-C",
                        f"{self.user}@{self.hostname}",
                        "-f",
                        str(privkey_path),
                        "-N",
                        "",
                    ],
                    check=True,
                )
                _log(SERVICE, f"SSH key generated: {pubkey_path}", level="INFO")
            except Exception as exc:
                _log(SERVICE, f"Failed to generate SSH key: {exc}", level="ERROR")
                return
        else:
            _log(SERVICE, f"Found existing SSH key: {pubkey_path}", level="INFO")

        if not self.user_pw:
            _log(SERVICE, "Password is required to install the SSH key.", level="ERROR")
            return

        target = f"{self.user}@{self.hostname}"
        _log(SERVICE, f"Installing SSH key to {target}...", level="INFO")
        try:
            # Pass the password through a dedicated descriptor, never argv or the environment.
            password = (self.user_pw + "\n").encode("utf-8")
            read_fd, write_fd = os.pipe()
            try:
                with os.fdopen(write_fd, "wb") as writer:
                    if len(password) > os.fpathconf(write_fd, "PC_PIPE_BUF"):
                        raise ValueError("SSH password exceeds pipe limit")
                    writer.write(password)
                result = subprocess.run(
                    ["sshpass", "-d", str(read_fd), "ssh-copy-id", "-o", "StrictHostKeyChecking=yes", target],
                    pass_fds=(read_fd,), capture_output=True, text=True,
                )
            finally:
                os.close(read_fd)
            if result.returncode == 0:
                _log(SERVICE, f"SSH key successfully installed to {target}", level="INFO")
            else:
                _log(SERVICE, f"Failed to install SSH key (exit {result.returncode}).", level="WARNING")
        except FileNotFoundError:
            _log(SERVICE, "ssh-copy-id or sshpass is not installed on this machine.", level="ERROR")
        except Exception as exc:
            _log(SERVICE, f"Unexpected error: {exc}", level="ERROR")

    def can_login_ssh(self, timeout: int = 5) -> bool:
        if not all([self.ip, self.user]):
            _log(SERVICE, "Missing SSH credentials (IP or username).", level="WARNING")
            return False

        ssh = _strict_ssh_client()

        try:
            _log(SERVICE, f"Trying SSH connection to {self.user}@{self.ip} with key authentication...", level="INFO")
            ssh.connect(
                hostname=self.ip,
                username=self.user,
                timeout=timeout,
                banner_timeout=timeout,
                auth_timeout=timeout,
                allow_agent=True,
                look_for_keys=True,
            )
            _log(SERVICE, f"Successfully connected to {self.user}@{self.ip} using key authentication", level="INFO")
            ssh.close()
            return True
        except paramiko.AuthenticationException:
            _log(SERVICE, f"Key authentication failed for {self.user}@{self.ip}. Trying password login...", level="WARNING")
        except paramiko.SSHException as exc:
            if "No authentication methods available" in str(exc):
                _log(SERVICE, "Key login not available, will try password", level="WARNING")
            else:
                _log(SERVICE, f"SSH error: {exc}", level="WARNING")
                ssh.close()
                return False
        except Exception as exc:
            _log(SERVICE, f"Unexpected error: {exc}", level="ERROR")
            ssh.close()
            return False

        _log(SERVICE, f"Trying SSH connection to {self.user}@{self.ip} with password authentication...", level="INFO")
        if getattr(self, "user_pw", None):
            _log(SERVICE, f"Using password authentication for {self.user}@{self.ip}", level="INFO")
            try:
                ssh.connect(
                    hostname=self.ip,
                    username=self.user,
                    password=self.user_pw,
                    timeout=timeout,
                    banner_timeout=timeout,
                    auth_timeout=timeout,
                    allow_agent=False,
                    look_for_keys=False,
                )
                _log(SERVICE, f"Successfully connected to {self.user}@{self.ip} using password", level="INFO")
                try:
                    _log(SERVICE, f"Installing SSH key for {self.user}@{self.ip}...", level="INFO")
                    self.install_ssh_key()
                    _log(SERVICE, "SSH key installed successfully", level="INFO")
                except Exception as exc:
                    _log(SERVICE, f"Failed to install SSH key: {exc}", level="WARNING")
                ssh.close()
                return True
            except paramiko.AuthenticationException:
                _log(SERVICE, f"Password authentication failed for {self.user}@{self.ip}.", level="ERROR")
            except (paramiko.SSHException, socket.timeout) as exc:
                _log(SERVICE, f"SSH error while connecting with password: {exc}", level="WARNING")
            except Exception as exc:
                _log(SERVICE, f"Unexpected error during password login: {exc}", level="ERROR")
        else:
            _log(SERVICE, "No password provided; cannot fallback to password login.", level="WARNING")

        ssh.close()
        _log(SERVICE, f"SSH session to {self.ip} closed.", level="DEBUG")
        return False

    def fetch_vps_info(self):
        """Read active swap without turning SSH or command failures into zero swap."""
        ssh = None
        try:
            if not self.ip or not self.user:
                raise ValueError("Missing VPS IP or username.")
            ssh = _strict_ssh_client()
            ssh.connect(self.ip, username=self.user, password=self.user_pw, timeout=5)
            stdin, stdout, stderr = ssh.exec_command("LC_ALL=C swapon --show --noheadings --raw", timeout=10)
            del stdin
            output = stdout.read().decode().strip()
            if stdout.channel.recv_exit_status() != 0:
                raise ValueError("Could not read active swap on the VPS.")
            del stderr
            swap_size = "0"
            for line in output.splitlines():
                fields = line.split()
                if fields and fields[0] == "/swapfile":
                    if len(fields) < 3:
                        raise ValueError("Invalid swap information returned by VPS.")
                    swap_size = fields[2]
                    break
            return {"swap": swap_size}
        except Exception as exc:
            _log(SERVICE, f"Failed to read swap on VPS {self.hostname}: {exc}", level="WARNING")
            raise
        finally:
            if ssh is not None:
                ssh.close()

    def write_vps_firewall_info(self) -> bool:
        if not self.ip or not self.user:
            _log(SERVICE, "Missing VPS IP or username.", level="WARNING")
            return False
        try:
            ssh = _strict_ssh_client()
            ssh.connect(self.ip, username=self.user, password=self.user_pw, timeout=5)
            sftp = ssh.open_sftp()
            try:
                remote_dirs = []
                for item in (self.remote_pbgui_dir, "software/pbgui", "pbgui"):
                    value = str(item or "").strip().rstrip("/")
                    if value and value not in remote_dirs:
                        remote_dirs.append(value)
                remote_path = ""
                content = ""
                for remote_dir in remote_dirs:
                    candidate = f"{remote_dir}/pbgui.ini"
                    try:
                        with sftp.file(candidate, mode="r") as config_file:
                            content = config_file.read().decode()
                        remote_path = candidate
                        if remote_dir != self.remote_pbgui_dir:
                            self.remote_pbgui_dir = remote_dir
                        break
                    except FileNotFoundError:
                        continue
                if not remote_path:
                    _log(SERVICE, f"pbgui.ini not found on VPS {self.hostname} ({self.ip})", level="WARNING")
                    return False

                script = f"""python3 - <<'PY'
import configparser
import os
import tempfile

path = {json.dumps(remote_path)}
updates = {{
    'enabled': {json.dumps('true' if self.firewall else 'false')},
    'ssh_port': {json.dumps(str(self.firewall_ssh_port or 22))},
    'ssh_ips': {json.dumps(str(self.firewall_ssh_ips or '').strip())},
}}

config = configparser.ConfigParser()
config.read(path)
if not config.has_section('firewall'):
    config.add_section('firewall')
for key, value in updates.items():
    config.set('firewall', key, value)

directory = os.path.dirname(path) or '.'
fd, tmp = tempfile.mkstemp(prefix='.pbgui.ini.', suffix='.tmp', dir=directory, text=True)
try:
    with os.fdopen(fd, 'w') as handle:
        config.write(handle)
    os.replace(tmp, path)
except Exception:
    try:
        os.unlink(tmp)
    except OSError:
        pass
    raise
PY"""
                stdin, stdout, stderr = ssh.exec_command(script, timeout=10)
                del stdin
                rc = stdout.channel.recv_exit_status()
                if rc != 0:
                    error = stderr.read().decode(errors="ignore").strip()
                    _log(SERVICE, f"Remote firewall config write failed on {self.hostname}: {error or rc}", level="WARNING")
                    return False
                return True
            finally:
                try:
                    sftp.close()
                finally:
                    ssh.close()
        except Exception as exc:
            _log(SERVICE, f"Failed to write firewall settings to pbgui.ini on {self.hostname}: {exc}", level="WARNING")
            return False

    def fetch_ufw_settings(self, timeout: int = 5) -> tuple:
        allowed_ips = []
        fw_enabled = False
        if not all([self.ip, self.user, self.user_pw]):
            _log(SERVICE, "Missing SSH credentials (IP, username, or sudo password).", level="WARNING")
            return fw_enabled, ""

        ssh = _strict_ssh_client()
        try:
            _log(SERVICE, f"Connecting to {self.user}@{self.ip} to fetch UFW settings...", level="INFO")
            ssh.connect(
                hostname=self.ip,
                username=self.user,
                password=self.user_pw,
                timeout=timeout,
                banner_timeout=timeout,
                auth_timeout=timeout,
                look_for_keys=False,
                allow_agent=False,
            )

            command = "LANG=C sudo -S -p '' ufw status"
            stdin, stdout, stderr = ssh.exec_command(command, timeout=timeout, get_pty=True)
            stdin.write(self.user_pw + "\n")
            stdin.flush()
            output = stdout.read().decode(errors="ignore")
            errors = stderr.read().decode(errors="ignore")
            errors = re.sub(r"\[sudo\] password for .*?:\s*", "", errors).strip()

            _log(SERVICE, f"Raw UFW output: {output}", level="DEBUG")
            if errors:
                _log(SERVICE, f"Raw errors from UFW command: {errors}", level="WARNING")

            if any(
                err in errors.lower()
                for err in [
                    "incorrect password",
                    "sorry, try again",
                    "no password was provided",
                    "a password is required",
                    "1 incorrect password attempt",
                ]
            ):
                _log(SERVICE, "Wrong sudo password provided.", level="ERROR")
                ssh.close()
                return fw_enabled, ""

            if re.search(r"Status:\s+active", output, re.IGNORECASE):
                fw_enabled = True
            else:
                _log(SERVICE, "Firewall is disabled!", level="WARNING")

            preferred_port = int(self.firewall_ssh_port or 22)
            detected_port = None
            rules: list[tuple[int, str]] = []
            pattern = re.compile(r"^(\d+)(?:/tcp)?(?:\s+\(v6\))?\s+ALLOW(?:\s+IN)?\s+(.+)$", re.IGNORECASE)
            for line in output.splitlines():
                line = line.strip()
                match = pattern.search(line)
                if match:
                    try:
                        port = int(match.group(1))
                    except Exception:
                        continue
                    source = match.group(2).strip()
                    if source:
                        rules.append((port, source))

            matching_rules = [item for item in rules if item[0] == preferred_port] or rules
            if matching_rules:
                detected_port = matching_rules[0][0]
            for port, source in matching_rules:
                if detected_port is not None and port != detected_port:
                    continue
                source_lower = source.lower()
                if "(v6)" in source_lower:
                    continue
                if source_lower == "anywhere" or source_lower == "0.0.0.0/0":
                    allowed_ips = []
                    _log(SERVICE, "SSH is open to any IP!", level="WARNING")
                    break
                ip = source.split()[0].strip()
                if ip and ip not in allowed_ips:
                    allowed_ips.append(ip)

            _, self.firewall_ssh_port, _ = _validated_firewall(
                fw_enabled, detected_port if detected_port is not None else self.firewall_ssh_port, allowed_ips
            )
            _log(SERVICE, f"Firewall enabled: {fw_enabled}, SSH port: {self.firewall_ssh_port}, Allowed SSH IPs: {allowed_ips}", level="INFO")
        except ValueError:
            _log(SERVICE, "Rejected invalid UFW settings.", level="WARNING")
            raise
        except paramiko.AuthenticationException:
            _log(SERVICE, f"SSH authentication failed for {self.user}@{self.ip}.", level="ERROR")
        except (paramiko.SSHException, socket.timeout) as exc:
            _log(SERVICE, f"SSH connection error: {exc}", level="WARNING")
        except Exception as exc:
            _log(SERVICE, f"Unexpected error: {exc}", level="ERROR")
        finally:
            ssh.close()
            _log(SERVICE, f"SSH session to {self.ip} closed.", level="DEBUG")

        return fw_enabled, ",".join(allowed_ips)

    def is_vps_ssh_open(self):
        if not self.ip:
            return False
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(0.5)
        try:
            result = sock.connect_ex((self.ip, 22))
            return result == 0
        finally:
            sock.close()

    def has_init_parameters(self):
        if self.ip and self.user and self.user_pw and self.root_pw and self.initial_root_pw:
            return True
        if self.ip and self.user and self.user_pw and self.private_key_user and self.private_key_file:
            return True
        if self.ip and self.user and self.user_pw and self.user_sudo and self.user_sudo_pw:
            return True
        return False

    def has_setup_parameters(self):
        return bool(self.hostname and self.user and self.user_pw and self.swap)

    def has_user_pw(self):
        return bool(self.user_pw)

    def is_initialized(self):
        return self.init_status == "successful"

    def init_event_handler(self, event):
        if dump := event.get("stdout"):
            self._append_task_log(dump, task_name="vps-init", fallback="vps-init", buffer_attr="init_log")

    def setup_event_handler(self, event):
        if dump := event.get("stdout"):
            self._append_task_log(dump, task_name="vps-setup", fallback="vps-setup", buffer_attr="setup_log")

    def update_event_handler(self, event, *, run_id=None):
        """Ignore delayed log events after their update run has been superseded."""
        if run_id is not None and self.command_run_id != run_id:
            return
        if dump := event.get("stdout"):
            self._append_task_log(dump, task_name=self.command, fallback="vps-update", buffer_attr="update_log")

    def remove_init_log(self):
        self._rotate_task_log(task_name="vps-init", fallback="vps-init")
        self._start_task_log(task_name="vps-init", fallback="vps-init")

    def remove_setup_log(self):
        self._rotate_task_log(task_name="vps-setup", fallback="vps-setup")
        self._start_task_log(task_name="vps-setup", fallback="vps-setup")

    def remove_update_log(self):
        self._rotate_task_log(task_name=self.command, fallback="vps-update")
        self._start_task_log(task_name=self.command, fallback="vps-update")

    def init_status_handler(self, status_data, runner_config):
        del runner_config
        self.init_status = status_data["status"]

    def setup_status_handler(self, status_data, runner_config):
        del runner_config
        self.setup_status = status_data["status"]

    def update_status_handler(self, status_data, runner_config, *, run_id=None):
        """Ignore callbacks from a superseded update run."""
        del runner_config
        if run_id is not None and self.command_run_id != run_id:
            return
        self.update_status = status_data["status"]

    def init_finished(self, runner_config=None):
        del runner_config
        self.last_init = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self.save()
        shutil.rmtree(f"{self.path}/tmp", ignore_errors=True)

    def setup_finished(self, runner_config=None):
        del runner_config
        self.last_setup = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self.save()
        if str(self.setup_status or "") == "successful":
            try:
                _set_vps_monitor_enabled(self.hostname, enabled=True)
            except Exception as exc:
                _log(SERVICE, f"Could not enable VPS monitoring for {self.hostname}: {exc}", level="WARNING")
            try:
                _register_vps_cluster_node(self.hostname)
            except Exception as exc:
                _log(SERVICE, f"Could not register {self.hostname} as Cluster node candidate: {exc}", level="WARNING")
        shutil.rmtree(f"{self.path}/tmp", ignore_errors=True)

    def _persist_update_result(self, status, run_id, *, only_running=False, completed_at=None):
        """Patch only the matching persisted run under the inventory transaction lock."""
        path = self.path / f"{self.hostname}.json"
        saved = {}

        def complete(current):
            """Apply the terminal patch only while the persisted run still matches."""
            if not current or current.get("command_run_id") != run_id:
                return False, current
            if only_running and str(current.get("update_status") or "").lower() not in {"starting", "running"}:
                return False, current
            current["update_status"] = status
            current["last_update"] = completed_at or current.get("last_update") or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            if status == "successful":
                profile = str(current.get("runtime_profile") or "pb7")
                current["runtime_profile"] = _runtime_profile_after_update(profile, str(current.get("command") or ''))
            current["_revision"] = int(current.get("_revision") or 0) + 1
            saved.update(current)
            return True, current

        changed = mutate_inventory_json(Path(PBGDIR) / "data/vpsmanager", path, complete)
        if changed and self.command_run_id == run_id:
            self.apply_config(saved, str(path))
        return changed

    def update_finished(self, runner_config=None, private_data_dir=None, *, run_id=None):
        """Persist the actual runner result instead of a stale in-memory status."""
        if run_id is not None and self.command_run_id != run_id:
            _cleanup_runner_private_data_dir(private_data_dir)
            return
        terminal = str(getattr(runner_config, "status", "") or "").lower()
        if terminal in {"successful", "failed", "canceled", "timeout"}:
            self.update_status = terminal
        if run_id is not None:
            self._persist_update_result(
                self.update_status, run_id, completed_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            )
            _cleanup_runner_private_data_dir(private_data_dir or self.privat_data_dir or f"{self.path}/tmp")
            return
        self.last_update = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        if str(self.update_status or "") == "successful":
            profile = str(self.runtime_profile or "pb7")
            self.runtime_profile = _runtime_profile_after_update(profile, self.command)
        self.save()
        _cleanup_runner_private_data_dir(private_data_dir or self.privat_data_dir or f"{self.path}/tmp")

    def fetch_log_finished(self, runner_config=None):
        del runner_config
        shutil.rmtree(f"{self.path}/tmp", ignore_errors=True)
        self.load_log()

    def load_log(self):
        if self.logfilename:
            log = Path(f"{self.path}/{self.logfilename}")
            if log.exists():
                with open(log, "rb") as handle:
                    handle.seek(0, 2)
                    file_size = handle.tell()
                    start_pos = max(file_size - self.logsize * 1024, 0)
                    handle.seek(start_pos)
                    self.logfile = handle.read().decode("utf-8", errors="ignore")

    def get_init_log_text(self):
        return strip_ansi(self.init_log)

    def get_setup_log_text(self):
        return strip_ansi(self.setup_log)

    def get_update_log_text(self):
        candidates = [
            self._task_log_path(self.command, "vps-update"),
            self._task_log_alias_path(self.command, "vps-update"),
        ]
        for path in candidates:
            try:
                if path.exists():
                    return strip_ansi(path.read_text(encoding="utf-8", errors="ignore"))
            except Exception:
                continue
        return strip_ansi(self.update_log)

    def save(self):
        if self.hostname:
            self.path = _vps_host_path(self.hostname)
            file_path = self.path / f"{self.hostname}.json"
            # Never persist credentials or bootstrap secrets here. VPS passwords,
            # sudo credentials, and init private-key fields must stay session-only
            # in memory. Re-introducing them into host JSON would recreate the
            # security regression this module now guards against.
            config = {
                "_hostname": self.hostname,
                "ip": self.ip,
                "user": self.user,
                "swap": self.swap,
                "last_setup": self.last_setup,
                "last_init": self.last_init,
                "last_update": self.last_update,
                "setup_status": self.setup_status,
                "init_status": self.init_status,
                "update_status": self.update_status,
                "firewall": self.firewall,
                "firewall_ssh_port": self.firewall_ssh_port,
                "firewall_ssh_ips": self.firewall_ssh_ips,
                "command": self.command,
                "command_text": self.command_text,
                "command_run_id": self.command_run_id,
                "init_methode": self.init_methode,
                "remove_user": self.remove_user,
                "remote_pbgui_dir": self.remote_pbgui_dir,
                "runtime_profile": self.runtime_profile,
            }
            inventory_root = Path(PBGDIR) / "data" / "vpsmanager"
            saved = write_versioned_inventory_json(
                inventory_root,
                file_path,
                config,
                expected_revision=self._inventory_revision,
                preserve_on_conflict=("remote_pbgui_dir",),
                baseline=self._inventory_snapshot,
                deny_fields=VPS_INVENTORY_DENYLIST,
            )
            self._inventory_revision = saved["_revision"]
            for field, value in saved.items():
                if field not in {"_hostname", "_revision"} and hasattr(self, field):
                    setattr(self, field, value)
            self._inventory_snapshot = {
                key: value for key, value in saved.items() if key != "_revision"
            }

    def delete(self):
        vps_path = _vps_host_path(self.hostname)
        inventory_root = Path(PBGDIR) / "data" / "vpsmanager"
        delete_inventory_path(inventory_root, vps_path)


class VPSManager:
    def __init__(self):
        self.vpss = []
        self.path = Path(f"{PBGDIR}/data/vpsmanager/hosts")
        self.privat_data_dir = None
        self.last_update = None
        self.command = "unknown"
        self.command_text = "unknown"
        self.update_status = None
        self.update_log = ""
        self._master_update_lease = None
        self.find_vps()
        self.load_hostname()
        self.load_master()

    def _task_log_path(self, task_name: str | None = None, fallback: str = "master-update-pb") -> Path:
        return _task_log_path(VPS_LOG_ROOT / "master", task_name or self.command, fallback)

    def _rotate_task_log(self, task_name: str | None = None, fallback: str = "master-update-pb") -> None:
        rotate_managed_log_before_open(self._task_log_path(task_name, fallback), "vps_manager_runs")

    def _append_task_log(self, dump: str, *, task_name: str | None = None, fallback: str, buffer_attr: str) -> None:
        log = self._task_log_path(task_name, fallback)
        append_managed_transcript_line(log, dump, "vps_manager_runs")
        setattr(self, buffer_attr, getattr(self, buffer_attr) + dump)

    def _start_task_log(self, task_name: str | None = None, fallback: str = "master-update-pb") -> None:
        log = self._task_log_path(task_name, fallback)
        log.parent.mkdir(parents=True, exist_ok=True)
        header = _task_log_header(task_name=task_name or self.command, fallback=fallback, target="master")
        rotate_managed_log_before_open(log, "vps_manager_runs")
        with advisory_file_lock(log):
            with open(log, "w", encoding="utf-8") as logfile:
                logfile.write(header)

    def update_event_handler(self, event, *, command=None):
        if dump := event.get("stdout"):
            self._append_task_log(dump, task_name=command or self.command, fallback="master-update-pb", buffer_attr="update_log")

    def update_status_handler(self, status_data, runner_config):
        del runner_config
        self.update_status = status_data["status"]

    def update_finished(self, runner_config=None):
        del runner_config
        self.last_update = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self.save_master()
        shutil.rmtree(f"{PBGDIR}/data/vpsmanager/tmp", ignore_errors=True)

    def remove_update_log(self):
        self._rotate_task_log(task_name=self.command, fallback="master-update-pb")
        self._start_task_log(task_name=self.command, fallback="master-update-pb")

    def get_update_log_text(self):
        return strip_ansi(self.update_log)

    def list(self):
        return [vps.hostname for vps in self.vpss]

    def find_vps_by_hostname(self, hostname):
        for vps in self.vpss:
            if vps.hostname == hostname:
                return vps
        return None

    def find_vps(self):
        pattern = str(Path(f"{PBGDIR}/data/vpsmanager/hosts/*/*.json"))
        hosts = glob.glob(pattern, recursive=False)
        if hosts:
            for host in hosts:
                vps = VPS()
                try:
                    vps.load(host)
                except (OSError, ValueError, json.JSONDecodeError) as exc:
                    _log(SERVICE, f"Skipping invalid VPS inventory file {host}: {exc}", level="WARNING")
                    continue
                self.vpss.append(vps)
        if self.vpss:
            self.vpss.sort(key=lambda item: item.hostname)

    def add_vps(self):
        return VPS()

    def init_vps(self, vps: VPS, debug=False, auto_setup=False):
        ansible_extravars = _validated_vps_vars({
            "hostname": vps.hostname,
            "ip": vps.ip,
            "initial_root_pw": vps.initial_root_pw if vps.init_methode == "root" else vps.user_sudo_pw if vps.init_methode == "password" else "",
            "init_user": vps.private_key_user if vps.init_methode == "private_key" else vps.user_sudo if vps.init_methode == "password" else "root",
            "privatel_key_file": vps.private_key_file,
            "root_pw": vps.root_pw,
            "user": vps.user,
            "user_pw": vps.user_pw,
            "remove_user": vps.remove_user,
            "debug": debug,
        })
        vps.command = "vps-init"
        vps.command_text = "Initialize"
        vps.init_status = "starting"
        vps.setup_status = None
        vps.save()
        vps.privat_data_dir = _prepare_runner_private_data_dir(vps.path)
        vps.remove_init_log()
        vps.init_log = ""
        if debug:
            tags = "debug,all"
            verbosity = 3
        else:
            tags = None
            verbosity = 1

        def _on_init_finished(runner_config=None):
            vps.init_finished(runner_config)
            if auto_setup and getattr(vps, "init_status", None) == "successful":
                try:
                    self.setup_vps(vps, debug=debug)
                except Exception:
                    pass

        try:
            ansible_runner.run_async(
                playbook=_playbook_path("vps-init", frozenset({"vps-init"})),
                inventory=vps.hostname,
                extravars=ansible_extravars,
                quiet=True,
                envvars=_ansible_envvars(),
                tags=tags,
                verbosity=verbosity,
                private_data_dir=vps.privat_data_dir,
                event_handler=vps.init_event_handler,
                status_handler=vps.init_status_handler,
                finished_callback=_on_init_finished,
            )
        except Exception:
            shutil.rmtree(vps.privat_data_dir, ignore_errors=True)
            raise

    def setup_vps(self, vps: VPS, debug=False, extra_vars=None):
        ansible_extravars = {
            "hostname": vps.hostname,
            "user": vps.user,
            "user_pw": vps.user_pw,
            "swap_size": vps.swap,
            "firewall": vps.firewall,
            "firewall_ssh_port": vps.firewall_ssh_port,
            "firewall_ssh_ips": vps.firewall_ssh_ips,
            "debug": debug,
            "install_dir": _install_dir_from_remote_pbgui_dir(vps.remote_pbgui_dir, vps.user),
            "vps_logging_services": [],
            "runtime_profile": vps.runtime_profile,
        }
        ansible_extravars.update(_cluster_sync_extra_vars())
        if extra_vars:
            ansible_extravars.update(extra_vars)
        _validated_vps_vars(ansible_extravars)

        vps.command = "vps-setup"
        vps.command_text = "Setup VPS"
        vps.setup_status = "starting"
        vps.save()
        vps.privat_data_dir = _prepare_runner_private_data_dir(vps.path)
        vps.remove_setup_log()
        vps.setup_log = ""
        if debug:
            tags = "debug,all"
            verbosity = 3
        else:
            tags = None
            verbosity = 1
        try:
            ansible_runner.run_async(
                playbook=_playbook_path("vps-setup", frozenset({"vps-setup"})),
                inventory=vps.hostname,
                extravars=ansible_extravars,
                quiet=True,
                envvars=_ansible_envvars(),
                tags=tags,
                verbosity=verbosity,
                private_data_dir=vps.privat_data_dir,
                event_handler=vps.setup_event_handler,
                status_handler=vps.setup_status_handler,
                finished_callback=vps.setup_finished,
            )
        except Exception:
            shutil.rmtree(vps.privat_data_dir, ignore_errors=True)
            raise

    def update_vps(self, vps: VPS, debug=False, extra_vars=None, command=None, command_text=None):
        accepted_command = command if command is not None else vps.command
        playbook = _playbook_path(accepted_command, VPS_RUNNER_COMMANDS)
        ansible_extravars = {
            "hostname": vps.hostname,
            "user": vps.user,
            "user_pw": vps.user_pw,
            "swap_size": vps.swap,
            "firewall": vps.firewall,
            "firewall_ssh_port": vps.firewall_ssh_port,
            "firewall_ssh_ips": vps.firewall_ssh_ips,
            "reboot": vps.reboot,
            "debug": debug,
            "install_dir": _install_dir_from_remote_pbgui_dir(vps.remote_pbgui_dir, vps.user),
        }
        if _command_updates_pbgui(accepted_command):
            ansible_extravars.update(_cluster_sync_extra_vars())
        if extra_vars:
            ansible_extravars.update(extra_vars)

        reboot_requested = _coerce_bool(
            ansible_extravars.get("reboot_requested", ansible_extravars.get("reboot"))
        )
        ansible_extravars["reboot"] = reboot_requested
        ansible_extravars["reboot_requested"] = reboot_requested
        _validated_vps_vars(ansible_extravars)

        vps.command = accepted_command
        if command_text is not None:
            vps.command_text = command_text
        vps.update_status = "starting"
        vps.last_update = None
        vps.command_run_id = f"run-{int(datetime.now().timestamp() * 1000)}"
        accepted_run_id = vps.command_run_id
        vps.save()
        vps.privat_data_dir = _prepare_runner_private_data_dir(vps.path, vps.command_run_id)
        private_data_dir = vps.privat_data_dir
        vps.remove_update_log()
        vps.update_log = ""
        if debug:
            tags = "debug,all"
            verbosity = 3
        else:
            tags = None
            verbosity = 1

        try:
            ansible_runner.run_async(
                playbook=playbook,
                inventory=vps.hostname,
                extravars=ansible_extravars,
                quiet=True,
                envvars=_ansible_envvars(),
                tags=tags,
                verbosity=verbosity,
                private_data_dir=private_data_dir,
                event_handler=lambda event: vps.update_event_handler(event, run_id=accepted_run_id),
                status_handler=lambda status_data, runner_config: vps.update_status_handler(
                    status_data, runner_config, run_id=accepted_run_id,
                ),
                finished_callback=lambda runner_config=None: vps.update_finished(
                    runner_config,
                    private_data_dir=private_data_dir,
                    run_id=accepted_run_id,
                ),
            )
        except Exception:
            vps.update_status = "failed"
            vps.last_update = datetime.now().isoformat()
            vps.save()
            _cleanup_runner_private_data_dir(private_data_dir)
            raise

    def fetch_log(self, vps: VPS, debug=False):
        playbook = _playbook_path("vps-fetch-logfile", frozenset({"vps-fetch-logfile"}))
        ansible_extravars = _validated_vps_vars({
            "hostname": vps.hostname,
            "user": vps.user,
            "vps_dir": str(vps.path) + "/" + str(PurePath(vps.logfilename).parent),
            "logfile": vps.logfilename,
            "debug": debug,
            "install_dir": _install_dir_from_remote_pbgui_dir(vps.remote_pbgui_dir, vps.user),
        })
        vps.save()
        vps.privat_data_dir = _prepare_runner_private_data_dir(vps.path)
        if debug:
            tags = "debug,all"
            verbosity = 3
        else:
            tags = None
            verbosity = 1
        try:
            ansible_runner.run(
                playbook=playbook,
                inventory=vps.hostname,
                extravars=ansible_extravars,
                quiet=True,
                envvars=_ansible_envvars(),
                tags=tags,
                verbosity=verbosity,
                private_data_dir=vps.privat_data_dir,
                finished_callback=vps.fetch_log_finished,
            )
        except Exception:
            shutil.rmtree(vps.privat_data_dir, ignore_errors=True)
            raise

    def update_master(self, debug=False, sudo_pw=None, extra_vars=None, command=None, command_text=None):
        accepted_command = command if command is not None else self.command
        playbook = _playbook_path(accepted_command, MASTER_COMMANDS)
        _reject_ansible_templates(extra_vars)
        update_lease = acquire_master_update_lock(PBGDIR)
        try:
            self._master_update_lease = update_lease
            self.command = accepted_command
            if command_text is not None:
                self.command_text = command_text
            self.update_status = "starting"
            self.privat_data_dir = Path(f"{PBGDIR}/data/vpsmanager/tmp")
            self.privat_data_dir.mkdir(parents=True, exist_ok=True)
            self.remove_update_log()
            self.update_log = ""
            if self.command in {"master-update-pb8", "master-update-pbgui-pb8", "master-update-pb9"}:
                install_dir = Path(PBGDIR).expanduser().resolve(strict=False).parent
                if recover_orphaned_pb8_update_writer(install_dir):
                    self._append_task_log(
                        "[PBGui] Recovered orphaned PB8 update lock before starting the requested update.\n",
                        task_name=self.command,
                        fallback="master-update-pb",
                        buffer_attr="update_log",
                    )
            if debug:
                tags = "debug,all"
                verbosity = 3
            else:
                tags = None
                verbosity = 0 if accepted_command == "master-update-pbgui" else 1

            ansible_extravars = {
                "pbgdir": str(PBGDIR),
                "pb7dir": str(PB7DIR),
                "pb7venv": str(PurePath(PB7VENV).parents[1]),
                "user_pw": sudo_pw,
                "debug": debug,
            }
            if extra_vars:
                ansible_extravars.update(extra_vars)

            def _update_finished(runner_config=None):
                try:
                    self.update_finished(runner_config)
                finally:
                    update_lease.release()
                    if self._master_update_lease is update_lease:
                        self._master_update_lease = None

            ansible_runner.run_async(
                playbook=playbook,
                extravars=ansible_extravars,
                quiet=True,
                envvars=_ansible_envvars(),
                tags=tags,
                verbosity=verbosity,
                private_data_dir=self.privat_data_dir,
                event_handler=lambda event: self.update_event_handler(event, command=accepted_command),
                status_handler=self.update_status_handler,
                finished_callback=_update_finished,
            )
        except Exception:
            update_lease.release()
            if self._master_update_lease is update_lease:
                self._master_update_lease = None
            raise

    def load_hostname(self):
        self.hostname = load_ini("main", "pbname")
        if not self.hostname:
            self.hostname = platform.node()

    def load_master(self):
        self.path = Path(f"{PBGDIR}/data/vpsmanager")
        file_path = f"{self.path}/{self.hostname}.json"
        if Path(file_path).exists():
            with open(file_path, "r", encoding="utf-8") as handle:
                config = json.load(handle)
            if "last_update" in config:
                self.last_update = config["last_update"]
            if "update_status" in config:
                self.update_status = config["update_status"]
            if "command" in config:
                self.command = config["command"]
            if "command_text" in config:
                self.command_text = config["command_text"]

    def save_master(self):
        self.path = Path(f"{PBGDIR}/data/vpsmanager")
        file_path = self.path / f"{self.hostname}.json"
        config = {
            "last_update": self.last_update,
            "update_status": self.update_status,
            "command": self.command,
            "command_text": self.command_text,
        }
        write_inventory_json(self.path, file_path, config)
