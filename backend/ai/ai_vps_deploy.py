"""Read bounded, run-specific Ansible evidence without forwarding log text."""

import json
import re
from pathlib import Path

from backend.core.secure_files import read_regular_file_nofollow

SERVICE = "AIVpsDeploy"
TOOL = {
    "name": "get_vps_deploy_diagnostics",
    "description": "For VPS Manager deployments and Update Linux failures, read saved Ansible outcomes on this master. Pass hostname even if absent from page context. Defaults to latest run involving that host. Use deploy_id for a specific recent run. Never executes SSH or updates.",
    "schema": {"type": "object", "additionalProperties": False, "properties": {
        "hostname": {"type": "string", "maxLength": 253},
        "deploy_id": {"type": "string", "maxLength": 40},
        "offset": {"type": "integer", "minimum": 0},
    }},
}
_HOST = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,252}")
_DEPLOY = re.compile(r"vps-deploy-[0-9]{1,24}")
_ERRORS = {
    "ubuntu_security_package_404": r"Failed to fetch https?://security\.ubuntu\.com/ubuntu/pool/\S+\.deb\s+404\b",
    "apt_lock": r"Could not get lock|Unable to acquire the dpkg",
    "disk_full": r"No space left on device",
    "ssh_host_key": r"Host key verification failed|REMOTE HOST IDENTIFICATION HAS CHANGED",
    "ssh_auth": r"Permission denied \(publickey",
    "sudo_auth": r"Missing sudo password|Incorrect sudo password|sudo: a password is required",
    "dns": r"Could not resolve|Temporary failure resolving",
    "connection_timeout": r"Connection timed out|Timeout waiting for",
    "apt_signature": r"NO_PUBKEY|signatures couldn't be verified|repository .* is not signed",
}


def _host_report(root, host, meta):
    """Never follow an alias to a different run or return arbitrary Ansible strings."""
    row = {"hostname": host, "status": "unavailable"}
    if not isinstance(meta, dict):
        return row
    if meta.get("status") == "skipped":
        return dict(row, status="skipped")
    command, run = str(meta.get("command")), str(meta.get("run_id"))
    if not re.fullmatch(r"vps-[a-z0-9-]{1,64}", command) or not re.fullmatch(r"run-[0-9]{1,24}", run):
        return row
    filename = f"{command}--{run}.log"
    if filename != meta.get("filename"):
        return row
    row.update(command=command, run_id=run)
    try:
        path = root / "data/logs/vps-manager/hosts" / host / filename
        data = read_regular_file_nofollow(path, root, max_bytes=512 * 1024, tail=True)
    except (OSError, RuntimeError):
        return row
    log = re.sub(r"\x1b\[[0-9;]*m", "", data.decode(errors="replace"))
    row["tail_only"] = len(data) == 512 * 1024
    recap = re.findall(r"(?m)^\s*" + re.escape(host) + r"\s*:\s*ok=\d+[^\n]*?unreachable=(\d+)\s+failed=(\d+)", log)
    if recap:
        unreachable, failed = recap[-1]
        row["status"] = "unreachable" if int(unreachable) else "failed" if int(failed) else "successful"
    else:
        row["status"] = "no_final_recap"
    row["signals"] = [key for key, pattern in _ERRORS.items() if re.search(pattern, log, re.I)]
    if "ubuntu_security_package_404" in row["signals"]:
        row.update(repository="security.ubuntu.com", http_status=404)
    row["fallback_attempted"] = "TASK [Retry Ubuntu security downloads" in log
    return row


def query(root: Path, args: dict) -> dict:
    """Scan retained metadata and return one bounded page of host reports."""
    from backend.ai.ai_capabilities import AICapabilityError

    host, deploy, offset = args.get("hostname"), args.get("deploy_id"), args.get("offset", 0)
    if (set(args) - TOOL["schema"]["properties"].keys() or type(offset) is not int or offset < 0
            or host is not None and (not isinstance(host, str) or not _HOST.fullmatch(host))
            or deploy is not None and (not isinstance(deploy, str) or not _DEPLOY.fullmatch(deploy))):
        raise AICapabilityError("Invalid deploy query")
    try:
        history = json.loads(read_regular_file_nofollow(
            root / "data/vpsmanager/vps_logging_deploy_history.json", root, max_bytes=4 * 1024 * 1024))
    except (OSError, RuntimeError, ValueError, RecursionError):
        return {"status": "history_unavailable"}
    if not isinstance(history, list):
        return {"status": "history_unavailable"}
    matches = [item for item in history if isinstance(item, dict) and _DEPLOY.fullmatch(str(item.get("id")))
               and isinstance(item.get("hostnames"), list) and (not host or host in item["hostnames"])]
    result = {"recent_deploy_ids": [item["id"] for item in matches[:10]]}
    entry = next((item for item in matches if not deploy or item["id"] == deploy), None)
    if not entry:
        return dict(result, status="no_matching_deploy")
    hosts = [host] if host else [h for h in entry["hostnames"] if isinstance(h, str) and _HOST.fullmatch(h)]
    logs = entry.get("host_logs")
    logs = logs if isinstance(logs, dict) else {}
    return dict(result, deploy_id=entry["id"], total_hosts=len(hosts),
                next_offset=offset + 20 if len(hosts) > offset + 20 else None,
                hosts=[_host_report(root, h, logs.get(h)) for h in hosts[offset:offset + 20]])
