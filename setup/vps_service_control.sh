#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: vps_service_control.sh start|stop|restart PBRun [PBCluster] [PBData] [PBCoinData] [PBMonitorAgent]

Controls VPS PBGui services. Uses systemd user units when all requested units
exist and the user manager is available; otherwise falls back to backend/services/starter.py.

Environment:
  PBGUI_DIR      Remote PBGui directory. Default: current working directory.
  PBGUI_PYTHON   PBGui virtualenv Python. Default: ../venv_pbgui/bin/python.
  PBGUI_USER     Target service user when executed with become/root.
  PBGUI_CREDENTIAL_ACTIVE  true/false when pool capability is known; empty means preserve state.
  PBGUI_RESTART_ACTIVE_ONLY  1 skips inactive services during restart.
EOF
}

if [[ $# -lt 2 ]]; then
  usage >&2
  exit 2
fi

action="$1"
shift
case "$action" in
  start|stop|restart) ;;
  *)
    usage >&2
    exit 2
    ;;
esac

pbgui_dir="${PBGUI_DIR:-$(pwd)}"
python_bin="${PBGUI_PYTHON:-$(dirname "$pbgui_dir")/venv_pbgui/bin/python}"
target_user="${PBGUI_USER:-}"
if [[ -n "$target_user" ]]; then
  target_uid="$(id -u "$target_user")"
  target_home="$(getent passwd "$target_user" | cut -d: -f6)"
else
  target_uid="$(id -u)"
  target_home="$HOME"
fi
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$target_uid}"

# Check once before status probes can mistake a failed switch for inactivity.
USER_SWITCH=()
CURRENT_UID="$(id -u)"
if [[ "$CURRENT_UID" -eq 0 && "$target_uid" -ne 0 ]]; then
  if command -v sudo >/dev/null 2>&1; then
    USER_SWITCH=(sudo -H -u "$target_user")
  elif command -v runuser >/dev/null 2>&1; then
    USER_SWITCH=(runuser -u "$target_user" --)
  else
    echo "sudo or runuser is required to switch to the target service user." >&2
    exit 1
  fi
fi

run_as_service_user() {
  if [[ -n "$target_user" && "$CURRENT_UID" -eq 0 ]]; then
    "${USER_SWITCH[@]}" env HOME="$target_home" USER="$target_user" LOGNAME="$target_user" XDG_RUNTIME_DIR="/run/user/$target_uid" "$@"
  else
    env XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR}" "$@"
  fi
}

unit_for() {
  case "$1" in
    PBRun) printf '%s\n' 'pbgui-pbrun.service' ;;
    PBCluster) printf '%s\n' 'pbgui-pbcluster.service' ;;
    PBData) printf '%s\n' 'pbgui-pbdata.service' ;;
    PBCoinData) printf '%s\n' 'pbgui-pbcoindata.service' ;;
    PBMonitorAgent) printf '%s\n' 'pbgui-monitor-agent.service' ;;
    *)
      printf 'Unknown service: %s\n' "$1" >&2
      return 1
      ;;
  esac
}

script_for() {
  case "$1" in
    PBRun) printf '%s\n' 'backend/services/PBRun.py' ;;
    PBCluster) printf '%s\n' 'backend/services/PBCluster.py' ;;
    PBData) printf '%s\n' 'backend/services/PBData.py' ;;
    PBCoinData) printf '%s\n' 'backend/services/PBCoinData.py' ;;
    PBMonitorAgent) printf '%s\n' 'backend/services/monitor_agent.py' ;;
    *) return 1 ;;
  esac
}

service_capability_state() {
  case "$1" in
    PBRun|PBCluster|PBData|PBMonitorAgent) printf '%s\n' enabled ;;
    PBCoinData)
      local active="${PBGUI_CREDENTIAL_ACTIVE:-}"
      active="${active,,}"
      case "$active" in
        1|true|yes|on) printf '%s\n' enabled ;;
        0|false|no|off) printf '%s\n' disabled ;;
        *) printf '%s\n' unknown ;;
      esac
      ;;
    *) printf '%s\n' disabled ;;
  esac
}

disable_optional_service() {
  local service="$1"
  local unit
  unit="$(unit_for "$service")"

  echo "Disabling $service: credential capability is inactive"
  if command -v systemctl >/dev/null 2>&1 && [[ -f "$target_home/.config/systemd/user/$unit" ]]; then
    run_as_service_user systemctl --user daemon-reload >/dev/null 2>&1 || true
    run_as_service_user systemctl --user stop "$unit" >/dev/null 2>&1 || true
    run_as_service_user systemctl --user disable "$unit" >/dev/null 2>&1 || true
    run_as_service_user systemctl --user reset-failed "$unit" >/dev/null 2>&1 || true
    rm -f "$target_home/.config/systemd/user/default.target.wants/$unit"
    run_as_service_user systemctl --user daemon-reload >/dev/null 2>&1 || true
  fi

  if [[ -x "$python_bin" && -f "$pbgui_dir/backend/services/starter.py" ]]; then
    (cd "$pbgui_dir" && run_as_service_user "$python_bin" "$pbgui_dir/backend/services/starter.py" -k "$service") >/dev/null 2>&1 || true
  fi
}

flag_for() {
  case "$action" in
    start) printf '%s\n' '-s' ;;
    stop) printf '%s\n' '-k' ;;
    restart) printf '%s\n' '-r' ;;
  esac
}

service_is_running() {
  local service="$1"
  local unit
  local script
  unit="$(unit_for "$service")"
  if command -v systemctl >/dev/null 2>&1 && [[ -f "$target_home/.config/systemd/user/$unit" ]]; then
    run_as_service_user systemctl --user is-active --quiet "$unit" >/dev/null 2>&1
    return
  fi
  script="$(script_for "$service")"
  pgrep -f "$pbgui_dir/$script" >/dev/null 2>&1
}

requested_services=("$@")
# The pre-2.19 master switch handler runs from the old checkout but calls
# this script from the new one. Only extend that exact legacy invocation.
if [[ "$action" == restart && "${PBGUI_REQUIRE_PBCOINDATA:-}" == 1 && $# == 3 &&
      "$1" == PBCluster && "$2" == PBCoinData && "$3" == PBMonitorAgent ]]; then
  if service_is_running PBRun; then
    requested_services+=(PBRun)
  fi
  requested_services+=(PBData)
fi
active_services=()
for service in "${requested_services[@]}"; do
  unit_for "$service" >/dev/null
  capability_state="$(service_capability_state "$service")"
  if [[ "$action" == "restart" && "${PBGUI_RESTART_ACTIVE_ONLY:-0}" == "1" ]] && ! service_is_running "$service"; then
    echo "Leaving $service unchanged: service is not running"
    continue
  fi
  if [[ "$service" == "PBData" && "$action" == "restart" ]] && ! service_is_running "$service"; then
    echo "Leaving PBData unchanged: service is not running"
    continue
  fi
  if [[ "$service" == "PBCoinData" && "$capability_state" == "unknown" ]]; then
    if [[ "$action" == "restart" ]] && service_is_running "$service"; then
      echo "Restarting active $service while credential capability is unknown"
    else
      echo "Leaving $service unchanged: credential capability is unknown"
      continue
    fi
  fi
  if [[ "$action" != "stop" ]]; then
    if [[ "$capability_state" == "disabled" ]]; then
      disable_optional_service "$service"
      continue
    fi
  fi
  active_services+=("$service")
done

if [[ ${#active_services[@]} -eq 0 ]]; then
  echo "No configured services requested."
  exit 0
fi

units=()
for service in "${active_services[@]}"; do
  units+=("$(unit_for "$service")")
done

can_use_systemd() {
  command -v systemctl >/dev/null 2>&1 || return 1
  run_as_service_user systemctl --user show-environment >/dev/null 2>&1 || return 1
  for unit in "${units[@]}"; do
    [[ -f "$target_home/.config/systemd/user/$unit" ]] || return 1
  done
}

if can_use_systemd; then
  echo "Using systemd user units: ${units[*]}"
  declare -A restarts_before
  if ! run_as_service_user systemctl --user "$action" "${units[@]}"; then
    printf 'Systemd %s action failed for requested units.\n' "$action" >&2
    for unit in "${units[@]}"; do
      run_as_service_user systemctl --user show "$unit" --no-pager \
        --property=LoadState,UnitFileState,ActiveState,SubState,Result,ExecMainStatus,NRestarts,FragmentPath,NeedDaemonReload >&2 || true
      run_as_service_user systemctl --user status "$unit" --no-pager -l >&2 || true
    done
    exit 1
  fi
  if [[ "$action" != "stop" ]]; then
    for unit in "${units[@]}"; do
      restarts_before["$unit"]="$(run_as_service_user systemctl --user show "$unit" --property=NRestarts --value 2>/dev/null || true)"
      [[ "${restarts_before[$unit]}" =~ ^[0-9]+$ ]] || restarts_before["$unit"]=0
    done
    sleep 12
    failed=0
    failure_status=1
    for unit in "${units[@]}"; do
      active_state="$(run_as_service_user systemctl --user show "$unit" --property=ActiveState --value 2>/dev/null || true)"
      sub_state="$(run_as_service_user systemctl --user show "$unit" --property=SubState --value 2>/dev/null || true)"
      result_state="$(run_as_service_user systemctl --user show "$unit" --property=Result --value 2>/dev/null || true)"
      exec_status="$(run_as_service_user systemctl --user show "$unit" --property=ExecMainStatus --value 2>/dev/null || true)"
      restarts_after="$(run_as_service_user systemctl --user show "$unit" --property=NRestarts --value 2>/dev/null || true)"
      if [[ -z "$active_state" ]] && run_as_service_user systemctl --user is-active --quiet "$unit" >/dev/null 2>&1; then
        active_state=active
      fi
      [[ -n "$sub_state" ]] || sub_state="$([[ "$active_state" == active ]] && printf running || printf unknown)"
      [[ -n "$result_state" ]] || result_state="$([[ "$active_state" == active ]] && printf success || printf unknown)"
      [[ -n "$exec_status" ]] || exec_status=0
      [[ "$restarts_after" =~ ^[0-9]+$ ]] || restarts_after=0
      printf 'unit=%s active=%s sub=%s result=%s status=%s restarts_before=%s restarts_after=%s\n' \
        "$unit" "$active_state" "$sub_state" "$result_state" "$exec_status" "${restarts_before[$unit]}" "$restarts_after"
      if [[ "$active_state" == active && "$sub_state" == running && "$result_state" == success && "${exec_status:-0}" == 0 && "$restarts_after" -le "${restarts_before[$unit]}" ]]; then
        continue
      fi
      printf 'Systemd stability verification failed for %s\n' "$unit" >&2
      run_as_service_user systemctl --user show "$unit" --no-pager \
        --property=LoadState,UnitFileState,ActiveState,SubState,Result,ExecMainStatus,NRestarts,FragmentPath,NeedDaemonReload >&2 || true
      run_as_service_user systemctl --user status "$unit" --no-pager -l >&2 || true
      failed=1
      if [[ "$unit" == pbgui-pbcoindata.service && "$active_state" == failed && "$result_state" == exit-code && "$exec_status" == 78 ]]; then
        failure_status=78
      fi
    done
    if [[ "$failed" -ne 0 ]]; then
      exit "$failure_status"
    fi
  fi
  exit 0
fi

for service in "${active_services[@]}"; do
  if [[ "$service" == "PBMonitorAgent" ]]; then
    echo "PBMonitorAgent requires pbgui-monitor-agent.service; legacy backend/services/starter.py fallback is not supported." >&2
    exit 1
  fi
done

echo "Using legacy backend/services/starter.py fallback for: ${active_services[*]}"
if [[ ! -x "$python_bin" ]]; then
  printf 'PBGui Python not executable: %s\n' "$python_bin" >&2
  exit 1
fi
if [[ ! -f "$pbgui_dir/backend/services/starter.py" ]]; then
  printf 'backend/services/starter.py not found: %s\n' "$pbgui_dir/backend/services/starter.py" >&2
  exit 1
fi

cd "$pbgui_dir"
run_as_service_user "$python_bin" "$pbgui_dir/backend/services/starter.py" "$(flag_for)" "${active_services[@]}"

if [[ "$action" != "stop" ]]; then
  missing=0
  for service in "${active_services[@]}"; do
    script="$(script_for "$service")"
    if ! pgrep -f "$pbgui_dir/$script" >/dev/null; then
      echo "Missing process: $script"
      missing=1
    fi
  done
  if [[ "$missing" -ne 0 ]]; then
    exit 1
  fi
fi
