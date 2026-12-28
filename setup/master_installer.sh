#!/usr/bin/env bash
set -euo pipefail

PBGUI_INSTALLER_BRANCH="${PBGUI_INSTALLER_BRANCH:-stable}"
REPO_ARCHIVE_URL="${PBGUI_INSTALLER_ARCHIVE_URL:-https://github.com/msei99/pbgui/archive/refs/heads/${PBGUI_INSTALLER_BRANCH}.tar.gz}"
WORK_PARENT="${PBGUI_INSTALLER_WORKDIR:-${TMPDIR:-/tmp}}"
mkdir -p -- "$WORK_PARENT"
WORK_DIR="$(mktemp -d -- "$WORK_PARENT/pbgui-master-installer.XXXXXXXXXX")"
trap 'rm -rf -- "$WORK_DIR"' EXIT
PYTHON_BIN="${PYTHON:-python3}"
export PBGUI_INSTALLER_BRANCH

info() { printf '\033[36m[INFO]\033[0m %s\n' "$*"; }
warn() { printf '\033[33m[WARN]\033[0m %s\n' "$*"; }
err() { printf '\033[31m[ERR ]\033[0m %s\n' "$*" >&2; }

install_python_venv_package() {
  if ! command -v apt-get >/dev/null 2>&1; then
    return 1
  fi
  local py_version venv_pkg
  py_version="$($PYTHON_BIN -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
  venv_pkg="python${py_version}-venv"
  local apt_cmd=(apt-get)
  if [[ "$(id -u)" -ne 0 ]]; then
    if ! command -v sudo >/dev/null 2>&1; then
      return 1
    fi
    apt_cmd=(sudo apt-get)
  fi
  warn "Python venv support is missing. Installing $venv_pkg..."
  "${apt_cmd[@]}" update
  if ! "${apt_cmd[@]}" install -y "$venv_pkg"; then
    warn "Could not install $venv_pkg. Trying python3-venv..."
    "${apt_cmd[@]}" install -y python3-venv
  fi
}

script_dir=""
script_source="${BASH_SOURCE[0]:-}"
if [[ -n "$script_source" && "$script_source" != /dev/fd/* && "$script_source" != /proc/* ]]; then
  script_dir="$(cd "$(dirname "$script_source")" && pwd)"
fi

if [[ -n "$script_dir" && -f "$script_dir/installer/master_installer.py" ]]; then
  source_dir="$(cd "$script_dir/.." && pwd)"
else
  if ! command -v curl >/dev/null 2>&1; then
    err "curl is required to download the PBGui installer."
    exit 1
  fi
  if ! command -v tar >/dev/null 2>&1; then
    err "tar is required to unpack the PBGui installer."
    exit 1
  fi
  info "Downloading PBGui installer..."
  curl -fsSL "$REPO_ARCHIVE_URL" | tar -xz --strip-components=1 -C "$WORK_DIR"
  source_dir="$WORK_DIR"
fi

if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  err "python3 is required to run the PBGui installer."
  exit 1
fi

venv_dir="$WORK_DIR/.venv"
if [[ ! -x "$venv_dir/bin/python" ]]; then
  info "Preparing installer virtualenv..."
  if ! "$PYTHON_BIN" -m venv "$venv_dir"; then
    rm -rf "$venv_dir"
    if ! install_python_venv_package || ! "$PYTHON_BIN" -m venv "$venv_dir"; then
      err "Failed to create a Python virtualenv. Install python3-venv or python$("$PYTHON_BIN" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')-venv and retry."
      exit 1
    fi
  fi
  "$venv_dir/bin/python" -m pip install --upgrade pip >/dev/null
  "$venv_dir/bin/python" -m pip install paramiko >/dev/null
fi

installer="$source_dir/setup/installer/master_installer.py"
if [[ ! -f "$installer" ]]; then
  err "Installer entry point not found: $installer"
  err "Archive used: $REPO_ARCHIVE_URL"
  err "If you are testing a branch, set PBGUI_INSTALLER_BRANCH=<branch> or PBGUI_INSTALLER_ARCHIVE_URL=<branch archive URL>."
  exit 1
fi

info "Starting PBGui master installer..."
"$venv_dir/bin/python" "$installer" "$@"
