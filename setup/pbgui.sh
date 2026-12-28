#!/usr/bin/env bash
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
if [[ $# != 1 || $1 != reset-password ]]; then
    echo "Usage: ./setup/pbgui.sh reset-password" >&2
    exit 2
fi
python="$root/../venv_pbgui/bin/python"
if [[ ! -x "$python" ]]; then
    python=python3
fi
exec "$python" -Es "$root/backend/credentials/pbgui_auth_store.py" reset-password
