#!/usr/bin/env bash
# Local checkout entry point for the same web installer used by the README.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$root/setup/master_installer.sh" "$@"
