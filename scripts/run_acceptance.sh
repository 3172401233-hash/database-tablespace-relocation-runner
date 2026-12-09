#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ "${1:-}" == "--full" ]]; then
  python3 -m tablespace_relocation.acceptance --json
else
  python3 -m tablespace_relocation.acceptance --quick --json
fi
