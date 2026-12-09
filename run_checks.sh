#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

echo "== compile =="
python3 -m compileall -q tablespace_relocation tests

echo "== unit tests =="
python3 -m unittest discover -s tests -v

echo "== quick acceptance =="
mkdir -p artifacts
python3 -m tablespace_relocation.acceptance --quick \
  --output artifacts/acceptance-report.json

python3 - <<'PY'
import json
from pathlib import Path
report = json.loads(Path("artifacts/acceptance-report.json").read_text(encoding="utf-8"))
if not report.get("all_pass"):
    raise SystemExit("acceptance report reports failure")
matrix = report.get("crash_matrix", {})
print(
    f"acceptance PASS: stress ratio="
    f"{report['scenarios'][0]['throughput_ratio']}, "
    f"wal_p95={report['scenarios'][0]['wal_lag']['p95_seconds']}s, "
    f"crash cases={matrix.get('passed_cases')}/{matrix.get('total_cases')}"
)
PY

echo "All checks passed."
