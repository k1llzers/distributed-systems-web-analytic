#!/usr/bin/env bash
# Post-run correctness check (docs/04 §3, steps 5–6): wait for committed lag 0, export the stored events of the
# run's sites, compare them with the run manifest. Exit code 0 only if the oracle passes.
#
# Usage (repository root): load-tests/scripts/oracle.sh <runId> [drain-deadline-seconds=300]
# Env:   LOADTEST_RUNS_DIR (load-tests/build/runs) plus the variables of wait-for-drain.sh / export-stored.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite container paths (no-op elsewhere)

RUN_ID=${1:?usage: oracle.sh <runId> [drain-deadline-seconds]}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
RUNS_DIR=${LOADTEST_RUNS_DIR:-load-tests/build/runs}
RUN_DIR="$ROOT/$RUNS_DIR/$RUN_ID"
[[ -f "$RUN_DIR/outcomes.csv.gz" ]] || { echo "[oracle] ERROR: $RUN_DIR has no outcomes.csv.gz" >&2; exit 1; }

"$ROOT/load-tests/scripts/wait-for-drain.sh" "${2:-300}" "$RUN_DIR/lag-after-drain.txt"
"$ROOT/load-tests/scripts/export-stored.sh" "$RUN_DIR"
cd "$ROOT"
./gradlew -q --console=plain :load-tests:oracle "-Ploadtest.runId=$RUN_ID" "-Ploadtest.runsDir=$RUNS_DIR"
