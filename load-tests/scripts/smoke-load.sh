#!/usr/bin/env bash
# Short smoke workload (docs/04 §3, step 2: 10–100 events/s): set up a run, send 35 s of events through HAProxy,
# then drain + oracle. Exit code 0 only if the oracle passes.
#
# Usage (repository root): load-tests/scripts/smoke-load.sh [runId=smoke-<UTC timestamp>] [rate=20] [format=json]
# Env:   SITES=registered|offline (registered: Website API at 127.0.0.1:8081; offline: no Analytics needed),
#        plus the variables of oracle.sh (COMPOSE, ...)
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite container paths (no-op elsewhere)

RUN_ID=${1:-smoke-$(date -u +%Y%m%d-%H%M%S)}
RATE=${2:-20}
FORMAT=${3:-json}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"

offline=false
[[ "${SITES:-registered}" == offline ]] && offline=true
./gradlew -q --console=plain :load-tests:registerSites "-Ploadtest.runId=$RUN_ID" -Ploadtest.sites=10 \
  -Ploadtest.visitorsPerSite=100 "-Ploadtest.offline=$offline"
./gradlew -q --console=plain :load-tests:gatlingRun --simulation com.example.webanalytics.loadtest.IngestionSimulation \
  "-Ploadtest.runId=$RUN_ID" "-Ploadtest.rate=$RATE" "-Ploadtest.format=$FORMAT" \
  -Ploadtest.warmup=PT5S -Ploadtest.steady=PT30S
"$ROOT/load-tests/scripts/oracle.sh" "$RUN_ID" 120
