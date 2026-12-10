#!/usr/bin/env bash
# Shared smoke test of a running stack (docs/04, README): run after `docker compose up -d --build --wait`.
#   1. golden dataset end to end: register sites, send events through HAProxy (JSON + Protobuf, one client retry
#      with the same eventId), poll the four analytics endpoints until they match docs/04 exactly;
#   2. short load smoke (20 events/s for 35 s, registered sites) + drain + oracle.
# Exit code 0 only if both pass.
#
# Usage (repository root): scripts/smoke.sh
# Env:   COMPOSE (default "docker compose"; e.g. "docker compose -f compose.yaml -f compose.single.yaml")
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite container paths (no-op elsewhere)

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
echo "== golden dataset (end to end)"
./gradlew -q --console=plain :load-tests:goldenSmoke
echo "== load smoke + oracle"
load-tests/scripts/smoke-load.sh "smoke-$(date -u +%Y%m%d-%H%M%S)" 20 json
echo "SMOKE PASS"
