#!/usr/bin/env bash
# One measured ingestion run (docs/04 §3 "Методика") against a running Compose stack:
#   0. precondition: committed group lag 0 (no traffic of an earlier run left);
#   1. setup outside the measured interval: new dataset + sites (registerSites);
#   2. samplers: docker stats of the project's containers (~every 2 s) -> docker-stats.csv,
#      committed group lag every LAG_INTERVAL s -> lag.csv (Kafka CLI exec'd in an idle sidecar container on the
#      project network, so its JVM start-up is not counted as broker CPU), partition assignment -> partitions.txt,
#      host CPU load on Windows (host-cpu.ps1) -> host-cpu.csv;
#   3. Gatling warm-up + steady interval at a fixed arrival rate (no HTTP retries) -> gatling.log, gatling-report/;
#   4. drain (committed lag 0) + export + oracle -> drain.txt, oracle-report.json;
#   5. steady-interval summary (client, Prometheus, lag, CPU/RAM, oracle) -> summary.md / summary.properties.
# Exit code: the oracle's (0 = PASS).
#
# Usage (repository root): load-tests/scripts/run-measured.sh <runId> <rate> <json|protobuf>
# Env:   COMPOSE (default "docker compose"; same -p/-f as the running stack), TOPOLOGY, NOTES (free text for the
#        results table), WARMUP (PT30S), STEADY (PT120S), CONNECTIONS (32), SITES (100), DISTRIBUTION (uniform),
#        DRAIN_DEADLINE (600 s), LAG_INTERVAL (10 s), LOADTEST_RUNS_DIR (load-tests/build/runs), GATLING_HEAP (1g)
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite container paths (no-op elsewhere)

RUN_ID=${1:?usage: run-measured.sh <runId> <rate> <json|protobuf>}
RATE=${2:?rate (events/s)}
FORMAT=${3:?format json|protobuf}
COMPOSE=${COMPOSE:-docker compose}
export COMPOSE
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
RUNS_DIR=${LOADTEST_RUNS_DIR:-load-tests/build/runs}
RUN_DIR="$ROOT/$RUNS_DIR/$RUN_ID"
GROUP=${KAFKA_GROUP_ID:-web-event-processors-v1}
cd "$ROOT"
[[ ! -e "$RUN_DIR" ]] || { echo "[run] ERROR: $RUN_DIR exists (use a new runId)" >&2; exit 1; }

log() { echo "[run $RUN_ID] $(date -u +%H:%M:%S) $*"; }
now_ms() { date +%s%3N; }

log "precondition: committed lag 0"
load-tests/scripts/wait-for-drain.sh 300 >/dev/null

log "setup: dataset + sites (outside the measured interval)"
./gradlew -q --console=plain :load-tests:registerSites "-Ploadtest.runId=$RUN_ID" "-Ploadtest.runsDir=$RUNS_DIR" \
  "-Ploadtest.sites=${SITES:-100}" "-Ploadtest.distribution=${DISTRIBUTION:-uniform}" >/dev/null

PROJECT=$($COMPOSE ps --format '{{.Project}}' | head -1)
SERVICES=$($COMPOSE ps --format '{{.Service}}' | sort | tr '\n' ' ')
MAX_POLL=$($COMPOSE exec -T processor-1 printenv KAFKA_MAX_POLL_RECORDS 2>/dev/null | tr -d '\r' || echo "?")
cat > "$RUN_DIR/run.properties" <<EOF
topology=${TOPOLOGY:-?}
notes=${NOTES:-}
project=$PROJECT
composeFiles=$COMPOSE
services=$SERVICES
maxPollRecords=$MAX_POLL
rate=$RATE
format=$FORMAT
warmup=${WARMUP:-PT30S}
steady=${STEADY:-PT120S}
connections=${CONNECTIONS:-32}
EOF

NETWORK=$(docker inspect "$($COMPOSE ps -q kafka)" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' | awk '{print $1}')
KAFKA_CLI_IMAGE=$(docker inspect "$($COMPOSE ps -q kafka)" --format '{{.Config.Image}}')
# One idle sidecar per run on the project network, created before the measured interval: creating a container
# per sample briefly stalled ingress traffic (observed: p99 15 ms -> 530 ms at 100/s).
SIDECAR="${PROJECT}-lag-sampler-$$"
docker run -d --rm --name "$SIDECAR" --network "$NETWORK" --entrypoint sleep "$KAFKA_CLI_IMAGE" 3h >/dev/null
kafka_groups() { docker exec -e KAFKA_HEAP_OPTS=-Xmx128m "$SIDECAR" timeout 30 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group "$GROUP" 2>/dev/null; }
trap 'docker rm -f "$SIDECAR" >/dev/null 2>&1 || true' EXIT
kafka_groups > "$RUN_DIR/partitions.txt" || true

CONTAINERS=$($COMPOSE ps -q | tr '\n' ' ')
(
  while true; do
    ts=$(now_ms)
    # shellcheck disable=SC2086
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' $CONTAINERS 2>/dev/null | sed "s/^/$ts,/" || true
  done
) > "$RUN_DIR/docker-stats.csv" &
STATS_PID=$!
(
  echo "epochMs,committedLag"
  while true; do
    ts=$(now_ms)
    # A partition without a committed offset ("-") counts as fully unconsumed: LOG-END-OFFSET.
    lag=$(kafka_groups | awk '$2 == "web-events.v1" { l += ($4 ~ /^[0-9]+$/) ? $6 : $5 } END { print l + 0 }') || lag=""
    [[ -n "$lag" ]] && echo "$ts,$lag"
    sleep "${LAG_INTERVAL:-10}" # sampling interval
  done
) > "$RUN_DIR/lag.csv" &
LAG_PID=$!
HOST_CPU_PID=""
if command -v powershell.exe >/dev/null 2>&1; then
  powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(cygpath -w "$ROOT/load-tests/scripts/host-cpu.ps1")" \
    -OutFile "$(cygpath -w "$RUN_DIR/host-cpu.csv")" >/dev/null 2>&1 &
  HOST_CPU_PID=$!
fi
stop_samplers() {
  [[ -z "$HOST_CPU_PID" ]] || touch "$RUN_DIR/host-cpu.csv.stop"
  kill "$STATS_PID" "$LAG_PID" 2>/dev/null || true
  wait "$STATS_PID" "$LAG_PID" $HOST_CPU_PID 2>/dev/null || true
  docker rm -f "$SIDECAR" >/dev/null 2>&1 || true
}
trap stop_samplers EXIT

log "load: $FORMAT at $RATE/s, warm-up ${WARMUP:-PT30S}, steady ${STEADY:-PT120S}"
before=$(ls -1d load-tests/build/reports/gatling/*/ 2>/dev/null | sort | tail -1 || true)
gatling_status=0
./gradlew --console=plain :load-tests:gatlingRun --simulation com.example.webanalytics.loadtest.IngestionSimulation \
  "-Ploadtest.runId=$RUN_ID" "-Ploadtest.runsDir=$RUNS_DIR" "-Ploadtest.format=$FORMAT" "-Ploadtest.rate=$RATE" \
  "-Ploadtest.warmup=${WARMUP:-PT30S}" "-Ploadtest.steady=${STEADY:-PT120S}" \
  "-Ploadtest.connections=${CONNECTIONS:-32}" "-Ploadtest.heap=${GATLING_HEAP:-1g}" \
  > "$RUN_DIR/gatling.log" 2>&1 || gatling_status=$?
grep -E "^\[loadtest\]" "$RUN_DIR/gatling.log" || true
report=$(ls -1d load-tests/build/reports/gatling/*/ 2>/dev/null | sort | tail -1 || true)
if [[ -n "$report" && "$report" != "$before" ]]; then cp -r "$report" "$RUN_DIR/gatling-report"; fi
[[ $gatling_status -eq 0 ]] || log "WARNING: gatlingRun exit code $gatling_status (see gatling.log)"

log "drain + oracle"
oracle_status=0
load-tests/scripts/oracle.sh "$RUN_ID" "${DRAIN_DEADLINE:-600}" > "$RUN_DIR/oracle.log" 2>&1 || oracle_status=$?
grep -E "^\[drain\]" "$RUN_DIR/oracle.log" > "$RUN_DIR/drain.txt" || true
grep -E "^\[drain\]|^ORACLE" "$RUN_DIR/oracle.log" || tail -5 "$RUN_DIR/oracle.log"
sleep 10 # one more lag + stats sample after the drain, then stop the samplers
stop_samplers
trap - EXIT

log "summary"
./gradlew -q --console=plain :load-tests:runSummary "-Ploadtest.runId=$RUN_ID" "-Ploadtest.runsDir=$RUNS_DIR" \
  > "$RUN_DIR/summary.log" 2>&1 || { log "WARNING: runSummary failed (see summary.log)"; }
sed -n '3,5p' "$RUN_DIR/summary.md" 2>/dev/null || true
exit $oracle_status
