#!/usr/bin/env bash
# Experiment matrix E1–E4 (R10) and E6 (R11) on one Compose project (docs/04 §3). Every run is
# load-tests/scripts/run-measured.sh (warm-up 30 s + steady 120 s, no HTTP retries, drain + oracle).
# Only the studied parameter changes; repetitions are interleaved (A B A B ...) so slow drift of the shared host
# does not favour one configuration. The topology is switched with the R08 overlays (`up --wait`), after which the
# script waits for a stable consumer group (all 6 partitions assigned to the expected number of consumers).
#
# Usage (repository root, stack already built: ./gradlew bootJar && docker compose -p <p> up -d --build --wait):
#   load-tests/scripts/experiments.sh <fast|e1|e2|e2-backlog|e3|e4|e6|e6-collector> [repetitions=3]
# Env: PROJECT (compose project, default web-analytics), RATE (events/s, required: pick from the step test),
#      STEADY (PT120S; fast: PT60S), WARMUP (PT30S; fast: PT15S), CONNECTIONS (128), PREFIX (run id prefix, r10),
#      DRY_RUN=1 (print the plan: topology switches and runs, nothing is executed)
#
# fast = the whole matrix with a SHARED BASELINE (~19 runs, ~1 h instead of ~3 h): E1–E4 all compare against the
# same configuration (2 Collectors, 2 Processors, JSON, max.poll.records 1000, same rate), so the baseline runs once
# per repetition and every variant changes exactly one parameter against it. Shorter phases (15 s + 60 s, allowed by
# docs/04 if documented), REPS repetitions for the main comparisons (baseline, Protobuf, 1 Collector, 1 Processor),
# one run each for max.poll.records 100 / 1, backlog drain 2 / 1 Processors and the E6 outages. Runs are grouped by
# topology (fewer switches) instead of interleaved: note possible host drift in the results.
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite container paths (no-op elsewhere)

EXPERIMENT=${1:?usage: experiments.sh <fast|e1|e2|e2-backlog|e3|e4|e6|e6-collector> [repetitions]}
REPS=${2:-3}
PROJECT=${PROJECT:-web-analytics}
RATE=${RATE:?set RATE (events/s), chosen from the step test}
PREFIX=${PREFIX:-r10}
if [[ "$EXPERIMENT" == fast ]]; then
  export WARMUP=${WARMUP:-PT15S} STEADY=${STEADY:-PT60S}
else
  export WARMUP=${WARMUP:-PT30S} STEADY=${STEADY:-PT120S}
fi
export CONNECTIONS=${CONNECTIONS:-128}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"

log() { echo "[experiments] $(date -u +%H:%M:%S) $*"; }

# topology <overlay file or -> <max.poll.records>: switch the running project, wait for a stable group.
topology() {
  local label=$1
  [[ "$1" != - ]] || label=default
  if [[ -n "${DRY_RUN:-}" ]]; then log "topology $label max.poll.records=$2"; return; fi
  local files="-f compose.yaml" expected=2
  [[ "$1" == - ]] || files="$files -f $1"
  [[ "$1" == compose.processor-single.yaml || "$1" == compose.single.yaml ]] && expected=1
  export COMPOSE="docker compose -p $PROJECT $files"
  KAFKA_MAX_POLL_RECORDS=$2 $COMPOSE up -d --wait --wait-timeout 300 >/dev/null 2>&1 \
    || { log "ERROR: up failed for $1"; $COMPOSE ps -a; exit 1; }
  local end=$((SECONDS + 180)) consumers owned
  while true; do
    read -r owned consumers < <($COMPOSE exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server kafka:9092 --describe --group web-event-processors-v1 2>/dev/null \
      | awk '$2 == "web-events.v1" && $7 != "-" { n++; c[$7] = 1 } END { print n + 0, length(c) }') || true
    [[ "${owned:-0}" -eq 6 && "${consumers:-0}" -eq $expected ]] && break
    (( SECONDS < end )) || { log "ERROR: group not stable (owned=$owned consumers=$consumers, expected $expected)"; exit 1; }
    sleep 2
  done
  log "topology $label (max.poll.records=$2): 6 partitions on $consumers consumer(s)"
}

run() { # run <id> <format> <topology label> <notes>   (env RETRIES, outage variables pass through)
  if [[ -n "${DRY_RUN:-}" ]]; then
    log "  run $1 $2 rate=$RATE warmup=$WARMUP steady=$STEADY retries=${RETRIES:-0} outage=${PROCESSOR_OUTAGE:-} ${OUTAGE_SERVICES:-} ${OUTAGE_ACTION:-}"
    return
  fi
  TOPOLOGY="$3" NOTES="$4" load-tests/scripts/run-measured.sh "$1" "$RATE" "$2" 2>&1 \
    | grep -E "^\| ${PREFIX}|ERROR|WARNING|^ORACLE|^\[drain\]|^\[event\]" || true
}

case "$EXPERIMENT" in
  fast)
    F="$PREFIX-fast"
    # 1. Default topology: baseline + E3 Protobuf, interleaved (same topology, no switch needed).
    topology - 1000
    for i in $(seq 1 "$REPS"); do
      run "$F-base-$RATE-r$i" json "2C+2P, CH 1x1" "baseline (E1-E4 reference)"
      run "$F-protobuf-$RATE-r$i" protobuf "2C+2P, CH 1x1" "E3 Protobuf"
    done
    # 2. E6 on the default topology (outage inside the shorter load: down at +20 s for 30 s).
    (
      export PROCESSOR_OUTAGE=${OUTAGE:-30} OUTAGE_AT=${OUTAGE_AT:-20}
      run "$F-e6-processors-$RATE" json "2C+2P, CH 1x1" "E6 all Processors stopped ${PROCESSOR_OUTAGE}s at +${OUTAGE_AT}s"
      export OUTAGE_SERVICES=collector-1 OUTAGE_ACTION=kill
      RETRIES=0 run "$F-e6-collector-noretry-$RATE" json "2C+2P, CH 1x1" "E6 collector-1 killed ${PROCESSOR_OUTAGE}s, no client retry"
      RETRIES=3 run "$F-e6-collector-retry3-$RATE" json "2C+2P, CH 1x1" "E6 collector-1 killed ${PROCESSOR_OUTAGE}s, 3 client retries"
    )
    # 3. E2 backlog drain capacity with 2 Processors (backlog of 30 s of traffic).
    (
      export PROCESSOR_OUTAGE=backlog WARMUP=PT0S STEADY=${STEADY_BACKLOG:-PT30S}
      run "$F-backlog-p2-$RATE" json "2C+2P, CH 1x1" "E2 backlog drain, 2 Processors"
    )
    # 4. E1: one Collector.
    topology compose.collector-single.yaml 1000
    for i in $(seq 1 "$REPS"); do
      run "$F-c1-$RATE-r$i" json "1C+2P, CH 1x1" "E1 1 Collector"
    done
    # 5. E2: one Processor (same rate) + backlog drain with one Processor.
    topology compose.processor-single.yaml 1000
    for i in $(seq 1 "$REPS"); do
      run "$F-p1-$RATE-r$i" json "2C+1P, CH 1x1" "E2 1 Processor"
    done
    (
      export PROCESSOR_OUTAGE=backlog WARMUP=PT0S STEADY=${STEADY_BACKLOG:-PT30S}
      run "$F-backlog-p1-$RATE" json "2C+1P, CH 1x1" "E2 backlog drain, 1 Processor"
    )
    # 6. E4: max.poll.records 100 and 1 (1: every record is its own INSERT; long drain expected).
    topology - 100
    run "$F-mp100-$RATE" json "2C+2P, CH 1x1" "E4 max.poll.records=100"
    topology - 1
    DRAIN_DEADLINE=${DRAIN_DEADLINE_MP1:-1800} run "$F-mp1-$RATE" json "2C+2P, CH 1x1" "E4 max.poll.records=1"
    topology - 1000
    [[ -n "${DRY_RUN:-}" ]] || ./gradlew -q --console=plain :load-tests:resultsTable "-Ploadtest.runs=$F-*" \
      "-Ploadtest.out=$F-results.md" || true ;;
  e1) # Collector scaling: 1 vs 2 Collectors, 2 Processors
    for i in $(seq 1 "$REPS"); do
      topology - 1000;                            run "$PREFIX-e1-c2-$RATE-r$i" json "2C+2P, CH 1x1" "E1 2 Collectors"
      topology compose.collector-single.yaml 1000; run "$PREFIX-e1-c1-$RATE-r$i" json "1C+2P, CH 1x1" "E1 1 Collector"
    done
    topology - 1000 ;;
  e2) # Processor scaling: 1 vs 2 Processors, 2 Collectors
    for i in $(seq 1 "$REPS"); do
      topology - 1000;                            run "$PREFIX-e2-p2-$RATE-r$i" json "2C+2P, CH 1x1" "E2 2 Processors"
      topology compose.processor-single.yaml 1000; run "$PREFIX-e2-p1-$RATE-r$i" json "2C+1P, CH 1x1" "E2 1 Processor"
    done
    topology - 1000 ;;
  e2-backlog) # Processor capacity: backlog built with Processors stopped, then drained by 1 vs 2 Processors
    export STEADY=${STEADY_BACKLOG:-PT60S} WARMUP=PT0S PROCESSOR_OUTAGE=backlog
    for i in $(seq 1 "$REPS"); do
      topology - 1000;                            run "$PREFIX-e2b-p2-$RATE-r$i" json "2C+2P, CH 1x1" "E2 backlog drain, 2 Processors"
      topology compose.processor-single.yaml 1000; run "$PREFIX-e2b-p1-$RATE-r$i" json "2C+1P, CH 1x1" "E2 backlog drain, 1 Processor"
    done
    unset PROCESSOR_OUTAGE
    topology - 1000 ;;
  e3) # Encoding: JSON vs Protobuf over HTTP, same logical dataset and topology
    topology - 1000
    for i in $(seq 1 "$REPS"); do
      run "$PREFIX-e3-json-$RATE-r$i" json "2C+2P, CH 1x1" "E3 JSON"
      run "$PREFIX-e3-protobuf-$RATE-r$i" protobuf "2C+2P, CH 1x1" "E3 Protobuf"
    done ;;
  e4) # Batching: max.poll.records 1 / 100 / 1000
    for i in $(seq 1 "$REPS"); do
      for m in 1000 100 1; do
        topology - "$m"; run "$PREFIX-e4-mp$m-$RATE-r$i" json "2C+2P, CH 1x1" "E4 max.poll.records=$m"
      done
    done
    topology - 1000 ;;
  e6) # Failure recovery: all Processors stopped gracefully for OUTAGE s during the load, then started again
    topology - 1000
    export PROCESSOR_OUTAGE=${OUTAGE:-30} OUTAGE_AT=${OUTAGE_AT:-60}
    for i in $(seq 1 "$REPS"); do
      run "$PREFIX-e6-outage$PROCESSOR_OUTAGE-$RATE-r$i" json "2C+2P, CH 1x1" "E6 Processors stopped ${PROCESSOR_OUTAGE}s at +${OUTAGE_AT}s"
    done ;;
  e6-collector) # Collector crash behind HAProxy (T17/T18 under load): collector-1 killed for OUTAGE s, then started.
    # Without client retries in-flight requests on the killed instance become unknown outcomes (HAProxy does not
    # retry POSTs); the resilience run retries them with the same eventId (logical count unchanged, oracle exact).
    topology - 1000
    export PROCESSOR_OUTAGE=${OUTAGE:-30} OUTAGE_AT=${OUTAGE_AT:-60} OUTAGE_SERVICES=collector-1 OUTAGE_ACTION=kill
    for i in $(seq 1 "$REPS"); do
      RETRIES=0 run "$PREFIX-e6c-noretry-$RATE-r$i" json "2C+2P, CH 1x1" "E6 collector-1 killed ${PROCESSOR_OUTAGE}s, no client retry"
      RETRIES=3 run "$PREFIX-e6c-retry3-$RATE-r$i" json "2C+2P, CH 1x1" "E6 collector-1 killed ${PROCESSOR_OUTAGE}s, 3 client retries"
    done ;;
  *) echo "unknown experiment $EXPERIMENT" >&2; exit 2 ;;
esac
log "done: $EXPERIMENT"
