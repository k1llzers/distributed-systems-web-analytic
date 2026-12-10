#!/usr/bin/env bash
# Waits until the Processor consumer group has committed every record of the event topic
# (committed offset == log-end offset on every partition), i.e. committed group lag = 0 (docs/04 §3, step 5).
# Run it after the producers (Gatling) stopped. Bounded: fails after the deadline and prints the last state.
#
# Usage: wait-for-drain.sh [deadline-seconds=300] [snapshot-file]
# Env:   COMPOSE (default "docker compose"; add -p/-f for other projects), KAFKA_SERVICE (kafka),
#        KAFKA_BOOTSTRAP_SERVERS (kafka:9092), KAFKA_TOPIC (web-events.v1), KAFKA_GROUP_ID (web-event-processors-v1)
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite container paths (no-op elsewhere)

COMPOSE=${COMPOSE:-docker compose}
SERVICE=${KAFKA_SERVICE:-kafka}
BOOTSTRAP=${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}
TOPIC=${KAFKA_TOPIC:-web-events.v1}
GROUP=${KAFKA_GROUP_ID:-web-event-processors-v1}
DEADLINE_SECONDS=${1:-300}
SNAPSHOT=${2:-}

kafka() { $COMPOSE exec -T "$SERVICE" timeout 30 "/opt/kafka/bin/$1" --bootstrap-server "$BOOTSTRAP" "${@:2}"; }

# Prints "<partitions> <total log-end> <total committed> <total lag>"; lag counts a partition without a
# committed offset as fully unconsumed.
state() {
  local ends groups
  ends=$(kafka kafka-get-offsets.sh --topic "$TOPIC" --time -1) || return 1
  groups=$(kafka kafka-consumer-groups.sh --describe --group "$GROUP" 2>/dev/null) || groups=""
  awk -v topic="$TOPIC" '
    FNR == NR { split($0, f, ":"); if (f[1] == topic) end[f[2]] = f[3]; next }
    $2 == topic && $4 ~ /^[0-9]+$/ { committed[$3] = $4 }
    END {
      for (p in end) { n++; e += end[p]; c += committed[p] + 0; lag += end[p] - committed[p] }
      printf "%d %d %d %d\n", n, e, c, lag
    }' <(printf '%s\n' "$ends") <(printf '%s\n' "$groups")
}

start=$SECONDS
deadline=$((SECONDS + DEADLINE_SECONDS))
last=""
while true; do
  if last=$(state) && read -r partitions ends committed lag <<<"$last" && [[ $partitions -gt 0 && $lag -eq 0 ]]; then
    echo "[drain] committed lag 0 on $partitions partitions (log-end total $ends) after $((SECONDS - start)) s"
    break
  fi
  if (( SECONDS >= deadline )); then
    echo "[drain] ERROR: committed lag not 0 within ${DEADLINE_SECONDS}s; last state (partitions log-end committed lag): ${last:-unavailable}" >&2
    kafka kafka-consumer-groups.sh --describe --group "$GROUP" >&2 || true
    exit 1
  fi
  sleep 2 # polling interval, not a readiness assumption
done

if [[ -n "$SNAPSHOT" ]]; then
  { date -u +%Y-%m-%dT%H:%M:%SZ; kafka kafka-consumer-groups.sh --describe --group "$GROUP"; } > "$SNAPSHOT"
fi
