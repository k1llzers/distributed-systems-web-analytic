#!/usr/bin/env bash
# Exports the stored events of a run's sites as TSV "website_id<TAB>event_id<TAB>raw_rows", one line per distinct
# (website_id, event_id), via the Distributed table (all shards) and the read-only service user.
# Minimal stand-in for the storage DB adapter (owned by storage/analytics, S07); the oracle only needs this TSV.
#
# Usage: export-stored.sh <run-dir> [output=<run-dir>/stored.tsv.gz]
# Env:   COMPOSE (default "docker compose"), CLICKHOUSE_SERVICE (clickhouse-1),
#        CLICKHOUSE_READER_USER / CLICKHOUSE_READER_PASSWORD (analytics_reader / change-me-local)
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite container paths (no-op elsewhere)

RUN_DIR=${1:?usage: export-stored.sh <run-dir> [output]}
OUT=${2:-$RUN_DIR/stored.tsv.gz}
COMPOSE=${COMPOSE:-docker compose}
SERVICE=${CLICKHOUSE_SERVICE:-clickhouse-1}
USER_NAME=${CLICKHOUSE_READER_USER:-analytics_reader}
PASSWORD=${CLICKHOUSE_READER_PASSWORD:-change-me-local}

sites=$(tail -n +2 "$RUN_DIR/sites.csv" | cut -d, -f2 | tr -d '\r' | grep -E '^[0-9a-f-]{36}$' | sed "s/.*/'&'/" | paste -sd, -)
[[ -n "$sites" ]] || { echo "[export] ERROR: no sites in $RUN_DIR/sites.csv" >&2; exit 1; }

query="SELECT toString(website_id), toString(event_id), count()
FROM analytics.events
WHERE website_id IN (SELECT toUUID(arrayJoin([$sites])))
GROUP BY website_id, event_id
FORMAT TabSeparated"

printf '%s\n' "$query" \
  | $COMPOSE exec -T -e CLICKHOUSE_PASSWORD="$PASSWORD" "$SERVICE" \
      clickhouse-client --user "$USER_NAME" --connect_timeout 5 --receive_timeout 60 \
  | gzip > "$OUT"
echo "[export] $(gzip -dc "$OUT" | wc -l | tr -d ' ') distinct (website_id, event_id) pairs -> $OUT"
