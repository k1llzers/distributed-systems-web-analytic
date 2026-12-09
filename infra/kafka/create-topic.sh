#!/usr/bin/env bash
# One-shot Kafka initialization (docs/01 §4, docs/03 §1), run by the `kafka-init` Compose service.
# Creates the event topic if it does not exist, then verifies the actual topic and broker settings.
# Exits non-zero with an explanation if anything differs; it never alters an existing topic.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
TOPIC="${KAFKA_TOPIC:-web-events.v1}"
PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-6}"
REPLICATION_FACTOR="${KAFKA_TOPIC_REPLICATION_FACTOR:-1}"
RETENTION_MS="${KAFKA_TOPIC_RETENTION_MS:-259200000}"   # 72h
CLEANUP_POLICY="delete"
BROKER_ID="${KAFKA_BROKER_ID:-1}"
COMMAND_TIMEOUT="${KAFKA_INIT_COMMAND_TIMEOUT_SECONDS:-60}"
BIN="${KAFKA_BIN:-/opt/kafka/bin}"

log() { echo "[kafka-init] $*"; }
fail() { echo "[kafka-init] ERROR: $*" >&2; exit 1; }
# Every admin call is bounded; the broker is expected to be healthy already (Compose depends_on).
run() { timeout "$COMMAND_TIMEOUT" "$@"; }

# Value of `name` from `kafka-configs.sh --describe --all` output ("  name=value sensitive=... synonyms=...").
config_value() {
  sed -n "s/^[[:space:]]*$1=\([^[:space:]]*\).*/\1/p" <<<"$2" | head -n 1
}

log "bootstrap=$BOOTSTRAP topic=$TOPIC partitions=$PARTITIONS rf=$REPLICATION_FACTOR retention.ms=$RETENTION_MS"

broker_configs=$(run "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" \
  --describe --all --entity-type brokers --entity-name "$BROKER_ID") \
  || fail "cannot read configuration of broker $BROKER_ID at $BOOTSTRAP"
auto_create=$(config_value auto.create.topics.enable "$broker_configs")
[[ "$auto_create" == "false" ]] \
  || fail "broker auto.create.topics.enable is '$auto_create', expected 'false'"
offsets_rf=$(config_value offsets.topic.replication.factor "$broker_configs")
[[ "$offsets_rf" == "1" ]] \
  || fail "broker offsets.topic.replication.factor is '$offsets_rf', expected '1'"

run "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor "$REPLICATION_FACTOR" \
  --config "retention.ms=$RETENTION_MS" \
  --config "cleanup.policy=$CLEANUP_POLICY" \
  || fail "cannot create topic $TOPIC"

description=$(run "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC") \
  || fail "cannot describe topic $TOPIC"
actual_partitions=$(sed -n 's/.*PartitionCount:[[:space:]]*\([0-9]*\).*/\1/p' <<<"$description" | head -n 1)
actual_rf=$(sed -n 's/.*ReplicationFactor:[[:space:]]*\([0-9]*\).*/\1/p' <<<"$description" | head -n 1)

topic_configs=$(run "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" \
  --describe --all --entity-type topics --entity-name "$TOPIC") \
  || fail "cannot read configuration of topic $TOPIC"
actual_retention=$(config_value retention.ms "$topic_configs")
actual_cleanup=$(config_value cleanup.policy "$topic_configs")

errors=()
[[ "$actual_partitions" == "$PARTITIONS" ]] \
  || errors+=("partitions=$actual_partitions, expected $PARTITIONS (partition count must not change; use a fresh environment)")
[[ "$actual_rf" == "$REPLICATION_FACTOR" ]] \
  || errors+=("replication factor=$actual_rf, expected $REPLICATION_FACTOR")
[[ "$actual_retention" == "$RETENTION_MS" ]] \
  || errors+=("retention.ms=$actual_retention, expected $RETENTION_MS")
[[ "$actual_cleanup" == "$CLEANUP_POLICY" ]] \
  || errors+=("cleanup.policy=$actual_cleanup, expected $CLEANUP_POLICY")

if (( ${#errors[@]} > 0 )); then
  for error in "${errors[@]}"; do echo "[kafka-init] ERROR: topic $TOPIC: $error" >&2; done
  fail "existing topic $TOPIC does not match the contract; it was not modified"
fi

log "OK: $TOPIC partitions=$actual_partitions rf=$actual_rf retention.ms=$actual_retention cleanup.policy=$actual_cleanup; broker auto.create.topics.enable=false, offsets.topic.replication.factor=1"
