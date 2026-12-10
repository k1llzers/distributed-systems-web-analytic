#!/bin/bash
set -euo pipefail
cd /opt/analytics
export CLICKHOUSE_PASSWORD="${CLICKHOUSE_INIT_PASSWORD:?}"
admin() {
    timeout 35 clickhouse-client --host "$node" --user analytics_init \
        --connect_timeout 2 --receive_timeout 30 --send_timeout 30 "$@"
}
# Poll BOTH authenticated nodes before applying any DDL. Calls and the overall wait are bounded.
for node in clickhouse-1 clickhouse-2; do
    deadline=$((SECONDS + 60))
    until timeout 5 clickhouse-client --host "$node" --user analytics_init \
        --connect_timeout 2 --receive_timeout 3 --send_timeout 3 --query 'SELECT 1' >/dev/null 2>&1; do
        if (( SECONDS >= deadline )); then
            echo "Initialization readiness failed: $node (60s budget)" >&2
            exit 1
        fi
        sleep 1 # bounded polling interval
    done
done
for node in clickhouse-1 clickhouse-2; do
    echo "Initializing $node"
admin --multiquery < schema.sql
for kind in WRITER READER; do
    user_var="CLICKHOUSE_${kind}_USER"
    password_var="CLICKHOUSE_${kind}_PASSWORD"
    user="${!user_var:?}"
    password="${!password_var:?}"
    [[ "$user" =~ ^[a-z][a-z0-9_]{0,62}$ ]] || { echo 'Invalid service username' >&2; exit 1; }
    [[ "$user" != analytics_init && "$user" != analytics_bootstrap && "$user" != default ]] || exit 1
    [[ "$CLICKHOUSE_WRITER_USER" != "$CLICKHOUSE_READER_USER" ]] || exit 1
    hash=$(printf %s "$password" | sha256sum | cut -d ' ' -f 1)
    role="analytics_${kind,,}_role"
    privilege=INSERT
    [[ "$kind" == WRITER ]] || privilege=SELECT
    admin --multiquery <<SQL
CREATE ROLE IF NOT EXISTS $role;
CREATE USER IF NOT EXISTS $user IDENTIFIED WITH sha256_hash BY '$hash';
ALTER USER $user IDENTIFIED WITH sha256_hash BY '$hash' DEFAULT DATABASE analytics;
REVOKE ALL ON *.* FROM $role;
REVOKE ALL ON *.* FROM $user;
GRANT $privilege ON analytics.events TO $role;
GRANT $privilege ON analytics.events_local TO $role;
GRANT $role TO $user;
SET DEFAULT ROLE $role TO $user;
SQL
done
admin --query "ALTER USER $CLICKHOUSE_WRITER_USER SETTINGS async_insert=0 MIN 0 MAX 0, distributed_foreground_insert=1 MIN 1 MAX 1, skip_unavailable_shards=0 MIN 0 MAX 0, max_execution_time=30 MAX 30"
admin --query "ALTER USER $CLICKHOUSE_READER_USER SETTINGS skip_unavailable_shards=0 MIN 0 MAX 0, max_execution_time=10 MAX 10"
admin --multiquery < sharded/verify-schema.sql
done
echo 'OK: analytics_cluster 2x1 schema and service roles initialized on BOTH nodes'
