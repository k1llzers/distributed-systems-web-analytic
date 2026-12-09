#!/bin/bash
# Appends one synthetic row per run; never deletes data.
set -euo pipefail
query() {
    local user=$1 password=$2 sql=$3
    CLICKHOUSE_PASSWORD="$password" timeout 35 clickhouse-client --host clickhouse-1 \
        --user "$user" --connect_timeout 2 --receive_timeout 30 --query "$sql"
}
admin() { query analytics_init "$CLICKHOUSE_INIT_PASSWORD" "$1"; }
writer() { query "$CLICKHOUSE_WRITER_USER" "$CLICKHOUSE_WRITER_PASSWORD" "$1"; }
reader() { query "$CLICKHOUSE_READER_USER" "$CLICKHOUSE_READER_PASSWORD" "$1"; }
deny() {
    local error
    if error=$("$@" 2>&1); then echo 'Forbidden query unexpectedly succeeded' >&2; exit 1; fi
    [[ "$error" == *ACCESS_DENIED* || "$error" == *SETTING_CONSTRAINT_VIOLATION* ]] || {
        echo "$error" >&2; exit 1;
    }
}
site=$(admin 'SELECT toString(generateUUIDv4())')
admin "SELECT cluster, shard_num, replica_num, host_name, port FROM system.clusters WHERE cluster='analytics_cluster'"
admin "SELECT name, engine_full, partition_key, sorting_key FROM system.tables WHERE database='analytics'"
[[ $(writer "SELECT toUInt8(getSetting('async_insert')), toUInt8(getSetting('distributed_foreground_insert')), toUInt8(getSetting('skip_unavailable_shards'))") == $'0\t1\t0' ]]
writer "INSERT INTO analytics.events (website_id,event_id,visitor_id,session_id,event_type,page_path,country,device_type,event_time,received_at) VALUES ('$site','$site','$site','$site','PAGE_VIEW','/s03-smoke','UA','MOBILE',fromUnixTimestamp64Milli(1796119200123),fromUnixTimestamp64Milli(1796119200456))"
[[ $(reader "SELECT count() FROM analytics.events WHERE website_id='$site' AND toUnixTimestamp64Milli(event_time)=1796119200123 AND toUnixTimestamp64Milli(received_at)=1796119200456") == 1 ]]
# Force native remote forwarding as well as the normal local-replica optimization.
[[ $(reader "SELECT count() FROM analytics.events WHERE website_id='$site' SETTINGS prefer_localhost_replica=0") == 1 ]]
deny writer 'SELECT * FROM analytics.events LIMIT 1'
deny writer 'SELECT * FROM analytics.events_local LIMIT 1'
deny reader "INSERT INTO analytics.events (website_id) VALUES ('$site')"
deny reader 'CREATE TABLE analytics.forbidden (id UInt8) ENGINE=Memory'
deny writer 'CREATE USER forbidden_s03'
deny writer 'SELECT 1 SETTINGS async_insert=1'
deny writer 'SELECT 1 SETTINGS distributed_foreground_insert=0'
deny reader 'SELECT 1 SETTINGS skip_unavailable_shards=1'
echo 'OK: writer INSERT, reader SELECT, UTC milliseconds, 0/1/0 and denied privileges'
