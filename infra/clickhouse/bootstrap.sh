#!/bin/bash
# Invoked by the official image's local startup server, before network readiness.
set -euo pipefail
hash=$(printf %s "${CLICKHOUSE_INIT_PASSWORD:?}" | sha256sum | cut -d ' ' -f 1)
CLICKHOUSE_PASSWORD="$CLICKHOUSE_INIT_PASSWORD" timeout 35 clickhouse-client \
    --host 127.0.0.1 --user analytics_bootstrap --connect_timeout 2 \
    --receive_timeout 30 --send_timeout 30 --multiquery <<SQL
CREATE ROLE IF NOT EXISTS analytics_init_role;
GRANT ACCESS MANAGEMENT, CREATE DATABASE, CREATE TABLE, SELECT, INSERT ON *.* TO analytics_init_role WITH GRANT OPTION;
GRANT TABLE ENGINE ON MergeTree TO analytics_init_role;
GRANT TABLE ENGINE ON Distributed TO analytics_init_role;
GRANT REMOTE ON *.* TO analytics_init_role;
CREATE USER IF NOT EXISTS analytics_init IDENTIFIED WITH sha256_hash BY '$hash';
ALTER USER analytics_init IDENTIFIED WITH sha256_hash BY '$hash';
GRANT analytics_init_role TO analytics_init WITH ADMIN OPTION;
SET DEFAULT ROLE analytics_init_role TO analytics_init;
SQL
