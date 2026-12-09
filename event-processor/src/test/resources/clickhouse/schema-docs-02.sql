-- Test-only copy of the docs/02 §4 DDL, executed on every node. Not a migration.
CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events_local (
    website_id UUID,
    event_id UUID,
    visitor_id UUID,
    session_id UUID,
    event_type LowCardinality(String),
    page_path String,
    country LowCardinality(String),
    device_type LowCardinality(String),
    event_time DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC')
) ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (website_id, event_time, event_id);

CREATE TABLE IF NOT EXISTS analytics.events AS analytics.events_local
ENGINE = Distributed(analytics_cluster, analytics, events_local,
                     cityHash64(toString(website_id)))
SETTINGS skip_unavailable_shards = 0;
