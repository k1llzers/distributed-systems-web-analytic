-- Validate this on EACH node, not just the coordinator.
SELECT throwIf(count() != 2
    OR countIf(shard_num=1 AND shard_weight=1 AND replica_num=1 AND host_name='clickhouse-1' AND port=9000) != 1
    OR countIf(shard_num=2 AND shard_weight=1 AND replica_num=1 AND host_name='clickhouse-2' AND port=9000) != 1,
    'Expected analytics_cluster 2x1 with equal weights')
FROM system.clusters WHERE cluster='analytics_cluster';

SELECT throwIf(count() != 2 OR countIf(columns = [
    ('website_id','UUID'), ('event_id','UUID'), ('visitor_id','UUID'), ('session_id','UUID'),
    ('event_type','LowCardinality(String)'), ('page_path','String'),
    ('country','LowCardinality(String)'), ('device_type','LowCardinality(String)'),
    ('event_time', 'DateTime64(3, \'UTC\')'), ('received_at', 'DateTime64(3, \'UTC\')')]) != 2,
    'Storage columns differ from the INSERT contract')
FROM (
    SELECT table, arraySort(x -> x.1, groupArray((position, name, type))) AS ordered,
           arrayMap(x -> (x.2, x.3), ordered) AS columns
    FROM system.columns WHERE database='analytics' AND table IN ('events','events_local') GROUP BY table
);

SELECT throwIf(countIf(name='events_local' AND engine='MergeTree'
    AND partition_key='toYYYYMM(event_time)' AND sorting_key='website_id, event_time, event_id') != 1
    OR countIf(name='events' AND engine='Distributed'
    AND engine_full = 'Distributed(\'analytics_cluster\', \'analytics\', \'events_local\', cityHash64(toString(website_id))) SETTINGS skip_unavailable_shards = 0') != 1,
    'Storage engines/keys differ from the 2x1 contract')
FROM system.tables WHERE database='analytics' AND name IN ('events','events_local');
