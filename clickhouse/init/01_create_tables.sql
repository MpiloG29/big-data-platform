CREATE DATABASE IF NOT EXISTS analytics;

-- Raw events exactly as received from Kafka, partitioned by day for fast range scans.
CREATE TABLE IF NOT EXISTS analytics.events_raw
(
    event_id   String,
    device_id  String,
    event_type LowCardinality(String),
    event_time DateTime,
    reading    Float64,
    location   LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (event_time, device_id);

-- Per-device, per-minute aggregates written by Spark.
-- Now carries event_type and location so downstream models need no inference.
CREATE TABLE IF NOT EXISTS analytics.device_metrics
(
    window_start DateTime,
    device_id    String,
    event_type   LowCardinality(String),
    location     LowCardinality(String),
    events       UInt64,
    avg_reading  Float64,
    min_reading  Float64,
    max_reading  Float64
)
ENGINE = ReplacingMergeTree
ORDER BY (window_start, device_id, event_type);

-- Hourly rollup pre-materialised for dashboard queries (populated by dbt).
CREATE TABLE IF NOT EXISTS analytics.device_health_summary
(
    metric_hour  DateTime,
    device_id    String,
    event_type   LowCardinality(String),
    location     LowCardinality(String),
    health_status LowCardinality(String),
    total_events UInt64,
    avg_reading  Float64,
    min_reading  Float64,
    max_reading  Float64
)
ENGINE = ReplacingMergeTree
ORDER BY (metric_hour, device_id, event_type);
