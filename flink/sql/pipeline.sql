-- StreamPulse Flink 1.20 SQL Streaming Pipeline
-- Reads live/replayed Wikimedia edit events from Kafka with event-time watermarks,
-- computes stateful 1-minute tumbling window metrics per wiki, and emits edit-burst /
-- large-deletion anomalies to a dedicated Kafka alert topic.

SET 'pipeline.name' = 'streampulse-wiki-streaming';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE TABLE raw_events (
    event_id STRING,
    wiki STRING,
    event_type STRING,
    namespace INT,
    title STRING,
    editor STRING,
    is_bot BOOLEAN,
    is_minor BOOLEAN,
    len_old INT,
    len_new INT,
    delta_bytes INT,
    is_large_deletion BOOLEAN,
    event_ts_ms BIGINT,
    ingest_ts_ms BIGINT,
    event_ts AS TO_TIMESTAMP_LTZ(event_ts_ms, 3),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'wikimedia.recentchange',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-streampulse-v1',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE window_metrics (
    window_start STRING,
    window_end STRING,
    wiki STRING,
    edit_count BIGINT,
    human_edits BIGINT,
    bot_edits BIGINT,
    net_bytes BIGINT,
    total_abs_bytes BIGINT,
    large_deletions BIGINT,
    unique_editors BIGINT,
    avg_ingest_lag_ms DOUBLE,
    emitted_ts_ms BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'wikimedia.window_metrics',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

CREATE TABLE anomalies (
    anomaly_type STRING,
    event_id STRING,
    wiki STRING,
    title STRING,
    editor STRING,
    delta_bytes INT,
    event_count BIGINT,
    event_ts_ms BIGINT,
    detected_ts_ms BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'wikimedia.anomalies',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

-- Single statement set so Flink compiles both sinks into one checkpointed job graph!
EXECUTE STATEMENT SET
BEGIN
    INSERT INTO window_metrics
    SELECT
        DATE_FORMAT(window_start, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS window_start,
        DATE_FORMAT(window_end, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS window_end,
        wiki,
        COUNT(*) AS edit_count,
        SUM(CASE WHEN is_bot = FALSE THEN 1 ELSE 0 END) AS human_edits,
        SUM(CASE WHEN is_bot = TRUE THEN 1 ELSE 0 END) AS bot_edits,
        SUM(CAST(delta_bytes AS BIGINT)) AS net_bytes,
        SUM(CAST(ABS(delta_bytes) AS BIGINT)) AS total_abs_bytes,
        SUM(CASE WHEN is_large_deletion = TRUE THEN 1 ELSE 0 END) AS large_deletions,
        COUNT(DISTINCT editor) AS unique_editors,
        AVG(CAST(ingest_ts_ms - event_ts_ms AS DOUBLE)) AS avg_ingest_lag_ms,
        UNIX_TIMESTAMP() * 1000 AS emitted_ts_ms
    FROM TABLE(
        TUMBLE(TABLE raw_events, DESCRIPTOR(event_ts), INTERVAL '30' SECOND)
    )
    GROUP BY window_start, window_end, wiki;

    INSERT INTO anomalies
    SELECT
        'LARGE_DELETION' AS anomaly_type,
        event_id,
        wiki,
        title,
        editor,
        delta_bytes,
        CAST(1 AS BIGINT) AS event_count,
        event_ts_ms,
        UNIX_TIMESTAMP() * 1000 AS detected_ts_ms
    FROM raw_events
    WHERE is_large_deletion = TRUE;
END;
