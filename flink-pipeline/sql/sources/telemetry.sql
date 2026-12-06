CREATE TEMPORARY TABLE telemetry (
    vehicle_id STRING,
    boot_id STRING,
    seq BIGINT,
    stream_id STRING,
    source_boot_id STRING,
    report_interval_ms BIGINT,
    kind STRING,
    channel STRING,
    observed_at TIMESTAMP_LTZ(6),
    speed_mps DOUBLE,
    lat DOUBLE,
    lon DOUBLE,
    observation ${observation-type},
    payload BYTES
) WITH (
    'connector' = 'fleet',
    'role' = 'telemetry',
    'bootstrap' = '${bootstrap}',
    'topic' = '${topic}',
    'group' = '${group}',
    'dedup-window' = '${dedup-window}',
    'job' = '${job}'
);
