CREATE TEMPORARY TABLE clip_and_sensor_storage WITH (
    'connector' = 'fleet',
    'role' = 'clickhouse',
    'clickhouse' = '${clickhouse}',
    'clickhouse-user' = '${clickhouse-user}',
    'clickhouse-password' = '${clickhouse-password}',
    'batch-size' = '${batch-size}'
) LIKE telemetry (EXCLUDING OPTIONS);
