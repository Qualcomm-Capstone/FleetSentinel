CREATE TEMPORARY TABLE odd_alerts WITH (
    'connector' = 'fleet',
    'role' = 'odd-boundary',
    'bootstrap' = '${bootstrap}',
    'alert-topic' = '${alert-topic}',
    'odd-bounds' = '${odd-bounds}',
    'odd-sustained-ms' = '${odd-sustained-ms}'
) LIKE telemetry (EXCLUDING OPTIONS);
