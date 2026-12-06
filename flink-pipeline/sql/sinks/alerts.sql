CREATE TEMPORARY TABLE vehicle_alerts WITH (
    'connector' = 'fleet',
    'role' = 'vehicle-monitor',
    'bootstrap' = '${bootstrap}',
    'alert-topic' = '${alert-topic}',
    'stop-after-ms' = '${stop-after-ms}',
    'monitor-stale-ms' = '${monitor-stale-ms}'
) LIKE telemetry (EXCLUDING OPTIONS);
