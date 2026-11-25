-- Apply 001-schema.sql first. Re-running this backfill or overlapping the live
-- MV is safe because every vehicle/minute contributes the same identity.
INSERT INTO fleet.operational_rollup (day_utc, vehicle_id, metric, hour_utc, observed_minutes)
SELECT
    toStartOfDay(sensor_time)::DateTime('UTC') AS day_utc,
    toString(vehicle_id) AS vehicle_id,
    arrayJoin(if(values_num['mission_active'] = 1,
        ['STATUS_MINUTE', 'ACTIVE_MINUTE'], ['STATUS_MINUTE'])) AS metric,
    toStartOfHour(sensor_time)::DateTime('UTC') AS hour_utc,
    groupBitmapState(toUInt32(intDiv(toUnixTimestamp(sensor_time), 60))) AS observed_minutes
FROM fleet.signals
WHERE sensor_time >= toStartOfDay(now('UTC')) - INTERVAL 364 DAY
    AND channel = 'fleet_status' AND mapContains(values_num, 'mission_active')
    AND values_num['mission_active'] IN (0, 1)
GROUP BY day_utc, vehicle_id, metric, hour_utc;
