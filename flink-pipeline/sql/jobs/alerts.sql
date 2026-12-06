EXECUTE STATEMENT SET
BEGIN
    INSERT INTO odd_alerts
    SELECT *
    FROM telemetry
    WHERE kind = 'SIGNAL' AND channel = 'ego_pose';

    INSERT INTO vehicle_alerts
    SELECT *
    FROM telemetry
    WHERE kind = 'SIGNAL' AND channel = 'fleet_status';
END;
