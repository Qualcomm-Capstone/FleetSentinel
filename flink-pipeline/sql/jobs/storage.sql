EXECUTE STATEMENT SET
BEGIN
    INSERT INTO clip_and_sensor_storage
    SELECT *
    FROM telemetry
    WHERE kind IN ('SIGNAL', 'PERCEPTION', 'SEGMENT');

    INSERT INTO rejected_records
    SELECT payload
    FROM telemetry
    WHERE kind = 'DLQ';
END;
