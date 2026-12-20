CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS counters (
    stream TEXT PRIMARY KEY,
    next_seq INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox (
    stream TEXT,
    seq INTEGER,
    kind TEXT,
    payload BLOB,
    created_ms INTEGER,
    interval_ms INTEGER,
    PRIMARY KEY (stream, seq)
);

CREATE TABLE IF NOT EXISTS batches (
    stream TEXT PRIMARY KEY,
    wire BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS ring (
    id INTEGER PRIMARY KEY,
    created_ms INTEGER,
    payload BLOB NOT NULL,
    kind TEXT NOT NULL DEFAULT 'signal',
    sensor_time_us INTEGER
);

CREATE INDEX IF NOT EXISTS ring_time ON ring(created_ms);

CREATE TABLE IF NOT EXISTS history_pending (
    ring_id INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS delivery_pending (
    ring_id INTEGER PRIMARY KEY,
    channel TEXT NOT NULL,
    kind TEXT NOT NULL,
    ready INTEGER NOT NULL DEFAULT 0,
    interval_ms INTEGER NOT NULL DEFAULT 1000
);

CREATE INDEX IF NOT EXISTS delivery_channel ON delivery_pending(ready, channel, ring_id);

CREATE INDEX IF NOT EXISTS delivery_ready ON delivery_pending(ready, ring_id) WHERE ready = 1;

CREATE TABLE IF NOT EXISTS raw_export_context_refs (
    request_id TEXT NOT NULL,
    record_id INTEGER NOT NULL,
    PRIMARY KEY (request_id, record_id)
);

CREATE INDEX IF NOT EXISTS export_context_record ON raw_export_context_refs(record_id);

CREATE TABLE IF NOT EXISTS receipts (
    id TEXT PRIMARY KEY,
    command BLOB,
    result BLOB
);

CREATE TABLE IF NOT EXISTS usage (
    name TEXT PRIMARY KEY,
    bytes INTEGER NOT NULL
);

INSERT OR IGNORE INTO usage SELECT 'outbox', COALESCE(SUM(length(payload)), 0) FROM outbox;
INSERT OR IGNORE INTO usage SELECT 'ring', COALESCE(SUM(length(payload)), 0) FROM ring;

CREATE TRIGGER IF NOT EXISTS outbox_insert AFTER INSERT ON outbox
BEGIN
    UPDATE usage SET bytes = bytes + length(NEW.payload) WHERE name = 'outbox';
END;

CREATE TRIGGER IF NOT EXISTS outbox_delete AFTER DELETE ON outbox
BEGIN
    UPDATE usage SET bytes = bytes - length(OLD.payload) WHERE name = 'outbox';
END;

CREATE TRIGGER IF NOT EXISTS ring_insert AFTER INSERT ON ring
BEGIN
    UPDATE usage SET bytes = bytes + length(NEW.payload) WHERE name = 'ring';
END;

CREATE TRIGGER IF NOT EXISTS ring_delete AFTER DELETE ON ring
BEGIN
    UPDATE usage SET bytes = bytes - length(OLD.payload) WHERE name = 'ring';
END;

CREATE TABLE IF NOT EXISTS raw_anomaly_episodes (
    event_us INTEGER PRIMARY KEY,
    request_id TEXT NOT NULL
);
