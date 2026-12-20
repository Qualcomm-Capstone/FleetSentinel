CREATE TABLE IF NOT EXISTS raw_files (
    id TEXT PRIMARY KEY,
    root TEXT NOT NULL,
    state TEXT NOT NULL,
    t_start_us INTEGER NOT NULL,
    t_end_us INTEGER NOT NULL,
    size_bytes INTEGER NOT NULL DEFAULT 0, sha256 TEXT,
    created_us INTEGER NOT NULL,
    metadata TEXT NOT NULL,
    job_id TEXT,
    receipt TEXT
);

CREATE INDEX IF NOT EXISTS raw_files_time ON raw_files(root, t_start_us, t_end_us);

CREATE TABLE IF NOT EXISTS raw_requests (
    id TEXT PRIMARY KEY,
    root TEXT NOT NULL,
    start_us INTEGER NOT NULL,
    end_us INTEGER NOT NULL,
    kind TEXT NOT NULL,
    accepted_us INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_selections (
    request_id TEXT NOT NULL,
    file_id TEXT NOT NULL,
    pinned INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (request_id, file_id)
);

CREATE INDEX IF NOT EXISTS raw_selections_file ON raw_selections(file_id, pinned);

CREATE TABLE IF NOT EXISTS raw_exports (
    id TEXT PRIMARY KEY,
    root TEXT NOT NULL,
    mode TEXT NOT NULL,
    camera TEXT,
    start_us INTEGER NOT NULL,
    end_us INTEGER NOT NULL,
    state TEXT NOT NULL,
    context TEXT NOT NULL,
    error TEXT
);

CREATE TABLE IF NOT EXISTS raw_export_inputs (
    request_id TEXT NOT NULL,
    file_id TEXT NOT NULL,
    limit_bytes INTEGER NOT NULL,
    metadata TEXT NOT NULL,
    PRIMARY KEY (request_id, file_id)
);

CREATE TABLE IF NOT EXISTS raw_export_context (
    request_id TEXT NOT NULL,
    record_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    payload BLOB NOT NULL,
    PRIMARY KEY (request_id, record_id)
);

CREATE TABLE IF NOT EXISTS raw_incident_limits (
    root TEXT PRIMARY KEY,
    max_bytes INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_export_reservations (
    request_id TEXT PRIMARY KEY,
    root TEXT NOT NULL,
    bytes INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_clip_rejections (
    request_id TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    rejected_us INTEGER NOT NULL,
    stage TEXT NOT NULL
);
