CREATE TABLE live_viewers (
    id varchar(48) PRIMARY KEY,
    vehicle varchar(80) NOT NULL,
    camera varchar(32) NOT NULL,
    started_ms bigint NOT NULL,
    expires_ms bigint NOT NULL,
    present_until_ms bigint NOT NULL,
    connect_until_ms bigint NOT NULL,
    first_frame_ms bigint,
    ended varchar(20),
    peer varchar(48),
    mutation_version bigint NOT NULL DEFAULT 0
);
CREATE INDEX live_active ON live_viewers(vehicle, camera) WHERE ended IS NULL;

CREATE TABLE live_channels (
    vehicle varchar(80) NOT NULL,
    camera varchar(32) NOT NULL,
    generation varchar(32) NOT NULL,
    publish_token varchar(48) NOT NULL,
    relay boolean NOT NULL,
    PRIMARY KEY (vehicle, camera)
);

-- Keep the command version even when the last viewer leaves a vehicle.
CREATE TABLE live_versions (
    vehicle varchar(80) PRIMARY KEY,
    version bigint NOT NULL
);

CREATE TABLE live_commands (
    id varchar(80) PRIMARY KEY,
    queued bigint GENERATED ALWAYS AS IDENTITY,
    vehicle varchar(80) NOT NULL,
    kind varchar(32) NOT NULL,
    live_version bigint,
    owner_id varchar(80),
    request_id varchar(80),
    expires_ms bigint NOT NULL,
    desired text NOT NULL,
    reported text,
    completed boolean NOT NULL DEFAULT false
);
CREATE INDEX live_versions_by_vehicle ON live_commands(vehicle, live_version DESC) WHERE kind = 'live_sync';
CREATE INDEX live_pending ON live_commands(expires_ms) WHERE reported IS NULL;
CREATE INDEX live_exports ON live_commands(request_id, owner_id, queued) WHERE request_id IS NOT NULL;
