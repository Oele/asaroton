-- Of the rooms that were deleted here, the events that ended a membership and that an application
-- service has not had yet. They go to it in order with the other events, and are deleted once it
-- has them, or after some time.
CREATE TABLE IF NOT EXISTS appservice_leaves (
    appservice_id LONGBLOB NOT NULL,
    service_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(appservice_id,256))) STORED,
    -- The position that the event had in the event stream.
    stream_ordering BIGINT NOT NULL,
    event_id LONGBLOB NOT NULL,
    room_version LONGTEXT NOT NULL,
    json LONGTEXT NOT NULL,
    kept_ts BIGINT NOT NULL,
    UNIQUE KEY appservice_leave (service_hash, stream_ordering)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
