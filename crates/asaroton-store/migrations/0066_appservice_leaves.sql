-- Of the rooms that were deleted here, the events that ended a membership and that an application
-- service has not had yet. They go to it in order with the other events, and are deleted once it
-- has them, or after some time.
CREATE TABLE appservice_leaves (
    appservice_id   TEXT NOT NULL,
    -- The position that the event had in the event stream.
    stream_ordering BIGINT NOT NULL,
    event_id        TEXT NOT NULL,
    room_version    TEXT NOT NULL,
    json            TEXT NOT NULL,
    kept_ts         BIGINT NOT NULL,
    PRIMARY KEY (appservice_id, stream_ordering)
);
