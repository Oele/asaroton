-- The rooms that were deleted here and that a user of this server was in before: the event that
-- ended the membership is all that is kept of such a room. A client that was away while the room
-- was deleted is told with it that the user left. The rows go after some time.
CREATE TABLE gone_rooms (
    user_id         TEXT NOT NULL,
    room_id         TEXT NOT NULL,
    room_version    TEXT NOT NULL,
    event_id        TEXT NOT NULL,
    json            TEXT NOT NULL,
    -- The position from which the membership counted as ended.
    stream_ordering BIGINT NOT NULL,
    deleted_ts      BIGINT NOT NULL,
    PRIMARY KEY (user_id, room_id)
);
