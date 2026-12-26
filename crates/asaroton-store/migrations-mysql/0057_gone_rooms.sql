-- The rooms that were deleted here and that a user of this server was in before: the event that
-- ended the membership is all that is kept of such a room. A client that was away while the room
-- was deleted is told with it that the user left. The rows go after some time.
CREATE TABLE IF NOT EXISTS gone_rooms (
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id,256))) STORED,
    room_version LONGTEXT NOT NULL,
    event_id LONGBLOB NOT NULL,
    json LONGTEXT NOT NULL,
    -- The position from which the membership counted as ended.
    stream_ordering BIGINT NOT NULL,
    deleted_ts BIGINT NOT NULL,
    UNIQUE KEY gone_room (user_hash, room_hash)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
