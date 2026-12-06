-- Digest indexes locate a candidate for an arbitrarily long Matrix state key.
-- Writers and readers compare the original type and key bytes before using it.
CREATE TABLE IF NOT EXISTS state_groups_state (
    state_group BIGINT NOT NULL,
    room_pk BIGINT NOT NULL,
    event_type LONGBLOB NOT NULL,
    state_key LONGBLOB NOT NULL,
    type_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(event_type,256))) STORED,
    key_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(state_key,256))) STORED,
    event_pk BIGINT NOT NULL,
    PRIMARY KEY (state_group, event_pk),
    UNIQUE KEY group_state_tuple (state_group, type_hash, key_hash),
    FOREIGN KEY (state_group, room_pk) REFERENCES state_groups (id, room_pk),
    FOREIGN KEY (event_pk, room_pk) REFERENCES events (id, room_pk)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS current_state_events (
    room_pk BIGINT NOT NULL,
    event_type LONGBLOB NOT NULL,
    state_key LONGBLOB NOT NULL,
    type_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(event_type,256))) STORED,
    key_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(state_key,256))) STORED,
    event_pk BIGINT PRIMARY KEY,
    membership LONGTEXT,
    UNIQUE KEY current_state_tuple (room_pk, type_hash, key_hash),
    FOREIGN KEY (event_pk, room_pk) REFERENCES events (id, room_pk)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS room_memberships (
    room_pk BIGINT NOT NULL,
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    membership LONGTEXT NOT NULL,
    event_pk BIGINT PRIMARY KEY,
    sender LONGBLOB NOT NULL,
    display_name LONGTEXT,
    avatar_url LONGTEXT,
    stream_ordering BIGINT NOT NULL,
    forgotten BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE KEY room_member (room_pk, user_hash),
    KEY memberships_by_user (user_hash, stream_ordering),
    KEY memberships_by_room (room_pk, stream_ordering),
    FOREIGN KEY (event_pk, room_pk) REFERENCES events (id, room_pk)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
