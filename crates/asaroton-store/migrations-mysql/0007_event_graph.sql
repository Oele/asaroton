-- A group's parent and an event's group must belong to the same room.
CREATE TABLE IF NOT EXISTS state_groups (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    room_pk BIGINT NOT NULL,
    prev_group BIGINT,
    UNIQUE KEY group_in_room (id, room_pk),
    FOREIGN KEY (room_pk) REFERENCES rooms (id),
    FOREIGN KEY (prev_group, room_pk) REFERENCES state_groups (id, room_pk)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    stream_ordering BIGINT NOT NULL UNIQUE,
    event_id LONGBLOB NOT NULL,
    event_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(event_id, 256))) STORED,
    room_pk BIGINT NOT NULL,
    event_type LONGBLOB NOT NULL,
    state_key LONGBLOB,
    sender LONGBLOB NOT NULL,
    origin_server_ts BIGINT NOT NULL,
    depth BIGINT NOT NULL,
    topo BIGINT NOT NULL,
    received_ts BIGINT NOT NULL,
    -- The PDU encoder supplies canonical signed JSON. Keep it as text without
    -- applying the independent depth limit of MySQL's native JSON parser.
    json LONGTEXT NOT NULL,
    original_json LONGTEXT,
    state_group BIGINT,
    rejected BOOLEAN NOT NULL DEFAULT FALSE,
    soft_failed BOOLEAN NOT NULL DEFAULT FALSE,
    outlier BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE KEY event_identity (event_hash),
    UNIQUE KEY event_in_room (id, room_pk),
    KEY timeline (room_pk, stream_ordering),
    FOREIGN KEY (room_pk) REFERENCES rooms (id),
    FOREIGN KEY (state_group, room_pk) REFERENCES state_groups (id, room_pk)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

-- A referenced event may arrive later. Preserve its complete identifier and
-- constrain the known source of the edge by its stable surrogate.
CREATE TABLE IF NOT EXISTS event_edges (
    event_pk BIGINT NOT NULL,
    prev_event_id LONGBLOB NOT NULL,
    prev_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(prev_event_id, 256))) STORED,
    UNIQUE KEY event_predecessor (event_pk, prev_hash),
    KEY predecessor_events (prev_hash),
    FOREIGN KEY (event_pk) REFERENCES events (id) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS event_auth (
    event_pk BIGINT NOT NULL,
    auth_event_id LONGBLOB NOT NULL,
    auth_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(auth_event_id, 256))) STORED,
    UNIQUE KEY event_auth_target (event_pk, auth_hash),
    KEY auth_dependents (auth_hash),
    FOREIGN KEY (event_pk) REFERENCES events (id) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS missing_events (
    room_pk BIGINT NOT NULL,
    event_id LONGBLOB NOT NULL,
    event_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(event_id, 256))) STORED,
    referenced_by BIGINT NOT NULL,
    UNIQUE KEY missing_predecessor (room_pk, event_hash, referenced_by),
    FOREIGN KEY (referenced_by, room_pk) REFERENCES events (id, room_pk) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS forward_extremities (
    room_pk BIGINT NOT NULL,
    event_pk BIGINT NOT NULL,
    PRIMARY KEY (room_pk, event_pk),
    FOREIGN KEY (event_pk, room_pk) REFERENCES events (id, room_pk) ON DELETE CASCADE
) ENGINE=InnoDB;
