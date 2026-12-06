-- Full protocol IDs may exceed the InnoDB index limit. A digest finds a
-- candidate; the store compares the complete bytes before accepting a match.
CREATE TABLE IF NOT EXISTS rooms (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id, 256))) STORED,
    room_version LONGTEXT NOT NULL,
    creator LONGTEXT,
    is_public BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_public IN (0, 1)),
    created_ts BIGINT NOT NULL,
    UNIQUE KEY room_identity (room_hash),
    KEY public_rooms (is_public, created_ts)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

-- A directory alias may point at a remote room whose metadata is unknown here.
CREATE TABLE IF NOT EXISTS room_aliases (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    alias LONGBLOB NOT NULL,
    alias_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(alias, 256))) STORED,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id, 256))) STORED,
    creator LONGTEXT,
    created_ts BIGINT NOT NULL,
    UNIQUE KEY alias_identity (alias_hash),
    KEY aliases_by_room (room_hash, created_ts)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
