-- Bans and kicks that are not in the state of their room, as they cite a member event of their user
-- that cannot be checked here. What that user sends is soft-failed as long as such a row counts.
CREATE TABLE IF NOT EXISTS held_bans (
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id,256))) STORED,
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    event_id LONGBLOB NOT NULL,
    is_ban BOOLEAN NOT NULL,
    depth BIGINT NOT NULL,
    -- The member event of the user in the state of the room by then.
    member_event LONGBLOB,
    UNIQUE KEY held_user (room_hash, user_hash)
) ENGINE=InnoDB;
