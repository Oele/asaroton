-- Profile and erasure notifications also identify users independently of a
-- present local account. The full protocol IDs are retained alongside their digest indexes.
CREATE TABLE IF NOT EXISTS profile_updates (
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    field_id LONGBLOB NOT NULL,
    field_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(field_id,256))) STORED,
    stream_id BIGINT PRIMARY KEY,
    UNIQUE KEY profile_field_update (user_hash, field_hash)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS erased_users (
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    erased_at BIGINT NOT NULL,
    erased_ts BIGINT NOT NULL,
    UNIQUE KEY erased_user_identity (user_hash)
) ENGINE=InnoDB;

-- An inbox belongs to one device incarnation. Its messages follow the device
-- on deletion even when another device reuses its Matrix device ID later.
CREATE TABLE IF NOT EXISTS to_device_messages (
    stream_id BIGINT PRIMARY KEY,
    device_pk BIGINT NOT NULL,
    sender LONGBLOB NOT NULL,
    event_type LONGBLOB NOT NULL,
    content LONGTEXT NOT NULL,
    created_ts BIGINT NOT NULL,
    KEY device_inbox (device_pk, stream_id),
    FOREIGN KEY (device_pk) REFERENCES devices(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
