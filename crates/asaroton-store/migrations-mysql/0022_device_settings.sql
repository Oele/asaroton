-- A dehydrated device belongs to one device incarnation. Deleting the device
-- also discards its encrypted payload, even when the Matrix ID is later reused.
CREATE TABLE IF NOT EXISTS dehydrated_devices (
    user_pk BIGINT PRIMARY KEY,
    device_pk BIGINT NOT NULL,
    device_data LONGTEXT NOT NULL,
    created_ts BIGINT NOT NULL,
    FOREIGN KEY (user_pk) REFERENCES users(id) ON DELETE CASCADE,
    FOREIGN KEY (device_pk) REFERENCES devices(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS pushers (
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    app_id LONGBLOB NOT NULL,
    app_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(app_id,256))) STORED,
    pushkey LONGBLOB NOT NULL,
    pushkey_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(pushkey,256))) STORED,
    kind LONGBLOB NOT NULL,
    app_display_name LONGTEXT NOT NULL,
    device_display_name LONGTEXT NOT NULL,
    profile_tag LONGTEXT,
    lang LONGTEXT NOT NULL,
    data LONGTEXT NOT NULL,
    created_ts BIGINT NOT NULL,
    access_token LONGBLOB,
    UNIQUE KEY pusher_identity (user_hash,app_hash,pushkey_hash),
    KEY pusher_kind (kind(16))
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
