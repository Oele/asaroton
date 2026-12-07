-- Federation can request a number for an imported device with no recorded
-- change. Reservations advance independently of the visible /sync cursor.
CREATE TABLE IF NOT EXISTS device_list_reservations (
    singleton TINYINT PRIMARY KEY CHECK (singleton = 1),
    position BIGINT NOT NULL CHECK (position >= 0)
) ENGINE=InnoDB;

INSERT INTO device_list_reservations (singleton, position) VALUES (1, 0)
ON DUPLICATE KEY UPDATE singleton=device_list_reservations.singleton;

-- A change also represents a removed device, remote user or cross-signing
-- update. It need not refer to an existing local account or device.
CREATE TABLE IF NOT EXISTS device_list_changes (
    stream_id BIGINT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    device_id LONGBLOB,
    device_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(device_id,256))) STORED,
    changed_ts BIGINT NOT NULL,
    KEY changes_by_user (user_hash,stream_id),
    KEY changes_by_device (user_hash,device_hash,stream_id)
) ENGINE=InnoDB;
