-- Scheduled sends can carry opaque protocol IDs beyond the InnoDB key width.
-- Their transaction scope treats a missing device and an empty device alike.
CREATE TABLE IF NOT EXISTS delayed_events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    delay_id LONGBLOB NOT NULL,
    delay_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(delay_id,256))) STORED,
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    device_id LONGBLOB,
    device_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(COALESCE(device_id,_binary''),256))) STORED,
    txn_id LONGBLOB,
    txn_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(txn_id,256))) STORED,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id,256))) STORED,
    event_type LONGBLOB NOT NULL,
    type_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(event_type,256))) STORED,
    state_key LONGBLOB,
    state_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(state_key,256))) STORED,
    content LONGTEXT NOT NULL,
    delay_ms BIGINT NOT NULL,
    running_since BIGINT NOT NULL,
    created_ts BIGINT NOT NULL,
    finalised_ts BIGINT,
    finalised_event_id LONGBLOB,
    finalised_error LONGTEXT,
    sticky_marker LONGTEXT,
    sticky_duration_ms BIGINT,
    due_ts BIGINT GENERATED ALWAYS AS (IF(finalised_ts IS NULL, running_since + delay_ms, NULL)) STORED,
    UNIQUE KEY delay_identity (delay_hash),
    UNIQUE KEY device_transaction (user_hash, device_hash, txn_hash),
    KEY pending_by_user (user_hash, finalised_ts, created_ts),
    KEY pending_due (due_ts, created_ts),
    KEY state_tuple (room_hash, type_hash, state_hash, finalised_ts),
    KEY finalisation_time (finalised_ts)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

-- A sender's unsigned.delay_id survives pruning of the delayed send.
CREATE TABLE IF NOT EXISTS event_delay_ids (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    event_id LONGBLOB NOT NULL,
    event_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(event_id,256))) STORED,
    user_id LONGBLOB NOT NULL,
    delay_id LONGBLOB NOT NULL,
    UNIQUE KEY sent_event (event_hash)
) ENGINE=InnoDB;
