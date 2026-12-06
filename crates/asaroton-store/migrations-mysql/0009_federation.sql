-- All producers lock the destination before replacing its ephemeral updates.
-- Keep its protocol spelling alongside an indexable fixed-width lookup key.
CREATE TABLE IF NOT EXISTS federation_destinations (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    destination LONGBLOB NOT NULL,
    destination_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(destination, 256))) STORED,
    failure_ts BIGINT,
    retry_last_ts BIGINT,
    retry_interval_ms BIGINT NOT NULL DEFAULT 0,
    last_successful_ts BIGINT,
    last_failure LONGTEXT,
    UNIQUE KEY destination_identity (destination_hash),
    KEY first_failure (failure_ts)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS federation_outbox (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    destination_pk BIGINT NOT NULL,
    event_id LONGBLOB,
    edu_json LONGTEXT,
    edu_type LONGBLOB,
    is_edu BOOLEAN GENERATED ALWAYS AS (event_id IS NULL) STORED,
    replacement_key LONGBLOB,
    replacement_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(replacement_key, 256))) STORED,
    created_ts BIGINT NOT NULL,
    CHECK ((event_id IS NULL AND edu_json IS NOT NULL) OR
           (event_id IS NOT NULL AND edu_json IS NULL AND edu_type IS NULL AND replacement_key IS NULL)),
    KEY destination_kind_order (destination_pk, is_edu, id),
    UNIQUE KEY replacement_subject (destination_pk, replacement_hash),
    FOREIGN KEY (destination_pk) REFERENCES federation_destinations (id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS federation_received_transactions (
    origin_pk BIGINT NOT NULL,
    transaction_id LONGBLOB NOT NULL,
    transaction_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(transaction_id, 256))) STORED,
    response LONGTEXT NOT NULL,
    received_ts BIGINT NOT NULL,
    UNIQUE KEY origin_transaction (origin_pk, transaction_hash),
    KEY received_time (received_ts),
    FOREIGN KEY (origin_pk) REFERENCES federation_destinations (id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS federation_server_discovery (
    server_pk BIGINT PRIMARY KEY,
    host LONGTEXT NOT NULL,
    port SMALLINT UNSIGNED NOT NULL,
    host_header LONGTEXT NOT NULL,
    tls_name LONGTEXT NOT NULL,
    expires_ts BIGINT NOT NULL,
    FOREIGN KEY (server_pk) REFERENCES federation_destinations (id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

-- A remote invite can precede both the room and the local account's membership.
CREATE TABLE IF NOT EXISTS invite_state (
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id, 256))) STORED,
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id, 256))) STORED,
    state LONGTEXT NOT NULL,
    UNIQUE KEY invite_identity (room_hash, user_hash)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
