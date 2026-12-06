-- A durable row serializes each device/algorithm's uploads and claims. Digests
-- keep indexes within InnoDB's size budget; callers also compare the full IDs.
CREATE TABLE IF NOT EXISTS one_time_key_scopes (
    scope_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    device_id LONGBLOB NOT NULL,
    algorithm LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id, 256))) STORED,
    device_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(device_id, 256))) STORED,
    algorithm_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(algorithm, 256))) STORED,
    UNIQUE KEY scope_identity (user_hash, device_hash, algorithm_hash)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS one_time_keys (
    scope_id BIGINT NOT NULL,
    key_id LONGBLOB NOT NULL,
    key_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(key_id, 256))) STORED,
    key_json LONGTEXT NOT NULL,
    created_ts BIGINT NOT NULL,
    UNIQUE KEY key_identity (scope_id, key_hash),
    KEY oldest_key (scope_id, created_ts),
    FOREIGN KEY (scope_id) REFERENCES one_time_key_scopes (scope_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS fallback_keys (
    scope_id BIGINT PRIMARY KEY,
    key_id LONGBLOB NOT NULL,
    key_json LONGTEXT NOT NULL,
    used BOOLEAN NOT NULL,
    FOREIGN KEY (scope_id) REFERENCES one_time_key_scopes (scope_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
