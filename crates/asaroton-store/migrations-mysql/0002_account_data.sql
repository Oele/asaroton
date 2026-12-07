-- A committed counter and its business rows become visible in the same InnoDB
-- transaction. Replaying a partially committed migration preserves all positions.
CREATE TABLE IF NOT EXISTS sync_stream_positions (
    name VARBINARY(32) PRIMARY KEY,
    position BIGINT NOT NULL CHECK (position >= 0)
) ENGINE=InnoDB;

INSERT INTO sync_stream_positions (name, position) VALUES
    ('events', 0), ('account_data', 0), ('receipts', 0), ('to_device', 0),
    ('device_lists', 0), ('thread_subscriptions', 0), ('profile_updates', 0)
ON DUPLICATE KEY UPDATE name = sync_stream_positions.name;

-- Matrix identifiers and event types need not fit in an InnoDB index. The
-- prefix indexes narrow the candidates; writers hold the account_data stream
-- lock and compare the entire binary tuple before replacing or inserting.
CREATE TABLE IF NOT EXISTS account_data (
    stream_id BIGINT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    room_id LONGBLOB NOT NULL,
    data_type LONGBLOB NOT NULL,
    content LONGTEXT NOT NULL CHECK (JSON_VALID(content)),
    deleted BOOLEAN AS (JSON_TYPE(content) = 'OBJECT' AND JSON_LENGTH(content) = 0) STORED,
    INDEX account_data_key (user_id(191), room_id(191), data_type(191)),
    INDEX account_data_user_stream (user_id(191), stream_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS push_rules (
    stream_id BIGINT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    ruleset LONGTEXT NOT NULL CHECK (JSON_VALID(ruleset)),
    INDEX push_rules_user (user_id(191))
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

-- Colliding lock hashes would serialize two independent users; every lookup
-- and uniqueness decision for the actual filter still uses the full user ID.
CREATE TABLE IF NOT EXISTS filter_locks (
    user_hash BINARY(32) PRIMARY KEY
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS filters (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    filter_id BIGINT NOT NULL,
    filter_json LONGTEXT NOT NULL CHECK (JSON_VALID(filter_json)),
    INDEX filters_user_id (user_id(191), filter_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
