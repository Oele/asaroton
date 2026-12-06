-- Backup versions are numbered independently for each Matrix user. Keep the
-- allocator even after all versions have been deleted, so numbers never repeat.
CREATE TABLE IF NOT EXISTS key_backup_users (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    last_version BIGINT NOT NULL DEFAULT 0,
    UNIQUE KEY backup_owner (user_hash)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS key_backup_versions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_pk BIGINT NOT NULL,
    version BIGINT NOT NULL,
    algorithm LONGTEXT NOT NULL,
    etag BIGINT NOT NULL DEFAULT 0,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE KEY numbered_version (user_pk,version),
    FOREIGN KEY (user_pk) REFERENCES key_backup_users(id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS key_backup_keys (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    version_pk BIGINT NOT NULL,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id,256))) STORED,
    session_id LONGBLOB NOT NULL,
    session_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(session_id,256))) STORED,
    first_message_index BIGINT NOT NULL,
    forwarded_count BIGINT NOT NULL,
    is_verified BOOLEAN NOT NULL,
    session_data LONGTEXT NOT NULL,
    UNIQUE KEY backup_session (version_pk,room_hash,session_hash),
    FOREIGN KEY (version_pk) REFERENCES key_backup_versions(id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
