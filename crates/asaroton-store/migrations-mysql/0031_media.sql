-- File contents are owned by the media service. Keep the reservation metadata
-- and cache accounting here, including thumbnails recorded before their media.
CREATE TABLE IF NOT EXISTS media (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    server_name LONGBLOB NOT NULL,
    media_id LONGBLOB NOT NULL,
    server_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(server_name,256))) STORED,
    media_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(media_id,256))) STORED,
    user_id LONGTEXT,
    content_type LONGTEXT,
    size BIGINT,
    upload_name LONGTEXT,
    sha256 LONGTEXT,
    created_ts BIGINT NOT NULL,
    uploaded_ts BIGINT,
    quarantined BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE KEY media_identity (server_hash,media_hash),
    KEY media_oldest (quarantined,created_ts)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS media_thumbnails (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    server_name LONGBLOB NOT NULL,
    media_id LONGBLOB NOT NULL,
    server_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(server_name,256))) STORED,
    media_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(media_id,256))) STORED,
    width INT NOT NULL,
    height INT NOT NULL,
    method LONGBLOB NOT NULL,
    method_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(method,256))) STORED,
    content_type LONGTEXT NOT NULL,
    size BIGINT NOT NULL,
    UNIQUE KEY thumbnail_identity (server_hash,media_hash,width,height,method_hash)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS server_settings (
    name VARBINARY(255) PRIMARY KEY,
    value LONGTEXT NOT NULL
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
