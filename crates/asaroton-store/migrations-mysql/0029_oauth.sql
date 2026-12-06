-- The embedded authorization server owns the opaque bytes. Digests make even
-- long kind/key pairs indexable; the store compares both complete identifiers.
CREATE TABLE IF NOT EXISTS lithostroton_store (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    kind LONGBLOB NOT NULL,
    `key` LONGBLOB NOT NULL,
    `value` LONGBLOB NOT NULL,
    kind_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(kind,256))) STORED,
    key_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(`key`,256))) STORED,
    expires_at DOUBLE,
    UNIQUE KEY oauth_record (kind_hash,key_hash),
    KEY oauth_expiry (expires_at)
) ENGINE=InnoDB;
