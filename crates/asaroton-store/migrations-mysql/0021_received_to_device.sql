CREATE TABLE IF NOT EXISTS federation_received_to_device (
    origin LONGBLOB NOT NULL,
    origin_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(origin,256))) STORED,
    message_id LONGBLOB NOT NULL,
    message_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(message_id,256))) STORED,
    received_ts BIGINT NOT NULL,
    UNIQUE KEY received_identity (origin_hash, message_hash),
    KEY received_expiry (received_ts)
) ENGINE=InnoDB;

-- Version 18 already had an inbox. Preserve both its rows and an advanced
-- cursor whose most recent messages have already been acknowledged.
UPDATE sync_stream_positions
SET position=GREATEST(position,(SELECT COALESCE(MAX(stream_id),0) FROM to_device_messages))
WHERE name='to_device';
