-- Forward mappings deduplicate sends. Reverse mappings echo a client ID only
-- to the account and device that sent the event. A device-less scope uses ''.
CREATE TABLE IF NOT EXISTS event_txn_ids (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    device_id LONGBLOB NOT NULL,
    txn_id LONGBLOB NOT NULL,
    event_id LONGBLOB NOT NULL,
    is_echo BOOLEAN NOT NULL CHECK (is_echo IN (0, 1)),
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    device_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(device_id,256))) STORED,
    lookup_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(IF(is_echo,event_id,txn_id),256))) STORED,
    event_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(event_id,256))) STORED,
    UNIQUE KEY txn_scope (user_hash, device_hash, is_echo, lookup_hash),
    KEY mapped_event (event_hash)
) ENGINE=InnoDB;
