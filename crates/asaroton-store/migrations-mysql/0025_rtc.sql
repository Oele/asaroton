CREATE TABLE IF NOT EXISTS openid_tokens (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    token LONGBLOB NOT NULL,
    token_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(token,256))) STORED,
    user_id LONGBLOB NOT NULL,
    expires_ts BIGINT NOT NULL,
    UNIQUE KEY openid_identity (token_hash),
    KEY openid_expiry (expires_ts)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS rtc_participants (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    lk_room LONGBLOB NOT NULL,
    lk_room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(lk_room,256))) STORED,
    lk_identity LONGBLOB NOT NULL,
    lk_identity_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(lk_identity,256))) STORED,
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id,256))) STORED,
    issued_ts BIGINT NOT NULL,
    UNIQUE KEY participant_identity (lk_room_hash, lk_identity_hash),
    KEY participant_owner (room_hash, user_hash),
    KEY participant_issued (issued_ts)
) ENGINE=InnoDB;

-- Delegation belongs to the particular delayed send, independently of the
-- participant's token record. Pruning that send also removes its delegation.
CREATE TABLE IF NOT EXISTS rtc_delegated_leaves (
    delay_pk BIGINT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    room_id LONGBLOB NOT NULL,
    lk_room LONGBLOB NOT NULL,
    lk_room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(lk_room,256))) STORED,
    lk_identity LONGBLOB NOT NULL,
    lk_identity_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(lk_identity,256))) STORED,
    created_ts BIGINT NOT NULL,
    connected_ts BIGINT,
    FOREIGN KEY (delay_pk) REFERENCES delayed_events(id) ON DELETE CASCADE,
    UNIQUE KEY delegated_participant (lk_room_hash, lk_identity_hash)
) ENGINE=InnoDB;
