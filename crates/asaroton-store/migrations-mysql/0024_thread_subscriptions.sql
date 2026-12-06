-- Keep one current subscription or unsubscription per user, room and thread.
-- These protocol identities can refer to users, rooms or events not stored here.
CREATE TABLE IF NOT EXISTS thread_subscriptions (
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id,256))) STORED,
    thread_root LONGBLOB NOT NULL,
    root_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(thread_root,256))) STORED,
    subscribed BOOLEAN NOT NULL,
    automatic BOOLEAN NOT NULL DEFAULT FALSE,
    stream_id BIGINT PRIMARY KEY,
    unsubscribed_at BIGINT,
    UNIQUE KEY subscription_identity (user_hash,room_hash,root_hash),
    KEY subscription_changes (user_hash,stream_id),
    KEY subscription_room_roots (room_hash,root_hash)
) ENGINE=InnoDB;
