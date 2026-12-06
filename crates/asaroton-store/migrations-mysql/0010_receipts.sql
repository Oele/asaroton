-- Federation can deliver a receipt before this server has its room, user or event.
-- The empty thread ID denotes the unthreaded receipt; "main" is a separate thread.
CREATE TABLE IF NOT EXISTS receipts (
    room_id LONGBLOB NOT NULL,
    user_id LONGBLOB NOT NULL,
    receipt_type LONGBLOB NOT NULL,
    thread_id LONGBLOB NOT NULL,
    event_id LONGBLOB NOT NULL,
    -- The writer serializes JSON. Preserve extensions deeper than MySQL native JSON allows.
    data LONGTEXT NOT NULL,
    stream_id BIGINT PRIMARY KEY,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id, 256))) STORED,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id, 256))) STORED,
    type_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(receipt_type, 256))) STORED,
    thread_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(thread_id, 256))) STORED,
    UNIQUE KEY receipt_identity (room_hash, user_hash, type_hash, thread_hash),
    KEY receipts_by_room (room_hash, stream_id),
    KEY receipts_by_user (user_hash, stream_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
