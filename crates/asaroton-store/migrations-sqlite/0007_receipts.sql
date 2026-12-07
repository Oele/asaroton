-- An incoming receipt can arrive before its event or refer to a remote user.
CREATE TABLE receipts (
    room_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    receipt_type TEXT NOT NULL,
    thread_id TEXT NOT NULL DEFAULT '',
    event_id TEXT NOT NULL,
    data TEXT NOT NULL CHECK (json_valid(data)),
    stream_id INTEGER NOT NULL,
    PRIMARY KEY (room_id, user_id, receipt_type, thread_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX receipts_room_stream_idx ON receipts (room_id, stream_id);
CREATE INDEX receipts_user_idx ON receipts (user_id);
CREATE UNIQUE INDEX receipts_stream_id_idx ON receipts (stream_id);
