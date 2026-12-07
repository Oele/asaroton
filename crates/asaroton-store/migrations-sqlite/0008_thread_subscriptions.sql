CREATE TABLE thread_subscriptions (
    user_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    thread_root TEXT NOT NULL,
    subscribed INTEGER NOT NULL CHECK (subscribed IN (0, 1)),
    automatic INTEGER NOT NULL CHECK (automatic IN (0, 1)),
    stream_id INTEGER NOT NULL,
    unsubscribed_at INTEGER,
    PRIMARY KEY (user_id, room_id, thread_root)
) STRICT, WITHOUT ROWID;
CREATE INDEX thread_subscriptions_stream_idx ON thread_subscriptions(user_id, stream_id);
