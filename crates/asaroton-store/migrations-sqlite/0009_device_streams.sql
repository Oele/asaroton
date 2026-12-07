-- Devices imported without change rows still need distinct federation stream IDs.
-- Reserving those identifiers does not publish a change to incremental sync.
INSERT INTO sync_stream_positions (name, position)
SELECT 'reserved_device_list_ids', position FROM sync_stream_positions WHERE name = 'device_lists';

CREATE TABLE device_list_changes (
    stream_id INTEGER PRIMARY KEY,
    user_id TEXT NOT NULL,
    device_id TEXT,
    changed_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX device_list_changes_user_idx ON device_list_changes (user_id, stream_id);
CREATE INDEX device_list_changes_device_idx ON device_list_changes (user_id, device_id, stream_id);

CREATE TABLE to_device_messages (
    stream_id INTEGER PRIMARY KEY,
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    sender TEXT NOT NULL,
    event_type TEXT NOT NULL,
    content TEXT NOT NULL CHECK (json_valid(content)),
    created_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX to_device_recipient_idx ON to_device_messages (user_id, device_id, stream_id);

-- The service resolves the recipient list before calling the store. Deleting a
-- device must also clear messages accepted for its previous session.
CREATE TRIGGER delete_device_messages AFTER DELETE ON devices
BEGIN
    DELETE FROM to_device_messages WHERE user_id = OLD.user_id AND device_id = OLD.device_id;
END;

CREATE TABLE federation_received_to_device (
    origin TEXT NOT NULL,
    message_id TEXT NOT NULL,
    received_ts INTEGER NOT NULL,
    PRIMARY KEY (origin, message_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX federation_received_to_device_ts_idx ON federation_received_to_device (received_ts);
