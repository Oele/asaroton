-- One high-water mark per destination and room for acknowledged outbound events.
CREATE TABLE federation_delivered_rooms (
    destination TEXT NOT NULL,
    room_id TEXT NOT NULL,
    stream_ordering BIGINT NOT NULL,
    PRIMARY KEY (destination, room_id)
);
CREATE INDEX federation_delivered_stream_idx
    ON federation_delivered_rooms (destination, stream_ordering);
