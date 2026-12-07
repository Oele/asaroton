-- The delivery marker survives retention of the local room history.
CREATE TABLE IF NOT EXISTS federation_delivered_rooms (
    destination_pk BIGINT NOT NULL,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id, 256))) STORED,
    stream_ordering BIGINT NOT NULL,
    UNIQUE KEY room_delivery (destination_pk, room_hash),
    KEY destination_stream (destination_pk, stream_ordering),
    FOREIGN KEY (destination_pk) REFERENCES federation_destinations (id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
