-- A missing dependency can put an event on the retry list before its PDU or room is stored.
CREATE TABLE IF NOT EXISTS events_awaiting_auth (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    event_id LONGBLOB NOT NULL,
    event_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(event_id,256))) STORED,
    room_id LONGBLOB NOT NULL,
    room_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(room_id,256))) STORED,
    origin LONGBLOB NOT NULL,
    first_ts BIGINT NOT NULL,
    next_try_ts BIGINT NOT NULL,
    tries INT NOT NULL DEFAULT 0,
    UNIQUE KEY awaiting_event (event_hash),
    KEY next_check (next_try_ts),
    KEY oldest_first (first_ts, id),
    KEY room_queue (room_hash, first_ts)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS appservice_positions (
    appservice_id LONGBLOB NOT NULL,
    service_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(appservice_id,256))) STORED,
    stream_ordering BIGINT NOT NULL,
    UNIQUE KEY application_service (service_hash)
) ENGINE=InnoDB;
