-- The to-device messages other servers sent (`m.direct_to_device`), by the `message_id` that
-- the sending server gave each. The server-server API has that ID "used for idempotence": a
-- server sends a transaction again until it is answered with 200, and a message that was
-- taken in at the first attempt must not reach the devices twice (tracker issue 114). Kept
-- for a day, like the answers in `federation_received_transactions`.
CREATE TABLE federation_received_to_device (
    origin       TEXT NOT NULL,
    message_id   TEXT NOT NULL,
    received_ts  BIGINT NOT NULL,
    PRIMARY KEY (origin, message_id)
);
CREATE INDEX federation_received_to_device_ts_idx ON federation_received_to_device (received_ts);
