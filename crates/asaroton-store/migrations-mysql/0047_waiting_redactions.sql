-- Accepted redactions that could not be applied yet, looked up by the event they name whenever
-- an event is stored (tracker #461). `reach` is what the redaction may redact.
CREATE TABLE IF NOT EXISTS waiting_redactions (
    event_pk BIGINT PRIMARY KEY,
    redacts LONGBLOB NOT NULL,
    redacts_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(redacts, 256))) STORED,
    reach VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    KEY waiting_target (redacts_hash),
    CHECK (reach IN ('room', 'server', 'sender')),
    FOREIGN KEY (event_pk) REFERENCES events (id) ON DELETE CASCADE
) ENGINE=InnoDB;
