-- Relations can precede their target. Index a digest for lookup, but compare
-- the complete target bytes. Event verdicts and ordering stay on the event.
CREATE TABLE IF NOT EXISTS event_relations (
    event_pk BIGINT PRIMARY KEY,
    target_id LONGBLOB NOT NULL,
    target_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(target_id, 256))) STORED,
    relation_type LONGBLOB NOT NULL,
    KEY relation_target (target_hash, event_pk),
    FOREIGN KEY (event_pk) REFERENCES events (id) ON DELETE CASCADE
) ENGINE=InnoDB;
