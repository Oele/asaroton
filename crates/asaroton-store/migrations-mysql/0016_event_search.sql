-- Word search keeps a digest for each normalized word position. Retaining the
-- searchable text itself is optional and can be enabled or backfilled separately.
CREATE TABLE IF NOT EXISTS event_search (
    event_pk BIGINT PRIMARY KEY,
    value LONGTEXT,
    msgtype LONGBLOB,
    has_url BOOLEAN NOT NULL,
    has_link BOOLEAN NOT NULL,
    FOREIGN KEY (event_pk) REFERENCES events (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS event_search_terms (
    event_pk BIGINT NOT NULL,
    position BIGINT NOT NULL,
    term_hash BINARY(32) NOT NULL,
    PRIMARY KEY (event_pk, position),
    KEY search_term (term_hash, event_pk, position),
    FOREIGN KEY (event_pk) REFERENCES event_search (event_pk) ON DELETE CASCADE
) ENGINE=InnoDB;
