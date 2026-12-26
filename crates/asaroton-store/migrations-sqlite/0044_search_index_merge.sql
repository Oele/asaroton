-- The search index only marks the words of a deleted message as deleted. They leave the file when
-- the parts of the index are merged, which the server now does by itself, at most once a day and
-- in small steps. This row says whether there is a reason to, and how far it is.
CREATE TABLE search_index_merge (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    deleted BOOLEAN NOT NULL,
    active BOOLEAN NOT NULL,
    started_ts BIGINT NOT NULL,
    restarts INTEGER NOT NULL DEFAULT 0
);
-- What was deleted before this version is still in the index.
INSERT INTO search_index_merge (singleton, deleted, active, started_ts) VALUES (1, TRUE, FALSE, 0);

DROP TRIGGER event_search_remove_terms;
CREATE TRIGGER event_search_remove_terms AFTER DELETE ON event_search BEGIN
    DELETE FROM event_search_fts WHERE rowid = OLD.stream_ordering;
    UPDATE search_index_merge SET deleted = TRUE WHERE NOT deleted;
END;
