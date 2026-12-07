-- Word mode stores the token index without a second copy of the message body.
-- Only substring mode or an explicit backfill populates event_search.value.
CREATE VIRTUAL TABLE event_search_fts USING fts5(
    text, content='', contentless_delete=1, tokenize='porter unicode61'
);
CREATE TABLE event_search (
    stream_ordering INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    room_id TEXT NOT NULL,
    origin_server_ts INTEGER NOT NULL,
    value TEXT
) STRICT;
CREATE INDEX event_search_room_stream ON event_search (room_id, stream_ordering);
CREATE INDEX event_search_room_ts ON event_search (room_id, origin_server_ts);

-- This view reads the canonical event held in events. It has no storage of its own.
-- Remove literal NULs like PostgreSQL's indexer. Work on the JSON-quoted string
-- only when needed: first protect escaped backslashes with a control character
-- that JSON quoting always escapes, then strip "\u0000" and restore the slashes.
CREATE VIEW event_search_source AS
SELECT stream_ordering, event_id, room_id, origin_server_ts,
    CASE WHEN instr(raw, char(0)) = 0 THEN raw ELSE
        json_extract(replace(replace(replace(json_quote(raw), char(92,92), char(1)),
                             char(92) || 'u0000', ''), char(1), char(92,92)), '$')
    END AS text
FROM (
    SELECT stream_ordering, event_id, room_id, origin_server_ts,
        CASE event_type
            WHEN 'm.room.message' THEN json_extract(json, '$.content.body')
            WHEN 'm.room.name' THEN json_extract(json, '$.content.name')
            WHEN 'm.room.topic' THEN json_extract(json, '$.content.topic')
        END AS raw,
        CASE event_type
            WHEN 'm.room.message' THEN json_type(json, '$.content.body')
            WHEN 'm.room.name' THEN json_type(json, '$.content.name')
            WHEN 'm.room.topic' THEN json_type(json, '$.content.topic')
        END AS field_type
    FROM events WHERE NOT rejected AND NOT soft_failed AND original_json IS NULL
) WHERE field_type = 'text';

CREATE TRIGGER event_search_add_terms AFTER INSERT ON event_search BEGIN
    INSERT INTO event_search_fts(rowid, text) SELECT NEW.stream_ordering, text
    FROM event_search_source WHERE stream_ordering = NEW.stream_ordering;
END;
CREATE TRIGGER event_search_remove_terms AFTER DELETE ON event_search BEGIN
    DELETE FROM event_search_fts WHERE rowid = OLD.stream_ordering;
END;

INSERT INTO event_search (stream_ordering, event_id, room_id, origin_server_ts)
SELECT stream_ordering, event_id, room_id, origin_server_ts FROM event_search_source;

CREATE TRIGGER event_search_insert AFTER INSERT ON events BEGIN
    INSERT INTO event_search (stream_ordering, event_id, room_id, origin_server_ts)
    SELECT stream_ordering, event_id, room_id, origin_server_ts FROM event_search_source
    WHERE stream_ordering = NEW.stream_ordering;
END;
CREATE TRIGGER event_search_delete AFTER DELETE ON events BEGIN
    DELETE FROM event_search WHERE stream_ordering = OLD.stream_ordering;
END;
-- A promotion moves the FTS rowid, a changed verdict can add or remove a
-- document, and setting original_json redacts it. Signature updates alone
-- keep both the existing postings and any retained plaintext.
CREATE TRIGGER event_search_verdict AFTER UPDATE OF stream_ordering, rejected, soft_failed, original_json ON events
WHEN OLD.stream_ordering <> NEW.stream_ordering OR OLD.rejected <> NEW.rejected
     OR OLD.soft_failed <> NEW.soft_failed OR (OLD.original_json IS NULL) <> (NEW.original_json IS NULL)
BEGIN
    DELETE FROM event_search WHERE stream_ordering = OLD.stream_ordering;
    INSERT INTO event_search (stream_ordering, event_id, room_id, origin_server_ts)
    SELECT stream_ordering, event_id, room_id, origin_server_ts FROM event_search_source
    WHERE stream_ordering = NEW.stream_ordering;
END;
