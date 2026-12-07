-- Derive the relation from the stored PDU. Creating the index includes events
-- written by earlier pilot releases. A promotion or room purge updates it in
-- the same transaction as the event, even when its stream position changes.
ALTER TABLE events ADD COLUMN relation_target TEXT GENERATED ALWAYS AS (
    CASE WHEN json_type(json, '$.content."m.relates_to".event_id') = 'text'
              AND instr(json_extract(json, '$.content."m.relates_to".event_id'), char(0)) = 0
         THEN json_extract(json, '$.content."m.relates_to".event_id') END
) VIRTUAL;

ALTER TABLE events ADD COLUMN relation_type TEXT GENERATED ALWAYS AS (
    CASE WHEN json_type(json, '$.content."m.relates_to".rel_type') = 'text'
              AND instr(json_extract(json, '$.content."m.relates_to".rel_type'), char(0)) = 0
         THEN json_extract(json, '$.content."m.relates_to".rel_type') END
) VIRTUAL;

CREATE INDEX event_relations_target_idx ON events (relation_target, stream_ordering)
    WHERE relation_type IS NOT NULL AND original_json IS NULL AND NOT rejected AND NOT soft_failed;
