-- The events of one type in a room, as the index `events_room_type_idx` gives them on the other
-- databases: whether a room's history was ever closed is asked for each view of its timeline.
SET @type_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='events' AND index_name='room_type'),
    'SELECT 1','ALTER TABLE events ADD INDEX room_type (room_pk, event_type(64))');
PREPARE type_ddl FROM @type_ddl;
EXECUTE type_ddl;
DEALLOCATE PREPARE type_ddl;
