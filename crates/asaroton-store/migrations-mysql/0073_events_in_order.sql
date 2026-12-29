-- The newest events of a room in the order in which they follow each other, for a first sync, as
-- SQLite has it. Without it all events of the room are read and sorted.
SET @order_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='events' AND index_name='room_order'),
    'SELECT 1','ALTER TABLE events ADD INDEX room_order (room_pk, topo, stream_ordering)');
PREPARE order_ddl FROM @order_ddl;
EXECUTE order_ddl;
DEALLOCATE PREPARE order_ddl;
