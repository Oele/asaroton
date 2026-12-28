-- Rooms that were deleted and of which something is left. What belongs to their events goes in
-- parts, and the row goes with the last of it. Until then nobody makes such a room known again.
CREATE TABLE IF NOT EXISTS deleted_rooms (
    room_pk BIGINT PRIMARY KEY,
    room_id LONGBLOB NOT NULL
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
-- Events and state groups stay for a while when the row in `rooms` is gone, as on the other
-- databases. Whoever writes them locks that row first.
SET @room_key = (SELECT MIN(constraint_name) FROM information_schema.key_column_usage
    WHERE table_schema=DATABASE() AND table_name='events' AND referenced_table_name='rooms');
SET @room_ddl = IF(@room_key IS NULL, 'SELECT 1',
    CONCAT('ALTER TABLE events DROP FOREIGN KEY `', @room_key, '`, ALGORITHM=INPLACE, LOCK=NONE'));
PREPARE room_ddl FROM @room_ddl;
EXECUTE room_ddl;
DEALLOCATE PREPARE room_ddl;
SET @room_key = (SELECT MIN(constraint_name) FROM information_schema.key_column_usage
    WHERE table_schema=DATABASE() AND table_name='state_groups' AND referenced_table_name='rooms');
SET @room_ddl = IF(@room_key IS NULL, 'SELECT 1',
    CONCAT('ALTER TABLE state_groups DROP FOREIGN KEY `', @room_key, '`, ALGORITHM=INPLACE, LOCK=NONE'));
PREPARE room_ddl FROM @room_ddl;
EXECUTE room_ddl;
DEALLOCATE PREPARE room_ddl;
