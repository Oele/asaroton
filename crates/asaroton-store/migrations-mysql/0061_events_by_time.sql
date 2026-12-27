-- The events of a room by the time that they say, for `/timestamp_to_event`. What is not in the
-- timeline is passed over in the index, which the other databases do not have it in.
SET @time_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='events' AND index_name='room_time'),
    'SELECT 1','ALTER TABLE events ADD INDEX room_time (room_pk, origin_server_ts, stream_ordering, rejected, outlier, soft_failed)');
PREPARE time_ddl FROM @time_ddl;
EXECUTE time_ddl;
DEALLOCATE PREPARE time_ddl;
