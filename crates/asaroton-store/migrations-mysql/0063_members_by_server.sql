-- Which servers are in a room, and who of one server: without reading every member of the room
-- (tracker #648). The column is not stored, only the index on it is: so the table is not written
-- anew. Of a name that is longer than any host can have it is the first 512 bytes.
SET @column_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='room_memberships' AND column_name='joined_server'),
    'SELECT 1','ALTER TABLE room_memberships ADD COLUMN joined_server VARBINARY(512)
     GENERATED ALWAYS AS (IF(CAST(membership AS BINARY)=_binary''join'',
         LEFT(SUBSTRING(user_id, LOCATE(_binary'':'', user_id)+1), 512), NULL)) VIRTUAL');
PREPARE column_ddl FROM @column_ddl;
EXECUTE column_ddl;
DEALLOCATE PREPARE column_ddl;
SET @index_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='room_memberships' AND index_name='room_memberships_server_idx'),
    'SELECT 1','ALTER TABLE room_memberships
     ADD KEY room_memberships_server_idx (room_pk, joined_server)');
PREPARE index_ddl FROM @index_ddl;
EXECUTE index_ddl;
DEALLOCATE PREPARE index_ddl;
