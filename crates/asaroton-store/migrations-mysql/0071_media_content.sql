-- The files with the same content: they are in quarantine together.
SET @content_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='media' AND index_name='media_content'),
    'SELECT 1','ALTER TABLE media ADD KEY media_content (sha256(64))');
PREPARE content_ddl FROM @content_ddl;
EXECUTE content_ddl;
DEALLOCATE PREPARE content_ddl;
