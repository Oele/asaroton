-- The service an OpenID token is for, when the client that asked for it said so (tracker #501).
SET @audience_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='openid_tokens' AND column_name='audience'),
    'SELECT 1','ALTER TABLE openid_tokens ADD COLUMN audience LONGBLOB');
PREPARE audience_ddl FROM @audience_ddl;
EXECUTE audience_ddl;
DEALLOCATE PREPARE audience_ddl;
