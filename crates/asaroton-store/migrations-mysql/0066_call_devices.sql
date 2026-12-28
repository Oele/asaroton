-- Which device of its user asked for a participant's token, and for an OpenID token: they are worth
-- nothing once it is gone. NULL where it is not known: a user of another server, an application
-- service without a device, and what was stored before this (until 29 December 2026).
SET @participant_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='rtc_participants' AND column_name='device_id'),
    'SELECT 1','ALTER TABLE rtc_participants ADD COLUMN device_id LONGBLOB');
PREPARE participant_ddl FROM @participant_ddl;
EXECUTE participant_ddl;
DEALLOCATE PREPARE participant_ddl;
SET @index_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='rtc_participants' AND index_name='participant_user'),
    'SELECT 1','ALTER TABLE rtc_participants ADD KEY participant_user (user_hash)');
PREPARE index_ddl FROM @index_ddl;
EXECUTE index_ddl;
DEALLOCATE PREPARE index_ddl;
SET @openid_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='openid_tokens' AND column_name='device_id'),
    'SELECT 1','ALTER TABLE openid_tokens ADD COLUMN device_id LONGBLOB');
PREPARE openid_ddl FROM @openid_ddl;
EXECUTE openid_ddl;
DEALLOCATE PREPARE openid_ddl;
