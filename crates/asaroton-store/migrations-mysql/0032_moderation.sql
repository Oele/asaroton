-- Existing files have no access history. Start their retention interval at upgrade.
SET @moderation_ddl = IF(
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
            AND table_name='media' AND column_name='protected_media'),
    'SELECT 1', 'ALTER TABLE media ADD protected_media BOOLEAN NOT NULL DEFAULT FALSE, ADD quarantine_actor LONGTEXT, ADD last_access_ts BIGINT');
PREPARE moderation_ddl FROM @moderation_ddl;
EXECUTE moderation_ddl;
DEALLOCATE PREPARE moderation_ddl;
UPDATE media SET last_access_ts=CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) WHERE uploaded_ts IS NOT NULL AND last_access_ts IS NULL;

CREATE TABLE IF NOT EXISTS moderation_reports (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    kind VARCHAR(8) NOT NULL,
    received_ts BIGINT NOT NULL,
    reporter LONGTEXT NOT NULL,
    room_id LONGTEXT,
    target_user_id LONGTEXT,
    payload LONGTEXT NOT NULL,
    INDEX moderation_reports_kind_id (kind,id)
) ENGINE=InnoDB;

-- Serialize the publication of cursors so clients never skip an uncommitted change.
CREATE TABLE IF NOT EXISTS moderation_cursor (singleton INTEGER PRIMARY KEY, position BIGINT NOT NULL);
INSERT IGNORE INTO moderation_cursor (singleton,position) VALUES (1,0);
CREATE TABLE IF NOT EXISTS media_quarantine_changes (
    position BIGINT PRIMARY KEY,
    origin LONGTEXT NOT NULL,
    media_id LONGTEXT NOT NULL,
    quarantined BOOLEAN NOT NULL
);
