-- Existing destinations keep receiving notifications after the upgrade.
SET @pusher_ddl = IF(
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
            AND table_name='pushers' AND column_name='pusher_enabled'),
    'SELECT 1', 'ALTER TABLE pushers ADD pusher_enabled BOOLEAN NOT NULL DEFAULT TRUE, ADD pusher_device_id TEXT');
PREPARE pusher_ddl FROM @pusher_ddl;
EXECUTE pusher_ddl;
DEALLOCATE PREPARE pusher_ddl;

CREATE TABLE IF NOT EXISTS admin_experimental_flags (
    user_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY,
    msc3881 BOOLEAN NOT NULL
);
