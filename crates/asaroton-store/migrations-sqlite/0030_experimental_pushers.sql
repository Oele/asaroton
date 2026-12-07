-- Existing destinations keep receiving notifications after the upgrade.
ALTER TABLE pushers ADD COLUMN pusher_enabled INTEGER NOT NULL DEFAULT TRUE;
ALTER TABLE pushers ADD COLUMN pusher_device_id TEXT;

CREATE TABLE admin_experimental_flags (
    user_id TEXT PRIMARY KEY,
    msc3881 INTEGER NOT NULL
);
