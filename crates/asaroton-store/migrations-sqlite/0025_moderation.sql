-- Existing files have no access history. Start their retention interval at upgrade.
ALTER TABLE media ADD COLUMN protected_media INTEGER NOT NULL DEFAULT FALSE;
ALTER TABLE media ADD COLUMN quarantine_actor TEXT;
ALTER TABLE media ADD COLUMN last_access_ts INTEGER;
UPDATE media SET last_access_ts=CAST(strftime('%s','now') AS INTEGER)*1000 WHERE uploaded_ts IS NOT NULL;

CREATE TABLE moderation_reports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind VARCHAR(8) NOT NULL,
    received_ts INTEGER NOT NULL,
    reporter TEXT NOT NULL,
    room_id TEXT,
    target_user_id TEXT,
    payload TEXT NOT NULL
);
CREATE INDEX moderation_reports_kind_id ON moderation_reports(kind,id);

-- Serialize the publication of cursors so clients never skip an uncommitted change.
CREATE TABLE moderation_cursor (singleton INTEGER PRIMARY KEY, position INTEGER NOT NULL);
INSERT INTO moderation_cursor (singleton,position) VALUES (1,0);
CREATE TABLE media_quarantine_changes (
    position INTEGER PRIMARY KEY,
    origin TEXT NOT NULL,
    media_id TEXT NOT NULL,
    quarantined INTEGER NOT NULL
);
