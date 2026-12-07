-- Existing files have no access history. Start their retention interval at upgrade.
ALTER TABLE media ADD COLUMN protected_media BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE media ADD COLUMN quarantine_actor TEXT;
ALTER TABLE media ADD COLUMN last_access_ts BIGINT;
UPDATE media SET last_access_ts=(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000)::BIGINT WHERE uploaded_ts IS NOT NULL;

CREATE TABLE moderation_reports (
    id BIGSERIAL PRIMARY KEY,
    kind VARCHAR(8) NOT NULL,
    received_ts BIGINT NOT NULL,
    reporter TEXT NOT NULL,
    room_id TEXT,
    target_user_id TEXT,
    payload TEXT NOT NULL
);
CREATE INDEX moderation_reports_kind_id ON moderation_reports(kind,id);

-- Serialize the publication of cursors so clients never skip an uncommitted change.
CREATE TABLE moderation_cursor (singleton INTEGER PRIMARY KEY, position BIGINT NOT NULL);
INSERT INTO moderation_cursor (singleton,position) VALUES (1,0);
CREATE TABLE media_quarantine_changes (
    position BIGINT PRIMARY KEY,
    origin TEXT NOT NULL,
    media_id TEXT NOT NULL,
    quarantined BOOLEAN NOT NULL
);
