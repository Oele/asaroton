-- Values the server records about itself, by name, to keep them across restarts. The first is
-- `media_legacy_frozen_since`: when the deprecated unauthenticated media endpoints
-- (`/_matrix/media/v3/download` and `/thumbnail`) were frozen (Matrix v1.11, tracker issue
-- 119), in milliseconds since the epoch. Media stored before it is still served there,
-- nothing newer is. It is recorded at the first start that freezes them, and kept.
CREATE TABLE server_settings (
    name   TEXT PRIMARY KEY,
    value  TEXT NOT NULL
);
