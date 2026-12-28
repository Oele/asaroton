-- Which device of its user asked for a participant's token, and for an OpenID token: they are worth
-- nothing once it is gone. NULL where it is not known: a user of another server, an application
-- service without a device, and what was stored before this (until 29 December 2026).
ALTER TABLE rtc_participants ADD COLUMN device_id TEXT;
ALTER TABLE openid_tokens ADD COLUMN device_id TEXT;
CREATE INDEX rtc_participants_device_idx ON rtc_participants(user_id, device_id);
