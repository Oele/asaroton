-- A sign-in, a sign-out and the account pages look for the refresh tokens of one device.
CREATE INDEX refresh_tokens_device_idx ON refresh_tokens (user_id, device_id);
