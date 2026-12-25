-- The service an OpenID token is for, when the client that asked for it said so (tracker #501).
ALTER TABLE openid_tokens ADD COLUMN audience TEXT;
