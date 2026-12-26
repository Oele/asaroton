-- A change that only one user is to hear of: they signed somebody else's key, and nobody but them
-- is shown that signature.
ALTER TABLE device_list_changes ADD COLUMN only_for TEXT;
