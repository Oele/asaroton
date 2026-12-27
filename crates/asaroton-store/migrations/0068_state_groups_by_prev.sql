-- When a room is deleted, the database looks for each of its state groups whether another one is
-- still based on it (tracker #643). Without this, each look reads the whole table.
CREATE INDEX state_groups_prev_group_idx ON state_groups (prev_group);
