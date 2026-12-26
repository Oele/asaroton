-- A one-time key that was given out stays known for a day: a client that uploads its keys once
-- more, because the answer got lost, does not bring it back.
ALTER TABLE one_time_keys ADD COLUMN claimed_ts INTEGER;
