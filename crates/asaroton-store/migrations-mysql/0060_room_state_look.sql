-- One look, after this update, at whether the state of each room here is what another server in it
-- has (tracker #611). It is taken room by room while the server runs, and changes nothing.
INSERT IGNORE INTO background_jobs(job_name,phase) VALUES('room_state_look','queued');
