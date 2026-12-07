-- The selection for an operator-requested signing-key rotation survives restarts.
CREATE TABLE event_resign_plan (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    selection TEXT
);
INSERT INTO event_resign_plan(singleton) VALUES(1);
INSERT INTO background_jobs(job_name,phase) VALUES('event_resign','idle');
