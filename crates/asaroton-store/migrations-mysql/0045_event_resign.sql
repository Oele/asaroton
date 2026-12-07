-- The selection for an operator-requested signing-key rotation survives restarts.
CREATE TABLE IF NOT EXISTS event_resign_plan (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    selection LONGTEXT
) ENGINE=InnoDB;
INSERT IGNORE INTO event_resign_plan(singleton) VALUES(1);
INSERT IGNORE INTO background_jobs(job_name,phase) VALUES('event_resign','idle');
