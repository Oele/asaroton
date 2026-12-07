-- Fixed rows serialize worker batches and preserve progress across restarts.
CREATE TABLE IF NOT EXISTS background_control (
    singleton INTEGER PRIMARY KEY,
    enabled BOOLEAN NOT NULL
);
CREATE TABLE IF NOT EXISTS background_jobs (
    job_name VARCHAR(64) PRIMARY KEY,
    phase VARCHAR(12) NOT NULL,
    requested_ts BIGINT NOT NULL DEFAULT 0,
    cursor_pos BIGINT NOT NULL DEFAULT 0,
    end_pos BIGINT NOT NULL DEFAULT 0,
    item_count BIGINT NOT NULL DEFAULT 0,
    elapsed_ms BIGINT NOT NULL DEFAULT 0,
    mismatches BIGINT NOT NULL DEFAULT 0,
    failure VARCHAR(128)
);
INSERT IGNORE INTO background_control(singleton,enabled) VALUES(1,TRUE);
INSERT IGNORE INTO background_jobs(job_name,phase) VALUES('populate_stats_process_rooms','idle'),('regenerate_directory','idle');
