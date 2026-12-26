-- Which events name a file that was uploaded here, so that its uploader can have it deleted
-- (MSC2278) and is refused while something still shows it. A redaction takes the rows of the
-- event out.
CREATE TABLE IF NOT EXISTS event_media (
    media_id VARBINARY(255) NOT NULL,
    event_pk BIGINT NOT NULL,
    PRIMARY KEY (media_id, event_pk),
    KEY event_media_event (event_pk),
    FOREIGN KEY (event_pk) REFERENCES events (id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- A job goes through the events that are here already, a batch at a time, while the server runs.
-- Until it is done, the files that are here already count as shown by one of them. requested_ts
-- has the time of the newest of those files.
INSERT IGNORE INTO background_jobs(job_name,phase,requested_ts,cursor_pos,end_pos)
SELECT 'event_media','queued',(SELECT COALESCE(MAX(created_ts),0) FROM media),
       COALESCE(MIN(stream_ordering),0)-1,COALESCE(MAX(stream_ordering),0) FROM events;
