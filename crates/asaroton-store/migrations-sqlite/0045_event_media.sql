-- Which events name a file that was uploaded here, so that its uploader can have it deleted
-- (MSC2278) and is refused while something still shows it. A redaction takes the rows of the
-- event out.
CREATE TABLE event_media (
    media_id TEXT NOT NULL,
    event_id TEXT NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
    PRIMARY KEY (media_id, event_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX event_media_event_idx ON event_media (event_id);

-- A job goes through the events that are here already, a batch at a time, while the server runs.
-- Until it is done, the files that are here already count as shown by one of them. requested_ts
-- has the time of the newest of those files.
INSERT INTO background_jobs(job_name,phase,requested_ts,cursor_pos,end_pos)
SELECT 'event_media','queued',(SELECT COALESCE(MAX(created_ts),0) FROM media),
       COALESCE(MIN(stream_ordering),0)-1,COALESCE(MAX(stream_ordering),0) FROM events;
