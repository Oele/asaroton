-- What was redacted before the server forgot the content at once (tracker #505): a job takes it out,
-- a batch at a time, while the server runs.
INSERT IGNORE INTO background_jobs(job_name,phase,cursor_pos,end_pos)
SELECT 'forget_redacted','queued',COALESCE(MIN(stream_ordering),0)-1,COALESCE(MAX(stream_ordering),0) FROM events;
