-- The kind of the last failed transaction to a destination (its error, without the
-- transaction ID), so that the sender knows after a restart whether a failure is news.
-- Before this, each restart logged one warning for every destination that was still down
-- with the same error as before. NULL when the last transaction went through, or none failed.
ALTER TABLE federation_destinations ADD COLUMN last_failure TEXT;
