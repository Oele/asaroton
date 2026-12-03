-- A key document was believed for half its stated validity, however long that was (tracker
-- #136); the specification allows at most seven days. A copy is now due for a refresh halfway
-- to the lesser of the two. Copies already stored are brought under that, so that the next
-- event that needs one fetches it again: a later fetch replaces a copy only when it reaches at
-- least as far, which one stored with half a year never would.
UPDATE remote_server_keys
   SET valid_until_ts = LEAST(valid_until_ts, fetched_ts + 302400000)
 WHERE expired_ts IS NULL;
