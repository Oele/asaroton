-- A token is classic, issued with a known OAuth grant, or an older OAuth-device
-- credential whose client cannot be attributed. Keep the third state restricted.
ALTER TABLE access_tokens
    ADD COLUMN oauth_client_id TEXT,
    ADD COLUMN oauth_scope TEXT,
    ADD COLUMN legacy_oauth BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CHECK ((oauth_client_id IS NULL) = (oauth_scope IS NULL)),
    ADD CHECK (NOT legacy_oauth OR oauth_client_id IS NULL);
ALTER TABLE refresh_tokens
    ADD COLUMN oauth_client_id TEXT,
    ADD COLUMN oauth_scope TEXT,
    ADD COLUMN legacy_oauth BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CHECK ((oauth_client_id IS NULL) = (oauth_scope IS NULL)),
    ADD CHECK (NOT legacy_oauth OR oauth_client_id IS NULL);

UPDATE access_tokens t SET legacy_oauth = TRUE FROM devices d
WHERE t.user_id = d.user_id AND t.device_id = d.device_id
    AND (d.oauth_client_id IS NOT NULL OR d.oauth_scope IS NOT NULL);
UPDATE refresh_tokens t SET legacy_oauth = TRUE FROM devices d
WHERE t.user_id = d.user_id AND t.device_id = d.device_id
    AND (d.oauth_client_id IS NOT NULL OR d.oauth_scope IS NOT NULL);

-- A malformed or device-less historical access row can still point to a known
-- OAuth refresh credential. It also must not acquire classic privileges.
UPDATE access_tokens a SET legacy_oauth = TRUE FROM refresh_tokens r
WHERE a.refresh_token = r.token AND r.legacy_oauth AND NOT a.legacy_oauth;

-- Recover the prior ordinary Matrix client/device scope only for complete pairs
-- on a device with a single consistent refresh family. Old standalone access
-- tokens and ambiguous families retain no client attribution.
WITH words AS (
    SELECT d.user_id, d.device_id, d.oauth_client_id, s.word, s.position,
        CASE
            WHEN s.word IN ('urn:matrix:client:api:*', 'urn:matrix:org.matrix.msc2967.client:api:*')
                THEN 'api'
            WHEN s.word IN ('urn:matrix:client:device:' || d.device_id,
                            'urn:matrix:org.matrix.msc2967.client:device:' || d.device_id)
                THEN 'device'
            WHEN s.word IN ('openid', 'urn:synapse:admin:*') THEN 'omit'
            ELSE 'unknown'
        END AS kind
    FROM devices d
    CROSS JOIN LATERAL unnest(string_to_array(d.oauth_scope, ' ')) WITH ORDINALITY AS s(word, position)
    WHERE d.oauth_client_id <> '' AND s.word <> ''
), ordinary_grants AS (
    SELECT user_id, device_id, oauth_client_id,
        string_agg(word, ' ' ORDER BY position) FILTER (WHERE kind IN ('api', 'device')) AS scope
    FROM words GROUP BY user_id, device_id, oauth_client_id
    HAVING bool_or(kind = 'api') AND bool_or(kind = 'device') AND bool_and(kind <> 'unknown')
), single_families AS (
    SELECT r.user_id, r.device_id FROM refresh_tokens r
    LEFT JOIN refresh_tokens successor ON r.next_token = successor.token
        AND r.user_id = successor.user_id AND r.device_id = successor.device_id
        AND r.token <> successor.token
    WHERE r.legacy_oauth GROUP BY r.user_id, r.device_id
    HAVING count(*) <= 2 AND count(successor.token) = count(*) - 1
        AND bool_and(r.next_token IS NULL OR successor.token IS NOT NULL)
), restored AS (
    UPDATE refresh_tokens r SET oauth_client_id = g.oauth_client_id, oauth_scope = g.scope, legacy_oauth = FALSE
    FROM single_families f JOIN ordinary_grants g USING (user_id, device_id)
    WHERE r.user_id = f.user_id AND r.device_id = f.device_id
        AND EXISTS (SELECT FROM access_tokens a WHERE a.refresh_token = r.token
            AND a.user_id = r.user_id AND a.device_id = r.device_id AND a.puppets_user_id IS NULL)
    RETURNING r.token, r.user_id, r.device_id, r.oauth_client_id, r.oauth_scope
)
UPDATE access_tokens a SET oauth_client_id = r.oauth_client_id, oauth_scope = r.oauth_scope, legacy_oauth = FALSE
FROM restored r WHERE a.refresh_token = r.token AND a.user_id = r.user_id AND a.device_id = r.device_id
    AND a.puppets_user_id IS NULL;
