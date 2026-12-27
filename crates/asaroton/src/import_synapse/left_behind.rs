//! What Synapse has and this server does not take over, counted for whoever moves.

use anyhow::Result;
use lithostroton::OidcProvider;

use super::{Importer, accounts::synapse_names};

/// The table that it is in, how it is told, and how it is counted. `active` has the accounts
/// that came along with all that is theirs, `taken` the rooms.
const COUNTS: &[(&str, &str, &str)] = &[
    (
        "partial_state_rooms",
        "rooms that Synapse had not finished joining: let it finish, or join them again",
        "SELECT count(DISTINCT m.room_id) FROM local_current_membership m
           JOIN partial_state_rooms p ON p.room_id = m.room_id JOIN active ON active.user_id = m.user_id",
    ),
    (
        "rooms",
        "rooms that no active account is or was in",
        "SELECT count(*) FROM rooms r WHERE NOT EXISTS (SELECT 1 FROM taken WHERE taken.room_id = r.room_id)
            AND NOT EXISTS (SELECT 1 FROM partial_state_rooms p WHERE p.room_id = r.room_id)",
    ),
    (
        "room_aliases",
        "addresses of rooms that did not come along",
        "SELECT count(*) FROM room_aliases a
          WHERE NOT EXISTS (SELECT 1 FROM taken WHERE taken.room_id = a.room_id)",
    ),
    (
        "user_threepids",
        "phone numbers: nothing here uses one",
        "SELECT count(*) FROM user_threepids t JOIN active USING (user_id) WHERE t.medium = 'msisdn'",
    ),
    (
        "users",
        "accounts that wait for approval: they can sign in here, so lock those that should not",
        "SELECT count(*) FROM users u JOIN active ON active.user_id = u.name
          WHERE (to_jsonb(u)->>'approved')::boolean = false",
    ),
    (
        "account_validity",
        "accounts with an end date: set it again as an administrator",
        "SELECT count(*) FROM account_validity JOIN active USING (user_id)",
    ),
    (
        "users",
        "accounts that agreed to a version of the terms: it is not known here",
        "SELECT count(*) FROM users u JOIN active ON active.user_id = u.name WHERE u.consent_version IS NOT NULL",
    ),
    (
        "users",
        "accounts of a type that is not known here",
        "SELECT count(*) FROM users u JOIN active ON active.user_id = u.name
          WHERE u.user_type NOT IN ('', 'support', 'bot')",
    ),
    (
        "room_ban_redactions",
        "bans that also hid all that the user had said in the room: it is shown here, so redact it",
        "SELECT count(*) FROM room_ban_redactions b JOIN taken USING (room_id)",
    ),
    (
        "local_media_repository",
        "pictures of link previews: fetched anew when they are needed",
        "SELECT count(*) FROM local_media_repository m WHERE to_jsonb(m)->>'url_cache' IS NOT NULL",
    ),
    (
        "remote_media_cache",
        "copies of files of other servers: fetched anew from there, as long as that server has them",
        "SELECT count(*) FROM remote_media_cache WHERE quarantined_by IS NULL",
    ),
    (
        "delayed_events",
        "events that were to be sent later",
        "SELECT count(*) FROM delayed_events d
          WHERE (to_jsonb(d)->>'is_processed')::boolean IS NOT TRUE",
    ),
    (
        "device_federation_outbox",
        "batches of messages between devices that wait for another server",
        "SELECT count(*) FROM device_federation_outbox",
    ),
    (
        "application_services_txns",
        "batches of events that an application service has not taken yet",
        "SELECT count(*) FROM application_services_txns",
    ),
];

impl Importer {
    pub(super) async fn left_behind(&self, providers: &[OidcProvider]) -> Result<()> {
        println!("left behind in Synapse:");
        let mut nothing = true;
        for &(table, what, count) in COUNTS {
            // An older or a newer Synapse can lack the table.
            let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                .bind(table)
                .fetch_one(&self.src)
                .await?;
            if !exists {
                continue;
            }
            let count = format!(
                "WITH active AS (SELECT UNNEST($1::text[]) AS user_id),
                      taken AS (SELECT UNNEST($2::text[]) AS room_id) {count}"
            );
            let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(count))
                .bind(&self.active_users)
                .bind(&self.rooms)
                .fetch_one(&self.src)
                .await?;
            if n > 0 {
                nothing = false;
                println!("  {n} {what}");
            }
        }
        let known: Vec<String> = synapse_names(providers).into_keys().collect();
        let links: Vec<(String, i64)> = sqlx::query_as(
            "SELECT auth_provider, count(*) FROM user_external_ids
              WHERE user_id = ANY($1) AND auth_provider <> ALL($2) GROUP BY 1 ORDER BY 1",
        )
        .bind(&self.active_users)
        .bind(&known)
        .fetch_all(&self.src)
        .await?;
        for (provider, n) in links {
            nothing = false;
            println!(
                "  {n} links to accounts of the sign-in provider {provider:?}: the configuration has no [[oauth.oidc_providers]] with that ID"
            );
        }
        if nothing {
            println!("  nothing that this server knows of");
        }
        Ok(())
    }
}
