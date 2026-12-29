//! What Synapse has and this server does not take over, counted for whoever moves.

use anyhow::Result;
use lithostroton::OidcProvider;

use super::{Importer, accounts::synapse_names};

/// The table that it is in, how it is told, and how it is counted. `active` has the accounts
/// that came along with all that is theirs, `taken` the rooms, `unknown` those of a version that is
/// not known here.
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
            AND NOT EXISTS (SELECT 1 FROM unknown WHERE unknown.room_id = r.room_id)
            AND NOT EXISTS (SELECT 1 FROM partial_state_rooms p WHERE p.room_id = r.room_id)",
    ),
    (
        "rooms",
        "rooms of a version that this server does not know, named above",
        "SELECT count(*) FROM unknown",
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
        "pushers",
        "notifications by email that somebody switched on: this server sends none",
        "SELECT count(*) FROM pushers p JOIN active ON active.user_id = p.user_name WHERE p.kind <> 'http'",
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
        "scheduled events: with a time of their own, or for a room or an account that stays behind",
        "SELECT count(*) FROM delayed_events d
          WHERE (to_jsonb(d)->>'is_processed')::boolean IS NOT TRUE
            AND (to_jsonb(d)->>'origin_server_ts' IS NOT NULL
              OR NOT EXISTS (SELECT 1 FROM taken WHERE taken.room_id = d.room_id)
              OR NOT EXISTS (SELECT 1 FROM active
                              WHERE split_part(substr(active.user_id, 2), ':', 1) = d.user_localpart))",
    ),
    (
        "application_services_txns",
        "batches of events that an application service has not taken yet",
        "SELECT count(*) FROM application_services_txns",
    ),
];

impl Importer {
    /// `skipped` is the number of events that could not be read, and `entries` that of the
    /// entries of the state of rooms that name them.
    pub(super) async fn left_behind(
        &self,
        providers: &[OidcProvider],
        skipped: usize,
        entries: usize,
    ) -> Result<()> {
        println!("left behind in Synapse:");
        let mut nothing = skipped == 0;
        if skipped > 0 {
            println!(
                "  {skipped} events that this server cannot read, named above, and {entries} entries of the state of rooms that are such an event"
            );
        }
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
                      taken AS (SELECT UNNEST($2::text[]) AS room_id),
                      unknown AS (SELECT UNNEST($3::text[]) AS room_id) {count}"
            );
            let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(count))
                .bind(&self.active_users)
                .bind(&self.rooms)
                .bind(&self.unknown_rooms)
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
