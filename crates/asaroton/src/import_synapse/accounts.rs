//! What belongs to an account besides its profile, its sessions and its settings: the addresses
//! and the accounts elsewhere that it signs in with, the device that a client left with the server
//! and the threads that it follows.

use std::collections::BTreeMap;

use anyhow::Result;
use asaroton_service::threepid::email_lookup_address;
use lithostroton::OidcProvider;

use super::{
    Importer,
    administration::{number, text},
    to_jsonb,
};

/// The issuer of each provider in the configuration, by the name that Synapse has for a provider
/// with the same ID in its own.
pub(super) fn synapse_names(providers: &[OidcProvider]) -> BTreeMap<String, &str> {
    let name = |id: &str| match id {
        // From when it knew one provider, without an ID.
        "oidc" => id.to_owned(),
        _ => format!("oidc-{id}"),
    };
    let named = providers.iter().map(|p| (name(&p.id), &*p.issuer));
    named.collect()
}

impl Importer {
    /// Phone numbers stay behind: nothing here uses one.
    pub(super) async fn email_addresses(&self) -> Result<()> {
        let rows: Vec<(String, String, i64, i64)> = sqlx::query_as(
            "SELECT user_id, address, validated_at, added_at FROM user_threepids
              WHERE medium = 'email' AND user_id = ANY($1) ORDER BY added_at, address",
        )
        .bind(&self.active_users)
        .fetch_all(&self.src)
        .await?;
        let mut n = 0u64;
        for (user, address, validated, added) in &rows {
            // As a sign-in looks it up.
            let address = email_lookup_address(address);
            let owner: String = sqlx::query_scalar(
                "WITH added AS (
                     INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
                     VALUES ($1, 'email', $2, $3, $4) ON CONFLICT DO NOTHING RETURNING user_id)
                 SELECT user_id FROM added UNION ALL
                 SELECT user_id FROM user_threepids WHERE medium = 'email' AND address = $2",
            )
            .bind(user)
            .bind(&address)
            .bind(validated)
            .bind(added)
            .fetch_one(&self.dst)
            .await?;
            if owner == *user {
                n += 1;
            } else {
                println!("WARNING: an email address of {user} is on {owner} already: left out");
            }
        }
        println!("email addresses: {n}");
        Ok(())
    }

    /// Whoever signed in at a provider has the account there on Synapse, and has it here.
    pub(super) async fn sign_in_links(&self, providers: &[OidcProvider]) -> Result<()> {
        let mut n = 0u64;
        for (name, issuer) in synapse_names(providers) {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT external_id, user_id FROM user_external_ids
                  WHERE auth_provider = $1 AND user_id = ANY($2)",
            )
            .bind(&name)
            .bind(&self.active_users)
            .fetch_all(&self.src)
            .await?;
            for (subject, user) in &rows {
                n += sqlx::query(
                    "INSERT INTO external_oidc_identities (issuer, subject, user_id)
                     VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
                )
                .bind(issuer)
                .bind(subject)
                .bind(user)
                .execute(&self.dst)
                .await?
                .rows_affected();
            }
        }
        println!("links to accounts of sign-in providers: {n}");
        Ok(())
    }

    /// A device that a client left with the server, for the room keys that come while none of the
    /// user's own is there. It is among the devices already: this is what makes it that one.
    pub(super) async fn dehydrated_devices(&self) -> Result<()> {
        let mut n = 0u64;
        for row in self.rows_of("dehydrated_devices").await? {
            n += sqlx::query(
                "INSERT INTO dehydrated_devices (user_id, device_id, device_data, created_ts)
                 SELECT user_id, device_id, $3, $4 FROM devices WHERE user_id = $1 AND device_id = $2
                 ON CONFLICT DO NOTHING",
            )
            .bind(text(&row, "user_id"))
            .bind(text(&row, "device_id"))
            .bind(to_jsonb(text(&row, "device_data").unwrap_or_default()))
            .bind(self.now)
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        println!("dehydrated devices: {n}");
        Ok(())
    }

    pub(super) async fn thread_subscriptions(&self) -> Result<()> {
        let mut rows = self.rows_of("thread_subscriptions").await?;
        rows.sort_by_key(|row| number(row, "stream_id"));
        let mut n = 0u64;
        for row in rows {
            let flag = |column| row[column].as_bool().unwrap_or(false);
            n += sqlx::query(
                "INSERT INTO thread_subscriptions
                     (user_id, room_id, thread_root, subscribed, automatic, stream_id, unsubscribed_at)
                 SELECT $1, $2, $3, $4, $5, nextval('thread_subscriptions_seq'), $6
                  WHERE $1 = ANY($7) AND $2 = ANY($8) ON CONFLICT DO NOTHING",
            )
            .bind(text(&row, "user_id"))
            .bind(text(&row, "room_id"))
            .bind(text(&row, "event_id"))
            .bind(flag("subscribed"))
            .bind(flag("automatic"))
            .bind(number(&row, "unsubscribed_at_stream_ordering"))
            .bind(&self.active_users)
            .bind(&self.rooms)
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        println!("thread subscriptions: {n}");
        Ok(())
    }
}
