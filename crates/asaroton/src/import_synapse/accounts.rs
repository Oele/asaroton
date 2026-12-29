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

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, path::PathBuf};

    use sqlx::{PgPool, postgres::PgPoolOptions};

    use super::{super::Importer, synapse_names};
    use crate::config::OauthConfig;

    #[test]
    fn a_provider_has_the_name_that_synapse_gives_it() {
        let config: OauthConfig = toml::from_str(
            "[[oidc_providers]]\nid = 'work'\nlabel = 'Work'\nissuer = 'https://id.example.org'\nclient_id = 'matrix'
             [[oidc_providers]]\nid = 'oidc'\nlabel = 'Old'\nissuer = 'https://old.example.org'\nclient_id = 'matrix'",
        )
        .unwrap();
        let names: Vec<_> = synapse_names(&config.oidc_providers).into_iter().collect();
        assert_eq!(
            names,
            [
                ("oidc".to_owned(), "https://old.example.org"),
                ("oidc-work".to_owned(), "https://id.example.org")
            ]
        );
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn an_address_has_one_owner_whatever_the_case_of_its_domain(
        pool: PgPool,
    ) -> anyhow::Result<()> {
        sqlx::raw_sql(
            "INSERT INTO users (user_id, created_ts) VALUES ('@one:test', 0), ('@two:test', 0), ('@gone:test', 0);
             CREATE SCHEMA synapse;
             CREATE TABLE synapse.user_threepids
                 (user_id text, medium text, address text, validated_at bigint, added_at bigint);
             INSERT INTO synapse.user_threepids VALUES
                 ('@two:test', 'email', 'Box@example.org', 5, 6),
                 ('@one:test', 'email', 'Box@Example.ORG', 3, 4),
                 ('@one:test', 'msisdn', '31600000000', 1, 2),
                 ('@gone:test', 'email', 'gone@example.org', 1, 2);",
        )
        .execute(&pool)
        .await?;
        let src_options = (*pool.connect_options())
            .clone()
            .options([("search_path", "synapse")]);
        let importer = Importer {
            src: PgPoolOptions::new()
                .max_connections(1)
                .connect_with(src_options)
                .await?,
            dst: pool.clone(),
            server_name: "test".into(),
            media_dir: PathBuf::new(),
            now: 0,
            active_users: vec!["@one:test".into(), "@two:test".into()],
            rooms: Vec::new(),
            unknown_rooms: Vec::new(),
            rules: HashMap::new(),
        };
        for _ in 0..2 {
            importer.email_addresses().await?;
            let stored: Vec<(String, String, String, i64, i64)> = sqlx::query_as(
                "SELECT user_id, medium, address, validated_at, added_at FROM user_threepids",
            )
            .fetch_all(&pool)
            .await?;
            let [one, email, address] =
                ["@one:test", "email", "Box@example.org"].map(ToOwned::to_owned);
            assert_eq!(stored, [(one, email, address, 3, 4)]);
        }
        importer.src.close().await;
        Ok(())
    }
}
