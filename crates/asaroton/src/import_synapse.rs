//! `asaroton import-synapse`: copy a Synapse homeserver's data into an empty Asaroton database.
//!
//! What is taken along: every user row (deactivated accounts as
//! names only), the rooms a non-deactivated local account is or was a member of, every event of
//! those rooms, and the sessions, keys, account data, pushers, email addresses and sign-in links
//! of the active accounts. All uploads, since the rooms that show them go on without whoever put
//! them there. What administrators set and the reports that wait for them.
//! The room directories of application services come along for the services that the
//! configuration has a registration of. The import ends with a count of what stays behind.
//! Stream orderings and state group ids are kept, so the imported history keeps its order and
//! the sequences continue past the Synapse maxima.

#![allow(
    clippy::cast_possible_truncation,
    clippy::many_single_char_names,
    clippy::too_many_lines,
    clippy::map_unwrap_or,
    clippy::bool_to_int_with_if,
    clippy::type_complexity
)]

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    path::{Path, PathBuf},
};

use anyhow::Context;
use asaroton_core::{Pdu, room_version::is_supported};
use asaroton_service::{
    appservice::Registration,
    directory::APPSERVICE_DIRECTORIES,
    rooms::{pipeline::redaction_rule, power::StatePdus},
};
use asaroton_store::{PostgresStore, RedactionRule, ServerNameStore as _, Store as _};
use futures::StreamExt;
use ruma::{OwnedEventId, OwnedRoomId, RoomVersionId};
use serde_json::{Value, json};
use sqlx::{PgPool, Row, postgres::PgPoolOptions};

use crate::config::Config;
use administration::{number, text};

mod accounts;
mod administration;
#[cfg(test)]
mod begin_tests;
#[cfg(test)]
mod current_state_tests;
mod left_behind;
#[cfg(test)]
mod media_tests;
mod outside;
#[cfg(test)]
mod profile_tests;
mod push_rules;
#[cfg(test)]
mod state_tests;
mod to_send;

#[derive(Debug, clap::Args)]
pub struct ImportArgs {
    /// Synapse's PostgreSQL URL (read only), e.g. `postgres:///synapse?host=/var/run/postgresql`.
    #[arg(long)]
    pub from: String,
    /// Synapse's `signing.key` file. The first key in it, with which Synapse signs, becomes this
    /// server's signing key; others are published as earlier ones.
    #[arg(long)]
    pub signing_key: Option<PathBuf>,
    /// Synapse's `media_store_path`; local uploads are hard-linked (or copied) into `data_dir`.
    #[arg(long)]
    pub media_src: Option<PathBuf>,
    /// Import the same copy again into a database that holds nothing but a finished import of it,
    /// for example with an option that was forgotten. After an import that was cut short this needs
    /// a fresh database and data directory. So does a later copy, and an import after a server has
    /// run on this database.
    #[arg(long)]
    pub force: bool,
    /// Copy nothing but Synapse's cache of other servers' signing keys. This is safe on a
    /// database that is in use: a key this server already holds is left as it is.
    #[arg(long)]
    pub only_server_keys: bool,
    /// An empty PostgreSQL database for an import into SQLite or MySQL: everything goes there
    /// first and is then converted, as `convert-database` does. It can be removed afterwards.
    #[arg(long)]
    pub staging: Option<String>,
}

struct Importer {
    src: PgPool,
    dst: PgPool,
    server_name: String,
    media_dir: PathBuf,
    now: i64,
    active_users: Vec<String>,
    rooms: Vec<String>,
    /// Rooms of a version that this server does not know: they stay behind.
    unknown_rooms: Vec<String>,
    rules: HashMap<String, ruma::room_version_rules::RoomVersionRules>,
}

pub async fn run(config: Config, args: ImportArgs) -> anyhow::Result<()> {
    if config.database_url.starts_with("postgres") {
        anyhow::ensure!(
            args.staging.is_none(),
            "--staging is for an import into SQLite or MySQL"
        );
        return import(&config, &args, open_source(&config, &args).await?).await;
    }
    #[cfg(not(any(feature = "sqlite", feature = "mysql")))]
    anyhow::bail!("this build of Asaroton supports PostgreSQL only");
    #[cfg(any(feature = "sqlite", feature = "mysql"))]
    {
        anyhow::ensure!(
            !args.only_server_keys && !args.force,
            "--only-server-keys and --force are for a PostgreSQL database"
        );
        let staging = args.staging.clone().context(
            "an import into SQLite or MySQL goes by way of PostgreSQL: give the URL of an empty \
             PostgreSQL database with --staging",
        )?;
        let source = open_source(&config, &args).await?;
        // Not after an import of hours.
        asaroton_store::convert::check_target(&config.database_url)
            .await
            .context("the database to import into")?;
        let on_the_way = Config {
            database_url: staging.clone(),
            ..config.clone()
        };
        import(&on_the_way, &args, source).await?;
        crate::convert_database::convert_into(&staging, &config.database_url).await?;
        println!("the staging database is no longer needed");
        Ok(())
    }
}

/// Synapse's database, and what the import needs to know before it writes anything: what it finds
/// out later costs a fresh database.
struct Source {
    db: PgPool,
    /// See [`copy_of`].
    copy: String,
    appservices: Vec<Registration>,
}

async fn open_source(config: &Config, args: &ImportArgs) -> anyhow::Result<Source> {
    let db = PgPoolOptions::new()
        .max_connections(4)
        .connect(&args.from)
        .await
        .context("connecting to the Synapse database")?;
    let mut source = Source {
        db,
        copy: String::new(),
        appservices: Vec::new(),
    };
    if args.only_server_keys {
        return Ok(source);
    }
    check_version(&source.db).await?;
    check_source(&source.db, &config.server_name).await?;
    check_sequences(&source.db).await?;
    source.copy = copy_of(&source.db).await?;
    source.appservices = crate::server::load_appservices(config)?;
    if let Some(path) = &args.signing_key {
        signing_keys_in(path)?;
    }
    config.media.legacy_frozen_since_ms()?;
    Ok(source)
}

async fn import(config: &Config, args: &ImportArgs, source: Source) -> anyhow::Result<()> {
    let store = crate::server::open_postgres_store(config).await?;
    check_destination(&store, &config.server_name, &source.copy, args).await?;
    let media_dir = config.data_dir.join("media");
    if args.media_src.is_some() {
        std::fs::create_dir_all(&media_dir)
            .with_context(|| format!("making {}", media_dir.display()))?;
    }
    store.migrate().await.context("running migrations")?;
    asaroton_store::claim_database(&*store, &config.server_name).await?;
    let Source {
        db: src,
        copy,
        appservices,
    } = source;
    let dst = store.pool().clone();
    let mut imp = Importer {
        src,
        dst,
        server_name: config.server_name.to_string(),
        media_dir,
        now: asaroton_store::now_ts(),
        active_users: Vec::new(),
        rooms: Vec::new(),
        unknown_rooms: Vec::new(),
        rules: HashMap::new(),
    };
    if args.only_server_keys {
        imp.server_keys().await?;
        println!("import finished");
        return Ok(());
    }
    store.note_import(UNFINISHED).await?;
    imp.select().await?;
    imp.look_for_media_again().await?;
    imp.users().await?;
    imp.email_addresses().await?;
    imp.sign_in_links(&config.oauth.oidc_providers).await?;
    imp.accounts_to_approve().await?;
    imp.administration().await?;
    imp.sessions().await?;
    imp.e2ee().await?;
    imp.dehydrated_devices().await?;
    imp.messages_to_other_servers().await?;
    imp.account_data().await?;
    imp.thread_subscriptions().await?;
    imp.push_rules().await?;
    imp.pushers().await?;
    imp.rooms().await?;
    imp.appservice_directories(&appservices).await?;
    let skipped = imp.events().await?;
    imp.waiting_redactions().await?;
    imp.scheduled_events().await?;
    let entries = imp.state().await? + imp.memberships_and_extremities().await?;
    imp.receipts().await?;
    imp.erased_users().await?;
    imp.media(args.media_src.as_deref()).await?;
    imp.freeze_of_unauthenticated_media(config.media.legacy_frozen_since_ms()?)
        .await?;
    imp.quarantined_elsewhere().await?;
    imp.server_keys().await?;
    if let Some(path) = &args.signing_key {
        imp.signing_key(path).await?;
    }
    imp.appservice_positions(&appservices).await?;
    imp.sequences().await?;
    imp.left_behind(&config.oauth.oidc_providers, skipped, entries)
        .await?;
    store.note_import(&copy).await?;
    println!("import finished");
    imp.src.close().await;
    imp.dst.close().await;
    Ok(())
}

/// That the database has all that is read here. Of that, the hash of an upload came last. Synapse
/// brings its database up to date when it starts, one step after the other.
async fn check_version(src: &PgPool) -> anyhow::Result<()> {
    let there: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE NOT attisdropped AND attname = 'sha256'
                           AND attrelid = to_regclass('local_media_repository'))",
    )
    .fetch_one(src)
    .await?;
    anyhow::ensure!(
        there,
        "this is not the database of Synapse 1.128 or newer: it has no \
         local_media_repository.sha256. Upgrade Synapse, start it once, and import then. Nothing \
         was written"
    );
    Ok(())
}

/// That Synapse is the server that this one is to be: the accounts keep their names.
async fn check_source(src: &PgPool, name: &ruma::ServerName) -> anyhow::Result<()> {
    let server: Option<String> = sqlx::query_scalar(
        "SELECT substr(name, strpos(name, ':') + 1) FROM users
          ORDER BY CASE WHEN substr(name, strpos(name, ':') + 1) = $1 THEN 0 ELSE 1 END LIMIT 1",
    )
    .bind(name.as_str())
    .fetch_optional(src)
    .await?;
    if let Some(server) = server.filter(|server| server != name.as_str()) {
        anyhow::bail!(
            "the accounts in the Synapse database are of the server \"{server}\", but the \
             configuration has server_name = \"{name}\"; a server cannot change its name"
        );
    }
    Ok(())
}

/// Where Synapse has the last number of the messages between devices, and of the changes to lists of
/// devices.
const TO_DEVICE: &str = "device_inbox_sequence";
const DEVICE_LISTS: &str = "device_lists_sequence";

/// That the numbers with which this server goes on can be read. The right to read the tables does
/// not include that.
async fn check_sequences(src: &PgPool) -> anyhow::Result<()> {
    let (role, schema): (String, String) = sqlx::query_as(
        "SELECT quote_ident(current_user), quote_ident(COALESCE(current_schema(), 'public'))",
    )
    .fetch_one(src)
    .await?;
    for sequence in [TO_DEVICE, DEVICE_LISTS] {
        match last_number(src, sequence).await {
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("42501") => {
                anyhow::bail!(
                    "the role {role} may not read the sequence {sequence} of the Synapse database, \
                     which has the number to go on after. Give it that right, and import then:\n\
                     GRANT SELECT ON ALL SEQUENCES IN SCHEMA {schema} TO {role};\n\
                     Nothing was written"
                );
            }
            read => read.with_context(|| format!("reading {sequence} of the Synapse database"))?,
        };
    }
    Ok(())
}

async fn last_number(src: &PgPool, sequence: &'static str) -> sqlx::Result<i64> {
    let read = format!("SELECT last_value FROM {sequence}");
    sqlx::query_scalar(sqlx::AssertSqlSafe(read))
        .fetch_one(src)
        .await
}

/// What tells a copy of Synapse's database from a later one. It is the same for one that was
/// dumped and restored.
async fn copy_of(src: &PgPool) -> anyhow::Result<String> {
    Ok(sqlx::query_scalar(
        "SELECT concat_ws(' ', (SELECT 'access_tokens=' || count(*) FROM access_tokens),
                (SELECT 'events=' || max(stream_ordering) FROM events),
                (SELECT string_agg(sequencename || '=' || COALESCE(last_value::text, '-'), ' '
                                   ORDER BY sequencename::text COLLATE \"C\")
                   FROM pg_sequences WHERE schemaname = ANY (current_schemas(false))))",
    )
    .fetch_one(src)
    .await?)
}

/// What [`asaroton_store::ServerNameStore::note_import`] is told while an import goes on. How far
/// it came is not known afterwards.
const UNFINISHED: &str = "unfinished";

/// That the database is there for an import. This only looks: a server of an older version that
/// uses the database could not start on it again once its schema is that of this one.
async fn check_destination(
    store: &PostgresStore,
    name: &ruma::ServerName,
    copy: &str,
    args: &ImportArgs,
) -> anyhow::Result<()> {
    let has = async |table: &str| -> sqlx::Result<bool> {
        sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(store.pool())
            .await
    };
    if !has("users").await? {
        return Ok(());
    }
    // Of a version from before there were settings nothing is noted.
    let notes = has("server_settings").await?;
    if notes {
        asaroton_store::check_owner(store, name).await?;
    }
    if args.only_server_keys {
        return Ok(());
    }
    let users: i64 = sqlx::query_scalar("SELECT count(*) FROM users")
        .fetch_one(store.pool())
        .await?;
    if users == 0 {
        return Ok(());
    }
    let imported = if notes {
        store.only_imported().await?
    } else {
        None
    };
    may_go_over(users, imported.as_deref(), copy, args)
}

/// That the import puts nothing back that a server here has changed since: it writes over the
/// accounts, keys and settings that are there, whoever made them. Nor does it take away what a
/// later copy of Synapse's database has no longer, such as a session that was signed out. And of an
/// import that was cut short it would leave out some of the rest.
fn may_go_over(
    users: i64,
    imported: Option<&str>,
    copy: &str,
    args: &ImportArgs,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        args.staging.is_none(),
        "the staging database already holds {users} users: give an empty one with --staging"
    );
    let imported = imported.with_context(|| {
        format!(
            "the Asaroton database already holds {users} users, and more than an import has \
             written to it: import into a fresh database"
        )
    })?;
    anyhow::ensure!(
        imported != UNFINISHED,
        "the Asaroton database holds an import that was cut short: import into a fresh database, \
         with a fresh data directory"
    );
    anyhow::ensure!(
        imported == copy,
        "the Asaroton database holds an import from another copy of Synapse's database: import \
         into a fresh database"
    );
    anyhow::ensure!(
        args.force,
        "the Asaroton database already holds {users} users of an earlier import: import into a \
         fresh database, or use --force to go over this one again"
    );
    Ok(())
}

/// The keys in Synapse's file, each with its ID, in their order. It writes the seed as unpadded
/// base64, as Asaroton does.
fn signing_keys_in(path: &Path) -> anyhow::Result<Vec<(String, String)>> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let mut keys = Vec::new();
    for line in text.lines() {
        if let ["ed25519", version, seed] = line.split_whitespace().collect::<Vec<_>>()[..] {
            keys.push((format!("ed25519:{version}"), seed.to_owned()));
        }
    }
    anyhow::ensure!(
        !keys.is_empty(),
        "no ed25519 key found in {}",
        path.display()
    );
    Ok(keys)
}

/// What a signed key document of `server` says about `key_id`: the public key (unpadded
/// base64, 32 bytes) and, when the document lists the key as replaced, since when. `None`
/// when the document is not that server's, does not list the key, or the key is malformed.
fn key_in_document(json: &str, server: &str, key_id: &str) -> Option<(String, Option<i64>)> {
    let doc: Value = serde_json::from_str(json).ok()?;
    if doc.get("server_name")?.as_str()? != server
        || !key_id.starts_with("ed25519:")
        || <&ruma::ServerName>::try_from(server).is_err()
    {
        return None;
    }
    let (entry, expired_ts) = match doc.get("verify_keys").and_then(|k| k.get(key_id)) {
        Some(current) => (current, None),
        None => {
            let old = doc.get("old_verify_keys")?.get(key_id)?;
            (old, Some(old.get("expired_ts")?.as_i64()?))
        }
    };
    let key: ruma::serde::Base64 = ruma::serde::Base64::parse(entry.get("key")?.as_str()?).ok()?;
    (key.as_bytes().len() == 32).then(|| (key.encode(), expired_ts))
}

/// Synapse stores JSON as text; a few rows carry a NUL, which neither jsonb nor text can hold here.
fn to_jsonb(text: &str) -> Value {
    let mut value = serde_json::from_str(text).unwrap_or(Value::Null);
    if text.contains("\\u0000") {
        strip_nul(&mut value);
    }
    value
}

fn strip_nul(value: &mut Value) {
    match value {
        Value::String(text) => text.retain(|c| c != '\0'),
        Value::Array(items) => items.iter_mut().for_each(strip_nul),
        Value::Object(fields) => {
            for (mut name, mut value) in std::mem::take(fields) {
                name.retain(|c| c != '\0');
                strip_nul(&mut value);
                fields.insert(name, value);
            }
        }
        _ => {}
    }
}

impl Importer {
    /// A small table of Synapse, each row as JSON: also of a version that lacks some of its
    /// columns, or all of it.
    async fn rows_of(&self, table: &'static str) -> anyhow::Result<Vec<Value>> {
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(&self.src)
            .await?;
        if !exists {
            return Ok(Vec::new());
        }
        let rows = format!("SELECT to_jsonb(t) FROM {table} t");
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(rows))
            .fetch_all(&self.src)
            .await?)
    }

    async fn select(&mut self) -> anyhow::Result<()> {
        let rows = sqlx::query("SELECT name FROM users WHERE deactivated = 0")
            .fetch_all(&self.src)
            .await?;
        self.active_users = rows.iter().map(|r| r.get::<String, _>(0)).collect();
        let rooms: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT m.room_id, r.room_version
               FROM (SELECT DISTINCT room_id FROM local_current_membership WHERE user_id = ANY($1)) m
               LEFT JOIN rooms r ON r.room_id = m.room_id
              WHERE m.room_id NOT IN (SELECT room_id FROM partial_state_rooms)
              ORDER BY m.room_id",
        )
        .bind(&self.active_users)
        .fetch_all(&self.src)
        .await?;
        for (room, version) in rooms {
            let known = |v: &str| RoomVersionId::try_from(v).is_ok_and(|v| is_supported(&v));
            if version.as_deref().is_none_or(known) {
                self.rooms.push(room);
            } else {
                let version = version.unwrap_or_default();
                println!("left out: {room}, of the version {version:?} that is not known here");
                self.unknown_rooms.push(room);
            }
        }
        println!(
            "selected {} active users and {} rooms",
            self.active_users.len(),
            self.rooms.len()
        );
        Ok(())
    }

    async fn users(&self) -> anyhow::Result<()> {
        // Reading the row as JSON also works on older schemas without profiles.fields.
        // Transfer the object as PostgreSQL text to retain exact JSON numbers.
        let mut chunks = sqlx::query(
            "SELECT u.name, u.password_hash, u.creation_ts, u.admin, u.is_guest, u.appservice_id,
                    u.deactivated, p.displayname, p.avatar_url,
                    COALESCE((to_jsonb(u)->>'locked')::boolean, false) AS locked,
                    COALESCE((to_jsonb(u)->>'suspended')::boolean, false) AS suspended,
                    CASE WHEN u.deactivated = 0 AND jsonb_typeof(to_jsonb(p)->'fields') = 'object'
                         THEN (to_jsonb(p)->'fields')::text ELSE '{}' END AS profile_fields
               FROM users u LEFT JOIN profiles p ON p.full_user_id = u.name",
        )
        .fetch(&self.src)
        .chunks(1000);
        let mut n = 0i64;
        while let Some(chunk) = chunks.next().await {
            let (
                mut ids,
                mut hashes,
                mut created,
                mut admins,
                mut guests,
                mut appservices,
                mut deact,
                mut names,
                mut avatars,
                mut profile_fields,
                mut locked,
                mut suspended,
            ) = (
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            );
            for r in chunk {
                let r = r?;
                let deactivated = r.get::<i16, _>("deactivated") != 0;
                ids.push(r.get::<String, _>("name"));
                // Deactivated accounts keep no credentials.
                hashes.push(if deactivated {
                    None
                } else {
                    r.get::<Option<String>, _>("password_hash")
                });
                created.push(r.get::<Option<i64>, _>("creation_ts").unwrap_or(0) * 1000);
                admins.push(r.get::<Option<i16>, _>("admin").unwrap_or(0) != 0);
                guests.push(r.get::<Option<i16>, _>("is_guest").unwrap_or(0) != 0);
                appservices.push(r.get::<Option<String>, _>("appservice_id"));
                deact.push(deactivated);
                names.push(if deactivated {
                    None
                } else {
                    r.get::<Option<String>, _>("displayname")
                });
                avatars.push(if deactivated {
                    None
                } else {
                    r.get::<Option<String>, _>("avatar_url")
                });
                profile_fields.push(r.get::<String, _>("profile_fields"));
                locked.push(r.get::<bool, _>("locked"));
                suspended.push(r.get::<bool, _>("suspended"));
            }
            // Only the users written by this batch can release destination addresses.
            // Count imported users independently of how many addresses were removed.
            n += sqlx::query_scalar::<_, i64>(
                "WITH imported AS (
                 INSERT INTO users (user_id, password_hash, display_name, avatar_url, is_admin, is_guest, is_deactivated, appservice_id, created_ts, profile_fields, is_locked, is_suspended)
                 SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::bool[], $6::bool[], $7::bool[], $8::text[], $9::bigint[], $10::text[]::jsonb[], $11::bool[], $12::bool[])
                 ON CONFLICT (user_id) DO UPDATE SET
                    credential_version = users.credential_version + CASE
                        WHEN users.password_hash IS DISTINCT FROM EXCLUDED.password_hash
                          OR users.is_deactivated <> EXCLUDED.is_deactivated THEN 1 ELSE 0 END,
                    password_hash = EXCLUDED.password_hash, display_name = EXCLUDED.display_name,
                    avatar_url = EXCLUDED.avatar_url, is_admin = EXCLUDED.is_admin, is_deactivated = EXCLUDED.is_deactivated,
                    profile_fields = EXCLUDED.profile_fields,
                    is_locked = EXCLUDED.is_locked, is_suspended = EXCLUDED.is_suspended
                 RETURNING user_id, is_deactivated
                 ), released AS (
                     DELETE FROM user_threepids t USING imported i
                     WHERE i.is_deactivated AND t.user_id = i.user_id
                 )
                 SELECT count(*) FROM imported",
            )
            .bind(&ids).bind(&hashes).bind(&names).bind(&avatars).bind(&admins).bind(&guests).bind(&deact).bind(&appservices).bind(&created).bind(&profile_fields).bind(&locked).bind(&suspended)
            .fetch_one(&self.dst)
            .await?;
        }
        println!("users: {n}");
        Ok(())
    }

    async fn sessions(&self) -> anyhow::Result<()> {
        let devices = sqlx::query(
            "SELECT user_id, device_id, display_name, last_seen, ip, user_agent, COALESCE(hidden, false) AS hidden
               FROM devices WHERE user_id = ANY($1)",
        )
        .bind(&self.active_users)
        .fetch_all(&self.src)
        .await?;
        let mut nd = 0usize;
        for r in &devices {
            nd += sqlx::query(
                "INSERT INTO devices (user_id, device_id, display_name, created_ts, last_seen_ts, last_seen_ip, last_seen_user_agent, hidden)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING",
            )
            .bind(r.get::<String, _>("user_id"))
            .bind(r.get::<String, _>("device_id"))
            .bind(r.get::<Option<String>, _>("display_name"))
            .bind(r.get::<Option<i64>, _>("last_seen").unwrap_or(self.now))
            .bind(r.get::<Option<i64>, _>("last_seen"))
            .bind(r.get::<Option<String>, _>("ip"))
            .bind(r.get::<Option<String>, _>("user_agent"))
            .bind(r.get::<bool, _>("hidden"))
            .execute(&self.dst)
            .await?
            .rows_affected() as usize;
        }
        // Refresh tokens first: access tokens reference them by value.
        let refresh = sqlx::query(
            "SELECT id, user_id, device_id, token, next_token_id, expiry_ts FROM refresh_tokens WHERE user_id = ANY($1)",
        )
        .bind(&self.active_users)
        .fetch_all(&self.src)
        .await?;
        let token_by_id: HashMap<i64, String> = refresh
            .iter()
            .map(|r| (r.get::<i64, _>("id"), r.get::<String, _>("token")))
            .collect();
        let mut nr = 0usize;
        for r in &refresh {
            nr += sqlx::query(
                "INSERT INTO refresh_tokens (token, user_id, device_id, created_ts, expires_ts, next_token)
                 VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
            )
            .bind(r.get::<String, _>("token"))
            .bind(r.get::<String, _>("user_id"))
            .bind(r.get::<String, _>("device_id"))
            .bind(self.now)
            .bind(r.get::<Option<i64>, _>("expiry_ts"))
            .bind(r.get::<Option<i64>, _>("next_token_id").and_then(|id| token_by_id.get(&id).cloned()))
            .execute(&self.dst)
            .await?
            .rows_affected() as usize;
        }
        let tokens = sqlx::query(
            "SELECT id, user_id, device_id, token, valid_until_ms, puppets_user_id, last_validated, refresh_token_id
               FROM access_tokens WHERE user_id = ANY($1)",
        )
        .bind(&self.active_users)
        .fetch_all(&self.src)
        .await?;
        let mut na = 0usize;
        for r in &tokens {
            na += sqlx::query(
                "INSERT INTO access_tokens (token, user_id, device_id, created_ts, expires_ts, last_used_ts, refresh_token, puppets_user_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING",
            )
            .bind(r.get::<String, _>("token"))
            .bind(r.get::<String, _>("user_id"))
            .bind(r.get::<Option<String>, _>("device_id"))
            .bind(r.get::<Option<i64>, _>("last_validated").unwrap_or(self.now))
            .bind(r.get::<Option<i64>, _>("valid_until_ms"))
            .bind(r.get::<Option<i64>, _>("last_validated"))
            .bind(r.get::<Option<i64>, _>("refresh_token_id").and_then(|id| token_by_id.get(&id).cloned()))
            .bind(r.get::<Option<String>, _>("puppets_user_id"))
            .execute(&self.dst)
            .await?
            .rows_affected() as usize;
        }
        // Pushers reference access tokens by id in Synapse; remember the mapping for later.
        println!("devices: {nd}, refresh tokens: {nr}, access tokens: {na}");
        Ok(())
    }

    async fn e2ee(&self) -> anyhow::Result<()> {
        let mut counts = Vec::new();
        let rows = sqlx::query("SELECT user_id, device_id, ts_added_ms, key_json FROM e2e_device_keys_json WHERE user_id = ANY($1)")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            n += sqlx::query("INSERT INTO device_keys (user_id, device_id, key_json, updated_ts) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING")
                .bind(r.get::<String, _>("user_id")).bind(r.get::<String, _>("device_id"))
                .bind(to_jsonb(&r.get::<String, _>("key_json"))).bind(r.get::<Option<i64>, _>("ts_added_ms").unwrap_or(self.now))
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        counts.push(("device keys", n));

        let rows = sqlx::query("SELECT user_id, device_id, algorithm, key_id, ts_added_ms, key_json FROM e2e_one_time_keys_json WHERE user_id = ANY($1)")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            n += sqlx::query("INSERT INTO one_time_keys (user_id, device_id, algorithm, key_id, key_json, created_ts) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING")
                .bind(r.get::<String, _>("user_id")).bind(r.get::<String, _>("device_id")).bind(r.get::<String, _>("algorithm"))
                .bind(r.get::<String, _>("key_id")).bind(to_jsonb(&r.get::<String, _>("key_json"))).bind(r.get::<Option<i64>, _>("ts_added_ms").unwrap_or(self.now))
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        counts.push(("one-time keys", n));

        let rows = sqlx::query("SELECT user_id, device_id, algorithm, key_id, key_json, COALESCE(used, false) AS used FROM e2e_fallback_keys_json WHERE user_id = ANY($1)")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            n += sqlx::query("INSERT INTO fallback_keys (user_id, device_id, algorithm, key_id, key_json, used) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING")
                .bind(r.get::<String, _>("user_id")).bind(r.get::<String, _>("device_id")).bind(r.get::<String, _>("algorithm"))
                .bind(r.get::<String, _>("key_id")).bind(to_jsonb(&r.get::<String, _>("key_json"))).bind(r.get::<bool, _>("used"))
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        counts.push(("fallback keys", n));

        let rows = sqlx::query("SELECT user_id, keytype, keydata FROM e2e_cross_signing_keys WHERE user_id = ANY($1) ORDER BY stream_id")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            n += sqlx::query("INSERT INTO cross_signing_keys (user_id, key_type, key_json, updated_ts) VALUES ($1, $2, $3, $4)
                              ON CONFLICT (user_id, key_type) DO UPDATE SET key_json = EXCLUDED.key_json")
                .bind(r.get::<String, _>("user_id")).bind(r.get::<String, _>("keytype"))
                .bind(to_jsonb(&r.get::<String, _>("keydata"))).bind(self.now)
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        counts.push(("cross-signing keys", n));

        let rows = sqlx::query("SELECT user_id, key_id, target_user_id, target_device_id, signature FROM e2e_cross_signing_signatures WHERE user_id = ANY($1)")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            n += sqlx::query("INSERT INTO key_signatures (target_user_id, target_key_id, signing_user_id, signing_key_id, signature) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING")
                .bind(r.get::<String, _>("target_user_id")).bind(r.get::<String, _>("target_device_id"))
                .bind(r.get::<String, _>("user_id")).bind(r.get::<String, _>("key_id")).bind(r.get::<String, _>("signature"))
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        counts.push(("key signatures", n));

        let rows = sqlx::query("SELECT user_id, version, algorithm, auth_data, COALESCE(deleted, 0) AS deleted, COALESCE(etag, 0) AS etag FROM e2e_room_keys_versions WHERE user_id = ANY($1)")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            let algorithm = json!({ "algorithm": r.get::<String, _>("algorithm"), "auth_data": to_jsonb(&r.get::<String, _>("auth_data")) });
            n += sqlx::query("INSERT INTO key_backup_versions (user_id, version, algorithm, etag, deleted) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING")
                .bind(r.get::<String, _>("user_id")).bind(r.get::<i64, _>("version")).bind(algorithm.to_string())
                .bind(r.get::<i64, _>("etag")).bind(r.get::<i32, _>("deleted") != 0)
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        counts.push(("backup versions", n));

        let rows = sqlx::query("SELECT user_id, room_id, session_id, version, first_message_index, forwarded_count, is_verified, session_data FROM e2e_room_keys WHERE user_id = ANY($1)")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            n += sqlx::query("INSERT INTO key_backup_keys (user_id, version, room_id, session_id, first_message_index, forwarded_count, is_verified, session_data) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING")
                .bind(r.get::<String, _>("user_id")).bind(r.get::<i64, _>("version")).bind(r.get::<String, _>("room_id")).bind(r.get::<String, _>("session_id"))
                .bind(i64::from(r.get::<Option<i32>, _>("first_message_index").unwrap_or(0))).bind(i64::from(r.get::<Option<i32>, _>("forwarded_count").unwrap_or(0)))
                .bind(r.get::<Option<bool>, _>("is_verified").unwrap_or(false)).bind(r.get::<String, _>("session_data"))
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        counts.push(("backup keys", n));

        // Pending to-device messages (room keys for devices that were offline). A client says up to
        // which number it had them on Synapse, so that these come after all of Synapse's.
        self.go_on_after("to_device_seq", TO_DEVICE).await?;
        let rows = sqlx::query("SELECT user_id, device_id, message_json FROM device_inbox WHERE user_id = ANY($1) ORDER BY stream_id")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        // Those of an earlier import have other numbers.
        sqlx::query("DELETE FROM to_device_messages WHERE user_id = ANY($1)")
            .bind(&self.active_users)
            .execute(&self.dst)
            .await?;
        let mut n = 0usize;
        for r in &rows {
            let m = to_jsonb(&r.get::<String, _>("message_json"));
            let (Some(ty), Some(sender)) = (
                m.get("type").and_then(Value::as_str),
                m.get("sender").and_then(Value::as_str),
            ) else {
                continue;
            };
            n += sqlx::query("INSERT INTO to_device_messages (stream_id, user_id, device_id, sender, event_type, content, created_ts) VALUES (nextval('to_device_seq'), $1, $2, $3, $4, $5, $6)")
                .bind(r.get::<String, _>("user_id")).bind(r.get::<String, _>("device_id")).bind(sender).bind(ty)
                .bind(m.get("content").cloned().unwrap_or(Value::Null)).bind(self.now)
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        counts.push(("pending to-device messages", n));

        // The device-list stream: one entry per active user at Synapse's position, and the
        // sequence continues from there so remote servers keep accepting updates.
        self.go_on_after("device_lists_seq", DEVICE_LISTS).await?;
        let rows = sqlx::query("SELECT user_id, max(stream_id) AS stream_id FROM device_lists_stream WHERE user_id = ANY($1) GROUP BY user_id")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        for r in &rows {
            sqlx::query("INSERT INTO device_list_changes (stream_id, user_id, device_id, changed_ts) VALUES ($1, $2, NULL, $3) ON CONFLICT DO NOTHING")
                .bind(r.get::<i64, _>("stream_id")).bind(r.get::<String, _>("user_id")).bind(self.now)
                .execute(&self.dst).await?;
        }
        counts.push(("device-list positions", rows.len()));
        println!(
            "e2ee: {}",
            counts
                .iter()
                .map(|(k, v)| format!("{k} {v}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        Ok(())
    }

    async fn account_data(&self) -> anyhow::Result<()> {
        let mut n = 0usize;
        let rows = sqlx::query(
            "SELECT user_id, account_data_type, content FROM account_data WHERE user_id = ANY($1)",
        )
        .bind(&self.active_users)
        .fetch_all(&self.src)
        .await?;
        for r in &rows {
            n += self
                .put_account_data(
                    &r.get::<String, _>("user_id"),
                    "",
                    &r.get::<String, _>("account_data_type"),
                    to_jsonb(&r.get::<String, _>("content")),
                )
                .await?;
        }
        let rows = sqlx::query("SELECT user_id, room_id, account_data_type, content FROM room_account_data WHERE user_id = ANY($1) AND room_id = ANY($2)")
            .bind(&self.active_users).bind(&self.rooms).fetch_all(&self.src).await?;
        for r in &rows {
            n += self
                .put_account_data(
                    &r.get::<String, _>("user_id"),
                    &r.get::<String, _>("room_id"),
                    &r.get::<String, _>("account_data_type"),
                    to_jsonb(&r.get::<String, _>("content")),
                )
                .await?;
        }
        // Room tags are account data in the client API; Synapse keeps them apart.
        let rows = sqlx::query("SELECT user_id, room_id, tag, content FROM room_tags WHERE user_id = ANY($1) AND room_id = ANY($2) ORDER BY user_id, room_id")
            .bind(&self.active_users).bind(&self.rooms).fetch_all(&self.src).await?;
        let mut tags: HashMap<(String, String), serde_json::Map<String, Value>> = HashMap::new();
        for r in &rows {
            tags.entry((r.get("user_id"), r.get("room_id")))
                .or_default()
                .insert(
                    r.get::<String, _>("tag"),
                    to_jsonb(&r.get::<String, _>("content")),
                );
        }
        for ((user, room), map) in tags {
            n += self
                .put_account_data(&user, &room, "m.tag", json!({ "tags": map }))
                .await?;
        }
        let rows = sqlx::query("SELECT full_user_id, filter_id, convert_from(filter_json, 'UTF8') AS filter_json FROM user_filters WHERE full_user_id = ANY($1)")
            .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut nf = 0usize;
        for r in &rows {
            nf += sqlx::query("INSERT INTO filters (user_id, filter_id, filter_json) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING")
                .bind(r.get::<String, _>("full_user_id")).bind(r.get::<i64, _>("filter_id")).bind(to_jsonb(&r.get::<String, _>("filter_json")))
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        println!("account data: {n}, filters: {nf}");
        Ok(())
    }

    async fn put_account_data(
        &self,
        user: &str,
        room: &str,
        ty: &str,
        content: Value,
    ) -> anyhow::Result<usize> {
        if content.is_null() {
            return Ok(0);
        }
        Ok(sqlx::query(
            "INSERT INTO account_data (user_id, room_id, data_type, content, stream_id) VALUES ($1, $2, $3, $4, nextval('account_data_seq'))
             ON CONFLICT (user_id, room_id, data_type) DO UPDATE SET content = EXCLUDED.content, stream_id = EXCLUDED.stream_id",
        )
        .bind(user).bind(room).bind(ty).bind(content)
        .execute(&self.dst).await?.rows_affected() as usize)
    }

    async fn pushers(&self) -> anyhow::Result<()> {
        let rows = sqlx::query(
            "SELECT p.user_name, p.kind, p.app_id, p.app_display_name, p.device_display_name, p.pushkey, p.ts, p.lang, p.data, p.profile_tag,
                    p.last_stream_ordering, t.token, COALESCE(p.enabled, true) AS enabled, to_jsonb(p)->>'device_id' AS device_id
               FROM pushers p LEFT JOIN access_tokens t ON t.id = p.access_token
              WHERE p.user_name = ANY($1) AND p.kind = 'http'",
        )
        .bind(&self.active_users).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            n += sqlx::query(
                "INSERT INTO pushers (user_id, app_id, pushkey, kind, app_display_name, device_display_name, profile_tag, lang, data, created_ts, last_stream_ordering, access_token, pusher_enabled, pusher_device_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) ON CONFLICT DO NOTHING",
            )
            .bind(r.get::<String, _>("user_name")).bind(r.get::<String, _>("app_id")).bind(r.get::<String, _>("pushkey")).bind(r.get::<String, _>("kind"))
            .bind(r.get::<Option<String>, _>("app_display_name").unwrap_or_default()).bind(r.get::<Option<String>, _>("device_display_name").unwrap_or_default())
            .bind(r.get::<Option<String>, _>("profile_tag")).bind(r.get::<Option<String>, _>("lang").unwrap_or_else(|| "en".into()))
            .bind(to_jsonb(&r.get::<Option<String>, _>("data").unwrap_or_else(|| "{}".into()))).bind(r.get::<Option<i64>, _>("ts").unwrap_or(self.now))
            .bind(r.get::<Option<i64>, _>("last_stream_ordering").unwrap_or(0)).bind(r.get::<Option<String>, _>("token"))
            .bind(r.get::<bool, _>("enabled")).bind(r.get::<Option<String>, _>("device_id"))
            .execute(&self.dst).await?.rows_affected() as usize;
        }
        println!("pushers: {n}");
        Ok(())
    }

    async fn rooms(&mut self) -> anyhow::Result<()> {
        let rows = sqlx::query("SELECT room_id, room_version, creator, COALESCE(is_public, false) AS is_public, COALESCE(has_auth_chain_index, false) AS hac FROM rooms WHERE room_id = ANY($1)")
            .bind(&self.rooms).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            let room_id: String = r.get("room_id");
            let version: String = r
                .get::<Option<String>, _>("room_version")
                .unwrap_or_else(|| "1".into());
            let rv = RoomVersionId::try_from(version.as_str())
                .map_err(|e| anyhow::anyhow!("{room_id}: room version {version}: {e}"))?;
            let rules = asaroton_core::room_version::rules(&rv)
                .map_err(|e| anyhow::anyhow!("{room_id}: {e}"))?;
            self.rules.insert(room_id.clone(), rules);
            n += sqlx::query("INSERT INTO rooms (room_id, room_version, creator, is_public, has_auth_chain_index, created_ts) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING")
                .bind(&room_id).bind(&version)
                // Synapse stores '' for a room it first heard of through an invite.
                .bind(r.get::<Option<String>, _>("creator").filter(|c| !c.is_empty()))
                .bind(r.get::<bool, _>("is_public")).bind(r.get::<bool, _>("hac")).bind(self.now)
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        let rows = sqlx::query(
            "SELECT room_alias, room_id, creator FROM room_aliases WHERE room_id = ANY($1)",
        )
        .bind(&self.rooms)
        .fetch_all(&self.src)
        .await?;
        let mut na = 0usize;
        for r in &rows {
            na += sqlx::query("INSERT INTO room_aliases (alias, room_id, creator, created_ts) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING")
                .bind(r.get::<String, _>("room_alias")).bind(r.get::<String, _>("room_id")).bind(r.get::<Option<String>, _>("creator")).bind(self.now)
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        println!("rooms: {n}, aliases: {na}");
        Ok(())
    }

    /// The rooms that application services list in directories of their own. They are account
    /// data of the service's user, whom Synapse's database does not name: it is in the
    /// registration.
    async fn appservice_directories(&self, appservices: &[Registration]) -> anyhow::Result<()> {
        let rows = sqlx::query(
            "SELECT appservice_id, network_id, room_id FROM appservice_room_list WHERE room_id = ANY($1)",
        )
        .bind(&self.rooms)
        .fetch_all(&self.src)
        .await?;
        let mut listed: HashMap<(String, String), BTreeSet<String>> = HashMap::new();
        for r in &rows {
            listed
                .entry((r.get("appservice_id"), r.get("room_id")))
                .or_default()
                .insert(r.get("network_id"));
        }
        let mut n = 0usize;
        let mut unknown: BTreeSet<String> = BTreeSet::new();
        for ((id, room), networks) in listed {
            let Some(service) = appservices.iter().find(|a| a.id == id) else {
                unknown.insert(id);
                continue;
            };
            let user = format!("@{}:{}", service.sender_localpart, self.server_name);
            n += self
                .put_account_data(
                    &user,
                    &room,
                    APPSERVICE_DIRECTORIES,
                    json!({ "networks": networks }),
                )
                .await?;
        }
        println!("rooms in the directories of application services: {n}");
        for id in unknown {
            println!(
                "WARNING: application service {id:?} lists rooms of its own, but the configuration has no registration with that ID: they are left out"
            );
        }
        Ok(())
    }

    /// Says how many could not be read.
    async fn events(&self) -> anyhow::Result<usize> {
        // Redactions that apply within the selected rooms: target -> redaction event.
        let rows = sqlx::query(
            "SELECT r.redacts, r.event_id FROM redactions r JOIN events e ON e.event_id = r.event_id
              WHERE e.room_id = ANY($1) AND NOT EXISTS (SELECT 1 FROM rejections x WHERE x.event_id = r.event_id)",
        )
        .bind(&self.rooms).fetch_all(&self.src).await?;
        let mut redactions: HashMap<String, Vec<String>> = HashMap::new();
        for r in &rows {
            let of_target = redactions.entry(r.get("redacts")).or_default();
            of_target.push(r.get("event_id"));
        }
        // Bans and kicks that hid what the user had said in the room as well (MSC4293), up to the
        // event that let the user in again, which is not hidden. Synapse writes one down when
        // whoever banned may redact.
        let mut bans = HashMap::new();
        for row in self.rows_of("room_ban_redactions").await? {
            let id = |column| text(&row, column).unwrap_or_default().to_owned();
            let until = number(&row, "redact_end_ordering").unwrap_or(i64::MAX);
            let ban = (id("redacting_event_id"), until);
            bans.insert((id("room_id"), id("user_id")), ban);
        }
        let mut hidden = 0usize;
        let mut without_power = 0usize;
        let mut after = i64::MIN;
        let (mut total, mut skipped, mut redacted, mut rel, mut searchable) =
            (0usize, 0usize, 0usize, 0usize, 0usize);
        loop {
            let rows = sqlx::query(
                "SELECT e.event_id, e.room_id, e.type, e.state_key, e.sender, e.origin_server_ts, e.depth, e.stream_ordering,
                        COALESCE(e.outlier, false) AS outlier, e.received_ts, j.json, j.internal_metadata,
                        (x.event_id IS NOT NULL) AS rejected, sg.state_group
                   FROM events e JOIN event_json j ON j.event_id = e.event_id
                   LEFT JOIN rejections x ON x.event_id = e.event_id
                   LEFT JOIN event_to_state_groups sg ON sg.event_id = e.event_id
                  WHERE e.room_id = ANY($1) AND e.stream_ordering > $2
                  ORDER BY e.stream_ordering LIMIT 2000",
            )
            .bind(&self.rooms).bind(after)
            .fetch_all(&self.src).await?;
            if rows.is_empty() {
                break;
            }
            let (
                mut so,
                mut ids,
                mut rooms,
                mut types,
                mut keys,
                mut senders,
                mut ts,
                mut depths,
                mut jsons,
                mut originals,
                mut groups,
                mut rej,
                mut soft,
                mut outl,
                mut recv,
            ) = (
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            );
            let (mut edge_e, mut edge_p, mut auth_e, mut auth_a) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            let (mut rel_rows, mut search_rows): (
                Vec<(String, String, String, String, String, String, i64, i64)>,
                Vec<(String, String, i64, i64, String)>,
            ) = (Vec::new(), Vec::new());
            for r in &rows {
                let stream: i64 = r.get("stream_ordering");
                after = stream;
                let event_id: String = r.get("event_id");
                let room_id: String = r.get("room_id");
                let Some(rules) = self.rules.get(&room_id) else {
                    continue;
                };
                let raw = match asaroton_core::canonical::from_str(&r.get::<String, _>("json")) {
                    Ok(o) => o,
                    Err(e) => {
                        eprintln!("{event_id}: unparsable JSON ({e}); skipped");
                        skipped += 1;
                        continue;
                    }
                };
                let Ok(eid) = OwnedEventId::try_from(event_id.as_str()) else {
                    skipped += 1;
                    continue;
                };
                let pdu = match Pdu::from_canonical_trusted(raw, rules, eid.clone()) {
                    Ok(p) => p,
                    Err(e) => {
                        eprintln!("{event_id}: not a valid PDU ({e}); skipped");
                        skipped += 1;
                        continue;
                    }
                };
                let mut json_obj = pdu.raw().clone();
                json_obj.remove("unsigned");
                let original = asaroton_core::canonical::to_string(&json_obj);
                let mut because = None;
                for by in redactions.get(&event_id).into_iter().flatten() {
                    let by = self.load_pdu(by, rules).await;
                    // One that cannot be read was applied by Synapse as far as anyone knows.
                    if let Some(by) = &by
                        && !self.may_redact(by, &pdu, rules).await?
                    {
                        without_power += 1;
                        continue;
                    }
                    because = Some(by);
                    break;
                }
                if because.is_none()
                    && let Some((ban, until)) =
                        bans.get(&(room_id.clone(), pdu.sender().to_string()))
                    && stream < *until
                {
                    because = Some(self.load_pdu(ban, rules).await);
                    hidden += 1;
                }
                let (json, original_json) = match because {
                    Some(because) => {
                        match asaroton_core::redaction::redact_pdu(&pdu, rules, because.as_ref()) {
                            Ok(red) => {
                                redacted += 1;
                                (
                                    // With the redaction: clients know a deleted message by it.
                                    asaroton_core::canonical::to_string(red.raw()),
                                    // As when this server redacts: the content is gone.
                                    Some(asaroton_store::kept_of_redacted(&original)),
                                )
                            }
                            Err(_) => (original.clone(), None),
                        }
                    }
                    None => (original.clone(), None),
                };
                let meta = to_jsonb(
                    &r.get::<Option<String>, _>("internal_metadata")
                        .unwrap_or_else(|| "{}".into()),
                );
                let is_rejected: bool = r.get("rejected");
                let is_outlier: bool = r.get("outlier");
                so.push(stream);
                ids.push(event_id.clone());
                rooms.push(room_id.clone());
                types.push(pdu.event_type().to_string());
                keys.push(pdu.state_key().map(str::to_owned));
                senders.push(pdu.sender().to_string());
                ts.push(asaroton_store::uint_to_i64(pdu.origin_server_ts().0));
                depths.push(asaroton_store::uint_to_i64(pdu.depth()));
                jsons.push(json);
                let was_redacted = original_json.is_some();
                originals.push(original_json);
                groups.push(if is_outlier {
                    None
                } else {
                    r.get::<Option<i64>, _>("state_group")
                });
                rej.push(is_rejected);
                soft.push(
                    meta.get("soft_failed")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                );
                outl.push(is_outlier);
                recv.push(r.get::<Option<i64>, _>("received_ts").unwrap_or(self.now));
                for p in pdu.prev_events() {
                    edge_e.push(event_id.clone());
                    edge_p.push(p.to_string());
                }
                for a in pdu.auth_events() {
                    auth_e.push(event_id.clone());
                    auth_a.push(a.to_string());
                }
                if !is_rejected && !was_redacted {
                    let sent = asaroton_store::uint_to_i64(pdu.origin_server_ts().0);
                    if let Some((target, rel_type)) = asaroton_store::relation_of(&pdu) {
                        rel_rows.push((
                            event_id.clone(),
                            room_id.clone(),
                            target,
                            rel_type,
                            pdu.event_type().to_string(),
                            pdu.sender().to_string(),
                            sent,
                            stream,
                        ));
                    }
                    if let Some(text) = asaroton_store::search_text_of(&pdu) {
                        search_rows.push((event_id, room_id, stream, sent, text));
                    }
                }
            }
            let mut tx = self.dst.begin().await?;
            total += sqlx::query(
                "INSERT INTO events (stream_ordering, event_id, room_id, event_type, state_key, sender, origin_server_ts, depth, json, original_json, state_group, rejected, soft_failed, outlier, received_ts)
                 SELECT * FROM UNNEST($1::bigint[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::bigint[], $8::bigint[], $9::text[], $10::text[], $11::bigint[], $12::bool[], $13::bool[], $14::bool[], $15::bigint[])
                 ON CONFLICT (event_id) DO NOTHING",
            )
            .bind(&so).bind(&ids).bind(&rooms).bind(&types).bind(&keys).bind(&senders).bind(&ts).bind(&depths).bind(&jsons).bind(&originals).bind(&groups).bind(&rej).bind(&soft).bind(&outl).bind(&recv)
            .execute(&mut *tx).await?.rows_affected() as usize;
            sqlx::query("INSERT INTO event_edges (event_id, prev_event_id) SELECT * FROM UNNEST($1::text[], $2::text[]) ON CONFLICT DO NOTHING")
                .bind(&edge_e).bind(&edge_p).execute(&mut *tx).await?;
            sqlx::query("INSERT INTO event_auth (event_id, auth_event_id) SELECT * FROM UNNEST($1::text[], $2::text[]) ON CONFLICT DO NOTHING")
                .bind(&auth_e).bind(&auth_a).execute(&mut *tx).await?;
            if !rel_rows.is_empty() {
                let (a, b, c, d, e, f, g, h): (
                    Vec<_>,
                    Vec<_>,
                    Vec<_>,
                    Vec<_>,
                    Vec<_>,
                    Vec<_>,
                    Vec<_>,
                    Vec<_>,
                ) = rel_rows
                    .iter()
                    .cloned()
                    .map(|t| (t.0, t.1, t.2, t.3, t.4, t.5, t.6, t.7))
                    .fold(
                        Default::default(),
                        |mut acc: (
                            Vec<String>,
                            Vec<String>,
                            Vec<String>,
                            Vec<String>,
                            Vec<String>,
                            Vec<String>,
                            Vec<i64>,
                            Vec<i64>,
                        ),
                         t| {
                            acc.0.push(t.0);
                            acc.1.push(t.1);
                            acc.2.push(t.2);
                            acc.3.push(t.3);
                            acc.4.push(t.4);
                            acc.5.push(t.5);
                            acc.6.push(t.6);
                            acc.7.push(t.7);
                            acc
                        },
                    );
                rel += sqlx::query("INSERT INTO event_relations (event_id, room_id, relates_to, rel_type, event_type, sender, origin_server_ts, stream_ordering) SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::bigint[], $8::bigint[]) ON CONFLICT DO NOTHING")
                    .bind(&a).bind(&b).bind(&c).bind(&d).bind(&e).bind(&f).bind(&g).bind(&h).execute(&mut *tx).await?.rows_affected() as usize;
            }
            if !search_rows.is_empty() {
                let (a, b, c, d, e): (Vec<String>, Vec<String>, Vec<i64>, Vec<i64>, Vec<String>) =
                    search_rows.iter().cloned().fold(
                        Default::default(),
                        |mut acc: (Vec<String>, Vec<String>, Vec<i64>, Vec<i64>, Vec<String>),
                         t| {
                            acc.0.push(t.0);
                            acc.1.push(t.1);
                            acc.2.push(t.2);
                            acc.3.push(t.3);
                            acc.4.push(t.4);
                            acc
                        },
                    );
                searchable += sqlx::query("INSERT INTO event_search (event_id, room_id, stream_ordering, origin_server_ts, vector, value) SELECT id, room, so, ts, to_tsvector('english', txt), txt FROM UNNEST($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::text[]) AS u(id, room, so, ts, txt) ON CONFLICT DO NOTHING")
                    .bind(&a).bind(&b).bind(&c).bind(&d).bind(&e).execute(&mut *tx).await?.rows_affected() as usize;
            }
            tx.commit().await?;
            if total % 20000 < 2000 {
                println!("events: {total} so far (stream position {after})");
            }
        }
        println!(
            "events: {total} imported, {skipped} skipped, {redacted} redacted, {rel} relations, {searchable} searchable"
        );
        println!("events redacted since a ban hid them: {hidden}");
        println!("redactions left out, as their senders may not redact the event: {without_power}");
        Ok(skipped)
    }

    /// Those of these events that did not come along. Neither do the entries of the state that
    /// name them.
    async fn skipped_of(
        &self,
        events: impl IntoIterator<Item = &String>,
    ) -> anyhow::Result<HashSet<String>> {
        let events: HashSet<&String> = events.into_iter().collect();
        let skipped: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM UNNEST($1::text[]) AS asked(id)
              WHERE NOT EXISTS (SELECT 1 FROM events WHERE event_id = id)",
        )
        .bind(events.into_iter().collect::<Vec<_>>())
        .fetch_all(&self.dst)
        .await?;
        Ok(skipped.into_iter().collect())
    }

    /// Whether this server lets `redaction` redact `target`: Synapse keeps every redaction it
    /// received, and in room versions 3 and up the authorization rules let through those of
    /// people who may not redact the event. Judged by the power its sender had then.
    async fn may_redact(
        &self,
        redaction: &Pdu,
        target: &Pdu,
        rules: &ruma::room_version_rules::RoomVersionRules,
    ) -> anyhow::Result<bool> {
        let rule = self.rule_for(redaction, rules).await?;
        Ok(rule.reach.covers(redaction, target))
    }

    async fn rule_for(
        &self,
        redaction: &Pdu,
        rules: &ruma::room_version_rules::RoomVersionRules,
    ) -> anyhow::Result<RedactionRule> {
        // Rooms of version 12 do not name the create event among those that authorize.
        let create: Option<String> = sqlx::query_scalar(
            "SELECT event_id FROM current_state_events WHERE room_id = $1 AND type = 'm.room.create'",
        )
        .bind(redaction.room_id().as_str())
        .fetch_optional(&self.src)
        .await?;
        let mut state = StatePdus::new();
        let named = redaction.auth_events().iter().map(ToString::to_string);
        for id in create.into_iter().chain(named) {
            if let Some(event) = self.load_pdu(&id, rules).await
                && let Some(key) = event.state_key().map(str::to_owned)
            {
                state.insert((event.event_type().to_string().into(), key), event);
            }
        }
        let server = <&ruma::ServerName>::try_from(self.server_name.as_str())?;
        Ok(redaction_rule(redaction, server, rules, &state))
    }

    /// Redactions of events that Synapse does not have. When such an event comes later, from
    /// another server, it is redacted as it is stored.
    async fn waiting_redactions(&self) -> anyhow::Result<()> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT r.event_id, r.redacts, e.room_id FROM redactions r JOIN events e ON e.event_id = r.event_id
              WHERE e.room_id = ANY($1) AND NOT e.outlier AND r.redacts IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM events t WHERE t.event_id = r.redacts)
                AND NOT EXISTS (SELECT 1 FROM rejections x WHERE x.event_id = r.event_id)",
        )
        .bind(&self.rooms)
        .fetch_all(&self.src)
        .await?;
        let mut n = 0u64;
        for (event_id, redacts, room) in &rows {
            let Some(rules) = self.rules.get(room) else {
                continue;
            };
            let Some(redaction) = self.load_pdu(event_id, rules).await else {
                continue;
            };
            let rule = self.rule_for(&redaction, rules).await?;
            n += sqlx::query(
                "INSERT INTO waiting_redactions (event_id, redacts, reach)
                 SELECT event_id, $2, $3 FROM events WHERE event_id = $1 ON CONFLICT DO NOTHING",
            )
            .bind(event_id)
            .bind(redacts)
            .bind(rule.reach.as_str())
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        println!("redactions that wait for their event: {n}");
        Ok(())
    }

    async fn load_pdu(
        &self,
        event_id: &str,
        rules: &ruma::room_version_rules::RoomVersionRules,
    ) -> Option<Pdu> {
        let row = sqlx::query("SELECT json FROM event_json WHERE event_id = $1")
            .bind(event_id)
            .fetch_optional(&self.src)
            .await
            .ok()??;
        let mut raw = asaroton_core::canonical::from_str(&row.get::<String, _>("json")).ok()?;
        // What Synapse noted there for itself.
        raw.remove("unsigned");
        let eid = OwnedEventId::try_from(event_id).ok()?;
        Pdu::from_canonical_trusted(raw, rules, eid).ok()
    }

    /// Says how many entries of the state it left out.
    async fn state(&self) -> anyhow::Result<usize> {
        // A parent outside the selection is omitted. Read by ID so older
        // groups are in the destination when later batches refer to them.
        let mut chunks = sqlx::query_as::<_, (i64, String, Option<i64>)>(
            "SELECT g.id, g.room_id, parent.id
             FROM state_groups g
             LEFT JOIN state_group_edges e ON e.state_group = g.id
             LEFT JOIN state_groups parent ON parent.id = e.prev_state_group AND parent.room_id = ANY($1)
             WHERE g.room_id = ANY($1) ORDER BY g.id",
        )
        .bind(&self.rooms)
        .fetch(&self.src)
        .chunks(5_000);
        let mut n = 0usize;
        while let Some(chunk) = chunks.next().await {
            let mut ids = Vec::with_capacity(chunk.len());
            let mut rooms = Vec::with_capacity(chunk.len());
            let mut prevs = Vec::with_capacity(chunk.len());
            for row in chunk {
                let (id, room, parent) = row?;
                ids.push(id);
                rooms.push(room);
                prevs.push(parent);
            }
            n += sqlx::query("INSERT INTO state_groups (id, room_id, prev_group) SELECT * FROM UNNEST($1::bigint[], $2::text[], $3::bigint[]) ON CONFLICT DO NOTHING")
                .bind(&ids).bind(&rooms).bind(&prevs).execute(&self.dst).await?.rows_affected() as usize;
        }
        // A single state group can span several destination batches. Stream the
        // selected rows once so no partial group has to be reread at the boundary.
        let mut chunks = sqlx::query_as::<_, (i64, String, String, String)>(
            "SELECT state_group, type, state_key, event_id FROM state_groups_state WHERE room_id = ANY($1)",
        )
        .bind(&self.rooms)
        .fetch(&self.src)
        .chunks(20_000);
        let (mut rows_n, mut left_out) = (0usize, 0usize);
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk.into_iter().collect::<sqlx::Result<Vec<_>>>()?;
            let skipped = self.skipped_of(chunk.iter().map(|row| &row.3)).await?;
            let mut groups = Vec::with_capacity(chunk.len());
            let mut types = Vec::with_capacity(chunk.len());
            let mut keys = Vec::with_capacity(chunk.len());
            let mut events = Vec::with_capacity(chunk.len());
            for (group, event_type, state_key, event_id) in chunk {
                if skipped.contains(&event_id) {
                    left_out += 1;
                    continue;
                }
                groups.push(group);
                types.push(event_type);
                keys.push(state_key);
                events.push(event_id);
            }
            rows_n += sqlx::query("INSERT INTO state_groups_state (state_group, event_type, state_key, event_id) SELECT * FROM UNNEST($1::bigint[], $2::text[], $3::text[], $4::text[]) ON CONFLICT DO NOTHING")
                .bind(&groups).bind(&types).bind(&keys).bind(&events).execute(&self.dst).await?.rows_affected() as usize;
        }
        let max: Option<i64> = sqlx::query("SELECT max(id) FROM state_groups")
            .fetch_one(&self.dst)
            .await?
            .get(0);
        if let Some(m) = max {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER SEQUENCE state_groups_id_seq RESTART WITH {}",
                m + 1
            )))
            .execute(&self.dst)
            .await?;
        }
        println!("state groups: {n}, state rows: {rows_n}");
        Ok(left_out)
    }

    /// Says how many entries of the current state it left out.
    async fn memberships_and_extremities(&self) -> anyhow::Result<usize> {
        const BATCH_SIZE: usize = 5_000;
        let mut chunks = sqlx::query_as::<_, (String, String, String, String, Option<String>)>(
            "SELECT room_id, type, state_key, event_id, membership FROM current_state_events WHERE room_id = ANY($1)",
        )
        .bind(&self.rooms)
        .fetch(&self.src)
        .chunks(BATCH_SIZE);
        let (mut n, mut left_out) = (0usize, 0usize);
        while let Some(chunk) = chunks.next().await {
            let mut chunk = chunk.into_iter().collect::<sqlx::Result<Vec<_>>>()?;
            let skipped = self.skipped_of(chunk.iter().map(|row| &row.3)).await?;
            for (room, kind, key, event, _) in
                chunk.extract_if(.., |(_, _, _, event, _)| skipped.contains(event))
            {
                println!("WARNING: {room} goes on without its {kind} {key:?}: {event} was skipped");
                left_out += 1;
            }
            let (rooms, types, keys, events, memberships): (
                Vec<_>,
                Vec<_>,
                Vec<_>,
                Vec<_>,
                Vec<_>,
            ) = chunk.into_iter().collect();
            n += sqlx::query("INSERT INTO current_state_events (room_id, event_type, state_key, event_id, membership) SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::text[]) ON CONFLICT DO NOTHING")
                .bind(&rooms).bind(&types).bind(&keys).bind(&events).bind(&memberships)
                .execute(&self.dst).await?.rows_affected() as usize;
        }
        // Membership rows from the current member events.
        let nm = sqlx::query(
            "INSERT INTO room_memberships (room_id, user_id, membership, event_id, sender, display_name, avatar_url, stream_ordering, forgotten)
             SELECT c.room_id, c.state_key, c.membership, c.event_id, e.sender,
                    CASE WHEN jsonb_typeof(content->'displayname') = 'string' THEN content->>'displayname' END,
                    CASE WHEN jsonb_typeof(content->'avatar_url') = 'string' THEN content->>'avatar_url' END,
                    e.stream_ordering, FALSE
               FROM current_state_events c JOIN events e ON e.event_id = c.event_id
               -- jsonb cannot hold a NUL.
               CROSS JOIN LATERAL (SELECT replace(e.json, '\\u0000', '\\ufffd')::jsonb->'content' AS content) j
              WHERE c.event_type = 'm.room.member' AND c.membership IS NOT NULL
             ON CONFLICT (room_id, user_id) DO NOTHING",
        )
        .execute(&self.dst).await?.rows_affected();
        self.rooms_outside().await?;
        // Synapse has a row for each membership that there was. Who forgot the room and came back
        // later has not forgotten it.
        let mut chunks = sqlx::query_as::<_, (String, String)>(
            "SELECT DISTINCT m.room_id, m.user_id FROM room_memberships m
             JOIN local_current_membership l
               ON l.room_id = m.room_id AND l.user_id = m.user_id AND l.event_id = m.event_id
             WHERE m.forgotten = 1 AND m.user_id = ANY($1) AND m.room_id = ANY($2)",
        )
        .bind(&self.active_users)
        .bind(&self.rooms)
        .fetch(&self.src)
        .chunks(BATCH_SIZE);
        let mut forgotten = 0usize;
        while let Some(chunk) = chunks.next().await {
            let (rooms, users): (Vec<_>, Vec<_>) =
                chunk.into_iter().collect::<sqlx::Result<_>>()?;
            sqlx::query(
                "UPDATE room_memberships m SET forgotten = TRUE
                 FROM UNNEST($1::text[], $2::text[]) AS f(room_id, user_id)
                 WHERE m.room_id = f.room_id AND m.user_id = f.user_id",
            )
            .bind(&rooms)
            .bind(&users)
            .execute(&self.dst)
            .await?;
            forgotten += rooms.len();
        }
        let mut chunks = sqlx::query_as::<_, (String, String)>(
            "SELECT room_id, event_id FROM event_forward_extremities WHERE room_id = ANY($1)",
        )
        .bind(&self.rooms)
        .fetch(&self.src)
        .chunks(BATCH_SIZE);
        let mut extremities = 0usize;
        let mut without = BTreeSet::new();
        while let Some(chunk) = chunks.next().await {
            let mut chunk = chunk.into_iter().collect::<sqlx::Result<Vec<_>>>()?;
            let skipped = self.skipped_of(chunk.iter().map(|row| &row.1)).await?;
            let left_out = chunk.extract_if(.., |(_, event)| skipped.contains(event));
            without.extend(left_out.map(|(room, _)| room));
            let (rooms, events): (Vec<_>, Vec<_>) = chunk.into_iter().collect();
            sqlx::query(
                "INSERT INTO forward_extremities (room_id, event_id)
                 SELECT * FROM UNNEST($1::text[], $2::text[]) ON CONFLICT DO NOTHING",
            )
            .bind(&rooms)
            .bind(&events)
            .execute(&self.dst)
            .await?;
            extremities += rooms.len();
        }
        // A room goes on after its newest event, when that is not one that came along.
        sqlx::query(
            "INSERT INTO forward_extremities (room_id, event_id)
             SELECT room_id, event_id FROM UNNEST($1::text[]) AS r(id) CROSS JOIN LATERAL (
                 SELECT room_id, event_id FROM events
                  WHERE room_id = id AND state_group IS NOT NULL AND NOT rejected AND NOT soft_failed
                  ORDER BY stream_ordering DESC LIMIT 1) newest
              WHERE NOT EXISTS (SELECT 1 FROM forward_extremities WHERE room_id = id)",
        )
        .bind(without.into_iter().collect::<Vec<_>>())
        .execute(&self.dst)
        .await?;
        // Gaps: prev events referenced but not held.
        let missing = sqlx::query(
            "INSERT INTO missing_events (room_id, event_id, referenced_by)
             SELECT e.room_id, g.prev_event_id, g.event_id FROM event_edges g JOIN events e ON e.event_id = g.event_id
              WHERE NOT EXISTS (SELECT 1 FROM events p WHERE p.event_id = g.prev_event_id)
             ON CONFLICT DO NOTHING",
        )
        .execute(&self.dst).await?.rows_affected();
        println!(
            "current state: {n}, memberships: {nm}, forgotten: {forgotten}, extremities: {extremities}, missing prevs: {missing}"
        );
        Ok(left_out)
    }

    async fn receipts(&self) -> anyhow::Result<()> {
        let rows = sqlx::query("SELECT room_id, receipt_type, user_id, event_id, data, thread_id FROM receipts_linearized WHERE room_id = ANY($1) ORDER BY stream_id")
            .bind(&self.rooms).fetch_all(&self.src).await?;
        let mut n = 0usize;
        for r in &rows {
            n += sqlx::query(
                "INSERT INTO receipts (room_id, user_id, receipt_type, thread_id, event_id, data, stream_id) VALUES ($1, $2, $3, $4, $5, $6, nextval('receipts_seq'))
                 ON CONFLICT (room_id, user_id, receipt_type, thread_id) DO UPDATE SET event_id = EXCLUDED.event_id, data = EXCLUDED.data, stream_id = EXCLUDED.stream_id",
            )
            .bind(r.get::<String, _>("room_id")).bind(r.get::<String, _>("user_id")).bind(r.get::<String, _>("receipt_type"))
            .bind(r.get::<Option<String>, _>("thread_id").unwrap_or_default()).bind(r.get::<String, _>("event_id"))
            .bind(to_jsonb(&r.get::<Option<String>, _>("data").unwrap_or_else(|| "{}".into())))
            .execute(&self.dst).await?.rows_affected() as usize;
        }
        println!("receipts: {n}");
        Ok(())
    }

    /// Synapse's erased accounts (`erase` on deactivation). Synapse keeps no time of the
    /// erasure, so the position of the account's last imported event stands in for it: a
    /// deactivation made it leave its rooms, so that is about when it was. Whoever joins after
    /// it gets the redacted copies, as on Synapse; who was there before keeps the originals.
    /// Without this an import would serve an erased account's events to new members again.
    async fn erased_users(&self) -> anyhow::Result<()> {
        let exists: bool =
            sqlx::query_scalar("SELECT to_regclass('public.erased_users') IS NOT NULL")
                .fetch_one(&self.src)
                .await?;
        if !exists {
            println!("erased users: none (no table)");
            return Ok(());
        }
        let users: Vec<String> = sqlx::query_scalar("SELECT user_id FROM erased_users")
            .fetch_all(&self.src)
            .await?;
        let mut n = 0usize;
        for user in &users {
            n += sqlx::query(
                "INSERT INTO erased_users (user_id, erased_at, erased_ts)
                 SELECT $1, COALESCE(max(stream_ordering), 0), COALESCE(max(origin_server_ts), 0)
                 FROM events WHERE sender = $1
                 ON CONFLICT DO NOTHING",
            )
            .bind(user)
            .execute(&self.dst)
            .await?
            .rows_affected() as usize;
        }
        println!("erased users: {n}");
        Ok(())
    }

    /// The import writes the events itself, and before the media that they name. So let the server
    /// go through all of them once it runs: until then no imported file can be deleted.
    async fn look_for_media_again(&self) -> anyhow::Result<()> {
        sqlx::query(
            "UPDATE background_jobs SET phase = 'queued', requested_ts = $1, cursor_pos = $2,
                    item_count = 0, elapsed_ms = 0, repaired = 0
              WHERE job_name = 'event_media'",
        )
        .bind(self.now)
        .bind(i64::MIN)
        .execute(&self.dst)
        .await?;
        Ok(())
    }

    /// All that was uploaded, whoever did it: the pictures that somebody put in a room stay there
    /// when the account is deactivated. Not the pictures of link previews, which are fetched anew.
    async fn media(&self, src: Option<&Path>) -> anyhow::Result<()> {
        let rows = sqlx::query(
            "SELECT media_id, media_type, media_length, created_ts, upload_name, user_id, quarantined_by, sha256,
                    COALESCE((to_jsonb(m)->>'safe_from_quarantine')::boolean, false) AS protected,
                    (to_jsonb(m)->>'last_access_ts')::bigint AS last_access_ts
               FROM local_media_repository m WHERE to_jsonb(m)->>'url_cache' IS NULL",
        )
        .fetch_all(&self.src).await?;
        let (mut n, mut linked, mut missing) = (0usize, 0usize, 0usize);
        let dst_dir = self.media_dir.join(safe_component(&self.server_name));
        if src.is_some() {
            std::fs::create_dir_all(&dst_dir)?;
        }
        for r in &rows {
            let media_id: String = r.get("media_id");
            let size = r.get::<Option<i32>, _>("media_length").map(i64::from);
            // A NULL length reserves the ID. Keep its original age for the upload deadline.
            let created_ts = r
                .get::<Option<i64>, _>("created_ts")
                .unwrap_or(if size.is_some() { self.now } else { 0 });
            let uploaded_ts = size.map(|_| created_ts);
            // A rehearsal rerun can repair reservations an older importer stamped as uploaded.
            // An upload completed since that import has a size (including zero).
            n += sqlx::query(
                "INSERT INTO media (server_name, media_id, user_id, content_type, size, upload_name, sha256, created_ts, uploaded_ts, quarantined, quarantine_actor, protected_media, last_access_ts)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10 IS NOT NULL, $10, $11, $12)
                 ON CONFLICT (server_name, media_id) DO UPDATE SET uploaded_ts = NULL, created_ts = EXCLUDED.created_ts
                 WHERE EXCLUDED.size IS NULL AND media.size IS NULL AND media.user_id = EXCLUDED.user_id
                   AND media.uploaded_ts = media.created_ts",
            )
            .bind(&self.server_name).bind(&media_id).bind(r.get::<Option<String>, _>("user_id")).bind(r.get::<Option<String>, _>("media_type"))
            .bind(size).bind(r.get::<Option<String>, _>("upload_name")).bind(r.get::<Option<String>, _>("sha256"))
            .bind(created_ts).bind(uploaded_ts).bind(r.get::<Option<String>, _>("quarantined_by"))
            .bind(r.get::<bool, _>("protected")).bind(r.get::<Option<i64>, _>("last_access_ts"))
            .execute(&self.dst).await?.rows_affected() as usize;
            if let Some(src) = src
                && uploaded_ts.is_some()
                && media_id.len() > 4
            {
                let from = src
                    .join("local_content")
                    .join(&media_id[..2])
                    .join(&media_id[2..4])
                    .join(&media_id[4..]);
                let to = dst_dir.join(safe_component(&media_id));
                if to.exists() {
                    linked += 1;
                } else if from.exists() {
                    if std::fs::hard_link(&from, &to).is_err() {
                        std::fs::copy(&from, &to)
                            .with_context(|| format!("copying {}", from.display()))?;
                    }
                    linked += 1;
                } else {
                    missing += 1;
                }
            }
        }
        println!("media: {n} rows, {linked} files linked, {missing} files missing");
        Ok(())
    }

    /// Uploads that Synapse gave only to who has an access token need one here too: from the first
    /// of them on, or from the time that this server had already, if that is earlier.
    async fn freeze_of_unauthenticated_media(&self, configured: Option<i64>) -> anyhow::Result<()> {
        let first: Option<i64> = sqlx::query_scalar(
            "SELECT min(created_ts) FROM local_media_repository m
              WHERE (to_jsonb(m)->>'authenticated')::boolean AND to_jsonb(m)->>'url_cache' IS NULL",
        )
        .fetch_one(&self.src)
        .await?;
        let Some(first) = first else {
            return Ok(());
        };
        let store = PostgresStore::from_pool(self.dst.clone());
        let since = store.freeze_legacy_media_since(first).await?;
        let text = crate::config::utc_text;
        println!(
            "media since {} needs an access token (on Synapse: media since {})",
            text(since),
            text(first)
        );
        if let Some(configured) = configured.filter(|time| *time != since) {
            println!(
                "but [media] legacy_frozen_since in the configuration counts before that: {}",
                text(configured)
            );
        }
        Ok(())
    }

    /// Files of other servers are fetched anew when somebody asks for them, except those that an
    /// administrator put in quarantine: the record keeps them out.
    async fn quarantined_elsewhere(&self) -> anyhow::Result<()> {
        let rows: Vec<(String, String, String, Option<i64>, Option<String>)> = sqlx::query_as(
            "SELECT media_origin, media_id, quarantined_by, created_ts, sha256 FROM remote_media_cache
              WHERE quarantined_by IS NOT NULL",
        )
        .fetch_all(&self.src)
        .await?;
        let mut n = 0u64;
        for (server, media_id, actor, created, sha256) in &rows {
            n += sqlx::query(
                "INSERT INTO media (server_name, media_id, created_ts, uploaded_ts, quarantined, quarantine_actor, sha256)
                 VALUES ($1, $2, $3, $3, TRUE, $4, $5) ON CONFLICT DO NOTHING",
            )
            .bind(server)
            .bind(media_id)
            .bind(created.unwrap_or(self.now))
            .bind(actor)
            .bind(sha256)
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        println!("quarantined media of other servers: {n}");
        Ok(())
    }

    /// Synapse's cache of other servers' signing keys. Every event in the database was
    /// verified with one of them, and many can no longer be fetched: servers replace their
    /// keys, and servers disappear. Without the cache a migrated server depends on notaries
    /// whenever it has to verify an old event again (when it hands a room's state to a
    /// joining server's question, or looks at history it did not hold), and has nothing to
    /// offer as a notary itself.
    ///
    /// `server_keys_json` holds the signed key documents as they were fetched, one row for
    /// every key a document lists. The newest document for a key says what the key is, until
    /// when the document vouches for it and, for a key the server had replaced by then, when
    /// it was retired. A key the destination already holds is not touched.
    async fn server_keys(&self) -> anyhow::Result<()> {
        let table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('server_keys_json')::text")
                .fetch_one(&self.src)
                .await?;
        if table.is_none() {
            println!("server keys: the source has no server_keys_json table, nothing copied");
            return Ok(());
        }
        let rows = sqlx::query(
            "SELECT DISTINCT ON (server_name, key_id)
                    server_name, key_id, from_server, ts_added_ms, ts_valid_until_ms, key_json
               FROM server_keys_json
              WHERE server_name <> $1
              ORDER BY server_name, key_id, ts_added_ms DESC",
        )
        .bind(&self.server_name)
        .fetch_all(&self.src)
        .await?;
        let (mut added, mut held, mut unusable) = (0usize, 0usize, 0usize);
        let mut tx = self.dst.begin().await?;
        for row in &rows {
            let server: String = row.get("server_name");
            let key_id: String = row.get("key_id");
            let json = String::from_utf8_lossy(&row.get::<Vec<u8>, _>("key_json")).into_owned();
            let Some((key, expired_ts)) = key_in_document(&json, &server, &key_id) else {
                unusable += 1;
                continue;
            };
            let done = sqlx::query(
                "INSERT INTO remote_server_keys
                     (server_name, key_id, verify_key_b64, valid_until_ts, expired_ts, fetched_ts, fetched_from, key_json)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT (server_name, key_id) DO NOTHING",
            )
            .bind(&server)
            .bind(&key_id)
            .bind(&key)
            .bind(row.get::<i64, _>("ts_valid_until_ms"))
            .bind(expired_ts)
            .bind(row.get::<i64, _>("ts_added_ms"))
            .bind(row.get::<String, _>("from_server"))
            .bind(&json)
            .execute(&mut *tx)
            .await?;
            if done.rows_affected() == 0 {
                held += 1;
            } else {
                added += 1;
            }
        }
        tx.commit().await?;
        println!(
            "server keys: {added} added, {held} already held, {unusable} unusable (of {})",
            rows.len()
        );
        Ok(())
    }

    async fn signing_key(&self, path: &Path) -> anyhow::Result<()> {
        let keys = signing_keys_in(path)?;
        for (key_id, seed) in &keys {
            // Since when Synapse has it the file does not say: an event of any time can be from it.
            sqlx::query("INSERT INTO server_signing_keys (key_id, seed_b64, created_ts) VALUES ($1, $2, 0) ON CONFLICT (key_id) DO UPDATE SET seed_b64 = EXCLUDED.seed_b64")
                .bind(key_id).bind(seed).execute(&self.dst).await?;
        }
        let signs = &keys[0].0;
        // Synapse signs with the first one. The others are earlier ones, and so is the one that a
        // server made which was started before the import.
        sqlx::query("UPDATE server_signing_keys SET expired_ts = CASE WHEN key_id <> $1 THEN COALESCE(expired_ts, $2) END")
            .bind(signs).bind(self.now).execute(&self.dst).await?;
        println!("signing keys: {}, of which {signs} signs", keys.len());
        Ok(())
    }

    /// The application services had the events that come along from Synapse: they go on after
    /// those.
    async fn appservice_positions(&self, appservices: &[Registration]) -> anyhow::Result<()> {
        let ids: Vec<&str> = appservices.iter().map(|a| a.id.as_str()).collect();
        let n = sqlx::query(
            "INSERT INTO appservice_positions (appservice_id, stream_ordering)
             SELECT id, (SELECT GREATEST(max(stream_ordering), 0) FROM events) FROM UNNEST($1::text[]) AS id
             ON CONFLICT (appservice_id) DO UPDATE SET stream_ordering = EXCLUDED.stream_ordering",
        )
        .bind(&ids)
        .execute(&self.dst)
        .await?
        .rows_affected();
        println!("positions of application services: {n}");
        Ok(())
    }

    /// The numbers of `ours` begin after the last one that Synapse gave out from `theirs`.
    async fn go_on_after(&self, ours: &str, theirs: &'static str) -> anyhow::Result<()> {
        let last = last_number(&self.src, theirs).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT setval('{ours}', GREATEST(last_value, $1)) FROM {ours}"
        )))
        .bind(last)
        .execute(&self.dst)
        .await?;
        Ok(())
    }

    async fn sequences(&self) -> anyhow::Result<()> {
        let row = sqlx::query("SELECT COALESCE(max(stream_ordering), 0), COALESCE(min(stream_ordering), 0) FROM events").fetch_one(&self.dst).await?;
        let (max, min): (i64, i64) = (row.get(0), row.get(1));
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER SEQUENCE events_stream_seq RESTART WITH {}",
            max.max(0) + 1
        )))
        .execute(&self.dst)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER SEQUENCE events_backfill_seq RESTART WITH {}",
            min.min(0) - 1
        )))
        .execute(&self.dst)
        .await?;
        println!(
            "sequences: live events continue at {}, backfill at {}",
            max + 1,
            min - 1
        );
        Ok(())
    }
}

fn safe_component(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

#[allow(dead_code)]
fn _room_id_check(s: &str) -> Option<OwnedRoomId> {
    OwnedRoomId::try_from(s).ok()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use asaroton_store::{KeyStore as _, MediaStore as _, PostgresStore};
    use sqlx::postgres::PgPoolOptions;

    use super::{Importer, check_version, key_in_document, to_jsonb};

    #[sqlx::test(migrations = false)]
    async fn only_a_database_with_all_that_is_read_is_imported(
        pool: sqlx::PgPool,
    ) -> anyhow::Result<()> {
        assert!(check_version(&pool).await.is_err());
        sqlx::raw_sql("CREATE TABLE local_media_repository (media_id text)")
            .execute(&pool)
            .await?;
        let refused = check_version(&pool).await.unwrap_err().to_string();
        assert!(refused.contains("Synapse 1.128 or newer"), "{refused}");
        sqlx::raw_sql("ALTER TABLE local_media_repository ADD COLUMN sha256 text")
            .execute(&pool)
            .await?;
        check_version(&pool).await
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn the_earlier_freeze_of_unauthenticated_media_counts(
        pool: sqlx::PgPool,
    ) -> anyhow::Result<()> {
        sqlx::raw_sql(
            "CREATE SCHEMA synapse;
             CREATE TABLE synapse.local_media_repository
                 (created_ts bigint, authenticated boolean, url_cache text);
             INSERT INTO synapse.local_media_repository VALUES
                 (1000, false, NULL), (2000, true, 'https://example.org/'), (3000, true, NULL), (4000, true, NULL);",
        )
        .execute(&pool)
        .await?;
        let src = (*pool.connect_options()).clone();
        let importer = Importer {
            src: PgPoolOptions::new()
                .max_connections(1)
                .connect_with(src.options([("search_path", "synapse")]))
                .await?,
            dst: pool.clone(),
            server_name: "test".into(),
            media_dir: std::path::PathBuf::new(),
            now: 0,
            active_users: Vec::new(),
            rooms: Vec::new(),
            unknown_rooms: Vec::new(),
            rules: HashMap::new(),
        };
        // The server was started before the import.
        let store = PostgresStore::from_pool(pool);
        assert_eq!(store.legacy_media_frozen_since(9000).await?, 9000);
        importer.freeze_of_unauthenticated_media(None).await?;
        assert_eq!(store.legacy_media_frozen_since(9000).await?, 3000);
        assert_eq!(store.freeze_legacy_media_since(500).await?, 500);
        importer.freeze_of_unauthenticated_media(Some(600)).await?;
        assert_eq!(store.legacy_media_frozen_since(9000).await?, 500);
        importer.src.close().await;
        Ok(())
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn the_first_key_in_the_file_signs(pool: sqlx::PgPool) -> anyhow::Result<()> {
        let mut importer = Importer {
            src: pool.clone(),
            dst: pool.clone(),
            server_name: "test".into(),
            media_dir: std::path::PathBuf::new(),
            now: 1000,
            active_users: Vec::new(),
            rooms: Vec::new(),
            unknown_rooms: Vec::new(),
            rules: HashMap::new(),
        };
        let store = PostgresStore::from_pool(pool);
        let made_here: ruma::OwnedServerSigningKeyId = "ed25519:made_here".try_into()?;
        store
            .try_initialize_local_signing_key(&made_here, "seed", 500)
            .await?;
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("signing.key");
        std::fs::write(&file, "ed25519 b_new seed1\ned25519 a_old seed2\n")?;
        // The same copy once more changes nothing.
        for now in [1000, 2000] {
            importer.now = now;
            importer.signing_key(&file).await?;
            let keys = store.local_signing_keys().await?;
            let keys: Vec<_> = keys
                .iter()
                .map(|k| (k.key_id.as_str(), k.created_ts, k.expired_ts))
                .collect();
            assert_eq!(
                keys,
                [
                    ("ed25519:a_old", 0, Some(1000)),
                    ("ed25519:b_new", 0, None),
                    ("ed25519:made_here", 500, Some(1000)),
                ]
            );
        }
        Ok(())
    }

    #[test]
    fn a_nul_is_left_out_of_json() {
        assert_eq!(
            to_jsonb(r#"{"a\u0000b": ["x\u0000y", {"c": "\\u0000", "d": "\u0000"}], "n": 1.50}"#),
            serde_json::json!({ "ab": ["xy", { "c": "\\u0000", "d": "" }], "n": 1.5 })
        );
    }

    #[test]
    fn reads_a_key_out_of_a_key_document() {
        let key = "Noi6WqcDj0QmPxCNQqgezwTlBKrfqehY1u2FyWP9uYw";
        let doc = serde_json::json!({
            "server_name": "example.org",
            "valid_until_ts": 1_700_000_000_000_i64,
            "verify_keys": { "ed25519:now": { "key": key } },
            "old_verify_keys": { "ed25519:then": { "key": format!("{key}="), "expired_ts": 1_600_000_000_000_i64 } },
            "signatures": {},
        })
        .to_string();
        assert_eq!(
            key_in_document(&doc, "example.org", "ed25519:now"),
            Some((key.to_owned(), None))
        );
        // A replaced key comes with the time it was retired; padding is dropped.
        assert_eq!(
            key_in_document(&doc, "example.org", "ed25519:then"),
            Some((key.to_owned(), Some(1_600_000_000_000)))
        );
        // Not listed, another server's document, not an ed25519 key, not a key at all.
        assert_eq!(key_in_document(&doc, "example.org", "ed25519:other"), None);
        assert_eq!(key_in_document(&doc, "elsewhere.org", "ed25519:now"), None);
        assert_eq!(key_in_document(&doc, "example.org", "rsa:now"), None);
        let short = doc.replace(key, "c2hvcnQ");
        assert_eq!(key_in_document(&short, "example.org", "ed25519:now"), None);
        assert_eq!(
            key_in_document("not json", "example.org", "ed25519:now"),
            None
        );
    }
}
