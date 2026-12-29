use sqlx::{Executor, MySqlConnection, MySqlPool, migrate::Migrator};

use crate::{Error, Result};

/// Embedded MySQL migration versions, SQL and checksums.
/// Apply these with [`super::MySqlStore::connect`], which recovers partially committed DDL.
pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations-mysql");

// MySQL commits DDL independently of the migration journal. A pre-existing
// table belongs to a retried migration only if its version was already recorded.
const TABLE_VERSIONS: &[(&str, i64)] = &[
    ("asaroton_signing_lock", 1),
    ("server_signing_keys", 1),
    ("remote_server_keys", 1),
    ("sync_stream_positions", 2),
    ("account_data", 2),
    ("push_rules", 2),
    ("filters", 2),
    ("filter_locks", 2),
    ("one_time_key_scopes", 3),
    ("one_time_keys", 3),
    ("fallback_keys", 3),
    ("users", 4),
    ("devices", 5),
    ("access_tokens", 5),
    ("refresh_tokens", 5),
    ("rooms", 6),
    ("room_aliases", 6),
    ("state_groups", 7),
    ("events", 7),
    ("event_edges", 7),
    ("event_auth", 7),
    ("missing_events", 7),
    ("forward_extremities", 7),
    ("state_groups_state", 8),
    ("current_state_events", 8),
    ("room_memberships", 8),
    ("federation_destinations", 9),
    ("federation_outbox", 9),
    ("federation_received_transactions", 9),
    ("federation_server_discovery", 9),
    ("invite_state", 9),
    ("receipts", 10),
    ("event_backfill_position", 11),
    ("event_txn_ids", 12),
    ("sticky_events", 13),
    ("soft_failed_sticky", 13),
    ("event_relations", 14),
    ("events_awaiting_auth", 15),
    ("appservice_positions", 15),
    ("event_search", 16),
    ("event_search_terms", 16),
    ("registration_invitations", 17),
    ("registration_terms_acceptances", 17),
    ("user_threepids", 17),
    ("threepid_sessions", 17),
    ("registration_email_signups", 17),
    ("profile_updates", 18),
    ("erased_users", 18),
    ("to_device_messages", 18),
    ("device_keys", 19),
    ("cross_signing_keys", 19),
    ("key_signatures", 19),
    ("device_list_changes", 20),
    ("device_list_reservations", 20),
    ("federation_received_to_device", 21),
    ("dehydrated_devices", 22),
    ("pushers", 22),
    ("delayed_events", 23),
    ("event_delay_ids", 23),
    ("thread_subscriptions", 24),
    ("openid_tokens", 25),
    ("rtc_participants", 25),
    ("rtc_delegated_leaves", 25),
    ("key_backup_users", 26),
    ("key_backup_versions", 26),
    ("key_backup_keys", 26),
    ("email_address_locks", 28),
    ("account_email_proofs", 28),
    ("lithostroton_store", 29),
    ("external_oidc_identities", 30),
    ("media", 31),
    ("media_thumbnails", 31),
    ("moderation_reports", 32),
    ("admin_experimental_flags", 37),
    ("moderation_cursor", 32),
    ("media_quarantine_changes", 32),
    ("server_settings", 31),
    ("admin_room_blocks", 33),
    ("admin_room_tasks", 33),
    ("federation_delivered_rooms", 34),
    ("admin_account_rates", 36),
    ("admin_registration_tokens", 35),
    ("admin_registration_claims", 35),
    ("admin_account_validity", 38),
    ("support_requests", 40),
    ("support_reads", 40),
    ("background_control", 42),
    ("background_jobs", 42),
    ("admin_shadow_bans", 39),
    ("admin_account_types", 41),
    ("account_renewals", 44),
    ("event_resign_plan", 45),
    ("waiting_redactions", 47),
    ("event_media", 52),
    ("unfinished_departures", 56),
    ("gone_rooms", 57),
    ("appservice_leaves", 59),
    ("deleted_rooms", 62),
    ("unfinished_profiles", 67),
    ("held_bans", 69),
];

pub(super) const CREATE_HISTORY: &str = "CREATE TABLE IF NOT EXISTS asaroton_mysql_migrations (
        version BIGINT PRIMARY KEY, checksum BINARY(48) NOT NULL,
        description VARCHAR(255) NOT NULL, success BOOLEAN NOT NULL
     ) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4";

pub(super) fn supported_server(version: &str, distribution: &str) -> bool {
    let numeric = |value: &str| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit());
    let (release, suffix) = version.split_once('-').unwrap_or((version, ""));
    if !release.strip_prefix("8.4.").is_some_and(numeric) {
        return false;
    }
    // Ubuntu's signed mysql-8.4 packages identify the distribution, not the
    // upstream edition, in @@version_comment. Require its package revision too.
    if distribution == "(Ubuntu)" {
        return suffix
            .split_once("ubuntu")
            .is_some_and(|(revision, package)| {
                numeric(revision) && package.split('.').all(numeric)
            });
    }
    matches!(suffix, "" | "commercial")
        && (distribution.starts_with("MySQL Community Server")
            || distribution.starts_with("MySQL Enterprise Server"))
}

pub(super) async fn run(pool: &MySqlPool) -> Result<()> {
    let mut conn = pool.acquire().await?;
    // A named lock belongs to this physical connection, even across DDL commits.
    // Close it on cancellation or error so it cannot return to the pool still locked.
    conn.close_on_drop();
    let (version, distribution, engine): (String, String, String) =
        sqlx::query_as("SELECT VERSION(), @@version_comment, @@default_storage_engine")
            .fetch_one(&mut *conn)
            .await?;
    if !supported_server(&version, &distribution) || !engine.eq_ignore_ascii_case("InnoDB") {
        return Err(Error::Refused(format!(
            "requires Oracle MySQL 8.4.x with InnoDB, found {version} ({distribution}), default engine {engine}"
        )));
    }
    // Another process may be applying them, which takes a while on a slow or busy disk.
    let locked: Option<i64> = sqlx::query_scalar(
        "SELECT GET_LOCK(SHA2(CONCAT('asaroton:migrations:',
         IF(@@lower_case_table_names = 0, DATABASE(), LOWER(DATABASE()))), 256), 300)",
    )
    .fetch_one(&mut *conn)
    .await?;
    if locked != Some(1) {
        return Err(Error::Interrupted(
            "could not acquire the MySQL migration lock".into(),
        ));
    }
    run_locked(&mut conn).await?;
    let marks = sqlx::query_scalar("SELECT COUNT(*) FROM server_settings WHERE name=?")
        .bind(crate::UNFINISHED_CONVERSION)
        .fetch_one(&mut *conn)
        .await?;
    conn.close().await?;
    crate::check_conversion_finished(marks)
}

async fn run_locked(conn: &mut MySqlConnection) -> Result<()> {
    let existing: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT IF(@@lower_case_table_names=0, TABLE_NAME, LOWER(TABLE_NAME)), ENGINE
         FROM information_schema.TABLES
         WHERE IF(@@lower_case_table_names=0, BINARY TABLE_SCHEMA = BINARY DATABASE(),
                                               LOWER(TABLE_SCHEMA) = LOWER(DATABASE()))",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (name, engine) in &existing {
        let owned = name == "asaroton_mysql_migrations"
            || TABLE_VERSIONS.iter().any(|(table, _)| *table == name);
        if owned && engine.as_deref() != Some("InnoDB") {
            return Err(Error::Refused(format!(
                "MySQL table {name} requires InnoDB"
            )));
        }
    }
    sqlx::query(CREATE_HISTORY).execute(&mut *conn).await?;

    let history: Vec<(i64, Vec<u8>, bool)> = sqlx::query_as(
        "SELECT version, checksum, success FROM asaroton_mysql_migrations ORDER BY version",
    )
    .fetch_all(&mut *conn)
    .await?;
    // The existing history must be an unmodified prefix. Only its last row may
    // be pending after a process died in the middle of an implicit DDL commit.
    for (index, (version, checksum, success)) in history.iter().enumerate() {
        let migration = MIGRATOR.migrations.get(index);
        if !migration.is_some_and(|m| m.version == *version && m.checksum.as_ref() == checksum)
            || (!success && index + 1 != history.len())
        {
            return Err(Error::Refused(format!(
                "unexpected MySQL migration history at version {version}"
            )));
        }
    }
    for &(table, version) in TABLE_VERSIONS {
        if existing.iter().any(|(name, _)| name == table)
            && !history.iter().any(|(recorded, _, _)| *recorded == version)
        {
            return Err(Error::Refused(format!(
                "MySQL table {table} has no migration history for version {version}"
            )));
        }
    }
    for (index, migration) in MIGRATOR.iter().enumerate() {
        match history.get(index) {
            Some((_, _, true)) => continue,
            Some((_, _, false)) => (),
            None => {
                sqlx::query("INSERT INTO asaroton_mysql_migrations (version, checksum, description, success) VALUES (?, ?, ?, FALSE)")
                    .bind(migration.version).bind(migration.checksum.as_ref())
                    .bind(migration.description.as_ref()).execute(&mut *conn).await?;
            }
        }
        // MySQL includes the statement separator in a trigger body when it is
        // sent in a multi-statement batch. The resulting mysqldump cannot be
        // restored. Send each marked trigger as its own statement, while
        // retaining the original SQL file as the journal checksum source.
        let mut statements = migration.sql.as_str().split("\n-- standalone trigger\n");
        if let Some(batch) = statements.next() {
            conn.execute(batch).await?;
        }
        for trigger in statements {
            conn.execute(trigger.trim().trim_end_matches(';')).await?;
        }
        if migration.version == 14 {
            // Derive relations from the original stored Matrix events. Keep the migration
            // pending until the resumable backfill has covered the existing timeline.
            super::relations::backfill(conn).await?;
        } else if migration.version == 16 {
            super::search_index::backfill(conn).await?;
        }
        sqlx::query("UPDATE asaroton_mysql_migrations SET success=TRUE WHERE version=?")
            .bind(migration.version)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}
