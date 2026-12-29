use ruma::{UserId, user_id};
use sqlx::{Connection, Executor, MySqlConnection, MySqlPool};

use crate::mysql::{MIGRATOR, MySqlStore, migrations::CREATE_HISTORY, tests::read_only_store};
use crate::{ExternalIdentityStore, NewUser, Result};

const ISSUER: &str = "https://id.example.test/";
const SHARED: &str = "shared subject";

fn alice() -> &'static UserId {
    user_id!("@alice:test")
}

fn bob() -> &'static UserId {
    user_id!("@bob:test")
}

fn retired() -> &'static UserId {
    user_id!("@retired:test")
}

fn long_issuer(suffix: &str) -> String {
    format!("{ISSUER}{}{suffix}", "a".repeat(3400))
}

fn long_subject(suffix: &str) -> String {
    format!("{}{suffix}", "s".repeat(3400))
}

async fn accounts(db: &MySqlStore) -> Result<()> {
    for (user, name) in [
        (alice(), Some("Alice 🌙")),
        (bob(), None),
        (retired(), None),
    ] {
        db.create_user(NewUser {
            user_id: user.to_owned(),
            password_hash: None,
            display_name: name.map(str::to_owned),
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await?;
    }
    Ok(())
}

// Model a process stopping after the v30 table DDL committed. The v30
// trigger and all later migrations must still be absent when the store opens.
async fn interrupted_trigger_upgrade(conn: &mut MySqlConnection) -> Result<()> {
    conn.execute(CREATE_HISTORY).await?;
    for migration in MIGRATOR.iter().take_while(|m| m.version <= 30) {
        let complete = migration.version < 30;
        sqlx::query(
            "INSERT INTO asaroton_mysql_migrations (version,checksum,description,success)
             VALUES (?,?,?,?)",
        )
        .bind(migration.version)
        .bind(migration.checksum.as_ref())
        .bind(migration.description.as_ref())
        .bind(complete)
        .execute(&mut *conn)
        .await?;
        let mut statements = migration.sql.as_str().split("\n-- standalone trigger\n");
        conn.execute(statements.next().unwrap()).await?;
        if complete {
            for trigger in statements {
                conn.execute(trigger.trim().trim_end_matches(';')).await?;
            }
        }
    }
    let (tables, triggers): (i64, i64) = sqlx::query_as(
        "SELECT
           (SELECT COUNT(*) FROM information_schema.tables
            WHERE table_schema=DATABASE() AND table_name='external_oidc_identities'),
           (SELECT COUNT(*) FROM information_schema.triggers
            WHERE trigger_schema=DATABASE() AND trigger_name='external_oidc_deactivation')",
    )
    .fetch_one(conn)
    .await?;
    assert_eq!(
        (tables, triggers),
        (1, 0),
        "v30 must stop after creating the table"
    );
    Ok(())
}

async fn competing(db: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    let (a, b) = tokio::try_join!(
        db.link_external_identity(alice(), ISSUER, SHARED, 0),
        peer.link_external_identity(bob(), ISSUER, SHARED, 0)
    )?;
    assert_ne!(a, b);
    let (owner, other) = if a {
        (alice(), bob())
    } else {
        (bob(), alice())
    };
    assert!(db.link_external_identity(owner, ISSUER, SHARED, 0).await?);
    assert!(
        !db.unlink_external_identity(other, ISSUER, SHARED, 0)
            .await?
    );
    assert!(
        peer.unlink_external_identity(owner, ISSUER, SHARED, 0)
            .await?
    );
    assert!(db.link_external_identity(bob(), ISSUER, SHARED, 0).await?);
    assert_eq!(
        peer.lookup_external_identity(ISSUER, SHARED).await?,
        Some((bob().to_owned(), None, 0))
    );
    Ok(())
}

async fn lifecycle(db: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    assert!(
        !db.link_external_identity(user_id!("@missing:test"), ISSUER, "missing", 0)
            .await?
    );
    assert!(
        db.link_external_identity(retired(), ISSUER, "old", 0)
            .await?
    );
    db.set_password_hash(retired(), Some("fixture-new-hash"))
        .await?;
    assert!(
        !peer
            .unlink_external_identity(retired(), ISSUER, "old", 0)
            .await?
    );
    assert!(
        !peer
            .link_external_identity(retired(), ISSUER, "stale", 0)
            .await?
    );
    db.set_locked(retired(), true).await?;
    assert_eq!(peer.lookup_external_identity(ISSUER, "old").await?, None);
    assert_eq!(peer.linked_external_identities(retired()).await?, []);
    assert_eq!(
        peer.external_identities_for(retired(), false).await?,
        [(ISSUER.to_owned(), "old".to_owned())]
    );
    assert_eq!(
        peer.external_identity_owner(ISSUER, "old", false).await?,
        Some((retired().to_owned(), None, 1))
    );
    assert!(
        !peer
            .unlink_external_identity(retired(), ISSUER, "old", 1)
            .await?
    );
    assert!(
        !peer
            .link_external_identity(alice(), ISSUER, "old", 0)
            .await?
    );
    db.set_locked(retired(), false).await?;
    assert_eq!(
        peer.lookup_external_identity(ISSUER, "old").await?,
        Some((retired().to_owned(), None, 1))
    );

    // Both changes are legal in either order. Deactivation always frees the
    // old tuple and any link that was committed before it.
    tokio::try_join!(
        db.deactivate_account(retired(), false, &[]),
        peer.link_external_identity(retired(), ISSUER, "during-deactivation", 1)
    )?;
    db.set_deactivated(retired(), false).await?;
    assert_eq!(peer.linked_external_identities(retired()).await?, []);
    assert!(db.link_external_identity(alice(), ISSUER, "old", 0).await?);

    // Ownership follows the account update in the same transaction, including
    // when an administrative database writer rolls the transition back.
    let mut tx = db.pool.begin().await?;
    sqlx::query("UPDATE users SET is_deactivated=TRUE WHERE user_id=?")
        .bind(bob().as_str().as_bytes())
        .execute(&mut *tx)
        .await?;
    let remaining: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM external_oidc_identities WHERE issuer=? AND subject=?",
    )
    .bind(ISSUER.as_bytes())
    .bind(SHARED.as_bytes())
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(remaining, 0);
    tx.rollback().await?;
    assert_eq!(
        peer.lookup_external_identity(ISSUER, SHARED).await?,
        Some((bob().to_owned(), None, 0))
    );
    Ok(())
}

async fn seed_exact(db: &MySqlStore) -> Result<()> {
    for (issuer, subject) in [
        ("a", "bc"),
        ("ab", "c"),
        ("issuer", "name "),
        ("issuer", "name"),
    ] {
        assert!(
            db.link_external_identity(alice(), issuer, subject, 0)
                .await?
        );
    }
    for (issuer, subject) in [("a", "Z"), ("A", "z"), ("A", "Z")] {
        assert!(
            db.link_external_identity(alice(), &long_issuer(issuer), &long_subject(subject), 0)
                .await?
        );
    }
    Ok(())
}

async fn verify(db: &MySqlStore) -> Result<()> {
    let mut expected = vec![
        (ISSUER.into(), "old".into()),
        ("a".into(), "bc".into()),
        ("ab".into(), "c".into()),
        ("issuer".into(), "name ".into()),
        ("issuer".into(), "name".into()),
        (long_issuer("a"), long_subject("Z")),
        (long_issuer("A"), long_subject("z")),
        (long_issuer("A"), long_subject("Z")),
    ];
    expected.sort();
    assert_eq!(db.linked_external_identities(alice()).await?, expected);
    for (issuer, subject) in expected {
        assert_eq!(
            db.lookup_external_identity(&issuer, &subject).await?,
            Some((alice().to_owned(), Some("Alice 🌙".into()), 0))
        );
    }
    assert_eq!(
        db.linked_external_identities(bob()).await?,
        [(ISSUER.into(), SHARED.into())]
    );
    assert_eq!(
        db.lookup_external_identity(ISSUER, SHARED).await?,
        Some((bob().to_owned(), None, 0))
    );
    assert_eq!(db.linked_external_identities(retired()).await?, []);
    assert_eq!(
        db.lookup_external_identity(&long_issuer("a"), &long_subject("z"))
            .await?,
        None
    );
    assert_eq!(
        db.lookup_external_identity(ISSUER, "during-deactivation")
            .await?,
        None
    );
    let (users, links, owners, triggers): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM users), COUNT(*), COUNT(DISTINCT user_pk),
         (SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema=DATABASE()
          AND trigger_name='external_oidc_deactivation' AND action_timing='AFTER'
          AND event_manipulation='UPDATE' AND event_object_table='users')
         FROM external_oidc_identities",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!((users, links, owners, triggers), (3, 9, 2, 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 database"]
async fn external_identities_survive_reopen() -> Result<()> {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await?;
    let (name, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await?;
    match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_EXTERNAL_IDENTITIES").as_deref() {
        Ok("1") => assert_eq!(name, "asaroton_external_identities_restored_test"),
        Err(std::env::VarError::NotPresent) => {
            assert_eq!(
                (name.as_str(), tables),
                ("asaroton_external_identities_test", 0)
            );
            interrupted_trigger_upgrade(&mut conn).await?;
            let db = MySqlStore::with_pool(MySqlPool::connect(&url).await?);
            accounts(&db).await?;
            db.close().await;
            let (db, peer) =
                tokio::try_join!(MySqlStore::connect(&url, 2), MySqlStore::connect(&url, 2))?;
            competing(&db, &peer).await?;
            lifecycle(&db, &peer).await?;
            seed_exact(&db).await?;
            db.close().await;
            peer.close().await;
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_EXTERNAL_IDENTITIES"),
    }
    conn.close().await?;
    let reader = read_only_store(&url).await;
    verify(&reader).await?;
    reader.close().await;
    Ok(())
}
