use ruma::{UserId, user_id};
use sqlx::{Connection, MySqlConnection};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{Error, NewUser, RegistrationEmail};

const INVITE: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const RACE: &str = "abababababababababababababababababababababababababababababababab";
const SPARE: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const FUTURE: i64 = 2_000_000_000_000;
const TERMS: (&str, &str) = ("rev A ", "https://terms.example/政策");

fn account(id: &UserId) -> NewUser {
    NewUser {
        user_id: id.to_owned(),
        password_hash: Some("initial".into()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}
fn mailbox(suffix: &str) -> String {
    format!("{}{}", "雪".repeat(1450), suffix)
}
fn proof() -> RegistrationEmail<'static> {
    RegistrationEmail::ClassicSession {
        sid: "SID ",
        client_secret: "proof secret",
    }
}
async fn register(
    store: &MySqlStore,
    email: RegistrationEmail<'_>,
) -> crate::Result<Option<crate::User>> {
    store
        .create_user_with_registration_evidence(
            account(user_id!("@alice:example.org")),
            Some(INVITE),
            Some(TERMS),
            Some(email),
        )
        .await
}

async fn check_deadlines(store: &MySqlStore) {
    // Cross each deadline after checking its locked row, inside the account
    // transaction. Its eventual rollback also restores the fixture's deadline.
    for (trigger, proof_expired) in [
        (
            "CREATE TRIGGER expire_during_binding AFTER INSERT ON user_threepids FOR EACH ROW UPDATE threepid_sessions SET expires_ts=0",
            true,
        ),
        (
            "CREATE TRIGGER expire_during_binding AFTER INSERT ON user_threepids FOR EACH ROW UPDATE registration_invitations SET expires_ts=0",
            false,
        ),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(trigger))
            .execute(&store.pool)
            .await
            .unwrap();
        let result = register(store, proof()).await;
        if proof_expired {
            assert!(matches!(result, Err(Error::InvalidRegistrationEmailProof)));
        } else {
            assert!(result.unwrap().is_none());
        }
        sqlx::raw_sql("DROP TRIGGER expire_during_binding")
            .execute(&store.pool)
            .await
            .unwrap();
        assert!(store.registration_invitation_valid(INVITE).await.unwrap());
        assert!(
            !store
                .user_exists(user_id!("@alice:example.org"))
                .await
                .unwrap()
        );
    }
}

async fn write(store: &MySqlStore, peer: &MySqlStore) {
    for lifetime in [-1, 0, i64::MAX] {
        assert!(matches!(
            store.issue_registration_invitation(INVITE, lifetime).await,
            Err(Error::Refused(_))
        ));
    }
    assert!(
        store
            .issue_registration_invitation(&INVITE.to_uppercase(), 1000)
            .await
            .is_err()
    );
    // The DDL also enforces exact lowercase hex when a caller uses raw SQL.
    assert!(
        sqlx::query("INSERT INTO registration_invitations (digest,expires_ts) VALUES (?,100)")
            .bind(INVITE.to_uppercase().as_bytes())
            .execute(&store.pool)
            .await
            .is_err()
    );
    let (a, b) = tokio::join!(
        store.issue_registration_invitation(INVITE, FUTURE),
        peer.issue_registration_invitation(RACE, FUTURE)
    );
    a.unwrap();
    b.unwrap();
    assert!(
        store
            .issue_registration_invitation(INVITE, FUTURE)
            .await
            .is_err()
    );
    let address = mailbox("Alice@example.org ");
    sqlx::query("INSERT INTO threepid_sessions (sid,client_secret,medium,address,token_hash,send_attempt,
        created_ts,last_sent_ts,expires_ts,validated_at,purpose) VALUES ('SID ','proof secret','email',?,'proof hash',1,5,10,?,23,'registration')")
        .bind(address.as_bytes()).bind(i64::MAX).execute(&store.pool).await.unwrap();
    for invalid in [
        RegistrationEmail::ClassicSession {
            sid: "sid ",
            client_secret: "proof secret",
        },
        RegistrationEmail::ClassicSession {
            sid: "SID",
            client_secret: "proof secret",
        },
        RegistrationEmail::ClassicSession {
            sid: "SID ",
            client_secret: "Proof secret",
        },
    ] {
        assert!(matches!(
            register(store, invalid).await,
            Err(Error::InvalidRegistrationEmailProof)
        ));
    }
    for (column, bad, good) in [
        ("purpose", "'add'", "'registration'"),
        ("medium", "'EMAIL'", "'email'"),
        ("validated_at", "NULL", "23"),
        ("expires_ts", "0", "9223372036854775807"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE threepid_sessions SET {column}={bad}"
        )))
        .execute(&store.pool)
        .await
        .unwrap();
        assert!(matches!(
            register(store, proof()).await,
            Err(Error::InvalidRegistrationEmailProof)
        ));
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE threepid_sessions SET {column}={good}"
        )))
        .execute(&store.pool)
        .await
        .unwrap();
    }
    assert!(
        store
            .create_user_with_registration_evidence(
                account(user_id!("@alice:example.org")),
                Some(INVITE),
                Some(("", TERMS.1)),
                Some(proof())
            )
            .await
            .is_err()
    );
    check_deadlines(store).await;
    assert_eq!(
        register(store, proof()).await.unwrap().unwrap().user_id,
        user_id!("@alice:example.org")
    );
    assert!(!store.registration_invitation_valid(INVITE).await.unwrap());
    store
        .issue_registration_invitation(SPARE, FUTURE)
        .await
        .unwrap();
    let bob = user_id!("@bob:example.org");
    for taken in [&address, &mailbox("alice@example.org ")] {
        assert!(matches!(
            store
                .create_user_with_registration_evidence(
                    account(bob),
                    Some(SPARE),
                    Some(TERMS),
                    Some(RegistrationEmail::VerifiedAddress(taken))
                )
                .await,
            Err(Error::RegistrationEmailInUse)
        ));
    }
    assert!(
        store.registration_invitation_valid(SPARE).await.unwrap()
            && !store.user_exists(bob).await.unwrap()
    );
    let other = mailbox("bob@example.org ");
    store
        .create_user_with_registration_evidence(
            account(bob),
            None,
            None,
            Some(RegistrationEmail::VerifiedAddress(&other)),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.create_user_with_invitation(account(bob), RACE).await,
        Err(Error::AlreadyExists("user"))
    ));
    let (a, b) = tokio::join!(
        store.create_user_with_invitation(account(user_id!("@one:example.org")), RACE),
        peer.create_user_with_invitation(account(user_id!("@two:example.org")), RACE)
    );
    assert_ne!(a.unwrap().is_some(), b.unwrap().is_some());
}

async fn verify(reader: &MySqlStore) {
    let owner = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    for (suffix, expected) in [
        ("Alice@example.org ", Some(owner)),
        ("bob@example.org ", Some(bob)),
        ("Alice@example.org", None),
    ] {
        let cred = reader
            .get_email_password_credential(&mailbox(suffix))
            .await
            .unwrap();
        assert_eq!(
            cred,
            expected.map(|id| (id.to_owned(), "initial".into(), 0))
        );
    }
    assert!(reader.registration_invitation_valid(SPARE).await.unwrap());
    assert!(!reader.registration_invitation_valid(RACE).await.unwrap());
    let ack:(String,String,i64,i64,i64)=sqlx::query_as(
        "SELECT a.version,a.url,a.accepted_ts,t.validated_at,t.added_at FROM registration_terms_acceptances a
         JOIN users u ON u.id=a.user_pk JOIN user_threepids t ON t.user_pk=u.id WHERE u.user_id='@alice:example.org'"
    ).fetch_one(&reader.pool).await.unwrap();
    assert_eq!((ack.0.as_str(), ack.1.as_str()), TERMS);
    assert_eq!(ack.3, 23);
    assert!(ack.4 >= ack.2 && ack.2 > 23);
    let counts:(i64,i64,i64,i64,i64,i64)=sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM users),(SELECT COUNT(*) FROM registration_terms_acceptances),(SELECT COUNT(*) FROM user_threepids),
         (SELECT COUNT(*) FROM registration_email_signups),(SELECT COUNT(*) FROM threepid_sessions),(SELECT COUNT(*) FROM registration_invitations)"
    ).fetch_one(&reader.pool).await.unwrap();
    assert_eq!(counts, (3, 1, 2, 2, 0, 1));
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 registration fixture"]
async fn registration_evidence_survives_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (db,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_REGISTRATION").as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_registration_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_registration_test", 0));
            let store = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            write(&store, &peer).await;
            peer.close().await;
            store.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_REGISTRATION value"),
    };
    verify(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/guest_upgrade.rs"]
mod guest_upgrade;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_guest_upgrade_test"]
async fn a_guest_becomes_an_ordinary_user() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    guest_upgrade::check(&db).await;
    db.close().await;
}

#[path = "../../../tests/fixtures/whose_database.rs"]
mod whose_database;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_whose_database_test"]
async fn a_database_is_for_one_server() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    whose_database::check(&db).await;
    db.close().await;
}

#[path = "../../../tests/fixtures/servers_own.rs"]
mod servers_own;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_servers_own_test"]
async fn an_account_becomes_the_servers_own_while_nobody_has_it() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    servers_own::check(&db).await;
    db.close().await;
}
