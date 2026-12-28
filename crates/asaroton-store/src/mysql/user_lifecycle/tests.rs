use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use ruma::{
    OwnedUserId, RoomVersionId, UserId, device_id, events::TimelineEventType, room_id, server_name,
    user_id,
};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{Error, EventState, NewDeviceSession, NewUser, PersistEvent, RoomInfo, UserListQuery};

include!("../../../tests/fixtures/deactivation.rs");

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_deactivated_test"]
async fn a_deactivation_notes_what_is_left_to_do() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    check_departures(&db).await;
    db.close().await;
}

fn long_user(suffix: char) -> OwnedUserId {
    format!("@{}{suffix}:test", "a".repeat(3300))
        .try_into()
        .unwrap()
}

fn field(suffix: char) -> String {
    format!("{}[\"a.b\"]\0{suffix}", "雪".repeat(1100))
}

fn account(user: &UserId, guest: bool) -> NewUser {
    NewUser {
        user_id: user.to_owned(),
        password_hash: Some("fixture hash".into()),
        display_name: None,
        is_admin: false,
        is_guest: guest,
        appservice_id: None,
    }
}

async fn profiles(first: &MySqlStore, second: &MySqlStore) {
    let a = long_user('A');
    let upper = field('X');
    let lower = field('x');
    first
        .set_profile(&a, Some(Some("Ångström_1")), Some(Some("mxc://test/old")))
        .await
        .unwrap();
    first.set_profile(&a, None, Some(None)).await.unwrap();
    let obj = json!({"names":["one",2]});
    let (u, l) = tokio::join!(
        first.set_profile_field(&a, &upper, Some(&obj)),
        second.set_profile_field(&a, &lower, Some(&Value::Null))
    );
    u.unwrap();
    l.unwrap();
    let saved = first.get_user(&a).await.unwrap().unwrap();
    assert_eq!(saved.profile_fields.len(), 2);
    assert_eq!(saved.profile_fields[&upper], obj);
    assert_eq!(saved.profile_fields[&lower], Value::Null);
    first.set_profile_field(&a, &lower, None).await.unwrap();
    assert!(matches!(
        first
            .set_profile_field(user_id!("@unknown:test"), "ignored", None)
            .await,
        Err(Error::NotFound("user"))
    ));
    first.set_admin(&a, true).await.unwrap();
    first.set_locked(&a, true).await.unwrap();
    first.set_suspended(&a, true).await.unwrap();
    assert_eq!(first.record_profile_update(&a, &upper).await.unwrap(), 1);
    assert_eq!(
        first
            .record_profile_update(user_id!("@remote:test"), &lower)
            .await
            .unwrap(),
        2
    );
    assert_eq!(second.record_profile_update(&a, &lower).await.unwrap(), 3);
    assert_eq!(first.record_profile_update(&a, &upper).await.unwrap(), 4);
}

fn session<'a>(user: &'a UserId, token: &'a str, refresh: &'a str) -> NewDeviceSession<'a> {
    NewDeviceSession {
        user_id: user,
        device_id: device_id!("same"),
        display_name: None,
        access_token: token,
        access_expires_ts: None,
        refresh_token: Some(refresh),
    }
}

async fn counts(db: &MySqlStore, user: &UserId) -> (i64, i64, i64, i64, i64) {
    sqlx::query_as("SELECT
        (SELECT COUNT(*) FROM user_threepids WHERE user_pk=u.id),
        (SELECT COUNT(*) FROM access_tokens WHERE user_pk=u.id), (SELECT COUNT(*) FROM refresh_tokens WHERE user_pk=u.id),
        (SELECT COUNT(*) FROM devices WHERE user_pk=u.id),
        (SELECT COUNT(*) FROM to_device_messages m JOIN devices d ON d.id=m.device_pk WHERE d.user_pk=u.id)
        FROM users u WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=?")
        .bind(user.as_str().as_bytes()).bind(user.as_str().as_bytes()).fetch_one(&db.pool).await.unwrap()
}

async fn credentials(db: &MySqlStore) {
    let retired = user_id!("@retired:test");
    let survivor = long_user('a');
    for (pos, user, access, refresh, address) in [
        (
            1i64,
            retired,
            "retired-A",
            "retired-R",
            "retired@example.com",
        ),
        (
            2i64,
            survivor.as_ref(),
            "other-A",
            "other-R",
            "other@example.com",
        ),
    ] {
        db.create_device_session(session(user, access, refresh))
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO user_threepids (user_pk,medium,address,validated_at,added_at)
            SELECT id,'email',?,1,1 FROM users WHERE user_id=?",
        )
        .bind(address.as_bytes())
        .bind(user.as_str().as_bytes())
        .execute(&db.pool)
        .await
        .unwrap();
        let stream = db
            .add_to_device_message(
                user,
                device_id!("same"),
                user_id!("@sender:test"),
                "org.example.message",
                &json!({}),
            )
            .await
            .unwrap();
        assert_eq!(stream, pos);
    }
    // A failure at the final device deletion must also undo credential and address revocation.
    sqlx::raw_sql("CREATE TRIGGER fail_lifecycle_delete BEFORE DELETE ON devices FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture failure'")
        .execute(&db.pool).await.unwrap();
    assert!(db.deactivate_account(retired, false, &[]).await.is_err());
    sqlx::raw_sql("DROP TRIGGER fail_lifecycle_delete")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(counts(db, retired).await, (1, 1, 1, 1, 1));
    assert!(!db.get_user(retired).await.unwrap().unwrap().is_deactivated);
    assert_eq!(
        db.get_password_credential(retired).await.unwrap(),
        Some(("fixture hash".into(), 0))
    );
    db.set_deactivated(retired, true).await.unwrap();
    assert_eq!(counts(db, retired).await, (0, 0, 0, 0, 0));
    assert!(matches!(
        db.create_device_session(session(retired, "late-A", "late-R"))
            .await,
        Err(Error::AccountDeactivated)
    ));
    db.set_deactivated(retired, false).await.unwrap();
    assert!(!db.get_user(retired).await.unwrap().unwrap().is_deactivated);
    assert!(db.get_password_hash(retired).await.unwrap().is_none());
    db.set_password_hash(retired, Some("replacement"))
        .await
        .unwrap();
    assert!(matches!(
        db.create_device_session_for_password(session(retired, "stale-A", "stale-R"), 0)
            .await,
        Err(Error::StalePasswordCredential)
    ));
    db.deactivate_account(retired, false, &[]).await.unwrap();
}

async fn erasings(db: &MySqlStore) {
    let retired = user_id!("@retired:test");
    let room = room_id!("!lifecycle:test");
    assert!(
        db.create_room(RoomInfo {
            room_id: room.to_owned(),
            creator: None,
            room_version: RoomVersionId::V10,
            is_public: false,
            created_ts: 1
        })
        .await
        .unwrap()
    );
    let rules = room_version::rules(&RoomVersionId::V10).unwrap();
    let key = SigningKey::from_seed(&[0x76; 32], "lifecycle").unwrap();
    for position in 1..=2i64 {
        let pdu = PduBuilder::new(
            user_id!("@local:test").to_owned(),
            TimelineEventType::RoomMessage,
        )
        .room_id(room.to_owned())
        .content(&json!({"body":format!("record {position}")}))
        .unwrap()
        .build(&rules, &key, server_name!("test"))
        .unwrap();
        let published = db
            .persist_event(PersistEvent {
                pdu,
                state: EventState::New {
                    prev: None,
                    delta: vec![],
                },
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            })
            .await
            .unwrap();
        assert_eq!(published.stream_ordering, position);
        db.deactivate_account(retired, true, &[]).await.unwrap();
        // Each erasure counts, and hides what came before it.
        let expected: Vec<_> = (1..=position).map(|at| (retired.to_owned(), at)).collect();
        assert_eq!(erased(db).await, expected);
    }
}

async fn erased(db: &MySqlStore) -> Vec<(ruma::OwnedUserId, i64)> {
    let all = db.erased_users().await.unwrap().into_iter();
    let mut all: Vec<_> = all.map(|e| (e.user_id, e.at)).collect();
    all.sort();
    all
}

async fn check(db: &MySqlStore) {
    let users: &dyn crate::UserStore = db;
    let upper = long_user('A');
    let lower = long_user('a');
    let retired = user_id!("@retired:test");
    let remote = user_id!("@remote:test");
    assert_eq!(
        erased(db).await,
        [(retired.to_owned(), 1), (retired.to_owned(), 2)]
    );
    assert_eq!(counts(db, retired).await, (0, 0, 0, 0, 0));
    assert_eq!(counts(db, &lower).await, (1, 1, 1, 1, 1));
    let inbox: &dyn crate::E2eeStore = db;
    let end = db.stream_positions().await.unwrap().to_device;
    assert_eq!(end, 2);
    assert_eq!(
        inbox
            .to_device_messages(&lower, device_id!("same"), 0, end, 2)
            .await
            .unwrap(),
        [crate::ToDeviceMessage {
            stream_id: 2,
            sender: user_id!("@sender:test").to_owned(),
            event_type: "org.example.message".into(),
            content: json!({}),
        }]
    );
    assert_eq!(
        inbox
            .to_device_messages(retired, device_id!("same"), 0, end, 2)
            .await
            .unwrap(),
        Vec::<crate::ToDeviceMessage>::new()
    );

    assert!(db.get_access_token("retired-A").await.unwrap().is_none());
    assert!(db.get_refresh_token("retired-R").await.unwrap().is_none());
    assert_eq!(
        db.get_access_token("other-A")
            .await
            .unwrap()
            .unwrap()
            .user_id,
        lower
    );
    assert!(
        users
            .get_user(retired)
            .await
            .unwrap()
            .unwrap()
            .is_deactivated
    );
    let status = users.get_user(&upper).await.unwrap().unwrap();
    assert!(status.is_admin && status.is_locked && status.is_suspended);
    assert_eq!(status.display_name.as_deref(), Some("Ångström_1"));
    assert_eq!(status.avatar_url, None);
    assert_eq!(status.profile_fields.len(), 1);
    assert_eq!(
        status.profile_fields[&field('X')],
        json!({"names":["one",2]})
    );
    let positions = db.stream_positions().await.unwrap();
    assert_eq!(
        (
            positions.events,
            positions.to_device,
            positions.profile_updates
        ),
        (2, 2, 4)
    );
    let (k, l) = (field('X'), field('x'));
    assert_eq!(
        users.profile_updates_between(0, 4, None).await.unwrap(),
        [
            (remote.to_owned(), l.clone()),
            (upper.clone(), l.clone()),
            (upper.clone(), k.clone())
        ]
    );
    assert_eq!(
        users
            .profile_updates_between(2, 3, Some(std::slice::from_ref(&l)))
            .await
            .unwrap(),
        [(upper.clone(), l)]
    );
    assert_eq!(
        users
            .profile_updates_between(0, 3, Some(&[k]))
            .await
            .unwrap(),
        Vec::new()
    );
    assert_eq!(
        users
            .profile_updates_between(0, 4, Some(&[]))
            .await
            .unwrap(),
        Vec::new()
    );
    let query = UserListQuery {
        limit: 1,
        ..Default::default()
    };
    let (page, total) = users.list_users(&query).await.unwrap();
    assert_eq!(total, 2);
    assert_eq!(page[0].user_id, upper);
    let (page, total) = db
        .list_users(&UserListQuery {
            offset: 1,
            ..query.clone()
        })
        .await
        .unwrap();
    assert_eq!(total, 2);
    assert_eq!(page[0].user_id, lower);
    let no_rows = UserListQuery {
        limit: 0,
        include_guests: true,
        include_deactivated: true,
        ..query.clone()
    };
    assert_eq!(users.list_users(&no_rows).await.unwrap(), (vec![], 4));
    let name = UserListQuery {
        name: Some(r"ångstr_m\_1".into()),
        admins_only: true,
        ..query.clone()
    };
    assert_eq!(users.list_users(&name).await.unwrap(), (vec![status], 1));
    assert_eq!(
        users
            .list_users(&UserListQuery { offset: 2, ..name })
            .await
            .unwrap(),
        (vec![], 1)
    );
    assert!(
        users
            .list_users(&UserListQuery {
                offset: -1,
                ..query
            })
            .await
            .is_err()
    );
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_user_lifecycle_test"]
async fn account_lifecycle_survives_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (name,tables):(String,i64)=sqlx::query_as("SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())").fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_USER_LIFECYCLE").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_user_lifecycle_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_user_lifecycle_test", 0));
            let db = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            for (id, guest) in [
                (long_user('a'), false),
                (long_user('A'), false),
                (user_id!("@retired:test").to_owned(), false),
                (user_id!("@guest:test").to_owned(), true),
            ] {
                db.create_user(account(&id, guest)).await.unwrap();
            }
            profiles(&db, &peer).await;
            credentials(&db).await;
            erasings(&db).await;
            db.close().await;
            peer.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_USER_LIFECYCLE value"),
    };
    check(&reader).await;
    reader.close().await;
}
