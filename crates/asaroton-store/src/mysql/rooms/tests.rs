use ruma::{OwnedRoomAliasId, OwnedRoomId, RoomVersionId, room_id, user_id};
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{Error, RoomAlias, RoomInfo};

async fn check_room_registration(a: &MySqlStore, b: &MySqlStore, base: &str) -> RoomInfo {
    let identity: OwnedRoomId = format!("!{base}A:example.org").try_into().unwrap();
    let first = RoomInfo {
        room_id: identity,
        room_version: RoomVersionId::V10,
        creator: Some(user_id!("@Alice:example.org").to_owned()),
        is_public: false,
        created_ts: 91,
    };
    let second = RoomInfo {
        room_version: RoomVersionId::V11,
        creator: None,
        is_public: true,
        created_ts: 72,
        ..first.clone()
    };
    let (a_won, b_won) = tokio::join!(a.create_room(first.clone()), b.create_room(second.clone()));
    let (a_won, b_won) = (a_won.unwrap(), b_won.unwrap());
    assert_ne!(a_won, b_won);
    let winner = if a_won { first.clone() } else { second.clone() };
    assert_eq!(
        a.get_room(&first.room_id).await.unwrap(),
        Some(winner.clone())
    );
    assert!(!b.create_room(first).await.unwrap());
    assert!(!a.create_room(second).await.unwrap());

    let distinct = RoomInfo {
        room_id: format!("!{base}a:example.org").try_into().unwrap(),
        room_version: RoomVersionId::V11,
        creator: None,
        is_public: true,
        created_ts: 721,
    };
    assert!(a.create_room(distinct.clone()).await.unwrap());
    assert!(b.room_exists(&winner.room_id).await.unwrap());
    assert_eq!(b.get_room(&distinct.room_id).await.unwrap(), Some(distinct));
    let unknown = room_id!("!unknown:other.example");
    b.set_room_public(unknown, true).await.unwrap();
    assert!(!a.room_exists(unknown).await.unwrap());
    assert_eq!(a.get_room(unknown).await.unwrap(), None);
    b.set_room_public(&winner.room_id, false).await.unwrap();
    assert_eq!(a.public_room_count().await.unwrap(), 1);
    a.set_room_public(&winner.room_id, true).await.unwrap();
    assert_eq!(b.public_room_count().await.unwrap(), 2);
    b.set_room_version(unknown, &RoomVersionId::V2)
        .await
        .unwrap();
    b.set_room_version(&winner.room_id, &RoomVersionId::V2)
        .await
        .unwrap();
    let changed = RoomInfo {
        is_public: true,
        room_version: RoomVersionId::V2,
        ..winner
    };
    assert_eq!(
        a.get_room(&changed.room_id).await.unwrap().as_ref(),
        Some(&changed)
    );
    changed
}

async fn check_aliases(
    a: &MySqlStore,
    b: &MySqlStore,
    sql: &mut MySqlConnection,
    base: &str,
    room: &RoomInfo,
) -> Vec<RoomAlias> {
    let remote = room_id!("!remote:elsewhere.example");
    let alias_id =
        |suffix: &str| OwnedRoomAliasId::try_from(format!("#{base}{suffix}:example.org")).unwrap();
    let initial = RoomAlias {
        alias: alias_id("Z"),
        room_id: room.room_id.clone(),
        creator: Some(user_id!("@Alice:example.org").to_owned()),
    };
    let other = RoomAlias {
        room_id: remote.to_owned(),
        creator: None,
        ..initial.clone()
    };
    let (one, two) = tokio::join!(
        a.create_alias(initial.clone()),
        b.create_alias(other.clone())
    );
    let winner = match (one, two) {
        (Ok(()), Err(Error::AlreadyExists("alias"))) => initial.clone(),
        (Err(Error::AlreadyExists("alias")), Ok(())) => other.clone(),
        bad => panic!("expected exactly one alias claim: {bad:?}"),
    };
    assert_eq!(a.get_alias(&initial.alias).await.unwrap(), Some(winner));
    assert!(matches!(
        a.create_alias(initial.clone()).await,
        Err(Error::AlreadyExists("alias"))
    ));
    b.delete_alias(&initial.alias).await.unwrap();
    b.delete_alias(&initial.alias).await.unwrap();
    assert_eq!(a.get_alias(&initial.alias).await.unwrap(), None);
    a.create_alias(other.clone()).await.unwrap();
    assert!(!b.room_exists(remote).await.unwrap());
    assert_eq!(b.aliases_for_room(remote).await.unwrap(), vec![other]);

    // Force a timestamp tie for two aliases differing after the BLOB sort prefix.
    let mut expected = Vec::new();
    for suffix in ["z", "a", "A"] {
        let entry = RoomAlias {
            alias: alias_id(suffix),
            creator: None,
            ..initial.clone()
        };
        a.create_alias(entry.clone()).await.unwrap();
        sqlx::query(
            "UPDATE room_aliases SET created_ts=? WHERE alias_hash=UNHEX(SHA2(?,256)) AND alias=?",
        )
        .bind(if suffix == "z" { 1_i64 } else { 2_i64 })
        .bind(entry.alias.as_str().as_bytes())
        .bind(entry.alias.as_str().as_bytes())
        .execute(&mut *sql)
        .await
        .unwrap();
        expected.push(entry);
    }
    expected.swap(1, 2);
    assert_eq!(b.aliases_for_room(&room.room_id).await.unwrap(), expected);
    assert_eq!(
        b.get_alias(&initial.alias).await.unwrap().unwrap().room_id,
        remote
    );
    for entry in &expected {
        assert_eq!(
            b.get_alias(&entry.alias).await.unwrap(),
            Some(entry.clone())
        );
    }
    expected
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_rooms_test"]
async fn room_metadata_and_aliases_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut sql = MySqlConnection::connect(&url).await.unwrap();
    let (database,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE())",
    ).fetch_one(&mut sql).await.unwrap();
    assert_eq!((database.as_str(), tables), ("asaroton_rooms_test", 0));

    let a = MySqlStore::connect(&url, 1).await.unwrap();
    let b = MySqlStore::connect(&url, 1).await.unwrap();
    let base = "x".repeat(4200);
    let room = check_room_registration(&a, &b, &base).await;
    let aliases = check_aliases(&a, &b, &mut sql, &base, &room).await;
    a.close().await;
    b.close().await;

    let reopen = MySqlStore::connect(&url, 1).await.unwrap();
    assert_eq!(
        reopen.get_room(&room.room_id).await.unwrap(),
        Some(room.clone())
    );
    assert_eq!(reopen.public_room_count().await.unwrap(), 2);
    assert_eq!(
        reopen.aliases_for_room(&room.room_id).await.unwrap(),
        aliases
    );
    assert_eq!(
        reopen
            .aliases_for_room(room_id!("!remote:elsewhere.example"))
            .await
            .unwrap()
            .len(),
        1
    );
    reopen.close().await;
}
