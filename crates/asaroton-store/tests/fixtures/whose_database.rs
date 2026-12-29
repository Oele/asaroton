//! A database is for the server whose accounts are in it, and for no other.
use asaroton_store::{NewUser, Store, claim_database};
use ruma::{ServerName, UserId, server_name};

async fn register(db: &dyn Store, user: &str) {
    db.create_user(NewUser {
        user_id: UserId::parse(user).unwrap(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: Some("bridge".to_owned()),
    })
    .await
    .unwrap();
}

async fn refused(db: &dyn Store, name: &ServerName, owner: &str) {
    let noted = db.noted_server_name().await.unwrap();
    let why = claim_database(db, name).await.unwrap_err().to_string();
    assert!(
        why.contains(&format!("belongs to the server \"{owner}\"")),
        "{why}"
    );
    assert_eq!(db.noted_server_name().await.unwrap(), noted);
}

pub(crate) async fn check(db: &dyn Store) {
    let (right, capital) = (server_name!("a.test:8448"), server_name!("A.test:8448"));
    let elsewhere = server_name!("elsewhere.test");
    // Without accounts there is nothing to lose: a mistake at the first start can be corrected.
    assert_eq!(db.noted_server_name().await.unwrap(), None);
    for name in [capital, elsewhere, elsewhere] {
        claim_database(db, name).await.unwrap();
        assert_eq!(
            db.noted_server_name().await.unwrap().as_deref(),
            Some(name.as_str())
        );
    }

    // The accounts tell whose it is as long as nothing is noted, as in one of before the note.
    register(db, "@bot:elsewhere.test").await;
    refused(db, right, "elsewhere.test").await;
    claim_database(db, elsewhere).await.unwrap();
    assert_eq!(
        db.server_of_accounts(right).await.unwrap().as_deref(),
        Some("elsewhere.test")
    );
    // One account of this server is enough, however many others there are.
    register(db, "@ann:a.test:8448").await;
    register(db, "@ben:elsewhere.test").await;
    assert_eq!(
        db.server_of_accounts(right).await.unwrap().as_deref(),
        Some(right.as_str())
    );
    assert_ne!(
        db.server_of_accounts(capital).await.unwrap().as_deref(),
        Some(capital.as_str())
    );

    // From then on what is noted counts.
    db.note_server_name(right).await.unwrap();
    claim_database(db, right).await.unwrap();
    refused(db, capital, right.as_str()).await;
    refused(db, elsewhere, right.as_str()).await;
    claim_database(db, right).await.unwrap();

    // What an import made is only that until a server runs on it.
    assert_eq!(db.only_imported().await.unwrap(), None);
    for copy in ["one", "another"] {
        db.note_import(copy).await.unwrap();
        assert_eq!(db.only_imported().await.unwrap().as_deref(), Some(copy));
    }
    for _ in 0..2 {
        db.put_to_use().await.unwrap();
        assert_eq!(db.only_imported().await.unwrap(), None);
    }
}
