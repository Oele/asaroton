//! The messages between devices are numbered from where the server says at its start.
use asaroton_store::Store;
use ruma::{device_id, user_id};
use serde_json::json;

pub(crate) async fn check(db: &dyn Store) {
    let (alice, phone) = (user_id!("@alice:x.test"), device_id!("PHONE"));
    db.create_user(asaroton_store::NewUser {
        user_id: alice.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    db.create_device(alice, phone, None).await.unwrap();
    let content = json!({ "n": 1 });
    let send = || db.add_to_device_message(alice, phone, alice, "m.test", &content);
    let position = async || db.stream_positions().await.unwrap().to_device;

    let first = send().await.unwrap();
    assert_eq!(position().await, first);
    let later = 1_800_000_000_000;
    db.go_on_to_device_after(later).await.unwrap();
    assert_eq!(position().await, later, "what is asked for next is told so");
    // It never goes back.
    db.go_on_to_device_after(first).await.unwrap();
    assert_eq!(send().await.unwrap(), later + 1);
    assert_eq!(position().await, later + 1);
    let waiting = db.to_device_messages(alice, phone, 0, later + 1, 10).await;
    let numbers = waiting.unwrap().into_iter().map(|m| m.stream_id);
    assert_eq!(numbers.collect::<Vec<_>>(), [first, later + 1]);
}
