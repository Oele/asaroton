//! Use the normal sync formatter on receipts read from the SQLite pilot.
#![cfg(feature = "sqlite-pilot")]
#![allow(clippy::unwrap_used)]

use asaroton_service::sync::receipts_content;
use asaroton_store::{Receipt, sqlite::SqliteStore};
use ruma::{event_id, room_id, user_id};
use serde_json::json;

#[tokio::test]
async fn sync_keeps_private_receipts_with_the_owner_and_formats_threads() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("sync.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let room = room_id!("!room:local.test");
    let alice = user_id!("@alice:local.test");
    let bob = user_id!("@bob:local.test");
    for (event, ty, thread, ts) in [
        (event_id!("$public"), "m.read", None, 10),
        // The unthreaded receipt takes precedence for the same event, user and type.
        (event_id!("$public"), "m.read", Some("main"), 11),
        (event_id!("$publicthread"), "m.read", Some("$root"), 12),
        (event_id!("$private"), "m.read.private", Some("main"), 13),
    ] {
        store
            .set_receipt(Receipt {
                room_id: room.to_owned(),
                user_id: alice.to_owned(),
                receipt_type: ty.into(),
                thread_id: thread.map(str::to_owned),
                event_id: event.to_owned(),
                data: json!({"ts": ts}),
                stream_id: 0,
            })
            .await
            .unwrap();
    }
    let rows = store.receipts_for_room(room, 0).await.unwrap();
    let theirs = receipts_content(rows.clone(), bob);
    let ours = receipts_content(rows, alice);
    assert_eq!(
        theirs["$public"]["m.read"][alice.as_str()],
        json!({"ts": 10})
    );
    assert_eq!(
        theirs["$publicthread"]["m.read"][alice.as_str()],
        json!({"thread_id": "$root", "ts": 12})
    );
    assert!(!theirs.contains_key("$private"));
    assert_eq!(
        ours["$private"]["m.read.private"][alice.as_str()],
        json!({"thread_id":"main", "ts":13})
    );
}
