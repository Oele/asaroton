//! An old transaction ID is forgotten and a later one is not, on every database alike.
use std::{collections::BTreeMap, time::Duration};

use asaroton_store::{Store, now_ts};
use ruma::{DeviceId, OwnedEventId, device_id, user_id};

pub(crate) async fn check(db: &dyn Store) {
    let ann = user_id!("@ann:here.test");
    let phone = Some(device_id!("PHONE"));
    let event = |n: &str| OwnedEventId::try_from(format!("${n}")).unwrap();
    let send = async |device: Option<&DeviceId>, n: &str| {
        db.set_txn_event(ann, device, &format!("send:{n}"), &event(n), Some(n))
            .await
            .unwrap();
    };
    // Which event the ID stands for, and with which ID the device sent the event.
    let known = async |device: Option<&DeviceId>, n: &str| {
        let sent = db
            .get_txn_event(ann, device, &format!("send:{n}"))
            .await
            .unwrap();
        let echo = db.get_event_txn_id(&event(n), ann, device).await.unwrap();
        (sent == Some(event(n)), echo.as_deref() == Some(n))
    };
    let to_device = async |n: &str| {
        db.add_client_to_device_messages(ann, phone, n, "m.test", Vec::new(), BTreeMap::new())
            .await
            .unwrap()
    };
    // More than a part of both.
    let ids = |kind: &str| -> Vec<String> { (0..600).map(|n| format!("{n}-{kind}")).collect() };
    let (old, new) = (ids("old"), ids("new"));
    for n in &old {
        send(phone, n).await;
    }
    // An appservice has no device.
    send(None, "old").await;
    assert_eq!(to_device("to_device:old").await, Some(0));
    // What was written before this moment is old.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let before = now_ts();
    for n in &new {
        send(phone, n).await;
    }
    send(None, "new").await;
    assert_eq!(to_device("to_device:new").await, Some(0));
    assert_eq!(to_device("to_device:old").await, None);

    assert_eq!(db.prune_txn_ids(before - 60_000).await.unwrap(), 0);
    assert_eq!(db.prune_txn_ids(before).await.unwrap(), 2 * 601 + 1);
    for n in &old {
        assert_eq!(known(phone, n).await, (false, false), "{n}");
    }
    for n in &new {
        assert_eq!(known(phone, n).await, (true, true), "{n}");
    }
    assert_eq!(known(None, "old").await, (false, false));
    assert_eq!(known(None, "new").await, (true, true));
    assert_eq!(to_device("to_device:new").await, None);
    // Forgotten, so it is a message again.
    assert_eq!(to_device("to_device:old").await, Some(0));
    assert_eq!(db.prune_txn_ids(before).await.unwrap(), 0);
}
