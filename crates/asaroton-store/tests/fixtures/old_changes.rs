//! Of the old device list changes only the last ones stay, and nobody can tell, on every database
//! alike.
use std::time::Duration;

use asaroton_store::{KeySignature, NewUser, Store, UserKeysChange, now_ts};
use ruma::{DeviceId, UserId, device_id, user_id};

pub(crate) async fn check<S: Store>(db: &S, reopen: impl AsyncFn() -> S) {
    let (ann, ben) = (user_id!("@ann:here.test"), user_id!("@ben:here.test"));
    let (cat, dan) = (user_id!("@cat:there.test"), user_id!("@dan:there.test"));
    let (phone, tablet) = (device_id!("PHONE"), device_id!("TABLET"));
    db.create_user(NewUser {
        user_id: ann.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    for device in [phone, tablet] {
        db.create_device(ann, device, None).await.unwrap();
    }
    let change = async |user: &UserId, device: Option<&DeviceId>| {
        db.add_device_list_change(user, device).await.unwrap()
    };
    // Only Ann hears that she signed a key.
    let sign = async |signature: &str| {
        let signed = UserKeysChange {
            signatures: vec![KeySignature {
                target_user: cat.to_owned(),
                target_key: "master".into(),
                key_id: "ed25519:X".into(),
                signature: signature.into(),
            }],
            ..UserKeysChange::default()
        };
        db.change_user_keys(ann, &signed).await.unwrap().unwrap()
    };

    let start = change(ann, Some(phone)).await;
    for device in [Some(phone), Some(tablet), Some(device_id!("LOST")), None] {
        change(ann, device).await;
    }
    // As the import from Synapse leaves them: no change names a device.
    for _ in 0..3 {
        change(ben, None).await;
    }
    // Everybody hears of this one, and it is not the last that Ann hears of Cat.
    change(cat, None).await;
    sign("1").await;
    let early = sign("2").await;
    // More than a part.
    let mut old = 0;
    for _ in 0..1100 {
        old = change(dan, Some(phone)).await;
    }
    // What was written before this moment is old.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let before = now_ts();
    for (user, device) in [
        (ann, Some(phone)),
        (ann, None),
        (dan, Some(phone)),
        (ann, Some(phone)),
        (ann, Some(tablet)),
    ] {
        change(user, device).await;
    }
    let end = db.max_device_list_stream_id().await.unwrap();

    // Who changed since each position, for Ann and for somebody else.
    let told = async |db: &dyn Store| {
        let mut told = Vec::new();
        for since in (start - 1..early + 3).chain(old - 3..=end) {
            for viewer in [ann, dan] {
                let mut users = db
                    .device_list_changes_since(viewer, since, end)
                    .await
                    .unwrap();
                users.sort();
                told.push((since, viewer, users));
            }
        }
        let place = db.stream_positions().await.unwrap().device_lists;
        assert_eq!(db.max_device_list_stream_id().await.unwrap(), place);
        let devices = db.device_stream_ids(ann).await.unwrap();
        assert!(
            devices.iter().all(|(_, at)| *at <= end),
            "each device has a change"
        );
        (told, place, devices)
    };
    // The change to a device before each of the later ones.
    let chain = async || {
        let mut chain = Vec::new();
        for at in old + 1..=end + 1 {
            for user in [ann, ben, dan] {
                chain.push((at, user, db.previous_device_change(user, at).await.unwrap()));
            }
        }
        chain
    };
    let (all_told, whole_chain) = (told(db).await, chain().await);
    let everybody = &all_told.0[0].2;
    assert_eq!(everybody, &[ann, ben, cat, dan]);

    assert_eq!(
        db.thin_device_list_changes(0, before - 60_000)
            .await
            .unwrap(),
        (0, 0)
    );
    // One of Ann's, two of Ben's, one about Cat, and all but one of Dan's.
    let thinned = db.thin_device_list_changes(0, before).await.unwrap();
    assert_eq!(thinned, (old, 1 + 2 + 1 + 1099));
    assert_eq!(told(db).await, all_told);
    assert_eq!(chain().await, whole_chain);
    for from in [0, old] {
        assert_eq!(
            db.thin_device_list_changes(from, before).await.unwrap(),
            (old, 0)
        );
    }

    // When all of them are old, those go that have a later one now.
    let later = db
        .thin_device_list_changes(old, now_ts() + 60_000)
        .await
        .unwrap();
    assert_eq!(later, (end, 2 + 1 + 1 + 1));
    assert_eq!(told(db).await, all_told);
    let db = reopen().await;
    assert_eq!(told(&db).await, all_told);
    assert!(db.add_device_list_change(ben, None).await.unwrap() > end);
}
