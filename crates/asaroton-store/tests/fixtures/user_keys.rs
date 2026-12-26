// The keys of several users are read together and changed in one go, on every database alike.
async fn check_user_keys(db: &dyn asaroton_store::Store) {
    use asaroton_store::{OneTimeKeyRow, UserKeys, UserKeysChange};
    use ruma::{OwnedDeviceId, user_id};
    use serde_json::json;

    let (ann, upper) = (user_id!("@ann:there.test"), user_id!("@Ann:there.test"));
    let nobody = user_id!("@nobody:there.test");
    let viewer = user_id!("@viewer:here.test");
    let device = |id: &str| OwnedDeviceId::from(id);
    let users = [ann.to_owned(), upper.to_owned(), nobody.to_owned(), ann.to_owned()];
    assert!(db.keys_of_users(&users).await.unwrap().is_empty());
    assert!(db.keys_of_users(&[]).await.unwrap().is_empty());

    // Nothing is told of a change that is not to be reported.
    let first = UserKeysChange {
        devices: [("PHONE", json!({ "keys": "Élan" })), ("phone", json!({ "n": 2 })), ("OLD", json!({}))]
            .map(|(id, keys)| (device(id), Some(keys)))
            .into(),
        of_user: [("master", json!({ "m": 1 })), ("device_list", json!({ "stream_id": 5 }))]
            .map(|(key_type, key)| (key_type.to_owned(), Some(key)))
            .into(),
        report: false,
    };
    let start = db.max_device_list_stream_id().await.unwrap();
    assert_eq!(db.change_user_keys(ann, &first).await.unwrap(), None);
    let other = UserKeysChange {
        devices: [(device("PHONE"), Some(json!({ "keys": "other" })))].into(),
        ..UserKeysChange::default()
    };
    assert_eq!(db.change_user_keys(upper, &other).await.unwrap(), None);
    assert_eq!(db.max_device_list_stream_id().await.unwrap(), start);

    let plain = |change: &UserKeysChange| UserKeys {
        devices: change.devices.iter().map(|(id, k)| (id.clone(), k.clone().unwrap())).collect(),
        of_user: change.of_user.iter().map(|(t, k)| (t.clone(), k.clone().unwrap())).collect(),
    };
    let mut kept = plain(&first);
    let found = db.keys_of_users(&users).await.unwrap();
    assert_eq!(found.len(), 2);
    assert_eq!(found[ann], kept);
    assert_eq!(found[upper], plain(&other));

    // Deleting a device takes its other keys along, and what is not there can be deleted too.
    let key = OneTimeKeyRow {
        algorithm: "signed_curve25519".into(),
        key_id: "AAAA".into(),
        key: json!({ "key": "k" }),
    };
    db.add_one_time_keys(ann, &device("OLD"), std::slice::from_ref(&key)).await.unwrap();
    let second = UserKeysChange {
        devices: [
            (device("OLD"), None),
            (device("NEVER"), None),
            (device("phone"), Some(json!({ "n": 3 }))),
        ]
        .into(),
        of_user: [
            ("device_list".to_owned(), None),
            ("self_signing".to_owned(), Some(json!({ "s": 1 }))),
            ("user_signing".to_owned(), None),
        ]
        .into(),
        report: true,
    };
    let at = db.change_user_keys(ann, &second).await.unwrap().unwrap();
    assert!(at > start);
    assert_eq!(db.max_device_list_stream_id().await.unwrap(), at);
    assert_eq!(db.device_list_changes_since(viewer, start, at).await.unwrap(), [ann]);
    kept.devices.remove(&device("OLD"));
    kept.devices.insert(device("phone"), json!({ "n": 3 }));
    kept.of_user.remove("device_list");
    kept.of_user.insert("self_signing".into(), json!({ "s": 1 }));
    let found = db.keys_of_users(&users).await.unwrap();
    assert_eq!(found[ann], kept);
    assert_eq!(found[upper], plain(&other));
    let left = db.count_one_time_keys(ann, &device("OLD")).await.unwrap();
    assert!(left.iter().all(|(_, n)| *n == 0));
    assert_eq!(
        db.get_cross_signing_key(ann, "self_signing").await.unwrap(),
        Some(json!({ "s": 1 }))
    );

    // Only the report: clients ask again, and find what was there.
    let told = UserKeysChange {
        report: true,
        ..UserKeysChange::default()
    };
    let next = db.change_user_keys(upper, &told).await.unwrap().unwrap();
    assert!(next > at);
    assert_eq!(db.device_list_changes_since(viewer, at, next).await.unwrap(), [upper]);
    assert_eq!(db.keys_of_users(&users).await.unwrap()[ann], kept);

    // Of a signature on somebody else's key only the signer hears, not even whose key it is. A
    // change for everybody that comes before or after it does not get lost behind it.
    let signer = user_id!("@Viewer:here.test");
    let signed = db.add_signature_change(ann, signer).await.unwrap();
    assert!(signed > next);
    assert_eq!(db.max_device_list_stream_id().await.unwrap(), signed);
    let again = db.change_user_keys(ann, &told).await.unwrap().unwrap();
    for (since, to, who, heard) in [
        (next, signed, signer, vec![ann]),
        (next, signed, viewer, vec![]),
        (next, signed, ann, vec![]),
        (next, again, viewer, vec![ann]),
        (next, again, signer, vec![ann]),
    ] {
        assert_eq!(db.device_list_changes_since(who, since, to).await.unwrap(), heard, "{who}");
    }
}
