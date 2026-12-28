// The keys of several users are read together and changed in one go, on every database alike.
async fn check_user_keys(db: &dyn asaroton_store::Store) {
    use asaroton_store::{KeySignature, OneTimeKeyRow, UserKeys, UserKeysChange};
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
        ..UserKeysChange::default()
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
        ..UserKeysChange::default()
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
    let signature = UserKeysChange {
        signatures: vec![KeySignature {
            target_user: ann.to_owned(),
            target_key: "master".into(),
            key_id: "ed25519:X".into(),
            signature: "sig".into(),
        }],
        ..UserKeysChange::default()
    };
    let signed = db.change_user_keys(signer, &signature).await.unwrap().unwrap();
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

    check_device_keys(db).await;
    check_queue_of_dead_server(db).await;
    check_news_of_keys(db).await;
    check_news_of_deleted(db).await;
}

// With a change goes the news of it: a place in the stream for each, and what other servers are
// told, which names that place and the one before it if it is about a device.
async fn check_news_of_keys(db: &dyn asaroton_store::Store) {
    use asaroton_store::{KeyNews, OutboxKind, UserKeysChange};
    use ruma::{OwnedDeviceId, server_name, user_id};
    use serde_json::{Value, json};

    let user = user_id!("@news:here.test");
    let (one, two) = (server_name!("one.news.test"), server_name!("two.news.test"));
    let edu = |of: &str| json!({ "edu_type": of, "content": { "user_id": user } });
    let news = |device: Option<&str>, edu, servers: &[&ruma::ServerName]| KeyNews {
        device: device.map(OwnedDeviceId::from),
        edu,
        servers: servers.iter().map(|s| (*s).to_owned()).collect(),
    };
    let change = UserKeysChange {
        devices: [("A".into(), Some(json!({}))), ("B".into(), None)].into(),
        news: vec![
            news(Some("A"), Value::Null, &[]),
            news(Some("B"), edu("m.device_list_update"), &[one, two]),
            news(None, edu("m.signing_key_update"), &[one]),
        ],
        ..UserKeysChange::default()
    };
    let start = db.max_device_list_stream_id().await.unwrap();
    let last = db.change_user_keys(user, &change).await.unwrap().unwrap();
    assert_eq!(db.max_device_list_stream_id().await.unwrap(), last);
    let second = db.previous_device_change(user, last).await.unwrap().unwrap();
    let first = db.previous_device_change(user, second).await.unwrap().unwrap();
    assert!(start < first && first < second && second < last);
    let mut of_device = edu("m.device_list_update");
    of_device["content"]["stream_id"] = json!(second);
    of_device["content"]["prev_id"] = json!([first]);
    for (server, told) in [
        (one, vec![of_device.clone(), edu("m.signing_key_update")]),
        (two, vec![of_device]),
    ] {
        let queued = db.outbox_for(server, 50, 50, &[]).await.unwrap();
        let queued: Vec<_> = queued.into_iter().map(|item| item.kind).collect();
        assert_eq!(queued, told.into_iter().map(OutboxKind::Edu).collect::<Vec<_>>());
    }
}

// Whatever deletes devices: the news of it is there with the change.
async fn check_news_of_deleted(db: &dyn asaroton_store::Store) {
    use asaroton_store::{DehydratedDeviceUpload, KeyNews, NewUser, OutboxKind, SignOut, now_ts};
    use ruma::{OwnedDeviceId, device_id, server_name, user_id};
    use serde_json::json;

    let (user, server) = (user_id!("@leaver:here.test"), server_name!("leaver.news.test"));
    let servers = [server.to_owned()];
    db.create_user(NewUser {
        user_id: user.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    // The devices that the server is told of, with whether they are deleted, and whether each
    // message names the last change to a device before it.
    let told = async || {
        let mut told = Vec::new();
        for item in db.outbox_for(server, 50, 50, &[]).await.unwrap() {
            let OutboxKind::Edu(edu) = item.kind else { panic!("{item:?}") };
            assert_eq!(edu["edu_type"], "m.device_list_update");
            let content = &edu["content"];
            assert_eq!(content["user_id"], user.as_str());
            let at = content["stream_id"].as_i64().unwrap();
            let before = db.previous_device_change(user, at).await.unwrap();
            assert_eq!(content["prev_id"], json!(Vec::from_iter(before)));
            let device = content["device_id"].as_str().unwrap().to_owned();
            told.push((device, content["deleted"] == true));
        }
        told
    };
    let heard = |devices: &[(&str, bool)]| -> Vec<_> {
        devices.iter().map(|(device, deleted)| ((*device).to_owned(), *deleted)).collect()
    };
    let upload = |device: &str| DehydratedDeviceUpload {
        user_id: user.to_owned(),
        device_id: device.into(),
        display_name: None,
        device_data: json!({}),
        device_keys: json!({ "device_id": device }),
        one_time_keys: Vec::new(),
        fallback_keys: Vec::new(),
        news: KeyNews {
            device: Some(device.into()),
            edu: json!({
                "edu_type": "m.device_list_update",
                "content": { "user_id": user, "device_id": device },
            }),
            servers: servers.to_vec(),
        },
    };
    let last = async || Some(db.max_device_list_stream_id().await.unwrap());

    assert_eq!(db.delete_dehydrated_device(user, &servers).await.unwrap(), None);
    let first = db.replace_dehydrated_device(upload("D1")).await.unwrap().unwrap();
    assert_eq!((first.removed, first.at), (None, last().await));
    assert_eq!(told().await, heard(&[("D1", false)]));
    let same = db.replace_dehydrated_device(upload("D1")).await.unwrap().unwrap();
    assert_eq!((same.removed, same.at), (None, None));
    let second = db.replace_dehydrated_device(upload("D2")).await.unwrap().unwrap();
    assert_eq!((second.removed, second.at), (Some("D1".into()), last().await));
    let mut expected = vec![("D1", false), ("D1", true), ("D2", false)];
    assert_eq!(told().await, heard(&expected));
    let deleted = db.delete_dehydrated_device(user, &servers).await.unwrap().unwrap();
    assert_eq!((deleted.removed, deleted.at), (Some("D2".into()), last().await));
    expected.push(("D2", true));
    assert_eq!(told().await, heard(&expected));
    assert_eq!(db.dehydrated_device(user).await.unwrap(), None);
    assert_eq!(db.list_devices(user).await.unwrap().len(), 0);
    assert_eq!(db.all_device_keys(user).await.unwrap().len(), 0);
    assert_eq!(db.delete_dehydrated_device(user, &servers).await.unwrap(), None);

    // Of several devices the server is told once. It sees that it missed the others.
    let (address, now) = ("leaver@example.org", now_ts());
    let expires = now + 300_000;
    let reset = async || {
        assert!(db.put_email_reset(address, "reset", expires).await.unwrap());
        assert!(db.claim_email_reset("reset", now).await.unwrap().is_some());
        db.finish_email_reset(user, "reset", "hash", now, &servers).await.unwrap().unwrap()
    };
    assert!(db.put_email_verification(user, address, "verify", expires).await.unwrap());
    assert!(db.confirm_email_address(user, address, "verify", now).await.unwrap());
    let none = reset().await;
    assert_eq!((none.deleted_devices, none.at), (Vec::new(), None));
    let add = async |device: &str| {
        db.create_device(user, device.into(), None).await.unwrap();
        db.set_device_keys(user, device.into(), &json!({})).await.unwrap();
        db.add_key_signature(user, device, user, "ed25519:X", "sig").await.unwrap();
    };
    add("ONE").await;
    add("TWO").await;
    let start = last().await.unwrap();
    let both = reset().await;
    let at = both.at.unwrap();
    assert_eq!(Some(at), last().await);
    let other = db.previous_device_change(user, at).await.unwrap().unwrap();
    assert!(start < other && other < at);
    let mut gone = both.deleted_devices.clone();
    expected.push((both.deleted_devices.last().unwrap().as_str(), true));
    assert_eq!(told().await, heard(&expected));
    for device in &gone {
        assert_eq!(db.key_signatures(user, device.as_str()).await.unwrap().len(), 0);
    }
    gone.sort();
    assert_eq!(gone, ["ONE", "TWO"]);

    // The same with devices by name. What is not there has no news, and what is left of a device
    // that went without its keys has.
    for device in ["ONE", "TWO", "THREE"] {
        add(device).await;
    }
    let one: [OwnedDeviceId; 2] = ["ONE".into(), "NONE".into()];
    let gone = db.delete_devices(user, &one, &servers).await.unwrap();
    assert_eq!((gone.devices, gone.at), (vec!["ONE".into()], last().await));
    expected.push(("ONE", true));
    let gone = db.delete_devices(user, &one, &servers).await.unwrap();
    assert_eq!((gone.devices, gone.at), (Vec::new(), None));
    db.set_device_keys(user, device_id!("ONE"), &json!({})).await.unwrap();
    let gone = db.delete_devices(user, &one, &servers).await.unwrap();
    assert_eq!((gone.devices, gone.at), (vec!["ONE".into()], last().await));
    expected.push(("ONE", true));
    assert_eq!(told().await, heard(&expected));

    // All but one, and then that one with its account.
    let how = SignOut { keep_device: Some("TWO".into()), new_password: None };
    let gone = db.sign_out(user, &how, &servers).await.unwrap();
    assert_eq!((gone.devices, gone.at), (vec!["THREE".into()], last().await));
    expected.push(("THREE", true));
    assert_eq!(told().await, heard(&expected));
    let left = async || {
        let keys = db.all_device_keys(user).await.unwrap().into_iter().map(|(device, _)| device);
        let devices = db.list_devices(user).await.unwrap().into_iter().map(|d| d.device_id);
        let mut signed = Vec::new();
        for device in ["ONE", "TWO", "THREE"] {
            if !db.key_signatures(user, device).await.unwrap().is_empty() {
                signed.push(OwnedDeviceId::from(device));
            }
        }
        (keys.collect::<Vec<_>>(), devices.collect::<Vec<_>>(), signed)
    };
    let two = || vec![OwnedDeviceId::from("TWO")];
    assert_eq!(left().await, (two(), two(), two()));
    let gone = db.deactivate_account(user, false, &servers).await.unwrap();
    assert_eq!((gone.devices, gone.at), (two(), last().await));
    expected.push(("TWO", true));
    assert_eq!(told().await, heard(&expected));
    let gone = db.deactivate_account(user, false, &servers).await.unwrap();
    assert_eq!((gone.devices, gone.at), (Vec::new(), None));
}

// What stays of the keys of a device: when a key is given out, when the device goes, and when it
// went without them.
async fn check_device_keys(db: &dyn asaroton_store::Store) {
    use asaroton_store::{NewUser, OneTimeKeyRow, UserKeysChange};
    use ruma::{device_id, user_id};
    use serde_json::json;

    let (ann, far) = (user_id!("@ann:here.test"), user_id!("@far:there.test"));
    let (phone, gone) = (device_id!("PHONE"), device_id!("GONE"));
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
    // Of a longer name, from before there was a limit, the beginning is read.
    let name = "É".repeat(asaroton_store::MAX_DISPLAY_NAME_CHARS);
    db.create_device(ann, phone, Some(&format!("{name}É"))).await.unwrap();
    let mut read = db.list_devices(ann).await.unwrap();
    read.extend(db.get_device(ann, phone).await.unwrap());
    let read: Vec<_> = read.into_iter().map(|device| device.display_name).collect();
    assert!(read == [Some(name.clone()), Some(name)], "{read:?}");
    let key = |id: &str| OneTimeKeyRow {
        algorithm: "signed_curve25519".into(),
        key_id: id.into(),
        key: json!({ "key": id }),
    };
    let left = async || {
        let counts = db.count_one_time_keys(ann, phone).await.unwrap();
        counts.iter().map(|(_, n)| *n).sum::<i64>()
    };
    let claim = async || {
        let key = db.claim_one_time_key(ann, phone, "signed_curve25519").await.unwrap();
        key.map(|key| key.key_id)
    };

    // The same upload once more does not bring back what was given out.
    let batch = [key("A"), key("B")];
    db.add_one_time_keys(ann, phone, &batch).await.unwrap();
    let first = claim().await.unwrap();
    db.add_one_time_keys(ann, phone, &batch).await.unwrap();
    assert_eq!(left().await, 1);
    let second = claim().await.unwrap();
    assert_ne!(first, second);
    assert_eq!((left().await, claim().await), (0, None));
    // Nor does the same fallback key count as unused again; another one does.
    let unused = async || db.unused_fallback_algorithms(ann, phone).await.unwrap().len();
    db.set_fallback_keys(ann, phone, &[key("F")]).await.unwrap();
    assert_eq!(unused().await, 1);
    assert_eq!(claim().await.as_deref(), Some("F"));
    db.set_fallback_keys(ann, phone, &[key("F")]).await.unwrap();
    assert_eq!(unused().await, 0);
    db.set_fallback_keys(ann, phone, &[key("G")]).await.unwrap();
    assert_eq!(unused().await, 1);

    // A device that went without its keys is found. One of another server has no device here.
    for (user, device) in [(ann, phone), (ann, gone), (far, gone)] {
        db.set_device_keys(user, device, &json!({ "keys": {} })).await.unwrap();
        db.add_key_signature(user, device.as_str(), user, "ed25519:X", "sig").await.unwrap();
    }
    db.add_key_signature(ann, "master", far, "ed25519:X", "sig").await.unwrap();
    assert_eq!(db.keys_without_device().await.unwrap(), [(ann.to_owned(), gone.to_owned())]);
    db.delete_device_keys(ann, gone).await.unwrap();
    assert_eq!(db.keys_without_device().await.unwrap().len(), 0);
    let signatures = async |user, key| db.key_signatures(user, key).await.unwrap().len();
    assert_eq!(signatures(ann, "GONE").await, 0);
    assert_eq!((signatures(ann, "PHONE").await, signatures(far, "GONE").await), (1, 1));
    let unsigned = UserKeysChange {
        unsigned: vec!["master".into()],
        ..UserKeysChange::default()
    };
    db.change_user_keys(ann, &unsigned).await.unwrap();
    assert_eq!((signatures(ann, "master").await, signatures(ann, "PHONE").await), (0, 1));

    // Removed keys are forgotten altogether: the next device of that name may use the same IDs.
    db.delete_device_keys(ann, phone).await.unwrap();
    db.add_one_time_keys(ann, phone, &batch).await.unwrap();
    assert_eq!(left().await, 2);
    // Nothing is left of the keys of an account that is closed.
    db.set_device_keys(ann, phone, &json!({ "keys": {} })).await.unwrap();
    db.deactivate_account(ann, false, &[]).await.unwrap();
    assert_eq!(left().await, 0);
    assert_eq!(db.get_device_keys(ann, phone).await.unwrap(), None);
}

// Of what waits for a server that has been away for long, the newest change of each user's devices
// and of their cross-signing keys stays, and the to-device messages that are not that old.
async fn check_queue_of_dead_server(db: &dyn asaroton_store::Store) {
    use asaroton_store::{DestinationState, OutboxKind};
    use ruma::server_name;
    use serde_json::json;

    let away = server_name!("away.test");
    let edu = |kind: &str, user: &str, n: u32| json!({ "edu_type": kind, "content": { "user_id": user, "n": n } });
    let (devices, keys) = ("m.device_list_update", "m.signing_key_update");
    for edu in [
        edu(devices, "@ann:here.test", 1),
        edu(keys, "@ann:here.test", 2),
        edu(devices, "@ben:here.test", 3),
        edu("m.typing", "@ann:here.test", 4),
        edu(devices, "@ann:here.test", 5),
        edu(keys, "@ann:here.test", 6),
        edu("m.direct_to_device", "@ann:here.test", 7),
        edu("m.direct_to_device", "@ann:here.test", 8),
    ] {
        db.enqueue_edu(&[away.to_owned()], &edu).await.unwrap();
    }
    let state = DestinationState { failure_ts: Some(1), ..DestinationState::default() };
    db.set_destination_state(away, &state).await.unwrap();
    let now = asaroton_store::now_ts();
    for (failing_since, expected) in [(2, vec![3, 5, 6, 7, 8]), (now + 60_000, vec![3, 5, 6])] {
        for _ in 0..2 {
            db.prune_dead_outbox(failing_since).await.unwrap();
            let queued = db.outbox_for(away, 50, 50, &[]).await.unwrap();
            let left: Vec<_> = queued
                .into_iter()
                .filter_map(|item| match item.kind {
                    OutboxKind::Edu(edu) => edu["content"]["n"].as_u64(),
                    OutboxKind::Pdu(_) => None,
                })
                .collect();
            assert_eq!(left, expected);
        }
    }
}
