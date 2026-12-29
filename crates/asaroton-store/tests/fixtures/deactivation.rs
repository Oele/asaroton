// What a deactivation leaves to be done, and what an erasure deletes, on every database alike.
async fn check_departures(db: &dyn asaroton_store::Store) {
    use asaroton_store::{
        BackupKey, NewPassword, NewUser, Pusher, Receipt, SignOut, SupportRead, SupportRequest,
        SupportUpdate, UnfinishedDeparture,
    };
    use ruma::{DeviceId, UserId, device_id, event_id, room_id, server_name, user_id};
    use serde_json::json;

    let (ann, bob) = (user_id!("@ann:here.test"), user_id!("@bob:here.test"));
    let phone = device_id!("PHONE");
    let tablet = device_id!("TABLET");
    let room = room_id!("!there:there.test");
    for user in [ann, bob] {
        db.create_user(NewUser {
            user_id: user.to_owned(),
            password_hash: Some("hash".into()),
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
        for device in [phone, tablet] {
            db.create_device(user, device, None).await.unwrap();
        }
    }

    // A password change keeps the pushers of its device, whatever their token is by now, and
    // one without a device by the token.
    let pusher = |user: &UserId, key: &str, device: Option<&str>, token: Option<&str>| Pusher {
        enabled: true,
        device_id: device.map(str::to_owned),
        user_id: user.to_owned(),
        app_id: "org.example".into(),
        pushkey: key.into(),
        kind: "http".into(),
        app_display_name: "Example".into(),
        device_display_name: "Phone".into(),
        profile_tag: None,
        lang: "en".into(),
        data: json!({"url": "https://push.example.org/_matrix/push/v1/notify"}),
        access_token: token.map(str::to_owned),
    };
    let keys = async |user: &UserId| {
        let pushers = db.pushers(user).await.unwrap();
        let mut keys: Vec<_> = pushers.into_iter().map(|p| p.pushkey).collect();
        keys.sort();
        keys
    };
    for user in [ann, bob] {
        for (key, device, token) in [
            ("a phone", Some("PHONE"), Some("before the refresh")),
            ("b other device", Some("TABLET"), Some("now")),
            ("c old", None, Some("now")),
            ("d old, other session", None, Some("other")),
            ("e old, no token", None, None),
            ("f old, token in capitals", None, Some("NOW")),
        ] {
            db.set_pusher(pusher(user, key, device, token)).await.unwrap();
        }
    }
    let new_password = async |keep: Option<&DeviceId>, token: Option<&str>| {
        let how = SignOut {
            keep_device: keep.map(ToOwned::to_owned),
            new_password: Some(NewPassword {
                hash: "new".into(),
                keep_token: token.map(str::to_owned),
            }),
        };
        db.sign_out(ann, &how, &[]).await.unwrap();
    };
    new_password(Some(phone), Some("now")).await;
    assert_eq!(keys(ann).await, ["a phone", "c old"]);
    new_password(Some(phone), None).await;
    assert_eq!(keys(ann).await, ["a phone"]);
    new_password(None, None).await;
    assert_eq!(keys(ann).await, [""; 0]);
    assert_eq!(keys(bob).await.len(), 6);

    // What there is to delete of each.
    for user in [ann, bob] {
        let version = db
            .create_backup_version(user, &json!({"algorithm": "m.x", "auth_data": {}}))
            .await
            .unwrap();
        let key = BackupKey {
            room_id: room.to_owned(),
            session_id: "session".into(),
            first_message_index: 0,
            forwarded_count: 0,
            is_verified: true,
            data: json!({"session_data": {"ciphertext": "c"}}),
        };
        db.put_backup_keys(user, &version, &[key]).await.unwrap();
        db.set_cross_signing_key(user, "master", &json!({"keys": {}})).await.unwrap();
        db.set_account_data(user, None, "m.direct", &json!({})).await.unwrap();
        for receipt_type in ["m.read", "m.read.private"] {
            db.set_receipt(Receipt {
                room_id: room.to_owned(),
                user_id: user.to_owned(),
                receipt_type: receipt_type.into(),
                thread_id: None,
                event_id: event_id!("$read").to_owned(),
                data: json!({"ts": 1}),
                stream_id: 0,
            })
            .await
            .unwrap();
        }
        db.subscribe_thread(user, room, event_id!("$thread"), false).await.unwrap();
        // The one is asked by the other.
        let operator = if user == ann { bob } else { ann };
        db.create_support_request(&SupportRequest {
            request_id: format!("for {user}"),
            account_id: user.to_string(),
            operator_id: operator.to_string(),
            operator_session: "session".into(),
            reason: "no messages".into(),
            phase: "pending".into(),
            requested_ts: 1,
            expires_ts: 100,
            decided_ts: None,
            issued_ts: None,
            closed_ts: None,
            closed_by: None,
        })
        .await
        .unwrap();
        let request = format!("for {user}");
        for change in [SupportUpdate::Approve, SupportUpdate::Issue("digest")] {
            assert!(db.update_support_request(&request, change, 2).await.unwrap());
        }
        let read = SupportRead {
            read_ts: 3,
            operation: "devices".into(),
            room_id: None,
        };
        assert!(db.record_support_read(&request, "digest", &read).await.unwrap());
    }
    // Receipts, whether there is a subscription, requests for support and what was read for them.
    let traces = async |user: &UserId| {
        let subscription = db.get_thread_subscription(user, room, event_id!("$thread"));
        (
            db.user_receipts(room, user).await.unwrap().len(),
            subscription.await.unwrap().is_some(),
            db.account_support_requests(user.as_str()).await.unwrap().len(),
            db.support_reads(&format!("for {user}")).await.unwrap().len(),
        )
    };
    for (target, signer) in [(ann, bob), (bob, ann), (bob, bob)] {
        db.add_key_signature(target, "master", signer, "key", "signature").await.unwrap();
    }

    // Without an erasure nothing is erased, and the account's rooms are still to be left.
    assert_eq!(db.unfinished_departures().await.unwrap(), []);
    for user in [ann, bob] {
        db.deactivate_account(user, false, &[]).await.unwrap();
        assert_eq!(keys(user).await, [""; 0]);
    }
    let unfinished = async || -> Vec<UnfinishedDeparture> {
        let mut all = db.unfinished_departures().await.unwrap();
        all.sort_by(|a, b| a.user_id.cmp(&b.user_id));
        all
    };
    let first = unfinished().await;
    let told: Vec<_> = first.iter().map(|d| (d.user_id.as_ref(), d.erase)).collect();
    assert_eq!(told, [(ann, false), (bob, false)]);
    assert_eq!(db.erased_users().await.unwrap(), []);

    // Asked for once more with an erasure, before the first was finished.
    db.deactivate_account(ann, true, &[]).await.unwrap();
    let marked = db.erased_users().await.unwrap();
    assert_eq!(marked.iter().map(|e| &*e.user_id).collect::<Vec<_>>(), [ann]);
    db.departure_finished(&first[0]).await.unwrap();
    let second = unfinished().await;
    assert!(second[0].erase && second[0].since_ts >= first[0].since_ts);
    assert_eq!(second[1], first[1]);
    // The erasure stays asked for.
    db.deactivate_account(ann, false, &[]).await.unwrap();
    let last = unfinished().await;
    assert!(last[0].erase);
    assert_eq!(db.erased_users().await.unwrap(), marked);

    assert_eq!(traces(ann).await, (2, true, 1, 1));
    db.erase_account_data(ann).await.unwrap();
    assert_eq!(traces(ann).await, (0, false, 0, 0));
    assert_eq!(traces(bob).await, (2, true, 1, 1));
    assert!(db.get_backup_version(ann, None).await.unwrap().is_none());
    assert!(db.get_cross_signing_key(ann, "master").await.unwrap().is_none());
    assert_eq!(db.account_data_since(ann, 0).await.unwrap().len(), 0);
    assert_eq!(db.key_signatures(ann, "master").await.unwrap(), []);
    let signers = db.key_signatures(bob, "master").await.unwrap();
    assert_eq!(signers.iter().map(|s| &s.0).collect::<Vec<_>>(), [bob]);
    let kept = db.get_backup_version(bob, None).await.unwrap().unwrap();
    let kept = db.get_backup_keys(bob, &kept.version, None, None).await.unwrap();
    assert_eq!(kept.len(), 1);
    assert!(db.get_cross_signing_key(bob, "master").await.unwrap().is_some());
    db.departure_finished(&last[0]).await.unwrap();
    assert_eq!(unfinished().await, [first[1].clone()]);

    // Giving the account back ends it, and nothing of nobody is unfinished.
    db.set_deactivated(bob, false).await.unwrap();
    let nobody = user_id!("@nobody:here.test");
    db.deactivate_account(nobody, true, &[]).await.unwrap();
    assert_eq!(unfinished().await, []);
    assert_eq!(db.erased_users().await.unwrap(), marked);

    // The server that took a knock is known until an invitation takes its place.
    assert_eq!(db.knocked_via(room, bob).await.unwrap(), None);
    let there = server_name!("there.test:8448");
    db.set_invite_state(room, bob, &[json!({"n": 1})], Some(there)).await.unwrap();
    assert_eq!(db.knocked_via(room, bob).await.unwrap().as_deref(), Some(there));
    assert_eq!(db.knocked_via(room, ann).await.unwrap(), None);
    db.set_invite_state(room, bob, &[json!({"n": 2})], None).await.unwrap();
    assert_eq!(db.knocked_via(room, bob).await.unwrap(), None);
    assert_eq!(
        db.get_invite_state(room, bob).await.unwrap(),
        Some(vec![json!({"n": 2})])
    );
}
