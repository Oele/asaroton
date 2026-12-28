async fn check_push_ignore(
    store: &dyn asaroton_store::Store,
    sent: &asaroton_store::Pusher,
    event: &ruma::EventId,
    recipient: asaroton_store::PushRecipient,
    sender: &ruma::UserId,
) -> asaroton_store::Result<()> {
    let user = &sent.user_id;
    let kind = "m.ignored_user_list";
    assert!(store.push_is_current(sent, event, recipient).await?);
    // Only keys in the ignored_users object count, irrespective of their value.
    for (ignored, deliver) in [
        (json!([sender]), true),
        (json!(sender), true),
        (
            json!({"@push.sender:example.net": {}, "@push.Sender:example.org": {}}),
            true,
        ),
        (json!({(sender.as_str()): {}}), false),
        (json!({}), true),
        (json!({(sender.as_str()): null}), false),
    ] {
        store
            .set_account_data(user, None, kind, &json!({"ignored_users": ignored}))
            .await?;
        assert_eq!(
            store.push_is_current(sent, event, recipient).await?,
            deliver,
            "{recipient:?} with ignored_users {ignored}"
        );
    }
    assert!(store.delete_account_data(user, None, kind).await?.is_some());
    assert!(store.push_is_current(sent, event, recipient).await?);
    Ok(())
}

async fn check_push_lock(
    store: &dyn asaroton_store::Store,
    sent: &asaroton_store::Pusher,
    event: &ruma::EventId,
    recipient: asaroton_store::PushRecipient,
) -> asaroton_store::Result<()> {
    let user = &sent.user_id;
    assert!(store.push_is_current(sent, event, recipient).await?);
    store.set_locked(user, true).await?;
    assert!(!store.push_is_current(sent, event, recipient).await?);
    assert_eq!(store.pushers(user).await?, std::slice::from_ref(sent));
    store.set_locked(user, false).await?;
    assert!(store.push_is_current(sent, event, recipient).await?);

    // Suspended users can still read messages.
    store.set_suspended(user, true).await?;
    assert!(store.push_is_current(sent, event, recipient).await?);
    store.set_suspended(user, false).await
}

async fn check_device_pusher_removal(
    store: &dyn asaroton_store::Store,
    unbound: &asaroton_store::Pusher,
    event: &ruma::EventId,
) -> asaroton_store::Result<()> {
    use asaroton_store::{PushRecipient::Joined, Pusher};

    let user = &unbound.user_id;
    let other = user_id!("@other-push:example.org");
    let phone = ruma::device_id!("PHONE");
    let tablet = ruma::device_id!("phone");
    let spaced = ruma::device_id!("PHONE ");
    store
        .create_user(asaroton_store::NewUser {
            user_id: other.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await?;
    for device in [phone, tablet, spaced] {
        store.create_device(user, device, None).await?;
    }
    store.create_device(other, phone, None).await?;
    let bound = |key: &str, device: &ruma::DeviceId| Pusher {
        pushkey: key.into(),
        device_id: Some(device.to_string()),
        access_token: Some("already-revoked".into()),
        ..unbound.clone()
    };
    let active = bound("active", phone);
    let disabled = Pusher {
        enabled: false,
        ..bound("disabled", phone)
    };
    let mail = Pusher {
        kind: "email".into(),
        ..bound("mail", phone)
    };
    let unrelated = Pusher {
        user_id: other.to_owned(),
        ..active.clone()
    };
    let moved = bound("moved", tablet);
    let trailing = bound("trailing", spaced);
    for p in [&active, &disabled, &mail, &unrelated, &trailing] {
        store.set_pusher(p.clone()).await?;
    }
    // The same app and key moved to a different device before logout.
    store.set_pusher(bound("moved", phone)).await?;
    store.set_pusher(moved.clone()).await?;
    assert!(store.push_is_current(&active, event, Joined).await?);
    assert!(store.pushers(user).await?.contains(&disabled));
    store.delete_devices(user, &[phone.to_owned()], &[]).await?;
    // A write authenticated before deletion must neither revive the phone
    // nor replace a registration that has already moved to another device.
    for late in [active.clone(), bound("moved", phone)] {
        assert!(matches!(
            store.set_pusher(late).await,
            Err(asaroton_store::Error::NotFound("device"))
        ));
    }
    assert!(!store.push_is_current(&active, event, Joined).await?);
    let remaining = store.pushers(user).await?;
    assert_eq!(remaining.len(), 4);
    assert!(remaining.contains(&mail));
    for survivor in [unbound, &moved, &trailing] {
        assert!(remaining.contains(survivor));
        assert!(store.push_is_current(survivor, event, Joined).await?);
    }
    assert_eq!(
        store.pushers(other).await?,
        std::slice::from_ref(&unrelated)
    );
    for p in [&moved, &trailing, &unrelated, &mail] {
        assert!(store.delete_pusher_if_unchanged(p).await?);
    }
    Ok(())
}

async fn check_pusher_rejection(store: &dyn asaroton_store::Store) -> asaroton_store::Result<()> {
    use asaroton_store::PushRecipient::{Invitee, Joined};

    type Change = (&'static str, fn(&mut asaroton_store::Pusher));

    let room = ruma::room_id!("!push-rejection:example.org");
    let other_room = ruma::room_id!("!other:example.org");
    let sender = user_id!("@push.sender:example.org");
    let version = ruma::RoomVersionId::V10;
    let rules = asaroton_core::room_version::rules(&version)?;
    let signer = asaroton_core::SigningKey::from_seed(&[0x25; 32], "push")?;
    for target in [room, other_room] {
        assert!(
            store
                .create_room(asaroton_store::RoomInfo {
                    room_id: target.to_owned(),
                    room_version: version.clone(),
                    creator: Some(sender.to_owned()),
                    is_public: false,
                    created_ts: 1,
                })
                .await?
        );
    }
    let message = asaroton_core::builder::PduBuilder::new(
        sender.to_owned(),
        ruma::events::TimelineEventType::RoomMessage,
    )
    .room_id(room.to_owned())
    .content(&json!({"msgtype":"m.text","body":"queued notification"}))?
    .build(&rules, &signer, ruma::server_name!("example.org"))?;
    let id = message.event_id();
    store
        .persist_event(asaroton_store::PersistEvent {
            pdu: message.clone(),
            state: asaroton_store::EventState::New {
                prev: None,
                delta: vec![],
            },
            current_state_delta: None,
            forward_extremities: None,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
        })
        .await?;

    let user = user_id!("@push-rejection:example.org");
    store
        .create_user(asaroton_store::NewUser {
            user_id: user.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await?;
    let sent = asaroton_store::Pusher {
        enabled: true,
        device_id: None,
        user_id: user.to_owned(),
        app_id: "org.example.chat".into(),
        pushkey: "phone".into(),
        kind: "http".into(),
        app_display_name: "Client".into(),
        device_display_name: "Phone".into(),
        profile_tag: None,
        lang: "nl".into(),
        data: json!({"url":"https://example.org/push","metadata":[1,2,null]}),
        access_token: None,
    };

    let invite = |stream_ordering, outlier| Invitee {
        stream_ordering,
        outlier,
    };
    let mut first_invite = None;
    store.set_pusher(sent.clone()).await?;
    assert!(!store.push_is_current(&sent, id, Joined).await?);
    assert!(store.push_is_current(&sent, id, invite(0, true)).await?);
    assert!(!store.push_is_current(&sent, id, invite(0, false)).await?);
    // Neither room-specific data nor another user's global list affects this recipient.
    let ignored = json!({"ignored_users": {(sender.as_str()): {}}});
    store
        .set_account_data(user, Some(room), "m.ignored_user_list", &ignored)
        .await?;
    store
        .set_account_data(sender, None, "m.ignored_user_list", &ignored)
        .await?;
    for (target, member, membership, name, expected) in [
        (room, sender, "join", "Sender", false),
        (other_room, user, "join", "Elsewhere", false),
        (room, user, "invite", "Invited", false),
        (room, user, "invite", "Replacement", false),
        (room, user, "JOIN", "Wrong case", false),
        (room, user, "join", "First", true),
        (room, user, "join", "Renamed", true),
        (room, user, "leave", "Left", false),
        (room, user, "join", "Returned", true),
    ] {
        let author = if membership == "invite" {
            sender
        } else {
            member
        };
        let pdu = asaroton_core::builder::PduBuilder::new(
            author.to_owned(),
            ruma::events::TimelineEventType::RoomMember,
        )
        .room_id(target.to_owned())
        .state_key(member.as_str())
        .content(&json!({"membership": membership, "displayname": name}))?
        .build(&rules, &signer, ruma::server_name!("example.org"))?;
        let (ty, key) = pdu.state_tuple().unwrap();
        let delta = vec![((ty, key.to_owned()), pdu.event_id().to_owned())];
        let persisted = store
            .persist_event(asaroton_store::PersistEvent {
                pdu,
                state: asaroton_store::EventState::New {
                    prev: None,
                    delta: delta.clone(),
                },
                current_state_delta: Some(asaroton_store::CurrentStateDelta {
                    upsert: delta,
                    remove: vec![],
                    left: vec![],
                }),
                forward_extremities: None,
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
            })
            .await?;
        assert_eq!(
            store.push_is_current(&sent, id, Joined).await?,
            expected,
            "{name}"
        );
        if target != room || member != user {
            // Only an outlier may precede the recipient's first membership.
            assert!(store.push_is_current(&sent, id, invite(0, true)).await?);
            assert!(!store.push_is_current(&sent, id, invite(0, false)).await?);
        }
        if membership != "invite" {
            continue;
        }
        let Some(old) = &first_invite else {
            let recipient = invite(persisted.stream_ordering, false);
            check_push_lock(store, &sent, &persisted.event_id, recipient).await?;
            check_push_ignore(store, &sent, &persisted.event_id, recipient, sender).await?;
            first_invite = Some(persisted.event_id);
            continue;
        };
        let at = persisted.stream_ordering;
        let current = &persisted.event_id;
        for outlier in [false, true] {
            // Promotion can change the position without changing the invite ID.
            for queued in [at - 1, at] {
                let recipient = invite(queued, outlier);
                assert!(store.push_is_current(&sent, current, recipient).await?);
            }
            // A different invite supersedes all but strictly newer outliers.
            for (queued, pending) in [(at - 1, false), (at, false), (at + 1, outlier)] {
                let recipient = invite(queued, outlier);
                assert_eq!(
                    store.push_is_current(&sent, old, recipient).await?,
                    pending,
                    "{recipient:?} against replacement at {at}"
                );
            }
        }
        let mut changed = sent.clone();
        changed.lang = "en".into();
        store.set_pusher(changed).await?;
        let recipient = invite(at, false);
        assert!(!store.push_is_current(&sent, current, recipient).await?);
        store.set_pusher(sent.clone()).await?;
    }
    check_push_lock(store, &sent, id, Joined).await?;
    check_push_ignore(store, &sent, id, Joined, sender).await?;
    // An account of the server itself does not count there.
    store
        .create_user(asaroton_store::NewUser {
            user_id: sender.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await?;
    store
        .set_account_data(user, None, "m.ignored_user_list", &ignored)
        .await?;
    assert!(!store.push_is_current(&sent, id, Joined).await?);
    let mark = format!("{}test", asaroton_store::SERVERS_OWN);
    assert!(store.mark_servers_own(sender, &mark).await?);
    assert!(store.push_is_current(&sent, id, Joined).await?);
    store
        .delete_account_data(user, None, "m.ignored_user_list")
        .await?;
    assert!(store.delete_pusher_if_unchanged(&sent).await?);

    store
        .create_device(user, ruma::device_id!("TABLET"), None)
        .await?;
    // The same key can be registered again before the gateway answers.
    // Vary one field at a time so no other comparison can hide a missing one.
    let changes: &[Change] = &[
        ("url", |p| p.data["url"] = json!("https://example.org/new")),
        ("metadata", |p| p.data["metadata"][0] = json!(2)),
        ("token", |p| p.access_token = Some("new".into())),
        ("device", |p| p.device_id = Some("TABLET".into())),
        ("profile", |p| p.profile_tag = Some("work".into())),
        ("enabled", |p| p.enabled = false),
        ("kind", |p| p.kind = "email".into()),
        ("app name", |p| p.app_display_name = "client".into()),
        ("device name", |p| p.device_display_name = "Phone ".into()),
        ("language", |p| p.lang = "en".into()),
    ];
    for (field, change) in changes {
        assert!(!store.push_is_current(&sent, id, Joined).await?, "{field}");
        store.set_pusher(sent.clone()).await?;
        assert!(store.push_is_current(&sent, id, Joined).await?, "{field}");
        let mut current = sent.clone();
        change(&mut current);
        store.set_pusher(current.clone()).await?;
        assert!(!store.push_is_current(&sent, id, Joined).await?, "{field}");
        assert!(
            store.push_is_current(&current, id, Joined).await?,
            "{field}"
        );
        assert!(!store.delete_pusher_if_unchanged(&sent).await?, "{field}");
        assert!(
            store.pushers(user).await? == std::slice::from_ref(&current),
            "{field}"
        );
        assert!(store.delete_pusher_if_unchanged(&current).await?, "{field}");
        assert!(
            !store.push_is_current(&current, id, Joined).await?,
            "{field}"
        );
        assert_eq!(store.pushers(user).await?, Vec::new(), "{field}");
    }

    // A user can have several keys for one app, or reuse a key in another app.
    store.set_pusher(sent.clone()).await?;
    let mut other_key = sent.clone();
    other_key.pushkey = "tablet".into();
    let mut other_app = sent.clone();
    other_app.app_id = "org.example.other".into();
    for other in [&other_key, &other_app] {
        assert!(!store.push_is_current(other, id, Joined).await?);
        store.set_pusher(other.clone()).await?;
        assert!(store.push_is_current(other, id, Joined).await?);
        assert!(store.push_is_current(&sent, id, Joined).await?);
    }

    // If two replies reject an unchanged registration, only one removes it.
    let (a, b) = tokio::join!(
        store.delete_pusher_if_unchanged(&sent),
        store.delete_pusher_if_unchanged(&sent)
    );
    assert_ne!(a?, b?);
    assert!(!store.delete_pusher_if_unchanged(&sent).await?);
    assert!(!store.push_is_current(&sent, id, Joined).await?);
    for other in [&other_key, &other_app] {
        assert!(store.push_is_current(other, id, Joined).await?);
        assert!(store.delete_pusher_if_unchanged(other).await?);
    }

    store.set_pusher(sent.clone()).await?;
    check_device_pusher_removal(store, &sent, id).await?;

    // Keep the registration fixed while only the event's availability changes.
    let recipients = [Joined, invite(i64::MAX, true)];
    for recipient in recipients {
        assert!(
            !store
                .push_is_current(&sent, ruma::event_id!("$missing"), recipient)
                .await?
        );
        assert!(store.push_is_current(&sent, id, recipient).await?);
    }
    let redacted = asaroton_core::redaction::redact_pdu(&message, &rules, None)?;
    store.redact_event(id, &redacted).await?;
    for recipient in recipients {
        assert!(!store.push_is_current(&sent, id, recipient).await?);
    }
    assert!(store.delete_pusher_if_unchanged(&sent).await?);
    assert_eq!(store.pushers(user).await?, Vec::new());
    Ok(())
}
