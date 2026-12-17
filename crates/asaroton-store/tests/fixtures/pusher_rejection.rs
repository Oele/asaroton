async fn check_pusher_rejection(store: &dyn asaroton_store::Store) -> asaroton_store::Result<()> {
    type Change = (&'static str, fn(&mut asaroton_store::Pusher));

    let room = ruma::room_id!("!push-rejection:example.org");
    let sender = user_id!("@push-sender:example.org");
    let version = ruma::RoomVersionId::V10;
    let rules = asaroton_core::room_version::rules(&version)?;
    assert!(
        store
            .create_room(asaroton_store::RoomInfo {
                room_id: room.to_owned(),
                room_version: version,
                creator: Some(sender.to_owned()),
                is_public: false,
                created_ts: 1,
            })
            .await?
    );
    let message = asaroton_core::builder::PduBuilder::new(
        sender.to_owned(),
        ruma::events::TimelineEventType::RoomMessage,
    )
    .room_id(room.to_owned())
    .content(&json!({"msgtype":"m.text","body":"queued notification"}))?
    .build(
        &rules,
        &asaroton_core::SigningKey::from_seed(&[0x25; 32], "push")?,
        ruma::server_name!("example.org"),
    )?;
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
        assert!(!store.push_is_current(&sent, id).await?, "{field}");
        store.set_pusher(sent.clone()).await?;
        assert!(store.push_is_current(&sent, id).await?, "{field}");
        let mut current = sent.clone();
        change(&mut current);
        store.set_pusher(current.clone()).await?;
        assert!(!store.push_is_current(&sent, id).await?, "{field}");
        assert!(store.push_is_current(&current, id).await?, "{field}");
        assert!(!store.delete_pusher_if_unchanged(&sent).await?, "{field}");
        assert!(
            store.pushers(user).await? == std::slice::from_ref(&current),
            "{field}"
        );
        assert!(store.delete_pusher_if_unchanged(&current).await?, "{field}");
        assert!(!store.push_is_current(&current, id).await?, "{field}");
        assert!(store.pushers(user).await?.is_empty());
    }

    // A user can have several keys for one app, or reuse a key in another app.
    store.set_pusher(sent.clone()).await?;
    let mut other_key = sent.clone();
    other_key.pushkey = "tablet".into();
    let mut other_app = sent.clone();
    other_app.app_id = "org.example.other".into();
    for other in [&other_key, &other_app] {
        assert!(!store.push_is_current(other, id).await?);
        store.set_pusher(other.clone()).await?;
        assert!(store.push_is_current(other, id).await?);
        assert!(store.push_is_current(&sent, id).await?);
    }

    // If two replies reject an unchanged registration, only one removes it.
    let (a, b) = tokio::join!(
        store.delete_pusher_if_unchanged(&sent),
        store.delete_pusher_if_unchanged(&sent)
    );
    assert_ne!(a?, b?);
    assert!(!store.delete_pusher_if_unchanged(&sent).await?);
    assert!(!store.push_is_current(&sent, id).await?);
    for other in [&other_key, &other_app] {
        assert!(store.push_is_current(other, id).await?);
        assert!(store.delete_pusher_if_unchanged(other).await?);
    }

    // Keep the registration fixed while only the event's availability changes.
    store.set_pusher(sent.clone()).await?;
    assert!(
        !store
            .push_is_current(&sent, ruma::event_id!("$missing"))
            .await?
    );
    assert!(store.push_is_current(&sent, id).await?);
    let redacted = asaroton_core::redaction::redact_pdu(&message, &rules, None)?;
    store.redact_event(id, &redacted).await?;
    assert!(!store.push_is_current(&sent, id).await?);
    assert!(store.delete_pusher_if_unchanged(&sent).await?);
    assert!(store.pushers(user).await?.is_empty());
    Ok(())
}
