async fn check_pusher_rejection(
    store: &dyn asaroton_store::E2eeStore,
) -> asaroton_store::Result<()> {
    type Change = (&'static str, fn(&mut asaroton_store::Pusher));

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
        store.set_pusher(sent.clone()).await?;
        let mut current = sent.clone();
        change(&mut current);
        store.set_pusher(current.clone()).await?;
        assert!(!store.delete_pusher_if_unchanged(&sent).await?, "{field}");
        assert!(
            store.pushers(user).await? == std::slice::from_ref(&current),
            "{field}"
        );
        assert!(store.delete_pusher_if_unchanged(&current).await?, "{field}");
        assert!(store.pushers(user).await?.is_empty());
    }

    // If two replies reject an unchanged registration, only one removes it.
    store.set_pusher(sent.clone()).await?;
    let (a, b) = tokio::join!(
        store.delete_pusher_if_unchanged(&sent),
        store.delete_pusher_if_unchanged(&sent)
    );
    assert_ne!(a?, b?);
    assert!(!store.delete_pusher_if_unchanged(&sent).await?);
    assert!(store.pushers(user).await?.is_empty());
    Ok(())
}
