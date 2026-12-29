async fn check_initial_signing_key(store: &dyn asaroton_store::KeyStore) {
    let retired = LocalSigningKey {
        key_id: "ed25519:retired".try_into().unwrap(),
        seed_b64: "retired seed".into(),
        created_ts: 1,
        expired_ts: Some(2),
    };
    store.add_local_signing_key(retired.clone()).await.unwrap();
    assert!(
        !store
            .try_initialize_local_signing_key(&retired.key_id, "replacement", 3)
            .await
            .unwrap()
    );

    let candidate = |id: &str| LocalSigningKey {
        key_id: id.try_into().unwrap(),
        seed_b64: format!("seed for {id}"),
        created_ts: 4,
        expired_ts: None,
    };
    let a = candidate("ed25519:a");
    let b = candidate("ed25519:b");
    let (a_won, b_won) = tokio::join!(
        store.try_initialize_local_signing_key(&a.key_id, &a.seed_b64, a.created_ts),
        store.try_initialize_local_signing_key(&b.key_id, &b.seed_b64, b.created_ts)
    );
    let a_won = a_won.unwrap();
    assert_ne!(a_won, b_won.unwrap());
    let winner = if a_won { a } else { b };
    assert_eq!(
        store.local_signing_keys().await.unwrap(),
        [retired.clone(), winner.clone()]
    );

    // Of the same time, in the order of the bytes of their IDs.
    let [second, first] = ["ed25519:imported", "ed25519:Imported"].map(|id| LocalSigningKey {
        created_ts: 5,
        ..candidate(id)
    });
    for key in [&second, &first] {
        store.add_local_signing_key(key.clone()).await.unwrap();
    }
    assert_eq!(
        store.local_signing_keys().await.unwrap(),
        [retired, winner, first, second]
    );
}
