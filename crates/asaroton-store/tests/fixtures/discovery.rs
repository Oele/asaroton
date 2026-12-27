// Where servers were found is forgotten once it has run out, on every database alike.
async fn check_prune_discovery(db: &dyn asaroton_store::FederationStore) {
    let found = |server: &ruma::ServerName, expires_ts| asaroton_store::DiscoveryEntry {
        server_name: server.to_owned(),
        host: format!("fed.{server}"),
        port: 8448,
        host_header: server.to_string(),
        tls_name: server.to_string(),
        expires_ts,
    };
    let old = found(ruma::server_name!("old.test"), 1000);
    let new = found(ruma::server_name!("new.test"), 1001);
    db.set_discovery(&old).await.unwrap();
    db.set_discovery(&new).await.unwrap();
    assert_eq!(db.prune_discovery(999).await.unwrap(), 0);
    assert_eq!(db.prune_discovery(1000).await.unwrap(), 1);
    assert_eq!(db.get_discovery(&old.server_name).await.unwrap(), None);
    assert_eq!(db.get_discovery(&new.server_name).await.unwrap(), Some(new));
    db.set_discovery(&old).await.unwrap();
    assert_eq!(db.get_discovery(&old.server_name).await.unwrap(), Some(old));
}
