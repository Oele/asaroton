//! What a join asks of other servers comes to an end (tracker #694).

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use asaroton_service::Services;
use asaroton_store::PostgresStore;
use ruma::{OwnedEventId, OwnedServerName, RoomVersionId, room_id};
use tokio::net::TcpListener;

use super::resident_tests::config;
use crate::{Federation, FederationConfig};

/// A server that takes connections and says nothing, and how many it took.
pub(crate) async fn silent_server() -> (OwnedServerName, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let asked = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&asked);
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::Relaxed);
            open.push(stream);
        }
    });
    (OwnedServerName::try_from(address).unwrap(), asked)
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_server_that_says_nothing_is_not_waited_for_without_end(pool: sqlx::PgPool) {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    let (silent, asked) = silent_server().await;
    let config = FederationConfig {
        insecure_http_servers: vec![silent.clone()],
        ..Default::default()
    };
    let fed = Federation::new(services, config).unwrap();
    let id = |n| OwnedEventId::try_from(format!("$event{n}")).unwrap();
    let wanted: HashSet<OwnedEventId> = (0..20).map(id).collect();
    let rules = asaroton_core::room_version::rules(&RoomVersionId::V11).unwrap();
    let start = Instant::now();
    let until = start + Duration::from_secs(1);
    let room = room_id!("!room:remote.test");
    let given = HashMap::new();
    let asking = fed.ask_for_lacking(&silent, room, &rules, wanted.clone(), &given, until);
    let (had, not_had) = asking.await.unwrap();
    assert_eq!(had, [] as [asaroton_core::Pdu; 0]);
    assert_eq!(not_had, wanted);
    assert!(start.elapsed() < Duration::from_secs(10));
    assert_eq!(asked.load(Ordering::Relaxed), 1);
}
