//! What a kept list does with the updates that come in, against a real store, and how long a
//! server that does not answer is left alone.

use asaroton_store::PostgresStore;
use ruma::{server_name, user_id};

use super::{
    list::{MOST_BYTES, MOST_DEVICES, usable},
    *,
};
use crate::{FederationConfig, join::resident_tests::config};

#[test]
fn requests_that_fail_in_one_outage_count_once() {
    let reach = DeviceLists::default().reach(server_name!("other.test"));
    let rest = || reach.rests.lock().map(|(_, rest)| rest);
    let asked = Instant::now();
    for _ in 0..REQUESTS_PER_SERVER {
        reach.note(asked, false);
    }
    assert_eq!(rest(), Some(REST.0));
    // Made during the rest, because a client needs it.
    reach.note(Instant::now(), false);
    assert_eq!(rest(), Some(REST.0));
    assert!(reach.rests());
    // Each time the rest is over, and the server still does not answer.
    for minutes in [2, 4, 8, 16, 32, 60, 60] {
        reach.rests.lock().as_mut().unwrap().0 = Instant::now();
        reach.note(Instant::now(), false);
        assert_eq!(rest(), Some(Duration::from_mins(minutes)));
    }
    reach.note(asked, true);
    assert_eq!(rest(), None);
}

#[test]
fn a_device_is_taken_whatever_its_name() {
    let named = |outside: Option<&str>, inside: &str| {
        let mut keys = keys("D", 40);
        keys["unsigned"] = json!({ "device_display_name": inside, "other": 1 });
        usable(user(), Some("D"), outside, &keys).unwrap()["unsigned"].take()
    };
    let is = |name: &str| json!({ "device_display_name": name });
    let longest = "É".repeat(asaroton_store::MAX_DISPLAY_NAME_CHARS);
    assert_eq!(named(None, &longest), is(&longest));
    for longer in [format!("{longest}x"), longest.repeat(1000)] {
        assert_eq!(named(None, &longer), is(&longest));
        assert_eq!(named(Some(&longer), "short"), is(&longest));
    }
    assert_eq!(named(None, "Ann's\0 phone"), is("Ann's phone"));
}

/// A server with the list of [`user`] as an older build kept it, which has `devices` in it.
struct Kept {
    fed: Arc<Federation>,
    last: i64,
}

fn user() -> &'static UserId {
    user_id!("@bob:other.test")
}

fn keys(device: &str, padding: usize) -> Value {
    json!({
        "user_id": user(), "device_id": device, "algorithms": ["m.olm"], "signatures": {},
        "keys": { format!("ed25519:{device}"): "k".repeat(padding) },
    })
}

impl Kept {
    async fn new(pool: sqlx::PgPool, devices: usize) -> Self {
        let services =
            asaroton_service::Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
                .await
                .unwrap();
        let fed = Federation::new(services, FederationConfig::default()).unwrap();
        let device = |n| (format!("D{n}").into(), Some(keys(&format!("D{n}"), 40)));
        let of_user = [
            (
                NOTE,
                json!({ "stream_id": 1, "applied": null, "shared_since": 1 }),
            ),
            (MASTER, json!({ "keys": { "ed25519:M": "M" } })),
        ];
        let change = UserKeysChange {
            devices: (0..devices).map(device).collect(),
            of_user: of_user.map(|(t, k)| (t.to_owned(), Some(k))).into(),
            ..UserKeysChange::default()
        };
        let store = &fed.services.store;
        store.change_user_keys(user(), &change).await.unwrap();
        Self { fed, last: 1 }
    }

    /// An update that names `prev` as the one before it.
    async fn update(&mut self, prev: i64, device: &str, says: Value) {
        self.last = prev + 1;
        let mut content = json!({
            "user_id": user(), "device_id": device, "stream_id": self.last, "prev_id": [prev],
        });
        content
            .as_object_mut()
            .unwrap()
            .extend(says.as_object().unwrap().clone());
        let content = serde_json::from_value(content).unwrap();
        self.fed
            .device_list_update(user().server_name(), content)
            .await
            .unwrap();
    }

    async fn set(&mut self, device: &str, padding: usize) {
        let says = json!({ "keys": keys(device, padding) });
        self.update(self.last, device, says).await;
    }

    async fn remove(&mut self, device: &str) {
        self.update(self.last, device, json!({ "deleted": true }))
            .await;
    }

    /// How large the list is, if it is still one. What is noted of that is right.
    async fn size(&self) -> Option<Size> {
        let rows = self.fed.keys_held(user()).await.unwrap();
        assert!(rows.of_user.contains_key(MASTER));
        let Some((note, list)) = kept(&rows) else {
            assert!(
                rows.devices.is_empty(),
                "{} devices are left",
                rows.devices.len()
            );
            return None;
        };
        assert_eq!(note.size, Some(list.size()));
        note.size
    }
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_list_that_gets_too_many_devices_is_given_up(pool: sqlx::PgPool) {
    let mut bob = Kept::new(pool, MOST_DEVICES - 1).await;
    let devices = async |bob: &Kept| bob.size().await.map(|size| size.devices);
    bob.set("NEW1", 40).await;
    assert_eq!(devices(&bob).await, Some(MOST_DEVICES));
    // One that is there already, and one in the place of another.
    bob.set("D7", 50).await;
    bob.remove("D8").await;
    bob.remove("D8").await;
    bob.set("NEW2", 40).await;
    assert_eq!(devices(&bob).await, Some(MOST_DEVICES));
    bob.set("NEW3", 40).await;
    assert_eq!(devices(&bob).await, None);
    // And stays so.
    bob.set("NEW4", 40).await;
    assert_eq!(devices(&bob).await, None);
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_list_that_gets_too_many_bytes_is_given_up(pool: sqlx::PgPool) {
    const LARGE: usize = 15_000;
    let mut bob = Kept::new(pool, 3).await;
    let (mut held, mut n) = (0, 0);
    while held + LARGE + 200 <= MOST_BYTES {
        bob.set(&format!("L{n}"), LARGE).await;
        held = bob.size().await.unwrap().bytes;
        n += 1;
    }
    // The place of one that shrinks is there for another.
    bob.set("L0", 40).await;
    bob.set("MORE", LARGE).await;
    assert!(bob.size().await.is_some());
    bob.set("L0", LARGE).await;
    assert_eq!(bob.size().await, None);
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_list_that_nobody_follows_is_given_up(pool: sqlx::PgPool) {
    // Nobody here is in a room with bob.
    let mut bob = Kept::new(pool, 3).await;
    bob.set("NEXT", 40).await;
    assert_eq!(bob.size().await.unwrap().devices, 4);
    bob.update(100, "GAP", json!({ "keys": keys("GAP", 40) }))
        .await;
    assert_eq!(bob.size().await, None);
}
