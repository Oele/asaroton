use ruma::user_id;

use super::*;

fn keys(of: &str) -> Value {
    json!({ "keys": { "ed25519:A": of } })
}

fn list(devices: &[(&str, &str)]) -> List {
    List {
        devices: devices
            .iter()
            .map(|(d, k)| (OwnedDeviceId::from(*d), keys(k)))
            .collect(),
        master: Some(keys("master")),
        self_signing: None,
    }
}

fn note(stream_id: impl Into<Option<i64>>, applied: impl Into<Option<i64>>) -> Note {
    Note {
        stream_id: stream_id.into(),
        applied: applied.into(),
        shared_since: 1,
        size: None,
    }
}

fn update(device: &str, id: i64, prev: &[i64], content: Content) -> Update {
    Update::Device {
        device: device.into(),
        id,
        prev: prev.to_vec(),
        content,
    }
}

fn new_keys(of: &str) -> Content {
    Content::Keys(keys(of))
}

#[test]
fn an_update_is_applied_only_when_every_one_before_it_is_held() {
    let held = list(&[("A", "a")]);
    let at =
        |note: &Note, id, prev: &[i64]| place(note, &held, &update("A", id, prev, new_keys("b")));
    // Part of the list as it was fetched, by its number or an older one.
    assert_eq!(at(&note(10, None), 11, &[10]), Placed::Next);
    assert_eq!(at(&note(10, None), 11, &[4]), Placed::Next);
    // Applied since.
    assert_eq!(at(&note(10, 12), 13, &[12]), Placed::Next);
    assert_eq!(at(&note(10, 12), 13, &[10]), Placed::Next);
    // One is missing, or it may be.
    assert_eq!(at(&note(10, None), 12, &[11]), Placed::Changed);
    assert_eq!(at(&note(10, 12), 14, &[11]), Placed::Changed);
    assert_eq!(at(&note(10, 12), 14, &[12, 13]), Placed::Changed);
    assert_eq!(at(&note(10, None), 11, &[]), Placed::Changed);
    // A list that came without a number.
    assert_eq!(at(&note(None, None), 11, &[10]), Placed::Changed);
}

#[test]
fn an_update_that_says_what_is_held_changes_nothing() {
    let held = list(&[("A", "a")]);
    let at = |update| place(&note(10, 12), &held, &update);
    assert_eq!(at(update("A", 9, &[8], new_keys("a"))), Placed::Known);
    assert_eq!(at(update("A", 12, &[10], new_keys("a"))), Placed::Known);
    // Announced again when a user joins a room.
    assert_eq!(at(update("A", 7, &[], new_keys("a"))), Placed::Known);
    assert_eq!(at(update("B", 9, &[8], Content::Deleted)), Placed::Known);
    // With a gap before it, something else is missing.
    assert_eq!(at(update("A", 20, &[19], new_keys("a"))), Placed::Unclear);
    // An old number with something new: late, or the server counts from the start again.
    assert_eq!(at(update("A", 9, &[8], new_keys("b"))), Placed::Unclear);
    assert_eq!(at(update("A", 9, &[8], Content::Deleted)), Placed::Unclear);
}

#[test]
fn an_update_without_keys_can_mean_that_anything_changed() {
    let held = list(&[("A", "a")]);
    let at = |update| place(&note(10, None), &held, &update);
    // The next one, about a device that has none.
    assert_eq!(at(update("B", 11, &[10], Content::Nothing)), Placed::Next);
    assert_eq!(at(update("B", 9, &[8], Content::Nothing)), Placed::Known);
    // Some servers send this for every change, always with the same number.
    assert_eq!(
        at(update("dummy", 1, &[], Content::Nothing)),
        Placed::Unclear
    );
    assert_eq!(
        at(update("dummy", 11, &[], Content::Nothing)),
        Placed::Unclear
    );
    assert_eq!(
        at(update("A", 11, &[10], Content::Nothing)),
        Placed::Unclear
    );
    // Nothing of an update that cannot be used is taken in.
    for id in [9, 11] {
        assert_eq!(
            at(update("A", id, &[id - 1], Content::Unusable)),
            Placed::Unclear
        );
    }
}

#[test]
fn signing_keys_are_compared_as_they_have_no_number() {
    let held = list(&[]);
    let at = |master: Option<Value>, self_signing: Option<Value>| {
        let update = Update::SigningKeys {
            master,
            self_signing,
        };
        place(&note(10, None), &held, &update)
    };
    assert_eq!(at(Some(keys("master")), None), Placed::Known);
    assert_eq!(at(Some(keys("other")), None), Placed::Changed);
    assert_eq!(at(Some(keys("master")), Some(keys("new"))), Placed::Changed);
    assert_eq!(at(None, None), Placed::Unclear);
}

#[test]
fn updates_from_around_a_fetch_are_settled_with_its_answer() {
    let settled = |stream_id: Option<i64>, open: &[(Update, bool)]| {
        let (mut note, mut list) = (note(stream_id, None), list(&[("A", "a")]));
        settle(&mut note, &mut list, open).then_some((note, list))
    };
    let new = |id, prev: &[i64]| update("A", id, prev, new_keys("b"));
    // The number says that it is in there.
    assert_eq!(
        settled(Some(10), &[(new(10, &[9]), false)]),
        Some((note(10, None), list(&[("A", "a")])))
    );
    // It follows on the answer, and so does the one after it.
    let both = [
        (new(11, &[10]), false),
        (update("B", 12, &[11], new_keys("x")), false),
    ];
    assert_eq!(
        settled(Some(10), &both),
        Some((note(10, 12), list(&[("A", "b"), ("B", "x")])))
    );
    // The other server answered from a copy that lags behind.
    assert_eq!(
        settled(Some(10), &[(new(11, &[10]), true)]),
        Some((note(10, 11), list(&[("A", "b")])))
    );
    assert_eq!(settled(Some(10), &[(new(12, &[11]), true)]), None);
    // One is missing between them.
    assert_eq!(settled(Some(10), &[(new(12, &[11]), false)]), None);
    // Without a number, all that counts is whether it came before the request.
    assert_eq!(settled(None, &[(new(12, &[11]), false)]), None);
    assert!(settled(None, &[(new(12, &[11]), true)]).is_some());
    let dummy = update("dummy", 1, &[], Content::Nothing);
    assert_eq!(settled(Some(10), &[(dummy.clone(), false)]), None);
    assert!(settled(Some(10), &[(dummy, true)]).is_some());
}

#[test]
fn a_list_is_read_without_what_is_not_that_users() {
    let user = user_id!("@anna:example.org");
    let good = json!({ "user_id": user, "device_id": "GOOD", "algorithms": ["m.olm"],
        "keys": { "ed25519:GOOD": "k" }, "signatures": { user: { "ed25519:GOOD": "s" } } });
    let with = |field: &str, value: Value| {
        let mut keys = good.clone();
        keys[field] = value;
        keys
    };
    let answer = json!({
        "user_id": user, "stream_id": 5,
        "devices": [
            { "device_id": "GOOD", "keys": good, "device_display_name": "Phone" },
            { "device_id": "BARE", "keys": { "device_keys": {} } },
            { "device_id": "KEYLESS", "device_display_name": "No keys" },
            { "device_id": "OTHER_DEVICE", "keys": good },
            { "device_id": "GOOD2", "keys": with("user_id", json!("@anna:other.org")) },
            { "device_id": "GOOD3", "keys": "text" },
            { "device_id": "GOOD4", "keys": { "keys": ["k"] } },
            { "device_id": "GOOD5", "keys": { "keys": { "ed25519:GOOD5": "k\0" } } },
            { "device_id": "GOOD6", "keys": { "keys": { "ed25519:GOOD6": "k".repeat(20_000) } } },
            { "device_id": "GOOD7", "keys": { "keys": {}, "number": 1e18 } },
            { "keys": good },
        ],
        "master_key": { "user_id": "@bea:example.org", "keys": { "ed25519:M": "M" } },
        "self_signing_key": { "user_id": user, "keys": { "ed25519:S": "S" } },
    });
    let (stream_id, list) = List::from_devices(user, &answer).unwrap();
    assert_eq!(stream_id, Some(5));
    let ids: Vec<_> = list.devices.keys().map(ToString::to_string).collect();
    assert_eq!(ids, ["BARE", "GOOD"]);
    assert_eq!(
        list.devices[&OwnedDeviceId::from("GOOD")],
        with("unsigned", json!({ "device_display_name": "Phone" }))
    );
    assert_eq!(list.master, None);
    assert!(list.self_signing.is_some());

    assert!(List::from_devices(user_id!("@bea:example.org"), &answer).is_none());
    assert!(List::from_devices(user, &json!({ "stream_id": 5 })).is_none());
}

#[test]
fn only_what_differs_is_written() {
    let held = list(&[("A", "a"), ("B", "b"), ("C", "c")]);
    let mut rows = UserKeys::default();
    let first = difference(&rows, &held, &note(10, None)).unwrap();
    assert!(changes_keys(&first));
    for (device, keys) in first.devices {
        rows.devices.insert(device, keys.unwrap());
    }
    for (key_type, key) in first.of_user {
        rows.of_user.insert(key_type, key.unwrap());
    }
    assert_eq!(kept(&rows), Some((note(10, None), held.clone())));

    assert_eq!(
        difference(&rows, &held, &note(10, None)).unwrap(),
        UserKeysChange::default()
    );
    let only_note = difference(&rows, &held, &note(10, 11)).unwrap();
    assert!(!changes_keys(&only_note) && only_note.of_user.len() == 1);

    let mut other = list(&[("A", "a"), ("B", "new")]);
    other.master = None;
    let change = difference(&rows, &other, &note(10, None)).unwrap();
    assert_eq!(
        change.devices.into_iter().collect::<Vec<_>>(),
        [("B".into(), Some(keys("new"))), ("C".into(), None)]
    );
    assert_eq!(
        change.of_user.into_iter().collect::<Vec<_>>(),
        [(MASTER.to_owned(), None)]
    );

    // Rows that no list is based on are left from updates.
    rows.of_user.remove(NOTE);
    assert_eq!(kept(&rows), None);
}
