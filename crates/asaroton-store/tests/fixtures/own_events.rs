//! What this server owes the others: its events after a position of the stream, its sticky
//! events of a room among more of others, and what is queued when a room is removed, which takes
//! in no events after that. Every database has to say the same (tracker #564, #565, #571, #610,
//! #804, #805).
use asaroton_core::{
    Pdu, SigningKey,
    builder::PduBuilder,
    canonical, room_version,
    sticky::{Sticky, StickyMarker},
};
use asaroton_store::{
    DestinationPage, DestinationState, Error, EventState, KEPT_PDU, NewUser, OutboxKind,
    PersistEvent, RoomInfo, Store, now_ts,
};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedServerName, OwnedUserId, RoomId, RoomVersionId, ServerName,
    events::TimelineEventType, room_id, server_name, user_id,
};
use serde_json::json;

fn message(room: &RoomId, sender: &str, body: &str, now: i64) -> Pdu {
    PduBuilder::new(
        OwnedUserId::try_from(sender).unwrap(),
        TimelineEventType::RoomMessage,
    )
    .room_id(room.to_owned())
    .content(&json!({ "msgtype": "m.text", "body": body }))
    .unwrap()
    .origin_server_ts(MilliSecondsSinceUnixEpoch(now.try_into().unwrap()))
    .sticky(Sticky {
        marker: StickyMarker::Stable,
        duration_ms: 600_000,
    })
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        &SigningKey::from_seed(&[0x64; 32], "own").unwrap(),
        server_name!("here.test"),
    )
    .unwrap()
}

fn member(room: &RoomId, sender: &str, of: &str, membership: &str) -> Pdu {
    PduBuilder::new(
        OwnedUserId::try_from(sender).unwrap(),
        TimelineEventType::RoomMember,
    )
    .room_id(room.to_owned())
    .state_key(of)
    .content(&json!({ "membership": membership }))
    .unwrap()
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        &SigningKey::from_seed(&[0x64; 32], "own").unwrap(),
        server_name!("here.test"),
    )
    .unwrap()
}

/// A room with nothing in it, and the group of its state.
async fn open(db: &dyn Store, room: &RoomId) -> i64 {
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: None,
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    db.create_state_group(room, None, &Vec::new())
        .await
        .unwrap()
}

async fn send(db: &dyn Store, group: i64, to: &[OwnedServerName], pdu: &Pdu) {
    let saved = PersistEvent {
        pdu: pdu.clone(),
        state: EventState::Existing(group),
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    };
    db.persist_event(saved).await.unwrap();
    db.enqueue_pdu(to, pdu.event_id()).await.unwrap();
}

/// The row of a queued event after its room is gone.
fn kept(room: &RoomId, pdu: &Pdu, of: Option<&str>) -> OutboxKind {
    let pdu = canonical::to_string(&pdu.to_federation_json());
    let content = json!({ "pdu": pdu, "room_id": room, "user_id": of });
    OutboxKind::Edu(json!({ "edu_type": KEPT_PDU, "content": content }))
}

async fn queued(db: &dyn Store, server: &ServerName) -> Vec<OutboxKind> {
    let items = db.outbox_for(server, 100, 100, &[]).await.unwrap();
    items.into_iter().map(|item| item.kind).collect()
}

pub(crate) async fn check(db: &dyn Store, run: impl AsyncFn(&'static str)) {
    let (room, other) = (room_id!("!one:here.test"), room_id!("!two:here.test"));
    let (us, there) = (server_name!("here.test"), server_name!("there.test"));
    let now = now_ts();
    let mut groups = Vec::new();
    for id in [room, other] {
        groups.push(open(db, id).await);
    }
    let store = async |sender: &str, body: &str, soft_failed: bool| {
        let id = if body == "elsewhere" { other } else { room };
        let pdu = message(id, sender, body, now);
        let saved = db
            .persist_event(PersistEvent {
                pdu: pdu.clone(),
                state: EventState::Existing(groups[usize::from(id == other)]),
                soft_failed,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            })
            .await
            .unwrap();
        (pdu, saved.stream_ordering)
    };
    let (_, first) = store("@ann:here.test", "first", false).await;
    // Servers whose names end or begin as ours does.
    store("@bob:there.test", "not ours", false).await;
    store("@bob:nowhere.test", "not ours", false).await;
    store("@bob:here.test:8448", "not ours", false).await;
    store("@bob:HERE.test", "not ours", false).await;
    store("@ann:here.test", "failed", true).await;
    store("@ben:here.test", "elsewhere", false).await;
    let (last, at) = store("@ben:here.test", "last", false).await;

    let bodies = |events: Vec<asaroton_store::StoredEvent>| -> Vec<String> {
        let body = |e: &asaroton_store::StoredEvent| {
            serde_json::from_str::<serde_json::Value>(e.pdu.content().get()).unwrap()["body"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        events.iter().map(body).collect()
    };
    let after = async |from, received_by, limit| {
        let events = db.events_of_server(us, from, received_by, limit).await;
        bodies(events.unwrap())
    };
    let later = now_ts() + 1;
    assert_eq!(
        after(0, later, 10).await,
        ["first", "failed", "elsewhere", "last"]
    );
    assert_eq!(after(first, later, 2).await, ["elsewhere", "last"]);
    assert_eq!(after(first, later, 10).await[0], "failed");
    assert_eq!(after(at, later, 10).await, [""; 0]);
    assert_eq!(after(0, now - 1, 10).await, [""; 0]);

    let sticky = async |server, limit| {
        let events = db.sticky_events_of_server(room, now, server, limit).await;
        bodies(events.unwrap())
    };
    assert_eq!(sticky(us, 10).await, ["first", "last"]);
    assert_eq!(sticky(us, 1).await, ["first"]);
    assert_eq!(sticky(there, 10).await, ["not ours"]);
    let expired = db
        .sticky_events_of_server(room, now + 600_001, us, 10)
        .await;
    assert!(expired.unwrap().is_empty());

    // The room goes: what is queued of it is kept in its row, whole. An event of another room is
    // still read from its own place. (Rows that carry something come after those that do not.) Who
    // read the queue before that has the event too.
    let (elsewhere, _) = store("@ann:here.test", "elsewhere", false).await;
    let to = [there.to_owned()];
    db.enqueue_pdu(&to, last.event_id()).await.unwrap();
    db.enqueue_pdu(&to, elsewhere.event_id()).await.unwrap();
    let missing = message(other, "@ann:here.test", "never stored", now);
    db.enqueue_pdu(&to, missing.event_id()).await.unwrap();
    db.enqueue_edu(&to, &json!({})).await.unwrap();
    let mut before = db.outbox_for(there, 10, 10, &[]).await.unwrap();
    let with: Vec<_> = before.iter().map(|item| item.event.is_some()).collect();
    assert_eq!(with, [true, true, false, false]);
    let ids: Vec<_> = before.drain(2..).map(|item| item.id).collect();
    db.delete_outbox_items(&ids).await.unwrap();
    let read = before[0].event.clone().unwrap();
    assert_eq!(read.json, canonical::to_string(&last.to_federation_json()));
    assert_eq!((&*read.room_id, read.stream_ordering), (room, at));
    db.purge_room(room).await.unwrap();
    db.purge_room(room).await.unwrap();
    let rows = db.outbox_for(there, 10, 10, &[]).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], before[1]);
    assert_eq!(rows[1].id, before[0].id);
    assert_eq!(rows[1].kind, kept(room, &last, None));
    assert!(db.get_event(last.event_id()).await.unwrap().is_none());

    // What another server says of the room after that is not stored.
    let late = PersistEvent {
        pdu: message(room, "@bob:there.test", "late", now),
        state: EventState::Outlier,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    };
    let refused = db.persist_event(late.clone()).await;
    assert!(matches!(refused, Err(Error::NotFound("room"))));
    let refused = db.persist_events(vec![late]).await;
    assert!(matches!(refused, Err(Error::NotFound("room"))));

    leaves_wait(db).await;
    thinned_before_the_room_goes(db).await;
    given_up_with_time(db).await;
    deliveries_go_with_the_room(db, run).await;
}

/// The leaves of deleted rooms stay queued for a server that is down for long: nobody can give it
/// those later (tracker #701).
async fn leaves_wait(db: &dyn Store) {
    let servers = [server_name!("down.test"), server_name!("up.test")].map(ToOwned::to_owned);
    let day = 24 * 3600 * 1000;
    let now = now_ts();
    let failed = DestinationState {
        failure_ts: Some(now - 8 * day),
        ..Default::default()
    };
    let set = db.set_destination_state(&servers[0], &failed).await;
    set.unwrap();
    // From before the row said whose event it is.
    let old = |n: u32| {
        let pdu = format!(r#"{{"n":{n}}}"#);
        json!({ "edu_type": KEPT_PDU, "content": { "pdu": pdu } })
    };
    for n in [1, 2] {
        db.enqueue_edu(&servers, &old(n)).await.unwrap();
    }
    let mut expected = vec![OutboxKind::Edu(old(1)), OutboxKind::Edu(old(2))];
    for room in [room_id!("!four:here.test"), room_id!("!five:here.test")] {
        let group = open(db, room).await;
        let (ann, ben) = ("@ann:here.test", "@ben:here.test");
        // Ann puts Ben out, and then leaves herself.
        for (sender, of, body) in [
            (ann, Some(ann), "join"),
            (ben, Some(ben), "join"),
            (ben, None, "hello"),
            (ann, Some(ben), "leave"),
            (ann, Some(ann), "leave"),
            (ann, None, "not in time"),
        ] {
            let pdu = match of {
                None => message(room, sender, body, now),
                Some(of) => member(room, sender, of, body),
            };
            send(db, group, &servers, &pdu).await;
            if body == "leave" {
                expected.push(kept(room, &pdu, of));
            }
        }
        db.purge_room(room).await.unwrap();
    }
    let before = queued(db, &servers[1]).await;
    assert_eq!(before.len(), 2 + 2 * 6);
    assert_eq!(db.prune_dead_outbox(now - 7 * day).await.unwrap(), 2 * 4);
    assert_eq!(queued(db, &servers[0]).await, expected);
    assert_eq!(queued(db, &servers[1]).await, before);
    assert_eq!(db.prune_dead_outbox(now - 7 * day).await.unwrap(), 0);
}

/// The queue is thinned out after the users have left and before the room is gone: the leave of
/// each user of this server stays, and is there after that as well (tracker #804).
async fn thinned_before_the_room_goes(db: &dyn Store) {
    let down = [server_name!("down.test").to_owned()];
    let week_ago = now_ts() - 7 * 24 * 3600 * 1000;
    let room = room_id!("!six:here.test");
    let (ann, ben, far) = ("@ann:here.test", "@ben:here.test", "@far:there.test");
    for user in [user_id!("@ann:here.test"), user_id!("@ben:here.test")] {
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
    }
    let others = queued(db, &down[0]).await;
    let group = open(db, room).await;
    let of_ben = member(room, ben, ben, "leave");
    let of_ann = member(room, ann, ann, "leave");
    let last = message(room, ann, "not in time", week_ago);
    for pdu in [
        &member(room, ann, ann, "join"),
        &member(room, ben, ben, "join"),
        &member(room, ann, far, "invite"),
        &of_ben,
        &member(room, ann, far, "ban"),
        &of_ann,
        &last,
    ] {
        send(db, group, &down, pdu).await;
    }
    assert_eq!(db.prune_dead_outbox(week_ago).await.unwrap(), 4);
    let left = [&of_ben, &of_ann, &last].map(|pdu| OutboxKind::Pdu(pdu.event_id().to_owned()));
    assert_eq!(
        queued(db, &down[0]).await,
        [&left[..], &others[..]].concat()
    );
    assert_eq!(db.prune_dead_outbox(week_ago).await.unwrap(), 0);

    db.purge_room(room).await.unwrap();
    assert_eq!(db.prune_dead_outbox(week_ago).await.unwrap(), 1);
    let leaves = [
        kept(room, &of_ben, Some(ben)),
        kept(room, &of_ann, Some(ann)),
    ];
    assert_eq!(
        queued(db, &down[0]).await,
        [&others[..], &leaves[..]].concat()
    );
}

/// What waits of deleted rooms is given up with time, wherever it has to go, and nothing else is
/// (tracker #805).
async fn given_up_with_time(db: &dyn Store) {
    let servers = ["there.test", "down.test", "up.test"];
    let servers = servers.map(|name| OwnedServerName::try_from(name).unwrap());
    let other = json!({ "edu_type": "m.typing", "content": { "room_id": "!two:here.test" } });
    db.enqueue_edu(&servers, &other).await.unwrap();
    let mut before = Vec::new();
    for server in &servers {
        before.push(queued(db, server).await);
    }
    let of_a_deleted_room =
        |kind: &OutboxKind| matches!(kind, OutboxKind::Edu(edu) if edu["edu_type"] == KEPT_PDU);
    let old = before
        .iter()
        .flatten()
        .filter(|kind| of_a_deleted_room(kind));
    let old = old.count();
    assert!(
        before
            .iter()
            .all(|kinds| kinds.iter().any(of_a_deleted_room))
    );

    let a_day_ago = now_ts() - 24 * 3600 * 1000;
    assert_eq!(db.prune_kept_events(a_day_ago).await.unwrap(), 0);
    let gone = db.prune_kept_events(now_ts() + 60_000).await.unwrap();
    assert_eq!(usize::try_from(gone).unwrap(), old);
    for (server, mut kinds) in servers.iter().zip(before) {
        kinds.retain(|kind| !of_a_deleted_room(kind));
        assert_ne!(kinds, [] as [OutboxKind; 0]);
        assert_eq!(queued(db, server).await, kinds);
    }
}

/// Which events other servers have of a room is forgotten with it, and so is what was noted of a
/// room that is not here any more (tracker #805).
async fn deliveries_go_with_the_room(db: &dyn Store, run: impl AsyncFn(&'static str)) {
    let servers = [server_name!("there.test"), server_name!("up.test")];
    let (stays, goes) = (room_id!("!two:here.test"), room_id!("!seven:here.test"));
    let lost = [room_id!("!eight:here.test"), room_id!("!nine:here.test")];
    let page = DestinationPage {
        offset: 0,
        limit: 10,
        descending: false,
    };
    let known = async || {
        let mut known = Vec::new();
        for server in servers {
            let (rooms, total) = db.delivered_rooms(server, page).await.unwrap();
            assert_eq!(usize::try_from(total).unwrap(), rooms.len());
            known.push(rooms.into_iter().map(|r| r.room_id).collect::<Vec<_>>());
        }
        known
    };
    for room in [goes, lost[0], lost[1]] {
        open(db, room).await;
    }
    let rooms = [stays, goes, lost[0], lost[1]].map(|room| (room.to_owned(), 5));
    let rooms = std::collections::BTreeMap::from(rooms);
    for server in servers {
        let noted = db.acknowledge_transaction(server, &[], &rooms, 1).await;
        noted.unwrap();
    }
    db.purge_room(goes).await.unwrap();
    run("DELETE FROM rooms WHERE room_id IN ('!eight:here.test','!nine:here.test')").await;
    // An event was on its way when its room went.
    let noted = db.acknowledge_transaction(servers[0], &[], &rooms, 2).await;
    noted.unwrap();
    let (stays, lost) = (stays.as_str(), lost.map(RoomId::as_str));
    assert_eq!(known().await, [[lost[0], lost[1], stays]; 2]);

    assert_eq!(db.forget_deliveries(3).await.unwrap(), 3);
    assert_eq!(db.forget_deliveries(3).await.unwrap(), 1);
    assert_eq!(db.forget_deliveries(3).await.unwrap(), 0);
    assert_eq!(known().await, [[stays]; 2]);
}
