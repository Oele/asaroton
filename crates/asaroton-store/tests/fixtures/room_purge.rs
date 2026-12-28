//! What goes with the events of a purge and what stays, the same on `PostgreSQL` and `SQLite`. For
//! `MySQL`, where the tables have keys of their own, `directory_and_purge_survive_reopen` has it.
use asaroton_store::{OldHistory, OutboxKind, Store};
use ruma::{event_id, room_id, server_name};
use serde_json::{Value, json};

/// The rows of `room_purge.sql` that are about the event that goes with the history.
const OF_OLD: &[&str] = &[
    "events WHERE event_id = '$old'",
    "event_edges WHERE event_id = '$old'",
    "event_auth WHERE event_id = '$old'",
    "missing_events WHERE referenced_by = '$old'",
    "event_txn_ids WHERE txn_id IN ('send:alpha', 'event:$old')",
    "event_delay_ids WHERE event_id = '$old'",
    "sticky_events WHERE event_id = '$old'",
    "soft_failed_sticky WHERE event_id = '$old'",
    "receipts WHERE '$old' IN (event_id, thread_id)",
    "thread_subscriptions WHERE thread_root = '$old'",
];

/// The rows of a room, `!alpha:x` or `!beta:x`, and how many `!beta:x` has.
const OF_ROOM: &[(&str, i64)] = &[
    ("rooms WHERE room_id = '{}'", 1),
    ("events WHERE room_id = '{}'", 2),
    ("state_groups WHERE room_id = '{}'", 1),
    ("room_memberships WHERE room_id = '{}'", 1),
    ("room_aliases WHERE room_id = '{}'", 1),
    ("missing_events WHERE room_id = '{}'", 1),
    ("forward_extremities WHERE room_id = '{}'", 1),
    ("receipts WHERE room_id = '{}'", 1),
    ("account_data WHERE room_id = '{}'", 1),
    ("invite_state WHERE room_id = '{}'", 1),
    ("thread_subscriptions WHERE room_id = '{}'", 1),
    ("sticky_events WHERE room_id = '{}'", 1),
    ("soft_failed_sticky WHERE room_id = '{}'", 1),
];

pub(crate) async fn check(db: &dyn Store, count: impl AsyncFn(String) -> i64) {
    let (alpha, beta) = (room_id!("!alpha:x"), room_id!("!beta:x"));
    let there = server_name!("remote.test").to_owned();
    let count = async |rows: &str| count(format!("SELECT count(*) FROM {rows}")).await;
    let typing = |room| json!({"edu_type":"m.typing","content":{"room_id":room,"user_id":"@a:x"}});
    let receipts = |content: Value| json!({"edu_type":"m.receipt","content":content});
    let of_beta = json!({"m.read":{"@a:x":{"event_ids":["$m"]}}});
    let queue = async || {
        let queued = db.outbox_for(&there, 99, 99, &[]).await.unwrap();
        let ids: Vec<i64> = queued.iter().map(|item| item.id).collect();
        let kinds: Vec<OutboxKind> = queued.into_iter().map(|item| item.kind).collect();
        (ids, kinds)
    };
    let to = std::slice::from_ref(&there);
    for event in [event_id!("$old"), event_id!("$m"), event_id!("$tip")] {
        db.enqueue_pdu(to, event).await.unwrap();
    }
    for room in [alpha, beta] {
        db.enqueue_edu(to, &typing(room)).await.unwrap();
    }
    let both = json!({
        "!alpha:x":{"m.read":{
            "@a:x":{"event_ids":["$old","$tip"]},
            "@b:x":{"event_ids":["$keep"],"data":{"thread_id":"$old"}},
        }},
        "!beta:x":of_beta,
    });
    let only_old = json!({"!alpha:x":{"m.read":{"@a:x":{"event_ids":["$old"]}}}});
    for content in [both, only_old] {
        db.enqueue_edu(to, &receipts(content)).await.unwrap();
    }
    let (before, _) = queue().await;

    let gone = db.purge_history(alpha, &OldHistory::before(8)).await;
    assert_eq!(gone.unwrap(), 1);
    for rows in OF_OLD {
        assert_eq!(count(rows).await, 0, "{rows}");
    }
    // The transaction ID that `$m` was sent with is the text `$old`.
    assert_eq!(count("event_txn_ids").await, 2);
    let (ids, kinds) = queue().await;
    let pdu = |id: &ruma::EventId| OutboxKind::Pdu(id.to_owned());
    let left = json!({"!alpha:x":{"m.read":{"@a:x":{"event_ids":["$tip"]}}},"!beta:x":of_beta});
    assert_eq!(
        kinds,
        [
            pdu(event_id!("$m")),
            pdu(event_id!("$tip")),
            OutboxKind::Edu(typing(alpha)),
            OutboxKind::Edu(typing(beta)),
            OutboxKind::Edu(receipts(left)),
        ]
    );
    assert!(ids[4] > before[6], "not the ID of the one that was sent");

    db.purge_room(alpha).await.unwrap();
    for (rows, of_beta) in OF_ROOM {
        assert_eq!(count(&rows.replace("{}", "!alpha:x")).await, 0, "{rows}");
        let there = count(&rows.replace("{}", "!beta:x")).await;
        assert_eq!(there, *of_beta, "{rows}");
    }
    for rows in ["event_edges", "event_auth", "event_delay_ids"] {
        assert_eq!(count(rows).await, 1, "{rows}");
    }
    assert_eq!(count("event_txn_ids").await, 2);
    let (again, kinds) = queue().await;
    let kept = json!({"pdu":"{}","room_id":"!alpha:x","user_id":null});
    let kept = json!({"edu_type":asaroton_store::KEPT_PDU,"content":kept});
    assert_eq!(
        kinds,
        [
            pdu(event_id!("$m")),
            OutboxKind::Edu(kept),
            OutboxKind::Edu(typing(beta)),
            OutboxKind::Edu(receipts(json!({"!beta:x":of_beta}))),
        ]
    );
    assert!(again[3] > ids[4], "nor this time");
}
