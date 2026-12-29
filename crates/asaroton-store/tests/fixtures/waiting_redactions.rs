//! Every database gets the same events and redactions through the store's own interface, in every
//! order, and has to come to the same end (tracker #461).
use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    CurrentStateDelta, DelayedEvent, Direction, Error, EventState, MediaHold, MediaInfo,
    OldHistory, PersistEvent, PersistedEvent, Receipt, RedactedThread, RedactionReach,
    RedactionRule, RoomInfo, SentAs, Store,
};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedRoomId, RoomId, RoomVersionId, UInt,
    events::{StateEventType, TimelineEventType},
    server_name, user_id,
};
use serde_json::{Value, json};

const LATER: RedactionRule = RedactionRule {
    reach: RedactionReach::Server,
    hold_back: true,
};

struct Room<'a> {
    db: &'a dyn Store,
    id: OwnedRoomId,
    group: i64,
}

impl<'a> Room<'a> {
    async fn new(db: &'a dyn Store, id: &str) -> Self {
        let id = RoomId::parse(id).unwrap();
        let info = RoomInfo {
            room_id: id.clone(),
            room_version: RoomVersionId::V11,
            creator: None,
            is_public: false,
            created_ts: 1,
        };
        assert!(db.create_room(info).await.unwrap());
        let group = db.create_state_group(&id, None, &Vec::new()).await.unwrap();
        Self { db, id, group }
    }

    /// A message, or a redaction right after the event it `redacts` (in the same room).
    fn build(&self, sender: &str, content: &Value, redacts: Option<&Pdu>) -> PersistEvent {
        let kind = match redacts {
            Some(_) => TimelineEventType::RoomRedaction,
            None => TimelineEventType::RoomMessage,
        };
        let mut builder = PduBuilder::new(sender.try_into().unwrap(), kind)
            .content(content)
            .unwrap();
        if let Some(target) = redacts {
            builder = builder.redacts(target.event_id().to_owned());
            if target.room_id() == self.id {
                builder = builder.prev_events([target.event_id().to_owned()]);
            }
        }
        self.sign(builder)
    }

    fn sign(&self, builder: PduBuilder) -> PersistEvent {
        let pdu = builder
            .room_id(self.id.clone())
            .origin_server_ts(MilliSecondsSinceUnixEpoch(UInt::from(1u32)))
            .build(
                &room_version::rules(&RoomVersionId::V11).unwrap(),
                &SigningKey::from_seed(&[46; 32], "redactions").unwrap(),
                server_name!("far.test"),
            )
            .unwrap();
        PersistEvent {
            pdu,
            state: EventState::Existing(self.group),
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        }
    }

    fn message(&self, sender: &str, body: &str) -> PersistEvent {
        self.build(sender, &json!({ "msgtype": "m.text", "body": body }), None)
    }

    /// The membership of someone who joins, as part of the room's state.
    fn join(&self, user: &str, name: &str) -> PersistEvent {
        let content = json!({ "membership": "join", "displayname": name,
            "avatar_url": "mxc://far.test/picture" });
        let builder = PduBuilder::new(user.try_into().unwrap(), TimelineEventType::RoomMember)
            .state_key(user)
            .content(&content)
            .unwrap();
        let mut event = self.sign(builder);
        let entry = (
            (StateEventType::RoomMember, user.to_owned()),
            event.pdu.event_id().to_owned(),
        );
        event.state = EventState::New {
            prev: Some(self.group),
            delta: vec![entry.clone()],
        };
        event.current_state_delta = Some(CurrentStateDelta {
            upsert: vec![entry],
            remove: Vec::new(),
            left: Vec::new(),
        });
        event
    }

    fn redaction(&self, sender: &str, target: &PersistEvent) -> PersistEvent {
        self.build(sender, &json!({}), Some(&target.pdu))
    }

    async fn put(&self, event: &PersistEvent) -> PersistedEvent {
        self.db.persist_event(event.clone()).await.unwrap()
    }

    async fn redact(&self, event: &PersistEvent, rule: RedactionRule) -> PersistedEvent {
        (self.db.persist_redaction(event.clone(), rule))
            .await
            .unwrap()
    }

    /// Whether the redaction is where clients find it.
    async fn shown(&self, event: &PersistEvent) -> bool {
        !self.stored(event).await.soft_failed
    }

    async fn stored(&self, event: &PersistEvent) -> asaroton_store::StoredEvent {
        let id = event.pdu.event_id();
        self.db.get_event(id).await.unwrap().unwrap()
    }

    /// By which event this one was redacted, after a look at whether it was altogether.
    async fn redacted_by(&self, event: &PersistEvent) -> Option<String> {
        redacted_by(&self.stored(event).await)
    }

    /// What a sync gets that has seen everything up to `after`.
    async fn news(&self, after: i64) -> Vec<String> {
        (self.db.events_after(after, 1000).await.unwrap().iter())
            .filter(|ev| ev.pdu.room_id() == self.id)
            .map(|ev| ev.event_id().to_string())
            .collect()
    }

    async fn position(&self) -> i64 {
        self.db.stream_positions().await.unwrap().events
    }
}

fn id(event: &PersistEvent) -> String {
    event.pdu.event_id().to_string()
}

fn redacted_by(stored: &asaroton_store::StoredEvent) -> Option<String> {
    let json = stored.pdu.to_client_json();
    let by = json["unsigned"]["redacted_because"]["event_id"]
        .as_str()
        .map(str::to_owned);
    assert_eq!(stored.redacted, by.is_some());
    assert_eq!(
        json["content"].get("body").is_none(),
        by.is_some(),
        "{json}"
    );
    by
}

pub(crate) async fn check(db: &dyn Store) {
    in_any_order(db).await;
    who_may(db).await;
    history(db).await;
    rejected(db).await;
    old_rooms(db).await;
    not_counted(db).await;
    side_by_side(db).await;
    members(db).await;
    purged(db).await;
    sent(db).await;
    delayed(db).await;
}

/// What waits for one event stays small, however often it is named, and nobody is in the way of a
/// redaction that reaches further (tracker #496). `filed` tells how many redactions wait for the
/// event with that ID.
pub(crate) async fn check_piles(db: &dyn Store, filed: impl AsyncFn(String) -> i64) {
    let room = Room::new(db, "!piles:far.test").await;
    let elsewhere = Room::new(db, "!piles:bad.test").await;
    let (all, server, sender) = (
        RedactionReach::Room,
        RedactionReach::Server,
        RedactionReach::Sender,
    );
    let rule = |reach| RedactionRule { reach, ..LATER };

    let message = room.message("@a:far.test", "not here yet");
    let mut redactions = Vec::new();
    for (n, (from, by, reach, waiting)) in [
        (&room, "@a:bad.test", server, 1),
        (&room, "@a:bad.test", server, 1),
        (&room, "@b:bad.test", server, 1),
        (&elsewhere, "@a:far.test", all, 2),
        (&elsewhere, "@a:far.test", server, 3),
        (&room, "@a:here.test", sender, 4),
        (&room, "@b:here.test", sender, 5),
        (&room, "@b:here.test", sender, 5),
        // These two are what the event is redacted by.
        (&room, "@b:far.test", server, 6),
        (&room, "@b:here.test", all, 7),
        // As good as those, so there is nothing left for them to do.
        (&room, "@a:far.test", server, 7),
        (&room, "@a:bad.test", all, 7),
    ]
    .into_iter()
    .enumerate()
    {
        let redaction = from.build(by, &json!({ "reason": n }), Some(&message.pdu));
        assert!(from.redact(&redaction, rule(reach)).await.held_back);
        assert_eq!(filed(id(&message)).await, waiting, "{n}");
        redactions.push(redaction);
    }
    let stored = room.put(&message).await;
    let released: Vec<_> = (stored.released.iter())
        .map(|(pdu, _)| pdu.event_id().to_string())
        .collect();
    assert_eq!(released, [id(&redactions[8]), id(&redactions[9])]);
    assert_eq!(room.redacted_by(&message).await, Some(released[0].clone()));
    assert_eq!(filed(id(&message)).await, 0);
    for (n, redaction) in redactions.iter().enumerate() {
        assert_eq!(room.shown(redaction).await, n == 8 || n == 9, "{n}");
    }

    // One that does not reach an event that is here never will.
    for rejected in [false, true] {
        let accepted = room.message("@a:far.test", &format!("here, {rejected}"));
        let mut message = accepted.clone();
        message.pdu = accepted.pdu.with_rejected(rejected);
        room.put(&message).await;
        for n in 0..3 {
            let redaction = room.redaction(&format!("@user{n}:bad.test"), &message);
            assert!(room.redact(&redaction, LATER).await.held_back);
            assert_eq!(filed(id(&message)).await, 0);
        }
        let valid = room.redaction("@a:far.test", &message);
        assert_eq!(room.redact(&valid, LATER).await.held_back, rejected);
        assert_eq!(filed(id(&message)).await, i64::from(rejected));
        if rejected {
            let again = room.redaction("@b:far.test", &message);
            assert!(room.redact(&again, LATER).await.held_back);
            assert_eq!(filed(id(&message)).await, 1);
            let ids = [accepted.pdu.event_id().to_owned()];
            assert_eq!(db.clear_rejected(&ids).await.unwrap(), (1, true));
            assert_eq!(filed(id(&message)).await, 0);
        }
        assert_eq!(room.redacted_by(&message).await, Some(id(&valid)));
    }
}

/// The content of a redacted event is gone from the database: at once, and where an earlier
/// version kept it, by the job that `migration` queues. `run` executes a statement, `read` one
/// that gives a text.
pub(crate) async fn check_forgotten(
    db: &dyn Store,
    migration: &str,
    run: impl AsyncFn(String),
    read: impl AsyncFn(String) -> Option<String>,
) {
    let room = Room::new(db, "!forget:far.test").await;
    let original = async |id: &str| {
        read(format!(
            "SELECT original_json FROM events WHERE event_id='{id}'"
        ))
        .await
    };
    let everything = async |id: &str| {
        let json = read(format!("SELECT json FROM events WHERE event_id='{id}'")).await;
        format!("{} {:?}", json.unwrap(), original(id).await)
    };
    let root = room.message("@ann:far.test", "the root");
    room.put(&root).await;
    let thread = root.pdu.event_id();
    let in_thread = json!({ "msgtype": "m.text", "body": "secret", "m.relates_to": {
        "rel_type": "m.thread", "event_id": thread, "is_falling_back": true,
        "m.in_reply_to": { "event_id": thread } } });
    let gone = [
        room.message("@ann:far.test", "secret"),
        room.build("@ann:far.test", &in_thread, None),
    ];
    for event in &gone {
        room.put(event).await;
        room.redact(&room.redaction("@ann:far.test", event), LATER)
            .await;
        let left = everything(&id(event)).await;
        assert!(!left.contains("secret"), "{left}");
    }
    let kept = [original(&id(&gone[0])).await, original(&id(&gone[1])).await];
    assert_eq!(kept[0].as_deref(), Some("{}"));
    assert_eq!(room.stored(&gone[0]).await.read_thread_root(), None);
    assert_eq!(
        room.stored(&gone[1]).await.read_thread_root().as_deref(),
        Some(thread)
    );

    // One that names no thread is in that of the event it was about, also when that is redacted.
    let about = |kind: TimelineEventType, rel_type: &str, target: &str| {
        let content = json!({ "m.relates_to": { "rel_type": rel_type, "event_id": target } });
        let builder = PduBuilder::new(user_id!("@ann:far.test").to_owned(), kind);
        room.sign(builder.content(&content).unwrap())
    };
    let likes = |target: &str| about(TimelineEventType::Reaction, "m.annotation", target);
    let mentions = |target: &str| about(TimelineEventType::RoomMessage, "m.reference", target);
    let there = RedactedThread::Of(thread.to_owned());
    let steps = {
        let one = mentions(&id(&gone[1]));
        let two = mentions(&id(&one));
        let three = mentions(&id(&two));
        [one, two, three]
    };
    let old = likes(&id(&root));
    let in_threads = [
        (likes(&id(&steps[1])), Some(there.clone())),
        (likes(&id(&steps[2])), Some(RedactedThread::Main)),
        (likes(&id(&steps[0])), Some(there.clone())),
        (likes(&id(&gone[0])), Some(RedactedThread::Main)),
        (likes("$notHere"), Some(RedactedThread::Main)),
        (likes(&id(&old)), None),
        // Only of a reaction is the main timeline noted.
        (mentions(&id(&root)), None),
    ];
    for event in steps.iter().chain([&old]) {
        room.put(event).await;
    }
    for (event, _) in &in_threads {
        room.put(event).await;
    }
    let redact = async |event: &PersistEvent| {
        room.redact(&room.redaction("@ann:far.test", event), LATER)
            .await;
        room.stored(event).await.redacted_thread
    };
    // As a reaction was left before its thread was kept.
    assert_eq!(redact(&old).await, Some(RedactedThread::Main));
    run(format!(
        "UPDATE events SET original_json='{{}}' WHERE event_id='{}'",
        id(&old)
    ))
    .await;
    for (event, expected) in &in_threads {
        assert_eq!(&redact(event).await, expected, "{}", id(event));
    }
    assert_eq!(redact(&steps[0]).await, Some(there));

    // A redaction that is redacted: its reason goes, also from the event it redacted, which
    // stays redacted.
    let target = room.message("@ann:far.test", "something");
    room.put(&target).await;
    let reason = json!({ "reason": "secret reason" });
    let redaction = room.build("@ann:far.test", &reason, Some(&target.pdu));
    room.redact(&redaction, LATER).await;
    assert!(everything(&id(&target)).await.contains("secret reason"));
    let other = room.message("@ann:far.test", "something else");
    room.put(&other).await;
    room.redact(&room.redaction("@ann:far.test", &other), LATER)
        .await;
    let untouched = everything(&id(&other)).await;
    room.redact(&room.redaction("@ann:far.test", &redaction), LATER)
        .await;
    for event in [&target, &redaction] {
        let left = everything(&id(event)).await;
        assert!(!left.contains("secret"), "{left}");
    }
    assert_eq!(
        redacted_by(&room.stored(&target).await),
        Some(id(&redaction))
    );
    assert_eq!(everything(&id(&other)).await, untouched);

    // As an earlier version left them, with more events in between than one batch reads, and one
    // from before position 0, as history of another server is.
    for n in 0..510 {
        room.put(&room.message("@ann:far.test", &format!("number {n}")))
            .await;
    }
    let last = room.message("@ann:far.test", "secret of the last");
    room.put(&last).await;
    room.redact(&room.redaction("@ann:far.test", &last), LATER)
        .await;
    let whole = asaroton_core::canonical::to_string(gone[1].pdu.raw());
    for (event, before) in [
        (&gone[0], "no JSON, but secret"),
        (&gone[1], whole.as_str()),
        (&last, "{\"content\":{\"body\":\"secret\"}}"),
    ] {
        let id = id(event);
        run(format!(
            "UPDATE events SET original_json='{before}' WHERE event_id='{id}'"
        ))
        .await;
        assert!(everything(&id).await.contains("secret"));
    }
    run(format!(
        "UPDATE events SET stream_ordering=-50000 WHERE event_id='{}'",
        id(&gone[0])
    ))
    .await;
    run("DELETE FROM background_jobs WHERE job_name='forget_redacted'".to_owned()).await;
    run(migration.to_owned()).await;

    db.set_background_enabled(false).await.unwrap();
    assert!(!db.forget_redacted_step().await.unwrap());
    db.set_background_enabled(true).await.unwrap();
    assert!(db.forget_redacted_step().await.unwrap());
    // The job has read up to here when this one moves out of its range, as an event does that
    // was not part of the room's history and now is.
    run(format!(
        "UPDATE events SET stream_ordering=stream_ordering+50000 WHERE event_id='{}'",
        id(&last)
    ))
    .await;
    // The second and last batch, the read of the whole table that finds it and the one that
    // finds nothing.
    for (step, still_there) in [(2, true), (3, false), (4, false)] {
        assert!(db.forget_redacted_step().await.unwrap(), "step {step}");
        let left = everything(&id(&last)).await.contains("secret");
        assert_eq!(left, still_there, "step {step}");
    }
    assert!(!db.forget_redacted_step().await.unwrap());
    assert_eq!(
        [original(&id(&gone[0])).await, original(&id(&gone[1])).await],
        kept
    );
    assert_eq!(original(&id(&last)).await.as_deref(), Some("{}"));
    assert_eq!(original(&id(&root)).await, None);
    for (event, expected) in &in_threads {
        assert_eq!(&room.stored(event).await.redacted_thread, expected);
    }
    assert!(room.stored(&last).await.redacted);
    assert!(everything(&id(&root)).await.contains("the root"));
    let jobs = db.background_jobs().await.unwrap();
    let job = (jobs.iter().find(|j| j.job_name == "forget_redacted")).unwrap();
    assert_eq!((job.phase.as_str(), job.repaired), ("complete", 3));

    // A job that is done elsewhere writes down itself how far it is.
    let look = async || {
        let jobs = db.background_jobs().await.unwrap();
        let mut jobs = jobs.into_iter();
        jobs.find(|j| j.job_name == "room_state_look").unwrap()
    };
    let mut job = look().await;
    assert_eq!((job.phase.as_str(), job.item_count), ("queued", 0));
    "active".clone_into(&mut job.phase);
    (job.cursor_pos, job.end_pos, job.elapsed_ms) = (3, 4, 5);
    (job.item_count, job.mismatches) = (2, 1);
    db.record_background_job(&job).await.unwrap();
    assert_eq!(look().await, job);
}

/// A file of `here.test`, as if somebody uploaded it at that time.
async fn upload(db: &dyn Store, id: &str, created_ts: i64) -> MediaInfo {
    let file = MediaInfo {
        server_name: server_name!("here.test").to_owned(),
        media_id: id.to_owned(),
        // What the server fetched itself, for a preview, is nobody's to delete.
        user_id: (id != "preview").then(|| user_id!("@ann:here.test").to_owned()),
        content_type: None,
        size: Some(1),
        upload_name: None,
        sha256: None,
        created_ts,
        uploaded_ts: Some(created_ts),
        quarantined: false,
    };
    db.create_media(&file).await.unwrap();
    file
}

/// Another caption for a picture is a second event with the file in it, which clients do not show
/// once the picture is redacted. Returns such a file, with its edit still on record.
async fn edited_files(db: &dyn Store, room: &Room<'_>) -> MediaInfo {
    const ANN: &str = "@ann:far.test";
    let hold = async |file: &MediaInfo| db.media_hold(file).await.unwrap();
    let picture = |id: &str| json!({ "msgtype": "m.image", "body": id, "url": format!("mxc://here.test/{id}") });
    let related = |id: &str, rel_type: &str, target: &PersistEvent| {
        let mut content = picture(id);
        content["m.new_content"] = picture(id);
        content["m.relates_to"] =
            json!({ "rel_type": rel_type, "event_id": target.pdu.event_id() });
        content
    };
    let with_edit = |id: &str| {
        let original = room.build(ANN, &picture(id), None);
        let edit = room.build(ANN, &related(id, "m.replace", &original), None);
        (original, edit)
    };
    let edited = upload(db, "edited", 999).await;
    let (original, edit) = with_edit("edited");
    room.put(&original).await;
    room.put(&edit).await;
    assert_eq!(hold(&edited).await, Some(MediaHold::InUse));
    room.redact(&room.redaction(ANN, &original), LATER).await;
    assert_eq!(hold(&edited).await, None);

    // The edit comes first, then the redaction, and the picture last.
    let early = upload(db, "early", 999).await;
    let (original, edit) = with_edit("early");
    room.put(&edit).await;
    room.redact(&room.redaction(ANN, &original), LATER).await;
    assert_eq!(hold(&early).await, Some(MediaHold::InUse));
    room.put(&original).await;
    assert_eq!(hold(&early).await, None);

    // None of these is an edit of the picture.
    let other = Room::new(db, "!elsewhere:far.test").await;
    let builder = |kind: &str, content: &Value| {
        PduBuilder::new(ANN.try_into().unwrap(), TimelineEventType::from(kind))
            .content(content)
            .unwrap()
    };
    let edit = |id: &str| related(id, "m.replace", &original);
    let reference = related("reference", "m.reference", &original);
    let state = builder("m.room.message", &edit("state")).state_key("");
    let sticker = builder("m.sticker", &edit("sticker"));
    let by_another = room.build("@bob:far.test", &edit("by-another"), None);
    for (id, room, event) in [
        ("by-another", room, by_another),
        ("reference", room, room.build(ANN, &reference, None)),
        (
            "elsewhere",
            &other,
            other.build(ANN, &edit("elsewhere"), None),
        ),
        ("state", room, room.sign(state)),
        ("sticker", room, room.sign(sticker)),
    ] {
        let file = upload(db, id, 999).await;
        // Without a place in the room, which a state event would change the state from.
        let state = EventState::Outlier;
        room.put(&PersistEvent { state, ..event }).await;
        assert_eq!(hold(&file).await, Some(MediaHold::InUse), "{id}");
    }

    // Nobody is shown an event that was not accepted, until it is after all.
    let refused = upload(db, "refused", 999).await;
    let mut event = room.build(ANN, &picture("refused"), None);
    event.pdu = event.pdu.with_rejected(true);
    room.put(&event).await;
    assert_eq!(hold(&refused).await, None);
    let accepted = [event.pdu.event_id().to_owned()];
    assert_eq!(db.clear_rejected(&accepted).await.unwrap(), (1, true));
    assert_eq!(hold(&refused).await, Some(MediaHold::InUse));
    let unseen = upload(db, "unseen", 999).await;
    let mut event = room.build(ANN, &picture("unseen"), None);
    event.soft_failed = true;
    room.put(&event).await;
    assert_eq!(hold(&unseen).await, None);
    edited
}

/// Which events name a file that was uploaded here (MSC2278) is on file from when they are stored
/// until they are redacted or gone, and for those of before once the job is done that `migration`
/// queues. `run` and `read` are as above.
pub(crate) async fn check_named_files(
    db: &dyn Store,
    migration: &str,
    run: impl AsyncFn(String),
    read: impl AsyncFn(String) -> Option<String>,
) {
    let here = server_name!("here.test");
    db.set_server_name(here);
    let room = Room::new(db, "!files:far.test").await;
    let file = async |id: &str, created_ts: i64| upload(db, id, created_ts).await;
    let picture = |id: &str| {
        let content =
            json!({ "msgtype": "m.image", "body": id, "url": format!("mxc://here.test/{id}") });
        room.build("@ann:far.test", &content, None)
    };
    let on_file = async |id: &str| {
        let sql = format!(
            "SELECT CASE WHEN EXISTS (SELECT 1 FROM event_media WHERE media_id='{id}') THEN 'yes' ELSE 'no' END"
        );
        read(sql).await.unwrap() == "yes"
    };
    let hold = async |file: &MediaInfo| db.media_hold(file).await.unwrap();

    let shown = file("shown", 1000).await;
    room.put(&picture("shown")).await;
    assert_eq!(hold(&shown).await, Some(MediaHold::InUse));
    for protected in [true, false] {
        db.protect_media("here.test", "shown", protected)
            .await
            .unwrap();
        let kept = hold(&shown).await == Some(MediaHold::Protected);
        assert_eq!(kept, protected);
    }
    let gone = file("gone", 999).await;
    let event = picture("gone");
    room.put(&event).await;
    assert!(on_file("gone").await);
    room.redact(&room.redaction("@ann:far.test", &event), LATER)
        .await;
    assert!(!on_file("gone").await);
    assert_eq!(hold(&gone).await, None);
    // The same event again, as another server may send it, changes nothing.
    room.put(&event).await;
    assert!(!on_file("gone").await);
    let late = file("late", 999).await;
    let event = picture("late");
    room.redact(&room.redaction("@ann:far.test", &event), LATER)
        .await;
    room.put(&event).await;
    assert!(!on_file("late").await);
    assert_eq!(hold(&late).await, None);
    let outliers = ["moved", "rises"].map(|id| {
        let mut event = picture(id);
        event.state = EventState::Outlier;
        event
    });
    let moved = file("moved", 999).await;
    let rises = file("rises", 999).await;
    for event in &outliers {
        room.put(event).await;
    }
    assert_eq!(hold(&moved).await, Some(MediaHold::InUse));
    file("preview", 999).await;
    for id in ["preview", "nowhere"] {
        room.put(&picture(id)).await;
        assert!(!on_file(id).await, "{id}");
    }
    let unused = file("unused", 1000).await;
    assert_eq!(hold(&unused).await, None);
    let elsewhere = MediaInfo {
        server_name: server_name!("far.test").to_owned(),
        ..shown.clone()
    };
    assert!(db.media_hold(&elsewhere).await.is_err());

    let edited = edited_files(db, &room).await;

    // As an earlier version left it, with more events in between than one batch reads.
    let more = (0..510)
        .map(|n| room.message("@ann:far.test", &format!("file {n}")))
        .collect();
    db.persist_events(more).await.unwrap();
    let last = file("last", 1000).await;
    room.put(&picture("last")).await;
    run("DELETE FROM background_jobs WHERE job_name='event_media'".to_owned()).await;
    run("DROP TABLE event_media".to_owned()).await;
    run(migration.to_owned()).await;
    let of_before = [&shown, &gone, &moved, &rises, &unused, &last];
    for file in of_before.into_iter().chain([&edited]) {
        let held = hold(file).await;
        assert_eq!(held, Some(MediaHold::NotYetKnown), "{file:?}");
    }
    let newer = file("newer", 1001).await;
    assert_eq!(hold(&newer).await, None);
    room.put(&picture("newer")).await;
    assert_eq!(hold(&newer).await, Some(MediaHold::InUse));

    db.set_background_enabled(false).await.unwrap();
    assert!(!db.event_media_step().await.unwrap());
    db.set_background_enabled(true).await.unwrap();
    // While the job is at work, two events get a place in the room: one behind its history, where
    // the job does not come, and one at the end.
    for (event, backfilled) in outliers.iter().zip([true, false]) {
        let mut placed = event.clone();
        placed.state = EventState::Existing(room.group);
        placed.backfilled = backfilled;
        room.put(&placed).await;
        assert!(db.event_media_step().await.unwrap());
    }
    assert!(on_file("moved").await);
    while db.event_media_step().await.unwrap() {}
    for file in of_before {
        let named = !["gone", "unused"].contains(&file.media_id.as_str());
        let expected = named.then_some(MediaHold::InUse);
        assert_eq!(hold(file).await, expected, "{file:?}");
        assert_eq!(on_file(&file.media_id).await, named, "{file:?}");
    }
    // The job files the edit too, and the picture that it edits is still redacted.
    assert!(on_file("edited").await);
    assert_eq!(hold(&edited).await, None);
    let jobs = db.background_jobs().await.unwrap();
    let job = (jobs.iter().find(|j| j.job_name == "event_media")).unwrap();
    assert_eq!((job.phase.as_str(), job.requested_ts), ("complete", 1000));
    assert_eq!(job.cursor_pos, job.end_pos);

    db.delete_media(here, "last").await.unwrap();
    assert!(!on_file("last").await);
    db.purge_room(&room.id).await.unwrap();
    for file in of_before {
        assert!(!on_file(&file.media_id).await, "{file:?}");
        assert_eq!(hold(file).await, None, "{file:?}");
    }
}

/// A row of `waiting_redactions`: the redaction, the event it names and the reach.
pub(crate) type Filed = (String, String, &'static str);
/// A user with the name and the picture that `room_memberships` has.
pub(crate) type Named = (String, Option<&'static str>, Option<&'static str>);

/// What is there from before the server settled it itself goes with a migration (tracker #496).
/// `migrate` puts these rows in, runs the statements of that migration twice, as after a stop
/// halfway, and gives the redactions that still wait.
pub(crate) async fn check_leftovers(
    db: &dyn Store,
    migrate: impl AsyncFn(Vec<Filed>, Vec<Named>) -> Vec<String>,
) {
    let room = Room::new(db, "!leftovers:far.test").await;
    let elsewhere = Room::new(db, "!leftovers:bad.test").await;
    let mut here = room.message("@a:far.test:8448", "here");
    here.pdu = here.pdu.with_rejected(true);
    room.put(&here).await;
    let gone = room.message("@a:far.test:8448", "not here");
    let (mut filed, mut stay) = (Vec::new(), Vec::new());
    for (n, (target, from, by, reach, stays)) in [
        (&here, &room, "@b:far.test:8448", "server", true),
        (&here, &room, "@b:far.test", "server", false),
        (&here, &room, "@a:bad.test:8448", "server", false),
        (&here, &elsewhere, "@a:far.test:8448", "room", false),
        (&here, &room, "@b:far.test:8448", "sender", false),
        (&here, &room, "@a:far.test:8448", "sender", true),
        (&here, &room, "@a:bad.test", "room", true),
        (&here, &room, "@b:here.test", "room", false),
        (&here, &room, "@c:far.test:8448", "server", false),
        (&gone, &room, "@a:bad.test", "server", true),
        (&gone, &room, "@b:bad.test", "server", false),
        (&gone, &room, "@a:bad.test:8448", "server", true),
        (&gone, &elsewhere, "@a:bad.test", "server", true),
        (&gone, &room, "@a:bad.test", "room", true),
        (&gone, &room, "@b:here.test", "room", false),
        (&gone, &room, "@a:here.test", "sender", true),
        (&gone, &room, "@b:here.test", "sender", true),
        (&gone, &room, "@B:here.test", "sender", true),
        (&gone, &room, "@b:here.test", "sender", false),
    ]
    .into_iter()
    .enumerate()
    {
        let mut redaction = from.build(by, &json!({ "reason": n }), Some(&target.pdu));
        redaction.soft_failed = true;
        from.put(&redaction).await;
        filed.push((id(&redaction), id(target), reach));
        if stays {
            stay.push(id(&redaction));
        }
    }

    // Two are redacted, one had that done to an older membership, and one is as it was.
    let users = ["@name", "@picture", "@again", "@whole"].map(|name| format!("{name}:far.test"));
    for user in &users[..3] {
        let join = room.join(user, "old");
        room.put(&join).await;
        room.redact(&room.redaction(user, &join), LATER).await;
    }
    for user in &users[2..] {
        room.put(&room.join(user, "new")).await;
    }
    let named = vec![
        (users[0].clone(), Some("old"), None),
        (users[1].clone(), None, Some("mxc://far.test/picture")),
    ];

    let mut left = migrate(filed, named).await;
    left.sort();
    stay.sort();
    assert_eq!(left, stay);
    let members = db.members(&room.id, Some("join")).await.unwrap();
    assert_eq!(members.len(), users.len());
    for member in members {
        let whole = users[2..].contains(&member.user_id.to_string());
        let shown = (member.display_name.as_deref(), member.avatar_url.as_deref());
        let expected = if whole {
            (Some("new"), Some("mxc://far.test/picture"))
        } else {
            (None, None)
        };
        assert_eq!(shown, expected, "{}", member.user_id);
    }
}

/// A redacted membership takes the name and the picture along from the list of members.
async fn members(db: &dyn Store) {
    let room = Room::new(db, "!members:far.test").await;
    let user = user_id!("@a:far.test");
    let listed = async || {
        let members = db.members(&room.id, Some("join")).await.unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].user_id, user);
        (members[0].display_name.clone()).zip(members[0].avatar_url.clone())
    };
    let shown = |name: &str| Some((name.to_owned(), "mxc://far.test/picture".to_owned()));

    let first = room.join(user.as_str(), "first");
    room.put(&first).await;
    assert_eq!(listed().await, shown("first"));
    room.redact(&room.redaction(user.as_str(), &first), LATER)
        .await;
    assert_eq!(listed().await, None);

    let second = room.join(user.as_str(), "second");
    room.redact(&room.redaction(user.as_str(), &second), LATER)
        .await;
    room.put(&second).await;
    assert_eq!(listed().await, None);

    // The redaction of an older one leaves the newest as it is.
    let (third, fourth) = (
        room.join(user.as_str(), "third"),
        room.join(user.as_str(), "fourth"),
    );
    room.put(&third).await;
    room.put(&fourth).await;
    room.redact(&room.redaction(user.as_str(), &third), LATER)
        .await;
    assert_eq!(listed().await, shown("fourth"));
}

/// History that is purged and fetched again from other servers does not come back as it was before
/// its redactions (tracker #469).
async fn purged(db: &dyn Store) {
    let room = Room::new(db, "!purged:far.test").await;
    let mut redacted = Vec::new();
    // NUL is what some databases cannot read back from JSON.
    for body in ["one", "two", "a NUL \0 in it"] {
        let message = room.message("@a:far.test", body);
        room.put(&message).await;
        redacted.push(message);
    }
    let plain = room.message("@a:far.test", "never redacted");
    let between = room.put(&plain).await.stream_ordering;
    let mut redactions = Vec::new();
    for message in &redacted {
        // By someone whose own events these are not, which the row must not forget.
        let redaction = room.build(
            "@mod:here.test",
            &json!({ "reason": "\0" }),
            Some(&message.pdu),
        );
        let rule = RedactionRule {
            reach: RedactionReach::Room,
            hold_back: true,
        };
        assert!(!room.redact(&redaction, rule).await.held_back);
        redactions.push(redaction);
    }
    // Both of these go: the event comes back as it is, and its redaction after or before it.
    let early = room.message("@a:far.test", "early");
    let early_redaction = room.redaction("@a:far.test", &early);
    let mut first = early.clone();
    first.backfilled = true;
    let mut second = early_redaction.clone();
    second.backfilled = true;
    room.put(&first).await;
    room.redact(&second, LATER).await;
    assert_eq!(room.redacted_by(&early).await, Some(id(&early_redaction)));
    // Who follows a thread, or has read in it, does so until its first message goes.
    let reader = user_id!("@reads:here.test");
    for root in [&redacted[0], &plain] {
        db.subscribe_thread(reader, &room.id, root.pdu.event_id(), false)
            .await
            .unwrap();
        // What was read last is still here afterwards.
        let receipt = Receipt {
            room_id: room.id.clone(),
            user_id: reader.to_owned(),
            receipt_type: "m.read".into(),
            thread_id: Some(id(root)),
            event_id: plain.pdu.event_id().to_owned(),
            data: json!({ "ts": 1 }),
            stream_id: 0,
        };
        assert!(db.set_receipt(receipt).await.unwrap().is_some());
    }

    // A part of one event at a time: the end is that of one purge.
    let mut old = OldHistory::before(between);
    let mut purged = 0;
    while let Some(end) = db.old_history_end(&room.id, &old, 1).await.unwrap() {
        assert!(end < between);
        let part = OldHistory {
            before: end + 1,
            ..old
        };
        assert_eq!(db.purge_history(&room.id, &part).await.unwrap(), 1);
        old.after = end;
        purged += 1;
    }
    assert_eq!(purged, 5);
    assert_eq!(
        db.purge_history(&room.id, &OldHistory::before(between))
            .await
            .unwrap(),
        0
    );
    for message in redacted.iter().chain([&early, &early_redaction]) {
        assert!((db.get_event(message.pdu.event_id()).await.unwrap()).is_none());
    }
    let threads = db.thread_subscription_changes(reader, None, None, 10, false);
    let threads = threads.await.unwrap();
    assert_eq!(threads.len(), 1);
    assert_eq!(threads[0].thread_root, id(&plain));
    let read = db.user_receipts(&room.id, reader).await.unwrap();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].thread_id, Some(id(&plain)));
    let position = room.position().await;
    for (message, redaction) in redacted.iter_mut().zip(&redactions) {
        assert!(room.shown(redaction).await);
        message.backfilled = true;
        let stored = room.put(message).await;
        assert_eq!(room.redacted_by(message).await, Some(id(redaction)));
        // Clients have that redaction already, so it stays where it is.
        assert!(stored.redacted.is_some() && stored.released.is_empty());
        assert!(room.shown(redaction).await);
    }
    assert!(room.redact(&second, LATER).await.held_back);
    room.put(&first).await;
    assert_eq!(room.redacted_by(&early).await, Some(id(&early_redaction)));
    assert_eq!(room.redacted_by(&plain).await, None);
    assert_eq!(room.position().await, position);

    // The whole room leaves nothing behind.
    db.purge_room(&room.id).await.unwrap();
}

/// What a client sends is stored with its transaction ID, also when it is a redaction.
async fn sent(db: &dyn Store) {
    let room = Room::new(db, "!sent:here.test").await;
    let message = room.message("@ann:here.test", "sent by a client");
    let redaction = room.redaction("@ann:here.test", &message);
    let ann = message.pdu.sender();
    let phone = ruma::device_id!("PHONE");
    for (event, rule, txn) in [(&message, None, "m1"), (&redaction, Some(LATER), "m2")] {
        let key = format!("send:{txn}");
        let sent = SentAs::Request {
            user_id: ann.to_owned(),
            device_id: Some(phone.to_owned()),
            txn_key: key.clone(),
            client_txn_id: txn.to_owned(),
        };
        (db.persist_sent_event(event.clone(), rule, sent))
            .await
            .unwrap();
        let id = event.pdu.event_id();
        for (device, known) in [(Some(phone), true), (None, false)] {
            let answer = db.get_txn_event(ann, device, &key).await.unwrap();
            assert_eq!(answer, known.then(|| id.to_owned()));
            let echo = (db.get_event_txn_id(id, ann, device)).await.unwrap();
            assert_eq!(echo, known.then(|| txn.to_owned()));
        }
    }
    assert_eq!(room.redacted_by(&message).await, Some(id(&redaction)));
}

/// A delayed event is sent once, while it is pending and due, or nothing of it is stored
/// (tracker #471).
async fn delayed(db: &dyn Store) {
    let room = Room::new(db, "!delayed:here.test").await;
    for id in ["leave", "cancelled"] {
        db.add_delayed_event(&DelayedEvent {
            delay_id: id.into(),
            user_id: user_id!("@ann:here.test").to_owned(),
            device_id: None,
            room_id: room.id.clone(),
            event_type: "m.room.message".into(),
            state_key: None,
            content: json!({}),
            delay_ms: 20,
            running_since: 100,
            txn_id: None,
            finalised: None,
            sticky: None,
        })
        .await
        .unwrap();
    }
    assert!(db.finalise_delayed_event("cancelled", 110).await.unwrap());
    // The worker sends what is due (at 120), and a client may be before that.
    for (id, now, due, goes) in [
        ("leave", 119, true, false),
        ("leave", 119, false, true),
        ("leave", 130, true, false),
        ("leave", 130, false, false),
        ("cancelled", 130, true, false),
        ("cancelled", 130, false, false),
    ] {
        let event = room.message("@ann:here.test", &format!("{id} at {now}, {due}"));
        let event_id = event.pdu.event_id().to_owned();
        let sent = SentAs::Delayed {
            delay_id: id.into(),
            now,
            due,
        };
        match db.persist_sent_event(event, None, sent).await {
            Ok(_) => assert!(goes, "{id} at {now}, {due}"),
            Err(Error::NotPending) => assert!(!goes, "{id} at {now}, {due}"),
            Err(e) => panic!("{id} at {now}, {due}: {e}"),
        }
        assert_eq!(db.get_event(&event_id).await.unwrap().is_some(), goes);
        if goes {
            let end = db.get_delayed_event_any(id).await.unwrap().unwrap();
            let end = end.finalised.unwrap();
            assert_eq!((end.ts, end.event_id), (now, Some(event_id.to_string())));
        }
    }
}

async fn in_any_order(db: &dyn Store) {
    let room = Room::new(db, "!order:far.test").await;
    // The usual order.
    let message = room.message("@a:far.test", "one");
    let redaction = room.redaction("@a:far.test", &message);
    room.put(&message).await;
    let stored = room.redact(&redaction, LATER).await;
    assert!(!stored.held_back && stored.redacted.is_none() && stored.released.is_empty());
    assert_eq!(room.redacted_by(&message).await, Some(id(&redaction)));
    assert!(room.shown(&redaction).await);
    // A second one is as valid, and the first stays the reason.
    let again = room.redaction("@b:far.test", &message);
    assert!(!room.redact(&again, LATER).await.held_back);
    assert!(room.shown(&again).await);
    assert_eq!(room.redacted_by(&message).await, Some(id(&redaction)));

    // Two redactions before their event, and something after them.
    let mut message = room.message("@a:far.test", "two");
    let first = room.redaction("@a:far.test", &message);
    let second = room.redaction("@mod:near.test", &message);
    let moderator = RedactionRule {
        reach: RedactionReach::Room,
        ..LATER
    };
    for (redaction, rule) in [(&first, LATER), (&second, moderator)] {
        assert!(room.redact(redaction, rule).await.held_back);
        assert!(!room.shown(redaction).await);
    }
    let between = room.put(&room.message("@a:far.test", "three")).await;
    assert_eq!(room.news(between.stream_ordering - 1).await.len(), 1);
    assert!(!room.news(0).await.contains(&id(&first)));
    // Another copy of the same redaction changes nothing.
    room.redact(&first, LATER).await;
    assert!(!room.shown(&first).await);
    let stored = room.put(&message).await;
    assert_eq!(room.redacted_by(&message).await, Some(id(&first)));
    let redacted = stored.redacted.as_ref().expect("the caller learns of it");
    assert_eq!(redacted.to_client_json()["content"], json!({}));
    let released: Vec<_> = (stored.released.iter())
        .map(|(pdu, position)| (pdu.event_id().to_string(), *position))
        .collect();
    let at = stored.stream_ordering;
    assert_eq!(released, [(id(&first), at + 1), (id(&second), at + 2)]);
    // A client that had seen everything until now gets the event first.
    assert_eq!(
        room.news(between.stream_ordering).await,
        [id(&message), id(&first), id(&second)]
    );
    assert_eq!(room.position().await, at + 2);
    // Later copies do not hide it again or bring the text back.
    room.redact(&first, LATER).await;
    assert!(room.shown(&first).await);
    message.backfilled = true;
    room.put(&message).await;
    assert_eq!(room.redacted_by(&message).await, Some(id(&first)));

    // A redacted event no longer counts as a reply, whichever came first.
    let root = room.message("@a:far.test", "root");
    room.put(&root).await;
    let thread = json!({ "msgtype": "m.text", "body": "reply",
        "m.relates_to": { "rel_type": "m.thread", "event_id": root.pdu.event_id() } });
    let reply = room.build("@a:far.test", &thread, None);
    room.redact(&room.redaction("@a:far.test", &reply), LATER)
        .await;
    room.put(&reply).await;
    let replies = db
        .relations(
            &room.id,
            root.pdu.event_id(),
            None,
            None,
            false,
            None,
            None,
            Direction::Backwards,
            10,
        )
        .await
        .unwrap();
    assert!(replies.is_empty());
}

async fn who_may(db: &dyn Store) {
    let room = Room::new(db, "!who:far.test").await;
    let rule = |reach| RedactionRule { reach, ..LATER };
    let (server, sender) = (RedactionReach::Server, RedactionReach::Sender);
    for early in [false, true] {
        for (by, reach, may) in [
            ("@a:far.test", sender, true),
            ("@b:far.test", sender, false),
            ("@b:far.test", server, true),
            ("@a:near.test", server, false),
            ("@a:near.test", RedactionReach::Room, true),
        ] {
            let message = room.message("@a:far.test", &format!("{by} {reach:?} {early}"));
            let redaction = room.redaction(by, &message);
            if !early {
                room.put(&message).await;
            }
            let held_back = room.redact(&redaction, rule(reach)).await.held_back;
            assert_eq!(held_back, early || !may, "{by} {reach:?} {early}");
            if early {
                let stored = room.put(&message).await;
                assert_eq!(stored.released.len(), usize::from(may));
            }
            assert_eq!(room.shown(&redaction).await, may);
            assert_eq!(
                room.redacted_by(&message).await,
                may.then(|| id(&redaction))
            );
            // One that may not leaves the event to another that may.
            if !may {
                let valid = room.redaction("@a:far.test", &message);
                assert!(!room.redact(&valid, rule(sender)).await.held_back);
                assert_eq!(room.redacted_by(&message).await, Some(id(&valid)));
                assert!(!room.shown(&redaction).await);
            }
        }
    }
    // Not across rooms, whoever asks.
    let other = Room::new(db, "!other:far.test").await;
    let message = other.message("@a:far.test", "elsewhere");
    for early in [true, false] {
        let redaction = room.redaction(if early { "@a:far.test" } else { "@b:far.test" }, &message);
        assert!(
            room.redact(&redaction, rule(RedactionReach::Room))
                .await
                .held_back
        );
        other.put(&message).await;
        assert!(!room.shown(&redaction).await);
        assert_eq!(other.redacted_by(&message).await, None);
    }
}

async fn history(db: &dyn Store) {
    let room = Room::new(db, "!history:far.test").await;
    let mut message = room.message("@a:far.test", "old");
    message.backfilled = true;
    let redaction = room.redaction("@a:far.test", &message);
    let live = room.redact(&redaction, LATER).await;
    assert!(live.held_back);
    // Unseen as it is, history goes on behind it.
    let newest_gap = async |after, upto| db.newest_gap(&room.id, after, upto).await.unwrap();
    let gap = newest_gap(0, live.stream_ordering).await;
    assert_eq!(gap, Some(live.stream_ordering));
    // The event comes with older history: clients that read back get both, and the
    // redaction where it was.
    let stored = room.put(&message).await;
    assert!(stored.stream_ordering < 0 && stored.released.is_empty());
    assert_eq!(room.redacted_by(&message).await, Some(id(&redaction)));
    assert_eq!(room.news(0).await, [id(&redaction)]);
    assert_eq!(
        room.stored(&redaction).await.stream_ordering,
        live.stream_ordering
    );
    assert_eq!(room.position().await, live.stream_ordering);
    // Of several gaps the newest counts, as far as the reader looks.
    let mut gaps = Vec::new();
    for body in ["one", "two"] {
        let redaction = room.redaction("@a:far.test", &room.message("@a:far.test", body));
        gaps.push(room.redact(&redaction, LATER).await.stream_ordering);
    }
    assert_eq!(newest_gap(0, i64::MAX).await, Some(gaps[1]));
    assert_eq!(newest_gap(0, gaps[1] - 1).await, Some(gaps[0]));
    assert_eq!(newest_gap(gaps[1], i64::MAX).await, None);

    // With the room everything goes, also what still waits.
    let mut message = room.message("@a:far.test", "gone");
    room.redact(&room.redaction("@a:far.test", &message), LATER)
        .await;
    db.purge_room(&room.id).await.unwrap();
    let room = Room::new(db, "!history:far.test").await;
    message.state = EventState::Existing(room.group);
    room.put(&message).await;
    assert_eq!(room.redacted_by(&message).await, None);
}

async fn rejected(db: &dyn Store) {
    let room = Room::new(db, "!rejected:far.test").await;
    for early in [false, true] {
        for anew in [false, true] {
            let accepted = room.message("@a:far.test", &format!("{early} {anew}"));
            let mut message = accepted.clone();
            message.pdu = accepted.pdu.with_rejected(true);
            if anew {
                message.state = EventState::Outlier;
            }
            let redaction = room.redaction("@a:far.test", &accepted);
            if !early {
                room.put(&message).await;
            }
            assert!(room.redact(&redaction, LATER).await.held_back);
            if early {
                room.put(&message).await;
            }
            // For clients a rejected event is not there.
            assert!(!room.shown(&redaction).await);
            if anew {
                let stored = room.put(&accepted).await;
                assert_eq!(stored.released.len(), 1);
                assert!(stored.released[0].1 > stored.stream_ordering);
            } else {
                let ids = [accepted.pdu.event_id().to_owned()];
                assert_eq!(db.clear_rejected(&ids).await.unwrap(), (1, true));
            }
            assert!(room.shown(&redaction).await);
            assert_eq!(room.redacted_by(&accepted).await, Some(id(&redaction)));
        }
    }
    // A redaction that is accepted after all counts from then on.
    for early in [false, true] {
        let message = room.message("@a:far.test", &format!("redaction {early}"));
        let accepted = room.redaction("@a:far.test", &message);
        let mut redaction = accepted.clone();
        redaction.pdu = accepted.pdu.with_rejected(true);
        if early {
            assert!(!room.redact(&redaction, LATER).await.held_back);
            room.put(&message).await;
        } else {
            room.put(&message).await;
            assert!(!room.redact(&redaction, LATER).await.held_back);
        }
        assert_eq!(room.redacted_by(&message).await, None);
        assert!(!room.redact(&accepted, LATER).await.held_back);
        assert!(room.shown(&redaction).await);
        assert_eq!(room.redacted_by(&message).await, Some(id(&redaction)));
    }
}

/// Room versions 1 and 2: the auth rules judge a redaction, and clients see it at once.
async fn old_rooms(db: &dyn Store) {
    let room = Room::new(db, "!old:far.test").await;
    let rule = RedactionRule {
        reach: RedactionReach::Room,
        hold_back: false,
    };
    let message = room.message("@a:far.test", "old");
    let redaction = room.redaction("@a:far.test", &message);
    let early = room.redact(&redaction, rule).await;
    assert!(!early.held_back && room.shown(&redaction).await);
    let stored = room.put(&message).await;
    assert!(stored.redacted.is_some() && stored.released.is_empty());
    assert_eq!(room.redacted_by(&message).await, Some(id(&redaction)));
    assert_eq!(
        room.stored(&redaction).await.stream_ordering,
        early.stream_ordering
    );
}

/// A redaction that is not accepted redacts nothing, now or later.
async fn not_counted(db: &dyn Store) {
    let room = Room::new(db, "!counted:far.test").await;
    for early in [false, true] {
        let message = room.message("@a:far.test", &format!("{early}"));
        let mut soft_failed = room.redaction("@a:far.test", &message);
        soft_failed.soft_failed = true;
        let mut rejected = room.redaction("@b:far.test", &message);
        rejected.pdu = rejected.pdu.with_rejected(true);
        if !early {
            room.put(&message).await;
        }
        assert!(!room.redact(&soft_failed, LATER).await.held_back);
        assert!(!room.redact(&rejected, LATER).await.held_back);
        if early {
            room.put(&message).await;
        }
        assert_eq!(room.redacted_by(&message).await, None);
        assert!(!room.shown(&soft_failed).await);
    }
}

/// An event and its redaction written at the same moment.
async fn side_by_side(db: &dyn Store) {
    let room = Room::new(db, "!race:far.test").await;
    let pairs = (0..40).map(|n| {
        let mut message = room.message("@a:far.test", &format!("race {n}"));
        message.backfilled = n % 2 == 0;
        let redaction = room.redaction("@a:far.test", &message);
        (message, redaction)
    });
    for (message, redaction) in pairs {
        tokio::join!(room.put(&message), room.redact(&redaction, LATER));
        assert_eq!(room.redacted_by(&message).await, Some(id(&redaction)));
        assert!(room.shown(&redaction).await);
    }
}
