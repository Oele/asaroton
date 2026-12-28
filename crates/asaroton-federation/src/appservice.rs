//! Talking to application services: queries, pings and the transaction stream of events.

use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    sync::Arc,
    time::Duration,
};

use asaroton_service::{
    Error as ServiceError, Result as ServiceResult, Services,
    appservice::{Appservice, RoomInterest},
    keep_going::keep_going,
};
use ruma::{OwnedRoomId, RoomAliasId, RoomId, UserId};
use serde_json::{Value, json};

use crate::{Federation, url_preview::plain_http};

/// Events per transaction.
const BATCH: usize = 100;
/// Receipts per transaction.
const RECEIPTS: usize = 1000;
const MIN_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(300);

fn bad_status(status: reqwest::StatusCode, body: Option<String>) -> ServiceError {
    let mut data = ruma::api::error::BadStatusErrorData::new();
    data.status = http::StatusCode::from_u16(status.as_u16()).ok();
    data.body = body;
    ServiceError::matrix(
        ruma::api::error::ErrorKind::BadStatus(data),
        http::StatusCode::BAD_GATEWAY,
        format!("Appservice responded with {status}"),
    )
}

impl Federation {
    fn appservice_base(&self, id: &str) -> ServiceResult<(Arc<Appservice>, String)> {
        let a = self
            .services
            .appservices
            .by_id(id)
            .ok_or_else(|| ServiceError::not_found("Unknown appservice."))?;
        let url = a.url.clone().ok_or_else(|| {
            ServiceError::matrix(
                ruma::api::error::ErrorKind::UrlNotSet,
                http::StatusCode::BAD_REQUEST,
                "Appservice has no URL.",
            )
        })?;
        Ok((a, url.trim_end_matches('/').to_owned()))
    }

    /// Ask an appservice something: at the path of the specification, and after any other status
    /// than success at the older one, as the specification says. `None` when neither knows it or
    /// can be reached; another failure is an error, the first one when both fail.
    async fn appservice_get(
        &self,
        id: &str,
        paths: [String; 2],
    ) -> ServiceResult<Option<reqwest::Response>> {
        let (a, base) = self.appservice_base(id)?;
        let client = plain_http();
        let mut failure = None;
        for path in paths {
            let url = format!("{base}{path}");
            match client.get(&url).bearer_auth(&a.hs_token).send().await {
                Ok(r) if r.status().is_success() => return Ok(Some(r)),
                Ok(r) if r.status() == reqwest::StatusCode::NOT_FOUND => {}
                Ok(r) => failure = failure.or(Some(bad_status(r.status(), None))),
                Err(e) => tracing::debug!(appservice = id, error = %e, "query failed"),
            }
        }
        failure.map_or(Ok(None), Err)
    }

    /// `GET {url}/_matrix/app/v1/users/{userId}`: 200 means the appservice knows (and has
    /// registered) the user.
    pub async fn appservice_query_user(&self, id: &str, user: &UserId) -> ServiceResult<bool> {
        let path = format!("/users/{}", urlencode(user.as_str()));
        let paths = [format!("/_matrix/app/v1{path}"), path];
        Ok(self.appservice_get(id, paths).await?.is_some())
    }

    /// `GET {url}/_matrix/app/v1/rooms/{alias}`.
    pub async fn appservice_query_alias(
        &self,
        id: &str,
        alias: &RoomAliasId,
    ) -> ServiceResult<bool> {
        let path = format!("/rooms/{}", urlencode(alias.as_str()));
        let paths = [format!("/_matrix/app/v1{path}"), path];
        Ok(self.appservice_get(id, paths).await?.is_some())
    }

    /// `GET {url}/_matrix/app/v1/thirdparty/{path}?{query}`.
    pub async fn appservice_thirdparty(
        &self,
        id: &str,
        path: &str,
        query: &[(String, String)],
    ) -> ServiceResult<Option<Value>> {
        let qs: Vec<String> = query
            .iter()
            .map(|(k, v)| format!("{}={}", urlencode(k), urlencode(v)))
            .collect();
        let qs = if qs.is_empty() {
            String::new()
        } else {
            format!("?{}", qs.join("&"))
        };
        let paths = ["v1", "unstable"].map(|v| format!("/_matrix/app/{v}/thirdparty/{path}{qs}"));
        Ok(match self.appservice_get(id, paths).await? {
            Some(answer) => answer.json::<Value>().await.ok(),
            None => None,
        })
    }

    /// `POST {url}/_matrix/app/v1/ping`.
    pub async fn appservice_ping(&self, id: &str, txn_id: &str) -> ServiceResult<u64> {
        let (a, base) = self.appservice_base(id)?;
        let started = std::time::Instant::now();
        let resp = plain_http()
            .post(format!("{base}/_matrix/app/v1/ping"))
            .bearer_auth(&a.hs_token)
            .json(&json!({ "transaction_id": txn_id }))
            .send()
            .await;
        match resp {
            Ok(r) if r.status().is_success() => {
                Ok(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX))
            }
            Ok(r) => {
                let status = r.status();
                let body = r.text().await.ok();
                Err(bad_status(status, body))
            }
            Err(e) if e.is_timeout() => Err(ServiceError::matrix(
                ruma::api::error::ErrorKind::ConnectionTimeout,
                http::StatusCode::GATEWAY_TIMEOUT,
                "Appservice did not respond in time.",
            )),
            Err(e) => Err(ServiceError::matrix(
                ruma::api::error::ErrorKind::ConnectionFailed,
                http::StatusCode::BAD_GATEWAY,
                format!("Could not reach the appservice: {e}"),
            )),
        }
    }
}

fn urlencode(s: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// Start one transaction worker per appservice with a URL.
pub fn start(services: &Arc<Services>) {
    for a in services.appservices.all() {
        if a.url.is_none() {
            continue;
        }
        keep_going(
            format!("sending to application service {}", a.id),
            (Arc::clone(services), Arc::clone(a)),
            |(services, a)| worker(services, a),
        );
    }
}

/// Positions of the ephemeral streams an appservice has been sent (not persisted: ephemeral
/// data is best effort and a restart simply starts from "now").
#[derive(Clone, Copy, Debug)]
struct EphemeralCursor {
    typing: i64,
    receipts: i64,
    presence: i64,
}

/// What an appservice is told next: a part of the event stream, with the ephemeral data that has
/// come up meanwhile.
#[derive(Debug)]
struct Batch {
    /// The transaction's ID and body; `None` when nothing in it is for this appservice.
    transaction: Option<(String, Value)>,
    /// Where the event stream goes on after it, when it has events.
    upto: Option<i64>,
    /// Where the ephemeral streams go on after it.
    ephemeral: EphemeralCursor,
    /// Whether more events or receipts may be waiting.
    more: bool,
}

async fn worker(services: Arc<Services>, a: Arc<Appservice>) {
    let services: &Services = &services;
    let mut rx = services.notifier.subscribe();
    let mut retry = MIN_RETRY;
    while let Err(e) = start_at_now(services, &a).await {
        tracing::warn!(appservice = %a.id, error = %e, "cannot tell where an appservice is in the event stream");
        tokio::time::sleep(MIN_RETRY).await;
    }
    let mut ephemeral = EphemeralCursor {
        typing: services.typing.position(),
        receipts: services
            .store
            .stream_positions()
            .await
            .map_or(0, |p| p.receipts),
        presence: services.presence.position(),
    };
    let mut open = None;
    loop {
        match push_pending(services, &a, &mut ephemeral, &mut open).await {
            Ok(true) => {
                // More may be waiting: go straight round again.
                retry = MIN_RETRY;
            }
            Ok(false) => {
                retry = MIN_RETRY;
                // Wait for a new event or a periodic tick.
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_secs(30)) => {}
                    _ = rx.recv() => {}
                }
            }
            Err(e) => {
                tracing::warn!(appservice = %a.id, error = %e, retry_in = ?retry, "appservice transaction failed");
                tokio::time::sleep(retry).await;
                retry = retry.saturating_mul(2).min(MAX_RETRY);
            }
        }
    }
}

/// An appservice that is new here is told what happens from now on, not what was here before.
async fn start_at_now(services: &Services, a: &Appservice) -> ServiceResult<()> {
    let store = &services.store;
    if store.appservice_position(&a.id).await?.is_none() {
        let now = store.stream_positions().await?.events;
        store.set_appservice_position(&a.id, now).await?;
    }
    Ok(())
}

/// Send the next batch of interesting events; `Ok(true)` if there may be more.
///
/// A batch that did not arrive stays `open`, and goes out again as it was before anything else
/// does: the appservice may have it already, and knows it by its ID.
async fn push_pending(
    services: &Services,
    a: &Appservice,
    cursor: &mut EphemeralCursor,
    open: &mut Option<Batch>,
) -> ServiceResult<bool> {
    let batch = match open {
        Some(batch) => batch,
        None => open.insert(next_batch(services, a, *cursor).await?),
    };
    if let Some((id, body)) = &batch.transaction {
        send_transaction(a, id, body).await?;
    }
    if let Some(upto) = batch.upto {
        services.store.set_appservice_position(&a.id, upto).await?;
    }
    *cursor = batch.ephemeral;
    let more = batch.more;
    *open = None;
    Ok(more)
}

/// Under which name the stream position is kept that the last transaction with events goes up
/// to. While that is past the position of the appservice itself, the transaction may be on its
/// way, and a server that starts again has to send the same events with the same ID.
fn open_transaction_key(a: &Appservice) -> String {
    format!("{} (open transaction)", a.id)
}

/// Why an appservice is interested in the rooms that a batch is about.
struct Interests<'a> {
    services: &'a Services,
    appservice: &'a Appservice,
    rooms: HashMap<OwnedRoomId, RoomInterest>,
}

impl Interests<'_> {
    async fn of_room(&mut self, room: &RoomId) -> ServiceResult<&RoomInterest> {
        Ok(match self.rooms.entry(room.to_owned()) {
            Entry::Occupied(known) => known.into_mut(),
            Entry::Vacant(new) => {
                let interest = self.services.appservice_interest(self.appservice, room);
                new.insert(interest.await?)
            }
        })
    }
}

/// Read what comes next for an appservice.
async fn next_batch(
    services: &Services,
    a: &Appservice,
    cursor: EphemeralCursor,
) -> ServiceResult<Batch> {
    let position = services.store.appservice_position(&a.id).await?;
    let position = position.unwrap_or_default();
    let open_key = open_transaction_key(a);
    let open_upto = services.store.appservice_position(&open_key).await?;
    let open_upto = open_upto.filter(|upto| *upto > position);
    // Not the newest there is: an event or a receipt that is still being written may get a lower
    // number than one that is done, and would be passed over.
    let settled = services.store.stream_positions().await?;
    let events = services
        .store
        .events_for_appservices(position, open_upto, BATCH, &services.config.server_name)
        .await?;
    let mut interests = Interests {
        services,
        appservice: a,
        rooms: HashMap::new(),
    };
    // What comes next in the stream, by position; `None` for what this appservice is not told.
    let mut next: BTreeMap<i64, Option<Value>> = BTreeMap::new();
    for ev in &events {
        let interest = interests.of_room(ev.pdu.room_id()).await?;
        let told = services
            .appservice_interested_in_event(a, interest, ev)
            .await?;
        next.insert(
            ev.stream_ordering,
            told.then(|| services.client_event_plain(ev)),
        );
    }
    // And who left the rooms that are gone. This is read last: when a room goes while the events
    // are looked at, what makes this appservice interested in it may not be found any more.
    let last = next.last_key_value().map_or(0, |(last, _)| *last);
    let known = open_upto.unwrap_or_else(|| settled.events.max(last));
    let kept = services
        .store
        .kept_for_appservice(&a.id, position, known, BATCH)
        .await?;
    for ev in &kept {
        next.insert(ev.stream_ordering, Some(services.client_event_plain(ev)));
    }
    let full = next.len() >= BATCH;
    while next.len() > BATCH {
        next.pop_last();
    }
    let last = next.last_key_value().map(|(last, _)| *last);
    // The last event of an open transaction need not be there any more.
    let upto = if full { last } else { open_upto.or(last) };
    let payload: Vec<Value> = next.into_values().flatten().collect();
    // Ephemeral data (typing, receipts, presence) for appservices that asked for it.
    let mut ephemeral: Vec<Value> = Vec::new();
    let mut more_receipts = false;
    let mut now = if open_upto.is_some() {
        // What an earlier server put into this transaction is not known any more, and what is
        // new would be passed over by an appservice that has had it: that comes next.
        cursor
    } else {
        EphemeralCursor {
            typing: services.typing.position(),
            receipts: settled.receipts,
            presence: services.presence.position(),
        }
    };
    if a.receive_ephemeral && open_upto.is_none() {
        for room in services.typing.rooms_changed_since(cursor.typing) {
            if interests.of_room(&room).await?.now() {
                ephemeral.push(json!({
                    "type": "m.typing",
                    "room_id": room,
                    "content": { "user_ids": services.typing.typing_users(&room) },
                }));
            }
        }
        let mut by_room: HashMap<OwnedRoomId, Vec<asaroton_store::Receipt>> = HashMap::new();
        let store = &services.store;
        let mut receipts = store.receipts_since(cursor.receipts, RECEIPTS).await?;
        if receipts.len() == RECEIPTS
            && let Some(last) = receipts.last()
            && last.stream_id < now.receipts
        {
            now.receipts = last.stream_id;
            more_receipts = true;
        }
        // Not past the position the cursor moves to: what lies above it comes next time.
        receipts.retain(|r| r.stream_id <= now.receipts);
        for r in receipts {
            by_room.entry(r.room_id.clone()).or_default().push(r);
        }
        for (room, receipts) in by_room {
            if interests.of_room(&room).await?.now() {
                let own = |user: &UserId| a.controls_user(user);
                let content = asaroton_service::sync::receipts_content_for(receipts, own);
                if !content.is_empty() {
                    ephemeral
                        .push(json!({ "type": "m.receipt", "room_id": room, "content": content }));
                }
            }
        }
        for (user, entry) in services.presence.changed_since(cursor.presence) {
            // Of the appservice's own users, and of anyone in a room it is interested in.
            let mut relevant = a.controls_user(&user);
            if !relevant {
                for room in services.store.rooms_for_user(&user, "join").await? {
                    if interests.of_room(&room).await?.now() {
                        relevant = true;
                        break;
                    }
                }
            }
            if relevant {
                ephemeral.push(asaroton_service::presence::presence_event(&user, &entry));
            }
        }
    }
    // Transaction IDs must be unique per transaction; ephemeral-only ones use the
    // receipt/typing positions so they never collide with event positions.
    let id = match upto {
        Some(upto) if !payload.is_empty() => {
            if open_upto != Some(upto) {
                let store = &services.store;
                store.set_appservice_position(&open_key, upto).await?;
            }
            upto.to_string()
        }
        _ => format!("e{}-{}-{}", now.receipts, now.typing, now.presence),
    };
    let transaction = (!payload.is_empty() || !ephemeral.is_empty()).then(|| {
        tracing::debug!(appservice = %a.id, events = payload.len(), ephemeral = ephemeral.len(), txn = %id, "appservice transaction made");
        let mut body = json!({ "events": payload });
        if a.receive_ephemeral {
            body["ephemeral"] = json!(ephemeral);
            body["de.sorunome.msc2409.ephemeral"] = json!(ephemeral);
        }
        (id, body)
    });
    Ok(Batch {
        transaction,
        upto,
        ephemeral: now,
        more: full || more_receipts || open_upto.is_some(),
    })
}

/// `PUT {url}/_matrix/app/v1/transactions/{txnId}`, until the appservice has taken it.
async fn send_transaction(a: &Appservice, id: &str, body: &Value) -> ServiceResult<()> {
    let base = a.url.as_deref().unwrap_or("").trim_end_matches('/');
    let client = plain_http();
    // As in `appservice_get`: the older path after any failure, whose first status counts.
    let mut failure = None;
    for path in [
        format!("{base}/_matrix/app/v1/transactions/{id}"),
        format!("{base}/transactions/{id}"),
    ] {
        let resp = client
            .put(&path)
            .bearer_auth(&a.hs_token)
            .json(body)
            .send()
            .await
            .map_err(|e| ServiceError::internal(format!("appservice request: {e}")))?;
        if resp.status().is_success() {
            tracing::debug!(appservice = %a.id, txn = %id, "appservice transaction sent");
            return Ok(());
        }
        if resp.status() != reqwest::StatusCode::NOT_FOUND {
            failure = failure.or(Some(resp.status()));
        }
    }
    Err(ServiceError::internal(match failure {
        Some(status) => format!("appservice answered {status}"),
        None => "appservice does not accept transactions".to_owned(),
    }))
}
