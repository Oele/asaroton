//! Inspect history retained on this homeserver, including rooms the operator has not joined.
use super::admin::{parse_room, require_admin, respond, room_info};
use super::rooms::{RelTypeFilter, client_event, matches_message_filter};
use crate::{AppState, Error, Result};
use asaroton_service::rooms::timeline::StreamToken;
use asaroton_store::{Direction, StoredEvent};
use axum::{
    Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use ruma::{
    OwnedEventId, OwnedRoomId, RoomId,
    api::client::filter::{LazyLoadOptions, RoomEventFilter},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashSet;

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route(
        "/_synapse/admin/v1/fetch_event/{event_id}",
        get(fetch_event),
    )
    .route(
        "/_synapse/admin/v1/rooms/{room_id}/hierarchy",
        get(hierarchy),
    )
    .route("/_synapse/admin/v1/rooms/{room_id}/messages", get(messages))
    .route(
        "/_synapse/admin/v1/rooms/{room_id}/context/{event_id}",
        get(context),
    )
    .route(
        "/_synapse/admin/v1/rooms/{room_id}/forward_extremities",
        get(extremities).delete(trim_extremities),
    )
}

async fn fetch_event(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&s, &headers).await?;
            let eid = OwnedEventId::try_from(id)
                .map_err(|_| Error::invalid_param("Supply the Matrix ID of a stored event."))?;
            let row =
                s.store.get_event(&eid).await?.ok_or_else(|| {
                    Error::not_found("This homeserver has no copy of that event.")
                })?;
            let mut pdu = asaroton_core::canonical::to_json_value(row.pdu.to_federation_json());
            pdu["event_id"] = json!(row.pdu.event_id());
            pdu["room_id"] = json!(row.pdu.room_id());
            Ok((StatusCode::OK, json!({"event":pdu})))
        }
        .await,
    )
}

#[derive(Deserialize)]
struct SpacePage {
    from: Option<usize>,
    max_depth: Option<usize>,
    limit: Option<usize>,
}

async fn hierarchy(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<SpacePage>,
) -> Response {
    respond(
        async {
            require_admin(&s, &headers).await?;
            let root = parse_room(&id)?;
            room_info(&s, &root).await?;
            let skip = q.from.unwrap_or(0);
            let limit = q.limit.unwrap_or(50).clamp(1, 1000);
            let mut stack = vec![(root, 0)];
            let mut seen = HashSet::new();
            let mut rows = Vec::new();
            let mut known = 0;
            let mut more = false;
            while let Some((room, depth)) = stack.pop() {
                if !seen.insert(room.clone()) || !s.store.room_exists(&room).await? {
                    continue;
                }
                if rows.len() == limit {
                    more = true;
                    break;
                }
                let children = s.space_children(&room).await?;
                if q.max_depth.is_none_or(|max| depth < max) {
                    stack.extend(children.iter().rev().filter_map(|ev| {
                        Some((
                            OwnedRoomId::try_from(ev.get("state_key")?.as_str()?).ok()?,
                            depth + 1,
                        ))
                    }));
                }
                if known >= skip {
                    let mut summary = s.room_summary_json(&room).await?;
                    summary["children_state"] = json!(children);
                    rows.push(summary);
                }
                known += 1;
            }
            let mut res = json!({"rooms":rows});
            if more {
                res["next_batch"] = json!(known.to_string());
            }
            Ok((StatusCode::OK, res))
        }
        .await,
    )
}

async fn resolve_room(s: &AppState, id: &str) -> Result<OwnedRoomId> {
    if id.starts_with('#') {
        let alias = ruma::OwnedRoomAliasId::try_from(id)
            .map_err(|_| Error::invalid_param("Supply a Matrix room alias or room ID."))?;
        Ok(super::rooms::lookup_alias(s, &alias).await?.room_id)
    } else {
        parse_room(id)
    }
}

async fn extremities(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    respond(async {
        require_admin(&s,&headers).await?;
        let room=resolve_room(&s,&id).await?;
        room_info(&s,&room).await?;
        let ids=s.store.forward_extremities(&room).await?;
        let events=s.store.get_events(&ids).await?;
        let rows: Vec<_>=events.iter().map(|ev|json!({"event_id":ev.pdu.event_id(),"state_group":ev.state_group,"depth":ev.pdu.depth(),"received_ts":ev.received_ts})).collect();
        Ok((StatusCode::OK,json!({"count":rows.len(),"results":rows})))
    }.await)
}

async fn trim_extremities(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&s, &headers).await?;
            let room = resolve_room(&s, &id).await?;
            let _writer = s.lock_room(&room).await;
            room_info(&s, &room).await?;
            let ids = s.store.forward_extremities(&room).await?;
            if ids.len() < 2 {
                return Ok((StatusCode::OK, json!({"deleted":0})));
            }
            let events = s.store.get_events(&ids).await?;
            let tip = events
                .iter()
                .max_by_key(|e| (e.pdu.depth(), e.stream_ordering))
                .ok_or_else(|| Error::internal("No stored event matches the current room tips."))?;
            s.store
                .set_forward_extremities(&room, &[tip.pdu.event_id().to_owned()])
                .await?;
            // One from when the room had only that tip has an older state.
            s.forget_room_context(&room);
            Ok((StatusCode::OK, json!({"deleted":ids.len()-1})))
        }
        .await,
    )
}

#[derive(Deserialize)]
struct Page {
    limit: Option<usize>,
    from: Option<String>,
    to: Option<String>,
    dir: Option<String>,
    filter: Option<String>,
}

impl Page {
    fn filter(&self) -> Result<(RoomEventFilter, RelTypeFilter)> {
        let raw: Value = serde_json::from_str(self.filter.as_deref().unwrap_or("{}"))
            .map_err(|_| Error::invalid_param("The room event filter must be a JSON object."))?;
        let rel = RelTypeFilter::from_filter_json(&raw);
        let filter = serde_json::from_value(raw)
            .map_err(|_| Error::invalid_param("Check the fields of the room event filter."))?;
        Ok((filter, rel))
    }
    fn token(v: Option<&str>) -> Result<Option<i64>> {
        v.map(|s| {
            StreamToken::parse(s).map(|t| t.0).ok_or_else(|| {
                Error::invalid_param(
                    "Use a pagination token previously returned by this homeserver.",
                )
            })
        })
        .transpose()
    }
}

fn applies(ev: &StoredEvent, f: &RoomEventFilter, rel: &RelTypeFilter) -> bool {
    let room = ev.pdu.room_id();
    !f.not_rooms.iter().any(|r| r == room)
        && f.rooms
            .as_ref()
            .is_none_or(|rooms| rooms.iter().any(|r| r == room))
        && matches_message_filter(ev, f, rel)
}

async fn members(
    s: &AppState,
    room: &RoomId,
    events: &[StoredEvent],
    f: &RoomEventFilter,
    context: bool,
) -> Result<Vec<Value>> {
    let lazy = matches!(f.lazy_load_options, LazyLoadOptions::Enabled { .. });
    if !context && !lazy {
        return Ok(vec![]);
    }
    let senders: HashSet<_> = events.iter().map(|e| e.pdu.sender().as_str()).collect();
    Ok(s.store
        .current_state_pdus(room)
        .await?
        .iter()
        .filter(|ev| {
            if ev.pdu.event_type().to_string() == "m.room.member" {
                !lazy || ev.pdu.state_key().is_some_and(|k| senders.contains(k))
            } else {
                context
            }
        })
        .map(client_event)
        .collect())
}

async fn messages(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<Page>,
) -> Response {
    respond(async {
        require_admin(&s,&headers).await?;
        let room=parse_room(&id)?;
        room_info(&s,&room).await?;
        let dir=match q.dir.as_deref().unwrap_or("f") {"f"=>Direction::Forwards,"b"=>Direction::Backwards,_=>return Err(Error::invalid_param("Select f or b for pagination."))};
        let (f,rel)=q.filter()?;
        let backwards=dir==Direction::Backwards;
        let from=match Page::token(q.from.as_deref())? {Some(from)=>from,None if backwards=>s.store.max_stream_ordering().await?,None=>i64::MIN};
        let to=Page::token(q.to.as_deref())?.map(|t| if backwards {t.saturating_add(1)}else{t});
        let mut cursor=if backwards{from.saturating_add(1)}else{from};
        let limit=q.limit.unwrap_or(10).clamp(1,1000);
        let mut entries=vec![];
        let mut exhausted=false;
        for _ in 0..20 {
            let needed=limit-entries.len();
            let batch=s.store.room_events_in_range(&room,cursor,to,dir,needed).await?;
            exhausted=batch.len()<needed;
            if let Some(last)=batch.last(){cursor=last.stream_ordering;}
            entries.extend(batch.into_iter().filter(|e| applies(e,&f,&rel)));
            if exhausted || entries.len()==limit{break;}
        }
        let mut res=json!({"start":StreamToken(from).to_string(),"chunk":s.client_events(&entries,None).await?,"state":members(&s,&room,&entries,&f,false).await?});
        if !exhausted {res["end"]=json!(StreamToken(if backwards{cursor.saturating_sub(1)}else{cursor}).to_string());}
        Ok((StatusCode::OK,res))
    }.await)
}

async fn context(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path((id, eid)): Path<(String, String)>,
    Query(q): Query<Page>,
) -> Response {
    respond(async {
        require_admin(&s,&headers).await?;
        let room=parse_room(&id)?;
        let eid=OwnedEventId::try_from(eid).map_err(|_|Error::invalid_param("The event identifier is malformed."))?;
        let anchor=s.store.get_event(&eid).await?.filter(|e|e.pdu.room_id()==room && !e.outlier && !e.soft_failed).ok_or_else(||Error::not_found("This room has no visible local copy of that event."))?;
        let limit=q.limit.unwrap_or(10).min(1000);
        let (f,rel)=q.filter()?;
        let mut before=s.store.room_events_in_range(&room,anchor.stream_ordering,None,Direction::Backwards,limit/2).await?;
        let mut after=s.store.room_events_in_range(&room,anchor.stream_ordering,None,Direction::Forwards,limit-limit/2).await?;
        let start=before.last().map_or(anchor.stream_ordering,|e|e.stream_ordering).saturating_sub(1);
        let end=after.last().map_or(anchor.stream_ordering,|e|e.stream_ordering);
        before.retain(|e|applies(e,&f,&rel));after.retain(|e|applies(e,&f,&rel));
        let mut res=json!({"start":StreamToken(start).to_string(),"end":StreamToken(end).to_string(),
            "event":s.client_event(&anchor,None).await?,"events_before":s.client_events(&before,None).await?,"events_after":s.client_events(&after,None).await?});
        before.push(anchor);before.extend(after);
        res["state"]=json!(members(&s,&room,&before,&f,true).await?);
        Ok((StatusCode::OK,res))
    }.await)
}
