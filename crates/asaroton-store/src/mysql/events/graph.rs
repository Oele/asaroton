use std::collections::{BTreeMap, BTreeSet};

use asaroton_core::Pdu;
use ruma::{EventId, OwnedEventId, RoomId};
use sqlx::{MySql, Transaction};

use super::{MySqlStore, parse_ids};
use crate::{Error, Result};

#[derive(sqlx::FromRow)]
pub(super) struct KnownEvent {
    pub(super) id: i64,
    room_pk: i64,
    exact_id: bool,
    pub(super) topo: i64,
    pub(super) stream_ordering: i64,
    pub(super) state_group: Option<i64>,
    pub(super) live_accepted: bool,
    pub(super) outlier: bool,
    pub(super) rejected: bool,
}

pub(super) async fn lookup(
    tx: &mut Transaction<'_, MySql>,
    room: i64,
    id: &EventId,
) -> Result<Option<KnownEvent>> {
    let identity = id.as_str().as_bytes();
    let row = sqlx::query_as::<_, KnownEvent>(
        "SELECT id,room_pk,event_id=? AS exact_id,topo,stream_ordering,state_group,outlier,rejected,
         (NOT rejected AND NOT soft_failed AND NOT outlier AND stream_ordering>0
          AND state_group IS NOT NULL) AS live_accepted
         FROM events WHERE event_hash=UNHEX(SHA2(?,256)) FOR SHARE",
    )
    .bind(identity)
    .bind(identity)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(known) = &row {
        if !known.exact_id {
            return Err(Error::Refused("event identity digest collision".into()));
        }
        if known.room_pk != room {
            return Err(Error::Refused("event ID belongs to another room".into()));
        }
    }
    Ok(row)
}

pub(super) async fn check_referring_rooms(
    tx: &mut Transaction<'_, MySql>,
    room: i64,
    id: &EventId,
) -> Result<()> {
    // Prev and auth edges may be written before their target. Check those
    // pending edges as well as known targets when establishing room ownership.
    let bytes = id.as_str().as_bytes();
    let other_room: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM event_edges p JOIN events e ON e.id=p.event_pk
                      WHERE p.prev_hash=UNHEX(SHA2(?,256)) AND p.prev_event_id=? AND e.room_pk<>?)
             OR EXISTS(SELECT 1 FROM event_auth a JOIN events e ON e.id=a.event_pk
                      WHERE a.auth_hash=UNHEX(SHA2(?,256)) AND a.auth_event_id=? AND e.room_pk<>?)",
    )
    .bind(bytes)
    .bind(bytes)
    .bind(room)
    .bind(bytes)
    .bind(bytes)
    .bind(room)
    .fetch_one(&mut **tx)
    .await?;
    if other_room {
        return Err(Error::Refused(
            "another room references this event ID".into(),
        ));
    }
    Ok(())
}

pub(super) type Predecessors<'a> = BTreeMap<&'a EventId, Option<i64>>;

pub(super) async fn references<'a>(
    tx: &mut Transaction<'_, MySql>,
    room: i64,
    pdu: &'a Pdu,
) -> Result<(Predecessors<'a>, BTreeSet<&'a EventId>)> {
    let mut prev: Predecessors<'a> = pdu
        .prev_events()
        .iter()
        .map(|id| (id.as_ref(), None))
        .collect();
    let auth: BTreeSet<&EventId> = pdu.auth_events().iter().map(AsRef::as_ref).collect();
    for target in prev
        .keys()
        .copied()
        .chain(auth.iter().copied())
        .collect::<BTreeSet<_>>()
    {
        if target == pdu.event_id() {
            return Err(Error::Refused("event references itself".into()));
        }
        if let Some(known) = lookup(tx, room, target).await? {
            if let Some(topo) = prev.get_mut(target) {
                *topo = Some(known.topo);
            }
        } else {
            check_referring_rooms(tx, room, target).await?;
        }
    }
    Ok((prev, auth))
}

pub(super) async fn write_links(
    tx: &mut Transaction<'_, MySql>,
    room: i64,
    pk: i64,
    id: &EventId,
    prev: &Predecessors<'_>,
    auth: &BTreeSet<&EventId>,
) -> Result<()> {
    for (&target, known_topo) in prev {
        let bytes = target.as_str().as_bytes();
        sqlx::query("INSERT INTO event_edges (event_pk,prev_event_id) VALUES (?,?)")
            .bind(pk)
            .bind(bytes)
            .execute(&mut **tx)
            .await?;
        if known_topo.is_none() {
            sqlx::query(
                "INSERT INTO missing_events (room_pk,event_id,referenced_by) VALUES (?,?,?)",
            )
            .bind(room)
            .bind(bytes)
            .bind(pk)
            .execute(&mut **tx)
            .await?;
        }
    }
    for target in auth {
        sqlx::query("INSERT INTO event_auth (event_pk,auth_event_id) VALUES (?,?)")
            .bind(pk)
            .bind(target.as_str().as_bytes())
            .execute(&mut **tx)
            .await?;
    }
    let bytes = id.as_str().as_bytes();
    sqlx::query("DELETE FROM missing_events WHERE room_pk=? AND event_hash=UNHEX(SHA2(?,256)) AND event_id=?")
        .bind(room).bind(bytes).bind(bytes).execute(&mut **tx).await?;
    Ok(())
}

pub(super) async fn set_extremities(
    tx: &mut Transaction<'_, MySql>,
    room: i64,
    extremities: &[OwnedEventId],
) -> Result<()> {
    sqlx::query("DELETE FROM forward_extremities WHERE room_pk=?")
        .bind(room)
        .execute(&mut **tx)
        .await?;
    for id in extremities.iter().collect::<BTreeSet<_>>() {
        let event = lookup(tx, room, id)
            .await?
            .ok_or(Error::NotFound("forward extremity"))?;
        sqlx::query("INSERT INTO forward_extremities (room_pk,event_pk) VALUES (?,?)")
            .bind(room)
            .bind(event.id)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

impl MySqlStore {
    /// Known events at the room's current forward extremities.
    pub async fn forward_extremities(&self, room: &RoomId) -> Result<Vec<OwnedEventId>> {
        let bytes = room.as_str().as_bytes();
        let ids = sqlx::query_scalar(
            "SELECT CONVERT(e.event_id USING utf8mb4) FROM forward_extremities f
             JOIN rooms r ON r.id=f.room_pk JOIN events e ON e.id=f.event_pk
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?",
        )
        .bind(bytes)
        .bind(bytes)
        .fetch_all(&self.pool)
        .await?;
        parse_ids(ids)
    }

    /// Missing predecessor IDs, deduplicated across all room events citing them.
    pub async fn missing_prev_events(&self, room: &RoomId) -> Result<Vec<OwnedEventId>> {
        let bytes = room.as_str().as_bytes();
        let ids = sqlx::query_scalar(
            "SELECT CONVERT(m.event_id USING utf8mb4) FROM missing_events m
             JOIN rooms r ON r.id=m.room_pk
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?",
        )
        .bind(bytes)
        .bind(bytes)
        .fetch_all(&self.pool)
        .await?;
        parse_ids(ids)
    }
}
