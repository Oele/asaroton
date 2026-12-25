//! Outbound backfill: fetch older history from other servers when clients paginate past
//! what we hold.

use asaroton_core::Pdu;
use ruma::{OwnedEventId, RoomId, UInt, api::federation::backfill::get_backfill};

use crate::{Federation, Result, receive::Arrival};

/// Servers asked at most in one backfill.
const MOST_SERVERS_ASKED: usize = 5;

impl Federation {
    /// Fetch up to `limit` older events for the room from any other server in it, store them
    /// as backfilled history, and return how many new events were stored.
    pub async fn backfill_room(&self, room_id: &RoomId, limit: usize) -> Result<usize> {
        let services = &self.services;
        // Continue from the gaps in the timeline itself; the prev events of outlier state
        // events (a join's auth chain reaches back to the room's creation) are not history.
        let mut from: Vec<OwnedEventId> = services.store.backfill_points(room_id, 5).await?;
        if from.is_empty() {
            from = services.store.backward_extremities(room_id).await?;
        }
        if from.is_empty() {
            return Ok(0);
        }
        from.truncate(5);
        // The servers with the most members first: the likeliest to hold the history. They
        // were asked in the order of their names, and the first that answered with anything
        // new ended the search: a server whose name sorted first could end everyone's history
        // (tracker #150).
        let mut members_per_server: std::collections::HashMap<ruma::OwnedServerName, usize> =
            std::collections::HashMap::new();
        for m in services.store.members(room_id, Some("join")).await? {
            *members_per_server
                .entry(m.user_id.server_name().to_owned())
                .or_default() += 1;
        }
        let mut servers = services.remote_servers_in_room(room_id).await?;
        servers.sort_by_key(|s| std::cmp::Reverse(members_per_server.get(s).copied().unwrap_or(0)));
        servers.truncate(MOST_SERVERS_ASKED);
        // What fills the gaps: the prev events of the points we continue from, or the points
        // themselves where we lack them (backward extremities). An answer that holds none of
        // them does not reach back from where we asked.
        let mut wanted: std::collections::HashSet<OwnedEventId> = from.iter().cloned().collect();
        for stored in services.store.get_events(&from).await? {
            wanted.remove(stored.pdu.event_id());
            wanted.extend(stored.pdu.prev_events().iter().cloned());
        }
        let room = services.store.get_room(room_id).await?.ok_or_else(|| {
            crate::Error::Protocol("This room is not known to this server.".into())
        })?;
        let rules = asaroton_core::room_version::rules(&room.room_version)?;
        let limit = limit.clamp(1, 100);
        for server in servers {
            let req = get_backfill::v1::Request::new(
                room_id.to_owned(),
                from.clone(),
                UInt::try_from(limit).unwrap_or(UInt::MAX),
            );
            // At most 100 events of 64 KiB, not the 512 MiB of a join (#156).
            let resp = match self
                .client
                .send_bounded(&server, req, crate::client::MAX_SMALL_LONG_RESPONSE_BYTES)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    tracing::debug!(%server, error = %e, "backfill request failed");
                    continue;
                }
            };
            let mut pdus: Vec<Pdu> = Vec::new();
            let mut left_out = crate::receive::LeftOut::default();
            for raw in resp.pdus {
                match self
                    .verified_event_of_room(
                        &server,
                        raw.get(),
                        room_id,
                        &rules,
                        "backfill",
                        Some(&room.room_version),
                    )
                    .await
                {
                    Ok(p) => pdus.push(p),
                    Err(e) => left_out.note(&e),
                }
            }
            left_out.report(&server, room_id, "backfill");
            let ids: Vec<OwnedEventId> = pdus.iter().map(|p| p.event_id().to_owned()).collect();
            let have: std::collections::HashSet<OwnedEventId> = services
                .store
                .have_events(&ids)
                .await?
                .into_iter()
                .collect();
            // Outliers we already hold (from a join's auth chain) still need to become history.
            let mut new: Vec<Pdu> = Vec::new();
            for p in pdus {
                let stored = services.store.get_event(p.event_id()).await?;
                if !have.contains(p.event_id()) || stored.is_some_and(|e| e.outlier) {
                    new.push(p);
                }
            }
            if new.is_empty() {
                continue;
            }
            if !wanted.is_empty() && !new.iter().any(|p| wanted.contains(p.event_id())) {
                tracing::debug!(%server, %room_id, "backfill answer does not reach back from where we asked");
                continue;
            }
            // Oldest first for processing; the reserved orderings run the other way so the
            // oldest event ends up earliest in the stream.
            new.sort_by_key(|p| u64::from(p.depth()));
            let mut orderings = services.store.reserve_backfill_orderings(new.len()).await?;
            orderings.reverse();
            let mut stored = 0usize;
            for (p, so) in new.into_iter().zip(orderings) {
                match self
                    .process_pdu_inner(&server, p.clone(), &rules, true, Arrival::Alone, Some(so))
                    .await
                {
                    Ok(crate::receive::Outcome::Rejected(reason)) => {
                        tracing::debug!(event_id = %p.event_id(), %reason, "backfilled event rejected");
                    }
                    Ok(_) => stored += 1,
                    Err(e) => {
                        tracing::warn!(event_id = %p.event_id(), error = %e, "backfill processing failed");
                    }
                }
            }
            // An answer of which nothing could be stored (all of it rejected) is no answer:
            // the next server is asked.
            if stored > 0 {
                return Ok(stored);
            }
        }
        Ok(0)
    }
}
