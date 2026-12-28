//! The SFU in Asaroton's own process (`[rtc.livekit] in_process = true`): Musivum, a port of
//! `LiveKit`'s media server, started from the configuration `asaroton livekit-config` writes
//! for `livekit-server`.
//!
//! It takes the three places where Asaroton otherwise reaches an external SFU:
//!
//! - the room calls (create and list rooms, list and remove participants) go to it directly
//!   ([`SfuRooms`]) instead of to `LiveKit`'s API over HTTP;
//! - its signalling routes are served under Asaroton's signalling path, instead of the relay
//!   to an external SFU, and it names the real TURN port itself, which the relay corrects
//!   for `livekit-server`;
//! - its events (who joined and left, rooms that closed) are handed to
//!   `Services::rtc_sfu_event` in the process; it sends no webhooks.
//!
//! Musivum runs on Asaroton's runtime and starts some threads of its own: see the
//! documentation of `musivum_server::embed`.
//!
//! When the server stops it is shut down for a restart: every participant is told to
//! reconnect (a leave with the action `RECONNECT`, reason `MIGRATION`), and the clients join
//! the server that comes up (seconds). The events of that shutdown carry the same reason, and
//! are not taken for participants leaving: their call memberships stay. Their delegated leaves
//! wait until they are back (see `SfuRooms::started_at`). After a crash the clients find their
//! session gone when they try to resume it, and are sent to join again all the same.

use std::{collections::VecDeque, path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use asaroton_service::{
    Services,
    lanes::Lanes,
    rtc::{
        SfuEvent,
        livekit::{ApiError, Participant, SfuRooms},
    },
};
use musivum::protocol::livekit;
use musivum_server::embed::{EmbedOptions, Embedded, call_context, twirp_code};
use tokio::sync::{RwLock, broadcast};

use crate::config::Config;

/// Of how many calls the events are handled at the same time: a leave that they send may wait for
/// the policy server of its room.
const CALLS_AT_ONCE: usize = 8;
/// How many events wait for their turn here. After that they wait in the SFU's channel, which
/// loses the oldest when it is full.
const MAX_WAITING: usize = 4096;

/// The SFU in the process. Its calls fail once it has been shut down.
pub struct InProcessSfu {
    embedded: RwLock<Option<Embedded>>,
    started_at: i64,
}

impl std::fmt::Debug for InProcessSfu {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessSfu").finish_non_exhaustive()
    }
}

/// What starting it gives: the SFU, the routes to serve under the signalling path, and its
/// events (taken before anything can happen, so that none is missed).
pub struct Started {
    pub sfu: Arc<InProcessSfu>,
    pub router: axum::Router,
    pub events: broadcast::Receiver<livekit::WebhookEvent>,
}

impl InProcessSfu {
    /// Starts the SFU with the media and TURN listeners of `[rtc.livekit]`.
    pub async fn start(config: &Config) -> anyhow::Result<Started> {
        let lk = config
            .rtc
            .livekit
            .as_ref()
            .context("[rtc.livekit] is not configured")?;
        anyhow::ensure!(
            lk.url.is_none(),
            "[rtc.livekit] in_process serves the signalling under Asaroton's own address: leave url out"
        );
        let yaml = crate::livekit_config::render_in_process(config, Path::new("[rtc.livekit]"))?;
        // Reading the configuration may ask STUN servers for the public address
        // (`sfu.external_ip`), which blocks.
        let conf = tokio::task::spawn_blocking(move || musivum::config::Config::new(&yaml, true))
            .await
            .context("reading the SFU's configuration")?
            .context("the SFU's configuration")?;
        let options = EmbedOptions {
            // Asaroton names the port TURN listens on: there is no load balancer on 443.
            advertised_turn_tls_port: lk.turn.as_ref().filter(|t| t.enabled).map(|t| t.tls_port),
            metrics: false,
            ..EmbedOptions::default()
        };
        let embedded = Embedded::start(conf, options)
            .await
            .context("starting the SFU in the process")?;
        let router = embedded.router();
        let events = embedded.events();
        tracing::info!(
            udp = ?lk.sfu.udp_ports,
            tcp = lk.sfu.tcp_port,
            turn_tls = lk.turn.as_ref().filter(|t| t.enabled).map(|t| t.tls_port),
            "SFU started in the process"
        );
        Ok(Started {
            sfu: Arc::new(Self {
                embedded: RwLock::new(Some(embedded)),
                started_at: asaroton_store::now_ts(),
            }),
            router,
            events,
        })
    }

    /// Ends the calls for a restart: the participants are sent to reconnect, and get until
    /// `timeout` to go before they are closed with the media and TURN listeners.
    pub async fn shutdown_for_restart(&self, timeout: Duration) {
        if let Some(embedded) = self.embedded.write().await.take() {
            embedded.shutdown_for_restart(timeout).await;
            tracing::info!("SFU in the process stopped; its participants were sent to reconnect");
        }
    }
}

/// Hands the SFU's events to the homeserver until the SFU stops: in order for each call, for
/// several calls at the same time.
pub fn forward_events(events: broadcast::Receiver<livekit::WebhookEvent>, services: Arc<Services>) {
    tokio::spawn(per_call(events, move |event| {
        let services = Arc::clone(&services);
        async move { handle(&event, &services).await }
    }));
}

async fn handle(event: &livekit::WebhookEvent, services: &Arc<Services>) {
    let participant = event.participant.as_ref();
    let event = SfuEvent {
        kind: &event.event,
        lk_room: event.room.as_ref().map_or("", |r| r.name.as_str()),
        identity: participant.map_or("", |p| p.identity.as_str()),
        disconnect_reason: participant.map_or("", |p| p.disconnect_reason().as_str_name()),
        room_end_reason: event.room_end_reason().as_str_name(),
    };
    tracing::debug!(?event, "SFU event");
    if let Err(e) = services.rtc_sfu_event(event).await {
        tracing::warn!(error = %e, kind = event.kind, "handling an SFU event failed");
    }
}

async fn per_call<F: Future<Output = ()> + Send + 'static>(
    mut events: broadcast::Receiver<livekit::WebhookEvent>,
    handle: impl Fn(livekit::WebhookEvent) -> F,
) {
    let call_of = |event: &livekit::WebhookEvent| {
        (event.room.as_ref()).map_or_else(String::new, |r| r.name.clone())
    };
    let mut waiting: VecDeque<(String, livekit::WebhookEvent)> = VecDeque::new();
    let mut calls: Lanes<String, ()> = Lanes::default();
    let mut open = true;
    while open || !waiting.is_empty() || !calls.is_empty() {
        while calls.len() < CALLS_AT_ONCE
            && let Some(next) = waiting
                .iter()
                .position(|(call, _)| !calls.keys().any(|busy| busy == call))
            && let Some((call, event)) = waiting.remove(next)
        {
            calls.start(call, handle(event));
        }
        tokio::select! {
            _ = calls.next_done() => {}
            event = events.recv(), if open && waiting.len() < MAX_WAITING => match event {
                Ok(event) => waiting.push_back((call_of(&event), event)),
                // The delegation worker's poll catches what was lost.
                Err(broadcast::error::RecvError::Lagged(lost)) => {
                    tracing::warn!(lost, "SFU events were lost: handling them fell behind");
                }
                Err(broadcast::error::RecvError::Closed) => open = false,
            }
        }
    }
}

fn stopped() -> ApiError {
    ApiError::Transport("the SFU in the process has stopped".to_owned())
}

fn api_error(err: &musivum::service::Error) -> ApiError {
    ApiError::Remote {
        status: 0,
        code: twirp_code(err),
        message: err.to_string(),
    }
}

#[async_trait::async_trait]
impl SfuRooms for InProcessSfu {
    async fn create_room(&self, name: &str) -> Result<(), ApiError> {
        let guard = self.embedded.read().await;
        let embedded = guard.as_ref().ok_or_else(stopped)?;
        embedded
            .create_room(livekit::CreateRoomRequest {
                name: name.to_owned(),
                empty_timeout: 300,
                departure_timeout: 20,
                max_participants: 0,
                ..Default::default()
            })
            .await
            .map(|_| ())
            .map_err(|e| api_error(&e))
    }

    async fn list_rooms(&self) -> Result<Vec<String>, ApiError> {
        let service = {
            let guard = self.embedded.read().await;
            Arc::clone(&guard.as_ref().ok_or_else(stopped)?.state().room_service)
        };
        // Musivum wants its room service called where blocking is allowed.
        let listed = tokio::task::spawn_blocking(move || {
            service.list_rooms(&call_context(""), &livekit::ListRoomsRequest::default())
        });
        match listed.await {
            Ok(Ok(response)) => Ok(response.rooms.into_iter().map(|room| room.name).collect()),
            Ok(Err(e)) => Err(api_error(&e)),
            Err(e) => Err(ApiError::Transport(e.to_string())),
        }
    }

    async fn list_participants(&self, room: &str) -> Result<Vec<Participant>, ApiError> {
        let guard = self.embedded.read().await;
        let embedded = guard.as_ref().ok_or_else(stopped)?;
        match embedded
            .list_participants(livekit::ListParticipantsRequest {
                room: room.to_owned(),
            })
            .await
        {
            Ok(response) => Ok(response
                .participants
                .into_iter()
                .map(|p| Participant {
                    state: livekit::participant_info::State::try_from(p.state)
                        .map_or("ACTIVE", |s| s.as_str_name())
                        .to_owned(),
                    identity: p.identity,
                })
                .collect()),
            Err(e) => {
                let err = api_error(&e);
                if err.is_not_found() {
                    Ok(Vec::new())
                } else {
                    Err(err)
                }
            }
        }
    }

    async fn remove_participant(&self, room: &str, identity: &str) -> Result<(), ApiError> {
        let guard = self.embedded.read().await;
        let embedded = guard.as_ref().ok_or_else(stopped)?;
        match embedded
            .remove_participant(livekit::RoomParticipantIdentity {
                room: room.to_owned(),
                identity: identity.to_owned(),
                ..Default::default()
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                let err = api_error(&e);
                if err.is_not_found() { Ok(()) } else { Err(err) }
            }
        }
    }

    fn started_at(&self) -> Option<i64> {
        Some(self.started_at)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use musivum::protocol::livekit;
    use tokio::{sync::broadcast, time::Instant};

    use super::{CALLS_AT_ONCE, per_call};

    fn event(call: &str, kind: &str) -> livekit::WebhookEvent {
        livekit::WebhookEvent {
            event: kind.to_owned(),
            room: Some(livekit::Room {
                name: call.to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// Hands over the events, each of which takes a second in a call named "slow…"; gives in
    /// which order they were done, and after how many seconds.
    async fn handled(events: &[(&str, &str)]) -> Vec<(String, u64)> {
        let (tx, rx) = broadcast::channel(events.len());
        for (call, kind) in events {
            tx.send(event(call, kind)).unwrap();
        }
        drop(tx);
        let started = Instant::now();
        let done = Arc::new(std::sync::Mutex::new(Vec::new()));
        per_call(rx, |event| {
            let done = Arc::clone(&done);
            async move {
                if event.room.unwrap().name.starts_with("slow") {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                done.lock()
                    .unwrap()
                    .push((event.event, started.elapsed().as_secs()));
            }
        })
        .await;
        std::mem::take(&mut *done.lock().unwrap())
    }

    #[tokio::test(start_paused = true)]
    async fn the_events_of_a_call_stay_in_order_and_hold_up_no_other_call() {
        let done = handled(&[
            ("slow", "a1"),
            ("slow", "a2"),
            ("fast", "b1"),
            ("slow", "a3"),
            ("fast", "b2"),
        ])
        .await;
        let expected = [("b1", 0), ("b2", 0), ("a1", 1), ("a2", 2), ("a3", 3)];
        assert_eq!(done, expected.map(|(kind, at)| (kind.to_owned(), at)));
    }

    #[tokio::test(start_paused = true)]
    async fn only_some_calls_are_handled_at_once() {
        let calls: Vec<_> = (0..=CALLS_AT_ONCE).map(|n| format!("slow{n}")).collect();
        let events: Vec<_> = calls.iter().map(|call| (call.as_str(), "x")).collect();
        let done = handled(&events).await;
        assert_eq!(done.len(), CALLS_AT_ONCE + 1);
        assert_eq!(done.last(), Some(&("x".to_owned(), 2)));
    }
}
