//! Who may be in a call. A token says whose it is and holds for an hour, and the SFU gives whoever
//! is connected a new one every few minutes; whether they may still be there is looked up here,
//! each time that somebody connects.

use std::time::Duration;

use asaroton_store::{RtcParticipant, RtcStanding, now_ts};
use serde_json::Value;

use super::{delegation::PARTICIPANT_RENEW_AGE_MS, jwt, livekit};
use crate::{Result, Services};

/// How long the database may take to say whether somebody may connect.
const ASKED_WITHIN: Duration = Duration::from_secs(5);

/// Why a connection to the SFU is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Not a token that this server gave out for its SFU, or one that has run out.
    InvalidToken,
    /// Its participant may not be in the call.
    Barred,
    /// It cannot be said now: the client is to try again.
    Unknown,
}

/// Why a participant that this server issued a token to may not be in the call any more, if that
/// is so. In a room that this server has left nobody may: it is not told who is there now.
fn why_barred(standing: &RtcStanding, room_is_here: bool) -> Option<&'static str> {
    if !standing.is_joined {
        Some("no longer in the room")
    } else if standing.is_device_gone {
        Some("device signed out")
    } else if standing.is_deactivated {
        Some("account deactivated")
    } else if standing.is_shadow_banned {
        Some("outgoing account restriction")
    } else if standing.is_locked {
        Some("account locked")
    } else if standing.is_suspended {
        Some("account suspended")
    } else if !room_is_here {
        Some("the server is no longer in the room")
    } else {
        None
    }
}

/// Somebody that this server issued a token to.
pub(super) struct Known {
    pub(super) participant: RtcParticipant,
    /// Why they may not be in the call, if that is so.
    pub(super) barred: Option<&'static str>,
}

impl Services {
    pub(super) async fn rtc_known(&self, lk_room: &str, identity: &str) -> Result<Option<Known>> {
        Ok(self.rtc_known_in(lk_room, &[identity]).await?.pop())
    }

    /// Those of these identities in a call that a token was issued to. Two queries, however many
    /// they are.
    pub(super) async fn rtc_known_in(
        &self,
        lk_room: &str,
        identities: &[&str],
    ) -> Result<Vec<Known>> {
        let standings = self.store.rtc_standings(lk_room, identities).await?;
        // A call is in one room.
        let Some(room_id) = standings.first().map(|s| &s.participant.room_id) else {
            return Ok(Vec::new());
        };
        let us = &self.config.server_name;
        let room_is_here = self.store.server_in_room(room_id, us).await?;
        let known = |standing: RtcStanding| Known {
            barred: why_barred(&standing, room_is_here),
            participant: standing.participant,
        };
        Ok(standings.into_iter().map(known).collect())
    }

    /// Whether the holder of this token may connect to the SFU now. A token that is not for
    /// joining a call is the SFU's to judge.
    pub async fn rtc_admit(&self, token: &str) -> std::result::Result<(), Refusal> {
        let keys = self.rtc.keys.as_ref().ok_or(Refusal::InvalidToken)?;
        let claims = jwt::verify(keys.api_secret(), token, livekit::now_secs())
            .ok()
            .filter(|claims| claims.get("iss").and_then(Value::as_str) == Some(keys.api_key()))
            .ok_or(Refusal::InvalidToken)?;
        if claims.pointer("/video/roomJoin").and_then(Value::as_bool) != Some(true) {
            return Ok(());
        }
        let text = |pointer| {
            claims
                .pointer(pointer)
                .and_then(Value::as_str)
                .unwrap_or("")
        };
        let (lk_room, identity) = (text("/video/room"), text("/sub"));
        let error = match tokio::time::timeout(ASKED_WITHIN, self.rtc_known(lk_room, identity))
            .await
        {
            Ok(Ok(None)) => {
                tracing::info!(
                    lk_room,
                    identity,
                    "SFU connection refused: no token was issued"
                );
                return Err(Refusal::Barred);
            }
            Ok(Ok(Some(Known {
                participant: p,
                barred,
            }))) => {
                if let Some(why) = barred {
                    tracing::info!(user_id = %p.user_id, room_id = %p.room_id, why, "SFU connection refused");
                    return Err(Refusal::Barred);
                }
                self.keep_rtc_record(&p).await;
                return Ok(());
            }
            Ok(Err(e)) => e.to_string(),
            Err(_) => "no answer in time".to_owned(),
        };
        // Whoever is in the call stays there, also with another connection.
        let there = match self.rtc.rooms() {
            Some(rooms) => rooms.list_participants(lk_room).await.is_ok_and(|list| {
                let is_it = |p: &livekit::Participant| p.is_connected() && p.identity == identity;
                list.iter().any(is_it)
            }),
            None => false,
        };
        tracing::warn!(
            lk_room,
            identity,
            there,
            error,
            "could not look up whether somebody may connect to the SFU"
        );
        if there { Ok(()) } else { Err(Refusal::Unknown) }
    }

    /// Whoever shows up has a token that may be younger than the record of the first: renews that
    /// in time, so that it is there for as long as they keep coming.
    pub(super) async fn keep_rtc_record(&self, p: &RtcParticipant) {
        let now = now_ts();
        if now - p.issued_ts <= PARTICIPANT_RENEW_AGE_MS {
            return;
        }
        let renewed = self
            .store
            .renew_rtc_participants(&p.lk_room, &[&p.lk_identity], now)
            .await;
        if let Err(e) = renewed {
            // The clean-up does it too, for whoever is connected then.
            tracing::warn!(user_id = %p.user_id, error = %e, "could not renew the record of a participant");
        }
    }
}

#[cfg(test)]
mod tests {
    use asaroton_store::{RtcParticipant, RtcStanding};
    use ruma::{room_id, user_id};

    use super::why_barred;

    #[test]
    fn only_a_member_with_an_account_in_good_standing_may_be_in_a_call() {
        let good = RtcStanding {
            participant: RtcParticipant {
                lk_room: "call".into(),
                lk_identity: "alice".into(),
                user_id: user_id!("@alice:example.org").to_owned(),
                device_id: Some("PHONE".into()),
                room_id: room_id!("!room:example.org").to_owned(),
                issued_ts: 1,
            },
            is_device_gone: false,
            is_joined: true,
            is_deactivated: false,
            is_locked: false,
            is_suspended: false,
            is_shadow_banned: false,
        };
        assert_eq!(why_barred(&good, true), None);
        assert!(why_barred(&good, false).is_some());
        let changes: [fn(&mut RtcStanding); 6] = [
            |s| s.is_device_gone = true,
            |s| s.is_joined = false,
            |s| s.is_deactivated = true,
            |s| s.is_locked = true,
            |s| s.is_suspended = true,
            |s| s.is_shadow_banned = true,
        ];
        for change in changes {
            let mut standing = good.clone();
            change(&mut standing);
            assert!(why_barred(&standing, true).is_some(), "{standing:?}");
        }
    }
}
