//! Telling the server's administrators about a new report (Sander, 2026-12-12).
//!
//! A report of an event, a room or a user used to wait until an operator looked through the
//! administration API; apps that promise an answer within a day need the operator to hear of
//! it. Each local administrator gets a server notice naming the kind of report, the reporter,
//! what was reported and the reason. A reporter's reports beyond [`ALERTS_PER_HOUR`] in an hour
//! are stored as always but not announced one by one, so that nobody can flood the
//! administrators; the next alert after the pause says how many were held back.

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, UserId};
use serde_json::json;

use crate::Services;

/// How many of one reporter's reports in an hour are announced each.
pub const ALERTS_PER_HOUR: u32 = 5;
const WINDOW: Duration = Duration::from_hours(1);
/// The longest reason quoted in an alert; the stored report keeps all of it.
const MOST_REASON_CHARS: usize = 500;
/// More administrators than this is no small server: alert the first ones only.
const MOST_ADMINS: i64 = 50;

/// What a report was about, as the alert names it.
#[derive(Clone, Debug)]
pub enum Reported {
    Event {
        room_id: OwnedRoomId,
        event_id: OwnedEventId,
        sender: OwnedUserId,
    },
    Room {
        room_id: OwnedRoomId,
    },
    User {
        user_id: OwnedUserId,
    },
}

#[derive(Clone, Debug)]
pub struct ReportAlert {
    pub reporter: OwnedUserId,
    pub reported: Reported,
    pub reason: Option<String>,
}

/// Per reporter: when its current hour began, how many alerts went out in it and how many
/// were held back.
#[derive(Default, Debug)]
pub struct AlertLimiter(DashMap<OwnedUserId, (Instant, u32, u32)>);

impl AlertLimiter {
    /// `Some(held_back_before)` if this report is announced, `None` if it is held back.
    fn admit(&self, reporter: &UserId, now: Instant) -> Option<u32> {
        let mut entry = self.0.entry(reporter.to_owned()).or_insert((now, 0, 0));
        let (start, sent, held) = &mut *entry;
        if now.duration_since(*start) >= WINDOW {
            let before = *held;
            *start = now;
            *sent = 1;
            *held = 0;
            return Some(before);
        }
        if *sent < ALERTS_PER_HOUR {
            *sent += 1;
            let before = *held;
            *held = 0;
            Some(before)
        } else {
            *held += 1;
            None
        }
    }

    /// Forget reporters whose hour is long over, so the map stays small.
    pub fn sweep(&self, now: Instant) {
        self.0
            .retain(|_, (start, _, held)| *held > 0 || now.duration_since(*start) < WINDOW);
    }
}

/// The text of an alert. Plain text only: the reason is the reporter's own words.
pub fn alert_text(alert: &ReportAlert, held_back_before: u32) -> String {
    let what = match &alert.reported {
        Reported::Event {
            room_id,
            event_id,
            sender,
        } => format!(
            "a message from {sender} in room {room_id}\nhttps://matrix.to/#/{room_id}/{event_id}"
        ),
        Reported::Room { room_id } => {
            format!("room {room_id}\nhttps://matrix.to/#/{room_id}")
        }
        Reported::User { user_id } => format!("user {user_id}"),
    };
    let mut text = format!("New report from {}: {what}", alert.reporter);
    match alert.reason.as_deref().map(str::trim) {
        Some(reason) if !reason.is_empty() => {
            let mut quoted: String = reason.chars().take(MOST_REASON_CHARS).collect();
            if reason.chars().count() > MOST_REASON_CHARS {
                quoted.push('…');
            }
            let _ = write!(text, "\nReason: {quoted}");
        }
        _ => text.push_str("\nNo reason given."),
    }
    if held_back_before > 0 {
        let _ = write!(
            text,
            "\n{held_back_before} earlier report(s) from {} in the past hour were stored without an alert each.",
            alert.reporter
        );
    }
    text.push_str("\nAll reports are listed in the administration API (event_reports, room_reports, user_reports).");
    text
}

impl Services {
    /// Tell the local administrators about a report that has just been stored. Failures are
    /// logged, never returned: the report itself is safe in the store.
    pub async fn alert_admins_of_report(&self, alert: ReportAlert) {
        if self.config.server_notices.is_none() {
            tracing::info!(reporter = %alert.reporter, "a report was stored; server notices are off, so no administrator was told");
            return;
        }
        let now = Instant::now();
        self.report_alerts.sweep(now);
        let Some(held_back_before) = self.report_alerts.admit(&alert.reporter, now) else {
            tracing::info!(reporter = %alert.reporter, "a report was stored; this reporter's alerts for the hour are used up");
            return;
        };
        let admins = match self
            .store
            .admin_users(&asaroton_store::AdminUserQuery {
                admins: Some(true),
                deactivated: Some(false),
                limit: MOST_ADMINS,
                ..Default::default()
            })
            .await
        {
            Ok((admins, _)) => admins,
            Err(e) => {
                tracing::warn!(error = %e, "a report was stored, but the administrators could not be listed to tell them");
                return;
            }
        };
        let body = alert_text(&alert, held_back_before);
        let content = json!({ "msgtype": "m.text", "body": body });
        let mut told = 0;
        for admin in admins {
            let admin = admin.user.user_id;
            match self
                .deliver_server_notice(&admin, "m.room.message", content.clone())
                .await
            {
                Ok(_) => told += 1,
                Err(e) => {
                    tracing::warn!(%admin, error = %e, "could not tell an administrator about a report");
                }
            }
        }
        if told == 0 {
            tracing::warn!(reporter = %alert.reporter, "a report was stored, but no administrator could be told: is any local account an administrator?");
        } else {
            tracing::info!(reporter = %alert.reporter, administrators = told, "administrators told about a report");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruma::{owned_event_id, owned_room_id, owned_user_id};

    #[test]
    fn a_reporter_gets_five_alerts_an_hour_and_the_next_says_how_many_were_held_back() {
        let limiter = AlertLimiter::default();
        let reporter = owned_user_id!("@a:example.org");
        let t0 = Instant::now();
        for _ in 0..ALERTS_PER_HOUR {
            assert_eq!(limiter.admit(&reporter, t0), Some(0));
        }
        assert_eq!(limiter.admit(&reporter, t0), None);
        assert_eq!(limiter.admit(&reporter, t0), None);
        // Another reporter is not affected.
        assert_eq!(
            limiter.admit(&owned_user_id!("@b:example.org"), t0),
            Some(0)
        );
        // An hour later the count starts again and the first alert says two were held back.
        let later = t0 + WINDOW;
        limiter.sweep(later);
        assert_eq!(limiter.admit(&reporter, later), Some(2));
        assert_eq!(limiter.admit(&reporter, later), Some(0));
    }

    #[test]
    fn the_sweep_forgets_quiet_reporters_but_not_held_back_counts() {
        let limiter = AlertLimiter::default();
        let t0 = Instant::now();
        let quiet = owned_user_id!("@quiet:example.org");
        let busy = owned_user_id!("@busy:example.org");
        limiter.admit(&quiet, t0);
        for _ in 0..=ALERTS_PER_HOUR {
            limiter.admit(&busy, t0);
        }
        limiter.sweep(t0 + WINDOW);
        assert!(!limiter.0.contains_key(&quiet));
        assert!(limiter.0.contains_key(&busy));
    }

    #[test]
    fn the_alert_names_what_was_reported_and_quotes_a_bounded_reason() {
        let alert = ReportAlert {
            reporter: owned_user_id!("@a:example.org"),
            reported: Reported::Event {
                room_id: owned_room_id!("!r:example.org"),
                event_id: owned_event_id!("$e"),
                sender: owned_user_id!("@spam:example.net"),
            },
            reason: Some("x".repeat(MOST_REASON_CHARS + 10)),
        };
        let text = alert_text(&alert, 3);
        assert!(text.starts_with("New report from @a:example.org: a message from @spam:example.net in room !r:example.org"));
        assert!(text.contains("https://matrix.to/#/!r:example.org/$e"));
        assert!(text.contains(&format!("Reason: {}…", "x".repeat(MOST_REASON_CHARS))));
        assert!(text.contains("3 earlier report(s)"));
        let user = ReportAlert {
            reporter: owned_user_id!("@a:example.org"),
            reported: Reported::User {
                user_id: owned_user_id!("@b:example.net"),
            },
            reason: Some("   ".into()),
        };
        let text = alert_text(&user, 0);
        assert!(text.contains("user @b:example.net"));
        assert!(text.contains("No reason given."));
        assert!(!text.contains("earlier report"));
    }
}
