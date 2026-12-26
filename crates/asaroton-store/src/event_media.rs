//! Which events name a file that was uploaded here (MSC2278).
//!
//! Whoever uploaded a file can have it deleted, but not while an event still shows it. To find
//! that out without reading every event, `event_media` has a row for each such file that an event
//! names: from the moment the event is stored until it is redacted or removed. The events of
//! before are gone through once, a batch at a time, by a job that the migration queues.
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use ruma::{OwnedServerName, ServerName};
use serde_json::value::RawValue;

use crate::{MediaInfo, Result};

/// Why a file has to stay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaHold {
    /// An administrator protected it.
    Protected,
    /// A user of this server has it as avatar, or an event that is not redacted names it. The edit
    /// of an event that is redacted does not count, nor does an event that this server did not
    /// accept: nobody here is shown those.
    InUse,
    /// The events of before have not all been gone through, and it was here at the time.
    NotYetKnown,
}

#[async_trait]
pub trait EventMediaStore: Send + Sync {
    /// Tell the store the name of this server, by which the files uploaded here are named. It
    /// keeps track of them from then on, so this comes before the first event is stored.
    fn set_server_name(&self, name: &ServerName);
    /// What keeps a file that was uploaded here, as far as the server can see: in an encrypted
    /// room it cannot.
    async fn media_hold(&self, file: &MediaInfo) -> Result<Option<MediaHold>>;
    /// Go through at most one batch of the events of before, with its checkpoint. False when
    /// there is nothing left to do.
    async fn event_media_step(&self) -> Result<bool>;
}

/// The name of this server, once the store has been told.
#[derive(Clone, Debug, Default)]
pub(crate) struct OwnName(Arc<OnceLock<OwnedServerName>>);

impl OwnName {
    pub(crate) fn set(&self, name: &ServerName) {
        // It never changes, so a second time says the same.
        let _ = self.0.set(name.to_owned());
    }

    pub(crate) fn get(&self) -> Option<&ServerName> {
        self.0.get().map(AsRef::as_ref)
    }
}

/// How many files one event can keep. An event is at most 64 KiB, so without a bound a single one
/// could add more than a thousand rows.
const PER_EVENT: usize = 100;
/// The longest ID that is looked for. The server makes shorter ones.
const LONGEST_ID: usize = 255;

/// What every URI of a file of `server` begins with.
pub(crate) fn uri_start(server: &ServerName) -> String {
    format!("mxc://{server}/")
}

/// The IDs of the files of `server` that are named in `json`, each once: wherever the URI is, also
/// in the middle of a text. The JSON is canonical, in which a slash is not escaped.
pub(crate) fn files_named_in(server: &ServerName, json: &str) -> Vec<String> {
    let mut files: Vec<String> = Vec::new();
    for rest in json.split(uri_start(server).as_str()).skip(1) {
        let id = rest
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
            .next()
            .unwrap_or_default();
        if id.is_empty() || id.len() > LONGEST_ID || files.iter().any(|file| file == id) {
            continue;
        }
        files.push(id.to_owned());
        if files.len() == PER_EVENT {
            break;
        }
    }
    files
}

/// The content of an event as it is stored.
pub(crate) fn content_in(event: &str) -> &str {
    #[derive(serde::Deserialize)]
    struct Stored<'a> {
        #[serde(borrow)]
        content: &'a RawValue,
    }
    serde_json::from_str::<Stored<'_>>(event).map_or(event, |stored| stored.content.get())
}

pub(crate) const BATCH: i64 = 500;
pub(crate) const JOB: &str =
    "SELECT j.cursor_pos,j.end_pos,j.item_count,j.repaired FROM background_jobs j
    JOIN background_control c ON c.singleton=1
    WHERE c.enabled AND j.job_name='event_media' AND j.phase IN ('queued','active')";

/// `$record` files what an event names, by the `$key` that `event_media` has for it. `$edited`
/// selects the event that `e` relates to as `t`, with the type of the relation in `$relation`, and
/// `$room` is the column with the room of an event. `$by_id` are the conditions that find a row of
/// `media` through its index.
macro_rules! event_media_store {
    ($store:ident,$driver:ident,$read:ident,$write:ident,$key_type:ty,$record:path,$key:literal,$of_event:literal,$find:literal,
     ($edited:literal,$relation:literal,$room:literal),
     ($by_server:literal,$by_id:literal,$end:literal)) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::EventMediaStore for $store {
            fn set_server_name(&self, name: &ruma::ServerName) {
                self.own_name.set(name);
            }

            async fn media_hold(
                &self,
                file: &crate::MediaInfo,
            ) -> crate::Result<Option<crate::MediaHold>> {
                use crate::MediaHold;
                if self.own_name.get() != Some(&*file.server_name) {
                    return Err(crate::Error::Refused(
                        "what names the files of another server is not kept".into(),
                    ));
                }
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(concat!(
                    "SELECT EXISTS (SELECT 1 FROM media m WHERE m.protected_media AND ",
                    $by_server
                ));
                query
                    .push_bind(file.server_name.as_str())
                    .push(concat!($end, " AND ", $by_id))
                    .push_bind(&file.media_id)
                    .push(concat!(
                        $end,
                        "), EXISTS (SELECT 1 FROM users WHERE avatar_url="
                    ))
                    .push_bind(format!(
                        "{}{}",
                        crate::event_media::uri_start(&file.server_name),
                        file.media_id
                    ))
                    // A row can outlive the redaction, if the job wrote it at the same moment.
                    .push(concat!(
                        "), EXISTS (SELECT 1 FROM event_media n JOIN events e ON ",
                        $of_event,
                        " WHERE e.original_json IS NULL AND NOT e.rejected AND NOT e.soft_failed
                             AND n.media_id="
                    ))
                    .push_bind(&file.media_id)
                    // An edit names the file again, but is not shown once the event that it edits is
                    // redacted. What claims to be an edit and cannot be one counts like the rest.
                    .push(concat!(
                        " AND NOT EXISTS (SELECT 1 FROM ",
                        $edited,
                        " AND ",
                        $relation,
                        "='m.replace' AND e.state_key IS NULL AND t.original_json IS NOT NULL
                             AND t.sender=e.sender AND t.event_type=e.event_type AND t.",
                        $room,
                        "=e.",
                        $room,
                        ")"
                    ))
                    .push(
                        "), EXISTS (SELECT 1 FROM background_jobs
                             WHERE job_name='event_media' AND phase<>'complete' AND requested_ts>=",
                    )
                    .push_bind(file.created_ts)
                    .push(")");
                let (protected, avatar, named, unknown): (bool, bool, bool, bool) =
                    query.build_query_as().fetch_one(&self.$read).await?;
                Ok(if protected {
                    Some(MediaHold::Protected)
                } else if avatar || named {
                    Some(MediaHold::InUse)
                } else {
                    unknown.then_some(MediaHold::NotYetKnown)
                })
            }

            async fn event_media_step(&self) -> crate::Result<bool> {
                use crate::event_media::{BATCH, JOB, content_in, files_named_in, uri_start};
                let Some(server) = self.own_name.get() else {
                    return Ok(false);
                };
                // Read before the transaction: no writer lock while idle or during a long read.
                let job: Option<(i64, i64, i64, i64)> =
                    sqlx::query_as(JOB).fetch_optional(&self.$read).await?;
                let Some((cursor, end, seen, before)) = job else {
                    return Ok(false);
                };
                let begin = std::time::Instant::now();
                // By position, up to the last event there is. An event of before that moves in the
                // meantime comes past later, as it moves up; or it moves behind the history, and
                // that write files what it names, like the write of a new event.
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(concat!(
                    "SELECT stream_ordering,",
                    $key,
                    ",CASE WHEN original_json IS NULL AND ",
                    $find,
                    "(json,"
                ));
                query
                    .push_bind(uri_start(server))
                    .push(")>0 THEN json END FROM events WHERE stream_ordering>")
                    .push_bind(cursor)
                    .push(" ORDER BY stream_ordering LIMIT ")
                    .push_bind(BATCH);
                let rows: Vec<(i64, $key_type, Option<String>)> =
                    query.build_query_as().fetch_all(&self.$read).await?;
                let mut tx = self.$write.begin().await?;
                // One step at a time, also with two instances of the server.
                sqlx::query("UPDATE background_control SET enabled=enabled WHERE singleton=1")
                    .execute(&mut *tx)
                    .await?;
                let now: Option<(i64, i64, i64, i64)> =
                    sqlx::query_as(JOB).fetch_optional(&mut *tx).await?;
                if now != job {
                    tx.rollback().await?;
                    return Ok(true);
                }
                let mut found = 0_i64;
                for (_, event, json) in &rows {
                    let Some(json) = json else { continue };
                    let files = files_named_in(server, content_in(json));
                    let filed = $record(&mut tx, event, server, &files).await?;
                    found += i64::try_from(filed).unwrap_or(0);
                }
                let read = i64::try_from(rows.len()).unwrap_or(BATCH);
                let reached = rows.last().map_or(cursor, |(position, _, _)| *position);
                let done = read < BATCH;
                let elapsed = i64::try_from(begin.elapsed().as_millis())
                    .unwrap_or(i64::MAX)
                    .max(1);
                let mut record =
                    sqlx::QueryBuilder::<sqlx::$driver>::new("UPDATE background_jobs SET phase=");
                record
                    .push_bind(if done { "complete" } else { "active" })
                    .push(",cursor_pos=")
                    .push_bind(reached)
                    .push(",end_pos=")
                    .push_bind(end.max(reached))
                    .push(",item_count=item_count+")
                    .push_bind(read)
                    .push(",elapsed_ms=elapsed_ms+")
                    .push_bind(elapsed)
                    .push(",repaired=repaired+")
                    .push_bind(found)
                    .push(" WHERE job_name='event_media'");
                record.build().execute(&mut *tx).await?;
                tx.commit().await?;
                if done && seen + read > 0 {
                    tracing::info!(
                        events = seen + read,
                        files = before + found,
                        "it is known which events of before name an uploaded file"
                    );
                }
                Ok(true)
            }
        }
    };
}
pub(crate) use event_media_store;

#[cfg(test)]
mod tests {
    use ruma::server_name;
    use serde_json::json;

    use super::*;

    fn named(event: &serde_json::Value) -> Vec<String> {
        files_named_in(server_name!("here.test"), content_in(&event.to_string()))
    }

    #[test]
    fn a_file_is_found_anywhere_in_the_content() {
        let picture = json!({ "type": "m.room.message", "content": {
            "body": "see mxc://here.test/in_the-Text, and mxc://here.test/again.",
            "url": "mxc://here.test/again",
            "info": { "thumbnail_url": "mxc://here.test/small", "thumbnail_file": [
                { "url": "mxc://here.test/deep" } ] },
            "formatted_body": "<img src=\"mxc://here.test/quoted\">é<a href='mxc://here.test/last'>",
        } });
        let mut files = named(&picture);
        files.sort();
        assert_eq!(
            files,
            ["again", "deep", "in_the-Text", "last", "quoted", "small"]
        );
    }

    #[test]
    fn only_whole_uris_of_this_server_count() {
        for text in [
            "mxc://there.test/a",
            "mxc://here.test:8448/a",
            "mxc://not.here.test/a",
            "mxc://here.testing/a",
            "mxc://here.test",
            "mxc://here.test/",
            "mxc://here.test/é",
            "https://here.test/a",
            "MXC://here.test/a",
        ] {
            let event = json!({ "content": { "url": text } });
            assert_eq!(named(&event), [""; 0], "{text}");
        }
        // Outside the content it says nothing about what the event shows.
        let beside = json!({ "content": {}, "state_key": "mxc://here.test/a" });
        assert_eq!(named(&beside), [""; 0]);
    }

    #[test]
    fn an_event_keeps_a_bounded_number_of_files() {
        let uri = |id: String| format!("mxc://here.test/{id}");
        let many: Vec<String> = (0..2 * PER_EVENT).map(|n| uri(n.to_string())).collect();
        assert_eq!(
            named(&json!({ "content": { "all": many } })).len(),
            PER_EVENT
        );
        let same = vec![uri("same".to_owned()); 2 * PER_EVENT];
        let content = json!({ "a": same, "b": uri("other".to_owned()) });
        assert_eq!(named(&json!({ "content": content })), ["same", "other"]);
        let longest = "x".repeat(LONGEST_ID);
        let content = json!([uri(longest.clone()), uri(format!("{longest}y"))]);
        assert_eq!(named(&json!({ "content": content })), [longest]);
    }
}
