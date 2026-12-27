//! Questions that any of several servers can answer.

use std::time::Duration;

use futures::{StreamExt, stream::FuturesUnordered};
use ruma::ServerName;

use crate::{Error, Result};

/// How long one server may think about a question that others can answer as well, before the
/// next one is asked too.
pub(crate) const NEXT_SERVER_AFTER: Duration = Duration::from_secs(2);

/// The first good answer from any of `servers` and who gave it, asked in this order: the next
/// one as soon as one has failed, or when nobody has answered for `patience`. The error is the
/// most telling one, and `None` when there was nobody to ask.
///
/// Whoever answered or failed is taken out of `servers`, so that the caller can go on with the
/// rest when the answer leads nowhere. Those that were asked and still silent come last.
///
/// One after the other, a server that does not answer kept a client waiting for its full time
/// limit while the next server in the list knew the room (tracker #447).
pub(crate) async fn first_answer<'a, T, F>(
    servers: &mut Vec<&'a ServerName>,
    patience: Duration,
    ask: impl Fn(&'a ServerName) -> F,
) -> Result<(&'a ServerName, T), Option<Error>>
where
    F: Future<Output = Result<T>>,
{
    let mut unasked = std::mem::take(servers).into_iter();
    let mut silent = Vec::new();
    let mut asked = FuturesUnordered::new();
    let mut failed = None;
    loop {
        if let Some(server) = unasked.next() {
            silent.push(server);
            let answer = ask(server);
            asked.push(async move { (server, answer.await) });
        }
        tokio::select! {
            answer = asked.next() => {
                let Some((server, answer)) = answer else {
                    return Err(failed);
                };
                silent.retain(|other| *other != server);
                match answer {
                    Ok(answer) => {
                        *servers = unasked.chain(silent).collect();
                        return Ok((server, answer));
                    }
                    Err(error) => failed = most_telling(failed, Some(error)),
                }
            }
            () = tokio::time::sleep(patience), if unasked.len() > 0 => {}
        }
    }
}

/// Which of two errors to tell the client: the later one, but what a server said rather than
/// that another could not be reached, and rather than that another does not know.
pub(crate) fn most_telling(before: Option<Error>, after: Option<Error>) -> Option<Error> {
    match (before, after) {
        (Some(before), Some(after)) if tells(&before) > tells(&after) => Some(before),
        (before, after) => after.or(before),
    }
}

/// How much an error says: 0 for a server that gave no answer, 1 for one that sends us to the
/// others, 2 for a verdict.
fn tells(error: &Error) -> u8 {
    const ASK_ANOTHER: [&str; 2] = ["M_UNABLE_TO_AUTHORISE_JOIN", "M_UNABLE_TO_GRANT_JOIN"];
    match error {
        Error::Discovery(..) | Error::Transport(..) => 0,
        Error::RemoteError { status, .. } if status.is_server_error() => 0,
        // Also without an error code, from a server that does not know the endpoint.
        Error::RemoteError { status, .. } if *status == http::StatusCode::NOT_FOUND => 1,
        Error::RemoteError { body, .. } => {
            let body: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
            let code = body["errcode"].as_str();
            if code.is_some_and(|code| ASK_ANOTHER.contains(&code)) {
                1
            } else {
                2
            }
        }
        _ => 2,
    }
}

#[cfg(test)]
mod tests {
    use ruma::server_name;
    use tokio::time::{Instant, sleep};

    use super::*;

    /// `slow` answers after a minute, `gone` and `strict` fail at once and `good` answers after
    /// a second.
    async fn ask(server: &ServerName) -> Result<()> {
        match server.as_str() {
            "slow" => sleep(Duration::from_secs(60)).await,
            "gone" => return Err(Error::Transport(server.to_owned(), "gone".into())),
            "strict" => return Err(Error::Rejected("strict".into())),
            _ => sleep(Duration::from_secs(1)).await,
        }
        Ok(())
    }

    /// Who answered or what the error is, after how many seconds, and who is left to ask.
    async fn asked(servers: &str) -> (Result<String, Option<String>>, u64, String) {
        let mut servers = servers
            .split_whitespace()
            .map(|name| <&ServerName>::try_from(name).unwrap())
            .collect();
        let started = Instant::now();
        let answer = first_answer(&mut servers, Duration::from_secs(2), ask).await;
        let left: Vec<_> = servers.iter().map(|server| server.as_str()).collect();
        (
            answer
                .map(|(server, ())| server.to_string())
                .map_err(|error| error.map(|error| error.to_string())),
            started.elapsed().as_secs(),
            left.join(" "),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_server_does_not_hold_up_the_next() {
        for (servers, answers, seconds, left) in [
            ("good slow", "good", 1, "slow"),
            ("slow good", "good", 3, "slow"),
            ("gone good", "good", 1, ""),
            ("slow gone good strict", "good", 3, "strict slow"),
            // The slow one still counts when it is the only one with an answer.
            ("slow gone", "slow", 60, ""),
        ] {
            let expected = (Ok(answers.to_owned()), seconds, left.to_owned());
            assert_eq!(asked(servers).await, expected, "{servers}");
        }
    }

    #[test]
    fn a_verdict_tells_more_than_that_another_server_does_not_know() {
        let said = |status, errcode: &str| {
            Some(Error::RemoteError {
                server: server_name!("said").to_owned(),
                status,
                body: format!(r#"{{"errcode":"{errcode}"}}"#),
            })
        };
        let no = || said(http::StatusCode::FORBIDDEN, "M_FORBIDDEN");
        let gone = || {
            Some(Error::Transport(
                server_name!("gone").to_owned(),
                "gone".into(),
            ))
        };
        for unsure in [
            said(http::StatusCode::NOT_FOUND, "M_NOT_FOUND"),
            said(http::StatusCode::NOT_FOUND, "M_UNRECOGNIZED"),
            said(http::StatusCode::BAD_REQUEST, "M_UNABLE_TO_AUTHORISE_JOIN"),
            said(http::StatusCode::BAD_REQUEST, "M_UNABLE_TO_GRANT_JOIN"),
        ] {
            let text = unsure.as_ref().map(ToString::to_string);
            let told = most_telling(unsure, gone());
            assert_eq!(told.as_ref().map(ToString::to_string), text);
            let told = most_telling(no(), told).unwrap();
            assert!(told.to_string().contains("M_FORBIDDEN"), "{told}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_error_from_a_server_tells_more_than_one_that_is_gone() {
        let gone = Error::Transport(server_name!("gone").to_owned(), "gone".into()).to_string();
        let strict = Error::Rejected("strict".into()).to_string();
        for (servers, error) in [
            ("", None),
            ("gone", Some(&gone)),
            ("gone strict", Some(&strict)),
            ("strict gone", Some(&strict)),
        ] {
            let expected = (Err(error.cloned()), 0, String::new());
            assert_eq!(asked(servers).await, expected, "{servers}");
        }
    }
}
