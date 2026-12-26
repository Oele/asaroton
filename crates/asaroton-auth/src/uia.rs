//! User-Interactive Authentication (UIA) sessions.
//!
//! A UIA-protected endpoint declares the flows it accepts. The client first calls without
//! `auth`, receives a 401 with the flows and a session ID, then repeats the call with `auth`
//! for each stage until one flow is complete.
//!
//! A session belongs to the call it was started for: it does not authorize another one. When
//! the call has been carried out and its answer got lost, the client repeats the last stage;
//! what may not be done twice is then answered from [`UiaSessions::finished`].

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use ruma::{
    OwnedUserId,
    api::{
        client::{
            account::register,
            uiaa::{AuthData, AuthFlow, AuthType, UiaaInfo},
        },
        error::{ErrorKind, StandardErrorBody},
    },
};

const SESSION_TTL: Duration = Duration::from_mins(15);
/// Sessions at once for one user, and for everyone who is not logged in together. A new one
/// takes the place of the oldest.
const MOST_OF_A_USER: usize = 20;
const MOST_OF_STRANGERS: usize = 10_000;
/// How often what has expired is looked for.
const SWEEP_INTERVAL: Duration = Duration::from_mins(1);

/// Credentials for a confirmed homeserver registration proof retained across UIA stages.
#[derive(Clone)]
pub struct VerifiedEmailSession {
    pub sid: String,
    pub client_secret: String,
}

impl std::fmt::Debug for VerifiedEmailSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerifiedEmailSession")
            .finish_non_exhaustive()
    }
}

/// A pending UIA session.
#[derive(Clone, Debug)]
pub struct UiaSession {
    pub flows: Vec<AuthFlow>,
    pub completed: Vec<AuthType>,
    pub created: Instant,
    /// The call the session was started for: the endpoint, with what its path names.
    pub operation: String,
    /// The user the session was started for, when known (e.g. password change).
    pub user_id: Option<OwnedUserId>,
    /// Request-specific data a handler wants to remember across stages.
    pub params: Option<serde_json::Value>,
    /// Proofs supplied by successful stage validators, never included in the UIA challenge.
    stage_evidence: BTreeMap<AuthType, String>,
    email_session: Option<VerifiedEmailSession>,
}

/// The answer to a call that was carried out.
#[derive(Clone)]
pub enum FinishedAnswer {
    /// Nothing but that it was done.
    Done,
    Registered(Box<register::v3::Response>),
}

impl std::fmt::Debug for FinishedAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Done => "Done",
            // Without the access token.
            Self::Registered(_) => "Registered",
        })
    }
}

/// A digest of everything that was asked in a call, its secrets included: only the same request
/// gets the answer again.
pub type RequestDigest = [u8; 32];

struct Finished {
    at: Instant,
    request: RequestDigest,
    answer: FinishedAnswer,
}

/// In-memory UIA session store.
#[derive(Default)]
pub struct UiaSessions(Mutex<Sessions>);

#[derive(Default)]
struct Sessions {
    pending: HashMap<String, UiaSession>,
    /// The IDs of the sessions by who started them, oldest first. Some may be over already.
    started: HashMap<Option<OwnedUserId>, BTreeSet<(Instant, String)>>,
    /// By session ID. An answer to a registration has an access token in it.
    finished: HashMap<String, Finished>,
    swept: Option<Instant>,
}

impl Sessions {
    /// Keeps a session that was just started, or that a request had taken out to go on with, in
    /// the place of the oldest where there are too many.
    fn keep(&mut self, id: String, session: UiaSession) {
        let most = match &session.user_id {
            Some(_) => MOST_OF_A_USER,
            None => MOST_OF_STRANGERS,
        };
        let started = self.started.entry(session.user_id.clone()).or_default();
        // While it was out, others may have taken its place.
        if !started.contains(&(session.created, id.clone())) {
            while started.len() >= most {
                if let Some((_, oldest)) = started.pop_first() {
                    self.pending.remove(&oldest);
                }
            }
            started.insert((session.created, id.clone()));
        }
        self.pending.insert(id, session);
    }

    fn evict_expired(&mut self, now: Instant) {
        if (self.swept).is_some_and(|at| now.duration_since(at) < SWEEP_INTERVAL) {
            return;
        }
        self.swept = Some(now);
        let lives = |since: Instant| now.duration_since(since) < SESSION_TTL;
        self.pending.retain(|_, s| lives(s.created));
        self.finished.retain(|_, f| lives(f.at));
        self.started.retain(|_, started| {
            started.retain(|(at, _)| lives(*at));
            !started.is_empty()
        });
    }

    /// The session, if it has not expired.
    fn pending(&self, id: &str) -> Option<&UiaSession> {
        (self.pending.get(id)).filter(|s| s.created.elapsed() < SESSION_TTL)
    }
}

impl std::fmt::Debug for UiaSessions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sessions = self.0.lock();
        f.debug_struct("UiaSessions")
            .field("pending", &sessions.pending.len())
            .field("finished", &sessions.finished.len())
            .finish_non_exhaustive()
    }
}

/// Result of checking a request's `auth` against a session.
#[derive(Debug)]
pub enum UiaOutcome {
    /// Some flow is complete; the handler may proceed. The session has been removed.
    Complete {
        session: String,
        user_id: Option<OwnedUserId>,
        params: Option<serde_json::Value>,
        stage_evidence: BTreeMap<AuthType, String>,
        email_session: Option<VerifiedEmailSession>,
    },
    /// More stages are needed: respond 401 with this info.
    Incomplete(Box<UiaaInfo>),
    /// The request must be refused outright.
    Rejected { kind: ErrorKind, message: String },
}

/// The result of validating one stage: whether it passed, and for password stages, which
/// user it authenticated.
#[derive(Debug)]
pub enum StageResult {
    Passed {
        user_id: Option<OwnedUserId>,
    },
    /// A successful stage with private evidence needed when the whole flow is complete.
    PassedWithEvidence(String),
    /// A locally verified proof whose credentials are needed when the account is created.
    PassedWithEmail(VerifiedEmailSession),
    /// The stage failed; the client may retry within the same session (401).
    Failed {
        kind: ErrorKind,
        message: String,
    },
    /// The request itself is not allowed (e.g. authenticating as a different user): 403.
    Rejected {
        kind: ErrorKind,
        message: String,
    },
}

impl UiaSessions {
    /// Keep the answer to a call that was carried out, for a client that did not get it.
    pub fn finish(&self, session: String, request: RequestDigest, answer: FinishedAnswer) {
        self.0.lock().finished.insert(
            session,
            Finished {
                at: Instant::now(),
                request,
                answer,
            },
        );
    }

    /// The answer of a call that was carried out in this session, for the same request.
    pub fn finished(&self, session: &str, request: &RequestDigest) -> Option<FinishedAnswer> {
        (self.0.lock().finished)
            .get(session)
            .filter(|f| f.at.elapsed() < SESSION_TTL && f.request == *request)
            .map(|f| f.answer.clone())
    }

    /// Run one round of UIA.
    ///
    /// * `operation`: the call that needs it. A session started for another one is refused.
    /// * `flows`: the flows this endpoint accepts.
    /// * `auth`: the client's `auth` dict, if any.
    /// * `user_id`: the authenticated user if the endpoint is called with an access token.
    /// * `params`: per-request data to store on a fresh session.
    /// * `check_stage`: validates the stage in `auth` (async, since passwords hit the store).
    pub async fn step<F>(
        &self,
        operation: &str,
        flows: Vec<AuthFlow>,
        auth: Option<&AuthData>,
        user_id: Option<OwnedUserId>,
        params: Option<serde_json::Value>,
        check_stage: F,
    ) -> UiaOutcome
    where
        F: AsyncFnOnce(AuthType, &AuthData, Option<&OwnedUserId>, (&str, Duration)) -> StageResult,
    {
        self.0.lock().evict_expired(Instant::now());

        let params = Some(params.unwrap_or_else(|| serde_json::json!({})));
        let Some(auth) = auth else {
            let (id, session) = new_session(operation, flows, user_id, params);
            let info = info_for(&id, &session, None);
            self.0.lock().keep(id, session);
            return UiaOutcome::Incomplete(Box::new(info));
        };

        // The session stays as it was: the call it is for can still be completed.
        if auth.session().is_some_and(|id| {
            (self.0.lock().pending(id))
                .is_some_and(|s| s.user_id == user_id && s.operation != operation)
        }) {
            return UiaOutcome::Rejected {
                kind: ErrorKind::Forbidden,
                message: "This authentication session was started for another request.".into(),
            };
        }

        let stage_type = auth.auth_type();
        // Continue only the flows and public parameters shown by this handler for this user.
        // In particular, changing the terms URL or revision calls for a fresh challenge.
        let found = auth.session().and_then(|id| {
            let mut sessions = self.0.lock();
            sessions.pending(id).filter(|session| {
                session.operation == operation
                    && session.user_id == user_id
                    && session.params == params
                    && session
                        .flows
                        .iter()
                        .map(|f| &f.stages)
                        .eq(flows.iter().map(|f| &f.stages))
            })?;
            sessions.pending.remove_entry(id)
        });

        // Find or create the session.
        let (session_id, mut session) = if let Some(found) = found {
            found
        } else {
            let (id, session) = new_session(operation, flows, user_id.clone(), params);
            // A terms submission is consent only after the client received the policy.
            if stage_type == Some(AuthType::Terms) {
                let info = info_for(&id, &session, None);
                self.0.lock().keep(id, session);
                return UiaOutcome::Incomplete(Box::new(info));
            }
            (id, session)
        };

        let Some(stage_type) = stage_type else {
            session.completed.clear();
            session.stage_evidence.clear();
            session.email_session = None;
            return UiaOutcome::Incomplete(Box::new(self.reinsert_with_error(
                session_id,
                session,
                ErrorKind::Unrecognized,
                "Unsupported authentication type.",
            )));
        };

        // The stage must appear in some flow.
        if !session.flows.iter().any(|f| f.stages.contains(&stage_type)) {
            return UiaOutcome::Incomplete(Box::new(self.reinsert_with_error(
                session_id,
                session,
                ErrorKind::Forbidden,
                "Authentication type not allowed for this session.",
            )));
        }

        match check_stage(
            stage_type.clone(),
            auth,
            session.user_id.as_ref().or(user_id.as_ref()),
            (
                &session_id,
                SESSION_TTL.saturating_sub(session.created.elapsed()),
            ),
        )
        .await
        {
            StageResult::Passed { user_id: authed } => {
                if session.user_id.is_none() {
                    session.user_id = authed;
                }
            }
            StageResult::PassedWithEvidence(value) => {
                session.stage_evidence.insert(stage_type.clone(), value);
            }
            StageResult::PassedWithEmail(proof) => session.email_session = Some(proof),
            StageResult::Failed { kind, message } => {
                return UiaOutcome::Incomplete(Box::new(
                    self.reinsert_with_error(session_id, session, kind, message),
                ));
            }
            StageResult::Rejected { kind, message } => {
                self.0.lock().keep(session_id, session);
                return UiaOutcome::Rejected { kind, message };
            }
        }

        if !session.completed.contains(&stage_type) {
            session.completed.push(stage_type);
        }
        let done = session
            .flows
            .iter()
            .any(|f| f.stages.iter().all(|s| session.completed.contains(s)));
        if done {
            UiaOutcome::Complete {
                session: session_id,
                user_id: session.user_id,
                params: session.params,
                stage_evidence: session.stage_evidence,
                email_session: session.email_session,
            }
        } else {
            let info = info_for(&session_id, &session, None);
            self.0.lock().keep(session_id, session);
            UiaOutcome::Incomplete(Box::new(info))
        }
    }

    fn reinsert_with_error(
        &self,
        id: String,
        session: UiaSession,
        kind: ErrorKind,
        message: impl Into<String>,
    ) -> UiaaInfo {
        let info = info_for(
            &id,
            &session,
            Some(StandardErrorBody::new(kind, message.into())),
        );
        self.0.lock().keep(id, session);
        info
    }
}

/// A session that is not kept yet, with its ID.
fn new_session(
    operation: &str,
    flows: Vec<AuthFlow>,
    user_id: Option<OwnedUserId>,
    params: Option<serde_json::Value>,
) -> (String, UiaSession) {
    let session = UiaSession {
        flows,
        completed: Vec::new(),
        created: Instant::now(),
        operation: operation.to_owned(),
        user_id,
        params,
        stage_evidence: BTreeMap::new(),
        email_session: None,
    };
    (crate::token::generate_session_id(), session)
}

fn info_for(id: &str, session: &UiaSession, error: Option<StandardErrorBody>) -> UiaaInfo {
    let mut info = UiaaInfo::new(session.flows.clone());
    info.completed.clone_from(&session.completed);
    info.session = Some(id.to_owned());
    info.auth_error = error.map(Box::new);
    info.params = session
        .params
        .as_ref()
        .and_then(|p| serde_json::value::to_raw_value(p).ok());
    info
}

#[cfg(test)]
mod tests {
    use ruma::{api::client::uiaa::Dummy, owned_user_id};

    use super::*;

    fn dummy(session: &str) -> AuthData {
        let mut dummy = Dummy::new();
        dummy.session = Some(session.to_owned());
        AuthData::Dummy(dummy)
    }

    async fn step(
        sessions: &UiaSessions,
        operation: &str,
        auth: Option<&AuthData>,
        user: Option<OwnedUserId>,
    ) -> UiaOutcome {
        let flows = vec![AuthFlow::new(vec![AuthType::Dummy])];
        sessions
            .step(operation, flows, auth, user, None, async |_, _, _, _| {
                StageResult::Passed { user_id: None }
            })
            .await
    }

    async fn begin(sessions: &UiaSessions, operation: &str, user: Option<OwnedUserId>) -> String {
        match step(sessions, operation, None, user).await {
            UiaOutcome::Incomplete(info) => info.session.unwrap(),
            other => panic!("{other:?}"),
        }
    }

    /// The oldest go first. Who is logged in has room of their own.
    #[tokio::test]
    async fn new_sessions_take_the_place_of_the_oldest() {
        let sessions = UiaSessions::default();
        let user = Some(owned_user_id!("@alice:test"));
        let of_user = begin(&sessions, "devices/A", user.clone()).await;
        let first = begin(&sessions, "register", None).await;
        let second = begin(&sessions, "register", None).await;
        for _ in 2..=MOST_OF_STRANGERS {
            begin(&sessions, "register", None).await;
        }
        let has = |id: &str| sessions.0.lock().pending.contains_key(id);
        assert!(!has(&first) && has(&second) && has(&of_user));
        for _ in 0..MOST_OF_A_USER {
            begin(&sessions, "devices/A", user.clone()).await;
        }
        assert!(!has(&of_user) && has(&second));
        let held = sessions.0.lock().pending.len();
        assert_eq!(held, MOST_OF_STRANGERS + MOST_OF_A_USER);
    }

    /// A request that goes on with a session, or with a new one for want of it, has it to itself
    /// however many others start meanwhile. What it leaves behind counts as well.
    #[tokio::test]
    async fn others_do_not_take_the_session_of_a_request_that_goes_on() {
        let sessions = UiaSessions::default();
        let user = Some(owned_user_id!("@alice:test"));
        let known = begin(&sessions, "devices/A", user.clone()).await;
        for session in [known.as_str(), "gone"] {
            let flows = vec![AuthFlow::new(vec![AuthType::Dummy])];
            let auth = dummy(session);
            let mut checked = false;
            let answer = sessions
                .step(
                    "devices/A",
                    flows,
                    Some(&auth),
                    user.clone(),
                    None,
                    async |_, _, _, _| {
                        checked = true;
                        for _ in 0..=MOST_OF_A_USER {
                            begin(&sessions, "devices/A", user.clone()).await;
                        }
                        StageResult::Failed {
                            kind: ErrorKind::Forbidden,
                            message: "no".into(),
                        }
                    },
                )
                .await;
            assert!(checked);
            let UiaOutcome::Incomplete(info) = answer else {
                panic!("{answer:?}")
            };
            assert!(info.auth_error.is_some());
            let held = sessions.0.lock();
            assert!(held.pending.contains_key(info.session.as_ref().unwrap()));
            assert_eq!(held.pending.len(), MOST_OF_A_USER);
        }
    }

    #[tokio::test]
    async fn a_session_completes_only_the_call_it_was_started_for() {
        let sessions = UiaSessions::default();
        let user = Some(owned_user_id!("@alice:test"));
        let auth = dummy(&begin(&sessions, "devices/A", user.clone()).await);
        for _ in 0..2 {
            assert!(matches!(
                step(&sessions, "devices/B", Some(&auth), user.clone()).await,
                UiaOutcome::Rejected {
                    kind: ErrorKind::Forbidden,
                    ..
                }
            ));
        }
        assert!(matches!(
            step(&sessions, "devices/A", Some(&auth), user).await,
            UiaOutcome::Complete { .. }
        ));
    }

    #[test]
    fn a_finished_call_is_answered_again_for_the_same_request_only() {
        let sessions = UiaSessions::default();
        assert!(sessions.finished("one", &[1; 32]).is_none());
        let mut answer = register::v3::Response::new(owned_user_id!("@alice:test"));
        answer.access_token = Some("secret".to_owned());
        sessions.finish(
            "one".to_owned(),
            [1; 32],
            FinishedAnswer::Registered(Box::new(answer)),
        );
        let Some(FinishedAnswer::Registered(again)) = sessions.finished("one", &[1; 32]) else {
            panic!("the answer is gone");
        };
        assert_eq!(again.access_token.as_deref(), Some("secret"));
        assert!(sessions.finished("one", &[2; 32]).is_none());
        assert!(sessions.finished("two", &[1; 32]).is_none());
        let shown = format!("{sessions:?} {:?}", sessions.finished("one", &[1; 32]));
        assert!(!shown.contains("secret"), "{shown}");
    }

    #[test]
    fn a_finished_call_is_forgotten_with_the_time_of_a_session() {
        let sessions = UiaSessions::default();
        sessions.finish("one".to_owned(), [1; 32], FinishedAnswer::Done);
        let Some(long_ago) = Instant::now().checked_sub(SESSION_TTL) else {
            return; // The machine has not been up for that long.
        };
        let set = |f: &mut Finished| f.at = long_ago;
        sessions.0.lock().finished.get_mut("one").map(set).unwrap();
        assert!(sessions.finished("one", &[1; 32]).is_none());
        sessions.0.lock().evict_expired(Instant::now());
        assert!(sessions.0.lock().finished.is_empty());
    }
}
