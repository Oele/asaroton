//! Email addresses on accounts (third-party identifiers), verified by this server itself: no
//! identity server. A client asks for a code to be mailed (`requestToken`), the user gives the
//! code back (or opens the link in the mail), and the client adds the validated address to the
//! account with the user's password. An address belongs to at most one account.

use std::{
    fmt::Write as _,
    time::{Duration, Instant},
};

use asaroton_store::{
    ThreepidBinding, ThreepidConfirmation, ThreepidIssue, ThreepidPurpose, ThreepidSession,
    UserThreepid, now_ts,
};
use ruma::{OwnedUserId, UserId, api::error::ErrorKind};
use sha2::{Digest, Sha256};

use crate::{
    Error, Result, Services,
    allowances::{Allowance, Allowances},
};

/// How long a code works.
const SESSION_LIFETIME_MS: i64 = 60 * 60 * 1000;
/// The least time between two mails for one session, also after a restart.
const RESEND_AFTER_MS: i64 = 60 * 1000;
/// A delivery keeps its session to itself, and on PostgreSQL and MySQL a connection to the
/// database, until the mail transport acknowledges it.
static DELIVERY_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);
/// Wrong codes a session takes before it is spent.
const MAX_FAILURES: i32 = 5;

/// What is counted for a mailbox over all sessions, whoever asks for them and for what. Kept for
/// as long as it takes to refill, so there are no more of these than mails that went out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Counted {
    /// The mails to it.
    Mail,
    /// Those that one client asked for, which leaves most of the minutes to others.
    MailForClient,
    /// Wrong codes. After too many each session takes one, instead of [`MAX_FAILURES`].
    WrongCode,
}

impl Counted {
    const fn allowance(self) -> Allowance {
        let (at_once, every) = match self {
            Self::Mail => (1, Duration::from_mins(1)),
            Self::MailForClient => (5, Duration::from_mins(12)),
            Self::WrongCode => (20, Duration::from_mins(72)),
        };
        Allowance { at_once, every }
    }
}

pub(crate) type MailCounts = Allowances<(Counted, String)>;

/// A mailbox as it is counted. Signup keeps the case, but hardly any mail server tells two
/// mailboxes apart by it.
fn counted_mailbox(address: &str) -> String {
    address.to_lowercase()
}

/// Counts a mail that `client` asks for, or says how long until it may go out.
fn count_mail(
    counts: &MailCounts,
    mailbox: String,
    client: &str,
    now: Instant,
) -> std::result::Result<[(Counted, String); 2], Duration> {
    let of_client = (Counted::MailForClient, format!("{mailbox} {client}"));
    let of_all = (Counted::Mail, mailbox);
    counts.take_at(of_client.clone(), of_client.0.allowance(), now)?;
    if let Err(wait) = counts.take_at(of_all.clone(), of_all.0.allowance(), now) {
        counts.give_back(&of_client);
        return Err(wait);
    }
    Ok([of_client, of_all])
}
const UNKNOWN_CODE: &str = "Unknown or expired verification. Ask for a new code.";
pub const MEDIUM_EMAIL: &str = "email";
/// Where clients send the code back (`submit_url`), below the public base URL.
pub const SUBMIT_PATH: &str = "/_matrix/client/unstable/add_threepid/email/submit_token";

/// What `request_email_token` hands back.
#[derive(Debug)]
pub struct TokenRequested {
    pub sid: String,
    pub submit_url: String,
}

fn digest(token: &str) -> String {
    let mut out = String::new();
    for b in Sha256::digest(token.as_bytes()) {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn threepid_error(kind: ErrorKind, message: &str) -> Error {
    Error::matrix(kind, http::StatusCode::BAD_REQUEST, message)
}

fn retry_delivery(delay: Duration) -> Error {
    let mut limit = ruma::api::error::LimitExceededErrorData::new();
    limit.retry_after = Some(ruma::api::error::RetryAfter::Delay(delay));
    Error::matrix(
        ErrorKind::LimitExceeded(limit),
        http::StatusCode::TOO_MANY_REQUESTS,
        "Please wait before requesting another verification mail.",
    )
}

/// The longest `next_link` a session keeps, in bytes.
pub const MAX_NEXT_LINK_BYTES: usize = 2048;

/// An email address as it is stored: trimmed and in lower case, if it looks like one.
pub fn normalise_email(raw: &str) -> Option<String> {
    let email = raw.trim().to_lowercase();
    let (local, domain) = email.split_once('@')?;
    let ok = !local.is_empty()
        && domain.contains('.')
        && !domain.starts_with('.')
        && !domain.ends_with('.')
        && !domain.contains('@')
        && email.len() <= 254
        // No quoted local parts or escapes: mail libraries and servers disagree on them, so the
        // code could go to another address than the one shown (RUSTSEC-2026-0563).
        && !email.chars().any(|c| {
            c.is_whitespace() || c.is_control() || matches!(c, '<' | '>' | '"' | '\\')
        });
    ok.then_some(email)
}

/// Signup uses the same SMTP dot-atom mailbox grammar as the OAuth registration forms.
fn registration_email(raw: &str) -> Option<String> {
    let value = raw.trim_matches(' ');
    let (local, domain) = value.split_once('@')?;
    let atom = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-/=?^_`{|}~".contains(&b);
    if value.len() > 254
        || local.len() > 64
        || local
            .split('.')
            .any(|part| part.is_empty() || !part.bytes().all(atom))
        || domain.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return None;
    }
    Some(format!("{local}@{}", domain.to_ascii_lowercase()))
}

/// Match the stored mailbox, preserving local-part case and folding its domain.
pub fn email_lookup_address(address: &str) -> String {
    address.trim().rsplit_once('@').map_or_else(
        || address.to_owned(),
        |(local, domain)| format!("{local}@{}", domain.to_lowercase()),
    )
}

/// The one of `found` (see `email_in_any_case`) that somebody means who types `address`: the one in
/// that case, or else the one in another case if a single account has it so.
pub fn meant_email<'a>(
    found: &'a [(String, OwnedUserId)],
    address: &str,
) -> Option<&'a (String, OwnedUserId)> {
    let first = found.first()?;
    let alone = found.iter().all(|(_, user)| *user == first.1);
    (first.0 == address || alone).then_some(first)
}

impl Services {
    /// The email address on an account that somebody types, as it is there: mail goes to that one.
    pub async fn email_on_account(&self, typed: &str) -> Result<Option<String>> {
        let address = email_lookup_address(typed);
        let found = self.store.email_in_any_case(&address).await?;
        Ok(meant_email(&found, &address).map(|(stored, _)| stored.clone()))
    }

    /// Mails a code for adding an email address or creating an account. Retries with the
    /// same purpose, client secret, address and send attempt return the existing session.
    /// `client` is the address that the request is counted by.
    pub async fn request_email_token(
        &self,
        client: &str,
        purpose: ThreepidPurpose,
        client_secret: &str,
        raw_email: &str,
        send_attempt: u64,
        next_link: Option<&str>,
    ) -> Result<TokenRequested> {
        if purpose == ThreepidPurpose::Registration
            && (!self.config.registration_enabled
                || !self.config.registration_requires_email
                || self.mas.is_some())
        {
            return Err(Error::forbidden(
                "Email verification for registration is not enabled.",
            ));
        }
        if self.config.email.is_none() {
            return Err(Error::matrix(
                ErrorKind::ThreepidDenied,
                http::StatusCode::FORBIDDEN,
                "This server does not send verification mail.",
            ));
        }
        let email = match purpose {
            ThreepidPurpose::Add => normalise_email(raw_email),
            ThreepidPurpose::Registration => registration_email(raw_email),
        }
        .ok_or_else(|| Error::invalid_param("That is not an email address."))?;
        // Anyone can ask (no access token), and the session keeps the link for an hour: no
        // more of it than a link takes (tracker #146).
        if next_link.is_some_and(|link| link.len() > MAX_NEXT_LINK_BYTES) {
            return Err(Error::invalid_param(format!(
                "next_link may take at most {MAX_NEXT_LINK_BYTES} bytes."
            )));
        }
        // Whether the address is on an account here is told to nobody but whoever reads its mail.
        let taken = !self.store.email_in_any_case(&email).await?.is_empty();
        let submit_url = format!("{}{SUBMIT_PATH}", self.config.public_base_url);
        let send_attempt = i64::try_from(send_attempt).unwrap_or(i64::MAX);
        let now = now_ts();
        let _slot = DELIVERY_SLOTS
            .try_acquire()
            .map_err(|_| retry_delivery(Duration::from_secs(1)))?;
        let token = format!("{:06}", rand::random_range(0..1_000_000u32));
        let issue = self
            .store
            .put_threepid_session(
                ThreepidSession {
                    sid: asaroton_auth::generate_session_id(),
                    purpose,
                    client_secret: client_secret.to_owned(),
                    medium: MEDIUM_EMAIL.to_owned(),
                    address: email.clone(),
                    token_hash: digest(&token),
                    send_attempt,
                    next_link: next_link.map(str::to_owned),
                    created_ts: now,
                    last_sent_ts: now,
                    expires_ts: now + SESSION_LIFETIME_MS,
                    validated_at: None,
                    failures: 0,
                },
                RESEND_AFTER_MS,
            )
            .await?;
        let delivery = match issue {
            ThreepidIssue::Reuse(sid) => return Ok(TokenRequested { sid, submit_url }),
            ThreepidIssue::InFlight => return Err(retry_delivery(Duration::from_secs(1))),
            ThreepidIssue::RetryAfter(delay) => return Err(retry_delivery(delay)),
            ThreepidIssue::Send(delivery) => delivery,
        };
        let mailbox = counted_mailbox(&email);
        let counted = match count_mail(&self.mail_counts, mailbox, client, Instant::now()) {
            Ok(counted) => counted,
            Err(wait) => {
                delivery.rollback().await?;
                return Err(retry_delivery(wait));
            }
        };
        let sid = &delivery.sid;
        let link = format!(
            "{submit_url}?sid={}&client_secret={}&token={token}",
            percent(sid),
            percent(client_secret)
        );
        let server = &self.config.server_name;
        let purpose_text = match purpose {
            ThreepidPurpose::Add => "add this email address to a Matrix account",
            ThreepidPurpose::Registration => {
                "register a new Matrix account using this email address"
            }
        };
        let body = format!(
            "Someone, hopefully you, asked to {purpose_text} on {server}.\n\n\
             The code is: {token}\n\n\
             Or open this link and confirm it there:\n{link}\n\n\
             The code works for an hour. If you did not ask for this, you can ignore this mail; \
             nothing changes unless the code is used.\n"
        );
        let subject = format!("Your code for {server}: {token}");
        let (subject, body) = if taken {
            // The session waits for a code that nobody is given.
            (
                format!("This address is already on an account on {server}"),
                format!(
                    "Someone, hopefully you, asked to {purpose_text} on {server}.\n\n\
                     It is already on an account there, so nothing was changed and there is no code. \
                     You can sign in with this address and the password of that account.\n\n\
                     If you did not ask for this, you can ignore this mail.\n"
                ),
            )
        } else {
            (subject, body)
        };
        match tokio::time::timeout(DELIVERY_TIMEOUT, self.send_mail(&email, &subject, &body)).await
        {
            Ok(Ok(())) => {}
            Err(_) => {
                self.no_mail(&counted);
                delivery.rollback().await?;
                return Err(Error::internal("Verification mail delivery timed out."));
            }
            Ok(Err(err)) => {
                self.no_mail(&counted);
                delivery.rollback().await?;
                return Err(err);
            }
        }
        let sid = delivery.sid.clone();
        delivery.commit().await?;
        let _ = self.store.purge_expired_threepid_sessions(now).await;
        Ok(TokenRequested { sid, submit_url })
    }

    /// The mail did not go out: the next one need not wait for it.
    fn no_mail(&self, counted: &[(Counted, String)]) {
        for key in counted {
            self.mail_counts.give_back(key);
        }
    }

    /// Checks a mailed code. Returns the session's `next_link` once validated.
    pub async fn submit_email_token(
        &self,
        sid: &str,
        client_secret: &str,
        token: &str,
    ) -> Result<Option<String>> {
        let session = self.store.threepid_session(sid).await?;
        let Some(session) = session.filter(|s| s.client_secret == client_secret) else {
            return Err(threepid_error(ErrorKind::ThreepidAuthFailed, UNKNOWN_CODE));
        };
        // Counted as a wrong one until it turns out right: many may come at the same time.
        let key = (Counted::WrongCode, counted_mailbox(&session.address));
        let counted = (self.mail_counts.take(key.clone(), key.0.allowance())).is_ok();
        let max_failures = if counted { MAX_FAILURES } else { 1 };
        let confirmation = self
            .store
            .confirm_threepid_session(sid, client_secret, &digest(token.trim()), max_failures)
            .await?;
        if counted && confirmation != ThreepidConfirmation::WrongCode {
            self.mail_counts.give_back(&key);
        }
        let message = match confirmation {
            ThreepidConfirmation::Confirmed(next) => return Ok(next),
            ThreepidConfirmation::UnknownOrExpired => UNKNOWN_CODE,
            ThreepidConfirmation::TooManyFailures => "Too many wrong codes. Ask for a new one.",
            ThreepidConfirmation::WrongCode => "That code is not right.",
        };
        Err(threepid_error(ErrorKind::ThreepidAuthFailed, message))
    }

    /// Check the local signup proof before marking the email UIA stage complete. Account
    /// creation rechecks and consumes the proof in its own transaction.
    pub async fn registration_email_validated(
        &self,
        sid: &str,
        client_secret: &str,
    ) -> Result<bool> {
        Ok(self.store.threepid_session(sid).await?.is_some_and(|s| {
            s.purpose == ThreepidPurpose::Registration
                && s.medium == MEDIUM_EMAIL
                && s.client_secret == client_secret
                && s.validated_at.is_some()
                && s.expires_ts > now_ts()
        }))
    }

    /// Adds the address of a validated session to `user`'s account.
    pub async fn add_threepid(&self, user: &UserId, sid: &str, client_secret: &str) -> Result<()> {
        match self
            .store
            .bind_validated_threepid(user, sid, client_secret)
            .await
        {
            Ok(ThreepidBinding::Bound) => Ok(()),
            Ok(ThreepidBinding::UnknownOrExpired) => {
                Err(threepid_error(ErrorKind::ThreepidAuthFailed, UNKNOWN_CODE))
            }
            Ok(ThreepidBinding::Unconfirmed) => Err(threepid_error(
                ErrorKind::ThreepidAuthFailed,
                "The address has not been confirmed yet: give the code from the mail first.",
            )),
            Ok(ThreepidBinding::InUse) => Err(threepid_error(
                ErrorKind::ThreepidInUse,
                "That email address is already on an account.",
            )),
            Err(asaroton_store::Error::AccountDeactivated) => {
                Err(asaroton_auth::AuthError::Deactivated.into())
            }
            Err(asaroton_store::Error::AccountLocked) => {
                Err(asaroton_auth::AuthError::Locked.into())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn threepids(&self, user: &UserId) -> Result<Vec<UserThreepid>> {
        Ok(self.store.user_threepids(user).await?)
    }

    /// Removes an address from `user`'s account; whether it was there.
    pub async fn delete_threepid(
        &self,
        user: &UserId,
        medium: &str,
        address: &str,
    ) -> Result<bool> {
        if medium != MEDIUM_EMAIL {
            return Ok(self
                .store
                .delete_user_threepid(user, medium, address)
                .await?);
        }
        let exact = email_lookup_address(address);
        if self
            .store
            .delete_user_threepid(user, medium, &exact)
            .await?
        {
            return Ok(true);
        }
        // Classic address management historically stored the whole address in lowercase.
        // The store permits this alias only for accounts created without verified signup email.
        if self.oauth_metadata.get().is_none()
            && let Some(legacy) = normalise_email(address)
            && legacy != exact
        {
            return Ok(self.store.delete_legacy_email_alias(user, &legacy).await?);
        }
        Ok(false)
    }

    /// The account an address belongs to.
    pub async fn threepid_owner(&self, medium: &str, address: &str) -> Result<Option<OwnedUserId>> {
        Ok(self.store.threepid_owner(medium, address).await?)
    }
}

fn percent(s: &str) -> String {
    percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_means_the_one_in_that_case_or_the_only_one() {
        let of = |address: &str, user: &UserId| (address.to_owned(), user.to_owned());
        let (ann, bob) = (ruma::user_id!("@ann:test"), ruma::user_id!("@bob:test"));
        let meant = |found: &[(String, OwnedUserId)], typed: &str| {
            meant_email(found, typed).map(|(address, _)| address.clone())
        };
        assert_eq!(meant(&[], "ann@example.org"), None);
        let one = [of("Ann@example.org", ann)];
        assert_eq!(
            meant(&one, "ANN@example.org").as_deref(),
            Some("Ann@example.org")
        );
        let two = [one[0].clone(), of("ann@example.org", bob)];
        assert_eq!(
            meant(&two, "Ann@example.org").as_deref(),
            Some("Ann@example.org")
        );
        assert_eq!(meant(&two, "ANN@example.org"), None);
        let own = [one[0].clone(), of("ann@example.org", ann)];
        assert_eq!(
            meant(&own, "ANN@example.org").as_deref(),
            Some("Ann@example.org")
        );
    }

    #[test]
    fn a_mailbox_gets_a_mail_a_minute_and_no_client_takes_them_all() {
        let counts = MailCounts::default();
        let start = Instant::now();
        let ask = |client, second| {
            let now = start + Duration::from_secs(second);
            count_mail(&counts, counted_mailbox("Ann@example.org"), client, now).map(drop)
        };
        assert_eq!(ask("192.0.2.1", 0), Ok(()));
        assert_eq!(ask("192.0.2.2", 20), Err(Duration::from_secs(40)));
        // One that did not go out is not waited for.
        let bob = || count_mail(&counts, "bob@example.org".into(), "192.0.2.1", start);
        for key in bob().unwrap() {
            counts.give_back(&key);
        }
        assert!(bob().is_ok());

        let sent = (1..60)
            .filter(|minute| ask("192.0.2.1", minute * 60).is_ok())
            .count();
        assert_eq!(sent, 8, "four more at once, and one every twelve minutes");
        assert_eq!(ask("192.0.2.2", 60 * 60), Ok(()));
    }

    #[test]
    fn signup_preserves_the_smtp_localpart() {
        assert_eq!(
            registration_email("  Ann.Team+tag@EXAMPLE.Org ").as_deref(),
            Some("Ann.Team+tag@example.org"),
        );
        assert_eq!(registration_email("ann..team@example.org"), None);
        assert_eq!(registration_email("ann@-example.org"), None);
    }

    #[test]
    fn email_addresses_are_normalised_and_checked() {
        assert_eq!(
            normalise_email("  Ann@Example.ORG "),
            Some("ann@example.org".into())
        );
        assert_eq!(normalise_email("ann@example"), None);
        assert_eq!(normalise_email("@example.org"), None);
        assert_eq!(normalise_email("ann example@example.org"), None);
        assert_eq!(normalise_email("ann@@example.org"), None);
        assert_eq!(normalise_email("<ann@example.org>"), None);
        // Quoted local parts and escapes are refused (RUSTSEC-2026-0563).
        assert_eq!(normalise_email("\"victim@example.org\"@evil.example"), None);
        assert_eq!(normalise_email("ann\\@x@example.org"), None);
        assert_eq!(
            normalise_email("ann+tag@example.org"),
            Some("ann+tag@example.org".into())
        );
    }
}
