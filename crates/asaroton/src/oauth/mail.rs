use std::time::{Duration, SystemTime};

use asaroton_service::{config::EmailSettings, email};
use lithostroton::{EmailCode, HostError, page_language};
use tokio::sync::mpsc;

#[derive(Clone, Copy)]
pub(super) enum Purpose<'a> {
    Account(&'a str),
    Registration,
    Recovery,
}

struct Message {
    address: String,
    subject: String,
    body: String,
    expires_at: SystemTime,
}

pub(super) struct MailQueue {
    sender: mpsc::Sender<Message>,
    server: String,
}

pub(super) struct Permit {
    slot: mpsc::OwnedPermit<Message>,
    server: String,
    /// Of the page that asks for the mail. It is sent from a task of its own at times, where the
    /// language is not known.
    language: &'static str,
}

impl MailQueue {
    pub(super) fn new(settings: EmailSettings, server: String) -> Self {
        let (sender, mut receiver) = mpsc::channel::<Message>(128);
        tokio::spawn(async move {
            while let Some(message) = receiver.recv().await {
                for attempt in 0..2 {
                    let Ok(time_left) = message.expires_at.duration_since(SystemTime::now()) else {
                        break;
                    };
                    let send =
                        email::send(&settings, &message.address, &message.subject, &message.body);
                    if matches!(
                        tokio::time::timeout(time_left.min(Duration::from_secs(30)), send).await,
                        Ok(Ok(()))
                    ) {
                        break;
                    }
                    if attempt == 0 {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    } else {
                        tracing::warn!("could not deliver an OAuth email before retry limit");
                    }
                }
            }
        });
        Self { sender, server }
    }

    /// Reserve capacity before replacing an outstanding proof. Only a committed proof sends mail.
    pub(super) fn reserve(&self) -> Result<Permit, HostError> {
        let slot =
            self.sender.clone().try_reserve_owned().map_err(|_| {
                HostError::Failed("email delivery is temporarily unavailable".into())
            })?;
        Ok(Permit {
            slot,
            server: self.server.clone(),
            language: page_language(),
        })
    }
}

impl Permit {
    pub(super) fn send(self, address: &str, purpose: Purpose<'_>, code: &EmailCode) {
        let (subject, body) = written(self.language, &self.server, purpose, code);
        self.slot.send(Message {
            address: address.to_owned(),
            subject,
            body,
            expires_at: code.expires_at,
        });
    }
}

fn written(
    language: &str,
    server: &str,
    purpose: Purpose<'_>,
    code: &EmailCode,
) -> (String, String) {
    let (code, page) = (&code.code, &code.page);
    if language == "nl" {
        let (subject, operation) = match purpose {
            Purpose::Account(user) => (
                format!("Bevestig je e-mailadres op {server}"),
                format!("dit adres toe te voegen aan {user}"),
            ),
            Purpose::Registration => (
                format!("Bevestig je e-mailadres op {server}"),
                format!("een account te maken op {server}"),
            ),
            Purpose::Recovery => (
                format!("Nieuw wachtwoord voor {server}"),
                format!("een nieuw wachtwoord te kiezen op {server}"),
            ),
        };
        let body = format!(
            "Open de pagina hieronder en vul deze code in om {operation}.\n\n{code}\n\n{page}\n\nHeb je dit niet aangevraagd, dan kun je dit bericht negeren.\n"
        );
        return (subject, body);
    }
    let (subject, operation) = match purpose {
        Purpose::Account(user) => (
            format!("Verify your email address on {server}"),
            format!("add this address to {user}"),
        ),
        Purpose::Registration => (
            format!("Verify your email address on {server}"),
            format!("register an account on {server}"),
        ),
        Purpose::Recovery => (
            format!("Reset your password on {server}"),
            format!("reset your password on {server}"),
        ),
    };
    let body = format!(
        "To {operation}, open the page below and enter this code.\n\n{code}\n\n{page}\n\nIf you did not request this, you can ignore this message.\n"
    );
    (subject, body)
}
