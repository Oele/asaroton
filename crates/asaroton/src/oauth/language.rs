//! Our own words on Lithostroton's pages, in the language of the page. In English they stand
//! where they are said; a text without a translation stays English.

use lithostroton::{HostError, page_language};

use asaroton_service::account::{INVALID_REGISTRATION_INVITATION, INVALID_REGISTRATION_TERMS};

const DUTCH: &[(&str, &str)] = &[
    (
        "User ID has an invalid length.",
        "Deze gebruikersnaam is leeg of te lang.",
    ),
    (
        "A user name is made of lowercase letters, digits and the characters . _ = - / + only.",
        "Een gebruikersnaam bestaat alleen uit kleine letters, cijfers en de tekens . _ = - / +",
    ),
    (
        "An application service controls this Matrix user ID.",
        "Deze gebruikersnaam hoort bij een koppeling van de server. Kies een andere.",
    ),
    ("Password too long.", "Dit wachtwoord is te lang."),
    (
        "Registration has been disabled.",
        "Op deze server kun je geen account maken.",
    ),
    (
        INVALID_REGISTRATION_INVITATION,
        "Vul een geldige uitnodigingscode in.",
    ),
    (
        INVALID_REGISTRATION_TERMS,
        "Lees de voorwaarden van deze server en ga ermee akkoord.",
    ),
    (
        "Verify your email address to register.",
        "Bevestig eerst je e-mailadres.",
    ),
    (
        "That email address is already on an account.",
        "Dit e-mailadres hoort al bij een account.",
    ),
    (
        "Too many wrong passwords for this account: try again later.",
        "Er is te vaak een verkeerd wachtwoord ingevuld voor dit account. Probeer het later opnieuw.",
    ),
    (
        "The account validity period has ended.",
        "De geldigheid van dit account is verlopen.",
    ),
    (
        "This account has been locked.",
        "Dit account is geblokkeerd.",
    ),
    ("Sign in again.", "Meld je opnieuw aan."),
    (
        "You cannot change your display name while your account is suspended.",
        "Je kunt je weergavenaam niet wijzigen zolang je account is opgeschort.",
    ),
];

/// A refusal for the visitor of the page that is being answered.
pub(super) fn refused(reason: &str) -> HostError {
    HostError::Refused(translated(page_language(), reason))
}

fn translated(language: &str, english: &str) -> String {
    if language != "nl" {
        return english.to_owned();
    }
    if let Some(minimum) = english
        .strip_prefix("Choose a password with at least ")
        .and_then(|rest| rest.strip_suffix(" characters."))
    {
        return format!("Kies een wachtwoord van minstens {minimum} tekens.");
    }
    DUTCH
        .iter()
        .find(|(key, _)| *key == english)
        .map_or(english, |(_, dutch)| dutch)
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::{DUTCH, translated};

    #[test]
    fn a_text_in_the_language_of_the_page() {
        let (english, dutch) = DUTCH[1];
        assert_eq!(translated("en", english), english);
        assert_eq!(translated("nl", english), dutch);
        assert_eq!(translated("nl", "Something else."), "Something else.");
        assert_eq!(
            translated("nl", "Choose a password with at least 12 characters."),
            "Kies een wachtwoord van minstens 12 tekens."
        );
    }

    /// Each English text is still said somewhere, in these words.
    #[test]
    fn what_is_translated_is_said() {
        let said = [
            include_str!("../oauth.rs"),
            include_str!("account_email.rs"),
            include_str!("../../../asaroton-service/src/account.rs"),
        ]
        .concat();
        for (english, _) in DUTCH {
            assert!(said.contains(&format!("\"{english}\"")), "{english}");
        }
    }
}
