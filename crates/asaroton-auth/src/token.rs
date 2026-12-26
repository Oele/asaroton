//! Random token and ID generation, and the comparison of secrets.

use rand::{Rng, distr::Alphanumeric};

fn random_alnum(len: usize) -> String {
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(len)
        .map(char::from)
        .collect()
}

/// An access or refresh token. The prefix makes tokens recognisable in logs and secret
/// scanners (`tsa_` access, `tsr_` refresh), following the Synapse `syt_` convention.
pub fn generate_token(prefix: &str) -> String {
    generate_token_of(prefix, 40)
}

fn generate_token_of(prefix: &str, len: usize) -> String {
    format!("{prefix}_{}", random_alnum(len))
}

/// The random part of a refresh token's line, and what comes before and after it.
const LINE: usize = 22;

/// A refresh token, to replace the one `before` it if there is one. Tokens that replace each
/// other are of one line: they begin alike (see [`refresh_line`]).
pub fn generate_refresh_token(before: Option<&str>) -> String {
    let line = before.and_then(refresh_line).map_or_else(
        || format!("{}_", generate_token_of("tsr", LINE)),
        str::to_owned,
    );
    format!("{line}{}", random_alnum(40))
}

/// What a refresh token has in common with those that it replaced, if it is of a line.
#[must_use]
pub fn refresh_line(token: &str) -> Option<&str> {
    let line = token.get(.."tsr_".len() + LINE + "_".len())?;
    let is_line = line.starts_with("tsr_") && line.ends_with('_') && line.len() < token.len();
    is_line.then_some(line)
}

/// Whether two secrets are the same, in a time that tells nothing but their length.
#[must_use]
pub fn same_secret(a: &str, b: &str) -> bool {
    let differ = |all: u8, (a, b): (u8, u8)| all | (a ^ b);
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, differ) == 0
}

/// A device ID: 10 upper-case alphanumerics, like most servers generate.
pub fn generate_device_id() -> ruma::OwnedDeviceId {
    let id: String = random_alnum(10).to_ascii_uppercase();
    ruma::OwnedDeviceId::from(id)
}

/// An opaque session/transaction ID.
pub fn generate_session_id() -> String {
    random_alnum(24)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refresh_tokens_that_replace_each_other_begin_alike() {
        let first = generate_refresh_token(None);
        let line = refresh_line(&first).unwrap();
        let next = generate_refresh_token(Some(&first));
        assert_ne!(first, next);
        assert_eq!(refresh_line(&next), Some(line));
        assert_ne!(refresh_line(&generate_refresh_token(None)), Some(line));
        // One of before there were lines starts one.
        let old = generate_token("tsr");
        assert_eq!(refresh_line(&old), None);
        assert!(refresh_line(&generate_refresh_token(Some(&old))).is_some());
        for other in [
            "",
            line,
            "tsr_",
            &generate_token("tsa"),
            "é".repeat(40).as_str(),
        ] {
            assert_eq!(refresh_line(other), None, "{other}");
        }
    }
}
