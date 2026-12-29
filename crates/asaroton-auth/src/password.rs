//! Password hashing with Argon2id (PHC string format). The bcrypt hashes of Synapse are verified
//! too, and replaced on the next login.

use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use rand::RngCore;
use unicode_normalization::UnicodeNormalization;

/// The same password can be typed in several ways: a phone makes one character of three dots, and
/// an accent is a character of its own or not. This form (NFKC) is that of all of them. Synapse
/// hashes it too.
fn normal_form(password: &str) -> String {
    password.nfkc().collect()
}

/// Hash a password. CPU-heavy: call from `spawn_blocking` on hot paths.
pub fn hash_password(password: &str) -> Result<String, argon2::password_hash::Error> {
    let mut salt_bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut salt_bytes);
    let salt = SaltString::encode_b64(&salt_bytes)?;
    Ok(Argon2::default()
        .hash_password(normal_form(password).as_bytes(), &salt)?
        .to_string())
}

/// Verify a password against a stored PHC hash. Returns `false` for malformed hashes.
pub fn verify_password(hash: &str, password: &str) -> bool {
    let normal = normal_form(password);
    // Asaroton hashed a password as it was typed until the end of 2026, and so may another program
    // that gave Synapse a hash.
    matches(hash, &normal) || (normal != password && matches(hash, password))
}

fn matches(hash: &str, password: &str) -> bool {
    // Hashes imported from Synapse are bcrypt; they are replaced on the next login.
    if is_bcrypt(hash) {
        return bcrypt::verify(password, hash).unwrap_or(false);
    }
    let Ok(parsed) = PasswordHash::new(hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

/// Whether a stored hash is a bcrypt hash (as Synapse produces) rather than argon2.
#[must_use]
pub fn is_bcrypt(hash: &str) -> bool {
    hash.starts_with("$2a$") || hash.starts_with("$2b$") || hash.starts_with("$2y$")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let h = hash_password("correct horse").unwrap();
        assert!(h.starts_with("$argon2id$"));
        assert!(verify_password(&h, "correct horse"));
        assert!(!verify_password(&h, "wrong"));
        assert!(!verify_password("garbage", "x"));
    }

    const TYPED: [&str; 3] = [
        "caf\u{e9} 12...",
        "cafe\u{301} 12\u{2026}",
        "cafe\u{301}\u{a0}1\u{b2}\u{2026}",
    ];

    #[test]
    fn a_password_can_be_typed_in_several_ways() {
        for first in TYPED {
            let hash = hash_password(first).unwrap();
            for typed in TYPED {
                assert!(verify_password(&hash, typed), "{first:?}, {typed:?}");
            }
            assert!(!verify_password(&hash, "cafe 12..."));
        }
    }

    #[test]
    fn a_bcrypt_hash_is_of_the_normal_form() {
        let of_synapse = bcrypt::hash(TYPED[0], 4).unwrap();
        for typed in TYPED {
            assert!(verify_password(&of_synapse, typed), "{typed:?}");
        }
        assert!(!verify_password(&of_synapse, "cafe 12..."));
    }

    #[test]
    fn a_hash_of_a_password_as_it_was_typed_still_counts() {
        let salt = SaltString::encode_b64(&[7; 16]).unwrap();
        let earlier = Argon2::default().hash_password("1\u{b2}".as_bytes(), &salt);
        for hash in [
            earlier.unwrap().to_string(),
            bcrypt::hash("1\u{b2}", 4).unwrap(),
        ] {
            assert!(verify_password(&hash, "1\u{b2}"), "{hash}");
            assert!(!verify_password(&hash, "12"), "{hash}");
        }
    }
}
