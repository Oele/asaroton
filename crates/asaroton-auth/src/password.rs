//! Password hashing with Argon2id (PHC string format). The bcrypt hashes of Synapse are verified
//! too, and replaced on the next login.

use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use rand::RngCore;
use unicode_normalization::UnicodeNormalization;

/// Hash a password. CPU-heavy: call from `spawn_blocking` on hot paths.
pub fn hash_password(password: &str) -> Result<String, argon2::password_hash::Error> {
    let mut salt_bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut salt_bytes);
    let salt = SaltString::encode_b64(&salt_bytes)?;
    Ok(Argon2::default()
        .hash_password(password.as_bytes(), &salt)?
        .to_string())
}

/// Verify a password against a stored PHC hash. Returns `false` for malformed hashes.
pub fn verify_password(hash: &str, password: &str) -> bool {
    // Hashes imported from Synapse are bcrypt; they are replaced on the next login.
    // Synapse hashes the NFKC form of a password. A hash that another program gave it need not be
    // of that form.
    if is_bcrypt(hash) {
        let verify = |password: &str| bcrypt::verify(password, hash).unwrap_or(false);
        let normal: String = password.nfkc().collect();
        return verify(&normal) || (normal != password && verify(password));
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

    #[test]
    fn a_bcrypt_hash_is_of_the_normal_form() {
        let of_synapse = bcrypt::hash("caf\u{e9} 12", 4).unwrap();
        for typed in ["caf\u{e9} 12", "cafe\u{301} 12", "cafe\u{301}\u{a0}1\u{b2}"] {
            assert!(verify_password(&of_synapse, typed), "{typed:?}");
        }
        assert!(!verify_password(&of_synapse, "cafe 12"));
        let as_typed = bcrypt::hash("1\u{b2}", 4).unwrap();
        assert!(verify_password(&as_typed, "1\u{b2}"));
        assert!(!verify_password(&as_typed, "12"));
    }
}
