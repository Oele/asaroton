//! Server signing key management.

use asaroton_core::SigningKey;
use asaroton_store::{KeyStore, now_ts};
use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
use rand::RngCore;

use crate::Result;

/// The active signing key, if there is one.
pub async fn signing_key(store: &dyn KeyStore) -> Result<Option<SigningKey>> {
    let keys = store.local_signing_keys().await?;
    let Some(active) = keys.iter().find(|k| k.expired_ts.is_none()) else {
        return Ok(None);
    };
    let version = active.key_id.as_str().trim_start_matches("ed25519:");
    Ok(Some(SigningKey::from_base64_seed(
        &active.seed_b64,
        version,
    )?))
}

/// Load the active signing key, creating one on first start.
pub async fn load_or_create_signing_key(store: &dyn KeyStore) -> Result<SigningKey> {
    loop {
        if let Some(active) = signing_key(store).await? {
            return Ok(active);
        }
        let mut seed = [0u8; 32];
        rand::rng().fill_bytes(&mut seed);
        let key = SigningKey::from_seed(&seed, &random_version())?;
        if store
            .try_initialize_local_signing_key(key.key_id(), &STANDARD_NO_PAD.encode(seed), now_ts())
            .await?
        {
            tracing::info!(key_id = %key.key_id(), "generated new server signing key");
            return Ok(key);
        }
        // Another opener won, or the generated version belongs to an expired key.
    }
}

fn random_version() -> String {
    use rand::{Rng, distr::Alphanumeric};
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(6)
        .map(char::from)
        .collect()
}
