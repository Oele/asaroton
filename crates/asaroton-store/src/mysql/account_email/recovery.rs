use ruma::{OwnedDeviceId, OwnedServerName, UserId};
use sqlx::{MySql, Transaction};

use super::{
    super::{device_keys::delete_signatures, device_lists},
    ActiveAccount,
};
use crate::{EmailResetResult, KeyNews, Result, Ts, now_ts};

pub(super) async fn live_proof(
    tx: &mut Transaction<'_, MySql>,
    account: &ActiveAccount,
    digest: &[u8],
    claimed: bool,
    now: Ts,
) -> Result<Option<(i64, Ts)>> {
    let proof: Option<(i64, Ts)> = sqlx::query_as(
        "SELECT p.id,p.expires_ts FROM account_email_proofs p
         JOIN user_threepids t ON t.user_pk=p.user_pk AND t.medium_hash=UNHEX(SHA2('email',256))
          AND t.medium=_binary'email' AND t.address_hash=p.address_hash AND t.address=p.address
         WHERE p.user_pk=? AND p.purpose='reset' AND p.digest_hash=UNHEX(SHA2(?,256))
          AND p.digest=? AND p.credential_version=? AND p.claimed=? FOR UPDATE OF p FOR SHARE OF t",
    )
    .bind(account.id)
    .bind(digest)
    .bind(digest)
    .bind(account.credential_version)
    .bind(claimed)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(proof.filter(|(_, expiry)| *expiry > now.max(now_ts())))
}

pub(super) async fn change_password(
    tx: &mut Transaction<'_, MySql>,
    account: &ActiveAccount,
    user: &UserId,
    hash: &str,
    servers: &[OwnedServerName],
) -> Result<EmailResetResult> {
    sqlx::query(
        "UPDATE users SET password_hash=?,credential_version=credential_version+1 WHERE id=?",
    )
    .bind(hash)
    .bind(account.id)
    .execute(&mut **tx)
    .await?;
    let revoked_access_tokens: Vec<String> = sqlx::query_scalar(
        "SELECT CONVERT(token USING utf8mb4) FROM access_tokens WHERE user_pk=? FOR UPDATE",
    )
    .bind(account.id)
    .fetch_all(&mut **tx)
    .await?;
    let devices: Vec<String> = sqlx::query_scalar(
        "SELECT CONVERT(device_id USING utf8mb4) FROM devices WHERE user_pk=? FOR UPDATE",
    )
    .bind(account.id)
    .fetch_all(&mut **tx)
    .await?;
    for statement in [
        "DELETE FROM access_tokens WHERE user_pk=?",
        "DELETE FROM refresh_tokens WHERE user_pk=?",
        // Inboxes and dehydrated payloads belong to the device incarnation.
        "DELETE FROM devices WHERE user_pk=?",
    ] {
        sqlx::query(statement)
            .bind(account.id)
            .execute(&mut **tx)
            .await?;
    }
    let name = user.as_str().as_bytes();
    for statement in [
        "DELETE FROM pushers WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
        "DELETE FROM device_keys WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
        // Both one-time and fallback keys cascade from these per-device scopes.
        "DELETE FROM one_time_key_scopes WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
    ] {
        sqlx::query(statement)
            .bind(name)
            .bind(name)
            .execute(&mut **tx)
            .await?;
    }
    let deleted_devices: Vec<_> = devices.into_iter().map(OwnedDeviceId::from).collect();
    for device in &deleted_devices {
        delete_signatures(&mut *tx, user, device.as_str()).await?;
    }
    let news = KeyNews::of_deleted(user, &deleted_devices, servers);
    let at = device_lists::record_news(tx, user, &news).await?;
    Ok(EmailResetResult {
        revoked_access_tokens,
        deleted_devices,
        at,
    })
}
