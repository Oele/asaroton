//! End-to-end encryption support: device keys, one-time/fallback keys, cross-signing keys,
//! key signatures, the device-list change stream, and to-device messaging.
//!
//! The server never interprets key material; it stores and serves signed JSON blobs.

use std::collections::{BTreeMap, HashSet};

use asaroton_core::canonical;
use asaroton_store::{KeyNews, KeySignature, OneTimeKeyRow, SyncStream, UserKeysChange};
use ruma::{
    CanonicalJsonValue, DeviceId, OwnedDeviceId, OwnedRoomId, OwnedServerName, OwnedUserId,
    ServerName, UserId, serde::Base64, signatures::PublicKeyMap,
};
use serde_json::{Value, json};

use crate::{Error, Notification, Result, Services, txn::TxnTurn};

/// Result of `/keys/query` for the users we know about.
#[derive(Debug, Default)]
pub struct KeyQueryResult {
    pub device_keys: BTreeMap<OwnedUserId, BTreeMap<OwnedDeviceId, Value>>,
    pub master_keys: BTreeMap<OwnedUserId, Value>,
    pub self_signing_keys: BTreeMap<OwnedUserId, Value>,
    pub user_signing_keys: BTreeMap<OwnedUserId, Value>,
}

// Limits on uploaded keys (tracker #149). Device keys go out to every server that shares a
// room with the user, in device-list updates and answers to key queries; a malformed or huge
// set made other servers fail on the transaction, which was then tried again for days. Real
// device keys take well under 2 KiB, a one-time key a few hundred bytes.

/// Device keys as JSON, in bytes.
pub const MAX_DEVICE_KEYS_BYTES: usize = 16 * 1024;
/// Entries of `algorithms`, of `keys`, and signatures in all.
pub const MAX_DEVICE_KEY_ENTRIES: usize = 32;
/// One key or signature, or one algorithm name, in bytes.
pub const MAX_KEY_VALUE_BYTES: usize = 1024;
/// One-time or fallback keys in one upload.
pub const MAX_KEYS_PER_UPLOAD: usize = 200;
/// One one-time or fallback key as JSON, in bytes.
pub const MAX_ONE_TIME_KEY_BYTES: usize = 4096;

/// The ID and the public key of a cross-signing key: exactly one, and the ID is its name.
fn cross_signing_public_key(key: &Value) -> Option<(&str, &str)> {
    let keys = key.get("keys")?.as_object()?;
    let (id, public) = keys.iter().next()?;
    let public = public.as_str()?;
    (keys.len() == 1 && id.strip_prefix("ed25519:") == Some(public)).then_some((id, public))
}

/// Whether `key` has a signature of `user`'s master key, and it is right.
fn signed_by_master(user: &UserId, key: &Value, master: &Value) -> bool {
    let Some((id, public)) = cross_signing_public_key(master) else {
        return false;
    };
    let Some(signature) = key
        .get("signatures")
        .and_then(|s| s.get(user.as_str())?.get(id))
    else {
        return false;
    };
    // Only this one: others, by devices for instance, say nothing here.
    let mut object = key.clone();
    object["signatures"] = json!({ user.as_str(): { id: signature } });
    let Ok(CanonicalJsonValue::Object(object)) = CanonicalJsonValue::try_from(object) else {
        return false;
    };
    let Ok(public) = Base64::parse(public) else {
        return false;
    };
    let mut known = PublicKeyMap::new();
    known
        .entry(user.to_string())
        .or_default()
        .insert(id.to_owned(), public);
    asaroton_core::signing::verify_json(&known, &object).is_ok()
}

/// Why uploaded device keys are not taken, if so: they must be of the form the spec gives
/// (`algorithms` a list of names, `keys` and `signatures` maps to strings) and small.
fn device_keys_refusal(dk: &Value) -> Option<String> {
    let size = serde_json::to_vec(dk).map_or(usize::MAX, |v| v.len());
    if size > MAX_DEVICE_KEYS_BYTES {
        return Some(format!(
            "device keys may take at most {MAX_DEVICE_KEYS_BYTES} bytes"
        ));
    }
    let short = |v: &Value| {
        v.as_str()
            .is_some_and(|s| !s.is_empty() && s.len() <= MAX_KEY_VALUE_BYTES)
    };
    let Some(algorithms) = dk.get("algorithms").and_then(Value::as_array) else {
        return Some("device keys need a list of algorithms".to_owned());
    };
    if algorithms.len() > MAX_DEVICE_KEY_ENTRIES || !algorithms.iter().all(short) {
        return Some("algorithms must be a short list of names".to_owned());
    }
    let Some(keys) = dk.get("keys").and_then(Value::as_object) else {
        return Some("device keys need a map of keys".to_owned());
    };
    if keys.len() > MAX_DEVICE_KEY_ENTRIES
        || !keys.iter().all(|(id, key)| id.contains(':') && short(key))
    {
        return Some("keys must map key IDs (algorithm:name) to keys".to_owned());
    }
    match dk.get("signatures") {
        None => {}
        Some(Value::Object(by_user)) => {
            let mut count = 0;
            for signatures in by_user.values() {
                let Some(signatures) = signatures.as_object() else {
                    return Some("signatures must map users to maps of signatures".to_owned());
                };
                count += signatures.len();
                if !signatures.values().all(short) {
                    return Some("a signature must be a string".to_owned());
                }
            }
            if count > MAX_DEVICE_KEY_ENTRIES {
                return Some("too many signatures".to_owned());
            }
        }
        Some(_) => return Some("signatures must be a map".to_owned()),
    }
    None
}

/// Why uploaded one-time or fallback keys are not taken, if so.
fn one_time_keys_refusal(keys: &BTreeMap<String, Value>) -> Option<String> {
    if keys.len() > MAX_KEYS_PER_UPLOAD {
        return Some(format!(
            "at most {MAX_KEYS_PER_UPLOAD} one-time or fallback keys in one upload"
        ));
    }
    for key in keys.values() {
        let size = serde_json::to_vec(key).map_or(usize::MAX, |v| v.len());
        if !(key.is_string() || key.is_object()) || size > MAX_ONE_TIME_KEY_BYTES {
            return Some(format!(
                "a one-time key is a string or a signed key of at most {MAX_ONE_TIME_KEY_BYTES} bytes"
            ));
        }
    }
    None
}

fn key_rows(keys: &BTreeMap<String, Value>) -> Result<Vec<OneTimeKeyRow>> {
    keys.iter()
        .map(|(id, key)| {
            let (algorithm, key_id) = id
                .split_once(':')
                .ok_or_else(|| Error::bad_json(format!("invalid key id {id}")))?;
            Ok(OneTimeKeyRow {
                algorithm: algorithm.to_owned(),
                key_id: key_id.to_owned(),
                key: key.clone(),
            })
        })
        .collect()
}

/// Validate both sets of key IDs before the first write, including for MSC3814.
pub(crate) fn prepare_key_upload(
    user_id: &UserId,
    device_id: &DeviceId,
    device_keys: Option<&Value>,
    one_time_keys: &BTreeMap<String, Value>,
    fallback_keys: &BTreeMap<String, Value>,
) -> Result<(Vec<OneTimeKeyRow>, Vec<OneTimeKeyRow>)> {
    if let Some(dk) = device_keys {
        let uid = dk.get("user_id").and_then(|v| v.as_str());
        let did = dk.get("device_id").and_then(|v| v.as_str());
        if uid != Some(user_id.as_str()) || did != Some(device_id.as_str()) {
            return Err(Error::invalid_param(
                "Device keys do not belong to the authenticated device.",
            ));
        }
        if let Some(why) = device_keys_refusal(dk) {
            return Err(Error::bad_json(why));
        }
    }
    if let Some(why) =
        one_time_keys_refusal(one_time_keys).or_else(|| one_time_keys_refusal(fallback_keys))
    {
        return Err(Error::bad_json(why));
    }
    for key in (device_keys.into_iter())
        .chain(one_time_keys.values())
        .chain(fallback_keys.values())
    {
        canonical::check(key, canonical::MAX_LEVELS)?;
    }
    Ok((key_rows(one_time_keys)?, key_rows(fallback_keys)?))
}

/// Whether the key that signed a device is the device's own.
fn is_own_signature(device_id: &str, key_id: &str) -> bool {
    key_id.strip_prefix("ed25519:") == Some(device_id)
}

impl Services {
    /// `/keys/upload`.
    pub async fn upload_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        device_keys: Option<Value>,
        one_time_keys: &BTreeMap<String, Value>,
        fallback_keys: &BTreeMap<String, Value>,
    ) -> Result<BTreeMap<String, u64>> {
        let (one_time_keys, fallback_keys) = prepare_key_upload(
            user_id,
            device_id,
            device_keys.as_ref(),
            one_time_keys,
            fallback_keys,
        )?;
        // A client that lost its keys and signed in once more under the same device ID is another
        // device. What the old one left would be given out as if it were of this one.
        if let Some(dk) = &device_keys
            && let Some(old) = self.store.get_device_keys(user_id, device_id).await?
            && old.get("keys") != dk.get("keys")
        {
            self.store.delete_device_keys(user_id, device_id).await?;
        }
        // One-time and fallback keys go in before the device keys. Storing the device keys
        // is what makes the device visible to others, and whoever sees it will try to claim
        // a one-time key at once: with none there yet they cannot set up a session, and the
        // message they were about to send stays unreadable on the new device.
        if !one_time_keys.is_empty() {
            self.store
                .add_one_time_keys(user_id, device_id, &one_time_keys)
                .await?;
        }
        if !fallback_keys.is_empty() {
            self.store
                .set_fallback_keys(user_id, device_id, &fallback_keys)
                .await?;
        }
        // The counts as the upload left them, read before the device keys make the device
        // visible: someone who claims a key the moment they see it would otherwise make the
        // answer one short now and then (keyuploadtest).
        let counts = self.one_time_key_counts(user_id, device_id).await?;
        if let Some(dk) = device_keys {
            let existing = self.store.get_device_keys(user_id, device_id).await?;
            if existing.as_ref() != Some(&dk) {
                let change = UserKeysChange {
                    devices: [(device_id.to_owned(), Some(dk))].into(),
                    ..UserKeysChange::default()
                };
                self.change_own_keys(user_id, change, &[Some(device_id)])
                    .await?;
            }
        }
        Ok(counts)
    }

    /// Unclaimed one-time keys per algorithm (always includes `signed_curve25519`).
    pub async fn one_time_key_counts(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<BTreeMap<String, u64>> {
        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        for (alg, n) in self.store.count_one_time_keys(user_id, device_id).await? {
            counts.insert(alg, u64::try_from(n).unwrap_or(0));
        }
        counts.entry("signed_curve25519".to_owned()).or_insert(0);
        Ok(counts)
    }

    /// Algorithms with an unused fallback key.
    pub async fn unused_fallback_key_algorithms(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<String>> {
        Ok(self
            .store
            .unused_fallback_algorithms(user_id, device_id)
            .await?)
    }

    /// `/keys/query` for local users (remote users go through federation later).
    pub async fn query_keys(
        &self,
        requester: &UserId,
        users: &BTreeMap<OwnedUserId, Vec<OwnedDeviceId>>,
    ) -> Result<KeyQueryResult> {
        let mut out = KeyQueryResult::default();
        let with_names = self.is_local(requester) || self.config.share_device_names;
        for (user, devices) in users {
            if !self.is_local(user) {
                continue;
            }
            let mut all = self.store.all_device_keys(user).await?;
            if !devices.is_empty() {
                all.retain(|(d, _)| devices.contains(d));
            }
            let mut per_user = BTreeMap::new();
            for (device_id, keys) in all {
                let mut keys = self
                    .device_keys_with_signatures(user, &device_id, keys)
                    .await?;
                if with_names
                    && let Some(d) = self.store.get_device(user, &device_id).await?
                    && let Some(name) = d.display_name
                {
                    keys["unsigned"]["device_display_name"] = json!(name);
                }
                per_user.insert(device_id, keys);
            }
            out.device_keys.insert(user.clone(), per_user);

            if let Some(k) = self
                .master_key_with_signatures(user, Some(requester))
                .await?
            {
                out.master_keys.insert(user.clone(), k);
            }
            if let Some(k) = self
                .store
                .get_cross_signing_key(user, "self_signing")
                .await?
            {
                out.self_signing_keys.insert(user.clone(), k);
            }
            if user == requester
                && let Some(k) = self
                    .store
                    .get_cross_signing_key(user, "user_signing")
                    .await?
            {
                out.user_signing_keys.insert(user.clone(), k);
            }
        }
        Ok(out)
    }

    /// `/keys/claim`: `user -> device -> algorithm` to `user -> device -> key_id -> key`.
    pub async fn claim_keys(
        &self,
        wanted: &BTreeMap<OwnedUserId, BTreeMap<OwnedDeviceId, String>>,
    ) -> Result<BTreeMap<OwnedUserId, BTreeMap<OwnedDeviceId, BTreeMap<String, Value>>>> {
        let mut out: BTreeMap<OwnedUserId, BTreeMap<OwnedDeviceId, BTreeMap<String, Value>>> =
            BTreeMap::new();
        for (user, devices) in wanted {
            if !self.is_local(user) {
                continue;
            }
            for (device, algorithm) in devices {
                if let Some(k) = self
                    .store
                    .claim_one_time_key(user, device, algorithm)
                    .await?
                {
                    out.entry(user.clone())
                        .or_default()
                        .entry(device.clone())
                        .or_default()
                        .insert(format!("{}:{}", k.algorithm, k.key_id), k.key);
                }
            }
        }
        Ok(out)
    }

    /// `/keys/device_signing/upload`.
    /// The self-signing and user-signing keys must be signed by the master key: the one that
    /// comes with them, or else the one that is stored. Nothing is stored unless all is right.
    pub async fn upload_cross_signing_keys(
        &self,
        user_id: &UserId,
        master: Option<Value>,
        self_signing: Option<Value>,
        user_signing: Option<Value>,
    ) -> Result<()> {
        let keys = [
            ("master", master),
            ("self_signing", self_signing),
            ("user_signing", user_signing),
        ];
        for (ty, key) in &keys {
            let Some(key) = key else { continue };
            canonical::check(key, canonical::MAX_LEVELS)?;
            if key.get("user_id").and_then(|v| v.as_str()) != Some(user_id.as_str()) {
                return Err(Error::invalid_param(format!("{ty} key user_id mismatch")));
            }
            let usage = key.get("usage").and_then(Value::as_array);
            if !usage.is_some_and(|u| u.iter().any(|u| u == ty)) {
                return Err(Error::invalid_param(format!("{ty} key without that usage")));
            }
            let Some((_, public)) = cross_signing_public_key(key) else {
                return Err(Error::invalid_param(format!(
                    "the {ty} key must have one ed25519 key, named after itself"
                )));
            };
            // Signatures name a device or a key in the same way (spec: 403).
            if self
                .store
                .get_device(user_id, public.into())
                .await?
                .is_some()
            {
                return Err(Error::forbidden("Key ID in use"));
            }
        }
        if keys[1].1.is_some() || keys[2].1.is_some() {
            let stored;
            let master = if let Some(master) = &keys[0].1 {
                master
            } else {
                stored = self
                    .store
                    .get_cross_signing_key(user_id, "master")
                    .await?
                    .ok_or_else(|| {
                        Error::matrix(
                            ruma::api::error::ErrorKind::MissingParam,
                            http::StatusCode::BAD_REQUEST,
                            "No master signing key is available.",
                        )
                    })?;
                &stored
            };
            for (ty, key) in &keys[1..] {
                if let Some(key) = key
                    && !signed_by_master(user_id, key, master)
                {
                    return Err(Error::custom(
                        "M_INVALID_SIGNATURE",
                        http::StatusCode::BAD_REQUEST,
                        format!("The {ty} key is not signed by the master key."),
                    ));
                }
            }
        }
        let mut change = UserKeysChange::default();
        for (ty, key) in keys {
            let Some(key) = key else { continue };
            let old = self.store.get_cross_signing_key(user_id, ty).await?;
            if old.is_some_and(|old| old.get("keys") != key.get("keys")) {
                // Made on the key that was there.
                change.unsigned.push(ty.to_owned());
            }
            change.of_user.insert(ty.to_owned(), Some(key));
        }
        if change.of_user.is_empty() {
            return Ok(());
        }
        self.change_own_keys(user_id, change, &[None]).await
    }

    /// `/keys/signatures/upload`: `user -> key_id -> signed object`.
    pub async fn upload_signatures(
        &self,
        signer: &UserId,
        signed: &BTreeMap<OwnedUserId, BTreeMap<String, Value>>,
    ) -> Result<BTreeMap<OwnedUserId, BTreeMap<String, Value>>> {
        /// An ed25519 signature is 86 characters of base64, 88 with padding.
        const MOST_SIGNATURE: usize = 88;
        let own_key_ids = self.signing_key_ids(signer).await?;
        let mut failures: BTreeMap<OwnedUserId, BTreeMap<String, Value>> = BTreeMap::new();
        // What the signatures change, and so who has to hear of it: the signer's own devices
        // (other servers cache them, signatures included), the signer's own cross-signing keys
        // (a device signing the master key), and other users' keys (a signature that only the
        // signer may see, so they alone hear of it).
        let mut change = UserKeysChange::default();
        let mut own_devices: Vec<OwnedDeviceId> = Vec::new();
        let mut own_keys = false;
        for (target_user, keys) in signed {
            for (target_key, obj) in keys {
                // By a device or a cross-signing key of the signer: what is under any other name
                // says nothing to anybody, and would be kept with somebody else's key.
                let sigs: Vec<(&String, &str)> = obj
                    .get("signatures")
                    .and_then(|s| s.get(signer.as_str()))
                    .and_then(|s| s.as_object())
                    .into_iter()
                    .flatten()
                    .filter_map(|(key_id, sig)| Some((key_id, sig.as_str()?)))
                    .filter(|(key_id, sig)| {
                        own_key_ids.contains(*key_id) && sig.len() <= MOST_SIGNATURE
                    })
                    .collect();
                if sigs.is_empty() {
                    failures.entry(target_user.clone()).or_default().insert(
                        target_key.clone(),
                        json!({ "errcode": "M_INVALID_SIGNATURE", "error": "No signature by a key of the uploading user." }),
                    );
                    continue;
                }
                // Normalise the target: a device id, or a cross-signing key by its ed25519 key id.
                let is_device = self
                    .store
                    .get_device_keys(target_user, target_key.as_str().into())
                    .await?
                    .is_some();
                let target = if is_device {
                    target_key.clone()
                } else {
                    match self
                        .cross_signing_key_type_for(target_user, target_key)
                        .await?
                    {
                        Some(t) => t,
                        None => {
                            failures.entry(target_user.clone()).or_default().insert(
                                target_key.clone(),
                                json!({ "errcode": "M_NOT_FOUND", "error": "Unknown key." }),
                            );
                            continue;
                        }
                    }
                };
                // What is there already is no news to anybody, and a device's signature on itself
                // is part of its keys.
                let known = self.store.key_signatures(target_user, &target).await?;
                let is_known = |key_id: &str, sig: &str| {
                    is_own_signature(&target, key_id) && target_user == signer
                        || known
                            .iter()
                            .any(|(by, key, text)| by == signer && key == key_id && text == sig)
                };
                let news: Vec<_> = sigs
                    .into_iter()
                    .filter(|(key_id, sig)| !is_known(key_id, sig))
                    .collect();
                if news.is_empty() {
                    continue;
                }
                for (key_id, sig) in news {
                    change.signatures.push(KeySignature {
                        target_user: target_user.clone(),
                        target_key: target.clone(),
                        key_id: key_id.clone(),
                        signature: sig.to_owned(),
                    });
                }
                // The store reports a signature on somebody else's key, to the signer alone.
                if target_user != signer {
                    continue;
                }
                if is_device {
                    let device = OwnedDeviceId::from(target.as_str());
                    if !own_devices.contains(&device) {
                        own_devices.push(device);
                    }
                } else {
                    own_keys = true;
                }
            }
        }
        if !change.signatures.is_empty() {
            let devices = own_devices.iter().map(|device| Some(&**device));
            let changed: Vec<_> = devices.chain(own_keys.then_some(None)).collect();
            self.change_own_keys(signer, change, &changed).await?;
        }
        Ok(failures)
    }

    /// The IDs of the keys that `user` can sign with: those of the devices and the cross-signing
    /// keys.
    async fn signing_key_ids(&self, user: &UserId) -> Result<HashSet<String>> {
        let devices = self.store.list_devices(user).await?;
        let mut ids: HashSet<String> = devices
            .iter()
            .map(|d| format!("ed25519:{}", d.device_id))
            .collect();
        for ty in ["master", "self_signing", "user_signing"] {
            if let Some(key) = self.store.get_cross_signing_key(user, ty).await?
                && let Some(keys) = key.get("keys").and_then(Value::as_object)
            {
                ids.extend(keys.keys().cloned());
            }
        }
        Ok(ids)
    }

    /// Map a cross-signing public key id (`ed25519:...` or bare key) to its type.
    async fn cross_signing_key_type_for(
        &self,
        user: &UserId,
        key_id: &str,
    ) -> Result<Option<String>> {
        for ty in ["master", "self_signing", "user_signing"] {
            if let Some(k) = self.store.get_cross_signing_key(user, ty).await?
                && let Some(keys) = k.get("keys").and_then(|k| k.as_object())
                && keys
                    .iter()
                    .any(|(id, v)| id == key_id || v.as_str() == Some(key_id))
            {
                return Ok(Some(ty.to_owned()));
            }
        }
        Ok(None)
    }

    /// Record that a user's device list changed, wake the syncs that follow it and, for a
    /// local user, tell the servers that share a room with them.
    pub async fn notify_device_list_change(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<()> {
        self.change_own_keys(user_id, UserKeysChange::default(), &[device_id])
            .await
    }

    /// Changes keys of a user of this server and, in one step with that, reports each of
    /// `changed` (a device, or `None` for the cross-signing keys) to those who follow the user:
    /// syncs and the servers that share a room with them.
    pub(crate) async fn change_own_keys(
        &self,
        user_id: &UserId,
        mut change: UserKeysChange,
        changed: &[Option<&DeviceId>],
    ) -> Result<()> {
        let _turn = self.own_keys_turn(user_id).await;
        let servers = if changed.is_empty() {
            Vec::new()
        } else {
            self.servers_told_of_keys(user_id).await?
        };
        for device in changed {
            let news = self.key_news(user_id, *device, &change, &servers).await?;
            change.news.push(news);
        }
        let Some(at) = self.store.change_user_keys(user_id, &change).await? else {
            return Ok(());
        };
        if !changed.is_empty() {
            self.wake_for_keys(user_id, at, &servers);
        }
        if !change.others_signed(user_id).is_empty() {
            let user_id = user_id.to_owned();
            let signer = vec![Notification::User { user_id }];
            self.wake_when_reportable(SyncStream::DeviceLists, at, signer);
        }
        Ok(())
    }

    /// To be held from reading what the news of a change is made of until it is stored: what
    /// other servers are told has everything that was written before it.
    pub(crate) async fn own_keys_turn(&self, user_id: &UserId) -> TxnTurn {
        self.txn_turn(user_id, None, "own_keys").await
    }

    /// The other servers that hear of a change to the keys of a user.
    pub(crate) async fn servers_told_of_keys(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<OwnedServerName>> {
        if !self.is_local(user_id) {
            return Ok(Vec::new());
        }
        let mut servers = self.remote_servers_sharing_rooms_with(user_id).await?;
        servers.retain(|server| self.config.allows_federation_with(server));
        Ok(servers)
    }

    /// The news about a device, or without one about the cross-signing keys, as they are after
    /// `change`.
    pub(crate) async fn key_news(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        change: &UserKeysChange,
        servers: &[OwnedServerName],
    ) -> Result<KeyNews> {
        let edu = if servers.is_empty() {
            Value::Null
        } else {
            self.key_edu(user_id, device_id, change).await?
        };
        Ok(KeyNews {
            device: device_id.map(ToOwned::to_owned),
            edu,
            servers: servers.to_vec(),
        })
    }

    /// Wakes the syncs and servers that hear of a change to the keys of `user_id`. It was stored
    /// with its news, the last at `at`.
    pub(crate) fn wake_for_keys(&self, user_id: &UserId, at: i64, servers: &[OwnedServerName]) {
        let user_id = user_id.to_owned();
        let followers = vec![Notification::DeviceLists { user_id }];
        self.wake_when_reportable(SyncStream::DeviceLists, at, followers);
        let hooks = self.federation();
        for server in servers {
            hooks.wake_sender(server, false);
        }
    }

    /// What other servers are told of a device of a user, or without one of the cross-signing
    /// keys, as they are after `change`. The store adds the place of a device's change among the
    /// others: a server that holds the one before it can apply it on top, one that does not
    /// knows it missed something and fetches the whole list.
    async fn key_edu(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        change: &UserKeysChange,
    ) -> Result<Value> {
        let sign = |key: &mut Value, name: &str| {
            for s in &change.signatures {
                if s.target_user == *user_id && s.target_key == name {
                    key["signatures"][user_id.as_str()][&s.key_id] = json!(s.signature);
                }
            }
        };
        let Some(device_id) = device_id else {
            let mut content = json!({ "user_id": user_id });
            for (ty, name) in [
                ("master", "master_key"),
                ("self_signing", "self_signing_key"),
            ] {
                let key = match change.of_user.get(ty) {
                    Some(key) => key.clone(),
                    None => self.store.get_cross_signing_key(user_id, ty).await?,
                };
                let Some(mut key) = key else { continue };
                if ty == "master" {
                    if !change.unsigned.iter().any(|gone| gone == ty) {
                        self.add_master_key_signatures(user_id, None, &mut key)
                            .await?;
                    }
                    sign(&mut key, ty);
                }
                content[name] = key;
            }
            return Ok(json!({ "edu_type": "m.signing_key_update", "content": content }));
        };
        let keys = match change.devices.get(device_id) {
            Some(keys) => keys.clone(),
            None => self.store.get_device_keys(user_id, device_id).await?,
        };
        let device = self.store.get_device(user_id, device_id).await?;
        let mut content = json!({
            "user_id": user_id, "device_id": device_id,
            "deleted": keys.is_none() && device.is_none(),
        });
        if let Some(n) = device.and_then(|d| self.device_name_for_servers(d)) {
            content["device_display_name"] = json!(n);
        }
        if let Some(keys) = keys {
            let mut keys = self
                .device_keys_with_signatures(user_id, device_id, keys)
                .await?;
            sign(&mut keys, device_id.as_str());
            content["keys"] = keys;
        }
        Ok(json!({ "edu_type": "m.device_list_update", "content": content }))
    }

    /// Users whose device lists changed in `(since, to]` and share a room with `user`, split
    /// into `changed` and `left` per the sync spec (left = no longer share any room).
    pub async fn device_list_changes_for(
        &self,
        user: &UserId,
        since: i64,
        to: i64,
    ) -> Result<(Vec<OwnedUserId>, Vec<OwnedUserId>)> {
        let mut changed = self
            .store
            .device_list_changes_since(user, since, to)
            .await?;
        if changed.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let my_rooms = self.store.rooms_for_user(user, "join").await?;
        let sharing = self.sharing_a_room_with(user, &my_rooms, &changed).await?;
        changed.retain(|u| u == user || sharing.contains(u));
        Ok((changed, Vec::new()))
    }

    /// Which of `others` are in one of `my_rooms`, those that `user` is joined to. For a few the
    /// database is asked for their rooms, for many once for everybody in the rooms of `user`:
    /// never once for each of them.
    pub(crate) async fn sharing_a_room_with(
        &self,
        user: &UserId,
        my_rooms: &[OwnedRoomId],
        others: &[OwnedUserId],
    ) -> Result<HashSet<OwnedUserId>> {
        const FEW: usize = 100;
        if others.is_empty() || my_rooms.is_empty() {
            return Ok(HashSet::new());
        }
        if others.len() > FEW {
            let sharing = self.store.users_sharing_rooms_with(user).await?;
            return Ok(sharing.into_iter().collect());
        }
        let my_rooms: HashSet<&OwnedRoomId> = my_rooms.iter().collect();
        let theirs = self.store.joined_memberships_of(others).await?;
        Ok(theirs
            .into_iter()
            .filter(|m| my_rooms.contains(&m.room_id))
            .map(|m| m.user_id)
            .collect())
    }

    /// The devices of local `user` that messages keyed by device go to: every device for
    /// `*`, otherwise the device named, if it exists. A message for a device that does not
    /// exist would never be fetched, and so never deleted (tracker #138).
    async fn to_device_targets<'a>(
        &self,
        user: &UserId,
        per_device: &'a BTreeMap<String, Value>,
    ) -> Result<Vec<(OwnedDeviceId, &'a Value)>> {
        let devices: Vec<OwnedDeviceId> = self
            .store
            .list_devices(user)
            .await?
            .into_iter()
            .map(|d| d.device_id)
            .collect();
        let mut targets = Vec::new();
        for (key, content) in per_device {
            if key == "*" {
                targets.extend(devices.iter().map(|d| (d.clone(), content)));
            } else if let Some(d) = devices.iter().find(|d| d.as_str() == key) {
                targets.push((d.clone(), content));
            } else {
                tracing::debug!(%user, device = %key, "to-device message for a device that does not exist: not kept");
            }
        }
        Ok(targets)
    }

    /// `/sendToDevice`.
    pub async fn send_to_device(
        &self,
        sender: &UserId,
        device_id: Option<&DeviceId>,
        txn_key: &str,
        event_type: &str,
        messages: &BTreeMap<OwnedUserId, BTreeMap<String, Value>>,
    ) -> Result<()> {
        // Also when it stays on this server: whether a message is right does not depend on where
        // its devices are.
        for content in messages.values().flat_map(BTreeMap::values) {
            canonical::check(content, canonical::MAX_LEVELS)?;
        }
        let mut rows = Vec::new();
        let mut recipients = Vec::new();
        // Remote recipients get one m.direct_to_device EDU per server.
        let mut by_server: BTreeMap<OwnedServerName, serde_json::Map<String, Value>> =
            BTreeMap::new();
        // A suppressed send still consumes the transaction ID as an empty batch.
        if !self.store.is_shadow_banned(sender).await? {
            for (user, per_device) in messages {
                if !self.is_local(user) {
                    if !self.config.allows_federation_with(user.server_name()) {
                        continue;
                    }
                    let entry = by_server.entry(user.server_name().to_owned()).or_default();
                    let devices: serde_json::Map<String, Value> = per_device
                        .iter()
                        .map(|(d, c)| (d.clone(), c.clone()))
                        .collect();
                    entry.insert(user.to_string(), Value::Object(devices));
                    continue;
                }
                for (d, content) in self.to_device_targets(user, per_device).await? {
                    rows.push((user.clone(), d, content.clone()));
                }
                recipients.push(Notification::User {
                    user_id: user.clone(),
                });
            }
        }
        let destinations: Vec<_> = by_server.keys().cloned().collect();
        let outgoing = by_server
            .into_iter()
            .map(|(server, msgs)| {
                let edu = json!({
                    "edu_type": "m.direct_to_device",
                    "content": {
                        "sender": sender, "type": event_type,
                        "message_id": asaroton_auth::token::generate_session_id(),
                        "messages": msgs,
                    },
                });
                (server, edu)
            })
            .collect();
        let Some(newest) = self
            .store
            .add_client_to_device_messages(sender, device_id, txn_key, event_type, rows, outgoing)
            .await?
        else {
            return Ok(());
        };
        // Both readers and federation workers must see the committed batch.
        if newest > 0 {
            self.wake_when_reportable(asaroton_store::SyncStream::ToDevice, newest, recipients);
        }
        if !destinations.is_empty() {
            let hooks = self.federation();
            for server in destinations {
                hooks.wake_sender(&server, true);
            }
        }
        Ok(())
    }

    /// Takes in a to-device message that another server sent (`m.direct_to_device`) for
    /// users of this server: `messages` by recipient, then by device ID or `*` for all of
    /// the recipient's devices. A message ID that `origin` used before is not taken in again
    /// (the server-server API has it "used for idempotence"): a server sends a transaction
    /// again until it is answered with 200, also when the first attempt took the message in
    /// (tracker issue 114). Returns whether the message was new.
    pub async fn receive_remote_to_device(
        &self,
        origin: &ServerName,
        message_id: &str,
        sender: &UserId,
        event_type: &str,
        messages: &BTreeMap<OwnedUserId, BTreeMap<String, Value>>,
    ) -> Result<bool> {
        let mut rows = Vec::new();
        let mut recipients = Vec::new();
        for (user, per_device) in messages {
            if !self.is_local(user) || per_device.is_empty() {
                continue;
            }
            for (d, content) in self.to_device_targets(user, per_device).await? {
                rows.push((user.clone(), d, content.clone()));
            }
            recipients.push(user.clone());
        }
        if recipients.is_empty() {
            return Ok(true);
        }
        // Claim the ID even if no devices matched. A later login must not
        // receive the old message when the sending server retries it.
        let Some(newest) = self
            .store
            .add_remote_to_device_messages(origin, message_id, sender, event_type, rows)
            .await?
        else {
            return Ok(false);
        };
        if newest > 0 {
            self.wake_when_reportable(
                asaroton_store::SyncStream::ToDevice,
                newest,
                recipients
                    .into_iter()
                    .map(|user_id| Notification::User { user_id })
                    .collect(),
            );
        }
        Ok(true)
    }
}

impl Services {
    /// Send `m.device_list_update` for every device of `user` to `servers` (used when a
    /// membership change makes them share a room for the first time).
    pub async fn send_device_lists_to(
        &self,
        user: &UserId,
        servers: Vec<OwnedServerName>,
    ) -> Result<()> {
        if servers.is_empty() || !self.is_local(user) {
            return Ok(());
        }
        // Without any change so far (no keys yet, or a user who was imported) the next update
        // would have nothing to name as the one before it, although these are.
        let devices = self.store.list_devices(user).await?;
        if self
            .store
            .previous_device_change(user, i64::MAX)
            .await?
            .is_none()
        {
            for device in &devices {
                self.store
                    .add_device_list_change(user, Some(&device.device_id))
                    .await?;
            }
        }
        // A stream ID of its own for every device: they are to be distinct per user. No
        // `prev_id`: the servers are new to this user, and should fetch the whole list.
        let stream_ids: std::collections::HashMap<_, _> = self
            .store
            .device_stream_ids(user)
            .await?
            .into_iter()
            .collect();
        let keys: std::collections::HashMap<_, _> = self
            .store
            .all_device_keys(user)
            .await?
            .into_iter()
            .collect();
        for device in devices {
            let Some(&stream_id) = stream_ids.get(&device.device_id) else {
                continue;
            };
            let mut content = json!({
                "user_id": user, "device_id": device.device_id, "stream_id": stream_id, "prev_id": [],
            });
            if let Some(k) = keys.get(&device.device_id) {
                content["keys"] = self
                    .device_keys_with_signatures(user, &device.device_id, k.clone())
                    .await?;
            }
            if let Some(n) = self.device_name_for_servers(device) {
                content["device_display_name"] = json!(n);
            }
            self.send_edu_to(
                servers.clone(),
                json!({ "edu_type": "m.device_list_update", "content": content }),
            );
        }
        Ok(())
    }

    /// The name of a device as other servers are told it: not at all, unless the server is set
    /// to (`federation.share_device_names`).
    pub fn device_name_for_servers(&self, device: asaroton_store::Device) -> Option<String> {
        device
            .display_name
            .filter(|_| self.config.share_device_names)
    }

    /// A device's keys as others are to see them: with the signatures its owner made on it
    /// (cross-signing). Those come in through `/keys/signatures/upload` and are kept apart
    /// from what the device uploaded itself, so everything that hands device keys to a client
    /// or another server goes through here.
    pub async fn device_keys_with_signatures(
        &self,
        user: &UserId,
        device_id: &DeviceId,
        mut keys: Value,
    ) -> Result<Value> {
        for (signer, key_id, sig) in self.store.key_signatures(user, device_id.as_str()).await? {
            if signer == *user && !is_own_signature(device_id.as_str(), &key_id) {
                keys["signatures"][signer.as_str()][key_id] = json!(sig);
            }
        }
        Ok(keys)
    }

    /// A user's master key with the signatures they made on it (with their devices), and
    /// those of `viewer`: another user's signature on a master key is for its signer only.
    pub async fn master_key_with_signatures(
        &self,
        user: &UserId,
        viewer: Option<&UserId>,
    ) -> Result<Option<Value>> {
        let Some(mut key) = self.store.get_cross_signing_key(user, "master").await? else {
            return Ok(None);
        };
        self.add_master_key_signatures(user, viewer, &mut key)
            .await?;
        Ok(Some(key))
    }

    /// Adds the signatures to the master key of a user, of this server or of another one, that
    /// are kept here and that `viewer` may see.
    pub async fn add_master_key_signatures(
        &self,
        user: &UserId,
        viewer: Option<&UserId>,
        key: &mut Value,
    ) -> Result<()> {
        for (signer, key_id, sig) in self.store.key_signatures(user, "master").await? {
            if signer == *user || viewer == Some(signer.as_ref()) {
                key["signatures"][signer.as_str()][key_id] = json!(sig);
            }
        }
        Ok(())
    }

    /// Sends every device of a local user that carries its owner's signature to the servers
    /// that share a room with them, as a change of that device. Servers that cached these
    /// devices before their signatures were sent along (until build 8a6d4c34632d) fetch them
    /// again. Returns how many devices were sent.
    pub async fn reannounce_owner_signed_devices(&self) -> Result<usize> {
        let mut sent = 0;
        for (user, device) in self.store.owner_signed_devices().await? {
            if self.is_local(&user) {
                self.notify_device_list_change(&user, Some(&device)).await?;
                sent += 1;
            }
        }
        Ok(sent)
    }
}
