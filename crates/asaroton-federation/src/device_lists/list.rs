//! What a device list is, what an update does to it, and what of another server's word is taken.

use std::collections::BTreeMap;

use asaroton_core::canonical;
use asaroton_store::{MAX_DISPLAY_NAME_CHARS, UserKeys, UserKeysChange};
use ruma::{DeviceId, OwnedDeviceId, UserId};
use serde_json::{Value, json};

use crate::Result;

/// A list with more devices than this, or more bytes, is passed on and not kept, however it came
/// to be that large.
pub(super) const MOST_DEVICES: usize = 1000;
pub(super) const MOST_BYTES: usize = 1024 * 1024;

/// The key type of the row that says what a list is based on.
pub(super) const NOTE: &str = "device_list";
pub(super) const MASTER: &str = "master";
pub(super) const SELF_SIGNING: &str = "self_signing";

/// What a list is based on.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct Note {
    /// The last update that is part of the list as it was fetched. The answer about many users
    /// together does not say, and then the next update means fetching the list again.
    pub(super) stream_id: Option<i64>,
    /// The update that was applied to it last.
    pub(super) applied: Option<i64>,
    /// The position in the stream of events when the list was asked for.
    pub(super) shared_since: i64,
    /// How large the list is, so that an update does not have to read all of it to know. Older
    /// builds did not write this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) size: Option<Size>,
}

/// How much a list holds: its devices, and the bytes of their IDs and keys.
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct Size {
    pub(super) devices: usize,
    pub(super) bytes: usize,
}

impl Size {
    fn add(&mut self, device: &DeviceId, keys: &Value) {
        self.devices += 1;
        self.bytes += bytes_of(device, keys);
    }

    fn remove(&mut self, device: &DeviceId, keys: &Value) {
        self.devices = self.devices.saturating_sub(1);
        self.bytes = self.bytes.saturating_sub(bytes_of(device, keys));
    }

    pub(super) fn is_small(self) -> bool {
        self.devices <= MOST_DEVICES && self.bytes <= MOST_BYTES
    }
}

fn bytes_of(device: &DeviceId, keys: &Value) -> usize {
    device.as_str().len() + keys.to_string().len()
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct List {
    pub(super) devices: BTreeMap<OwnedDeviceId, Value>,
    pub(super) master: Option<Value>,
    pub(super) self_signing: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Update {
    Device {
        device: OwnedDeviceId,
        id: i64,
        prev: Vec<i64>,
        content: Content,
    },
    SigningKeys {
        master: Option<Value>,
        self_signing: Option<Value>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Content {
    Keys(Value),
    Deleted,
    /// No keys. A device without them, or a server that only says "ask again".
    Nothing,
    /// Keys that cannot be used.
    Unusable,
}

/// What an update means for the list that is held.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Placed {
    /// It is in there.
    Known,
    /// It comes right after what is held.
    Next,
    /// Something is different now, and this update alone does not say what the list is.
    Changed,
    /// Something may be different.
    Unclear,
}

impl Note {
    pub(super) fn holds(&self, id: i64) -> bool {
        self.stream_id.is_some_and(|s| id <= s) || self.applied == Some(id)
    }

    pub(super) fn last(&self) -> Option<i64> {
        self.stream_id.max(self.applied)
    }
}

impl Update {
    /// Whether the update says by itself what changed.
    pub(super) fn says_what(&self) -> bool {
        matches!(
            self,
            Update::Device {
                content: Content::Keys(_) | Content::Deleted,
                ..
            }
        )
    }
}

pub(super) fn place(note: &Note, list: &List, update: &Update) -> Placed {
    match update {
        // These have no number. What they say is held, or the list has to be fetched: an old
        // one that was long on its way must not undo a newer one.
        Update::SigningKeys {
            master,
            self_signing,
        } => {
            if master.is_none() && self_signing.is_none() {
                Placed::Unclear
            } else if (master.is_none() || *master == list.master)
                && (self_signing.is_none() || *self_signing == list.self_signing)
            {
                Placed::Known
            } else {
                Placed::Changed
            }
        }
        Update::Device {
            device,
            id,
            prev,
            content,
        } => {
            let same = match content {
                Content::Keys(keys) => list.devices.get(device) == Some(keys),
                Content::Deleted => !list.devices.contains_key(device),
                Content::Nothing | Content::Unusable => false,
            };
            let newer = note.last().is_none_or(|last| *id > last);
            if newer && !prev.is_empty() && prev.iter().all(|p| note.holds(*p)) {
                return match content {
                    Content::Keys(_) | Content::Deleted => Placed::Next,
                    Content::Nothing if !list.devices.contains_key(device) => Placed::Next,
                    Content::Nothing | Content::Unusable => Placed::Unclear,
                };
            }
            if !newer && (same || (*content == Content::Nothing && !prev.is_empty())) {
                Placed::Known
            } else if newer && !same && update.says_what() {
                Placed::Changed
            } else {
                // Among these: an update from before the last one that says something else, as
                // when it was long on its way or when the server started counting again; and
                // the first of a sequence, without keys, which some servers send for any
                // change to have the list fetched.
                Placed::Unclear
            }
        }
    }
}

/// Take in an update that comes next. Of the devices, `list` needs to have only the one that the
/// update is about. Returns whether the list is different for it.
pub(super) fn apply(note: &mut Note, list: &mut List, update: &Update) -> bool {
    let Update::Device {
        device,
        id,
        content,
        ..
    } = update
    else {
        return false;
    };
    note.applied = Some(*id);
    let (before, now) = match content {
        Content::Keys(keys) => (
            list.devices.insert(device.clone(), keys.clone()),
            Some(keys),
        ),
        Content::Deleted => (list.devices.remove(device), None),
        Content::Nothing | Content::Unusable => return false,
    };
    if let Some(size) = &mut note.size {
        if let Some(before) = &before {
            size.remove(device, before);
        }
        if let Some(now) = now {
            size.add(device, now);
        }
    }
    before.as_ref() != now
}

/// Bring a list that was just fetched up to date with the updates that came around that time;
/// `true` with an update that came before the list was asked for. Returns false when it is not
/// clear that the list includes them all.
pub(super) fn settle(note: &mut Note, list: &mut List, open: &[(Update, bool)]) -> bool {
    for (update, before) in open {
        let included = match (update, note.stream_id) {
            // The number tells, if there is one, better than the time: the other server may
            // answer from a copy that lags behind.
            (Update::Device { id, .. }, Some(s)) if update.says_what() => *id <= s,
            _ => *before,
        };
        if included {
            continue;
        }
        match place(note, list, update) {
            Placed::Known => {}
            Placed::Next => {
                apply(note, list, update);
            }
            Placed::Changed | Placed::Unclear => return false,
        }
    }
    true
}

/// Whether two lists have the same keys. The names of the devices are left out: not every
/// answer has them.
pub(super) fn same_keys(a: &List, b: &List) -> bool {
    let bare = |v: &Value| {
        let mut v = v.clone();
        if let Some(v) = v.as_object_mut() {
            v.remove("unsigned");
        }
        v
    };
    a.master == b.master
        && a.self_signing == b.self_signing
        && a.devices.len() == b.devices.len()
        && a.devices
            .iter()
            .zip(&b.devices)
            .all(|((x, k), (y, l))| x == y && bare(k) == bare(l))
}

/// What to write so that the rows of a user become this list.
pub(super) fn difference(rows: &UserKeys, list: &List, note: &Note) -> Result<UserKeysChange> {
    let mut change = UserKeysChange::default();
    for (device, keys) in &list.devices {
        if rows.devices.get(device) != Some(keys) {
            change.devices.insert(device.clone(), Some(keys.clone()));
        }
    }
    for device in rows.devices.keys() {
        if !list.devices.contains_key(device) {
            change.devices.insert(device.clone(), None);
        }
    }
    for (key_type, key) in [(MASTER, &list.master), (SELF_SIGNING, &list.self_signing)] {
        if rows.of_user.get(key_type) != key.as_ref() {
            change.of_user.insert(key_type.to_owned(), key.clone());
        }
    }
    let note = serde_json::to_value(note)?;
    if rows.of_user.get(NOTE) != Some(&note) {
        change.of_user.insert(NOTE.to_owned(), Some(note));
    }
    Ok(change)
}

/// Whether anything a client can see is different.
pub(super) fn changes_keys(change: &UserKeysChange) -> bool {
    !change.devices.is_empty() || change.of_user.keys().any(|k| k != NOTE)
}

/// The list in these rows, if it is one that is followed.
pub(super) fn kept(rows: &UserKeys) -> Option<(Note, List)> {
    let note = serde_json::from_value(rows.of_user.get(NOTE)?.clone()).ok()?;
    Some((
        note,
        List {
            devices: rows.devices.clone(),
            master: rows.of_user.get(MASTER).cloned(),
            self_signing: rows.of_user.get(SELF_SIGNING).cloned(),
        },
    ))
}

/// Keys as another server gave them for `user`, and for `device` when they are a device's; or
/// `None` when they are not fit to keep or to pass on. Whether they are any good is for the
/// clients to judge, who check the signatures. What is refused here is a value that is not of
/// the right form, that is very large, or that names someone else than whose keys it is said to
/// be: another server speaks for its own users, and a device for itself. A value that has no
/// canonical form, such as one with a fraction in it, is refused as well: nobody can have signed
/// that, and a database can give the number back written in another way, and so longer.
pub(super) fn usable(
    user: &UserId,
    device: Option<&str>,
    name: Option<&str>,
    keys: &Value,
) -> Option<Value> {
    let mut keys = keys.as_object()?.clone();
    let names = |field: &str, wanted: &str| keys.get(field).is_none_or(|v| v == wanted);
    let strings = |v: &Value| {
        v.as_object()
            .is_some_and(|m| m.values().all(Value::is_string))
    };
    if !names("user_id", user.as_str())
        || device.is_some_and(|d| !names("device_id", d))
        || !keys.get("keys").is_none_or(strings)
        || !keys
            .get("signatures")
            .is_none_or(|s| s.as_object().is_some_and(|m| m.values().all(strings)))
        || !["algorithms", "usage"].iter().all(|f| {
            keys.get(*f)
                .is_none_or(|v| v.as_array().is_some_and(|a| a.iter().all(Value::is_string)))
        })
    {
        return None;
    }
    // Of the unsigned part only the name has a meaning.
    let unsigned = keys.remove("unsigned");
    let name = name.or_else(|| unsigned.as_ref()?.get("device_display_name")?.as_str());
    if let Some(name) = name.filter(|_| device.is_some()) {
        // Cut off as the names of devices here: it is no reason to do without the device.
        let name: String = (name.chars().filter(|c| *c != '\0'))
            .take(MAX_DISPLAY_NAME_CHARS)
            .collect();
        keys.insert("unsigned".into(), json!({ "device_display_name": name }));
    }
    let keys = Value::Object(keys);
    let text = canonical::to_string(&canonical::from_json_value(keys.clone()).ok()?);
    // PostgreSQL does not store a NUL character.
    (text.len() <= asaroton_service::e2ee::MAX_DEVICE_KEYS_BYTES && !text.contains("\\u0000"))
        .then_some(keys)
}

impl List {
    /// The answer to `GET /user/devices/{userId}`, with the last update that is part of it.
    pub(super) fn from_devices(user: &UserId, answer: &Value) -> Option<(Option<i64>, Self)> {
        if answer.get("user_id").is_some_and(|u| u != user.as_str()) {
            return None;
        }
        let mut list = Self::default();
        for device in answer.get("devices")?.as_array()? {
            // A device without keys is of no use to a client.
            let (Some(id), Some(keys)) = (
                device.get("device_id").and_then(Value::as_str),
                device.get("keys").filter(|k| !k.is_null()),
            ) else {
                continue;
            };
            let name = device.get("device_display_name").and_then(Value::as_str);
            list.add_device(user, id, name, keys);
        }
        list.master = signing_key(user, answer.get("master_key"));
        list.self_signing = signing_key(user, answer.get("self_signing_key"));
        Some((answer.get("stream_id").and_then(Value::as_i64), list))
    }

    pub(super) fn add_device(&mut self, user: &UserId, id: &str, name: Option<&str>, keys: &Value) {
        if let Some(keys) = usable(user, Some(id), name, keys).filter(|_| !id.contains('\0')) {
            self.devices.insert(id.into(), keys);
        } else {
            tracing::debug!(%user, device = id, "another server gave device keys that are not used");
        }
    }

    pub(super) fn size(&self) -> Size {
        let mut size = Size::default();
        for (device, keys) in &self.devices {
            size.add(device, keys);
        }
        size
    }
}

/// The same for keys that are still text. What is far too long is not read: a transaction has room
/// for much of that.
pub(super) fn usable_text(
    user: &UserId,
    device: Option<&str>,
    name: Option<&str>,
    json: &str,
) -> Option<Value> {
    // With all its characters escaped, a text takes six times as much.
    if json.len() > 8 * asaroton_service::e2ee::MAX_DEVICE_KEYS_BYTES {
        return None;
    }
    usable(user, device, name, &serde_json::from_str(json).ok()?)
}

pub(super) fn signing_key(user: &UserId, key: Option<&Value>) -> Option<Value> {
    usable(user, None, None, key.filter(|k| !k.is_null())?)
}

#[cfg(test)]
mod tests;
