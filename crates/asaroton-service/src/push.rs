//! Push rules and pushers. Rule evaluation and push gateway delivery come with notifications
//! in a later phase; this stores and serves what clients manage.

use std::sync::Arc;

use asaroton_store::Pusher;
use ruma::{
    OwnedEventId, UserId,
    push::{
        ConditionalPushRule, EventMatchConditionData, PushCondition, PushConditionRoomCtx, Ruleset,
        ScalarJsonValue,
    },
};
use serde_json::Value;

use crate::{Error, Notification, Result, Services, txn::TxnTurn};

// Limits on the push rules a user sets (tracker #145). Every rule is evaluated for every event
// in the user's rooms, in the push worker and for unread counts. A keyword (content) rule builds
// a regular expression each time: against a message of 64 KiB one of 256 bytes costs 3-9 ms,
// a hundred of them 220 ms, and one of some ten thousand bytes makes the regex builder give up
// with a panic. Other patterns (`event_match`) cost a fraction of a millisecond each.

/// The longest pattern of a rule, in bytes.
pub const MAX_PUSH_PATTERN_BYTES: usize = 256;
/// Keyword (content) rules a user may have, besides the server's.
pub const MAX_KEYWORD_RULES: usize = 50;
/// Rules of all kinds a user may have, besides the server's.
pub const MAX_USER_PUSH_RULES: usize = 1000;
/// Conditions of one rule.
pub const MAX_PUSH_RULE_CONDITIONS: usize = 20;
/// One rule, as JSON.
pub const MAX_PUSH_RULE_BYTES: usize = 4096;
/// A user's whole ruleset, as JSON.
pub const MAX_PUSH_RULESET_BYTES: usize = 512 * 1024;

/// Pushers a user may have: one for each app on each device. Every one is read for every event
/// that may notify the user, and gets a request of its own.
pub const MAX_PUSHERS: usize = 50;
/// An app ID, in characters, and a pushkey, in bytes (the specification).
pub const MAX_APP_ID_CHARS: usize = 64;
pub const MAX_PUSHKEY_BYTES: usize = 512;
/// What a pusher takes, its data as JSON. The push services deliver 4 KiB.
pub const MAX_PUSHER_BYTES: usize = 8 * 1024;
/// Where a push gateway takes notifications (the specification).
const GATEWAY_PATH: &str = "/_matrix/push/v1/notify";

fn pusher_bytes(p: &Pusher) -> usize {
    let texts = [
        &p.app_id,
        &p.pushkey,
        &p.app_display_name,
        &p.device_display_name,
        &p.lang,
    ];
    let texts: usize = texts.iter().map(|text| text.len()).sum();
    texts + p.profile_tag.as_ref().map_or(0, String::len) + p.data.to_string().len()
}

/// Why a pusher may not be stored, if so. `theirs` are those that the user has: one of before
/// these limits can be set again as it is, as apps do at every start.
fn pusher_refusal(new: &Pusher, theirs: &[Pusher]) -> Option<String> {
    if new.kind != "http" {
        return Some("this server only has pushers of the kind http".to_owned());
    }
    let known = (theirs.iter()).find(|p| (&p.app_id, &p.pushkey) == (&new.app_id, &new.pushkey));
    if known.is_none() {
        if new.app_id.chars().count() > MAX_APP_ID_CHARS {
            return Some(format!(
                "app_id may have at most {MAX_APP_ID_CHARS} characters"
            ));
        }
        if new.pushkey.len() > MAX_PUSHKEY_BYTES {
            return Some(format!(
                "pushkey may take at most {MAX_PUSHKEY_BYTES} bytes"
            ));
        }
        if theirs.iter().filter(|p| p.kind == "http").count() >= MAX_PUSHERS {
            return Some(format!(
                "an account may have at most {MAX_PUSHERS} pushers; remove one first"
            ));
        }
    }
    let size = pusher_bytes(new);
    if size > MAX_PUSHER_BYTES && known.is_none_or(|known| size > pusher_bytes(known)) {
        return Some(format!(
            "a pusher may take at most {MAX_PUSHER_BYTES} bytes ({size})"
        ));
    }
    let url = new.data.get("url");
    if known.is_some_and(|known| known.data.get("url") == url) {
        return None;
    }
    // Also http: a gateway on the server's own network may have no certificate. Where requests
    // may go is looked at when they are made. The path can have more before it.
    let is_gateway = (url.and_then(Value::as_str))
        .and_then(|url| reqwest::Url::parse(url).ok())
        .is_some_and(|url| {
            matches!(url.scheme(), "http" | "https") && url.path().ends_with(GATEWAY_PATH)
        });
    (!is_gateway).then(|| format!("data.url must be an https URL that ends in {GATEWAY_PATH}"))
}

/// Why a rule a user sends (a new one, or new actions for one) may not be stored, if so:
/// `json` is the rule as sent.
#[must_use]
pub fn push_rule_refusal(json: &Value) -> Option<String> {
    let size = serde_json::to_vec(json).map_or(usize::MAX, |v| v.len());
    if size > MAX_PUSH_RULE_BYTES {
        return Some(format!(
            "a push rule may take at most {MAX_PUSH_RULE_BYTES} bytes ({size})"
        ));
    }
    let conditions = json
        .get("conditions")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    if conditions.len() > MAX_PUSH_RULE_CONDITIONS {
        return Some(format!(
            "a push rule may have at most {MAX_PUSH_RULE_CONDITIONS} conditions"
        ));
    }
    let patterns = std::iter::once(json)
        .chain(conditions)
        .filter_map(|v| v.get("pattern").and_then(Value::as_str));
    for pattern in patterns {
        if pattern.len() > MAX_PUSH_PATTERN_BYTES {
            return Some(format!(
                "a push rule's pattern may take at most {MAX_PUSH_PATTERN_BYTES} bytes"
            ));
        }
    }
    None
}

/// Why a user's ruleset may not be stored, if so: too many rules, or too large.
#[must_use]
pub fn push_ruleset_refusal(rules: &Ruleset) -> Option<String> {
    let Ok(json) = serde_json::to_value(rules) else {
        return Some("the rules cannot be read".to_owned());
    };
    let own = |kind: &str| {
        json.get(kind).and_then(Value::as_array).map_or(0, |rules| {
            rules
                .iter()
                .filter(|r| r.get("default").and_then(Value::as_bool) != Some(true))
                .count()
        })
    };
    let keywords = own("content");
    if keywords > MAX_KEYWORD_RULES {
        return Some(format!(
            "at most {MAX_KEYWORD_RULES} keyword push rules are kept"
        ));
    }
    let all: usize = json
        .as_object()
        .map_or(0, |kinds| kinds.keys().map(|k| own(k)).sum());
    if all > MAX_USER_PUSH_RULES {
        return Some(format!("at most {MAX_USER_PUSH_RULES} push rules are kept"));
    }
    let size = serde_json::to_vec(&json).map_or(usize::MAX, |v| v.len());
    if size > MAX_PUSH_RULESET_BYTES {
        return Some(format!(
            "push rules may take at most {MAX_PUSH_RULESET_BYTES} bytes in all"
        ));
    }
    None
}

/// The server default ruleset. The poll rules (MSC3930) match the event type with
/// `event_match`, as the MSC and Synapse do, rather than ruma's `event_property_is`.
pub fn default_ruleset(user_id: &UserId) -> Ruleset {
    let mut rules = Ruleset::server_default(user_id);
    // The thread-subscription rules (MSC4306) would silence every thread the user has not
    // subscribed to, which clients without subscription support cannot act on; they stay out
    // until the MSC is stable.
    rules.postcontent.clear();
    let poll = |rule_id: &str| rule_id.contains(".rule.poll_");
    for rule in rules
        .override_
        .iter()
        .chain(rules.underride.iter())
        .filter(|r| poll(&r.rule_id))
        .cloned()
        .collect::<Vec<_>>()
    {
        let mut fixed = rule.clone();
        for cond in &mut fixed.conditions {
            if let PushCondition::EventPropertyIs(data) = cond
                && let ScalarJsonValue::String(value) = &data.value
            {
                *cond = PushCondition::EventMatch(EventMatchConditionData::new(
                    data.key.clone(),
                    value.clone(),
                ));
            }
        }
        if rules.override_.contains(&rule) {
            rules.override_.replace(fixed);
        } else {
            rules.underride.replace(fixed);
        }
    }
    // Call invitations (MSC4075) ring: one that mentions the user, before the user-mention
    // rule, and one that mentions the room from a sender who may notify the room, before the
    // room-mention rule.
    for (rule, before) in rtc_invite_rules(user_id) {
        let at = rules
            .override_
            .iter()
            .position(|r| r.rule_id == before)
            .unwrap_or(rules.override_.len());
        rules.override_.shift_insert(at, rule);
    }
    rules
}

/// The unstable event type of a call invitation (MSC4075's `m.rtc.invite`): the name
/// of the proposal's first revision, which clients send.
const RTC_INVITE_TYPE: &str = "org.matrix.msc4075.rtc.notification";

/// MSC4075's two default rules, under their unstable IDs, with the rule each goes before.
fn rtc_invite_rules(user_id: &UserId) -> [(ConditionalPushRule, &'static str); 2] {
    let ring = serde_json::json!(["notify", { "set_tweak": "sound", "value": "ring" }]);
    let rule = |value: Value| {
        serde_json::from_value::<ConditionalPushRule>(value)
            .unwrap_or_else(|e| unreachable!("a fixed push rule parses: {e}"))
    };
    [
        (
            rule(serde_json::json!({
                "rule_id": ".org.matrix.msc4075.rule.rtc.invite_for_me",
                "default": true,
                "enabled": true,
                "conditions": [
                    { "kind": "event_property_is", "key": "type", "value": RTC_INVITE_TYPE },
                    {
                        "kind": "event_property_contains",
                        "key": "content.m\\.mentions.user_ids",
                        "value": user_id.as_str(),
                    },
                ],
                "actions": ring,
            })),
            ".m.rule.is_user_mention",
        ),
        (
            rule(serde_json::json!({
                "rule_id": ".org.matrix.msc4075.rule.rtc.invite_for_room",
                "default": true,
                "enabled": true,
                "conditions": [
                    { "kind": "event_property_is", "key": "type", "value": RTC_INVITE_TYPE },
                    { "kind": "event_property_is", "key": "content.m\\.mentions.room", "value": true },
                    { "kind": "sender_notification_permission", "key": "room" },
                ],
                "actions": ring,
            })),
            ".m.rule.is_room_mention",
        ),
    ]
}

/// A stored ruleset with the server-default rules it lacks. A user's ruleset is stored whole
/// once the user changes it, and server-default rules cannot be deleted, so a missing one is
/// a default that came after (MSC4075's call invitations, say). It goes in its default place:
/// before the next default rule of its kind that the ruleset has, or last. The user's own
/// settings of the rules it has stay as they are.
fn with_new_defaults(mut stored: Ruleset, defaults: &Ruleset) -> Ruleset {
    macro_rules! add {
        ($kind:ident) => {
            for (i, rule) in defaults.$kind.iter().enumerate() {
                if stored.$kind.iter().any(|r| r.rule_id == rule.rule_id) {
                    continue;
                }
                let at = defaults
                    .$kind
                    .iter()
                    .skip(i + 1)
                    .find_map(|next| stored.$kind.iter().position(|r| r.rule_id == next.rule_id))
                    .unwrap_or(stored.$kind.len());
                stored.$kind.shift_insert(at, rule.clone());
            }
        };
    }
    add!(override_);
    add!(underride);
    stored
}

/// The inputs to a user's push rules that can change without any room event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct UnreadRules {
    pub stream_id: i64,
    pub subscriptions: i64,
}

fn enabled_conditions(rules: &Ruleset) -> impl Iterator<Item = &PushCondition> {
    rules
        .override_
        .iter()
        .chain(&rules.postcontent)
        .chain(&rules.underride)
        .filter(|rule| rule.enabled)
        .flat_map(|rule| &rule.conditions)
}

fn uses_thread_subscriptions(rules: &Ruleset) -> bool {
    enabled_conditions(rules).any(|c| matches!(c, PushCondition::ThreadSubscription(_)))
}

/// Room state used to evaluate earlier unread events. Remember the power
/// event ID so we don't keep a copy of the users map for every reader.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnreadRoomState {
    member_count: ruma::UInt,
    power_levels: Option<OwnedEventId>,
    display_name_hash: Option<Arc<[u8; 32]>>,
}

impl UnreadRoomState {
    pub(crate) fn new(
        rules: &Ruleset,
        ctx: &PushConditionRoomCtx,
        power_levels: Option<OwnedEventId>,
    ) -> Self {
        use sha2::{Digest, Sha256};

        // Legacy rules can match the reader's current name in older replies.
        // Track the effective name, including the localpart fallback, without
        // retaining arbitrary profile strings or reacting to avatar changes.
        #[allow(deprecated)]
        let uses_name =
            enabled_conditions(rules).any(|c| matches!(c, PushCondition::ContainsDisplayName));
        Self {
            member_count: ctx.member_count,
            power_levels,
            display_name_hash: uses_name
                .then(|| Arc::new(Sha256::digest(ctx.user_display_name.as_bytes()).into())),
        }
    }

    pub(crate) fn requires_rescan(&self, current: &Self, rules: &Ruleset) -> bool {
        use std::ops::RangeBounds;

        if self == current {
            return false;
        }
        self.display_name_hash != current.display_name_hash
            || enabled_conditions(rules).any(|condition| match condition {
                PushCondition::RoomMemberCount(count) => {
                    count.is.contains(&self.member_count)
                        != count.is.contains(&current.member_count)
                }
                PushCondition::SenderNotificationPermission(_) => {
                    self.power_levels != current.power_levels
                }
                _ => false,
            })
    }
}

impl Services {
    /// Share a version across all rooms in a sync or badge calculation. The default
    /// rules never consult subscriptions. For custom rules include unsubscriptions
    /// too, and stop at the settled position so a later write cannot mask a gap.
    pub(crate) async fn unread_rules(&self, user: &UserId, upto: i64) -> Result<UnreadRules> {
        let rules = self.cached_push_rules(user).await?;
        let subscriptions = if uses_thread_subscriptions(&rules.0) {
            self.store
                .thread_subscription_changes(user, None, upto.checked_add(1), 1, false)
                .await?
                .first()
                .map_or(0, |row| row.stream_id)
        } else {
            0
        };
        Ok(UnreadRules {
            stream_id: rules.1,
            subscriptions,
        })
    }

    /// The user's push ruleset, creating the server defaults on first access.
    pub async fn push_rules(&self, user_id: &UserId) -> Result<Ruleset> {
        Ok(self.cached_push_rules(user_id).await?.0.clone())
    }

    /// The ruleset and the stream id of its last change (0 for untouched defaults).
    async fn cached_push_rules(&self, user_id: &UserId) -> Result<Arc<(Ruleset, i64)>> {
        if let Some(c) = self.push_rules_cache.get(user_id) {
            return Ok(Arc::clone(&c));
        }
        let entry = Arc::new(self.stored_push_rules(user_id).await?);
        Ok(self.remember_push_rules(user_id, entry))
    }

    /// The ruleset as stored, with the stream id of its last change.
    async fn stored_push_rules(&self, user_id: &UserId) -> Result<(Ruleset, i64)> {
        let defaults = default_ruleset(user_id);
        Ok(match self.store.get_push_rules(user_id).await? {
            Some((json, stream)) => match serde_json::from_value(json) {
                Ok(rules) => (with_new_defaults(rules, &defaults), stream),
                Err(error) => {
                    // Without rules the user could not sync at all.
                    tracing::error!(%user_id, %error, "stored push rules cannot be read; the default ones hold");
                    (defaults, stream)
                }
            },
            None => (defaults, 0),
        })
    }

    /// Puts a ruleset in the cache unless the cache has a later one, and returns what the
    /// cache has. A request that read the store just before a change must not put back what
    /// the change replaced: later changes would start from it and undo this one.
    pub(crate) fn remember_push_rules(
        &self,
        user_id: &UserId,
        entry: Arc<(Ruleset, i64)>,
    ) -> Arc<(Ruleset, i64)> {
        if self.push_rules_cache.len() > 50_000 {
            self.push_rules_cache.clear();
        }
        let mut cached = self
            .push_rules_cache
            .entry(user_id.to_owned())
            .or_insert_with(|| Arc::clone(&entry));
        if cached.1 < entry.1 {
            *cached = entry;
        }
        Arc::clone(&cached)
    }

    /// The user's ruleset for a change, with the user's turn: changes of one user's push rules
    /// are made one at a time, each on what the one before it saved, as each saves the whole
    /// ruleset. Hold the turn until the changed ruleset is saved.
    pub async fn push_rules_to_change(&self, user_id: &UserId) -> Result<(TxnTurn, Ruleset)> {
        let turn = self.push_rules_turn(user_id).await;
        let (rules, _) = self.stored_push_rules(user_id).await?;
        Ok((turn, rules))
    }

    /// The ruleset as the `m.push_rules` account data content.
    pub async fn push_rules_account_data(&self, user_id: &UserId) -> Result<Value> {
        let rules = self.push_rules(user_id).await?;
        Ok(serde_json::json!({ "global": rules }))
    }

    /// Stream id of the last push-rules change (0 if the defaults were never modified).
    pub async fn push_rules_stream_id(&self, user_id: &UserId) -> Result<i64> {
        Ok(self.cached_push_rules(user_id).await?.1)
    }

    /// Persist a ruleset from [`Services::push_rules_to_change`] and wake the user's syncs.
    pub async fn save_push_rules(&self, user_id: &UserId, rules: &Ruleset) -> Result<()> {
        let json = serde_json::to_value(rules)?;
        let at = self.store.set_push_rules(user_id, &json).await?;
        self.remember_push_rules(user_id, Arc::new((rules.clone(), at)));
        self.unread_may_be_lower(user_id);
        self.wake_when_reportable(
            asaroton_store::SyncStream::AccountData,
            at,
            vec![Notification::User {
                user_id: user_id.to_owned(),
            }],
        );
        Ok(())
    }

    pub async fn pushers(&self, user_id: &UserId) -> Result<Vec<Pusher>> {
        Ok(self.store.pushers(user_id).await?)
    }

    pub async fn set_pusher(&self, pusher: Pusher) -> Result<()> {
        // Nobody else counts them meanwhile.
        let _turn = self.pushers_turn(&pusher.user_id).await;
        let theirs = self.store.pushers(&pusher.user_id).await?;
        if let Some(why) = pusher_refusal(&pusher, &theirs) {
            return Err(Error::invalid_param(why));
        }
        Ok(self.store.set_pusher(pusher).await?)
    }

    pub async fn delete_pusher(&self, user_id: &UserId, app_id: &str, pushkey: &str) -> Result<()> {
        Ok(self.store.delete_pusher(user_id, app_id, pushkey).await?)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use ruma::user_id;

    use super::*;

    fn ids(rules: &Ruleset) -> Vec<&str> {
        rules.override_.iter().map(|r| r.rule_id.as_str()).collect()
    }

    fn after(rules: &Ruleset, first: &str, second: &str) -> bool {
        let ids = ids(rules);
        let at = |id: &str| ids.iter().position(|r| *r == id).unwrap();
        at(first) + 1 == at(second)
    }

    #[test]
    fn a_users_pushers_are_limited_in_number_and_size() {
        let gateway = "https://push.example.org/_matrix/push/v1/notify";
        let pusher = |app_id: &str, pushkey: &str, data: Value| Pusher {
            enabled: true,
            device_id: None,
            user_id: user_id!("@kiln:example.org").to_owned(),
            app_id: app_id.to_owned(),
            pushkey: pushkey.to_owned(),
            kind: "http".to_owned(),
            app_display_name: "App".to_owned(),
            device_display_name: "Device".to_owned(),
            profile_tag: None,
            lang: "en".to_owned(),
            data,
            access_token: None,
        };
        let at = |url: &str| pusher("app", "key", serde_json::json!({ "url": url }));
        let refused = |new: &Pusher, theirs: &[Pusher]| pusher_refusal(new, theirs).is_some();
        for url in [
            gateway,
            "http://127.0.0.1:9/_matrix/push/v1/notify",
            "https://up.example.org:8443/more/_matrix/push/v1/notify?token=a",
        ] {
            assert!(!refused(&at(url), &[]), "{url}");
        }
        for url in [
            "",
            "push.example.org/_matrix/push/v1/notify",
            "ftp://push.example.org/_matrix/push/v1/notify",
            "https://push.example.org/",
            "https://push.example.org/notify?at=/_matrix/push/v1/notify",
        ] {
            assert!(refused(&at(url), &[]), "{url}");
            // One of before these limits is set again by its app at every start.
            assert!(!refused(&at(url), &[at(url)]), "{url}");
            assert!(refused(&at(url), &[at(gateway)]), "{url}");
        }
        assert!(refused(&pusher("app", "key", serde_json::json!({})), &[]));

        let mut mail = at(gateway);
        mail.kind = "email".to_owned();
        assert!(refused(&mail, &[]) && refused(&mail, std::slice::from_ref(&mail)));

        let data = serde_json::json!({ "url": gateway });
        let sized = |app: usize, key: usize| {
            let (app, key) = ("\u{e9}".repeat(app), "k".repeat(key));
            pusher(&app, &key, data.clone())
        };
        assert!(!refused(&sized(MAX_APP_ID_CHARS, MAX_PUSHKEY_BYTES), &[]));
        for long in [
            sized(MAX_APP_ID_CHARS + 1, 1),
            sized(1, MAX_PUSHKEY_BYTES + 1),
        ] {
            assert!(refused(&long, &[]));
            assert!(!refused(&long, std::slice::from_ref(&long)));
        }

        let filled = |bytes: usize| {
            let more = "x".repeat(bytes);
            pusher(
                "app",
                "key",
                serde_json::json!({ "url": gateway, "more": more }),
            )
        };
        assert!(!refused(&filled(MAX_PUSHER_BYTES - 200), &[]));
        let large = filled(MAX_PUSHER_BYTES);
        assert!(refused(&large, &[]));
        assert!(!refused(&large, std::slice::from_ref(&large)));
        assert!(refused(&filled(MAX_PUSHER_BYTES + 1), &[large]));

        let mut theirs: Vec<_> = (0..MAX_PUSHERS)
            .map(|n| pusher("app", &format!("key{n}"), data.clone()))
            .collect();
        let one_more = pusher("app", "another", data.clone());
        assert!(refused(&one_more, &theirs));
        assert!(!refused(&theirs[3], &theirs), "it has a place already");
        theirs.pop();
        assert!(!refused(&one_more, &theirs));
    }

    #[test]
    fn only_enabled_subscription_conditions_need_the_subscription_stream() {
        let mut rules = default_ruleset(user_id!("@kiln:example.org"));
        assert!(!uses_thread_subscriptions(&rules));
        let mut rule: ConditionalPushRule = serde_json::from_value(serde_json::json!({
            "rule_id": "mute-unsubscribed", "default": false, "enabled": false,
            "conditions": [{"kind": "io.element.msc4306.thread_subscription", "subscribed": false}],
            "actions": [],
        }))
        .unwrap();
        rules.override_.insert(rule.clone());
        assert!(!uses_thread_subscriptions(&rules));
        rule.enabled = true;
        rules.override_.replace(rule);
        assert!(uses_thread_subscriptions(&rules));
    }

    #[test]
    fn only_crossing_an_enabled_member_count_condition_requires_a_rescan() {
        let mut rules = default_ruleset(user_id!("@kiln:example.org"));
        let state = |n: u32| UnreadRoomState {
            member_count: n.into(),
            power_levels: None,
            display_name_hash: None,
        };
        let changed = |rules: &Ruleset, a, b| state(a).requires_rescan(&state(b), rules);
        assert!(changed(&rules, 2, 3));
        assert!(!changed(&rules, 3, 4));
        let mut rule: ConditionalPushRule = serde_json::from_value(serde_json::json!({
            "rule_id": "mute-small-rooms", "default": false, "enabled": false,
            "conditions": [{"kind": "room_member_count", "is": "<=3"}],
            "actions": [],
        }))
        .unwrap();
        rules.override_.insert(rule.clone());
        assert!(!changed(&rules, 3, 4));
        rule.enabled = true;
        rules.override_.replace(rule);
        assert!(changed(&rules, 3, 4));
        assert!(changed(&rules, 4, 3));
        assert!(!changed(&rules, 4, 5));
        assert!(!changed(&rules, 3, 3));
    }

    #[test]
    fn power_changes_only_require_a_rescan_for_enabled_permission_conditions() {
        let state = |power_levels| UnreadRoomState {
            member_count: 5u32.into(),
            power_levels,
            display_name_hash: None,
        };
        let before = state(Some(ruma::owned_event_id!("$before")));
        let after = state(Some(ruma::owned_event_id!("$after")));
        let defaults = default_ruleset(user_id!("@kiln:example.org"));
        assert!(!before.requires_rescan(&before, &defaults));
        assert!(before.requires_rescan(&after, &defaults));
        assert!(state(None).requires_rescan(&after, &defaults));
        assert!(before.requires_rescan(&state(None), &defaults));

        let mut rules = Ruleset::new();
        let mut rule: ConditionalPushRule = serde_json::from_value(serde_json::json!({
            "rule_id": "allow-room", "default": false, "enabled": false,
            "conditions": [{"kind": "sender_notification_permission", "key": "room"}],
            "actions": ["notify"],
        }))
        .unwrap();
        rules.underride.insert(rule.clone());
        assert!(!before.requires_rescan(&after, &rules));
        rule.enabled = true;
        rules.underride.replace(rule);
        assert!(before.requires_rescan(&after, &rules));
    }

    #[test]
    fn only_enabled_display_name_conditions_depend_on_profile_names() {
        let state = |rules: &Ruleset, name: &str| {
            let ctx = PushConditionRoomCtx::new(
                ruma::owned_room_id!("!room:example.org"),
                2u32.into(),
                ruma::owned_user_id!("@ada:example.org"),
                name.to_owned(),
            );
            UnreadRoomState::new(rules, &ctx, None)
        };
        let mut rules = Ruleset::new();
        let mut rule: ConditionalPushRule = serde_json::from_value(serde_json::json!({
            "rule_id": "mute-name", "default": false, "enabled": false,
            "conditions": [{"kind": "contains_display_name"}],
            "actions": [],
        }))
        .unwrap();
        rules.override_.insert(rule.clone());
        assert!(!state(&rules, "ada").requires_rescan(&state(&rules, "Augusta"), &rules));
        rule.enabled = true;
        rules.override_.replace(rule);
        let before = state(&rules, "ada");
        let after = state(&rules, "Augusta");
        assert!(!before.requires_rescan(&state(&rules, "ada"), &rules));
        assert!(before.requires_rescan(&after, &rules));
        assert!(after.requires_rescan(&before, &rules));
    }

    #[test]
    fn call_invitations_ring_before_the_mention_rules() {
        let rules = default_ruleset(user_id!("@kiln:example.org"));
        assert!(after(
            &rules,
            ".org.matrix.msc4075.rule.rtc.invite_for_me",
            ".m.rule.is_user_mention"
        ));
        assert!(after(
            &rules,
            ".org.matrix.msc4075.rule.rtc.invite_for_room",
            ".m.rule.is_room_mention"
        ));
        let me = rules
            .override_
            .iter()
            .find(|r| r.rule_id == ".org.matrix.msc4075.rule.rtc.invite_for_me")
            .unwrap();
        let json = serde_json::to_value(me).unwrap();
        assert_eq!(json["conditions"][1]["value"], "@kiln:example.org");
        assert_eq!(
            json["conditions"][1]["key"],
            "content.m\\.mentions.user_ids"
        );
        assert_eq!(json["actions"][1]["value"], "ring");
    }

    #[test]
    fn a_stored_ruleset_gains_new_defaults_and_keeps_its_own_settings() {
        let user = user_id!("@kiln:example.org");
        let defaults = default_ruleset(user);
        // As stored before the call-invitation rules existed, with a user rule of its own
        // and a default rule the user switched off.
        let mut stored = defaults.clone();
        stored
            .override_
            .retain(|r| !r.rule_id.starts_with(".org.matrix.msc4075."));
        let mut own = stored.override_.get_index(1).unwrap().clone();
        own.rule_id = "mute-glaze-room".to_owned();
        own.default = false;
        stored.override_.shift_insert(1, own);
        let mut off = stored
            .override_
            .iter()
            .find(|r| r.rule_id == ".m.rule.is_user_mention")
            .unwrap()
            .clone();
        off.enabled = false;
        stored.override_.replace(off);

        let merged = with_new_defaults(stored, &defaults);
        assert!(after(
            &merged,
            ".org.matrix.msc4075.rule.rtc.invite_for_me",
            ".m.rule.is_user_mention"
        ));
        assert!(after(
            &merged,
            ".org.matrix.msc4075.rule.rtc.invite_for_room",
            ".m.rule.is_room_mention"
        ));
        assert_eq!(ids(&merged)[1], "mute-glaze-room");
        assert!(
            !merged
                .override_
                .iter()
                .find(|r| r.rule_id == ".m.rule.is_user_mention")
                .unwrap()
                .enabled
        );
        assert_eq!(merged.override_.len(), defaults.override_.len() + 1);
        // A ruleset that has every default stays as it is.
        assert_eq!(
            serde_json::to_value(with_new_defaults(merged.clone(), &defaults)).unwrap(),
            serde_json::to_value(&merged).unwrap()
        );
    }
}
