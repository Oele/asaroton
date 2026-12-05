use ruma::{push::RuleKind, user_id};
use serde_json::json;

use super::StoredRule;

fn row(rule_id: &str) -> StoredRule {
    StoredRule {
        user_name: "@alice:example.org".into(),
        rule_id: rule_id.into(),
        default_actions: false,
        conditions: None,
        actions: None,
        enabled: None,
    }
}

fn custom(rule_id: &str, conditions: &serde_json::Value) -> StoredRule {
    StoredRule {
        conditions: Some(conditions.to_string()),
        actions: Some(json!(["notify"]).to_string()),
        ..row(rule_id)
    }
}

#[test]
fn custom_rules_keep_their_kind_public_id_and_precedence() {
    let mut rules = asaroton_service::push::default_ruleset(user_id!("@alice:example.org"));
    // The importer reads custom rules in ascending priority.
    for rule in [
        custom("global/override/low", &json!([])),
        custom("global/override/shared", &json!([])),
        custom(
            "global/content/shared",
            &json!([{"kind": "event_match", "key": "content.body", "pattern": "coffee*"}]),
        ),
        custom(
            "global/room/!tea:example.org",
            &json!([{"kind": "event_match", "key": "room_id", "pattern": "!tea:example.org"}]),
        ),
        custom(
            "global/sender/@bob:example.org",
            &json!([{"kind": "event_match", "key": "user_id", "pattern": "@bob:example.org"}]),
        ),
        StoredRule {
            enabled: Some(false),
            ..row("global/override/shared")
        },
    ] {
        rule.apply(&mut rules).unwrap();
    }

    let order: Vec<_> = rules
        .override_
        .iter()
        .take(3)
        .map(|rule| rule.rule_id.as_str())
        .collect();
    assert_eq!(order, [".m.rule.master", "shared", "low"]);
    assert!(!rules.get(RuleKind::Override, "shared").unwrap().enabled());
    let content = rules.content.get("shared").unwrap();
    assert!(content.enabled);
    assert_eq!(content.pattern, "coffee*");
    assert!(
        rules
            .get(RuleKind::Room, "!tea:example.org")
            .unwrap()
            .triggers_notification()
    );
    assert!(
        rules
            .get(RuleKind::Sender, "@bob:example.org")
            .unwrap()
            .triggers_notification()
    );
}

#[test]
fn default_action_and_enabled_overrides_keep_the_default_rule() {
    let mut rules = asaroton_service::push::default_ruleset(user_id!("@alice:example.org"));
    let rule_id = ".m.rule.suppress_notices";
    let original = rules.override_.get(rule_id).unwrap().clone();
    assert!(!original.conditions.is_empty());
    StoredRule {
        default_actions: true,
        conditions: Some("[]".into()),
        actions: Some(json!(["notify"]).to_string()),
        ..row("global/override/.m.rule.suppress_notices")
    }
    .apply(&mut rules)
    .unwrap();
    let edited = rules.override_.get(rule_id).unwrap();
    assert!(edited.default);
    assert_eq!(
        serde_json::to_value(&edited.actions).unwrap(),
        json!(["notify"])
    );
    assert_eq!(
        serde_json::to_value(&edited.conditions).unwrap(),
        serde_json::to_value(&original.conditions).unwrap()
    );
    assert_eq!(edited.enabled, original.enabled);

    assert!(
        !rules
            .get(RuleKind::Override, ".m.rule.master")
            .unwrap()
            .enabled()
    );
    StoredRule {
        enabled: Some(true),
        ..row("global/override/.m.rule.master")
    }
    .apply(&mut rules)
    .unwrap();
    assert!(
        rules
            .get(RuleKind::Override, ".m.rule.master")
            .unwrap()
            .enabled()
    );
}

#[test]
fn unsupported_default_actions_still_allow_a_separate_mute() {
    let mut rules = asaroton_service::push::default_ruleset(user_id!("@alice:example.org"));
    let rule_id = ".m.rule.message";
    let scoped_id = "global/underride/.m.rule.message";
    let original = rules.underride.get(rule_id).unwrap();
    assert!(original.enabled);
    let actions = serde_json::to_value(&original.actions).unwrap();
    let invalid = StoredRule {
        default_actions: true,
        conditions: Some("[]".into()),
        actions: Some(json!([{"set_tweak": "sound"}]).to_string()),
        ..row(scoped_id)
    };
    assert!(invalid.apply(&mut rules).is_err());
    StoredRule {
        enabled: Some(false),
        ..row(scoped_id)
    }
    .apply(&mut rules)
    .unwrap();
    let muted = rules.underride.get(rule_id).unwrap();
    assert!(!muted.enabled);
    assert_eq!(serde_json::to_value(&muted.actions).unwrap(), actions);
}

#[test]
fn unknown_source_default_keeps_existing_preferences() {
    let mut rules = asaroton_service::push::default_ruleset(user_id!("@alice:example.org"));
    custom("global/override/known", &json!([]))
        .apply(&mut rules)
        .unwrap();
    let original = serde_json::to_value(&rules).unwrap();
    let unknown = StoredRule {
        default_actions: true,
        conditions: Some("[]".into()),
        actions: Some(json!(["notify"]).to_string()),
        ..row("global/override/.vendor.only")
    };
    assert!(unknown.apply(&mut rules).is_err());
    assert_eq!(serde_json::to_value(&rules).unwrap(), original);
}
