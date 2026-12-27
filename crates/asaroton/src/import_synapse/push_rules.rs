use anyhow::{Context, Result};
use ruma::{
    UserId,
    push::{
        Action, NewConditionalPushRule, NewPatternedPushRule, NewPushRule, NewSimplePushRule,
        PushCondition, RuleKind, Ruleset,
    },
};

use super::{Importer, strip_nul};

#[derive(sqlx::FromRow)]
struct StoredRule {
    user_name: String,
    rule_id: String,
    default_actions: bool,
    conditions: Option<String>,
    actions: Option<String>,
    enabled: Option<bool>,
}

impl StoredRule {
    fn apply(&self, rules: &mut Ruleset) -> Result<()> {
        let (kind, id) = self
            .rule_id
            .strip_prefix("global/")
            .and_then(|path| path.split_once('/'))
            .context("expected global/<kind>/<rule ID>")?;
        let kind = RuleKind::from(kind);
        if let Some(enabled) = self.enabled {
            rules.set_enabled(kind, id, enabled)?;
        } else {
            let actions =
                serde_json::from_str(self.actions.as_deref().context("missing actions")?)?;
            if self.default_actions {
                rules.set_actions(kind, id, actions)?;
            } else {
                rules.insert(self.custom_rule(&kind, id, actions)?, None, None)?;
            }
        }
        Ok(())
    }

    fn custom_rule(&self, kind: &RuleKind, id: &str, actions: Vec<Action>) -> Result<NewPushRule> {
        let conditions = || -> Result<Vec<PushCondition>> {
            Ok(serde_json::from_str(
                self.conditions.as_deref().context("missing conditions")?,
            )?)
        };
        Ok(match kind {
            RuleKind::Override | RuleKind::Underride | RuleKind::PostContent => {
                let rule = NewConditionalPushRule::new(id.to_owned(), conditions()?, actions);
                match kind {
                    RuleKind::Override => NewPushRule::Override(rule),
                    RuleKind::Underride => NewPushRule::Underride(rule),
                    _ => NewPushRule::PostContent(rule),
                }
            }
            RuleKind::Content => {
                let pattern = conditions()?
                    .into_iter()
                    .find_map(|condition| match condition {
                        PushCondition::EventMatch(data) if data.key == "content.body" => {
                            Some(data.pattern)
                        }
                        _ => None,
                    })
                    .context("content rule has no content.body pattern")?;
                NewPushRule::Content(NewPatternedPushRule::new(id.to_owned(), pattern, actions))
            }
            RuleKind::Room => NewPushRule::Room(NewSimplePushRule::new(id.try_into()?, actions)),
            RuleKind::Sender => {
                NewPushRule::Sender(NewSimplePushRule::new(id.try_into()?, actions))
            }
            _ => anyhow::bail!("unsupported push rule kind {kind}"),
        })
    }
}

impl Importer {
    pub(super) async fn push_rules(&self) -> Result<()> {
        // A negative priority class changes a default's actions. Ruma inserts custom rules
        // at the front of their kind, so import them in ascending priority. Apply enabled
        // flags separately afterwards: even an unsupported action must not undo a mute.
        let rows = sqlx::query_as::<_, StoredRule>(
            "SELECT user_name, rule_id, priority_class < 0 AS default_actions,
                    conditions, actions, NULL::boolean AS enabled, priority
             FROM push_rules
             WHERE user_name = ANY($1)
             UNION ALL
             SELECT user_name, rule_id, false, NULL, NULL, COALESCE(enabled::integer, 0) <> 0, NULL
             FROM push_rules_enable
             WHERE user_name = ANY($1)
             ORDER BY user_name, enabled NULLS FIRST, priority",
        )
        .bind(&self.active_users)
        .fetch_all(&self.src)
        .await?;

        let mut count = 0;
        for rows in rows.chunk_by(|a, b| a.user_name == b.user_name) {
            let user = &rows[0].user_name;
            let Ok(uid) = <&UserId>::try_from(user.as_str()) else {
                eprintln!("skipping push preferences for invalid user ID {user}");
                continue;
            };
            let mut rules = asaroton_service::push::default_ruleset(uid);
            let mut applied = false;
            for row in rows {
                match row.apply(&mut rules) {
                    Ok(()) => applied = true,
                    Err(error) => {
                        let setting = if row.enabled.is_some() {
                            "enabled flag"
                        } else if row.default_actions {
                            "default actions"
                        } else {
                            "definition"
                        };
                        eprintln!(
                            "skipping {setting} for push rule {} of {user}: {error}",
                            row.rule_id
                        );
                    }
                }
            }
            if applied {
                let mut rules = serde_json::to_value(rules)?;
                strip_nul(&mut rules);
                sqlx::query("INSERT INTO push_rules (user_id, ruleset, stream_id) VALUES ($1, $2, nextval('account_data_seq')) ON CONFLICT (user_id) DO UPDATE SET ruleset = EXCLUDED.ruleset, stream_id = EXCLUDED.stream_id")
                    .bind(user).bind(rules)
                    .execute(&self.dst).await?;
                count += 1;
            }
        }
        println!("push rulesets: {count}");
        Ok(())
    }
}

#[cfg(test)]
mod tests;
