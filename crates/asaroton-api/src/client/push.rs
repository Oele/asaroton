//! Push rules and pushers.

use asaroton_store::Pusher;
use ruma::{
    api::client::push::{
        delete_pushrule, get_notifications, get_pushers, get_pushrule, get_pushrule_actions,
        get_pushrule_enabled, get_pushrules_all, get_pushrules_global_scope, set_pusher,
        set_pushrule, set_pushrule_actions, set_pushrule_enabled,
    },
    push::{InsertPushRuleError, RemovePushRuleError, RuleKind},
};
use serde_json::Value;

use crate::{AppState, Error, Result, Ruma};

fn rule_not_found() -> Error {
    Error::not_found("Push rule not found.")
}

pub async fn rules_all(
    services: AppState,
    req: Ruma<get_pushrules_all::v3::Request>,
) -> Result<get_pushrules_all::v3::Response> {
    let rules = services.push_rules(&req.sender()?.user_id).await?;
    Ok(get_pushrules_all::v3::Response::new(rules))
}

pub async fn rules_global(
    services: AppState,
    req: Ruma<get_pushrules_global_scope::v3::Request>,
) -> Result<get_pushrules_global_scope::v3::Response> {
    let rules = services.push_rules(&req.sender()?.user_id).await?;
    Ok(get_pushrules_global_scope::v3::Response::new(rules))
}

pub async fn get_rule(
    services: AppState,
    req: Ruma<get_pushrule::v3::Request>,
) -> Result<get_pushrule::v3::Response> {
    let rules = services.push_rules(&req.sender()?.user_id).await?;
    let rule = rules
        .get(req.body.kind.clone(), &req.body.rule_id)
        .ok_or_else(rule_not_found)?;
    Ok(get_pushrule::v3::Response::new(rule.to_owned().into()))
}

pub async fn set_rule(
    services: AppState,
    req: Ruma<set_pushrule::v3::Request>,
) -> Result<set_pushrule::v3::Response> {
    let user_id = &req.sender()?.user_id;
    // The body holds the rule's pattern, conditions and actions, as sent.
    if let Some(why) = req
        .json()?
        .and_then(|body| asaroton_service::push::push_rule_refusal(&body))
    {
        return Err(Error::invalid_param(why));
    }
    let (_turn, mut rules) = services.push_rules_to_change(user_id).await?;
    rules
        .insert(
            req.body.rule.clone(),
            req.body.after.as_deref(),
            req.body.before.as_deref(),
        )
        .map_err(|e| match e {
            InsertPushRuleError::ServerDefaultRuleId => {
                Error::invalid_param("Rule IDs starting with a dot are reserved.")
            }
            InsertPushRuleError::InvalidRuleId => Error::invalid_param("Invalid rule ID."),
            InsertPushRuleError::RelativeToServerDefaultRule => {
                Error::invalid_param("Cannot position a rule relative to a server default rule.")
            }
            InsertPushRuleError::UnknownRuleId => {
                Error::not_found("The before/after rule does not exist.")
            }
            InsertPushRuleError::BeforeHigherThanAfter => {
                Error::invalid_param("before must come before after.")
            }
            _ => Error::invalid_param("Invalid push rule."),
        })?;
    if let Some(why) = asaroton_service::push::push_ruleset_refusal(&rules) {
        return Err(Error::invalid_param(why));
    }
    services.save_push_rules(user_id, &rules).await?;
    Ok(set_pushrule::v3::Response::new())
}

pub async fn delete_rule(
    services: AppState,
    req: Ruma<delete_pushrule::v3::Request>,
) -> Result<delete_pushrule::v3::Response> {
    let user_id = &req.sender()?.user_id;
    let (_turn, mut rules) = services.push_rules_to_change(user_id).await?;
    rules
        .remove(req.body.kind.clone(), &req.body.rule_id)
        .map_err(|e| match e {
            RemovePushRuleError::ServerDefault => {
                Error::invalid_param("Cannot delete a server default rule.")
            }
            _ => rule_not_found(),
        })?;
    services.save_push_rules(user_id, &rules).await?;
    Ok(delete_pushrule::v3::Response::new())
}

pub async fn get_enabled(
    services: AppState,
    req: Ruma<get_pushrule_enabled::v3::Request>,
) -> Result<get_pushrule_enabled::v3::Response> {
    let rules = services.push_rules(&req.sender()?.user_id).await?;
    let rule = rules
        .get(req.body.kind.clone(), &req.body.rule_id)
        .ok_or_else(rule_not_found)?;
    Ok(get_pushrule_enabled::v3::Response::new(rule.enabled()))
}

pub async fn set_enabled(
    services: AppState,
    req: Ruma<set_pushrule_enabled::v3::Request>,
) -> Result<set_pushrule_enabled::v3::Response> {
    let user_id = &req.sender()?.user_id;
    let (_turn, mut rules) = services.push_rules_to_change(user_id).await?;
    rules
        .set_enabled(req.body.kind.clone(), &req.body.rule_id, req.body.enabled)
        .map_err(|_| rule_not_found())?;
    services.save_push_rules(user_id, &rules).await?;
    Ok(set_pushrule_enabled::v3::Response::new())
}

pub async fn get_actions(
    services: AppState,
    req: Ruma<get_pushrule_actions::v3::Request>,
) -> Result<get_pushrule_actions::v3::Response> {
    let rules = services.push_rules(&req.sender()?.user_id).await?;
    let rule = rules
        .get(req.body.kind.clone(), &req.body.rule_id)
        .ok_or_else(rule_not_found)?;
    Ok(get_pushrule_actions::v3::Response::new(
        rule.actions().to_vec(),
    ))
}

pub async fn set_actions(
    services: AppState,
    req: Ruma<set_pushrule_actions::v3::Request>,
) -> Result<set_pushrule_actions::v3::Response> {
    let user_id = &req.sender()?.user_id;
    if let Some(why) = req
        .json()?
        .and_then(|body| asaroton_service::push::push_rule_refusal(&body))
    {
        return Err(Error::invalid_param(why));
    }
    let (_turn, mut rules) = services.push_rules_to_change(user_id).await?;
    rules
        .set_actions(
            req.body.kind.clone(),
            &req.body.rule_id,
            req.body.actions.clone(),
        )
        .map_err(|_| rule_not_found())?;
    if let Some(why) = asaroton_service::push::push_ruleset_refusal(&rules) {
        return Err(Error::invalid_param(why));
    }
    services.save_push_rules(user_id, &rules).await?;
    Ok(set_pushrule_actions::v3::Response::new())
}

/// The most notifications in one answer, and how many when the client names no number.
const MOST_NOTIFICATIONS: usize = 100;
const NOTIFICATIONS: usize = 20;

pub async fn get_notifications(
    services: AppState,
    req: Ruma<get_notifications::v3::Request>,
) -> Result<get_notifications::v3::Response> {
    let user = &req.sender()?.user_id;
    let before = match req.body.from.as_deref() {
        None | Some("") => None,
        Some(token) => Some(
            token
                .parse::<i64>()
                .ok()
                .filter(|at| (1..i64::MAX).contains(at))
                .ok_or_else(|| Error::invalid_param("Invalid from token."))?,
        ),
    };
    let limit = req.body.limit.map_or(NOTIFICATIONS, |l| {
        usize::try_from(u64::from(l)).unwrap_or(MOST_NOTIFICATIONS)
    });
    let highlights = req.body.only.as_deref() == Some("highlight");
    let (found, next) = services
        .notified_events(user, before, limit.clamp(1, MOST_NOTIFICATIONS), highlights)
        .await?;
    let events: Vec<_> = found.iter().map(|n| n.event.clone()).collect();
    let rendered = services.client_events(&events, Some(user)).await?;
    let notifications = found
        .into_iter()
        .zip(&rendered)
        .map(|(n, event)| {
            Ok(get_notifications::v3::Notification::new(
                n.actions,
                super::rooms::raw(event)?,
                n.read,
                n.event.pdu.room_id().to_owned(),
                ruma::MilliSecondsSinceUnixEpoch(
                    u64::try_from(n.event.received_ts)
                        .ok()
                        .and_then(|ts| ruma::UInt::try_from(ts).ok())
                        .unwrap_or(n.event.pdu.origin_server_ts().0),
                ),
            ))
        })
        .collect::<Result<_>>()?;
    let mut response = get_notifications::v3::Response::new(notifications);
    response.next_token = next.map(|at| at.to_string());
    Ok(response)
}

pub async fn get_pushers(
    services: AppState,
    req: Ruma<get_pushers::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let user = &req.sender()?.user_id;
    let experimental = services.store.push_feature_enabled(user).await?;
    let pushers = services.pushers(user).await?;
    let mut out = Vec::new();
    for p in pushers {
        let mut v = serde_json::json!({
            "app_id": p.app_id, "pushkey": p.pushkey, "kind": p.kind, "app_display_name": p.app_display_name,
            "device_display_name": p.device_display_name, "lang": p.lang, "data": p.data,
        });
        if let Some(tag) = p.profile_tag {
            v["profile_tag"] = tag.into();
        }
        if experimental {
            v["org.matrix.msc3881.enabled"] = p.enabled.into();
            v["org.matrix.msc3881.device_id"] = p.device_id.into();
        }
        out.push(v);
    }
    Ok(axum::Json(serde_json::json!({"pushers":out})).into_response())
}

pub async fn set_pusher(
    services: AppState,
    req: Ruma<set_pusher::v3::Request>,
) -> Result<set_pusher::v3::Response> {
    let user_id = &req.sender()?.user_id;
    match &req.body.action {
        set_pusher::v3::PusherAction::Post(post) => {
            let v: Value =
                serde_json::to_value(&post.pusher).map_err(|e| Error::bad_json(e.to_string()))?;
            let get = |k: &str| v.get(k).and_then(|x| x.as_str()).map(str::to_owned);
            let enabled = if services.store.push_feature_enabled(user_id).await? {
                req.json()?
                    .and_then(|v| v.get("org.matrix.msc3881.enabled").cloned())
                    .map(|v| {
                        v.as_bool().ok_or_else(|| {
                            Error::invalid_param("Pusher enabled must be a boolean.")
                        })
                    })
                    .transpose()?
                    .unwrap_or(true)
            } else {
                true
            };
            services
                .set_pusher(Pusher {
                    enabled,
                    device_id: req.sender()?.device_id.as_ref().map(ToString::to_string),
                    user_id: user_id.clone(),
                    app_id: get("app_id").unwrap_or_default(),
                    pushkey: get("pushkey").unwrap_or_default(),
                    kind: get("kind").unwrap_or_default(),
                    app_display_name: get("app_display_name").unwrap_or_default(),
                    device_display_name: get("device_display_name").unwrap_or_default(),
                    profile_tag: get("profile_tag"),
                    lang: get("lang").unwrap_or_default(),
                    data: v
                        .get("data")
                        .cloned()
                        .unwrap_or(Value::Object(serde_json::Map::new())),
                    access_token: Some(req.sender()?.token.clone()),
                })
                .await?;
            // One app on one phone: whoever was logged in there before gets no more pushes on
            // it, unless the app says that it has several accounts.
            if !post.append {
                services
                    .store
                    .delete_pushers_of_others(
                        user_id,
                        &post.pusher.ids.app_id,
                        &post.pusher.ids.pushkey,
                    )
                    .await?;
            }
        }
        set_pusher::v3::PusherAction::Delete(ids) => {
            services
                .delete_pusher(user_id, &ids.app_id, &ids.pushkey)
                .await?;
        }
        _ => return Err(Error::bad_json("Unknown pusher action.")),
    }
    // Tell the push worker that the set of pushers changed.
    services
        .pushers_generation
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Ok(set_pusher::v3::Response::new())
}

/// Keep `RuleKind` referenced for readers of this module.
#[allow(dead_code)]
fn _kinds(_: RuleKind) {}
