//! Operator views of local accounts and their devices.
use asaroton_service::threepid::{email_lookup_address, meant_email};
use asaroton_store::{AdminUserOrder, AdminUserQuery, Device};
use axum::{
    Router,
    extract::{MatchedPath, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{get, post, put},
};
use ruma::{OwnedDeviceId, OwnedUserId};
use serde_json::{Value, json};

use super::admin::{JsonBody, parse_user, require_admin, respond, user_json};
use crate::{AppState, Error, Result};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    let r = ["r0", "v3", "unstable"]
        .into_iter()
        .fold(r, |router, version| {
            let prefix = format!("/_matrix/client/{version}/account_validity");
            router
                .route(
                    &format!("{prefix}/renew"),
                    get(confirm_form).post(confirm_mail),
                )
                .route(&format!("{prefix}/send_mail"), post(request_mail))
        });
    r.route("/_synapse/admin/v1/account_validity/validity", post(renew))
        .route("/_synapse/admin/v1/search_users/{target}", get(search))
        .route(
            "/_synapse/admin/v1/users/{id}/shadow_ban",
            post(shadow).delete(shadow),
        )
        .route(
            "/_synapse/admin/v1/users/{id}/sent_invite_count",
            get(history_count),
        )
        .route(
            "/_synapse/admin/v1/users/{id}/cumulative_joined_room_count",
            get(history_count),
        )
        .route("/_synapse/admin/v1/username_available", get(available))
        .route("/_synapse/admin/v1/whois/{user_id}", get(whois))
        .route("/_matrix/client/api/v1/admin/whois/{user_id}", get(whois))
        .route("/_matrix/client/unstable/admin/whois/{user_id}", get(whois))
        .route("/_matrix/client/r0/admin/whois/{user_id}", get(whois))
        .route("/_matrix/client/v3/admin/whois/{user_id}", get(whois))
        .route(
            "/_synapse/admin/v1/threepid/{medium}/users/{address}",
            get(threepid),
        )
        .route(
            "/_synapse/admin/v1/auth_providers/{provider}/users/{external_id}",
            get(external_id),
        )
        .route("/_synapse/admin/v2/users", get(list))
        .route("/_synapse/admin/v3/users", get(list))
        .route(
            "/_synapse/admin/v2/users/{user_id}/devices",
            get(devices).post(create_device),
        )
        .route(
            "/_synapse/admin/v2/users/{user_id}/devices/{device_id}",
            get(device).put(update_device).delete(delete_device),
        )
        .route(
            "/_synapse/admin/v2/users/{user_id}/delete_devices",
            post(delete_devices),
        )
        .route(
            "/_synapse/admin/v1/users/{user_id}/memberships",
            get(memberships),
        )
        .route("/_synapse/admin/v1/users/{user_id}/pushers", get(pushers))
        .route(
            "/_synapse/admin/v1/users/{user_id}/accountdata",
            get(account_data),
        )
        .route("/_synapse/admin/v1/suspend/{user_id}", put(suspend))
}

pub(super) fn parse_kind(value: &str) -> Result<asaroton_store::AccountKind> {
    match value {
        "bot" => Ok(asaroton_store::AccountKind::Bot),
        "support" => Ok(asaroton_store::AccountKind::Support),
        _ => Err(Error::invalid_param(
            "Account type must be bot, support or null.",
        )),
    }
}

type IdPairs = std::collections::BTreeSet<(String, String)>;

fn removed_pairs(
    current: &IdPairs,
    requested: &Value,
    first: &str,
    second: &str,
) -> Result<IdPairs> {
    let array = requested
        .as_array()
        .ok_or_else(|| Error::invalid_param("Identity bindings must be a list."))?;
    let mut desired = IdPairs::new();
    for row in array {
        let field = |key| {
            row.get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| Error::invalid_param(format!("Supply {key} as nonempty text.")))
        };
        desired.insert((field(first)?, field(second)?));
    }
    if !desired.is_subset(current) {
        return Err(Error::forbidden(
            "Link new identities through the account verification flow.",
        ));
    }
    Ok(current.difference(&desired).cloned().collect())
}

/// Validate all requested replacements before any account settings are changed.
#[derive(Default)]
pub(super) struct IdentityRemovals {
    addresses: IdPairs,
    external: IdPairs,
    revision: Option<i64>,
}

impl IdentityRemovals {
    pub(super) async fn check(s: &AppState, id: &ruma::UserId, body: &Value) -> Result<Self> {
        let mut changes = Self::default();
        if let Some(requested) = body.get("threepids") {
            let current = s
                .threepids(id)
                .await?
                .into_iter()
                .map(|row| (row.medium, row.address))
                .collect();
            changes.addresses = removed_pairs(&current, requested, "medium", "address")?;
        }
        if let Some(requested) = body.get("external_ids") {
            let current = s
                .store
                .external_identities_for(id, false)
                .await?
                .into_iter()
                .collect();
            changes.external = removed_pairs(&current, requested, "auth_provider", "external_id")?;
        }
        if s.mas.is_some() && !(changes.addresses.is_empty() && changes.external.is_empty()) {
            return Err(Error::forbidden(
                "Manage these identity bindings at the delegated authentication service.",
            ));
        }
        if !changes.external.is_empty() {
            changes.revision = Some(s.store.active_credential_version(id).await?.ok_or_else(
                || Error::forbidden("An active account is required to remove its external login."),
            )?);
        }
        Ok(changes)
    }

    pub(super) async fn apply(self, s: &AppState, id: &ruma::UserId) -> Result<()> {
        if let Some(revision) = self.revision {
            for (provider, subject) in self.external {
                if !s
                    .store
                    .unlink_external_identity(id, &provider, &subject, revision)
                    .await?
                {
                    return Err(Error::invalid_param(
                        "Account credentials changed. Reload the account before editing its linked logins.",
                    ));
                }
            }
        }
        for (medium, address) in self.addresses {
            s.delete_threepid(id, &medium, &address).await?;
        }
        Ok(())
    }
}

fn filters(pairs: &[(String, String)], v3: bool) -> Result<AdminUserQuery> {
    let get = |key: &str| {
        pairs
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    };
    let boolean = |key: &str| {
        get(key)
            .map(|v| match v {
                "true" => Ok(true),
                "false" => Ok(false),
                _ => Err(Error::invalid_param(format!(
                    "Expected true or false for {key}."
                ))),
            })
            .transpose()
    };
    let number = |key: &str, fallback| match get(key) {
        None => Ok(fallback),
        Some(s) => s.parse::<i64>().ok().filter(|v| *v >= 0).ok_or_else(|| {
            Error::invalid_param(format!("Expected a nonnegative integer for {key}."))
        }),
    };
    let flag = boolean("deactivated")?;
    let deactivated = if v3 {
        flag
    } else if flag == Some(true) {
        None
    } else {
        Some(false)
    };
    let order = match get("order_by").unwrap_or("name") {
        "name" => AdminUserOrder::Name,
        "displayname" => AdminUserOrder::DisplayName,
        "avatar_url" => AdminUserOrder::Avatar,
        "is_guest" => AdminUserOrder::Guest,
        "admin" => AdminUserOrder::Admin,
        "user_type" => AdminUserOrder::UserType,
        "deactivated" => AdminUserOrder::Disabled,
        "locked" => AdminUserOrder::Locked,
        "shadow_banned" => AdminUserOrder::ShadowBanned,
        "creation_ts" => AdminUserOrder::Creation,
        "last_seen_ts" => AdminUserOrder::LastSeen,
        _ => return Err(Error::invalid_param("Unknown account sort field.")),
    };
    let reverse = match get("dir") {
        None | Some("f") => false,
        Some("b") => true,
        _ => return Err(Error::invalid_param("Expected f or b for dir.")),
    };
    Ok(AdminUserQuery {
        name: get("name").map(str::to_owned),
        user_id: get("user_id").map(str::to_owned),
        guests: boolean("guests")?.unwrap_or(true),
        locked: boolean("locked")?.unwrap_or(false),
        deactivated,
        admins: boolean("admins")?,
        exclude_support: pairs
            .iter()
            .any(|(k, v)| k == "not_user_type" && v == "support"),
        exclude_bot: pairs
            .iter()
            .any(|(k, v)| k == "not_user_type" && v == "bot"),
        exclude_untyped: pairs
            .iter()
            .any(|(k, v)| k == "not_user_type" && v.is_empty()),
        limit: number("limit", 100)?.min(1000),
        offset: number("from", 0)?,
        order,
        reverse,
        exact_id: None,
    })
}

async fn list(
    State(s): State<AppState>,
    h: HeaderMap,
    path: MatchedPath,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    respond(
        async {
            require_admin(&s, &h).await?;
            let q = filters(&pairs, path.as_str().starts_with("/_synapse/admin/v3/"))?;
            if s.mas.is_some() && q.guests {
                return Err(Error::invalid_param(
                    "Use guests=false with delegated authentication.",
                ));
            }
            let (rows, total) = s.store.admin_users(&q).await?;
            let users: Vec<_> = rows
                .into_iter()
                .map(|row| {
                    let mut u = user_json(&row.user, row.shadow_banned, row.user_type.as_deref());
                    u["creation_ts"] = json!(row.user.created_ts);
                    u["last_seen_ts"] = json!(row.last_seen_ts);
                    u["erased"] = json!(row.erased);
                    u
                })
                .collect();
            let next = q
                .offset
                .saturating_add(i64::try_from(users.len()).unwrap_or(i64::MAX));
            let mut result = json!({"users":users, "total":total});
            if next < total && q.limit > 0 {
                result["next_token"] = json!(next.to_string());
            }
            Ok((StatusCode::OK, result))
        }
        .await,
    )
}

async fn target(s: &AppState, headers: &HeaderMap, id: &str) -> Result<OwnedUserId> {
    require_admin(s, headers).await?;
    let id = parse_user(s, id)?;
    if s.store.get_user(&id).await?.is_none() {
        return Err(Error::not_found(
            "This account is unknown to the homeserver.",
        ));
    }
    Ok(id)
}

fn device_json(d: &Device) -> Value {
    json!({ "user_id":d.user_id, "device_id":d.device_id, "display_name":d.display_name,
        "last_seen_ts":d.last_seen_ts, "last_seen_ip":d.last_seen_ip, "last_seen_user_agent":d.last_seen_user_agent })
}

async fn devices(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>) -> Response {
    respond(
        async {
            let id = target(&s, &h, &id).await?;
            let dehydrated = s.store.dehydrated_device(&id).await?;
            let devices: Vec<_> = s
                .devices(&id)
                .await?
                .into_iter()
                .map(|d| {
                    let mut v = device_json(&d);
                    if let Some((device, _)) = &dehydrated {
                        v["dehydrated"] = json!(d.device_id == *device);
                    }
                    v
                })
                .collect();
            Ok((
                StatusCode::OK,
                json!({"devices":devices,"total":devices.len()}),
            ))
        }
        .await,
    )
}

async fn device(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((id, d)): Path<(String, String)>,
) -> Response {
    respond(
        async {
            let id = target(&s, &h, &id).await?;
            let d = s
                .store
                .get_device(&id, d.as_str().into())
                .await?
                .ok_or_else(|| Error::not_found("This account has no such device."))?;
            Ok((StatusCode::OK, device_json(&d)))
        }
        .await,
    )
}

fn locally_managed(s: &AppState) -> Result<()> {
    if s.mas.is_some() {
        return Err(Error::forbidden(
            "Manage these device sessions in the delegated authentication service.",
        ));
    }
    Ok(())
}

async fn create_device(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    JsonBody(b): JsonBody,
) -> Response {
    respond(
        async {
            let id = target(&s, &h, &id).await?;
            locally_managed(&s)?;
            let device = b
                .get("device_id")
                .and_then(Value::as_str)
                .filter(|d| !d.is_empty())
                .ok_or_else(|| Error::invalid_param("A device_id string is required."))?;
            s.active_account(&id).await?;
            s.refuse_servers_own(&id).await?;
            s.make_device(&id, device.into(), None).await?;
            Ok((StatusCode::CREATED, json!({})))
        }
        .await,
    )
}

async fn update_device(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((id, d)): Path<(String, String)>,
    JsonBody(b): JsonBody,
) -> Response {
    respond(
        async {
            let id = target(&s, &h, &id).await?;
            let b = b
                .as_object()
                .ok_or_else(|| Error::bad_json("Expected a device object."))?;
            let device: OwnedDeviceId = d.into();
            let current = s
                .store
                .get_device(&id, &device)
                .await?
                .ok_or_else(|| Error::not_found("This account has no such device."))?;
            if let Some(val) = b.get("display_name") {
                let name = match val {
                    Value::Null => None,
                    Value::String(name) => Some(name.as_str()),
                    _ => {
                        return Err(Error::invalid_param(
                            "The device name must be text or null.",
                        ));
                    }
                };
                if name != current.display_name.as_deref() {
                    s.name_device(&id, &device, name).await?;
                }
            }
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}

async fn delete_device(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((id, d)): Path<(String, String)>,
) -> Response {
    respond(
        async {
            let id = target(&s, &h, &id).await?;
            locally_managed(&s)?;
            s.delete_devices(&id, &[d.into()]).await?;
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}

async fn delete_devices(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    JsonBody(b): JsonBody,
) -> Response {
    respond(
        async {
            let id = target(&s, &h, &id).await?;
            locally_managed(&s)?;
            let devices: Vec<OwnedDeviceId> = serde_json::from_value(
                b.get("devices").cloned().unwrap_or(Value::Null),
            )
            .map_err(|_| Error::invalid_param("Supply devices as an array of device IDs."))?;
            s.delete_devices(&id, &devices).await?;
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}

async fn memberships(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>) -> Response {
    respond(
        async {
            require_admin(&s, &h).await?;
            let user = OwnedUserId::try_from(id)
                .map_err(|_| Error::invalid_param("Malformed Matrix user ID."))?;
            let mut rooms = serde_json::Map::new();
            for row in s.store.memberships_for_user(&user).await? {
                rooms.insert(row.room_id.to_string(), json!(row.membership));
            }
            Ok((StatusCode::OK, json!({"memberships":rooms})))
        }
        .await,
    )
}

async fn account_data(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>) -> Response {
    respond(
        async {
            let id = target(&s, &h, &id).await?;
            let mut global = serde_json::Map::new();
            let mut rooms = json!({});
            for row in s.store.account_data_since(&id, 0).await? {
                if row.is_deleted() {
                    continue;
                }
                if let Some(room) = row.room_id {
                    rooms[room.as_str()][row.data_type] = row.content;
                } else {
                    global.insert(row.data_type, row.content);
                }
            }
            Ok((
                StatusCode::OK,
                json!({"account_data":{"global":global,"rooms":rooms}}),
            ))
        }
        .await,
    )
}

async fn pushers(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>) -> Response {
    respond(async {
        let id = target(&s,&h,&id).await?;
        let pushers:Vec<_> = s.store.pushers(&id).await?.into_iter().map(|p|json!({
            "app_id":p.app_id, "pushkey":p.pushkey, "kind":p.kind, "app_display_name":p.app_display_name,
            "device_display_name":p.device_display_name, "profile_tag":p.profile_tag,"lang":p.lang,"data":p.data
        })).collect();
        Ok((StatusCode::OK,json!({"pushers":pushers,"total":pushers.len()})))
    }.await)
}

async fn suspend(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    JsonBody(b): JsonBody,
) -> Response {
    respond(
        async {
            let operator = require_admin(&s, &h).await?;
            let id = parse_user(&s, &id)?;
            if id == operator.user_id {
                return Err(Error::forbidden(
                    "Choose an account other than your own to suspend.",
                ));
            }
            let suspend = b
                .get("suspend")
                .and_then(Value::as_bool)
                .ok_or_else(|| Error::invalid_param("Supply suspend as a boolean."))?;
            if s.store.get_user(&id).await?.is_none() {
                return Err(Error::not_found(
                    "This account is unknown to the homeserver.",
                ));
            }
            s.set_suspended(&id, suspend).await?;
            Ok((
                StatusCode::OK,
                json!({format!("user_{id}_suspended"):suspend}),
            ))
        }
        .await,
    )
}

pub(super) async fn detail(s: &AppState, id: OwnedUserId) -> Result<Value> {
    let (accounts, _) = s
        .store
        .admin_users(&AdminUserQuery {
            exact_id: Some(id.clone()),
            guests: true,
            locked: true,
            limit: 1,
            ..Default::default()
        })
        .await?;
    let account = accounts
        .into_iter()
        .next()
        .ok_or_else(|| Error::not_found("This account is unknown to the homeserver."))?;
    let mut v = user_json(
        &account.user,
        account.shadow_banned,
        account.user_type.as_deref(),
    );
    v["creation_ts"] = json!(account.user.created_ts / 1000);
    v["appservice_id"] = json!(account.user.appservice_id);
    v["last_seen_ts"] = json!(account.last_seen_ts);
    v["erased"] = json!(account.erased);
    v["external_ids"] = s
        .store
        .external_identities_for(&id, false)
        .await?
        .into_iter()
        .map(|(issuer, subject)| json!({"auth_provider":issuer,"external_id":subject}))
        .collect();
    v["threepids"] = s.threepids(&id).await?.into_iter().map(|t|
        json!({"medium":t.medium,"address":t.address,"validated_at":t.validated_at,"added_at":t.added_at})).collect();
    let (version, accepted_at) = s.store.registered_terms(&id).await?.unzip();
    v["consent_version"] = json!(version);
    v["consent_ts"] = json!(accepted_at);
    v["consent_server_notice_sent"] = Value::Null;
    Ok(v)
}

async fn available(
    State(s): State<AppState>,
    h: HeaderMap,
    Query(q): Query<std::collections::BTreeMap<String, String>>,
) -> Response {
    respond(
        async {
            require_admin(&s, &h).await?;
            let name = q.get("username").ok_or_else(|| {
                Error::invalid_param("Supply the local account name in username.")
            })?;
            if !s.is_username_available(name).await? {
                return Err(Error::matrix(
                    ruma::api::error::ErrorKind::UserInUse,
                    StatusCode::BAD_REQUEST,
                    "That local account name is in use.",
                ));
            }
            Ok((StatusCode::OK, json!({"available":true})))
        }
        .await,
    )
}

async fn whois(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>) -> Response {
    respond(
        async {
            let operator = crate::extract::optional_sender(&s, &h, None)
                .await?
                .ok_or_else(Error::missing_token)?;
            let user = parse_user(&s, &id)?;
            if operator.user_id != user && !operator.can_administer_server() {
                return Err(Error::forbidden(
                    "Reading another account's connections requires administrator access.",
                ));
            }
            let mut devices = serde_json::Map::new();
            for d in s.devices(&user).await? {
                // The store retains a single most recent observation per device.
                if let Some(ts) = d.last_seen_ts {
                    devices.insert(
                        d.device_id.to_string(),
                        json!({"sessions":[{"connections":[{
                    "last_seen":ts,"ip":d.last_seen_ip,"user_agent":d.last_seen_user_agent}]}]}),
                    );
                }
            }
            Ok((StatusCode::OK, json!({"user_id":user, "devices":devices})))
        }
        .await,
    )
}

async fn threepid(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((medium, address)): Path<(String, String)>,
) -> Response {
    respond(
        async {
            require_admin(&s, &h).await?;
            let nobody = || Error::not_found("This address is not linked to a local account.");
            if medium != "email" {
                let user = s.store.threepid_owner(&medium, &address).await?;
                return Ok((StatusCode::OK, json!({"user_id":user.ok_or_else(nobody)?})));
            }
            let address = email_lookup_address(&address);
            let found = s.store.email_in_any_case(&address).await?;
            if found.is_empty() {
                return Err(nobody());
            }
            let mut answer = json!({});
            if let Some((_, user)) = meant_email(&found, &address) {
                answer["user_id"] = json!(user);
            }
            if found.len() > 1 {
                let each = found
                    .iter()
                    .map(|(address, user)| json!({"address":address,"user_id":user}));
                answer["accounts"] = each.collect();
            }
            Ok((StatusCode::OK, answer))
        }
        .await,
    )
}

async fn external_id(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((provider, subject)): Path<(String, String)>,
) -> Response {
    respond(
        async {
            require_admin(&s, &h).await?;
            let (user, ..) = s
                .store
                .external_identity_owner(&provider, &subject, false)
                .await?
                .ok_or_else(|| {
                    Error::not_found("This identity is not linked to a local account.")
                })?;
            Ok((StatusCode::OK, json!({"user_id":user})))
        }
        .await,
    )
}

async fn search(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(target): Path<String>,
    Query(q): Query<std::collections::BTreeMap<String, String>>,
) -> Response {
    respond(async {
        require_admin(&s,&h).await?;
        parse_user(&s,&target)?;
        let term=q.get("term").ok_or_else(||Error::invalid_param("Supply a term to search for."))?;
        let (users,_)=s.store.admin_users(&AdminUserQuery{ user_id:Some(term.clone()), guests:true, locked:true, limit:i64::MAX, ..Default::default() }).await?;
        let rows: Vec<_>=users.into_iter().map(|u|json!({"name":u.user.user_id,"is_guest":u.user.is_guest,"admin":u.user.is_admin,"user_type":u.user_type})).collect();
        Ok((StatusCode::OK,json!(rows)))
    }.await)
}

async fn history_count(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    endpoint: MatchedPath,
    Query(q): Query<std::collections::BTreeMap<String, String>>,
) -> Response {
    respond(
        async {
            require_admin(&s, &h).await?;
            let user = OwnedUserId::try_from(id)
                .map_err(|_| Error::invalid_param("Malformed Matrix user ID."))?;
            let since = q
                .get("from_ts")
                .and_then(|v| v.parse::<i64>().ok())
                .ok_or_else(|| Error::invalid_param("Supply from_ts in Unix milliseconds."))?;
            let invites = endpoint.as_str().ends_with("/sent_invite_count");
            let count = s
                .store
                .admin_membership_count(&user, since, invites)
                .await?;
            Ok((
                StatusCode::OK,
                if invites {
                    json!({"invite_count":count})
                } else {
                    json!({"cumulative_joined_room_count":count})
                },
            ))
        }
        .await,
    )
}

async fn renew(State(s): State<AppState>, h: HeaderMap, JsonBody(body): JsonBody) -> Response {
    respond(
        async {
            require_admin(&s, &h).await?;
            if s.mas.is_some() {
                return Err(Error::forbidden(
                    "Manage account validity at the delegated authentication service.",
                ));
            }
            let id = parse_user(
                &s,
                body.get("user_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::invalid_param("Supply user_id."))?,
            )?;
            let deadline = match body.get("expiration_ts") {
                Some(value) => value.as_i64().filter(|n| *n >= 0).ok_or_else(|| {
                    Error::invalid_param("Supply expiration_ts in Unix milliseconds.")
                })?,
                None => s
                    .config
                    .account_validity
                    .as_ref()
                    .and_then(|policy| asaroton_store::now_ts().checked_add(policy.period_ms))
                    .ok_or_else(|| {
                        Error::invalid_param(
                            "Supply expiration_ts or configure an account validity period.",
                        )
                    })?,
            };
            let mail = match body.get("enable_renewal_emails") {
                None => s.renewal_mail_enabled(),
                Some(Value::Bool(value)) => *value,
                _ => {
                    return Err(Error::invalid_param(
                        "Supply enable_renewal_emails as a boolean.",
                    ));
                }
            };
            if mail && !s.renewal_mail_enabled() {
                return Err(Error::invalid_param(
                    "Renewal email requires a configured mail transport and reminder window.",
                ));
            }
            if s.store.get_user(&id).await?.is_none() {
                return Err(Error::not_found(
                    "This account is unknown to the homeserver.",
                ));
            }
            s.store.configure_validity(&id, deadline, mail).await?;
            s.renewal_wake.notify_one();
            s.auth.forget_user(&id);
            Ok((StatusCode::OK, json!({"expiration_ts":deadline})))
        }
        .await,
    )
}

async fn shadow(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    method: http::Method,
) -> Response {
    respond(async {
        let operator = require_admin(&s, &h).await?;
        let id = parse_user(&s, &id)?;
        if id == operator.user_id {
            return Err(Error::forbidden("Choose an account other than your own."));
        }
        if s.store.get_user(&id).await?.is_none() {
            return Err(Error::not_found("This account is unknown to the homeserver."));
        }
        let enabled = method == http::Method::POST;
        s.set_shadow_banned(&id, enabled).await?;
        tracing::info!(operator=%operator.user_id, target=%id, enabled, "account shadow ban changed");
        Ok((StatusCode::OK, json!({})))
    }.await)
}

#[derive(serde::Deserialize)]
struct RenewalLink {
    token: String,
}

#[derive(serde::Deserialize)]
struct RenewalConfirmation {
    confirm: String,
}

fn renewal_page(content: &str) -> Response {
    use axum::response::{Html, IntoResponse};
    ([("cache-control", "no-store"), ("referrer-policy", "no-referrer"),
       ("content-security-policy", "default-src 'none'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")],
     Html(format!("<!doctype html><html lang=en><meta charset=utf-8><title>Account renewal</title><main>{content}</main></html>"))).into_response()
}

// Mail clients and link previews may fetch this page. Only the form submission extends an account.
async fn confirm_form(State(s): State<AppState>, Query(_): Query<RenewalLink>) -> Response {
    use axum::response::IntoResponse;
    if !s.renewal_mail_enabled() {
        return Error::not_found("Account renewal by email is unavailable.").into_response();
    }
    renewal_page(
        "<h1>Renew your account</h1><p>Confirm to extend your homeserver account.</p><form method=post><button name=confirm value=yes>Renew account</button></form>",
    )
}

async fn confirm_mail(
    State(s): State<AppState>,
    Query(link): Query<RenewalLink>,
    axum::Form(form): axum::Form<RenewalConfirmation>,
) -> Response {
    use axum::response::IntoResponse;
    if form.confirm != "yes" {
        return Error::invalid_param("Confirm account renewal.").into_response();
    }
    match s.confirm_renewal(&link.token).await {
        Ok(_) => {
            renewal_page("<h1>Account renewed</h1><p>You can return to your Matrix client.</p>")
        }
        Err(error) => Error::from(error).into_response(),
    }
}

async fn request_mail(State(s): State<AppState>, h: HeaderMap) -> Response {
    respond(
        async {
            if !s.renewal_mail_enabled() {
                return Err(Error::not_found("Account renewal by email is unavailable."));
            }
            let token = crate::extract::token_from(&h, None).ok_or_else(Error::missing_token)?;
            let user = s.auth.renewal_account(&token).await?;
            s.request_renewal(&user).await?;
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}
