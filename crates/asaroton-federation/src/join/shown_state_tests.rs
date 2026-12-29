//! What another server is shown of a room before it is in it, in an invitation and in the answer to
//! a knock, holds what that server needs to check it (tracker #853).

use std::sync::Arc;

use asaroton_core::{
    Pdu,
    builder::{EventRef, PduBuilder},
    canonical, room_version, signing,
};
use asaroton_service::{Services, rooms::LocalEvent};
use asaroton_store::PostgresStore;
use ruma::{
    OwnedServerName, OwnedUserId, RoomVersionId, UInt,
    api::client::room::create_room::v3::RoomPreset, events::TimelineEventType,
    signatures::Verified, user_id,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
    sync::mpsc,
};

use super::resident_tests::{Remote, config, create_room, register};
use crate::{Federation, FederationConfig, hooks::Hooks};

/// A server that says no to everything, and the objects that it was sent.
async fn refusing_server() -> (OwnedServerName, mpsc::UnboundedReceiver<Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (sent, given) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            while stream.read_buf(&mut request).await.unwrap_or(0) > 0 {
                let head = request.windows(4).position(|end| end == b"\r\n\r\n");
                // Not whole yet, it is no object.
                let body = head.and_then(|at| serde_json::from_slice(&request[at + 4..]).ok());
                let Some(body) = body else { continue };
                let _ = sent.send(body);
                let no = r#"{"errcode":"M_FORBIDDEN","error":"no"}"#;
                let length = no.len();
                let answer = format!(
                    "HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {length}\r\n\r\n{no}"
                );
                let _ = stream.write_all(answer.as_bytes()).await;
                break;
            }
        }
    });
    (OwnedServerName::try_from(address).unwrap(), given)
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn who_is_shown_a_room_can_check_each_event(pool: sqlx::PgPool) {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    let (invited, mut given) = refusing_server().await;
    let reached = FederationConfig {
        insecure_http_servers: vec![invited.clone()],
        ..Default::default()
    };
    let fed = Federation::new(Arc::clone(&services), reached).unwrap();
    services.set_federation(Arc::new(Hooks(Arc::clone(&fed))));
    let remote = Remote::new(&services, "remote.test").await;
    let alice = register(&services, "alice").await;
    let guest = OwnedUserId::try_from(format!("@guest:{invited}")).unwrap();
    let bob = user_id!("@bob:remote.test");
    let ours = &services.config.server_name;
    let keys = services.signing_key.public_key_map(ours);

    for version in [RoomVersionId::V10, RoomVersionId::V12] {
        let rules = room_version::rules(&version).unwrap();
        let preset = RoomPreset::PrivateChat;
        let room_id = create_room(&services, &alice, version.clone(), preset).await;
        for (kind, content) in [
            (
                TimelineEventType::RoomJoinRules,
                json!({ "join_rule": "knock" }),
            ),
            (TimelineEventType::RoomName, json!({ "name": "Kiln" })),
        ] {
            let event = LocalEvent::new(room_id.clone(), alice.clone(), kind)
                .state_key("")
                .content(&content)
                .unwrap();
            services.send_local_event(event).await.unwrap();
        }
        let check = |shown: &[Value]| {
            let mut kinds = Vec::new();
            for event in shown {
                let event = canonical::from_json_value(event.clone()).unwrap();
                let verified = signing::verify_event(&keys, &event, &rules).unwrap();
                assert_eq!(verified, Verified::All, "{version}: {event:?}");
                // In version 12 the create event has no room ID: the room's comes from its hash.
                let event = Pdu::from_canonical(event, &rules).unwrap();
                assert_eq!(event.room_id(), &*room_id);
                kinds.push(event.event_type().to_string());
            }
            kinds.sort();
            assert_eq!(kinds, ["m.room.create", "m.room.join_rules", "m.room.name"]);
        };

        let refused = services.invite_user(&room_id, &alice, &guest, None, false);
        refused.await.unwrap_err();
        let invitation = given.recv().await.unwrap();
        check(invitation["invite_room_state"].as_array().unwrap());

        let versions = std::slice::from_ref(&version);
        let template = fed.make_knock(&remote.name, &room_id, bob, versions).await;
        let (_, template) = template.unwrap();
        let knock = PduBuilder::new(bob.to_owned(), TimelineEventType::RoomMember)
            .room_id(room_id.clone())
            .state_key(bob.as_str())
            .content(&json!({ "membership": "knock" }))
            .unwrap()
            .depth(UInt::try_from(template["depth"].as_u64().unwrap()).unwrap())
            .prev_events(EventRef::from_template(template.get("prev_events")))
            .auth_events(EventRef::from_template(template.get("auth_events")))
            .build(&rules, &remote.key, &remote.name)
            .unwrap();
        let answer = fed.send_knock(&remote.name, &room_id, knock.to_federation_json());
        check(&answer.await.unwrap());
    }
}
