//! Add an active local signature after validating the received PDU and a retired local key.
use asaroton_core::{Pdu, SigningKey, canonical, room_version, signing};
use async_trait::async_trait;
use ruma::{CanonicalJsonValue, RoomVersionId, ServerName, SigningKeyAlgorithm, serde::Base64};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
pub struct ResignSelection {
    pub old_key_ids: Vec<String>,
    pub new_key_id: String,
    pub before_ts: Option<i64>,
}

#[async_trait]
pub trait EventResignStore: Send + Sync {
    async fn enqueue_event_resign(&self, selection: &ResignSelection) -> crate::Result<bool>;
    async fn resign_selection(&self) -> crate::Result<Option<ResignSelection>>;
    async fn event_resign_step(&self, server: &ServerName, key: &SigningKey)
    -> crate::Result<bool>;
}

#[derive(sqlx::FromRow)]
pub(crate) struct HistoricalKey {
    pub(crate) key_id: String,
    seed_b64: String,
    expired_ts: i64,
}

pub(crate) struct Verifier {
    id: String,
    public: Base64,
    expired_ts: i64,
}

impl HistoricalKey {
    pub(crate) fn verifier(self) -> crate::Result<Verifier> {
        let version = self
            .key_id
            .strip_prefix("ed25519:")
            .ok_or_else(|| crate::Error::Corrupt("Unrecognized historical key type".into()))?;
        let key = SigningKey::from_base64_seed(&self.seed_b64, version)?;
        Ok(Verifier {
            id: self.key_id,
            public: key.public_key(),
            expired_ts: self.expired_ts,
        })
    }
}

#[derive(sqlx::FromRow)]
pub(crate) struct Candidate {
    pub(crate) position: i64,
    event_id: String,
    room_id: String,
    version: String,
    sender: String,
    received_ts: i64,
    // Database-level redactions, rejections, soft failures and outliers yield NULL.
    body: Option<String>,
}

pub(crate) enum Decision {
    Skip,
    Unverified,
    Add(String),
}

impl Candidate {
    pub(crate) fn consider(
        &self,
        server: &ServerName,
        active: &SigningKey,
        keys: &[Verifier],
        before: Option<i64>,
    ) -> Decision {
        let Some(body) = &self.body else {
            return Decision::Skip;
        };
        if before.is_some_and(|cut| self.received_ts >= cut)
            || !ruma::UserId::parse(&self.sender).is_ok_and(|user| user.server_name() == server)
        {
            return Decision::Skip;
        }
        self.verify_and_sign(body, server, active, keys)
            .unwrap_or(Decision::Unverified)
    }

    fn verify_and_sign(
        &self,
        body: &str,
        server: &ServerName,
        active: &SigningKey,
        keys: &[Verifier],
    ) -> Option<Decision> {
        let version = RoomVersionId::try_from(self.version.as_str()).ok()?;
        let rules = room_version::rules(&version).ok()?;
        let raw = canonical::from_stored(body).ok()?;
        let pdu = Pdu::from_canonical(raw.clone(), &rules).ok()?;
        if pdu.event_id().as_str() != self.event_id
            || pdu.room_id().as_str() != self.room_id
            || pdu.sender().as_str() != self.sender
            || pdu.sender().server_name() != server
            || pdu.raw() != &raw
            || raw
                .get("origin")
                .is_some_and(|v| v.as_str() != Some(server.as_str()))
        {
            return None;
        }
        let signatures = raw
            .get("signatures")?
            .as_object()?
            .get(server.as_str())?
            .as_object()?;
        if signatures.contains_key(active.key_id().as_str()) {
            return Some(Decision::Skip);
        }
        if !keys.iter().any(|key| signatures.contains_key(&key.id)) {
            return Some(Decision::Skip);
        }

        // A room-version signature authenticates the redacted PDU. Verify the digest
        // separately so signing cannot endorse a change to the original message content.
        let digest = raw.get("hashes")?.as_object()?.get("sha256")?.as_str()?;
        let computed = ruma::signatures::content_hash(&raw).ok()?;
        if Base64::<ruma::serde::base64::Standard>::parse(digest)
            .ok()?
            .as_bytes()
            != computed.as_bytes()
        {
            return None;
        }
        let mut redacted = raw.clone();
        asaroton_core::redaction::redact_in_place(&mut redacted, &rules, None).ok()?;
        let bytes = signing::signable_string(&redacted);
        let timestamp = i64::from(raw.get("origin_server_ts")?.as_integer()?);
        if !keys.iter().any(|key| {
            // Its row can be younger than the key: one that came from Synapse has the time of the
            // import there. That it existed is what the signature shows.
            if timestamp > key.expired_ts {
                return false;
            }
            let Some(sig) = signatures
                .get(&key.id)
                .and_then(CanonicalJsonValue::as_str)
                .and_then(|s| Base64::<ruma::serde::base64::Standard>::parse(s).ok())
            else {
                return false;
            };
            ruma::signatures::verify_canonical_json_bytes(
                &SigningKeyAlgorithm::Ed25519,
                key.public.as_bytes(),
                sig.as_bytes(),
                bytes.as_bytes(),
            )
            .is_ok()
        }) {
            return None;
        }

        let mut signed = raw;
        active.sign_event(server, &mut signed, &rules).ok()?;
        let signature = signed
            .get("signatures")?
            .as_object()?
            .get(server.as_str())?
            .as_object()?
            .get(active.key_id().as_str())?
            .as_str()?;
        crate::types::with_event_signature(
            body,
            pdu.event_id(),
            server.as_str(),
            active.key_id().as_str(),
            signature,
        )
        .ok()?
        .map(Decision::Add)
    }
}

pub(crate) const QUEUE: &str = "UPDATE background_jobs SET phase='queued',
    cursor_pos=(SELECT COALESCE(MIN(stream_ordering),0) FROM events),
    end_pos=(SELECT COALESCE(MAX(stream_ordering),0) FROM events),
    item_count=0,elapsed_ms=0,mismatches=0,repaired=0,failure=NULL,requested_ts=";
pub(crate) const PENDING: &str = "SELECT EXISTS(SELECT 1 FROM background_jobs j
    JOIN background_control c ON c.singleton=1
    WHERE c.enabled AND j.job_name='event_resign' AND j.phase IN ('queued','active'))";
pub(crate) const BATCH: &str = "SELECT j.phase,j.cursor_pos,j.end_pos FROM background_jobs j
    JOIN background_control c ON c.singleton=1
    WHERE c.enabled AND j.job_name='event_resign' AND j.phase IN ('queued','active')";
pub(crate) const CANDIDATES: &str = "SELECT e.stream_ordering AS position,e.event_id,e.room_id,r.room_version AS version,e.sender,e.received_ts,
    CASE WHEN NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed AND e.original_json IS NULL THEN e.json END AS body
    FROM events e JOIN rooms r ON r.room_id=e.room_id WHERE e.stream_ordering";
#[cfg(feature = "mysql")]
pub(crate) const MYSQL_CANDIDATES: &str = "SELECT e.stream_ordering AS position,CONVERT(e.event_id USING utf8mb4) AS event_id,CONVERT(r.room_id USING utf8mb4) AS room_id,r.room_version AS version,CONVERT(e.sender USING utf8mb4) AS sender,e.received_ts,
    CASE WHEN NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed AND e.original_json IS NULL THEN e.json END AS body
    FROM events e JOIN rooms r ON r.id=e.room_pk WHERE e.stream_ordering";

macro_rules! resign_store {
    ($store:ident,$driver:ident,$read:ident,$write:ident,$select:ident,$key:literal,$lock:literal) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::EventResignStore for $store {
            async fn enqueue_event_resign(
                &self,
                selection: &crate::ResignSelection,
            ) -> crate::Result<bool> {
                let mut tx = self.$write.begin().await?;
                sqlx::query("UPDATE background_control SET enabled=enabled WHERE singleton=1")
                    .execute(&mut *tx)
                    .await?;
                let mut update = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    crate::event_resign::QUEUE,
                );
                update
                    .push_bind(crate::now_ts())
                    .push(" WHERE job_name='event_resign' AND phase IN ('idle','failed','complete')");
                let changed = update.build().execute(&mut *tx).await?.rows_affected() == 1;
                if changed {
                    let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(
                        "UPDATE event_resign_plan SET selection=",
                    );
                    q.push_bind(serde_json::to_string(selection)?)
                        .push(" WHERE singleton=1");
                    q.build().execute(&mut *tx).await?;
                }
                tx.commit().await?;
                Ok(changed)
            }

            async fn resign_selection(&self) -> crate::Result<Option<crate::ResignSelection>> {
                let json: Option<String> =
                    sqlx::query_scalar("SELECT selection FROM event_resign_plan WHERE singleton=1")
                        .fetch_one(&self.$read)
                        .await?;
                json.map(|s| serde_json::from_str(&s))
                    .transpose()
                    .map_err(Into::into)
            }

            async fn event_resign_step(
                &self,
                server: &ruma::ServerName,
                active: &asaroton_core::SigningKey,
            ) -> crate::Result<bool> {
                use crate::event_resign::{Candidate, Decision, HistoricalKey};
                let pending: bool = sqlx::query_scalar(crate::event_resign::PENDING)
                    .fetch_one(&self.$read).await?;
                if !pending {
                    return Ok(false);
                }
                let mut tx = self.$write.begin().await?;
                sqlx::query("UPDATE background_control SET enabled=enabled WHERE singleton=1")
                    .execute(&mut *tx)
                    .await?;
                let job: Option<(String, i64, i64)> = sqlx::query_as(crate::event_resign::BATCH)
                    .fetch_optional(&mut *tx).await?;
                let Some((phase, cursor, end)) = job else {
                    tx.rollback().await?;
                    return Ok(false);
                };
                let begin = std::time::Instant::now();
                let plan: String =
                    sqlx::query_scalar("SELECT selection FROM event_resign_plan WHERE singleton=1")
                        .fetch_one(&mut *tx)
                        .await?;
                let plan: crate::ResignSelection = serde_json::from_str(&plan)?;
                let mut verify = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "SELECT created_ts FROM server_signing_keys WHERE expired_ts IS NULL AND key_id=",
                );
                verify
                    .push_bind(active.key_id().as_str())
                    .push($lock);
                let current: Option<i64> = verify.build_query_scalar().fetch_optional(&mut *tx).await?;
                if current.is_none() || plan.new_key_id != active.key_id().as_str() {
                    sqlx::query("UPDATE background_jobs SET phase='failed',
                        failure='The active signing key changed. Start a new rotation job.'
                        WHERE job_name='event_resign'")
                        .execute(&mut *tx).await?;
                    tx.commit().await?;
                    return Ok(true);
                }
                let trusted: Vec<HistoricalKey> = sqlx::query_as(concat!(
                    "SELECT ", $key, " AS key_id,seed_b64,expired_ts
                     FROM server_signing_keys WHERE expired_ts IS NOT NULL"))
                    .fetch_all(&mut *tx).await?;
                let verifiers = trusted
                    .into_iter()
                    .filter(|k| plan.old_key_ids.contains(&k.key_id))
                    .map(HistoricalKey::verifier)
                    .collect::<crate::Result<Vec<_>>>()?;
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    crate::event_resign::$select,
                );
                query
                    .push(if phase == "queued" { ">=" } else { ">" })
                    .push_bind(cursor)
                    .push(" AND e.stream_ordering<=")
                    .push_bind(end)
                    .push(" ORDER BY e.stream_ordering LIMIT 32")
                    .push($lock);
                let rows: Vec<Candidate> = query.build_query_as().fetch_all(&mut *tx).await?;
                let mut repaired = 0_i64;
                let mut mismatches = 0_i64;
                for row in &rows {
                    match row.consider(server, active, &verifiers, plan.before_ts) {
                        Decision::Add(body) => {
                            let mut write = sqlx::QueryBuilder::<sqlx::$driver>::new(
                                "UPDATE events SET json=",
                            );
                            write
                                .push_bind(body)
                                .push(" WHERE stream_ordering=")
                                .push_bind(row.position);
                            write.build().execute(&mut *tx).await?;
                            repaired += 1;
                        }
                        Decision::Unverified => mismatches += 1,
                        Decision::Skip => (),
                    }
                }
                let last = rows.last().map_or(cursor, |r| r.position);
                let done = rows.len() < 32 || last >= end;
                let elapsed = i64::try_from(begin.elapsed().as_millis())
                    .unwrap_or(i64::MAX)
                    .max(1);
                let mut record = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "UPDATE background_jobs SET phase=",
                );
                record
                    .push_bind(if done { "complete" } else { "active" })
                    .push(",cursor_pos=")
                    .push_bind(last)
                    .push(",item_count=item_count+")
                    .push_bind(i64::try_from(rows.len()).unwrap_or(32))
                    .push(",elapsed_ms=elapsed_ms+")
                    .push_bind(elapsed)
                    .push(",mismatches=mismatches+")
                    .push_bind(mismatches)
                    .push(",repaired=repaired+")
                    .push_bind(repaired)
                    .push(" WHERE job_name='event_resign'");
                record.build().execute(&mut *tx).await?;
                tx.commit().await?;
                Ok(true)
            }
        }
    };
}
pub(crate) use resign_store;

#[cfg(test)]
mod tests {
    use super::*;
    use ruma::{RoomVersionId, server_name};
    use serde_json::json;

    #[test]
    fn only_a_verified_local_original_acquires_one_additional_signature() {
        let local = server_name!("origin.test");
        let retired = SigningKey::generate("old").unwrap();
        let current = SigningKey::generate("new").unwrap();
        let other_server = server_name!("elsewhere.test");
        let other_key = SigningKey::generate("other").unwrap();
        let [historical, ended_before] = [100, 99].map(|expired_ts| {
            [Verifier {
                id: retired.key_id().to_string(),
                public: retired.public_key(),
                expired_ts,
            }]
        });
        for version in [RoomVersionId::V1, RoomVersionId::V11, RoomVersionId::V12] {
            let rules = room_version::rules(&version).unwrap();
            let room = if version == RoomVersionId::V12 {
                "!abcdefgh"
            } else {
                "!r:origin.test"
            };
            let mut raw = canonical::from_json_value(json!({
                "room_id":room, "sender":"@operator:origin.test",
                "type":"m.room.message","content":{"msgtype":"m.text","body":"same text"},
                "origin_server_ts":100,"depth":3,"prev_events":[],"auth_events":[]
            }))
            .unwrap();
            if version == RoomVersionId::V1 {
                raw.insert("event_id".into(), "$one:origin.test".into());
            }
            retired
                .hash_and_sign_event(local, &mut raw, &rules)
                .unwrap();
            // A prior countersignature from another server must survive the local rotation.
            other_key
                .sign_event(other_server, &mut raw, &rules)
                .unwrap();
            let pdu = Pdu::from_canonical(raw.clone(), &rules).unwrap();
            let mut row = Candidate {
                position: 1,
                event_id: pdu.event_id().to_string(),
                room_id: pdu.room_id().to_string(),
                version: version.to_string(),
                sender: pdu.sender().to_string(),
                received_ts: 100,
                body: Some(canonical::to_string(&raw)),
            };
            assert!(matches!(
                row.consider(local, &current, &historical, Some(100)),
                Decision::Skip
            ));
            assert!(matches!(
                row.consider(local, &current, &ended_before, None),
                Decision::Unverified
            ));
            let Decision::Add(signed) = row.consider(local, &current, &historical, Some(101))
            else {
                panic!("no rotation for {version}");
            };
            row.body = Some(signed);
            assert!(matches!(
                row.consider(local, &current, &historical, None),
                Decision::Skip
            ));
            let mut object = canonical::from_str(row.body.as_ref().unwrap()).unwrap();
            let keys = object
                .get_mut("signatures")
                .unwrap()
                .as_object_mut()
                .unwrap()
                .get_mut(local.as_str())
                .unwrap()
                .as_object_mut()
                .unwrap();
            assert!(keys.remove(current.key_id().as_str()).is_some());
            assert_eq!(object, raw);
            let mut changed = raw.clone();
            changed
                .get_mut("content")
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert("body".into(), "altered".into());
            row.body = Some(canonical::to_string(&changed));
            assert!(matches!(
                row.consider(local, &current, &historical, None),
                Decision::Unverified
            ));
            let mut changed = raw.clone();
            changed
                .get_mut("signatures")
                .unwrap()
                .as_object_mut()
                .unwrap()
                .get_mut(local.as_str())
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert(retired.key_id().to_string(), "AA".into());
            row.body = Some(canonical::to_string(&changed));
            assert!(matches!(
                row.consider(local, &current, &historical, None),
                Decision::Unverified
            ));
            row.body = Some(canonical::to_string(&raw));
            row.event_id = "$different:origin.test".into();
            assert!(matches!(
                row.consider(local, &current, &historical, None),
                Decision::Unverified
            ));
            row.sender = "@else:remote.test".into();
            assert!(matches!(
                row.consider(local, &current, &historical, None),
                Decision::Skip
            ));
        }
    }
}
