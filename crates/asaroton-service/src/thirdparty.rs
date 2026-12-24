//! Third-party network lookups, answered by the appservices that bridge those networks.

use serde_json::{Map, Value, json};

use crate::{Error, Result, Services, appservice::Appservice};

impl Services {
    /// All protocols known to any appservice, with the instances of every appservice merged.
    pub async fn thirdparty_protocols(&self) -> Result<Value> {
        self.merged_protocols(None).await.map(Value::Object)
    }

    /// One protocol's definition.
    pub async fn thirdparty_protocol(&self, name: &str) -> Result<Value> {
        let mut protocols = self.merged_protocols(Some(name)).await?;
        protocols
            .remove(name)
            .ok_or_else(|| Error::not_found("Unknown protocol"))
    }

    /// Every protocol, or the one with this name.
    async fn merged_protocols(&self, wanted: Option<&str>) -> Result<Map<String, Value>> {
        let (mut names, mut asked) = (Vec::new(), Vec::new());
        for appservice in self.appservices.all() {
            for name in &appservice.protocols {
                if wanted.is_none_or(|wanted| wanted == name) {
                    names.push((name, appservice));
                    asked.push((
                        appservice.id.as_str(),
                        format!("protocol/{}", urlencode(name)),
                    ));
                }
            }
        }
        let answers = self.thirdparty_answers(asked, &[]).await?;
        let mut out = Map::new();
        for ((name, appservice), answer) in names.into_iter().zip(answers) {
            if let Some(protocol) = answer {
                merge_protocol(&mut out, name, protocol, appservice);
            }
        }
        Ok(out)
    }

    /// Locations or users (`kind`) matching `fields`, from every appservice bridging
    /// `protocol` (or every appservice when no protocol is named).
    pub async fn thirdparty_lookup(
        &self,
        kind: &str,
        protocol: Option<&str>,
        fields: &[(String, String)],
    ) -> Result<Vec<Value>> {
        let path = match protocol {
            Some(p) => format!("{kind}/{}", urlencode(p)),
            None => kind.to_owned(),
        };
        let bridges = |a: &Appservice| match protocol {
            Some(protocol) => a.protocols.iter().any(|name| name == protocol),
            None => !a.protocols.is_empty(),
        };
        let appservices = self.appservices.all().iter();
        let asked = appservices
            .filter(|a| bridges(a))
            .map(|a| (a.id.as_str(), path.clone()))
            .collect();
        let answers = self.thirdparty_answers(asked, fields).await?;
        let found = answers
            .into_iter()
            .flatten()
            .filter_map(|answer| match answer {
                Value::Array(items) => Some(items),
                _ => None,
            });
        Ok(found.flatten().filter(Value::is_object).collect())
    }

    /// What each appservice says at its path, `None` when it does not know or fails. One that
    /// fails does not keep the answers of the others from the client: only when nobody has an
    /// answer is that an error.
    async fn thirdparty_answers(
        &self,
        asked: Vec<(&str, String)>,
        fields: &[(String, String)],
    ) -> Result<Vec<Option<Value>>> {
        let federation = self.federation();
        let federation = &federation;
        let answers = asked.into_iter().map(async |(appservice, path)| {
            let answer = federation.appservice_thirdparty(appservice, &path, fields);
            answer.await.inspect_err(|error| {
                tracing::warn!(%appservice, path, %error, "a third-party lookup failed");
            })
        });
        let mut failure = None;
        let answers: Vec<_> = futures::future::join_all(answers)
            .await
            .into_iter()
            .map(|answer| {
                answer.unwrap_or_else(|error| {
                    failure.get_or_insert(error);
                    None
                })
            })
            .collect();
        match failure {
            Some(error) if answers.iter().all(Option::is_none) => Err(error),
            _ => Ok(answers),
        }
    }
}

/// Merge one appservice's view of a protocol into the combined map: the first answer
/// defines the fields, later ones add their instances. An instance also gets the name that its
/// network has on this server.
fn merge_protocol(out: &mut Map<String, Value>, name: &str, p: Value, from: &Appservice) {
    let Value::Object(mut p) = p else {
        return;
    };
    let mut instances = match p.remove("instances") {
        Some(Value::Array(i)) => i,
        _ => Vec::new(),
    };
    for instance in &mut instances {
        if let Some(network) = instance.get("network_id").and_then(Value::as_str) {
            instance["instance_id"] = json!(from.instance_id(network));
        }
    }
    match out.get_mut(name) {
        Some(Value::Object(existing)) => {
            if let Some(Value::Array(all)) = existing.get_mut("instances") {
                all.extend(instances);
            }
        }
        _ => {
            p.insert("instances".into(), json!(instances));
            out.insert(name.to_owned(), Value::Object(p));
        }
    }
}

fn urlencode(s: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}
