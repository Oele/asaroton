//! Values that a database keeps besides the event or the row itself, worked out from it here.

use serde_json::Value as Json;

use super::{Row, Value, tables::Column, tables::Kind};
use crate::Result;

pub(super) struct Derived {
    pub(super) columns: &'static [Column],
    pub(super) of: fn(&Fields<'_>) -> Result<Vec<Value>>,
}

/// A row with the names of its columns.
pub(super) struct Fields<'a> {
    pub(super) columns: &'static [Column],
    pub(super) row: &'a Row,
}

impl Fields<'_> {
    fn get(&self, name: &str) -> &Value {
        self.columns
            .iter()
            .position(|column| column.name == name)
            .and_then(|at| self.row.get(at))
            .unwrap_or(&Value::Null)
    }

    fn text(&self, name: &str) -> Option<&str> {
        match self.get(name) {
            Value::Text(text) => Some(text),
            _ => None,
        }
    }

    fn flag(&self, name: &str) -> bool {
        matches!(self.get(name), Value::Bool(true))
    }
}

const fn column(name: &'static str, kind: Kind) -> Column {
    Column { name, kind }
}

fn optional(text: Option<String>) -> Value {
    text.map_or(Value::Null, Value::Text)
}

pub(super) static POSTGRES_EVENT: Derived = Derived {
    columns: &[
        column("rel_target", Kind::Text),
        column("rel_type", Kind::Text),
        column("search_text", Kind::Text),
    ],
    of: |event| {
        // An event that is rejected or redacted is in neither index.
        let json = event
            .text("json")
            .filter(|_| !event.flag("rejected") && event.text("original_json").is_none());
        let (target, kind) = json.and_then(crate::postgres::relation_of_json).unzip();
        let text = json.and_then(crate::postgres::search_text_of_json);
        Ok(vec![optional(target), optional(kind), optional(text)])
    },
};

#[cfg(feature = "mysql")]
pub(super) static MYSQL_EVENT: Derived = Derived {
    columns: &[
        column("rel_target", Kind::Text),
        column("rel_type", Kind::Text),
        column("search_terms", Kind::Text),
        column("search_msgtype", Kind::Text),
        column("search_url", Kind::Bool),
        column("search_link", Kind::Bool),
    ],
    of: |event| {
        let json = event
            .text("json")
            .filter(|_| event.text("original_json").is_none());
        let (target, kind) = match json {
            Some(json) => crate::mysql::relation_of_json(json)?.unzip(),
            None => (None, None),
        };
        let mut out = vec![optional(target), optional(kind)];
        let indexed = match json {
            Some(json) if !event.flag("rejected") && !event.flag("soft_failed") => {
                crate::mysql::search_document(event.text("event_type").unwrap_or_default(), json)?
            }
            _ => None,
        };
        match indexed {
            Some(document) => out.extend([
                Value::Text(document.terms),
                optional(document.msgtype),
                Value::Bool(document.has_url),
                Value::Bool(document.has_link),
            ]),
            None => out.extend([Value::Null, Value::Null, Value::Null, Value::Null]),
        }
        Ok(out)
    },
};
/// Never used: without the feature there is no `MySQL` to write to.
#[cfg(not(feature = "mysql"))]
pub(super) static MYSQL_EVENT: Derived = Derived {
    columns: &[],
    of: |_| Ok(Vec::new()),
};

/// A queued typing or presence update carries the subject that a newer one replaces.
pub(super) static OUTBOX: Derived = Derived {
    columns: &[
        column("edu_type", Kind::Text),
        column("replacement_key", Kind::Text),
    ],
    of: |item| {
        let Value::Json(edu) = item.get("edu_json") else {
            return Ok(vec![Value::Null, Value::Null]);
        };
        let edu: Json = serde_json::from_str(edu)?;
        let subject = replacement_subject(&edu)
            .map(|subject| serde_json::to_string(&subject))
            .transpose()?;
        let kind = edu.get("edu_type").and_then(Json::as_str);
        Ok(vec![optional(kind.map(str::to_owned)), optional(subject)])
    },
};

/// The same rule as in the federation stores of `SQLite` and `MySQL`.
fn replacement_subject(edu: &Json) -> Option<Vec<&str>> {
    let content = edu.get("content")?;
    match edu.get("edu_type")?.as_str()? {
        kind @ "m.typing" => Some(vec![
            kind,
            content.get("room_id")?.as_str()?,
            content.get("user_id")?.as_str()?,
        ]),
        kind @ "m.presence" => {
            let [update] = content.get("push")?.as_array()?.as_slice() else {
                return None;
            };
            Some(vec![kind, update.get("user_id")?.as_str()?])
        }
        _ => None,
    }
}
