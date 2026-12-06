//! Receipt EDUs can contain event IDs and thread roots from multiple rooms.

use serde_json::Value;
use std::collections::HashSet;

pub(crate) fn receipt_targets(receipts: &Value) -> Vec<&str> {
    let mut ids = Vec::new();
    if let Some(types) = receipts.as_object() {
        for users in types.values().filter_map(Value::as_object) {
            for receipt in users.values() {
                ids.extend(receipt.pointer("/data/thread_id").and_then(Value::as_str));
                if let Some(targets) = receipt.get("event_ids").and_then(Value::as_array) {
                    ids.extend(targets.iter().filter_map(Value::as_str));
                }
            }
        }
    }
    ids
}

pub(crate) fn remove_receipts(receipts: &mut Value, deleted: &HashSet<String>) {
    if let Some(types) = receipts.as_object_mut() {
        types.retain(|_, users| {
            let Some(users) = users.as_object_mut() else {
                return true;
            };
            users.retain(|_, receipt| {
                if receipt
                    .pointer("/data/thread_id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| deleted.contains(id))
                {
                    return false;
                }
                let Some(ids) = receipt.get_mut("event_ids").and_then(Value::as_array_mut) else {
                    return true;
                };
                ids.retain(|v| !v.as_str().is_some_and(|id| deleted.contains(id)));
                !ids.is_empty()
            });
            !users.is_empty()
        });
    }
}
