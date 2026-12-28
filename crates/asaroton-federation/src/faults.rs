//! Local failures on demand, for the lab (`scripts/localfailuretest.py`): in debug builds,
//! and only with `ASAROTON_TEST_LOCAL_FAILURES` set in the server's environment. Release
//! builds have none of it.
//!
//! An incoming event whose content has `"asaroton_test_fail_locally": N`, or an EDU that has
//! it anywhere (in the content of a to-device message, say), then fails with a store error
//! the first N times it is taken in, as if the database had not answered in time: the event
//! when it is processed (also when it was fetched as a missing prev event), the EDU before it
//! is applied. With `"asaroton_test_panic": true` it panics there instead.

/// The environment variable that switches it on.
pub(crate) const ENV: &str = "ASAROTON_TEST_LOCAL_FAILURES";

#[cfg(debug_assertions)]
mod on {
    use std::sync::LazyLock;

    use dashmap::DashMap;
    use serde_json::Value;

    use super::ENV;
    use crate::Error;

    const MARKER: &str = "asaroton_test_fail_locally";
    const PANIC: &str = "asaroton_test_panic";

    /// How often each event or EDU has failed so far; `None` when switched off.
    static FAILED: LazyLock<Option<DashMap<String, u64>>> =
        LazyLock::new(|| std::env::var_os(ENV).is_some().then(DashMap::new));

    /// Says in the log that failures are made on purpose, when they are.
    pub(crate) fn announce() {
        if FAILED.is_some() {
            tracing::warn!(
                "{ENV} is set: events and EDUs marked with \"{MARKER}\" fail with a local error"
            );
        }
    }

    /// The number of failures `json` asks for, wherever in it the marker is.
    fn wanted(json: &Value) -> Option<u64> {
        match json {
            Value::Object(map) => map
                .get(MARKER)
                .and_then(Value::as_u64)
                .or_else(|| map.values().find_map(wanted)),
            Value::Array(items) => items.iter().find_map(wanted),
            _ => None,
        }
    }

    /// A made-up local error for the event or EDU `key` whose JSON is `json`, when it carries
    /// the marker and has not failed as often as that asks for.
    pub(crate) fn injected(key: &str, json: &str) -> Option<Error> {
        let failed = FAILED.as_ref()?;
        assert!(!json.contains(PANIC), "a panic made on purpose ({ENV})");
        if !json.contains(MARKER) {
            return None;
        }
        let wanted = wanted(&serde_json::from_str(json).ok()?)?;
        let mut count = failed.entry(key.to_owned()).or_insert(0);
        if *count >= wanted {
            return None;
        }
        *count += 1;
        Some(Error::Store(asaroton_store::Error::Interrupted(format!(
            "local failure {}/{wanted} made on purpose ({ENV})",
            *count
        ))))
    }

    #[cfg(test)]
    mod tests {
        use serde_json::json;

        #[test]
        fn the_marker_is_found_wherever_it_is() {
            assert_eq!(
                super::wanted(&json!({"asaroton_test_fail_locally": 2})),
                Some(2)
            );
            let edu = json!({"edu_type": "m.direct_to_device", "content": {"messages": {
                "@a:x": {"*": {"body": "hi", "asaroton_test_fail_locally": 1}}}}});
            assert_eq!(super::wanted(&edu), Some(1));
            assert_eq!(
                super::wanted(&json!({"body": "asaroton_test_fail_locally"})),
                None
            );
        }
    }
}

#[cfg(debug_assertions)]
pub(crate) use on::{announce, injected};

/// Says in the log that failures are made on purpose, when they are.
#[cfg(not(debug_assertions))]
pub(crate) fn announce() {
    if std::env::var_os(ENV).is_some() {
        tracing::warn!("{ENV} is set, and ignored: this is a release build");
    }
}

/// A made-up local error for the event or EDU `key` whose JSON is `json`, when it carries the
/// marker and has not failed as often as that asks for. Never in a release build.
#[cfg(not(debug_assertions))]
pub(crate) fn injected(_key: &str, _json: &str) -> Option<crate::Error> {
    None
}
