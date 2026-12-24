//! Record admitted knowhow calls for local search evaluation.

use prefrontal_core_store::{knowhow_recording::Event, AlfonsoCoreStore, CoreStoreError};
use serde_json::Value;

const RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

/// Record the supplied argument before dispatch, without inspecting the reply.
/// The caller supplies the transport's session ref.
pub fn record_admitted(
    store: &AlfonsoCoreStore,
    session_ref: &str,
    operation: &str,
    params: &Value,
) {
    if session_ref.trim().is_empty() {
        return;
    }
    let argument = |name| {
        params
            .get(name)
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
    };
    let event = match operation {
        "search" => argument("query").map(Event::Search),
        "get" => argument("id").map(Event::Get),
        _ => None,
    };
    if let Some(event) = event {
        // The store error is deliberately not included in reply or log output.
        let _ = store.knowhow_append_recording(session_ref, crate::clock::now_ms(), event);
    }
}

pub fn prune_expired(store: &AlfonsoCoreStore, now_ms: i64) -> Result<usize, CoreStoreError> {
    store.knowhow_prune_recordings_before(now_ms.saturating_sub(RETENTION_MS))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_test_support::ScratchDir;
    use rusqlite::{Connection, OpenFlags};

    #[test]
    fn prunes_recordings_strictly_older_than_thirty_days() {
        let scratch = ScratchDir::new("knowhow-recording-retention");
        let path = scratch.path().join("store.sqlite");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "knowhow-recording-retention",
            path.to_string_lossy(),
        );
        let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
        let now = 2_592_001_000;
        for (time, event) in [
            (999, Event::Search("expired")),
            (1_000, Event::Search("at cutoff")),
            (1_001, Event::Get("recent")),
        ] {
            store.knowhow_append_recording("s1", time, event).unwrap();
        }
        assert_eq!(prune_expired(&store, now).unwrap(), 1);
        let reader = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let remaining: Vec<String> = reader
            .prepare("SELECT value FROM knowhow_recording ORDER BY seq")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(remaining, ["at cutoff", "recent"]);
    }
}
