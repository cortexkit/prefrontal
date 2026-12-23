//! Local storage for private knowhow evaluation inputs.

use rusqlite::params;

use crate::{AlfonsoCoreStore, CoreStoreError};

pub enum Event<'a> {
    Search(&'a str),
    Get(&'a str),
}

impl AlfonsoCoreStore {
    pub fn knowhow_append_recording(
        &self,
        session_ref: &str,
        recorded_at_ms: i64,
        event: Event<'_>,
    ) -> Result<(), CoreStoreError> {
        let (kind, value) = match event {
            Event::Search(query) => ("search", query),
            Event::Get(id) => ("get", id),
        };
        // Recording an attempt must not change whether the operation itself
        // can be retried. A retry arriving on the route is another attempt.
        crate::request::without_tracking(|| {
            self.with_conn(|conn| {
                conn.prepare_cached(
                    "INSERT INTO knowhow_recording (session_ref, recorded_at_ms, kind, value)
                     VALUES (?1, ?2, ?3, ?4)",
                )?
                .execute(params![session_ref, recorded_at_ms, kind, value])?;
                Ok(())
            })
        })
    }

    pub fn knowhow_prune_recordings_before(&self, cutoff_ms: i64) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare_cached("DELETE FROM knowhow_recording WHERE recorded_at_ms < ?1")?
                .execute([cutoff_ms])
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::{self, tests::ready};

    #[test]
    fn append_keeps_request_retry_safe_and_orders_equal_timestamps() {
        let scratch = crate::ScratchDir::new("knowhow-recording-store");
        let descriptor = crate::dev_descriptor(
            "knowhow-recording-store",
            scratch.path().join("store.sqlite").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let changes = store.change_feed().subscribe(None);

        ready(request::scope(async {
            for (session, event) in [
                ("s1", Event::Search("search text")),
                ("s2", Event::Get("different session")),
                ("s1", Event::Get("selected id")),
            ] {
                store.knowhow_append_recording(session, 123, event).unwrap();
                assert!(
                    request::can_retry(),
                    "recording changed the request's retry window"
                );
            }
        }));
        assert!(changes.take().is_none(), "recording published a change");
        let values: Vec<String> = store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT value FROM knowhow_recording WHERE session_ref = 's1' ORDER BY seq",
                )?
                .query_map([], |row| row.get(0))?
                .collect()
            })
            .unwrap();
        assert_eq!(values, ["search text", "selected id"]);
    }
}
