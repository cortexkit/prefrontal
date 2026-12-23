use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::manager::store::{BoardIdleTransition, ManagerStoreError};
use rusqlite::{params, Connection, OptionalExtension};

type IdleState = (bool, Option<i64>);

fn idle_state(conn: &Connection, session_id: &str) -> rusqlite::Result<Option<IdleState>> {
    conn.query_row(
        "SELECT last_observed_idle, last_busy_transition_ms
           FROM board_enforcement_state WHERE session_id = ?1",
        [session_id],
        |row| Ok((row.get::<_, i64>(0)? != 0, row.get(1)?)),
    )
    .optional()
}

impl AlfonsoCoreStore {
    pub(crate) fn observe_board_idle_pooled(
        &self,
        session_id: &str,
        is_idle: bool,
        observed_at: i64,
    ) -> Result<Option<BoardIdleTransition>, ManagerStoreError> {
        let err = |error: CoreStoreError| ManagerStoreError(error.to_string());
        if self
            .with_read(|conn| idle_state(conn, session_id))
            .map_err(err)?
            .is_some_and(|(was_idle, _)| was_idle == is_idle)
        {
            return Ok(None);
        }
        self.observe_board_idle_with_writer(session_id, is_idle, observed_at)
    }

    pub(crate) fn observe_board_idle_with_writer(
        &self,
        session_id: &str,
        is_idle: bool,
        observed_at: i64,
    ) -> Result<Option<BoardIdleTransition>, ManagerStoreError> {
        self.with_board_input(|conn| {
            // Another observer may have applied the transition after the pooled
            // read. Revalidate under the writer before advancing its timestamps.
            let existing = idle_state(conn, session_id)?;
            let Some((was_idle, last_busy)) = existing else {
                conn.execute(
                    "INSERT INTO board_enforcement_state (session_id, last_observed_idle)
                     VALUES (?1, ?2)",
                    params![session_id, is_idle],
                )?;
                return Ok(None);
            };
            if was_idle == is_idle {
                return Ok(None);
            }
            if !is_idle {
                conn.execute(
                    "UPDATE board_enforcement_state
                        SET last_observed_idle = 0, last_busy_transition_ms = ?2
                      WHERE session_id = ?1",
                    params![session_id, observed_at],
                )?;
                return Ok(None);
            }
            conn.execute(
                "UPDATE board_enforcement_state
                    SET last_observed_idle = 1,
                        previous_idle_transition_ms = last_idle_transition_ms,
                        last_idle_transition_ms = ?2
                  WHERE session_id = ?1",
                params![session_id, observed_at],
            )?;
            // A turn starts at the busy flip; quiet time between two idle
            // observations must not inflate the duration of the next turn.
            Ok(Some(BoardIdleTransition {
                previous_idle_at: last_busy,
                idle_at: observed_at,
            }))
        })
        .map_err(|error| ManagerStoreError(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    fn store() -> Arc<AlfonsoCoreStore> {
        let scratch = crate::ScratchDir::new("board-idle-reader");
        Arc::new(
            crate::open_migrated_for_tests(&crate::dev_descriptor(
                "board-idle-reader",
                scratch.path().join("core.db").to_string_lossy(),
            ))
            .unwrap()
            .with_test_scratch(scratch),
        )
    }

    #[test]
    fn unchanged_board_idle_observation_does_not_wait_for_writer() {
        let store = store();
        store.observe_board_idle("session", false, 10).unwrap();
        let held = store.hold_writer_for_test("board-idle-reader");
        let result = std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let store = store.clone();
            scope.spawn(move || {
                tx.send(store.observe_board_idle("session", false, 20))
                    .unwrap()
            });
            let result = rx.recv_timeout(Duration::from_secs(2));
            drop(held);
            result.expect("unchanged observation waited for the writer")
        });
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn idle_transitions_keep_the_busy_anchor_and_ignore_duplicate_samples() {
        let store = store();
        assert!(store
            .observe_board_idle("session", true, 10)
            .unwrap()
            .is_none());
        assert!(store
            .observe_board_idle("session", false, 20)
            .unwrap()
            .is_none());
        let transition = store
            .observe_board_idle("session", true, 30)
            .unwrap()
            .unwrap();
        assert_eq!(transition.previous_idle_at, Some(20));
        assert_eq!(transition.idle_at, 30);
        assert!(store
            .observe_board_idle("session", true, 40)
            .unwrap()
            .is_none());
        assert_eq!(store.with_read(|conn| conn.query_row(
            "SELECT last_idle_transition_ms FROM board_enforcement_state WHERE session_id='session'",
            [], |row| row.get::<_, i64>(0),
        )).unwrap(), 30);
    }
}
