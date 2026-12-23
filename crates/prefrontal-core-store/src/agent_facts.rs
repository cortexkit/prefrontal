//! Stored board transition timestamps and work counts for agent.facts.
//! These queries never reserve a wake or advance a timestamp.
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension};

const QUEUED_DELIVERIES_SQL: &str = "SELECT count(*) FROM agent_delivery WHERE agent_id=?1 AND state='accepted_queued' AND bounced_at_ms IS NULL";

#[derive(Debug, PartialEq, Eq)]
pub struct BoardObservation {
    pub last_busy_transition_at: Option<i64>,
    pub last_idle_transition_at: Option<i64>,
    pub last_staleness_wake_at: Option<i64>,
}
impl AlfonsoCoreStore {
    pub fn facts_board_last_update(&self, agent: &str) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT max(at) FROM (
                    SELECT updated_at AS at FROM board_block WHERE agent=?1
                    UNION ALL SELECT updated_at FROM board_lane WHERE agent=?1
                    UNION ALL SELECT at FROM board_held_post WHERE agent=?1
                    UNION ALL SELECT written_at FROM board_request_receipt WHERE agent=?1
                 )",
                params![agent],
                |row| row.get(0),
            )
        })
    }

    pub fn facts_last_nudge(&self, session: &str) -> Result<Option<(String, i64)>, CoreStoreError> {
        self.with_conn(|conn| conn.query_row(
            "SELECT kind,at FROM (
              SELECT 'board_staleness' AS kind,last_staleness_wake_at AS at FROM board_enforcement_state WHERE session_id=?1
              UNION ALL SELECT 'board_rung2',last_rung2_nudge_at FROM board_enforcement_state WHERE session_id=?1
              UNION ALL SELECT 'reasoning_stop',claimed_at FROM reasoning_stop_nudge_claim WHERE session_id=?1
              UNION ALL SELECT 'resume',resume_nudged_at FROM manager_task WHERE session_id=?1
            ) WHERE at IS NOT NULL ORDER BY at DESC,kind LIMIT 1",
            params![session], |row| Ok((row.get(0)?, row.get(1)?))
        ).optional())
    }

    pub fn facts_queued_deliveries(&self, agent: &str) -> Result<i64, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(QUEUED_DELIVERIES_SQL, params![agent], |row| row.get(0))
        })
    }
    pub fn facts_answered_undelivered(&self, session: &str) -> Result<i64, CoreStoreError> {
        self.with_conn(|conn| conn.query_row("SELECT count(*) FROM ask_requests WHERE asker_session_id=?1 AND answered_at IS NOT NULL AND consumed_at IS NULL AND canceled_at IS NULL", params![session], |row| row.get(0)))
    }

    pub fn facts_claimed_item_count(&self, session: &str) -> Result<i64, CoreStoreError> {
        self.with_conn(|conn| conn.query_row("SELECT count(*) FROM work_items WHERE claimed_by=?1 AND status NOT IN ('done','cancelled')", params![session], |row| row.get(0)))
    }

    pub fn facts_board_observation(
        &self,
        session: &str,
    ) -> Result<Option<BoardObservation>, CoreStoreError> {
        self.with_conn(|conn| conn.query_row(
            "SELECT last_busy_transition_ms,last_idle_transition_ms,last_staleness_wake_at FROM board_enforcement_state WHERE session_id=?1",
            params![session], |row| Ok(BoardObservation {last_busy_transition_at: row.get(0)?, last_idle_transition_at: row.get(1)?, last_staleness_wake_at: row.get(2)?})
        ).optional())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::store::ManagerTaskStore;

    fn queued_delivery_fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new("facts-queued-deliveries");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "facts-queued-deliveries",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_board_write_for_test(|conn| {
                for agent in ["a", "b", "empty"] {
                    conn.execute(
                        "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                         VALUES (?1,?1,'tag','assistant',0,0)",
                        [agent],
                    )?;
                }
                for (agent, id, state, disposition, order) in [
                    ("a", "queued", "accepted_queued", Some("queued"), Some(1)),
                    ("a", "expired", "accepted_queued", Some("queued"), Some(2)),
                    ("a", "bounced", "accepted_queued", Some("queued"), Some(3)),
                    ("a", "delivered", "accepted_delivered", Some("delivered"), Some(4)),
                    ("a", "prepared", "prepared", None, None),
                    ("b", "queued", "accepted_queued", Some("queued"), Some(1)),
                ] {
                    conn.execute(
                        "INSERT INTO agent_delivery(
                            agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                            state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms
                         ) VALUES (?1,?2,?3,x'00','normal',?4,?5,?6,
                            CASE WHEN ?4='accepted_queued' THEN 1 ELSE NULL END,
                            CASE WHEN ?4='accepted_queued' THEN 2 ELSE NULL END)",
                        params![agent, id, "a".repeat(64), state, disposition, order],
                    )?;
                }
                conn.execute(
                    "UPDATE agent_delivery SET bounced_at_ms=3,failure_reason='delivery_ttl_expired'
                     WHERE agent_id='a' AND delivery_id='bounced'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        (dir, store)
    }

    #[test]
    fn facts_queued_deliveries_preserves_count_with_exact_partial_index() {
        let (_dir, store) = queued_delivery_fixture();
        // Expiry alone does not remove a delivery from the queued count; bouncing does.
        for (agent, expected) in [("a", 2), ("b", 1), ("empty", 0), ("missing", 0)] {
            assert_eq!(store.facts_queued_deliveries(agent).unwrap(), expected);
            store
                .with_read(|conn| {
                    let plan = conn
                        .prepare(&format!("EXPLAIN QUERY PLAN {QUEUED_DELIVERIES_SQL}"))?
                        .query_map([agent], |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    assert_eq!(plan.len(), 1, "{plan:?}");
                    assert!(
                        plan[0].contains("SEARCH agent_delivery USING INDEX agent_delivery_queued_unbounced_agent_idx (agent_id=?)"),
                        "{plan:?}"
                    );
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    fn facts_queued_deliveries_reads_committed_state_off_writer_gate() {
        let (_dir, store) = queued_delivery_fixture();
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let result = store
                .with_conn(|conn| {
                    conn.execute_batch(
                        "BEGIN IMMEDIATE;
                        UPDATE agent_delivery SET bounced_at_ms=3,failure_reason='delivery_ttl_expired'
                        WHERE agent_id='a' AND delivery_id='queued';",
                    )?;
                    scope.spawn(|| {
                        send.send(store.facts_queued_deliveries("a")).unwrap();
                    });
                    let result = receive.recv_timeout(std::time::Duration::from_secs(5));
                    conn.execute_batch("COMMIT")?;
                    Ok(result)
                })
                .unwrap();
            // The reader must finish while the writer is held and see only committed rows.
            assert_eq!(
                result.expect("count waited for the writer gate").unwrap(),
                2
            );
        });
        assert_eq!(store.facts_queued_deliveries("a").unwrap(), 1);
    }

    #[test]
    fn facts_board_reads_do_not_create_or_advance_clocks() {
        let dir = crate::ScratchDir::new("facts-board");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "facts-board",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        assert_eq!(store.facts_board_observation("session").unwrap(), None);
        store.observe_board_idle("session", false, 10).unwrap();
        store.observe_board_idle("session", true, 20).unwrap();
        let expected = BoardObservation {
            last_busy_transition_at: None,
            last_idle_transition_at: Some(20),
            last_staleness_wake_at: None,
        };
        assert_eq!(
            store.facts_board_observation("session").unwrap(),
            Some(expected)
        );
        assert_eq!(
            store
                .facts_board_observation("session")
                .unwrap()
                .unwrap()
                .last_idle_transition_at,
            Some(20)
        );
    }
}
