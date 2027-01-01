use super::{
    err, partition_assessment_conn, settle_canceling_attempts_parent_terminal_tx, AlfonsoCoreStore,
    ConsultStoreResult, PartitionAssessmentRecord,
};

// Prefer sorting IDs from the live covering index to walking the primary-key
// index in order and reading each consult's table row to check its phase.
const CYCLE_IDS: &str = "SELECT consult_id FROM consult INDEXED BY ownership_live_consults
    WHERE phase NOT IN ('done','failed','superseded')
    AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=consult.consult_id AND p.resumed_at IS NULL)
    ORDER BY consult_id";

const TERMINAL_CANCELING_CONSULTS: &str = "SELECT DISTINCT a.consult_id
    FROM llm_attempt a JOIN consult c ON c.consult_id=a.consult_id
    WHERE a.state='canceling' AND c.phase IN ('done','failed','superseded')
    ORDER BY a.consult_id LIMIT ?1";

pub(super) fn settle_legacy_canceling_attempts(
    store: &AlfonsoCoreStore,
    now: i64,
) -> ConsultStoreResult<Vec<(String, String)>> {
    let has_candidates = store
        .with_read(|conn| {
            conn.prepare_cached(TERMINAL_CANCELING_CONSULTS)?
                .exists([1])
        })
        .map_err(err)?;
    if !has_candidates {
        return Ok(Vec::new());
    }
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let consult_ids = tx
                .prepare_cached(TERMINAL_CANCELING_CONSULTS)?
                .query_map([-1], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut settled = Vec::new();
            for consult_id in consult_ids {
                let attempt_ids =
                    settle_canceling_attempts_parent_terminal_tx(&tx, &consult_id, now)?;
                settled.extend(attempt_ids.into_iter().map(|id| (id, consult_id.clone())));
            }
            tx.commit()?;
            Ok(settled)
        })
        .map_err(err)
}

impl AlfonsoCoreStore {
    pub fn ended_or_missing_consult_ids(&self, ids: &[String]) -> ConsultStoreResult<Vec<String>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(
                "SELECT requested.value FROM json_each(?1) requested
                 LEFT JOIN consult c ON c.consult_id=requested.value
                 WHERE c.consult_id IS NULL OR c.phase IN ('done','failed','superseded')",
            )?;
            let rows = statement
                .query_map([serde_json::json!(ids).to_string()], |row| row.get(0))?
                .collect();
            rows
        })
        .map_err(err)
    }

    pub fn has_partition_assessment(&self, child_consult_id: &str) -> ConsultStoreResult<bool> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM partition_assessment WHERE child_consult_id=?1)",
            )?
            .query_row([child_consult_id], |row| row.get(0))
        })
        .map_err(err)
    }

    pub(super) fn read_partition_assessment(
        &self,
        child_consult_id: &str,
    ) -> ConsultStoreResult<Option<PartitionAssessmentRecord>> {
        #[cfg(feature = "test-support")]
        self.partition_assessment_body_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.with_conn(|conn| partition_assessment_conn(conn, child_consult_id))
            .map_err(err)
    }

    /// Capture membership once so consults inserted during the pass cannot join the current cycle.
    pub fn consult_recovery_cycle_ids(&self) -> ConsultStoreResult<Vec<String>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(CYCLE_IDS)?;
            let ids = stmt
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(ids)
        })
        .map_err(err)
    }

    /// Spec campaigns that haven't ended, paused ones included.
    pub fn count_live_campaigns(&self) -> ConsultStoreResult<i64> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM consult
                 WHERE consult_kind='spec' AND phase NOT IN ('done','failed','superseded')",
                [],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consult::tests::{create, TestDb};
    use prefrontal_core::consult::store::ConsultStore;
    use std::time::{Duration, Instant};

    #[test]
    fn empty_canceling_reap_does_not_wait_for_the_writer() {
        let db = TestDb::new("consult-empty-reap");
        let store = std::sync::Arc::new(db.open());
        let held = store.hold_writer_for_test("consult-empty-reap");
        let writes = store.writer_access_call_count();
        std::thread::scope(|scope| {
            let (send, receive) = std::sync::mpsc::channel();
            let store = &store;
            scope.spawn(move || {
                send.send(store.settle_canceling_attempts_on_terminal_consults(100))
                    .unwrap();
            });
            let settled = receive.recv_timeout(Duration::from_secs(5));
            drop(held);
            assert!(settled
                .expect("empty reap waited for the writer")
                .unwrap()
                .is_empty());
        });
        assert_eq!(store.writer_access_call_count(), writes);
    }

    #[test]
    fn live_campaigns_include_paused_ones_but_no_ended_or_verdict_consult() {
        let db = TestDb::new("consult-live-campaigns");
        let store = db.open();
        create(&store, "ct-verdict", 1);
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
                        resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,
                        caller_project_id_provisional)
                     SELECT value,'spec','primary','/fixture','{}','{}',
                        CASE value WHEN 'ct-ended' THEN 'failed' ELSE 'merge' END,
                        1,1,'/fixture','fixture-project',0
                     FROM json_each('[\"ct-running\",\"ct-paused\",\"ct-ended\"]');
                     INSERT INTO consult_pause(pause_id,consult_id,paused_at,paused_by,reason)
                     VALUES ('p','ct-paused',1,'test','paused');",
                )
            })
            .unwrap();
        assert_eq!(store.count_live_campaigns().unwrap(), 2);
    }

    #[test]
    fn consult_recovery_census_uses_covering_index_over_retained_history() {
        let db = TestDb::new("consult-census-cost");
        let store = db.open();
        for id in ["ct-live-z", "ct-paused", "ct-live-a"] {
            create(&store, id, 1);
        }
        store.with_conn(|conn| conn.execute_batch(
            "INSERT INTO consult_pause(pause_id,consult_id,paused_at,paused_by,reason)
             VALUES ('p','ct-paused',1,'test','paused');
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096)
             INSERT INTO consult(consult_id,caller_kind,caller_directory,prompt_json,resolved_scope_json,
                phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
             SELECT 'ct-history-'||i,'test','/fixture',json_object('prompt',hex(zeroblob(4096))),
                '{}','done',1,1,'/fixture','fixture-project',0 FROM n;"
        )).unwrap();

        let start = Instant::now();
        let indexed = store.consult_recovery_cycle_ids().unwrap();
        let indexed_elapsed = start.elapsed();
        assert_eq!(indexed, ["ct-live-a", "ct-live-z"]);
        store.with_read(|conn| {
            let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {CYCLE_IDS}"))?
                .query_map([], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(plan.iter().any(|line| line.contains("COVERING INDEX ownership_live_consults")), "{plan:?}");
            let unhinted = CYCLE_IDS.replace(" INDEXED BY ownership_live_consults", "");
            let start = Instant::now();
            let prior = conn.prepare(&unhinted)?.query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            eprintln!("consult census (4096 retained rows): indexed {indexed_elapsed:?}, previous {:?}", start.elapsed());
            assert_eq!(indexed, prior);
            Ok(())
        }).unwrap();
    }
}
