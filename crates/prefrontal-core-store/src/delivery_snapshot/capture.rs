use super::{
    store_err, DeliverySnapshotBuildContext, DeliverySnapshotRow, DeliverySnapshotStoreError,
    NewDeliverySnapshot,
};
use crate::AlfonsoCoreStore;
use rusqlite::{params, Connection, OptionalExtension};

const MAX_ATTEMPTS: i64 = 3;
const PENDING: &str = "SELECT background_task_id FROM delivery_capture
    WHERE state='pending' ORDER BY background_task_id LIMIT ?1";

#[derive(Debug)]
pub enum CaptureStatus {
    Pending,
    Captured { at: i64 },
    Failed { reason: String },
}

pub struct CaptureRequest {
    pub background_task_id: String,
    pub work_item_id: String,
    pub execution_generation: i64,
    run_start: i64,
    declaration_ordinal: i64,
    attempts: i64,
}

pub(crate) fn execution_slot(
    conn: &Connection,
    task: &str,
) -> rusqlite::Result<Option<(String, i64)>> {
    conn.query_row(
        "SELECT item_id, ordinal FROM work_dispatch_intent WHERE bg_task_id=?1
         UNION ALL SELECT work_item_id, 1 FROM work_item_executions WHERE background_task_id=?1
         LIMIT 1",
        [task],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

// Old captures did not record their author. Keep all possible authors except tasks known to
// have been created after the capture. When a completed worker is revived for another prompt,
// its execution link's timestamp changes; the task's creation time does not.
pub(crate) fn legacy_slot_ambiguous(
    conn: &Connection,
    item: &str,
    slot: i64,
    task: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "WITH candidates(task_id) AS (
           SELECT bg_task_id FROM work_dispatch_intent WHERE item_id=?1 AND ordinal=?2
           UNION ALL
           SELECT e.background_task_id FROM work_item_executions e
           WHERE ?2=1 AND e.work_item_id=?1
             AND NOT EXISTS (SELECT 1 FROM work_dispatch_intent d WHERE d.bg_task_id=e.background_task_id)
         )
         SELECT EXISTS (
           SELECT 1 FROM delivery_snapshot s
           WHERE s.work_item_id=?1 AND s.execution_generation=?2 AND (
             EXISTS (SELECT 1 FROM manager_task t
                     WHERE t.background_task_id=?3 AND t.time_created>s.built_at_ms)
             OR EXISTS (SELECT 1 FROM candidates c LEFT JOIN manager_task t
                          ON t.background_task_id=c.task_id
                        WHERE c.task_id<>?3 AND (t.time_created IS NULL OR t.time_created<=s.built_at_ms)))
         )",
        params![item, slot, task],
        |r| r.get(0),
    )
}

pub(crate) fn request_capture(conn: &Connection, task: &str) -> rusqlite::Result<()> {
    let declaration = conn
        .query_row(
            "SELECT COALESCE(t.started_at,t.time_created), r.declaration_ordinal
         FROM manager_task t JOIN manager_task_result r USING(background_task_id)
         WHERE t.background_task_id=?1 AND t.worktree_json IS NOT NULL AND t.task_state='completed'
           AND r.result_text IS NOT NULL AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)
         ORDER BY r.declaration_ordinal DESC LIMIT 1",
            [task],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        )
        .optional()?;
    let Some((run, declaration)) = declaration else {
        return Ok(());
    };
    let updated = conn.execute(
        "UPDATE delivery_capture SET run_start=?2,declaration_ordinal=?3,state='pending',
             attempts=0,failure=NULL,captured_at=NULL
         WHERE background_task_id=?1 AND (run_start<>?2 OR declaration_ordinal<>?3)",
        params![task, run, declaration],
    )?;
    if updated != 0
        || conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM delivery_capture WHERE background_task_id=?1)",
            [task],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(());
    }
    let Some((item, preferred)) = execution_slot(conn, task)? else {
        return Ok(());
    };
    // Keep an unambiguous old payload slot for its owner. Extra slots must not overwrite
    // any legacy payload, even when its author is unknown.
    let (bound, frozen): (bool, bool) = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM delivery_capture WHERE work_item_id=?1 AND execution_generation=?2),
                EXISTS(SELECT 1 FROM delivery_snapshot WHERE work_item_id=?1 AND execution_generation=?2)",
        params![item, preferred], |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let slot = if bound || (frozen && legacy_slot_ambiguous(conn, &item, preferred, task)?) {
        conn.query_row(
            "SELECT MAX(?2, COALESCE((SELECT MAX(execution_generation) FROM delivery_capture WHERE work_item_id=?1),0),
                            COALESCE((SELECT MAX(execution_generation) FROM delivery_snapshot WHERE work_item_id=?1),0))+1",
            params![item, preferred], |r| r.get(0),
        )?
    } else {
        preferred
    };
    conn.execute(
        "INSERT INTO delivery_capture (background_task_id,work_item_id,execution_generation,run_start,declaration_ordinal,state)
         VALUES (?1,?2,?3,?4,?5,'pending')",
        params![task, item, slot, run, declaration],
    )?;
    Ok(())
}

pub(crate) fn capture_pending(conn: &Connection, task: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM delivery_capture WHERE background_task_id=?1 AND state='pending')",
        [task], |r| r.get(0),
    )
}

impl CaptureRequest {
    pub(super) fn publish(
        &self,
        conn: &Connection,
        input: &NewDeliverySnapshot,
    ) -> rusqlite::Result<()> {
        let changed = conn.execute(
            "UPDATE delivery_capture SET state='captured', captured_at=?6, failure=NULL
             WHERE background_task_id=?1 AND run_start=?2 AND declaration_ordinal=?3
               AND work_item_id=?4 AND execution_generation=?5 AND state='pending'",
            params![
                self.background_task_id,
                self.run_start,
                self.declaration_ordinal,
                input.work_item_id,
                input.execution_generation,
                input.built_at_ms
            ],
        )?;
        if changed != 1 {
            return Err(rusqlite::Error::QueryReturnedNoRows);
        }
        Ok(())
    }
}

impl AlfonsoCoreStore {
    pub fn delivery_capture_status(
        &self,
        task: &str,
    ) -> Result<Option<CaptureStatus>, DeliverySnapshotStoreError> {
        self.with_read(|conn| {
            conn.query_row(
            "SELECT state,captured_at,failure FROM delivery_capture WHERE background_task_id=?1",
            [task], |r| match r.get::<_, String>(0)?.as_str() {
                "pending" => Ok(CaptureStatus::Pending),
                "captured" => Ok(CaptureStatus::Captured { at: r.get(1)? }),
                "failed" => Ok(CaptureStatus::Failed { reason: r.get(2)? }),
                _ => Err(rusqlite::Error::InvalidQuery),
            },
        ).optional()
        })
        .map_err(store_err)
    }

    pub fn pending_delivery_captures(
        &self,
        limit: u32,
    ) -> Result<Vec<String>, DeliverySnapshotStoreError> {
        self.with_read(|conn| {
            conn.prepare(PENDING)?
                .query_map([limit], |r| r.get(0))?
                .collect()
        })
        .map_err(store_err)
    }

    pub fn delivery_capture_request(
        &self,
        task: &str,
    ) -> Result<Option<CaptureRequest>, DeliverySnapshotStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT work_item_id,execution_generation,run_start,declaration_ordinal,attempts
             FROM delivery_capture WHERE background_task_id=?1 AND state='pending'",
                [task],
                |r| {
                    Ok(CaptureRequest {
                        background_task_id: task.into(),
                        work_item_id: r.get(0)?,
                        execution_generation: r.get(1)?,
                        run_start: r.get(2)?,
                        declaration_ordinal: r.get(3)?,
                        attempts: r.get(4)?,
                    })
                },
            )
            .optional()
        })
        .map_err(store_err)
    }

    pub fn delivery_capture_context(
        &self,
        request: &CaptureRequest,
    ) -> Result<Option<DeliverySnapshotBuildContext>, DeliverySnapshotStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT t.worktree_json,r.result_text,COALESCE(wi.acceptance_criteria,''),wi.file_fence_json,wi.caps_json
             FROM manager_task t JOIN manager_task_result r USING(background_task_id)
             JOIN work_items wi ON wi.id=?4
             WHERE t.background_task_id=?1 AND COALESCE(t.started_at,t.time_created)=?2
                AND r.declaration_ordinal=?3",
            params![request.background_task_id, request.run_start, request.declaration_ordinal, request.work_item_id],
            |r| Ok(DeliverySnapshotBuildContext { work_item_id: request.work_item_id.clone(),
                execution_generation: request.execution_generation, background_task_id: request.background_task_id.clone(),
                worktree_json: r.get(0)?, delivery_result_text: r.get(1)?, acceptance_criteria_text: r.get(2)?,
                file_fence_json: r.get(3)?, caps_json: r.get(4)? }),
        ).optional()).map_err(store_err)
    }

    pub fn publish_delivery_capture(
        &self,
        request: &CaptureRequest,
        input: &NewDeliverySnapshot,
    ) -> Result<DeliverySnapshotRow, DeliverySnapshotStoreError> {
        self.write_delivery_snapshot(input, true, Some(request))
    }

    pub fn record_delivery_capture_failure(
        &self,
        request: &CaptureRequest,
        reason: &str,
    ) -> Result<(), DeliverySnapshotStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE delivery_capture SET attempts=attempts+1, failure=?5,
                      state=CASE WHEN attempts+1>=?6 THEN 'failed' ELSE state END
                 WHERE background_task_id=?1 AND run_start=?2 AND declaration_ordinal=?3
                   AND attempts=?4 AND state='pending'",
                params![
                    request.background_task_id,
                    request.run_start,
                    request.declaration_ordinal,
                    request.attempts,
                    reason,
                    MAX_ATTEMPTS
                ],
            )?;
            Ok(())
        })
        .map_err(store_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_snapshot_uses_task_creation_not_the_follow_up_timestamp() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE delivery_snapshot(work_item_id TEXT, execution_generation INTEGER, built_at_ms INTEGER);
             CREATE TABLE manager_task(background_task_id TEXT PRIMARY KEY, time_created INTEGER);
             CREATE TABLE work_dispatch_intent(item_id TEXT, ordinal INTEGER, bg_task_id TEXT);
             CREATE TABLE work_item_executions(work_item_id TEXT, background_task_id TEXT, created_at INTEGER);
             INSERT INTO delivery_snapshot VALUES ('wi',1,1000);
             INSERT INTO manager_task VALUES ('bg_owner',100), ('bg_later',2000);
             INSERT INTO work_item_executions VALUES ('wi','bg_owner',100), ('wi','bg_later',2000);",
        )
        .unwrap();
        let ambiguous = |task| legacy_slot_ambiguous(&conn, "wi", 1, task).unwrap();
        assert!(!ambiguous("bg_owner"));
        assert!(ambiguous("bg_later"));

        conn.execute_batch(
            "INSERT INTO manager_task VALUES ('bg_prior',900);
             INSERT INTO work_item_executions VALUES ('wi','bg_prior',900);
             UPDATE work_item_executions SET created_at=2100 WHERE background_task_id='bg_prior';",
        )
        .unwrap();
        assert!(
            ambiguous("bg_owner"),
            "a previous author remains possible after following up"
        );
        conn.execute(
            "UPDATE manager_task SET time_created=1000 WHERE background_task_id='bg_prior'",
            [],
        )
        .unwrap();
        assert!(
            ambiguous("bg_owner"),
            "a same-millisecond author remains possible"
        );
        conn.execute(
            "DELETE FROM manager_task WHERE background_task_id='bg_prior'",
            [],
        )
        .unwrap();
        assert!(
            ambiguous("bg_owner"),
            "a missing task cannot rule out an author"
        );
    }

    #[test]
    fn pending_delivery_snapshot_query_reads_only_the_pending_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!("../../migrations/957_delivery_capture.sql"))
            .unwrap();
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {PENDING}"))
            .unwrap()
            .query_map([8], |r| r.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(plan.len(), 1, "{plan:?}");
        assert!(
            plan[0].ends_with("INDEX delivery_capture_pending"),
            "{plan:?}"
        );
    }
}
