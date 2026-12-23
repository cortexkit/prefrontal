use prefrontal_core::manager::{store::ManagerStoreError, ManagerTaskRecord, TaskStateUpdate};
use rusqlite::{params, Connection, OptionalExtension};

use super::{err, row_to_task_projection};
use crate::AlfonsoCoreStore;

const COMPLETED_DELIVERY_BACKFILL_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const MAX_COMPLETED_DELIVERY_BACKFILL_PROBES: u32 = 6;

macro_rules! admission_filters {
    ($run_started_at:literal) => {
        concat!(
            " AND EXISTS (
        SELECT 1 FROM work_item_executions AS execution
        WHERE execution.background_task_id = task.background_task_id
          AND execution.adoption_state IS NULL
      )
      AND NOT EXISTS (
        SELECT 1 FROM manager_completed_delivery_backfill_disposition AS disposition
        WHERE disposition.background_task_id = task.background_task_id
          AND disposition.observed_at >= ",
            $run_started_at,
            "
      )
      AND NOT EXISTS (
        SELECT 1 FROM manager_completed_delivery_backfill_retry AS retry
        WHERE retry.background_task_id = task.background_task_id
          AND retry.run_started_at = ",
            $run_started_at,
            "
          AND (retry.retry_after > ?2 OR retry.failed_probes >= ?4)
      )"
        )
    };
}

/// Seek missing completions in the window, then hydrate only the limited batch.
/// Only candidates without `completed_at` need the task's live `time_updated`.
pub const LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL: &str = concat!("
    WITH in_window AS (
        SELECT background_task_id, completed_at AS completion_clock, run_started_at
        FROM manager_completed_delivery_backfill_candidate
        WHERE completed_at >= ?3
        UNION ALL
        SELECT candidate.background_task_id, legacy.time_updated, candidate.run_started_at
        FROM manager_completed_delivery_backfill_candidate AS candidate
        CROSS JOIN manager_task AS legacy ON legacy.background_task_id = candidate.background_task_id
        WHERE candidate.completed_at IS NULL AND legacy.time_updated >= ?3
    ), due AS MATERIALIZED (
        SELECT background_task_id, completion_clock FROM in_window AS task
        WHERE 1", admission_filters!("task.run_started_at"), "
        ORDER BY completion_clock DESC, background_task_id DESC LIMIT +?1
    )
    SELECT task.* FROM due
    CROSS JOIN manager_task AS task ON task.background_task_id = due.background_task_id
    ORDER BY due.completion_clock DESC, due.background_task_id DESC");

const COMPLETED_DELIVERY_SCAN_SQL: &str = concat!("
    SELECT task.* FROM manager_task AS task
    WHERE task.task_state = 'completed'
      AND COALESCE(task.completed_at, task.time_updated) >= ?3",
    admission_filters!("COALESCE(task.started_at, task.time_created)"), "
      AND NOT EXISTS (
        SELECT 1 FROM manager_task_result AS result INDEXED BY manager_task_result_valid_delivery_idx
        WHERE result.background_task_id = task.background_task_id
          AND result.declaration_ordinal = (
            SELECT MAX(newest.declaration_ordinal) FROM manager_task_result AS newest
            WHERE newest.background_task_id = task.background_task_id
          )
          AND result.snapshotted_at >= COALESCE(task.started_at, task.time_created)
          AND result.result_text IS NOT NULL
          AND instr(result.result_text, '<alfonso_background_result>') > 0
          AND instr(result.result_text, '</alfonso_background_result>') > 0
          AND json_valid(trim(substr(
            result.result_text,
            instr(result.result_text, '<alfonso_background_result>') + length('<alfonso_background_result>'),
            instr(result.result_text, '</alfonso_background_result>')
              - instr(result.result_text, '<alfonso_background_result>') - length('<alfonso_background_result>')
          ))) = 1
      )
    ORDER BY COALESCE(task.completed_at, task.time_updated) DESC, task.background_task_id DESC
    LIMIT +?1");

const WINDOW_HEAD: &str = "WHERE task.task_state = 'completed'";

/// Re-check the task named by a completion event from its source rows, not the candidate table.
pub(crate) static COMPLETED_TASK_MISSING_DELIVERY_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        COMPLETED_DELIVERY_SCAN_SQL.replacen(
            WINDOW_HEAD,
            "WHERE task.background_task_id = +?5 AND task.task_state = 'completed'",
            1,
        )
    });

/// Refresh membership in the transaction that changes the run or its declaration.
pub(crate) fn refresh_candidate(conn: &Connection, task_id: &str) -> rusqlite::Result<()> {
    let candidate = conn.prepare_cached(
        "SELECT completed_at, run_started_at FROM manager_completed_delivery_backfill_candidate_source
         WHERE background_task_id = ?1",
    )?.query_row([task_id], |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, i64>(1)?)))
        .optional()?;
    if let Some((completed_at, run_started_at)) = candidate {
        conn.prepare_cached(
            "INSERT INTO manager_completed_delivery_backfill_candidate(background_task_id, completed_at, run_started_at)
             VALUES (?1, ?2, ?3) ON CONFLICT(background_task_id) DO UPDATE
             SET completed_at = excluded.completed_at, run_started_at = excluded.run_started_at
             WHERE completed_at IS NOT excluded.completed_at OR run_started_at IS NOT excluded.run_started_at",
        )?.execute(params![task_id, completed_at, run_started_at])?;
    } else {
        remove_candidate(conn, task_id)?;
    }
    Ok(())
}

pub(crate) fn refresh_after_state_update(
    conn: &Connection,
    task_id: &str,
    update: &TaskStateUpdate,
) -> rusqlite::Result<()> {
    match update.task_state.as_deref() {
        Some("completed") => refresh_candidate(conn, task_id),
        Some(_) => remove_candidate(conn, task_id),
        None if update.started_at.is_some() || update.completed_at.is_some() => {
            refresh_candidate(conn, task_id)
        }
        None => Ok(()),
    }
}

pub(super) fn remove_candidate(conn: &Connection, task_id: &str) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "DELETE FROM manager_completed_delivery_backfill_candidate WHERE background_task_id = ?1",
    )?
    .execute([task_id])?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn list_completed_work_missing_delivery_at(
        &self,
        limit: usize,
        now: i64,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        let limit = i64::try_from(limit).map_err(|_| {
            ManagerStoreError("delivery backfill limit exceeds SQLite range".into())
        })?;
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL)?;
            let rows = stmt
                .query_map(
                    params![
                        limit,
                        now,
                        now.saturating_sub(COMPLETED_DELIVERY_BACKFILL_WINDOW_MS),
                        MAX_COMPLETED_DELIVERY_BACKFILL_PROBES,
                    ],
                    row_to_task_projection,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::task_run_heartbeat::hydrate_many(conn, rows)
        })
        .map_err(err)
    }

    /// The tasks among `task_ids` the window scan would select, judged one task at a
    /// time by id: a completion re-arms the backfill for its own task only, so the
    /// pass need not re-judge every other completion in the window.
    pub fn list_completed_work_missing_delivery_among(
        &self,
        task_ids: &[String],
        limit: usize,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.list_completed_work_missing_delivery_among_at(task_ids, limit, crate::now_ms())
    }

    pub fn list_completed_work_missing_delivery_among_at(
        &self,
        task_ids: &[String],
        limit: usize,
        now: i64,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(&COMPLETED_TASK_MISSING_DELIVERY_SQL)?;
            let mut rows = Vec::new();
            for task_id in task_ids {
                if rows.len() >= limit {
                    break;
                }
                rows.extend(
                    stmt.query_row(
                        params![
                            1,
                            now,
                            now.saturating_sub(COMPLETED_DELIVERY_BACKFILL_WINDOW_MS),
                            MAX_COMPLETED_DELIVERY_BACKFILL_PROBES,
                            task_id,
                        ],
                        row_to_task_projection,
                    )
                    .optional()?,
                );
            }
            crate::task_run_heartbeat::hydrate_many(conn, rows)
        })
        .map_err(err)
    }

    /// Return the prior probe count if a probe is allowed. No record means a
    /// direct checkout observation may still run, even without a backfill candidate.
    pub fn completed_delivery_probe_admission(
        &self,
        task_id: &str,
        run_started_at: i64,
        now: i64,
    ) -> Result<Option<u32>, ManagerStoreError> {
        self.with_read(|conn| {
            let state = conn
                .query_row(
                    "SELECT failed_probes, retry_after FROM manager_completed_delivery_backfill_retry
                     WHERE background_task_id = ?1 AND run_started_at = ?2",
                    params![task_id, run_started_at],
                    |row| Ok((row.get::<_, u32>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()?;
            Ok(match state {
                None => Some(0),
                Some((count, retry_after)) => (count < MAX_COMPLETED_DELIVERY_BACKFILL_PROBES
                    && retry_after <= now)
                    .then_some(count),
            })
        })
        .map_err(err)
    }

    /// Only advance the same run's still-due observation. Concurrent passes
    /// that observed the same failed-probe count may charge only one failure.
    pub fn defer_completed_delivery_probe(
        &self,
        task_id: &str,
        run_started_at: i64,
        expected_failures: u32,
        now: i64,
        retry_after: i64,
    ) -> Result<(), ManagerStoreError> {
        self.with_conn(|conn| {
            if expected_failures == 0 {
                conn.execute(
                    "INSERT INTO manager_completed_delivery_backfill_retry
                        (background_task_id, run_started_at, failed_probes, retry_after)
                     SELECT ?1, ?2, 1, ?3 FROM manager_task AS task
                     WHERE task.background_task_id = ?1 AND task.task_state = 'completed'
                       AND COALESCE(task.started_at, task.time_created) = ?2
                       AND EXISTS (
                         SELECT 1 FROM work_item_executions AS execution
                         WHERE execution.background_task_id = ?1 AND execution.adoption_state IS NULL
                       )
                     ON CONFLICT(background_task_id, run_started_at) DO NOTHING",
                    params![task_id, run_started_at, retry_after],
                )?;
            } else if expected_failures < MAX_COMPLETED_DELIVERY_BACKFILL_PROBES {
                conn.execute(
                    "UPDATE manager_completed_delivery_backfill_retry
                        SET failed_probes = failed_probes + 1, retry_after = ?5
                      WHERE background_task_id = ?1 AND run_started_at = ?2 AND failed_probes = ?3
                        AND retry_after <= ?4",
                    params![task_id, run_started_at, expected_failures, now, retry_after],
                )?;
            }
            Ok(())
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::COMPLETED_TASK_MISSING_DELIVERY_SQL;
    use crate::{dev_descriptor, AlfonsoCoreStore};
    use prefrontal_core::manager::store::{
        CompletedDeliveryBackfillDisposition, ManagerTaskStore, TaskCasOutcome, TaskStateUpdate,
    };
    use prefrontal_core::manager::task_record::{
        FinalizationIntentSpec, RecordTaskInput, SnapshotTaskResultInput,
    };
    use prefrontal_core::work_graph::store::WorkGraphStore;
    use prefrontal_core::work_graph::types::{CreateWorkItemInput, WorkItemType};

    const NOW: i64 = 1_700_000_000_000;
    const DAY: i64 = 24 * 60 * 60 * 1000;
    const DELIVERY: &str =
        "<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>";

    fn record(
        store: &AlfonsoCoreStore,
        id: &str,
        state: &str,
        completed_at: i64,
        linked: bool,
        report: Option<&str>,
    ) {
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    ..Default::default()
                },
                completed_at,
            )
            .unwrap();
        assert!(matches!(
            store
                .update_task_state(
                    id,
                    &TaskStateUpdate {
                        started_at: Some(completed_at - 1_000),
                        completed_at: Some(completed_at),
                        ..Default::default()
                    },
                    task.row_version,
                    completed_at
                )
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        if linked {
            let item = store
                .create_item(&CreateWorkItemInput::new(
                    WorkItemType::Task,
                    format!("backfill {id}"),
                ))
                .unwrap();
            store.link_execution(&item.id, id).unwrap();
        }
        if let Some(report) = report {
            store
                .record_terminal_delivery_result(id, report, "ses-backfill", completed_at + 1)
                .unwrap();
        }
    }

    fn ids(tasks: Vec<prefrontal_core::manager::ManagerTaskRecord>) -> Vec<String> {
        let mut ids: Vec<_> = tasks
            .into_iter()
            .map(|task| task.background_task_id)
            .collect();
        ids.sort();
        ids
    }

    /// A completion re-arms the backfill for its own task only. Checked by id, every
    /// task must be selected exactly when the window scan selects it, for each reason
    /// the scan selects or skips one; and the check must seek the task by its key
    /// instead of walking the window.
    #[test]
    fn checking_tasks_by_id_selects_exactly_what_the_window_scan_selects() {
        let scratch = crate::ScratchDir::new("delivery-backfill-among");
        let store = crate::open_migrated_for_tests(&dev_descriptor(
            "delivery-backfill-among",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let unmarked = Some("summary without a delivery marker");
        let recent = NOW - DAY;
        record(&store, "bg_missing", "completed", recent, true, unmarked);
        record(&store, "bg_no_result", "completed", recent, true, None);
        record(
            &store,
            "bg_delivered",
            "completed",
            recent,
            true,
            Some(DELIVERY),
        );
        record(
            &store,
            "bg_expired",
            "completed",
            NOW - 8 * DAY,
            true,
            unmarked,
        );
        record(&store, "bg_unlinked", "completed", recent, false, unmarked);
        record(&store, "bg_errored", "error", recent, true, unmarked);
        record(&store, "bg_disposed", "completed", recent, true, unmarked);
        store
            .record_completed_delivery_backfill_disposition(
                "bg_disposed",
                CompletedDeliveryBackfillDisposition::Irreparable,
                recent,
            )
            .unwrap();
        record(&store, "bg_deferred", "completed", recent, true, unmarked);
        store
            .defer_completed_delivery_probe("bg_deferred", recent - 1_000, 0, recent, NOW + 1)
            .unwrap();
        record(&store, "bg_retry_due", "completed", recent, true, unmarked);
        store
            .defer_completed_delivery_probe("bg_retry_due", recent - 1_000, 0, recent, NOW - 1)
            .unwrap();
        let every: Vec<String> = [
            "bg_missing",
            "bg_no_result",
            "bg_delivered",
            "bg_expired",
            "bg_unlinked",
            "bg_errored",
            "bg_disposed",
            "bg_deferred",
            "bg_retry_due",
            "bg_absent",
        ]
        .map(String::from)
        .to_vec();

        let window = ids(store
            .list_completed_work_missing_delivery_at(32, NOW)
            .unwrap());
        assert_eq!(window, ["bg_missing", "bg_no_result", "bg_retry_due"]);
        let among = ids(store
            .list_completed_work_missing_delivery_among_at(&every, 32, NOW)
            .unwrap());
        assert_eq!(among, window);
        for id in &every {
            assert_eq!(
                ids(store
                    .list_completed_work_missing_delivery_among_at(
                        std::slice::from_ref(id),
                        32,
                        NOW
                    )
                    .unwrap()),
                window
                    .iter()
                    .filter(|selected| *selected == id)
                    .cloned()
                    .collect::<Vec<_>>(),
                "{id} checked alone"
            );
        }
        assert_eq!(
            store
                .list_completed_work_missing_delivery_among_at(&every, 1, NOW)
                .unwrap()
                .len(),
            1
        );

        let plan = store
            .with_read(|c| {
                c.prepare(&format!(
                    "EXPLAIN QUERY PLAN {}",
                    *COMPLETED_TASK_MISSING_DELIVERY_SQL
                ))?
                .query_map(
                    rusqlite::params![1, NOW, NOW - 7 * DAY, 6, "bg_missing"],
                    |row| row.get::<_, String>(3),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert!(
            plan.iter().any(|step| step.starts_with(
                "SEARCH task USING INDEX sqlite_autoindex_manager_task_1 (background_task_id=?)"
            )),
            "the per-task check must seek the task by id: {plan:?}"
        );
        assert!(
            !plan
                .iter()
                .any(|step| step.contains("delivery_backfill_candidate")),
            "the per-task check must not walk the window index: {plan:?}"
        );
    }

    #[test]
    fn completed_delivery_backfill_tracks_late_replaced_and_new_run_results() {
        let scratch = crate::ScratchDir::new("delivery-backfill-refresh");
        let store = crate::open_migrated_for_tests(&dev_descriptor(
            "delivery-backfill-refresh",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let id = "bg_refresh";
        let recent = NOW - DAY;
        record(&store, id, "completed", recent, true, None);
        let selected = || {
            ids(store
                .list_completed_work_missing_delivery_at(32, NOW)
                .unwrap())
        };
        let late = |text, at| {
            assert!(store
                .record_terminal_delivery_result(id, text, "ses-refresh", at)
                .unwrap())
        };
        assert_eq!(selected(), [id]);
        late(DELIVERY, recent + 1);
        assert!(
            selected().is_empty(),
            "a usable late result removes the candidate"
        );
        late(
            "<alfonso_background_result>{bad json}</alfonso_background_result>",
            recent + 2,
        );
        assert_eq!(
            selected(),
            [id],
            "the newest result overrides a usable older result"
        );

        // The follow-up must remove even a still-missing completion. A declaration
        // timestamp on the old run must not count after the next completion.
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET session_id='ses-refresh' WHERE background_task_id=?1",
                    [id],
                )
            })
            .unwrap();
        let prompt = FinalizationIntentSpec {
            effect_id: "delivery-backfill-follow-up".into(),
            effect_type: "prompt_session".into(),
            target_session: Some("ses-refresh".into()),
            owner_provider: "provider".into(),
            intent_epoch: 1,
            transport: Some("in_process".into()),
            payload_json: "{}".into(),
            next_reconcile_at: recent + 4,
            reconcile_deadline: None,
        };
        let version = || store.get_task(id).unwrap().unwrap().row_version;
        assert!(matches!(
            store
                .claim_follow_up(id, version(), &prompt, recent + 4)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert!(
            selected().is_empty(),
            "a running follow-up is not a completion"
        );

        let state = |state: &str| TaskStateUpdate {
            task_state: Some(state.into()),
            status_snapshot: Some(state.into()),
            completed_at: Some(recent + 6),
            ..Default::default()
        };
        assert!(matches!(
            store
                .update_task_state(id, &state("completing"), version(), recent + 5)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert!(store
            .snapshot_result(&SnapshotTaskResultInput {
                background_task_id: id.into(),
                snapshotted_at: recent + 6,
                source_session_id: "ses-refresh".into(),
                ..Default::default()
            })
            .unwrap()
            .unwrap()
            .result_text
            .is_none());
        assert!(matches!(
            store
                .terminalize_with_intents(
                    id,
                    &state("completed"),
                    version(),
                    &[],
                    false,
                    false,
                    recent + 6
                )
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert_eq!(
            selected(),
            [id],
            "the second completion still has no usable declaration"
        );
        late(DELIVERY, recent + 7);
        assert!(selected().is_empty());

        let next_prompt = FinalizationIntentSpec {
            effect_id: "delivery-backfill-next-run".into(),
            ..prompt
        };
        assert!(matches!(
            store
                .claim_follow_up(id, version(), &next_prompt, recent + 8)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        let third_completion = TaskStateUpdate {
            completed_at: Some(recent + 9),
            ..state("completed")
        };
        assert!(matches!(
            store
                .terminalize_with_intents(
                    id,
                    &third_completion,
                    version(),
                    &[],
                    false,
                    false,
                    recent + 9
                )
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert_eq!(
            selected(),
            [id],
            "the newest valid declaration is stale after starting a new run"
        );
    }
}
