use rusqlite::{params, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod tests;

/// The retention delete, named so its plan can be pinned: the candidate
/// subquery must seek the finished-time index rather than scan the table.
pub const PRUNE_OBSERVE_RUNS_SQL: &str = "DELETE FROM observe_runs WHERE ordinal IN (
   SELECT ordinal FROM observe_runs
   WHERE finished_at_ms IS NOT NULL AND finished_at_ms < ?1
   ORDER BY finished_at_ms LIMIT ?2
 )";

pub(crate) const HAS_PRUNABLE_FINISHED_RUNS_SQL: &str = "SELECT EXISTS(
    SELECT 1 FROM observe_runs WHERE finished_at_ms IS NOT NULL AND finished_at_ms < ?1)";
pub(crate) const HAS_PRUNABLE_RUNNING_RUNS_SQL: &str = "SELECT EXISTS(
    SELECT 1 FROM observe_runs INDEXED BY observe_runs_stale_running_idx
    WHERE state = 'running' AND finished_at_ms IS NULL AND started_at_ms < ?1)";
pub(crate) const PRUNE_STALE_RUNNING_OBSERVE_RUNS_SQL: &str =
    "DELETE FROM observe_runs WHERE ordinal IN (
    SELECT ordinal FROM observe_runs INDEXED BY observe_runs_stale_running_idx
    WHERE state = 'running' AND finished_at_ms IS NULL AND started_at_ms < ?1
    ORDER BY ordinal LIMIT ?2
  )";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObserveRunRecord {
    pub ordinal: i64,
    pub kind: String,
    pub run_key: String,
    pub session_id: String,
    pub project_root: String,
    pub model: String,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    pub state: String,
    pub detail_json: String,
}

impl AlfonsoCoreStore {
    pub fn start_observe_run(
        &self,
        kind: &str,
        run_key: &str,
        session_id: &str,
        project_root: &str,
        model: &str,
        started_at_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.start_observe_run_with_attribution(
            kind,
            run_key,
            session_id,
            project_root,
            model,
            started_at_ms,
            None,
            None,
        )
    }

    pub fn start_observe_run_with_attribution(
        &self,
        kind: &str,
        run_key: &str,
        session_id: &str,
        project_root: &str,
        model: &str,
        started_at_ms: i64,
        project_id: Option<&str>,
        task: Option<&str>,
    ) -> Result<(), CoreStoreError> {
        self.start_observe_worker_run(
            kind,
            run_key,
            session_id,
            project_root,
            model,
            started_at_ms,
            project_id,
            task,
            None,
        )
    }

    pub fn start_observe_worker_run(
        &self,
        kind: &str,
        run_key: &str,
        session_id: &str,
        project_root: &str,
        model: &str,
        started_at_ms: i64,
        project_id: Option<&str>,
        task: Option<&str>,
        placement: Option<&prefrontal_core::manager::substrate::WorkerPlacement>,
    ) -> Result<(), CoreStoreError> {
        let detail = placement.map_or_else(
            || "{}".into(),
            |placement| serde_json::json!({"workerPlacement":placement}).to_string(),
        );
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO observe_runs
                 (kind,run_key,session_id,project_root,model,started_at_ms,state,detail_json,caller_project_id)
                 VALUES (?1,?2,?3,?4,?5,?6,'running',?7,?8)
                 ON CONFLICT(kind,run_key) DO NOTHING",
                params![
                    kind,
                    run_key,
                    session_id,
                    project_root,
                    model,
                    started_at_ms,
                    detail,
                    (kind == "oneshot").then_some(project_id).flatten(),
                ],
            )?;
            if kind == "oneshot" {
                let placement = placement.cloned().unwrap_or_default();
                crate::attribution::insert(
                    &tx,
                    crate::attribution::session_fact(
                        crate::attribution::session_subject(
                            &placement.module,
                            &placement.harness,
                            session_id,
                        ),
                        None,
                        None,
                        "oneshot",
                        task.map(str::to_owned),
                        project_id.map(str::to_owned),
                        started_at_ms,
                        started_at_ms,
                    ),
                )?;
            }
            tx.commit()
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn finish_observe_run(
        &self,
        kind: &str,
        run_key: &str,
        state: &str,
        finished_at_ms: i64,
        detail_json: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE observe_runs SET state=?3,finished_at_ms=?4,detail_json=CASE
                   WHEN json_type(detail_json,'$.workerPlacement')='object' AND json_valid(?5)
                     THEN json_set(?5,'$.workerPlacement',json_extract(detail_json,'$.workerPlacement')) ELSE ?5 END
                 WHERE kind=?1 AND run_key=?2 AND state='running'",
                params![kind, run_key, state, finished_at_ms, detail_json],
            )?;
            Ok(())
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn list_observe_runs(
        &self,
        before_ordinal: Option<i64>,
        limit: usize,
        kind: Option<&str>,
    ) -> Result<Vec<ObserveRunRecord>, CoreStoreError> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(
                "SELECT ordinal,kind,run_key,session_id,project_root,model,started_at_ms,
                        finished_at_ms,state,detail_json
                 FROM observe_runs
                 WHERE ordinal < COALESCE(?1, 9223372036854775807)
                   AND (?2 IS NULL OR kind=?2)
                 ORDER BY ordinal DESC LIMIT ?3",
            )?;
            let rows = statement
                .query_map(params![before_ordinal, kind, limit as i64], |row| {
                    Ok(ObserveRunRecord {
                        ordinal: row.get(0)?,
                        kind: row.get(1)?,
                        run_key: row.get(2)?,
                        session_id: row.get(3)?,
                        project_root: row.get(4)?,
                        model: row.get(5)?,
                        started_at_ms: row.get(6)?,
                        finished_at_ms: row.get(7)?,
                        state: row.get(8)?,
                        detail_json: row.get(9)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn observe_run(
        &self,
        kind: &str,
        run_key: &str,
    ) -> Result<Option<ObserveRunRecord>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT ordinal,kind,run_key,session_id,project_root,model,started_at_ms,
                        finished_at_ms,state,detail_json
                 FROM observe_runs WHERE kind=?1 AND run_key=?2",
                params![kind, run_key],
                |row| {
                    Ok(ObserveRunRecord {
                        ordinal: row.get(0)?,
                        kind: row.get(1)?,
                        run_key: row.get(2)?,
                        session_id: row.get(3)?,
                        project_root: row.get(4)?,
                        model: row.get(5)?,
                        started_at_ms: row.get(6)?,
                        finished_at_ms: row.get(7)?,
                        state: row.get(8)?,
                        detail_json: row.get(9)?,
                    })
                },
            )
            .optional()
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Delete one bounded chunk of finished runs and abandoned running rows.
    /// Running rows use their start time against the same retention cutoff.
    pub fn prune_observe_runs(&self, cutoff: i64, limit: usize) -> Result<usize, CoreStoreError> {
        use crate::startup_indexes::STALE_RUNNING_OBSERVE;

        let has_work = self.with_read(|conn| {
            if conn.query_row(HAS_PRUNABLE_FINISHED_RUNS_SQL, [cutoff], |row| {
                row.get::<_, bool>(0)
            })? {
                return Ok(true);
            }
            let sql = STALE_RUNNING_OBSERVE.sql(conn, HAS_PRUNABLE_RUNNING_RUNS_SQL)?;
            conn.query_row(&sql, [cutoff], |row| row.get(0))
        })?;
        if !has_work {
            return Ok(0);
        }

        // A running row can finish between the probe and the write. Recheck both
        // predicates inside the transaction, giving finished rows the first slots.
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let limit = limit.max(1);
            let finished = tx.execute(PRUNE_OBSERVE_RUNS_SQL, params![cutoff, limit as i64])?;
            let mut deleted = finished;
            if finished < limit {
                let sql = STALE_RUNNING_OBSERVE.sql(&tx, PRUNE_STALE_RUNNING_OBSERVE_RUNS_SQL)?;
                deleted += tx.execute(&sql, params![cutoff, (limit - finished) as i64])?;
            }
            tx.commit()?;
            Ok(deleted)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}
