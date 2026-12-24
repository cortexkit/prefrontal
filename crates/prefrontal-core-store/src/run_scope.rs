//! Durable scope publication state, without program text, results, metrics or
//! schemas. Those execution records belong to the Basal codemode tool provider.
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const NAMESPACE: &str = "codemode_run_scope";
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunScopeLifecycle {
    Opening,
    Running,
    Terminal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunScopeOwner {
    Head(String),
    Worker(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewOwnedRunScope {
    pub run_id: String,
    pub outer_call_key: Option<String>,
    pub owner: RunScopeOwner,
    pub invoking_ref: String,
    pub invoking_epoch: u64,
    pub expires_at_ms: i64,
    pub catalog_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedRunScope {
    pub run_id: String,
    pub outer_call_key: Option<String>,
    pub agent_id: Option<String>,
    pub task_id: Option<String>,
    pub invoking_ref: String,
    pub invoking_epoch: u64,
    pub scope_ref: String,
    pub scope_epoch: i64,
    pub expires_at_ms: i64,
    pub catalog_json: String,
    pub lifecycle: RunScopeLifecycle,
    pub end_settled: bool,
    /// The members of the open answer that come from the plan's step hooks,
    /// as they were when the program started. `None` without such hooks.
    pub program_hooks_json: Option<String>,
}

impl OwnedRunScope {
    pub fn owner(&self) -> RunScopeOwner {
        match (&self.agent_id, &self.task_id) {
            (Some(id), None) => RunScopeOwner::Head(id.clone()),
            (None, Some(id)) => RunScopeOwner::Worker(id.clone()),
            _ => unreachable!("run rows require exactly one owner"),
        }
    }
}

pub struct OwnedRunScopeInsert {
    pub inserted: bool,
    pub row: OwnedRunScope,
}

const COLUMNS: &str = "run_id,agent_id,invoking_ref,invoking_epoch,scope_ref,scope_epoch,expires_at_ms,catalog_json,lifecycle,end_settled,task_id,outer_call_key,program_hooks_json";
fn active_query() -> String {
    format!("SELECT {COLUMNS} FROM codemode_run_scope WHERE lifecycle!='terminal' ORDER BY run_id")
}

fn unsettled_query() -> String {
    format!("SELECT {COLUMNS} FROM codemode_run_scope WHERE lifecycle='terminal' AND end_settled=0 ORDER BY run_id")
}

fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<OwnedRunScope> {
    let lifecycle: String = row.get(8)?;
    let agent_id: Option<String> = row.get(1)?;
    let task_id: Option<String> = row.get(10)?;
    if agent_id.is_some() == task_id.is_some() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(OwnedRunScope {
        run_id: row.get(0)?,
        outer_call_key: row.get(11)?,
        agent_id,
        task_id,
        invoking_ref: row.get(2)?,
        invoking_epoch: crate::sql_int::get(row, 3)?,
        scope_ref: row.get(4)?,
        scope_epoch: row.get(5)?,
        expires_at_ms: row.get(6)?,
        catalog_json: row.get(7)?,
        lifecycle: match lifecycle.as_str() {
            "opening" => RunScopeLifecycle::Opening,
            "running" => RunScopeLifecycle::Running,
            "terminal" => RunScopeLifecycle::Terminal,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        end_settled: row.get(9)?,
        program_hooks_json: row.get(12)?,
    })
}

impl AlfonsoCoreStore {
    pub fn insert_owned_run_scope(
        &self,
        run: &NewOwnedRunScope,
    ) -> Result<OwnedRunScopeInsert, CoreStoreError> {
        self.insert_owned_run_scope_with_hooks(run, None)
    }

    /// `program_hooks_json` stays with the run, so that a repeated open and a
    /// new publication of its scope see the hooks the program started with.
    pub fn insert_owned_run_scope_with_hooks(
        &self,
        run: &NewOwnedRunScope,
        program_hooks_json: Option<&str>,
    ) -> Result<OwnedRunScopeInsert, CoreStoreError> {
        let (agent_id, task_id) = match &run.owner {
            RunScopeOwner::Head(id) => (Some(id), None),
            RunScopeOwner::Worker(id) => (None, Some(id)),
        };
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let inserted = tx.execute(
                "INSERT INTO codemode_run_scope (run_id,agent_id,invoking_ref,invoking_epoch,scope_ref,scope_epoch,expires_at_ms,catalog_json,lifecycle,task_id,outer_call_key,program_hooks_json)
                 VALUES (?1,?2,?3,?4,'run:' || ?1,1,?5,?6,'opening',?7,?8,?9) ON CONFLICT(run_id) DO NOTHING",
                params![run.run_id,agent_id,run.invoking_ref,crate::sql_int::bind(run.invoking_epoch)?,run.expires_at_ms,run.catalog_json,task_id,run.outer_call_key,program_hooks_json],
            )? == 1;
            let row = tx.query_row(&format!("SELECT {COLUMNS} FROM codemode_run_scope WHERE run_id=?1"), [&run.run_id], read_row)?;
            tx.commit()?;
            Ok(OwnedRunScopeInsert { inserted, row })
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn owned_run_scope(&self, run_id: &str) -> Result<Option<OwnedRunScope>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("SELECT {COLUMNS} FROM codemode_run_scope WHERE run_id=?1"),
                [run_id],
                read_row,
            )
            .optional()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn start_run_scope(&self, run_id: &str) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| conn.execute("UPDATE codemode_run_scope SET lifecycle='running' WHERE run_id=?1 AND lifecycle='opening'", [run_id]).map(|n| n == 1))
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn end_run_scope(&self, run_id: &str) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| conn.execute("UPDATE codemode_run_scope SET lifecycle='terminal' WHERE run_id=?1 AND lifecycle!='terminal'", [run_id]).map(|n| n == 1))
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn end_head_run_scopes(&self, scope_ref: &str) -> Result<usize, CoreStoreError> {
        self.end_invoking_run_scopes(scope_ref)
    }

    pub fn end_invoking_run_scopes(&self, scope_ref: &str) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| conn.execute("UPDATE codemode_run_scope SET lifecycle='terminal' WHERE invoking_ref=?1 AND lifecycle!='terminal'", [scope_ref]))
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn active_owned_run_scopes(&self) -> Result<Vec<OwnedRunScope>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(&active_query())?
                .query_map([], read_row)?
                .collect()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn settle_run_scope_end(&self, run_id: &str) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| conn.execute("UPDATE codemode_run_scope SET end_settled=1 WHERE run_id=?1 AND lifecycle='terminal' AND end_settled=0", [run_id]).map(|n| n == 1))
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn running_owned_run_scopes(
        &self,
        now_ms: i64,
    ) -> Result<Vec<OwnedRunScope>, CoreStoreError> {
        self.with_read(|conn| conn.prepare(&format!("SELECT {COLUMNS} FROM codemode_run_scope WHERE lifecycle='running' AND expires_at_ms>?1 ORDER BY run_id"))?.query_map([now_ms], read_row)?.collect())
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Once per process, before connecting to the daemon: retire previous run
    /// scope versions so a full sync cannot authorize an abandoned program.
    pub fn restart_run_scopes(&self) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE codemode_run_scope SET lifecycle='terminal' WHERE lifecycle!='terminal'",
                [],
            )
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn unsettled_owned_run_scopes(&self) -> Result<Vec<OwnedRunScope>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(&unsettled_query())?
                .query_map([], read_row)?
                .collect()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, ScratchDir};

    #[test]
    fn active_and_unsettled_scopes_scan_only_live_index_entries() {
        let scratch = ScratchDir::new("unsettled-scope-plan");
        let descriptor = dev_descriptor(
            "run-scope-tests",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .with_conn(|c| {
                c.execute_batch(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096)
             INSERT INTO codemode_run_scope(run_id,agent_id,invoking_ref,invoking_epoch,scope_ref,
                 scope_epoch,expires_at_ms,catalog_json,lifecycle,end_settled)
             SELECT 'settled-'||i,'head','invoking',1,'scope-'||i,1,1,'[]','terminal',1 FROM n;
             INSERT INTO codemode_run_scope(run_id,agent_id,task_id,invoking_ref,invoking_epoch,
                 scope_ref,scope_epoch,expires_at_ms,catalog_json,lifecycle,end_settled) VALUES
                 ('ready-z',NULL,'task','worker-ref',2,'scope-z',3,1,'[1]','terminal',0),
                 ('ready-a','head',NULL,'head-ref',4,'scope-a',5,1,'[2]','terminal',0),
                 ('opening','head',NULL,'head-ref',1,'scope-opening',1,1,'[]','opening',0),
                 ('running','head',NULL,'head-ref',1,'scope-running',1,1,'[]','running',0),
                 ('opening-settled','head',NULL,'head-ref',1,'scope-opening-settled',1,1,'[]','opening',1),
                 ('running-settled','head',NULL,'head-ref',1,'scope-running-settled',1,1,'[]','running',1);",
                )
            })
            .unwrap();
        let rows = store.unsettled_owned_run_scopes().unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row.run_id.as_str())
                .collect::<Vec<_>>(),
            ["ready-a", "ready-z"]
        );
        assert_eq!(rows[0].owner(), RunScopeOwner::Head("head".into()));
        assert_eq!(rows[1].owner(), RunScopeOwner::Worker("task".into()));
        assert_eq!(rows[0].catalog_json, "[2]");
        assert_eq!(rows[1].catalog_json, "[1]");
        // Expiry does not settle an end; both expired terminal rows still need cleanup.
        assert!(rows
            .iter()
            .all(|row| row.expires_at_ms == 1 && !row.end_settled));
        let active = store.active_owned_run_scopes().unwrap();
        assert_eq!(
            active
                .iter()
                .map(|row| row.run_id.as_str())
                .collect::<Vec<_>>(),
            ["opening", "opening-settled", "running", "running-settled"]
        );
        assert!(active.iter().all(|row| row.expires_at_ms == 1));
        store
            .with_read(|c| {
                for (sql, expected) in [(active_query(), &active), (unsettled_query(), &rows)] {
                    let details = c
                        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map([], |r| r.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    assert!(
                        details
                            .iter()
                            .any(|detail| detail.contains("codemode_run_scope_live_idx")),
                        "{details:?}"
                    );
                    assert!(
                        details
                            .iter()
                            .all(|detail| !detail.contains("USE TEMP B-TREE")),
                        "{details:?}"
                    );
                    let mut statement = c.prepare(&sql)?;
                    let selected = statement
                        .query_map([], read_row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    assert_eq!(&selected, expected);
                    let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
                    assert!(
                        steps < 200,
                        "{sql}: {steps} VM steps over settled history, {details:?}"
                    );
                }
                Ok(())
            })
            .unwrap();
        for row in &rows {
            assert!(store.settle_run_scope_end(&row.run_id).unwrap());
        }
        assert!(store.unsettled_owned_run_scopes().unwrap().is_empty());
        assert_eq!(store.active_owned_run_scopes().unwrap(), active);
        for row in &active {
            assert!(store.end_run_scope(&row.run_id).unwrap());
            if !row.end_settled {
                assert!(store.settle_run_scope_end(&row.run_id).unwrap());
            }
        }
        store
            .with_read(|c| {
                for sql in [active_query(), unsettled_query()] {
                    let mut statement = c.prepare(&sql)?;
                    assert_eq!(statement.query_map([], read_row)?.count(), 0);
                    let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
                    assert!(steps < 25, "{sql}: empty live scan took {steps} VM steps");
                }
                Ok(())
            })
            .unwrap();
    }
}
