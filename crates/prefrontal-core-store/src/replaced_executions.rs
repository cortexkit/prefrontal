//! Retire executions that a newer execution of the same work item replaced while they
//! were still non-terminal.
//!
//! A `work run` retry may start a new execution while an earlier one is parked rather
//! than ended, for example after a host crash. Without this, the earlier execution keeps
//! its non-terminal manager state, so worker liveness and the owned-execution stall
//! monitor keep watching it after its replacement has delivered.
//!
//! Retiring marks the execution row `superseded_by_relaunch` and records the
//! replacement in `work_execution_relaunch`. It never touches the work item, the
//! replacing execution, or any git ref: the earlier checkout's branch and preserved
//! refs stay where they were, so `continue_from` can still name it.

use std::sync::LazyLock;

use rusqlite::{params, Connection};

use crate::AlfonsoCoreStore;
use prefrontal_core::manager::store::ManagerStoreError;

/// An earlier execution whose item has a newer execution while its own manager task
/// is still non-terminal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacedExecution {
    pub work_item_id: String,
    pub background_task_id: String,
    /// The newest execution of the same item, recorded as the replacement.
    pub replaced_by: String,
}

// Standalone items only: campaign slices are dispatched and re-armed by the campaign
// controller, which decides on its own what happens to an earlier attempt.
// An execution already marked `superseded_by_relaunch` is selected again while its
// manager task is still non-terminal, so a stop that did not land is retried.
// Only a strictly newer execution replaces another: two executions recorded in the
// same millisecond have no reliable order, and retiring the wrong one would stop the
// replacement.
fn replaced_executions_query(source: &str, item_filter: &str) -> String {
    format!(
        "SELECT x.work_item_id,x.background_task_id,
       (SELECT y.background_task_id FROM work_item_executions y
         WHERE y.work_item_id=x.work_item_id AND y.adoption_state IS NULL
           AND y.background_task_id!=x.background_task_id
           AND y.created_at>x.created_at
         ORDER BY y.created_at DESC,y.id DESC LIMIT 1) AS replaced_by
     FROM {source} ON x.background_task_id=t.background_task_id
     JOIN work_items w ON w.id=x.work_item_id
     WHERE t.finalized_at IS NULL
       AND COALESCE(t.task_state,t.status_snapshot)
           NOT IN ('completed','error','cancelled','timeout','interrupt')
       AND x.adoption_state IS NULL
       AND (x.terminal_state IS NULL OR x.terminal_state='superseded_by_relaunch')
       AND w.campaign_id IS NULL
       {item_filter}
       AND replaced_by IS NOT NULL
      ORDER BY x.work_item_id,x.created_at,x.id"
    )
}

pub(crate) fn replaced_executions_sql(work_item_id: Option<&str>) -> &'static str {
    static SCOPED: LazyLock<String> = LazyLock::new(|| {
        replaced_executions_query(
            "manager_task t JOIN work_item_executions x",
            "AND x.work_item_id=?1",
        )
    });
    // On the recovery pass, start from tasks that might still need to stop.
    // An ordinary join can make SQLite walk every historical standalone item.
    static RECOVERY: LazyLock<String> = LazyLock::new(|| {
        replaced_executions_query(
            "manager_task t INDEXED BY manager_task_work_status_owner_idx
             CROSS JOIN work_item_executions x",
            "",
        )
    });
    if work_item_id.is_some() {
        &SCOPED
    } else {
        &RECOVERY
    }
}

/// Mark every replaced, still non-terminal execution (of one item, or of every item)
/// as superseded by the newest execution of its item. Idempotent: a second call
/// changes nothing and returns the executions whose manager task is still not
/// terminal, so the caller can finish stopping them.
pub(crate) fn retire_replaced_executions_tx(
    connection: &Connection,
    work_item_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<Vec<ReplacedExecution>> {
    let replaced = {
        let mut statement = connection.prepare_cached(replaced_executions_sql(work_item_id))?;
        let rows = statement
            .query_map(rusqlite::params_from_iter(work_item_id), |row| {
                Ok(ReplacedExecution {
                    work_item_id: row.get(0)?,
                    background_task_id: row.get(1)?,
                    replaced_by: row.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    for execution in &replaced {
        connection.execute(
            "UPDATE work_item_executions
             SET terminal_state='superseded_by_relaunch',terminalized_at=?1
             WHERE work_item_id=?2 AND background_task_id=?3 AND terminal_state IS NULL",
            params![now, execution.work_item_id, execution.background_task_id],
        )?;
        // The edge names the replacement. The launch key column is required, so a
        // launch without one records a key derived from the replacement's id.
        connection.execute(
            "INSERT OR IGNORE INTO work_execution_relaunch
             (prior_background_task_id,relaunched_background_task_id,
              launch_idempotency_key,caller_session_id,created_at)
             SELECT ?1,t.background_task_id,
                    COALESCE(t.launch_idempotency_key,'same-item-retry:'||t.background_task_id),
                    COALESCE(t.parent_session_id,''),?3
             FROM manager_task t WHERE t.background_task_id=?2",
            params![execution.background_task_id, execution.replaced_by, now],
        )?;
    }
    Ok(replaced)
}

impl AlfonsoCoreStore {
    /// Retire replaced executions in one transaction and return those whose manager
    /// task still has to be stopped. `work_item_id` limits the pass to one item.
    pub fn retire_replaced_executions(
        &self,
        work_item_id: Option<&str>,
        now: i64,
    ) -> Result<Vec<ReplacedExecution>, ManagerStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let replaced = retire_replaced_executions_tx(&tx, work_item_id, now)?;
            tx.commit()?;
            Ok(replaced)
        })
        .map_err(|error| ManagerStoreError(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    const OWNER: &str = "agent_replaced_owner";
    // Far enough after every fixture time that any quiet worker has stalled.
    const LATER: i64 = 10_000_000_000;

    fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
        let dir = ScratchDir::new("replaced-executions");
        let store = open_migrated_for_tests(&dev_descriptor(
            "replaced-executions",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        (dir, store)
    }

    fn seed_task(
        c: &Connection,
        item: &str,
        task: &str,
        state: &str,
        at: i64,
    ) -> rusqlite::Result<()> {
        c.execute(
            "INSERT OR IGNORE INTO work_items(id,type,title,status,created_by,created_at,updated_at)
             VALUES(?1,'task','retried leaf','open','head',?2,?2)",
            params![item, at],
        )?;
        c.execute(
            "INSERT INTO manager_task(background_task_id,parent_session_id,agent,substrate,task_state,
                status_snapshot,recovery_state,time_created,time_updated)
             VALUES(?1,'head','mason','broca',?2,?2,?3,?4,?4)",
            params![
                task,
                state,
                if state == "completed" { "terminal" } else { "detached" },
                at
            ],
        )?;
        c.execute(
            "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
             VALUES('wex_'||?2,?1,?2,?3)",
            params![item, task, at],
        )?;
        c.execute(
            "INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('task',?1,?2,?3)",
            params![task, OWNER, at],
        )?;
        Ok(())
    }

    fn terminal_state(store: &AlfonsoCoreStore, task: &str) -> (Option<String>, Option<i64>) {
        store
            .with_conn(|c| {
                c.query_row(
                    "SELECT terminal_state,terminalized_at FROM work_item_executions WHERE background_task_id=?1",
                    [task],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap()
    }

    fn edges(store: &AlfonsoCoreStore) -> Vec<(String, String)> {
        store
            .with_conn(|c| {
                c.prepare(
                    "SELECT prior_background_task_id,relaunched_background_task_id
                     FROM work_execution_relaunch ORDER BY 1,2",
                )?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
            })
            .unwrap()
    }

    /// A worker cut by a host crash still reads detached_running after its item was
    /// retried and the retry delivered. The repair retires it, the stall pass stops
    /// naming it, and an item with a single execution is left alone.
    #[test]
    fn repair_retires_a_parked_execution_its_retry_replaced() {
        let (_dir, store) = fixture();
        store
            .with_conn(|c| {
                seed_task(c, "wi_retried", "bg_parked", "detached_running", 1_000)?;
                seed_task(c, "wi_retried", "bg_retry", "completed", 2_000)?;
                seed_task(c, "wi_single", "bg_single", "detached_running", 1_000)
            })
            .unwrap();
        assert!(store
            .owned_task_stall("bg_parked", LATER)
            .unwrap()
            .is_some());
        assert!(store
            .owned_task_stall("bg_single", LATER)
            .unwrap()
            .is_some());

        let replaced = store.retire_replaced_executions(None, 5_000).unwrap();
        let expected = vec![ReplacedExecution {
            work_item_id: "wi_retried".into(),
            background_task_id: "bg_parked".into(),
            replaced_by: "bg_retry".into(),
        }];
        assert_eq!(replaced, expected);
        assert_eq!(
            terminal_state(&store, "bg_parked"),
            (Some("superseded_by_relaunch".into()), Some(5_000))
        );
        assert_eq!(
            edges(&store),
            [("bg_parked".to_owned(), "bg_retry".to_owned())]
        );
        assert!(store
            .owned_task_stall("bg_parked", LATER)
            .unwrap()
            .is_none());
        // The replacement and the single-execution item are untouched.
        assert_eq!(terminal_state(&store, "bg_retry"), (None, None));
        assert_eq!(terminal_state(&store, "bg_single"), (None, None));
        assert!(store
            .owned_task_stall("bg_single", LATER)
            .unwrap()
            .is_some());
        let status: String = store
            .with_conn(|c| {
                c.query_row(
                    "SELECT status FROM work_items WHERE id='wi_retried'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(status, "open");

        // Repeating the pass changes nothing; it still names the execution whose
        // manager task has not been stopped yet, and nothing once it has.
        assert_eq!(
            store.retire_replaced_executions(None, 6_000).unwrap(),
            expected
        );
        assert_eq!(terminal_state(&store, "bg_parked").1, Some(5_000));
        assert_eq!(edges(&store).len(), 1);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled',
                        recovery_state='terminal' WHERE background_task_id='bg_parked'",
                    [],
                )
            })
            .unwrap();
        assert!(store
            .retire_replaced_executions(None, 7_000)
            .unwrap()
            .is_empty());
    }

    /// Only a strictly newer execution replaces another, and a pass scoped to one
    /// item leaves every other item alone.
    #[test]
    fn scoped_pass_and_same_time_executions_retire_nothing_else() {
        let (_dir, store) = fixture();
        store
            .with_conn(|c| {
                seed_task(c, "wi_tied", "bg_tied_a", "detached_running", 1_000)?;
                seed_task(c, "wi_tied", "bg_tied_b", "detached_running", 1_000)?;
                seed_task(c, "wi_other", "bg_other_old", "detached_running", 1_000)?;
                seed_task(c, "wi_other", "bg_other_new", "pending", 2_000)?;
                let old_sql = replaced_executions_query(
                    "manager_task t JOIN work_item_executions x",
                    "AND (?1 IS NULL OR x.work_item_id=?1)",
                );
                let select = |sql: &str, bindings: &[Option<&str>]| {
                    c.prepare(sql)?
                        .query_map(rusqlite::params_from_iter(bindings), |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, String>(2)?,
                            ))
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()
                };
                for item in [None, Some("wi_other"), Some("wi_tied"), Some("missing")] {
                    let scoped = if item.is_some() {
                        std::slice::from_ref(&item)
                    } else {
                        &[]
                    };
                    assert_eq!(
                        select(replaced_executions_sql(item), scoped)?,
                        select(&old_sql, &[item])?
                    );
                }
                Ok(())
            })
            .unwrap();
        assert!(store
            .retire_replaced_executions(Some("wi_tied"), 5_000)
            .unwrap()
            .is_empty());
        assert_eq!(terminal_state(&store, "bg_other_old"), (None, None));
        assert_eq!(
            store
                .retire_replaced_executions(Some("wi_other"), 5_000)
                .unwrap(),
            [ReplacedExecution {
                work_item_id: "wi_other".into(),
                background_task_id: "bg_other_old".into(),
                replaced_by: "bg_other_new".into(),
            }]
        );
        assert_eq!(terminal_state(&store, "bg_other_new"), (None, None));
    }

    #[test]
    fn recovery_selection_ignores_finalized_history_but_retries_marked_replacement() {
        use rusqlite::StatementStatus;

        let (_dir, store) = fixture();
        store
            .with_conn(|c| {
                for i in 0..29 {
                    seed_task(
                        c,
                        &format!("wi_live_{i}"),
                        &format!("bg_live_{i}"),
                        "pending",
                        1,
                    )?;
                }
                seed_task(c, "wi_retried", "bg_parked", "detached_running", 1)?;
                seed_task(c, "wi_retried", "bg_retry", "completed", 2)?;
                c.execute(
                    "UPDATE manager_task SET finalized_at=3 WHERE background_task_id='bg_retry'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let expected = [ReplacedExecution {
            work_item_id: "wi_retried".into(),
            background_task_id: "bg_parked".into(),
            replaced_by: "bg_retry".into(),
        }];
        assert_eq!(store.retire_replaced_executions(None, 4).unwrap(), expected);
        assert_eq!(
            terminal_state(&store, "bg_parked").0.as_deref(),
            Some("superseded_by_relaunch")
        );

        let selection = |item: Option<&str>| {
            store
                .with_read(|c| {
                    let mut stmt = c.prepare(replaced_executions_sql(item))?;
                    let rows = stmt
                        .query_map(rusqlite::params_from_iter(item), |r| r.get::<_, String>(1))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    assert_eq!(rows, ["bg_parked"]);
                    Ok(stmt.get_status(StatementStatus::VmStep))
                })
                .unwrap()
        };
        let scopes = [None, Some("wi_retried")];
        let before = scopes.map(selection);
        store
            .with_conn(|c| {
                let tx = c.unchecked_transaction()?;
                for i in 0..5_000 {
                    let task = format!("bg_history_{i}");
                    seed_task(&tx, &format!("wi_history_{i}"), &task, "completed", 1)?;
                    tx.execute("UPDATE manager_task SET finalized_at=2 WHERE background_task_id=?1", [&task])?;
                    tx.execute("UPDATE work_item_executions SET terminal_state='settled',terminalized_at=2 WHERE background_task_id=?1", [&task])?;
                }
                tx.commit()
            })
            .unwrap();
        for (i, scope) in scopes.into_iter().enumerate() {
            let after = selection(scope);
            assert!(
                after <= before[i] + 128,
                "selection for {scope:?} grew from {} to {after} steps",
                before[i]
            );
        }
        assert_eq!(store.retire_replaced_executions(None, 5).unwrap(), expected);
        assert_eq!(terminal_state(&store, "bg_parked").1, Some(4));
    }
}
