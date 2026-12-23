use rusqlite::Connection;

use crate::startup_indexes::{index_present, EXECUTION_ORIGIN_NULL_INDEX};

const MISSING_ORIGIN_SQL: &str = "SELECT EXISTS (
    SELECT 1 FROM work_item_executions INDEXED BY work_execution_missing_origin_idx
    WHERE origin_directory IS NULL
)";

fn repair_sql(indexed: bool) -> String {
    let hint = if indexed {
        "INDEXED BY work_execution_missing_origin_idx"
    } else {
        ""
    };
    format!(
        "UPDATE work_item_executions AS execution {hint}
         SET origin_directory = (
           SELECT task.parent_directory FROM manager_task task
           WHERE task.background_task_id=execution.background_task_id
             AND task.parent_directory IS NOT NULL
             AND task.parent_directory!=''
         )
         WHERE execution.origin_directory IS NULL
           AND EXISTS (
             SELECT 1 FROM manager_task task
             WHERE task.background_task_id=execution.background_task_id
               AND task.parent_directory IS NOT NULL
               AND task.parent_directory!=''
           )"
    )
}

/// Stamp retained execution rows with their caller directory after both the work
/// graph and manager schemas are available. Rows whose task has no parent origin
/// remain NULL and therefore fail closed in project-scoped list reads.
pub(crate) fn backfill_work_execution_origins(conn: &Connection) -> rusqlite::Result<usize> {
    // On the first open before the deferred index builds, preserve the repair
    // rather than leaving project lists incomplete until the next open.
    let indexed = index_present(conn, EXECUTION_ORIGIN_NULL_INDEX)?;
    if indexed && !conn.query_row(MISSING_ORIGIN_SQL, [], |row| row.get::<_, bool>(0))? {
        return Ok(0);
    }
    conn.execute(&repair_sql(indexed), [])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn execution_origin_boot_probe_and_repair_seek_only_missing_origins() {
        let scratch = crate::ScratchDir::new("execution-origin-probe");
        let desc = crate::dev_descriptor(
            "execution-origin-probe",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&desc).unwrap();
        store.with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                    VALUES ('item','task','Origin fixture','in_progress',1,1);
                 INSERT INTO manager_task(background_task_id,parent_directory,task_state,status_snapshot,time_created,time_updated)
                    VALUES ('known','/restored','running','running',1,1),('unknown',NULL,'running','running',1,1);
                 INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory,adoption_state)
                    VALUES ('known','item','known',1,'/old','superseded_by_adoption'),('unknown','item','unknown',2,'/old',NULL);"
            )
        }).unwrap();
        store.prepare_deferred_migration_indexes().unwrap();

        store
            .with_conn(|conn| {
                for sql in [MISSING_ORIGIN_SQL, &repair_sql(true)] {
                    let plan = conn
                        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map([], |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                        .join("\n");
                    assert!(
                        plan.lines().any(|line| line.starts_with("SEARCH ")
                            && line.contains(EXECUTION_ORIGIN_NULL_INDEX)),
                        "{plan}"
                    );
                    assert!(
                        !plan.contains("SCAN execution")
                            && !plan.contains("SCAN work_item_executions"),
                        "{plan}"
                    );
                }
                assert!(!conn.query_row(MISSING_ORIGIN_SQL, [], |row| row.get::<_, bool>(0))?);
                assert_eq!(backfill_work_execution_origins(conn)?, 0);
                conn.execute_batch("UPDATE work_item_executions SET origin_directory=NULL;")
            })
            .unwrap();
        drop(store);

        let reopened = crate::open_migrated_for_tests(&desc).unwrap();
        reopened
            .with_read(|conn| {
                let origins = conn
                    .prepare("SELECT origin_directory FROM work_item_executions ORDER BY id")?
                    .query_map([], |row| row.get::<_, Option<String>>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(origins, [Some("/restored".to_owned()), None]);
                Ok(())
            })
            .unwrap();
    }
}
