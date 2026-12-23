use rusqlite::{Connection, OptionalExtension};

use crate::{startup_indexes::TASK_OUTPUT_PARENT_DIRECTORY, AlfonsoCoreStore, CoreStoreError};

const NEXT_TASK_PARENT: &str = "SELECT parent_directory \
    FROM manager_task INDEXED BY manager_task_output_parent_directory_idx \
    WHERE parent_directory > ?1 ORDER BY parent_directory LIMIT 1";
const NEXT_CONSULT_CALLER: &str = "SELECT caller_directory \
    FROM consult INDEXED BY board_version_consult_directory_idx \
    WHERE caller_directory > ?1 ORDER BY caller_directory LIMIT 1";

impl AlfonsoCoreStore {
    pub fn task_output_parent_directories(
        &self,
        after: &str,
        limit: usize,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            // This sweep is optional while the deferred index builds. Do not scan task history.
            if !TASK_OUTPUT_PARENT_DIRECTORY.present(conn)? {
                return Ok(Vec::new());
            }
            directory_page(conn, NEXT_TASK_PARENT, after, limit)
        })
    }

    pub fn consult_output_caller_directories(
        &self,
        after: &str,
        limit: usize,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| directory_page(conn, NEXT_CONSULT_CALLER, after, limit))
    }

    pub fn has_live_task_output_owner(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1
                 AND COALESCE(task_state,status_snapshot) NOT IN ('completed','error','cancelled','interrupt'))",
                [id],
                |row| row.get(0),
            )
        })
    }

    pub fn has_live_consult_output_owner(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1
                 AND phase NOT IN ('done','failed','superseded'))",
                [id],
                |row| row.get(0),
            )
        })
    }
}

fn directory_page(
    conn: &Connection,
    sql: &str,
    after: &str,
    limit: usize,
) -> rusqlite::Result<Vec<String>> {
    // Seek past each key instead of walking all rows that share it. A folder with years
    // of history costs the same to visit as a folder with only one task or consult.
    let mut statement = conn.prepare_cached(sql)?;
    let mut directories: Vec<String> = Vec::new();
    for _ in 0..limit {
        let key = directories.last().map(String::as_str).unwrap_or(after);
        let next: Option<String> = statement.query_row([key], |row| row.get(0)).optional()?;
        let Some(next) = next else { break };
        directories.push(next);
    }
    Ok(directories)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_output_directory_queries_seek_covering_indexes() {
        let directory = crate::ScratchDir::new("output-directory-plans");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "output-directory-plans",
            directory.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_read(|conn| {
                assert!(!TASK_OUTPUT_PARENT_DIRECTORY.present(conn)?);
                Ok(())
            })
            .unwrap();
        assert!(store
            .task_output_parent_directories("", 64)
            .unwrap()
            .is_empty());
        store.prepare_deferred_migration_indexes().unwrap();
        store
            .with_read(|conn| {
                for (sql, index) in [
                    (NEXT_TASK_PARENT, "manager_task_output_parent_directory_idx"),
                    (NEXT_CONSULT_CALLER, "board_version_consult_directory_idx"),
                ] {
                    assert!(sql.contains(&format!("INDEXED BY {index}")));
                    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let plan = stmt
                        .query_map(["/previous"], |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    assert_eq!(plan.len(), 1, "{plan:?}");
                    assert!(
                        plan[0].starts_with("SEARCH ")
                            && plan[0].contains(&format!("COVERING INDEX {index}")),
                        "{plan:?}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}
