//! The reclaim sweep's candidate query, kept in its own file so the plan
//! regression and the store share one statement text.

use super::{err, AlfonsoCoreStore, ManagerStoreError, Value};

/// Finalized unreclaimed worktree rows that still need cleanup, oldest first.
/// Projects only the columns the reclaim pass reads so already-cleaned rows never
/// enter the sorter with their launch payloads.
///
/// `json_valid` must guard `json_type`: SQLite raises `malformed JSON` on invalid
/// text, while the reclaim predicate treats a serde parse failure as "not yet
/// cleaned" and keeps the row. `json_type(...) IS NOT 'integer'` matches the
/// Rust `as_i64()` check (absent, string, bool, real, and JSON null all stay).
/// The query-plan regression exercises this statement text, not a copy of it.
pub const LIST_WORKTREE_RECLAIM_CANDIDATES_SQL: &str =
    "SELECT background_task_id, session_id, task_state, status_snapshot, terminal_reason, \
     worktree_json, worktree_version, finalized_at, time_updated, completed_at \
     FROM manager_task INDEXED BY manager_task_worktree_cleanup_pending_idx \
     WHERE worktree_json IS NOT NULL AND worktree_json != '' \
       AND finalized_at IS NOT NULL \
       AND worktree_reclaimed_at IS NULL \
       AND CASE WHEN json_valid(worktree_json) \
                THEN json_type(worktree_json,'$.cleanupCompletedAt') \
                ELSE NULL END IS NOT 'integer' \
     ORDER BY time_updated";

impl AlfonsoCoreStore {
    /// Only the ID and checkout path are needed to veto removal of a shared checkout.
    pub fn list_unfinalized_worktree_paths(
        &self,
    ) -> Result<Vec<(String, String)>, ManagerStoreError> {
        self.with_read(load_unfinalized_worktree_paths).map_err(err)
    }
}

fn load_unfinalized_worktree_paths(
    c: &rusqlite::Connection,
) -> rusqlite::Result<Vec<(String, String)>> {
    let mut statement = c.prepare_cached(
        "SELECT background_task_id, worktree_json FROM manager_task
         WHERE worktree_json IS NOT NULL AND worktree_json != ''
           AND finalized_at IS NULL AND worktree_reclaimed_at IS NULL
         ORDER BY time_updated",
    )?;
    let mut rows = statement.query([])?;
    let mut paths = Vec::new();
    while let Some(row) = rows.next()? {
        let json: String = row.get(1)?;
        // Use the same JSON parser as the worktree runtime, including for legacy rows.
        if let Ok(value) = serde_json::from_str::<Value>(&json) {
            if let Some(path) = value["path"].as_str() {
                paths.push((row.get(0)?, path.to_owned()));
            }
        }
    }
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    #[test]
    fn checkout_owner_projection_reads_no_run_columns() {
        let scratch = crate::ScratchDir::new("checkout-owner-projection");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "checkout-owner-projection",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(|c| c.execute_batch(
            r#"INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,
                 worktree_json,finalized_at,worktree_reclaimed_at,substrate_run_json)
               VALUES ('active','{}',1,1,'{"path":"/checkout"}',NULL,NULL,printf('%.*c',65536,'x')),
                      ('final','{}',1,2,'{"path":"/checkout"}',2,NULL,NULL),
                      ('reclaimed','{}',1,3,'{"path":"/checkout"}',NULL,3,NULL),
                      ('malformed','{}',1,4,'{',NULL,NULL,NULL),
                      ('missing','{}',1,5,'{}',NULL,NULL,NULL),
                      ('nontext','{}',1,6,'{"path":42}',NULL,NULL,NULL);"#,
        )).unwrap();
        let expected = vec![("active".to_owned(), "/checkout".to_owned())];
        assert_eq!(store.list_unfinalized_worktree_paths().unwrap(), expected);
        assert_eq!(store.full_row_worktree_list_call_count(), 0);
        store
            .with_conn_mut(|c| {
                c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                    AuthAction::Read {
                        table_name: "manager_task",
                        column_name,
                    } if !matches!(
                        column_name,
                        "background_task_id"
                            | "worktree_json"
                            | "finalized_at"
                            | "worktree_reclaimed_at"
                            | "time_updated"
                    ) =>
                    {
                        Authorization::Deny
                    }
                    _ => Authorization::Allow,
                }))?;
                let result = load_unfinalized_worktree_paths(c);
                c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
                assert_eq!(result?, expected);
                Ok(())
            })
            .unwrap();
    }
}
