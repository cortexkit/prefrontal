//! Provisional project identities awaiting revalidation.
//!
//! A row is stamped with a provisional, directory-derived project id when the
//! project registry could not answer at stamp time. The module's revalidation
//! loop later loads those rows here, asks the registry about each row's stored
//! origin directory, and clears the flag through [`AlfonsoCoreStore::clear_provisional_project_id`]
//! when the registry answers with the same id.
//!
//! Every identity-carrying role shares one column shape (an id, a provisional
//! flag, a since-timestamp, and the origin the id was stamped from), so one
//! table-driven loader and one compare-and-set writer serve them all rather
//! than a copy per table. The task worktree identity lives inside the
//! `worktree_json` document instead of in columns and has its own statements.

use rusqlite::{params, Connection, ToSql};

use crate::{startup_indexes::TASK_PARENT_PROVISIONAL, AlfonsoCoreStore, CoreStoreError};

/// Durable roles that can hold a provisional project id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ProvisionalIdentityRole {
    PeerMessageRecipient,
    ManagerTaskParent,
    ConsultCaller,
    PrimarySessionEvidence,
    TaskWorktree,
}

impl ProvisionalIdentityRole {
    pub const ALL: [Self; 5] = [
        Self::PeerMessageRecipient,
        Self::ManagerTaskParent,
        Self::ConsultCaller,
        Self::PrimarySessionEvidence,
        Self::TaskWorktree,
    ];

    fn recheck_key(self) -> &'static str {
        match self {
            Self::PeerMessageRecipient => "peer_message_recipient",
            Self::ManagerTaskParent => "manager_task_parent",
            Self::ConsultCaller => "consult_caller",
            Self::PrimarySessionEvidence => "primary_session_evidence",
            Self::TaskWorktree => "task_worktree",
        }
    }
}

/// One provisional identity as stored. `record_key` is the row's primary key
/// as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionalIdentityRow {
    pub role: ProvisionalIdentityRole,
    pub record_key: String,
    pub project_id: String,
    pub provisional_since: i64,
    /// The directory the id was stamped from. `None` when the row stored none.
    pub origin: Option<String>,
    /// The wall-clock deadline from the last mismatched answer for this exact snapshot.
    pub recheck_at_ms: Option<i64>,
}

/// Column layout of one role stored in plain columns.
struct ColumnRole {
    table: &'static str,
    provisional_index: &'static str,
    /// Primary-key column, or `rowid` for a table with no declared key.
    key: &'static str,
    key_is_rowid: bool,
    id: &'static str,
    provisional: &'static str,
    since: &'static str,
    origin: &'static str,
}

fn column_role(role: ProvisionalIdentityRole) -> Option<ColumnRole> {
    let spec = |table, key, key_is_rowid, prefix: &'static str| {
        // Every column role spells its four identity columns with one shared
        // prefix, e.g. `owner_project_id` / `owner_origin_dir`.
        let (id, provisional, since, origin) = match prefix {
            "" => (
                "project_id",
                "project_id_provisional",
                "project_id_provisional_since",
                "origin_dir",
            ),
            "recipient_" => (
                "recipient_project_id",
                "recipient_project_id_provisional",
                "recipient_project_id_provisional_since",
                "recipient_origin_dir",
            ),
            "parent_" => (
                "parent_project_id",
                "parent_project_id_provisional",
                "parent_project_id_provisional_since",
                "parent_origin_dir",
            ),
            "caller_" => (
                "caller_project_id",
                "caller_project_id_provisional",
                "caller_project_id_provisional_since",
                "caller_origin_dir",
            ),
            _ => unreachable!("identity column prefixes are listed above"),
        };
        ColumnRole {
            table,
            provisional_index: match table {
                "peer_messages" => "peer_messages_provisional_identity_idx",
                "manager_task" => "manager_task_parent_provisional_cover_idx",
                "consult" => "consult_provisional_identity_idx",
                "primary_session_evidence" => "primary_session_evidence_provisional_identity_idx",
                _ => unreachable!("provisional identity tables are listed above"),
            },
            key,
            key_is_rowid,
            id,
            provisional,
            since,
            origin,
        }
    };
    Some(match role {
        ProvisionalIdentityRole::PeerMessageRecipient => {
            spec("peer_messages", "id", false, "recipient_")
        }
        ProvisionalIdentityRole::ManagerTaskParent => {
            spec("manager_task", "background_task_id", false, "parent_")
        }
        ProvisionalIdentityRole::ConsultCaller => spec("consult", "consult_id", false, "caller_"),
        ProvisionalIdentityRole::PrimarySessionEvidence => {
            spec("primary_session_evidence", "session_id", false, "")
        }
        ProvisionalIdentityRole::TaskWorktree => return None,
    })
}

fn nonempty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

impl ProvisionalIdentityRole {
    /// The loader's production statement, exposed for query-plan assertions.
    #[doc(hidden)]
    pub fn load_sql(self) -> String {
        let rows = match column_role(self) {
            Some(columns) => format!(
                "SELECT CAST({key} AS TEXT), {id}, {since}, {origin}
             FROM {table} INDEXED BY {index}
             WHERE {provisional} = 1 AND {id} IS NOT NULL AND {since} IS NOT NULL",
                key = columns.key,
                id = columns.id,
                since = columns.since,
                origin = columns.origin,
                table = columns.table,
                index = columns.provisional_index,
                provisional = columns.provisional,
            ),
            None => "SELECT background_task_id,
                        json_extract(worktree_json, '$.projectId'),
                        json_extract(worktree_json, '$.projectIdProvisionalSince'),
                        json_extract(worktree_json, '$.repoRoot')
                 FROM manager_task INDEXED BY manager_task_worktree_provisional_identity_idx
                 WHERE worktree_json IS NOT NULL
                   AND json_valid(worktree_json)
                   AND json_extract(worktree_json, '$.projectIdProvisional') = 1
                   AND json_type(worktree_json, '$.projectId') = 'text'
                   AND json_type(worktree_json, '$.projectIdProvisionalSince') = 'integer'"
                .to_string(),
        };
        format!(
            "WITH provisional(record_key, project_id, provisional_since, origin) AS ({rows})
             SELECT p.*, r.recheck_at_ms FROM provisional p
             LEFT JOIN provisional_identity_recheck r
               ON r.role = '{role}' AND r.record_key = p.record_key
              AND r.project_id = p.project_id AND r.provisional_since = p.provisional_since
              AND r.origin IS NULLIF(p.origin, '')",
            role = self.recheck_key(),
        )
    }
}

fn load_role(
    conn: &Connection,
    role: ProvisionalIdentityRole,
) -> rusqlite::Result<Vec<ProvisionalIdentityRow>> {
    let sql = role.load_sql();
    let mut statement = if role == ProvisionalIdentityRole::ManagerTaskParent {
        conn.prepare_cached(&TASK_PARENT_PROVISIONAL.sql(conn, &sql)?)?
    } else {
        conn.prepare_cached(&sql)?
    };
    let rows = statement
        .query_map([], |row| {
            Ok(ProvisionalIdentityRow {
                role,
                record_key: row.get(0)?,
                project_id: row.get(1)?,
                provisional_since: row.get(2)?,
                origin: nonempty(row.get(3)?),
                recheck_at_ms: row.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows
        .into_iter()
        .filter(|row| !row.record_key.is_empty() && !row.project_id.is_empty())
        .collect())
}

impl AlfonsoCoreStore {
    /// Load every provisional project identity across all durable roles in one
    /// read-pool snapshot, without taking the writer connection.
    pub fn load_provisional_identities(
        &self,
    ) -> Result<Vec<ProvisionalIdentityRow>, CoreStoreError> {
        self.with_read(|conn| {
            let mut rows = Vec::new();
            for role in ProvisionalIdentityRole::ALL {
                rows.extend(load_role(conn, role)?);
            }
            Ok(rows)
        })
    }

    /// Save a mismatch deadline without modifying the provisional identity.
    /// The next load ignores the deadline if the id, stamp time, or origin changed.
    pub fn record_provisional_identity_mismatch(
        &self,
        role: ProvisionalIdentityRole,
        record_key: &str,
        (project_id, provisional_since, origin): (&str, i64, Option<&str>),
        checked_at_ms: i64,
        recheck_at_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "DELETE FROM provisional_identity_recheck WHERE recheck_at_ms <= ?1",
                [checked_at_ms],
            )?;
            tx.execute(
                "INSERT INTO provisional_identity_recheck
                   (role, record_key, project_id, provisional_since, origin, recheck_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(role, record_key) DO UPDATE SET
                     project_id = excluded.project_id,
                     provisional_since = excluded.provisional_since,
                     origin = excluded.origin,
                     recheck_at_ms = excluded.recheck_at_ms",
                params![
                    role.recheck_key(),
                    record_key,
                    project_id,
                    provisional_since,
                    origin,
                    recheck_at_ms
                ],
            )?;
            tx.commit()
        })
    }

    /// Clear one row's provisional flag, but only while the row still holds
    /// exactly the snapshot revalidation checked: the same key, project id,
    /// and provisional-since timestamp, still provisional. A row re-stamped or
    /// re-keyed in the meantime is left alone. Returns whether a row changed.
    pub fn clear_provisional_project_id(
        &self,
        role: ProvisionalIdentityRole,
        record_key: &str,
        expected_project_id: &str,
        expected_provisional_since: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let changed = match column_role(role) {
                Some(columns) => {
                    let rowid;
                    let key: &dyn ToSql = if columns.key_is_rowid {
                        match record_key.parse::<i64>() {
                            Ok(parsed) => {
                                rowid = parsed;
                                &rowid
                            }
                            Err(_) => return Ok(false),
                        }
                    } else {
                        &record_key
                    };
                    tx.execute(
                        &format!(
                            "UPDATE {table}
                             SET {provisional} = 0, {since} = NULL
                             WHERE {key} = ?1 AND {id} = ?2
                               AND {provisional} = 1 AND {since} = ?3",
                            table = columns.table,
                            provisional = columns.provisional,
                            since = columns.since,
                            key = columns.key,
                            id = columns.id,
                        ),
                        params![key, expected_project_id, expected_provisional_since],
                    )?
                }
                None => tx.execute(
                    "UPDATE manager_task
                     SET worktree_json = json_set(
                           worktree_json,
                           '$.projectIdProvisional', json('false'),
                           '$.projectIdProvisionalSince', json('null'))
                     WHERE background_task_id = ?1
                       AND json_valid(worktree_json)
                       AND json_extract(worktree_json, '$.projectId') = ?2
                       AND json_extract(worktree_json, '$.projectIdProvisional') = 1
                       AND json_extract(worktree_json, '$.projectIdProvisionalSince') = ?3",
                    params![record_key, expected_project_id, expected_provisional_since],
                )?,
            };
            if changed == 1 {
                crate::attribution::confirm_project(
                    &tx,
                    role,
                    record_key,
                    expected_project_id,
                    crate::now_ms(),
                )?;
            }
            tx.commit_input()?;
            Ok(changed == 1)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dev_descriptor;

    /// A store past the directory-to-project cutover, so the identity columns
    /// and their integrity triggers exist as they do in production.
    fn store(label: &str) -> AlfonsoCoreStore {
        let path = crate::scratch_root().join(format!(
            "provisional-identity-{label}-{}-{}.db",
            std::process::id(),
            crate::now_ms()
        ));
        let _ = std::fs::remove_file(&path);
        let store = crate::open_migrated_for_tests(&dev_descriptor(
            &format!("provisional-identity-{label}"),
            path.to_string_lossy().into_owned(),
        ))
        .expect("open test store");
        assert!(
            store.load_provisional_identities().unwrap().is_empty(),
            "a fresh post-cut store has no identities to load"
        );
        store
    }

    fn seed(store: &AlfonsoCoreStore) {
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO manager_task(background_task_id, status_snapshot, time_created,
                       time_updated, parent_origin_dir, parent_project_id,
                       parent_project_id_provisional, parent_project_id_provisional_since,
                       worktree_json)
                     VALUES ('task', '{}', 1, 1, '/parent', 'pj-implicit1-parent', 1, 10,
                       json('{\"path\":\"/wt\",\"branch\":\"b\",\"baseSha\":\"s\",\"repoRoot\":\"/repo\",
                              \"projectId\":\"pj-implicit1-repo\",\"projectIdProvisional\":true,
                              \"projectIdProvisionalSince\":20}'))",
                    [],
                )?;
                conn.execute(
                    "INSERT INTO manager_task(background_task_id, status_snapshot, time_created,
                       time_updated, parent_origin_dir, parent_project_id,
                       parent_project_id_provisional, parent_project_id_provisional_since)
                     VALUES ('resolved', '{}', 1, 1, '/parent', 'pj-registered', 0, NULL)",
                    [],
                )?;
                conn.execute(
                    "INSERT INTO primary_session_evidence(session_id, directory, last_activity_ms,
                       origin_dir, project_id, project_id_provisional,
                       project_id_provisional_since)
                     VALUES ('ses_primary', '/primary', 1, '/primary',
                       'pj-implicit1-primary', 1, 30)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn parent_state(store: &AlfonsoCoreStore, task: &str) -> (String, i64, Option<i64>) {
        store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT parent_project_id, parent_project_id_provisional,
                            parent_project_id_provisional_since
                     FROM manager_task WHERE background_task_id = ?1",
                    params![task],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
            })
            .unwrap()
    }

    #[test]
    fn load_provisional_identities_does_not_take_writer() {
        let store = store("reader");
        seed(&store);
        let held = store.write_ledger_gate.lock().unwrap();
        let rows = std::thread::scope(|scope| {
            let (send, receive) = std::sync::mpsc::channel();
            let reader = &store;
            scope.spawn(move || {
                let _ = send.send(reader.load_provisional_identities());
            });
            let result = receive.recv_timeout(std::time::Duration::from_secs(2));
            // Release before asserting so a writer-backed regression cannot
            // strand the scoped thread behind the held writer gate.
            drop(held);
            result
                .expect("provisional identities must load while the writer is held")
                .unwrap()
        });
        assert_eq!(rows.len(), 3);
        assert!(rows
            .iter()
            .any(|row| row.role == ProvisionalIdentityRole::TaskWorktree));
    }

    #[test]
    fn loads_only_provisional_rows_with_their_stored_origin() {
        let store = store("load");
        seed(&store);
        let mut rows = store.load_provisional_identities().unwrap();
        rows.sort_by(|a, b| a.role.cmp(&b.role));
        let summary = rows
            .iter()
            .map(|row| {
                (
                    row.role,
                    row.project_id.as_str(),
                    row.provisional_since,
                    row.origin.as_deref(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            summary,
            vec![
                (
                    ProvisionalIdentityRole::ManagerTaskParent,
                    "pj-implicit1-parent",
                    10,
                    Some("/parent")
                ),
                (
                    ProvisionalIdentityRole::PrimarySessionEvidence,
                    "pj-implicit1-primary",
                    30,
                    Some("/primary")
                ),
                (
                    ProvisionalIdentityRole::TaskWorktree,
                    "pj-implicit1-repo",
                    20,
                    Some("/repo")
                ),
            ]
        );
    }

    #[test]
    fn mismatch_deadline_only_joins_its_snapshot_and_expired_entries_are_pruned() {
        use ProvisionalIdentityRole::{ManagerTaskParent, TaskWorktree};

        let store = store("mismatch-deadline");
        seed(&store);
        let project_id = "pj-implicit1-parent";
        for snapshot in [
            ("pj-other", 10, Some("/parent")),
            (project_id, 11, Some("/parent")),
            (project_id, 10, Some("/elsewhere")),
        ] {
            store
                .record_provisional_identity_mismatch(ManagerTaskParent, "task", snapshot, 50, 100)
                .unwrap();
            assert!(store
                .load_provisional_identities()
                .unwrap()
                .iter()
                .all(|row| row.recheck_at_ms.is_none()));
        }

        store
            .record_provisional_identity_mismatch(
                ManagerTaskParent,
                "task",
                (project_id, 10, Some("/parent")),
                50,
                100,
            )
            .unwrap();
        let deadlines = || {
            store
                .load_provisional_identities()
                .unwrap()
                .into_iter()
                .filter_map(|row| row.recheck_at_ms.map(|deadline| (row.role, deadline)))
                .collect::<Vec<_>>()
        };
        assert_eq!(deadlines(), [(ManagerTaskParent, 100)]);
        store
            .record_provisional_identity_mismatch(
                TaskWorktree,
                "task",
                ("pj-implicit1-repo", 20, Some("/repo")),
                100,
                150,
            )
            .unwrap();
        assert_eq!(deadlines(), [(TaskWorktree, 150)]);
    }

    #[test]
    fn parent_cover_preserves_exact_deadlines_without_reading_wide_task_pages() {
        use rusqlite::ffi;
        use ProvisionalIdentityRole::ManagerTaskParent;

        const TASKS: i32 = 256;
        let store = store("wide-parent-cover");
        store
            .with_conn(|conn| {
                // Insert legacy rows that predate the nonempty-origin write fence.
                conn.execute_batch("DROP TRIGGER directory_to_project_manager_parent_insert")?;
                conn.execute(
                    "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i+1<?1)
             INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,
                 substrate_run_json,parent_project_id,parent_project_id_provisional,
                 parent_project_id_provisional_since,parent_origin_dir)
             SELECT printf('task-%03d',i),'{}',1,1,printf('%.*c',45000,'x'),'pj-parent',1,i,
                    CASE i WHEN 0 THEN NULL WHEN 1 THEN '' ELSE '/parent' END FROM n",
                    [TASKS],
                )
            })
            .unwrap();
        for i in [0, 1, 2] {
            store
                .record_provisional_identity_mismatch(
                    ManagerTaskParent,
                    &format!("task-{i:03}"),
                    ("pj-parent", i, None),
                    10,
                    100,
                )
                .unwrap();
        }
        let load = || {
            store
                .with_read(|conn| {
                    conn.execute_batch("PRAGMA shrink_memory")?;
                    let mut misses = 0;
                    let mut high = 0;
                    let mut status = |reset| unsafe {
                        // The raw connection stays borrowed for each SQLite status call.
                        ffi::sqlite3_db_status(
                            conn.handle(),
                            ffi::SQLITE_DBSTATUS_CACHE_MISS,
                            &mut misses,
                            &mut high,
                            reset,
                        )
                    };
                    assert_eq!(status(1), ffi::SQLITE_OK);
                    let mut rows = load_role(conn, ManagerTaskParent)?;
                    assert_eq!(status(0), ffi::SQLITE_OK);
                    rows.sort_by(|a, b| a.record_key.cmp(&b.record_key));
                    let used_pages = conn.query_row(
                "SELECT page_count-freelist_count FROM pragma_page_count(),pragma_freelist_count()",
                [], |row| row.get::<_, i64>(0),
            )?;
                    Ok((rows, misses, used_pages))
                })
                .unwrap()
        };
        let (before, table_misses, original_pages) = load();
        // Build only the parent index so the page budget measures its replacement,
        // not space used by unrelated deferred indexes.
        store
            .with_conn(|conn| {
                conn.execute_batch(include_str!(
                    "startup_indexes/816_task_parent_provisional_cover_index.sql"
                ))
            })
            .unwrap();
        let (after, covering_misses, covering_pages) = load();
        assert_eq!(
            after, before,
            "deferred replacement must preserve the startup fallback's results"
        );
        for (i, row) in after.iter().enumerate() {
            assert_eq!(row.record_key, format!("task-{i:03}"));
            assert_eq!(row.project_id, "pj-parent");
            assert_eq!(row.provisional_since, i as i64);
            assert_eq!(row.origin.as_deref(), (i >= 2).then_some("/parent"));
            assert_eq!(row.recheck_at_ms, (i < 2).then_some(100));
        }
        assert_eq!(after.len(), TASKS as usize);
        let added_pages = covering_pages - original_pages;
        eprintln!("{TASKS} task parents: {table_misses} -> {covering_misses} cache misses; parent index replacement added {added_pages} used pages");
        assert!(
            covering_misses < table_misses / 4,
            "table={table_misses}, cover={covering_misses}"
        );
        assert!(
            added_pages < 32,
            "parent index replacement added {added_pages} pages"
        );
    }

    #[test]
    fn clearing_refuses_a_row_that_changed_since_it_was_checked() {
        let store = store("cas");
        seed(&store);
        let parent = ProvisionalIdentityRole::ManagerTaskParent;
        // Wrong id, wrong since, wrong key: all refused, row untouched.
        assert!(!store
            .clear_provisional_project_id(parent, "task", "pj-other", 10)
            .unwrap());
        assert!(!store
            .clear_provisional_project_id(parent, "task", "pj-implicit1-parent", 11)
            .unwrap());
        assert!(!store
            .clear_provisional_project_id(parent, "missing", "pj-implicit1-parent", 10)
            .unwrap());
        assert_eq!(
            parent_state(&store, "task"),
            ("pj-implicit1-parent".to_string(), 1, Some(10))
        );
        // The exact snapshot clears, once.
        assert!(store
            .clear_provisional_project_id(parent, "task", "pj-implicit1-parent", 10)
            .unwrap());
        assert_eq!(
            parent_state(&store, "task"),
            ("pj-implicit1-parent".to_string(), 0, None)
        );
        assert!(!store
            .clear_provisional_project_id(parent, "task", "pj-implicit1-parent", 10)
            .unwrap());
    }

    #[test]
    fn clearing_covers_column_roles_and_the_worktree_document() {
        let store = store("roles");
        seed(&store);
        assert!(store
            .clear_provisional_project_id(
                ProvisionalIdentityRole::PrimarySessionEvidence,
                "ses_primary",
                "pj-implicit1-primary",
                30
            )
            .unwrap());
        assert!(!store
            .clear_provisional_project_id(
                ProvisionalIdentityRole::TaskWorktree,
                "task",
                "pj-implicit1-repo",
                21
            )
            .unwrap());
        assert!(store
            .clear_provisional_project_id(
                ProvisionalIdentityRole::TaskWorktree,
                "task",
                "pj-implicit1-repo",
                20
            )
            .unwrap());
        let worktree: String = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT worktree_json FROM manager_task WHERE background_task_id = 'task'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        let worktree: serde_json::Value = serde_json::from_str(&worktree).unwrap();
        assert_eq!(worktree["projectIdProvisional"], serde_json::json!(false));
        assert_eq!(
            worktree["projectIdProvisionalSince"],
            serde_json::Value::Null
        );
        assert_eq!(
            worktree["projectId"],
            serde_json::json!("pj-implicit1-repo")
        );
        let remaining = store.load_provisional_identities().unwrap();
        assert_eq!(remaining.len(), 1, "only the task parent stays provisional");
    }
}
