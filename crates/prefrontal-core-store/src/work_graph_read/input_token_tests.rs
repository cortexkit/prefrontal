use crate::work_graph_fixtures as fx;
use crate::worker_pause::TASK_PAUSED_TOTAL_SQL;
use crate::AlfonsoCoreStore;

fn store() -> AlfonsoCoreStore {
    store_with_path().0
}

fn store_with_path() -> (AlfonsoCoreStore, std::path::PathBuf) {
    let scratch = crate::ScratchDir::new("work-graph-token");
    let path = scratch.join("store.db");
    let descriptor = crate::dev_descriptor("work-graph-token", path.to_string_lossy());
    let store = crate::open_migrated_for_tests(&descriptor)
        .unwrap()
        .with_test_scratch(scratch);
    fx::seed_campaign(&store).unwrap();
    (store, path)
}

fn token(store: &AlfonsoCoreStore) -> Option<[u8; 32]> {
    store.work_graph_input(fx::CAMPAIGN).unwrap().token
}

fn sql(store: &AlfonsoCoreStore, sql: &str) {
    store.with_conn(|c| c.execute_batch(sql)).unwrap();
}

/// Commits to other tasks, and heartbeat clocks the graph does not show,
/// leave the token as it was; a change to one of the graph's tasks moves it.
#[test]
fn the_token_follows_the_graphs_rows_and_ignores_other_tasks() {
    let store = store();
    sql(
        &store,
        "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,task_state,
            status_snapshot,time_created,time_updated,session_id,substrate)
         VALUES ('bg_elsewhere','ses-elsewhere','/w','running','running',1,1,'ses-elsewhere-worker','broca');",
    );
    let before = token(&store).expect("no owner pause is open");
    sql(
        &store,
        "UPDATE manager_task SET progress_json='{\"tick\":1}',time_updated=2
            WHERE background_task_id='bg_elsewhere';
         INSERT INTO manager_task_run_heartbeat(background_task_id,active_run_id,active_at,time_updated)
            VALUES('bg_elsewhere','run-elsewhere',2,2);
         INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,last_active_status_at)
            VALUES('bg_wg_s2b',3,3)
            ON CONFLICT(background_task_id) DO UPDATE SET time_updated=3,last_active_status_at=3;",
    );
    assert_eq!(token(&store), Some(before));
    sql(
        &store,
        "UPDATE manager_task SET task_state='completed' WHERE background_task_id='bg_wg_s2b';",
    );
    assert_ne!(token(&store), Some(before));
}

#[test]
fn a_failed_tasks_reason_moves_the_token() {
    let store = store();
    let before = token(&store);
    sql(
        &store,
        "UPDATE manager_task SET last_error='a later reason' WHERE background_task_id='bg_wg_s2a';",
    );
    assert_ne!(token(&store), before);
}

/// An open owner pause's total grows with the clock, so such a graph has no
/// token and its watch rebuilds on every wake.
#[test]
fn an_open_owner_pause_leaves_no_token() {
    let store = store();
    assert!(token(&store).is_some());
    assert!(store
        .record_task_pause("bg_wg_s2b", "head-wg", "review", None, fx::T + 60_000)
        .unwrap());
    assert_eq!(token(&store), None);
}

/// The token reads all tasks with one statement and all attempt sessions with
/// another, whatever the graph's size, and answers what reading them one at a
/// time in id order would.
#[test]
fn the_token_reads_its_tasks_and_sessions_in_one_statement_each() {
    use rusqlite::StatementStatus;

    let store = store();
    store
        .with_read(|conn| {
            let input = super::read_input(conn, fx::CAMPAIGN)?;
            let (root, super::GraphRows::Consult(rows)) = input.rows.clone().unwrap();
            assert_eq!(
                Some((root.clone(), rows.clone())),
                super::read_root(conn, fx::CAMPAIGN)?
                    .zip(Some(super::read_consult_rows(conn, fx::CAMPAIGN)?)),
            );
            for query in [super::TASK_SQL, super::SESSION_SQL] {
                let statement = conn.prepare_cached(query)?;
                assert_eq!(statement.get_status(StatementStatus::Run), 1, "{query}");
            }

            let mut hasher = blake3::Hasher::new();
            hasher.update(format!("{root:?}{rows:?}").as_bytes());
            let tasks: std::collections::BTreeSet<&str> = rows
                .executions
                .iter()
                .map(|execution| execution.background_task_id.as_str())
                .collect();
            assert!(tasks.len() > 1);
            for task in tasks {
                let mut values = super::rows_by_key(conn, super::TASK_SQL, &[task])?
                    .remove(task)
                    .unwrap_or_default();
                values.pop();
                hasher.update(format!("{task:?}{values:?}").as_bytes());
            }
            let sessions: std::collections::BTreeSet<&str> = rows
                .attempts
                .iter()
                .map(|attempt| crate::attribution::unwrap_broca_session(&attempt.session_id))
                .collect();
            assert!(sessions.len() > 1);
            for session in sessions {
                let values = super::rows_by_key(conn, super::SESSION_SQL, &[session])?
                    .remove(session)
                    .unwrap();
                hasher.update(format!("{session:?}{values:?}").as_bytes());
            }
            assert_eq!(input.token, Some(*hasher.finalize().as_bytes()));
            Ok(())
        })
        .unwrap();
}

const PAUSE_TASK: &str = "bg_wg_s2b";
const PAUSE_INDEX: &str = "manager_task_pause_event_task_seq_idx";

fn assert_same_pause_answers(store: &AlfonsoCoreStore, expected_total: i64) -> Option<[u8; 32]> {
    let answers = || {
        (
            token(store),
            store.task_paused_total_ms(PAUSE_TASK, 100).unwrap(),
        )
    };
    let indexed = answers();
    assert_eq!(indexed.1, expected_total);
    sql(store, &format!("DROP INDEX {PAUSE_INDEX}"));
    assert_eq!(answers(), indexed);
    sql(
        store,
        include_str!("../startup_indexes/782_manager_task_pause_event_task_seq.sql"),
    );
    indexed.0
}

fn assert_pause_history_seeks_by_task(store: &AlfonsoCoreStore) {
    store
        .with_read(|conn| {
            for (query, expected) in [
                (super::TASK_SQL, &["e", "e", "later"][..]),
                (TASK_PAUSED_TOTAL_SQL, &["paused", "ended"][..]),
            ] {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {query}"))?;
                let binds = [rusqlite::types::Value::Text(PAUSE_TASK.into()), 100.into()];
                let steps = stmt
                    .query_map(
                        rusqlite::params_from_iter(&binds[..stmt.parameter_count()]),
                        |row| row.get::<_, String>(3),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let mut aliases = Vec::new();
                for step in &steps {
                    for alias in ["e", "later", "paused", "ended"] {
                        if let Some(detail) = step.strip_prefix(&format!("SEARCH {alias} ")) {
                            let keys = match alias {
                                "later" | "ended" => "(background_task_id=? AND seq>?)",
                                _ => "(background_task_id=?)",
                            };
                            assert!(
                                detail.ends_with(&format!("INDEX {PAUSE_INDEX} {keys}")),
                                "{steps:?}"
                            );
                            aliases.push(alias);
                        }
                    }
                }
                aliases.sort_unstable();
                let mut expected = expected.to_vec();
                expected.sort_unstable();
                assert_eq!(aliases, expected, "{steps:?}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn pause_history_index_bounds_graph_and_total_reads_without_changing_answers() {
    let store = store();
    store.prepare_deferred_migration_indexes().unwrap();
    sql(
        &store,
        "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,task_state,
            status_snapshot,time_created,time_updated,session_id,substrate)
         VALUES ('bg_elsewhere','ses-elsewhere','/w','running','running',1,1,'ses-elsewhere-worker','broca');
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<64)
         INSERT INTO manager_task_pause_event(background_task_id,kind,head,reason,created_at)
         SELECT 'bg_elsewhere','paused','head-wg','review',i FROM n;",
    );
    assert_pause_history_seeks_by_task(&store);
    let no_pause = assert_same_pause_answers(&store, 0).unwrap();
    sql(
        &store,
        "INSERT INTO manager_task_pause_event(background_task_id,kind,head,reason,created_at) VALUES
           ('bg_wg_s2b','paused','head-wg','review',10),
           ('bg_elsewhere','resumed','head-wg','review',11),
           ('bg_wg_s2b','resumed','head-wg','review',25);",
    );
    assert_ne!(assert_same_pause_answers(&store, 15).unwrap(), no_pause);
    sql(
        &store,
        "INSERT INTO manager_task_pause_event(background_task_id,kind,head,reason,created_at) VALUES
           ('bg_wg_s2b','paused','head-wg','review',40),
           ('bg_elsewhere','paused','head-wg','review',45);",
    );
    assert_eq!(assert_same_pause_answers(&store, 75), None);
    sql(
        &store,
        "UPDATE manager_task SET finalized_at=60 WHERE background_task_id='bg_wg_s2b'",
    );
    assert!(assert_same_pause_answers(&store, 35).is_some());
}

#[test]
fn unsettled_effect_index_bounds_both_task_tokens_without_changing_inputs() {
    use crate::store_snapshot_tests::cold_pages;
    use crate::task_projection::GATE_HOLD_TOKEN_SQL;
    use rusqlite::{Connection, OpenFlags};

    const TASKS: &str = r#"["bg_wg_s2b"]"#;
    const SESSION: &str = "session-bg_wg_s2b";
    let (store, path) = store_with_path();
    sql(&store,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096)
         INSERT INTO effect_intent(effect_id,task_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at)
         SELECT 'unrelated-'||i,'bg-other-'||(i%127),'create_session','test',1,
             json_object('body',printf('%03550d',0)),
             CASE i%2 WHEN 0 THEN 'sent_pending' ELSE 'outcome_unknown' END,i FROM n;
         INSERT INTO effect_intent(effect_id,task_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at)
         VALUES ('a-pending','bg_wg_s2b','create_session','test',1,'{}','sent_pending',1),
                ('z-unknown','bg_wg_s2b','create_session','test',1,'{}','outcome_unknown',2);",
    );
    let tokens = || {
        (
            store.task_gate_hold_token(SESSION).unwrap().unwrap(),
            token(&store).unwrap(),
        )
    };
    let before = tokens();

    let read_plans = |indexed: bool| {
        let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        conn.execute_batch(
            "PRAGMA mmap_size=0; PRAGMA cache_size=512; SELECT count(*) FROM sqlite_schema;",
        )
        .unwrap();
        [(GATE_HOLD_TOKEN_SQL, SESSION), (super::TASK_SQL, TASKS)].map(|(query, key)| {
            let mut plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
                .unwrap();
            let params = &[key, "[]"][..plan.parameter_count()];
            let steps = plan
                .query_map(rusqlite::params_from_iter(params), |row| {
                    row.get::<_, String>(3)
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(
                steps.iter().any(|step| step
                    .contains("SEARCH i USING INDEX effect_intent_unsettled_task_idx (task_id=?)")),
                indexed,
                "{steps:?}"
            );
            cold_pages(&conn, |conn| {
                conn.query_row(query, rusqlite::params_from_iter(params), |_| Ok(()))
                    .unwrap()
            })
        })
    };

    let fallback_pages = read_plans(false);
    store.prepare_deferred_migration_indexes().unwrap();
    assert_eq!(
        tokens(),
        before,
        "publishing the index changes neither token"
    );
    for (indexed, fallback) in read_plans(true).into_iter().zip(fallback_pages) {
        assert!(fallback > 2_000, "fallback read {fallback} pages");
        assert!(
            indexed < 64,
            "indexed query read {indexed} pages vs {fallback} for fallback"
        );
    }

    sql(
        &store,
        "UPDATE effect_intent SET error_json='{}' WHERE effect_id='unrelated-1'",
    );
    assert_eq!(tokens(), before);
    let mut previous = before;
    for update in [
        "UPDATE effect_intent SET error_json='{}' WHERE effect_id='a-pending'",
        "UPDATE effect_intent SET status='sent_pending' WHERE effect_id='z-unknown'",
        "UPDATE effect_intent SET status='completed' WHERE effect_id='z-unknown'",
    ] {
        sql(&store, update);
        let next = tokens();
        assert_ne!(next.0, previous.0, "hold token: {update}");
        assert_ne!(next.1, previous.1, "graph token: {update}");
        previous = next;
    }
}
