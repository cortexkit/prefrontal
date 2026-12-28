use super::{read_task_run_revision, SCOPE_TASK_RUN_REVISION_SQL, TASK_RUN_REVISION_SQL};
use rusqlite::{Connection, OpenFlags};

#[test]
fn scope_task_tokens_read_unfinalized_sessions_without_wide_task_rows() {
    let scratch = crate::ScratchDir::new("scope-token-pages");
    let path = scratch.join("store.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "scope-token-pages",
        path.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<33)
             INSERT INTO manager_task(background_task_id,session_id,task_state,status_snapshot,
                 time_created,time_updated,finalized_at,prompt,substrate_run_json)
             SELECT 'task-'||i,CASE WHEN i<>32 THEN 'session-'||i END,
                 CASE WHEN i<33 THEN 'running' ELSE 'completed' END,
                 CASE WHEN i<33 THEN 'running' ELSE 'completed' END,1,1,
                 CASE WHEN i=33 THEN 2 END,printf('%.*c',8000,'t'),
                 json_object('run',printf('%.*c',14000,'r')) FROM n;
             DELETE FROM manager_task_run_structure WHERE background_task_id='task-32';",
            )
        })
        .unwrap();

    let ids = (0..34)
        .map(|i| format!("task-{i}"))
        .chain(["missing".into()])
        .collect::<Vec<_>>();
    let wire = |rev: super::TaskRunRevision| (rev.session_id, rev.revision);
    let cold = |sql: &str| {
        let c = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        crate::cold_read_test::count(&c, || {
            ids.iter()
                .map(|id| read_task_run_revision(&c, id, sql).unwrap().map(wire))
                .collect::<Vec<_>>()
        })
    };
    let (before, old_pages) = cold(TASK_RUN_REVISION_SQL);
    let (after, new_pages) = cold(SCOPE_TASK_RUN_REVISION_SQL);
    assert_eq!(before, after);
    assert_eq!(after[32], Some((None, None)));
    assert_eq!(after[33].as_ref().unwrap().0.as_deref(), Some("session-33"));
    assert_eq!(after[34], None);
    let refs = ids.iter().map(String::as_str).collect::<Vec<_>>();
    let mut tokens = store.session_scope_tokens(&refs, &[], &[]).unwrap();
    assert_eq!(
        ids.iter()
            .map(|id| tokens.task_revisions.remove(id).unwrap().map(wire))
            .collect::<Vec<_>>(),
        before
    );
    eprintln!("scope task tokens: {old_pages} -> {new_pages} cold pages");
    assert!(new_pages * 2 < old_pages);
}
