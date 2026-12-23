use super::*;
use rusqlite::StatementStatus;

#[test]
fn observe_retention_skips_the_writer_when_both_seeks_are_empty() {
    let scratch = crate::ScratchDir::new("observe-retention-empty");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "observe-retention-empty",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_conn(|conn| conn.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4000)
         INSERT INTO observe_runs(kind,run_key,session_id,project_root,model,started_at_ms,finished_at_ms,state,detail_json)
         SELECT 'gather','history-'||i,'s','/scratch','m',i,101,'ok','{}' FROM n;
         INSERT INTO observe_runs(kind,run_key,session_id,project_root,model,started_at_ms,finished_at_ms,state,detail_json)
         VALUES ('gather','at-cutoff','s','/scratch','m',100,NULL,'running','{}'),
                ('gather','just-finished','s','/scratch','m',1,100,'ok','{}');",
    )).unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    store
        .with_read(|conn| {
            for sql in [
                HAS_PRUNABLE_FINISHED_RUNS_SQL,
                HAS_PRUNABLE_RUNNING_RUNS_SQL,
            ] {
                let mut stmt = conn.prepare(sql)?;
                assert!(!stmt.query_row([100], |row| row.get::<_, bool>(0))?);
                let steps = stmt.get_status(StatementStatus::VmStep);
                assert!(
                    steps < 80,
                    "empty observe probe took {steps} VM steps: {sql}"
                );
            }
            Ok(())
        })
        .unwrap();
    let writer_before = store.writer_access_call_count();
    assert_eq!(store.prune_observe_runs(100, 1).unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), writer_before);

    for (key, started) in [("stale-first", 99), ("stale-second", 1), ("finished", 2)] {
        store
            .start_observe_run("gather", key, "s", "/scratch", "m", started)
            .unwrap();
    }
    store
        .finish_observe_run("gather", "finished", "ok", 99, "{}")
        .unwrap();
    let retained = |key| store.observe_run("gather", key).unwrap().is_some();
    let writer_before = store.writer_access_call_count();
    assert_eq!(store.prune_observe_runs(100, 2).unwrap(), 2);
    assert_eq!(store.writer_access_call_count(), writer_before + 1);
    assert!(!retained("finished"));
    assert!(!retained("stale-first"));
    assert!(retained("stale-second"));
    assert!(retained("at-cutoff"));
    assert!(retained("just-finished"));
    assert_eq!(store.prune_observe_runs(100, 1).unwrap(), 1);
    assert!(!retained("stale-second"));
}
