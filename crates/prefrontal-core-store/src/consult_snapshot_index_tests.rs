use super::*;
use prefrontal_core::consult::ConsultStore;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new("consult-index-startup");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "consult-index-startup",
        scratch.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

fn index_count(store: &AlfonsoCoreStore) -> usize {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type='index'
         AND name IN ('llm_attempt_snapshot_static_idx','llm_attempt_snapshot_state_idx')",
                [],
                |r| crate::sql_int::get(r, 0),
            )
        })
        .unwrap()
}

fn snapshot_plan(store: &AlfonsoCoreStore) -> String {
    store
        .with_read(|c| {
            let sql = snapshot_attempts_sql(store.consult_snapshot_indexes_ready_conn(c)?, false);
            c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(["ct_athena"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|lines| lines.join("\n"))
        })
        .unwrap()
}

#[test]
fn snapshot_index_absence_is_cached_until_preparation_publishes_readiness() {
    let (_scratch, store) = fixture();
    assert!(!store.consult_snapshot_indexes_ready().unwrap());
    store
        .with_conn(|c| c.execute_batch(SNAPSHOT_INDEXES_SQL))
        .unwrap();
    assert_eq!(index_count(&store), 2);
    // Indexes built by another connection do not turn a cached absence into a
    // per-snapshot schema probe. The preparation step publishes the transition.
    assert!(!store.consult_snapshot_indexes_ready().unwrap());
    store
        .with_read(|c| {
            let sql = snapshot_attempts_sql(store.consult_snapshot_indexes_ready_conn(c)?, true);
            assert!(sql.starts_with(SELECT_ATTEMPT_LEAN));
            assert!(!sql.contains("INDEXED BY"));
            Ok(())
        })
        .unwrap();
    store.prepare_consult_snapshot_indexes().unwrap();
    assert!(store.consult_snapshot_indexes_ready().unwrap());
    let plan = snapshot_plan(&store);
    assert!(
        plan.contains("COVERING INDEX llm_attempt_snapshot_static_idx"),
        "{plan}"
    );
    assert!(
        plan.contains("COVERING INDEX llm_attempt_snapshot_state_idx"),
        "{plan}"
    );
    assert_eq!(
        store.prepare_consult_snapshot_indexes().unwrap(),
        std::time::Duration::ZERO
    );
}

#[test]
fn interrupted_snapshot_index_build_rolls_back_and_background_retry_switches_plan() {
    let (scratch, store) = fixture();
    crate::agent_details_fixtures::seed(&store).unwrap();
    assert!(!store.consult_snapshot_indexes_ready().unwrap());
    let full = store.get_consult_snapshot("ct_athena").unwrap();
    let drive = store.get_consult_drive_snapshot("ct_athena").unwrap();
    let before = snapshot_plan(&store);
    assert!(
        !before.contains("llm_attempt_snapshot_static_idx"),
        "{before}"
    );
    assert!(
        !before.contains("llm_attempt_snapshot_state_idx"),
        "{before}"
    );
    store
        .with_conn_mut(|c| {
            c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::CreateIndex {
                    index_name: "llm_attempt_snapshot_state_idx",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            Ok(())
        })
        .unwrap();
    let result = store.prepare_consult_snapshot_indexes();
    store
        .with_conn_mut(|c| {
            c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            Ok(())
        })
        .unwrap();
    assert!(result.is_err());
    assert_eq!(index_count(&store), 0);
    assert!(!store.consult_snapshot_indexes_ready().unwrap());
    assert_eq!(store.get_consult_snapshot("ct_athena").unwrap(), full);
    assert_eq!(
        store.get_consult_drive_snapshot("ct_athena").unwrap(),
        drive
    );
    std::thread::scope(|scope| {
        scope
            .spawn(|| store.prepare_consult_snapshot_indexes())
            .join()
            .unwrap()
            .unwrap();
    });
    assert_eq!(index_count(&store), 2);
    assert!(store.consult_snapshot_indexes_ready().unwrap());
    let after = snapshot_plan(&store);
    assert!(
        after.contains("COVERING INDEX llm_attempt_snapshot_static_idx"),
        "{after}"
    );
    assert!(
        after.contains("COVERING INDEX llm_attempt_snapshot_state_idx"),
        "{after}"
    );
    assert_eq!(store.get_consult_snapshot("ct_athena").unwrap(), full);
    assert_eq!(
        store.get_consult_drive_snapshot("ct_athena").unwrap(),
        drive
    );
    drop(store);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "consult-index-startup",
        scratch.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    assert!(store.consult_snapshot_indexes_ready().unwrap());
    assert_eq!(
        store.prepare_consult_snapshot_indexes().unwrap(),
        std::time::Duration::ZERO
    );
    assert_eq!(store.get_consult_snapshot("ct_athena").unwrap(), full);
}

#[test]
fn reader_open_before_index_commit_keeps_legacy_snapshot_until_it_closes() {
    let (_scratch, store) = fixture();
    crate::agent_details_fixtures::seed(&store).unwrap();
    let before = store.get_consult_snapshot("ct_athena").unwrap();
    let drive_before = store.get_consult_drive_snapshot("ct_athena").unwrap();
    store
        .with_read(|c| {
            c.query_row(
                "SELECT phase FROM consult WHERE consult_id='ct_athena'",
                [],
                |r| r.get::<_, String>(0),
            )?;
            store.prepare_consult_snapshot_indexes().unwrap();
            assert!(store.consult_snapshot_indexes_ready_conn(c)?);
            let error = c
                .prepare(&snapshot_attempts_sql(true, false))
                .err()
                .expect("reader still has the old schema snapshot");
            assert!(
                error
                    .to_string()
                    .contains("no such index: llm_attempt_snapshot_"),
                "{error}"
            );
            assert_eq!(consult_snapshot_conn(c, "ct_athena", false, true)?, before);
            assert_eq!(
                consult_snapshot_conn(c, "ct_athena", true, true)?,
                drive_before
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(store.get_consult_snapshot("ct_athena").unwrap(), before);
    let plan = snapshot_plan(&store);
    assert!(
        plan.contains("COVERING INDEX llm_attempt_snapshot_static_idx"),
        "{plan}"
    );
}
