use super::*;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{ConsultCasOutcome, ConsultPhase};
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn consult_usage_backfill_resumes_reopens_quiet_and_rearms_for_a_terminal_transition() {
    let scratch = crate::ScratchDir::new("consult-usage-backfill");
    let descriptor = crate::dev_descriptor(
        "consult-usage-backfill",
        scratch.join("store.db").to_string_lossy(),
    );
    let open = || crate::open_migrated_for_tests(&descriptor).unwrap();
    let store = open();
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,round,phase_epoch,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
         VALUES ('legacy','verdict','test','/tmp','{}','{}','done',-1,0,1,1,'/tmp','fixture-project',0),
                ('deferred','verdict','test','/tmp','{}','{}','fanout',0,0,1,1,'/tmp','fixture-project',0),
                ('modern','verdict','test','/tmp','{}','{}','fanout',0,0,1,1,'/tmp','fixture-project',0);
         INSERT INTO consult_terminal_tombstone (consult_id,terminal_phase,terminal_reason,terminal_at,created_at)
         VALUES ('tombstone-only','failed','legacy_failure',2,2);"
    )).unwrap();
    assert_eq!(store.backfill_terminal_consult_usage(1).unwrap(), 1);
    assert!(store.validate_consult_usage_summary("legacy").unwrap());
    assert!(store
        .get_consult_usage_summary("tombstone-only")
        .unwrap()
        .is_none());
    drop(store);

    let store = open();
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 1);
    assert!(store
        .validate_consult_usage_summary("tombstone-only")
        .unwrap());
    drop(store);

    let store = open();
    static DENIED: AtomicUsize = AtomicUsize::new(0);
    store.deny_sql_table_read("consult", &DENIED);
    assert!(store
        .with_read(|conn| backfill_candidates(conn, 1))
        .is_err());
    let denied = DENIED.load(Ordering::SeqCst);
    assert!(denied > 0);
    store.set_store_timing_enabled_for_test(true);
    let before = store.writer_access_call_count();
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), before);
    assert_eq!(DENIED.load(Ordering::SeqCst), denied);
    store.clear_sql_fault();

    assert_eq!(
        store
            .transition_consult(
                "deferred",
                ConsultPhase::Fanout,
                1,
                ConsultPhase::Failed,
                -1,
                3
            )
            .unwrap(),
        ConsultCasOutcome::Lost
    );
    assert!(store.with_read(backfill_complete).unwrap());
    assert!(matches!(
        store
            .transition_consult(
                "deferred",
                ConsultPhase::Fanout,
                0,
                ConsultPhase::Failed,
                -1,
                3
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    assert!(!store.with_read(backfill_complete).unwrap());
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 1);
    assert!(store.validate_consult_usage_summary("deferred").unwrap());
    store
        .fail_consult("modern", ConsultPhase::Fanout, 0, "test_failure", 4)
        .unwrap();
    assert!(store.validate_consult_usage_summary("modern").unwrap());
    assert!(store.with_read(backfill_complete).unwrap());
}
