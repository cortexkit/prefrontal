use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn fresh() -> (PathBuf, AlfonsoCoreStore, Connection) {
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let dir = prefrontal_core_store::scratch_root()
        .join(format!("consult-usage-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("store.db");
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        "consult-usage-test",
        db.to_string_lossy(),
    ))
    .unwrap();
    let conn = Connection::open(&db).unwrap();
    (dir, store, conn)
}

#[test]
fn legacy_terminal_backfill_is_atomic_and_canonical() {
    let (dir, store, conn) = fresh();
    let terminal_at = 1_700_000_000_000i64;
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, terminal_reason, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('usage-1', 'verdict', 'test', '/tmp', '{}', '{}', 'done', ?1, ?1, 'completed', '/tmp', 'fixture-project', 0, NULL)",
        params![terminal_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
          payload_digest,session_id,send_id,state,next_action_at,
          created_at,usage_json,model_key)
         VALUES ('a1','usage-1','verdict','fanout',0,'member',1,0,'d','s1','x1',
                 'replied',0,?1,?2,'model-a')",
        params![terminal_at - 100, r#"{"input_tokens":4,"output_tokens":2}"#],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
          payload_digest,session_id,send_id,state,next_action_at,
          created_at,usage_json,model_key)
         VALUES ('a2','usage-1','verdict','fanout',0,'member',2,0,'d','s2','x2',
                 'failed',0,?1,?2,'model-a')",
        params![terminal_at - 50, r#"{"input_tokens":3,"output_tokens":1}"#],
    )
    .unwrap();

    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 1);
    assert!(store.validate_consult_usage_summary("usage-1").unwrap());
    let summary: (i64, i64, i64, i64, String) = conn
        .query_row(
            "SELECT attempt_count,total_elapsed_ms,anomaly_rows,terminal_at,aggregation_version
             FROM consult_usage_summary WHERE consult_id='usage-1'",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        summary,
        (
            2,
            150,
            0,
            terminal_at,
            "consult-usage-aggregation-v2".into()
        )
    );
    assert_eq!(
        conn.query_row(
            "SELECT input_tokens,retries_used FROM consult_usage_model
             WHERE consult_id='usage-1' AND model_key='model-a'",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap(),
        (7, 0)
    );
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 0);

    drop(conn);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A token component no attempt reported stays unknown instead of reading
/// back as a measured zero: rows that only report input and output leave the
/// cache components (and reasoning) unknown, while reported components still sum.
#[test]
fn absent_token_components_stay_unknown_instead_of_zero() {
    let (dir, store, conn) = fresh();
    let terminal_at = 1_700_000_000_000i64;
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, terminal_reason, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('usage-unknown', 'verdict', 'test', '/tmp', '{}', '{}', 'done', ?1, ?1, 'completed', '/tmp', 'fixture-project', 0, NULL)",
        params![terminal_at],
    )
    .unwrap();
    for (id, n, usage) in [
        ("u1", 1, r#"{"input_tokens":4,"output_tokens":2}"#),
        (
            "u2",
            2,
            r#"{"input_tokens":3,"output_tokens":1,"cached_input_tokens":7,"cache_write_tokens":8,"reasoning_tokens":9}"#,
        ),
    ] {
        conn.execute(
            "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
              payload_digest,session_id,send_id,state,next_action_at,
              created_at,usage_json,model_key)
             VALUES (?1,'usage-unknown','verdict','fanout',0,'member',?2,0,'d',?3,?4,
                     'replied',0,?5,?6,'model-a')",
            params![
                id,
                n,
                format!("s-{id}"),
                format!("x-{id}"),
                terminal_at - 10,
                usage
            ],
        )
        .unwrap();
    }
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 1);
    assert!(store
        .validate_consult_usage_summary("usage-unknown")
        .unwrap());
    let stored: (Option<i64>, Option<i64>, Option<i64>, Option<i64>, Option<i64>, i64) = conn
        .query_row(
            "SELECT input_tokens,cached_input,cache_write,output_tokens,reasoning_tokens,retries_used
             FROM consult_usage_model WHERE consult_id='usage-unknown' AND model_key='model-a'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
        )
        .unwrap();
    assert_eq!(stored, (Some(7), Some(7), Some(8), Some(3), Some(9), 0));
    let summary = store
        .get_consult_usage_summary("usage-unknown")
        .unwrap()
        .unwrap();
    let model = summary
        .models
        .iter()
        .find(|model| model.model_key == "model-a")
        .unwrap();
    assert_eq!(model.input_tokens, Some(7));
    assert_eq!(model.output_tokens, Some(3));
    assert_eq!(model.unmeasured, 0);
    drop(conn);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Rows that report only input and output leave every other component unknown:
/// cached reads, cache writes and reasoning read back as unknown, not zero.
#[test]
fn input_output_only_rows_leave_cache_components_unknown() {
    let (dir, store, conn) = fresh();
    let terminal_at = 1_700_000_000_000i64;
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, terminal_reason, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('usage-sparse', 'verdict', 'test', '/tmp', '{}', '{}', 'done', ?1, ?1, 'completed', '/tmp', 'fixture-project', 0, NULL)",
        params![terminal_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
          payload_digest,session_id,send_id,state,next_action_at,
          created_at,usage_json,model_key)
         VALUES ('s1','usage-sparse','verdict','fanout',0,'member',1,0,'d','s','x',
                 'replied',0,?1,?2,'model-a')",
        params![terminal_at - 10, r#"{"input_tokens":4,"output_tokens":2}"#],
    )
    .unwrap();
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 1);
    assert!(store
        .validate_consult_usage_summary("usage-sparse")
        .unwrap());
    let stored: (
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
    ) = conn
        .query_row(
            "SELECT input_tokens,cached_input,cache_write,output_tokens,reasoning_tokens
             FROM consult_usage_model WHERE consult_id='usage-sparse' AND model_key='model-a'",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(stored, (Some(4), None, None, Some(2), None));
    let summary = store
        .get_consult_usage_summary("usage-sparse")
        .unwrap()
        .unwrap();
    let model = summary
        .models
        .iter()
        .find(|model| model.model_key == "model-a")
        .unwrap();
    assert_eq!(model.input_tokens, Some(4));
    assert_eq!(model.output_tokens, Some(2));
    assert_eq!(model.cached_input, None);
    assert_eq!(model.cache_write, None);
    assert_eq!(model.reasoning_tokens, None);
    drop(conn);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A v1 summary keeps proving (and pruning) its own raw attempts: it was
/// computed from the same rows under zero-fill, so version-aware validation
/// recomputes it with the v1 rule and the raw attempts may age out.
#[test]
fn v1_summary_still_lets_its_raw_attempts_prune() {
    let (dir, store, conn) = fresh();
    let terminal_at = 1_700_000_000_000i64;
    let now = terminal_at + 8 * 86_400_000;
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, terminal_reason, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('v1-prune', 'verdict', 'test', '/tmp', '{}', '{}', 'done', ?1, ?1, 'completed', '/tmp', 'fixture-project', 0, NULL)",
        params![terminal_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_terminal_tombstone
         (consult_id,terminal_phase,terminal_reason,terminal_at,created_at)
         VALUES ('v1-prune','done','completed',?1,?1)",
        params![terminal_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_usage_summary
         (consult_id,attempt_count,total_elapsed_ms,terminal_at,aggregation_version,anomaly_rows)
         VALUES ('v1-prune',1,10,?1,'consult-usage-aggregation-v1',0)",
        params![terminal_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_usage_model
         (consult_id,model_key,calls,unmeasured,input_tokens,cached_input,
          cache_write,output_tokens,reasoning_tokens,retries_used)
         VALUES ('v1-prune','model-a',1,0,4,0,0,2,0,0)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
          payload_digest,session_id,send_id,state,next_action_at,
          created_at,settled_at,usage_json,model_key)
         VALUES ('v1-a1','v1-prune','verdict','fanout',0,'member',1,0,'d','s','x',
                 'replied',0,?1,?1,?2,'model-a')",
        params![terminal_at - 10, r#"{"input_tokens":4,"output_tokens":2}"#],
    )
    .unwrap();
    assert!(store.validate_consult_usage_summary("v1-prune").unwrap());
    assert_eq!(store.prune_raw_consult_attempts(now, 7, 128).unwrap(), 1);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM llm_attempt WHERE consult_id='v1-prune'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        0
    );
    assert!(store.validate_consult_usage_summary("v1-prune").unwrap());
    assert_eq!(
        conn.query_row(
            "SELECT aggregation_version FROM consult_usage_summary WHERE consult_id='v1-prune'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        "consult-usage-aggregation-v1"
    );
    drop(conn);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parentless_attempt_needs_terminal_proof_before_pruning() {
    let (dir, store, conn) = fresh();
    let terminal_at = 1_700_000_000_000i64;
    conn.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    conn.execute(
        "INSERT INTO consult_terminal_tombstone
         (consult_id,terminal_phase,terminal_reason,terminal_at,created_at)
         VALUES ('orphan-proven','failed','legacy',?1,?1)",
        params![terminal_at],
    )
    .unwrap();
    for id in ["orphan-proven", "orphan-unproven"] {
        conn.execute(
            "INSERT INTO consult
             (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
             VALUES (?1, 'verdict', 'test', '/tmp', '{}', '{}', 'failed', ?2, ?2, '/tmp', 'fixture-project', 0, NULL)",
            params![id, terminal_at],
        )
        .unwrap();
    }
    for id in ["orphan-proven", "orphan-unproven"] {
        conn.execute(
            "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
              payload_digest,session_id,send_id,state,next_action_at,
              created_at)
              VALUES (?1,?2,'verdict','fanout',0,'member',1,0,'d',?4,?5,'failed',0,?3)",
            params![
                format!("attempt-{id}"),
                id,
                terminal_at - 1,
                format!("session-{id}"),
                format!("send-{id}"),
            ],
        )
        .unwrap();
    }
    conn.execute_batch(
        "DELETE FROM consult WHERE consult_id IN ('orphan-proven','orphan-unproven')",
    )
    .unwrap();
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 1);
    assert_eq!(
        store
            .prune_raw_consult_attempts(terminal_at + 7 * 24 * 60 * 60 * 1000, 7, 128)
            .unwrap(),
        1
    );
    assert!(store
        .validate_consult_usage_summary("orphan-proven")
        .unwrap());
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM llm_attempt WHERE consult_id='orphan-proven'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        0
    );
    assert!(store
        .validate_consult_usage_summary("orphan-proven")
        .unwrap());
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM llm_attempt WHERE consult_id='orphan-unproven'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        1
    );
    drop(conn);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn summary_cardinality_is_single_current_row_and_validation_rejects_drift() {
    let (dir, store, conn) = fresh();
    let terminal_at = 1_700_000_000_000i64;
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, terminal_reason, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('cardinality', 'verdict', 'test', '/tmp', '{}', '{}', 'done', ?1, ?1, 'done', '/tmp', 'fixture-project', 0, NULL)",
        params![terminal_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_terminal_tombstone
         (consult_id,terminal_phase,terminal_reason,terminal_at,created_at)
         VALUES ('cardinality','done','done',?1,?1)",
        params![terminal_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_usage_summary
         (consult_id,attempt_count,total_elapsed_ms,terminal_at,aggregation_version,anomaly_rows)
         VALUES ('cardinality',0,0,?1,'consult-usage-aggregation-v1',0)",
        params![terminal_at],
    )
    .unwrap();
    assert!(conn
        .execute(
            "INSERT INTO consult_usage_summary
             (consult_id,attempt_count,total_elapsed_ms,terminal_at,aggregation_version,anomaly_rows)
             VALUES ('cardinality',1,1,?1,'consult-usage-aggregation-v1',0)",
            params![terminal_at],
        )
        .is_err());
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
          payload_digest,session_id,send_id,state,next_action_at,created_at)
         VALUES ('cardinality-attempt','cardinality','verdict','fanout',0,'member',1,0,
                 'd','s','send','failed',0,?1)",
        params![terminal_at - 1],
    )
    .unwrap();
    assert!(!store.validate_consult_usage_summary("cardinality").unwrap());
    drop(conn);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The recovery owner sleeps until the earliest live attempt is due. Terminal
/// rows must not pull that instant earlier, and no live row means no wake.
#[test]
fn earliest_live_attempt_action_ignores_terminal_rows() {
    use prefrontal_core::consult::store::ConsultStore;
    let (_dir, store, conn) = fresh();
    conn.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('ct-live', 'verdict', 'test', '/tmp', '{}', '{}', 'fanout', 1, 1, '/tmp', 'fixture-project', 0, NULL)",
        [],
    )
    .unwrap();
    assert_eq!(store.earliest_live_llm_attempt_action_at().unwrap(), None);
    for (id, state, next_action_at) in [
        ("done", "replied", 5_i64),
        ("dead", "failed", 6),
        ("sent", "sent", 900),
        ("canceling", "canceling", 700),
        ("prepared", "prepared", 1_200),
    ] {
        conn.execute(
            "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
              payload_digest,session_id,send_id,state,next_action_at,
              created_at)
              VALUES (?1,'ct-live','verdict','fanout',0,?1,1,0,'d',?1,?1,?2,?3,1)",
            params![id, state, next_action_at],
        )
        .unwrap();
    }
    assert_eq!(
        store.earliest_live_llm_attempt_action_at().unwrap(),
        Some(700)
    );
}
