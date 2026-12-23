use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core_store::agent_registry::resolve_live_agent_by_session_sql;
use prefrontal_core_store::inbox::inbox_listable_items_sql;
use prefrontal_core_store::{
    dev_descriptor, COUNT_INBOX_FOR_RECIPIENT_SQL, DUE_ORDINARY_CLAUSE, DUE_QUIET_HELD_CLAUSE,
    DUE_QUIET_HELD_INDEX, FIND_LIVE_AGENT_BY_RESIDENCE_SESSION_SQL, FLEET_BOARD_STATUSES_SQL,
    LIST_BOARD_ASKS_SQL, LIST_INBOX_FOR_RECIPIENT_SQL, LIST_NONTERMINAL_CHILDREN_SQL,
    ROOM_HEAD_SEQ_SQL, SELECT_INTENT,
};
use rusqlite::{params, Connection, OptionalExtension};

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

fn migrated_db(label: &str) -> (PathBuf, PathBuf) {
    db_with_indexes(label, false)
}

fn db_with_indexes(label: &str, deferred_indexes: bool) -> (PathBuf, PathBuf) {
    open_plan_db(label, deferred_indexes, false)
}

fn open_plan_db(label: &str, deferred_indexes: bool, identity_cut: bool) -> (PathBuf, PathBuf) {
    let id = NEXT_DB.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let directory = prefrontal_core_store::scratch_root().join(format!(
        "prefrontal-query-plan-{label}-{}-{nanos}-{id}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("core.db");
    let module_id = format!("prefrontal-query-plan-{label}-{id}");
    let descriptor = dev_descriptor(&module_id, database.to_string_lossy().to_string());
    let store = if identity_cut {
        prefrontal_core_store::open_cut_migrated_for_tests(&descriptor)
    } else {
        prefrontal_core_store::open_migrated_for_tests(&descriptor)
    }
    .expect("open applies migrations");
    if deferred_indexes {
        store.prepare_deferred_migration_indexes().unwrap();
    }
    drop(store);
    (directory, database)
}

fn plan(database: &PathBuf, sql: &str) -> Vec<String> {
    let connection = Connection::open(database).unwrap();
    connection
        .execute_batch("PRAGMA temp_store=FILE; PRAGMA cache_size=-2000;")
        .unwrap();
    let mut statement = connection
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap();
    statement
        .query_map([], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

fn assert_ordered_by_index(database: &PathBuf, sql: &str, index: &str) {
    let details = plan(database, sql);
    assert!(
        details.iter().any(|detail| detail.contains(index)),
        "expected {index} in plan, got {details:?} for {sql}"
    );
    assert!(
        details
            .iter()
            .all(|detail| !detail.contains("USE TEMP B-TREE")),
        "expected no temporary sort, got {details:?} for {sql}"
    );
}

fn assert_forced_ordered_by_index(database: &PathBuf, sql: &str, index: &str) {
    assert!(
        sql.contains(&format!("INDEXED BY {index}")),
        "production SQL must pin {index}: {sql}"
    );
    assert_ordered_by_index(database, sql, index);
}

#[test]
fn registered_peer_inbox_production_queries_seek_each_identity_index() {
    let (directory, database) = migrated_db("registered-peer-inbox");
    let statements = [
        LIST_INBOX_FOR_RECIPIENT_SQL
            .replace("?1", "'ses-target'")
            .replace("?2", "'agent-target'")
            .replace("?3", "'Target'")
            .replace("?4", "'unread'")
            .replace("?5", "20")
            .replace("?6", "0"),
        COUNT_INBOX_FOR_RECIPIENT_SQL
            .replace("?1", "'ses-target'")
            .replace("?2", "'agent-target'")
            .replace("?3", "'Target'")
            .replace("?4", "'unread'"),
    ];

    for sql in statements {
        let details = plan(&database, &sql);
        for index in [
            "peer_messages_inbox_idx",
            "peer_messages_recipient_agent_idx",
        ] {
            assert!(
                details.iter().any(|detail| {
                    detail.contains("SEARCH peer_messages USING INDEX") && detail.contains(index)
                }),
                "expected an indexed identity seek through {index}, got {details:?} for {sql}"
            );
        }
        assert!(
            details
                .iter()
                .all(|detail| !detail.contains("SCAN peer_messages")),
            "expected no full peer_messages scan, got {details:?} for {sql}"
        );
    }

    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn work_item_list_queries_use_their_shipped_indexes_without_temp_btrees() {
    let (directory, database) = migrated_db("work-item-lists");
    let mut connection = Connection::open(&database).unwrap();
    let tx = connection.transaction().unwrap();
    {
        let mut insert = tx
            .prepare(
                "INSERT INTO work_items
                 (id,type,title,status,parent_id,created_at,updated_at)
                 VALUES (?1,'task',?1,?2,?3,?4,?4)",
            )
            .unwrap();
        for row in 0..4_096_i64 {
            insert
                .execute(params![
                    format!("wi-plan-{row:04}"),
                    if row % 2 == 0 { "open" } else { "done" },
                    (row % 8 == 0).then_some("wi-plan-parent"),
                    row + 1,
                ])
                .unwrap();
        }
    }
    tx.commit().unwrap();
    drop(connection);

    let all_items = prefrontal_core_store::LIST_WORK_ITEMS_SQL;
    let unindexed = all_items.replace("INDEXED BY work_items_created_at_idx", "NOT INDEXED");
    let unindexed_plan = plan(&database, &unindexed);
    assert!(
        unindexed_plan
            .iter()
            .any(|detail| detail.contains("USE TEMP B-TREE")),
        "the 4,096-row control must reproduce the old temporary sort: {unindexed_plan:?}"
    );
    assert_forced_ordered_by_index(&database, all_items, "work_items_created_at_idx");

    let by_status = prefrontal_core_store::LIST_WORK_ITEMS_BY_STATUS_SQL.replace("?1", "'open'");
    assert_forced_ordered_by_index(&database, &by_status, "work_items_status_idx");

    let children =
        prefrontal_core_store::LIST_CHILD_WORK_ITEMS_SQL.replace("?1", "'wi-plan-parent'");
    assert_forced_ordered_by_index(&database, &children, "work_items_parent_created_at_idx");

    let scoped = prefrontal_core_store::BOARD_WORK_ITEMS_SQL.replace("?1", "'session-plan'");
    let scoped_plan = plan(&database, &scoped);
    for index in [
        "work_items_claimed_scope_idx",
        "work_items_created_scope_idx",
    ] {
        assert!(
            scoped_plan.iter().any(|detail| detail.contains(index)),
            "scoped board query must use {index}: {scoped_plan:?}"
        );
    }

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn terminal_payload_aging_uses_its_partial_index_without_a_temp_sort() {
    let (directory, database) = db_with_indexes("payload-aging", true);
    let mut connection = Connection::open(&database).unwrap();
    connection
        .execute(
            "INSERT INTO consult
             (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
             VALUES ('ct_payload_aging', 'spec', 'primary', '/tmp', '{}', '{}', 'done', -1, 0, 1, 1, '/tmp', 'fixture-project', 0, NULL)",
            [],
        )
        .unwrap();
    let tx = connection.transaction().unwrap();
    let mut insert = tx
        .prepare(
            "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,
              phase_epoch,input_evidence_watermark,payload_digest,session_id,
              send_id,state,next_action_at,created_at)
             VALUES (?1,'ct_payload_aging','spec','classify',-1,?1,1,0,0,0,?1,'session',
                     ?2,'replied',0,1)",
        )
        .unwrap();
    // Keep the planner statistics absent: a broad terminal-payload population is the
    // production shape where the state index otherwise wins and requires a sort.
    for row in 0..4_096 {
        let attempt_id = format!("at_payload_aging_{row}");
        insert
            .execute(params![attempt_id, format!("send_payload_aging_{row}")])
            .unwrap();
        tx.execute(
            "INSERT INTO llm_attempt_body VALUES (?1,'{}')",
            [&attempt_id],
        )
        .unwrap();
    }
    drop(insert);
    tx.commit().unwrap();
    drop(connection);

    // The production statement, with its INDEXED BY stripped, is the control: on this
    // no-ANALYZE fixture the planner must pick the state index and sort, otherwise the
    // fixture does not reproduce the sort and the forced assertion below is vacuous.
    let production = prefrontal_core_store::TERMINAL_PAYLOAD_AGING_CANDIDATES_SQL
        .replace("?1", "100")
        .replace("?2", "128")
        .replace("?3", "100")
        .replace("?4", "100");
    let unforced_sql = production.replace(" INDEXED BY idx_llm_attempt_pending_payload_aging", "");
    assert_ne!(
        unforced_sql, production,
        "the production statement must carry INDEXED BY idx_llm_attempt_pending_payload_aging"
    );
    let unforced_plan = plan(&database, &unforced_sql);
    assert!(
        unforced_plan
            .iter()
            .any(|detail| detail.contains("idx_llm_attempt_canceling_recovery")),
        "the no-ANALYZE fixture must reproduce the competing state-index plan: {unforced_plan:?}"
    );
    assert!(
        unforced_plan
            .iter()
            .any(|detail| detail.contains("USE TEMP B-TREE")),
        "the no-ANALYZE fixture must reproduce the temporary sort: {unforced_plan:?}"
    );

    // The statement that ships must take the aging index with no temporary sort.
    assert_ordered_by_index(
        &database,
        &production,
        "idx_llm_attempt_pending_payload_aging",
    );

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn llm_attempt_session_lookup_uses_the_shipped_index_for_hits_and_misses() {
    let (directory, database) = migrated_db("llm-attempt-session");
    let mut connection = Connection::open(&database).unwrap();
    connection
        .execute(
            "INSERT INTO consult
             (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
             VALUES ('ct_llm_attempt_session', 'spec', 'primary', '/tmp', '{}', '{}', 'done', -1, 0, 1, 1, '/tmp', 'fixture-project', 0, NULL)",
            [],
        )
        .unwrap();
    let tx = connection.transaction().unwrap();
    {
        let mut insert = tx
            .prepare(
                "INSERT INTO llm_attempt
                 (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,
                  phase_epoch,input_evidence_watermark,payload_digest,session_id,
                  send_id,state,next_action_at,created_at)
                 VALUES (?1,'ct_llm_attempt_session','spec','classify',-1,?1,1,0,0,0,?1,
                         ?2,?3,'replied',0,1)",
            )
            .unwrap();
        for row in 0..3_001 {
            let attempt_id = format!("at_llm_attempt_session_{row}");
            insert
                .execute(params![
                    attempt_id,
                    format!("session-{row}"),
                    format!("send-llm-attempt-session-{row}"),
                ])
                .unwrap();
        }
        // A continued seat round or a same-model reseat prepares a new attempt
        // on the earlier attempt's session. The lookup must return the open
        // attempt even when a settled one is newer, and the newest settled one
        // when none is open.
        let mut shared = tx
            .prepare(
                "INSERT INTO llm_attempt
                 (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,
                  phase_epoch,input_evidence_watermark,payload_digest,session_id,
                  send_id,state,next_action_at,created_at)
                 VALUES (?1,'ct_llm_attempt_session','spec','classify',-1,?1,1,0,0,0,?1,
                         ?2,?1,?3,0,?4)",
            )
            .unwrap();
        for (attempt_id, session_id, state, created_at) in [
            ("at_shared_first", "session-shared", "replied", 1),
            ("at_shared_open", "session-shared", "prepared", 3),
            ("at_shared_answered_later", "session-shared", "replied", 5),
            ("at_settled_older", "session-settled", "replied", 1),
            ("at_settled_newer", "session-settled", "failed", 2),
        ] {
            shared
                .execute(params![attempt_id, session_id, state, created_at])
                .unwrap();
        }
    }
    tx.commit().unwrap();
    drop(connection);

    let production = prefrontal_core_store::GET_LLM_ATTEMPT_BY_SESSION_SQL;
    assert!(
        production.contains("INDEXED BY idx_llm_attempt_session"),
        "production session lookup must pin the session index: {production}"
    );
    for (label, session_id, expected_attempt_id) in [
        ("miss", "session-does-not-exist", None),
        ("hit", "session-2048", Some("at_llm_attempt_session_2048")),
        ("shared open", "session-shared", Some("at_shared_open")),
        (
            "shared settled",
            "session-settled",
            Some("at_settled_newer"),
        ),
    ] {
        let query = Connection::open(&database).unwrap();
        let attempt_id: Option<String> = query
            .query_row(production, [session_id], |row| row.get(0))
            .optional()
            .unwrap();
        assert_eq!(
            attempt_id.as_deref(),
            expected_attempt_id,
            "production lookup returned the wrong {label} result"
        );
        drop(query);

        let explain_sql = production.replace("?1", &format!("'{session_id}'"));
        let details = plan(&database, &explain_sql);
        assert!(
            details.iter().any(|detail| {
                detail.contains("SEARCH llm_attempt USING INDEX idx_llm_attempt_session")
            }),
            "expected the session index SEARCH for the {label} plan, got {details:?}"
        );
        assert!(
            details
                .iter()
                .all(|detail| !detail.contains("SCAN llm_attempt")),
            "the {label} plan must not scan llm_attempt: {details:?}"
        );
    }

    // Drop both the index and its hint to reproduce the previous unindexed
    // table-scan plan on the same 3,001-row fixture. The assertion above also
    // ensures this test fails if production stops pinning the index.
    let unforced_sql = production.replace(" INDEXED BY idx_llm_attempt_session", "");
    assert_ne!(unforced_sql, production);
    Connection::open(&database)
        .unwrap()
        .execute("DROP INDEX idx_llm_attempt_session", [])
        .unwrap();
    for session_id in ["session-does-not-exist", "session-2048"] {
        let explain_sql = unforced_sql.replace("?1", &format!("'{session_id}'"));
        let details = plan(&database, &explain_sql);
        assert!(
            details
                .iter()
                .any(|detail| detail.contains("SCAN llm_attempt")),
            "the unforced {session_id} control must reproduce a table scan: {details:?}"
        );
    }

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn named_production_reads_are_index_ordered_without_temp_btrees() {
    let (directory, database) = migrated_db("named-reads");
    assert_ordered_by_index(
        &database,
        "SELECT * FROM manager_task WHERE owner_provider_id = 'provider' ORDER BY time_created",
        "manager_task_owner_created_idx",
    );
    let lean_attempt_projection = "SELECT attempt_id, consult_id, phase, round, subject_key, attempt_n, phase_epoch, input_evidence_watermark, payload_digest, registry_context_json, usage_json, session_id, send_id, state, next_action_at, probe_attempts, cancel_requested_at, cancel_grace_at, result_ref, rejected_text, error_json, late_recovery_status, created_at, sent_at, settled_at FROM llm_attempt WHERE consult_id='consult' ORDER BY created_at,attempt_n";
    assert_ordered_by_index(
        &database,
        lean_attempt_projection,
        "idx_llm_attempt_consult_created",
    );
    assert_ordered_by_index(
        &database,
        lean_attempt_projection,
        "idx_llm_attempt_consult_created",
    );
    assert_ordered_by_index(
        &database,
        "SELECT c.consult_id FROM consult c WHERE c.phase NOT IN ('done','failed','superseded') ORDER BY c.recovery_order_at,c.updated_at,c.consult_id LIMIT 1000",
        "idx_consult_recovery_order",
    );
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn provider_recovery_reads_only_live_routing_identities() {
    use prefrontal_core_store::{
        HAS_PROVIDER_RECOVERY_TASKS_SQL, LIST_PROVIDER_RECOVERY_TASKS_SQL,
        LIST_TASK_OWNERS_FOR_PROVIDER_RECOVERY_SQL,
    };
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let (directory, database) = migrated_db("provider-recovery");
    let mut connection = Connection::open(&database).unwrap();
    let tx = connection.transaction().unwrap();
    for n in 0..4_096 {
        tx.execute(
            "INSERT INTO manager_task(background_task_id, owner_provider_id, task_state, status_snapshot, time_created, time_updated, prompt)
             VALUES (?1, 'owner', ?2, 'completed', 0, 0, ?3)",
            params![format!("history-{n}"), ["completed", "error", "cancelled", "interrupt"][n % 4], "x".repeat(2_048)],
        ).unwrap();
    }
    // Deliberately reverse lexical IDs at equal timestamps: the old owner index
    // orders ties by rowid, not by the task ID in the new covering index.
    for (id, state, recovery, created) in [
        ("z-running", Some("running"), "live", 2),
        ("a-null", None, "terminal", 2),
        ("legacy", Some("legacy-token"), "terminal", 1),
        ("pending", Some("pending"), "live", 3),
    ] {
        tx.execute(
            "INSERT INTO manager_task(background_task_id, session_id, owner_provider_id, task_state, recovery_state, status_snapshot, time_created, time_updated)
             VALUES (?1, ?1, 'owner', ?2, ?3, 'completed', ?4, ?4)",
            params![id, state, recovery, created],
        ).unwrap();
    }
    for (owner, state) in [
        ("terminal-only", Some("completed")),
        ("null-only", None),
        ("unknown-only", Some("legacy-token")),
    ] {
        tx.execute("INSERT INTO manager_task(background_task_id, owner_provider_id, task_state, recovery_state, status_snapshot, time_created, time_updated) VALUES (?1, ?1, ?2, 'terminal', 'completed', 1, 1)", params![owner, state]).unwrap();
    }
    tx.commit().unwrap();

    let control = LIST_PROVIDER_RECOVERY_TASKS_SQL.replace(
        "manager_task_provider_recovery_idx",
        "manager_task_owner_created_idx",
    );
    let old_plan = plan(&database, &control.replace("?1", "'owner'"));
    assert!(
        old_plan
            .iter()
            .any(|d| d.contains("USING INDEX manager_task_owner_created_idx")),
        "{old_plan:?}"
    );
    let details = plan(
        &database,
        &LIST_PROVIDER_RECOVERY_TASKS_SQL.replace("?1", "'owner'"),
    );
    let exists_plan = plan(
        &database,
        &HAS_PROVIDER_RECOVERY_TASKS_SQL.replace("?1", "'owner'"),
    );
    for query_plan in [&details, &exists_plan] {
        assert!(query_plan.iter().any(|d| d.contains("SEARCH manager_task USING COVERING INDEX manager_task_provider_recovery_idx (owner_provider_id=?)")), "{query_plan:?}");
        assert!(
            query_plan.iter().all(|d| !d.contains("SCAN manager_task")),
            "{query_plan:?}"
        );
    }
    eprintln!(
        "provider recovery before: {old_plan:?}; after: {details:?}; exists: {exists_plan:?}"
    );

    connection
        .authorizer(Some(|ctx: AuthContext<'_>| {
            if let AuthAction::Read {
                table_name: "manager_task",
                column_name,
            } = ctx.action
            {
                if !matches!(
                    column_name,
                    "background_task_id"
                        | "session_id"
                        | "owner_provider_id"
                        | "task_state"
                        | "recovery_state"
                        | "time_created"
                        | "ROWID"
                ) {
                    return Authorization::Deny;
                }
            }
            Authorization::Allow
        }))
        .unwrap();
    assert!(
        connection
            .prepare(
                "SELECT * FROM manager_task WHERE owner_provider_id='owner' ORDER BY time_created"
            )
            .is_err(),
        "the guard must reject the old wide query"
    );
    let mut statement = connection
        .prepare(LIST_PROVIDER_RECOVERY_TASKS_SQL)
        .unwrap();
    let rows = statement
        .query_map(["owner"], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        ["legacy", "z-running", "a-null", "pending"]
            .map(|id| (id.to_string(), Some(id.to_string())))
    );
    let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
    assert!(
        steps < 300,
        "recovery visited terminal history: {steps} VM steps"
    );
    let mut probe = connection.prepare(HAS_PROVIDER_RECOVERY_TASKS_SQL).unwrap();
    assert!(probe
        .query_row(["owner"], |row| row.get::<_, bool>(0))
        .unwrap());
    assert!(!probe
        .query_row(["missing"], |row| row.get::<_, bool>(0))
        .unwrap());
    assert!(probe.get_status(rusqlite::StatementStatus::VmStep) < 100);
    for (owner, expected) in [
        ("terminal-only", false),
        ("null-only", true),
        ("unknown-only", true),
    ] {
        assert_eq!(
            probe
                .query_row([owner], |row| row.get::<_, bool>(0))
                .unwrap(),
            expected,
            "{owner}"
        );
    }
    let owners = connection
        .prepare(LIST_TASK_OWNERS_FOR_PROVIDER_RECOVERY_SQL)
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        owners,
        vec!["owner", "owner"],
        "the dead-owner census keeps its stricter live predicate"
    );
    drop(statement);
    drop(probe);
    drop(connection);
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn live_child_projection_uses_live_parent_created_index_without_temp_btree() {
    let (directory, database) = migrated_db("live-child-projection");
    let production = LIST_NONTERMINAL_CHILDREN_SQL.replace("?1", "'ses-plan-parent'");
    assert_forced_ordered_by_index(
        &database,
        &production,
        "manager_task_nodark_live_children_idx",
    );
    let details = plan(&database, &production);
    assert!(details.iter().any(|detail| detail.contains("SEARCH manager_task USING INDEX manager_task_nodark_live_children_idx (parent_session_id=?)")),
            "expected a parent identity search, got {details:?} for {production}");
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn completed_delivery_backfill_seeks_completion_index_without_scanning_older_history() {
    use prefrontal_core_store::LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL as PRODUCTION;
    use rusqlite::StatementStatus::VmStep;

    let (directory, database) = migrated_db("delivery-backfill-window");
    let conn = Connection::open(&database).unwrap();
    conn.execute_batch(
        "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
             VALUES ('work','task','Backfill fixture','open',1,1);
         INSERT INTO manager_task(background_task_id, task_state, status_snapshot, time_created, time_updated)
             VALUES ('due','completed','completed',1,5000), ('later','completed','completed',1,5001),
                    ('exhausted','completed','completed',1,5002);
         INSERT INTO manager_completed_delivery_backfill_candidate(background_task_id, completed_at, run_started_at)
             SELECT background_task_id,time_updated,time_created FROM manager_task;
         INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
             SELECT background_task_id,'work',background_task_id,1 FROM manager_task;
         INSERT INTO manager_completed_delivery_backfill_retry(background_task_id, run_started_at, retry_after, failed_probes)
             VALUES ('later',1,6001,1), ('exhausted',1,5999,6), ('due',0,5999,6);",
    ).unwrap();
    let args = [32, 6000, 5000, 6];
    let steps = || {
        let mut stmt = conn.prepare(PRODUCTION).unwrap();
        let ids = stmt
            .query_map(args, |row| row.get::<_, String>("background_task_id"))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(ids, vec!["due"]);
        stmt.get_status(VmStep)
    };
    let baseline_steps = steps();

    conn.execute_batch(
        "BEGIN;
         WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<4096)
         INSERT INTO manager_task(background_task_id, task_state, status_snapshot, time_created, time_updated, completed_at)
            SELECT printf('old-%d',n),'completed','completed',n,5500,n FROM seq;
          INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
             SELECT background_task_id,'work',background_task_id,time_created FROM manager_task
             WHERE background_task_id LIKE 'old-%';
          INSERT INTO manager_completed_delivery_backfill_candidate(background_task_id, completed_at, run_started_at)
             SELECT background_task_id,completed_at,time_created FROM manager_task
             WHERE background_task_id LIKE 'old-%';
         COMMIT;",
    ).unwrap();
    let history_steps = steps();
    assert!(
        history_steps <= baseline_steps + 1,
        "the range scan may check the cutoff on the first old entry, but must not walk older history: {baseline_steps} -> {history_steps} VM steps"
    );

    let details = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {PRODUCTION}"))
        .unwrap()
        .query_map(args, |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        details.iter().all(|detail| !detail.contains("AUTOMATIC")),
        "expected no automatic index, got {details:?} for the shipped delivery-backfill statement"
    );
    assert!(
        details.iter().any(|detail| detail
            .starts_with("SEARCH manager_completed_delivery_backfill_candidate ")
            && detail.contains("manager_completed_delivery_backfill_candidate_by_completion")
            && detail.contains("completed_at>")),
        "expected a completion-time range seek on the candidate index, got {details:?}"
    );

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn worktree_pool_candidate_projection_uses_its_partial_index() {
    let (directory, database) = migrated_db("pool-candidates");
    let connection = Connection::open(&database).unwrap();
    let mut insert = connection
        .prepare(
            "INSERT INTO manager_task
             (background_task_id, status_snapshot, worktree_json, finalized_at,
              time_created, time_updated)
             VALUES (?1, 'completed', ?2, ?3, ?4, ?4)",
        )
        .unwrap();
    for row in 0..512 {
        let repo = format!("/repos/{}", row % 27);
        let finalized: Option<i64> = if row % 5 == 0 { None } else { Some(row as i64) };
        insert
            .execute(params![
                format!("bg_pool_candidate_{row}"),
                format!(r#"{{"path":"/tmp/{row}","repoRoot":"{repo}"}}"#),
                finalized,
                row as i64,
            ])
            .unwrap();
    }
    drop(insert);
    drop(connection);

    let production = prefrontal_core_store::WORKTREE_POOL_CANDIDATE_REPOS_SQL;
    assert!(
        production.contains("DISTINCT"),
        "the production statement must DISTINCT on repo_root"
    );
    assert!(
        production.contains("CASE WHEN finalized_at IS NULL THEN 0 ELSE 1 END"),
        "the production statement must order unfinalized rows first"
    );
    assert!(
        production.contains("GROUP BY"),
        "the production statement must collapse to one row per repo_root"
    );

    let details = plan(&database, production);
    assert!(
        details
            .iter()
            .any(|detail| detail.contains("manager_task_worktree_pool_candidates_idx")),
        "expected manager_task_worktree_pool_candidates_idx in plan, got {details:?}"
    );
    assert!(
        details.iter().all(|detail| !detail.contains("AUTOMATIC")),
        "expected no automatic index, got {details:?}"
    );
    let temp_sorts: Vec<_> = details
        .iter()
        .filter(|detail| detail.contains("USE TEMP B-TREE"))
        .cloned()
        .collect();
    // GROUP BY of short (repo_root, sort-key) tuples may still sort. That residual is
    // acceptable: it is not the full-row ORDER BY this projection replaced.
    for detail in &temp_sorts {
        assert!(
            detail.contains("GROUP BY")
                || detail.contains("DISTINCT")
                || detail.contains("ORDER BY"),
            "unexpected temp B-tree, got {details:?}"
        );
    }

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn worktree_pool_starting_checkout_projection_seeks_by_task_state() {
    let (directory, database) = migrated_db("pool-starting-checkouts");
    let sql = prefrontal_core_store::STARTING_WORKTREE_CHECKOUTS_SQL;
    let details = plan(&database, sql);
    assert!(
        details.iter().any(|detail| detail
            == "SEARCH manager_task USING INDEX ownership_live_tasks (task_state=?)"),
        "expected a starting-state seek, got {details:?}"
    );
    let connection = Connection::open(&database).unwrap();
    let stmt = connection.prepare(sql).unwrap();
    assert!(stmt.column_names().eq(["worktree_json"]));
    drop(stmt);
    drop(connection);
    let _ = std::fs::remove_dir_all(directory);
}

fn seed_worktree_maintenance_history(connection: &mut Connection, reclaimed_at: Option<i64>) {
    let tx = connection.transaction().unwrap();
    {
        let mut insert = tx
            .prepare(
                "INSERT INTO manager_task
                 (background_task_id, status_snapshot, worktree_json, finalized_at,
                  worktree_reclaimed_at, time_created, time_updated)
                 VALUES (?1, 'completed', ?2, 1, ?3, ?4, ?4)",
            )
            .unwrap();
        for row in 0..2048 {
            insert
                .execute(params![
                    format!("bg_history_{row}"),
                    format!(r#"{{"path":"/old/{row}","repoRoot":"/old","cleanupCompletedAt":1}}"#),
                    reclaimed_at,
                    row as i64,
                ])
                .unwrap();
        }
    }
    tx.commit().unwrap();
}

fn worktree_query_rows(
    connection: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> Vec<Vec<rusqlite::types::Value>> {
    let mut statement = connection.prepare(sql).unwrap();
    let columns = statement.column_count();
    statement
        .query_map(params, |row| {
            (0..columns).map(|column| row.get(column)).collect()
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn assert_worktree_projection_does_not_parse_json(
    connection: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) {
    let mut statement = connection.prepare(&format!("EXPLAIN {sql}")).unwrap();
    let functions = statement
        .query_map(params, |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, Option<String>>(5)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        functions.iter().all(|(opcode, function)| {
            !matches!(opcode.as_str(), "Function" | "PureFunc")
                || !function
                    .as_deref()
                    .is_some_and(|name| name.starts_with("json_"))
        }),
        "the expression index must supply the projection without parsing JSON: {functions:?}"
    );
}

#[test]
fn worktree_task_paths_use_the_owned_path_index_and_preserve_the_path_multiset() {
    let (directory, database) = migrated_db("owned-paths");
    let mut connection = Connection::open(&database).unwrap();
    seed_worktree_maintenance_history(&mut connection, Some(2));
    let mut insert = connection
        .prepare(
            "INSERT INTO manager_task
             (background_task_id, status_snapshot, worktree_json, finalized_at,
              time_created, time_updated)
             VALUES (?1, 'running', ?2, ?3, 10000, 10000)",
        )
        .unwrap();
    for (row, (json, finalized)) in [
        (Some(r#"{"path":"/live"}"#), None),
        (Some(r#"{"path":"/finalized"}"#), Some(1)),
        (
            Some(r#"{"path":"/legacy","cleanupCompletedAt":1}"#),
            Some(1),
        ),
        (Some(r#"{"path":"/live"}"#), None),
        (Some(r#"{"path":""}"#), None),
        (Some(r#"{"path":12}"#), None),
        (Some(r#"{"path":null}"#), None),
        (Some(r#"{"path":true}"#), None),
        (Some(r#"{"path":{}}"#), None),
        (Some("{}"), None),
        (Some("null"), None),
        (Some("malformed"), None),
        (Some(""), None),
        (None, None),
    ]
    .into_iter()
    .enumerate()
    {
        insert
            .execute(params![format!("bg_owned_{row}"), json, finalized])
            .unwrap();
    }
    drop(insert);

    let production = prefrontal_core_store::LIST_WORKTREE_TASK_PATHS_SQL;
    assert_ordered_by_index(
        &database,
        production,
        "manager_task_worktree_owned_paths_idx",
    );
    assert_worktree_projection_does_not_parse_json(&connection, production, []);
    let mut paths: Vec<String> = connection
        .prepare(production)
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let mut original_paths: Vec<String> = connection
        .prepare(
            "SELECT CASE WHEN json_valid(worktree_json)
                         AND json_type(worktree_json, '$.path') = 'text'
                         THEN json_extract(worktree_json, '$.path') END
             FROM manager_task NOT INDEXED
             WHERE worktree_json IS NOT NULL AND worktree_json != ''
               AND worktree_reclaimed_at IS NULL",
        )
        .unwrap()
        .query_map([], |row| row.get::<_, Option<String>>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
        .into_iter()
        .flatten()
        .collect();
    paths.sort();
    original_paths.sort();
    assert_eq!(paths, original_paths);
    assert_eq!(paths, ["", "/finalized", "/legacy", "/live", "/live"]);
    drop(connection);
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn worktree_reclaim_candidates_use_their_partial_index_without_automatic_or_temp_sort() {
    let (directory, database) = migrated_db("reclaim-candidates");
    let mut connection = Connection::open(&database).unwrap();
    seed_worktree_maintenance_history(&mut connection, None);
    let mut insert = connection
        .prepare(
            "INSERT INTO manager_task
             (background_task_id, status_snapshot, worktree_json, finalized_at,
              worktree_reclaimed_at, time_created, time_updated)
             VALUES (?1, 'completed', ?2, ?3, ?4, 10000, ?5)",
        )
        .unwrap();
    for (row, (json, finalized, reclaimed)) in [
        (Some(r#"{"path":"/pending"}"#), Some(1), None),
        (Some("malformed"), Some(1), None),
        (Some(r#"{"cleanupCompletedAt":null}"#), Some(1), None),
        (Some(r#"{"cleanupCompletedAt":"1"}"#), Some(1), None),
        (Some(r#"{"cleanupCompletedAt":true}"#), Some(1), None),
        (Some(r#"{"cleanupCompletedAt":1.5}"#), Some(1), None),
        (Some(r#"{"cleanupCompletedAt":0}"#), Some(1), None),
        (Some("{}"), Some(1), Some(2)),
        (Some("{}"), None, None),
        (Some(""), Some(1), None),
        (None, Some(1), None),
    ]
    .into_iter()
    .enumerate()
    {
        insert
            .execute(params![
                format!("bg_reclaim_candidate_{row}"),
                json,
                finalized,
                reclaimed,
                10000 + row as i64,
            ])
            .unwrap();
    }
    drop(insert);

    let production = prefrontal_core_store::LIST_WORKTREE_RECLAIM_CANDIDATES_SQL;
    assert!(
        production.contains("json_valid(worktree_json)"),
        "the production statement must guard json_type with json_valid"
    );
    assert!(
        production.contains("json_type(worktree_json,'$.cleanupCompletedAt')"),
        "the production statement must prefilter cleanupCompletedAt in SQL"
    );

    let details = plan(&database, production);
    assert!(
        details
            .iter()
            .any(|detail| detail.contains("manager_task_worktree_cleanup_pending_idx")),
        "expected manager_task_worktree_cleanup_pending_idx in plan, got {details:?}"
    );
    assert!(
        details.iter().all(|detail| !detail.contains("AUTOMATIC")),
        "expected no automatic index, got {details:?}"
    );
    assert!(
        details
            .iter()
            .all(|detail| !detail.contains("USE TEMP B-TREE")),
        "expected no temporary sort, got {details:?}"
    );

    let rows = worktree_query_rows(&connection, production, []);
    let baseline = production
        .replace(" INDEXED BY manager_task_worktree_cleanup_pending_idx", "")
        .replace("FROM manager_task", "FROM manager_task NOT INDEXED");
    assert_eq!(rows, worktree_query_rows(&connection, &baseline, []));
    let ids: Vec<_> = rows.iter().map(|row| row[0].clone()).collect();
    assert_eq!(
        ids,
        (0..6)
            .map(|row| rusqlite::types::Value::Text(format!("bg_reclaim_candidate_{row}")))
            .collect::<Vec<_>>(),
        "only pending cleanup rows, including malformed JSON and non-integer markers, survive"
    );
    drop(connection);
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn worktree_recent_launch_repos_seek_the_window_and_preserve_reclaimed_launches() {
    let (directory, database) = migrated_db("recent-launches");
    let mut connection = Connection::open(&database).unwrap();
    seed_worktree_maintenance_history(&mut connection, Some(2));
    let mut insert = connection
        .prepare(
            "INSERT INTO manager_task
             (background_task_id, status_snapshot, worktree_json, finalized_at,
              worktree_reclaimed_at, time_created, time_updated)
             VALUES (?1, 'completed', ?2, 1, ?3, ?4, ?4)",
        )
        .unwrap();
    for (row, (json, reclaimed, created)) in [
        (Some(r#"{"repoRoot":"/a"}"#), Some(2), 10000),
        (Some(r#"{"repoRoot":"/a"}"#), Some(2), 11000),
        (Some(r#"{"repoRoot":"/b"}"#), None, 10500),
        (Some(r#"{"repoRoot":"/c"}"#), None, 11000),
        (Some(r#"{"repoRoot":"/boundary"}"#), None, 10000),
        (Some(r#"{"repoRoot":"/too-old"}"#), None, 9999),
        (Some(r#"{"repoRoot":false}"#), None, 11000),
        (Some(r#"{"repoRoot":null}"#), None, 11000),
        (Some("{}"), None, 11000),
        (Some("malformed"), None, 11000),
        (Some(""), None, 11000),
        (None, None, 11000),
    ]
    .into_iter()
    .enumerate()
    {
        insert
            .execute(params![
                format!("bg_recent_{row}"),
                json,
                reclaimed,
                created
            ])
            .unwrap();
    }
    drop(insert);
    let production = prefrontal_core_store::WORKTREE_POOL_RECENT_LAUNCH_REPOS_SQL;
    let details: Vec<String> = connection
        .prepare(&format!("EXPLAIN QUERY PLAN {production}"))
        .unwrap()
        .query_map([10000], |row| row.get(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(
        details.iter().any(|detail| {
            detail
                .contains("SEARCH manager_task USING INDEX manager_task_worktree_recent_launch_idx")
                && detail.contains("time_created>?")
        }),
        "expected a launch-window index range seek, got {details:?}"
    );
    assert!(details.iter().all(|detail| !detail.contains("AUTOMATIC")));
    let rows = worktree_query_rows(&connection, production, [10000]);
    let baseline = production
        .replace(" INDEXED BY manager_task_worktree_recent_launch_idx", "")
        .replace("FROM manager_task", "FROM manager_task NOT INDEXED");
    assert_eq!(rows, worktree_query_rows(&connection, &baseline, [10000]));
    use rusqlite::types::Value::{Integer, Text};
    assert_eq!(
        rows,
        vec![
            vec![Text("/a".into()), Integer(11000)],
            vec![Text("/c".into()), Integer(11000)],
            vec![Text("/b".into()), Integer(10500)],
            vec![Text("/boundary".into()), Integer(10000)],
        ],
        "the inclusive window counts reclaimed tasks and orders ties by repository"
    );
    drop(connection);
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn worktree_neighbour_queries_keep_their_indexes_with_reclaim_index_present() {
    let (directory, database) = migrated_db("reclaim-neighbours");
    let connection = Connection::open(&database).unwrap();
    let mut insert = connection
        .prepare(
            "INSERT INTO manager_task
             (background_task_id, status_snapshot, worktree_json, finalized_at,
              time_created, time_updated)
             VALUES (?1, 'completed', ?2, ?3, ?4, ?4)",
        )
        .unwrap();
    for row in 0..512 {
        let finalized: Option<i64> = if row % 5 == 0 { None } else { Some(row as i64) };
        insert
            .execute(params![
                format!("bg_reclaim_neighbour_{row}"),
                format!(
                    r#"{{"path":"/tmp/{row}","repoRoot":"/repos/{}"}}"#,
                    row % 27
                ),
                finalized,
                row as i64,
            ])
            .unwrap();
    }
    drop(insert);
    let index_sql: String = connection
        .query_row(
            "SELECT sql FROM sqlite_master
             WHERE type='index' AND name='manager_task_worktree_reclaim_candidates_idx'",
            [],
            |row| row.get(0),
        )
        .expect("manager_task_worktree_reclaim_candidates_idx must exist");
    assert!(
        index_sql.contains("finalized_at IS NOT NULL"),
        "reclaim index WHERE must require finalized_at IS NOT NULL so it cannot cover the unfinalized query, got {index_sql}"
    );
    assert!(
        !index_sql.contains("CASE WHEN finalized_at IS NULL"),
        "reclaim index must not lead with the pool-candidate finalized CASE, got {index_sql}"
    );
    drop(connection);

    let pool = prefrontal_core_store::WORKTREE_POOL_CANDIDATE_REPOS_SQL;
    let pool_details = plan(&database, pool);
    assert!(
        pool_details
            .iter()
            .any(|detail| detail.contains("manager_task_worktree_pool_candidates_idx")),
        "expected manager_task_worktree_pool_candidates_idx in pool plan, got {pool_details:?}"
    );
    assert!(
        pool_details
            .iter()
            .all(|detail| { !detail.contains("manager_task_worktree_reclaim_candidates_idx") }),
        "reclaim index must not appear in the pool-candidate plan, got {pool_details:?}"
    );

    let unfinalized = "SELECT * FROM manager_task
         WHERE worktree_json IS NOT NULL AND worktree_json != ''
           AND finalized_at IS NULL AND worktree_reclaimed_at IS NULL
         ORDER BY time_updated";
    let unfinalized_details = plan(&database, unfinalized);
    assert!(
        unfinalized_details
            .iter()
            .any(|detail| detail.contains("manager_task_unfinalized_worktree_idx")),
        "expected manager_task_unfinalized_worktree_idx in unfinalized plan, got {unfinalized_details:?}"
    );
    assert!(
        unfinalized_details
            .iter()
            .all(|detail| { !detail.contains("manager_task_worktree_reclaim_candidates_idx") }),
        "reclaim index must not appear in the unfinalized plan, got {unfinalized_details:?}"
    );

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn room_head_seq_seeks_the_newest_ordinary_room_event() {
    let (_directory, database) = migrated_db("room-head");
    let connection = Connection::open(&database).unwrap();
    connection
        .execute_batch(
            "WITH RECURSIVE events(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM events WHERE n<2000)
        INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
        SELECT 'big', n, 'post', 'member', '{}', n FROM events;",
        )
        .unwrap();
    let mut stmt = connection.prepare(ROOM_HEAD_SEQ_SQL).unwrap();
    let head: i64 = stmt.query_row(["big"], |r| r.get(0)).unwrap();
    assert_eq!(head, 2000);
    let steps = stmt.get_status(rusqlite::StatementStatus::VmStep);
    assert!(
        steps < 200,
        "room head must seek, not walk 2000 events: {steps} steps"
    );
    assert_eq!(
        stmt.query_row(["missing"], |r| r.get::<_, i64>(0)).unwrap(),
        0
    );
}

#[test]
fn fleet_board_statuses_seek_the_native_live_status_index() {
    let (_directory, database) = migrated_db("board-status-native");
    let sql = FLEET_BOARD_STATUSES_SQL.replace("?1", "'agent-a'");
    assert_forced_ordered_by_index(&database, &sql, "board_one_live_status");
}
#[test]
fn board_ask_projection_reads_only_the_visible_partial_index() {
    // A session's ask history grows without bound (answered and consumed rows
    // are retained); the board read must touch only the rows still visible.
    let (_directory, database) = migrated_db("board-asks");
    let connection = Connection::open(&database).unwrap();
    let mut insert = connection
        .prepare(
            "INSERT INTO ask_requests(request_id, asker_session_id, recipient_kind, question,
                                      asked_at, canceled_at, consumed_at, answered_at)
             VALUES (?1, 'ses_board', 'user', 'q', ?2, ?3, ?4, ?5)",
        )
        .unwrap();
    for n in 0..2_000i64 {
        // Every 400th row is still visible; 1 of those is answered but unconsumed.
        let visible = n % 400 == 0;
        let consumed: Option<i64> = if visible { None } else { Some(n + 1) };
        let answered: Option<i64> = if n == 800 { Some(n + 1) } else { None };
        insert
            .execute(params![
                format!("ask_{n:05}"),
                n,
                Option::<i64>::None,
                consumed,
                answered
            ])
            .unwrap();
    }
    drop(insert);
    let mut statement = connection.prepare(LIST_BOARD_ASKS_SQL).unwrap();
    let ids = statement
        .query_map(params!["ses_board"], |row| {
            row.get::<_, String>("request_id")
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        ids,
        vec![
            "ask_00000",
            "ask_00400",
            "ask_00800",
            "ask_01200",
            "ask_01600"
        ],
        "visible rows in asked_at order, answered-unconsumed included, consumed excluded"
    );
    let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
    assert!(
        steps < 400,
        "board ask read over a 2,000-row history took {steps} VM steps; it is walking the history"
    );
}

/// Session-to-agent resolution under one harness seeks the residence session
/// index instead of scanning the agents. That index belongs to the
/// residence table and cannot also order by agent id, so the few matches at one
/// session are sorted. The cross-harness lookup's plan is pinned by
/// `inbox_caller_session_after_identity_cut_seeks_residences_before_agents`.
#[test]
fn live_agent_session_lookups_seek_the_residence_session_index() {
    let (directory, database) = migrated_db("agent-session");
    let sql = FIND_LIVE_AGENT_BY_RESIDENCE_SESSION_SQL
        .replace("?1", "'opencode'")
        .replace("?2", "'ses_x'");
    let details = plan(&database, &sql);
    assert!(
        details.iter().any(|line| line
            == "SEARCH d USING INDEX agent_residence_session (residence_harness=? AND <expr>=?)"),
        "expected a residence session seek, got {details:?} for {sql}"
    );
    assert!(
        details.iter().all(|line| !line.starts_with("SCAN")),
        "expected no scan, got {details:?} for {sql}"
    );
    std::fs::remove_dir_all(directory).ok();
}

#[test]
fn inbox_caller_session_after_identity_cut_seeks_residences_before_agents() {
    let (directory, database) = open_plan_db("inbox-caller-session", false, true);
    let sql = resolve_live_agent_by_session_sql(true).replace("?1", "'ses_x'");
    let details = plan(&database, &sql);
    assert!(
        details.iter().any(|line| line.contains(
            "SEARCH d USING INDEX agent_residence_session (residence_harness=? AND <expr>=?)"
        )) && details.iter().any(|line| line.contains(
            "SEARCH a USING INDEX sqlite_autoindex_agent_identity_replica_agent_1 (agent_id=?)"
        )) && details.iter().all(|line| !line.starts_with("SCAN a")),
        "expected to seek local residences for one session, then find their live identities: {details:?}"
    );
    std::fs::remove_dir_all(directory).ok();
}

#[test]
fn inbox_listing_seeks_only_listable_rows_for_each_owned_target() {
    let (directory, database) = db_with_indexes("listable-inbox", true);
    let sql = inbox_listable_items_sql().replace("?1", "'agent-head'");
    let details = plan(&database, &sql);
    assert_eq!(
        details.iter().filter(|line| line.starts_with("SEARCH inbox_item USING") && line.contains(
            "inbox_item_listable_target_idx (target_kind=? AND target_id=?)"
        )).count(),
        2,
        "expected both inbox arms to seek the partial index, excluding retained history: {details:?}"
    );
    std::fs::remove_dir_all(directory).ok();
}

/// The due-reconcile pass selects its two arms as separate statements, each on
/// its own partial index with no temporary sort; as one OR they scanned the
/// unsettled backlog every 30 seconds.
#[test]
fn due_reconcile_arms_seek_their_partial_indexes() {
    let (directory, database) = migrated_db("due-reconcile-arms");
    let connection = Connection::open(&database).unwrap();
    connection
        .execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM n WHERE i < 600) \
             INSERT INTO effect_intent(effect_id, effect_type, owner_provider, intent_epoch, payload_json, status, next_reconcile_at, created_at) \
             SELECT 'e' || i, CASE WHEN i % 2 = 0 THEN 'create_session' ELSE 'notify_parent' END, 'p', 1, '{}', 'sent_pending', 100000 + i, i FROM n; \
             ANALYZE;",
        )
        .unwrap();
    drop(connection);
    for class in [
        "effect_type = 'create_session'",
        "effect_type != 'create_session'",
    ] {
        let ordinary = format!(
            "{SELECT_INTENT} WHERE {} AND {class} ORDER BY next_reconcile_at ASC LIMIT 24",
            DUE_ORDINARY_CLAUSE.replace("?1", "1000")
        );
        let index = if class.contains("!=") {
            "effect_intent_due_finalization_reconcile_idx"
        } else {
            "effect_intent_due_create_reconcile_idx"
        };
        assert_ordered_by_index(&database, &ordinary, index);
        let quiet = format!(
            "{SELECT_INTENT} INDEXED BY {DUE_QUIET_HELD_INDEX} WHERE {} AND {class} ORDER BY next_reconcile_at ASC LIMIT 24",
            DUE_QUIET_HELD_CLAUSE.replace("?1", "1000")
        );
        let details = plan(&database, &quiet);
        assert!(
            details.iter().any(|d| d.contains(DUE_QUIET_HELD_INDEX)),
            "quiet arm reads its partial index, got {details:?}"
        );
    }
    std::fs::remove_dir_all(directory).ok();
}

fn assert_provisional_identity_index(
    role: prefrontal_core_store::ProvisionalIdentityRole,
    index: &str,
) {
    let (directory, database) = migrated_db(index);
    let sql = role.load_sql();
    assert_forced_ordered_by_index(&database, &sql, index);
    let details = plan(&database, &sql);
    assert!(
        details.iter().all(|detail| !detail.contains("AUTOMATIC")),
        "expected no automatic index, got {details:?}"
    );
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn provisional_peer_message_recipient_uses_partial_index() {
    assert_provisional_identity_index(
        prefrontal_core_store::ProvisionalIdentityRole::PeerMessageRecipient,
        "peer_messages_provisional_identity_idx",
    );
}

#[test]
fn provisional_manager_task_parent_uses_covering_index() {
    let index = "manager_task_parent_provisional_cover_idx";
    let (directory, database) = db_with_indexes(index, true);
    let sql = prefrontal_core_store::ProvisionalIdentityRole::ManagerTaskParent.load_sql();
    assert_forced_ordered_by_index(&database, &sql, index);
    let details = plan(&database, &sql);
    assert!(
        details
            .iter()
            .any(|detail| detail.contains(&format!("COVERING INDEX {index}"))),
        "expected a covering parent scan, got {details:?}"
    );
    assert!(
        details.iter().all(|detail| !detail.contains("AUTOMATIC")),
        "{details:?}"
    );
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn provisional_consult_caller_uses_partial_index() {
    assert_provisional_identity_index(
        prefrontal_core_store::ProvisionalIdentityRole::ConsultCaller,
        "consult_provisional_identity_idx",
    );
}

#[test]
fn provisional_primary_session_evidence_uses_partial_index() {
    assert_provisional_identity_index(
        prefrontal_core_store::ProvisionalIdentityRole::PrimarySessionEvidence,
        "primary_session_evidence_provisional_identity_idx",
    );
}

#[test]
fn provisional_task_worktree_uses_partial_expression_index() {
    assert_provisional_identity_index(
        prefrontal_core_store::ProvisionalIdentityRole::TaskWorktree,
        "manager_task_worktree_provisional_identity_idx",
    );
}
