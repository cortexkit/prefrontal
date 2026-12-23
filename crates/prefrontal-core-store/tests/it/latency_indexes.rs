use prefrontal_core_store::dev_descriptor;
use rusqlite::Connection;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static N: AtomicU64 = AtomicU64::new(0);

fn migrated_db(label: &str) -> (PathBuf, PathBuf) {
    db_with_indexes(label, false)
}

fn db_with_indexes(label: &str, deferred_indexes: bool) -> (PathBuf, PathBuf) {
    let n = N.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let dir = prefrontal_core_store::scratch_root().join(format!(
        "latency-indexes-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("core.db");
    let desc = dev_descriptor(
        "prefrontal-core-latency-index-test",
        db.to_string_lossy().to_string(),
    );
    let store =
        prefrontal_core_store::open_migrated_for_tests(&desc).expect("open applies migrations");
    if deferred_indexes {
        store.prepare_deferred_migration_indexes().unwrap();
    }
    drop(store);
    (dir, db)
}

fn explain_details(db: &PathBuf, sql: &str) -> Vec<String> {
    let conn = Connection::open(db).expect("open sqlite for explain");
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("prepare explain");
    stmt.query_map([], |row| row.get::<_, String>(3))
        .expect("query explain")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("collect explain")
}

fn assert_plan_mentions(db: &PathBuf, sql: &str, needle: &str) {
    let details = explain_details(db, sql);
    assert!(
        details.iter().any(|detail| detail.contains(needle)),
        "expected query plan to mention {needle}; plan was {details:?} for {sql}"
    );
}

fn assert_plan_does_not_sort_with_temp_btree(db: &PathBuf, sql: &str) {
    let details = explain_details(db, sql);
    assert!(
        !details
            .iter()
            .any(|detail| detail.contains("USE TEMP B-TREE")),
        "expected no temporary sort; plan was {details:?} for {sql}"
    );
}

fn execute_batch(db: &PathBuf, sql: &str) {
    Connection::open(db)
        .expect("open sqlite for schema change")
        .execute_batch(sql)
        .expect("apply schema change");
}

#[test]
fn manager_hot_predicates_use_latency_indexes() {
    let (dir, db) = migrated_db("manager");
    assert_plan_mentions(
        &db,
        "SELECT * FROM manager_task WHERE recovery_state = 'live' AND task_state = 'running'",
        "manager_task_recovery_task_state_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT * FROM manager_task WHERE worktree_json IS NOT NULL AND worktree_json != '' AND finalized_at IS NULL AND worktree_reclaimed_at IS NULL ORDER BY time_updated",
        "manager_task_unfinalized_worktree_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT * FROM manager_task WHERE recovery_state != 'terminal' AND task_state NOT IN ('completed','error','cancelled','interrupt') ORDER BY time_created",
        "manager_task_live_set_idx",
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn effect_intent_hot_predicates_use_latency_indexes() {
    let (dir, db) = migrated_db("effects");
    assert_plan_mentions(
        &db,
        "SELECT * FROM effect_intent WHERE target_session = 'ses' AND effect_type = 'prompt_session' AND status = 'sent_pending'",
        "effect_intent_target_type_status_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT effect_id FROM effect_intent WHERE status = 'completed' AND settled_at IS NOT NULL AND settled_at < 1000",
        "effect_intent_status_settled_idx",
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn due_effect_reconcile_queries_use_partial_indexes_without_sorting() {
    let (dir, db) = migrated_db("effect-reconcile");
    execute_batch(
        &db,
        "WITH RECURSIVE intent_rows(n) AS (VALUES(1) UNION ALL SELECT n + 1 FROM intent_rows WHERE n < 600) \
         INSERT INTO effect_intent (effect_id, effect_type, owner_provider, intent_epoch, payload_json, status, reconcile_attempts, next_reconcile_at, created_at) \
         SELECT 'intent-' || n, CASE WHEN n % 2 = 0 THEN 'create_session' ELSE 'notify_parent' END, 'provider', 0, '{}', CASE WHEN n % 3 = 0 THEN 'sent_pending' WHEN n % 3 = 1 THEN 'outcome_unknown' ELSE 'completed' END, 0, n, n FROM intent_rows; \
         ANALYZE;",
    );
    let cases = [
        (
            "SELECT * FROM effect_intent WHERE status IN ('sent_pending','outcome_unknown') AND next_reconcile_at IS NOT NULL AND next_reconcile_at <= 1000 AND effect_type = 'create_session' ORDER BY next_reconcile_at ASC LIMIT 24",
            "effect_intent_due_create_reconcile_idx",
            "CREATE INDEX effect_intent_due_create_reconcile_idx ON effect_intent(next_reconcile_at, status) WHERE next_reconcile_at IS NOT NULL AND effect_type = 'create_session';",
        ),
        (
            "SELECT * FROM effect_intent WHERE status IN ('sent_pending','outcome_unknown') AND next_reconcile_at IS NOT NULL AND next_reconcile_at <= 1000 AND effect_type != 'create_session' ORDER BY next_reconcile_at ASC LIMIT 8",
            "effect_intent_due_finalization_reconcile_idx",
            "CREATE INDEX effect_intent_due_finalization_reconcile_idx ON effect_intent(next_reconcile_at, status) WHERE next_reconcile_at IS NOT NULL AND effect_type != 'create_session';",
        ),
    ];

    for (sql, index, restore_index) in cases {
        assert_plan_does_not_sort_with_temp_btree(&db, sql);
        execute_batch(&db, &format!("DROP INDEX {index};"));
        let regressed = explain_details(&db, sql);
        assert!(
            regressed
                .iter()
                .any(|detail| detail.contains("USE TEMP B-TREE")),
            "dropping {index} must restore the temporary sort; plan was {regressed:?} for {sql}"
        );
        execute_batch(&db, restore_index);
        assert_plan_does_not_sort_with_temp_btree(&db, sql);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn rooms_deadline_and_event_predicates_use_indexes() {
    let (dir, db) = migrated_db("rooms");
    assert_plan_mentions(
        &db,
        "SELECT * FROM room_events WHERE room_id = 'room' ORDER BY seq ASC",
        "sqlite_autoindex_room_events_1",
    );
    assert_plan_mentions(
        &db,
        "SELECT room_id FROM rooms WHERE state = 'convened' AND start_deadline_at < 1000 ORDER BY updated_at ASC, room_id ASC",
        "rooms_due_convened_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT room_id FROM rooms WHERE state = 'starting' AND starting_at IS NOT NULL AND starting_at + entry_grace_ms < 1000 ORDER BY updated_at ASC, room_id ASC",
        "rooms_due_starting_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT room_id FROM rooms WHERE state = 'active' ORDER BY updated_at ASC, room_id ASC",
        "rooms_due_active_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT room_id FROM rooms WHERE mode = 'meeting' AND next_driver_at IS NOT NULL AND next_driver_at < 1000 ORDER BY next_driver_at, room_id",
        "rooms_next_driver_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT * FROM room_events WHERE room_id = 'room' AND kind = 'post' AND seq <= 10 ORDER BY seq DESC LIMIT 1",
        "room_events_room_kind_idx",
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn ask_completion_and_pending_predicates_use_materialized_indexes() {
    let (dir, db) = migrated_db("asks");
    assert_plan_mentions(
        &db,
        "SELECT MAX(resolution_at) FROM ask_requests WHERE task_id = 'bg' AND blocking = 1 AND recipient_kind = 'parent_session'",
        "ask_requests_task_resolution_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT 1 FROM ask_requests WHERE task_id = 'bg' AND blocking = 1 AND recipient_kind = 'parent_session' AND resolution_at >= 1000",
        "ask_requests_task_resolution_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT * FROM ask_requests WHERE parent_session_id = 'ses' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL ORDER BY asked_at",
        "ask_requests_parent_pending_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT * FROM ask_requests WHERE answered_at IS NOT NULL AND consumed_at IS NULL AND canceled_at IS NULL ORDER BY answered_at",
        "ask_requests_answered_unconsumed_all_idx",
    );
    assert_plan_mentions(
        &db,
        "SELECT * FROM ask_requests WHERE recipient_kind = 'user' AND answered_at IS NOT NULL AND consumed_at IS NULL AND canceled_at IS NULL ORDER BY answered_at LIMIT 128",
        "ask_requests_recipient_answered_unconsumed_idx",
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The per-fire cooldown lookup must seek the source index rather than walk
/// the agent's delivery history.
#[test]
fn wake_cooldown_lookup_uses_the_source_delivery_index() {
    let (dir, db) = migrated_db("wake-source-max");
    // The explain helper binds no parameters; the plan is the same for any
    // bound values, so the placeholders are replaced with literals here.
    let sql = prefrontal_core_store::wake_delivery::LAST_WAKE_DELIVERY_FOR_SOURCE_SQL
        .replace("?1", "'agent'")
        .replace("?2", "'schedule'")
        .replace("?3", "'key'");
    assert_plan_mentions(&db, &sql, "idx_wake_fire_source_delivery");
    let _ = std::fs::remove_dir_all(dir);
}

/// A fresh store without planner statistics must seek repairable tasks first
/// and probe their execution by owner, not scan the execution history.
#[test]
fn stranded_execution_candidates_seek_repairable_tasks_then_their_executions() {
    let (dir, db) = db_with_indexes("stranded", true);
    let sql = prefrontal_core_store::STRANDED_EXECUTION_CANDIDATES_SQL;
    // Bound as the production call binds: stale-before, limit, cursor, finalized-after.
    let conn = Connection::open(&db).expect("open sqlite for explain");
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("prepare explain");
    let details = stmt
        .query_map(
            rusqlite::params![1_000_000_i64, 32_i64, Option::<String>::None, 0_i64],
            |row| row.get::<_, String>(3),
        )
        .expect("query explain")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("collect explain");
    let task = details.iter().position(|step| {
        step.starts_with("SEARCH tf ")
            && step.contains("manager_task_stranded_repair_source_idx (<expr>>?)")
    });
    let execution = details.iter().position(|step| {
        step.starts_with("SEARCH x ")
            && step.contains("work_item_executions_background_owner_unique (background_task_id=?)")
    });
    assert!(
        matches!((task, execution), (Some(task), Some(execution)) if task < execution),
        "expected a task range seek followed by execution owner lookups, got {details:?}"
    );
    std::fs::remove_dir_all(dir).ok();
}

/// The create-orphan reaper runs every recovery pass; without an index led by
/// (effect_type, status) it walked every completed intent of any type and
/// sorted the survivors in a temp b-tree. The plan is pinned on a
/// migrated statistics-free store, bound as production binds.
#[test]
fn create_orphan_candidates_search_the_type_status_index_without_a_temp_sort() {
    let (dir, db) = migrated_db("create-orphans");
    let sql = prefrontal_core_store::CREATE_ORPHAN_CANDIDATES_SQL;
    let conn = Connection::open(&db).expect("open sqlite for explain");
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("prepare explain");
    let details = stmt
        .query_map(rusqlite::params![64_i64], |row| row.get::<_, String>(3))
        .expect("query explain")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("collect explain");
    let outer = details
        .iter()
        .find(|detail| detail.starts_with("SEARCH i") || detail.starts_with("SCAN i"))
        .cloned()
        .unwrap_or_else(|| panic!("no plan row for the outer intent scan: {details:?}"));
    assert!(
        outer.contains("effect_intent_type_status_created_idx"),
        "the outer scan must use the (effect_type, status, created_at) index; plan row was {outer:?}"
    );
    assert!(
        !details
            .iter()
            .any(|detail| detail.contains("USE TEMP B-TREE FOR ORDER BY")),
        "creation order comes from the index; plan was {details:?}"
    );
    std::fs::remove_dir_all(dir).ok();
}

/// A read can settle the mirror even when its wake never arrived. Retention
/// must seek by settlement time, without scanning or sorting retained history.
#[test]
fn peer_message_retention_seeks_the_settled_time_index_without_a_temp_sort() {
    let (dir, db) = db_with_indexes("peer-retention", true);
    let sql = prefrontal_core_store::PRUNE_SETTLED_PEER_MESSAGES_SQL;
    let conn = Connection::open(&db).expect("open sqlite for explain");
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("prepare explain");
    let details = stmt
        .query_map(rusqlite::params![1_000_i64, 128_i64], |row| {
            row.get::<_, String>(3)
        })
        .expect("query explain")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("collect explain");
    // The outer DELETE looks rows up by primary key; the row under test is the
    // candidate subquery's, which must seek the expression index, never scan.
    assert!(
        details
            .iter()
            .any(|detail| detail
                .starts_with("SEARCH p USING INDEX peer_messages_settled_retention_idx")),
        "the candidate subquery must seek the retention expression index; plan was {details:?}"
    );
    assert!(
        !details.iter().any(|detail| detail.starts_with("SCAN ")),
        "no full scan of peer_messages; plan was {details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|detail| detail.contains("USE TEMP B-TREE FOR ORDER BY")),
        "settled order comes from the index; plan was {details:?}"
    );
    std::fs::remove_dir_all(dir).ok();
}

/// Ask retention runs on every recovery cadence; without an index on
/// resolution_at its candidate subquery scanned every retained ask and sorted
/// the survivors to find nothing. Asks to the person are kept
/// forever, so the index leaves them out: otherwise every pass would step over
/// all of them before reaching a deletable ask. The plan is pinned on a
/// migrated statistics-free store, bound as production binds.
#[test]
fn ask_retention_seeks_the_resolution_index_without_a_temp_sort() {
    let (dir, db) = migrated_db("ask-retention");
    let sql = prefrontal_core_store::PRUNE_RESOLVED_ASKS_SQL;
    let conn = Connection::open(&db).expect("open sqlite for explain");
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("prepare explain");
    let details = stmt
        .query_map(rusqlite::params![1_000_i64, 128_i64], |row| {
            row.get::<_, String>(3)
        })
        .expect("query explain")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("collect explain");
    assert!(
        details.iter().any(|detail| detail.starts_with(
            "SEARCH ask_requests USING INDEX ask_requests_nonuser_resolution_retention_idx ("
        ) && detail.contains("resolution_at<?")),
        "the candidate query must seek the index that leaves out asks to the person; plan was {details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|detail| detail.starts_with("SCAN ask_requests")),
        "no full scan of ask_requests; plan was {details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|detail| detail.contains("USE TEMP B-TREE FOR ORDER BY")),
        "resolution order comes from the index; plan was {details:?}"
    );
    std::fs::remove_dir_all(dir).ok();
}

/// Observe-run retention is the same shape as ask and peer retention: the
/// candidate subquery must seek the finished-time index.
#[test]
fn observe_run_retention_seeks_the_finished_time_index_without_a_temp_sort() {
    let (dir, db) = migrated_db("observe-retention");
    let sql = prefrontal_core_store::PRUNE_OBSERVE_RUNS_SQL;
    let conn = Connection::open(&db).expect("open sqlite for explain");
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("prepare explain");
    let details = stmt
        .query_map(rusqlite::params![1_000_i64, 128_i64], |row| {
            row.get::<_, String>(3)
        })
        .expect("query explain")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("collect explain");
    assert!(
        details
            .iter()
            .any(|detail| detail.contains("observe_runs_retention_idx")),
        "the candidate subquery must seek the retention index; plan was {details:?}"
    );
    assert!(
        !details.iter().any(|detail| {
            detail.starts_with("SCAN observe_runs")
                || detail.contains("USE TEMP B-TREE FOR ORDER BY")
        }),
        "no scan and no temp sort; plan was {details:?}"
    );
    std::fs::remove_dir_all(dir).ok();
}

/// Allocating the next delivery ordinal must seek the partial order index, not
/// walk the recipient's settled history: the allocator runs inside every
/// delivery transaction, and a recipient's history only grows.
#[test]
fn next_delivery_order_seeks_the_partial_order_index() {
    let (dir, db) = migrated_db("delivery-order");
    let sql =
        prefrontal_core_store::agent_registry::NEXT_DELIVERY_ORDER_SQL.replace("?1", "'agent'");
    assert_plan_mentions(&db, &sql, "uq_agent_delivery_order");
    let _ = std::fs::remove_dir_all(dir);
}

/// Fold discovery for wake delivery runs once per eligible agent per pass; it
/// must seek the agent-led partial index instead of scanning every membership
/// and sorting the answer.
#[test]
fn live_fold_discovery_seeks_the_agent_fold_index() {
    let (dir, db) = migrated_db("live-fold-agent");
    let sql = prefrontal_core_store::wake_delivery::LIVE_FOLD_ROOMS_FOR_AGENT_SQL
        .replace("?1", "'agent'");
    assert_plan_mentions(&db, &sql, "room_members_live_fold_agent_idx");
    assert_plan_does_not_sort_with_temp_btree(&db, &sql);
    let _ = std::fs::remove_dir_all(dir);
}

/// A sidekick answer whose session belongs to no task looks for the running Broca task an
/// owner prompt moved away from that session. The lookup reads progress JSON, so it must
/// start from the (recovery_state, task_state) index and parse only live running rows,
/// never walk the whole task table with its retained history. Pinned on a migrated,
/// statistics-free store, bound as production binds.
#[test]
fn running_broca_task_by_progress_searches_the_recovery_state_index() {
    let (dir, db) = migrated_db("running-broca-progress");
    let sql = prefrontal_core_store::RUNNING_BROCA_TASK_BY_PROGRESS_SQL;
    let conn = Connection::open(&db).expect("open sqlite for explain");
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("prepare explain");
    let details = stmt
        .query_map(
            rusqlite::params![
                "$.brocaContextOverflowRevival.oldSession",
                "ses_overflowed",
                "$.brocaContextOverflowRevival.cause.kind",
                "context_overflow_owner_prompt"
            ],
            |row| row.get::<_, String>(3),
        )
        .expect("query explain")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("collect explain");
    let task_row = details
        .iter()
        .find(|detail| detail.contains("manager_task"))
        .cloned()
        .unwrap_or_else(|| panic!("no plan row for manager_task: {details:?}"));
    assert!(
        task_row
            .starts_with("SEARCH manager_task USING INDEX manager_task_recovery_task_state_idx"),
        "the lookup must search the (recovery_state, task_state) index; plan was {details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|detail| detail.starts_with("SCAN manager_task")),
        "no full scan of manager_task; plan was {details:?}"
    );
    std::fs::remove_dir_all(dir).ok();
}
