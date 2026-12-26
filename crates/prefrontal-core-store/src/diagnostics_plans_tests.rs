//! The self-diagnosis checks must stay index-backed.
//!
//! The op runs every fifteen minutes against a store measured in gigabytes, so a
//! check that regresses to a table scan costs proportionally more every month it
//! runs. These tests explain the exact statement production executes (the constants
//! in `diagnostics.rs`) and fail on a scan of a large table. Each check is its own
//! test, so a regression names itself in the test list without reading a log.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

fn plan_rows_bound(sql: &str, params: impl rusqlite::Params) -> Vec<String> {
    let dir = ScratchDir::new("diagnostics-plans");
    let descriptor = dev_descriptor("plans", dir.join("store.db").to_string_lossy());
    let store = open_migrated_for_tests(&descriptor)
        .expect("open a migrated store")
        .with_test_scratch(dir);
    store
        .with_conn(|conn| {
            conn.execute_batch(concat!(
                include_str!("startup_indexes/839_campaign_settled_work_cover_index.sql"),
                include_str!("startup_indexes/927_settled_work_time_index.sql"),
            ))
        })
        .unwrap();
    store
        .with_read(|conn| {
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
            let rows = statement
                .query_map(params, |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .unwrap()
}

/// Plans for `sql` with each parameter's literal substituted, since EXPLAIN QUERY
/// PLAN does not execute and a literal gives the same plan.
fn plan_rows(sql: &str, params: &[(&str, &str)]) -> Vec<String> {
    let rendered = params
        .iter()
        .fold(sql.to_string(), |text, (from, to)| text.replace(from, to));
    plan_rows_bound(&rendered, [])
}

/// Assert `sql` is served by an index rather than a scan, and that it does not need
/// a temporary sort: the index order has to be the order the read asks for.
#[track_caller]
fn assert_indexed(sql: &str, params: &[(&str, &str)]) {
    let text = plan_rows(sql, params).join(" | ");
    // SQLite spells a full walk of an index "SCAN <table> USING INDEX <name>", which
    // is still bounded by that index, and "SCAN CONSTANT ROW" for a query with no
    // table at all. A scan of a table with no index behind it is the regression.
    for table in [
        "manager_task",
        "llm_attempt",
        "effect_intent",
        "inbox_item",
        "inbox_claim_block",
        "ask_requests",
    ] {
        let scanned_plainly = text
            .split(" | ")
            .any(|step| step.starts_with(&format!("SCAN {table}")) && !step.contains("INDEX"));
        assert!(
            !scanned_plainly,
            "{table} was scanned without an index: {text}"
        );
    }
    assert!(
        !text.contains("USE TEMP B-TREE"),
        "sorts instead of reading its index's order: {text}"
    );
}

#[test]
fn seat_failures_reads_an_index() {
    assert_indexed(FAILED_SEATS_SQL, &[("?1", "1")]);
}

#[test]
fn stuck_effect_intents_reads_an_index() {
    assert_indexed(STUCK_EFFECTS_SQL, &[("?1", "1"), ("?2", "2")]);
}

#[test]
fn stranded_inbox_items_reads_an_index() {
    assert_indexed(STRANDED_INBOX_SQL, &[("?1", "1"), ("?2", "2")]);
}

#[test]
fn idle_masons_reads_an_index() {
    assert_indexed(RUNNING_MASONS_SQL, &[]);
}

#[test]
fn contract_stalls_seeks_a_bounded_range() {
    let plan = plan_rows_bound(
        CONTRACT_STALL_ASK_SQL,
        ["contract-stall-bg_worker-r", "contract-stall-bg_worker-s"],
    );
    let access = plan
        .iter()
        .find(|row| row.contains("ask_requests"))
        .unwrap();
    assert!(
        access.starts_with("SEARCH ask_requests") && access.contains("(request_id>? AND request_id<?)"),
        "each Mason should seek directly to its request IDs, not walk the open-asks index: {access}"
    );
}

#[test]
fn worker_infra_failures_by_state_reads_an_index() {
    assert_indexed(TERMINAL_TASKS_BY_STATE_SQL, &[("?1", "1")]);
}

#[test]
fn worker_infra_failures_by_reason_reads_an_index() {
    assert_indexed(TERMINAL_TASKS_BY_REASON_SQL, &[("?1", "1")]);
}

#[test]
fn queued_launches_reads_an_index() {
    assert_indexed(QUEUED_LAUNCHES_SQL, &[("?1", "1")]);
}

#[test]
fn settled_work_reads_the_time_window_index_without_sorting() {
    let params = &[
        ("?1", "1000"),
        ("?2", "1500"),
        ("?3", "201"),
        ("?4", "'wi_cursor'"),
    ];
    assert_indexed(SETTLED_WORK_SQL, params);
    let text = plan_rows(SETTLED_WORK_SQL, params).join(" | ");
    println!("settled work continuation plan: {text}");
    assert!(
        text.contains("SEARCH s USING INDEX work_settlement_saga_integrated_time_idx")
            && text.contains("created_at>?")
            && (text.contains("created_at<?") || text.contains("(created_at,item_id)<(?,?)")),
        "settlement window must be an indexed time range: {text}"
    );
    assert!(
        text.contains("work_settlement_saga_item_idx"),
        "latest settlement lookup must use the item index: {text}"
    );
}

#[test]
fn settled_work_common_branch_excludes_corrections_with_an_item_lookup() {
    let text = plan_rows(
        SETTLED_WORK_SQL,
        &[
            ("?1", "1000"),
            ("?2", "1500"),
            ("?3", "201"),
            ("?4", "'wi_cursor'"),
        ],
    )
    .join(" | ");
    assert!(
        text.contains("SEARCH work_stamp_correction USING COVERING INDEX work_stamp_correction_")
            && text.contains("(item_id=?)"),
        "excluding corrections must be an indexed item lookup: {text}"
    );
}

#[test]
fn settled_work_corrected_branch_reads_its_time_window_index_without_sorting() {
    let params = &[
        ("?1", "1000"),
        ("?2", "1500"),
        ("?3", "201"),
        ("?4", "'wi_cursor'"),
    ];
    assert_indexed(CORRECTED_SETTLED_WORK_SQL, params);
    let text = plan_rows(CORRECTED_SETTLED_WORK_SQL, params).join(" | ");
    let window = text
        .find("SEARCH s USING INDEX work_settlement_saga_settled_time_idx (created_at>?")
        .unwrap_or_else(|| panic!("the settlement window must drive this branch: {text}"));
    let correction = text
        .find("work_stamp_correction_latest_idx (item_id=?)")
        .unwrap_or_else(|| panic!("the newest correction must be an item lookup: {text}"));
    let item = text.find("SEARCH wi USING INDEX").unwrap();
    assert!(
        window < correction && correction < item,
        "check for a correction before opening the work item: {text}"
    );
    assert!(!text.contains("SCAN "), "no table may be walked: {text}");
}

/// Most recorded settlements and corrections aren't on the page that is read: they lie
/// outside the window, on either side, or in the window behind a page that is full.
#[test]
fn a_page_of_settled_work_costs_what_its_own_rows_cost() {
    let dir = ScratchDir::new("diagnostics-correction-steps");
    let store = open_migrated_for_tests(&dev_descriptor(
        "correction-steps",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store.prepare_deferred_migration_indexes().unwrap();
    let seed = |first: i64, last: i64, settled_at: i64, corrected: bool| {
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                for i in first..=last {
                    let id = format!("wi_{i:04}");
                    tx.execute(
                        "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                         VALUES (?1,'task',?1,'done',?2,?2)",
                        params![id, settled_at],
                    )?;
                    tx.execute(
                        "INSERT INTO work_settlement_saga(operation_id,idempotency_key,item_id,
                            expected_state_version,state_version,phase,outcome,resolved_merged_ref,
                            provenance_ref,affected_items_json,created_at,updated_at,
                            execution_worktree_json,integrated)
                         VALUES (?1,?1,?1,1,1,'store_completed','settled','before','delivery','[]',
                            ?2,?2,'{\"repoRoot\":\"/repository\"}',?3)",
                        params![id, settled_at, i % 2],
                    )?;
                    if corrected {
                        tx.execute(
                            "INSERT INTO work_stamp_correction(item_id,old_ref,new_ref,reason,restamped_at)
                             VALUES (?1,'before','after','merged',900)",
                            [&id],
                        )?;
                    }
                }
                tx.commit()
            })
            .unwrap();
    };
    // The newest page of four, and the steps that both of its reads took.
    let page = || {
        let steps = Arc::new(AtomicUsize::new(0));
        let rows = store
            .with_conn_mut(|conn| {
                let counted = Arc::clone(&steps);
                conn.progress_handler(
                    1,
                    Some(move || {
                        counted.fetch_add(1, Ordering::Relaxed);
                        false
                    }),
                )?;
                let rows = settled_work_page(conn, 100, 300, 4, None);
                conn.progress_handler(0, None::<fn() -> bool>)?;
                rows
            })
            .unwrap();
        let ids: Vec<_> = rows.into_iter().map(|row| row.work_item_id).collect();
        (ids, steps.load(Ordering::Relaxed))
    };

    seed(1, 2, 200, true);
    let (ids, alone) = page();
    assert_eq!(ids, ["wi_0002", "wi_0001"]);
    seed(3, 202, 50, true);
    seed(203, 402, 400, true);
    let (ids, with_history) = page();
    assert_eq!(ids, ["wi_0002", "wi_0001"]);
    assert!(
        with_history <= alone + 100,
        "400 corrections outside the window grew the page from {alone} to {with_history} steps"
    );

    // Four integrated settlements without a correction fill the page. The odd numbers
    // are the integrated ones.
    seed(403, 410, 250, false);
    let full = ["wi_0409", "wi_0407", "wi_0405", "wi_0403"];
    let (ids, alone) = page();
    assert_eq!(ids, full);
    seed(411, 810, 150, false);
    let (ids, with_older) = page();
    assert_eq!(ids, full);
    assert!(
        with_older <= alone + 100,
        "400 older settlements behind a full page grew it from {alone} to {with_older} steps"
    );

    // A correction as old as the last row of a full page is still compared with it.
    seed(811, 811, 250, true);
    let (ids, _) = page();
    assert_eq!(ids, ["wi_0811", "wi_0409", "wi_0407", "wi_0405"]);
}

#[test]
fn settled_work_corrected_branch_does_not_read_old_work_item_pages() {
    use prefrontal_core::write_ledger::with_store_label;

    let ledger = crate::write_ledger::IsolatedRegistry::install();
    let dir = ScratchDir::new("diagnostics-correction-pages");
    let store = open_migrated_for_tests(&dev_descriptor(
        "correction-pages",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    let seed = |first, last, settled_at| {
        store.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for i in first..=last {
                let id = format!("wi_{i:04}");
                tx.execute(
                    "INSERT INTO work_items(id,type,title,description,status,created_at,updated_at)
                      VALUES (?1,'task',?1,printf('%03500d',0),'done',?2,?2)",
                    rusqlite::params![id, settled_at],
                )?;
                tx.execute(
                    "INSERT INTO work_settlement_saga(operation_id,idempotency_key,item_id,
                        expected_state_version,state_version,phase,outcome,resolved_merged_ref,
                        provenance_ref,affected_items_json,created_at,updated_at,execution_worktree_json,integrated)
                      VALUES (?1,?1,?1,1,1,'store_completed','settled','before','delivery','[]',?2,?2,
                        '{\"repoRoot\":\"/repository\"}',0)",
                    rusqlite::params![id, settled_at],
                )?;
                tx.execute(
                    "INSERT INTO work_stamp_correction(item_id,old_ref,new_ref,reason,restamped_at)
                      VALUES (?1,'before','after','merged',300)",
                    [&id],
                )?;
            }
            tx.commit()
        }).unwrap();
    };
    let read = |label| {
        let rows =
            with_store_label(label, || store.diagnostics_settled_work(100, 300, 10, None)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].work_item_id, "wi_0000");
        assert_eq!(rows[0].merged_ref, "after");
        let domain = format!("store:{label}");
        ledger
            .registry
            .pending()
            .into_iter()
            .find(|row| row.domain == domain)
            .unwrap()
            .read_bytes
            / 4096
    };
    seed(0, 0, 100);
    let before = read("correction-pages:recent");
    seed(1, 1000, 99);
    let after = read("correction-pages:with-history");
    assert!(
        after <= before + 128,
        "1,000 out-of-window corrections grew the read from {before} to {after} page misses"
    );
}

/// The pinned indexes are named in the queries, not chosen by the planner, so each
/// one exists. A migration that renames or drops one fails here instead of silently
/// scanning on the next run.
#[test]
fn the_named_indexes_exist() {
    let dir = ScratchDir::new("diagnostics-indexes");
    let descriptor = dev_descriptor("indexes", dir.join("store.db").to_string_lossy());
    let store = open_migrated_for_tests(&descriptor)
        .expect("open a migrated store")
        .with_test_scratch(dir);
    let present: Vec<String> = store
        .with_read(|conn| {
            let mut statement =
                conn.prepare("SELECT name FROM sqlite_master WHERE type = 'index'")?;
            let names = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(names)
        })
        .unwrap();
    let missing: Vec<&str> = [
        "manager_task_queued_launch_idx",
        "manager_task_running_started_idx",
        "manager_task_terminal_state_idx",
        "manager_task_terminal_reason_idx",
        "ask_requests_contract_stall_idx",
        "inbox_item_undelivered_created_idx",
        "work_settlement_saga_integrated_time_idx",
    ]
    .into_iter()
    .filter(|index| !present.iter().any(|name| name == index))
    .collect();
    assert!(
        missing.is_empty(),
        "the self-diagnosis read names indexes the schema does not have: {missing:?}"
    );
}
