use super::*;
use crate::StorageDescriptor;
use rusqlite::{
    hooks::{AuthAction, AuthContext, Authorization},
    Connection,
};
use std::cell::Cell;

thread_local! {
    static SWEEP_PROBE: Cell<Option<Sweep>> = const { Cell::new(None) };
}

/// What the sweep of one open did.
#[derive(Clone, Copy, Default)]
struct Sweep {
    /// Reads of graph columns, counted while its statements were prepared.
    prepared_reads: usize,
    /// The statements it ran.
    statements: usize,
    changes: u64,
}

pub(in super::super) fn observe<T>(
    conn: &mut Connection,
    sweep: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    if SWEEP_PROBE.get().is_none() {
        return sweep(conn);
    }
    // The authorizer sees column reads at prepare time, not each time a
    // prepared statement runs. It counts only the graph queries in the sweep.
    conn.authorizer(Some(|ctx: AuthContext<'_>| {
        if matches!(
            ctx.action,
            AuthAction::Read {
                table_name: "work_items" | "work_dispatch_intent",
                ..
            }
        ) {
            let mut probe = SWEEP_PROBE.get().unwrap();
            probe.prepared_reads += 1;
            SWEEP_PROBE.set(Some(probe));
        }
        Authorization::Allow
    }))?;
    let changes_before = conn.total_changes();
    let (result, statements) = crate::statement_count::counted(conn, || sweep(conn));
    conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
    SWEEP_PROBE.set(Some(Sweep {
        statements,
        changes: conn.total_changes() - changes_before,
        ..SWEEP_PROBE.get().unwrap()
    }));
    result
}

fn reopen_with_probe(desc: &StorageDescriptor) -> (AlfonsoCoreStore, Sweep) {
    SWEEP_PROBE.set(Some(Sweep::default()));
    let result = AlfonsoCoreStore::open(desc);
    let sweep = SWEEP_PROBE.take().unwrap();
    (result.unwrap(), sweep)
}

/// Mark a campaign and its whole graph as done.
fn finish_campaign(store: &AlfonsoCoreStore, campaign_id: &str) {
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE work_items SET status='done' WHERE campaign_id=?1",
                [campaign_id],
            )?;
            conn.execute(
                "UPDATE consult SET phase='done' WHERE consult_id=?1",
                [campaign_id],
            )?;
            conn.execute(
                "UPDATE campaign SET phase='done' WHERE campaign_id=?1",
                [campaign_id],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn ending_a_campaign_cancels_rearmed_slices_that_never_dispatched_again() {
    let scratch = crate::ScratchDir::new("terminal-spec-rearm");
    let desc = dev_descriptor(
        "terminal-spec-rearm",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    let campaign_id = "ct_end_after_rearm";
    prepare_spec_dispatch(&store, campaign_id);
    let graph = mint_spec_graph(&store, campaign_id);
    let first = format!("wi:{campaign_id}:4:s1");
    let second = format!("wi:{campaign_id}:4:s2");
    let cancelled = store.cancel_campaign_item(&first).unwrap();
    assert!(cancelled.contains(&second), "{cancelled:?}");
    let restored = store
        .rearm_slice(&RearmSliceInput {
            item_id: first.clone(),
            idempotency_key: "owner-rearm".into(),
            caller_session_id: Some("parent".into()),
        })
        .unwrap();
    assert!(restored.restored_item_ids.contains(&second), "{restored:?}");
    assert_eq!(
        store
            .cancel_spec(
                campaign_id,
                CampaignPhase::Dispatch,
                4,
                "drive_failure_exhausted after 20 consecutive failed drive passes",
                now_ms(),
            )
            .unwrap(),
        MutationOutcome::Applied
    );
    let unsettled = [&first, &second]
        .into_iter()
        .filter(|id| store.get_item(id).unwrap().unwrap().status != WorkItemStatus::Cancelled)
        .collect::<Vec<_>>();
    assert!(
        unsettled.is_empty(),
        "re-armed slices left unsettled under a failed campaign: {unsettled:?}"
    );
    assert_eq!(
        store.get_item(&graph.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
}

#[test]
fn terminal_spec_sweep_preserves_a_rearmed_partial_close_in_dispatch() {
    let scratch = crate::ScratchDir::new("partial-spec-rearm-sweep");
    let desc = dev_descriptor(
        "partial-spec-rearm-sweep",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    let campaign_id = "ct_reopened_partial";
    let graph = closed_partial_spec_fixture(&store, campaign_id);
    let slice = format!("wi:{campaign_id}:4:s2");
    store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "partial-rearm".into(),
            caller_session_id: Some("parent".into()),
        })
        .unwrap();
    assert_eq!(consult_phase(&store, campaign_id), "dispatch");
    drop(store);

    let store = AlfonsoCoreStore::open(&desc).unwrap();
    assert_eq!(consult_phase(&store, campaign_id), "dispatch");
    for (id, status) in [
        (slice, WorkItemStatus::Open),
        (format!("wi:{campaign_id}:4:s2v"), WorkItemStatus::Blocked),
        (graph.epic_id, WorkItemStatus::Open),
    ] {
        assert_eq!(store.get_item(&id).unwrap().unwrap().status, status, "{id}");
    }
}

#[test]
fn terminal_spec_orphan_sweep_settles_stale_claims_but_preserves_live_work() {
    let scratch = crate::ScratchDir::new("terminal-spec-sweep");
    let desc = dev_descriptor(
        "terminal-spec-sweep",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    let stale_campaign = "ct_orphaned_stale_claim";
    prepare_spec_dispatch(&store, stale_campaign);
    let stale_graph = mint_spec_graph(&store, stale_campaign);
    let stale_slice = format!("wi:{stale_campaign}:4:s1");
    let stale_intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: stale_slice.clone(),
            revision: 4,
            launch_payload_json: "{}".to_string(),
        })
        .unwrap();

    let live_campaign = "ct_orphaned_live_claim";
    prepare_spec_dispatch(&store, live_campaign);
    let live_graph = mint_spec_graph(&store, live_campaign);
    let live_slice = format!("wi:{live_campaign}:4:s1");
    let live_intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: live_slice.clone(),
            revision: 4,
            launch_payload_json: "{}".to_string(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: live_intent.bg_task_id.clone(),
                task_state: Some("running".to_string()),
                status_snapshot: "running".to_string(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store
        .link_execution(&live_slice, &live_intent.bg_task_id)
        .unwrap();
    store
        .mark_dispatch_launched(&live_intent.intent_id)
        .unwrap();

    store
        .with_conn(|connection| {
            for campaign_id in [stale_campaign, live_campaign] {
                connection.execute(
                    "UPDATE consult SET phase='failed' WHERE consult_id=?1",
                    params![campaign_id],
                )?;
                connection.execute(
                    "UPDATE campaign SET phase='failed' WHERE campaign_id=?1",
                    params![campaign_id],
                )?;
            }
            Ok(())
        })
        .unwrap();

    drop(store);
    let (store, repair) = reopen_with_probe(&desc);
    assert!(
        repair.prepared_reads > 0,
        "the probe must see statement compilation"
    );
    assert!(
        repair.changes > 0,
        "the first open must repair stranded work"
    );
    assert_eq!(
        store.get_item(&stale_slice).unwrap().unwrap().status,
        WorkItemStatus::Cancelled,
        "an in-progress leaf without an execution link is stale work"
    );
    assert_eq!(
        store
            .get_dispatch_intent(&stale_intent.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Failed
    );
    assert_eq!(
        store
            .get_item(&stale_graph.epic_id)
            .unwrap()
            .unwrap()
            .status,
        WorkItemStatus::Done
    );
    assert_eq!(
        store.get_item(&live_slice).unwrap().unwrap().status,
        WorkItemStatus::InProgress,
        "a linked running mason remains under normal dispatch recovery"
    );
    assert_eq!(
        store
            .get_dispatch_intent(&live_intent.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Launched
    );
    assert_eq!(
        store
            .get_item(&format!("wi:{live_campaign}:4:s2"))
            .unwrap()
            .unwrap()
            .status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(
        store.get_item(&live_graph.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    // The repair prepared additional queries to finish cancelled attempts.
    // Compare steady-state sweeps so only the size of settled history differs.
    drop(store);
    let (store, short_history) = reopen_with_probe(&desc);
    assert_eq!(
        short_history.changes, 0,
        "repair must not repeat on a later open"
    );
    for i in 0..96 {
        let campaign_id = format!("ct_settled_{i}");
        prepare_spec_dispatch(&store, &campaign_id);
        mint_spec_graph(&store, &campaign_id);
        finish_campaign(&store, &campaign_id);
    }
    drop(store);
    let (_store, long_history) = reopen_with_probe(&desc);
    assert_eq!(
        long_history.prepared_reads, short_history.prepared_reads,
        "cascade SQL was prepared again for settled graphs"
    );
    assert_eq!(
        long_history.statements, short_history.statements,
        "the sweep ran statements for settled graphs"
    );
    assert_eq!(
        long_history.changes, 0,
        "the sweep must not write any settled graph rows"
    );
}

/// Each kind of leftover has to bring its campaign into the sweep by itself. Here every
/// other part of the campaign is done.
#[test]
fn a_single_leftover_in_a_finished_campaign_is_repaired_at_the_next_open() {
    let scratch = crate::ScratchDir::new("terminal-spec-leftovers");
    let desc = dev_descriptor(
        "terminal-spec-leftovers",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    let mut epics = Vec::new();
    for campaign_id in ["ct_epic", "ct_slice", "ct_dispatch", "ct_attempt"] {
        prepare_spec_dispatch(&store, campaign_id);
        epics.push(mint_spec_graph(&store, campaign_id).epic_id);
        finish_campaign(&store, campaign_id);
    }
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_unfinished".to_string(),
                task_state: Some("completed".to_string()),
                status_snapshot: "completed".to_string(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE work_items SET status='open' WHERE id IN (?1,'wi:ct_slice:4:s1')",
                [&epics[0]],
            )?;
            conn.execute(
                "UPDATE work_items SET status='cancelled' WHERE id='wi:ct_dispatch:4:s1'",
                [],
            )?;
            conn.execute(
                "INSERT INTO work_dispatch_intent(intent_id,item_id,campaign_id,bg_task_id,
                     launch_payload_json,launch_payload_hash,state,created_at,campaign_revision)
                 VALUES('stale','wi:ct_dispatch:4:s1','ct_dispatch','bg_never_ran','{}','hash','pending',1,4)",
                [],
            )?;
            conn.execute(
                "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                 VALUES('link',?1,'bg_unfinished',1)",
                [&epics[3]],
            )?;
            Ok(())
        })
        .unwrap();
    drop(store);

    let (store, repair) = reopen_with_probe(&desc);
    assert!(repair.changes > 0);
    for epic in &epics {
        assert_eq!(
            store.get_item(epic).unwrap().unwrap().status,
            WorkItemStatus::Done,
            "{epic}"
        );
    }
    assert_eq!(
        store.get_item("wi:ct_slice:4:s1").unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(
        store.get_dispatch_intent("stale").unwrap().unwrap().state,
        DispatchIntentState::Failed
    );
    let finished: bool = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT finalized_at IS NOT NULL FROM manager_task WHERE background_task_id='bg_unfinished'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(finished, "an ended attempt of the epic stays unfinished");
    drop(store);
    let (_store, settled) = reopen_with_probe(&desc);
    assert_eq!(settled.changes, 0);
    assert!(settled.statements < repair.statements);
}
