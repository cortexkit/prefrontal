use super::*;
use crate::inbox::{
    worker_completion_source, ActivityObservation, AttemptPhase, BytesCommit, BytesReply,
    ClaimReply, ClaimTrigger, ClaimedInbox, CoreNoticeOutcome, DndLayerKey, InboxClaim, InboxItem,
    ReceiptOutcome, ReleaseClaim, ReleaseClaimReply, ReleaseState, RenderedMember,
    WorkerCompletionNotice, WORKER_COMPLETION,
};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::task_record::FinalizationIntentSpec;

const FINISHED: i64 = OBSERVED + 60_000;
const FORMER_OWNER: &str = "agent_0000000000000002";

fn post_about(store: &AlfonsoCoreStore, head: &str, kind: &str, task: &str) -> String {
    insert(
        store,
        head,
        FAMILY,
        &format!("{kind}:{task}:legacy"),
        json!({"owned_execution":{"kind":kind,"execution_id":task},"moving_again":false}),
        OBSERVED,
    )
}

fn insert(
    store: &AlfonsoCoreStore,
    head: &str,
    family: &'static str,
    key: &str,
    source: Value,
    at: i64,
) -> String {
    let CoreNoticeOutcome::Inserted { item_id, .. } = store
        .inbox_insert_core_notice(
            &InboxTarget::Head(head.into()),
            &notice(family, key, source),
            at,
        )
        .unwrap()
    else {
        panic!("failed to post {key}");
    };
    item_id
}

fn notice(family: &'static str, key: &str, source: Value) -> CoreNotice {
    CoreNotice {
        family,
        idempotency_key: key.into(),
        text: key.into(),
        source,
        read_more: String::new(),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    }
}

fn finish(store: &AlfonsoCoreStore) -> String {
    let task = store.get_task(TASK).unwrap().unwrap();
    let completion = WorkerCompletionNotice {
        parent_session_id: "head".into(),
        notice: notice(
            WORKER_COMPLETION,
            "worker output",
            worker_completion_source(TASK, STARTED),
        ),
    };
    let (cas, outcome) = store
        .terminalize_with_completion(
            TASK,
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                status_snapshot: Some("completed".into()),
                completed_at: Some(FINISHED),
                ..TaskStateUpdate::default()
            },
            task.row_version,
            &[],
            Some(&completion),
            false,
            false,
            FINISHED,
        )
        .unwrap();
    assert!(matches!(cas, TaskCasOutcome::Applied { .. }));
    let Some(CoreNoticeOutcome::Inserted { item_id, .. }) = outcome else {
        panic!("completion not posted: {outcome:?}");
    };
    item_id
}

fn observe_idle() -> ActivityObservation {
    ActivityObservation {
        boot_id: "boot".into(),
        sequence: 1,
        idle: true,
        capabilities: json!({}),
    }
}

fn claim(store: &AlfonsoCoreStore, head: &str, ids: &[&str], at: i64) -> ClaimReply {
    store
        .inbox_claim(&InboxClaim {
            target: InboxTarget::Head(head.into()),
            candidate_ids: ids.iter().map(|id| (*id).into()).collect(),
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: i64::from(head == FORMER_OWNER),
            observation: observe_idle(),
            ride_only_ids: vec![],
            now_ms: at,
        })
        .unwrap()
}

fn item(store: &AlfonsoCoreStore, id: &str) -> InboxItem {
    store.inbox_get(id).unwrap().unwrap()
}

fn ids(claimed: &ClaimedInbox) -> Vec<&str> {
    claimed
        .items
        .iter()
        .map(|item| item.item_id.as_str())
        .collect()
}

#[test]
fn terminal_transaction_retires_queued_stall_and_recovery_but_delivers_completion() {
    let (_dir, store) = fixture();
    specimen(&store);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    heard(&store);
    let resumed = OBSERVED + 1;
    finish_pending_waits(&store, resumed);
    store
        .record_owned_run_start(TASK, "resumed", resumed)
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(resumed).unwrap(), 1);
    let recovery = notices(&store).pop().unwrap();
    assert_eq!(recovery.source["moving_again"], true);

    let other = format!("{TASK}-suffix");
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO manager_task(background_task_id,task_state,status_snapshot,started_at,time_created,time_updated)
            VALUES(?1,'running','running',?2,?3,?3)", params![other, STARTED, CREATED])?;
        Ok(())
    }).unwrap();
    let old = post_about(&store, OWNER, "task", TASK);
    let live_stall = post_about(&store, OWNER, "task", &other);
    let sidekick = post_about(&store, OWNER, "sidekick", TASK);
    let consult = post_about(&store, OWNER, "consult", TASK);
    let completion = finish(&store);
    assert_eq!(
        item(&store, &old).retired_reason.as_deref(),
        Some("obsolete")
    );
    assert_eq!(item(&store, &recovery.item_id).state, ItemState::Retired);
    for id in [&live_stall, &sidekick, &consult] {
        assert_eq!(item(&store, id).state, ItemState::Pending);
    }
    let ClaimReply::Claimed(claimed) = claim(
        &store,
        OWNER,
        &[&old, &recovery.item_id, &completion],
        FINISHED + 1,
    ) else {
        panic!("completion was not claimable");
    };
    assert_eq!(ids(&claimed), [&completion]);
    let ClaimReply::Claimed(untouched) = claim(
        &store,
        OWNER,
        &[&live_stall, &sidekick, &consult],
        FINISHED + 1,
    ) else {
        panic!("the other notices were not claimable");
    };
    assert_eq!(ids(&untouched), [&live_stall, &sidekick, &consult]);
}

#[test]
fn scan_discovered_before_terminalization_does_not_report_completion_as_movement() {
    let (_dir, store) = fixture();
    specimen(&store);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    finish_pending_waits(&store, FINISHED - 2);
    store
        .record_owned_run_start(TASK, "resumed", FINISHED - 2)
        .unwrap();
    let scan = store
        .prepare_owned_execution_stall_scan(FINISHED - 1)
        .unwrap();

    finish(&store);
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(scan, FINISHED + 1)
            .unwrap(),
        0
    );
    assert_eq!(notices(&store).len(), 1);
}

fn former_head(store: &AlfonsoCoreStore) {
    store
        .register_inbox_test_head(FORMER_OWNER, "opencode", "old-head")
        .unwrap();
}

fn assign_owner(store: &AlfonsoCoreStore, head: &str) {
    store
        .with_board_write_for_test(|c| {
            assert_eq!(
                c.execute(
                    "UPDATE work_owner SET agent_id=?2 WHERE kind='task' AND id=?1",
                    params![TASK, head]
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

fn rearm(store: &AlfonsoCoreStore, now: i64) {
    let task = store.get_task(TASK).unwrap().unwrap();
    let intent = FinalizationIntentSpec {
        effect_id: "follow-up".into(),
        effect_type: "prompt_session".into(),
        target_session: Some(TASK.into()),
        owner_provider: "test".into(),
        intent_epoch: 1,
        transport: None,
        payload_json: "{}".into(),
        next_reconcile_at: now,
        reconcile_deadline: None,
    };
    assert!(matches!(
        store
            .claim_follow_up(TASK, task.row_version, &intent, now)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    assert_eq!(store.get_task(TASK).unwrap().unwrap().started_at, Some(now));
}

#[test]
fn a_scan_cannot_apply_a_finished_runs_probe_to_the_same_task_after_rearm() {
    let (_dir, store) = fixture();
    specimen(&store);
    let mut scan = store.prepare_owned_execution_stall_scan(OBSERVED).unwrap();
    assert!(scan.task_ids.iter().any(|id| id == TASK));
    scan.watch_held_tool(
        TASK,
        HeldToolWait {
            call_key: "old-call".into(),
            tool: "sidekick".into(),
            started_at_ms: TOOL,
            deadline_ms: OBSERVED,
        },
    );
    finish(&store);
    let rearmed_at = FINISHED + 1;
    rearm(&store, rearmed_at);
    finish_pending_waits(&store, rearmed_at);
    store
        .record_owned_run_start(TASK, "successor", rearmed_at)
        .unwrap();

    assert_eq!(
        store
            .finish_owned_execution_stall_scan(scan, rearmed_at + 1)
            .unwrap(),
        0
    );
    assert!(store
        .owned_task_stall(TASK, rearmed_at + 1)
        .unwrap()
        .is_none());
    assert!(notices(&store).is_empty());
}

#[test]
fn legacy_notice_to_former_owner_stays_obsolete_after_real_follow_up() {
    let (_dir, store) = fixture();
    specimen(&store);
    former_head(&store);
    assign_owner(&store, FORMER_OWNER);
    let old = post_about(&store, FORMER_OWNER, "task", TASK);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    let stamped = notices(&store).pop().unwrap();
    assert_eq!(stamped.target, InboxTarget::Head(FORMER_OWNER.into()));
    assert_eq!(stamped.source["task_run"], STARTED);
    assign_owner(&store, OWNER);
    finish(&store);
    // The terminal write only visits pending items for the current owner.
    assert_eq!(item(&store, &old).state, ItemState::Pending);
    rearm(&store, FINISHED + 1);
    assert_eq!(
        claim(
            &store,
            FORMER_OWNER,
            &[&old, &stamped.item_id],
            FINISHED + 2
        ),
        ClaimReply::NothingClaimable
    );
    assert_eq!(
        item(&store, &old).retired_reason.as_deref(),
        Some("obsolete")
    );
    assert_eq!(
        item(&store, &stamped.item_id).retired_reason.as_deref(),
        Some("obsolete")
    );

    finish_pending_waits(&store, FINISHED + 2);
    store
        .record_owned_run_start(TASK, "follow-up-run", FINISHED + 2)
        .unwrap();
    let stalled = FINISHED + 2 + QUIET_MS;
    assert_eq!(store.scan_owned_execution_stalls(stalled).unwrap(), 1);
    let fresh = notices(&store).pop().unwrap();
    assert_eq!(fresh.source["moving_again"], false);
    let ClaimReply::Claimed(claimed) = claim(&store, OWNER, &[&fresh.item_id], stalled + 1) else {
        panic!("the successor run's warning must still be claimable");
    };
    assert_eq!(ids(&claimed), [&fresh.item_id]);
}

fn self_hold_release(store: &AlfonsoCoreStore, old: &str) -> (String, String) {
    let layer = DndLayerKey::AgentSelf(FORMER_OWNER.into());
    store
        .inbox_dnd_set(&layer, OBSERVED + 120_000, OBSERVED)
        .unwrap()
        .unwrap();
    let survivor = insert(
        store,
        FORMER_OWNER,
        "flow_owner_notice",
        "held wake",
        json!({}),
        OBSERVED + 1,
    );
    store.inbox_dnd_clear(&layer, OBSERVED + 2).unwrap();
    let release = store.inbox_open_releases().unwrap().pop().unwrap();
    assert_eq!(release.members, [survivor.clone()]);
    // The former owner's own hold lets the stall alert through. Add the alert
    // to the saved release to verify that an old record is checked again.
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO inbox_release_member(release_id,item_id) VALUES(?1,?2)",
                params![release.release_id, old],
            )
        })
        .unwrap();
    (release.release_id, survivor)
}

fn claim_release(store: &AlfonsoCoreStore, release_id: &str, at: i64) -> ClaimedInbox {
    let reply = store
        .inbox_release_claim(&ReleaseClaim {
            release_id: release_id.into(),
            expected_residence_epoch: 1,
            observation: observe_idle(),
            now_ms: at,
        })
        .unwrap();
    let ReleaseClaimReply::Claimed(claimed) = reply else {
        panic!("release not claimable: {reply:?}")
    };
    claimed
}

fn freeze(store: &AlfonsoCoreStore, claimed: &ClaimedInbox, now_ms: i64) -> BytesReply {
    store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: claimed.attempt.attempt_id.clone(),
            members: claimed
                .items
                .iter()
                .map(|item| RenderedMember {
                    item_id: item.item_id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes: b"frozen".to_vec(),
            bytes_hash: "frozen".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms,
        })
        .unwrap()
}

#[test]
fn self_hold_release_filters_stale_legacy_member() {
    let (_dir, store) = fixture();
    specimen(&store);
    former_head(&store);
    let old = post_about(&store, FORMER_OWNER, "task", TASK);
    let (release, survivor) = self_hold_release(&store, &old);
    finish(&store);
    let claimed = claim_release(&store, &release, FINISHED + 1);
    assert_eq!(ids(&claimed), [&survivor]);
    assert_eq!(
        item(&store, &old).retired_reason.as_deref(),
        Some("obsolete")
    );
}

#[test]
fn terminalization_after_claim_changes_render_membership() {
    let (_dir, store) = fixture();
    specimen(&store);
    let old = post_about(&store, OWNER, "task", TASK);
    let survivor = insert(
        &store,
        OWNER,
        "flow_owner_notice",
        "another wake",
        json!({}),
        OBSERVED,
    );
    let ClaimReply::Claimed(claimed) = claim(&store, OWNER, &[&old, &survivor], OBSERVED + 1)
    else {
        panic!("mixed claim unavailable");
    };
    assert_eq!(ids(&claimed), [&old, &survivor]);
    finish(&store);
    assert_eq!(
        freeze(&store, &claimed, FINISHED + 1),
        BytesReply::MembershipChanged(vec![survivor])
    );
}

#[test]
fn stale_frozen_release_requeues_other_members_under_the_same_release() {
    let (_dir, store) = fixture();
    specimen(&store);
    former_head(&store);
    let old = post_about(&store, FORMER_OWNER, "task", TASK);
    let (release, survivor) = self_hold_release(&store, &old);
    let claimed = claim_release(&store, &release, OBSERVED + 3);
    assert_eq!(ids(&claimed), [&old, &survivor]);
    assert_eq!(freeze(&store, &claimed, OBSERVED + 4), BytesReply::Ready);
    finish(&store);
    assert!(!store
        .inbox_mark_sending(&claimed.attempt.attempt_id, FINISHED + 1)
        .unwrap());
    let record = store.inbox_release(&release).unwrap().unwrap();
    assert_eq!(record.state, ReleaseState::Open);
    assert_eq!(record.members, [old.clone(), survivor.clone()]);
    assert_eq!(item(&store, &old).state, ItemState::Retired);
    assert_eq!(item(&store, &survivor).state, ItemState::Pending);
    let next = claim_release(&store, &release, FINISHED + 2);
    assert_eq!(ids(&next), [&survivor]);
}

#[test]
fn terminalization_preserves_landed_and_wire_authorized_history() {
    let (_dir, store) = fixture();
    specimen(&store);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    let landed = notices(&store).pop().unwrap().item_id;
    let sending = post_about(&store, OWNER, "task", TASK);
    let ClaimReply::Claimed(claimed) = claim(&store, OWNER, &[&landed], OBSERVED + 1) else {
        panic!("live warning unavailable");
    };
    assert_eq!(freeze(&store, &claimed, OBSERVED + 2), BytesReply::Ready);
    assert!(store
        .inbox_mark_sending(&claimed.attempt.attempt_id, OBSERVED + 3)
        .unwrap());
    store
        .inbox_receipt(
            &claimed.attempt.attempt_id,
            &ReceiptOutcome::Landed,
            OBSERVED + 4,
        )
        .unwrap();
    assert_eq!(item(&store, &landed).state, ItemState::Landed);
    let ClaimReply::Claimed(claimed) = claim(&store, OWNER, &[&sending], OBSERVED + 5) else {
        panic!("second live warning unavailable");
    };
    assert_eq!(freeze(&store, &claimed, OBSERVED + 6), BytesReply::Ready);
    assert!(store
        .inbox_mark_sending(&claimed.attempt.attempt_id, OBSERVED + 7)
        .unwrap());
    finish(&store);
    assert_eq!(item(&store, &landed).state, ItemState::Landed);
    assert_eq!(item(&store, &sending).state, ItemState::InFlight);
    assert_eq!(
        store
            .inbox_attempt(&claimed.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Sending
    );
    store
        .inbox_receipt(
            &claimed.attempt.attempt_id,
            &ReceiptOutcome::Landed,
            FINISHED + 1,
        )
        .unwrap();
    assert_eq!(item(&store, &sending).state, ItemState::Landed);
}

#[test]
fn task_stall_facts_and_owner_lookups_seek_by_task() {
    let (_dir, store) = fixture();
    store
        .with_read(|c| {
            for (sql, expected) in [(TASK_NOTICE_FACTS_SQL, 2), (TASK_NOTICE_OWNER_SQL, 2)] {
                let plan = c
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map([TASK], |r| r.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                eprintln!("task lookup: {plan:?}");
                assert_eq!(
                    plan.iter().filter(|row| row.contains("SEARCH")).count(),
                    expected,
                    "{plan:?}"
                );
                assert!(
                    !plan
                        .iter()
                        .any(|row| row.contains("SCAN") && !row.contains("CONSTANT ROW")),
                    "{plan:?}"
                );
            }
            Ok(())
        })
        .unwrap();
}
