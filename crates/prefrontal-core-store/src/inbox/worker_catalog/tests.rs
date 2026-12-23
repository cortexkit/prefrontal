use super::*;
use crate::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, ClaimedInbox,
    FollowUpClaim, FollowUpReply, InboxClaim, InboxContext, RenderedMember,
};
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use serde_json::json;

const TASK: &str = "worker";
const NOW: i64 = 10_000;

fn open(state: &str) -> AlfonsoCoreStore {
    let dir = ScratchDir::new("worker-catalog-store");
    let store = open_migrated_for_tests(&dev_descriptor(
        "worker-catalog-store",
        dir.join("core.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,
                    recovery_state,progress_json,row_version,time_created,time_updated)
                 VALUES('worker','session','broca',?1,?1,'live','{\"turns\":3}',4,1,1)",
                [state],
            )
        })
        .unwrap();
    store
        .register_inbox_test_worker_scope(TASK, &"b".repeat(32), "broca", 1)
        .unwrap();
    store
}

fn post(store: &AlfonsoCoreStore, key: &str) -> String {
    store
        .inbox_insert(
            &InboxContext::core("parent_answer_to_worker", Attention::Wake),
            &target(TASK),
            &Notice::new(key, Content::text(key), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn observation() -> ActivityObservation {
    ActivityObservation {
        boot_id: "boot".into(),
        sequence: 1,
        idle: false,
        capabilities: json!({"steer":true}),
    }
}

fn claim(store: &AlfonsoCoreStore, items: &[&str], enabled: bool) -> ClaimReply {
    let request = InboxClaim {
        target: target(TASK),
        candidate_ids: items.iter().map(|id| (*id).to_owned()).collect(),
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: 1,
        observation: observation(),
        ride_only_ids: vec![],
        now_ms: NOW,
    };
    if enabled {
        store.inbox_claim_with_head_catalog(&request, None)
    } else {
        store.inbox_claim(&request)
    }
    .unwrap()
}

fn sending(store: &AlfonsoCoreStore, claimed: &ClaimedInbox) {
    commit_bytes(store, claimed);
    let id = &claimed.attempt.attempt_id;
    assert!(store.inbox_mark_sending(id, NOW).unwrap());
}

fn commit_bytes(store: &AlfonsoCoreStore, claimed: &ClaimedInbox) {
    let id = &claimed.attempt.attempt_id;
    let reply = store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: id.clone(),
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
            bytes: b"body".to_vec(),
            bytes_hash: "hash".into(),
            wire_request: json!({"send_id":claimed.attempt.send_id,"prompt":"body"}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: NOW,
        })
        .unwrap();
    assert_eq!(reply, BytesReply::Ready);
}

fn claimed(reply: ClaimReply) -> ClaimedInbox {
    match reply {
        ClaimReply::Claimed(claimed) => claimed,
        other => panic!("expected a claim, found {other:?}"),
    }
}

fn policy(
    id: &str,
    revision: i64,
    state: WorkerCatalogState,
    send: &str,
) -> WorkerCatalogPolicyRecord {
    WorkerCatalogPolicyRecord {
        hold_id: id.into(),
        revision,
        state,
        blocked_send_id: Some(send.into()),
        blocked_run_id: None,
        stopped_run_id: None,
        snapshot_version: head_catalog::HEAD_CATALOG_SNAPSHOT_VERSION,
        snapshot: Some(json!({"id":id,"revision":revision,"state":state}).to_string()),
    }
}

fn refuse(
    store: &AlfonsoCoreStore,
    claimed: &ClaimedInbox,
    expected: Option<&WorkerCatalogHold>,
    next: &WorkerCatalogPolicyRecord,
) -> WorkerCatalogChange {
    store
        .inbox_worker_catalog_refused(
            &claimed.attempt.attempt_id,
            &WorkerCatalogRefusal {
                send_id: claimed.attempt.send_id.clone(),
                proof: WorkerCatalogProof::Direct {
                    error: json!({"code":"catalog_withdrawn"}),
                },
            },
            expected,
            next,
            false,
            NOW,
        )
        .unwrap()
}

fn next(
    hold: &WorkerCatalogHold,
    state: WorkerCatalogState,
    send: &str,
) -> WorkerCatalogPolicyRecord {
    policy(&hold.policy.hold_id, hold.policy.revision + 1, state, send)
}

fn hold(store: &AlfonsoCoreStore) -> WorkerCatalogHold {
    store.inbox_worker_catalog_hold(TASK).unwrap().unwrap()
}

fn progress(store: &AlfonsoCoreStore) -> (String, i64) {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT progress_json,row_version FROM manager_task WHERE background_task_id='worker'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap()
}

#[test]
fn a_worker_catalog_release_is_bound_by_one_claim_and_stale_checks_change_nothing() {
    let store = open("running");
    let first = post(&store, "first");
    let attempt = claimed(claim(&store, &[&first], true));
    sending(&store, &attempt);
    let send = attempt.attempt.send_id.clone();
    let waiting = policy("hold", 0, WorkerCatalogState::Waiting, &send);
    let version = progress(&store).1;
    assert_eq!(
        refuse(&store, &attempt, None, &waiting),
        WorkerCatalogChange::Applied
    );
    assert_eq!(
        refuse(&store, &attempt, None, &waiting),
        WorkerCatalogChange::Stale,
        "one refusal settles an attempt once"
    );
    assert!(
        progress(&store).1 > version,
        "an older progress copy must lose"
    );
    let second = post(&store, "second");
    let items = [first.as_str(), second.as_str()];
    for enabled in [false, true] {
        assert_eq!(claim(&store, &items, enabled), ClaimReply::NothingClaimable);
    }

    let waited = hold(&store);
    let released = next(&waited, WorkerCatalogState::Released, &send);
    for (expected, change) in [
        (&waited, WorkerCatalogChange::Applied),
        (&waited, WorkerCatalogChange::Stale),
    ] {
        assert_eq!(
            store
                .inbox_worker_catalog_apply_check(expected, &released, NOW)
                .unwrap(),
            change
        );
    }
    assert_eq!(claim(&store, &items, false), ClaimReply::NothingClaimable);
    let successor = claimed(claim(&store, &[&first], true));
    assert_eq!(
        hold(&store).claimed_send_id.as_deref(),
        Some(successor.attempt.send_id.as_str())
    );
    assert_eq!(
        claim(&store, &[&second], true),
        ClaimReply::NothingClaimable,
        "one release permits one attempt"
    );
    assert!(store
        .inbox_abandon(&successor.attempt.attempt_id, NOW)
        .unwrap());
    let free = hold(&store);
    assert_eq!(free.policy, released);
    assert_eq!(free.claimed_attempt_id, None);
}

#[test]
fn a_delivery_claimed_before_the_hold_began_never_uses_its_release() {
    let store = open("running");
    let first = post(&store, "first");
    let second = post(&store, "second");
    let refused = claimed(claim(&store, &[&first], true));
    let earlier = claimed(claim(&store, &[&second], true));
    sending(&store, &refused);
    commit_bytes(&store, &earlier);
    let send = refused.attempt.send_id.clone();
    let waiting = policy("hold", 0, WorkerCatalogState::Waiting, &send);
    assert_eq!(
        refuse(&store, &refused, None, &waiting),
        WorkerCatalogChange::Applied
    );
    let waited = hold(&store);
    let released = next(&waited, WorkerCatalogState::Released, &send);
    assert_eq!(
        store
            .inbox_worker_catalog_apply_check(&waited, &released, NOW)
            .unwrap(),
        WorkerCatalogChange::Applied
    );

    let id = &earlier.attempt.attempt_id;
    assert!(!store.inbox_worker_catalog_can_dispatch(id, NOW).unwrap());
    assert!(
        !store.inbox_mark_sending(id, NOW).unwrap(),
        "the release belongs to the next claim, which can take both items"
    );
    let next = claimed(claim(&store, &[&first, &second], true));
    assert_eq!(next.items.len(), 2);
}

#[test]
fn a_worker_catalog_refusal_that_cannot_store_its_hold_settles_nothing() {
    let store = open("running");
    let item = post(&store, "first");
    let attempt = claimed(claim(&store, &[&item], true));
    sending(&store, &attempt);
    store
        .with_conn(|c| {
            c.execute_batch(
                "CREATE TRIGGER refuse_hold BEFORE UPDATE OF progress_json ON manager_task
                 BEGIN SELECT RAISE(ABORT,'stopped'); END;",
            )
        })
        .unwrap();
    let waiting = policy(
        "hold",
        0,
        WorkerCatalogState::Waiting,
        &attempt.attempt.send_id,
    );
    let refusal = WorkerCatalogRefusal {
        send_id: attempt.attempt.send_id.clone(),
        proof: WorkerCatalogProof::Direct {
            error: json!({"code":"catalog_withdrawn"}),
        },
    };
    let id = &attempt.attempt.attempt_id;
    assert!(store
        .inbox_worker_catalog_refused(id, &refusal, None, &waiting, false, NOW)
        .is_err());
    assert_eq!(
        store.inbox_get(&item).unwrap().unwrap().state,
        ItemState::InFlight,
        "the items never return without the hold that delays them"
    );
    assert_eq!(store.inbox_worker_catalog_attempt_proof(id).unwrap(), None);
}

#[test]
fn an_unreadable_worker_catalog_hold_keeps_the_input() {
    let store = open("running");
    let item = post(&store, "first");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json='{\"workerInboxCatalog\":{\"version\":99}}'",
                [],
            )
        })
        .unwrap();
    for enabled in [false, true] {
        assert_eq!(
            claim(&store, &[&item], enabled),
            ClaimReply::NothingClaimable
        );
    }
}

#[test]
fn a_refused_worker_launch_restores_the_task_before_writing_its_hold() {
    let store = open("completed");
    let item = post(&store, "answer");
    let launch = |enabled: bool| {
        let targets = store.inbox_follow_up_targets().unwrap();
        let request = FollowUpClaim {
            task_id: TASK.into(),
            expected_row_version: targets[0].row_version,
            expected_residence_epoch: targets[0].residence.as_ref().map(|r| r.epoch),
            candidate_ids: vec![item.clone()],
            ride_only_ids: vec![],
            observation: observation(),
            now_ms: NOW,
        };
        if enabled {
            store.inbox_follow_up_claim_with_catalog(&request)
        } else {
            store.inbox_follow_up_claim(&request)
        }
        .unwrap()
    };
    let FollowUpReply::Claimed(attempt) = launch(true) else {
        panic!("the ended worker takes a follow-up run");
    };
    sending(&store, &attempt);
    let send = attempt.attempt.send_id.clone();
    let waiting = policy("hold", 0, WorkerCatalogState::Waiting, &send);
    assert_eq!(
        refuse(&store, &attempt, None, &waiting),
        WorkerCatalogChange::Applied
    );
    let stored: serde_json::Value = serde_json::from_str(&progress(&store).0).unwrap();
    assert_eq!(stored["turns"], 3);
    assert_eq!(
        stored[WORKER_CATALOG_PROGRESS_KEY]["pending"]["session"],
        "session"
    );
    assert_eq!(store.inbox_follow_up_cutoff(TASK).unwrap(), None);
    assert_eq!(launch(true), FollowUpReply::NothingClaimable);

    let waited = hold(&store);
    let released = next(&waited, WorkerCatalogState::Released, &send);
    assert_eq!(
        store
            .inbox_worker_catalog_apply_check(&waited, &released, NOW)
            .unwrap(),
        WorkerCatalogChange::Applied
    );
    assert_eq!(launch(false), FollowUpReply::NothingClaimable);
    let FollowUpReply::Claimed(attempt) = launch(true) else {
        panic!("the released hold admits the same item");
    };
    assert_eq!(attempt.items[0].item_id, item);
    // The launch reached the runner, which refused it for another reason. Its
    // items wait for something new, as after any other failed launch.
    sending(&store, &attempt);
    let bound = hold(&store);
    assert_eq!(
        store.inbox_worker_catalog_retire(&bound, NOW).unwrap(),
        WorkerCatalogChange::Applied
    );
    store
        .inbox_receipt(
            &attempt.attempt.attempt_id,
            &ReceiptOutcome::Unsent(ReturnCause::Backoff),
            NOW,
        )
        .unwrap();
    assert!(store.inbox_follow_up_cutoff(TASK).unwrap().is_some());
    assert_eq!(store.inbox_worker_catalog_hold(TASK).unwrap(), None);
}
