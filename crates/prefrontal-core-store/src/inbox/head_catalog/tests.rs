use super::*;
use crate::inbox::{
    ActivityObservation, AttemptPhase, BytesCommit, BytesReply, ClaimReply, ClaimTrigger,
    ClaimedInbox, InboxClaim, InboxContext, ReceiptOutcome, RenderedMember,
};
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
    withdraw::WithdrawRequest,
};
use serde_json::json;

const HEAD: &str = "fixture-head";
const NOW: i64 = 10_000;

fn open(dir: &ScratchDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "head-catalog-hold",
        dir.join("core.db").to_string_lossy(),
    ))
    .unwrap()
}

fn fixture() -> (ScratchDir, AlfonsoCoreStore, HeadCatalogScope) {
    let dir = ScratchDir::new("head-catalog-hold");
    let store = open(&dir);
    store
        .register_inbox_test_head(HEAD, "broca", "native")
        .unwrap();
    store.with_conn(|c| {
        c.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
            project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
            VALUES(?1,'runner-a','broca','native','/fixture','{}','{}','fixture',0,0,0)", [HEAD])?;
        Ok(())
    }).unwrap();
    let scope = HeadCatalogScope {
        agent_id: HEAD.into(),
        residence_epoch: 1,
        runner_module: "runner-a".into(),
        native_session: "native".into(),
    };
    (dir, store, scope)
}

#[test]
fn catalog_member_expiry_checks_only_the_attempt_and_its_items() {
    let (_dir, store, _) = fixture();
    store
        .with_read(|c| {
            let plan = c
                .prepare(&format!("EXPLAIN QUERY PLAN {SENDABLE_MEMBERS}"))?
                .query_map(params!["attempt", NOW], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .join("\n");
            assert!(
                plan.contains("SEARCH m ") && plan.contains("attempt_id=?"),
                "{plan}"
            );
            assert!(
                plan.contains("SEARCH i ") && plan.contains("item_id=?"),
                "{plan}"
            );
            Ok(())
        })
        .unwrap();
}

fn context() -> InboxContext {
    InboxContext::core("fixture_notice", Attention::Wake)
}

fn post(store: &AlfonsoCoreStore, key: &str) -> String {
    let target = InboxTarget::Head(HEAD.into());
    let note = Notice::new(key, Content::text(key), Attention::Wake);
    store
        .inbox_insert(&context(), &target, &note, &[], 1)
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn claim_at(store: &AlfonsoCoreStore, items: &[&str], now: i64, enabled: bool) -> ClaimReply {
    let claim = InboxClaim {
        target: InboxTarget::Head(HEAD.into()),
        expected_residence_epoch: 1,
        candidate_ids: items.iter().map(|item| (*item).to_owned()).collect(),
        trigger: ClaimTrigger::UserInput,
        observation: ActivityObservation {
            boot_id: "fixture".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        now_ms: now,
        ride_only_ids: Vec::new(),
    };
    if enabled {
        store.inbox_claim_with_head_catalog(&claim, None)
    } else {
        store.inbox_claim(&claim)
    }
    .unwrap()
}

fn claim_items(store: &AlfonsoCoreStore, items: &[&str]) -> ClaimedInbox {
    let reply = claim_at(store, items, NOW, true);
    let ClaimReply::Claimed(claimed) = reply else {
        panic!("expected a claim, found {reply:?}");
    };
    claimed
}

fn prepare(store: &AlfonsoCoreStore, claimed: &ClaimedInbox) {
    let id = &claimed.attempt.attempt_id;
    assert_eq!(
        store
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
                bytes: b"test message".to_vec(),
                bytes_hash: "hash".into(),
                wire_request: json!({"text":"test message"}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: NOW,
            })
            .unwrap(),
        BytesReply::Ready
    );
}

fn send(store: &AlfonsoCoreStore, claimed: &ClaimedInbox) {
    prepare(store, claimed);
    assert!(store
        .inbox_mark_sending(&claimed.attempt.attempt_id, NOW)
        .unwrap());
}

fn assert_items(claimed: &ClaimedInbox, expected: &[&str]) {
    assert_eq!(
        claimed
            .items
            .iter()
            .map(|i| i.item_id.as_str())
            .collect::<Vec<_>>(),
        expected
    );
}

fn policy(
    id: &str,
    revision: i64,
    state: HeadCatalogState,
    send: Option<&str>,
    stopped: Option<&str>,
) -> HeadCatalogPolicyRecord {
    HeadCatalogPolicyRecord {
        hold_id: id.into(),
        revision,
        state,
        blocked_send_id: send.map(str::to_owned),
        blocked_run_id: None,
        stopped_run_id: stopped.map(str::to_owned),
        snapshot_version: HEAD_CATALOG_SNAPSHOT_VERSION,
        snapshot: (state != HeadCatalogState::Unverified)
            .then(|| json!({"id": id, "state": state, "revision": revision}).to_string()),
    }
}

fn stop(scope: &HeadCatalogScope, id: &str, state: HeadCatalogState) -> HeadCatalogHold {
    HeadCatalogHold {
        scope: scope.clone(),
        kind: HeadCatalogKind::StoppedTurn,
        policy: policy(id, 0, state, Some("admitting-send"), Some("stopped-run")),
        triggering_attempt_id: None,
        triggering_run_id: Some("stopped-run".into()),
        claimed_attempt_id: None,
        claimed_send_id: None,
        continuation_item_id: None,
        created_at_ms: 10,
        updated_at_ms: 10,
    }
}

fn next(hold: &HeadCatalogHold, state: HeadCatalogState) -> HeadCatalogPolicyRecord {
    let old = &hold.policy;
    let mut next = policy(
        &old.hold_id,
        old.revision + 1,
        state,
        old.blocked_send_id.as_deref(),
        old.stopped_run_id.as_deref(),
    );
    next.blocked_run_id = old.blocked_run_id.clone();
    next
}

fn hold(
    store: &AlfonsoCoreStore,
    scope: &HeadCatalogScope,
    kind: HeadCatalogKind,
) -> HeadCatalogHold {
    store
        .inbox_head_catalog_hold(scope, kind)
        .unwrap()
        .expect("catalog hold")
}

fn release(store: &AlfonsoCoreStore, expected: &HeadCatalogHold) {
    assert_eq!(
        store
            .inbox_head_catalog_apply_check(
                expected,
                &next(expected, HeadCatalogState::Released),
                Some("Continuation fixture."),
                NOW
            )
            .unwrap(),
        HeadCatalogChange::Applied
    );
}

#[test]
fn a_deferred_continuation_does_not_mint_attempts_inside_its_saved_delay() {
    let (dir, mut store, scope) = fixture();
    let waiting = stop(&scope, "turn-hold", HeadCatalogState::Waiting);
    assert_eq!(
        store
            .inbox_head_catalog_record_stop(&waiting, None)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    release(&store, &waiting);
    let item = hold(&store, &scope, HeadCatalogKind::StoppedTurn)
        .continuation_item_id
        .unwrap();
    let mut now = NOW;
    for (index, delay) in [5_000, 10_000, 20_000, 40_000, 60_000, 60_000]
        .into_iter()
        .enumerate()
    {
        let ClaimReply::Claimed(claim) = claim_at(&store, &[&item], now, true) else {
            panic!("expected a claim at the end of the prior delay");
        };
        prepare(&store, &claim);
        assert!(store
            .inbox_mark_sending(&claim.attempt.attempt_id, now)
            .unwrap());
        store
            .inbox_head_catalog_defer_continuation(&claim.attempt.attempt_id, now)
            .unwrap();
        let released = hold(&store, &scope, HeadCatalogKind::StoppedTurn);
        assert_eq!(released.policy.state, HeadCatalogState::Released);
        assert!(released.claimed_attempt_id.is_none());
        assert_eq!(
            released.continuation_item_id.as_deref(),
            Some(item.as_str())
        );
        if index == 0 {
            drop(store);
            store = open(&dir);
        }
        for check in [now, now + 1_000, now + delay - 1] {
            assert!(
                !matches!(
                    claim_at(&store, &[&item], check, true),
                    ClaimReply::Claimed(_)
                ),
                "pass at {check} must not mint an attempt before {}",
                now + delay
            );
        }
        let total: i64 = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM inbox_attempt WHERE target_kind='head' AND target_id=?1",
                    [HEAD],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(total, (index + 1) as i64);
        now += delay;
    }
}

#[test]
fn a_send_without_a_record_is_held_by_sleep_moves_and_catalog_holds_and_ages_only_between_them() {
    use crate::inbox::DndLayerKey;
    use HeadRepeat::*;
    let (_dir, store, scope) = fixture();
    let sent = claim_items(&store, &[&post(&store, "lost")]);
    send(&store, &sent);
    let id = &sent.attempt.attempt_id;
    let repeat = |now| store.inbox_head_catalog_repeat(id, now).unwrap().unwrap();
    assert_eq!(repeat(NOW + 1_000), Free { age_ms: 1_000 });

    // Sleep, without any catalog hold beside it.
    let sleep = DndLayerKey::UserAgent(HEAD.into());
    store
        .inbox_dnd_set(&sleep, NOW + 2_000_000, NOW + 1_000)
        .unwrap()
        .unwrap();
    assert_eq!(repeat(NOW + 500_000), Asleep);
    store.inbox_dnd_clear(&sleep, NOW + 901_000).unwrap();
    assert_eq!(repeat(NOW + 902_000), Free { age_ms: 2_000 });

    // A move.
    let moving = DndLayerKey::MoveHold(HEAD.into());
    store
        .inbox_dnd_set(&moving, NOW + 3_000_000, NOW + 902_000)
        .unwrap()
        .unwrap();
    assert_eq!(repeat(NOW + 910_000), Asleep);
    store.inbox_dnd_clear(&moving, NOW + 1_902_000).unwrap();
    assert_eq!(repeat(NOW + 1_903_000), Free { age_ms: 3_000 });

    // Another catalog hold of the same head.
    let stopped = stop(&scope, "turn-hold", HeadCatalogState::Waiting);
    store
        .inbox_head_catalog_record_stop(&stopped, None)
        .unwrap();
    assert_eq!(repeat(NOW + 2_000_000), Held);
    assert!(store.inbox_report_progress(id, NOW + 5_000_000).unwrap());
    release(&store, &stopped);
    assert_eq!(repeat(NOW + 5_000_000), Held, "its continuation goes first");
    let released = hold(&store, &scope, HeadCatalogKind::StoppedTurn);
    store
        .inbox_head_catalog_retire(&released, NOW + 5_000_000)
        .unwrap();
    assert_eq!(repeat(NOW + 5_004_000), Free { age_ms: 4_000 });

    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET residence_epoch=2 WHERE agent_id=?1",
                [HEAD],
            )
        })
        .unwrap();
    assert_eq!(repeat(NOW + 5_005_000), SessionLeft);
}

fn refuse(
    store: &AlfonsoCoreStore,
    claimed: &ClaimedInbox,
    send: &str,
    expected: Option<&HeadCatalogHold>,
    hold_id: &str,
    proof: HeadCatalogRefusalProof,
) -> HeadCatalogChange {
    let revision = expected.map_or(0, |hold| hold.policy.revision + 1);
    let next = policy(
        hold_id,
        revision,
        HeadCatalogState::Waiting,
        Some(send),
        expected.and_then(|hold| hold.policy.stopped_run_id.as_deref()),
    );
    store
        .inbox_head_catalog_refused(
            &claimed.attempt.attempt_id,
            &HeadCatalogRefusal {
                send_id: send.into(),
                proof,
            },
            expected,
            &next,
            false,
            NOW,
        )
        .unwrap()
}

fn direct() -> HeadCatalogRefusalProof {
    HeadCatalogRefusalProof::Direct {
        error: wire_examples()["refused_sends"][0].clone(),
    }
}

fn queued() -> HeadCatalogRefusalProof {
    let receipt = wire_examples()["runs"][0]["send_status"].clone();
    HeadCatalogRefusalProof::Queued {
        submission_id: Some(receipt["submission_id"].as_str().unwrap().into()),
        run_id: Some(receipt["run_id"].as_str().unwrap().into()),
        receipt,
    }
}

fn wire_examples() -> Value {
    serde_json::from_str(include_str!(
        "../../../../prefrontal-runners/test-vectors/runner-catalog-withdrawn.json"
    ))
    .unwrap()
}

#[test]
fn continuation_owns_the_first_claim_and_refusal_then_inputs_transfer_their_episode() {
    use HeadCatalogKind::*;
    use HeadCatalogState::*;
    let (dir, store, scope) = fixture();
    let first = post(&store, "first");
    let second = post(&store, "second");
    let original = claim_items(&store, &[&second, &first]);
    assert_items(&original, &[&first, &second]);
    send(&store, &original);
    assert_eq!(
        refuse(
            &store,
            &original,
            &original.attempt.send_id,
            None,
            "input-hold",
            queued()
        ),
        HeadCatalogChange::Applied
    );
    let waiting = hold(&store, &scope, PendingInbox);
    assert!(matches!(
        claim_at(&store, &[&first, &second], NOW, true),
        ClaimReply::NothingClaimable
    ));
    release(&store, &waiting);
    let input_before = hold(&store, &scope, PendingInbox);
    let stopped = stop(&scope, "turn-hold", Waiting);
    assert_eq!(
        store
            .inbox_head_catalog_record_stop(&stopped, None)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    assert!(matches!(
        claim_at(&store, &[&first], NOW, true),
        ClaimReply::NothingClaimable
    ));
    release(&store, &stopped);
    let item = hold(&store, &scope, StoppedTurn)
        .continuation_item_id
        .unwrap();
    assert!(matches!(
        claim_at(&store, &[&first, &item], NOW, false),
        ClaimReply::NothingClaimable
    ));
    let turn = claim_items(&store, &[&first, &second, &item]);
    assert_items(&turn, &[&item]);
    send(&store, &turn);
    let bound = hold(&store, &scope, StoppedTurn);
    assert_eq!(
        refuse(
            &store,
            &turn,
            &turn.attempt.send_id,
            Some(&bound),
            "turn-hold",
            direct()
        ),
        HeadCatalogChange::Applied
    );
    assert_eq!(input_before, hold(&store, &scope, PendingInbox));
    assert_eq!(
        store
            .inbox_head_catalog_attempt_proof(&original.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .proof,
        queued()
    );
    assert_eq!(
        store
            .inbox_head_catalog_attempt_proof(&turn.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .proof,
        direct()
    );
    drop(store);

    let store = open(&dir);
    assert!(store.inbox_recover_attempts(NOW).unwrap().is_empty());
    let waiting = hold(&store, &scope, StoppedTurn);
    assert_eq!(waiting.continuation_item_id.as_deref(), Some(item.as_str()));
    assert!(matches!(
        claim_at(&store, &[&item, &first], NOW, true),
        ClaimReply::NothingClaimable
    ));
    release(&store, &waiting);
    let retry = claim_items(&store, &[&second, &item, &first]);
    assert_items(&retry, &[&item]);
    assert_ne!(retry.attempt.send_id, turn.attempt.send_id);
    send(&store, &retry);
    let bound = hold(&store, &scope, StoppedTurn);
    let outcome = HeadCatalogDisposition::DeliveredTurn {
        run_id: "continuation-run".into(),
        episode: next(&bound, Episode),
        superseded: None,
    };
    assert_eq!(
        store
            .inbox_head_catalog_dispose(&bound, &retry.attempt.send_id, &outcome, NOW)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    let inputs = claim_items(&store, &[&second, &first]);
    assert_items(&inputs, &[&first, &second]);
    send(&store, &inputs);
    let bound_input = hold(&store, &scope, PendingInbox);
    assert_eq!(
        bound_input.claimed_attempt_id.as_deref(),
        Some(inputs.attempt.attempt_id.as_str())
    );
    let outcome = HeadCatalogDisposition::DeliveredTurn {
        run_id: "new-run".into(),
        episode: next(&bound_input, Episode),
        superseded: Some(Box::new(hold(&store, &scope, StoppedTurn))),
    };
    assert_eq!(
        store
            .inbox_head_catalog_dispose(&bound_input, &inputs.attempt.send_id, &outcome, NOW)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    assert!(store
        .inbox_head_catalog_hold(&scope, PendingInbox)
        .unwrap()
        .is_none());
    let episode = hold(&store, &scope, StoppedTurn);
    assert_eq!(episode.policy.hold_id, "input-hold");
    assert_eq!(episode.policy.state, Episode);
    assert_eq!(episode.triggering_run_id.as_deref(), Some("new-run"));
    assert_eq!(
        store
            .inbox_head_catalog_dispose(
                &bound,
                &retry.attempt.send_id,
                &HeadCatalogDisposition::Unknown,
                NOW
            )
            .unwrap(),
        HeadCatalogChange::Stale
    );
    assert_eq!(hold(&store, &scope, StoppedTurn), episode);
}

#[test]
fn reverse_refusals_keep_both_proofs_and_ignore_the_original_photo_id_after_fallback() {
    use HeadCatalogKind::*;
    let (dir, store, scope) = fixture();
    let first = post(&store, "first");
    let second = post(&store, "second");
    let a = claim_items(&store, &[&first]);
    let b = claim_items(&store, &[&second]);
    send(&store, &a);
    send(&store, &b);
    assert!(store
        .inbox_save_runner_request(
            &b.attempt.attempt_id,
            &b.attempt.send_id,
            &json!({"text":"text fallback", "_core_media":{"fallback_reason":"test"}})
        )
        .unwrap());
    let fallback = format!("{}-text", b.attempt.send_id);
    assert_eq!(
        refuse(&store, &b, &b.attempt.send_id, None, "old-photo", direct()),
        HeadCatalogChange::Stale
    );
    assert_eq!(
        refuse(&store, &b, &fallback, None, "first-proof", queued()),
        HeadCatalogChange::Applied
    );
    let waiting = hold(&store, &scope, PendingInbox);
    assert_eq!(
        refuse(
            &store,
            &a,
            &a.attempt.send_id,
            None,
            "later-proof",
            direct()
        ),
        HeadCatalogChange::Applied
    );
    assert_eq!(hold(&store, &scope, PendingInbox), waiting);
    assert_eq!(
        store
            .inbox_attempt(&a.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Settled
    );
    assert_eq!(
        store
            .inbox_head_catalog_attempt_proof(&a.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .proof,
        direct()
    );
    assert_eq!(
        store
            .inbox_head_catalog_attempt_proof(&b.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .send_id,
        fallback
    );
    assert_eq!(
        store
            .inbox_receipt(&b.attempt.attempt_id, &ReceiptOutcome::Landed, NOW)
            .unwrap()
            .changed_items,
        0
    );
    drop(store);

    let store = open(&dir);
    assert_eq!(hold(&store, &scope, PendingInbox), waiting);
    release(&store, &waiting);
    let retry = claim_items(&store, &[&second, &first]);
    assert_items(&retry, &[&first, &second]);
    send(&store, &retry);
    let bound = hold(&store, &scope, PendingInbox);
    assert_eq!(
        refuse(&store, &a, &a.attempt.send_id, None, "stale", direct()),
        HeadCatalogChange::Stale
    );
    assert_eq!(
        store
            .inbox_head_catalog_dispose(
                &bound,
                &retry.attempt.send_id,
                &HeadCatalogDisposition::DeliveredStep,
                NOW
            )
            .unwrap(),
        HeadCatalogChange::Applied
    );
    assert!(store
        .inbox_head_catalog_hold(&scope, PendingInbox)
        .unwrap()
        .is_none());
    for item in [first, second] {
        assert_eq!(
            store.inbox_get(&item).unwrap().unwrap().state,
            ItemState::Landed
        );
    }
}

#[test]
fn boot_unbinds_unstarted_continuation_and_unknown_receipt_admits_waiting_input() {
    use HeadCatalogKind::*;
    use HeadCatalogState::*;
    let (dir, store, scope) = fixture();
    let ordinary = post(&store, "ordinary");
    let stopped = stop(&scope, "turn", Waiting);
    assert_eq!(
        store
            .inbox_head_catalog_record_stop(&stopped, None)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    release(&store, &stopped);
    let item = hold(&store, &scope, StoppedTurn)
        .continuation_item_id
        .unwrap();
    let before_boot = claim_items(&store, &[&ordinary, &item]);
    assert_items(&before_boot, &[&item]);
    assert_eq!(
        store
            .inbox_head_catalog_apply_check(
                &stopped,
                &next(&stopped, Released),
                Some("duplicate"),
                NOW
            )
            .unwrap(),
        HeadCatalogChange::Stale
    );
    drop(store);

    let store = open(&dir);
    assert!(store.inbox_recover_attempts(NOW).unwrap().is_empty());
    assert_eq!(
        store
            .inbox_attempt(&before_boot.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Abandoned
    );
    let released = hold(&store, &scope, StoppedTurn);
    assert_eq!(
        released.continuation_item_id.as_deref(),
        Some(item.as_str())
    );
    assert!(released.claimed_send_id.is_none());
    let retry = claim_items(&store, &[&ordinary, &item]);
    send(&store, &retry);
    let bound = hold(&store, &scope, StoppedTurn);
    assert_eq!(
        store
            .inbox_head_catalog_dispose(
                &bound,
                &retry.attempt.send_id,
                &HeadCatalogDisposition::Unknown,
                NOW
            )
            .unwrap(),
        HeadCatalogChange::Applied
    );
    assert!(store
        .inbox_head_catalog_hold(&scope, StoppedTurn)
        .unwrap()
        .is_none());
    assert_eq!(
        store.inbox_get(&item).unwrap().unwrap().state,
        ItemState::Retired
    );
    assert_items(&claim_items(&store, &[&ordinary, &item]), &[&ordinary]);
}

#[test]
fn last_withdrawal_clears_input_and_old_release_cannot_change_a_new_residence() {
    use HeadCatalogKind::*;
    use HeadCatalogState::*;
    let (dir, store, scope) = fixture();
    let first = post(&store, "withdraw-one");
    let other = post(&store, "leave-pending");
    let original = claim_items(&store, &[&first]);
    send(&store, &original);
    assert_eq!(
        refuse(
            &store,
            &original,
            &original.attempt.send_id,
            None,
            "old-input",
            direct()
        ),
        HeadCatalogChange::Applied
    );
    let stale = hold(&store, &scope, PendingInbox);
    store
        .inbox_withdraw(
            &context(),
            &InboxTarget::Head(HEAD.into()),
            &WithdrawRequest::idempotency("withdraw-one"),
            NOW,
        )
        .unwrap();
    assert!(store
        .inbox_head_catalog_hold(&scope, PendingInbox)
        .unwrap()
        .is_none());
    assert_eq!(
        store.inbox_get(&other).unwrap().unwrap().state,
        ItemState::Pending
    );

    let stopped = stop(&scope, "old-turn", Waiting);
    assert_eq!(
        store
            .inbox_head_catalog_record_stop(&stopped, None)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    release(&store, &stopped);
    let continuation = hold(&store, &scope, StoppedTurn)
        .continuation_item_id
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET residence_epoch=2 WHERE agent_id=?1",
                [HEAD],
            )?;
            Ok(())
        })
        .unwrap();
    drop(store);

    let store = open(&dir);
    let mut new_scope = scope.clone();
    new_scope.residence_epoch = 2;
    assert!(store
        .inbox_head_catalog_hold(&new_scope, StoppedTurn)
        .unwrap()
        .is_none());
    let newer = stop(&new_scope, "new-turn", Unverified);
    assert_eq!(
        store.inbox_head_catalog_record_stop(&newer, None).unwrap(),
        HeadCatalogChange::Applied
    );
    assert_eq!(
        store
            .inbox_head_catalog_apply_check(&stale, &next(&stale, Released), None, NOW)
            .unwrap(),
        HeadCatalogChange::Stale
    );
    assert_eq!(
        store.inbox_head_catalog_retire(&stopped, NOW).unwrap(),
        HeadCatalogChange::Stale
    );
    assert_eq!(hold(&store, &new_scope, StoppedTurn), newer);
    assert_eq!(
        store.inbox_get(&continuation).unwrap().unwrap().state,
        ItemState::Retired
    );
}

#[test]
fn wake_release_leaves_the_continuation_alone_and_binds_waiting_items_once() {
    use crate::inbox::{DndLayerKey, ReleaseClaim, ReleaseClaimReply};
    use HeadCatalogKind::*;
    use HeadCatalogState::*;
    let (_dir, store, scope) = fixture();
    let ordinary = post(&store, "held-input");
    let original = claim_items(&store, &[&ordinary]);
    send(&store, &original);
    assert_eq!(
        refuse(
            &store,
            &original,
            &original.attempt.send_id,
            None,
            "held-input",
            direct()
        ),
        HeadCatalogChange::Applied
    );
    let waiting = hold(&store, &scope, PendingInbox);
    let stopped = stop(&scope, "turn", Waiting);
    assert_eq!(
        store
            .inbox_head_catalog_record_stop(&stopped, None)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    release(&store, &stopped);
    let stopped = hold(&store, &scope, StoppedTurn);
    let item = stopped.continuation_item_id.as_deref().unwrap();
    let sleep = DndLayerKey::UserAgent(HEAD.into());
    store
        .inbox_dnd_set(&sleep, NOW + 1000, NOW + 1)
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .inbox_head_catalog_apply_check(&waiting, &next(&waiting, Released), None, NOW + 2)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    store.inbox_dnd_clear(&sleep, NOW + 3).unwrap();
    let record = store.inbox_open_releases().unwrap().pop().unwrap();
    assert_eq!(record.members, vec![ordinary.clone()]);
    let request = ReleaseClaim {
        release_id: record.release_id,
        expected_residence_epoch: scope.residence_epoch,
        observation: ActivityObservation {
            boot_id: "fixture".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        now_ms: NOW + 60_000,
    };
    assert_eq!(
        store
            .inbox_release_claim_with_head_catalog(&request, None)
            .unwrap(),
        ReleaseClaimReply::Blocked
    );
    let continued = claim_items(&store, &[&ordinary, item]);
    assert_items(&continued, &[item]);
    let bound_turn = hold(&store, &scope, StoppedTurn);
    assert_eq!(
        store
            .inbox_head_catalog_retire(&bound_turn, NOW + 4)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    assert_eq!(
        store.inbox_release_claim(&request).unwrap(),
        ReleaseClaimReply::Blocked
    );
    let ReleaseClaimReply::Claimed(claimed) = store
        .inbox_release_claim_with_head_catalog(&request, None)
        .unwrap()
    else {
        panic!("expected a release attempt");
    };
    assert_items(&claimed, &[&ordinary]);
    assert_eq!(
        hold(&store, &scope, PendingInbox)
            .claimed_attempt_id
            .as_deref(),
        Some(claimed.attempt.attempt_id.as_str())
    );
}

fn user_answer(store: &AlfonsoCoreStore, key: &str) -> String {
    store
        .inbox_insert(
            &InboxContext::user_input("user_answer", json!({})),
            &InboxTarget::Head(HEAD.into()),
            &Notice::new(key, Content::text("User answer fixture."), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn sleep(store: &AlfonsoCoreStore) -> crate::inbox::DndLayerKey {
    let key = crate::inbox::DndLayerKey::UserAgent(HEAD.into());
    store
        .inbox_dnd_set(&key, NOW + 1000, NOW - 1)
        .unwrap()
        .unwrap();
    key
}

#[test]
fn user_answer_passes_sleep_with_both_catalog_holds_without_bundling_other_items() {
    use HeadCatalogKind::*;
    use HeadCatalogState::*;
    for stop_state in [Waiting, Released] {
        let (_dir, store, scope) = fixture();
        let ordinary = post(&store, "quiet-during-sleep");
        let answer = user_answer(&store, "answer");
        let stopped = stop(&scope, "turn", Waiting);
        assert_eq!(
            store
                .inbox_head_catalog_record_stop(&stopped, None)
                .unwrap(),
            HeadCatalogChange::Applied
        );
        if stop_state == Released {
            release(&store, &stopped);
        }
        let stopped = hold(&store, &scope, StoppedTurn);
        let candidates = [&ordinary, &answer]
            .into_iter()
            .map(String::as_str)
            .chain(stopped.continuation_item_id.as_deref())
            .collect::<Vec<_>>();
        sleep(&store);
        if stop_state == Waiting {
            assert_eq!(
                store
                    .inbox_head_catalog_apply_check(
                        &stopped,
                        &next(&stopped, Released),
                        Some("Continuation fixture."),
                        NOW
                    )
                    .unwrap(),
                HeadCatalogChange::Ineligible
            );
        }
        let first = claim_items(&store, &candidates);
        assert_items(&first, &[&answer]);
        send(&store, &first);
        assert!(store
            .inbox_head_catalog_can_dispatch(&first.attempt.attempt_id, true, NOW)
            .unwrap());
        assert_eq!(
            refuse(
                &store,
                &first,
                &first.attempt.send_id,
                None,
                "answer-hold",
                direct()
            ),
            HeadCatalogChange::Applied
        );
        let waiting = hold(&store, &scope, PendingInbox);
        release(&store, &waiting);
        assert!(matches!(
            claim_at(&store, &[&ordinary], NOW, true),
            ClaimReply::NothingClaimable
        ));
        assert!(hold(&store, &scope, PendingInbox)
            .claimed_attempt_id
            .is_none());
        let retry = claim_items(&store, &candidates);
        assert_items(&retry, &[&answer]);
        send(&store, &retry);
        let pending = hold(&store, &scope, PendingInbox);
        assert_eq!(
            pending.claimed_attempt_id.as_deref(),
            Some(retry.attempt.attempt_id.as_str())
        );
        let outcome = HeadCatalogDisposition::DeliveredTurn {
            run_id: "answer-started".into(),
            episode: next(&pending, Episode),
            superseded: Some(Box::new(stopped.clone())),
        };
        assert_eq!(
            store
                .inbox_head_catalog_dispose(&pending, &retry.attempt.send_id, &outcome, NOW)
                .unwrap(),
            HeadCatalogChange::Applied
        );
        assert_eq!(
            store.inbox_get(&answer).unwrap().unwrap().state,
            ItemState::Landed
        );
        assert_eq!(
            store.inbox_get(&ordinary).unwrap().unwrap().state,
            ItemState::Pending
        );
        if let Some(item) = &stopped.continuation_item_id {
            assert_eq!(
                store.inbox_get(item).unwrap().unwrap().state,
                ItemState::Retired
            );
        }
    }
}

#[test]
fn wake_between_claim_and_dispatch_abandons_the_answer_and_admits_continuation_first() {
    use HeadCatalogKind::*;
    use HeadCatalogState::*;
    let (_dir, store, scope) = fixture();
    let answer = user_answer(&store, "answer");
    let stopped = stop(&scope, "turn", Waiting);
    assert_eq!(
        store
            .inbox_head_catalog_record_stop(&stopped, None)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    release(&store, &stopped);
    let item = hold(&store, &scope, StoppedTurn)
        .continuation_item_id
        .unwrap();
    let sleep = sleep(&store);
    let claimed = claim_items(&store, &[&item, &answer]);
    assert_items(&claimed, &[&answer]);
    prepare(&store, &claimed);
    assert!(store
        .inbox_head_catalog_can_dispatch(&claimed.attempt.attempt_id, true, NOW)
        .unwrap());
    store.inbox_dnd_clear(&sleep, NOW + 1).unwrap();
    assert!(!store
        .inbox_mark_sending(&claimed.attempt.attempt_id, NOW + 1)
        .unwrap());
    assert_eq!(
        store
            .inbox_attempt(&claimed.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Abandoned
    );
    assert_eq!(
        store.inbox_get(&answer).unwrap().unwrap().state,
        ItemState::Pending
    );
    let ClaimReply::Claimed(continuation) = claim_at(&store, &[&answer, &item], NOW + 2, true)
    else {
        panic!("expected continuation claim after wake");
    };
    assert_items(&continuation, &[&item]);
}

#[test]
fn refused_same_id_repeat_still_accepts_the_original_step_or_turn_once() {
    use HeadCatalogKind::*;
    use HeadCatalogState::*;
    for delivered_as_turn in [false, true] {
        let (_dir, store, scope) = fixture();
        let first = post(&store, "first");
        let original = claim_items(&store, &[&first]);
        send(&store, &original);
        let id = &original.attempt.attempt_id;
        let wire_id = &original.attempt.send_id;
        let waiting = policy("unresolved-repeat", 0, Waiting, Some(wire_id), None);
        let refusal = HeadCatalogRefusal {
            send_id: wire_id.clone(),
            proof: direct(),
        };
        assert_eq!(
            store
                .inbox_head_catalog_refused(id, &refusal, None, &waiting, true, NOW)
                .unwrap(),
            HeadCatalogChange::Applied
        );
        assert_eq!(
            store.inbox_get(&first).unwrap().unwrap().state,
            ItemState::InFlight
        );
        assert_eq!(
            store.inbox_attempt(id).unwrap().unwrap().phase,
            AttemptPhase::Sending
        );
        assert!(store
            .inbox_head_catalog_attempt_proof(id)
            .unwrap()
            .is_none());
        let bound = store
            .inbox_head_catalog_bound_hold(id, wire_id)
            .unwrap()
            .unwrap();
        assert_eq!(bound.policy.state, Waiting);
        assert_eq!(bound.claimed_send_id.as_deref(), Some(wire_id.as_str()));
        let receipt = if delivered_as_turn {
            HeadCatalogDisposition::DeliveredTurn {
                run_id: "late-original".into(),
                episode: next(&bound, Episode),
                superseded: None,
            }
        } else {
            HeadCatalogDisposition::DeliveredStep
        };
        assert_eq!(
            store
                .inbox_head_catalog_dispose(&bound, wire_id, &receipt, NOW)
                .unwrap(),
            HeadCatalogChange::Applied
        );
        assert_eq!(
            store
                .inbox_head_catalog_dispose(&bound, wire_id, &receipt, NOW)
                .unwrap(),
            HeadCatalogChange::Stale
        );
        let item = store.inbox_get(&first).unwrap().unwrap();
        assert_eq!(item.state, ItemState::Landed);
        assert_eq!(item.attempt_id.as_deref(), Some(id.as_str()));
        assert!(store
            .inbox_head_catalog_hold(&scope, PendingInbox)
            .unwrap()
            .is_none());
        let stop = store.inbox_head_catalog_hold(&scope, StoppedTurn).unwrap();
        assert_eq!(
            stop.map(|hold| hold.policy.state),
            delivered_as_turn.then_some(Episode)
        );
        let second = post(&store, "second");
        assert_items(&claim_items(&store, &[&first, &second]), &[&second]);
    }
}

#[test]
fn the_original_can_spend_its_id_while_its_repeat_waits() {
    let (_dir, store, scope) = fixture();
    let first = post(&store, "held");
    let original = claim_items(&store, &[&first]);
    send(&store, &original);
    let id = &original.attempt.attempt_id;
    let wire_id = &original.attempt.send_id;
    let waiting = policy(
        "unresolved-repeat",
        0,
        HeadCatalogState::Waiting,
        Some(wire_id),
        None,
    );
    let direct = HeadCatalogRefusal {
        send_id: wire_id.clone(),
        proof: direct(),
    };
    assert_eq!(
        store
            .inbox_head_catalog_refused(id, &direct, None, &waiting, true, NOW)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    let bound = hold(&store, &scope, HeadCatalogKind::PendingInbox);
    let queued = HeadCatalogRefusal {
        send_id: wire_id.clone(),
        proof: queued(),
    };
    assert_eq!(
        store
            .inbox_head_catalog_refused(id, &queued, Some(&bound), &waiting, false, NOW + 1)
            .unwrap(),
        HeadCatalogChange::Applied
    );
    assert_eq!(
        store
            .inbox_head_catalog_refused(id, &queued, Some(&bound), &waiting, false, NOW + 2)
            .unwrap(),
        HeadCatalogChange::Stale
    );
    assert_eq!(
        store.inbox_get(&first).unwrap().unwrap().state,
        ItemState::Pending
    );
    assert_eq!(
        store.inbox_head_catalog_attempt_proof(id).unwrap(),
        Some(queued)
    );
    let still_waiting = hold(&store, &scope, HeadCatalogKind::PendingInbox);
    assert!(still_waiting.claimed_attempt_id.is_none());
    assert_eq!(still_waiting.policy, waiting);
    assert_eq!(
        store.inbox_runner_head_submission(id).unwrap().as_deref(),
        Some("sub-31")
    );
    assert_eq!(
        store
            .inbox_attempt(id)
            .unwrap()
            .unwrap()
            .runner_run_id
            .as_deref(),
        Some("run-31")
    );
}

#[test]
fn accepted_admission_fences_same_id_dispatch_and_later_ids() {
    let (_dir, store, _) = fixture();
    let item = post(&store, "held");
    let attempt = claim_items(&store, &[&item]);
    send(&store, &attempt);
    let id = &attempt.attempt.attempt_id;
    let wire_id = &attempt.attempt.send_id;
    let request = json!({"send_id": wire_id, "prompt":"original"});
    assert!(store
        .inbox_pin_head_catalog_dispatch(id, wire_id, &request, false, None, NOW)
        .unwrap());
    assert!(store
        .inbox_runner_head_record_admission(id, wire_id, Some("accepted"), Some("run"))
        .unwrap());
    assert!(!store
        .inbox_runner_head_record_admission(id, wire_id, Some("later"), Some("other-run"))
        .unwrap());
    assert!(!store
        .inbox_pin_head_catalog_dispatch(id, wire_id, &request, true, None, NOW)
        .unwrap());
    assert_eq!(
        store.inbox_runner_head_submission(id).unwrap().as_deref(),
        Some("accepted")
    );
    let saved = store.inbox_attempt(id).unwrap().unwrap();
    assert_eq!(saved.runner_run_id.as_deref(), Some("run"));
    assert_eq!(
        saved.wire_request.unwrap()["_core_catalog_rpc"][wire_id.as_str()],
        request
    );
}

#[test]
fn a_hold_leaves_message_expiry_to_the_message_and_to_sleep() {
    let (_dir, store, scope) = fixture();
    let expires = NOW as u64 + 100;
    let queue = |family: &str| {
        let mut notice = Notice::new(family, Content::text(family), Attention::Wake);
        notice.expires_at_ms = Some(expires);
        store
            .inbox_insert(
                &InboxContext::core(family, Attention::Wake),
                &InboxTarget::Head(HEAD.into()),
                &notice,
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    };
    let peer = queue("peer_message");
    let ordinary = queue("fixture_notice");
    let original = claim_items(&store, &[&peer, &ordinary]);
    send(&store, &original);
    assert_eq!(
        refuse(
            &store,
            &original,
            &original.attempt.send_id,
            None,
            "expiry",
            direct()
        ),
        HeadCatalogChange::Applied
    );
    let key = sleep(&store);

    // Sleep pauses the peer message's clock and no other.
    store.inbox_sweep_stranded(NOW + 200).unwrap();
    let state = |id: &str| store.inbox_get(id).unwrap().unwrap();
    assert_eq!(state(&peer).state, ItemState::Pending);
    assert_eq!(state(&ordinary).retired_reason.as_deref(), Some("expired"));
    hold(&store, &scope, HeadCatalogKind::PendingInbox);

    // Sleep began at NOW - 1, so waking at NOW + 499 gives back 500 ms.
    store.inbox_dnd_clear(&key, NOW + 499).unwrap();
    assert_eq!(state(&peer).notice.expires_at_ms, Some(expires + 500));
    store.inbox_sweep_stranded(NOW + 599).unwrap();
    assert_eq!(state(&peer).state, ItemState::Pending);
    store.inbox_sweep_stranded(NOW + 600).unwrap();
    assert_eq!(state(&peer).retired_reason.as_deref(), Some("expired"));
    assert!(store
        .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
        .unwrap()
        .is_none());
}

#[test]
fn an_account_wait_and_a_catalog_hold_must_both_allow_a_claim() {
    use crate::inbox::account_continuation::{key, FAMILY};
    let (_dir, store, scope) = fixture();
    store.enable_inbox_account_gate();
    let input = post(&store, "input");
    let first = claim_items(&store, &[&input]);
    send(&store, &first);
    assert_eq!(
        refuse(
            &store,
            &first,
            &first.attempt.send_id,
            None,
            "input-hold",
            direct()
        ),
        HeadCatalogChange::Applied
    );
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO runner_head_observation(agent_id,observation_json) VALUES(?1,?2)",
                params![
                    HEAD,
                    json!({
                        "latest_started_run": "account-run",
                        "last_account_wait_run": "account-run",
                        "account_wait_continuation": {"run_id": "account-run", "due_at_ms": 10,
                            "provider_code": "account_limit_exhausted"},
                    })
                    .to_string()
                ],
            )
        })
        .unwrap();
    let target = InboxTarget::Head(HEAD.into());
    let restart = store
        .inbox_insert(
            &InboxContext::core(FAMILY, Attention::Wake)
                .with_source(json!({"run_id": "account-run"}), false),
            &target,
            &Notice::new(
                key("native", "account-run"),
                Content::text("Restart fixture."),
                Attention::Wake,
            ),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let request = InboxClaim {
        target: target.clone(),
        expected_residence_epoch: 1,
        candidate_ids: vec![input.clone(), restart.clone()],
        trigger: ClaimTrigger::Wake,
        observation: ActivityObservation {
            boot_id: "fixture".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        // Later than the minute in which an idle chat's messages are gathered.
        now_ms: NOW + 60_000,
        ride_only_ids: Vec::new(),
    };
    let checked = store
        .inbox_account_wait(&target)
        .unwrap()
        .unwrap()
        .check_snapshot();

    // While the model list is withdrawn, Routing isn't even asked.
    assert_eq!(
        store
            .inbox_preview_account_check(&request, &checked, true)
            .unwrap(),
        Err(ClaimReply::NothingClaimable)
    );
    release(&store, &hold(&store, &scope, HeadCatalogKind::PendingInbox));
    assert_eq!(
        store
            .inbox_preview_account_check(&request, &checked, true)
            .unwrap(),
        Ok(())
    );
    // Neither permission is enough without the other.
    assert_eq!(
        store.inbox_claim_with_head_catalog(&request, None).unwrap(),
        ClaimReply::NothingClaimable
    );
    assert_eq!(
        store
            .inbox_claim_with_account_check(&request, Some(&checked))
            .unwrap(),
        ClaimReply::NothingClaimable
    );
    let ClaimReply::Claimed(claimed) = store
        .inbox_claim_with_head_catalog(&request, Some(&checked))
        .unwrap()
    else {
        panic!("both permissions should allow the claim");
    };
    assert_items(&claimed, &[&restart, &input]);
    assert_eq!(
        claimed.required_account_continuation.as_deref(),
        Some(restart.as_str())
    );
    assert_eq!(
        hold(&store, &scope, HeadCatalogKind::PendingInbox)
            .claimed_attempt_id
            .as_deref(),
        Some(claimed.attempt.attempt_id.as_str())
    );
}
