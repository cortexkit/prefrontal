use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use serde_json::json;

fn fixture() -> (crate::AlfonsoCoreStore, InboxTarget) {
    let dir = crate::ScratchDir::new("inbox-move-hold");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-move-hold",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store
        .register_inbox_test_head("head", "pi", "session")
        .unwrap();
    (store, InboxTarget::Head("head".into()))
}

fn insert(
    store: &crate::AlfonsoCoreStore,
    target: &InboxTarget,
    family: &str,
    exempt: bool,
) -> String {
    store
        .inbox_insert(
            &InboxContext::core(family, Attention::Wake).with_source(json!({}), exempt),
            target,
            &Notice::new(family, Content::text(family), Attention::Wake),
            &[],
            100,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn passing_items(store: &crate::AlfonsoCoreStore, target: &InboxTarget) -> Vec<String> {
    [
        "worker_completion",
        "sidekick_answer",
        "ask_wake",
        "move_exempt",
    ]
    .into_iter()
    .map(|family| insert(store, target, family, family == "move_exempt"))
    .collect()
}

fn observation() -> ActivityObservation {
    ActivityObservation {
        boot_id: "boot".into(),
        sequence: 1,
        idle: false,
        capabilities: json!({}),
    }
}

fn request(
    store: &crate::AlfonsoCoreStore,
    target: &InboxTarget,
    ids: &[String],
    trigger: ClaimTrigger,
    now_ms: i64,
) -> InboxClaim {
    InboxClaim {
        target: target.clone(),
        candidate_ids: ids.to_vec(),
        trigger,
        expected_residence_epoch: store.inbox_target_residence(target).unwrap().unwrap().epoch,
        observation: observation(),
        ride_only_ids: vec![],
        now_ms,
    }
}

#[test]
fn move_hold_blocks_passing_families_and_exempt_items_until_clear() {
    let (store, target) = fixture();
    let ids = passing_items(&store, &target);
    let ordinary = insert(&store, &target, "ordinary", false);
    store
        .inbox_dnd_set(&DndLayerKey::UserAgent("head".into()), 10_000, 101)
        .unwrap()
        .unwrap();
    let key = DndLayerKey::MoveHold("head".into());
    store.inbox_dnd_set(&key, 1_000, 102).unwrap().unwrap();
    for trigger in [
        ClaimTrigger::Wake,
        ClaimTrigger::Ride,
        ClaimTrigger::UserInput,
    ] {
        assert!(matches!(
            store
                .inbox_claim(&request(&store, &target, &ids, trigger, 200))
                .unwrap(),
            ClaimReply::NothingClaimable
        ));
    }
    for id in &ids {
        assert_eq!(
            store.inbox_get(id).unwrap().unwrap().state,
            ItemState::Pending
        );
        assert!(held_by_dnd_for_test(&store, id));
        assert_eq!(
            store.inbox_read_item("head", id, 200).unwrap(),
            InboxReadOutcome::HeldByUserDnd
        );
    }
    assert!(store
        .inbox_listing("head", 200)
        .unwrap()
        .entries
        .iter()
        .all(|entry| entry.held));
    assert!(store
        .diagnostics_stranded_inbox(200, 200)
        .unwrap()
        .is_empty());
    assert!(store.inbox_dnd_clear(&key, 201).unwrap().cleared);
    // Clearing the move hold leaves the UserAgent DND layer intact: these four
    // items pass it, while the ordinary item still waits.
    let ClaimReply::Claimed(claimed) = store
        .inbox_claim(&request(&store, &target, &ids, ClaimTrigger::Wake, 202))
        .unwrap()
    else {
        panic!("passing items must claim after clear");
    };
    assert_eq!(
        claimed
            .items
            .iter()
            .map(|item| &item.item_id)
            .collect::<Vec<_>>(),
        ids.iter().collect::<Vec<_>>()
    );
    assert_eq!(
        store.inbox_get(&ordinary).unwrap().unwrap().state,
        ItemState::Pending
    );
    assert!(store.inbox_dnd_active(&target).unwrap());
    assert!(!store.inbox_move_hold_active(&target).unwrap());
}

fn held_by_dnd_for_test(store: &crate::AlfonsoCoreStore, id: &str) -> bool {
    store.with_read(|c| super::held_by_dnd(c, id)).unwrap()
}

#[test]
fn move_hold_expires_at_until_even_when_the_claim_commits_expiry() {
    let (store, target) = fixture();
    let ids = passing_items(&store, &target);
    store
        .inbox_dnd_set(&DndLayerKey::MoveHold("head".into()), 1_000, 101)
        .unwrap()
        .unwrap();
    assert_eq!(store.inbox_dnd_next_expiry().unwrap(), Some(1_000));
    assert!(matches!(
        store
            .inbox_claim(&request(&store, &target, &ids, ClaimTrigger::Wake, 999))
            .unwrap(),
        ClaimReply::NothingClaimable
    ));
    let ClaimReply::Claimed(claimed) = store
        .inbox_claim(&request(&store, &target, &ids, ClaimTrigger::Wake, 1_000))
        .unwrap()
    else {
        panic!("expiry must admit the pending items at until_ms");
    };
    assert_eq!(claimed.items.len(), 4);
    assert!(store.inbox_dnd_layers().unwrap().is_empty());
    assert_eq!(
        store.inbox_dnd_intervals("head").unwrap()[0].ended_at_ms,
        Some(1_000)
    );
}

#[test]
fn move_hold_includes_queued_user_prompts_but_not_another_head() {
    let (store, other) = fixture();
    store
        .register_inbox_test_head("queued", "opencode", "queued-session")
        .unwrap();
    let target = InboxTarget::Head("queued".into());
    let id = store
        .inbox_insert(
            &InboxContext::user_input("user_message", json!({})),
            &target,
            &Notice::new("user", Content::text("user prompt"), Attention::Wake),
            &[],
            100,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let key = DndLayerKey::MoveHold("queued".into());
    store.inbox_dnd_set(&key, 1_000, 101).unwrap().unwrap();
    assert!(matches!(
        store
            .inbox_claim(&request(
                &store,
                &target,
                &[id.clone()],
                ClaimTrigger::UserInput,
                102
            ))
            .unwrap(),
        ClaimReply::NothingClaimable
    ));
    let other_id = insert(&store, &other, "worker_completion", false);
    assert!(matches!(
        store
            .inbox_claim(&request(
                &store,
                &other,
                &[other_id],
                ClaimTrigger::Wake,
                102
            ))
            .unwrap(),
        ClaimReply::Claimed(_)
    ));
    store.inbox_dnd_clear(&key, 103).unwrap();
    assert!(matches!(
        store
            .inbox_claim(&request(
                &store,
                &target,
                &[id],
                ClaimTrigger::UserInput,
                104
            ))
            .unwrap(),
        ClaimReply::Claimed(_)
    ));
}

#[test]
fn move_hold_cancels_releases_and_releases_pending_items_after_clear() {
    let (store, target) = fixture();
    let id = insert(&store, &target, "ordinary", false);
    let dnd = DndLayerKey::UserAgent("head".into());
    store.inbox_dnd_set(&dnd, 1_000, 101).unwrap().unwrap();
    store.inbox_dnd_clear(&dnd, 102).unwrap();
    let old = store.inbox_open_releases().unwrap().pop().unwrap();
    let hold = DndLayerKey::MoveHold("head".into());
    let set = store.inbox_dnd_set(&hold, 1_000, 103).unwrap().unwrap();
    assert_eq!(set.cancelled_releases, [old.release_id.clone()]);
    assert!(store.inbox_open_releases().unwrap().is_empty());
    assert_eq!(
        store.inbox_release(&old.release_id).unwrap().unwrap().state,
        ReleaseState::Cancelled
    );
    assert_eq!(
        store.inbox_get(&id).unwrap().unwrap().state,
        ItemState::Pending
    );
    store.inbox_dnd_clear(&hold, 104).unwrap();
    let release = store.inbox_open_releases().unwrap().pop().unwrap();
    assert_eq!(release.members, [id]);
    let mut idle = observation();
    idle.idle = true;
    assert!(matches!(
        store
            .inbox_release_claim(&ReleaseClaim {
                release_id: release.release_id,
                expected_residence_epoch: store
                    .inbox_target_residence(&target)
                    .unwrap()
                    .unwrap()
                    .epoch,
                observation: idle,
                now_ms: 105,
            })
            .unwrap(),
        ReleaseClaimReply::Claimed(_)
    ));
}

#[test]
fn move_hold_fences_attempts_already_claimed_or_ready() {
    for ready in [false, true] {
        let (store, target) = fixture();
        let id = insert(&store, &target, "worker_completion", false);
        let ClaimReply::Claimed(claimed) = store
            .inbox_claim(&request(
                &store,
                &target,
                &[id.clone()],
                ClaimTrigger::Wake,
                101,
            ))
            .unwrap()
        else {
            panic!("claim before hold");
        };
        let bytes = BytesCommit {
            attempt_id: claimed.attempt.attempt_id.clone(),
            members: vec![RenderedMember {
                item_id: id.clone(),
                kept: true,
                render_failed: false,
                counted_only: false,
            }],
            bytes: b"notice".to_vec(),
            bytes_hash: "hash".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: 102,
        };
        if ready {
            assert_eq!(store.inbox_commit_bytes(&bytes).unwrap(), BytesReply::Ready);
        }
        store
            .inbox_dnd_set(&DndLayerKey::MoveHold("head".into()), 1_000, 103)
            .unwrap()
            .unwrap();
        assert_eq!(
            store
                .inbox_attempt(&claimed.attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Abandoned
        );
        assert_eq!(
            store.inbox_commit_bytes(&bytes).unwrap(),
            BytesReply::Refused
        );
        assert!(!store
            .inbox_mark_sending(&claimed.attempt.attempt_id, 104)
            .unwrap());
        assert_eq!(
            store.inbox_get(&id).unwrap().unwrap().state,
            ItemState::Pending
        );
    }
}

#[test]
fn move_hold_pauses_expiry_until_clear_or_deadline() {
    for deadline in [None, Some(1_000)] {
        let (store, target) = fixture();
        let queue = |family: &str, key: &str, at, expires| {
            let mut notice = Notice::new(key, Content::text(key), Attention::Wake);
            notice.expires_at_ms = expires;
            let context = if family == "user_message" {
                InboxContext::user_input(family, json!({}))
            } else {
                InboxContext::core(family, Attention::Wake)
            };
            store
                .inbox_insert(&context, &target, &notice, &[], at)
                .unwrap()
                .unwrap()
                .item_id
                .unwrap()
        };
        let expired = queue("ordinary", "already-expired", 100, Some(110));
        let peer = queue("peer_message", "peer", 100, Some(150));
        let worker = queue("worker_completion", "result", 100, None);
        let key = DndLayerKey::MoveHold("head".into());
        store
            .inbox_dnd_set_for(&key, deadline, 120, MoveHoldOwner::Person)
            .unwrap()
            .unwrap();
        assert_eq!(store.inbox_dnd_next_expiry().unwrap(), deadline);
        let user = queue("user_message", "user", 130, None);
        let answer = queue("sidekick_answer", "answer", 140, None);
        let room = queue("room_post", "room", 200, Some(230));
        let notice = queue("ordinary", "wake", 991, None);
        let ids = [peer.clone(), worker, user, answer, room.clone(), notice];
        store.inbox_sweep_stranded(999).unwrap();
        assert_eq!(
            store
                .inbox_get(&expired)
                .unwrap()
                .unwrap()
                .retired_reason
                .as_deref(),
            Some("expired")
        );
        for id in &ids {
            assert_eq!(
                store.inbox_get(id).unwrap().unwrap().state,
                ItemState::Pending
            );
            assert_eq!(
                store.inbox_read_item("head", id, 999).unwrap(),
                InboxReadOutcome::HeldByUserDnd
            );
        }
        for trigger in [
            ClaimTrigger::Wake,
            ClaimTrigger::Ride,
            ClaimTrigger::UserInput,
        ] {
            assert!(matches!(
                store
                    .inbox_claim(&request(&store, &target, &ids, trigger, 999))
                    .unwrap(),
                ClaimReply::NothingClaimable
            ));
        }
        if deadline.is_some() {
            store.inbox_dnd_commit_expiries(1_000).unwrap();
        } else {
            assert!(
                store
                    .inbox_dnd_clear_for(&key, 1_000, MoveHoldOwner::Person)
                    .unwrap()
                    .cleared
            );
        }
        for id in [&peer, &room] {
            assert_eq!(
                store.inbox_get(id).unwrap().unwrap().notice.expires_at_ms,
                Some(1_030)
            );
        }
        let release = store.inbox_open_releases().unwrap().pop().unwrap();
        let ordinary = ids
            .iter()
            .filter(|id| !release.members.contains(id))
            .cloned()
            .collect::<Vec<_>>();
        let ClaimReply::Claimed(delivery) = store
            .inbox_claim(&request(
                &store,
                &target,
                &ordinary,
                ClaimTrigger::Wake,
                1_000,
            ))
            .unwrap()
        else {
            panic!("DND-passing items should deliver once the move hold ends");
        };
        let mut delivered = delivery
            .items
            .into_iter()
            .map(|item| item.item_id)
            .chain(release.members)
            .collect::<Vec<_>>();
        delivered.sort();
        let mut expected = ids.to_vec();
        expected.sort();
        assert_eq!(delivered, expected);
    }
}

#[test]
fn move_hold_expiry_and_clear_leave_other_claims_and_keep_one_paused_clock() {
    use MoveHoldOwner::{Move, Person, Restart};
    let (store, target) = fixture();
    let key = DndLayerKey::MoveHold("head".into());
    let mut notice = Notice::new("clock", Content::text("expires"), Attention::Wake);
    notice.expires_at_ms = Some(150);
    let id = store
        .inbox_insert(
            &InboxContext::core("ordinary", Attention::Wake),
            &target,
            &notice,
            &[],
            100,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    store
        .inbox_dnd_set_for(&key, None, 120, Person)
        .unwrap()
        .unwrap();
    store
        .inbox_dnd_set_for(&key, Some(200), 130, Restart)
        .unwrap()
        .unwrap();
    store
        .inbox_dnd_set_for(&key, None, 140, Move)
        .unwrap()
        .unwrap();
    assert_eq!(store.inbox_dnd_next_expiry().unwrap(), Some(200));
    assert!(store
        .inbox_dnd_commit_expiries(200)
        .unwrap()
        .ended
        .is_empty());
    assert_eq!(
        store.inbox_dnd_layers().unwrap()[0]
            .held_by
            .iter()
            .map(|c| c.claim)
            .collect::<Vec<_>>(),
        [Person, Move]
    );
    assert_eq!(
        store
            .inbox_dnd_clear_for(&key, 210, Person)
            .unwrap()
            .held_by[0]
            .claim,
        Move
    );
    assert!(store.inbox_move_hold_active(&target).unwrap());
    assert!(store
        .inbox_dnd_clear_for(&key, 300, Move)
        .unwrap()
        .held_by
        .is_empty());
    assert!(!store.inbox_move_hold_active(&target).unwrap());
    assert_eq!(
        store.inbox_get(&id).unwrap().unwrap().notice.expires_at_ms,
        Some(330)
    );
}

#[test]
fn person_wake_clears_a_restart_only_move_hold() {
    let (store, target) = fixture();
    let key = DndLayerKey::MoveHold("head".into());
    store
        .inbox_dnd_set_for(&key, Some(200), 100, MoveHoldOwner::Restart)
        .unwrap()
        .unwrap();
    assert!(store.inbox_move_hold_active(&target).unwrap());

    let change = store
        .inbox_dnd_clear_for(&key, 110, MoveHoldOwner::Person)
        .unwrap();
    assert!(change.cleared);
    assert!(change.held_by.is_empty());
    assert!(!store.inbox_move_hold_active(&target).unwrap());
}

#[test]
fn person_wake_clears_a_legacy_move_hold_without_claims() {
    let (store, target) = fixture();
    let key = DndLayerKey::MoveHold("head".into());
    store
        .inbox_dnd_set_for(&key, Some(200), 100, MoveHoldOwner::Restart)
        .unwrap()
        .unwrap();
    store
        .with_conn(|c| c.execute("DELETE FROM inbox_move_hold_claim", []))
        .unwrap();
    assert!(store.inbox_move_hold_active(&target).unwrap());

    let change = store
        .inbox_dnd_clear_for(&key, 110, MoveHoldOwner::Person)
        .unwrap();
    assert!(change.held_by.is_empty());
    assert!(!store.inbox_move_hold_active(&target).unwrap());
    assert!(change.cleared);
    assert_eq!(change.ended[0].ended_at_ms, Some(110));
}
