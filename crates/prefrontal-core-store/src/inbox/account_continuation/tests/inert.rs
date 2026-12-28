use super::*;
use crate::inbox::{
    ActivityObservation, AttemptPhase, BytesCommit, BytesReply, ClaimReply, ClaimTrigger,
    ClaimedInbox, DndLayerKey, InboxClaim, ReleaseClaim, ReleaseClaimReply, ReleaseState,
    RenderedMember,
};

fn live_head() -> (AlfonsoCoreStore, InboxTarget) {
    let store = fixture(SESSION);
    store.register_inbox_test_head(HEAD, "pi", SESSION).unwrap();
    (store, InboxTarget::Head(HEAD.into()))
}

fn peer(store: &AlfonsoCoreStore, name: &str, attention: Attention) -> String {
    store
        .inbox_insert(
            &InboxContext::core("peer_message", attention),
            &InboxTarget::Head(HEAD.into()),
            &Notice::new(name, Content::text(name), attention),
            &[],
            10,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn observation() -> ActivityObservation {
    ActivityObservation {
        boot_id: "fixture".into(),
        sequence: 1,
        idle: true,
        capabilities: json!({}),
    }
}

fn ordinary(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
    ids: &[String],
    trigger: ClaimTrigger,
) -> ClaimReply {
    store
        .inbox_claim(&InboxClaim {
            target: target.clone(),
            candidate_ids: ids.to_vec(),
            trigger,
            expected_residence_epoch: store.inbox_target_residence(target).unwrap().unwrap().epoch,
            observation: observation(),
            ride_only_ids: vec![],
            now_ms: 110,
        })
        .unwrap()
}

fn freeze(store: &AlfonsoCoreStore, claimed: &ClaimedInbox, kept: &[&str]) -> BytesReply {
    store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: claimed.attempt.attempt_id.clone(),
            members: claimed
                .items
                .iter()
                .filter(|item| kept.contains(&item.item_id.as_str()))
                .map(|item| RenderedMember {
                    item_id: item.item_id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes: b"fixture".to_vec(),
            bytes_hash: "fixture".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: 120,
        })
        .unwrap()
}

fn state(store: &AlfonsoCoreStore, id: &str) -> ItemState {
    store.inbox_get(id).unwrap().unwrap().state
}

#[test]
fn checked_claim_cannot_drop_the_continuation_at_selection_or_freeze() {
    let (store, target) = live_head();
    store.enable_inbox_account_gate();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE runner_head_binding SET model_json=?2 WHERE agent_id=?1",
                params![
                    HEAD,
                    json!({"provider":"fixture", "model":"selected"}).to_string()
                ],
            )
        })
        .unwrap();
    let peer = peer(&store, "peer", Attention::Wake);
    observe(&store, HEAD, &wait(CURRENT).to_string());
    let unposted = store.inbox_account_wait(&target).unwrap().unwrap();
    assert!(unposted.unposted);
    assert_eq!(
        ordinary(
            &store,
            &target,
            std::slice::from_ref(&peer),
            ClaimTrigger::Wake
        ),
        ClaimReply::NothingClaimable
    );

    let continuation = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
    let snapshot = store
        .inbox_account_wait(&target)
        .unwrap()
        .unwrap()
        .check_snapshot();
    let mut request = InboxClaim {
        target: target.clone(),
        candidate_ids: vec![peer.clone()],
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: store
            .inbox_target_residence(&target)
            .unwrap()
            .unwrap()
            .epoch,
        observation: observation(),
        ride_only_ids: Vec::new(),
        now_ms: 110,
    };
    assert_eq!(
        store
            .inbox_claim_with_account_check(&request, Some(&snapshot))
            .unwrap(),
        ClaimReply::NothingClaimable
    );
    request.candidate_ids.push(continuation.clone());
    let ClaimReply::Claimed(claimed) = store
        .inbox_claim_with_account_check(&request, Some(&snapshot))
        .unwrap()
    else {
        panic!("the current continuation and its peer should be claimable")
    };
    assert_eq!(claimed.items[0].item_id, continuation);
    let reply = store
        .inbox_commit_bytes_requiring(
            &BytesCommit {
                attempt_id: claimed.attempt.attempt_id.clone(),
                members: vec![
                    RenderedMember {
                        item_id: peer.clone(),
                        kept: true,
                        render_failed: false,
                        counted_only: false,
                    },
                    RenderedMember {
                        item_id: continuation.clone(),
                        kept: false,
                        render_failed: true,
                        counted_only: false,
                    },
                ],
                bytes: b"peer without continuation".to_vec(),
                bytes_hash: "fixture".into(),
                wire_request: json!({}),
                named_unconfirmed: Vec::new(),
                ride_only_ids: Vec::new(),
                now_ms: 111,
            },
            None,
            claimed.required_account_continuation.as_deref(),
        )
        .unwrap();
    assert_eq!(reply, BytesReply::Abandoned);
    assert_eq!(state(&store, &continuation), ItemState::Pending);
    assert_eq!(state(&store, &peer), ItemState::Pending);
    assert!(!store
        .inbox_mark_sending(&claimed.attempt.attempt_id, 112)
        .unwrap());
}

#[test]
fn checked_send_abandons_an_exempt_member_when_sleep_starts_or_ends() {
    for asleep in [false, true] {
        let (store, target) = live_head();
        store.enable_inbox_account_gate();
        let layer = DndLayerKey::AgentSelf(HEAD.into());
        if asleep {
            store.inbox_dnd_set(&layer, 1_000, 1).unwrap().unwrap();
        }
        observe(&store, HEAD, &wait(CURRENT).to_string());
        let consumed = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
        set_state(&store, &consumed, "landed", Some(ATTEMPT));
        let exempt = post(
            &store,
            HEAD,
            InboxContext::core("ask_wake", Attention::Wake),
            "question",
            CURRENT,
        );
        let wait = store.inbox_account_wait(&target).unwrap().unwrap();
        assert_eq!(wait.asleep, asleep);
        let snapshot = wait.check_snapshot();
        let request = InboxClaim {
            target: target.clone(),
            candidate_ids: vec![exempt.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .epoch,
            observation: observation(),
            ride_only_ids: Vec::new(),
            now_ms: 110,
        };
        let ClaimReply::Claimed(claimed) = store
            .inbox_claim_with_account_check(&request, Some(&snapshot))
            .unwrap()
        else {
            panic!("the exempt question can be claimed before Sleep changes")
        };
        assert_eq!(freeze(&store, &claimed, &[&exempt]), BytesReply::Ready);
        if asleep {
            store.inbox_dnd_clear(&layer, 121).unwrap();
        } else {
            store.inbox_dnd_set(&layer, 1_000, 121).unwrap().unwrap();
        }
        assert!(!store
            .inbox_mark_sending_with_account_check(
                &claimed.attempt.attempt_id,
                122,
                Some(&snapshot)
            )
            .unwrap());
        assert_eq!(
            store
                .inbox_attempt(&claimed.attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Abandoned
        );
        assert_eq!(state(&store, &exempt), ItemState::Pending);
        assert_eq!(state(&store, &consumed), ItemState::Landed);
    }
}

#[test]
fn stranded_inbox_respects_a_pending_account_check_only_until_it_is_due() {
    let (store, _) = live_head();
    store.enable_inbox_account_gate();
    let mut reading = wait(CURRENT);
    reading["account_wait_continuation"]["due_at_ms"] = json!(200);
    observe(&store, HEAD, &reading.to_string());
    let id = peer(&store, "held", Attention::Wake);
    let visible = |now| {
        store
            .diagnostics_stranded_inbox(100, now)
            .unwrap()
            .iter()
            .any(|r| r.item_id == id)
    };
    assert!(visible(100), "no pending continuation yet");
    continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
    assert!(!visible(100));
    assert!(visible(200));
    reading["account_wait_continuation"]["supply_changed_at_ms"] = json!(110);
    observe(&store, HEAD, &reading.to_string());
    assert!(visible(110), "an earlier account check became due");
}

#[test]
fn inert_pending_rows_are_not_actionable_stalls_or_claim_block_deadlines() {
    let (store, _) = live_head();
    let stale = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
    assert!(store
        .diagnostics_stranded_inbox(100, 100)
        .unwrap()
        .is_empty());
    store.with_conn(|c| c.execute(
        "INSERT INTO inbox_claim_block(item_id,kind,retry_at_ms,created_at_ms) VALUES(?1,'backoff',200000,100000)",
        [&stale],
    )).unwrap();
    assert_eq!(store.inbox_scheduler_next_action_at(110_000).unwrap(), None);
    assert!(!store
        .inbox_scheduler_has_timed_work(110_000, 200_000)
        .unwrap());
    observe(&store, HEAD, &wait(CURRENT).to_string());
    assert_eq!(store.diagnostics_stranded_inbox(100, 100).unwrap().len(), 1);
    assert_eq!(
        store.inbox_scheduler_next_action_at(110_000).unwrap(),
        Some(200_000)
    );
    assert!(store
        .inbox_scheduler_has_timed_work(110_000, 200_000)
        .unwrap());
}

#[test]
fn only_peer_is_claimed_with_inert_and_proven_superseded_rows() {
    for trigger in [ClaimTrigger::Wake, ClaimTrigger::UserInput] {
        let (store, target) = live_head();
        let inert = continuation(&store, HEAD, "contradictory-key", "old-run");
        let old = continuation(&store, HEAD, &key(SESSION, "old-run"), "old-run");
        let landed = continuation(&store, HEAD, &key(SESSION, "landed-run"), "landed-run");
        let unconfirmed = continuation(
            &store,
            HEAD,
            &key(SESSION, "unconfirmed-run"),
            "unconfirmed-run",
        );
        set_state(&store, &landed, "landed", Some(ATTEMPT));
        set_state(&store, &unconfirmed, "unconfirmed", Some(ATTEMPT));
        observe(
            &store,
            HEAD,
            &json!({"latest_started_run":"newer", "last_account_wait_run":"old-run"}).to_string(),
        );
        let peer = peer(&store, "peer", Attention::Wake);
        let ClaimReply::Claimed(claimed) = ordinary(
            &store,
            &target,
            &[old.clone(), inert.clone(), peer.clone()],
            trigger,
        ) else {
            panic!("the peer must remain claimable");
        };
        assert_eq!(claimed.items.len(), 1);
        assert_eq!(claimed.items[0].item_id, peer);
        assert_eq!(state(&store, &inert), ItemState::Pending);
        let withdrawn = store.inbox_get(&old).unwrap().unwrap();
        assert_eq!(withdrawn.state, ItemState::Retired);
        assert_eq!(withdrawn.retired_reason.as_deref(), Some("withdrawn"));
        assert_eq!(state(&store, &landed), ItemState::Landed);
        assert_eq!(state(&store, &unconfirmed), ItemState::Unconfirmed);
    }
}

#[test]
fn undecodable_observation_skips_claim_and_releases_owned_member_at_freeze() {
    let (store, target) = live_head();
    let current = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
    observe(&store, HEAD, "not-json");
    assert!(matches!(
        ordinary(&store, &target, &[current.clone()], ClaimTrigger::Wake),
        ClaimReply::NothingClaimable
    ));
    assert_eq!(state(&store, &current), ItemState::Pending);
    observe(&store, HEAD, &wait(CURRENT).to_string());
    let peer = peer(&store, "peer", Attention::Wake);
    let ClaimReply::Claimed(claimed) = ordinary(
        &store,
        &target,
        &[current.clone(), peer.clone()],
        ClaimTrigger::Wake,
    ) else {
        panic!("fixture must claim the mixed cohort");
    };
    assert_eq!(claimed.items.len(), 2);
    observe(&store, HEAD, "not-json");
    assert!(
        matches!(freeze(&store, &claimed, &[&current, &peer]), BytesReply::MembershipChanged(ids) if ids == [peer.clone()])
    );
    assert_eq!(state(&store, &current), ItemState::Pending);
    assert!(matches!(
        freeze(&store, &claimed, &[&peer]),
        BytesReply::Ready
    ));
    assert!(store
        .inbox_mark_sending(&claimed.attempt.attempt_id, 130)
        .unwrap());
}

#[test]
fn sending_cas_rejects_already_frozen_continuation_without_retiring_it() {
    let (store, target) = live_head();
    observe(&store, HEAD, &wait(CURRENT).to_string());
    let current = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
    let peer = peer(&store, "peer", Attention::Wake);
    let ClaimReply::Claimed(claimed) = ordinary(
        &store,
        &target,
        &[current.clone(), peer.clone()],
        ClaimTrigger::Wake,
    ) else {
        panic!("fixture must claim the mixed cohort");
    };
    assert!(matches!(
        freeze(&store, &claimed, &[&current, &peer]),
        BytesReply::Ready
    ));
    observe(&store, HEAD, "not-json");
    assert!(!store
        .inbox_mark_sending(&claimed.attempt.attempt_id, 130)
        .unwrap());
    assert_eq!(state(&store, &current), ItemState::Pending);
    assert_eq!(state(&store, &peer), ItemState::Pending);
    assert_eq!(
        store
            .inbox_attempt(&claimed.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Abandoned
    );
}

#[test]
fn abandonment_still_retires_continuation_for_terminal_target() {
    let (store, target) = live_head();
    observe(&store, HEAD, &wait(CURRENT).to_string());
    let current = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
    let ClaimReply::Claimed(claimed) =
        ordinary(&store, &target, &[current.clone()], ClaimTrigger::Wake)
    else {
        panic!("fixture must claim the current continuation");
    };
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=125 WHERE agent_id=?1",
                [HEAD],
            )
        })
        .unwrap();
    assert!(store
        .inbox_abandon(&claimed.attempt.attempt_id, 130)
        .unwrap());
    let item = store.inbox_get(&current).unwrap().unwrap();
    assert_eq!(item.state, ItemState::Retired);
    assert_eq!(item.retired_reason.as_deref(), Some("target_terminal"));
}

#[test]
fn release_creation_ignores_inert_wakes_and_does_not_reserve_them_with_peers() {
    for with_wake_peer in [false, true] {
        let (store, _) = live_head();
        let stale = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
        let ride = peer(&store, "ride", Attention::Ride);
        let wake = with_wake_peer.then(|| peer(&store, "wake", Attention::Wake));
        end_sleep(&store);
        let records = store.inbox_open_releases().unwrap();
        if let Some(wake) = wake {
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].members, [ride, wake]);
        } else {
            assert!(records.is_empty());
        }
        assert_eq!(state(&store, &stale), ItemState::Pending);
    }
}

fn end_sleep(store: &AlfonsoCoreStore) {
    store
        .inbox_dnd_set(&DndLayerKey::UserAgent(HEAD.into()), 100, 0)
        .unwrap()
        .unwrap();
    store.inbox_dnd_commit_expiries(100).unwrap();
}

#[test]
fn release_freeze_cannot_start_a_ride_only_turn_after_losing_the_continuation() {
    let (store, target) = live_head();
    observe(&store, HEAD, &wait(CURRENT).to_string());
    let stale = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
    let ride = peer(&store, "ride", Attention::Ride);
    end_sleep(&store);
    let record = store.inbox_open_releases().unwrap().pop().unwrap();
    let request = ReleaseClaim {
        release_id: record.release_id.clone(),
        expected_residence_epoch: store
            .inbox_target_residence(&target)
            .unwrap()
            .unwrap()
            .epoch,
        observation: observation(),
        now_ms: 110,
    };
    let ReleaseClaimReply::Claimed(claimed) = store.inbox_release_claim(&request).unwrap() else {
        panic!("the still-current wake should admit a release");
    };
    observe(&store, HEAD, "not-json");
    assert!(matches!(
        freeze(&store, &claimed, &[&stale, &ride]),
        BytesReply::Abandoned
    ));
    assert_eq!(state(&store, &ride), ItemState::Pending);
    assert_eq!(state(&store, &stale), ItemState::Pending);
    assert!(matches!(
        store.inbox_release_claim(&request).unwrap(),
        ReleaseClaimReply::Closed
    ));
}

#[test]
fn legacy_releases_preflight_frees_ride_only_and_filters_mixed_cohorts() {
    for with_wake_peer in [false, true] {
        let (store, target) = live_head();
        observe(&store, HEAD, &wait(CURRENT).to_string());
        let stale = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
        let ride = peer(&store, "ride", Attention::Ride);
        let wake = with_wake_peer.then(|| peer(&store, "wake", Attention::Wake));
        end_sleep(&store);
        let record = store.inbox_open_releases().unwrap().pop().unwrap();
        assert!(record.members.contains(&stale));
        observe(&store, HEAD, "{}");
        let filtered = store.inbox_release_preflight(&record, 110).unwrap();
        if let Some(wake) = wake {
            let filtered = filtered.unwrap();
            assert_eq!(
                filtered
                    .iter()
                    .map(|item| &item.item_id)
                    .collect::<Vec<_>>(),
                [&ride, &wake]
            );
            let claim = store
                .inbox_release_claim(&ReleaseClaim {
                    release_id: record.release_id,
                    expected_residence_epoch: store
                        .inbox_target_residence(&target)
                        .unwrap()
                        .unwrap()
                        .epoch,
                    observation: observation(),
                    now_ms: 110,
                })
                .unwrap();
            let ReleaseClaimReply::Claimed(claimed) = claim else {
                panic!("valid wake and ride remain claimable")
            };
            assert_eq!(
                claimed
                    .items
                    .iter()
                    .map(|item| &item.item_id)
                    .collect::<Vec<_>>(),
                [&wake, &ride]
            );
        } else {
            assert!(filtered.is_none());
            assert_eq!(
                store
                    .inbox_release(&record.release_id)
                    .unwrap()
                    .unwrap()
                    .state,
                ReleaseState::Closed
            );
            assert_eq!(state(&store, &ride), ItemState::Pending);
            let wake = peer(&store, "subsequent-wake", Attention::Wake);
            let ClaimReply::Claimed(claimed) = ordinary(
                &store,
                &target,
                &[ride.clone(), wake.clone()],
                ClaimTrigger::Wake,
            ) else {
                panic!("closing the record must free the ride for ordinary delivery");
            };
            assert_eq!(
                claimed
                    .items
                    .iter()
                    .map(|item| &item.item_id)
                    .collect::<Vec<_>>(),
                [&wake, &ride]
            );
        }
        assert_eq!(state(&store, &stale), ItemState::Pending);
    }
}
