use super::*;
use crate::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, DndLayerKey,
    InboxClaim, InboxContext, ReleaseClaim, ReleaseClaimReply, RenderedMember,
};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use serde_json::json;

const HEAD: &str = "fixture-head";
const SESSION: &str = "ses_fixture";
const RUN: &str = "cut-run";
const CUT: i64 = 1_000_000_000;
/// Late enough for the prompt's own delay and the pause before an idle turn.
const DUE: i64 = CUT + 70_000;

fn fixture() -> (AlfonsoCoreStore, String) {
    let dir = crate::ScratchDir::new("restart-cut");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "restart-cut",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store
        .register_inbox_test_head(HEAD, "opencode2", SESSION)
        .unwrap();
    execute(
        &store,
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
            model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES('fixture-head','runner','opencode2','ses_fixture','/fixture','{}','{}','plan',1,0,0)",
    );
    started(&store, RUN, false);
    let prompt = post(&store, FAMILY, &key(SESSION, RUN), Attention::Wake, CUT);
    (store, prompt)
}

fn execute(store: &AlfonsoCoreStore, sql: &str) {
    store.with_conn(|c| c.execute(sql, [])).unwrap();
}

/// The head's durable reading: its latest run, and the prompt reserved for
/// [`RUN`].
fn started(store: &AlfonsoCoreStore, run: &str, busy: bool) {
    let observation = json!({
        "busy": busy, "latest_started_run": run,
        "restart_cuts": {"last_run": RUN, "prompted": [
            {"run_id": RUN, "reason": "runner_shutdown", "active_at_ms": CUT, "due_at_ms": CUT + 10_000},
        ]},
    });
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO runner_head_observation(agent_id,observation_json) VALUES(?1,?2)
                 ON CONFLICT(agent_id) DO UPDATE SET observation_json=excluded.observation_json",
                params![HEAD, observation.to_string()],
            )
        })
        .unwrap();
}

fn post(
    store: &AlfonsoCoreStore,
    family: &str,
    key: &str,
    attention: Attention,
    at: i64,
) -> String {
    let mut notice = Notice::new(key, Content::text(key), attention);
    let mut source = json!({});
    if starts_only_an_idle_head(family) {
        if family == FAMILY {
            notice.deliver_after_ms = Some(at as u64 + 10_000);
        }
        source = json!({"run_id": RUN, "active_at_ms": CUT, "harness": "opencode2", "native_session": SESSION});
    }
    store
        .inbox_insert(
            &InboxContext::core(family, attention).with_source(source, false),
            &InboxTarget::Head(HEAD.into()),
            &notice,
            &[],
            at,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn claim(store: &AlfonsoCoreStore, ids: &[&String], trigger: ClaimTrigger, now: i64) -> ClaimReply {
    let target = InboxTarget::Head(HEAD.into());
    store
        .inbox_claim(&InboxClaim {
            candidate_ids: ids.iter().map(|id| (*id).clone()).collect(),
            trigger,
            expected_residence_epoch: store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .epoch,
            target,
            observation: idle(),
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap()
}

fn idle() -> ActivityObservation {
    ActivityObservation {
        boot_id: "fixture".into(),
        sequence: 1,
        idle: true,
        capabilities: json!({}),
    }
}

fn claimed(reply: ClaimReply) -> Vec<String> {
    match reply {
        ClaimReply::Claimed(claimed) => claimed.items.into_iter().map(|i| i.item_id).collect(),
        other => panic!("nothing was claimed: {other:?}"),
    }
}

fn state(store: &AlfonsoCoreStore, id: &str) -> (ItemState, Option<String>) {
    let item = store.inbox_get(id).unwrap().unwrap();
    (item.state, item.retired_reason)
}

#[test]
fn an_item_that_became_ready_before_the_prompt_was_due_wakes_the_head_instead() {
    let (store, prompt) = fixture();
    let ride = post(&store, "peer_message", "ride", Attention::Ride, CUT + 1);
    let peer = post(&store, "peer_message", "peer", Attention::Wake, CUT + 2);
    let sent = claimed(claim(
        &store,
        &[&prompt, &ride, &peer],
        ClaimTrigger::Wake,
        DUE,
    ));
    assert_eq!(sent, [peer.clone(), ride]);
    // The other item is on its way now and has not started its turn yet.
    assert!(matches!(
        claim(&store, &[&prompt], ClaimTrigger::Wake, DUE + 61_000),
        ClaimReply::CoalescingUntil(_)
    ));
    assert_eq!(state(&store, &prompt).0, ItemState::Pending);
    execute(
        &store,
        "UPDATE inbox_item SET state='unconfirmed' WHERE state='in_flight'",
    );
    assert!(matches!(
        claim(&store, &[&prompt], ClaimTrigger::Wake, DUE + 61_000),
        ClaimReply::CoalescingUntil(_)
    ));
}

#[test]
fn an_item_that_only_rides_does_not_hold_the_prompt_back() {
    let (store, prompt) = fixture();
    let ride = post(&store, "peer_message", "ride", Attention::Ride, CUT + 1);
    let sent = claimed(claim(&store, &[&prompt, &ride], ClaimTrigger::Wake, DUE));
    assert_eq!(sent, [prompt, ride]);
}

#[test]
fn a_send_the_runner_still_holds_keeps_the_prompt_back_until_it_is_stuck() {
    let (store, prompt) = fixture();
    let peer = post(&store, "peer_message", "peer", Attention::Wake, CUT - 100);
    execute(
        &store,
        "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
            residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms,send_returned_at_ms)
         VALUES('inbox-held','held','head','fixture-head','wake','runner','{}',1,'runner_queue','sending',
            999999900,999999900,999999900)",
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='in_flight',attempt_id='inbox-held' WHERE item_id=?1",
                [&peer],
            )
        })
        .unwrap();
    let grace = CUT + OTHER_WAKE_GRACE_MS;
    assert_eq!(
        claim(&store, &[&prompt], ClaimTrigger::Wake, DUE),
        ClaimReply::CoalescingUntil(grace),
        "the scheduler must look again even if nothing else changes"
    );
    // The runner says it still has the send, so the head will be woken.
    execute(&store, "UPDATE inbox_attempt SET last_report_ms=1000800000");
    assert_eq!(
        claim(&store, &[&prompt], ClaimTrigger::Wake, grace),
        ClaimReply::CoalescingUntil(CUT + 800_000 + OTHER_WAKE_GRACE_MS)
    );
    let sent = claimed(claim(
        &store,
        &[&prompt],
        ClaimTrigger::Wake,
        CUT + 800_000 + OTHER_WAKE_GRACE_MS,
    ));
    assert_eq!(sent, [prompt]);
}

#[test]
fn the_prompt_goes_out_when_the_item_it_waited_for_goes_away_or_cannot_be_sent() {
    for sql in [
        "UPDATE inbox_item SET state='retired',retired_reason='withdrawn',terminal_at_ms=1 WHERE family='peer_message'",
        "INSERT INTO inbox_target_refusal(item_id,reason,code,permanent,created_at_ms)
         SELECT item_id,'invalid','invalid_item',1,1 FROM inbox_item WHERE family='peer_message'",
        "INSERT INTO inbox_claim_block(item_id,kind,created_at_ms)
         SELECT item_id,'capability',1 FROM inbox_item WHERE family='peer_message'",
    ] {
        let (store, prompt) = fixture();
        post(&store, "peer_message", "peer", Attention::Wake, CUT + 1);
        let waiting = claim(&store, &[&prompt], ClaimTrigger::Wake, DUE);
        assert!(matches!(waiting, ClaimReply::CoalescingUntil(_)), "{waiting:?}");
        execute(&store, sql);
        assert_eq!(
            claimed(claim(&store, &[&prompt], ClaimTrigger::Wake, DUE)),
            [prompt],
            "{sql}"
        );
    }
}

#[test]
fn a_newer_run_or_another_session_ends_the_prompt() {
    for newer in [true, false] {
        let (store, prompt) = fixture();
        if newer {
            started(&store, "newer", false);
        } else {
            execute(
                &store,
                "UPDATE runner_head_binding SET native_session='other-session'",
            );
        }
        assert_eq!(
            claim(&store, &[&prompt], ClaimTrigger::Wake, DUE),
            ClaimReply::NothingClaimable
        );
        assert_eq!(
            state(&store, &prompt),
            (ItemState::Retired, Some("obsolete".into())),
            "newer={newer}"
        );
    }
}

#[test]
fn a_run_that_starts_between_the_claim_and_the_send_ends_the_prompt() {
    let (store, prompt) = fixture();
    let ClaimReply::Claimed(claim) = claim(&store, &[&prompt], ClaimTrigger::Wake, DUE) else {
        panic!("the due prompt is claimable");
    };
    started(&store, "newer", true);
    let reply = store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: claim.attempt.attempt_id,
            members: vec![RenderedMember {
                item_id: prompt.clone(),
                kept: true,
                render_failed: false,
                counted_only: false,
            }],
            bytes: b"fixture".to_vec(),
            bytes_hash: "fixture".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: DUE + 1,
        })
        .unwrap();
    assert_eq!(reply, BytesReply::Abandoned);
    assert_eq!(state(&store, &prompt).0, ItemState::Retired);
}

#[test]
fn the_prompt_does_not_join_a_running_turn_or_the_persons_own_message() {
    let (store, prompt) = fixture();
    assert_eq!(
        claim(&store, &[&prompt], ClaimTrigger::UserInput, DUE),
        ClaimReply::NothingClaimable
    );
    started(&store, RUN, true);
    assert_eq!(
        claim(&store, &[&prompt], ClaimTrigger::Wake, DUE),
        ClaimReply::NothingClaimable
    );
    assert_eq!(state(&store, &prompt).0, ItemState::Pending);
}

#[test]
fn an_old_prompt_expires_but_time_on_hold_does_not_age_it() {
    let (store, prompt) = fixture();
    assert_eq!(
        claim(&store, &[&prompt], ClaimTrigger::Wake, CUT + MAX_AGE_MS + 1),
        ClaimReply::NothingClaimable
    );
    assert_eq!(
        state(&store, &prompt),
        (ItemState::Retired, Some("expired".into()))
    );

    let (store, prompt) = fixture();
    let sleep_ends = CUT + 3 * MAX_AGE_MS;
    let layer = DndLayerKey::UserAgent(HEAD.into());
    store
        .inbox_dnd_set(&layer, sleep_ends, CUT + 1)
        .unwrap()
        .unwrap();
    assert_eq!(
        claim(&store, &[&prompt], ClaimTrigger::Wake, CUT + 2 * MAX_AGE_MS),
        ClaimReply::NothingClaimable
    );
    assert_eq!(state(&store, &prompt).0, ItemState::Pending);
    let (reply, _) = release(&store, sleep_ends);
    let ReleaseClaimReply::Claimed(released) = reply else {
        panic!("the prompt must go out when the hold ends: {reply:?}");
    };
    assert_eq!(released.items[0].item_id, prompt);
}

fn release(store: &AlfonsoCoreStore, end: i64) -> (ReleaseClaimReply, usize) {
    store.inbox_dnd_commit_expiries(end).unwrap();
    let record = store.inbox_open_releases().unwrap().pop().unwrap();
    let target = InboxTarget::Head(HEAD.into());
    let reply = store
        .inbox_release_claim(&ReleaseClaim {
            release_id: record.release_id,
            expected_residence_epoch: store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .epoch,
            observation: idle(),
            now_ms: end + 60_000,
        })
        .unwrap();
    (reply, record.members.len())
}

#[test]
fn when_a_hold_ends_another_waiting_item_wakes_the_head_instead() {
    let (store, prompt) = fixture();
    let end = CUT + 3_600_000;
    store
        .inbox_dnd_set(&DndLayerKey::UserAgent(HEAD.into()), end, CUT + 1)
        .unwrap()
        .unwrap();
    let peer = post(&store, "peer_message", "peer", Attention::Wake, CUT + 2);
    let (reply, members) = release(&store, end);
    let ReleaseClaimReply::Claimed(released) = reply else {
        panic!("the peer message must go out: {reply:?}");
    };
    assert_eq!(members, 2);
    assert_eq!(released.items.len(), 1);
    assert_eq!(released.items[0].item_id, peer);
    assert_eq!(state(&store, &prompt).0, ItemState::Pending);
}

#[test]
fn withdrawing_reports_whether_the_head_ever_had_the_prompt() {
    let withdraw = |store: &AlfonsoCoreStore| {
        store
            .inbox_withdraw_restart_prompt(HEAD, SESSION, RUN, DUE)
            .unwrap()
    };
    let (store, prompt) = fixture();
    assert!(withdraw(&store));
    assert_eq!(
        state(&store, &prompt),
        (ItemState::Retired, Some("withdrawn".into()))
    );
    assert!(
        withdraw(&store),
        "a replay after a crash gives the same answer"
    );

    let (store, prompt) = fixture();
    claimed(claim(&store, &[&prompt], ClaimTrigger::Wake, DUE));
    assert!(!withdraw(&store));
    assert_eq!(state(&store, &prompt).0, ItemState::InFlight);
}

#[test]
fn a_head_that_leaves_this_computer_leaves_no_prompt_behind() {
    let (store, prompt) = fixture();
    let peer = post(&store, "peer_message", "peer", Attention::Wake, CUT + 1);
    store
        .with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            assert_eq!(retire_head(&tx, HEAD, DUE)?, 1);
            tx.commit()
        })
        .unwrap();
    assert_eq!(state(&store, &prompt).0, ItemState::Retired);
    assert_eq!(state(&store, &peer).0, ItemState::Pending);
}

#[test]
fn restart_prompt_queries_seek_their_indexes() {
    let (store, _) = fixture();
    store
        .with_read(|c| {
            for (sql, args) in [
                (HEAD_SQL, vec![HEAD]),
                (UNDER_WAY_SQL, vec![HEAD, "item"]),
                (READY_SQL, vec![HEAD, "1", FAMILY, FAMILY, "1", "1"]),
                (RESERVED_SQL, vec![FAMILY, HEAD, "key"]),
            ] {
                let plan = c
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter().all(|line| !line.starts_with("SCAN ")),
                    "{sql}: {plan:?}"
                );
            }
            Ok(())
        })
        .unwrap();
}

/// The head's last turn was blocked by a safety filter instead of cut off.
fn blocked() -> (AlfonsoCoreStore, String) {
    let (store, _) = fixture();
    assert!(store
        .inbox_withdraw_restart_prompt(HEAD, SESSION, RUN, CUT)
        .unwrap());
    execute(
        &store,
        "UPDATE runner_head_observation SET observation_json=
           '{\"busy\":false,\"latest_started_run\":\"cut-run\",\"safety_note\":{\"blocked_run\":\"cut-run\"}}'",
    );
    let note = post(
        &store,
        crate::inbox::safety_filter::FAMILY,
        &crate::inbox::safety_filter::key(SESSION, RUN),
        Attention::Wake,
        CUT,
    );
    (store, note)
}

#[test]
fn the_note_after_a_blocked_reply_wakes_an_idle_head_at_once() {
    let (store, note) = blocked();
    assert_eq!(
        claimed(claim(&store, &[&note], ClaimTrigger::Wake, CUT + 1)),
        [note]
    );
}

#[test]
fn a_waiting_message_goes_alone_and_its_turn_ends_the_note() {
    let (store, note) = blocked();
    let peer = post(&store, "peer_message", "peer", Attention::Wake, CUT + 1);
    let sent = claimed(claim(&store, &[&note, &peer], ClaimTrigger::Wake, DUE));
    assert_eq!(sent, [peer]);
    assert_eq!(state(&store, &note).0, ItemState::Pending);
    started(&store, "their-run", false);
    claim(&store, &[&note], ClaimTrigger::Wake, DUE + 1);
    assert_eq!(
        state(&store, &note),
        (ItemState::Retired, Some("obsolete".into()))
    );
}

#[test]
fn a_hold_keeps_the_note() {
    let (store, note) = blocked();
    execute(
        &store,
        "INSERT INTO inbox_dnd_interval(agent_id,started_at_ms) VALUES('fixture-head',1)",
    );
    claim(&store, &[&note], ClaimTrigger::Wake, DUE);
    assert_eq!(state(&store, &note).0, ItemState::Pending);
}

#[test]
fn a_head_goes_on_when_the_prompt_is_due_without_another_minute() {
    let (store, prompt) = fixture();
    // The end of the cut turn is read only once its program runs again.
    execute(
        &store,
        &format!(
            "UPDATE runner_head_observation SET observation_json=
               json_set(observation_json,'$.last_turn_end_ms',{})",
            CUT + 9_000
        ),
    );
    assert!(!matches!(
        claim(&store, &[&prompt], ClaimTrigger::Wake, CUT + 9_999),
        ClaimReply::Claimed(_)
    ));
    assert_eq!(
        claimed(claim(&store, &[&prompt], ClaimTrigger::Wake, CUT + 10_001)),
        [prompt]
    );
}

#[test]
fn a_message_that_waits_beside_the_due_prompt_goes_at_once() {
    let (store, prompt) = fixture();
    let peer = post(&store, "peer_message", "peer", Attention::Wake, CUT + 2);
    let claim_at = |now| claim(&store, &[&prompt, &peer], ClaimTrigger::Wake, now);
    // Before the prompt is due, the program may still go on with the turn by itself.
    assert!(matches!(
        claim_at(CUT + 9_999),
        ClaimReply::CoalescingUntil(_)
    ));
    assert_eq!(claimed(claim_at(CUT + 10_001)), [peer]);
}
