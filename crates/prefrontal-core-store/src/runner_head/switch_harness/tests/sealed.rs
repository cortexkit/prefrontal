use super::*;
use crate::inbox::{
    ActivityObservation, AttemptPhase, BytesCommit, BytesReply, ClaimReply, ClaimTrigger,
    InboxClaim, InboxContext, InboxTarget, ReceiptOutcome, RenderedMember, ReturnCause,
};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;

/// A new message waits a moment for others to join it. Claims in these tests
/// come after that wait, so that only the switch can hold one back.
const SETTLED: i64 = 600_000;

fn part(first: u64, last: u64) -> SealedPart {
    SealedPart {
        store: "thalamus-harness".into(),
        locator: "chat".into(),
        incarnation: "one".into(),
        position: format!("at-{last}"),
        first,
        tag_before: first - 1,
        through: PartEnd {
            ordinal: last,
            mid: format!("m{last}"),
            tag_checkpoint: last,
        },
    }
}

fn history(last: u64) -> SealedHistory {
    SealedHistory {
        parts: vec![part(1, last)],
        fits: true,
        size: None,
        through: NewestMessage {
            mid: "newest".into(),
            source_entry: last + 5,
        },
    }
}

fn start_sealed(store: &AlfonsoCoreStore, source: &RunnerHeadBinding, harness: &str) {
    assert_eq!(
        store
            .start_sealed_runner_head_switch("app", AGENT, Some(source), harness, &model(), 10)
            .unwrap(),
        StartSwitch::Sealing
    );
    attempt(store, SwitchCall::Freeze, 11);
}

fn attempt(store: &AlfonsoCoreStore, call: SwitchCall, now: i64) {
    assert!(store
        .mark_app_runner_head_switch_call_attempted("app", call, now)
        .unwrap());
}

fn answer(store: &AlfonsoCoreStore, reply: SealedFreezeReply<'_>, now: i64) {
    assert!(store.record_sealed_freeze_reply("app", reply, now).unwrap());
}

fn insert(store: &AlfonsoCoreStore, text: &str) -> String {
    store
        .inbox_insert(
            &InboxContext::core("worker_completion", Attention::Wake).with_source(json!({}), false),
            &InboxTarget::Head(AGENT.into()),
            &Notice::new(text, Content::text(text), Attention::Wake),
            &[],
            5,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

/// Claim one item and render it, as a delivery does just before it sends.
/// `None` when the inbox doesn't hand it out.
fn ready(store: &AlfonsoCoreStore, item: &str, now: i64) -> Option<String> {
    let now = now + SETTLED;
    let target = InboxTarget::Head(AGENT.into());
    let claim = InboxClaim {
        target: target.clone(),
        candidate_ids: vec![item.into()],
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: store
            .inbox_target_residence(&target)
            .unwrap()
            .unwrap()
            .epoch,
        observation: ActivityObservation {
            boot_id: "boot".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        ride_only_ids: vec![],
        now_ms: now,
    };
    let ClaimReply::Claimed(claimed) = store.inbox_claim(&claim).unwrap() else {
        return None;
    };
    let id = claimed.attempt.attempt_id.clone();
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: id.clone(),
                members: vec![RenderedMember {
                    item_id: item.into(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                }],
                bytes: b"notice".to_vec(),
                bytes_hash: "hash".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap(),
        BytesReply::Ready
    );
    Some(id)
}

fn state(store: &AlfonsoCoreStore, item: &str) -> ItemState {
    store.inbox_get(item).unwrap().unwrap().state
}

fn deliver(store: &AlfonsoCoreStore, item: &str, now: i64) {
    let id = ready(store, item, now).expect("the inbox hands the message out");
    let now = now + SETTLED;
    assert!(store.inbox_mark_sending(&id, now).unwrap());
    store
        .inbox_receipt(&id, &ReceiptOutcome::Landed, now)
        .unwrap();
    store.inbox_mark_send_returned(&id, now).unwrap();
}

#[test]
fn messages_wait_from_the_first_moment_of_a_switch() {
    let (_dir, store, source) = fixture();
    start_sealed(&store, &source, "claude-code");
    answer(
        &store,
        SealedFreezeReply::Sealing {
            done: 10,
            total: 30,
        },
        12,
    );
    let during = insert(&store, "during");
    assert!(ready(&store, &during, 13).is_none());
    assert_eq!(state(&store, &during), ItemState::Pending);
    assert!(!store.mark_runner_head_switch_drained("app", 14).unwrap());

    answer(&store, SealedFreezeReply::Busy(None), 15);
    let progress = app(&store);
    assert!(held(&store));
    assert_eq!(progress.step, SwitchStep::Hold);
    assert_eq!(progress.steps[&SwitchStep::Seal], SwitchStepState::Done);
    assert_eq!(progress.progress, None);

    // The end of the paused turn left more to seal. The count shows again, and the
    // messages still wait.
    let (done, total) = (3, 40);
    answer(&store, SealedFreezeReply::Sealing { done, total }, 15);
    let progress = app(&store);
    assert!(held(&store));
    assert_eq!(progress.step, SwitchStep::Seal);
    assert_eq!(progress.steps[&SwitchStep::Seal], SwitchStepState::Running);
    assert_eq!(progress.steps[&SwitchStep::Hold], SwitchStepState::Pending);
    let shown = progress.progress.unwrap();
    assert_eq!((&shown["done"], &shown["total"]), (&json!(3), &json!(40)));
    answer(&store, SealedFreezeReply::Busy(None), 15);
    assert_eq!(app(&store).step, SwitchStep::Hold);
    let after = insert(&store, "after");
    assert!(ready(&store, &after, 16).is_none());
    assert_eq!(state(&store, &after), ItemState::Pending);
}

/// The two ways a delivery can meet the moment of freezing: rendered but not
/// sent yet, and sent but refused because the runner froze first.
#[test]
fn a_message_that_crosses_the_freeze_arrives_exactly_once() {
    for refused_by_the_runner in [false, true] {
        let (_dir, store, source) = fixture();
        let item = insert(&store, "crossing");
        let first = ready(&store, &item, 9).unwrap();
        if refused_by_the_runner {
            assert!(store.inbox_mark_sending(&first, 9).unwrap());
        }
        start_sealed(&store, &source, "claude-code");
        if refused_by_the_runner {
            answer(&store, SealedFreezeReply::Frozen(Some(&history(5))), 14);
            assert!(!store.mark_runner_head_switch_drained("app", 15).unwrap());
            store
                .inbox_receipt(&first, &ReceiptOutcome::Unsent(ReturnCause::Unblocked), 16)
                .unwrap();
            store.inbox_mark_send_returned(&first, 16).unwrap();
        } else {
            answer(&store, SealedFreezeReply::Frozen(Some(&history(5))), 14);
            assert!(!store.inbox_mark_sending(&first, 15).unwrap());
            assert_eq!(
                store.inbox_attempt(&first).unwrap().unwrap().phase,
                AttemptPhase::Abandoned
            );
        }
        assert!(store.mark_runner_head_switch_drained("app", 17).unwrap());
        assert_eq!(state(&store, &item), ItemState::Pending);
        assert!(ready(&store, &item, 18).is_none());

        assert_eq!(
            store
                .cancel_app_runner_head_switch("app", "cancel", 19)
                .unwrap(),
            AppSwitchCancel::Started
        );
        assert!(store.abort_runner_head_switch("app", 20).unwrap());
        deliver(&store, &item, 21);
        assert_eq!(state(&store, &item), ItemState::Landed);
        assert!(ready(&store, &item, 22).is_none());
    }
}

/// Whoever needs the residence for itself sees the switch from its start.
#[test]
fn a_switch_that_still_seals_blocks_other_moves_of_the_agent() {
    let (_dir, store, source) = fixture();
    start_sealed(&store, &source, "claude-code");
    assert!(store.runner_head_switch_open(AGENT).unwrap());
    assert!(matches!(
        begin_move(&store),
        PrepareSource::Busy("harness_switch")
    ));
    assert!(store
        .entorhinal_head_has_local_owner(AGENT, "x", "x")
        .unwrap());
    assert_eq!(
        store
            .start_app_runner_head_switch("other", AGENT, Some(&source), "broca", &model(), 12)
            .unwrap(),
        StartSwitch::Busy(Some("app".into()))
    );
}

#[test]
fn only_a_count_above_every_earlier_one_renews_the_sealing_hour() {
    let (_dir, store, source) = fixture();
    start_sealed(&store, &source, "claude-code");
    let mut deadline = 0;
    for (now, done, total, grew) in [
        (100, 0, 30, true),
        (200, 0, 40, false),
        (300, 5, 40, true),
        (400, 3, 40, false),
        (500, 5, 40, false),
        (600, 6, 40, true),
    ] {
        answer(&store, SealedFreezeReply::Sealing { done, total }, now);
        if grew {
            deadline = now + HOUR;
        }
        let app = app(&store);
        assert_eq!(app.seal_stall_deadline_ms, Some(deadline), "at {now}");
        assert_eq!(app.progress, Some(json!({"done": done, "total": total})));
    }
}

#[test]
fn a_freeze_answer_after_a_cancel_is_kept_and_the_hold_ends_with_the_switch() {
    let (_dir, store, source) = fixture();
    start_sealed(&store, &source, "claude-code");
    assert_eq!(
        store
            .cancel_app_runner_head_switch("app", "cancel", 12)
            .unwrap(),
        AppSwitchCancel::Started
    );
    answer(&store, SealedFreezeReply::Frozen(Some(&history(5))), 13);
    let progress = app(&store);
    assert_eq!(progress.step, SwitchStep::Seal);
    assert_eq!(progress.call_replies[&SwitchCall::Freeze], json!("Frozen"));
    assert!(held(&store));
    assert!(store.abort_runner_head_switch("app", 14).unwrap());
    assert!(!held(&store));
}

/// Sealed and copy switches cannot enter each other's steps. Skipping a summary
/// requires a sealed freeze, though the source need not know the request fits.
#[test]
fn each_kind_of_switch_keeps_to_its_own_steps() {
    let go = |store: &AlfonsoCoreStore, from, to| {
        store
            .set_app_runner_head_switch_step("app", from, to, SwitchStepState::Running, None, 20)
            .unwrap()
    };
    let (_dir, store, source) = fixture();
    start_app(&store, &source, "claude-code");
    assert!(!store.skip_sealed_switch_summary("app", 11).unwrap());
    assert!(go(&store, SwitchStep::Hold, SwitchStep::WrapUp));
    assert!(!go(&store, SwitchStep::WrapUp, SwitchStep::Export));

    let (_dir, store, source) = fixture();
    start_sealed(&store, &source, "claude-code");
    assert!(!go(&store, SwitchStep::Seal, SwitchStep::Hold));
    assert!(!store.skip_sealed_switch_summary("app", 11).unwrap());
    let unfit = SealedHistory {
        fits: false,
        ..history(5)
    };
    answer(&store, SealedFreezeReply::Frozen(Some(&unfit)), 12);
    assert!(go(&store, SwitchStep::Hold, SwitchStep::WrapUp));
    assert!(!go(&store, SwitchStep::WrapUp, SwitchStep::Translate));
    assert!(go(&store, SwitchStep::WrapUp, SwitchStep::Export));
}

/// A sealed switch whose summary is done, so that its source is asked again.
fn start_export(store: &AlfonsoCoreStore, source: &RunnerHeadBinding) -> SealedHistory {
    start_sealed(store, source, "claude-code");
    let first = SealedHistory {
        fits: false,
        ..history(5)
    };
    answer(store, SealedFreezeReply::Frozen(Some(&first)), 12);
    for (from, to) in [
        (SwitchStep::Hold, SwitchStep::WrapUp),
        (SwitchStep::WrapUp, SwitchStep::Export),
    ] {
        assert!(store
            .set_app_runner_head_switch_step("app", from, to, SwitchStepState::Running, None, 13)
            .unwrap());
    }
    first
}

fn sealed(store: &AlfonsoCoreStore) -> Option<SealedHistory> {
    let row = store.app_runner_head_switch("app").unwrap().unwrap();
    row.sealed
}

/// The package and the list sent with its import have to name the same border.
#[test]
fn a_later_border_replaces_the_first_only_going_forward_and_before_an_export() {
    let later = history(9);
    let again = |store: &AlfonsoCoreStore| {
        store
            .record_sealed_freeze_again_reply("app", SealedFreezeReply::Frozen(Some(&later)), 20)
            .unwrap()
    };
    for case in ["not asked", "forward", "cancelled", "exported"] {
        let (_dir, store, source) = fixture();
        let first = start_export(&store, &source);
        if case != "not asked" {
            attempt(&store, SwitchCall::FreezeAgain, 14);
        }
        if case == "exported" {
            attempt(&store, SwitchCall::Export, 15);
        }
        if case == "cancelled" {
            store
                .cancel_app_runner_head_switch("app", "cancel", 15)
                .unwrap();
        }
        assert_eq!(again(&store), matches!(case, "forward" | "cancelled"));
        let kept = if case == "forward" { &later } else { &first };
        assert_eq!(sealed(&store).as_ref(), Some(kept), "{case}");
        // A cleanup needs the receipt also when the list came too late.
        assert_eq!(
            app(&store).call_replies.get(&SwitchCall::FreezeAgain),
            matches!(case, "forward" | "cancelled").then_some(&json!("Frozen")),
            "{case}"
        );
    }
}

#[test]
fn sealing_again_shows_the_apps_nothing_and_ends_with_the_export_step() {
    let (_dir, store, source) = fixture();
    let first = start_export(&store, &source);
    attempt(&store, SwitchCall::FreezeAgain, 14);
    let before = app(&store).steps;
    for (now, done) in [(100, 6), (200, 6), (300, 5)] {
        let reply = SealedFreezeReply::Sealing { done, total: 9 };
        assert!(store
            .record_sealed_freeze_again_reply("app", reply, now)
            .unwrap());
        let app = app(&store);
        assert_eq!(app.seal_stall_deadline_ms, Some(100 + HOUR));
        assert_eq!((app.progress, app.steps), (None, before.clone()));
        assert_eq!(app.call_replies[&SwitchCall::FreezeAgain], Value::Null);
    }
    assert!(store
        .record_sealed_freeze_again_reply("app", SealedFreezeReply::Frozen(None), 400)
        .unwrap());
    assert_eq!(sealed(&store), Some(first));
    assert_eq!(
        app(&store).call_replies[&SwitchCall::FreezeAgain],
        json!("Unsealed")
    );
    assert!(store
        .set_app_runner_head_switch_step(
            "app",
            SwitchStep::Export,
            SwitchStep::Import,
            SwitchStepState::Running,
            None,
            500
        )
        .unwrap());
    assert_eq!(app(&store).seal_stall_deadline_ms, None);
}

#[test]
fn a_copy_switch_is_stored_as_before_sealed_history() {
    let (_dir, store, source) = fixture();
    start_app(&store, &source, "claude-code");
    assert!(held(&store));
    type Stored = (String, String, String, String, String, Option<String>);
    let row: Stored = store
        .with_read(|c| {
            c.query_row(
                "SELECT step,step_states_json,attempted_calls_json,call_replies_json,history,sealed_json
                 FROM runner_head_harness_switch",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
        })
        .unwrap();
    assert_eq!(
        row,
        (
            "hold".into(),
            r#"{"hold":"pending","wrap_up":"pending","translate":"pending","check":"pending","code_history":"pending","move_memory":"pending","first_view":"pending","start":"pending"}"#.into(),
            "[]".into(),
            "{}".into(),
            "copy".into(),
            None,
        )
    );
}

fn thawed_unsealed(store: &AlfonsoCoreStore, source: &RunnerHeadBinding, harness: &str) {
    start_sealed(store, source, harness);
    answer(store, SealedFreezeReply::Frozen(None), 12);
    attempt(store, SwitchCall::AbortSource, 13);
}

#[test]
fn an_unsealable_chat_restarts_as_a_copy_once_and_only_after_the_thaw() {
    let (_dir, store, source) = fixture();
    thawed_unsealed(&store, &source, "claude-code");
    assert!(!store.restart_sealed_switch_as_copy("app", 14).unwrap());
    assert!(store
        .record_app_runner_head_switch_call_reply("app", SwitchCall::AbortSource, &json!(true), 15)
        .unwrap());
    assert!(store.restart_sealed_switch_as_copy("app", 16).unwrap());
    let row = store.app_runner_head_switch("app").unwrap().unwrap();
    assert_eq!((row.history, row.sealed), (SwitchHistory::Copy, None));
    let progress = row.app.unwrap();
    assert_eq!(progress.step, SwitchStep::Hold);
    assert_eq!(
        progress.steps.keys().copied().collect::<Vec<_>>(),
        app_switch_steps("claude-code").collect::<Vec<_>>()
    );
    // The copy's own thaw must not be taken for done.
    assert!(progress.call_replies.is_empty() && progress.attempted_calls.is_empty());
    assert!(held(&store));
    assert!(!store.restart_sealed_switch_as_copy("app", 17).unwrap());
}

/// Commit a switch of the current binding straight in the table. The driver's
/// tests run the whole path; these tests need only its result.
fn committed(store: &AlfonsoCoreStore, id: &str, epoch: i64, from: &str, sealed: Option<Value>) {
    let mut source = store.runner_head_binding(AGENT).unwrap().unwrap();
    source.native_session = from.into();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
                    target_harness,target_model_json,phase,state,history,sealed_json)
                 VALUES(?1,?2,?3,?4,'claude-code','{}','committed','done',?5,?6)",
                params![
                    id,
                    AGENT,
                    serde_json::to_string(&source).unwrap(),
                    epoch,
                    if sealed.is_some() { "sealed" } else { "copy" },
                    sealed.map(|sealed| sealed.to_string())
                ],
            )
        })
        .unwrap();
}

#[test]
fn the_newest_committed_sealed_switch_names_the_parts_and_every_switch_a_left_session() {
    let (_dir, store, source) = fixture();
    let left = |store: &AlfonsoCoreStore| {
        store
            .runner_head_left_sessions(AGENT)
            .unwrap()
            .into_iter()
            .map(|binding| binding.native_session)
            .collect::<Vec<_>>()
    };
    assert_eq!(store.runner_head_sealed_parts(AGENT).unwrap(), None);
    assert!(left(&store).is_empty());
    committed(&store, "third", 7, "ses_c", Some(json!(history(20))));
    committed(&store, "first", 2, "ses_a", None);
    committed(&store, "second", 4, "ses_b", Some(json!(history(10))));
    assert_eq!(
        store.runner_head_sealed_parts(AGENT).unwrap(),
        Some(history(20).parts)
    );
    assert_eq!(left(&store), ["ses_a", "ses_b", "ses_c"]);

    // An open or stopped sealed switch changes neither.
    start_sealed(&store, &source, "claude-code");
    answer(&store, SealedFreezeReply::Frozen(Some(&history(90))), 12);
    assert_eq!(
        store.runner_head_sealed_parts(AGENT).unwrap(),
        Some(history(20).parts)
    );
    assert_eq!(left(&store).len(), 3);
}

#[test]
fn a_committed_sealed_switch_without_its_list_is_an_error_not_no_parts() {
    let (_dir, store, _source) = fixture();
    committed(&store, "sealed", 2, "ses_a", Some(Value::Null));
    assert!(store.runner_head_sealed_parts(AGENT).is_err());
    store
        .with_board_write_for_test(|c| {
            c.execute("UPDATE runner_head_harness_switch SET sealed_json=NULL", [])
        })
        .unwrap();
    assert!(store.runner_head_sealed_parts(AGENT).is_err());
}

/// The last guard against a copy that lacks the older messages: it holds
/// whatever the caller decided.
#[test]
fn a_chat_that_depends_on_its_parts_is_never_copied() {
    for refused_by_its_runner in [false, true] {
        let (_dir, store, source) = fixture();
        if refused_by_its_runner {
            start_app(&store, &source, "claude-code");
            attempt(&store, SwitchCall::Freeze, 11);
            assert!(store
                .begin_app_runner_head_switch_owner_abort(
                    "app",
                    SwitchStep::Hold,
                    SwitchStopCode::OwnerRefused,
                    "refused",
                    &json!({"code": "sealed_history_required"}),
                    Some(SwitchCall::Freeze),
                    false,
                    12,
                )
                .unwrap());
            assert!(store.abort_runner_head_switch("app", 13).unwrap());
        } else {
            committed(&store, "sealed", 2, "ses_a", Some(json!(history(5))));
        }
        assert!(store.runner_head_chat_depends_on_parts(&source).unwrap());
        assert_eq!(
            store
                .start_app_runner_head_switch(
                    "copy",
                    AGENT,
                    Some(&source),
                    "claude-code",
                    &model(),
                    20
                )
                .unwrap(),
            StartSwitch::DependsOnParts
        );
        assert!(!held(&store) && !store.runner_head_switch_open(AGENT).unwrap());

        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE runner_head_harness_switch SET switch_id='earlier' WHERE switch_id='app'",
                    [],
                )
            })
            .unwrap();
        thawed_unsealed(&store, &source, "claude-code");
        assert!(store
            .record_app_runner_head_switch_call_reply(
                "app",
                SwitchCall::AbortSource,
                &json!(true),
                21
            )
            .unwrap());
        assert!(!store.sealed_switch_can_become_copy("app").unwrap());
        assert!(!store.restart_sealed_switch_as_copy("app", 22).unwrap());
    }
}

/// Nothing of the chat was closed when it switched, so it left no message behind.
#[test]
fn a_chat_that_moved_without_parts_can_be_copied_and_moved_until_its_first_part() {
    let empty = SealedHistory {
        parts: vec![],
        ..history(5)
    };
    let (_dir, store, source) = fixture();
    committed(&store, "whole", 2, "ses_a", Some(json!(empty)));
    assert_eq!(store.runner_head_sealed_parts(AGENT).unwrap(), Some(vec![]));
    assert!(!store.runner_head_chat_depends_on_parts(&source).unwrap());
    assert!(!store
        .agent_move_leaves_messages_behind(AGENT, false)
        .unwrap());
    assert!(!matches!(begin_move(&store), PrepareSource::SealedHistory));

    // A source that can't seal the chat this time still leaves the copy.
    let (_dir, store, source) = fixture();
    committed(&store, "whole", 2, "ses_a", Some(json!(empty)));
    thawed_unsealed(&store, &source, "claude-code");
    assert!(store.sealed_switch_can_become_copy("app").unwrap());

    let (_dir, store, source) = fixture();
    committed(&store, "whole", 2, "ses_a", Some(json!(empty)));
    start_app(&store, &source, "claude-code");

    let (_dir, store, source) = fixture();
    committed(&store, "whole", 2, "ses_a", Some(json!(empty)));
    committed(&store, "parts", 3, "ses_b", Some(json!(history(5))));
    assert!(store.runner_head_chat_depends_on_parts(&source).unwrap());
    assert!(matches!(begin_move(&store), PrepareSource::SealedHistory));
}

#[test]
fn only_a_sealed_switch_can_go_to_pi() {
    let (_dir, store, source) = fixture();
    let copy = store
        .start_app_runner_head_switch("app", AGENT, Some(&source), "pi", &model(), 10)
        .unwrap_err();
    assert!(
        format!("{copy:?}").contains("CHECK constraint failed"),
        "{copy:?}"
    );
    thawed_unsealed(&store, &source, "pi");
    assert!(store
        .record_app_runner_head_switch_call_reply("app", SwitchCall::AbortSource, &json!(true), 14)
        .unwrap());
    assert!(!store.sealed_switch_can_become_copy("app").unwrap());
    assert!(!store.restart_sealed_switch_as_copy("app", 15).unwrap());
}

/// Without a move list there is no memory to move, so its steps leave the list
/// and no plan may bring a compaction provider. With one, nothing is skipped.
#[test]
fn a_chat_imported_without_a_list_skips_its_memory_and_takes_no_compaction_provider() {
    let list = json!({"id": "list", "messages": 1, "bytes": 1, "sha256": "sum"});
    for list in [Some(list), None] {
        let with_list = list.is_some();
        let (_dir, store, source) = fixture();
        start_sealed(&store, &source, "claude-code");
        answer(&store, SealedFreezeReply::Frozen(Some(&history(5))), 12);
        assert!(store.mark_runner_head_switch_drained("app", 13).unwrap());
        attempt(&store, SwitchCall::Import, 13);
        let mut import = json!({"session_id_new": "new", "session_ref_new": "ref"});
        if let Some(list) = list {
            import["list"] = list;
        }
        assert!(store
            .record_app_runner_head_switch_call_reply("app", SwitchCall::Import, &import, 13)
            .unwrap());
        let row = store.runner_head_switch("app").unwrap().unwrap();
        assert_eq!(row.imported_without_list(), !with_list);
        let mut target = destination(&source, "claude-code", "thalamus-harness");
        assert!(store.stage_runner_head_switch("app", &target, 14).unwrap());
        assert_eq!(
            store
                .enter_app_runner_head_switch_postpoint("app", 15)
                .unwrap(),
            AppSwitchPostpoint::Entered
        );
        let steps = app(&store).steps;
        for memory in [SwitchStep::MoveMemory, SwitchStep::FirstView] {
            assert_eq!(steps.contains_key(&memory), with_list, "{memory:?}");
        }
        assert_eq!(steps[&SwitchStep::Check], SwitchStepState::Done);
        assert_eq!(steps[&SwitchStep::CodeHistory], SwitchStepState::Running);
        for (step, allowed) in [
            (SwitchStep::Start, !with_list),
            (SwitchStep::MoveMemory, with_list),
        ] {
            assert_eq!(
                store
                    .set_app_runner_head_switch_step(
                        "app",
                        SwitchStep::CodeHistory,
                        step,
                        SwitchStepState::Running,
                        None,
                        16
                    )
                    .unwrap(),
                allowed,
                "{step:?}"
            );
        }

        target.plan_identity = "new-plan".into();
        target.plan = json!({"compaction_item": {"provider": "magic-context"}});
        assert_eq!(
            store
                .pin_runner_head_switch_route_plan("app", &target, None)
                .unwrap(),
            if with_list {
                PlanPin::Pinned
            } else {
                PlanPin::MemoryLeftBehind
            }
        );
        target.plan = json!({});
        assert_eq!(
            store
                .pin_runner_head_switch_route_plan("app", &target, None)
                .unwrap(),
            if with_list {
                PlanPin::SwitchChanged
            } else {
                PlanPin::Pinned
            }
        );
    }
}

#[test]
fn a_sealed_switch_finishes_only_with_its_list_and_after_the_old_session_was_left() {
    for missing in ["list", "leave", "nothing"] {
        let (_dir, store, source) = fixture();
        start_sealed(&store, &source, "claude-code");
        answer(&store, SealedFreezeReply::Frozen(Some(&history(5))), 12);
        assert!(store.mark_runner_head_switch_drained("app", 13).unwrap());
        let mut target = destination(&source, "claude-code", "thalamus-harness");
        assert!(store.stage_runner_head_switch("app", &target, 14).unwrap());
        assert_eq!(
            store
                .enter_app_runner_head_switch_postpoint("app", 15)
                .unwrap(),
            AppSwitchPostpoint::Entered
        );
        target.plan_identity = "new-plan".into();
        target.plan = json!({});
        assert!(store.pin_runner_head_switch_plan("app", &target).unwrap());
        assert!(store.authorize_runner_head_switch_start("app").unwrap());
        assert!(store
            .record_runner_head_switch_host_start("app", &json!({}), 16)
            .unwrap());
        assert!(store.confirm_runner_head_switch_adopted("app", 17).unwrap());
        attempt(&store, SwitchCall::Leave, 18);
        if missing != "leave" {
            assert!(store
                .record_app_runner_head_switch_call_reply(
                    "app",
                    SwitchCall::Leave,
                    &json!(true),
                    19
                )
                .unwrap());
        }
        if missing == "list" {
            store
                .with_board_write_for_test(|c| {
                    c.execute("UPDATE runner_head_harness_switch SET sealed_json=NULL", [])
                })
                .unwrap();
        }
        let finished = missing == "nothing";
        assert_eq!(
            store.finish_runner_head_switch("app", 20).unwrap(),
            finished,
            "{missing}"
        );
        assert_eq!(held(&store), !finished);
        if finished {
            assert_eq!(app(&store).step, SwitchStep::Leave);
            assert_eq!(app(&store).steps[&SwitchStep::Leave], SwitchStepState::Done);
        }
    }
}

/// Every retention pass, run a century later, and every statement in the
/// workspace that could delete a switch row.
#[test]
fn no_cleanup_deletes_the_committed_switches_of_an_existing_agent() {
    let (_dir, store, _source) = fixture();
    committed(&store, "copied", 2, "ses_a", None);
    committed(&store, "sealed", 3, "ses_b", Some(json!(history(5))));
    store
        .with_conn(|c| {
            c.execute_batch(
                "CREATE TEMP TRIGGER keep_switches BEFORE DELETE ON main.runner_head_harness_switch
                 BEGIN SELECT RAISE(ABORT, 'a cleanup deleted a harness switch'); END",
            )
        })
        .unwrap();
    let now = 100 * 365 * 24 * HOUR;
    store.sweep_relay_results(now).unwrap();
    store.expire_user_notices(now).unwrap();
    store.delete_expired_user_notices(now).unwrap();
    store.prune_user_notice_summary_pushes(now).unwrap();
    store.prune_digest_delivered_events(now).unwrap();
    store.prune_reply_receipts(now).unwrap();
    store.prune_settled_peer_messages(now, 100).unwrap();
    store.prune_removed_session_scopes(now, 100).unwrap();
    store.inbox_sweep_attempts(now).unwrap();
    store.prune_inbox_sent_copies(now).unwrap();
    store.prune_inbox_finished_items(now).unwrap();
    store.prune_inbox_receipts(now).unwrap();
    store.prune_awaited_work(now, 100).unwrap();
    store.prune_room_hub_requests(now).unwrap();
    store.prune_terminal_consults(now, 100).unwrap();
    store.prune_attribution_facts(now).unwrap();
    store.routing_report_prune(now).unwrap();
    store.prune_phone_messages(now).unwrap();
    store.prune_settled_ephemeral_sessions(now).unwrap();
    store.prune_spent_room_mandatory_posts(now).unwrap();
    store.prune_spent_room_hub_recipients(now).unwrap();
    store.prune_legacy_core_provider_absences(now).unwrap();
    store.prune_agent_sidekick_work(now, 100).unwrap();
    store.prune_agent_work_sessions(now, 100).unwrap();
    store.prune_ended_head_reader_leases(now, 100).unwrap();
    store.prune_unowned_stall_rows(now).unwrap();
    store.prune_observe_runs(now, 100).unwrap();
    store.sweep_abandoned_agent_moves(now).unwrap();
    store.enqueue_terminal_runner_cleanup(now).unwrap();
    store.enqueue_abandoned_switch_source_releases(now).unwrap();
    while !store.sweep_runner_head_orphan_chunk().unwrap() {}
    assert_eq!(store.runner_head_left_sessions(AGENT).unwrap().len(), 2);
    assert_eq!(
        store.runner_head_sealed_parts(AGENT).unwrap(),
        Some(history(5).parts)
    );

    let mut deletes = Vec::new();
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut folders = vec![crates];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                if !matches!(name.as_str(), "tests" | "target" | "runtime_tests") {
                    folders.push(path);
                }
            } else if name.ends_with(".rs") && !name.ends_with("tests.rs") {
                let source = std::fs::read_to_string(&path).unwrap();
                // A statement can name the table itself or get it from a list
                // in the same file or, for a move between computers, next to it.
                let builds_deletes = source.contains("DELETE FROM {")
                    || source.contains("DELETE FROM \\\"{")
                    || path
                        .components()
                        .any(|part| part.as_os_str() == "agent_move");
                if source.contains("DELETE FROM runner_head_harness_switch")
                    || (builds_deletes && source.contains("\"runner_head_harness_switch\""))
                {
                    deletes.push(path);
                }
            }
        }
    }
    assert!(deletes.is_empty(), "{deletes:?}");
}
