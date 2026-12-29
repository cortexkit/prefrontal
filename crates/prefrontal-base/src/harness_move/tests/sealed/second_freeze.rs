//! The source is asked for the border once more after the summary, because only
//! that moves the messages the summary closed into sealed parts.

use std::time::Duration;

use prefrontal_core_store::runner_head::switch_harness::app::{
    SwitchCall, SwitchState, SwitchStep, SwitchStopCode,
};
use serde_json::json;

use super::{
    checks::part,
    world::{refused, Rig, Stop, FIRST},
};
use crate::harness_move::ports::{Answer, CallFailure, NewestMessage, SealedFreeze, SealedHistory};

const ID: &str = "switch";
const THALAMUS: &str = "thalamus-harness";

/// A chat of ten messages with two closed ones, too long for the new model. The
/// summary closes messages 3 to 7 as well.
fn long_chat() -> Rig {
    let rig = Rig::new();
    rig.world.state().size = 5_000;
    rig.world.state().in_use = 8;
    rig
}

impl Rig {
    /// The calls that decide what the package holds, in their order.
    fn border_calls(&self) -> Vec<String> {
        let mut calls = self.world.state().calls.clone();
        calls.retain(|call| {
            matches!(
                call.as_str(),
                "freeze" | "wrap_up" | "freeze_again" | "export"
            )
        });
        calls.dedup();
        calls
    }

    fn asked_again(&self) -> usize {
        let state = self.world.state();
        let again = state.calls.iter().filter(|call| *call == "freeze_again");
        again.count()
    }

    /// The new chat has every message, and its sealed ones end at `border`.
    fn assert_moved_with_border(&self, border: u64) {
        let row = self.row(ID);
        assert_eq!(row.state, SwitchState::Done);
        let session = row.destination.unwrap().native_session;
        self.assert_running_only(&session);
        let chat = self.world.state().chats[&session].clone();
        chat.assert_whole(10);
        assert_eq!(chat.parts, [part(THALAMUS, 1, border)]);
        assert_eq!(row.sealed.unwrap().parts, chat.parts);
    }
}

#[tokio::test(start_paused = true)]
async fn the_summary_moves_the_border_before_the_export() {
    for target in ["broca", "claude-code", "pi"] {
        let rig = long_chat();
        rig.switch(ID, target).await;
        assert_eq!(
            rig.border_calls(),
            ["freeze", "wrap_up", "freeze_again", "export"]
        );
        assert_eq!(rig.asked_again(), 1);
        rig.assert_moved_with_border(7);
    }
}

#[tokio::test(start_paused = true)]
async fn without_a_summary_the_source_is_asked_once() {
    let rig = Rig::new();
    rig.switch(ID, "claude-code").await;
    assert_eq!(rig.border_calls(), ["freeze", "export"]);
    rig.assert_moved_with_border(7);
}

/// An older runner may not know the repeat. Without it the switch only carries
/// more open messages.
#[tokio::test(start_paused = true)]
async fn a_source_that_does_not_move_the_border_keeps_the_first_one() {
    for case in ["known refusal", "unknown refusal", "unsealed"] {
        let rig = long_chat();
        rig.world.state().polls_again = Box::new(move |_| {
            Some(match case {
                "known refusal" => Ok(Answer::Refused(refused("harness_move_key_reused"))),
                "unknown refusal" => Err(CallFailure::OwnerRefused {
                    code: "future_owner_error".into(),
                    message: "refused".into(),
                }),
                _ => Ok(Answer::Accepted(SealedFreeze::Frozen {
                    history: None,
                    formats: None,
                })),
            })
        });
        rig.switch(ID, "claude-code").await;
        assert_eq!(rig.asked_again(), 1, "{case}");
        rig.assert_moved_with_border(2);
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_connection_is_never_taken_for_a_refusal() {
    let rig = long_chat();
    rig.world.state().polls_again = Box::new(|poll| {
        (poll < 3).then(|| Err(CallFailure::transport("timeout", "no answer", poll == 0)))
    });
    rig.switch(ID, "claude-code").await;
    assert_eq!(rig.asked_again(), 4);
    rig.assert_moved_with_border(7);
}

#[tokio::test(start_paused = true)]
async fn a_second_list_that_does_not_match_stops_the_switch() {
    let rig = long_chat();
    rig.world.state().polls_again = Box::new(|_| {
        Some(Ok(Answer::Accepted(SealedFreeze::Frozen {
            history: Some(SealedHistory {
                parts: vec![part(THALAMUS, 2, 7)],
                fits: true,
                size: None,
                through: NewestMessage {
                    mid: "m10".into(),
                    source_entry: 10,
                },
            }),
            formats: None,
        })))
    });
    rig.switch(ID, "claude-code").await;
    let detail = rig.assert_stopped_at(FIRST, SwitchStopCode::SealedHistoryMismatch);
    assert_eq!(detail, json!({"reason": "message_numbers_broken"}));
    assert_eq!(rig.asked_again(), 1);
    assert!(!rig.made("export"));
    assert_eq!(
        rig.row(ID).sealed.unwrap().parts,
        [part(THALAMUS, 1, 2)],
        "a list that failed its check is never saved"
    );
}

/// The driver dies at the second freeze, before or after the source acted, and
/// then right after the answer was saved.
#[tokio::test(start_paused = true)]
async fn a_crash_around_the_second_freeze_ends_in_the_same_state() {
    let rig = long_chat();
    rig.switch(ID, "claude-code").await;
    let expected = rig.outcome();
    let calls = rig.world.state().calls.clone();
    let at = |name: &str| calls.iter().position(|call| call == name).unwrap() + 1;
    for (call, stop, asked) in [
        ("freeze_again", Stop::BeforeTheOwnerActed, 2),
        ("freeze_again", Stop::BeforeTheReplyArrived, 2),
        ("export", Stop::BeforeTheOwnerActed, 1),
    ] {
        let rig = long_chat();
        rig.world.state().stop = Some((at(call), stop));
        rig.open(ID, "claude-code");
        rig.drive(ID, |rig| {
            if call == "export" {
                // As if the driver had died before it noted the export.
                let forgot = rig
                    .connection()
                    .execute(
                        "UPDATE runner_head_harness_switch SET attempted_calls_json=
                           (SELECT json_group_array(value) FROM json_each(attempted_calls_json)
                            WHERE value<>'export')",
                        [],
                    )
                    .unwrap();
                assert_eq!(forgot, 1);
            }
        })
        .await;
        assert_eq!(rig.asked_again(), asked, "{call} {stop:?}");
        assert_eq!(rig.outcome(), expected, "{call} {stop:?}");
        rig.assert_moved_with_border(7);
    }
}

fn cancel(rig: &Rig) {
    rig.store
        .cancel_app_runner_head_switch(ID, "cancel", rig.registry.now())
        .unwrap();
}

/// A lost second freeze is repeated before the thaw, so that it can't reach the
/// source later and freeze the chat again.
#[tokio::test(start_paused = true)]
async fn a_cancel_during_the_second_freeze_settles_it_and_thaws_the_chat() {
    let rig = long_chat();
    rig.switch(ID, "claude-code").await;
    let calls = rig.world.state().calls.clone();
    let at = calls
        .iter()
        .position(|call| call == "freeze_again")
        .unwrap();
    for stop in [Stop::BeforeTheOwnerActed, Stop::BeforeTheReplyArrived] {
        let rig = long_chat();
        rig.world.state().stop = Some((at + 1, stop));
        rig.open(ID, "claude-code");
        rig.drive(ID, cancel).await;
        rig.assert_stopped_at(FIRST, SwitchStopCode::Cancelled);
        assert_eq!(
            rig.world.state().calls[at..],
            ["freeze_again", "freeze_again", "abort"],
            "{stop:?}"
        );
    }
}

/// During the first freeze "still sealing" means the chat was never frozen.
/// During the second it is.
#[tokio::test(start_paused = true)]
async fn a_cancel_while_the_source_seals_again_thaws_the_chat() {
    let rig = long_chat();
    rig.world.state().polls_again = Box::new(|_| {
        Some(Ok(Answer::Accepted(SealedFreeze::Sealing {
            done: 3,
            total: 7,
        })))
    });
    rig.open(ID, "claude-code");
    let task = rig.registry.spawn_or_signal(ID).unwrap();
    while rig.asked_again() < 3 {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let app = rig.app();
    assert_eq!(app.step, SwitchStep::Export);
    // The apps know the count of sealed messages only from the seal step.
    assert_eq!(app.progress, None);
    assert!(app.seal_stall_deadline_ms.is_some());
    cancel(&rig);
    rig.registry.signal(ID);
    task.await.unwrap();
    rig.assert_stopped_at(FIRST, SwitchStopCode::Cancelled);
    assert!(rig.made("abort") && !rig.made("export"));
}

/// Nobody can use the Fonso while its chat is frozen, so neither wait may go on
/// without an end.
#[tokio::test(start_paused = true)]
async fn the_second_freeze_waits_as_long_as_the_first_at_most() {
    for (answer, code, reason, minutes) in [
        (
            SealedFreeze::Sealing { done: 3, total: 7 },
            SwitchStopCode::SealStalled,
            "no_progress",
            60,
        ),
        (
            SealedFreeze::Busy(None),
            SwitchStopCode::FreezeRefused,
            "turn_too_long",
            15,
        ),
    ] {
        let rig = long_chat();
        rig.world.state().polls_again =
            Box::new(move |_| Some(Ok(Answer::Accepted(answer.clone()))));
        let started = rig.registry.now();
        rig.switch(ID, "claude-code").await;
        let took = rig.registry.now() - started;
        let limit = minutes * 60_000;
        assert!((limit..limit + 60_000).contains(&took), "{reason}: {took}");
        let detail = rig.assert_stopped_at(FIRST, code);
        assert_eq!(detail, json!({"reason": reason}));
        assert!(!rig.made("export"));
        assert!(rig.app().attempted_calls.contains(&SwitchCall::FreezeAgain));
    }
}
