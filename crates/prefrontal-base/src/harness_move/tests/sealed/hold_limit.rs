//! How long a frozen chat's last turn may keep a sealed switch waiting.

use std::time::Duration;

use prefrontal_core_store::{
    inbox::{account_continuation, InboxContext, InboxTarget},
    runner_head::switch_harness::app::{FreezeBlocker, SwitchState, SwitchStopCode},
};
use serde_json::json;

use super::world::{claim_move_wait_at, model, Rig, FIRST, HEAD};
use crate::harness_move::ports::SealedFreeze;

const ID: &str = "switch";
const MINUTE: Duration = Duration::from_secs(60);

fn busy(reason: &str) -> SealedFreeze {
    SealedFreeze::Busy(Some(FreezeBlocker {
        code: reason.into(),
        text: "paused".into(),
        run_id: None,
        tool: None,
        call_id: None,
        since_ms: None,
    }))
}

impl Rig {
    fn begin_hold(&self, polls: impl FnMut(u64) -> Option<SealedFreeze> + Send + 'static) {
        self.world.state().polls = Box::new(polls);
        self.store
            .start_sealed_runner_head_switch(
                ID,
                HEAD,
                Some(&self.binding()),
                "claude-code",
                &model(),
                self.registry.now(),
            )
            .unwrap();
    }

    fn freezes(&self) -> usize {
        let state = self.world.state();
        state.calls.iter().filter(|call| *call == "freeze").count()
    }

    fn fonso(&self) -> String {
        self.store.get_agent_row(HEAD).unwrap().unwrap().name
    }

    fn assert_given_up(
        &self,
        detail: serde_json::Value,
        stored: &str,
        person: &str,
        alfonso: &str,
    ) {
        let row = self.store.runner_head_switch(ID).unwrap().unwrap();
        assert_eq!(row.state, SwitchState::Aborted);
        // The old chat runs on, thawed, and its inbox is open again.
        self.assert_running_only(FIRST);
        let stopped = row.app.unwrap().stopped.unwrap();
        assert_eq!(stopped.code, SwitchStopCode::FreezeRefused);
        assert_eq!(stopped.message, stored);
        let reason = detail["reason"].as_str().unwrap();
        let state = self.world.state();
        assert_eq!(state.notices[&format!("{ID}:{reason}:person")], person);
        assert_eq!(state.notices[&format!("{ID}:{reason}:alfonso")], alfonso);
        assert_eq!(stopped.detail.unwrap(), detail);
    }
}

/// The contract says that nothing resumes such a turn while its chat is frozen,
/// so the source would give this answer for as long as it is asked.
#[tokio::test(start_paused = true)]
async fn a_turn_that_waits_for_the_person_gives_the_switch_up_at_once() {
    let sign_in = (
        "waits until you sign in to its model account again",
        "Sign in or stop the turn, then switch again.",
        "waits until the person signs in to your model account again",
        "Its answer waits until you sign in to its model’s account again, and a change can only begin after an answer. Sign in or stop the answer, then try again.",
    );
    for (reason, (person, action, alfonso, notice)) in [
        (
            "spend_limit",
            (
                "waits for your answer about a spend limit",
                "Answer it or stop the turn, then switch again.",
                "waits for the person's answer about a spend limit",
                "Its answer waits for your decision about a spending limit, and a change can only begin after an answer. Decide or stop the answer, then try again.",
            ),
        ),
        ("auth_required", sign_in),
        ("account_changed", sign_in),
        (
            "tool_held",
            (
                "is paused (tool held)",
                "Stop that turn, then switch again.",
                "is paused (tool held)",
                "Its answer is paused, and a change can only begin after an answer. Stop that answer, then try again.",
            ),
        ),
    ] {
        let rig = Rig::new();
        rig.begin_hold(move |_| Some(SealedFreeze::Paused(reason.into())));
        let started = rig.registry.now();
        rig.drive(ID, |_| {}).await;
        assert!(rig.registry.now() - started < 5_000, "{reason}");
        assert!(!rig
            .world
            .state()
            .calls
            .iter()
            .any(|call| call == "end_account_wait"));
        rig.assert_given_up(
            json!({"reason": "turn_paused", "runner_reason": reason}),
            &format!("{} stays on OpenCode 2. Its turn {person}, and a switch can only start when that turn has ended. {action}", rig.fonso()),
            &format!("{} stays on OpenCode 2. {notice}", rig.fonso()),
            &format!("The switch to Claude Code was given up, because your turn {alfonso}. You're still on OpenCode 2, and nothing else has changed."),
        );
    }
}

#[tokio::test(start_paused = true)]
async fn spending_wait_holds_the_move_without_cancelling_the_turn() {
    for (reason, phrase) in [
        (
            "spend_check",
            "waits because spending limits can't be checked right now",
        ),
        (
            "spending_unsettled",
            "waits because earlier spending is still being added up",
        ),
    ] {
        let rig = Rig::new();
        rig.begin_hold(move |_| Some(SealedFreeze::Paused(reason.into())));
        let started = rig.registry.now();
        rig.drive(ID, |_| {}).await;
        assert!(rig.registry.now() - started >= 15 * 60_000);
        assert!(!rig
            .world
            .state()
            .calls
            .iter()
            .any(|call| call == "end_account_wait"));
        rig.assert_given_up(
        json!({"reason":"turn_paused", "runner_reason":reason}),
        &format!("{} stays on OpenCode 2. Its turn {phrase}, and a switch can only start when that turn has ended. It goes on by itself. Switch again when it has ended.", rig.fonso()),
        &format!("{} stays on OpenCode 2. Its answer is paused, and a change can only begin after an answer. Stop that answer, then try again.", rig.fonso()),
        &format!("The switch to Claude Code was given up, because your turn {phrase}. You're still on OpenCode 2, and nothing else has changed."),
    );
    }
}

#[tokio::test(start_paused = true)]
async fn a_cancel_that_never_works_keeps_the_account_pause_stop_text() {
    let rig = Rig::new();
    rig.begin_hold(|_| None);
    {
        let mut world = rig.world.state();
        world.account_pause = Some(SealedFreeze::Paused("account_limit".into()));
        world.account_cancel_failure = true;
    }
    let started = rig.registry.now();
    rig.drive(ID, |_| {}).await;
    assert!(rig.registry.now() - started >= 15 * 60_000);
    assert!(
        rig.world
            .state()
            .calls
            .iter()
            .filter(|call| *call == "end_account_wait")
            .count()
            > 1
    );
    rig.assert_given_up(
        json!({"reason":"turn_paused", "runner_reason":"account_limit"}),
        &format!("{} stays on OpenCode 2. Its turn waits until its model account has quota again, and a switch can only start when that turn has ended. Stop that turn, then switch again.", rig.fonso()),
        &format!("{} stays on OpenCode 2. Its answer waits until the limit of its model’s account resets, and a change can only begin after an answer. Stop that answer, then try again.", rig.fonso()),
        "The switch to Claude Code was given up, because your turn waits until your model account has quota again. You're still on OpenCode 2, and nothing else has changed.",
    );
}

#[tokio::test(start_paused = true)]
async fn a_move_continuation_claims_only_in_the_chat_the_switch_leaves_running() {
    use prefrontal_core_store::inbox::{move_wait, ClaimReply};
    use prefrontal_core_store::runner_head::{RunnerHeadObservation, RunnerHeadPause};

    for given_up in [false, true] {
        let rig = Rig::new();
        rig.begin_hold(|_| None);
        {
            let mut world = rig.world.state();
            // Exercise both an explicit pause and a bare busy reply backed by a head reading.
            world.account_pause = Some(if given_up {
                world.import_refusal = Some("sealed_part_unreadable");
                SealedFreeze::Busy(None)
            } else {
                SealedFreeze::Paused("account_limit".into())
            });
        }
        if given_up {
            rig.store
                .record_runner_head_observation(
                    &rig.binding(),
                    &RunnerHeadObservation {
                        paused_run: Some(RunnerHeadPause {
                            waiting_send: None,
                            run_id: "paused-run".into(),
                            reason: "account_limit".into(),
                            since_ms: 10,
                            next_ms: None,
                        }),
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        rig.drive(ID, |_| {}).await;
        assert_eq!(
            rig.world
                .state()
                .calls
                .iter()
                .filter(|call| *call == "end_account_wait")
                .count(),
            1
        );
        let row = rig.store.runner_head_switch(ID).unwrap().unwrap();
        assert_eq!(
            row.state,
            if given_up {
                SwitchState::Aborted
            } else {
                SwitchState::Done
            }
        );
        let residence = rig
            .store
            .inbox_target_residence(&InboxTarget::Head(HEAD.into()))
            .unwrap()
            .unwrap();
        assert_eq!(
            residence.address["session"].as_str() == Some(FIRST),
            given_up
        );
        // The chat's first turn answers the messages that waited. The note stays.
        rig.store
            .observe_runner_head_turn_end(&rig.binding(), "next-run", None, 150, str::to_owned)
            .unwrap();
        let ClaimReply::Claimed(claim) = claim_move_wait_at(&rig.store, 200) else {
            panic!("the continuation must be claimable in the chat left running");
        };
        assert_eq!(claim.items.len(), 1);
        assert_eq!(claim.items[0].family, move_wait::FAMILY);
    }
}

#[tokio::test(start_paused = true)]
async fn a_turn_that_goes_on_by_itself_only_delays_the_switch() {
    for reason in ["concurrency_full", "restart"] {
        let rig = Rig::new();
        rig.begin_hold(move |poll| (poll < 60).then(|| busy(reason)));
        rig.drive(ID, |_| {}).await;
        let row = rig.store.runner_head_switch(ID).unwrap().unwrap();
        assert_eq!(row.state, SwitchState::Done, "{reason}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_turn_that_never_ends_gives_the_switch_up_after_fifteen_minutes() {
    let rig = Rig::new();
    rig.begin_hold(|_| Some(SealedFreeze::Busy(None)));
    let started = rig.registry.now();
    // A driver that starts again in between doesn't start the time again.
    let task = rig.registry.spawn_or_signal(ID).unwrap();
    tokio::time::sleep(10 * MINUTE).await;
    assert!(rig.held());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    rig.drive(ID, |_| {}).await;
    let took = rig.registry.now() - started;
    assert!((900_000..905_000).contains(&took), "{took}");
    let name = rig.fonso();
    rig.assert_given_up(
        json!({"reason": "turn_too_long"}),
        &format!("{name} stays on OpenCode 2. Its turn was still running after 15 minutes, so the switch was given up, and {name} works on as before. Switch again when the turn has ended."),
        &format!("{name} stays on OpenCode 2. It was still answering after 15 minutes, so the change to Claude Code was given up. Try again when it has answered."),
        "The switch to Claude Code was given up, because your turn was still running after 15 minutes. You're still on OpenCode 2, and nothing else has changed.",
    );
}

/// Each write of the switch's row also writes the old chat's whole plan again.
#[tokio::test(start_paused = true)]
async fn an_answer_that_says_nothing_new_writes_nothing() {
    for answer in [
        busy("restart"),
        SealedFreeze::Busy(None),
        SealedFreeze::Sealing { done: 1, total: 9 },
    ] {
        let rig = Rig::new();
        let polled = answer.clone();
        rig.begin_hold(move |_| Some(polled.clone()));
        let task = rig.registry.spawn_or_signal(ID).unwrap();
        tokio::time::sleep(MINUTE).await;
        let conn = rig.connection();
        let (written, asked) = (rig.data_version(&conn), rig.freezes());
        tokio::time::sleep(2 * MINUTE).await;
        assert!(rig.freezes() >= asked + 10, "{answer:?}");
        assert_eq!(rig.data_version(&conn), written, "{answer:?}");
        task.abort();
    }
}

/// The key of the message names the session that was left, so nobody could take
/// it from the inbox any more.
#[tokio::test(start_paused = true)]
async fn a_finished_switch_withdraws_what_would_continue_the_old_sessions_turn() {
    use cortexkit_role_agent_inbox::{
        post::{Attention, Content, Notice},
        read::ItemState,
    };
    let rig = Rig::new();
    let post = |family: &'static str, key: &str| {
        let mut notice = Notice::new(key, Content::text("text"), Attention::Wake);
        notice.deliver_after_ms = Some(u64::MAX >> 12);
        rig.store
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
    let old = post(
        account_continuation::FAMILY,
        &account_continuation::key(FIRST, "run"),
    );
    let other = post("ordinary", "message");
    rig.begin_hold(|_| None);
    rig.drive(ID, |_| {}).await;
    let state = |id: &str| rig.store.inbox_get(id).unwrap().unwrap().state;
    assert_eq!(state(&old), ItemState::Retired);
    assert_eq!(state(&other), ItemState::Pending);
}
