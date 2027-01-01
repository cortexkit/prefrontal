//! The last step after the point of no return, while the new harness can't start
//! the chat yet.

use std::time::Duration;

use prefrontal_core_store::runner_head::switch_harness::{
    app::{FirstSendReceipt, SwitchState, SwitchStep, SwitchStepState, SwitchStopCode},
    HarnessSwitch, StartSwitch,
};
use serde_json::json;

use super::world::{model, Rig, Stop, HEAD};
use crate::harness_move::ports::CallFailure;

const ID: &str = "switch";
const WAITING: &str = "switch:waiting:0";
/// The new harness and the call that starts a chat there.
const STARTS: [(&str, &str); 2] = [("claude-code", "commit"), ("broca", "first_send")];

fn refused_for_now(code: &str, resets_at_ms: Option<i64>) -> CallFailure {
    CallFailure::RefusedForNow {
        code: code.into(),
        message: format!("{code} for now"),
        resets_at_ms,
    }
}

impl Rig {
    fn begin_start(&self, harness: &str, failures: impl IntoIterator<Item = CallFailure>) {
        self.world.state().start_failures.extend(failures);
        self.store
            .start_sealed_runner_head_switch(
                ID,
                HEAD,
                Some(&self.binding()),
                harness,
                &model(),
                self.registry.now(),
            )
            .unwrap();
    }

    fn started(&self) -> HarnessSwitch {
        self.store.runner_head_switch(ID).unwrap().unwrap()
    }

    fn starts(&self, call: &str) -> usize {
        let state = self.world.state();
        state.calls.iter().filter(|made| *made == call).count()
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_refused_for_now_is_repeated_unchanged_until_it_is_accepted() {
    for (harness, call) in STARTS {
        let rig = Rig::new();
        rig.begin_start(
            harness,
            ["transient", "fetch_unavailable"].map(|code| refused_for_now(code, None)),
        );
        rig.drive(ID, |_| {}).await;
        let row = rig.started();
        assert_eq!(row.state, SwitchState::Done, "{harness}");
        assert_eq!(rig.starts(call), 3, "{harness}");
        assert_eq!(row.app.unwrap().stuck_episode, 0);
        assert_eq!(rig.person_notice(WAITING), None, "{harness}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_person_hears_after_five_minutes_and_the_switch_goes_on_trying() {
    for (harness, call) in STARTS {
        let rig = Rig::new();
        rig.begin_start(harness, (0..30).map(|_| refused_for_now("transient", None)));
        let task = rig.registry.spawn_or_signal(ID).unwrap();
        while rig.starts(call) == 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_secs(4 * 60 + 50)).await;
        assert_eq!(rig.person_notice(WAITING), None, "{harness}");
        tokio::time::sleep(Duration::from_secs(70)).await;
        assert_eq!(rig.person_notice(WAITING).as_deref(), Some("unread"));
        assert_eq!(rig.started().state, SwitchState::Running);
        assert!(rig.held());

        task.await.unwrap();
        assert_eq!(rig.started().state, SwitchState::Done, "{harness}");
        assert_eq!(rig.person_notice(WAITING).as_deref(), Some("resolved"));
        let state = rig.world.state();
        let told: Vec<_> = state
            .effects
            .iter()
            .filter(|effect| *effect == "switch:waiting")
            .collect();
        assert_eq!(told.len(), 1, "{harness}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_final_refusal_of_the_start_stops_at_once() {
    for (harness, call) in STARTS {
        let rig = Rig::new();
        rig.world.state().may_get_stuck = true;
        rig.begin_start(
            harness,
            [CallFailure::OwnerRefused {
                code: "invalid_params".into(),
                message: "not a request".into(),
            }],
        );
        rig.drive(ID, |_| {}).await;
        assert_eq!(rig.started().state, SwitchState::Stuck, "{harness}");
        assert_eq!(rig.starts(call), 1, "{harness}");
    }
}

/// An account that comes back within the hour is worth waiting for. One that
/// comes back later would only hold the Fonso for the rest of the hour.
#[tokio::test(start_paused = true)]
async fn an_account_that_resets_after_the_deadline_stops_the_start_with_its_reason() {
    let rig = Rig::new();
    rig.world.state().may_get_stuck = true;
    let now = rig.registry.now();
    let (soon, late) = (now + 600_000, now + 7_200_000);
    rig.begin_start(
        "broca",
        [soon, late].map(|at| refused_for_now("account_limit_exhausted", Some(at))),
    );
    rig.drive(ID, |_| {}).await;
    let row = rig.started();
    assert_eq!(row.state, SwitchState::Stuck);
    assert_eq!(rig.starts("first_send"), 2);
    let app = row.app.unwrap();
    assert_eq!(app.step, SwitchStep::Start);
    let stopped = app.stopped.unwrap();
    assert_eq!(stopped.code, SwitchStopCode::OwnerRefused);
    assert_eq!(stopped.message, "account_limit_exhausted for now");
    assert_eq!(
        stopped.detail.unwrap(),
        json!({
            "module": "broca", "call": "first_send", "code": "account_limit_exhausted",
            "message": "account_limit_exhausted for now", "resets_at_ms": late,
        })
    );
}

/// The runner refuses a stale plan every time, so the driver composes another
/// one: once by itself, and again when the person tries again.
#[tokio::test(start_paused = true)]
async fn a_first_send_refused_for_a_stale_plan_gets_a_new_plan() {
    for (stale, state, sends) in [(1, SwitchState::Done, 2), (2, SwitchState::Stuck, 2)] {
        let rig = Rig::new();
        rig.world.state().may_get_stuck = true;
        rig.world.state().stale_plans = stale;
        rig.begin_start("broca", []);
        rig.drive(ID, |_| {}).await;
        assert_eq!(rig.started().state, state, "{stale} stale plans");
        assert_eq!(rig.starts("first_send"), sends);
        assert_eq!(rig.starts("compose"), 2);
        if state == SwitchState::Done {
            continue;
        }
        let stopped = rig.started().app.unwrap().stopped.unwrap();
        assert_eq!(stopped.detail.unwrap()["code"], "plan_stale");
        assert_eq!(rig.started().destination.unwrap().plan_identity, "");
        let resumed = rig
            .store
            .start_sealed_runner_head_switch(
                "again",
                HEAD,
                Some(&rig.binding()),
                "broca",
                &model(),
                rig.registry.now(),
            )
            .unwrap();
        assert_eq!(resumed, StartSwitch::AlreadyHeld(ID.into()));
        rig.drive(ID, |_| {}).await;
        assert_eq!(rig.started().state, SwitchState::Done);
        assert_eq!(rig.starts("compose"), 3);
    }
}

const PENDING: &str = include_str!(
    "../../../../../../test-vectors/runner-send-not-delivered-v1/01-send-reply-pending.json"
);
const REFUSED: &str = include_str!(
    "../../../../../../test-vectors/runner-send-not-delivered-v1/03-send-resend-same-id-not-delivered.json"
);
const STATUS: &str = include_str!(
    "../../../../../../test-vectors/runner-send-not-delivered-v1/02-send-status-not-delivered-handover-failed.json"
);

#[tokio::test(start_paused = true)]
async fn broca_switch_restarts_after_the_first_send_reply_is_lost() {
    let reference = Rig::new();
    reference.switch(ID, "broca").await;
    let first_send = reference
        .world
        .state()
        .calls
        .iter()
        .position(|call| call == "first_send")
        .unwrap()
        + 1;

    for (case, replay_pending, saved_pending, old_leave) in [
        ("a replay after the decision", false, false, false),
        ("a replay before the decision", true, false, false),
        ("a saved legacy reply", false, true, false),
        ("a legacy switch already at Leave", false, true, true),
    ] {
        let rig = Rig::new();
        let pending: serde_json::Value = serde_json::from_str(PENDING).unwrap();
        let replay = if replay_pending {
            pending.clone()
        } else {
            serde_json::from_str(REFUSED).unwrap()
        };
        rig.world.state().stop = Some((first_send, Stop::BeforeTheReplyArrived));
        rig.world.state().may_get_stuck = true;
        rig.world
            .state()
            .first_send_replies
            .insert("switch:first".into(), [pending, replay].into());
        if replay_pending || saved_pending {
            rig.world.state().first_send_status_replies.insert(
                "switch:first".into(),
                [serde_json::from_str(STATUS).unwrap()].into(),
            );
        }
        rig.open(ID, "broca");
        assert!(rig.drive_to_stop(ID).await);
        if old_leave {
            // Set up the adopted destination and Leave step before emulating the
            // older version that treated the queued send as proof of delivery.
            let now = rig.registry.now();
            assert!(rig
                .store
                .record_app_runner_head_switch_first_send(
                    ID,
                    0,
                    &FirstSendReceipt::Landed(json!({"state":"active"})),
                    now,
                )
                .unwrap());
            assert!(rig
                .store
                .confirm_runner_head_switch_adopted(ID, now)
                .unwrap());
            assert!(rig
                .store
                .set_app_runner_head_switch_step(
                    ID,
                    SwitchStep::Start,
                    SwitchStep::Leave,
                    SwitchStepState::Running,
                    None,
                    now,
                )
                .unwrap());
        }
        if saved_pending {
            rig.connection()
                .execute(
                    "UPDATE runner_head_harness_switch SET first_send_reply_json=?2 WHERE switch_id=?1",
                    [ID, PENDING],
                )
                .unwrap();
        }
        if replay_pending {
            // Lose the first status reply after the runner has decided. The
            // next driver must poll the already-recorded send, not replay it.
            rig.world.state().stop = Some((first_send + 2, Stop::BeforeTheReplyArrived));
            assert!(rig.drive_to_stop(ID).await);
            let row = rig.started();
            assert!(row.destination.unwrap().adopted_at_ms.is_none());
            let app = row.app.unwrap();
            assert!(app.first_send_pending());
            assert_eq!(app.first_send_attempt, 0);
        }
        rig.drive(ID, |_| {}).await;
        let row = rig.started();
        assert_eq!(row.state, SwitchState::Done, "{case}");
        let app = row.app.unwrap();
        assert_eq!(app.first_send_attempt, 1, "{case}");
        assert!(app.done_notice_sent);
        assert_eq!(
            rig.starts("first_send"),
            if saved_pending { 2 } else { 3 },
            "{case}"
        );
        assert_eq!(
            rig.starts("first_send_status"),
            if replay_pending {
                2
            } else {
                usize::from(saved_pending)
            },
            "{case}"
        );
        let state = rig.world.state();
        assert!(state.notices.contains_key("switch:first:1"), "{case}");
        assert!(!state.notices.contains_key("switch:first"));
        let (old, new) = (
            state.request("switch:first"),
            state.request("switch:first:1"),
        );
        assert_eq!(old[1]["prompt"], new[1]["prompt"]);
        assert_eq!(old[0]["model"], new[0]["model"]);
        assert_eq!(old[0]["plan"], new[0]["plan"]);
    }
}
