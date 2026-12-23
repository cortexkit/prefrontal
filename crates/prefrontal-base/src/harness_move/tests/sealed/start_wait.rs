//! The last step after the point of no return, while the new harness can't start
//! the chat yet.

use std::time::Duration;

use prefrontal_core_store::runner_head::switch_harness::{
    app::{SwitchState, SwitchStep, SwitchStopCode},
    HarnessSwitch, StartSwitch,
};
use serde_json::json;

use super::world::{model, Rig, HEAD};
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
