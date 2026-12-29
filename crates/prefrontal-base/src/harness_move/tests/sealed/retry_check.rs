use prefrontal_core_store::runner_head::switch_harness::app::{
    SwitchCall, SwitchState, SwitchStopCode,
};
use serde_json::json;

use super::{
    path::ID,
    world::{Rig, Stop, FIRST},
};
use crate::harness_move::ports::{MoveCheck, MoveCheckRefusal};

fn too_large() -> MoveCheck {
    MoveCheck::Refused(MoveCheckRefusal {
        obstacles: vec![json!({"code": "first_request_too_large"})],
        truncated: false,
    })
}

fn retrying(checks: [MoveCheck; 2]) -> Rig {
    let rig = Rig::new();
    let mut state = rig.world.state();
    state.size_known = false;
    state.in_use = 8;
    state.limit = Some(99_999); // The fake catalog's first read adds one token.
    state.checks = checks.into();
    drop(state);
    rig
}

fn assert_retried(rig: &Rig, committed: bool) {
    let row = rig.row(ID);
    let app = row.app.unwrap();
    let memory_id = app.call_replies[&SwitchCall::RetryMemoryId]
        .as_str()
        .unwrap();
    assert_ne!(memory_id, ID);
    assert_eq!(
        app.call_replies[&SwitchCall::SummaryReason],
        "first_request_too_large"
    );
    let state = rig.world.state();
    let first = state.request("switch:import");
    let second = state.request("switch:import:2");
    assert_eq!(first["move_id"], ID);
    assert_eq!(second["move_id"], ID);
    assert_ne!(first["session_name"], second["session_name"]);
    assert_eq!(first["package"]["package_id"], "3-10");
    assert_eq!(second["package"]["package_id"], "8-10");
    assert_eq!(
        state.request("switch:abort_destination")[0]["session"],
        first["session_name"]
    );
    assert_eq!(
        state.request("switch:check")["destination"]["session"],
        first["session_name"]
    );
    let check = state.request(&format!("{memory_id}:check"));
    assert_eq!(check["destination"]["session"], second["session_name"]);
    assert_eq!(state.request("switch:wrap_up")["session"], FIRST);
    let mut expected = vec![
        "switch:import",
        "switch:abort_destination",
        "switch:wrap_up",
        "switch:freeze_again",
        "switch:export:2",
        "switch:import:2",
    ];
    if committed {
        assert_eq!(state.request(&format!("{memory_id}:run")), check);
        assert_eq!(row.state, SwitchState::Done);
    } else {
        let abort = state.request("switch:abort_destination:2");
        assert_eq!(abort[0]["session"], second["session_name"]);
        assert_eq!(abort[1]["move_id"], ID);
        expected.extend(["switch:abort_destination:2", "switch:abort_source:2"]);
    }
    let effects: Vec<_> = state
        .effects
        .iter()
        .map(String::as_str)
        .filter(|effect| expected.contains(effect))
        .collect();
    assert_eq!(effects, expected);
    let destination = second["session_name"].as_str().unwrap().to_owned();
    assert!(!state
        .chats
        .contains_key(first["session_name"].as_str().unwrap()));
    drop(state);
    rig.assert_running_only(if committed { &destination } else { FIRST });
}

#[tokio::test(start_paused = true)]
async fn an_oversized_first_request_retries_with_a_fresh_destination_and_check_id() {
    for first in [
        too_large(),
        MoveCheck::OkWithPromptTokens {
            prompt_tokens: 70_001,
        },
    ] {
        let rig = retrying([
            first,
            MoveCheck::OkWithPromptTokens {
                prompt_tokens: 70_000,
            },
        ]);
        rig.switch(ID, "broca").await;
        assert_retried(&rig, true);
    }
}

#[tokio::test(start_paused = true)]
async fn a_passed_check_uses_no_margin_when_the_limit_is_unknown() {
    let rig = retrying([
        MoveCheck::OkWithPromptTokens {
            prompt_tokens: u64::MAX,
        },
        MoveCheck::Ok,
    ]);
    rig.world.state().limit = None;
    assert_eq!(rig.switch(ID, "broca").await.state, SwitchState::Done);
    assert!(!rig.made("wrap_up"));
}

#[tokio::test(start_paused = true)]
async fn too_large_after_a_summary_stops_without_another_attempt() {
    let rig = retrying([too_large(), too_large()]);
    let row = rig.switch(ID, "broca").await;
    assert_retried(&rig, false);
    assert_eq!(
        rig.assert_stopped_at(FIRST, SwitchStopCode::CheckFailed),
        json!({
            "obstacles": [{"code": "first_request_too_large"}]
        })
    );
    assert_eq!(row.app.unwrap().stopped.unwrap().message,
        "Magic Context checked this chat's memory and found something it can't move. Nothing moved.");
    assert!(!rig.made("move_run"));

    let rig = retrying([too_large(), MoveCheck::Ok]);
    rig.world.state().size_known = true;
    rig.world.state().size = 200_000;
    rig.switch(ID, "broca").await;
    rig.assert_stopped_at(FIRST, SwitchStopCode::CheckFailed);
    assert_eq!(
        rig.app().call_replies[&SwitchCall::SummaryReason],
        "measured_too_large"
    );
    let state = rig.world.state();
    assert_eq!(
        state.calls.iter().filter(|call| *call == "import").count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_during_either_preparation_replays_the_same_request() {
    let baseline = retrying([too_large(), MoveCheck::Ok]);
    baseline.switch(ID, "broca").await;
    let calls = baseline.world.state().calls.clone();
    for (index, call) in calls.iter().enumerate().filter(|(_, call)| {
        matches!(
            call.as_str(),
            "export" | "import" | "check" | "abort" | "wrap_up" | "freeze_again" | "move_run"
        )
    }) {
        let rig = retrying([too_large(), MoveCheck::Ok]);
        rig.world.state().stop = Some((index + 1, Stop::BeforeTheReplyArrived));
        rig.open(ID, "broca");
        let stopped = std::cell::Cell::new(false);
        rig.drive(ID, |rig| {
            stopped.set(true);
            assert!(rig.held(), "the inbox became available during {call}");
        })
        .await;
        assert!(stopped.get(), "never lost the reply for {call}");
        assert_retried(&rig, true);
    }
}
