use super::*;
use crate::runner_head::switch_harness::chats::{ChatSwitch, SwitchedChat};

fn chat(harness: &str, session: &str) -> SwitchedChat {
    SwitchedChat {
        runner: "thalamus-harness".into(),
        harness: harness.into(),
        session: session.into(),
    }
}

#[test]
fn a_switch_is_listed_from_the_moment_the_fonso_lives_in_the_new_chat() {
    let (_dir, store, source) = fixture();
    let listed = || store.agent_chat_switches(AGENT).unwrap();
    assert_eq!(listed(), []);
    assert_eq!(store.agent_chat_switches("agent_unknown").unwrap(), []);

    let target = RunnerHeadBinding {
        plan: json!({}),
        plan_identity: "destination-plan".into(),
        ..destination(&source, "claude-code", "thalamus-harness")
    };
    assert_eq!(
        store
            .start_app_runner_head_switch("sw", AGENT, Some(&source), "claude-code", &model(), 10)
            .unwrap(),
        StartSwitch::Held
    );
    assert!(store.mark_runner_head_switch_drained("sw", 11).unwrap());
    assert!(store.stage_runner_head_switch("sw", &target, 12).unwrap());
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("sw", 12)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert!(store.authorize_runner_head_switch_start("sw").unwrap());
    assert!(store
        .record_runner_head_switch_host_start(
            "sw",
            &json!({"applied_plan_digest":"destination-plan"}),
            13
        )
        .unwrap());
    assert_eq!(listed(), [], "the Fonso still lives in its old chat");

    assert!(store.confirm_runner_head_switch_adopted("sw", 14).unwrap());
    let switched = [ChatSwitch {
        from: chat("opencode2", OLD_SESSION),
        to: chat("claude-code", NEW_SESSION),
        committed_at_ms: 14,
    }];
    assert_eq!(listed(), switched);
    assert!(store.finish_runner_head_switch("sw", 15).unwrap());
    assert_eq!(listed(), switched);
}

#[test]
fn a_switch_that_was_called_off_is_not_listed() {
    let (_dir, store, source) = fixture();
    assert_eq!(
        store
            .start_app_runner_head_switch("sw", AGENT, Some(&source), "claude-code", &model(), 10)
            .unwrap(),
        StartSwitch::Held
    );
    assert_eq!(
        store
            .cancel_app_runner_head_switch("sw", "cancel", 11)
            .unwrap(),
        AppSwitchCancel::Started
    );
    assert!(store.abort_runner_head_switch("sw", 12).unwrap());
    assert_eq!(store.agent_chat_switches(AGENT).unwrap(), []);
}
