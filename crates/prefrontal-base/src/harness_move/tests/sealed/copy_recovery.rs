use std::time::Duration;

use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::runner_head::switch_harness::{app::*, StartSwitch};
use rusqlite::params;
use serde_json::{json, Value};

use super::{
    path::ID,
    world::{model, Rig, FIRST, HEAD},
};

const DESTINATION: &str = "ses_existing_copy";

fn historical_row(
    step: SwitchStep,
    target: &str,
    stuck: bool,
    memory_moved: bool,
    translate_unanswered: bool,
) -> Rig {
    use SwitchStep::*;
    let rig = Rig::new();
    let source = rig.binding();
    let now = rig.registry.now();
    let postpoint = matches!(step, CodeHistory | MoveMemory | FirstView | Start);
    assert_eq!(
        rig.store
            .seed_legacy_copy_switch(ID, HEAD, Some(&source), target, &model(), now)
            .unwrap(),
        StartSwitch::Held
    );

    let mut replies = json!({});
    let mut calls = vec!["freeze"];
    if step != Hold {
        replies["freeze"] = json!("Frozen");
    }
    if matches!(step, Translate | Import | Check) || postpoint {
        calls.push("translate");
    }
    if step == Import || (target == "broca" && (step == Check || postpoint)) {
        calls.push("import");
    }
    let translated = calls.contains(&"translate") && !translate_unanswered && target != "broca";
    if translated {
        replies["translate"] = json!({"Accepted":{"Thalamus":{
            "session_id_new": DESTINATION, "session_ref_new": "destination-ref",
            "list": {"id":"list", "messages":1, "bytes":1, "sha256":"fixture"}
        }}});
    }
    if memory_moved {
        calls.push("move_run");
        replies["move_run"] =
            json!({"Done":{"source_advanced":false,"view":{},"tag_checkpoint":{}}});
    }
    assert!(rig.store.mark_runner_head_switch_drained(ID, now).unwrap());
    if matches!(step, Import | Check) || postpoint {
        let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
            native_session: DESTINATION.into(),
            harness: target.into(),
            runner_module: if target == "broca" {
                "broca"
            } else {
                "thalamus-harness"
            }
            .into(),
            plan: Value::Null,
            plan_identity: String::new(),
            host_started_at_ms: None,
            adopted_at_ms: None,
            ..source.clone()
        };
        assert!(rig
            .store
            .stage_runner_head_switch(ID, &binding, now)
            .unwrap());
    }
    if translated || step == Import {
        let mut state = rig.world.state();
        let mut copy = state.chats[FIRST].clone();
        if target == "broca" {
            copy.runner = target.into();
        }
        copy.staged = true;
        state.chats.insert(DESTINATION.to_owned(), copy);
    }
    rig.world.state().chats.get_mut(FIRST).unwrap().frozen_by = Some(format!("copy of {ID}"));
    rig.connection().execute(
        "UPDATE runner_head_harness_switch SET step=?2, step_states_json=json_set(step_states_json,'$.'||?2,'running'),
           point_of_no_return_at_ms=?3, attempted_calls_json=?4, call_replies_json=?5,
           retry_deadline_ms=?6 WHERE switch_id=?1",
        params![ID, step.as_str(), postpoint.then_some(now), json!(calls).to_string(), replies.to_string(), now - 1],
    ).unwrap();
    if stuck {
        assert!(rig
            .store
            .mark_app_runner_head_switch_stuck(ID, SwitchStopCode::ViewRejected, "refused", now)
            .unwrap());
    }
    rig
}

async fn settle(rig: &Rig) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let row = rig.store.app_runner_head_switch(ID).unwrap().unwrap();
            if matches!(row.state, SwitchState::Done | SwitchState::Aborted)
                && row.app.unwrap().done_notice_sent
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("recovery should end and settle the notice");
}

async fn undo(step: SwitchStep, target: &str, translate_unanswered: bool) {
    let rig = historical_row(step, target, false, false, translate_unanswered);
    let item = rig.inbox().post();
    assert_eq!(rig.inbox().state(&item), ItemState::Pending);
    let rig = rig.reopen();
    rig.registry.start_existing().unwrap();
    settle(&rig).await;
    assert_eq!(
        rig.store.app_runner_head_switch(ID).unwrap().unwrap().state,
        SwitchState::Aborted
    );
    rig.assert_running_only(FIRST);
    rig.inbox().pass(60).await;
    rig.inbox().pass(120).await;
    assert_eq!(
        rig.sends.fates(),
        [(FIRST.into(), super::super::held_sends::Fate::Received)]
    );
    assert_eq!(rig.inbox().state(&item), ItemState::Landed);
    let state = rig.world.state();
    assert!(
        state
            .calls
            .iter()
            .all(|call| matches!(call.as_str(), "copy_abort" | "abort" | "notice")),
        "{:?}",
        state.calls
    );
    assert_eq!(state.notices.len(), 2);
    assert!(state.notices.contains_key(&format!("{ID}:given_up:person")));
    assert!(state
        .notices
        .contains_key(&format!("{ID}:given_up:alfonso")));
}

#[tokio::test(start_paused = true)]
async fn startup_undoes_copy_at_each_reversible_step() {
    for (step, target) in [
        (SwitchStep::Hold, "claude-code"),
        (SwitchStep::WrapUp, "claude-code"),
        (SwitchStep::Translate, "claude-code"),
        (SwitchStep::Import, "broca"),
        (SwitchStep::Check, "claude-code"),
    ] {
        undo(step, target, false).await;
    }
}

#[tokio::test(start_paused = true)]
async fn startup_undoes_unanswered_translate_without_a_translate_operation() {
    // The only runner interface available after reopening has no translate call.
    undo(SwitchStep::Translate, "claude-code", true).await;
}

async fn finish(step: SwitchStep, stuck: bool, memory_moved: bool, startup: bool) {
    let rig = historical_row(step, "claude-code", stuck, memory_moved, false).reopen();
    if startup {
        rig.registry.start_existing().unwrap();
    } else {
        rig.registry.signal(ID);
    }
    settle(&rig).await;
    let row = rig.store.app_runner_head_switch(ID).unwrap().unwrap();
    assert_eq!(row.state, SwitchState::Done, "{step:?}");
    assert_eq!(rig.binding().native_session, DESTINATION);
    assert!(!rig.held());
    let state = rig.world.state();
    assert_eq!(
        state.calls.iter().filter(|call| *call == "commit").count(),
        1
    );
    assert!(
        state
            .calls
            .iter()
            .all(|call| matches!(call.as_str(), "commit" | "notice")),
        "{:?}",
        state.calls
    );
    assert!(
        !state.chats[FIRST].left,
        "recovery must preserve the old chat"
    );
    let incomplete = stuck || !memory_moved;
    assert_eq!(row.app.unwrap().legacy_copy_incomplete, incomplete);
    assert_eq!(
        rig.person_notice(&format!("{ID}:legacy-copy:done"))
            .is_some(),
        incomplete
    );
    assert_eq!(rig.person_notice(&format!("{ID}:stuck:1")), None);
    assert_eq!(
        state.notices.contains_key(&format!("{ID}:done")),
        !incomplete
    );
}

#[tokio::test(start_paused = true)]
async fn startup_finishes_copy_at_each_irreversible_step() {
    for (step, memory_moved) in [
        (SwitchStep::CodeHistory, false),
        (SwitchStep::MoveMemory, false),
        (SwitchStep::FirstView, true),
        (SwitchStep::Start, true),
    ] {
        finish(step, false, memory_moved, true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn startup_finishes_stuck_copy_without_retrying_its_view() {
    finish(SwitchStep::FirstView, true, true, true).await;
}

#[tokio::test(start_paused = true)]
async fn signalled_stuck_copy_finishes_without_the_startup_scan() {
    finish(SwitchStep::FirstView, true, true, false).await;
}
